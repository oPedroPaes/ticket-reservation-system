"""RabbitMQ topology, live queue diagnostics and guarded draining."""
import base64
import json
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request

from ops.scenario_c.config import BASE, ROLES
from ops.scenario_c.environment import OPENER, require
from ops.scenario_c.operational_lock import OperationalError

VHOST = "scenario-c"
MAIN = {f"{role}.queue" for role in ROLES}
RETRIES = {f"{queue}.retry.{delay}s" for queue in MAIN for delay in (1, 5, 30)}
DLQS = {f"{queue}.dlq" for queue in MAIN}
UNROUTABLE = "unroutable.queue"
QUEUES = MAIN | RETRIES | DLQS | {UNROUTABLE}


def count(row, field):
    value = row.get(field)
    require(type(value) is int and value >= 0, f"Missing/invalid RabbitMQ metric: {field}")
    return value


def normalized(rows, keys):
    return sorted(json.dumps({k: r[k] for k in keys}, sort_keys=True) for r in rows)


class Broker:
    def __init__(self, environment):
        self.env = environment
        port = environment.target.ports["rabbitmq"][15672]
        self.url = f"http://127.0.0.1:{port}/api"
        self.auth = "Basic " + base64.b64encode(b"ops_user:ops_local").decode("ascii")
        self.definitions = json.loads((BASE.parent / "infrastructure/rabbitmq/definitions.json").read_text())

    def api(self, path, method="GET"):
        accept = "application/json" if method == "GET" else "*/*"

        request = Request(
            self.url + path,
            method=method,
            headers={
                "Authorization": self.auth,
                "Accept": accept,
            },
        )

        try:
            with OPENER.open(request, timeout=8) as response:
                raw = response.read()
                return json.loads(raw) if raw else None

        except HTTPError as exc:
            with exc:
                detail = exc.read(4096).decode(
                    "utf-8", errors="replace"
                )

            raise OperationalError(
                f"RabbitMQ HTTP {method} {path}: "
                f"status={exc.code}, "
                f"reason={exc.reason}, "
                f"body={detail!r}"
            ) from exc

    def cli(self, *arguments):
        return json.loads(self.env.exec("rabbitmq", "rabbitmqctl", "-q", *arguments,
                                        "--formatter", "json", timeout=25))

    def validate_topology(self):
        self.env.exec("rabbitmq", "rabbitmq-diagnostics", "-q", "check_running", timeout=20)
        require(self.env.exec("rabbitmq", "rabbitmq-diagnostics", "-q", "server_version", timeout=20) == "4.2.9",
                "Unexpected RabbitMQ version; quorum counter semantics must be revalidated")
        require(self.api("/whoami")["name"] == "ops_user", "Wrong RabbitMQ management user")
        vhosts = self.api("/vhosts")
        require({v["name"] for v in vhosts} == {VHOST}, "Unexpected accessible RabbitMQ vhosts")
        # Management identity is tied to the validated local container port/volume.
        for category, keys in (
            ("queues", ("name", "vhost", "durable", "auto_delete", "arguments")),
            ("exchanges", ("name", "vhost", "type", "durable", "auto_delete", "internal", "arguments")),
            ("bindings", ("source", "vhost", "destination", "destination_type", "routing_key", "arguments")),
            ("policies", ("name", "vhost", "pattern", "apply-to", "definition", "priority")),
        ):
            actual = self.api(f"/{category}/{VHOST}")
            if category == "exchanges":
                actual = [r for r in actual if r["name"] and not r["name"].startswith("amq.")]
            if category == "bindings":
                actual = [r for r in actual if r["source"]]
            require(normalized(actual, keys) == normalized(self.definitions[category], keys),
                    f"Unexpected RabbitMQ {category}")
        require(self.cli("list_operator_policies", "-p", VHOST) == [], "Unexpected RabbitMQ operator policies")
        self.snapshot()

    def snapshot(self):
        # RabbitMQ 4.2.9: quorum total includes ready, checked-out and
        # retained dead-letter messages (rabbit_fifo:messages_total/1).
        # The CLI does not expose messages_dlx directly in this release.
        # Derive the residual from the same counters; never ignore it.
        rows = self.cli("list_queues", "-p", VHOST, "name", "type", "state",
                        "messages", "messages_ready", "messages_unacknowledged", "consumers")
        require(isinstance(rows, list) and len(rows) == 16 and {r["name"] for r in rows} == QUEUES,
                "Unexpected/missing RabbitMQ queues")
        queues = {}
        for r in rows:
            name = r["name"]
            retry = name in RETRIES
            require(r["type"] == ("quorum" if retry else "classic") and r["state"] == "running",
                    f"Queue not ready: {name}")
            ready, unacked, total = (count(r, field) for field in ("messages_ready", "messages_unacknowledged", "messages"))
            require(total >= ready + unacked and (retry or total == ready + unacked),
                    f"Inconsistent RabbitMQ counters: {name}")
            queues[name] = {"ready": ready, "unacked": unacked, "total": total,
                            "consumers": count(r, "consumers"),
                            "dlx_pending": total - ready - unacked if retry else 0}
        connections = self.cli("list_connections", "user", "vhost", "channels")
        require(isinstance(connections, list), "Incomplete RabbitMQ connection observation")
        connections = sorted((r["user"], r["vhost"], count(r, "channels")) for r in connections)
        require(all(vhost == VHOST for _, vhost, _ in connections), "Unexpected broker connections")
        return {"queues": dict(sorted(queues.items())), "connections": connections}

    @staticmethod
    def depth(row):
        # Total may already include pending dead-lettered messages. Do not double count.
        return max(row["total"], row["ready"] + row["unacked"] + row["dlx_pending"])

    @classmethod
    def empty(cls, snapshot):
        return all(cls.depth(row) == 0 for row in snapshot["queues"].values())

    @staticmethod
    def ready_snapshot(snapshot):
        return (all(row["consumers"] == int(name in MAIN) for name, row in snapshot["queues"].items())
                and snapshot["connections"] == sorted((f"{role}_user", VHOST, 2) for role in ROLES))

    def ready(self):
        return self.ready_snapshot(self.snapshot())

    @staticmethod
    def idle(snapshot):
        return (not snapshot["connections"] and all(row["consumers"] == 0 and row["unacked"] == 0
                                                   for row in snapshot["queues"].values()))

    @classmethod
    def require_idle(cls, snapshot):
        require(cls.idle(snapshot), "Broker still has clients, consumers or unacked deliveries")

    def drain_and_purge(self):
        self.env.require_stopped()
        self.validate_topology()
        started = time.monotonic()
        deadline = started + 90
        quiet_since = None
        samples = 0
        # Allow TTLs to expire and DLX confirmations to finish before purge.
        # 35 s covers the 30 s TTL plus the 5 s quorum metrics tick.
        while time.monotonic() < deadline:
            snap = self.snapshot()
            if self.idle(snap) and all(self.depth(snap["queues"][q]) == 0 for q in RETRIES):
                quiet_since = quiet_since if quiet_since is not None else time.monotonic()
                samples += 1
                if samples >= 3 and time.monotonic() - quiet_since >= 10 and time.monotonic() - started >= 35:
                    break
            else:
                quiet_since, samples = None, 0
            time.sleep(1)
        else:
            raise OperationalError("Retry/DLX drain deadline exceeded")
        self.env.require_stopped()
        self.require_idle(self.snapshot())
        for name in sorted(RETRIES) + sorted(QUEUES - RETRIES):
            self.api(f"/queues/{VHOST}/{quote(name, safe='')}/contents", method="DELETE")
        quiet_since, samples = None, 0
        while time.monotonic() < deadline:
            snap = self.snapshot()
            self.require_idle(snap)
            if self.empty(snap):
                quiet_since = quiet_since if quiet_since is not None else time.monotonic()
                samples += 1
                if samples >= 3 and time.monotonic() - quiet_since >= 10:
                    self.validate_topology()
                    final = self.snapshot()
                    self.require_idle(final)
                    require(self.empty(final), "RabbitMQ repopulated after purge")
                    print("RabbitMQ: all 16 queues drained and empty", flush=True)
                    return
            else:
                # Wait out stale counters, but never purge again to hide a late transfer.
                quiet_since, samples = None, 0
            time.sleep(1)
        raise OperationalError("RabbitMQ empty observation deadline exceeded")

    @classmethod
    def diagnostics(cls, snapshot):
        q = snapshot["queues"]
        return {**snapshot, "ready": sum(r["ready"] for r in q.values()),
                "unacked": sum(r["unacked"] for r in q.values()),
                "retry_messages": sum(cls.depth(q[name]) for name in RETRIES),
                "retry_dlx_pending": sum(q[name]["dlx_pending"] for name in RETRIES),
                "retry_dlx_observation": "quorum_total_minus_ready_and_unacked",
                "active_messages": sum(cls.depth(q[name]) for name in MAIN | RETRIES),
                "dlq_messages": sum(cls.depth(q[name]) for name in DLQS),
                "unroutable_messages": cls.depth(q[UNROUTABLE]),
                "consumers_ready": cls.ready_snapshot(snapshot)}
