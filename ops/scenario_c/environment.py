"""Guard the exact local Compose deployment before administering it."""
import asyncio
import json
import os
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.request import build_opener, ProxyHandler, HTTPRedirectHandler
from uuid import uuid4

from ops.common import connect_database, connect_redis
from ops.scenario_c.config import APPLICATIONS, HTTP, INFRA, ROLES, ROOT, TABLES
from ops.scenario_c.operational_lock import OperationalError


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise OperationalError("Unexpected HTTP redirect")


OPENER = build_opener(ProxyHandler({}), NoRedirect())


def require(condition, message):
    if not condition:
        raise OperationalError(message)


def command(*args, timeout=45):
    return subprocess.run(args, cwd=ROOT, check=True, text=True,
                          stdout=subprocess.PIPE, timeout=timeout).stdout.strip()


def local_docker():
    # Never accept a TCP/SSH daemon for these loopback-bound tools.
    host = os.environ.get("DOCKER_HOST")
    if host:
        require(host.startswith("unix://"), "Docker daemon is not local")
    context = json.loads(command("docker", "context", "inspect"))[0]
    require(context["Endpoints"]["docker"]["Host"].startswith("unix://"),
            "Docker context is not local")


class Environment:
    def __init__(self, target):
        self.target = target
        local_docker()
        command(*target.compose, "config", "--quiet")
        self.containers = self.inventory()
        self.identity = self.identity_of(self.containers)
        self.redis_id = None
        self.revisions = {}

    def inventory(self):
        ids = command("docker", "ps", "-aq", "--filter",
                      f"label=com.docker.compose.project={self.target.project}").splitlines()
        require(len(ids) == 9, "Expected exactly nine Scenario C containers")
        records = json.loads(command("docker", "inspect", *ids))
        services = {}
        for row in records:
            labels = row["Config"]["Labels"]
            name = labels.get("com.docker.compose.service")
            require(name in APPLICATIONS + INFRA and name not in services,
                    "Unknown or duplicated Compose service")
            require(labels.get("com.docker.compose.project") == self.target.project,
                    "Wrong Compose project")
            files = labels.get("com.docker.compose.project.config_files", "").split(",")
            require(tuple(Path(p).resolve() for p in files) == self.target.files,
                    "Unexpected Compose configuration files")
            require(labels.get("com.docker.compose.oneoff", "False").lower() == "false",
                    "Unexpected one-off container")
            expected = self.target.ports.get(name, {})
            bindings = row["HostConfig"].get("PortBindings") or {}
            require(bindings == {f"{internal}/tcp": [{"HostIp": "127.0.0.1", "HostPort": str(port)}]
                                 for internal, port in expected.items()},
                    f"Unexpected port bindings: {name}")
            if name in INFRA:
                require(all(row["NetworkSettings"]["Ports"].get(f"{internal}/tcp") ==
                            [{"HostIp": "127.0.0.1", "HostPort": str(port)}]
                            for internal, port in expected.items()), f"Actual port binding differs: {name}")
                dest = {"postgres": "/var/lib/postgresql/data", "redis": "/data",
                        "rabbitmq": "/var/lib/rabbitmq"}[name]
                volume = f"{self.target.project}_{name}-data"
                mounts = [m for m in row["Mounts"] if m["Destination"] == dest]
                require(len(mounts) == 1 and mounts[0]["Type"] == "volume"
                        and mounts[0]["Name"] == volume and mounts[0]["RW"],
                        f"Unexpected data volume: {name}")
                metadata = json.loads(command("docker", "volume", "inspect", volume))[0]
                require(metadata["Labels"].get("com.docker.compose.project") == self.target.project
                        and metadata["Labels"].get("com.docker.compose.volume") == f"{name}-data",
                        f"Unexpected volume ownership: {name}")
                require(row["State"]["Running"], f"Infrastructure is stopped: {name}")
            services[name] = row
        require(set(services) == set(APPLICATIONS + INFRA), "Incomplete service set")
        return services

    @staticmethod
    def identity_of(containers):
        return {name: (row["Id"], row["State"]["StartedAt"] if name in INFRA else None)
                for name, row in containers.items()}

    def check_identity(self):
        current = self.inventory()
        require(self.identity_of(current) == self.identity, "Container identity changed")
        self.containers = current

    def exec(self, service, *args, timeout=45):
        return command("docker", "exec", self.containers[service]["Id"], *args, timeout=timeout)

    @contextmanager
    def database(self, role):
        # Prove the host connection reaches the exact container using a unique
        # live backend token. The local owner is used only for this read-only check.
        token = "c9-" + uuid4().hex
        with connect_database("C", database=role) as conn:
            conn.execute("SELECT set_config('application_name', %s, false)", (token,))
            pid, db, user = conn.execute("SELECT pg_backend_pid(), current_database(), current_user").fetchone()
            require(db == f"{role}_db" and user == "ops_user", "Incorrect PostgreSQL identity")
            proof = self.exec("postgres", "psql", "-X", "-U", "postgres", "-d", db,
                              "-At", "-v", "ON_ERROR_STOP=1", "-c",
                              "SELECT count(*) FROM pg_stat_activity "
                              f"WHERE pid={int(pid)} AND application_name='{token}' AND usename='ops_user' "
                              f"AND datname='{db}'")
            require(proof == "1", "PostgreSQL endpoint does not match the Compose container")
            conn.commit()
            yield conn

    def check_database(self, role):
        with self.database(role) as conn:
            actual = {row[0] for row in conn.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname='public'").fetchall()}
            expected = set(TABLES[role]) | {"alembic_version"}
            if role == "payment":
                expected.add("test_payment_fault")
            require(actual == expected, f"Unexpected table set: {role}")
            versions = tuple(conn.execute("SELECT version_num FROM public.alembic_version ORDER BY version_num").fetchall())
            require(bool(versions), f"Missing Alembic revision: {role}")
            if role in self.revisions:
                require(self.revisions[role] == versions, "Alembic revision changed")
            else:
                self.revisions[role] = versions
            for table in expected - {"alembic_version"}:
                require(conn.execute("SELECT has_table_privilege(current_user, %s, 'SELECT') "
                                     "AND has_table_privilege(current_user, %s, 'TRUNCATE') "
                                     "AND has_table_privilege(current_user, %s, 'INSERT')",
                                     (f"public.{table}",)*3).fetchone()[0],
                        f"Operational privileges missing: {role}.{table}")

    def check_redis(self):
        async def host_id():
            from ops.redis_diagnostics import validate_run_id
            async with connect_redis("C") as client:
                require(await client.ping() is True, "Redis PING failed")
                return validate_run_id(await client.info("server"))
        local = self.exec("redis", "redis-cli", "--raw", "INFO", "server")
        ids = [line.split(":", 1)[1].strip() for line in local.splitlines() if line.startswith("run_id:")]
        run_id = asyncio.run(host_id())
        require(ids == [run_id], "Redis endpoint does not match Compose container")
        if self.redis_id is not None:
            require(run_id == self.redis_id, "Redis server identity changed")
        self.redis_id = run_id

    def preflight(self, broker):
        self.check_identity()
        for role in ROLES:
            self.check_database(role)
        self.check_redis()
        broker.validate_topology()

    def stop(self):
        self.check_identity()
        # Stop ingress first, then all mutating background tasks.
        for group in (HTTP, tuple(n for n in APPLICATIONS if n not in HTTP)):
            command("docker", "stop", "--time", "30", *(self.containers[n]["Id"] for n in group), timeout=90)
        self.require_stopped()

    def require_stopped(self):
        self.check_identity()
        require(not any(self.containers[n]["State"]["Running"] for n in APPLICATIONS),
                "Application processes are still running")

    def start(self, broker):
        self.require_stopped()
        command("docker", "start", *(self.containers[n]["Id"] for n in APPLICATIONS), timeout=90)
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            self.check_identity()
            if all(self.containers[n]["State"]["Running"] for n in APPLICATIONS):
                try:
                    for name in HTTP:
                        port = self.target.ports[name][8000]
                        with OPENER.open(f"http://127.0.0.1:{port}/health", timeout=5) as response:
                            require(response.status == 200 and json.load(response)["status"] == "healthy", "HTTP not ready")
                    if broker.ready():
                        return
                except (OSError, OperationalError, ValueError, KeyError, subprocess.SubprocessError):
                    pass
            time.sleep(1)
        raise OperationalError("Readiness deadline exceeded")

    def stop_after_failure(self):
        # Best effort only, never operate on a replacement deployment.
        try:
            self.stop()
        except Exception as exc:
            print(f"Could not prove all applications stopped: {type(exc).__name__}", file=sys.stderr)
