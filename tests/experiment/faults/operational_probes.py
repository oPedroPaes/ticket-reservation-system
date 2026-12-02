"""Live identity and readiness probes for benchmark deployments."""

import asyncio
import json
import socket

from uuid import uuid4

from ops.common import connect_database, connect_redis
from ops.redis_diagnostics import validate_run_id
from ops.scenario_c.broker import Broker
from ops.scenario_c.config import Target, target
from ops.scenario_c.environment import (
    Environment,
    OPENER,
    command,
)

from .guards import GuardError
from .operational_identity import require


class OperationalProbes:
    def __init__(self, identity):
        self.identity = identity
        self.spec = identity.spec

    def _exec(self, records, service, *args):
        return command(
            "docker", "exec",
            records[service]["Id"],
            *args,
        )

    def _database_ab(self, records):
        token = "benchmark-" + uuid4().hex

        with connect_database(self.spec.scenario) as conn:
            conn.execute(
                "SELECT set_config('application_name', %s, false)",
                (token,),
            )

            pid, database, user = conn.execute(
                "SELECT pg_backend_pid(), current_database(), current_user"
            ).fetchone()

            require(
                database == "ticket" and user == "ticket",
                "Unexpected PostgreSQL identity",
            )

            proof = self._exec(
                records,
                "postgres",
                "psql", "-X",
                "-U", "ticket",
                "-d", "ticket",
                "-At", "-v", "ON_ERROR_STOP=1",
                "-c",
                "SELECT count(*) FROM pg_stat_activity "
                f"WHERE pid={int(pid)} "
                f"AND application_name='{token}' "
                "AND datname='ticket' "
                "AND usename='ticket'",
            )

            require(
                proof == "1",
                "PostgreSQL endpoint identity mismatch",
            )

            revisions = tuple(
                row[0]
                for row in conn.execute(
                    "SELECT version_num FROM public.alembic_version "
                    "ORDER BY version_num"
                ).fetchall()
            )

            require(
                bool(revisions),
                "Missing database revision",
            )

            return revisions

    def redis_identity(self, records):
        async def host_run_id():
            async with connect_redis(self.spec.scenario) as client:
                require(
                    await client.ping() is True,
                    "Redis PING failed",
                )

                return validate_run_id(
                    await client.info("server")
                )

        output = self._exec(
            records,
            "redis",
            "redis-cli", "--raw", "INFO", "server",
        )

        ids = [
            line.split(":", 1)[1].strip()
            for line in output.splitlines()
            if line.startswith("run_id:")
        ]

        run_id = asyncio.run(host_run_id())

        require(
            ids == [run_id],
            "Redis endpoint identity mismatch",
        )

        return run_id

    def _http_ready(self):
        services = (
            ("app",)
            if self.spec.scenario in ("A", "B")
            else (
                "reservation-http",
                "payment-http",
                "ticket-http",
            )
        )

        for service in services:
            port = self.spec.ports[service][8000]

            with OPENER.open(
                f"http://127.0.0.1:{port}/health",
                timeout=5,
            ) as response:
                require(
                    response.status == 200,
                    f"HTTP not ready: {service}",
                )

                require(
                    json.load(response).get("status") == "healthy",
                    f"Application not healthy: {service}",
                )

    def proof(self, records, *, require_http=True):
        """Valida a identidade e a infraestrutura do ambiente.

        A saúde HTTP pode ser verificada separadamente durante
        intervenções Redis, pois a saturação da aplicação não
        deve impedir a observação da dependência.
        """

        if self.spec.scenario == "C":
            expected = Target(self.spec.project, False)

            require(
                target() == expected,
                "Unexpected operational target",
            )

            env = Environment(expected)
            broker = Broker(env)

            env.preflight(broker)

            require(
                {
                    service: row["Id"]
                    for service, row in env.containers.items()
                } == {
                    service: row["Id"]
                    for service, row in records.items()
                },
                "Operational identity differs from benchmark identity",
            )

            require(
                broker.ready(),
                "RabbitMQ consumers not ready",
            )

            result = {
                "revisions": dict(env.revisions),
                "redis_id": env.redis_id,
            }

        else:
            result = {
                "revisions": self._database_ab(records),
                "redis_id": (
                    self.redis_identity(records)
                    if self.spec.scenario == "B"
                    else None
                ),
            }

        if require_http:
            self._http_ready()

        return result

    def unavailable(self, service, records):
        """Require stopped container and observable endpoint outage."""

        require(
            service in records,
            "Unknown outage service",
        )

        if records[service]["State"]["Running"]:
            return False

        if service.endswith("-worker"):
            # Only Payment Worker outages are configured.
            require(
                service == "payment-worker"
                and self.spec.scenario == "C",
                "Unsupported worker outage",
            )

            # Environment permits application workers to be stopped,
            # provided all infrastructure remains running.
            env = Environment(
                Target(self.spec.project, False)
            )

            require(
                env.containers[service]["Id"]
                == records[service]["Id"],
                "Worker identity changed",
            )

            queues = Broker(env).snapshot()["queues"]

            return queues["payment.queue"]["consumers"] == 0

        ports = self.spec.ports[service]

        require(
            bool(ports),
            "Missing outage endpoint",
        )

        for port in ports.values():
            with socket.socket() as client:
                client.settimeout(1)

                if client.connect_ex(
                    ("127.0.0.1", port)
                ) == 0:
                    return False

        return True
