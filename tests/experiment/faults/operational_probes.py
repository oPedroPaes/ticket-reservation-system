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
        self._c_preflight = None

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

    def _redis_fault_proof_c(self, records):
        """Revalida as identidades relevantes sem repetir o preflight."""

        require(
            self._c_preflight is not None,
            "Preparação completa de C não registrada.",
        )

        ids = {
            service: row["Id"]
            for service, row in records.items()
        }

        require(
            ids == self._c_preflight["container_ids"],
            "Identidade dos contêineres alterada.",
        )

        revisions = {}

        for role in ("reservation", "payment", "ticket"):
            with connect_database("C", database=role) as conn:
                conn.execute("SET TRANSACTION READ ONLY")
                conn.execute(
                    "SET LOCAL statement_timeout = '2000ms'"
                )

                database, user = conn.execute(
                    "SELECT current_database(), current_user"
                ).fetchone()

                require(
                    database == f"{role}_db"
                    and user == "ops_user",
                    "Identidade PostgreSQL inválida.",
                )

                # Preserva a representação utilizada pelo
                # preflight operacional: tupla de registros.
                revisions[role] = tuple(
                    conn.execute(
                        "SELECT version_num "
                        "FROM public.alembic_version "
                        "ORDER BY version_num"
                    ).fetchall()
                )

        require(
            revisions == self._c_preflight["revisions"],
            "Revisões PostgreSQL alteradas.",
        )

        return {
            "revisions": revisions,
            "redis_id": self.redis_identity(records),
        }

    def proof(self, records, *, require_http=True):
        """Valida a identidade e a infraestrutura do ambiente.

        Na autorização sob carga, a identidade é revalidada sem
        exigir saúde HTTP. Em C, exige preparação completa anterior.
        A preparação e a recuperação completa continuam separadas.
        """

        if self.spec.scenario == "C":
            expected = Target(self.spec.project, False)

            require(
                target() == expected,
                "Unexpected operational target",
            )

            if not require_http:
                return self._redis_fault_proof_c(records)

            # Uma preparação malsucedida não autoriza novas intervenções.
            self._c_preflight = None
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

        if self.spec.scenario == "C":
            self._c_preflight = {
                "container_ids": {
                    service: row["Id"]
                    for service, row in records.items()
                },
                "revisions": dict(result["revisions"]),
            }

        return result

    def broker_dependency_ready(self, records):
        """Confirma a dependência restaurada sem exigir consumidores ativos."""
        result = self.proof(records, require_http=False)
        env = Environment(Target(self.spec.project, False))
        require(
            {name: row["Id"] for name, row in env.containers.items()}
            == {name: row["Id"] for name, row in records.items()},
            "Identidade operacional do RabbitMQ divergente",
        )
        Broker(env).validate_topology()
        env.check_identity()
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
