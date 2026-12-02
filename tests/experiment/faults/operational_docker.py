"""Guarded container interventions using immutable deployment IDs."""

import time

from copy import deepcopy

from .guards import GuardError
from .operational_identity import CASCADE_WORKERS, require
from .injectors import (
    InjectionContext,
    ContainerOutage,
    build_injector,
)


class OperationalDocker:
    def __init__(
        self, identity, probes, *, execute,
        on_redis_ready=None,
        on_restore_requested=None,
        clock=time.monotonic,
    ):
        self.identity = identity
        self.probes = probes
        self._execute = execute
        self._on_redis_ready = on_redis_ready
        self._on_restore_requested = on_restore_requested
        self.restore_requested_at = None
        self.stop_requested_at = None
        self.stop_completed_at = None
        self._clock = clock
        self.redis_ready_at = None

        self.active = None
        self.before = None

        self.down_seen = False
        self.restore_sent = False
        self.failed = False
        self.last_readiness_error = None
        self.broker_cascade = False
        self.cascade_observations = {}
        self.timeline = None

    def _service(self, logical):
        service = logical.replace("_", "-")

        require(
            service in self.identity.spec.services,
            "Unauthorized component",
        )

        return service

    def _records(self):
        if not self.broker_cascade:
            return self.identity.verify(fault_service=self.active)

        records = self.identity.verify(
            fault_service=self.active, observe_broker_cascade=True,
        )
        for worker in sorted(CASCADE_WORKERS):
            state = records[worker]["State"]
            if state["Running"]:
                require(worker not in self.cascade_observations,
                        f"Worker reiniciado sem autorização: {worker}")
            elif worker not in self.cascade_observations:
                observed = {
                    "service": worker,
                    "container_id": records[worker]["Id"],
                    "observed_monotonic": self._clock(),
                    "exit_code": state.get("ExitCode"),
                    "oom_killed": state.get("OOMKilled"),
                    "finished_at": state.get("FinishedAt"),
                }
                self.cascade_observations[worker] = observed
                if self.timeline is not None:
                    self.timeline.note(f"Parada de worker observada após solicitação de parada do broker: {observed}")
        return records

    def verify_after_broker(self):
        """Revalida o inventário após a auditoria, sem reiniciar workers."""
        if self.broker_cascade and not self.failed:
            require(self.active is None, "Restauração RabbitMQ incompleta")
            self._records()


    def is_running(self, logical):
        service = self._service(logical)

        row = self._records()[service]
        running = row["State"]["Running"]

        if service == self.active:
            if not running:
                self.down_seen = True

            if (
                running
                and self.down_seen
                and not self.restore_sent
            ):
                self.failed = True

                raise GuardError(
                    "Unexpected restart before restoration"
                )

        return running

    def _intervention_proof(self, service, records):
        return self.probes.proof(records, require_http=False)

    def act(self, logical, action):
        service = self._service(logical)

        require(
            action in ("stop", "kill", "start"),
            "Unauthorized Docker action",
        )

        if action in ("stop", "kill"):
            require(
                not self.failed and self.active is None,
                "Another intervention is active or failed",
            )

            records = self.identity.verify()

            proof = self._intervention_proof(service, records)

            # Revalidate after endpoint identity checks.
            records = self.identity.verify()

            self.before = deepcopy(proof)
            self.active = service
            self.down_seen = False
            self.restore_sent = False
            self.redis_ready_at = None

            cid = records[service]["Id"]

            if action == "kill":
                args = (
                    "docker", "kill",
                    "--signal", "SIGKILL", cid,
                )
            else:
                args = (
                    "docker", "stop",
                    "--time", "30", cid,
                )

            self.stop_requested_at = self._clock()
            self.broker_cascade = (
                self.identity.spec.scenario == "C" and service == "rabbitmq"
            )

            try:
                return 0, self._execute(*args)
            finally:
                self.stop_completed_at = self._clock()

        require(
            self.active == service,
            "Restoration target differs from intervention",
        )

        records = self._records()
        row = records[service]

        require(
            not row["State"]["Running"],
            "Restoration target is already running",
        )

        self.down_seen = True
        self.restore_sent = True

        self.restore_requested_at = self._clock()

        # Restore the component even when instrumentation
        # fails while registering the timestamp.
        try:
            if (
                service == "redis"
                and self._on_restore_requested is not None
            ):
                self._on_restore_requested(
                    self.restore_requested_at
                )
        finally:
            output = self._execute(
                "docker", "start", row["Id"]
            )

        return 0, output

    def unavailable(self, logical):
        service = self._service(logical)

        require(
            self.active == service,
            "No matching active intervention",
        )

        records = self._records()

        if records[service]["State"]["Running"]:
            return False

        self.down_seen = True

        return self.probes.unavailable(
            service, records,
        )

    def ready(self, logical):
        service = self._service(logical)

        if self.active is None:
            raise GuardError("No matching restoration")

        require(
            self.active == service,
            "No matching restoration",
        )

        records = self._records()
        state = records[service]["State"]

        if not state["Running"]:
            return False

        require(self.down_seen, "No observed component outage")

        health = state.get("Health")

        if health is not None and health["Status"] != "healthy":
            self.last_readiness_error = f"{service}: health={health['Status']}"
            return False

        if self.down_seen:
            require(
                self.restore_sent,
                "Uncontrolled component restart",
            )

            require(
                state["StartedAt"]
                != self.identity.baseline[service]["State"]["StartedAt"],
                "Restart evidence missing",
            )

        if (
            service == "redis"
            and self.down_seen
            and self._on_redis_ready is not None
            and self.redis_ready_at is None
        ):
            try:
                run_id = self.probes.redis_identity(records)
            except Exception as exc:
                self.last_readiness_error = f"{type(exc).__name__}: {exc}"
                return False

            require(
                run_id != self.before["redis_id"],
                "Redis restart identity not observed",
            )

            self.redis_ready_at = self._clock()

            self._on_redis_ready(
                self.redis_ready_at,
                run_id,
            )

        # Em C, o fim da falha PostgreSQL mede a dependência novamente
        # acessível, não a saúde simultânea dos HTTP e dos consumidores.
        # A prova rápida exige preparação anterior, os três bancos,
        # revisões esperadas, Redis e os mesmos contêineres.
        dependency_ready = service == "redis" or (
            self.identity.spec.scenario == "C" and service == "postgres"
        )
        try:
            if service == "rabbitmq" and self.broker_cascade:
                after = self.probes.broker_dependency_ready(records)
            else:
                after = self.probes.proof(
                    records, require_http=not dependency_ready
                )

        except Exception as exc:
            self.last_readiness_error = f"{type(exc).__name__}: {exc}"
            return False

        require(
            after["revisions"] == self.before["revisions"],
            "Database revision changed",
        )

        if service == "redis" and self.down_seen:
            require(
                after["redis_id"] != self.before["redis_id"],
                "Redis restart identity not observed",
            )
        else:
            require(
                after["redis_id"] == self.before["redis_id"],
                "Unexpected Redis identity change",
            )

        current = self._records()

        # Adopt the new start time only after complete validation.
        self.identity.baseline = deepcopy(current)

        self.active = None
        self.before = None
        self.down_seen = False
        self.restore_sent = False

        return True


CONTAINER_FAULTS = frozenset({
    "app_kill",
    "postgres_restart",
    "redis_restart",
    "payment_worker_down",
    "broker_offline",
})


def run_container_fault(spec, timeline, docker, **timing):
    """Execute only supported container faults."""

    require(
        spec.name in CONTAINER_FAULTS,
        "Unsupported container fault",
    )

    ctx = InjectionContext(
        docker,
        timeline,
        docker.identity.spec.scenario,
        **timing,
    )

    injector = build_injector(spec, ctx)

    require(
        isinstance(injector, ContainerOutage),
        "Unexpected injector type",
    )

    ctx.probe_unavailable = (
        lambda: docker.unavailable(injector.target)
    )

    ctx.restore_required = lambda: docker.stop_requested_at is not None

    ctx.probe_ready = (
        lambda: docker.ready(injector.target)
    )

    docker.timeline = timeline
    try:
        injector.run()

    except BaseException:
        docker.failed = True
        raise
    finally:
        timeline.note(
            f"stop_requested_monotonic={docker.stop_requested_at}"
        )
        timeline.note(
            f"stop_completed_monotonic={docker.stop_completed_at}"
        )
        if docker.last_readiness_error is not None:
            timeline.note(
                f"Última sonda de prontidão malsucedida: {docker.last_readiness_error}"
            )
        if spec.name == "postgres_restart" and docker.identity.spec.scenario == "C":
            timeline.note(
                "ready_effective: prontidão da dependência PostgreSQL "
                "(três bancos e identidade preservada), não recuperação "
                "global HTTP/mensageria."
            )

        if spec.name == "broker_offline":
            timeline.note(
                "ready_effective: prontidão do RabbitMQ e sua topologia, "
                "não recuperação dos consumidores. Workers parados não são "
                "reiniciados pelo instrumento; a auditoria global é obrigatória."
            )
