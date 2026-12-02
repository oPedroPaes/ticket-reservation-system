from copy import deepcopy
from types import SimpleNamespace

import pytest

from tests.experiment.config import FaultSpec
from tests.experiment.faults.guards import GuardError
from tests.experiment.faults.timeline import FaultTimeline

from tests.experiment.faults.operational_docker import (
    OperationalDocker,
    run_container_fault,
)


class Identity:
    def __init__(self):
        self.spec = SimpleNamespace(
            scenario="B",
            services={"app", "postgres", "redis"},
        )

        self.records = {
            service: {
                "Id": f"id-{service}",
                "State": {
                    "Running": True,
                    "StartedAt": "original",
                },
            }
            for service in self.spec.services
        }

        self.baseline = deepcopy(self.records)

    def verify(self, *, fault_service=None, observe_broker_cascade=False):
        for name, row in self.records.items():
            if row["Id"] != self.baseline[name]["Id"]:
                raise GuardError("Container replaced")

            if name != fault_service:
                if row["State"]["StartedAt"] != self.baseline[name]["State"]["StartedAt"]:
                    raise GuardError("Unexpected component restart")
                if not row["State"]["Running"] and not (
                    observe_broker_cascade and name.endswith("-worker")
                ):
                    raise GuardError("Unexpected stopped component")

        return deepcopy(self.records)


class Probes:
    def __init__(self):
        self.identity = {
            "revisions": ("rev-1",),
            "redis_id": "original",
        }

        self.error = None
        self.down = True

    def proof(self, records, *, require_http=True):
        if self.error is not None:
            raise self.error

        return deepcopy(self.identity)

    def unavailable(self, service, records):
        return self.down


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def sleep(self, seconds):
        self.t += seconds


def setup():
    identity = Identity()
    probes = Probes()
    calls = []

    def execute(*args):
        calls.append(args)

        service = args[-1].removeprefix("id-")

        state = identity.records[service]["State"]

        if args[1] in ("kill", "stop"):
            state["Running"] = False

        if args[1] == "start":
            state["Running"] = True
            state["StartedAt"] = "restarted"

            if service == "redis":
                probes.identity["redis_id"] = "new"

        return ""

    docker = OperationalDocker(
        identity, probes,
        execute=execute,
    )

    return docker, identity, probes, calls


def test_redis_intervention_uses_original_id():
    docker, identity, probes, calls = setup()

    clock = Clock()

    timeline = FaultTimeline(
        "redis_restart", 10,
        t0_monotonic=0,
        clock=clock,
    )

    run_container_fault(
        FaultSpec("redis_restart", 30, 10),
        timeline,
        docker,
        clock=clock,
        sleep=clock.sleep,
    )

    assert calls == [
        ("docker", "stop", "--time", "30", "id-redis"),
        ("docker", "start", "id-redis"),
    ]

    assert docker.active is None
    assert not docker.failed

    assert identity.baseline["redis"]["State"]["StartedAt"] == "restarted"

    assert timeline.to_dict()["observed_unavailable_s"] == 10


def test_identity_probe_failure_prevents_intervention():
    docker, _, probes, calls = setup()

    probes.error = GuardError("Wrong database")

    with pytest.raises(GuardError, match="Wrong database"):
        docker.act("redis", "stop")

    assert calls == []
    assert docker.active is None


def test_cannot_restore_another_component():
    docker, _, _, calls = setup()

    docker.act("redis", "stop")

    with pytest.raises(GuardError, match="target differs"):
        docker.act("postgres", "start")

    assert len(calls) == 1


def test_replacement_container_not_restored():
    docker, identity, _, calls = setup()

    docker.act("redis", "stop")

    identity.records["redis"]["Id"] = "replacement"

    with pytest.raises(GuardError, match="replaced"):
        docker.act("redis", "start")

    assert len(calls) == 1


def test_nested_intervention_rejected():
    docker, _, _, calls = setup()

    docker.act("redis", "stop")

    with pytest.raises(GuardError, match="active"):
        docker.act("postgres", "kill")

    assert len(calls) == 1


def test_revision_change_prevents_readiness():
    docker, _, probes, _ = setup()

    docker.act("redis", "stop")
    assert docker.unavailable("redis")

    docker.act("redis", "start")

    probes.identity["revisions"] = ("changed",)

    with pytest.raises(GuardError, match="revision changed"):
        docker.ready("redis")

    assert docker.active == "redis"


def test_redis_restart_requires_new_identity():
    docker, _, probes, _ = setup()

    docker.act("redis", "stop")
    assert docker.unavailable("redis")

    docker.act("redis", "start")

    probes.identity["redis_id"] = "original"

    with pytest.raises(GuardError, match="identity not observed"):
        docker.ready("redis")


def test_unexpected_redis_change_after_app_restart():
    docker, _, probes, _ = setup()

    docker.act("app", "kill")
    assert docker.unavailable("app")

    docker.act("app", "start")

    probes.identity["redis_id"] = "unexpected"

    with pytest.raises(GuardError, match="Unexpected Redis"):
        docker.ready("app")


def test_early_restart_invalidates_intervention():
    docker, identity, _, _ = setup()

    docker.act("redis", "stop")
    assert docker.unavailable("redis")

    identity.records["redis"]["State"]["Running"] = True

    with pytest.raises(GuardError, match="Unexpected restart"):
        docker.is_running("redis")


def test_failed_readiness_probe_is_not_success():
    docker, _, probes, _ = setup()

    docker.act("redis", "stop")
    docker.act("redis", "start")

    probes.error = RuntimeError("Not ready")

    assert docker.ready("redis") is False
    assert docker.active == "redis"


def test_missing_outage_confirmation_restores_component():
    docker, identity, probes, calls = setup()

    probes.down = False
    clock = Clock()

    timeline = FaultTimeline(
        "redis_restart", 10,
        t0_monotonic=0,
        clock=clock,
    )

    with pytest.raises(GuardError, match="indisponibilidade"):
        run_container_fault(
            FaultSpec("redis_restart", 30, 10),
            timeline,
            docker,
            clock=clock,
            sleep=clock.sleep,
            confirm_timeout_s=1,
        )

    assert identity.records["redis"]["State"]["Running"]
    assert docker.failed
    assert len(calls) == 2
    assert timeline.marks.get("unavailability_confirmed") is None


def test_unsupported_fault_cannot_execute_docker():
    docker, _, _, calls = setup()

    timeline = FaultTimeline(
        "amqp_duplicate", 10,
        t0_monotonic=0,
    )

    with pytest.raises(GuardError, match="Unsupported"):
        run_container_fault(
            FaultSpec("amqp_duplicate", 30, 10),
            timeline,
            docker,
        )

    assert calls == []


def test_redis_ready_callback_precedes_global_readiness():
    docker, _, probes, _ = setup()
    observed = []

    probes.redis_identity = lambda records: "new"

    docker._on_redis_ready = (
        lambda timestamp, run_id:
        observed.append((timestamp, run_id))
    )

    docker._clock = lambda: 123.0

    docker.act("redis", "stop")
    assert docker.unavailable("redis")

    docker.act("redis", "start")

    probes.error = RuntimeError("global readiness pending")

    assert docker.ready("redis") is False
    assert observed == [(123.0, "new")]

    assert docker.ready("redis") is False
    assert len(observed) == 1

    probes.error = None

    assert docker.ready("redis")
    assert len(observed) == 1


def test_restore_timestamp_precedes_start():
    docker, _, _, calls = setup()

    marks = []

    docker._clock = lambda: 120.0

    docker._on_restore_requested = lambda t: marks.append(
        (t, len(calls))
    )

    docker.act("redis", "stop")
    docker.act("redis", "start")

    assert marks == [(120.0, 1)]
    assert calls[-1][1] == "start"


def test_restoration_attempted_even_if_callback_fails():
    docker, identity, _, calls = setup()

    def broken(timestamp):
        raise RuntimeError("instrument failure")

    docker._on_restore_requested = broken

    docker.act("redis", "stop")

    with pytest.raises(RuntimeError, match="instrument failure"):
        docker.act("redis", "start")

    assert calls[-1][1] == "start"
    assert identity.records["redis"]["State"]["Running"]


def test_failed_authorization_does_not_mark_restoration():
    docker, _, probes, calls = setup()
    probes.error = GuardError("Wrong database")
    clock = Clock()
    tl = FaultTimeline("postgres_restart", 10, t0_monotonic=0, clock=clock)
    with pytest.raises(GuardError, match="Wrong database"):
        run_container_fault(FaultSpec("postgres_restart", 30, 10), tl, docker,
                            clock=clock, sleep=clock.sleep)
    assert calls == []
    assert "restore_start" not in tl.marks
    assert "ready_effective" not in tl.marks


def test_c_postgres_recovery_does_not_depend_on_global_http():
    docker, identity, probes, _ = setup()
    identity.spec.scenario = "C"
    observed = []
    original = probes.proof

    def proof(records, *, require_http=True):
        observed.append(require_http)
        if require_http:
            raise RuntimeError("HTTP saturated")
        return original(records, require_http=False)

    probes.proof = proof
    docker.act("postgres", "stop")
    assert docker.unavailable("postgres")
    docker.act("postgres", "start")
    assert docker.ready("postgres")
    assert observed == [False, False]


def test_readiness_failure_retains_diagnostic():
    docker, _, probes, _ = setup()
    docker.act("postgres", "stop")
    docker.act("postgres", "start")
    probes.error = RuntimeError("specific unavailable endpoint")
    assert not docker.ready("postgres")
    assert docker.last_readiness_error == "RuntimeError: specific unavailable endpoint"
    assert docker.active == "postgres"


def broker_setup():
    docker, identity, probes, calls = setup()
    identity.spec.scenario = "C"
    for name in ("rabbitmq", "reservation-worker", "payment-worker", "ticket-worker"):
        identity.spec.services.add(name)
        identity.records[name] = {"Id": f"id-{name}", "State": {
            "Running": True, "StartedAt": "original",
        }}
    identity.baseline = deepcopy(identity.records)
    execute = docker._execute

    def cascade(*args):
        output = execute(*args)
        if args[1] == "stop" and args[-1] == "id-rabbitmq":
            identity.records["reservation-worker"]["State"].update(
                Running=False, ExitCode=1, OOMKilled=False,
                FinishedAt="2026-12-02T11:35:55Z",
            )
        return output

    docker._execute = cascade
    probes.broker_dependency_ready = lambda records: deepcopy(probes.identity)
    return docker, identity, probes, calls


def test_broker_cascade_preserved_without_worker_restart():
    docker, identity, probes, calls = broker_setup()
    clock = Clock()
    timeline = FaultTimeline("broker_offline", 10, t0_monotonic=0, clock=clock)
    run_container_fault(FaultSpec("broker_offline", 30, 10), timeline, docker,
                        clock=clock, sleep=clock.sleep)
    docker.verify_after_broker()
    assert calls == [
        ("docker", "stop", "--time", "30", "id-rabbitmq"),
        ("docker", "start", "id-rabbitmq"),
    ]
    assert not identity.records["reservation-worker"]["State"]["Running"]
    assert timeline.to_dict()["observed_unavailable_s"] == 10
    assert "ready_effective" in timeline.marks
    assert docker.cascade_observations["reservation-worker"]["exit_code"] == 1
    assert any("Parada de worker observada" in note for note in timeline.notes)


def test_broker_cascade_not_allowed_before_intervention():
    docker, identity, _, calls = broker_setup()
    identity.records["reservation-worker"]["State"]["Running"] = False
    with pytest.raises(GuardError, match="stopped"):
        docker.act("rabbitmq", "stop")
    assert not calls


def test_broker_cascade_does_not_allow_infrastructure_stop():
    docker, identity, _, _ = broker_setup()
    docker.act("rabbitmq", "stop")
    identity.records["postgres"]["State"]["Running"] = False
    with pytest.raises(GuardError, match="stopped"):
        docker.unavailable("rabbitmq")


def test_broker_cascade_does_not_allow_worker_restart():
    docker, identity, _, _ = broker_setup()
    docker.act("rabbitmq", "stop")
    assert docker.unavailable("rabbitmq")
    docker.act("rabbitmq", "start")
    assert docker.ready("rabbitmq")
    identity.records["reservation-worker"]["State"].update(
        Running=True, StartedAt="restarted",
    )
    with pytest.raises(GuardError, match="restart"):
        docker.verify_after_broker()


def test_broker_cascade_late_worker_exit_recorded():
    docker, identity, _, _ = broker_setup()
    docker.act("rabbitmq", "stop")
    assert docker.unavailable("rabbitmq")
    docker.act("rabbitmq", "start")
    assert docker.ready("rabbitmq")
    identity.records["ticket-worker"]["State"]["Running"] = False
    docker.verify_after_broker()
    assert set(docker.cascade_observations) == {"reservation-worker", "ticket-worker"}
