from contextlib import contextmanager
from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

from tests.experiment.faults import operational_probes
from tests.experiment.faults.guards import GuardError
from tests.experiment.faults.operational_docker import (
    OperationalDocker,
)
from tests.experiment.faults.operational_probes import (
    OperationalProbes,
)


def unavailable_http():
    raise HTTPError(
        "http://127.0.0.1:8002/health",
        503,
        "Service Unavailable",
        None,
        None,
    )


@pytest.fixture
def probes_c(monkeypatch):
    records = {
        "redis": {"Id": "redis-container"},
        "postgres": {"Id": "postgres-container"},
        "rabbitmq": {"Id": "rabbit-container"},
    }

    project = "ticket-reservation-scenario-c"

    revisions = {
        role: (("rev1",),)
        for role in ("reservation", "payment", "ticket")
    }

    identity = SimpleNamespace(
        spec=SimpleNamespace(
            scenario="C",
            project=project,
        )
    )

    env = SimpleNamespace(
        containers=records,
        revisions=revisions,
        redis_id="a" * 40,
        preflight=lambda broker: None,
    )

    monkeypatch.setattr(
        operational_probes,
        "target",
        lambda: operational_probes.Target(project, False),
    )

    monkeypatch.setattr(
        operational_probes,
        "Environment",
        lambda target: env,
    )

    monkeypatch.setattr(
        operational_probes,
        "Broker",
        lambda environment: SimpleNamespace(
            ready=lambda: True,
        ),
    )

    observed = dict(revisions)

    @contextmanager
    def connect(scenario, *, database):
        assert scenario == "C"

        def execute(sql):
            if sql.startswith("SELECT current_database"):
                return SimpleNamespace(
                    fetchone=lambda: (
                        f"{database}_db", "ops_user"
                    ),
                )

            if sql.startswith("SELECT version_num"):
                return SimpleNamespace(
                    fetchall=lambda: list(
                        observed[database]
                    ),
                )

            return None

        yield SimpleNamespace(execute=execute)

    monkeypatch.setattr(
        operational_probes,
        "connect_database",
        connect,
    )

    probes = OperationalProbes(identity)

    monkeypatch.setattr(
        probes,
        "_http_ready",
        lambda: None,
    )

    monkeypatch.setattr(
        probes,
        "redis_identity",
        lambda records: "b" * 40,
    )

    docker = OperationalDocker(
        identity,
        probes,
        execute=lambda *args: "",
    )

    return docker, probes, records, env, observed


def test_full_preparation_rejects_http_503(
    probes_c, monkeypatch
):
    _, probes, records, _, _ = probes_c

    monkeypatch.setattr(
        probes, "_http_ready", unavailable_http
    )

    with pytest.raises(HTTPError):
        probes.proof(records)


def test_redis_intervention_requires_previous_preflight(
    probes_c,
):
    docker, _, records, _, _ = probes_c

    with pytest.raises(GuardError):
        docker._intervention_proof("redis", records)


def test_redis_intervention_uses_fresh_identity(
    probes_c, monkeypatch
):
    docker, probes, records, env, _ = probes_c

    probes.proof(records)

    monkeypatch.setattr(
        probes, "_http_ready", unavailable_http
    )

    def forbidden(*args):
        pytest.fail("Preflight repetido durante a intervenção")

    monkeypatch.setattr(env, "preflight", forbidden)
    monkeypatch.setattr(
        operational_probes, "Broker", forbidden
    )

    result = docker._intervention_proof(
        "redis", records
    )

    assert result["redis_id"] == "b" * 40
    assert result["revisions"] == env.revisions


@pytest.mark.parametrize("service", ["postgres", "rabbitmq", "reservation-http", "payment-worker"])
def test_other_interventions_use_prepared_identity_under_load(
    probes_c, monkeypatch, service
):
    docker, probes, records, env, _ = probes_c
    with pytest.raises(GuardError):
        docker._intervention_proof(service, records)
    probes.proof(records)
    monkeypatch.setattr(probes, "_http_ready", unavailable_http)
    result = docker._intervention_proof(service, records)
    assert result["revisions"] == env.revisions
    with pytest.raises(HTTPError):
        probes.proof(records)


def test_fast_proof_rejects_changed_operational_target(probes_c, monkeypatch):
    docker, probes, records, _, _ = probes_c
    probes.proof(records)
    monkeypatch.setattr(operational_probes, "target", lambda: None)
    with pytest.raises(GuardError, match="target"):
        docker._intervention_proof("postgres", records)


def test_failed_full_proof_invalidates_cached_preparation(probes_c, monkeypatch):
    docker, probes, records, _, _ = probes_c
    probes.proof(records)
    monkeypatch.setattr(probes, "_http_ready", unavailable_http)
    with pytest.raises(HTTPError):
        probes.proof(records)
    with pytest.raises(GuardError, match="Preparação"):
        docker._intervention_proof("postgres", records)


def test_preparation_still_requires_broker_readiness(
    probes_c, monkeypatch
):
    _, probes, records, _, _ = probes_c

    monkeypatch.setattr(
        operational_probes,
        "Broker",
        lambda environment: SimpleNamespace(
            ready=lambda: False,
        ),
    )

    with pytest.raises(GuardError):
        probes.proof(records)


def test_redis_intervention_rejects_changed_container(
    probes_c,
):
    docker, probes, records, _, _ = probes_c

    probes.proof(records)

    changed = {
        **records,
        "redis": {"Id": "unexpected-container"},
    }

    with pytest.raises(GuardError):
        docker._intervention_proof("redis", changed)


def test_redis_intervention_rejects_changed_revision(
    probes_c,
):
    docker, probes, records, _, observed = probes_c

    probes.proof(records)
    observed["reservation"] = (("unexpected",),)

    with pytest.raises(GuardError):
        docker._intervention_proof("redis", records)


def test_fast_and_full_proof_agree(probes_c, monkeypatch):
    docker, probes, records, _, _ = probes_c

    full = probes.proof(records)

    monkeypatch.setattr(
        probes,
        "redis_identity",
        lambda records: full["redis_id"],
    )

    fast = docker._intervention_proof("redis", records)

    assert fast == full
    assert fast["revisions"]["reservation"] == (("rev1",),)


def test_broker_dependency_ready_does_not_require_consumers(monkeypatch, probes_c):
    _, probes, records, _, _ = probes_c
    expected = {"revisions": {"reservation": (("rev1",),)}, "redis_id": "a" * 40}
    calls = []
    monkeypatch.setattr(probes, "proof", lambda records, *, require_http: (
        calls.append(("proof", require_http)) or expected
    ))
    env = SimpleNamespace(containers=records, check_identity=lambda: calls.append("identity"))
    monkeypatch.setattr(operational_probes, "Environment", lambda target: env)
    monkeypatch.setattr(operational_probes, "Broker", lambda env: SimpleNamespace(
        validate_topology=lambda: calls.append("topology"),
        ready=lambda: pytest.fail("consumer readiness is not broker readiness"),
    ))
    assert probes.broker_dependency_ready(records) == expected
    assert calls == [("proof", False), "topology", "identity"]
