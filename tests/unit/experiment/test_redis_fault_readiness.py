from types import SimpleNamespace
from urllib.error import HTTPError

import pytest

from tests.experiment.faults import operational_probes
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

    identity = SimpleNamespace(
        spec=SimpleNamespace(
            scenario="C",
            project=project,
        )
    )

    env = SimpleNamespace(
        containers=records,
        revisions={"reservation": ("rev1",)},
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

    probes = OperationalProbes(identity)

    monkeypatch.setattr(
        probes,
        "_http_ready",
        unavailable_http,
    )

    return identity, probes, records, env


def test_full_preparation_rejects_http_503(probes_c):
    _, probes, records, _ = probes_c

    with pytest.raises(HTTPError):
        probes.proof(records)


def test_redis_intervention_does_not_require_http_health(probes_c):
    identity, probes, records, _ = probes_c

    docker = OperationalDocker(
        identity,
        probes,
        execute=lambda *args: "",
    )

    result = docker._intervention_proof(
        "redis", records
    )

    assert result["redis_id"] == "a" * 40

    assert result["revisions"] == {
        "reservation": ("rev1",)
    }


def test_other_interventions_preserve_http_check(probes_c):
    identity, probes, records, _ = probes_c

    docker = OperationalDocker(
        identity,
        probes,
        execute=lambda *args: "",
    )

    with pytest.raises(HTTPError):
        docker._intervention_proof(
            "postgres", records
        )


def test_redis_intervention_still_requires_broker_identity(
    probes_c, monkeypatch
):
    identity, probes, records, _ = probes_c

    monkeypatch.setattr(
        operational_probes,
        "Broker",
        lambda environment: SimpleNamespace(
            ready=lambda: False,
        ),
    )

    docker = OperationalDocker(
        identity,
        probes,
        execute=lambda *args: "",
    )

    from tests.experiment.faults.guards import GuardError

    with pytest.raises(
        GuardError, match="RabbitMQ consumers not ready"
    ):
        docker._intervention_proof(
            "redis", records
        )


def test_redis_intervention_still_requires_container_identity(
    probes_c,
):
    identity, probes, records, env = probes_c

    env.containers = {
        **records,
        "redis": {"Id": "unexpected-container"},
    }

    docker = OperationalDocker(
        identity,
        probes,
        execute=lambda *args: "",
    )

    from tests.experiment.faults.guards import GuardError

    with pytest.raises(
        GuardError, match="Operational identity differs"
    ):
        docker._intervention_proof(
            "redis", records
        )
