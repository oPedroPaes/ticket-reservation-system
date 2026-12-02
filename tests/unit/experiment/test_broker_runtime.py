from types import SimpleNamespace

import pytest

from tests.experiment.broker_runtime import (
    build_rabbit_fetch,
    canonical_target,
    validate_amqp_url,
)

from tests.experiment.faults.guards import GuardError


@pytest.fixture(autouse=True)
def canonical_environment(monkeypatch):
    monkeypatch.delenv(
        "TCC_OPS_C_PROJECT",
        raising=False,
    )


def test_canonical_broker_ports():
    expected = canonical_target()

    assert expected.ports["rabbitmq"][5672] == 5673
    assert expected.ports["rabbitmq"][15672] == 15673


@pytest.mark.parametrize("user", [
    "reservation_user",
    "ops_user",
])
def test_authorized_amqp_url(user):
    url = (
        f"amqp://{user}:test-only"
        "@127.0.0.1:5673/scenario-c"
    )

    assert validate_amqp_url(url) == url


@pytest.mark.parametrize("url", [
    "",
    None,
    "amqp://ops_user:test@localhost:5673/scenario-c",
    "amqp://ops_user:test@192.168.1.10:5673/scenario-c",
    "amqp://ops_user:test@127.0.0.1:5672/scenario-c",
    "amqp://ops_user:test@127.0.0.1:5673/other",
    "amqp://guest:guest@127.0.0.1:5673/scenario-c",
    "amqp://ops_user@127.0.0.1:5673/scenario-c",
    "amqp://ops_user:test@127.0.0.1:5673/scenario-c?x=1",
])
def test_unauthorized_amqp_url(url):
    with pytest.raises(GuardError):
        validate_amqp_url(url)


def test_isolated_target_rejected(monkeypatch):
    monkeypatch.setenv(
        "TCC_OPS_C_PROJECT",
        "ticket-reservation-scenario-c-ops-test",
    )

    with pytest.raises(GuardError, match="canonical"):
        canonical_target()


def test_rabbit_management_queue_collection():
    calls = []

    def factory(env):
        assert not env.target.isolated

        def api(path):
            calls.append(path)
            return [{"name": "payment.queue"}]

        return SimpleNamespace(api=api)

    fetch = build_rabbit_fetch(
        broker_factory=factory
    )

    assert fetch() == [{"name": "payment.queue"}]
    assert calls == ["/queues/scenario-c"]
