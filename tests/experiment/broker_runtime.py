"""Local-only RabbitMQ integration for benchmark pilots."""

from types import SimpleNamespace
from urllib.parse import urlsplit, unquote

from ops.scenario_c.broker import Broker, VHOST
from ops.scenario_c.config import PROJECT, Target, target

from .faults.commercial_wiring import confirmed_channel_factory
from .faults.guards import GuardError


def canonical_target():
    expected = Target(PROJECT, False)

    if target() != expected:
        raise GuardError(
            "Benchmark requires canonical Scenario C target"
        )

    return expected


def validate_amqp_url(url):
    """Reject remote brokers, alternative vhosts and users."""

    if not isinstance(url, str) or not url:
        raise GuardError("Explicit benchmark AMQP URL required")

    expected = canonical_target()

    try:
        parsed = urlsplit(url)

        valid = (
            parsed.scheme == "amqp"
            and parsed.hostname == "127.0.0.1"
            and parsed.port == expected.ports["rabbitmq"][5672]
            and parsed.username in (
                "reservation_user",
                "ops_user",
            )
            and bool(parsed.password)
            and unquote(parsed.path) == f"/{VHOST}"
            and not parsed.query
            and not parsed.fragment
        )

    except ValueError:
        valid = False

    if not valid:
        raise GuardError(
            "AMQP URL does not match authorized benchmark target"
        )

    return url


def build_rabbit_fetch(*, broker_factory=Broker):
    environment = SimpleNamespace(
        target=canonical_target(),
    )

    broker = broker_factory(environment)

    def fetch():
        canonical_target()

        return broker.api(
            f"/queues/{VHOST}"
        )

    return fetch


def build_amqp_channel(url):
    return confirmed_channel_factory(
        validate_amqp_url(url)
    )
