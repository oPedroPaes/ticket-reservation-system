import asyncio
import json

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from tests.experiment.config import FaultSpec
from tests.experiment.faults.guards import GuardError

from tests.experiment.faults import commercial

from tests.experiment.faults.commercial_wiring import (
    build_commercial_control,
    select_reservation_events,
)


def test_select_published_reservation_events():
    connection = MagicMock()
    cursor = MagicMock()

    connect = MagicMock()

    connect.return_value.__enter__.return_value = (
        connection
    )

    connection.cursor.return_value.__enter__.return_value = (
        cursor
    )

    cursor.fetchall.return_value = [
        {
            "message_id": "original",
            "aggregate_id": "reservation",
            "routing_key": "reservation.created",
            "payload": {},
            "published_at": "published",
        },
    ]

    rows = select_reservation_events(
        1,
        connect=connect,
    )

    connect.assert_called_once_with(
        "C",
        database="reservation",
    )

    sql, params = cursor.execute.call_args.args

    assert "published_at IS NOT NULL" in sql
    assert "ORDER BY published_at, message_id" in sql
    assert params == ("reservation.created", 1)
    assert rows[0]["service"] == "reservation"


@pytest.mark.parametrize("count", [0, -1, True, None])
def test_invalid_selection_count(count):
    with pytest.raises(GuardError):
        select_reservation_events(
            count,
            connect=lambda *a, **kw: pytest.fail(
                "database must not be opened"
            ),
        )


def dependencies():
    calls = []

    identity = SimpleNamespace(
        verify=lambda: calls.append("verify") or {},
    )

    probes = SimpleNamespace(
        proof=lambda records, *, require_http=True: calls.append(("proof", require_http)),
    )

    return identity, probes, calls


def test_payment_authorization_wiring(tmp_path):
    identity, probes, calls = dependencies()

    control = build_commercial_control(
        "B",
        FaultSpec("payment_slow", 30, 10),
        tmp_path,
        identity,
        probes,
        post=lambda *a, **kw: SimpleNamespace(
            status_code=200,
            json=lambda: kw["json"],
        ),
    )

    assert control.payment.set_mode("slow")

    assert calls == [
        "verify",
        ("proof", False),
        "verify",
    ]


def test_amqp_only_supported_in_c(tmp_path):
    identity, probes, _ = dependencies()

    with pytest.raises(GuardError, match="scenario C"):
        build_commercial_control(
            "B",
            FaultSpec("amqp_duplicate", 30, 10),
            tmp_path,
            identity,
            probes,
        )


def test_amqp_requires_channel(tmp_path):
    identity, probes, _ = dependencies()

    with pytest.raises(GuardError, match="channel"):
        build_commercial_control(
            "C",
            FaultSpec("amqp_duplicate", 30, 10),
            tmp_path,
            identity,
            probes,
            duplicate_count=1,
        )


def test_confirmed_duplicate_preserves_identity(
    tmp_path, monkeypatch,
):
    published = []

    event = SimpleNamespace(
        message_id="original-message",
        aggregate_id="original-reservation",
        correlation_id="original-correlation",
        event_type="ReservationCreated",
    )

    monkeypatch.setattr(
        commercial,
        "validate_duplicate_candidate",
        lambda row: event,
    )

    monkeypatch.setattr(
        commercial,
        "encode_event",
        lambda event: b"original-envelope",
    )

    monkeypatch.setattr(
        commercial,
        "routing_key_for",
        lambda event: "reservation.created",
    )

    @asynccontextmanager
    async def channel_factory():
        yield object()

    class Publisher:
        def __init__(self, channel, *, service_name):
            assert service_name == "reservation-service"

        async def publish_event(self, selected):
            published.append(selected)

    path = tmp_path / "duplicates.jsonl"

    def authorize():
        # Reproduz a sonda real que usa asyncio.run para o Redis.
        asyncio.run(asyncio.sleep(0))

    control = commercial.AmqpDuplicateControl(
        authorize,
        lambda count: [{"service": "reservation"}],
        channel_factory,
        path,
        expected_count=1,
        publisher_factory=Publisher,
    )

    assert asyncio.run(
        control.publish_duplicates()
    ) == 1

    assert published == [event]

    record = json.loads(path.read_text())

    assert record["confirmed"] is True
    assert record["message_id"] == "original-message"
    assert record["aggregate_id"] == "original-reservation"
    assert record["correlation_id"] == "original-correlation"
    assert record["routing_key"] == "reservation.created"


def test_negative_publication_confirmation_preserved(
    tmp_path, monkeypatch,
):
    event = SimpleNamespace(
        message_id="original",
        aggregate_id="reservation",
        correlation_id="correlation",
        event_type="ReservationCreated",
    )

    monkeypatch.setattr(
        commercial,
        "validate_duplicate_candidate",
        lambda row: event,
    )

    monkeypatch.setattr(
        commercial,
        "encode_event",
        lambda event: b"envelope",
    )

    monkeypatch.setattr(
        commercial,
        "routing_key_for",
        lambda event: "reservation.created",
    )

    @asynccontextmanager
    async def channel_factory():
        yield object()

    class Publisher:
        def __init__(self, *args, **kwargs):
            pass

        async def publish_event(self, event):
            raise RuntimeError("publication not confirmed")

    path = tmp_path / "duplicates.jsonl"

    control = commercial.AmqpDuplicateControl(
        lambda: None,
        lambda count: [{"service": "reservation"}],
        channel_factory,
        path,
        expected_count=1,
        publisher_factory=Publisher,
    )

    with pytest.raises(
        RuntimeError, match="not confirmed"
    ):
        asyncio.run(control.publish_duplicates())

    record = json.loads(path.read_text())

    assert record["confirmed"] is False
    assert "not confirmed" in record["error"]


def test_duplicate_uses_real_publisher_service_contract(tmp_path, monkeypatch):
    from shared.messaging.publisher import ConfirmedPublisher
    from shared.messaging.routing import PUBLISHER_ROUTES

    event = SimpleNamespace(
        message_id="original-message",
        aggregate_id="original-reservation",
        correlation_id="original-correlation",
        event_type="ReservationCreated",
    )
    monkeypatch.setattr(commercial, "validate_duplicate_candidate", lambda row: event)
    monkeypatch.setattr(commercial, "encode_event", lambda event: b"envelope")
    published = []

    async def publish(self, selected):
        assert commercial.routing_key_for(selected) in PUBLISHER_ROUTES[self._service_name]
        published.append(selected)

    monkeypatch.setattr(ConfirmedPublisher, "publish_event", publish)

    @asynccontextmanager
    async def channel_factory():
        yield object()

    path = tmp_path / "duplicates.jsonl"
    control = commercial.AmqpDuplicateControl(
        lambda: None, lambda count: [{"service": "reservation"}],
        channel_factory, path, expected_count=1,
        publisher_factory=ConfirmedPublisher,
    )
    assert asyncio.run(control.publish_duplicates()) == 1
    assert published == [event]
    assert json.loads(path.read_text())["confirmed"] is True
