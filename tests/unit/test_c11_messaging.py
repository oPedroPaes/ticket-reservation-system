"""CT11: consumer and publisher protocol guarantees."""

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from pamqp.commands import Basic

from shared.messaging.consumer import EventConsumer
from shared.messaging.publisher import ConfirmedPublisher
from shared.messaging.exceptions import (
    PermanentMessageError,
    TransientMessageError,
)
from shared.messaging.retry import (
    ORIGINAL_ROUTE_HEADER,
    RETRY_COUNT_HEADER,
    FAILURE_REASON_HEADER,
)


DELAYS = (1, 5, 30)

QUEUE = "payment.queue"
ROUTE = "reservation.created"


def make_message(count=0):
    now = datetime.now(timezone.utc)

    rid = str(uuid4())
    mid = str(uuid4())
    correlation_id = str(uuid4())

    envelope = {
        "schema_version": 1,
        "event_type": "ReservationCreated",
        "message_id": mid,
        "aggregate_id": rid,
        "correlation_id": correlation_id,
        "occurred_at": now.isoformat(),
        "payload": {
            "reservation_id": rid,
            "event_id": str(uuid4()),
            "quantity": 2,
            "total_amount": "40.00",
            "expires_at": (
                now + timedelta(seconds=60)
            ).isoformat(),
        },
    }

    headers = {}

    if count:
        headers = {
            ORIGINAL_ROUTE_HEADER: ROUTE,
            RETRY_COUNT_HEADER: count,
            FAILURE_REASON_HEADER: (
                "TRANSIENT_MESSAGE_ERROR"
            ),
            "x-death": [
                {
                    "queue": (
                        f"{QUEUE}.retry."
                        f"{DELAYS[count - 1]}s"
                    ),
                    "reason": "expired",
                    "count": 1,
                }
            ],
        }

    return SimpleNamespace(
        body=json.dumps(envelope).encode("utf-8"),
        content_type="application/json",
        delivery_mode=2,
        message_id=mid,
        correlation_id=correlation_id,
        type="ReservationCreated",
        exchange=(
            "technical.return"
            if count
            else "domain.events"
        ),
        routing_key=QUEUE if count else ROUTE,
        headers=headers,
        ack=AsyncMock(),
        nack=AsyncMock(),
    )


def make_harness(
    message,
    *,
    failure=None,
    confirmation="ack",
):
    timeline = []

    async def handle(event):
        timeline.append("handler")

        assert str(event.message_id) == message.message_id

        if failure is not None:
            raise failure()

    async def publish(*args, **kwargs):
        timeline.append("publish")

        # The original delivery must remain unacknowledged
        # while the forwarding publication is in progress.

        message.ack.assert_not_awaited()
        message.nack.assert_not_awaited()

        if confirmation == "ack":
            return Basic.Ack(delivery_tag=1)

        if confirmation == "nack":
            return Basic.Nack(delivery_tag=1)

        if confirmation == "missing":
            return None

        if confirmation == "timeout":
            raise TimeoutError("Injected publication timeout")

        raise AssertionError(confirmation)

    async def ack():
        timeline.append("ack")

    async def nack(*, requeue):
        assert requeue is True
        timeline.append("nack")

    message.ack.side_effect = ack
    message.nack.side_effect = nack

    exchange = SimpleNamespace(
        publish=AsyncMock(side_effect=publish)
    )

    channel = SimpleNamespace(
        get_exchange=AsyncMock(return_value=exchange)
    )

    publisher = ConfirmedPublisher(
        channel,
        service_name="payment-service",
    )

    handler = AsyncMock(side_effect=handle)

    consumer = EventConsumer(
        None,
        publisher,
        service_name="payment-service",
        handler=handler,
    )

    return SimpleNamespace(
        consumer=consumer,
        handler=handler,
        channel=channel,
        exchange=exchange,
        timeline=timeline,
    )


def assert_forwarded(
    harness,
    original,
    *,
    exchange_name,
    destination,
    count,
    reason,
):
    harness.channel.get_exchange.assert_awaited_once_with(
        exchange_name,
        ensure=False,
    )

    harness.exchange.publish.assert_awaited_once()

    call = harness.exchange.publish.await_args

    forwarded = call.args[0]

    assert call.kwargs["routing_key"] == destination
    assert call.kwargs["mandatory"] is True
    assert call.kwargs["timeout"] == 2

    assert forwarded.body == original.body

    assert (
        forwarded.message_id
        == original.message_id
    )

    assert (
        forwarded.correlation_id
        == original.correlation_id
    )

    assert forwarded.type == original.type
    assert forwarded.delivery_mode == 2

    assert forwarded.content_type == "application/json"

    # x-death must be generated by the broker,
    # not copied into another publication.

    assert forwarded.headers == {
        ORIGINAL_ROUTE_HEADER: ROUTE,
        RETRY_COUNT_HEADER: count,
        FAILURE_REASON_HEADER: reason,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("count", [0, 1, 2, 3])
async def test_success_acknowledges_after_handler(count):
    message = make_message(count)
    harness = make_harness(message)

    await harness.consumer.process(message)

    harness.handler.assert_awaited_once()
    message.ack.assert_awaited_once_with()
    message.nack.assert_not_awaited()

    harness.exchange.publish.assert_not_awaited()

    assert harness.timeline == [
        "handler",
        "ack",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "count,failure,delay,reason",
    [
        (0, TransientMessageError, 1,
         "TRANSIENT_MESSAGE_ERROR"),

        (1, TransientMessageError, 5,
         "TRANSIENT_MESSAGE_ERROR"),

        (2, TransientMessageError, 30,
         "TRANSIENT_MESSAGE_ERROR"),

        (3, TransientMessageError, None,
         "TRANSIENT_MESSAGE_ERROR"),

        (0, PermanentMessageError, None,
         "PERMANENT_MESSAGE_ERROR"),

        (2, PermanentMessageError, None,
         "PERMANENT_MESSAGE_ERROR"),

        (0, RuntimeError, 1,
         "UNEXPECTED_PROCESSING_ERROR"),
    ],
)
async def test_failure_forwarding(
    count,
    failure,
    delay,
    reason,
):
    message = make_message(count)

    harness = make_harness(
        message,
        failure=failure,
    )

    await harness.consumer.process(message)

    if delay is None:
        exchange = "technical.dlq"
        destination = f"{QUEUE}.dlq"
        expected_count = count

    else:
        exchange = "technical.retry"
        destination = f"{QUEUE}.retry.{delay}s"
        expected_count = count + 1

    assert_forwarded(
        harness,
        message,
        exchange_name=exchange,
        destination=destination,
        count=expected_count,
        reason=reason,
    )

    assert harness.timeline == [
        "handler",
        "publish",
        "ack",
    ]

    message.ack.assert_awaited_once_with()
    message.nack.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "count,failure",
    [
        (0, TransientMessageError),
        (3, TransientMessageError),
        (0, PermanentMessageError),
    ],
)
@pytest.mark.parametrize(
    "confirmation",
    [
        "nack",
        "missing",
        "timeout",
    ],
)
async def test_unconfirmed_forwarding_requeues_original(
    monkeypatch,
    count,
    failure,
    confirmation,
):
    pause = AsyncMock()

    monkeypatch.setattr(
        "shared.messaging.consumer.asyncio.sleep",
        pause,
    )

    message = make_message(count)

    harness = make_harness(
        message,
        failure=failure,
        confirmation=confirmation,
    )

    original_headers = message.headers.copy()

    await harness.consumer.process(message)

    assert harness.timeline == [
        "handler",
        "publish",
        "nack",
    ]

    message.ack.assert_not_awaited()

    message.nack.assert_awaited_once_with(
        requeue=True
    )

    pause.assert_awaited_once_with(1)

    assert message.headers == original_headers

    harness.exchange.publish.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "invalid",
    [
        "body",
        "message_id",
        "content_type",
        "delivery_mode",
        "initial_retry",
        "dead_letter_history",
    ],
)
async def test_invalid_message_goes_directly_to_dlq(
    invalid,
):
    count = 1 if invalid == "dead_letter_history" else 0

    message = make_message(count)

    if invalid == "body":
        message.body = b"{invalid-json"

    elif invalid == "message_id":
        message.message_id = str(uuid4())

    elif invalid == "content_type":
        message.content_type = "text/plain"

    elif invalid == "delivery_mode":
        message.delivery_mode = 1

    elif invalid == "initial_retry":
        message.headers[RETRY_COUNT_HEADER] = 1

    elif invalid == "dead_letter_history":
        message.headers["x-death"][0]["count"] = 2

    harness = make_harness(message)

    await harness.consumer.process(message)

    harness.handler.assert_not_awaited()

    harness.channel.get_exchange.assert_awaited_once_with(
        "technical.dlq",
        ensure=False,
    )

    harness.exchange.publish.assert_awaited_once()

    call = harness.exchange.publish.await_args
    forwarded = call.args[0]

    assert (
        call.kwargs["routing_key"]
        == f"{QUEUE}.dlq"
    )

    assert forwarded.body == message.body

    assert (
        forwarded.message_id
        == message.message_id
    )

    assert forwarded.headers[FAILURE_REASON_HEADER] == (
        "PERMANENT_MESSAGE_ERROR"
    )

    assert harness.timeline == [
        "publish",
        "ack",
    ]

    message.ack.assert_awaited_once_with()
    message.nack.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancelled_handler_leaves_delivery_unacknowledged():
    message = make_message()

    harness = make_harness(
        message,
        failure=asyncio.CancelledError,
    )

    with pytest.raises(asyncio.CancelledError):
        await harness.consumer.process(message)

    harness.handler.assert_awaited_once()

    message.ack.assert_not_awaited()
    message.nack.assert_not_awaited()

    harness.exchange.publish.assert_not_awaited()

    assert harness.timeline == ["handler"]
