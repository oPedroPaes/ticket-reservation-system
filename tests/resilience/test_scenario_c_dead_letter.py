"""CT11 and CT12: retry exhaustion and error routing."""

import asyncio
import json
from time import monotonic
from uuid import uuid4

import aio_pika
import pytest

from pamqp.commands import Basic

from shared.messaging.connection import AMQPConnection
from shared.messaging.consumer import EventConsumer
from shared.messaging.publisher import ConfirmedPublisher
from shared.messaging.envelope import decode_event, encode_event

from shared.messaging.exceptions import (
    PermanentMessageError,
    TransientMessageError,
)

from shared.messaging.retry import (
    RETRY_COUNT_HEADER,
    ORIGINAL_ROUTE_HEADER,
    FAILURE_REASON_HEADER,
    retry_count,
    original_routing_key,
)

from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key

from tests.scenario_c_faults import component_outage

from tests.resilience.test_scenario_c_recovery import (
    confirm_purchase,
    assert_available,
)

from tests.resilience.test_scenario_c_retry import (
    QUEUE,
    ROUTE,
    DELAYS,
    get_delivery,
    wait_original_message,
    require_payment_worker_down,
)

from ops.scenario_c.broker import Broker


pytestmark = [
    pytest.mark.c_only,
    pytest.mark.resilience,
    pytest.mark.broker,
]

DLQ = "payment.queue.dlq"
UNROUTABLE = "unroutable.queue"

EXPECTED_ERRORS = {
    DLQ: 3,
    UNROUTABLE: 1,
}


def new_event(original):
    envelope = json.loads(json.dumps(
        original["payload"]
    ))

    envelope["message_id"] = str(uuid4())
    envelope["correlation_id"] = str(uuid4())

    return decode_event(
        json.dumps(envelope).encode("utf-8")
    )


async def publish_raw(
    channel,
    event,
    *,
    route,
    body,
):
    exchange = await channel.get_exchange(
        "domain.events",
        ensure=False,
    )

    result = await exchange.publish(
        aio_pika.Message(
            body=body,
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=str(event.message_id),
            correlation_id=event.correlation_id,
            type=event.event_type,
        ),
        routing_key=route,
        mandatory=True,
        timeout=2,
    )

    assert isinstance(result, Basic.Ack)


async def exercise_error_routes(stack, original, evidence):
    port = stack.target.ports["rabbitmq"][5672]

    url = (
        f"amqp://ops_user:ops_local"
        f"@127.0.0.1:{port}/scenario-c"
    )

    exhausted = new_event(original)
    permanent = new_event(original)
    invalid = new_event(original)
    unroutable = new_event(original)

    events = {
        "exhausted": exhausted,
        "permanent": permanent,
        "invalid": invalid,
        "unroutable": unroutable,
    }

    identities = {
        name: str(event.message_id)
        for name, event in events.items()
    }

    assert len(set(identities.values())) == 4

    evidence["identities"] = identities

    calls = []

    async def handler(event):
        mid = str(event.message_id)

        calls.append(mid)

        if mid == identities["exhausted"]:
            raise TransientMessageError(
                "CT11 controlled exhaustion"
            )

        if mid == identities["permanent"]:
            raise PermanentMessageError(
                "CT11 controlled permanent failure"
            )

        pytest.fail(
            f"Unexpected handler invocation: {mid}"
        )

    async with AMQPConnection(
        url=url,
        prefetch_count=1,
    ) as amqp:

        source = ConfirmedPublisher(
            amqp.publisher_channel,
            service_name="reservation-service",
        )

        publisher = ConfirmedPublisher(
            amqp.publisher_channel,
            service_name="payment-service",
        )

        consumer = EventConsumer(
            amqp.consumer_channel,
            publisher,
            service_name="payment-service",
            handler=handler,
        )

        queue = await amqp.consumer_channel.declare_queue(
            QUEUE,
            passive=True,
        )

        # CT11-B: exhaust all three real retry queues.

        started = monotonic()

        await source.publish_event(exhausted)

        attempts = []

        for expected_count in range(4):
            message = await get_delivery(
                queue,
                started + 75,
            )

            assert message.message_id == identities["exhausted"]

            assert message.body == encode_event(exhausted)

            assert retry_count(message) == expected_count

            assert original_routing_key(
                message,
                queue_name=QUEUE,
            ) == ROUTE

            attempts.append({
                "count": expected_count,
                "observed_at": monotonic(),
                "headers": dict(message.headers),
            })

            if expected_count:
                interval = (
                    attempts[-1]["observed_at"]
                    - attempts[-2]["observed_at"]
                )

                assert interval >= (
                    DELAYS[expected_count - 1] - 0.1
                )

            await consumer.process(message)

            assert message.processed

        evidence["exhaustion_attempts"] = attempts

        assert calls.count(
            identities["exhausted"]
        ) == 4

        # CT11-C: permanent failure without retries.

        await source.publish_event(permanent)

        message = await get_delivery(
            queue,
            monotonic() + 10,
        )

        assert message.message_id == identities["permanent"]

        assert retry_count(message) == 0

        await consumer.process(message)

        assert message.processed

        assert calls.count(
            identities["permanent"]
        ) == 1

        # CT12-A: malformed JSON must bypass handler.

        invalid_body = b"{invalid-json"

        await publish_raw(
            amqp.publisher_channel,
            invalid,
            route=ROUTE,
            body=invalid_body,
        )

        message = await get_delivery(
            queue,
            monotonic() + 10,
        )

        assert message.message_id == identities["invalid"]

        assert message.body == invalid_body

        await consumer.process(message)

        assert message.processed

        assert identities["invalid"] not in calls

        # CT12-B: alternate exchange routing.

        unroutable_route = "ct12.unknown.route"

        await publish_raw(
            amqp.publisher_channel,
            unroutable,
            route=unroutable_route,
            body=encode_event(unroutable),
        )

        # Inspect expected DLQ deliveries, retaining
        # messages for the final distributed audit.

        error_channel = await amqp.connection.channel(
            publisher_confirms=False,
        )

        try:
            dlq = await error_channel.declare_queue(
                DLQ,
                passive=True,
            )

            seen = {}

            for _ in range(3):
                message = await get_delivery(
                    dlq,
                    monotonic() + 10,
                )

                mid = message.message_id

                assert mid not in seen

                seen[mid] = {
                    "headers": dict(message.headers),
                    "body": message.body.decode(
                        "utf-8",
                        errors="replace",
                    ),
                    "correlation_id": message.correlation_id,
                }

                # Do not ACK: the channel closure
                # will return these deliveries.

            assert set(seen) == {
                identities["exhausted"],
                identities["permanent"],
                identities["invalid"],
            }

            expectations = {
                "exhausted": (
                    3,
                    "TRANSIENT_MESSAGE_ERROR",
                ),
                "permanent": (
                    0,
                    "PERMANENT_MESSAGE_ERROR",
                ),
                "invalid": (
                    0,
                    "PERMANENT_MESSAGE_ERROR",
                ),
            }

            for name, (count, reason) in expectations.items():
                row = seen[identities[name]]

                headers = row["headers"]

                assert headers[RETRY_COUNT_HEADER] == count
                assert headers[FAILURE_REASON_HEADER] == reason
                assert headers[ORIGINAL_ROUTE_HEADER] == ROUTE

                assert row["correlation_id"] == (
                    events[name].correlation_id
                )

                expected_body = (
                    invalid_body
                    if name == "invalid"
                    else encode_event(events[name])
                )

                assert row["body"].encode("utf-8") == expected_body

            evidence["dlq_messages"] = seen

            alternate = await error_channel.declare_queue(
                UNROUTABLE,
                passive=True,
            )

            message = await get_delivery(
                alternate,
                monotonic() + 10,
            )

            assert message.message_id == identities["unroutable"]

            assert message.body == encode_event(unroutable)

            assert message.correlation_id == (
                unroutable.correlation_id
            )

            assert message.routing_key == unroutable_route

            evidence["unroutable_message"] = {
                "message_id": message.message_id,
                "routing_key": message.routing_key,
                "headers": dict(message.headers),
                "body": message.body.decode("utf-8"),
            }

        finally:
            await error_channel.close()

        evidence["handler_calls"] = calls

        assert len(calls) == 5

        assert identities["unroutable"] not in calls


@pytest.mark.expected_error_queues(EXPECTED_ERRORS)
def test_dead_letter_and_unroutable_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    from uuid import UUID
    from time import sleep
    from psycopg.rows import dict_row

    client = scenario_client
    event = seeded_events[0]

    key = find_payment_key(
        "c11-ct11-ct12-error-routes",
        PaymentOutcome.APPROVED,
    )

    evidence = {
        "scenario": "C",
        "cases": [
            "CT11-B",
            "CT11-C",
            "CT12-A",
            "CT12-B",
        ],
    }

    output = (
        test_stack.evidence
        / "ct11-ct12-error-routes.json"
    )

    try:
        rid = confirm_purchase(
            client,
            event["id"],
            2,
            key,
        )

        original = wait_original_message(
            test_stack,
            rid,
        )

        original_payment = (
            client.get_reservation_payment(rid).json()
        )

        original_tickets = (
            client.get_reservation_tickets(rid).json()
        )

        with component_outage(
            test_stack,
            "payment-worker",
            mode="stop",
        ) as fault:

            evidence["fault"] = fault

            require_payment_worker_down(test_stack)

            before = test_stack.broker.snapshot()

            assert Broker.empty(before)

            assert before["queues"][QUEUE]["consumers"] == 0

            asyncio.run(
                exercise_error_routes(
                    test_stack,
                    original,
                    evidence,
                )
            )

            require_payment_worker_down(test_stack)

            deadline = monotonic() + 15

            while True:
                snapshot = test_stack.broker.snapshot()

                evidence["broker_after"] = snapshot

                depths = {
                    name: Broker.depth(row)
                    for name, row in snapshot["queues"].items()
                }

                expected = {
                    name: EXPECTED_ERRORS.get(name, 0)
                    for name in depths
                }

                if depths == expected:
                    assert all(
                        row["unacked"] == 0
                        for row in snapshot["queues"].values()
                    )
                    break

                if monotonic() >= deadline:
                    pytest.fail(
                        f"Unexpected broker depths: {depths}"
                    )

                sleep(0.5)

        assert fault["recovered"] is True

        assert not test_stack.fault_recovery_failed

        current = client.get_reservation(rid)

        assert current.status_code == 200
        assert current.json()["status"] == "CONFIRMED"

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 200
        assert payment.json() == original_payment

        tickets = client.get_reservation_tickets(rid)

        assert tickets.status_code == 200

        assert sorted(
            tickets.json(),
            key=lambda item: item["id"],
        ) == sorted(
            original_tickets,
            key=lambda item: item["id"],
        )

        with test_stack.env.database("payment") as connection:
            with connection.transaction():
                with connection.cursor(
                    row_factory=dict_row
                ) as cursor:

                    cursor.execute(
                        "SET TRANSACTION READ ONLY"
                    )

                    cursor.execute(
                        """
                        SELECT count(*) AS total
                        FROM processed_events
                        WHERE message_id = ANY(%s)
                        """,
                        ([
                            UUID(mid)
                            for mid in evidence[
                                "identities"
                            ].values()
                        ],),
                    )

                    assert cursor.fetchone()["total"] == 0

        assert_available(
            client,
            event["id"],
            event["capacity"] - 2,
        )

        metrics = {
            "exhaustion_attempts": 4,
            "permanent_attempts": 1,
            "invalid_handler_calls": 0,
            "dlq_messages": 3,
            "unroutable_messages": 1,
            "business_state_preserved": True,
        }

        evidence["metrics"] = metrics

        for name, value in metrics.items():
            record_property(name, value)

        print(
            "[CT11 CT12 RESULT] "
            + json.dumps(metrics),
            flush=True,
        )

    finally:
        output.write_text(
            json.dumps(
                evidence,
                indent=2,
                default=str,
            ),
            encoding="utf-8",
        )
