"""Real RabbitMQ retry protocol validation for Scenario C."""

import asyncio
import json
from time import monotonic, sleep

import pytest

from ops.scenario_c.broker import Broker

from shared.messaging.connection import AMQPConnection
from shared.messaging.consumer import EventConsumer
from shared.messaging.envelope import (
    decode_event,
    encode_event,
)
from shared.messaging.exceptions import TransientMessageError
from shared.messaging.publisher import ConfirmedPublisher

from shared.messaging.retry import (
    ORIGINAL_ROUTE_HEADER,
    RETRY_COUNT_HEADER,
    FAILURE_REASON_HEADER,
    retry_count,
    original_routing_key,
)

from shared.payment.simulator import PaymentOutcome

from tests.client.payment_outcome import find_payment_key

from tests.resilience.test_scenario_c_recovery import (
    assert_available,
    confirm_purchase,
)

from tests.resilience.test_scenario_c_messaging import (
    read_reservation_outbox,
    read_payment_delivery,
)

from tests.scenario_c_faults import (
    component_outage,
    guarded_inventory,
)


pytestmark = [
    pytest.mark.c_only,
    pytest.mark.resilience,
    pytest.mark.broker,
]

QUEUE = "payment.queue"
ROUTE = "reservation.created"
DELAYS = (1, 5, 30)


def require_payment_worker_down(stack):
    baseline = stack.env.containers

    inventory = guarded_inventory(
        stack,
        baseline,
        "payment-worker",
    )

    state = inventory["payment-worker"]["State"]

    assert not state["Running"]

    assert (
        state["StartedAt"]
        == baseline["payment-worker"]["State"]["StartedAt"]
    )

    for name, row in inventory.items():
        if name != "payment-worker":
            assert row["State"]["Running"], name


def wait_original_message(stack, reservation_id):
    deadline = monotonic() + 15

    while True:
        rows = read_reservation_outbox(
            stack,
            reservation_id,
        )

        created = [
            row for row in rows
            if row["routing_key"] == ROUTE
        ]

        assert len(created) == 1

        row = created[0]

        delivery = read_payment_delivery(
            stack,
            reservation_id,
            [row["message_id"]],
        )

        if (
            row["published_at"] is not None
            and len(delivery["processed"]) == 1
        ):
            assert delivery["tombstone"] is None
            return row

        if monotonic() >= deadline:
            pytest.fail(
                "Original purchase message not stabilized"
            )

        sleep(0.2)


async def get_delivery(queue, deadline):
    while monotonic() < deadline:
        message = await queue.get(
            no_ack=False,
            fail=False,
            timeout=2,
        )

        if message is not None:
            return message

        await asyncio.sleep(0.1)

    pytest.fail("Expected RabbitMQ delivery not observed")


async def exercise_real_retries(stack, original, evidence):
    """Use the real consumer and publisher with a controlled handler."""

    port = stack.target.ports["rabbitmq"][5672]

    url = (
        f"amqp://ops_user:ops_local"
        f"@127.0.0.1:{port}/scenario-c"
    )

    event = decode_event(
        json.dumps(
            original["payload"],
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    )

    assert event.message_id == original["message_id"]
    assert event.aggregate_id == original["aggregate_id"]

    body = encode_event(event)

    handled = evidence["handler_calls"]

    async def controlled_handler(received):
        handled.append({
            "message_id": str(received.message_id),
            "aggregate_id": str(received.aggregate_id),
            "event_type": received.event_type,
            "observed_at": monotonic(),
        })

        if len(handled) <= 3:
            raise TransientMessageError(
                "CT11 controlled transient failure"
            )

    async with AMQPConnection(
        url=url,
        prefetch_count=1,
    ) as amqp:

        source = ConfirmedPublisher(
            amqp.publisher_channel,
            service_name="reservation-service",
        )

        forwarder = ConfirmedPublisher(
            amqp.publisher_channel,
            service_name="payment-service",
        )

        consumer = EventConsumer(
            amqp.consumer_channel,
            forwarder,
            service_name="payment-service",
            handler=controlled_handler,
            concurrency=1,
        )

        queue = await amqp.consumer_channel.declare_queue(
            QUEUE,
            passive=True,
            robust=True,
        )

        started = monotonic()
        deadline = started + 75

        await source.publish_event(event)

        evidence["initial_publication_confirmed"] = True

        previous_received = None

        for expected_count in range(4):
            message = await get_delivery(
                queue,
                deadline,
            )

            received_at = monotonic()

            observation = {
                "attempt": expected_count + 1,
                "elapsed_seconds": received_at - started,
                "interval_seconds": (
                    received_at - previous_received
                    if previous_received is not None
                    else None
                ),
                "exchange": message.exchange,
                "routing_key": message.routing_key,
                "headers": dict(message.headers),
                "message_id": message.message_id,
                "correlation_id": message.correlation_id,
                "redelivered": message.redelivered,
                "processed": False,
            }

            evidence["deliveries"].append(observation)

            assert message.message_id == str(event.message_id)

            assert message.correlation_id == event.correlation_id

            assert message.type == event.event_type
            assert message.body == body
            assert message.delivery_mode == 2

            assert retry_count(message) == expected_count

            assert original_routing_key(
                message,
                queue_name=QUEUE,
            ) == ROUTE

            if expected_count == 0:
                assert message.exchange == "domain.events"
                assert message.routing_key == ROUTE
                assert message.headers == {}

            else:
                delay = DELAYS[expected_count - 1]

                assert message.exchange == "technical.return"

                assert message.routing_key == QUEUE

                assert message.headers[
                    ORIGINAL_ROUTE_HEADER
                ] == ROUTE

                assert message.headers[
                    RETRY_COUNT_HEADER
                ] == expected_count

                assert message.headers[
                    FAILURE_REASON_HEADER
                ] == "TRANSIENT_MESSAGE_ERROR"

                deaths = message.headers["x-death"]

                assert len(deaths) == 1

                assert deaths[0]["queue"] == (
                    f"{QUEUE}.retry.{delay}s"
                )

                assert deaths[0]["reason"] == "expired"
                assert deaths[0]["count"] == 1

                # Small observation tolerance, not
                # a change to the configured queue TTL.

                assert (
                    observation["interval_seconds"]
                    >= delay - 0.1
                )

            assert len(handled) == expected_count

            await consumer.process(message)

            observation["processed"] = message.processed

            assert message.processed

            assert len(handled) == expected_count + 1

            assert handled[-1]["message_id"] == (
                str(event.message_id)
            )

            assert handled[-1]["aggregate_id"] == (
                str(event.aggregate_id)
            )

            print(
                "[CT11 DELIVERY] "
                + json.dumps(observation, default=str),
                flush=True,
            )

            previous_received = received_at

        evidence["total_observation_seconds"] = (
            monotonic() - started
        )

        assert len(handled) == 4

        unexpected = await queue.get(
            no_ack=False,
            fail=False,
            timeout=2,
        )

        if unexpected is not None:
            await unexpected.nack(requeue=True)
            pytest.fail("Unexpected additional delivery")


def test_real_retry_sequence_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    client = scenario_client

    event = seeded_events[0]
    event_id = event["id"]
    capacity = event["capacity"]
    quantity = 2

    key = find_payment_key(
        "c11-ct11-real-retry",
        PaymentOutcome.APPROVED,
    )

    evidence = {
        "scenario": "C",
        "case": "CT11-A",
        "reservation_id": None,
        "original_message": None,
        "initial_publication_confirmed": False,
        "deliveries": [],
        "handler_calls": [],
        "fault": None,
        "broker_before": None,
        "broker_after": None,
    }

    output = (
        test_stack.evidence
        / "ct11-real-retry-sequence.json"
    )

    try:
        rid = confirm_purchase(
            client,
            event_id,
            quantity,
            key,
        )

        evidence["reservation_id"] = rid

        original = wait_original_message(
            test_stack,
            rid,
        )

        evidence["original_message"] = original

        original_payment = client.get_reservation_payment(rid)

        assert original_payment.status_code == 200

        original_payment = original_payment.json()

        original_tickets = client.get_reservation_tickets(rid)

        assert original_tickets.status_code == 200

        original_tickets = original_tickets.json()

        assert len(original_tickets) == quantity

        with component_outage(
            test_stack,
            "payment-worker",
            mode="stop",
        ) as fault:

            evidence["fault"] = fault

            assert fault["outage_confirmed"] is True

            require_payment_worker_down(test_stack)

            before = test_stack.broker.snapshot()

            evidence["broker_before"] = before

            assert Broker.empty(before)

            assert before["queues"][QUEUE]["consumers"] == 0

            asyncio.run(
                exercise_real_retries(
                    test_stack,
                    original,
                    evidence,
                )
            )

            require_payment_worker_down(test_stack)

            # Wait out possibly delayed quorum counters.
            # No purge or repair is allowed.

            deadline = monotonic() + 15

            while True:
                after = test_stack.broker.snapshot()

                evidence["broker_after"] = after

                assert after["queues"][QUEUE]["consumers"] == 0

                if Broker.empty(after):
                    break

                if monotonic() >= deadline:
                    pytest.fail(
                        "Retry sequence left broker backlog"
                    )

                sleep(0.5)

        assert fault["recovered"] is True

        assert not test_stack.fault_recovery_failed

        reservation = client.get_reservation(rid)

        assert reservation.status_code == 200

        assert reservation.json()["status"] == "CONFIRMED"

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

        assert_available(
            client,
            event_id,
            capacity - quantity,
        )

        delivery = read_payment_delivery(
            test_stack,
            rid,
            [original["message_id"]],
        )

        assert len(delivery["processed"]) == 1

        assert delivery["tombstone"] is None

        evidence["business_state_preserved"] = True

        metrics = {
            "reservation_id": rid,
            "message_id": str(original["message_id"]),
            "attempts": len(evidence["deliveries"]),
            "handler_calls": len(evidence["handler_calls"]),
            "retry_intervals_seconds": [
                row["interval_seconds"]
                for row in evidence["deliveries"][1:]
            ],
            "total_observation_seconds": evidence[
                "total_observation_seconds"
            ],
            "business_state_preserved": True,
            "available_quantity": capacity - quantity,
            "tickets": quantity,
        }

        for name, value in metrics.items():
            record_property(name, value)

        print(
            "[CT11 RETRY RESULT] " + json.dumps(metrics),
            flush=True,
        )

    finally:
        output.write_text(
            json.dumps(
                evidence,
                indent=2,
                ensure_ascii=False,
                default=str,
            ),
            encoding="utf-8",
        )

    # Final distributed audit runs in fixture teardown.



def test_payment_transaction_retry_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    from uuid import UUID
    from psycopg.rows import dict_row
    from shared.idempotency.reservation_id import (
        generate_reservation_id,
    )

    client = scenario_client
    event = seeded_events[0]

    event_id = event["id"]
    capacity = event["capacity"]

    key = find_payment_key(
        "c11-ct11-payment-lock",
        PaymentOutcome.APPROVED,
    )

    rid = str(generate_reservation_id(key))

    evidence = {
        "case": "CT11-A-business",
        "reservation_id": rid,
        "broker_samples": [],
        "retry_observed": False,
        "payment_before_release": None,
        "payment_after_release": None,
    }

    output = (
        test_stack.evidence
        / "ct11-payment-transaction-retry.json"
    )

    try:
        assert_available(client, event_id, capacity)

        test_stack.env.check_identity()

        assert Broker.empty(
            test_stack.broker.snapshot()
        )

        with test_stack.env.database("payment") as connection:
            with connection.transaction():
                with connection.cursor(
                    row_factory=dict_row
                ) as cursor:

                    cursor.execute(
                        "SET LOCAL lock_timeout = '3s'"
                    )

                    cursor.execute(
                        "SET LOCAL statement_timeout = '5s'"
                    )

                    cursor.execute(
                        """
                        SELECT pg_advisory_xact_lock(
                            CAST(%s AS integer),
                            hashtext(%s)
                        )
                        """,
                        (7302, rid),
                    )

                    evidence["lock_acquired_at"] = monotonic()

                    started = monotonic()

                    response = client.purchase(
                        event_id,
                        2,
                        key,
                    )

                    assert response.status_code == 202

                    reservation = response.json()

                    evidence["purchase"] = reservation

                    assert reservation["reservation_id"] == rid
                    assert reservation["status"] == "PENDING_PAYMENT"

                    deadline = started + 25

                    while monotonic() < deadline:
                        snapshot = test_stack.broker.snapshot()

                        retry_depths = {
                            f"{QUEUE}.retry.{delay}s":
                            snapshot["queues"][
                                f"{QUEUE}.retry.{delay}s"
                            ]["total"]
                            for delay in DELAYS
                        }

                        evidence["broker_samples"].append({
                            "elapsed_seconds": monotonic() - started,
                            "retry_depths": retry_depths,
                        })

                        assert snapshot["queues"][QUEUE]["consumers"] == 1

                        assert snapshot["queues"][
                            f"{QUEUE}.dlq"
                        ]["total"] == 0

                        if any(retry_depths.values()):
                            evidence["retry_observed"] = True
                            break

                        sleep(0.1)

                    assert evidence["retry_observed"], (
                        "No retry observed during PostgreSQL lock"
                    )

                    created = read_reservation_outbox(
                        test_stack,
                        rid,
                    )

                    assert len(created) == 1
                    assert created[0]["routing_key"] == ROUTE

                    message_id = created[0]["message_id"]

                    evidence["message_id"] = str(message_id)

                    cursor.execute(
                        """
                        SELECT count(*) AS total
                        FROM processed_events
                        WHERE message_id = %s
                        """,
                        (message_id,),
                    )

                    assert cursor.fetchone()["total"] == 0

                    cursor.execute(
                        """
                        SELECT count(*) AS total
                        FROM payments
                        WHERE reservation_id = %s
                        """,
                        (UUID(rid),),
                    )

                    assert cursor.fetchone()["total"] == 0

                    cursor.execute(
                        """
                        SELECT count(*) AS total
                        FROM outbox_events
                        WHERE aggregate_id = %s
                        """,
                        (UUID(rid),),
                    )

                    assert cursor.fetchone()["total"] == 0

                    evidence["payment_before_release"] = {
                        "payments": 0,
                        "inbox": 0,
                        "outbox": 0,
                    }

                    print(
                        "[CT11 BUSINESS RETRY OBSERVED] "
                        + json.dumps(retry_depths),
                        flush=True,
                    )

            evidence["lock_released_at"] = monotonic()

        confirmed = confirm_purchase(
            client,
            event_id,
            2,
            key,
            response=response,
        )

        assert confirmed == rid

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 200
        assert payment.json()["status"] == "APPROVED"

        evidence["payment_after_release"] = payment.json()

        tickets = client.get_reservation_tickets(rid)

        assert tickets.status_code == 200
        assert len(tickets.json()) == 2

        assert len({
            ticket["id"] for ticket in tickets.json()
        }) == 2

        delivery = read_payment_delivery(
            test_stack,
            rid,
            [message_id],
        )

        assert len(delivery["processed"]) == 1
        assert delivery["tombstone"] is None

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
                        FROM payments
                        WHERE reservation_id = %s
                        """,
                        (UUID(rid),),
                    )

                    assert cursor.fetchone()["total"] == 1

                    cursor.execute(
                        """
                        SELECT routing_key
                        FROM outbox_events
                        WHERE aggregate_id = %s
                        """,
                        (UUID(rid),),
                    )

                    assert cursor.fetchall() == [
                        {"routing_key": "payment.approved"}
                    ]

        assert_available(
            client,
            event_id,
            capacity - 2,
        )

        metrics = {
            "reservation_id": rid,
            "retry_observed": True,
            "lock_held_seconds": (
                evidence["lock_released_at"]
                - evidence["lock_acquired_at"]
            ),
            "completion_after_release_seconds": (
                monotonic()
                - evidence["lock_released_at"]
            ),
            "payment": "APPROVED",
            "tickets": 2,
            "available_quantity": capacity - 2,
        }

        evidence["metrics"] = metrics

        for name, value in metrics.items():
            record_property(name, value)

        print(
            "[CT11 BUSINESS RESULT] "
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
