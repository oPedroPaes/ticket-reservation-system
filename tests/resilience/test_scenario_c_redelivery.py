"""CT04 and CT15: unacknowledged delivery and ticket recovery."""

import asyncio
import json
from time import monotonic, sleep

import pytest

from ops.scenario_c.broker import Broker

from shared.messaging.connection import AMQPConnection
from shared.messaging.envelope import decode_event

from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key

from tests.scenario_c_faults import (
    component_outage,
    guarded_inventory,
)

from tests.resilience.test_scenario_c_recovery import (
    assert_available,
    confirm_purchase,
)

from tests.resilience.test_scenario_c_retry import get_delivery

from tests.resilience.test_scenario_c_idempotency import (
    read_outbox,
    read_inbox,
    read_business_counts,
)


pytestmark = [
    pytest.mark.c_only,
    pytest.mark.resilience,
    pytest.mark.broker,
]

QUEUE = "ticket.queue"
ROUTE = "reservation.confirmed"


def require_ticket_worker_down(stack):
    baseline = stack.env.containers

    inventory = guarded_inventory(
        stack,
        baseline,
        "ticket-worker",
    )

    state = inventory["ticket-worker"]["State"]

    assert not state["Running"]

    assert state["StartedAt"] == (
        baseline["ticket-worker"]["State"]["StartedAt"]
    )

    for name, row in inventory.items():
        if name != "ticket-worker":
            assert row["State"]["Running"], name


def wait_confirmation(stack, client, rid):
    deadline = monotonic() + 30

    while True:
        response = client.get_reservation(rid)

        assert response.status_code == 200

        status = response.json()["status"]

        assert status in {
            "PENDING_PAYMENT",
            "CONFIRMED",
        }

        if status == "CONFIRMED":
            rows = read_outbox(
                stack,
                "reservation",
                rid,
            )

            confirmed = [
                row for row in rows
                if row["routing_key"] == ROUTE
            ]

            assert len(confirmed) == 1

            if confirmed[0]["published_at"] is not None:
                return confirmed[0]

        if monotonic() >= deadline:
            pytest.fail(
                "Reservation confirmation not observed"
            )

        sleep(0.2)


async def exercise_redelivery(stack, original, evidence):
    port = stack.target.ports["rabbitmq"][5672]

    url = (
        f"amqp://ops_user:ops_local"
        f"@127.0.0.1:{port}/scenario-c"
    )

    deliveries = evidence["deliveries"]

    # Both connections close without acknowledging
    # the original publication.

    for attempt in range(2):
        async with AMQPConnection(
            url=url,
            prefetch_count=1,
        ) as amqp:

            queue = await amqp.consumer_channel.declare_queue(
                QUEUE,
                passive=True,
            )

            message = await get_delivery(
                queue,
                monotonic() + 10,
            )

            event = decode_event(message.body)

            assert event.message_id == original["message_id"]

            assert event.aggregate_id == original["aggregate_id"]

            assert event.event_type == "ReservationConfirmed"

            assert event.model_dump(mode="json") == (
                original["payload"]
            )

            assert message.message_id == str(event.message_id)

            assert message.routing_key == ROUTE

            assert message.exchange == "domain.events"

            assert not message.processed

            observation = {
                "attempt": attempt + 1,
                "message_id": message.message_id,
                "correlation_id": message.correlation_id,
                "redelivered": message.redelivered,
                "headers": dict(message.headers),
                "observed_at": monotonic(),
            }

            deliveries.append(observation)

            assert message.redelivered == (attempt > 0)

            assert message.headers == {}

            print(
                "[CT04 DELIVERY] "
                + json.dumps(observation, default=str),
                flush=True,
            )

            # No ACK, NACK or explicit republication.
            # Closing the channel triggers broker requeue.


def test_ticket_worker_redelivery_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    client = scenario_client
    event = seeded_events[0]

    key = find_payment_key(
        "c11-ct04-ct15-ticket",
        PaymentOutcome.APPROVED,
    )

    evidence = {
        "scenario": "C",
        "cases": ["CT04-partial", "CT15-ticket"],
        "deliveries": [],
    }

    output = (
        test_stack.evidence
        / "ct04-ct15-ticket-redelivery.json"
    )

    try:
        assert_available(
            client,
            event["id"],
            event["capacity"],
        )

        assert Broker.empty(
            test_stack.broker.snapshot()
        )

        with component_outage(
            test_stack,
            "ticket-worker",
            mode="kill",
        ) as fault:

            evidence["fault"] = fault

            assert fault["outage_confirmed"]

            require_ticket_worker_down(test_stack)

            response = client.purchase(
                event["id"],
                2,
                key,
            )

            assert response.status_code == 202

            reservation = response.json()

            assert reservation["status"] == "PENDING_PAYMENT"

            rid = reservation["reservation_id"]

            evidence["reservation_id"] = rid

            original = wait_confirmation(
                test_stack,
                client,
                rid,
            )

            evidence["original_message"] = original

            payment = client.get_reservation_payment(rid)

            assert payment.status_code == 200

            assert payment.json()["status"] == "APPROVED"

            evidence["payment_before_restore"] = payment.json()

            tickets = client.get_reservation_tickets(rid)

            assert tickets.status_code == 200
            assert tickets.json() == []

            assert read_inbox(
                test_stack,
                "ticket",
                [original["message_id"]],
            ) == []

            assert read_business_counts(
                test_stack,
                rid,
            ) == {
                "reservation": 1,
                "payment": 1,
                "ticket": 0,
            }

            before = test_stack.broker.snapshot()

            evidence["broker_before"] = before

            assert before["queues"][QUEUE]["consumers"] == 0

            assert before["queues"][QUEUE]["ready"] == 1

            asyncio.run(
                exercise_redelivery(
                    test_stack,
                    original,
                    evidence,
                )
            )

            require_ticket_worker_down(test_stack)

            assert read_inbox(
                test_stack,
                "ticket",
                [original["message_id"]],
            ) == []

            assert client.get_reservation_tickets(rid).json() == []

            after = test_stack.broker.snapshot()

            evidence["broker_before_restore"] = after

            assert after["queues"][QUEUE]["ready"] == 1

            assert after["queues"][QUEUE]["unacked"] == 0

        assert fault["recovered"]

        assert not test_stack.fault_recovery_failed

        confirmed = confirm_purchase(
            client,
            event["id"],
            2,
            key,
            response=response,
        )

        assert confirmed == rid

        tickets = client.get_reservation_tickets(rid)

        assert tickets.status_code == 200

        assert len(tickets.json()) == 2

        assert len({
            row["id"] for row in tickets.json()
        }) == 2

        evidence["final_tickets"] = tickets.json()

        inbox = read_inbox(
            test_stack,
            "ticket",
            [original["message_id"]],
        )

        assert len(inbox) == 1

        evidence["final_inbox"] = inbox

        assert read_business_counts(
            test_stack,
            rid,
        ) == {
                "reservation": 1,
                "payment": 1,
                "ticket": 2,
            }

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 200

        assert payment.json() == (
            evidence["payment_before_restore"]
        )

        assert_available(
            client,
            event["id"],
            event["capacity"] - 2,
        )

        metrics = {
            "message_id": str(original["message_id"]),
            "redelivery_observed": True,
            "tickets_before_restore": 0,
            "tickets_after_restore": 2,
            "ticket_inbox_entries": 1,
            "payments": 1,
            "available_quantity": event["capacity"] - 2,
        }

        evidence["metrics"] = metrics

        for name, value in metrics.items():
            record_property(name, value)

        print(
            "[CT04 CT15 RESULT] " + json.dumps(metrics),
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
