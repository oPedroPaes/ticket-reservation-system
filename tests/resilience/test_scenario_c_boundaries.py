"""CT03/CT04: abrupt termination at transactional boundaries."""

import json
import subprocess
from time import monotonic, sleep

import pytest

from ops.scenario_c.broker import Broker

from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key

from tests.scenario_c_faults import (
    component_outage,
    guarded_inventory,
    require_isolated_target,
)

from tests.resilience.test_scenario_c_recovery import (
    confirm_purchase,
    assert_available,
)

from tests.resilience.test_scenario_c_redelivery import (
    wait_confirmation,
)

from tests.resilience.test_scenario_c_idempotency import (
    read_outbox,
    read_inbox,
    read_business_counts,
    business_snapshot,
)


pytestmark = [
    pytest.mark.c_only,
    pytest.mark.resilience,
    pytest.mark.broker,
]

CRASH_CODE = 77
MARKER = "C11_BOUNDARY "


# Executed in a separate process using the service's
# actual image, settings, repositories and messaging runtime.

CHILD = r'''
import asyncio
import json
import os
import signal
import sys
from uuid import UUID

signal.alarm(25)

config = json.load(sys.stdin)

os.environ.update(config["environment"])

mode = config["mode"]
rid = config["reservation_id"]
mid = config["message_id"]
role = config["role"]

from sqlalchemy import text

from app.config import Settings

from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)

from app.infrastructure.messaging.runtime import (
    create_amqp_connection,
    create_publisher,
)

from app.infrastructure.database.unit_of_work import UnitOfWork

from shared.messaging.envelope import decode_event


def crash(**details):
    print(
        "C11_BOUNDARY " + json.dumps({
            "mode": mode,
            "reservation_id": rid,
            "message_id": mid,
            **details,
        }),
        flush=True,
    )

    # Deliberately bypass context-manager cleanup,
    # rollback handlers and graceful AMQP shutdown.
    os._exit(77)


async def main():
    settings = Settings()

    assert settings.process_role == "worker"
    assert settings.service_name == f"{role}-service"

    engine = create_engine(settings)

    try:
        factory = create_session_factory(engine)

        async with create_amqp_connection(settings) as amqp:
            publisher = create_publisher(settings, amqp)

            if mode == "after_publish_confirm":
                from app.infrastructure.messaging.runtime import (
                    create_outbox_relay,
                )

                class CrashPublisher:
                    async def publish_event(self, event):
                        assert str(event.message_id) == mid
                        assert str(event.aggregate_id) == rid

                        await publisher.publish_event(event)

                        crash(
                            publisher_confirmed=True,
                            marker_update_started=False,
                        )

                relay = create_outbox_relay(
                    settings,
                    CrashPublisher(),
                    factory,
                )

                await relay.publish_one()

                raise AssertionError(
                    "Outbox interruption not reached"
                )

            from app.infrastructure.messaging.runtime import (
                create_consumer,
            )

            from app.application.event_handler import (
                handle_reservation_confirmed,
            )

            queue = await amqp.consumer_channel.declare_queue(
                "ticket.queue",
                passive=True,
            )

            async with asyncio.timeout(10):
                while True:
                    message = await queue.get(
                        no_ack=False,
                        fail=False,
                        timeout=2,
                    )

                    if message is not None:
                        break

                    await asyncio.sleep(0.1)

            event = decode_event(message.body)

            assert str(event.message_id) == mid
            assert str(event.aggregate_id) == rid

            assert message.message_id == mid
            assert event.event_type == "ReservationConfirmed"
            assert message.routing_key == "reservation.confirmed"

            assert message.redelivered == (
                mode == "after_commit"
            )

            real_commit = UnitOfWork.commit

            async def interrupted_commit(self):
                # Verify actual transactional writes before
                # terminating or committing the transaction.

                await self.session.flush()

                tickets = await self.session.execute(
                    text(
                        "SELECT count(*) FROM tickets "
                        "WHERE reservation_id = CAST(:rid AS uuid)"
                    ),
                    {"rid": rid},
                )

                inbox = await self.session.execute(
                    text(
                        "SELECT count(*) FROM processed_events "
                        "WHERE message_id = CAST(:mid AS uuid)"
                    ),
                    {"mid": mid},
                )

                ticket_count = tickets.scalar_one()
                inbox_count = inbox.scalar_one()

                assert ticket_count == 2
                assert inbox_count == 1
                assert not message.processed

                committed = False

                if mode == "after_commit":
                    await real_commit(self)
                    committed = True

                assert not message.processed

                crash(
                    tickets_in_transaction=ticket_count,
                    inbox_in_transaction=inbox_count,
                    committed=committed,
                    acknowledged=False,
                    redelivered=message.redelivered,
                )

            UnitOfWork.commit = interrupted_commit

            consumer = create_consumer(
                settings,
                amqp,
                publisher,
                factory,
                {
                    "ReservationConfirmed":
                        handle_reservation_confirmed,
                },
            )

            await consumer.process(message)

            raise AssertionError(
                "Inbox interruption not reached"
            )

    finally:
        await engine.dispose()


asyncio.run(main())
'''


def run_interrupted_process(
    stack,
    role,
    mode,
    rid,
    message_id,
):
    """Use only verified containers in the isolated project."""

    require_isolated_target(stack)

    worker = f"{role}-worker"
    host = f"{role}-http"

    baseline = stack.env.containers

    inventory = guarded_inventory(
        stack,
        baseline,
        worker,
    )

    assert not inventory[worker]["State"]["Running"]

    for name, container in inventory.items():
        if name != worker:
            assert container["State"]["Running"], name

    assert inventory[worker]["Image"] == inventory[host]["Image"]

    worker_environment = dict(
        entry.split("=", 1)
        for entry in inventory[worker]["Config"]["Env"]
    )

    assert worker_environment["PROCESS_ROLE"] == "worker"

    config = {
        "environment": worker_environment,
        "role": role,
        "mode": mode,
        "reservation_id": rid,
        "message_id": str(message_id),
    }

    result = subprocess.run(
        [
            "docker", "exec", "-i",
            inventory[host]["Id"],
            "python", "-c", CHILD,
        ],
        input=json.dumps(config),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=40,
        check=False,
    )

    assert result.returncode == CRASH_CODE, result.stdout

    markers = [
        json.loads(line[len(MARKER):])
        for line in result.stdout.splitlines()
        if line.startswith(MARKER)
    ]

    assert len(markers) == 1, result.stdout

    observation = markers[0]

    assert observation["mode"] == mode
    assert observation["reservation_id"] == rid
    assert observation["message_id"] == str(message_id)

    observation["exit_code"] = result.returncode

    print(
        "[C11 BOUNDARY] " + json.dumps(observation),
        flush=True,
    )

    return observation


def wait_inbox(stack, role, message_id):
    deadline = monotonic() + 20

    while True:
        rows = read_inbox(
            stack,
            role,
            [message_id],
        )

        if len(rows) == 1:
            return rows[0]

        if monotonic() >= deadline:
            pytest.fail("Inbox record not observed")

        sleep(0.2)


def wait_duplicate_log(stack, role, message_id):
    deadline = monotonic() + 15

    cid = stack.env.containers[
        f"{role}-worker"
    ]["Id"]

    while True:
        result = subprocess.run(
            ["docker", "logs", cid],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=10,
            check=True,
        )

        for line in result.stdout.splitlines():
            try:
                row = json.loads(line)
            except (ValueError, TypeError):
                continue

            if not isinstance(row, dict):
                continue

            if (
                row.get("message_id") == str(message_id)
                and row.get("result") in {
                    "DUPLICATE",
                    "DUPLICATE_MESSAGE",
                }
            ):
                return row

        if monotonic() >= deadline:
            pytest.fail(
                f"Duplicate not observed in {role} worker logs"
            )

        sleep(0.5)


def exercise_outbox_boundary(stack, client, event, evidence):
    key = find_payment_key(
        "c11-ct03-outbox-boundary",
        PaymentOutcome.APPROVED,
    )

    with component_outage(
        stack,
        "reservation-worker",
        mode="stop",
    ) as fault:

        evidence["fault"] = fault

        assert fault["outage_confirmed"]

        response = client.purchase(
            event["id"],
            2,
            key,
        )

        assert response.status_code == 202, response.text

        rid = response.json()["reservation_id"]

        assert response.json()["status"] == "PENDING_PAYMENT"

        evidence["reservation_id"] = rid

        rows = read_outbox(
            stack,
            "reservation",
            rid,
        )

        assert len(rows) == 1

        original = rows[0]

        assert original["routing_key"] == "reservation.created"
        assert original["published_at"] is None

        mid = original["message_id"]

        evidence["original_outbox"] = original

        evidence["interruption"] = run_interrupted_process(
            stack,
            "reservation",
            "after_publish_confirm",
            rid,
            mid,
        )

        assert evidence["interruption"]["publisher_confirmed"]

        pending = read_outbox(
            stack,
            "reservation",
            rid,
        )

        assert pending == [original]

        evidence["outbox_after_crash"] = pending

        original_inbox = wait_inbox(
            stack,
            "payment",
            mid,
        )

        evidence["payment_inbox_before_restore"] = original_inbox

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 200, payment.text
        assert payment.json()["status"] == "APPROVED"

        evidence["payment_before_restore"] = payment.json()

    assert fault["recovered"]
    assert not stack.fault_recovery_failed

    assert confirm_purchase(
        client,
        event["id"],
        2,
        key,
        response=response,
    ) == rid

    duplicate_log = wait_duplicate_log(
        stack,
        "payment",
        mid,
    )

    evidence["duplicate_log"] = duplicate_log

    final_rows = read_outbox(
        stack,
        "reservation",
        rid,
    )

    matches = [
        row for row in final_rows
        if row["routing_key"] == "reservation.created"
    ]

    assert len(matches) == 1

    published = matches[0]

    assert published["published_at"] is not None

    assert {
        k: v for k, v in published.items()
        if k != "published_at"
    } == {
        k: v for k, v in original.items()
        if k != "published_at"
    }

    assert read_inbox(
        stack,
        "payment",
        [mid],
    ) == [original_inbox]

    assert client.get_reservation_payment(rid).json() == (
        evidence["payment_before_restore"]
    )

    assert read_business_counts(
        stack,
        rid,
    ) == {
        "reservation": 1,
        "payment": 1,
        "ticket": 2,
    }

    evidence["published_outbox"] = published

    assert_available(
        client,
        event["id"],
        event["capacity"] - 2,
    )

    evidence["passed"] = True

    print("[CT03 RESULT] PASSED", flush=True)


def exercise_inbox_boundaries(stack, client, event, evidence):
    key = find_payment_key(
        "c11-ct04-inbox-boundary",
        PaymentOutcome.APPROVED,
    )

    with component_outage(
        stack,
        "ticket-worker",
        mode="stop",
    ) as fault:

        evidence["fault"] = fault

        assert fault["outage_confirmed"]

        response = client.purchase(
            event["id"],
            2,
            key,
        )

        assert response.status_code == 202, response.text

        rid = response.json()["reservation_id"]

        evidence["reservation_id"] = rid

        original = wait_confirmation(
            stack,
            client,
            rid,
        )

        mid = original["message_id"]

        evidence["original_message"] = original

        # CT04-A: actual writes, then process death before commit.

        before_commit = run_interrupted_process(
            stack,
            "ticket",
            "before_commit",
            rid,
            mid,
        )

        evidence["before_commit"] = before_commit

        assert before_commit["committed"] is False

        assert read_inbox(
            stack,
            "ticket",
            [mid],
        ) == []

        assert client.get_reservation_tickets(rid).json() == []

        assert read_business_counts(
            stack,
            rid,
        )["ticket"] == 0

        evidence["rollback_verified"] = True

        # CT04-B: consume the same original delivery,
        # commit actual business effects and die before ACK.

        after_commit = run_interrupted_process(
            stack,
            "ticket",
            "after_commit",
            rid,
            mid,
        )

        evidence["after_commit"] = after_commit

        assert after_commit["committed"] is True
        assert after_commit["redelivered"] is True

        persisted_inbox = read_inbox(
            stack,
            "ticket",
            [mid],
        )

        assert len(persisted_inbox) == 1

        persisted_business = business_snapshot(
            client,
            rid,
        )

        assert len(persisted_business["tickets"]) == 2

        evidence["persisted_inbox"] = persisted_inbox

        evidence["persisted_business"] = persisted_business

        snapshot = stack.broker.snapshot()

        evidence["broker_before_restore"] = snapshot

        assert snapshot["queues"]["ticket.queue"]["ready"] == 1

        assert snapshot["queues"]["ticket.queue"]["unacked"] == 0

        assert snapshot["queues"]["ticket.queue"]["consumers"] == 0

    assert fault["recovered"]
    assert not stack.fault_recovery_failed

    evidence["duplicate_log"] = wait_duplicate_log(
        stack,
        "ticket",
        mid,
    )

    assert confirm_purchase(
        client,
        event["id"],
        2,
        key,
        response=response,
    ) == rid

    assert business_snapshot(
        client,
        rid,
    ) == persisted_business

    assert read_inbox(
        stack,
        "ticket",
        [mid],
    ) == persisted_inbox

    assert read_business_counts(
        stack,
        rid,
    ) == {
        "reservation": 1,
        "payment": 1,
        "ticket": 2,
    }

    assert_available(
        client,
        event["id"],
        event["capacity"] - 2,
    )

    evidence["passed"] = True

    print("[CT04 RESULT] PASSED", flush=True)


def test_transaction_boundaries_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    evidence = {
        "scenario": "C",
        "CT03": {},
        "CT04": {},
    }

    output = (
        test_stack.evidence
        / "ct03-ct04-transaction-boundaries.json"
    )

    try:
        assert Broker.empty(
            test_stack.broker.snapshot()
        )

        exercise_outbox_boundary(
            test_stack,
            scenario_client,
            seeded_events[0],
            evidence["CT03"],
        )

        exercise_inbox_boundaries(
            test_stack,
            scenario_client,
            seeded_events[1],
            evidence["CT04"],
        )

        record_property("CT03", True)
        record_property("CT04_before_commit", True)
        record_property("CT04_after_commit", True)

        print(
            "[CT03 CT04 RESULT] "
            "All transactional boundaries verified",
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

    # Final distributed audit is performed by the fixture.
