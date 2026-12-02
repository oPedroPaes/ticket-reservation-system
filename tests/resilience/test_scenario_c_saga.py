"""CT07 and CT09: cancellation and Saga message ordering."""

import asyncio
import json
import subprocess
from time import monotonic, sleep
from uuid import UUID

import pytest
from psycopg.rows import dict_row

from ops.scenario_c.broker import Broker

from shared.messaging.connection import AMQPConnection
from shared.messaging.envelope import decode_event
from shared.messaging.publisher import ConfirmedPublisher

from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key

from tests.scenario_c_faults import (
    component_outage,
    guarded_inventory,
    require_isolated_target,
)

from tests.resilience.test_scenario_c_recovery import (
    assert_available,
)

from tests.resilience.test_scenario_c_idempotency import (
    read_outbox,
    read_inbox,
    read_business_counts,
)

from tests.resilience.test_scenario_c_retry import (
    get_delivery,
)


pytestmark = [
    pytest.mark.c_only,
    pytest.mark.resilience,
    pytest.mark.broker,
]


def wait_until(check, *, timeout=30):
    deadline = monotonic() + timeout

    while True:
        result = check()

        if result:
            return result

        if monotonic() >= deadline:
            pytest.fail("Expected Saga condition not observed")

        sleep(0.2)


def read_tombstone(stack, rid):
    with stack.env.database("payment") as connection:
        with connection.transaction():
            with connection.cursor(
                row_factory=dict_row
            ) as cursor:

                cursor.execute("SET TRANSACTION READ ONLY")

                cursor.execute(
                    """
                    SELECT
                        reservation_id,
                        cancel_reason,
                        cancelled_at
                    FROM cancelled_reservations
                    WHERE reservation_id = %s
                    """,
                    (UUID(rid),),
                )

                return cursor.fetchone()


def wait_event(stack, role, rid, route):
    def check():
        rows = read_outbox(stack, role, rid)

        matches = [
            row for row in rows
            if row["routing_key"] == route
        ]

        assert len(matches) <= 1

        if matches and matches[0]["published_at"] is not None:
            return matches[0]

        return None

    return wait_until(check)


def assert_cancelled(client, rid):
    response = client.get_reservation(rid)

    assert response.status_code == 200

    row = response.json()

    assert row["status"] == "CANCELLED"
    assert row["cancel_reason"] == "USER_REQUEST"

    tickets = client.get_reservation_tickets(rid)

    assert tickets.status_code == 200
    assert tickets.json() == []

    return row


def purchase_pending(client, event, label):
    key = find_payment_key(
        label,
        PaymentOutcome.APPROVED,
    )

    response = client.purchase(
        event["id"],
        2,
        key,
    )

    assert response.status_code == 202, response.text

    row = response.json()

    assert row["status"] == "PENDING_PAYMENT"

    return row["reservation_id"]


def cancel_purchase(client, rid):
    response = client.cancel_reservation(rid)

    assert response.status_code == 200, response.text

    return assert_cancelled(client, rid)


# Execute actual Payment Service application code
# in an auxiliary process, using its worker settings.

CHILD = r'''
import asyncio
import importlib
import json
import os
import signal
import sys

signal.alarm(40)

config = json.loads(sys.stdin.readline())

os.environ.update(config["environment"])

from app.config import Settings

from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)

from app.infrastructure.database.unit_of_work import UnitOfWork

from shared.messaging.envelope import decode_event
from shared.payment.simulator import PaymentConfig, PaymentOutcome

settings = Settings()

assert settings.process_role == "worker"
assert settings.service_name == "payment-service"

module = importlib.import_module(
    "app.application.process_payment"
)

event = decode_event(
    json.dumps(config["created"]).encode()
)


def emit(kind, **fields):
    print(
        "C11_SAGA " + json.dumps({
            "kind": kind,
            **fields,
        }),
        flush=True,
    )


async def main():
    engine = create_engine(settings)

    factory = create_session_factory(engine)

    def uow_factory():
        return UnitOfWork(factory, settings)

    original_simulate = module.simulate_payment

    async def controlled_simulation(
        reservation_id,
        payment_config,
        mode,
    ):
        assert str(reservation_id) == config["reservation_id"]

        emit(
            "simulation_started",
            reservation_id=str(reservation_id),
        )

        command = await asyncio.to_thread(
            sys.stdin.readline
        )

        assert command.strip() == "continue"

        result = await original_simulate(
            reservation_id,
            payment_config,
            mode,
        )

        assert result == PaymentOutcome.APPROVED

        emit(
            "simulation_completed",
            outcome=result.value,
        )

        return result

    module.simulate_payment = controlled_simulation

    try:
        await module.process_payment(
            event,
            uow_factory,
            config=PaymentConfig(),
        )

        emit("processing_completed")

    finally:
        await engine.dispose()


asyncio.run(main())
'''


def assert_worker_down(stack, role):
    require_isolated_target(stack)

    worker = f"{role}-worker"

    inventory = guarded_inventory(
        stack,
        stack.env.containers,
        worker,
    )

    assert not inventory[worker]["State"]["Running"]

    for name, row in inventory.items():
        if name != worker:
            assert row["State"]["Running"], name

    return inventory


async def run_controlled_payment(
    stack,
    client,
    rid,
    created,
    evidence,
):
    inventory = assert_worker_down(stack, "payment")

    worker = inventory["payment-worker"]
    host = inventory["payment-http"]

    assert worker["Image"] == host["Image"]

    environment = dict(
        value.split("=", 1)
        for value in worker["Config"]["Env"]
    )

    assert environment["PROCESS_ROLE"] == "worker"

    process = await asyncio.create_subprocess_exec(
        "docker",
        "exec",
        "-i",
        host["Id"],
        "python",
        "-c",
        CHILD,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )

    observations = []
    evidence["child_observations"] = observations

    async def read_marker(expected):
        async with asyncio.timeout(20):
            while True:
                line = await process.stdout.readline()

                assert line, (
                    f"Process ended before marker: {expected}"
                )

                decoded = line.decode().strip()

                if decoded.startswith("C11_SAGA "):
                    marker = json.loads(
                        decoded[len("C11_SAGA "):]
                    )

                    observations.append(marker)

                    assert marker["kind"] == expected

                    return marker

                observations.append({
                    "output": decoded
                })

    try:
        configuration = {
            "environment": environment,
            "reservation_id": rid,
            "created": created["payload"],
        }

        process.stdin.write(
            (
                json.dumps(configuration) + "\n"
            ).encode()
        )

        await process.stdin.drain()

        await read_marker("simulation_started")

        # Payment admission completed, but simulation
        # cannot finish until explicitly released.

        assert await asyncio.to_thread(
            read_business_counts,
            stack,
            rid,
        ) == {
            "reservation": 1,
            "payment": 0,
            "ticket": 0,
        }

        await asyncio.to_thread(
            cancel_purchase,
            client,
            rid,
        )

        cancelled = await asyncio.to_thread(
            wait_event,
            stack,
            "reservation",
            rid,
            "reservation.cancelled",
        )

        evidence["cancelled_event"] = cancelled

        # Process cancellation with the actual Payment
        # handler in another process, while simulation
        # remains blocked.

        await asyncio.to_thread(
            process_cancelled_event,
            stack,
            cancelled,
        )

        tombstone = await asyncio.to_thread(
            read_tombstone,
            stack,
            rid,
        )

        assert tombstone is not None
        assert tombstone["cancel_reason"] == "USER_REQUEST"

        evidence["tombstone_before_completion"] = tombstone

        process.stdin.write(b"continue\n")
        await process.stdin.drain()

        await read_marker("simulation_completed")
        await read_marker("processing_completed")

        code = await asyncio.wait_for(
            process.wait(),
            timeout=10,
        )

        assert code == 0

    finally:
        if process.returncode is None:
            process.stdin.close()

            try:
                await asyncio.wait_for(
                    process.wait(),
                    timeout=5,
                )
            except TimeoutError:
                process.kill()
                await process.wait()


CANCEL_CHILD = r'''
import asyncio
import json
import os
import signal
import sys

signal.alarm(20)

data = json.load(sys.stdin)

os.environ.update(data["environment"])

from app.config import Settings

from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)

from app.infrastructure.database.unit_of_work import UnitOfWork
from app.application.cancel_payment import cancel_payment

from shared.messaging.envelope import decode_event

settings = Settings()

assert settings.service_name == "payment-service"
assert settings.process_role == "worker"

event = decode_event(
    json.dumps(data["payload"]).encode()
)


async def main():
    engine = create_engine(settings)

    try:
        factory = create_session_factory(engine)

        await cancel_payment(
            event,
            lambda: UnitOfWork(factory, settings),
        )

        print("C11_CANCELLATION_COMMITTED", flush=True)

    finally:
        await engine.dispose()


asyncio.run(main())
'''


def process_cancelled_event(stack, cancelled):
    inventory = assert_worker_down(stack, "payment")

    worker = inventory["payment-worker"]
    host = inventory["payment-http"]

    assert worker["Image"] == host["Image"]

    environment = dict(
        value.split("=", 1)
        for value in worker["Config"]["Env"]
    )

    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            host["Id"],
            "python",
            "-c",
            CANCEL_CHILD,
        ],
        input=json.dumps({
            "environment": environment,
            "payload": cancelled["payload"],
        }),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=25,
        check=False,
    )

    assert result.returncode == 0, result.stdout

    assert (
        "C11_CANCELLATION_COMMITTED"
        in result.stdout
    )


def exercise_during_simulation(
    stack,
    client,
    event,
    evidence,
):
    with component_outage(
        stack,
        "payment-worker",
        mode="stop",
    ) as fault:

        evidence["fault"] = fault

        assert_worker_down(stack, "payment")

        rid = purchase_pending(
            client,
            event,
            "c11-ct07-during-simulation",
        )

        evidence["reservation_id"] = rid

        created = wait_event(
            stack,
            "reservation",
            rid,
            "reservation.created",
        )

        evidence["created"] = created

        asyncio.run(
            run_controlled_payment(
                stack,
                client,
                rid,
                created,
                evidence,
            )
        )

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 200
        assert payment.json()["status"] == "REJECTED"

        evidence["payment_before_restore"] = payment.json()

        assert read_outbox(
            stack,
            "payment",
            rid,
        ) == []

        assert_cancelled(client, rid)

    assert fault["recovered"]

    assert not stack.fault_recovery_failed

    assert_cancelled(client, rid)

    payment = client.get_reservation_payment(rid)

    assert payment.status_code == 200

    assert payment.json() == (
        evidence["payment_before_restore"]
    )

    assert_available(
        client,
        event["id"],
        event["capacity"],
    )

    evidence["passed"] = True

    print("[CT07-A RESULT] PASSED", flush=True)


def exercise_cancel_before_created(
    stack,
    client,
    event,
    evidence,
):
    with component_outage(
        stack,
        "payment-worker",
        mode="stop",
    ) as fault:

        evidence["fault"] = fault

        assert_worker_down(stack, "payment")

        rid = purchase_pending(
            client,
            event,
            "c11-ct09-cancel-before-created",
        )

        evidence["reservation_id"] = rid

        created = wait_event(
            stack,
            "reservation",
            rid,
            "reservation.created",
        )

        cancel_purchase(client, rid)

        cancelled = wait_event(
            stack,
            "reservation",
            rid,
            "reservation.cancelled",
        )

        evidence["created"] = created
        evidence["cancelled"] = cancelled

        # Deterministically deliver cancellation to the
        # real application handler before creation.

        process_cancelled_event(
            stack,
            cancelled,
        )

        tombstone = read_tombstone(
            stack,
            rid,
        )

        assert tombstone is not None

        assert tombstone["cancel_reason"] == "USER_REQUEST"

        evidence["tombstone_before_created"] = tombstone

        assert read_inbox(
            stack,
            "payment",
            [created["message_id"]],
        ) == []

        assert client.get_reservation_payment(
            rid
        ).status_code == 404

    assert fault["recovered"]

    assert not stack.fault_recovery_failed

    def processed():
        rows = read_inbox(
            stack,
            "payment",
            [
                created["message_id"],
                cancelled["message_id"],
            ],
        )

        return rows if len(rows) == 2 else None

    evidence["final_inbox"] = wait_until(processed)

    assert client.get_reservation_payment(
        rid
    ).status_code == 404

    assert read_outbox(
        stack,
        "payment",
        rid,
    ) == []

    assert_cancelled(client, rid)

    assert_available(
        client,
        event["id"],
        event["capacity"],
    )

    evidence["passed"] = True

    print("[CT09 RESULT] PASSED", flush=True)


def exercise_late_approval(
    stack,
    client,
    event,
    evidence,
):
    # Keep Reservation consumer inactive while the
    # real Payment worker generates an approval.

    with component_outage(
        stack,
        "reservation-worker",
        mode="stop",
    ) as fault:

        evidence["fault"] = fault

        assert_worker_down(stack, "reservation")

        rid = purchase_pending(
            client,
            event,
            "c11-ct07-late-approval",
        )

        evidence["reservation_id"] = rid

        created = [
            row for row in read_outbox(
                stack,
                "reservation",
                rid,
            )
            if row["routing_key"] == "reservation.created"
        ]

        assert len(created) == 1
        assert created[0]["published_at"] is None

        async def publish_created():
            port = stack.target.ports["rabbitmq"][5672]

            url = (
                f"amqp://ops_user:ops_local"
                f"@127.0.0.1:{port}/scenario-c"
            )

            async with AMQPConnection(
                url=url,
                prefetch_count=1,
            ) as amqp:

                publisher = ConfirmedPublisher(
                    amqp.publisher_channel,
                    service_name="reservation-service",
                )

                await publisher.publish_event(
                    decode_event(
                        json.dumps(
                            created[0]["payload"]
                        ).encode()
                    )
                )

        asyncio.run(publish_created())

        approved = wait_event(
            stack,
            "payment",
            rid,
            "payment.approved",
        )

        evidence["approved_event"] = approved

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 200

        assert payment.json()["status"] == "APPROVED"

        evidence["approved_payment"] = payment.json()

        reservation = client.get_reservation(rid)

        assert reservation.status_code == 200

        assert (
            reservation.json()["status"]
            == "PENDING_PAYMENT"
        )

        cancel_purchase(client, rid)

        assert read_inbox(
            stack,
            "reservation",
            [approved["message_id"]],
        ) == []

    assert fault["recovered"]

    assert not stack.fault_recovery_failed

    def compensated():
        response = client.get_reservation_payment(rid)

        assert response.status_code == 200

        row = response.json()

        if row["status"] == "REJECTED":
            return row

        return None

    evidence["compensated_payment"] = wait_until(
        compensated
    )

    assert (
        evidence["compensated_payment"]["id"]
        == evidence["approved_payment"]["id"]
    )

    assert_cancelled(client, rid)

    evidence["approval_inbox"] = wait_until(
        lambda: read_inbox(
            stack,
            "reservation",
            [approved["message_id"]],
        )
    )

    assert_available(
        client,
        event["id"],
        event["capacity"],
    )

    assert read_business_counts(
        stack,
        rid,
    ) == {
        "reservation": 1,
        "payment": 1,
        "ticket": 0,
    }

    evidence["passed"] = True

    print("[CT07-B RESULT] PASSED", flush=True)


def test_saga_cancellation_ordering_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    evidence = {
        "scenario": "C",
        "CT07-A": {},
        "CT07-B": {},
        "CT09": {},
    }

    output = (
        test_stack.evidence
        / "ct07-ct09-saga-ordering.json"
    )

    try:
        assert Broker.empty(
            test_stack.broker.snapshot()
        )

        exercise_during_simulation(
            test_stack,
            scenario_client,
            seeded_events[0],
            evidence["CT07-A"],
        )

        exercise_cancel_before_created(
            test_stack,
            scenario_client,
            seeded_events[1],
            evidence["CT09"],
        )

        exercise_late_approval(
            test_stack,
            scenario_client,
            seeded_events[2],
            evidence["CT07-B"],
        )

        for name in ("CT07-A", "CT07-B", "CT09"):
            record_property(name, True)

        print(
            "[CT07 CT09 RESULT] All cases passed",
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
