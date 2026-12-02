"""CT01 and CT10: SQL/Redis interruption boundaries."""

import asyncio
import json
import subprocess
from time import monotonic, sleep
from uuid import UUID

import pytest
from psycopg.rows import dict_row

from ops.common import connect_redis
from ops.scenario_c.broker import Broker

from shared.idempotency.reservation_id import (
    generate_reservation_id,
)
from shared.messaging.connection import AMQPConnection
from shared.messaging.envelope import decode_event
from shared.messaging.publisher import ConfirmedPublisher
from shared.payment.simulator import PaymentOutcome

from shared.redis.keys import (
    available_key,
    holds_key,
)

from tests.client.payment_outcome import find_payment_key

from tests.scenario_c_faults import (
    component_outage,
    require_isolated_target,
)

from tests.resilience.test_scenario_c_recovery import (
    assert_available,
    confirm_purchase,
)

from tests.resilience.test_scenario_c_idempotency import (
    read_outbox,
    read_inbox,
    read_business_counts,
)

from tests.resilience.test_scenario_c_saga import (
    assert_worker_down,
    wait_event,
)

from tests.resilience.test_scenario_c_boundaries import (
    wait_duplicate_log,
)

from tests.resilience.test_scenario_c_redis import (
    consistent_event,
    sample_hot_event,
)


pytestmark = [
    pytest.mark.c_only,
    pytest.mark.resilience,
    pytest.mark.broker,
]


CHILD = r'''
import asyncio
import importlib
import json
import os
import signal
import sys

from uuid import UUID, uuid4

signal.alarm(25)

data = json.load(sys.stdin)

os.environ.update(data["environment"])

from app.config import Settings
from app.application.dto import CreateReservationData

from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)

from app.infrastructure.database.unit_of_work import UnitOfWork

from app.infrastructure.redis.connection import (
    create_redis_client,
)

from app.infrastructure.redis.runtime import (
    create_stock_runtime,
)

from shared.messaging.envelope import decode_event

from shared.redis.keys import (
    available_key,
    holds_key,
    release_pending_key,
)

from sqlalchemy import text

settings = Settings()

assert settings.service_name == "reservation-service"
assert settings.process_role == "worker"

mode = data["mode"]
rid = UUID(data["reservation_id"])
eid = UUID(data["event_id"])


async def main():
    engine = create_engine(settings)
    factory = create_session_factory(engine)
    redis = create_redis_client(settings)

    def uow_factory():
        return UnitOfWork(factory, settings)

    runtime = create_stock_runtime(
        settings=settings,
        redis_client=redis,
        uow_factory=uow_factory,
    )

    async def redis_state():
        return {
            "available": int(
                await redis.get(available_key(eid))
            ),
            "holds": [
                str(member)
                for member in await redis.zrange(
                    holds_key(eid), 0, -1
                )
            ],
            "release_pending": bool(
                await redis.exists(
                    release_pending_key(rid)
                )
            ),
        }

    def crash(**fields):
        print(
            "C11_STOCK_BOUNDARY " + json.dumps({
                "mode": mode,
                "reservation_id": str(rid),
                "event_id": str(eid),
                **fields,
            }),
            flush=True,
        )

        os._exit(77)

    try:
        if mode in ("before_commit", "after_commit"):
            module = importlib.import_module(
                "app.application.create_reservation"
            )

            real_commit = UnitOfWork.commit

            async def interrupted_commit(self):
                await self.session.flush()

                async def count(table, column):
                    result = await self.session.execute(
                        text(
                            f"SELECT count(*) FROM {table} "
                            f"WHERE {column} = CAST(:rid AS uuid)"
                        ),
                        {"rid": str(rid)},
                    )
                    return result.scalar_one()

                counts = {
                    "reservation": await count(
                        "reservations", "id"
                    ),
                    "idempotency": await count(
                        "idempotency_keys", "reservation_id"
                    ),
                    "outbox": await count(
                        "outbox_events", "aggregate_id"
                    ),
                }

                assert counts == {
                    "reservation": 1,
                    "idempotency": 1,
                    "outbox": 1,
                }

                stock = await self.session.execute(
                    text(
                        "SELECT available_quantity "
                        "FROM events "
                        "WHERE id = CAST(:eid AS uuid)"
                    ),
                    {"eid": str(eid)},
                )

                assert stock.scalar_one() == 18

                before = await redis_state()

                assert before["available"] == 18

                assert any(
                    member.startswith(f"{rid}:")
                    for member in before["holds"]
                )

                committed = mode == "after_commit"

                if committed:
                    await real_commit(self)

                crash(
                    committed=committed,
                    sql_writes=counts,
                    redis_before_commit=before,
                    redis_at_interruption=await redis_state(),
                )

            UnitOfWork.commit = interrupted_commit

            await module.create_reservation(
                CreateReservationData(
                    event_id=eid,
                    quantity=2,
                    idempotency_key=data["key"],
                ),
                uow_factory,
                ttl_seconds=60,
                correlation_id=str(uuid4()),
                redis_inventory=runtime.guard,
            )

        elif mode == "before_compensation":
            module = importlib.import_module(
                "app.application.event_handler"
            )

            async def interrupted_compensation(
                authorization,
                uow_factory,
                redis_inventory,
            ):
                assert authorization.attempt.reservation_id == rid

                state = await redis_state()

                assert state["available"] == 18
                assert state["release_pending"]

                crash(
                    committed=True,
                    compensation_executed=False,
                    redis_at_interruption=state,
                )

            module.compensate_committed_reservation = (
                interrupted_compensation
            )

            handler = module.ReservationEventHandler(
                uow_factory=uow_factory,
                redis_inventory=runtime.guard,
            )

            event = decode_event(
                json.dumps(data["payment_event"]).encode()
            )

            assert event.event_type == "PaymentRejected"
            assert event.aggregate_id == rid

            await handler(event)

        raise AssertionError("Interruption boundary not reached")

    finally:
        await redis.aclose()
        await engine.dispose()


asyncio.run(main())
'''


def interrupt(stack, mode, event, rid, **data):
    require_isolated_target(stack)
    stack.env.check_identity()

    if mode == "before_compensation":
        inventory = assert_worker_down(
            stack, "reservation"
        )
    else:
        inventory = stack.env.containers

        assert all(
            row["State"]["Running"]
            for row in inventory.values()
        )

    host = inventory["reservation-http"]
    worker = inventory["reservation-worker"]

    assert host["Image"] == worker["Image"]

    environment = dict(
        value.split("=", 1)
        for value in worker["Config"]["Env"]
    )

    assert environment["PROCESS_ROLE"] == "worker"

    result = subprocess.run(
        [
            "docker", "exec", "-i",
            host["Id"],
            "python", "-c", CHILD,
        ],
        input=json.dumps({
            "environment": environment,
            "mode": mode,
            "event_id": event["id"],
            "reservation_id": rid,
            **data,
        }),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=35,
        check=False,
    )

    assert result.returncode == 77, result.stdout

    prefix = "C11_STOCK_BOUNDARY "

    rows = [
        json.loads(line[len(prefix):])
        for line in result.stdout.splitlines()
        if line.startswith(prefix)
    ]

    assert len(rows) == 1, result.stdout

    row = rows[0]

    assert row["mode"] == mode
    assert row["reservation_id"] == rid
    assert row["event_id"] == event["id"]

    row["exit_code"] = result.returncode

    print(
        "[C11 STOCK BOUNDARY] " + json.dumps(row),
        flush=True,
    )

    return row


def persistent_state(stack, event, rid):
    with stack.env.database("reservation") as connection:
        with connection.transaction():
            with connection.cursor(
                row_factory=dict_row
            ) as cursor:

                cursor.execute("SET TRANSACTION READ ONLY")

                cursor.execute(
                    """
                    SELECT available_quantity
                    FROM events
                    WHERE id = %s
                    """,
                    (UUID(event["id"]),),
                )

                available = cursor.fetchone()[
                    "available_quantity"
                ]

                cursor.execute(
                    """
                    SELECT status, cancel_reason
                    FROM reservations
                    WHERE id = %s
                    """,
                    (UUID(rid),),
                )

                reservation = cursor.fetchone()

                cursor.execute(
                    """
                    SELECT count(*) AS total
                    FROM idempotency_keys
                    WHERE reservation_id = %s
                    """,
                    (UUID(rid),),
                )

                idempotency = cursor.fetchone()["total"]

                return {
                    "available": available,
                    "reservation": reservation,
                    "idempotency": idempotency,
                }


async def observe_recovery(
    stack,
    event,
    expected,
    started,
    evidence,
):
    samples = evidence.setdefault("samples", [])

    target = {
        "event_id": event["id"],
        "capacity": event["capacity"],
        "available_quantity": expected,
    }

    async with connect_redis("C") as redis:
        from ops.redis_diagnostics import validate_run_id

        run_id = stack.env.redis_id

        assert validate_run_id(
            await redis.info("server")
        ) == run_id

        with stack.env.database(
            "reservation"
        ) as connection:

            deadline = monotonic() + 60

            while True:
                result = await sample_hot_event(
                    connection,
                    redis,
                    target,
                    run_id,
                )

                elapsed = monotonic() - started

                samples.append({
                    "elapsed_seconds": elapsed,
                    "event": result,
                })

                if consistent_event(result):
                    assert result["redis_available"] == expected

                    evidence["recovery_observed_seconds"] = elapsed
                    evidence["final_stock"] = result

                    return

                if monotonic() >= deadline:
                    pytest.fail(
                        "Stock boundary did not recover: "
                        + json.dumps(result)
                    )

                await asyncio.sleep(0.5)


def exercise_creation(stack, client, event, mode, evidence):
    key = find_payment_key(
        f"c11-ct01-{mode}",
        PaymentOutcome.APPROVED,
    )

    rid = str(generate_reservation_id(key))

    evidence["reservation_id"] = rid

    assert_available(
        client,
        event["id"],
        20,
    )

    started = monotonic()

    evidence["interruption"] = interrupt(
        stack,
        mode,
        event,
        rid,
        key=key,
    )

    state = persistent_state(
        stack,
        event,
        rid,
    )

    evidence["persistent_after_interruption"] = state

    outbox = read_outbox(
        stack,
        "reservation",
        rid,
    )

    evidence["outbox_after_interruption"] = outbox

    if mode == "before_commit":
        assert state == {
            "available": 20,
            "reservation": None,
            "idempotency": 0,
        }

        assert outbox == []

        assert client.get_reservation_payment(
            rid
        ).status_code == 404

        assert read_business_counts(
            stack,
            rid,
        ) == {
            "reservation": 0,
            "payment": 0,
            "ticket": 0,
        }

        expected = 20

    else:
        assert state["available"] == 18
        assert state["reservation"] is not None
        assert state["idempotency"] == 1

        created = [
            row for row in outbox
            if row["routing_key"] == "reservation.created"
        ]

        assert len(created) == 1

        evidence["original_created"] = created[0]

        expected = 18

    residual = evidence["interruption"][
        "redis_at_interruption"
    ]

    assert residual["available"] == 18

    assert any(
        member.startswith(f"{rid}:")
        for member in residual["holds"]
    )

    asyncio.run(
        observe_recovery(
            stack,
            event,
            expected,
            started,
            evidence,
        )
    )

    # Reuse the same idempotency key after recovery.

    response = client.purchase(
        event["id"],
        2,
        key,
    )

    if mode == "before_commit":
        assert response.status_code == 202
    else:
        assert response.status_code == 200
        assert response.headers["Idempotent-Replayed"] == "true"

    assert response.json()["reservation_id"] == rid

    evidence["replay_response"] = {
        "status_code": response.status_code,
        "body": response.json(),
        "idempotent_replayed": response.headers.get(
            "Idempotent-Replayed"
        ),
    }

    if mode == "before_commit":
        assert confirm_purchase(
            client,
            event["id"],
            2,
            key,
            response=response,
        ) == rid

    else:
        from tests.client.purchase_flow import (
            wait_for_terminal,
        )

        from tests.resilience.test_scenario_c_saga import (
            wait_until,
        )

        terminal = wait_for_terminal(
            client,
            response.json(),
            deadline=monotonic() + 90,
        )

        assert terminal["reservation_id"] == rid
        assert terminal["status"] == "CONFIRMED"

        def tickets_issued():
            result = client.get_reservation_tickets(rid)

            assert result.status_code == 200

            rows = result.json()

            assert len(rows) <= 2

            return rows if len(rows) == 2 else None

        tickets = wait_until(
            tickets_issued,
            timeout=30,
        )

        assert len({
            row["id"] for row in tickets
        }) == 2

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 200
        assert payment.json()["status"] == "APPROVED"

        evidence["final_reservation"] = terminal
        evidence["final_payment"] = payment.json()
        evidence["final_tickets"] = tickets

    assert_available(client, event["id"], 18)

    assert read_business_counts(
        stack,
        rid,
    ) == {
        "reservation": 1,
        "payment": 1,
        "ticket": 2,
    }

    if mode == "after_commit":
        final = [
            row for row in read_outbox(
                stack, "reservation", rid
            )
            if row["routing_key"] == "reservation.created"
        ]

        assert len(final) == 1

        assert final[0]["message_id"] == (
            evidence["original_created"]["message_id"]
        )

        assert final[0]["published_at"] is not None

    evidence["passed"] = True

    print(
        f"[CT01 {mode} RESULT] PASSED",
        flush=True,
    )


async def publish_created(stack, row):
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
                json.dumps(row["payload"]).encode()
            )
        )


def exercise_compensation(stack, client, event, evidence):
    key = find_payment_key(
        "c11-ct10-compensation",
        PaymentOutcome.REJECTED,
    )

    with component_outage(
        stack,
        "reservation-worker",
        mode="stop",
    ) as fault:

        evidence["fault"] = fault

        assert_worker_down(stack, "reservation")

        response = client.purchase(
            event["id"],
            2,
            key,
        )

        assert response.status_code == 202

        rid = response.json()["reservation_id"]

        evidence["reservation_id"] = rid

        created = read_outbox(
            stack,
            "reservation",
            rid,
        )

        assert len(created) == 1
        assert created[0]["routing_key"] == "reservation.created"
        assert created[0]["published_at"] is None

        asyncio.run(
            publish_created(stack, created[0])
        )

        rejected = wait_event(
            stack,
            "payment",
            rid,
            "payment.rejected",
        )

        evidence["rejected_event"] = rejected

        started = monotonic()

        evidence["interruption"] = interrupt(
            stack,
            "before_compensation",
            event,
            rid,
            payment_event=rejected["payload"],
        )

        state = persistent_state(
            stack,
            event,
            rid,
        )

        evidence["persistent_after_interruption"] = state

        assert state["available"] == 20

        assert state["reservation"]["status"] == "CANCELLED"

        assert (
            state["reservation"]["cancel_reason"]
            == "PAYMENT_REJECTED"
        )

        original_inbox = read_inbox(
            stack,
            "reservation",
            [rejected["message_id"]],
        )

        assert len(original_inbox) == 1

        evidence["original_inbox"] = original_inbox

    assert fault["recovered"]
    assert not stack.fault_recovery_failed

    evidence["duplicate_log"] = wait_duplicate_log(
        stack,
        "reservation",
        rejected["message_id"],
    )

    asyncio.run(
        observe_recovery(
            stack,
            event,
            20,
            started,
            evidence,
        )
    )

    assert read_inbox(
        stack,
        "reservation",
        [rejected["message_id"]],
    ) == original_inbox

    reservation = client.get_reservation(rid)

    assert reservation.status_code == 200
    assert reservation.json()["status"] == "CANCELLED"

    payment = client.get_reservation_payment(rid)

    assert payment.status_code == 200
    assert payment.json()["status"] == "REJECTED"

    tickets = client.get_reservation_tickets(rid)

    assert tickets.status_code == 200
    assert tickets.json() == []

    assert_available(client, event["id"], 20)

    assert read_business_counts(
        stack,
        rid,
    ) == {
        "reservation": 1,
        "payment": 1,
        "ticket": 0,
    }

    evidence["passed"] = True

    print("[CT10 RESULT] PASSED", flush=True)


def test_stock_transaction_boundaries_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    evidence = {
        "scenario": "C",
        "CT01-A": {},
        "CT01-B": {},
        "CT10": {},
    }

    output = (
        test_stack.evidence
        / "ct01-ct10-stock-boundaries.json"
    )

    try:
        assert Broker.empty(
            test_stack.broker.snapshot()
        )

        exercise_creation(
            test_stack,
            scenario_client,
            seeded_events[0],
            "before_commit",
            evidence["CT01-A"],
        )

        exercise_creation(
            test_stack,
            scenario_client,
            seeded_events[1],
            "after_commit",
            evidence["CT01-B"],
        )

        exercise_compensation(
            test_stack,
            scenario_client,
            seeded_events[2],
            evidence["CT10"],
        )

        for name in ("CT01-A", "CT01-B", "CT10"):
            record_property(name, True)

        print(
            "[CT01 CT10 RESULT] All cases passed",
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
