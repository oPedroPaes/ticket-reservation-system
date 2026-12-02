"""CT05: distributed message and business idempotency."""

import asyncio
import json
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
from tests.scenario_c_faults import require_isolated_target

from tests.resilience.test_scenario_c_recovery import (
    assert_available,
    confirm_purchase,
)

from tests.resilience.test_scenario_c_dead_letter import (
    new_event,
)


pytestmark = [
    pytest.mark.c_only,
    pytest.mark.resilience,
    pytest.mark.broker,
]


ROUTES = (
    ("reservation", "reservation.created", "payment"),
    ("payment", "payment.approved", "reservation"),
    ("reservation", "reservation.confirmed", "ticket"),
)


def read_outbox(stack, role, rid):
    with stack.env.database(role) as connection:
        with connection.transaction():
            with connection.cursor(
                row_factory=dict_row
            ) as cursor:

                cursor.execute("SET TRANSACTION READ ONLY")

                cursor.execute(
                    "SET LOCAL statement_timeout = '5s'"
                )

                cursor.execute(
                    """
                    SELECT
                        message_id,
                        routing_key,
                        aggregate_id,
                        payload,
                        created_at,
                        published_at
                    FROM outbox_events
                    WHERE aggregate_id = %s
                    ORDER BY message_id
                    """,
                    (UUID(rid),),
                )

                return cursor.fetchall()


def read_inbox(stack, role, message_ids):
    with stack.env.database(role) as connection:
        with connection.transaction():
            with connection.cursor(
                row_factory=dict_row
            ) as cursor:

                cursor.execute("SET TRANSACTION READ ONLY")

                cursor.execute(
                    "SET LOCAL statement_timeout = '5s'"
                )

                cursor.execute(
                    """
                    SELECT message_id, processed_at
                    FROM processed_events
                    WHERE message_id = ANY(%s)
                    ORDER BY message_id
                    """,
                    ([UUID(str(mid)) for mid in message_ids],),
                )

                return cursor.fetchall()


def read_business_counts(stack, rid):
    tables = {
        "reservation": "reservations",
        "payment": "payments",
        "ticket": "tickets",
    }

    counts = {}

    for role, table in tables.items():
        column = (
            "id"
            if role == "reservation"
            else "reservation_id"
        )

        with stack.env.database(role) as connection:
            with connection.transaction():
                with connection.cursor(
                    row_factory=dict_row
                ) as cursor:

                    cursor.execute("SET TRANSACTION READ ONLY")

                    cursor.execute(
                        "SET LOCAL statement_timeout = '5s'"
                    )

                    cursor.execute(
                        f"""
                        SELECT count(*) AS total
                        FROM {table}
                        WHERE {column} = %s
                        """,
                        (UUID(rid),),
                    )

                    counts[role] = cursor.fetchone()["total"]

    return counts


def business_snapshot(client, rid):
    reservation = client.get_reservation(rid)
    payment = client.get_reservation_payment(rid)
    tickets = client.get_reservation_tickets(rid)

    assert reservation.status_code == 200
    assert payment.status_code == 200
    assert tickets.status_code == 200

    return {
        "reservation": reservation.json(),
        "payment": payment.json(),
        "tickets": sorted(
            tickets.json(),
            key=lambda item: item["id"],
        ),
    }


def wait_published_events(stack, rid):
    deadline = monotonic() + 30

    while True:
        outboxes = {
            role: read_outbox(stack, role, rid)
            for role in ("reservation", "payment")
        }

        records = {}

        for source, route, destination in ROUTES:
            matches = [
                row for row in outboxes[source]
                if row["routing_key"] == route
            ]

            assert len(matches) <= 1

            if (
                matches
                and matches[0]["published_at"] is not None
            ):
                records[route] = matches[0]

        if len(records) == 3:
            inboxes = {}

            for source, route, destination in ROUTES:
                rows = read_inbox(
                    stack,
                    destination,
                    [records[route]["message_id"]],
                )

                if len(rows) == 1:
                    inboxes[route] = rows[0]

            if len(inboxes) == 3:
                return records, outboxes, inboxes

        if monotonic() >= deadline:
            pytest.fail("Original Saga did not stabilize")

        sleep(0.5)


async def publish_duplicate_batch(stack, records, evidence):
    port = stack.target.ports["rabbitmq"][5672]

    url = (
        f"amqp://ops_user:ops_local"
        f"@127.0.0.1:{port}/scenario-c"
    )

    duplicates = {}

    async with AMQPConnection(
        url=url,
        prefetch_count=1,
    ) as amqp:

        for source, route, destination in ROUTES:
            row = records[route]

            original = decode_event(
                json.dumps(
                    row["payload"]
                ).encode("utf-8")
            )

            duplicate = new_event(row)

            assert original.message_id != duplicate.message_id

            assert original.aggregate_id == duplicate.aggregate_id
            assert original.payload == duplicate.payload

            publisher = ConfirmedPublisher(
                amqp.publisher_channel,
                service_name=f"{source}-service",
            )

            await publisher.publish_event(original)

            evidence["publications"].append({
                "route": route,
                "variant": "same_message_id",
                "message_id": str(original.message_id),
                "confirmed": True,
            })

            await publisher.publish_event(duplicate)

            evidence["publications"].append({
                "route": route,
                "variant": "new_message_id",
                "message_id": str(duplicate.message_id),
                "confirmed": True,
            })

            duplicates[route] = duplicate.message_id

    return duplicates


def test_distributed_message_idempotency_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    client = scenario_client
    event = seeded_events[0]

    key = find_payment_key(
        "c11-ct05-distributed-duplicates",
        PaymentOutcome.APPROVED,
    )

    evidence = {
        "scenario": "C",
        "case": "CT05",
        "publications": [],
        "inbox_after": {},
        "broker_samples": [],
    }

    output = (
        test_stack.evidence
        / "ct05-distributed-idempotency.json"
    )

    try:
        rid = confirm_purchase(
            client,
            event["id"],
            2,
            key,
        )

        evidence["reservation_id"] = rid

        records, outboxes, inboxes = (
            wait_published_events(test_stack, rid)
        )

        original_business = business_snapshot(
            client,
            rid,
        )

        evidence["original_business"] = original_business
        evidence["original_outboxes"] = outboxes
        evidence["original_inboxes"] = inboxes

        expected_counts = {
            "reservation": 1,
            "payment": 1,
            "ticket": 2,
        }

        assert read_business_counts(
            test_stack,
            rid,
        ) == expected_counts

        assert_available(
            client,
            event["id"],
            event["capacity"] - 2,
        )

        # Guard the isolated environment before publishing.

        require_isolated_target(test_stack)
        test_stack.env.check_identity()

        assert Broker.empty(
            test_stack.broker.snapshot()
        )

        duplicates = asyncio.run(
            publish_duplicate_batch(
                test_stack,
                records,
                evidence,
            )
        )

        deadline = monotonic() + 60
        stable_empty = 0

        while True:
            all_processed = True

            for source, route, destination in ROUTES:
                original_id = records[route]["message_id"]
                duplicate_id = duplicates[route]

                rows = read_inbox(
                    test_stack,
                    destination,
                    [original_id, duplicate_id],
                )

                evidence["inbox_after"][route] = rows

                if len(rows) != 2:
                    all_processed = False
                    continue

                by_id = {
                    str(row["message_id"]): row
                    for row in rows
                }

                assert set(by_id) == {
                    str(original_id),
                    str(duplicate_id),
                }

                assert (
                    by_id[str(original_id)]
                    == inboxes[route]
                )

            snapshot = test_stack.broker.snapshot()

            evidence["broker_samples"].append(snapshot)

            for name, row in snapshot["queues"].items():
                if name.endswith(".dlq") or name == "unroutable.queue":
                    assert Broker.depth(row) == 0

            if all_processed and Broker.empty(snapshot):
                stable_empty += 1
            else:
                stable_empty = 0

            if stable_empty >= 2:
                break

            if monotonic() >= deadline:
                pytest.fail(
                    "Duplicate messages did not stabilize"
                )

            sleep(0.5)

        final_business = business_snapshot(
            client,
            rid,
        )

        evidence["final_business"] = final_business

        assert final_business == original_business

        final_counts = read_business_counts(
            test_stack,
            rid,
        )

        evidence["final_counts"] = final_counts

        assert final_counts == expected_counts

        for role in ("reservation", "payment"):
            current = read_outbox(
                test_stack,
                role,
                rid,
            )

            assert current == outboxes[role]

        assert_available(
            client,
            event["id"],
            event["capacity"] - 2,
        )

        metrics = {
            "reservation_id": rid,
            "events_tested": 3,
            "duplicate_publications": 6,
            "new_inbox_entries": 3,
            "reservations": 1,
            "payments": 1,
            "tickets": 2,
            "additional_outbox_events": 0,
            "available_quantity": event["capacity"] - 2,
            "business_state_preserved": True,
        }

        evidence["metrics"] = metrics

        for name, value in metrics.items():
            record_property(name, value)

        print(
            "[CT05 RESULT] " + json.dumps(metrics),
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
