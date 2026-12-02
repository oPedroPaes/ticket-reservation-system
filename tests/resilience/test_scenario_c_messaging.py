"""Messaging resilience tests for isolated Scenario C."""

import json
from time import monotonic
from uuid import UUID

import pytest
from psycopg.rows import dict_row

from shared.idempotency.reservation_id import (
    generate_reservation_id,
)
from shared.payment.simulator import PaymentOutcome

from tests.client.payment_outcome import find_payment_key

from tests.resilience.test_scenario_c_recovery import (
    assert_available,
    confirm_purchase,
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


def read_created_outbox(stack, reservation_id):
    """Read the durable event without modifying its state."""

    with stack.env.database("reservation") as connection:
        with connection.transaction():
            with connection.cursor(
                row_factory=dict_row
            ) as cursor:

                cursor.execute(
                    "SET TRANSACTION READ ONLY"
                )

                cursor.execute(
                    "SET LOCAL statement_timeout = '5s'"
                )

                cursor.execute(
                    """
                    SELECT
                        message_id,
                        aggregate_id,
                        routing_key,
                        created_at,
                        published_at
                    FROM outbox_events
                    WHERE aggregate_id = %s
                      AND routing_key = %s
                    """,
                    (
                        UUID(reservation_id),
                        "reservation.created",
                    ),
                )

                rows = cursor.fetchall()

    return rows


def require_broker_down(stack):
    """Verify the selected broker remains down."""

    baseline = stack.env.containers

    inventory = guarded_inventory(
        stack,
        baseline,
        "rabbitmq",
    )

    broker = inventory["rabbitmq"]["State"]

    assert not broker["Running"]

    assert (
        broker["StartedAt"]
        == baseline["rabbitmq"]["State"]["StartedAt"]
    )

    for name, row in inventory.items():
        if name != "rabbitmq":
            assert row["State"]["Running"], name


def test_purchase_during_broker_outage_c(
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
        "c11-ct02-broker-short",
        PaymentOutcome.APPROVED,
    )

    expected_rid = str(
        generate_reservation_id(key)
    )

    evidence = {
        "scenario": "C",
        "case": "CT02-broker-short",
        "reservation_id": expected_rid,
        "quantity": quantity,
        "fault": None,
        "purchase_response": None,
        "outbox_during_outage": None,
        "outbox_after_recovery": None,
        "reservation_after_recovery": None,
        "payment_after_recovery": None,
        "tickets_after_recovery": None,
    }

    output = (
        test_stack.evidence
        / "ct02-broker-short.json"
    )

    try:
        assert_available(
            client,
            event_id,
            capacity,
        )

        assert read_created_outbox(
            test_stack,
            expected_rid,
        ) == []

        with component_outage(
            test_stack,
            "rabbitmq",
            mode="kill",
        ) as fault:
            evidence["fault"] = fault

            assert fault["outage_confirmed"] is True

            require_broker_down(test_stack)

            started = monotonic()

            response = client.purchase(
                event_id,
                quantity,
                key,
            )

            evidence["purchase_http_seconds"] = (
                monotonic() - started
            )

            evidence["purchase_http_status"] = (
                response.status_code
            )

            evidence["purchase_response"] = (
                response.json()
            )

            assert response.status_code == 202, response.text

            reservation = response.json()

            assert reservation["status"] == "PENDING_PAYMENT"

            rid = reservation["reservation_id"]

            assert rid == expected_rid

            current = client.get_reservation(rid)

            assert current.status_code == 200, current.text

            assert (
                current.json()["status"]
                == "PENDING_PAYMENT"
            )

            assert_available(
                client,
                event_id,
                capacity - quantity,
            )

            # The durable event must exist even though
            # the broker cannot confirm publication.

            rows = read_created_outbox(
                test_stack,
                rid,
            )

            evidence["outbox_during_outage"] = rows

            assert len(rows) == 1

            pending = rows[0]

            assert pending["published_at"] is None

            assert str(pending["aggregate_id"]) == rid

            message_id = str(pending["message_id"])

            payment = client.get_reservation_payment(rid)

            assert payment.status_code == 404, payment.text

            assert (
                payment.json()["error"]["code"]
                == "PAYMENT_NOT_FOUND"
            )

            tickets = client.get_reservation_tickets(rid)

            assert tickets.status_code == 200, tickets.text

            assert tickets.json() == []

            # Replay must not create a second reservation
            # or a second reservation.created event.

            replay = client.purchase(
                event_id,
                quantity,
                key,
            )

            assert replay.status_code == 200, replay.text

            assert replay.headers["Idempotent-Replayed"] == "true"

            assert replay.json()["reservation_id"] == rid

            assert (
                replay.json()["status"]
                == "PENDING_PAYMENT"
            )

            repeated_rows = read_created_outbox(
                test_stack,
                rid,
            )

            assert repeated_rows == rows

            require_broker_down(test_stack)

            print(
                "[CT02 OUTBOX PENDING] "
                + json.dumps(
                    {
                        "reservation_id": rid,
                        "message_id": message_id,
                        "published_at": None,
                        "stock": capacity - quantity,
                        "purchase_http_status": 202,
                    }
                ),
                flush=True,
            )

        assert fault["recovered"] is True

        assert not test_stack.fault_recovery_failed

        recovery_started = monotonic()

        # Preserve the actual state even if the reservation
        # expired before administrative readiness.

        current = client.get_reservation(rid)

        assert current.status_code == 200, current.text

        evidence["reservation_after_admin_readiness"] = (
            current.json()
        )

        confirmed_rid = confirm_purchase(
            client,
            event_id,
            quantity,
            key,
            response=response,
        )

        assert confirmed_rid == rid

        evidence["confirmation_after_admin_readiness_seconds"] = (
            monotonic() - recovery_started
        )

        current = client.get_reservation(rid)

        assert current.status_code == 200

        evidence["reservation_after_recovery"] = current.json()

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 200

        evidence["payment_after_recovery"] = payment.json()

        tickets = client.get_reservation_tickets(rid)

        assert tickets.status_code == 200

        evidence["tickets_after_recovery"] = tickets.json()

        assert current.json()["status"] == "CONFIRMED"

        assert payment.json()["status"] == "APPROVED"

        assert len(tickets.json()) == quantity

        # Delivery can precede the relay's update of
        # published_at. Wait for that update separately.

        deadline = monotonic() + 15

        from time import sleep

        while True:
            rows = read_created_outbox(
                test_stack,
                rid,
            )

            evidence["outbox_after_recovery"] = rows

            assert len(rows) == 1

            assert (
                str(rows[0]["message_id"])
                == message_id
            )

            if rows[0]["published_at"] is not None:
                break

            if monotonic() >= deadline:
                pytest.fail(
                    "Outbox publication was not recorded"
                )

            sleep(0.2)

        assert_available(
            client,
            event_id,
            capacity - quantity,
        )

        replay = client.purchase(
            event_id,
            quantity,
            key,
        )

        assert replay.status_code == 200, replay.text

        assert replay.headers["Idempotent-Replayed"] == "true"

        assert replay.json()["reservation_id"] == rid

        assert replay.json()["status"] == "CONFIRMED"

        metrics = {
            "reservation_id": rid,
            "message_id": message_id,
            "purchase_http_seconds": evidence[
                "purchase_http_seconds"
            ],
            "controlled_outage_seconds": fault[
                "controlled_outage_seconds"
            ],
            "restoration_seconds": fault[
                "restoration_seconds"
            ],
            "confirmation_after_admin_readiness_seconds": (
                evidence[
                    "confirmation_after_admin_readiness_seconds"
                ]
            ),
            "final_status": "CONFIRMED",
            "tickets": quantity,
            "available_quantity": capacity - quantity,
        }

        for name, value in metrics.items():
            record_property(name, value)

        print(
            "[CT02 RESULT] " + json.dumps(metrics),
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

    # Distributed final audit runs during fixture teardown.



def read_reservation_outbox(stack, reservation_id):
    """Read all durable events belonging to one reservation."""

    with stack.env.database("reservation") as connection:
        with connection.transaction():
            with connection.cursor(row_factory=dict_row) as cursor:

                cursor.execute("SET TRANSACTION READ ONLY")
                cursor.execute(
                    "SET LOCAL statement_timeout = '5s'"
                )

                cursor.execute(
                    """
                    SELECT
                        message_id,
                        aggregate_id,
                        routing_key,
                        payload,
                        created_at,
                        published_at
                    FROM outbox_events
                    WHERE aggregate_id = %s
                    ORDER BY created_at, message_id
                    """,
                    (UUID(reservation_id),),
                )

                return cursor.fetchall()


def read_payment_delivery(
    stack,
    reservation_id,
    message_ids,
):
    """Observe Payment Inbox and cancellation tombstone."""

    with stack.env.database("payment") as connection:
        with connection.transaction():
            with connection.cursor(row_factory=dict_row) as cursor:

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

                processed = cursor.fetchall()

                cursor.execute(
                    """
                    SELECT
                        reservation_id,
                        cancel_reason,
                        cancelled_at
                    FROM cancelled_reservations
                    WHERE reservation_id = %s
                    """,
                    (UUID(reservation_id),),
                )

                tombstone = cursor.fetchone()

    return {
        "processed": processed,
        "tombstone": tombstone,
    }


def wait_expiration_while_broker_down(
    stack,
    reservation_id,
    evidence,
):
    from time import sleep

    deadline = monotonic() + 90

    with stack.env.database("reservation") as connection:

        while True:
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
                            status,
                            cancel_reason,
                            created_at,
                            expires_at,
                            clock_timestamp() AS observed_at,
                            EXTRACT(
                                EPOCH FROM
                                clock_timestamp() - expires_at
                            ) AS seconds_after_expiration
                        FROM reservations
                        WHERE id = %s
                        """,
                        (UUID(reservation_id),),
                    )

                    row = cursor.fetchone()

            assert row is not None

            evidence["expiration_samples"].append(row)

            ttl = (
                row["expires_at"] - row["created_at"]
            ).total_seconds()

            assert ttl == 60, (
                f"Unexpected reservation TTL: {ttl}"
            )

            if row["status"] == "CANCELLED":
                assert row["cancel_reason"] == "EXPIRED"

                elapsed = float(
                    row["seconds_after_expiration"]
                )

                assert elapsed >= 0

                evidence[
                    "expiration_observed_after_deadline_seconds"
                ] = elapsed

                evidence["expiration_within_15_seconds"] = (
                    elapsed <= 15
                )

                return row

            assert row["status"] == "PENDING_PAYMENT"

            if monotonic() >= deadline:
                pytest.fail(
                    "Reservation did not expire while "
                    "RabbitMQ was unavailable"
                )

            sleep(0.5)


def test_broker_outage_crosses_expiration_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    from time import sleep

    client = scenario_client
    event = seeded_events[0]

    event_id = event["id"]
    capacity = event["capacity"]
    quantity = 2

    key = find_payment_key(
        "c11-ct02-broker-long",
        PaymentOutcome.APPROVED,
    )

    expected_rid = str(
        generate_reservation_id(key)
    )

    evidence = {
        "scenario": "C",
        "case": "CT02-broker-long",
        "reservation_id": expected_rid,
        "quantity": quantity,
        "fault": None,
        "purchase_response": None,
        "initial_outbox": None,
        "expiration_samples": [],
        "outbox_before_restore": None,
        "outbox_after_restore": None,
        "payment_delivery": None,
        "final_reservation": None,
        "final_payment": None,
        "final_tickets": None,
    }

    output = (
        test_stack.evidence
        / "ct02-broker-long.json"
    )

    try:
        assert_available(
            client,
            event_id,
            capacity,
        )

        assert read_reservation_outbox(
            test_stack,
            expected_rid,
        ) == []

        with component_outage(
            test_stack,
            "rabbitmq",
            mode="kill",
        ) as fault:
            evidence["fault"] = fault

            assert fault["outage_confirmed"] is True

            require_broker_down(test_stack)

            started = monotonic()

            response = client.purchase(
                event_id,
                quantity,
                key,
            )

            evidence["purchase_http_seconds"] = (
                monotonic() - started
            )

            assert response.status_code == 202, response.text

            reservation = response.json()

            evidence["purchase_response"] = reservation

            rid = reservation["reservation_id"]

            assert rid == expected_rid
            assert reservation["status"] == "PENDING_PAYMENT"

            assert_available(
                client,
                event_id,
                capacity - quantity,
            )

            initial = read_reservation_outbox(
                test_stack,
                rid,
            )

            evidence["initial_outbox"] = initial

            assert len(initial) == 1

            assert (
                initial[0]["routing_key"]
                == "reservation.created"
            )

            assert initial[0]["published_at"] is None

            created_id = initial[0]["message_id"]

            # Keep the broker unavailable until the
            # reservation expires autonomously.

            expired = wait_expiration_while_broker_down(
                test_stack,
                rid,
                evidence,
            )

            evidence["expired_reservation"] = expired

            require_broker_down(test_stack)

            current = client.get_reservation(rid)

            assert current.status_code == 200, current.text

            assert current.json()["status"] == "CANCELLED"

            assert current.json()["cancel_reason"] == "EXPIRED"

            assert_available(
                client,
                event_id,
                capacity,
            )

            payment = client.get_reservation_payment(rid)

            assert payment.status_code == 404, payment.text

            assert (
                payment.json()["error"]["code"]
                == "PAYMENT_NOT_FOUND"
            )

            tickets = client.get_reservation_tickets(rid)

            assert tickets.status_code == 200, tickets.text
            assert tickets.json() == []

            rows = read_reservation_outbox(
                test_stack,
                rid,
            )

            evidence["outbox_before_restore"] = rows

            assert len(rows) == 2

            by_route = {
                row["routing_key"]: row
                for row in rows
            }

            assert set(by_route) == {
                "reservation.created",
                "reservation.cancelled",
            }

            assert (
                by_route["reservation.created"]
                == initial[0]
            )

            assert all(
                row["published_at"] is None
                for row in rows
            )

            cancelled_id = (
                by_route["reservation.cancelled"]["message_id"]
            )

            assert created_id != cancelled_id

            replay = client.purchase(
                event_id,
                quantity,
                key,
            )

            assert replay.status_code == 200, replay.text

            assert replay.headers["Idempotent-Replayed"] == "true"

            assert replay.json()["reservation_id"] == rid

            assert replay.json()["status"] == "CANCELLED"

            assert replay.json()["cancel_reason"] == "EXPIRED"

            assert (
                read_reservation_outbox(test_stack, rid)
                == rows
            )

            require_broker_down(test_stack)

            print(
                "[CT02 EXPIRED OFFLINE] "
                + json.dumps({
                    "reservation_id": rid,
                    "created_message_id": str(created_id),
                    "cancelled_message_id": str(cancelled_id),
                    "pending_outbox": len(rows),
                    "stock": capacity,
                    "expiration_delay_seconds": evidence[
                        "expiration_observed_after_deadline_seconds"
                    ],
                }),
                flush=True,
            )

        assert fault["recovered"] is True
        assert not test_stack.fault_recovery_failed

        deadline = monotonic() + 90

        expected_ids = {
            created_id,
            cancelled_id,
        }

        # Wait for both original messages to be published
        # and durably processed by the Payment Service.

        while True:
            published = read_reservation_outbox(
                test_stack,
                rid,
            )

            evidence["outbox_after_restore"] = published

            assert len(published) == 2

            assert {
                row["message_id"]
                for row in published
            } == expected_ids

            # Apart from published_at, the persisted
            # envelopes must remain unchanged.

            original = {
                row["message_id"]: {
                    k: v for k, v in row.items()
                    if k != "published_at"
                }
                for row in rows
            }

            restored = {
                row["message_id"]: {
                    k: v for k, v in row.items()
                    if k != "published_at"
                }
                for row in published
            }

            assert original == restored

            delivery = read_payment_delivery(
                test_stack,
                rid,
                expected_ids,
            )

            evidence["payment_delivery"] = delivery

            processed_ids = {
                row["message_id"]
                for row in delivery["processed"]
            }

            if (
                all(
                    row["published_at"] is not None
                    for row in published
                )
                and processed_ids == expected_ids
                and delivery["tombstone"] is not None
            ):
                break

            if monotonic() >= deadline:
                pytest.fail(
                    "Expired reservation messages "
                    "did not converge after broker recovery"
                )

            sleep(0.5)

        assert (
            delivery["tombstone"]["cancel_reason"]
            == "EXPIRED"
        )

        current = client.get_reservation(rid)

        assert current.status_code == 200, current.text

        evidence["final_reservation"] = current.json()

        assert current.json()["status"] == "CANCELLED"
        assert current.json()["cancel_reason"] == "EXPIRED"

        payment = client.get_reservation_payment(rid)

        evidence["final_payment"] = {
            "http_status": payment.status_code,
            "body": payment.json(),
        }

        if payment.status_code == 404:
            assert (
                payment.json()["error"]["code"]
                == "PAYMENT_NOT_FOUND"
            )

            payment_status = "ABSENT"

        else:
            assert payment.status_code == 200, payment.text

            assert payment.json()["status"] == "REJECTED"

            assert payment.json()["reservation_id"] == rid

            assert (
                payment.json()["amount"]
                == reservation["total_amount"]
            )

            payment_status = "REJECTED"

        tickets = client.get_reservation_tickets(rid)

        assert tickets.status_code == 200, tickets.text

        evidence["final_tickets"] = tickets.json()

        assert tickets.json() == []

        for seeded in seeded_events:
            assert_available(
                client,
                seeded["id"],
                seeded["capacity"],
            )

        replay = client.purchase(
            event_id,
            quantity,
            key,
        )

        assert replay.status_code == 200, replay.text

        assert replay.headers["Idempotent-Replayed"] == "true"

        assert replay.json()["reservation_id"] == rid

        assert replay.json()["status"] == "CANCELLED"

        metrics = {
            "reservation_id": rid,
            "controlled_outage_seconds": fault[
                "controlled_outage_seconds"
            ],
            "restoration_seconds": fault[
                "restoration_seconds"
            ],
            "expiration_observed_after_deadline_seconds": (
                evidence[
                    "expiration_observed_after_deadline_seconds"
                ]
            ),
            "expiration_within_15_seconds": evidence[
                "expiration_within_15_seconds"
            ],
            "published_reservation_events": len(published),
            "processed_payment_events": len(processed_ids),
            "tombstone": True,
            "final_status": "CANCELLED",
            "cancel_reason": "EXPIRED",
            "payment_status": payment_status,
            "tickets": 0,
            "available_quantity": capacity,
        }

        for name, value in metrics.items():
            record_property(name, value)

        print(
            "[CT02 LONG RESULT] "
            + json.dumps(metrics),
            flush=True,
        )

        assert evidence["expiration_within_15_seconds"], (
            "Expiration was not observed within "
            "15 seconds after expires_at"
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

    # Distributed final audit runs during fixture teardown.
