from contextlib import contextmanager

import pytest

from shared.idempotency.reservation_id import (
    generate_reservation_id,
)
from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key


@contextmanager
def fail_insert(database, table):
    conditions = {
        "idempotency_keys": "",
        "tickets": "WHEN (NEW.sequence_number = 2)",
    }

    if table not in conditions:
        raise ValueError(
            f"Unsupported table: {table}"
        )

    condition = conditions[table]

    with database() as connection:
        connection.execute("""
            CREATE FUNCTION test_fail_insert()
            RETURNS trigger
            LANGUAGE plpgsql
            AS $$
            BEGIN
                RAISE EXCEPTION
                    'Intentional test failure'
                    USING ERRCODE = 'P0001';
            END;
            $$;
        """)

        connection.execute(f"""
            CREATE TRIGGER test_fail_insert_trigger
            AFTER INSERT ON {table}
            FOR EACH ROW
            {condition}
            EXECUTE FUNCTION test_fail_insert();
        """)

    try:
        yield

    finally:
        with database() as connection:
            connection.execute(f"""
                DROP TRIGGER test_fail_insert_trigger
                ON {table};
            """)

            connection.execute("""
                DROP FUNCTION test_fail_insert();
            """)


@pytest.mark.ab_only
def test_reservation_creation_rolls_back(
    scenario_client,
    seeded_events,
    database,
    invariant_report,
    test_stack,
):
    event = seeded_events[0]

    key = "reservation-rollback-01"

    reservation_id = str(
        generate_reservation_id(key)
    )

    with fail_insert(database, "idempotency_keys"):
        with test_stack.client() as failing_client:
            response = failing_client.reserve(
                event["id"],
                4,
                key,
            )

            assert response.status_code == 500, response.text

    reservation = scenario_client.get_reservation(
        reservation_id
    )

    assert reservation.status_code == 404

    stock = scenario_client.get_event(event["id"])

    assert stock.status_code == 200
    assert stock.json()["available_quantity"] == 20

    report = invariant_report()

    assert report["counts"]["reservations"] == 0
    assert report["counts"]["idempotency_keys"] == 0
    assert report["counts"]["payments"] == 0
    assert report["counts"]["tickets"] == 0
    assert report["violations"] == []

    retry = scenario_client.reserve(
        event["id"],
        4,
        key,
    )

    assert retry.status_code == 201

    assert retry.json()["reservation_id"] == reservation_id
    assert retry.json()["status"] == "PENDING_PAYMENT"

    stock = scenario_client.get_event(event["id"])

    assert stock.json()["available_quantity"] == 16


@pytest.mark.ab_only
def test_payment_completion_rolls_back_when_ticket_insert_fails(
    scenario_client,
    seeded_events,
    database,
    invariant_report,
    test_stack,
):
    event = seeded_events[0]

    key = find_payment_key(
        "payment-rollback",
        PaymentOutcome.APPROVED,
    )

    response = scenario_client.reserve(
        event["id"],
        4,
        key,
    )

    assert response.status_code == 201

    reservation_id = response.json()["reservation_id"]

    with fail_insert(database, "tickets"):
        with test_stack.client() as failing_client:
            payment = failing_client.create_payment(
                reservation_id
            )

            assert payment.status_code == 500, payment.text

    reservation = scenario_client.get_reservation(
        reservation_id
    )

    assert reservation.status_code == 200

    assert (
        reservation.json()["status"]
        == "PENDING_PAYMENT"
    )

    payment = scenario_client.get_reservation_payment(
        reservation_id
    )

    assert payment.status_code == 404

    tickets = scenario_client.get_reservation_tickets(
        reservation_id
    )

    assert tickets.status_code == 200
    assert tickets.json() == []

    stock = scenario_client.get_event(event["id"])

    assert stock.status_code == 200
    assert stock.json()["available_quantity"] == 16

    report = invariant_report()

    assert report["counts"]["reservations"] == 1
    assert report["counts"]["idempotency_keys"] == 1
    assert report["counts"]["payments"] == 0
    assert report["counts"]["tickets"] == 0
    assert report["violations"] == []

    retry = scenario_client.create_payment(
        reservation_id
    )

    assert retry.status_code == 201
    assert retry.json()["status"] == "APPROVED"

    reservation = scenario_client.get_reservation(
        reservation_id
    )

    assert reservation.json()["status"] == "CONFIRMED"

    tickets = scenario_client.get_reservation_tickets(
        reservation_id
    )

    assert len(tickets.json()) == 4


@pytest.mark.ab_only
def test_advisory_lock_rejects_duplicate_in_progress(
    scenario_client,
    seeded_events,
    database,
    invariant_report,
):
    event = seeded_events[0]

    key = "advisory-lock-test-01"

    with database() as connection:
        acquired = connection.execute(
            """
            SELECT pg_try_advisory_xact_lock(
                hashtextextended(%s, 0)
            )
            """,
            (key,),
        ).fetchone()

        assert acquired == (True,)

        response = scenario_client.reserve(
            event["id"],
            4,
            key,
        )

        assert response.status_code == 409

        assert (
            response.json()["error"]["code"]
            == "REQUEST_IN_PROGRESS"
        )

        assert (
            invariant_report()["counts"]["reservations"]
            == 0
        )

    retry = scenario_client.reserve(
        event["id"],
        4,
        key,
    )

    assert retry.status_code == 201


@pytest.mark.ab_only
def test_verifier_detects_invalid_idempotency_hash(
    scenario_client,
    seeded_events,
    database,
    invariant_report,
):
    event = seeded_events[0]

    key = "invalid-idempotency-hash-01"

    response = scenario_client.reserve(
        event["id"],
        2,
        key,
    )

    assert response.status_code == 201

    with database() as connection:
        original_hash = connection.execute(
            """
            SELECT request_hash
            FROM idempotency_keys
            WHERE key = %s
            """,
            (key,),
        ).fetchone()[0]

        connection.execute(
            """
            UPDATE idempotency_keys
            SET request_hash = %s
            WHERE key = %s
            """,
            ("0" * 64, key),
        )

    try:
        report = invariant_report()

        assert report["overbooking"] == 0

        codes = {
            violation["code"]
            for violation in report["violations"]
        }

        assert codes == {
            "IDEMPOTENCY_HASH_MISMATCH"
        }

    finally:
        with database() as connection:
            connection.execute(
                """
                UPDATE idempotency_keys
                SET request_hash = %s
                WHERE key = %s
                """,
                (original_hash, key),
            )

    assert invariant_report()["violations"] == []