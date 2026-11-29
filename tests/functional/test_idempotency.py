import pytest

from shared.idempotency.reservation_id import (
    generate_reservation_id,
)
from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key
from tests.client.purchase_flow import complete_purchase


@pytest.mark.all
@pytest.mark.parametrize(
    "outcome",
    [
        PaymentOutcome.APPROVED,
        PaymentOutcome.REJECTED,
    ],
)
def test_purchase_replay(
    scenario_client,
    seeded_events,
    invariant_report,
    outcome,
):
    event = seeded_events[0]

    key = find_payment_key(
        "purchase-replay",
        outcome,
    )

    result = complete_purchase(
        scenario_client,
        event["id"],
        4,
        key,
    )

    assert result.reservation is not None

    original = result.reservation

    assert original["reservation_id"] == str(
        generate_reservation_id(key)
    )

    before = invariant_report()["counts"]

    replay = scenario_client.purchase(
        event["id"],
        4,
        key,
    )

    assert replay.status_code == 200

    assert (
        replay.headers["Idempotent-Replayed"]
        == "true"
    )

    assert replay.json() == original

    after = invariant_report()["counts"]

    assert before == after
    assert after["reservations"] == 1
    assert after["idempotency_keys"] == 1
    assert after["payments"] == 1

    expected_tickets = (
        4 if outcome == PaymentOutcome.APPROVED
        else 0
    )

    assert after["tickets"] == expected_tickets


@pytest.mark.all
def test_idempotency_key_reused_with_different_payload(
    scenario_client,
    seeded_events,
    invariant_report,
):
    event = seeded_events[0]

    key = find_payment_key(
        "different-payload",
        PaymentOutcome.APPROVED,
    )

    original = complete_purchase(
        scenario_client,
        event["id"],
        2,
        key,
    )

    assert original.reservation["status"] == "CONFIRMED"

    before = invariant_report()["counts"]

    response = scenario_client.purchase(
        event["id"],
        3,
        key,
    )

    assert response.status_code == 409

    assert (
        response.json()["error"]["code"]
        == "IDEMPOTENCY_KEY_REUSED"
    )

    assert invariant_report()["counts"] == before


@pytest.mark.all
def test_out_of_stock_does_not_consume_key(
    scenario_client,
    seeded_events,
):
    event = seeded_events[0]

    key = find_payment_key(
        "stock-retry",
        PaymentOutcome.APPROVED,
    )

    rejected = scenario_client.purchase(
        event["id"],
        21,
        key,
    )

    assert rejected.status_code == 409

    assert (
        rejected.json()["error"]["code"]
        == "OUT_OF_STOCK"
    )

    result = complete_purchase(
        scenario_client,
        event["id"],
        2,
        key,
    )

    assert result.reservation["status"] == "CONFIRMED"

    assert result.reservation["reservation_id"] == str(
        generate_reservation_id(key)
    )


@pytest.mark.ab_only
@pytest.mark.parametrize(
    "outcome",
    [
        PaymentOutcome.APPROVED,
        PaymentOutcome.REJECTED,
    ],
)
def test_payment_replay(
    scenario_client,
    seeded_events,
    invariant_report,
    outcome,
):
    event = seeded_events[0]

    key = find_payment_key(
        "payment-replay",
        outcome,
    )

    reservation = scenario_client.reserve(
        event["id"],
        3,
        key,
    )

    assert reservation.status_code == 201

    reservation_id = reservation.json()["reservation_id"]

    payment = scenario_client.create_payment(
        reservation_id
    )

    assert payment.status_code == 201
    assert payment.json()["status"] == outcome.value

    before = invariant_report()["counts"]

    replay = scenario_client.create_payment(
        reservation_id
    )

    assert replay.status_code == 200
    assert replay.json() == payment.json()

    assert invariant_report()["counts"] == before
    assert before["payments"] == 1