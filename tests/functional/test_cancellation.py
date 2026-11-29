import pytest

from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key
from tests.client.purchase_flow import complete_purchase


@pytest.mark.ab_only
def test_cancel_pending_reservation(
    scenario_client,
    seeded_events,
    invariant_report,
):
    event = seeded_events[0]

    response = scenario_client.reserve(
        event["id"],
        4,
        "cancel-reservation-01",
    )

    assert response.status_code == 201

    reservation = response.json()

    assert reservation["status"] == "PENDING_PAYMENT"

    reservation_id = reservation["reservation_id"]

    before = scenario_client.get_event(event["id"])

    assert before.status_code == 200
    assert before.json()["available_quantity"] == 16

    cancelled = scenario_client.cancel_reservation(
        reservation_id
    )

    assert cancelled.status_code == 200

    assert cancelled.json()["status"] == "CANCELLED"

    assert (
        cancelled.json()["cancel_reason"]
        == "USER_REQUEST"
    )

    after = scenario_client.get_event(event["id"])

    assert after.status_code == 200
    assert after.json()["available_quantity"] == 20

    payment = scenario_client.get_reservation_payment(
        reservation_id
    )

    assert payment.status_code == 404

    assert (
        payment.json()["error"]["code"]
        == "PAYMENT_NOT_FOUND"
    )

    tickets = scenario_client.get_reservation_tickets(
        reservation_id
    )

    assert tickets.status_code == 200
    assert tickets.json() == []

    repeated = scenario_client.cancel_reservation(
        reservation_id
    )

    assert repeated.status_code == 409

    assert (
        repeated.json()["error"]["code"]
        == "INVALID_STATE_TRANSITION"
    )

    persisted = scenario_client.get_event(event["id"])

    assert persisted.json()["available_quantity"] == 20

    report = invariant_report()

    assert report["counts"]["reservations"] == 1
    assert report["counts"]["idempotency_keys"] == 1
    assert report["counts"]["payments"] == 0
    assert report["counts"]["tickets"] == 0


@pytest.mark.all
def test_confirmed_reservation_cannot_be_cancelled(
    scenario_client,
    seeded_events,
    invariant_report,
):
    event = seeded_events[0]

    key = find_payment_key(
        "confirmed-cancellation",
        PaymentOutcome.APPROVED,
    )

    result = complete_purchase(
        scenario_client,
        event["id"],
        3,
        key,
    )

    assert result.reservation["status"] == "CONFIRMED"

    reservation_id = result.reservation["reservation_id"]

    before = invariant_report()["counts"]

    response = scenario_client.cancel_reservation(
        reservation_id
    )

    assert response.status_code == 409

    assert (
        response.json()["error"]["code"]
        == "INVALID_STATE_TRANSITION"
    )

    persisted = scenario_client.get_reservation(
        reservation_id
    )

    assert persisted.status_code == 200
    assert persisted.json()["status"] == "CONFIRMED"

    assert invariant_report()["counts"] == before

    stock = scenario_client.get_event(event["id"])

    assert stock.json()["available_quantity"] == 17