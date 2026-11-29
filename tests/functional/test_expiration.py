from time import monotonic

import pytest

from tests.client.purchase_flow import wait_for_terminal


@pytest.mark.ab_only
@pytest.mark.short_expiration
def test_abandoned_reservation_expires(
    scenario_client,
    seeded_events,
    environment,
    invariant_report,
):
    event = seeded_events[0]

    response = scenario_client.reserve(
        event["id"],
        5,
        "expiration-reservation-01",
    )

    assert response.status_code == 201

    reservation = response.json()

    assert reservation["status"] == "PENDING_PAYMENT"

    stock = scenario_client.get_event(event["id"])

    assert stock.status_code == 200
    assert stock.json()["available_quantity"] == 15

    expired = wait_for_terminal(
        scenario_client,
        reservation,
        deadline=monotonic() + 15,
        interval_ms=100,
    )

    assert expired["status"] == "CANCELLED"
    assert expired["cancel_reason"] == "EXPIRED"

    reservation_id = expired["reservation_id"]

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
    assert stock.json()["available_quantity"] == 20

    repeated = scenario_client.cancel_reservation(
        reservation_id
    )

    assert repeated.status_code == 409

    stock = scenario_client.get_event(event["id"])

    assert stock.json()["available_quantity"] == 20

    report = invariant_report()

    assert report["expired_pending"] == 0
    assert report["overbooking"] == 0
    assert report["violations"] == []