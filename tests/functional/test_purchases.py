import re
from decimal import Decimal

import pytest

from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key
from tests.client.purchase_flow import complete_purchase


pytestmark = pytest.mark.all


@pytest.mark.parametrize(
    "quantity",
    [1, 4, 20],
)
def test_approved_purchase(
    scenario_client,
    seeded_events,
    quantity,
):
    event = seeded_events[0]

    key = find_payment_key(
        "approved",
        PaymentOutcome.APPROVED,
    )

    result = complete_purchase(
        scenario_client,
        event["id"],
        quantity,
        key,
    )

    expected_status = (
        202 if scenario_client.scenario == "C" else 201
    )

    assert result.response.status_code == expected_status

    reservation = result.reservation

    assert reservation["status"] == "CONFIRMED"
    assert reservation["cancel_reason"] is None
    assert reservation["quantity"] == quantity

    expected_amount = (
        Decimal(event["price"]) * quantity
    )

    assert (
        Decimal(reservation["total_amount"])
        == expected_amount
    )

    reservation_id = reservation["reservation_id"]

    payment_response = (
        scenario_client.get_reservation_payment(
            reservation_id
        )
    )

    assert payment_response.status_code == 200

    payment = payment_response.json()

    assert payment["status"] == "APPROVED"
    assert payment["reservation_id"] == reservation_id
    assert Decimal(payment["amount"]) == expected_amount
    assert payment["processed_at"] is not None

    tickets = result.tickets

    assert len(tickets) == quantity

    assert [
        ticket["sequence_number"]
        for ticket in tickets
    ] == list(range(1, quantity + 1))

    assert len({
        ticket["id"] for ticket in tickets
    }) == quantity

    assert len({
        ticket["validation_code"]
        for ticket in tickets
    }) == quantity

    for ticket in tickets:
        assert ticket["status"] == "ISSUED"
        assert ticket["event_id"] == event["id"]
        assert ticket["reservation_id"] == reservation_id

        assert re.fullmatch(
            r"[A-Z2-7]{16}",
            ticket["validation_code"],
        )

    persisted = scenario_client.get_event(event["id"])

    assert persisted.status_code == 200

    assert (
        persisted.json()["available_quantity"]
        == event["capacity"] - quantity
    )


@pytest.mark.parametrize(
    "mode,outcome,reason",
    [
        (
            "normal",
            PaymentOutcome.REJECTED,
            "PAYMENT_REJECTED",
        ),
        (
            "slow",
            PaymentOutcome.APPROVED,
            "PAYMENT_ERROR",
        ),
        (
            "unavailable",
            PaymentOutcome.APPROVED,
            "PAYMENT_ERROR",
        ),
    ],
)
def test_rejected_purchase_restores_stock(
    scenario_client,
    seeded_events,
    mode,
    outcome,
    reason,
):
    event = seeded_events[0]

    key = find_payment_key(
        f"rejected-{mode}",
        outcome,
    )

    try:
        fault = scenario_client.set_payment_fault(mode)

        assert fault.status_code == 200

        result = complete_purchase(
            scenario_client,
            event["id"],
            4,
            key,
        )

        expected_status = (
            202 if scenario_client.scenario == "C"
            else 201
        )

        assert result.response.status_code == expected_status

        reservation = result.reservation

        assert reservation["status"] == "CANCELLED"
        assert reservation["cancel_reason"] == reason

        reservation_id = reservation["reservation_id"]

        payment = scenario_client.get_reservation_payment(
            reservation_id
        )

        assert payment.status_code == 200
        assert payment.json()["status"] == "REJECTED"

        tickets = scenario_client.get_reservation_tickets(
            reservation_id
        )

        assert tickets.status_code == 200
        assert tickets.json() == []

        persisted = scenario_client.get_event(
            event["id"]
        )

        assert persisted.status_code == 200

        assert (
            persisted.json()["available_quantity"]
            == event["capacity"]
        )

    finally:
        response = scenario_client.set_payment_fault(
            "normal"
        )

        assert response.status_code == 200


def test_purchase_exceeding_stock(
    scenario_client,
    seeded_events,
    invariant_report,
):
    event = seeded_events[0]

    response = scenario_client.purchase(
        event["id"],
        event["capacity"] + 1,
        "insufficient-stock-01",
    )

    assert response.status_code == 409

    assert (
        response.json()["error"]["code"]
        == "OUT_OF_STOCK"
    )

    persisted = scenario_client.get_event(
        event["id"]
    )

    assert persisted.status_code == 200

    assert (
        persisted.json()["available_quantity"]
        == event["capacity"]
    )

    counts = invariant_report()["counts"]

    assert counts["reservations"] == 0
    assert counts["idempotency_keys"] == 0
    assert counts["payments"] == 0
    assert counts["tickets"] == 0


@pytest.mark.parametrize(
    "quantity",
    [0, -1, 101, True, 1.5, "2", None],
)
def test_invalid_purchase_quantity(
    scenario_client,
    seeded_events,
    invariant_report,
    quantity,
):
    event = seeded_events[0]

    response = scenario_client.purchase(
        event["id"],
        quantity,
        "invalid-quantity-01",
    )

    assert response.status_code == 422

    assert (
        response.json()["error"]["code"]
        == "VALIDATION_ERROR"
    )

    persisted = scenario_client.get_event(
        event["id"]
    )

    assert persisted.status_code == 200

    assert (
        persisted.json()["available_quantity"]
        == event["capacity"]
    )

    counts = invariant_report()["counts"]

    assert counts["reservations"] == 0
    assert counts["idempotency_keys"] == 0
    assert counts["payments"] == 0
    assert counts["tickets"] == 0