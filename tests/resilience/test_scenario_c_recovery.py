"""Recovery of isolated Scenario C components."""

import json
from time import monotonic, sleep

import httpx
import pytest

from shared.idempotency.reservation_id import generate_reservation_id
from shared.payment.simulator import PaymentOutcome

from tests.client.payment_outcome import find_payment_key
from tests.client.purchase_flow import wait_for_terminal
from tests.scenario_c_faults import component_outage


pytestmark = [
    pytest.mark.c_only,
    pytest.mark.resilience,
    pytest.mark.broker,
]


def test_payment_worker_short_outage(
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
        "c11-ct14-payment-worker-short",
        PaymentOutcome.APPROVED,
    )

    with component_outage(
        test_stack,
        "payment-worker",
        mode="kill",
    ) as fault:
        assert fault["outage_confirmed"] is True

        response = client.purchase(
            event_id,
            quantity,
            key,
        )

        assert response.status_code == 202, response.text

        reservation = response.json()

        assert reservation["status"] == "PENDING_PAYMENT"

        rid = reservation["reservation_id"]

        # Prove that the reservation and stock commitment
        # exist while payment processing is unavailable.

        current = client.get_reservation(rid)

        assert current.status_code == 200, current.text

        assert current.json()["status"] == "PENDING_PAYMENT"

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 404, payment.text

        assert payment.json()["error"]["code"] == (
            "PAYMENT_NOT_FOUND"
        )

        tickets = client.get_reservation_tickets(rid)

        assert tickets.status_code == 200, tickets.text
        assert tickets.json() == []

        stock = client.get_event(event_id)

        assert stock.status_code == 200, stock.text

        assert stock.json()["available_quantity"] == (
            capacity - quantity
        )

        # Observe the actual message waiting in RabbitMQ.
        # Do not use an arbitrary sleep as evidence.

        deadline = monotonic() + 15

        while True:
            snapshot = test_stack.broker.snapshot()

            queue = snapshot["queues"]["payment.queue"]

            assert queue["consumers"] == 0
            assert queue["unacked"] == 0
            assert queue["ready"] <= 1

            if queue["ready"] == 1:
                assert queue["total"] == 1
                break

            if monotonic() >= deadline:
                pytest.fail(
                    "Payment message did not reach queue"
                )

            sleep(0.2)

        record_property(
            "payment_message_observed",
            True,
        )

        # Payment must still be absent after the message
        # has reached the stopped consumer's queue.

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 404, payment.text

        current = client.get_reservation(rid)

        assert current.status_code == 200, current.text

        assert current.json()["status"] == "PENDING_PAYMENT"

    # The context manager has restored the original worker.

    assert fault["recovered"] is True

    assert not test_stack.fault_recovery_failed

    record_property(
        "controlled_outage_seconds",
        fault["controlled_outage_seconds"],
    )

    record_property(
        "restoration_seconds",
        fault["restoration_seconds"],
    )

    deadline = monotonic() + 90

    terminal = wait_for_terminal(
        client,
        reservation,
        deadline=deadline,
    )

    assert terminal["status"] == "CONFIRMED", terminal

    payment = client.get_reservation_payment(rid)

    assert payment.status_code == 200, payment.text
    assert payment.json()["status"] == "APPROVED"

    while True:
        response = client.get_reservation_tickets(rid)

        assert response.status_code == 200, response.text

        tickets = response.json()

        assert isinstance(tickets, list)
        assert len(tickets) <= quantity

        if len(tickets) == quantity:
            break

        if monotonic() >= deadline:
            pytest.fail(
                "Tickets were not issued after recovery"
            )

        sleep(0.1)

    stock = client.get_event(event_id)

    assert stock.status_code == 200, stock.text

    assert stock.json()["available_quantity"] == (
        capacity - quantity
    )

    # Replay the original purchase after recovery.
    # It must not create another reservation.

    replay = client.purchase(
        event_id,
        quantity,
        key,
    )

    assert replay.status_code == 200, replay.text

    assert replay.headers["Idempotent-Replayed"] == "true"

    assert replay.json()["reservation_id"] == rid

    assert replay.json()["status"] == "CONFIRMED"

    record_property(
        "reservation_id",
        rid,
    )

    record_property(
        "final_status",
        "CONFIRMED",
    )

    record_property(
        "issued_tickets",
        len(tickets),
    )

    record_property(
        "available_quantity",
        stock.json()["available_quantity"],
    )

    print(
        "[CT14 RESULT] "
        "Payment worker recovered; "
        "reservation confirmed; "
        f"tickets={len(tickets)}; "
        f"stock={stock.json()['available_quantity']}",
        flush=True,
    )

    # The environment fixture performs the final
    # distributed resilience audit during teardown.



def confirm_purchase(
    client,
    event_id,
    quantity,
    key,
    *,
    response=None,
):
    if response is None:
        response = client.purchase(
            event_id,
            quantity,
            key,
        )

    assert response.status_code == 202, response.text

    reservation = response.json()

    assert reservation["status"] == "PENDING_PAYMENT"

    rid = reservation["reservation_id"]

    deadline = monotonic() + 90

    terminal = wait_for_terminal(
        client,
        reservation,
        deadline=deadline,
    )

    assert terminal["status"] == "CONFIRMED", terminal

    payment = client.get_reservation_payment(rid)

    assert payment.status_code == 200, payment.text
    assert payment.json()["status"] == "APPROVED"

    while True:
        response = client.get_reservation_tickets(rid)

        assert response.status_code == 200, response.text

        tickets = response.json()

        assert isinstance(tickets, list)
        assert len(tickets) <= quantity

        if len(tickets) == quantity:
            return rid

        if monotonic() >= deadline:
            pytest.fail("Ticket issuance deadline exceeded")

        sleep(0.1)


def assert_available(client, event_id, expected):
    response = client.get_event(event_id)

    assert response.status_code == 200, response.text

    assert response.json()["available_quantity"] == expected


@pytest.mark.parametrize(
    "service,mode",
    [
        pytest.param(
            "reservation-http",
            "kill",
            id="reservation-http",
        ),
        pytest.param(
            "postgres",
            "stop",
            id="postgres",
        ),
        pytest.param(
            "redis",
            "kill",
            id="redis",
            marks=pytest.mark.redis,
        ),
    ],
)
def test_component_recovery_preserves_purchases(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
    service,
    mode,
):
    client = scenario_client

    event = seeded_events[0]
    event_id = event["id"]
    capacity = event["capacity"]

    quantity = 2

    original_key = find_payment_key(
        f"c11-ct15-{service}-original",
        PaymentOutcome.APPROVED,
    )

    interrupted_key = find_payment_key(
        f"c11-ct15-{service}-interrupted",
        PaymentOutcome.APPROVED,
    )

    assert original_key != interrupted_key

    # Establish a durable, confirmed purchase before
    # injecting the infrastructure failure.

    original_rid = confirm_purchase(
        client,
        event_id,
        quantity,
        original_key,
    )

    assert_available(
        client,
        event_id,
        capacity - quantity,
    )

    interrupted_rid = str(
        generate_reservation_id(interrupted_key)
    )

    with component_outage(
        test_stack,
        service,
        mode=mode,
    ) as fault:
        assert fault["outage_confirmed"] is True

        if service == "reservation-http":
            with pytest.raises(
                httpx.TransportError
            ) as captured:
                client.purchase(
                    event_id,
                    quantity,
                    interrupted_key,
                )

            record_property(
                "outage_error",
                type(captured.value).__name__,
            )

        else:
            response = client.purchase(
                event_id,
                quantity,
                interrupted_key,
            )

            assert response.status_code == 503, response.text

            body = response.json()

            assert body["error"]["code"] == (
                "SERVICE_UNAVAILABLE"
            )

            expected_reason = (
                "REDIS_UNAVAILABLE"
                if service == "redis"
                else "DB_UNAVAILABLE"
            )

            assert body["error"]["reason"] == (
                expected_reason
            )

            assert body["error"]["message"]
            assert body["request_id"]

            record_property(
                "outage_error",
                body["error"]["reason"],
            )

            record_property(
                "outage_request_id",
                body["request_id"],
            )

    assert fault["recovered"] is True
    assert not test_stack.fault_recovery_failed

    record_property(
        "controlled_outage_seconds",
        fault["controlled_outage_seconds"],
    )

    record_property(
        "restoration_seconds",
        fault["restoration_seconds"],
    )

    # Verify that the original purchase survived.

    response = client.get_reservation(original_rid)

    assert response.status_code == 200, response.text

    assert response.json()["status"] == "CONFIRMED"

    payment = client.get_reservation_payment(original_rid)

    assert payment.status_code == 200, payment.text
    assert payment.json()["status"] == "APPROVED"

    tickets = client.get_reservation_tickets(original_rid)

    assert tickets.status_code == 200, tickets.text
    assert len(tickets.json()) == quantity

    # The failed purchase must not have been persisted.

    missing = client.get_reservation(interrupted_rid)

    assert missing.status_code == 404, missing.text

    assert missing.json()["error"]["code"] == (
        "RESERVATION_NOT_FOUND"
    )

    assert_available(
        client,
        event_id,
        capacity - quantity,
    )

    # Replay the purchase that existed before the outage.

    replay = client.purchase(
        event_id,
        quantity,
        original_key,
    )

    assert replay.status_code == 200, replay.text

    assert replay.headers["Idempotent-Replayed"] == "true"

    assert replay.json()["reservation_id"] == original_rid

    assert replay.json()["status"] == "CONFIRMED"

    # Explicitly retry the unsuccessful purchase after
    # recovery, using its original idempotency key.

    recovery_response = None

    if service == "redis":
        assert (
            fault["redis_id_before"]
            != fault["redis_id_after"]
        )

        started = monotonic()
        deadline = started + 45
        attempts = []

        while True:
            response = client.purchase(
                event_id,
                quantity,
                interrupted_key,
            )

            observation = {
                "elapsed_seconds": monotonic() - started,
                "http_status": response.status_code,
                "body": response.json(),
            }

            attempts.append(observation)

            print(
                "[CT13 RECOVERY ATTEMPT] "
                + json.dumps(observation),
                flush=True,
            )

            if response.status_code == 202:
                recovery_response = response
                break

            assert response.status_code == 503, response.text

            error = response.json()["error"]

            assert error["code"] == (
                "SERVICE_UNAVAILABLE"
            )

            assert error["reason"] in {
                "STOCK_NOT_INITIALIZED",
                "STOCK_RECONCILING",
            }, response.text

            if monotonic() >= deadline:
                pytest.fail(
                    "Redis stock did not recover: "
                    + json.dumps(attempts)
                )

            sleep(0.5)

        record_property(
            "redis_recovery_attempts",
            json.dumps(attempts),
        )

        record_property(
            "redis_admission_after_admin_readiness_seconds",
            monotonic() - started,
        )

    new_rid = confirm_purchase(
        client,
        event_id,
        quantity,
        interrupted_key,
        response=recovery_response,
    )

    assert new_rid == interrupted_rid
    assert new_rid != original_rid

    assert_available(
        client,
        event_id,
        capacity - 2 * quantity,
    )

    record_property(
        "original_reservation_id",
        original_rid,
    )

    record_property(
        "new_reservation_id",
        new_rid,
    )

    record_property(
        "final_available_quantity",
        capacity - 2 * quantity,
    )

    case = "CT13" if service == "redis" else "CT15"

    print(
        f"[{case} RESULT] service={service}; "
        "original_purchase_preserved=true; "
        "failed_purchase_not_persisted=true; "
        "purchase_after_recovery=true; "
        f"stock={capacity - 2 * quantity}",
        flush=True,
    )
