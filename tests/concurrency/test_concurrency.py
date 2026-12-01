import asyncio
from collections import Counter

import httpx
import pytest

from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key


async def parallel_requests(
    scenario_client,
    requests,
):
    gate = asyncio.Event()
    semaphore = asyncio.Semaphore(50)

    limits = httpx.Limits(
        max_connections=50,
        max_keepalive_connections=20,
    )

    async with httpx.AsyncClient(
        timeout=10.0,
        limits=limits,
        trust_env=False,
    ) as client:

        async def execute(method, path, kwargs):
            await gate.wait()

            async with semaphore:
                return await client.request(
                    method,
                    path,
                    **kwargs,
                )

        tasks = [
            asyncio.create_task(
                execute(method, path, kwargs)
            )
            for method, path, kwargs in requests
        ]

        gate.set()

        try:
            return await asyncio.wait_for(
                asyncio.gather(*tasks),
                timeout=120,
            )

        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )


def assert_stock(scenario_client, event_id, expected):
    response = scenario_client.get_event(event_id)

    assert response.status_code == 200

    assert (
        response.json()["available_quantity"]
        == expected
    )


@pytest.mark.all
@pytest.mark.parametrize(
    "quantity,requests_count,expected_accepted,remaining",
    [
        (1, 30, 20, 0),
        (3, 15, 6, 2),
    ],
)
async def test_concurrent_purchases(
    scenario_client,
    seeded_events,
    invariant_report,
    quantity,
    requests_count,
    expected_accepted,
    remaining,
):
    event = seeded_events[0]

    requests = []

    for index in range(requests_count):
        key = find_payment_key(
            f"concurrent-stock-{index}",
            PaymentOutcome.APPROVED,
        )

        requests.append((
            "POST",
            scenario_client.url("purchases"),
            {
                "json": {
                    "event_id": event["id"],
                    "quantity": quantity,
                },
                "headers": {
                    "Idempotency-Key": key,
                },
            },
        ))

    responses = await parallel_requests(
        scenario_client,
        requests,
    )

    accepted = []
    rejected = []

    for response in responses:
        if response.status_code in (201, 202):
            assert response.status_code == (202 if scenario_client.scenario == "C" else 201)
            assert response.json()["status"] == ("PENDING_PAYMENT" if scenario_client.scenario == "C" else "CONFIRMED")
            accepted.append(response.json())

        elif response.status_code == 409:
            assert (
                response.json()["error"]["code"]
                == "OUT_OF_STOCK"
            )

            rejected.append(response.json())

        else:
            pytest.fail(
                f"Unexpected response: "
                f"{response.status_code} {response.text}"
            )

    assert len(accepted) == expected_accepted

    assert len(rejected) == (
        requests_count - expected_accepted
    )

    report = await asyncio.to_thread(invariant_report)
    assert report["counts"]["reservations"] == expected_accepted
    assert report["counts"]["payments"] == expected_accepted
    assert report["counts"]["idempotency_keys"] == expected_accepted
    assert report["counts"]["tickets"] == expected_accepted * quantity
    assert report["overbooking"] == 0
    assert report["violations"] == []
    for item in accepted:
        terminal = scenario_client.get_reservation(item["reservation_id"])
        assert terminal.status_code == 200
        assert terminal.json()["status"] == "CONFIRMED"
        tickets = scenario_client.get_reservation_tickets(item["reservation_id"])
        assert tickets.status_code == 200 and len(tickets.json()) == quantity

    assert_stock(
        scenario_client,
        event["id"],
        remaining,
    )


@pytest.mark.all
async def test_concurrent_idempotent_purchases(
    scenario_client,
    seeded_events,
    invariant_report,
):
    event = seeded_events[0]

    key = find_payment_key(
        "concurrent-duplicate",
        PaymentOutcome.APPROVED,
    )

    requests = [
        (
            "POST",
            scenario_client.url("purchases"),
            {
                "json": {
                    "event_id": event["id"],
                    "quantity": 4,
                },
                "headers": {
                    "Idempotency-Key": key,
                },
            },
        )
        for _ in range(50)
    ]

    responses = await parallel_requests(
        scenario_client,
        requests,
    )

    statuses = Counter(
        response.status_code
        for response in responses
    )

    created = 202 if scenario_client.scenario == "C" else 201
    assert statuses[created] == 1
    assert set(statuses) <= {200, created, 409}

    reservation_ids = set()

    for response in responses:
        if response.status_code == 409:
            assert (
                response.json()["error"]["code"]
                == "REQUEST_IN_PROGRESS"
            )

            continue

        reservation_ids.add(
            response.json()["reservation_id"]
        )

        if response.status_code == 200:
            assert (
                response.headers["Idempotent-Replayed"]
                == "true"
            )

    assert len(reservation_ids) == 1

    reservation_id = reservation_ids.pop()
    if scenario_client.scenario == "C":
        await asyncio.to_thread(invariant_report)

    reservation = scenario_client.get_reservation(
        reservation_id
    )

    assert reservation.status_code == 200
    assert reservation.json()["status"] == "CONFIRMED"

    assert_stock(
        scenario_client,
        event["id"],
        16,
    )

    report = await asyncio.to_thread(invariant_report)

    assert report["counts"]["reservations"] == 1
    assert report["counts"]["idempotency_keys"] == 1
    assert report["counts"]["payments"] == 1
    assert report["counts"]["tickets"] == 4


@pytest.mark.ab_only
async def test_concurrent_payments(
    scenario_client,
    seeded_events,
    invariant_report,
):
    event = seeded_events[0]

    key = find_payment_key(
        "concurrent-payments",
        PaymentOutcome.APPROVED,
    )

    response = scenario_client.reserve(
        event["id"],
        4,
        key,
    )

    assert response.status_code == 201

    reservation_id = response.json()["reservation_id"]

    requests = [
        (
            "POST",
            scenario_client.url("payments"),
            {
                "json": {
                    "reservation_id": reservation_id,
                },
            },
        )
        for _ in range(10)
    ]

    responses = await parallel_requests(
        scenario_client,
        requests,
    )

    statuses = Counter(
        response.status_code
        for response in responses
    )

    assert statuses == {201: 1, 200: 9}

    original = next(
        response.json()
        for response in responses
        if response.status_code == 201
    )

    assert original["status"] == "APPROVED"

    for response in responses:
        assert response.json() == original

    report = await asyncio.to_thread(invariant_report)

    assert report["counts"]["reservations"] == 1
    assert report["counts"]["payments"] == 1
    assert report["counts"]["tickets"] == 4

    assert_stock(
        scenario_client,
        event["id"],
        16,
    )


@pytest.mark.ab_only
async def test_concurrent_cancellations(
    scenario_client,
    seeded_events,
    invariant_report,
):
    event = seeded_events[0]

    response = scenario_client.reserve(
        event["id"],
        4,
        "concurrent-cancellation-01",
    )

    assert response.status_code == 201

    reservation_id = response.json()["reservation_id"]

    path = scenario_client.url("cancel_reservation", reservation_id=reservation_id)

    responses = await parallel_requests(
        scenario_client,
        [
            ("POST", path, {})
            for _ in range(30)
        ],
    )

    statuses = Counter(
        response.status_code
        for response in responses
    )

    assert statuses == {200: 1, 409: 29}

    for response in responses:
        if response.status_code == 409:
            assert (
                response.json()["error"]["code"]
                == "INVALID_STATE_TRANSITION"
            )

    assert_stock(
        scenario_client,
        event["id"],
        20,
    )

    report = await asyncio.to_thread(invariant_report)

    assert report["counts"]["payments"] == 0
    assert report["counts"]["tickets"] == 0

    assert (
        report["cancel_reason_counts"]["USER_REQUEST"]
        == 1
    )


@pytest.mark.ab_only
async def test_payment_racing_with_cancellation(
    scenario_client,
    seeded_events,
):
    event = seeded_events[0]

    key = find_payment_key(
        "payment-cancellation-race",
        PaymentOutcome.APPROVED,
    )

    response = scenario_client.reserve(
        event["id"],
        4,
        key,
    )

    assert response.status_code == 201

    reservation_id = response.json()["reservation_id"]

    cancel_path = scenario_client.url("cancel_reservation", reservation_id=reservation_id)

    payment, cancellation = await parallel_requests(
        scenario_client,
        [
            (
                "POST",
                scenario_client.url("payments"),
                {
                    "json": {
                        "reservation_id": reservation_id,
                    },
                },
            ),
            ("POST", cancel_path, {}),
        ],
    )

    reservation_response = (
        scenario_client.get_reservation(
            reservation_id
        )
    )

    assert reservation_response.status_code == 200

    reservation = reservation_response.json()

    tickets = scenario_client.get_reservation_tickets(
        reservation_id
    )

    assert tickets.status_code == 200

    if reservation["status"] == "CONFIRMED":
        assert payment.status_code == 201
        assert payment.json()["status"] == "APPROVED"

        assert cancellation.status_code == 409

        assert (
            cancellation.json()["error"]["code"]
            == "INVALID_STATE_TRANSITION"
        )

        assert len(tickets.json()) == 4

        assert_stock(
            scenario_client,
            event["id"],
            16,
        )

    else:
        assert reservation["status"] == "CANCELLED"

        assert (
            reservation["cancel_reason"]
            == "USER_REQUEST"
        )

        assert cancellation.status_code == 200

        if payment.status_code == 201:
            assert payment.json()["status"] == "REJECTED"

        else:
            assert payment.status_code == 409

            assert (
                payment.json()["error"]["code"]
                == "INVALID_STATE_TRANSITION"
            )

        assert tickets.json() == []

        assert_stock(
            scenario_client,
            event["id"],
            20,
        )