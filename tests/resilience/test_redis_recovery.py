import json
import time

from uuid import uuid4

import pytest


pytestmark = pytest.mark.redis

CONVERGENCE_TIMEOUT = 45


def new_key():
    return f"b11-{uuid4().hex}"


def reserve(client, event_id, quantity):
    response = client.reserve(
        event_id,
        quantity,
        new_key(),
    )

    assert response.status_code == 201, response.text

    data = response.json()

    assert data["status"] == "PENDING_PAYMENT"

    return data["reservation_id"]


def available(client, event_id):
    response = client.get_event(event_id)

    assert response.status_code == 200, response.text

    return response.json()["available_quantity"]


def cancel(client, reservation_id):
    response = client.cancel_reservation(
        reservation_id
    )

    assert response.status_code == 200, response.text
    assert response.json()["status"] == "CANCELLED"


def wait_convergence(invariant_report):
    start = time.monotonic()

    while True:
        report = invariant_report()

        assert report["overbooking"] == 0

        diagnostics = report["redis_diagnostics"]

        assert not diagnostics["operational_errors"], (
            json.dumps(report, indent=2)
        )

        if (
            diagnostics["status"] == "consistent"
            and diagnostics["drift_complete"]
            and report["drift"] == 0
            and not report["violations"]
        ):
            elapsed = time.monotonic() - start

            return report, elapsed

        if time.monotonic() - start >= CONVERGENCE_TIMEOUT:
            pytest.fail(
                "Convergence deadline exceeded:\n"
                + json.dumps(report, indent=2)
            )

        time.sleep(0.5)


@pytest.mark.ab_only
@pytest.mark.resilience
def test_redis_crash_and_recovery(
    test_stack,
    scenario_client,
    seeded_events,
    invariant_report,
    record_property,
):
    client = scenario_client
    event_id = seeded_events[0]["id"]

    reservation_id = reserve(
        client, event_id, 4
    )

    assert available(client, event_id) == 16

    previous_run = invariant_report()[
        "redis_diagnostics"
    ]["run_id"]

    retry_key = new_key()

    test_stack.verify_redis_identity()

    try:
        # Abrupt termination, without graceful AOF shutdown.
        test_stack.run(
            "kill", "-s", "SIGKILL", "redis"
        )

        assert client.health().status_code == 503

        response = client.reserve(
            event_id,
            1,
            retry_key,
        )

        assert response.status_code == 503
        assert response.json()["error"]["reason"] == (
            "REDIS_UNAVAILABLE"
        )

        # No fallback or SQL stock mutation.
        assert available(client, event_id) == 16

        # Existing SQL reservation can still be cancelled.
        cancel(client, reservation_id)

        assert available(client, event_id) == 20

        response = client.cancel_reservation(
            reservation_id
        )

        assert response.status_code == 409
        assert available(client, event_id) == 20

    finally:
        test_stack.run(
            "up", "-d", "--wait", "redis"
        )

    report, elapsed = wait_convergence(
        invariant_report
    )

    record_property(
        "convergence_seconds", round(elapsed, 3)
    )

    assert report["redis_diagnostics"]["run_id"] != (
        previous_run
    )

    assert report["counts"]["reservations"] == 1

    assert report["counts"]["tickets"] == 0
    assert available(client, event_id) == 20

    # Failed request did not consume its idempotency key.
    response = client.reserve(
        event_id,
        1,
        retry_key,
    )

    assert response.status_code == 201, response.text

    cancel(
        client,
        response.json()["reservation_id"],
    )


@pytest.mark.ab_only
@pytest.mark.resilience
def test_bidirectional_drift_recovery(
    test_stack,
    scenario_client,
    seeded_events,
    invariant_report,
    record_property,
):
    client = scenario_client

    first = seeded_events[0]["id"]
    second = seeded_events[1]["id"]

    reservation_id = reserve(
        client, first, 4
    )

    assert available(client, first) == 16
    assert available(client, second) == 20

    test_stack.verify_redis_identity()

    test_stack.run("stop", "app")

    try:
        # PostgreSQL: 16 and 20.
        # Redis:      19 and 18.
        assert test_stack.redis_command(
            "SET",
            f"event:{first}:available",
            "19",
        ) == "OK"

        assert test_stack.redis_command(
            "SET",
            f"event:{second}:available",
            "18",
        ) == "OK"

        report = invariant_report()

        assert report["overbooking"] == 0
        assert report["drift"] == 5

        diagnostics = report["redis_diagnostics"]

        assert diagnostics["drift_complete"]
        assert diagnostics["drift_positive"] == 3
        assert diagnostics["drift_negative"] == 2

        # Verify that diagnostics do not repair stock.
        assert test_stack.redis_command(
            "GET",
            f"event:{first}:available",
        ) == "19"

        assert test_stack.redis_command(
            "GET",
            f"event:{second}:available",
        ) == "18"

    finally:
        test_stack.run(
            "up", "-d", "--no-deps", "--wait", "app"
        )

    # Public stock must still come from PostgreSQL.
    assert available(client, first) == 16
    assert available(client, second) == 20

    report, elapsed = wait_convergence(
        invariant_report
    )

    record_property(
        "convergence_seconds", round(elapsed, 3)
    )

    assert test_stack.redis_command(
        "GET",
        f"event:{first}:available",
    ) == "16"

    assert test_stack.redis_command(
        "GET",
        f"event:{second}:available",
    ) == "20"

    cancel(client, reservation_id)


@pytest.mark.ab_only
@pytest.mark.resilience
def test_complete_redis_data_loss(
    test_stack,
    scenario_client,
    seeded_events,
    invariant_report,
    record_property,
):
    client = scenario_client
    event_id = seeded_events[0]["id"]

    reservation_id = reserve(
        client, event_id, 4
    )

    assert available(client, event_id) == 16

    test_stack.verify_redis_identity()

    test_stack.run("stop", "app")

    try:
        # Controlled total loss of the isolated Redis state.
        assert test_stack.redis_command(
            "FLUSHDB", "SYNC"
        ) == "OK"

        assert test_stack.redis_command(
            "DBSIZE"
        ) == "0"

        report = invariant_report()

        assert report["overbooking"] == 0
        assert report["drift"] is None

        diagnostics = report["redis_diagnostics"]

        assert not diagnostics["drift_complete"]
        assert diagnostics["status"] != "consistent"

    finally:
        test_stack.run(
            "up", "-d", "--no-deps", "--wait", "app"
        )

    report, elapsed = wait_convergence(
        invariant_report
    )

    record_property(
        "convergence_seconds", round(elapsed, 3)
    )

    assert report["counts"]["events"] == 3
    assert report["counts"]["reservations"] == 1

    assert available(client, event_id) == 16

    assert test_stack.redis_command(
        "GET",
        f"event:{event_id}:available",
    ) == "16"

    for event in seeded_events[1:]:
        assert test_stack.redis_command(
            "GET",
            f"event:{event['id']}:available",
        ) == "20"

    cancel(client, reservation_id)

    wait_convergence(invariant_report)

    # Verify that reservations work after reconstruction.
    next_reservation = reserve(
        client, event_id, 20
    )

    assert available(client, event_id) == 0

    cancel(client, next_reservation)


@pytest.mark.ab_only
@pytest.mark.resilience
def test_reconciliation_under_continuous_load(
    test_stack,
    seeded_events,
    invariant_report,
    record_property,
):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from shared.postgres.stock_coordination import (
        STOCK_LOCK_NAMESPACE,
    )

    hot = seeded_events[0]["id"]
    blocked = seeded_events[1]["id"]
    independent = seeded_events[2]["id"]

    stop = Event()
    traffic_started = Event()

    test_stack.verify_redis_identity()

    def traffic():
        completed = 0
        rejected = 0

        with test_stack.client() as client:
            while not stop.is_set():
                response = client.reserve(
                    hot,
                    1,
                    new_key(),
                )

                if response.status_code == 503:
                    reason = response.json()["error"]["reason"]

                    assert reason in {
                        "STOCK_RECONCILING",
                        "LOCK_TIMEOUT",
                    }, response.text

                    rejected += 1
                    time.sleep(0.05)
                    continue

                assert response.status_code == 201, (
                    response.text
                )

                reservation_id = (
                    response.json()["reservation_id"]
                )

                cancel(client, reservation_id)

                completed += 1
                traffic_started.set()

        return completed, rejected

    def redis_stock(event_id):
        return test_stack.redis_command(
            "GET",
            f"event:{event_id}:available",
        )

    def wait_stock(event_id, expected, futures):
        start = time.monotonic()

        while True:
            for future in futures:
                if future.done():
                    future.result()

                    pytest.fail(
                        "Traffic stopped unexpectedly."
                    )

            if redis_stock(event_id) == str(expected):
                return time.monotonic() - start

            if (
                time.monotonic() - start
                >= CONVERGENCE_TIMEOUT
            ):
                pytest.fail(
                    f"Event {event_id} did not converge "
                    "while traffic was active."
                )

            time.sleep(0.5)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(traffic)
            for _ in range(2)
        ]

        try:
            assert traffic_started.wait(timeout=15)

            with test_stack.connect() as connection:
                connection.execute(
                    "SET LOCAL lock_timeout = '5s'"
                )

                connection.execute(
                    """
                    SELECT pg_advisory_xact_lock_shared(
                        CAST(%s AS integer),
                        hashtext(%s)
                    )
                    """,
                    (
                        STOCK_LOCK_NAMESPACE,
                        blocked,
                    ),
                )

                # Inject divergence while traffic is active.
                assert test_stack.redis_command(
                    "DECRBY",
                    f"event:{blocked}:available",
                    "2",
                ) == "18"

                assert test_stack.redis_command(
                    "DECRBY",
                    f"event:{independent}:available",
                    "3",
                ) == "17"

                independent_elapsed = wait_stock(
                    independent,
                    20,
                    futures,
                )

                # The reconciler must respect the lock.
                assert redis_stock(blocked) == "18"

                # Release the transaction-scoped lock.
                connection.rollback()

            blocked_elapsed = wait_stock(
                blocked,
                20,
                futures,
            )

        finally:
            stop.set()

        results = [
            future.result(timeout=30)
            for future in futures
        ]

    completed = sum(
        result[0] for result in results
    )

    rejected = sum(
        result[1] for result in results
    )

    assert completed > 0

    report, final_elapsed = wait_convergence(
        invariant_report
    )

    assert report["status_counts"]["PENDING_PAYMENT"] == 0
    assert report["status_counts"]["CANCELLED"] == completed

    assert report["counts"]["reservations"] == completed
    assert report["counts"]["tickets"] == 0
    assert report["counts"]["payments"] == 0

    for event in seeded_events:
        assert redis_stock(event["id"]) == "20"

    with test_stack.client() as client:
        for event in seeded_events:
            assert available(
                client, event["id"]
            ) == 20

    metrics = {
        "completed_operations": completed,
        "transient_rejections": rejected,
        "independent_recovery_seconds": round(
            independent_elapsed, 3
        ),
        "recovery_after_unlock_seconds": round(
            blocked_elapsed, 3
        ),
        "final_convergence_seconds": round(
            final_elapsed, 3
        ),
    }

    for key, value in metrics.items():
        record_property(key, value)

    print(
        "\nReconciliation under load:",
        json.dumps(metrics, indent=2),
    )
