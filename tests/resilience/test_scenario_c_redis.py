"""Controlled Redis divergence and reconciliation in Scenario C."""

import asyncio
import json
from time import monotonic
from uuid import UUID

import pytest
from psycopg.rows import dict_row

from ops.common import connect_redis
from ops.redis_diagnostics import (
    aggregate_results,
    evaluate_observation,
    inspect_event,
    read_observation,
    read_stock,
    try_acquire_exclusive,
    validate_run_id,
)

from shared.payment.simulator import PaymentOutcome
from shared.redis.keys import available_key

from tests.client.payment_outcome import find_payment_key
from tests.scenario_c_preparation import require_isolated_target

from tests.resilience.test_scenario_c_recovery import (
    assert_available,
    confirm_purchase,
)


pytestmark = [
    pytest.mark.c_only,
    pytest.mark.redis,
    pytest.mark.resilience,
]

RECOVERY_LIMIT = 30
OBSERVATION_TIMEOUT = 45
POLL_INTERVAL = 0.5


def consistent_event(result):
    return (
        result["status"] == "consistent"
        and result["drift"] == 0
        and result["metadata_healthy"] is True
        and result["live_holds"] == 0
        and result["orphan_holds"] == 0
        and result["persisted_holds"] == 0
        and not result["violations"]
    )


async def sample_events(
    connection,
    redis,
    events,
    run_id,
):
    results = []

    for event in events:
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

                result = await inspect_event(
                    redis,
                    cursor,
                    event,
                    run_id,
                    include_identity=True,
                )

        results.append(result)

    return results


async def wait_initial_consistency(
    connection,
    redis,
    events,
    run_id,
):
    deadline = monotonic() + OBSERVATION_TIMEOUT

    while True:
        results = await sample_events(
            connection,
            redis,
            events,
            run_id,
        )

        if all(
            consistent_event(row)
            for row in results
        ):
            return results

        if monotonic() >= deadline:
            pytest.fail(
                "Initial stock did not stabilize: "
                + json.dumps(results)
            )

        await asyncio.sleep(POLL_INTERVAL)


async def inject_and_observe(stack, events):
    run_id = stack.env.redis_id

    deltas = {
        events[0]["event_id"]: 5,
        events[1]["event_id"]: -5,
    }

    evidence = {
        "scenario": "C",
        "case": "CT13-bidirectional-drift",
        "run_id": run_id,
        "recovery_limit_seconds": RECOVERY_LIMIT,
        "observation_timeout_seconds": OBSERVATION_TIMEOUT,
        "poll_interval_seconds": POLL_INTERVAL,
        "scope": "two controlled events",
        "initial": None,
        "injected": None,
        "samples": [],
        "first_consistent_seconds": {},
        "recovery_seconds": None,
        "within_30_seconds": None,
    }

    output = stack.evidence / (
        "ct13-bidirectional-drift.json"
    )

    try:
        async with connect_redis("C") as redis:
            assert validate_run_id(
                await redis.info("server")
            ) == run_id

            with stack.env.database(
                "reservation"
            ) as connection:

                evidence["initial"] = (
                    await wait_initial_consistency(
                        connection,
                        redis,
                        events,
                        run_id,
                    )
                )

                deadline = (
                    monotonic() + OBSERVATION_TIMEOUT
                )

                while True:
                    locked = False

                    with connection.transaction():
                        with connection.cursor(
                            row_factory=dict_row
                        ) as cursor:

                            cursor.execute(
                                "SET LOCAL "
                                "statement_timeout = '5s'"
                            )

                            ordered = sorted(
                                events,
                                key=lambda row: row["event_id"],
                            )

                            locked = all(
                                try_acquire_exclusive(
                                    cursor,
                                    UUID(row["event_id"]),
                                )
                                for row in ordered
                            )

                            if locked:
                                for event in events:
                                    eid = UUID(
                                        event["event_id"]
                                    )

                                    stock = read_stock(
                                        cursor, eid
                                    )

                                    assert stock is not None

                                    assert (
                                        stock["capacity"]
                                        == event["capacity"]
                                    )

                                    assert (
                                        stock["available_quantity"]
                                        == event["available_quantity"]
                                    )

                                    before = (
                                        await read_observation(
                                            redis, eid
                                        )
                                    )

                                    assert not before.busy

                                    assert not before.snapshot.holds

                                    assert (
                                        before.snapshot.run_id
                                        == run_id
                                    )

                                    result = evaluate_observation(
                                        before,
                                        capacity=stock["capacity"],
                                        postgres_available=(
                                            stock["available_quantity"]
                                        ),
                                        evidence={},
                                    )

                                    assert consistent_event(
                                        result
                                    ), result

                                # Both divergent values are
                                # written in one Redis transaction.
                                async with redis.pipeline(
                                    transaction=True
                                ) as pipe:
                                    for event in events:
                                        eid = event["event_id"]

                                        pipe.set(
                                            available_key(
                                                UUID(eid)
                                            ),
                                            event[
                                                "available_quantity"
                                            ] + deltas[eid],
                                        )

                                    assert (
                                        await pipe.execute()
                                        == [True, True]
                                    )

                                injected = []

                                # Capture the actual divergent
                                # values while SQL locks remain held.
                                for event in events:
                                    eid = UUID(
                                        event["event_id"]
                                    )

                                    observation = (
                                        await read_observation(
                                            redis, eid
                                        )
                                    )

                                    assert (
                                        observation.snapshot.run_id
                                        == run_id
                                    )

                                    result = evaluate_observation(
                                        observation,
                                        capacity=event["capacity"],
                                        postgres_available=event[
                                            "available_quantity"
                                        ],
                                        evidence={},
                                    )

                                    assert (
                                        result["drift"]
                                        == deltas[str(eid)]
                                    ), result

                                    injected.append(result)

                                aggregate = aggregate_results(
                                    injected,
                                    operational_errors=[],
                                    unknown_keys=set(),
                                    run_id=run_id,
                                )

                                assert aggregate["drift_complete"]
                                assert aggregate["drift"] == 10
                                assert (
                                    aggregate["drift_positive"]
                                    == 5
                                )
                                assert (
                                    aggregate["drift_negative"]
                                    == 5
                                )

                                evidence["injected"] = aggregate

                                # Conservative clock: start
                                # immediately before releasing locks.
                                started = monotonic()

                    # The transaction has now released
                    # all acquired advisory locks.
                    if locked:
                        evidence["lock_release_elapsed_seconds"] = (
                            monotonic() - started
                        )
                        break

                    if monotonic() >= deadline:
                        pytest.fail(
                            "Could not coordinate drift injection"
                        )

                    await asyncio.sleep(POLL_INTERVAL)

                print(
                    "[CT13 DRIFT INJECTED] "
                    + json.dumps(evidence["injected"]),
                    flush=True,
                )

                deadline = started + OBSERVATION_TIMEOUT

                while True:
                    results = await sample_events(
                        connection,
                        redis,
                        events,
                        run_id,
                    )

                    elapsed = monotonic() - started

                    evidence["samples"].append({
                        "elapsed_seconds": elapsed,
                        "events": results,
                    })

                    for result in results:
                        if consistent_event(result):
                            evidence[
                                "first_consistent_seconds"
                            ].setdefault(
                                result["event_id"],
                                elapsed,
                            )

                    if all(
                        consistent_event(row)
                        for row in results
                    ):
                        evidence["recovery_seconds"] = elapsed

                        evidence["within_30_seconds"] = (
                            elapsed <= RECOVERY_LIMIT
                        )

                        break

                    if monotonic() >= deadline:
                        pytest.fail(
                            "Redis reconciliation did not "
                            "converge within observation timeout"
                        )

                    await asyncio.sleep(POLL_INTERVAL)

                assert validate_run_id(
                    await redis.info("server")
                ) == run_id

        return evidence

    finally:
        output.write_text(
            json.dumps(
                evidence,
                indent=2,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )


def test_bidirectional_drift_recovery_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    client = scenario_client

    events = []
    reservations = []

    for index, event in enumerate(seeded_events[:2]):
        eid = event["id"]

        key = find_payment_key(
            f"c11-ct13-drift-{index}",
            PaymentOutcome.APPROVED,
        )

        rid = confirm_purchase(
            client,
            eid,
            2,
            key,
        )

        assert_available(
            client,
            eid,
            18,
        )

        events.append({
            "event_id": eid,
            "capacity": event["capacity"],
            "available_quantity": 18,
        })

        reservations.append(rid)

    require_isolated_target(test_stack)

    test_stack.quiescent_identity = None

    test_stack.env.check_identity()
    test_stack.env.check_redis()

    try:
        evidence = asyncio.run(
            inject_and_observe(
                test_stack,
                events,
            )
        )
    finally:
        test_stack.env.check_identity()
        test_stack.env.check_redis()

    for rid, event in zip(
        reservations, events
    ):
        response = client.get_reservation(rid)

        assert response.status_code == 200
        assert response.json()["status"] == "CONFIRMED"

        assert_available(
            client,
            event["event_id"],
            18,
        )

    record_property(
        "initial_absolute_drift",
        evidence["injected"]["drift"],
    )

    record_property(
        "initial_positive_drift",
        evidence["injected"]["drift_positive"],
    )

    record_property(
        "initial_negative_drift",
        evidence["injected"]["drift_negative"],
    )

    record_property(
        "recovery_seconds",
        evidence["recovery_seconds"],
    )

    record_property(
        "within_30_seconds",
        evidence["within_30_seconds"],
    )

    print(
        "[CT13 DRIFT RESULT] "
        + json.dumps({
            "initial_drift": 10,
            "positive_drift": 5,
            "negative_drift": 5,
            "first_consistent_seconds": evidence[
                "first_consistent_seconds"
            ],
            "recovery_seconds": evidence[
                "recovery_seconds"
            ],
            "within_30_seconds": evidence[
                "within_30_seconds"
            ],
        }),
        flush=True,
    )

    assert evidence["within_30_seconds"], (
        "Observed recovery exceeded the 30-second limit: "
        f"{evidence['recovery_seconds']:.3f}s"
    )

    # Final distributed audit is performed
    # by the environment fixture.



async def flush_and_observe(stack, events):
    """Observe complete logical Redis loss and reconstruction."""

    run_id = stack.env.redis_id

    evidence = {
        "scenario": "C",
        "case": "CT13-complete-redis-data-loss",
        "run_id": run_id,
        "initial": None,
        "injected": None,
        "dbsize_after_flush": None,
        "samples": [],
        "first_consistent_seconds": {},
        "recovery_seconds": None,
        "recovery_from_flush_seconds": None,
        "within_30_seconds": None,
    }

    output = (
        stack.evidence / "ct13-complete-redis-data-loss.json"
    )

    try:
        async with connect_redis("C") as redis:
            assert validate_run_id(
                await redis.info("server")
            ) == run_id

            with stack.env.database(
                "reservation"
            ) as connection:

                evidence["initial"] = (
                    await wait_initial_consistency(
                        connection,
                        redis,
                        events,
                        run_id,
                    )
                )

                deadline = (
                    monotonic() + OBSERVATION_TIMEOUT
                )

                while True:
                    locked = False

                    with connection.transaction():
                        with connection.cursor(
                            row_factory=dict_row
                        ) as cursor:

                            cursor.execute(
                                "SET LOCAL "
                                "statement_timeout = '5s'"
                            )

                            cursor.execute(
                                "SELECT id::text FROM events"
                            )

                            assert {
                                row["id"]
                                for row in cursor.fetchall()
                            } == {
                                event["event_id"]
                                for event in events
                            }

                            ordered = sorted(
                                events,
                                key=lambda row: row["event_id"],
                            )

                            locked = all(
                                try_acquire_exclusive(
                                    cursor,
                                    UUID(event["event_id"]),
                                )
                                for event in ordered
                            )

                            if locked:
                                for event in events:
                                    eid = UUID(
                                        event["event_id"]
                                    )

                                    stock = read_stock(
                                        cursor, eid
                                    )

                                    assert stock is not None

                                    assert (
                                        stock["capacity"]
                                        == event["capacity"]
                                    )

                                    assert (
                                        stock["available_quantity"]
                                        == event["available_quantity"]
                                    )

                                    observation = (
                                        await read_observation(
                                            redis, eid
                                        )
                                    )

                                    assert (
                                        observation.snapshot.run_id
                                        == run_id
                                    )

                                    assert not observation.busy
                                    assert not observation.snapshot.holds

                                    result = evaluate_observation(
                                        observation,
                                        capacity=stock["capacity"],
                                        postgres_available=(
                                            stock["available_quantity"]
                                        ),
                                        evidence={},
                                    )

                                    assert consistent_event(
                                        result
                                    ), result

                                # The target and server identity
                                # were validated before mutation.
                                # FLUSHDB and DBSIZE are executed
                                # atomically in the same transaction.

                                flush_requested = monotonic()

                                async with redis.pipeline(
                                    transaction=True
                                ) as pipe:
                                    pipe.flushdb(
                                        asynchronous=False
                                    )

                                    pipe.dbsize()

                                    flushed, size = (
                                        await pipe.execute()
                                    )

                                flush_observed = monotonic()

                                assert flushed is True

                                evidence[
                                    "dbsize_after_flush"
                                ] = size

                                assert size == 0

                                evidence[
                                    "flush_command_seconds"
                                ] = (
                                    flush_observed
                                    - flush_requested
                                )

                                injected = []

                                for event in events:
                                    eid = UUID(
                                        event["event_id"]
                                    )

                                    observation = (
                                        await read_observation(
                                            redis, eid
                                        )
                                    )

                                    snapshot = (
                                        observation.snapshot
                                    )

                                    assert (
                                        snapshot.run_id == run_id
                                    )

                                    assert (
                                        snapshot.available is None
                                    )

                                    assert not snapshot.metadata_exists

                                    assert not snapshot.holds

                                    result = evaluate_observation(
                                        observation,
                                        capacity=event["capacity"],
                                        postgres_available=event[
                                            "available_quantity"
                                        ],
                                        evidence={},
                                    )

                                    assert result["drift"] is None

                                    assert (
                                        result["status"]
                                        != "consistent"
                                    )

                                    injected.append(result)

                                aggregate = aggregate_results(
                                    injected,
                                    operational_errors=[],
                                    unknown_keys=set(),
                                    run_id=run_id,
                                )

                                assert not aggregate[
                                    "drift_complete"
                                ]

                                assert aggregate["drift"] is None

                                evidence["injected"] = aggregate

                                started = monotonic()

                    if locked:
                        evidence[
                            "lock_release_elapsed_seconds"
                        ] = monotonic() - started

                        evidence[
                            "flush_to_release_seconds"
                        ] = monotonic() - flush_observed

                        break

                    if monotonic() >= deadline:
                        pytest.fail(
                            "Could not coordinate complete "
                            "Redis data loss"
                        )

                    await asyncio.sleep(POLL_INTERVAL)

                print(
                    "[CT13 DATA LOSS INJECTED] "
                    + json.dumps(evidence["injected"]),
                    flush=True,
                )

                deadline = started + OBSERVATION_TIMEOUT

                while True:
                    results = await sample_events(
                        connection,
                        redis,
                        events,
                        run_id,
                    )

                    now = monotonic()
                    elapsed = now - started

                    evidence["samples"].append({
                        "elapsed_seconds": elapsed,
                        "elapsed_from_flush_seconds": (
                            now - flush_observed
                        ),
                        "events": results,
                    })

                    for result in results:
                        if consistent_event(result):
                            evidence[
                                "first_consistent_seconds"
                            ].setdefault(
                                result["event_id"],
                                elapsed,
                            )

                    if all(
                        consistent_event(row)
                        for row in results
                    ):
                        evidence[
                            "recovery_seconds"
                        ] = elapsed

                        evidence[
                            "recovery_from_flush_seconds"
                        ] = now - flush_observed

                        evidence[
                            "within_30_seconds"
                        ] = elapsed <= RECOVERY_LIMIT

                        break

                    if monotonic() >= deadline:
                        pytest.fail(
                            "Redis inventory reconstruction "
                            "did not converge"
                        )

                    await asyncio.sleep(POLL_INTERVAL)

                assert validate_run_id(
                    await redis.info("server")
                ) == run_id

        return evidence

    finally:
        output.write_text(
            json.dumps(
                evidence,
                indent=2,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )


def test_complete_redis_data_loss_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    client = scenario_client

    assert len(seeded_events) == 3

    events = []
    reservations = []

    quantities = [4, 2, 0]

    for index, (event, quantity) in enumerate(
        zip(seeded_events, quantities)
    ):
        eid = event["id"]
        capacity = event["capacity"]

        if quantity:
            key = find_payment_key(
                f"c11-ct13-data-loss-{index}",
                PaymentOutcome.APPROVED,
            )

            rid = confirm_purchase(
                client,
                eid,
                quantity,
                key,
            )

            reservations.append(
                (rid, quantity)
            )

        expected = capacity - quantity

        assert_available(
            client,
            eid,
            expected,
        )

        events.append({
            "event_id": eid,
            "capacity": capacity,
            "available_quantity": expected,
        })

    # Administrative checks must remain outside asyncio.run.
    require_isolated_target(test_stack)

    test_stack.quiescent_identity = None

    test_stack.env.check_identity()
    test_stack.env.check_redis()

    try:
        evidence = asyncio.run(
            flush_and_observe(
                test_stack,
                events,
            )
        )
    finally:
        test_stack.env.check_identity()
        test_stack.env.check_redis()

    assert evidence["dbsize_after_flush"] == 0

    # Verify that existing purchases were preserved.
    for rid, quantity in reservations:
        reservation = client.get_reservation(rid)

        assert reservation.status_code == 200

        assert (
            reservation.json()["status"]
            == "CONFIRMED"
        )

        payment = client.get_reservation_payment(rid)

        assert payment.status_code == 200
        assert payment.json()["status"] == "APPROVED"

        tickets = client.get_reservation_tickets(rid)

        assert tickets.status_code == 200
        assert len(tickets.json()) == quantity

    for event in events:
        assert_available(
            client,
            event["event_id"],
            event["available_quantity"],
        )

    # Exercise the reconstructed inventory.
    key = find_payment_key(
        "c11-ct13-data-loss-after-recovery",
        PaymentOutcome.APPROVED,
    )

    rid = confirm_purchase(
        client,
        events[0]["event_id"],
        2,
        key,
    )

    assert rid not in {
        reservation_id
        for reservation_id, _ in reservations
    }

    assert_available(
        client,
        events[0]["event_id"],
        events[0]["available_quantity"] - 2,
    )

    metrics = {
        "dbsize_after_flush": evidence[
            "dbsize_after_flush"
        ],
        "initial_drift_complete": evidence[
            "injected"
        ]["drift_complete"],
        "first_consistent_seconds": evidence[
            "first_consistent_seconds"
        ],
        "recovery_seconds": evidence[
            "recovery_seconds"
        ],
        "recovery_from_flush_seconds": evidence[
            "recovery_from_flush_seconds"
        ],
        "within_30_seconds": evidence[
            "within_30_seconds"
        ],
    }

    for name, value in metrics.items():
        record_property(
            name,
            json.dumps(value)
            if isinstance(value, dict)
            else value,
        )

    print(
        "[CT13 DATA LOSS RESULT] "
        + json.dumps(metrics),
        flush=True,
    )

    assert evidence["within_30_seconds"], (
        "Redis inventory reconstruction exceeded "
        f"30 seconds: {evidence['recovery_seconds']:.3f}s"
    )

    # Final distributed audit runs during fixture teardown.



def rejected_purchase_traffic(
    stack,
    event_id,
    worker,
    stop,
    records,
    config,
):
    from tests.client.purchase_flow import wait_for_terminal

    sequence = 0

    with stack.client() as client:
        while not stop.is_set():
            sequence += 1

            key = find_payment_key(
                f"c11-d1-{worker}-{sequence}",
                PaymentOutcome.REJECTED,
                config,
            )

            started = monotonic()

            response = client.purchase(
                event_id,
                1,
                key,
            )

            if response.status_code == 503:
                error = response.json()["error"]

                assert error["code"] == "SERVICE_UNAVAILABLE"

                assert error["reason"] in {
                    "STOCK_RECONCILING",
                    "LOCK_TIMEOUT",
                    "STOCK_NOT_INITIALIZED",
                }, response.text

                records.append({
                    "worker": worker,
                    "started_at": started,
                    "finished_at": monotonic(),
                    "status": "transient_rejection",
                    "reason": error["reason"],
                })

                stop.wait(0.1)
                continue

            assert response.status_code == 202, response.text

            reservation = response.json()

            assert reservation["status"] == "PENDING_PAYMENT"

            terminal = wait_for_terminal(
                client,
                reservation,
                deadline=monotonic() + 90,
            )

            assert terminal["status"] == "CANCELLED", terminal

            rid = terminal["reservation_id"]

            payment = client.get_reservation_payment(rid)

            assert payment.status_code == 200, payment.text
            assert payment.json()["status"] == "REJECTED"

            tickets = client.get_reservation_tickets(rid)

            assert tickets.status_code == 200, tickets.text
            assert tickets.json() == []

            records.append({
                "worker": worker,
                "reservation_id": rid,
                "started_at": started,
                "finished_at": monotonic(),
                "status": "completed",
            })


def ensure_traffic_running(futures):
    for future in futures:
        if future.done():
            future.result()
            pytest.fail("Concurrent traffic stopped unexpectedly")


async def observe_independent_recovery(
    stack,
    events,
    futures,
    records,
    evidence,
):
    from shared.postgres.stock_coordination import (
        STOCK_LOCK_NAMESPACE,
    )

    blocked, independent = events

    blocked_id = UUID(blocked["event_id"])
    independent_id = UUID(independent["event_id"])

    run_id = stack.env.redis_id

    async with connect_redis("C") as redis:
        assert validate_run_id(
            await redis.info("server")
        ) == run_id

        with stack.env.database(
            "reservation"
        ) as observer:

            evidence["initial"] = (
                await wait_initial_consistency(
                    observer,
                    redis,
                    events,
                    run_id,
                )
            )

            with stack.env.database(
                "reservation"
            ) as blocker:

                with blocker.transaction():
                    with blocker.cursor(
                        row_factory=dict_row
                    ) as cursor:

                        cursor.execute(
                            "SET LOCAL lock_timeout = '5s'"
                        )

                        cursor.execute(
                            "SET LOCAL statement_timeout = '10s'"
                        )

                        cursor.execute(
                            """
                            SELECT pg_advisory_xact_lock_shared(
                                CAST(%s AS integer),
                                hashtext(%s)
                            )
                            """,
                            (
                                STOCK_LOCK_NAMESPACE,
                                str(blocked_id),
                            ),
                        )

                        assert await redis.get(
                            available_key(blocked_id)
                        ) == "20"

                        # Protect the independent event only
                        # during controlled drift injection.

                        deadline = (
                            monotonic() + OBSERVATION_TIMEOUT
                        )

                        while True:
                            acquired = False

                            with observer.transaction():
                                with observer.cursor(
                                    row_factory=dict_row
                                ) as injection_cursor:

                                    acquired = (
                                        try_acquire_exclusive(
                                            injection_cursor,
                                            independent_id,
                                        )
                                    )

                                    if acquired:
                                        ensure_traffic_running(
                                            futures
                                        )

                                        assert await redis.get(
                                            available_key(
                                                independent_id
                                            )
                                        ) == "20"

                                        async with redis.pipeline(
                                            transaction=True
                                        ) as pipe:
                                            pipe.decrby(
                                                available_key(
                                                    blocked_id
                                                ),
                                                2,
                                            )

                                            pipe.decrby(
                                                available_key(
                                                    independent_id
                                                ),
                                                3,
                                            )

                                            assert (
                                                await pipe.execute()
                                                == [18, 17]
                                            )

                                        injected = []

                                        for event in events:
                                            eid = UUID(
                                                event["event_id"]
                                            )

                                            observation = (
                                                await read_observation(
                                                    redis,
                                                    eid,
                                                )
                                            )

                                            assert (
                                                observation.snapshot.run_id
                                                == run_id
                                            )

                                            assert not observation.busy
                                            assert not observation.snapshot.holds

                                            result = evaluate_observation(
                                                observation,
                                                capacity=20,
                                                postgres_available=20,
                                                evidence={},
                                            )

                                            injected.append(result)

                                        aggregate = aggregate_results(
                                            injected,
                                            operational_errors=[],
                                            unknown_keys=set(),
                                            run_id=run_id,
                                        )

                                        assert aggregate["drift_complete"]
                                        assert aggregate["drift"] == 5
                                        assert aggregate["drift_negative"] == 5

                                        evidence["injected"] = aggregate

                                        started = monotonic()

                            if acquired:
                                break

                            ensure_traffic_running(futures)

                            if monotonic() >= deadline:
                                pytest.fail(
                                    "Independent event lock unavailable"
                                )

                            await asyncio.sleep(POLL_INTERVAL)

                        evidence["injected_at"] = started

                        deadline = (
                            started + OBSERVATION_TIMEOUT
                        )

                        while True:
                            ensure_traffic_running(futures)

                            blocked_value = await redis.get(
                                available_key(blocked_id)
                            )

                            # The shared lock must prevent
                            # exclusive reconciliation.

                            assert blocked_value == "18", (
                                "Blocked event changed before unlock"
                            )

                            result = (
                                await sample_events(
                                    observer,
                                    redis,
                                    [independent],
                                    run_id,
                                )
                            )[0]

                            elapsed = monotonic() - started

                            evidence["independent_samples"].append({
                                "elapsed_seconds": elapsed,
                                "blocked_redis": blocked_value,
                                "independent": result,
                            })

                            if consistent_event(result):
                                evidence[
                                    "independent_recovery_seconds"
                                ] = elapsed

                                break

                            if monotonic() >= deadline:
                                pytest.fail(
                                    "Independent event did not recover"
                                )

                            await asyncio.sleep(POLL_INTERVAL)

                        assert await redis.get(
                            available_key(blocked_id)
                        ) == "18"

                        cursor.execute(
                            """
                            SELECT available_quantity
                            FROM events
                            WHERE id = %s
                            """,
                            (blocked_id,),
                        )

                        assert (
                            cursor.fetchone()["available_quantity"]
                            == 20
                        )

                        unlocked = monotonic()

                # The blocked event is now free to reconcile.

                evidence["blocked_lock_release_seconds"] = (
                    monotonic() - unlocked
                )

                evidence["blocked_duration_seconds"] = (
                    unlocked - started
                )

                deadline = unlocked + OBSERVATION_TIMEOUT

                while True:
                    ensure_traffic_running(futures)

                    result = (
                        await sample_events(
                            observer,
                            redis,
                            [blocked],
                            run_id,
                        )
                    )[0]

                    elapsed = monotonic() - unlocked

                    evidence["blocked_samples"].append({
                        "elapsed_seconds": elapsed,
                        "event": result,
                    })

                    if consistent_event(result):
                        evidence[
                            "blocked_recovery_seconds"
                        ] = elapsed

                        evidence["recovered_at"] = monotonic()
                        break

                    if monotonic() >= deadline:
                        pytest.fail(
                            "Blocked event did not recover after unlock"
                        )

                    await asyncio.sleep(POLL_INTERVAL)

                assert validate_run_id(
                    await redis.info("server")
                ) == run_id


def test_reconciliation_under_contention_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from tests.client.payment_outcome import load_payment_config

    assert len(seeded_events) == 3

    hot, blocked, independent = [
        event["id"]
        for event in seeded_events
    ]

    events = [
        {
            "event_id": event["id"],
            "capacity": event["capacity"],
            "available_quantity": 20,
        }
        for event in seeded_events[1:]
    ]

    require_isolated_target(test_stack)
    test_stack.env.check_identity()
    test_stack.env.check_redis()

    test_stack.quiescent_identity = None

    stop = Event()
    records = []

    config = load_payment_config()

    evidence = {
        "scenario": "C",
        "case": "CT13-D1",
        "hot_event": hot,
        "blocked_event": blocked,
        "independent_event": independent,
        "traffic_workers": 2,
        "initial": None,
        "injected": None,
        "independent_samples": [],
        "blocked_samples": [],
        "independent_recovery_seconds": None,
        "blocked_recovery_seconds": None,
        "traffic": records,
    }

    output = (
        test_stack.evidence
        / "ct13-independent-contention.json"
    )

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [
                executor.submit(
                    rejected_purchase_traffic,
                    test_stack,
                    hot,
                    worker,
                    stop,
                    records,
                    config,
                )
                for worker in range(2)
            ]

            try:
                deadline = monotonic() + 30

                while True:
                    ensure_traffic_running(futures)

                    completed_workers = {
                        record["worker"]
                        for record in records
                        if record["status"] == "completed"
                    }

                    if completed_workers == {0, 1}:
                        break

                    if monotonic() >= deadline:
                        pytest.fail(
                            "Concurrent traffic did not start"
                        )

                    stop.wait(0.1)

                asyncio.run(
                    observe_independent_recovery(
                        test_stack,
                        events,
                        futures,
                        records,
                        evidence,
                    )
                )

                ensure_traffic_running(futures)

            finally:
                stop.set()

            for future in futures:
                future.result(timeout=120)

        completed = [
            record
            for record in records
            if record["status"] == "completed"
        ]

        transient = [
            record
            for record in records
            if record["status"] == "transient_rejection"
        ]

        concurrent_completed = [
            record
            for record in completed
            if (
                record["started_at"]
                >= evidence["injected_at"]
                and record["finished_at"]
                <= evidence["recovered_at"]
            )
        ]

        independent_completed = [
            record
            for record in concurrent_completed
            if record["finished_at"] <= (
                evidence["injected_at"]
                + evidence["independent_recovery_seconds"]
            )
        ]

        evidence["completed_purchases"] = len(completed)

        evidence["concurrent_completed_purchases"] = (
            len(concurrent_completed)
        )

        evidence["completed_during_independent_recovery"] = (
            len(independent_completed)
        )

        evidence["transient_rejections"] = len(transient)

        assert len(concurrent_completed) > 0
        assert len(independent_completed) > 0

        assert len({
            record["reservation_id"]
            for record in completed
        }) == len(completed)

        for event in seeded_events:
            assert_available(
                scenario_client,
                event["id"],
                20,
            )

        metrics = {
            name: evidence[name]
            for name in (
                "completed_purchases",
                "concurrent_completed_purchases",
                "completed_during_independent_recovery",
                "transient_rejections",
                "independent_recovery_seconds",
                "blocked_duration_seconds",
                "blocked_recovery_seconds",
            )
        }

        for name, value in metrics.items():
            record_property(name, value)

        print(
            "[CT13 CONTENTION RESULT] "
            + json.dumps(metrics),
            flush=True,
        )

        assert (
            evidence["independent_recovery_seconds"]
            <= RECOVERY_LIMIT
        )

        assert (
            evidence["blocked_recovery_seconds"]
            <= RECOVERY_LIMIT
        )

    finally:
        output.write_text(
            json.dumps(
                evidence,
                indent=2,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        test_stack.env.check_identity()
        test_stack.env.check_redis()

    # Final distributed audit runs during fixture teardown.



async def sample_hot_event(
    connection,
    redis,
    event,
    run_id,
):
    """Observe current stock under a coordinated SQL transaction."""

    from ops.redis_diagnostics import inconclusive

    eid = UUID(event["event_id"])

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

            if not try_acquire_exclusive(cursor, eid):
                return inconclusive(
                    eid,
                    "POSTGRES_EVENT_LOCK_BUSY",
                )

            stock = read_stock(cursor, eid)

            if stock is None:
                return inconclusive(
                    eid,
                    "POSTGRES_EVENT_DISAPPEARED",
                )

            assert stock["capacity"] == event["capacity"]

            current_event = {
                "event_id": event["event_id"],
                "capacity": stock["capacity"],
                "available_quantity": (
                    stock["available_quantity"]
                ),
            }

            return await inspect_event(
                redis,
                cursor,
                current_event,
                run_id,
                include_identity=True,
            )


async def observe_hot_recovery(
    stack,
    event,
    futures,
    records,
    evidence,
):
    eid = UUID(event["event_id"])
    run_id = stack.env.redis_id

    async with connect_redis("C") as redis:
        assert validate_run_id(
            await redis.info("server")
        ) == run_id

        with stack.env.database(
            "reservation"
        ) as connection:

            deadline = monotonic() + OBSERVATION_TIMEOUT

            while True:
                injected = False

                ensure_traffic_running(futures)

                with connection.transaction():
                    with connection.cursor(
                        row_factory=dict_row
                    ) as cursor:

                        cursor.execute(
                            "SET LOCAL statement_timeout = '5s'"
                        )

                        acquired = try_acquire_exclusive(
                            cursor, eid
                        )

                        if acquired:
                            stock = read_stock(cursor, eid)

                            observation = await read_observation(
                                redis, eid
                            )

                            assert (
                                observation.snapshot.run_id
                                == run_id
                            )

                            if (
                                stock is not None
                                and not observation.busy
                                and not observation.snapshot.holds
                            ):
                                before = evaluate_observation(
                                    observation,
                                    capacity=stock["capacity"],
                                    postgres_available=(
                                        stock["available_quantity"]
                                    ),
                                    evidence={},
                                )

                                if (
                                    consistent_event(before)
                                    and before["redis_available"] >= 3
                                ):
                                    evidence["initial"] = before

                                    expected = (
                                        before["redis_available"] - 3
                                    )

                                    changed = await redis.decrby(
                                        available_key(eid),
                                        3,
                                    )

                                    assert changed == expected

                                    after = await read_observation(
                                        redis, eid
                                    )

                                    result = evaluate_observation(
                                        after,
                                        capacity=stock["capacity"],
                                        postgres_available=(
                                            stock["available_quantity"]
                                        ),
                                        evidence={},
                                    )

                                    assert result["drift"] == -3

                                    evidence["injected"] = result

                                    started = monotonic()

                                    injected = True

                if injected:
                    break

                if monotonic() >= deadline:
                    pytest.fail(
                        "Could not coordinate hot-event injection"
                    )

                await asyncio.sleep(POLL_INTERVAL)

            evidence["injected_at"] = started

            print(
                "[CT13 HOT INJECTED] "
                + json.dumps(evidence["injected"]),
                flush=True,
            )

            deadline = started + OBSERVATION_TIMEOUT

            while True:
                ensure_traffic_running(futures)

                result = await sample_hot_event(
                    connection,
                    redis,
                    event,
                    run_id,
                )

                now = monotonic()
                elapsed = now - started

                evidence["samples"].append({
                    "elapsed_seconds": elapsed,
                    "event": result,
                })

                # Valid live holds may exist during traffic.
                # Do not require an entirely idle event.

                consistent = (
                    result["status"] == "consistent"
                    and result["drift"] == 0
                    and result["metadata_healthy"] is True
                    and result["orphan_holds"] == 0
                    and result["persisted_holds"] == 0
                    and not result["violations"]
                )

                if consistent:
                    evidence["recovery_seconds"] = elapsed

                    evidence["within_30_seconds"] = (
                        elapsed <= RECOVERY_LIMIT
                    )

                    evidence["observation_result"] = (
                        "converged_under_load"
                    )

                    break

                if now >= deadline:
                    evidence["observation_result"] = (
                        "convergence_not_observed_under_load"
                    )

                    evidence["within_30_seconds"] = False

                    break

                await asyncio.sleep(POLL_INTERVAL)

            evidence["observation_finished_at"] = monotonic()

            assert validate_run_id(
                await redis.info("server")
            ) == run_id


async def observe_hot_after_traffic(
    stack,
    event,
):
    run_id = stack.env.redis_id

    async with connect_redis("C") as redis:
        assert validate_run_id(
            await redis.info("server")
        ) == run_id

        with stack.env.database(
            "reservation"
        ) as connection:
            return (
                await wait_initial_consistency(
                    connection,
                    redis,
                    [event],
                    run_id,
                )
            )[0]


def test_hot_event_reconciliation_c(
    scenario_client,
    seeded_events,
    test_stack,
    record_property,
):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from tests.client.payment_outcome import load_payment_config

    hot = seeded_events[0]

    event = {
        "event_id": hot["id"],
        "capacity": hot["capacity"],
        "available_quantity": hot["capacity"],
    }

    require_isolated_target(test_stack)

    test_stack.env.check_identity()
    test_stack.env.check_redis()

    test_stack.quiescent_identity = None

    stop = Event()
    records = []
    config = load_payment_config()

    evidence = {
        "scenario": "C",
        "case": "CT13-D2",
        "hot_event": hot["id"],
        "traffic_workers": 2,
        "initial": None,
        "injected": None,
        "samples": [],
        "recovery_seconds": None,
        "within_30_seconds": None,
        "observation_result": None,
        "after_traffic": None,
        "traffic": records,
    }

    output = (
        test_stack.evidence
        / "ct13-hot-event-contention.json"
    )

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [
                executor.submit(
                    rejected_purchase_traffic,
                    test_stack,
                    hot["id"],
                    worker,
                    stop,
                    records,
                    config,
                )
                for worker in range(2)
            ]

            try:
                deadline = monotonic() + 30

                while True:
                    ensure_traffic_running(futures)

                    ready = {
                        record["worker"]
                        for record in records
                        if record["status"] == "completed"
                    }

                    if ready == {0, 1}:
                        break

                    if monotonic() >= deadline:
                        pytest.fail(
                            "Hot-event traffic did not start"
                        )

                    stop.wait(0.1)

                asyncio.run(
                    observe_hot_recovery(
                        test_stack,
                        event,
                        futures,
                        records,
                        evidence,
                    )
                )

                ensure_traffic_running(futures)

            finally:
                evidence["stop_requested_at"] = monotonic()
                stop.set()

            for future in futures:
                future.result(timeout=120)

        evidence["traffic_finished_at"] = monotonic()

        completed = [
            record
            for record in records
            if record["status"] == "completed"
        ]

        transient = [
            record
            for record in records
            if record["status"] == "transient_rejection"
        ]

        concurrent = [
            record
            for record in completed
            if (
                record["started_at"] >= evidence["injected_at"]
                and record["finished_at"]
                <= evidence["observation_finished_at"]
            )
        ]

        evidence["completed_purchases"] = len(completed)

        evidence["concurrent_completed_purchases"] = (
            len(concurrent)
        )

        evidence["transient_rejections"] = len(transient)

        evidence["rejections_by_reason"] = {
            reason: sum(
                row["reason"] == reason
                for row in transient
            )
            for reason in sorted({
                row["reason"]
                for row in transient
            })
        }

        assert len({
            row["reservation_id"]
            for row in completed
        }) == len(completed)

        metrics = {
            name: evidence[name]
            for name in (
                "completed_purchases",
                "concurrent_completed_purchases",
                "transient_rejections",
                "rejections_by_reason",
                "observation_result",
                "recovery_seconds",
                "within_30_seconds",
            )
        }

        print(
            "[CT13 HOT RESULT] "
            + json.dumps(metrics),
            flush=True,
        )

        # Observe recovery after load separately.
        # This must never replace the under-load result.

        after_started = monotonic()

        evidence["after_traffic"] = asyncio.run(
            observe_hot_after_traffic(
                test_stack,
                event,
            )
        )

        evidence["after_traffic_observation_seconds"] = (
            monotonic() - after_started
        )

        for seeded in seeded_events:
            assert_available(
                scenario_client,
                seeded["id"],
                seeded["capacity"],
            )

        for name, value in metrics.items():
            record_property(
                name,
                json.dumps(value)
                if isinstance(value, dict)
                else value,
            )

        assert concurrent, (
            "No complete purchase observed during "
            "hot-event recovery"
        )

        assert evidence["within_30_seconds"], (
            "Hot-event recovery was not observed "
            "within 30 seconds under load"
        )

    finally:
        output.write_text(
            json.dumps(
                evidence,
                indent=2,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        test_stack.env.check_identity()
        test_stack.env.check_redis()

    # Final distributed audit runs during fixture teardown.
