"""Combined preparation for isolated Scenario C functional tests."""

import asyncio
import re
import time
from decimal import Decimal
from pathlib import Path
from uuid import UUID

from ops.scenario_c.config import PROJECT, target
from ops.scenario_c.environment import require
from ops.scenario_c.operational_lock import exclusive
from ops.scenario_c.reset import check_empty_sql, reset_sql
from ops.scenario_c.seed import check_seed_sql

from ops.seed_data import (
    EVENT_TIMESTAMP,
    INSERT_EVENT_SQL,
    build_events,
    initialize_redis_events,
)


def allows_fast_preparation(path, *, resilience=False):
    if resilience:
        return False

    tests_root = Path(__file__).resolve().parent
    path = Path(path).resolve()

    return any(
        path.is_relative_to(tests_root / category)
        for category in ("functional", "concurrency")
    )


def require_isolated_target(stack):
    """Reject normal environments and unrelated temporary projects."""

    destination = target()

    require(
        destination == stack.target,
        "Operational target differs from test stack",
    )

    require(
        destination.isolated
        and re.fullmatch(
            PROJECT + r"-ops-c10-[a-f0-9]{16}",
            destination.project,
        ) is not None,
        "Combined preparation requires an isolated C10 project",
    )

    stack.env.check_identity()


def seed_stopped_environment(env, manifest):
    """Populate SQL and Redis while all applications are stopped."""

    env.require_stopped()
    check_empty_sql(env)

    rows = [
        (
            UUID(event["id"]),
            f"Event {index}",
            f"Experimental event {index}",
            EVENT_TIMESTAMP,
            event["capacity"],
            event["capacity"],
            Decimal(event["price"]),
            EVENT_TIMESTAMP,
        )
        for index, event in enumerate(manifest)
    ]

    if rows:
        with env.database("reservation") as conn:
            with conn.transaction():
                with conn.cursor() as cursor:
                    cursor.execute(
                        "SET LOCAL search_path TO public"
                    )

                    cursor.execute(
                        "SET LOCAL lock_timeout = '5s'"
                    )

                    cursor.execute(
                        "SET LOCAL statement_timeout = '30s'"
                    )

                    cursor.execute(
                        "LOCK TABLE public.events, "
                        "public.reservations, "
                        "public.idempotency_keys, "
                        "public.outbox_events, "
                        "public.processed_events "
                        "IN SHARE ROW EXCLUSIVE MODE"
                    )

                    cursor.execute(
                        "SELECT count(*) FROM public.events"
                    )

                    require(
                        cursor.fetchone()[0] == 0,
                        "Events table is not empty",
                    )

                    cursor.executemany(
                        INSERT_EVENT_SQL,
                        rows,
                    )

                    cursor.execute(
                        "SELECT id, name, description, "
                        "event_date, capacity, "
                        "available_quantity, price, "
                        "created_at FROM public.events "
                        "ORDER BY id"
                    )

                    require(
                        cursor.fetchall()
                        == sorted(rows, key=lambda row: row[0]),
                        "SQL seed validation failed",
                    )

        env.check_identity()
        env.check_redis()

        asyncio.run(
            initialize_redis_events("C", manifest)
        )

    check_seed_sql(env, rows)

    return rows


def can_skip_broker_drain(stack, previous_identity):
    """Prove quiescence before skipping the administrative purge."""

    env = stack.env
    broker = stack.broker

    if previous_identity != env.identity:
        return False

    env.require_stopped()

    # Recheck durable business state after stopping every writer.
    from ops.scenario_c.snapshots import collect
    from ops.scenario_c.invariants import evaluate

    checked_at, data = collect(env)

    report, _, outbox = evaluate(
        data,
        checked_at,
        stack.profile["grace_seconds"],
        stack.profile["interval_seconds"],
    )

    if outbox["outbox_pending"] != 0:
        return False

    if report["status_counts"]["PENDING_PAYMENT"] != 0:
        return False

    started = time.monotonic()
    deadline = started + 60
    quiet_since = None
    samples = 0

    while time.monotonic() < deadline:
        snapshot = broker.snapshot()

        if not broker.idle(snapshot):
            return False

        if not broker.empty(snapshot):
            return False

        now = time.monotonic()

        if quiet_since is None:
            quiet_since = now

        samples += 1

        if samples >= 3 and now - quiet_since >= 10:
            env.require_stopped()
            return True

        time.sleep(1)

    return False


def prepare_environment(
    stack,
    *,
    seeded,
    allow_fast_path=False,
):
    """Reset and optionally seed in a single stopped interval."""

    started = time.monotonic()

    previous_identity = getattr(
        stack,
        "quiescent_identity",
        None,
    )

    # Each successful audit authorizes at most one preparation.
    stack.quiescent_identity = None

    require_isolated_target(stack)

    env = stack.env
    broker = stack.broker

    manifest = (
        build_events(3, 20, Decimal("20.00"))
        if seeded
        else []
    )

    with exclusive(stack.project) as operation:
        operation.require_clean()

        env.preflight(broker)

        operation.begin("c10-combined-preparation")

        try:
            phase = time.monotonic()

            env.stop()

            env.preflight(broker)
            env.require_stopped()

            print(
                f"[C10 timing] stop: "
                f"{time.monotonic() - phase:.2f}s",
                flush=True,
            )

            phase = time.monotonic()

            if allow_fast_path and can_skip_broker_drain(
                stack, previous_identity
            ):
                print(
                    "[C10 preparation] fast path: broker quiescent",
                    flush=True,
                )
            else:
                print(
                    "[C10 preparation] full broker drain",
                    flush=True,
                )

                broker.drain_and_purge()

            print(
                f"[C10 timing] broker drain: "
                f"{time.monotonic() - phase:.2f}s",
                flush=True,
            )

            phase = time.monotonic()

            reset_sql(env)

            env.require_stopped()
            env.check_redis()

            require(
                env.exec(
                    "redis",
                    "redis-cli",
                    "--raw",
                    "-n",
                    "0",
                    "FLUSHDB",
                    "SYNC",
                ) == "OK",
                "Redis FLUSHDB failed",
            )

            require(
                env.exec(
                    "redis",
                    "redis-cli",
                    "--raw",
                    "-n",
                    "0",
                    "DBSIZE",
                ) == "0",
                "Redis is not empty",
            )

            print(
                f"[C10 timing] SQL/Redis reset: "
                f"{time.monotonic() - phase:.2f}s",
                flush=True,
            )

            phase = time.monotonic()

            env.preflight(broker)
            env.require_stopped()

            rows = seed_stopped_environment(
                env,
                manifest,
            )

            env.preflight(broker)
            env.require_stopped()
            env.check_redis()

            snapshot = broker.snapshot()

            broker.require_idle(snapshot)

            require(
                broker.empty(snapshot),
                "RabbitMQ repopulated during preparation",
            )

            print(
                f"[C10 timing] seed and checks: "
                f"{time.monotonic() - phase:.2f}s",
                flush=True,
            )

            phase = time.monotonic()

            env.start(broker)

            check_seed_sql(env, rows)

            env.check_redis()

            require(
                broker.empty(broker.snapshot()),
                "RabbitMQ repopulated after startup",
            )

            operation.finish()

            print(
                f"[C10 timing] start and checks: "
                f"{time.monotonic() - phase:.2f}s",
                flush=True,
            )

        except BaseException:
            env.stop_after_failure()
            raise

    print(
        f"[C10 timing] combined preparation: "
        f"{time.monotonic() - started:.2f}s",
        flush=True,
    )

    return manifest
