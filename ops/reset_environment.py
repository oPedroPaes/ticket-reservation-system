# Restaura o estado inicial do ambiente experimental.

import argparse
import subprocess
import sys

from ops.common import (
    SUPPORTED_SCENARIOS,
    capture_command,
    compose_command,
    has_redis,
    run_command,
)


RESET_SQL = """
BEGIN;

SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

TRUNCATE TABLE
    tickets,
    payments,
    idempotency_keys,
    reservations,
    events,
    test_payment_fault;

INSERT INTO test_payment_fault (id, mode)
VALUES (1, 'normal');

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM events)
        OR EXISTS (SELECT 1 FROM reservations)
        OR EXISTS (SELECT 1 FROM idempotency_keys)
        OR EXISTS (SELECT 1 FROM payments)
        OR EXISTS (SELECT 1 FROM tickets)
    THEN
        RAISE EXCEPTION 'Business tables are not empty';
    END IF;

    IF (
        SELECT COUNT(*)
        FROM test_payment_fault
    ) <> 1
    OR NOT EXISTS (
        SELECT 1
        FROM test_payment_fault
        WHERE id = 1 AND mode = 'normal'
    )
    THEN
        RAISE EXCEPTION 'Invalid payment fault state';
    END IF;
END
$$;

COMMIT;
"""


def redis_command(
    compose: list[str],
    *arguments: str,
) -> str:
    return capture_command([
        *compose,
        "exec",
        "-T",
        "redis",
        "redis-cli",
        "--raw",
        "-n",
        "0",
        *arguments,
    ])


def check_redis(compose: list[str]) -> None:
    response = redis_command(compose, "PING")

    if response != "PONG":
        raise RuntimeError(
            f"Unexpected Redis PING response: {response!r}"
        )


def reset_redis(compose: list[str]) -> None:
    response = redis_command(
        compose,
        "FLUSHDB",
        "SYNC",
    )

    if response != "OK":
        raise RuntimeError(
            f"Unexpected Redis FLUSHDB response: {response!r}"
        )

    size = redis_command(compose, "DBSIZE")

    if size != "0":
        raise RuntimeError(
            f"Redis database is not empty: {size!r}"
        )


def reset_environment(scenario: str) -> None:
    if scenario == "C":
        from ops.scenario_c.reset import reset_c
        from ops.scenario_c.operational_lock import OperationalError
        try:
            reset_c()
        except Exception as exc:
            raise OperationalError(f"Scenario C reset failed: {exc}") from exc
        return
    compose = compose_command(scenario)

    run_command([
        *compose,
        "config",
        "--quiet",
    ])

    run_command([
        *compose,
        "exec",
        "-T",
        "postgres",
        "psql",
        "-X",
        "-U",
        "ticket",
        "-d",
        "ticket",
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        "SELECT 1;",
    ])

    if has_redis(scenario):
        print("Checking Redis...", flush=True)
        check_redis(compose)

    print("Stopping application...", flush=True)

    run_command([
        *compose,
        "stop",
        "app",
    ])

    try:
        print("Resetting database...", flush=True)

        run_command(
            [
                *compose,
                "exec",
                "-T",
                "postgres",
                "psql",
                "-X",
                "-U",
                "ticket",
                "-d",
                "ticket",
                "-v",
                "ON_ERROR_STOP=1",
            ],
            input_text=RESET_SQL,
        )

        if has_redis(scenario):
            print("Resetting Redis...", flush=True)
            reset_redis(compose)

    except (
        OSError,
        RuntimeError,
        subprocess.CalledProcessError,
    ):
        print(
            "Reset failed. Application remains stopped.",
            file=sys.stderr,
        )

        raise

    print("Starting application...", flush=True)

    run_command([
        *compose,
        "up",
        "-d",
        "--no-deps",
        "--wait",
        "app",
    ])

    print(f"Scenario {scenario} reset completed.")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Reset an experimental environment.",
    )

    parser.add_argument(
        "--scenario",
        required=True,
        choices=SUPPORTED_SCENARIOS,
    )

    args = parser.parse_args()

    try:
        reset_environment(args.scenario)

    except (
        OSError,
        RuntimeError,
        subprocess.CalledProcessError,
    ) as exc:
        print(
            f"Environment reset failed: {exc}",
            file=sys.stderr,
        )

        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())