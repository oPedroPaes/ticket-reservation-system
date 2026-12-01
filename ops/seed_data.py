# Gera os eventos iniciais utilizados nos experimentos.

import argparse
import asyncio
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID, uuid5

import psycopg

from ops.common import (
    SUPPORTED_SCENARIOS,
    compose_command,
    connect_database,
    connect_redis,
    has_redis,
    run_command,
    validate_scenario,
)
from shared.domain.validators import validate_event_pricing
from shared.idempotency.reservation_id import PROJECT_NAMESPACE

EVENT_TIMESTAMP = datetime(
    2030, 1, 1,
    tzinfo=timezone.utc,
)


CHECK_EMPTY_SQL = """
SELECT
    NOT EXISTS (SELECT 1 FROM events)
    AND NOT EXISTS (SELECT 1 FROM reservations)
    AND NOT EXISTS (SELECT 1 FROM idempotency_keys)
    AND NOT EXISTS (SELECT 1 FROM payments)
    AND NOT EXISTS (SELECT 1 FROM tickets)
    AND (SELECT COUNT(*) FROM test_payment_fault) = 1
    AND EXISTS (
        SELECT 1
        FROM test_payment_fault
        WHERE id = 1 AND mode = 'normal'
    );
"""


INSERT_EVENT_SQL = """
INSERT INTO events (
    id,
    name,
    description,
    event_date,
    capacity,
    available_quantity,
    price,
    created_at
)
VALUES (
    %s, %s, %s, %s,
    %s, %s, %s, %s
);
"""


def validate_parameters(
    events: int,
    capacity: int,
    price: Decimal,
) -> None:
    if type(events) is not int or events <= 0:
        raise ValueError(
            "Number of events must be a positive integer."
        )

    validate_event_pricing(capacity, price)


def build_events(
    events: int,
    capacity: int,
    price: Decimal,
) -> list[dict[str, str | int]]:
    validate_parameters(events, capacity, price)

    with localcontext() as context:
        context.prec = 22

        normalized_price = format(
            price.copy_abs().quantize(Decimal("0.01")),
            "f",
        )

    return [
        {
            "id": str(uuid5(
                PROJECT_NAMESPACE,
                f"event-{index}",
            )),
            "capacity": capacity,
            "price": normalized_price,
        }
        for index in range(events)
    ]


def insert_events(
    scenario: str,
    events: list[dict[str, str | int]],
) -> None:
    with connect_database(scenario) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SET LOCAL lock_timeout = '5s'"
            )

            cursor.execute(
                "SET LOCAL statement_timeout = '30s'"
            )

            # Impede alterações concorrentes durante a preparação.
            cursor.execute("""
                LOCK TABLE
                    tickets,
                    payments,
                    idempotency_keys,
                    reservations,
                    events,
                    test_payment_fault
                IN SHARE ROW EXCLUSIVE MODE
            """)

            cursor.execute(CHECK_EMPTY_SQL)

            if not cursor.fetchone()[0]:
                raise ValueError(
                    "Environment is not clean. "
                    "Run reset_environment before seeding."
                )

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
                for index, event in enumerate(events)
            ]

            cursor.executemany(
                INSERT_EVENT_SQL,
                rows,
            )

            cursor.execute(
                "SELECT COUNT(*) FROM events"
            )

            if cursor.fetchone()[0] != len(events):
                raise RuntimeError(
                    "Unexpected number of persisted events."
                )


async def check_redis_available(
    scenario: str,
) -> None:
    from redis.exceptions import RedisError

    client = connect_redis(scenario)

    try:
        if await client.ping() is not True:
            raise RuntimeError(
                "Unexpected Redis PING response."
            )

    except RedisError as exc:
        raise RuntimeError(
            "Redis is unavailable."
        ) from exc

    finally:
        await client.aclose()


async def check_redis_empty(
    scenario: str,
) -> None:
    from redis.exceptions import RedisError

    from shared.redis.keys import (
        RECONCILER_CYCLE_KEY,
        RECONCILER_NEXT_CYCLE_KEY,
        RECONCILER_SEQUENCE_KEY,
    )

    allowed = {
        RECONCILER_CYCLE_KEY,
        RECONCILER_NEXT_CYCLE_KEY,
        RECONCILER_SEQUENCE_KEY,
    }

    client = connect_redis(scenario)

    try:
        async for key in client.scan_iter():
            if key not in allowed:
                raise ValueError(
                    "Redis environment is not clean. "
                    f"Unexpected key: {key!r}. "
                    "Run reset_environment before seeding."
                )

    except RedisError as exc:
        raise RuntimeError(
            "Redis cleanliness check failed."
        ) from exc

    finally:
        await client.aclose()


async def initialize_redis_events(
    scenario: str,
    events: list[dict[str, str | int]],
) -> None:
    from redis.exceptions import RedisError

    from shared.redis.inventory import RedisInventory

    from shared.redis.keys import (
        available_key,
        holds_key,
        metadata_key,
        RECONCILER_CYCLE_KEY,
        RECONCILER_NEXT_CYCLE_KEY,
        RECONCILER_SEQUENCE_KEY,
    )

    from shared.redis.results import (
        InitializeStockResult,
        InspectStockResult,
    )

    client = connect_redis(scenario)

    try:
        inventory = RedisInventory(
            client,
            reserved_ttl_seconds=300,
            released_ttl_seconds=600,
        )

        run_id = await inventory.get_run_id()

        expected_keys = set()

        allowed_global_keys = {
            RECONCILER_CYCLE_KEY,
            RECONCILER_NEXT_CYCLE_KEY,
            RECONCILER_SEQUENCE_KEY,
        }

        for event in events:
            event_id = UUID(event["id"])
            capacity = event["capacity"]

            result = await inventory.initialize(
                event_id=event_id,
                capacity=capacity,
            )

            if result is not InitializeStockResult.INITIALIZED:
                raise RuntimeError(
                    f"Redis initialization failed: "
                    f"event={event_id}, "
                    f"result={result.name}"
                )

            expected_keys.update((
                available_key(event_id),
                metadata_key(event_id),
            ))

        for event in events:
            event_id = UUID(event["id"])
            capacity = event["capacity"]

            result, generation = (
                await inventory.inspect_stock(
                    event_id,
                    capacity=capacity,
                )
            )

            if (
                result is not InspectStockResult.READY
                or generation is None
            ):
                raise RuntimeError(
                    f"Redis stock is not ready: "
                    f"event={event_id}, "
                    f"result={result.name}"
                )

            if generation.run_id != run_id:
                raise RuntimeError(
                    "Redis server identity changed "
                    "during seed."
                )

            async with client.pipeline(
                transaction=True,
            ) as pipe:
                pipe.get(
                    available_key(event_id)
                )

                pipe.hgetall(
                    metadata_key(event_id)
                )

                pipe.exists(
                    holds_key(event_id)
                )

                pipe.ttl(
                    available_key(event_id)
                )

                pipe.ttl(
                    metadata_key(event_id)
                )

                (
                    available,
                    metadata,
                    holds_exists,
                    available_ttl,
                    metadata_ttl,
                ) = await pipe.execute()

            expected_metadata = {
                "run_id": run_id,
                "generation": str(
                    generation.generation
                ),
                "revision": "0",
                "dirty": "0",
            }

            if available != str(capacity):
                raise RuntimeError(
                    f"Unexpected Redis availability: "
                    f"event={event_id}"
                )

            if metadata != expected_metadata:
                raise RuntimeError(
                    f"Unexpected Redis metadata: "
                    f"event={event_id}"
                )

            if holds_exists != 0:
                raise RuntimeError(
                    f"Unexpected Redis holds: "
                    f"event={event_id}"
                )

            if available_ttl != -1 or metadata_ttl != -1:
                raise RuntimeError(
                    f"Unexpected stock expiration: "
                    f"event={event_id}"
                )

        actual_keys = {
            key
            async for key in client.scan_iter()
        }

        if (
            actual_keys - allowed_global_keys
            != expected_keys
        ):
            raise RuntimeError(
                "Unexpected Redis key set after seed."
            )

        if await inventory.get_run_id() != run_id:
            raise RuntimeError(
                "Redis server identity changed "
                "during seed."
            )

    except RedisError as exc:
        raise RuntimeError(
            "Redis seed failed."
        ) from exc

    finally:
        await client.aclose()


def seed_data(
    scenario: str,
    *,
    events: int,
    capacity: int,
    price: Decimal,
    output: Path,
) -> None:
    validate_scenario(scenario)

    uses_redis = has_redis(scenario)

    manifest = build_events(
        events,
        capacity,
        price,
    )

    if scenario == "C":
        from ops.scenario_c.seed import seed_c
        from ops.scenario_c.operational_lock import OperationalError
        try:
            seed_c(manifest, output)
        except Exception as exc:
            raise OperationalError(f"Scenario C seed failed: {exc}") from exc
        return

    output = output.resolve()

    temporary_path = None
    database_committed = False
    application_stopped = False
    compose = None

    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=output.parent,
            prefix=f".{output.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temporary_path = Path(temporary.name)

            json.dump(
                manifest,
                temporary,
                indent=2,
                ensure_ascii=False,
            )

            temporary.write("\n")

        if uses_redis:
            compose = compose_command(scenario)

            run_command([
                *compose,
                "config",
                "--quiet",
            ])

            with connect_database(scenario) as connection:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT 1")

                    if cursor.fetchone()[0] != 1:
                        raise RuntimeError(
                            "Unexpected PostgreSQL response."
                        )

            asyncio.run(
                check_redis_available(scenario)
            )

            print(
                "Stopping application...",
                flush=True,
            )

            run_command([
                *compose,
                "stop",
                "app",
            ])

            application_stopped = True

            asyncio.run(
                check_redis_empty(scenario)
            )

        insert_events(scenario, manifest)

        database_committed = True

        if uses_redis:
            print(
                "Initializing Redis inventory...",
                flush=True,
            )

            asyncio.run(
                initialize_redis_events(
                    scenario,
                    manifest,
                )
            )

            print(
                "Starting application...",
                flush=True,
            )

            run_command([
                *compose,
                "up",
                "-d",
                "--no-deps",
                "--wait",
                "app",
            ])

            application_stopped = False

        os.replace(temporary_path, output)

    except (
        OSError,
        ValueError,
        RuntimeError,
        psycopg.Error,
        subprocess.CalledProcessError,
    ):
        if application_stopped:
            print(
                "Seed did not complete. "
                "Do not start the application manually. "
                "Run reset_environment before retrying.",
                file=sys.stderr,
            )

        if database_committed:
            print(
                "Database seed committed, but environment "
                "preparation or manifest publication failed. "
                "Reset before retrying.",
                file=sys.stderr,
            )

        raise

    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)

    print(
        f"Scenario {scenario}: "
        f"{events} events created."
    )

    print(f"Manifest: {output}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Seed an experimental environment.",
    )

    parser.add_argument(
        "--scenario",
        required=True,
        choices=SUPPORTED_SCENARIOS,
    )

    parser.add_argument(
        "--events",
        required=True,
        type=int,
    )

    parser.add_argument(
        "--capacity",
        required=True,
        type=int,
    )

    parser.add_argument(
        "--price",
        required=True,
        type=Decimal,
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=Path("events.json"),
    )

    try:
        args = parser.parse_args()

        seed_data(
            args.scenario,
            events=args.events,
            capacity=args.capacity,
            price=args.price,
            output=args.output,
        )

    except (
        InvalidOperation,
        ValueError,
        RuntimeError,
        OSError,
        psycopg.Error,
        subprocess.CalledProcessError,
    ) as exc:
        print(
            f"Environment seed failed: {exc}",
            file=sys.stderr,
        )

        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())