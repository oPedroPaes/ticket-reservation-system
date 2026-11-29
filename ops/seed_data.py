# Gera os eventos iniciais utilizados nos experimentos.

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID, uuid5

import psycopg

from ops.common import connect_database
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


def seed_data(
    scenario: str,
    *,
    events: int,
    capacity: int,
    price: Decimal,
    output: Path,
) -> None:
    if scenario != "A":
        raise ValueError(f"Unsupported scenario: {scenario}")

    manifest = build_events(
        events,
        capacity,
        price,
    )

    output = output.resolve()

    temporary_path = None
    database_committed = False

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

        insert_events(scenario, manifest)

        database_committed = True

        os.replace(temporary_path, output)

    except (OSError, ValueError, RuntimeError, psycopg.Error):
        if database_committed:
            print(
                "Database seed committed, but manifest "
                "publication failed. Reset before retrying.",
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
        choices=["A"],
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
    ) as exc:
        print(
            f"Environment seed failed: {exc}",
            file=sys.stderr,
        )

        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())