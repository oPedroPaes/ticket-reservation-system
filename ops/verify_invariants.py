# Verifica a integridade dos dados após a estabilização do sistema.

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

import psycopg
from psycopg.rows import dict_row

from ops.common import (
    SUPPORTED_SCENARIOS,
    connect_database,
)
from shared.idempotency.reservation_id import (
    calculate_request_hash,
    generate_reservation_id,
)


RESERVATION_STATUSES = (
    "PENDING_PAYMENT",
    "CONFIRMED",
    "CANCELLED",
)

CANCEL_REASONS = (
    "PAYMENT_REJECTED",
    "PAYMENT_ERROR",
    "EXPIRED",
    "USER_REQUEST",
)


EVENT_METRICS_SQL = """
WITH reservation_totals AS (
    SELECT
        event_id,
        SUM(quantity) FILTER (
            WHERE status IN (
                'PENDING_PAYMENT',
                'CONFIRMED'
            )
        ) AS committed_quantity,
        SUM(quantity) FILTER (
            WHERE status = 'PENDING_PAYMENT'
              AND expires_at > %s
        ) AS active_pending_quantity
    FROM reservations
    GROUP BY event_id
),
ticket_totals AS (
    SELECT
        event_id,
        COUNT(*) AS issued_tickets
    FROM tickets
    WHERE status = 'ISSUED'
    GROUP BY event_id
)
SELECT
    e.id::text AS event_id,
    e.capacity,
    e.available_quantity,
    COALESCE(r.committed_quantity, 0)
        AS committed_quantity,
    COALESCE(r.active_pending_quantity, 0)
        AS active_pending_quantity,
    COALESCE(t.issued_tickets, 0)
        AS issued_tickets
FROM events e
LEFT JOIN reservation_totals r
    ON r.event_id = e.id
LEFT JOIN ticket_totals t
    ON t.event_id = e.id
ORDER BY e.id;
"""


VIOLATION_QUERIES = (
    (
        "RESERVATION_EVENT_NOT_FOUND",
        """
        SELECT r.id::text AS reservation_id
        FROM reservations r
        LEFT JOIN events e ON e.id = r.event_id
        WHERE e.id IS NULL
        ORDER BY r.id
        """,
    ),
    (
        "INVALID_RESERVATION_QUANTITY",
        """
        SELECT
            id::text AS reservation_id,
            quantity
        FROM reservations
        WHERE quantity NOT BETWEEN 1 AND 100
        ORDER BY id
        """,
    ),
    (
        "RESERVATION_AMOUNT_MISMATCH",
        """
        SELECT
            r.id::text AS reservation_id,
            r.total_amount::text AS actual_amount,
            (e.price * r.quantity)::text AS expected_amount
        FROM reservations r
        JOIN events e ON e.id = r.event_id
        WHERE r.total_amount IS DISTINCT FROM
              e.price * r.quantity
        ORDER BY r.id
        """,
    ),
    (
        "INVALID_RESERVATION_STATUS",
        """
        SELECT
            id::text AS reservation_id,
            status
        FROM reservations
        WHERE status NOT IN (
            'PENDING_PAYMENT',
            'CONFIRMED',
            'CANCELLED'
        )
        ORDER BY id
        """,
    ),
    (
        "INVALID_CANCEL_REASON",
        """
        SELECT
            id::text AS reservation_id,
            status,
            cancel_reason
        FROM reservations
        WHERE (
            status = 'CANCELLED'
            AND (
                cancel_reason IS NULL
                OR cancel_reason NOT IN (
                    'PAYMENT_REJECTED',
                    'PAYMENT_ERROR',
                    'EXPIRED',
                    'USER_REQUEST'
                )
            )
        )
        OR (
            status <> 'CANCELLED'
            AND cancel_reason IS NOT NULL
        )
        ORDER BY id
        """,
    ),
    (
        "INVALID_EXPIRATION",
        """
        SELECT id::text AS reservation_id
        FROM reservations
        WHERE expires_at <= created_at
        ORDER BY id
        """,
    ),
    (
        "PAYMENT_RESERVATION_NOT_FOUND",
        """
        SELECT p.id::text AS payment_id
        FROM payments p
        LEFT JOIN reservations r
            ON r.id = p.reservation_id
        WHERE r.id IS NULL
        ORDER BY p.id
        """,
    ),
    (
        "CONFIRMED_WITHOUT_APPROVED_PAYMENT",
        """
        SELECT r.id::text AS reservation_id
        FROM reservations r
        WHERE r.status = 'CONFIRMED'
          AND NOT EXISTS (
              SELECT 1
              FROM payments p
              WHERE p.reservation_id = r.id
                AND p.status = 'APPROVED'
          )
        ORDER BY r.id
        """,
    ),
    (
        "REJECTED_PAYMENT_WITHOUT_CANCELLATION",
        """
        SELECT
            r.id::text AS reservation_id,
            p.id::text AS payment_id,
            r.status AS reservation_status
        FROM payments p
        JOIN reservations r
            ON r.id = p.reservation_id
        WHERE p.status = 'REJECTED'
          AND r.status <> 'CANCELLED'
        ORDER BY p.id
        """,
    ),
    (
        "APPROVED_PAYMENT_WITHOUT_CONFIRMATION",
        """
        SELECT
            r.id::text AS reservation_id,
            p.id::text AS payment_id,
            r.status AS reservation_status
        FROM payments p
        JOIN reservations r
            ON r.id = p.reservation_id
        WHERE p.status = 'APPROVED'
          AND r.status <> 'CONFIRMED'
        ORDER BY p.id
        """,
    ),
    (
        "MISSING_REJECTED_PAYMENT",
        """
        SELECT r.id::text AS reservation_id
        FROM reservations r
        WHERE r.status = 'CANCELLED'
          AND r.cancel_reason IN (
              'PAYMENT_REJECTED',
              'PAYMENT_ERROR'
          )
          AND NOT EXISTS (
              SELECT 1
              FROM payments p
              WHERE p.reservation_id = r.id
                AND p.status = 'REJECTED'
          )
        ORDER BY r.id
        """,
    ),
    (
        "PENDING_RESERVATION_WITH_PAYMENT",
        """
        SELECT
            r.id::text AS reservation_id,
            p.id::text AS payment_id
        FROM reservations r
        JOIN payments p
            ON p.reservation_id = r.id
        WHERE r.status = 'PENDING_PAYMENT'
        ORDER BY p.id
        """,
    ),
    (
        "INVALID_PAYMENT_STATUS",
        """
        SELECT
            id::text AS payment_id,
            status
        FROM payments
        WHERE status NOT IN (
            'APPROVED',
            'REJECTED'
        )
        ORDER BY id
        """,
    ),
    (
        "INVALID_PAYMENT_TIMESTAMP",
        """
        SELECT
            p.id::text AS payment_id,
            r.id::text AS reservation_id
        FROM payments p
        JOIN reservations r
            ON r.id = p.reservation_id
        WHERE p.processed_at IS NULL
           OR p.processed_at < r.created_at
        ORDER BY p.id
        """,
    ),
    (
        "PAYMENT_AMOUNT_MISMATCH",
        """
        SELECT
            p.id::text AS payment_id,
            r.id::text AS reservation_id,
            p.amount::text AS actual_amount,
            r.total_amount::text AS expected_amount
        FROM payments p
        JOIN reservations r
            ON r.id = p.reservation_id
        WHERE p.amount IS DISTINCT FROM r.total_amount
        ORDER BY p.id
        """,
    ),
    (
        "LATE_PAYMENT_APPROVAL",
        """
        SELECT
            p.id::text AS payment_id,
            r.id::text AS reservation_id
        FROM payments p
        JOIN reservations r
            ON r.id = p.reservation_id
        WHERE p.status = 'APPROVED'
          AND p.processed_at >= r.expires_at
        ORDER BY p.id
        """,
    ),
    (
        "DUPLICATE_PAYMENT",
        """
        SELECT
            reservation_id::text AS reservation_id,
            COUNT(*) AS count
        FROM payments
        GROUP BY reservation_id
        HAVING COUNT(*) > 1
        ORDER BY reservation_id
        """,
    ),
    (
        "TICKET_RESERVATION_NOT_FOUND",
        """
        SELECT t.id::text AS ticket_id
        FROM tickets t
        LEFT JOIN reservations r
            ON r.id = t.reservation_id
        WHERE r.id IS NULL
        ORDER BY t.id
        """,
    ),
    (
        "TICKET_EVENT_NOT_FOUND",
        """
        SELECT t.id::text AS ticket_id
        FROM tickets t
        LEFT JOIN events e ON e.id = t.event_id
        WHERE e.id IS NULL
        ORDER BY t.id
        """,
    ),
    (
        "INVALID_TICKET_COUNT",
        """
        WITH totals AS (
            SELECT
                reservation_id,
                COUNT(*) AS issued
            FROM tickets
            WHERE status = 'ISSUED'
            GROUP BY reservation_id
        )
        SELECT
            r.id::text AS reservation_id,
            r.status,
            COALESCE(t.issued, 0) AS actual_count,
            CASE
                WHEN r.status = 'CONFIRMED'
                THEN r.quantity
                ELSE 0
            END AS expected_count
        FROM reservations r
        LEFT JOIN totals t
            ON t.reservation_id = r.id
        WHERE COALESCE(t.issued, 0) <>
            CASE
                WHEN r.status = 'CONFIRMED'
                THEN r.quantity
                ELSE 0
            END
        ORDER BY r.id
        """,
    ),
    (
        "TICKET_EVENT_MISMATCH",
        """
        SELECT
            t.id::text AS ticket_id,
            t.event_id::text AS actual_event_id,
            r.event_id::text AS expected_event_id
        FROM tickets t
        JOIN reservations r
            ON r.id = t.reservation_id
        WHERE t.event_id <> r.event_id
        ORDER BY t.id
        """,
    ),
    (
        "INVALID_TICKET_SEQUENCE",
        """
        SELECT
            t.id::text AS ticket_id,
            t.sequence_number,
            r.quantity
        FROM tickets t
        JOIN reservations r
            ON r.id = t.reservation_id
        WHERE t.sequence_number < 1
           OR t.sequence_number > r.quantity
        ORDER BY t.id
        """,
    ),
    (
        "INVALID_TICKET_STATUS",
        """
        SELECT
            id::text AS ticket_id,
            status
        FROM tickets
        WHERE status <> 'ISSUED'
        ORDER BY id
        """,
    ),
    (
        "INVALID_TICKET_CODE",
        """
        SELECT id::text AS ticket_id
        FROM tickets
        WHERE validation_code !~ '^[A-Z2-7]{16}$'
        ORDER BY id
        """,
    ),
    (
        "DUPLICATE_TICKET_CODE",
        """
        SELECT
            validation_code,
            COUNT(*) AS count
        FROM tickets
        GROUP BY validation_code
        HAVING COUNT(*) > 1
        ORDER BY validation_code
        """,
    ),
    (
        "DUPLICATE_TICKET_SEQUENCE",
        """
        SELECT
            reservation_id::text AS reservation_id,
            sequence_number,
            COUNT(*) AS count
        FROM tickets
        GROUP BY reservation_id, sequence_number
        HAVING COUNT(*) > 1
        ORDER BY reservation_id, sequence_number
        """,
    ),
    (
        "INVALID_IDEMPOTENCY_COUNT",
        """
        SELECT
            r.id::text AS reservation_id,
            COUNT(k.key) AS count
        FROM reservations r
        LEFT JOIN idempotency_keys k
            ON k.reservation_id = r.id
        GROUP BY r.id
        HAVING COUNT(k.key) <> 1
        ORDER BY r.id
        """,
    ),
    (
        "IDEMPOTENCY_RESERVATION_NOT_FOUND",
        """
        SELECT reservation_id::text AS reservation_id
        FROM idempotency_keys k
        WHERE NOT EXISTS (
            SELECT 1
            FROM reservations r
            WHERE r.id = k.reservation_id
        )
        ORDER BY reservation_id
        """,
    ),
    (
        "INVALID_IDEMPOTENCY_HASH",
        """
        SELECT reservation_id::text AS reservation_id
        FROM idempotency_keys
        WHERE request_hash !~ '^[0-9a-f]{64}$'
        ORDER BY reservation_id
        """,
    ),
)


def validate_parameters(
    grace_seconds: int,
    interval_seconds: int,
) -> None:
    if type(grace_seconds) is not int or grace_seconds < 0:
        raise ValueError(
            "Expiration grace must be a nonnegative integer."
        )

    if type(interval_seconds) is not int or interval_seconds <= 0:
        raise ValueError(
            "Expirer interval must be a positive integer."
        )


def evaluate_events(
    rows: list[dict],
) -> tuple[list[dict], list[dict]]:
    events = []
    violations = []

    for row in rows:
        event = dict(row)

        capacity = event["capacity"]
        available = event["available_quantity"]
        committed = event["committed_quantity"]
        pending = event["active_pending_quantity"]
        issued = event["issued_tickets"]

        event["overbooking"] = max(
            0,
            issued - capacity,
        )

        event["unsold_temporarily"] = (
            capacity - issued - pending
        )

        expected_available = capacity - committed

        event["expected_available_quantity"] = (
            expected_available
        )

        events.append(event)

        checks = (
            (
                "INVALID_STOCK",
                not 0 <= available <= capacity,
            ),
            (
                "CAPACITY_EXCEEDED",
                committed > capacity,
            ),
            (
                "STOCK_CONSERVATION",
                available != expected_available,
            ),
            (
                "OVERBOOKING",
                event["overbooking"] > 0,
            ),
        )

        for code, violated in checks:
            if violated:
                violations.append({
                    "code": code,
                    "event_id": event["event_id"],
                    "capacity": capacity,
                    "available_quantity": available,
                    "committed_quantity": committed,
                    "issued_tickets": issued,
                })

    return events, violations


def collect_counts(cursor) -> dict:
    cursor.execute("""
        SELECT
            (SELECT COUNT(*) FROM events) AS events,
            (SELECT COUNT(*) FROM reservations) AS reservations,
            (SELECT COUNT(*) FROM idempotency_keys)
                AS idempotency_keys,
            (SELECT COUNT(*) FROM payments) AS payments,
            (SELECT COUNT(*) FROM tickets) AS tickets
    """)

    return cursor.fetchone()


def collect_status_counts(cursor) -> dict:
    counts = dict.fromkeys(
        RESERVATION_STATUSES,
        0,
    )

    cursor.execute("""
        SELECT status, COUNT(*) AS count
        FROM reservations
        GROUP BY status
        ORDER BY status
    """)

    for row in cursor.fetchall():
        counts[row["status"]] = row["count"]

    return counts


def collect_cancel_reason_counts(cursor) -> dict:
    counts = dict.fromkeys(
        CANCEL_REASONS,
        0,
    )

    cursor.execute("""
        SELECT cancel_reason, COUNT(*) AS count
        FROM reservations
        WHERE status = 'CANCELLED'
          AND cancel_reason IS NOT NULL
        GROUP BY cancel_reason
        ORDER BY cancel_reason
    """)

    for row in cursor.fetchall():
        counts[row["cancel_reason"]] = row["count"]

    return counts


def collect_expired_pending(
    cursor,
    checked_at: datetime,
    grace_seconds: int,
    interval_seconds: int,
) -> list[dict]:
    threshold = checked_at - timedelta(
        seconds=grace_seconds + interval_seconds,
    )

    cursor.execute(
        """
        SELECT
            id::text AS reservation_id,
            event_id::text AS event_id,
            expires_at::text AS expires_at
        FROM reservations
        WHERE status = 'PENDING_PAYMENT'
          AND expires_at < %s
        ORDER BY expires_at, id
        """,
        (threshold,),
    )

    return cursor.fetchall()


def verify_invariants(
    scenario: str,
    *,
    grace_seconds: int = 10,
    interval_seconds: int = 5,
) -> dict:
    validate_parameters(
        grace_seconds,
        interval_seconds,
    )

    if scenario == "C":
        from ops.scenario_c.stabilization import verify_c
        return verify_c(grace_seconds, interval_seconds)

    with connect_database(scenario) as connection:
        with connection.cursor(
            row_factory=dict_row,
        ) as cursor:
            cursor.execute("""
                SET TRANSACTION ISOLATION LEVEL
                    REPEATABLE READ, READ ONLY
            """)

            cursor.execute(
                "SET LOCAL lock_timeout = '5s'"
            )

            cursor.execute(
                "SET LOCAL statement_timeout = '30s'"
            )

            cursor.execute(
                "SET LOCAL TIME ZONE 'UTC'"
            )

            cursor.execute("""
                SELECT clock_timestamp() AS checked_at
            """)

            checked_at = cursor.fetchone()["checked_at"]

            cursor.execute(
                EVENT_METRICS_SQL,
                (checked_at,),
            )

            events, violations = evaluate_events(
                cursor.fetchall()
            )

            for code, query in VIOLATION_QUERIES:
                cursor.execute(query)

                for row in cursor.fetchall():
                    violations.append({
                        "code": code,
                        **row,
                    })

            violations.extend(
                collect_idempotency_violations(cursor)
            )

            expired = collect_expired_pending(
                cursor,
                checked_at,
                grace_seconds,
                interval_seconds,
            )

            for row in expired:
                violations.append({
                    "code": "EXPIRED_PENDING",
                    **row,
                })

            counts = collect_counts(cursor)

            status_counts = collect_status_counts(
                cursor
            )

            cancel_reason_counts = (
                collect_cancel_reason_counts(cursor)
            )

    report = {
        "scenario": scenario,
        "checked_at": checked_at.isoformat(),
        "expiration_grace_seconds": grace_seconds,
        "expirer_interval_seconds": interval_seconds,
        "expiration_threshold_seconds": (
            grace_seconds + interval_seconds
        ),
        "overbooking": sum(
            event["overbooking"]
            for event in events
        ),
        "unsold_temporarily": sum(
            event["unsold_temporarily"]
            for event in events
        ),
        "drift": None,
        "expired_pending": len(expired),
        "status_counts": status_counts,
        "cancel_reason_counts": cancel_reason_counts,
        "counts": counts,
        "events": events,
        "violations": violations,
        "dlq_messages": None,
        "unroutable_messages": None,
    }

    if scenario == "B":
        from ops.redis_diagnostics import (
            collect_redis_diagnostics,
        )

        diagnostics = asyncio.run(
            collect_redis_diagnostics(events)
        )

        report["drift"] = diagnostics["drift"]

        violations.extend(
            diagnostics["violations"]
        )

        report["redis_diagnostics"] = diagnostics

    return report

def collect_idempotency_violations(cursor) -> list[dict]:
    violations = []

    cursor.execute("""
        SELECT
            k.key,
            k.request_hash,
            k.reservation_id,
            r.event_id,
            r.quantity
        FROM idempotency_keys k
        JOIN reservations r
            ON r.id = k.reservation_id
        ORDER BY k.reservation_id, k.key
    """)

    for row in cursor:
        reservation_id = row["reservation_id"]

        try:
            expected_id = generate_reservation_id(
                row["key"]
            )

        except ValueError:
            violations.append({
                "code": "INVALID_IDEMPOTENCY_KEY",
                "reservation_id": str(reservation_id),
            })

        else:
            if reservation_id != expected_id:
                violations.append({
                    "code": "IDEMPOTENCY_ID_MISMATCH",
                    "reservation_id": str(reservation_id),
                    "expected_reservation_id": str(
                        expected_id
                    ),
                })

        expected_hash = calculate_request_hash(
            row["event_id"],
            row["quantity"],
        )

        if row["request_hash"] != expected_hash:
            violations.append({
                "code": "IDEMPOTENCY_HASH_MISMATCH",
                "reservation_id": str(reservation_id),
                "actual_hash": row["request_hash"],
                "expected_hash": expected_hash,
            })

    return violations

def write_report(output: Path, content: str) -> None:
    output = output.resolve()

    temporary_path = None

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

            temporary.write(content)

        os.replace(temporary_path, output)

    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)

def main() -> int:
    parser = argparse.ArgumentParser(
        description="Verify experimental invariants.",
    )

    parser.add_argument(
        "--scenario",
        required=True,
        choices=SUPPORTED_SCENARIOS,
    )

    parser.add_argument(
        "--grace-seconds",
        type=int,
        default=10,
    )

    parser.add_argument(
        "--interval-seconds",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--output",
        type=Path,
    )

    args = parser.parse_args()

    try:
        report = verify_invariants(
            args.scenario,
            grace_seconds=args.grace_seconds,
            interval_seconds=args.interval_seconds,
        )

        content = json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        ) + "\n"

        if args.output is not None:
            write_report(args.output, content)

        print(content, end="")

    except (
        ValueError,
        OverflowError,
        OSError,
        psycopg.Error,
    ) as exc:
        print(
            f"Invariant verification failed: {exc}",
            file=sys.stderr,
        )

        return 2

    stabilization = report.get("stabilization_diagnostics")
    if stabilization is not None:
        if stabilization["status"] == "inconclusive":
            return 2
        return 0 if stabilization["status"] == "consistent" and not report["violations"] else 1

    diagnostics = report.get("redis_diagnostics")

    if (
        diagnostics is not None
        and diagnostics["status"] == "inconclusive"
    ):
        return 2

    if (
        diagnostics is not None
        and diagnostics["status"] != "consistent"
    ):
        return 1

    return 1 if report["violations"] else 0


if __name__ == "__main__":
    sys.exit(main())