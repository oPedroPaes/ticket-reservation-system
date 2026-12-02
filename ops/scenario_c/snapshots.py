"""Read-only local snapshots and deterministic identity fingerprints."""
import hashlib
import json
from psycopg.rows import dict_row
from ops.scenario_c.config import ROLES, TABLES


def collect(env):
    result = {}
    checked_at = None
    for role in ROLES:
        with env.database(role) as conn:
            with conn.transaction(), conn.cursor(row_factory=dict_row) as cursor:
                cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                cursor.execute("SET LOCAL TIME ZONE 'UTC'")
                cursor.execute("SELECT clock_timestamp() AS checked_at")
                when = cursor.fetchone()["checked_at"]
                if role == "reservation":
                    checked_at = when
                tables = TABLES[role] + (("test_payment_fault",) if role == "payment" else ())
                result[role] = {}
                for table in tables:
                    key = {"idempotency_keys": "key", "outbox_events": "message_id",
                           "processed_events": "message_id", "cancelled_reservations": "reservation_id"}.get(table, "id")
                    cursor.execute(f"SELECT * FROM public.{table} ORDER BY {key}")
                    result[role][table] = cursor.fetchall()
    return checked_at, result


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     default=str, ensure_ascii=False).encode("utf-8")).hexdigest()


def redis_fingerprint(report):
    # Collection timestamps are deliberately excluded; generation, revision,
    # raw observation fingerprint and all diagnostics remain significant.
    return fingerprint({**report, "events": [
        {key: value for key, value in row.items() if key != "timestamp_ms"}
        for row in report["events"]]})
