"""Coordinated Redis recovery observations for scenarios B and C."""

import asyncio
import json
import time

from pathlib import Path
from uuid import UUID

from psycopg.rows import dict_row

from ops.common import connect_database, connect_redis

from ops.redis_diagnostics import (
    inspect_event,
    read_stock,
    try_acquire_exclusive,
    validate_run_id,
    inconclusive,
)

from .recovery import EventObservation


TRANSIENT_ISSUES = frozenset({
    "REDIS_DRIFT",
    "REDIS_LIVE_HOLDS",
    "REDIS_ORPHAN_HOLDS",
    "REDIS_PERSISTED_HOLDS",
    "REDIS_RECONCILIATION_PENDING",
    "REDIS_INVALID_METADATA",
    "REDIS_COUNTER_MISSING",
})

INTEGRITY_ISSUES = frozenset({
    "REDIS_INVALID_SQL_STOCK",
    "REDIS_INVALID_PERSISTENT_EVIDENCE",
})


def convert_observation(row):
    """Separate recovery conditions from persistent integrity evidence."""

    event_id = row["event_id"]
    status = row.get("status")

    if status == "inconclusive":
        return EventObservation(
            event_id,
            None,
            None,
            None,
            error=row.get("reason") or "inconclusive",
        )

    if status not in ("consistent", "not_stabilized"):
        raise ValueError("unknown Redis observation status")

    issues = row.get("violations")

    if not isinstance(issues, list):
        raise ValueError("missing Redis diagnostic issues")

    if any(not isinstance(code, str) for code in issues):
        raise ValueError("invalid diagnostic issue")

    integrity = tuple(sorted(
        set(issues) & INTEGRITY_ISSUES
    ))

    counts = [
        row.get("live_holds"),
        row.get("orphan_holds"),
        row.get("persisted_holds"),
    ]

    residual = (
        sum(counts[1:])
        if all(
            type(count) is int and count >= 0
            for count in counts
        )
        else None
    )

    # Live holds are not automatically orphaned holds.
    # Nevertheless, a sample with unresolved live holds
    # cannot certify complete stock recovery.

    if counts[0] is not None and counts[0] > 0:
        return EventObservation(
            event_id,
            row.get("drift"),
            row.get("metadata_healthy"),
            residual,
            violations=integrity,
            error="LIVE_HOLDS_PRESENT",
        )

    unknown = (
        set(issues)
        - TRANSIENT_ISSUES
        - INTEGRITY_ISSUES
    )

    metadata = row.get("metadata_healthy")

    if unknown or "REDIS_RECONCILIATION_PENDING" in issues:
        metadata = False

    if (
        status == "not_stabilized"
        and row.get("drift") == 0
        and metadata is True
        and residual == 0
        and not integrity
    ):
        metadata = False

    return EventObservation(
        event_id,
        row.get("drift"),
        metadata,
        residual,
        violations=integrity,
    )


class RedisRecoverySampler:
    """One coordinated observation per seeded event.

    No Redis correction, key deletion or reservation mutation.
    """

    def __init__(
        self,
        scenario,
        event_ids,
        evidence_path,
        *,
        expected_run_id,
        database_connect=connect_database,
        redis_connect=connect_redis,
        clock=time.monotonic,
    ):
        if scenario not in ("B", "C"):
            raise ValueError("Redis recovery requires B or C")

        self.scenario = scenario

        self.event_ids = tuple(
            str(UUID(str(event_id)))
            for event_id in event_ids
        )

        if (
            not self.event_ids
            or len(set(self.event_ids)) != len(self.event_ids)
        ):
            raise ValueError("invalid event inventory")

        self.expected_run_id = validate_run_id({
            "run_id": expected_run_id,
        })

        self.database_connect = database_connect
        self.redis_connect = redis_connect
        self.clock = clock

        self.evidence_path = Path(evidence_path)

        with self.evidence_path.open("x", encoding="utf-8"):
            pass

    async def _inspect(self, client, connection, event_id):
        with connection.transaction():
            with connection.cursor(
                row_factory=dict_row
            ) as cursor:

                cursor.execute(
                    "SET TRANSACTION ISOLATION LEVEL "
                    "READ COMMITTED, READ ONLY"
                )

                cursor.execute(
                    "SET LOCAL lock_timeout = '250ms'"
                )

                cursor.execute(
                    "SET LOCAL statement_timeout = '2000ms'"
                )

                eid = UUID(event_id)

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

                # inspect_event reacquires the same transaction
                # advisory lock, then validates both stores.

                event = {
                    "event_id": event_id,
                    "capacity": stock["capacity"],
                    "available_quantity":
                        stock["available_quantity"],
                }

                return await inspect_event(
                    client,
                    cursor,
                    event,
                    self.expected_run_id,
                    include_identity=True,
                )

    async def sample_async(self):
        kwargs = (
            {"database": "reservation"}
            if self.scenario == "C"
            else {}
        )

        rows = {}

        started = self.clock()

        async with self.redis_connect(self.scenario) as client:
            current_id = validate_run_id(
                await client.info("server")
            )

            if current_id != self.expected_run_id:
                raise RuntimeError("Redis identity changed")

            with self.database_connect(
                self.scenario, **kwargs
            ) as connection:

                for event_id in self.event_ids:
                    event_started = self.clock()

                    try:
                        row = await self._inspect(
                            client,
                            connection,
                            event_id,
                        )

                    except Exception as exc:
                        row = inconclusive(
                            event_id,
                            f"{type(exc).__name__}: {exc}",
                        )

                    row["observation_started_monotonic"] = (
                        event_started
                    )

                    row["observation_ended_monotonic"] = (
                        self.clock()
                    )

                    rows[event_id] = row

            final_id = validate_run_id(
                await client.info("server")
            )

            if final_id != current_id:
                for event_id in self.event_ids:
                    rows[event_id]["status"] = "inconclusive"
                    rows[event_id]["reason"] = (
                        "REDIS_SERVER_IDENTITY_CHANGED"
                    )

        evidence = {
            "scenario": self.scenario,
            "run_id": current_id,
            "final_run_id": final_id,
            "started_monotonic": started,
            "ended_monotonic": self.clock(),
            "observation_mode": "per_event_coordinated",
            "events": rows,
        }

        with self.evidence_path.open(
            "a", encoding="utf-8"
        ) as stream:
            stream.write(
                json.dumps(evidence, default=str)
                + "\n"
            )

        return {
            event_id: convert_observation(row)
            for event_id, row in rows.items()
        }

    def __call__(self):
        return asyncio.run(self.sample_async())
