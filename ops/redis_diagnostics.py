# Diagnóstico operacional Redis/PostgreSQL sem correção de estoque.

from dataclasses import dataclass, replace
from hashlib import sha1
from json import dumps
from uuid import UUID

import psycopg
from psycopg.rows import dict_row
from redis.exceptions import RedisError, ResponseError

from ops.common import connect_database, connect_redis

from shared.idempotency.reservation_id import calculate_request_hash
from shared.postgres.stock_coordination import STOCK_LOCK_NAMESPACE

from shared.redis.keys import (
    available_key,
    metadata_key,
    holds_key,
    rebuilding_key,
    reconciling_key,
    reconcile_observation_key,
)

from shared.redis.reconciliation_policy import (
    HoldKind,
    ReconciliationAction,
    ReconciliationPolicyError,
    ReservationEvidence,
    healthy_metadata,
    parse_hold,
    plan_reconciliation,
)

from shared.redis.types import HoldSnapshot, StockSnapshot


HOLD_MIN_AGE_SECONDS = 10


class DiagnosticError(RuntimeError):
    """Operational observation could not be completed."""


class EvidenceError(ValueError):
    """Persistent reservation evidence is inconsistent."""


@dataclass(frozen=True, slots=True)
class Observation:
    snapshot: StockSnapshot
    issues: tuple[str, ...]
    busy: bool
    holds_readable: bool


def validate_run_id(info):
    run_id = info.get("run_id")

    if (
        not isinstance(run_id, str)
        or len(run_id) != 40
        or any(c not in "0123456789abcdef" for c in run_id)
    ):
        raise DiagnosticError("Invalid Redis server identity.")

    return run_id


def read_value(value, issues, code, fallback):
    if isinstance(value, ResponseError):
        if not str(value).startswith("WRONGTYPE"):
            raise value

        issues.append(code)
        return fallback

    if isinstance(value, BaseException):
        raise value

    return value


async def read_observation(client, event_id):
    async with client.pipeline(transaction=True) as pipe:
        pipe.info("server")
        pipe.time()

        pipe.get(available_key(event_id))
        pipe.hgetall(metadata_key(event_id))

        pipe.zrange(
            holds_key(event_id),
            0,
            -1,
            withscores=True,
            score_cast_func=str,
        )

        pipe.exists(rebuilding_key(event_id))
        pipe.exists(reconciling_key(event_id))

        pipe.hgetall(
            reconcile_observation_key(event_id)
        )

        pipe.ttl(available_key(event_id))
        pipe.ttl(metadata_key(event_id))

        (
            info,
            timestamp,
            raw_available,
            raw_metadata,
            raw_holds,
            rebuilding,
            reconciling,
            raw_observation,
            available_ttl,
            metadata_ttl,
        ) = await pipe.execute(
            raise_on_error=False
        )

    for value in (
        info,
        timestamp,
        rebuilding,
        reconciling,
        available_ttl,
        metadata_ttl,
    ):
        if isinstance(value, BaseException):
            raise value

    issues = []

    available = read_value(
        raw_available,
        issues,
        "REDIS_COUNTER_WRONG_TYPE",
        None,
    )

    metadata = read_value(
        raw_metadata,
        issues,
        "REDIS_METADATA_WRONG_TYPE",
        {},
    )

    holds = read_value(
        raw_holds,
        issues,
        "REDIS_HOLDS_WRONG_TYPE",
        [],
    )

    observation = read_value(
        raw_observation,
        issues,
        "REDIS_OBSERVATION_WRONG_TYPE",
        {},
    )

    if available_ttl >= 0:
        issues.append("REDIS_COUNTER_HAS_TTL")

    if metadata_ttl >= 0:
        issues.append("REDIS_METADATA_HAS_TTL")

    run_id = validate_run_id(info)

    seconds, microseconds = timestamp

    timestamp_ms = (
        seconds * 1000 + microseconds // 1000
    )

    if timestamp_ms <= 0:
        raise DiagnosticError("Invalid Redis timestamp.")

    # Fingerprint local e passivo.
    # Não é utilizado como autorização de escrita.
    payload = {
        "run_id": run_id,
        "available": available,
        "metadata": metadata,
        "holds": holds,
        "rebuilding": rebuilding,
        "reconciling": reconciling,
        "observation": observation,
        "issues": issues,
    }

    fingerprint = sha1(
        dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()

    snapshot = StockSnapshot(
        event_id=event_id,
        run_id=run_id,
        timestamp_ms=timestamp_ms,
        available=available,
        metadata_exists=(
            bool(metadata)
            or isinstance(raw_metadata, ResponseError)
        ),
        stored_run_id=metadata.get("run_id"),
        generation=metadata.get("generation"),
        revision=metadata.get("revision"),
        dirty=metadata.get("dirty"),
        holds=tuple(
            HoldSnapshot(member=member, score=score)
            for member, score in holds
        ),
        observation=tuple(
            sorted(observation.items())
        ),
        fingerprint=fingerprint,
    )

    return Observation(
        snapshot=snapshot,
        issues=tuple(issues),
        busy=bool(rebuilding or reconciling),
        holds_readable=not isinstance(
            raw_holds, ResponseError
        ),
    )


def same_observation(first, second):
    return (
        second.snapshot.timestamp_ms
        >= first.snapshot.timestamp_ms
        and replace(
            first.snapshot,
            timestamp_ms=0,
        ) == replace(
            second.snapshot,
            timestamp_ms=0,
        )
        and first.issues == second.issues
        and first.busy == second.busy
        and first.holds_readable == second.holds_readable
    )


def try_acquire_exclusive(cursor, event_id):
    cursor.execute(
        """
        SELECT pg_try_advisory_xact_lock(
            CAST(%s AS integer),
            hashtext(%s)
        ) AS acquired
        """,
        (
            STOCK_LOCK_NAMESPACE,
            str(event_id),
        ),
    )

    return cursor.fetchone()["acquired"]


def read_stock(cursor, event_id):
    cursor.execute(
        """
        SELECT capacity, available_quantity
        FROM events
        WHERE id = %s
        """,
        (event_id,),
    )

    return cursor.fetchone()


def read_evidence(cursor, reservation_ids):
    ids = sorted(set(reservation_ids))

    evidence = {
        reservation_id: None
        for reservation_id in ids
    }

    for offset in range(0, len(ids), 1000):
        batch = ids[offset:offset + 1000]

        cursor.execute(
            """
            SELECT
                r.id AS reservation_id,
                r.event_id,
                r.quantity,
                i.request_hash
            FROM reservations r
            LEFT JOIN idempotency_keys i
                ON i.reservation_id = r.id
            WHERE r.id = ANY(%s::uuid[])
            """,
            (batch,),
        )

        for row in cursor.fetchall():
            reservation_id = row["reservation_id"]

            if evidence[reservation_id] is not None:
                raise EvidenceError(
                    "Multiple idempotency records."
                )

            expected_hash = calculate_request_hash(
                row["event_id"],
                row["quantity"],
            )

            if row["request_hash"] != expected_hash:
                raise EvidenceError(
                    "Persistent request hash is inconsistent."
                )

            evidence[reservation_id] = ReservationEvidence(
                reservation_id=reservation_id,
                event_id=row["event_id"],
                quantity=row["quantity"],
                request_hash=row["request_hash"],
            )

    return evidence


def empty_result(event_id):
    return {
        "event_id": str(event_id),
        "status": None,
        "reason": None,
        "timestamp_ms": None,
        "postgres_available": None,
        "redis_available": None,
        "expected_available": None,
        "metadata_healthy": None,
        "drift": None,
        "absolute_drift": None,
        "live_holds": None,
        "live_quantity": None,
        "orphan_holds": None,
        "persisted_holds": None,
        "reconciliation_action": None,
        "violations": [],
    }


def inconclusive(event_id, reason):
    result = empty_result(event_id)

    result["status"] = "inconclusive"
    result["reason"] = reason

    return result


def evaluate_observation(
    observation,
    *,
    capacity,
    postgres_available,
    evidence,
):
    snapshot = observation.snapshot
    result = empty_result(snapshot.event_id)

    result["timestamp_ms"] = snapshot.timestamp_ms
    result["postgres_available"] = postgres_available

    if observation.busy:
        result["status"] = "inconclusive"
        result["reason"] = "REDIS_EVENT_COORDINATION_ACTIVE"
        return result

    issues = list(observation.issues)

    metadata_ok = (
        healthy_metadata(snapshot)
        and "REDIS_METADATA_HAS_TTL" not in issues
    )

    result["metadata_healthy"] = metadata_ok

    if not metadata_ok:
        issues.append("REDIS_INVALID_METADATA")

    if snapshot.available is None:
        issues.append(
            "REDIS_COUNTER_MISSING"
            if "REDIS_COUNTER_WRONG_TYPE" not in issues
            else "REDIS_INVALID_COUNTER"
        )

    if observation.holds_readable:
        try:
            plan = plan_reconciliation(
                snapshot,
                capacity=capacity,
                postgres_available=postgres_available,
                evidence=evidence,
                hold_min_age_seconds=HOLD_MIN_AGE_SECONDS,
            )

        except ValueError as exc:
            issues.append("REDIS_INVALID_SQL_STOCK")
            result["reason"] = str(exc)

        else:
            result["reconciliation_action"] = (
                plan.action.value
            )

            result["redis_available"] = (
                plan.redis_available
            )

            result["expected_available"] = (
                plan.expected_available
            )

            result["drift"] = plan.drift

            if plan.drift is not None:
                result["absolute_drift"] = abs(
                    plan.drift
                )

            if (
                snapshot.available is not None
                and plan.redis_available is None
            ):
                issues.append("REDIS_INVALID_COUNTER")

            if (
                plan.redis_available is not None
                and plan.redis_available > capacity
            ):
                issues.append("REDIS_CAPACITY_EXCEEDED")

            if (
                plan.action
                is ReconciliationAction.INCONSISTENT
            ):
                issues.append("REDIS_INCONSISTENT_EVIDENCE")
                result["reason"] = plan.reason

            if plan.expected_available is not None:
                counts = {
                    kind: sum(
                        item.kind is kind
                        for item in plan.holds
                    )
                    for kind in HoldKind
                }

                result["live_holds"] = counts[HoldKind.LIVE]
                result["live_quantity"] = plan.live_quantity
                result["orphan_holds"] = counts[HoldKind.ORPHAN]
                result["persisted_holds"] = counts[HoldKind.PERSISTED]

                if counts[HoldKind.LIVE]:
                    issues.append("REDIS_LIVE_HOLDS")

                if counts[HoldKind.ORPHAN]:
                    issues.append("REDIS_ORPHAN_HOLDS")

                if counts[HoldKind.PERSISTED]:
                    issues.append("REDIS_PERSISTED_HOLDS")

            if plan.drift not in (None, 0):
                issues.append("REDIS_DRIFT")

    if snapshot.observation:
        issues.append("REDIS_RECONCILIATION_PENDING")

    result["violations"] = sorted(set(issues))

    result["status"] = (
        "not_stabilized"
        if issues
        else "consistent"
    )

    return result


async def inspect_event(
    client,
    cursor,
    event,
    expected_run_id,
    *,
    include_identity=False,
):
    event_id = UUID(event["event_id"])

    if not try_acquire_exclusive(cursor, event_id):
        return inconclusive(
            event_id,
            "POSTGRES_EVENT_LOCK_BUSY",
        )

    stock = read_stock(cursor, event_id)

    if stock is None:
        return inconclusive(
            event_id,
            "POSTGRES_EVENT_DISAPPEARED",
        )

    if (
        stock["capacity"] != event["capacity"]
        or stock["available_quantity"]
        != event["available_quantity"]
    ):
        return inconclusive(
            event_id,
            "POSTGRES_STOCK_CHANGED_SINCE_SQL_SNAPSHOT",
        )

    first = await read_observation(
        client,
        event_id,
    )

    if (
        first.busy
        or first.snapshot.run_id != expected_run_id
    ):
        return inconclusive(
            event_id,
            "REDIS_COORDINATION_OR_SERVER_CHANGED",
        )

    # Holds malformados serão rejeitados pela política.
    # Não interpretar falha de parsing como reserva ausente.
    reservation_ids = []

    for raw in first.snapshot.holds:
        try:
            hold = parse_hold(raw)

        except ReconciliationPolicyError:
            continue

        reservation_ids.append(
            hold.reservation_id
        )

    evidence_error = None

    try:
        evidence = read_evidence(
            cursor,
            reservation_ids,
        )

    except ValueError as exc:
        evidence = {}
        evidence_error = str(exc)

    second = await read_observation(
        client,
        event_id,
    )

    if (
        second.busy
        or not same_observation(first, second)
        or second.snapshot.run_id != expected_run_id
        or read_stock(cursor, event_id) != stock
    ):
        return inconclusive(
            event_id,
            "CROSS_STORE_OBSERVATION_CHANGED",
        )

    if evidence_error is not None:
        result = empty_result(event_id)

        result["status"] = "not_stabilized"
        result["reason"] = evidence_error

        result["timestamp_ms"] = (
            second.snapshot.timestamp_ms
        )

        result["postgres_available"] = (
            stock["available_quantity"]
        )

        result["violations"] = [
            "REDIS_INVALID_PERSISTENT_EVIDENCE"
        ]

        return result

    result = evaluate_observation(
        second,
        capacity=stock["capacity"],
        postgres_available=stock["available_quantity"],
        evidence=evidence,
    )
    if include_identity:
        result["observation_fingerprint"] = second.snapshot.fingerprint
        result["generation"] = second.snapshot.generation
        result["revision"] = second.snapshot.revision
    return result


def event_keys(event_id):
    return {
        available_key(event_id),
        metadata_key(event_id),
        holds_key(event_id),
        rebuilding_key(event_id),
        reconciling_key(event_id),
        reconcile_observation_key(event_id),
    }


def is_event_key(key):
    return (
        key.startswith((
            "holds:",
            "rebuilding:",
            "reconciling:",
            "reconcile_observation:",
        ))
        or (
            key.startswith("event:")
            and key.endswith((":available", ":meta"))
        )
    )


def read_event_ids(connection):
    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                "SET TRANSACTION READ ONLY"
            )

            cursor.execute(
                "SELECT id::text FROM events"
            )

            return {
                row[0] for row in cursor.fetchall()
            }


def aggregate_results(
    results,
    *,
    operational_errors,
    unknown_keys,
    run_id,
):
    complete = (
        not operational_errors
        and not unknown_keys
        and all(
            row["status"] != "inconclusive"
            and row["drift"] is not None
            for row in results
        )
    )

    drifts = [
        row["drift"]
        for row in results
        if row["drift"] is not None
    ]

    violations = [
        {
            "code": code,
            "event_id": row["event_id"],
        }
        for row in results
        for code in row["violations"]
    ]

    if unknown_keys:
        violations.append({
            "code": "REDIS_UNKNOWN_EVENT_KEYS",
            "keys": sorted(unknown_keys),
        })

    inconclusive_events = [
        {
            "event_id": row["event_id"],
            "reason": row["reason"],
        }
        for row in results
        if row["status"] == "inconclusive"
    ]

    return {
        "run_id": run_id,
        "hold_min_age_seconds": HOLD_MIN_AGE_SECONDS,
        "observation_mode": "per_event_coordinated",
        "status": (
            "inconclusive"
            if operational_errors or inconclusive_events
            else "not_stabilized"
            if violations or not complete
            else "consistent"
        ),
        "drift_complete": complete,
        "drift": (
            sum(abs(value) for value in drifts)
            if complete else None
        ),
        "drift_positive": (
            sum(max(0, value) for value in drifts)
            if complete else None
        ),
        "drift_negative": (
            sum(max(0, -value) for value in drifts)
            if complete else None
        ),
        "observed_events": sum(
            row["status"] != "inconclusive"
            for row in results
        ),
        "calculable_events": len(drifts),
        "total_events": len(results),
        "operational_errors": operational_errors,
        "inconclusive_events": inconclusive_events,
        "unknown_event_keys": sorted(unknown_keys),
        "events": results,
        "violations": violations,
    }


async def collect_redis_diagnostics(events, *, scenario="B"):
    if scenario not in ("B", "C"):
        raise ValueError("Redis diagnostics require B or C")
    results = []
    operational_errors = []
    unknown_keys = set()
    run_id = None

    expected_ids = {
        event["event_id"] for event in events
    }

    expected_keys = set()

    for event_id in expected_ids:
        expected_keys.update(
            event_keys(UUID(event_id))
        )

    try:
        async with connect_redis(scenario) as client:
            if await client.ping() is not True:
                raise DiagnosticError(
                    "Unexpected Redis PING response."
                )

            run_id = validate_run_id(
                await client.info("server")
            )

            with (
                connect_database("C", database="reservation")
                if scenario == "C" else connect_database("B")
            ) as connection:
                for event in events:
                    with connection.transaction():
                        with connection.cursor(
                            row_factory=dict_row,
                        ) as cursor:
                            cursor.execute("""
                                SET TRANSACTION ISOLATION LEVEL
                                    READ COMMITTED, READ ONLY
                            """)

                            cursor.execute(
                                "SET LOCAL lock_timeout = '5s'"
                            )

                            cursor.execute(
                                "SET LOCAL statement_timeout = '30s'"
                            )

                            result = await inspect_event(
                                client,
                                cursor,
                                event,
                                run_id,
                                **({"include_identity": True} if scenario == "C" else {}),
                            )

                    results.append(result)

                before = read_event_ids(connection)

                candidates = set()

                async for key in client.scan_iter():
                    if (
                        is_event_key(key)
                        and key not in expected_keys
                    ):
                        candidates.add(key)

                after = read_event_ids(connection)

                if before != expected_ids or after != expected_ids:
                    operational_errors.append(
                        "POSTGRES_EVENT_SET_CHANGED"
                    )

                else:
                    unknown_keys = candidates

                final_run_id = validate_run_id(
                    await client.info("server")
                )

                if final_run_id != run_id:
                    operational_errors.append(
                        "REDIS_SERVER_IDENTITY_CHANGED"
                    )

    except (
        RedisError,
        psycopg.Error,
        OSError,
        UnicodeError,
        DiagnosticError,
    ) as exc:
        operational_errors.append(
            f"{type(exc).__name__}: {exc}"
        )

    observed_ids = {
        row["event_id"] for row in results
    }

    for event in events:
        if event["event_id"] not in observed_ids:
            results.append(
                inconclusive(
                    event["event_id"],
                    "DIAGNOSTIC_INTERRUPTED",
                )
            )

    return aggregate_results(
        results,
        operational_errors=operational_errors,
        unknown_keys=unknown_keys,
        run_id=run_id,
    )
