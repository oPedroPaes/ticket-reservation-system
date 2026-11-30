from dataclasses import replace
from uuid import uuid4

import pytest

from ops.redis_diagnostics import (
    Observation,
    aggregate_results,
    evaluate_observation,
    inconclusive,
    same_observation,
)

from shared.idempotency.reservation_id import (
    calculate_request_hash,
)

from shared.redis.reconciliation_policy import (
    ReservationEvidence,
)

from shared.redis.types import (
    HoldSnapshot,
    StockSnapshot,
)


EVENT_ID = uuid4()
GENERATION = uuid4()
RUN_ID = "a" * 40
TIMESTAMP_MS = 1_000_000


def observation(
    available="90",
    *,
    holds=(),
    dirty="0",
):
    return Observation(
        snapshot=StockSnapshot(
            event_id=EVENT_ID,
            run_id=RUN_ID,
            timestamp_ms=TIMESTAMP_MS,
            available=available,
            metadata_exists=True,
            stored_run_id=RUN_ID,
            generation=str(GENERATION),
            revision="0",
            dirty=dirty,
            holds=holds,
            observation=(),
            fingerprint="b" * 40,
        ),
        issues=(),
        busy=False,
        holds_readable=True,
    )


def evaluate(obs, evidence=None):
    return evaluate_observation(
        obs,
        capacity=100,
        postgres_available=90,
        evidence=evidence or {},
    )


def make_hold(age_ms):
    reservation_id = uuid4()

    request_hash = calculate_request_hash(
        EVENT_ID,
        2,
    )

    member = ":".join((
        str(reservation_id),
        "2",
        request_hash,
        str(uuid4()),
        str(GENERATION),
    ))

    hold = HoldSnapshot(
        member=member,
        score=str(TIMESTAMP_MS - age_ms),
    )

    evidence = ReservationEvidence(
        reservation_id=reservation_id,
        event_id=EVENT_ID,
        quantity=2,
        request_hash=request_hash,
    )

    return hold, evidence


@pytest.mark.parametrize(
    "drift",
    [-3, 0, 3],
)
def test_drift(drift):
    result = evaluate(
        observation(str(90 + drift))
    )

    assert result["drift"] == drift
    assert result["absolute_drift"] == abs(drift)

    if drift:
        assert "REDIS_DRIFT" in result["violations"]

    else:
        assert result["status"] == "consistent"
        assert result["violations"] == []


@pytest.mark.parametrize(
    "kind",
    ["live", "orphan", "persisted"],
)
def test_hold_classification(kind):
    hold, evidence = make_hold(
        age_ms=(
            500 if kind == "live" else 10_000
        )
    )

    result = evaluate(
        observation(
            "88" if kind == "live" else "90",
            holds=(hold,),
        ),
        evidence={
            evidence.reservation_id: (
                evidence if kind == "persisted"
                else None
            )
        },
    )

    assert result["drift"] == 0

    assert result["status"] == "not_stabilized"

    assert result[f"{kind}_holds"] == 1

    assert result["expected_available"] == (
        88 if kind == "live" else 90
    )

    assert (
        f"REDIS_{kind.upper()}_HOLDS"
        in result["violations"]
    )


@pytest.mark.parametrize(
    "available",
    [None, "", "-1", "01", "abc"],
)
def test_invalid_counter(available):
    result = evaluate(
        observation(available)
    )

    assert result["drift"] is None

    assert result["status"] == "not_stabilized"


def test_metadata_invalid_even_with_live_hold():
    hold, evidence = make_hold(age_ms=100)

    result = evaluate(
        observation(
            "88",
            holds=(hold,),
            dirty="1",
        ),
        evidence={
            evidence.reservation_id: None,
        },
    )

    assert result["drift"] == 0
    assert result["metadata_healthy"] is False

    assert (
        "REDIS_INVALID_METADATA"
        in result["violations"]
    )

    assert result["live_holds"] == 1
    assert result["reconciliation_action"] == "defer"


def test_malformed_hold():
    result = evaluate(
        observation(
            holds=(
                HoldSnapshot(
                    member="malformed",
                    score="100",
                ),
            ),
        )
    )

    assert result["drift"] is None

    assert (
        "REDIS_INCONSISTENT_EVIDENCE"
        in result["violations"]
    )


def test_missing_persistence_lookup():
    hold, _ = make_hold(age_ms=100)

    result = evaluate(
        observation(holds=(hold,))
    )

    assert result["drift"] is None

    assert (
        "REDIS_INCONSISTENT_EVIDENCE"
        in result["violations"]
    )


def test_snapshot_comparison():
    first = observation()

    later = replace(
        first,
        snapshot=replace(
            first.snapshot,
            timestamp_ms=TIMESTAMP_MS + 100,
        ),
    )

    assert same_observation(first, later)

    changed = replace(
        later,
        snapshot=replace(
            later.snapshot,
            revision="1",
        ),
    )

    assert not same_observation(first, changed)

    assert not same_observation(
        first,
        replace(later, busy=True),
    )

    assert not same_observation(later, first)


def aggregate(results, errors=None, unknown=None):
    return aggregate_results(
        results,
        operational_errors=errors or [],
        unknown_keys=unknown or set(),
        run_id=RUN_ID,
    )


def test_absolute_aggregation():
    positive = evaluate(observation("93"))
    negative = evaluate(observation("87"))

    negative["event_id"] = str(uuid4())

    result = aggregate(
        [positive, negative]
    )

    assert result["drift"] == 6
    assert result["drift_positive"] == 3
    assert result["drift_negative"] == 3
    assert result["drift_complete"] is True


@pytest.mark.parametrize(
    "failure",
    ["missing", "busy", "unknown"],
)
def test_incomplete_aggregation(failure):
    rows = [evaluate(observation("93"))]
    unknown = set()

    if failure == "missing":
        rows.append(
            evaluate(observation(None))
        )

    elif failure == "busy":
        rows.append(
            inconclusive(
                uuid4(),
                "POSTGRES_EVENT_LOCK_BUSY",
            )
        )

    else:
        unknown.add("holds:unknown")

    result = aggregate(
        rows,
        unknown=unknown,
    )

    assert result["drift"] is None
    assert result["drift_positive"] is None
    assert result["drift_negative"] is None
    assert result["drift_complete"] is False


def test_empty_environment():
    result = aggregate([])

    assert result["drift"] == 0
    assert result["status"] == "consistent"


def test_empty_environment_redis_unavailable():
    result = aggregate(
        [],
        errors=["Redis unavailable"],
    )

    assert result["drift"] is None
    assert result["status"] == "inconclusive"
