from dataclasses import replace
from uuid import uuid4

import pytest

from shared.redis.types import (
    HoldSnapshot,
    StockSnapshot,
)
from shared.redis.reconciliation_policy import (
    HoldKind,
    ReconciliationAction as Action,
    ReservationEvidence,
    plan_reconciliation,
)


RUN_ID = "a" * 40
EVENT_ID = uuid4()
RESERVATION_ID = uuid4()
GENERATION = uuid4()
OWNER = uuid4()
REQUEST_HASH = "b" * 64

NOW = 1_800_000_000_000


def snapshot(**kwargs):
    base = StockSnapshot(
        event_id=EVENT_ID,
        run_id=RUN_ID,
        timestamp_ms=NOW,
        available="100",
        metadata_exists=True,
        stored_run_id=RUN_ID,
        generation=str(GENERATION),
        revision="0",
        dirty="0",
        holds=(),
        observation=(),
        fingerprint="c" * 40,
    )

    return replace(base, **kwargs)


def hold(
    *,
    age_ms=10_000,
    quantity=4,
    reservation_id=RESERVATION_ID,
    owner=OWNER,
):
    return HoldSnapshot(
        member=":".join((
            str(reservation_id),
            str(quantity),
            REQUEST_HASH,
            str(owner),
            str(GENERATION),
        )),
        score=str(NOW - age_ms),
    )


def persisted(**kwargs):
    base = ReservationEvidence(
        reservation_id=RESERVATION_ID,
        event_id=EVENT_ID,
        quantity=4,
        request_hash=REQUEST_HASH,
    )

    return replace(base, **kwargs)


def plan(
    state,
    *,
    postgres=100,
    evidence=None,
):
    return plan_reconciliation(
        state,
        capacity=100,
        postgres_available=postgres,
        evidence=evidence or {},
        hold_min_age_seconds=10,
    )


@pytest.mark.parametrize(
    "redis,postgres,action,drift",
    [
        ("100", 100, Action.CONSISTENT, 0),
        ("96", 100, Action.INCREASE, -4),
        ("100", 96, Action.DECREASE, 4),
        ("0", 0, Action.CONSISTENT, 0),
        ("0", 100, Action.INCREASE, -100),
        ("100", 0, Action.DECREASE, 100),
    ],
)
def test_stock_drift(
    redis,
    postgres,
    action,
    drift,
):
    result = plan(
        snapshot(available=redis),
        postgres=postgres,
    )

    assert result.action is action
    assert result.drift == drift


@pytest.mark.parametrize(
    "changes",
    [
        {"available": None},
        {"available": "invalid"},
        {"available": "-1"},
        {"available": "101"},
        {"available": "01"},
        {"metadata_exists": False},
        {"stored_run_id": "0" * 40},
        {"generation": None},
        {"generation": "invalid"},
        {"revision": None},
        {"revision": "-1"},
        {"revision": "9007199254740990"},
        {"dirty": "1"},
        {"dirty": None},
    ],
)
def test_recoverable_stock_state(changes):
    result = plan(snapshot(**changes))

    assert result.action is Action.RECOVER
    assert result.expected_available == 100


@pytest.mark.parametrize(
    "age_ms",
    [0, 1, 9999],
)
def test_live_hold_defers_publication(age_ms):
    state = snapshot(
        available="96",
        holds=(hold(age_ms=age_ms),),
    )

    result = plan(
        state,
        evidence={RESERVATION_ID: None},
    )

    assert result.action is Action.DEFER
    assert result.expected_available == 96
    assert result.live_quantity == 4
    assert result.drift == 0
    assert result.removable_holds == ()

    assert result.holds[0].kind is HoldKind.LIVE


@pytest.mark.parametrize(
    "age_ms",
    [10000, 10001, 60000],
)
def test_orphan_hold_becomes_candidate(age_ms):
    state = snapshot(
        available="96",
        holds=(hold(age_ms=age_ms),),
    )

    result = plan(
        state,
        evidence={RESERVATION_ID: None},
    )

    assert result.action is Action.INCREASE
    assert result.expected_available == 100
    assert result.live_quantity == 0
    assert len(result.removable_holds) == 1

    assert result.holds[0].kind is HoldKind.ORPHAN


@pytest.mark.parametrize(
    "age_ms",
    [0, 9999, 10000, 60000],
)
def test_persisted_hold_is_not_subtracted(age_ms):
    state = snapshot(
        available="96",
        holds=(hold(age_ms=age_ms),),
    )

    result = plan(
        state,
        postgres=96,
        evidence={
            RESERVATION_ID: persisted(),
        },
    )

    assert result.action is Action.CLEANUP
    assert result.expected_available == 96
    assert result.live_quantity == 0
    assert len(result.removable_holds) == 1

    assert result.holds[0].kind is HoldKind.PERSISTED


def test_cancelled_reservation_residual():
    state = snapshot(
        available="96",
        holds=(hold(),),
    )

    result = plan(
        state,
        postgres=100,
        evidence={
            RESERVATION_ID: persisted(),
        },
    )

    assert result.action is Action.INCREASE
    assert result.expected_available == 100


@pytest.mark.parametrize(
    "changes",
    [
        {"event_id": uuid4()},
        {"reservation_id": uuid4()},
        {"quantity": 5},
        {"request_hash": "d" * 64},
    ],
)
def test_incompatible_sql_evidence(changes):
    result = plan(
        snapshot(holds=(hold(),)),
        evidence={
            RESERVATION_ID: persisted(**changes),
        },
    )

    assert result.action is Action.INCONSISTENT
    assert result.expected_available is None


def test_missing_lookup_is_not_orphan_evidence():
    result = plan(
        snapshot(holds=(hold(),)),
    )

    assert result.action is Action.INCONSISTENT
    assert "Missing persistence lookup" in result.reason


@pytest.mark.parametrize(
    "raw",
    [
        HoldSnapshot("invalid", str(NOW)),
        hold(quantity=0),
        hold(quantity=101),
        replace(hold(), score="-1"),
        replace(hold(), score="1.5"),
        replace(hold(), score="invalid"),
        hold(age_ms=-1),
    ],
)
def test_invalid_hold(raw):
    result = plan(
        snapshot(holds=(raw,)),
        evidence={RESERVATION_ID: None},
    )

    assert result.action is Action.INCONSISTENT


def test_multiple_orphan_attempts():
    result = plan(
        snapshot(
            available="92",
            holds=(
                hold(),
                hold(owner=uuid4()),
            ),
        ),
        evidence={RESERVATION_ID: None},
    )

    assert result.action is Action.INCREASE
    assert result.expected_available == 100
    assert len(result.removable_holds) == 2


def test_live_holds_exceed_sql_stock():
    result = plan(
        snapshot(
            available="0",
            holds=(
                hold(age_ms=1000),
            ),
        ),
        postgres=2,
        evidence={RESERVATION_ID: None},
    )

    assert result.action is Action.INCONSISTENT


def test_mixed_hold_classification():
    live_id = uuid4()
    orphan_id = uuid4()

    state = snapshot(
        available="87",
        holds=(
            hold(
                reservation_id=live_id,
                quantity=5,
                age_ms=1000,
            ),
            hold(
                reservation_id=orphan_id,
                quantity=3,
                age_ms=15000,
            ),
            hold(
                age_ms=1000,
            ),
        ),
    )

    result = plan(
        state,
        postgres=95,
        evidence={
            live_id: None,
            orphan_id: None,
            RESERVATION_ID: persisted(),
        },
    )

    assert result.action is Action.DEFER
    assert result.expected_available == 90
    assert result.live_quantity == 5
    assert result.drift == -3

    assert len(result.removable_holds) == 2


def test_missing_counter_with_live_hold():
    result = plan(
        snapshot(
            available=None,
            holds=(
                hold(age_ms=1000),
            ),
        ),
        evidence={RESERVATION_ID: None},
    )

    assert result.action is Action.DEFER
    assert result.expected_available == 96


def test_missing_counter_with_orphan_hold():
    result = plan(
        snapshot(
            available=None,
            holds=(hold(),),
        ),
        evidence={RESERVATION_ID: None},
    )

    assert result.action is Action.RECOVER
    assert result.expected_available == 100


def test_marker_identity():
    result = plan(
        snapshot(
            available="96",
            holds=(hold(),),
        ),
        evidence={RESERVATION_ID: None},
    )

    parsed = result.removable_holds[0]

    assert parsed.expected_marker(EVENT_ID) == (
        f"{EVENT_ID}:4:{REQUEST_HASH}:"
        f"{OWNER}:{GENERATION}"
    )


@pytest.mark.parametrize(
    "postgres",
    [-1, 101, True, 1.5],
)
def test_invalid_postgres_availability(postgres):
    with pytest.raises(ValueError):
        plan(
            snapshot(),
            postgres=postgres,
        )


def test_duplicate_exact_member_rejected():
    raw = hold()

    result = plan(
        snapshot(holds=(raw, raw)),
        evidence={RESERVATION_ID: None},
    )

    assert result.action is Action.INCONSISTENT


def test_multiple_persisted_attempts():
    result = plan(
        snapshot(
            available="92",
            holds=(
                hold(),
                hold(owner=uuid4()),
            ),
        ),
        postgres=96,
        evidence={
            RESERVATION_ID: persisted(),
        },
    )

    assert result.action is Action.INCREASE
    assert result.expected_available == 96
    assert result.live_quantity == 0
    assert len(result.removable_holds) == 2


def test_multiple_attempts_with_live_hold():
    result = plan(
        snapshot(
            available="92",
            holds=(
                hold(),
                hold(
                    owner=uuid4(),
                    age_ms=1000,
                ),
            ),
        ),
        evidence={RESERVATION_ID: None},
    )

    assert result.action is Action.DEFER
    assert result.expected_available == 96
    assert result.live_quantity == 4


def test_multiple_incompatible_persisted_attempts():
    result = plan(
        snapshot(
            holds=(
                hold(),
                hold(
                    owner=uuid4(),
                    quantity=5,
                ),
            ),
        ),
        evidence={
            RESERVATION_ID: persisted(),
        },
    )

    assert result.action is Action.INCONSISTENT


def test_recovery_signature_ignores_time_and_observation():
    from shared.redis.reconciliation_policy import (
        recovery_signature,
    )

    first = snapshot(available="96")

    second = replace(
        first,
        timestamp_ms=NOW + 10000,
        observation=(("count", "1"),),
        fingerprint="d" * 40,
    )

    assert recovery_signature(
        first,
        plan(first),
        capacity=100,
    ) == recovery_signature(
        second,
        plan(second),
        capacity=100,
    )


def test_recovery_signature_changes_with_sql():
    from shared.redis.reconciliation_policy import (
        recovery_signature,
    )

    state = snapshot(available="90")

    assert recovery_signature(
        state,
        plan(state, postgres=100),
        capacity=100,
    ) != recovery_signature(
        state,
        plan(state, postgres=96),
        capacity=100,
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"available": "95"},
        {"revision": "1"},
        {"generation": str(uuid4())},
        {"dirty": "1"},
    ],
)
def test_recovery_signature_changes_with_redis(changes):
    from shared.redis.reconciliation_policy import (
        recovery_signature,
    )

    first = snapshot(available="96")

    second = replace(first, **changes)

    assert recovery_signature(
        first,
        plan(first),
        capacity=100,
    ) != recovery_signature(
        second,
        plan(second),
        capacity=100,
    )
