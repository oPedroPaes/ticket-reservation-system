from uuid import uuid4

import pytest

from tests.experiment.collectors.redis_recovery import (
    RedisRecoverySampler,
    convert_observation,
)


def row(**kw):
    return {
        "event_id": "e1",
        "status": "consistent",
        "reason": None,
        "drift": 0,
        "metadata_healthy": True,
        "live_holds": 0,
        "orphan_holds": 0,
        "persisted_holds": 0,
        "violations": [],
        **kw,
    }


def test_consistent_diagnostic():
    result = convert_observation(row())

    assert result.conclusive
    assert result.consistent
    assert result.residual_holds == 0


def test_drift_is_recoverable_condition():
    result = convert_observation(row(
        status="not_stabilized",
        drift=-3,
        violations=["REDIS_DRIFT"],
    ))

    assert result.conclusive
    assert not result.consistent
    assert result.violations == ()


def test_residual_holds_not_permanent_violation():
    result = convert_observation(row(
        status="not_stabilized",
        orphan_holds=2,
        persisted_holds=1,
        violations=[
            "REDIS_ORPHAN_HOLDS",
            "REDIS_PERSISTED_HOLDS",
        ],
    ))

    assert result.conclusive
    assert result.residual_holds == 3
    assert not result.consistent
    assert result.violations == ()


def test_live_hold_not_misclassified_as_orphan():
    result = convert_observation(row(
        status="not_stabilized",
        live_holds=1,
        violations=["REDIS_LIVE_HOLDS"],
    ))

    assert result.residual_holds == 0
    assert not result.conclusive
    assert not result.consistent
    assert not result.violations


@pytest.mark.parametrize("reason", [
    "POSTGRES_EVENT_LOCK_BUSY",
    "CROSS_STORE_OBSERVATION_CHANGED",
    "REDIS_SERVER_IDENTITY_CHANGED",
])
def test_inconclusive_diagnostic(reason):
    result = convert_observation(row(
        status="inconclusive",
        reason=reason,
    ))

    assert result.drift is None
    assert result.error == reason
    assert not result.conclusive


@pytest.mark.parametrize("field", [
    "live_holds",
    "orphan_holds",
    "persisted_holds",
])
def test_missing_hold_evidence(field):
    result = convert_observation(
        row(**{field: None})
    )

    assert not result.consistent
    assert result.residual_holds is None


@pytest.mark.parametrize("code", [
    "REDIS_RECONCILIATION_PENDING",
    "REDIS_COUNTER_HAS_TTL",
    "REDIS_HOLDS_WRONG_TYPE",
    "UNKNOWN_DIAGNOSTIC",
])
def test_unresolved_issue_prevents_recovery(code):
    result = convert_observation(row(
        status="not_stabilized",
        violations=[code],
    ))

    assert not result.consistent


@pytest.mark.parametrize("code", [
    "REDIS_INVALID_SQL_STOCK",
    "REDIS_INVALID_PERSISTENT_EVIDENCE",
])
def test_integrity_evidence_preserved(code):
    result = convert_observation(row(
        status="not_stabilized",
        drift=None,
        violations=[code],
    ))

    assert result.violations == (code,)
    assert not result.consistent


def test_missing_counter_not_zero_drift():
    result = convert_observation(row(
        status="not_stabilized",
        drift=None,
        violations=["REDIS_COUNTER_MISSING"],
    ))

    assert not result.conclusive
    assert result.drift is None


def test_invalid_metadata_blocks_convergence():
    result = convert_observation(row(
        status="not_stabilized",
        metadata_healthy=False,
        violations=["REDIS_INVALID_METADATA"],
    ))

    assert not result.consistent


def test_contradictory_status_is_not_consistency():
    result = convert_observation(row(
        status="not_stabilized",
    ))

    assert not result.consistent


def test_unknown_status_rejected():
    with pytest.raises(ValueError, match="status"):
        convert_observation(row(status="unknown"))


def test_invalid_issue_structure_rejected():
    with pytest.raises(ValueError, match="issues"):
        convert_observation(row(violations=None))


def test_a_does_not_use_redis_observer(tmp_path):
    with pytest.raises(ValueError, match="B or C"):
        RedisRecoverySampler(
            "A",
            [uuid4()],
            tmp_path / "evidence.jsonl",
            expected_run_id="a" * 40,
        )


def test_duplicate_event_ids_rejected(tmp_path):
    event_id = uuid4()

    with pytest.raises(ValueError, match="inventory"):
        RedisRecoverySampler(
            "B",
            [event_id, event_id],
            tmp_path / "evidence.jsonl",
            expected_run_id="a" * 40,
        )


def test_raw_evidence_cannot_be_overwritten(tmp_path):
    path = tmp_path / "evidence.jsonl"
    path.write_text("original")

    with pytest.raises(FileExistsError):
        RedisRecoverySampler(
            "C",
            [uuid4()],
            path,
            expected_run_id="a" * 40,
        )

    assert path.read_text() == "original"
