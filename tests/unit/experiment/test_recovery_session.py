import json
import threading

import pytest

from tests.experiment.collectors.recovery import (
    RecoveryResult,
)

from tests.experiment.collectors.recovery_session import (
    RecoverySession,
)


def result(state="converged"):
    return RecoveryResult(
        state=state,
        threshold_s=30,
        observation_deadline_s=45,
        first_consistent_s=19,
        confirmed_s=20,
        within_threshold=True,
        samples=10,
        conclusive_samples=8,
        inconclusive_samples=2,
        violations_seen=(),
    )


def make(tmp_path, observer=None):
    return RecoverySession(
        "B",
        ["event"],
        tmp_path,
        sampler_factory=lambda *a, **kw: None,
        observer=observer or (
            lambda *a, **kw: result()
        ),
        clock=lambda: 110.0,
    )


def test_recovery_runs_in_independent_thread(tmp_path):
    entered = threading.Event()
    release = threading.Event()

    def observe(*args, **kwargs):
        entered.set()
        assert release.wait(timeout=2)
        return result()

    session = make(tmp_path, observe)

    session.on_restore_requested(100)
    session.on_redis_ready(105, "a" * 40)

    try:
        assert entered.wait(timeout=2)
        assert session.thread.is_alive()
    finally:
        release.set()
        session.finish(timeout=2)


def test_two_recovery_origins_are_preserved(tmp_path):
    session = make(tmp_path)

    session.on_restore_requested(100)
    session.on_redis_ready(105, "a" * 40)

    assert session.finish().confirmed_s == 20

    payload = json.loads(
        (
            tmp_path / "redis_recovery_result.json"
        ).read_text()
    )

    assert payload["restore_to_ready_observed_s"] == 5
    assert payload["restore_to_stock_confirmation_s"] == 25
    assert payload["result"]["confirmed_s"] == 20


def test_missing_restoration_timestamp_rejected(tmp_path):
    session = make(tmp_path)

    with pytest.raises(RuntimeError, match="timestamp missing"):
        session.on_redis_ready(105, "a" * 40)


def test_duplicate_restoration_rejected(tmp_path):
    session = make(tmp_path)
    session.on_restore_requested(100)

    with pytest.raises(RuntimeError, match="already registered"):
        session.on_restore_requested(100)


@pytest.mark.parametrize(
    "timestamp",
    [99, 111, float("nan")],
)
def test_invalid_readiness_timestamp(tmp_path, timestamp):
    session = make(tmp_path)
    session.on_restore_requested(100)

    with pytest.raises(ValueError, match="readiness timestamp"):
        session.on_redis_ready(timestamp, "a" * 40)


def test_duplicate_observer_rejected(tmp_path):
    session = make(tmp_path)

    session.on_restore_requested(100)
    session.on_redis_ready(105, "a" * 40)

    try:
        with pytest.raises(RuntimeError, match="already started"):
            session.on_redis_ready(106, "a" * 40)
    finally:
        session.finish()


def test_observer_failure_preserved(tmp_path):
    def broken(*a, **kw):
        raise RuntimeError("instrument unavailable")

    session = make(tmp_path, broken)

    session.on_restore_requested(100)
    session.on_redis_ready(105, "a" * 40)

    with pytest.raises(RuntimeError, match="instrument unavailable"):
        session.finish()

    payload = json.loads(
        (
            tmp_path / "redis_recovery_result.json"
        ).read_text()
    )

    assert payload["result"] is None
    assert "instrument unavailable" in payload["error"]


def test_missing_observer_not_success(tmp_path):
    session = make(tmp_path)

    with pytest.raises(RuntimeError, match="not observed"):
        session.finish()
