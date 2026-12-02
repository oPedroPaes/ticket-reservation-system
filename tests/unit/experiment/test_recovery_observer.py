import json

import pytest

from tests.experiment.collectors.recovery import (
    EventObservation,
    observe_recovery,
)


class Clock:
    def __init__(self):
        self.t = 100.0

    def __call__(self):
        return self.t

    def sleep(self, seconds):
        self.t += seconds


def observation(
    event="e1",
    drift=0,
    valid=True,
    holds=0,
    **kw,
):
    return EventObservation(
        event,
        drift,
        valid,
        holds,
        **kw,
    )


def run(tmp_path, values, **kw):
    clock = Clock()
    iterator = iter(values)

    def sample():
        clock.t += 0.1
        return next(iterator)

    return observe_recovery(
        sample,
        event_ids=kw.pop("event_ids", ("e1",)),
        ready_at=100.0,
        sink=tmp_path / "recovery.jsonl",
        clock=clock,
        sleep=clock.sleep,
        **kw,
    )


def test_two_consistent_observations(tmp_path):
    good = {"e1": observation()}

    result = run(tmp_path, [good, good])

    assert result.state == "converged"
    assert result.first_consistent_s == pytest.approx(0.1)
    assert result.confirmed_s == pytest.approx(0.7)
    assert result.within_threshold is True
    assert result.scope == "redis_stock"


def test_missing_observation_resets_confirmation(tmp_path):
    good = {"e1": observation()}
    missing = {"e1": observation(drift=None)}

    result = run(
        tmp_path,
        [good, missing, good, good],
    )

    assert result.state == "converged"
    assert result.samples == 4
    assert result.inconclusive_samples == 1
    assert result.first_consistent_s == pytest.approx(1.3)


def test_nonzero_drift_resets_confirmation(tmp_path):
    good = {"e1": observation()}

    result = run(
        tmp_path,
        [
            good,
            {"e1": observation(drift=-3)},
            good,
            good,
        ],
    )

    assert result.samples == 4
    assert result.state == "converged"


def test_opposite_drifts_do_not_cancel(tmp_path):
    bad = {
        "e1": observation("e1", drift=3),
        "e2": observation("e2", drift=-3),
    }

    result = run(
        tmp_path,
        [bad] * 100,
        event_ids=("e1", "e2"),
    )

    assert result.state == "not_converged"

    line = json.loads(
        (tmp_path / "recovery.jsonl")
        .read_text().splitlines()[0]
    )

    assert line["drift_positive"] == 3
    assert line["drift_negative"] == 3
    assert line["drift_absolute"] == 6


@pytest.mark.parametrize(
    "row",
    [
        observation(drift=None),
        observation(valid=None),
        observation(holds=None),
        observation(drift=True),
        observation(holds=-1),
        observation(error="busy"),
    ],
)
def test_incomplete_evidence_is_inconclusive(
    tmp_path, row
):
    result = run(
        tmp_path,
        [{"e1": row}] * 100,
    )

    assert result.state == "inconclusive"
    assert result.within_threshold is None
    assert result.confirmed_s is None


@pytest.mark.parametrize(
    "row",
    [
        observation(valid=False),
        observation(holds=1),
    ],
)
def test_zero_drift_alone_is_insufficient(
    tmp_path, row
):
    result = run(
        tmp_path,
        [{"e1": row}] * 100,
    )

    assert result.state == "not_converged"
    assert result.confirmed_s is None


def test_late_recovery_preserved(tmp_path):
    bad = {"e1": observation(drift=-3)}
    good = {"e1": observation()}

    result = run(
        tmp_path,
        [bad] * 52 + [good, good],
    )

    assert result.state == "converged"
    assert result.confirmed_s > 30
    assert result.within_threshold is False


def test_violation_is_not_erased_by_recovery(tmp_path):
    good = {"e1": observation()}

    result = run(
        tmp_path,
        [
            {
                "e1": observation(
                    violations=("OVERBOOKING",)
                )
            },
            good,
            good,
        ],
    )

    assert result.state == "violation"
    assert result.violations_seen == ("OVERBOOKING",)
    assert result.within_threshold is None


def test_partial_inventory_is_not_zero_drift(tmp_path):
    result = run(
        tmp_path,
        [{"e1": observation()}] * 100,
        event_ids=("e1", "e2"),
    )

    assert result.state == "inconclusive"

    line = json.loads(
        (tmp_path / "recovery.jsonl")
        .read_text().splitlines()[0]
    )

    assert line["drift_absolute"] is None


def test_observation_deadline_cannot_replace_threshold(
    tmp_path,
):
    with pytest.raises(ValueError):
        run(
            tmp_path,
            [],
            deadline_s=20,
        )


def test_existing_evidence_not_overwritten(tmp_path):
    path = tmp_path / "recovery.jsonl"
    path.write_text("original")

    with pytest.raises(FileExistsError):
        run(tmp_path, [])

    assert path.read_text() == "original"


def test_result_after_deadline_cannot_confirm(
    tmp_path,
):
    clock = Clock()

    def sample():
        clock.t += 46
        return {"e1": observation()}

    result = observe_recovery(
        sample,
        event_ids=("e1",),
        ready_at=100,
        sink=tmp_path / "late.jsonl",
        clock=clock,
        sleep=clock.sleep,
    )

    assert result.confirmed_s is None
    assert result.within_threshold is None
    assert result.samples == 1


def test_early_drift_then_contention_is_not_proof_of_nonconvergence(tmp_path):
    bad = {"e1": observation(drift=-3)}
    busy = {"e1": observation(error="POSTGRES_EVENT_LOCK_BUSY")}
    result = run(tmp_path, [bad] + [busy] * 100)
    assert result.state == "inconclusive"
    assert result.last_eligible_conclusive_s == pytest.approx(0.1)
    assert result.contention_samples == result.inconclusive_samples
    assert result.within_threshold is None


def test_persistent_drift_observed_after_threshold(tmp_path):
    result = run(tmp_path, [{"e1": observation(drift=-3)}] * 100)
    assert result.state == "not_converged"
    assert result.last_eligible_conclusive_s >= 30
    assert result.within_threshold is None
