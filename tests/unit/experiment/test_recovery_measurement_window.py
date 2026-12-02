import json
from types import SimpleNamespace

import pytest

from tests.experiment.collectors.recovery import (
    EventObservation,
    observe_recovery,
)
from tests.experiment.collectors.recovery_session import (
    RecoverySession,
)
from tests.experiment.runtime import OperationalRuntime


def observe(tmp_path, measurement_end_at):
    now = 100.0

    def clock():
        return now

    def sleep(seconds):
        nonlocal now
        now += seconds

    def sample():
        nonlocal now
        now += 1.0
        return {
            "event": EventObservation(
                event_id="event",
                drift=0,
                metadata_valid=True,
                residual_holds=0,
            )
        }

    path = tmp_path / "recovery.jsonl"

    result = observe_recovery(
        sample,
        event_ids=("event",),
        ready_at=100.0,
        sink=path,
        interval_s=0.5,
        measurement_end_at=measurement_end_at,
        clock=clock,
        sleep=sleep,
    )

    rows = [
        json.loads(line)
        for line in path.read_text().splitlines()
    ]

    return result, rows


def test_confirmation_during_measurement(tmp_path):
    result, rows = observe(tmp_path, 104.0)

    assert result.state == "converged"
    assert result.confirmed_s == pytest.approx(2.5)
    assert result.within_threshold is True
    assert all(row["eligible_for_confirmation"] for row in rows)


@pytest.mark.parametrize("end_at", [102.0, 102.5])
def test_late_confirmation_rejected(tmp_path, end_at):
    result, rows = observe(tmp_path, end_at)

    assert result.state == "inconclusive"
    assert result.confirmed_s is None
    assert result.within_threshold is None
    assert rows[-1]["eligible_for_confirmation"] is False


def test_redis_ready_after_measurement(tmp_path):
    result, rows = observe(tmp_path, 99.0)

    assert result.state == "inconclusive"
    assert result.samples == 0
    assert rows == []


def test_runtime_registers_measurement_end(tmp_path):
    runtime = OperationalRuntime.__new__(OperationalRuntime)

    timestamps = []

    runtime.collectors = SimpleNamespace(
        on_load_started=timestamps.append
    )

    runtime.steps = SimpleNamespace(
        plan=SimpleNamespace(measure_end_s=230.0)
    )

    runtime.recovery = RecoverySession(
        "B", ("event",), tmp_path
    )

    runtime.on_load_started(100.0)

    assert timestamps == [100.0]
    assert runtime.recovery.measurement_end_at == 330.0

    with pytest.raises(RuntimeError):
        runtime.recovery.set_measurement_end(331.0)
