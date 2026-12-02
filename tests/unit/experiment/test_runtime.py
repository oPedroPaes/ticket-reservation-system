import json

from types import SimpleNamespace
from uuid import uuid4

import pytest

from tests.experiment.runtime import (
    OperationalRuntime,
    read_event_inventory,
)

from tests.experiment.runner import PreparationError


def test_seeded_event_inventory(tmp_path):
    ids = [str(uuid4()), str(uuid4())]

    path = tmp_path / "events.json"

    path.write_text(json.dumps([
        {"event_id": ids[0]},
        {"id": ids[1]},
    ]))

    assert read_event_inventory(path, 2) == tuple(ids)


@pytest.mark.parametrize("payload,count", [
    ({}, 1),
    ([], 0),
    ([{}], 1),
    (["invalid"], 1),
    ([{"id": "invalid"}], 1),
    ([{"id": str(uuid4())}], 2),
])
def test_invalid_event_inventory(tmp_path, payload, count):
    path = tmp_path / "events.json"
    path.write_text(json.dumps(payload))

    with pytest.raises(PreparationError):
        read_event_inventory(path, count)


def test_duplicate_events_rejected(tmp_path):
    event = {"id": str(uuid4())}

    path = tmp_path / "events.json"
    path.write_text(json.dumps([event, event]))

    with pytest.raises(PreparationError, match="duplicate"):
        read_event_inventory(path, 2)


def runtime_for_cleanup(recovery, collectors):
    runtime = object.__new__(OperationalRuntime)

    runtime.recovery = recovery
    runtime.collectors = collectors

    return runtime


def test_recovery_failure_does_not_abandon_collectors():
    calls = []

    def fail():
        calls.append("recovery")
        raise RuntimeError("observer failed")

    runtime = runtime_for_cleanup(
        SimpleNamespace(finish=fail),
        SimpleNamespace(
            stop=lambda: calls.append("collectors")
        ),
    )

    with pytest.raises(RuntimeError, match="observer failed"):
        runtime.stop_collectors()

    assert calls == ["recovery", "collectors"]


@pytest.mark.parametrize(
    "state",
    ["converged", "not_converged", "violation"],
)
def test_adverse_result_is_not_instrumental_failure(state):
    calls = []

    runtime = runtime_for_cleanup(
        SimpleNamespace(
            finish=lambda: SimpleNamespace(state=state)
        ),
        SimpleNamespace(
            stop=lambda: calls.append("stop")
        ),
    )

    runtime.stop_collectors()

    assert calls == ["stop"]


def test_inconclusive_recovery_invalidates_measurement():
    calls = []

    runtime = runtime_for_cleanup(
        SimpleNamespace(
            finish=lambda: SimpleNamespace(
                state="inconclusive", samples=0,
                contention_samples=0, conclusive_samples=0,
            )
        ),
        SimpleNamespace(
            stop=lambda: calls.append("stop")
        ),
    )

    with pytest.raises(RuntimeError, match="inconclusive"):
        runtime.stop_collectors()

    assert calls == ["stop"]


def test_all_cleanup_errors_preserved():
    def recovery_error():
        raise RuntimeError("recovery failed")

    def collector_error():
        raise RuntimeError("collector failed")

    runtime = runtime_for_cleanup(
        SimpleNamespace(finish=recovery_error),
        SimpleNamespace(stop=collector_error),
    )

    with pytest.raises(RuntimeError) as exc:
        runtime.stop_collectors()

    assert "recovery failed" in str(exc.value)
    assert "collector failed" in str(exc.value)


def test_contention_only_inconclusive_recovery_preserves_run():
    calls = []
    runtime = runtime_for_cleanup(
        SimpleNamespace(finish=lambda: SimpleNamespace(
            state="inconclusive", samples=85,
            contention_samples=67, conclusive_samples=18,
        )),
        SimpleNamespace(stop=lambda: calls.append("stop")),
    )
    runtime.stop_collectors()
    assert calls == ["stop"]
