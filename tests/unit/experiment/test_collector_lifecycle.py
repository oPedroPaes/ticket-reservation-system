import json

from types import SimpleNamespace

import pytest

from tests.experiment.collectors.lifecycle import (
    CollectorLifecycle,
)


class Group:
    def __init__(self):
        self.calls = []

    def start(self):
        self.calls.append("start")

    def stop(self):
        self.calls.append("stop")

    def diagnostics(self):
        return {
            "docker": {
                "samples": 10,
                "errors": 0,
            },
        }


def make(tmp_path):
    group = Group()
    args = {}

    clock = SimpleNamespace(t=100.0)

    def factory(*a, **kw):
        args.update(
            positional=a,
            keywords=kw,
        )
        return group

    identity = SimpleNamespace(
        verify=lambda: {"app": {"Id": "original"}},
    )

    lifecycle = CollectorLifecycle(
        "A",
        identity,
        tmp_path,
        factory=factory,
        clock=lambda: clock.t,
    )

    return lifecycle, group, args, clock


def test_clock_alignment(tmp_path):
    lifecycle, group, args, clock = make(tmp_path)

    lifecycle.start()

    assert args["keywords"]["t0"] == 100.0

    clock.t = 105.0
    lifecycle.on_load_started(104.0)

    result = json.loads(
        (tmp_path / "collector_clock.json").read_text()
    )

    assert result["load_offset_from_collector_s"] == 4.0

    lifecycle.stop()

    assert group.calls == ["start", "stop"]


@pytest.mark.parametrize(
    "t0",
    [99.0, 101.0, float("nan"), float("inf"), True],
)
def test_invalid_load_clock(tmp_path, t0):
    lifecycle, _, _, _ = make(tmp_path)

    lifecycle.start()

    with pytest.raises(RuntimeError, match="invalid load clock"):
        lifecycle.on_load_started(t0)

    lifecycle.stop()


def test_duplicate_load_clock_rejected(tmp_path):
    lifecycle, _, _, _ = make(tmp_path)

    lifecycle.start()
    lifecycle.on_load_started(100.0)

    with pytest.raises(RuntimeError, match="already registered"):
        lifecycle.on_load_started(100.0)

    lifecycle.stop()


def test_stop_preserves_diagnostics(tmp_path):
    lifecycle, group, _, _ = make(tmp_path)

    lifecycle.start()
    lifecycle.stop()
    lifecycle.stop()

    result = json.loads(
        (tmp_path / "collector_diagnostics.json").read_text()
    )

    assert result["stopped"]
    assert result["collectors"]["docker"]["samples"] == 10
    assert group.calls == ["start", "stop"]


def test_failed_start_can_be_cleaned_up(tmp_path):
    lifecycle, group, _, _ = make(tmp_path)

    def fail():
        raise RuntimeError("partial start")

    group.start = fail

    with pytest.raises(RuntimeError, match="partial start"):
        lifecycle.start()

    lifecycle.stop()

    assert group.calls == ["stop"]


def test_failed_stop_is_not_success(tmp_path):
    lifecycle, group, _, _ = make(tmp_path)

    def fail():
        raise RuntimeError("worker still active")

    lifecycle.start()
    group.stop = fail

    with pytest.raises(RuntimeError, match="worker still active"):
        lifecycle.stop()

    result = json.loads(
        (tmp_path / "collector_diagnostics.json").read_text()
    )

    assert not result["stopped"]
    assert result["error"] == "worker still active"


def test_minimum_coverage_accepts_required_collectors(tmp_path):
    lifecycle, group, _, _ = make(tmp_path)

    group.diagnostics = lambda: {
        name: {"samples": 10, "errors": 2}
        for name in ("docker", "host", "postgres")
    }

    lifecycle.start()
    lifecycle.on_load_started(100.0)
    lifecycle.stop()

    lifecycle.validate_minimum_coverage()


def test_minimum_coverage_rejects_missing_collector(tmp_path):
    lifecycle, _, _, _ = make(tmp_path)

    lifecycle.start()
    lifecycle.on_load_started(100.0)
    lifecycle.stop()

    with pytest.raises(RuntimeError, match="inventory"):
        lifecycle.validate_minimum_coverage()


@pytest.mark.parametrize("samples,errors", [
    (0, 0),
    (10, 10),
    (10, 11),
    (10, -1),
    (None, 0),
])
def test_minimum_coverage_rejects_missing_samples(
    tmp_path, samples, errors,
):
    lifecycle, group, _, _ = make(tmp_path)

    group.diagnostics = lambda: {
        "docker": {"samples": samples, "errors": errors},
        "host": {"samples": 10, "errors": 0},
        "postgres": {"samples": 10, "errors": 0},
    }

    lifecycle.start()
    lifecycle.on_load_started(100.0)
    lifecycle.stop()

    with pytest.raises(RuntimeError, match="docker"):
        lifecycle.validate_minimum_coverage()
