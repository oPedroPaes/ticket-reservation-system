import pytest

from tests.experiment.stabilization import (
    CONVERGED,
    NOT_CONVERGED,
    VerifyResult,
    evaluate,
)
from tests.unit.experiment.test_faults import vr, run_obs


@pytest.mark.parametrize("scenario", ["A", "B", "C"])
def test_pending_reservations_prevent_global_convergence(scenario):
    result = vr(
        0,
        status_counts={"PENDING_PAYMENT": 574},
        dlq_messages=0,
        unroutable_messages=0,
    )

    valid, inconclusive, note = evaluate(
        result, scenario=scenario
    )

    assert valid is False
    assert inconclusive is False
    assert "574" in note


@pytest.mark.parametrize("pending", [None, -1, True, "0", 0.0])
def test_invalid_pending_count_is_inconclusive(pending):
    result = vr(
        0,
        status_counts={"PENDING_PAYMENT": pending},
    )

    valid, inconclusive, _ = evaluate(
        result, scenario="B"
    )

    assert valid is False
    assert inconclusive is True


def test_missing_status_counts_is_inconclusive():
    result = VerifyResult(0, {
        "violations": [],
        "overbooking": 0,
        "drift": 0,
    })

    valid, inconclusive, _ = evaluate(
        result, scenario="B"
    )

    assert not valid
    assert inconclusive


def test_pending_operations_reset_confirmation_streak():
    pending = vr(
        0, status_counts={"PENDING_PAYMENT": 1}
    )

    result = run_obs([
        vr(0),
        pending,
        vr(0),
        vr(0),
    ])

    assert result.state == CONVERGED
    assert len(result.observations) == 4


def test_persistent_pending_is_not_converged():
    pending = vr(
        0, status_counts={"PENDING_PAYMENT": 574}
    )

    result = run_obs(
        [pending] * 400,
        deadline_s=3,
    )

    assert result.state == NOT_CONVERGED
    assert result.confirmed_offset_s is None


@pytest.mark.parametrize("field", [
    "outbox_pending",
    "active_messages",
    "retry_messages",
    "retry_dlx_pending",
    "ready",
    "unacked",
])
def test_pending_messaging_prevents_convergence(field):
    result = vr(
        0,
        dlq_messages=0,
        unroutable_messages=0,
    )

    result.report["messaging_diagnostics"][field] = 1

    valid, inconclusive, _ = evaluate(
        result, scenario="C"
    )

    assert not valid
    assert not inconclusive


def test_missing_messaging_is_inconclusive():
    result = vr(
        0,
        dlq_messages=0,
        unroutable_messages=0,
        messaging_diagnostics=None,
    )

    valid, inconclusive, _ = evaluate(
        result, scenario="C"
    )

    assert not valid
    assert inconclusive


@pytest.mark.parametrize("adverse", [
    {"overbooking": 1}, {"violations": [{"code": "INTEGRITY"}]},
])
def test_intermediate_violation_survives_later_convergence(adverse):
    result = run_obs([vr(1, **adverse), vr(0), vr(0)])
    assert result.state == "violation"
    assert result.overbooking_seen or result.violations_seen
    assert result.confirmed_offset_s is not None
