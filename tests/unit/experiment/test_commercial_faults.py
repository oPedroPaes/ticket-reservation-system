from types import SimpleNamespace

import pytest

from tests.experiment.config import FaultSpec
from tests.experiment.faults.guards import GuardError
from tests.experiment.faults.timeline import FaultTimeline

from tests.experiment.faults.commercial import (
    AmqpDuplicateControl,
    CommercialFaultControl,
    PaymentFaultControl,
    validate_duplicate_candidate,
)


def response(mode, status=200):
    return SimpleNamespace(
        status_code=status,
        json=lambda: {"mode": mode},
    )


@pytest.mark.parametrize(
    "scenario,port",
    [("A", 8000), ("B", 8001), ("C", 8003)],
)
def test_payment_uses_correct_endpoint(scenario, port):
    calls = []

    def post(url, **kw):
        calls.append((url, kw))
        return response(kw["json"]["mode"])

    control = PaymentFaultControl(
        scenario,
        lambda: None,
        post=post,
    )

    assert control.set_mode("slow")

    assert calls[0][0] == (
        f"http://127.0.0.1:{port}/test/payment-fault"
    )


def test_payment_identity_failure_prevents_request():
    calls = []

    def deny():
        raise GuardError("identity mismatch")

    control = PaymentFaultControl(
        "B",
        deny,
        post=lambda *a, **kw: calls.append(a),
    )

    with pytest.raises(GuardError, match="identity"):
        control.set_mode("slow")

    assert not calls


def test_wrong_mode_confirmation_rejected():
    control = PaymentFaultControl(
        "A",
        lambda: None,
        post=lambda *a, **kw: response("normal"),
    )

    with pytest.raises(GuardError, match="confirmation"):
        control.set_mode("slow")


def test_payment_http_error_rejected():
    control = PaymentFaultControl(
        "C",
        lambda: None,
        post=lambda *a, **kw: response("slow", 503),
    )

    with pytest.raises(GuardError, match="503"):
        control.set_mode("slow")


def timeline(name):
    return FaultTimeline(
        name,
        10,
        t0_monotonic=0,
        clock=lambda: 100,
    )


@pytest.mark.parametrize(
    "name,mode",
    [
        ("payment_slow", "slow"),
        ("payment_unavailable", "unavailable"),
    ],
)
def test_payment_mode_restored(name, mode):
    modes = []

    def post(url, **kw):
        configured = kw["json"]["mode"]
        modes.append(configured)
        return response(configured)

    control = PaymentFaultControl(
        "A",
        lambda: None,
        post=post,
    )

    tl = timeline(name)

    control.run(
        FaultSpec(name, 30, 10),
        tl,
        sleep=lambda seconds: None,
    )

    assert modes == [mode, "normal"]
    assert "ready_effective" in tl.marks


def test_interrupted_payment_window_restores_mode():
    modes = []

    def post(url, **kw):
        mode = kw["json"]["mode"]
        modes.append(mode)
        return response(mode)

    def interrupted(seconds):
        raise RuntimeError("interrupted")

    control = PaymentFaultControl(
        "B",
        lambda: None,
        post=post,
    )

    with pytest.raises(RuntimeError, match="interrupted"):
        control.run(
            FaultSpec("payment_slow", 30, 10),
            timeline("payment_slow"),
            sleep=interrupted,
        )

    assert modes == ["slow", "normal"]


def test_unconfirmed_activation_still_restores_mode():
    modes = []

    def post(url, **kw):
        mode = kw["json"]["mode"]
        modes.append(mode)

        if mode == "slow":
            return response("normal")

        return response(mode)

    control = PaymentFaultControl(
        "A",
        lambda: None,
        post=post,
    )

    tl = timeline("payment_slow")

    with pytest.raises(GuardError, match="confirmation"):
        control.run(
            FaultSpec("payment_slow", 30, 10),
            tl,
            sleep=lambda seconds: None,
        )

    assert modes == ["slow", "normal"]

    assert "unavailability_confirmed" not in tl.marks


def test_unpublished_outbox_event_rejected():
    with pytest.raises(GuardError, match="not been published"):
        validate_duplicate_candidate({
            "published_at": None,
        })


@pytest.mark.parametrize("count", [0, -1, None, True])
def test_amqp_count_must_be_explicit(tmp_path, count):
    with pytest.raises(GuardError, match="explicit"):
        AmqpDuplicateControl(
            lambda: None,
            lambda n: [],
            lambda: None,
            tmp_path / "duplicates.jsonl",
            expected_count=count,
        )


def test_missing_amqp_adapter_rejected():
    control = CommercialFaultControl(None)

    with pytest.raises(GuardError, match="not configured"):
        control(
            FaultSpec("amqp_duplicate", 30, 10),
            timeline("amqp_duplicate"),
        )


def test_amqp_insufficient_candidates_prevents_publication(
    tmp_path,
):
    import asyncio

    control = AmqpDuplicateControl(
        lambda: None,
        lambda n: [],
        lambda: pytest.fail("channel must not be opened"),
        tmp_path / "duplicates.jsonl",
        expected_count=1,
    )

    with pytest.raises(GuardError, match="Insufficient"):
        asyncio.run(control.publish_duplicates())

    assert not (tmp_path / "duplicates.jsonl").exists()


def test_transient_payment_503_retries_with_authorization():
    calls = []
    statuses = iter([503, 503, 200])
    control = PaymentFaultControl(
        "A", lambda: calls.append("authorize"),
        post=lambda *a, **kw: calls.append("post") or response("slow", next(statuses)),
        sleep=lambda seconds: calls.append(seconds),
    )
    assert control.set_mode("slow")
    assert calls == ["authorize", "post", 0.25, "authorize", "post", 0.25, "authorize", "post"]


def test_failed_activation_and_restore_preserve_original_error():
    def post(url, **kw):
        return response(kw["json"]["mode"], 503 if kw["json"]["mode"] == "slow" else 400)
    control = PaymentFaultControl("A", lambda: None, post=post, sleep=lambda _: None)
    tl = timeline("payment_slow")
    with pytest.raises(GuardError, match="503"):
        control.run(FaultSpec("payment_slow", 30, 10), tl)
    assert "ready_effective" not in tl.marks
    assert any("400" in note for note in tl.notes)


def test_failed_authorization_does_not_fake_restoration():
    def deny():
        raise GuardError("identity mismatch")
    control = PaymentFaultControl("A", deny, post=lambda *a, **kw: pytest.fail("unexpected POST"))
    tl = timeline("payment_slow")
    with pytest.raises(GuardError, match="identity"):
        control.run(FaultSpec("payment_slow", 30, 10), tl)
    assert "restore_start" not in tl.marks
    assert "ready_effective" not in tl.marks
