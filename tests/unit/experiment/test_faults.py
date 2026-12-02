import json

import pytest

from tests.experiment.config import FaultSpec
from tests.experiment.faults.guards import ExpectedIdentity, GuardError, SafeDocker
from tests.experiment.faults.injectors import InjectionContext, PendingIntegration, build_injector
from tests.experiment.faults.timeline import FaultTimeline, TimelineError
from tests.experiment.stabilization import (
    CONVERGED, INCONCLUSIVE, NOT_CONVERGED, VIOLATION, VerifyResult, observe_stabilization,
)

PROJ = "ticket-reservation-scenario-b"
IDENT = ExpectedIdentity(PROJ, {"app": "app", "redis": "redis", "postgres": "postgres"}, PROJ)


class FakeDocker:
    def __init__(self, labels_project=PROJ, volume=f"{PROJ}_redis-data"):
        self.calls, self.proj, self.vol, self.running = [], labels_project, volume, True

    def __call__(self, args):
        self.calls.append(list(args))
        if args[1] == "inspect" and "--format" in args:
            return 0, "true" if self.running else "false"
        if args[1] == "inspect":
            svc = args[2].removeprefix(PROJ + "-").removesuffix("-1")
            return 0, json.dumps([{"Config": {"Labels": {
                "com.docker.compose.project": self.proj, "com.docker.compose.service": svc}},
                "Mounts": [{"Type": "volume", "Name": self.vol}]}])
        if args[1] in ("kill", "stop"):
            self.running = False
        if args[1] == "start":
            self.running = True
        return 0, ""


class Clk:
    def __init__(self):
        self.t = 0.0
    def __call__(self):
        return self.t
    def sleep(self, s):
        self.t += s


def test_identity_requires_authorized_project():
    with pytest.raises(GuardError):
        ExpectedIdentity("producao", {})
    with pytest.raises(GuardError):
        ExpectedIdentity("", {})


def test_guard_blocks_wrong_project_label_and_foreign_volume():
    for fd in (FakeDocker(labels_project="outro"), FakeDocker(volume="producao_data")):
        sd = SafeDocker(IDENT, runner=fd)
        with pytest.raises(GuardError):
            sd.act("redis", "kill")
        assert not any(c[1] in ("kill", "stop", "restart") for c in fd.calls)


def test_guard_blocks_unknown_service_action_and_failed_probe():
    fd = FakeDocker()
    sd = SafeDocker(IDENT, runner=fd, identity_probe=lambda: False)
    with pytest.raises(GuardError, match="sonda"):
        sd.act("redis", "kill")
    with pytest.raises(GuardError):
        SafeDocker(IDENT, runner=fd).act("rabbitmq", "stop")
    with pytest.raises(GuardError, match="acao"):
        SafeDocker(IDENT, runner=fd).act("redis", "rm")
    with pytest.raises(GuardError):
        SafeDocker(IDENT, runner=lambda a: (1, "x")).act("redis", "kill")
    assert not any(c[1] == "kill" for c in fd.calls)


def test_commands_are_arg_lists_and_reverified_each_time():
    fd = FakeDocker(); sd = SafeDocker(IDENT, runner=fd)
    sd.act("redis", "kill"); sd.act("redis", "start")
    assert ["docker", "kill", f"{PROJ}-redis-1"] in fd.calls
    assert sum(1 for c in fd.calls if c[1] == "inspect") == 2


def make_ctx(scn="B", **kw):
    clk = Clk(); fd = FakeDocker()
    tl = FaultTimeline("x", 10, t0_monotonic=0.0, clock=clk)
    ctx = InjectionContext(SafeDocker(IDENT, runner=fd), tl, scn, clock=clk, sleep=clk.sleep, **kw)
    return ctx, tl, fd, clk


def test_redis_outage_records_real_instants():
    state = {"down": False}
    ctx, tl, fd, clk = make_ctx(probe_unavailable=lambda: not FakeDocker.running if False else not fd_running(fd),
                                probe_ready=lambda: fd_running(fd))
    build_injector(FaultSpec("redis_restart", 30, 10), ctx).run()
    d = tl.to_dict()
    assert d["observed_unavailable_s"] >= 10 and d["nominal_duration_s"] == 10
    assert all(d["marks"][k] for k in ("intervention_start", "unavailability_confirmed", "restore_start", "ready_effective"))
    assert d["marks"]["first_consistent_observation"] is None and d["time_to_convergence_s"] is None


def fd_running(fd):
    return fd.running


def test_unconfirmed_unavailability_is_noted_not_faked():
    ctx, tl, fd, _ = make_ctx(
        probe_unavailable=lambda: False,
        probe_ready=lambda: fd.running,
        confirm_timeout_s=1,
    )

    with pytest.raises(GuardError, match="indisponibilidade"):
        build_injector(FaultSpec("postgres_restart", 30, 10), ctx).run()

    assert fd.running
    assert tl.marks.get("unavailability_confirmed") is None
    assert tl.marks.get("ready_effective") is not None
    assert tl.notes


def test_injector_scenario_applicability_and_c_pending():
    ctx, *_ = make_ctx("A")
    with pytest.raises(GuardError):
        build_injector(FaultSpec("redis_restart", 30, 10), ctx)
    ctxc, *_ = make_ctx("C")
    inj = build_injector(FaultSpec("amqp_duplicate", 30, 10), ctxc)
    assert inj.pending
    with pytest.raises(PendingIntegration):
        inj.run()


def test_payment_mode_injector():
    modes = []
    ctx, tl, *_ = make_ctx("A", set_payment_mode=lambda m: modes.append(m) or True)
    build_injector(FaultSpec("payment_slow", 30, 10), ctx).run()
    assert modes == ["slow", "normal"]
    ctx2, *_ = make_ctx("A")
    with pytest.raises(GuardError):
        build_injector(FaultSpec("payment_slow", 30, 10), ctx2).run()


def test_timeline_ordering_and_delta():
    tl = FaultTimeline("f", None, t0_monotonic=0.0, clock=lambda: 5.0)
    tl.mark("intervention_start", offset_s=1); tl.mark("restore_start", offset_s=11)
    with pytest.raises(TimelineError):
        tl.mark("restore_start", offset_s=12)
    with pytest.raises(TimelineError):
        tl.mark("unavailability_confirmed", offset_s=0.5)     # antes de intervention_start
    with pytest.raises(TimelineError):
        tl.mark("bogus")
    tl.mark("ready_effective", offset_s=14); tl.mark("convergence_confirmed", offset_s=20)
    d = tl.to_dict()
    assert d["time_to_convergence_s"] == 6 and d["observed_recovery_to_ready_s"] == 3
    assert d["observed_unavailable_s"] is None             # falta a marca de indisponibilidade confirmada


# ---- estabilizacao --------------------------------------------------------
def vr(code, **rep):
    base = {
        "violations": [],
        "overbooking": 0,
        "drift": 0,
        "status_counts": {"PENDING_PAYMENT": 0},
        "messaging_diagnostics": {
            "outbox_pending": 0,
            "active_messages": 0,
            "retry_messages": 0,
            "retry_dlx_pending": 0,
            "ready": 0,
            "unacked": 0,
        },
    }
    base.update(rep)
    return VerifyResult(code, base)


def run_obs(seq, scn="B", **kw):
    clk = Clk(); it = iter(seq)
    return observe_stabilization(lambda: (setattr(clk, "t", clk.t + 0.3), next(it))[1],
                                 scenario=scn, clock=clk, sleep=clk.sleep, **kw)


def test_converges_after_two_consecutive_valid():
    r = run_obs([vr(1), vr(0), vr(0)])
    assert r.state == CONVERGED and len(r.observations) == 3
    assert r.first_consistent_offset_s == pytest.approx(1.6) and r.confirmed_offset_s > r.first_consistent_offset_s


def test_streak_resets_on_invalid():
    r = run_obs([vr(0), vr(1), vr(0), vr(0)])
    assert r.state == CONVERGED and len(r.observations) == 4


def test_null_drift_is_inconclusive_never_zero():
    r = run_obs([vr(0, drift=None)] * 400, deadline_s=5)
    assert r.state == INCONCLUSIVE and not any(o.valid for o in r.observations)
    rA = run_obs([vr(0, drift=None)] * 3, scn="A")
    assert rA.state == CONVERGED


def test_exit_2_inconclusive_and_timeout_not_converged():
    assert run_obs([VerifyResult(2, None, "x")] * 400, deadline_s=5).state == INCONCLUSIVE
    assert run_obs([vr(1)] * 400, deadline_s=5).state == NOT_CONVERGED
    assert run_obs([vr(1), VerifyResult(2, None)] * 200, deadline_s=5).state == NOT_CONVERGED


def test_violation_and_overbooking_preserved(tmp_path):
    sink = tmp_path / "stabilization.jsonl"
    r = run_obs([vr(1, violations=[{"code": "X"}], overbooking=2)] * 400, deadline_s=3, sink=sink)
    assert r.state == VIOLATION and r.overbooking_seen
    assert len(sink.read_text().splitlines()) == len(r.observations)


def test_c_requires_broker_fields_and_extra_check():
    r = run_obs([vr(0)] * 400, scn="C", deadline_s=3)
    assert r.state == INCONCLUSIVE
    full = vr(0, dlq_messages=0, unroutable_messages=0)
    assert run_obs([full, full], scn="C").state == CONVERGED
    r2 = run_obs([full] * 400, scn="C", deadline_s=3, extra_check=lambda rep: "pending")
    assert r2.state == NOT_CONVERGED


def test_invalid_params():
    with pytest.raises(ValueError):
        observe_stabilization(lambda: vr(0), scenario="A", deadline_s=0)


def test_real_docker_blocked_until_operational_wiring():
    with pytest.raises(GuardError, match="validated operational wiring"):
        SafeDocker(IDENT).act("redis", "kill")


def test_missing_probes_prevent_intervention():
    ctx, tl, fd, _ = make_ctx()

    with pytest.raises(GuardError, match="sondas"):
        build_injector(FaultSpec("redis_restart", 30, 10), ctx).run()

    assert not fd.calls
    assert not tl.marks


def test_probe_exception_restores_container():
    def broken_probe():
        raise RuntimeError("probe failed")

    ctx, tl, fd, _ = make_ctx(
        probe_unavailable=broken_probe,
        probe_ready=lambda: fd.running,
    )

    with pytest.raises(RuntimeError, match="probe failed"):
        build_injector(FaultSpec("redis_restart", 30, 10), ctx).run()

    assert fd.running
    assert tl.marks.get("restore_start") is not None
    assert tl.marks.get("ready_effective") is not None


def test_readiness_timeout_invalidates_intervention():
    ctx, tl, fd, _ = make_ctx(
        probe_unavailable=lambda: not fd.running,
        probe_ready=lambda: False,
        ready_timeout_s=1,
    )

    with pytest.raises(GuardError, match="prontidao"):
        build_injector(FaultSpec("redis_restart", 30, 10), ctx).run()

    assert fd.running
    assert tl.marks.get("ready_effective") is None


def test_interrupted_payment_window_restores_normal():
    modes = []

    ctx, tl, _, _ = make_ctx(
        "A",
        set_payment_mode=lambda mode: modes.append(mode) or True,
    )

    def interrupted_sleep(seconds):
        raise RuntimeError("interrupted")

    ctx.sleep = interrupted_sleep

    with pytest.raises(RuntimeError, match="interrupted"):
        build_injector(FaultSpec("payment_slow", 30, 10), ctx).run()

    assert modes == ["slow", "normal"]
    assert tl.marks.get("ready_effective") is not None


def test_failed_payment_activation_attempts_restoration():
    modes = []

    def set_mode(mode):
        modes.append(mode)
        return mode == "normal"

    ctx, tl, _, _ = make_ctx("A", set_payment_mode=set_mode)

    with pytest.raises(GuardError, match="ativar"):
        build_injector(FaultSpec("payment_slow", 30, 10), ctx).run()

    assert modes == ["slow", "normal"]
    assert tl.marks.get("unavailability_confirmed") is None


def test_failed_payment_restoration_does_not_mark_ready():
    ctx, tl, _, _ = make_ctx(
        "A",
        set_payment_mode=lambda mode: mode != "normal",
    )

    with pytest.raises(GuardError, match="restaurar"):
        build_injector(FaultSpec("payment_slow", 30, 10), ctx).run()

    assert tl.marks.get("ready_effective") is None


@pytest.mark.parametrize(
    "report",
    [
        {},
        {"violations": [], "drift": 0},
        {"violations": [], "overbooking": True, "drift": 0},
        {"violations": [], "overbooking": 0, "drift": 3},
        {"violations": [], "overbooking": 1, "drift": 0},
        {"violations": [{"code": "X"}], "overbooking": 0, "drift": 0},
    ],
)
def test_zero_exit_does_not_override_invalid_report(report):
    from tests.experiment.stabilization import evaluate

    valid, _, _ = evaluate(
        VerifyResult(0, report),
        scenario="B",
    )

    assert not valid


@pytest.mark.parametrize(
    "dlq,unroutable",
    [(1, 0), (0, 1), (None, 0), (0, None)],
)
def test_c_error_queues_prevent_convergence(dlq, unroutable):
    from tests.experiment.stabilization import evaluate

    valid, _, _ = evaluate(
        vr(
            0,
            dlq_messages=dlq,
            unroutable_messages=unroutable,
        ),
        scenario="C",
    )

    assert not valid


def test_late_consistent_observation_does_not_converge():
    clk = Clk()

    def verify():
        clk.t += 2
        return vr(0)

    result = observe_stabilization(
        verify,
        scenario="B",
        required_consecutive=1,
        deadline_s=1,
        clock=clk,
        sleep=clk.sleep,
    )

    assert result.state != CONVERGED
    assert result.confirmed_offset_s is None
    assert len(result.observations) == 1


@pytest.mark.parametrize("offset", [-1, float("nan"), float("inf"), True])
def test_timeline_rejects_invalid_offsets(offset):
    tl = FaultTimeline("f", None, t0_monotonic=0)
    with pytest.raises(TimelineError):
        tl.mark("intervention_start", offset_s=offset)


def test_timeline_rejects_retroactive_inversion():
    tl = FaultTimeline("f", None, t0_monotonic=0)
    tl.mark("restore_start", offset_s=10)
    with pytest.raises(TimelineError):
        tl.mark("unavailability_confirmed", offset_s=11)


def test_container_authorization_failure_skips_false_restore():
    ctx, tl, _, _ = make_ctx(
        probe_unavailable=lambda: False,
        probe_ready=lambda: True,
        restore_required=lambda: False,
    )
    def deny(*args):
        raise GuardError("autorização negada")
    ctx.docker.act = deny
    with pytest.raises(GuardError, match="autorização negada"):
        build_injector(FaultSpec("postgres_restart", 30, 10), ctx).run()
    assert "restore_start" not in tl.marks
    assert "ready_effective" not in tl.marks
