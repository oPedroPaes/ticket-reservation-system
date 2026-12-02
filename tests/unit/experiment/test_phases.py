import pytest

from tests.experiment.config import ContractParams, load_profiles
from tests.experiment.phases import DRAIN, MEASURE, RAMP, WARMUP, AdmissionGate, PhasePlan
from tests.unit.experiment.test_config import ENV, PROFILES


class Clock:
    def __init__(self):
        self.t = 100.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


@pytest.fixture()
def plan():
    c = ContractParams.from_env_values(ENV)
    return PhasePlan.from_profile(load_profiles(PROFILES, c)["perf_u500_high"])


def test_plan_for_500_users(plan):
    # rampa 50 s, aquecimento 30 s APOS atingir a carga, janela estavel 120 s
    assert (plan.ramp_end_s, plan.warmup_end_s, plan.measure_end_s) == (50, 80, 200)
    assert plan.total_s == 290
    assert [plan.phase_at(t) for t in (0, 49.9, 50, 79.9, 80, 199.9, 200, 500)] == \
        [RAMP, RAMP, WARMUP, WARMUP, MEASURE, MEASURE, DRAIN, DRAIN]
    assert plan.target_users(0) == 1 and plan.target_users(10) == 101 and plan.target_users(50) == 500
    assert plan.target_users(1000) == 500
    assert plan.fault_time_s(30) == 110
    with pytest.raises(ValueError):
        plan.phase_at(-1)


def test_gate_cohorts_by_start_time(plan):
    clk = Clock(); g = AdmissionGate(plan, clk, clk.sleep); g.start()
    assert g.try_admit() == RAMP
    clk.t = 100 + 60; assert g.try_admit() == WARMUP
    clk.t = 100 + 85; assert g.try_admit() == MEASURE
    assert g.admitted == {RAMP: 1, WARMUP: 1, MEASURE: 1} and g.inflight == 3
    clk.t = 100 + 200; assert g.try_admit() is None and g.refused_after_close == 1
    clk.t = 100 + 85; assert g.try_admit() is None   # fechado definitivamente


def test_drain_waits_for_inflight_then_reports_censored(plan):
    clk = Clock(); g = AdmissionGate(plan, clk, clk.sleep); g.start()
    clk.t = 100 + 150
    g.try_admit(); g.try_admit()
    clk.t = 100 + 205
    g.finish()
    ok, left = g.drain(poll_s=1.0)
    assert not ok and left == 1                       # prazo 90 s esgotado
    assert clk.t - 100 >= 200 + 90


def test_drain_completes_when_inflight_finishes(plan):
    clk = Clock(); calls = []
    g = AdmissionGate(plan, clk, lambda s: (calls.append(s), setattr(clk, "t", clk.t + s), g.finish() if len(calls) == 3 else None))
    g.start(); clk.t = 100 + 150; g.try_admit()
    clk.t = 100 + 200
    assert g.drain(poll_s=0.5) == (True, 0)


def test_finish_without_admit_and_censoring(plan):
    clk = Clock(); g = AdmissionGate(plan, clk, clk.sleep); g.start()
    with pytest.raises(RuntimeError):
        g.finish()
    assert g.is_censored(100, None) and g.is_censored(100, plan.total_s + 1)
    assert not g.is_censored(100, 250)
    with pytest.raises(RuntimeError):
        AdmissionGate(plan, clk).elapsed()


def test_refresh_admission_crosses_phase_and_closes_at_boundary(plan):
    clk = Clock()
    g = AdmissionGate(plan, clk, clk.sleep)
    g.start(t0=99.0)
    clk.t = 99 + plan.warmup_end_s - 0.1
    assert g.try_admit() == WARMUP
    clk.t += 0.2
    assert g.refresh_admission(WARMUP) == MEASURE
    assert g.admitted[WARMUP] == 0 and g.admitted[MEASURE] == 1
    clk.t = 99 + plan.measure_end_s
    assert g.refresh_admission(MEASURE) is None
    assert g.admitted[MEASURE] == 0 and g.inflight == 1
    g.finish()
    assert g.inflight == 0


def test_drain_does_not_extend_deadline(plan):
    clk = Clock()
    g = AdmissionGate(plan, clk, clk.sleep)
    g.start()
    g.try_admit()
    clk.t = 100 + plan.measure_end_s + 10
    assert g.drain(poll_s=1) == (False, 1)
    assert clk.t == 100 + plan.total_s
