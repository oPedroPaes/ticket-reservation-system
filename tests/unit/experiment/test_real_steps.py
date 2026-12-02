import json
from pathlib import Path
from subprocess import CompletedProcess

import pytest

from tests.experiment.config import ContractParams, build_config, load_profiles
from tests.experiment.real_steps import RealSteps
from tests.experiment.routing import load_router
from tests.experiment.runner import PreparationError
from tests.unit.experiment.test_config import ENV, PROFILES
from tests.unit.experiment.test_routing import T

C = ContractParams.from_env_values(ENV)
PROFS = load_profiles(PROFILES, C)


class Clk:
    t = 0.0
    def __call__(self): return self.t
    def sleep(self, s): self.t += s


class FakeProc:
    def __init__(self, rd, polls_before_exit=3, code=0, write_clock=True):
        self.n, self.code, self.rd, self.write_clock, self.returncode = polls_before_exit, code, rd, write_clock, None
        self.terminated = False
    def poll(self):
        self.n -= 1
        if self.n == 2 and self.write_clock:
            (self.rd / "phase_clock.json").write_text(json.dumps({"t0_monotonic": 123.5}))
        if self.n <= 0:
            self.returncode = self.code
            return self.code
        return None
    def terminate(self): self.terminated = True


def make(tmp_path, scenario="B", profile="perf_u50_high", **kw):
    cfg = build_config(scenario=scenario, profile_name=profile, profiles=PROFS, contract=C)
    rd = tmp_path / "run"; (rd / "logs").mkdir(parents=True)
    clk = Clk()
    calls = []
    rc = kw.pop("rc", 0)
    def run(args, timeout, cwd=None, env=None):
        calls.append(list(args))
        if "seed_data" in args[2]:
            Path(args[args.index("--output") + 1]).write_text("[]")
        if "verify_invariants" in args[2]:
            Path(args[args.index("--output") + 1]).write_text(json.dumps({"violations": [], "drift": 0}))
        return CompletedProcess(args, rc, "", "")
    s = RealSteps(cfg, load_router(T, scenario), rd, tmp_path, run_id="rid", run=run, clock=clk, sleep=clk.sleep,
                  capacity=kw.pop("capacity", 1000), price=kw.pop("price", "100.00"),
                  check_identity=lambda: None, check_only_scenario=lambda: None, **kw)
    return s, calls, rd, clk


def test_pending_calibration_blocks(tmp_path):
    s, *_ = make(tmp_path, capacity=None, price=None)
    with pytest.raises(PreparationError, match="calibracao"):
        s.validate_environment()


def test_identity_guards_required(tmp_path):
    cfg = build_config(scenario="A", profile_name="perf_u50_high", profiles=PROFS, contract=C)
    s = RealSteps(cfg, load_router(T, "A"), tmp_path, tmp_path, run_id="r", capacity=1, price="1.00")
    with pytest.raises(PreparationError):
        s.verify_identity()
    with pytest.raises(PreparationError):
        s.ensure_only_scenario_active()


def test_reset_seed_commands_and_failure(tmp_path):
    s, calls, rd, _ = make(tmp_path)
    s.reset(); ev = s.seed()
    assert calls[0][2:] == ["ops.reset_environment", "--scenario", "B"]
    seed = calls[1]
    assert seed[seed.index("--events") + 1] == "1" and seed[seed.index("--capacity") + 1] == "1000"
    assert ev == rd / "events.json"
    (tmp_path / "x").mkdir()
    bad, _, _, _ = make(tmp_path / "x", rc=3)
    with pytest.raises(PreparationError):
        bad.reset()


def test_health_retries_then_fails(tmp_path):
    s, _, _, clk = make(tmp_path, http_get=lambda u: 200)
    s.health()
    (tmp_path / "y").mkdir()
    s2, _, _, clk2 = make(tmp_path / "y", http_get=lambda u: 503)
    with pytest.raises(PreparationError, match="health"):
        s2.health()


def test_c_requires_extra_readiness_and_three_health_urls(tmp_path):
    seen = []
    s, *_ = make(tmp_path, scenario="C", http_get=lambda u: seen.append(u) or 200)
    with pytest.raises(PreparationError, match="readiness"):
        s.health()
    assert len(seen) == 3 and {u.split(":")[2][:4] for u in seen} == {"8002", "8003", "8004"}


def test_run_load_reads_phase_clock_and_env(tmp_path, monkeypatch):
    for name in ("COMMON_ENV", "TARGETS_FILE", "PROFILES_FILE"):
        monkeypatch.setenv(name, "/tmp/config-incorreta")
    started = []
    holder = {}
    def launch(args, env, cwd):
        holder.update(args=args, env=env)
        from tests.unit.experiment.test_load_validation import write_valid_evidence
        write_valid_evidence(holder["rd"])
        return FakeProc(holder["rd"])
    s, _, rd, _ = make(tmp_path, launch=launch)
    holder["rd"] = rd
    out = s.run_load(rd / "events.json", started.append)
    assert started == [123.5] and out.t0_monotonic == 123.5 and out.exit_code == 0
    e = holder["env"]
    assert e["COMMON_ENV"] == "common.env"
    assert e["TARGETS_FILE"] == "tests/config/targets.yaml"
    assert e["PROFILES_FILE"] == "tests/config/experiment_profiles.yaml"
    assert (e["SCENARIO"], e["PROFILE"], e["RUN_ID"]) == ("B", "perf_u50_high", "rid")
    assert holder["args"].count("--headless") == 1 and int(holder["args"][holder["args"].index("--stop-timeout") + 1]) >= 120


def test_run_load_nonzero_exit_and_missing_clock(tmp_path):
    holder = {}
    s, _, rd, _ = make(tmp_path, launch=lambda a, e, c: FakeProc(holder["rd"], code=1, write_clock=False))
    holder["rd"] = rd
    out = s.run_load(rd / "events.json", lambda t: None)
    assert out.exit_code == 1 and out.t0_monotonic is None and "ausente" in out.note


def test_verify_exit_codes_and_report(tmp_path):
    s, _, _, _ = make(tmp_path)
    v = s.verify()
    assert v.exit_code == 0 and v.report == {"violations": [], "drift": 0}


def test_run_load_uses_frozen_profiles(tmp_path):
    from dataclasses import replace
    from tests.experiment.freeze import FROZEN_PROFILES
    holder = {}
    def launch(args, env, cwd):
        holder["env"] = env
        from tests.unit.experiment.test_load_validation import write_valid_evidence
        write_valid_evidence(holder["rd"])
        return FakeProc(holder["rd"])
    steps, _, rd, _ = make(tmp_path, launch=launch)
    holder["rd"] = rd
    steps.cfg = replace(steps.cfg, extra={"profiles_file": FROZEN_PROFILES})
    outcome = steps.run_load(rd / "events.json", lambda _: None)
    assert outcome.exit_code == 0
    assert holder["env"]["PROFILES_FILE"] == FROZEN_PROFILES
