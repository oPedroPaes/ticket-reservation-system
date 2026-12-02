import json
from threading import Event
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pytest

from tests.experiment.config import ContractParams, build_config, load_profiles
from tests.experiment.manifest import RunRecorder, build_manifest, create_run_dir
from tests.experiment.matrix import RunSpec, build_matrix, execute_matrix, scenario_order, summarize
from tests.experiment.runner import (
    ExperimentRunner, LoadOutcome, RunnerSettings, locust_command, ops_command, run_subprocess,
    seed_command, verify_command,
)
from tests.experiment.stabilization import VerifyResult
from tests.unit.experiment.test_config import ENV, PROFILES

NOW = datetime(2026, 12, 1, tzinfo=timezone.utc)
C = ContractParams.from_env_values(ENV)
PROFS = load_profiles(PROFILES, C)


def test_matrix_counts_match_v04_168():
    sel = ["perf_u50_high", "perf_u50_low", "perf_u200_high", "perf_u200_low", "perf_u500_high",
           "perf_u500_low", "finite_u500", "fault_http_duplicate", "fault_payment_slow",
           "fault_payment_unavailable", "fault_app_kill", "fault_postgres_restart",
           "fault_redis_restart", "fault_payment_worker_short", "fault_payment_worker_long",
           "fault_amqp_duplicate", "fault_broker_offline"]
    m = build_matrix(PROFS, sel)
    assert summarize(m)["total"] == 168
    assert sum(1 for s in m if s.profile.startswith("perf")) == 90
    assert sum(1 for s in m if s.profile == "finite_u500") == 15
    assert sum(1 for s in m if s.profile == "fault_redis_restart") == 6
    assert sum(1 for s in m if s.profile.startswith(("fault_payment_worker", "fault_amqp", "fault_broker"))) == 12
    assert len({s.key for s in m}) == 168


def test_rotation_interleaved_and_paired():
    m = build_matrix(PROFS, ["perf_u50_high"])
    blocks = {}
    for s in m:
        blocks.setdefault(s.block, []).append(s.scenario)
    assert ["".join(v) for v in blocks.values()] == ["ABC", "BCA", "CAB", "ABC", "BCA"]
    # cada bloco = mesma configuracao e repeticao (pareado)
    assert all(len({(s.profile, s.repetition) for s in m if s.block == b}) == 1 for b in blocks)
    red = build_matrix(PROFS, ["fault_redis_restart"])
    assert ["".join(s.scenario for s in red if s.block == b) for b in (0, 1, 2)] == ["BC", "CB", "BC"]
    assert scenario_order(["C"], 5) == ["C"]
    with pytest.raises(ValueError):
        build_matrix(PROFS, ["nope"])


def test_execute_matrix_journal_resume_and_failure_isolation(tmp_path):
    specs = build_matrix(PROFS, ["fault_redis_restart"])
    seen = []

    def one(s):
        seen.append(s.key)
        if s.key.endswith("r1|B"):
            raise RuntimeError("x")
        return "failed" if s.key.endswith("r0|C") else "finished"

    j = tmp_path / "j.jsonl"
    res = execute_matrix(specs, one, journal=j)
    assert len(res) == 6 and res["fault_redis_restart|r1|B"].startswith("executor_error")
    seen.clear()
    execute_matrix(specs, lambda s: (seen.append(s.key), "finished")[1], journal=j)
    assert set(seen) == {"fault_redis_restart|r0|C", "fault_redis_restart|r1|B"}   # so os nao concluidos
    stop = execute_matrix(specs, lambda s: "failed", journal=tmp_path / "k.jsonl", stop_on_failure=True)
    assert len(stop) == 1


# ---------------- runner ------------------------------------------------------------
class FakeSteps:
    def __init__(self, tmp, *, fail_at=None, load_code=0, verify_seq=None, clk=None):
        self.log, self.fail_at, self.tmp, self.clk = [], fail_at, tmp, clk
        self.load_code = load_code
        self.expect_fault = False
        self.fault_done = Event()
        self.verify_seq = verify_seq or [VerifyResult(0, {
            "violations": [],
            "overbooking": 0,
            "drift": 0,
            "status_counts": {"PENDING_PAYMENT": 0},
        })] * 20

    def _step(self, name):
        self.log.append(name)
        if self.fail_at == name:
            raise RuntimeError(f"{name} falhou")

    def validate_environment(self): self._step("validate_environment")
    def verify_identity(self): self._step("verify_identity")
    def ensure_only_scenario_active(self): self._step("ensure_only_scenario_active")
    def reset(self): self._step("reset")
    def seed(self): self._step("seed"); return self.tmp / "events.json"
    def health(self): self._step("health")
    def start_collectors(self): self._step("start_collectors")
    def stop_collectors(self): self._step("stop_collectors")

    def run_load(self, events_path, on_started):
        self._step("run_load")
        on_started(1000.0)
        if self.clk is not None:
            self.clk.t = max(self.clk.t, 1300.0)       # a carga (e a falha agendada) terminou
        if self.expect_fault:
            assert self.fault_done.wait(timeout=2)
        import time as _t; _t.sleep(0.05)               # deixa a thread do injetor observar o relogio
        return LoadOutcome(1000.0, self.load_code)

    def inject_fault(self, timeline):
        try:
            self._step("inject_fault")

            timeline.mark("intervention_start", offset_s=110)
            timeline.mark("unavailability_confirmed", offset_s=110)
            timeline.mark("restore_start", offset_s=120)
            timeline.mark("ready_effective", offset_s=125)
        finally:
            self.fault_done.set()

    def verify(self):
        self._step("verify")
        return self.verify_seq.pop(0) if len(self.verify_seq) > 1 else self.verify_seq[0]


class Clk:
    t = 1000.0
    def __call__(self): return self.t
    def sleep(self, s): self.t += s


def make_runner(tmp_path, profile="fault_redis_restart", scenario="B", **kw):
    cfg = build_config(scenario=scenario, profile_name=profile, profiles=PROFS, contract=C)
    d = create_run_dir(tmp_path, "run1")
    rec = RunRecorder(d, build_manifest(cfg, "run1", created_at=NOW, system_commit=None, infra_commit=None))
    clk = Clk()
    steps = FakeSteps(tmp_path, clk=clk, **{k: v for k, v in kw.items() if k in ("fail_at", "load_code", "verify_seq")})
    steps.expect_fault = (
        cfg.profile.fault is not None
        and cfg.profile.fault.name != "http_duplicate"
    )
    runner = ExperimentRunner(cfg, rec, steps, kw.get("settings"), clock=clk, sleep=clk.sleep)
    return runner, steps, d


@pytest.mark.parametrize("fail", ["validate_environment", "verify_identity", "ensure_only_scenario_active",
                                  "reset", "seed", "health", "start_collectors"])
def test_preparation_failure_blocks_measurement(tmp_path, fail):
    r, steps, d = make_runner(tmp_path, fail_at=fail)
    assert r.execute() == "failed_preparation"
    assert "run_load" not in steps.log and "verify" not in steps.log
    st = json.loads((d / "run_status.json").read_text())
    assert st["state"] == "failed_preparation"
    assert (d / "manifest.json").exists()                       # artefatos preservados
    if fail == "start_collectors":
        assert "stop_collectors" in steps.log                   # nada fica ligado


def test_order_and_happy_path_with_fault_timeline(tmp_path):
    r, steps, d = make_runner(tmp_path)
    assert r.execute() == "finished"
    assert steps.log[:7] == ["validate_environment", "verify_identity", "ensure_only_scenario_active",
                             "reset", "seed", "health", "start_collectors"]
    assert "inject_fault" in steps.log
    tl = json.loads((d / "fault_timeline.json").read_text())
    assert tl["marks"]["unavailability_confirmed"] is not None
    assert tl["marks"]["ready_effective"] is not None
    assert tl["marks"]["convergence_confirmed"] is None
    assert tl["time_to_convergence_s"] is None
    man = json.loads((d / "manifest.json").read_text())
    assert man["result"]["stabilization"]["state"] == "converged"
    assert (d / "stabilization.jsonl").exists() and (d / "verify_invariants.json").exists()
    assert steps.log[-1] == "stop_collectors"


def test_load_failure_is_invalid_instrumental_and_preserves_data(tmp_path):
    r, steps, d = make_runner(tmp_path, profile="perf_u50_high", load_code=1)
    assert r.execute() == "invalid_instrumental"
    assert "verify" not in steps.log
    assert json.loads((d / "manifest.json").read_text())["result"]["load_exit_code"] == 1


def test_non_convergence_is_a_finished_run_with_recorded_result(tmp_path):
    bad = [VerifyResult(1, {"violations": [{"code": "X"}], "overbooking": 3, "drift": 0})]
    r, _, d = make_runner(tmp_path, profile="perf_u50_high", verify_seq=bad,
                          settings=RunnerSettings(stabilization_deadline_s=3, stabilization_interval_s=1))
    assert r.execute() == "finished"
    res = json.loads((d / "manifest.json").read_text())["result"]
    assert res["stabilization"]["state"] == "violation" and res["stabilization"]["overbooking_seen"]
    assert res["final_verify_exit_code"] == 1


def test_official_run_refused_for_proposed_profile(tmp_path):
    r, steps, _ = make_runner(tmp_path, profile="perf_u50_high", settings=RunnerSettings(require_official=True))
    assert r.execute() == "failed_preparation" and "reset" not in steps.log


def test_unexpected_exception_after_load_keeps_artifacts(tmp_path):
    r, steps, d = make_runner(tmp_path, profile="perf_u50_high")
    steps.verify = lambda: (_ for _ in ()).throw(RuntimeError("verifier down"))
    assert r.execute() == "failed"
    assert (d / "manifest.json").exists() and "stop_collectors" in steps.log


def test_commands_are_arg_lists_without_shell(tmp_path):
    assert ops_command("reset_environment", "C")[1:] == ["-m", "ops.reset_environment", "--scenario", "C"]
    with pytest.raises(ValueError):
        ops_command("drop_everything", "A")
    s = seed_command("B", 10, 1000, "100.00", tmp_path / "events.json")
    assert s[3:5] == ["--scenario", "B"] and "--capacity" in s and all(isinstance(x, str) for x in s)
    assert verify_command("A", tmp_path / "v.json", "--grace-seconds", "1")[-2:] == ["--grace-seconds", "1"]
    lc = locust_command(Path("tests/performance/locustfile.py"), users=500, spawn_rate=10, run_time_s=290,
                        stop_timeout_s=120, csv_prefix=tmp_path / "locust")
    assert "--headless" in lc and lc[lc.index("--stop-timeout") + 1] == "120"
    with pytest.raises(TypeError):
        run_subprocess("echo hi; rm -rf /", timeout=1)
    out = run_subprocess(["python3", "-c", "print('ok;rm')"], timeout=10)
    assert out.stdout.strip() == "ok;rm"


def test_fault_failure_invalidates_run(tmp_path):
    r, steps, d = make_runner(
        tmp_path, fail_at="inject_fault",
    )

    assert r.execute() == "invalid_instrumental"
    assert "verify" not in steps.log
    assert "stop_collectors" in steps.log

    manifest = json.loads(
        (d / "manifest.json").read_text()
    )

    assert any(
        "fault injection" in error
        for error in manifest["errors"]
    )


def test_missing_fault_evidence_invalidates_run(tmp_path):
    r, steps, d = make_runner(tmp_path)

    def incomplete(timeline):
        timeline.mark(
            "intervention_start", offset_s=110
        )
        steps.fault_done.set()

    steps.inject_fault = incomplete

    assert r.execute() == "invalid_instrumental"

    manifest = json.loads(
        (d / "manifest.json").read_text()
    )

    assert any(
        "missing fault evidence" in error
        for error in manifest["errors"]
    )


def test_inconclusive_final_audit_invalidates_run(tmp_path):
    good = VerifyResult(
        0,
        {"violations": [], "overbooking": 0, "drift": 0},
    )

    r, steps, d = make_runner(
        tmp_path,
        profile="perf_u50_high",
        verify_seq=[
            good,
            good,
            VerifyResult(2, None, "verifier unavailable"),
        ],
    )

    assert r.execute() == "invalid_instrumental"
    assert "stop_collectors" in steps.log

    result = json.loads(
        (d / "verify_invariants.json").read_text()
    )

    assert result["exit_code"] == 2


def test_collector_finalization_failure_invalidates_run(tmp_path):
    r, steps, d = make_runner(
        tmp_path,
        profile="perf_u50_high",
        fail_at="stop_collectors",
    )

    assert r.execute() == "invalid_instrumental"
    assert steps.log.count("stop_collectors") == 1


def test_amqp_intervention_requires_no_fake_outage(
    tmp_path,
):
    r, steps, d = make_runner(
        tmp_path,
        profile="fault_amqp_duplicate",
        scenario="C",
        verify_seq=[
            VerifyResult(
                0,
                {
                    "violations": [],
                    "overbooking": 0,
                    "drift": 0,
                    "dlq_messages": 0,
                    "unroutable_messages": 0,
                },
            )
        ],
    )

    def inject(timeline):
        timeline.mark(
            "intervention_start", offset_s=110
        )

        timeline.mark(
            "ready_effective", offset_s=111
        )

        steps.fault_done.set()

    steps.inject_fault = inject

    assert r.execute() == "finished"

    timeline = json.loads(
        (d / "fault_timeline.json").read_text()
    )

    assert timeline["observed_unavailable_s"] is None
    assert timeline["marks"]["restore_start"] is None
    assert timeline["marks"]["unavailability_confirmed"] is None


def test_verified_container_resources_in_manifest(tmp_path):
    r, steps, d = make_runner(tmp_path, profile="perf_u50_high")
    payload = {"images": {"app": "sha256:abc"},
               "resource_limits": {"app": {"nano_cpus": 1000000000, "memory_bytes": 1000}}}
    original_start = steps.start_collectors

    def start():
        original_start()
        (d / "container_resources.json").write_text(json.dumps(payload))

    steps.start_collectors = start
    assert r.execute() == "finished"
    manifest = json.loads((d / "manifest.json").read_text())
    assert manifest["images"] == payload["images"]
    assert manifest["resource_limits"] == payload["resource_limits"]


@pytest.mark.parametrize("artifact", ["manifest.json", "verify_invariants.json"])
def test_final_artifact_failure_never_reports_finished(tmp_path, monkeypatch, artifact):
    from tests.experiment import runner as module

    r, _, d = make_runner(tmp_path, profile="perf_u50_high")
    original = module.write_json_atomic

    def fail(path, payload, **kw):
        if path.name == artifact:
            raise OSError("disk failure")
        return original(path, payload, **kw)

    monkeypatch.setattr(module, "write_json_atomic", fail)
    assert r.execute() == "invalid_instrumental"
    assert json.loads((d / "run_status.json").read_text())["state"] == "invalid_instrumental"
    manifest = json.loads((d / "manifest.json").read_text())
    assert any("disk failure" in error for error in manifest["errors"])
    assert (manifest.get("result") or {}).get("run_state") != "finished"


def test_final_status_failure_preserves_invalid_state(tmp_path, monkeypatch):
    from tests.experiment import manifest as module

    r, _, d = make_runner(tmp_path, profile="perf_u50_high")
    original = module.write_json_atomic

    def fail(path, payload, **kw):
        if path.name == "run_status.json" and payload["state"] == "finished":
            raise OSError("status write failed")
        return original(path, payload, **kw)

    monkeypatch.setattr(module, "write_json_atomic", fail)
    assert r.execute() == "invalid_instrumental"
    assert json.loads((d / "run_status.json").read_text())["state"] == "invalid_instrumental"
    assert json.loads((d / "manifest.json").read_text())["result"]["run_state"] == "invalid_instrumental"


def test_stabilization_records_both_temporal_references(tmp_path):
    r, _, d = make_runner(tmp_path, profile="perf_u50_high")
    assert r.execute() == "finished"
    s = json.loads((d / "manifest.json").read_text())["result"]["stabilization"]
    assert s["offset_origin"] == "post_load_observation_start"
    assert s["confirmed_since_measure_end_s"] == pytest.approx(
        s["observation_start_load_offset_s"] + s["confirmed_offset_s"] - r.plan.measure_end_s
    )
    assert s["deadline_s"] == 180
