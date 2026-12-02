"""E2c - Locust: mesmo workload nos tres cenarios (E2). NAO validado no ambiente de desenvolvimento
do assistente (sem Locust/gevent); a logica esta em tests/experiment/* (testada).

Configuracao por variaveis de ambiente (o runner as define):
  SCENARIO, PROFILE, REPETITION, RUN_ID, RUN_DIR, EVENTS_FILE,
  COMMON_ENV (padrao: common.env), TARGETS_FILE, PROFILES_FILE.
Executar (headless) pelo runner: locust -f tests/performance/locustfile.py --headless --stop-timeout 120 ...
O cliente HTTP e o do proprio Locust (gevent); nao ha asyncio aqui.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import gevent
from locust import HttpUser, LoadTestShape, events, task

from tests.experiment.collectors.generator import GeneratorSampler
from tests.experiment.config import ContractParams, build_config, load_profiles
from tests.experiment.flow import FlowSettings, HttpResult, PurchaseFlow
from tests.experiment.phases import MEASURE, AdmissionGate, PhasePlan
from tests.experiment.records import (
    PURCHASE_COLUMNS, REQUEST_COLUMNS, CsvSink,
)
from tests.experiment.routing import load_router
from tests.experiment.workload import WorkloadGenerator, load_events

_ROOT = Path(os.environ.get("REPO_ROOT", "."))
_state: dict = {}


def _env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"variavel de ambiente obrigatoria ausente: {name}")
    return value


def _setup() -> None:
    contract = ContractParams.from_env_file(_ROOT / _env("COMMON_ENV", "common.env"))
    profiles = load_profiles(_ROOT / _env("PROFILES_FILE", "tests/config/experiment_profiles.yaml"), contract)
    cfg = build_config(scenario=_env("SCENARIO"), profile_name=_env("PROFILE"), profiles=profiles,
                       contract=contract, repetition=int(_env("REPETITION", "0")))
    events_ = load_events(Path(_env("EVENTS_FILE")), expected_count=cfg.profile.events)
    plan = PhasePlan.from_profile(cfg.profile)
    _state.update(
        cfg=cfg, plan=plan, gate=AdmissionGate(plan),
        router=load_router(_ROOT / _env("TARGETS_FILE", "tests/config/targets.yaml"), cfg.scenario),
        generator=WorkloadGenerator(cfg.load_seed, cfg.profile, events_, contract.e2e_sample_rate),
        settings=FlowSettings(contract.poll_interval_ms, contract.poll_timeout_s,
                              contract.client_timeout_s, _env("RUN_ID")),
        run_dir=Path(_env("RUN_DIR")),
    )


@events.test_start.add_listener
def _on_start(environment, **_):
    _setup()
    d = _state["run_dir"]
    _state["purchases"] = CsvSink(d / "purchases.csv", PURCHASE_COLUMNS)
    _state["requests"] = CsvSink(d / "requests.csv", REQUEST_COLUMNS)
    _state["t0"] = time.monotonic()
    _state["gate"].start(_state["t0"])
    # CLOCK_MONOTONIC e compartilhado entre processos no Linux: o runner usa este t0 para agendar falhas.
    from tests.experiment.manifest import write_json_atomic
    write_json_atomic(d / "phase_clock.json", {"t0_monotonic": _state["t0"],
                                               "t0_wall": time.time(), "scenario": _state["cfg"].scenario})
    _state["env"] = environment
    _state["normal_shape_end"] = False
    _state["generator_sampler"] = GeneratorSampler(
        d / "generator_stats.csv", _state["t0"]
    )


@events.test_stop.add_listener
def _on_stop(environment, **_):
    for key in ("purchases", "requests", "generator_sampler"):
        if key in _state:
            _state[key].close()

    from tests.experiment.manifest import write_json_atomic

    gate = _state["gate"]

    write_json_atomic(
        _state["run_dir"] / "load_completion.json",
        {
            "normal_shape_end": _state["normal_shape_end"],
            "elapsed_s": gate.elapsed(),
            "inflight": gate.inflight,
            "admitted": dict(gate.admitted),
            "purchase_rows": _state["purchases"].rows,
            "request_rows": _state["requests"].rows,
        },
    )


class _LocustTransport:
    def __init__(self, client):
        self.client = client

    def request(self, method, url, *, name, json=None, headers=None, timeout):
        with self.client.request(method, url, name=name, json=json, headers=headers,
                                 timeout=timeout, catch_response=True) as resp:
            status = resp.status_code or None          # 0 => erro de transporte/timeout
            try:
                body = resp.json() if status else None
            except Exception:
                body = None
            error = None if status else str(getattr(resp, "error", None) or "transport_error")
            if status is None or status >= 500:
                resp.failure(error or f"HTTP {status}")
            else:
                resp.success()                          # 4xx de negocio (OUT_OF_STOCK etc.) nao e falha do Locust
            return HttpResult(status, body, dict(resp.headers) if status else {}, error)


class PurchaseUser(HttpUser):
    host = "http://localhost"          # URLs absolutas vem do Router
    def wait_time(self) -> float:
        return _state["cfg"].profile.wait_ms / 1000.0

    def on_start(self):
        s = _state
        self.flow = PurchaseFlow(
            s["router"], _LocustTransport(self.client), s["settings"],
            on_request=s["requests"].write, clock=time.monotonic, sleep=gevent.sleep, t0=s["t0"])

    @task
    def purchase(self):
        s = _state
        gate, plan, gen = s["gate"], s["plan"], s["generator"]
        phase = gate.try_admit()
        if phase is None:                # admissao encerrada: usuario ocioso ate o fim da drenagem
            gevent.sleep(0.05)
            return
        jobs = []
        try:
            op = gen.next_operation()
            deadline_abs = s["t0"] + plan.total_s
            if gen.should_issue_catalog_query(op.n):
                self.flow.catalog_query(phase)
            phase = gate.refresh_admission(phase)
            if phase is None:
                return
            fault = s["cfg"].profile.fault
            if fault and fault.name == "http_duplicate" and op.duplicate_candidate and phase == MEASURE:
                start = plan.fault_time_s(fault.inject_at_s)
                if start <= gate.elapsed() < start + fault.duplicate_window_s:
                    # Agenda antes da original; ambas podem progredir durante I/O.
                    jobs.append(gevent.spawn(self._duplicate, op, phase, deadline_abs))
            rec = self.flow.run_purchase(op, phase, deadline_abs=deadline_abs)
            self._record_purchase(rec)
            self._fire_e2e(rec)
        finally:
            try:
                gevent.joinall(jobs, raise_error=True)
            finally:
                gate.finish()

    def _duplicate(self, op, phase, deadline_abs):
        rec = self.flow.run_purchase(op, phase, attempt_kind="duplicate", attempt_index=1,
                                     deadline_abs=deadline_abs)
        self._record_purchase(rec)

    @staticmethod
    def _record_purchase(rec):
        s = _state
        elapsed = s["gate"].elapsed()
        rec.completed_in_drain = (
            not rec.censored
            and s["plan"].measure_end_s <= elapsed <= s["plan"].total_s
        )
        s["purchases"].write(rec)

    @staticmethod
    def _fire_e2e(rec):
        """Evento sintetico separavel (request_type='E2E'); a analise o exclui do RPS HTTP."""
        if rec.e2e_latency_ms is not None:
            _state["env"].events.request.fire(
                request_type="E2E", name="e2e_purchase", response_time=rec.e2e_latency_ms,
                response_length=0, exception=None, context={})


class ExperimentShape(LoadTestShape):
    """Rampa linear; mantem a carga ate a drenagem; encerra quando nada resta em andamento."""

    def tick(self):
        s = _state
        if "plan" not in s:
            return 0, 1
        plan, gate = s["plan"], s["gate"]
        t = gate.elapsed()
        s["generator_sampler"].sample(s["env"].runner.user_count)
        if t < plan.measure_end_s:
            return plan.target_users(t), max(plan.ramp_per_s, 1)
        gate.close()
        if gate.inflight == 0 or t >= plan.total_s:
            s["normal_shape_end"] = True
            return None
        return plan.users, max(plan.ramp_per_s, 1)
