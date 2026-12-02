"""E3b - Runner de uma rodada. Orquestra; nao implementa regra de negocio nem verificacao propria.

Toda acao externa passa por `Steps` (injetavel): na execucao real, subprocessos com lista de
argumentos (sem shell) para ops.reset_environment / ops.seed_data / ops.verify_invariants e Locust.
Falha de preparacao impede a medicao. Artefatos nunca sao apagados (finally preserva o parcial).
"""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol, Sequence

from .config import ExperimentConfig
from .faults.timeline import FaultTimeline, TimelineError
from .manifest import RunRecorder, write_json_atomic
from .phases import PhasePlan
from .stabilization import StabilizationResult, VerifyResult, observe_stabilization


class PreparationError(RuntimeError):
    pass


@dataclass(slots=True)
class LoadOutcome:
    t0_monotonic: float | None      # inicio da carga (CLOCK_MONOTONIC compartilhado com o Locust)
    exit_code: int
    note: str | None = None


class Steps(Protocol):
    def validate_environment(self) -> None: ...
    def verify_identity(self) -> None: ...
    def ensure_only_scenario_active(self) -> None: ...
    def reset(self) -> None: ...
    def seed(self) -> Path: ...                         # retorna caminho de events.json
    def health(self) -> None: ...
    def start_collectors(self) -> None: ...
    def stop_collectors(self) -> None: ...
    def run_load(self, events_path: Path, on_started: Callable[[float], None]) -> LoadOutcome: ...
    def inject_fault(self, timeline: FaultTimeline) -> None: ...
    def verify(self) -> VerifyResult: ...


@dataclass
class RunnerSettings:
    require_official: bool = False
    stabilization_interval_s: float = 1.0
    stabilization_deadline_s: float = 180.0
    stabilization_consecutive: int = 2


class ExperimentRunner:
    def __init__(self, cfg: ExperimentConfig, recorder: RunRecorder, steps: Steps,
                 settings: RunnerSettings | None = None, *, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        self.cfg, self.rec, self.steps = cfg, recorder, steps
        self.settings = settings or RunnerSettings()
        self.clock, self.sleep = clock, sleep
        self.plan = PhasePlan.from_profile(cfg.profile)
        self.timeline: FaultTimeline | None = None
        self._fault_thread: threading.Thread | None = None
        self._fault_error: BaseException | None = None
        self._fault_cancel = threading.Event()


    # ---- preparacao: qualquer falha => failed_preparation e nenhuma medicao -------------
    def _prepare(self) -> Path:
        s = self.steps
        if self.settings.require_official and not self.cfg.profile.official_ready:
            raise PreparationError("rodada oficial exige perfil aprovado e calibrado; "
                                   f"pendente: {self.cfg.profile.status}, {self.cfg.profile.pending_calibration}")
        for name in ("validate_environment", "verify_identity", "ensure_only_scenario_active", "reset"):
            self.rec.mark_phase(name + "_start")
            getattr(s, name)()
        events = s.seed()
        self.rec.mark_phase("seed_done")
        s.health()
        self.rec.mark_phase("health_ok")
        return events

    def _schedule_fault(self, t0: float) -> None:
        fault = self.cfg.profile.fault
        if fault is None or fault.name == "http_duplicate":
            return                                  # duplicatas sao emitidas pelo workload (janela no perfil)
        self.timeline = FaultTimeline(fault.name, fault.duration_s, t0_monotonic=t0, clock=self.clock)
        at = t0 + self.plan.fault_time_s(fault.inject_at_s)

        def run():
            try:
                while self.clock() < at:
                    if self._fault_cancel.is_set():
                        return
                    self.sleep(min(0.05, max(at - self.clock(), 0)))

                if self._fault_cancel.is_set():
                    return

                self.steps.inject_fault(self.timeline)
            except BaseException as exc:            # registrado; nao derruba a carga em andamento
                self._fault_error = exc

        self._fault_thread = threading.Thread(target=run, name="fault-injector", daemon=False)
        self._fault_thread.start()

    def execute(self) -> str:
        # A publicação do estado terminal sucede a gravação das evidências.
        try:
            state = self._execute()
            if state == "finished":
                self.rec.set_state(state)
            return state
        except Exception as exc:
            message = f"Falha na finalização: {type(exc).__name__}: {exc}"
            print(message, file=sys.stderr)
            result = self.rec.manifest.get("result")
            if isinstance(result, dict):
                result["run_state"] = "invalid_instrumental"
            try:
                self.rec.add_error(message)
            except Exception as persist_error:
                print(f"Falha ao registrar erro: {persist_error}", file=sys.stderr)
            try:
                if self.rec.status["state"] not in (
                    "failed", "failed_preparation", "invalid_instrumental"
                ):
                    self.rec.set_state("invalid_instrumental", message)
            except Exception as persist_error:
                print(f"Falha ao registrar estado: {persist_error}", file=sys.stderr)
            return "invalid_instrumental"

    def _execute(self) -> str:
        rec, cfg = self.rec, self.cfg
        collectors_started = False
        stab: StabilizationResult | None = None
        stab_t0: float | None = None
        verify_result: VerifyResult | None = None
        load: LoadOutcome | None = None
        final_state = "failed"
        try:
            rec.set_state("preparing")
            try:
                events = self._prepare()
                collectors_started = True          # parar sempre, mesmo se o start falhar no meio
                self.steps.start_collectors()
            except Exception as exc:
                rec.add_error(f"preparacao: {type(exc).__name__}: {exc}")
                rec.set_state("failed_preparation", str(exc))
                final_state = "failed_preparation"
                return final_state                  # medicao NUNCA inicia

            rec.set_state("running")
            load = self.steps.run_load(events, self._schedule_fault)
            rec.mark_phase("load_finished", exit_code=load.exit_code)
            self._fault_cancel.set()

            if self._fault_thread is not None:
                self._fault_thread.join(
                    timeout=cfg.profile.drain_deadline_s + 180
                )

                if self._fault_thread.is_alive():
                    rec.add_error(
                        "fault intervention still active after deadline"
                    )
                    rec.set_state(
                        "invalid_instrumental",
                        "fault intervention still active",
                    )
                    final_state = "invalid_instrumental"
                    return final_state

            instrumental_errors = []

            if self._fault_error is not None:
                instrumental_errors.append(
                    f"fault injection: "
                    f"{type(self._fault_error).__name__}: "
                    f"{self._fault_error}"
                )

            fault = cfg.profile.fault

            if fault is not None and fault.name != "http_duplicate":
                required = (
                    ("intervention_start", "ready_effective")
                    if fault.name == "amqp_duplicate"
                    else (
                        "intervention_start",
                        "unavailability_confirmed",
                        "restore_start",
                        "ready_effective",
                    )
                )

                marks = (
                    self.timeline.marks
                    if self.timeline is not None
                    else {}
                )

                missing = [
                    event for event in required
                    if event not in marks
                ]

                if missing:
                    instrumental_errors.append(
                        f"missing fault evidence: {missing}"
                    )

            if load.exit_code != 0 or load.t0_monotonic is None:
                instrumental_errors.append(
                    f"load failed: exit={load.exit_code}; "
                    f"note={load.note}"
                )

            if instrumental_errors:
                for error in instrumental_errors:
                    rec.add_error(error)

                rec.set_state(
                    "invalid_instrumental",
                    "; ".join(instrumental_errors),
                )

                final_state = "invalid_instrumental"
                return final_state

            rec.set_state("stabilizing")
            stab_t0 = self.clock()
            stab = observe_stabilization(
                self.steps.verify, scenario=cfg.scenario,
                required_consecutive=self.settings.stabilization_consecutive,
                interval_s=self.settings.stabilization_interval_s,
                deadline_s=self.settings.stabilization_deadline_s,
                clock=self.clock, sleep=self.sleep, sink=rec.run_dir / "stabilization.jsonl")
            if self.timeline is not None:
                self.timeline.note(
                    "Post-load stabilization is not a "
                    "measurement of recovery during load."
                )
            rec.set_state("verifying")
            verify_result = self.steps.verify()      # auditoria final em quiescencia

            if (
                verify_result.exit_code not in (0, 1)
                or verify_result.report is None
                or verify_result.error is not None
            ):
                rec.add_error("final verification is inconclusive")
                rec.set_state(
                    "invalid_instrumental",
                    "final verification is inconclusive",
                )
                final_state = "invalid_instrumental"
                return final_state

            if collectors_started:
                collectors_started = False

                try:
                    self.steps.stop_collectors()
                except Exception as exc:
                    rec.add_error(f"collectors: {exc}")
                    rec.set_state(
                        "invalid_instrumental",
                        "collector finalization failed",
                    )
                    final_state = "invalid_instrumental"
                    return final_state

            final_state = "finished"
            return final_state
        except Exception as exc:
            rec.add_error(f"{type(exc).__name__}: {exc}")
            try:
                rec.set_state("failed", str(exc))
            except Exception:
                pass
            final_state = "failed"
            return final_state
        finally:
            self._fault_cancel.set()

            if (
                self._fault_thread is not None
                and self._fault_thread.is_alive()
            ):
                self._fault_thread.join(
                    timeout=cfg.profile.drain_deadline_s + 180
                )

                if self._fault_thread.is_alive():
                    rec.add_error(
                        "fault intervention still active; "
                        "manual recovery may be required"
                    )

            if collectors_started:
                try:
                    self.steps.stop_collectors()
                except Exception as exc:
                    rec.add_error(f"coletores: {exc}")
            self._persist(stab, verify_result, load, final_state, stab_t0)

    def _mark_timeline(self, stab: StabilizationResult, offset_base: float) -> None:
        tl = self.timeline
        if tl is None:
            return
        for event, off in (("first_consistent_observation", stab.first_consistent_offset_s),
                           ("convergence_confirmed", stab.confirmed_offset_s)):
            if off is None:
                tl.note(f"{event} nao observado (estado {stab.state})")
                continue
            try:
                tl.mark(event, offset_s=off + offset_base)
            except TimelineError as exc:
                tl.note(f"{event} nao registrado: {exc}")

    def _persist(self, stab, verify_result, load, final_state, stab_t0) -> None:
        d = self.rec.run_dir
        if self.timeline is not None:
            write_json_atomic(d / "fault_timeline.json", self.timeline.to_dict())
        if verify_result is not None:
            write_json_atomic(d / "verify_invariants.json",
                              {"exit_code": verify_result.exit_code, "report": verify_result.report,
                               "error": verify_result.error})
        resources = d / "container_resources.json"
        if resources.exists():
            payload = json.loads(resources.read_text(encoding="utf-8"))
            self.rec.manifest["images"] = payload["images"]
            self.rec.manifest["resource_limits"] = payload["resource_limits"]
        stabilization = None
        if stab is not None:
            offset = (stab_t0 - load.t0_monotonic
                      if stab_t0 is not None and load is not None
                      and load.t0_monotonic is not None else None)
            after_measure = (offset + stab.confirmed_offset_s - self.plan.measure_end_s
                             if offset is not None and stab.confirmed_offset_s is not None else None)
            stabilization = {
                "state": stab.state, "observations": len(stab.observations),
                "first_consistent_offset_s": stab.first_consistent_offset_s,
                "confirmed_offset_s": stab.confirmed_offset_s,
                "overbooking_seen": stab.overbooking_seen,
                "violations_seen": stab.violations_seen,
                "deadline_s": stab.deadline_s,
                "offset_origin": "post_load_observation_start",
                "observation_start_load_offset_s": offset,
                "confirmed_since_measure_end_s": after_measure,
            }
        self.rec.manifest["result"] = {
            "run_state": final_state,
            "stabilization": stabilization,
            "final_verify_exit_code": None if verify_result is None else verify_result.exit_code,
            "load_exit_code": None if load is None else load.exit_code,
        }
        write_json_atomic(d / "manifest.json", self.rec.manifest)


# --------------------------------------------------------------------------------------
# Comandos reais (sem shell). Construcao testada; execucao depende do ambiente WSL/Docker.
# --------------------------------------------------------------------------------------
def ops_command(module: str, scenario: str, *extra: str) -> list[str]:
    if module not in ("reset_environment", "seed_data", "verify_invariants"):
        raise ValueError("modulo ops nao permitido")
    return [sys.executable, "-m", f"ops.{module}", "--scenario", scenario, *extra]


def seed_command(scenario: str, events: int, capacity: int, price: str, output: Path) -> list[str]:
    return ops_command("seed_data", scenario, "--events", str(events), "--capacity", str(capacity),
                       "--price", str(price), "--output", str(output))


def verify_command(scenario: str, output: Path, *extra: str) -> list[str]:
    return ops_command("verify_invariants", scenario, "--output", str(output), *extra)


def locust_command(locustfile: Path, *, users: int, spawn_rate: float, run_time_s: float,
                   stop_timeout_s: float, csv_prefix: Path) -> list[str]:
    return [sys.executable, "-m", "locust", "-f", str(locustfile), "--headless",
            "--users", str(users), "--spawn-rate", str(spawn_rate), "--run-time", f"{int(run_time_s)}s",
            "--stop-timeout", str(int(stop_timeout_s)), "--csv", str(csv_prefix), "--only-summary", "--exit-code-on-error", "0"]


def run_subprocess(args: Sequence[str], *, timeout: float, env: Mapping[str, str] | None = None,
                   cwd: Path | None = None) -> subprocess.CompletedProcess:
    if isinstance(args, str):
        raise TypeError("args deve ser lista (sem shell)")
    return subprocess.run(list(args), capture_output=True, text=True, timeout=timeout, shell=False,
                          env=None if env is None else dict(env), cwd=cwd)
