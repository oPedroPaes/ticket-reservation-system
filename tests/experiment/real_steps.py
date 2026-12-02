"""E3b - Implementacao real de Steps (subprocessos). A construcao dos comandos e a logica de controle sao
testadas; a EXECUCAO contra Docker/PostgreSQL/Redis/Locust so pode ser validada no ambiente do Pedro."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from typing import Callable, Mapping

from .config import ExperimentConfig
from .phases import PhasePlan
from .routing import Router
from .runner import (
    LoadOutcome, PreparationError, ops_command, locust_command, run_subprocess, seed_command, verify_command,
)
from .stabilization import VerifyResult


def http_get_status(url: str, timeout: float = 5.0) -> int | None:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as r:  # noqa: S310 - URL vem do Router/targets
            return r.status
    except urllib.error.HTTPError as exc:
        return exc.code
    except Exception:
        return None


class RealSteps:
    def __init__(self, cfg: ExperimentConfig, router: Router, run_dir: Path, repo_root: Path, *,
                 capacity: int | None = None, price: str | None = None,
                 run_id: str, locustfile: Path | None = None,
                 check_environment: Callable[[], None] | None = None,
                 check_identity: Callable[[], None] | None = None,
                 check_only_scenario: Callable[[], None] | None = None,
                 extra_readiness: Callable[[], None] | None = None,
                 collectors_start: Callable[[], None] = lambda: None,
                 collectors_stop: Callable[[], None] = lambda: None,
                 fault_runner: Callable[[object], None] | None = None,
                 collectors_on_load: Callable[[float], None] | None = None,
                 launch: Callable[..., subprocess.Popen] | None = None,
                 http_get: Callable[[str], int | None] = http_get_status,
                 run: Callable[..., subprocess.CompletedProcess] = run_subprocess,
                 clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], None] = time.sleep,
                 op_timeout_s: float = 600.0, health_timeout_s: float = 90.0):
        self.cfg, self.router, self.run_dir, self.root = cfg, router, Path(run_dir), Path(repo_root)
        self.capacity = capacity if capacity is not None else cfg.profile.capacity
        self.price = price if price is not None else cfg.profile.price
        self.run_id = run_id
        self.locustfile = locustfile or Path("tests/performance/locustfile.py")
        self._chk_env, self._chk_id, self._chk_only = check_environment, check_identity, check_only_scenario
        self._extra_ready = extra_readiness
        self._collectors_on_load = collectors_on_load
        self._cstart, self._cstop, self._fault = collectors_start, collectors_stop, fault_runner
        self._launch = launch or (lambda args, env, cwd: subprocess.Popen(
            list(args), env=env, cwd=cwd, shell=False, stdout=open(self.run_dir / "logs" / "locust.out", "w"),
            stderr=subprocess.STDOUT, text=True))
        self._http_get, self._run, self._clock, self._sleep = http_get, run, clock, sleep
        self.op_timeout_s, self.health_timeout_s = op_timeout_s, health_timeout_s
        self.plan = PhasePlan.from_profile(cfg.profile)

    # --- preparacao ---------------------------------------------------------------
    def validate_environment(self):
        if self.capacity is None or self.price is None:
            raise PreparationError("capacity/price pendentes de calibracao: informe-os explicitamente (piloto)")
        if self._chk_env:
            self._chk_env()

    def verify_identity(self):
        if self._chk_id is None:
            raise PreparationError("verificacao de identidade do ambiente nao configurada (SafeDocker/sondas)")
        self._chk_id()

    def ensure_only_scenario_active(self):
        if self._chk_only is None:
            raise PreparationError("verificacao 'somente o cenario selecionado ativo' nao configurada")
        self._chk_only()

    def _ops(self, args):
        r = self._run(args, timeout=self.op_timeout_s, cwd=self.root)
        (self.run_dir / "logs" / f"{Path(args[2]).name if len(args) > 2 else 'ops'}.log").write_text(
            (r.stdout or "") + "\n--stderr--\n" + (r.stderr or ""), encoding="utf-8")
        return r

    def reset(self):
        r = self._ops(ops_command("reset_environment", self.cfg.scenario))
        if r.returncode != 0:
            raise PreparationError(f"ops.reset_environment retornou {r.returncode}")

    def seed(self) -> Path:
        out = self.run_dir / "events.json"
        r = self._ops(seed_command(self.cfg.scenario, self.cfg.profile.events, int(self.capacity),
                                   str(self.price), out))
        if r.returncode != 0 or not out.exists():
            raise PreparationError(f"ops.seed_data retornou {r.returncode}")
        return out

    def health(self):
        deadline = self._clock() + self.health_timeout_s
        pending = dict(self.router.health_urls())
        while pending:
            for name, url in list(pending.items()):
                if self._http_get(url) == 200:
                    del pending[name]
            if not pending:
                break
            if self._clock() >= deadline:
                raise PreparationError(f"health nao ficou OK: {sorted(pending)}")
            self._sleep(0.5)
        if self._extra_ready:
            self._extra_ready()        # prontidao de workers/broker (C): health HTTP nao basta
        elif self.cfg.scenario == "C":
            raise PreparationError("C exige readiness de workers/broker (extra_readiness) alem do health HTTP")

    def start_collectors(self): self._cstart()
    def stop_collectors(self): self._cstop()

    # --- carga ---------------------------------------------------------------------
    def run_load(
        self,
        events_path: Path,
        on_started: Callable[[float], None],
    ) -> LoadOutcome:
        from .load_validation import validate_load_evidence

        outcome = self._run_load(events_path, on_started)

        if outcome.exit_code != 0:
            return outcome

        try:
            validate_load_evidence(
                self.run_dir,
                self.plan,
                self.run_id,
            )
        except (OSError, ValueError, TypeError, KeyError) as exc:
            return LoadOutcome(
                outcome.t0_monotonic,
                1,
                f"Evidencia instrumental invalida: {exc}",
            )

        return outcome

    def _run_load(self, events_path: Path, on_started: Callable[[float], None]) -> LoadOutcome:
        cfg = self.cfg
        env = dict(os.environ)
        env.update({
            "SCENARIO": cfg.scenario, "PROFILE": cfg.profile.name, "REPETITION": str(cfg.repetition),
            "RUN_ID": self.run_id, "RUN_DIR": str(self.run_dir), "EVENTS_FILE": str(events_path),
            "COMMON_ENV": "common.env",
            "TARGETS_FILE": "tests/config/targets.yaml",
            "PROFILES_FILE": cfg.extra.get("profiles_file", "tests/config/experiment_profiles.yaml"),
            "REPO_ROOT": str(self.root.resolve()), "PYTHONPATH": os.pathsep.join(filter(None, [str(self.root), env.get("PYTHONPATH", "")])),
        })
        stop_timeout = self.cfg.profile.drain_deadline_s + 30
        args = locust_command(self.locustfile, users=cfg.profile.users, spawn_rate=cfg.profile.ramp_per_s,
                              run_time_s=self.plan.total_s + 30, stop_timeout_s=stop_timeout,
                              csv_prefix=self.run_dir / "locust")
        proc = self._launch(args, env, self.root)
        clock_file = self.run_dir / "phase_clock.json"
        t0 = None
        limit = self._clock() + self.plan.total_s + stop_timeout + 120
        started = False
        try:
            while proc.poll() is None:
                if t0 is None and clock_file.exists():
                    try:
                        t0 = float(
                            json.loads(clock_file.read_text())[
                                "t0_monotonic"
                            ]
                        )
                    except (ValueError, KeyError):
                        t0 = None

                    if t0 is not None and not started:
                        started = True
                        if self._collectors_on_load is not None:
                            self._collectors_on_load(t0)
                        on_started(t0)

                if self._clock() > limit:
                    return LoadOutcome(
                        t0,
                        124,
                        "locust exceeded total deadline",
                    )

                self._sleep(0.2)

            if t0 is None and clock_file.exists():
                t0 = float(
                    json.loads(clock_file.read_text())[
                        "t0_monotonic"
                    ]
                )

            if t0 is not None and not started:
                return LoadOutcome(
                    t0,
                    proc.returncode or 1,
                    "phase clock discovered after load termination",
                )

            return LoadOutcome(
                t0,
                proc.returncode or 0,
                None if t0 is not None
                else "phase_clock.json ausente",
            )

        finally:
            if proc.poll() is None:
                proc.terminate()

                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10)


    def inject_fault(self, timeline):
        if self._fault is None:
            raise PreparationError("injetor de falha nao configurado")
        self._fault(timeline)

    # --- verificacao ----------------------------------------------------------------
    def verify(self) -> VerifyResult:
        out = self.run_dir / f"verify_tmp_{int(self._clock() * 1000)}.json"
        r = self._run(verify_command(self.cfg.scenario, out), timeout=self.op_timeout_s, cwd=self.root)
        report = None
        error = None
        try:
            text = out.read_text() if out.exists() else (r.stdout or "")
            report = json.loads(text) if text.strip() else None
        except ValueError as exc:
            error = f"relatorio invalido: {exc}"
        if r.returncode not in (0, 1) and report is None:
            error = error or (r.stderr or "")[-300:]
        return VerifyResult(r.returncode, report, error)
