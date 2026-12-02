"""E3a - Fases experimentais, coortes e drenagem (P-E02).

t=0 e o inicio da rampa. Aquecimento comeca quando todos os usuarios foram
atingidos. A janela oficial de medicao e [warmup_end, measure_end). A coorte de
uma operacao e a fase do seu INICIO. Apos measure_end a admissao fecha; operacoes
em andamento concluem ate o prazo de drenagem; as restantes sao registradas como
censuradas (nunca descartadas, nunca interrompidas abruptamente).
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Callable

from .config import LoadProfile

RAMP, WARMUP, MEASURE, DRAIN = "ramp", "warmup", "measure", "drain"


@dataclass(frozen=True, slots=True)
class PhasePlan:
    users: int
    ramp_per_s: float
    ramp_end_s: float
    warmup_end_s: float      # inicio da medicao
    measure_end_s: float     # fim da admissao
    drain_deadline_s: float

    @classmethod
    def from_profile(cls, p: LoadProfile) -> "PhasePlan":
        ramp_end = p.ramp_duration_s
        warm = ramp_end + p.warmup_s
        return cls(p.users, p.ramp_per_s, float(ramp_end), float(warm), float(warm + p.steady_s),
                   p.drain_deadline_s)

    def phase_at(self, t: float) -> str:
        if t < 0:
            raise ValueError("t negativo")
        if t < self.ramp_end_s:
            return RAMP
        if t < self.warmup_end_s:
            return WARMUP
        if t < self.measure_end_s:
            return MEASURE
        return DRAIN

    def target_users(self, t: float) -> int:
        """Usuarios ativos na rampa linear (usado por LoadTestShape). Mantem a carga ate o fim da drenagem."""
        if t < 0:
            return 0
        return min(self.users, int(self.ramp_per_s * t) + 1) if t < self.ramp_end_s else self.users

    def fault_time_s(self, inject_at_s: float) -> float:
        """Instante absoluto (desde t=0 da rampa) da injecao; inject_at_s e relativo ao inicio da medicao."""
        return self.warmup_end_s + inject_at_s

    @property
    def total_s(self) -> float:
        return self.measure_end_s + self.drain_deadline_s


class AdmissionGate:
    """Controla admissao e operacoes em andamento. Relogio injetavel (monotonico)."""

    def __init__(self, plan: PhasePlan, clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        self.plan = plan
        self._clock = clock
        self._sleep = sleep
        self._t0: float | None = None
        self._lock = threading.Lock()
        self._inflight = 0
        self._closed = False
        self.admitted = {RAMP: 0, WARMUP: 0, MEASURE: 0}
        self.refused_after_close = 0

    def start(self, t0: float | None = None) -> None:
        self._t0 = self._clock() if t0 is None else t0

    def elapsed(self) -> float:
        if self._t0 is None:
            raise RuntimeError("gate nao iniciado")
        return self._clock() - self._t0

    def current_phase(self) -> str:
        return self.plan.phase_at(self.elapsed())

    def try_admit(self) -> str | None:
        """Retorna a fase (coorte) da nova operacao, ou None se a admissao fechou."""
        with self._lock:
            t = self.elapsed()
            phase = self.plan.phase_at(t)
            if self._closed or phase == DRAIN:
                self._closed = True
                self.refused_after_close += 1
                return None
            self._inflight += 1
            self.admitted[phase] += 1
            return phase

    def refresh_admission(self, previous: str) -> str | None:
        """Revalida a fase após o catálogo, imediatamente antes da compra.

        A tarefa continua em andamento até finish(), mesmo sem emitir POST.
        """
        with self._lock:
            phase = self.plan.phase_at(self.elapsed())
            if self._closed or phase == DRAIN:
                self._closed = True
                self.admitted[previous] -= 1
                self.refused_after_close += 1
                return None
            if phase != previous:
                self.admitted[previous] -= 1
                self.admitted[phase] += 1
            return phase

    def finish(self) -> None:
        with self._lock:
            if self._inflight <= 0:
                raise RuntimeError("finish sem operacao em andamento")
            self._inflight -= 1

    @property
    def inflight(self) -> int:
        with self._lock:
            return self._inflight

    def close(self) -> None:
        with self._lock:
            self._closed = True

    def drain(self, poll_s: float = 0.05) -> tuple[bool, int]:
        """Espera as operacoes iniciadas ate o fim do prazo de drenagem.
        Retorna (drenou_completamente, operacoes_ainda_abertas)."""
        self.close()
        deadline = self.plan.total_s
        while self.inflight > 0 and self.elapsed() < deadline:
            self._sleep(poll_s)
        return self.inflight == 0, self.inflight

    def is_censored(self, start_offset_s: float, completed_at_offset_s: float | None) -> bool:
        """Operacao e censurada se nao concluiu ate o fim do prazo de drenagem."""
        return completed_at_offset_s is None or completed_at_offset_s > self.plan.total_s
