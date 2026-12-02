"""E4a - Linha do tempo da falha: seis instantes registrados separadamente (Testes v0.4 4.7)."""

from __future__ import annotations

import math
import time
from datetime import datetime, timezone
from typing import Callable

EVENTS = (
    "intervention_start",
    "unavailability_confirmed",
    "restore_start",
    "ready_effective",
    "first_consistent_observation",
    "convergence_confirmed",
)


class TimelineError(RuntimeError):
    pass


class FaultTimeline:
    def __init__(self, fault: str, nominal_duration_s: float | None, *, t0_monotonic: float,
                 clock: Callable[[], float] = time.monotonic):
        self.fault, self.nominal_duration_s = fault, nominal_duration_s
        self._t0, self._clock = t0_monotonic, clock
        self.marks: dict[str, dict] = {}
        self.notes: list[str] = []

    def mark(self, event: str, *, offset_s: float | None = None) -> None:
        """Registra o instante (UTC + offset monotonico). offset_s permite registrar instante observado a posteriori."""
        if event not in EVENTS:
            raise TimelineError(f"evento desconhecido {event!r}")
        if event in self.marks:
            raise TimelineError(f"{event} ja registrado")
        off = (self._clock() - self._t0) if offset_s is None else offset_s
        if type(off) not in (int, float) or not math.isfinite(off) or off < 0:
            raise TimelineError("Offset temporal inválido")
        prev = [self.marks[e]["offset_s"] for e in EVENTS[:EVENTS.index(event)] if e in self.marks]
        later = [self.marks[e]["offset_s"] for e in EVENTS[EVENTS.index(event)+1:] if e in self.marks]
        if later and off > min(later):
            raise TimelineError(f"{event} posterior a um evento subsequente")
        if prev and off < max(prev):
            raise TimelineError(f"{event} anterior a um evento precedente")
        self.marks[event] = {"offset_s": off, "utc": datetime.now(timezone.utc).isoformat()}

    def note(self, text: str) -> None:
        self.notes.append(text)

    def _delta(self, a: str, b: str) -> float | None:
        if a in self.marks and b in self.marks:
            return self.marks[b]["offset_s"] - self.marks[a]["offset_s"]
        return None

    def to_dict(self) -> dict:
        return {
            "fault": self.fault,
            "nominal_duration_s": self.nominal_duration_s,
            # duracao OBSERVADA nunca e inferida da nominal; None se faltar marca
            "observed_unavailable_s": self._delta("unavailability_confirmed", "restore_start"),
            "observed_recovery_to_ready_s": self._delta("restore_start", "ready_effective"),
            # H3: t0 e o fim efetivo da falha (prontidao efetiva), nao a fila drenada
            "time_to_first_consistent_s": self._delta("ready_effective", "first_consistent_observation"),
            "time_to_convergence_s": self._delta("ready_effective", "convergence_confirmed"),
            "marks": {e: self.marks.get(e) for e in EVENTS},
            "notes": list(self.notes),
        }
