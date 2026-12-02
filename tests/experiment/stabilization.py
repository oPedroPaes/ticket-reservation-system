"""E3 - Observacao da estabilizacao (P-E04). Usa ops.verify_invariants como UNICO instrumento.

O observador nao reimplementa regras de negocio: interpreta apenas o codigo de saida
(0 consistente/estabilizado, 1 violacao ou nao estabilizado, 2 erro/inconclusivo; CTC 20)
e campos do relatorio (violations, overbooking, drift). Drift null nunca vira zero.
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping

CONVERGED, NOT_CONVERGED, VIOLATION, INCONCLUSIVE = "converged", "not_converged", "violation", "inconclusive"


@dataclass(slots=True)
class VerifyResult:
    exit_code: int
    report: Mapping[str, Any] | None
    error: str | None = None


@dataclass(slots=True)
class Observation:
    index: int
    started_utc: str
    ended_utc: str
    started_offset_s: float
    ended_offset_s: float
    exit_code: int
    valid: bool
    inconclusive: bool
    violations: int
    overbooking: Any
    drift: Any
    note: str | None = None


@dataclass(slots=True)
class StabilizationResult:
    state: str
    observations: list[Observation] = field(default_factory=list)
    first_consistent_offset_s: float | None = None
    confirmed_offset_s: float | None = None
    deadline_s: float = 0.0
    overbooking_seen: bool = False
    violations_seen: bool = False


def _utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def evaluate(result: VerifyResult, *, scenario: str,
             extra_check: Callable[[Mapping[str, Any]], str] | None = None) -> tuple[bool, bool, str | None]:
    """Retorna (valida, inconclusiva, nota). Valida = codigo 0 + checagens completas."""
    if result.exit_code == 2 or result.report is None:
        return False, True, result.error or "exit_code 2 ou relatorio ausente"
    rep = result.report
    if result.exit_code == 1:
        return False, False, "exit_code 1 (violacao ou nao estabilizado)"
    if result.exit_code != 0:
        return False, True, f"exit_code inesperado {result.exit_code}"
    if result.error is not None:
        return False, True, result.error

    violations = rep.get("violations")
    overbooking = rep.get("overbooking")

    if not isinstance(violations, list):
        return False, True, "missing or invalid violations"

    if (
        type(overbooking) is not int
        or overbooking < 0
    ):
        return False, True, "missing or invalid overbooking"

    if violations or overbooking > 0:
        return False, False, "integrity violation"

    if scenario in ("B", "C") and rep.get("drift") is None:
        return False, True, "drift null: observacao incompleta (nunca tratado como zero)"
    if scenario in ("B", "C"):
        drift = rep.get("drift")

        if type(drift) is not int:
            return False, True, "invalid drift observation"

        if drift != 0:
            return False, False, "nonzero drift"

    if scenario == "C":
        for key in ("dlq_messages", "unroutable_messages"):
            value = rep.get(key)

            if type(value) is not int or value < 0:
                return False, True, f"invalid or missing {key}"

            if value > 0:
                return False, False, f"nonempty error queue: {key}"
    status_counts = rep.get("status_counts")

    if not isinstance(status_counts, Mapping):
        return False, True, "Contagem de estados ausente ou inválida."

    pending = status_counts.get("PENDING_PAYMENT")

    if type(pending) is not int or pending < 0:
        return False, True, "Contagem de reservas pendentes inválida."

    if pending > 0:
        return False, False, f"Reservas pendentes: {pending}"

    if scenario == "C":
        messaging = rep.get("messaging_diagnostics")

        if not isinstance(messaging, Mapping):
            return False, True, "Diagnóstico de mensageria ausente."

        fields = (
            "outbox_pending",
            "active_messages",
            "retry_messages",
            "retry_dlx_pending",
            "ready",
            "unacked",
        )

        for key in fields:
            value = messaging.get(key)

            if type(value) is not int or value < 0:
                return False, True, f"Diagnóstico inválido: {key}"

        for key in fields:
            if messaging[key] > 0:
                return False, False, f"Trabalho pendente: {key}"

    if extra_check is not None:
        verdict = extra_check(rep)
        if verdict == "pending":
            return False, False, "extra_check: trabalho pendente"
        if verdict == "inconclusive":
            return False, True, "extra_check inconclusivo"
    return True, False, None


def observe_stabilization(
    verify: Callable[[], VerifyResult],
    *,
    scenario: str,
    required_consecutive: int = 2,
    interval_s: float = 1.0,
    deadline_s: float = 180.0,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    sink: Path | None = None,
    extra_check: Callable[[Mapping[str, Any]], str] | None = None,
) -> StabilizationResult:
    if required_consecutive < 1 or interval_s < 0 or deadline_s <= 0:
        raise ValueError("parametros invalidos")
    t0 = clock()
    out = StabilizationResult(NOT_CONVERGED, deadline_s=deadline_s)
    streak, i = 0, 0
    while True:
        start = clock() - t0
        started_utc = _utc()
        res = verify()
        end = clock() - t0
        valid, inconc, note = evaluate(res, scenario=scenario, extra_check=extra_check)
        rep = res.report or {}
        viol = rep.get("violations") or []
        ob = rep.get("overbooking")
        i += 1
        obs = Observation(i, started_utc, _utc(), start, end, res.exit_code, valid, inconc,
                          len(viol), ob, rep.get("drift"), note)
        out.observations.append(obs)
        if sink is not None:
            with open(sink, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(asdict(obs), sort_keys=True, default=str) + "\n")
        if not inconc and isinstance(viol, list) and viol:
            out.violations_seen = True
        if not inconc and type(ob) is int and ob > 0:
            out.overbooking_seen = True        # evidência adversa (H2): preservada
        if end > deadline_s:
            # Preserve the observation, but never count
            # a late result as convergence within deadline.
            break

        if valid:
            streak += 1
            if streak == 1:
                out.first_consistent_offset_s = end
            if streak >= required_consecutive:
                out.state = VIOLATION if out.violations_seen or out.overbooking_seen else CONVERGED
                out.confirmed_offset_s = end
                return out
        else:
            streak = 0
            out.first_consistent_offset_s = None
        if end >= deadline_s:
            break
        sleep(min(interval_s, max(deadline_s - end, 0)))
    obs_list = out.observations
    if out.violations_seen or out.overbooking_seen:
        out.state = VIOLATION
    elif all(o.inconclusive for o in obs_list):
        out.state = INCONCLUSIVE
    else:
        out.state = NOT_CONVERGED
    return out
