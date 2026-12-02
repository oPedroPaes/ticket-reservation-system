"""E5a - Metricas por rodada a partir de purchases.csv e requests.csv.

Denominadores (auditaveis):
  tentativas de compra = registros attempt_kind=original da coorte 'measure';
  replays/duplicatas ficam a parte; polling nao e compra; OUT_OF_STOCK nao e erro tecnico;
  taxa de erro tecnico = (UNAVAILABLE + ERROR) / tentativas; E2E_TIMEOUT fora da taxa de erro.
"""

from __future__ import annotations

from collections import Counter
from typing import Iterable, Mapping, Sequence

from tests.experiment import classification as cl
from tests.experiment.phases import MEASURE, PhasePlan

from .percentiles import describe


def _ratio(num: int, den: int) -> float | None:
    return None if den == 0 else num / den


def compute_run_metrics(purchases: Sequence[Mapping], requests: Sequence[Mapping], plan: PhasePlan) -> dict:
    w0, w1 = plan.warmup_end_s * 1000.0, plan.measure_end_s * 1000.0
    window_s = plan.measure_end_s - plan.warmup_end_s
    cohort = [r for r in purchases if r["phase"] == MEASURE]
    originals = [r for r in cohort if r["attempt_kind"] == "original"]
    dups = [r for r in cohort if r["attempt_kind"] == "duplicate"]
    n = len(originals)
    cnt = Counter(r["outcome_class"] for r in originals)

    tech = cnt[cl.UNAVAILABLE] + cnt[cl.ERROR]
    accepted = cnt[cl.CONFIRMED] + cnt[cl.CANCELLED] + cnt[cl.E2E_TIMEOUT]
    completed = cnt[cl.CONFIRMED] + cnt[cl.CANCELLED]
    cancel_reasons = Counter(r["reason"] for r in originals if r["outcome_class"] == cl.CANCELLED)
    anomalies = Counter(r["reason"] for r in originals if r["outcome_class"] == cl.ANOMALY)

    def lat(field: str, rows: Iterable[Mapping]) -> dict:
        return describe(r[field] for r in rows)

    by_class_http = {c: lat("http_latency_ms", [r for r in originals if r["outcome_class"] == c])
                     for c in sorted(cnt)}
    conf = [r for r in originals if r["outcome_class"] == cl.CONFIRMED]
    canc = [r for r in originals if r["outcome_class"] == cl.CANCELLED]

    # vazao: conclusoes observadas NA janela (qualquer coorte) e proporcao de conclusao da coorte
    # A primeira confirmação observada por operação lógica conta uma única vez,
    # mesmo quando a tentativa original falhou e uma duplicata a concluiu.
    first_confirmations = {}
    for r in purchases:
        if r["outcome_class"] == cl.CONFIRMED and r["e2e_latency_ms"] is not None:
            index = r["operation_index"]
            end = r["start_offset_ms"] + r["e2e_latency_ms"]
            first_confirmations[index] = min(first_confirmations.get(index, end), end)
    confirmed_in_window = sum(w0 <= end < w1 for end in first_confirmations.values())
    # Contabiliza respostas HTTP recebidas na janela, de qualquer coorte.
    # Erros de transporte sem resposta não entram neste numerador.
    post_responses = sum(
        1 for q in requests
        if q["name"] == "purchase" and q["method"] == "POST"
        and q["http_status"] is not None
        and q["latency_ms"] is not None
        and w0 <= q["start_offset_ms"] + q["latency_ms"] < w1
    )

    poll_res = [q for q in requests if q["name"] == "poll_reservation" and w0 <= q["start_offset_ms"] < w1]
    poll_tix = [q for q in requests if q["name"] == "poll_tickets" and w0 <= q["start_offset_ms"] < w1]
    http_reqs = [q for q in requests if w0 <= q["start_offset_ms"] < w1]

    return {
        "window_s": window_s,
        "attempts": n,
        "class_counts": dict(cnt),
        "technical_error_rate": _ratio(tech, n),
        "confirmation_rate": _ratio(cnt[cl.CONFIRMED], n),
        "cancellation_rate": _ratio(cnt[cl.CANCELLED], n),
        "cancel_reasons": dict(cancel_reasons),
        "payment_error_rate": _ratio(cancel_reasons.get("PAYMENT_ERROR", 0), n),   # nao e erro HTTP
        "out_of_stock_rate": _ratio(cnt[cl.OUT_OF_STOCK], n),
        "e2e_timeout_count": cnt[cl.E2E_TIMEOUT],
        "e2e_timeout_rate": _ratio(cnt[cl.E2E_TIMEOUT], accepted),
        "censored_count": sum(1 for r in cohort if r["censored"]),
        "cohort_completion_ratio": _ratio(completed, accepted),
        "anomalies": dict(anomalies),
        "http_latency_ms": {"all": lat("http_latency_ms", originals), "by_class": by_class_http},
        "e2e_latency_ms": {"confirmed": lat("e2e_latency_ms", conf), "cancelled": lat("e2e_latency_ms", canc),
                           "completed": lat("e2e_latency_ms", conf + canc)},
        "throughput": {
            "post_responses_per_s": post_responses / window_s if window_s > 0 else None,
            "confirmed_completions_per_s": confirmed_in_window / window_s if window_s > 0 else None,
            "http_requests_per_s": len(http_reqs) / window_s if window_s > 0 else None,
        },
        "polling": {
            "reservation_polls_per_s": len(poll_res) / window_s if window_s > 0 else None,
            "ticket_queries_per_s": len(poll_tix) / window_s if window_s > 0 else None,
            "poll_errors": sum(r["poll_errors"] or 0 for r in cohort),
        },
        "duplicates": {"attempts": len(dups), "by_class": dict(Counter(r["outcome_class"] for r in dups))},
        "total_records": len(purchases),
        "records_by_phase": dict(Counter(r["phase"] for r in purchases)),
    }
