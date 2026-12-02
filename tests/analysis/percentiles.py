"""E5a - Percentis (interpolacao linear, 'tipo 7'; Testes v0.4 17.1) e estatisticas entre repeticoes."""

from __future__ import annotations

import math
from typing import Iterable, Sequence


def quantile(values: Sequence[float], q: float) -> float | None:
    """Quantil por interpolacao linear (equivalente a numpy.percentile padrao). None se vazio."""
    if not 0.0 <= q <= 1.0:
        raise ValueError("q fora de [0, 1]")
    xs = sorted(v for v in values if v is not None)
    n = len(xs)
    if n == 0:
        return None
    if n == 1:
        return float(xs[0])
    pos = (n - 1) * q
    lo = math.floor(pos)
    hi = min(lo + 1, n - 1)
    return float(xs[lo] + (xs[hi] - xs[lo]) * (pos - lo))


def describe(values: Iterable[float | None]) -> dict:
    """n, p50, p95, p99, media, min, max. Amostra vazia => None (nunca zero)."""
    xs = [v for v in values if v is not None]
    if not xs:
        return {"n": 0, "p50": None, "p95": None, "p99": None, "mean": None, "min": None, "max": None}
    return {"n": len(xs), "p50": quantile(xs, 0.50), "p95": quantile(xs, 0.95), "p99": quantile(xs, 0.99),
            "mean": sum(xs) / len(xs), "min": min(xs), "max": max(xs)}


def sample_mean_std(values: Iterable[float | None]) -> dict:
    """Media e desvio padrao AMOSTRAL (n-1) entre repeticoes. Ausentes sao contados, nao viram zero."""
    vals = list(values)
    xs = [v for v in vals if v is not None]
    n = len(xs)
    mean = sum(xs) / n if n else None
    std = None
    if n >= 2:
        std = math.sqrt(sum((x - mean) ** 2 for x in xs) / (n - 1))
    return {"n": n, "missing": len(vals) - n, "mean": mean, "std": std}
