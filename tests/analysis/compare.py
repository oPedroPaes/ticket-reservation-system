"""E5b - Agregacao entre repeticoes e comparacao pareada por (perfil, repeticao/seed)."""

from __future__ import annotations

from typing import Any, Callable, Mapping, Sequence

from .percentiles import quantile, sample_mean_std

Key = tuple[str, int, str]   # (profile, repetition, scenario)


def get_path(metrics: Mapping[str, Any], dotted: str) -> Any:
    cur: Any = metrics
    for part in dotted.split("."):
        if not isinstance(cur, Mapping) or part not in cur:
            return None
        cur = cur[part]
    return cur if isinstance(cur, (int, float)) and not isinstance(cur, bool) else None


def across_repetitions(results: Mapping[Key, Mapping], metric: str) -> dict[tuple[str, str], dict]:
    """Media e desvio amostral das metricas POR RODADA entre repeticoes (nao e percentil agrupado)."""
    groups: dict[tuple[str, str], list] = {}
    for (profile, _rep, scenario), m in sorted(results.items()):
        groups.setdefault((profile, scenario), []).append(get_path(m, metric))
    return {k: sample_mean_std(v) for k, v in groups.items()}


def pooled_percentiles(values_per_run: Sequence[Sequence[float]], qs=(0.5, 0.95, 0.99)) -> dict:
    """Percentil sobre TODAS as observacoes agrupadas (rotulado 'pooled'; diferente da media dos percentis)."""
    flat = [v for run in values_per_run for v in run if v is not None]
    return {"kind": "pooled", "n": len(flat), **{f"p{int(q * 100)}": quantile(flat, q) for q in qs}}


def paired_differences(results: Mapping[Key, Mapping], metric: str, base: str, other: str) -> list[dict]:
    """Diferenca absoluta e relativa (other - base) para o mesmo (perfil, repeticao). Pares incompletos sao listados."""
    out = []
    keys = {(p, r) for (p, r, _s) in results}
    for p, r in sorted(keys):
        a = get_path(results.get((p, r, base), {}), metric) if (p, r, base) in results else None
        b = get_path(results.get((p, r, other), {}), metric) if (p, r, other) in results else None
        row = {"profile": p, "repetition": r, "base": base, "other": other, "metric": metric,
               "base_value": a, "other_value": b, "abs_diff": None, "rel_diff": None, "complete": a is not None and b is not None}
        if row["complete"]:
            row["abs_diff"] = b - a
            row["rel_diff"] = None if a == 0 else (b - a) / a
        out.append(row)
    return out


def summarize_paired(rows: Sequence[Mapping]) -> dict:
    done = [r for r in rows if r["complete"]]
    return {"pairs": len(rows), "complete_pairs": len(done), "abs_diff": sample_mean_std(r["abs_diff"] for r in done),
            "rel_diff": sample_mean_std(r["rel_diff"] for r in done)}
