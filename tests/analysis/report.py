"""E5c - Tabelas (CSV/Markdown) e graficos opcionais. Sem conclusao de superioridade."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Mapping, Sequence

from .compare import Key, across_repetitions

KEY_METRICS = (
    "e2e_latency_ms.confirmed.p50", "e2e_latency_ms.confirmed.p95", "e2e_latency_ms.confirmed.p99",
    "e2e_latency_ms.completed.p95", "http_latency_ms.all.p95", "http_latency_ms.all.p99",
    "throughput.post_responses_per_s", "throughput.confirmed_completions_per_s",
    "technical_error_rate", "confirmation_rate", "cancellation_rate", "e2e_timeout_rate",
    "cohort_completion_ratio", "polling.reservation_polls_per_s",
)


def condition_table(results: Mapping[Key, Mapping], metrics: Sequence[str] = KEY_METRICS) -> list[dict]:
    rows: dict[tuple[str, str], dict] = {}
    for metric in metrics:
        for (profile, scenario), st in across_repetitions(results, metric).items():
            row = rows.setdefault((profile, scenario), {"profile": profile, "scenario": scenario})
            row[f"{metric}.mean"], row[f"{metric}.std"] = st["mean"], st["std"]
            row[f"{metric}.n_runs"], row[f"{metric}.missing"] = st["n"], st["missing"]
    return [rows[k] for k in sorted(rows)]


def write_csv(path: Path, rows: Sequence[Mapping]) -> None:
    if Path(path).exists():
        raise FileExistsError(path)
    cols: list[str] = []
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r.get(k) is None else r.get(k)) for k in cols})


def _fmt(v) -> str:
    if v is None:
        return "n/d"                    # indisponivel: nunca zero
    return f"{v:.3f}" if isinstance(v, float) else str(v)


def markdown_table(rows: Sequence[Mapping], columns: Sequence[str]) -> str:
    head = "| " + " | ".join(columns) + " |\n|" + "|".join("---" for _ in columns) + "|\n"
    return head + "\n".join("| " + " | ".join(_fmt(r.get(c)) for c in columns) + " |" for r in rows) + "\n"


def plot_metric_by_scenario(table: Sequence[Mapping], metric: str, out: Path) -> bool:
    """Barras de media +- desvio por cenario/perfil. Requer matplotlib (opcional); retorna False se ausente."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return False
    profiles = sorted({r["profile"] for r in table})
    fig, ax = plt.subplots(figsize=(max(6, 1.5 * len(profiles)), 4))
    width = 0.8 / 3
    for i, scn in enumerate("ABC"):
        xs, ys, es = [], [], []
        for j, p in enumerate(profiles):
            row = next((r for r in table if r["profile"] == p and r["scenario"] == scn), None)
            if row and row.get(f"{metric}.mean") is not None:
                xs.append(j + i * width); ys.append(row[f"{metric}.mean"]); es.append(row.get(f"{metric}.std") or 0)
        if xs:
            ax.bar(xs, ys, width, yerr=es, label=f"Cenario {scn}", capsize=3)
    ax.set_xticks([j + width for j in range(len(profiles))], profiles, rotation=30, ha="right")
    ax.set_ylabel(metric); ax.legend(); fig.tight_layout(); fig.savefig(out, dpi=150); plt.close(fig)
    return True
