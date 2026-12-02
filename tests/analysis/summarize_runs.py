"""E5 - CLI: processa tests/results/*/ e gera tabelas reproduziveis. Nao presume superioridade de nenhum cenario.

Uso: python -m tests.analysis.summarize_runs --results-dir tests/results --out-dir tests/results/_analysis
Rodadas invalidas/nao finalizadas NAO somem: sao listadas em excluded_runs.csv com o motivo.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from pathlib import Path

from tests.experiment.manifest import write_json_atomic
from tests.experiment.phases import PhasePlan
from tests.experiment.records import read_purchases

from .compare import paired_differences, summarize_paired
from .metrics import compute_run_metrics
from .report import KEY_METRICS, condition_table, markdown_table, plot_metric_by_scenario, write_csv


def _plan_from_manifest(profile: dict) -> PhasePlan:
    ramp_end = math.ceil(profile["users"] / profile["ramp_per_s"])
    warm = ramp_end + profile["warmup_s"]
    return PhasePlan(profile["users"], profile["ramp_per_s"], float(ramp_end), float(warm),
                     float(warm + profile["steady_s"]), profile.get("drain_deadline_s", 90.0))


def _read_requests(path: Path) -> list[dict]:
    out = []
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            out.append({**r, "start_offset_ms": float(r["start_offset_ms"]) if r["start_offset_ms"] else 0.0})
    return out


def collect(results_dir: Path, only_official: bool = False):
    results, excluded, per_run = {}, [], {}
    for d in sorted(p for p in Path(results_dir).iterdir() if p.is_dir() and not p.name.startswith("_")):
        try:
            manifest = json.loads((d / "manifest.json").read_text())
            status = json.loads((d / "run_status.json").read_text())["state"]
        except (OSError, ValueError):
            excluded.append({"run": d.name, "reason": "manifest/run_status ausente ou invalido"})
            continue
        if status != "finished":
            excluded.append({"run": d.name, "reason": f"estado {status}"})
            continue
        if only_official and not manifest.get("official"):
            excluded.append({"run": d.name, "reason": "rodada nao oficial"})
            continue
        if not (d / "purchases.csv").exists() or not (d / "requests.csv").exists():
            excluded.append({"run": d.name, "reason": "CSV brutos ausentes"})
            continue
        m = compute_run_metrics(read_purchases(d / "purchases.csv"), _read_requests(d / "requests.csv"),
                                _plan_from_manifest(manifest["profile"]))
        m["integrity"] = {"final_verify_exit_code": (manifest.get("result") or {}).get("final_verify_exit_code"),
                          "stabilization": ((manifest.get("result") or {}).get("stabilization") or {}).get("state"),
                          "overbooking_seen": ((manifest.get("result") or {}).get("stabilization") or {}).get("overbooking_seen")}
        key = (manifest["profile"]["name"], manifest["repetition"], manifest["scenario"])
        results[key] = m
        per_run[d.name] = m
    return results, excluded, per_run


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--results-dir", type=Path, required=True)
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--only-official", action="store_true")
    ap.add_argument("--pair", action="append", default=["A:B", "A:C", "B:C"], help="base:outro (padrao A:B A:C B:C)")
    args = ap.parse_args(argv)
    results, excluded, per_run = collect(args.results_dir, args.only_official)
    args.out_dir.mkdir(parents=True, exist_ok=True)
    write_json_atomic(args.out_dir / "run_metrics.json", per_run, overwrite=False)
    table = condition_table(results)
    write_csv(args.out_dir / "summary_by_condition.csv", table)
    pairs = []
    for spec in dict.fromkeys(args.pair):
        base, other = spec.split(":")
        for metric in ("e2e_latency_ms.confirmed.p95", "e2e_latency_ms.confirmed.p99", "technical_error_rate",
                       "throughput.confirmed_completions_per_s"):
            rows = paired_differences(results, metric, base, other)
            pairs.extend(rows)
    write_csv(args.out_dir / "paired_comparison.csv", pairs)
    write_csv(args.out_dir / "excluded_runs.csv", excluded or [{"run": "", "reason": ""}])
    plots = [plot_metric_by_scenario(table, m, args.out_dir / (m.replace(".", "_") + ".png"))
             for m in ("e2e_latency_ms.confirmed.p95",)]
    md = ["# Resumo por condicao (media e desvio amostral entre repeticoes)\n",
          "Valores `n/d` = indisponivel (nunca zero). Nenhuma conclusao de superioridade e feita aqui.\n",
          markdown_table(table, ["profile", "scenario", "e2e_latency_ms.confirmed.p95.mean",
                                 "e2e_latency_ms.confirmed.p95.std", "technical_error_rate.mean",
                                 "e2e_latency_ms.confirmed.p95.n_runs"]),
          f"\nRodadas excluidas: {len(excluded)} (ver excluded_runs.csv). Graficos gerados: {any(plots)}.\n"]
    (args.out_dir / "report.md").write_text("\n".join(md), encoding="utf-8")
    print(f"{len(results)} rodadas analisadas; {len(excluded)} excluidas; saida em {args.out_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
