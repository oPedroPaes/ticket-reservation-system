"""E5 - CLI: processa tests/results/*/ e gera tabelas reproduziveis. Nao presume superioridade de nenhum cenario.

Uso: python -m tests.analysis.summarize_runs --results-dir tests/results --out-dir tests/results/_analysis
Rodadas invalidas/nao finalizadas NAO somem: sao listadas em excluded_runs.csv com o motivo.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path

from tests.experiment.manifest import write_json_atomic
from tests.experiment.phases import PhasePlan
from tests.experiment.records import REQUEST_COLUMNS, read_purchases
from tests.experiment.load_validation import read_rows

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
    for r in read_rows(path, REQUEST_COLUMNS):
        start = float(r["start_offset_ms"])
        latency = float(r["latency_ms"]) if r["latency_ms"] else None
        status = int(r["http_status"]) if r["http_status"] else None
        if not math.isfinite(start) or start < 0:
            raise ValueError("Offset HTTP inválido")
        if latency is not None and (not math.isfinite(latency) or latency < 0):
            raise ValueError("Latência HTTP inválida")
        if status is not None and (not 100 <= status <= 599 or latency is None):
            raise ValueError("Resposta HTTP sem status ou latência válidos")
        out.append({**r, "start_offset_ms": start, "latency_ms": latency,
                    "http_status": status})
    return out


def redis_recovery_summary(run: Path, manifest: dict) -> dict | None:
    """Resume a recuperação do estoque, sem usar estabilização pós-carga como H3."""
    fault = manifest["profile"].get("fault") or {}
    if fault.get("name") != "redis_restart":
        return None
    row = {
        "run": run.name, "scenario": manifest["scenario"],
        "profile": manifest["profile"]["name"], "repetition": manifest["repetition"],
        "official": manifest.get("official"), "scope": "redis_stock",
        "evidence_state": "missing", "state": None, "threshold_s": 30.0,
        "observation_deadline_s": None, "first_consistent_s": None,
        "confirmed_s": None, "within_threshold": None,
        "samples": None, "conclusive_samples": None, "inconclusive_samples": None,
        "contention_samples": None, "last_eligible_conclusive_s": None,
        "restore_to_ready_observed_s": None, "restore_to_stock_confirmation_s": None,
        "violations_seen": None, "error": None,
    }
    path = run / "redis_recovery_result.json"
    if not path.exists():
        return row
    try:
        payload = json.loads(path.read_text())
        result = payload["result"]
        if (payload.get("error") is not None or payload["scenario"] != manifest["scenario"]
                or result["scope"] != "redis_stock" or result["threshold_s"] != 30.0
                or result["state"] not in ("converged", "not_converged", "inconclusive", "violation")):
            raise ValueError("Resultado Redis incompatível ou com erro de observação")
        confirmed = result["confirmed_s"]
        first = result["first_consistent_s"]
        for value in (confirmed, first):
            if value is not None and (type(value) not in (int, float) or not math.isfinite(value) or value < 0):
                raise ValueError("Tempo de recuperação inválido")
        expected = confirmed <= 30.0 if confirmed is not None and result["state"] != "violation" else None
        if result["within_threshold"] is not expected:
            raise ValueError("Classificação H3 inconsistente")
        if result["state"] == "converged" and (confirmed is None or first is None or first > confirmed):
            raise ValueError("Confirmação Redis incompleta")
        for key in ("samples", "conclusive_samples", "inconclusive_samples"):
            if type(result[key]) is not int or result[key] < 0:
                raise ValueError("Contagem de observações inválida")
        if result["samples"] != result["conclusive_samples"] + result["inconclusive_samples"]:
            raise ValueError("Contagem de observações divergente")
        for key in ("state", "observation_deadline_s", "first_consistent_s", "confirmed_s",
                    "within_threshold", "samples", "conclusive_samples", "inconclusive_samples",
                    "contention_samples", "last_eligible_conclusive_s", "violations_seen"):
            row[key] = result.get(key)
        for key in ("restore_to_ready_observed_s", "restore_to_stock_confirmation_s"):
            row[key] = payload.get(key)
        row["evidence_state"] = "recorded"
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        row["evidence_state"] = "invalid"
        row["error"] = str(exc)
    return row


def collect(results_dir: Path, only_official: bool = False):
    results, excluded, per_run = {}, [], {}
    candidates = {}
    for d in sorted(p for p in Path(results_dir).iterdir() if p.is_dir() and not p.name.startswith("_")):
        try:
            manifest = json.loads((d / "manifest.json").read_text())
            status = json.loads((d / "run_status.json").read_text())["state"]
        except (OSError, ValueError):
            excluded.append({"run": d.name, "reason": "manifest/run_status ausente ou invalido"})
            continue
        recorded_state = (manifest.get("result") or {}).get("run_state")
        if status == "finished" and (recorded_state not in (None, "finished")
                                     or (manifest.get("official") and recorded_state != "finished")):
            excluded.append({"run": d.name, "reason": "estado final divergente do manifesto"})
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
        try:
            key = (manifest["profile"]["name"], manifest["repetition"], manifest["scenario"])
            m = compute_run_metrics(read_purchases(d / "purchases.csv"), _read_requests(d / "requests.csv"),
                                    _plan_from_manifest(manifest["profile"]))
        except (OSError, ValueError, TypeError, KeyError) as exc:
            excluded.append({"run": d.name, "reason": f"evidência inválida: {exc}"})
            continue
        m["integrity"] = {"final_verify_exit_code": (manifest.get("result") or {}).get("final_verify_exit_code"),
                          "stabilization": ((manifest.get("result") or {}).get("stabilization") or {}).get("state"),
                          "overbooking_seen": ((manifest.get("result") or {}).get("stabilization") or {}).get("overbooking_seen")}
        recovery = redis_recovery_summary(d, manifest)
        if recovery is not None:
            m["redis_recovery"] = recovery
        candidates.setdefault(key, []).append(d.name)
        per_run[d.name] = m
    # Não escolher automaticamente entre execuções da mesma condição.
    # Preserva métricas individuais, mas exclui a condição ambígua da comparação.
    for key, names in candidates.items():
        if len(names) == 1:
            results[key] = per_run[names[0]]
        else:
            for name in names:
                excluded.append({"run": name, "reason": "condição/repetição ambígua; seleção explícita necessária"})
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
    recovery_rows = [m["redis_recovery"] for m in per_run.values() if "redis_recovery" in m]
    if recovery_rows:
        write_csv(args.out_dir / "recovery_summary.csv", recovery_rows)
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
