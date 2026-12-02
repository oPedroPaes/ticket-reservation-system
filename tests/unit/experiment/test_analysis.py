import json
from pathlib import Path

import pytest

from tests.analysis import compare, metrics, report, summarize_runs
from tests.analysis.percentiles import describe, quantile, sample_mean_std
from tests.experiment.phases import PhasePlan
from tests.experiment.records import CsvSink, PURCHASE_COLUMNS, REQUEST_COLUMNS, PurchaseRecord, RequestRecord

PLAN = PhasePlan(10, 10.0, 1.0, 2.0, 12.0, 90.0)   # janela [2, 12) s = 10 s


def pr(i, cls, phase="measure", e2e=None, http=10.0, reason=None, kind="original", start=3000.0, censored=False, status=201):
    return {"run_id": "r", "operation_index": i, "attempt_id": f"{i}.0", "attempt_kind": kind, "phase": phase,
            "start_offset_ms": start, "http_status": status, "http_latency_ms": http, "e2e_latency_ms": e2e,
            "outcome_class": cls, "reason": reason, "censored": censored, "poll_errors": 0}


def test_quantile_linear_interpolation():
    assert quantile([1, 2, 3, 4], 0.5) == 2.5
    assert quantile([10], 0.99) == 10.0
    assert quantile([], 0.5) is None
    assert quantile([0, 100], 0.95) == pytest.approx(95.0)
    with pytest.raises(ValueError):
        quantile([1], 1.5)


def test_describe_empty_is_none_not_zero():
    d = describe([])
    assert d["n"] == 0 and d["p95"] is None and d["mean"] is None


def test_mean_std_sample_and_missing():
    s = sample_mean_std([1.0, 3.0, None])
    assert s["n"] == 2 and s["missing"] == 1 and s["mean"] == 2.0 and s["std"] == pytest.approx(2 ** 0.5)
    assert sample_mean_std([5.0])["std"] is None
    assert sample_mean_std([])["mean"] is None


def test_run_metrics_denominators_and_separation():
    rows = [pr(1, "CONFIRMED", e2e=100.0), pr(2, "CONFIRMED", e2e=200.0),
            pr(3, "CANCELLED", e2e=150.0, reason="PAYMENT_ERROR"),
            pr(4, "OUT_OF_STOCK", http=5.0), pr(5, "UNAVAILABLE", status=503), pr(6, "ERROR", status=500),
            pr(7, "E2E_TIMEOUT", censored=True),
            pr(8, "CONFIRMED", phase="warmup", e2e=50.0),            # fora da coorte
            pr(1, "REPLAY", kind="duplicate")]
    m = metrics.compute_run_metrics(rows, [], PLAN)
    assert m["attempts"] == 7
    assert m["technical_error_rate"] == pytest.approx(2 / 7)          # OUT_OF_STOCK/E2E_TIMEOUT fora
    assert m["confirmation_rate"] == pytest.approx(2 / 7)
    assert m["payment_error_rate"] == pytest.approx(1 / 7)
    assert m["out_of_stock_rate"] == pytest.approx(1 / 7)
    assert m["e2e_timeout_count"] == 1 and m["censored_count"] == 1
    assert m["cohort_completion_ratio"] == pytest.approx(3 / 4)       # aceitas = 2+1+1
    assert m["e2e_latency_ms"]["confirmed"]["n"] == 2
    assert m["e2e_latency_ms"]["confirmed"]["p50"] == 150.0
    assert m["duplicates"]["attempts"] == 1
    assert m["throughput"]["confirmed_completions_per_s"] == pytest.approx(3 / 10)   # por conclusao na janela, qualquer coorte (inclui a de warmup)


def test_run_metrics_empty_cohort_gives_none():
    m = metrics.compute_run_metrics([], [], PLAN)
    assert m["attempts"] == 0 and m["technical_error_rate"] is None
    assert m["e2e_latency_ms"]["confirmed"]["p95"] is None


def test_polling_rates_by_window():
    reqs = [{"name": "poll_reservation", "start_offset_ms": 3000.0}, {"name": "poll_reservation", "start_offset_ms": 500.0},
            {"name": "poll_tickets", "start_offset_ms": 4000.0}]
    m = metrics.compute_run_metrics([], reqs, PLAN)
    assert m["polling"]["reservation_polls_per_s"] == pytest.approx(0.1)
    assert m["polling"]["ticket_queries_per_s"] == pytest.approx(0.1)


def _res(vals):
    return {("p", rep, scn): {"x": {"y": v}} for (rep, scn), v in vals.items()}


def test_across_repetitions_and_paired():
    res = _res({(1, "A"): 10.0, (2, "A"): 20.0, (1, "B"): 5.0, (2, "B"): None, (1, "C"): 0.0})
    a = compare.across_repetitions(res, "x.y")
    assert a[("p", "A")]["mean"] == 15.0 and a[("p", "B")]["missing"] == 1
    rows = compare.paired_differences(res, "x.y", "A", "B")
    assert rows[0]["abs_diff"] == -5.0 and rows[0]["rel_diff"] == -0.5 and rows[0]["complete"]
    assert not rows[1]["complete"] and rows[1]["abs_diff"] is None
    z = compare.paired_differences(res, "x.y", "C", "A")
    assert z[0]["rel_diff"] is None             # base zero
    s = compare.summarize_paired(rows)
    assert s["pairs"] == 2 and s["complete_pairs"] == 1


def test_pooled_is_labelled_and_differs_from_mean_of_percentiles():
    p = compare.pooled_percentiles([[1, 2], [100]])
    assert p["kind"] == "pooled" and p["n"] == 3 and p["p50"] == 2.0


def test_report_csv_refuses_overwrite_and_marks_none(tmp_path):
    f = tmp_path / "t.csv"
    report.write_csv(f, [{"a": 1, "b": None}])
    assert f.read_text().splitlines()[1] == "1,"
    with pytest.raises(FileExistsError):
        report.write_csv(f, [{"a": 1}])
    assert "n/d" in report.markdown_table([{"a": None}], ["a"])


def _make_run(root: Path, name, scenario, rep, state="finished", profile="p1"):
    d = root / name
    d.mkdir()
    prof = {"name": profile, "users": 10, "ramp_per_s": 10, "warmup_s": 1, "steady_s": 10, "drain_deadline_s": 90}
    (d / "manifest.json").write_text(json.dumps({"profile": prof, "scenario": scenario, "repetition": rep, "official": False,
                                                 "result": {"final_verify_exit_code": 0}}))
    (d / "run_status.json").write_text(json.dumps({"state": state}))
    with CsvSink(d / "purchases.csv", PURCHASE_COLUMNS) as s:
        for i in range(4):
            s.write(PurchaseRecord("r", i, f"{i}.0", "original", "k", "e", 1, "measure", "u", 3000.0 + i, 201, 12.0,
                                   100.0 + 10 * i + (50 if scenario == "C" else 0), "CONFIRMED", None, "id", False,
                                   1, 1, "u", False, False))
    with CsvSink(d / "requests.csv", REQUEST_COLUMNS) as s:
        s.write(RequestRecord("r", 1, "poll_reservation", "GET", "u", 3000.0, 5.0, 200, None, 0, "0.0", "measure"))


def test_end_to_end_summarize(tmp_path):
    res = tmp_path / "results"; res.mkdir()
    _make_run(res, "r1", "A", 1); _make_run(res, "r2", "C", 1); _make_run(res, "r3", "A", 2, state="failed")
    (res / "r4").mkdir()
    out = tmp_path / "out"
    assert summarize_runs.main(["--results-dir", str(res), "--out-dir", str(out), "--pair", "A:C"]) == 0
    excl = (out / "excluded_runs.csv").read_text()
    assert "estado failed" in excl and "r4" in excl
    pc = (out / "paired_comparison.csv").read_text()
    assert "abs_diff" in pc and "50.0" in pc
    assert (out / "summary_by_condition.csv").exists() and (out / "report.md").exists()
    with pytest.raises(Exception, match="ja existe"):          # nao sobrescreve resultados
        summarize_runs.main(["--results-dir", str(res), "--out-dir", str(out)])


def test_post_response_throughput_uses_http_arrival_time():
    def req(start, latency, status=201, name="purchase", method="POST"):
        return {"name": name, "method": method, "start_offset_ms": start,
                "latency_ms": latency, "http_status": status}

    requests = [
        req(1000, 1000),  # início exato da janela
        req(1990, 20),    # aquecimento, resposta na medição
        req(11000, 1000), # fim exato da janela: excluído
        req(3000, 10, status=None),
        req(3000, 10, name="poll_reservation", method="GET"),
        req(1000, 999),   # resposta antes da janela
    ]
    m = metrics.compute_run_metrics([], requests, PLAN)
    assert m["throughput"]["post_responses_per_s"] == pytest.approx(0.2)


def test_duplicate_condition_is_excluded_without_losing_individual_metrics(tmp_path):
    _make_run(tmp_path, "r1", "A", 1)
    _make_run(tmp_path, "r2", "A", 1)
    _make_run(tmp_path, "r3", "C", 1)
    results, excluded, per_run = summarize_runs.collect(tmp_path)
    assert set(results) == {("p1", 1, "C")}
    assert set(per_run) == {"r1", "r2", "r3"}
    assert {r["run"] for r in excluded} == {"r1", "r2"}


@pytest.mark.parametrize("field,value", [
    ("start_offset_ms", ""), ("start_offset_ms", "nan"),
    ("latency_ms", "inf"), ("latency_ms", "-1"),
    ("latency_ms", ""), ("http_status", "999"),
])
def test_invalid_request_evidence_is_excluded(tmp_path, field, value):
    import csv
    _make_run(tmp_path, "r1", "A", 1)
    path = tmp_path / "r1" / "requests.csv"
    with path.open(newline="") as fh:
        rows = list(csv.DictReader(fh))
    rows[0][field] = value
    with path.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=REQUEST_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    results, excluded, per_run = summarize_runs.collect(tmp_path)
    assert not results and not per_run
    assert excluded[0]["run"] == "r1"
    assert "evidência inválida" in excluded[0]["reason"]


def test_logical_confirmation_is_counted_once_including_duplicate():
    rows = [
        pr(1, "ERROR", status=503),
        pr(1, "CONFIRMED", kind="duplicate", e2e=200),
        pr(2, "CONFIRMED", e2e=100),
        pr(2, "CONFIRMED", kind="duplicate", e2e=200),
        pr(3, "CONFIRMED", phase="warmup", start=1000, e2e=100),
        pr(3, "CONFIRMED", kind="duplicate", e2e=200),
    ]
    m = metrics.compute_run_metrics(rows, [], PLAN)
    assert m["throughput"]["confirmed_completions_per_s"] == pytest.approx(0.2)


@pytest.mark.parametrize("kind", ["missing", "inconclusive", "converged", "invalid"])
def test_recovery_summary_preserves_missing_and_h3_threshold(tmp_path, kind):
    manifest = {"profile": {"name": "fault_redis_restart", "fault": {"name": "redis_restart"}},
                "scenario": "B", "repetition": 0, "official": False}
    if kind != "missing":
        result = {"state": "converged" if kind == "converged" else "inconclusive",
                  "scope": "redis_stock", "threshold_s": 45.0 if kind == "invalid" else 30.0,
                  "observation_deadline_s": 45, "samples": 85,
                  "conclusive_samples": 18, "inconclusive_samples": 67,
                  "first_consistent_s": 31 if kind == "converged" else None,
                  "confirmed_s": 32 if kind == "converged" else None,
                  "within_threshold": False if kind == "converged" else None,
                  "violations_seen": []}
        (tmp_path / "redis_recovery_result.json").write_text(json.dumps({
            "scenario": "B", "result": result, "error": None,
            "restore_to_ready_observed_s": 6.0,
        }))
    row = summarize_runs.redis_recovery_summary(tmp_path, manifest)
    assert row["threshold_s"] == 30.0
    if kind in ("missing", "invalid"):
        assert row["evidence_state"] == kind and row["confirmed_s"] is None
    else:
        assert row["evidence_state"] == "recorded" and row["state"] == kind
        assert row["within_threshold"] is (False if kind == "converged" else None)


def test_divergent_final_state_is_excluded(tmp_path):
    _make_run(tmp_path, "r1", "A", 1)
    path = tmp_path / "r1" / "manifest.json"
    manifest = json.loads(path.read_text())
    manifest["result"]["run_state"] = "invalid_instrumental"
    path.write_text(json.dumps(manifest))
    results, excluded, per_run = summarize_runs.collect(tmp_path)
    assert not results and not per_run and len(excluded) == 1
