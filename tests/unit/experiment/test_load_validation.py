import csv
import json

import pytest

from tests.experiment.load_validation import validate_load_evidence, GENERATOR_COLUMNS
from tests.experiment.phases import PhasePlan
from tests.experiment.records import PURCHASE_COLUMNS, REQUEST_COLUMNS


PLAN = PhasePlan(50, 10, 5, 35, 155, 90)


def write_valid_evidence(root, run_id="rid"):
    completion = {
        "normal_shape_end": True,
        "elapsed_s": 156.0,
        "inflight": 0,
        "admitted": {
            "ramp": 1,
            "warmup": 1,
            "measure": 1,
        },
        "purchase_rows": 3,
        "request_rows": 3,
    }

    (root / "load_completion.json").write_text(
        json.dumps(completion)
    )

    (root / "locust_exceptions.csv").write_text(
        "Count,Message,Traceback,Nodes\n"
    )

    for filename, columns in (
        ("purchases.csv", PURCHASE_COLUMNS),
        ("requests.csv", REQUEST_COLUMNS),
    ):
        with (root / filename).open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=columns)
            writer.writeheader()

            for index, phase in enumerate(
                ("ramp", "warmup", "measure")
            ):
                row = {
                    "run_id": run_id,
                    "attempt_id": f"{index}.0",
                    "phase": phase,
                    "http_status": 503,
                    "operation_index": index,
                    "start_utc": "2026-12-01T00:00:00Z",
                    "start_offset_ms": (1, 10, 40)[index] * 1000,

                }

                if filename == "purchases.csv":
                    row["attempt_kind"] = "original"
                    row["outcome_class"] = "UNAVAILABLE"
                    row.update(quantity=1, event_id="event", idempotency_key=f"key-{index}",
                               http_latency_ms=1, end_utc="2026-12-01T00:00:01Z",
                               replay=False, censored=False, completed_in_drain=False,
                               polling_count=0, ticket_queries=0, poll_errors=0)
                else:
                    row.update(name="purchase", seq=index, method="POST", latency_ms=1)

                writer.writerow(row)

    with (root / "generator_stats.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=GENERATOR_COLUMNS)
        writer.writeheader()
        for second in range(156):
            writer.writerow(dict(pid=123, window_start_s=second, window_end_s=second+1,
                                 interval_s=1, cpu_cores=0.5, rss_bytes=1000, active_users=50))


def test_http_503_does_not_invalidate_instrument(tmp_path):
    write_valid_evidence(tmp_path)
    validate_load_evidence(tmp_path, PLAN, "rid")


@pytest.mark.parametrize(
    "field,value",
    [
        ("normal_shape_end", False),
        ("elapsed_s", 100),
        ("inflight", 1),
        ("purchase_rows", 4),
        ("request_rows", 4),
        ("admitted", {"ramp": 1, "warmup": 1, "measure": 2}),
    ],
)
def test_incomplete_execution_rejected(tmp_path, field, value):
    write_valid_evidence(tmp_path)

    path = tmp_path / "load_completion.json"
    data = json.loads(path.read_text())
    data[field] = value
    path.write_text(json.dumps(data))

    with pytest.raises(ValueError):
        validate_load_evidence(tmp_path, PLAN, "rid")


def test_internal_exception_rejected(tmp_path):
    write_valid_evidence(tmp_path)

    path = tmp_path / "locust_exceptions.csv"

    path.write_text(
        "Count,Message,Traceback,Nodes\n"
        "1,TypeError,traceback,local\n"
    )

    with pytest.raises(ValueError, match="exceções internas"):
        validate_load_evidence(tmp_path, PLAN, "rid")


def test_missing_completion_rejected(tmp_path):
    write_valid_evidence(tmp_path)
    (tmp_path / "load_completion.json").unlink()

    with pytest.raises(OSError):
        validate_load_evidence(tmp_path, PLAN, "rid")


def test_wrong_run_rejected(tmp_path):
    write_valid_evidence(tmp_path, "other-run")

    with pytest.raises(ValueError):
        validate_load_evidence(tmp_path, PLAN, "rid")


def rewrite_row(path, index, **changes):
    with path.open(newline="") as stream:
        reader = csv.DictReader(stream)
        columns = reader.fieldnames
        rows = list(reader)
    rows[index].update(changes)
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


@pytest.mark.parametrize("field,value", [
    ("start_offset_ms", ""), ("http_latency_ms", "nan"),
    ("quantity", "0"), ("outcome_class", "unknown"),
    ("attempt_id", "invalid"), ("censored", "maybe"),
])
def test_invalid_purchase_values(tmp_path, field, value):
    write_valid_evidence(tmp_path)
    rewrite_row(tmp_path / "purchases.csv", 0, **{field: value})
    with pytest.raises(ValueError):
        validate_load_evidence(tmp_path, PLAN, "rid")


@pytest.mark.parametrize("field,value", [
    ("method", "GET"), ("latency_ms", "inf"), ("http_status", "200"),
])
def test_invalid_http_values(tmp_path, field, value):
    write_valid_evidence(tmp_path)
    rewrite_row(tmp_path / "requests.csv", 0, **{field: value})
    with pytest.raises(ValueError):
        validate_load_evidence(tmp_path, PLAN, "rid")


@pytest.mark.parametrize("field,value", [
    ("pid", "456"), ("active_users", "49"), ("cpu_cores", "nan"),
    ("window_start_s", "40.5"), ("interval_s", "0.5"), ("rss_bytes", "0"),
])
def test_invalid_generator_values(tmp_path, field, value):
    write_valid_evidence(tmp_path)
    rewrite_row(tmp_path / "generator_stats.csv", 40, **{field: value})
    with pytest.raises(ValueError):
        validate_load_evidence(tmp_path, PLAN, "rid")


def test_missing_generator(tmp_path):
    write_valid_evidence(tmp_path)
    (tmp_path / "generator_stats.csv").unlink()
    with pytest.raises(OSError):
        validate_load_evidence(tmp_path, PLAN, "rid")


def test_generator_truncated_before_measurement_end(tmp_path):
    write_valid_evidence(tmp_path)
    path = tmp_path / "generator_stats.csv"
    path.write_text("\n".join(path.read_text().splitlines()[:80]) + "\n")
    with pytest.raises(ValueError, match="Cobertura temporal"):
        validate_load_evidence(tmp_path, PLAN, "rid")
