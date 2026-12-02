import csv
import json

import pytest

from tests.experiment.load_validation import validate_load_evidence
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
                }

                if filename == "purchases.csv":
                    row["attempt_kind"] = "original"
                    row["outcome_class"] = "UNAVAILABLE"
                else:
                    row["name"] = "purchase"

                writer.writerow(row)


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
