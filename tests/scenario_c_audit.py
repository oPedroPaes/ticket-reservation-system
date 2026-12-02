"""Final acceptance policy for Scenario C resilience tests."""

import json
import time

import pytest

from ops import verify_invariants as verifier
from ops.scenario_c.broker import (
    Broker,
    DLQS,
    QUEUES,
    UNROUTABLE,
)
from ops.scenario_c.config import APPLICATIONS


ERROR_QUEUES = DLQS | {UNROUTABLE}


def validate_expected_queues(expected):
    if not isinstance(expected, dict):
        raise ValueError(
            "Expected error queues must be a dictionary"
        )

    for queue, count in expected.items():
        if queue not in ERROR_QUEUES:
            raise ValueError(
                f"Unsupported error queue: {queue}"
            )

        if type(count) is not int or count <= 0:
            raise ValueError(
                f"Invalid expected count: {queue}"
            )

    return dict(expected)


def classify_report(report, expected):
    """Return accepted, pending or failed without modifying report."""

    expected = validate_expected_queues(expected)

    try:
        if report["scenario"] != "C":
            return "failed", "Incorrect scenario"

        if report["overbooking"] is not None:
            if report["overbooking"] != 0:
                return "failed", "Overbooking detected"

        diag = report["stabilization_diagnostics"]

        if diag.get("reason") == "OPERATIONAL_ERROR":
            return "failed", "Operational observation error"

        if diag["stable"] is not True:
            return "pending", "Observation is not stable"

        if diag["status"] not in (
            "consistent",
            "not_stabilized",
        ):
            return "pending", "Observation is inconclusive"

        messaging = report["messaging_diagnostics"]
        redis = report["redis_diagnostics"]
        queues = messaging["queues"]

        if set(queues) != QUEUES:
            return "failed", "Incomplete queue observation"

        depths = {
            name: Broker.depth(row)
            for name, row in queues.items()
        }

        actual_dlq = sum(depths[q] for q in DLQS)
        actual_unroutable = depths[UNROUTABLE]

        if (
            report["dlq_messages"] != actual_dlq
            or report["unroutable_messages"]
            != actual_unroutable
            or messaging["dlq_messages"] != actual_dlq
            or messaging["unroutable_messages"]
            != actual_unroutable
        ):
            return "failed", "Inconsistent error queue counts"

        for queue in ERROR_QUEUES:
            if depths[queue] > expected.get(queue, 0):
                return "failed", (
                    f"Unexpected messages in {queue}"
                )

        expected_violations = []

        if actual_dlq:
            expected_violations.append({
                "code": "DLQ_NOT_EMPTY",
                "count": actual_dlq,
            })

        if actual_unroutable:
            expected_violations.append({
                "code": "UNROUTABLE_NOT_EMPTY",
                "count": actual_unroutable,
            })

        remaining = list(report["violations"])

        for violation in expected_violations:
            if violation not in remaining:
                return "failed", "Missing error queue violation"

            remaining.remove(violation)

        for violation in remaining:
            code = violation["code"]

            if (
                code.startswith("REDIS_")
                or code in {
                    "OUTBOX_PENDING",
                    "BROKER_BACKLOG",
                    "PENDING_SAGA",
                }
            ):
                continue

            return "failed", f"Unexpected violation: {code}"

        if remaining:
            return "pending", "Business state not converged"

        if any(
            depths[queue] != expected.get(queue, 0)
            for queue in QUEUES
        ):
            return "pending", "Queue depths not converged"

        zero_values = (
            report["overbooking"],
            report["drift"],
            report["expired_pending"],
            report["status_counts"]["PENDING_PAYMENT"],
            messaging["outbox_pending"],
            messaging["active_messages"],
        )

        if any(
            type(value) is not int or value != 0
            for value in zero_values
        ):
            return "pending", "Business metrics not converged"

        if (
            redis["drift_complete"] is not True
            or redis["status"] != "consistent"
        ):
            return "pending", "Redis observation incomplete"

        running = messaging["application_processes_running"]

        if (
            set(running) != set(APPLICATIONS)
            or not all(v is True for v in running.values())
            or messaging["consumers_ready"] is not True
        ):
            return "pending", "Applications not ready"

        if report.get("deferred_cross_store_checks"):
            return "pending", "Cross-store checks deferred"

        expected_status = (
            "not_stabilized"
            if expected_violations
            else "consistent"
        )

        if diag["status"] != expected_status:
            return "failed", "Inconsistent stabilization status"

        return "accepted", "Final acceptance criteria satisfied"

    except (KeyError, TypeError, AttributeError, ValueError) as exc:
        return "failed", f"Incomplete audit report: {exc}"


def wait_resilience_invariants(
    profile,
    evidence,
    *,
    expected=None,
    timeout=90,
):
    expected = validate_expected_queues(
        {} if expected is None else expected
    )

    deadline = time.monotonic() + timeout
    attempt = 0

    while True:
        attempt += 1

        report = verifier.verify_invariants(
            "C",
            grace_seconds=profile["grace_seconds"],
            interval_seconds=profile["interval_seconds"],
        )

        raw = json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        )

        verifier.write_report(evidence, raw)

        observation = evidence.with_name(
            f"{evidence.stem}.observation-{attempt:03d}.json"
        )

        verifier.write_report(observation, raw)

        status, reason = classify_report(report, expected)

        verdict = {
            "attempt": attempt,
            "status": status,
            "reason": reason,
            "expected_error_queues": expected,
        }

        verifier.write_report(
            evidence.with_suffix(".verdict.json"),
            json.dumps(verdict, indent=2),
        )

        if status == "accepted":
            return report

        if status == "failed":
            pytest.fail(f"{reason}: {raw}")

        if time.monotonic() >= deadline:
            pytest.fail(
                f"Resilience audit did not converge: "
                f"{reason}: {raw}"
            )

        time.sleep(0.5)
