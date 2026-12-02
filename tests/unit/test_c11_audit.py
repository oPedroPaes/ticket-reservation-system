from copy import deepcopy

import pytest

from ops.scenario_c.broker import QUEUES
from ops.scenario_c.config import APPLICATIONS

from tests.scenario_c_audit import (
    classify_report,
    validate_expected_queues,
)


DLQ = "payment.queue.dlq"


def valid_report():
    return {
        "scenario": "C",
        "overbooking": 0,
        "drift": 0,
        "expired_pending": 0,
        "status_counts": {"PENDING_PAYMENT": 0},
        "violations": [],
        "dlq_messages": 0,
        "unroutable_messages": 0,
        "stabilization_diagnostics": {
            "status": "consistent",
            "stable": True,
        },
        "redis_diagnostics": {
            "drift_complete": True,
            "status": "consistent",
        },
        "messaging_diagnostics": {
            "queues": {
                name: {
                    "ready": 0,
                    "unacked": 0,
                    "total": 0,
                    "dlx_pending": 0,
                }
                for name in QUEUES
            },
            "dlq_messages": 0,
            "unroutable_messages": 0,
            "outbox_pending": 0,
            "active_messages": 0,
            "consumers_ready": True,
            "application_processes_running": {
                name: True for name in APPLICATIONS
            },
        },
    }


def add_error_message(report, queue):
    row = report["messaging_diagnostics"]["queues"][queue]
    row["ready"] += 1
    row["total"] += 1

    if queue == "unroutable.queue":
        field = "unroutable_messages"
        code = "UNROUTABLE_NOT_EMPTY"
    else:
        field = "dlq_messages"
        code = "DLQ_NOT_EMPTY"

    report[field] += 1
    report["messaging_diagnostics"][field] += 1

    report["violations"] = [{
        "code": code,
        "count": report[field],
    }]

    report["stabilization_diagnostics"]["status"] = (
        "not_stabilized"
    )


def test_clean_report_accepted():
    assert classify_report(
        valid_report(), {}
    )[0] == "accepted"


@pytest.mark.parametrize(
    "queue",
    [DLQ, "unroutable.queue"],
)
def test_expected_error_accepted_without_mutation(queue):
    report = valid_report()

    add_error_message(report, queue)

    original = deepcopy(report)

    assert classify_report(
        report, {queue: 1}
    )[0] == "accepted"

    assert report == original


@pytest.mark.parametrize(
    "expected",
    [{}, {"ticket.queue.dlq": 1}],
)
def test_unexpected_error_queue_rejected(expected):
    report = valid_report()
    add_error_message(report, DLQ)

    assert classify_report(
        report, expected
    )[0] == "failed"


def test_excess_error_messages_rejected():
    report = valid_report()

    add_error_message(report, DLQ)
    add_error_message(report, DLQ)

    assert classify_report(
        report, {DLQ: 1}
    )[0] == "failed"


def test_missing_expected_message_not_accepted():
    assert classify_report(
        valid_report(), {DLQ: 1}
    )[0] == "pending"


def test_expected_dlq_does_not_hide_business_violation():
    report = valid_report()
    add_error_message(report, DLQ)

    report["violations"].append({
        "code": "STOCK_CONSERVATION",
    })

    assert classify_report(
        report, {DLQ: 1}
    )[0] == "failed"


@pytest.mark.parametrize(
    "field,value",
    [
        ("overbooking", 1),
        ("drift", 2),
        ("drift", None),
        ("expired_pending", 1),
    ],
)
def test_invalid_metrics_not_accepted(field, value):
    report = valid_report()
    report[field] = value

    assert classify_report(
        report, {}
    )[0] != "accepted"


@pytest.mark.parametrize(
    "field",
    ["outbox_pending", "active_messages"],
)
def test_pending_work_not_accepted(field):
    report = valid_report()
    report["messaging_diagnostics"][field] = 1

    assert classify_report(
        report, {}
    )[0] == "pending"


def test_unstable_report_not_accepted():
    report = valid_report()
    report["stabilization_diagnostics"] = {
        "status": "inconclusive",
        "stable": False,
    }

    assert classify_report(
        report, {}
    )[0] == "pending"


def test_operational_error_rejected():
    report = valid_report()
    report["stabilization_diagnostics"] = {
        "status": "inconclusive",
        "stable": False,
        "reason": "OPERATIONAL_ERROR",
    }

    assert classify_report(
        report, {}
    )[0] == "failed"


def test_incomplete_queue_observation_rejected():
    report = valid_report()

    del report["messaging_diagnostics"]["queues"][DLQ]

    assert classify_report(
        report, {}
    )[0] == "failed"


def test_incomplete_redis_observation_not_accepted():
    report = valid_report()
    report["redis_diagnostics"]["drift_complete"] = False

    assert classify_report(
        report, {}
    )[0] == "pending"


def test_pending_saga_not_accepted():
    report = valid_report()
    report["status_counts"]["PENDING_PAYMENT"] = 1

    assert classify_report(
        report, {}
    )[0] == "pending"


def test_inconsistent_error_queue_counters_rejected():
    report = valid_report()
    add_error_message(report, DLQ)

    report["dlq_messages"] = 0

    assert classify_report(
        report, {DLQ: 1}
    )[0] == "failed"


@pytest.mark.parametrize(
    "expected",
    [
        {"payment.queue": 1},
        {"invalid.queue": 1},
        {DLQ: -1},
        {DLQ: True},
        {DLQ: 1.5},
        {DLQ: 0},
    ],
)
def test_invalid_expected_queue_configuration(expected):
    with pytest.raises(ValueError):
        validate_expected_queues(expected)
