import json

from types import SimpleNamespace

import pytest

from ops.scenario_c.broker import QUEUES

from tests.experiment.collectors.operational import (
    CollectorGroup,
    build_collectors,
    docker_rows,
    host_rows,
    rabbit_rows,
)


CID = "a" * 64

BASELINE = {
    "app": {"Id": CID},
    "postgres": {"Id": "b" * 64},
}


def stats(cid=CID):
    return {
        "ID": cid[:12],
        "Name": "app",
        "CPUPerc": "150%",
        "MemUsage": "512MiB / 10GB",
        "PIDs": "7",
    }


def test_docker_sample_uses_authorized_ids():
    calls = []

    def execute(*args, timeout):
        calls.append(args)
        return json.dumps(stats())

    rows = docker_rows(
        BASELINE, execute=execute
    )

    assert "--no-stream" in calls[0]
    assert CID in calls[0]

    by_service = {
        row["service"]: row for row in rows
    }

    assert by_service["app"]["cpu_cores"] == 1.5

    assert by_service["postgres"]["cpu_cores"] is None

    assert by_service["postgres"]["mem_used_bytes"] is None


def test_unknown_container_rejected():
    with pytest.raises(RuntimeError, match="Unknown"):
        docker_rows(
            BASELINE,
            execute=lambda *a, **k: json.dumps(
                stats("c" * 64)
            ),
        )


def test_duplicate_container_rejected():
    line = json.dumps(stats())

    with pytest.raises(RuntimeError, match="Duplicate"):
        docker_rows(
            BASELINE,
            execute=lambda *a, **k: line + "\n" + line,
        )


def test_negative_cpu_rejected():
    row = stats()
    row["CPUPerc"] = "-1%"

    with pytest.raises(RuntimeError, match="Invalid Docker"):
        docker_rows(
            BASELINE,
            execute=lambda *a, **k: json.dumps(row),
        )


def test_host_metrics(tmp_path):
    (tmp_path / "loadavg").write_text(
        "1.0 2.0 3.0 1/2 3"
    )

    (tmp_path / "meminfo").write_text(
        "MemTotal: 1000 kB\n"
        "MemAvailable: 500 kB\n"
        "SwapTotal: 100 kB\n"
        "SwapFree: 50 kB\n"
    )

    row = host_rows(tmp_path)[0]

    assert row["load1"] == 1
    assert row["mem_available_bytes"] == 512000
    assert row["swap_free_bytes"] == 51200


def test_host_incomplete_metrics_rejected(tmp_path):
    (tmp_path / "loadavg").write_text("1 2 3")
    (tmp_path / "meminfo").write_text("")

    with pytest.raises(RuntimeError, match="Incomplete"):
        host_rows(tmp_path)


def queues():
    return [
        {
            "name": name,
            "messages_ready": 0,
            "messages_unacknowledged": 0,
            "messages": 0,
            "consumers": 1 if name in {
                "reservation.queue",
                "payment.queue",
                "ticket.queue",
            } else 0,
        }
        for name in sorted(QUEUES)
    ]


def test_all_rabbit_queues_observed():
    rows = rabbit_rows(queues)

    assert len(rows) == 16

    assert all(
        row["oldest_message_age_s"] is None
        for row in rows
    )


def test_missing_rabbit_queue_rejected():
    with pytest.raises(RuntimeError, match="inventory"):
        rabbit_rows(lambda: queues()[:-1])


def test_missing_rabbit_metric_rejected():
    payload = queues()
    payload[0].pop("messages")

    with pytest.raises(RuntimeError, match="Invalid RabbitMQ"):
        rabbit_rows(lambda: payload)


def test_collector_stop_attempts_every_worker():
    called = []

    def bad():
        called.append("bad")
        raise RuntimeError("still running")

    group = CollectorGroup([
        SimpleNamespace(
            name="good",
            stop=lambda: called.append("good"),
        ),
        SimpleNamespace(name="bad", stop=bad),
    ])

    with pytest.raises(RuntimeError, match="still running"):
        group.stop()

    assert called == ["bad", "good"]


@pytest.mark.parametrize("scenario", ["A", "B", "C"])
def test_collectors_match_scenario(tmp_path, scenario):
    group = build_collectors(
        scenario,
        BASELINE,
        tmp_path,
        rabbit_fetch=queues if scenario == "C" else None,
    )

    expected = {
        "docker",
        "host",
        "postgres",
    }

    if scenario == "C":
        expected.add("rabbitmq")

    try:
        assert set(group.diagnostics()) == expected
    finally:
        group.stop()


def test_c_requires_rabbit_collector(tmp_path):
    with pytest.raises(RuntimeError, match="required"):
        build_collectors("C", BASELINE, tmp_path)
