import json

import pytest

from tests.experiment.collectors import parsers as p
from tests.experiment.collectors.sampler import PeriodicSampler


def test_sizes_and_stats_line():
    assert p.parse_size("1.5GiB") == int(1.5 * 1024 ** 3) and p.parse_size("300MB") == 300_000_000
    assert p.parse_size("12B") == 12 and p.parse_size("x") is None and p.parse_size("1 XB") is None
    line = json.dumps({"Name": "c1", "CPUPerc": "150.5%", "MemUsage": "512MiB / 10GB", "PIDs": "7"})
    d = p.parse_docker_stats_line(line)
    assert d["cpu_cores"] == pytest.approx(1.505) and d["mem_limit_bytes"] == 10 * 10 ** 9 and d["pids"] == 7
    assert p.parse_docker_stats_line("garbage") is None
    bad = p.parse_docker_stats_line(json.dumps({"Name": "c", "CPUPerc": "--", "MemUsage": "-- / --", "PIDs": "--"}))
    assert bad["cpu_cores"] is None and bad["mem_used_bytes"] is None and bad["pids"] is None
    assert p.docker_stats_command(["a", "b"])[:2] == ["docker", "stats"]


def test_aggregate_uses_simultaneous_sum_not_sum_of_peaks():
    s = [
        {"t_s": 0, "container": "a", "cpu_cores": 1.0, "mem_used_bytes": 100},
        {"t_s": 0, "container": "b", "cpu_cores": 0.0, "mem_used_bytes": 10},
        {"t_s": 1, "container": "a", "cpu_cores": 0.0, "mem_used_bytes": 10},
        {"t_s": 1, "container": "b", "cpu_cores": 1.0, "mem_used_bytes": 100},
    ]
    a = p.aggregate_simultaneous(s)
    assert a["mem_peak_simultaneous_bytes"] == 110       # nao 200 (soma dos picos)
    assert a["cpu_seconds"] == pytest.approx(1.0) and a["cpu_mean_cores"] == 1.0


def test_aggregate_incomplete_instant_excluded_not_zero():
    s = [{"t_s": 0, "container": "a", "cpu_cores": None, "mem_used_bytes": None}]
    a = p.aggregate_simultaneous(s)
    assert a["mem_peak_simultaneous_bytes"] is None and a["incomplete_instants"] == 1


def test_pg_and_rabbit_and_host():
    assert p.pg_row_to_dict((10, 3, 1, 0, 100))["lock_waiting"] == 1
    assert p.pg_row_to_dict(None)["connections"] is None
    q = p.parse_rabbit_queues(json.dumps([
        {"name": "payment.queue", "messages_ready": 5, "messages_unacknowledged": 2, "messages": 7, "consumers": 1},
        {"name": "payment.queue.retry.5s", "messages": 3, "messages_ready": 3, "messages_unacknowledged": 0},
        {"name": "payment.queue.dlq", "messages": 1, "messages_ready": 1, "messages_unacknowledged": 0},
        {"name": "unroutable.queue", "messages": 4, "messages_ready": 4, "messages_unacknowledged": 0},
    ]))
    assert [r["kind"] for r in q] == ["active", "retry", "dlq", "unroutable"]
    assert all(r["oldest_message_age_s"] is None for r in q)
    assert p.rabbit_summary(q) == {"active_ready": 5, "active_unacked": 2, "retry_total": 3, "dlq_total": 1,
                                   "unroutable_total": 4, "incomplete": False}
    q[0]["unacked"] = None
    s = p.rabbit_summary(q)
    assert s["incomplete"] and s["active_ready"] is None
    assert p.parse_loadavg("0.5 1.0 2.0 1/2 3")["load5"] == 1.0 and p.parse_loadavg("")["load1"] is None
    m = p.parse_meminfo("MemTotal: 1000 kB\nMemAvailable: 500 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n")
    assert m["mem_available_bytes"] == 512000


def test_sampler_survives_collector_errors(tmp_path):
    n = {"i": 0}
    def fn():
        n["i"] += 1
        if n["i"] == 2:
            raise RuntimeError("boom")
        return [{"v": n["i"]}]
    s = PeriodicSampler("x", fn, tmp_path / "x.csv", ("v",), interval_s=1)
    for _ in range(3):
        s.sample_once()
    s.stop()
    lines = (tmp_path / "x.csv").read_text().splitlines()
    assert s.samples == 3 and s.errors == 1 and len(lines) == 4
    assert "RuntimeError: boom" in lines[2]
    with pytest.raises(FileExistsError):
        PeriodicSampler("x", fn, tmp_path / "x.csv", ("v",))


def test_empty_collection_is_an_error(tmp_path):
    path = tmp_path / "empty.csv"
    s = PeriodicSampler("empty", lambda: [], path, ("v",))
    s.sample_once()
    s.stop()
    assert s.samples == s.errors == 1
    assert "Coleta sem registros" in path.read_text()
