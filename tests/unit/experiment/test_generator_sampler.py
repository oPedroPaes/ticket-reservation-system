import csv
from types import SimpleNamespace

import pytest

from tests.experiment.collectors.generator import GeneratorSampler


def test_generator_cpu_and_memory(tmp_path):
    wall = iter([100.0, 101.0, 103.0])
    cpu = iter([10.0, 10.5, 11.0])

    process = SimpleNamespace(
        pid=123,
        memory_info=lambda: SimpleNamespace(rss=1024),
    )

    path = tmp_path / "generator_stats.csv"

    sampler = GeneratorSampler(
        path,
        t0=100.0,
        clock=lambda: next(wall),
        cpu_clock=lambda: next(cpu),
        process=process,
    )

    sampler.sample(50)
    sampler.sample(50)
    sampler.close()

    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))

    assert len(rows) == 2
    assert float(rows[0]["cpu_cores"]) == pytest.approx(0.5)
    assert float(rows[1]["cpu_cores"]) == pytest.approx(0.25)
    assert float(rows[1]["interval_s"]) == 2.0
    assert float(rows[1]["window_end_s"]) == 3.0
    assert int(rows[0]["active_users"]) == 50
    assert int(rows[0]["rss_bytes"]) == 1024
    assert int(rows[0]["pid"]) == 123


def test_generator_does_not_overwrite_evidence(tmp_path):
    path = tmp_path / "generator_stats.csv"

    path.write_text("existing evidence")

    with pytest.raises(FileExistsError):
        GeneratorSampler(path, t0=0)


def test_generator_samples_real_process(tmp_path):
    import os
    import time

    path = tmp_path / "generator_stats.csv"

    sampler = GeneratorSampler(
        path,
        t0=time.monotonic(),
    )

    sampler.sample(0)
    sampler.close()

    with path.open(newline="") as stream:
        row = next(csv.DictReader(stream))

    assert int(row["pid"]) == os.getpid()
    assert int(row["rss_bytes"]) > 0
    assert float(row["cpu_cores"]) >= 0
    assert float(row["interval_s"]) > 0
