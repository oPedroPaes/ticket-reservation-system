import json

from pathlib import Path

import pytest

from tests.experiment.cli import (
    CLIError,
    benchmark_lock,
    main,
)


ROOT = Path(__file__).resolve().parents[3]


def args(*extra):
    return [
        "--scenario", "A",
        "--profile", "perf_u50_high",
        *extra,
    ]


def test_dry_run_without_calibration(capsys):
    assert main(
        args("--dry-run"),
        root=ROOT,
    ) == 0

    output = json.loads(
        capsys.readouterr().out
    )

    assert output["official_ready"] is False

    assert set(
        output["effective_parameters"]["pending_parameters"]
    ) == {"capacity", "price"}


def test_dry_run_has_no_results_side_effect(
    tmp_path, capsys,
):
    results = tmp_path / "results"

    assert main(
        args(
            "--dry-run",
            "--capacity", "100000",
            "--price", "20.00",
            "--results-root", str(results),
        ),
        root=ROOT,
    ) == 0

    output = json.loads(
        capsys.readouterr().out
    )

    params = output["effective_parameters"]

    assert params["capacity"] == 100000
    assert params["price"] == "20.00"
    assert params["pending_parameters"] == []
    assert not results.exists()


def test_matrix_size(capsys):
    assert main(
        ["--list-matrix"],
        root=ROOT,
    ) == 0

    result = json.loads(
        capsys.readouterr().out
    )

    assert result["summary"]["total"] == 168


@pytest.mark.parametrize(
    "extra",
    [
        ["--capacity", "0"],
        ["--capacity", "-1"],
        ["--price", "-1"],
        ["--price", "NaN"],
        ["--price", "10.123"],
        ["--duplicate-count", "1"],
        ["--repetition", "100"],
    ],
)
def test_invalid_parameters_rejected(
    extra, capsys,
):
    assert main(
        args("--dry-run", *extra),
        root=ROOT,
    ) == 2


def test_official_execution_blocked(capsys):
    assert main(
        args(
            "--execute-official",
            "--allow-reset",
            "--capacity", "1000",
            "--price", "20.00",
        ),
        root=ROOT,
    ) == 2

    assert "experimental freeze" in (
        capsys.readouterr().err
    )


def test_pilot_requires_reset_authorization(capsys):
    assert main(
        args(
            "--execute-pilot",
            "--capacity", "1000",
            "--price", "20.00",
        ),
        root=ROOT,
    ) == 2

    assert "--allow-reset" in (
        capsys.readouterr().err
    )


def test_pilot_requires_calibration_parameters(capsys):
    assert main(
        args(
            "--execute-pilot",
            "--allow-reset",
        ),
        root=ROOT,
    ) == 2

    assert "Missing pilot parameters" in (
        capsys.readouterr().err
    )


def test_c_pilot_passes_configuration_gate(
    monkeypatch, capsys,
):
    from tests.experiment import cli

    monkeypatch.delenv(
        "TCC_OPS_C_PROJECT",
        raising=False,
    )

    def fake_execute(cfg, args, params, root):
        cli.validate_execution(cfg, args, params)
        assert cfg.scenario == "C"
        return 0

    monkeypatch.setattr(
        cli,
        "execute_pilot",
        fake_execute,
    )

    assert main(
        [
            "--scenario", "C",
            "--profile", "perf_u50_high",
            "--execute-pilot",
            "--allow-reset",
            "--capacity", "1000",
            "--price", "20.00",
        ],
        root=ROOT,
    ) == 0


def test_amqp_count_explicit(capsys):
    assert main(
        [
            "--scenario", "C",
            "--profile", "fault_amqp_duplicate",
            "--dry-run",
            "--capacity", "1000",
            "--price", "20.00",
        ],
        root=ROOT,
    ) == 0

    result = json.loads(
        capsys.readouterr().out
    )

    assert (
        result["effective_parameters"]["pending_parameters"]
        == ["duplicate_count"]
    )


def test_concurrent_benchmark_rejected(tmp_path):
    lock = tmp_path / "benchmark.lock"

    with benchmark_lock(lock):
        with pytest.raises(
            CLIError, match="Another benchmark"
        ):
            with benchmark_lock(lock):
                pytest.fail("Second lock acquired")


def test_lock_released_after_exception(tmp_path):
    lock = tmp_path / "benchmark.lock"

    with pytest.raises(RuntimeError):
        with benchmark_lock(lock):
            raise RuntimeError("interrupted")

    with benchmark_lock(lock):
        assert lock.exists()
