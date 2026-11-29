# Prepara o ambiente dos testes funcionais.

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from ops.common import compose_command
from ops.verify_invariants import verify_invariants
from tests.client.scenario_client import ScenarioClient


ROOT = Path(__file__).resolve().parents[2]

SHORT_PROFILE = (
    ROOT
    / "tests"
    / "config"
    / "scenario-a.short.compose.yml"
)


def run_command(command: list[str]) -> None:
    subprocess.run(
        command,
        cwd=ROOT,
        check=True,
        timeout=120,
    )


def configure_profile(
    scenario: str,
    short: bool,
) -> None:
    command = compose_command(scenario)

    if short:
        command.extend([
            "-f",
            str(SHORT_PROFILE),
        ])

    command.extend([
        "up",
        "-d",
        "--no-deps",
        "--force-recreate",
        "--wait",
        "app",
    ])

    run_command(command)


@pytest.fixture(scope="session")
def scenario() -> str:
    return os.environ.get("SCENARIO", "A")


@pytest.fixture(autouse=True)
def environment(request, scenario):
    if os.environ.get("RUN_FUNCTIONAL") != "1":
        pytest.skip(
            "Set RUN_FUNCTIONAL=1 to authorize "
            "destructive environment preparation."
        )

    if scenario != "A":
        pytest.fail(
            f"Scenario {scenario} is not implemented."
        )

    for marker in ("c_only", "redis", "broker"):
        if request.node.get_closest_marker(marker):
            pytest.skip(
                f"Test marked {marker} does not apply to A."
            )

    short = (
        request.node.get_closest_marker(
            "short_expiration"
        ) is not None
    )

    with ScenarioClient(scenario) as client:
        if client.base_url != "http://127.0.0.1:8000":
            pytest.fail(
                "Functional tests require the local "
                "experimental environment."
            )

        response = client.health()

        assert response.status_code == 200

    run_command([
        sys.executable,
        "-m",
        "ops.reset_environment",
        "--scenario",
        scenario,
    ])

    try:
        if short:
            configure_profile(
                scenario,
                short=True,
            )

        profile = {
            "ttl_seconds": 5 if short else 60,
            "grace_seconds": 1 if short else 10,
            "interval_seconds": 1 if short else 5,
        }

        yield profile

        report = verify_invariants(
            scenario,
            grace_seconds=profile["grace_seconds"],
            interval_seconds=profile["interval_seconds"],
        )

        assert not report["violations"], json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        )

    finally:
        if short:
            configure_profile(
                scenario,
                short=False,
            )


@pytest.fixture
def scenario_client(scenario, environment):
    with ScenarioClient(scenario) as client:
        yield client


@pytest.fixture
def seeded_events(
    scenario,
    environment,
    tmp_path,
):
    output = tmp_path / "events.json"

    run_command([
        sys.executable,
        "-m",
        "ops.seed_data",
        "--scenario",
        scenario,
        "--events", "3",
        "--capacity", "20",
        "--price", "20.00",
        "--output", str(output),
    ])

    return json.loads(
        output.read_text(encoding="utf-8")
    )