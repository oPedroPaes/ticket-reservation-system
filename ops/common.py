# Infraestrutura compartilhada pelos scripts operacionais.

import subprocess
from pathlib import Path

import psycopg


ROOT = Path(__file__).resolve().parents[1]

SUPPORTED_SCENARIOS = ("A", "B")

SCENARIO_DIRECTORIES = {
    "A": "scenario-a-monolith",
    "B": "scenario-b-redis",
}

DATABASE_PORTS = {
    "A": 5433,
    "B": 5434,
}

REDIS_URLS = {
    "B": "redis://127.0.0.1:6380/0",
}


def validate_scenario(scenario: str) -> None:
    if scenario not in SUPPORTED_SCENARIOS:
        raise ValueError(
            f"Unsupported scenario: {scenario}"
        )


def has_redis(scenario: str) -> bool:
    validate_scenario(scenario)

    return scenario in REDIS_URLS


def compose_command(scenario: str) -> list[str]:
    validate_scenario(scenario)

    return [
        "docker",
        "compose",
        "-f",
        str(
            ROOT
            / SCENARIO_DIRECTORIES[scenario]
            / "docker-compose.yml"
        ),
    ]


def run_command(
    command: list[str],
    *,
    input_text: str | None = None,
) -> None:
    subprocess.run(
        command,
        cwd=ROOT,
        input=input_text,
        text=True,
        check=True,
    )


def capture_command(command: list[str]) -> str:
    result = subprocess.run(
        command,
        cwd=ROOT,
        text=True,
        stdout=subprocess.PIPE,
        check=True,
    )

    return result.stdout.strip()


def connect_database(
    scenario: str,
) -> psycopg.Connection:
    validate_scenario(scenario)

    return psycopg.connect(
        host="127.0.0.1",
        port=DATABASE_PORTS[scenario],
        dbname="ticket",
        user="ticket",
        password="ticket_local",
        connect_timeout=5,
    )


def connect_redis(scenario: str):
    validate_scenario(scenario)

    if not has_redis(scenario):
        raise ValueError(
            f"Redis is not supported by scenario {scenario}"
        )

    from redis.asyncio import Redis
    from redis.asyncio.retry import Retry
    from redis.backoff import NoBackoff

    return Redis.from_url(
        REDIS_URLS[scenario],
        max_connections=1,
        socket_connect_timeout=1,
        socket_timeout=2,
        health_check_interval=30,
        decode_responses=True,
        encoding="utf-8",
        retry=Retry(NoBackoff(), 0),
        retry_on_error=[],
    )
