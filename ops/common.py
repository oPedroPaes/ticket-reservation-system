# Infraestrutura compartilhada pelos scripts operacionais.

import subprocess
from pathlib import Path

import psycopg


ROOT = Path(__file__).resolve().parents[1]


def compose_command(scenario: str) -> list[str]:
    if scenario != "A":
        raise ValueError(f"Unsupported scenario: {scenario}")

    return [
        "docker",
        "compose",
        "-f",
        str(ROOT / "scenario-a-monolith" / "docker-compose.yml"),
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


def connect_database(scenario: str) -> psycopg.Connection:
    if scenario != "A":
        raise ValueError(f"Unsupported scenario: {scenario}")

    return psycopg.connect(
        host="127.0.0.1",
        port=5433,
        dbname="ticket",
        user="ticket",
        password="ticket_local",
        connect_timeout=5,
    )