import asyncio

from unittest.mock import patch

import pytest

from ops.common import (
    SUPPORTED_SCENARIOS,
    capture_command,
    compose_command,
    connect_database,
    connect_redis,
    has_redis,
    validate_scenario,
)


def test_supported_scenarios():
    assert SUPPORTED_SCENARIOS == ("A", "B")


@pytest.mark.parametrize(
    "scenario",
    ["C", "D", "a", "b", "", "../"],
)
def test_unsupported_scenarios(scenario):
    with pytest.raises(ValueError):
        validate_scenario(scenario)


@pytest.mark.parametrize(
    ("scenario", "directory"),
    [
        ("A", "scenario-a-monolith"),
        ("B", "scenario-b-redis"),
    ],
)
def test_compose_command(scenario, directory):
    command = compose_command(scenario)

    assert command[:3] == [
        "docker", "compose", "-f"
    ]

    assert command[3].endswith(
        f"/{directory}/docker-compose.yml"
    )


@pytest.mark.parametrize(
    ("scenario", "expected"),
    [
        ("A", False),
        ("B", True),
    ],
)
def test_redis_support(scenario, expected):
    assert has_redis(scenario) is expected


@pytest.mark.parametrize(
    ("scenario", "port"),
    [
        ("A", 5433),
        ("B", 5434),
    ],
)
def test_database_target(scenario, port):
    with patch("ops.common.psycopg.connect") as connect:
        connect_database(scenario)

        connect.assert_called_once_with(
            host="127.0.0.1",
            port=port,
            dbname="ticket",
            user="ticket",
            password="ticket_local",
            connect_timeout=5,
        )


def test_redis_rejected_for_a():
    with pytest.raises(ValueError):
        connect_redis("A")


def test_redis_target_b():
    async def check():
        client = connect_redis("B")

        try:
            settings = (
                client.connection_pool.connection_kwargs
            )

            assert settings["host"] == "127.0.0.1"
            assert settings["port"] == 6380
            assert settings["db"] == 0

            assert settings["socket_connect_timeout"] == 1
            assert settings["socket_timeout"] == 2
            assert settings["decode_responses"] is True
            assert settings["health_check_interval"] == 30

            assert (
                client.connection_pool.max_connections
                == 1
            )

        finally:
            await client.aclose()

    asyncio.run(check())


def test_capture_command():
    assert capture_command(
        ["printf", "OK\n"]
    ) == "OK"
