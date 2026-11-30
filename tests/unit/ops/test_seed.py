import asyncio
import json
import subprocess

from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import pytest

import ops.seed_data as seed

from shared.redis.results import (
    InitializeStockResult,
)


PARAMETERS = {
    "events": 3,
    "capacity": 100,
    "price": Decimal("50.00"),
}


def test_deterministic_manifest():
    first = seed.build_events(**PARAMETERS)
    second = seed.build_events(**PARAMETERS)

    assert first == second
    assert len(first) == 3

    assert len({
        event["id"] for event in first
    }) == 3

    for event in first:
        assert UUID(event["id"]).version == 5
        assert event["capacity"] == 100
        assert event["price"] == "50.00"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("events", 0),
        ("events", -1),
        ("events", True),
        ("capacity", 0),
        ("capacity", -1),
        ("capacity", 2147483648),
        ("price", Decimal("-1.00")),
        ("price", Decimal("NaN")),
        ("price", Decimal("Infinity")),
    ],
)
def test_invalid_parameters(field, value):
    parameters = dict(PARAMETERS)
    parameters[field] = value

    with pytest.raises(ValueError):
        seed.build_events(**parameters)


def test_seed_a_preserved(tmp_path):
    output = tmp_path / "events.json"

    with (
        patch.object(seed, "insert_events") as insert,
        patch.object(seed, "connect_redis") as redis,
        patch.object(seed, "run_command") as command,
    ):
        seed.seed_data(
            "A",
            output=output,
            **PARAMETERS,
        )

        insert.assert_called_once_with(
            "A",
            seed.build_events(**PARAMETERS),
        )

        redis.assert_not_called()
        command.assert_not_called()

    assert json.loads(output.read_text()) == (
        seed.build_events(**PARAMETERS)
    )


def configure_database(connect):
    cursor = (
        connect.return_value
        .__enter__.return_value
        .cursor.return_value
        .__enter__.return_value
    )

    cursor.fetchone.return_value = (1,)


@pytest.mark.parametrize(
    "failure",
    [
        None,
        "redis_unavailable",
        "redis_residual",
        "postgres_insert",
        "redis_initialize",
        "healthcheck",
        "manifest_publication",
    ],
)
def test_seed_b_flow(tmp_path, failure):
    output = tmp_path / "events.json"
    operations = []

    def run(command, **kwargs):
        if command[-2:] == ["config", "--quiet"]:
            operations.append("config")

        elif command[-2:] == ["stop", "app"]:
            operations.append("stop")

        elif "up" in command:
            operations.append("start")

            assert not output.exists()

            if failure == "healthcheck":
                raise subprocess.CalledProcessError(
                    1, command
                )

        else:
            pytest.fail(f"Unexpected command: {command}")

    async def redis_available(scenario):
        operations.append("redis_check")

        if failure == "redis_unavailable":
            raise RuntimeError("Redis unavailable")

    async def redis_empty(scenario):
        operations.append("redis_empty")

        if failure == "redis_residual":
            raise ValueError("Residual Redis state")

    def insert(scenario, events):
        operations.append("postgres_insert")

        assert not output.exists()

        if failure == "postgres_insert":
            raise RuntimeError("PostgreSQL failure")

    async def initialize(scenario, events):
        operations.append("redis_initialize")

        assert not output.exists()

        if failure == "redis_initialize":
            raise RuntimeError("Redis initialization failed")

    original_replace = seed.os.replace

    def publish(source, destination):
        operations.append("publish")

        if failure == "manifest_publication":
            raise OSError("Manifest publication failed")

        original_replace(source, destination)

    with (
        patch.object(seed, "connect_database") as database,
        patch.object(seed, "run_command", side_effect=run),
        patch.object(
            seed,
            "check_redis_available",
            side_effect=redis_available,
        ),
        patch.object(
            seed,
            "check_redis_empty",
            side_effect=redis_empty,
        ),
        patch.object(
            seed,
            "insert_events",
            side_effect=insert,
        ),
        patch.object(
            seed,
            "initialize_redis_events",
            side_effect=initialize,
        ),
        patch.object(
            seed.os,
            "replace",
            side_effect=publish,
        ),
    ):
        configure_database(database)

        if failure is None:
            seed.seed_data(
                "B",
                output=output,
                **PARAMETERS,
            )

        else:
            with pytest.raises((
                RuntimeError,
                ValueError,
                OSError,
                subprocess.CalledProcessError,
            )):
                seed.seed_data(
                    "B",
                    output=output,
                    **PARAMETERS,
                )

    expected = [
        "config",
        "redis_check",
        "stop",
        "redis_empty",
        "postgres_insert",
        "redis_initialize",
        "start",
        "publish",
    ]

    failure_stage = {
        "redis_unavailable": "redis_check",
        "redis_residual": "redis_empty",
        "postgres_insert": "postgres_insert",
        "redis_initialize": "redis_initialize",
        "healthcheck": "start",
        "manifest_publication": "publish",
    }

    if failure is None:
        assert operations == expected
        assert output.exists()

        assert json.loads(output.read_text()) == (
            seed.build_events(**PARAMETERS)
        )

    else:
        last = failure_stage[failure]

        assert operations == expected[
            :expected.index(last) + 1
        ]

        assert not output.exists()

    assert set(tmp_path.iterdir()) == (
        {output} if failure is None else set()
    )


@pytest.mark.parametrize(
    ("keys", "accepted"),
    [
        ([], True),
        (["reconciler:sequence"], True),
        (
            [
                "reconciler:sequence",
                "reconciler:next_cycle_at",
                "reconciler:cycle",
            ],
            True,
        ),
        (["event:invalid:available"], False),
        (["holds:invalid"], False),
        (["unexpected:key"], False),
    ],
)
def test_redis_cleanliness(keys, accepted):
    async def scan():
        for key in keys:
            yield key

    client = MagicMock()
    client.scan_iter.side_effect = scan
    client.aclose = AsyncMock()

    with patch.object(
        seed,
        "connect_redis",
        return_value=client,
    ):
        if accepted:
            asyncio.run(
                seed.check_redis_empty("B")
            )

        else:
            with pytest.raises(ValueError):
                asyncio.run(
                    seed.check_redis_empty("B")
                )

    client.aclose.assert_awaited_once()


@pytest.mark.parametrize(
    "result",
    [
        item
        for item in InitializeStockResult
        if item is not InitializeStockResult.INITIALIZED
    ],
)
def test_reject_unexpected_initialization(result):
    client = MagicMock()
    client.aclose = AsyncMock()

    inventory = MagicMock()

    inventory.get_run_id = AsyncMock(
        return_value="a" * 40
    )

    inventory.initialize = AsyncMock(
        return_value=result
    )

    with (
        patch.object(
            seed,
            "connect_redis",
            return_value=client,
        ),
        patch(
            "shared.redis.inventory.RedisInventory",
            return_value=inventory,
        ),
    ):
        with pytest.raises(RuntimeError):
            asyncio.run(
                seed.initialize_redis_events(
                    "B",
                    seed.build_events(**PARAMETERS),
                )
            )

    client.aclose.assert_awaited_once()
