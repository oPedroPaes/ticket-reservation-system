from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from tests.resilience import test_scenario_c_redis as module


def mock_connection():
    connection = MagicMock()

    cursor = (
        connection.cursor.return_value
        .__enter__.return_value
    )

    return connection, cursor


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "available",
    [20, 19, 18, 0],
)
async def test_hot_observation_uses_current_stock(
    monkeypatch,
    available,
):
    connection, cursor = mock_connection()

    redis = MagicMock()

    event = {
        "event_id": str(uuid4()),
        "capacity": 20,
        "available_quantity": 20,
    }

    monkeypatch.setattr(
        module,
        "try_acquire_exclusive",
        MagicMock(return_value=True),
    )

    monkeypatch.setattr(
        module,
        "read_stock",
        MagicMock(return_value={
            "capacity": 20,
            "available_quantity": available,
        }),
    )

    expected = {
        "status": "consistent",
        "drift": 0,
    }

    inspect = AsyncMock(return_value=expected)

    monkeypatch.setattr(
        module,
        "inspect_event",
        inspect,
    )

    result = await module.sample_hot_event(
        connection,
        redis,
        event,
        "test-run-id",
    )

    assert result == expected

    inspect.assert_awaited_once_with(
        redis,
        cursor,
        {
            "event_id": event["event_id"],
            "capacity": 20,
            "available_quantity": available,
        },
        "test-run-id",
        include_identity=True,
    )

    assert event["available_quantity"] == 20


@pytest.mark.asyncio
async def test_hot_observation_busy_lock(
    monkeypatch,
):
    connection, _ = mock_connection()

    monkeypatch.setattr(
        module,
        "try_acquire_exclusive",
        MagicMock(return_value=False),
    )

    read_stock = MagicMock()
    inspect = AsyncMock()

    monkeypatch.setattr(
        module,
        "read_stock",
        read_stock,
    )

    monkeypatch.setattr(
        module,
        "inspect_event",
        inspect,
    )

    result = await module.sample_hot_event(
        connection,
        MagicMock(),
        {
            "event_id": str(uuid4()),
            "capacity": 20,
            "available_quantity": 20,
        },
        "test-run-id",
    )

    assert result["status"] == "inconclusive"
    assert result["reason"] == "POSTGRES_EVENT_LOCK_BUSY"
    assert result["drift"] is None

    read_stock.assert_not_called()
    inspect.assert_not_awaited()


@pytest.mark.asyncio
async def test_hot_observation_missing_event(
    monkeypatch,
):
    connection, _ = mock_connection()

    monkeypatch.setattr(
        module,
        "try_acquire_exclusive",
        MagicMock(return_value=True),
    )

    monkeypatch.setattr(
        module,
        "read_stock",
        MagicMock(return_value=None),
    )

    inspect = AsyncMock()

    monkeypatch.setattr(
        module,
        "inspect_event",
        inspect,
    )

    result = await module.sample_hot_event(
        connection,
        MagicMock(),
        {
            "event_id": str(uuid4()),
            "capacity": 20,
            "available_quantity": 20,
        },
        "test-run-id",
    )

    assert result["status"] == "inconclusive"
    assert result["reason"] == "POSTGRES_EVENT_DISAPPEARED"
    assert result["drift"] is None

    inspect.assert_not_awaited()
