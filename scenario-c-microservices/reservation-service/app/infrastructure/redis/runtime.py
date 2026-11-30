"""Composicao das dependencias de estoque do Reservation Service."""

from collections.abc import Callable
from dataclasses import dataclass

from redis.asyncio import Redis

from app.config import Settings
from app.infrastructure.database.unit_of_work import UnitOfWork

from app.infrastructure.database.reconciliation_persistence import (
    PostgresReconciliationPersistence,
)

from app.infrastructure.redis.inventory_guard import (
    RedisInventoryGuardAdapter,
)

from shared.redis.coordination import RedisCoordination
from shared.redis.cycle_schedule import RedisCycleSchedule
from shared.redis.inventory import RedisInventory
from shared.redis.snapshot import RedisStockReader
from shared.redis.reconciliation_writer import RedisStockWriter

from shared.redis.reconciliation import (
    ReconciliationConfig,
    StockReconciler,
)


@dataclass(frozen=True, slots=True)
class StockRuntime:
    inventory: RedisInventory
    guard: RedisInventoryGuardAdapter
    reconciler: StockReconciler
    schedule: RedisCycleSchedule


def create_stock_runtime(
    *,
    settings: Settings,
    redis_client: Redis,
    uow_factory: Callable[[], UnitOfWork],
) -> StockRuntime:
    inventory = RedisInventory(
        redis_client,
        reserved_ttl_seconds=(
            settings.reserved_marker_ttl_seconds
        ),
        released_ttl_seconds=(
            settings.released_marker_ttl_seconds
        ),
    )

    guard = RedisInventoryGuardAdapter(
        inventory
    )

    reconciler = StockReconciler(
        persistence=PostgresReconciliationPersistence(
            uow_factory
        ),
        inventory=inventory,
        coordination=RedisCoordination(
            redis_client
        ),
        reader=RedisStockReader(
            redis_client
        ),
        writer=RedisStockWriter(
            redis_client
        ),
        config=ReconciliationConfig(
            hold_min_age_seconds=(
                settings.hold_min_age_seconds
            ),
            required_cycles=(
                settings.reconciler_confirm_cycles
            ),
            lease_ttl_seconds=(
                settings.rebuilding_marker_ttl_seconds
            ),
        ),
    )

    return StockRuntime(
        inventory=inventory,
        guard=guard,
        reconciler=reconciler,
        schedule=RedisCycleSchedule(
            redis_client
        ),
    )
