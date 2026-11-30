"""Caso de uso de compra assincrona."""

from collections.abc import Callable

from app.application.create_reservation import (
    create_reservation,
)

from app.application.dto import (
    CreateReservationData,
    CreateReservationResult,
)

from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)

from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)

from app.application.ports.stock_rebuilder import (
    StockRebuilder,
)


async def purchase(
    data: CreateReservationData,
    uow_factory: Callable[[], ReservationUnitOfWork],
    *,
    ttl_seconds: int,
    correlation_id: str,
    redis_inventory: RedisInventoryGuard,
    stock_rebuilder: StockRebuilder | None = None,
) -> CreateReservationResult:
    return await create_reservation(
        data,
        uow_factory,
        ttl_seconds=ttl_seconds,
        correlation_id=correlation_id,
        redis_inventory=redis_inventory,
        stock_rebuilder=stock_rebuilder,
    )
