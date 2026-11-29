# Caso de uso para criação de eventos e inicialização do estoque de ingressos.

import logging

from collections.abc import Callable
from uuid import uuid4

from app.modules.reservation.application.dto import CreateEventData
from app.modules.reservation.application.ports import (
    EventUnitOfWork,
    RedisInventoryGuard,
)
from app.modules.reservation.domain.entities import Event

from shared.domain.validators import validate_event_pricing
from shared.redis.results import InitializeStockResult


logger = logging.getLogger(__name__)


async def create_event(
    data: CreateEventData,
    uow_factory: Callable[[], EventUnitOfWork],
    *,
    redis_inventory: RedisInventoryGuard,
) -> Event:
    validate_event_pricing(data.capacity, data.price)

    async with uow_factory() as uow:
        event = await uow.events.create(
            event_id=uuid4(),
            name=data.name,
            description=data.description,
            event_date=data.event_date,
            capacity=data.capacity,
            price=data.price,
        )

        await uow.commit()

    # O PostgreSQL já confirmou a criação do evento.
    # A inicialização Redis não participa da transação SQL.
    try:
        result = await redis_inventory.initialize(
            event_id=event.id,
            capacity=event.capacity,
        )

    except Exception:
        logger.exception(
            "Redis stock initialization failed after event commit",
            extra={"event_id": str(event.id)},
        )

    else:
        if result not in (
            InitializeStockResult.INITIALIZED,
            InitializeStockResult.ALREADY_INITIALIZED,
        ):
            logger.warning(
                "Redis stock initialization incomplete: %s",
                result.name,
                extra={"event_id": str(event.id)},
            )

    return event