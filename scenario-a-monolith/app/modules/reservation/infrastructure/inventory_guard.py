# Implementação do controle de estoque com bloqueio pessimista no PostgreSQL.

from decimal import Decimal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.reservation.domain.exceptions import (
    EventNotFoundError,
    InventoryConsistencyError,
    OutOfStockError,
)
from app.modules.reservation.infrastructure.models import EventModel
from shared.domain.validators import validate_quantity


class PessimisticLockInventoryGuard:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def reserve(
        self,
        *,
        event_id: UUID,
        quantity: int,
    ) -> Decimal:
        validate_quantity(quantity)

        statement = (
            select(EventModel)
            .where(EventModel.id == event_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )

        result = await self._session.execute(statement)
        event = result.scalar_one_or_none()

        if event is None:
            raise EventNotFoundError()

        if event.available_quantity < quantity:
            raise OutOfStockError()

        event.available_quantity -= quantity

        await self._session.flush()

        return event.price

    async def release(
        self,
        *,
        event_id: UUID,
        quantity: int,
    ) -> None:
        validate_quantity(quantity)

        statement = (
            select(EventModel)
            .where(EventModel.id == event_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )

        result = await self._session.execute(statement)
        event = result.scalar_one_or_none()

        if event is None:
            raise InventoryConsistencyError(
                "Reservation event does not exist."
            )

        available_quantity = (
            event.available_quantity + quantity
        )

        if available_quantity > event.capacity:
            raise InventoryConsistencyError(
                "Inventory release exceeds event capacity."
            )

        event.available_quantity = available_quantity

        await self._session.flush()
