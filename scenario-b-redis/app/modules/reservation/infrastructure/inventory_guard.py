# Persistência condicional do estoque no PostgreSQL.

from decimal import Decimal
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.reservation.domain.exceptions import (
    EventNotFoundError,
    InventoryConsistencyError,
    OutOfStockError,
)
from app.modules.reservation.infrastructure.models import EventModel
from shared.domain.validators import validate_quantity


class PostgresInventoryGuard:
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
            update(EventModel)
            .where(
                EventModel.id == event_id,
                EventModel.available_quantity >= quantity,
            )
            .values(
                available_quantity=(
                    EventModel.available_quantity - quantity
                ),
            )
            .returning(EventModel.price)
        )

        result = await self._session.execute(statement)
        price = result.scalar_one_or_none()

        if price is not None:
            return price

        event_result = await self._session.execute(
            select(EventModel.id).where(
                EventModel.id == event_id,
            )
        )

        if event_result.scalar_one_or_none() is None:
            raise EventNotFoundError()

        raise OutOfStockError()

    async def release(
        self,
        *,
        event_id: UUID,
        quantity: int,
    ) -> None:
        validate_quantity(quantity)

        statement = (
            update(EventModel)
            .where(
                EventModel.id == event_id,
                EventModel.available_quantity
                <= EventModel.capacity - quantity,
            )
            .values(
                available_quantity=(
                    EventModel.available_quantity + quantity
                ),
            )
            .returning(EventModel.id)
        )

        result = await self._session.execute(statement)

        if result.scalar_one_or_none() is None:
            raise InventoryConsistencyError(
                "Reservation event does not exist "
                "or inventory release exceeds event capacity."
            )
