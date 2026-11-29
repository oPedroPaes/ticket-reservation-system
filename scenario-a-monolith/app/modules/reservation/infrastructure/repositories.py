# Implementação das operações de persistência das reservas e consultas ao banco.

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.reservation.domain.entities import Event
from app.modules.reservation.infrastructure.models import EventModel


class PostgresEventRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _to_entity(model: EventModel) -> Event:
        return Event(
            id=model.id,
            name=model.name,
            description=model.description,
            event_date=model.event_date,
            capacity=model.capacity,
            available_quantity=model.available_quantity,
            price=model.price,
            created_at=model.created_at,
        )

    async def create(
        self,
        *,
        event_id: UUID,
        name: str,
        description: str,
        event_date: datetime,
        capacity: int,
        price: Decimal,
    ) -> Event:
        model = EventModel(
            id=event_id,
            name=name,
            description=description,
            event_date=event_date,
            capacity=capacity,
            available_quantity=capacity,
            price=price,
        )

        self._session.add(model)

        await self._session.flush()
        await self._session.refresh(model)

        return self._to_entity(model)

    async def get_by_id(
        self,
        event_id: UUID,
    ) -> Event | None:
        model = await self._session.get(
            EventModel,
            event_id,
        )

        if model is None:
            return None

        return self._to_entity(model)

    async def list(
        self,
        *,
        limit: int,
        offset: int,
    ) -> list[Event]:
        statement = (
            select(EventModel)
            .order_by(
                EventModel.created_at.asc(),
                EventModel.id.asc(),
            )
            .limit(limit)
            .offset(offset)
        )

        result = await self._session.scalars(statement)

        return [
            self._to_entity(model)
            for model in result.all()
        ]