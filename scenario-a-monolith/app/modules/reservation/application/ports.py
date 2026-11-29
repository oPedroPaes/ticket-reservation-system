# Interfaces das dependências externas utilizadas pelos casos de uso.

from datetime import datetime
from decimal import Decimal
from typing import Protocol
from uuid import UUID

from app.modules.reservation.domain.entities import Event


class EventRepository(Protocol):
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
        ...

    async def get_by_id(
        self,
        event_id: UUID,
    ) -> Event | None:
        ...

    async def list(
        self,
        *,
        limit: int,
        offset: int,
    ) -> list[Event]:
        ...


class EventUnitOfWork(Protocol):
    @property
    def events(self) -> EventRepository:
        ...

    async def commit(self) -> None:
        ...

    async def __aenter__(self) -> "EventUnitOfWork":
        ...

    async def __aexit__(
        self,
        exc_type,
        exc,
        tb,
    ) -> None:
        ...