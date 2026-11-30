from types import TracebackType
from typing import Protocol, Self

from app.application.ports.event_repository import EventRepository
from app.application.ports.reservation_repository import ReservationRepository
from app.application.ports.idempotency_repository import IdempotencyRepository
from app.application.ports.messaging import (
    OutboxRepository,
    InboxRepository,
)


from app.application.ports.inventory_guard import InventoryGuard
from app.application.ports.stock_coordination import StockCoordination


class EventUnitOfWork(Protocol):
    @property
    def events(self) -> EventRepository:
        ...

    async def commit(self) -> None:
        ...

    async def __aenter__(self) -> Self:
        ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        ...


class ReservationUnitOfWork(EventUnitOfWork, Protocol):
    @property
    def reservations(self) -> ReservationRepository:
        ...

    @property
    def idempotency(self) -> IdempotencyRepository:
        ...

    @property
    def outbox(self) -> OutboxRepository:
        ...

    @property
    def inbox(self) -> InboxRepository:
        ...

    @property
    def inventory(self) -> InventoryGuard:
        ...

    @property
    def stock_coordination(self) -> StockCoordination:
        ...
