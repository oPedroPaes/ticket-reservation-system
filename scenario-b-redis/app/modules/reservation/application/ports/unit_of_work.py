from types import TracebackType
from typing import Protocol, Self

from app.modules.payment.application.ports import PaymentUnitOfWork
from app.modules.reservation.application.ports.event_repository import (
    EventRepository,
)
from app.modules.reservation.application.ports.idempotency_repository import (
    IdempotencyRepository,
)
from app.modules.reservation.application.ports.inventory_guard import (
    InventoryGuard,
)
from app.modules.reservation.application.ports.reservation_repository import (
    ReservationRepository,
)
from app.modules.ticket.application.ports import TicketUnitOfWork
from app.modules.reservation.application.ports.stock_coordination import (
    StockCoordination,
)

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
    def inventory(self) -> InventoryGuard:
        ...

    @property
    def stock_coordination(self) -> StockCoordination:
        ...


class PurchaseUnitOfWork(
    ReservationUnitOfWork,
    PaymentUnitOfWork,
    TicketUnitOfWork,
    Protocol,
):
    pass
