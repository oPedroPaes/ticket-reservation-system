# Interfaces das dependências externas utilizadas pelos casos de uso.

from datetime import datetime
from decimal import Decimal
from types import TracebackType
from typing import Protocol, Self
from uuid import UUID

from app.domain.entities import Payment
from app.domain.enums import PaymentStatus
from shared.payment.simulator import PaymentFaultMode


from app.application.ports.messaging import (
    OutboxRepository,
    InboxRepository,
    CancelledReservationRepository,
)


class PaymentRepository(Protocol):
    async def create(
        self,
        *,
        payment_id: UUID,
        reservation_id: UUID,
        amount: Decimal,
        status: PaymentStatus,
        processed_at: datetime | None = None,
    ) -> Payment:
        ...

    async def get_by_id(
        self,
        payment_id: UUID,
    ) -> Payment | None:
        ...

    async def get_by_reservation_id(
        self,
        reservation_id: UUID,
    ) -> Payment | None:
        ...


    async def reject_approved(self, reservation_id: UUID) -> bool:
        ...


class PaymentFaultRepository(Protocol):
    async def get_mode(self) -> PaymentFaultMode:
        ...

    async def set_mode(
        self,
        mode: PaymentFaultMode,
    ) -> None:
        ...


class PaymentUnitOfWork(Protocol):
    @property
    def outbox(self) -> OutboxRepository:
        ...

    @property
    def inbox(self) -> InboxRepository:
        ...

    @property
    def cancelled_reservations(self) -> CancelledReservationRepository:
        ...

    @property
    def payments(self) -> PaymentRepository:
        ...

    @property
    def payment_fault(self) -> PaymentFaultRepository:
        ...

    async def lock_reservation(self, reservation_id: UUID) -> None:
        ...

    async def current_time(self) -> datetime:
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
