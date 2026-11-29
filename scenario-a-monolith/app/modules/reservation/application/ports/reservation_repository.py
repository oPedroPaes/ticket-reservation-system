from datetime import datetime
from decimal import Decimal
from typing import Protocol
from uuid import UUID

from app.modules.reservation.domain.entities import Reservation
from app.modules.reservation.domain.enums import (
    CancelReason,
    ReservationStatus,
)


class ReservationRepository(Protocol):
    async def create(
        self,
        *,
        reservation_id: UUID,
        event_id: UUID,
        quantity: int,
        total_amount: Decimal,
        ttl_seconds: int,
    ) -> Reservation:
        ...

    async def get_by_id(
        self,
        reservation_id: UUID,
    ) -> Reservation | None:
        ...

    async def get_for_update(
        self,
        reservation_id: UUID,
    ) -> Reservation | None:
        ...

    async def current_time(self) -> datetime:
        ...

    async def list_expired_for_update(
        self,
        *,
        cutoff: datetime,
        limit: int,
    ) -> list[Reservation]:
        ...

    async def transition_pending(
        self,
        *,
        reservation_id: UUID,
        status: ReservationStatus,
        cancel_reason: CancelReason | None = None,
    ) -> Reservation | None:
        ...
