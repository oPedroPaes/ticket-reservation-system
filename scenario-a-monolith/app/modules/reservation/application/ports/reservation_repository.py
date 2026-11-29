from decimal import Decimal
from typing import Protocol
from uuid import UUID

from app.modules.reservation.domain.entities import Reservation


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