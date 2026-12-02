"""Protocolo transacional comum de cancelamento."""

from dataclasses import dataclass
from datetime import datetime

from app.application.integration_events import (
    build_reservation_cancelled,
    persist_integration_event,
)

from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)

from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)

from app.application.stock_compensation import (
    AuthorizedCompensation,
    prepare_stock_compensation,
)

from app.application.transitions import cancel_pending

from app.domain.entities import Reservation
from app.domain.enums import CancelReason, ReservationStatus
from app.domain.exceptions import InventoryConsistencyError


@dataclass(frozen=True, slots=True)
class CancellationResult:
    reservation: Reservation
    authorization: AuthorizedCompensation | None


async def cancel_locked_reservation(
    reservation: Reservation,
    reason: CancelReason,
    uow: ReservationUnitOfWork,
    *,
    redis_inventory: RedisInventoryGuard,
    occurred_at: datetime,
    correlation_id: str,
    publish_cancellation: bool,
) -> CancellationResult:
    # Pre-condicoes:
    # - UoW ativa;
    # - row lock da reserva;
    # - advisory lock compartilhado do evento.

    if reservation.status != ReservationStatus.PENDING_PAYMENT:
        raise InventoryConsistencyError(
            "Cancellation requires a locked pending reservation"
        )

    cancelled = await cancel_pending(
        reservation,
        reason,
        uow.reservations,
        uow.inventory,
    )

    if cancelled is None:
        raise InventoryConsistencyError(
            "Locked reservation could not be cancelled"
        )

    authorization = await prepare_stock_compensation(
        cancelled,
        uow,
        redis_inventory,
    )

    if publish_cancellation:
        integration_event = build_reservation_cancelled(
            cancelled,
            occurred_at=occurred_at,
            correlation_id=correlation_id,
        )

        await persist_integration_event(
            integration_event,
            uow,
        )

    return CancellationResult(
        reservation=cancelled,
        authorization=authorization,
    )
