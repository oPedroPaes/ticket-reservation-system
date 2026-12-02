from app.application.ports.inventory_guard import InventoryGuard
from app.application.ports.reservation_repository import ReservationRepository
from app.domain.entities import Reservation
from app.domain.enums import (
    CancelReason,
    ReservationStatus,
)


async def confirm_pending(
    reservation: Reservation,
    repository: ReservationRepository,
) -> Reservation | None:
    return await repository.transition_pending(
        reservation_id=reservation.id,
        status=ReservationStatus.CONFIRMED,
    )


async def cancel_pending(
    reservation: Reservation,
    reason: CancelReason,
    repository: ReservationRepository,
    inventory: InventoryGuard,
) -> Reservation | None:
    cancelled = await repository.transition_pending(
        reservation_id=reservation.id,
        status=ReservationStatus.CANCELLED,
        cancel_reason=reason,
    )

    if cancelled is None:
        return None

    await inventory.release(
        event_id=cancelled.event_id,
        quantity=cancelled.quantity,
    )

    return cancelled
