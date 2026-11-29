from app.modules.reservation.application.ports import (
    InventoryGuard,
    ReservationRepository,
)
from app.modules.reservation.domain.entities import Reservation
from app.modules.reservation.domain.enums import (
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
