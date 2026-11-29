# Caso de uso para cancelamento de reservas pendentes e liberação do estoque.

from collections.abc import Callable
from uuid import UUID

from app.modules.reservation.application.ports import (
    ReservationUnitOfWork,
)
from app.modules.reservation.application.transitions import (
    cancel_pending,
)
from app.modules.reservation.domain.entities import Reservation
from app.modules.reservation.domain.enums import (
    CancelReason,
    ReservationStatus,
)
from app.modules.reservation.domain.exceptions import (
    InvalidStateTransitionError,
    ReservationNotFoundError,
)
from shared.observability.context import bind_context


async def cancel_reservation(
    reservation_id: UUID,
    uow_factory: Callable[[], ReservationUnitOfWork],
) -> Reservation:
    bind_context(reservation_id=reservation_id)

    async with uow_factory() as uow:
        reservation = await uow.reservations.get_for_update(
            reservation_id,
        )

        if reservation is None:
            raise ReservationNotFoundError()

        bind_context(event_id=reservation.event_id)

        if reservation.status != ReservationStatus.PENDING_PAYMENT:
            raise InvalidStateTransitionError()

        cancelled = await cancel_pending(
            reservation,
            CancelReason.USER_REQUEST,
            uow.reservations,
            uow.inventory,
        )

        if cancelled is None:
            raise InvalidStateTransitionError()

        await uow.commit()

    return cancelled
