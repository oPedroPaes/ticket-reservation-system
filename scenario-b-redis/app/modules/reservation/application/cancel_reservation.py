# Caso de uso para cancelamento de reservas pendentes e liberação do estoque.

from collections.abc import Callable
from uuid import UUID

from app.modules.reservation.application.ports import (
    RedisInventoryGuard,
    ReservationUnitOfWork,
)
from app.modules.reservation.application.stock_compensation import (
    compensate_committed_reservation,
    prepare_stock_compensation,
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
    *,
    redis_inventory: RedisInventoryGuard,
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

        await uow.stock_coordination.acquire_shared(
            reservation.event_id,
        )

        cancelled = await cancel_pending(
            reservation,
            CancelReason.USER_REQUEST,
            uow.reservations,
            uow.inventory,
        )

        if cancelled is None:
            raise InvalidStateTransitionError()

        authorization = await prepare_stock_compensation(
            cancelled,
            uow,
            redis_inventory,
        )

        await uow.commit()

    if authorization is not None:
        await compensate_committed_reservation(
            authorization,
            uow_factory,
            redis_inventory,
        )

    return cancelled
