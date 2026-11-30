"""Cancelamento manual de reservas pendentes."""

import logging

from collections.abc import Callable
from uuid import UUID

from app.application.cancellation import (
    cancel_locked_reservation,
)

from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)

from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)

from app.application.stock_compensation import (
    compensate_committed_reservation,
)

from app.domain.entities import Reservation

from app.domain.enums import (
    CancelReason,
    ReservationStatus,
)

from app.domain.exceptions import (
    InvalidStateTransitionError,
    ReservationNotFoundError,
)

from shared.observability.context import bind_context


logger = logging.getLogger(__name__)


async def cancel_reservation(
    reservation_id: UUID,
    uow_factory: Callable[[], ReservationUnitOfWork],
    *,
    redis_inventory: RedisInventoryGuard,
    correlation_id: str,
) -> Reservation:
    bind_context(reservation_id=reservation_id)

    async with uow_factory() as uow:
        reservation = await uow.reservations.get_for_update(
            reservation_id
        )

        if reservation is None:
            raise ReservationNotFoundError()

        bind_context(event_id=reservation.event_id)

        if reservation.status != ReservationStatus.PENDING_PAYMENT:
            raise InvalidStateTransitionError()

        await uow.stock_coordination.acquire_shared(
            reservation.event_id
        )

        cancellation = await cancel_locked_reservation(
            reservation,
            CancelReason.USER_REQUEST,
            uow,
            redis_inventory=redis_inventory,
            occurred_at=await uow.reservations.current_time(),
            correlation_id=correlation_id,
            publish_cancellation=True,
        )

        await uow.commit()

    if cancellation.authorization is not None:
        await compensate_committed_reservation(
            cancellation.authorization,
            uow_factory,
            redis_inventory,
        )

    logger.info(
        "Manual reservation cancellation committed",
        extra={
            "event_id": str(reservation.event_id),
            "reservation_id": str(reservation.id),
            "correlation_id": correlation_id,
            "result": "CANCELLED",
            "reason": CancelReason.USER_REQUEST.value,
        },
    )

    return cancellation.reservation
