"""Expiracao transacional de reservas pendentes."""

import logging

from collections.abc import Callable
from datetime import timedelta
from uuid import UUID, uuid4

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
    AuthorizedCompensation,
    compensate_committed_reservation,
)

from app.domain.entities import Reservation

from app.domain.enums import (
    CancelReason,
    ReservationStatus,
)


logger = logging.getLogger(__name__)


async def expire_reservations(
    uow_factory: Callable[[], ReservationUnitOfWork],
    *,
    grace_seconds: int,
    batch_size: int,
    redis_inventory: RedisInventoryGuard,
) -> int:
    if grace_seconds < 0:
        raise ValueError(
            "Expiration grace cannot be negative"
        )

    if batch_size <= 0:
        raise ValueError(
            "Expiration batch size must be positive"
        )

    grace = timedelta(seconds=grace_seconds)

    locked_events: set[UUID] = set()

    authorizations: list[AuthorizedCompensation] = []

    expired: list[tuple[Reservation, str]] = []

    async with uow_factory() as uow:
        repository = uow.reservations

        cutoff = await repository.current_time() - grace

        reservations = await repository.list_expired_for_update(
            cutoff=cutoff,
            limit=batch_size,
        )

        if not reservations:
            return 0

        reservations.sort(
            key=lambda reservation: (
                reservation.event_id,
                reservation.id,
            )
        )

        for reservation in reservations:
            if reservation.status != ReservationStatus.PENDING_PAYMENT:
                continue

            if reservation.event_id not in locked_events:
                await uow.stock_coordination.acquire_shared(
                    reservation.event_id
                )

                locked_events.add(
                    reservation.event_id
                )

            decision_time = await repository.current_time()

            if reservation.expires_at > decision_time - grace:
                continue

            correlation_id = str(uuid4())

            cancellation = await cancel_locked_reservation(
                reservation,
                CancelReason.EXPIRED,
                uow,
                redis_inventory=redis_inventory,
                occurred_at=decision_time,
                correlation_id=correlation_id,
                publish_cancellation=True,
            )

            expired.append(
                (
                    cancellation.reservation,
                    correlation_id,
                )
            )

            if cancellation.authorization is not None:
                authorizations.append(
                    cancellation.authorization
                )

        await uow.commit()

    for authorization in authorizations:
        await compensate_committed_reservation(
            authorization,
            uow_factory,
            redis_inventory,
        )

    for reservation, correlation_id in expired:
        logger.info(
            "Reservation expiration committed",
            extra={
                "event_id": str(reservation.event_id),
                "reservation_id": str(reservation.id),
                "correlation_id": correlation_id,
                "result": "CANCELLED",
                "reason": CancelReason.EXPIRED.value,
            },
        )

    return len(expired)
