# Caso de uso para expiração de reservas pendentes e liberação do estoque.

from collections.abc import Callable
from datetime import timedelta
from uuid import UUID

from app.modules.reservation.application.ports import (
    RedisInventoryGuard,
    ReservationUnitOfWork,
)
from app.modules.reservation.application.stock_compensation import (
    AuthorizedCompensation,
    compensate_committed_reservation,
    prepare_stock_compensation,
)
from app.modules.reservation.application.transitions import (
    cancel_pending,
)
from app.modules.reservation.domain.enums import (
    CancelReason,
    ReservationStatus,
)


async def expire_reservations(
    uow_factory: Callable[[], ReservationUnitOfWork],
    *,
    grace_seconds: int,
    batch_size: int,
    redis_inventory: RedisInventoryGuard,
) -> int:
    if grace_seconds < 0:
        raise ValueError("Expiration grace cannot be negative.")

    if batch_size <= 0:
        raise ValueError("Expiration batch size must be positive.")

    grace = timedelta(seconds=grace_seconds)

    authorizations: list[AuthorizedCompensation] = []
    locked_events: set[UUID] = set()

    async with uow_factory() as uow:
        repository = uow.reservations
        inventory = uow.inventory

        cutoff = await repository.current_time() - grace

        reservations = await repository.list_expired_for_update(
            cutoff=cutoff,
            limit=batch_size,
        )

        if not reservations:
            return 0

        expired_count = 0

        # Mantém a ordem dos locks de eventos entre os lotes.
        reservations.sort(
            key=lambda reservation: (
                reservation.event_id,
                reservation.id,
            ),
        )

        for reservation in reservations:
            if reservation.status != ReservationStatus.PENDING_PAYMENT:
                continue

            if reservation.event_id not in locked_events:
                await uow.stock_coordination.acquire_shared(
                    reservation.event_id,
                )

                locked_events.add(reservation.event_id)

            decision_time = await repository.current_time()

            if reservation.expires_at > decision_time - grace:
                continue

            cancelled = await cancel_pending(
                reservation,
                CancelReason.EXPIRED,
                repository,
                inventory,
            )

            if cancelled is None:
                continue

            expired_count += 1

            authorization = await prepare_stock_compensation(
                cancelled,
                uow,
                redis_inventory,
            )

            if authorization is not None:
                authorizations.append(authorization)

        await uow.commit()

    for authorization in authorizations:
        await compensate_committed_reservation(
            authorization,
            uow_factory,
            redis_inventory,
        )

    return expired_count
