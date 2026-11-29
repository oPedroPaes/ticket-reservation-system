# Caso de uso para expiração de reservas pendentes e liberação do estoque.

from collections.abc import Callable
from datetime import timedelta

from app.modules.reservation.application.ports import (
    ReservationUnitOfWork,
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
) -> int:
    if grace_seconds < 0:
        raise ValueError("Expiration grace cannot be negative.")

    if batch_size <= 0:
        raise ValueError("Expiration batch size must be positive.")

    grace = timedelta(seconds=grace_seconds)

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
            decision_time = await repository.current_time()

            if reservation.status != ReservationStatus.PENDING_PAYMENT:
                continue

            if reservation.expires_at > decision_time - grace:
                continue

            cancelled = await cancel_pending(
                reservation,
                CancelReason.EXPIRED,
                repository,
                inventory,
            )

            if cancelled is not None:
                expired_count += 1

        await uow.commit()

    return expired_count
