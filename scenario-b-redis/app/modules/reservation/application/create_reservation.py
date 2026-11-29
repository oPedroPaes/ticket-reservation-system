# Caso de uso para criação de reservas e comprometimento do estoque.

from collections.abc import Callable

from app.modules.reservation.application.dto import (
    CreateReservationData,
    CreateReservationResult,
)
from app.modules.reservation.application.ports import (
    ReservationUnitOfWork,
)
from app.modules.reservation.domain.exceptions import (
    IdempotencyKeyReusedError,
    RequestInProgressError,
)
from shared.domain.validators import (
    calculate_total_amount,
    validate_quantity,
)
from shared.idempotency.reservation_id import (
    calculate_request_hash,
    generate_reservation_id,
)


async def create_reservation(
    data: CreateReservationData,
    uow_factory: Callable[[], ReservationUnitOfWork],
    *,
    ttl_seconds: int,
) -> CreateReservationResult:
    validate_quantity(data.quantity)

    reservation_id = generate_reservation_id(
        data.idempotency_key,
    )

    request_hash = calculate_request_hash(
        data.event_id,
        data.quantity,
    )

    async with uow_factory() as uow:
        acquired = await uow.idempotency.try_lock(
            data.idempotency_key,
        )

        if not acquired:
            raise RequestInProgressError()

        existing = await uow.idempotency.get_by_key(
            data.idempotency_key,
        )

        if existing is not None:
            if existing.request_hash != request_hash:
                raise IdempotencyKeyReusedError()

            reservation = await uow.reservations.get_by_id(
                existing.reservation_id,
            )

            if reservation is None:
                raise RuntimeError(
                    "Idempotency record has no reservation."
                )

            return CreateReservationResult(
                reservation=reservation,
                replayed=True,
            )

        unit_price = await uow.inventory.reserve(
            event_id=data.event_id,
            quantity=data.quantity,
        )

        total_amount = calculate_total_amount(
            unit_price,
            data.quantity,
        )

        reservation = await uow.reservations.create(
            reservation_id=reservation_id,
            event_id=data.event_id,
            quantity=data.quantity,
            total_amount=total_amount,
            ttl_seconds=ttl_seconds,
        )

        await uow.idempotency.create(
            key=data.idempotency_key,
            request_hash=request_hash,
            reservation_id=reservation.id,
        )

        await uow.commit()

    return CreateReservationResult(
        reservation=reservation,
        replayed=False,
    )