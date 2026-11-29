# Caso de uso para criação de reservas e comprometimento do estoque.

import logging

from collections.abc import Callable
from uuid import uuid4

from app.modules.reservation.application.dto import (
    CreateReservationData,
    CreateReservationResult,
)
from app.modules.reservation.application.ports import (
    RedisInventoryGuard,
    ReservationUnitOfWork,
)
from app.modules.reservation.application.reservation_recovery import (
    finalize_committed_reservation,
    recover_failed_reservation,
)
from app.modules.reservation.domain.exceptions import (
    EventNotFoundError,
    IdempotencyKeyReusedError,
    InventoryConsistencyError,
    OutOfStockError,
    RequestInProgressError,
)

from shared.api.errors import (
    APIError,
    ErrorCode,
    ErrorReason,
)
from shared.domain.validators import (
    calculate_total_amount,
    validate_quantity,
)
from shared.idempotency.reservation_id import (
    calculate_request_hash,
    generate_reservation_id,
)
from shared.redis.results import ReserveStockResult
from shared.redis.types import ReservationAttempt


logger = logging.getLogger(__name__)


def _validate_reserve_result(
    result: ReserveStockResult,
) -> None:
    if result is ReserveStockResult.RESERVED:
        return

    if result is ReserveStockResult.ALREADY_RESERVED:
        raise RequestInProgressError()

    if result is ReserveStockResult.OUT_OF_STOCK:
        raise OutOfStockError()

    if result is ReserveStockResult.STOCK_NOT_INITIALIZED:
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=ErrorReason.STOCK_NOT_INITIALIZED,
        )

    if result in (
        ReserveStockResult.STOCK_RECONCILING,
        ReserveStockResult.STALE_GENERATION,
        ReserveStockResult.INCONSISTENT_STATE,
    ):
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=ErrorReason.STOCK_RECONCILING,
        )

    if result is ReserveStockResult.MARKER_CONFLICT:
        raise InventoryConsistencyError(
            "Conflicting Redis reservation marker."
        )

    raise InventoryConsistencyError(
        f"Unexpected Redis reservation result: {result.name}."
    )


async def create_reservation(
    data: CreateReservationData,
    uow_factory: Callable[[], ReservationUnitOfWork],
    *,
    ttl_seconds: int,
    redis_inventory: RedisInventoryGuard,
) -> CreateReservationResult:
    validate_quantity(data.quantity)

    reservation_id = generate_reservation_id(
        data.idempotency_key,
    )

    request_hash = calculate_request_hash(
        data.event_id,
        data.quantity,
    )

    attempt: ReservationAttempt | None = None
    capacity: int | None = None
    owns_redis_reservation = False
    committed = False

    try:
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
                    raise InventoryConsistencyError(
                        "Idempotency record has no reservation."
                    )

                return CreateReservationResult(
                    reservation=reservation,
                    replayed=True,
                )

            event = await uow.events.get_by_id(
                data.event_id,
            )

            if event is None:
                raise EventNotFoundError()

            capacity = event.capacity

            await uow.stock_coordination.acquire_shared(
                data.event_id,
            )

            generation = (
                await redis_inventory.get_stock_generation(
                    data.event_id,
                )
            )

            if generation is None:
                raise APIError(
                    ErrorCode.SERVICE_UNAVAILABLE,
                    reason=ErrorReason.STOCK_NOT_INITIALIZED,
                )

            attempt = ReservationAttempt(
                event_id=data.event_id,
                reservation_id=reservation_id,
                quantity=data.quantity,
                request_hash=request_hash,
                owner_token=uuid4(),
                stock_generation=generation,
            )

            redis_result = await redis_inventory.reserve(
                attempt,
                capacity=capacity,
            )

            _validate_reserve_result(redis_result)

            owns_redis_reservation = True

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

            committed = True

    except Exception:
        if (
            owns_redis_reservation
            and not committed
            and attempt is not None
            and capacity is not None
        ):
            await recover_failed_reservation(
                data,
                attempt,
                capacity=capacity,
                uow_factory=uow_factory,
                redis_inventory=redis_inventory,
            )

        elif committed:
            logger.exception(
                "Reservation committed before SQL cleanup failure",
                extra={
                    "event_id": str(data.event_id),
                    "reservation_id": str(reservation_id),
                },
            )

        raise

    if attempt is not None:
        await finalize_committed_reservation(
            attempt,
            uow_factory,
            redis_inventory,
        )

    return CreateReservationResult(
        reservation=reservation,
        replayed=False,
    )