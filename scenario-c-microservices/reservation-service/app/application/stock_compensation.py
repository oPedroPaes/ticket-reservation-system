# Coordenação da compensação Redis de reservas canceladas.

import logging

from collections.abc import Callable
from dataclasses import dataclass
from uuid import uuid4

from app.application.ports.redis_inventory_guard import RedisInventoryGuard
from app.application.ports.unit_of_work import ReservationUnitOfWork
from app.domain.entities import Reservation
from app.domain.enums import ReservationStatus
from app.domain.exceptions import (
    InventoryConsistencyError,
)

from shared.idempotency.reservation_id import calculate_request_hash
from shared.redis.results import (
    AuthorizeReleaseResult,
    CompensateStockResult,
)
from shared.redis.types import CompensationAttempt


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class AuthorizedCompensation:
    attempt: CompensationAttempt
    capacity: int


async def prepare_stock_compensation(
    reservation: Reservation,
    uow: ReservationUnitOfWork,
    redis_inventory: RedisInventoryGuard,
) -> AuthorizedCompensation | None:
    if reservation.status != ReservationStatus.CANCELLED:
        raise InventoryConsistencyError(
            "Stock compensation requires a cancelled reservation."
        )

    event = await uow.events.get_by_id(
        reservation.event_id,
    )

    if event is None:
        raise InventoryConsistencyError(
            "Cancelled reservation has no event."
        )

    try:
        generation = (
            await redis_inventory.get_stock_generation(
                reservation.event_id,
            )
        )

        if generation is None:
            logger.warning(
                "Redis compensation deferred: missing stock generation",
                extra={
                    "event_id": str(reservation.event_id),
                    "reservation_id": str(reservation.id),
                },
            )

            return None

        attempt = CompensationAttempt(
            event_id=reservation.event_id,
            reservation_id=reservation.id,
            quantity=reservation.quantity,
            request_hash=calculate_request_hash(
                reservation.event_id,
                reservation.quantity,
            ),
            compensation_token=uuid4(),
            stock_generation=generation,
        )

        result = await redis_inventory.authorize_release(
            attempt,
            capacity=event.capacity,
        )

        if result is not AuthorizeReleaseResult.AUTHORIZED:
            logger.warning(
                "Redis compensation authorization incomplete: %s",
                result.name,
                extra={
                    "event_id": str(reservation.event_id),
                    "reservation_id": str(reservation.id),
                },
            )

            return None

        logger.info(
            "Redis stock compensation authorized",
            extra={
                "event_id": str(reservation.event_id),
                "reservation_id": str(reservation.id),
                "result": result.name,
            },
        )

        return AuthorizedCompensation(
            attempt=attempt,
            capacity=event.capacity,
        )

    except Exception:
        logger.exception(
            "Redis compensation authorization failed",
            extra={
                "event_id": str(reservation.event_id),
                "reservation_id": str(reservation.id),
            },
        )

        return None


async def compensate_committed_reservation(
    authorization: AuthorizedCompensation,
    uow_factory: Callable[[], ReservationUnitOfWork],
    redis_inventory: RedisInventoryGuard,
) -> None:
    attempt = authorization.attempt

    try:
        async with uow_factory() as uow:
            await uow.stock_coordination.acquire_shared(
                attempt.event_id,
            )

            result = await redis_inventory.compensate(
                attempt,
                capacity=authorization.capacity,
            )

            logger.info(
                "Redis stock compensation result",
                extra={
                    "event_id": str(attempt.event_id),
                    "reservation_id": str(attempt.reservation_id),
                    "result": result.name,
                },
            )

            if result not in (
                CompensateStockResult.COMPENSATED,
                CompensateStockResult.ALREADY_COMPENSATED,
            ):
                logger.warning(
                    "Redis stock compensation incomplete: %s",
                    result.name,
                    extra={
                        "event_id": str(attempt.event_id),
                        "reservation_id": str(
                            attempt.reservation_id
                        ),
                    },
                )

    except Exception:
        logger.exception(
            "Redis stock compensation failed after commit",
            extra={
                "event_id": str(attempt.event_id),
                "reservation_id": str(
                    attempt.reservation_id
                ),
            },
        )
