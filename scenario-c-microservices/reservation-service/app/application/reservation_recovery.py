# Recuperação das operações Redis após encerramento da transação SQL.

import logging

from collections.abc import Callable

from app.application.dto import (
    CreateReservationData,
)
from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)
from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)

from shared.redis.results import (
    FinalizeHoldResult,
    RollbackStockResult,
)
from shared.redis.types import ReservationAttempt


logger = logging.getLogger(__name__)


async def finalize_committed_reservation(
    attempt: ReservationAttempt,
    uow_factory: Callable[[], ReservationUnitOfWork],
    redis_inventory: RedisInventoryGuard,
) -> None:
    try:
        async with uow_factory() as uow:
            await uow.stock_coordination.acquire_shared(
                attempt.event_id,
            )

            result = await redis_inventory.finalize(
                attempt,
            )

            if result not in (
                FinalizeHoldResult.FINALIZED,
                FinalizeHoldResult.HOLD_NOT_FOUND,
            ):
                logger.warning(
                    "Redis hold finalization incomplete: %s",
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
            "Redis hold finalization failed after commit",
            extra={
                "event_id": str(attempt.event_id),
                "reservation_id": str(
                    attempt.reservation_id
                ),
            },
        )


async def recover_failed_reservation(
    data: CreateReservationData,
    attempt: ReservationAttempt,
    *,
    capacity: int,
    uow_factory: Callable[[], ReservationUnitOfWork],
    redis_inventory: RedisInventoryGuard,
) -> None:
    try:
        async with uow_factory() as uow:
            acquired = await uow.idempotency.try_lock(
                data.idempotency_key,
            )

            if not acquired:
                logger.warning(
                    "Reservation recovery deferred: "
                    "idempotency lock unavailable",
                    extra={
                        "event_id": str(attempt.event_id),
                        "reservation_id": str(
                            attempt.reservation_id
                        ),
                    },
                )

                return

            await uow.stock_coordination.acquire_shared(
                attempt.event_id,
            )

            existing = await uow.idempotency.get_by_key(
                data.idempotency_key,
            )

            reservation = await uow.reservations.get_by_id(
                attempt.reservation_id,
            )

            if existing is not None or reservation is not None:
                logger.warning(
                    "Redis rollback skipped: "
                    "persistent reservation evidence exists",
                    extra={
                        "event_id": str(attempt.event_id),
                        "reservation_id": str(
                            attempt.reservation_id
                        ),
                    },
                )

                return

            result = await redis_inventory.rollback(
                attempt,
                capacity=capacity,
            )

            if result not in (
                RollbackStockResult.ROLLED_BACK,
                RollbackStockResult.NOTHING_TO_ROLLBACK,
            ):
                logger.warning(
                    "Redis reservation rollback incomplete: %s",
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
            "Redis reservation recovery failed",
            extra={
                "event_id": str(attempt.event_id),
                "reservation_id": str(
                    attempt.reservation_id
                ),
            },
        )