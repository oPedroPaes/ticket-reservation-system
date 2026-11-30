# Execução periódica da expiração de reservas pendentes.

import asyncio
import logging
import os
from collections.abc import Callable

from app.config import Settings
from app.modules.reservation.application.expire_reservations import (
    expire_reservations,
)
from app.modules.reservation.application.ports import (
    RedisInventoryGuard,
    ReservationUnitOfWork,
)
from shared.api.errors import APIError, ErrorCode


logger = logging.getLogger(__name__)


async def run_expirer(
    uow_factory: Callable[[], ReservationUnitOfWork],
    settings: Settings,
    *,
    redis_inventory: RedisInventoryGuard,
) -> None:
    interval = settings.expirer_interval_seconds
    grace = settings.expiration_grace_seconds
    batch_size = settings.expirer_batch_size

    loop = asyncio.get_running_loop()
    pid = os.getpid()

    logger.info(
        "Expirer started: pid=%d, interval=%ds, grace=%ds, batch_size=%d",
        pid,
        interval,
        grace,
        batch_size,
    )

    try:
        while True:
            started_at = loop.time()

            try:
                count = await expire_reservations(
                    uow_factory,
                    grace_seconds=grace,
                    batch_size=batch_size,
                    redis_inventory=redis_inventory,
                )

                if count:
                    logger.info(
                        "Expired reservations: pid=%d, count=%d",
                        pid,
                        count,
                    )

            except APIError as exc:
                if exc.code == ErrorCode.SERVICE_UNAVAILABLE:
                    logger.warning(
                        "Expirer infrastructure failure: pid=%d, reason=%s",
                        pid,
                        exc.reason.value,
                    )

                else:
                    logger.error(
                        "Expirer unexpected API error: pid=%d, code=%s",
                        pid,
                        exc.code.value,
                    )

            except Exception as exc:
                logger.error(
                    "Expirer unexpected failure: pid=%d",
                    pid,
                    extra={
                        "exception_type": type(exc).__name__,
                    },
                )

            elapsed = loop.time() - started_at

            # Não sobrepõe ciclos nem tenta compensar execuções atrasadas.
            await asyncio.sleep(
                max(0.0, interval - elapsed),
            )

    finally:
        logger.info(
            "Expirer stopped: pid=%d",
            pid,
        )
