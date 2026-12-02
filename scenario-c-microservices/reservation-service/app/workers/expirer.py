"""Execucao periodica da expiracao de reservas."""

import asyncio
import logging
import os

from collections.abc import Callable

from app.config import Settings

from app.application.expire_reservations import (
    expire_reservations,
)

from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)

from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)

from shared.api.errors import APIError, ErrorCode
from shared.messaging.outbox_relay import wait_or_stop


logger = logging.getLogger(__name__)


async def run_expirer(
    uow_factory: Callable[[], ReservationUnitOfWork],
    settings: Settings,
    stop_event: asyncio.Event,
    *,
    redis_inventory: RedisInventoryGuard,
) -> None:
    interval = settings.expirer_interval_seconds
    grace = settings.expiration_grace_seconds
    batch_size = settings.expirer_batch_size

    loop = asyncio.get_running_loop()

    logger.info(
        "Expirer started: pid=%s interval=%ss grace=%ss batch_size=%s",
        os.getpid(),
        interval,
        grace,
        batch_size,
    )

    try:
        while not stop_event.is_set():
            started = loop.time()

            try:
                count = await expire_reservations(
                    uow_factory,
                    grace_seconds=grace,
                    batch_size=batch_size,
                    redis_inventory=redis_inventory,
                )

                if count:
                    logger.info(
                        "Expired reservations: count=%s",
                        count,
                        extra={
                            "result": "EXPIRED_BATCH",
                        },
                    )

            except APIError as exc:
                if exc.code == ErrorCode.SERVICE_UNAVAILABLE:
                    logger.warning(
                        "Expirer infrastructure failure",
                        extra={
                            "result": "FAILED",
                            "reason": (
                                exc.reason.value
                                if exc.reason is not None
                                else exc.code.value
                            ),
                        },
                    )

                else:
                    logger.exception(
                        "Expirer unexpected API failure"
                    )

            except Exception:
                logger.exception(
                    "Expirer iteration failed"
                )

            elapsed = loop.time() - started

            remaining = max(
                0.0,
                interval - elapsed,
            )

            if remaining > 0:
                await wait_or_stop(
                    stop_event,
                    remaining,
                )

            else:
                await asyncio.sleep(0)

    finally:
        logger.info(
            "Expirer stopped: pid=%s",
            os.getpid(),
        )
