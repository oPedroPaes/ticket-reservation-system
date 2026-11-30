# Execução periódica do reconciliador de estoque.

import asyncio
import logging
import os

from app.config import Settings

from shared.redis.cycle_schedule import (
    RedisCycleSchedule,
)
from shared.redis.reconciliation import (
    ReconciliationStatus,
    StockReconciler,
)
from shared.redis.results import (
    ClaimCycleWindowResult,
)


logger = logging.getLogger(__name__)


async def run_reconciler(
    reconciler: StockReconciler,
    schedule: RedisCycleSchedule,
    settings: Settings,
    stop_event: asyncio.Event,
) -> None:
    interval = settings.reconciler_interval_seconds

    loop = asyncio.get_running_loop()

    logger.info(
        "Stock reconciler started: pid=%s interval=%ss",
        os.getpid(),
        interval,
    )

    try:
        while not stop_event.is_set():
            started = loop.time()

            try:
                claim = await schedule.claim(interval)

                if claim is ClaimCycleWindowResult.CLAIMED:
                    result = await reconciler.run_cycle()

                    if result.acquired:
                        counts: dict[str, int] = {}

                        for event in result.events:
                            status = event.status.value

                            counts[status] = (
                                counts.get(status, 0) + 1
                            )

                            if event.status in (
                                ReconciliationStatus.CORRECTED,
                                ReconciliationStatus.REBUILT,
                                ReconciliationStatus.INCONSISTENT,
                                ReconciliationStatus.ABORTED,
                                ReconciliationStatus.FAILED,
                            ):
                                plan = event.plan

                                logger.log(
                                    logging.INFO
                                    if event.status in (
                                        ReconciliationStatus.CORRECTED,
                                        ReconciliationStatus.REBUILT,
                                    )
                                    else logging.WARNING,
                                    (
                                        "Stock reconciliation: "
                                        "event=%s status=%s "
                                        "drift=%s expected=%s reason=%s"
                                    ),
                                    event.event_id,
                                    status,
                                    plan.drift if plan else None,
                                    (
                                        plan.expected_available
                                        if plan
                                        else None
                                    ),
                                    event.reason,
                                    extra={
                                        "event_id": str(event.event_id),
                                        "result": status,
                                        "reason": event.reason,
                                    },
                                )

                        logger.info(
                            (
                                "Reconciliation cycle: "
                                "sequence=%s events=%s "
                                "results=%s reason=%s"
                            ),
                            result.sequence,
                            len(result.events),
                            counts,
                            result.reason,
                        )

                    else:
                        logger.debug(
                            "Reconciliation cycle skipped: %s",
                            result.reason,
                        )

                elif claim is not ClaimCycleWindowResult.BUSY:
                    logger.warning(
                        "Reconciliation schedule rejected: %s",
                        claim.name,
                    )

            except Exception:
                logger.exception(
                    "Reconciliation worker iteration failed"
                )

            elapsed = loop.time() - started

            remaining = max(
                0.0,
                interval - elapsed,
            )

            if remaining > 0:
                try:
                    async with asyncio.timeout(remaining):
                        await stop_event.wait()

                except TimeoutError:
                    pass

            else:
                await asyncio.sleep(0)

    finally:
        logger.info(
            "Stock reconciler stopped: pid=%s",
            os.getpid(),
        )
