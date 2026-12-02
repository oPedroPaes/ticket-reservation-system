"""Processo worker do Reservation Service."""

import asyncio
import logging

from app.config import Settings


from app.application.event_handler import (
    ReservationEventHandler,
)

from app.workers.expirer import run_expirer

from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)

from app.infrastructure.redis.connection import (
    create_redis_client,
)

from app.workers.signals import (
    install_signal_handlers,
)

from app.workers.messaging import run_messaging
from app.workers.reconciler import run_reconciler
from app.workers.supervisor import supervise

from app.infrastructure.database.unit_of_work import UnitOfWork
from app.infrastructure.redis.runtime import create_stock_runtime

from app.observability import configure_scenario_logging


logger = logging.getLogger(__name__)


async def run_worker(settings: Settings) -> None:
    if settings.process_role != "worker":
        raise ValueError(
            "Reservation Worker requires PROCESS_ROLE=worker"
        )

    stop_event = asyncio.Event()

    install_signal_handlers(stop_event)

    engine = create_engine(settings)

    try:
        redis_client = create_redis_client(settings)

        try:
            session_factory = create_session_factory(engine)

            logger.info(
                "%s worker initialized",
                settings.service_name,
            )

            def uow_factory() -> UnitOfWork:
                return UnitOfWork(
                    session_factory,
                    settings,
                )

            stock = create_stock_runtime(
                settings=settings,
                redis_client=redis_client,
                uow_factory=uow_factory,
            )

            handler = ReservationEventHandler(
                uow_factory=uow_factory,
                redis_inventory=stock.guard,
            )

            await supervise(
                {
                    "messaging": run_messaging(
                        settings,
                        session_factory,
                        stop_event,
                        handler=handler,
                    ),
                    "expirer": run_expirer(
                        uow_factory,
                        settings,
                        stop_event,
                        redis_inventory=stock.guard,
                    ),
                    "stock-reconciler": run_reconciler(
                        stock.reconciler,
                        stock.schedule,
                        settings,
                        stop_event,
                    ),
                },
                stop_event,
                shutdown_timeout=(
                    settings.worker_shutdown_timeout_s
                ),
            )

        finally:
            await redis_client.aclose()

    finally:
        await engine.dispose()

    logger.info(
        "%s worker stopped",
        settings.service_name,
    )


def main() -> None:
    settings = Settings()

    configure_scenario_logging(settings)

    asyncio.run(run_worker(settings))


if __name__ == "__main__":
    main()
