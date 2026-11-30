"""Processo worker do microsserviço."""

import asyncio
import logging

from app.config import Settings

from app.application.event_handler import PaymentEventHandler

from app.infrastructure.messaging.runtime import (
    create_uow_factory,
)

from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)

from app.workers.signals import (
    install_signal_handlers,
)

from app.workers.messaging import run_messaging

from app.observability import configure_scenario_logging


logger = logging.getLogger(__name__)


async def run_worker(settings: Settings) -> None:
    if settings.process_role != "worker":
        raise ValueError(
            "Worker requires PROCESS_ROLE=worker"
        )

    stop_event = asyncio.Event()

    install_signal_handlers(stop_event)

    engine = create_engine(settings)

    try:
        session_factory = create_session_factory(engine)

        handler = PaymentEventHandler(
            uow_factory=create_uow_factory(
                settings,
                session_factory,
            ),
            config=settings.payment_config(),
        )

        logger.info(
            "%s worker initialized",
            settings.service_name,
        )

        await run_messaging(
            settings,
            session_factory,
            stop_event,
            handler=handler,
        )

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
