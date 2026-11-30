"""Processo worker do Reservation Service."""

import asyncio
import logging

from app.config import Settings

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
                "%s worker initialized; "
                "business tasks are not implemented yet",
                settings.service_name,
            )

            # C3: AMQP consumer and Outbox Relay.
            # C4/C8: stock reconciler and reservation expirer.
            await run_messaging(settings, session_factory, stop_event)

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
