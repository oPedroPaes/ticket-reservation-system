"""Execucao das tarefas de mensageria do worker."""

import asyncio
import logging

from app.config import Settings
from app.workers.supervisor import supervise

from app.infrastructure.messaging.runtime import (
    create_amqp_connection,
    create_publisher,
    create_consumer,
    create_outbox_relay,

)

from shared.messaging.outbox_relay import wait_or_stop


logger = logging.getLogger(__name__)


async def run_messaging(
    settings: Settings,
    session_factory,
    stop_event: asyncio.Event,
    *,
    handlers=None,
) -> None:
    handlers = handlers or {}

    while not stop_event.is_set():
        amqp = create_amqp_connection(settings)

        try:
            await amqp.__aenter__()

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            logger.warning(
                "AMQP initialization failed",
                extra={
                    "result": "FAILED",
                    "reason": type(exc).__name__,
                },
            )

            await wait_or_stop(
                stop_event,
                settings.amqp_reconnect_interval_s,
            )

            continue

        try:
            logger.info(
                "AMQP connection initialized",
                extra={"result": "CONNECTED"},
            )

            publisher = create_publisher(
                settings,
                amqp,
            )

            tasks = {}

            if handlers:
                consumer = create_consumer(
                    settings,
                    amqp,
                    publisher,
                    session_factory,
                    handlers,
                )

                tasks["consumer"] = consumer.run(
                    stop_event
                )

            relay = create_outbox_relay(
                settings,
                publisher,
                session_factory,
            )

            tasks["outbox-relay"] = relay.run(
                stop_event
            )

            if not handlers:
                logger.info(
                    "Consumer disabled: no business handlers registered"
                )

            await supervise(
                tasks,
                stop_event,
                shutdown_timeout=(
                    settings.worker_shutdown_timeout_s
                ),
            )

            return

        finally:
            await amqp.close()
