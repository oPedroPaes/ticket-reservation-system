"""Gerenciamento de sinais de encerramento."""

import asyncio
import logging
import signal


logger = logging.getLogger(__name__)


def install_signal_handlers(
    stop_event: asyncio.Event,
) -> None:
    loop = asyncio.get_running_loop()

    def request_shutdown(sig: signal.Signals) -> None:
        logger.info(
            "Shutdown requested: %s",
            sig.name,
        )

        stop_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(
            sig,
            request_shutdown,
            sig,
        )
