"""Supervisão das tarefas críticas do worker."""

import asyncio
import logging

from collections.abc import Coroutine, Mapping
from typing import Any


logger = logging.getLogger(__name__)


async def supervise(
    tasks: Mapping[str, Coroutine[Any, Any, None]],
    stop_event: asyncio.Event,
    *,
    shutdown_timeout: float = 10.0,
) -> None:
    running = {
        asyncio.create_task(coroutine, name=name)
        for name, coroutine in tasks.items()
    }

    stop_task = asyncio.create_task(
        stop_event.wait(),
        name="shutdown-signal",
    )

    try:
        done, _ = await asyncio.wait(
            running | {stop_task},
            return_when=asyncio.FIRST_COMPLETED,
        )

        # Falhas críticas devem ser propagadas mesmo
        # quando coincidem com o sinal de encerramento.
        for task in done - {stop_task}:
            if task.cancelled():
                raise RuntimeError(
                    f"Critical task cancelled: {task.get_name()}"
                )

            exception = task.exception()

            if exception is not None:
                raise RuntimeError(
                    f"Critical task failed: {task.get_name()}"
                ) from exception

            if not stop_event.is_set():
                raise RuntimeError(
                    f"Critical task exited unexpectedly: "
                    f"{task.get_name()}"
                )

    finally:
        stop_event.set()

        stop_task.cancel()

        await asyncio.gather(
            stop_task,
            return_exceptions=True,
        )

        if running:
            _, pending = await asyncio.wait(
                running,
                timeout=shutdown_timeout,
            )

            if pending:
                logger.warning(
                    "Cancelling %s tasks after shutdown timeout",
                    len(pending),
                )

                for task in pending:
                    task.cancel()

            results = await asyncio.gather(
                *running,
                return_exceptions=True,
            )

            for result in results:
                if isinstance(result, Exception):
                    logger.error(
                        "Worker task failed: %s",
                        type(result).__name__,
                    )
