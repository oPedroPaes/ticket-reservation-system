"""Processamento transacional e deduplicacao de eventos."""

import logging
from collections.abc import Awaitable, Callable
from typing import Any
from time import perf_counter

from shared.messaging.envelope import IntegrationEvent
from shared.messaging.exceptions import PermanentMessageError


logger = logging.getLogger(__name__)


TransactionalHandler = Callable[
    [IntegrationEvent, Any],
    Awaitable[None],
]


class TransactionalInboxHandler:
    def __init__(
        self,
        *,
        uow_factory: Callable[[], Any],
        handlers: dict[str, TransactionalHandler],
    ) -> None:
        self._uow_factory = uow_factory
        self._handlers = dict(handlers)

    async def __call__(
        self,
        event: IntegrationEvent,
    ) -> None:
        started = perf_counter()

        handler = self._handlers.get(event.event_type)

        if handler is None:
            raise PermanentMessageError(
                "No handler registered for event type"
            )

        async with self._uow_factory() as uow:
            registered = await uow.inbox.try_register(
                event.message_id
            )

            if registered:
                await handler(event, uow)
                result = "PROCESSED"

            else:
                result = "DUPLICATE"

            await uow.commit()

        logger.info(
            "Inbox processing completed",
            extra={
                "message_id": str(event.message_id),
                "event_type": event.event_type,
                "correlation_id": event.correlation_id,
                "reservation_id": str(event.aggregate_id),
                "result": result,
                "duration_ms": round(
                    (perf_counter() - started) * 1000,
                    3,
                ),
            },
        )
