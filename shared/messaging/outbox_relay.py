"""Publicacao de eventos persistidos na Outbox."""

import asyncio
import json
import logging
from collections.abc import Callable
from typing import Any
from time import perf_counter

from shared.messaging.envelope import decode_event
from shared.messaging.publisher import ConfirmedPublisher
from shared.messaging.routing import validate_routing_key


logger = logging.getLogger(__name__)


async def wait_or_stop(
    stop_event: asyncio.Event,
    delay: float,
) -> None:
    try:
        async with asyncio.timeout(delay):
            await stop_event.wait()

    except TimeoutError:
        pass


class OutboxRelay:
    def __init__(
        self,
        *,
        uow_factory: Callable[[], Any],
        publisher: ConfirmedPublisher,
        poll_interval_ms: int = 50,
        batch_size: int = 100,
        backoff_initial_s: float = 1,
        backoff_max_s: float = 5,
    ) -> None:
        if backoff_initial_s > backoff_max_s:
            raise ValueError("Invalid outbox backoff configuration")

        self._uow_factory = uow_factory
        self._publisher = publisher
        self._poll_interval = poll_interval_ms / 1000
        self._batch_size = batch_size
        self._backoff_initial = backoff_initial_s
        self._backoff_max = backoff_max_s

    async def publish_one(self) -> bool:
        started = perf_counter()

        async with self._uow_factory() as uow:
            record = await uow.outbox.get_pending_for_update()

            if record is None:
                return False

            event = decode_event(
                json.dumps(
                    record.payload,
                    ensure_ascii=False,
                    separators=(",", ":"),
                    allow_nan=False,
                ).encode("utf-8")
            )

            if record.message_id != event.message_id:
                raise ValueError("Outbox message ID mismatch")

            if record.aggregate_id != event.aggregate_id:
                raise ValueError("Outbox aggregate ID mismatch")

            validate_routing_key(
                event,
                record.routing_key,
            )

            await self._publisher.publish_event(event)

            updated = await uow.outbox.mark_published(
                event.message_id
            )

            if not updated:
                raise RuntimeError(
                    "Outbox publication marker was not updated"
                )

            await uow.commit()

        logger.info(
            "Outbox event published",
            extra={
                "message_id": str(event.message_id),
                "event_type": event.event_type,
                "correlation_id": event.correlation_id,
                "reservation_id": str(event.aggregate_id),
                "result": "PUBLISHED",
                "duration_ms": round(
                    (perf_counter() - started) * 1000,
                    3,
                ),
            },
        )

        return True

    async def run(
        self,
        stop_event: asyncio.Event,
    ) -> None:
        backoff = self._backoff_initial

        while not stop_event.is_set():
            try:
                published = 0

                while (
                    published < self._batch_size
                    and not stop_event.is_set()
                ):
                    if not await self.publish_one():
                        break

                    published += 1

                backoff = self._backoff_initial

                if published < self._batch_size:
                    await wait_or_stop(
                        stop_event,
                        self._poll_interval,
                    )

                else:
                    await asyncio.sleep(0)

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                logger.warning(
                    "Outbox publication cycle failed",
                    extra={
                        "result": "FAILED",
                        "reason": type(exc).__name__,
                    },
                )

                await wait_or_stop(
                    stop_event,
                    backoff,
                )

                backoff = min(
                    backoff * 2,
                    self._backoff_max,
                )
