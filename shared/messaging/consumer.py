"""Consumo AMQP com validacao, retry e ACK manual."""

import asyncio
import logging
from collections.abc import Awaitable, Callable

from shared.messaging.envelope import (
    IntegrationEvent,
    decode_event,
)
from shared.messaging.exceptions import (
    PermanentMessageError,
    TransientMessageError,
)
from shared.messaging.publisher import ConfirmedPublisher
from shared.messaging.retry import (
    forwarding_headers,
    next_retry_delay,
    original_routing_key,
    retry_count,
)
from shared.messaging.routing import (
    SERVICE_QUEUES,
    validate_consumer_route,
    validate_routing_key,
)


logger = logging.getLogger(__name__)

EventHandler = Callable[
    [IntegrationEvent],
    Awaitable[None],
]


class EventConsumer:
    def __init__(
        self,
        channel,
        publisher: ConfirmedPublisher,
        *,
        service_name: str,
        handler: EventHandler,
        concurrency: int = 1,
    ) -> None:
        self._channel = channel
        self._publisher = publisher
        self._queue_name = SERVICE_QUEUES[service_name]
        self._handler = handler

        if type(concurrency) is not int or concurrency < 1:
            raise ValueError("Concurrency must be a positive integer")

        self._concurrency = concurrency

    def _validate(self, message) -> IntegrationEvent:
        try:
            route = original_routing_key(
                message,
                queue_name=self._queue_name,
            )

            event = decode_event(message.body)

            validate_routing_key(event, route)

            validate_consumer_route(
                self._queue_name,
                route,
            )

            if message.content_type != "application/json":
                raise ValueError("Invalid content type")

            if message.delivery_mode != 2:
                raise ValueError("Message must be persistent")

            if message.message_id != str(event.message_id):
                raise ValueError("Message ID mismatch")

            if message.correlation_id != event.correlation_id:
                raise ValueError("Correlation ID mismatch")

            if message.type != event.event_type:
                raise ValueError("Event type mismatch")

            return event

        except PermanentMessageError:
            raise

        except ValueError as exc:
            raise PermanentMessageError(
                "Invalid integration message"
            ) from exc

    async def _forward_failure(
        self,
        message,
        *,
        permanent: bool,
        reason: str,
    ) -> None:
        try:
            route = original_routing_key(
                message,
                queue_name=self._queue_name,
            )

            count = retry_count(message)

        except PermanentMessageError:
            permanent = True
            route = message.routing_key or "unknown"
            count = 0

        delay = (
            None
            if permanent
            else next_retry_delay(count)
        )

        try:
            if delay is None:
                await self._publisher.publish_dlq(
                    message=message,
                    headers=forwarding_headers(
                        original_route=route,
                        count=count,
                        reason=reason,
                    ),
                )

            else:
                await self._publisher.publish_retry(
                    message=message,
                    delay=delay,
                    headers=forwarding_headers(
                        original_route=route,
                        count=count + 1,
                        reason=reason,
                    ),
                )

        except Exception:
            logger.warning(
                "Message forwarding failed; requeueing original"
            )

            # Evitar loop imediato durante indisponibilidade.
            await asyncio.sleep(1)

            await message.nack(requeue=True)

            return

        logger.warning(
            "Message forwarded",
            extra={
                "message_id": message.message_id,
                "correlation_id": message.correlation_id,
                "event_type": message.type,
                "attempt": count + 1,
                "result": (
                    "DLQ" if delay is None else "RETRY"
                ),
                "reason": reason,
            },
        )

        # A mensagem original somente e confirmada
        # apos confirmacao positiva do encaminhamento.
        await message.ack()

    async def process(self, message) -> None:
        try:
            event = self._validate(message)

            # O handler retorna somente apos commit conhecido
            # ou deduplicacao confirmada.
            await self._handler(event)

        except PermanentMessageError:
            await self._forward_failure(
                message,
                permanent=True,
                reason="PERMANENT_MESSAGE_ERROR",
            )

        except TransientMessageError:
            await self._forward_failure(
                message,
                permanent=False,
                reason="TRANSIENT_MESSAGE_ERROR",
            )

        except asyncio.CancelledError:
            # A mensagem permanece sem ACK. O encerramento
            # do canal permite sua reentrega pelo broker.
            raise

        except Exception:
            logger.exception(
                "Unexpected message processing failure"
            )

            await self._forward_failure(
                message,
                permanent=False,
                reason="UNEXPECTED_PROCESSING_ERROR",
            )

        else:
            await message.ack()

    async def run(self, stop_event: asyncio.Event) -> None:
        queue = await self._channel.declare_queue(
            self._queue_name,
            passive=True,
            robust=True,
        )

        stopping = asyncio.create_task(stop_event.wait())

        receive = None

        active: set[asyncio.Task] = set()

        try:
            async with queue.iterator(no_ack=False) as iterator:
                try:
                    while not stop_event.is_set():
                        if (
                            receive is None
                            and len(active) < self._concurrency
                        ):
                            receive = asyncio.create_task(
                                anext(iterator)
                            )

                        waiting = active | {stopping}

                        if receive is not None:
                            waiting.add(receive)

                        done, _ = await asyncio.wait(
                            waiting,
                            return_when=asyncio.FIRST_COMPLETED,
                        )

                        completed = done & active

                        for task in completed:
                            active.remove(task)
                            task.result()

                        if receive is not None and receive in done:
                            message = receive.result()
                            receive = None

                            if stop_event.is_set():
                                await message.nack(requeue=True)

                            else:
                                active.add(
                                    asyncio.create_task(
                                        self.process(message)
                                    )
                                )

                        if stopping in done:
                            break

                finally:
                    if receive is not None:
                        if not receive.done():
                            receive.cancel()

                        result = await asyncio.gather(
                            receive,
                            return_exceptions=True,
                        )

                        if not isinstance(result[0], BaseException):
                            message = result[0]

                            if not message.processed:
                                await message.nack(requeue=True)

            # Encerrar intake e aguardar as entregas
            # admitidas. O supervisor define o prazo.
            if active:
                await asyncio.gather(*active)

        finally:
            stopping.cancel()

            for task in active:
                if not task.done():
                    task.cancel()

            await asyncio.gather(
                stopping,
                *active,
                return_exceptions=True,
            )
