"""Publicacao AMQP com confirmacao explicita."""

import asyncio
from typing import Any

import aio_pika
from pamqp.commands import Basic

from shared.messaging.envelope import (
    IntegrationEvent,
    encode_event,
)
from shared.messaging.exceptions import PublicationError
from shared.messaging.routing import (
    DOMAIN_EXCHANGE,
    DLQ_EXCHANGE,
    RETRY_EXCHANGE,
    PUBLISHER_ROUTES,
    SERVICE_QUEUES,
    dlq_name,
    retry_queue_name,
    routing_key_for,
)


class ConfirmedPublisher:
    def __init__(
        self,
        channel,
        *,
        service_name: str,
        timeout: float = 2,
    ) -> None:
        self._channel = channel
        self._service_name = service_name
        self._timeout = timeout
        self._queue_name = SERVICE_QUEUES[service_name]

    async def _publish(
        self,
        *,
        exchange_name: str,
        routing_key: str,
        body: bytes,
        message_id: str | None,
        correlation_id: str | None,
        event_type: str | None,
        headers: dict[str, Any] | None = None,
    ) -> None:
        message = aio_pika.Message(
            body=body,
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=message_id,
            correlation_id=correlation_id,
            type=event_type,
            headers=headers or {},
        )

        try:
            async with asyncio.timeout(self._timeout):
                exchange = await self._channel.get_exchange(
                    exchange_name,
                    ensure=False,
                )

                result = await exchange.publish(
                    message,
                    routing_key=routing_key,
                    mandatory=True,
                    timeout=self._timeout,
                )

            if not isinstance(result, Basic.Ack):
                raise PublicationError(
                    "Broker did not positively confirm publication"
                )

        except PublicationError:
            raise

        except Exception as exc:
            raise PublicationError(
                "Publication could not be confirmed"
            ) from exc

    async def publish_event(
        self,
        event: IntegrationEvent,
    ) -> None:
        route = routing_key_for(event)

        if route not in PUBLISHER_ROUTES[self._service_name]:
            raise ValueError(
                "Service cannot publish this event type"
            )

        await self._publish(
            exchange_name=DOMAIN_EXCHANGE,
            routing_key=route,
            body=encode_event(event),
            message_id=str(event.message_id),
            correlation_id=event.correlation_id,
            event_type=event.event_type,
        )

    async def publish_retry(
        self,
        *,
        message,
        delay: int,
        headers: dict[str, Any],
    ) -> None:
        await self._publish(
            exchange_name=RETRY_EXCHANGE,
            routing_key=retry_queue_name(
                self._queue_name,
                delay,
            ),
            body=message.body,
            message_id=message.message_id,
            correlation_id=message.correlation_id,
            event_type=message.type,
            headers=headers,
        )

    async def publish_dlq(
        self,
        *,
        message,
        headers: dict[str, Any],
    ) -> None:
        await self._publish(
            exchange_name=DLQ_EXCHANGE,
            routing_key=dlq_name(self._queue_name),
            body=message.body,
            message_id=message.message_id,
            correlation_id=message.correlation_id,
            event_type=message.type,
            headers=headers,
        )
