"""Roteamento dos eventos de integração."""

from types import MappingProxyType
from typing import Final

from shared.messaging.envelope import IntegrationEvent


DOMAIN_EXCHANGE: Final = "domain.events"

UNROUTABLE_EXCHANGE: Final = "domain.events.unroutable"

UNROUTABLE_QUEUE: Final = "unroutable.queue"

RETRY_EXCHANGE: Final = "technical.retry"

RETURN_EXCHANGE: Final = "technical.return"

DLQ_EXCHANGE: Final = "technical.dlq"

RETRY_DELAYS: Final = (1, 5, 30)


ROUTING_KEYS = MappingProxyType({
    "ReservationCreated": "reservation.created",
    "PaymentApproved": "payment.approved",
    "PaymentRejected": "payment.rejected",
    "ReservationConfirmed": "reservation.confirmed",
    "ReservationCancelled": "reservation.cancelled",
})


SERVICE_QUEUES = MappingProxyType({
    "reservation-service": "reservation.queue",
    "payment-service": "payment.queue",
    "ticket-service": "ticket.queue",
})


QUEUE_BINDINGS = MappingProxyType({
    "reservation.queue": (
        "payment.approved",
        "payment.rejected",
    ),
    "payment.queue": (
        "reservation.created",
        "reservation.cancelled",
    ),
    "ticket.queue": (
        "reservation.confirmed",
    ),
})


PUBLISHER_ROUTES = MappingProxyType({
    "reservation-service": (
        "reservation.created",
        "reservation.confirmed",
        "reservation.cancelled",
    ),
    "payment-service": (
        "payment.approved",
        "payment.rejected",
    ),
    "ticket-service": (),
})


def routing_key_for(event: IntegrationEvent) -> str:
    return ROUTING_KEYS[event.event_type]


def validate_routing_key(
    event: IntegrationEvent,
    routing_key: str,
) -> None:
    if routing_key_for(event) != routing_key:
        raise ValueError("Event type and routing key mismatch")


def validate_consumer_route(
    queue_name: str,
    routing_key: str,
) -> None:
    if routing_key not in QUEUE_BINDINGS[queue_name]:
        raise ValueError("Event is incompatible with consumer")


def retry_queue_name(
    queue_name: str,
    delay: int,
) -> str:
    if queue_name not in QUEUE_BINDINGS:
        raise ValueError("Unknown consumer queue")

    if delay not in RETRY_DELAYS:
        raise ValueError("Unsupported retry delay")

    return f"{queue_name}.retry.{delay}s"


def dlq_name(queue_name: str) -> str:
    if queue_name not in QUEUE_BINDINGS:
        raise ValueError("Unknown consumer queue")

    return f"{queue_name}.dlq"
