"""Politica de retry e metadados de encaminhamento."""

from shared.messaging.exceptions import PermanentMessageError
from shared.messaging.routing import (
    DOMAIN_EXCHANGE,
    RETURN_EXCHANGE,
    RETRY_DELAYS,
)


ORIGINAL_ROUTE_HEADER = "tcc-original-routing-key"

RETRY_COUNT_HEADER = "tcc-retry-count"

FAILURE_REASON_HEADER = "tcc-failure-reason"


def retry_count(message) -> int:
    value = message.headers.get(
        RETRY_COUNT_HEADER,
        0,
    )

    if type(value) is not int:
        raise PermanentMessageError(
            "Invalid retry count"
        )

    if not 0 <= value <= len(RETRY_DELAYS):
        raise PermanentMessageError(
            "Retry count outside supported range"
        )

    return value


def original_routing_key(
    message,
    *,
    queue_name: str,
) -> str:
    count = retry_count(message)

    if message.exchange == DOMAIN_EXCHANGE:
        if count != 0:
            raise PermanentMessageError(
                "Unexpected retry count on domain exchange"
            )

        if ORIGINAL_ROUTE_HEADER in message.headers:
            raise PermanentMessageError(
                "Unexpected original route on initial message"
            )

        route = message.routing_key

    elif message.exchange == RETURN_EXCHANGE:
        if count == 0:
            raise PermanentMessageError(
                "Missing retry count on returned message"
            )

        if message.routing_key != queue_name:
            raise PermanentMessageError(
                "Incorrect retry destination"
            )

        route = message.headers.get(
            ORIGINAL_ROUTE_HEADER
        )

    else:
        raise PermanentMessageError(
            "Unsupported source exchange"
        )

    if not isinstance(route, str) or not route:
        raise PermanentMessageError(
            "Invalid original routing key"
        )

    return route


def next_retry_delay(count: int) -> int | None:
    if count >= len(RETRY_DELAYS):
        return None

    return RETRY_DELAYS[count]


def forwarding_headers(
    *,
    original_route: str,
    count: int,
    reason: str,
) -> dict:
    return {
        ORIGINAL_ROUTE_HEADER: original_route,
        RETRY_COUNT_HEADER: count,
        FAILURE_REASON_HEADER: reason,
    }
