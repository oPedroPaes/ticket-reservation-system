"""Compatibilidade entre identificadores HTTP e AMQP."""

import logging

from uuid import uuid4

from shared.observability.context import (
    get_request_context,
)


logger = logging.getLogger(__name__)


def resolve_correlation_id() -> str:
    request_id = get_request_context().request_id

    if request_id:
        try:
            compatible = (
                len(request_id.encode("utf-8")) <= 255
                and "\x00" not in request_id
            )

        except UnicodeEncodeError:
            compatible = False

        if compatible:
            return request_id

    correlation_id = str(uuid4())

    logger.info(
        "Alternative AMQP correlation ID generated",
        extra={
            "request_id": request_id,
            "correlation_id": correlation_id,
            "result": "CORRELATION_ID_GENERATED",
            "reason": (
                "REQUEST_ID_INCOMPATIBLE"
                if request_id
                else "REQUEST_ID_MISSING"
            ),
        },
    )

    return correlation_id
