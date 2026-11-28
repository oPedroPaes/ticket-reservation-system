# Configuração de logs e instrumentação.

import json
import logging
import sys

from datetime import datetime, timezone

from shared.observability.context import (
    get_request_context,
)

def _serialize_identifier(value: object) -> str | None:
    return str(value) if value is not None else None

class JSONFormatter(logging.Formatter):
    """Format application log records as structured JSON."""

    def format(self, record: logging.LogRecord) -> str:
        context = get_request_context()

        timestamp = datetime.fromtimestamp(
            record.created,
            tz=timezone.utc,
        )

        payload = {
            "timestamp": timestamp.isoformat(
                timespec="milliseconds"
            ).replace("+00:00", "Z"),

            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),

            "request_id": _serialize_identifier(
                getattr(
                    record,
                    "request_id",
                    context.request_id,
                )
            ),

            "reservation_id": _serialize_identifier(
                getattr(
                    record,
                    "reservation_id",
                    context.reservation_id,
                )
            ),

            "event_id": _serialize_identifier(
                getattr(
                    record,
                    "event_id",
                    context.event_id,
                )
            ),
        }

        exception_type = getattr(
            record,
            "exception_type",
            None,
        )

        if exception_type is not None:
            payload["exception_type"] = exception_type

        return json.dumps(
            payload,
            ensure_ascii=True,
            separators=(",", ":"),
        )


def configure_logging(
    level: int | str = logging.INFO,
) -> None:
    """Configure structured logging for the current process."""

    handler = logging.StreamHandler(sys.stdout)

    handler.setFormatter(
        JSONFormatter()
    )

    logging.basicConfig(
        level=level,
        handlers=[handler],
        force=True,
    )