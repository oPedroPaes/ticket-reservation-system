"""Observabilidade estruturada do Cenario C."""

import json
import logging

from app.config import Settings

from shared.observability.logging import (
    JSONFormatter,
    configure_logging,
)


class ScenarioCFormatter(JSONFormatter):
    def __init__(
        self,
        *,
        service: str,
        process_role: str,
    ) -> None:
        super().__init__()

        self._service = service
        self._process_role = process_role

    def format(self, record: logging.LogRecord) -> str:
        payload = json.loads(
            super().format(record)
        )

        payload["service"] = self._service
        payload["process_role"] = self._process_role

        for name in (
            "correlation_id",
            "message_id",
            "event_type",
            "result",
            "reason",
        ):
            value = getattr(record, name, None)

            payload[name] = (
                str(value)
                if value is not None
                else None
            )

        payload["attempt"] = getattr(
            record,
            "attempt",
            None,
        )

        payload["duration_ms"] = getattr(
            record,
            "duration_ms",
            None,
        )

        return json.dumps(
            payload,
            ensure_ascii=True,
            separators=(",", ":"),
        )


def configure_scenario_logging(
    settings: Settings,
) -> None:
    configure_logging(settings.log_level)

    formatter = ScenarioCFormatter(
        service=settings.service_name,
        process_role=settings.process_role,
    )

    for handler in logging.getLogger().handlers:
        handler.setFormatter(formatter)
