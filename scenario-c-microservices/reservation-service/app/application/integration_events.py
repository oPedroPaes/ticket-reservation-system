"""Construcao dos eventos de integracao do Reservation Service."""

from datetime import datetime, timezone
from uuid import uuid4

from app.domain.entities import Reservation

from shared.messaging.contracts import (
    ReservationCreatedPayload,
)

from shared.messaging.envelope import (
    ReservationCreated,
    encode_event,
)


def build_reservation_created(
    reservation: Reservation,
    *,
    occurred_at: datetime,
    correlation_id: str,
) -> ReservationCreated:
    event = ReservationCreated(
        message_id=uuid4(),
        event_type="ReservationCreated",
        schema_version=1,
        occurred_at=occurred_at.astimezone(timezone.utc),
        aggregate_id=reservation.id,
        correlation_id=correlation_id,
        payload=ReservationCreatedPayload(
            reservation_id=reservation.id,
            event_id=reservation.event_id,
            quantity=reservation.quantity,
            total_amount=format(
                reservation.total_amount,
                ".2f",
            ),
            expires_at=reservation.expires_at.astimezone(
                timezone.utc
            ),
        ),
    )

    # Validar a representacao que sera efetivamente publicada
    # antes de persistir o envelope na Outbox.
    encode_event(event)

    return event
