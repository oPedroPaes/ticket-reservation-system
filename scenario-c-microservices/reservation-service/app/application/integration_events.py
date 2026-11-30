"""Construcao dos eventos de integracao do Reservation Service."""

from datetime import datetime, timezone
from uuid import uuid4

from app.domain.entities import Reservation

from app.domain.enums import CancelReason, ReservationStatus

from app.application.ports.unit_of_work import ReservationUnitOfWork

from shared.messaging.routing import routing_key_for

from shared.messaging.contracts import (
    ReservationCreatedPayload,
    ReservationConfirmedPayload,
    ReservationCancelledPayload,
)

from shared.messaging.envelope import (
    ReservationCreated,
    ReservationConfirmed,
    ReservationCancelled,
    IntegrationEvent,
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


def build_reservation_confirmed(
    reservation: Reservation,
    *,
    occurred_at: datetime,
    correlation_id: str,
) -> ReservationConfirmed:
    if reservation.status != ReservationStatus.CONFIRMED:
        raise ValueError(
            "ReservationConfirmed requires a confirmed reservation"
        )

    event = ReservationConfirmed(
        message_id=uuid4(),
        event_type="ReservationConfirmed",
        schema_version=1,
        occurred_at=occurred_at.astimezone(timezone.utc),
        aggregate_id=reservation.id,
        correlation_id=correlation_id,
        payload=ReservationConfirmedPayload(
            reservation_id=reservation.id,
            event_id=reservation.event_id,
            quantity=reservation.quantity,
        ),
    )

    encode_event(event)

    return event


def build_reservation_cancelled(
    reservation: Reservation,
    *,
    occurred_at: datetime,
    correlation_id: str,
) -> ReservationCancelled:
    if reservation.status != ReservationStatus.CANCELLED:
        raise ValueError(
            "ReservationCancelled requires a cancelled reservation"
        )

    if reservation.cancel_reason not in (
        CancelReason.USER_REQUEST,
        CancelReason.EXPIRED,
    ):
        raise ValueError(
            "Cancellation reason does not authorize a cancellation event"
        )

    timestamp = occurred_at.astimezone(timezone.utc)

    event = ReservationCancelled(
        message_id=uuid4(),
        event_type="ReservationCancelled",
        schema_version=1,
        occurred_at=timestamp,
        aggregate_id=reservation.id,
        correlation_id=correlation_id,
        payload=ReservationCancelledPayload(
            reservation_id=reservation.id,
            cancel_reason=reservation.cancel_reason.value,
            cancelled_at=timestamp,
        ),
    )

    encode_event(event)

    return event


async def persist_integration_event(
    event: IntegrationEvent,
    uow: ReservationUnitOfWork,
) -> None:
    await uow.outbox.add(
        message_id=event.message_id,
        routing_key=routing_key_for(event),
        aggregate_id=event.aggregate_id,
        payload=event.model_dump(mode="json"),
    )
