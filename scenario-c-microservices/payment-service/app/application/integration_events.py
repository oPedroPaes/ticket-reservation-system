"""Eventos de integracao produzidos pelo Payment Service."""

from datetime import datetime, timezone
from uuid import UUID, uuid4

from shared.messaging.contracts import (
    PaymentApprovedPayload,
    PaymentRejectedPayload,
)

from shared.messaging.envelope import (
    PaymentApproved,
    PaymentRejected,
    encode_event,
)


def build_payment_result(
    *,
    reservation_id: UUID,
    payment_id: UUID,
    occurred_at: datetime,
    correlation_id: str,
    rejection_reason: str | None,
) -> PaymentApproved | PaymentRejected:
    common = {
        "message_id": uuid4(),
        "schema_version": 1,
        "occurred_at": occurred_at.astimezone(timezone.utc),
        "aggregate_id": reservation_id,
        "correlation_id": correlation_id,
    }

    if rejection_reason is None:
        event = PaymentApproved(
            **common,
            event_type="PaymentApproved",
            payload=PaymentApprovedPayload(
                reservation_id=reservation_id,
                payment_id=payment_id,
            ),
        )

    else:
        event = PaymentRejected(
            **common,
            event_type="PaymentRejected",
            payload=PaymentRejectedPayload(
                reservation_id=reservation_id,
                reason=rejection_reason,
            ),
        )

    encode_event(event)

    return event
