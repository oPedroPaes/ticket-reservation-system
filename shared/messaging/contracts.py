"""Contratos versionados dos eventos de integração."""

import re
from datetime import datetime, timezone
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
)


def require_utc(value: datetime) -> datetime:
    if value.utcoffset() != timezone.utc.utcoffset(value):
        raise ValueError("Timestamp must use UTC")

    return value.astimezone(timezone.utc)


def validate_money(value: str) -> str:
    if re.fullmatch(r"[0-9]{1,10}\.[0-9]{2}", value) is None:
        raise ValueError(
            "Money must be a decimal string with two decimal places"
        )

    amount = Decimal(value)

    if not Decimal("0") <= amount <= Decimal("9999999999.99"):
        raise ValueError("Invalid monetary amount")

    return value


UTCDateTime = Annotated[
    AwareDatetime,
    AfterValidator(require_utc),
]

MoneyString = Annotated[
    str,
    StringConstraints(min_length=4, max_length=13),
    AfterValidator(validate_money),
]

Quantity = Annotated[
    int,
    Field(strict=True, ge=1, le=100),
]

PaymentRejectionReason = Literal[
    "PAYMENT_REJECTED",
    "PAYMENT_ERROR",
    "EXPIRED",
]

ReservationCancellationReason = Literal[
    "EXPIRED",
    "USER_REQUEST",
]


class EventPayload(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        frozen=True,
    )

    reservation_id: UUID


class ReservationCreatedPayload(EventPayload):
    event_id: UUID
    quantity: Quantity
    total_amount: MoneyString
    expires_at: UTCDateTime


class PaymentApprovedPayload(EventPayload):
    payment_id: UUID


class PaymentRejectedPayload(EventPayload):
    reason: PaymentRejectionReason


class ReservationConfirmedPayload(EventPayload):
    event_id: UUID
    quantity: Quantity


class ReservationCancelledPayload(EventPayload):
    cancel_reason: ReservationCancellationReason
    cancelled_at: UTCDateTime
