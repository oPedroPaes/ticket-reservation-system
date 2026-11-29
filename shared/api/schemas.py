# Esquemas e contratos de dados da API.

import re
from datetime import datetime, timezone
from decimal import Decimal
from enum import StrEnum
from typing import Annotated
from uuid import UUID
from typing import Self

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PlainSerializer,
    StringConstraints,
    model_validator,
)

from shared.domain.validators import (
    MAX_CAPACITY,
    MAX_INTEGER,
    MAX_PURCHASE_QUANTITY,
    validate_event_pricing,
)

# Funções auxiliares

def validate_decimal_string(value: object) -> Decimal:
    if not isinstance(value, str):
        raise ValueError("Monetary values must be decimal strings")

    if re.fullmatch(r"[0-9]+(?:\.[0-9]{1,2})?", value) is None:
        raise ValueError("Invalid monetary format")

    return Decimal(value)

def normalize_utc(value: datetime) -> datetime:
    try:
        return value.astimezone(timezone.utc)
    except OverflowError as exc:
        raise ValueError(
            "Datetime is outside the supported UTC range"
        ) from exc

def validate_datetime_string(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("Dates must be ISO 8601 strings")

    if re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
        r"T[0-9]{2}:[0-9]{2}:[0-9]{2}"
        r"(?:\.[0-9]{1,6})?"
        r"(?:Z|[+-][0-9]{2}:[0-9]{2})",
        value,
    ) is None:
        raise ValueError("Invalid ISO 8601 datetime format")

    return value

# Tipos reutilizáveis

type PositiveInteger = Annotated[
    int,
    Field(strict=True, gt=0, le=MAX_INTEGER),
]

type NonNegativeInteger = Annotated[
    int,
    Field(strict=True, ge=0, le=MAX_INTEGER),
]

type MonetaryAmount = Annotated[
    Decimal,
    Field(
        ge=0,
        max_digits=12,
        decimal_places=2,
        allow_inf_nan=False,
    ),
    PlainSerializer(
        lambda value: format(value, ".2f"),
        return_type=str,
        when_used="json",
    ),
]

type MonetaryInput = Annotated[
    MonetaryAmount,
    BeforeValidator(
        validate_decimal_string,
        json_schema_input_type=str,
    ),
]

type UTCDateTime = Annotated[
    AwareDatetime,
    AfterValidator(normalize_utc),
]

type UTCDateTimeInput = Annotated[
    UTCDateTime,
    BeforeValidator(
        validate_datetime_string,
        json_schema_input_type=str,
    ),
]

type EventName = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=255,
    ),
]


type EventDescription = Annotated[
    str,
    StringConstraints(
        strict=True,
        strip_whitespace=True,
        min_length=1,
        max_length=2000,
    ),
]

type ValidationCode = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=16,
        max_length=16,
        pattern=r"^[A-Z2-7]{16}$",
    ),
]

type EventCapacity = Annotated[
    int,
    Field(strict=True, gt=0, le=MAX_CAPACITY),
]

type PurchaseQuantity = Annotated[
    int,
    Field(strict=True, gt=0, le=MAX_PURCHASE_QUANTITY),
]

# Enums

class ReservationStatus(StrEnum):
    PENDING_PAYMENT = "PENDING_PAYMENT"
    CONFIRMED = "CONFIRMED"
    CANCELLED = "CANCELLED"


class CancelReason(StrEnum):
    PAYMENT_REJECTED = "PAYMENT_REJECTED"
    PAYMENT_ERROR = "PAYMENT_ERROR"
    EXPIRED = "EXPIRED"
    USER_REQUEST = "USER_REQUEST"


class PaymentStatus(StrEnum):
    PENDING = "PENDING"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"


class TicketStatus(StrEnum):
    ISSUED = "ISSUED"


class PaymentFaultMode(StrEnum):
    NORMAL = "normal"
    SLOW = "slow"
    UNAVAILABLE = "unavailable"

class HealthStatus(StrEnum):
    HEALTHY = "healthy"

# Schemas

class PaginationParams(BaseModel):
    model_config = ConfigDict(extra="forbid")

    limit: int = Field(default=20, ge=1, le=100)
    offset: int = Field(default=0, ge=0, le=MAX_INTEGER)

class EventCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: EventName
    description: EventDescription
    event_date: UTCDateTimeInput
    capacity: EventCapacity
    price: MonetaryInput

    @model_validator(mode="after")
    def validate_pricing(self) -> Self:
        validate_event_pricing(
            self.capacity,
            self.price,
        )

        return self

class ReservationCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    quantity: PurchaseQuantity

class PurchaseCreate(ReservationCreate):
    pass

class PaymentCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reservation_id: UUID

class EventResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: EventName
    description: EventDescription
    event_date: UTCDateTime
    capacity: EventCapacity
    available_quantity: NonNegativeInteger
    price: MonetaryAmount
    created_at: UTCDateTime

class EventListResponse(BaseModel):
    items: list[EventResponse]
    limit: PositiveInteger
    offset: NonNegativeInteger

class ReservationResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    reservation_id: UUID
    event_id: UUID
    quantity: PurchaseQuantity
    total_amount: MonetaryAmount
    status: ReservationStatus
    cancel_reason: CancelReason | None
    expires_at: UTCDateTime
    created_at: UTCDateTime

    @model_validator(mode="after")
    def validate_cancel_reason(self) -> Self:
        if self.status == ReservationStatus.CANCELLED:
            if self.cancel_reason is None:
                raise ValueError(
                    "Cancelled reservations require a cancel reason."
                )

        elif self.cancel_reason is not None:
            raise ValueError(
                "Only cancelled reservations may have a cancel reason."
            )

        return self

class PaymentResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    reservation_id: UUID
    amount: MonetaryAmount
    status: PaymentStatus
    processed_at: UTCDateTime | None

class TicketResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    reservation_id: UUID
    event_id: UUID
    sequence_number: PurchaseQuantity
    validation_code: ValidationCode
    status: TicketStatus
    created_at: UTCDateTime

class PaymentFaultRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: PaymentFaultMode

class PaymentFaultResponse(BaseModel):
    mode: PaymentFaultMode

class HealthResponse(BaseModel):
    status: HealthStatus

