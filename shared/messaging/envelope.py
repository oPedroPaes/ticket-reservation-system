"""Envelope v1 e serialização dos eventos de integração."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    TypeAdapter,
    UUID4,
    field_validator,
    model_validator,
)
from typing import Self

from shared.messaging.contracts import (
    PaymentApprovedPayload,
    PaymentRejectedPayload,
    ReservationCancelledPayload,
    ReservationConfirmedPayload,
    ReservationCreatedPayload,
    UTCDateTime,
)


MAX_MESSAGE_BYTES = 65_536


class EventEnvelope(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        frozen=True,
    )

    message_id: UUID4
    schema_version: Literal[1]
    occurred_at: UTCDateTime
    aggregate_id: UUID

    correlation_id: Annotated[
        str,
        Field(min_length=1, max_length=255),
    ]

    @field_validator("schema_version", mode="before")
    @classmethod
    def validate_version(cls, value):
        if type(value) is not int or value != 1:
            raise ValueError("Unsupported schema version")

        return value

    @model_validator(mode="after")
    def validate_aggregate(self) -> Self:
        if self.aggregate_id != self.payload.reservation_id:
            raise ValueError(
                "Aggregate ID must match reservation ID"
            )

        if len(self.correlation_id.encode("utf-8")) > 255:
            raise ValueError(
                "Correlation ID exceeds AMQP short string limit"
            )

        return self


class ReservationCreated(EventEnvelope):
    event_type: Literal["ReservationCreated"]
    payload: ReservationCreatedPayload


class PaymentApproved(EventEnvelope):
    event_type: Literal["PaymentApproved"]
    payload: PaymentApprovedPayload


class PaymentRejected(EventEnvelope):
    event_type: Literal["PaymentRejected"]
    payload: PaymentRejectedPayload


class ReservationConfirmed(EventEnvelope):
    event_type: Literal["ReservationConfirmed"]
    payload: ReservationConfirmedPayload


class ReservationCancelled(EventEnvelope):
    event_type: Literal["ReservationCancelled"]
    payload: ReservationCancelledPayload


IntegrationEvent = Annotated[
    ReservationCreated
    | PaymentApproved
    | PaymentRejected
    | ReservationConfirmed
    | ReservationCancelled,
    Field(discriminator="event_type"),
]


EVENT_ADAPTER = TypeAdapter(IntegrationEvent)


def decode_event(body: bytes) -> IntegrationEvent:
    if len(body) > MAX_MESSAGE_BYTES:
        raise ValueError("Message exceeds maximum size")

    return EVENT_ADAPTER.validate_json(
        body,
        strict=True,
    )


def encode_event(event: IntegrationEvent) -> bytes:
    body = event.model_dump_json().encode("utf-8")

    # Revalidar a representação efetivamente transmitida.
    decode_event(body)

    return body
