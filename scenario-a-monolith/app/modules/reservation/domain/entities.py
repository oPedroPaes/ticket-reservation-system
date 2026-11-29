# Entidades de domínio relacionadas às reservas.

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from app.modules.reservation.domain.enums import (
    CancelReason,
    ReservationStatus,
)
from shared.domain.validators import (
    DomainValidationError,
    validate_event_pricing,
    validate_price,
    validate_quantity,
)


@dataclass(frozen=True, slots=True)
class Event:
    id: UUID
    name: str
    description: str
    event_date: datetime
    capacity: int
    available_quantity: int
    price: Decimal
    created_at: datetime

    def __post_init__(self) -> None:
        validate_event_pricing(self.capacity, self.price)

        if (
            isinstance(self.available_quantity, bool)
            or not isinstance(self.available_quantity, int)
            or not 0 <= self.available_quantity <= self.capacity
        ):
            raise DomainValidationError(
                "Invalid event availability."
            )


@dataclass(frozen=True, slots=True)
class Reservation:
    id: UUID
    event_id: UUID
    quantity: int
    total_amount: Decimal
    status: ReservationStatus
    cancel_reason: CancelReason | None
    expires_at: datetime
    created_at: datetime

    def __post_init__(self) -> None:
        validate_quantity(self.quantity)
        validate_price(self.total_amount)

        if self.status == ReservationStatus.CANCELLED:
            if self.cancel_reason is None:
                raise DomainValidationError(
                    "Cancelled reservation requires a reason."
                )

        elif self.cancel_reason is not None:
            raise DomainValidationError(
                "Only cancelled reservations may have a reason."
            )

        if self.expires_at <= self.created_at:
            raise DomainValidationError(
                "Invalid reservation expiration."
            )


@dataclass(frozen=True, slots=True)
class IdempotencyRecord:
    key: str
    request_hash: str
    reservation_id: UUID
    created_at: datetime