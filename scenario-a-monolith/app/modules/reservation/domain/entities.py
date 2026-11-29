# Entidades de domínio relacionadas às reservas.

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from shared.domain.validators import (
    DomainValidationError,
    validate_event_pricing,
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