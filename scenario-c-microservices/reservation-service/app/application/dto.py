"""DTOs da camada de aplicacao."""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID


@dataclass(frozen=True, slots=True)
class CreateEventData:
    name: str
    description: str
    event_date: datetime
    capacity: int
    price: Decimal
