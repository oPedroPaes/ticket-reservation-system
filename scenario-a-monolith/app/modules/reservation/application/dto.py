# Objetos de transferência de dados dos casos de uso de reservas.

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal


@dataclass(frozen=True, slots=True)
class CreateEventData:
    name: str
    description: str
    event_date: datetime
    capacity: int
    price: Decimal