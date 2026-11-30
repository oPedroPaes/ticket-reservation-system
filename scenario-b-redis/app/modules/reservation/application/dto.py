# Objetos de transferência de dados dos casos de uso de reservas.

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from app.modules.reservation.domain.entities import Reservation


@dataclass(frozen=True, slots=True)
class CreateEventData:
    name: str
    description: str
    event_date: datetime
    capacity: int
    price: Decimal


@dataclass(frozen=True, slots=True)
class CreateReservationData:
    event_id: UUID
    quantity: int
    idempotency_key: str


@dataclass(frozen=True, slots=True)
class CreateReservationResult:
    reservation: Reservation
    replayed: bool