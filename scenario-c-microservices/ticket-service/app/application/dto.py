# Objetos de transferência de dados dos casos de uso de ingressos.

from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True, slots=True)
class IssueTicketsData:
    reservation_id: UUID
    event_id: UUID
    quantity: int


@dataclass(frozen=True, slots=True)
class CreateTicketData:
    ticket_id: UUID
    reservation_id: UUID
    event_id: UUID
    sequence_number: int
    validation_code: str
