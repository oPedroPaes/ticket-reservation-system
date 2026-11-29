# Caso de uso para emissão dos ingressos após a confirmação da reserva.

from uuid import uuid4

from app.modules.ticket.application.dto import (
    CreateTicketData,
    IssueTicketsData,
)
from app.modules.ticket.application.ports import TicketRepository
from app.modules.ticket.domain.entities import Ticket
from shared.domain.validators import validate_quantity
from shared.ticket.validation_code import generate_validation_code


async def issue_tickets(
    data: IssueTicketsData,
    repository: TicketRepository,
) -> list[Ticket]:
    validate_quantity(data.quantity)

    tickets = [
        CreateTicketData(
            ticket_id=uuid4(),
            reservation_id=data.reservation_id,
            event_id=data.event_id,
            sequence_number=sequence_number,
            validation_code=generate_validation_code(),
        )
        for sequence_number in range(1, data.quantity + 1)
    ]

    return await repository.create_many(tickets)