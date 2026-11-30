# Caso de uso para consulta de um ingresso.

from collections.abc import Callable
from uuid import UUID

from app.application.ports.repositories import TicketUnitOfWork
from app.domain.entities import Ticket
from app.domain.exceptions import TicketNotFoundError


async def get_ticket(
    ticket_id: UUID,
    uow_factory: Callable[[], TicketUnitOfWork],
) -> Ticket:
    async with uow_factory() as uow:
        ticket = await uow.tickets.get_by_id(ticket_id)

        if ticket is None:
            raise TicketNotFoundError()

    return ticket