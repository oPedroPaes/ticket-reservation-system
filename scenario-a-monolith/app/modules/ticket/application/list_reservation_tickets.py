# Caso de uso para listar os ingressos associados a uma reserva.

from collections.abc import Callable
from uuid import UUID

from app.modules.ticket.application.ports import TicketUnitOfWork
from app.modules.ticket.domain.entities import Ticket


async def list_reservation_tickets(
    reservation_id: UUID,
    uow_factory: Callable[[], TicketUnitOfWork],
) -> list[Ticket]:
    async with uow_factory() as uow:
        return await uow.tickets.list_by_reservation_id(
            reservation_id,
        )