# Definição dos endpoints HTTP relacionados aos ingressos.

from collections.abc import Callable
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends

from app.dependencies import get_uow_factory
from app.infrastructure.database.unit_of_work import UnitOfWork
from app.modules.ticket.application.get_ticket import get_ticket
from app.modules.ticket.application.list_reservation_tickets import (
    list_reservation_tickets,
)
from app.modules.ticket.domain.exceptions import TicketNotFoundError
from shared.api.errors import APIError, ErrorCode
from shared.api.schemas import TicketResponse

router = APIRouter(tags=["Tickets"])

UowFactory = Annotated[
    Callable[[], UnitOfWork],
    Depends(get_uow_factory),
]


@router.get(
    "/tickets/{ticket_id}",
    response_model=TicketResponse,
)
async def get_ticket_endpoint(
    ticket_id: UUID,
    uow_factory: UowFactory,
) -> TicketResponse:
    try:
        ticket = await get_ticket(
            ticket_id,
            uow_factory,
        )

    except TicketNotFoundError as exc:
        raise APIError(ErrorCode.TICKET_NOT_FOUND) from exc

    return TicketResponse.model_validate(ticket)


@router.get(
    "/reservations/{reservation_id}/tickets",
    response_model=list[TicketResponse],
)
async def list_reservation_tickets_endpoint(
    reservation_id: UUID,
    uow_factory: UowFactory,
) -> list[TicketResponse]:
    tickets = await list_reservation_tickets(
        reservation_id,
        uow_factory,
    )

    return [
        TicketResponse.model_validate(ticket)
        for ticket in tickets
    ]