"""Processamento dos eventos comerciais do Ticket Service."""

import logging

from app.application.dto import IssueTicketsData
from app.application.issue_tickets import issue_tickets

from app.application.ports.repositories import (
    TicketUnitOfWork,
)

from shared.messaging.envelope import (
    IntegrationEvent,
    ReservationConfirmed,
)

from shared.messaging.exceptions import (
    PermanentMessageError,
)


logger = logging.getLogger(__name__)


async def handle_reservation_confirmed(
    event: IntegrationEvent,
    uow: TicketUnitOfWork,
) -> None:
    if not isinstance(event, ReservationConfirmed):
        raise PermanentMessageError(
            "Ticket issuance requires ReservationConfirmed"
        )

    payload = event.payload

    context = {
        "message_id": str(event.message_id),
        "correlation_id": event.correlation_id,
        "reservation_id": str(payload.reservation_id),
        "event_id": str(payload.event_id),
        "event_type": event.event_type,
    }

    data = IssueTicketsData(
        reservation_id=payload.reservation_id,
        event_id=payload.event_id,
        quantity=payload.quantity,
    )

    try:
        tickets = await issue_tickets(
            data,
            uow,
        )

    except PermanentMessageError:
        logger.error(
            "Ticket issuance integrity conflict",
            extra={
                **context,
                "result": "INTEGRITY_CONFLICT",
            },
        )

        raise

    logger.info(
        "Ticket set prepared for commit",
        extra={
            **context,
            "result": "TICKET_SET_READY",
            "quantity": len(tickets),
        },
    )
