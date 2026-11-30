"""Emissao atomica e idempotente de ingressos."""

import logging

from uuid import uuid4

from app.application.dto import (
    CreateTicketData,
    IssueTicketsData,
)

from app.application.ports.repositories import (
    TicketUnitOfWork,
)

from app.domain.entities import Ticket
from app.domain.enums import TicketStatus

from app.domain.exceptions import (
    ValidationCodeCollisionError,
)

from shared.domain.validators import (
    DomainValidationError,
    validate_quantity,
)

from shared.messaging.exceptions import (
    PermanentMessageError,
    TransientMessageError,
)

from shared.ticket.validation_code import (
    generate_validation_code,
)


logger = logging.getLogger(__name__)

MAX_ISSUANCE_ATTEMPTS = 3


def validate_existing_tickets(
    data: IssueTicketsData,
    tickets: list[Ticket],
) -> None:
    expected_sequences = list(
        range(1, data.quantity + 1)
    )

    actual_sequences = [
        ticket.sequence_number
        for ticket in tickets
    ]

    consistent = (
        len(tickets) == data.quantity
        and actual_sequences == expected_sequences
        and all(
            ticket.reservation_id == data.reservation_id
            and ticket.event_id == data.event_id
            and ticket.status == TicketStatus.ISSUED
            for ticket in tickets
        )
        and len({
            ticket.validation_code
            for ticket in tickets
        }) == data.quantity
    )

    if not consistent:
        raise PermanentMessageError(
            "Existing ticket set conflicts with confirmed reservation"
        )


async def issue_tickets(
    data: IssueTicketsData,
    uow: TicketUnitOfWork,
) -> list[Ticket]:
    validate_quantity(data.quantity)

    await uow.lock_reservation(
        data.reservation_id
    )

    try:
        existing = await uow.tickets.list_by_reservation_id(
            data.reservation_id
        )

    except (DomainValidationError, ValueError) as exc:
        raise PermanentMessageError(
            "Invalid existing ticket data"
        ) from exc

    if existing:
        validate_existing_tickets(
            data,
            existing,
        )

        return existing

    for attempt in range(
        1,
        MAX_ISSUANCE_ATTEMPTS + 1,
    ):
        tickets = [
            CreateTicketData(
                ticket_id=uuid4(),
                reservation_id=data.reservation_id,
                event_id=data.event_id,
                sequence_number=sequence_number,
                validation_code=generate_validation_code(),
            )
            for sequence_number in range(
                1,
                data.quantity + 1,
            )
        ]

        try:
            created = await uow.tickets.create_many(
                tickets
            )

        except ValidationCodeCollisionError as exc:
            logger.warning(
                "Ticket validation code collision",
                extra={
                    "reservation_id": str(data.reservation_id),
                    "event_id": str(data.event_id),
                    "attempt": attempt,
                    "result": "CODE_COLLISION",
                },
            )

            if attempt == MAX_ISSUANCE_ATTEMPTS:
                raise TransientMessageError(
                    "Ticket code generation attempts exhausted"
                ) from exc

        else:
            return created

    raise RuntimeError(
        "Unreachable ticket issuance state"
    )
