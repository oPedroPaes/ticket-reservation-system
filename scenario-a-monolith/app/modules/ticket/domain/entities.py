# Entidades de domínio relacionadas aos ingressos.

import re
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from app.modules.ticket.domain.enums import TicketStatus
from shared.domain.validators import (
    DomainValidationError,
    validate_quantity,
)


@dataclass(frozen=True, slots=True)
class Ticket:
    id: UUID
    reservation_id: UUID
    event_id: UUID
    sequence_number: int
    validation_code: str
    status: TicketStatus
    created_at: datetime

    def __post_init__(self) -> None:
        validate_quantity(self.sequence_number)

        if not isinstance(self.validation_code, str):
            raise DomainValidationError(
                "Validation code must be a string."
            )

        if re.fullmatch(
            r"[A-Z2-7]{16}",
            self.validation_code,
        ) is None:
            raise DomainValidationError(
                "Invalid ticket validation code."
            )

        if not isinstance(self.status, TicketStatus):
            raise DomainValidationError(
                "Invalid ticket status."
            )