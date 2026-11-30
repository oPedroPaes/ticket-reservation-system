# Entidades de domínio relacionadas aos pagamentos.

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from app.modules.payment.domain.enums import PaymentStatus
from shared.domain.validators import (
    DomainValidationError,
    validate_price,
)


@dataclass(frozen=True, slots=True)
class Payment:
    id: UUID
    reservation_id: UUID
    amount: Decimal
    status: PaymentStatus
    processed_at: datetime | None

    def __post_init__(self) -> None:
        validate_price(self.amount)

        if not isinstance(self.status, PaymentStatus):
            raise DomainValidationError(
                "Invalid payment status."
            )

        if self.status == PaymentStatus.PENDING:
            if self.processed_at is not None:
                raise DomainValidationError(
                    "Pending payment cannot have a processing date."
                )

        elif self.processed_at is None:
            raise DomainValidationError(
                "Processed payment requires a processing date."
            )