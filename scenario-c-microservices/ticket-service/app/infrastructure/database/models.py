# Modelos ORM das entidades de ingressos.

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Integer,
    String,
    UniqueConstraint,
    Uuid,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database.base import Base
from shared.domain.validators import MAX_PURCHASE_QUANTITY



from sqlalchemy import Text, Index, CheckConstraint, func, text
from sqlalchemy.dialects.postgresql import JSONB


class TicketModel(Base):
    __tablename__ = "tickets"

    __table_args__ = (
        CheckConstraint(
            "sequence_number >= 1 "
            f"AND sequence_number <= {MAX_PURCHASE_QUANTITY}",
            name="ck_tickets_sequence_number",
        ),
        CheckConstraint(
            "validation_code ~ '^[A-Z2-7]{16}$'",
            name="ck_tickets_validation_code",
        ),
        CheckConstraint(
            "status = 'ISSUED'",
            name="ck_tickets_status",
        ),
        UniqueConstraint(
            "reservation_id",
            "sequence_number",
            name="uq_tickets_reservation_sequence",
        ),
        UniqueConstraint(
            "validation_code",
            name="uq_tickets_validation_code",
        ),
    )

    id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
    )

    reservation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        nullable=False,
    )

    event_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        nullable=False,
    )

    sequence_number: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
    )

    validation_code: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class ProcessedEventModel(Base):
    __tablename__ = "processed_events"

    message_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
    )

    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
