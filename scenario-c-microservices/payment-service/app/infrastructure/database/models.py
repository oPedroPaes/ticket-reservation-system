# Modelos ORM das entidades de pagamentos.

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Integer,
    Numeric,
    String,
    Uuid,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database.base import Base
from shared.domain.validators import MAX_MONETARY_AMOUNT



from sqlalchemy import Text, Index, CheckConstraint, func, text
from sqlalchemy.dialects.postgresql import JSONB


class PaymentModel(Base):
    __tablename__ = "payments"

    __table_args__ = (
        CheckConstraint(
            f"amount >= 0 AND amount <= {MAX_MONETARY_AMOUNT}",
            name="ck_payments_amount",
        ),
        CheckConstraint(
            "status IN ('PENDING', 'APPROVED', 'REJECTED')",
            name="ck_payments_status",
        ),
        CheckConstraint(
            "(status = 'PENDING' AND processed_at IS NULL) "
            "OR "
            "(status IN ('APPROVED', 'REJECTED') "
            "AND processed_at IS NOT NULL)",
            name="ck_payments_processed_at",
        ),
    )

    id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
    )

    reservation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        nullable=False,
        unique=True,
    )

    amount: Mapped[Decimal] = mapped_column(
        Numeric(12, 2),
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )

    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )


class PaymentFaultModel(Base):
    __tablename__ = "test_payment_fault"

    __table_args__ = (
        CheckConstraint(
            "id = 1",
            name="ck_test_payment_fault_singleton",
        ),
        CheckConstraint(
            "mode IN ('normal', 'slow', 'unavailable')",
            name="ck_test_payment_fault_mode",
        ),
    )

    id: Mapped[int] = mapped_column(
        Integer,
        primary_key=True,
        autoincrement=False,
    )

    mode: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )


class OutboxEventModel(Base):
    __tablename__ = "outbox_events"

    __table_args__ = (
        Index(
            "ix_outbox_events_pending",
            "created_at",
            "message_id",
            postgresql_where=text("published_at IS NULL"),
        ),
    )

    message_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
    )

    routing_key: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    aggregate_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        nullable=False,
    )

    payload: Mapped[dict] = mapped_column(
        JSONB,
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )

    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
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


class CancelledReservationModel(Base):
    __tablename__ = "cancelled_reservations"

    __table_args__ = (
        CheckConstraint(
            "cancel_reason IN ('EXPIRED', 'USER_REQUEST')",
            name="ck_cancelled_reservations_reason",
        ),
    )

    reservation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
    )

    cancel_reason: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    cancelled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
