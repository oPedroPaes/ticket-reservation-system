# Modelos ORM das entidades de pagamentos.

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    Numeric,
    String,
    Uuid,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database.base import Base
from shared.domain.validators import MAX_MONETARY_AMOUNT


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
        ForeignKey("reservations.id"),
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