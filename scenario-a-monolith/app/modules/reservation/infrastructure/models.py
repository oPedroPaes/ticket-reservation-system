# Modelos ORM das entidades de eventos, reservas e chaves de idempotência.

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    Numeric,
    Text,
    Uuid,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database.base import Base
from shared.domain.validators import (
    MAX_MONETARY_AMOUNT,
    MAX_PURCHASE_QUANTITY,
)


class EventModel(Base):
    __tablename__ = "events"

    __table_args__ = (
        CheckConstraint(
            "capacity > 0",
            name="ck_events_capacity",
        ),
        CheckConstraint(
            "available_quantity >= 0 "
            "AND available_quantity <= capacity",
            name="ck_events_availability",
        ),
        CheckConstraint(
            f"price >= 0 AND price <= {MAX_MONETARY_AMOUNT}",
            name="ck_events_price",
        ),
        CheckConstraint(
            f"LEAST(capacity, {MAX_PURCHASE_QUANTITY}) "
            f"* price <= {MAX_MONETARY_AMOUNT}",
            name="ck_events_pricing",
        ),
        Index(
            "ix_events_created_at_id",
            "created_at",
            "id",
        ),
    )

    id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
    )

    name: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    description: Mapped[str] = mapped_column(
        Text,
        nullable=False,
    )

    event_date: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    capacity: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
    )

    available_quantity: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
    )

    price: Mapped[Decimal] = mapped_column(
        Numeric(12, 2),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )