# Modelos ORM das entidades de eventos, reservas e chaves de idempotência.

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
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
from shared.idempotency.reservation_id import (
    MAX_IDEMPOTENCY_KEY_LENGTH,
    MIN_IDEMPOTENCY_KEY_LENGTH,
)



from sqlalchemy import Text, Index, CheckConstraint, func, text
from sqlalchemy.dialects.postgresql import JSONB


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


class ReservationModel(Base):
    __tablename__ = "reservations"

    __table_args__ = (
        CheckConstraint(
            f"quantity BETWEEN 1 AND {MAX_PURCHASE_QUANTITY}",
            name="ck_reservations_quantity",
        ),
        CheckConstraint(
            "total_amount >= 0 "
            f"AND total_amount <= {MAX_MONETARY_AMOUNT}",
            name="ck_reservations_total_amount",
        ),
        CheckConstraint(
            "status IN "
            "('PENDING_PAYMENT', 'CONFIRMED', 'CANCELLED')",
            name="ck_reservations_status",
        ),
        CheckConstraint(
            "(status = 'CANCELLED' "
            "AND cancel_reason IS NOT NULL "
            "AND cancel_reason IN "
            "('PAYMENT_REJECTED', 'PAYMENT_ERROR', "
            "'EXPIRED', 'USER_REQUEST')) "
            "OR "
            "(status <> 'CANCELLED' AND cancel_reason IS NULL)",
            name="ck_reservations_cancel_reason",
        ),
        CheckConstraint(
            "expires_at > created_at",
            name="ck_reservations_expiration",
        ),
        Index(
            "ix_reservations_event_id",
            "event_id",
        ),
        Index(
            "ix_reservations_status_expires_at",
            "status",
            "expires_at",
        ),
    )

    id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        primary_key=True,
    )

    event_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("events.id"),
        nullable=False,
    )

    quantity: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
    )

    total_amount: Mapped[Decimal] = mapped_column(
        Numeric(12, 2),
        nullable=False,
    )

    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
    )

    cancel_reason: Mapped[str | None] = mapped_column(
        String(20),
        nullable=True,
    )

    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )


class IdempotencyKeyModel(Base):
    __tablename__ = "idempotency_keys"

    __table_args__ = (
        CheckConstraint(
            f"char_length(key) BETWEEN "
            f"{MIN_IDEMPOTENCY_KEY_LENGTH} "
            f"AND {MAX_IDEMPOTENCY_KEY_LENGTH}",
            name="ck_idempotency_keys_length",
        ),
        CheckConstraint(
            "request_hash ~ '^[0-9a-f]{64}$'",
            name="ck_idempotency_keys_request_hash",
        ),
    )

    key: Mapped[str] = mapped_column(
        String(MAX_IDEMPOTENCY_KEY_LENGTH),
        primary_key=True,
    )

    request_hash: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )

    reservation_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("reservations.id"),
        nullable=False,
        unique=True,
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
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
