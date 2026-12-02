"""Initial database schema for Scenario C."""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "events",
        sa.Column(
            "id",
            sa.Uuid(),
            nullable=False,
        ),
        sa.Column(
            "name",
            sa.Text(),
            nullable=False,
        ),
        sa.Column(
            "description",
            sa.Text(),
            nullable=False,
        ),
        sa.Column(
            "event_date",
            sa.DateTime(timezone=True),
            nullable=False,
        ),
        sa.Column(
            "capacity",
            sa.Integer(),
            nullable=False,
        ),
        sa.Column(
            "available_quantity",
            sa.Integer(),
            nullable=False,
        ),
        sa.Column(
            "price",
            sa.Numeric(12, 2),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint(
            "capacity > 0",
            name="ck_events_capacity",
        ),
        sa.CheckConstraint(
            "available_quantity >= 0 "
            "AND available_quantity <= capacity",
            name="ck_events_availability",
        ),
        sa.CheckConstraint(
            "price >= 0 AND price <= 9999999999.99",
            name="ck_events_price",
        ),
        sa.CheckConstraint(
            "LEAST(capacity, 100) * price <= 9999999999.99",
            name="ck_events_pricing",
        ),
    )

    op.create_index(
        "ix_events_created_at_id",
        "events",
        ["created_at", "id"],
    )

    op.create_table(
        "reservations",
        sa.Column(
            "id",
            sa.Uuid(),
            nullable=False,
        ),
        sa.Column(
            "event_id",
            sa.Uuid(),
            nullable=False,
        ),
        sa.Column(
            "quantity",
            sa.Integer(),
            nullable=False,
        ),
        sa.Column(
            "total_amount",
            sa.Numeric(12, 2),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(20),
            nullable=False,
        ),
        sa.Column(
            "cancel_reason",
            sa.String(20),
            nullable=True,
        ),
        sa.Column(
            "expires_at",
            sa.DateTime(timezone=True),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["events.id"],
        ),
        sa.CheckConstraint(
            "quantity BETWEEN 1 AND 100",
            name="ck_reservations_quantity",
        ),
        sa.CheckConstraint(
            "total_amount >= 0 "
            "AND total_amount <= 9999999999.99",
            name="ck_reservations_total_amount",
        ),
        sa.CheckConstraint(
            "status IN "
            "('PENDING_PAYMENT', 'CONFIRMED', 'CANCELLED')",
            name="ck_reservations_status",
        ),
        sa.CheckConstraint(
            "(status = 'CANCELLED' "
            "AND cancel_reason IS NOT NULL "
            "AND cancel_reason IN "
            "('PAYMENT_REJECTED', 'PAYMENT_ERROR', "
            "'EXPIRED', 'USER_REQUEST')) "
            "OR "
            "(status <> 'CANCELLED' AND cancel_reason IS NULL)",
            name="ck_reservations_cancel_reason",
        ),
        sa.CheckConstraint(
            "expires_at > created_at",
            name="ck_reservations_expiration",
        ),
    )

    op.create_index(
        "ix_reservations_event_id",
        "reservations",
        ["event_id"],
    )

    op.create_index(
        "ix_reservations_status_expires_at",
        "reservations",
        ["status", "expires_at"],
    )

    op.create_table(
        "idempotency_keys",
        sa.Column(
            "key",
            sa.String(64),
            nullable=False,
        ),
        sa.Column(
            "request_hash",
            sa.String(64),
            nullable=False,
        ),
        sa.Column(
            "reservation_id",
            sa.Uuid(),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("key"),
        sa.ForeignKeyConstraint(
            ["reservation_id"],
            ["reservations.id"],
        ),
        sa.UniqueConstraint("reservation_id"),
        sa.CheckConstraint(
            "char_length(key) BETWEEN 8 AND 64",
            name="ck_idempotency_keys_length",
        ),
        sa.CheckConstraint(
            "request_hash ~ '^[0-9a-f]{64}$'",
            name="ck_idempotency_keys_request_hash",
        ),
    )


    op.create_table(
        "processed_events",
        sa.Column(
            "message_id",
            sa.Uuid(),
            primary_key=True,
        ),
        sa.Column(
            "processed_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
    )



    op.create_table(
        "outbox_events",
        sa.Column(
            "message_id",
            sa.Uuid(),
            primary_key=True,
        ),
        sa.Column("routing_key", sa.Text(), nullable=False),
        sa.Column("aggregate_id", sa.Uuid(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "published_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )

    op.create_index(
        "ix_outbox_events_pending",
        "outbox_events",
        ["created_at", "message_id"],
        postgresql_where=sa.text("published_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_outbox_events_pending", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_table("processed_events")

    op.drop_table("idempotency_keys")

    op.drop_index(
        "ix_reservations_status_expires_at",
        table_name="reservations",
    )

    op.drop_index(
        "ix_reservations_event_id",
        table_name="reservations",
    )

    op.drop_table("reservations")

    op.drop_index(
        "ix_events_created_at_id",
        table_name="events",
    )

    op.drop_table("events")
