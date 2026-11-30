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
        "payments",
        sa.Column(
            "id",
            sa.Uuid(),
            nullable=False,
        ),
        sa.Column(
            "reservation_id",
            sa.Uuid(),
            nullable=False,
        ),
        sa.Column(
            "amount",
            sa.Numeric(12, 2),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(20),
            nullable=False,
        ),
        sa.Column(
            "processed_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("reservation_id"),
        sa.CheckConstraint(
            "amount >= 0 AND amount <= 9999999999.99",
            name="ck_payments_amount",
        ),
        sa.CheckConstraint(
            "status IN ('PENDING', 'APPROVED', 'REJECTED')",
            name="ck_payments_status",
        ),
        sa.CheckConstraint(
            "(status = 'PENDING' AND processed_at IS NULL) "
            "OR "
            "(status IN ('APPROVED', 'REJECTED') "
            "AND processed_at IS NOT NULL)",
            name="ck_payments_processed_at",
        ),
    )

    fault_table = op.create_table(
        "test_payment_fault",
        sa.Column(
            "id",
            sa.Integer(),
            autoincrement=False,
            nullable=False,
        ),
        sa.Column(
            "mode",
            sa.String(20),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint(
            "id = 1",
            name="ck_test_payment_fault_singleton",
        ),
        sa.CheckConstraint(
            "mode IN ('normal', 'slow', 'unavailable')",
            name="ck_test_payment_fault_mode",
        ),
    )

    op.bulk_insert(
        fault_table,
        [
            {
                "id": 1,
                "mode": "normal",
            },
        ],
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



    op.create_table(
        "cancelled_reservations",
        sa.Column(
            "reservation_id",
            sa.Uuid(),
            primary_key=True,
        ),
        sa.Column("cancel_reason", sa.Text(), nullable=False),
        sa.Column(
            "cancelled_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "cancel_reason IN ('EXPIRED', 'USER_REQUEST')",
            name="ck_cancelled_reservations_reason",
        ),
    )


def downgrade() -> None:
    op.drop_table("cancelled_reservations")
    op.drop_index("ix_outbox_events_pending", table_name="outbox_events")
    op.drop_table("outbox_events")
    op.drop_table("processed_events")

    op.drop_table("test_payment_fault")
    op.drop_table("payments")
