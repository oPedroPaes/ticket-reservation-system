from alembic import op
import sqlalchemy as sa

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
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


def downgrade() -> None:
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