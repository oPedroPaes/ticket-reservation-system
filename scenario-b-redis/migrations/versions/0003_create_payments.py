from alembic import op
import sqlalchemy as sa

revision = "0003"
down_revision = "0002"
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
        sa.ForeignKeyConstraint(
            ["reservation_id"],
            ["reservations.id"],
        ),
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


def downgrade() -> None:
    op.drop_table("test_payment_fault")
    op.drop_table("payments")