from alembic import op
import sqlalchemy as sa

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "tickets",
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
            "event_id",
            sa.Uuid(),
            nullable=False,
        ),
        sa.Column(
            "sequence_number",
            sa.Integer(),
            nullable=False,
        ),
        sa.Column(
            "validation_code",
            sa.String(16),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(20),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["reservation_id"],
            ["reservations.id"],
        ),
        sa.ForeignKeyConstraint(
            ["event_id"],
            ["events.id"],
        ),
        sa.CheckConstraint(
            "sequence_number >= 1 AND sequence_number <= 100",
            name="ck_tickets_sequence_number",
        ),
        sa.CheckConstraint(
            "validation_code ~ '^[A-Z2-7]{16}$'",
            name="ck_tickets_validation_code",
        ),
        sa.CheckConstraint(
            "status = 'ISSUED'",
            name="ck_tickets_status",
        ),
        sa.UniqueConstraint(
            "reservation_id",
            "sequence_number",
            name="uq_tickets_reservation_sequence",
        ),
        sa.UniqueConstraint(
            "validation_code",
            name="uq_tickets_validation_code",
        ),
    )


def downgrade() -> None:
    op.drop_table("tickets")