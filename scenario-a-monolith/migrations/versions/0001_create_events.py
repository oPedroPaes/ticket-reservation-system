from alembic import op
import sqlalchemy as sa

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


def downgrade() -> None:
    op.drop_index(
        "ix_events_created_at_id",
        table_name="events",
    )

    op.drop_table("events")