"""Create offers table with partial unique index for one live offer per order

Revision ID: 0003_offers
Revises: 0002_orders
Create Date: 2026-12-26 16:40:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "0003_offers"
down_revision: Union[str, None] = "0002_orders"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "offers",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("order_id", sa.String(length=36), nullable=False),
        sa.Column("rider_id", sa.String(length=36), nullable=False),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("capacity_released", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("responded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["order_id"], ["orders.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["rider_id"], ["riders.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(op.f("ix_offers_order_id"), "offers", ["order_id"], unique=False)
    op.create_index(op.f("ix_offers_rider_id"), "offers", ["rider_id"], unique=False)
    op.create_index(op.f("ix_offers_status"), "offers", ["status"], unique=False)
    op.create_index("ix_offers_pending_expires_at", "offers", ["status", "expires_at"], unique=False)
    op.create_index(
        "uq_offers_one_live_per_order",
        "offers",
        ["order_id"],
        unique=True,
        postgresql_where=sa.text("status IN ('PENDING', 'ACCEPTED')"),
    )


def downgrade() -> None:
    op.drop_index("uq_offers_one_live_per_order", table_name="offers")
    op.drop_index("ix_offers_pending_expires_at", table_name="offers")
    op.drop_index(op.f("ix_offers_status"), table_name="offers")
    op.drop_index(op.f("ix_offers_rider_id"), table_name="offers")
    op.drop_index(op.f("ix_offers_order_id"), table_name="offers")
    op.drop_table("offers")
