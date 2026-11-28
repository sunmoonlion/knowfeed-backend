"""Retain the purge intent across a process interruption in object storage."""

import sqlalchemy as sa
from alembic import op

revision = "20261128_0026"
down_revision = "20261128_0025"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "supply_original",
        sa.Column(
            "purge_pending", sa.Boolean(), server_default=sa.false(), nullable=False
        ),
    )


def downgrade():
    op.execute("""
        DO $$ BEGIN
            IF EXISTS(SELECT 1 FROM supply_original WHERE purge_pending) THEN
                RAISE EXCEPTION 'complete pending original purges before downgrade';
            END IF;
        END $$""")
    op.drop_column("supply_original", "purge_pending")
