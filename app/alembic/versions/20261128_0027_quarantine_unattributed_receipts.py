"""Remove unverifiable disclosure receipts from the active supply directory."""

import sqlalchemy as sa
from alembic import op

revision = "20261128_0027"
down_revision = "20261128_0026"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "supply_original_delivery",
        sa.Column(
            "source_verified", sa.Boolean(), nullable=False, server_default=sa.true()
        ),
    )
    op.execute("""
        UPDATE supply_original_delivery d SET source_verified=false WHERE d.zone='disclosure'
          AND NOT EXISTS(SELECT 1 FROM supply_channel c WHERE c.id=d.channel_id AND c.zone='disclosure')
    """)


def downgrade():
    op.execute("""
        DO $$ BEGIN
            IF EXISTS(SELECT 1 FROM supply_original_delivery WHERE NOT source_verified) THEN
                RAISE EXCEPTION 'resolve unverifiable disclosure receipts before downgrading';
            END IF;
        END $$""")
    op.drop_column("supply_original_delivery", "source_verified")
