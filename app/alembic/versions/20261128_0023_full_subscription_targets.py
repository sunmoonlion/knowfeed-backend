"""Preserve the full target when a subscription carries discoveries into the next round."""

import sqlalchemy as sa

from alembic import op

revision = "20261128_0023"
down_revision = "20261030_0022"
branch_labels = None
depends_on = None


def upgrade():
    op.alter_column("supply_subscription_take", "target", type_=sa.Text())


def downgrade():
    # PostgreSQL refuses narrowing if the table already contains longer values.
    op.alter_column("supply_subscription_take", "target", type_=sa.String(400))
