"""Fence asynchronous web submission attempts, including search picks."""

import sqlalchemy as sa

from alembic import op

revision = "20261128_0024"
down_revision = "20261128_0023"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("supply_web_submission", sa.Column("lease", sa.Uuid(), nullable=True))


def downgrade():
    op.drop_column("supply_web_submission", "lease")
