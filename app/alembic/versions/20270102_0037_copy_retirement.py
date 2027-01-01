"""Keep each withdrawn copy distinct from any later capture of the same bytes."""

import sqlalchemy as sa

from alembic import op

revision = "20270102_0037"
down_revision = "20270101_0036"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE supply_original ADD COLUMN retirement jsonb")
    # An interrupt or an old deletion stamp cannot prove which versions remain.
    op.execute("""
       UPDATE supply_original SET retirement=jsonb_build_object(
           'prior', true, 'pending',purge_pending, 'reported',purged_at,
           'operation',id, 'issued','[]'::jsonb),purged_at=NULL
        WHERE purge_pending OR purged_at IS NOT NULL
    """)
    op.execute("""
        ALTER TABLE supply_original DROP COLUMN purge_pending,
          DROP CONSTRAINT supply_original_sha256_key,
          ADD CONSTRAINT supply_copy_key UNIQUE(object_key),
          ADD CONSTRAINT supply_retirement_check CHECK (
            (purged_at IS NULL OR retirement IS NOT NULL)
            AND (retirement IS NULL OR
              (jsonb_typeof(retirement)='object' AND
               retirement ?& ARRAY['operation','issued'])))
    """)
    op.execute("""
        CREATE UNIQUE INDEX active_supply_copy ON supply_original(sha256)
          WHERE retirement IS NULL
    """)


def downgrade() -> None:
    if op.get_bind().scalar(
        sa.text("""
       SELECT EXISTS(SELECT FROM supply_original WHERE retirement IS NOT NULL
           AND (NOT retirement ? 'prior' OR retirement ? 'checked'))
        OR EXISTS(SELECT FROM supply_original GROUP BY sha256 HAVING count(*)>1)
    """)
    ):
        raise RuntimeError("cannot discard copy identity or retirement evidence")
    op.execute("""
        ALTER TABLE supply_original
          ADD COLUMN purge_pending boolean NOT NULL DEFAULT false,
          DROP CONSTRAINT supply_retirement_check,
          DROP CONSTRAINT supply_copy_key,
          ADD CONSTRAINT supply_original_sha256_key UNIQUE(sha256)
    """)
    op.execute("""
        UPDATE supply_original SET purge_pending=(retirement->>'pending')::boolean,
                   purged_at=(retirement->>'reported')::timestamptz
          WHERE retirement IS NOT NULL
    """)
    op.execute("DROP INDEX active_supply_copy")
    op.drop_column("supply_original", "retirement")
