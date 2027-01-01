"""Record the exact evidence before replying, including uncertain sends."""

from alembic import op

revision = "20270102_0038"
down_revision = "20270102_0037"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
       CREATE TABLE supply_copy_receipt (
         operation uuid PRIMARY KEY,
         delivery uuid NOT NULL REFERENCES supply_original_delivery,
         proof jsonb NOT NULL,
         checked timestamptz NOT NULL,
         confirmed timestamptz,
         CHECK ((proof #>> '{check,operation}')::uuid IS NOT DISTINCT FROM operation),
         CHECK ((proof->>'delivery')::uuid IS NOT DISTINCT FROM delivery)
       )
    """)
    op.execute("""
        CREATE INDEX copy_receipt_pending ON supply_copy_receipt(checked,operation)
         WHERE confirmed IS NULL
    """)


def downgrade() -> None:
    op.execute("""
       DO $$ BEGIN
         LOCK TABLE supply_copy_receipt IN ACCESS EXCLUSIVE MODE;
         IF EXISTS(SELECT FROM supply_copy_receipt) THEN
           RAISE EXCEPTION 'preserve supply copy observations';
         END IF;
       END $$
    """)
    op.execute("DROP TABLE supply_copy_receipt")
