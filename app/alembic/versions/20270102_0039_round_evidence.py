"""Bind new subscription members to the actual demand and its proof transmission."""

from alembic import op

revision = "20270102_0039"
down_revision = "20270102_0038"


def upgrade() -> None:
    op.execute("""
      ALTER TABLE supply_subscription_take ADD COLUMN member uuid UNIQUE
        REFERENCES supply_demand_item DEFERRABLE INITIALLY DEFERRED,
        ADD CONSTRAINT take_member CHECK (member IS NULL OR status='taken')
    """)
    op.execute("""
      CREATE TABLE supply_round_evidence(
        event uuid PRIMARY KEY REFERENCES supply_notice,
        proof jsonb NOT NULL,
        issued_at timestamptz,
        accepted_at timestamptz,
        refusal text,
        CHECK ((proof->>'event')::uuid IS NOT DISTINCT FROM event),
        CHECK (issued_at IS NOT NULL OR (accepted_at IS NULL AND refusal IS NULL)),
        CHECK (refusal IS NULL OR accepted_at IS NULL)
      )
    """)


def downgrade() -> None:
    op.execute("""
       DO $$ BEGIN
         IF EXISTS(SELECT FROM supply_subscription_take WHERE member IS NOT NULL)
            OR EXISTS(SELECT FROM supply_round_evidence) THEN
             RAISE EXCEPTION 'preserve subscription deliveries';
         END IF;
       END $$
    """)
    op.drop_table("supply_round_evidence")
    op.drop_column("supply_subscription_take", "member")
