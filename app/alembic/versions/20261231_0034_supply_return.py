"""A return locates the retained handoff and the fetch that actually delivered it."""

from alembic import op

revision = "20261231_0034"
down_revision = "20261231_0033"


def _states(extra: str) -> None:
    op.execute(f"""
        ALTER TABLE data_case DROP CONSTRAINT data_case_source_state_check,
        ADD CONSTRAINT data_case_source_state_check
          CHECK (source_state IN ('failed'{extra}))
    """)


def upgrade() -> None:
    _states(",'source_return'")
    op.execute("""
        CREATE TABLE supply_return (
            id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
            sequence bigint UNIQUE NOT NULL CHECK (sequence>0),
            operation uuid UNIQUE NOT NULL,
            request jsonb NOT NULL,
            delivery uuid REFERENCES supply_original_delivery(id),
            attempt uuid REFERENCES supply_attempt(id),
            checked_at timestamptz,
            CHECK ((delivery IS NULL)=(attempt IS NULL)),
            CHECK ((request->>'operation'=operation::text
               AND request->>'sequence'=sequence::text) IS TRUE)
        )
    """)
    op.execute("""
        CREATE INDEX supply_return_unconfirmed
           ON supply_return(checked_at NULLS FIRST, sequence) WHERE attempt IS NULL
    """)


def downgrade() -> None:
    op.execute("LOCK TABLE data_case,supply_return IN ACCESS EXCLUSIVE MODE")
    op.execute("""
      DO $$ BEGIN
        IF EXISTS (SELECT FROM supply_return) OR EXISTS (
          SELECT FROM data_case WHERE source_state='source_return'
        ) THEN
          RAISE EXCEPTION 'cannot discard returned source evidence';
        END IF;
      END $$
    """)
    op.drop_table("supply_return")
    _states("")
