"""Reserve delivery operations before an external grant request."""

from alembic import op

revision = "20261231_0032"
down_revision = "20261231_0031"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE supply_reading (
          operation uuid PRIMARY KEY, handoff uuid NOT NULL, owner text NOT NULL,
          material_id text NOT NULL, version_no integer NOT NULL CHECK(version_no>0),
          kind text NOT NULL CHECK(kind IN ('text','pages','table')),
          rule text NOT NULL,
          status text NOT NULL DEFAULT 'unconfirmed'
              CHECK(status IN ('unconfirmed','ready','failed','withdrawn')),
          UNIQUE(handoff,owner,material_id,version_no,kind)
        )
    """)
    op.execute("""
        CREATE UNIQUE INDEX supply_reading_current
            ON supply_reading(owner,material_id,version_no,kind) WHERE status<>'failed'
    """)


def downgrade() -> None:
    op.execute("""
        DO $$ BEGIN
          IF EXISTS (SELECT FROM supply_reading) THEN
            RAISE EXCEPTION 'cannot drop reading operation receipts';
          END IF;
        END $$
    """)
    op.execute("DROP TABLE supply_reading")
