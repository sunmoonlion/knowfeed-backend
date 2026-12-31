"""Preserve reported delivery lists without treating them as per-item evidence."""

from alembic import op

revision = "20261231_0033"
down_revision = "20261231_0032"


def upgrade() -> None:
    op.execute("""
        CREATE TABLE supply_reading_history(
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            delivery_id uuid UNIQUE REFERENCES supply_original_delivery(id),
            item_id uuid REFERENCES supply_demand_item(id),
            recorded_at timestamptz NOT NULL,
            receipt jsonb NOT NULL,
            CHECK ((delivery_id IS NULL) <> (item_id IS NULL))
        )
    """)
    op.execute("""
        INSERT INTO supply_reading_history(delivery_id,recorded_at,receipt)
        SELECT id,delivered_at,jsonb_build_object('reported',readings)
        FROM supply_original_delivery
    """)
    op.execute("ALTER TABLE supply_original_delivery DROP COLUMN readings")
    op.execute("ALTER TABLE supply_demand_item ADD COLUMN reading_check_at timestamptz")
    op.execute("""
        CREATE INDEX ix_supply_reading_check ON supply_demand_item(reading_check_at,id)
        WHERE reading_check_at IS NOT NULL
    """)


def downgrade() -> None:
    op.execute("""
        DO $$ BEGIN
          IF EXISTS (SELECT FROM supply_reading_history WHERE item_id IS NOT NULL)
             OR EXISTS (SELECT FROM supply_demand_item WHERE reading_check_at IS NOT NULL
                        OR receipt->'materials' @> '[{"assessments":{}}]'::jsonb)
             OR EXISTS (SELECT FROM supply_original_delivery d WHERE NOT EXISTS
                        (SELECT FROM supply_reading_history h WHERE h.delivery_id=d.id))
          THEN
            RAISE EXCEPTION 'cannot drop per-item reading receipts';
          END IF;
        END $$
    """)
    op.execute("ALTER TABLE supply_demand_item DROP COLUMN reading_check_at")
    op.execute("""ALTER TABLE supply_original_delivery ADD COLUMN readings
        jsonb NOT NULL DEFAULT '["original"]'::jsonb""")
    op.execute("""
        UPDATE supply_original_delivery d SET readings=h.receipt->'reported'
        FROM supply_reading_history h WHERE h.delivery_id=d.id
    """)
    op.execute("DROP TABLE supply_reading_history")
