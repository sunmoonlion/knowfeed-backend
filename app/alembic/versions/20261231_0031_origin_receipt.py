"""Keep prior deliveries. Neither channel coordinates nor file bytes prove identity."""

from alembic import op

revision = "20261231_0031"
down_revision = "20261218_0030"


def upgrade() -> None:
    op.execute("""
        ALTER TABLE supply_original_delivery
            DROP CONSTRAINT uq_supply_original_delivery,
            ADD COLUMN handoff uuid,
            ADD COLUMN publication jsonb,
            ADD CONSTRAINT uq_supply_delivery_receipt UNIQUE
                (handoff,owner_subject,knowbase_material_id,knowbase_version_no),
            ADD CONSTRAINT ck_supply_delivery_proof CHECK
                (publication IS NULL OR handoff IS NOT NULL)
    """)
    op.execute("""
        CREATE INDEX ix_supply_publication ON supply_original_delivery
            (channel_id,channel_doc_id,delivered_at DESC)
            WHERE zone='disclosure' AND publication IS NOT NULL
    """)


def downgrade() -> None:
    if (
        op.get_bind()
        .exec_driver_sql("""
        SELECT EXISTS (SELECT FROM supply_original_delivery WHERE handoff IS NOT NULL)
    """)
        .scalar_one()
    ):
        raise RuntimeError("retain the accepted handoffs")
    op.drop_index("ix_supply_publication", table_name="supply_original_delivery")
    op.execute("""
        ALTER TABLE supply_original_delivery
            DROP CONSTRAINT ck_supply_delivery_proof,
            DROP CONSTRAINT uq_supply_delivery_receipt,
            DROP COLUMN publication,
            DROP COLUMN handoff,
            ADD CONSTRAINT uq_supply_original_delivery UNIQUE
                (channel_id,channel_doc_id,zone,owner_subject)
    """)
