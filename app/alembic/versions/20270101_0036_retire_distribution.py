"""Retire direct artifact distribution without settling unknown deliveries."""

from pathlib import Path
from runpy import run_path

from alembic import op

revision = "20270101_0036"
down_revision = "20261231_0035"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        LOCK TABLE distribution_record, delivery_outbox_message_legacy, outbox_message
        IN ACCESS EXCLUSIVE MODE
    """)
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (SELECT FROM distribution_record)
               OR EXISTS (SELECT FROM delivery_outbox_message_legacy)
               OR EXISTS (SELECT FROM outbox_message WHERE topic IN (
                 'info.distribution.dispatch.v1','knowfeed.distribution.dispatch.v1'
               ))
            THEN
                RAISE EXCEPTION 'distribution evidence requires reconciliation by original ID';
            END IF;
        END $$;
    """)
    op.drop_table("delivery_outbox_message_legacy")
    op.drop_table("distribution_record")
    op.execute("DROP FUNCTION info_guard_distribution_identity_v1()")


def downgrade() -> None:
    op.execute("""
        CREATE TABLE distribution_record (
            document_id uuid NOT NULL REFERENCES knowfeed_document(id),
            document_version_id uuid NOT NULL REFERENCES knowfeed_document_version(id),
            target_app varchar(80) NOT NULL,
            target_dataset varchar(255),
            content_hash varchar(64) NOT NULL,
            status varchar(30) NOT NULL,
            payload jsonb NOT NULL,
            last_error text,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            id uuid PRIMARY KEY
        )
    """)
    # Each of these frozen revisions concerns only the retired tables.
    for revision_file in (
        "20260714_0004_delivery_outbox.py",
        "20260811_0006_delivery_outbox_uuid_default.py",
        "20260913_0009_distribution_identity.py",
    ):
        run_path(str(Path(__file__).with_name(revision_file)))["upgrade"]()
    op.rename_table("delivery_outbox_message", "delivery_outbox_message_legacy")
