"""Route migrated crawl and index commands to the registered consumers."""

from alembic import op

revision = "20261128_0025"
down_revision = "20261128_0024"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("LOCK TABLE outbox_message, inbox_message IN SHARE ROW EXCLUSIVE MODE")
    op.execute("""
        INSERT INTO inbox_message (consumer, message_id, processed_at)
        SELECT replace(m.topic, 'info.', 'knowfeed.'), m.id, i.processed_at
        FROM outbox_message m JOIN inbox_message i
          ON i.message_id = m.id AND i.consumer = m.topic
        WHERE m.topic IN ('info.crawl.v1', 'info.index.v1')
        ON CONFLICT (consumer, message_id) DO NOTHING
    """)
    op.execute("""
        UPDATE outbox_message SET topic = replace(topic, 'info.', 'knowfeed.')
        WHERE topic IN ('info.crawl.v1', 'info.index.v1')
    """)


def downgrade():
    # Both adjacent application versions consume the same corrected topics.
    pass
