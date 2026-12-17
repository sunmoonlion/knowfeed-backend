"""Record independent owner deliveries without reconstructing past notifications."""

from alembic import op

revision = "20261218_0030"
down_revision = "20261215_0029"


def upgrade():
    op.execute("""
        ALTER TABLE supply_subscription_round
            ADD COLUMN edition bigint CHECK(edition>0)
    """)
    op.execute("""
        CREATE TABLE supply_notice (
          event uuid PRIMARY KEY DEFAULT gen_random_uuid(),
          source text NOT NULL CHECK(source IN ('demand','subscription')),
          subject uuid NOT NULL,
          owner_subject text NOT NULL,
          version bigint NOT NULL CHECK(version BETWEEN 1 AND 9007199254740991),
          window_id uuid REFERENCES supply_subscription_round(id),
          edition bigint CHECK(edition>0),
          stamp text NOT NULL,
          state text NOT NULL
            CHECK(state IN ('history','queued','received','superseded')),
          recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
          confirmed_at timestamptz,
          CHECK((state IN ('received','superseded'))=(confirmed_at IS NOT NULL)),
          CHECK(CASE WHEN source='demand'
                THEN window_id IS NULL AND edition IS NULL
                ELSE window_id IS NOT NULL AND
                    (state='history' OR edition IS NOT NULL) END),
          UNIQUE(source,subject,version),
          UNIQUE(source,subject,stamp)
        )
    """)
    op.execute("""
        CREATE INDEX supply_notice_owner_unconfirmed ON supply_notice(owner_subject,state)
          WHERE state IN ('history','queued')
    """)
    # Past status callbacks cannot prove personal delivery or the edition at a
    # previous window. Preserve the source identifier without enqueueing anything.
    op.execute("""
        INSERT INTO supply_notice
           (source,subject,owner_subject,version,window_id,stamp,state)
        SELECT 'subscription',s.id,s.owner_subject,
            row_number() OVER (PARTITION BY s.id ORDER BY w.started_at,w.id),
            w.id,'history:'||w.id::text,'history'
        FROM supply_subscription s JOIN supply_subscription_round w
          ON w.subscription_id=s.id WHERE w.finished_at IS NOT NULL
    """)
    op.execute("""
        INSERT INTO supply_notice(source,subject,owner_subject,version,stamp,state)
        SELECT 'demand',d.id,d.owner_subject,1,'history:'||d.id::text,'history'
        FROM supply_demand d WHERE d.proposer<>'subscription' AND EXISTS (
           SELECT FROM supply_demand_item i WHERE i.demand_id=d.id
             AND (i.updated_at<>i.created_at OR i.status NOT IN ('accepted','fetching'))
        )
    """)


def downgrade():
    op.execute("""
        DO $$ BEGIN
          LOCK TABLE supply_notice,supply_subscription_round IN ACCESS EXCLUSIVE MODE;
          IF EXISTS (SELECT FROM supply_notice WHERE state<>'history') OR
             EXISTS (SELECT FROM supply_subscription_round WHERE edition IS NOT NULL)
          THEN RAISE EXCEPTION 'Preserve delivery history and source editions';
          END IF;
        END $$
    """)
    op.execute("DROP TABLE supply_notice")
    op.execute("ALTER TABLE supply_subscription_round DROP COLUMN edition")
