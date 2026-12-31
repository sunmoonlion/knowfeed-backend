"""A proven reading decision is not a second collection failure."""

from alembic import op

revision = "20261231_0035"
down_revision = "20261231_0034"


def upgrade() -> None:
    op.execute("LOCK TABLE supply_job IN SHARE ROW EXCLUSIVE MODE")
    op.execute("""
        CREATE FUNCTION reading_settled(j supply_job) RETURNS boolean
        LANGUAGE sql STABLE SET search_path FROM CURRENT AS $$
            SELECT (j.kind='process' AND j.status='failed'
              AND j.payload->>'operation'=j.id::text
              AND j.payload->>'kind' IN ('pages','text','table')
              AND length(j.payload->>'rule')>0
              AND length(j.payload->>'owner')>0
              AND length(j.payload->>'material_id')>0
              AND j.payload->>'version_no' ~ '^[1-9][0-9]*$'
              AND EXISTS (
                SELECT FROM supply_attempt a
                 WHERE a.job_id=j.id AND a.finished_at=j.finished_at
                   AND a.outcome IN ('failed','withdrawn')
                   AND a.reason=(j.payload->>'kind')||':'||a.outcome
                   AND j.last_error=a.reason
              )) IS TRUE
        $$
    """)
    op.execute("DROP TRIGGER data_case_transition ON supply_job")
    op.execute("""
        CREATE TRIGGER data_case_transition AFTER INSERT OR UPDATE OF status
        ON supply_job FOR EACH ROW WHEN (NOT reading_settled(NEW))
        EXECUTE FUNCTION data_case_on_failure()
    """)
    op.execute("""
        CREATE TRIGGER data_case_removed AFTER DELETE ON supply_job
        FOR EACH ROW EXECUTE FUNCTION data_case_on_failure()
    """)
    # Keep assignments and the original receipts. Indeterminate work stays open.
    op.execute("""
        WITH duplicate AS (
          UPDATE data_case c SET closed_at=clock_timestamp(),revision=revision+1
          FROM supply_job j WHERE c.source_id=j.id AND c.closed_at IS NULL
            AND c.source_state='failed' AND reading_settled(j)
          RETURNING c.id,c.revision,c.assignee,c.duty,c.closed_at
        )
        INSERT INTO data_case_event
          (case_id,revision,kind,previous_actor,duty,created_at,reason)
        SELECT id,revision,'resolved',assignee,duty,closed_at,'processing_receipt'
          FROM duplicate
    """)


def downgrade() -> None:
    op.execute("LOCK TABLE supply_job IN SHARE ROW EXCLUSIVE MODE")
    op.execute("""
        DO $$ BEGIN
          IF EXISTS(SELECT FROM supply_job j WHERE reading_settled(j))
             OR EXISTS(SELECT FROM data_case_event WHERE reason='processing_receipt'
                       AND kind='resolved') THEN
            RAISE EXCEPTION 'cannot reconstruct duplicate collection cases';
          END IF;
        END $$
    """)
    op.execute("DROP TRIGGER data_case_removed ON supply_job")
    op.execute("DROP TRIGGER data_case_transition ON supply_job")
    op.execute("DROP FUNCTION reading_settled(supply_job)")
    op.execute("""
        CREATE TRIGGER data_case_transition AFTER INSERT OR UPDATE OF status OR DELETE
        ON supply_job FOR EACH ROW EXECUTE FUNCTION data_case_on_failure()
    """)
