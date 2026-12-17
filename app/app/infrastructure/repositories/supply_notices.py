"""Outbox entries for private alerts carry only a source event identifier."""

from datetime import UTC, datetime
from hashlib import sha256
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.application.dto.supply_delivery import Source
from app.application.dto.supply_result import NoticeHealth, SupplyResult
from app.application.errors.exceptions import NotFoundError
from app.domain.supply.models import summarize
from app.infrastructure.messaging.durable_tasks import enqueue_task

TOPIC = "knowfeed.supply.notice.v1"


async def _issue(
    db: AsyncSession,
    source: Source,
    subject: UUID,
    owner: str,
    stamp: str,
    window: UUID | None = None,
    edition: int | None = None,
):
    # Serialize the notification sequence separately from the jobs. Different jobs
    # can settle different items of the same original demand at the same time.
    await db.execute(
        text("SELECT pg_advisory_xact_lock(hashtextextended(:key,47))"),
        dict(key=f"notice/{source}/{subject}"),
    )
    state = "history" if window and not edition else "queued"
    event = await db.scalar(
        text("""
       INSERT INTO supply_notice
          (source,subject,owner_subject,version,window_id,edition,stamp,state)
       SELECT :source,:subject,:owner,coalesce(max(version),0)+1,
              :window,:edition,:stamp,:state
       FROM supply_notice WHERE source=:source AND subject=:subject
       ON CONFLICT(source,subject,stamp) DO NOTHING RETURNING event
    """),
        dict(
            source=source,
            subject=subject,
            owner=owner,
            window=window,
            edition=edition,
            stamp=stamp,
            state=state,
        ),
    )
    if event and state == "queued":
        await enqueue_task(
            db,
            topic=TOPIC,
            key=f"{source}:{subject}",
            payload={"event": str(event)},
            deduplication_key=f"personal:{event}",
        )


async def window_closed(db: AsyncSession, window: UUID):
    row = (
        await db.execute(
            text("""
        SELECT w.subscription_id,w.edition,s.owner_subject
          FROM supply_subscription_round w JOIN supply_subscription s
          ON s.id=w.subscription_id
         WHERE w.id=:id AND w.finished_at IS NOT NULL
    """),
            dict(id=window),
        )
    ).one()
    await _issue(
        db,
        "subscription",
        row.subscription_id,
        row.owner_subject,
        f"round:{window}",
        window,
        row.edition,
    )


async def demand_changed(db: AsyncSession, key: UUID):
    row = (
        await db.execute(
            text("""
      SELECT d.owner_subject,d.proposer,w.id AS window_id,w.edition,
             w.subscription_id,s.owner_subject AS subscriber
        FROM supply_demand d LEFT JOIN supply_subscription_round w ON w.demand_id=d.id
        LEFT JOIN supply_subscription s ON s.id=w.subscription_id
       WHERE d.id=:key
    """),
            dict(key=key),
        )
    ).one()
    items = (
        await db.execute(
            text("""
       SELECT id,status,updated_at,receipt<>'{}'::jsonb AS has_receipt
       FROM supply_demand_item WHERE demand_id=:key ORDER BY id
    """),
            dict(key=key),
        )
    ).all()
    if not items:
        return
    stamp = sha256(repr([tuple(i) for i in items]).encode()).hexdigest()
    if row.proposer == "subscription":
        if not row.window_id or row.subscriber != row.owner_subject:
            raise ValueError("Missing subscription origin")
        await _issue(
            db,
            "subscription",
            row.subscription_id,
            row.owner_subject,
            stamp,
            row.window_id,
            row.edition,
        )
    else:
        await _issue(db, "demand", key, row.owner_subject, stamp)


async def health(db: AsyncSession, owner: str | None) -> NoticeHealth:
    row = (
        (
            await db.execute(
                text("""
        SELECT EXISTS(SELECT FROM supply_notice WHERE owner_subject=:owner
            AND state='queued') AS pending,
            EXISTS(SELECT FROM supply_notice WHERE owner_subject=:owner
            AND state='history') AS history,
            (SELECT event FROM supply_notice WHERE owner_subject=:owner
             AND state IN ('queued','history')
             ORDER BY state='queued' DESC,recorded_at DESC,event LIMIT 1) AS reference
    """),
                dict(owner=owner),
            )
        )
        .mappings()
        .one()
    )
    return NoticeHealth.model_validate(row)


async def result(db: AsyncSession, owner: str | None, event: UUID) -> SupplyResult:
    row = (
        await db.execute(
            text("""
        SELECT n.event,n.source,n.subject,n.version,n.edition,n.window_id,
               n.state,w.finished_at,w.found,w.over_cap,s.revision,s.status,
               d.id AS demand,
               ARRAY(SELECT status FROM supply_demand_item WHERE demand_id=d.id)
                  AS statuses
          FROM supply_notice n LEFT JOIN supply_subscription_round w
            ON w.id=n.window_id AND w.subscription_id=n.subject
              AND w.edition IS NOT DISTINCT FROM n.edition
          LEFT JOIN supply_subscription s
            ON s.id=w.subscription_id AND s.owner_subject=n.owner_subject
          LEFT JOIN supply_demand d ON d.owner_subject=n.owner_subject AND
             d.id=CASE WHEN n.source='demand' THEN n.subject ELSE w.demand_id END
         WHERE n.owner_subject=:owner AND n.event=:event AND (
           (n.source='demand' AND d.proposer<>'subscription') OR
           (n.source='subscription' AND s.id IS NOT NULL AND w.finished_at IS NOT NULL
            AND (w.demand_id IS NULL OR d.proposer='subscription')))
    """),
            dict(owner=owner, event=event),
        )
    ).one_or_none()
    if not row or (row.demand and not row.statuses):
        raise NotFoundError()
    state = row.status
    if state and row.edition and row.edition != row.revision:
        state = "changed"
    return SupplyResult.model_validate(
        dict(
            event=row.event,
            source=row.source,
            subject=row.subject,
            version=row.version,
            window=row.window_id,
            edition=row.edition,
            state=row.state,
            subscription=state,
            checked=datetime.now(UTC),
            finished=row.finished_at,
            found=row.found or 0,
            limited=row.over_cap or 0,
            demand=row.demand,
            status=summarize(row.statuses) if row.statuses else None,
            total=len(row.statuses),
            ready=row.statuses.count("ready"),
        )
    )
