"""A receipt for the app callback is deliberately not used by this consumer."""

from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.application.dto.supply_delivery import Notice
from app.infrastructure.external.notice_sender import DeliveryPending, send
from app.infrastructure.messaging.durable_tasks import assert_execution_current
from app.infrastructure.repositories.supply_notices import result


async def notify_owner(db: AsyncSession, payload: dict):
    if set(payload) != {"event"}:
        raise ValueError("Invalid notice pointer")
    event = UUID(payload["event"])
    row = (
        await db.execute(
            text("""
        SELECT n.*,a.issuer,a.organization FROM supply_notice n
        LEFT JOIN auth_user a ON a.subject=n.owner_subject AND a.active AND a.surface='web'
        WHERE n.event=:event
    """),
            dict(event=event),
        )
    ).one()
    if row.state != "queued":
        return
    if not row.issuer or not row.organization:
        raise DeliveryPending("owner_unverified")
    data = Notice(
        contract="supply-notice/v1",
        event=event,
        source=row.source,
        subject=row.subject,
        version=row.version,
        edition=row.edition,
        window=row.window_id,
        owner=row.owner_subject,
        issuer=row.issuer,
        organization=row.organization,
    )
    await db.rollback()

    async def current():
        await assert_execution_current(db)
        status = await result(db, data.owner, event)
        if (status.subject, status.version, status.edition, status.window) != (
            data.subject,
            data.version,
            data.edition,
            data.window,
        ):
            raise DeliveryPending("notice_origin")
        if not await db.scalar(
            text("""
            SELECT 1 FROM auth_user WHERE subject=:owner AND issuer=:issuer
             AND organization=:org AND surface='web' AND active
        """),
            dict(owner=data.owner, issuer=data.issuer, org=data.organization),
        ):
            raise DeliveryPending("owner_unverified")
        newer = await db.scalar(
            text("""
           SELECT 1 FROM supply_notice WHERE source=:source AND subject=:subject
             AND version>:version AND window_id IS NOT DISTINCT FROM :window
        """),
            dict(
                source=data.source,
                subject=data.subject,
                version=data.version,
                window=data.window,
            ),
        )
        await db.rollback()
        return not newer and status.subscription not in (
            "cancelled",
            "disabled",
            "expired",
            "changed",
        )

    ack = await send(data, current)
    await db.execute(
        text("""
      UPDATE supply_notice SET state=:state,confirmed_at=clock_timestamp()
       WHERE event=:event AND state='queued'
    """),
        dict(event=event, state=ack.state if ack else "superseded"),
    )
