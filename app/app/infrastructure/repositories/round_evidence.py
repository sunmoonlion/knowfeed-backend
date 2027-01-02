"""Freeze the member set and each confirmed original before publishing a round."""

from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.processing_order import DeliveredMember, RoundDelivery
from app.infrastructure.messaging.durable_tasks import enqueue_task

TOPIC = "knowfeed.supply.round-evidence.v1"


async def prepare(db: AsyncSession, event: UUID) -> None:
    notice = (
        await db.execute(
            text("""
      SELECT n.subject,n.owner_subject,n.version,n.window_id,n.edition,
             w.demand_id,w.found
      FROM supply_notice n
      JOIN supply_subscription_round w ON w.id=n.window_id
        AND w.edition=n.edition AND w.subscription_id=n.subject
      JOIN supply_demand d ON d.id=w.demand_id AND d.owner_subject=n.owner_subject
      WHERE n.event=:event AND w.finished_at IS NOT NULL
        AND w.found=w.taken AND w.taken>0 AND w.over_cap=0 AND w.note IS NULL
        AND d.proposer='subscription'
        AND d.confirmation_id='subscription:'||n.subject::text||'@'||n.edition::text
    """),
            dict(event=event),
        )
    ).one_or_none()
    if not notice:
        return
    rows = (
        await db.execute(
            text("""
        SELECT i.id,i.confirmation_item,i.status,i.receipt,t.member,
               t.entry->>'channel_doc_id' AS document
        FROM supply_demand_item i LEFT JOIN supply_subscription_take t
          ON i.id=t.member AND t.round_id=:window AND t.subscription_id=:subscription
             AND t.status='taken' AND t.channel_id=i.channel_id
        WHERE i.demand_id=:demand ORDER BY i.id
    """),
            dict(
                window=notice.window_id,
                subscription=notice.subject,
                demand=notice.demand_id,
            ),
        )
    ).all()
    if len(rows) != notice.found:
        return
    members = []
    for row in rows:
        parts = row.receipt.get("materials")
        if (
            not row.member
            or row.status != "ready"
            or not isinstance(parts, list)
            or len(parts) != 1
            or not isinstance(parts[0], dict)
            or not row.document
            or parts[0].get("channel_doc_id") != row.document
        ):
            return
        part = parts[0]
        try:
            members.append(
                DeliveredMember.model_validate(
                    dict(
                        member=row.id,
                        line=row.confirmation_item,
                        handoff=part.get("handoff"),
                        material_id=part.get("material_id"),
                        version_no=part.get("version_no"),
                        sha256=part.get("sha256"),
                    )
                )
            )
        except ValidationError:
            # Incomplete historical receipts give no authority to assert a delivery.
            return
    proof = RoundDelivery(
        event=event,
        subject=notice.owner_subject,
        subscription=notice.subject,
        consent_revision=notice.edition,
        number=notice.window_id,
        delivery_revision=notice.version,
        demand=notice.demand_id,
        expected=notice.found,
        members=tuple(members),
    )
    await db.execute(
        text("""
        INSERT INTO supply_round_evidence(event,proof)
        VALUES(:event,CAST(:proof AS jsonb))
    """),
        dict(event=event, proof=proof.model_dump_json()),
    )
    await enqueue_task(
        db,
        topic=TOPIC,
        key=str(proof.number),
        payload={"event": str(event)},
        deduplication_key=f"round-evidence:{event}",
    )
