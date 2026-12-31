"""Reconcile an intake return against the retained delivery, never another purchase."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.application.dto.data_desk import SourceReview
from app.application.errors.exceptions import NotFoundError
from app.application.supply.fulfilment import awaiting_reading, settle
from app.application.supply.original_evidence import handoff_id
from app.domain.processing_order import ReadingResult, SourceReturn
from app.domain.supply.models import SupplyError
from app.infrastructure.models.supply import SupplyDemandItem
from app.infrastructure.repositories.supply import CHECK_AFTER, _item
from app.infrastructure.repositories.supply_status import enqueue_status


async def save_readings(
    db: AsyncSession,
    row: SupplyDemandItem,
    materials: list[dict[str, object]],
    at: datetime,
) -> bool:
    status, reason, receipt = settle(_item(row), materials, row.receipt)
    if row.receipt == receipt and row.status == status and row.reason == reason:
        return False
    await db.execute(
        text("""
        INSERT INTO supply_reading_history(item_id,recorded_at,receipt)
        SELECT id,updated_at,receipt FROM supply_demand_item WHERE id=:id
    """),
        dict(id=row.id),
    )
    row.receipt = receipt
    row.status = status
    row.reason = reason
    row.reading_check_at = at + CHECK_AFTER if awaiting_reading(receipt) else None
    row.updated_at = at
    await db.flush()
    await enqueue_status(db, {row.demand_id}, at)
    return True


async def _locate(db: AsyncSession, request: SourceReturn) -> tuple[UUID, UUID] | None:
    # Time and channel narrow the search. Only the original job's exact handoff
    # and this reading's receipt can identify the attempt.
    rows = await db.execute(
        text("""
        SELECT d.id,d.channel_id,d.channel_doc_id,j.id AS job,a.id AS attempt
        FROM supply_original_delivery d
        JOIN supply_original o ON o.id=d.original_id AND o.sha256=:sha256
        JOIN supply_job j ON j.channel_id=d.channel_id AND j.kind='fetch'
        JOIN supply_attempt a ON a.job_id=j.id AND a.outcome='done'
           AND d.delivered_at BETWEEN a.started_at AND a.finished_at
        WHERE d.handoff=:handoff AND d.source_verified
          AND d.knowbase_material_id=:material_id AND d.knowbase_version_no=:version_no
          AND (EXISTS (
            SELECT FROM supply_reading r
             WHERE r.operation=:source AND r.handoff=d.handoff AND r.kind=:kind
               AND r.owner=d.owner_subject AND r.material_id=d.knowbase_material_id
               AND r.version_no=d.knowbase_version_no AND r.rule=:rule
               AND r.status IN ('failed','ready')
          ) OR EXISTS (
            SELECT FROM supply_job p WHERE p.id=:source AND p.kind='process'
              AND p.status IN ('done','failed')
              AND p.payload->>'handoff'=d.handoff::text
              AND p.payload->>'material_id'=d.knowbase_material_id
              AND p.payload->>'version_no'=d.knowbase_version_no::text
              AND p.payload->>'owner'=d.owner_subject
              AND p.payload->>'kind'=:kind AND p.payload->>'rule'=:rule
          ))
    """),
        {**request.model_dump(), "material_id": str(request.material_id)},
    )
    matches = [
        (r.id, r.attempt)
        for r in rows
        if handoff_id(str(r.job), r.channel_id, r.channel_doc_id) == request.handoff
    ]
    return matches[0] if len(matches) == 1 else None


async def _hold(db: AsyncSession, request: SourceReturn, at: datetime) -> None:
    part = dict(
        handoff=str(request.handoff),
        material_id=str(request.material_id),
        version_no=request.version_no,
        sha256=request.sha256,
        assessments={
            request.kind: dict(operation=str(request.source), rule=request.rule)
        },
    )
    rows = await db.scalars(
        select(SupplyDemandItem)
        .where(
            SupplyDemandItem.status.in_(("ready", "partial")),
            SupplyDemandItem.receipt.contains({"materials": [part]}),
        )
        .order_by(SupplyDemandItem.id)
        .with_for_update()
    )
    for row in rows:
        materials = []
        for original in row.receipt["materials"]:
            checks = original["assessments"]
            old = checks.get(request.kind, {})
            if (
                all(
                    part[k] == original.get(k)
                    for k in ("handoff", "material_id", "version_no", "sha256")
                )
                and old.get("operation") == str(request.source)
                and old.get("rule") == request.rule
                and old.get("state") != "withdrawn"
            ):
                review = ReadingResult(
                    state="review",
                    reason="source",
                    operation=request.source,
                    rule=request.rule,
                    rendition_no=old.get("rendition_no"),
                ).model_dump(mode="json", exclude_none=True, exclude_defaults=True)
                original = dict(original, assessments={**checks, request.kind: review})
            materials.append(original)
        await save_readings(db, row, materials, at)


async def receive(db: AsyncSession, requests: list[SourceReturn], at: datetime) -> None:
    for request in requests:
        args = dict(
            seq=request.sequence,
            op=request.operation,
            request=request.model_dump_json(),
        )
        stored = await db.scalar(
            text("""
            INSERT INTO supply_return(sequence,operation,request)
            VALUES (:seq,:op,CAST(:request AS jsonb))
            ON CONFLICT DO NOTHING RETURNING id
        """),
            args,
        )
        if not stored and not await db.scalar(
            text("""
            SELECT id FROM supply_return WHERE sequence=:seq AND operation=:op
              AND request=CAST(:request AS jsonb)
        """),
            args,
        ):
            raise SupplyError(409, "original_changed", "Check the return number")
    rows = await db.execute(
        text("""
        SELECT id,request FROM supply_return
         WHERE attempt IS NULL AND (checked_at IS NULL OR checked_at<=:before)
         ORDER BY checked_at NULLS FIRST,sequence LIMIT 50 FOR UPDATE SKIP LOCKED
    """),
        dict(before=at - CHECK_AFTER),
    )
    for row in rows:
        request = SourceReturn.model_validate(row.request)
        matched = await _locate(db, request)
        await db.execute(
            text("""
           UPDATE supply_return SET checked_at=:at,delivery=:delivery,attempt=:attempt
            WHERE id=:id
        """),
            dict(
                id=row.id,
                at=at,
                delivery=matched[0] if matched else None,
                attempt=matched[1] if matched else None,
            ),
        )
        if not matched:
            continue
        await db.execute(
            text("""
            WITH received AS (
              INSERT INTO data_case(source_id,source_state,received_at)
              VALUES (:id,'source_return',:at) RETURNING id,revision,duty
            ) INSERT INTO data_case_event(case_id,revision,duty,kind)
                SELECT id,revision,duty,'received' FROM received
        """),
            dict(id=row.id, at=at),
        )
        await _hold(db, request, at)


async def review(db: AsyncSession, case: UUID, actor: UUID) -> SourceReview:
    """Only an active assignee can inspect the exact retained fetch attempt."""
    entry = (
        (
            await db.execute(
                text("""
        SELECT r.request,r.delivery,a.job_id AS job,r.attempt,
               d.channel_id AS channel,d.channel_doc_id AS document,
               a.started_at AS started,a.finished_at AS finished
          FROM data_case c JOIN auth_user u ON u.id=c.assignee
          JOIN supply_return r ON r.id=c.source_id
          JOIN supply_original_delivery d ON d.id=r.delivery
          JOIN supply_attempt a ON a.id=r.attempt
         WHERE c.id=:case AND c.assignee=:actor AND c.closed_at IS NULL
           AND c.assigned_epoch=u.session_epoch AND u.active AND u.surface='admin'
           AND u.organization='sunmoon-staff' AND c.source_state='source_return'
         FOR SHARE OF u,d,a
    """),
                dict(case=case, actor=actor),
            )
        )
        .mappings()
        .one_or_none()
    )
    if not entry or not entry["finished"]:
        raise NotFoundError()
    proof = SourceReview.model_validate(entry)
    if await _locate(db, proof.request) != (proof.delivery, proof.attempt):
        raise NotFoundError()
    return proof
