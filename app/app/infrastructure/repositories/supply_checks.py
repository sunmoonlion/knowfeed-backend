"""Keep delivery, object generation and disposition tied to one operation."""

import hashlib
from datetime import datetime
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.application.ports.supply import ObjectStore
from app.domain.processing_order import CopyCheck, CopyReceipt
from app.infrastructure.models.supply import SupplyOriginal as Copy
from app.infrastructure.models.supply import SupplyOriginalDelivery as Delivery


class SqlCopyChecks:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]):
        self.sessions = sessions

    async def prepare(
        self, check: CopyCheck, store: ObjectStore, now: datetime
    ) -> CopyReceipt | None:
        if check.origin_revision != str(check.handoff) or check.requested > now:
            return None
        async with self.sessions.begin() as db:
            if await db.scalar(
                text("SELECT 1 FROM supply_copy_receipt WHERE operation=:op"),
                dict(op=check.operation),
            ):
                return None
            pair = (
                await db.execute(
                    select(Delivery, Copy)
                    .join(Copy, Copy.id == Delivery.original_id)
                    .where(
                        Delivery.zone == "collected",
                        Delivery.source_verified.is_(True),
                        Delivery.handoff == check.handoff,
                        Delivery.owner_subject == check.owner,
                        Delivery.knowbase_material_id == str(check.material_id),
                        Delivery.knowbase_version_no == check.version_no,
                        Copy.sha256 == check.digest,
                    )
                    .with_for_update()
                )
            ).one_or_none()
            if not pair:
                return None
            delivery, copy = pair
            retirement = copy.retirement
            if retirement is None:
                if not copy.purge_after or copy.purge_after <= now or copy.purged_at:
                    return None
                data = await store.get(copy.object_key)
                if (
                    len(data) != copy.size_bytes
                    or hashlib.sha256(data).hexdigest() != copy.sha256
                ):
                    return None
            elif (
                not copy.purged_at
                or retirement.get("remaining") != []
                or not (retirement.get("issued") or retirement.get("prior"))
                or await store.versions(copy.object_key, copy.sha256, copy.size_bytes)
            ):
                return None
            proof = CopyReceipt(
                check=check,
                delivery=delivery.id,
                generation=copy.id,
                observed=now,
                state="cleared" if retirement else "retained",
                retirement=UUID(retirement["operation"]) if retirement else None,
                keep_until=None if retirement else copy.purge_after,
            )
            inserted = await db.scalar(
                text("""
                INSERT INTO supply_copy_receipt(operation, delivery, proof, checked)
                VALUES(:op,:delivery,CAST(:proof AS jsonb),:now)
                ON CONFLICT DO NOTHING RETURNING operation
            """),
                dict(
                    op=check.operation,
                    delivery=delivery.id,
                    proof=proof.model_dump_json(),
                    now=now,
                ),
            )
            return proof if inserted else None

    async def unknown(self, now: datetime, limit: int) -> list[CopyReceipt]:
        async with self.sessions.begin() as db:
            rows = await db.scalars(
                text("""
              WITH todo AS (
                SELECT operation FROM supply_copy_receipt
                 WHERE confirmed IS NULL AND checked<:now
                 ORDER BY checked,operation LIMIT :limit FOR UPDATE SKIP LOCKED
              )
              UPDATE supply_copy_receipt SET checked=:now
               WHERE operation IN (SELECT operation FROM todo) RETURNING proof
            """),
                dict(limit=limit, now=now),
            )
            return [CopyReceipt.model_validate(p) for p in rows]

    async def confirm(self, proof: CopyReceipt, now: datetime) -> None:
        async with self.sessions.begin() as db:
            await db.execute(
                text("""
              UPDATE supply_copy_receipt SET confirmed=:now,checked=:now
               WHERE operation=:op AND proof=CAST(:proof AS jsonb) AND confirmed IS NULL
            """),
                dict(op=proof.check.operation, proof=proof.model_dump_json(), now=now),
            )
