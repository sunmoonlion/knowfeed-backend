"""Fence old supply bytes before issuing a single delete for each stored version."""

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.application.ports.supply import ObjectStore
from app.infrastructure.models.supply import SupplyOriginal as Copy


class SqlRetention:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]):
        self.sessions = sessions

    async def due_originals(self, now: datetime, limit: int) -> list[str]:
        async with self.sessions() as db:
            rows = await db.scalars(
                select(Copy.id)
                .where(
                    Copy.purged_at.is_(None),
                    or_(Copy.purge_after <= now, Copy.retirement.is_not(None)),
                )
                .order_by(
                    Copy.retirement["checked"].astext.nulls_first(),
                    Copy.purge_after,
                    Copy.id,
                )
                .limit(limit)
            )
            return [str(row) for row in rows]

    async def purge_if_due(
        self, original_id: str, at: datetime, store: ObjectStore
    ) -> bool:
        for _ in range(32):
            async with self.sessions.begin() as db:
                row = await db.get(Copy, UUID(original_id), with_for_update=True)
                if not row or row.purged_at:
                    return False
                prior = row.retirement
                if not prior and (not row.purge_after or row.purge_after > at):
                    return False
                path = row.object_key
                current = await store.versions(path, row.sha256, row.size_bytes)
                proof = prior or dict(
                    operation=str(uuid4()),
                    started=at.isoformat(),
                    versions=current,
                    issued=[],
                )
                issued = proof["issued"]
                observed = {
                    **proof,
                    "checked": at.isoformat(),
                    "remaining": current,
                }
                row.retirement = observed
                if not current and (issued or proof.get("prior")):
                    row.purged_at = at
                    return True
                # Missing before the intent, a prior pending DELETE, a different
                # generation or an issued version that is still present all need proof.
                if (
                    not current
                    or proof.get("prior")
                    or set(current) - set(proof["versions"])
                    or set(current) & set(issued)
                ):
                    return False
                version = current[0]
                row.retirement = {**observed, "issued": [*issued, version]}
            await store.erase_version(path, version)
        return False
