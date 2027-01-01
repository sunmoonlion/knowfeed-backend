"""处理留存到期的供给副本。已发出删除的对象版本只核对存续。"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime

from app.application.ports.supply import ObjectStore, RetentionRepository

log = logging.getLogger(__name__)
BATCH = 200


class OriginalRetention:
    def __init__(
        self,
        repo: RetentionRepository,
        objects: ObjectStore,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.repo = repo
        self.objects = objects
        self.now = clock

    async def purge_due(self, limit: int = BATCH) -> int:
        """删到期原件的内容；回删了几份。"""
        purged = 0
        for original_id in await self.repo.due_originals(self.now(), limit):
            try:
                if await self.repo.purge_if_due(original_id, self.now(), self.objects):
                    purged += 1
            except Exception as exc:  # 每份独立核查
                log.warning(
                    "supply_original_purge_failed original=%s error=%s",
                    original_id,
                    type(exc).__name__,
                )
        return purged
