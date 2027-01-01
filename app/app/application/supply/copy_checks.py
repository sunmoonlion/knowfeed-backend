"""Report only observed supply lifetimes. An uncertain POST is never reissued."""

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from app.application.ports.supply import CopyDesk, CopyLedger, ObjectStore

log = logging.getLogger(__name__)


@dataclass
class CopyChecks:
    ledger: CopyLedger
    desk: CopyDesk
    storage: ObjectStore
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)

    async def check(self, limit: int = 50) -> int:
        confirmed = 0
        for proof in await self.ledger.unknown(self.clock(), limit):
            try:
                if await self.desk.copy_receipt(proof.check.operation) == proof:
                    await self.ledger.confirm(proof, self.clock())
                    confirmed += 1
            except Exception as exc:
                log.warning(
                    "copy_receipt_unknown operation=%s error=%s",
                    proof.check.operation,
                    type(exc).__name__,
                )
        after = UUID(int=0)
        while True:
            pending = await self.desk.pending_copies(after, limit)
            for check in pending:
                if check.operation <= after:
                    raise ValueError("unordered copy checks")
                after = check.operation
                try:
                    result = await self.ledger.prepare(
                        check, self.storage, self.clock()
                    )
                    if result and await self.desk.send_copy(result) == result:
                        await self.ledger.confirm(result, self.clock())
                        confirmed += 1
                except Exception as exc:
                    log.warning(
                        "copy_check_pending operation=%s error=%s",
                        after,
                        type(exc).__name__,
                    )
            if len(pending) < limit:
                return confirmed
