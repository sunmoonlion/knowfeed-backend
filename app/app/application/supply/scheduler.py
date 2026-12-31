"""调度（SDD 0045 第 3.3 节、第七节块 5）：按渠道排队、四档、按用户轮流、限速、日上限。

- `Scheduler.dispatch`：beat 每几秒排一轮（`tasks/supply_upkeep.py`）。每条渠道一条队列，
  按登记的「同时最多跑几个」补满；先排靠前的档，同档按用户轮流；今天份数用完的渠道这一轮
  不排。本人上传或质检补做的加工排在加工队列，同时最多跑 `process_slots` 个。规矩在
  `domain/supply/schedule.py`。
- `ChannelLimiter.acquire`：插件每问一次渠道之前要一个名额（`infrastructure/supply/
  adapters.py` 的 `LimitedHttp`）。每分钟几次按渠道登记的限速、也按出站地址的全局限速
  （生产出站是家庭宽带，所有渠道挤同一个地址）；每取回一份算一份，按渠道的日上限。等
  半分钟以内就能问的原地等；更久的（日上限用完）抛 `ChannelDeferred`，作业放回队列。
  这取代了旧通用采集「按来源准入锁、不等就拒」的做法（0045 第 3.3 节）。
- `ProcessingIntake.pull` 按资料版、读法、规则和原号建加工任务。部分交付只查原交接。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

from app.application.ports.supply import Knowbase, ReadingCheck, ScheduleRepository
from app.application.supply.fulfilment import assess, received
from app.domain.supply.models import Channel
from app.domain.supply.schedule import (
    INLINE_WAIT_SECONDS,
    ChannelDeferred,
    next_day,
)

log = logging.getLogger(__name__)

PENDING_BATCH = 50
REQUEST_LOG_DAYS = 2


class Scheduler:
    def __init__(
        self,
        repo: ScheduleRepository,
        *,
        process_slots: int,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.repo = repo
        self.process_slots = process_slots
        self.now = clock

    async def dispatch(self) -> list[str]:
        return await self.repo.dispatch(self.now(), process_slots=self.process_slots)

    async def prune(self) -> int:
        """限速只看近一分钟与今天：两天前的取数记录删掉。"""
        return await self.repo.prune_requests(
            self.now() - timedelta(days=REQUEST_LOG_DAYS)
        )


class ChannelLimiter:
    def __init__(
        self,
        repo: ScheduleRepository,
        *,
        global_rate: int,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        inline_wait: float = INLINE_WAIT_SECONDS,
    ) -> None:
        self.repo = repo
        self.global_rate = global_rate
        self.now = clock
        self.sleep = sleep
        self.inline_wait = inline_wait

    async def acquire(
        self, channel: Channel, *, fetch: bool, continuing_query: bool = False
    ) -> None:
        """要一个问渠道的名额；`fetch` 是这次要取回一份（算日上限）。"""
        query_deadline = (
            self.now() + timedelta(seconds=60) if continuing_query else None
        )
        while True:
            now = self.now()
            later = await self.repo.take(
                channel.id,
                fetch=fetch,
                rate_per_minute=channel.rate_per_minute,
                daily_cap=channel.daily_cap,
                global_rate=self.global_rate,
                now=now,
            )
            if later is None:
                return
            wait = (later - now).total_seconds()
            if query_deadline is not None:
                defer = later > query_deadline or later >= next_day(now)
            else:
                defer = wait > self.inline_wait
            if defer:
                reason = (
                    "channel_daily_cap" if later >= next_day(now) else "rate_limited"
                )
                raise ChannelDeferred(later, reason)
            await self.sleep(wait)


class ProcessingIntake:
    def __init__(
        self,
        knowbase: Knowbase,
        repo: ScheduleRepository,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.knowbase = knowbase
        self.repo = repo
        self.now = clock

    async def _check(self, check: ReadingCheck) -> None:
        item = check.item
        parts = item.receipt.get("materials")
        if not isinstance(parts, list) or not parts:
            return
        verified = []
        for part in parts:
            if not isinstance(part, dict) or not part.get("handoff"):
                return
            evidence = await assess(self.knowbase, check.owner, item, part)
            verified.append(received(part, evidence))
        await self.repo.save_check(check, self.now(), verified)

    async def pull(self) -> int:
        """领一批待加工的，建加工作业；回新建了几个。"""
        pending = await self.knowbase.pending_processing(PENDING_BATCH)
        made = await self.repo.add_process_jobs(pending, self.now())
        if made:
            log.info("supply_processing_pulled pending=%s made=%s", len(pending), made)
        after = await self.repo.return_cursor()
        requests = await self.knowbase.source_returns(after, PENDING_BATCH)
        await self.repo.receive_returns(requests, self.now())
        due = await self.repo.reading_checks(self.now(), 8)
        await asyncio.gather(*(self._check(check) for check in due))
        return made
