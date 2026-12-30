"""Join the current subscription to its last round and exact library permission."""

import asyncio
from datetime import UTC, date, datetime, time, timedelta
from hashlib import sha256
from uuid import UUID

import httpx
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.application.dto.center_subscriptions import (
    Subscription,
    SubscriptionPage,
    View,
)
from app.application.supply.subscriptions import today_of
from app.domain.supply.catalog import site_of
from app.domain.supply.models import SupplyError
from app.domain.supply.quota import BEIJING
from app.domain.supply.subscription import LIVE
from app.infrastructure.external.knowbase_supply import get_knowbase_supply
from app.infrastructure.models.supply import SupplySubscription as Order
from app.infrastructure.models.supply import SupplySubscriptionRound as Round
from app.infrastructure.repositories.supply_subscription import _subscription


async def _status(row: Order, today: date, gate: asyncio.Semaphore) -> str:
    if row.status not in LIVE:
        return row.status
    if row.ends_on < today:
        return "expired"
    upcoming = today < row.starts_on
    state = "scheduled" if upcoming and row.status == "active" else row.status
    try:
        async with gate, asyncio.timeout(2):
            receipt = await get_knowbase_supply().check_subscription(
                str(row.id), row.revision, row.owner_subject
            )
    except SupplyError as exc:
        # KnowBase checks the exact permission before reporting its start date.
        if upcoming and exc.status == 403 and exc.code == "subscription_not_started":
            return state
        return "unverified"
    except (RuntimeError, TimeoutError, httpx.HTTPError, OSError):
        return "unverified"
    if receipt is None or receipt.get("status") == "expired":
        # A withdrawn permission is not proof of cancellation of the subscription.
        return "permission"
    if any(receipt.get(k) != v for k, v in _subscription(row).scope().items()):
        return "unverified"
    return state


def _name(row: Order) -> str:
    if row.by == "topic":
        target = row.topic or ""
    elif row.by == "url":
        target = "、".join(dict.fromkeys(site_of(url) for url in row.urls))
    else:
        target = "、".join(row.subjects)
    if not target or target == row.purpose:
        return row.purpose
    label = target if len(target) <= 108 else target[:107] + "…"
    name = label + " · " + row.purpose
    return name if len(name) <= 200 else name[:199] + "…"


def _summary(row: Order, last: Round | None, state: str) -> Subscription:
    recent = None
    if last:
        if last.finished_at is None:
            recent = "in_progress"
        elif last.over_cap:
            recent = "limited"
        else:
            recent = "finished"
    revision = sha256(
        repr(
            (
                row.id,
                row.revision,
                row.updated_at,
                row.round_id,
                row.status,
                state,
                row.next_check_at,
                row.last_checked_at,
                row.starts_on,
                row.ends_on,
                row.purpose,
                row.by,
                _name(row),
                row.every_hours,
                last.id if last else None,
                last.finished_at if last else None,
                recent,
            )
        ).encode()
    ).hexdigest()
    return Subscription.model_validate(
        dict(
            item_id=row.id,
            project_id=None,
            revision=revision,
            name=_name(row),
            version=row.revision,
            kind=row.by,
            state=state,
            next_at=row.next_check_at if state in ("active", "scheduled") else None,
            expires_at=datetime.combine(
                row.ends_on + timedelta(days=1), time.min, tzinfo=BEIJING
            ),
            latest_at=(last.finished_at or last.started_at) if last else None,
            latest=recent,
            interval_hours=row.every_hours,
        )
    )


async def read_subscriptions(
    session: AsyncSession, actor: str, view: View | None, limit: int, start: UUID | None
) -> SubscriptionPage:
    today = today_of(datetime.now(UTC))
    query = select(Order).where(Order.owner_subject == actor)
    if view is None:
        query = query.where(Order.id == start)
    elif view == "history":
        query = query.where(
            or_(
                Order.status.in_(("cancelled", "expired")),
                and_(Order.status.in_(LIVE), Order.ends_on < today),
            )
        )
        # Closed orders have no next window. Page before loading round history.
        if start:
            query = query.where(Order.id >= start)
        query = query.order_by(Order.id).limit(limit)
    else:
        query = query.where(
            or_(
                Order.status == "disabled",
                and_(Order.status.in_(LIVE), Order.ends_on >= today),
            )
        )
    rows = list((await session.scalars(query)).all())
    if not rows:
        return SubscriptionPage(items=[])
    recent = await session.scalars(
        select(Round)
        .where(Round.subscription_id.in_([r.id for r in rows]))
        .distinct(Round.subscription_id)
        .order_by(Round.subscription_id, Round.started_at.desc(), Round.id.desc())
    )
    latest = {r.subscription_id: r for r in recent}
    gate = asyncio.Semaphore(6)
    states = await asyncio.gather(*(_status(row, today, gate) for row in rows))
    items = []
    for row, state in zip(rows, states, strict=True):
        if view == "active" and state != "active":
            continue
        if view == "expiring" and (
            state != "active" or not _subscription(row).renew_due(today)
        ):
            continue
        if view == "attention" and state == "active":
            continue
        items.append(_summary(row, latest.get(row.id), state))
    items.sort(key=lambda i: (i.next_at is None, i.next_at, i.item_id))
    first = (
        0
        if not start
        else next((n for n, r in enumerate(items) if r.item_id == start), len(items))
    )
    return SubscriptionPage(items=items[first : first + limit])
