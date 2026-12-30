from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

from test_durable_delivery_db import db as db
from test_supply_subscriptions_db import Subs

from app.infrastructure.repositories import subscription_index as index


async def test_check_only_matching_revision_and_do_not_dispatch(db, monkeypatch):
    subs = Subs(db)
    row = await subs.create(ends_on=subs.today + timedelta(days=7))
    monkeypatch.setattr(index, "today_of", lambda _now: subs.today)
    check = AsyncMock(return_value=row.scope())
    monkeypatch.setattr(
        index, "get_knowbase_supply", lambda: SimpleNamespace(check_subscription=check)
    )
    pin = UUID(row.id)
    async with db() as s:
        assert not (await index.read_subscriptions(s, "other", None, 1, pin)).items
        assert not check.await_count
        [active] = (await index.read_subscriptions(s, "alice", "active", 5, None)).items
        assert "000858.SZ" in active.name and row.purpose in active.name
        check.assert_awaited_once_with(row.id, row.revision, "alice")
        assert active.item_id == pin and active.latest is None
        assert (
            await index.read_subscriptions(s, "alice", "expiring", 1, pin)
        ).items == [active]
        check.return_value = dict(row.scope(), subjects=["other"])
        [mismatch] = (await index.read_subscriptions(s, "alice", None, 1, pin)).items
        assert mismatch.state == "unverified" and mismatch.next_at is None
        check.return_value = None
        [missing] = (
            await index.read_subscriptions(s, "alice", "attention", 1, None)
        ).items
        assert missing.state == "permission" and missing.revision != active.revision
        check.side_effect = TimeoutError()
        [unverified] = (await index.read_subscriptions(s, "alice", None, 1, pin)).items
        assert unverified.state == "unverified"
        assert not (
            await index.read_subscriptions(s, "alice", "history", 5, None)
        ).items
        assert not (await index.read_subscriptions(s, "alice", "active", 5, None)).items
    assert await subs.repo.get(row.id) == row
    assert await subs.repo.rounds(row.id, 10) == []
    await subs.service.cancel("user-token", "alice", row.id)
    async with db() as s:
        [ended] = (await index.read_subscriptions(s, "alice", "history", 1, None)).items
        assert ended.state == "cancelled" and ended.next_at is None


async def test_future_order_rechecks_permission_before_showing_next_window(
    db, monkeypatch
):
    subs = Subs(db)
    row = await subs.create(starts_on=subs.today + timedelta(days=2))
    monkeypatch.setattr(index, "today_of", lambda _now: subs.today)
    check = AsyncMock(return_value=None)
    monkeypatch.setattr(
        index, "get_knowbase_supply", lambda: SimpleNamespace(check_subscription=check)
    )
    pin = UUID(row.id)
    async with db() as s:
        [missing] = (
            await index.read_subscriptions(s, "alice", "attention", 1, None)
        ).items
        assert missing.state == "permission" and missing.next_at is None
        check.assert_awaited_once_with(row.id, row.revision, "alice")
        check.side_effect = TimeoutError()
        [unknown] = (await index.read_subscriptions(s, "alice", None, 1, pin)).items
        assert unknown.state == "unverified" and unknown.next_at is None
        check.side_effect = index.SupplyError(403, "subscription_not_started", "early")
        [future] = (await index.read_subscriptions(s, "alice", None, 1, pin)).items
        assert future.state == "scheduled" and future.next_at is not None
        assert future.next_at == row.next_check_at
        assert future.revision not in {missing.revision, unknown.revision}
        assert not (await index.read_subscriptions(s, "alice", "active", 1, None)).items
        check.side_effect = index.SupplyError(403, "service_scope_denied", "denied")
        [denied] = (await index.read_subscriptions(s, "alice", None, 1, pin)).items
        assert denied.state == "unverified" and denied.next_at is None
        check.side_effect = None
        check.return_value = dict(row.scope(), subjects=["other"])
        [mismatch] = (await index.read_subscriptions(s, "alice", None, 1, pin)).items
        assert mismatch.state == "unverified" and mismatch.next_at is None
        check.return_value = row.scope()
        [pending] = (await index.read_subscriptions(s, "alice", None, 1, pin)).items
        assert pending == future
        check.return_value = {"status": "expired"}
        [expired] = (await index.read_subscriptions(s, "alice", None, 1, pin)).items
        assert expired.state == "permission" and expired.next_at is None
        monkeypatch.setattr(index, "today_of", lambda _now: row.starts_on)
        check.side_effect = index.SupplyError(403, "subscription_not_started", "early")
        [disputed] = (await index.read_subscriptions(s, "alice", None, 1, pin)).items
        assert disputed.state == "unverified" and disputed.next_at is None
    assert await subs.repo.get(row.id) == row
    assert await subs.repo.rounds(row.id, 10) == []


def test_website_summary_never_includes_path_or_query():
    row = index.Order(
        by="url", urls=["https://example.org/private?link=secret"], purpose="Website"
    )
    assert index._name(row) == "example.org · Website"
