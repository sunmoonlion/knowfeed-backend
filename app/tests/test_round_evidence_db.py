"""Transmission is independent of notice delivery and never repeats an unknown send."""

import asyncio
from dataclasses import replace
from datetime import timedelta

import httpx
import pytest
from sqlalchemy.exc import DBAPIError
from test_drop_security_line_db import _run
from test_durable_delivery_db import ROOT, sql
from test_durable_delivery_db import db as db
from test_supply_subscriptions_db import Subs
from test_supply_user_data_contract import Token

from app.domain.original_evidence import Observation
from app.domain.processing_order import RoundDelivery
from app.infrastructure.external.knowbase_supply import HttpKnowbase
from app.infrastructure.messaging import round_delivery
from app.infrastructure.messaging.delivery_handlers import get_delivery_handlers
from app.infrastructure.messaging.durable_tasks import DurableTasks
from app.infrastructure.repositories.round_evidence import TOPIC


async def start(db, limit=2):
    s = Subs(db)
    await s.create(monthly_cap=limit)
    s.w.clock.now += timedelta(days=1)
    for number in (1, 2):
        s.catalog.add(number, s.today)
    moment = s.w.clock.now
    proof = Observation(
        source="original",
        record="sequence",
        revision=1,
        purposes=("test",),
        proof="history",
        changes=("release",),
        checked=moment,
        through=moment,
        since=moment,
        disclosed=moment,
        effective=moment,
        initial=True,
    )
    s.catalog.notices[0] = replace(s.catalog.notices[0], observation=proof)
    assert (await s.service.tick())["started"] == 1
    assert await s.run_all() == ["done"]
    assert (await s.service.tick())["finished"] == 1
    assert await sql(db, "SELECT count(*) FROM supply_round_evidence") == 0
    return s, proof


async def test_over_limit_round_has_no_delivery_authority(db):
    s, _ = await start(db, 1)
    assert await s.run_all() == ["done"]
    assert await sql(db, "SELECT count(*) FROM supply_round_evidence") == 0
    assert not await sql(
        db, "SELECT id FROM outbox_message WHERE topic=:topic", topic=TOPIC
    )


async def test_complete_original_round_can_only_be_sent_once(db, monkeypatch):
    s, proof = await start(db)
    await sql(db, "UPDATE supply_channel SET max_running=2 WHERE id='cninfo'")
    jobs = await s.w.dispatch()
    assert len(jobs) == 2
    assert await asyncio.gather(*(s.w.runner.run(job) for job in jobs)) == [
        "done",
        "done",
    ]
    assert any(x["origin"].observation == proof for x in s.w.knowbase.delivered)
    message = await sql(
        db, "SELECT id FROM outbox_message WHERE topic=:topic", topic=TOPIC
    )
    assert message
    delivery = RoundDelivery.model_validate(
        await sql(db, "SELECT proof FROM supply_round_evidence")
    )
    assert len(delivery.members) == 2 and delivery.expected == 2
    assert {m.member for m in delivery.members} == set(
        await sql(db, "SELECT array_agg(id) FROM supply_demand_item")
    )
    calls = []
    ack = dict(event=str(delivery.event), digest=delivery.digest())

    def exchange(request):
        assert request.url.path.endswith("/rounds/" + str(delivery.event))
        calls.append(request.method)
        if request.method == "POST":
            assert RoundDelivery.model_validate_json(request.content) == delivery
            raise httpx.ReadTimeout("response lost")
        return httpx.Response(
            200,
            json=ack if len(calls) > 2 else None,
            content=b"null" if len(calls) == 2 else None,
        )

    client = HttpKnowbase(
        "https://knowbase.invalid", Token(), 3, transport=httpx.MockTransport(exchange)
    )
    monkeypatch.setattr(round_delivery, "get_knowbase_supply", lambda: client)
    worker = DurableTasks(db, handlers=get_delivery_handlers())
    with pytest.raises(RuntimeError, match="round_receipt_unknown"):
        await worker.consume(message)
    assert await sql(
        db,
        "SELECT issued_at IS NOT NULL AND accepted_at IS NULL FROM supply_round_evidence",
    )
    with pytest.raises(RuntimeError, match="round_receipt_unverified"):
        await worker.consume(message)
    assert sorted(
        await asyncio.gather(*(worker.consume(message) for _ in range(2)))
    ) == [False, True]
    assert not await worker.consume(message)
    assert calls == ["POST", "GET", "GET"]
    migration = next((ROOT / "alembic/versions").glob("*_0039_round_evidence.py"))
    with pytest.raises(DBAPIError, match="preserve subscription deliveries"):
        async with db() as session, session.begin():
            await (await session.connection()).run_sync(_run, [migration], "downgrade")
    assert (
        RoundDelivery.model_validate(
            await sql(db, "SELECT proof FROM supply_round_evidence")
        )
        == delivery
    )
    assert await sql(db, "SELECT accepted_at IS NOT NULL FROM supply_round_evidence")
    assert await sql(db, "SELECT count(*) FROM supply_demand") == 1
    assert await sql(db, "SELECT count(*) FROM supply_demand_item") == 2


@pytest.mark.parametrize(
    ("other", "conflict", "expected"),
    [("another", False, 2), ("cninfo", False, 1), ("cninfo", True, 0)],
)
async def test_member_key_uses_channel_and_discovery_id(db, other, conflict, expected):
    s = Subs(db)
    sub = await s.create(subjects=("000858.SZ", "600519.SH"))
    assert (await s.service.tick())["started"] == 1
    assert await s.run_all() == ["done", "done"]
    s.catalog.add(1, s.today)
    for target, channel in zip(sorted(sub.channels), ("cninfo", other), strict=True):
        await sql(
            db,
            """UPDATE supply_subscription
               SET channels=channels || jsonb_build_object(CAST(:target AS text),CAST(:id AS text))""",
            target=target,
            id=channel,
        )
        doc = replace(s.catalog.notices[0], channel_id=channel)
        raw = dict(
            doc.as_dict(), subject=target.split("|")[0] if conflict else "000858.SZ"
        )
        await s.repo.save_watch(
            channel, target, [(doc.channel_doc_id, raw, s.today)], {}, s.w.clock.now
        )
    assert (await s.service.tick())["finished"] == 1
    assert await sql(db, "SELECT count(*) FROM supply_demand_item") == expected
    assert (
        await sql(db, "SELECT count(*) FROM supply_job WHERE kind='fetch'") == expected
    )
    assert (
        await sql(
            db,
            """SELECT count(*) FROM supply_subscription_take t
           JOIN supply_demand_item i ON i.id=t.member AND i.channel_id=t.channel_id
           WHERE t.status='taken'""",
        )
        == expected
    )
    assert await sql(
        db,
        "SELECT found=:f AND taken=:n AND (note IS NOT NULL)=:c FROM supply_subscription_round",
        f=expected + int(conflict),
        n=expected,
        c=conflict,
    )
    if conflict:
        assert not await sql(db, "SELECT count(*) FROM supply_subscription_take")
        assert not await sql(db, "SELECT count(*) FROM supply_round_evidence")


@pytest.mark.parametrize(
    ("status", "code", "refusal"),
    [
        (404, "subscription_not_found", "subscription_not_found"),
        (404, "delivery_not_found", "delivery_not_found"),
        (409, "round_changed", "round_changed"),
        (409, "outside_subscription", "outside_subscription"),
        (409, "original_unknown", None),
        (302, "", None),
        (404, "", None),
        (503, "unavailable", None),
    ],
)
async def test_only_a_definite_initial_refusal_ends_delivery(
    db, monkeypatch, status, code, refusal
):
    s, _ = await start(db)
    await s.run_all()
    message = await sql(
        db, "SELECT id FROM outbox_message WHERE topic=:topic", topic=TOPIC
    )
    assert message
    calls = []

    def exchange(request):
        calls.append(request.method)
        if request.method == "GET":
            return httpx.Response(404, json={"code": "delivery_not_found"})
        return httpx.Response(status, json={"code": code})

    client = HttpKnowbase(
        "https://knowbase.invalid", Token(), 3, transport=httpx.MockTransport(exchange)
    )
    monkeypatch.setattr(round_delivery, "get_knowbase_supply", lambda: client)
    worker = DurableTasks(db, handlers=get_delivery_handlers())
    if refusal:
        assert await worker.consume(message)
        assert not await worker.consume(message)
        assert calls == ["POST"]
    else:
        for _ in range(2):
            with pytest.raises(RuntimeError, match="round_receipt_pending"):
                await worker.consume(message)
        assert calls == ["POST", "GET"]
    assert await sql(db, "SELECT refusal FROM supply_round_evidence") == refusal
    assert await sql(
        db,
        "SELECT issued_at IS NOT NULL AND accepted_at IS NULL FROM supply_round_evidence",
    )
