"""A status callback to another app is not a receipt for the customer."""

import pytest
from sqlalchemy import text
from test_durable_delivery_db import db as db
from test_durable_delivery_db import sql
from test_supply_db import KEY, World, material_no
from test_supply_status_db import events

pytestmark = pytest.mark.asyncio
TOPIC = "knowfeed.supply.notice.v1"


async def notices(db):
    async with db() as s:
        return (
            (
                await s.execute(
                    text("""
            SELECT payload FROM outbox_message WHERE topic=:topic
            ORDER BY created_at
        """),
                    dict(topic=TOPIC),
                )
            )
            .scalars()
            .all()
        )


async def test_personal_shipment_does_not_reuse_status_payload(db):
    w = World(db)
    w.confirm("conf-1", "alice", KEY)
    demand, _, _ = await w.submit()
    assert not await notices(db)
    job = str(await sql(db, "SELECT id FROM supply_job"))
    assert await w.runner.run(job) == "done"
    assert len(await events(db)) == 1
    queued = await notices(db)
    assert len(queued) == 1
    assert list(queued[0]) == ["event"]
    assert queued[0]["event"] != (await events(db))[0]["event_id"]
    async with db() as s:
        row = (await s.execute(text("SELECT * FROM supply_notice"))).one()
        assert str(row.event) == queued[0]["event"]
        assert row.source == "demand" and str(row.subject) == demand.id
        assert row.version == 1 and row.state == "queued"
    await w.demands.cancel("knowbench", demand.id)
    assert await notices(db) == queued


async def test_round_pins_owner_and_edition_even_if_external_relation_is_missing(db):
    from uuid import UUID

    from test_supply_subscriptions_db import Subs

    from app.application.errors.exceptions import NotFoundError
    from app.infrastructure.external.notice_sender import DeliveryPending
    from app.infrastructure.messaging.supply_inbox import notify_owner
    from app.infrastructure.repositories.supply_notices import health, result

    s = Subs(db)
    sub = await s.create(monthly_cap=2)
    assert (await s.service.tick())["started"] == 1
    assert await s.run_all() == ["done"]
    assert (await s.service.tick())["finished"] == 1
    (row,) = await notices(db)
    _, rounds = await s.service.get("alice", sub.id)
    event = UUID(row["event"])
    async with db.begin() as session:
        current = await result(session, "alice", event)
        assert current.subject == UUID(sub.id) and current.edition == 1
        assert current.window == UUID(rounds[0].id)
        assert current.finished and not current.demand
        assert (await health(session, "alice")).pending
        assert not (await health(session, "bob")).pending
        with pytest.raises(NotFoundError):
            await result(session, "bob", event)
        with pytest.raises(DeliveryPending, match="owner_unverified"):
            await notify_owner(session, row)
        await session.execute(
            text("UPDATE supply_subscription SET revision=revision+1")
        )
        assert (await result(session, "alice", event)).subscription == "changed"
    assert len(await notices(db)) == 1
    assert not await events(db)


async def test_receipt_recovery_looks_up_first_and_does_not_send_twice():
    from unittest.mock import AsyncMock
    from uuid import uuid4

    import httpx

    from app.application.dto.supply_delivery import Notice
    from app.infrastructure.external.notice_sender import DeliveryPending, deliver

    calls = []
    data = Notice(
        contract="supply-notice/v1",
        event=uuid4(),
        source="demand",
        version=3,
        window=None,
        edition=None,
        subject=uuid4(),
        issuer="https://issuer.test",
        owner="alice",
        organization="customers",
    )
    url = "https://center.test/notifications/supply"
    mode = "lookup-failed"
    ack = dict(event=str(data.event), digest=data.digest(), state="received")

    def response(request):
        calls.append(request.method)
        if request.method == "POST":
            assert request.content == data.model_dump_json().encode()
            raise httpx.ReadTimeout("lost response")
        if mode == "lookup-failed":
            return httpx.Response(404, json=dict(error=dict(code="not_found")))
        if mode == "missing":
            return httpx.Response(
                404, json=dict(error=dict(code="supply_delivery_absent"))
            )
        if mode == "wrong":
            return httpx.Response(200, json=ack | dict(event=str(uuid4())))
        return httpx.Response(200, json=ack)

    current = AsyncMock(return_value=False)
    async with httpx.AsyncClient(transport=httpx.MockTransport(response)) as client:
        with pytest.raises(DeliveryPending):
            await deliver(client, url, data, current)
        mode = "missing"
        assert await deliver(client, url, data, current) is None
        current.return_value = True
        with pytest.raises(DeliveryPending):
            await deliver(client, url, data, current)
        mode = "wrong"
        with pytest.raises(DeliveryPending):
            await deliver(client, url, data, current)
        mode = "received"
        found = await deliver(client, url, data, current)
        assert found and found.state == "received"
    assert calls == ["GET", "GET", "GET", "POST", "GET", "GET"]
    assert current.await_count == 2


async def test_only_the_owner_sees_approved_editions_and_missing_readings(db):
    from uuid import UUID

    from app.application.errors.exceptions import NotFoundError
    from app.infrastructure.repositories.supply_notices import result

    w = World(db)
    w.knowbase.review["alice"] = {"table"}
    w.confirm("conf-1", "alice", KEY)
    _, [item], _ = await w.submit()
    assert await w.runner.run(str(await sql(db, "select id from supply_job"))) == "done"
    [row] = await notices(db)
    event = UUID(row["event"])
    async with db.begin() as session:
        with pytest.raises(NotFoundError):
            await result(session, "bob", event)
        outcome = await result(session, "alice", event)
        assert outcome.status == "partial" and all(
            line.status != "ready" for line in outcome.lines
        )
        [line] = outcome.lines
        assert line.item == UUID(item.id)
        assert line.status == "partial"
        assert line.requested == list(item.readings)
        [part] = line.materials
        assert (str(part.material_id), part.version_no) == (material_no(1), 1)
        assert part.readings["pages"].state == "ready"
        assert part.readings["pages"].rendition_no == 1
        assert part.readings["table"].state == "review"
        assert part.readings["table"].reason == "evidence"
        out = outcome.model_dump_json()
        assert all(
            tag not in out
            for tag in (
                "channel_doc_id",
                "sha256",
                "alice",
                "source_url",
                "prefill",
                "handoff",
            )
        )
