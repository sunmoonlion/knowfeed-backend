"""A generated table alone cannot certify completion of a supply item."""

import asyncio
from dataclasses import replace
from datetime import timedelta

import httpx
import pytest
from test_durable_delivery_db import db as db
from test_durable_delivery_db import sql
from test_knowbase_supply_client import client
from test_supply_db import KEY, World, only_material, ready_kinds

from app.application.supply.scheduler import ProcessingIntake
from app.domain.supply.models import FactsSpec


@pytest.mark.parametrize("only_codes", [False, True])
async def test_table_without_check_evidence_keeps_the_requested_item_partial(
    db, only_codes
):
    w = World(db)
    w.knowbase.review["alice"] = {"table"}
    key = replace(KEY, facts=FactsSpec(("IS.REVENUE",))) if only_codes else KEY
    w.confirm("conf-1", "alice", key)
    demand, _, _ = await w.submit(key=key)
    job_id = str(await sql(db, "SELECT id FROM supply_job"))
    assert await w.runner.run(job_id) == "done"
    _, [item] = await w.demands.get("knowbench", demand.id)
    assert [kind for kind, _ in w.knowbase.calls].count("facts") == 1
    assert item.status == "partial"
    assert ready_kinds(item) == ["original", "pages"]
    assert await sql(db, "SELECT count(*) FROM supply_original") == 1
    assert await sql(db, "SELECT count(*) FROM supply_job") == 1


async def test_only_new_verified_readings_finish_the_same_line_once(db):
    w = World(db)
    w.knowbase.review["alice"] = {"table"}
    w.confirm("conf-1", "alice", KEY)
    w.confirm("bob-receipt", "bob", KEY)
    a, _, _ = await w.submit()
    b, _, _ = await w.submit(
        owner="bob", confirmation="bob-receipt", idem="other-recipient"
    )
    job = str(await sql(db, "select id from supply_job"))
    assert await w.runner.run(job) == "done"
    _, [alice] = await w.demands.get("knowbench", a.id)
    _, [bob] = await w.demands.get("knowbench", b.id)
    assert (alice.status, bob.status) == ("partial", "ready")
    assert (
        only_material(alice.receipt)["handoff"] == only_material(bob.receipt)["handoff"]
    )
    assert [method for method, _ in w.knowbase.calls].count("grant") == 2
    calls = list(w.knowbase.calls)
    events = await sql(db, "select count(*) from outbox_message")
    loop = ProcessingIntake(w.knowbase, w.schedule, clock=w.clock)
    w.clock.now += timedelta(minutes=2)
    assert await loop.pull() == 0
    assert await sql(db, "select count(*) from outbox_message") == events
    w.knowbase.review.clear()
    w.clock.now += timedelta(minutes=2)
    checks = len(w.knowbase.checked)
    assert await asyncio.gather(loop.pull(), loop.pull()) == [0, 0]
    _, [current] = await w.demands.get("knowbench", a.id)
    assert current.status == "ready"
    assert ready_kinds(current) == ["original", "pages", "table"]
    assert (
        only_material(current.receipt)["handoff"]
        == only_material(alice.receipt)["handoff"]
    )
    assert w.knowbase.calls == calls
    assert len(w.knowbase.checked) == checks + 1
    assert await sql(db, "select count(*) from supply_job") == 1
    assert await sql(db, "select count(*) from supply_reading") == 2
    assert await sql(db, "select count(*) from supply_original_delivery") == 1
    assert (
        await sql(
            db,
            "select count(*) from supply_reading_history where item_id=:i",
            i=alice.id,
        )
        == 1
    )
    assert await sql(
        db,
        """select array_agg(payload->>'status' order by payload->>'status')
                      from outbox_message where topic like 'knowfeed.supply.demand.status%'
                      and payload->>'demand_id'=:id""",
        id=a.id,
    ) == ["partial", "ready"]
    assert (
        await sql(db, "SELECT count(*) FROM supply_notice WHERE subject=:id", id=a.id)
        == 2
    )


@pytest.mark.parametrize("action", ["cancel", "expire", "offline", "late"])
async def test_lookup_after_interruption_never_reorders_or_reopens_the_line(db, action):
    w = World(db)
    w.knowbase.review["alice"] = {"table"}
    w.confirm("conf-1", "alice", KEY)
    demand, _, _ = await w.submit()
    assert await w.runner.run(str(await sql(db, "select id from supply_job"))) == "done"
    _, [prior] = await w.demands.get("knowbench", demand.id)
    assert prior.status == "partial"
    calls = list(w.knowbase.calls)
    prior_events = await sql(db, "select count(*) from outbox_message")
    w.clock.now += timedelta(minutes=2)
    if action == "expire":
        await sql(db, "UPDATE supply_demand SET deadline=:now", now=w.clock.now)
    lookup = w.knowbase.handoff_readings

    async def changed(item):
        if action == "cancel":
            assert await w.demands.cancel("knowbench", demand.id) == 1
        if action == "late":
            w.clock.now += timedelta(minutes=2)
        if action == "offline":
            raise TimeoutError()
        return await lookup(item)

    w.knowbase.handoff_readings = changed
    w.knowbase.review.clear()
    await ProcessingIntake(w.knowbase, w.schedule, clock=w.clock).pull()
    _, [current] = await w.demands.get("knowbench", demand.id)
    assert current.status == ("cancelled" if action == "cancel" else "partial")
    assert current.receipt == prior.receipt
    assert w.knowbase.calls == calls
    assert await sql(db, "SELECT count(*) FROM supply_reading_history") == 0
    if action != "cancel":
        assert await sql(db, "select count(*) from outbox_message") == prior_events


@pytest.mark.parametrize(
    "result", ["timeout", "down", "invalid", "missing", "mismatch", "refused"]
)
async def test_unconfirmed_public_reference_never_reorders_or_starts_processing(
    db, result
):
    w = World(db)
    w.confirm("conf-1", "alice", KEY)
    demand, _, _ = await w.submit()

    def record(request):
        if result == "timeout":
            raise httpx.ReadTimeout("no response", request=request)
        return httpx.Response(
            503 if result == "down" else 403 if result == "refused" else 200,
            json={"invalid": {"recorded": True}, "mismatch": {"recorded": 0}}.get(
                result, {}
            ),
        )

    service, requests = client(record)
    w.knowbase.add_references = service.add_references
    job = str(await sql(db, "select id from supply_job"))
    assert await w.runner.run(job) == "failed"
    _, [item] = await w.demands.get("knowbench", demand.id)
    assert item.status == "failed"
    assert item.reason == (
        "original_review" if result == "refused" else "original_unknown"
    )
    assert len(requests) == 1 and not w.knowbase.orders
    assert await sql(db, "select count(*) from supply_job") == 1
    assert await sql(db, "select count(*) from supply_reading") == 0
    assert await sql(db, "select count(*) from supply_original_delivery") == 1


@pytest.mark.parametrize(
    "reason",
    [
        "original_unknown",
        "original_review",
        "original_changed",
        "provider_outcome_unknown",
    ],
)
async def test_retry_cannot_turn_unresolved_handoff_into_new_purchase(db, reason):
    from test_supply_subscriptions_db import Subs
    from test_supply_web_http_db import client_for

    s = Subs(db)
    w = s.w
    w.confirm("conf-1", "alice", KEY)
    demand, [item], _ = await w.submit()
    await sql(db, "UPDATE supply_demand_item SET status='failed',reason=:r", r=reason)
    before = list(s.user.calls)
    async with client_for(s) as client:
        resp = await client.post(
            "/api/web/v1/supply/items/" + item.id + "/retry",
            json={
                "deadline": (w.clock.now + timedelta(days=1)).isoformat(),
                "idempotency_key": "another-attempt",
            },
        )
        assert resp.status_code == 409 and resp.json()["code"] == "item_not_retryable"
        seen = await client.get("/api/web/v1/supply/demands/" + demand.id)
        assert seen.json()["items"][0]["retryable"] is False
    assert s.user.calls == before
    assert await sql(db, "select count(*) from supply_demand") == 1
    assert await sql(db, "select count(*) from supply_job") == 1
    assert await sql(db, "select count(*) from supply_reading") == 0


@pytest.mark.parametrize(
    ("status", "receipt", "checking", "awaiting", "retryable"),
    [
        ("fetching", {}, False, True, False),
        ("timeout", {}, False, True, False),
        ("timeout", {"materials": ["late"]}, False, False, True),
        ("cancelled", {}, False, False, False),
        ("unsatisfiable", {}, False, False, True),
        ("failed", {}, False, False, True),
        ("partial", {}, True, True, False),
    ],
)
def test_receipt_controls_come_from_the_actual_item(
    status, receipt, checking, awaiting, retryable
):
    from test_supply_db import Clock

    from app.domain.supply.models import DemandItem
    from app.interfaces.http.web.supply import _item

    now = Clock()()
    actual = _item(
        DemandItem(
            "item",
            "demand",
            KEY,
            ("pages",),
            "c1",
            status,
            now,
            now,
            receipt=receipt,
            checking_readings=checking,
        )
    )
    assert (actual.awaiting, actual.retryable) == (awaiting, retryable)


async def test_issued_evidence_stays_at_the_handoff_and_history_is_not_reissued(db):
    from app.interfaces.http.internal.supply import _read
    from app.interfaces.http.web.supply import _item

    w = World(db)
    w.confirm("conf-1", "alice", KEY)
    demand, _, _ = await w.submit()
    assert await w.runner.run(str(await sql(db, "select id from supply_job"))) == "done"
    _, [item] = await w.demands.get("knowbench", demand.id)
    for output in (_item(item), _read(demand, [item]).items[0]):
        assert set(output.receipt) == {"materials"}
        part = only_material(output.receipt)
        assert set(part) == {"material_id", "version_no", "readings"}
        assert part["readings"]["table"]["rendition_no"] == 1
        assert not any(
            field in output.model_dump_json()
            for field in [
                "sha256",
                "handoff",
                "channel_doc_id",
                "operation",
                "assessments",
            ]
        )
    assert set(item.receipt) == {"materials"}
    stored = only_material(item.receipt)
    assert "readings" not in stored
    assert stored["assessments"]["table"]["operation"]
    legacy = replace(
        item, receipt={"materials": [{"readings": ["table"], "material_id": "legacy"}]}
    )
    assert _item(legacy).receipt == {"materials": []}


@pytest.mark.parametrize("state", ["unsupported", "withdrawn", "checking"])
async def test_no_further_lookup_for_closed_readings_and_partial_progress_is_visible(
    db, state
):
    from app.domain.processing_order import ReadingResult

    w = World(db)
    w.knowbase.review["alice"] = {"table", "pages"}
    w.confirm("conf-1", "alice", KEY)
    demand, _, _ = await w.submit()
    assert await w.runner.run(str(await sql(db, "select id from supply_job"))) == "done"
    lookup = w.knowbase.handoff_readings
    calls = list(w.knowbase.calls)

    async def updated(item):
        result = await lookup(item)
        result.readings["table"] = ReadingResult(state=state)
        return result

    w.knowbase.handoff_readings = updated
    w.knowbase.review.clear()
    w.clock.now += timedelta(minutes=2)
    loop = ProcessingIntake(w.knowbase, w.schedule, clock=w.clock)
    await loop.pull()
    _, [item] = await w.demands.get("knowbench", demand.id)
    assert item.status == "partial"
    part = only_material(item.receipt)
    assert part["assessments"]["pages"]["state"] == "ready"
    assert part["assessments"]["table"]["state"] == state
    assert item.awaiting == (state == "checking")
    count = len(w.knowbase.checked)
    w.clock.now += timedelta(minutes=2)
    await loop.pull()
    assert len(w.knowbase.checked) == count + int(state == "checking")
    assert w.knowbase.calls == calls
    assert await sql(db, "select count(*) from supply_job") == 1
    assert await sql(db, "select count(*) from supply_reading") == 2
    assert await sql(db, "select count(*) from supply_reading_history") == 1
