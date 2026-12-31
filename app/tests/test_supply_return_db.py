"""One source case, even if more than one scheduler reads the same return."""

import asyncio
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import text
from test_durable_delivery_db import db as db
from test_durable_delivery_db import sql
from test_knowbase_supply_client import client
from test_supply_db import KEY, World, only_material, ready_kinds
from test_supply_user_data_contract import validator

from app.application.errors.exceptions import NotFoundError
from app.application.supply.fulfilment import visible_receipt
from app.application.supply.scheduler import ProcessingIntake
from app.domain.processing_order import SourceReturn
from app.domain.supply.models import SupplyError
from app.infrastructure.repositories import auth_user
from app.infrastructure.repositories.supply import CHECK_AFTER
from app.infrastructure.repositories.supply_returns import review


async def sample(db):
    w = World(db)
    w.confirm("conf-1", "alice", KEY)
    demand, _, _ = await w.submit()
    job = str(await sql(db, "SELECT id FROM supply_job"))
    assert await w.runner.run(job) == "done"
    _, [item] = await w.demands.get("knowbench", demand.id)
    part = only_material(item.receipt)
    table = part["assessments"]["table"]
    request = SourceReturn.model_validate(
        dict(
            sequence=1,
            operation=uuid4(),
            source=table["operation"],
            handoff=part["handoff"],
            material_id=part["material_id"],
            version_no=1,
            sha256=part["sha256"],
            kind="table",
            rule=table["rule"],
            problem="format",
            field="BS.TOTAL_ASSETS",
            location="附表2",
            reason="请核实来源单位",
        )
    )
    return w, demand, request


async def counts(db):
    return [
        await sql(db, f"SELECT count(*) FROM {name}")
        for name in (
            "supply_attempt",
            "supply_job",
            "supply_original_delivery",
            "supply_reading",
        )
    ]


async def test_return_belongs_to_original_fetch_no_repurchase_or_grant(db):
    w, demand, request = await sample(db)
    calls = list(w.knowbase.calls)
    before = await counts(db)

    async def source_returns(after, limit):
        return [] if after else [request]

    w.knowbase.source_returns = source_returns
    loop = ProcessingIntake(w.knowbase, w.schedule, clock=w.clock)
    assert await asyncio.gather(loop.pull(), loop.pull()) == [0, 0]
    assert await loop.pull() == 0
    assert (
        await sql(
            db, "SELECT count(*) FROM data_case WHERE source_state='source_return'"
        )
        == 1
    )
    assert (
        await sql(db, "SELECT count(*) FROM data_case_event WHERE kind='received'") == 1
    )
    assert await sql(db, "SELECT count(*) FROM supply_reading_history") == 1
    assert await sql(db, "SELECT attempt FROM supply_return") == await sql(
        db, "SELECT id FROM supply_attempt"
    )
    _, [changed] = await w.demands.get("knowbench", demand.id)
    assert changed.status == "partial" and changed.reason == "source_return"
    assert ready_kinds(changed) == ["original", "pages"]
    assert not changed.retryable
    safe = visible_receipt(changed.receipt)
    assert request.reason not in str(safe) and str(request.operation) not in str(safe)
    assert only_material(safe)["readings"]["table"]["reason"] == "source"
    assert only_material(safe)["readings"]["table"]["rendition_no"] == 1
    assert await counts(db) == before and w.knowbase.calls == calls


@pytest.mark.parametrize("mismatch", ["source", "handoff", "sha256", "rule", "attempt"])
async def test_unmatched_return_kept_without_assigning_an_unrelated_attempt(
    db, mismatch
):
    w, demand, request = await sample(db)
    before = await counts(db)
    if mismatch == "attempt":
        await sql(db, "UPDATE supply_attempt SET finished_at=NULL,outcome=NULL")
    else:
        request = request.model_copy(
            update={
                mismatch: {"sha256": "0" * 64, "rule": "other"}.get(mismatch, uuid4())
            }
        )

    async def source_returns(after, limit):
        return [request]

    w.knowbase.source_returns = source_returns
    await ProcessingIntake(w.knowbase, w.schedule, clock=w.clock).pull()
    assert await sql(db, "SELECT count(*) FROM data_case") == 0
    assert (
        await sql(db, "SELECT count(*) FROM supply_return WHERE attempt IS NULL") == 1
    )
    assert await counts(db) == before
    _, [same] = await w.demands.get("knowbench", demand.id)
    assert same.status == "ready"


async def test_only_check_original_after_its_final_receipt_arrives(db):
    w, _, request = await sample(db)
    finish = await sql(db, "SELECT finished_at FROM supply_attempt")
    await sql(db, "UPDATE supply_attempt SET finished_at=NULL,outcome=NULL")
    calls = list(w.knowbase.calls)
    before = await counts(db)
    await w.schedule.receive_returns([request], w.clock())
    assert await w.schedule.return_cursor() == 1
    await sql(
        db,
        "UPDATE supply_attempt SET finished_at=:finish,outcome='done'",
        finish=finish,
    )
    await w.schedule.receive_returns([], w.clock())
    assert await sql(db, "SELECT count(*) FROM data_case") == 0
    await w.schedule.receive_returns([], w.clock() + CHECK_AFTER)
    assert await sql(db, "SELECT count(*) FROM data_case") == 1
    conflict = request.model_copy(update={"location": "new"})
    with pytest.raises(SupplyError) as caught:
        await w.schedule.receive_returns([conflict], w.clock())
    assert caught.value.code == "original_changed"
    assert (
        await sql(db, "SELECT request->>'location' FROM supply_return")
        == request.location
    )
    assert await sql(db, "SELECT count(*) FROM data_case_event") == 1
    assert await counts(db) == before and w.knowbase.calls == calls


async def test_review_checks_current_assignment_and_original_proof(db, monkeypatch):
    w, _, request = await sample(db)
    await w.schedule.receive_returns([request], w.clock())
    monkeypatch.setattr(
        auth_user, "get_postgres", lambda: SimpleNamespace(session_factory=db)
    )
    account = await auth_user.SqlUserDirectory().upsert(
        issuer="https://identity.example.test",
        subject="assigned",
        organization="sunmoon-staff",
        surface="admin",
        username="assigned",
        email=None,
        display_name="assigned",
        roles=["knowfeed.collect_ops"],
        scopes=[],
    )
    actor = account["id"]
    case = await sql(
        db,
        "UPDATE data_case SET assignee=:actor,assigned_epoch=:epoch RETURNING id",
        actor=actor,
        epoch=account["session_epoch"],
    )
    assert case is not None
    async with db() as session, session.begin():
        proof = await review(session, case, actor)
        assert proof.request == request
        with pytest.raises(NotFoundError):
            await review(session, case, uuid4())
    for change in (
        "UPDATE auth_user SET active=false",
        "UPDATE auth_user SET roles='[]'",
        "UPDATE supply_attempt SET finished_at=NULL,outcome=NULL",
    ):
        async with db() as session:
            await session.execute(text(change))
            with pytest.raises(NotFoundError):
                await review(session, case, actor)
            await session.rollback()


async def test_http_returns_follow_pinned_schema_and_increasing_cursor(db):
    _, _, request = await sample(db)
    data = request.model_dump(mode="json")
    validator("SourceReturn").validate(data)
    reply = [data]
    http, seen = client(lambda _: httpx.Response(200, json=reply))
    assert await http.source_returns(0, 2) == [request]
    assert seen[0].url.path.endswith("/processing/returns")
    assert dict(seen[0].url.params) == {"after": "0", "limit": "2"}
    for invalid in (
        [data, data],
        [{**data, "owner": "other"}],
        [{**data, "sequence": 0}],
        [{**data, "rule": ""}],
    ):
        reply[:] = invalid
        with pytest.raises(SupplyError) as caught:
            await http.source_returns(0, 2)
        assert caught.value.code == "original_unknown"
    assert all(r.method == "GET" and not r.content for r in seen)
