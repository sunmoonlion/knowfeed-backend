"""私有副本的逐读法回执与补加工：真实作业库，合成的授权/加工服务。"""

from __future__ import annotations

import httpx
import pytest
from test_durable_delivery_db import db as db
from test_durable_delivery_db import sql
from test_knowbase_supply_client import client
from test_supply_db import (
    KEY,
    FakeKnowbase,
    FixtureWords,
    World,
    material_no,
    ready_kinds,
)
from test_supply_schedule_db import job_of

from app.domain.supply.models import SupplyError


class PerCopyKnowbase(FakeKnowbase):
    def __init__(self, ready=None):
        super().__init__()
        self.ready = ready or {}

    async def deliver_collected(self, **kw):
        rows = await super().deliver_collected(**kw)
        return [
            row.model_copy(update={"material_id": row.subject, "created": False})
            for row in rows
        ]

    async def processing_grant(self, order):
        assert order.material_id == order.owner and order.handoff
        return await super().processing_grant(order)

    async def write_pages(self, grant_id, processor_version, pages):
        owner = self.holder(grant_id, "pages")
        self.writes.append((owner, "pages"))
        self.ready.setdefault(owner, set()).add("pages")
        self.results[grant_id] = "ready"
        return {}

    async def write_facts(self, grant_id, processor_version, raw, *, problems):
        owner = self.holder(grant_id, "table")
        self.writes.append((owner, "table"))
        self.ready.setdefault(owner, set()).add("table")
        self.results[grant_id] = "ready"
        return {}


async def world(db, ready=None):
    w = World(db)
    await sql(db, "UPDATE supply_channel SET zone = 'collected' WHERE id = 'cninfo'")
    w.knowbase = PerCopyKnowbase(ready)
    w.demands.knowbase = w.runner.knowbase = w.knowbase
    w.confirm("conf-1", "alice", KEY)
    return w


async def test_ready_text_does_not_skip_missing_tables(db):
    w = await world(db, {"alice": {"text"}})
    demand, items, _ = await w.submit(readings=("original", "pages", "text", "table"))
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, got = await w.demands.get("knowbench", demand.id)
    assert got[0].status == "ready"
    assert w.knowbase.writes == [("alice", "pages"), ("alice", "table")]
    assert ready_kinds(got[0]) == ["original", "pages", "table", "text"]


async def test_only_missing_readings_are_processed_and_each_copy_has_own_grant(db):
    w = await world(db, {"alice": {"pages"}, "bob": {"table"}})
    a, ia, _ = await w.submit()
    w.confirm("conf-b", "bob", KEY)
    b, ib, _ = await w.submit(
        owner="bob", confirmation="conf-b", idem="idem-bob-readings"
    )
    job = await job_of(db, ia[0].id)
    assert job == await job_of(db, ib[0].id)
    assert await w.runner.run(job) == "done"
    assert set(w.knowbase.writes) == {("alice", "table"), ("bob", "pages")}
    assert {v for k, v in w.knowbase.calls if k == "grant"} == {"alice", "bob"}
    for demand in (a, b):
        _, got = await w.demands.get("knowbench", demand.id)
        assert got[0].status == "ready"
        assert ready_kinds(got[0]) == ["original", "pages", "table"]


async def test_original_only_needs_no_processing_or_grant(db):
    w = await world(db)
    demand, items, _ = await w.submit(readings=("original",))
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, got = await w.demands.get("knowbench", demand.id)
    assert got[0].status == "ready" and ready_kinds(got[0]) == ["original"]
    assert not w.knowbase.writes
    assert [kind for kind, _ in w.knowbase.calls] == ["collected"]


async def test_receipt_for_another_owner_is_not_used(db):
    w = await world(db)
    deliver = w.knowbase.deliver_collected

    async def wrong_owner(**kw):
        return [
            row.model_copy(update={"subject": "bob"}) for row in await deliver(**kw)
        ]

    w.knowbase.deliver_collected = wrong_owner
    demand, items, _ = await w.submit()
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, got = await w.demands.get("knowbench", demand.id)
    assert got[0].status == "failed" and got[0].reason == "unexpected_response"
    assert not w.knowbase.writes
    assert [kind for kind, _ in w.knowbase.calls] == ["collected"]


async def test_authorization_revoked_after_pages_preserves_success_and_other_owner(db):
    w = await world(db)
    write = w.knowbase.write_facts

    async def denied_for_alice(grant_id, processor_version, raw, *, problems):
        if w.knowbase.holder(grant_id, "table") == "alice":
            w.knowbase.results[grant_id] = "withdrawn"
            raise SupplyError(403, "grant_revoked", "synthetic revocation")
        return await write(grant_id, processor_version, raw, problems=problems)

    w.knowbase.write_facts = denied_for_alice
    a, items, _ = await w.submit()
    w.confirm("conf-b", "bob", KEY)
    b, _, _ = await w.submit(
        owner="bob", confirmation="conf-b", idem="idem-bob-revocation"
    )
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, alice = await w.demands.get("knowbench", a.id)
    _, bob = await w.demands.get("knowbench", b.id)
    assert alice[0].status == "partial"
    assert ready_kinds(alice[0]) == ["original", "pages"]
    assert bob[0].status == "ready"
    assert ("alice", "table") not in w.knowbase.writes


@pytest.mark.parametrize("readings", [None, "table", ["made_up"], [1]])
async def test_malformed_ready_list_cannot_produce_a_success_receipt(db, readings):
    w = await world(db)
    deliver = w.knowbase.deliver_collected

    async def malformed(**kw):
        rows = await deliver(**kw)
        source, requests = client(
            lambda req: httpx.Response(
                201, json=[{**row.model_dump(), "readings": readings} for row in rows]
            )
        )
        try:
            return await source.deliver_collected(**kw)
        finally:
            assert len(requests) == 1

    w.knowbase.deliver_collected = malformed
    demand, items, _ = await w.submit()
    # 旧读法清单不能替代独立的交接核对。
    await w.runner.run(await job_of(db, items[0].id))
    _, got = await w.demands.get("knowbench", demand.id)
    assert got[0].status != "ready" and not got[0].receipt
    assert not w.knowbase.writes


async def test_partial_processing_retry_preserves_success_and_does_not_rewrite_pages(
    db,
):
    class Unreadable:
        def read_words(self, *args, **kwargs):
            raise ValueError("synthetic table extraction failure")

    w = await world(db)
    w.runner.pdf_words = Unreadable()
    first, items, _ = await w.submit()
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, got = await w.demands.get("knowbench", first.id)
    assert got[0].status == "partial"
    assert ready_kinds(got[0]) == ["original", "pages"]
    w.runner.pdf_words = FixtureWords()
    second, items, _ = await w.submit(idem="idem-retry-readings")
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, got = await w.demands.get("knowbench", second.id)
    assert got[0].status == "ready"
    assert w.knowbase.writes == [("alice", "pages"), ("alice", "table")]
    third, items, _ = await w.submit(idem="idem-ready-readings")
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, got = await w.demands.get("knowbench", third.id)
    assert got[0].status == "ready"
    assert len(w.knowbase.writes) == 2


async def test_private_pdf_text_does_not_rewrite_existing_pages(db):
    w = await world(db, {"alice": {"pages"}})
    demand, items, _ = await w.submit(readings=("text",))
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, got = await w.demands.get("knowbench", demand.id)
    assert got[0].status == "ready"
    assert ready_kinds(got[0]) == ["original", "text"]
    assert w.knowbase.writes == []  # already-ready pages were not overwritten
    assert any(kind == "text" for kind, _ in w.knowbase.calls)


async def test_public_pdf_existing_delivery_can_add_a_new_text_reading(db):
    w = World(db)
    w.confirm("conf-1", "alice", KEY)
    _, first, _ = await w.submit()
    assert await w.runner.run(await job_of(db, first[0].id)) == "done"
    original_deliver = w.knowbase.deliver_public

    async def same_version(**kw):
        return (await original_deliver(**kw)).model_copy(
            update={"material_id": material_no(1), "created": False}
        )

    w.knowbase.deliver_public = same_version
    before = len(w.knowbase.calls)
    w.confirm("conf-text", "alice", KEY)
    demand, items, _ = await w.submit(
        confirmation="conf-text", idem="new-text-reading", readings=("text",)
    )
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, got = await w.demands.get("knowbench", demand.id)
    assert got[0].status == "ready" and ready_kinds(got[0]) == [
        "original",
        "text",
    ]
    kinds = [kind for kind, _ in w.knowbase.calls[before:]]
    assert "text" in kinds and "pages" not in kinds and "facts" not in kinds


async def test_scanned_pdf_is_not_reported_as_ready_text(db):
    w = await world(db, {"alice": {"pages"}})

    class EmptyPages:
        def text_pages(self, pdf):
            return [(1, "")]

    w.runner.pdf_pages = EmptyPages()
    demand, items, _ = await w.submit(readings=("text",))
    assert await w.runner.run(await job_of(db, items[0].id)) == "done"
    _, got = await w.demands.get("knowbench", demand.id)
    assert got[0].status != "ready"
    assert ready_kinds(got[0]) == ["original"]
    assert ("failed", "text") in w.knowbase.calls


async def test_one_copy_receipt_cannot_complete_two_demands_for_one_owner(db):
    w = await world(db)
    first, a, _ = await w.submit(readings=("original",))
    second, b, _ = await w.submit(idem="another-sample-02", readings=("original",))
    assert a[0].basis_ref != b[0].basis_ref
    deliver = w.knowbase.deliver_collected

    async def first_only(**kw):
        return [r for r in await deliver(**kw) if r.item_ref == a[0].basis_ref]

    w.knowbase.deliver_collected = first_only
    assert await w.runner.run(await job_of(db, a[0].id)) == "done"
    assert (await w.demands.get("knowbench", first.id))[1][0].status == "ready"
    assert (await w.demands.get("knowbench", second.id))[1][0].status == "failed"


async def test_withdrawn_demand_cancels_only_its_claim_before_write(db):
    w = await world(db)
    _, items, _ = await w.submit(readings=("pages",))
    claim = w.knowbase.processing_grant

    async def withdraw_during_claim(order):
        grant = await claim(order)
        await sql(
            db,
            "UPDATE supply_demand_item SET status='failed' WHERE id=:id",
            id=items[0].id,
        )
        return grant

    w.knowbase.processing_grant = withdraw_during_claim
    await w.runner.run(await job_of(db, items[0].id))
    [order] = w.knowbase.orders
    assert ("withdraw", order.operation) in w.knowbase.calls
    assert not w.knowbase.writes
    assert await sql(db, "SELECT status FROM supply_reading") == "withdrawn"


@pytest.mark.parametrize("lost", ["claim", "write"])
async def test_unobserved_delivery_only_checks_the_saved_operation(db, lost):
    w = await world(db)
    _, items, _ = await w.submit(readings=("pages",))
    claim = w.knowbase.processing_grant
    post = w.knowbase.write_pages

    async def lost_claim(order):
        await claim(order)
        raise TimeoutError()

    async def lost_write(*args, **kwargs):
        await post(*args, **kwargs)
        raise TimeoutError()

    if lost == "claim":
        w.knowbase.processing_grant = lost_claim
    else:
        w.knowbase.write_pages = lost_write
    await w.runner.run(await job_of(db, items[0].id))
    [order] = w.knowbase.orders
    assert order.kind == "pages"
    assert ("check", order.operation) in w.knowbase.calls
    assert await sql(db, "SELECT status FROM supply_reading") == (
        "ready" if lost == "write" else "unconfirmed"
    )
    assert len(w.knowbase.writes) == (1 if lost == "write" else 0)
    from uuid import uuid4

    other = order.model_copy(update=dict(operation=uuid4(), handoff=uuid4()))
    assert await w.runner.repo.reserve_reading(other) == (order, False)
    assert await sql(db, "SELECT count(*) FROM supply_reading") == 1


async def test_upgrade_preserves_jobs_and_downgrade_preserves_operation(db):
    from importlib.util import module_from_spec, spec_from_file_location

    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from sqlalchemy.exc import DBAPIError
    from test_durable_delivery_db import ROOT

    path = ROOT / "alembic/versions/20261231_0032_supply_reading.py"
    spec = spec_from_file_location(path.stem, path)
    assert spec and spec.loader
    migration = module_from_spec(spec)
    spec.loader.exec_module(migration)

    async def apply(step):
        def run(conn):
            with Operations.context(MigrationContext.configure(conn)):
                step()

        async with db() as session, session.begin():
            await (await session.connection()).run_sync(run)

    await apply(migration.downgrade)
    w = await world(db)
    _, items, _ = await w.submit(readings=("pages",))
    job = await job_of(db, items[0].id)
    await apply(migration.upgrade)
    assert await job_of(db, items[0].id) == job
    assert await sql(db, "SELECT count(*) FROM supply_reading") == 0
    assert await w.runner.run(job) == "done"
    [order] = w.knowbase.orders
    with pytest.raises(DBAPIError, match="cannot drop reading operation receipts"):
        await apply(migration.downgrade)
    assert await sql(db, "SELECT operation FROM supply_reading") == order.operation
