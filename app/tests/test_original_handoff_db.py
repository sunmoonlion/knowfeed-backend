from dataclasses import replace
from datetime import date

import pytest
from test_durable_delivery_db import db as db
from test_durable_delivery_db import sql
from test_supply_db import KEY, World

from app.application.supply.original_evidence import origin_for, verified_notice
from app.domain.supply.models import Entry, SupplyError


@pytest.mark.parametrize("reason", ["original_review", "original_unknown"])
async def test_unresolved_handoff_is_not_retried_or_rerouted(db, reason):
    w = World(db)
    w.confirm("conf-a", "alice", KEY)
    demand, _, _ = await w.submit(owner="alice", confirmation="conf-a")
    job_id = str(await sql(db, "select id from supply_job"))
    w.knowbase.fail_deliver = SupplyError(409, reason, "check original")
    assert await w.runner.run(job_id) == "failed"
    _, items = await w.demands.get("knowbench", demand.id)
    assert [(i.status, i.reason) for i in items] == [("failed", reason)]
    assert await sql(db, "select count(*) from supply_original_delivery") == 0
    assert await sql(db, "select count(*) from supply_job") == 1
    assert not w.knowbase.calls


async def test_verified_notice_only_reuses_the_same_evidence(db):
    w = World(db)
    channel = await w.runner.repo.get_channel("cninfo")
    assert channel
    entry = Entry(
        "cninfo",
        "id",
        "doc",
        "https://example.test",
        date(2025, 3, 2),
        doc_type="interim_announcement",
        announcement_id="12",
    )

    def origin(e, owner="600519.SH", job="job-a"):
        return origin_for(job, channel, e, owner)

    def mark(e, owner="600519.SH", job="job-a"):
        return verified_notice(origin(e, owner, job), e)

    assert mark(entry)
    assert mark(entry) == mark(entry, job="job-b")
    assert origin(entry).handoff != origin(entry, job="job-b").handoff
    other = replace(entry, announcement_id="13")
    assert origin(entry).handoff == origin(other).handoff
    assert mark(entry) != mark(other)
    assert mark(entry) != mark(entry, owner="000001.SZ")
    assert not mark(replace(entry, announcement_id=None))
