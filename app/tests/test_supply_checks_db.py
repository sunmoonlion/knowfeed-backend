"""The disposition of a KnowBase copy cannot retire a supply original."""

import asyncio
import json
from datetime import timedelta
from uuid import UUID, uuid4

import httpx
import pytest
from test_artifact_reconciliation_s3 import s3 as s3
from test_durable_delivery_db import db as db
from test_durable_delivery_db import sql
from test_knowbase_supply_client import client
from test_provider_query_db import key, setup
from test_supply_schedule_db import job_of

from app.application.supply.copy_checks import CopyChecks
from app.application.supply.retention import OriginalRetention
from app.domain.processing_order import CopyCheck
from app.infrastructure.repositories.supply_checks import SqlCopyChecks
from app.infrastructure.repositories.supply_retention import SqlRetention


async def copy(db):
    world, provider = await setup(db)
    wanted = key()
    world.confirm("conf-1", "alice", wanted)
    _, items, _ = await world.submit(key=wanted, readings=("original",))
    assert await world.runner.run(await job_of(db, items[0].id)) == "done"
    row = await sql(
        db,
        """SELECT jsonb_build_object('handoff',handoff,'origin_revision',handoff,
         'digest',sha256,'material_id',knowbase_material_id,'version_no',knowbase_version_no)
         FROM supply_original_delivery JOIN supply_original ON original_id=supply_original.id""",
    )
    assert isinstance(row, dict)
    return (
        world,
        CopyCheck(
            record=uuid4(),
            edition=uuid4(),
            arrival=uuid4(),
            revision=2,
            owner="alice",
            operation=uuid4(),
            requested=world.clock(),
            handoff=row["handoff"],
            origin_revision=row["origin_revision"],
            digest=row["digest"],
            material_id=row["material_id"],
            version_no=row["version_no"],
        ),
        provider,
    )


@pytest.mark.parametrize("expired", [True, False])
async def test_concurrent_checks_and_lost_ack_only_lookup_the_original_number(
    db, expired
):
    w, check, provider = await copy(db)
    if expired:
        w.clock.now += timedelta(days=31)
        assert (
            await OriginalRetention(
                SqlRetention(db), w.objects, clock=w.clock
            ).purge_due()
            == 1
        )
    evidence = []
    before = w.objects.data.copy()
    root = "/api/internal/v2/user-data/supply-checks"

    def host(req):
        if req.url.path == root:
            after = UUID(req.url.params["after"])
            return httpx.Response(
                200,
                json=[check.model_dump(mode="json")] if after < check.operation else [],
            )
        if req.method == "POST":
            evidence.append(json.loads(req.content))
            raise httpx.ReadTimeout("lost")
        return httpx.Response(200, json=evidence[0])

    desk, seen = client(host)
    worker = CopyChecks(SqlCopyChecks(db), desk, w.objects, w.clock)
    assert await asyncio.gather(worker.check(1), worker.check(1)) == [0, 0]
    [receipt] = evidence
    assert receipt["state"] == ("cleared" if expired else "retained")
    assert (
        bool(receipt["retirement"]) == expired
        and bool(receipt["keep_until"]) != expired
    )
    assert await sql(db, "select count(confirmed) from supply_copy_receipt") == 0
    w.clock.now += timedelta(minutes=1)
    assert await worker.check() == 1
    assert await worker.check() == 0
    assert [req.method for req in seen if req.url.path != root] == ["POST", "GET"]
    assert {req.url.path for req in seen} == {root, root + "/" + str(check.operation)}
    assert await sql(db, "select count(confirmed) from supply_copy_receipt") == 1
    assert w.objects.data == before and len(provider.calls) == 1


async def test_wrong_or_unverifiable_copy_never_generates_a_receipt(db):
    w, c, _ = await copy(db)
    record = SqlCopyChecks(db)
    for change in [
        dict(owner="bob"),
        dict(version_no=3),
        dict(origin_revision=str(uuid4())),
        dict(handoff=uuid4()),
        dict(digest="0" * 64),
        dict(material_id=uuid4()),
    ]:
        assert not await record.prepare(
            c.model_copy(update=change), w.objects, w.clock()
        )
    [path] = w.objects.data
    original = w.objects.data[path]
    w.objects.data[path] = b"x" * len(original)
    assert not await record.prepare(c, w.objects, w.clock())
    w.clock.now += timedelta(days=31)
    retention = OriginalRetention(SqlRetention(db), w.objects, clock=w.clock)
    assert await retention.purge_due() == 0
    assert w.objects.data[path] != original
    w.objects.data[path] = original
    assert not await record.prepare(c, w.objects, w.clock())
    assert await retention.purge_due() == 1
    w.objects.data[path] = original
    assert not await record.prepare(c, w.objects, w.clock())
    assert await sql(db, "select count(*) from supply_copy_receipt") == 0


async def test_concurrent_expiry_issues_only_one_delete(db, monkeypatch):
    w, _, _ = await copy(db)
    w.clock.now += timedelta(days=31)
    retention = OriginalRetention(SqlRetention(db), w.objects, clock=w.clock)
    issued = asyncio.Event()
    release = asyncio.Event()
    erase = w.objects.erase_version
    attempts = []

    async def wait(key, version):
        attempts.append((key, version))
        issued.set()
        await release.wait()
        await erase(key, version)

    monkeypatch.setattr(w.objects, "erase_version", wait)
    first = asyncio.create_task(retention.purge_due())
    try:
        await asyncio.wait_for(issued.wait(), 3)
        assert await asyncio.wait_for(retention.purge_due(), 3) == 0
    finally:
        release.set()
    assert await first == 1 and len(attempts) == 1


@pytest.mark.parametrize("replacement", [True, False])
async def test_versioned_retirement_resumes_only_unissued_versions(
    db, s3, monkeypatch, replacement
):
    from app.infrastructure.storage.object_storage import ObjectStorage
    from app.infrastructure.supply.adapters import StorageObjects

    w, check, _ = await copy(db)
    [path] = w.objects.data
    data = w.objects.data[path]
    storage = ObjectStorage()
    store = StorageObjects(storage)
    client, bucket = s3
    for _ in range(2):
        await store.put(path, data, "text/plain")
    client.delete_object(Bucket=bucket, Key=path)
    await store.put(path + ".other", data, "text/plain")
    before = await store.versions(path, check.digest, len(data))
    assert len(before) == 3
    calls = []
    remove = store.erase_version

    async def interrupt(key, version):
        calls.append(version)
        await remove(key, version)
        if len(calls) == 1:
            raise TimeoutError

    monkeypatch.setattr(store, "erase_version", interrupt)
    w.clock.now += timedelta(days=31)
    retention = OriginalRetention(SqlRetention(db), store, clock=w.clock)
    assert await retention.purge_due() == 0
    assert len(calls) == 1
    assert not await SqlCopyChecks(db).prepare(check, store, w.clock())
    if replacement:
        await store.put(path, data, "text/plain")
        assert await retention.purge_due() == 0 and len(calls) == 1
        assert await store.get(path) == data
        assert await sql(db, "select count(purged_at) from supply_original") == 0
    else:
        assert await retention.purge_due() == 1
        assert len(calls) == 3 and set(calls) == set(before)
        proof = await SqlCopyChecks(db).prepare(check, store, w.clock())
        assert proof and proof.state == "cleared"
    assert await store.get(path + ".other") == data
