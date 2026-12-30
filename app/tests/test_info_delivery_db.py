"""Info integration checks: real domain writes and template delivery share a DB."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import replace
from pathlib import Path

import pytest
from test_durable_delivery_db import db as db
from test_durable_delivery_db import sql

from app.application.services import info_crawl_service as service
from app.infrastructure.storage.object_storage import StoredObject

ROOT = Path(__file__).resolve().parents[1]


class MemoryStorage:
    def put_bytes(self, *, object_key, data, content_type, **kwargs):
        return StoredObject(
            "test-bucket",
            object_key,
            "immutable-version",
            hashlib.sha256(data).hexdigest(),
            len(data),
            content_type,
        )


async def upload(session, monkeypatch):
    monkeypatch.setattr(service, "get_object_storage", MemoryStorage)
    return await service.ingest_uploaded_file(
        session,
        filename="test.md",
        content=b"# Title\n\nReliable content",
        content_type="text/markdown",
    )


async def test_crawl_request_persists_intent_and_manual_creation_stays_manual(db):
    async with db() as s:
        manual = await service.create_crawl_job(
            s, target_url="https://example.com/manual", source_id=None, enqueue=False
        )
        assert await sql(db, "SELECT count(*) FROM outbox_message") == 0
        job = await service.create_crawl_job(
            s, target_url="https://example.com/run", source_id=None, enqueue=True
        )
        assert (
            await sql(
                db,
                "SELECT count(*) FROM outbox_message WHERE aggregate_key=:id",
                id=str(job.id),
            )
            == 1
        )
        await service.request_crawl_job(s, job.id)
        assert await sql(db, "SELECT count(*) FROM outbox_message") == 1
        await service.request_crawl_job(s, manual.id)
        assert await sql(db, "SELECT count(*) FROM outbox_message") == 2


@pytest.mark.parametrize("missing", [True, False])
async def test_crawl_intent_failure_rolls_back_the_job(db, monkeypatch, missing):
    async def fail(*args, **kwargs):
        raise RuntimeError("outbox unavailable")

    info = db.kw["info"]
    if missing:
        monkeypatch.delitem(info, "task_delivery")
    else:
        monkeypatch.setitem(
            info, "task_delivery", replace(info["task_delivery"], enqueue=fail)
        )
    expected = "Missing transaction delivery port" if missing else "outbox unavailable"
    with pytest.raises(RuntimeError, match=expected):
        async with db() as s:
            await service.create_crawl_job(
                s,
                target_url="https://example.com/rollback",
                source_id=None,
                enqueue=True,
            )
    assert await sql(db, "SELECT count(*) FROM crawl_job") == 0
    assert await sql(db, "SELECT count(*) FROM outbox_message") == 0


async def test_uploaded_version_and_index_command_commit_together(db, monkeypatch):
    async with db() as s:
        version = await upload(s, monkeypatch)
        assert await sql(db, "SELECT count(*) FROM knowfeed_document_version") == 1
        assert await sql(
            db,
            "SELECT aggregate_key FROM outbox_message WHERE topic='knowfeed.index.v1'",
        ) == str(version.id)


async def test_index_intent_failure_does_not_leave_a_committed_version(db, monkeypatch):
    async def fail(*args, **kwargs):
        raise RuntimeError("index enqueue failed")

    monkeypatch.setattr(service, "_enqueue_index_document_version", fail)
    with pytest.raises(RuntimeError):
        async with db() as s:
            await upload(s, monkeypatch)
    assert await sql(db, "SELECT count(*) FROM knowfeed_document_version") == 0
    assert await sql(db, "SELECT count(*) FROM crawl_job") == 0


async def historical_distribution(session, version):
    from app.infrastructure.models.info import DistributionRecord

    record = DistributionRecord(
        document_id=version.document_id,
        document_version_id=version.id,
        target_app="knowbase-app",
        target_dataset="default",
        content_hash=version.content_hash,
        status="pending",
        payload={},
    )
    session.add(record)
    await session.commit()
    return record


@pytest.mark.parametrize("prefix", ["info", "knowfeed"])
async def test_pending_distribution_is_retired_without_redelivery(
    db, monkeypatch, prefix
):
    from fastapi import HTTPException

    from app.infrastructure.messaging.delivery_handlers import get_delivery_handlers
    from app.infrastructure.messaging.durable_tasks import DurableTasks, enqueue_task
    from app.interfaces.endpoints.info_routes import retired_distribution_action

    async with db() as s:
        record = await historical_distribution(s, await upload(s, monkeypatch))
        topic = f"{prefix}.distribution.dispatch.v1"
        await enqueue_task(
            s,
            topic=topic,
            key=str(record.id),
            payload={"distribution_id": str(record.id)},
            deduplication_key=str(record.id),
        )
        await s.commit()
    message_id = await sql(
        db, "SELECT id FROM outbox_message WHERE topic=:topic", topic=topic
    )
    runtime = DurableTasks(db, handlers=get_delivery_handlers())
    assert await runtime.consume(message_id)
    assert not await runtime.consume(message_id)
    assert (
        await sql(
            db, "SELECT status FROM distribution_record WHERE id=:id", id=record.id
        )
        == "cancelled"
    )
    with pytest.raises(HTTPException) as denied:
        await retired_distribution_action(record.id)
    assert denied.value.status_code == 410


async def test_duplicate_crawl_after_terminal_commit_does_not_fetch_again(
    db, monkeypatch
):
    from app.infrastructure.messaging.delivery_handlers import get_delivery_handlers
    from app.infrastructure.messaging.durable_tasks import DurableTasks

    async with db() as s:
        job = await service.create_crawl_job(
            s, target_url="https://example.com/done", source_id=None, enqueue=True
        )
        job.status = "succeeded"
        await s.commit()
    message_id = await sql(
        db, "SELECT id FROM outbox_message WHERE topic='knowfeed.crawl.v1'"
    )

    async def no_network(*args, **kwargs):
        raise AssertionError("terminal crawl must not fetch again")

    monkeypatch.setattr(service, "fetch_crawl_url", no_network)
    assert await DurableTasks(db, handlers=get_delivery_handlers()).consume(message_id)


@pytest.mark.parametrize("failure", ["lease_lost", "cancelled"])
async def test_interrupted_crawl_does_not_commit_a_terminal_result(
    db, monkeypatch, failure
):
    from app.infrastructure.messaging.delivery_handlers import get_delivery_handlers
    from app.infrastructure.messaging.durable_delivery import DeliveryLeaseLost
    from app.infrastructure.messaging.durable_tasks import DurableTasks

    monkeypatch.setattr(service, "get_object_storage", MemoryStorage)
    async with db() as s:
        job = await service.create_crawl_job(
            s,
            target_url="https://example.com/interrupted",
            source_id=None,
            enqueue=True,
        )
        job_id = job.id
    message_id = await sql(
        db, "SELECT id FROM outbox_message WHERE topic='knowfeed.crawl.v1'"
    )
    error = DeliveryLeaseLost if failure == "lease_lost" else asyncio.CancelledError

    async def interrupted_fetch(*args, **kwargs):
        raise error("execution interrupted")

    monkeypatch.setattr(service, "fetch_crawl_url", interrupted_fetch)
    with pytest.raises(error):
        await DurableTasks(db, handlers=get_delivery_handlers()).consume(message_id)
    assert (
        await sql(db, "SELECT status FROM crawl_job WHERE id=:id", id=job_id)
        == "running"
    )
    assert (
        await sql(db, "SELECT finished_at FROM crawl_job WHERE id=:id", id=job_id)
        is None
    )
    assert await sql(db, "SELECT count(*) FROM inbox_message") == 0


async def test_forbidden_crawl_records_failure_without_network_or_artifact(
    db, monkeypatch
):
    from app.infrastructure.external import crawl_http
    from app.infrastructure.messaging.delivery_handlers import get_delivery_handlers
    from app.infrastructure.messaging.durable_tasks import DurableTasks

    def no_client(**kwargs):
        raise AssertionError("private target must be rejected before connecting")

    monkeypatch.setattr(crawl_http.httpx, "AsyncClient", no_client)
    monkeypatch.setattr(service, "get_object_storage", MemoryStorage)
    async with db() as s:
        job = await service.create_crawl_job(
            s,
            target_url="http://169.254.169.254/latest/meta-data/",
            source_id=None,
            enqueue=True,
        )
        job_id = job.id
    message_id = await sql(
        db, "SELECT id FROM outbox_message WHERE topic='knowfeed.crawl.v1'"
    )
    assert await DurableTasks(db, handlers=get_delivery_handlers()).consume(message_id)
    assert (
        await sql(db, "SELECT status FROM crawl_job WHERE id=:id", id=job_id)
        == "failed"
    )
    assert (
        await sql(db, "SELECT error_message FROM crawl_job WHERE id=:id", id=job_id)
        == "crawl_address_forbidden"
    )
    assert await sql(db, "SELECT count(*) FROM raw_artifact") == 0
    assert await sql(db, "SELECT count(*) FROM inbox_message") == 1


async def test_rebuild_reports_queued_and_defers_remote_indexing(db, monkeypatch):
    async with db() as s:
        await upload(s, monkeypatch)

    class Search:
        enabled = True
        index_name = "isolated-test-index"

        async def ensure_index(self):
            raise AssertionError("rebuild request must only persist commands")

    monkeypatch.setattr(service, "get_info_search_index", Search)
    async with db() as s:
        result = await service.rebuild_search_index(s, limit=10)
    assert result["queued"] == 1
    assert result["indexed"] == 0
    assert (
        await sql(
            db, "SELECT count(*) FROM outbox_message WHERE topic='knowfeed.index.v1'"
        )
        == 2
    )


async def test_rebuild_enqueue_failure_rolls_back_all_commands(db, monkeypatch):
    from sqlalchemy import select

    from app.infrastructure.models.info import InfoDocumentVersion

    async with db() as s:
        await upload(s, monkeypatch)
        version = (await s.execute(select(InfoDocumentVersion))).scalar_one()
        s.add(
            InfoDocumentVersion(
                document_id=version.document_id,
                version_no=2,
                source_url=version.source_url,
                title="Second version",
                content_hash="b" * 64,
            )
        )
        await s.commit()

    class Search:
        enabled = True
        index_name = "isolated-test-index"

    original = db.kw["info"]["task_delivery"].enqueue
    calls = 0

    async def fail_second(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("outbox unavailable")
        return await original(*args, **kwargs)

    monkeypatch.setattr(service, "get_info_search_index", Search)
    info = db.kw["info"]
    monkeypatch.setitem(
        info, "task_delivery", replace(info["task_delivery"], enqueue=fail_second)
    )
    with pytest.raises(RuntimeError, match="outbox unavailable"):
        async with db() as s:
            await service.rebuild_search_index(s, limit=10)
    assert await sql(db, "SELECT count(*) FROM outbox_message") == 1


def test_legacy_cli_rejects_unsupported_limit(monkeypatch):
    from app.cli.drain_delivery_outbox import main

    monkeypatch.setattr("sys.argv", ["drain_delivery_outbox", "--limit", "1"])
    with pytest.raises(SystemExit) as result:
        main()
    assert result.value.code == 2


async def test_legacy_migration_preserves_id_and_completed_receipt(db, monkeypatch):
    import importlib.util
    import uuid

    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from sqlalchemy import text

    path = ROOT / "alembic/versions/20260911_0007_durable_delivery.py"
    spec = importlib.util.spec_from_file_location("info_delivery_migration", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    rename_path = ROOT / "alembic/versions/20261015_0014_knowfeed_rename.py"
    rename_spec = importlib.util.spec_from_file_location(
        "rename_migration", rename_path
    )
    rename = importlib.util.module_from_spec(rename_spec)
    rename_spec.loader.exec_module(rename)

    async def migrate(fn):
        async with db() as s, s.begin():
            connection = await s.connection()

            def apply(conn):
                with Operations.context(MigrationContext.configure(conn)):
                    rename.downgrade()
                    fn()
                    rename.upgrade()

            await connection.run_sync(apply)

    await migrate(module.downgrade)
    async with db() as s:
        version = await upload(s, monkeypatch)
        record = await historical_distribution(s, version)
        message_id = uuid.uuid4()
        await s.execute(
            text("""
            INSERT INTO delivery_outbox_message(id,topic,aggregate_type,aggregate_id,
                idempotency_key,payload,state,available_at)
            VALUES (:id,'info.distribution.dispatch.v1','distribution_record',:record,
                :key,CAST(:payload AS jsonb),'completed',clock_timestamp())
        """),
            {
                "id": message_id,
                "record": record.id,
                "key": f"info.distribution:{record.id}:dispatch-v1",
                "payload": '{"distribution_id":"' + str(record.id) + '"}',
            },
        )
        await s.commit()
    await migrate(module.upgrade)
    assert (
        await sql(db, "SELECT count(*) FROM outbox_message WHERE id=:id", id=message_id)
        == 1
    )
    assert (
        await sql(
            db, "SELECT count(*) FROM inbox_message WHERE message_id=:id", id=message_id
        )
        == 1
    )
    assert await sql(db, "SELECT count(*) FROM delivery_outbox_message_legacy") == 1
    assert await sql(db, "SELECT to_regclass('delivery_outbox_message')") is None

    from sqlalchemy.exc import DBAPIError

    from app.infrastructure.messaging.durable_tasks import enqueue_task

    # A command accepted after cutover must survive downgrade and re-upgrade.
    async with db() as s, s.begin():
        new_id = await enqueue_task(
            s,
            topic="info.index.v1",
            key=str(version.id),
            payload={"document_version_id": str(version.id)},
            deduplication_key="migration-roundtrip-new-command",
        )
    with pytest.raises(DBAPIError, match="drain or restore backup"):
        await migrate(module.downgrade)
    assert (
        await sql(db, "SELECT to_regclass('delivery_outbox_message_legacy')")
        is not None
    )
    # Synthetic completion is only a fixture for the migration roundtrip, not an
    # operational drain procedure (real completion requires domain verification).
    await sql(
        db,
        "INSERT INTO inbox_message(consumer,message_id) "
        "SELECT topic,id FROM outbox_message ON CONFLICT DO NOTHING",
    )
    before_count = await sql(db, "SELECT count(*) FROM outbox_message")
    before_receipts = await sql(db, "SELECT count(*) FROM inbox_message")
    await migrate(module.downgrade)
    assert (
        await sql(
            db, "SELECT state FROM delivery_outbox_message WHERE id=:id", id=message_id
        )
        == "completed"
    )
    await migrate(module.upgrade)
    assert await sql(db, "SELECT count(*) FROM outbox_message") == before_count
    assert await sql(db, "SELECT count(*) FROM inbox_message") == before_receipts
    assert (
        await sql(
            db, "SELECT count(*) FROM inbox_message WHERE message_id=:id", id=new_id
        )
        == 1
    )


async def test_version_artifacts_are_scoped_to_the_document(db, monkeypatch):
    from app.interfaces.endpoints.info_routes import list_document_version_artifacts

    async with db() as session:
        first = await upload(session, monkeypatch)
        second = await service.ingest_uploaded_file(
            session,
            filename="another.md",
            content=b"# Another",
            content_type="text/markdown",
        )
        assert first.document_id != second.document_id
        assert await list_document_version_artifacts(
            first.document_id, first.id, session
        )
        assert (
            await list_document_version_artifacts(second.document_id, first.id, session)
            == []
        )


async def test_rebuild_pages_all_versions_and_prioritizes_old_exact_hash(
    db, monkeypatch
):
    from datetime import UTC, datetime, timedelta
    from types import SimpleNamespace

    from sqlalchemy import select

    from app.infrastructure.models.info import InfoDocument, InfoDocumentVersion

    monkeypatch.setattr(service, "get_object_storage", MemoryStorage)
    async with db() as s:
        for i in range(3):
            await service.ingest_uploaded_file(
                s,
                filename=f"{i}.md",
                content=f"text-{i}".encode(),
                content_type="text/markdown",
            )
        ids = set(await s.scalars(select(InfoDocumentVersion.id)))
        assert len(ids) == 3
        monkeypatch.setattr(
            service,
            "get_info_search_index",
            lambda: SimpleNamespace(enabled=True, index_name="test"),
        )
        first = await service.rebuild_search_index(s, limit=2)
        second = await service.rebuild_search_index(
            s, limit=2, cursor=first["next_cursor"]
        )
        assert (
            first["queued"] == 2
            and second["queued"] == 1
            and second["next_cursor"] is None
        )
        from sqlalchemy import text

        rows = await s.execute(
            text(
                "SELECT aggregate_key FROM outbox_message WHERE deduplication_key LIKE 'info.reindex:%'"
            )
        )
        assert sorted(rows.scalars()) == sorted(map(str, ids))
        fingerprint = service._content_fingerprint("matching example")
        old = InfoDocument(
            title="old identical",
            content_hash="same",
            updated_at=datetime.now(UTC) - timedelta(days=1),
        )
        new = InfoDocument(title="checking")
        s.add_all(
            [old, new]
            + [
                InfoDocument(
                    title=str(i),
                    content_hash=f"near{i}",
                    metadata_json={"content_fingerprint": fingerprint},
                )
                for i in range(201)
            ]
        )
        await s.flush()
        await service._apply_duplicate_metadata(
            session=s, document=new, content_hash="same", text="matching example"
        )
        assert new.metadata_json["duplicate_state"] == "exact_duplicate"
        assert new.metadata_json["duplicate_candidates"][0]["document_id"] == str(
            old.id
        )
        assert len(new.metadata_json["duplicate_candidates"]) == 5
