"""B7c: real PostgreSQL concurrency, write fences and non-destructive migration."""

from __future__ import annotations

from pathlib import Path
from runpy import run_path
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from test_durable_delivery_db import db as db
from test_durable_delivery_db import sql
from test_info_delivery_db import distribution_schema, historical_distribution, upload

from app.infrastructure.messaging.durable_tasks import enqueue_task
from app.infrastructure.repositories.distribution_identity_v1 import (
    audit_distribution_identity_v1,
)

MIGRATION = (
    Path(__file__).resolve().parents[1]
    / "alembic/versions/20260913_0009_distribution_identity.py"
)
COUNT_COMMANDS = "SELECT count(*) FROM outbox_message WHERE topic='knowfeed.distribution.dispatch.v1'"


async def migrate(db, action):
    module = run_path(str(MIGRATION))
    async with db() as s, s.begin():
        connection = await s.connection()

        def apply(c):
            with Operations.context(MigrationContext.configure(c)):
                module[action]()

        await connection.run_sync(apply)


async def audit_database(db):
    async with db() as s, s.begin():
        await s.execute(text("SET TRANSACTION READ ONLY"))
        connection = await s.connection()
        return await connection.run_sync(audit_distribution_identity_v1)


async def seed(db, monkeypatch, dispatch=False):
    await distribution_schema(db, "downgrade")
    async with db() as s:
        version = await upload(s, monkeypatch)
        record = await historical_distribution(s, version)
        if dispatch:
            await enqueue_task(
                s,
                topic="knowfeed.distribution.dispatch.v1",
                key=str(record.id),
                payload={"distribution_id": str(record.id)},
                deduplication_key=str(record.id),
            )
            await s.commit()
        return record


async def snapshot(db):
    return await sql(
        db,
        """
        SELECT jsonb_agg(to_jsonb(d)-'write_protocol_version' ORDER BY id)
        FROM distribution_record d
    """,
    )


async def clone(db, record_id, dataset, *, protocol=True, value=1):
    column = ",write_protocol_version" if protocol else ""
    expression = ",:protocol" if protocol else ""
    await sql(
        db,
        f"""
        INSERT INTO distribution_record
          (id,document_id,document_version_id,target_app,target_dataset,
           content_hash,status,payload,created_at,updated_at{column})
        SELECT :new_id,document_id,document_version_id,target_app,:dataset,
               content_hash,status,payload,created_at,updated_at{expression}
        FROM distribution_record WHERE id=:id
    """,
        new_id=uuid4(),
        id=record_id,
        dataset=dataset,
        protocol=value,
    )


@pytest.mark.parametrize("dataset", [None, "", "default"])
async def test_database_unique_index_fences_non_service_duplicate_writers(
    db, monkeypatch, dataset
):
    original = await seed(db, monkeypatch)
    with pytest.raises(IntegrityError, match="uq_distribution_logical_delivery_v1"):
        await clone(db, original.id, dataset)
    assert await sql(db, "SELECT count(*) FROM distribution_record") == 1


@pytest.mark.parametrize("protocol,value", [(False, 1), (True, 2)])
async def test_old_or_unknown_writer_fails_on_unused_dataset(
    db, monkeypatch, protocol, value
):
    original = await seed(db, monkeypatch)
    with pytest.raises(IntegrityError):
        await clone(db, original.id, "unused", protocol=protocol, value=value)
    assert await sql(db, "SELECT count(*) FROM distribution_record") == 1


@pytest.mark.parametrize(
    "assignment",
    [
        "target_dataset='changed'",
        "target_app='changed'",
        "content_hash='changed'",
        "document_id=uuid_generate_v4()",
        "document_version_id=uuid_generate_v4()",
    ],
)
async def test_database_prevents_rekeying_existing_delivery(
    db, monkeypatch, assignment
):
    original = await seed(db, monkeypatch)
    with pytest.raises(DBAPIError, match="distribution_identity_is_immutable"):
        await sql(
            db,
            f"UPDATE distribution_record SET {assignment} WHERE id=:id",
            id=original.id,
        )


@pytest.mark.parametrize("dataset", [None, "", "default"])
async def test_preflight_and_migration_reject_legacy_duplicates_without_changes(
    db, monkeypatch, dataset
):
    original = await seed(db, monkeypatch, dispatch=True)
    await migrate(db, "downgrade")
    await clone(db, original.id, dataset, protocol=False)
    before = await snapshot(db)
    report = await audit_database(db)
    assert not report["ready"]
    assert report["conflicting_groups"] == 1 and report["conflicting_records"] == 2
    assert "payload" not in str(report) and "default" not in str(report)
    with pytest.raises(RuntimeError, match="distribution_identity_preflight_failed"):
        await migrate(db, "upgrade")
    assert await snapshot(db) == before
    assert await sql(db, COUNT_COMMANDS) == 1
    assert (
        await sql(
            db,
            "SELECT count(*) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='distribution_record' AND column_name='write_protocol_version'",
        )
        == 0
    )


@pytest.mark.parametrize("dataset", [None, "", "default"])
async def test_nonempty_migration_roundtrip_preserves_legacy_rows_and_intents(
    db, monkeypatch, dataset
):
    original = await seed(db, monkeypatch, dispatch=True)
    await migrate(db, "downgrade")
    await sql(
        db,
        "UPDATE distribution_record SET target_dataset=:dataset WHERE id=:id",
        dataset=dataset,
        id=original.id,
    )
    before = await snapshot(db)
    assert (await audit_database(db))["ready"]
    await migrate(db, "upgrade")
    assert await snapshot(db) == before
    assert (
        await sql(
            db, "SELECT count(*) FROM distribution_record WHERE id=:id", id=original.id
        )
        == 1
    )
    assert await snapshot(db) == before
    assert await sql(db, COUNT_COMMANDS) == 1
    await migrate(db, "downgrade")
    assert await snapshot(db) == before
    await migrate(db, "upgrade")
    assert await snapshot(db) == before


async def test_preflight_samples_are_bounded_but_counts_are_complete(db, monkeypatch):
    original = await seed(db, monkeypatch)
    await migrate(db, "downgrade")
    async with db() as s, s.begin():
        await s.execute(
            text("""
            INSERT INTO distribution_record
              (id,document_id,document_version_id,target_app,target_dataset,
               content_hash,status,payload,created_at,updated_at)
            SELECT uuid_generate_v4(),document_id,document_version_id,target_app,
                   'private-dataset-' || i,content_hash,status,payload,created_at,updated_at
            FROM distribution_record CROSS JOIN generate_series(1,60) i
                 CROSS JOIN generate_series(1,2) copies
            WHERE id=:id
        """),
            {"id": original.id},
        )
    report = await audit_database(db)
    assert report["total_records"] == 121
    assert report["conflicting_groups"] == 60 and report["conflicting_records"] == 120
    assert len(report["samples"]) == 50
    assert "private-dataset" not in str(report)


def test_offline_migration_is_rejected():
    module = run_path(str(MIGRATION))
    with Operations.context(
        MigrationContext.configure(url="postgresql://", opts={"as_sql": True})
    ):
        with pytest.raises(RuntimeError, match="online data audit"):
            module["upgrade"]()
