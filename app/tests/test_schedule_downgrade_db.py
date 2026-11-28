"""迁移回退时先收拾这一版才有的活，不留旧代码读不了的行：0021 回退收拾巨潮互动易渠道上的
（独立审第 16 条），0022 回退收拾「看新的」「搜」与给网址的（二审第 14 条）。真 PostgreSQL、
一次性 schema。"""

from __future__ import annotations

import uuid

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine
from test_drop_security_line_db import ROOT, _all, _run

TARGET = ROOT / "alembic/versions/20261030_0021_supply_schedule.py"
UP_TO = [
    p
    for p in sorted((ROOT / "alembic/versions").glob("20*.py"))
    if p.name <= TARGET.name
]


def _upto(target):
    return [
        p
        for p in sorted((ROOT / "alembic/versions").glob("20*.py"))
        if p.name <= target.name
    ]


async def _schema(paths):
    import os

    url = os.environ.get("DELIVERY_TEST_DATABASE_URL")
    if not url:
        pytest.skip("set DELIVERY_TEST_DATABASE_URL to a disposable *_tests database")
    parsed = make_url(url)
    assert parsed.database and parsed.database.endswith("_tests")
    schema = "downgrade_test_" + uuid.uuid4().hex
    engine = create_async_engine(
        parsed.set(drivername="postgresql+asyncpg"),
        connect_args={"server_settings": {"search_path": schema + ",public"}},
    )
    async with engine.begin() as c:
        await c.execute(text(f'CREATE SCHEMA "{schema}"'))
        await c.execute(
            text('CREATE EXTENSION IF NOT EXISTS "uuid-ossp" WITH SCHEMA public')
        )
        await c.run_sync(_run, paths)
    return engine, schema


WEB = ROOT / "alembic/versions/20261030_0022_supply_web_subscriptions.py"


@pytest_asyncio.fixture
async def at_0022():
    engine, schema = await _schema(_upto(WEB))
    try:
        yield engine
    finally:
        async with engine.begin() as c:
            await c.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def test_0022_downgrade_settles_url_watch_and_search_work(at_0022):
    engine = at_0022
    demand, sub_demand, item, sub_item, url_job, watch, sub_job, key_job = (
        uuid.uuid4() for _ in range(8)
    )
    async with engine.begin() as c:
        await c.execute(
            text(
                """INSERT INTO supply_demand (id, owner_subject, proposer, chain, app,
                confirmation_id, idempotency_key, digest, created_at)
                VALUES (:d, 'alice', 'app', '[]', 'knowbench', 'conf', 'idem-0001',
                'x', now()),
                (:sd, 'alice', 'subscription', '[]', 'knowfeed', 'subscription:s1@1',
                'idem-sub-0001', 'y', now())"""
            ),
            {"d": demand, "sd": sub_demand},
        )
        for job_id, kind, payload in (
            (url_job, "fetch", '{"url": "https://www.stats.gov.cn/a"}'),
            (watch, "watch", '{"target": "t", "owner": "alice"}'),
            (
                sub_job,
                "fetch",
                '{"entry": {"channel_id": "cninfo"}, "key": {"subject": "000858.SZ"}}',
            ),
            (key_job, "fetch", '{"key": {"subject": "000858.SZ"}}'),
        ):
            await c.execute(
                text(
                    """INSERT INTO supply_job (id, kind, channel_id, dedup_key, payload,
                    status, tier, attempts, created_at)
                    VALUES (:j, :k, 'cninfo', :d, CAST(:p AS jsonb), 'queued', 1, 0, now())"""
                ),
                {"j": job_id, "k": kind, "d": f"x:{job_id}", "p": payload},
            )
        await c.execute(
            text(
                """INSERT INTO supply_demand_item (id, demand_id, key, key_text,
                readings, confirmation_item, status, channel_id, job_id, receipt,
                url, created_at, updated_at)
                VALUES (:i, :d, '{}', 'k', '["original"]', 'c1', 'accepted',
                'site-x', NULL, '{}', 'https://www.stats.gov.cn/a', now(), now()),
                (:si, :sd, '{"subject": "000858.SZ", "doc_type": "annual_report"}',
                '000858.SZ|annual_report|None|None', '["original"]', 's1', 'fetching',
                'cninfo', :sj, '{}', NULL, now(), now())"""
            ),
            {"i": item, "d": demand, "si": sub_item, "sd": sub_demand, "sj": sub_job},
        )
    async with engine.begin() as c:
        await c.run_sync(_run, [WEB], "downgrade")
    jobs = dict(await _all(engine, "SELECT id, status FROM supply_job"))
    # 精确描述的作业旧代码读得了，照旧排着；订阅带 entry 的作业与需求项一并收口（三审第 17 条）
    assert jobs == {
        url_job: "failed",
        watch: "failed",
        sub_job: "failed",
        key_job: "queued",
    }
    assert await _all(
        engine,
        "SELECT status, reason FROM supply_demand_item ORDER BY confirmation_item",
    ) == [
        ("unsatisfiable", "feature_removed"),
        ("unsatisfiable", "feature_removed"),
    ]
    [(restored_key,)] = await _all(
        engine, "SELECT key FROM supply_demand_item WHERE id = :i", i=item
    )
    assert restored_key["doc_type"] == "webpage" and restored_key["subject"] is None
    assert restored_key["source_url"] == "https://www.stats.gov.cn/a"


@pytest_asyncio.fixture
async def at_0021():
    import os

    url = os.environ.get("DELIVERY_TEST_DATABASE_URL")
    if not url:
        pytest.skip("set DELIVERY_TEST_DATABASE_URL to a disposable *_tests database")
    parsed = make_url(url)
    assert parsed.database and parsed.database.endswith("_tests")
    schema = "schedule_downgrade_test_" + uuid.uuid4().hex
    engine = create_async_engine(
        parsed.set(drivername="postgresql+asyncpg"),
        connect_args={"server_settings": {"search_path": schema + ",public"}},
    )
    try:
        async with engine.begin() as c:
            await c.execute(text(f'CREATE SCHEMA "{schema}"'))
            await c.execute(
                text('CREATE EXTENSION IF NOT EXISTS "uuid-ossp" WITH SCHEMA public')
            )
            await c.run_sync(_run, UP_TO)
        yield engine
    finally:
        async with engine.begin() as c:
            await c.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def test_downgrade_settles_work_on_the_removed_channel(at_0021):
    engine = at_0021
    demand, item, job, done = (uuid.uuid4() for _ in range(4))
    async with engine.begin() as c:
        await c.execute(
            text(
                """INSERT INTO supply_demand (id, owner_subject, proposer, chain, app,
                confirmation_id, idempotency_key, digest, created_at)
                VALUES (:d, 'alice', 'app', '[]', 'knowbench', 'conf', 'idem-0001',
                'x', now())"""
            ),
            {"d": demand},
        )
        for job_id, status in ((job, "queued"), (done, "done")):
            await c.execute(
                text(
                    """INSERT INTO supply_job (id, kind, channel_id, dedup_key, payload,
                    status, tier, attempts, created_at)
                    VALUES (:j, 'fetch', 'cninfo-irm', :k, '{}', :s, 1, 0, now())"""
                ),
                {"j": job_id, "k": f"fetch:{job_id}", "s": status},
            )
        await c.execute(
            text(
                """INSERT INTO supply_demand_item (id, demand_id, key, key_text,
                readings, confirmation_item, status, channel_id, job_id, receipt,
                created_at, updated_at)
                VALUES (:i, :d, '{}', 'k', '["original"]', 'c1', 'fetching',
                'cninfo-irm', :j, '{}', now(), now())"""
            ),
            {"i": item, "d": demand, "j": job},
        )
    async with engine.begin() as c:
        await c.run_sync(_run, [TARGET], "downgrade")
    jobs = dict(await _all(engine, "SELECT id, status FROM supply_job"))
    assert jobs == {job: "failed", done: "done"}
    assert await _all(engine, "SELECT status, reason FROM supply_demand_item") == [
        ("unsatisfiable", "channel_disabled")
    ]
    assert (
        await _all(engine, "SELECT id FROM supply_channel WHERE id = 'cninfo-irm'")
        == []
    )


async def test_preexisting_irm_channel_is_preserved_across_schedule_migration():
    engine, schema = await _schema(UP_TO[:-1])
    try:
        async with engine.begin() as c:
            await c.execute(
                text("""
                INSERT INTO supply_channel(id,name,kind,plugin,doc_types,readings,license,review,
                    rate_per_minute,daily_cap,priority,status,consecutive_failures,render_allowed,
                    obey_robots,config,created_at,updated_at)
                SELECT 'cninfo-irm','Existing',kind,plugin,doc_types,readings,license,review,
                    rate_per_minute,daily_cap,priority,status,consecutive_failures,render_allowed,
                    obey_robots,config,now(),now() FROM supply_channel LIMIT 1
            """)
            )
            await c.run_sync(_run, [TARGET])
            await c.run_sync(_run, [TARGET], "downgrade")
            assert (
                await c.execute(
                    text("SELECT name FROM supply_channel WHERE id='cninfo-irm'")
                )
            ).scalar_one() == "Existing"
    finally:
        async with engine.begin() as c:
            await c.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await engine.dispose()


async def test_legacy_delivery_with_same_key_keeps_both_messages():
    target = next((ROOT / "alembic/versions").glob("*0007_durable*"))
    engine, schema = await _schema(_upto(target)[:-1])
    try:
        async with engine.begin() as c:
            await c.execute(
                text("""
                WITH doc AS (
                    INSERT INTO info_document(id,title,status,metadata_json)
                    VALUES(gen_random_uuid(),'Fixture','active','{}') RETURNING id
                ), ver AS (
                    INSERT INTO info_document_version(id,document_id,version_no,source_url,title,
                        content_hash,extraction_status,metadata_json)
                    SELECT gen_random_uuid(),id,1,'https://example.test/doc','Fixture',
                        repeat('a',64),'pending','{}' FROM doc RETURNING id,document_id
                ), distribution AS (
                    INSERT INTO distribution_record(id,document_id,document_version_id,
                        target_app,content_hash,status,payload)
                    SELECT gen_random_uuid(),document_id,id,'fixture',repeat('a',64),'pending','{}'
                    FROM ver RETURNING id
                )
                INSERT INTO delivery_outbox_message(id,topic,aggregate_type,aggregate_id,idempotency_key)
                SELECT gen_random_uuid(),topic,'distribution',distribution.id,'same-key'
                FROM distribution CROSS JOIN unnest(ARRAY['info.index.v1','info.crawl.v1']) topic
            """)
            )
            await c.run_sync(_run, [target])
            actual = (
                await c.execute(
                    text("""
                SELECT count(*),count(DISTINCT m.deduplication_key)
                FROM delivery_outbox_message_legacy d JOIN outbox_message m ON m.id=d.id AND m.topic=d.topic
            """)
                )
            ).one()
            assert actual == (2, 2)
            await c.execute(
                text("""
                INSERT INTO inbox_message(consumer,message_id)
                SELECT topic,id FROM outbox_message WHERE topic='info.crawl.v1'
            """)
            )
            fix = next((ROOT / "alembic/versions").glob("*0025_delivery_topics.py"))
            await c.run_sync(_run, [fix])
            rows = (
                await c.execute(
                    text("""
                SELECT m.topic, i.message_id IS NOT NULL FROM outbox_message m
                LEFT JOIN inbox_message i ON i.consumer=m.topic AND i.message_id=m.id
            """)
                )
            ).all()
            assert set(rows) == {
                ("knowfeed.crawl.v1", True),
                ("knowfeed.index.v1", False),
            }

    finally:
        async with engine.begin() as c:
            await c.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await engine.dispose()


async def test_older_and_unattributed_receipts_survive_without_publication():
    engine, schema = await _schema(_upto(WEB)[:-1])
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text("""
                INSERT INTO supply_original(id,sha256,channel_id,channel_doc_id,source_url,media_type,
                    size_bytes,object_key,meta,fetched_at,delivered_at,knowbase_material_id,knowbase_version_no)
                SELECT gen_random_uuid(),repeat(n::text,64),CASE WHEN n<3 THEN 'cninfo' ELSE 'missing' END,
                    'doc','https://example.test/doc','text/plain',1,'key','{}',now(),now()+n*interval '1 hour','material-'||n,n
                FROM generate_series(1,3) n
            """)
            )
            await connection.run_sync(_run, [WEB])
            active = await connection.execute(
                text(
                    "SELECT knowbase_material_id,owner_subject FROM supply_original_delivery"
                )
            )
            assert active.all() == [("material-2", "public:disclosure")]
            detached = await connection.execute(
                text(
                    "SELECT material_id FROM migration_0022_original_receipt ORDER BY material_id"
                )
            )
            assert detached.scalars().all() == ["material-1", "material-3"]
            await connection.run_sync(_run, [WEB], "downgrade")
            restored = await connection.execute(
                text(
                    "SELECT knowbase_material_id,knowbase_version_no FROM supply_original ORDER BY 1"
                )
            )
            assert restored.all() == [
                ("material-1", 1),
                ("material-2", 2),
                ("material-3", 3),
            ]
    finally:
        async with engine.begin() as connection:
            await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await engine.dispose()


async def test_previously_imported_orphan_receipts_keep_all_identities_but_are_unavailable():
    fix = next((ROOT / "alembic/versions").glob("*0027_quarantine*"))
    engine, schema = await _schema(_upto(fix)[:-1])
    try:
        async with engine.begin() as connection:
            await connection.execute(
                text("""
                WITH original AS (
                    INSERT INTO supply_original(id,sha256,channel_id,channel_doc_id,source_url,media_type,
                        size_bytes,object_key,meta,fetched_at)
                    VALUES(gen_random_uuid(),repeat('a',64),'missing','doc','','text/plain',1,'key','{}',now())
                    RETURNING id
                )
                INSERT INTO supply_original_delivery(id,original_id,channel_id,channel_doc_id,zone,
                   owner_subject,knowbase_material_id,knowbase_version_no,readings,delivered_at)
                SELECT gen_random_uuid(),id,'missing','doc-'||n,'disclosure','public:disclosure',
                    'material-'||n,n,'[]',now() FROM original CROSS JOIN generate_series(1,2) n
            """)
            )
            await connection.run_sync(_run, [fix])
            rows = await connection.execute(
                text(
                    "SELECT knowbase_material_id,source_verified FROM supply_original_delivery ORDER BY 1"
                )
            )
            assert rows.all() == [("material-1", False), ("material-2", False)]
    finally:
        async with engine.begin() as connection:
            await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await engine.dispose()
