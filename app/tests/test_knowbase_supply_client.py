"""knowfeed 调 knowbase 供给接口的请求形状：路径、参数、请求体照 knowbase 的接口与模型。

knowbase 那边的路由：`user_library_routes.py`（公开原件、引用）、`user_run_routes.py`
（加工授权、读法）、`user_fact_routes.py`（事实）、`user_resolution_routes.py`（核确认）。
"""

from __future__ import annotations

import hashlib
import json
from datetime import date
from uuid import UUID

import httpx
import pytest

from app.domain.original_evidence import Origin, RelatedPublication
from app.domain.processing_order import FACTS_VERSION, ProcessingOrder
from app.domain.supply.models import DescriptionKey, SupplyError
from app.infrastructure.external.knowbase_supply import HttpKnowbase

KEY = DescriptionKey("000858.SZ", "annual_report", date(2025, 1, 1), date(2025, 12, 31))


class Tokens:
    async def get_token(self):
        return "service-token"


def client(handler) -> tuple[HttpKnowbase, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    return (
        HttpKnowbase(
            "http://knowbase/api/internal/v2/user-data",
            Tokens(),
            5,
            transport=httpx.MockTransport(record),
        ),
        seen,
    )


def offer():
    return ProcessingOrder(
        owner="public:disclosure",
        material_id="m-1",
        version_no=1,
        kind="pages",
        rule="pages-pdfplumber-1",
        operation=UUID(int=43),
        handoff=UUID(int=2),
    )


def grant_for(order, key):
    return dict(
        grant_id=key,
        ref=f"reading:{order.operation}",
        beneficiary=order.owner,
        process="processing",
        executor_app="knowfeed",
        revoked_at=None,
        items=[
            dict(
                material_id=order.material_id,
                version_no=order.version_no,
                basis="processing",
                content_owner=order.owner,
            )
        ],
    )


async def test_requests_follow_the_knowbase_endpoints():
    replies = {
        "/service/public-originals": {
            "material_id": "m-1",
            "version_no": 1,
            "sha256": hashlib.sha256(b"%PDF-1.7").hexdigest(),
            "created": True,
        },
        "/service/public-originals/m-1/references": {"recorded": 2},
        "/processing/grants": grant_for(offer(), "g-1"),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/internal/v2/user-data")
        return httpx.Response(201, json=replies.get(path, {}))

    kb, seen = client(handler)
    made = await kb.deliver_public(
        origin=Origin(
            handoff=UUID(int=2),
            kind="periodic",
            issuer="000858.SZ",
            publication="1",
            revision="1",
            evidence="archive-2",
        ),
        channel="cninfo",
        channel_doc_id="000858:annual_report:2025",
        name="五粮液2025年年度报告.pdf",
        content=b"%PDF-1.7",
        subject=KEY.subject,
        doc_type=KEY.doc_type,
        period_start=KEY.period_start,
        period_end=KEY.period_end,
        edition="full",
        topics=(),
        disclosed_on="2026-04-25",
        source_url="http://static.cninfo.com.cn/x.PDF",
    )
    assert made.created is True
    deliver = seen[0]
    assert (
        Origin.model_validate_json(deliver.headers["X-SunMoon-Origin"]).kind
        == "periodic"
    )
    assert deliver.method == "POST" and deliver.content == b"%PDF-1.7"
    assert dict(deliver.url.params) == {
        "channel": "cninfo",
        "channel_doc_id": "000858:annual_report:2025",
        "name": "五粮液2025年年度报告.pdf",
        "subject": "000858.SZ",
        "doc_type": "annual_report",
        "edition": "full",
        "source_url": "http://static.cninfo.com.cn/x.PDF",
        "period_start": "2025-01-01",
        "period_end": "2025-12-31",
        "disclosed_on": "2026-04-25",
    }
    # 公告：不带报告期，事项一项一个参数（knowbase 收 topics 列表）
    await kb.deliver_public(
        origin=Origin(
            handoff=UUID(int=3),
            kind="publication",
            issuer="000858.SZ",
            publication="2",
            revision="2",
            evidence="archive-3",
            related=RelatedPublication(
                kind="erratum", publication="1", revision="1", edition="full"
            ),
        ),
        channel="cninfo",
        channel_doc_id="000858:announcement:1",
        name="回购.pdf",
        content=b"%PDF-1.7",
        subject="000858.SZ",
        doc_type="interim_announcement",
        period_start=None,
        period_end=None,
        edition="full",
        topics=("equity", "supervision"),
        disclosed_on="2026-05-01",
        source_url="http://static.cninfo.com.cn/y.PDF",
    )
    announced = seen.pop(1)
    linked = Origin.model_validate_json(announced.headers["X-SunMoon-Origin"])
    assert (
        linked.related and linked.related.publication == "1" and not linked.correction
    )
    assert "related" not in json.loads(deliver.headers["X-SunMoon-Origin"])
    assert announced.url.params.get_list("topics") == ["equity", "supervision"]
    assert "period_end" not in announced.url.params
    assert deliver.headers["Authorization"] == "Bearer service-token"

    assert (
        await kb.add_references(
            "m-1",
            1,
            [
                ("alice", "demand:d:c1"),
                ("bob", "demand:d:c2"),
                ("alice", "demand:d:c1"),
            ],
        )
        == 2
    )
    assert json.loads(seen[1].content) == {
        "version_no": 1,
        "references": [
            {"subject": "alice", "ref": "demand:d:c1"},
            {"subject": "bob", "ref": "demand:d:c2"},
        ],
    }
    assert await kb.processing_grant(offer()) == "g-1"
    assert json.loads(seen[2].content) == offer().model_dump(mode="json")
    await kb.write_pages("g-1", offer().rule, [{"page": 1, "text": "x"}])
    assert seen[3].url.path.endswith("/processing/grants/g-1/renditions/pages")
    assert dict(seen[3].url.params) == {"processor_version": offer().rule}
    assert json.loads(seen[3].content) == [{"page": 1, "text": "x"}]
    table = offer().model_copy(
        update=dict(kind="table", rule=FACTS_VERSION, operation=UUID(int=44))
    )
    replies["/processing/grants"] = grant_for(table, "g-2")
    assert await kb.processing_grant(table) == "g-2"
    await kb.write_failed("g-2", table.kind, table.rule, "scanned")
    assert seen[5].url.path.endswith("/processing/grants/g-2/renditions/table")
    assert dict(seen[5].url.params) == {
        "processor_version": table.rule,
        "failed_reason": "scanned",
    }
    retry = table.model_copy(update=dict(operation=UUID(int=45), handoff=UUID(int=3)))
    replies["/processing/grants"] = grant_for(retry, "g-3")
    assert await kb.processing_grant(retry) == "g-3"
    await kb.write_facts(
        "g-3", retry.rule, [{"label": "营业收入", "unit": "元"}], problems=[]
    )
    assert seen[7].url.path.endswith("/processing/grants/g-3/facts")
    assert json.loads(seen[7].content) == {
        "processor_version": retry.rule,
        "raw": [{"label": "营业收入", "unit": "元"}],
        "problems": [],
    }
    await kb.check_confirmation("conf-1", "alice")
    assert seen[8].method == "GET"
    assert seen[8].url.path.endswith("/service/confirmations/conf-1")
    assert dict(seen[8].url.params) == {"subject": "alice"}


async def test_refusals_keep_their_code_and_outages_become_retryable():
    kb, _ = client(lambda r: httpx.Response(403, json={"code": "service_scope_denied"}))
    with pytest.raises(SupplyError) as caught:
        await kb.processing_grant(offer())
    assert (caught.value.status, caught.value.code) == (403, "service_scope_denied")
    down, _ = client(lambda r: httpx.Response(502, text="bad gateway"))
    with pytest.raises(SupplyError) as caught:
        await down.processing_grant(offer())
    assert caught.value.status == 503  # 作业按可重试处理


async def test_processing_uploads_pending_list_grant_text_and_reading_by_grant():
    """上传资料的加工（0045 第 3.4 节）：待加工清单、本人的加工授权、正文写回（knowbase 契约
    「读法写回格式」：UTF-8 文字，可带 title、published_on）、凭授权读原件与交还。"""

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api/internal/v2/user-data")
        if path == "/processing/pending":
            return httpx.Response(200, json=[order.model_dump(mode="json")])
        if path == "/processing/grants":
            return httpx.Response(
                201,
                json=grant_for(order, "g-9"),
            )
        return httpx.Response(201, json={})

    order = ProcessingOrder(
        owner="alice",
        material_id="m-9",
        version_no=2,
        kind="text",
        rule="text-1",
        operation=UUID("25b57874-24dd-464e-ba41-5df8812d1034"),
    )
    kb, seen = client(handler)
    assert await kb.pending_processing(50) == [order]
    assert dict(seen[0].url.params) == {"limit": "50"}
    assert await kb.processing_grant(order) == "g-9"
    assert json.loads(seen[1].content) == order.model_dump(mode="json")
    await kb.write_text(
        "g-9", "text-1", "正文", title="标题", published_on=date(2026, 10, 1)
    )
    assert seen[2].url.path.endswith("/processing/grants/g-9/renditions/text")
    assert dict(seen[2].url.params) == {
        "processor_version": "text-1",
        "title": "标题",
        "published_on": "2026-10-01",
    }
    assert seen[2].content == "正文".encode()
    await kb.write_text("g-9", "text-1", "正文", title=None, published_on=None)
    assert dict(seen[3].url.params) == {"processor_version": "text-1"}


async def test_the_reader_reads_content_by_grant_and_releases_it():
    from app.infrastructure.external.knowbase_supply import HttpKnowbaseReader

    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if "/run-grants/g-0/" in request.url.path:
            return httpx.Response(404, json={"code": "grant_not_found"})
        if request.url.path.endswith("/content"):
            return httpx.Response(
                200, content=b"%PDF-1.7", headers={"content-type": "application/pdf"}
            )
        if request.url.path.endswith("/release"):
            return httpx.Response(204)
        return httpx.Response(404, json={"code": "grant_not_found"})

    reader = HttpKnowbaseReader(
        "http://knowbase/api/internal/v2/user-data",
        Tokens(),
        5,
        transport=httpx.MockTransport(handler),
    )
    assert await reader.content("g-9", "m-9", 2) == (b"%PDF-1.7", "application/pdf")
    assert seen[0].url.path == (
        "/api/internal/v2/user-data/run-grants/g-9/materials/m-9/content"
    )
    assert dict(seen[0].url.params) == {"version_no": "2"}
    await reader.release("g-9")
    assert (seen[1].method, seen[1].url.path) == (
        "POST",
        "/api/internal/v2/user-data/run-grants/g-9/release",
    )
    with pytest.raises(SupplyError) as caught:
        await reader.content("g-0", "m-0", 1)
    assert (caught.value.status, caught.value.code) == (404, "grant_not_found")


@pytest.mark.parametrize(
    "bad", [[], {}, {"revision": True}, {"subscription_id": "wrong"}, {"ends_on": ""}]
)
async def test_subscription_read_requires_the_requested_consent(bad):
    valid = {
        "subscription_id": "sub-1",
        "revision": 1,
        "starts_on": "2026-01-01",
        "ends_on": "2026-12-01",
    }
    body = valid | bad if isinstance(bad, dict) and bad else bad
    kb, _ = client(lambda r: httpx.Response(200, json=body))
    with pytest.raises(SupplyError) as error:
        await kb.check_subscription("sub-1", 1, "owner")
    assert error.value.status == 503

    kb, _ = client(lambda r: httpx.Response(200, json=valid))
    assert await kb.check_subscription("sub-1", 1, "owner") == valid


@pytest.mark.parametrize(
    "outcome",
    [
        "dropped",
        "unavailable",
        "malformed",
        "conflict",
        "partial",
        "foreign",
        "duplicate",
        "invalid",
    ],
)
async def test_unknown_receipt_cannot_be_resubmitted(outcome):
    def receive(req):
        if outcome == "dropped":
            raise httpx.ReadError("lost", request=req)
        if outcome == "unavailable":
            return httpx.Response(503)
        if outcome == "conflict":
            return httpx.Response(409, json={"code": "original_review"})
        sample = dict(
            subject="alice",
            item_ref="line-1",
            sha256=hashlib.sha256(b"a,b").hexdigest(),
            material_id="m1",
            version_no=1,
            created=True,
        )
        if outcome == "partial":
            return httpx.Response(201, json=[])
        if outcome == "foreign":
            return httpx.Response(201, json=[dict(sample, subject="bob")])
        if outcome == "duplicate":
            return httpx.Response(201, json=[sample, sample])
        if outcome == "invalid":
            return httpx.Response(201, json=[dict(sample, version_no=True)])
        return httpx.Response(201, json={"other": 1})

    kb, seen = client(receive)
    with pytest.raises(SupplyError) as err:
        await kb.deliver_collected(
            origin=Origin(handoff=UUID(int=1), kind="response", evidence="request"),
            channel="sample",
            channel_doc_id="receipt-1",
            name="sample.csv",
            content=b"a,b",
            license="self",
            source_url="https://example.test/a",
            beneficiaries=[{"subject": "alice", "item_ref": "line-1"}],
        )
    assert len(seen) == 1
    assert err.value.status == 409
    assert err.value.code == (
        "original_review" if outcome == "conflict" else "original_unknown"
    )


async def test_public_receipt_for_other_bytes_never_advances_processing():
    kb, seen = client(
        lambda _: httpx.Response(
            201,
            json={
                "material_id": "other-original",
                "version_no": 1,
                "created": True,
                "sha256": "b" * 64,
            },
        )
    )
    with pytest.raises(SupplyError) as err:
        await kb.deliver_public(
            origin=Origin(
                handoff=UUID(int=4),
                kind="periodic",
                issuer="demo",
                publication="annual",
                revision="1",
                evidence="sample",
            ),
            channel="sample",
            channel_doc_id="report",
            name="test.csv",
            content=b"a,b",
            subject=KEY.subject,
            doc_type=KEY.doc_type,
            period_start=KEY.period_start,
            period_end=KEY.period_end,
            edition="full",
            topics=(),
            disclosed_on="2026-04-25",
            source_url="https://example.test/archive",
        )
    assert len(seen) == 1
    assert err.value.code == "original_unknown"
