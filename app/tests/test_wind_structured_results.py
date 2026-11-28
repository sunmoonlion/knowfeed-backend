"""同一份业务结果换载体后，适配器仍应作同样的判断。"""

import json

import httpx
import pytest
from pydantic import SecretStr

from app.domain.supply.models import SupplyError
from app.infrastructure.external.wind import HttpWind
from tests.test_wind_mcp import Server


async def call(result):
    client = HttpWind(
        SecretStr("synthetic-key"), transport=httpx.MockTransport(Server(result=result))
    )
    return await client.call(
        "financial_docs", "get_company_announcements", {"question": "synthetic"}
    )


async def test_business_error_has_same_outcome_in_both_carriers():
    failure = {"mcp_tool_error_code": 5, "mcp_tool_error_msg": "积分不足"}
    with pytest.raises(SupplyError) as exc:
        await call(
            {
                "content": [
                    {"type": "text", "text": json.dumps(failure, ensure_ascii=False)}
                ]
            }
        )
    assert exc.value.code == "provider_quota_exhausted"
    structured = {"structuredContent": failure}
    with pytest.raises(SupplyError) as exc:
        await call(structured)
    assert exc.value.code == "provider_quota_exhausted"


async def test_display_and_structured_data_conflict():
    payload = {
        "content": [{"type": "text", "text": "暂无数据"}],
        "structuredContent": {"data": {"rows": [{"value": 12}]}},
    }
    with pytest.raises(SupplyError) as exc:
        await call(payload)
    assert exc.value.code == "provider_response_conflict"


async def test_catalog_reads_next_page_before_selecting_tool():
    server = Server()
    pages = []

    def paged(request):
        body = json.loads(request.content)
        if body["method"] == "tools/list":
            pages.append(body["params"])
            if len(pages) == 1:
                return httpx.Response(
                    200,
                    json={
                        "jsonrpc": "2.0",
                        "id": body["id"],
                        "result": {"tools": [], "nextCursor": "more"},
                    },
                )
        return server(request)

    client = HttpWind(SecretStr("synthetic-key"), transport=httpx.MockTransport(paged))
    assert await client.call(
        "financial_docs", "get_company_announcements", {"question": "fixture"}
    )
    assert pages == [{}, {"cursor": "more"}]
