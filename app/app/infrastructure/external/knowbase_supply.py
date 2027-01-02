"""调 knowbase 的供给接口（关系 `user-data-supply`，SDD 0043、0047）。

这条关系有自己的服务身份（10-29 Fable 回执第 2 条：部署里一个服务应用只有一个 scope，
knowbase 的接收端绑定从调用方的 service_clients 推出来，不能借入库那份身份）：
`KNOWBASE_INTERNAL_URL` 加 `KNOWBASE_USER_DATA_SUPPLY_SERVICE_{CLIENT_ID,CLIENT_SECRET,
SCOPE,DISCOVERY_URL,BACKCHANNEL_ENDPOINT}`，读法同 knowbench、knowlab 的
`service_relation("knowbase", "user-data-supply")`；缺一项就是没开。

凭加工授权读原件走另一条关系 `user-data-read`（knowbase 的读接口只认这个 scope；一个服务
应用只有一个 scope，所以另有一份身份）：`KNOWBASE_USER_DATA_READ_SERVICE_{CLIENT_ID,
CLIENT_SECRET,SCOPE,DISCOVERY_URL,BACKCHANNEL_ENDPOINT}`，scope `knowbase:user-data-read`
（`HttpKnowbaseReader`，本人上传或质检补做的加工用）。
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from functools import lru_cache
from typing import Any, Protocol
from urllib.parse import quote, urlsplit
from uuid import UUID

import httpx
from pydantic import TypeAdapter, ValidationError

from app.domain.original_evidence import Origin
from app.domain.processing_order import (
    CollectedOriginalRead,
    CopyCheck,
    CopyReceipt,
    HandoffItem,
    HandoffResult,
    ProcessingOrder,
    ProcessingProgress,
    PublicOriginalRead,
    ReferencesRead,
    RoundAcceptance,
    RoundDelivery,
    SourceReturn,
)
from app.domain.supply.models import SupplyError
from app.infrastructure.external.service_token import (
    ServiceNotConfigured,
    ServiceTokenProvider,
)
from core.config import get_settings

SUPPLY_SCOPE = "knowbase:user-data-supply"
READ_SCOPE = "knowbase:user-data-read"
SUPPLY_PATH = "/api/internal/v2/user-data"


def _unknown() -> SupplyError:
    return SupplyError(409, "original_unknown", "check the original handoff")


class SupplyToken(Protocol):
    async def get_token(self) -> str: ...


@dataclass
class HttpKnowbase:
    base_url: str
    tokens: SupplyToken
    timeout_seconds: float
    transport: httpx.AsyncBaseTransport | None = None  # 测试换成记录请求的

    async def check_confirmation(
        self, confirmation_id: str, subject: str
    ) -> dict[str, Any]:
        return await self._call(
            "GET",
            f"/service/confirmations/{confirmation_id}",
            params={"subject": subject},
        )

    async def deliver_collected(
        self,
        *,
        channel: str,
        origin: Origin,
        channel_doc_id: str,
        name: str,
        content: bytes,
        license: str,
        source_url: str,
        beneficiaries: list[dict[str, object]],
        default_description: dict[str, object] | None = None,
    ) -> list[CollectedOriginalRead]:
        """为用户采集的一份原件（0045 第 3.5 节「非公开的内容只存一份、每个用户各得一份
        自己名下的资料」）：`POST /service/collected-originals`，查询参数写渠道、渠道内编号、
        渠道审定的许可档、出处、文件名；multipart：`file` 是原件字节，`beneficiaries`
        是 JSON `[{subject, prefill, item_ref, basis}]`（预填的描述只用在这个人自己那份），
        `default_description` 是渠道条目给的未确认候选描述（`confirmed: false`）。回
        `[{subject, item_ref, material_id, version_no, created, sha256}]`。读法按原交接另查。"""
        data: dict[str, str] = {
            "beneficiaries": json.dumps(beneficiaries, ensure_ascii=False)
        }
        if default_description is not None:
            data["default_description"] = json.dumps(
                default_description, ensure_ascii=False
            )
        body = await self._deliver(
            origin,
            "/service/collected-originals",
            params=[
                ("channel", channel),
                ("channel_doc_id", channel_doc_id),
                ("name", name),
                ("license", license),
                ("source_url", source_url),
            ],
            files={"file": (name, content, "application/octet-stream")},
            data=data,
        )
        # A response to a multi-user handoff must account for every request
        # exactly once before even one beneficiary may proceed to processing.
        expected = {(b["subject"], b["item_ref"]) for b in beneficiaries}
        try:
            receipts = TypeAdapter(list[CollectedOriginalRead]).validate_python(body)
        except ValidationError:
            raise _unknown() from None
        if not expected or len(receipts) != len(expected):
            raise _unknown()
        digest = hashlib.sha256(content).hexdigest()
        for row in receipts:
            line = (row.subject, row.item_ref)
            if row.sha256 != digest or line not in expected:
                raise _unknown()
            expected.remove(line)
        return receipts

    async def check_subscription(
        self, subscription_id: str, revision: int, subject: str
    ) -> dict[str, Any] | None:
        """订阅范围同意还在不在（knowbase `GET /service/subscriptions/{订阅}/revisions/{修订}`，
        关系 user-data-supply）：撤了回 None；因到期失效回 `{"status": "expired"}`（三审第 10 条）。"""
        try:
            receipt = await self._call(
                "GET",
                f"/service/subscriptions/{quote(subscription_id, safe='')}"
                f"/revisions/{int(revision)}",
                params={"subject": subject},
            )
        except SupplyError as exc:
            if exc.code in ("subscription_expired", "consent_expired"):
                return {"status": "expired", "code": exc.code}
            if exc.status == 404:
                return None
            raise
        try:
            start = date.fromisoformat(receipt["starts_on"])
            end = date.fromisoformat(receipt["ends_on"])
            if (
                receipt["subscription_id"] != subscription_id
                or type(receipt["revision"]) is not int
                or receipt["revision"] != revision
                or end < start
            ):
                raise ValueError("mismatched subscription receipt")
        except (KeyError, TypeError, ValueError) as exc:
            raise SupplyError(
                503, "knowbase_error", "invalid subscription receipt"
            ) from exc
        return receipt

    async def deliver_public(
        self,
        *,
        channel: str,
        origin: Origin,
        channel_doc_id: str,
        name: str,
        content: bytes,
        subject: str | None,
        doc_type: str,
        period_start: date | None,
        period_end: date | None,
        edition: str,
        topics: tuple[str, ...],
        disclosed_on: str | None,
        source_url: str,
    ) -> PublicOriginalRead:
        """交一份法定披露（审核定为 `disclosure` 区的渠道取来的）：进公开原件层，许可由
        knowbase 定为「可以经专家给别人用」。描述按渠道给的，不带任何用户的预填。"""
        params: list[tuple[str, str]] = [
            ("channel", channel),
            ("channel_doc_id", channel_doc_id),
            ("name", name),
            ("doc_type", doc_type),
            ("edition", edition),
            ("source_url", source_url),
        ]
        if subject:
            params.append(("subject", subject))
        params += [("topics", t) for t in topics]
        for field, value in (
            ("period_start", period_start),
            ("period_end", period_end),
        ):
            if value is not None:
                params.append((field, value.isoformat()))
        if disclosed_on:
            params.append(("disclosed_on", disclosed_on))
        body = await self._deliver(
            origin, "/service/public-originals", params=params, content=content
        )
        try:
            receipt = PublicOriginalRead.model_validate(body)
        except ValidationError:
            raise _unknown() from None
        if receipt.sha256 != hashlib.sha256(content).hexdigest():
            raise _unknown()
        return receipt

    async def add_references(
        self, material_id: str, version_no: int, references: Sequence[tuple[str, str]]
    ) -> int:
        lines = list(dict.fromkeys(references))
        try:
            body = await self._call(
                "POST",
                f"/service/public-originals/{material_id}/references",
                json_body={
                    "version_no": version_no,
                    "references": [{"subject": s, "ref": r} for s, r in lines],
                },
            )
            result = ReferencesRead.model_validate(body)
        except (httpx.TransportError, ValidationError, TimeoutError):
            raise _unknown() from None
        except SupplyError as exc:
            if exc.status in (400, 401, 403, 409, 422):
                raise SupplyError(
                    409, "original_review", "public reference refused"
                ) from exc
            raise _unknown() from exc
        if result.recorded != len(lines):
            raise _unknown()
        return result.recorded

    async def processing_grant(self, order: ProcessingOrder) -> str:
        body = await self._call(
            "POST", "/processing/grants", json_body=order.model_dump(mode="json")
        )
        grant = body.get("grant_id")
        items = body.get("items")
        if (
            not isinstance(grant, str)
            or not grant
            or body.get("ref") != f"reading:{order.operation}"
            or body.get("beneficiary") != order.owner
            or body.get("process") != "processing"
            or body.get("executor_app") != "knowfeed"
            or body.get("revoked_at") is not None
            or not isinstance(items, list)
            or len(items) != 1
            or not isinstance(items[0], dict)
            or items[0].get("material_id") != order.material_id
            or items[0].get("version_no") != order.version_no
            or items[0].get("basis") != "processing"
            or items[0].get("content_owner") != order.owner
        ):
            raise _unknown()
        return grant

    async def pending_copies(self, after: UUID, limit: int) -> list[CopyCheck]:
        return TypeAdapter(list[CopyCheck]).validate_python(
            await self._send(
                "GET",
                "/supply-checks",
                params=dict(after=str(after), limit=str(limit)),
            )
        )

    async def send_copy(self, proof: CopyReceipt) -> CopyReceipt:
        return CopyReceipt.model_validate(
            await self._send(
                "POST",
                f"/supply-checks/{proof.check.operation}",
                json_body=proof.model_dump(mode="json"),
            )
        )

    async def copy_receipt(self, operation: UUID) -> CopyReceipt | None:
        body = await self._send("GET", f"/supply-checks/{operation}")
        return CopyReceipt.model_validate(body) if body is not None else None

    async def send_round(self, proof: RoundDelivery) -> RoundAcceptance:
        body = await self._send(
            "POST",
            f"/supply-checks/rounds/{proof.event}",
            json_body=proof.model_dump(mode="json"),
        )
        return RoundAcceptance.model_validate(body)

    async def round_receipt(self, event: UUID) -> RoundAcceptance | None:
        body = await self._send("GET", f"/supply-checks/rounds/{event}")
        return RoundAcceptance.model_validate(body) if body is not None else None

    async def source_returns(self, after: int, limit: int) -> list[SourceReturn]:
        try:
            body = await self._send(
                "GET",
                "/processing/returns",
                params={"after": str(after), "limit": str(limit)},
            )
            rows = TypeAdapter(list[SourceReturn]).validate_python(body)
        except (httpx.TransportError, ValidationError) as exc:
            raise _unknown() from exc
        if len(rows) > limit:
            raise _unknown()
        for row in rows:
            if row.sequence <= after:
                raise _unknown()
            after = row.sequence
        return rows

    async def pending_processing(self, limit: int) -> list[ProcessingOrder]:
        body = await self._send(
            "GET", "/processing/pending", params={"limit": str(limit)}
        )
        try:
            return TypeAdapter(list[ProcessingOrder]).validate_python(body)
        except ValidationError:
            raise _unknown() from None

    async def withdraw_processing(self, order: ProcessingOrder) -> None:
        result = await self._call(
            "POST", "/processing/withdrawals", json_body=order.model_dump(mode="json")
        )
        self._verified_status(order, result)

    async def handoff_readings(self, item: HandoffItem) -> HandoffResult:
        try:
            body = await self._send(
                "GET", f"/processing/handoffs/{item.handoff}", check=item
            )
            result = HandoffResult.model_validate(body)
        except (httpx.TransportError, ValidationError) as error:
            raise _unknown() from error
        if not result.matches(item):
            raise _unknown()
        return result

    async def processing_progress(self, order: ProcessingOrder) -> str:
        body = await self._call("GET", f"/processing/attempts/{order.operation}")
        return self._verified_status(order, body)

    @staticmethod
    def _verified_status(order: ProcessingOrder, body: dict[str, Any]) -> str:
        try:
            progress = ProcessingProgress.model_validate(body)
        except ValidationError:
            raise _unknown() from None
        if progress.model_dump(exclude={"status"}) != order.model_dump():
            raise _unknown()
        return progress.status

    async def write_text(
        self,
        grant_id: str,
        processor_version: str,
        body: str,
        *,
        title: str | None,
        published_on: date | None,
    ) -> dict[str, Any]:
        """正文：请求体是 UTF-8 文字，可带标题、发布日期（knowbase 契约「读法写回格式」）。"""
        params = {"processor_version": processor_version}
        if title:
            params["title"] = title[:500]
        if published_on is not None:
            params["published_on"] = published_on.isoformat()
        return await self._call(
            "POST",
            f"/processing/grants/{grant_id}/renditions/text",
            params=params,
            content=body.encode("utf-8"),
        )

    async def write_pages(
        self, grant_id: str, processor_version: str, pages: list[dict[str, object]]
    ) -> dict[str, Any]:
        return await self._call(
            "POST",
            f"/processing/grants/{grant_id}/renditions/pages",
            params={"processor_version": processor_version},
            content=json.dumps(pages, ensure_ascii=False).encode("utf-8"),
        )

    async def write_failed(
        self, grant_id: str, kind: str, processor_version: str, reason: str
    ) -> dict[str, Any]:
        return await self._call(
            "POST",
            f"/processing/grants/{grant_id}/renditions/{kind}",
            params={"processor_version": processor_version, "failed_reason": reason},
        )

    async def write_facts(
        self,
        grant_id: str,
        processor_version: str,
        raw: list[dict[str, object]],
        *,
        problems: list[str],
    ) -> dict[str, Any]:
        return await self._call(
            "POST",
            f"/processing/grants/{grant_id}/facts",
            json_body={
                "processor_version": processor_version,
                "raw": raw,
                "problems": problems,
            },
        )

    async def _call(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, str] | list[tuple[str, str]] | None = None,
        json_body: dict[str, Any] | None = None,
        content: bytes | None = None,
    ) -> dict[str, Any]:
        body = await self._send(
            method, path, params=params, json_body=json_body, content=content
        )
        return body if isinstance(body, dict) else {}

    async def _deliver(
        self,
        origin: Origin,
        path: str,
        *,
        params: list[tuple[str, str]],
        content: bytes | None = None,
        files: dict[str, tuple[str, bytes, str]] | None = None,
        data: dict[str, str] | None = None,
    ) -> object:
        try:
            return await self._send(
                "POST",
                path,
                params=params,
                content=content,
                files=files,
                data=data,
                origin=origin,
            )
        except (httpx.TransportError, TimeoutError):
            raise _unknown() from None
        except SupplyError as exc:
            if exc.status >= 500 or exc.status in (404, 405, 408):
                raise _unknown() from None
            raise

    async def _send(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, str] | list[tuple[str, str]] | None = None,
        json_body: dict[str, Any] | None = None,
        content: bytes | None = None,
        files: dict[str, Any] | None = None,
        data: dict[str, str] | None = None,
        origin: Origin | None = None,
        check: HandoffItem | None = None,
    ) -> Any:
        try:
            token = await self.tokens.get_token()
        except (httpx.HTTPError, RuntimeError, ValueError, TimeoutError) as exc:
            raise SupplyError(
                503, "knowbase_identity", "service identity unavailable"
            ) from exc
        async with httpx.AsyncClient(
            timeout=self.timeout_seconds, transport=self.transport
        ) as client:
            response = await client.request(
                method,
                self.base_url.rstrip("/") + path,
                params=tuple(params) if isinstance(params, list) else params,
                json=json_body,
                content=content,
                files=files,
                data=data,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json",
                    **(origin.header() if origin else {}),
                    **({"X-SunMoon-Item": check.encoded()} if check else {}),
                },
            )
        try:
            body = response.json()
        except ValueError:
            body = {}
        if 300 <= response.status_code < 400:
            raise _unknown()
        if response.status_code >= 400:
            code = body.get("code") if isinstance(body, dict) else None
            # knowbase 说「不对」的照实转；它暂时不可用的标成可重试
            status = response.status_code if response.status_code < 500 else 503
            raise SupplyError(status, str(code or "knowbase_error"), "knowbase refused")
        return body


@dataclass
class HttpKnowbaseReader:
    """凭加工授权读原件、用完交还（关系 `user-data-read`）。"""

    base_url: str
    tokens: SupplyToken
    timeout_seconds: float
    transport: httpx.AsyncBaseTransport | None = None

    async def content(
        self, grant_id: str, material_id: str, version_no: int
    ) -> tuple[bytes, str]:
        response = await self._request(
            "GET",
            f"/run-grants/{grant_id}/materials/{material_id}/content",
            params={"version_no": str(version_no)},
        )
        media_type = response.headers.get("content-type", "application/octet-stream")
        return response.content, media_type

    async def release(self, grant_id: str) -> None:
        await self._request("POST", f"/run-grants/{grant_id}/release")

    async def _request(
        self, method: str, path: str, *, params: dict[str, str] | None = None
    ) -> httpx.Response:
        token = await self.tokens.get_token()
        async with httpx.AsyncClient(
            timeout=self.timeout_seconds, transport=self.transport
        ) as client:
            response = await client.request(
                method,
                self.base_url.rstrip("/") + path,
                params=params,
                headers={"Authorization": f"Bearer {token}"},
            )
        if response.status_code >= 400:
            try:
                body = response.json()
            except ValueError:
                body = {}
            code = body.get("code") if isinstance(body, dict) else None
            status = response.status_code if response.status_code < 500 else 503
            raise SupplyError(status, str(code or "knowbase_error"), "knowbase refused")
        return response


def supply_relation(environ: Mapping[str, str] | None = None) -> dict[str, str] | None:
    """这条关系配全了才返回；缺任何一项、scope 不对、内部地址不是 https 就是没开。"""
    return knowbase_relation("user-data-supply", SUPPLY_SCOPE, environ)


def read_relation(environ: Mapping[str, str] | None = None) -> dict[str, str] | None:
    """凭授权读的那条关系（`user-data-read`），读法同上。"""
    return knowbase_relation("user-data-read", READ_SCOPE, environ)


def knowbase_relation(
    relation: str, scope: str, environ: Mapping[str, str] | None = None
) -> dict[str, str] | None:
    env = os.environ if environ is None else environ
    prefix = "KNOWBASE_" + relation.upper().replace("-", "_") + "_SERVICE_"
    values = {
        "internal_url": env.get("KNOWBASE_INTERNAL_URL", "").strip(),
        "client_id": env.get(prefix + "CLIENT_ID", "").strip(),
        "client_secret": env.get(prefix + "CLIENT_SECRET", "").strip(),
        "scope": env.get(prefix + "SCOPE", "").strip(),
        "discovery_url": env.get(prefix + "DISCOVERY_URL", "").strip(),
        "backchannel_endpoint": env.get(prefix + "BACKCHANNEL_ENDPOINT", "").strip(),
    }
    if not all(values.values()) or values["scope"] != scope:
        return None
    if urlsplit(values["internal_url"]).scheme != "https":
        return None
    return values


@lru_cache(maxsize=1)
def get_knowbase_supply() -> HttpKnowbase:
    settings = get_settings()
    relation = supply_relation()
    if relation is None:
        raise ServiceNotConfigured(
            "knowbase user-data-supply relation is not configured"
        )
    return HttpKnowbase(
        base_url=relation["internal_url"].rstrip("/") + SUPPLY_PATH,
        tokens=ServiceTokenProvider(settings, relation),
        timeout_seconds=settings.knowbase_supply_timeout_seconds,
    )


@lru_cache(maxsize=1)
def get_knowbase_reader() -> HttpKnowbaseReader:
    settings = get_settings()
    relation = read_relation()
    if relation is None:
        raise ServiceNotConfigured("knowbase user-data-read relation is not configured")
    return HttpKnowbaseReader(
        base_url=relation["internal_url"].rstrip("/") + SUPPLY_PATH,
        tokens=ServiceTokenProvider(settings, relation),
        timeout_seconds=settings.knowbase_supply_timeout_seconds,
    )
