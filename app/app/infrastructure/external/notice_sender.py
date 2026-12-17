"""Confirm the original inbox receipt first. Only an explicit absence permits POST."""

import os
import ssl
from collections.abc import Awaitable, Callable
from urllib.parse import urlsplit

import httpx
from pydantic import ValidationError

from app.application.dto.supply_delivery import ENDPOINT, SCOPE, Notice, Receipt
from app.infrastructure.external.knowbase_app import ServiceTokenProvider
from app.infrastructure.external.knowbase_supply import supply_settings
from core.config import get_settings


class DeliveryPending(RuntimeError):
    """Contains only a reason code, never the request, identity or response."""


def relation():
    prefix = "KNOWSERVICE_SUPPLY_NOTICE_SERVICE_"
    values = {
        k: os.getenv(prefix + k.upper(), "").strip()
        for k in (
            "client_id",
            "client_secret",
            "scope",
            "discovery_url",
            "backchannel_endpoint",
        )
    }
    origin = os.getenv("KNOWSERVICE_INTERNAL_URL", "").strip()
    url = urlsplit(origin)
    if (
        not all(values.values())
        or values["scope"] != SCOPE
        or url.scheme != "https"
        or not url.hostname
        or url.username is not None
        or url.query
        or url.fragment
        or url.path not in ("", "/")
        or chr(92) in origin
        or any(c.isspace() for c in origin)
    ):
        raise DeliveryPending("notice_relation")
    return origin.rstrip("/") + ENDPOINT, values


async def deliver(
    client: httpx.AsyncClient,
    url: str,
    data: Notice,
    verify: Callable[[], Awaitable[bool]],
) -> Receipt | None:
    try:
        response = await client.get(url + "/" + str(data.event))
        if response.status_code == 404:
            if response.json()["error"]["code"] != "supply_delivery_absent":
                raise DeliveryPending("notice_lookup")
            if not await verify():
                return None
            response = await client.post(url, json=data.model_dump(mode="json"))
        if response.status_code != 200:
            raise DeliveryPending("notice_unconfirmed")
        ack = Receipt.model_validate_json(response.content)
        if ack.event != data.event or ack.digest != data.digest():
            raise DeliveryPending("notice_mismatch")
        return ack
    except (httpx.HTTPError, OSError, ValueError, ValidationError, KeyError, TypeError):
        raise DeliveryPending("notice_unconfirmed") from None


async def send(data: Notice, verify: Callable[[], Awaitable[bool]]) -> Receipt | None:
    url, values = relation()
    try:
        token = await ServiceTokenProvider(
            supply_settings(get_settings(), values)
        ).get_token()
    except Exception:
        raise DeliveryPending("notice_identity") from None
    async with httpx.AsyncClient(
        verify=ssl.create_default_context(),
        trust_env=False,
        follow_redirects=False,
        timeout=6,
        headers={"Authorization": "Bearer " + token},
    ) as client:
        return await deliver(client, url, data, verify)
