from __future__ import annotations

import asyncio
import time
from urllib.parse import urlsplit, urlunsplit

from app.infrastructure.security import OidcProviderClient
from core.config import Settings


class ServiceNotConfigured(RuntimeError):
    pass


class ServiceTokenProvider:
    """Short-lived, in-memory client-credentials token cache for one relation."""

    def __init__(self, settings: Settings, relation: dict[str, str]) -> None:
        self._client_id = relation["client_id"]
        self._client_secret = relation["client_secret"]
        self._scope = relation["scope"]
        service_discovery_url = relation["discovery_url"]
        service_endpoint = settings.casdoor_endpoint
        if service_discovery_url:
            parsed = urlsplit(service_discovery_url)
            if parsed.scheme in {"http", "https"} and parsed.hostname:
                service_endpoint = urlunsplit(
                    (parsed.scheme, parsed.netloc, "", "", "")
                )
        service_settings = settings.model_copy(
            update={
                "casdoor_endpoint": service_endpoint,
                "casdoor_discovery_url": service_discovery_url,
                "casdoor_backchannel_endpoint": (relation["backchannel_endpoint"]),
            }
        )
        self._oidc = OidcProviderClient(
            service_settings,
            service_settings.browser_profile("admin"),
        )
        self._access_token: str | None = None
        self._expires_at = 0.0
        self._lock = asyncio.Lock()

    async def get_token(self) -> str:
        now = time.time()
        if self._access_token and self._expires_at > now + 30:
            return self._access_token

        async with self._lock:
            now = time.time()
            if self._access_token and self._expires_at > now + 30:
                return self._access_token
            body = await self._oidc.exchange_client_credentials(
                scope=self._scope,
                client_id=self._client_id,
                client_secret=self._client_secret,
            )
            access_token = body.get("access_token") if isinstance(body, dict) else None
            if not isinstance(access_token, str) or not access_token:
                raise RuntimeError("Knowledge service token missing")
            expires_in = body.get("expires_in", 300)
            if not isinstance(expires_in, int | float) or expires_in <= 0:
                raise RuntimeError("Knowledge service token expiry invalid")
            self._access_token = access_token
            self._expires_at = time.time() + float(expires_in)
            return access_token
