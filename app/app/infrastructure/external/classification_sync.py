"""Use the same KnowFeed service-token client with a dedicated classification scope."""

from functools import lru_cache

import httpx

from app.application.classification_replica import Pending, Replica
from app.domain.classification_sync import RELATION
from app.infrastructure.external.knowbase_app import (
    KnowbaseAppNotConfiguredError,
    ServiceTokenProvider,
)
from app.infrastructure.external.knowbase_supply import (
    knowbase_relation,
    supply_settings,
)
from core.config import get_settings


@lru_cache(maxsize=1)
def classification_client() -> Replica | None:
    binding = knowbase_relation(RELATION, "knowbase:" + RELATION)
    if not binding:
        return None
    tokens = ServiceTokenProvider(supply_settings(get_settings(), binding))

    async def exchange(method: str, path: str, body: dict | None) -> object:
        url = binding["internal_url"].rstrip("/") + path
        try:
            token = await tokens.get_token()
            async with httpx.AsyncClient(timeout=5, follow_redirects=False) as client:
                result = await client.request(
                    method, url, json=body, headers={"Authorization": "Bearer " + token}
                )
                result.raise_for_status()
                return result.json()
        except (KnowbaseAppNotConfiguredError, httpx.HTTPError) as exc:
            raise Pending("classification unavailable") from exc

    return Replica(exchange)
