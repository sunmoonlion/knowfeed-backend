from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Protocol


@dataclass(frozen=True)
class CollectedLink:
    url: str
    title: str | None = None
    published_at: datetime | None = None
    summary: str | None = None
    metadata: dict[str, str] = field(default_factory=dict)


class CollectorAdapter(Protocol):
    collector_type: str

    async def discover(self, *, url: str, config: dict) -> list[CollectedLink]:
        """Discover URLs to be turned into crawl jobs."""
        ...


def parse_published_at(value: str | None) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
