"""离线输入核对采集回执，无浏览器、无出站请求。"""

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from app.application.collectors.playwright import PlaywrightCollectorAdapter
from app.application.collectors.rss import parse_feed
from app.application.collectors.scrapy import ScrapyCollectorAdapter
from app.application.services import info_crawl_service
from app.interfaces.schemas.info import CollectorCreate


def test_namespaced_rss_matches_regular_rss():
    feed = '<rss xmlns="urn:rss"><channel><item><link>https://example.test/a</link></item></channel></rss>'
    assert len(parse_feed(feed.replace(' xmlns="urn:rss"', ""))) == 1
    assert parse_feed(feed) == parse_feed(feed.replace(' xmlns="urn:rss"', ""))


async def test_external_metadata_preserves_collector_provenance():
    rows = await ScrapyCollectorAdapter().discover(
        url="urn:sample",
        config={
            "spider_name": "local",
            "results": [
                {"url": "urn:sample", "metadata": {"collector_source": "different"}}
            ],
        },
    )
    assert rows[0].metadata["collector_source"] == "scrapy"


async def test_string_false_cannot_enable_playwright():
    config = {"enabled": "false", "links": ["urn:article"]}
    with pytest.raises(ValidationError, match="boolean"):
        CollectorCreate(code="a", name="a", collector_type="playwright", config=config)
    with pytest.raises(ValueError, match="explicitly enabled"):
        await PlaywrightCollectorAdapter().discover(url="urn:sample", config=config)


def test_iso_metadata_date_is_available(monkeypatch):
    monkeypatch.setattr(
        info_crawl_service,
        "trafilatura",
        SimpleNamespace(
            extract_metadata=lambda _: SimpleNamespace(title="年报", date="2026-04-30"),
            extract=lambda *args, **kwargs: "正文",
        ),
    )
    assert info_crawl_service._extract_html("x", "urn:example")[-1] == datetime(
        2026, 4, 30, tzinfo=UTC
    )
