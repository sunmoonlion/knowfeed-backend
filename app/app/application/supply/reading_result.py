"""Prepare one reading off the event loop. Posting it is a separate decision."""

import logging
from collections.abc import Awaitable, Callable
from functools import partial

from app.application.ports.supply import Knowbase
from app.application.supply.processing import (
    PdfPages,
    PdfWords,
    pages_reading,
    report_statements,
)
from app.application.supply.readings import (
    form_of,
    pdf_text_reading,
    recognize_periodic,
    text_reading,
)
from app.domain.processing_order import ProcessingOrder
from app.domain.supply.models import DescriptionKey, Entry

log = logging.getLogger(__name__)


def prepare_result(
    service: Knowbase,
    grant: str,
    order: ProcessingOrder,
    content: bytes,
    media: str,
    key: DescriptionKey | None,
    entry: Entry | None,
    pdf_pages: PdfPages,
    pdf_words: PdfWords,
) -> Callable[[], Awaitable[object]]:
    """No network calls here. An exception on POST must never cause a second POST."""
    fail = partial(service.write_failed, grant, order.kind, order.rule)
    try:
        if order.kind == "pages":
            pages = pages_reading(content, pdf_pages)
            if not pages:
                return partial(fail, "unreadable")
            return partial(service.write_pages, grant, order.rule, pages)
        if order.kind == "table":
            if key is None:
                key = recognize_periodic(pages_reading(content, pdf_pages))
            if key is None:
                return partial(fail, "report_not_recognized")
            facts = report_statements(content, key, pdf_words)
            if not facts.raw:
                return partial(
                    fail, ";".join(facts.problems)[:450] or "no statements found"
                )
            if facts.problems:
                log.warning(
                    "supply_facts_diagnostics op=%s count=%s",
                    order.operation,
                    len(facts.problems),
                )
            return partial(
                service.write_facts,
                grant,
                order.rule,
                facts.raw,
                problems=facts.problems
                if len(facts.problems) <= 100
                else [
                    *facts.problems[:99],
                    f"other_diagnostics:{len(facts.problems) - 99}",
                ],
            )
        title = entry.title if entry else None
        published = entry.disclosed_on if entry else None
        if form_of(media) == "pdf":
            body = pdf_text_reading(pages_reading(content, pdf_pages))
        else:
            reading = text_reading(content, media, title=title, published_on=published)
            body, title, published = reading.body, reading.title, reading.published_on
        return partial(
            service.write_text,
            grant,
            order.rule,
            body,
            title=title,
            published_on=published,
        )
    except Exception as exc:
        log.warning(
            "supply_parse_failed op=%s error=%s", order.operation, type(exc).__name__
        )
        return partial(fail, "no_text_found" if order.kind == "text" else "unreadable")
