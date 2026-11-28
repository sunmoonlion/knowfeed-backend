from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from test_supply_catalog_db import REG

from app.application.supply.demands import DemandService
from app.application.supply.matching import PreMatch
from app.domain.supply.models import Channel, DemandItemIn, DescriptionKey, SupplyError
from app.domain.supply.prematch import PrematchRequestV1


async def test_precheck_keeps_good_items_and_checks_facts_against_report_channels():
    repo, schedule = AsyncMock(), AsyncMock()
    repo.channels.return_value = [
        Channel(
            "reports",
            REG.name,
            REG.kind,
            REG.plugin,
            REG.doc_types,
            REG.readings,
            REG.license,
            "approved",
            10,
            100,
            1,
        )
    ]
    schedule.queue_ahead.return_value = schedule.fetched_today.return_value = {}
    matching = PreMatch(repo, AsyncMock(), schedule, global_rate=10)
    facts = {
        "kind": "facts",
        "subject": "000858.SZ",
        "period_end": "2025-12-31",
        "codes": ["revenue"],
    }
    rows = await matching.check(
        "knowbench",
        PrematchRequestV1(
            items=[
                {
                    "ref": "annual",
                    "key": {"subject": "000858.SZ", "doc_type": "annual_report"},
                },
                {
                    "ref": "invalid",
                    "key": {"doc_type": "other_text", "source_query": {}},
                },
                {"ref": "facts", "key": facts},
                {"ref": "invalid_period", "key": dict(facts, period_end="2025-12-29")},
            ]
        ),
    )
    assert [(r.ref, r.status, r.reason) for r in rows] == [
        ("annual", "available", None),
        ("invalid", "unavailable", "query_invalid"),
        ("facts", "available", None),
        ("invalid_period", "unavailable", "key_invalid"),
    ]
    assert rows[0].candidates == rows[2].candidates


async def test_demand_replay_compares_deadline_and_note():
    repo, kb = AsyncMock(), AsyncMock()
    key = DescriptionKey("000858.SZ", "annual_report")
    kb.check_confirmation.return_value = {
        "items": [{"item_id": "c1", "key": key.as_dict()}]
    }
    repo.find_demand.return_value = None
    repo.channels.return_value = repo.items_of.return_value = []
    service = DemandService(repo, kb)
    due = datetime(2026, 12, 1, tzinfo=UTC)
    args = dict(
        app="knowbench",
        owner="author",
        proposer="user",
        chain=(),
        task_ref="task",
        confirmation_id="confirmation",
        idempotency_key="annual-report-001",
        items=[DemandItemIn(key, ("original",), "c1")],
    )
    prior, _, _ = await service.submit(**args, deadline=due, note="original")
    repo.find_demand.return_value = prior
    assert (await service.submit(**args, deadline=due, note="original"))[2]
    for deadline, note in [(due + timedelta(days=1), "original"), (due, "revised")]:
        with pytest.raises(SupplyError) as exc:
            await service.submit(**args, deadline=deadline, note=note)
        assert exc.value.code == "idempotency_key_reused"
