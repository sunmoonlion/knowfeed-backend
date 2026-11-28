from datetime import timedelta
from unittest.mock import patch
from uuid import uuid4

import pytest
from test_durable_delivery_db import db as db
from test_supply_subscriptions_db import Subs, _search_channel

from app.domain.supply.models import SupplyError


async def test_expired_submitter_cannot_save_finish_or_release_replacement(db):
    world = Subs(db)
    repo, now = world.w.repo, world.w.clock.now
    first, later = str(uuid4()), str(uuid4())
    key = "lease-conflict"
    assert await repo.claim_submission("alice", key, "1" * 64, now, first) is None
    at = now + timedelta(minutes=6)
    assert await repo.claim_submission("alice", key, "2" * 64, at, later) is None
    for operation in (
        repo.save_submission_progress("alice", key, {"confirmed": "old"}, first),
        repo.finish_submission("alice", key, None, {"done": True}, first),
        repo.drop_submission("alice", key, first),
    ):
        with pytest.raises(SupplyError) as exc:
            await operation
        assert exc.value.code == "submission_lease_lost"
    await repo.save_submission_progress("alice", key, {"confirmed": "new"}, later)
    seen = await repo.claim_submission("alice", key, "2" * 64, at, str(uuid4()))
    assert seen["result"] is None and "resumed" not in seen
    await repo.drop_submission("alice", key, later, keep_progress=True)
    resumed = await repo.claim_submission("alice", key, "2" * 64, at, str(uuid4()))
    assert resumed["resumed"]["confirmed"] == "new"


async def test_interrupted_search_pick_can_resume_only_its_own_selection(db):
    world = Subs(db)
    await _search_channel(world)
    search = await world.searches.start("alice", "工业", (), 1)
    await world.run_all()

    async def pick(key):
        return await world.searches.pick(
            "token",
            "alice",
            search.id,
            ["k1"],
            readings=("original",),
            idempotency_key=key,
        )

    class Stopped(BaseException):
        pass

    with (
        patch.object(world.user, "confirm", side_effect=Stopped),
        pytest.raises(Stopped),
    ):
        await pick("pick-owned-001")
    world.w.clock.now += timedelta(days=1)
    with pytest.raises(SupplyError) as exc:
        await pick("pick-other-002")
    assert exc.value.code == "search_not_ready"
    demand, items, replay = await pick("pick-owned-001")
    assert demand.owner == "alice" and len(items) == 1 and not replay
    assert (await pick("pick-owned-001"))[2]
