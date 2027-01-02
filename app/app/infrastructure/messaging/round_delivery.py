"""An interrupted send may only be recovered by the original event number."""

from uuid import UUID

import httpx
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.processing_order import RoundAcceptance, RoundDelivery
from app.domain.supply.models import SupplyError
from app.infrastructure.external.knowbase_supply import get_knowbase_supply
from app.infrastructure.messaging.durable_tasks import assert_execution_current


async def submit(db: AsyncSession, payload: dict[str, object]) -> None:
    if set(payload) != {"event"} or not isinstance(payload["event"], str):
        raise ValueError("Expected one event number")
    event = UUID(payload["event"])
    record = (
        await db.execute(
            text("""
        SELECT proof,issued_at,accepted_at,refusal FROM supply_round_evidence
        WHERE event=:event FOR UPDATE
    """),
            dict(event=event),
        )
    ).one()
    if record.accepted_at or record.refusal:
        return
    proof = RoundDelivery.model_validate(record.proof)
    client = get_knowbase_supply()
    first = record.issued_at is None
    if first:
        await db.execute(
            text("""
            UPDATE supply_round_evidence SET issued_at=clock_timestamp()
            WHERE event=:event
        """),
            dict(event=event),
        )
    await db.commit()
    await assert_execution_current(db)
    await db.rollback()
    try:
        result = (
            await client.send_round(proof)
            if first
            else await client.round_receipt(event)
        )
    except SupplyError as exc:
        refused = (
            exc.status in (400, 401, 403, 422)
            or (
                exc.status == 409
                and exc.code in {"round_changed", "outside_subscription"}
            )
            or (
                exc.status == 404
                and exc.code in {"subscription_not_found", "delivery_not_found"}
            )
        )
        if first and refused:
            await db.execute(
                text("""
                UPDATE supply_round_evidence SET refusal=:code
                WHERE event=:event AND accepted_at IS NULL
            """),
                dict(event=event, code=exc.code),
            )
            return
        raise RuntimeError("round_receipt_pending") from exc
    except (httpx.HTTPError, TimeoutError, ValidationError) as exc:
        raise RuntimeError("round_receipt_unknown") from exc
    if result != RoundAcceptance(event=event, digest=proof.digest()):
        raise RuntimeError("round_receipt_unverified")
    await db.execute(
        text("""
        UPDATE supply_round_evidence SET accepted_at=clock_timestamp()
        WHERE event=:event AND refusal IS NULL
    """),
        dict(event=event),
    )
