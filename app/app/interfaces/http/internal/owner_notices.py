"""The inbox checks delivery gaps. The library verifies the original on open."""

from uuid import UUID

from fastapi import APIRouter, Depends

from app.application.dto.supply_result import NoticeHealth, SupplyResult
from app.infrastructure.repositories.supply_notices import health, result
from app.interfaces.http.internal.center_owner import Database, Owner
from app.interfaces.http.internal.host_guard import internal_host_only

router = APIRouter(
    prefix="/internal/v1/center/supply-notices",
    dependencies=[Depends(internal_host_only)],
)


@router.get("")
async def pending(actor: Owner, session: Database) -> NoticeHealth:
    return await health(session, actor)


@router.get("/{event}")
async def original(actor: Owner, session: Database, event: UUID) -> SupplyResult:
    return await result(session, actor, event)
