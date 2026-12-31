"""Readiness belongs to a beneficiary's line. A successful extraction is separate."""

import logging

from app.application.ports.supply import Knowbase
from app.domain.processing_order import FactKeyModel, HandoffItem, Kind, ReadingResult
from app.domain.supply.models import REASON_READINGS_INCOMPLETE, DemandItem, SupplyError

log = logging.getLogger(__name__)


async def assess(
    knowbase: Knowbase, subject: str, item: DemandItem, material: dict[str, object]
) -> dict[Kind, ReadingResult]:
    kinds = tuple(k for k in ("text", "pages", "table") if k in item.readings)
    if not kinds:
        return {}
    request = HandoffItem.model_validate(
        dict(
            subject=subject,
            item_ref=item.basis_ref,
            kinds=kinds,
            handoff=material["handoff"],
            material_id=material["material_id"],
            version_no=material["version_no"],
            sha256=material["sha256"],
            facts=FactKeyModel.model_validate(item.key.as_dict())
            if item.key and item.key.facts
            else None,
        )
    )
    try:
        response = await knowbase.handoff_readings(request)
    except (SupplyError, TimeoutError) as exc:
        log.warning(
            "supply_reading_check handoff=%s reason=%s",
            request.handoff,
            exc.code if isinstance(exc, SupplyError) else "timeout",
        )
    else:
        if response.matches(request):
            return response.readings
        log.warning("supply_reading_mismatch handoff=%s", request.handoff)
    previous = material.get("assessments")
    return {
        kind: ReadingResult.model_validate(previous[kind])
        if isinstance(previous, dict) and kind in previous
        else ReadingResult(state="checking")
        for kind in request.kinds
    }


def received(
    material: dict[str, object], checks: dict[Kind, ReadingResult]
) -> dict[str, object]:
    return dict(
        material,
        assessments={
            k: v.model_dump(mode="json", exclude_none=True, exclude_defaults=True)
            for k, v in checks.items()
        },
    )


def settle(
    item: DemandItem,
    materials: list[dict[str, object]],
    extra: dict[str, object] | None = None,
) -> tuple[str, str | None, dict[str, object]]:
    receipt: dict[str, object] = {"materials": materials}
    if extra:
        for name in ("not_taken", "failed_links"):
            if name in extra:
                receipt[name] = extra[name]
    if receipt.get("failed_links"):
        return "partial", "linked_files_incomplete", receipt
    required = set(item.readings) - {"original"}
    missing = False
    for part in materials:
        evidence = part["assessments"]
        if not isinstance(evidence, dict) or set(evidence) != required:
            raise SupplyError(409, "original_unknown", "check the handoff")
        if any(check.get("reason") == "source" for check in evidence.values()):
            return "partial", "source_return", receipt
        if any(check["state"] != "ready" for check in evidence.values()):
            missing = True
    if missing:
        return "partial", REASON_READINGS_INCOMPLETE, receipt
    return "ready", None, receipt


def awaiting_reading(receipt: dict[str, object]) -> bool:
    parts = receipt.get("materials")
    return isinstance(parts, list) and any(
        r["state"] in {"missing", "checking", "review", "failed"}
        for part in parts
        for r in part["assessments"].values()
    )


def visible_materials(receipt: dict[str, object]) -> list[dict[str, object]]:
    """Only the accepted version and verified scope go to the requester."""
    parts = receipt.get("materials")
    if not isinstance(parts, list):
        return []
    return [
        dict(
            material_id=part["material_id"],
            version_no=part["version_no"],
            readings={
                kind: ReadingResult.model_validate(evidence).model_dump(
                    mode="json", exclude={"operation", "sha256"}
                )
                for kind, evidence in part["assessments"].items()
            },
        )
        for part in parts
        if isinstance(part, dict) and part.get("handoff") and "assessments" in part
    ]


def visible_receipt(receipt: dict[str, object]) -> dict[str, object]:
    if not receipt:
        return {}
    return dict(
        materials=visible_materials(receipt),
        **{k: receipt[k] for k in ("failed_links", "not_taken") if k in receipt},
    )
