"""Separate one requested delivery from the publisher evidence supplied to KnowBase."""

import json
from uuid import NAMESPACE_URL, UUID, uuid5

from app.domain.original_evidence import Origin
from app.domain.supply.models import Channel, Entry
from app.domain.supply.vocabulary import is_periodic


def handoff_id(job: str, channel: str, document: str) -> UUID:
    # Repeated observations of this job use the original delivery number.
    key = json.dumps([job, channel, document], separators=(",", ":"))
    return uuid5(NAMESPACE_URL, "sunmoon:delivery:" + key)


def origin_for(
    job_id: str, channel: Channel, entry: Entry, subject: str | None
) -> Origin:
    handoff = handoff_id(job_id, entry.channel_id, entry.channel_doc_id)
    if channel.zone != "disclosure":
        return Origin(
            handoff=handoff,
            kind="response",
            evidence=job_id,
            observation=entry.observation,
        )
    periodic = is_periodic(entry.doc_type)
    number = entry.announcement_id
    # A periodic report belongs to the issuer's series. The announcement
    # identifies this edition of that release. Never guess the predecessor
    # from the last file our channel downloaded.
    return Origin(
        handoff=handoff,
        kind="periodic" if periodic else "publication",
        issuer=subject,
        observation=entry.observation,
        publication=entry.publication or number,
        revision=number,
        evidence=number,
        correction=periodic and entry.revised,
        corrects=entry.predecessor if periodic and entry.revised else None,
    )


def verified_notice(origin: Origin, entry: Entry) -> dict[str, object] | None:
    """Only separately numbered, immutable notices can skip a new download."""
    if (
        origin.kind != "publication"
        or not origin.publication
        or not origin.evidence
        or not origin.revision
        or not origin.issuer
        or not entry.disclosed_on
        or not entry.doc_type
    ):
        return None
    return {
        **origin.model_dump(mode="json", exclude={"handoff", "observation"}),
        "doc_type": entry.doc_type,
        "edition": entry.edition,
        "published": entry.disclosed_on.isoformat(),
    }
