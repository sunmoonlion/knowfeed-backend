"""A supply pre-check and a confirmed demand must describe the very same item."""

import pytest
from pydantic import ValidationError

from app.domain.supply.models import DescriptionKey
from app.domain.supply.prematch import PrematchKeyV1

KEY = {
    "subject": "demo",
    "doc_type": "annual_report",
    "industry": "ind_0021",
    "classification_revision": 5,
}


def test_keep_and_distinguish_revisions():
    parsed = PrematchKeyV1.model_validate(KEY)
    pinned = DescriptionKey.from_dict(parsed.model_dump(mode="json", exclude_none=True))
    assert pinned.as_dict()["classification_revision"] == 5
    assert (
        pinned.text
        != DescriptionKey.from_dict({**KEY, "classification_revision": 4}).text
    )


@pytest.mark.parametrize(
    "value",
    [
        {"industry": "银行"},
        {"industry": None},
        {"classification_revision": None},
        {"classification_revision": True},
    ],
)
def test_invalid_lone_or_stale_shape(value):
    with pytest.raises(ValidationError):
        PrematchKeyV1.model_validate({**KEY, **value})


async def test_prematch_no_catalog_cannot_quote_an_industry(monkeypatch):
    from unittest.mock import AsyncMock

    from app.application.errors.exceptions import AppException
    from app.domain.supply.prematch import PrematchRequestV1
    from app.interfaces.http.internal.supply import prematch

    monkeypatch.setattr(
        "app.interfaces.http.internal.supply.classification_client",
        lambda: None,
        raising=False,
    )
    req = PrematchRequestV1.model_validate({"items": [{"ref": "one", "key": KEY}]})
    catalog = AsyncMock()
    catalog.check.return_value = []
    with pytest.raises(AppException, match="classification") as caught:
        await prematch(req, "knowbench", catalog)
    assert caught.value.status_code == 503
    catalog.check.assert_not_called()
