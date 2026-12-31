"""Pair real extracted rows with the real KnowBase domain in a separate interpreter."""

from __future__ import annotations

import json
import subprocess
import sys
from functools import lru_cache
from pathlib import Path

import pytest

from app.domain.processing_order import FACTS_VERSION

PROVIDER = Path(__file__).resolve().parents[4] / "knowbase-app/knowbase-backend/app"
_READ = """
import json, sys
sys.path.insert(0, sys.argv[1])
from app.domain.statement_mapping import standardize
from app.domain.user_facts import RawFact
from app.domain.user_library import Description
from app.interfaces.schemas.user_facts import SourceRowsIn
batch = SourceRowsIn.model_validate_json(sys.stdin.read())
raw = [RawFact(**r.model_dump()) for r in batch.raw]
mapped = standardize(raw, Description())
print(json.dumps([r.as_dict() for r in mapped.facts]))
"""


@lru_cache(maxsize=32)
def _mapped(data: str) -> str:
    if not PROVIDER.is_dir():
        pytest.skip("paired KnowBase checkout required for the conversion assertions")
    return subprocess.run(
        [sys.executable, "-I", "-B", "-c", _READ, str(PROVIDER)],
        check=True,
        input=data,
        text=True,
        stdout=subprocess.PIPE,
        timeout=30,
    ).stdout


def mapped(raw: list[dict[str, object]]) -> list[dict]:
    if not raw:
        return []
    return json.loads(
        _mapped(json.dumps({"processor_version": FACTS_VERSION, "raw": raw}))
    )
