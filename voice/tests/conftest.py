"""Make `voice` importable when pytest is launched from this directory."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


@pytest.fixture(autouse=True)
def _reset_xai_outage() -> None:
    from voice.xai_status import clear_xai_status

    clear_xai_status()
    yield
    clear_xai_status()
