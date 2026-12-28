from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import Settings   # noqa: E402

FROZEN_TODAY = date(2026, 12, 28)


@pytest.fixture(autouse=True)
def frozen_today(monkeypatch):
    """Every test sees 2026-12-28 as today, so 'year 2027 is in the future' does not rot with the calendar."""
    import app.core.config as config
    import app.pipeline.validation as validation
    import app.services.ingest_service as ingest

    for mod in (config, validation, ingest):
        monkeypatch.setattr(mod, "today_bangkok", lambda: FROZEN_TODAY)


@pytest.fixture
def settings() -> Settings:
    return Settings(env="test", service_token="", rate_limit_per_second=0)


@pytest.fixture(autouse=True)
def write_gate_closed(monkeypatch):
    monkeypatch.delenv("ALLOW_DB_WRITE", raising=False)
