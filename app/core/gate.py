"""Fail-closed write gate (same contract as common-db-service): a platform write happens ONLY when ALLOW_DB_WRITE is
exactly "1". Anything else (unset, "0", "true", typos) means dry-run and no platform connection is opened."""
from __future__ import annotations

import os

from app.common.errors import WriteDisabled

DRY_RUN_REASON = "ALLOW_DB_WRITE is not set to '1'; no platform write performed"


def db_write_allowed() -> bool:
    return os.getenv("ALLOW_DB_WRITE") == "1"


def require_write_allowed() -> None:
    if not db_write_allowed():
        raise WriteDisabled(DRY_RUN_REASON)
