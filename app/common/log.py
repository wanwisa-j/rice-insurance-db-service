"""Logging. Messages carry keys and counts only: never row values (farmer_info holds personal data)."""
from __future__ import annotations

import sys

from loguru import logger as log

__all__ = ["log", "setup_logging"]


def setup_logging(level: str = "INFO") -> None:
    log.remove()
    log.add(sys.stderr, level=level, format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level:<7} | {message}")
