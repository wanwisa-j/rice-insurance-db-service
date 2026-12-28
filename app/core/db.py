"""Engines for the two databases. Small pools, short timeouts, and the source is read-only at the session level."""
from __future__ import annotations

import re

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.core.config import Settings

IDENT = re.compile(r"[a-z_][a-z0-9_]*")


def ident(name: str) -> str:
    """Quote an identifier that comes from our own specs/config. Refuses anything that is not a plain lower-case name."""
    if not IDENT.fullmatch(name):
        raise ValueError(f"unsafe identifier {name!r}")
    return f'"{name}"'


def _engine(dsn: str, *, app_name: str, pool_size: int, max_overflow: int, statement_timeout_ms: int,
            lock_timeout_ms: int | None, read_only: bool, settings: Settings) -> AsyncEngine:
    server_settings = {
        "application_name": f"{settings.service_name}:{app_name}",
        "statement_timeout": str(statement_timeout_ms),
        "idle_in_transaction_session_timeout": "60000",
    }
    if lock_timeout_ms is not None:
        server_settings["lock_timeout"] = str(lock_timeout_ms)
    if read_only:
        server_settings["default_transaction_read_only"] = "on"
    return create_async_engine(
        dsn,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=settings.pool_timeout_seconds,   # a saturated pool fails fast (-> 503) instead of queueing forever
        pool_pre_ping=True,
        pool_recycle=1800,
        hide_parameters=True,       # SQLAlchemy errors must never carry bound values (farmer_info is personal data)
        connect_args={"timeout": settings.connect_timeout_seconds, "server_settings": server_settings},
    )


def make_source_engine(settings: Settings) -> AsyncEngine:
    return _engine(settings.source_dsn, app_name="source", pool_size=settings.source_pool_size,
                   max_overflow=settings.source_max_overflow, statement_timeout_ms=settings.source_statement_timeout_ms,
                   lock_timeout_ms=None, read_only=True, settings=settings)


def make_platform_engine(settings: Settings) -> AsyncEngine:
    return _engine(settings.platform_dsn, app_name="platform", pool_size=settings.platform_pool_size,
                   max_overflow=settings.platform_max_overflow, statement_timeout_ms=settings.platform_statement_timeout_ms,
                   lock_timeout_ms=settings.platform_lock_timeout_ms, read_only=False, settings=settings)
