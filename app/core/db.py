"""Engines for the two databases. Small pools, short timeouts, and the source is read-only at the session level."""
from __future__ import annotations

import re
import uuid

from sqlalchemy import event
from sqlalchemy.engine import make_url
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
    """Engine that works both on a direct connection and behind PgBouncer in TRANSACTION pooling mode (what the common
    database's applications use). That rules out everything session-scoped:
      * no startup parameters other than application_name (PgBouncer rejects the rest) -> timeouts and READ ONLY are applied
        with SET at the start of EVERY transaction (the `begin` event below), so they follow the transaction, not the connection;
      * no prepared statement reuse (statement_cache_size=0, unique statement names), because the next transaction may run on
        another server connection."""
    url = make_url(dsn)
    if "prepared_statement_cache_size" not in url.query:
        url = url.update_query_dict({"prepared_statement_cache_size": "0"})
    engine = create_async_engine(
        url,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=settings.pool_timeout_seconds,   # a saturated pool fails fast (-> 503) instead of queueing forever
        pool_pre_ping=True,
        pool_recycle=1800,
        hide_parameters=True,       # SQLAlchemy errors must never carry bound values (farmer_info is personal data)
        connect_args={
            "timeout": settings.connect_timeout_seconds,
            "statement_cache_size": 0,
            "prepared_statement_name_func": lambda: f"__asyncpg_{uuid.uuid4().hex}__",
            "server_settings": {"application_name": f"{settings.service_name}:{app_name}"},
        },
    )
    setup = []
    if read_only:
        setup.append("SET TRANSACTION READ ONLY")
    setup.append(f"SET LOCAL statement_timeout = {int(statement_timeout_ms)}")
    if lock_timeout_ms is not None:
        setup.append(f"SET LOCAL lock_timeout = {int(lock_timeout_ms)}")

    @event.listens_for(engine.sync_engine, "begin")
    def _on_begin(conn) -> None:       # runs inside the new transaction, before the first statement
        for stmt in setup:
            conn.exec_driver_sql(stmt)

    return engine


def make_source_engine(settings: Settings) -> AsyncEngine:
    return _engine(settings.source_dsn, app_name="source", pool_size=settings.source_pool_size,
                   max_overflow=settings.source_max_overflow, statement_timeout_ms=settings.source_statement_timeout_ms,
                   lock_timeout_ms=None, read_only=True, settings=settings)


def make_platform_engine(settings: Settings) -> AsyncEngine:
    return _engine(settings.platform_dsn, app_name="platform", pool_size=settings.platform_pool_size,
                   max_overflow=settings.platform_max_overflow, statement_timeout_ms=settings.platform_statement_timeout_ms,
                   lock_timeout_ms=settings.platform_lock_timeout_ms, read_only=False, settings=settings)
