"""Read side: the rice DB. Read-only, keyset-paginated, short connections, behind a circuit breaker."""
from __future__ import annotations

import asyncio
import base64
import json
from datetime import date
from typing import Any, AsyncIterator, Awaitable, Callable, TypeVar

import asyncpg
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncEngine

from app.common.errors import Busy, InvalidRequest, ServiceError, SourceUnavailable
from app.core.config import Settings
from app.core.db import ident
from app.core.resilience import CircuitBreaker
from app.pipeline.spec import TableSpec

T = TypeVar("T")


class SourceQueryFailed(ServiceError):
    status_code, code = 502, "source_query_failed"


# ---- cursor -----------------------------------------------------------------------------------------------------
def encode_cursor(spec: TableSpec, last_row: dict[str, Any]) -> str:
    vals = [(v.isoformat() if isinstance(v, date) else v) for v in (last_row[c] for c in spec.cursor_cols)]
    return base64.urlsafe_b64encode(json.dumps(vals, ensure_ascii=False).encode()).decode()


def decode_cursor(spec: TableSpec, cursor: str | None) -> list[Any] | None:
    if cursor is None:
        return None
    try:
        vals = json.loads(base64.urlsafe_b64decode(cursor.encode()).decode())
        if not isinstance(vals, list) or len(vals) != len(spec.cursor_cols):
            raise ValueError
        out = []
        for col_name, v in zip(spec.cursor_cols, vals):
            kind = spec.by_name[col_name].kind
            if kind == "date":
                out.append(date.fromisoformat(v))
            elif isinstance(v, str) and len(v) <= 200:
                out.append(v)
            else:
                raise ValueError
        return out
    except Exception:
        raise InvalidRequest("cursor is not valid for this table") from None


def scope_params(spec: TableSpec, year: str, province: str | None) -> dict[str, Any]:
    p: dict[str, Any] = {"year": int(year) if spec.by_name[spec.year_col].kind == "int" else year}
    if spec.province_col:
        p["province"] = province
    return p


def scope_where(spec: TableSpec, alias: str = "") -> str:
    a = f"{alias}." if alias else ""
    w = f"{a}{ident(spec.year_col)} = :year"
    if spec.province_col:
        w += f" AND {a}{ident(spec.province_col)} = :province"
    return w


def select_list(spec: TableSpec) -> str:
    return ", ".join(f"ST_AsText({ident(c.name)}) AS {ident(c.name)}" if c.kind == "geom" else ident(c.name) for c in spec.columns)


class SourceReader:
    def __init__(self, engine: AsyncEngine, settings: Settings, breaker: CircuitBreaker):
        self.engine, self.settings, self.breaker = engine, settings, breaker
        self.table = lambda spec: f"{ident(settings.source_schema)}.{ident(spec.name)}"

    # ---- protection --------------------------------------------------------------------------------------------
    async def _call(self, fn: Callable[[], Awaitable[T]]) -> T:
        self.breaker.before_call()
        try:
            result = await fn()
        except PoolTimeout:
            self.breaker.cancel_trial()
            raise Busy("source connection pool is exhausted", headers={"Retry-After": "2"}) from None
        except (OperationalError, InterfaceError, OSError, asyncio.TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as e:
            # asyncpg errors that reach here unwrapped happen at connect time (e.g. CannotConnectNowError while Postgres starts up)
            self.breaker.record_failure()
            raise SourceUnavailable("rice database is unavailable", details=type(e).__name__) from None
        except DBAPIError as e:
            if e.connection_invalidated:
                self.breaker.record_failure()
                raise SourceUnavailable("rice database connection was lost") from None
            self.breaker.cancel_trial()
            raise SourceQueryFailed("query on the rice database failed", details=type(e.orig).__name__) from None
        except BaseException:
            self.breaker.cancel_trial()
            raise
        self.breaker.record_success()
        return result

    # ---- reads -------------------------------------------------------------------------------------------------
    async def ping(self) -> None:
        async def go():
            async with self.engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
        await self._call(go)

    async def count(self, spec: TableSpec, year: str, province: str | None) -> int:
        async def go():
            async with self.engine.connect() as conn:
                r = await conn.execute(text(f"SELECT count(*) FROM {self.table(spec)} WHERE {scope_where(spec)}"),
                                       scope_params(spec, year, province))
                return int(r.scalar_one())
        return await self._call(go)

    async def keys(self, spec: TableSpec, year: str, province: str | None) -> set[tuple]:
        cols = ", ".join(ident(k) for k in spec.key)

        async def go():
            async with self.engine.connect() as conn:
                r = await conn.execute(text(f"SELECT {cols} FROM {self.table(spec)} WHERE {scope_where(spec)}"),
                                       scope_params(spec, year, province))
                return {tuple(row) for row in r.fetchall()}
        return await self._call(go)

    async def page(self, spec: TableSpec, year: str, province: str | None, *, limit: int,
                   after: list[Any] | None) -> list[dict[str, Any]]:
        order = ", ".join(ident(c) for c in spec.cursor_cols)
        params = scope_params(spec, year, province)
        where = scope_where(spec)
        if after is not None:
            names = [f"k{i}" for i in range(len(after))]
            where += f" AND ({order}) > ({', '.join(':' + n for n in names)})"
            params.update(dict(zip(names, after)))
        params["lim"] = limit
        sql = f"SELECT {select_list(spec)} FROM {self.table(spec)} WHERE {where} ORDER BY {order} LIMIT :lim"

        async def go():
            async with self.engine.connect() as conn:     # one short connection per page: never held while writing
                r = await conn.execute(text(sql), params)
                return [dict(m) for m in r.mappings().all()]
        return await self._call(go)

    async def pages(self, spec: TableSpec, year: str, province: str | None, *, batch_size: int, max_rows: int,
                    cursor: str | None) -> AsyncIterator[list[dict[str, Any]]]:
        after = decode_cursor(spec, cursor)
        remaining = max_rows
        while remaining > 0:
            want = min(batch_size, remaining)
            rows = await self.page(spec, year, province, limit=want, after=after)
            if not rows:
                return
            yield rows
            remaining -= len(rows)
            after = [rows[-1][c] for c in spec.cursor_cols]
            if len(rows) < want:
                return
