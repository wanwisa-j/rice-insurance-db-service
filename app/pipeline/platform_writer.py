"""Write side: the platform DB. Batched upserts, one transaction per batch, bounded retries, bad rows isolated.

This module is the only code that writes to the platform. It never issues DDL.
"""
from __future__ import annotations

import asyncio
import random
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Awaitable, Callable, Sequence, TypeVar

import asyncpg
from sqlalchemy import text
from sqlalchemy.exc import DataError, DBAPIError, IntegrityError, InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.common.errors import Busy, Conflict, PlatformUnavailable, ServiceError
from app.core.config import Settings
from app.core.db import ident
from app.core.resilience import CircuitBreaker
from app.pipeline.source_reader import scope_params, scope_where
from app.pipeline.spec import TableSpec

T = TypeVar("T")
MAX_PARAMS = 30_000            # asyncpg allows 32767 bind parameters per statement
RETRYABLE = {"40P01", "40001", "55P03", "57014"}   # deadlock, serialization, lock_timeout, statement_timeout(cancel)
DATA_ERRORS = (IntegrityError, DataError)


class PlatformQueryFailed(ServiceError):
    status_code, code = 502, "platform_query_failed"


@dataclass
class BatchResult:
    inserted: int = 0
    updated: int = 0
    skipped_existing: int = 0           # insert / append-only: key already there, left untouched
    unchanged: int = 0                  # upsert: key there, values identical, no write happened
    refused: list[tuple[dict[str, Any], str]] = field(default_factory=list)   # (key, reason) rows the database refused

    def add(self, o: "BatchResult") -> None:
        self.inserted += o.inserted
        self.updated += o.updated
        self.skipped_existing += o.skipped_existing
        self.unchanged += o.unchanged
        self.refused += o.refused


def sqlstate(exc: BaseException) -> str | None:
    orig = getattr(exc, "orig", exc)
    for cand in (orig, getattr(orig, "__cause__", None)):
        code = getattr(cand, "sqlstate", None) or getattr(cand, "pgcode", None)
        if code:
            return str(code)
    return None


# ---- SQL builders (pure: unit-tested without a database) ----------------------------------------------------------
def _value_expr(spec: TableSpec, col_name: str, param: str) -> str:
    return f"ST_GeomFromText({param}, 4326)" if spec.by_name[col_name].kind == "geom" else param


def _distinct_expr(spec: TableSpec, side: str, cols: Sequence[str]) -> str:
    def one(c: str) -> str:
        ref = f"{side}.{ident(c)}"
        return f"ST_AsEWKB({ref})" if spec.by_name[c].kind == "geom" else ref
    return ", ".join(one(c) for c in cols)


def chunk_size(spec: TableSpec) -> int:
    return max(1, MAX_PARAMS // len(spec.columns))


def build_insert(spec: TableSpec, schema: str, n_rows: int, *, update: bool) -> str:
    """INSERT of ``n_rows`` rows. ``update=True`` -> upsert that skips identical rows; ``update=False`` -> insert that
    leaves existing keys alone. Both RETURN the key of every row that was actually written (inserted or changed):
    ``xmax = 0`` would tell insert from update but is not readable on partitioned tables."""
    cols = spec.column_names
    rows_sql = ", ".join(
        "(" + ", ".join(_value_expr(spec, c, f":r{r}_{i}") for i, c in enumerate(cols)) + ")" for r in range(n_rows))
    target = f"{ident(schema)}.{ident(spec.name)}"
    head = f"INSERT INTO {target} AS t ({', '.join(ident(c) for c in cols)}) VALUES {rows_sql} ON CONFLICT ({', '.join(ident(k) for k in spec.key)})"
    if update and not spec.append_only:
        sets = ", ".join(f"{ident(c)} = EXCLUDED.{ident(c)}" for c in spec.update_cols)
        where = f"({_distinct_expr(spec, 't', spec.update_cols)}) IS DISTINCT FROM ({_distinct_expr(spec, 'EXCLUDED', spec.update_cols)})"
        return f"{head} DO UPDATE SET {sets} WHERE {where} RETURNING {_key_list(spec, 't')}"
    return f"{head} DO NOTHING RETURNING {_key_list(spec, 't')}"


def _key_list(spec: TableSpec, alias: str) -> str:
    return ", ".join(f"{alias}.{ident(k)}" for k in spec.key)


def build_existing(spec: TableSpec, schema: str, n_rows: int) -> str:
    """Which of these keys are already on the platform (used only to split 'inserted' from 'updated' in the counts)."""
    tuples = ", ".join("(" + ", ".join(f":e{r}_{i}" for i in range(len(spec.key))) + ")" for r in range(n_rows))
    return f"SELECT {_key_list(spec, 't')} FROM {ident(schema)}.{ident(spec.name)} t WHERE ({', '.join(ident(k) for k in spec.key)}) IN ({tuples})"


def build_params(spec: TableSpec, rows: Sequence[dict[str, Any]]) -> dict[str, Any]:
    return {f"r{r}_{i}": row[c] for r, row in enumerate(rows) for i, c in enumerate(spec.column_names)}


def build_delete(spec: TableSpec, schema: str, n_keys: int) -> str:
    k = spec.key
    tuples = ", ".join("(" + ", ".join(f":d{r}_{i}" for i in range(len(k))) + ")" for r in range(n_keys))
    return (f"DELETE FROM {ident(schema)}.{ident(spec.name)} WHERE ({', '.join(ident(c) for c in k)}) IN ({tuples})")


def advisory_key(spec: TableSpec, year: str, province: str | None) -> str:
    return f"rice-ingest:{spec.name}:{year}:{province or '*'}"


# ---- the writer ---------------------------------------------------------------------------------------------------
class PlatformWriter:
    def __init__(self, engine: AsyncEngine, settings: Settings, breaker: CircuitBreaker):
        self.engine, self.settings, self.breaker = engine, settings, breaker
        self.schema = settings.platform_schema

    async def _call(self, fn: Callable[[], Awaitable[T]]) -> T:
        self.breaker.before_call()
        try:
            result = await fn()
        except PoolTimeout:
            self.breaker.cancel_trial()
            raise Busy("platform connection pool is exhausted", headers={"Retry-After": "2"}) from None
        except (OperationalError, InterfaceError, OSError, asyncio.TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as e:
            if sqlstate(e) in RETRYABLE:           # lock/deadlock trouble is contention, not a dead database
                self.breaker.cancel_trial()
                raise
            self.breaker.record_failure()
            raise PlatformUnavailable("platform database is unavailable", details=type(e).__name__) from None
        except DBAPIError as e:
            if e.connection_invalidated:
                self.breaker.record_failure()
                raise PlatformUnavailable("platform database connection was lost") from None
            self.breaker.cancel_trial()
            raise
        except BaseException:
            self.breaker.cancel_trial()
            raise
        self.breaker.record_success()
        return result

    async def ping(self) -> None:
        async def go():
            async with self.engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
        await self._call(go)

    # ---- whole-run exclusion across replicas ---------------------------------------------------------------------
    @asynccontextmanager
    async def advisory_lock(self, spec: TableSpec, year: str, province: str | None, *, shared: bool = False) -> AsyncIterator[None]:
        """Session-level Postgres advisory lock, held on a dedicated connection for the whole run.

        ``shared=False`` (sync runs) excludes every other holder; ``shared=True`` (direct payload writes) only excludes
        an exclusive holder, so many payload writers may run together but never alongside a sync of the same scope.
        The connection is AUTOCOMMIT: a lock held inside an open transaction would be killed by
        idle_in_transaction_session_timeout after 60 s and the lock would silently vanish mid-run.
        NOTE: needs a direct (or session-pooled) connection; with PgBouncer in transaction mode use the 5432 backend.
        """
        key = advisory_key(spec, year, province)
        fn = "pg_try_advisory_lock_shared" if shared else "pg_try_advisory_lock"
        unfn = "pg_advisory_unlock_shared" if shared else "pg_advisory_unlock"
        raw = await self._call(self.engine.connect)     # a refused connection must become a 503, not a raw OSError
        conn = await raw.execution_options(isolation_level="AUTOCOMMIT")
        locked, unlocked = False, False
        try:
            async def take():
                r = await conn.execute(text(f"SELECT {fn}(hashtextextended(:k, 0))"), {"k": key})
                return bool(r.scalar_one())
            locked = await self._call(take)
            if not locked:
                raise Conflict("another run for the same table and scope is already in progress",
                               details={"table": spec.name, "year": year, "province": province}, headers={"Retry-After": "10"})
            yield
        finally:
            try:
                if locked:
                    await conn.execute(text(f"SELECT {unfn}(hashtextextended(:k, 0))"), {"k": key})
                    unlocked = True
            except Exception:           # connection died: the lock goes with the session
                pass
            finally:
                if locked and not unlocked:
                    await conn.invalidate()      # never hand a possibly-still-locked session back to the pool
                await conn.close()

    # ---- reads on the platform -----------------------------------------------------------------------------------
    async def count(self, spec: TableSpec, year: str, province: str | None) -> int:
        async def go():
            async with self.engine.connect() as conn:
                r = await conn.execute(text(f"SELECT count(*) FROM {ident(self.schema)}.{ident(spec.name)} WHERE {scope_where(spec)}"),
                                       scope_params(spec, year, province))
                return int(r.scalar_one())
        return await self._call(go)

    async def keys(self, spec: TableSpec, year: str, province: str | None) -> set[tuple]:
        cols = ", ".join(ident(k) for k in spec.key)

        async def go():
            async with self.engine.connect() as conn:
                r = await conn.execute(text(f"SELECT {cols} FROM {ident(self.schema)}.{ident(spec.name)} WHERE {scope_where(spec)}"),
                                       scope_params(spec, year, province))
                return {tuple(row) for row in r.fetchall()}
        return await self._call(go)

    # ---- writes --------------------------------------------------------------------------------------------------
    async def write_rows(self, spec: TableSpec, rows: Sequence[dict[str, Any]], *, update: bool) -> BatchResult:
        """Write rows in chunks; each chunk is one transaction with bounded retry. A chunk the database refuses on data
        grounds (CHECK / FK / type) is replayed row by row so one bad row cannot sink its neighbours."""
        total = BatchResult()
        size = chunk_size(spec)
        for i in range(0, len(rows), size):
            total.add(await self._write_chunk(spec, list(rows[i:i + size]), update=update))
        return total

    async def _write_chunk(self, spec: TableSpec, chunk: list[dict[str, Any]], *, update: bool) -> BatchResult:
        attempt, rowwise = 0, False
        while True:
            try:
                if rowwise:
                    return await self._call(lambda: self._execute_rowwise(spec, chunk, update=update))
                return await self._call(lambda: self._execute_chunk(spec, chunk, update=update))
            except DATA_ERRORS:
                if rowwise:
                    raise PlatformQueryFailed("write to the platform failed", details="data error during row-by-row replay") from None
                rowwise = True          # a CHECK / FK / type refusal: replay one row at a time, retries still apply
            except (DBAPIError, OSError) as e:
                if sqlstate(e) in RETRYABLE and attempt < self.settings.write_retries:
                    attempt += 1
                    await asyncio.sleep(min(2.0, 0.1 * 2 ** attempt) * (0.5 + random.random()))
                    continue
                if sqlstate(e) in RETRYABLE:
                    raise Busy("platform is busy (lock contention); retry later", headers={"Retry-After": "5"}) from None
                raise PlatformQueryFailed("write to the platform failed", details=sqlstate(e)) from None

    async def _execute_chunk(self, spec: TableSpec, chunk: list[dict[str, Any]], *, update: bool, conn: AsyncConnection | None = None) -> BatchResult:
        sql = build_insert(spec, self.schema, len(chunk), update=update)
        params = build_params(spec, chunk)

        async def run(c: AsyncConnection) -> BatchResult:
            upserting = update and not spec.append_only
            existing: set[tuple] = set()
            if upserting:
                ex_params = {f"e{r}_{i}": row[k] for r, row in enumerate(chunk) for i, k in enumerate(spec.key)}
                existing = {tuple(r) for r in (await c.execute(text(build_existing(spec, self.schema, len(chunk))), ex_params)).fetchall()}
            written = [tuple(r) for r in (await c.execute(text(sql), params)).fetchall()]
            if upserting:
                upd = sum(1 for k in written if k in existing)
                return BatchResult(inserted=len(written) - upd, updated=upd, unchanged=len(chunk) - len(written))
            return BatchResult(inserted=len(written), skipped_existing=len(chunk) - len(written))

        if conn is not None:
            return await run(conn)
        async with self.engine.begin() as c:
            return await run(c)

    async def _execute_rowwise(self, spec: TableSpec, chunk: list[dict[str, Any]], *, update: bool) -> BatchResult:
        out = BatchResult()
        async with self.engine.begin() as conn:
            for row in chunk:
                try:
                    async with conn.begin_nested():
                        out.add(await self._execute_chunk(spec, [row], update=update, conn=conn))
                except DATA_ERRORS as e:
                    out.refused.append(({k: str(row[k])[:60] for k in spec.key}, f"platform refused the row ({sqlstate(e)}: {_short(e)})"))
        return out

    async def delete_keys(self, spec: TableSpec, keys: Sequence[tuple]) -> int:
        if not spec.deletable:
            raise ServiceError(f"{spec.name} is not deletable")   # callers check first; this is the backstop
        deleted = 0
        size = max(1, MAX_PARAMS // len(spec.key))
        for i in range(0, len(keys), size):
            part = keys[i:i + size]
            sql = build_delete(spec, self.schema, len(part))
            params = {f"d{r}_{j}": v for r, k in enumerate(part) for j, v in enumerate(k)}

            async def go(sql=sql, params=params) -> int:
                async with self.engine.begin() as conn:
                    return (await conn.execute(text(sql), params)).rowcount

            attempt = 0
            while True:
                try:
                    deleted += await self._call(go)
                    break
                except DBAPIError as e:
                    if sqlstate(e) in RETRYABLE and attempt < self.settings.write_retries:
                        attempt += 1
                        await asyncio.sleep(min(2.0, 0.1 * 2 ** attempt) * (0.5 + random.random()))
                        continue
                    if sqlstate(e) in RETRYABLE:
                        raise Busy("platform is busy (lock contention); retry later", headers={"Retry-After": "5"}) from None
                    raise PlatformQueryFailed("delete on the platform failed", details=sqlstate(e)) from None
        return deleted


def _short(e: BaseException) -> str:
    """A reason that cannot contain row values. A data error (bad value for the type) can echo the value in its message,
    so only a fixed phrase is kept; constraint errors name the constraint (first line) and drop the DETAIL line."""
    if isinstance(e, DataError):
        return "value does not fit the column type"
    return str(getattr(e, "orig", e)).splitlines()[0][:160]
