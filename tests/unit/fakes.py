"""In-memory stand-ins for the two databases, behind the same interface as SourceReader / PlatformWriter.
The real IngestService, middleware, auth, limits and validation run on top of them, so API behaviour is tested with no DB."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import date

import httpx

from app.common.errors import Conflict, PlatformUnavailable, SourceUnavailable
from app.core.config import Settings
from app.core.context import Context
from app.core.resilience import Bulkhead, CircuitBreaker, RateLimiter
from app.main import create_app
from app.pipeline.platform_writer import BatchResult, advisory_key
from app.pipeline.source_reader import decode_cursor
from app.pipeline.spec import TableSpec
from app.pipeline.tables import REGISTRY
from app.services.ingest_service import IngestService

SQUARE = "MULTIPOLYGON(((100.45 14.59,100.451 14.59,100.451 14.591,100.45 14.591,100.45 14.59)))"


def reg_row(i: int, year="2026", province="อ่างทอง", **over) -> dict:
    row = {c: None for c in REGISTRY["agriculturist_registration"].column_names}
    row.update(activity_id=f"{2600000000 + i}", year_ad=year, province_name=province, plantation_date=date(2026, 6, 1),
               produce_date=date(2026, 10, 1), geometry_type="parcel", geom=SQUARE)
    row.update(over)
    return row


def scope_ok(spec: TableSpec, row: dict, year: str, province: str | None) -> bool:
    return str(row[spec.year_col]) == str(year) and (province is None or row.get(spec.province_col) == province)


class FakeReader:
    def __init__(self):
        self.rows: dict[str, list[dict]] = {}
        self.fail: Exception | None = None
        self.delay = 0.0
        self.calls = 0

    async def _gate(self):
        self.calls += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail:
            raise self.fail

    def _scoped(self, spec, year, province):
        return [r for r in self.rows.get(spec.name, []) if scope_ok(spec, r, year, province)]

    async def ping(self):
        await self._gate()

    async def count(self, spec, year, province):
        await self._gate()
        return len(self._scoped(spec, year, province))

    async def keys(self, spec, year, province):
        await self._gate()
        return {tuple(r[k] for k in spec.key) for r in self._scoped(spec, year, province)}

    async def page(self, spec, year, province, *, limit, after):
        await self._gate()
        rows = sorted(self._scoped(spec, year, province), key=lambda r: tuple(r[c] for c in spec.cursor_cols))
        if after is not None:
            rows = [r for r in rows if tuple(r[c] for c in spec.cursor_cols) > tuple(after)]
        return [dict(r) for r in rows[:limit]]

    async def pages(self, spec, year, province, *, batch_size, max_rows, cursor):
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


class FakeWriter:
    def __init__(self):
        self.store: dict[str, dict[tuple, dict]] = {}
        self.writes = 0           # number of write_rows / delete_keys calls: 0 means the platform was never written to
        self.reads = 0
        self.fail: Exception | None = None
        self.delay = 0.0
        self.held: dict = {}
        self.in_flight = 0
        self.peak = 0

    async def ping(self):
        if self.fail:
            raise self.fail

    @asynccontextmanager
    async def advisory_lock(self, spec, year, province, *, shared=False):
        """Same rules as pg_try_advisory_lock / _shared: exclusive excludes all, shared excludes only an exclusive holder."""
        key = advisory_key(spec, year, province)
        mode = self.held.get(key)               # None | "x" | ("s", count)
        if mode == "x" or (mode is not None and not shared):
            raise Conflict("another run for the same table and scope is already in progress")
        if shared:
            self.held[key] = ("s", (mode[1] if mode else 0) + 1)
        else:
            self.held[key] = "x"
        try:
            yield
        finally:
            cur = self.held.get(key)
            if cur == "x" or cur is None or cur[1] <= 1:
                self.held.pop(key, None)
            else:
                self.held[key] = ("s", cur[1] - 1)

    async def count(self, spec, year, province):
        self.reads += 1
        return len([1 for r in self.store.get(spec.name, {}).values() if scope_ok(spec, r, year, province)])

    async def keys(self, spec, year, province):
        self.reads += 1
        return {k for k, r in self.store.get(spec.name, {}).items() if scope_ok(spec, r, year, province)}

    async def write_rows(self, spec, rows, *, update):
        self.writes += 1
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
            if self.fail:
                raise self.fail
            res, table = BatchResult(), self.store.setdefault(spec.name, {})
            for r in rows:
                k = tuple(r[c] for c in spec.key)
                if k not in table:
                    table[k] = dict(r)
                    res.inserted += 1
                elif update and not spec.append_only:
                    if table[k] == r:
                        res.unchanged += 1
                    else:
                        table[k] = dict(r)
                        res.updated += 1
                else:
                    res.skipped_existing += 1
            return res
        finally:
            self.in_flight -= 1

    async def delete_keys(self, spec, keys):
        self.writes += 1
        table = self.store.setdefault(spec.name, {})
        return sum(1 for k in keys if table.pop(tuple(k), None) is not None), []


def make_stack(**settings_kw):
    settings = Settings(env="test", service_token="", rate_limit_per_second=0, **settings_kw)
    reader, writer = FakeReader(), FakeWriter()
    sb = CircuitBreaker("source", threshold=3, reset_seconds=30, error_cls=SourceUnavailable)
    pb = CircuitBreaker("platform", threshold=3, reset_seconds=30, error_cls=PlatformUnavailable)
    runs = Bulkhead("sync_runs", settings.max_concurrent_runs, settings.bulkhead_wait_seconds)
    pay = Bulkhead("payload_writes", settings.max_concurrent_payload_writes, settings.bulkhead_wait_seconds)
    ctx = Context(settings=settings, service=IngestService(settings, reader, writer, runs, pay), reader=reader, writer=writer,
                  source_breaker=sb, platform_breaker=pb, run_slots=runs, payload_slots=pay,
                  limiter=RateLimiter(settings.rate_limit_per_second, settings.rate_limit_burst))
    return settings, ctx, reader, writer


def make_client(ctx: Context, settings: Settings) -> httpx.AsyncClient:
    app = create_app(settings, context=ctx)
    app.state.ctx = ctx          # httpx's ASGITransport does not run lifespan
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url="http://test")
