"""Orchestration and safety gates. The order of checks is the point of this module:

  1. shape of the request (year range, province, mode, table capabilities)      -> 422, nothing touched
  2. write gate (dry_run / ALLOW_DB_WRITE)                                       -> 403, nothing touched
  3. bulkhead (bounded concurrency per replica)                                  -> 503 + Retry-After
  4. advisory lock (one run per table+scope across all replicas)                 -> 409
  5. read source (breaker)  ->  validate every row  ->  reject-ratio guard
  6. write platform in per-batch transactions (breaker, retry, bad-row isolation)
  7. mirror only: delete-missing, behind the empty-source and delete-ratio guards
"""
from __future__ import annotations

import asyncio
import time
import uuid
from contextlib import AsyncExitStack
from typing import Any

from app.common.errors import GuardRejected, InvalidRequest
from app.common.log import log
from app.core import metrics
from app.core.config import Settings, today_bangkok
from app.core.gate import DRY_RUN_REASON, db_write_allowed, require_write_allowed
from app.core.resilience import Bulkhead
from app.pipeline.platform_writer import BatchResult, PlatformWriter
from app.pipeline.source_reader import SourceReader, encode_cursor
from app.pipeline.spec import TableSpec
from app.pipeline.validation import RowRejected, coerce, row_ref, validate_province, validate_row, validate_year
from app.schemas.ingest import DeleteRequest, RowsRequest, SyncRequest

SAMPLE_LIMIT = 20
MIN_ROWS_FOR_RATIO = 50     # a ratio over a handful of rows says nothing; the guard starts to bite after this many


class IngestService:
    def __init__(self, settings: Settings, reader: SourceReader, writer: PlatformWriter,
                 run_slots: Bulkhead, payload_slots: Bulkhead):
        self.settings, self.reader, self.writer = settings, reader, writer
        self.run_slots, self.payload_slots = run_slots, payload_slots

    # ---- shared request checks -----------------------------------------------------------------------------------
    def _scope(self, spec: TableSpec, year: Any, province: str | None) -> tuple[str, str | None]:
        y = validate_year(year, self.settings)
        if spec.province_col:
            if province is None:
                raise InvalidRequest(f"province_name is required for {spec.name}")
            return y, validate_province(province, self.settings)
        if province is not None:
            raise InvalidRequest(f"{spec.name} has no province column; remove province_name")
        return y, None

    def _guard_rejects(self, read: int, rejected: int) -> None:
        if read >= MIN_ROWS_FOR_RATIO and rejected / read > self.settings.max_reject_ratio:
            raise GuardRejected(
                f"{rejected} of {read} rows failed validation (> {self.settings.max_reject_ratio:.0%}); "
                "refusing to continue. Rows already written stay (writes are idempotent); fix the source data and re-run.",
                details={"read": read, "rejected": rejected})

    def _write_mode(self, dry_run: bool) -> bool:
        """True = a real write will happen. dry_run=false without ALLOW_DB_WRITE=1 is an error, never a silent dry-run."""
        if dry_run:
            return False
        require_write_allowed()
        return True

    # ---- sync: rice DB -> platform ------------------------------------------------------------------------------
    async def sync(self, spec: TableSpec, req: SyncRequest) -> dict[str, Any]:
        year, province = self._scope(spec, req.year_ad, req.province_name)
        if req.mode == "mirror":
            if not spec.deletable or spec.append_only:
                raise GuardRejected(f"{spec.name} does not allow deletes, so mirror mode is not available")
            if req.cursor:
                raise InvalidRequest("mirror needs a complete scan; do not pass a cursor")
        write = self._write_mode(req.dry_run)
        batch = min(req.batch_size or self.settings.sync_batch_size, self.settings.sync_max_batch_size)
        max_rows = min(req.max_rows or self.settings.sync_default_max_rows, self.settings.sync_hard_max_rows)
        run_id, started = uuid.uuid4().hex[:12], time.monotonic()
        out: dict[str, Any] = {
            "run_id": run_id, "table": spec.name, "year_ad": year, "province_name": province, "mode": req.mode,
            "dry_run": not write, "dry_run_reason": None if write else ("dry_run=true" if req.dry_run else DRY_RUN_REASON),
            "source_total": None, "read": 0, "valid": 0, "rejected": 0, "rejected_samples": [],
            "inserted": 0, "updated": 0, "unchanged": 0, "skipped_existing": 0, "refused_by_platform": 0,
            "refused_samples": [], "deleted": 0, "would_delete": None, "truncated": False, "next_cursor": None,
        }
        status = "failed"
        try:
            async with self.run_slots.slot(), AsyncExitStack() as stack:
                if write:
                    await stack.enter_async_context(self.writer.advisory_lock(spec, year, province))
                out["source_total"] = await self.reader.count(spec, year, province)
                if req.mode == "mirror" and out["source_total"] > max_rows:
                    raise GuardRejected(f"mirror of {out['source_total']} rows exceeds max_rows={max_rows}; narrow the scope")
                if req.mode == "mirror" and out["source_total"] == 0:
                    raise GuardRejected("the rice DB returned no rows for this scope; refusing to mirror (that would delete everything)")
                last_row = None
                src_keys: set[tuple] = set()      # keys as they will be STORED (normalised); rejected rows keep their raw key
                async for rows in self.reader.pages(spec, year, province, batch_size=batch, max_rows=max_rows, cursor=req.cursor):
                    # CPU-bound (geometry parsing): keep it off the event loop so /health and other requests stay responsive
                    valid = await asyncio.to_thread(self._validate_page, spec, rows, out, year, province, src_keys)
                    self._guard_rejects(out["read"], out["rejected"])
                    if write and valid:
                        res = await self.writer.write_rows(spec, valid, update=req.mode != "insert")
                        self._absorb(out, res, spec)
                    last_row = rows[-1]
                if last_row is not None and out["read"] >= max_rows:
                    more = await self.reader.page(spec, year, province, limit=1, after=[last_row[c] for c in spec.cursor_cols])
                    out["truncated"] = bool(more)
                    if more:
                        out["next_cursor"] = encode_cursor(spec, last_row)
                if req.mode == "mirror":
                    await self._mirror_delete(spec, year, province, out, src_keys, write=write)
            status = "ok" if not out["rejected"] and not out["refused_by_platform"] else "partial"
            return self._finish(out, started, spec, req.mode, status)
        except BaseException as e:
            metrics.RUNS.labels(spec.name, req.mode, getattr(e, "code", "error")).inc()
            log.warning("run {} {} {}/{} failed: {}", run_id, spec.name, year, province, getattr(e, "code", type(e).__name__))
            raise

    def _validate_page(self, spec: TableSpec, rows: list[dict], out: dict, year: str, province: str | None,
                       src_keys: set[tuple]) -> list[dict]:
        valid, page_keys = [], set()
        for raw in rows:
            out["read"] += 1
            try:
                row = validate_row(spec, raw, self.settings, expect_year=year, expect_province=province)
                k = tuple(row[c] for c in spec.key)
                if k in page_keys:      # two source keys that normalise to the same stored key would collide inside one INSERT
                    raise RowRejected("key collides with another row after normalisation (whitespace / unicode form)")
                page_keys.add(k)
                src_keys.add(k)
                valid.append(row)
            except RowRejected as e:
                src_keys.add(tuple(raw.get(c) for c in spec.key))     # a rejected row still exists in the source: never delete its twin
                out["rejected"] += 1
                if len(out["rejected_samples"]) < SAMPLE_LIMIT:
                    out["rejected_samples"].append({"key": row_ref(spec, raw), "reason": str(e)})
        out["valid"] += len(valid)
        return valid

    @staticmethod
    def _absorb(out: dict, res: BatchResult, spec: TableSpec) -> None:
        out["inserted"] += res.inserted
        out["updated"] += res.updated
        out["unchanged"] += res.unchanged
        out["skipped_existing"] += res.skipped_existing
        out["refused_by_platform"] += len(res.refused)
        for key, why in res.refused:
            if len(out["refused_samples"]) < SAMPLE_LIMIT:
                out["refused_samples"].append({"key": key, "reason": why})

    async def _mirror_delete(self, spec: TableSpec, year: str, province: str | None, out: dict, src_keys: set[tuple], *, write: bool) -> None:
        if len(src_keys) == 0:
            raise GuardRejected("source key set is empty; refusing to delete")
        plat_keys = await self.writer.keys(spec, year, province)
        gone = sorted(plat_keys - src_keys, key=lambda k: tuple(str(x) for x in k))
        out["would_delete"] = len(gone)
        if plat_keys and len(gone) / len(plat_keys) > self.settings.max_delete_ratio:
            raise GuardRejected(
                f"mirror would delete {len(gone)} of {len(plat_keys)} platform rows (> {self.settings.max_delete_ratio:.0%}); "
                "refusing. If this is intended, delete the keys explicitly via /delete.",
                details={"would_delete": len(gone), "platform_rows": len(plat_keys)})
        if write and gone:
            out["deleted"], refused = await self.writer.delete_keys(spec, gone)
            self._absorb(out, BatchResult(refused=refused), spec)

    def _finish(self, out: dict, started: float, spec: TableSpec, mode: str, status: str) -> dict:
        out["duration_ms"] = int((time.monotonic() - started) * 1000)
        metrics.RUNS.labels(spec.name, mode, status).inc()
        metrics.RUN_SECONDS.labels(spec.name).observe(out["duration_ms"] / 1000)
        for k in ("inserted", "updated", "unchanged", "skipped_existing", "rejected", "refused_by_platform", "deleted"):
            if out[k]:
                metrics.ROWS.labels(spec.name, k).inc(out[k])
        log.info("run {} {} {}/{} mode={} dry={} read={} valid={} rejected={} ins={} upd={} del={} {}ms",
                 out["run_id"], spec.name, out["year_ad"], out["province_name"], mode, out["dry_run"], out["read"],
                 out["valid"], out["rejected"], out["inserted"], out["updated"], out["deleted"], out["duration_ms"])
        return out

    # ---- direct payload writes --------------------------------------------------------------------------------
    def _check_payload_size(self, n: int) -> None:
        if n > self.settings.max_payload_rows:
            raise InvalidRequest(f"at most {self.settings.max_payload_rows} rows per call (got {n})")

    async def write_rows(self, spec: TableSpec, req: RowsRequest, *, update: bool) -> dict[str, Any]:
        year, province = self._scope(spec, req.year_ad, req.province_name)
        self._check_payload_size(len(req.rows))
        write = self._write_mode(req.dry_run)
        started, run_id = time.monotonic(), uuid.uuid4().hex[:12]
        out: dict[str, Any] = {"run_id": run_id, "table": spec.name, "year_ad": year, "province_name": province,
                               "mode": "upsert" if update else "insert", "dry_run": not write, "read": 0, "valid": 0,
                               "rejected": 0, "rejected_samples": [], "inserted": 0, "updated": 0, "unchanged": 0,
                               "skipped_existing": 0, "refused_by_platform": 0, "refused_samples": [], "deleted": 0}
        def check_rows() -> list[dict]:
            valid, seen = [], set()
            for raw in req.rows:
                out["read"] += 1
                try:
                    row = validate_row(spec, raw, self.settings, expect_year=year, expect_province=province)
                    k = tuple(row[c] for c in spec.key)
                    if k in seen:
                        raise RowRejected("duplicate key inside this request")
                    seen.add(k)
                    valid.append(row)
                except RowRejected as e:
                    out["rejected"] += 1
                    if len(out["rejected_samples"]) < SAMPLE_LIMIT:
                        out["rejected_samples"].append({"key": row_ref(spec, raw), "reason": str(e)})
            return valid

        valid = await asyncio.to_thread(check_rows)
        out["valid"] = len(valid)
        if out["rejected"] and out["rejected"] / out["read"] > self.settings.max_reject_ratio:
            raise GuardRejected(f"{out['rejected']} of {out['read']} rows failed validation; nothing was written",
                                details={"rejected_samples": out["rejected_samples"]})
        if write and valid:
            async with self.payload_slots.slot(), self.writer.advisory_lock(spec, year, province, shared=True):
                self._absorb(out, await self.writer.write_rows(spec, valid, update=update), spec)
        return self._finish(out, started, spec, out["mode"], "ok" if not out["rejected"] else "partial")

    async def delete_rows(self, spec: TableSpec, req: DeleteRequest) -> dict[str, Any]:
        if not spec.deletable or spec.append_only:
            raise GuardRejected(f"{spec.name} does not allow deletes")
        year, province = self._scope(spec, req.year_ad, req.province_name)
        self._check_payload_size(len(req.keys))
        write = self._write_mode(req.dry_run)
        keys, rejected, seen = [], [], set()
        for raw in req.keys:
            try:
                if not isinstance(raw, dict) or set(raw) != set(spec.key):
                    raise RowRejected(f"each key must have exactly these fields: {list(spec.key)}")
                k = tuple(coerce(spec.by_name[c], raw[c], self.settings, today_bangkok()) for c in spec.key)
                if any(v is None for v in k):
                    raise RowRejected("key fields cannot be empty")
                if str(raw[spec.year_col]).strip() != year or (spec.province_col and raw[spec.province_col] != province):
                    raise RowRejected("key is outside the requested year/province")
                if k not in seen:
                    seen.add(k)
                    keys.append(k)
            except RowRejected as e:
                rejected.append({"key": row_ref(spec, raw), "reason": str(e)})
        if rejected:      # a delete with any malformed key is refused whole: never guess what the caller meant
            raise GuardRejected("some keys are invalid; nothing was deleted", details={"rejected_samples": rejected[:SAMPLE_LIMIT]})
        deleted, refused = 0, []
        if write:
            async with self.payload_slots.slot(), self.writer.advisory_lock(spec, year, province, shared=True):
                deleted, refused = await self.writer.delete_keys(spec, keys)
        log.info("delete {} {}/{} keys={} deleted={} dry={}", spec.name, year, province, len(keys), deleted, not write)
        return {"table": spec.name, "year_ad": year, "province_name": province, "dry_run": not write,
                "requested": len(keys), "deleted": deleted, "refused_by_platform": len(refused),
                "refused_samples": [{"key": k, "reason": r} for k, r in refused[:SAMPLE_LIMIT]]}

    # ---- read-only comparison ------------------------------------------------------------------------------------
    async def compare(self, spec: TableSpec, year: Any, province: str | None) -> dict[str, Any]:
        y, p = self._scope(spec, year, province)
        src = await self.reader.count(spec, y, p)
        plat = await self.writer.count(spec, y, p)
        return {"table": spec.name, "year_ad": y, "province_name": p, "source_rows": src, "platform_rows": plat,
                "difference": src - plat, "in_sync": src == plat}
