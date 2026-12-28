"""HTTP surface: routing and status codes only. Logic lives in services/ingest_service.py."""
from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from app.api.v1.deps import ctx, get_spec, guard
from app.core.gate import db_write_allowed
from app.pipeline.tables import ALL
from app.schemas.ingest import DeleteRequest, RowsRequest, SyncRequest

router = APIRouter(prefix="/api/v1", dependencies=[Depends(guard)], tags=["ingest"])


@router.get("/tables", summary="Tables this service can move, with keys and what is allowed")
async def list_tables(request: Request):
    c = ctx(request)
    return {
        "db_write_enabled": db_write_allowed(),
        "tables": [{
            "name": t.name, "description": t.description, "key": list(t.key),
            "scope": {"year": t.year_col, "province": t.province_col},
            "columns": [{"name": col.name, "kind": col.kind, "required": col.required, "pii": col.pii} for col in t.columns],
            "append_only": t.append_only, "deletable": t.deletable,
        } for t in ALL],
        "limits": {"min_year": c.settings.min_year, "max_payload_rows": c.settings.max_payload_rows,
                   "default_batch_size": c.settings.sync_batch_size, "default_max_rows": c.settings.sync_default_max_rows},
    }


@router.post("/sync/{table}", summary="Pull a scope from the rice DB and write it to the platform")
async def sync(table: str, body: SyncRequest, request: Request):
    return await ctx(request).service.sync(get_spec(table), body)


@router.post("/tables/{table}/upsert", summary="Insert new rows and update changed ones from the request body")
async def upsert(table: str, body: RowsRequest, request: Request):
    return await ctx(request).service.write_rows(get_spec(table), body, update=True)


@router.post("/tables/{table}/insert", summary="Insert rows whose key is missing; existing keys are left untouched")
async def insert(table: str, body: RowsRequest, request: Request):
    return await ctx(request).service.write_rows(get_spec(table), body, update=False)


@router.post("/tables/{table}/delete", summary="Delete rows by key (explicit; refused for append-only / no-delete tables)")
async def delete(table: str, body: DeleteRequest, request: Request):
    return await ctx(request).service.delete_rows(get_spec(table), body)


@router.get("/tables/{table}/compare", summary="Row counts of a scope on both sides (read-only)")
async def compare(table: str, request: Request, year_ad: str = Query(max_length=10),
                  province_name: str | None = Query(default=None, max_length=120)):
    return await ctx(request).service.compare(get_spec(table), year_ad, province_name)
