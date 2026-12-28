"""Request bodies. ``extra='forbid'`` everywhere: an unknown field is a mistake we want to hear about, not ignore."""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictBool


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=False)


class SyncRequest(_Strict):
    """Pull one scope (crop year [+ province]) from the rice DB and write it to the platform."""
    year_ad: str | int = Field(description="Crop year, e.g. '2026'. Not before MIN_YEAR and not after the current year.")
    province_name: str | None = Field(default=None, description="Required for tables that have a province column.")
    mode: Literal["insert", "upsert", "mirror"] = Field(
        default="upsert",
        description="insert = add missing keys only; upsert = insert + update changed; "
                    "mirror = upsert + delete platform rows that no longer exist in the rice DB (guarded).")
    dry_run: StrictBool = Field(default=True, description="Default true. A real write needs dry_run=false AND ALLOW_DB_WRITE=1.")
    batch_size: int | None = Field(default=None, ge=1, le=10_000, description="Rows per page / platform transaction.")
    max_rows: int | None = Field(default=None, ge=1, description="Stop after this many source rows; resume with next_cursor.")
    cursor: str | None = Field(default=None, max_length=1000, description="next_cursor from a previous truncated run.")


class RowsRequest(_Strict):
    """Rows pushed directly by a caller (for tools / backfills) instead of pulled from the rice DB."""
    year_ad: str | int
    province_name: str | None = None
    rows: list[dict[str, Any]] = Field(min_length=1)
    dry_run: StrictBool = True


class DeleteRequest(_Strict):
    year_ad: str | int
    province_name: str | None = None
    keys: list[dict[str, Any]] = Field(min_length=1, description="Key columns of the rows to delete (see GET /tables).")
    dry_run: StrictBool = True
