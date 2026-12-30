"""Row- and request-level validation: the wall between a bad row (or a bad request) and the platform.

Rules, all strict (anything unexpected is rejected, never coerced into something plausible):
  * strings: no NUL / control characters, no surrounding junk, length-capped, optional pattern / choices
  * numbers: finite only (NaN / Infinity rejected), bool is not a number, ranges enforced
  * dates: ISO-8601 only, between 2000-01-01 and today (+ a day of clock skew) unless the column allows the future
  * geometry: WKT only, parseable, valid, non-empty, expected type, inside Thailand's bounding box, vertex-capped
  * year: 4 digits, >= MIN_YEAR and <= current year (Asia/Bangkok); a request for 2027 in 2026 is refused
Unknown columns are rejected (a typo must not silently drop data).
"""
from __future__ import annotations

import math
import re
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from shapely import wkt as shapely_wkt
from shapely.errors import ShapelyError
from shapely.geometry.base import BaseGeometry

from app.common.errors import InvalidRequest
from app.core.config import BANGKOK, Settings, max_allowed_year, today_bangkok
from app.pipeline.provinces import canonical_province
from app.pipeline.spec import Col, TableSpec

MIN_DATE = date(2000, 1, 1)
THAILAND_BBOX = (97.0, 5.0, 106.0, 21.0)       # lon_min, lat_min, lon_max, lat_max (generous)
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f​-‏  ﻿]")
_POLYGONAL = {"Polygon", "MultiPolygon"}
MAX_WKT_CHARS = 2_000_000
_PROVINCE = re.compile(r"[฀-๿A-Za-z0-9 ()._\-]{1,100}")


class RowRejected(ValueError):
    """The row cannot go to the platform; the message is safe to show (it never echoes personal data)."""


@dataclass
class Rejection:
    row_ref: dict[str, Any]     # the key columns only, never the whole row
    reason: str


# ---------------------------------------------------------------------------------------------------------------
# request-level
# ---------------------------------------------------------------------------------------------------------------
def validate_year(value: Any, settings: Settings, *, today: date | None = None) -> str:
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise InvalidRequest("year_ad must be a 4-digit year")
    s = str(value).strip()
    if not re.fullmatch(r"[0-9]{4}", s):
        raise InvalidRequest("year_ad must be a 4-digit year, e.g. '2026'")
    y = int(s)
    latest = max_allowed_year(settings, today)
    if y < settings.min_year or y > latest:
        raise InvalidRequest(f"year_ad {y} is outside the accepted range {settings.min_year}..{latest}",
                             details={"min_year": settings.min_year, "max_year": latest})
    return s


def validate_province(value: Any, settings: Settings | None = None) -> str:
    """Charset/length always; with ``settings.province_whitelist`` the name must also be one of the 77 Thai provinces
    (English variants such as KHON_KAEN are resolved to the Thai name, like common-db-service does)."""
    if not isinstance(value, str):
        raise InvalidRequest("province_name must be a string")
    s = unicodedata.normalize("NFC", value).strip()
    if not _PROVINCE.fullmatch(s):
        raise InvalidRequest("province_name has unsupported characters or length (1-100 Thai/Latin letters, digits, space, ().-)")
    if settings is not None and settings.province_whitelist:
        canon = canonical_province(s)
        if canon is None:
            raise InvalidRequest("province_name is not one of the 77 Thai provinces (check the spelling; English names such as KHON_KAEN are accepted)")
        return canon
    return s


# ---------------------------------------------------------------------------------------------------------------
# value-level
# ---------------------------------------------------------------------------------------------------------------
def _text(col: Col, v: Any) -> str | None:
    if not isinstance(v, str):
        raise RowRejected(f"{col.name}: expected a string")
    s = unicodedata.normalize("NFC", v).strip()
    if _CONTROL.search(s):
        raise RowRejected(f"{col.name}: contains control or invisible characters")
    if s == "":
        return None
    if len(s) > col.max_len:
        raise RowRejected(f"{col.name}: longer than {col.max_len} characters")
    if col.pattern is not None and not col.pattern.fullmatch(s):
        raise RowRejected(f"{col.name}: does not match the expected format")
    if col.choices is not None and s not in col.choices:
        raise RowRejected(f"{col.name}: not one of {sorted(col.choices)}")
    return s


def _int(col: Col, v: Any) -> int:
    if isinstance(v, bool) or not isinstance(v, (int, float, Decimal)) and not (isinstance(v, str) and re.fullmatch(r"-?[0-9]{1,18}", v.strip())):
        raise RowRejected(f"{col.name}: expected an integer")
    if isinstance(v, str):
        v = int(v.strip())
    if isinstance(v, (float, Decimal)):
        if not math.isfinite(v) or v != int(v):
            raise RowRejected(f"{col.name}: expected a whole number")
        v = int(v)
    _range(col, v)
    return v


def _float(col: Col, v: Any) -> float:
    if isinstance(v, bool) or not isinstance(v, (int, float, Decimal)):
        raise RowRejected(f"{col.name}: expected a number")
    f = float(v)
    if not math.isfinite(f):
        raise RowRejected(f"{col.name}: NaN / Infinity is not allowed")
    _range(col, f)
    return f


def _numeric(col: Col, v: Any) -> Decimal:
    if isinstance(v, bool) or not isinstance(v, (int, float, Decimal, str)):
        raise RowRejected(f"{col.name}: expected a number")
    try:
        d = Decimal(str(v).strip())
    except InvalidOperation:
        raise RowRejected(f"{col.name}: not a number") from None
    if not d.is_finite():
        raise RowRejected(f"{col.name}: NaN / Infinity is not allowed")
    _range(col, d)
    return d


def _range(col: Col, v: Any) -> None:
    if col.minimum is not None and v < col.minimum:
        raise RowRejected(f"{col.name}: below the minimum {col.minimum}")
    if col.maximum is not None and v > col.maximum:
        raise RowRejected(f"{col.name}: above the maximum {col.maximum}")


def _date(col: Col, v: Any, today: date) -> date:
    if isinstance(v, datetime):
        v = v.date()
    elif isinstance(v, str):
        try:
            v = date.fromisoformat(v.strip())
        except ValueError:
            raise RowRejected(f"{col.name}: not an ISO date (YYYY-MM-DD)") from None
    elif not isinstance(v, date):
        raise RowRejected(f"{col.name}: expected a date")
    if v < MIN_DATE:
        raise RowRejected(f"{col.name}: before {MIN_DATE.isoformat()}")
    limit = today + timedelta(days=366 * 2) if col.future_ok else today + timedelta(days=1)
    if v > limit:
        raise RowRejected(f"{col.name}: {v.isoformat()} is in the future")
    return v


def _timestamp(col: Col, v: Any, today: date, *, aware: bool) -> datetime:
    """``timestamp`` columns are stored naive (wall clock as given); ``timestamptz`` columns are stored aware."""
    if isinstance(v, str):
        try:
            v = datetime.fromisoformat(v.strip())
        except ValueError:
            raise RowRejected(f"{col.name}: not an ISO timestamp") from None
    elif isinstance(v, date) and not isinstance(v, datetime):
        v = datetime(v.year, v.month, v.day)
    elif not isinstance(v, datetime):
        raise RowRejected(f"{col.name}: expected a timestamp")
    if aware and v.tzinfo is None:
        v = v.replace(tzinfo=BANGKOK)
    elif not aware and v.tzinfo is not None:
        v = v.astimezone(BANGKOK).replace(tzinfo=None)
    _date(col, v.date(), today)
    return v


def parse_geometry(col: Col, v: Any, settings: Settings) -> str | None:
    """Return normalised WKT, or None for an empty geometry (stored as NULL, like the RNR pipeline does)."""
    if not isinstance(v, str):
        raise RowRejected(f"{col.name}: geometry must be WKT text")
    if len(v) > MAX_WKT_CHARS:
        raise RowRejected(f"{col.name}: geometry text is too large")
    s = v.strip()
    if s.upper().startswith("SRID="):
        s = s.split(";", 1)[-1]
    try:
        g: BaseGeometry = shapely_wkt.loads(s)
    except (ShapelyError, ValueError, TypeError, RecursionError):
        raise RowRejected(f"{col.name}: not valid WKT") from None
    if g.is_empty:
        return None
    if g.geom_type not in _POLYGONAL or (col.geom_types and g.geom_type not in col.geom_types):
        # RNR geometries may be a GeometryCollection of polygons; only polygonal content is meaningful here
        if not (col.geom_types is None and g.geom_type == "GeometryCollection" and all(p.geom_type in _POLYGONAL for p in g.geoms)):
            raise RowRejected(f"{col.name}: geometry type {g.geom_type} is not accepted here")
    if _vertex_count(g) > settings.max_geom_vertices:
        raise RowRejected(f"{col.name}: more than {settings.max_geom_vertices} vertices")
    if not g.is_valid:
        raise RowRejected(f"{col.name}: invalid geometry (self-intersection / bad ring)")
    minx, miny, maxx, maxy = g.bounds
    bx0, by0, bx1, by1 = THAILAND_BBOX
    if not (math.isfinite(minx + miny + maxx + maxy) and minx >= bx0 and maxx <= bx1 and miny >= by0 and maxy <= by1):
        raise RowRejected(f"{col.name}: geometry is outside Thailand (check lon/lat order and CRS)")
    return shapely_wkt.dumps(g, rounding_precision=9)


def _vertex_count(g: BaseGeometry) -> int:
    from shapely import get_num_coordinates
    return int(get_num_coordinates(g))


def coerce(col: Col, v: Any, settings: Settings, today: date) -> Any:
    if v is None:
        return None
    if col.kind == "text":
        return _text(col, v)
    if col.kind == "int":
        return _int(col, v)
    if col.kind == "float":
        return _float(col, v)
    if col.kind == "numeric":
        return _numeric(col, v)
    if col.kind == "date":
        return _date(col, v, today)
    if col.kind in ("timestamp", "timestamptz"):
        return _timestamp(col, v, today, aware=col.kind == "timestamptz")
    if col.kind == "bool":
        if not isinstance(v, bool):
            raise RowRejected(f"{col.name}: expected true/false")
        return v
    if col.kind == "geom":
        return parse_geometry(col, v, settings)
    raise AssertionError(col.kind)


# ---------------------------------------------------------------------------------------------------------------
# row-level
# ---------------------------------------------------------------------------------------------------------------
def validate_row(spec: TableSpec, row: Any, settings: Settings, *, today: date | None = None,
                 expect_year: str | None = None, expect_province: str | None = None) -> dict[str, Any]:
    """Return the cleaned row (only known columns, typed) or raise RowRejected."""
    if not isinstance(row, dict):
        raise RowRejected("row must be an object")
    today = today or today_bangkok()
    unknown = set(row) - set(spec.column_names)
    if unknown:
        raise RowRejected(f"unknown column(s): {sorted(str(u)[:30] for u in unknown)[:5]}")
    out: dict[str, Any] = {}
    for col in spec.columns:
        v = row.get(col.name)
        out[col.name] = coerce(col, v, settings, today)
        if out[col.name] is None and col.required:
            raise RowRejected(f"{col.name}: required")
    # the year / province of the row must be the ones that were asked for: a row for another scope is a bug upstream
    yc = out[spec.year_col]
    year_s = str(yc)
    if spec.year_col == "year_ad" or spec.by_name[spec.year_col].kind == "int":
        latest = max_allowed_year(settings, today)
        if not (settings.min_year <= int(year_s) <= latest):
            raise RowRejected(f"{spec.year_col} {year_s} is outside the accepted range {settings.min_year}..{latest}")
    if expect_year is not None and year_s != expect_year:
        raise RowRejected(f"{spec.year_col} {year_s} does not match the requested year {expect_year}")
    if spec.province_col:
        p = out[spec.province_col]
        if not _PROVINCE.fullmatch(p or ""):
            raise RowRejected(f"{spec.province_col}: unsupported characters")
        if expect_province is not None and p != expect_province:
            raise RowRejected(f"{spec.province_col} does not match the requested province")
    for check in spec.row_checks:
        reason = check(out)
        if reason:
            raise RowRejected(reason)
    return out


def row_ref(spec: TableSpec, row: Any) -> dict[str, Any]:
    """Key columns of a raw row for error reporting. Never anything else (farmer_info holds personal data)."""
    if not isinstance(row, dict):
        return {}
    ref = {}
    for k in spec.key:
        v = row.get(k)
        ref[k] = (str(v)[:60] if v is not None else None)
    return ref
