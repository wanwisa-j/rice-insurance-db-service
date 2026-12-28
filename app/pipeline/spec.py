"""Declarative description of one table that crosses from the rice DB to the platform DB.

Everything the service does with a table (what to read, what to accept, what the conflict target is, whether it may
be deleted) comes from its TableSpec, so adding a table is one entry in ``tables.py`` and no new code path.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Callable

# kinds a column can have; validation.py knows how to coerce each one
KINDS = frozenset({"text", "int", "float", "numeric", "date", "timestamp", "timestamptz", "bool", "geom"})


@dataclass(frozen=True)
class Col:
    name: str
    kind: str = "text"
    required: bool = False
    max_len: int = 255                      # text only
    pattern: re.Pattern | None = None       # text only; must fullmatch
    choices: frozenset[str] | None = None   # text only
    minimum: float | Decimal | int | None = None
    maximum: float | Decimal | int | None = None
    future_ok: bool = False                 # date / timestamp: may lie after today (harvest dates, windows)
    geom_types: frozenset[str] | None = None  # geom only, e.g. {"MultiPolygon"}; None = any polygonal type
    pii: bool = False                       # personal data: never logged, listed in the docs

    def __post_init__(self) -> None:
        if self.kind not in KINDS:
            raise ValueError(f"unknown column kind {self.kind!r} for {self.name}")


RowCheck = Callable[[dict], str | None]  # returns a reason string when the row is inconsistent


@dataclass(frozen=True)
class TableSpec:
    name: str
    columns: tuple[Col, ...]
    key: tuple[str, ...]                    # conflict target on both sides (the real unique key)
    year_col: str                           # column that carries the crop year (rnr: project_year, an integer)
    province_col: str | None = "province_name"
    order_by: tuple[str, ...] = ()          # keyset order inside a scope; defaults to key minus scope columns
    append_only: bool = False               # INSERT ... ON CONFLICT DO NOTHING only; no update, no delete
    deletable: bool = True                  # may rows be deleted on the platform at all
    row_checks: tuple[RowCheck, ...] = field(default_factory=tuple)
    description: str = ""

    # ---- derived helpers -------------------------------------------------------------------------------------
    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns)

    @property
    def by_name(self) -> dict[str, Col]:
        return {c.name: c for c in self.columns}

    @property
    def scope_cols(self) -> tuple[str, ...]:
        return (self.year_col,) + ((self.province_col,) if self.province_col else ())

    @property
    def cursor_cols(self) -> tuple[str, ...]:
        """Columns that make rows inside one scope unique and give a stable keyset order."""
        if self.order_by:
            return self.order_by
        return tuple(k for k in self.key if k not in self.scope_cols)

    @property
    def update_cols(self) -> tuple[str, ...]:
        return tuple(c for c in self.column_names if c not in self.key)

    def validate(self) -> None:
        names = set(self.column_names)
        for k in (*self.key, self.year_col, *self.cursor_cols):
            if k not in names:
                raise ValueError(f"{self.name}: {k!r} is not a column")
        if self.province_col and self.province_col not in names:
            raise ValueError(f"{self.name}: province column {self.province_col!r} is not a column")
        if len(names) != len(self.columns):
            raise ValueError(f"{self.name}: duplicate column names")
