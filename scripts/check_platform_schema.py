"""READ-ONLY preflight: does the platform database look the way the service expects? Run this before any real write.

    PLATFORM_DSN='postgresql+asyncpg://user:***@host:5432/db' .venv/bin/python scripts/check_platform_schema.py

For every table in app/pipeline/tables.py it checks: the table exists in PLATFORM_SCHEMA; every column the service sends
exists with a compatible type; a unique index covers exactly the conflict key (otherwise ON CONFLICT cannot work); a
partition exists for the current year when the table is partitioned; the connecting role has SELECT/INSERT/UPDATE and
(where the spec allows) DELETE, and does NOT have CREATE on the schema (the service must never be able to run DDL).
It only runs SELECTs on catalogs; it never writes. Exit code 1 when something is wrong.
"""
from __future__ import annotations

import asyncio
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from sqlalchemy import text                                        # noqa: E402
from sqlalchemy.ext.asyncio import create_async_engine             # noqa: E402

from app.core.config import Settings                               # noqa: E402
from app.pipeline.tables import ALL                                # noqa: E402

TYPES = {
    "text": {"text", "character varying", "character"}, "int": {"integer", "smallint", "bigint"},
    "float": {"double precision", "real"}, "numeric": {"numeric"}, "date": {"date"},
    "timestamp": {"timestamp without time zone"}, "timestamptz": {"timestamp with time zone"},
    "bool": {"boolean"}, "geom": {"USER-DEFINED"},
}
UNIQUE_SQL = """
SELECT array_agg(a.attname::text ORDER BY a.attname) FROM pg_index i
JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey)
WHERE n.nspname = :s AND c.relname = :t AND i.indisunique GROUP BY i.indexrelid"""
PART_SQL = """
SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = to_regclass(:q)"""


async def main() -> int:
    s = Settings()
    schema, errors, warnings = s.platform_schema, [], []
    eng = create_async_engine(s.platform_dsn, connect_args={"timeout": 5})
    year = str(date.today().year)
    async with eng.connect() as c:
        who = (await c.execute(text("SELECT current_user, current_database()"))).one()
        print(f"connected as {who[0]} to {who[1]} (schema {schema}); read-only checks\n")
        if (await c.execute(text("SELECT has_schema_privilege(current_user, :s, 'CREATE')"), {"s": schema})).scalar_one():
            errors.append(f"role can CREATE in schema {schema}: the service role must not be able to run DDL")
        for spec in ALL:
            q = f"{schema}.{spec.name}"
            cols = {r[0]: r[1] for r in (await c.execute(text(
                "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = :s AND table_name = :t"),
                {"s": schema, "t": spec.name})).all()}
            if not cols:
                errors.append(f"{q}: table not found (or not visible to this role)")
                continue
            for col in spec.columns:
                if col.name not in cols:
                    errors.append(f"{q}.{col.name}: column missing")
                elif cols[col.name] not in TYPES[col.kind]:
                    errors.append(f"{q}.{col.name}: platform type {cols[col.name]!r}, service sends {col.kind}")
            uniques = [sorted(r[0]) for r in (await c.execute(text(UNIQUE_SQL), {"s": schema, "t": spec.name})).all()]
            if sorted(spec.key) not in uniques:
                errors.append(f"{q}: no unique index/constraint on exactly {list(spec.key)} (ON CONFLICT needs it)")
            bounds = [r[0] for r in (await c.execute(text(PART_SQL), {"q": q})).all()]
            if bounds and not any(f"'{year}'" in b or b == "DEFAULT" for b in bounds):
                warnings.append(f"{q}: partitioned, but no partition for {year}")
            for priv, needed in (("SELECT", True), ("INSERT", True), ("UPDATE", not spec.append_only), ("DELETE", spec.deletable)):
                has = (await c.execute(text("SELECT has_table_privilege(current_user, :q, :p)"), {"q": q, "p": priv})).scalar_one()
                if needed and not has:
                    errors.append(f"{q}: role lacks {priv}")
                if not needed and has:
                    warnings.append(f"{q}: role has {priv} but the service never needs it (least privilege)")
            print(f"  {'ok ' if not [e for e in errors if e.startswith(q)] else 'BAD'} {q}")
    await eng.dispose()
    print()
    for w in warnings:
        print("WARN ", w)
    for e in errors:
        print("ERROR", e)
    print(f"\n{len(errors)} error(s), {len(warnings)} warning(s)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
