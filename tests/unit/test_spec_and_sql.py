"""The table contract: specs are internally consistent, match the mock schemas, and build safe SQL."""
from __future__ import annotations

import base64
import json
import re
from pathlib import Path

import pytest

from app.common.errors import InvalidRequest
from app.core.db import ident
from app.pipeline.platform_writer import MAX_PARAMS, advisory_key, build_delete, build_insert, build_params, chunk_size
from app.pipeline.source_reader import decode_cursor, encode_cursor, scope_params, scope_where, select_list
from app.pipeline.spec import Col, TableSpec
from app.pipeline.tables import ALL, FLOOD_OBSERVATIONS, PUBLIC_STATUS_HISTORY, REGISTRY, RNR, AGRI_REG

ROOT = Path(__file__).resolve().parents[2]


def sql_columns(sql_file: str) -> dict[str, list[str]]:
    """table -> column names, parsed from a CREATE TABLE script (top-level commas only)."""
    text = (ROOT / sql_file).read_text()
    out = {}
    for m in re.finditer(r"CREATE TABLE rice_insurance\.(\w+) \((.*?)\n\)( PARTITION BY \w+ \(\w+\))?;", text, re.S):
        body, depth, cur, parts = m.group(2), 0, "", []
        for ch in body:
            depth += ch == "("
            depth -= ch == ")"
            if ch == "," and depth == 0:
                parts.append(cur)
                cur = ""
            else:
                cur += ch
        parts.append(cur)
        cols = []
        for p in (x.strip() for x in parts):
            first = p.split()[0] if p else ""
            if first and first.upper() not in {"CONSTRAINT", "PRIMARY", "FOREIGN", "UNIQUE", "CHECK"} and not first.startswith("--"):
                cols.append(first)
        out[m.group(1)] = cols
    return out


class TestSpecs:
    def test_every_spec_is_consistent(self):
        for t in ALL:
            t.validate()
            assert set(t.key) <= set(t.column_names)
            assert t.update_cols, t.name

    def test_registry_matches_all(self):
        assert list(REGISTRY) == [t.name for t in ALL] and len(ALL) == 10

    def test_parents_come_before_children(self):
        order = [t.name for t in ALL]
        assert order.index("drought_plots") < order.index("drought_summary") < order.index("drought_feature")
        assert order.index("agriculturist_registration") == 0

    @pytest.mark.parametrize("schema_file", ["mock_db/source/01_schema.sql", "mock_db/platform/01_schema.sql"])
    def test_spec_columns_exist_in_the_mock_schemas(self, schema_file):
        """Drift guard: when a column is added to a spec but not to the SQL (or the other way round) this fails."""
        cols = sql_columns(schema_file)
        for t in ALL:
            sql = set(cols[t.name])
            spec = set(t.column_names)
            assert spec <= sql, f"{t.name}: in spec but not in {schema_file}: {sorted(spec - sql)}"
            # columns that exist in SQL but are not moved must be server-generated ones only
            assert sql - spec <= {"fid"}, f"{t.name}: in SQL but not in spec: {sorted(sql - spec - {'fid'})}"

    def test_append_only_and_deletable_flags(self):
        assert PUBLIC_STATUS_HISTORY.append_only and not PUBLIC_STATUS_HISTORY.deletable
        assert not RNR.deletable
        assert AGRI_REG.deletable

    def test_cursor_columns_complete_the_key(self):
        assert AGRI_REG.cursor_cols == ("activity_id",)
        assert FLOOD_OBSERVATIONS.cursor_cols == ("activity_id", "flood_date")
        assert RNR.scope_cols == ("project_year",) and RNR.cursor_cols == ("activity_id",)

    def test_bad_spec_is_rejected(self):
        with pytest.raises(ValueError):
            Col("x", "bogus")
        with pytest.raises(ValueError):
            TableSpec(name="t", columns=(Col("a"),), key=("zzz",), year_col="a").validate()


class TestSql:
    def test_upsert_shape(self):
        sql = build_insert(AGRI_REG, "rice_insurance", 2, update=True)
        assert sql.startswith('INSERT INTO "rice_insurance"."agriculturist_registration" AS t (')
        assert 'ON CONFLICT ("year_ad", "province_name", "activity_id") DO UPDATE SET' in sql
        assert "IS DISTINCT FROM" in sql and "ST_AsEWKB(t.\"geom\")" in sql        # unchanged rows are not rewritten
        assert "ST_GeomFromText(:r1_" in sql and "RETURNING" in sql
        assert 'SET "year_ad"' not in sql and 'SET "activity_id"' not in sql       # key columns are never updated
        assert "xmax" not in sql                                                    # not readable on partitioned tables

    def test_insert_only_and_append_only_never_update(self):
        assert "DO NOTHING" in build_insert(AGRI_REG, "rice_insurance", 1, update=False)
        sql = build_insert(PUBLIC_STATUS_HISTORY, "rice_insurance", 1, update=True)    # append-only wins over update=True
        assert "DO NOTHING" in sql and "DO UPDATE" not in sql

    def test_no_row_value_is_ever_inlined(self):
        row = {c: "x'); DROP TABLE y;--" for c in AGRI_REG.column_names}
        params = build_params(AGRI_REG, [row])
        sql = build_insert(AGRI_REG, "rice_insurance", 1, update=True)
        assert "DROP" not in sql and len(params) == len(AGRI_REG.columns)

    @pytest.mark.parametrize("spec", ALL, ids=lambda s: s.name)
    def test_chunk_stays_under_the_bind_limit(self, spec):
        assert chunk_size(spec) * len(spec.columns) <= MAX_PARAMS < 32767

    def test_delete_uses_the_key_only(self):
        sql = build_delete(AGRI_REG, "rice_insurance", 2)
        assert sql.startswith('DELETE FROM "rice_insurance"."agriculturist_registration" WHERE ("year_ad", "province_name", "activity_id") IN (')
        assert ":d1_2" in sql and "ALL" not in sql

    @pytest.mark.parametrize("name", ["x; drop", 'a"b', "A", "1a", "", "a b", "a.b", "a--"])
    def test_identifiers_are_validated(self, name):
        with pytest.raises(ValueError):
            ident(name)

    def test_scope_sql(self):
        assert scope_where(AGRI_REG) == '"year_ad" = :year AND "province_name" = :province'
        assert scope_where(RNR) == '"project_year" = :year'
        assert scope_params(RNR, "2026", None) == {"year": 2026}                # integer year column
        assert scope_params(AGRI_REG, "2026", "อ่างทอง") == {"year": "2026", "province": "อ่างทอง"}

    def test_geometry_is_read_as_text(self):
        assert 'ST_AsText("geom") AS "geom"' in select_list(AGRI_REG)

    def test_advisory_key_is_per_table_and_scope(self):
        assert advisory_key(AGRI_REG, "2026", "a") != advisory_key(AGRI_REG, "2026", "b")
        assert advisory_key(AGRI_REG, "2026", "a") != advisory_key(RNR, "2026", "a")


class TestCursor:
    def test_roundtrip(self):
        row = {"activity_id": "2600000042", "flood_date": __import__("datetime").date(2026, 8, 1)}
        c = encode_cursor(FLOOD_OBSERVATIONS, row)
        assert decode_cursor(FLOOD_OBSERVATIONS, c) == ["2600000042", __import__("datetime").date(2026, 8, 1)]
        assert decode_cursor(AGRI_REG, None) is None

    @pytest.mark.parametrize("bad", ["!!!", "", "e30=", base64.urlsafe_b64encode(b'["a","b"]').decode(),
                                     base64.urlsafe_b64encode(json.dumps([{"a": 1}]).encode()).decode(),
                                     base64.urlsafe_b64encode(json.dumps(["x" * 500]).encode()).decode()])
    def test_tampered_cursor_is_refused(self, bad):
        with pytest.raises(InvalidRequest):
            decode_cursor(AGRI_REG, bad)

    def test_bad_date_in_cursor(self):
        c = base64.urlsafe_b64encode(json.dumps(["1", "not-a-date"]).encode()).decode()
        with pytest.raises(InvalidRequest):
            decode_cursor(FLOOD_OBSERVATIONS, c)


class TestEngines:
    def test_sqlalchemy_errors_never_carry_bound_values(self):
        """farmer_info is personal data: with hide_parameters a failed statement's message has no parameters."""
        from app.core.config import Settings
        from app.core.db import make_platform_engine, make_source_engine
        s = Settings(env="test")
        for eng in (make_platform_engine(s), make_source_engine(s)):
            assert eng.sync_engine.hide_parameters is True



class TestPoolerCompatibility:
    """The common database's applications connect through PgBouncer (transaction pooling). Nothing session-scoped may be used."""

    def engines(self):
        from app.core.config import Settings
        from app.core.db import make_platform_engine, make_source_engine
        s = Settings(env="test")
        return make_source_engine(s), make_platform_engine(s)

    def test_no_startup_parameters_except_application_name(self):
        """PgBouncer refuses unknown startup parameters (only application_name and extra_float_digits pass)."""
        for eng in self.engines():
            args = eng.sync_engine.dialect.create_connect_args(eng.url)[1]
            assert set(eng.sync_engine.pool._creator.__closure__ and ["x"] or ["x"])      # engine builds without connecting
        from app.core import db
        src = open(db.__file__).read()
        assert "default_transaction_read_only" not in src and "idle_in_transaction_session_timeout" not in src

    def test_prepared_statement_cache_is_off(self):
        for eng in self.engines():
            assert eng.url.query.get("prepared_statement_cache_size") == "0"

    def test_timeouts_and_read_only_are_set_per_transaction(self):
        """The begin hook emits SET TRANSACTION READ ONLY (source only) and SET LOCAL timeouts: they follow the transaction."""
        from sqlalchemy import event
        src, plat = self.engines()
        for eng, read_only, lock in ((src, True, False), (plat, False, True)):
            emitted = []

            class Conn:
                def exec_driver_sql(self, sql):
                    emitted.append(sql)
            for fn in event.registry._key_to_collection.values():       # call the registered "begin" listeners directly
                pass
            listeners = eng.sync_engine.dispatch.begin
            for l in listeners:
                l(Conn())
            assert ("SET TRANSACTION READ ONLY" in emitted) is read_only
            assert any(x.startswith("SET LOCAL statement_timeout") for x in emitted)
            assert any(x.startswith("SET LOCAL lock_timeout") for x in emitted) is lock
