"""API behaviour through the real app, middleware and service, on in-memory databases."""
from __future__ import annotations

import asyncio
import json

import pytest

from app.common.errors import PlatformUnavailable, SourceUnavailable
from app.pipeline.provinces import THAI_NAMES
from tests.unit.fakes import SQUARE, make_client, make_stack, reg_row

AGRI = "/api/v1/sync/agriculturist_registration"


@pytest.fixture
def stack(monkeypatch):
    monkeypatch.setenv("ALLOW_DB_WRITE", "1")
    settings, ctx, reader, writer = make_stack()
    reader.rows["agriculturist_registration"] = [reg_row(i) for i in range(1, 121)]
    return settings, ctx, reader, writer


@pytest.fixture
async def client(stack):
    settings, ctx, *_ = stack
    async with make_client(ctx, settings) as c:
        yield c


def body(**over):
    b = {"year_ad": "2026", "province_name": "อ่างทอง", "dry_run": False}
    b.update(over)
    return b


# ---- ops ------------------------------------------------------------------------------------------------------------
class TestOps:
    async def test_health_touches_no_database(self, client, stack):
        _, _, reader, writer = stack
        reader.fail, writer.fail = SourceUnavailable("x"), PlatformUnavailable("x")
        r = await client.get("/health")
        assert r.status_code == 200 and r.headers["x-instance"] and r.headers["x-request-id"]

    async def test_ready_is_503_only_when_platform_is_down(self, client, stack):
        _, _, reader, writer = stack
        assert (await client.get("/ready")).status_code == 200
        reader.fail = SourceUnavailable("down")
        r = await client.get("/ready")
        assert r.status_code == 200 and r.json()["source"] == "down"          # degraded, still in rotation
        reader.fail, writer.fail = None, PlatformUnavailable("down")
        r = await client.get("/ready")
        assert r.status_code == 503 and r.json()["status"] == "not_ready"

    async def test_metrics_exposed(self, client):
        await client.get("/health")
        r = await client.get("/metrics")
        assert r.status_code == 200 and "http_requests_total" in r.text

    async def test_tables_listing(self, client):
        r = await client.get("/api/v1/tables")
        names = [t["name"] for t in r.json()["tables"]]
        assert "agriculturist_registration" in names and "rnr" in names and len(names) == 10
        assert any(c["pii"] for t in r.json()["tables"] if t["name"] == "farmer_info" for c in t["columns"])


# ---- auth / rate limit ----------------------------------------------------------------------------------------------
class TestAuth:
    async def test_token_required_when_configured(self, stack):
        settings, ctx, *_ = stack
        settings.service_token = "s3cret"
        async with make_client(ctx, settings) as c:
            assert (await c.get("/api/v1/tables")).status_code == 401
            assert (await c.get("/api/v1/tables", headers={"X-Service-Token": "wrong"})).status_code == 401
            assert (await c.get("/api/v1/tables", headers={"X-Service-Token": "s3cret"})).status_code == 200
            assert (await c.get("/health")).status_code == 200            # probes need no token

    @pytest.mark.parametrize("env", ["production", "prod", "staging", "Production", "", "dev "])
    async def test_every_env_except_local_and_test_refuses_to_start_without_a_token(self, env):
        """Fail closed: a typo in ENV must not open the API."""
        from app.core.config import Settings
        from app.main import create_app
        with pytest.raises(RuntimeError, match="SERVICE_TOKEN"):
            create_app(Settings(env=env, service_token=""))

    @pytest.mark.parametrize("env", ["local", "test", "LOCAL"])
    async def test_local_and_test_may_run_without_a_token(self, env):
        from app.core.config import Settings
        from app.main import create_app
        create_app(Settings(env=env, service_token=""))

    async def test_rate_limit_returns_429_with_retry_after(self, stack):
        settings, ctx, *_ = stack
        from app.core.resilience import RateLimiter
        ctx.limiter = RateLimiter(1, 3)
        async with make_client(ctx, settings) as c:
            codes = [(await c.get("/api/v1/tables")).status_code for _ in range(6)]
            assert codes[:3] == [200] * 3 and set(codes[3:]) == {429}
            r = await c.get("/api/v1/tables")
            assert r.headers["retry-after"] and r.json()["error"]["code"] == "rate_limited"


# ---- request validation ---------------------------------------------------------------------------------------------
class TestRequestValidation:
    async def test_year_2027_is_refused_before_anything_is_touched(self, client, stack):
        _, _, reader, writer = stack
        r = await client.post(AGRI, json=body(year_ad="2027"))
        assert r.status_code == 422 and "2027" in r.json()["error"]["message"]
        assert reader.calls == 0 and writer.writes == 0

    @pytest.mark.parametrize("year", ["1999", "abcd", "", "２０２６", None, [], {}, 2.5, "2026'; DROP TABLE x;--"])
    async def test_junk_years(self, client, stack, year):
        r = await client.post(AGRI, json=body(year_ad=year))
        assert r.status_code == 422
        assert stack[2].calls == 0

    @pytest.mark.parametrize("province", ["'; DROP TABLE rnr;--", "a\x00b", "x" * 500, "", 12, ["a"]])
    async def test_junk_province(self, client, province):
        assert (await client.post(AGRI, json=body(province_name=province))).status_code == 422

    async def test_province_required_where_the_table_has_one(self, client):
        r = await client.post(AGRI, json={"year_ad": "2026"})
        assert r.status_code == 422 and "province_name is required" in r.json()["error"]["message"]

    async def test_province_refused_where_the_table_has_none(self, client):
        r = await client.post("/api/v1/sync/rnr", json=body())
        assert r.status_code == 422 and "no province" in r.json()["error"]["message"]

    async def test_unknown_table_is_404_and_does_not_echo_much(self, client):
        r = await client.post("/api/v1/sync/pg_user;--", json=body())
        assert r.status_code == 404
        r = await client.post("/api/v1/sync/" + "x" * 5000, json=body())
        assert r.status_code == 404 and len(r.text) < 400

    async def test_unknown_field_and_bad_mode(self, client):
        assert (await client.post(AGRI, json=body(surprise=1))).status_code == 422
        assert (await client.post(AGRI, json=body(mode="truncate"))).status_code == 422
        assert (await client.post(AGRI, json=body(batch_size=0))).status_code == 422
        assert (await client.post(AGRI, json=body(batch_size=10**9))).status_code == 422
        assert (await client.post(AGRI, json=body(max_rows=-5))).status_code == 422
        assert (await client.post(AGRI, json=body(dry_run="maybe"))).status_code == 422

    @pytest.mark.parametrize("v", [0, 1, "no", "off", "false", "f", "n", "0", "yes", None])
    async def test_dry_run_must_be_a_real_boolean(self, client, stack, v):
        """Lax coercion would let 0 / "no" / "off" mean 'write'. Only JSON true/false are accepted."""
        r = await client.post(AGRI, json=body(dry_run=v))
        assert r.status_code == 422 and stack[3].writes == 0

    async def test_unknown_table_name_is_not_echoed(self, client):
        r = await client.post("/api/v1/sync/SECRET-NAME", json=body())
        assert r.status_code == 404 and "SECRET-NAME" not in r.text

    async def test_huge_unknown_column_name_is_truncated(self, client):
        r = await client.post(AGRI, json={**body(), "x" * 100_000: 1})
        assert r.status_code == 422 and len(r.text) < 2000

    async def test_malformed_json_and_wrong_content_type(self, client):
        r = await client.post(AGRI, content=b"{not json", headers={"content-type": "application/json"})
        assert r.status_code == 422 and r.json()["error"]["code"] == "invalid_request"
        r = await client.post(AGRI, content=b"year_ad=2026", headers={"content-type": "text/plain"})
        assert r.status_code == 422
        r = await client.post(AGRI, content="[]", headers={"content-type": "application/json"})
        assert r.status_code == 422

    async def test_validation_errors_do_not_echo_the_submitted_value(self, client):
        r = await client.post(AGRI, json=body(batch_size="SENSITIVE-VALUE-123"))
        assert r.status_code == 422 and "SENSITIVE-VALUE-123" not in r.text

    async def test_body_too_large_413(self, stack):
        settings, ctx, *_ = stack
        settings.max_body_bytes = 2000
        async with make_client(ctx, settings) as c:
            r = await c.post(AGRI, content=b"x" * 5000, headers={"content-type": "application/json"})
            assert r.status_code == 413 and r.json()["error"]["code"] == "payload_too_large"

    async def test_streamed_body_too_large_413(self, stack):
        settings, ctx, *_ = stack
        settings.max_body_bytes = 2000

        async def chunks():
            for _ in range(10):
                yield b"x" * 500
        async with make_client(ctx, settings) as c:
            r = await c.post(AGRI, content=chunks(), headers={"content-type": "application/json"})
            assert r.status_code == 413

    async def test_bad_cursor(self, client):
        assert (await client.post(AGRI, json=body(cursor="garbage"))).status_code == 422


# ---- the write gate -------------------------------------------------------------------------------------------------
class TestWriteGate:
    async def test_dry_run_is_the_default_and_never_opens_the_platform(self, client, stack):
        _, _, _, writer = stack
        r = await client.post(AGRI, json={"year_ad": "2026", "province_name": "อ่างทอง"})
        d = r.json()
        assert r.status_code == 200 and d["dry_run"] is True and d["valid"] == 120 and d["inserted"] == 0
        assert writer.writes == 0 and writer.reads == 0 and writer.store == {}

    async def test_real_write_without_the_env_gate_is_403_not_a_silent_dry_run(self, client, stack, monkeypatch):
        monkeypatch.delenv("ALLOW_DB_WRITE")
        r = await client.post(AGRI, json=body())
        assert r.status_code == 403 and r.json()["error"]["code"] == "write_disabled"
        assert stack[3].writes == 0

    @pytest.mark.parametrize("v", ["0", "true", "yes", ""])
    async def test_only_exactly_1_counts(self, client, stack, monkeypatch, v):
        monkeypatch.setenv("ALLOW_DB_WRITE", v)
        assert (await client.post(AGRI, json=body())).status_code == 403

    async def test_dry_run_with_gate_closed_still_works(self, client, monkeypatch):
        monkeypatch.delenv("ALLOW_DB_WRITE")
        assert (await client.post(AGRI, json=body(dry_run=True))).status_code == 200

    async def test_payload_and_delete_routes_are_gated_too(self, client, monkeypatch):
        monkeypatch.delenv("ALLOW_DB_WRITE")
        rows = {"year_ad": "2026", "province_name": "อ่างทอง", "rows": [{"activity_id": "1"}], "dry_run": False}
        assert (await client.post("/api/v1/tables/agriculturist_registration/upsert", json=rows)).status_code == 403
        d = {"year_ad": "2026", "province_name": "อ่างทอง", "dry_run": False,
             "keys": [{"year_ad": "2026", "province_name": "อ่างทอง", "activity_id": "1"}]}
        assert (await client.post("/api/v1/tables/agriculturist_registration/delete", json=d)).status_code == 403


# ---- sync: insert / upsert / mirror ---------------------------------------------------------------------------------
class TestSync:
    async def test_insert_then_idempotent_rerun(self, client, stack):
        _, _, _, writer = stack
        d = (await client.post(AGRI, json=body())).json()
        assert (d["inserted"], d["updated"], d["rejected"], d["truncated"]) == (120, 0, 0, False)
        d = (await client.post(AGRI, json=body())).json()
        assert (d["inserted"], d["updated"], d["unchanged"]) == (0, 0, 120)
        assert len(writer.store["agriculturist_registration"]) == 120

    async def test_changed_source_row_is_an_update_and_insert_mode_leaves_it_alone(self, client, stack):
        _, _, reader, writer = stack
        await client.post(AGRI, json=body())
        reader.rows["agriculturist_registration"][0]["amphur_name"] = "เมือง"
        d = (await client.post(AGRI, json=body(mode="insert"))).json()
        assert d["updated"] == 0 and d["skipped_existing"] == 120
        d = (await client.post(AGRI, json=body(mode="upsert"))).json()
        assert d["updated"] == 1 and d["unchanged"] == 119

    async def test_bad_rows_are_rejected_not_written_and_reported_without_values(self, client, stack):
        _, _, reader, writer = stack
        rows = reader.rows["agriculturist_registration"]
        rows[0]["geom"] = "MULTIPOLYGON(((0 0,0 1,1 1,1 0,0 0)))"      # outside Thailand
        rows[1]["amphur_name"] = "bad\x07"
        rows[2]["produce_date"] = rows[2]["plantation_date"].replace(year=2025)   # harvest before planting
        d = (await client.post(AGRI, json=body())).json()
        assert d["rejected"] == 3 and d["valid"] == 117 and d["inserted"] == 117
        assert {s["key"]["activity_id"] for s in d["rejected_samples"]} == {rows[0]["activity_id"], rows[1]["activity_id"], rows[2]["activity_id"]}
        assert "bad" not in json.dumps(d["rejected_samples"])

    async def test_reject_ratio_guard_stops_the_run(self, client, stack):
        _, _, reader, writer = stack
        for r in reader.rows["agriculturist_registration"][:60]:
            r["geom"] = "garbage"
        r = await client.post(AGRI, json=body(batch_size=100))
        assert r.status_code == 422 and r.json()["error"]["code"] == "guard_rejected"

    async def test_pagination_and_resume_with_cursor(self, client, stack):
        _, _, _, writer = stack
        d1 = (await client.post(AGRI, json=body(batch_size=25, max_rows=50))).json()
        assert d1["inserted"] == 50 and d1["truncated"] is True and d1["next_cursor"]
        d2 = (await client.post(AGRI, json=body(batch_size=25, max_rows=500, cursor=d1["next_cursor"]))).json()
        assert d2["inserted"] == 70 and d2["truncated"] is False and d2["next_cursor"] is None
        assert len(writer.store["agriculturist_registration"]) == 120

    async def test_exact_multiple_of_max_rows_is_not_reported_truncated(self, client):
        d = (await client.post(AGRI, json=body(max_rows=120))).json()
        assert d["read"] == 120 and d["truncated"] is False

    async def test_scope_is_respected(self, client, stack):
        _, _, reader, writer = stack
        reader.rows["agriculturist_registration"] += [reg_row(1, year="2025"), reg_row(500, province="สุพรรณบุรี")]
        d = (await client.post(AGRI, json=body())).json()
        assert d["read"] == 120
        assert all(k[0] == "2026" and k[1] == "อ่างทอง" for k in writer.store["agriculturist_registration"])

    async def test_empty_scope_is_fine_for_upsert(self, client):
        d = (await client.post(AGRI, json=body(province_name="ตาก"))).json()
        assert d["read"] == 0 and d["inserted"] == 0

    async def test_mirror_deletes_what_the_source_no_longer_has(self, client, stack):
        _, _, reader, writer = stack
        await client.post(AGRI, json=body())
        gone = reader.rows["agriculturist_registration"].pop(0)
        d = (await client.post(AGRI, json=body(mode="mirror"))).json()
        assert d["deleted"] == 1 and (gone["year_ad"], gone["province_name"], gone["activity_id"]) not in writer.store["agriculturist_registration"]

    async def test_mirror_dry_run_reports_would_delete_and_deletes_nothing(self, client, stack):
        _, _, reader, writer = stack
        await client.post(AGRI, json=body())
        reader.rows["agriculturist_registration"].pop(0)
        d = (await client.post(AGRI, json=body(mode="mirror", dry_run=True))).json()
        assert d["would_delete"] == 1 and d["deleted"] == 0 and len(writer.store["agriculturist_registration"]) == 120

    async def test_mirror_refuses_an_empty_source(self, client, stack):
        _, _, reader, writer = stack
        await client.post(AGRI, json=body())
        reader.rows["agriculturist_registration"].clear()                  # the rice DB "lost" everything
        r = await client.post(AGRI, json=body(mode="mirror"))
        assert r.status_code == 422 and "no rows" in r.json()["error"]["message"]
        assert len(writer.store["agriculturist_registration"]) == 120

    async def test_mirror_refuses_a_mass_delete(self, client, stack):
        _, _, reader, writer = stack
        await client.post(AGRI, json=body())
        del reader.rows["agriculturist_registration"][:60]                 # half of the scope vanished
        r = await client.post(AGRI, json=body(mode="mirror"))
        assert r.status_code == 422 and "refusing" in r.json()["error"]["message"]
        assert len(writer.store["agriculturist_registration"]) == 120

    async def test_mirror_does_not_delete_rows_that_merely_failed_validation(self, client, stack):
        _, _, reader, writer = stack
        await client.post(AGRI, json=body())
        reader.rows["agriculturist_registration"][0]["amphur_name"] = "bad\x07"
        d = (await client.post(AGRI, json=body(mode="mirror"))).json()
        assert d["deleted"] == 0 and d["rejected"] == 1 and len(writer.store["agriculturist_registration"]) == 120

    async def test_mirror_compares_stored_keys_not_raw_source_keys(self, client, stack):
        """A source key with stray whitespace is stored trimmed; mirror must not read the trimmed row as 'gone'."""
        _, _, reader, writer = stack
        reader.rows["agriculturist_registration"][0]["activity_id"] = " 2600000001 "
        await client.post(AGRI, json=body())
        assert ("2026", "อ่างทอง", "2600000001") in writer.store["agriculturist_registration"]
        d = (await client.post(AGRI, json=body(mode="mirror"))).json()
        assert d["deleted"] == 0 and d["would_delete"] == 0

    async def test_two_source_keys_that_normalise_to_one_do_not_collide(self, client, stack):
        _, _, reader, writer = stack
        rows = reader.rows["agriculturist_registration"]
        rows[0]["activity_id"], rows[1]["activity_id"] = "2600000001", " 2600000001"
        d = (await client.post(AGRI, json=body())).json()
        assert d["rejected"] == 1 and "collides" in d["rejected_samples"][0]["reason"] and d["inserted"] == 119

    async def test_payload_writes_wait_out_a_running_sync_of_the_same_scope(self, client, stack):
        _, _, _, writer = stack
        writer.delay = 0.3
        row = {k: v for k, v in reg_row(1).items() if v is not None}
        row["plantation_date"], row["produce_date"] = "2026-06-01", "2026-10-01"
        payload = {"year_ad": "2026", "province_name": "อ่างทอง", "dry_run": False, "rows": [row]}
        sync_task = asyncio.create_task(client.post(AGRI, json=body()))
        await asyncio.sleep(0.1)
        r = await client.post("/api/v1/tables/agriculturist_registration/upsert", json=payload)
        assert r.status_code == 409                          # a payload write may not interleave with a sync/mirror
        assert (await sync_task).status_code == 200
        r = await client.post("/api/v1/tables/agriculturist_registration/upsert", json=payload)
        assert r.status_code == 200

    async def test_mirror_not_available_for_append_only_or_no_delete_tables(self, client):
        for t in ("public_status_history", "rnr"):
            body_ = {"year_ad": "2026", "mode": "mirror", "dry_run": False}
            if t == "public_status_history":
                body_["province_name"] = "อ่างทอง"
            r = await client.post(f"/api/v1/sync/{t}", json=body_)
            assert r.status_code == 422 and "does not allow deletes" in r.json()["error"]["message"], t

    async def test_mirror_rejects_a_cursor(self, client):
        assert (await client.post(AGRI, json=body(mode="mirror", cursor="e30="))).status_code == 422

    async def test_mirror_scope_larger_than_max_rows(self, client):
        r = await client.post(AGRI, json=body(mode="mirror", max_rows=10))
        assert r.status_code == 422 and "narrow the scope" in r.json()["error"]["message"]


# ---- failures of either database ------------------------------------------------------------------------------------
class TestIsolation:
    async def test_source_down_means_platform_untouched(self, client, stack):
        _, _, reader, writer = stack
        reader.fail = SourceUnavailable("rice database is unavailable")
        r = await client.post(AGRI, json=body())
        assert r.status_code == 503 and r.json()["error"]["code"] == "source_unavailable"
        assert writer.writes == 0 and writer.store == {}

    async def test_platform_down_is_a_clean_503(self, client, stack):
        stack[3].fail = PlatformUnavailable("platform database is unavailable")
        r = await client.post(AGRI, json=body())
        assert r.status_code == 503 and r.json()["error"]["code"] == "platform_unavailable"

    async def test_unexpected_exception_is_a_500_without_leaking(self, client, stack):
        stack[3].fail = RuntimeError("password=hunter2 host=10.0.0.5")
        r = await client.post(AGRI, json=body())
        assert r.status_code == 500 and "hunter2" not in r.text and r.json()["error"]["code"] == "internal_error"

    async def test_same_scope_cannot_run_twice_at_once(self, client, stack):
        _, _, _, writer = stack
        writer.delay = 0.2
        a, b = await asyncio.gather(client.post(AGRI, json=body()), client.post(AGRI, json=body()))
        assert sorted([a.status_code, b.status_code]) == [200, 409]

    async def test_different_scopes_run_in_parallel(self, client, stack):
        _, _, reader, writer = stack
        reader.rows["agriculturist_registration"] += [reg_row(i, province="สุพรรณบุรี") for i in range(1, 11)]
        writer.delay = 0.1
        rs = await asyncio.gather(client.post(AGRI, json=body()), client.post(AGRI, json=body(province_name="สุพรรณบุรี")))
        assert [r.status_code for r in rs] == [200, 200]


# ---- load: many callers at once -------------------------------------------------------------------------------------
class TestConcurrency:
    async def test_sync_runs_are_bounded_per_replica_and_excess_gets_503(self, stack):
        settings, ctx, reader, writer = stack
        ctx.run_slots.limit = 2
        import asyncio as aio
        from app.core.resilience import Bulkhead
        ctx.run_slots = ctx.service.run_slots = Bulkhead("sync_runs", 2, 0.05)
        reader.delay = 0.3
        async with make_client(ctx, settings) as c:
            provinces = sorted(THAI_NAMES)[:8]
            rs = await asyncio.gather(*(c.post(AGRI, json=body(province_name=p, dry_run=True)) for p in provinces))
        codes = [r.status_code for r in rs]
        assert codes.count(200) >= 2 and codes.count(503) >= 1 and set(codes) <= {200, 503}
        assert all(r.headers.get("retry-after") for r in rs if r.status_code == 503)

    async def test_payload_writes_never_exceed_the_bulkhead_and_queue_fairly(self, stack):
        settings, ctx, reader, writer = stack
        from app.core.resilience import Bulkhead
        ctx.payload_slots = ctx.service.payload_slots = Bulkhead("payload_writes", 3, 5.0)
        settings.max_in_flight_requests = 0          # this test is about the bulkhead, not the in-flight cap (default 25 < 30 callers)
        writer.delay = 0.05
        def one(i):
            r = {k: v for k, v in reg_row(i).items() if v is not None}
            r["plantation_date"], r["produce_date"] = "2026-06-01", "2026-10-01"
            return {"year_ad": "2026", "province_name": "อ่างทอง", "dry_run": False, "rows": [r]}
        async with make_client(ctx, settings) as c:
            rs = await asyncio.gather(*(c.post("/api/v1/tables/agriculturist_registration/upsert", json=one(i)) for i in range(1, 31)))
        assert all(r.status_code == 200 for r in rs)
        assert writer.peak <= 3 and len(writer.store["agriculturist_registration"]) == 30

    async def test_many_concurrent_readers_all_succeed(self, client):
        rs = await asyncio.gather(*(client.get("/api/v1/tables") for _ in range(100)))
        assert all(r.status_code == 200 for r in rs)


# ---- direct payload upsert / insert / delete ------------------------------------------------------------------------
def payload(rows, **over):
    b = {"year_ad": "2026", "province_name": "อ่างทอง", "dry_run": False, "rows": rows}
    b.update(over)
    return b


class TestPayload:
    URL = "/api/v1/tables/agriculturist_registration"

    def row(self, i, **over):
        r = {k: v for k, v in reg_row(i).items() if v is not None}
        r["plantation_date"], r["produce_date"] = "2026-06-01", "2026-10-01"
        r.update(over)
        return r

    async def test_upsert_insert_update(self, client, stack):
        d = (await client.post(f"{self.URL}/upsert", json=payload([self.row(1), self.row(2)]))).json()
        assert d["inserted"] == 2
        d = (await client.post(f"{self.URL}/upsert", json=payload([self.row(1, amphur_name="เมือง"), self.row(3)]))).json()
        assert (d["inserted"], d["updated"]) == (1, 1)
        d = (await client.post(f"{self.URL}/insert", json=payload([self.row(1, amphur_name="อื่น"), self.row(4)]))).json()
        assert (d["inserted"], d["updated"], d["skipped_existing"]) == (1, 0, 1)

    async def test_row_for_another_year_or_province_is_rejected(self, client):
        d = (await client.post(f"{self.URL}/upsert", json=payload([self.row(i) for i in range(1, 10)] + [self.row(10, year_ad="2025")]))).json()
        assert d["rejected"] == 1 and d["inserted"] == 9

    async def test_year_2027_in_a_row_or_in_the_scope(self, client):
        assert (await client.post(f"{self.URL}/upsert", json=payload([self.row(1)], year_ad="2027"))).status_code == 422
        d = (await client.post(f"{self.URL}/upsert", json=payload([self.row(i) for i in range(1, 10)] + [self.row(10, year_ad="2027")]))).json()
        assert d["rejected"] == 1 and d["inserted"] == 9

    async def test_duplicates_inside_one_request(self, client):
        d = (await client.post(f"{self.URL}/upsert", json=payload([self.row(i) for i in range(1, 10)] + [self.row(1, amphur_name="x")]))).json()
        assert d["inserted"] == 9 and d["rejected"] == 1 and "duplicate" in d["rejected_samples"][0]["reason"]

    async def test_too_many_rows(self, client, stack):
        stack[0].max_payload_rows = 5
        r = await client.post(f"{self.URL}/upsert", json=payload([self.row(i) for i in range(1, 7)]))
        assert r.status_code == 422 and "at most 5" in r.json()["error"]["message"]

    async def test_empty_and_malformed_row_lists(self, client):
        assert (await client.post(f"{self.URL}/upsert", json=payload([]))).status_code == 422
        assert (await client.post(f"{self.URL}/upsert", json=payload("nope"))).status_code == 422
        assert (await client.post(f"{self.URL}/upsert", json=payload([1, "x", None]))).status_code == 422

    async def test_mostly_bad_payload_writes_nothing(self, client, stack):
        rows = [self.row(i, geom="junk") for i in range(1, 6)] + [self.row(9)]
        r = await client.post(f"{self.URL}/upsert", json=payload(rows))
        assert r.status_code == 422 and stack[3].writes == 0

    async def test_dry_run_default(self, client, stack):
        r = await client.post(f"{self.URL}/upsert", json={"year_ad": "2026", "province_name": "อ่างทอง", "rows": [self.row(1)]})
        assert r.json()["dry_run"] is True and stack[3].writes == 0

    async def test_delete(self, client, stack):
        await client.post(f"{self.URL}/upsert", json=payload([self.row(1), self.row(2)]))
        k = lambda i: {"year_ad": "2026", "province_name": "อ่างทอง", "activity_id": f"{2600000000 + i}"}
        d = (await client.post(f"{self.URL}/delete", json={"year_ad": "2026", "province_name": "อ่างทอง", "dry_run": False,
                                                          "keys": [k(1), k(99)]})).json()
        assert d["requested"] == 2 and d["deleted"] == 1
        assert len(stack[3].store["agriculturist_registration"]) == 1

    @pytest.mark.parametrize("keys", [
        [{"activity_id": "1"}],                                                                      # missing key columns
        [{"year_ad": "2026", "province_name": "อ่างทอง", "activity_id": "1", "extra": 1}],           # extra column
        [{"year_ad": "2025", "province_name": "อ่างทอง", "activity_id": "1"}],                       # other year
        [{"year_ad": "2026", "province_name": "สุพรรณบุรี", "activity_id": "1"}],                    # other province
        [{"year_ad": "2026", "province_name": "อ่างทอง", "activity_id": "1 OR 1=1"}],
        [{"year_ad": "2026", "province_name": "อ่างทอง", "activity_id": None}],
        ["1"], [None],
    ])
    async def test_delete_with_any_bad_key_deletes_nothing(self, client, stack, keys):
        await client.post(f"{self.URL}/upsert", json=payload([self.row(1)]))
        r = await client.post(f"{self.URL}/delete", json={"year_ad": "2026", "province_name": "อ่างทอง", "dry_run": False,
                                                          "keys": keys + [{"year_ad": "2026", "province_name": "อ่างทอง", "activity_id": "2600000001"}]})
        assert r.status_code == 422 and len(stack[3].store["agriculturist_registration"]) == 1

    async def test_append_only_and_no_delete_tables_refuse_delete(self, client):
        for t, extra in (("public_status_history", {"province_name": "อ่างทอง"}), ("rnr", {})):
            r = await client.post(f"/api/v1/tables/{t}/delete", json={"year_ad": "2026", "dry_run": False,
                                                                       "keys": [{"x": 1}], **extra})
            assert r.status_code == 422 and "does not allow deletes" in r.json()["error"]["message"], t

    async def test_compare(self, client, stack):
        await client.post(AGRI, json=body())
        d = (await client.get("/api/v1/tables/agriculturist_registration/compare", params={"year_ad": "2026", "province_name": "อ่างทอง"})).json()
        assert d == {"table": "agriculturist_registration", "year_ad": "2026", "province_name": "อ่างทอง", "source_rows": 120,
                     "platform_rows": 120, "difference": 0, "in_sync": True}
        assert (await client.get("/api/v1/tables/agriculturist_registration/compare", params={"year_ad": "2027", "province_name": "x"})).status_code == 422


class TestLoadShedding:
    async def test_requests_beyond_the_in_flight_limit_get_an_immediate_503(self, stack):
        settings, ctx, reader, writer = stack
        settings.max_in_flight_requests = 3
        reader.delay = 0.3
        async with make_client(ctx, settings) as c:
            rs = await asyncio.gather(*(c.get("/api/v1/tables/agriculturist_registration/compare",
                                              params={"year_ad": "2026", "province_name": "อ่างทอง"}) for _ in range(12)))
            codes = sorted(r.status_code for r in rs)
            assert codes.count(200) == 3 and codes.count(503) == 9
            assert all(r.headers["retry-after"] == "1" and r.json()["error"]["code"] == "busy" for r in rs if r.status_code == 503)
            assert (await c.get("/health")).status_code == 200            # probes are never shed
            ok = await c.get("/api/v1/tables/agriculturist_registration/compare", params={"year_ad": "2026", "province_name": "อ่างทอง"})
            assert ok.status_code == 200                                   # and the worker recovers at once

    async def test_limit_can_be_switched_off(self, stack):
        settings, ctx, *_ = stack
        settings.max_in_flight_requests = 0
        async with make_client(ctx, settings) as c:
            rs = await asyncio.gather(*(c.get("/api/v1/tables") for _ in range(100)))
            assert all(r.status_code == 200 for r in rs)


class TestProvinceWhitelist:
    @pytest.mark.parametrize("name", ["อ่างทองง", "อ่างทอ", "Bangkokk", "ANG THONGG", "สุพรรณ", "กรุงเทพ", "Thailand", "กรุงเทพมหานคร2"])
    async def test_misspelt_province_is_refused_not_read_as_zero_rows(self, client, stack, name):
        r = await client.post(AGRI, json=body(province_name=name))
        assert r.status_code == 422 and "77 Thai provinces" in r.json()["error"]["message"]
        assert stack[2].calls == 0 and stack[3].writes == 0

    @pytest.mark.parametrize("name,thai", [("ANG_THONG", "อ่างทอง"), ("ang thong", "อ่างทอง"), ("AngThong", "อ่างทอง"),
                                           ("SUPHAN BURI", "สุพรรณบุรี"), (" อ่างทอง ", "อ่างทอง")])
    async def test_english_variants_resolve_to_the_thai_name(self, client, stack, name, thai):
        d = (await client.post(AGRI, json=body(province_name=name, dry_run=True))).json()
        assert d["province_name"] == thai
        assert d["read"] == (120 if thai == "อ่างทอง" else 0)       # the fixture only holds อ่างทอง rows

    async def test_all_77_provinces_are_accepted(self, client):
        assert len(THAI_NAMES) == 77
        for name in sorted(THAI_NAMES):
            r = await client.post(AGRI, json=body(province_name=name, dry_run=True))
            assert r.status_code == 200, name

    async def test_whitelist_can_be_switched_off(self, stack):
        settings, ctx, *_ = stack
        settings.province_whitelist = False
        async with make_client(ctx, settings) as c:
            assert (await c.post(AGRI, json=body(province_name="อ่างทองง", dry_run=True))).status_code == 200
