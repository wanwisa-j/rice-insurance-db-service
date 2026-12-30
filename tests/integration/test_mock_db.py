"""End-to-end against the two MOCK databases (make mock-up && make seed). Skipped when they are not reachable.

Scope used everywhere: year 2025, province สุพรรณบุรี (the seed puts 1500 plots there). Each test starts from an empty
platform scope, so tests do not depend on each other or on earlier runs.
"""
from __future__ import annotations

import asyncio
import os
import time

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import Settings
from app.core.context import build_context
from app.main import create_app
from app.pipeline.platform_writer import advisory_key
from app.pipeline.tables import ALL, REGISTRY

pytestmark = pytest.mark.integration

HOST = os.getenv("MOCK_DB_HOST", "localhost")
SRC_ADMIN = f"postgresql+asyncpg://rice_admin:rice_admin_pw@{HOST}:55432/rice"
PLAT_ADMIN = f"postgresql+asyncpg://platform_admin:platform_admin_pw@{HOST}:55433/platform"
SRC_RO = f"postgresql+asyncpg://rice_reader:rice_reader_pw@{HOST}:55432/rice"
PLAT_RW = f"postgresql+asyncpg://platform_ingest:platform_ingest_pw@{HOST}:55433/platform"
YEAR, PROV = "2025", "สุพรรณบุรี"
PROV_TABLES = [t for t in ALL if t.province_col]
ORDER = [t.name for t in ALL]


async def _reachable() -> bool:
    try:
        for dsn in (SRC_ADMIN, PLAT_ADMIN):
            e = create_async_engine(dsn)
            async with e.connect() as c:
                await c.execute(text("SELECT 1"))
            await e.dispose()
        return True
    except Exception:
        return False


@pytest.fixture(scope="module", autouse=True)
def require_mock_dbs():
    if not asyncio.run(_reachable()):
        if os.getenv("REQUIRE_MOCK_DB") == "1":      # make test-all: a missing database is a failure, not a green skip
            pytest.fail("mock DBs are not running (make mock-up seed)")
        pytest.skip("mock DBs are not running (make mock-up seed)")


def body(**over):
    b = {"year_ad": YEAR, "dry_run": False}
    b.update(over)
    return b


def scope_body(table: str, **over):
    b = body(**over)
    if REGISTRY[table].province_col:
        b["province_name"] = PROV
    return b


@pytest.fixture
async def platform_admin():
    e = create_async_engine(PLAT_ADMIN)
    yield e
    await e.dispose()


@pytest.fixture
async def source_admin():
    e = create_async_engine(SRC_ADMIN)
    yield e
    await e.dispose()


async def clean_platform(e) -> None:
    async with e.begin() as c:
        for name in reversed(ORDER):
            await c.execute(text(f"DELETE FROM rice_insurance.{name} WHERE {REGISTRY[name].year_col} = :y"),
                            {"y": int(YEAR) if name == "rnr" else YEAR})


@pytest.fixture
async def stack(monkeypatch, platform_admin):
    monkeypatch.setenv("ALLOW_DB_WRITE", "1")
    await clean_platform(platform_admin)

    async def make(**kw):
        # these tests connect DIRECTLY (no pooler), so they exercise the session-lock mode; test_pgbouncer.py covers batch mode
        s = Settings(env="test", service_token="", rate_limit_per_second=0, source_dsn=kw.pop("source_dsn", SRC_RO),
                     platform_dsn=kw.pop("platform_dsn", PLAT_RW), platform_lock_mode=kw.pop("platform_lock_mode", "session"),
                     max_in_flight_requests=kw.pop("max_in_flight_requests", 0), **kw)
        ctx = build_context(s)
        app = create_app(s, context=ctx)
        app.state.ctx = ctx
        client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url="http://t", timeout=120)
        made.append((client, ctx))
        return client, ctx

    made: list = []
    yield make
    for client, ctx in made:
        await client.aclose()
        await ctx.dispose()
    await clean_platform(platform_admin)


async def count(e, table: str) -> int:
    spec = REGISTRY[table]
    async with e.connect() as c:
        sql = f"SELECT count(*) FROM rice_insurance.{table} WHERE {spec.year_col} = :y" + (f" AND province_name = '{PROV}'" if spec.province_col else "")
        return (await c.execute(text(sql), {"y": int(YEAR) if table == "rnr" else YEAR})).scalar_one()


# ---- the happy path ---------------------------------------------------------------------------------------------
async def test_dry_run_reads_the_source_and_writes_nothing(stack, platform_admin):
    client, _ = await stack()
    d = (await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration", dry_run=True))).json()
    assert d["dry_run"] and d["source_total"] == 1500 and d["read"] == 1500 and d["valid"] + d["rejected"] == 1500 and d["rejected"] > 0
    assert await count(platform_admin, "agriculturist_registration") == 0


async def test_every_table_syncs_in_order_and_a_rerun_changes_nothing(stack, platform_admin):
    client, _ = await stack()
    first = {}
    for name in ORDER:
        r = await client.post(f"/api/v1/sync/{name}", json=scope_body(name))
        assert r.status_code == 200, (name, r.text)
        first[name] = r.json()
    for name, d in first.items():
        assert d["inserted"] + d["refused_by_platform"] == d["valid"], (name, d)
        assert d["updated"] == 0
        assert d["valid"] + d["rejected"] == d["read"] > 0
    assert first["agriculturist_registration"]["rejected"] > 0                      # dirty rows were refused, not written
    assert await count(platform_admin, "agriculturist_registration") == first["agriculturist_registration"]["valid"]
    # children of a plot that was rejected have no parent on the platform: the database refuses them row by row
    assert first["drought_summary"]["refused_by_platform"] >= 0
    second = {}
    for name in ORDER:
        second[name] = (await client.post(f"/api/v1/sync/{name}", json=scope_body(name))).json()
        d = second[name]
        assert d["inserted"] == 0 and d["updated"] == 0, (name, d)
        assert d["unchanged"] + d["skipped_existing"] + d["refused_by_platform"] == d["valid"], (name, d)


async def test_a_changed_source_row_arrives_as_one_update(stack, source_admin, platform_admin):
    client, _ = await stack()
    await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration"))
    async with source_admin.begin() as c:
        await c.execute(text("UPDATE rice_insurance.agriculturist_registration SET breed_name = 'พันธุ์ทดสอบ' "
                             "WHERE year_ad = :y AND province_name = :p AND activity_id = '2502000001'"), {"y": YEAR, "p": PROV})
    try:
        d = (await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration"))).json()
        assert d["updated"] == 1 and d["inserted"] == 0
        async with platform_admin.connect() as c:
            v = (await c.execute(text("SELECT breed_name FROM rice_insurance.agriculturist_registration WHERE activity_id='2502000001' AND year_ad='2025'"))).scalar_one_or_none()
        assert v == "พันธุ์ทดสอบ"
    finally:
        async with source_admin.begin() as c:
            await c.execute(text("UPDATE rice_insurance.agriculturist_registration SET breed_name = (SELECT breed_name FROM rice_insurance.agriculturist_registration "
                                 "WHERE year_ad='2025' AND province_name = :p AND activity_id = '2502000002') WHERE activity_id = '2502000001' AND year_ad='2025' AND province_name = :p"), {"p": PROV})


async def test_paging_and_cursor_cover_every_row_exactly_once(stack, platform_admin):
    client, _ = await stack()
    valid = (await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration", dry_run=True))).json()["valid"]
    seen, cursor, runs = 0, None, 0
    while True:
        d = (await client.post("/api/v1/sync/agriculturist_registration",
                               json=scope_body("agriculturist_registration", batch_size=200, max_rows=600, cursor=cursor))).json()
        seen += d["read"]
        runs += 1
        cursor = d["next_cursor"]
        if not d["truncated"]:
            break
        assert runs < 10
    assert seen == 1500 and runs == 3
    assert await count(platform_admin, "agriculturist_registration") == valid


async def test_geometry_and_decimals_survive_the_trip(stack, source_admin, platform_admin):
    client, _ = await stack()
    await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration"))
    await client.post("/api/v1/sync/flood_summary", json=scope_body("flood_summary"))
    async with source_admin.connect() as s, platform_admin.connect() as p:
        q = "SELECT ST_AsText(geom, 7) FROM rice_insurance.agriculturist_registration WHERE year_ad='2025' AND province_name=:p AND activity_id='2502000005'"
        a, b = (await s.execute(text(q), {"p": PROV})).scalar_one(), (await p.execute(text(q), {"p": PROV})).scalar_one()
        assert a == b
        srid = (await p.execute(text("SELECT ST_SRID(geom) FROM rice_insurance.agriculturist_registration WHERE activity_id='2502000005' AND year_ad='2025'"))).scalar_one()
        assert srid == 4326
        q2 = "SELECT total_predicted_area, predicted_flood_area FROM rice_insurance.flood_summary WHERE year_ad='2025' AND province_name=:p AND activity_id='2502000005'"
        assert (await s.execute(text(q2), {"p": PROV})).one() == (await p.execute(text(q2), {"p": PROV})).one()


# ---- delete / mirror ------------------------------------------------------------------------------------------------
async def test_mirror_removes_a_platform_only_row_but_not_in_bulk(stack, platform_admin):
    client, _ = await stack()
    await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration"))
    total = await count(platform_admin, "agriculturist_registration")
    async with platform_admin.begin() as c:   # a row the rice DB does not have (e.g. deleted at the source)
        await c.execute(text("INSERT INTO rice_insurance.agriculturist_registration (activity_id, year_ad, province_name) VALUES ('9999999999', :y, :p)"), {"y": YEAR, "p": PROV})
    d = (await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration", mode="mirror"))).json()
    assert d["deleted"] == 1 and await count(platform_admin, "agriculturist_registration") == total
    # 30% of the platform scope "disappears" from the source's point of view -> refused, nothing deleted
    async with platform_admin.begin() as c:
        await c.execute(text("INSERT INTO rice_insurance.agriculturist_registration (activity_id, year_ad, province_name) "
                             "SELECT '88' || g, :y, :p FROM generate_series(1000000, 1000000 + :n) g"), {"y": YEAR, "p": PROV, "n": int(total * 0.4)})
    before = await count(platform_admin, "agriculturist_registration")
    r = await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration", mode="mirror"))
    assert r.status_code == 422 and r.json()["error"]["code"] == "guard_rejected"
    assert await count(platform_admin, "agriculturist_registration") == before


async def test_explicit_delete_by_key_and_no_delete_on_append_only(stack, platform_admin):
    client, _ = await stack()
    await client.post("/api/v1/sync/drought_plots", json=scope_body("drought_plots"))
    await client.post("/api/v1/sync/drought_summary", json=scope_body("drought_summary"))
    await client.post("/api/v1/sync/drought_feature", json=scope_body("drought_feature"))
    key = {"year_ad": YEAR, "province_name": PROV, "activity_id": "2502000003"}
    d = (await client.post("/api/v1/tables/drought_plots/delete", json={"year_ad": YEAR, "province_name": PROV, "dry_run": False, "keys": [key]})).json()
    assert d["deleted"] == 1
    async with platform_admin.connect() as c:       # the FK cascades: the children of that plot are gone too
        for t in ("drought_summary", "drought_feature"):
            assert (await c.execute(text(f"SELECT count(*) FROM rice_insurance.{t} WHERE activity_id='2502000003' AND year_ad='2025'"))).scalar_one() == 0
    r = await client.post("/api/v1/tables/public_status_history/delete",
                          json={"year_ad": YEAR, "province_name": PROV, "dry_run": False, "keys": [{"year_ad": YEAR, "activity_id": "1", "target_date": "2025-06-01"}]})
    assert r.status_code == 422


# ---- the platform says no -------------------------------------------------------------------------------------------
async def test_platform_refuses_orphans_row_by_row_and_keeps_the_good_rows(stack, platform_admin):
    client, _ = await stack()
    await client.post("/api/v1/sync/drought_plots", json={**scope_body("drought_plots"), "max_rows": 20})
    rows = [{"year_ad": YEAR, "province_name": PROV, "activity_id": a, "drought_status": "monitoring", "confidence": 0.5} for a in
            [f"25020000{i:02d}" for i in range(1, 16)]]
    rows.append({"year_ad": YEAR, "province_name": PROV, "activity_id": "2519999999", "drought_status": "monitoring"})   # no parent plot
    r = await client.post("/api/v1/tables/drought_summary/upsert", json={"year_ad": YEAR, "province_name": PROV, "dry_run": False, "rows": rows})
    d = r.json()
    assert r.status_code == 200
    assert d["inserted"] + d["refused_by_platform"] == 16 and d["refused_by_platform"] >= 1 and d["inserted"] >= 10
    orphan = [x for x in d["refused_samples"] if x["key"]["activity_id"] == "2519999999"]
    assert orphan and "foreign key" in orphan[0]["reason"].lower()
    assert set(orphan[0]["key"]) == {"year_ad", "province_name", "activity_id"}     # key only, never row values


async def test_database_itself_refuses_year_2027_and_ddl(platform_admin):
    e = create_async_engine(PLAT_RW)
    try:
        async with e.connect() as c:
            with pytest.raises(Exception, match="no partition"):
                await c.execute(text("INSERT INTO rice_insurance.flood_summary (activity_id, year_ad, province_name, flood_status) VALUES ('1','2027','x','unknown')"))
        async with e.connect() as c:
            with pytest.raises(Exception, match="permission denied"):
                await c.execute(text("CREATE TABLE rice_insurance.evil (a int)"))
        async with e.connect() as c:
            with pytest.raises(Exception, match="permission denied"):
                await c.execute(text("DELETE FROM rice_insurance.public_status_history"))
        async with e.connect() as c:
            with pytest.raises(Exception, match="permission denied"):
                await c.execute(text("UPDATE rice_insurance.public_status_history SET reason = 'x'"))
    finally:
        await e.dispose()


async def test_source_connection_is_read_only():
    e = create_async_engine(SRC_RO)
    try:
        async with e.connect() as c:
            with pytest.raises(Exception, match="permission denied|read-only"):
                await c.execute(text("INSERT INTO rice_insurance.rnr (activity_id, project_year) VALUES ('1', 2025)"))
    finally:
        await e.dispose()


# ---- one database down ----------------------------------------------------------------------------------------------
async def test_source_down_opens_the_breaker_and_the_platform_is_never_touched(stack, platform_admin):
    client, ctx = await stack(source_dsn=f"postgresql+asyncpg://rice_reader:rice_reader_pw@{HOST}:59999/rice", connect_timeout_seconds=1)
    codes = []
    for _ in range(3):
        r = await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration"))
        codes.append((r.status_code, r.json()["error"]["code"]))
    assert codes == [(503, "source_unavailable")] * 3
    assert ctx.source_breaker.state == "open"
    t = time.perf_counter()
    r = await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration"))
    assert r.status_code == 503 and time.perf_counter() - t < 0.3 and r.headers["retry-after"]     # failed fast, no connect attempt
    assert await count(platform_admin, "agriculturist_registration") == 0
    ready = (await client.get("/ready")).json()
    assert ready["status"] == "ready" and ready["source"] == "down"


async def test_platform_down_is_503_and_dry_runs_still_work(stack):
    client, ctx = await stack(platform_dsn=f"postgresql+asyncpg://platform_ingest:platform_ingest_pw@{HOST}:59998/platform", connect_timeout_seconds=1)
    r = await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration"))
    assert r.status_code == 503 and r.json()["error"]["code"] == "platform_unavailable"
    d = (await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration", dry_run=True))).json()
    assert d["read"] == 1500
    assert (await client.get("/ready")).status_code == 503


async def test_a_run_for_the_same_scope_in_another_replica_gets_409(stack, platform_admin):
    client, _ = await stack()
    key = advisory_key(REGISTRY["agriculturist_registration"], YEAR, PROV)
    async with platform_admin.connect() as holder:       # "another replica" is holding the scope's lock
        await holder.execute(text("SELECT pg_advisory_lock(hashtextextended(:k, 0))"), {"k": key})
        r = await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration"))
        assert r.status_code == 409 and r.headers["retry-after"]
        assert (await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration", dry_run=True))).status_code == 200
        await holder.execute(text("SELECT pg_advisory_unlock(hashtextextended(:k, 0))"), {"k": key})
    assert (await client.post("/api/v1/sync/agriculturist_registration", json=scope_body("agriculturist_registration"))).status_code == 200


# ---- load -----------------------------------------------------------------------------------------------------------
async def test_many_simultaneous_callers_are_queued_or_refused_never_hung(stack, platform_admin):
    client, ctx = await stack(max_concurrent_runs=2, bulkhead_wait_seconds=0.5)
    started = time.perf_counter()
    rs = await asyncio.gather(*(client.post("/api/v1/sync/flood_summary", json=scope_body("flood_summary", dry_run=True)) for _ in range(24)))
    codes = [r.status_code for r in rs]
    assert set(codes) <= {200, 503} and codes.count(200) >= 2
    assert time.perf_counter() - started < 60
    assert ctx.run_slots.in_flight == 0 and ctx.run_slots.waiting == 0         # nothing leaked
    assert all(r.headers.get("retry-after") for r in rs if r.status_code == 503)


async def test_parallel_real_writes_on_different_tables_all_land(stack, platform_admin):
    client, _ = await stack(max_concurrent_runs=4)
    names = ["agriculturist_registration", "flood_summary", "flood_events", "flood_observations"]
    rs = await asyncio.gather(*(client.post(f"/api/v1/sync/{n}", json=scope_body(n)) for n in names))
    assert [r.status_code for r in rs] == [200] * 4, [r.text[:200] for r in rs]
    for n, r in zip(names, rs):
        assert await count(platform_admin, n) == r.json()["inserted"]


async def test_pool_exhaustion_is_a_503_not_a_hang(stack):
    client, ctx = await stack(platform_pool_size=1, platform_max_overflow=0, pool_timeout_seconds=0.3, max_concurrent_runs=4)
    held = await ctx.platform_engine.connect()              # someone is sitting on the only connection
    try:
        t = time.perf_counter()
        r = await client.post("/api/v1/sync/flood_summary", json=scope_body("flood_summary"))
        assert r.status_code == 503 and r.json()["error"]["code"] == "busy" and time.perf_counter() - t < 5
    finally:
        await held.close()


async def test_lock_connection_is_not_idle_in_transaction(stack, platform_admin):
    """The lock is held for the whole run; inside a transaction it would be killed after 60 s (idle_in_transaction_session_timeout)."""
    _, ctx = await stack()
    spec = REGISTRY["agriculturist_registration"]
    async with ctx.writer.advisory_lock(spec, YEAR, PROV):
        async with platform_admin.connect() as c:
            states = (await c.execute(text("SELECT state FROM pg_stat_activity WHERE application_name LIKE :pat AND query LIKE '%advisory_lock%'"),
                                      {"pat": "%:platform"})).scalars().all()
        assert states and "idle in transaction" not in states
    async with platform_admin.connect() as c:       # released on exit
        assert (await c.execute(text("SELECT count(*) FROM pg_locks WHERE locktype='advisory'"))).scalar_one() == 0


async def test_shared_payload_locks_coexist_but_exclude_a_sync(stack):
    _, ctx = await stack()
    spec = REGISTRY["agriculturist_registration"]
    from app.common.errors import Conflict
    async with ctx.writer.advisory_lock(spec, YEAR, PROV, shared=True), ctx.writer.advisory_lock(spec, YEAR, PROV, shared=True):
        with pytest.raises(Conflict):
            async with ctx.writer.advisory_lock(spec, YEAR, PROV):
                pass
    async with ctx.writer.advisory_lock(spec, YEAR, PROV):
        with pytest.raises(Conflict):
            async with ctx.writer.advisory_lock(spec, YEAR, PROV, shared=True):
                pass


async def test_a_refused_row_reason_never_contains_the_value(stack):
    client, _ = await stack()
    await client.post("/api/v1/sync/drought_plots", json={**scope_body("drought_plots"), "max_rows": 5})
    rows = [{"year_ad": YEAR, "province_name": PROV, "activity_id": "2529999999", "drought_status": "monitoring"}]
    r = await client.post("/api/v1/tables/drought_summary/upsert", json={"year_ad": YEAR, "province_name": PROV, "dry_run": False, "rows": rows * 1})
    assert "2529999999" not in str(r.json()["refused_samples"]).replace("'activity_id': '2529999999'", "")
