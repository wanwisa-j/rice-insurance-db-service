"""The same service, but both databases reached through PgBouncer in TRANSACTION pooling mode, which is how the common
database's applications connect (ADR 2026-09-15-pgbouncer-transaction-pool-direct-ddl). Needs `make mock-up seed`."""
from __future__ import annotations

import asyncio
import os

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import Settings
from app.core.context import build_context
from app.core.db import make_platform_engine, make_source_engine
from app.main import create_app
from app.pipeline.tables import ALL, REGISTRY

pytestmark = pytest.mark.integration

HOST = os.getenv("MOCK_DB_HOST", "localhost")
SRC_BOUNCER = f"postgresql+asyncpg://rice_reader:rice_reader_pw@{HOST}:56432/rice"
PLAT_BOUNCER = f"postgresql+asyncpg://platform_ingest:platform_ingest_pw@{HOST}:56433/platform"
SRC_ADMIN = f"postgresql+asyncpg://rice_admin:rice_admin_pw@{HOST}:55432/rice"
PLAT_ADMIN = f"postgresql+asyncpg://platform_admin:platform_admin_pw@{HOST}:55433/platform"
YEAR, PROV = "2025", "อ่างทอง"
ORDER = [t.name for t in ALL]


async def _reachable() -> bool:
    try:
        for dsn in (SRC_BOUNCER, PLAT_BOUNCER, SRC_ADMIN, PLAT_ADMIN):
            e = create_async_engine(dsn, connect_args={"timeout": 3})
            async with e.connect() as c:
                await c.execute(text("SELECT 1"))
            await e.dispose()
        return True
    except Exception:
        return False


@pytest.fixture(scope="module", autouse=True)
def require_pgbouncer_stack():
    if not asyncio.run(_reachable()):
        if os.getenv("REQUIRE_MOCK_DB") == "1":
            pytest.fail("mock DBs / PgBouncers are not running (make mock-up seed)")
        pytest.skip("mock DBs / PgBouncers are not running (make mock-up seed)")


def scope(table: str, **over):
    b = {"year_ad": YEAR, "dry_run": False}
    if REGISTRY[table].province_col:
        b["province_name"] = PROV
    b.update(over)
    return b


@pytest.fixture
async def platform_admin():
    e = create_async_engine(PLAT_ADMIN)
    yield e
    await e.dispose()


async def wipe(e) -> None:
    async with e.begin() as c:
        for name in reversed(ORDER):
            await c.execute(text(f"DELETE FROM rice_insurance.{name} WHERE {REGISTRY[name].year_col} = :y"),
                            {"y": int(YEAR) if name == "rnr" else YEAR})


@pytest.fixture
async def stack(monkeypatch, platform_admin):
    monkeypatch.setenv("ALLOW_DB_WRITE", "1")
    await wipe(platform_admin)
    made = []

    async def make(**kw):
        s = Settings(env="test", service_token="", rate_limit_per_second=0, source_dsn=SRC_BOUNCER, platform_dsn=PLAT_BOUNCER,
                     platform_lock_mode="batch", max_in_flight_requests=0, **kw)
        ctx = build_context(s)
        app = create_app(s, context=ctx)
        app.state.ctx = ctx
        client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app, raise_app_exceptions=False), base_url="http://t", timeout=120)
        made.append((client, ctx))
        return client, ctx

    yield make
    for client, ctx in made:
        await client.aclose()
        await ctx.dispose()
    await wipe(platform_admin)


async def count(e, table: str) -> int:
    spec = REGISTRY[table]
    sql = f"SELECT count(*) FROM rice_insurance.{table} WHERE {spec.year_col} = :y" + (f" AND province_name = '{PROV}'" if spec.province_col else "")
    async with e.connect() as c:
        return (await c.execute(text(sql), {"y": int(YEAR) if table == "rnr" else YEAR})).scalar_one()


async def test_every_table_syncs_through_pgbouncer_and_a_rerun_changes_nothing(stack, platform_admin):
    """Prepared statements, startup parameters and per-transaction settings all have to survive transaction pooling."""
    client, _ = await stack()
    for name in ORDER:
        r = await client.post(f"/api/v1/sync/{name}", json=scope(name))
        assert r.status_code == 200, (name, r.text[:300])
        d = r.json()
        assert d["valid"] + d["rejected"] == d["read"] > 0 and d["inserted"] + d["refused_by_platform"] == d["valid"], (name, d)
    assert await count(platform_admin, "agriculturist_registration") > 1400
    for name in ORDER:
        d = (await client.post(f"/api/v1/sync/{name}", json=scope(name))).json()
        assert d["inserted"] == 0 and d["updated"] == 0, (name, d)


async def test_timeouts_and_read_only_are_applied_per_transaction_behind_the_pooler():
    s = Settings(env="test", source_dsn=SRC_BOUNCER, platform_dsn=PLAT_BOUNCER)
    src, plat = make_source_engine(s), make_platform_engine(s)
    try:
        for _ in range(5):      # several transactions: they may land on different server connections
            async with src.begin() as c:
                assert (await c.execute(text("SHOW transaction_read_only"))).scalar_one() == "on"
                assert (await c.execute(text("SHOW statement_timeout"))).scalar_one() == "30s"
            async with plat.begin() as c:
                assert (await c.execute(text("SHOW transaction_read_only"))).scalar_one() == "off"
                assert (await c.execute(text("SHOW statement_timeout"))).scalar_one() == "1min"
                assert (await c.execute(text("SHOW lock_timeout"))).scalar_one() == "5s"
    finally:
        await src.dispose()
        await plat.dispose()


async def test_source_stays_read_only_even_for_a_role_that_can_write():
    """common_api has DML on the rice tables. The service must not depend on the role being read-only."""
    s = Settings(env="test", source_dsn=SRC_ADMIN)           # rice_admin owns the tables: it CAN write
    eng = make_source_engine(s)
    try:
        async with eng.connect() as c:
            with pytest.raises(Exception, match="read-only transaction"):
                await c.execute(text("INSERT INTO rice_insurance.rnr (activity_id, project_year) VALUES ('1', 2025)"))
    finally:
        await eng.dispose()


async def test_two_replicas_syncing_the_same_scope_at_once_both_finish_with_a_consistent_result(stack, platform_admin):
    """No session lock exists behind the pooler: a duplicate run on another replica is allowed, and must be harmless."""
    (c1, _), (c2, _) = await stack(), await stack()
    r1, r2 = await asyncio.gather(c1.post("/api/v1/sync/agriculturist_registration", json=scope("agriculturist_registration")),
                                  c2.post("/api/v1/sync/agriculturist_registration", json=scope("agriculturist_registration")))
    assert r1.status_code == r2.status_code == 200, (r1.text[:200], r2.text[:200])
    valid = r1.json()["valid"]
    assert r1.json()["inserted"] + r2.json()["inserted"] == valid        # each row inserted exactly once between them
    assert await count(platform_admin, "agriculturist_registration") == valid
    assert (await c1.post("/api/v1/sync/agriculturist_registration", json=scope("agriculturist_registration"))).json()["unchanged"] == valid


async def test_a_flood_row_whose_registration_is_missing_is_refused_by_the_foreign_key_then_lands(stack, platform_admin):
    client, _ = await stack()
    d = (await client.post("/api/v1/sync/flood_summary", json=scope("flood_summary"))).json()          # parent not there yet
    assert d["inserted"] == 0 and d["refused_by_platform"] == d["valid"] > 0
    assert "foreign key" in d["refused_samples"][0]["reason"].lower()
    await client.post("/api/v1/sync/agriculturist_registration", json=scope("agriculturist_registration"))
    d = (await client.post("/api/v1/sync/flood_summary", json=scope("flood_summary"))).json()
    assert d["inserted"] > 0 and d["refused_by_platform"] >= 0 and d["inserted"] + d["refused_by_platform"] == d["valid"]


async def test_delete_of_a_parent_with_children_is_refused_per_key_and_the_other_keys_still_go(stack, platform_admin):
    client, _ = await stack()
    await client.post("/api/v1/sync/agriculturist_registration", json=scope("agriculturist_registration"))
    await client.post("/api/v1/sync/flood_summary", json=scope("flood_summary"))
    async with platform_admin.connect() as c:
        with_child = (await c.execute(text("SELECT activity_id FROM rice_insurance.flood_summary WHERE year_ad=:y AND province_name=:p LIMIT 1"),
                                      {"y": YEAR, "p": PROV})).scalar_one()
        without = (await c.execute(text("SELECT r.activity_id FROM rice_insurance.agriculturist_registration r WHERE r.year_ad=:y AND r.province_name=:p "
                                        "AND NOT EXISTS (SELECT 1 FROM rice_insurance.flood_summary f WHERE f.year_ad=r.year_ad AND f.province_name=r.province_name AND f.activity_id=r.activity_id) LIMIT 1"),
                                   {"y": YEAR, "p": PROV})).scalar_one()
    k = lambda a: {"year_ad": YEAR, "province_name": PROV, "activity_id": a}
    r = await client.post("/api/v1/tables/agriculturist_registration/delete",
                          json={"year_ad": YEAR, "province_name": PROV, "dry_run": False, "keys": [k(with_child), k(without)]})
    d = r.json()
    assert r.status_code == 200 and d["deleted"] == 1 and d["refused_by_platform"] == 1
    assert d["refused_samples"][0]["key"]["activity_id"] == with_child and "foreign key" in d["refused_samples"][0]["reason"].lower()


async def test_a_burst_of_mixed_calls_through_the_pooler_has_no_5xx_other_than_503(stack):
    client, ctx = await stack(max_concurrent_runs=3, max_concurrent_payload_writes=6)
    row = lambda i: {"activity_id": f"251999{i:04d}", "year_ad": YEAR, "province_name": PROV, "plantation_date": "2025-06-01", "produce_date": "2025-10-01"}
    calls = [client.post("/api/v1/sync/flood_summary", json=scope("flood_summary", dry_run=True)) for _ in range(20)]
    calls += [client.post("/api/v1/tables/agriculturist_registration/upsert",
                          json={"year_ad": YEAR, "province_name": PROV, "dry_run": False, "rows": [row(i)]}) for i in range(40)]
    calls += [client.get("/api/v1/tables/agriculturist_registration/compare", params={"year_ad": YEAR, "province_name": PROV}) for _ in range(40)]
    rs = await asyncio.gather(*calls)
    codes = [r.status_code for r in rs]
    assert set(codes) <= {200, 503}, [r.text[:200] for r in rs if r.status_code not in (200, 503)][:3]
    assert codes.count(200) >= 60
    assert ctx.run_slots.in_flight == 0 and ctx.payload_slots.in_flight == 0
