"""Load test against the running stack (default: the nginx load balancer on :18080). Only httpx, no extra tool.

    .venv/bin/python scripts/load_test.py                      # all scenarios
    .venv/bin/python scripts/load_test.py reads -c 10 50 100   # one scenario, chosen concurrency levels

Scenarios
  reads      GET compare (reads BOTH databases): how does latency grow with concurrent callers?
  dryrun     POST sync dry_run=true: source read + validation, no platform write (the cost of an "idle" sync)
  upserts    POST small payload upserts of the same keys: concurrent writers on the platform
  isolation  the question that matters for the platform team: while a heavy sync runs, how slow do ordinary reads get?
Each level prints requests/s, p50/p95/p99 latency, the status codes seen, and which replica (X-Instance) answered.
"""
from __future__ import annotations

import argparse
import asyncio
import statistics
import time
from collections import Counter

import httpx

PROV = "สุพรรณบุรี"


def pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else float("nan")


async def hammer(client: httpx.AsyncClient, make_request, concurrency: int, total: int):
    lat, codes, inst = [], Counter(), Counter()
    sem = asyncio.Semaphore(concurrency)

    async def one(i: int):
        async with sem:
            t = time.perf_counter()
            try:
                r = await make_request(client, i)
                codes[r.status_code] += 1
                inst[r.headers.get("x-instance", "?")] += 1
            except Exception as e:      # noqa: BLE001
                codes[type(e).__name__] += 1
            lat.append(time.perf_counter() - t)

    t0 = time.perf_counter()
    await asyncio.gather(*(one(i) for i in range(total)))
    return lat, codes, inst, time.perf_counter() - t0


def report(name: str, c: int, lat, codes, inst, wall):
    print(f"{name:10s} c={c:<4d} n={len(lat):<5d} {len(lat) / wall:7.1f} req/s  p50={pct(lat, .5) * 1000:7.0f}ms  p95={pct(lat, .95) * 1000:7.0f}ms  "
          f"p99={pct(lat, .99) * 1000:7.0f}ms  codes={dict(codes)}  replicas={dict(inst)}")


def mk_compare(table="agriculturist_registration"):
    async def go(client, i):
        return await client.get(f"/api/v1/tables/{table}/compare", params={"year_ad": "2025", "province_name": PROV})
    return go


def mk_dryrun(table="flood_summary"):
    async def go(client, i):
        return await client.post(f"/api/v1/sync/{table}", json={"year_ad": "2025", "province_name": PROV, "dry_run": True, "max_rows": 500})
    return go


def mk_upsert():
    async def go(client, i):
        row = {"activity_id": f"250299{i % 500:04d}", "year_ad": "2025", "province_name": PROV, "plantation_date": "2025-06-01",
               "produce_date": "2025-10-01", "amphur_name": f"load-{i % 7}"}
        return await client.post("/api/v1/tables/agriculturist_registration/upsert",
                                 json={"year_ad": "2025", "province_name": PROV, "dry_run": False, "rows": [row]})
    return go


async def isolation(client: httpx.AsyncClient):
    """Latency of plain reads: alone, then while two full real syncs run at the same time."""
    print("-- isolation: reads while heavy syncs run")
    lat, codes, inst, wall = await hammer(client, mk_compare(), 20, 200)
    report("reads-idle", 20, lat, codes, inst, wall)

    async def heavy():
        out = []
        for table, body in (("farmer_info", {"year_ad": "2025"}), ("agriculturist_registration", {"year_ad": "2025", "province_name": PROV})):
            r = await client.post(f"/api/v1/sync/{table}", json={**body, "dry_run": False, "max_rows": 50000}, timeout=300)
            out.append((table, r.status_code))
        return out

    t = time.perf_counter()
    heavy_task = asyncio.create_task(heavy())
    during = Counter()
    lats = []
    while not heavy_task.done():
        l, c, i, w = await hammer(client, mk_compare(), 20, 60)
        lats += l
        during.update(c)
    heavy_result = await heavy_task
    report("reads-busy", 20, lats, during, Counter(), max(1e-9, time.perf_counter() - t))
    print(f"           heavy syncs finished: {heavy_result}")
    print(f"           slowdown p95: x{pct(lats, .95) / max(1e-9, pct(lat, .95)):.2f}   p50: x{pct(lats, .5) / max(1e-9, pct(lat, .5)):.2f}")


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", nargs="?", default="all", choices=["all", "reads", "dryrun", "upserts", "isolation"])
    ap.add_argument("--url", default="http://localhost:18080")
    ap.add_argument("--token", default="dev-token")
    ap.add_argument("-c", "--concurrency", type=int, nargs="+", default=[1, 10, 50, 100])
    ap.add_argument("-n", "--requests", type=int, default=300, help="requests per level")
    a = ap.parse_args()
    limits = httpx.Limits(max_connections=max(a.concurrency + [50]) + 20)
    async with httpx.AsyncClient(base_url=a.url, headers={"X-Service-Token": a.token}, timeout=120, limits=limits) as client:
        r = await client.get("/ready")
        print(f"target {a.url}  ready={r.status_code}  first replica={r.headers.get('x-instance')}")
        scenarios = {"reads": mk_compare(), "dryrun": mk_dryrun(), "upserts": mk_upsert()}
        for name, fn in scenarios.items():
            if a.scenario in ("all", name):
                for c in a.concurrency:
                    report(name, c, *(await hammer(client, fn, c, a.requests)))
        if a.scenario in ("all", "isolation"):
            await isolation(client)


if __name__ == "__main__":
    asyncio.run(main())
