"""Stress, attack and failure-injection tests against the MOCK stack (nginx on :18080). Standard library + httpx only.

    .venv/bin/python scripts/stress_test.py spike|ramp|soak|attack|fairness|chaos [options]

Run capacity scenarios (spike, ramp, soak) with the protections OFF so they measure the service, not the rate limiter:
    make load-capacity-up        # = RATE_LIMIT_PER_SECOND=0 NGINX_CONF=nginx.loadtest.conf make up
Run attack / fairness / chaos with the protections ON (default `make up`).
`chaos` stops and starts containers of THIS compose project (rice-ingest-*); never point it anywhere else.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import socket
import statistics
import subprocess
import time
from collections import Counter, defaultdict

import httpx

PROV = "สุพรรณบุรี"
COMPARE = ("GET", "/api/v1/tables/agriculturist_registration/compare", {"year_ad": "2025", "province_name": PROV}, None)
DRYRUN = ("POST", "/api/v1/sync/flood_summary", None, {"year_ad": "2025", "province_name": PROV, "dry_run": True, "max_rows": 500})
HEALTH = ("GET", "/health", None, None)
READY = ("GET", "/ready", None, None)


def upsert(i: int):
    row = {"activity_id": f"250298{i % 900:04d}", "year_ad": "2025", "province_name": PROV, "plantation_date": "2025-06-01",
           "produce_date": "2025-10-01", "amphur_name": f"stress-{i % 5}"}
    return ("POST", "/api/v1/tables/agriculturist_registration/upsert", None,
            {"year_ad": "2025", "province_name": PROV, "dry_run": False, "rows": [row]})


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else float("nan")


class Result:
    def __init__(self):
        self.rows = []          # (t, kind, status, ms, replica)

    def add(self, t, kind, status, ms, inst):
        self.rows.append((t, kind, status, ms, inst))

    def summary(self, rows=None):
        rows = self.rows if rows is None else rows
        if not rows:
            return {}
        lat = [r[3] for r in rows]
        c = Counter(r[2] for r in rows)
        span = max(1e-9, max(r[0] for r in rows) - min(r[0] for r in rows) + 1e-3)
        bad = sum(v for k, v in c.items() if k == 0 or (isinstance(k, int) and k >= 500 and k != 503))
        shed = c.get(503, 0) + c.get(429, 0)
        return {"n": len(rows), "rps": len(rows) / span, "p50": pct(lat, .5), "p95": pct(lat, .95), "p99": pct(lat, .99),
                "max": max(lat), "codes": dict(c), "errors": bad, "shed": shed, "err_pct": 100 * bad / len(rows),
                "replicas": dict(Counter(r[4] for r in rows))}


async def one(client, req, kind, res, t0):
    method, path, params, body = req
    t = time.perf_counter()
    try:
        r = await client.request(method, path, params=params, json=body)
        res.add(t - t0, kind, r.status_code, (time.perf_counter() - t) * 1000, r.headers.get("x-instance", "-"))
    except Exception as e:      # noqa: BLE001  (connect reset / timeout = a failed request, counted as status 0)
        res.add(t - t0, kind, 0, (time.perf_counter() - t) * 1000, type(e).__name__)


async def run_for(client, make, concurrency, seconds, res, t0, kind="x"):
    deadline = time.perf_counter() + seconds
    n = 0

    async def worker():
        nonlocal n
        while time.perf_counter() < deadline:
            n += 1
            await one(client, make(n), kind, res, t0)
    await asyncio.gather(*(worker() for _ in range(concurrency)))


def line(label, s):
    print(f"{label:28s} n={s['n']:<6d} {s['rps']:7.1f} req/s  p50={s['p50']:6.0f}  p95={s['p95']:6.0f}  p99={s['p99']:6.0f}  max={s['max']:6.0f} ms  "
          f"err={s['err_pct']:.1f}%  shed(503/429)={s['shed']}  codes={s['codes']}")


def client_for(a, **kw):
    limits = httpx.Limits(max_connections=2000, max_keepalive_connections=500)
    return httpx.AsyncClient(base_url=a.url, headers={"X-Service-Token": a.token}, timeout=a.timeout, limits=limits, **kw)


# ---------------------------------------------------------------------------------------------------------------------
async def spike(a):
    print(f"-- spike: {a.spike} requests released at the same instant, then recovery")
    async with client_for(a) as c:
        for name, req in (("compare (both DBs)", COMPARE), ("dry-run sync", DRYRUN)):
            res, t0 = Result(), time.perf_counter()
            await asyncio.gather(*(one(c, req, name, res, t0) for _ in range(a.spike)))
            line(f"spike {name}", res.summary())
            after = Result()
            for _ in range(20):
                await one(c, COMPARE, "after", after, time.perf_counter())
            line("  20 sequential after", after.summary())


async def ramp(a):
    print(f"-- ramp: {a.seconds}s per level; breaking point = first level with errors > 1% or p95 > {a.p95_limit} ms")
    levels = [int(x) for x in a.levels.split(",")]
    async with client_for(a) as c:
        for name, make in (("compare", lambda i: COMPARE), ("dryrun", lambda i: DRYRUN), ("upsert", upsert)):
            broke = None
            for lv in levels:
                res, t0 = Result(), time.perf_counter()
                await run_for(c, make, lv, a.seconds, res, t0, name)
                s = res.summary()
                line(f"{name} c={lv}", s)
                if broke is None and (s["err_pct"] > 1 or s["p95"] > a.p95_limit or s["shed"] / s["n"] > 0.05):
                    broke = lv
            print(f"   => {name}: " + (f"first degraded at c={broke}" if broke else f"no degradation up to c={levels[-1]}"))


def docker_mem():
    out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}"], capture_output=True, text=True).stdout
    return {l.split()[0]: l.split()[1] for l in out.splitlines() if l.startswith("rice-ingest-api")}


async def soak(a):
    print(f"-- soak: {a.seconds}s at c={a.concurrency}, mix 70% compare / 20% dry-run / 10% upsert; windows of {a.window}s")
    mix = lambda i: COMPARE if i % 10 < 7 else DRYRUN if i % 10 < 9 else upsert(i)
    mem0 = docker_mem()
    async with client_for(a) as c:
        res, t0 = Result(), time.perf_counter()
        task = asyncio.create_task(run_for(c, mix, a.concurrency, a.seconds, res, t0, "mix"))
        w = 0
        while not task.done():
            await asyncio.sleep(a.window)
            lo, hi = w * a.window, (w + 1) * a.window
            rows = [r for r in res.rows if lo <= r[0] < hi]
            if rows:
                line(f"window {w:>3d}", res.summary(rows))
            w += 1
        await task
        line("TOTAL", res.summary())
        third = max(1, len(res.rows) // 3)
        first, last = res.rows[:third], res.rows[-third:]
        print(f"   drift: p95 first third {pct([r[3] for r in first], .95):.0f} ms -> last third {pct([r[3] for r in last], .95):.0f} ms")
        m = (await c.get("/metrics")).text
        gauges = {l.split()[0]: l.split()[1] for l in m.splitlines() if l.startswith(("bulkhead_in_flight", "bulkhead_waiting", "http_in_flight"))}
        print(f"   gauges after the run (should be ~0): {gauges}")
    print(f"   api memory before: {mem0}\n   api memory after:  {docker_mem()}")


# ---------------------------------------------------------------------------------------------------------------------
async def raw_socket_flood(host, port, n, hold, partial):
    """Open n connections and keep them half-sent (slowloris): headers never finished / body never finished."""
    socks = []
    for _ in range(n):
        try:
            s = socket.create_connection((host, port), timeout=3)
            s.send(partial)
            socks.append(s)
        except OSError:
            break
    await asyncio.sleep(hold)
    return socks


async def attack(a):
    print("-- attack (protections must be ON: default `make up`)")
    host, port = a.url.split("//")[1].split(":")[0], int(a.url.rsplit(":", 1)[1])
    async with client_for(a) as c:
        # 1) token brute force: wrong tokens, many
        bad = httpx.AsyncClient(base_url=a.url, timeout=a.timeout, headers={"X-Service-Token": "wrong"})
        res, t0 = Result(), time.perf_counter()
        await asyncio.gather(*(one(bad, ("GET", "/api/v1/tables", None, None), "bf", res, t0) for _ in range(500)))
        line("500 wrong tokens", res.summary()); await bad.aclose()
        # 2) junk flood: invalid JSON / unknown tables / oversized fields
        res, t0 = Result(), time.perf_counter()
        junk = [("POST", "/api/v1/sync/agriculturist_registration", None, {"year_ad": "2027", "province_name": PROV}),
                ("POST", "/api/v1/sync/nope", None, {"year_ad": "2026"}),
                ("POST", "/api/v1/sync/agriculturist_registration", None, {"year_ad": "2026'; DROP TABLE x;--", "province_name": "'"})]
        await asyncio.gather(*(one(c, junk[i % 3], f"junk{i % 3}", res, t0) for i in range(600)))
        line("600 junk requests", res.summary())
        # 3) oversized body: 20 MB
        t = time.perf_counter()
        r = await c.post("/api/v1/sync/agriculturist_registration", content=b"x" * (20 * 1024 * 1024), headers={"content-type": "application/json"})
        print(f"{'20 MB body':28s} status={r.status_code} in {(time.perf_counter() - t) * 1000:.0f} ms")
        # 4) slowloris: 300 half-open connections, then can a normal caller still get through?
        socks = await raw_socket_flood(host, port, a.sockets, 0.5, b"POST /api/v1/sync/x HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n")
        t = time.perf_counter()
        try:
            r = await c.get("/health")
            print(f"{'slowloris ' + str(len(socks)) + ' half-open':28s} normal /health -> {r.status_code} in {(time.perf_counter() - t) * 1000:.0f} ms")
        except Exception as e:      # noqa: BLE001
            print(f"slowloris: normal request FAILED: {type(e).__name__}")
        for s in socks:
            s.close()
        r = await c.get("/ready")
        print(f"after the attacks: /ready -> {r.status_code} {r.json().get('status')}")


async def fairness(a):
    print("-- fairness: does one noisy client starve another? (clients bind to different local addresses)")
    ta = httpx.AsyncHTTPTransport(local_address="127.0.0.2"); tb = httpx.AsyncHTTPTransport(local_address="127.0.0.3")
    noisy = httpx.AsyncClient(base_url=a.url, headers={"X-Service-Token": a.token}, transport=ta, timeout=a.timeout)
    quiet = httpx.AsyncClient(base_url=a.url, headers={"X-Service-Token": a.token}, transport=tb, timeout=a.timeout)
    stop = False

    async def hammer():
        while not stop:
            await asyncio.gather(*(noisy.get(COMPARE[1], params=COMPARE[2]) for _ in range(40)), return_exceptions=True)

    h = asyncio.create_task(hammer())
    await asyncio.sleep(1)
    res, t0 = Result(), time.perf_counter()
    for _ in range(30):
        await one(quiet, COMPARE, "quiet", res, t0)
        await asyncio.sleep(0.1)
    stop = True
    await h
    line("quiet client while noisy runs", res.summary())
    print("   (if the quiet client sees 429s the limiter cannot tell the two apart: nginx sees one address, see docs/stress-results.md)")
    await noisy.aclose(); await quiet.aclose()


# ---------------------------------------------------------------------------------------------------------------------
def docker(*args):
    return subprocess.run(["docker", *args], capture_output=True, text=True)


async def chaos(a):
    print("-- chaos: steady mixed load; a component is stopped for a while and started again (mock stack only)")
    kinds = {"health": lambda i: HEALTH, "ready": lambda i: READY, "compare": lambda i: COMPARE, "dryrun": lambda i: DRYRUN, "upsert": upsert}
    targets = {"replica": "rice-ingest-api-2", "source-db": "rice-ingest-source-db-1", "platform-db": "rice-ingest-platform-db-1"}
    for what in a.targets.split(","):
        container = targets[what]
        async with client_for(a) as c:
            res, t0 = Result(), time.perf_counter()
            tasks = [asyncio.create_task(run_for(c, kinds[k], 3, a.base + a.down + a.recover, res, t0, k)) for k in kinds]
            await asyncio.sleep(a.base)
            t_stop = time.perf_counter() - t0
            docker("stop", container)
            await asyncio.sleep(a.down)
            t_start = time.perf_counter() - t0
            docker("start", container)
            await asyncio.sleep(1)
            await asyncio.gather(*tasks)
        print(f"\n== {what}: stopped at t={t_stop:.0f}s, started again at t={t_start:.0f}s")
        phases = (("baseline", 0, t_stop), ("down", t_stop, t_start), ("recovery", t_start, 1e9))
        print(f"{'':10s}" + "".join(f"{k:>22s}" for k in kinds))
        for ph, lo, hi in phases:
            cells = []
            for k in kinds:
                rows = [r for r in res.rows if r[1] == k and lo <= r[0] < hi]
                ok = sum(1 for r in rows if r[2] == 200)
                cells.append(f"{ok}/{len(rows)} ok" + (f" ({Counter(r[2] for r in rows if r[2] != 200).most_common(1)[0][0]})" if ok < len(rows) else ""))
            print(f"{ph:10s}" + "".join(f"{x:>22s}" for x in cells))
        # time until each kind is 200 again after the start
        for k in ("compare", "dryrun", "upsert", "ready"):
            after = sorted(r for r in res.rows if r[1] == k and r[0] >= t_start)
            good = next((r[0] - t_start for r in after if r[2] == 200 and all(x[2] == 200 for x in after if x[0] >= r[0])), None)
            print(f"   {k:8s} stays healthy again after {('%.0f s' % good) if good is not None else 'not within the window'}")
        await asyncio.sleep(3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", choices=["spike", "ramp", "soak", "attack", "fairness", "chaos"])
    ap.add_argument("--url", default="http://localhost:18080")
    ap.add_argument("--token", default="dev-token")
    ap.add_argument("--timeout", type=float, default=60)
    ap.add_argument("--spike", type=int, default=300)
    ap.add_argument("--levels", default="10,25,50,100,200,400")
    ap.add_argument("--seconds", type=float, default=8)
    ap.add_argument("--p95-limit", type=float, default=2000)
    ap.add_argument("--concurrency", type=int, default=30)
    ap.add_argument("--window", type=float, default=10)
    ap.add_argument("--sockets", type=int, default=300)
    ap.add_argument("--targets", default="replica,source-db,platform-db")
    ap.add_argument("--base", type=float, default=8)
    ap.add_argument("--down", type=float, default=15)
    ap.add_argument("--recover", type=float, default=45)
    a = ap.parse_args()
    asyncio.run({"spike": spike, "ramp": ramp, "soak": soak, "attack": attack, "fairness": fairness, "chaos": chaos}[a.scenario](a))


if __name__ == "__main__":
    main()
