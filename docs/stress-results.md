# Stress, attack and failure-injection results

Measured 2026-12-28 on the **mock** stack: 3 API replicas × 2 uvicorn workers behind nginx, two PostGIS containers, the load
generator (one Python process) on the SAME 20-core host. Scripts: `scripts/stress_test.py` (this page), `scripts/load_test.py`
(earlier, simpler). Reproduce: `make load-capacity-up` (rate limits off) → `stress_test.py spike|ramp|soak|chaos`; `make up` → `attack|fairness`.

**Read the numbers as lower bounds**: the generator, nginx, the API and both databases share the machine, and a single
Python client tops out before a real fleet would. They say how the *service* behaves, not how the real platform will.

## Capacity (rate limits off)

| Test | Result |
|---|---|
| **Spike**: 300 requests released at the same instant | compare: all 200, p50 1.9 s, p99 3.5 s. dry-run sync: all 200, p50 3.8 s, p99 7.3 s. Right afterwards 20 sequential calls: p95 ≤ 46 ms, so it recovers at once. |
| **Ramp** (6 s per level, concurrent callers 10→400) | Throughput flattens early: reads ≈ 240–360 req/s, small writes ≈ 250–290 req/s, dry-run sync (500 rows validated each) ≈ 75–100 runs/s. Past that only latency grows. **p95 stays under 2 s up to ≈100 concurrent callers for reads and small writes and ≈50 for dry-run syncs**; first level above 2 s: compare/upsert c=200, dry-run c=100. Zero 5xx up to 400. |
| **Load shedding** (added because of the ramp) | Each worker refuses requests beyond 25 in flight with an immediate `503 + Retry-After: 1`. At dry-run c=100–400, 13–56 requests per level were shed. It helps the heavy path; for cheap calls most queueing happens before the app sees the request, so the cap rarely fires. |
| **Soak** 60 s, 30 callers, mix 70% compare / 20% dry-run / 10% upsert | 11,192 requests, 186 req/s, 0 errors, p95 681 ms (first third) → 581 ms (last third): no drift. All gauges back to ~0 afterwards, API memory flat (190–208 MiB → 186–198 MiB). **60 seconds is not a soak**; a 30–60 min run has not been done. |

## Attacks (protections on)

| Attack | Result |
|---|---|
| 500 requests with a wrong token | 0 accepted: 249 × 401, 251 × 429 (the limiter kicks in) |
| 600 junk requests (year 2027, unknown table, SQL in fields) | 0 × 5xx; 551 × 429, the rest 422/404 |
| 20 MB body | `413` in 38 ms, never reaches the app |
| 300 half-open connections (slowloris) | a normal `/health` still answers `200` in 21 ms; `/ready` fine afterwards |
| **Fairness**: one noisy client vs one quiet client (different source addresses) | **FAILS**: the quiet client got `429` on 29 of 30 calls. nginx sees every client as the docker gateway `192.168.80.1`, so the per-client limiter treats all callers as one. A real deployment must pass the true client address to nginx (host networking / `userland-proxy: false` / `real_ip_header` behind a trusted proxy) or the limiter lets one noisy caller starve everyone. |

## Failure injection (a component is stopped for ~15 s under mixed load, then started)

| Stopped | During the outage | Recovery |
|---|---|---|
| One API replica | **0 failed requests** (≈ 11,000 sent): nginx routes around it | immediate |
| Rice (source) DB | `/health`, `/ready` (degraded), small **payload writes: 100% ok**; compare and dry-run sync: fast `503` | ≈ 15–19 s (the breaker's 30 s reset overlaps the restart) |
| Platform DB | `/health` ok; `/ready` `503`; compare and writes `503`; **dry-run sync (source only) 100% ok** | ≈ 18 s |

## Bugs this campaign found (all fixed, each with a regression test or a re-run)

1. **nginx ejected every healthy replica while a database was down**: the app's deliberate `503` counted as "upstream failed" (`proxy_next_upstream … http_503`), so even `/health` returned 502. Fixed in `nginx.conf` (retry only on connect error / timeout). Found by the chaos run; the first chaos result was useless until the rate limit was lifted.
2. **A restarting Postgres produced `500`** (`CannotConnectNowError` escaped unwrapped). Now a `503` and it opens the breaker (`test_resilience.TestRawDriverErrors`).
3. **No load shedding**: at 400 callers nothing was ever refused and dry-run p95 reached 12 s. Added the per-worker in-flight cap (`tests: TestLoadShedding`).
4. **One `502` at c=10** in the first ramp: uvicorn's 5 s keep-alive vs nginx reusing the connection. uvicorn now keeps connections 75 s and nginx closes idle ones at 60 s. Not re-observed afterwards, which is evidence but not proof.
5. The mock `platform_ingest` role could `DELETE` from `rnr` although the service never deletes there; caught by `scripts/check_platform_schema.py`, fixed in `mock_db/platform/02_roles.sql`.

## Not covered (be honest about these)

* A real soak (30–60 min), memory over hours, connection-pool behaviour over a long run.
* Many distinct client addresses, and the fairness fix itself (needs the real network layout).
* Real parcel geometry (thousands of vertices): validation cost per row is higher than for the seed squares.
* The real platform: its `max_connections`, PgBouncer mode, replica lag, locks from other writers.
* TLS, and anything the platform team's network does in front of the service.
