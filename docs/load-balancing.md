# Load balancing and concurrency

The question from the brief: *if many people use it and pull at the same time, does it get slow, and does the web
suffer?* This is what the scaffold does about it, and what was measured.

## Design

```
clients ─▶ nginx (least_conn, shared zone, limit_req, 429)
              ├─▶ api replica 1 (2 uvicorn workers)
              ├─▶ api replica 2
              └─▶ api replica 3        `make scale N=5` adds more
```

* **Stateless replicas.** Nothing is kept between requests; every response has `X-Instance` so you can watch the spread.
* **Per-worker protections** (each uvicorn *worker process* has its own; the container runs 2): per-client rate limit (`RATE_LIMIT_PER_SECOND`,
  `RATE_LIMIT_BURST`), bulkheads (`MAX_CONCURRENT_RUNS` = 2 sync runs, `MAX_CONCURRENT_PAYLOAD_WRITES` = 8), small DB
  pools (source 3+2, platform 5+3) with a 5 s pool timeout. A caller that cannot get in within 5 s gets `503 busy` +
  `Retry-After`. nginx does **not** retry POSTs (it will not replay a request that was already sent), so the caller
  owns the retry; `Retry-After` says when.
  Effective limits are therefore *replicas × workers × limit*. Worst case on the platform per worker: 2 sync runs
  (lock + write connection each) or 3 payload writes (lock + write each) against a pool of 5+3, so budget roughly
  `replicas × workers × 8` platform connections. This arithmetic is not yet exercised with real pools under load.
* **Cross-replica protection.** Default (`PLATFORM_LOCK_MODE=batch`, works behind PgBouncer transaction pooling): every write
  batch takes a transaction-level Postgres advisory lock on `table + year + province`, so replicas cannot interleave
  inside a batch; a duplicate run of the same scope on another replica is NOT refused (it is idempotent, so it only costs
  time), while runs on the same worker still get `409`. `session` mode (direct connections only) holds one session lock per
  run, so any replica answers `409`; its connection is autocommit so Postgres' `idle_in_transaction_session_timeout`
  cannot drop it mid-run.
* **Writes are small and short.** 500-row batches, one transaction each, `lock_timeout` 5 s, `statement_timeout` 60 s,
  `ON CONFLICT DO UPDATE ... WHERE changed` so unchanged rows are not rewritten (a re-run is nearly free on the platform).
* **Reads never hold a connection while writing.** One short source connection per page (keyset pagination).
* **Readiness**: `/ready` is 503 only when the *platform* is unreachable. A dead rice DB leaves the replica in rotation
  (degraded), because payload writes still work and health must not flap with the source.

## Measured (mock stack, 3 replicas × 2 workers, load generator and both databases on the same 20-core host)

Run with `make load-capacity` (rate limits switched off so the test measures capacity, then restored).
Each level is 300 requests; every response was `200`, and the three replicas shared the requests evenly (≈100 each).

| Scenario | c=1 | c=10 | c=50 | c=100 |
|---|---|---|---|---|
| `GET compare` (reads both DBs) req/s / p95 | 328 / 3 ms | 669 / 35 ms | 683 / 167 ms | 567 / 414 ms |
| `POST sync` dry run, 500 rows read + validated, req/s / p95 | 19 / 57 ms | 103 / 157 ms | 97 / 856 ms | 90 / 1488 ms |
| `POST upsert` 1 row (platform write), req/s / p95 | 151 / 7 ms | 143 / 105 ms | 398 / 325 ms | 482 / 507 ms |

Reading the table:

* Reads and small writes scale smoothly: latency grows with queueing, not with errors.
* A dry-run sync is **CPU-bound in Python** (it validates 500 rows with geometry parsing, ~50 ms for the small seed
  squares) and plateaus around 100 runs/s for the whole stack. It is the heaviest call, which is why runs have their own
  small bulkhead. Validation runs in a worker thread so a worker's event loop keeps answering `/health` meanwhile;
  real parcels with many vertices cost more per row than the seed data, so re-measure with real geometry.
* **Isolation test** (`scripts/load_test.py isolation`): 20 concurrent readers measured idle, then while two full real
  syncs ran (`farmer_info` for year 2025 and the registration scope สุพรรณบุรี 2025): p50 29→27 ms (×0.94), p95 92→79 ms (×0.86).
  Within noise: **a big sync did not slow ordinary requests** in this setup. Reasons that are by design: syncs are
  capped (2 per worker), batched, use their own connections, and validate off the event loop. Reasons that are just the
  test: the seed polygons are tiny and the two syncs landed on a few of the six workers. Repeat it with real data.

With the protections on (default `make up`) the same load from ONE client address is mostly answered `429` — that is the
rate limiter doing its job, not a failure; `make load` shows it.

## What this does NOT prove

* The real platform's capacity, `max_connections`, PgBouncer mode or replica lag are unknown (no credentials).
  The numbers above say how the *service* behaves, not how the *platform* behaves under its writes.
* 9,000 plots per year here vs ~9.6 million in production `rnr`: the 1 M-row path needs `COPY`/bulk loading (the RNR
  pipeline measured ~9k rows/s with COPY); `/sync` is meant for daily deltas, not initial loads.
* One host. Network latency between the service and the databases will move every number.

## Operating

```bash
make scale N=5          # more replicas (restarts nginx so it re-resolves them)
make logs               # api + lb
curl localhost:18080/metrics | grep -E 'bulkhead|circuit|ingest_runs|http_in_flight'
```

Watch `bulkhead_waiting` (callers queueing), `circuit_breaker_open{name}` (1 = a database is being shed) and
`http_request_seconds` per route.
