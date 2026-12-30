# rice-insurance-db-service

A buffer service between the **rice-insurance database** (ours, the source) and the **platform database** (the target).
It pulls rows from the rice side, validates them, and inserts / upserts / deletes on the platform side — and it is built
so that a problem on our side, or a strange request, can never reach the platform.

> **Status: scaffold on two MOCK databases.** The platform credentials do not exist yet. Both databases run as local
> PostGIS containers; nothing here connects to a real database. Pointing it at the real platform is a configuration
> change (`PLATFORM_DSN`, `PLATFORM_SCHEMA`) plus the checks in [docs/open-questions.md](docs/open-questions.md).

```
                       ┌──────────────── rice-insurance-db-service ─────────────────┐
 Dagster / ops / UI ──▶│ nginx ─▶ API replica ×N                                    │
   POST /sync/{table}  │          auth · rate limit · body cap · validation         │
                       │          bulkhead · advisory lock · circuit breakers       │
                       └───────┬───────────────────────────────────────┬────────────┘
                               │ read-only, keyset pages               │ batched upsert / insert / delete
                               ▼                                       ▼
                       rice DB (source, mock :55432)           platform DB (target, mock :55433)
```

## Quick start (local mock stack)

```bash
make venv                # .venv with test dependencies
make mock-up seed        # the two mock databases + 1500 plots x 3 provinces x 2 years (1% deliberately dirty rows)
make up N=3              # API x3 replicas behind nginx on http://localhost:18080
make test-all            # 367 tests: unit (no DB) + integration (against the mock DBs; fails if they are down)
make smoke               # which replica answered?
```

Ports are deliberately unusual because the server is shared: rice DB `55432`, platform DB `55433` (direct), their PgBouncers `56432` / `56433` (the service uses these, like production), load balancer `18080`.
Mock credentials are in [deploy/docker-compose.yml](deploy/docker-compose.yml) and `.env.example`; real ones never go in git.

Try it:

```bash
H='-H X-Service-Token:dev-token -H Content-Type:application/json'
# dry run is the default: reads the rice DB, validates, reports, writes nothing
curl -s $H localhost:18080/api/v1/sync/agriculturist_registration -d '{"year_ad":"2026","province_name":"อ่างทอง"}'
# real upsert (needs dry_run=false AND ALLOW_DB_WRITE=1 on the server)
curl -s $H localhost:18080/api/v1/sync/agriculturist_registration -d '{"year_ad":"2026","province_name":"อ่างทอง","dry_run":false}'
# a year that has not happened yet
curl -s $H localhost:18080/api/v1/sync/agriculturist_registration -d '{"year_ad":"2027","province_name":"อ่างทอง"}'
# -> 422 invalid_request: year_ad 2027 is outside the accepted range 2020..2026
```

**Postman-style UI with nothing to install:** open `http://localhost:18080/playground/` (the same 37 requests as the Postman collection, response viewer, expected-status check, folder runner, and a "fire N at once" button that shows which replica answered). Swagger: `/docs`. Real Postman: import `postman/` (see [docs/testing.md](docs/testing.md)).

## API

| Method & path | What it does |
|---|---|
| `POST /api/v1/sync/{table}` | Pull a scope (year [+ province]) from the rice DB and write it to the platform. `mode`: `insert` (missing keys only), `upsert` (default), `mirror` (upsert + delete platform rows the source no longer has, guarded). |
| `POST /api/v1/tables/{table}/upsert` · `/insert` | Same, but the rows are in the request body (max 1000). |
| `POST /api/v1/tables/{table}/delete` | Delete by explicit key. Refused for append-only / no-delete tables. |
| `GET  /api/v1/tables` | The 10 tables, their keys, scope columns, what is allowed, which columns are personal data. |
| `GET  /api/v1/tables/{table}/compare` | Row counts of a scope on both sides (read-only). |
| `GET  /health` · `/ready` · `/metrics` | Liveness · readiness (503 only if the platform is down) · Prometheus. |

Every write route defaults to `dry_run=true` (a strict JSON boolean). Errors are always `{"error": {"code", "message", "details?"}}`; submitted values are never echoed back (field and column names are, truncated).

Tables moved (parents first): `agriculturist_registration`, `farmer_info` (**personal data**), `public_status_history`
(append-only), `rnr`, `flood_observations`, `flood_events`, `flood_summary`, `drought_plots`, `drought_summary`,
`drought_feature`. One declarative `TableSpec` per table in [app/pipeline/tables.py](app/pipeline/tables.py); adding a
table is one entry there plus its DDL.

## What stands between a bad day and the platform

| Risk | Guard | Where |
|---|---|---|
| Request for a year that is not here yet (2027), or 1999, or `"2O26"` | year must be 4 ASCII digits in `MIN_YEAR..current year` (Asia/Bangkok) | `validation.validate_year` |
| Odd characters, SQL, NUL bytes, 1 MB strings | strict per-column rules; values are always bound parameters, identifiers come only from specs | `validation.py`, `platform_writer.build_*` |
| NaN / Infinity / negative areas / probability 1.7 / future flood dates | per-column ranges, finite-only numbers, date windows | `validation.py` |
| Broken geometry (bow-tie, lat/lon swapped, point, outside Thailand) | WKT parse + validity + type + bounding box + vertex cap | `validation.parse_geometry` |
| A row that belongs to another year/province than requested | scope check on every row | `validate_row` |
| Source full of bad data | rows rejected and reported (keys only); run stops if > 20% are bad | `IngestService._guard_rejects` |
| Source empty/broken → "mirror" would delete everything | refuses on empty source, > 20% deletes, or truncated scan | `_mirror_delete` |
| Rice DB down or slow | read-only role, statement timeout, circuit breaker; no row is written (a write run has already taken its advisory lock on the platform, which is released on failure) | `source_reader`, `resilience` |
| Platform down or slow | breaker, pool timeout, lock timeout, bounded retry with jitter; 503 + `Retry-After` | `platform_writer` |
| One bad row sinks a batch | on CHECK/FK/type errors the batch is replayed row by row; good rows land | `_execute_rowwise` |
| Same scope synced twice at once, or a payload write during a sync/mirror | exclusive/shared lock per table+scope → 409. Default `batch` mode (PgBouncer-safe): registry inside the worker + a transaction-level Postgres advisory lock per write batch, so other replicas cannot interleave inside a batch. `session` mode (direct connection only): one session advisory lock per run, other replicas get 409 | `advisory_lock`, `_xact_lock` |
| Misspelt province ("อ่างทองง") | must be one of the 77 Thai provinces; English variants (`KHON_KAEN`) resolve to the Thai name; a typo is a 422, not a silent 0-row success | `provinces.py`, `validate_province` |
| Works behind PgBouncer (transaction pooling), as the common database's applications do | no startup parameters, no prepared-statement cache, READ ONLY and timeouts set per transaction | `core/db.py` |
| Bad rows slowing everyone | validation runs in a worker thread, off the event loop | `IngestService` |
| Auth | token required for every `ENV` except `local` / `test` (a typo like `ENV=prod` does not open the API) | `Settings.auth_required` |
| Personal data in logs / errors | `hide_parameters=True` on both engines; reject reasons carry keys and fixed phrases only | `core/db.py`, `platform_writer._short` |
| Write by mistake | `dry_run` default + `ALLOW_DB_WRITE=1` env gate (fail-closed); `dry_run=false` without it is a 403, not a silent dry run | `core/gate.py` |
| Stampede | per-client rate limit, bulkheads (max concurrent runs / writes per worker), in-flight cap per worker (503 beyond 25), 5 MB body cap, nginx `limit_req` | `core/resilience.py`, `deploy/nginx` |
| Database-level backstop | platform role: DML only, no DDL, `public_status_history` insert-only; no partition for 2027 | `mock_db/platform/*.sql` |

## Load and scaling

nginx (least-connections, shared zone) in front of N replicas; every response carries `X-Instance`. Measured numbers,
the isolation test ("does the web slow down while a big sync runs?"), and how to scale are in
[docs/load-balancing.md](docs/load-balancing.md).

## Layout

```
app/api/v1/        HTTP surface only
app/services/      IngestService: the order of safety checks
app/pipeline/      tables.py (specs) · validation.py · source_reader.py · platform_writer.py
app/core/          config · db engines · resilience (breaker, bulkhead, rate limit) · gate · metrics · middleware
mock_db/           DDL for both mock databases (source permissive and dirty; platform strict, partitioned, least-privilege)
scripts/           seed_source.py · load_test.py · stress_test.py · check_platform_schema.py · gen_postman.py · run_collection.py
tests/unit         341 tests, no database      tests/integration   26 tests on the mock DBs (direct and through PgBouncer)
playground/        index.html: the no-install request runner served by nginx at /playground/
deploy/            Dockerfile · compose (2 DBs + replicas + nginx) · nginx confs
docs/              architecture · load-balancing · stress-results · test-cases · testing · going-live · open-questions
```

Structure and conventions follow `common-db-service` (api / services / schemas / core, fail-closed `ALLOW_DB_WRITE`,
no DDL from the service).
