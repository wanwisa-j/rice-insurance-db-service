# Test case catalogue

Legend: **A** = automated, runs in `make test-all` (file given) · **S** = stress script (`scripts/stress_test.py`, results in
[stress-results.md](stress-results.md)) · **P** = Postman / playground request (`postman/…`, `scripts/run_collection.py`) ·
**GAP** = not covered. Counts today: 341 unit + 26 integration = 367 passing.

## 1. Request validation (nothing is touched)

| Case | Expected | |
|---|---|---|
| year 2027 (not yet), 2099 | 422, no DB call | A `test_validation::TestYear`, `test_api::TestRequestValidation` · P "YEAR 2027" |
| year 1999 / `2O26` / `２０２６` / `٢٠٢٦` / empty / list / bool / float / `2026'; DROP TABLE` | 422 | A · P |
| year rolls with the calendar (1 Jan 2027 accepts 2027) | accepted | A `test_year_rolls_with_the_calendar` |
| province: SQL, NUL byte, newline, zero-width char, 500 chars, empty, number, list | 422 | A `TestProvince` · P |
| province missing where required / given where the table has none | 422 | A · P |
| province spelled wrongly ("อ่างทองง", "กรุงเทพ", "Thailand") | 422 "not one of the 77 Thai provinces", no DB call | A `TestProvinceWhitelist` |
| English variants (`ANG_THONG`, `ang thong`, `SUPHAN BURI`) | resolved to the Thai name; all 77 accepted | A |
| unknown table / unknown field / bad `mode` / negative `max_rows` / `batch_size` 0 / huge | 404 / 422 | A · P |
| forged or tampered cursor | 422 | A `TestCursor`, `test_api` · P |
| broken JSON, JSON array, wrong content-type | 422 | A · P |
| `dry_run` as `0`, `"no"`, `"off"`, `null` (lax booleans) | 422 (strict boolean only) | A `test_dry_run_must_be_a_real_boolean` |
| submitted values / table name / 100 KB field name echoed back | never echoed, truncated | A |
| body 2 KB over the cap, declared and streamed; 20 MB | 413 | A · S attack |
| no token / wrong token | 401 | A · P · S (500 attempts) |
| every `ENV` except local/test without a token | refuses to start | A |

## 2. Data validation (row level: rejected and reported by key, never written)

| Case | |
|---|---|
| `activity_id` letters, 21 digits, unicode digits, spaces, `1 OR 1=1` | A |
| control / invisible characters (NUL, BEL, tab, U+200B, U+2028, BOM, DEL, C1) | A |
| text too long, wrong type (number, bool, list, bytes) | A |
| NaN, Infinity, bool-as-number, negative areas, probability 1.7, project_year 2027 | A |
| dates: bad format, 2026-02-30, pre-2000, future flood date, harvest before planting, season drifting > 1 year | A |
| geometry: bow-tie, lat/lon swapped, outside Thailand, point/line where polygon expected, not WKT, empty → NULL, > vertex cap, 2 MB text | A |
| flood area balance, event ranges, drought cut-off consistency | A |
| row for another year/province than requested; duplicate key in one request; keys that collide after trimming | A |
| personal data never in a rejection reason or log | A (reason text) · log side by construction (`hide_parameters`) |
| source with 1% dirty rows | run continues, rejects reported | A integration, P |
| source with > 20% dirty rows | run stops, 422 | A |

## 3. Write safety

| Case | |
|---|---|
| dry run is the default and opens no platform connection | A |
| `dry_run=false` without `ALLOW_DB_WRITE=1` → 403, not a silent dry run; only exactly `1` opens it | A |
| gate applies to sync, upsert, insert, delete | A |
| re-run is idempotent (unchanged, not updated); one changed row = one update; insert mode leaves existing rows | A integration |
| mirror: deletes a platform-only row; refuses on empty source, on > 20% deletes, with a cursor, beyond `max_rows`; does not delete rows that merely failed validation; compares normalised keys | A |
| delete: any bad key → nothing deleted; wrong scope; extra fields; append-only and no-delete tables refused | A |
| platform CHECK/FK refusal: good rows still land, bad rows reported by key (reason has no values) | A integration |
| database backstops: no 2027 partition, no DDL, `public_status_history` insert-only, source session read-only | A integration |

## 4. Failure of either database

| Case | |
|---|---|
| source down → 503, breaker opens, then fails in < 0.3 s without connecting; platform untouched | A integration |
| platform down → 503, dry runs still work, `/ready` 503 | A integration |
| source/platform restarting (`CannotConnectNow`, refused, timeout) → 503, not 500 | A `TestRawDriverErrors` · S chaos |
| source stopped under load: `/health`, `/ready`, payload writes stay 100% ok; reads/dry-runs 503 | S chaos |
| platform stopped under load: dry-run stays 100% ok; writes 503 | S chaos |
| a replica killed under load: 0 failed requests | S chaos |
| pool exhaustion → 503 `busy`, not a hang | A integration |
| unexpected exception → 500 without leaking its message | A |
| through PgBouncer (transaction pooling): all 10 tables sync and re-run unchanged; READ ONLY and timeouts follow every transaction; source read-only even for a role that can write; burst of mixed calls has no 5xx but 503 | A `test_pgbouncer` |
| FK child before its registration (flood row without parent): refused by key, lands after the parent; delete of a parent with children refused per key, other keys still deleted | A `test_pgbouncer` |
| failover mid-transaction, disk full, DB with very slow queries (not just down) | **GAP** |

## 5. Concurrency

| Case | |
|---|---|
| same table+scope twice at once on one worker → one 409 | A |
| same scope on two replicas, direct connection (`session` mode) → one 409; real Postgres advisory lock | A integration |
| same scope on two replicas behind PgBouncer (`batch` mode): both finish, every row inserted exactly once, re-run unchanged | A `test_pgbouncer` |
| payload write while a sync/mirror of that scope runs → 409; payload writers coexist | A |
| lock held in an autocommit session (not killed by the 60 s idle-in-transaction timeout) | A integration |
| bulkhead caps concurrent runs/writes per worker, queues then 503 + Retry-After, releases on error | A |
| 24–100 simultaneous callers: queued or refused, none hang, no leaked slots | A · S spike |
| load shedding beyond 25 in flight per worker | A · S ramp |
| 30 concurrent payload writers never exceed the bulkhead | A |
| per-client rate limit, burst and refill; 429 + Retry-After | A |
| **fairness: a noisy client must not starve another** | S fairness: **FAILS in the docker mock** (nginx sees one address), see stress-results |

## 6. Load and endurance

| Case | |
|---|---|
| spike 300 at once, then recovery | S |
| ramp 10→400 callers, breaking point per endpoint | S |
| soak 60 s: drift, leaks, memory | S (60 s only) |
| soak 30–60 min | **GAP** |
| load with real parcel geometry / real data volume (millions of rows) | **GAP** |
| many distinct client addresses | **GAP** |
| load against the real platform | **GAP** (no credentials) |

## 7. Hostile traffic

| Case | |
|---|---|
| 500 wrong tokens / 600 junk requests / 20 MB body / 300 half-open connections | S attack |
| SQL injection through every string and identifier | A (`test_no_row_value_is_ever_inlined`, identifier whitelist) |
| TLS, header smuggling, HTTP/2 abuse | **GAP** (nginx in front, not tested) |

## Adding a case

Unit case → the matching `tests/unit/test_*.py`; real-DB case → `tests/integration/test_mock_db.py`; load/attack/chaos →
a scenario in `scripts/stress_test.py`; user-visible request → `scripts/gen_postman.py` then `python3 scripts/gen_postman.py`.
Update this table in the same change.
