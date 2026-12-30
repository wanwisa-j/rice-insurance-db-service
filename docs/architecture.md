# Architecture

## One request, in order

`POST /api/v1/sync/{table}` — each step can stop the request. Steps 1–4 touch no database.

0. **Body** — nginx caps it (6 MB) and the service caps it at 5 MB (declared or streamed); FastAPI then parses the JSON
   *before* the auth dependency runs, so an unauthenticated caller still costs a parse. nginx `limit_req` is what bounds that.
1. **Auth + rate limit** — `X-Service-Token` (constant-time compare; required for every `ENV` except `local`/`test`),
   token bucket per client. → `401`, `429`
2. **Request shape** — pydantic (`extra=forbid`, strict booleans), year `MIN_YEAR..current year`, province charset,
   mode allowed for this table (no `mirror` for append-only / no-delete tables). → `422`
3. **Write gate** — `dry_run` defaults to true; `dry_run=false` needs `ALLOW_DB_WRITE=1`, otherwise `403`
   (never a silent dry run). A dry run never takes a lock or writes (a mirror preview *reads* platform keys).
4. **Bulkhead** — at most `MAX_CONCURRENT_RUNS` per worker process; wait ≤ 5 s, then `503` + `Retry-After`.
5. **Run exclusion** for `table:year:province` → `409` if held. Direct payload writes take the *shared* form, so they cannot
   interleave with a sync/mirror of that scope. `PLATFORM_LOCK_MODE=batch` (default, PgBouncer-safe): the registry lives in
   the worker, and every write batch also takes a transaction-level advisory lock, so replicas cannot interleave inside
   a batch (a duplicate run on another replica is allowed but harmless: idempotent upserts). `session` mode (direct
   connection only): a session advisory lock on an autocommit connection for the whole run, other replicas get 409.
6. **Read** the source in keyset pages (read-only role, statement timeout, breaker) → **validate every row**
   (`validation.validate_row`, in a worker thread: geometry parsing is CPU-bound) → stop if > 20% rejected.
7. **Write** each valid page as one transaction (`INSERT … ON CONFLICT DO UPDATE … WHERE changed`), retry deadlocks /
   lock timeouts with jitter, replay a refused batch row by row.
8. **Mirror only**: compare the keys *as stored* (normalised) plus the raw keys of rejected rows against the platform,
   refuse on empty source / > 20% deletes, then delete missing keys. Rows that fail validation stay as they were on the
   platform (stale, not deleted). Deleting a `drought_plots` row cascades to its summary/feature rows on the platform;
   the delete ratio counts only the parent rows.
9. Respond with counts (`read, valid, rejected, inserted, updated, unchanged, skipped_existing, refused_by_platform,
   deleted`), up to 20 samples of rejected keys with reasons (never values), `truncated` + `next_cursor` when
   `max_rows` was hit.

## Why these choices

* **A separate service, not a DB link or a pipeline writing directly**: it is the one place where limits, validation and
  the write gate live, and the platform team can reason about one writer with one role.
* **`ON CONFLICT … WHERE changed` instead of delete-and-reload**: idempotent, retry-safe, cheap on re-runs, and it
  never leaves the platform with a half-deleted scope.
* **`RETURNING` keys + a key pre-read instead of `xmax = 0`**: `xmax` is not readable on partitioned tables (found by
  running it against the partitioned platform mock); the platform is partitioned in production too.
* **Per-page transactions, not one transaction per run**: a long transaction would hold locks and bloat; the cost is
  that a run stopped by the reject-ratio guard leaves earlier pages written, which is safe because every write is
  idempotent and the response says so.
* **Source and platform are separate engines with separate breakers**: a sick rice DB fails fast without queueing
  work onto the platform, and a sick platform sheds load without hammering the source.
* **Specs, not per-table code**: a table is a `TableSpec` (columns with kinds/limits, key, scope, append-only,
  deletable, row checks). A drift test keeps specs and DDL in step.

## Mock databases

| | rice (source) | platform (target) |
|---|---|---|
| Role used by the service | `rice_reader`, `default_transaction_read_only=on` | `platform_ingest`: DML only, no DDL, `public_status_history` insert-only |
| Constraints | none (holds ~1% dirty rows on purpose) | CHECKs, FKs (drought children → drought_plots, cascade), list partitions 2020–2026, no default partition |
| Admin (seeding / tests only) | `rice_admin` | `platform_admin` |

Seed data is fabricated (names, `99…` national ids), deterministic (`--seed 42`), and consistent across tables (flood
events match observations, drought cut-offs match plant age).
