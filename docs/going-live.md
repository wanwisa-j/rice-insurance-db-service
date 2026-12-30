# Going from the mock to the real platform

The service talks to the platform through one setting, `PLATFORM_DSN` (and `PLATFORM_SCHEMA`). So yes: with a credential it
can be plugged in place of the mock. It must not be plugged in and written to in one step. The order below keeps every step
reversible until the last one.

**The credential never goes in git, in a chat, in an issue, or in `.env.example`.** Put it in the environment of the
container (secret manager / compose `env_file` that is git-ignored). If one is ever pasted somewhere it should not be, ask
the platform team to rotate it.

## Before touching anything

Ask the platform owner the questions in [open-questions.md](open-questions.md); the ones that block a real write are:
schema/table names (#1), the role and PgBouncer mode (#2), `farmer_info` personal data (#3), delete policy (#4).

## Steps

1. **Role.** Ask for a role with `SELECT, INSERT, UPDATE` (and `DELETE` only on the tables where deletes are allowed:
   not `rnr`, not `public_status_history`) on exactly the 10 tables, `USAGE` on the schema, **no `CREATE`**. The service
   never issues DDL.
2. **Connection.** Through PgBouncer in transaction mode is supported (and is what the common database's applications
   use): the service sends no startup parameters, keeps no prepared statements, and applies READ ONLY / timeouts at the start
   of each transaction. `PLATFORM_DSN=postgresql+asyncpg://role:***@host:6432/db`, `PLATFORM_SCHEMA=<their schema>`; same for
   `SOURCE_DSN` (the rice side). Keep `PLATFORM_LOCK_MODE=batch` (default). Use `session` only on a direct connection, where
   it additionally makes a duplicate run on another replica answer 409. Keep `ALLOW_DB_WRITE` **unset or 0**.
   The source role (`common_api`) can write, so read-only-ness comes from the service (`SET TRANSACTION READ ONLY` on every
   source transaction), not from the role: ask for a SELECT-only role anyway if possible.
3. **Preflight (read-only).**
   ```bash
   PLATFORM_DSN='…' PLATFORM_SCHEMA='…' .venv/bin/python scripts/check_platform_schema.py
   ```
   Checks, per table: it exists; every column the service sends exists with a compatible type; a unique index covers exactly
   the conflict key; a partition exists for the current year; the role has the privileges it needs and no more (warns on
   extra `DELETE`); the role cannot `CREATE`. Exit 1 on any error. Different column names or keys → change the `TableSpec`
   in `app/pipeline/tables.py` (the drift test then tells you which DDL copies to update), never loosen the check.
4. **Read-only smoke.** With the gate closed, `GET /api/v1/tables/{t}/compare` for one scope and `POST /sync/{t}` with
   `dry_run=true`. The compare shows both sides' counts; the dry run shows how many rows validation would reject on real data.
   Look at `rejected_samples`: real data will reveal rules that are too strict or too lax (province format, id format, dates).
5. **First write, smallest scope.** One small table, one province, one year, in a window the platform team knows about:
   set `ALLOW_DB_WRITE=1` on **one** replica only, run `POST /sync/drought_plots` (or another small table) with
   `dry_run=false`, then `compare` and ask the platform team to look at the rows. Run it a second time: it must report
   `unchanged`, not `updated`.
6. **Widen gradually**: parents before children (the order in `tables.py`), then more provinces, then the big tables.
   Do not use `mirror` until a few plain upserts have been checked; its guards (20% delete ratio, empty-source refusal) are
   a seat belt, not a plan.
7. **Production settings.** `ENV=production` (a token is then mandatory), a strong `SERVICE_TOKEN`, rate limits left on,
   nginx must see the real client address (see the fairness finding in [stress-results.md](stress-results.md)), replicas ×
   workers × pool sizes budgeted against the platform's `max_connections` (≈ replicas × workers × 8 connections at worst).
8. **Watch** `/metrics`: `ingest_runs_total{status}`, `ingest_rows_total{outcome}`, `circuit_breaker_open`,
   `bulkhead_waiting`, `requests_shed_total`, `http_request_seconds`.

## Rollback

Stop writing: unset `ALLOW_DB_WRITE` (the gate is read on every request, no restart needed) and every write route answers
403 while dry runs and compares keep working. Upserts are idempotent, so a partial run is simply re-run; the platform
rows that were written are ordinary rows (delete them by key through `/delete` or on the platform side).

## What this does not cover

Initial loads of millions of rows (use a COPY-based path, not `/sync`), schema migrations on the platform (owned by the
platform team; this service issues no DDL), and the network layout between the service and the platform.
