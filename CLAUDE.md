# rice-insurance-db-service

Buffer API between the rice-insurance DB (source) and the platform DB (target). FastAPI + SQLAlchemy async + asyncpg.
Status: scaffold on MOCK databases only (local PostGIS containers). No real database is connected.

- **Never** point `PLATFORM_DSN` at a real database or set `ALLOW_DB_WRITE=1` outside the mock stack without the user's
  explicit say-so. The write gate is fail-closed (exactly `"1"`).
- The service issues no DDL. The platform role is DML-only; keep it that way.
- Every table is a `TableSpec` in `app/pipeline/tables.py`; `tests/unit/test_spec_and_sql.py` fails when a spec and the
  DDL in `mock_db/*/01_schema.sql` disagree. Add a table in all three places.
- Rejection reasons and logs carry keys and counts only, never row values (`farmer_info` is personal data).
- The real databases are reached through PgBouncer (transaction pooling): never add startup parameters (other than application_name), prepared statements, or session-scoped state. `SET LOCAL`/`SET TRANSACTION` per transaction only (`core/db.py`). Locks: `PLATFORM_LOCK_MODE=batch` is the default; `session` mode needs a direct connection.
- Province names are the 77 Thai names (`pipeline/provinces.py`); English variants resolve to them.
- `xmax` cannot be `RETURNING`-ed on partitioned tables; do not reintroduce it.
- Run: `make mock-up seed up`, tests: `make test-all` (integration needs the mock DBs; unit tests need nothing).
- Ports: rice DB 55432, platform DB 55433, load balancer 18080 (shared server: do not reuse 5432/5433/8000).
- Docs: `docs/architecture.md`, `docs/load-balancing.md`, `docs/testing.md`, `docs/open-questions.md`.
