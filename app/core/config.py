"""Settings. Every limit that protects the platform is configurable here and has a conservative default."""
from __future__ import annotations

import os
from datetime import date, datetime
from functools import lru_cache
from zoneinfo import ZoneInfo

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

BANGKOK = ZoneInfo("Asia/Bangkok")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    env: str = "local"                      # local | test | production
    service_name: str = "rice-insurance-db-service"
    instance_id: str = Field(default_factory=lambda: os.getenv("HOSTNAME", "local"))

    # --- the two databases ---------------------------------------------------------------------------------
    source_dsn: str = "postgresql+asyncpg://rice_reader:rice_reader_pw@localhost:55432/rice"
    platform_dsn: str = "postgresql+asyncpg://platform_ingest:platform_ingest_pw@localhost:55433/platform"
    source_schema: str = "rice_insurance"
    platform_schema: str = "rice_insurance"

    # --- auth ----------------------------------------------------------------------------------------------
    service_token: str = ""                 # X-Service-Token; REQUIRED when env=production

    # --- request validation --------------------------------------------------------------------------------
    min_year: int = 2020                    # earliest crop year we accept
    max_year_offset: int = 0                # latest accepted year = current year (Asia/Bangkok) + this
    max_body_bytes: int = 5 * 1024 * 1024
    max_payload_rows: int = 1000            # rows per direct upsert/insert/delete call
    max_geom_vertices: int = 100_000
    province_whitelist: bool = True         # province_name must be one of the 77 Thai provinces (English variants are resolved)
    max_reject_ratio: float = 0.20          # a run whose rejected/read ratio exceeds this writes nothing

    # --- protecting the platform --------------------------------------------------------------------------
    sync_batch_size: int = 500              # rows per source page and per platform transaction
    sync_max_batch_size: int = 2000
    sync_default_max_rows: int = 50_000     # rows per run; a run past this returns a cursor to resume from
    sync_hard_max_rows: int = 500_000
    platform_lock_mode: str = "batch"       # batch = PgBouncer-safe (in-process run registry + xact lock per write batch); session = Postgres session advisory lock (direct connection only)
    max_delete_ratio: float = 0.20          # mirror mode refuses to delete more than this share of a scope
    max_concurrent_runs: int = 2            # sync runs per replica; excess waits, then gets 503 + Retry-After
    max_concurrent_payload_writes: int = 3  # direct payload writes per worker (each holds a lock + a write connection)
    bulkhead_wait_seconds: float = 2.0
    max_in_flight_requests: int = 25        # per worker; beyond it a request gets an immediate 503 (0 = off)
    rate_limit_per_second: float = 20.0     # per client, per replica
    rate_limit_burst: int = 40

    # --- DB pools and timeouts -----------------------------------------------------------------------------
    source_pool_size: int = 3
    source_max_overflow: int = 2
    platform_pool_size: int = 5
    platform_max_overflow: int = 3
    pool_timeout_seconds: float = 5.0       # waiting for a pooled connection -> 503 instead of piling up
    connect_timeout_seconds: float = 5.0
    source_statement_timeout_ms: int = 30_000
    platform_statement_timeout_ms: int = 60_000
    platform_lock_timeout_ms: int = 5_000
    write_retries: int = 3                  # deadlock / lock timeout / serialization failure, per batch

    # --- circuit breakers ----------------------------------------------------------------------------------
    breaker_failure_threshold: int = 3
    breaker_reset_seconds: float = 30.0

    # --- helpers -------------------------------------------------------------------------------------------
    @property
    def is_production(self) -> bool:
        return self.env.lower() == "production"

    @property
    def auth_required(self) -> bool:
        """Fail closed: only the explicit dev/test environments may run without a token (a typo like ENV=prod must not open the API)."""
        return self.env.lower() not in ("local", "test")


@lru_cache
def get_settings() -> Settings:
    return Settings()


def today_bangkok() -> date:
    return datetime.now(BANGKOK).date()


def max_allowed_year(settings: Settings, today: date | None = None) -> int:
    return (today or today_bangkok()).year + settings.max_year_offset
