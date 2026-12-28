"""Wiring: builds the engines, breakers, bulkheads and the service once per process."""
from __future__ import annotations

from dataclasses import dataclass

from app.common.errors import PlatformUnavailable, SourceUnavailable
from app.core.config import Settings
from app.core.db import make_platform_engine, make_source_engine
from app.core.resilience import Bulkhead, CircuitBreaker, RateLimiter
from app.pipeline.platform_writer import PlatformWriter
from app.pipeline.source_reader import SourceReader
from app.services.ingest_service import IngestService


@dataclass
class Context:
    settings: Settings
    service: IngestService
    reader: SourceReader
    writer: PlatformWriter
    source_breaker: CircuitBreaker
    platform_breaker: CircuitBreaker
    run_slots: Bulkhead
    payload_slots: Bulkhead
    limiter: RateLimiter
    source_engine: object | None = None
    platform_engine: object | None = None

    async def dispose(self) -> None:
        for e in (self.source_engine, self.platform_engine):
            if e is not None:
                await e.dispose()


def build_context(settings: Settings) -> Context:
    src_engine, plat_engine = make_source_engine(settings), make_platform_engine(settings)
    sb = CircuitBreaker("source", threshold=settings.breaker_failure_threshold, reset_seconds=settings.breaker_reset_seconds,
                        error_cls=SourceUnavailable)
    pb = CircuitBreaker("platform", threshold=settings.breaker_failure_threshold, reset_seconds=settings.breaker_reset_seconds,
                        error_cls=PlatformUnavailable)
    reader, writer = SourceReader(src_engine, settings, sb), PlatformWriter(plat_engine, settings, pb)
    runs = Bulkhead("sync_runs", settings.max_concurrent_runs, settings.bulkhead_wait_seconds)
    payload = Bulkhead("payload_writes", settings.max_concurrent_payload_writes, settings.bulkhead_wait_seconds)
    return Context(settings=settings, service=IngestService(settings, reader, writer, runs, payload), reader=reader,
                   writer=writer, source_breaker=sb, platform_breaker=pb, run_slots=runs, payload_slots=payload,
                   limiter=RateLimiter(settings.rate_limit_per_second, settings.rate_limit_burst),
                   source_engine=src_engine, platform_engine=plat_engine)
