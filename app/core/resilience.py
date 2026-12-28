"""Protection primitives: circuit breaker, bulkhead (bounded concurrency with a wait budget), per-client rate limiter.

All three are per process. With N replicas behind the load balancer the effective limits are N times larger; the
cross-replica guard for the one thing that must never run twice (a sync of the same scope) is a Postgres advisory lock
taken on the platform (see platform_writer.advisory_lock).
"""
from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager
from typing import Callable

from app.common.errors import Busy, RateLimited, ServiceError


class CircuitBreaker:
    """closed -> (N consecutive failures) -> open -> (reset_seconds) -> half-open -> one trial call decides.

    While open, calls fail immediately with ``error_cls`` and the protected database is not touched at all, which is
    what keeps a sick source from being hammered and a sick platform from being queued on.
    """

    def __init__(self, name: str, *, threshold: int, reset_seconds: float, error_cls: type[ServiceError],
                 clock: Callable[[], float] = time.monotonic):
        self.name, self.threshold, self.reset_seconds, self.error_cls, self._clock = name, threshold, reset_seconds, error_cls, clock
        self._failures = 0
        self._opened_at: float | None = None
        self._trial_in_flight = False

    @property
    def state(self) -> str:
        if self._opened_at is None:
            return "closed"
        if self._clock() - self._opened_at >= self.reset_seconds:
            return "half-open"
        return "open"

    def before_call(self) -> None:
        st = self.state
        if st == "open":
            retry = max(1, int(self.reset_seconds - (self._clock() - (self._opened_at or 0))))
            raise self.error_cls(f"{self.name} is unavailable (circuit open); retry later", headers={"Retry-After": str(retry)})
        if st == "half-open":
            if self._trial_in_flight:
                raise self.error_cls(f"{self.name} is being probed (circuit half-open); retry shortly", headers={"Retry-After": "1"})
            self._trial_in_flight = True

    def record_success(self) -> None:
        self._failures, self._opened_at, self._trial_in_flight = 0, None, False

    def cancel_trial(self) -> None:
        """The protected call ended for a reason that says nothing about the database's health (bad input, cancel)."""
        self._trial_in_flight = False

    def record_failure(self) -> None:
        self._trial_in_flight = False
        self._failures += 1
        if self._failures >= self.threshold or self._opened_at is not None:
            self._opened_at = self._clock()

    def snapshot(self) -> dict:
        return {"state": self.state, "consecutive_failures": self._failures}


class Bulkhead:
    """At most ``limit`` holders; a caller that cannot get in within ``wait_seconds`` gets 503 + Retry-After.

    Queueing a little absorbs bursts; refusing after that keeps latency bounded instead of letting a stampede of
    requests pile up on the database.
    """

    def __init__(self, name: str, limit: int, wait_seconds: float):
        self.name, self.limit, self.wait_seconds = name, limit, wait_seconds
        self._sem = asyncio.Semaphore(limit)
        self.in_flight = 0
        self.waiting = 0

    @asynccontextmanager
    async def slot(self):
        self.waiting += 1
        try:
            await asyncio.wait_for(self._sem.acquire(), timeout=self.wait_seconds)
        except asyncio.TimeoutError:
            raise Busy(f"{self.name}: all {self.limit} slots are busy", headers={"Retry-After": "2"}) from None
        finally:
            self.waiting -= 1
        self.in_flight += 1
        try:
            yield
        finally:
            self.in_flight -= 1
            self._sem.release()


class RateLimiter:
    """Token bucket per client key. Memory is bounded: idle buckets are dropped once the table gets large."""

    def __init__(self, rate_per_second: float, burst: int, clock: Callable[[], float] = time.monotonic, max_keys: int = 10_000):
        self.rate, self.burst, self._clock, self.max_keys = rate_per_second, burst, clock, max_keys
        self._buckets: dict[str, tuple[float, float]] = {}

    def check(self, key: str) -> None:
        if self.rate <= 0:
            return
        now = self._clock()
        tokens, last = self._buckets.get(key, (float(self.burst), now))
        tokens = min(float(self.burst), tokens + (now - last) * self.rate)
        if tokens < 1.0:
            wait = (1.0 - tokens) / self.rate
            self._buckets[key] = (tokens, now)
            raise RateLimited("too many requests", headers={"Retry-After": str(max(1, int(wait + 0.999)))})
        self._buckets[key] = (tokens - 1.0, now)
        if len(self._buckets) > self.max_keys:
            cutoff = now - 60
            self._buckets = {k: v for k, v in self._buckets.items() if v[1] >= cutoff}
