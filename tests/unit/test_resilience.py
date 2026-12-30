from __future__ import annotations

import asyncio

import asyncpg
import pytest

from app.common.errors import Busy, PlatformUnavailable, RateLimited, SourceUnavailable
from app.core.gate import db_write_allowed, require_write_allowed
from app.common.errors import WriteDisabled
from app.core.resilience import Bulkhead, CircuitBreaker, RateLimiter


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def breaker(clock, threshold=3, reset=30.0, err=SourceUnavailable):
    return CircuitBreaker("source", threshold=threshold, reset_seconds=reset, error_cls=err, clock=clock)


class TestBreaker:
    def test_opens_after_threshold_and_fails_fast(self):
        c = Clock()
        b = breaker(c)
        for _ in range(2):
            b.before_call()
            b.record_failure()
        assert b.state == "closed"
        b.before_call()
        b.record_failure()
        assert b.state == "open"
        with pytest.raises(SourceUnavailable) as e:
            b.before_call()
        assert e.value.headers["Retry-After"]

    def test_success_resets_the_count(self):
        b = breaker(Clock())
        b.record_failure(); b.record_failure(); b.record_success(); b.record_failure(); b.record_failure()
        assert b.state == "closed"

    def test_half_open_allows_exactly_one_trial(self):
        c = Clock()
        b = breaker(c)
        for _ in range(3):
            b.record_failure()
        c.t += 31
        assert b.state == "half-open"
        b.before_call()                      # the trial
        with pytest.raises(SourceUnavailable):
            b.before_call()                  # everyone else still fails fast
        b.record_success()
        assert b.state == "closed"
        b.before_call()

    def test_failed_trial_reopens(self):
        c = Clock()
        b = breaker(c)
        for _ in range(3):
            b.record_failure()
        c.t += 31
        b.before_call()
        b.record_failure()
        assert b.state == "open"
        c.t += 29
        assert b.state == "open"

    def test_cancelled_trial_does_not_wedge_the_breaker(self):
        c = Clock()
        b = breaker(c)
        for _ in range(3):
            b.record_failure()
        c.t += 31
        b.before_call()
        b.cancel_trial()
        b.before_call()                      # a new trial is allowed

    def test_error_class_is_configurable(self):
        b = breaker(Clock(), threshold=1, err=PlatformUnavailable)
        b.record_failure()
        with pytest.raises(PlatformUnavailable):
            b.before_call()


class TestBulkhead:
    async def test_limits_concurrency_and_refuses_after_wait(self):
        bh = Bulkhead("t", 2, wait_seconds=0.05)
        gate = asyncio.Event()
        peak = 0

        async def hold():
            nonlocal peak
            async with bh.slot():
                peak = max(peak, bh.in_flight)
                await gate.wait()

        a, b = asyncio.create_task(hold()), asyncio.create_task(hold())
        await asyncio.sleep(0.01)
        with pytest.raises(Busy) as e:
            async with bh.slot():
                pass
        assert e.value.headers["Retry-After"] and bh.waiting == 0
        gate.set()
        await asyncio.gather(a, b)
        assert peak == 2 and bh.in_flight == 0

    async def test_queues_a_burst_within_the_wait_budget(self):
        bh = Bulkhead("t", 1, wait_seconds=1.0)
        done = []

        async def job(i):
            async with bh.slot():
                await asyncio.sleep(0.01)
                done.append(i)

        await asyncio.gather(*(job(i) for i in range(5)))
        assert sorted(done) == list(range(5))

    async def test_slot_released_when_the_body_raises(self):
        bh = Bulkhead("t", 1, wait_seconds=0.05)
        with pytest.raises(RuntimeError):
            async with bh.slot():
                raise RuntimeError
        async with bh.slot():
            pass


class TestRateLimiter:
    def test_burst_then_refuse_then_refill(self):
        c = Clock()
        rl = RateLimiter(rate_per_second=2, burst=3, clock=c)
        for _ in range(3):
            rl.check("a")
        with pytest.raises(RateLimited) as e:
            rl.check("a")
        assert int(e.value.headers["Retry-After"]) >= 1
        c.t += 1.0                           # 2 tokens back
        rl.check("a"); rl.check("a")
        with pytest.raises(RateLimited):
            rl.check("a")

    def test_clients_are_independent(self):
        rl = RateLimiter(1, 1, clock=Clock())
        rl.check("a")
        rl.check("b")
        with pytest.raises(RateLimited):
            rl.check("a")

    def test_disabled_when_rate_is_zero(self):
        rl = RateLimiter(0, 1, clock=Clock())
        for _ in range(100):
            rl.check("a")

    def test_memory_is_bounded(self):
        c = Clock()
        rl = RateLimiter(1, 1, clock=c, max_keys=10)
        for i in range(10):
            rl.check(f"k{i}")
        c.t += 120
        rl.check("new")
        assert len(rl._buckets) <= 2


class TestWriteGate:
    @pytest.mark.parametrize("v", [None, "", "0", "true", "True", "yes", "on", "2", " 1", "1 ", "01"])
    def test_only_exactly_1_opens_the_gate(self, monkeypatch, v):
        if v is None:
            monkeypatch.delenv("ALLOW_DB_WRITE", raising=False)
        else:
            monkeypatch.setenv("ALLOW_DB_WRITE", v)
        assert db_write_allowed() is False
        with pytest.raises(WriteDisabled):
            require_write_allowed()

    def test_one_opens(self, monkeypatch):
        monkeypatch.setenv("ALLOW_DB_WRITE", "1")
        assert db_write_allowed() is True
        require_write_allowed()


class TestRawDriverErrors:
    """asyncpg errors raised at connect time are not wrapped by SQLAlchemy: a restarting database must be a 503, not a 500."""

    @pytest.mark.parametrize("exc", [asyncpg.CannotConnectNowError("starting up"), asyncpg.ConnectionDoesNotExistError("gone"),
                                     ConnectionRefusedError(111, "refused"), asyncio.TimeoutError()])
    async def test_reader_and_writer_convert_them(self, exc):
        from app.core.config import Settings
        from app.pipeline.platform_writer import PlatformWriter
        from app.pipeline.source_reader import SourceReader
        s = Settings(env="test")
        for cls, err in ((SourceReader, SourceUnavailable), (PlatformWriter, PlatformUnavailable)):
            br = CircuitBreaker("x", threshold=2, reset_seconds=30, error_cls=err)
            obj = cls(None, s, br)

            async def boom():
                raise exc
            with pytest.raises(err):
                await obj._call(boom)
            with pytest.raises(err):
                await obj._call(boom)
            assert br.state == "open"            # and repeated failures open the breaker


class TestBatchLockMode:
    """PgBouncer-safe mode: exclusion inside one process, cross-replica safety comes from a lock per write batch in the DB."""

    def writer(self):
        from app.core.config import Settings
        from app.pipeline.platform_writer import PlatformWriter
        return PlatformWriter(None, Settings(env="test", platform_lock_mode="batch"),
                              CircuitBreaker("p", threshold=3, reset_seconds=30, error_cls=PlatformUnavailable))

    async def test_exclusive_run_excludes_everything_for_the_same_scope_only(self):
        from app.common.errors import Conflict
        from app.pipeline.tables import AGRI_REG
        w = self.writer()
        async with w.advisory_lock(AGRI_REG, "2026", "อ่างทอง"):
            for shared in (False, True):
                with pytest.raises(Conflict):
                    async with w.advisory_lock(AGRI_REG, "2026", "อ่างทอง", shared=shared):
                        pass
            async with w.advisory_lock(AGRI_REG, "2026", "ตาก"):        # another scope is independent
                pass
        async with w.advisory_lock(AGRI_REG, "2026", "อ่างทอง"):        # released
            pass

    async def test_shared_holders_coexist_and_block_an_exclusive_run(self):
        from app.common.errors import Conflict
        from app.pipeline.tables import AGRI_REG
        w = self.writer()
        async with w.advisory_lock(AGRI_REG, "2026", "อ่างทอง", shared=True), w.advisory_lock(AGRI_REG, "2026", "อ่างทอง", shared=True):
            with pytest.raises(Conflict):
                async with w.advisory_lock(AGRI_REG, "2026", "อ่างทอง"):
                    pass
        assert w._held == {}

    async def test_lock_is_released_when_the_body_raises(self):
        from app.pipeline.tables import AGRI_REG
        w = self.writer()
        with pytest.raises(RuntimeError):
            async with w.advisory_lock(AGRI_REG, "2026", "อ่างทอง"):
                raise RuntimeError
        assert w._held == {}

    async def test_batch_mode_opens_no_database_connection(self):
        from app.pipeline.tables import AGRI_REG
        w = self.writer()                       # engine is None: any connection attempt would blow up
        async with w.advisory_lock(AGRI_REG, "2026", "อ่างทอง"):
            pass
