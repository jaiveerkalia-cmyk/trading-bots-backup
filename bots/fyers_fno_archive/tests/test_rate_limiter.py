"""Offline unit tests for Step 4: 3-tier rate limiter, 429/3-strike guard, blackout, PAUSE, and disk safety."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import heapq
import logging
from pathlib import Path
from types import SimpleNamespace
from typing import Callable, Optional

import pytest

from src.config import AppConfig
from src.rate_limiter import (
    BYTES_PER_GIB,
    DailyQuotaExhaustedError,
    DiskSpaceLowError,
    PipelinePausedError,
    ThreeTierRateLimiter,
    check_free_disk_gb,
)
from src.state_db import StateDB

IST_TZ = timezone(timedelta(hours=5, minutes=30))


class FakeClock:
    """Deterministic virtual monotonic + IST wall clock supporting concurrent sleepers."""

    def __init__(self, wall_ist: datetime, monotonic_start: float = 1000.0) -> None:
        self.mono = monotonic_start
        self.wall = wall_ist.timestamp()
        self.sleeps: list[float] = []
        self.on_sleep: Optional[Callable[[float], None]] = None
        self._waiters: list[tuple[float, int, asyncio.Future[None]]] = []
        self._seq = 0
        self._tick_scheduled = False

    def monotonic(self) -> float:
        return self.mono

    def wall_time(self) -> float:
        return self.wall

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += seconds

    def _tick(self) -> None:
        self._tick_scheduled = False
        while self._waiters and self._waiters[0][2].cancelled():
            heapq.heappop(self._waiters)
        if not self._waiters:
            return
        target = self._waiters[0][0]
        if target > self.mono:
            self.advance(target - self.mono)
        while self._waiters and self._waiters[0][0] <= self.mono + 1e-9:
            _, _, fut = heapq.heappop(self._waiters)
            if not fut.done():
                fut.set_result(None)
        if self._waiters and not self._tick_scheduled:
            self._tick_scheduled = True
            asyncio.get_running_loop().call_soon(self._tick)

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()
        self._seq += 1
        heapq.heappush(self._waiters, (self.mono + max(0.0, float(seconds)), self._seq, fut))
        if not self._tick_scheduled:
            self._tick_scheduled = True
            loop.call_soon(self._tick)
        await fut
        if self.on_sleep is not None:
            self.on_sleep(seconds)


def _make_config(
    tmp_path: Path,
    *,
    rate_limit_per_sec: int = 8,
    rate_limit_per_min: int = 460,
    rate_limit_per_day: int = 485_000,
    cooldown_on_429_sec: int = 65,
    min_free_disk_gb: float = 15.0,
    market_pause_enabled: bool = True,
) -> AppConfig:
    data_root = tmp_path / "data"
    (data_root / "state").mkdir(parents=True, exist_ok=True)
    return AppConfig(
        fyers_client_id="XY12345",
        fyers_app_id="APP1234567-100",
        fyers_secret_key="SECRETKEY",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="1234",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=data_root,
        rate_limit_per_sec=rate_limit_per_sec,
        rate_limit_per_min=rate_limit_per_min,
        rate_limit_per_day=rate_limit_per_day,
        cooldown_on_429_sec=cooldown_on_429_sec,
        min_free_disk_gb=min_free_disk_gb,
        market_pause_enabled=market_pause_enabled,
    )


def _open_db(config: AppConfig) -> StateDB:
    db = StateDB(config.db_path)
    db.init_schema()
    return db


@pytest.mark.asyncio
async def test_per_second_throttling_concurrent_burst(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=8, rate_limit_per_min=460, rate_limit_per_day=1000)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    acquired_at: list[float] = []

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )

        async def worker() -> None:
            await limiter.acquire()
            acquired_at.append(clock.monotonic())

        await asyncio.gather(*(worker() for _ in range(20)))

    assert len(acquired_at) == 20
    expected = [1000.0 + i * 0.125 for i in range(20)]
    assert acquired_at == pytest.approx(expected)
    gaps = [acquired_at[i] - acquired_at[i - 1] for i in range(1, len(acquired_at))]
    assert all(gap >= 0.125 - 1e-9 for gap in gaps)


@pytest.mark.asyncio
async def test_per_second_partial_window_boundary(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=4, rate_limit_per_min=100)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ), monotonic_start=-10.0)

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        # Sequential calls respect 0.25s min_interval at 4/s (zero bursts)
        for _ in range(4):
            await limiter.acquire()
        assert clock.sleeps == pytest.approx([0.25, 0.25, 0.25])
        assert clock.monotonic() == pytest.approx(-9.25)

        # Advancing 0.2s still requires 0.05s to reach next 0.25s slot
        clock.advance(0.2)
        await limiter.acquire()
        assert clock.sleeps[-1] == pytest.approx(0.05)
        assert clock.monotonic() == pytest.approx(-9.0)


@pytest.mark.asyncio
async def test_per_minute_throttling_enforced_over_sliding_60s(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=8, rate_limit_per_min=10, rate_limit_per_day=100)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    acquired_at: list[float] = []

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )

        async def worker() -> None:
            await limiter.acquire()
            acquired_at.append(clock.monotonic())

        await asyncio.gather(*(worker() for _ in range(12)))

    # First 10 smoothly spaced by 0.125s [1000.0..1001.125]; 11th & 12th wait for 60s window expiry then space by 0.125s
    expected = [1000.0 + i * 0.125 for i in range(10)] + [1060.0, 1060.125]
    assert acquired_at == pytest.approx(expected)


@pytest.mark.asyncio
async def test_daily_quota_persists_across_restarts_and_flush_is_idempotent(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=8, rate_limit_per_min=100, rate_limit_per_day=5)
    clock = FakeClock(datetime(2026, 5, 4, 21, 0, 0, tzinfo=IST_TZ))

    with _open_db(cfg) as db:
        limiter1 = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
            flush_interval=4,
        )
        for _ in range(3):
            await limiter1.acquire()
        assert limiter1.daily_requests_used == 3
        assert db.get_daily_requests("2026-05-04") == 0

        limiter1.flush_daily_counter()
        limiter1.flush_daily_counter()
        assert db.get_daily_requests("2026-05-04") == 3

        # Restart with a new ThreeTierRateLimiter pointing at the same StateDB
        limiter2 = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        assert limiter2.daily_requests_used == 3
        await limiter2.acquire()
        await limiter2.acquire()
        assert limiter2.daily_requests_used == 5
        assert db.get_daily_requests("2026-05-04") == 5

        with pytest.raises(DailyQuotaExhaustedError, match="5/5"):
            await limiter2.acquire()

        assert limiter2.daily_requests_used == 5
        assert db.get_daily_requests("2026-05-04") == 5


@pytest.mark.asyncio
async def test_ist_midnight_rollover_resets_daily_quota_and_strikes(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=8, rate_limit_per_min=100, rate_limit_per_day=3)
    clock = FakeClock(datetime(2026, 5, 4, 23, 59, 58, tzinfo=IST_TZ))

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        for _ in range(3):
            await limiter.acquire()
        await limiter.trigger_cooldown(seconds=1.0)
        assert limiter.daily_rate_limit_hits == 1

        with pytest.raises(DailyQuotaExhaustedError):
            await limiter.acquire()

        # Cross 00:00 IST -> 2026-05-05 00:00:01 IST
        clock.advance(3.0)
        assert limiter.current_ist_date == "2026-05-05"
        assert limiter.daily_requests_used == 0
        assert limiter.daily_rate_limit_hits == 0

        await limiter.acquire()
        await limiter.acquire()
        assert db.get_daily_metrics("2026-05-04") == (3, 1)
        assert db.get_daily_metrics("2026-05-05") == (2, 0)


@pytest.mark.asyncio
async def test_global_429_cooldown_blocks_concurrent_coroutines(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=8, rate_limit_per_min=100, cooldown_on_429_sec=65)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    acquired_at: list[float] = []

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        await limiter.trigger_cooldown()
        assert limiter.cooldown_remaining_sec == pytest.approx(65.0)
        assert limiter.daily_rate_limit_hits == 1

        async def worker() -> None:
            await limiter.acquire()
            acquired_at.append(clock.monotonic())

        await asyncio.gather(*(worker() for _ in range(5)))

    assert acquired_at == pytest.approx([1065.0 + i * 0.125 for i in range(5)])


@pytest.mark.asyncio
async def test_cooldown_triggered_during_per_sec_sleep_is_enforced_before_permit(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=2, rate_limit_per_min=100, cooldown_on_429_sec=65)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        await limiter.acquire()
        await limiter.acquire()

        triggered = False

        async def intercept_sleep(seconds: float) -> None:
            nonlocal triggered
            clock.sleeps.append(seconds)
            clock.advance(seconds)
            if not triggered:
                triggered = True
                await limiter.trigger_cooldown(65.0)
            await asyncio.sleep(0)

        limiter._sleep_fn = intercept_sleep
        await limiter.acquire()

    assert clock.sleeps == pytest.approx([0.5, 0.5, 65.0])
    assert clock.monotonic() == pytest.approx(1066.0)


@pytest.mark.asyncio
async def test_three_strike_429_guard_writes_pause_and_halts_before_fourth(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = _make_config(tmp_path, cooldown_on_429_sec=65)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))

    with _open_db(cfg) as db, caplog.at_level(logging.WARNING):
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        await limiter.trigger_cooldown(5.0)
        clock.advance(5.0)
        await limiter.trigger_cooldown(5.0)
        assert limiter.daily_rate_limit_hits == 2
        assert limiter.pause_file_reason() is None

        # 3rd distinct wave trips guard cleanly at 3, writes PAUSE, and raises immediately
        clock.advance(5.0)
        with pytest.raises(PipelinePausedError, match="3-strike"):
            await limiter.trigger_cooldown(5.0)
        assert limiter.daily_rate_limit_hits == 3
        reason = limiter.pause_file_reason()
        assert reason is not None
        assert "3 429 hit(s)" in reason
        assert any(r.levelno == logging.CRITICAL for r in caplog.records)

        with pytest.raises(PipelinePausedError, match="3-strike"):
            await limiter.acquire()


@pytest.mark.asyncio
async def test_smooth_pacing_startup_and_post_cooldown_wakeup_zero_burst(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=8, rate_limit_per_min=100, cooldown_on_429_sec=65)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )

        # 1. Cold startup with 10 concurrent coroutines -> exact 0.125s spacing
        startup_times: list[float] = []

        async def startup_worker() -> None:
            await limiter.acquire()
            startup_times.append(clock.monotonic())

        await asyncio.gather(*(startup_worker() for _ in range(10)))
        assert startup_times == pytest.approx([1000.0 + i * 0.125 for i in range(10)])
        assert all(
            (startup_times[i] - startup_times[i - 1]) >= (1.0 / 8.0) - 1e-9
            for i in range(1, len(startup_times))
        )

        # 2. Trigger 65s cooldown then launch 10 concurrent coroutines -> zero thundering herd on wakeup
        await limiter.trigger_cooldown(65.0)
        cooldown_base = clock.monotonic() + 65.0
        wakeup_times: list[float] = []

        async def wakeup_worker() -> None:
            await limiter.acquire()
            wakeup_times.append(clock.monotonic())

        await asyncio.gather(*(wakeup_worker() for _ in range(10)))
        assert wakeup_times == pytest.approx([cooldown_base + i * 0.125 for i in range(10)])
        assert all(
            (wakeup_times[i] - wakeup_times[i - 1]) >= (1.0 / 8.0) - 1e-9
            for i in range(1, len(wakeup_times))
        )


@pytest.mark.asyncio
async def test_post_sleep_recheck_aborts_reserved_slot_on_pause_or_cooldown(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=2, rate_limit_per_min=100, cooldown_on_429_sec=65)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        # Case A: Coroutine sleeps for its slot, another triggers cooldown -> must wait full cooldown before firing
        await limiter.acquire()  # takes 1000.0, _next_slot = 1000.5
        permit_at: list[float] = []

        async def sleeper_then_fire() -> None:
            await limiter.acquire()
            permit_at.append(clock.monotonic())

        async def trigger_during_slot_sleep() -> None:
            await clock.sleep(0.1)  # 1000.1: sleeper already reserved 1000.5 and is sleeping
            await limiter.trigger_cooldown(65.0)  # cooldown until 1065.1

        await asyncio.gather(sleeper_then_fire(), trigger_during_slot_sleep())
        assert permit_at == pytest.approx([1065.1])

        # Case B: Coroutine sleeps for its slot, another writes PAUSE -> must raise PipelinePausedError without firing
        count_before = limiter.daily_requests_used

        async def sleeper_then_pause() -> None:
            await limiter.acquire()

        async def pause_during_slot_sleep() -> None:
            await clock.sleep(0.1)
            limiter.write_pause_file("Emergency halt")

        results = await asyncio.gather(
            sleeper_then_pause(),
            pause_during_slot_sleep(),
            return_exceptions=True,
        )
        assert isinstance(results[0], PipelinePausedError)
        assert limiter.daily_requests_used == count_before


@pytest.mark.asyncio
async def test_cooldown_coalescing_concurrent_waves_and_clean_three_strike_cap(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, cooldown_on_429_sec=65)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )

        # Wave 1: 4 concurrent trigger_cooldown() calls in same wave -> daily_rate_limit_hits == 1 (not 4)
        await asyncio.gather(*(limiter.trigger_cooldown(65.0) for _ in range(4)))
        assert limiter.daily_rate_limit_hits == 1
        assert db.get_daily_metrics("2026-05-04") == (0, 1)
        assert limiter.pause_file_reason() is None

        # Wave 2 (after cooldown expires): 4 more concurrent calls -> hits == 2
        clock.advance(65.0)
        await asyncio.gather(*(limiter.trigger_cooldown(65.0) for _ in range(4)))
        assert limiter.daily_rate_limit_hits == 2
        assert db.get_daily_metrics("2026-05-04") == (0, 2)
        assert limiter.pause_file_reason() is None

        # Wave 3: 4 concurrent calls -> first trips 3/3 + writes PAUSE cleanly at 3; others raise PipelinePausedError
        # without incrementing to 4 or overwriting PAUSE
        clock.advance(65.0)
        outcomes = await asyncio.gather(
            *(limiter.trigger_cooldown(65.0) for _ in range(4)),
            return_exceptions=True,
        )
        assert all(isinstance(exc, PipelinePausedError) for exc in outcomes)
        assert limiter.daily_rate_limit_hits == 3
        assert db.get_daily_metrics("2026-05-04") == (0, 3)
        pause_text = limiter.pause_file_reason()
        assert pause_text is not None
        assert "3 429 hit(s)" in pause_text
        assert "4 429 hit(s)" not in pause_text


def test_market_hours_blackout_boundaries_and_toggle(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, market_pause_enabled=True)
    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(cfg, db)

        # Monday 2026-05-04 boundaries: 08:49 (open), 08:50 (closed), 16:09 (closed), 16:10 (open)
        mon_0849 = datetime(2026, 5, 4, 8, 49, 59, tzinfo=IST_TZ)
        mon_0850 = datetime(2026, 5, 4, 8, 50, 0, tzinfo=IST_TZ)
        fri_1609 = datetime(2026, 5, 8, 16, 9, 0, tzinfo=IST_TZ)
        fri_1610 = datetime(2026, 5, 8, 16, 10, 0, tzinfo=IST_TZ)
        sat_1200 = datetime(2026, 5, 9, 12, 0, 0, tzinfo=IST_TZ)
        sun_1500 = datetime(2026, 5, 10, 15, 0, 0, tzinfo=IST_TZ)
        utc_0320_mon = datetime(2026, 5, 4, 3, 20, 0, tzinfo=timezone.utc)  # 08:50 IST

        assert limiter.is_market_blackout_now(mon_0849) is False
        assert limiter.seconds_until_window_open(mon_0849) == 0.0

        assert limiter.is_market_blackout_now(mon_0850) is True
        assert limiter.seconds_until_window_open(mon_0850) == pytest.approx(7 * 3600 + 20 * 60)

        assert limiter.is_market_blackout_now(fri_1609) is True
        assert limiter.seconds_until_window_open(fri_1609) == pytest.approx(60.0)

        assert limiter.is_market_blackout_now(fri_1610) is False
        assert limiter.seconds_until_window_open(fri_1610) == 0.0

        assert limiter.is_market_blackout_now(sat_1200) is False
        assert limiter.seconds_until_window_open(sat_1200) == 0.0
        assert limiter.is_market_blackout_now(sun_1500) is False
        assert limiter.is_market_blackout_now(utc_0320_mon) is True

        # Naive datetime is treated as IST
        assert limiter.is_market_blackout_now(datetime(2026, 5, 4, 12, 0, 0)) is True

    # Toggle blackout off
    cfg_disabled = _make_config(tmp_path, market_pause_enabled=False)
    with _open_db(cfg_disabled) as db2:
        limiter_disabled = ThreeTierRateLimiter(cfg_disabled, db2)
        assert limiter_disabled.is_market_blackout_now(datetime(2026, 5, 4, 12, 0, 0, tzinfo=IST_TZ)) is False
        assert limiter_disabled.seconds_until_window_open(datetime(2026, 5, 4, 12, 0, 0, tzinfo=IST_TZ)) == 0.0


def test_proactive_auth_window_boundaries(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(cfg, db)
        assert limiter.is_auth_window_now(datetime(2026, 5, 4, 6, 31, 59, tzinfo=IST_TZ)) is False
        assert limiter.seconds_until_auth_window_ends(datetime(2026, 5, 4, 6, 31, 59, tzinfo=IST_TZ)) == 0.0

        t_start = datetime(2026, 5, 4, 6, 32, 0, tzinfo=IST_TZ)
        t_end_minus_1 = datetime(2026, 5, 10, 6, 36, 59, tzinfo=IST_TZ)  # Sunday included
        t_end = datetime(2026, 5, 4, 6, 37, 0, tzinfo=IST_TZ)

        assert limiter.is_auth_window_now(t_start) is True
        assert limiter.seconds_until_auth_window_ends(t_start) == pytest.approx(300.0)
        assert limiter.is_auth_window_now(t_end_minus_1) is True
        assert limiter.seconds_until_auth_window_ends(t_end_minus_1) == pytest.approx(1.0)
        assert limiter.is_auth_window_now(t_end) is False
        assert limiter.seconds_until_auth_window_ends(t_end) == 0.0


@pytest.mark.asyncio
async def test_pause_file_creation_touch_detection_and_removal(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        assert limiter.pause_file_reason() is None

        # Empty touch file must still register as active pause
        cfg.pause_file_path.write_text("", encoding="utf-8")
        assert limiter.pause_file_reason() == "Manual pause (PAUSE file present)"
        with pytest.raises(PipelinePausedError):
            await limiter.acquire()

        # Write explicit reason and verify atomic replacement
        limiter.write_pause_file("Budget Day special trading session")
        assert limiter.pause_file_reason() == "Budget Day special trading session"
        with pytest.raises(PipelinePausedError, match="Budget Day"):
            await limiter.acquire()

        # Removal immediately allows acquire again
        assert limiter.clear_pause_file() is True
        assert limiter.clear_pause_file() is False
        assert limiter.pause_file_reason() is None
        await limiter.acquire()
        assert limiter.daily_requests_used == 1


@pytest.mark.asyncio
async def test_disk_safety_circuit_breaker_writes_pause_and_raises(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = _make_config(tmp_path, min_free_disk_gb=15.0)
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    fake_free_gib = 20.0

    def fake_disk_usage(_path: Path) -> SimpleNamespace:
        free_bytes = int(fake_free_gib * BYTES_PER_GIB)
        return SimpleNamespace(total=60 * BYTES_PER_GIB, used=0, free=free_bytes)

    with _open_db(cfg) as db, caplog.at_level(logging.CRITICAL):
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
            disk_usage_fn=fake_disk_usage,
        )
        assert limiter.check_disk_space() == pytest.approx(20.0)
        assert limiter.pause_file_reason() is None

        fake_free_gib = 15.0
        assert limiter.check_disk_space() == pytest.approx(15.0)
        assert limiter.pause_file_reason() is None

        fake_free_gib = 14.9
        with pytest.raises(DiskSpaceLowError) as exc_info:
            limiter.check_disk_space()

        assert isinstance(exc_info.value, PipelinePausedError)
        reason = limiter.pause_file_reason()
        assert reason is not None
        assert "14.90 GB" in reason
        assert "15.00 GB" in reason
        assert any(r.levelno == logging.CRITICAL for r in caplog.records)

        with pytest.raises(PipelinePausedError):
            await limiter.acquire()

    # Real path resolution fallback on nonexistent nested child stays offline in tmp_path
    nested = tmp_path / "does" / "not" / "exist"
    assert check_free_disk_gb(nested) > 0.0


@pytest.mark.asyncio
async def test_parameter_validation(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    with _open_db(cfg) as db:
        with pytest.raises(ValueError, match="max_daily_rate_limit_hits"):
            ThreeTierRateLimiter(cfg, db, max_daily_rate_limit_hits=0)
        with pytest.raises(ValueError, match="flush_interval"):
            ThreeTierRateLimiter(cfg, db, flush_interval=0)

        limiter = ThreeTierRateLimiter(cfg, db)
        with pytest.raises(ValueError, match="cooldown seconds"):
            await limiter.trigger_cooldown(-1.0)


@pytest.mark.asyncio
async def test_midnight_ist_rollover_resets_235959_strikes_and_stats_cleanly(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, rate_limit_per_sec=4, rate_limit_per_min=100, rate_limit_per_day=100)
    clock = FakeClock(datetime(2026, 12, 22, 23, 59, 59, tzinfo=IST_TZ))

    with _open_db(cfg) as db:
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        await limiter.acquire()
        await limiter.trigger_cooldown(0.5)
        clock.advance(0.5)
        await limiter.trigger_cooldown(0.5)
        clock.advance(0.5)

        assert limiter.current_ist_date == "2026-12-23"  # Advanced 1.0s past 23:59:59 -> 00:00:00!
        # Re-seed with explicit 23:59:57 so 2 strikes remain on 2026-12-22 before midnight crosses.

    cfg2 = _make_config(tmp_path / "strict_roll", rate_limit_per_sec=4, rate_limit_per_min=100, rate_limit_per_day=100)
    clock2 = FakeClock(datetime(2026, 12, 22, 23, 59, 56, tzinfo=IST_TZ))
    with _open_db(cfg2) as db2:
        lim = ThreeTierRateLimiter(
            cfg2,
            db2,
            monotonic_fn=clock2.monotonic,
            now_fn=clock2.wall_time,
            sleep_fn=clock2.sleep,
        )
        await lim.acquire()
        await lim.trigger_cooldown(0.5)
        clock2.advance(0.5)
        await lim.trigger_cooldown(0.5)
        clock2.advance(0.5)  # 23:59:57 + 1.0 = 23:59:57/58? wait: acquire() took 0s, trigger_cooldown 0.5+0.5 = 1.0s -> 23:59:57
        assert lim.current_ist_date == "2026-12-22"
        assert lim.daily_requests_used == 1
        assert lim.daily_rate_limit_hits == 2

        # Cross 23:59:59 -> 00:00:01 IST (advance 4s)
        clock2.advance(4.0)
        stats_after = lim.get_rate_stats()
        assert stats_after["ist_date"] == "2026-12-23"
        assert stats_after["daily_used"] == 0
        assert stats_after["hits_429"] == 0
        assert lim.daily_rate_limit_hits == 0
        await lim.acquire()
        assert db2.get_daily_metrics("2026-12-22") == (1, 2)
        assert db2.get_daily_metrics("2026-12-23") == (1, 0)


def test_record_rate_limit_strike_once_no_cooldown_and_pause_at_cap(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    clock = FakeClock(datetime(2026, 12, 24, 2, 41, 0, tzinfo=IST_TZ))
    with _open_db(cfg) as db:
        lim = ThreeTierRateLimiter(
            cfg,
            db,
            monotonic_fn=clock.monotonic,
            now_fn=clock.wall_time,
            sleep_fn=clock.sleep,
            max_daily_rate_limit_hits=3,
        )
        assert lim.record_rate_limit_strike_once(reason="Standard plan minute limit") == 1
        assert lim.cooldown_remaining_sec == 0.0
        assert lim.pause_file_reason() is None

        assert lim.record_rate_limit_strike_once(reason="Second strike") == 2
        with pytest.raises(PipelinePausedError, match="3-strike"):
            lim.record_rate_limit_strike_once(reason="Third strike")
        assert lim.daily_rate_limit_hits == 3
        assert lim.pause_file_reason() is not None
