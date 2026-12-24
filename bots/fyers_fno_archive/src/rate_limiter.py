"""Step 4: Three-tier async rate limiter, 429/3-strike guard, blackout, PAUSE, and disk safety."""

from __future__ import annotations

import asyncio
from collections import deque
from datetime import datetime, time as dt_time, timedelta, timezone
import inspect
import logging
import os
from pathlib import Path
import shutil
import threading
import time
from typing import Any, Awaitable, Callable, Optional

from src.config import AppConfig, format_memory_usage
from src.state_db import StateDB

try:
    from zoneinfo import ZoneInfo

    _IST_TZ: Any = ZoneInfo("Asia/Kolkata")
except Exception:  # pragma: no cover - fallback when OS/PyPI tzdata is unavailable
    _IST_TZ = timezone(timedelta(hours=5, minutes=30))

logger = logging.getLogger(__name__)

BYTES_PER_GIB = 1024**3
DEFAULT_MAX_DAILY_RATE_LIMIT_HITS = 3
_FLOAT_EPS = 1e-6


class DailyQuotaExhaustedError(RuntimeError):
    """Raised when the configured IST daily request ceiling has been reached."""


class PipelinePausedError(RuntimeError):
    """Raised when execution is halted via PAUSE file or safety circuit breaker."""


class DiskSpaceLowError(PipelinePausedError):
    """Raised when free disk space drops below MIN_FREE_DISK_GB."""


DiskQuotaError = DiskSpaceLowError


def check_free_disk_gb(
    path: Path,
    *,
    disk_usage_fn: Optional[Callable[[Any], Any]] = None,
) -> float:
    """Return free disk space in GiB for ``path`` using ``disk_usage_fn`` or ``shutil.disk_usage``."""
    target = Path(path)
    if disk_usage_fn is None:
        while not target.exists() and target.parent != target:
            target = target.parent
        usage = shutil.disk_usage(target)
    else:
        usage = disk_usage_fn(target)
    free_bytes = usage.free if hasattr(usage, "free") else usage[2]
    return float(free_bytes) / float(BYTES_PER_GIB)


def _to_ist(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=_IST_TZ)
    return dt.astimezone(_IST_TZ)


def _time_in_window(current: dt_time, start: dt_time, end: dt_time) -> bool:
    if start == end:
        return False
    if start < end:
        return start <= current < end
    return current >= start or current < end


def _fsync_dir(directory: Path) -> None:
    if os.name == "nt":
        return
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class ThreeTierRateLimiter:
    """Enforces per-second, per-minute, and daily IST rate limits plus host-safety guards."""

    def __init__(
        self,
        config: AppConfig,
        db: StateDB,
        *,
        monotonic_fn: Optional[Callable[[], float]] = None,
        now_fn: Optional[Callable[[], float]] = None,
        sleep_fn: Optional[Callable[[float], Awaitable[None]]] = None,
        disk_usage_fn: Optional[Callable[[Any], Any]] = None,
        max_daily_rate_limit_hits: int = DEFAULT_MAX_DAILY_RATE_LIMIT_HITS,
        flush_interval: int = 1,
    ) -> None:
        if max_daily_rate_limit_hits < 1:
            raise ValueError(
                f"max_daily_rate_limit_hits must be >= 1, got {max_daily_rate_limit_hits}"
            )
        if flush_interval < 1:
            raise ValueError(f"flush_interval must be >= 1, got {flush_interval}")

        self._config = config
        self._db = db
        self._monotonic_fn = monotonic_fn
        self._now_fn = now_fn
        self._sleep_fn = sleep_fn
        self._disk_usage_fn = disk_usage_fn
        self._max_daily_rate_limit_hits = int(max_daily_rate_limit_hits)
        self._flush_interval = int(flush_interval)

        self._acquire_lock: Optional[asyncio.Lock] = None
        self._state_lock = threading.RLock()
        self._lock = self._state_lock

        self._sec_window: deque[float] = deque()
        self._min_window: deque[float] = deque()
        self._cooldown_until: Optional[float] = None
        self._last_cooldown_log_mono: Optional[float] = None
        self._next_slot: Optional[float] = None
        self._last_permit_mono: Optional[float] = None

        self._current_ist_date: str = self.now_ist().date().isoformat()
        persisted_count, persisted_hits = self._db.get_daily_metrics(self._current_ist_date)
        self._daily_count: int = persisted_count
        self._daily_rate_limit_hits: int = persisted_hits
        self._pending_daily_requests: int = 0

    def _get_lock(self) -> asyncio.Lock:
        if self._acquire_lock is None:
            self._acquire_lock = asyncio.Lock()
        return self._acquire_lock

    def _monotonic(self) -> float:
        return self._monotonic_fn() if self._monotonic_fn is not None else time.monotonic()

    def _wall_time(self) -> float:
        return self._now_fn() if self._now_fn is not None else time.time()

    async def _sleep(self, seconds: float) -> None:
        if seconds <= 0.0:
            return
        if self._sleep_fn is not None:
            result = self._sleep_fn(seconds)
            if inspect.isawaitable(result):
                await result
            return
        await asyncio.sleep(seconds)

    def now_ist(self) -> datetime:
        """Return current wall-clock time localized to Asia/Kolkata."""
        return datetime.fromtimestamp(self._wall_time(), tz=_IST_TZ)

    @property
    def current_ist_date(self) -> str:
        with self._state_lock:
            self._rollover_if_needed_locked()
            return self._current_ist_date

    @property
    def daily_requests_used(self) -> int:
        with self._state_lock:
            self._rollover_if_needed_locked()
            return self._daily_count

    @property
    def daily_rate_limit_hits(self) -> int:
        with self._state_lock:
            self._rollover_if_needed_locked()
            return self._daily_rate_limit_hits

    @property
    def cooldown_remaining_sec(self) -> float:
        with self._state_lock:
            if self._cooldown_until is None:
                return 0.0
            return max(0.0, self._cooldown_until - self._monotonic())

    def get_rate_stats(self) -> dict[str, Any]:
        """Return live thread-safe throughput, quota, strike, and IST date metrics."""
        with self._state_lock:
            self._rollover_if_needed_locked()
            now_mono = self._monotonic()
            while self._sec_window and (now_mono - self._sec_window[0]) >= 1.0 - _FLOAT_EPS:
                self._sec_window.popleft()
            while self._min_window and (now_mono - self._min_window[0]) >= 60.0 - _FLOAT_EPS:
                self._min_window.popleft()

            recent_10s = sum(1 for ts in self._min_window if (now_mono - ts) <= 10.0)
            req_per_sec = float(recent_10s) / 10.0
            cooldown_rem = (
                max(0.0, self._cooldown_until - now_mono)
                if self._cooldown_until is not None
                else 0.0
            )
            return {
                "ist_date": self._current_ist_date,
                "req_per_sec": req_per_sec,
                "req_last_1s": len(self._sec_window),
                "req_per_min": len(self._min_window),
                "daily_used": self._daily_count,
                "daily_cap": self._config.rate_limit_per_day,
                "hits_429": self._daily_rate_limit_hits,
                "max_hits": self._max_daily_rate_limit_hits,
                "cooldown_remaining_sec": cooldown_rem,
            }

    def _flush_daily_counter_locked(self) -> None:
        if self._pending_daily_requests > 0:
            pending = self._pending_daily_requests
            # Clear before DB write? Keep exact consistency only if DB call succeeds.
            self._db.increment_daily_requests(
                self._current_ist_date,
                delta=pending,
                rate_limit_hit=False,
            )
            self._pending_daily_requests = 0

    def _rollover_if_needed_locked(self) -> None:
        today_ist = self.now_ist().date().isoformat()
        if today_ist == self._current_ist_date:
            return
        self._flush_daily_counter_locked()
        self._current_ist_date = today_ist
        count, hits = self._db.get_daily_metrics(today_ist)
        self._daily_count = count
        self._daily_rate_limit_hits = hits

    def flush_daily_counter(self) -> None:
        """Persist any buffered in-memory daily request count to StateDB."""
        with self._state_lock:
            self._flush_daily_counter_locked()

    def is_market_blackout_now(self, now_ist: Optional[datetime] = None) -> bool:
        """Return True during configured Mon-Fri market-hours blackout window (08:50-16:10 IST)."""
        if not self._config.market_pause_enabled:
            return False
        dt = _to_ist(now_ist) if now_ist is not None else self.now_ist()
        if dt.weekday() >= 5:
            return False
        return _time_in_window(
            dt.time(),
            self._config.market_pause_start_ist,
            self._config.market_pause_end_ist,
        )

    def seconds_until_window_open(self, now_ist: Optional[datetime] = None) -> float:
        """Return seconds until market-hours blackout ends (0.0 if window is currently open)."""
        dt = _to_ist(now_ist) if now_ist is not None else self.now_ist()
        if not self.is_market_blackout_now(dt):
            return 0.0
        end_t = self._config.market_pause_end_ist
        start_t = self._config.market_pause_start_ist
        target = datetime(
            dt.year,
            dt.month,
            dt.day,
            end_t.hour,
            end_t.minute,
            end_t.second,
            end_t.microsecond,
            tzinfo=dt.tzinfo,
        )
        if start_t > end_t and dt.time() >= start_t:
            target += timedelta(days=1)
        return max(0.0, (target - dt).total_seconds())

    def is_auth_window_now(self, now_ist: Optional[datetime] = None) -> bool:
        """Return True during daily proactive auth refresh window (default 06:32-06:37 IST)."""
        dt = _to_ist(now_ist) if now_ist is not None else self.now_ist()
        return _time_in_window(
            dt.time(),
            self._config.auth_refresh_start_ist,
            self._config.auth_refresh_end_ist,
        )

    def seconds_until_auth_window_ends(self, now_ist: Optional[datetime] = None) -> float:
        """Return seconds until proactive auth refresh window ends (0.0 if outside window)."""
        dt = _to_ist(now_ist) if now_ist is not None else self.now_ist()
        if not self.is_auth_window_now(dt):
            return 0.0
        end_t = self._config.auth_refresh_end_ist
        start_t = self._config.auth_refresh_start_ist
        target = datetime(
            dt.year,
            dt.month,
            dt.day,
            end_t.hour,
            end_t.minute,
            end_t.second,
            end_t.microsecond,
            tzinfo=dt.tzinfo,
        )
        if start_t > end_t and dt.time() >= start_t:
            target += timedelta(days=1)
        return max(0.0, (target - dt).total_seconds())

    def pause_file_reason(self) -> Optional[str]:
        """Return pause reason if ``data/state/PAUSE`` exists, else ``None``."""
        pause_path = self._config.pause_file_path
        if not pause_path.exists():
            return None
        try:
            content = pause_path.read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            return None
        return content if content else "Manual pause (PAUSE file present)"

    def write_pause_file(self, reason: str) -> None:
        """Atomically write ``reason`` to ``data/state/PAUSE``."""
        pause_path = self._config.pause_file_path
        pause_path.parent.mkdir(parents=True, exist_ok=True)
        clean_reason = reason.strip() or "Paused"
        tmp_path = pause_path.with_name(f"{pause_path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
        try:
            with tmp_path.open("w", encoding="utf-8") as handle:
                handle.write(f"{clean_reason}\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, pause_path)
            _fsync_dir(pause_path.parent)
        except Exception:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
            raise

    def clear_pause_file(self) -> bool:
        """Remove ``data/state/PAUSE`` if present; return True if removed."""
        pause_path = self._config.pause_file_path
        if not pause_path.exists():
            return False
        try:
            pause_path.unlink()
            return True
        except FileNotFoundError:
            return False

    def free_disk_gb(self, path: Optional[Path] = None) -> float:
        """Return free disk space in GiB for ``path`` (defaults to ``config.data_root``)."""
        target = path if path is not None else self._config.data_root
        return check_free_disk_gb(target, disk_usage_fn=self._disk_usage_fn)

    def check_disk_space(self, path: Optional[Path] = None) -> float:
        """Verify free disk >= ``min_free_disk_gb``; write PAUSE and raise on breach."""
        target = path if path is not None else self._config.data_root
        free_gb = self.free_disk_gb(target)
        if free_gb < self._config.min_free_disk_gb:
            reason = (
                f"Low free disk space on {target}: {free_gb:.2f} GB < "
                f"MIN_FREE_DISK_GB={self._config.min_free_disk_gb:.2f} GB"
            )
            logger.critical("DISK CIRCUIT BREAKER: %s", reason)
            self.write_pause_file(reason)
            raise DiskSpaceLowError(reason)
        return free_gb

    def _three_strike_reason_locked(self) -> str:
        return (
            f"Rate-limit 3-strike guard triggered: {self._daily_rate_limit_hits} "
            f"429 hit(s) on {self._current_ist_date} (halting before FYERS >3 daily block)"
        )

    def record_rate_limit_strike_once(self, *, reason: str = "Rate limit hit") -> int:
        """Persist exactly 1 daily rate-limit strike (no 65s sleep); trip PAUSE if hits >= max."""
        strike_reason: Optional[str] = None
        already_paused_reason: Optional[str] = None
        with self._lock:
            self._rollover_if_needed_locked()
            existing_pause = self.pause_file_reason()
            if existing_pause is not None or self._daily_rate_limit_hits >= self._max_daily_rate_limit_hits:
                already_paused_reason = existing_pause or self._three_strike_reason_locked()
            else:
                self._flush_daily_counter_locked()
                self._db.increment_daily_requests(
                    self._current_ist_date,
                    delta=0,
                    rate_limit_hit=True,
                )
                _, updated_hits = self._db.get_daily_metrics(self._current_ist_date)
                self._daily_rate_limit_hits = updated_hits
                if self._daily_rate_limit_hits >= self._max_daily_rate_limit_hits:
                    strike_reason = self._three_strike_reason_locked()
                    self.write_pause_file(strike_reason)
                hits = self._daily_rate_limit_hits

        if already_paused_reason is not None:
            raise PipelinePausedError(f"Pipeline paused: {already_paused_reason}")
        if strike_reason is not None:
            logger.critical("RATE-LIMIT GUARD (%s): %s", reason, strike_reason)
            raise PipelinePausedError(f"Pipeline paused: {strike_reason}")
        return hits

    async def trigger_cooldown(self, seconds: Optional[float] = None) -> None:
        """Trigger global 429 cooldown across workers, coalescing concurrent hits per wave."""
        cooldown_sec = (
            float(self._config.cooldown_on_429_sec) if seconds is None else float(seconds)
        )
        if cooldown_sec < 0.0:
            raise ValueError(f"cooldown seconds must be >= 0, got {cooldown_sec}")

        strike_reason: Optional[str] = None
        coalesced_msg: Optional[str] = None
        already_paused_reason: Optional[str] = None
        recorded_hits = 0
        recorded_date = ""

        with self._lock:
            self._rollover_if_needed_locked()
            now_mono = self._monotonic()
            existing_pause = self.pause_file_reason()

            if existing_pause is not None or self._daily_rate_limit_hits >= self._max_daily_rate_limit_hits:
                already_paused_reason = existing_pause or self._three_strike_reason_locked()
            elif self._cooldown_until is not None and now_mono < (self._cooldown_until - _FLOAT_EPS):
                remaining = max(0.0, self._cooldown_until - now_mono)
                target_until = now_mono + cooldown_sec
                if target_until > self._cooldown_until:
                    self._cooldown_until = target_until
                if self._next_slot is None or self._cooldown_until > self._next_slot:
                    self._next_slot = self._cooldown_until
                coalesced_msg = (
                    f"Coalesced concurrent 429/-360 inside active cooldown wave "
                    f"({remaining:.1f}s remaining; daily strikes remain "
                    f"{self._daily_rate_limit_hits}/{self._max_daily_rate_limit_hits} "
                    f"on {self._current_ist_date})"
                )
            else:
                target_until = now_mono + cooldown_sec
                self._cooldown_until = target_until
                self._next_slot = target_until
                self._last_cooldown_log_mono = now_mono

                self._flush_daily_counter_locked()
                self._db.increment_daily_requests(
                    self._current_ist_date,
                    delta=0,
                    rate_limit_hit=True,
                )
                _, updated_hits = self._db.get_daily_metrics(self._current_ist_date)
                self._daily_rate_limit_hits = updated_hits
                recorded_hits = updated_hits
                recorded_date = self._current_ist_date

                if self._daily_rate_limit_hits >= self._max_daily_rate_limit_hits:
                    strike_reason = self._three_strike_reason_locked()
                    self.write_pause_file(strike_reason)

        if already_paused_reason is not None:
            logger.warning(
                "Coalesced 429/-360 after PAUSE already active (daily strikes: %d/%d): %s",
                self._daily_rate_limit_hits,
                self._max_daily_rate_limit_hits,
                already_paused_reason,
            )
            raise PipelinePausedError(f"Pipeline paused: {already_paused_reason}")

        if coalesced_msg is not None:
            logger.info("%s", coalesced_msg)
            return

        if strike_reason is not None:
            logger.critical("RATE-LIMIT GUARD: %s", strike_reason)
            raise PipelinePausedError(f"Pipeline paused: {strike_reason}")

        logger.warning(
            "[COOLDOWN] triggered=%.1fs reason=429/-360 strikes=%d/%d ist_date=%s day=%d/%d mem=%s",
            cooldown_sec,
            recorded_hits,
            self._max_daily_rate_limit_hits,
            recorded_date,
            self._daily_count,
            self._config.rate_limit_per_day,
            format_memory_usage(),
        )

    async def acquire(self) -> None:
        """Acquire a rate-limited request permit with strict inter-request spacing and post-sleep checks."""
        min_interval = 1.0 / float(self._config.rate_limit_per_sec)
        reserved_slot: Optional[float] = None
        log_interval = int(self._config.progress_log_interval_sec)

        while True:
            pause_reason = self.pause_file_reason()
            if pause_reason is not None:
                raise PipelinePausedError(f"Pipeline paused: {pause_reason}")

            sleep_for = 0.0
            cooldown_heartbeat_sec: Optional[float] = None
            cooldown_hits = 0
            cooldown_daily = 0
            with self._lock:
                self._rollover_if_needed_locked()
                if self._daily_rate_limit_hits >= self._max_daily_rate_limit_hits:
                    reason = self._three_strike_reason_locked()
                    if self.pause_file_reason() is None:
                        self.write_pause_file(reason)
                    raise PipelinePausedError(f"Pipeline paused: {reason}")

                now_mono = self._monotonic()

                if self._cooldown_until is not None:
                    cooldown_wait = self._cooldown_until - now_mono
                    if cooldown_wait > _FLOAT_EPS:
                        reserved_slot = None
                        if log_interval > 0 and (
                            self._last_cooldown_log_mono is None
                            or (now_mono - self._last_cooldown_log_mono) >= float(log_interval)
                        ):
                            self._last_cooldown_log_mono = now_mono
                            cooldown_heartbeat_sec = cooldown_wait
                            cooldown_hits = self._daily_rate_limit_hits
                            cooldown_daily = self._daily_count
                        if (
                            self._sleep_fn is None
                            and log_interval > 0
                            and cooldown_wait > float(log_interval)
                        ):
                            sleep_for = float(log_interval)
                        else:
                            sleep_for = cooldown_wait
                    else:
                        self._cooldown_until = None
                        self._last_cooldown_log_mono = None

                if sleep_for <= 0.0:
                    if self._daily_count >= self._config.rate_limit_per_day:
                        self._flush_daily_counter_locked()
                        raise DailyQuotaExhaustedError(
                            f"Daily API request quota exhausted: {self._daily_count}/"
                            f"{self._config.rate_limit_per_day} on {self._current_ist_date}"
                        )

                    while self._sec_window and (now_mono - self._sec_window[0]) >= 1.0 - _FLOAT_EPS:
                        self._sec_window.popleft()
                    while self._min_window and (now_mono - self._min_window[0]) >= 60.0 - _FLOAT_EPS:
                        self._min_window.popleft()

                    win_wait = 0.0
                    if len(self._sec_window) >= self._config.rate_limit_per_sec:
                        win_wait = max(win_wait, (self._sec_window[0] + 1.0) - now_mono)
                    if len(self._min_window) >= self._config.rate_limit_per_min:
                        win_wait = max(win_wait, (self._min_window[0] + 60.0) - now_mono)

                    if win_wait > _FLOAT_EPS:
                        reserved_slot = None
                        sleep_for = win_wait
                    else:
                        if reserved_slot is None:
                            slot = now_mono
                            if self._next_slot is not None and self._next_slot > slot:
                                slot = self._next_slot
                            if self._last_permit_mono is not None:
                                slot = max(slot, self._last_permit_mono + min_interval)
                            reserved_slot = slot
                            self._next_slot = reserved_slot + min_interval

                        slot_wait = reserved_slot - now_mono
                        if slot_wait > _FLOAT_EPS:
                            sleep_for = slot_wait
                        elif (
                            self._last_permit_mono is not None
                            and (now_mono - self._last_permit_mono) < (min_interval - _FLOAT_EPS)
                        ):
                            next_valid = self._last_permit_mono + min_interval
                            reserved_slot = next_valid
                            if self._next_slot is None or (reserved_slot + min_interval) > self._next_slot:
                                self._next_slot = reserved_slot + min_interval
                            sleep_for = next_valid - now_mono
                        else:
                            final_pause = self.pause_file_reason()
                            if final_pause is not None:
                                raise PipelinePausedError(f"Pipeline paused: {final_pause}")
                            self._last_permit_mono = now_mono
                            if self._next_slot is None or (now_mono + min_interval) > self._next_slot:
                                self._next_slot = now_mono + min_interval
                            self._sec_window.append(now_mono)
                            self._min_window.append(now_mono)
                            self._daily_count += 1
                            self._pending_daily_requests += 1
                            if self._pending_daily_requests >= self._flush_interval:
                                self._flush_daily_counter_locked()
                            return

            if cooldown_heartbeat_sec is not None:
                logger.info(
                    "[COOLDOWN] remaining=%.1fs reason=429/-360 strikes=%d/%d day=%d/%d mem=%s",
                    cooldown_heartbeat_sec,
                    cooldown_hits,
                    self._max_daily_rate_limit_hits,
                    cooldown_daily,
                    self._config.rate_limit_per_day,
                    format_memory_usage(),
                )

            await self._sleep(sleep_for)
