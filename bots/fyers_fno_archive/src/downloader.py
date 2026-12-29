"""Step 8: Async backward-walking downloader, 1D gap probe, disk/PAUSE guards, and off-loop executor."""

from __future__ import annotations

import asyncio
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import date, datetime, timedelta, timezone
import gc
import hashlib
import inspect
import logging
import math
import re
import threading
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional, Sequence

import pyarrow as pa

from src.auth import AuthFatalError
from src.config import (
    AppConfig,
    PriorityTier,
    exchange_floor_date,
    format_memory_usage,
    get_container_memory_breakdown_mb,
    trim_glibc_heap,
)
from src.http_client import FyersDataClient, UpstreamShutdownError, UpstreamWindowYieldError
from src.models import (
    AssetClass,
    ContractRecord,
    ContractStatus,
    ErrorClass,
    Exchange,
    ExpiryRecord,
    ExpiryStatus,
    InstrumentType,
    OptionRight,
    UnderlyingRecord,
)
from src.parquet_writer import (
    ContractStagingAccumulator,
    InvalidCandleDataError,
    cleanup_stale_staging_dirs,
    configure_arrow_runtime,
    expiry_staging_dir,
    finalize_expiry,
    sweep_orphan_tmp_files,
    write_contract_staging_shard,
)
from src.rate_limiter import (
    DailyQuotaExhaustedError,
    DiskSpaceLowError,
    PipelinePausedError,
    ThreeTierRateLimiter,
    check_free_disk_gb as _rate_limiter_check_free_disk_gb,
)
from src.state_db import StateDB

try:
    from zoneinfo import ZoneInfo

    _IST: Any = ZoneInfo("Asia/Kolkata")
except Exception:  # pragma: no cover - fallback when OS/PyPI tzdata is unavailable
    _IST = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")

logger = logging.getLogger(__name__)

_NSE_BSE_CHUNK_DAYS = 45
_CHUNKS_OVERLAP_DAYS = 1
_MIN_SPLIT_SPAN_DAYS = 7
_SPLIT_READ_TIMEOUT_RETRIES = 1
_PROBE_1D_MAX_DAYS = 365
_PAUSE_POLL_INTERVAL_SEC = 5.0
_LIVE_PAUSE_POLL_INTERVAL_SEC = 30.0
_FATAL_IDLE_INTERVAL_SEC = 60.0
_CANARY_429_SLEEP_SEC = 1800.0
_SIGTERM_STEP_SEC = 1.5
_MEM_SOFT_FRACTION = 0.60
_MEM_HARD_FRACTION = 0.78
_MEM_BACKPRESSURE_POLL_SEC = 0.35
_MEM_BACKPRESSURE_MAX_WAIT_SEC = 20.0
_ETA_WARMUP_MIN_CONTRACTS = 10
_ETA_WARMUP_MIN_SEC = 30.0
_ETA_WINDOW_SEC = 180.0
_ETA_EWMA_TAU_SEC = 20.0

_WEEKLY_EXPIRY_TOKEN_RE = re.compile(r"^\d{2}[1-9OND]\d{2}")

_MISSING_LOG_LOCK = threading.Lock()
_MISSING_LOG_HEADERS = (
    "timestamp_ist",
    "exchange",
    "root_name",
    "expiry_date",
    "expiry_id",
    "contract_symbol",
    "status",
    "message",
)

_EXECUTOR_LOCK = threading.Lock()
_FINALIZATION_EXECUTOR: Optional[ThreadPoolExecutor] = None


def check_free_disk_gb(path: Path) -> float:
    """Return free disk space in GiB for ``path``."""
    return _rate_limiter_check_free_disk_gb(path)


_ORIGINAL_CHECK_FREE_DISK_GB = check_free_disk_gb


def get_finalization_executor() -> ThreadPoolExecutor:
    """Return the dedicated single-worker executor for memory-bounded Parquet finalization."""
    global _FINALIZATION_EXECUTOR
    with _EXECUTOR_LOCK:
        if _FINALIZATION_EXECUTOR is None or _FINALIZATION_EXECUTOR._shutdown:
            _FINALIZATION_EXECUTOR = ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix="fyers-finalize",
            )
        return _FINALIZATION_EXECUTOR


def shutdown_finalization_executor(*, wait: bool = True) -> None:
    """Shut down the singleton finalization executor if initialized."""
    global _FINALIZATION_EXECUTOR
    with _EXECUTOR_LOCK:
        if _FINALIZATION_EXECUTOR is not None:
            _FINALIZATION_EXECUTOR.shutdown(wait=wait)
            _FINALIZATION_EXECUTOR = None


def generate_backward_chunks(
    expiry_date: date,
    floor_date: date,
    chunk_days: int = 99,
    overlap_days: int = 1,
) -> list[tuple[date, date]]:
    """Generate inclusive ``(chunk_start, chunk_end)`` windows walking backward to ``floor_date``.

    Never yields dates before ``floor_date``. With ``overlap_days=1``, adjacent windows
    share a single boundary calendar day so midnight boundaries are never dropped.
    """
    if chunk_days < 1:
        raise ValueError(f"chunk_days must be >= 1, got {chunk_days}")
    if overlap_days < 0:
        raise ValueError(f"overlap_days must be >= 0, got {overlap_days}")
    if overlap_days >= chunk_days:
        raise ValueError(f"overlap_days ({overlap_days}) must be < chunk_days ({chunk_days})")

    if expiry_date < floor_date:
        return []

    chunks: list[tuple[date, date]] = []
    span_delta = timedelta(days=chunk_days - 1)
    cur_end = expiry_date

    while True:
        cur_start = max(floor_date, cur_end - span_delta)
        chunks.append((cur_start, cur_end))
        if cur_start <= floor_date:
            break
        next_end = cur_start + timedelta(days=overlap_days - 1)
        if next_end >= cur_end:
            next_end = cur_end - timedelta(days=1)
        if next_end < floor_date:
            break
        cur_end = next_end

    return chunks


def _is_gap_probe_eligible(contract: ContractRecord, root_name: str) -> bool:
    """Return True for Futures, Monthly/Quarterly/LEAPS options, and fallback UNK symbols."""
    if contract.instrument_type == InstrumentType.FUT:
        return True
    if contract.parse_warning or contract.right == OptionRight.UNK:
        return True

    sym_upper = contract.contract_symbol.strip().upper()
    body = sym_upper.split(":", 1)[1] if ":" in sym_upper else sym_upper
    root_clean = root_name.strip().upper()
    if root_clean and body.startswith(root_clean):
        after_root = body[len(root_clean) :]
        if _WEEKLY_EXPIRY_TOKEN_RE.match(after_root):
            return False
    return True


def _order_contracts_interleaved(
    expiry_id: int,
    contracts: Sequence[ContractRecord],
) -> list[ContractRecord]:
    """Deterministically mix strikes across 0..100% while preserving relative order on restart."""
    return sorted(
        contracts,
        key=lambda c: (
            hashlib.blake2b(
                f"{int(expiry_id)}:{c.contract_symbol}".encode("utf-8"),
                digest_size=8,
            ).digest(),
            c.contract_symbol,
        ),
    )


def format_eta_duration(seconds: float) -> str:
    """Format ETA seconds concisely (Xs / X.Xm / X.Xh)."""
    secs = max(0.0, float(seconds))
    if secs < 90.0:
        return f"{secs:.0f}s"
    if secs < 5400.0:
        return f"{secs / 60.0:.1f}m"
    return f"{secs / 3600.0:.1f}h"


class RollingContractEtaEstimator:
    """Rolling-window + time-constant EWMA estimator for non-jumpy expiry ETAs."""

    def __init__(
        self,
        start_mono: float,
        *,
        window_sec: float = _ETA_WINDOW_SEC,
        ewma_tau_sec: float = _ETA_EWMA_TAU_SEC,
        warmup_min_contracts: int = _ETA_WARMUP_MIN_CONTRACTS,
        warmup_min_sec: float = _ETA_WARMUP_MIN_SEC,
    ) -> None:
        self._start_mono = float(start_mono)
        self._window_sec = max(1.0, float(window_sec))
        self._ewma_tau_sec = max(1.0, float(ewma_tau_sec))
        self._warmup_min_contracts = max(1, int(warmup_min_contracts))
        self._warmup_min_sec = max(0.0, float(warmup_min_sec))
        self._completions: deque[float] = deque()
        self._total_finished = 0
        self._ewma_rate: Optional[float] = None
        self._last_eval_mono: Optional[float] = None
        self._last_paused_mono: Optional[float] = None

    def record_completion(self, now_mono: float) -> None:
        ts = float(now_mono)
        self._completions.append(ts)
        self._total_finished += 1
        self._prune(ts)

    def _prune(self, now_mono: float) -> None:
        cutoff = float(now_mono) - self._window_sec
        while self._completions and self._completions[0] <= cutoff:
            self._completions.popleft()

    def update_and_estimate(
        self,
        now_mono: float,
        remaining_contracts: int,
        *,
        phase: str = "download",
        paused: bool = False,
    ) -> tuple[Optional[float], str]:
        if phase == "finalizing":
            return 0.0, "finalizing"
        rem = max(0, int(remaining_contracts))
        if rem == 0:
            return 0.0, "0s"

        ts = float(now_mono)
        if paused:
            if self._last_paused_mono is not None and ts > self._last_paused_mono:
                pause_delta = ts - self._last_paused_mono
                self._start_mono += pause_delta
                self._completions = deque(c + pause_delta for c in self._completions)
            self._last_paused_mono = ts
            self._last_eval_mono = ts
            return None, "wait"
        self._last_paused_mono = None

        elapsed = max(0.0, ts - self._start_mono)
        self._prune(ts)

        if self._total_finished < self._warmup_min_contracts or elapsed < self._warmup_min_sec:
            return None, "calc"

        effective_span = min(self._window_sec, max(1.0, elapsed))
        window_rate = float(len(self._completions)) / effective_span

        if self._ewma_rate is None or self._last_eval_mono is None:
            self._ewma_rate = window_rate if window_rate > 0.0 else (float(self._total_finished) / elapsed)
            self._last_eval_mono = ts
        else:
            dt = max(0.0, ts - self._last_eval_mono)
            self._last_eval_mono = ts
            if window_rate > 0.0:
                alpha = 1.0 - math.exp(-dt / self._ewma_tau_sec) if dt > 0.0 else 0.0
                self._ewma_rate = alpha * window_rate + (1.0 - alpha) * self._ewma_rate
            elif dt > 0.0:
                # Gently decay stale rate if an entire rolling window finishes 0 contracts (e.g. cooldown).
                decay = math.exp(-dt / (2.0 * self._ewma_tau_sec))
                self._ewma_rate = max(1e-6, self._ewma_rate * decay)

        if self._ewma_rate is None or self._ewma_rate <= 0.0:
            return None, "calc"

        eta_sec = float(rem) / float(self._ewma_rate)
        return eta_sec, format_eta_duration(eta_sec)


def _ist_date_from_epoch(epoch_s: Any) -> date:
    return datetime.fromtimestamp(int(epoch_s), tz=_IST).date()


def _merge_candle_rows(dedup_rows: dict[int, tuple[Any, ...]], rows: Sequence[tuple[Any, ...]]) -> None:
    for row in rows:
        if not row:
            continue
        ts_sec = int(row[0])
        dedup_rows[ts_sec] = tuple(row)


def _append_missing_log(
    log_path: Path,
    underlying: UnderlyingRecord,
    expiry: ExpiryRecord,
    contract: ContractRecord,
    status: ContractStatus,
    message: Optional[str],
    now_ist: datetime,
) -> None:
    """Thread-safe append of non-DONE contract outcomes to ``missing_log.csv``."""
    target = Path(log_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    clean_msg = (message or "").replace("\r", " ").replace("\n", " ").strip()
    row = (
        now_ist.isoformat(),
        underlying.exchange.value,
        underlying.root_name,
        expiry.expiry_date,
        "" if expiry.expiry_id is None else str(expiry.expiry_id),
        contract.contract_symbol,
        status.value,
        clean_msg,
    )
    with _MISSING_LOG_LOCK:
        needs_header = not target.exists() or target.stat().st_size == 0
        with target.open("a", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            if needs_header:
                writer.writerow(_MISSING_LOG_HEADERS)
            writer.writerow(row)
            handle.flush()


def _get_effective_free_disk_gb(config: AppConfig, limiter: ThreeTierRateLimiter) -> float:
    if check_free_disk_gb is not _ORIGINAL_CHECK_FREE_DISK_GB:
        return float(check_free_disk_gb(config.data_root))
    return float(limiter.free_disk_gb(config.data_root))


def _check_runtime_guards(
    config: AppConfig,
    limiter: ThreeTierRateLimiter,
    *,
    check_disk: bool = True,
) -> None:
    reason = limiter.pause_file_reason()
    if reason is not None:
        raise PipelinePausedError(f"Pipeline paused: {reason}")

    if not check_disk:
        return

    free_gb = _get_effective_free_disk_gb(config, limiter)
    if free_gb < config.min_free_disk_gb:
        disk_reason = (
            f"Low free disk space on {config.data_root}: {free_gb:.2f} GB < "
            f"MIN_FREE_DISK_GB={config.min_free_disk_gb:.2f} GB"
        )
        logger.critical("DISK CIRCUIT BREAKER: %s", disk_reason)
        limiter.write_pause_file(disk_reason)
        raise DiskSpaceLowError(disk_reason)


async def _sleep_interruptible(
    seconds: float,
    stop_event: asyncio.Event,
    *,
    poll_interval: float = _PAUSE_POLL_INTERVAL_SEC,
    sleep_fn: Optional[Callable[[float], Awaitable[None]]] = None,
) -> None:
    """Sleep up to ``seconds`` in bounded steps, exiting early when ``stop_event`` fires."""
    remaining = max(0.0, float(seconds))
    while remaining > 0.0 and not stop_event.is_set():
        effective_poll = (
            min(float(poll_interval), _SIGTERM_STEP_SEC)
            if sleep_fn is None
            else float(poll_interval)
        )
        step = min(remaining, max(0.05, effective_poll))
        if sleep_fn is not None:
            res = sleep_fn(step)
            if inspect.isawaitable(res):
                await res
        else:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=step)
                break
            except asyncio.TimeoutError:
                pass
        remaining -= step


async def _sleep_with_heartbeat(
    seconds: float,
    stop_event: asyncio.Event,
    *,
    heartbeat_interval_sec: int,
    heartbeat_fn: Optional[Callable[[float], str]] = None,
    poll_interval: float = _PAUSE_POLL_INTERVAL_SEC,
    sleep_fn: Optional[Callable[[float], Awaitable[None]]] = None,
    log_immediately: bool = False,
    exit_log_fn: Optional[Callable[[], str]] = None,
) -> None:
    """Sleep interruptibly across long windows while emitting single-line IST heartbeats."""
    remaining = max(0.0, float(seconds))
    had_wait = remaining > 0.0
    if log_immediately and heartbeat_fn is not None and remaining > 0.0:
        logger.info("%s", heartbeat_fn(remaining))

    if remaining <= 0.0:
        return

    since_last_log = 0.0
    interval = max(1.0, float(heartbeat_interval_sec)) if heartbeat_interval_sec > 0 else float("inf")
    while remaining > 0.0 and not stop_event.is_set():
        step = min(remaining, max(1.0, float(poll_interval)))
        if heartbeat_interval_sec > 0 and (since_last_log + step) > interval:
            step = max(0.5, interval - since_last_log)
        await _sleep_interruptible(
            step,
            stop_event,
            poll_interval=step if sleep_fn is not None else _SIGTERM_STEP_SEC,
            sleep_fn=sleep_fn,
        )
        remaining = max(0.0, remaining - step)
        since_last_log += step
        if (
            remaining > 0.0
            and not stop_event.is_set()
            and heartbeat_fn is not None
            and heartbeat_interval_sec > 0
            and since_last_log >= interval - 1e-6
        ):
            logger.info("%s", heartbeat_fn(remaining))
            since_last_log = 0.0

    if had_wait and exit_log_fn is not None and not stop_event.is_set():
        logger.info("%s", exit_log_fn())


class _InMemoryRowSink:
    """In-memory row deduplicator preserving ``fetch_single_contract`` return semantics."""

    def __init__(self) -> None:
        self.dedup_rows: dict[int, tuple[Any, ...]] = {}
        self.has_data: bool = False

    def add_rows(self, rows: Sequence[tuple[Any, ...]]) -> None:
        if not rows:
            return
        _merge_candle_rows(self.dedup_rows, rows)
        if self.dedup_rows:
            self.has_data = True

    def finalize_rows(self) -> list[tuple[Any, ...]]:
        if not self.dedup_rows:
            return []
        sorted_rows = [self.dedup_rows[ts] for ts in sorted(self.dedup_rows.keys())]
        self.dedup_rows.clear()
        return sorted_rows

    def cleanup(self) -> None:
        self.dedup_rows.clear()


class _AdaptiveChunkState:
    """Per-expiry adaptive pre-split ceiling to avoid repeating 45s timeouts across contracts."""

    def __init__(self, *, initial_cap_days: Optional[int] = None) -> None:
        self.max_fetch_span_days: Optional[int] = (
            int(initial_cap_days) if initial_cap_days is not None and initial_cap_days > 0 else None
        )
        self.big_splits: int = 0
        self.mid_splits: int = 0
        self.clean_contract_streak: int = 0
        self.total_splits: int = 0

    def record_split(self, span_days: int) -> None:
        self.clean_contract_streak = 0
        self.total_splits += 1
        if span_days > 23:
            self.big_splits += 1
            if self.big_splits >= 2 and (self.max_fetch_span_days is None or self.max_fetch_span_days > 23):
                self.max_fetch_span_days = 23
                logger.info(
                    "[ADAPTIVE_CHUNK] Tightened pre-split cap to <=23d after %d slow >23d splits.",
                    self.big_splits,
                )
        elif span_days > 14:
            self.mid_splits += 1
            if self.mid_splits >= 3 and (self.max_fetch_span_days is None or self.max_fetch_span_days > 12):
                self.max_fetch_span_days = 12
                logger.info(
                    "[ADAPTIVE_CHUNK] Tightened pre-split cap to <=12d after %d slow 15-23d splits.",
                    self.mid_splits,
                )

    def record_clean_contract(self) -> None:
        if self.max_fetch_span_days is None:
            return
        self.clean_contract_streak += 1
        if self.clean_contract_streak >= 8:
            self.clean_contract_streak = 0
            if self.max_fetch_span_days <= 12:
                self.max_fetch_span_days = 23
                self.mid_splits = 0
                logger.info("[ADAPTIVE_CHUNK] Relaxed pre-split cap to <=23d after clean streak.")
            elif self.max_fetch_span_days <= 23:
                self.max_fetch_span_days = None
                self.big_splits = 0
                logger.info("[ADAPTIVE_CHUNK] Restored full initial chunks after clean streak.")


async def _fetch_1m_window_adaptive(
    client: FyersDataClient,
    contract: ContractRecord,
    win_start: date,
    win_end: date,
    *,
    include_greeks: bool,
    sink: Any,
    queried_windows: set[tuple[date, date]],
    stop_event: Optional[asyncio.Event] = None,
    adaptive_state: Optional[_AdaptiveChunkState] = None,
) -> tuple[ErrorClass, int, Optional[str]]:
    """Fetch 1m candles over ``[win_start, win_end]``, splitting recursively down to 7d on timeout."""
    if stop_event is not None and stop_event.is_set():
        return ErrorClass.TRANSIENT, 0, "Stopped by shutdown event"
    if win_start > win_end:
        return ErrorClass.NO_DATA, 0, None

    window_key = (win_start, win_end)
    if window_key in queried_windows:
        return ErrorClass.NO_DATA, 0, None

    span_days = (win_end - win_start).days + 1
    splittable = span_days > _MIN_SPLIT_SPAN_DAYS
    pre_split_cap = adaptive_state.max_fetch_span_days if adaptive_state is not None else None
    if pre_split_cap is not None and splittable and span_days > pre_split_cap:
        mid = win_start + timedelta(days=(win_end - win_start).days // 2)
        newer_start = mid + timedelta(days=1)
        older_end = mid
        logger.debug(
            "Pre-splitting %s [%s..%s] (%dd > cap=%dd) into newer=[%s..%s] older=[%s..%s].",
            contract.contract_symbol,
            win_start.isoformat(),
            win_end.isoformat(),
            span_days,
            pre_split_cap,
            newer_start.isoformat(),
            win_end.isoformat(),
            win_start.isoformat(),
            older_end.isoformat(),
        )
        newer_status, newer_calls, newer_msg = await _fetch_1m_window_adaptive(
            client,
            contract,
            newer_start,
            win_end,
            include_greeks=include_greeks,
            sink=sink,
            queried_windows=queried_windows,
            stop_event=stop_event,
            adaptive_state=adaptive_state,
        )
        total_pre_calls = newer_calls
        if newer_status in (ErrorClass.PERMANENT_INVALID, ErrorClass.RATE_LIMITED, ErrorClass.TRANSIENT):
            return newer_status, total_pre_calls, newer_msg

        older_status, older_calls, older_msg = await _fetch_1m_window_adaptive(
            client,
            contract,
            win_start,
            older_end,
            include_greeks=include_greeks,
            sink=sink,
            queried_windows=queried_windows,
            stop_event=stop_event,
            adaptive_state=adaptive_state,
        )
        total_pre_calls += older_calls
        if older_status in (ErrorClass.PERMANENT_INVALID, ErrorClass.RATE_LIMITED, ErrorClass.TRANSIENT):
            return older_status, total_pre_calls, older_msg
        if newer_status == ErrorClass.SUCCESS or older_status == ErrorClass.SUCCESS:
            return ErrorClass.SUCCESS, total_pre_calls, None
        return ErrorClass.NO_DATA, total_pre_calls, older_msg or newer_msg

    read_retries = _SPLIT_READ_TIMEOUT_RETRIES if splittable else None

    try:
        res = await client.get_expired_candles(
            contract.contract_symbol,
            win_start.isoformat(),
            win_end.isoformat(),
            include_greeks=include_greeks,
            resolution="1",
            max_read_timeout_retries=read_retries,
        )
    except UpstreamShutdownError:
        return ErrorClass.TRANSIENT, 0, "Stopped by shutdown event"

    if res.status == ErrorClass.PERMANENT_INVALID:
        queried_windows.add(window_key)
        return (
            ErrorClass.PERMANENT_INVALID,
            1,
            res.message or f"PERMANENT_INVALID (code={res.raw_code})",
        )

    if res.status == ErrorClass.RATE_LIMITED:
        queried_windows.add(window_key)
        return (
            ErrorClass.RATE_LIMITED,
            1,
            res.message or f"{res.status.value} (code={res.raw_code})",
        )

    if res.status == ErrorClass.SUCCESS and res.rows:
        queried_windows.add(window_key)
        sink.add_rows(res.rows)
        if isinstance(res.rows, list):
            res.rows.clear()
        del res
        return ErrorClass.SUCCESS, 1, None

    if res.status == ErrorClass.NO_DATA or (res.status == ErrorClass.SUCCESS and not res.rows):
        queried_windows.add(window_key)
        return ErrorClass.NO_DATA, 1, res.message

    if not (res.is_timeout and splittable):
        queried_windows.add(window_key)
        return (
            ErrorClass.TRANSIENT,
            1,
            res.message or f"{res.status.value} (code={res.raw_code})",
        )

    if adaptive_state is not None:
        adaptive_state.record_split(span_days)

    mid = win_start + timedelta(days=(win_end - win_start).days // 2)
    newer_start = mid + timedelta(days=1)
    older_end = mid
    logger.warning(
        "Splitting timeout chunk for %s [%s..%s] (%dd) into newer=[%s..%s] older=[%s..%s].",
        contract.contract_symbol,
        win_start.isoformat(),
        win_end.isoformat(),
        span_days,
        newer_start.isoformat(),
        win_end.isoformat(),
        win_start.isoformat(),
        older_end.isoformat(),
    )

    fetched_total = 1
    newer_status, newer_calls, newer_msg = await _fetch_1m_window_adaptive(
        client,
        contract,
        newer_start,
        win_end,
        include_greeks=include_greeks,
        sink=sink,
        queried_windows=queried_windows,
        stop_event=stop_event,
        adaptive_state=adaptive_state,
    )
    fetched_total += newer_calls
    if newer_status in (ErrorClass.PERMANENT_INVALID, ErrorClass.RATE_LIMITED, ErrorClass.TRANSIENT):
        return newer_status, fetched_total, newer_msg

    older_status, older_calls, older_msg = await _fetch_1m_window_adaptive(
        client,
        contract,
        win_start,
        older_end,
        include_greeks=include_greeks,
        sink=sink,
        queried_windows=queried_windows,
        stop_event=stop_event,
        adaptive_state=adaptive_state,
    )
    fetched_total += older_calls
    if older_status in (ErrorClass.PERMANENT_INVALID, ErrorClass.RATE_LIMITED, ErrorClass.TRANSIENT):
        return older_status, fetched_total, older_msg

    if newer_status == ErrorClass.SUCCESS or older_status == ErrorClass.SUCCESS:
        return ErrorClass.SUCCESS, fetched_total, None
    return ErrorClass.NO_DATA, fetched_total, older_msg or newer_msg


async def _fetch_1m_span(
    client: FyersDataClient,
    contract: ContractRecord,
    span_start: date,
    span_end: date,
    *,
    chunk_days: int,
    include_greeks: bool,
    sink: Any,
    queried_windows: set[tuple[date, date]],
    stop_event: Optional[asyncio.Event] = None,
    adaptive_state: Optional[_AdaptiveChunkState] = None,
) -> tuple[Optional[ContractStatus], int, Optional[str]]:
    """Fetch 1m chunks backward across ``[span_start, span_end]`` inside a confirmed 1D range."""
    fetched = 0
    sub_chunks = generate_backward_chunks(
        span_end,
        span_start,
        chunk_days=chunk_days,
        overlap_days=_CHUNKS_OVERLAP_DAYS,
    )
    for sub_start, sub_end in sub_chunks:
        if stop_event is not None and stop_event.is_set():
            return ContractStatus.PENDING, fetched, "Stopped by shutdown event"
        if (sub_start, sub_end) in queried_windows:
            continue
        status, calls_used, err_msg = await _fetch_1m_window_adaptive(
            client,
            contract,
            sub_start,
            sub_end,
            include_greeks=include_greeks,
            sink=sink,
            queried_windows=queried_windows,
            stop_event=stop_event,
            adaptive_state=adaptive_state,
        )
        fetched += calls_used
        if stop_event is not None and stop_event.is_set():
            return ContractStatus.PENDING, fetched, "Stopped by shutdown event"
        if status == ErrorClass.PERMANENT_INVALID:
            return ContractStatus.INVALID_PARAM, fetched, err_msg
        if status in (ErrorClass.TRANSIENT, ErrorClass.RATE_LIMITED):
            return ContractStatus.FAILED, fetched, err_msg
    return None, fetched, None


async def _download_contract_core(
    client: FyersDataClient,
    contract: ContractRecord,
    underlying: UnderlyingRecord,
    expiry_date: date,
    floor_date: date,
    config: AppConfig,
    *,
    sink: Any,
    stop_event: Optional[asyncio.Event] = None,
    adaptive_state: Optional[_AdaptiveChunkState] = None,
) -> tuple[ContractStatus, int, Optional[str]]:
    """Shared backward-walking 1m + 1D gap-probe fetch core writing directly into ``sink``."""
    chunk_days = (
        config.mcx_chunk_days
        if underlying.exchange == Exchange.MCX
        else config.nse_bse_chunk_days
    )
    include_greeks = bool(
        contract.supports_greeks
        and contract.instrument_type == InstrumentType.OPT
        and underlying.exchange != Exchange.MCX
        and (config.include_greeks_stocks or underlying.asset_class != AssetClass.STOCK)
    )

    chunks = generate_backward_chunks(
        expiry_date,
        floor_date,
        chunk_days=chunk_days,
        overlap_days=_CHUNKS_OVERLAP_DAYS,
    )
    if not chunks:
        return (
            ContractStatus.NO_DATA,
            0,
            f"Expiry {expiry_date.isoformat()} precedes floor {floor_date.isoformat()}",
        )

    queried_windows: set[tuple[date, date]] = set()
    chunks_fetched = 0
    probe_gap_eligible = _is_gap_probe_eligible(contract, underlying.root_name)

    idx = 0
    while idx < len(chunks):
        if stop_event is not None and stop_event.is_set():
            return ContractStatus.PENDING, chunks_fetched, "Stopped by shutdown event"

        cur_start, cur_end = chunks[idx]
        if (cur_start, cur_end) in queried_windows:
            idx += 1
            continue

        chunk_status, calls_used, chunk_msg = await _fetch_1m_window_adaptive(
            client,
            contract,
            cur_start,
            cur_end,
            include_greeks=include_greeks,
            sink=sink,
            queried_windows=queried_windows,
            stop_event=stop_event,
            adaptive_state=adaptive_state,
        )
        chunks_fetched += calls_used
        if stop_event is not None and stop_event.is_set():
            return ContractStatus.PENDING, chunks_fetched, "Stopped by shutdown event"

        if chunk_status == ErrorClass.PERMANENT_INVALID:
            return ContractStatus.INVALID_PARAM, chunks_fetched, chunk_msg

        if chunk_status in (ErrorClass.TRANSIENT, ErrorClass.RATE_LIMITED):
            return ContractStatus.FAILED, chunks_fetched, chunk_msg

        if chunk_status == ErrorClass.SUCCESS:
            idx += 1
            continue

        # chunk_status is NO_DATA (every sub-chunk returned NO_DATA)
        if idx == 0:
            if not probe_gap_eligible:
                return (
                    ContractStatus.NO_DATA,
                    chunks_fetched,
                    chunk_msg or "NO_DATA on weekly option",
                )
            probe_start = max(floor_date, expiry_date - timedelta(days=_PROBE_1D_MAX_DAYS))
            probe_end = expiry_date
        else:
            if cur_start <= floor_date:
                break
            probe_end = cur_start - timedelta(days=1)
            probe_start = max(floor_date, probe_end - timedelta(days=_PROBE_1D_MAX_DAYS - 1))

        try:
            probe = await client.get_expired_candles(
                contract.contract_symbol,
                probe_start.isoformat(),
                probe_end.isoformat(),
                include_greeks=False,
                resolution="1D",
            )
        except UpstreamShutdownError:
            return ContractStatus.PENDING, chunks_fetched, "Stopped by shutdown event"
        chunks_fetched += 1
        if stop_event is not None and stop_event.is_set():
            return ContractStatus.PENDING, chunks_fetched, "Stopped by shutdown event"

        if probe.status == ErrorClass.PERMANENT_INVALID:
            return (
                ContractStatus.INVALID_PARAM,
                chunks_fetched,
                probe.message or f"1D probe PERMANENT_INVALID (code={probe.raw_code})",
            )
        if probe.status in (ErrorClass.TRANSIENT, ErrorClass.RATE_LIMITED):
            return (
                ContractStatus.FAILED,
                chunks_fetched,
                probe.message or f"1D probe {probe.status.value} (code={probe.raw_code})",
            )
        if probe.status == ErrorClass.NO_DATA or not probe.rows:
            if idx == 0:
                return (
                    ContractStatus.NO_DATA,
                    chunks_fetched,
                    probe.message or chunk_msg or "NO_DATA after 1D probe",
                )
            break

        daily_dates = [_ist_date_from_epoch(row[0]) for row in probe.rows if row]
        del probe
        if not daily_dates:
            if idx == 0:
                return ContractStatus.NO_DATA, chunks_fetched, "NO_DATA (empty daily bars)"
            break

        span_start = max(floor_date, min(daily_dates))
        span_end = min(probe_end, max(daily_dates))
        if span_start > span_end:
            if idx == 0:
                return ContractStatus.NO_DATA, chunks_fetched, "NO_DATA outside probed window"
            break

        fail_status, extra_fetched, fail_err = await _fetch_1m_span(
            client,
            contract,
            span_start,
            span_end,
            chunk_days=chunk_days,
            include_greeks=include_greeks,
            sink=sink,
            queried_windows=queried_windows,
            stop_event=stop_event,
            adaptive_state=adaptive_state,
        )
        chunks_fetched += extra_fetched
        if fail_status is not None:
            return fail_status, chunks_fetched, fail_err

        # If activity continued all the way to the oldest edge of a 365d probe and
        # floor_date lies even further back, allow subsequent chunks strictly before probe_start.
        if probe_start > floor_date and span_start <= probe_start + timedelta(days=5):
            while idx < len(chunks) and chunks[idx][0] >= probe_start:
                idx += 1
            if idx >= len(chunks):
                break
            continue
        break

    if not sink.has_data:
        return ContractStatus.NO_DATA, chunks_fetched, "NO_DATA (zero candles across contract span)"

    return ContractStatus.DONE, chunks_fetched, None


async def fetch_single_contract(
    client: FyersDataClient,
    contract: ContractRecord,
    underlying: UnderlyingRecord,
    expiry_date: date,
    floor_date: date,
    config: AppConfig,
    *,
    stop_event: Optional[asyncio.Event] = None,
) -> tuple[ContractStatus, list[tuple[Any, ...]], int, Optional[str]]:
    """Fetch all 1m candles backward from ``expiry_date`` to ``floor_date`` with 1D gap fallback.

    Returns ``(status, sorted_rows, chunks_fetched, error_message)``.
    """
    sink = _InMemoryRowSink()
    try:
        status, chunks_fetched, err_msg = await _download_contract_core(
            client,
            contract,
            underlying,
            expiry_date,
            floor_date,
            config,
            sink=sink,
            stop_event=stop_event,
        )
        if status != ContractStatus.DONE:
            return status, [], chunks_fetched, err_msg
        return ContractStatus.DONE, sink.finalize_rows(), chunks_fetched, None
    finally:
        sink.cleanup()


async def fetch_and_stage_contract(
    client: FyersDataClient,
    contract: ContractRecord,
    underlying: UnderlyingRecord,
    expiry_date: date,
    floor_date: date,
    config: AppConfig,
    staging_dir: Path,
    *,
    stop_event: Optional[asyncio.Event] = None,
    adaptive_state: Optional[_AdaptiveChunkState] = None,
) -> tuple[ContractStatus, int, Optional[int], Optional[int], int, Optional[str]]:
    """Stream chunks of one contract directly to LZ4 staging shard with bounded memory.

    Returns ``(status, row_count, min_ts, max_ts, chunks_fetched, error_message)``.
    """
    acc = ContractStagingAccumulator(staging_dir, contract)
    try:
        status, chunks_fetched, err_msg = await _download_contract_core(
            client,
            contract,
            underlying,
            expiry_date,
            floor_date,
            config,
            sink=acc,
            stop_event=stop_event,
            adaptive_state=adaptive_state,
        )
        if status != ContractStatus.DONE:
            return status, 0, None, None, chunks_fetched, err_msg

        _, row_count, min_ts, max_ts = acc.finalize()
        return ContractStatus.DONE, row_count, min_ts, max_ts, chunks_fetched, None
    finally:
        acc.cleanup()


async def process_expiry(
    client: FyersDataClient,
    db: StateDB,
    config: AppConfig,
    underlying: UnderlyingRecord,
    expiry: ExpiryRecord,
    stop_event: asyncio.Event,
    *,
    tier_done_expiries: int = 0,
    tier_total_expiries: int = 0,
    ignore_market_hours: bool = True,
    max_worker_override: Optional[int] = None,
    sleep_fn: Optional[Callable[[float], Awaitable[None]]] = None,
    on_contract_committed: Optional[Callable[[], None]] = None,
    initial_split_cap_days: Optional[int] = None,
) -> ExpiryStatus:
    """Download pending contracts for ``expiry`` and finalize via dedicated 1-worker executor."""
    if expiry.expiry_id is None:
        raise ValueError(f"ExpiryRecord {expiry.expiry_date!r} is missing expiry_id")

    configure_arrow_runtime()

    expiry_id = int(expiry.expiry_id)
    expiry_date = date.fromisoformat(expiry.expiry_date)
    floor_date = exchange_floor_date(underlying.exchange)
    limiter = client._limiter
    client.bind_runtime(
        stop_event=stop_event if client._stop_event is None else None,
        ignore_market_hours=ignore_market_hours,
    )
    sdir = expiry_staging_dir(config.staging_dir, expiry_id)
    exp_start_mono = limiter._monotonic()

    _check_runtime_guards(config, limiter)
    if stop_event.is_set():
        db.update_expiry_status(expiry_id, ExpiryStatus.PENDING)
        return ExpiryStatus.PENDING

    existing_contracts = db.get_contracts_for_expiry(expiry_id, list(ContractStatus))
    total_contracts = len(existing_contracts)
    pre_done = sum(1 for c in existing_contracts if c.status == ContractStatus.DONE)
    pre_no_data = sum(1 for c in existing_contracts if c.status == ContractStatus.NO_DATA)
    pre_invalid = sum(1 for c in existing_contracts if c.status == ContractStatus.INVALID_PARAM)
    pre_rows = sum(int(c.row_count) for c in existing_contracts if c.status == ContractStatus.DONE)
    pending_contracts = _order_contracts_interleaved(
        expiry_id,
        [c for c in existing_contracts if c.status in (ContractStatus.PENDING, ContractStatus.FAILED)],
    )

    progress_state: dict[str, Any] = {
        "done": pre_done,
        "no_data": pre_no_data,
        "invalid": pre_invalid,
        "failed": 0,
        "rows": pre_rows,
        "phase": "download",
    }
    eta_estimator = RollingContractEtaEstimator(exp_start_mono)
    heartbeat_stop = asyncio.Event()
    log_interval = int(config.progress_log_interval_sec)

    async def _progress_heartbeat() -> None:
        if log_interval <= 0:
            return
        target_label = f"{underlying.exchange.value}:{underlying.root_name}:{expiry.expiry_date}"
        exp_label = (
            f"{tier_done_expiries + 1}/{tier_total_expiries}"
            if tier_total_expiries > 0
            else f"id={expiry_id}"
        )
        while not heartbeat_stop.is_set() and not stop_event.is_set():
            try:
                await asyncio.wait_for(heartbeat_stop.wait(), timeout=float(log_interval))
                return
            except asyncio.TimeoutError:
                pass
            if stop_event.is_set():
                return
            done_c = int(progress_state["done"])
            empty_c = int(progress_state["no_data"]) + int(progress_state["invalid"])
            fail_c = int(progress_state["failed"])
            finished_total = done_c + empty_c + fail_c
            rem_c = max(0, total_contracts - finished_total)
            pct = (
                min(100.0, (100.0 * float(finished_total)) / float(total_contracts))
                if total_contracts > 0
                else 100.0
            )
            _, eta_str = eta_estimator.update_and_estimate(
                limiter._monotonic(),
                rem_c,
                phase=str(progress_state["phase"]),
                paused=bool(getattr(client, "is_waiting_gate", False)),
            )
            rstats = limiter.get_rate_stats()
            logger.info(
                "[PROGRESS] tier=%d target=%s exp=%s contracts=%d/%d(%.1f%% data=%d empty=%d fail=%d) "
                "rows=%d req/s=%.2f req/min=%d day=%d/%d hits_429=%d/%d mem=%s eta_exp=%s",
                underlying.priority_tier,
                target_label,
                exp_label,
                finished_total,
                total_contracts,
                pct,
                done_c,
                empty_c,
                fail_c,
                int(progress_state["rows"]),
                rstats["req_per_sec"],
                rstats["req_per_min"],
                rstats["daily_used"],
                rstats["daily_cap"],
                rstats["hits_429"],
                rstats["max_hits"],
                format_memory_usage(),
                eta_str,
            )

    hb_task: Optional[asyncio.Task[None]] = (
        asyncio.create_task(_progress_heartbeat()) if log_interval > 0 else None
    )

    try:
        if pending_contracts:
            db.update_expiry_status(expiry_id, ExpiryStatus.IN_PROGRESS)
            eff_concurrency = (
                min(config.max_concurrency, config.mcx_max_concurrency)
                if underlying.exchange == Exchange.MCX
                else config.max_concurrency
            )
            if max_worker_override is not None:
                eff_concurrency = min(eff_concurrency, max(1, int(max_worker_override)))
            eff_concurrency = max(1, int(eff_concurrency))

            work_iter: Optional[Any] = iter(pending_contracts)
            active_workers = 0
            last_mem_log_mono: Optional[float] = None
            last_proactive_trim_mono: Optional[float] = None
            blackout_stopped = False
            adaptive_state = _AdaptiveChunkState(initial_cap_days=initial_split_cap_days)

            async def _wait_for_memory_headroom() -> None:
                nonlocal last_mem_log_mono, last_proactive_trim_mono
                waited = 0.0
                while not stop_event.is_set() and active_workers >= 1:
                    working_mib, limit_mib, cache_mib = get_container_memory_breakdown_mb()
                    if limit_mib is None or limit_mib <= 0.0:
                        return
                    soft_cap = _MEM_SOFT_FRACTION * limit_mib
                    total_cgroup_mib = working_mib + max(0.0, float(cache_mib or 0.0))
                    if working_mib < soft_cap:
                        if total_cgroup_mib >= (0.85 * limit_mib):
                            now_mono = limiter._monotonic()
                            if last_proactive_trim_mono is None or (now_mono - last_proactive_trim_mono) >= 10.0:
                                last_proactive_trim_mono = now_mono
                                gc.collect()
                                pa.default_memory_pool().release_unused()
                                trim_glibc_heap()
                        return
                    gc.collect()
                    pa.default_memory_pool().release_unused()
                    trim_glibc_heap()
                    working_mib, limit_mib, _ = get_container_memory_breakdown_mb()
                    if limit_mib is None or working_mib < soft_cap:
                        return
                    if waited >= _MEM_BACKPRESSURE_MAX_WAIT_SEC and working_mib < (_MEM_HARD_FRACTION * limit_mib):
                        return
                    now_mono = limiter._monotonic()
                    if last_mem_log_mono is None or (now_mono - last_mem_log_mono) >= 15.0:
                        last_mem_log_mono = now_mono
                        logger.warning(
                            "[MEM_PRESSURE] throttling contract pickup (active=%d mem=%s)",
                            active_workers,
                            format_memory_usage(),
                        )
                    if sleep_fn is not None:
                        res = sleep_fn(_MEM_BACKPRESSURE_POLL_SEC)
                        if inspect.isawaitable(res):
                            await res
                    else:
                        await asyncio.sleep(_MEM_BACKPRESSURE_POLL_SEC)
                    waited += _MEM_BACKPRESSURE_POLL_SEC

            async def _run_one_contract(contract: ContractRecord) -> Optional[ContractStatus]:
                if contract.contract_id is None:
                    raise ValueError(f"Contract {contract.contract_symbol!r} is missing contract_id")
                contract_id = int(contract.contract_id)
                _check_runtime_guards(config, limiter)

                db.update_contract_status(contract_id, ContractStatus.IN_PROGRESS)
                committed = False
                try:
                    splits_before = adaptive_state.total_splits
                    try:
                        status, row_count, min_ts, max_ts, chunks_fetched, err_msg = (
                            await fetch_and_stage_contract(
                                client,
                                contract,
                                underlying,
                                expiry_date,
                                floor_date,
                                config,
                                sdir,
                                stop_event=stop_event,
                                adaptive_state=adaptive_state,
                            )
                        )
                    except InvalidCandleDataError as exc:
                        bad_msg = f"Invalid candle data: {exc}"
                        logger.error("Corrupt candles in %s: %s", contract.contract_symbol, exc)
                        db.update_contract_status(
                            contract_id,
                            ContractStatus.FAILED,
                            row_count=0,
                            chunks_fetched=0,
                            error=bad_msg,
                        )
                        _append_missing_log(
                            config.missing_log_path,
                            underlying,
                            expiry,
                            contract,
                            ContractStatus.FAILED,
                            bad_msg,
                            limiter.now_ist(),
                        )
                        progress_state["failed"] += 1
                        eta_estimator.record_completion(limiter._monotonic())
                        committed = True
                        return ContractStatus.FAILED

                    if status == ContractStatus.PENDING:
                        return None

                    if status == ContractStatus.DONE:
                        db.update_contract_status(
                            contract_id,
                            ContractStatus.DONE,
                            row_count=row_count,
                            min_ts=min_ts,
                            max_ts=max_ts,
                            chunks_fetched=chunks_fetched,
                            error=None,
                        )
                        progress_state["done"] += 1
                        progress_state["rows"] += int(row_count)
                        if adaptive_state.total_splits == splits_before:
                            adaptive_state.record_clean_contract()
                        eta_estimator.record_completion(limiter._monotonic())
                        committed = True
                        if on_contract_committed is not None:
                            on_contract_committed()
                        return ContractStatus.DONE

                    db.update_contract_status(
                        contract_id,
                        status,
                        row_count=0,
                        min_ts=None,
                        max_ts=None,
                        chunks_fetched=chunks_fetched,
                        error=err_msg,
                    )
                    _append_missing_log(
                        config.missing_log_path,
                        underlying,
                        expiry,
                        contract,
                        status,
                        err_msg,
                        limiter.now_ist(),
                    )
                    if status == ContractStatus.NO_DATA:
                        progress_state["no_data"] += 1
                    elif status == ContractStatus.INVALID_PARAM:
                        progress_state["invalid"] += 1
                    elif status == ContractStatus.FAILED:
                        progress_state["failed"] += 1
                    eta_estimator.record_completion(limiter._monotonic())
                    committed = True
                    if on_contract_committed is not None:
                        on_contract_committed()
                    return status
                finally:
                    if not committed:
                        # Reset interrupted IN_PROGRESS contract cleanly back to PENDING.
                        db.update_contract_status(
                            contract_id,
                            ContractStatus.PENDING,
                            error="Interrupted prior to contract completion",
                        )

            async def _worker_loop() -> None:
                nonlocal active_workers, blackout_stopped
                while not stop_event.is_set() and not blackout_stopped:
                    if not ignore_market_hours and limiter.is_market_blackout_now():
                        blackout_stopped = True
                        return
                    await _wait_for_memory_headroom()
                    if stop_event.is_set() or blackout_stopped:
                        return
                    if not ignore_market_hours and limiter.is_market_blackout_now():
                        blackout_stopped = True
                        return
                    contract = next(work_iter, None)
                    if contract is None:
                        return
                    active_workers += 1
                    try:
                        await _run_one_contract(contract)
                    except UpstreamWindowYieldError:
                        if not ignore_market_hours and limiter.is_market_blackout_now():
                            blackout_stopped = True
                            return
                        raise
                    finally:
                        active_workers -= 1

            worker_tasks = [
                asyncio.create_task(_worker_loop())
                for _ in range(min(eff_concurrency, len(pending_contracts)))
            ]
            try:
                await asyncio.gather(*worker_tasks)
            except BaseException:
                for task in worker_tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*worker_tasks, return_exceptions=True)
                db.update_expiry_status(expiry_id, ExpiryStatus.PENDING)
                raise
            finally:
                worker_tasks.clear()
                work_iter = None

            if blackout_stopped:
                logger.info(
                    "Market-hours blackout started mid-expiry (%s:%s:%s); pausing cleanly with DONE shards saved.",
                    underlying.exchange.value,
                    underlying.root_name,
                    expiry.expiry_date,
                )

        remaining = db.get_contracts_for_expiry(
            expiry_id,
            [ContractStatus.PENDING, ContractStatus.IN_PROGRESS],
        )
        if stop_event.is_set() or remaining:
            db.update_expiry_status(expiry_id, ExpiryStatus.PENDING)
            return ExpiryStatus.PENDING

        failed = db.get_contracts_for_expiry(expiry_id, [ContractStatus.FAILED])
        if failed:
            db.update_expiry_status(expiry_id, ExpiryStatus.FAILED)
            logger.warning(
                "Expiry %s (%s, expiry_id=%d) marked FAILED due to %d failed contract(s); shards preserved.",
                underlying.root_name,
                expiry.expiry_date,
                expiry_id,
                len(failed),
            )
            return ExpiryStatus.FAILED

        progress_state["phase"] = "finalizing"
        pending_contracts.clear()
        remaining.clear()
        failed.clear()
        gc.collect()
        pa.default_memory_pool().release_unused()
        trim_glibc_heap()
        loop = asyncio.get_running_loop()
        executor = get_finalization_executor()
        finalized = await loop.run_in_executor(
            executor,
            lambda: finalize_expiry(db, config, underlying, expiry),
        )
        if not finalized:
            db.update_expiry_status(expiry_id, ExpiryStatus.PENDING)
            return ExpiryStatus.PENDING

        refreshed = db.get_expiry_by_id(expiry_id)
        final_status = refreshed.status if refreshed is not None else ExpiryStatus.FINALIZED
        elapsed = max(0.0, limiter._monotonic() - exp_start_mono)
        c_counts = _count_expiry_contract_outcomes(db, expiry_id)
        if final_status == ExpiryStatus.FINALIZED and refreshed is not None:
            size_mib = float(refreshed.file_size_bytes) / (1024.0 * 1024.0)
            b_per_row = (
                float(refreshed.file_size_bytes) / float(refreshed.total_rows)
                if refreshed.total_rows > 0
                else 0.0
            )
            sha_short = (refreshed.sha256 or "")[:12]
            logger.info(
                "[FINALIZED] tier=%d target=%s:%s:%s done=%d no_data=%d invalid=%d "
                "rows=%d size=%.2fMiB b_per_row=%.3f zstd=%d elapsed=%.1fs crc32=OK sha256=OK(%s) mem=%s",
                underlying.priority_tier,
                underlying.exchange.value,
                underlying.root_name,
                expiry.expiry_date,
                c_counts["contracts_done"],
                c_counts["contracts_no_data"],
                c_counts["contracts_invalid_param"],
                refreshed.total_rows,
                size_mib,
                b_per_row,
                config.parquet_zstd_level,
                elapsed,
                sha_short,
                format_memory_usage(),
            )
        elif final_status == ExpiryStatus.EMPTY:
            logger.info(
                "[FINALIZED] tier=%d target=%s:%s:%s status=EMPTY done=0 no_data=%d invalid=%d "
                "rows=0 elapsed=%.1fs mem=%s",
                underlying.priority_tier,
                underlying.exchange.value,
                underlying.root_name,
                expiry.expiry_date,
                c_counts["contracts_no_data"],
                c_counts["contracts_invalid_param"],
                elapsed,
                format_memory_usage(),
            )
        return final_status
    finally:
        heartbeat_stop.set()
        if hb_task is not None:
            hb_task.cancel()
            await asyncio.gather(hb_task, return_exceptions=True)


async def canary_wakeup_probe(
    client: FyersDataClient,
    symbol: str = "NSE:NIFTY50-INDEX",
    probe_date: Optional[date] = None,
) -> bool:
    """Fire 1 single canary request after quota sleep; return False if FYERS still returns -429."""
    target_date = probe_date or (client._limiter.now_ist().date() - timedelta(days=1))
    date_str = target_date.isoformat()
    status, _, _, msg = await client.get_expiry_dates(symbol, date_str, date_str)
    if status == ErrorClass.RATE_LIMITED:
        logger.warning("Canary wake-up probe hit rate limit (%s); sleeping 30m before retry.", msg)
        return False
    logger.info("Canary wake-up probe succeeded with status=%s; releasing workers.", status.value)
    return True


def _seconds_until_ist_midnight(now_ist: datetime, buffer_sec: float = 300.0) -> float:
    next_day = datetime(
        now_ist.year,
        now_ist.month,
        now_ist.day,
        tzinfo=now_ist.tzinfo,
    ) + timedelta(days=1)
    return max(60.0, (next_day - now_ist).total_seconds() + buffer_sec)


async def _idle_until_pause_cleared(
    limiter: ThreeTierRateLimiter,
    stop_event: asyncio.Event,
    *,
    poll_interval: float,
    sleep_fn: Optional[Callable[[float], Awaitable[None]]],
    config: Optional[AppConfig] = None,
    auth: Optional[Any] = None,
) -> None:
    log_interval = (
        int(config.idle_log_interval_sec)
        if config is not None
        else int(limiter._config.idle_log_interval_sec)
    )
    last_log_mono: Optional[float] = None
    while not stop_event.is_set():
        pause_reason = limiter.pause_file_reason()
        if pause_reason is None:
            if auth is not None and hasattr(auth, "clear_fatal_error"):
                auth.clear_fatal_error()
            if config is None:
                if last_log_mono is not None:
                    logger.info("[PAUSED] exited reason=pause_cleared mem=%s", format_memory_usage())
                return
            try:
                _check_runtime_guards(config, limiter, check_disk=True)
                if last_log_mono is not None:
                    logger.info("[PAUSED] exited reason=pause_cleared mem=%s", format_memory_usage())
                return
            except DiskSpaceLowError as exc:
                pause_reason = str(exc)

        now_mono = limiter._monotonic()
        if last_log_mono is None or (
            log_interval > 0 and (now_mono - last_log_mono) >= float(log_interval)
        ):
            last_log_mono = now_mono
            logger.warning(
                "[PAUSED] reason=%s check_every=%.0fs mem=%s",
                pause_reason or "PAUSE active",
                float(poll_interval),
                format_memory_usage(),
            )
        await _sleep_interruptible(
            poll_interval,
            stop_event,
            poll_interval=poll_interval if sleep_fn is not None else _SIGTERM_STEP_SEC,
            sleep_fn=sleep_fn,
        )


def _normalize_target_tiers(tiers: Optional[Sequence[int]]) -> list[int]:
    valid_tiers = {int(t) for t in PriorityTier}
    if tiers is None:
        return sorted(valid_tiers)
    selected = sorted({int(t) for t in tiers})
    invalid = [t for t in selected if t not in valid_tiers]
    if invalid:
        raise ValueError(f"Invalid priority tier(s): {invalid}; valid range is 1..5")
    return selected


def _count_expiry_contract_outcomes(db: StateDB, expiry_id: int) -> dict[str, int]:
    all_contracts = db.get_contracts_for_expiry(
        expiry_id,
        [
            ContractStatus.DONE,
            ContractStatus.NO_DATA,
            ContractStatus.INVALID_PARAM,
            ContractStatus.FAILED,
        ],
    )
    counts = {
        "contracts_done": 0,
        "contracts_no_data": 0,
        "contracts_invalid_param": 0,
        "contracts_failed": 0,
    }
    for contract in all_contracts:
        if contract.status == ContractStatus.DONE:
            counts["contracts_done"] += 1
        elif contract.status == ContractStatus.NO_DATA:
            counts["contracts_no_data"] += 1
        elif contract.status == ContractStatus.INVALID_PARAM:
            counts["contracts_invalid_param"] += 1
        elif contract.status == ContractStatus.FAILED:
            counts["contracts_failed"] += 1
    return counts


async def run_download_loop(
    client: FyersDataClient,
    db: StateDB,
    config: AppConfig,
    tiers: Optional[Sequence[int]] = None,
    max_expiries: Optional[int] = None,
    ignore_market_hours: bool = False,
    stop_event: Optional[asyncio.Event] = None,
    *,
    idle_on_guards: bool = False,
    sleep_fn: Optional[Callable[[float], Awaitable[None]]] = None,
    max_worker_override: Optional[int] = None,
    on_contract_committed: Optional[Callable[[], None]] = None,
    on_expiry_completed: Optional[Callable[[ExpiryStatus], None]] = None,
) -> dict[str, int]:
    """Execute prioritized pending expiry downloads with disk/PAUSE/blackout/quota protection."""
    if max_expiries is not None and max_expiries < 0:
        raise ValueError(f"max_expiries must be >= 0, got {max_expiries}")

    target_tiers = _normalize_target_tiers(tiers)
    effective_stop = stop_event if stop_event is not None else asyncio.Event()
    limiter = client._limiter
    client.bind_runtime(
        stop_event=effective_stop,
        ignore_market_hours=ignore_market_hours,
        proactive_auth_check_fn=lambda: (
            db.get_meta("proactive_refresh_ist_date") != limiter.now_ist().date().isoformat()
            and getattr(client._auth, "proactive_refresh_ist_date", None) != limiter.now_ist().date().isoformat()
        ),
    )

    configure_arrow_runtime()
    db.set_meta("include_greeks_stocks", "true" if config.include_greeks_stocks else "false")
    sweep_orphan_tmp_files(config.parquet_dir, config.staging_dir)
    stale_contracts, stale_expiries = db.reset_stale_in_progress()
    if stale_contracts or stale_expiries:
        logger.info(
            "Startup recovery reset %d IN_PROGRESS contract(s) and %d IN_PROGRESS expiry(s) to PENDING.",
            stale_contracts,
            stale_expiries,
        )
    cleanup_stale_staging_dirs(db, config.staging_dir)

    stats: dict[str, int] = {
        "expiries_finalized": 0,
        "expiries_empty": 0,
        "expiries_failed": 0,
        "expiries_reset": 0,
        "contracts_done": 0,
        "contracts_no_data": 0,
        "contracts_invalid_param": 0,
        "contracts_failed": 0,
        "stopped_blackout": 0,
    }

    last_backup_ist_date: Optional[str] = None
    self_heal_attempts: dict[int, int] = {}
    timeout_heal_attempts: dict[int, int] = {}
    expiries_completed = 0
    pause_poll_sec = _LIVE_PAUSE_POLL_INTERVAL_SEC if sleep_fn is None else _PAUSE_POLL_INTERVAL_SEC
    idle_log_interval = int(config.idle_log_interval_sec)

    try:
        for tier_val in target_tiers:
            while not effective_stop.is_set():
                if max_expiries is not None and expiries_completed >= max_expiries:
                    return stats

                try:
                    _check_runtime_guards(config, limiter, check_disk=True)

                    if not ignore_market_hours and limiter.is_market_blackout_now():
                        if not idle_on_guards:
                            logger.warning("Market-hours blackout active (IST); stopping download loop cleanly.")
                            stats["stopped_blackout"] = 1
                            return stats

                        today_str = limiter.now_ist().date().isoformat()
                        maint_status = f"OK({today_str})" if last_backup_ist_date == today_str else "PENDING"
                        if last_backup_ist_date != today_str:
                            _check_runtime_guards(config, limiter, check_disk=True)
                            try:
                                if not db.quick_check():
                                    logger.critical(
                                        "CRITICAL: PRAGMA quick_check failed before blackout backup; refusing backup."
                                    )
                                    maint_status = "QUICK_CHECK_FAILED"
                                else:
                                    db.backup_gzip(config.backups_dir, keep_last=3)
                                    db.checkpoint_wal_truncate()
                                    last_backup_ist_date = today_str
                                    maint_status = f"OK({today_str})"
                            except Exception as exc:
                                logger.error("Pre-blackout SQLite backup failed: %s", exc)
                                maint_status = "FAILED"
                        wait_sec = limiter.seconds_until_window_open()
                        resume_str = config.market_pause_end_ist.strftime("%H:%M IST")
                        await _sleep_with_heartbeat(
                            wait_sec,
                            effective_stop,
                            heartbeat_interval_sec=idle_log_interval,
                            heartbeat_fn=lambda rem: (
                                f"[BLACKOUT] resume={resume_str} remaining={rem:.0f}s "
                                f"maintenance={maint_status} mem={format_memory_usage()}"
                            ),
                            exit_log_fn=lambda: (
                                f"[BLACKOUT] exited resume={resume_str} mem={format_memory_usage()}"
                            ),
                            poll_interval=pause_poll_sec,
                            sleep_fn=sleep_fn,
                            log_immediately=True,
                        )
                        continue

                    if not ignore_market_hours and limiter.is_auth_window_now():
                        if idle_on_guards:
                            today_str = limiter.now_ist().date().isoformat()
                            auth_done_today = (
                                db.get_meta("proactive_refresh_ist_date") == today_str
                                or client._auth.proactive_refresh_ist_date == today_str
                            )
                            if not auth_done_today:
                                auth_wait = limiter.seconds_until_auth_window_ends()
                                logger.info(
                                    "[AUTH] Proactive refresh window active; idling %.0fs before TOTP refresh.",
                                    auth_wait,
                                )
                                await _sleep_interruptible(
                                    auth_wait,
                                    effective_stop,
                                    poll_interval=_PAUSE_POLL_INTERVAL_SEC,
                                    sleep_fn=sleep_fn,
                                )
                                if effective_stop.is_set():
                                    return stats
                                await client._auth.refresh_access_token(
                                    client.http_client,
                                    failed_token=client._auth.current_access_token,
                                )
                                db.set_meta("proactive_refresh_ist_date", today_str)
                                client._auth.mark_proactive_refresh_done(today_str)
                                continue

                    await client.ensure_fresh_token_if_stale()

                    pending = db.get_next_pending_expiries(tier=tier_val, limit=1)
                    if not pending:
                        break

                    expiry = pending[0]
                    if expiry.expiry_id is None:
                        raise ValueError(f"Pending expiry {expiry.expiry_date!r} missing expiry_id")

                    underlying = db.get_underlying_by_id(expiry.underlying_id)
                    if underlying is None:
                        raise ValueError(
                            f"Underlying id={expiry.underlying_id} missing for expiry_id={expiry.expiry_id}"
                        )

                    tier_done_exp, tier_total_exp = db.get_tier_expiry_progress(tier=tier_val)
                    tail_retry_cap = 14 if timeout_heal_attempts.get(expiry.expiry_id, 0) > 0 else None
                    outcome = await process_expiry(
                        client,
                        db,
                        config,
                        underlying,
                        expiry,
                        effective_stop,
                        tier_done_expiries=tier_done_exp,
                        tier_total_expiries=tier_total_exp,
                        ignore_market_hours=ignore_market_hours,
                        max_worker_override=max_worker_override,
                        sleep_fn=sleep_fn,
                        on_contract_committed=on_contract_committed,
                        initial_split_cap_days=tail_retry_cap,
                    )

                    if outcome == ExpiryStatus.PENDING:
                        if effective_stop.is_set():
                            return stats
                        # finalize_expiry() reset broken/missing staging shards -> allow 1 clean self-heal pass.
                        attempts = self_heal_attempts.get(expiry.expiry_id, 0) + 1
                        self_heal_attempts[expiry.expiry_id] = attempts
                        stats["expiries_reset"] += 1
                        if attempts > 1:
                            db.update_expiry_status(expiry.expiry_id, ExpiryStatus.FAILED)
                            stats["expiries_failed"] += 1
                            expiries_completed += 1
                        continue

                    if outcome == ExpiryStatus.FAILED and timeout_heal_attempts.get(expiry.expiry_id, 0) < 1:
                        failed_rows = db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.FAILED])
                        timeout_only = bool(failed_rows) and all(
                            "timeout" in (c.last_error or "").lower() for c in failed_rows
                        )
                        if timeout_only:
                            timeout_heal_attempts[expiry.expiry_id] = 1
                            reset_ids = [int(c.contract_id) for c in failed_rows if c.contract_id is not None]
                            logger.warning(
                                "[SELF_HEAL] Retrying %d timeout-failed contract(s) for %s:%s:%s with <=14d chunks (preserving DONE shards).",
                                len(reset_ids),
                                underlying.exchange.value,
                                underlying.root_name,
                                expiry.expiry_date,
                            )
                            db.reset_contracts_to_pending(
                                reset_ids, error="Auto-retry after timeout exhaustion"
                            )
                            db.update_expiry_status(expiry.expiry_id, ExpiryStatus.PENDING)
                            await client._rotate_client("timeout self-heal")
                            await _sleep_interruptible(
                                5.0,
                                effective_stop,
                                poll_interval=pause_poll_sec,
                                sleep_fn=sleep_fn,
                            )
                            continue

                    c_counts = _count_expiry_contract_outcomes(db, expiry.expiry_id)
                    for key, val in c_counts.items():
                        stats[key] += val

                    if outcome == ExpiryStatus.FINALIZED:
                        stats["expiries_finalized"] += 1
                    elif outcome == ExpiryStatus.EMPTY:
                        stats["expiries_empty"] += 1
                    elif outcome == ExpiryStatus.FAILED:
                        stats["expiries_failed"] += 1

                    if on_expiry_completed is not None:
                        on_expiry_completed(outcome)
                    expiries_completed += 1

                except (UpstreamWindowYieldError, UpstreamShutdownError) as win_exc:
                    limiter.flush_daily_counter()
                    if isinstance(win_exc, UpstreamShutdownError) or effective_stop.is_set():
                        return stats
                    logger.info("Yielding wait gate cleanly to active IST window: %s", win_exc)
                    continue

                except AuthFatalError as exc:
                    reason = f"FATAL AUTH ERROR: {exc}"
                    logger.critical("ANTI-LOCKOUT HALT (never restarting): %s", reason)
                    limiter.write_pause_file(reason)
                    limiter.flush_daily_counter()
                    if not idle_on_guards:
                        raise
                    await _idle_until_pause_cleared(
                        limiter,
                        effective_stop,
                        poll_interval=pause_poll_sec,
                        sleep_fn=sleep_fn,
                        config=config,
                        auth=client._auth,
                    )

                except DiskSpaceLowError:
                    limiter.flush_daily_counter()
                    if not idle_on_guards:
                        raise
                    await _idle_until_pause_cleared(
                        limiter,
                        effective_stop,
                        poll_interval=pause_poll_sec,
                        sleep_fn=sleep_fn,
                        config=config,
                        auth=client._auth,
                    )

                except PipelinePausedError:
                    limiter.flush_daily_counter()
                    if not idle_on_guards:
                        raise
                    await _idle_until_pause_cleared(
                        limiter,
                        effective_stop,
                        poll_interval=pause_poll_sec,
                        sleep_fn=sleep_fn,
                        config=config,
                        auth=client._auth,
                    )

                except DailyQuotaExhaustedError as exc:
                    limiter.flush_daily_counter()
                    if not idle_on_guards:
                        raise
                    sleep_sec = _seconds_until_ist_midnight(limiter.now_ist())
                    logger.warning("%s; sleeping %.0fs until IST midnight rollover + canary.", exc, sleep_sec)
                    await _sleep_with_heartbeat(
                        sleep_sec,
                        effective_stop,
                        heartbeat_interval_sec=idle_log_interval,
                        heartbeat_fn=lambda rem: (
                            f"[IDLE] reason=DAILY_QUOTA_EXHAUSTED next_check=midnight_canary "
                            f"remaining={rem:.0f}s mem={format_memory_usage()}"
                        ),
                        exit_log_fn=lambda: (
                            f"[IDLE] exited reason=DAILY_QUOTA_EXHAUSTED mem={format_memory_usage()}"
                        ),
                        poll_interval=pause_poll_sec,
                        sleep_fn=sleep_fn,
                        log_immediately=True,
                    )
                    if effective_stop.is_set():
                        return stats
                    while not effective_stop.is_set():
                        ok = await canary_wakeup_probe(client)
                        if ok:
                            break
                        await _sleep_with_heartbeat(
                            _CANARY_429_SLEEP_SEC,
                            effective_stop,
                            heartbeat_interval_sec=int(config.progress_log_interval_sec),
                            heartbeat_fn=lambda rem: (
                                f"[COOLDOWN] remaining={rem:.0f}s reason=CANARY_429_BACKOFF mem={format_memory_usage()}"
                            ),
                            poll_interval=pause_poll_sec,
                            sleep_fn=sleep_fn,
                            log_immediately=True,
                        )
    finally:
        limiter.flush_daily_counter()

    return stats
