"""Step 8: Async backward-walking downloader, 1D gap probe, disk/PAUSE guards, and off-loop executor."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import date, datetime, timedelta, timezone
import inspect
import logging
import re
import threading
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional, Sequence

from src.auth import AuthFatalError
from src.config import AppConfig, PriorityTier, exchange_floor_date
from src.http_client import FyersDataClient
from src.models import (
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
    InvalidCandleDataError,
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

_NSE_BSE_CHUNK_DAYS = 99
_CHUNKS_OVERLAP_DAYS = 1
_PROBE_1D_MAX_DAYS = 365
_PAUSE_POLL_INTERVAL_SEC = 5.0
_FATAL_IDLE_INTERVAL_SEC = 60.0
_CANARY_429_SLEEP_SEC = 1800.0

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
        step = min(remaining, max(0.05, float(poll_interval)))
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


async def _fetch_1m_span(
    client: FyersDataClient,
    contract: ContractRecord,
    span_start: date,
    span_end: date,
    *,
    chunk_days: int,
    include_greeks: bool,
    dedup_rows: dict[int, tuple[Any, ...]],
    queried_windows: set[tuple[date, date]],
    stop_event: Optional[asyncio.Event] = None,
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
        queried_windows.add((sub_start, sub_end))
        res = await client.get_expired_candles(
            contract.contract_symbol,
            sub_start.isoformat(),
            sub_end.isoformat(),
            include_greeks=include_greeks,
            resolution="1",
        )
        fetched += 1
        if res.status == ErrorClass.PERMANENT_INVALID:
            return (
                ContractStatus.INVALID_PARAM,
                fetched,
                res.message or f"PERMANENT_INVALID (code={res.raw_code})",
            )
        if res.status in (ErrorClass.TRANSIENT, ErrorClass.RATE_LIMITED):
            return (
                ContractStatus.FAILED,
                fetched,
                res.message or f"{res.status.value} (code={res.raw_code})",
            )
        if res.status == ErrorClass.SUCCESS and res.rows:
            _merge_candle_rows(dedup_rows, res.rows)
    return None, fetched, None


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
    chunk_days = config.mcx_chunk_days if underlying.exchange == Exchange.MCX else _NSE_BSE_CHUNK_DAYS
    include_greeks = bool(
        contract.supports_greeks
        and contract.instrument_type == InstrumentType.OPT
        and underlying.exchange != Exchange.MCX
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
            [],
            0,
            f"Expiry {expiry_date.isoformat()} precedes floor {floor_date.isoformat()}",
        )

    dedup_rows: dict[int, tuple[Any, ...]] = {}
    queried_windows: set[tuple[date, date]] = set()
    chunks_fetched = 0
    probe_gap_eligible = _is_gap_probe_eligible(contract, underlying.root_name)

    idx = 0
    while idx < len(chunks):
        if stop_event is not None and stop_event.is_set():
            return ContractStatus.PENDING, [], chunks_fetched, "Stopped by shutdown event"

        cur_start, cur_end = chunks[idx]
        if (cur_start, cur_end) in queried_windows:
            idx += 1
            continue
        queried_windows.add((cur_start, cur_end))

        res = await client.get_expired_candles(
            contract.contract_symbol,
            cur_start.isoformat(),
            cur_end.isoformat(),
            include_greeks=include_greeks,
            resolution="1",
        )
        chunks_fetched += 1

        if res.status == ErrorClass.PERMANENT_INVALID:
            return (
                ContractStatus.INVALID_PARAM,
                [],
                chunks_fetched,
                res.message or f"PERMANENT_INVALID (code={res.raw_code})",
            )

        if res.status in (ErrorClass.TRANSIENT, ErrorClass.RATE_LIMITED):
            return (
                ContractStatus.FAILED,
                [],
                chunks_fetched,
                res.message or f"{res.status.value} (code={res.raw_code})",
            )

        if res.status == ErrorClass.SUCCESS and res.rows:
            _merge_candle_rows(dedup_rows, res.rows)
            idx += 1
            continue

        # res.status is NO_DATA (or SUCCESS with 0 rows)
        if idx == 0:
            if not probe_gap_eligible:
                return (
                    ContractStatus.NO_DATA,
                    [],
                    chunks_fetched,
                    res.message or "NO_DATA on weekly option",
                )
            probe_start = max(floor_date, expiry_date - timedelta(days=_PROBE_1D_MAX_DAYS))
            probe_end = expiry_date
        else:
            # Already have recent candles from chunks[0..idx-1]. If cur_start == floor_date,
            # there is no earlier history to probe.
            if cur_start <= floor_date:
                break
            probe_end = cur_start - timedelta(days=1)
            probe_start = max(floor_date, probe_end - timedelta(days=_PROBE_1D_MAX_DAYS - 1))

        probe = await client.get_expired_candles(
            contract.contract_symbol,
            probe_start.isoformat(),
            probe_end.isoformat(),
            include_greeks=False,
            resolution="1D",
        )
        chunks_fetched += 1

        if probe.status == ErrorClass.PERMANENT_INVALID:
            return (
                ContractStatus.INVALID_PARAM,
                [],
                chunks_fetched,
                probe.message or f"1D probe PERMANENT_INVALID (code={probe.raw_code})",
            )
        if probe.status in (ErrorClass.TRANSIENT, ErrorClass.RATE_LIMITED):
            return (
                ContractStatus.FAILED,
                [],
                chunks_fetched,
                probe.message or f"1D probe {probe.status.value} (code={probe.raw_code})",
            )
        if probe.status == ErrorClass.NO_DATA or not probe.rows:
            if idx == 0:
                return (
                    ContractStatus.NO_DATA,
                    [],
                    chunks_fetched,
                    probe.message or res.message or "NO_DATA after 1D probe",
                )
            break

        daily_dates = [_ist_date_from_epoch(row[0]) for row in probe.rows if row]
        if not daily_dates:
            if idx == 0:
                return ContractStatus.NO_DATA, [], chunks_fetched, "NO_DATA (empty daily bars)"
            break

        span_start = max(floor_date, min(daily_dates))
        span_end = min(probe_end, max(daily_dates))
        if span_start > span_end:
            if idx == 0:
                return ContractStatus.NO_DATA, [], chunks_fetched, "NO_DATA outside probed window"
            break

        fail_status, extra_fetched, fail_err = await _fetch_1m_span(
            client,
            contract,
            span_start,
            span_end,
            chunk_days=chunk_days,
            include_greeks=include_greeks,
            dedup_rows=dedup_rows,
            queried_windows=queried_windows,
            stop_event=stop_event,
        )
        chunks_fetched += extra_fetched
        if fail_status is not None:
            return fail_status, [], chunks_fetched, fail_err

        # If activity continued all the way to the oldest edge of a 365d probe and
        # floor_date lies even further back, allow subsequent chunks strictly before probe_start.
        if probe_start > floor_date and span_start <= probe_start + timedelta(days=5):
            while idx < len(chunks) and chunks[idx][0] >= probe_start:
                idx += 1
            if idx >= len(chunks):
                break
            continue
        break

    if not dedup_rows:
        return ContractStatus.NO_DATA, [], chunks_fetched, "NO_DATA (zero candles across contract span)"

    sorted_rows = [dedup_rows[ts] for ts in sorted(dedup_rows.keys())]
    return ContractStatus.DONE, sorted_rows, chunks_fetched, None


async def process_expiry(
    client: FyersDataClient,
    db: StateDB,
    config: AppConfig,
    underlying: UnderlyingRecord,
    expiry: ExpiryRecord,
    stop_event: asyncio.Event,
) -> ExpiryStatus:
    """Download pending contracts for ``expiry`` and finalize via dedicated 1-worker executor."""
    if expiry.expiry_id is None:
        raise ValueError(f"ExpiryRecord {expiry.expiry_date!r} is missing expiry_id")

    configure_arrow_runtime()

    expiry_id = int(expiry.expiry_id)
    expiry_date = date.fromisoformat(expiry.expiry_date)
    floor_date = exchange_floor_date(underlying.exchange)
    limiter = client._limiter
    sdir = expiry_staging_dir(config.staging_dir, expiry_id)

    _check_runtime_guards(config, limiter)
    if stop_event.is_set():
        db.update_expiry_status(expiry_id, ExpiryStatus.PENDING)
        return ExpiryStatus.PENDING

    pending_contracts = db.get_contracts_for_expiry(
        expiry_id,
        [ContractStatus.PENDING, ContractStatus.FAILED],
    )

    if pending_contracts:
        db.update_expiry_status(expiry_id, ExpiryStatus.IN_PROGRESS)
        eff_concurrency = (
            min(config.max_concurrency, config.mcx_max_concurrency)
            if underlying.exchange == Exchange.MCX
            else config.max_concurrency
        )
        sem = asyncio.Semaphore(max(1, int(eff_concurrency)))

        async def _run_one_contract(contract: ContractRecord) -> Optional[ContractStatus]:
            if contract.contract_id is None:
                raise ValueError(f"Contract {contract.contract_symbol!r} is missing contract_id")
            contract_id = int(contract.contract_id)

            async with sem:
                if stop_event.is_set():
                    return None
                _check_runtime_guards(config, limiter)

                db.update_contract_status(contract_id, ContractStatus.IN_PROGRESS)
                committed = False
                try:
                    status, rows, chunks_fetched, err_msg = await fetch_single_contract(
                        client,
                        contract,
                        underlying,
                        expiry_date,
                        floor_date,
                        config,
                        stop_event=stop_event,
                    )

                    if status == ContractStatus.PENDING:
                        return None

                    if status == ContractStatus.DONE:
                        try:
                            _, row_count, min_ts, max_ts = write_contract_staging_shard(
                                sdir,
                                contract,
                                rows,
                            )
                        except InvalidCandleDataError as exc:
                            bad_msg = f"Invalid candle data: {exc}"
                            logger.error("Corrupt candles in %s: %s", contract.contract_symbol, exc)
                            db.update_contract_status(
                                contract_id,
                                ContractStatus.FAILED,
                                row_count=0,
                                chunks_fetched=chunks_fetched,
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
                            committed = True
                            return ContractStatus.FAILED

                        db.update_contract_status(
                            contract_id,
                            ContractStatus.DONE,
                            row_count=row_count,
                            min_ts=min_ts,
                            max_ts=max_ts,
                            chunks_fetched=chunks_fetched,
                            error=None,
                        )
                        committed = True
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
                    committed = True
                    return status
                finally:
                    if not committed:
                        # Reset interrupted IN_PROGRESS contract cleanly back to PENDING.
                        db.update_contract_status(
                            contract_id,
                            ContractStatus.PENDING,
                            error="Interrupted prior to contract completion",
                        )

        tasks = [asyncio.create_task(_run_one_contract(c)) for c in pending_contracts]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            db.update_expiry_status(expiry_id, ExpiryStatus.PENDING)
            raise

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
    if refreshed is not None:
        return refreshed.status
    return ExpiryStatus.FINALIZED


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
) -> None:
    while not stop_event.is_set():
        if limiter.pause_file_reason() is None:
            if config is None:
                return
            try:
                _check_runtime_guards(config, limiter, check_disk=True)
                return
            except DiskSpaceLowError:
                pass
        await _sleep_interruptible(
            poll_interval,
            stop_event,
            poll_interval=_PAUSE_POLL_INTERVAL_SEC,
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
) -> dict[str, int]:
    """Execute prioritized pending expiry downloads with disk/PAUSE/blackout/quota protection."""
    if max_expiries is not None and max_expiries < 0:
        raise ValueError(f"max_expiries must be >= 0, got {max_expiries}")

    target_tiers = _normalize_target_tiers(tiers)
    effective_stop = stop_event if stop_event is not None else asyncio.Event()
    limiter = client._limiter

    configure_arrow_runtime()
    sweep_orphan_tmp_files(config.parquet_dir, config.staging_dir)
    stale_contracts, stale_expiries = db.reset_stale_in_progress()
    if stale_contracts or stale_expiries:
        logger.info(
            "Startup recovery reset %d IN_PROGRESS contract(s) and %d IN_PROGRESS expiry(s) to PENDING.",
            stale_contracts,
            stale_expiries,
        )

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
    expiries_completed = 0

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
                        if last_backup_ist_date != today_str:
                            try:
                                db.backup_gzip(config.backups_dir, keep_last=3)
                                last_backup_ist_date = today_str
                            except Exception as exc:
                                logger.error("Pre-blackout SQLite backup failed: %s", exc)
                        wait_sec = limiter.seconds_until_window_open()
                        logger.info("Market-hours blackout active; idling for %.0fs until open window.", wait_sec)
                        await _sleep_interruptible(
                            wait_sec,
                            effective_stop,
                            poll_interval=_PAUSE_POLL_INTERVAL_SEC,
                            sleep_fn=sleep_fn,
                        )
                        continue

                    if not ignore_market_hours and limiter.is_auth_window_now():
                        if idle_on_guards:
                            auth_wait = limiter.seconds_until_auth_window_ends()
                            logger.info("Proactive auth refresh window active; idling %.0fs.", auth_wait)
                            await _sleep_interruptible(
                                auth_wait,
                                effective_stop,
                                poll_interval=_PAUSE_POLL_INTERVAL_SEC,
                                sleep_fn=sleep_fn,
                            )
                            await client._auth.refresh_access_token(client.http_client)
                            continue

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

                    outcome = await process_expiry(
                        client,
                        db,
                        config,
                        underlying,
                        expiry,
                        effective_stop,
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

                    c_counts = _count_expiry_contract_outcomes(db, expiry.expiry_id)
                    for key, val in c_counts.items():
                        stats[key] += val

                    if outcome == ExpiryStatus.FINALIZED:
                        stats["expiries_finalized"] += 1
                    elif outcome == ExpiryStatus.EMPTY:
                        stats["expiries_empty"] += 1
                    elif outcome == ExpiryStatus.FAILED:
                        stats["expiries_failed"] += 1

                    expiries_completed += 1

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
                        poll_interval=_FATAL_IDLE_INTERVAL_SEC,
                        sleep_fn=sleep_fn,
                    )

                except DiskSpaceLowError:
                    limiter.flush_daily_counter()
                    if not idle_on_guards:
                        raise
                    await _idle_until_pause_cleared(
                        limiter,
                        effective_stop,
                        poll_interval=_FATAL_IDLE_INTERVAL_SEC,
                        sleep_fn=sleep_fn,
                        config=config,
                    )

                except PipelinePausedError:
                    limiter.flush_daily_counter()
                    if not idle_on_guards:
                        raise
                    await _idle_until_pause_cleared(
                        limiter,
                        effective_stop,
                        poll_interval=_PAUSE_POLL_INTERVAL_SEC,
                        sleep_fn=sleep_fn,
                    )

                except DailyQuotaExhaustedError as exc:
                    limiter.flush_daily_counter()
                    if not idle_on_guards:
                        raise
                    sleep_sec = _seconds_until_ist_midnight(limiter.now_ist())
                    logger.warning("%s; sleeping %.0fs until IST midnight rollover + canary.", exc, sleep_sec)
                    await _sleep_interruptible(
                        sleep_sec,
                        effective_stop,
                        poll_interval=_PAUSE_POLL_INTERVAL_SEC,
                        sleep_fn=sleep_fn,
                    )
                    if effective_stop.is_set():
                        return stats
                    while not effective_stop.is_set():
                        ok = await canary_wakeup_probe(client)
                        if ok:
                            break
                        await _sleep_interruptible(
                            _CANARY_429_SLEEP_SEC,
                            effective_stop,
                            poll_interval=_PAUSE_POLL_INTERVAL_SEC,
                            sleep_fn=sleep_fn,
                        )
    finally:
        limiter.flush_daily_counter()

    return stats
