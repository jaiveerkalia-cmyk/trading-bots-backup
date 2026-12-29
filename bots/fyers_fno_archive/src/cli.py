"""Step 9: CLI commands, continuous orchestrator loop, Dozzle logging, and graceful shutdown."""

from __future__ import annotations

import argparse
import asyncio
import base64
from datetime import datetime, timedelta, timezone
import getpass
import json
import logging
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import sys
from typing import Any, Awaitable, Callable, Iterable, Optional, Sequence

from src.auth import AuthFatalError, AuthManager, _redact_secrets
from src.config import AppConfig, PriorityTier, format_memory_usage, load_config
from src.discovery import DiscoveryWindowPausedError, run_discovery_pipeline
from src.downloader import (
    _CANARY_429_SLEEP_SEC,
    _FATAL_IDLE_INTERVAL_SEC,
    _PAUSE_POLL_INTERVAL_SEC,
    _SIGTERM_STEP_SEC,
    _seconds_until_ist_midnight,
    _sleep_with_heartbeat,
    canary_wakeup_probe,
    check_free_disk_gb,
    get_finalization_executor,
    run_download_loop,
)
from src.http_client import FyersDataClient, UpstreamShutdownError, UpstreamWindowYieldError
from src.models import ContractStatus, ExpiryStatus
from src.parquet_writer import (
    cleanup_stale_staging_dirs,
    configure_arrow_runtime,
    expiry_staging_dir,
    sweep_orphan_tmp_files,
)
from src.rate_limiter import (
    DailyQuotaExhaustedError,
    DiskSpaceLowError,
    PipelinePausedError,
    ThreeTierRateLimiter,
)
from src.state_db import DatabaseIntegrityError, StateDB

try:
    from zoneinfo import ZoneInfo

    _IST_TZ: Any = ZoneInfo("Asia/Kolkata")
except Exception:  # pragma: no cover - fallback when tzdata is unavailable
    _IST_TZ = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")

logger = logging.getLogger(__name__)

_THIRD_PARTY_WARNING_LOGGERS: tuple[str, ...] = ("httpx", "httpcore", "hpack")
_DEFAULT_CONTINUOUS_POLL_SEC = 300.0
_WATCHDOG_MIN_SUSTAINED_UPTIME_SEC = 900.0
_WATCHDOG_MIN_FINALIZED_EXPIRIES = 3
_WATCHDOG_WINDOW_SEC = 3600.0
_WATCHDOG_MAX_STREAK = 4
_AUTH_HEADER_SECRET_RE = re.compile(r"([A-Za-z0-9]+-(?:100|200):)[^\s\"',}]+")
_KV_SECRET_RE = re.compile(
    r'("?(?:access_token|secret_key|totp_key|fyers_pin|pin|request_key)"?\s*[:=]\s*"?)[^"\s,}\']+',
    re.IGNORECASE,
)
_SHA256_HEX_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_ORIGINAL_CHECK_FREE_DISK_GB = check_free_disk_gb


class SecretRedactingFilter(logging.Filter):
    """Logging filter that strips configured FYERS secrets and tokens before emission."""

    def __init__(self, secrets: Iterable[Optional[str]] = ()) -> None:
        super().__init__()
        self._secrets: list[str] = []
        self.add_secrets(secrets)

    def add_secrets(self, secrets: Iterable[Optional[str]]) -> None:
        seen = set(self._secrets)
        for item in secrets:
            if isinstance(item, str):
                cleaned = item.strip()
                if len(cleaned) >= 3 and cleaned not in seen:
                    seen.add(cleaned)
                    self._secrets.append(cleaned)
        self._secrets.sort(key=len, reverse=True)

    def sanitize(self, text: str) -> str:
        sanitized = _redact_secrets(text, self._secrets)
        sanitized = _AUTH_HEADER_SECRET_RE.sub(r"\1[REDACTED]", sanitized)
        sanitized = _KV_SECRET_RE.sub(r"\1[REDACTED]", sanitized)
        return sanitized

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
        except Exception:
            rendered = str(record.msg)
        record.msg = self.sanitize(rendered)
        record.args = None
        return True


class _ISTSecretFormatter(logging.Formatter):
    """Dozzle-friendly IST stdout formatter that also scrubs traceback text."""

    def __init__(self, redactor: SecretRedactingFilter) -> None:
        super().__init__(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S%z",
        )
        self._redactor = redactor

    def formatTime(self, record: logging.LogRecord, datefmt: Optional[str] = None) -> str:
        dt = datetime.fromtimestamp(record.created, tz=_IST_TZ)
        if datefmt:
            return dt.strftime(datefmt)
        return dt.isoformat(timespec="seconds")

    def formatException(self, ei: Any) -> str:
        raw = super().formatException(ei)
        return self._redactor.sanitize(raw)

    def format(self, record: logging.LogRecord) -> str:
        rendered = super().format(record)
        return self._redactor.sanitize(rendered)


def collect_config_secrets(
    config: Optional[AppConfig] = None,
    extra_secrets: Iterable[Optional[str]] = (),
) -> list[str]:
    """Collect sensitive credential strings from config and optional overrides."""
    secrets: list[str] = [s for s in extra_secrets if isinstance(s, str) and s.strip()]
    if config is not None:
        secrets.extend(
            [
                config.fyers_pin,
                config.fyers_totp_key,
                config.fyers_secret_key,
                config.fyers_client_id,
                config.fyers_app_id,
                config.app_id_prefix,
            ]
        )
        if config.fyers_client_id:
            secrets.append(base64.b64encode(config.fyers_client_id.encode("utf-8")).decode("ascii"))
        if config.fyers_pin:
            secrets.append(base64.b64encode(config.fyers_pin.encode("utf-8")).decode("ascii"))
    return secrets


def configure_logging(
    *,
    level: int = logging.INFO,
    config: Optional[AppConfig] = None,
    extra_secrets: Iterable[Optional[str]] = (),
    stream: Any = None,
) -> SecretRedactingFilter:
    """Configure structured Dozzle-friendly stdout logging with secret redaction."""
    redactor = SecretRedactingFilter(collect_config_secrets(config, extra_secrets))
    root = logging.getLogger()
    root.setLevel(level)

    for existing in list(root.handlers):
        root.removeHandler(existing)

    handler = logging.StreamHandler(stream if stream is not None else sys.stdout)
    handler.setLevel(level)
    handler.addFilter(redactor)
    handler.setFormatter(_ISTSecretFormatter(redactor))
    root.addHandler(handler)

    for noisy_name in _THIRD_PARTY_WARNING_LOGGERS:
        logging.getLogger(noisy_name).setLevel(logging.WARNING)

    return redactor


def _parse_int_csv(raw: Optional[str], *, flag_name: str) -> Optional[list[int]]:
    if raw is None:
        return None
    parts = [part.strip() for part in raw.split(",") if part.strip()]
    if not parts:
        raise ValueError(f"{flag_name} cannot be empty")
    values: list[int] = []
    seen: set[int] = set()
    for part in parts:
        try:
            num = int(part)
        except ValueError as exc:
            raise ValueError(f"Invalid integer {part!r} in {flag_name}") from exc
        if num not in seen:
            seen.add(num)
            values.append(num)
    return values


def parse_tiers_arg(raw: Optional[str]) -> Optional[list[int]]:
    """Parse and validate comma-separated priority tiers (1..5)."""
    if raw is None:
        return None
    values = _parse_int_csv(raw, flag_name="--tiers")
    valid = {int(t) for t in PriorityTier}
    invalid = [v for v in (values or []) if v not in valid]
    if invalid:
        raise ValueError(f"Invalid tier(s) {invalid}; valid tiers are 1..5")
    return sorted(values or [])


def _parse_expiry_ids(raw_ids: Sequence[str]) -> list[int]:
    ids: list[int] = []
    seen: set[int] = set()
    for chunk in raw_ids:
        for val in _parse_int_csv(chunk, flag_name="expiry IDs") or []:
            if val <= 0:
                raise ValueError(f"Expiry ID must be positive, got {val}")
            if val not in seen:
                seen.add(val)
                ids.append(val)
    if not ids:
        raise ValueError("At least one expiry ID must be provided")
    return ids


def install_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    stop_event: asyncio.Event,
) -> Callable[[], None]:
    """Install SIGINT/SIGTERM handlers setting ``stop_event`` only (zero I/O or locks)."""
    posix_signals: list[signal.Signals] = []
    fallback_prev: dict[signal.Signals, Any] = {}

    target_signals: list[signal.Signals] = [signal.SIGINT]
    if hasattr(signal, "SIGTERM"):
        target_signals.append(signal.SIGTERM)

    for sig in target_signals:
        try:
            loop.add_signal_handler(sig, stop_event.set)
            posix_signals.append(sig)
        except (NotImplementedError, RuntimeError):
            prev_handler = signal.getsignal(sig)
            fallback_prev[sig] = prev_handler

            def _sync_signal_handler(_signum: int, _frame: Any) -> None:
                try:
                    loop.call_soon_threadsafe(stop_event.set)
                except RuntimeError:
                    stop_event.set()

            signal.signal(sig, _sync_signal_handler)

    def _uninstall() -> None:
        for sig in posix_signals:
            try:
                loop.remove_signal_handler(sig)
            except Exception:
                pass
        for sig, prev in fallback_prev.items():
            try:
                signal.signal(sig, prev)
            except Exception:
                pass

    return _uninstall


def _shutdown_executor_strict() -> None:
    """Shut down the single-worker finalization executor cleanly before SQLite close."""
    executor = get_finalization_executor()
    if sys.version_info >= (3, 9):
        executor.shutdown(wait=True, cancel_futures=True)
    else:  # pragma: no cover - Python 3.8 compatibility
        executor.shutdown(wait=True)


async def shutdown_pipeline_resources(
    *,
    stop_event: asyncio.Event,
    active_task: Optional[asyncio.Task[Any]],
    limiter: ThreeTierRateLimiter,
    db: StateDB,
    client: FyersDataClient,
) -> None:
    """Enforce exact teardown order so Zstd-9 merges and SQLite WAL commit before exit."""
    try:
        stop_event.set()
        if active_task is not None and not active_task.done():
            await asyncio.gather(active_task, return_exceptions=True)
    finally:
        try:
            _shutdown_executor_strict()
        except Exception as exc:
            logger.error("Error shutting down finalization executor: %s", exc)
        try:
            limiter.flush_daily_counter()
        except Exception as exc:
            logger.error("Error flushing daily rate-limit counter: %s", exc)
        try:
            db.checkpoint_wal_truncate()
        except Exception as exc:
            logger.error("Error checkpointing SQLite WAL: %s", exc)
        try:
            await client.aclose()
        except Exception as exc:
            logger.error("Error closing FYERS HTTP client: %s", exc)
        try:
            db.close()
        except Exception as exc:
            logger.error("Error closing SQLite database: %s", exc)


async def _sleep_interruptible(
    seconds: float,
    stop_event: asyncio.Event,
    *,
    poll_interval: float = _PAUSE_POLL_INTERVAL_SEC,
    sleep_fn: Optional[Callable[[float], Awaitable[None]]] = None,
) -> None:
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
            if asyncio.iscoroutine(res):
                await res
        else:
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=step)
                break
            except asyncio.TimeoutError:
                pass
        remaining -= step


def _effective_free_disk_gb(config: AppConfig, limiter: ThreeTierRateLimiter) -> float:
    if check_free_disk_gb is not _ORIGINAL_CHECK_FREE_DISK_GB:
        return float(check_free_disk_gb(config.data_root))
    return float(limiter.free_disk_gb(config.data_root))


def _check_run_guards(config: AppConfig, limiter: ThreeTierRateLimiter) -> None:
    reason = limiter.pause_file_reason()
    if reason is not None:
        raise PipelinePausedError(f"Pipeline paused: {reason}")
    free_gb = _effective_free_disk_gb(config, limiter)
    if free_gb < config.min_free_disk_gb:
        disk_reason = (
            f"Low free disk space on {config.data_root}: {free_gb:.2f} GB < "
            f"MIN_FREE_DISK_GB={config.min_free_disk_gb:.2f} GB"
        )
        logger.critical("DISK CIRCUIT BREAKER: %s", disk_reason)
        limiter.write_pause_file(disk_reason)
        raise DiskSpaceLowError(disk_reason)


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
                _check_run_guards(config, limiter)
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


def _run_blackout_maintenance(
    db: StateDB,
    config: AppConfig,
    limiter: ThreeTierRateLimiter,
    last_backup_ist_date: Optional[str],
) -> tuple[Optional[str], str]:
    """Run disk- and integrity-gated gzipped backup + WAL truncate once per IST day."""
    today_str = limiter.now_ist().date().isoformat()
    if last_backup_ist_date == today_str:
        return last_backup_ist_date, f"OK({today_str})"

    _check_run_guards(config, limiter)
    try:
        if not db.quick_check():
            logger.critical(
                "CRITICAL: PRAGMA quick_check failed during blackout maintenance; refusing backup."
            )
            return last_backup_ist_date, "QUICK_CHECK_FAILED"
        backup_path = db.backup_gzip(config.backups_dir, keep_last=3)
        db.checkpoint_wal_truncate()
        logger.info("Blackout backup + WAL checkpoint complete: %s", backup_path)
        return today_str, f"OK({today_str})"
    except DatabaseIntegrityError as exc:
        logger.critical("CRITICAL: SQLite integrity check aborted backup: %s", exc)
        return last_backup_ist_date, "QUICK_CHECK_FAILED"
    except Exception as exc:
        logger.error("Blackout maintenance backup/checkpoint failed: %s", exc)
        return last_backup_ist_date, "FAILED"


def _handle_guard_sleep_failure(
    exc: BaseException,
    *,
    limiter: ThreeTierRateLimiter,
    redactor: Optional[SecretRedactingFilter],
    raw_secrets: Iterable[Optional[str]],
    live_mode: bool = True,
) -> tuple[str, float, Optional[AppConfig]]:
    pause_recheck_sec = 30.0 if live_mode else _PAUSE_POLL_INTERVAL_SEC
    if isinstance(exc, AuthFatalError):
        safe_msg = _redact_secrets(str(exc), raw_secrets)
        if redactor is not None:
            safe_msg = redactor.sanitize(safe_msg)
        reason = f"FATAL AUTH ERROR: {safe_msg}"
        logger.critical("ANTI-LOCKOUT HALT (never restarting): %s", reason)
        limiter.write_pause_file(reason)
        return reason, pause_recheck_sec, None
    if isinstance(exc, DiskSpaceLowError):
        if limiter.pause_file_reason() is None:
            limiter.write_pause_file(str(exc))
        return str(exc), pause_recheck_sec, limiter._config
    reason = str(exc)
    logger.warning("Pipeline paused via PAUSE file: %s", reason)
    return reason, pause_recheck_sec, None


def _record_watchdog_boot(db: StateDB, *, now_epoch: float) -> tuple[int, int]:
    """Persist crash-loop boot state BEFORE recovery and return ``(boot_streak, recent_1h_count)``."""
    prev_in_flight = db.get_meta("unclean_boot_in_flight") == "1"
    try:
        prev_streak = int(db.get_meta("unclean_boot_streak") or "0")
    except ValueError:
        prev_streak = 0

    recent_timestamps: list[float] = []
    raw_ts = db.get_meta("unclean_boot_timestamps_json")
    if raw_ts:
        try:
            parsed = json.loads(raw_ts)
            if isinstance(parsed, list):
                cutoff = float(now_epoch) - _WATCHDOG_WINDOW_SEC
                upper = float(now_epoch) + 60.0
                recent_timestamps = [
                    float(ts)
                    for ts in parsed
                    if isinstance(ts, (int, float)) and not isinstance(ts, bool) and cutoff <= float(ts) <= upper
                ]
        except (ValueError, TypeError):
            recent_timestamps = []

    if prev_in_flight:
        boot_streak = prev_streak + 1
        recent_timestamps.append(float(now_epoch))
    else:
        boot_streak = prev_streak

    db.set_meta("unclean_boot_in_flight", "1")
    db.set_meta("unclean_boot_streak", str(boot_streak))
    db.set_meta("unclean_boot_timestamps_json", json.dumps(recent_timestamps))
    return boot_streak, len(recent_timestamps)


async def run_continuous_loop(
    client: FyersDataClient,
    db: StateDB,
    config: AppConfig,
    *,
    tiers: Optional[Sequence[int]] = None,
    include_cm_probe: bool = True,
    incremental: bool = False,
    max_expiries: Optional[int] = None,
    ignore_market_hours: bool = False,
    once: bool = False,
    stop_event: Optional[asyncio.Event] = None,
    sleep_fn: Optional[Callable[[float], Awaitable[None]]] = None,
    idle_poll_interval_sec: float = _DEFAULT_CONTINUOUS_POLL_SEC,
    redactor: Optional[SecretRedactingFilter] = None,
    run_startup_recovery: bool = True,
    enable_crash_watchdog: bool = False,
    _precomputed_watchdog_state: Optional[tuple[int, int]] = None,
) -> dict[str, int]:
    """Run strict tier-by-tier discover -> download orchestrator loop with anti-lockout guards."""
    if max_expiries is not None and max_expiries < 0:
        raise ValueError(f"max_expiries must be >= 0, got {max_expiries}")

    base_tiers = (
        parse_tiers_arg(",".join(str(int(t)) for t in tiers))
        if tiers is not None
        else [int(t) for t in PriorityTier]
    )
    target_tiers = [t for t in (base_tiers or []) if t <= config.max_tier]
    effective_stop = stop_event if stop_event is not None else asyncio.Event()
    limiter = client._limiter
    raw_secrets = collect_config_secrets(config)
    live_mode = sleep_fn is None
    client.bind_runtime(
        stop_event=effective_stop,
        ignore_market_hours=ignore_market_hours,
        proactive_auth_check_fn=lambda: (
            db.get_meta("proactive_refresh_ist_date") != limiter.now_ist().date().isoformat()
            and getattr(client._auth, "proactive_refresh_ist_date", None) != limiter.now_ist().date().isoformat()
        ),
    )

    if run_startup_recovery:
        configure_arrow_runtime()
        sweep_orphan_tmp_files(config.parquet_dir, config.staging_dir)
        db.reset_stale_in_progress()
        cleanup_stale_staging_dirs(db, config.staging_dir)

    stats: dict[str, int] = {
        "cycles_completed": 0,
        "underlyings_upserted": 0,
        "underlyings_scanned": 0,
        "expiries_upserted": 0,
        "contracts_inserted": 0,
        "expiries_finalized": 0,
        "expiries_empty": 0,
        "expiries_failed": 0,
        "expiries_reset": 0,
        "contracts_done": 0,
    }

    last_backup_ist_date: Optional[str] = None
    cycle_incremental = incremental
    expiries_completed = 0
    log_interval = int(config.progress_log_interval_sec)
    idle_log_interval = int(config.idle_log_interval_sec)

    boot_streak = 0
    recent_unclean_restarts = 0
    max_worker_override: Optional[int] = None
    contracts_committed_since_boot = 0
    expiries_completed_since_boot = 0
    boot_mono = limiter._monotonic()
    callback_expiries_this_tier = 0
    if enable_crash_watchdog:
        if _precomputed_watchdog_state is not None:
            boot_streak, recent_unclean_restarts = _precomputed_watchdog_state
        else:
            boot_streak, recent_unclean_restarts = _record_watchdog_boot(
                db,
                now_epoch=limiter.now_ist().timestamp(),
            )
        if boot_streak >= 2:
            divisor = 2 ** max(1, boot_streak - 1)
            max_worker_override = max(1, int(config.max_concurrency) // divisor)
            if boot_streak < _WATCHDOG_MAX_STREAK and recent_unclean_restarts < _WATCHDOG_MAX_STREAK:
                logger.warning(
                    "[WATCHDOG] Detected %d consecutive unclean restarts (%d in last 60m); throttling concurrency cap to %d.",
                    boot_streak,
                    recent_unclean_restarts,
                    max_worker_override,
                )

    def _reset_watchdog_streak() -> None:
        nonlocal boot_streak, recent_unclean_restarts, max_worker_override, expiries_completed_since_boot, boot_mono
        if not enable_crash_watchdog:
            return
        if boot_streak > 0 or recent_unclean_restarts > 0 or max_worker_override is not None:
            logger.info(
                "[WATCHDOG] Sustained progress observed (expiries=%d uptime=%.0fs); clearing unclean_boot_streak=%d.",
                expiries_completed_since_boot,
                max(0.0, limiter._monotonic() - boot_mono),
                boot_streak,
            )
        boot_streak = 0
        recent_unclean_restarts = 0
        max_worker_override = None
        expiries_completed_since_boot = 0
        boot_mono = limiter._monotonic()
        db.set_meta("unclean_boot_streak", "0")
        db.set_meta("unclean_boot_timestamps_json", "[]")

    def _maybe_reset_watchdog_streak() -> None:
        if not enable_crash_watchdog:
            return
        if boot_streak <= 0 and recent_unclean_restarts <= 0 and max_worker_override is None:
            return
        uptime_sec = max(0.0, limiter._monotonic() - boot_mono)
        if (
            expiries_completed_since_boot >= _WATCHDOG_MIN_FINALIZED_EXPIRIES
            and uptime_sec >= _WATCHDOG_MIN_SUSTAINED_UPTIME_SEC
        ):
            _reset_watchdog_streak()

    def _on_contract_committed() -> None:
        nonlocal contracts_committed_since_boot
        contracts_committed_since_boot += 1

    def _on_expiry_completed(outcome: ExpiryStatus) -> None:
        nonlocal expiries_completed_since_boot, callback_expiries_this_tier
        callback_expiries_this_tier += 1
        if outcome in (ExpiryStatus.FINALIZED, ExpiryStatus.EMPTY):
            expiries_completed_since_boot += 1
            _maybe_reset_watchdog_streak()

    async def _sleep_blackout_window() -> None:
        nonlocal last_backup_ist_date
        last_backup_ist_date, maint_status = _run_blackout_maintenance(
            db, config, limiter, last_backup_ist_date
        )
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
            poll_interval=30.0 if live_mode else _PAUSE_POLL_INTERVAL_SEC,
            sleep_fn=sleep_fn,
            log_immediately=True,
        )

    async def _run_proactive_auth_window() -> bool:
        if ignore_market_hours or not limiter.is_auth_window_now():
            return False
        today_str = limiter.now_ist().date().isoformat()
        already_done = (
            db.get_meta("proactive_refresh_ist_date") == today_str
            or getattr(client._auth, "proactive_refresh_ist_date", None) == today_str
        )
        if already_done:
            return False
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
            return True
        stale_tok = getattr(client._auth, "current_access_token", None)
        await client._auth.refresh_access_token(client.http_client, failed_token=stale_tok)
        db.set_meta("proactive_refresh_ist_date", today_str)
        if hasattr(client._auth, "mark_proactive_refresh_done"):
            client._auth.mark_proactive_refresh_done(today_str)
        return True

    async def _handle_quota_exhausted(exc: DailyQuotaExhaustedError) -> None:
        limiter.flush_daily_counter()
        sleep_sec = _seconds_until_ist_midnight(limiter.now_ist())
        logger.warning(
            "%s; sleeping %.0fs until IST midnight rollover + canary.",
            exc,
            sleep_sec,
        )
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
            poll_interval=30.0 if live_mode else _PAUSE_POLL_INTERVAL_SEC,
            sleep_fn=sleep_fn,
            log_immediately=True,
        )
        if effective_stop.is_set():
            return
        while not effective_stop.is_set():
            try:
                ok = await canary_wakeup_probe(client)
            except (AuthFatalError, DiskSpaceLowError, PipelinePausedError) as inner_exc:
                limiter.flush_daily_counter()
                _, poll_sec, check_cfg = _handle_guard_sleep_failure(
                    inner_exc,
                    limiter=limiter,
                    redactor=redactor,
                    raw_secrets=raw_secrets,
                    live_mode=live_mode,
                )
                await _idle_until_pause_cleared(
                    limiter,
                    effective_stop,
                    poll_interval=poll_sec,
                    sleep_fn=sleep_fn,
                    config=check_cfg,
                    auth=client._auth,
                )
                return
            except DailyQuotaExhaustedError:
                ok = False
            if ok:
                return
            await _sleep_with_heartbeat(
                _CANARY_429_SLEEP_SEC,
                effective_stop,
                heartbeat_interval_sec=log_interval,
                heartbeat_fn=lambda rem: (
                    f"[COOLDOWN] remaining={rem:.0f}s reason=CANARY_429_BACKOFF mem={format_memory_usage()}"
                ),
                poll_interval=30.0 if live_mode else _PAUSE_POLL_INTERVAL_SEC,
                sleep_fn=sleep_fn,
                log_immediately=True,
            )

    try:
        if enable_crash_watchdog and (
            boot_streak >= _WATCHDOG_MAX_STREAK or recent_unclean_restarts >= _WATCHDOG_MAX_STREAK
        ):
            crash_reason = (
                f"CRASH-LOOP GUARD: {boot_streak} consecutive unclean exits ({recent_unclean_restarts} in 60m) "
                "without sustained progress; halting to protect API quota & host (remove data/state/PAUSE to resume)"
            )
            logger.critical("CRASH-LOOP GUARD: %s", crash_reason)
            if limiter.pause_file_reason() is None:
                limiter.write_pause_file(crash_reason)
            await _idle_until_pause_cleared(
                limiter,
                effective_stop,
                poll_interval=30.0 if live_mode else _PAUSE_POLL_INTERVAL_SEC,
                sleep_fn=sleep_fn,
                config=config,
                auth=client._auth,
            )
            if not effective_stop.is_set() and limiter.pause_file_reason() is None:
                _reset_watchdog_streak()

        while not effective_stop.is_set():
            if max_expiries is not None and expiries_completed >= max_expiries:
                break

            try:
                tier_idx = 0
                cycle_completed_cleanly = True
                while tier_idx < len(target_tiers) and not effective_stop.is_set():
                    if max_expiries is not None and expiries_completed >= max_expiries:
                        break

                    _check_run_guards(config, limiter)

                    if not ignore_market_hours and limiter.is_market_blackout_now():
                        await _sleep_blackout_window()
                        continue

                    if await _run_proactive_auth_window():
                        continue

                    await client.ensure_fresh_token_if_stale()

                    tier_val = target_tiers[tier_idx]
                    try:
                        disc_stats = await run_discovery_pipeline(
                            client,
                            db,
                            config,
                            tiers=[tier_val],
                            include_cm_probe=include_cm_probe,
                            incremental=cycle_incremental,
                            ignore_market_hours=ignore_market_hours,
                        )
                    except (DiscoveryWindowPausedError, UpstreamWindowYieldError):
                        continue
                    except UpstreamShutdownError:
                        cycle_completed_cleanly = False
                        break

                    for key in (
                        "underlyings_upserted",
                        "underlyings_scanned",
                        "expiries_upserted",
                        "contracts_inserted",
                    ):
                        stats[key] += int(disc_stats.get(key, 0))

                    if effective_stop.is_set():
                        cycle_completed_cleanly = False
                        break

                    remaining_max = (
                        None if max_expiries is None else max(0, max_expiries - expiries_completed)
                    )
                    if remaining_max == 0:
                        break

                    callback_expiries_this_tier = 0
                    dl_stats = await run_download_loop(
                        client,
                        db,
                        config,
                        tiers=[tier_val],
                        max_expiries=remaining_max,
                        ignore_market_hours=ignore_market_hours,
                        stop_event=effective_stop,
                        idle_on_guards=True,
                        sleep_fn=sleep_fn,
                        max_worker_override=max_worker_override,
                        on_contract_committed=_on_contract_committed,
                        on_expiry_completed=_on_expiry_completed,
                    )
                    done_this_tier = (
                        int(dl_stats.get("expiries_finalized", 0))
                        + int(dl_stats.get("expiries_empty", 0))
                        + int(dl_stats.get("expiries_failed", 0))
                    )
                    clean_this_tier = (
                        int(dl_stats.get("expiries_finalized", 0))
                        + int(dl_stats.get("expiries_empty", 0))
                    )
                    expiries_completed += done_this_tier
                    if enable_crash_watchdog and callback_expiries_this_tier == 0 and clean_this_tier > 0:
                        expiries_completed_since_boot += clean_this_tier
                        _maybe_reset_watchdog_streak()
                    for key in (
                        "expiries_finalized",
                        "expiries_empty",
                        "expiries_failed",
                        "expiries_reset",
                        "contracts_done",
                    ):
                        stats[key] += int(dl_stats.get(key, 0))

                    tier_idx += 1

                if effective_stop.is_set():
                    break
                if cycle_completed_cleanly:
                    stats["cycles_completed"] += 1
                    cycle_incremental = True

                if once or (max_expiries is not None and expiries_completed >= max_expiries):
                    break

                # Enter zero-API-call [IDLE] sleep loop when all tiers <= MAX_TIER finish cleanly.
                completed_ist_date = limiter.now_ist().date().isoformat()
                idle_reason = (
                    f"MAX_TIER_{config.max_tier}_REACHED" if config.max_tier < 5 else "ALL_DONE"
                )
                last_idle_log_mono: Optional[float] = None
                check_step = 30.0 if live_mode else max(0.05, float(idle_poll_interval_sec))
                max_idle_tier = max(target_tiers) if target_tiers else config.max_tier

                while not effective_stop.is_set():
                    try:
                        _check_run_guards(config, limiter)
                        if not ignore_market_hours and limiter.is_market_blackout_now():
                            await _sleep_blackout_window()
                            if limiter.now_ist().date().isoformat() != completed_ist_date:
                                if last_idle_log_mono is not None:
                                    logger.info("[IDLE] exited reason=midnight_rollover mem=%s", format_memory_usage())
                                break
                            if target_tiers and db.has_pending_work(max_tier=max_idle_tier):
                                if last_idle_log_mono is not None:
                                    logger.info("[IDLE] exited reason=pending_work mem=%s", format_memory_usage())
                                break
                            continue

                        if await _run_proactive_auth_window():
                            continue

                        if limiter.now_ist().date().isoformat() != completed_ist_date:
                            if last_idle_log_mono is not None:
                                logger.info("[IDLE] exited reason=midnight_rollover mem=%s", format_memory_usage())
                            break
                        if target_tiers and db.has_pending_work(max_tier=max_idle_tier):
                            if last_idle_log_mono is not None:
                                logger.info("[IDLE] exited reason=pending_work mem=%s", format_memory_usage())
                            break

                        now_mono = limiter._monotonic()
                        if last_idle_log_mono is None or (
                            idle_log_interval > 0
                            and (now_mono - last_idle_log_mono) >= float(idle_log_interval)
                        ):
                            last_idle_log_mono = now_mono
                            logger.info(
                                "[IDLE] reason=%s max_tier=%d next_check=midnight_or_pending mem=%s",
                                idle_reason,
                                config.max_tier,
                                format_memory_usage(),
                            )

                        await _sleep_interruptible(
                            check_step,
                            effective_stop,
                            poll_interval=check_step if not live_mode else _SIGTERM_STEP_SEC,
                            sleep_fn=sleep_fn,
                        )
                    except (AuthFatalError, DiskSpaceLowError, PipelinePausedError) as idle_exc:
                        limiter.flush_daily_counter()
                        _, poll_sec, check_cfg = _handle_guard_sleep_failure(
                            idle_exc,
                            limiter=limiter,
                            redactor=redactor,
                            raw_secrets=raw_secrets,
                            live_mode=live_mode,
                        )
                        await _idle_until_pause_cleared(
                            limiter,
                            effective_stop,
                            poll_interval=poll_sec,
                            sleep_fn=sleep_fn,
                            config=check_cfg,
                            auth=client._auth,
                        )
                        last_idle_log_mono = None

            except (DiscoveryWindowPausedError, UpstreamWindowYieldError):
                continue

            except UpstreamShutdownError:
                break

            except (AuthFatalError, DiskSpaceLowError, PipelinePausedError) as exc:
                limiter.flush_daily_counter()
                _, poll_sec, check_cfg = _handle_guard_sleep_failure(
                    exc,
                    limiter=limiter,
                    redactor=redactor,
                    raw_secrets=raw_secrets,
                    live_mode=live_mode,
                )
                await _idle_until_pause_cleared(
                    limiter,
                    effective_stop,
                    poll_interval=poll_sec,
                    sleep_fn=sleep_fn,
                    config=check_cfg,
                    auth=client._auth,
                )

            except DailyQuotaExhaustedError as exc:
                await _handle_quota_exhausted(exc)

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                if once or max_expiries is not None:
                    raise
                safe_err = _redact_secrets(str(exc), raw_secrets)
                if redactor is not None:
                    safe_err = redactor.sanitize(safe_err)
                logger.error(
                    "[ERROR] Recoverable orchestrator error (sleeping %.0fs, never crash-looping): %s",
                    _FATAL_IDLE_INTERVAL_SEC,
                    safe_err,
                )
                limiter.flush_daily_counter()
                await _sleep_interruptible(
                    _FATAL_IDLE_INTERVAL_SEC,
                    effective_stop,
                    poll_interval=_FATAL_IDLE_INTERVAL_SEC if not live_mode else _SIGTERM_STEP_SEC,
                    sleep_fn=sleep_fn,
                )
    finally:
        limiter.flush_daily_counter()
        if enable_crash_watchdog:
            try:
                db.set_meta("unclean_boot_in_flight", "0")
                db.set_meta("unclean_boot_streak", "0")
                db.set_meta("unclean_boot_timestamps_json", "[]")
            except Exception as exc:
                logger.debug("Skipping unclean_boot watchdog cleanup on closed DB: %s", exc)

    return stats


def _normalize_manifest_path(raw_path: str) -> str:
    cleaned = raw_path.strip().strip('"').strip("'").lstrip("*")
    cleaned = cleaned.replace("\\", "/")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    return cleaned


def parse_sha256_manifest(manifest_path: Path) -> list[tuple[str, str]]:
    """Parse ``sha256sum`` or PowerShell-style ``(sha256_hex, normalized_path)`` entries."""
    path = Path(manifest_path)
    if not path.is_file():
        raise FileNotFoundError(f"SHA-256 manifest file not found: {path}")

    entries: list[tuple[str, str]] = []
    for line_no, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        parts = stripped.split(None, 1)
        if len(parts) == 2 and _SHA256_HEX_RE.match(parts[0]):
            digest, path_part = parts[0].lower(), _normalize_manifest_path(parts[1])
        else:
            rev_parts = stripped.rsplit(None, 1)
            if len(rev_parts) == 2 and _SHA256_HEX_RE.match(rev_parts[1]):
                path_part, digest = _normalize_manifest_path(rev_parts[0]), rev_parts[1].lower()
            else:
                raise ValueError(
                    f"Malformed manifest line {line_no} in {path}: expected '<sha256>  <path>'"
                )

        if not path_part:
            raise ValueError(f"Empty path on manifest line {line_no} in {path}")
        entries.append((digest, path_part))

    return entries


def _match_finalized_expiry(
    manifest_rel_path: str,
    finalized: Sequence[Any],
) -> Optional[Any]:
    norm = _normalize_manifest_path(manifest_rel_path)
    exact = [
        exp
        for exp in finalized
        if exp.parquet_path and _normalize_manifest_path(exp.parquet_path) == norm
    ]
    if len(exact) == 1:
        return exact[0]
    if len(exact) > 1:
        raise ValueError(f"Ambiguous FINALIZED match for manifest path {manifest_rel_path!r}")

    suffix_matches = [
        exp
        for exp in finalized
        if exp.parquet_path and norm.endswith("/" + _normalize_manifest_path(exp.parquet_path))
    ]
    if len(suffix_matches) == 1:
        return suffix_matches[0]
    if len(suffix_matches) > 1:
        raise ValueError(f"Ambiguous FINALIZED suffix match for manifest path {manifest_rel_path!r}")
    return None


def mark_offloaded_from_manifest(
    db: StateDB,
    config: AppConfig,
    manifest_path: Path,
    *,
    dry_run: bool = False,
) -> dict[str, int]:
    """Verify SHA-256 manifest hashes vs ``pipeline.db``, delete matched server files, and mark OFFLOADED."""
    entries = parse_sha256_manifest(manifest_path)
    finalized = db.get_finalized_expiries()

    stats = {
        "entries": len(entries),
        "matched_offloaded": 0,
        "mismatched": 0,
        "unmatched": 0,
        "files_deleted": 0,
    }

    seen_expiry_ids: set[int] = set()
    for manifest_hash, manifest_rel in entries:
        expiry = _match_finalized_expiry(manifest_rel, finalized)
        if expiry is None or expiry.expiry_id is None or not expiry.parquet_path:
            stats["unmatched"] += 1
            logger.warning("Manifest entry has no FINALIZED expiry in SQLite: %s", manifest_rel)
            continue

        expected_hash = (expiry.sha256 or "").strip().lower()
        if not expected_hash or manifest_hash != expected_hash:
            stats["mismatched"] += 1
            logger.error(
                "SHA-256 MISMATCH for expiry_id=%d (%s): manifest=%s db=%s; REFUSING deletion.",
                expiry.expiry_id,
                expiry.parquet_path,
                manifest_hash,
                expected_hash or "<none>",
            )
            continue

        exp_id_int = int(expiry.expiry_id)
        if exp_id_int in seen_expiry_ids:
            logger.info("Skipping duplicate manifest entry for expiry_id=%d (%s).", exp_id_int, expiry.parquet_path)
            continue

        server_file = config.parquet_dir / expiry.parquet_path
        if dry_run:
            seen_expiry_ids.add(exp_id_int)
            stats["matched_offloaded"] += 1
            logger.info(
                "[DRY-RUN] Verified SHA-256 for expiry_id=%d (%s); would delete & mark OFFLOADED.",
                expiry.expiry_id,
                server_file,
            )
            continue

        if server_file.is_file():
            server_file.unlink()
            stats["files_deleted"] += 1
        elif server_file.exists():
            raise RuntimeError(f"Expected file at {server_file}, found non-regular filesystem entry")

        db.mark_expiry_offloaded(exp_id_int)
        seen_expiry_ids.add(exp_id_int)
        stats["matched_offloaded"] += 1
        logger.info(
            "Verified SHA-256 and marked expiry_id=%d OFFLOADED (%s).",
            expiry.expiry_id,
            expiry.parquet_path,
        )

    return stats


def collect_readonly_status(config: AppConfig) -> dict[str, Any]:
    """Read pipeline summary without writing to SQLite or creating directories."""
    today_ist = datetime.now(tz=_IST_TZ).date().isoformat()
    pause_reason = (
        config.pause_file_path.read_text(encoding="utf-8").strip() or "Manual pause (PAUSE file present)"
        if config.pause_file_path.is_file()
        else None
    )
    free_disk_gb = check_free_disk_gb(config.data_root)

    token_cached = False
    token_ist_date: Optional[str] = None
    if config.token_cache_path.is_file():
        try:
            token_payload = json.loads(config.token_cache_path.read_text(encoding="utf-8"))
            if isinstance(token_payload, dict) and token_payload.get("access_token"):
                token_cached = True
                raw_date = token_payload.get("ist_date")
                token_ist_date = str(raw_date) if raw_date is not None else None
        except (OSError, ValueError):
            token_cached = False

    summary: dict[str, Any] = {
        "db_exists": config.db_path.is_file(),
        "db_path": str(config.db_path),
        "ist_date": today_ist,
        "paused": pause_reason is not None,
        "pause_reason": pause_reason,
        "free_disk_gb": round(free_disk_gb, 2),
        "min_free_disk_gb": config.min_free_disk_gb,
        "token_cached": token_cached,
        "token_ist_date": token_ist_date,
        "underlyings_by_tier": {},
        "expiries_by_status": {},
        "contracts_by_status": {},
        "total_rows": 0,
        "total_file_size_bytes": 0,
        "daily_requests": 0,
        "daily_rate_limit_hits": 0,
    }

    if not config.db_path.is_file():
        return summary

    uri = f"{config.db_path.resolve().as_uri()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA query_only = ON;")

        for row in conn.execute(
            "SELECT priority_tier, COUNT(*) AS cnt FROM underlyings GROUP BY priority_tier ORDER BY priority_tier"
        ):
            summary["underlyings_by_tier"][str(row["priority_tier"])] = int(row["cnt"])

        for row in conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM expiries GROUP BY status ORDER BY status"
        ):
            summary["expiries_by_status"][str(row["status"])] = int(row["cnt"])

        for row in conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM contracts GROUP BY status ORDER BY status"
        ):
            summary["contracts_by_status"][str(row["status"])] = int(row["cnt"])

        totals_row = conn.execute(
            """
            SELECT COALESCE(SUM(total_rows), 0) AS total_rows,
                   COALESCE(SUM(file_size_bytes), 0) AS total_bytes
            FROM expiries
            WHERE status IN ('FINALIZED', 'OFFLOADED')
            """
        ).fetchone()
        if totals_row is not None:
            summary["total_rows"] = int(totals_row["total_rows"])
            summary["total_file_size_bytes"] = int(totals_row["total_bytes"])

        rl_row = conn.execute(
            "SELECT request_count, rate_limit_hits FROM rate_limit_daily WHERE ist_date = ?",
            (today_ist,),
        ).fetchone()
        if rl_row is not None:
            summary["daily_requests"] = int(rl_row["request_count"])
            summary["daily_rate_limit_hits"] = int(rl_row["rate_limit_hits"])
    finally:
        conn.close()

    return summary


def retry_failed_records(
    db: StateDB,
    *,
    tiers: Optional[Sequence[int]] = None,
    dry_run: bool = False,
) -> dict[str, int]:
    """Reset FAILED contracts (never IN_PROGRESS/DONE/FINALIZED/OFFLOADED) and FAILED expiries to PENDING."""
    tier_list = list(tiers) if tiers else None
    params_contracts: list[Any] = [
        ContractStatus.FAILED.value,
        ExpiryStatus.IN_PROGRESS.value,
        ExpiryStatus.FINALIZED.value,
        ExpiryStatus.OFFLOADED.value,
    ]
    tier_sql = ""
    if tier_list:
        placeholders = ",".join("?" for _ in tier_list)
        tier_sql = f"AND u.priority_tier IN ({placeholders})"
        params_contracts.extend(tier_list)

    with db._lock:
        contract_rows = db._conn.execute(
            f"""
            SELECT c.contract_id, c.expiry_id
            FROM contracts c
            JOIN expiries e ON c.expiry_id = e.expiry_id
            JOIN underlyings u ON e.underlying_id = u.underlying_id
            WHERE c.status = ?
              AND e.status NOT IN (?, ?, ?)
              {tier_sql}
            ORDER BY c.contract_id ASC
            """,
            params_contracts,
        ).fetchall()

        params_expiries: list[Any] = [ExpiryStatus.FAILED.value]
        if tier_list:
            params_expiries.extend(tier_list)
        expiry_rows = db._conn.execute(
            f"""
            SELECT e.expiry_id
            FROM expiries e
            JOIN underlyings u ON e.underlying_id = u.underlying_id
            WHERE e.status = ?
              {tier_sql}
            ORDER BY e.expiry_id ASC
            """,
            params_expiries,
        ).fetchall()

    contract_ids = [int(r["contract_id"]) for r in contract_rows]
    expiry_ids = sorted(
        {int(r["expiry_id"]) for r in expiry_rows} | {int(r["expiry_id"]) for r in contract_rows}
    )

    if dry_run:
        return {"contracts_reset": len(contract_ids), "expiries_reset": len(expiry_ids)}

    contracts_reset = db.reset_contracts_to_pending(contract_ids, error=None) if contract_ids else 0
    expiries_reset = 0
    for eid in expiry_ids:
        exp = db.get_expiry_by_id(eid)
        if exp is not None and exp.status == ExpiryStatus.FAILED:
            db.update_expiry_status(eid, ExpiryStatus.PENDING)
            expiries_reset += 1

    return {"contracts_reset": contracts_reset, "expiries_reset": expiries_reset}


def reset_expiries_safely(
    db: StateDB,
    expiry_ids: Sequence[int],
    *,
    dry_run: bool = False,
    staging_dir: Optional[Path] = None,
) -> int:
    """Validate and reset specified expiries for refetch without touching IN_PROGRESS runs."""
    clean_ids = [int(eid) for eid in expiry_ids]
    missing: list[int] = []
    in_progress: list[int] = []
    for eid in clean_ids:
        exp = db.get_expiry_by_id(eid)
        if exp is None:
            missing.append(eid)
        elif exp.status == ExpiryStatus.IN_PROGRESS:
            in_progress.append(eid)

    if missing:
        raise ValueError(f"Unknown expiry_id(s): {missing}")
    if in_progress:
        raise RuntimeError(f"Refusing reset for active IN_PROGRESS expiry_id(s): {in_progress}")

    if dry_run:
        return len(clean_ids)
    reset_cnt = db.reset_expiries_for_refetch(clean_ids)
    if staging_dir is not None:
        for eid in clean_ids:
            shutil.rmtree(expiry_staging_dir(staging_dir, eid), ignore_errors=True)
    return reset_cnt


async def _run_pipeline_async(
    args: argparse.Namespace,
    config: AppConfig,
    redactor: SecretRedactingFilter,
) -> int:
    db = StateDB(config.db_path)
    db.init_schema()
    auth = AuthManager(config, config.token_cache_path)
    limiter = ThreeTierRateLimiter(config, db)
    client = FyersDataClient(config, auth, limiter)
    await client.__aenter__()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    uninstall_signals = install_signal_handlers(loop, stop_event)
    client.bind_runtime(
        stop_event=stop_event,
        ignore_market_hours=getattr(args, "ignore_market_hours", False),
    )
    active_task: Optional[asyncio.Task[Any]] = None

    try:
        tiers = parse_tiers_arg(getattr(args, "tiers", None))
        command = args.command

        if command == "discover":
            if not getattr(args, "ignore_market_hours", False) and limiter.is_market_blackout_now():
                logger.warning("Market-hours blackout active (IST); skipping discover (use --ignore-market-hours to override).")
                return 0
            try:
                await client.ensure_fresh_token_if_stale()
                active_task = asyncio.create_task(
                    run_discovery_pipeline(
                        client,
                        db,
                        config,
                        tiers=tiers,
                        include_cm_probe=not getattr(args, "no_cm_probe", False),
                        incremental=getattr(args, "incremental", False),
                        ignore_market_hours=getattr(args, "ignore_market_hours", False),
                    )
                )
                stats = await active_task
                logger.info("Discover completed: %s", json.dumps(stats, sort_keys=True))
                return 0
            except (DiscoveryWindowPausedError, UpstreamWindowYieldError, UpstreamShutdownError) as exc:
                logger.warning("Discover yielded cleanly due to IST window or shutdown: %s", exc)
                return 0
            except AuthFatalError as exc:
                safe_msg = redactor.sanitize(str(exc))
                limiter.write_pause_file(f"FATAL AUTH ERROR: {safe_msg}")
                logger.critical("ANTI-LOCKOUT PAUSE during discover: %s", safe_msg)
                return 1
            except DiskSpaceLowError as exc:
                logger.critical("Disk circuit breaker triggered during discover: %s", exc)
                return 1
            except PipelinePausedError as exc:
                logger.warning("Discover aborted cleanly due to pause guard: %s", exc)
                return 1

        if command == "download":
            configure_arrow_runtime()
            sweep_orphan_tmp_files(config.parquet_dir, config.staging_dir)
            db.reset_stale_in_progress()
            active_task = asyncio.create_task(
                run_download_loop(
                    client,
                    db,
                    config,
                    tiers=tiers,
                    max_expiries=getattr(args, "max_expiries", None),
                    ignore_market_hours=getattr(args, "ignore_market_hours", False),
                    stop_event=stop_event,
                    idle_on_guards=True,
                )
            )
            stats = await active_task
            logger.info("Download completed: %s", json.dumps(stats, sort_keys=True))
            return 0

        if command == "incremental-sync":
            configure_arrow_runtime()
            sweep_orphan_tmp_files(config.parquet_dir, config.staging_dir)
            db.reset_stale_in_progress()
            cleanup_stale_staging_dirs(db, config.staging_dir)
            active_task = asyncio.create_task(
                run_continuous_loop(
                    client,
                    db,
                    config,
                    tiers=tiers,
                    include_cm_probe=not getattr(args, "no_cm_probe", False),
                    incremental=True,
                    max_expiries=getattr(args, "max_expiries", None),
                    ignore_market_hours=getattr(args, "ignore_market_hours", False),
                    once=True,
                    stop_event=stop_event,
                    redactor=redactor,
                    run_startup_recovery=False,
                )
            )
            stats = await active_task
            logger.info("Incremental sync completed: %s", json.dumps(stats, sort_keys=True))
            return 0

        if command == "run":
            effective_inc = bool(getattr(args, "incremental", False) or config.run_incremental_boot)
            effective_once = bool(getattr(args, "once", False))
            effective_max_exp = getattr(args, "max_expiries", None)
            enable_watchdog = (not effective_once and effective_max_exp is None)
            pre_watchdog_state: Optional[tuple[int, int]] = None
            if enable_watchdog:
                pre_watchdog_state = _record_watchdog_boot(db, now_epoch=limiter.now_ist().timestamp())
            configure_arrow_runtime()
            if not (
                pre_watchdog_state is not None
                and (
                    pre_watchdog_state[0] >= _WATCHDOG_MAX_STREAK
                    or pre_watchdog_state[1] >= _WATCHDOG_MAX_STREAK
                )
            ):
                sweep_orphan_tmp_files(config.parquet_dir, config.staging_dir)
                db.reset_stale_in_progress()
                cleanup_stale_staging_dirs(db, config.staging_dir)
            if stop_event.is_set():
                if enable_watchdog:
                    db.set_meta("unclean_boot_in_flight", "0")
                return 0
            active_task = asyncio.create_task(
                run_continuous_loop(
                    client,
                    db,
                    config,
                    tiers=tiers,
                    include_cm_probe=not getattr(args, "no_cm_probe", False),
                    incremental=effective_inc,
                    max_expiries=effective_max_exp,
                    ignore_market_hours=getattr(args, "ignore_market_hours", False),
                    once=effective_once,
                    stop_event=stop_event,
                    redactor=redactor,
                    run_startup_recovery=False,
                    enable_crash_watchdog=enable_watchdog,
                    _precomputed_watchdog_state=pre_watchdog_state,
                )
            )
            stats = await active_task
            logger.info("Orchestrator run loop stopped cleanly: %s", json.dumps(stats, sort_keys=True))
            return 0

        raise ValueError(f"Unsupported async pipeline command: {command!r}")
    finally:
        uninstall_signals()
        await shutdown_pipeline_resources(
            stop_event=stop_event,
            active_task=active_task,
            limiter=limiter,
            db=db,
            client=client,
        )


def _read_manual_token_input(arg_token: Optional[str]) -> str:
    if arg_token is not None:
        return arg_token
    if sys.stdin.isatty():
        return getpass.getpass("FYERS access token: ")
    return sys.stdin.read().strip()


def build_parser() -> argparse.ArgumentParser:
    """Construct the CLI argument parser for all pipeline and sidecar commands."""
    common_env = argparse.ArgumentParser(add_help=False)
    common_env.add_argument(
        "--env-file",
        type=Path,
        default=argparse.SUPPRESS,
        help="Optional path to .env configuration file.",
    )

    parser = argparse.ArgumentParser(
        prog="python -m src.cli",
        description="FYERS Prime Expired F&O 1-Minute Parquet Pipeline CLI",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional path to .env configuration file.",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    p_run = subparsers.add_parser("run", parents=[common_env], help="Run continuous discover + download orchestrator loop.")
    p_run.add_argument("--tiers", type=str, default=None, help="Comma-separated priority tiers (e.g. 1,2,3,4,5).")
    p_run.add_argument("--no-cm-probe", action="store_true", help="Skip Tier 5 NSE_CM historical equity probe.")
    p_run.add_argument("--incremental", action="store_true", help="Start discovery with 14-day incremental lookback.")
    p_run.add_argument("--max-expiries", type=int, default=None, help="Stop cleanly after processing N expiries.")
    p_run.add_argument("--ignore-market-hours", action="store_true", help="Bypass 08:50-16:10 IST Mon-Fri blackout.")
    p_run.add_argument("--once", action="store_true", help="Run one discover + download cycle and exit cleanly.")

    p_disc = subparsers.add_parser("discover", parents=[common_env], help="Seed underlyings, expiries, and contracts.")
    p_disc.add_argument("--tiers", type=str, default=None, help="Comma-separated priority tiers (e.g. 1,2,3,4,5).")
    p_disc.add_argument("--no-cm-probe", action="store_true", help="Skip Tier 5 NSE_CM historical equity probe.")
    p_disc.add_argument("--incremental", action="store_true", help="Scan from last_expiry_scan - 14 days.")
    p_disc.add_argument("--ignore-market-hours", action="store_true", help="Allow API discovery during market hours.")

    p_dl = subparsers.add_parser("download", parents=[common_env], help="Download pending expiries in priority tier order.")
    p_dl.add_argument("--tiers", type=str, default=None, help="Comma-separated priority tiers (e.g. 1,2,3).")
    p_dl.add_argument("--max-expiries", type=int, default=None, help="Stop cleanly after processing N expiries.")
    p_dl.add_argument("--ignore-market-hours", action="store_true", help="Bypass 08:50-16:10 IST Mon-Fri blackout.")

    p_inc = subparsers.add_parser("incremental-sync", parents=[common_env], help="Run incremental expiry discovery + download.")
    p_inc.add_argument("--tiers", type=str, default=None, help="Comma-separated priority tiers (e.g. 1,2,3,4,5).")
    p_inc.add_argument("--no-cm-probe", action="store_true", help="Skip Tier 5 NSE_CM historical equity probe.")
    p_inc.add_argument("--max-expiries", type=int, default=None, help="Stop cleanly after processing N expiries.")
    p_inc.add_argument("--ignore-market-hours", action="store_true", help="Bypass 08:50-16:10 IST Mon-Fri blackout.")

    p_retry = subparsers.add_parser("retry-failed", parents=[common_env], help="Reset FAILED contracts/expiries back to PENDING.")
    p_retry.add_argument("--tiers", type=str, default=None, help="Comma-separated priority tiers (e.g. 1,2,3,4,5).")
    p_retry.add_argument("--dry-run", action="store_true", help="Report counts without mutating SQLite.")

    p_refetch = subparsers.add_parser("refetch-expiries", parents=[common_env], help="Reset specific expiry IDs back to PENDING.")
    p_refetch.add_argument("--expiry-ids", nargs="+", required=True, help="Comma- or space-separated expiry IDs.")
    p_refetch.add_argument("--dry-run", action="store_true", help="Validate IDs without mutating SQLite.")

    p_reset = subparsers.add_parser("reset-expiry", parents=[common_env], help="Reset specific expiry IDs back to PENDING.")
    p_reset.add_argument("expiry_ids_pos", nargs="*", help="Positional expiry IDs (e.g. 101 102).")
    p_reset.add_argument("--expiry-ids", nargs="*", default=None, help="Comma- or space-separated expiry IDs.")
    p_reset.add_argument("--dry-run", action="store_true", help="Validate IDs without mutating SQLite.")

    p_offload = subparsers.add_parser("mark-offloaded", parents=[common_env], help="Verify SHA-256 manifest, delete local .parquet, and mark OFFLOADED.")
    p_offload.add_argument("--hashes", type=Path, required=True, help="Path to local SHA-256 manifest file.")
    p_offload.add_argument("--dry-run", action="store_true", help="Verify hashes without deleting files or mutating SQLite.")

    p_token = subparsers.add_parser("set-token", parents=[common_env], help="Manually store today's FYERS access token.")
    p_token.add_argument("token", nargs="?", default=None, help="Access token (reads stdin securely if omitted).")

    p_backup = subparsers.add_parser("backup", parents=[common_env], help="Run integrity-gated online gzipped SQLite backup.")
    p_backup.add_argument("--keep-last", type=int, default=3, help="Number of rotating backups to retain (default: 3).")

    p_status = subparsers.add_parser("status", parents=[common_env], help="Print read-only archive progress & guard status.")
    p_status.add_argument("--json", action="store_true", help="Print status report as JSON.")

    return parser


def _execute_sidecar_command(
    args: argparse.Namespace,
    config: AppConfig,
    redactor: SecretRedactingFilter,
) -> int:
    command = args.command

    if command == "status":
        summary = collect_readonly_status(config)
        if getattr(args, "json", False):
            print(json.dumps(summary, indent=2, sort_keys=True))
        else:
            print(
                f"Pipeline DB: {summary['db_path']} (exists={summary['db_exists']})\n"
                f"IST Date:    {summary['ist_date']} | Paused: {summary['paused']} ({summary['pause_reason'] or 'none'})\n"
                f"Free Disk:   {summary['free_disk_gb']:.2f} GB (min={summary['min_free_disk_gb']:.2f} GB)\n"
                f"Token Cache: cached={summary['token_cached']} (ist_date={summary['token_ist_date'] or 'none'})\n"
                f"Underlyings: {summary['underlyings_by_tier']}\n"
                f"Expiries:    {summary['expiries_by_status']}\n"
                f"Contracts:   {summary['contracts_by_status']}\n"
                f"Archive:     rows={summary['total_rows']} bytes={summary['total_file_size_bytes']}\n"
                f"Daily Quota: requests={summary['daily_requests']} 429_hits={summary['daily_rate_limit_hits']}"
            )
        return 0

    if command == "set-token":
        raw_token = _read_manual_token_input(getattr(args, "token", None))
        redactor.add_secrets([raw_token])
        auth = AuthManager(config, config.token_cache_path)
        auth.set_manual_token(raw_token)
        ist_date = auth._current_ist_date()
        print(f"Stored manual FYERS access token for IST date {ist_date} (length={len(raw_token.strip())}).")
        return 0

    if command == "backup":
        if not config.db_path.is_file():
            logger.error("Cannot run backup: SQLite database does not exist at %s", config.db_path)
            return 1
        free_gb = check_free_disk_gb(config.backups_dir)
        if free_gb < config.min_free_disk_gb:
            reason = (
                f"Low free disk space before backup on {config.backups_dir}: {free_gb:.2f} GB < "
                f"MIN_FREE_DISK_GB={config.min_free_disk_gb:.2f} GB"
            )
            logger.critical("DISK CIRCUIT BREAKER: %s", reason)
            db_pause = StateDB(config.db_path)
            try:
                ThreeTierRateLimiter(config, db_pause).write_pause_file(reason)
            finally:
                db_pause.close()
            return 1
        db = StateDB(config.db_path)
        try:
            backup_path = db.backup_gzip(config.backups_dir, keep_last=int(args.keep_last))
            print(f"Backup created: {backup_path}")
            return 0
        except DatabaseIntegrityError as exc:
            logger.critical("Backup aborted due to SQLite integrity failure: %s", exc)
            return 1
        finally:
            db.close()

    if command in ("refetch-expiries", "reset-expiry"):
        if not config.db_path.is_file():
            logger.error("Cannot reset expiries: SQLite database does not exist at %s", config.db_path)
            return 1
        raw_chunks: list[str] = []
        if getattr(args, "expiry_ids", None):
            raw_chunks.extend(args.expiry_ids)
        if getattr(args, "expiry_ids_pos", None):
            raw_chunks.extend(args.expiry_ids_pos)
        expiry_ids = _parse_expiry_ids(raw_chunks)
        db = StateDB(config.db_path)
        try:
            count = reset_expiries_safely(
                db,
                expiry_ids,
                dry_run=bool(args.dry_run),
                staging_dir=config.staging_dir,
            )
            action = "Would reset" if args.dry_run else "Reset"
            print(f"{action} {count} expiry(s) to PENDING: {expiry_ids}")
            return 0
        finally:
            db.close()

    if command == "retry-failed":
        if not config.db_path.is_file():
            logger.error("Cannot retry failed records: SQLite database does not exist at %s", config.db_path)
            return 1
        tiers = parse_tiers_arg(getattr(args, "tiers", None))
        db = StateDB(config.db_path)
        try:
            res = retry_failed_records(db, tiers=tiers, dry_run=bool(args.dry_run))
            print(
                f"retry-failed complete (dry_run={bool(args.dry_run)}): "
                f"contracts_reset={res['contracts_reset']} expiries_reset={res['expiries_reset']}"
            )
            return 0
        finally:
            db.close()

    if command == "mark-offloaded":
        if not config.db_path.is_file():
            logger.error("Cannot mark offloaded: SQLite database does not exist at %s", config.db_path)
            return 1
        db = StateDB(config.db_path)
        try:
            res = mark_offloaded_from_manifest(
                db, config, args.hashes, dry_run=bool(args.dry_run)
            )
            print(json.dumps(res, sort_keys=True))
            return 1 if res["mismatched"] > 0 else 0
        finally:
            db.close()

    raise ValueError(f"Unsupported sidecar command: {command!r}")


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entrypoint returning process exit code."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    is_pipeline_exec = args.command in ("run", "discover", "download", "incremental-sync")
    config = load_config(env_path=args.env_file, ensure_dirs=is_pipeline_exec)
    redactor = configure_logging(config=config)

    try:
        if is_pipeline_exec:
            return asyncio.run(_run_pipeline_async(args, config, redactor))
        return _execute_sidecar_command(args, config, redactor)
    except KeyboardInterrupt:
        logger.info("Interrupted; exiting cleanly.")
        return 0
    except Exception as exc:
        logger.error("Command %r failed: %s", args.command, redactor.sanitize(str(exc)))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
