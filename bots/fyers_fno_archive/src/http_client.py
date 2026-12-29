"""Step 5: Async FYERS HTTP client, retry engine, error classifier, and dynamic candle parser."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date
import logging
import math
import random
from typing import Any, Awaitable, Callable, Iterable, Optional, Sequence

import httpx

from src.auth import AuthFatalError, AuthManager, _redact_secrets
from src.config import AppConfig, format_memory_usage
from src.models import ErrorClass
from src.rate_limiter import (
    PipelinePausedError,
    ThreeTierRateLimiter,
)

logger = logging.getLogger(__name__)

URL_EXPIRY_DATES = "https://api-t1.fyers.in/data/history/fno/expired/expiry-dates"
URL_EXPIRED_CONTRACTS = "https://api-t1.fyers.in/data/history/fno/expired/underlying-symbols"
URL_EXPIRED_CANDLES = "https://api-t1.fyers.in/data/history/fno/expired/historical-data"

DEFAULT_MAX_RETRIES = 5
DEFAULT_CLIENT_ROTATION_COOLDOWN_SEC = 15.0
UPSTREAM_FAILURE_THRESHOLD = 3
UPSTREAM_TIMEOUT_WAVE_THRESHOLD = 6
UPSTREAM_READ_TIMEOUT_ROTATE_THRESHOLD = 8
UPSTREAM_CLOSED_RECOVERY_STREAK = 3
UPSTREAM_BACKOFF_TIERS_SEC: tuple[float, ...] = (60.0, 180.0, 300.0)
UPSTREAM_SLICE_SEC = 1.5
PRIME_PROBE_SYMBOL = "NSE:NIFTY23DECFUT"
PRIME_PROBE_DATE = "2023-12-28"
PLAN_WAIT_BACKOFF_TIERS_SEC: tuple[float, ...] = (600.0, 1200.0, 1800.0, 3600.0, 3600.0, 3600.0)
_STANDARD_PLAN_MARKERS: tuple[str, ...] = ("standard plan limit", "upgrade to fyers prime")
_STANDARD_DAILY_MARKERS: tuple[str, ...] = ("requests/day", "per day", "daily limit")
_STANDARD_MINUTE_MARKERS: tuple[str, ...] = ("requests/minute", "per minute")

_STALE_POOL_ERRORS = (
    httpx.RemoteProtocolError,
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.ReadError,
    httpx.CloseError,
    httpx.StreamError,
)
_TIMEOUT_HTTP_CODES = frozenset((504, 524))


class UpstreamWindowYieldError(RuntimeError):
    """Raised when an upstream outage wait yields cleanly to IST blackout or auth windows."""


class UpstreamShutdownError(RuntimeError):
    """Raised when shutdown (SIGTERM/stop_event) interrupts an upstream wait cleanly."""

TOKEN_EXPIRED_CODES = frozenset((-8, -15, -16, -17))
RATE_LIMITED_CODES = frozenset((-429, -360))
PERMANENT_INVALID_CODES = frozenset((-50, -300, -352))

_TS_ALIASES = frozenset(("timestamp", "ts", "time", "t", "epoch"))
_OPEN_ALIASES = frozenset(("open", "o"))
_HIGH_ALIASES = frozenset(("high", "h"))
_LOW_ALIASES = frozenset(("low", "l"))
_CLOSE_ALIASES = frozenset(("close", "c"))
_VOLUME_ALIASES = frozenset(("volume", "vol", "v"))
_OI_ALIASES = frozenset(("open_interest", "oi"))
_IV_ALIASES = frozenset(("implied_volatility", "iv"))


@dataclass(frozen=True)
class ParsedCandles:
    status: ErrorClass
    rows: list[tuple[Any, ...]]  # 12-tuple: epoch_s, o, h, l, c, vol, oi, iv, delta, gamma, theta, vega
    raw_code: Optional[int]
    message: str
    http_status: Optional[int] = None
    is_timeout: bool = False


def _coerce_code(raw: Any) -> Optional[int]:
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, float):
        return int(raw) if math.isfinite(raw) else None
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        try:
            return int(text)
        except ValueError:
            return None
    return None


def _parse_nullable_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        cleaned = value.strip().lower()
        if cleaned in ("", "nan", "null", "none", "inf", "-inf", "+inf", "infinity"):
            return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed):
        return None
    return parsed


def _parse_nullable_int(value: Any) -> Optional[int]:
    parsed = _parse_nullable_float(value)
    if parsed is None:
        return None
    return int(parsed)


def _parse_timestamp_sec(value: Any) -> int:
    parsed = _parse_nullable_float(value)
    if parsed is None:
        raise ValueError(f"Invalid candle timestamp: {value!r}")
    if parsed > 10_000_000_000:
        return int(parsed // 1000)
    return int(parsed)


def _find_col_index(col_lower: list[str], aliases: frozenset[str], fallback: Optional[int]) -> Optional[int]:
    for idx, name in enumerate(col_lower):
        if name in aliases:
            return idx
    return fallback


def _extract_value(row: list[Any] | tuple[Any, ...], idx: Optional[int]) -> Any:
    if idx is None or idx < 0 or idx >= len(row):
        return None
    return row[idx]


def is_standard_plan_fallback(
    raw_code: Optional[int],
    message: str,
    *,
    status_code: Optional[int] = None,
) -> bool:
    """Return True for FYERS Standard-plan limit/upgrade fallbacks on codes -360/-429/-50."""
    if status_code != 429 and raw_code not in (-360, -429, -50):
        return False
    msg_low = (message or "").lower()
    return any(marker in msg_low for marker in _STANDARD_PLAN_MARKERS)


def is_standard_daily_limit_message(message: str) -> bool:
    msg_low = (message or "").lower()
    return any(marker in msg_low for marker in _STANDARD_DAILY_MARKERS)


def is_standard_minute_limit_message(message: str) -> bool:
    msg_low = (message or "").lower()
    return any(marker in msg_low for marker in _STANDARD_MINUTE_MARKERS)


def _compact_plan_reason(message: str, limit: int = 120) -> str:
    clean = " ".join((message or "standard_plan_limit").split())
    return clean if len(clean) <= limit else (clean[: limit - 3] + "...")


def classify_fyers_response(
    status_code: int,
    payload: Optional[dict[str, Any]],
    *,
    secrets: Iterable[Optional[str]] = (),
    default_message: str = "",
) -> tuple[ErrorClass, Optional[int], str]:
    """Deterministically classify FYERS HTTP status + JSON body into ErrorClass."""
    s_val = ""
    raw_code: Optional[int] = None
    msg = default_message

    if isinstance(payload, dict):
        s_raw = payload.get("s")
        if isinstance(s_raw, str):
            s_val = s_raw.strip().lower()
        raw_code = _coerce_code(payload.get("code"))
        raw_msg = payload.get("message") or payload.get("errmsg") or ""
        if isinstance(raw_msg, str) and raw_msg.strip():
            msg = raw_msg.strip()

    safe_msg = _redact_secrets(msg, secrets) if msg else ""

    if status_code == 401 or raw_code in TOKEN_EXPIRED_CODES:
        return ErrorClass.TOKEN_EXPIRED, raw_code, safe_msg

    if (
        status_code == 429
        or raw_code in RATE_LIMITED_CODES
        or is_standard_plan_fallback(raw_code, safe_msg, status_code=status_code)
    ):
        return ErrorClass.RATE_LIMITED, raw_code, safe_msg

    if status_code >= 500 or status_code == 408:
        return ErrorClass.TRANSIENT, raw_code, safe_msg

    if status_code == 422 or raw_code in PERMANENT_INVALID_CODES:
        return ErrorClass.PERMANENT_INVALID, raw_code, safe_msg

    if 400 <= status_code < 500:
        return ErrorClass.PERMANENT_INVALID, raw_code, safe_msg

    if status_code != 200 or not isinstance(payload, dict):
        return ErrorClass.TRANSIENT, raw_code, safe_msg or f"Unexpected HTTP {status_code}"

    if s_val == "no_data":
        return ErrorClass.NO_DATA, raw_code, safe_msg

    if s_val == "error":
        return ErrorClass.PERMANENT_INVALID, raw_code, safe_msg

    if s_val == "ok":
        return ErrorClass.SUCCESS, raw_code, safe_msg

    return ErrorClass.TRANSIENT, raw_code, safe_msg or "Missing or unrecognized status 's'"


class FyersDataClient:
    """Shared async HTTP FYERS gateway with refcounted pool swap, outage breaker, rate limiting, and TOTP refresh."""

    def __init__(
        self,
        config: AppConfig,
        auth: AuthManager,
        limiter: ThreeTierRateLimiter,
        *,
        sleep_fn: Optional[Callable[[float], Awaitable[None]]] = None,
        jitter_fn: Optional[Callable[[float, float], float]] = None,
        max_retries: int = DEFAULT_MAX_RETRIES,
        timeout: Optional[httpx.Timeout] = None,
        transport: Optional[httpx.AsyncBaseTransport] = None,
        client: Optional[httpx.AsyncClient] = None,
        client_factory: Optional[Callable[[], httpx.AsyncClient]] = None,
        stop_event: Optional[asyncio.Event] = None,
        ignore_market_hours: bool = False,
        proactive_auth_check_fn: Optional[Callable[[], bool]] = None,
        rotation_cooldown_sec: float = DEFAULT_CLIENT_ROTATION_COOLDOWN_SEC,
        plan_probe_symbol: str = PRIME_PROBE_SYMBOL,
        plan_probe_date: str = PRIME_PROBE_DATE,
        plan_backoff_tiers_sec: Sequence[float] = PLAN_WAIT_BACKOFF_TIERS_SEC,
    ) -> None:
        if max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}")

        self._config = config
        self._auth = auth
        self._limiter = limiter
        self._sleep_fn = sleep_fn
        self._jitter_fn = jitter_fn
        self._max_retries = int(max_retries)
        self._timeout = timeout or httpx.Timeout(
            connect=10.0,
            read=float(config.http_read_timeout_sec),
            write=10.0,
            pool=10.0,
        )
        self._transport = transport
        self._client = client
        self._owns_client = client is None
        self._client_factory = client_factory
        self._stop_event = stop_event
        self._ignore_market_hours = bool(ignore_market_hours)
        self._proactive_auth_check_fn = proactive_auth_check_fn
        self._rotation_cooldown_sec = max(0.0, float(rotation_cooldown_sec))

        # Reference-counted client pool state
        self._client_lock: Optional[asyncio.Lock] = None
        self._client_generation: int = 0
        self._client_refs: dict[int, int] = {}
        self._retiring_clients: dict[int, httpx.AsyncClient] = {}
        self._last_rotation_mono: Optional[float] = None
        self._rotation_count: int = 0

        # Shared upstream outage circuit-breaker (independent of 429 rate_limit_hits and PAUSE)
        self._breaker_lock: Optional[asyncio.Lock] = None
        self._consecutive_upstream_failures: int = 0
        self._consecutive_splittable_timeouts: int = 0
        self._consecutive_read_timeouts: int = 0
        self._closed_success_streak: int = 0
        self._breaker_state: str = "CLOSED"  # CLOSED | OPEN | HALF_OPEN
        self._breaker_tier: int = 0
        self._breaker_cooldown_until: Optional[float] = None
        self._breaker_probe_in_flight: bool = False
        self._breaker_reason: str = ""
        self._breaker_last_log_mono: Optional[float] = None

        # Shared Standard-plan [PLAN_WAIT] gate (10m..60m single-flight Prime-only probe recovery)
        tiers = tuple(float(x) for x in plan_backoff_tiers_sec)
        if not tiers:
            raise ValueError("plan_backoff_tiers_sec must not be empty")
        self._plan_probe_symbol = str(plan_probe_symbol or PRIME_PROBE_SYMBOL).strip()
        self._plan_probe_date = str(plan_probe_date or PRIME_PROBE_DATE).strip()
        self._plan_backoff_tiers_sec = tiers
        self._plan_lock: Optional[asyncio.Lock] = None
        self._plan_state: str = "CLOSED"  # CLOSED | OPEN | PROBING
        self._plan_tier: int = 0
        self._plan_cooldown_until: Optional[float] = None
        self._plan_probe_in_flight: bool = False
        self._plan_reason: str = ""
        self._plan_last_log_mono: Optional[float] = None

    def bind_runtime(
        self,
        *,
        stop_event: Optional[asyncio.Event] = None,
        ignore_market_hours: Optional[bool] = None,
        proactive_auth_check_fn: Optional[Callable[[], bool]] = None,
    ) -> None:
        """Bind runtime stop event and window-awareness callbacks cleanly."""
        if stop_event is not None:
            self._stop_event = stop_event
        if ignore_market_hours is not None:
            self._ignore_market_hours = bool(ignore_market_hours)
        if proactive_auth_check_fn is not None:
            self._proactive_auth_check_fn = proactive_auth_check_fn

    def _get_client_lock(self) -> asyncio.Lock:
        if self._client_lock is None:
            self._client_lock = asyncio.Lock()
        return self._client_lock

    def _get_breaker_lock(self) -> asyncio.Lock:
        if self._breaker_lock is None:
            self._breaker_lock = asyncio.Lock()
        return self._breaker_lock

    def _get_plan_lock(self) -> asyncio.Lock:
        if self._plan_lock is None:
            self._plan_lock = asyncio.Lock()
        return self._plan_lock

    @property
    def http_client(self) -> httpx.AsyncClient:
        """Return the active shared ``httpx.AsyncClient``, initializing it if needed."""
        return self._ensure_client()

    def _build_async_client(self) -> httpx.AsyncClient:
        if self._client_factory is not None:
            return self._client_factory()
        pool_cap = max(self._config.max_concurrency, self._config.mcx_max_concurrency)
        if self._config.use_http2:
            max_connections = pool_cap + 2
            max_keepalive_connections = pool_cap
        else:
            http1_pool = max(20, self._config.max_concurrency + 4, pool_cap + 4)
            max_connections = http1_pool
            max_keepalive_connections = http1_pool
        limits = httpx.Limits(
            max_connections=max_connections,
            max_keepalive_connections=max_keepalive_connections,
            keepalive_expiry=20.0,
        )
        kwargs: dict[str, Any] = {
            "http2": self._config.use_http2,
            "limits": limits,
            "timeout": self._timeout,
        }
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return httpx.AsyncClient(**kwargs)

    def _ensure_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = self._build_async_client()
            self._owns_client = True
        return self._client

    async def _checkout_client(self) -> tuple[httpx.AsyncClient, int]:
        async with self._get_client_lock():
            active = self._ensure_client()
            gen = self._client_generation
            self._client_refs[gen] = self._client_refs.get(gen, 0) + 1
            return active, gen

    async def _checkin_client(self, gen: int) -> None:
        to_close: Optional[httpx.AsyncClient] = None
        async with self._get_client_lock():
            cur = self._client_refs.get(gen, 0)
            if cur > 1:
                self._client_refs[gen] = cur - 1
                return
            self._client_refs.pop(gen, None)
            to_close = self._retiring_clients.pop(gen, None)
        if to_close is not None:
            await to_close.aclose()

    async def _rotate_client(self, reason: str, *, force: bool = False) -> bool:
        """Swap active pool cleanly, closing old client only when in-flight refcount reaches 0."""
        close_now: Optional[httpx.AsyncClient] = None
        old_gen = -1
        new_gen = -1
        pending_siblings = 0
        async with self._get_client_lock():
            if not self._owns_client or self._client is None:
                return False
            now_mono = self._limiter._monotonic()
            if (
                not force
                and self._last_rotation_mono is not None
                and (now_mono - self._last_rotation_mono) < self._rotation_cooldown_sec
            ):
                return False
            old_client = self._client
            old_gen = self._client_generation
            self._client = self._build_async_client()
            self._client_generation += 1
            new_gen = self._client_generation
            self._last_rotation_mono = now_mono
            self._rotation_count += 1
            pending_siblings = self._client_refs.get(old_gen, 0)
            if pending_siblings <= 0:
                self._client_refs.pop(old_gen, None)
                close_now = old_client
            else:
                self._retiring_clients[old_gen] = old_client

        logger.warning(
            "Rotated HTTP client pool (gen=%d->%d, deferred_siblings=%d): %s",
            old_gen,
            new_gen,
            pending_siblings,
            reason,
        )
        if close_now is not None:
            await close_now.aclose()
        return True

    async def __aenter__(self) -> FyersDataClient:
        self._ensure_client()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Flush rate-limiter metrics and close owned active and retiring HTTP clients."""
        self._limiter.flush_daily_counter()
        clients_to_close: list[httpx.AsyncClient] = []
        async with self._get_client_lock():
            if self._client is not None and self._owns_client:
                clients_to_close.append(self._client)
                self._client = None
            clients_to_close.extend(self._retiring_clients.values())
            self._retiring_clients.clear()
            self._client_refs.clear()
        for c in clients_to_close:
            try:
                await c.aclose()
            except Exception as exc:
                logger.debug("Ignoring client close error during shutdown: %s", exc)

    async def _sleep(self, seconds: float) -> None:
        if seconds <= 0.0:
            return
        if self._sleep_fn is not None:
            await self._sleep_fn(seconds)
            return
        if self._stop_event is not None:
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            except asyncio.TimeoutError:
                pass
            return
        await asyncio.sleep(seconds)

    def _needs_proactive_auth(self) -> bool:
        if self._proactive_auth_check_fn is not None:
            return bool(self._proactive_auth_check_fn())
        today_str = self._limiter.now_ist().date().isoformat()
        return getattr(self._auth, "proactive_refresh_ist_date", None) != today_str

    def _check_gate_interrupts(self, gate_label: str = "upstream outage") -> None:
        if self._stop_event is not None and self._stop_event.is_set():
            raise UpstreamShutdownError(f"Shutdown requested during {gate_label} wait")
        pause_reason = self._limiter.pause_file_reason()
        if pause_reason is not None:
            raise PipelinePausedError(f"Pipeline paused: {pause_reason}")
        if not self._ignore_market_hours and self._limiter.is_market_blackout_now():
            raise UpstreamWindowYieldError(f"Market-hours blackout started during {gate_label} wait")
        if (
            not self._ignore_market_hours
            and self._limiter.is_auth_window_now()
            and self._needs_proactive_auth()
        ):
            raise UpstreamWindowYieldError(
                f"Proactive 06:32-06:37 IST auth window active during {gate_label} wait"
            )

    def _check_upstream_interrupts(self) -> None:
        self._check_gate_interrupts("upstream outage")

    def _trip_auth_pause(self, exc: AuthFatalError) -> None:
        safe_reason = _redact_secrets(str(exc), self._secrets(self._auth.current_access_token))
        self._limiter.write_pause_file(f"FATAL AUTH ERROR: {safe_reason}")

    async def ensure_fresh_token_if_stale(self) -> Optional[str]:
        """Refresh token single-flight if cached token crossed 06:30 IST, IST date, or JWT exp."""
        stale, _ = self._auth.is_token_stale()
        if not stale:
            return self._auth.current_access_token
        active_client, client_gen = await self._checkout_client()
        try:
            return await self._auth.ensure_fresh_token_if_stale(active_client)
        except AuthFatalError as exc:
            self._trip_auth_pause(exc)
            raise
        finally:
            await self._checkin_client(client_gen)

    async def _release_aborted_plan_probe(self) -> None:
        async with self._get_plan_lock():
            if self._plan_state == "PROBING" and self._plan_probe_in_flight:
                self._plan_probe_in_flight = False
                self._plan_state = "OPEN"
                if self._plan_cooldown_until is None:
                    self._plan_cooldown_until = self._limiter._monotonic()

    async def _handle_standard_plan_limit(self, message: str) -> None:
        """Coalesce workers into shared [PLAN_WAIT]; count only initial requests/minute wave as 1 strike."""
        entered_log: Optional[str] = None
        coalesced_log: Optional[str] = None
        async with self._get_plan_lock():
            now_mono = self._limiter._monotonic()
            reason_summary = _compact_plan_reason(message)
            if self._plan_state == "CLOSED":
                is_minute_wave = (
                    is_standard_minute_limit_message(message)
                    and not is_standard_daily_limit_message(message)
                )
                if is_minute_wave:
                    self._limiter.record_rate_limit_strike_once(reason=reason_summary)

                first_sleep = self._plan_backoff_tiers_sec[0]
                self._plan_state = "OPEN"
                self._plan_tier = 0
                self._plan_cooldown_until = now_mono + first_sleep
                self._plan_probe_in_flight = False
                self._plan_reason = reason_summary
                self._plan_last_log_mono = now_mono
                rstats = self._limiter.get_rate_stats()
                entered_log = (
                    f"[PLAN_WAIT] tier=1/{len(self._plan_backoff_tiers_sec)} sleep={first_sleep:.0f}s "
                    f"reason={reason_summary} strikes={rstats['hits_429']}/{rstats['max_hits']} "
                    f"day={rstats['daily_used']}/{rstats['daily_cap']} mem={format_memory_usage()}"
                )
            else:
                coalesced_log = (
                    f"[PLAN_WAIT] Coalesced worker into active tier={self._plan_tier + 1}/"
                    f"{len(self._plan_backoff_tiers_sec)} (0 additional strikes)"
                )

        if entered_log is not None:
            logger.warning("%s", entered_log)
        elif coalesced_log is not None:
            logger.info("%s", coalesced_log)

    async def _execute_single_flight_plan_probe(self) -> None:
        """Fire strictly 1 >2yr expired NSE F&O candle probe to verify Prime restoration."""
        probe_succeeded = False
        candles_count = 0
        fail_summary = "probe_rejected"

        async def _fire_probe_once() -> tuple[Optional[httpx.Response], Optional[Exception]]:
            headers = self._auth.get_auth_header()
            active_client, client_gen = await self._checkout_client()
            probe_params: dict[str, Any] = {
                "symbol": self._plan_probe_symbol,
                "resolution": "1",
                "date_format": 1,
                "range_from": self._plan_probe_date,
                "range_to": self._plan_probe_date,
                "include_oi": 1,
            }
            try:
                resp = await active_client.get(URL_EXPIRED_CANDLES, params=probe_params, headers=headers)
                return resp, None
            except (httpx.TransportError, httpx.DecodingError, httpx.StreamError) as exc:
                if isinstance(exc, _STALE_POOL_ERRORS):
                    await self._rotate_client(f"plan probe {type(exc).__name__}")
                return None, exc
            finally:
                await self._checkin_client(client_gen)

        try:
            self._check_gate_interrupts("[PLAN_WAIT]")
            await self.ensure_fresh_token_if_stale()
            try:
                self._auth.get_auth_header()
            except AuthFatalError:
                auth_client, auth_gen = await self._checkout_client()
                try:
                    await self._auth.refresh_access_token(auth_client)
                except AuthFatalError as exc:
                    self._trip_auth_pause(exc)
                    raise
                finally:
                    await self._checkin_client(auth_gen)

            self._check_gate_interrupts("[PLAN_WAIT]")
            await self._limiter.acquire()
            self._check_gate_interrupts("[PLAN_WAIT]")

            resp, transport_exc = await _fire_probe_once()
            refreshed_during_probe = False
            if resp is not None:
                used_tok = self._extract_token(self._auth.get_auth_header())
                secrets = self._secrets(used_tok)
                pre_payload: Optional[dict[str, Any]] = None
                try:
                    decoded_pre = resp.json()
                    if isinstance(decoded_pre, dict):
                        pre_payload = decoded_pre
                except ValueError:
                    pre_payload = None
                pre_status, _, pre_msg = classify_fyers_response(
                    int(resp.status_code), pre_payload, secrets=secrets
                )
                if pre_status == ErrorClass.TOKEN_EXPIRED:
                    logger.warning(
                        "[PLAN_WAIT] Probe hit expired token (%s); refreshing once before retrying probe.",
                        pre_msg or f"HTTP {resp.status_code}",
                    )
                    ref_client, ref_gen = await self._checkout_client()
                    try:
                        await self._auth.refresh_access_token(ref_client, failed_token=used_tok)
                    except AuthFatalError as exc:
                        self._trip_auth_pause(exc)
                        raise
                    finally:
                        await self._checkin_client(ref_gen)
                    refreshed_during_probe = True
                    await self._limiter.acquire()
                    self._check_gate_interrupts("[PLAN_WAIT]")
                    resp, transport_exc = await _fire_probe_once()

            if transport_exc is not None:
                fail_summary = _compact_plan_reason(
                    _redact_secrets(
                        f"{type(transport_exc).__name__}: {transport_exc}",
                        self._secrets(self._auth.current_access_token),
                    )
                )
            elif resp is not None:
                resp_status = int(resp.status_code)
                secrets = self._secrets(self._auth.current_access_token)
                payload: Optional[dict[str, Any]] = None
                default_msg = ""
                try:
                    decoded = resp.json()
                    if isinstance(decoded, dict):
                        payload = decoded
                    else:
                        default_msg = f"Unexpected JSON type {type(decoded).__name__}"
                except ValueError:
                    default_msg = f"Invalid JSON (HTTP {resp_status})"

                status, raw_code, message = classify_fyers_response(
                    resp_status,
                    payload,
                    secrets=secrets,
                    default_message=default_msg,
                )
                if status == ErrorClass.TOKEN_EXPIRED and refreshed_during_probe:
                    fatal = AuthFatalError(
                        "FYERS Prime probe still rejected after TOTP token refresh "
                        f"({message or f'HTTP {resp_status}'})."
                    )
                    self._trip_auth_pause(fatal)
                    raise fatal
                if (
                    resp_status == 200
                    and isinstance(payload, dict)
                    and status == ErrorClass.SUCCESS
                    and not is_standard_plan_fallback(raw_code, message, status_code=resp_status)
                ):
                    parsed = self.parse_candle_payload(payload, consume=True)
                    payload.clear()
                    if parsed.status == ErrorClass.SUCCESS and len(parsed.rows) > 0:
                        probe_succeeded = True
                        candles_count = len(parsed.rows)
                    else:
                        fail_summary = parsed.message or f"Probe returned empty candles ({parsed.status.value})"
                else:
                    fail_summary = _compact_plan_reason(
                        message or f"HTTP {resp_status} code={raw_code} ({status.value})"
                    )
        except BaseException:
            await self._release_aborted_plan_probe()
            raise

        recover_log: Optional[str] = None
        next_sleep_log: Optional[str] = None
        exhausted_pause_msg: Optional[str] = None

        async with self._get_plan_lock():
            probe_num = self._plan_tier + 1
            total_probes = len(self._plan_backoff_tiers_sec)
            now_mono = self._limiter._monotonic()
            rstats = self._limiter.get_rate_stats()
            if probe_succeeded:
                self._plan_state = "CLOSED"
                self._plan_tier = 0
                self._plan_cooldown_until = None
                self._plan_probe_in_flight = False
                self._plan_reason = ""
                self._plan_last_log_mono = None
                recover_log = (
                    f"[PLAN_RECOVERED] probe={probe_num}/{total_probes} "
                    f"symbol={self._plan_probe_symbol} date={self._plan_probe_date} candles={candles_count} "
                    f"strikes={rstats['hits_429']}/{rstats['max_hits']} mem={format_memory_usage()}"
                )
            else:
                next_tier = self._plan_tier + 1
                if next_tier >= total_probes:
                    self._plan_state = "CLOSED"
                    self._plan_tier = 0
                    self._plan_cooldown_until = None
                    self._plan_probe_in_flight = False
                    self._plan_reason = ""
                    self._plan_last_log_mono = None
                    exhausted_pause_msg = (
                        f"FYERS Prime not restored after {total_probes} [PLAN_WAIT] probes (~4h): {fail_summary}"
                    )
                else:
                    next_sleep = self._plan_backoff_tiers_sec[next_tier]
                    self._plan_tier = next_tier
                    self._plan_state = "OPEN"
                    self._plan_cooldown_until = now_mono + next_sleep
                    self._plan_probe_in_flight = False
                    self._plan_reason = fail_summary
                    self._plan_last_log_mono = now_mono
                    next_sleep_log = (
                        f"[PLAN_WAIT] probe={probe_num}/{total_probes} rejected ({fail_summary}); "
                        f"tier={next_tier + 1}/{total_probes} sleep={next_sleep:.0f}s "
                        f"strikes={rstats['hits_429']}/{rstats['max_hits']} mem={format_memory_usage()}"
                    )

        if recover_log is not None:
            async with self._get_breaker_lock():
                self._consecutive_upstream_failures = 0
            logger.info("%s", recover_log)
            return

        if exhausted_pause_msg is not None:
            self._limiter.write_pause_file(exhausted_pause_msg)
            logger.critical("[PLAN_EXHAUSTED] %s", exhausted_pause_msg)
            raise PipelinePausedError(f"Pipeline paused: {exhausted_pause_msg}")

        if next_sleep_log is not None:
            logger.warning("%s", next_sleep_log)

    async def _enter_plan_gate(self) -> None:
        """Sleep during [PLAN_WAIT] in <= 1.5s slices and run single-flight Prime probes."""
        while True:
            self._check_gate_interrupts("[PLAN_WAIT]")
            sleep_for = 0.0
            run_probe = False
            periodic_log: Optional[str] = None
            idle_log_interval = int(self._config.idle_log_interval_sec)

            async with self._get_plan_lock():
                if self._plan_state == "CLOSED":
                    return
                now_mono = self._limiter._monotonic()
                if self._plan_state == "OPEN":
                    until = self._plan_cooldown_until if self._plan_cooldown_until is not None else now_mono
                    rem = until - now_mono
                    if rem > 1e-6:
                        sleep_for = min(rem, UPSTREAM_SLICE_SEC)
                        if idle_log_interval > 0 and (
                            self._plan_last_log_mono is None
                            or (now_mono - self._plan_last_log_mono) >= float(idle_log_interval)
                        ):
                            self._plan_last_log_mono = now_mono
                            rstats = self._limiter.get_rate_stats()
                            periodic_log = (
                                f"[PLAN_WAIT] tier={self._plan_tier + 1}/{len(self._plan_backoff_tiers_sec)} "
                                f"remaining={rem:.0f}s reason={self._plan_reason or 'standard_plan'} "
                                f"strikes={rstats['hits_429']}/{rstats['max_hits']} mem={format_memory_usage()}"
                            )
                    else:
                        self._plan_state = "PROBING"
                        self._plan_probe_in_flight = True
                        run_probe = True
                elif self._plan_state == "PROBING":
                    if not self._plan_probe_in_flight:
                        self._plan_probe_in_flight = True
                        run_probe = True
                    else:
                        sleep_for = min(0.25, UPSTREAM_SLICE_SEC)

            if run_probe:
                await self._execute_single_flight_plan_probe()
                continue

            if periodic_log is not None:
                logger.warning("%s", periodic_log)
            await self._sleep(sleep_for)

    def _format_upstream_wait_log(
        self,
        *,
        reason: str,
        failures: int,
        sleep_sec: float,
        tier_idx: int,
    ) -> str:
        return (
            f"[UPSTREAM_WAIT] reason={reason} consecutive_failures={failures} "
            f"sleep={sleep_sec:.0f}s tier={tier_idx + 1}/{len(UPSTREAM_BACKOFF_TIERS_SEC)} "
            f"mem={format_memory_usage()}"
        )

    @property
    def is_waiting_gate(self) -> bool:
        """Return True while [UPSTREAM_WAIT], [PLAN_WAIT], or 429 cooldown pauses traffic."""
        return (
            self._breaker_state != "CLOSED"
            or self._plan_state != "CLOSED"
            or self._limiter.cooldown_remaining_sec > 0.0
        )

    def _read_timeout_rotate_threshold(self) -> int:
        return max(UPSTREAM_READ_TIMEOUT_ROTATE_THRESHOLD, int(self._config.max_concurrency))

    def _timeout_wave_threshold(self) -> int:
        conc = int(self._config.max_concurrency)
        if conc <= 6:
            return UPSTREAM_TIMEOUT_WAVE_THRESHOLD
        return max(UPSTREAM_TIMEOUT_WAVE_THRESHOLD, conc + 4)

    async def _enter_upstream_gate(self) -> bool:
        """Block cleanly during upstream outage cooldowns; return True if selected as single half-open probe."""
        log_interval = int(self._config.idle_log_interval_sec)
        while True:
            self._check_upstream_interrupts()
            sleep_for = 0.0
            log_msg: Optional[str] = None
            async with self._get_breaker_lock():
                if self._breaker_state == "CLOSED":
                    return False

                now_mono = self._limiter._monotonic()
                if self._breaker_state == "OPEN":
                    until = self._breaker_cooldown_until if self._breaker_cooldown_until is not None else now_mono
                    rem = until - now_mono
                    if rem > 1e-6:
                        sleep_for = min(rem, UPSTREAM_SLICE_SEC)
                        if log_interval > 0 and (
                            self._breaker_last_log_mono is None
                            or (now_mono - self._breaker_last_log_mono) >= float(log_interval)
                        ):
                            self._breaker_last_log_mono = now_mono
                            log_msg = self._format_upstream_wait_log(
                                reason=self._breaker_reason or "upstream_error",
                                failures=self._consecutive_upstream_failures,
                                sleep_sec=rem,
                                tier_idx=self._breaker_tier,
                            )
                    else:
                        self._breaker_state = "HALF_OPEN"
                        self._breaker_probe_in_flight = True
                        return True
                elif self._breaker_state == "HALF_OPEN":
                    if not self._breaker_probe_in_flight:
                        self._breaker_probe_in_flight = True
                        return True
                    sleep_for = min(0.25, UPSTREAM_SLICE_SEC)

            if log_msg is not None:
                logger.warning("%s", log_msg)
            await self._sleep(sleep_for)

    async def _record_read_timeout_wave(self) -> bool:
        """Track consecutive ReadTimeouts; return True when staggered pool rotation is warranted."""
        threshold = self._read_timeout_rotate_threshold()
        async with self._get_breaker_lock():
            self._closed_success_streak = 0
            self._consecutive_read_timeouts += 1
            if self._consecutive_read_timeouts >= threshold:
                self._consecutive_read_timeouts = 0
                return True
            return False

    async def _record_upstream_success(self, *, is_probe: bool = False) -> None:
        was_recovering = False
        async with self._get_breaker_lock():
            if not is_probe and self._breaker_state != "CLOSED":
                return
            self._consecutive_read_timeouts = 0
            self._consecutive_splittable_timeouts = 0
            if self._breaker_state != "CLOSED":
                was_recovering = True
                self._consecutive_upstream_failures = 0
                self._closed_success_streak = 0
                self._breaker_state = "CLOSED"
                self._breaker_tier = 0
                self._breaker_cooldown_until = None
                self._breaker_probe_in_flight = False
                self._breaker_reason = ""
                self._breaker_last_log_mono = None
            elif self._consecutive_upstream_failures > 0:
                self._closed_success_streak += 1
                if self._closed_success_streak >= UPSTREAM_CLOSED_RECOVERY_STREAK:
                    self._consecutive_upstream_failures = 0
                    self._closed_success_streak = 0
        if was_recovering:
            logger.info("[UPSTREAM_RECOVERED] Circuit-breaker reset to CLOSED mem=%s", format_memory_usage())

    async def _handle_upstream_exhaustion(
        self,
        *,
        reason: str,
        count_for_breaker: bool,
        is_probe: bool,
        should_rotate: bool,
    ) -> bool:
        """Record distinct upstream exhaustion/probe failure. Return True if caller should stay in breaker loop."""
        trip_log: Optional[str] = None
        need_rotate = False
        stay_in_gate = False

        async with self._get_breaker_lock():
            now_mono = self._limiter._monotonic()
            self._closed_success_streak = 0
            if is_probe:
                self._breaker_probe_in_flight = False
                self._consecutive_upstream_failures += 1
                if self._breaker_state == "OPEN":
                    stay_in_gate = True
                else:
                    self._breaker_tier = min(self._breaker_tier + 1, len(UPSTREAM_BACKOFF_TIERS_SEC) - 1)
                    backoff_sec = UPSTREAM_BACKOFF_TIERS_SEC[self._breaker_tier]
                    self._breaker_state = "OPEN"
                    self._breaker_cooldown_until = now_mono + backoff_sec
                    self._breaker_reason = reason
                    self._breaker_last_log_mono = now_mono
                    trip_log = self._format_upstream_wait_log(
                        reason=reason,
                        failures=self._consecutive_upstream_failures,
                        sleep_sec=backoff_sec,
                        tier_idx=self._breaker_tier,
                    )
                    need_rotate = should_rotate
                    stay_in_gate = True
            elif self._breaker_state != "CLOSED":
                # Breaker already active from sibling; enter shared wait instead of marking contract FAILED.
                stay_in_gate = True
            elif count_for_breaker:
                self._consecutive_upstream_failures += 1
                if self._consecutive_upstream_failures >= UPSTREAM_FAILURE_THRESHOLD:
                    self._breaker_tier = 0
                    backoff_sec = UPSTREAM_BACKOFF_TIERS_SEC[self._breaker_tier]
                    self._breaker_state = "OPEN"
                    self._breaker_cooldown_until = now_mono + backoff_sec
                    self._breaker_probe_in_flight = False
                    self._breaker_reason = reason
                    self._breaker_last_log_mono = now_mono
                    trip_log = self._format_upstream_wait_log(
                        reason=reason,
                        failures=self._consecutive_upstream_failures,
                        sleep_sec=backoff_sec,
                        tier_idx=self._breaker_tier,
                    )
                    need_rotate = True
                    stay_in_gate = True
            elif "timeout" in reason.lower() or reason.startswith("HTTP_5"):
                wave_threshold = self._timeout_wave_threshold()
                self._consecutive_splittable_timeouts += 1
                if self._consecutive_splittable_timeouts >= wave_threshold:
                    wave_count = self._consecutive_splittable_timeouts
                    self._consecutive_splittable_timeouts = 0
                    self._consecutive_upstream_failures = max(
                        self._consecutive_upstream_failures, UPSTREAM_FAILURE_THRESHOLD
                    )
                    self._breaker_tier = 0
                    backoff_sec = UPSTREAM_BACKOFF_TIERS_SEC[self._breaker_tier]
                    self._breaker_state = "OPEN"
                    self._breaker_cooldown_until = now_mono + backoff_sec
                    self._breaker_probe_in_flight = False
                    self._breaker_reason = f"timeout_wave_{reason}"
                    self._breaker_last_log_mono = now_mono
                    trip_log = self._format_upstream_wait_log(
                        reason=self._breaker_reason,
                        failures=wave_count,
                        sleep_sec=backoff_sec,
                        tier_idx=self._breaker_tier,
                    )
                    need_rotate = True
                    stay_in_gate = True

        if need_rotate:
            await self._rotate_client(f"upstream breaker: {reason}", force=True)
        if trip_log is not None:
            logger.warning("%s", trip_log)
        return stay_in_gate

    async def _release_aborted_probe(self) -> None:
        async with self._get_breaker_lock():
            if self._breaker_state == "HALF_OPEN" and self._breaker_probe_in_flight:
                self._breaker_probe_in_flight = False
                self._breaker_state = "OPEN"
                self._breaker_cooldown_until = self._limiter._monotonic()

    def _jitter(self, low: float, high: float) -> float:
        if self._jitter_fn is not None:
            return float(self._jitter_fn(low, high))
        return random.uniform(low, high)

    def _secrets(self, used_token: Optional[str] = None) -> list[str]:
        app_prefix, _ = self._config.fyers_app_id.rsplit("-", 1)
        items = [
            self._config.fyers_pin,
            self._config.fyers_totp_key,
            self._config.fyers_secret_key,
            self._config.fyers_client_id,
            self._config.fyers_app_id,
            app_prefix,
        ]
        if used_token:
            items.append(used_token)
        return items

    @staticmethod
    def _extract_token(headers: dict[str, str]) -> Optional[str]:
        auth_val = headers.get("Authorization", "")
        if ":" in auth_val:
            return auth_val.partition(":")[2] or None
        return None

    async def _handle_transient_failure(
        self,
        *,
        is_probe: bool,
        reason: str,
        is_timeout_err: bool,
        stale_pool: bool,
        retry_attempt: int,
        timeout_failures: int,
        read_retry_cap: int,
        max_read_timeout_retries: Optional[int],
        count_timeout_as_outage: bool,
    ) -> tuple[bool, bool, int, int, Optional[float]]:
        """Process a transport or HTTP 5xx/non-JSON transient failure.

        Returns ``(should_return_transient, reset_probe_active, new_retry_attempt, new_timeout_failures, sleep_delay)``.
        """
        if is_probe:
            await self._handle_upstream_exhaustion(
                reason=reason,
                count_for_breaker=True,
                is_probe=True,
                should_rotate=stale_pool or is_timeout_err,
            )
            return False, False, retry_attempt, timeout_failures, None

        new_timeout_failures = timeout_failures + (1 if is_timeout_err else 0)
        fast_timeout_mode = is_timeout_err and max_read_timeout_retries is not None
        exhausted = (
            new_timeout_failures > read_retry_cap
            if fast_timeout_mode
            else retry_attempt >= self._max_retries
        )
        if exhausted:
            breaker_eligible = (not is_timeout_err) or count_timeout_as_outage
            stay_in_gate = await self._handle_upstream_exhaustion(
                reason=reason,
                count_for_breaker=breaker_eligible,
                is_probe=False,
                should_rotate=stale_pool,
            )
            if stay_in_gate:
                return False, False, 0, 0, None
            return True, False, retry_attempt, new_timeout_failures, None

        base = float(2**retry_attempt)
        delay = base + self._jitter(0.0, 0.25 * base)
        return False, False, retry_attempt + 1, new_timeout_failures, delay

    async def _dispatch_once(
        self,
        url: str,
        params: dict[str, Any],
        headers: dict[str, str],
        secrets: list[str],
    ) -> tuple[
        Optional[Exception],
        Optional[int],
        Optional[dict[str, Any]],
        ErrorClass,
        Optional[int],
        str,
    ]:
        """Execute a single refcounted HTTP GET and classify transport/HTTP/JSON outcomes."""
        active_client, client_gen = await self._checkout_client()
        transport_exc: Optional[Exception] = None
        response: Optional[httpx.Response] = None
        try:
            response = await active_client.get(url, params=params, headers=headers)
        except (httpx.TransportError, httpx.DecodingError, httpx.StreamError) as exc:
            transport_exc = exc
        finally:
            await self._checkin_client(client_gen)

        if transport_exc is not None:
            return transport_exc, None, None, ErrorClass.TRANSIENT, None, ""

        assert response is not None
        resp_status = int(response.status_code)
        payload: Optional[dict[str, Any]] = None
        default_msg = ""
        try:
            decoded = response.json()
            if isinstance(decoded, dict):
                payload = decoded
            else:
                default_msg = f"Unexpected JSON payload type: {type(decoded).__name__}"
            del decoded
        except ValueError:
            default_msg = f"Invalid JSON response (HTTP {resp_status})"
        del response

        status, raw_code, message = classify_fyers_response(
            resp_status,
            payload,
            secrets=secrets,
            default_message=default_msg,
        )
        return None, resp_status, payload, status, raw_code, message

    async def _refresh_token_once_or_pause(
        self,
        *,
        already_refreshed: bool,
        failed_token: Optional[str],
        resp_status: int,
        message: str,
    ) -> None:
        """Refresh expired token once per request loop or trip permanent auth PAUSE."""
        if already_refreshed:
            fatal = AuthFatalError(
                "FYERS request still rejected after TOTP token refresh "
                f"({message or f'HTTP {resp_status}'})."
            )
            self._trip_auth_pause(fatal)
            raise fatal
        logger.warning(
            "FYERS token expired/rejected (%s); acquiring single-flight refresh.",
            message or f"HTTP {resp_status}",
        )
        refresh_client, refresh_gen = await self._checkout_client()
        try:
            await self._auth.refresh_access_token(refresh_client, failed_token=failed_token)
        except AuthFatalError as exc:
            self._trip_auth_pause(exc)
            raise
        finally:
            await self._checkin_client(refresh_gen)

    async def _get_with_retry(
        self,
        url: str,
        params: dict[str, Any],
        *,
        max_read_timeout_retries: Optional[int] = None,
        count_timeout_as_outage: bool = True,
    ) -> tuple[ErrorClass, Optional[dict[str, Any]], Optional[int], str, Optional[int], bool]:
        """Execute GET with refcounted pool swap, outage breaker, rate limits, TOTP refresh, and retries."""
        pause_reason = self._limiter.pause_file_reason()
        if pause_reason is not None:
            raise PipelinePausedError(f"Pipeline paused: {pause_reason}")

        self._ensure_client()
        auth_refreshed_once = False
        read_retry_cap = (
            min(self._max_retries, max(0, int(max_read_timeout_retries)))
            if max_read_timeout_retries is not None
            else self._max_retries
        )

        try:
            self._auth.get_auth_header()
        except AuthFatalError:
            active_client, client_gen = await self._checkout_client()
            try:
                await self._auth.refresh_access_token(active_client)
            except AuthFatalError as exc:
                self._trip_auth_pause(exc)
                raise
            finally:
                await self._checkin_client(client_gen)
            auth_refreshed_once = True

        retry_attempt = 0
        timeout_failures = 0
        while True:
            await self._enter_plan_gate()
            is_probe = await self._enter_upstream_gate()
            probe_active = is_probe
            lightweight_probe = (
                is_probe
                and url == URL_EXPIRED_CANDLES
                and not count_timeout_as_outage
                and str(params.get("resolution", "")) != "1D"
            )
            try:
                await self._limiter.acquire()
                if self._plan_state != "CLOSED" or (not is_probe and self._breaker_state != "CLOSED"):
                    continue

                headers = self._auth.get_auth_header()
                used_token = self._extract_token(headers)
                secrets = self._secrets(used_token)

                req_params = params
                if lightweight_probe:
                    # Probe gateway health with 1D no-Greeks instead of an unsplit heavy >14d chunk.
                    probe_day = str(params.get("range_to") or params.get("range_from") or self._plan_probe_date)
                    req_params = {
                        "symbol": params["symbol"],
                        "resolution": "1D",
                        "date_format": 1,
                        "range_from": probe_day,
                        "range_to": probe_day,
                        "include_oi": 1,
                    }

                transport_exc, resp_status, payload, status, raw_code, message = await self._dispatch_once(
                    url,
                    req_params,
                    headers,
                    secrets,
                )

                if lightweight_probe:
                    if transport_exc is not None:
                        is_timeout_err = isinstance(transport_exc, httpx.ReadTimeout)
                        stale_pool = isinstance(transport_exc, _STALE_POOL_ERRORS)
                        await self._handle_upstream_exhaustion(
                            reason=type(transport_exc).__name__,
                            count_for_breaker=True,
                            is_probe=True,
                            should_rotate=stale_pool or is_timeout_err,
                        )
                        probe_active = False
                        continue

                    assert resp_status is not None
                    if status == ErrorClass.TRANSIENT:
                        is_timeout_err = resp_status in _TIMEOUT_HTTP_CODES
                        reason_tag = (
                            f"HTTP_{resp_status}"
                            if payload is not None or resp_status >= 500
                            else f"HTTP_{resp_status}_NON_JSON"
                        )
                        await self._handle_upstream_exhaustion(
                            reason=reason_tag,
                            count_for_breaker=True,
                            is_probe=True,
                            should_rotate=is_timeout_err,
                        )
                        probe_active = False
                        continue

                    if status == ErrorClass.TOKEN_EXPIRED:
                        await self._refresh_token_once_or_pause(
                            already_refreshed=auth_refreshed_once,
                            failed_token=used_token,
                            resp_status=resp_status,
                            message=message,
                        )
                        auth_refreshed_once = True
                        await self._release_aborted_probe()
                        probe_active = False
                        continue

                    if status == ErrorClass.RATE_LIMITED:
                        await self._release_aborted_probe()
                        probe_active = False
                        if is_standard_plan_fallback(raw_code, message, status_code=resp_status):
                            await self._handle_standard_plan_limit(message)
                            continue
                        if raw_code == -360:
                            logger.warning(
                                "FYERS Prime-plan rate/concurrency limit hit (code=-360): %s",
                                message or "rate limit",
                            )
                        await self._limiter.trigger_cooldown()
                        continue

                    if isinstance(payload, dict):
                        payload.clear()
                    await self._record_upstream_success(is_probe=True)
                    probe_active = False
                    continue

                if transport_exc is not None:
                    safe_exc = _redact_secrets(f"{type(transport_exc).__name__}: {transport_exc}", secrets)
                    is_timeout_err = isinstance(transport_exc, httpx.ReadTimeout)
                    stale_pool = isinstance(transport_exc, _STALE_POOL_ERRORS)
                    if stale_pool:
                        await self._rotate_client(type(transport_exc).__name__)
                    elif not is_probe and is_timeout_err and await self._record_read_timeout_wave():
                        await self._rotate_client("ReadTimeout wave")

                    should_ret, next_probe, retry_attempt, timeout_failures, delay = (
                        await self._handle_transient_failure(
                            is_probe=is_probe,
                            reason=type(transport_exc).__name__,
                            is_timeout_err=is_timeout_err,
                            stale_pool=stale_pool,
                            retry_attempt=retry_attempt,
                            timeout_failures=timeout_failures,
                            read_retry_cap=read_retry_cap,
                            max_read_timeout_retries=max_read_timeout_retries,
                            count_timeout_as_outage=count_timeout_as_outage,
                        )
                    )
                    probe_active = next_probe
                    if should_ret:
                        cap = (
                            read_retry_cap
                            if (is_timeout_err and max_read_timeout_retries is not None)
                            else self._max_retries
                        )
                        if is_timeout_err and max_read_timeout_retries is not None:
                            logger.warning(
                                "HTTP ReadTimeout reached fast split threshold (%d/%d) for %s; yielding for split.",
                                cap,
                                cap,
                                url,
                            )
                        else:
                            logger.error(
                                "HTTP transport error exhausted retries (%d/%d) for %s: %s",
                                retry_attempt if max_read_timeout_retries is None else cap,
                                cap,
                                url,
                                safe_exc,
                            )
                        return ErrorClass.TRANSIENT, None, None, safe_exc, None, is_timeout_err
                    if delay is not None:
                        cap = (
                            read_retry_cap
                            if (is_timeout_err and max_read_timeout_retries is not None)
                            else self._max_retries
                        )
                        logger.warning(
                            "HTTP transport error (%s), retry %d/%d in %.2fs.",
                            safe_exc,
                            retry_attempt if max_read_timeout_retries is None else min(retry_attempt, cap),
                            cap,
                            delay,
                        )
                        await self._sleep(delay)
                    continue

                assert resp_status is not None
                if status == ErrorClass.TRANSIENT:
                    is_timeout_err = resp_status in _TIMEOUT_HTTP_CODES
                    if not is_probe and is_timeout_err and await self._record_read_timeout_wave():
                        await self._rotate_client(f"HTTP_{resp_status} wave")
                    reason_tag = (
                        f"HTTP_{resp_status}"
                        if payload is not None or resp_status >= 500
                        else f"HTTP_{resp_status}_NON_JSON"
                    )
                    should_ret, next_probe, retry_attempt, timeout_failures, delay = (
                        await self._handle_transient_failure(
                            is_probe=is_probe,
                            reason=reason_tag,
                            is_timeout_err=is_timeout_err,
                            stale_pool=False,
                            retry_attempt=retry_attempt,
                            timeout_failures=timeout_failures,
                            read_retry_cap=read_retry_cap,
                            max_read_timeout_retries=max_read_timeout_retries,
                            count_timeout_as_outage=count_timeout_as_outage,
                        )
                    )
                    probe_active = next_probe
                    if should_ret:
                        return (
                            ErrorClass.TRANSIENT,
                            payload,
                            raw_code,
                            message or f"HTTP {resp_status}",
                            resp_status,
                            is_timeout_err,
                        )
                    if delay is not None:
                        cap = (
                            read_retry_cap
                            if (is_timeout_err and max_read_timeout_retries is not None)
                            else self._max_retries
                        )
                        logger.warning(
                            "Transient FYERS HTTP %d (%s); retry %d/%d in %.2fs.",
                            resp_status,
                            message or "upstream error",
                            retry_attempt if max_read_timeout_retries is None else min(retry_attempt, cap),
                            cap,
                            delay,
                        )
                        await self._sleep(delay)
                    continue

                await self._record_upstream_success(is_probe=is_probe)
                probe_active = False

                if status == ErrorClass.TOKEN_EXPIRED:
                    await self._refresh_token_once_or_pause(
                        already_refreshed=auth_refreshed_once,
                        failed_token=used_token,
                        resp_status=resp_status,
                        message=message,
                    )
                    auth_refreshed_once = True
                    continue

                if status == ErrorClass.RATE_LIMITED:
                    if is_standard_plan_fallback(raw_code, message, status_code=resp_status):
                        await self._handle_standard_plan_limit(message)
                        continue
                    if raw_code == -360:
                        logger.warning(
                            "FYERS Prime-plan rate/concurrency limit hit (code=-360): %s",
                            message or "rate limit",
                        )
                    if retry_attempt >= self._max_retries:
                        await self._limiter.trigger_cooldown()
                        return (
                            ErrorClass.RATE_LIMITED,
                            payload,
                            raw_code,
                            message or "Rate limited",
                            resp_status,
                            False,
                        )
                    retry_attempt += 1
                    await self._limiter.trigger_cooldown()
                    continue

                return status, payload, raw_code, message, resp_status, False
            except BaseException:
                if probe_active:
                    await self._release_aborted_probe()
                raise

    async def get_expiry_dates(
        self,
        symbol: str,
        range_from: str,
        range_to: str,
    ) -> tuple[ErrorClass, list[str], list[str], str]:
        """Fetch expired futures & options expiry dates for ``symbol`` in ``[range_from, range_to]``."""
        params = {
            "symbol": symbol,
            "range_from": range_from,
            "range_to": range_to,
            "date_format": 1,
        }
        status, payload, _, message, _, _ = await self._get_with_retry(
            URL_EXPIRY_DATES,
            params,
            count_timeout_as_outage=True,
        )
        if status != ErrorClass.SUCCESS or not isinstance(payload, dict):
            return status, [], [], message

        data = payload.get("data")
        if not isinstance(data, dict):
            return ErrorClass.NO_DATA, [], [], message
        expiry_dates = data.get("expiry_dates")
        if not isinstance(expiry_dates, dict):
            return ErrorClass.NO_DATA, [], [], message

        futures = [str(item) for item in (expiry_dates.get("futures") or []) if item]
        options = [str(item) for item in (expiry_dates.get("options") or []) if item]
        if not futures and not options:
            return ErrorClass.NO_DATA, [], [], message
        return ErrorClass.SUCCESS, futures, options, message

    async def get_expired_contracts(
        self,
        symbol: str,
        expiry_date: str,
    ) -> tuple[ErrorClass, list[str], list[str], str]:
        """Fetch expired futures & options contract symbols for ``symbol`` on ``expiry_date``."""
        params = {
            "symbol": symbol,
            "expiry_date": expiry_date,
        }
        status, payload, _, message, _, _ = await self._get_with_retry(
            URL_EXPIRED_CONTRACTS,
            params,
            count_timeout_as_outage=True,
        )
        if status != ErrorClass.SUCCESS or not isinstance(payload, dict):
            return status, [], [], message

        data = payload.get("data")
        if not isinstance(data, dict):
            return ErrorClass.NO_DATA, [], [], message
        contracts = data.get("contracts")
        if not isinstance(contracts, dict):
            return ErrorClass.NO_DATA, [], [], message

        futures = [str(item) for item in (contracts.get("futures") or []) if item]
        options = [str(item) for item in (contracts.get("options") or []) if item]
        if not futures and not options:
            return ErrorClass.NO_DATA, [], [], message
        return ErrorClass.SUCCESS, futures, options, message

    async def get_expired_candles(
        self,
        contract_symbol: str,
        range_from: str,
        range_to: str,
        include_greeks: bool,
        resolution: str = "1",
        max_read_timeout_retries: Optional[int] = None,
    ) -> ParsedCandles:
        """Fetch historical expired F&O candles, enforcing the no-Greeks rule on FUT and MCX."""
        symbol_upper = contract_symbol.strip().upper()
        if include_greeks:
            if symbol_upper.startswith("MCX:") or symbol_upper.endswith("FUT"):
                raise ValueError(
                    f"include_greeks=True is forbidden for Futures and MCX contracts: {contract_symbol!r}"
                )

        params: dict[str, Any] = {
            "symbol": contract_symbol,
            "resolution": resolution,
            "date_format": 1,
            "range_from": range_from,
            "range_to": range_to,
            "include_oi": 1,
        }
        if include_greeks:
            params["include_greeks"] = 1

        try:
            span_days = (date.fromisoformat(range_to) - date.fromisoformat(range_from)).days + 1
        except ValueError:
            span_days = 1
        count_timeout_as_outage = not (resolution == "1" and span_days > 14)

        status, payload, raw_code, message, resp_status, is_timeout = await self._get_with_retry(
            URL_EXPIRED_CANDLES,
            params,
            max_read_timeout_retries=max_read_timeout_retries,
            count_timeout_as_outage=count_timeout_as_outage,
        )
        if status != ErrorClass.SUCCESS or not isinstance(payload, dict):
            return ParsedCandles(
                status=status,
                rows=[],
                raw_code=raw_code,
                message=message,
                http_status=resp_status,
                is_timeout=is_timeout,
            )

        parsed = self.parse_candle_payload(payload, consume=True)
        payload.clear()
        del payload
        return ParsedCandles(
            status=parsed.status,
            rows=parsed.rows,
            raw_code=parsed.raw_code if parsed.raw_code is not None else raw_code,
            message=parsed.message or message,
            http_status=resp_status,
            is_timeout=False,
        )

    @staticmethod
    def parse_candle_payload(payload: dict[str, Any], *, consume: bool = False) -> ParsedCandles:
        """Parse FYERS candle JSON dynamically by ``columns[]`` name into canonical 12-tuples."""
        status, raw_code, message = classify_fyers_response(200, payload)
        if status != ErrorClass.SUCCESS:
            if consume:
                payload.clear()
            return ParsedCandles(status=status, rows=[], raw_code=raw_code, message=message)

        raw_candles = payload.pop("candles", None) if consume else payload.get("candles")
        if not isinstance(raw_candles, list) or len(raw_candles) == 0:
            if consume:
                payload.clear()
            return ParsedCandles(
                status=ErrorClass.NO_DATA,
                rows=[],
                raw_code=raw_code,
                message=message,
            )

        raw_columns = payload.get("columns")
        has_columns = isinstance(raw_columns, list) and len(raw_columns) > 0
        col_lower = [str(col).strip().lower() for col in raw_columns] if has_columns else []

        # Base indices 0..5 use column names if present, otherwise standard OHLCV 0..5.
        ts_idx = _find_col_index(col_lower, _TS_ALIASES, 0 if not has_columns else None)
        o_idx = _find_col_index(col_lower, _OPEN_ALIASES, 1 if not has_columns else None)
        h_idx = _find_col_index(col_lower, _HIGH_ALIASES, 2 if not has_columns else None)
        l_idx = _find_col_index(col_lower, _LOW_ALIASES, 3 if not has_columns else None)
        c_idx = _find_col_index(col_lower, _CLOSE_ALIASES, 4 if not has_columns else None)
        v_idx = _find_col_index(col_lower, _VOLUME_ALIASES, 5 if not has_columns else None)

        if any(idx is None for idx in (ts_idx, o_idx, h_idx, l_idx, c_idx, v_idx)):
            if consume:
                payload.clear()
            return ParsedCandles(
                status=ErrorClass.PERMANENT_INVALID,
                rows=[],
                raw_code=raw_code,
                message=f"Incomplete base candle columns: {raw_columns!r}",
            )

        # Past index 5: NEVER hardcode positions — resolve strictly by column name.
        oi_idx = _find_col_index(col_lower, _OI_ALIASES, None)
        iv_idx = _find_col_index(col_lower, _IV_ALIASES, None)
        delta_idx = _find_col_index(col_lower, frozenset(("delta",)), None)
        gamma_idx = _find_col_index(col_lower, frozenset(("gamma",)), None)
        theta_idx = _find_col_index(col_lower, frozenset(("theta",)), None)
        vega_idx = _find_col_index(col_lower, frozenset(("vega",)), None)

        assert (
            ts_idx is not None
            and o_idx is not None
            and h_idx is not None
            and l_idx is not None
            and c_idx is not None
            and v_idx is not None
        )
        max_base_idx = max(ts_idx, o_idx, h_idx, l_idx, c_idx, v_idx)

        rows: list[tuple[Any, ...]] = []
        for idx, candle in enumerate(raw_candles):
            if consume:
                raw_candles[idx] = None
            if not isinstance(candle, (list, tuple)) or len(candle) <= max_base_idx:
                continue

            epoch_s = _parse_timestamp_sec(candle[ts_idx])
            o_val = float(candle[o_idx])
            h_val = float(candle[h_idx])
            l_val = float(candle[l_idx])
            c_val = float(candle[c_idx])
            vol_raw = _parse_nullable_int(candle[v_idx])
            vol_val = vol_raw if vol_raw is not None else 0

            oi_val = _parse_nullable_int(_extract_value(candle, oi_idx))
            iv_val = _parse_nullable_float(_extract_value(candle, iv_idx))
            delta_val = _parse_nullable_float(_extract_value(candle, delta_idx))
            gamma_val = _parse_nullable_float(_extract_value(candle, gamma_idx))
            theta_val = _parse_nullable_float(_extract_value(candle, theta_idx))
            vega_val = _parse_nullable_float(_extract_value(candle, vega_idx))

            rows.append(
                (
                    epoch_s,
                    o_val,
                    h_val,
                    l_val,
                    c_val,
                    vol_val,
                    oi_val,
                    iv_val,
                    delta_val,
                    gamma_val,
                    theta_val,
                    vega_val,
                )
            )

        if consume:
            raw_candles.clear()
            payload.clear()

        if not rows:
            return ParsedCandles(
                status=ErrorClass.NO_DATA,
                rows=[],
                raw_code=raw_code,
                message=message,
            )

        return ParsedCandles(status=ErrorClass.SUCCESS, rows=rows, raw_code=raw_code, message=message)
