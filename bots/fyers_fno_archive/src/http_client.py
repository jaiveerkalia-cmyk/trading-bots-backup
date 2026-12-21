"""Step 5: Async FYERS HTTP client, retry engine, error classifier, and dynamic candle parser."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
import math
import random
from typing import Any, Awaitable, Callable, Iterable, Optional

import httpx

from src.auth import AuthFatalError, AuthManager, _redact_secrets
from src.config import AppConfig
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


def _extract_value(row: list[Any], idx: Optional[int]) -> Any:
    if idx is None or idx < 0 or idx >= len(row):
        return None
    return row[idx]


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

    if status_code == 429 or raw_code in RATE_LIMITED_CODES:
        return ErrorClass.RATE_LIMITED, raw_code, safe_msg

    if status_code >= 500:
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
    """Shared async HTTP/2 FYERS gateway with rate limiting, TOTP refresh, and retries."""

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
    ) -> None:
        if max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}")

        self._config = config
        self._auth = auth
        self._limiter = limiter
        self._sleep_fn = sleep_fn
        self._jitter_fn = jitter_fn
        self._max_retries = int(max_retries)
        self._timeout = timeout or httpx.Timeout(connect=10.0, read=25.0, write=10.0, pool=10.0)
        self._transport = transport
        self._client = client
        self._owns_client = client is None

    @property
    def http_client(self) -> httpx.AsyncClient:
        """Return the active shared ``httpx.AsyncClient``, initializing it if needed."""
        return self._ensure_client()

    def _ensure_client(self) -> httpx.AsyncClient:
        if self._client is None:
            pool_cap = max(self._config.max_concurrency, self._config.mcx_max_concurrency)
            limits = httpx.Limits(
                max_connections=pool_cap + 2,
                max_keepalive_connections=pool_cap,
                keepalive_expiry=30.0,
            )
            kwargs: dict[str, Any] = {
                "http2": self._config.use_http2,
                "limits": limits,
                "timeout": self._timeout,
            }
            if self._transport is not None:
                kwargs["transport"] = self._transport
            self._client = httpx.AsyncClient(**kwargs)
            self._owns_client = True
        return self._client

    async def __aenter__(self) -> FyersDataClient:
        self._ensure_client()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        """Flush rate-limiter metrics and close the owned ``httpx.AsyncClient``."""
        self._limiter.flush_daily_counter()
        if self._client is not None and self._owns_client:
            await self._client.aclose()
            self._client = None

    async def _sleep(self, seconds: float) -> None:
        if seconds <= 0.0:
            return
        if self._sleep_fn is not None:
            await self._sleep_fn(seconds)
            return
        await asyncio.sleep(seconds)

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

    async def _get_with_retry(
        self,
        url: str,
        params: dict[str, Any],
    ) -> tuple[ErrorClass, Optional[dict[str, Any]], Optional[int], str]:
        """Execute GET with rate-limiter permits, single-flight 401 refresh, 429 cooldown, and 5xx backoff."""
        pause_reason = self._limiter.pause_file_reason()
        if pause_reason is not None:
            raise PipelinePausedError(f"Pipeline paused: {pause_reason}")

        client = self._ensure_client()
        auth_refreshed_once = False

        try:
            self._auth.get_auth_header()
        except AuthFatalError:
            await self._auth.refresh_access_token(client)
            auth_refreshed_once = True

        retry_attempt = 0
        while True:
            await self._limiter.acquire()

            headers = self._auth.get_auth_header()
            used_token = self._extract_token(headers)
            secrets = self._secrets(used_token)

            try:
                response = await client.get(url, params=params, headers=headers)
            except (httpx.TransportError, httpx.DecodingError) as exc:
                safe_exc = _redact_secrets(f"{type(exc).__name__}: {exc}", secrets)
                if retry_attempt >= self._max_retries:
                    logger.error(
                        "HTTP transport error exhausted retries (%d/%d) for %s: %s",
                        retry_attempt,
                        self._max_retries,
                        url,
                        safe_exc,
                    )
                    return ErrorClass.TRANSIENT, None, None, safe_exc
                base = float(2**retry_attempt)
                delay = base + self._jitter(0.0, 0.25 * base)
                retry_attempt += 1
                logger.warning(
                    "HTTP transport error (%s), retry %d/%d in %.2fs.",
                    safe_exc,
                    retry_attempt,
                    self._max_retries,
                    delay,
                )
                await self._sleep(delay)
                continue

            payload: Optional[dict[str, Any]] = None
            default_msg = ""
            try:
                decoded = response.json()
                if isinstance(decoded, dict):
                    payload = decoded
                else:
                    default_msg = f"Unexpected JSON payload type: {type(decoded).__name__}"
            except ValueError:
                default_msg = f"Invalid JSON response (HTTP {response.status_code})"

            status, raw_code, message = classify_fyers_response(
                response.status_code,
                payload,
                secrets=secrets,
                default_message=default_msg,
            )

            if status == ErrorClass.TOKEN_EXPIRED:
                if auth_refreshed_once:
                    raise AuthFatalError(
                        "FYERS request still rejected after TOTP token refresh "
                        f"({message or f'HTTP {response.status_code}'})."
                    )
                logger.warning(
                    "FYERS token expired/rejected (%s); acquiring single-flight refresh.",
                    message or f"HTTP {response.status_code}",
                )
                await self._auth.refresh_access_token(client, failed_token=used_token)
                auth_refreshed_once = True
                continue

            if status == ErrorClass.RATE_LIMITED:
                if raw_code == -360:
                    logger.warning(
                        "FYERS Prime-plan rate/concurrency limit hit (code=-360): %s",
                        message or "rate limit",
                    )
                if retry_attempt >= self._max_retries:
                    await self._limiter.trigger_cooldown()
                    return ErrorClass.RATE_LIMITED, payload, raw_code, message or "Rate limited"
                retry_attempt += 1
                await self._limiter.trigger_cooldown()
                continue

            if status == ErrorClass.TRANSIENT:
                if retry_attempt >= self._max_retries:
                    return ErrorClass.TRANSIENT, payload, raw_code, message or f"HTTP {response.status_code}"
                base = float(2**retry_attempt)
                delay = base + self._jitter(0.0, 0.25 * base)
                retry_attempt += 1
                logger.warning(
                    "Transient FYERS HTTP %d (%s); retry %d/%d in %.2fs.",
                    response.status_code,
                    message or "upstream error",
                    retry_attempt,
                    self._max_retries,
                    delay,
                )
                await self._sleep(delay)
                continue

            return status, payload, raw_code, message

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
        status, payload, _, message = await self._get_with_retry(URL_EXPIRY_DATES, params)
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
        status, payload, _, message = await self._get_with_retry(URL_EXPIRED_CONTRACTS, params)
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

        status, payload, raw_code, message = await self._get_with_retry(URL_EXPIRED_CANDLES, params)
        if status != ErrorClass.SUCCESS or not isinstance(payload, dict):
            return ParsedCandles(status=status, rows=[], raw_code=raw_code, message=message)

        parsed = self.parse_candle_payload(payload)
        return ParsedCandles(
            status=parsed.status,
            rows=parsed.rows,
            raw_code=parsed.raw_code if parsed.raw_code is not None else raw_code,
            message=parsed.message or message,
        )

    @staticmethod
    def parse_candle_payload(payload: dict[str, Any]) -> ParsedCandles:
        """Parse FYERS candle JSON dynamically by ``columns[]`` name into canonical 12-tuples."""
        status, raw_code, message = classify_fyers_response(200, payload)
        if status != ErrorClass.SUCCESS:
            return ParsedCandles(status=status, rows=[], raw_code=raw_code, message=message)

        raw_candles = payload.get("candles")
        if not isinstance(raw_candles, list) or len(raw_candles) == 0:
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

        rows: list[tuple[Any, ...]] = []
        for candle in raw_candles:
            if not isinstance(candle, (list, tuple)):
                continue
            row_list = list(candle)
            assert (
                ts_idx is not None
                and o_idx is not None
                and h_idx is not None
                and l_idx is not None
                and c_idx is not None
                and v_idx is not None
            )
            max_base_idx = max(ts_idx, o_idx, h_idx, l_idx, c_idx, v_idx)
            if len(row_list) <= max_base_idx:
                continue

            epoch_s = _parse_timestamp_sec(row_list[ts_idx])
            o_val = float(row_list[o_idx])
            h_val = float(row_list[h_idx])
            l_val = float(row_list[l_idx])
            c_val = float(row_list[c_idx])
            vol_raw = _parse_nullable_int(row_list[v_idx])
            vol_val = vol_raw if vol_raw is not None else 0

            oi_val = _parse_nullable_int(_extract_value(row_list, oi_idx))
            iv_val = _parse_nullable_float(_extract_value(row_list, iv_idx))
            delta_val = _parse_nullable_float(_extract_value(row_list, delta_idx))
            gamma_val = _parse_nullable_float(_extract_value(row_list, gamma_idx))
            theta_val = _parse_nullable_float(_extract_value(row_list, theta_idx))
            vega_val = _parse_nullable_float(_extract_value(row_list, vega_idx))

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

        if not rows:
            return ParsedCandles(
                status=ErrorClass.NO_DATA,
                rows=[],
                raw_code=raw_code,
                message=message,
            )

        return ParsedCandles(status=ErrorClass.SUCCESS, rows=rows, raw_code=raw_code, message=message)
