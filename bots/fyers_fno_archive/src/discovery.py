"""Step 6: Universe seeding, symbol masters, Bhavcopy seeds, expiry & contract discovery."""

from __future__ import annotations

import asyncio
import csv
import gc
import io
import json
import logging
import math
import os
import re
import time
import uuid
import zipfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, Optional, Sequence

import httpx

from src.config import (
    BSE_SEED_INDICES,
    MCX_SEED_COMMODITIES,
    NSE_SEED_INDICES,
    SYMBOL_MASTER_URLS,
    AppConfig,
    PriorityTier,
    exchange_floor_date,
    format_memory_usage,
)
from src.http_client import FyersDataClient
from src.models import (
    AssetClass,
    ContractRecord,
    ContractStatus,
    ErrorClass,
    Exchange,
    InstrumentType,
    OptionRight,
    UnderlyingRecord,
)
from src.rate_limiter import PipelinePausedError, ThreeTierRateLimiter
from src.state_db import StateDB

logger = logging.getLogger(__name__)

try:
    from zoneinfo import ZoneInfo

    _IST: Any = ZoneInfo("Asia/Kolkata")
except Exception:  # pragma: no cover - fallback when OS/PyPI tzdata is unavailable
    _IST = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")
_EXPIRY_CHUNK_DAYS = 365
_EXPIRY_OVERLAP_DAYS = 1
_INCREMENTAL_LOOKBACK_DAYS = 14

_EXPIRY_TOKEN_RE = re.compile(r"^(?:\d{2}(?:[A-Z]{3}|[1-9OND]\d{2}))")
_STRIKE_NUM_RE = re.compile(r"^\d+(?:\.\d+)?$")
_CONTRACT_ROOT_FALLBACK_RE = re.compile(
    r"^(.+?)\d{2}(?:(?:JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)|(?:[1-9OND](?:0[1-9]|[12]\d|3[01])))(?:FUT|[\d.]+(?:CE|PE))$",
    re.IGNORECASE,
)

_NSE_INDEX_API_SYMBOLS: dict[str, str] = {
    "NIFTY": "NSE:NIFTY50-INDEX",
    "BANKNIFTY": "NSE:NIFTYBANK-INDEX",
    "FINNIFTY": "NSE:FINNIFTY-INDEX",
    "MIDCPNIFTY": "NSE:MIDCPNIFTY-INDEX",
    "NIFTYNXT50": "NSE:NIFTYNXT50-INDEX",
}

_BSE_INDEX_API_SYMBOLS: dict[str, str] = {
    "SENSEX": "BSE:SENSEX-INDEX",
    "BANKEX": "BSE:BANKEX-INDEX",
    "SENSEX50": "BSE:SENSEX50-INDEX",
}

_INDEX_INST_STRINGS = frozenset({"FUTIDX", "OPTIDX", "IDX", "INDEX", "IDF", "IDO"})
_STOCK_INST_STRINGS = frozenset({"FUTSTK", "OPTSTK", "EQ", "STK", "STF", "STO"})
_FO_BHAVCOPY_INSTRUMENTS = frozenset(
    {"FUTIDX", "OPTIDX", "FUTSTK", "OPTSTK", "FUTIVX", "IDF", "IDO", "STF", "STO", "IVF", "IVO", "FUTCOM", "OPTFUT"}
)
_BHAVCOPY_SYMBOL_COLUMNS = ("tckrsymb", "symbol", "underlying", "undrlyg", "root_name")
_BHAVCOPY_INSTRUMENT_COLUMNS = ("fininstrmtp", "instrument")
_BHAVCOPY_SERIES_COLUMNS = ("sctysrs", "series")
_KNOWN_MASTER_CSV_HEADERS = frozenset(
    {
        "symticker",
        "exsymbol",
        "ticker",
        "symbol",
        "undersym",
        "under_sym",
        "underlying",
        "underlyingsymbol",
        "exseries",
        "exinsttype",
        "opttype",
        "expirydate",
        "tradestatus",
    }
)


@dataclass(frozen=True)
class _McxFutureCandidate:
    ticker: str
    trade_status: Optional[int]
    expiry_epoch: Optional[int]


def _parse_int_optional(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if math.isfinite(value) else None
    text = str(value).strip()
    if not text:
        return None
    try:
        return int(float(text))
    except ValueError:
        return None


def _parse_expiry_epoch(rec: Mapping[str, Any]) -> Optional[int]:
    for field in ("expiryDate", "expiry_date", "originalExpDate"):
        raw = rec.get(field)
        if raw is None or isinstance(raw, bool):
            continue
        parsed = _parse_int_optional(raw)
        if parsed is not None:
            if parsed > 10_000_000_000:
                parsed //= 1000
            if parsed > 0:
                return parsed
            continue
        text = str(raw).strip()
        if len(text) >= 10:
            try:
                parsed_dt = date.fromisoformat(text[:10])
                end_of_day = datetime(parsed_dt.year, parsed_dt.month, parsed_dt.day, 23, 59, 59, tzinfo=_IST)
                return int(end_of_day.timestamp())
            except ValueError:
                continue
    return None


def _parse_mcx_future_candidate(key: str, rec: Mapping[str, Any]) -> Optional[_McxFutureCandidate]:
    """Return a futures candidate if an MCX_COM record is a futures contract (never options)."""
    raw_ticker = str(rec.get("symTicker") or rec.get("exSymName") or key).strip().upper()
    if not raw_ticker:
        return None
    ticker = raw_ticker if ":" in raw_ticker else f"MCX:{raw_ticker}"

    opt_type = str(rec.get("optType") or "").strip().upper()
    if opt_type in ("CE", "PE"):
        return None

    ex_inst = _parse_int_optional(rec.get("exInstType"))
    if ex_inst in (31, 14):
        return None

    ex_series = str(rec.get("exSeries") or rec.get("instrument") or rec.get("instType") or "").strip().upper()
    if ex_series in ("CE", "PE", "OPTFUT", "OPTCOM", "OPTIDX", "OPTSTK"):
        return None
    if ticker.endswith(("CE", "PE")):
        return None

    is_fut = (
        ex_inst in (30, 11)
        or opt_type == "XX"
        or ticker.endswith("FUT")
        or ex_series in ("FUTCOM", "FUT", "FUTIDX")
    )
    if not is_fut:
        return None

    return _McxFutureCandidate(
        ticker=ticker,
        trade_status=_parse_int_optional(rec.get("tradeStatus")),
        expiry_epoch=_parse_expiry_epoch(rec),
    )


def _select_front_month_future(
    candidates: Sequence[_McxFutureCandidate],
    root: str,
    now_utc_epoch: int,
) -> str:
    """Pick the nearest active front-month futures symTicker for an MCX root."""
    if not candidates:
        return f"MCX:{root}"

    active_pool = [cand for cand in candidates if cand.trade_status != 0]
    pool = active_pool if active_pool else list(candidates)

    upcoming = [cand for cand in pool if cand.expiry_epoch is not None and cand.expiry_epoch >= now_utc_epoch]
    if upcoming:
        best = min(
            upcoming,
            key=lambda cand: (0 if cand.trade_status == 1 else 1, cand.expiry_epoch, cand.ticker),
        )
        return best.ticker

    with_expiry = [cand for cand in pool if cand.expiry_epoch is not None]
    if with_expiry:
        best = min(
            with_expiry,
            key=lambda cand: (0 if cand.trade_status == 1 else 1, -(cand.expiry_epoch or 0), cand.ticker),
        )
        return best.ticker

    best = min(pool, key=lambda cand: (0 if cand.trade_status == 1 else 1, cand.ticker))
    return best.ticker


def resolve_mcx_front_month_futures(
    mcx_master: Mapping[str, Any],
    root: str,
    *,
    now_utc_epoch: Optional[int] = None,
) -> str:
    """Resolve the active front-month futures symTicker for an MCX commodity root."""
    root_clean = root.strip().upper()
    if not root_clean:
        raise ValueError("MCX root must be non-empty")

    now_epoch = int(time.time()) if now_utc_epoch is None else int(now_utc_epoch)
    known_roots = tuple(sorted({root_clean, *MCX_SEED_COMMODITIES}, key=len, reverse=True))
    candidates: list[_McxFutureCandidate] = []
    for key, raw_rec in mcx_master.items():
        if not isinstance(raw_rec, Mapping):
            continue
        rec_root = _extract_root_from_fo_record(str(key), raw_rec, known_roots)
        if rec_root != root_clean:
            continue
        cand = _parse_mcx_future_candidate(str(key), raw_rec)
        if cand is not None:
            candidates.append(cand)
    return _select_front_month_future(candidates, root_clean, now_epoch)


_STREAM_CHUNK_BYTES = 65_536
_STREAM_JSON_CHUNK_CHARS = 65_536
_MAX_STREAM_JSON_ENTRY_CHARS = 16 * 1024 * 1024


def _atomic_replace_file_with_retry(src_path: Path, target: Path, max_attempts: int = 5) -> None:
    """Atomically swap an already-flushed temp file onto ``target`` with short retry."""
    last_err: Optional[OSError] = None
    for attempt in range(max_attempts):
        try:
            os.replace(src_path, target)
            return
        except PermissionError as exc:
            last_err = exc
            time.sleep(0.05 * (attempt + 1))
    if last_err is not None:
        raise last_err


def _atomic_write_bytes_with_retry(target: Path, data: bytes, max_attempts: int = 5) -> None:
    """Write bytes to a sibling .tmp file, fsync, and atomically swap onto target."""
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f".{target.name}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        with open(tmp_path, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        _atomic_replace_file_with_retry(tmp_path, target, max_attempts=max_attempts)
    finally:
        tmp_path.unlink(missing_ok=True)


def _check_runtime_guards(
    limiter: ThreeTierRateLimiter,
    *,
    ignore_market_hours: bool = True,
    check_window: bool = False,
) -> None:
    """Propagate PAUSE file, low-disk circuit breaker, and optional blackout/auth window."""
    reason = limiter.pause_file_reason()
    if reason is not None:
        raise PipelinePausedError(f"Pipeline paused: {reason}")
    limiter.check_disk_space()
    if check_window and not ignore_market_hours:
        if limiter.is_market_blackout_now():
            raise DiscoveryWindowPausedError("blackout")
        if limiter.is_auth_window_now():
            raise DiscoveryWindowPausedError("auth_window")


class DiscoveryWindowPausedError(RuntimeError):
    """Raised during discovery when IST enters market-hours blackout or auth refresh window."""

    def __init__(self, kind: str) -> None:
        self.kind = str(kind)
        super().__init__(f"Discovery yielded cleanly for IST {self.kind} window")


def parse_contract_metadata(
    contract_symbol: str,
    root_name: str,
    expiry_date: str,
    instrument_type: InstrumentType,
) -> tuple[OptionRight, float, bool]:
    """Parse (right, strike, parse_warning) from an exact FYERS contract symbol.

    Strips ``{EXCHANGE}:{ROOT}`` and the expiry token (``YY[A-Z]{3}`` or
    ``YY[1-9OND]\\d{2}``) to isolate the strike cleanly without colliding with
    trailing digits in roots such as ``NIFTYNXT50`` or ``SENSEX50``. Never
    raises or drops an exotic contract: returns ``(OptionRight.UNK, -1.0, True)``.
    """
    _ = expiry_date  # Accepted in signature per contract; pattern handles rollover years too.
    sym = contract_symbol.strip().upper()
    root_clean = root_name.strip().upper()
    if not sym or not root_clean:
        logger.warning(
            "Empty contract symbol or root (%r, %r); storing UNK/-1.0 with parse_warning=1.",
            contract_symbol,
            root_name,
        )
        return OptionRight.UNK, -1.0, True

    body = sym.split(":", 1)[1] if ":" in sym else sym
    if not body.startswith(root_clean):
        logger.warning(
            "Failed to parse contract symbol %r (root=%r, type=%s); storing UNK/-1.0 with parse_warning=1.",
            contract_symbol,
            root_name,
            instrument_type.value,
        )
        return OptionRight.UNK, -1.0, True

    after_root = body[len(root_clean) :]
    exp_match = _EXPIRY_TOKEN_RE.match(after_root)
    if exp_match is None:
        logger.warning(
            "Failed to parse expiry token in contract %r (root=%r, type=%s); storing UNK/-1.0 with parse_warning=1.",
            contract_symbol,
            root_name,
            instrument_type.value,
        )
        return OptionRight.UNK, -1.0, True

    remainder = after_root[exp_match.end() :]

    if instrument_type == InstrumentType.FUT:
        if remainder == "FUT":
            return OptionRight.XX, 0.0, False
        logger.warning(
            "Unexpected futures contract suffix in %r (root=%r); storing UNK/-1.0 with parse_warning=1.",
            contract_symbol,
            root_name,
        )
        return OptionRight.UNK, -1.0, True

    if remainder.endswith(("CE", "PE")) and len(remainder) > 2:
        right_str = remainder[-2:]
        strike_raw = remainder[:-2]
        if _STRIKE_NUM_RE.match(strike_raw):
            strike_val = float(strike_raw)
            if math.isfinite(strike_val) and strike_val > 0.0:
                return OptionRight(right_str), strike_val, False

    logger.warning(
        "Failed to parse option strike/right in %r (root=%r, type=%s); storing UNK/-1.0 with parse_warning=1.",
        contract_symbol,
        root_name,
        instrument_type.value,
    )
    return OptionRight.UNK, -1.0, True


def _iter_csv_records_streaming(
    path: Path,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Stream headered or headerless FYERS symbol master CSV files line-by-line."""
    with open(path, "r", encoding="utf-8-sig", errors="replace", newline="") as fh:
        first_line = ""
        for raw_line in fh:
            if raw_line.strip():
                first_line = raw_line
                break
        if not first_line:
            raise ValueError(f"Empty symbol master CSV file: {path}")

        header_fields = next(csv.reader([first_line]), [])
        lower_fields = {str(name).strip().lower() for name in header_fields if name}
        fh.seek(0)
        non_empty_lines = (line for line in fh if line.strip())

        if header_fields and (lower_fields & _KNOWN_MASTER_CSV_HEADERS):
            reader = csv.DictReader(non_empty_lines)
            for idx, row in enumerate(reader):
                clean_row = {
                    str(k).strip(): (v.strip() if isinstance(v, str) else v)
                    for k, v in row.items()
                    if k
                }
                key = str(
                    clean_row.get("symTicker")
                    or clean_row.get("exSymbol")
                    or clean_row.get("ticker")
                    or clean_row.get("symbol")
                    or clean_row.get("SYMBOL")
                    or idx
                ).strip()
                if key:
                    yield key, clean_row
            return

        yielded = False
        for row_vals in csv.reader(non_empty_lines):
            if len(row_vals) < 14:
                continue
            ticker_val = row_vals[9].strip()
            if ":" not in ticker_val:
                continue
            yielded = True
            yield ticker_val, {
                "fyToken": row_vals[0].strip(),
                "symbolDesc": row_vals[1].strip(),
                "exInstType": _parse_int_optional(row_vals[2]),
                "expiryDate": row_vals[8].strip(),
                "symTicker": ticker_val,
                "exSymbol": row_vals[13].strip(),
                "underSym": row_vals[13].strip(),
                "strikePrice": row_vals[15].strip() if len(row_vals) > 15 else "",
                "optType": row_vals[16].strip() if len(row_vals) > 16 else "",
                "underFyTok": row_vals[17].strip() if len(row_vals) > 17 else "",
            }
        if not yielded:
            raise ValueError("Unsupported symbol master payload format (expected JSON object, JSON list, or CSV)")


def _iter_json_records_streaming(
    path: Path,
    *,
    chunk_chars: int = _STREAM_JSON_CHUNK_CHARS,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Stream top-level JSON objects ({k: {...}}) or arrays ([{...}]) with bounded memory."""
    step = max(8, int(chunk_chars))
    decoder = json.JSONDecoder()

    with open(path, "r", encoding="utf-8-sig", errors="replace") as fh:
        buf = ""
        eof = False

        def _refill(keep_from: int) -> bool:
            nonlocal buf, eof
            tail = buf[keep_from:] if keep_from < len(buf) else ""
            if eof:
                buf = tail
                return False
            chunk = fh.read(step)
            if not chunk:
                eof = True
                buf = tail
                return False
            buf = tail + chunk
            return True

        def _skip_ws(pos: int) -> int:
            while True:
                n = len(buf)
                while pos < n and buf[pos].isspace():
                    pos += 1
                if pos < n:
                    return pos
                if not _refill(pos):
                    return 0
                pos = 0

        def _decode_next(pos: int) -> tuple[Any, int]:
            while True:
                pos = _skip_ws(pos)
                if pos >= len(buf):
                    raise ValueError(f"Unexpected end of JSON symbol master in {path}")
                try:
                    val, end_pos = decoder.raw_decode(buf, pos)
                    if not eof and end_pos >= len(buf) and not isinstance(val, (dict, list, str)):
                        _refill(pos)
                        pos = 0
                        continue
                    return val, end_pos
                except json.JSONDecodeError as exc:
                    if eof:
                        raise ValueError(f"Malformed JSON in symbol master {path}: {exc}") from exc
                    if (len(buf) - pos) > _MAX_STREAM_JSON_ENTRY_CHARS:
                        raise ValueError(
                            f"Single JSON entry in {path} exceeded {_MAX_STREAM_JSON_ENTRY_CHARS} chars"
                        ) from exc
                    if not _refill(pos):
                        raise ValueError(f"Truncated JSON in symbol master {path}: {exc}") from exc
                    pos = 0

        pos = _skip_ws(0)
        if pos >= len(buf):
            raise ValueError(f"Empty JSON symbol master file: {path}")

        root_char = buf[pos]
        if root_char == "{":
            pos += 1
            while True:
                pos = _skip_ws(pos)
                if pos >= len(buf):
                    raise ValueError(f"Unterminated JSON object in {path}")
                if buf[pos] == "}":
                    return
                key, pos = _decode_next(pos)
                if not isinstance(key, str):
                    raise ValueError(f"Expected string key in JSON object {path}, got {type(key).__name__}")
                pos = _skip_ws(pos)
                if pos >= len(buf) or buf[pos] != ":":
                    raise ValueError(f"Expected ':' after key in JSON object {path}")
                pos += 1
                val, pos = _decode_next(pos)
                if isinstance(val, dict):
                    yield key, val
                pos = _skip_ws(pos)
                if pos >= len(buf):
                    raise ValueError(f"Unterminated JSON object in {path}")
                sep = buf[pos]
                if sep == ",":
                    pos += 1
                    continue
                if sep == "}":
                    return
                raise ValueError(f"Expected ',' or '}}' in JSON object {path}, got {sep!r}")

        if root_char == "[":
            pos += 1
            idx = 0
            while True:
                pos = _skip_ws(pos)
                if pos >= len(buf):
                    raise ValueError(f"Unterminated JSON array in {path}")
                if buf[pos] == "]":
                    return
                item, pos = _decode_next(pos)
                if isinstance(item, dict):
                    key = str(
                        item.get("symTicker")
                        or item.get("exSymbol")
                        or item.get("ticker")
                        or item.get("symbol")
                        or idx
                    ).strip()
                    if key:
                        yield key, item
                idx += 1
                pos = _skip_ws(pos)
                if pos >= len(buf):
                    raise ValueError(f"Unterminated JSON array in {path}")
                sep = buf[pos]
                if sep == ",":
                    pos += 1
                    continue
                if sep == "]":
                    return
                raise ValueError(f"Expected ',' or ']' in JSON array {path}, got {sep!r}")

        raise ValueError(f"Unsupported JSON root token {root_char!r} in {path}")


def _iter_master_records_streaming(
    path: Path,
    *,
    json_chunk_chars: int = _STREAM_JSON_CHUNK_CHARS,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Stream normalized ``(key, record_dict)`` entries from a cached JSON or CSV file."""
    with open(path, "r", encoding="utf-8-sig", errors="replace") as fh:
        first_non_ws = ""
        while True:
            ch = fh.read(1)
            if not ch:
                break
            if not ch.isspace():
                first_non_ws = ch
                break

    if not first_non_ws:
        raise ValueError(f"Empty symbol master file: {path}")
    if first_non_ws in ("{", "["):
        yield from _iter_json_records_streaming(path, chunk_chars=json_chunk_chars)
        return
    yield from _iter_csv_records_streaming(path)


def _normalize_master_payload(raw: Any, raw_text: Optional[str] = None) -> dict[str, Any]:
    """Normalize JSON dict, JSON record list, or CSV text into a {ticker: record} mapping."""
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, list):
        mapped: dict[str, Any] = {}
        for idx, item in enumerate(raw):
            if not isinstance(item, dict):
                continue
            key = str(
                item.get("symTicker")
                or item.get("exSymbol")
                or item.get("ticker")
                or item.get("symbol")
                or idx
            ).strip()
            if key:
                mapped[key] = item
        return mapped
    if raw_text is not None:
        lines = [line for line in raw_text.splitlines() if line.strip()]
        if lines:
            reader = csv.DictReader(lines)
            lower_fields = {str(name).strip().lower() for name in (reader.fieldnames or []) if name}
            if reader.fieldnames and (lower_fields & _KNOWN_MASTER_CSV_HEADERS):
                mapped = {}
                for idx, row in enumerate(reader):
                    clean_row = {str(k).strip(): (v.strip() if isinstance(v, str) else v) for k, v in row.items() if k}
                    key = str(
                        clean_row.get("symTicker")
                        or clean_row.get("exSymbol")
                        or clean_row.get("ticker")
                        or clean_row.get("symbol")
                        or clean_row.get("SYMBOL")
                        or idx
                    ).strip()
                    if key:
                        mapped[key] = clean_row
                if mapped:
                    return mapped

            # Fallback for headerless FYERS symbol CSV (e.g. MCX_COM.csv)
            mapped_headerless: dict[str, Any] = {}
            for row_vals in csv.reader(lines):
                if len(row_vals) < 14:
                    continue
                ticker_val = row_vals[9].strip()
                if ":" not in ticker_val:
                    continue
                rec: dict[str, Any] = {
                    "fyToken": row_vals[0].strip(),
                    "symbolDesc": row_vals[1].strip(),
                    "exInstType": _parse_int_optional(row_vals[2]),
                    "expiryDate": row_vals[8].strip(),
                    "symTicker": ticker_val,
                    "exSymbol": row_vals[13].strip(),
                    "underSym": row_vals[13].strip(),
                    "strikePrice": row_vals[15].strip() if len(row_vals) > 15 else "",
                    "optType": row_vals[16].strip() if len(row_vals) > 16 else "",
                    "underFyTok": row_vals[17].strip() if len(row_vals) > 17 else "",
                }
                mapped_headerless[ticker_val] = rec
            if mapped_headerless:
                return mapped_headerless
    raise ValueError("Unsupported symbol master payload format (expected JSON object, JSON list, or CSV)")


normalize_symbol_master = _normalize_master_payload


async def _stream_master_to_disk(
    client: httpx.AsyncClient,
    url: str,
    cache_path: Path,
    *,
    max_retries: int = 2,
    retry_delay_sec: float = 2.0,
) -> Path:
    """Stream symbol master response bytes directly to disk in ``cache_path.parent``."""
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    attempts = max(1, 1 + int(max_retries))
    last_exc: Optional[Exception] = None

    for attempt in range(attempts):
        tmp_path = cache_path.with_name(f".{cache_path.name}.{uuid.uuid4().hex[:8]}.tmp")
        try:
            async with client.stream("GET", url) as response:
                response.raise_for_status()
                with open(tmp_path, "wb") as fh:
                    async for chunk in response.aiter_bytes(_STREAM_CHUNK_BYTES):
                        if chunk:
                            fh.write(chunk)
                    fh.flush()
                    os.fsync(fh.fileno())
            _atomic_replace_file_with_retry(tmp_path, cache_path)
            return cache_path
        except (httpx.TransportError, httpx.DecodingError, httpx.StreamError, httpx.HTTPStatusError) as exc:
            last_exc = exc
            tmp_path.unlink(missing_ok=True)
            if attempt + 1 < attempts:
                logger.warning(
                    "Symbol master download failed for %s (%s); retry %d/%d in %.1fs.",
                    cache_path.name,
                    type(exc).__name__,
                    attempt + 1,
                    attempts - 1,
                    retry_delay_sec,
                )
                await asyncio.sleep(retry_delay_sec * float(attempt + 1))
                continue
            raise
        finally:
            tmp_path.unlink(missing_ok=True)

    assert last_exc is not None
    raise last_exc


async def ensure_symbol_master_files(
    client: httpx.AsyncClient,
    cache_dir: Path,
    force: bool = False,
    *,
    now_fn: Optional[Callable[[], datetime]] = None,
    guard_fn: Optional[Callable[[], None]] = None,
) -> dict[str, Path]:
    """Stream and daily-cache all 5 FYERS symbol master files on disk without buffering RAM."""
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    today_ist = (now_fn() if now_fn is not None else datetime.now(_IST)).astimezone(_IST).date()

    paths: dict[str, Path] = {}
    for master_name, url in SYMBOL_MASTER_URLS.items():
        cache_path = cache_dir / f"{master_name}_sym_master.json"
        if not force and cache_path.exists() and cache_path.stat().st_size > 0:
            mtime_ist = datetime.fromtimestamp(cache_path.stat().st_mtime, tz=_IST).date()
            if mtime_ist == today_ist:
                paths[master_name] = cache_path
                continue
        if guard_fn is not None:
            guard_fn()
        await _stream_master_to_disk(client, url, cache_path)
        paths[master_name] = cache_path
    return paths


async def download_symbol_masters(
    client: httpx.AsyncClient,
    cache_dir: Path,
    force: bool = False,
    *,
    now_fn: Optional[Callable[[], datetime]] = None,
) -> dict[str, dict[str, Any]]:
    """Download and daily-cache all 5 FYERS symbol masters (NSE_FO/CM, BSE_FO/CM, MCX_COM)."""
    paths = await ensure_symbol_master_files(client, cache_dir, force=force, now_fn=now_fn)
    masters: dict[str, dict[str, Any]] = {}
    for master_name, cache_path in paths.items():
        try:
            masters[master_name] = dict(_iter_master_records_streaming(cache_path))
        except (OSError, ValueError):
            logger.warning("Corrupt cached symbol master at %s; re-downloading.", cache_path)
            await _stream_master_to_disk(client, SYMBOL_MASTER_URLS[master_name], cache_path)
            masters[master_name] = dict(_iter_master_records_streaming(cache_path))
    return masters


def _clean_bhavcopy_symbol(raw_value: str) -> str:
    """Normalize a raw symbol token from a Bhavcopy or CSV seed file."""
    val = raw_value.strip().upper()
    if ":" in val:
        val = val.split(":", 1)[1].strip()
    if val.endswith("-EQ"):
        val = val[:-3].strip()
    return val


def _extract_symbols_from_csv_stream(stream: io.TextIOBase) -> set[str]:
    """Extract normalized symbols from one legacy, UDiFF, or plain seed CSV stream."""
    reader = csv.DictReader(stream)
    if not reader.fieldnames:
        return set()

    col_map = {name.strip().lower(): name for name in reader.fieldnames if name and name.strip()}
    sym_col = next((col_map[c] for c in _BHAVCOPY_SYMBOL_COLUMNS if c in col_map), None)
    if sym_col is None:
        return set()

    inst_col = next((col_map[c] for c in _BHAVCOPY_INSTRUMENT_COLUMNS if c in col_map), None)
    series_col = next((col_map[c] for c in _BHAVCOPY_SERIES_COLUMNS if c in col_map), None)

    extracted: set[str] = set()
    for row in reader:
        raw_sym = (row.get(sym_col) or "").strip()
        if not raw_sym:
            continue

        inst_val = (row.get(inst_col) or "").strip().upper() if inst_col else ""
        series_val = (row.get(series_col) or "").strip().upper() if series_col else ""

        if inst_val:
            if inst_val not in _FO_BHAVCOPY_INSTRUMENTS and not inst_val.startswith(("FUT", "OPT")):
                if series_val and series_val != "EQ":
                    continue
                if not series_val:
                    continue
        elif series_val and series_val != "EQ":
            continue

        cleaned = _clean_bhavcopy_symbol(raw_sym)
        if cleaned:
            extracted.add(cleaned)
    return extracted


def extract_bhavcopy_symbols(bhavcopy_dir: Path) -> set[str]:
    """Parse legacy ``.csv`` and post-July-2024 UDiFF ``.csv.zip`` Bhavcopy files."""
    bhavcopy_dir = Path(bhavcopy_dir)
    if not bhavcopy_dir.exists() or not bhavcopy_dir.is_dir():
        return set()

    symbols: set[str] = set()
    for entry in sorted(bhavcopy_dir.iterdir(), key=lambda p: p.name):
        if not entry.is_file() or entry.name.startswith("."):
            continue
        lower_name = entry.name.lower()
        if lower_name.endswith(".csv"):
            with open(entry, "r", encoding="utf-8-sig", errors="replace", newline="") as fh:
                symbols.update(_extract_symbols_from_csv_stream(fh))
        elif lower_name.endswith(".zip"):
            try:
                with zipfile.ZipFile(entry, "r") as zf:
                    for member in sorted(zf.namelist()):
                        member_lower = member.lower()
                        if member.endswith("/") or "__macosx/" in member_lower or not member_lower.endswith(".csv"):
                            continue
                        with zf.open(member, "r") as raw_member:
                            text_stream = io.TextIOWrapper(raw_member, encoding="utf-8-sig", errors="replace", newline="")
                            symbols.update(_extract_symbols_from_csv_stream(text_stream))
            except zipfile.BadZipFile:
                logger.warning("Skipping corrupt Bhavcopy zip archive: %s", entry)
    return symbols


def _extract_root_from_fo_record(
    key: str,
    rec: Mapping[str, Any],
    known_roots: Sequence[str],
) -> str:
    """Extract the underlying root name from an F&O symbol master record."""
    for field in ("underSym", "under_sym", "underlying", "underlyingSymbol", "exSymName"):
        val = rec.get(field)
        if isinstance(val, str) and val.strip():
            candidate = val.strip().upper()
            if ":" in candidate:
                candidate = candidate.split(":", 1)[1]
            if candidate.endswith("-EQ"):
                candidate = candidate[:-3]
            elif candidate.endswith("-INDEX"):
                candidate = candidate[:-6]
            if candidate:
                return candidate

    ticker = str(rec.get("symTicker") or rec.get("exSymbol") or key).strip().upper()
    body = ticker.split(":", 1)[1] if ":" in ticker else ticker

    for known in sorted(known_roots, key=len, reverse=True):
        if body.startswith(known) and len(body) > len(known):
            rem = body[len(known) :]
            if _EXPIRY_TOKEN_RE.match(rem):
                return known

    match = _CONTRACT_ROOT_FALLBACK_RE.match(body)
    if match:
        return match.group(1).strip().upper()
    return ""


def _scan_cm_index_records(
    records: Iterable[tuple[str, Mapping[str, Any]]],
    *,
    collect_eq_roots: bool = False,
) -> tuple[list[str], dict[str, str]]:
    """Stream CM symbol master entries once to extract index lookup and optional EQ roots."""
    eq_roots: list[str] = []
    seen_eq: set[str] = set()
    index_lookup: dict[str, str] = {}

    for key, raw_rec in records:
        if not isinstance(raw_rec, Mapping):
            continue
        ticker = str(raw_rec.get("symTicker") or raw_rec.get("exSymbol") or key).strip().upper()
        series = str(raw_rec.get("exSeries") or raw_rec.get("series") or "").strip().upper()

        if ticker.endswith("-INDEX") or series == "INDEX":
            body = ticker.split(":", 1)[1] if ":" in ticker else ticker
            short = body[:-6] if body.endswith("-INDEX") else body
            if short:
                index_lookup.setdefault(short, ticker)
            for field in ("exSymbol", "symbol", "exSymName"):
                alt = str(raw_rec.get(field) or "").strip().upper()
                if ":" in alt:
                    alt = alt.split(":", 1)[1]
                if alt.endswith("-INDEX"):
                    alt = alt[:-6]
                if alt:
                    index_lookup.setdefault(alt, ticker)

        if collect_eq_roots and series == "EQ":
            eq_ticker = str(raw_rec.get("symTicker") or key).strip().upper()
            root = ""
            if eq_ticker:
                body = eq_ticker.split(":", 1)[1] if ":" in eq_ticker else eq_ticker
                if body.endswith("-EQ"):
                    root = body[:-3].strip()
            if not root:
                alt = str(raw_rec.get("exSymbol") or raw_rec.get("symbol") or "").strip().upper()
                if ":" in alt:
                    alt = alt.split(":", 1)[1]
                if alt.endswith("-EQ"):
                    alt = alt[:-3].strip()
                root = alt
            if root and root not in seen_eq:
                seen_eq.add(root)
                eq_roots.append(root)

    return eq_roots, index_lookup


def _build_cm_index_lookup(cm_master: Mapping[str, Any]) -> dict[str, str]:
    """Build {root_upper: exchange:...-INDEX} lookup from a CM symbol master."""
    _, lookup = _scan_cm_index_records(cm_master.items(), collect_eq_roots=False)
    return lookup


def _build_nse_cm_eq_roots(nse_cm_master: Mapping[str, Any]) -> list[str]:
    """Return all exSeries == 'EQ' stock roots from NSE_CM_sym_master."""
    roots, _ = _scan_cm_index_records(nse_cm_master.items(), collect_eq_roots=True)
    return roots


def _classify_nse_fo_record(
    root: str,
    rec: Mapping[str, Any],
    nse_cm_eq_set: set[str],
    nse_cm_index_map: dict[str, str],
) -> AssetClass:
    """Classify an NSE_FO contract's underlying root as INDEX or STOCK."""
    if root in NSE_SEED_INDICES or root in _NSE_INDEX_API_SYMBOLS:
        return AssetClass.INDEX

    for field in ("exSeries", "instrument", "instType", "finInstrmTp", "FinInstrmTp", "assetClass"):
        val = rec.get(field)
        if isinstance(val, str):
            upper = val.strip().upper()
            if upper in _INDEX_INST_STRINGS:
                return AssetClass.INDEX
            if upper in _STOCK_INST_STRINGS:
                return AssetClass.STOCK

    ex_inst_type = rec.get("exInstType")
    if isinstance(ex_inst_type, (int, float)):
        inst_code = int(ex_inst_type)
        if inst_code == 11:
            return AssetClass.INDEX
        if inst_code == 12:
            return AssetClass.STOCK

    if root in nse_cm_eq_set:
        return AssetClass.STOCK
    if root in nse_cm_index_map:
        return AssetClass.INDEX
    if isinstance(ex_inst_type, (int, float)) and int(ex_inst_type) == 13:
        return AssetClass.INDEX
    return AssetClass.STOCK


def _build_seed_underlyings_from_iters(
    iter_master: Callable[[str], Iterable[tuple[str, Mapping[str, Any]]]],
    bhavcopy_dir: Path,
    *,
    now_utc_epoch: Optional[int] = None,
) -> list[UnderlyingRecord]:
    """Assemble priority-ordered underlyings using single-pass per-master iterators."""
    nse_cm_eq_roots, nse_cm_index_map = _scan_cm_index_records(
        iter_master("NSE_CM"),
        collect_eq_roots=True,
    )
    gc.collect()

    _, bse_cm_index_map = _scan_cm_index_records(
        iter_master("BSE_CM"),
        collect_eq_roots=False,
    )
    gc.collect()

    nse_cm_eq_set = set(nse_cm_eq_roots)
    nse_known_roots = list(set(NSE_SEED_INDICES) | nse_cm_eq_set)
    bse_known_roots = list(BSE_SEED_INDICES)
    mcx_known_roots = list(MCX_SEED_COMMODITIES)

    records_by_api_symbol: dict[str, UnderlyingRecord] = {}
    nse_claimed_roots: set[str] = set()

    def _add_record(record: UnderlyingRecord) -> None:
        existing = records_by_api_symbol.get(record.api_symbol)
        if existing is None or record.priority_tier < existing.priority_tier:
            records_by_api_symbol[record.api_symbol] = record
        if record.exchange == Exchange.NSE:
            nse_claimed_roots.add(record.root_name)

    # Tier 1: NSE Indices (fixed priority seeds + any discovered NSE_FO index)
    for idx_root in NSE_SEED_INDICES:
        api_sym = _NSE_INDEX_API_SYMBOLS.get(idx_root) or nse_cm_index_map.get(idx_root) or f"NSE:{idx_root}-INDEX"
        _add_record(
            UnderlyingRecord(
                exchange=Exchange.NSE,
                asset_class=AssetClass.INDEX,
                root_name=idx_root,
                api_symbol=api_sym,
                priority_tier=int(PriorityTier.NSE_INDEX),
                source="FO_MASTER",
            )
        )

    nse_active_stocks: list[str] = []
    seen_nse_active: set[str] = set()
    for key, raw_rec in iter_master("NSE_FO"):
        if not isinstance(raw_rec, Mapping):
            continue
        root = _extract_root_from_fo_record(str(key), raw_rec, nse_known_roots)
        if not root:
            continue
        cls = _classify_nse_fo_record(root, raw_rec, nse_cm_eq_set, nse_cm_index_map)
        if cls == AssetClass.INDEX:
            if root not in nse_claimed_roots:
                api_sym = _NSE_INDEX_API_SYMBOLS.get(root) or nse_cm_index_map.get(root) or f"NSE:{root}-INDEX"
                _add_record(
                    UnderlyingRecord(
                        exchange=Exchange.NSE,
                        asset_class=AssetClass.INDEX,
                        root_name=root,
                        api_symbol=api_sym,
                        priority_tier=int(PriorityTier.NSE_INDEX),
                        source="FO_MASTER",
                    )
                )
        elif root not in seen_nse_active:
            seen_nse_active.add(root)
            nse_active_stocks.append(root)
    gc.collect()

    # Tier 2: BSE Indices (fixed priority seeds + any discovered BSE_FO index)
    bse_claimed_indices: set[str] = set()
    for bse_root in BSE_SEED_INDICES:
        api_sym = _BSE_INDEX_API_SYMBOLS.get(bse_root) or bse_cm_index_map.get(bse_root) or f"BSE:{bse_root}-INDEX"
        _add_record(
            UnderlyingRecord(
                exchange=Exchange.BSE,
                asset_class=AssetClass.INDEX,
                root_name=bse_root,
                api_symbol=api_sym,
                priority_tier=int(PriorityTier.BSE_INDEX),
                source="FO_MASTER",
            )
        )
        bse_claimed_indices.add(bse_root)

    for key, raw_rec in iter_master("BSE_FO"):
        if not isinstance(raw_rec, Mapping):
            continue
        root = _extract_root_from_fo_record(str(key), raw_rec, bse_known_roots)
        if not root or root in bse_claimed_indices:
            continue
        is_index = root in bse_cm_index_map
        for field in ("exSeries", "instrument", "instType", "finInstrmTp", "FinInstrmTp", "assetClass"):
            val = raw_rec.get(field)
            if isinstance(val, str) and val.strip().upper() in _INDEX_INST_STRINGS:
                is_index = True
                break
        if isinstance(raw_rec.get("exInstType"), (int, float)) and int(raw_rec["exInstType"]) == 11:
            is_index = True
        if is_index:
            api_sym = _BSE_INDEX_API_SYMBOLS.get(root) or bse_cm_index_map.get(root) or f"BSE:{root}-INDEX"
            _add_record(
                UnderlyingRecord(
                    exchange=Exchange.BSE,
                    asset_class=AssetClass.INDEX,
                    root_name=root,
                    api_symbol=api_sym,
                    priority_tier=int(PriorityTier.BSE_INDEX),
                    source="FO_MASTER",
                )
            )
            bse_claimed_indices.add(root)
    gc.collect()

    # Tier 3: MCX Commodities (seeds + all roots discovered in MCX_COM_sym_master)
    now_epoch = int(time.time()) if now_utc_epoch is None else int(now_utc_epoch)
    mcx_roots: list[str] = list(MCX_SEED_COMMODITIES)
    seen_mcx: set[str] = set(MCX_SEED_COMMODITIES)
    mcx_futures_by_root: dict[str, list[_McxFutureCandidate]] = {}
    for key, raw_rec in iter_master("MCX_COM"):
        if not isinstance(raw_rec, Mapping):
            continue
        root = _extract_root_from_fo_record(str(key), raw_rec, mcx_known_roots)
        if not root:
            continue
        if root not in seen_mcx:
            seen_mcx.add(root)
            mcx_roots.append(root)
        cand = _parse_mcx_future_candidate(str(key), raw_rec)
        if cand is not None:
            mcx_futures_by_root.setdefault(root, []).append(cand)
    gc.collect()

    for mcx_root in mcx_roots:
        front_month_symbol = _select_front_month_future(
            mcx_futures_by_root.get(mcx_root, ()),
            mcx_root,
            now_epoch,
        )
        _add_record(
            UnderlyingRecord(
                exchange=Exchange.MCX,
                asset_class=AssetClass.COMMODITY,
                root_name=mcx_root,
                api_symbol=front_month_symbol,
                priority_tier=int(PriorityTier.MCX_COMMODITY),
                source="FO_MASTER",
            )
        )

    # Tier 4: Active NSE F&O Stocks
    for stock_root in nse_active_stocks:
        if stock_root in nse_claimed_roots:
            continue
        _add_record(
            UnderlyingRecord(
                exchange=Exchange.NSE,
                asset_class=AssetClass.STOCK,
                root_name=stock_root,
                api_symbol=f"NSE:{stock_root}-EQ",
                priority_tier=int(PriorityTier.NSE_STOCK_ACTIVE),
                source="FO_MASTER",
            )
        )

    # Tier 5a: NSE Cash Market exSeries == "EQ" probe candidates
    for cm_root in nse_cm_eq_roots:
        if cm_root in nse_claimed_roots:
            continue
        _add_record(
            UnderlyingRecord(
                exchange=Exchange.NSE,
                asset_class=AssetClass.STOCK,
                root_name=cm_root,
                api_symbol=f"NSE:{cm_root}-EQ",
                priority_tier=int(PriorityTier.NSE_STOCK_HISTORICAL),
                source="CM_PROBE",
            )
        )

    # Tier 5b: Optional legacy/UDiFF Bhavcopy historical/renamed/delisted F&O seeds
    for bhav_root in sorted(extract_bhavcopy_symbols(bhavcopy_dir)):
        if bhav_root in nse_claimed_roots:
            continue
        _add_record(
            UnderlyingRecord(
                exchange=Exchange.NSE,
                asset_class=AssetClass.STOCK,
                root_name=bhav_root,
                api_symbol=f"NSE:{bhav_root}-EQ",
                priority_tier=int(PriorityTier.NSE_STOCK_HISTORICAL),
                source="BHAVCOPY",
            )
        )

    return sorted(records_by_api_symbol.values(), key=lambda r: (r.priority_tier, r.exchange.value, r.root_name))


def extract_seed_underlyings(
    masters: dict[str, dict[str, Any]],
    bhavcopy_dir: Path,
    *,
    now_utc_epoch: Optional[int] = None,
) -> list[UnderlyingRecord]:
    """Assemble priority-ordered, deduplicated underlyings across Tiers 1–5."""
    return _build_seed_underlyings_from_iters(
        lambda name: (
            (str(k), v)
            for k, v in (masters.get(name) or {}).items()
            if isinstance(v, Mapping)
        ),
        bhavcopy_dir,
        now_utc_epoch=now_utc_epoch,
    )


async def extract_seed_underlyings_from_files(
    client: httpx.AsyncClient,
    master_paths: Mapping[str, Path],
    bhavcopy_dir: Path,
    *,
    now_utc_epoch: Optional[int] = None,
    guard_fn: Optional[Callable[[], None]] = None,
) -> list[UnderlyingRecord]:
    """Stream symbol master files one by one from disk, re-downloading if a cached file is corrupt."""
    repaired_paths = dict(master_paths)

    def _run_build() -> list[UnderlyingRecord]:
        return _build_seed_underlyings_from_iters(
            lambda name: _iter_master_records_streaming(repaired_paths[name]) if name in repaired_paths else (),
            bhavcopy_dir,
            now_utc_epoch=now_utc_epoch,
        )

    try:
        return _run_build()
    except PermissionError:
        raise
    except (OSError, ValueError):
        for name in ("NSE_CM", "BSE_CM", "NSE_FO", "BSE_FO", "MCX_COM"):
            path = repaired_paths.get(name)
            if path is None:
                continue
            try:
                for _ in _iter_master_records_streaming(path):
                    pass
            except PermissionError:
                raise
            except (OSError, ValueError):
                logger.warning("Corrupt cached symbol master at %s; re-downloading.", path)
                if guard_fn is not None:
                    guard_fn()
                await _stream_master_to_disk(client, SYMBOL_MASTER_URLS[name], path)
        return _run_build()


def _generate_expiry_scan_windows(start_date: date, end_date: date) -> list[tuple[date, date]]:
    """Generate inclusive <=365-day scan windows with 1-day overlap."""
    if start_date > end_date:
        return []
    windows: list[tuple[date, date]] = []
    step_span = timedelta(days=_EXPIRY_CHUNK_DAYS - 1)
    overlap = timedelta(days=_EXPIRY_OVERLAP_DAYS)
    cur_start = start_date
    while True:
        cur_end = min(cur_start + step_span, end_date)
        windows.append((cur_start, cur_end))
        if cur_end >= end_date:
            break
        cur_start = cur_end - overlap + timedelta(days=1)
        if cur_start <= windows[-1][0]:
            cur_start = cur_end
    return windows


def _parse_valid_expiry_date(
    raw_date: str,
    floor_date: date,
    max_expired_date: date,
) -> Optional[str]:
    """Parse YYYY-MM-DD and keep strictly within [floor_date, max_expired_date]."""
    text = raw_date.strip()
    if len(text) < 10:
        return None
    candidate = text[:10]
    try:
        parsed = date.fromisoformat(candidate)
    except ValueError:
        return None
    if parsed < floor_date or parsed > max_expired_date:
        return None
    return parsed.isoformat()


async def discover_expiries_for_underlying(
    client: FyersDataClient,
    db: StateDB,
    underlying: UnderlyingRecord,
    up_to_date: date,
    *,
    from_date: Optional[date] = None,
    ignore_market_hours: bool = False,
) -> int:
    """Query FYERS expiry-dates in 365-day overlapping chunks and upsert strictly expired dates."""
    if underlying.underlying_id is None:
        raise ValueError(f"Underlying {underlying.api_symbol!r} must be persisted in StateDB before scanning expiries.")

    limiter = client._limiter
    client.bind_runtime(ignore_market_hours=ignore_market_hours)
    _check_runtime_guards(limiter, ignore_market_hours=ignore_market_hours, check_window=True)

    today_ist = limiter.now_ist().date()
    max_expired_date = min(up_to_date, today_ist - timedelta(days=1))
    floor_date = exchange_floor_date(underlying.exchange)
    scan_start = max(floor_date, from_date) if from_date is not None else floor_date

    windows = _generate_expiry_scan_windows(scan_start, max_expired_date)
    if not windows:
        return 0

    valid_futures: set[str] = set()
    valid_options: set[str] = set()
    had_incomplete_error = False

    for w_start, w_end in windows:
        _check_runtime_guards(limiter, ignore_market_hours=ignore_market_hours, check_window=True)
        status, fut_dates, opt_dates, msg = await client.get_expiry_dates(
            underlying.api_symbol,
            w_start.isoformat(),
            w_end.isoformat(),
        )
        if status == ErrorClass.SUCCESS:
            for item in fut_dates:
                valid = _parse_valid_expiry_date(item, floor_date, max_expired_date)
                if valid is not None:
                    valid_futures.add(valid)
            for item in opt_dates:
                valid = _parse_valid_expiry_date(item, floor_date, max_expired_date)
                if valid is not None:
                    valid_options.add(valid)
        elif status == ErrorClass.NO_DATA:
            continue
        elif status == ErrorClass.PERMANENT_INVALID:
            logger.warning(
                "Permanent invalid response during expiry discovery for %s [%s..%s]: %s",
                underlying.api_symbol,
                w_start.isoformat(),
                w_end.isoformat(),
                msg,
            )
            continue
        else:
            had_incomplete_error = True
            logger.warning(
                "Incomplete expiry scan (%s) for %s [%s..%s]: %s",
                status.value,
                underlying.api_symbol,
                w_start.isoformat(),
                w_end.isoformat(),
                msg,
            )

    upserted = db.upsert_expiries(
        underlying.underlying_id,
        sorted(valid_futures),
        sorted(valid_options),
    )

    if not had_incomplete_error:
        has_fo = bool(valid_futures or valid_options or underlying.has_fo_history)
        db.update_underlying_scan(underlying.underlying_id, has_fo=has_fo, last_scan=max_expired_date.isoformat())

    return upserted


async def enumerate_contracts_for_pending_expiries(
    client: FyersDataClient,
    db: StateDB,
    tier: Optional[int] = None,
    concurrency: int = 8,
    *,
    ignore_market_hours: bool = False,
) -> dict[str, int]:
    """Fetch 100% of futures and option contracts for pending expiries needing contract enumeration."""
    if concurrency < 1:
        raise ValueError(f"concurrency must be >= 1, got {concurrency}")

    limiter = client._limiter
    client.bind_runtime(ignore_market_hours=ignore_market_hours)
    _check_runtime_guards(limiter, ignore_market_hours=ignore_market_hours, check_window=True)

    pending_expiries = db.get_expiries_needing_contracts(tier=tier)
    stats = {
        "expiries_processed": 0,
        "expiries_empty": 0,
        "expiries_failed": 0,
        "contracts_inserted": 0,
    }
    if not pending_expiries:
        return stats

    underlying_cache: dict[int, UnderlyingRecord] = {}
    for exp in pending_expiries:
        if exp.underlying_id not in underlying_cache:
            u = db.get_underlying_by_id(exp.underlying_id)
            if u is None:
                raise ValueError(f"Missing underlying_id={exp.underlying_id} for expiry_id={exp.expiry_id}")
            underlying_cache[exp.underlying_id] = u

    sem = asyncio.Semaphore(concurrency)
    mcx_cap = max(1, min(concurrency, client._config.mcx_max_concurrency))
    mcx_sem = asyncio.Semaphore(mcx_cap)
    total_expiries = len(pending_expiries)
    live_counts = {"done": 0, "empty": 0, "failed": 0, "contracts": 0}

    async def _enumerate_one(exp: Any) -> tuple[str, int]:
        if exp.expiry_id is None:
            raise ValueError("Pending ExpiryRecord must have non-None expiry_id")
        u = underlying_cache[exp.underlying_id]

        async def _call_and_persist() -> tuple[str, int]:
            _check_runtime_guards(limiter, ignore_market_hours=ignore_market_hours, check_window=True)
            status, fut_syms, opt_syms, msg = await client.get_expired_contracts(u.api_symbol, exp.expiry_date)
            if status == ErrorClass.NO_DATA:
                db.mark_expiry_contracts_fetched(exp.expiry_id, [])
                db.mark_expiry_empty(exp.expiry_id)
                live_counts["empty"] += 1
                return "empty", 0
            if status != ErrorClass.SUCCESS:
                logger.warning(
                    "Failed contract enumeration (%s) for %s %s: %s",
                    status.value,
                    u.api_symbol,
                    exp.expiry_date,
                    msg,
                )
                live_counts["failed"] += 1
                return "failed", 0

            records: list[ContractRecord] = []
            seen_symbols: set[str] = set()

            for sym in fut_syms:
                if sym in seen_symbols:
                    continue
                seen_symbols.add(sym)
                right, strike, parse_warning = parse_contract_metadata(
                    sym, u.root_name, exp.expiry_date, InstrumentType.FUT
                )
                records.append(
                    ContractRecord(
                        expiry_id=exp.expiry_id,
                        contract_symbol=sym,
                        instrument_type=InstrumentType.FUT,
                        right=right,
                        strike=strike,
                        parse_warning=parse_warning,
                        supports_greeks=False,
                        status=ContractStatus.PENDING,
                    )
                )

            opt_supports_greeks = u.exchange in (Exchange.NSE, Exchange.BSE)
            for sym in opt_syms:
                if sym in seen_symbols:
                    continue
                seen_symbols.add(sym)
                right, strike, parse_warning = parse_contract_metadata(
                    sym, u.root_name, exp.expiry_date, InstrumentType.OPT
                )
                records.append(
                    ContractRecord(
                        expiry_id=exp.expiry_id,
                        contract_symbol=sym,
                        instrument_type=InstrumentType.OPT,
                        right=right,
                        strike=strike,
                        parse_warning=parse_warning,
                        supports_greeks=opt_supports_greeks,
                        status=ContractStatus.PENDING,
                    )
                )

            if not records:
                db.mark_expiry_contracts_fetched(exp.expiry_id, [])
                db.mark_expiry_empty(exp.expiry_id)
                live_counts["empty"] += 1
                return "empty", 0

            inserted = db.mark_expiry_contracts_fetched(exp.expiry_id, records)
            live_counts["done"] += 1
            live_counts["contracts"] += inserted
            return "ok", inserted

        async with sem:
            if u.exchange == Exchange.MCX:
                async with mcx_sem:
                    return await _call_and_persist()
            return await _call_and_persist()

    heartbeat_stop = asyncio.Event()
    log_interval = int(client._config.progress_log_interval_sec)

    async def _discover_contracts_heartbeat() -> None:
        if log_interval <= 0:
            return
        tier_label = str(tier) if tier is not None else "all"
        while not heartbeat_stop.is_set():
            try:
                await asyncio.wait_for(heartbeat_stop.wait(), timeout=float(log_interval))
                return
            except asyncio.TimeoutError:
                pass
            scanned = live_counts["done"] + live_counts["empty"] + live_counts["failed"]
            rem = max(0, total_expiries - scanned)
            rstats = limiter.get_rate_stats()
            logger.info(
                "[DISCOVER] phase=contracts tier=%s expiries=%d/%d remaining=%d empty=%d failed=%d "
                "contracts=%d req/s=%.2f req/min=%d day=%d/%d hits_429=%d/%d mem=%s",
                tier_label,
                scanned,
                total_expiries,
                rem,
                live_counts["empty"],
                live_counts["failed"],
                live_counts["contracts"],
                rstats["req_per_sec"],
                rstats["req_per_min"],
                rstats["daily_used"],
                rstats["daily_cap"],
                rstats["hits_429"],
                rstats["max_hits"],
                format_memory_usage(),
            )

    hb_task: Optional[asyncio.Task[None]] = (
        asyncio.create_task(_discover_contracts_heartbeat()) if log_interval > 0 else None
    )
    tasks = [asyncio.create_task(_enumerate_one(exp)) for exp in pending_expiries]
    try:
        outcomes = await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    finally:
        heartbeat_stop.set()
        if hb_task is not None:
            hb_task.cancel()
            await asyncio.gather(hb_task, return_exceptions=True)

    for outcome, inserted_cnt in outcomes:
        if outcome == "empty":
            stats["expiries_empty"] += 1
        elif outcome == "failed":
            stats["expiries_failed"] += 1
        else:
            stats["expiries_processed"] += 1
            stats["contracts_inserted"] += inserted_cnt

    return stats


async def run_discovery_pipeline(
    client: FyersDataClient,
    db: StateDB,
    config: AppConfig,
    tiers: Optional[Sequence[int]] = None,
    include_cm_probe: bool = True,
    incremental: bool = False,
    ignore_market_hours: bool = False,
) -> dict[str, int]:
    """Run full/incremental discovery across requested priority tiers."""
    limiter = client._limiter
    client.bind_runtime(ignore_market_hours=ignore_market_hours)
    _check_runtime_guards(limiter, ignore_market_hours=ignore_market_hours, check_window=True)

    valid_tier_values = {int(t) for t in PriorityTier}
    if tiers is None:
        target_tiers = sorted(valid_tier_values)
    else:
        target_tiers = sorted({int(t) for t in tiers})
        invalid = [t for t in target_tiers if t not in valid_tier_values]
        if invalid:
            raise ValueError(f"Invalid priority tier(s): {invalid}; valid range is 1..5")

    def _disk_and_pause_guard() -> None:
        _check_runtime_guards(limiter, ignore_market_hours=ignore_market_hours, check_window=False)

    master_paths = await ensure_symbol_master_files(
        client.http_client,
        config.sym_masters_dir,
        force=False,
        guard_fn=_disk_and_pause_guard,
    )
    now_utc_epoch = int(limiter.now_ist().timestamp())
    seeded = await extract_seed_underlyings_from_files(
        client.http_client,
        master_paths,
        config.bhavcopy_seeds_dir,
        now_utc_epoch=now_utc_epoch,
        guard_fn=_disk_and_pause_guard,
    )

    target_tier_set = set(target_tiers)
    filtered_seeds = [
        u
        for u in seeded
        if u.priority_tier in target_tier_set and (include_cm_probe or u.source != "CM_PROBE")
    ]
    underlyings_upserted = db.upsert_underlyings(filtered_seeds)

    today_ist = limiter.now_ist().date()
    yesterday_ist = today_ist - timedelta(days=1)

    underlyings_scanned = 0
    expiries_upserted = 0
    expiries_processed = 0
    expiries_empty = 0
    expiries_failed = 0
    contracts_inserted = 0

    log_interval = int(config.progress_log_interval_sec)
    last_exp_log_mono = limiter._monotonic()

    # Complete expiry-date discovery + contract enumeration tier by tier cleanly.
    for tier_val in target_tiers:
        tier_underlyings = [
            u
            for u in db.get_underlyings_for_expiry_scan(tier=tier_val, include_no_fo=False)
            if include_cm_probe or not (u.source == "CM_PROBE" and u.has_fo_history is None)
        ]
        total_u = len(tier_underlyings)
        tier_scanned = 0

        for u in tier_underlyings:
            from_date: Optional[date] = None
            if incremental and u.last_expiry_scan:
                try:
                    last_scan = date.fromisoformat(u.last_expiry_scan)
                    from_date = max(
                        exchange_floor_date(u.exchange),
                        last_scan - timedelta(days=_INCREMENTAL_LOOKBACK_DAYS),
                    )
                except ValueError:
                    from_date = None

            upserted = await discover_expiries_for_underlying(
                client,
                db,
                u,
                yesterday_ist,
                from_date=from_date,
                ignore_market_hours=ignore_market_hours,
            )
            underlyings_scanned += 1
            tier_scanned += 1
            expiries_upserted += upserted

            now_mono = limiter._monotonic()
            if log_interval > 0 and (now_mono - last_exp_log_mono) >= float(log_interval):
                last_exp_log_mono = now_mono
                rstats = limiter.get_rate_stats()
                logger.info(
                    "[DISCOVER] phase=expiries tier=%d underlyings=%d/%d remaining=%d "
                    "expiries_upserted=%d req/s=%.2f req/min=%d day=%d/%d hits_429=%d/%d mem=%s",
                    tier_val,
                    tier_scanned,
                    total_u,
                    max(0, total_u - tier_scanned),
                    expiries_upserted,
                    rstats["req_per_sec"],
                    rstats["req_per_min"],
                    rstats["daily_used"],
                    rstats["daily_cap"],
                    rstats["hits_429"],
                    rstats["max_hits"],
                    format_memory_usage(),
                )

        tier_conc = (
            config.mcx_max_concurrency
            if tier_val == int(PriorityTier.MCX_COMMODITY)
            else config.max_concurrency
        )
        c_stats = await enumerate_contracts_for_pending_expiries(
            client,
            db,
            tier=tier_val,
            concurrency=tier_conc,
            ignore_market_hours=ignore_market_hours,
        )
        expiries_processed += c_stats["expiries_processed"]
        expiries_empty += c_stats["expiries_empty"]
        expiries_failed += c_stats["expiries_failed"]
        contracts_inserted += c_stats["contracts_inserted"]

    return {
        "underlyings_upserted": underlyings_upserted,
        "underlyings_scanned": underlyings_scanned,
        "expiries_upserted": expiries_upserted,
        "expiries_processed": expiries_processed,
        "expiries_empty": expiries_empty,
        "expiries_failed": expiries_failed,
        "contracts_inserted": contracts_inserted,
    }
