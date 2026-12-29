"""Step 10: Independent, strictly read-only completeness, integrity & Bhavcopy audit.

Runnable standalone on Windows 11 (against an offloaded archive + synced ``pipeline.db``)
or inside/alongside the Ubuntu Docker container with zero mutations to SQLite, Parquet,
staging shards, or runtime state files.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import re
import sqlite3
import sys
import time
from typing import Any, Callable, Optional, Sequence
import uuid
import zipfile

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from src.config import (
    BSE_SEED_INDICES,
    MCX_SEED_COMMODITIES,
    NSE_SEED_INDICES,
    PriorityTier,
    exchange_floor_date,
)
from src.models import ContractStatus, Exchange, ExpiryStatus, InstrumentType, OptionRight
from src.parquet_writer import (
    IST_TIMEZONE,
    PARQUET_SCHEMA,
    TS_ARROW_TYPE,
    _compute_file_sha256,
    _sanitize_ntfs_component,
    atomic_replace_with_retry,
    configure_arrow_runtime,
    verify_parquet_streaming,
)

_IST_OFFSET_SEC = 19_800
_SECONDS_PER_DAY = 86_400
_GREEK_COLS: tuple[str, ...] = ("implied_volatility", "delta", "gamma", "theta", "vega")
_INDEX_AND_MCX_ROOTS = frozenset(NSE_SEED_INDICES) | frozenset(BSE_SEED_INDICES) | frozenset(MCX_SEED_COMMODITIES)

_DEFAULT_NSE_BSE_MIN_BARS = 350
_DEFAULT_MCX_MIN_BARS = 800
_TIER1_WEEKLY_GAP_DAYS = 14
_DEFAULT_MONTHLY_GAP_DAYS = 40
_WEEKLY_DISCONTINUED_DATE = date(2024, 11, 20)
_ALWAYS_MONTHLY_INDEX_ROOTS = frozenset({"NIFTYNXT50", "NIFTYFPI", "NIFTYFPI150", "FOCIT"})
_MONTHLY_AFTER_NOV2024_INDEX_ROOTS = frozenset({"BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "BANKEX", "SENSEX50"})
_CAS_AUG_2026_DATE = "2026-08-03"
_CAS_DEC_2026_DATE = "2026-12-07"
_NAMED_MUHURAT_WINDOWS: dict[str, tuple[int, int]] = {
    "2018-11-07": (17 * 60 + 30, 18 * 60 + 30),
    "2019-10-27": (18 * 60 + 15, 19 * 60 + 15),
    "2020-11-14": (18 * 60 + 15, 19 * 60 + 15),
    "2021-11-04": (18 * 60 + 15, 19 * 60 + 15),
    "2022-10-24": (18 * 60 + 15, 19 * 60 + 15),
    "2023-11-12": (18 * 60 + 15, 19 * 60 + 15),
    "2024-11-01": (18 * 60, 19 * 60),
    "2025-10-21": (13 * 60 + 45, 14 * 60 + 45),
    "2026-11-08": (14 * 60 + 20, 15 * 60 + 40),
}
# Known historical regular-session extensions (e.g. Feb 24, 2021 NSE halt reopening until 17:00 IST).
_EXTENDED_CLOSE_MODS: dict[str, int] = {
    "2021-02-24": 17 * 60,
}
_EPOCH_DATE = date(1970, 1, 1)
_DAY_IDX_AUG_2026 = (date.fromisoformat(_CAS_AUG_2026_DATE) - _EPOCH_DATE).days
_DAY_IDX_DEC_2026 = (date.fromisoformat(_CAS_DEC_2026_DATE) - _EPOCH_DATE).days
_SPECIAL_SESSION_DAY_INDICES: frozenset[int] = frozenset(
    (date.fromisoformat(d) - _EPOCH_DATE).days
    for d in (*_NAMED_MUHURAT_WINDOWS.keys(), *_EXTENDED_CLOSE_MODS.keys())
)

_PA_1000_I64 = pa.scalar(1000, type=pa.int64())
_PA_19800_I64 = pa.scalar(_IST_OFFSET_SEC, type=pa.int64())
_PA_86400_I64 = pa.scalar(_SECONDS_PER_DAY, type=pa.int64())
_PA_60_I64 = pa.scalar(60, type=pa.int64())
_PA_3_I64 = pa.scalar(3, type=pa.int64())
_PA_7_I64 = pa.scalar(7, type=pa.int64())
_PA_5_I64 = pa.scalar(5, type=pa.int64())
_PA_0_I64 = pa.scalar(0, type=pa.int64())
_PA_540_I64 = pa.scalar(9 * 60, type=pa.int64())
_PA_554_I64 = pa.scalar(9 * 60 + 14, type=pa.int64())
_PA_555_I64 = pa.scalar(9 * 60 + 15, type=pa.int64())
_PA_1435_I64 = pa.scalar(23 * 60 + 55, type=pa.int64())
_PA_929_I64 = pa.scalar(15 * 60 + 29, type=pa.int64())
_PA_939_I64 = pa.scalar(15 * 60 + 39, type=pa.int64())
_PA_944_I64 = pa.scalar(15 * 60 + 44, type=pa.int64())
_PA_AUG_DAY_I64 = pa.scalar(_DAY_IDX_AUG_2026, type=pa.int64())
_PA_DEC_DAY_I64 = pa.scalar(_DAY_IDX_DEC_2026, type=pa.int64())
_PA_MUHURAT_DAYS = pa.array(sorted(_SPECIAL_SESSION_DAY_INDICES), type=pa.int64())

_AUTH_HEADER_SECRET_RE = re.compile(r"([A-Za-z0-9]+-(?:100|200):)[^\s\"',}]+")
_KV_SECRET_RE = re.compile(
    r'("?(?:access_token|secret_key|totp_key|fyers_pin|pin|request_key)"?\s*[:=]\s*"?)[^"\s,}\']+',
    re.IGNORECASE,
)

_LOT_SIZE_SCHEMA = pa.schema(
    [
        pa.field("trade_date", pa.string(), nullable=False),
        pa.field("exchange", pa.string(), nullable=False),
        pa.field("root_name", pa.string(), nullable=False),
        pa.field("expiry_date", pa.string(), nullable=False),
        pa.field("contract_symbol", pa.string(), nullable=False),
        pa.field("instrument_type", pa.string(), nullable=False),
        pa.field("lot_size", pa.int64(), nullable=False),
    ]
)

_BHAV_FUTURE_CODES = frozenset({"IDF", "STF", "FUTIDX", "FUTSTK", "FUTCOM", "FUTCUR", "FUT"})
_BHAV_OPTION_CODES = frozenset({"IDO", "STO", "OPTIDX", "OPTSTK", "OPTCOM", "OPTCUR", "OPT"})


def _sanitize_text(text: Optional[str]) -> str:
    if not text:
        return ""
    cleaned = _AUTH_HEADER_SECRET_RE.sub(r"\1[REDACTED]", str(text))
    cleaned = _KV_SECRET_RE.sub(r"\1[REDACTED]", cleaned)
    return cleaned


def _now_ist_date() -> date:
    return datetime.now(tz=IST_TIMEZONE).date()


@lru_cache(maxsize=8192)
def _ist_day_info(day_idx: int) -> tuple[str, int]:
    """Cached ``(ist_date_iso, weekday_0_mon)`` lookup by UTC+05:30 day index."""
    dt_date = _EPOCH_DATE + timedelta(days=int(day_idx))
    return dt_date.isoformat(), dt_date.weekday()


def _ist_date_from_epoch_ms(ms_val: int) -> tuple[str, int, int]:
    """Return ``(ist_date_iso, weekday_0_mon, minute_of_day)`` using exact epoch math."""
    ist_sec = (int(ms_val) // 1000) + _IST_OFFSET_SEC
    day_idx, sec_of_day = divmod(ist_sec, _SECONDS_PER_DAY)
    ist_iso, weekday = _ist_day_info(day_idx)
    return ist_iso, weekday, sec_of_day // 60


class _AuditProgress:
    """Rate-limited stderr progress & ETA ticker (leaves stdout clean for JSON/human reports)."""

    def __init__(
        self,
        pass_label: str,
        total_files: int,
        *,
        total_bytes: int = 0,
        interval_sec: float = 5.0,
    ) -> None:
        self.pass_label = pass_label
        self.total_files = max(0, int(total_files))
        self.total_bytes = max(0, int(total_bytes))
        self.interval_sec = float(interval_sec)
        self.started_ts = time.monotonic()
        self.last_emit_ts = self.started_ts
        self.done_files = 0
        self.done_bytes = 0
        self.done_rows = 0

    def update(self, *, files_inc: int = 1, bytes_inc: int = 0, rows_inc: int = 0, force: bool = False) -> None:
        self.done_files += files_inc
        self.done_bytes += bytes_inc
        self.done_rows += rows_inc
        if self.interval_sec <= 0.0 or self.total_files < 5:
            return
        now = time.monotonic()
        if not force and (now - self.last_emit_ts) < self.interval_sec:
            return
        self.last_emit_ts = now
        elapsed = max(0.05, now - self.started_ts)
        pct = 100.0 * self.done_files / max(1, self.total_files)
        eta_s: Optional[float] = None
        if self.total_bytes > 0 and self.done_bytes > 0:
            rate_b = self.done_bytes / elapsed
            eta_s = max(0.0, self.total_bytes - self.done_bytes) / max(1.0, rate_b)
            metric = (
                f"data={self.done_bytes / 1024**3:.2f}/{self.total_bytes / 1024**3:.2f} GiB | "
                f"speed={rate_b / 1048576.0:.1f} MB/s"
            )
        elif self.done_rows > 0:
            rate_f = self.done_files / elapsed
            eta_s = max(0.0, self.total_files - self.done_files) / max(1e-6, rate_f)
            rate_mr = (self.done_rows / 1_000_000.0) / elapsed
            metric = f"rows={self.done_rows / 1_000_000.0:.1f}M | rate={rate_mr:.2f}M rows/s"
        else:
            rate_f = self.done_files / elapsed
            eta_s = max(0.0, self.total_files - self.done_files) / max(1e-6, rate_f)
            metric = f"elapsed={elapsed:.0f}s"

        if eta_s is None:
            eta_str = "calc"
        elif eta_s < 60:
            eta_str = f"{eta_s:.0f}s"
        else:
            eta_str = f"{eta_s / 60.0:.1f}m"
        print(
            f"[AUDIT] {self.pass_label} files={self.done_files}/{self.total_files} ({pct:.1f}%) | {metric} | eta={eta_str}",
            file=sys.stderr,
            flush=True,
        )


def _open_readonly_sqlite(db_path: Path) -> sqlite3.Connection:
    """Open SQLite strictly read-only without WAL immutability blocks or DDL mutations."""
    resolved = Path(db_path).resolve()
    if not resolved.is_file():
        raise FileNotFoundError(f"SQLite database not found: {resolved}")
    uri = f"{resolved.as_uri()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON;")
    conn.execute("PRAGMA busy_timeout = 30000;")
    return conn


def _get_table_names(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {str(r["name"]) for r in rows}


def _resolve_parquet_path(
    raw_parquet_path: Optional[str],
    base_parquet_root: Path,
    *,
    exchange: str,
    asset_class: str,
    root_name: str,
    expiry_date: str,
) -> Path:
    """Resolve stored Linux/Windows/relative Parquet paths under ``base_parquet_root``."""
    base_root = Path(base_parquet_root)
    if raw_parquet_path and str(raw_parquet_path).strip():
        norm = str(raw_parquet_path).strip().replace("\\", "/")
        rel_str: Optional[str] = None
        if "/parquet/" in norm:
            rel_str = norm.split("/parquet/", 1)[1].lstrip("/")
        elif norm.startswith("parquet/"):
            rel_str = norm[len("parquet/") :].lstrip("/")
        elif "exchange=" in norm:
            rel_str = norm[norm.index("exchange=") :]
        elif not norm.startswith("/") and not re.match(r"^[A-Za-z]:/", norm):
            stripped = norm
            while stripped.startswith("./"):
                stripped = stripped[2:]
            rel_str = stripped
        else:
            literal = Path(str(raw_parquet_path).strip())
            try:
                literal_res = literal.resolve()
                base_res = base_root.resolve()
                if literal_res.is_relative_to(base_res):
                    return literal_res
            except OSError:
                pass

        if rel_str:
            parts = [p for p in PurePosixPath(rel_str).parts if p not in ("", ".")]
            if parts and all(p != ".." for p in parts):
                return base_root.joinpath(*parts)

    parsed = date.fromisoformat(expiry_date)
    return (
        base_root
        / f"exchange={_sanitize_ntfs_component(exchange)}"
        / f"asset_class={_sanitize_ntfs_component(asset_class)}"
        / f"underlying={_sanitize_ntfs_component(root_name)}"
        / f"year={parsed.year:04d}"
        / f"expiry={parsed.isoformat()}.parquet"
    )


def _infer_partition_metadata(parquet_path: Path, first_symbol: Optional[str] = None) -> tuple[str, str, str, Optional[str]]:
    """Extract ``(exchange, asset_class, underlying, expiry_date)`` from Hive components."""
    exchange: Optional[str] = None
    asset_class: Optional[str] = None
    underlying: Optional[str] = None
    expiry_date: Optional[str] = None

    for part in parquet_path.parts:
        if part.startswith("exchange="):
            exchange = part.split("=", 1)[1].upper()
        elif part.startswith("asset_class="):
            asset_class = part.split("=", 1)[1].upper()
        elif part.startswith("underlying="):
            underlying = part.split("=", 1)[1].upper()
        elif part.startswith("expiry="):
            raw_exp = part.split("=", 1)[1]
            if raw_exp.endswith(".parquet"):
                raw_exp = raw_exp[:-8]
            expiry_date = raw_exp

    if not exchange and first_symbol and ":" in first_symbol:
        exchange = first_symbol.split(":", 1)[0].upper()

    if not underlying and first_symbol:
        body = first_symbol.split(":", 1)[1] if ":" in first_symbol else first_symbol
        m = re.match(r"^([A-Z0-9&_-]+?)\d", body.upper())
        if m:
            underlying = m.group(1)

    if not asset_class:
        if exchange == "MCX":
            asset_class = "COMMODITY"
        elif underlying and underlying in _INDEX_AND_MCX_ROOTS:
            asset_class = "INDEX"
        else:
            asset_class = "STOCK"

    return (exchange or "NSE"), asset_class, (underlying or "UNKNOWN"), expiry_date


def _infer_state_and_staging_dirs(
    db_path: Path,
    parquet_root: Path,
    staging_dir: Optional[Path] = None,
) -> tuple[Path, Optional[Path]]:
    state_dir = Path(db_path).resolve().parent
    if staging_dir is not None:
        return state_dir, Path(staging_dir)
    if state_dir.name == "state":
        return state_dir, state_dir.parent / "staging"
    pq_parent = Path(parquet_root).resolve().parent
    if Path(parquet_root).resolve().name == "parquet":
        return state_dir, pq_parent / "staging"
    return state_dir, None


def _select_sample(items: list[dict[str, Any]], sample: Optional[int]) -> list[dict[str, Any]]:
    if sample is None:
        return items
    if sample <= 0:
        raise ValueError(f"--sample must be positive, got {sample}")
    if len(items) <= sample:
        return items
    if sample == 1:
        return [items[0]]
    # Deterministic evenly spaced selection across filtered expiries.
    step = (len(items) - 1) / float(sample - 1)
    chosen_indices = [round(i * step) for i in range(sample)]
    seen: set[int] = set()
    selected: list[dict[str, Any]] = []
    for idx in chosen_indices:
        while idx in seen and idx + 1 < len(items):
            idx += 1
        seen.add(idx)
        selected.append(items[idx])
    return selected


def _check_nse_bse_opt_null_greeks(parquet_file: pq.ParquetFile) -> bool:
    """Return True if an NSE/BSE expiry containing OPT contracts has 100% null Greeks."""
    meta = parquet_file.metadata
    schema = parquet_file.schema_arrow
    greek_indices = [schema.get_field_index(col) for col in _GREEK_COLS]

    all_stats_available = True
    all_greeks_null_everywhere = True
    total_rg_rows = 0

    for rg_idx in range(meta.num_row_groups):
        rg = meta.row_group(rg_idx)
        rg_rows = int(rg.num_rows)
        total_rg_rows += rg_rows
        if rg_rows == 0:
            continue
        for col_idx in greek_indices:
            col_meta = rg.column(col_idx)
            stats = col_meta.statistics if col_meta.is_stats_set else None
            if stats is None or not stats.has_null_count:
                all_stats_available = False
                break
            if int(stats.null_count) < rg_rows:
                all_greeks_null_everywhere = False
        if not all_stats_available:
            break

    if all_stats_available and total_rg_rows > 0 and all_greeks_null_everywhere:
        return True

    if all_stats_available and not all_greeks_null_everywhere:
        # Check specifically that OPT rows (not solely FUT) have at least one non-null Greek.
        inst_idx = schema.get_field_index("instrument_type")
        inst_meta = meta.row_group(0).column(inst_idx) if meta.num_row_groups > 0 else None
        if inst_meta is not None and meta.num_row_groups == 1 and inst_meta.is_stats_set and inst_meta.statistics.has_min_max:
            if str(inst_meta.statistics.min) == "OPT" and str(inst_meta.statistics.max) == "OPT":
                return False

    opt_row_count = 0
    opt_non_null_greeks = 0
    cols = ["instrument_type", *_GREEK_COLS]
    for batch in parquet_file.iter_batches(batch_size=65_536, columns=cols, use_threads=False):
        if batch.num_rows == 0:
            continue
        is_opt = pc.equal(batch["instrument_type"], "OPT")
        opt_cnt = int(pc.sum(is_opt.cast(pa.int64())).as_py() or 0)
        if opt_cnt == 0:
            continue
        opt_row_count += opt_cnt
        for col_name in _GREEK_COLS:
            non_null_opt = pc.and_(is_opt, pc.is_valid(batch[col_name]))
            cnt = int(pc.sum(non_null_opt.cast(pa.int64())).as_py() or 0)
            if cnt > 0:
                opt_non_null_greeks += cnt
                return False

    return opt_row_count > 0 and opt_non_null_greeks == 0


def _read_distinct_contracts_streaming(parquet_file: pq.ParquetFile) -> set[str]:
    """Read unique ``contract_symbol`` values in bounded batches without loading full file."""
    contracts: set[str] = set()
    for batch in parquet_file.iter_batches(
        batch_size=65_536,
        columns=["contract_symbol"],
        use_threads=False,
    ):
        if batch.num_rows == 0:
            continue
        uniq = pc.unique(batch["contract_symbol"]).to_pylist()
        contracts.update(str(v) for v in uniq if v is not None)
    return contracts


def _collect_backup_health(backups_dir: Path, warnings: list[dict[str, Any]]) -> dict[str, Any]:
    info: dict[str, Any] = {
        "backups_dir": str(backups_dir),
        "exists": backups_dir.is_dir(),
        "count": 0,
        "latest_file": None,
        "latest_size_bytes": None,
        "latest_mtime_ist": None,
        "zero_byte_backups": [],
    }
    if not backups_dir.is_dir():
        return info

    files = sorted(
        (p for p in backups_dir.iterdir() if p.is_file() and p.name.endswith(".gz")),
        key=lambda p: (p.stat().st_mtime, p.name),
        reverse=True,
    )
    info["count"] = len(files)
    zero_files: list[str] = []
    for f in files:
        if f.stat().st_size == 0:
            zero_files.append(f.name)
            warnings.append(
                {
                    "code": "EMPTY_BACKUP_FILE",
                    "message": f"Backup file has 0 bytes: {f.name}",
                    "path": str(f),
                }
            )
    info["zero_byte_backups"] = zero_files

    if files:
        latest = files[0]
        st = latest.stat()
        info["latest_file"] = latest.name
        info["latest_size_bytes"] = int(st.st_size)
        info["latest_mtime_ist"] = datetime.fromtimestamp(st.st_mtime, tz=IST_TIMEZONE).isoformat()
    return info


def _collect_rate_limit_history(conn: sqlite3.Connection, tables: set[str]) -> dict[str, Any]:
    table_name = "rate_limit_daily" if "rate_limit_daily" in tables else ("daily_metrics" if "daily_metrics" in tables else None)
    result: dict[str, Any] = {
        "table": table_name,
        "recent_days": [],
        "total_recent_requests": 0,
        "total_recent_rate_limit_hits": 0,
    }
    if table_name is None:
        return result

    rows = conn.execute(
        f"SELECT * FROM {table_name} ORDER BY 1 DESC LIMIT 14"
    ).fetchall()
    days: list[dict[str, Any]] = []
    total_req = 0
    total_hits = 0
    for r in rows:
        keys = set(r.keys())
        ist_date = str(r["ist_date"] if "ist_date" in keys else r[0])
        reqs = int(r["request_count"] if "request_count" in keys else r[1])
        hits = int(r["rate_limit_hits"] if "rate_limit_hits" in keys else (r[2] if len(r) > 2 else 0))
        days.append(
            {
                "ist_date": ist_date,
                "request_count": reqs,
                "rate_limit_hits": hits,
            }
        )
        total_req += reqs
        total_hits += hits

    result["recent_days"] = days
    result["total_recent_requests"] = total_req
    result["total_recent_rate_limit_hits"] = total_hits
    return result


def _collect_missing_log_summary(missing_log_path: Path) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "path": str(missing_log_path),
        "exists": missing_log_path.is_file(),
        "total_entries": 0,
        "by_status": {},
        "by_exchange_status": {},
    }
    if not missing_log_path.is_file():
        return summary

    by_status: dict[str, int] = defaultdict(int)
    by_ex_status: dict[str, int] = defaultdict(int)
    total = 0

    with missing_log_path.open("r", encoding="utf-8", errors="replace", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            total += 1
            status = (row.get("status") or "UNKNOWN").strip().upper()
            exchange = (row.get("exchange") or "UNKNOWN").strip().upper()
            by_status[status] += 1
            by_ex_status[f"{exchange}:{status}"] += 1

    summary["total_entries"] = total
    summary["by_status"] = dict(sorted(by_status.items()))
    summary["by_exchange_status"] = dict(sorted(by_ex_status.items()))
    return summary


def _expiry_gap_threshold_days(
    root_name: str,
    priority_tier: int,
    series_name: str,
    curr_dt: date,
) -> int:
    """Return expected expiry spacing threshold (14d for weekly index options, 40d for monthly/FUT)."""
    is_index_opt = series_name == "options" and priority_tier in (
        int(PriorityTier.NSE_INDEX),
        int(PriorityTier.BSE_INDEX),
    )
    if not is_index_opt:
        return _DEFAULT_MONTHLY_GAP_DAYS

    root_upper = root_name.strip().upper()
    if root_upper in _ALWAYS_MONTHLY_INDEX_ROOTS:
        return _DEFAULT_MONTHLY_GAP_DAYS
    if root_upper in _MONTHLY_AFTER_NOV2024_INDEX_ROOTS and curr_dt >= _WEEKLY_DISCONTINUED_DATE:
        return _DEFAULT_MONTHLY_GAP_DAYS
    return _TIER1_WEEKLY_GAP_DAYS


def _nse_bse_regular_close_mod(ist_day: str) -> int:
    """Return inclusive NSE/BSE regular F&O close minute-of-day across CAS eras & known extensions."""
    ext = _EXTENDED_CLOSE_MODS.get(ist_day)
    if ext is not None:
        return ext
    if ist_day < _CAS_AUG_2026_DATE:
        return 15 * 60 + 29
    if ist_day < _CAS_DEC_2026_DATE:
        return 15 * 60 + 39
    return 15 * 60 + 44


def detect_expiry_gaps_by_instrument(
    db_path: Path,
    *,
    exchanges: Optional[Sequence[str]] = None,
    underlyings: Optional[Sequence[str]] = None,
    tiers: Optional[Sequence[int]] = None,
) -> list[dict[str, Any]]:
    """Independently detect chronological expiry gaps on ``futures`` and ``options`` series."""
    ex_filter = {str(x).strip().upper() for x in exchanges} if exchanges else None
    root_filter = {str(x).strip().upper() for x in underlyings} if underlyings else None
    tier_filter = {int(t) for t in tiers} if tiers else None

    conn = _open_readonly_sqlite(db_path)
    try:
        rows = conn.execute(
            """
            SELECT u.underlying_id, u.exchange, u.asset_class, u.root_name, u.priority_tier,
                   e.expiry_id, e.expiry_date, e.has_futures, e.has_options, e.status
            FROM expiries e
            JOIN underlyings u ON e.underlying_id = u.underlying_id
            ORDER BY u.priority_tier ASC, u.underlying_id ASC, e.expiry_date ASC
            """
        ).fetchall()
    finally:
        conn.close()

    series_dates: dict[tuple[int, str], dict[str, Any]] = {}
    for row in rows:
        if ex_filter is not None and str(row["exchange"]).upper() not in ex_filter:
            continue
        if root_filter is not None and str(row["root_name"]).upper() not in root_filter:
            continue
        if tier_filter is not None and int(row["priority_tier"]) not in tier_filter:
            continue
        uid = int(row["underlying_id"])
        exp_date_str = str(row["expiry_date"])
        try:
            exp_dt = date.fromisoformat(exp_date_str)
        except ValueError:
            continue

        for series_name, flag_col in (("futures", "has_futures"), ("options", "has_options")):
            if int(row[flag_col]) != 1:
                continue
            key = (uid, series_name)
            entry = series_dates.setdefault(
                key,
                {
                    "underlying_id": uid,
                    "exchange": str(row["exchange"]),
                    "asset_class": str(row["asset_class"]),
                    "root_name": str(row["root_name"]),
                    "priority_tier": int(row["priority_tier"]),
                    "dates": [],
                },
            )
            entry["dates"].append((exp_dt, exp_date_str))

    gaps: list[dict[str, Any]] = []
    for (_, series_name), entry in series_dates.items():
        unique_dates = sorted({dt: s for dt, s in entry["dates"]}.items(), key=lambda x: x[0])
        if len(unique_dates) < 2:
            continue

        for idx in range(1, len(unique_dates)):
            prev_dt, prev_s = unique_dates[idx - 1]
            curr_dt, curr_s = unique_dates[idx]
            threshold = _expiry_gap_threshold_days(
                entry["root_name"],
                entry["priority_tier"],
                series_name,
                curr_dt,
            )
            gap_days = (curr_dt - prev_dt).days
            if gap_days > threshold:
                gaps.append(
                    {
                        "underlying_id": entry["underlying_id"],
                        "exchange": entry["exchange"],
                        "asset_class": entry["asset_class"],
                        "root_name": entry["root_name"],
                        "priority_tier": entry["priority_tier"],
                        "instrument_series": series_name,
                        "prev_expiry": prev_s,
                        "next_expiry": curr_s,
                        "gap_days": gap_days,
                        "threshold_days": threshold,
                    }
                )
    return gaps


def _verify_one_parquet_entry(
    exp_row: dict[str, Any],
    target_path: Path,
    *,
    is_offloaded: bool,
    verify_checksums: bool,
    verify_sha256: bool,
    done_count: int,
    done_rows: int,
    zero_done_count: int,
    non_terminal_count: int,
    done_symbols: set[str],
    has_opt_done: bool,
    expect_opt_greeks: bool = True,
    errors: list[dict[str, Any]],
    warnings: list[dict[str, Any]],
) -> tuple[bool, bool]:
    """Verify one Parquet file against SQLite metadata. Returns ``(crc_checked, sha_checked)``."""
    expiry_id = int(exp_row["expiry_id"])
    exchange = str(exp_row["exchange"])
    root_name = str(exp_row["root_name"])
    expiry_date = str(exp_row["expiry_date"])

    def _err(code: str, msg: str) -> None:
        errors.append(
            {
                "code": code,
                "expiry_id": expiry_id,
                "exchange": exchange,
                "root_name": root_name,
                "expiry_date": expiry_date,
                "path": str(target_path),
                "message": msg,
            }
        )

    if non_terminal_count > 0:
        _err(
            "NON_TERMINAL_CONTRACT_IN_FINALIZED_EXPIRY",
            f"Expiry has {non_terminal_count} non-terminal (PENDING/IN_PROGRESS/FAILED) contract(s)",
        )
    if zero_done_count > 0:
        _err("DONE_ZERO_ROWS", f"Expiry has {zero_done_count} DONE contract(s) with row_count <= 0")
    if done_rows != int(exp_row["total_rows"]):
        _err(
            "DB_ROW_PARITY_MISMATCH",
            f"SUM(DONE contracts.row_count)={done_rows} != expiries.total_rows={exp_row['total_rows']}",
        )

    if not target_path.is_file():
        code = "MISSING_OFFLOADED_PARQUET" if is_offloaded else "MISSING_LOCAL_PARQUET"
        _err(code, f"Parquet file does not exist at {target_path}")
        return False, False

    actual_size = int(target_path.stat().st_size)
    expected_size = int(exp_row["file_size_bytes"])
    if actual_size != expected_size:
        _err("FILE_SIZE_MISMATCH", f"Disk size {actual_size} != DB file_size_bytes {expected_size}")

    crc_checked = False
    sha_checked = False
    pf: Optional[pq.ParquetFile] = None

    try:
        pf = pq.ParquetFile(str(target_path), page_checksum_verification=bool(verify_checksums), pre_buffer=False)
        if not pf.schema_arrow.equals(PARQUET_SCHEMA):
            _err("SCHEMA_MISMATCH", f"Parquet schema differs from PARQUET_SCHEMA in {target_path}")
            return False, False
        ts_field = pf.schema_arrow.field("timestamp")
        if not ts_field.type.equals(TS_ARROW_TYPE):
            _err("TIMESTAMP_TZ_MISMATCH", f"timestamp type {ts_field.type!r} != {TS_ARROW_TYPE!r}")

        meta_rows = int(pf.metadata.num_rows)
        if meta_rows != int(exp_row["total_rows"]) or meta_rows != done_rows:
            _err(
                "PARQUET_ROW_COUNT_MISMATCH",
                f"Parquet rows={meta_rows}, expiry.total_rows={exp_row['total_rows']}, DONE sum={done_rows}",
            )

        if verify_checksums:
            crc_checked = True
            stream_info = verify_parquet_streaming(
                target_path,
                expected_rows=int(exp_row["total_rows"]),
                expected_contracts=done_symbols if done_count > 0 else None,
            )
            if verify_sha256:
                sha_checked = True
                expected_sha = (exp_row["sha256"] or "").strip().lower()
                if not expected_sha or str(stream_info["sha256"]).lower() != expected_sha:
                    _err(
                        "SHA256_MISMATCH",
                        f"Computed sha256 {stream_info['sha256']} != DB {expected_sha or '<none>'}",
                    )
        else:
            if done_count > 0:
                observed_contracts = _read_distinct_contracts_streaming(pf)
                if observed_contracts != done_symbols:
                    missing = sorted(done_symbols - observed_contracts)
                    extra = sorted(observed_contracts - done_symbols)
                    _err(
                        "CONTRACT_SET_MISMATCH",
                        f"Distinct contracts mismatch (missing={missing[:5]}, extra={extra[:5]})",
                    )
            if verify_sha256:
                sha_checked = True
                computed_sha = _compute_file_sha256(target_path)
                expected_sha = (exp_row["sha256"] or "").strip().lower()
                if not expected_sha or computed_sha.lower() != expected_sha:
                    _err("SHA256_MISMATCH", f"Computed sha256 {computed_sha} != DB {expected_sha or '<none>'}")

        if expect_opt_greeks and exchange in ("NSE", "BSE") and has_opt_done:
            if _check_nse_bse_opt_null_greeks(pf):
                warnings.append(
                    {
                        "code": "NULL_GREEKS_NSE_BSE_OPT",
                        "expiry_id": expiry_id,
                        "exchange": exchange,
                        "root_name": root_name,
                        "expiry_date": expiry_date,
                        "message": f"100% null Greeks across NSE/BSE OPT contracts in {target_path.name}",
                    }
                )
    except Exception as exc:
        _err("PARQUET_CORRUPT_OR_INVALID", str(exc))
    finally:
        if pf is not None:
            pf.close()
        pa.default_memory_pool().release_unused()

    return crc_checked, sha_checked


def audit_db_vs_parquet(
    db_path: Path,
    parquet_root: Path,
    verify_checksums: bool = True,
    verify_sha256: bool = True,
    *,
    offload_dir: Optional[Path] = None,
    staging_dir: Optional[Path] = None,
    sample: Optional[int] = None,
    exchanges: Optional[Sequence[str]] = None,
    underlyings: Optional[Sequence[str]] = None,
    tiers: Optional[Sequence[int]] = None,
    today_ist: Optional[date] = None,
    progress_interval_sec: float = 0.0,
    _scoped_files_out: Optional[list[Path]] = None,
) -> dict[str, Any]:
    """Perform a strictly read-only SQLite vs Parquet completeness, parity, and ops audit."""
    configure_arrow_runtime()
    db_path = Path(db_path)
    parquet_root = Path(parquet_root)
    offload_root = Path(offload_dir) if offload_dir is not None else None
    state_dir, resolved_staging = _infer_state_and_staging_dirs(db_path, parquet_root, staging_dir)
    ref_today = today_ist if today_ist is not None else _now_ist_date()

    ex_filter = {str(x).strip().upper() for x in exchanges} if exchanges else None
    root_filter = {str(x).strip().upper() for x in underlyings} if underlyings else None
    tier_filter = {int(t) for t in tiers} if tiers else None

    errors: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []

    conn = _open_readonly_sqlite(db_path)
    try:
        tables = _get_table_names(conn)

        exp_rows_raw = conn.execute(
            """
            SELECT e.*, u.exchange, u.asset_class, u.root_name, u.api_symbol, u.priority_tier
            FROM expiries e
            JOIN underlyings u ON e.underlying_id = u.underlying_id
            ORDER BY u.priority_tier ASC, e.expiry_date ASC, e.expiry_id ASC
            """
        ).fetchall()
        all_expiries = [dict(r) for r in exp_rows_raw]

        underlyings_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT underlying_id, exchange, asset_class, root_name, api_symbol, priority_tier FROM underlyings"
            ).fetchall()
        ]

        contract_stats_rows = conn.execute(
            """
            SELECT expiry_id,
                   SUM(CASE WHEN status = 'DONE' THEN 1 ELSE 0 END) AS done_cnt,
                   COALESCE(SUM(CASE WHEN status = 'DONE' THEN row_count ELSE 0 END), 0) AS done_rows,
                   SUM(CASE WHEN status = 'DONE' AND row_count <= 0 THEN 1 ELSE 0 END) AS zero_done_cnt,
                   SUM(CASE WHEN status IN ('PENDING', 'IN_PROGRESS', 'FAILED') THEN 1 ELSE 0 END) AS non_terminal_cnt,
                   SUM(CASE WHEN status = 'IN_PROGRESS' THEN 1 ELSE 0 END) AS in_progress_cnt,
                   SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed_cnt,
                   SUM(CASE WHEN status = 'DONE' AND instrument_type = 'OPT' THEN 1 ELSE 0 END) AS opt_done_cnt,
                   SUM(CASE WHEN status = 'DONE' AND instrument_type = 'OPT' AND right = 'CE' THEN 1 ELSE 0 END) AS ce_done_cnt,
                   SUM(CASE WHEN status = 'DONE' AND instrument_type = 'OPT' AND right = 'PE' THEN 1 ELSE 0 END) AS pe_done_cnt
            FROM contracts
            GROUP BY expiry_id
            """
        ).fetchall()
        contract_stats_map = {int(r["expiry_id"]): dict(r) for r in contract_stats_rows}

        global_contracts_by_status = {
            str(r["status"]): int(r["cnt"])
            for r in conn.execute("SELECT status, COUNT(*) AS cnt FROM contracts GROUP BY status ORDER BY status").fetchall()
        }

        stock_greeks_enabled = True
        if "pipeline_meta" in tables:
            meta_row = conn.execute(
                "SELECT meta_value FROM pipeline_meta WHERE meta_key = 'include_greeks_stocks'"
            ).fetchone()
            if meta_row is not None and str(meta_row["meta_value"]).strip().lower() == "false":
                stock_greeks_enabled = False

        rate_limits = _collect_rate_limit_history(conn, tables)

        def _matches_filter(row: dict[str, Any]) -> bool:
            if ex_filter is not None and str(row["exchange"]).upper() not in ex_filter:
                return False
            if root_filter is not None and str(row["root_name"]).upper() not in root_filter:
                return False
            if tier_filter is not None and int(row["priority_tier"]) not in tier_filter:
                return False
            return True

        filtered_expiries = [r for r in all_expiries if _matches_filter(r)]
        filtered_ids = {int(r["expiry_id"]) for r in filtered_expiries}

        # Track ALL FINALIZED and OFFLOADED local paths before sampling so --sample never creates false orphans.
        tracked_finalized_paths: set[Path] = set()
        tracked_offloaded_paths: set[Path] = set()
        expiry_status_by_id: dict[int, str] = {}

        for row in all_expiries:
            eid = int(row["expiry_id"])
            status = str(row["status"])
            expiry_status_by_id[eid] = status
            if status in (ExpiryStatus.FINALIZED.value, ExpiryStatus.OFFLOADED.value):
                resolved_local = _resolve_parquet_path(
                    row.get("parquet_path"),
                    parquet_root,
                    exchange=str(row["exchange"]),
                    asset_class=str(row["asset_class"]),
                    root_name=str(row["root_name"]),
                    expiry_date=str(row["expiry_date"]),
                ).resolve()
                if status == ExpiryStatus.FINALIZED.value:
                    tracked_finalized_paths.add(resolved_local)
                else:
                    tracked_offloaded_paths.add(resolved_local)

        finalized_filtered = [r for r in filtered_expiries if r["status"] == ExpiryStatus.FINALIZED.value]
        offloaded_filtered = [r for r in filtered_expiries if r["status"] == ExpiryStatus.OFFLOADED.value]

        audited_finalized = _select_sample(finalized_filtered, sample)
        audited_offloaded = _select_sample(offloaded_filtered, sample) if offload_root is not None else []

        target_expiry_ids = {int(r["expiry_id"]) for r in audited_finalized} | {
            int(r["expiry_id"]) for r in audited_offloaded
        }

        done_symbols_by_expiry: dict[int, set[str]] = defaultdict(set)
        if target_expiry_ids:
            id_list = sorted(target_expiry_ids)
            for chunk_start in range(0, len(id_list), 500):
                chunk_ids = id_list[chunk_start : chunk_start + 500]
                placeholders = ",".join("?" for _ in chunk_ids)
                sym_rows = conn.execute(
                    f"SELECT expiry_id, contract_symbol FROM contracts WHERE status = 'DONE' AND expiry_id IN ({placeholders})",
                    chunk_ids,
                ).fetchall()
                for sr in sym_rows:
                    done_symbols_by_expiry[int(sr["expiry_id"])].add(str(sr["contract_symbol"]))

        # Check date floor/future bounds and Put/Call asymmetry across filtered archived expiries.
        for row in [*finalized_filtered, *offloaded_filtered]:
            eid = int(row["expiry_id"])
            ex_str = str(row["exchange"]).upper()
            exp_date_str = str(row["expiry_date"])
            try:
                exp_dt = date.fromisoformat(exp_date_str)
                floor_dt = exchange_floor_date(ex_str)
                if exp_dt < floor_dt:
                    errors.append(
                        {
                            "code": "EXPIRY_BEFORE_EXCHANGE_FLOOR",
                            "expiry_id": eid,
                            "exchange": ex_str,
                            "root_name": str(row["root_name"]),
                            "expiry_date": exp_date_str,
                            "message": f"Expiry {exp_date_str} precedes {ex_str} floor {floor_dt.isoformat()}",
                        }
                    )
                if exp_dt >= ref_today:
                    errors.append(
                        {
                            "code": "ACTIVE_OR_FUTURE_EXPIRY_IN_ARCHIVE",
                            "expiry_id": eid,
                            "exchange": ex_str,
                            "root_name": str(row["root_name"]),
                            "expiry_date": exp_date_str,
                            "message": f"Expiry {exp_date_str} >= today IST ({ref_today.isoformat()})",
                        }
                    )
            except ValueError as exc:
                errors.append(
                    {
                        "code": "INVALID_EXPIRY_DATE",
                        "expiry_id": eid,
                        "exchange": ex_str,
                        "root_name": str(row["root_name"]),
                        "expiry_date": exp_date_str,
                        "message": str(exc),
                    }
                )

            cstats = contract_stats_map.get(eid, {})
            ce_cnt = int(cstats.get("ce_done_cnt") or 0)
            pe_cnt = int(cstats.get("pe_done_cnt") or 0)
            if (int(row["has_options"]) == 1 or int(cstats.get("opt_done_cnt") or 0) > 0) and (
                (ce_cnt > 0 and pe_cnt == 0) or (pe_cnt > 0 and ce_cnt == 0)
            ):
                missing_leg = "PE" if ce_cnt > 0 else "CE"
                warnings.append(
                    {
                        "code": "PUT_CALL_ASYMMETRY",
                        "expiry_id": eid,
                        "exchange": ex_str,
                        "root_name": str(row["root_name"]),
                        "expiry_date": exp_date_str,
                        "message": f"Options expiry has {ce_cnt} CE / {pe_cnt} PE (missing {missing_leg} leg)",
                    }
                )

        # Tier-1 index consecutive expiry gap warning (weekly 14d vs monthly 40d threshold).
        tier1_dates_by_uid: dict[int, dict[str, Any]] = {}
        for row in filtered_expiries:
            if int(row["priority_tier"]) != int(PriorityTier.NSE_INDEX):
                continue
            uid = int(row["underlying_id"])
            entry = tier1_dates_by_uid.setdefault(
                uid,
                {
                    "exchange": str(row["exchange"]),
                    "root_name": str(row["root_name"]),
                    "priority_tier": int(row["priority_tier"]),
                    "rows": [],
                },
            )
            entry["rows"].append(row)

        for uid, entry in tier1_dates_by_uid.items():
            uid_rows = entry["rows"]
            has_any_opt = any(int(r["has_options"]) == 1 for r in uid_rows)
            has_any_fut = any(int(r["has_futures"]) == 1 for r in uid_rows)
            series_name = "options" if (has_any_opt or not has_any_fut) else "futures"
            target_rows = [r for r in uid_rows if int(r["has_options"]) == 1] if has_any_opt else uid_rows
            unique_dts = sorted({date.fromisoformat(str(r["expiry_date"])) for r in target_rows})
            for i in range(1, len(unique_dts)):
                threshold = _expiry_gap_threshold_days(
                    entry["root_name"],
                    entry["priority_tier"],
                    series_name,
                    unique_dts[i],
                )
                gap = (unique_dts[i] - unique_dts[i - 1]).days
                if gap > threshold:
                    warnings.append(
                        {
                            "code": "TIER1_EXPIRY_GAP_GT_14D",
                            "underlying_id": uid,
                            "exchange": entry["exchange"],
                            "root_name": entry["root_name"],
                            "prev_expiry": unique_dts[i - 1].isoformat(),
                            "next_expiry": unique_dts[i].isoformat(),
                            "gap_days": gap,
                            "threshold_days": threshold,
                            "message": (
                                f"Suspicious {gap}-day gap (>{threshold}d) on Tier-1 {entry['root_name']} "
                                f"between {unique_dts[i - 1].isoformat()} and {unique_dts[i].isoformat()}"
                            ),
                        }
                    )

        verified_crc_count = 0
        verified_sha_count = 0
        expected_total_bytes = sum(int(r.get("file_size_bytes") or 0) for r in audited_finalized) + sum(
            int(r.get("file_size_bytes") or 0) for r in audited_offloaded
        )
        integrity_prog = _AuditProgress(
            "pass=1/3(integrity)" if (verify_checksums or verify_sha256) else "pass=1/3(metadata)",
            len(audited_finalized) + len(audited_offloaded),
            total_bytes=expected_total_bytes,
            interval_sec=progress_interval_sec,
        )

        for row in audited_finalized:
            eid = int(row["expiry_id"])
            cstats = contract_stats_map.get(eid, {})
            if not row.get("parquet_path") or not str(row["parquet_path"]).strip():
                errors.append(
                    {
                        "code": "MISSING_PARQUET_PATH",
                        "expiry_id": eid,
                        "exchange": str(row["exchange"]),
                        "root_name": str(row["root_name"]),
                        "expiry_date": str(row["expiry_date"]),
                        "message": "FINALIZED expiry has empty parquet_path in SQLite",
                    }
                )
                integrity_prog.update(files_inc=1, bytes_inc=int(row.get("file_size_bytes") or 0))
                continue
            target_path = _resolve_parquet_path(
                row.get("parquet_path"),
                parquet_root,
                exchange=str(row["exchange"]),
                asset_class=str(row["asset_class"]),
                root_name=str(row["root_name"]),
                expiry_date=str(row["expiry_date"]),
            )
            if _scoped_files_out is not None and target_path.is_file():
                _scoped_files_out.append(target_path)
            crc_ok, sha_ok = _verify_one_parquet_entry(
                row,
                target_path,
                is_offloaded=False,
                verify_checksums=verify_checksums,
                verify_sha256=verify_sha256,
                done_count=int(cstats.get("done_cnt") or 0),
                done_rows=int(cstats.get("done_rows") or 0),
                zero_done_count=int(cstats.get("zero_done_cnt") or 0),
                non_terminal_count=int(cstats.get("non_terminal_cnt") or 0),
                done_symbols=done_symbols_by_expiry.get(eid, set()),
                has_opt_done=int(cstats.get("opt_done_cnt") or 0) > 0,
                expect_opt_greeks=not (
                    str(row.get("asset_class") or "").upper() == "STOCK" and not stock_greeks_enabled
                ),
                errors=errors,
                warnings=warnings,
            )
            verified_crc_count += int(crc_ok)
            verified_sha_count += int(sha_ok)
            integrity_prog.update(files_inc=1, bytes_inc=int(row.get("file_size_bytes") or 0))

        # Verify OFFLOADED DB parity (+ files when offload_dir is provided).
        audited_offload_ids = {int(r["expiry_id"]) for r in audited_offloaded}
        for row in offloaded_filtered:
            eid = int(row["expiry_id"])
            cstats = contract_stats_map.get(eid, {})
            if offload_root is not None and eid in audited_offload_ids:
                off_path = _resolve_parquet_path(
                    row.get("parquet_path"),
                    offload_root,
                    exchange=str(row["exchange"]),
                    asset_class=str(row["asset_class"]),
                    root_name=str(row["root_name"]),
                    expiry_date=str(row["expiry_date"]),
                )
                if _scoped_files_out is not None and off_path.is_file():
                    _scoped_files_out.append(off_path)
                crc_ok, sha_ok = _verify_one_parquet_entry(
                    row,
                    off_path,
                    is_offloaded=True,
                    verify_checksums=verify_checksums,
                    verify_sha256=verify_sha256,
                    done_count=int(cstats.get("done_cnt") or 0),
                    done_rows=int(cstats.get("done_rows") or 0),
                    zero_done_count=int(cstats.get("zero_done_cnt") or 0),
                    non_terminal_count=int(cstats.get("non_terminal_cnt") or 0),
                    done_symbols=done_symbols_by_expiry.get(eid, set()),
                    has_opt_done=int(cstats.get("opt_done_cnt") or 0) > 0,
                    expect_opt_greeks=not (
                        str(row.get("asset_class") or "").upper() == "STOCK" and not stock_greeks_enabled
                    ),
                    errors=errors,
                    warnings=warnings,
                )
                verified_crc_count += int(crc_ok)
                verified_sha_count += int(sha_ok)
                integrity_prog.update(files_inc=1, bytes_inc=int(row.get("file_size_bytes") or 0))
            else:
                if int(cstats.get("non_terminal_cnt") or 0) > 0:
                    errors.append(
                        {
                            "code": "NON_TERMINAL_CONTRACT_IN_OFFLOADED_EXPIRY",
                            "expiry_id": eid,
                            "exchange": str(row["exchange"]),
                            "root_name": str(row["root_name"]),
                            "expiry_date": str(row["expiry_date"]),
                            "message": f"Offloaded expiry has {cstats['non_terminal_cnt']} non-terminal contract(s)",
                        }
                    )
                if int(cstats.get("zero_done_cnt") or 0) > 0:
                    errors.append(
                        {
                            "code": "DONE_ZERO_ROWS",
                            "expiry_id": eid,
                            "exchange": str(row["exchange"]),
                            "root_name": str(row["root_name"]),
                            "expiry_date": str(row["expiry_date"]),
                            "message": "Offloaded expiry has DONE contract(s) with row_count <= 0",
                        }
                    )
                if int(cstats.get("done_rows") or 0) != int(row["total_rows"]):
                    errors.append(
                        {
                            "code": "DB_ROW_PARITY_MISMATCH",
                            "expiry_id": eid,
                            "exchange": str(row["exchange"]),
                            "root_name": str(row["root_name"]),
                            "expiry_date": str(row["expiry_date"]),
                            "message": f"SUM(DONE)={int(cstats.get('done_rows') or 0)} != expiry.total_rows={row['total_rows']}",
                        }
                    )

        # Orphan Parquet file scan under scoped parquet_root.
        orphan_files: list[str] = []
        if parquet_root.is_dir():
            if ex_filter and not root_filter and not tier_filter:
                scan_dirs = [parquet_root / f"exchange={ex}" for ex in sorted(ex_filter) if (parquet_root / f"exchange={ex}").is_dir()]
            elif not tier_filter and root_filter:
                scan_dirs = [
                    p
                    for p in parquet_root.glob("exchange=*/asset_class=*/underlying=*")
                    if p.is_dir() and p.name.split("=", 1)[1].upper() in root_filter
                ]
            else:
                scan_dirs = [parquet_root]

            for sdir in scan_dirs:
                for disk_file in sorted(sdir.rglob("*.parquet")):
                    if not disk_file.is_file():
                        continue
                    resolved_disk = disk_file.resolve()
                    if resolved_disk in tracked_finalized_paths:
                        continue
                    if resolved_disk in tracked_offloaded_paths:
                        warnings.append(
                            {
                                "code": "OFFLOADED_FILE_STILL_PRESENT_LOCALLY",
                                "path": str(disk_file),
                                "message": f"OFFLOADED expiry still has a local Parquet file: {disk_file}",
                            }
                        )
                        continue
                    orphan_files.append(str(disk_file))
                    errors.append(
                        {
                            "code": "ORPHAN_PARQUET_FILE",
                            "path": str(disk_file),
                            "message": f"Untracked orphan Parquet file on disk: {disk_file}",
                        }
                    )

        # Stale staging shard warning (read-only: never delete).
        stale_staging_dirs: list[str] = []
        if resolved_staging is not None and resolved_staging.is_dir():
            for child in sorted(resolved_staging.iterdir(), key=lambda p: p.name):
                if not child.is_dir() or not child.name.startswith("expiry_"):
                    continue
                try:
                    eid = int(child.name.split("_", 1)[1])
                except ValueError:
                    continue
                if filtered_ids and eid not in filtered_ids and (ex_filter or root_filter or tier_filter):
                    continue
                st = expiry_status_by_id.get(eid)
                if st in (ExpiryStatus.FINALIZED.value, ExpiryStatus.OFFLOADED.value, ExpiryStatus.EMPTY.value):
                    if any(child.iterdir()):
                        stale_staging_dirs.append(str(child))
                        warnings.append(
                            {
                                "code": "STALE_STAGING_SHARD",
                                "expiry_id": eid,
                                "status": st,
                                "path": str(child),
                                "message": f"Stale staging shards remain for {st} expiry_id={eid}: {child}",
                            }
                        )

        # Stuck IN_PROGRESS / FAILED contract & expiry warnings.
        stuck_in_progress_contracts = sum(int((contract_stats_map.get(eid) or {}).get("in_progress_cnt") or 0) for eid in filtered_ids)
        failed_contracts = sum(int((contract_stats_map.get(eid) or {}).get("failed_cnt") or 0) for eid in filtered_ids)
        stuck_in_progress_expiries = sum(1 for r in filtered_expiries if r["status"] == ExpiryStatus.IN_PROGRESS.value)
        failed_expiries = sum(1 for r in filtered_expiries if r["status"] == ExpiryStatus.FAILED.value)

        if stuck_in_progress_contracts > 0 or stuck_in_progress_expiries > 0:
            warnings.append(
                {
                    "code": "STUCK_IN_PROGRESS",
                    "contracts": stuck_in_progress_contracts,
                    "expiries": stuck_in_progress_expiries,
                    "message": (
                        f"Found {stuck_in_progress_contracts} IN_PROGRESS contract(s) and "
                        f"{stuck_in_progress_expiries} IN_PROGRESS expiry(s)"
                    ),
                }
            )
        if failed_contracts > 0 or failed_expiries > 0:
            warnings.append(
                {
                    "code": "FAILED_RECORDS",
                    "contracts": failed_contracts,
                    "expiries": failed_expiries,
                    "message": f"Found {failed_contracts} FAILED contract(s) and {failed_expiries} FAILED expiry(s)",
                }
            )

        # Active PAUSE file warning.
        pause_path = state_dir / "PAUSE"
        pause_active = pause_path.is_file()
        pause_reason: Optional[str] = None
        if pause_active:
            try:
                pause_reason = _sanitize_text(pause_path.read_text(encoding="utf-8", errors="replace").strip()) or "PAUSE file present"
            except OSError:
                pause_reason = "PAUSE file present (unreadable)"
            warnings.append(
                {
                    "code": "PAUSE_FILE_ACTIVE",
                    "path": str(pause_path),
                    "message": f"Active PAUSE file detected: {pause_reason}",
                }
            )

        # Compaction & breakdown summaries across filtered expiries.
        expiries_by_status: dict[str, int] = defaultdict(int)
        by_exchange: dict[str, dict[str, Any]] = {}
        by_tier: dict[str, dict[str, Any]] = {}

        def _ensure_bucket(container: dict[str, dict[str, Any]], key: str) -> dict[str, Any]:
            return container.setdefault(
                key,
                {
                    "finalized_expiries": 0,
                    "offloaded_expiries": 0,
                    "empty_expiries": 0,
                    "pending_expiries": 0,
                    "failed_expiries": 0,
                    "in_progress_expiries": 0,
                    "local_rows": 0,
                    "local_bytes": 0,
                    "offloaded_rows": 0,
                    "offloaded_bytes": 0,
                },
            )

        for ex_name in (e.value for e in Exchange):
            _ensure_bucket(by_exchange, ex_name)
        for t in PriorityTier:
            b = _ensure_bucket(by_tier, str(int(t)))
            b["tier_name"] = t.name
            b["underlyings"] = 0

        for u in underlyings_rows:
            if not _matches_filter(u):
                continue
            tb = _ensure_bucket(by_tier, str(int(u["priority_tier"])))
            tb["underlyings"] = int(tb.get("underlyings", 0)) + 1

        for row in filtered_expiries:
            status = str(row["status"])
            expiries_by_status[status] += 1
            ex_b = _ensure_bucket(by_exchange, str(row["exchange"]))
            tier_b = _ensure_bucket(by_tier, str(int(row["priority_tier"])))
            for bucket in (ex_b, tier_b):
                if status == ExpiryStatus.FINALIZED.value:
                    bucket["finalized_expiries"] += 1
                    bucket["local_rows"] += int(row["total_rows"])
                    bucket["local_bytes"] += int(row["file_size_bytes"])
                elif status == ExpiryStatus.OFFLOADED.value:
                    bucket["offloaded_expiries"] += 1
                    bucket["offloaded_rows"] += int(row["total_rows"])
                    bucket["offloaded_bytes"] += int(row["file_size_bytes"])
                elif status == ExpiryStatus.EMPTY.value:
                    bucket["empty_expiries"] += 1
                elif status == ExpiryStatus.PENDING.value:
                    bucket["pending_expiries"] += 1
                elif status == ExpiryStatus.FAILED.value:
                    bucket["failed_expiries"] += 1
                elif status == ExpiryStatus.IN_PROGRESS.value:
                    bucket["in_progress_expiries"] += 1

        for container in (by_exchange, by_tier):
            for bucket in container.values():
                tot_rows = bucket["local_rows"] + bucket["offloaded_rows"]
                tot_bytes = bucket["local_bytes"] + bucket["offloaded_bytes"]
                bucket["local_gb"] = round(bucket["local_bytes"] / (1024**3), 6)
                bucket["offloaded_gb"] = round(bucket["offloaded_bytes"] / (1024**3), 6)
                bucket["total_rows"] = tot_rows
                bucket["total_bytes"] = tot_bytes
                bucket["avg_bytes_per_row"] = round(tot_bytes / tot_rows, 4) if tot_rows > 0 else 0.0

        local_rows = sum(b["local_rows"] for b in by_exchange.values())
        local_bytes = sum(b["local_bytes"] for b in by_exchange.values())
        off_rows = sum(b["offloaded_rows"] for b in by_exchange.values())
        off_bytes = sum(b["offloaded_bytes"] for b in by_exchange.values())
        total_rows = local_rows + off_rows
        total_bytes = local_bytes + off_bytes

        backups_info = _collect_backup_health(state_dir / "backups", warnings)
        missing_log_info = _collect_missing_log_summary(state_dir / "missing_log.csv")

        return {
            "ok": len(errors) == 0,
            "db_path": str(db_path),
            "parquet_root": str(parquet_root),
            "offload_dir": str(offload_root) if offload_root is not None else None,
            "audited_finalized": len(audited_finalized),
            "audited_offloaded": len(audited_offloaded),
            "verified_checksums_count": verified_crc_count,
            "verified_sha256_count": verified_sha_count,
            "error_count": len(errors),
            "warning_count": len(warnings),
            "errors": errors,
            "warnings": warnings,
            "orphan_files": orphan_files,
            "stale_staging_dirs": stale_staging_dirs,
            "pause_active": pause_active,
            "pause_reason": pause_reason,
            "expiries_by_status": dict(sorted(expiries_by_status.items())),
            "contracts_by_status": dict(sorted(global_contracts_by_status.items())),
            "by_exchange": by_exchange,
            "by_tier": by_tier,
            "compaction": {
                "local_rows": local_rows,
                "local_bytes": local_bytes,
                "local_gb": round(local_bytes / (1024**3), 6),
                "offloaded_rows": off_rows,
                "offloaded_bytes": off_bytes,
                "offloaded_gb": round(off_bytes / (1024**3), 6),
                "total_archived_rows": total_rows,
                "total_archived_bytes": total_bytes,
                "avg_bytes_per_row": round(total_bytes / total_rows, 4) if total_rows > 0 else 0.0,
            },
            "backups": backups_info,
            "rate_limits": rate_limits,
            "missing_log": missing_log_info,
            "filters": {
                "exchanges": sorted(ex_filter) if ex_filter else None,
                "underlyings": sorted(root_filter) if root_filter else None,
                "tiers": sorted(tier_filter) if tier_filter else None,
                "sample": sample,
                "verify_checksums": verify_checksums,
                "verify_sha256": verify_sha256,
            },
        }
    finally:
        conn.close()


def _empty_day_rec(weekday: int) -> dict[str, Any]:
    return {
        "weekday": weekday,
        "total_bars": 0,
        "regular_bars": 0,
        "evening_bars": 0,
        "named_muhurat_bars": 0,
        "outside_count": 0,
        "outside_examples": [],
        "latest_outside_example": None,
        "fut_sym_counts": defaultdict(int),
    }


def _record_outside_example(
    d_rec: dict[str, Any],
    *,
    sym: str,
    ist_day: str,
    weekday: int,
    mod: int,
    file_path: Path,
) -> None:
    if (18 * 60) <= mod <= (19 * 60 + 30):
        d_rec["evening_bars"] += 1
    d_rec["outside_count"] += 1
    example = {
        "contract_symbol": sym,
        "ist_date": ist_day,
        "weekday": weekday,
        "ist_hhmm": f"{mod // 60:02d}:{mod % 60:02d}",
        "path": str(file_path),
    }
    if len(d_rec["outside_examples"]) < 4:
        d_rec["outside_examples"].append(example)
    else:
        prev_latest = d_rec["latest_outside_example"]
        if prev_latest is None or example["ist_hhmm"] >= prev_latest["ist_hhmm"]:
            d_rec["latest_outside_example"] = example


def _accumulate_session_rows_python(
    batch: pa.RecordBatch,
    *,
    file_path: Path,
    ex_eff: str,
    track_fut: bool,
    file_day_stats: dict[str, dict[str, Any]],
) -> None:
    syms = batch["contract_symbol"].to_pylist()
    insts = batch["instrument_type"].to_pylist()
    ts_ms_list = batch["timestamp"].cast(pa.int64()).to_pylist()
    for sym, inst, ms_val in zip(syms, insts, ts_ms_list):
        if ms_val is None:
            continue
        ist_day, weekday, mod = _ist_date_from_epoch_ms(int(ms_val))
        day_rec = file_day_stats.get(ist_day)
        if day_rec is None:
            day_rec = _empty_day_rec(weekday)
            file_day_stats[ist_day] = day_rec
        day_rec["total_bars"] += 1

        inst_str = str(inst)
        is_named_muhurat_day = False
        if ex_eff == "MCX":
            in_allowed = (9 * 60) <= mod <= (23 * 60 + 55)
            in_regular_clock = in_allowed
        else:
            close_mod = _nse_bse_regular_close_mod(ist_day)
            muhurat_win = _NAMED_MUHURAT_WINDOWS.get(ist_day)
            if muhurat_win is not None:
                is_named_muhurat_day = True
                in_regular_clock = False
                in_allowed = muhurat_win[0] <= mod <= muhurat_win[1]
            else:
                is_fut_preopen = (
                    inst_str == InstrumentType.FUT.value
                    and (9 * 60) <= mod <= (9 * 60 + 14)
                )
                in_regular_clock = ((9 * 60 + 15) <= mod <= close_mod) or is_fut_preopen
                in_allowed = in_regular_clock and weekday < 5

        if is_named_muhurat_day and in_allowed:
            day_rec["named_muhurat_bars"] += 1
        elif ex_eff == "MCX" and in_allowed:
            if weekday < 5:
                day_rec["regular_bars"] += 1
            else:
                _record_outside_example(
                    day_rec, sym=str(sym), ist_day=ist_day, weekday=weekday, mod=mod, file_path=file_path
                )
        elif in_regular_clock and weekday < 5:
            day_rec["regular_bars"] += 1
        else:
            _record_outside_example(
                day_rec, sym=str(sym), ist_day=ist_day, weekday=weekday, mod=mod, file_path=file_path
            )

        if track_fut and inst_str == InstrumentType.FUT.value:
            day_rec["fut_sym_counts"][str(sym)] += 1


def check_ist_sessions_and_truncation(
    parquet_root: Path,
    *,
    min_nse_bse_fut_bars: int = _DEFAULT_NSE_BSE_MIN_BARS,
    min_mcx_fut_bars: int = _DEFAULT_MCX_MIN_BARS,
    files: Optional[Sequence[Path]] = None,
    progress_interval_sec: float = 0.0,
) -> dict[str, Any]:
    """Verify IST trading session timestamps (catching ``+05:30`` shifts) and front-month FUT bar counts."""
    configure_arrow_runtime()
    root = Path(parquet_root)
    if files is not None:
        scan_files = [Path(p) for p in files if Path(p).is_file()]
    else:
        scan_files = sorted(p for p in root.rglob("*.parquet") if p.is_file()) if root.is_dir() else []

    outside_session_violations: list[dict[str, Any]] = []
    special_sessions: list[dict[str, Any]] = []
    schema_errors: list[dict[str, Any]] = []

    # (exchange, root_name, ist_day) -> dict[contract_symbol -> (expiry_date_key, fut_bar_count)]
    fut_counts: dict[tuple[str, str, str], dict[str, tuple[str, int]]] = defaultdict(dict)
    special_days_by_ex: set[tuple[str, str]] = set()
    prog = _AuditProgress("pass=2/3(sessions)", len(scan_files), interval_sec=progress_interval_sec)

    for file_path in scan_files:
        pf: Optional[pq.ParquetFile] = None
        file_rows = 0
        try:
            pf = pq.ParquetFile(str(file_path), pre_buffer=False)
            ts_field = pf.schema_arrow.field("timestamp")
            if not ts_field.type.equals(TS_ARROW_TYPE):
                schema_errors.append(
                    {
                        "code": "TIMESTAMP_TZ_MISMATCH",
                        "path": str(file_path),
                        "message": f"Expected {TS_ARROW_TYPE!r}, got {ts_field.type!r}",
                    }
                )
                continue

            exchange, asset_class, underlying, expiry_date_str = _infer_partition_metadata(file_path)
            has_path_meta = "exchange=" in str(file_path)

            # Day stats within this file: ist_day -> stats
            file_day_stats: dict[str, dict[str, Any]] = {}

            def _get_day_rec(d_idx: int) -> dict[str, Any]:
                ist_iso, wk = _ist_day_info(d_idx)
                rec = file_day_stats.get(ist_iso)
                if rec is None:
                    rec = _empty_day_rec(wk)
                    file_day_stats[ist_iso] = rec
                return rec

            for batch in pf.iter_batches(
                batch_size=65_536,
                columns=["contract_symbol", "instrument_type", "timestamp"],
                use_threads=False,
            ):
                if batch.num_rows == 0:
                    continue
                file_rows += int(batch.num_rows)

                sym_arr = batch["contract_symbol"]
                inst_arr = batch["instrument_type"]
                ts_arr = batch["timestamp"].cast(pa.int64())

                if not has_path_meta and batch.num_rows > 0:
                    first_sym = sym_arr[0].as_py()
                    exchange, asset_class, underlying, expiry_date_str = _infer_partition_metadata(
                        file_path, first_symbol=str(first_sym) if first_sym is not None else None
                    )
                    has_path_meta = True

                ex_eff_batch = exchange or "NSE"
                cls_eff_batch = asset_class or "STOCK"
                root_eff_batch = underlying or "UNKNOWN"
                track_fut = cls_eff_batch in ("INDEX", "COMMODITY") or root_eff_batch in _INDEX_AND_MCX_ROOTS

                if ts_arr.null_count > 0:
                    valid_mask = pc.is_valid(ts_arr)
                    ts_arr = pc.filter(ts_arr, valid_mask)
                    sym_arr = pc.filter(sym_arr, valid_mask)
                    inst_arr = pc.filter(inst_arr, valid_mask)
                    if len(ts_arr) == 0:
                        continue

                ist_sec = pc.add(pc.divide(ts_arr, _PA_1000_I64), _PA_19800_I64)
                if pc.any(pc.less(ist_sec, _PA_0_I64)).as_py():
                    _accumulate_session_rows_python(
                        batch,
                        file_path=file_path,
                        ex_eff=ex_eff_batch,
                        track_fut=track_fut,
                        file_day_stats=file_day_stats,
                    )
                    continue

                day_idx = pc.divide(ist_sec, _PA_86400_I64)
                vc_all = pc.value_counts(day_idx).to_pylist()
                if ex_eff_batch != "MCX" and any(int(item["values"]) in _SPECIAL_SESSION_DAY_INDICES for item in vc_all):
                    muh_mask = pc.is_in(day_idx, value_set=_PA_MUHURAT_DAYS)
                    muh_sub = pa.table({"contract_symbol": sym_arr, "instrument_type": inst_arr, "timestamp": ts_arr}).filter(muh_mask)
                    if muh_sub.num_rows > 0:
                        _accumulate_session_rows_python(
                            muh_sub,
                            file_path=file_path,
                            ex_eff=ex_eff_batch,
                            track_fut=track_fut,
                            file_day_stats=file_day_stats,
                        )
                    non_muh_mask = pc.invert(muh_mask)
                    if not pc.any(non_muh_mask).as_py():
                        continue
                    sym_arr = pc.filter(sym_arr, non_muh_mask)
                    inst_arr = pc.filter(inst_arr, non_muh_mask)
                    ist_sec = pc.filter(ist_sec, non_muh_mask)
                    day_idx = pc.filter(day_idx, non_muh_mask)
                    vc_all = pc.value_counts(day_idx).to_pylist()

                for item in vc_all:
                    _get_day_rec(int(item["values"]))["total_bars"] += int(item["counts"])

                sod = pc.subtract(ist_sec, pc.multiply(day_idx, _PA_86400_I64))
                mod = pc.divide(sod, _PA_60_I64)
                d_plus_3 = pc.add(day_idx, _PA_3_I64)
                weekday = pc.subtract(d_plus_3, pc.multiply(pc.divide(d_plus_3, _PA_7_I64), _PA_7_I64))

                if ex_eff_batch == "MCX":
                    in_clock = pc.and_(pc.greater_equal(mod, _PA_540_I64), pc.less_equal(mod, _PA_1435_I64))
                    in_allowed = pc.and_(in_clock, pc.less(weekday, _PA_5_I64))
                else:
                    close_mod = pc.if_else(
                        pc.less(day_idx, _PA_AUG_DAY_I64),
                        _PA_929_I64,
                        pc.if_else(pc.less(day_idx, _PA_DEC_DAY_I64), _PA_939_I64, _PA_944_I64),
                    )
                    is_fut_preopen = pc.and_(
                        pc.equal(inst_arr, "FUT"),
                        pc.and_(pc.greater_equal(mod, _PA_540_I64), pc.less_equal(mod, _PA_554_I64)),
                    )
                    in_clock = pc.or_(
                        pc.and_(pc.greater_equal(mod, _PA_555_I64), pc.less_equal(mod, close_mod)),
                        is_fut_preopen,
                    )
                    in_allowed = pc.and_(in_clock, pc.less(weekday, _PA_5_I64))

                bad_mask = pc.invert(in_allowed)
                if not pc.any(bad_mask).as_py():
                    for item in vc_all:
                        _get_day_rec(int(item["values"]))["regular_bars"] += int(item["counts"])
                else:
                    ok_days = pc.filter(day_idx, in_allowed)
                    if len(ok_days) > 0:
                        for item in pc.value_counts(ok_days).to_pylist():
                            _get_day_rec(int(item["values"]))["regular_bars"] += int(item["counts"])
                    bad_tbl = pa.table({"sym": sym_arr, "d": day_idx, "m": mod}).filter(bad_mask)
                    for sym_v, d_v, m_v in zip(
                        bad_tbl["sym"].to_pylist(),
                        bad_tbl["d"].to_pylist(),
                        bad_tbl["m"].to_pylist(),
                    ):
                        ist_iso, wk = _ist_day_info(int(d_v))
                        d_rec = _get_day_rec(int(d_v))
                        _record_outside_example(
                            d_rec,
                            sym=str(sym_v),
                            ist_day=ist_iso,
                            weekday=wk,
                            mod=int(m_v),
                            file_path=file_path,
                        )

                if track_fut:
                    fut_mask = pc.equal(inst_arr, "FUT")
                    if pc.any(fut_mask).as_py():
                        fut_syms = pc.filter(sym_arr, fut_mask).to_pylist()
                        fut_days = pc.filter(day_idx, fut_mask).to_pylist()
                        for (fut_sym, d_v), cnt in Counter(zip(fut_syms, fut_days)).items():
                            _get_day_rec(int(d_v))["fut_sym_counts"][str(fut_sym)] += int(cnt)

            ex_eff = exchange or "NSE"
            cls_eff = asset_class or "STOCK"
            root_eff = underlying or "UNKNOWN"
            exp_key = expiry_date_str or "9999-99-99"

            for ist_day, drec in file_day_stats.items():
                is_weekend = drec["weekday"] >= 5
                is_pure_evening_muhurat = (
                    ex_eff != "MCX"
                    and drec["regular_bars"] == 0
                    and drec["evening_bars"] >= 30
                    and drec["evening_bars"] == drec["total_bars"]
                )
                is_named_muhurat = (
                    ex_eff != "MCX"
                    and ist_day in _NAMED_MUHURAT_WINDOWS
                    and drec["named_muhurat_bars"] > 0
                    and drec["named_muhurat_bars"] == drec["total_bars"]
                )
                is_weekend_special = (
                    is_weekend
                    and drec["total_bars"] > 0
                    and ist_day not in _NAMED_MUHURAT_WINDOWS
                )

                if is_named_muhurat or is_pure_evening_muhurat or is_weekend_special:
                    special_days_by_ex.add((ex_eff, ist_day))
                    kind = (
                        "MUHURAT_SPECIAL_SESSION"
                        if is_named_muhurat
                        else ("WEEKEND_SESSION" if is_weekend_special else "MUHURAT_EVENING_SESSION")
                    )
                    special_sessions.append(
                        {
                            "exchange": ex_eff,
                            "underlying": root_eff,
                            "ist_date": ist_day,
                            "bars": drec["total_bars"],
                            "kind": kind,
                            "path": str(file_path),
                        }
                    )
                elif drec["outside_examples"]:
                    samples = list(drec["outside_examples"])
                    if drec["latest_outside_example"] is not None:
                        samples.append(drec["latest_outside_example"])
                    for sample_ex in samples:
                        outside_session_violations.append(
                            {
                                **sample_ex,
                                "exchange": ex_eff,
                                "underlying": root_eff,
                            }
                        )

                if cls_eff in ("INDEX", "COMMODITY") or root_eff in _INDEX_AND_MCX_ROOTS:
                    for fut_sym, cnt in drec["fut_sym_counts"].items():
                        fut_counts[(ex_eff, root_eff, ist_day)][fut_sym] = (exp_key, int(cnt))
        except Exception as exc:
            schema_errors.append(
                {
                    "code": "PARQUET_READ_ERROR",
                    "path": str(file_path),
                    "message": str(exc),
                }
            )
        finally:
            if pf is not None:
                pf.close()
            pa.default_memory_pool().release_unused()
            prog.update(files_inc=1, rows_inc=file_rows)

    truncated_days: list[dict[str, Any]] = []
    for (ex_eff, root_eff, ist_day), contract_map in sorted(fut_counts.items()):
        if (ex_eff, ist_day) in special_days_by_ex:
            continue
        # Select front-month futures contract: nearest expiry >= ist_day, else fallback to smallest expiry_key.
        eligible = [(sym, exp_k, cnt) for sym, (exp_k, cnt) in contract_map.items() if exp_k >= ist_day]
        candidates = eligible if eligible else [(sym, exp_k, cnt) for sym, (exp_k, cnt) in contract_map.items()]
        front_sym, front_exp, bar_count = min(candidates, key=lambda x: (x[1], -x[2], x[0]))
        min_required = min_mcx_fut_bars if ex_eff == "MCX" else min_nse_bse_fut_bars
        if bar_count < min_required:
            truncated_days.append(
                {
                    "exchange": ex_eff,
                    "underlying": root_eff,
                    "ist_date": ist_day,
                    "expiry_date": front_exp,
                    "contract_symbol": front_sym,
                    "bar_count": bar_count,
                    "min_required_bars": min_required,
                }
            )

    return {
        "files_checked": len(scan_files),
        "outside_session_count": len(outside_session_violations),
        "outside_session_violations": outside_session_violations,
        "special_session_count": len(special_sessions),
        "special_sessions": special_sessions,
        "truncated_days_count": len(truncated_days),
        "truncated_days": truncated_days,
        "schema_errors": schema_errors,
    }


def detect_ohlc_anomalies(
    parquet_root: Path,
    anomalies_csv_out: Optional[Path] = None,
    *,
    files: Optional[Sequence[Path]] = None,
    progress_interval_sec: float = 0.0,
) -> dict[str, Any]:
    """Scan Parquet files for raw OHLC/volume/OI anomalies without mutating archive files."""
    configure_arrow_runtime()
    root = Path(parquet_root)
    if files is not None:
        scan_files = [Path(p) for p in files if Path(p).is_file()]
    else:
        scan_files = sorted(p for p in root.rglob("*.parquet") if p.is_file()) if root.is_dir() else []

    anomalies_sample: list[dict[str, Any]] = []
    anomaly_count = 0
    by_type: dict[str, int] = defaultdict(int)
    read_errors: list[dict[str, Any]] = []
    total_rows_scanned = 0
    zero_f64 = pa.scalar(0.0, type=pa.float64())
    zero_i64 = pa.scalar(0, type=pa.int64())

    csv_written: Optional[str] = None
    tmp_csv: Optional[Path] = None
    out_path: Optional[Path] = None
    csv_fh = None
    csv_writer = None
    if anomalies_csv_out is not None:
        out_path = Path(anomalies_csv_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_csv = out_path.parent / f".{out_path.name}.{uuid.uuid4().hex[:8]}.tmp"
        fieldnames = (
            "path",
            "contract_symbol",
            "timestamp_ist",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "open_interest",
            "anomaly_types",
        )
        csv_fh = tmp_csv.open("w", encoding="utf-8", newline="")
        csv_writer = csv.DictWriter(csv_fh, fieldnames=fieldnames)
        csv_writer.writeheader()

    cols = ["contract_symbol", "timestamp", "open", "high", "low", "close", "volume", "open_interest"]
    prog = _AuditProgress("pass=3/3(ohlc)", len(scan_files), interval_sec=progress_interval_sec)

    try:
        for file_path in scan_files:
            pf: Optional[pq.ParquetFile] = None
            file_rows = 0
            try:
                pf = pq.ParquetFile(str(file_path), pre_buffer=False)
                for batch in pf.iter_batches(batch_size=65_536, columns=cols, use_threads=False):
                    n = int(batch.num_rows)
                    if n == 0:
                        continue
                    total_rows_scanned += n
                    file_rows += n

                    o = batch["open"]
                    h = batch["high"]
                    lo = batch["low"]
                    c = batch["close"]
                    vol = batch["volume"]
                    oi = batch["open_interest"]

                    non_finite = pc.or_kleene(
                        pc.or_kleene(pc.invert(pc.is_finite(o)), pc.invert(pc.is_finite(h))),
                        pc.or_kleene(pc.invert(pc.is_finite(lo)), pc.invert(pc.is_finite(c))),
                    )
                    non_positive = pc.or_kleene(
                        pc.or_kleene(pc.less_equal(o, zero_f64), pc.less_equal(h, zero_f64)),
                        pc.or_kleene(pc.less_equal(lo, zero_f64), pc.less_equal(c, zero_f64)),
                    )
                    high_lt_low = pc.less(h, lo)
                    open_outside = pc.or_kleene(pc.less(o, lo), pc.greater(o, h))
                    close_outside = pc.or_kleene(pc.less(c, lo), pc.greater(c, h))
                    neg_vol = pc.less(vol, zero_i64)
                    neg_oi = pc.and_(pc.is_valid(oi), pc.less(oi, zero_i64))

                    any_bad = non_finite
                    for mask in (non_positive, high_lt_low, open_outside, close_outside, neg_vol, neg_oi):
                        any_bad = pc.or_kleene(any_bad, mask)

                    bad_indices = pc.indices_nonzero(any_bad).to_pylist()
                    if not bad_indices:
                        continue

                    ts_ms_col = batch["timestamp"].cast(pa.int64())
                    for idx in bad_indices:
                        idx_int = int(idx)
                        flags: list[str] = []
                        if bool(high_lt_low[idx_int].as_py()):
                            flags.append("HIGH_LT_LOW")
                        if bool(open_outside[idx_int].as_py()):
                            flags.append("OPEN_OUTSIDE_RANGE")
                        if bool(close_outside[idx_int].as_py()):
                            flags.append("CLOSE_OUTSIDE_RANGE")
                        if bool(non_finite[idx_int].as_py()) or bool(non_positive[idx_int].as_py()):
                            flags.append("NON_POSITIVE_OR_INVALID_PRICE")
                        if bool(neg_vol[idx_int].as_py()):
                            flags.append("NEGATIVE_VOLUME")
                        if bool(neg_oi[idx_int].as_py()):
                            flags.append("NEGATIVE_OI")

                        for fl in flags:
                            by_type[fl] += 1

                        anomaly_count += 1
                        ms_val = int(ts_ms_col[idx_int].as_py())
                        ts_iso = datetime.fromtimestamp(ms_val / 1000.0, tz=IST_TIMEZONE).isoformat()
                        record = {
                            "path": str(file_path),
                            "contract_symbol": str(batch["contract_symbol"][idx_int].as_py()),
                            "timestamp_ist": ts_iso,
                            "open": batch["open"][idx_int].as_py(),
                            "high": batch["high"][idx_int].as_py(),
                            "low": batch["low"][idx_int].as_py(),
                            "close": batch["close"][idx_int].as_py(),
                            "volume": batch["volume"][idx_int].as_py(),
                            "open_interest": batch["open_interest"][idx_int].as_py(),
                            "anomaly_types": "|".join(flags),
                        }
                        if len(anomalies_sample) < 200:
                            anomalies_sample.append(record)
                        if csv_writer is not None:
                            csv_writer.writerow(record)
            except (OSError, pa.ArrowException, ValueError) as exc:
                read_errors.append(
                    {
                        "code": "PARQUET_READ_ERROR",
                        "path": str(file_path),
                        "message": str(exc),
                    }
                )
            finally:
                if pf is not None:
                    pf.close()
                pa.default_memory_pool().release_unused()
                prog.update(files_inc=1, rows_inc=file_rows)

        if csv_fh is not None and tmp_csv is not None and out_path is not None:
            csv_fh.flush()
            csv_fh.close()
            csv_fh = None
            atomic_replace_with_retry(tmp_csv, out_path)
            csv_written = str(out_path)
    finally:
        if csv_fh is not None:
            csv_fh.close()
        if tmp_csv is not None:
            tmp_csv.unlink(missing_ok=True)

    return {
        "files_scanned": len(scan_files),
        "total_rows_scanned": total_rows_scanned,
        "anomaly_count": anomaly_count,
        "anomalies_by_type": dict(sorted(by_type.items())),
        "anomalies": anomalies_sample,
        "read_errors": read_errors,
        "csv_path": csv_written,
    }


def _parse_bhav_date(raw: Optional[str]) -> Optional[str]:
    if not raw:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    for fmt in ("%Y-%m-%d", "%d-%b-%Y", "%d-%B-%Y", "%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d"):
        try:
            return datetime.strptime(cleaned, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def _safe_float(raw: Optional[str]) -> Optional[float]:
    if raw is None:
        return None
    cleaned = str(raw).strip()
    if not cleaned or cleaned in ("-", "NA", "N/A"):
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def _safe_int(raw: Optional[str]) -> Optional[int]:
    val = _safe_float(raw)
    if val is None:
        return None
    return int(round(val))


def _iter_bhavcopy_records(bhavcopy_dir: Path) -> list[dict[str, Any]]:
    """Parse legacy ``.csv`` and UDiFF ``.csv.zip`` Bhavcopy F&O rows."""
    bdir = Path(bhavcopy_dir)
    if not bdir.is_dir():
        return []

    records: list[dict[str, Any]] = []

    def _consume_csv(stream: io.TextIOBase, source_name: str) -> None:
        reader = csv.DictReader(stream)
        if not reader.fieldnames:
            return
        cmap = {name.strip().lower(): name for name in reader.fieldnames if name and name.strip()}

        def _get(row: dict[str, Any], *aliases: str) -> Optional[str]:
            for alias in aliases:
                col = cmap.get(alias.lower())
                if col is not None:
                    val = row.get(col)
                    if val is not None:
                        return str(val).strip()
            return None

        for row in reader:
            raw_inst = (_get(row, "FinInstrmTp", "INSTRUMENT", "InstType") or "").upper()
            if not raw_inst:
                continue
            if raw_inst in _BHAV_FUTURE_CODES or raw_inst.startswith("FUT"):
                inst_type = InstrumentType.FUT.value
            elif raw_inst in _BHAV_OPTION_CODES or raw_inst.startswith("OPT"):
                inst_type = InstrumentType.OPT.value
            else:
                continue

            root_raw = (_get(row, "TckrSymb", "SYMBOL", "Symbol") or "").upper()
            if ":" in root_raw:
                root_raw = root_raw.split(":", 1)[1]
            if root_raw.endswith("-EQ"):
                root_raw = root_raw[:-3]

            expiry_date = _parse_bhav_date(_get(row, "XpryDt", "EXPIRY_DT", "ExpiryDt"))
            trade_date = _parse_bhav_date(_get(row, "TradDt", "BizDt", "TIMESTAMP", "TradDt"))
            if not root_raw or not expiry_date or not trade_date:
                continue

            raw_src_ex = _get(row, "Src", "EXCHANGE", "Exch")
            has_explicit_ex = bool(raw_src_ex)
            src_ex = (raw_src_ex or "NSE").upper()
            if src_ex not in ("NSE", "BSE", "MCX"):
                src_ex = "NSE"

            right_raw = (_get(row, "OptnTp", "OPTION_TYP", "OptionTyp") or "").upper()
            if inst_type == InstrumentType.FUT.value:
                right = OptionRight.XX.value
                strike = 0.0
            else:
                if right_raw not in ("CE", "PE"):
                    continue
                right = right_raw
                strike = _safe_float(_get(row, "StrkPric", "STRIKE_PR", "StrikePr"))
                if strike is None:
                    continue

            vol = _safe_int(_get(row, "TtlTradgVol", "CONTRACTS", "Vol"))
            lot_sz = _safe_int(_get(row, "NewBrdLotQty", "BrdLotQty", "MKT_LOT", "MktLot", "LOT_SIZE", "LotSize"))
            records.append(
                {
                    "source_file": source_name,
                    "exchange": src_ex,
                    "has_explicit_exchange": has_explicit_ex,
                    "root_name": root_raw,
                    "expiry_date": expiry_date,
                    "trade_date": trade_date,
                    "instrument_type": inst_type,
                    "right": right,
                    "strike": float(strike),
                    "fin_instrm_nm": (_get(row, "FinInstrmNm", "FYERS_SYMBOL") or "").upper(),
                    "high": _safe_float(_get(row, "HghPric", "HIGH")),
                    "low": _safe_float(_get(row, "LwPric", "LOW")),
                    "close": _safe_float(_get(row, "ClsPric", "CLOSE")),
                    "volume": vol,
                    "lot_size": lot_sz,
                }
            )

    for entry in sorted(bdir.iterdir(), key=lambda p: p.name):
        if not entry.is_file() or entry.name.startswith("."):
            continue
        lname = entry.name.lower()
        if lname.endswith(".csv"):
            with entry.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
                _consume_csv(fh, entry.name)
        elif lname.endswith(".zip"):
            try:
                with zipfile.ZipFile(entry, "r") as zf:
                    for member in sorted(zf.namelist()):
                        ml = member.lower()
                        if member.endswith("/") or "__macosx/" in ml or not ml.endswith(".csv"):
                            continue
                        with zf.open(member, "r") as raw_m:
                            _consume_csv(
                                io.TextIOWrapper(raw_m, encoding="utf-8-sig", errors="replace", newline=""),
                                f"{entry.name}:{member}",
                            )
            except zipfile.BadZipFile:
                continue

    return records


def _aggregate_parquet_daily_ohlc(parquet_path: Path) -> dict[tuple[str, str], dict[str, Any]]:
    """Stream one Parquet file and compute per-``(contract_symbol, ist_date)`` daily H/L/C."""
    agg: dict[tuple[str, str], dict[str, Any]] = {}
    pf: Optional[pq.ParquetFile] = None
    try:
        pf = pq.ParquetFile(str(parquet_path), pre_buffer=False)
        for batch in pf.iter_batches(
            batch_size=65_536,
            columns=["contract_symbol", "timestamp", "high", "low", "close"],
            use_threads=False,
        ):
            if batch.num_rows == 0:
                continue
            syms = batch["contract_symbol"].to_pylist()
            ts_list = batch["timestamp"].cast(pa.int64()).to_pylist()
            highs = batch["high"].to_pylist()
            lows = batch["low"].to_pylist()
            closes = batch["close"].to_pylist()

            for sym, ms_val, h_val, l_val, c_val in zip(syms, ts_list, highs, lows, closes):
                if sym is None or ms_val is None:
                    continue
                ist_day, _, _ = _ist_date_from_epoch_ms(int(ms_val))
                key = (str(sym), ist_day)
                cur = agg.get(key)
                if cur is None:
                    agg[key] = {
                        "high": float(h_val),
                        "low": float(l_val),
                        "close": float(c_val),
                        "max_ts": int(ms_val),
                        "bars": 1,
                    }
                else:
                    cur["bars"] += 1
                    if float(h_val) > cur["high"]:
                        cur["high"] = float(h_val)
                    if float(l_val) < cur["low"]:
                        cur["low"] = float(l_val)
                    if int(ms_val) >= cur["max_ts"]:
                        cur["max_ts"] = int(ms_val)
                        cur["close"] = float(c_val)
    except (OSError, pa.ArrowException, ValueError):
        return agg
    finally:
        if pf is not None:
            pf.close()
        pa.default_memory_pool().release_unused()
    return agg


def cross_check_bhavcopy_and_extract_lots(
    db_path: Path,
    parquet_root: Path,
    bhavcopy_dir: Path,
    lot_sizes_out: Optional[Path] = None,
) -> dict[str, Any]:
    """Cross-check archived FINALIZED expiries against legacy/UDiFF Bhavcopy files & emit lot sizes."""
    configure_arrow_runtime()
    records = _iter_bhavcopy_records(bhavcopy_dir)

    conn = _open_readonly_sqlite(db_path)
    try:
        fin_rows = conn.execute(
            """
            SELECT e.expiry_id, e.expiry_date, e.parquet_path, u.exchange, u.asset_class, u.root_name
            FROM expiries e
            JOIN underlyings u ON e.underlying_id = u.underlying_id
            WHERE e.status = 'FINALIZED'
            """
        ).fetchall()

        finalized_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
        finalized_ids: list[int] = []
        for r in fin_rows:
            rd = dict(r)
            finalized_by_key[(str(rd["exchange"]).upper(), str(rd["root_name"]).upper(), str(rd["expiry_date"]))] = rd
            finalized_ids.append(int(rd["expiry_id"]))

        contracts_by_expiry_attr: dict[tuple[int, str, str, int], str] = {}
        contracts_by_expiry_name: dict[tuple[int, str], str] = {}
        for start in range(0, len(finalized_ids), 500):
            chunk = finalized_ids[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            crows = conn.execute(
                f"SELECT expiry_id, contract_symbol, instrument_type, right, strike FROM contracts WHERE expiry_id IN ({placeholders})",
                chunk,
            ).fetchall()
            for cr in crows:
                eid = int(cr["expiry_id"])
                sym = str(cr["contract_symbol"]).upper()
                strike_key = int(round(float(cr["strike"]) * 10000))
                contracts_by_expiry_attr[(eid, str(cr["instrument_type"]), str(cr["right"]), strike_key)] = str(cr["contract_symbol"])
                contracts_by_expiry_name[(eid, sym)] = str(cr["contract_symbol"])
                short_sym = sym.split(":", 1)[1] if ":" in sym else sym
                contracts_by_expiry_name[(eid, short_sym)] = str(cr["contract_symbol"])
    finally:
        conn.close()

    daily_cache: dict[int, dict[tuple[str, str], dict[str, Any]]] = {}
    missing_contract_days: list[dict[str, Any]] = []
    ohlc_discrepancies: list[dict[str, Any]] = []
    matched_contract_days = 0
    zero_volume_skipped = 0
    unarchived_skipped = 0

    lot_rows_map: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}

    for rec in records:
        ex_str = rec["exchange"]
        root_str = rec["root_name"]
        exp_str = rec["expiry_date"]
        trade_str = rec["trade_date"]
        fin_nm = rec["fin_instrm_nm"]
        lot_sym = fin_nm or f"{ex_str}:{root_str}{exp_str}"

        if rec["lot_size"] is not None and int(rec["lot_size"]) > 0:
            lot_key = (trade_str, ex_str, root_str, exp_str, lot_sym)
            lot_rows_map[lot_key] = {
                "trade_date": trade_str,
                "exchange": ex_str,
                "root_name": root_str,
                "expiry_date": exp_str,
                "contract_symbol": lot_sym,
                "instrument_type": rec["instrument_type"],
                "lot_size": int(rec["lot_size"]),
            }

        exp_info = finalized_by_key.get((ex_str, root_str, exp_str))
        if exp_info is None and not rec.get("has_explicit_exchange", True):
            matches = [
                v for (k_ex, k_root, k_exp), v in finalized_by_key.items()
                if k_root == root_str and k_exp == exp_str
            ]
            if len(matches) == 1:
                exp_info = matches[0]
                ex_str = str(exp_info["exchange"]).upper()
        if exp_info is None:
            unarchived_skipped += 1
            continue

        if rec["volume"] is not None and int(rec["volume"]) <= 0:
            zero_volume_skipped += 1
            continue

        eid = int(exp_info["expiry_id"])
        strike_key = int(round(float(rec["strike"]) * 10000))
        contract_sym = contracts_by_expiry_attr.get((eid, rec["instrument_type"], rec["right"], strike_key))
        if contract_sym is None and fin_nm:
            contract_sym = contracts_by_expiry_name.get((eid, fin_nm))
            if contract_sym is None:
                contract_sym = contracts_by_expiry_name.get((eid, f"{ex_str}:{fin_nm}"))

        expected_display_sym = contract_sym or (f"{ex_str}:{fin_nm}" if fin_nm else f"{ex_str}:{root_str}|{exp_str}|{rec['strike']}|{rec['right']}")
        if contract_sym is None:
            missing_contract_days.append(
                {
                    "exchange": ex_str,
                    "root_name": root_str,
                    "expiry_date": exp_str,
                    "trade_date": trade_str,
                    "contract_symbol": expected_display_sym,
                    "reason": "CONTRACT_MISSING_FROM_SQLITE",
                }
            )
            continue

        if eid not in daily_cache:
            pq_path = _resolve_parquet_path(
                exp_info.get("parquet_path"),
                parquet_root,
                exchange=ex_str,
                asset_class=str(exp_info["asset_class"]),
                root_name=root_str,
                expiry_date=exp_str,
            )
            daily_cache[eid] = _aggregate_parquet_daily_ohlc(pq_path) if pq_path.is_file() else {}

        parq_day = daily_cache[eid].get((contract_sym, trade_str))
        if parq_day is None:
            missing_contract_days.append(
                {
                    "exchange": ex_str,
                    "root_name": root_str,
                    "expiry_date": exp_str,
                    "trade_date": trade_str,
                    "contract_symbol": contract_sym,
                    "reason": "CONTRACT_DAY_MISSING_FROM_PARQUET",
                }
            )
            continue

        matched_contract_days += 1
        high_diff = abs(parq_day["high"] - rec["high"]) if rec["high"] is not None else 0.0
        low_diff = abs(parq_day["low"] - rec["low"]) if rec["low"] is not None else 0.0
        close_diff = abs(parq_day["close"] - rec["close"]) if rec["close"] is not None else 0.0

        high_tol = max(0.05, 0.01 * max(rec["high"] or 0.0, 1.0))
        low_tol = max(0.05, 0.01 * max(rec["low"] or 0.0, 1.0))
        if (rec["high"] is not None and high_diff > high_tol) or (rec["low"] is not None and low_diff > low_tol):
            ohlc_discrepancies.append(
                {
                    "contract_symbol": contract_sym,
                    "trade_date": trade_str,
                    "bhav_high": rec["high"],
                    "parq_high": parq_day["high"],
                    "bhav_low": rec["low"],
                    "parq_low": parq_day["low"],
                    "bhav_close": rec["close"],
                    "parq_close": parq_day["close"],
                    "high_diff": round(high_diff, 4),
                    "low_diff": round(low_diff, 4),
                    "close_diff": round(close_diff, 4),
                }
            )

    lot_rows = sorted(lot_rows_map.values(), key=lambda x: (x["trade_date"], x["exchange"], x["root_name"], x["expiry_date"], x["contract_symbol"]))
    lot_path_written: Optional[str] = None
    if lot_sizes_out is not None:
        out_path = Path(lot_sizes_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_lot = out_path.parent / f".{out_path.name}.{uuid.uuid4().hex[:8]}.tmp"
        table = pa.Table.from_pylist(lot_rows, schema=_LOT_SIZE_SCHEMA) if lot_rows else pa.Table.from_arrays(
            [pa.array([], type=f.type) for f in _LOT_SIZE_SCHEMA],
            schema=_LOT_SIZE_SCHEMA,
        )
        try:
            pq.write_table(table, str(tmp_lot), compression="zstd", version="2.6", data_page_version="1.0", write_page_checksum=True)
            atomic_replace_with_retry(tmp_lot, out_path)
        finally:
            tmp_lot.unlink(missing_ok=True)
            pa.default_memory_pool().release_unused()
        lot_path_written = str(out_path)

    return {
        "bhavcopy_rows_parsed": len(records),
        "matched_contract_days": matched_contract_days,
        "missing_contract_days_count": len(missing_contract_days),
        "missing_contract_days": missing_contract_days,
        "ohlc_discrepancies_count": len(ohlc_discrepancies),
        "ohlc_discrepancies": ohlc_discrepancies,
        "zero_volume_skipped": zero_volume_skipped,
        "unarchived_skipped": unarchived_skipped,
        "lot_sizes_rows": len(lot_rows),
        "lot_sizes_path": lot_path_written,
    }


def _parse_csv_tokens(raw_values: Optional[Sequence[str]], *, upper: bool = False) -> Optional[list[str]]:
    if not raw_values:
        return None
    items: list[str] = []
    seen: set[str] = set()
    for chunk in raw_values:
        for part in str(chunk).split(","):
            val = part.strip()
            if not val:
                continue
            if upper:
                val = val.upper()
            if val not in seen:
                seen.add(val)
                items.append(val)
    return items or None


def _parse_tier_tokens(raw_values: Optional[Sequence[str]]) -> Optional[list[int]]:
    tokens = _parse_csv_tokens(raw_values)
    if not tokens:
        return None
    valid = {int(t) for t in PriorityTier}
    tiers: list[int] = []
    for tok in tokens:
        num = int(tok)
        if num not in valid:
            raise ValueError(f"Invalid tier {num}; expected 1..5")
        if num not in tiers:
            tiers.append(num)
    return sorted(tiers)


def _format_human_summary(report: dict[str, Any]) -> str:
    comp = report.get("compaction") or {}
    lines = [
        f"Audit Status      : {'PASS' if report.get('ok') else 'FAIL'}",
        f"DB Path           : {report.get('db_path')}",
        f"Parquet Root      : {report.get('parquet_root')}",
        f"Checked Files     : finalized={report.get('audited_finalized', 0)} offloaded={report.get('audited_offloaded', 0)} crc32={report.get('verified_checksums_count', 0)} sha256={report.get('verified_sha256_count', 0)}",
        f"Errors / Warnings : errors={report.get('error_count', 0)} warnings={report.get('warning_count', 0)}",
        f"Archive Compaction: rows={comp.get('total_archived_rows', 0)} local_gb={comp.get('local_gb', 0.0):.6f} offloaded_gb={comp.get('offloaded_gb', 0.0):.6f} avg_bytes/row={comp.get('avg_bytes_per_row', 0.0):.4f}",
    ]
    for ex_name, bucket in sorted((report.get("by_exchange") or {}).items()):
        lines.append(
            f"  Exchange {ex_name:<4} : finalized={bucket['finalized_expiries']} offloaded={bucket['offloaded_expiries']} "
            f"empty={bucket['empty_expiries']} rows={bucket['total_rows']} local_gb={bucket['local_gb']:.6f} b/row={bucket['avg_bytes_per_row']:.4f}"
        )
    for err in report.get("errors") or []:
        lines.append(f"  [ERROR] {err.get('code')}: {_sanitize_text(err.get('message'))}")
    for warn in report.get("warnings") or []:
        lines.append(f"  [WARN]  {warn.get('code')}: {_sanitize_text(warn.get('message'))}")
    return "\n".join(lines)


def _format_detailed_report(report: dict[str, Any]) -> str:
    """Format a comprehensive, grouped human-readable report for local archival."""
    lines = [_format_human_summary(report), ""]

    tier_map = report.get("by_tier") or {}
    if tier_map:
        lines.append("=== BREAKDOWN BY PRIORITY TIER ===")
        for t_key in sorted(tier_map.keys(), key=lambda k: int(k) if str(k).isdigit() else 99):
            tb = tier_map[t_key]
            lines.append(
                f"  Tier {t_key} ({tb.get('tier_name', '')}): underlyings={tb.get('underlyings', 0)} "
                f"finalized={tb.get('finalized_expiries', 0)} offloaded={tb.get('offloaded_expiries', 0)} "
                f"empty={tb.get('empty_expiries', 0)} pending={tb.get('pending_expiries', 0)} "
                f"failed={tb.get('failed_expiries', 0)} rows={tb.get('total_rows', 0)} "
                f"gb={tb.get('local_gb', 0.0) + tb.get('offloaded_gb', 0.0):.6f} b/row={tb.get('avg_bytes_per_row', 0.0):.4f}"
            )
        lines.append("")

    errs = report.get("errors") or []
    warns = report.get("warnings") or []
    lines.append(f"=== ERROR SUMMARY ({len(errs)} total) ===")
    if not errs:
        lines.append("  None")
    else:
        by_code_date: Counter[tuple[str, str]] = Counter()
        for e in errs:
            by_code_date[(str(e.get("code") or "UNKNOWN"), str(e.get("ist_date") or e.get("expiry_date") or "-"))] += 1
        for (code, dt_s), cnt in sorted(by_code_date.items()):
            lines.append(f"  {code} | date={dt_s} | count={cnt}")
    lines.append("")

    lines.append(f"=== WARNING SUMMARY ({len(warns)} total) ===")
    if not warns:
        lines.append("  None")
    else:
        by_w: Counter[tuple[str, str]] = Counter()
        for w in warns:
            by_w[(str(w.get("code") or "UNKNOWN"), str(w.get("root_name") or w.get("underlying") or "-"))] += 1
        for (code, root), cnt in sorted(by_w.items()):
            lines.append(f"  {code} | root={root} | count={cnt}")
    lines.append("")

    ohlc_info = report.get("ohlc_anomalies")
    if isinstance(ohlc_info, dict):
        lines.append("=== OHLC ANOMALIES ===")
        lines.append(
            f"  files_scanned={ohlc_info.get('files_scanned', 0)} rows_scanned={ohlc_info.get('total_rows_scanned', 0)} "
            f"anomaly_count={ohlc_info.get('anomaly_count', 0)} by_type={ohlc_info.get('anomalies_by_type', {})}"
        )
        if ohlc_info.get("csv_path"):
            lines.append(f"  csv_path={ohlc_info['csv_path']}")
        lines.append("")

    sess_info = report.get("ist_sessions")
    if isinstance(sess_info, dict):
        lines.append("=== IST SESSION CHECK ===")
        lines.append(
            f"  files_checked={sess_info.get('files_checked', 0)} "
            f"outside_session_count={sess_info.get('outside_session_count', 0)} "
            f"special_session_count={sess_info.get('special_session_count', 0)} "
            f"truncated_days_count={sess_info.get('truncated_days_count', 0)}"
        )
        lines.append("")

    if errs:
        lines.append("=== ALL ERRORS ===")
        for idx, err in enumerate(errs, start=1):
            lines.append(f"  {idx}. [{err.get('code')}] {_sanitize_text(err.get('message'))}")
        lines.append("")

    if warns:
        lines.append("=== ALL WARNINGS ===")
        for idx, warn in enumerate(warns, start=1):
            lines.append(f"  {idx}. [{warn.get('code')}] {_sanitize_text(warn.get('message'))}")
        lines.append("")

    return "\n".join(lines)


def _write_text_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        tmp.write_text(text, encoding="utf-8")
        atomic_replace_with_retry(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def _save_audit_reports(
    report: dict[str, Any],
    report_out: Path,
    *,
    tiers: Optional[Sequence[int]] = None,
    exchanges: Optional[Sequence[str]] = None,
    underlyings: Optional[Sequence[str]] = None,
) -> tuple[Path, Path]:
    """Save paired ``.txt`` and ``.json`` detailed audit reports atomically without leaving ``.tmp`` files."""
    out = Path(report_out)
    suffix = out.suffix.lower()
    if suffix == ".json":
        json_path = out
        txt_path = out.with_suffix(".txt")
    elif suffix in (".txt", ".md", ".log"):
        txt_path = out
        json_path = out.with_suffix(".json")
    else:
        scope_parts: list[str] = []
        if tiers:
            scope_parts.append("tier" + "_".join(str(t) for t in tiers))
        if exchanges:
            scope_parts.append("_".join(str(x).lower() for x in exchanges))
        if underlyings:
            scope_parts.append("_".join(_sanitize_ntfs_component(str(u)).lower() for u in underlyings[:3]))
        scope = "-".join(scope_parts) if scope_parts else "archive"
        stamp = datetime.now(tz=IST_TIMEZONE).strftime("%Y%m%d_%H%M%S")
        txt_path = out / f"audit_{scope}_{stamp}.txt"
        json_path = out / f"audit_{scope}_{stamp}.json"

    _write_text_atomic(txt_path, _format_detailed_report(report))
    _write_text_atomic(json_path, json.dumps(report, indent=2, default=str))
    return txt_path, json_path


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Step 10: Strictly read-only completeness, integrity, IST session, and Bhavcopy audit."
    )
    parser.add_argument("--data-root", type=Path, default=None, help="Base archive data root (default: ./data).")
    parser.add_argument("--db", type=Path, default=None, help="Path to SQLite pipeline.db.")
    parser.add_argument("--parquet-root", type=Path, default=None, help="Root directory containing Hive Parquet files.")
    parser.add_argument("--staging-dir", type=Path, default=None, help="Optional staging directory for stale-shard check.")
    parser.add_argument("--offload-dir", type=Path, default=None, help="Optional local offload root to verify OFFLOADED files.")
    parser.add_argument("--bhavcopy-dir", type=Path, default=None, help="Optional Bhavcopy CSV/.csv.zip directory for day-level cross-check.")
    parser.add_argument("--anomalies-csv-out", type=Path, default=None, help="Optional output CSV path for raw OHLC anomalies.")
    parser.add_argument("--lot-sizes-out", type=Path, default=None, help="Optional output Parquet path for Bhavcopy lot_sizes.parquet sidecar.")

    parser.add_argument("--deep", action="store_true", help="Run full streaming CRC32 data-page decompression + SHA-256 verification.")
    parser.add_argument("--verify-checksums", action="store_true", help="Enable streaming CRC32 data-page verification.")
    parser.add_argument("--verify-sha256", action="store_true", help="Enable streaming 1 MiB SHA-256 file verification.")
    parser.add_argument("--check-sessions", action="store_true", help="Verify IST trading session hours and front-month FUT bar counts.")
    parser.add_argument("--check-gaps", action="store_true", help="Run separate chronological futures vs options expiry gap check.")
    parser.add_argument("--check-ohlc", action="store_true", help="Scan Parquet files for raw OHLC/volume/OI anomalies.")
    parser.add_argument("--fail-on-truncation", action="store_true", help="Treat partial-day front-month FUT truncation as critical error.")
    parser.add_argument("--allow-ohlc-anomalies", action="store_true", help="Report OHLC anomalies as warnings instead of failing exit code.")
    parser.add_argument("--full", action="store_true", help="Enable all verification passes (--deep, sessions, gaps, OHLC).")

    parser.add_argument("--sample", type=int, default=None, help="Audit at most N sampled FINALIZED (and OFFLOADED) expiries.")
    parser.add_argument("--exchange", action="append", default=None, help="Filter exchange(s), e.g. NSE or NSE,BSE.")
    parser.add_argument("--underlying", action="append", default=None, help="Filter underlying root(s), e.g. NIFTY or M&M.")
    parser.add_argument("--tier", action="append", default=None, help="Filter priority tier(s) 1..5.")
    parser.add_argument("--progress-interval", type=float, default=5.0, help="Stderr progress ticker interval in seconds (0 disables).")
    parser.add_argument("--report-out", type=Path, default=None, help="Save paired .txt and .json audit reports to file or directory.")
    parser.add_argument("--json", action="store_true", dest="json_output", help="Emit JSON report to stdout.")
    return parser


def run_audit(argv: Optional[Sequence[str]] = None) -> tuple[int, dict[str, Any]]:
    """Execute audit CLI pipeline and return ``(exit_code, report_dict)`` cleanly in-process."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    data_root = Path(args.data_root) if args.data_root is not None else Path("./data")
    db_path = Path(args.db) if args.db is not None else (data_root / "state" / "pipeline.db")
    parquet_root = Path(args.parquet_root) if args.parquet_root is not None else (data_root / "parquet")
    if args.db is not None and args.parquet_root is None and args.data_root is None:
        if db_path.parent.name == "state":
            parquet_root = db_path.parent.parent / "parquet"

    verify_checksums = bool(args.deep or args.verify_checksums or args.full)
    verify_sha256 = bool(args.verify_sha256 or args.deep or args.verify_checksums or args.full)
    run_sessions = bool(args.check_sessions or args.full)
    run_gaps = bool(args.check_gaps or args.full)
    run_ohlc = bool(args.check_ohlc or args.anomalies_csv_out is not None or args.full)
    progress_interval = max(0.0, float(args.progress_interval))

    scoped_files: Optional[list[Path]] = None
    try:
        exchanges = _parse_csv_tokens(args.exchange, upper=True)
        underlyings = _parse_csv_tokens(args.underlying, upper=True)
        tiers = _parse_tier_tokens(args.tier)

        has_scope_filter = bool(exchanges or underlyings or tiers or args.sample is not None or args.offload_dir is not None)
        collected_files: list[Path] = []
        report = audit_db_vs_parquet(
            db_path=db_path,
            parquet_root=parquet_root,
            verify_checksums=verify_checksums,
            verify_sha256=verify_sha256,
            offload_dir=args.offload_dir,
            staging_dir=args.staging_dir,
            sample=args.sample,
            exchanges=exchanges,
            underlyings=underlyings,
            tiers=tiers,
            progress_interval_sec=progress_interval,
            _scoped_files_out=collected_files if has_scope_filter else None,
        )
        if has_scope_filter:
            seen_p: set[Path] = set()
            scoped_files = []
            for p in collected_files:
                rp = p.resolve()
                if rp not in seen_p:
                    seen_p.add(rp)
                    scoped_files.append(p)
    except Exception as exc:
        err_report = {
            "ok": False,
            "db_path": str(db_path),
            "parquet_root": str(parquet_root),
            "error_count": 1,
            "warning_count": 0,
            "errors": [{"code": "AUDIT_FATAL", "message": _sanitize_text(str(exc))}],
            "warnings": [],
        }
        if args.json_output:
            print(json.dumps(err_report, indent=2, default=str))
        else:
            print(_format_human_summary(err_report))
        return 1, err_report

    if run_sessions:
        sess_res = check_ist_sessions_and_truncation(
            parquet_root,
            files=scoped_files,
            progress_interval_sec=progress_interval,
        )
        report["ist_sessions"] = sess_res
        for v in sess_res["outside_session_violations"]:
            report["errors"].append(
                {
                    "code": "IST_OUTSIDE_SESSION_BAR",
                    **v,
                    "message": (
                        f"Outside-session IST bar {v['ist_date']} {v['ist_hhmm']} "
                        f"for {v['contract_symbol']} ({v['path']})"
                    ),
                }
            )
        for se in sess_res["schema_errors"]:
            report["errors"].append(se)
        for td in sess_res["truncated_days"]:
            item = {
                "code": "PARTIAL_DAY_TRUNCATION",
                **td,
                "message": (
                    f"Front-month FUT {td['contract_symbol']} on {td['ist_date']} has only "
                    f"{td['bar_count']} bars (< {td['min_required_bars']})"
                ),
            }
            if args.fail_on_truncation:
                report["errors"].append(item)
            else:
                report["warnings"].append(item)

    if run_gaps:
        gaps = detect_expiry_gaps_by_instrument(
            db_path,
            exchanges=exchanges,
            underlyings=underlyings,
            tiers=tiers,
        )
        report["instrument_expiry_gaps"] = gaps
        for g in gaps:
            report["warnings"].append(
                {
                    "code": "INSTRUMENT_EXPIRY_GAP",
                    **g,
                    "message": (
                        f"{g['root_name']} {g['instrument_series']} gap of {g['gap_days']}d "
                        f"(>{g['threshold_days']}d) between {g['prev_expiry']} and {g['next_expiry']}"
                    ),
                }
            )

    if run_ohlc:
        ohlc_res = detect_ohlc_anomalies(
            parquet_root,
            anomalies_csv_out=args.anomalies_csv_out,
            files=scoped_files,
            progress_interval_sec=progress_interval,
        )
        report["ohlc_anomalies"] = ohlc_res
        for rerr in ohlc_res.get("read_errors", []):
            report["errors"].append(rerr)
        if ohlc_res["anomaly_count"] > 0:
            item = {
                "code": "RAW_OHLC_ANOMALIES_DETECTED",
                "anomaly_count": ohlc_res["anomaly_count"],
                "anomalies_by_type": ohlc_res["anomalies_by_type"],
                "csv_path": ohlc_res["csv_path"],
                "message": (
                    f"Detected {ohlc_res['anomaly_count']} raw OHLC/volume/OI anomaly row(s): "
                    f"{ohlc_res['anomalies_by_type']}"
                ),
            }
            if args.allow_ohlc_anomalies:
                report["warnings"].append(item)
            else:
                report["errors"].append(item)

    if args.bhavcopy_dir is not None:
        bhav_res = cross_check_bhavcopy_and_extract_lots(
            db_path=db_path,
            parquet_root=parquet_root,
            bhavcopy_dir=args.bhavcopy_dir,
            lot_sizes_out=args.lot_sizes_out,
        )
        report["bhavcopy"] = bhav_res
        for miss in bhav_res["missing_contract_days"]:
            report["errors"].append(
                {
                    "code": "BHAVCOPY_MISSING_CONTRACT_DAY",
                    **miss,
                    "message": f"Missing Bhavcopy contract-day ({miss['contract_symbol']}, {miss['trade_date']}): {miss['reason']}",
                }
            )
        for disc in bhav_res["ohlc_discrepancies"]:
            report["warnings"].append(
                {
                    "code": "BHAVCOPY_OHLC_DISCREPANCY",
                    **disc,
                    "message": (
                        f"Bhavcopy vs 1m H/L mismatch for {disc['contract_symbol']} on {disc['trade_date']}: "
                        f"high_diff={disc['high_diff']} low_diff={disc['low_diff']}"
                    ),
                }
            )

    report["error_count"] = len(report["errors"])
    report["warning_count"] = len(report["warnings"])
    report["ok"] = report["error_count"] == 0

    if args.report_out is not None:
        txt_saved, json_saved = _save_audit_reports(
            report,
            args.report_out,
            tiers=tiers if "tiers" in locals() else None,
            exchanges=exchanges if "exchanges" in locals() else None,
            underlyings=underlyings if "underlyings" in locals() else None,
        )
        print(f"[AUDIT] Saved detailed reports: {txt_saved} and {json_saved}", file=sys.stderr, flush=True)

    if args.json_output:
        print(json.dumps(report, indent=2, default=str))
    else:
        print(_format_human_summary(report))

    return (0 if report["ok"] else 1), report


def main(argv: Optional[Sequence[str]] = None) -> int:
    rc, _ = run_audit(argv)
    return rc


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
