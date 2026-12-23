"""Step 7: LZ4 staging shards, streaming Zstd-9 Parquet writer, and bit-level CRC32 verifier."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import gc
import hashlib
import logging
import math
import os
from pathlib import Path
import re
import shutil
import time
from typing import Any, Iterable, Optional, Sequence
import uuid

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.feather as feather
import pyarrow.parquet as pq

from src.config import AppConfig
from src.models import ContractRecord, ContractStatus, ExpiryRecord, ExpiryStatus, UnderlyingRecord
from src.state_db import StateDB

logger = logging.getLogger(__name__)

IST_TIMEZONE = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")
TS_ARROW_TYPE = pa.timestamp("ms", tz="Asia/Kolkata")

PARQUET_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("contract_symbol", pa.string(), nullable=False),
        pa.field("instrument_type", pa.string(), nullable=False),
        pa.field("right", pa.string(), nullable=False),
        pa.field("strike", pa.float64(), nullable=False),
        pa.field("timestamp", TS_ARROW_TYPE, nullable=False),
        pa.field("open", pa.float64(), nullable=False),
        pa.field("high", pa.float64(), nullable=False),
        pa.field("low", pa.float64(), nullable=False),
        pa.field("close", pa.float64(), nullable=False),
        pa.field("volume", pa.int64(), nullable=False),
        pa.field("open_interest", pa.int64(), nullable=True),
        pa.field("implied_volatility", pa.float32(), nullable=True),
        pa.field("delta", pa.float32(), nullable=True),
        pa.field("gamma", pa.float32(), nullable=True),
        pa.field("theta", pa.float32(), nullable=True),
        pa.field("vega", pa.float32(), nullable=True),
    ]
)

DICTIONARY_COLUMNS: list[str] = ["contract_symbol", "instrument_type", "right", "strike"]

COLUMN_ENCODING: dict[str, str] = {
    "timestamp": "DELTA_BINARY_PACKED",
    "volume": "DELTA_BINARY_PACKED",
    "open_interest": "DELTA_BINARY_PACKED",
    "open": "BYTE_STREAM_SPLIT",
    "high": "BYTE_STREAM_SPLIT",
    "low": "BYTE_STREAM_SPLIT",
    "close": "BYTE_STREAM_SPLIT",
    "implied_volatility": "BYTE_STREAM_SPLIT",
    "delta": "BYTE_STREAM_SPLIT",
    "gamma": "BYTE_STREAM_SPLIT",
    "theta": "BYTE_STREAM_SPLIT",
    "vega": "BYTE_STREAM_SPLIT",
}

SORT_ORDER: list[tuple[str, str]] = [
    ("instrument_type", "ascending"),
    ("right", "ascending"),
    ("strike", "ascending"),
    ("contract_symbol", "ascending"),
    ("timestamp", "ascending"),
]

_FLOAT_NON_NULL_CHECK_COLS: tuple[str, ...] = ("strike", "open", "high", "low", "close")
_SORT_COL_NAMES: tuple[str, ...] = ("instrument_type", "right", "strike", "contract_symbol", "timestamp")
_HALF_HOUR_MS = 1_800_000
_FLOAT32_MAX = 3.4028234663852886e38
_NTFS_ILLEGAL_RE = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_WINDOWS_RESERVED_NAMES = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)


class ParquetWriterError(Exception):
    """Base error for staging, Parquet writing, and verification failures."""


class InvalidCandleDataError(ParquetWriterError, ValueError):
    """Raised when candle inputs violate schema or contain invalid OHLC values."""


class ParquetVerificationError(ParquetWriterError):
    """Raised when bit-level CRC32, schema, parity, or sort verification fails."""


def configure_arrow_runtime() -> None:
    """Tune PyArrow allocator and threading for bounded container RAM/CPU usage."""
    if hasattr(pa, "jemalloc_set_decay_ms"):
        try:
            pa.jemalloc_set_decay_ms(0)
        except (NotImplementedError, pa.ArrowNotImplementedError, AttributeError):
            # Windows and non-jemalloc Arrow builds use system/mimalloc allocators.
            pass
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    if hasattr(os, "nice"):
        try:
            os.nice(10)
        except OSError:
            pass


def sweep_orphan_tmp_files(parquet_root: Path, staging_root: Path) -> int:
    """Delete leftover ``*.tmp`` artifacts under both ``parquet_root`` and ``staging_root``."""
    removed = 0
    for root in (Path(parquet_root), Path(staging_root)):
        if not root.exists() or not root.is_dir():
            continue
        for candidate in root.rglob("*.tmp"):
            if candidate.is_file():
                candidate.unlink(missing_ok=True)
                removed += 1
    return removed


def cleanup_stale_staging_dirs(db: StateDB, staging_root: Path) -> int:
    """Remove abandoned/completed staging directories while preserving DONE shards for PENDING/FAILED expiries."""
    sroot = Path(staging_root)
    if not sroot.exists() or not sroot.is_dir():
        return 0

    candidates: dict[int, Path] = {}
    removed = 0
    for child in list(sroot.iterdir()):
        if not child.is_dir():
            continue
        if child.name.startswith("expiry_"):
            try:
                eid = int(child.name.split("_", 1)[1])
            except ValueError:
                continue
            candidates[eid] = child
        elif child.name.startswith(("_bench_tmp", "tmp")):
            shutil.rmtree(child, ignore_errors=True)
            removed += 1

    if not candidates:
        return removed

    status_map = db.get_expiries_by_ids(list(candidates.keys()))
    for eid, cdir in candidates.items():
        st = status_map.get(eid)
        if st is None or st in (ExpiryStatus.FINALIZED, ExpiryStatus.OFFLOADED, ExpiryStatus.EMPTY):
            shutil.rmtree(cdir, ignore_errors=True)
            removed += 1
            continue

        # For PENDING/FAILED expiries, remove orphan .feather files NOT matching any DONE contract.
        done_contracts = db.get_contracts_for_expiry(eid, [ContractStatus.DONE])
        if not done_contracts:
            shutil.rmtree(cdir, ignore_errors=True)
            removed += 1
            continue

        valid_shards = {shard_path_for_contract(cdir, c).name for c in done_contracts}
        for entry in list(cdir.iterdir()):
            if entry.is_file() and entry.name not in valid_shards:
                entry.unlink(missing_ok=True)
                removed += 1

    return removed


def _sanitize_ntfs_component(value: str, *, allow_reserved: bool = False) -> str:
    raw = str(value).strip()
    if not raw or raw in (".", "..") or ".." in raw:
        raise ValueError(f"Invalid path component: {value!r}")
    cleaned = _NTFS_ILLEGAL_RE.sub("_", raw).rstrip(" .")
    if not cleaned or cleaned in (".", ".."):
        raise ValueError(f"Path component becomes empty after sanitization: {value!r}")
    if not allow_reserved:
        stem = cleaned.split(".", 1)[0].upper()
        if stem in _WINDOWS_RESERVED_NAMES:
            cleaned = f"{cleaned}_"
    return cleaned


def build_expiry_parquet_path(
    data_root: Path,
    underlying: UnderlyingRecord,
    expiry_date: str,
) -> Path:
    """Build the NTFS-safe Hive-partitioned Parquet output path for an expiry."""
    parsed_date = date.fromisoformat(expiry_date)
    exp_str = parsed_date.isoformat()
    year_str = f"{parsed_date.year:04d}"

    ex_clean = _sanitize_ntfs_component(underlying.exchange.value)
    cls_clean = _sanitize_ntfs_component(underlying.asset_class.value)
    root_clean = _sanitize_ntfs_component(underlying.root_name)

    return (
        Path(data_root)
        / "parquet"
        / f"exchange={ex_clean}"
        / f"asset_class={cls_clean}"
        / f"underlying={root_clean}"
        / f"year={year_str}"
        / f"expiry={exp_str}.parquet"
    )


def expiry_staging_dir(staging_root: Path, expiry_id: int) -> Path:
    """Return the per-expiry directory holding LZ4 Feather staging shards."""
    return Path(staging_root) / f"expiry_{int(expiry_id)}"


def shard_path_for_contract(staging_dir: Path, contract: ContractRecord) -> Path:
    """Map a contract deterministically to its NTFS-safe LZ4 staging shard path."""
    digest = hashlib.sha256(contract.contract_symbol.encode("utf-8")).hexdigest()[:12]
    safe_prefix = re.sub(r"[^A-Za-z0-9._-]", "_", contract.contract_symbol).strip(" .")[:40]
    if not safe_prefix or safe_prefix in (".", ".."):
        safe_prefix = "contract"
    return Path(staging_dir) / f"{safe_prefix}_{digest}.feather"


def atomic_replace_with_retry(src: Path, dst: Path, retries: int = 5) -> None:
    """Atomically replace ``dst`` with ``src`` using exponential-safe short backoff."""
    src_path = Path(src)
    dst_path = Path(dst)
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    attempts = max(1, int(retries))

    last_exc: Optional[OSError] = None
    for attempt in range(attempts):
        try:
            os.replace(src_path, dst_path)
            _fsync_parent_dir_posix(dst_path.parent)
            return
        except OSError as exc:
            last_exc = exc
            if attempt + 1 < attempts:
                time.sleep(0.1)
    assert last_exc is not None
    raise last_exc


def _fsync_file(path: Path) -> None:
    with open(path, "r+b") as fh:
        fh.flush()
        os.fsync(fh.fileno())


def _fsync_parent_dir_posix(directory: Path) -> None:
    if os.name != "posix":
        return
    flags = getattr(os, "O_RDONLY", 0)
    fd = os.open(str(directory), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _require_epoch_sec(value: Any) -> int:
    if value is None or isinstance(value, bool):
        raise InvalidCandleDataError(f"Invalid candle timestamp: {value!r}")
    try:
        num = float(value)
    except (TypeError, ValueError) as exc:
        raise InvalidCandleDataError(f"Invalid candle timestamp: {value!r}") from exc
    if not math.isfinite(num):
        raise InvalidCandleDataError(f"Non-finite candle timestamp: {value!r}")
    return int(num)


def _require_finite_float(value: Any, field_name: str) -> float:
    if value is None or isinstance(value, bool):
        raise InvalidCandleDataError(f"Null or invalid OHLC field {field_name!r}: {value!r}")
    try:
        num = float(value)
    except (TypeError, ValueError) as exc:
        raise InvalidCandleDataError(f"Non-numeric OHLC field {field_name!r}: {value!r}") from exc
    if not math.isfinite(num):
        raise InvalidCandleDataError(f"Non-finite OHLC field {field_name!r}: {value!r}")
    return num


def _require_int(value: Any, field_name: str) -> int:
    if value is None or isinstance(value, bool):
        raise InvalidCandleDataError(f"Null or invalid integer field {field_name!r}: {value!r}")
    if isinstance(value, int):
        return value
    try:
        num = float(value)
    except (TypeError, ValueError) as exc:
        raise InvalidCandleDataError(f"Non-numeric integer field {field_name!r}: {value!r}") from exc
    if not math.isfinite(num):
        raise InvalidCandleDataError(f"Non-finite integer field {field_name!r}: {value!r}")
    return int(num)


def _optional_int(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lower() in ("", "nan", "null", "none", "inf", "-inf", "+inf"):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return int(num)


def _optional_float32(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str) and value.strip().lower() in ("", "nan", "null", "none", "inf", "-inf", "+inf"):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num) or abs(num) > _FLOAT32_MAX:
        return None
    return num


def _build_contract_arrow_table(contract: ContractRecord, rows: Sequence[tuple[Any, ...]]) -> tuple[pa.Table, int, int]:
    if not rows:
        raise InvalidCandleDataError(f"Cannot build shard for {contract.contract_symbol}: empty rows")

    dedup: dict[int, tuple[Any, ...]] = {}
    for raw in rows:
        if not isinstance(raw, (tuple, list)) or len(raw) < 6 or len(raw) > 12:
            raise InvalidCandleDataError(f"Expected 6..12-tuple candle row, got {raw!r}")
        padded = list(raw) + [None] * (12 - len(raw))
        epoch_s = _require_epoch_sec(padded[0])
        o_val = _require_finite_float(padded[1], "open")
        h_val = _require_finite_float(padded[2], "high")
        l_val = _require_finite_float(padded[3], "low")
        c_val = _require_finite_float(padded[4], "close")
        vol_val = _require_int(padded[5], "volume")
        oi_val = _optional_int(padded[6])
        iv_val = _optional_float32(padded[7])
        delta_val = _optional_float32(padded[8])
        gamma_val = _optional_float32(padded[9])
        theta_val = _optional_float32(padded[10])
        vega_val = _optional_float32(padded[11])

        dedup[epoch_s] = (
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

    sorted_ts = sorted(dedup.keys())
    n = len(sorted_ts)
    if n == 0:
        raise InvalidCandleDataError(f"Cannot build shard for {contract.contract_symbol}: empty rows")

    # Convert strictly from UTC epoch seconds to Asia/Kolkata milliseconds (zero +19800 math).
    ts_array = pa.array(sorted_ts, type=pa.timestamp("s", tz="UTC")).cast(TS_ARROW_TYPE)
    strike_val = _require_finite_float(contract.strike, "strike")

    opens = [dedup[ts][0] for ts in sorted_ts]
    highs = [dedup[ts][1] for ts in sorted_ts]
    lows = [dedup[ts][2] for ts in sorted_ts]
    closes = [dedup[ts][3] for ts in sorted_ts]
    volumes = [dedup[ts][4] for ts in sorted_ts]
    ois = [dedup[ts][5] for ts in sorted_ts]
    ivs = [dedup[ts][6] for ts in sorted_ts]
    deltas = [dedup[ts][7] for ts in sorted_ts]
    gammas = [dedup[ts][8] for ts in sorted_ts]
    thetas = [dedup[ts][9] for ts in sorted_ts]
    vegas = [dedup[ts][10] for ts in sorted_ts]
    min_ts_sec = int(sorted_ts[0])
    max_ts_sec = int(sorted_ts[-1])
    dedup.clear()
    del sorted_ts

    table = pa.table(
        {
            "contract_symbol": pa.array([contract.contract_symbol] * n, type=pa.string()),
            "instrument_type": pa.array([contract.instrument_type.value] * n, type=pa.string()),
            "right": pa.array([contract.right.value] * n, type=pa.string()),
            "strike": pa.array([strike_val] * n, type=pa.float64()),
            "timestamp": ts_array,
            "open": pa.array(opens, type=pa.float64()),
            "high": pa.array(highs, type=pa.float64()),
            "low": pa.array(lows, type=pa.float64()),
            "close": pa.array(closes, type=pa.float64()),
            "volume": pa.array(volumes, type=pa.int64()),
            "open_interest": pa.array(ois, type=pa.int64()),
            "implied_volatility": pa.array(ivs, type=pa.float32()),
            "delta": pa.array(deltas, type=pa.float32()),
            "gamma": pa.array(gammas, type=pa.float32()),
            "theta": pa.array(thetas, type=pa.float32()),
            "vega": pa.array(vegas, type=pa.float32()),
        },
        schema=PARQUET_SCHEMA,
    )
    del ts_array, opens, highs, lows, closes, volumes, ois, ivs, deltas, gammas, thetas, vegas
    return table, min_ts_sec, max_ts_sec


def write_contract_staging_shard(
    staging_dir: Path,
    contract: ContractRecord,
    rows: Sequence[tuple[Any, ...]],
) -> tuple[Path, int, int, int]:
    """Write a deduplicated, timestamp-sorted LZ4 Feather staging shard atomically.

    Returns ``(shard_path, row_count, min_ts_sec, max_ts_sec)``.
    """
    table, min_ts, max_ts = _build_contract_arrow_table(contract, rows)
    row_count = int(table.num_rows)
    staging_root = Path(staging_dir)
    staging_root.mkdir(parents=True, exist_ok=True)

    shard_path = shard_path_for_contract(staging_root, contract)
    tmp_path = staging_root / f".{shard_path.name}.{uuid.uuid4().hex[:8]}.tmp"

    try:
        with open(tmp_path, "wb") as fh:
            feather.write_feather(table, fh, compression="lz4")
            fh.flush()
            os.fsync(fh.fileno())
        del table
        atomic_replace_with_retry(tmp_path, shard_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    finally:
        pa.default_memory_pool().release_unused()

    return shard_path, row_count, min_ts, max_ts


def _validate_batch_nulls_and_ohlc(batch: pa.RecordBatch | pa.Table) -> None:
    for field in PARQUET_SCHEMA:
        if not field.nullable and batch[field.name].null_count > 0:
            raise ParquetVerificationError(
                f"Non-nullable column {field.name!r} contains {batch[field.name].null_count} nulls"
            )
    for col_name in _FLOAT_NON_NULL_CHECK_COLS:
        col = batch[col_name]
        if pc.any(pc.is_nan(col)).as_py():
            raise ParquetVerificationError(f"Column {col_name!r} contains NaN")
        if not pc.all(pc.is_finite(col)).as_py():
            raise ParquetVerificationError(f"Column {col_name!r} contains +/-Inf")


def _normalize_shard_for_merge(table: pa.Table) -> pa.Table:
    """Validate shard content and ensure strictly ascending unique timestamps."""
    _validate_batch_nulls_and_ohlc(table)
    if table.num_rows <= 1:
        return table

    ts_i64 = table["timestamp"].cast(pa.int64()).combine_chunks()
    prev = ts_i64.slice(0, len(ts_i64) - 1)
    curr = ts_i64.slice(1, len(ts_i64) - 1)
    is_strictly_sorted = pc.all(pc.greater(curr, prev)).as_py()
    if is_strictly_sorted:
        return table

    # Keep last row per timestamp, sorted ascending.
    last_idx_by_ts: dict[int, int] = {}
    for idx, ts_val in enumerate(ts_i64.to_pylist()):
        last_idx_by_ts[int(ts_val)] = idx
    take_indices = [last_idx_by_ts[k] for k in sorted(last_idx_by_ts.keys())]
    return table.take(take_indices)


def verify_staging_shards_complete(
    staging_dir: Path,
    done_contracts: Sequence[ContractRecord],
) -> list[int]:
    """Return ``contract_id`` list for any missing, unreadable, or count-mismatched LZ4 shards."""
    bad_contract_ids: list[int] = []
    staging_root = Path(staging_dir)

    for idx, contract in enumerate(done_contracts):
        if contract.contract_id is None:
            raise ValueError(
                f"ContractRecord {contract.contract_symbol!r} is missing contract_id for shard audit"
            )
        shard_path = shard_path_for_contract(staging_root, contract)
        if not shard_path.is_file() or shard_path.stat().st_size == 0:
            bad_contract_ids.append(int(contract.contract_id))
            continue

        table: Optional[pa.Table] = None
        try:
            table = feather.read_table(shard_path)
            if not table.schema.equals(PARQUET_SCHEMA):
                bad_contract_ids.append(int(contract.contract_id))
                continue
            if table.num_rows != int(contract.row_count) or table.num_rows == 0:
                bad_contract_ids.append(int(contract.contract_id))
                continue
            _validate_batch_nulls_and_ohlc(table)
            sym_ok = pc.all(pc.equal(table["contract_symbol"], contract.contract_symbol)).as_py()
            if not sym_ok:
                bad_contract_ids.append(int(contract.contract_id))
        except Exception:
            bad_contract_ids.append(int(contract.contract_id))
        finally:
            if table is not None:
                del table
            if (idx + 1) % 32 == 0:
                pa.default_memory_pool().release_unused()

    pa.default_memory_pool().release_unused()
    return bad_contract_ids


def _check_batch_strict_sort_order(batch: pa.RecordBatch, ts_i64: pa.Array) -> None:
    n = batch.num_rows
    if n <= 1:
        return

    sort_arrays: list[pa.Array] = [
        batch["instrument_type"],
        batch["right"],
        batch["strike"],
        batch["contract_symbol"],
        ts_i64,
    ]
    eq_so_far: Optional[pa.Array] = None

    for idx, arr in enumerate(sort_arrays):
        prev = arr.slice(0, n - 1)
        curr = arr.slice(1, n - 1)
        lt = pc.less(curr, prev)
        eq = pc.equal(curr, prev)
        if eq_so_far is None:
            if pc.any(lt).as_py():
                raise ParquetVerificationError(f"Parquet sort order violated on column {_SORT_COL_NAMES[idx]!r}")
            eq_so_far = eq
        else:
            if pc.any(pc.and_(eq_so_far, lt)).as_py():
                raise ParquetVerificationError(f"Parquet sort order violated on column {_SORT_COL_NAMES[idx]!r}")
            eq_so_far = pc.and_(eq_so_far, eq)
        if not pc.any(eq_so_far).as_py():
            return

    if eq_so_far is not None and pc.any(eq_so_far).as_py():
        raise ParquetVerificationError("Duplicate (contract_symbol, timestamp) row detected during Parquet verification")


def _extract_sort_key(batch: pa.RecordBatch, ts_i64: pa.Array, index: int) -> tuple[str, str, float, str, int]:
    return (
        str(batch["instrument_type"][index].as_py()),
        str(batch["right"][index].as_py()),
        float(batch["strike"][index].as_py()),
        str(batch["contract_symbol"][index].as_py()),
        int(ts_i64[index].as_py()),
    )


def _compute_file_sha256(path: Path) -> str:
    hasher = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(1_048_576)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def verify_parquet_streaming(
    path: Path,
    expected_rows: Optional[int] = None,
    *,
    expected_contracts: Optional[Iterable[str]] = None,
) -> dict[str, Any]:
    """Stream-verify every compressed Parquet data page with CRC32 checks, schema, OHLC, and sort order."""
    parquet_path = Path(path)
    if not parquet_path.is_file():
        raise ParquetVerificationError(f"Parquet file does not exist: {parquet_path}")

    total_rows = 0
    all_contracts: set[str] = set()
    closed_contracts: set[str] = set()
    active_contract: Optional[str] = None
    prev_last_key: Optional[tuple[str, str, float, str, int]] = None
    bucket_set: set[int] = set()

    try:
        with pq.ParquetFile(str(parquet_path), page_checksum_verification=True, pre_buffer=False) as pf:
            if not pf.schema_arrow.equals(PARQUET_SCHEMA):
                raise ParquetVerificationError(
                    f"Schema mismatch in {parquet_path}: expected {PARQUET_SCHEMA!r}, got {pf.schema_arrow!r}"
                )
            metadata_rows = int(pf.metadata.num_rows)
            format_version = str(pf.metadata.format_version)
            num_row_groups = int(pf.metadata.num_row_groups)

            for batch in pf.iter_batches(batch_size=65_536, use_threads=False):
                if batch.num_rows == 0:
                    continue

                _validate_batch_nulls_and_ohlc(batch)
                ts_i64 = batch["timestamp"].cast(pa.int64())

                first_key = _extract_sort_key(batch, ts_i64, 0)
                if prev_last_key is not None and first_key <= prev_last_key:
                    raise ParquetVerificationError(
                        f"Cross-batch sort order or duplicate key violation: {prev_last_key!r} -> {first_key!r}"
                    )
                _check_batch_strict_sort_order(batch, ts_i64)
                prev_last_key = _extract_sort_key(batch, ts_i64, batch.num_rows - 1)

                # Guard against a contract symbol reappearing non-contiguously.
                sym_col = batch["contract_symbol"]
                if batch.num_rows > 1:
                    prev_s = sym_col.slice(0, batch.num_rows - 1)
                    curr_s = sym_col.slice(1, batch.num_rows - 1)
                    trans_indices = pc.indices_nonzero(pc.not_equal(prev_s, curr_s)).to_pylist()
                    run_starts = [0, *(int(idx) + 1 for idx in trans_indices)]
                else:
                    run_starts = [0]

                for start_idx in run_starts:
                    sym = str(sym_col[start_idx].as_py())
                    if active_contract is not None and sym != active_contract:
                        closed_contracts.add(active_contract)
                        if sym in closed_contracts:
                            raise ParquetVerificationError(
                                f"Contract {sym!r} appeared non-contiguously in Parquet stream"
                            )
                    elif sym in closed_contracts:
                        raise ParquetVerificationError(
                            f"Contract {sym!r} appeared non-contiguously in Parquet stream"
                        )
                    active_contract = sym
                    all_contracts.add(sym)

                # Half-hour UTC buckets align identically with IST 00:00 boundaries (+05:30 = 11 * 30m).
                buckets = pc.unique(pc.divide(ts_i64, _HALF_HOUR_MS)).to_pylist()
                bucket_set.update(int(b) for b in buckets if b is not None)
                total_rows += int(batch.num_rows)
                del ts_i64, sym_col, batch
                if total_rows % (65_536 * 16) == 0:
                    pa.default_memory_pool().release_unused()
    except ParquetVerificationError:
        raise
    except (OSError, pa.ArrowException, ValueError) as exc:
        raise ParquetVerificationError(f"Parquet verification failed for {parquet_path}: {exc}") from exc

    if total_rows <= 0:
        raise ParquetVerificationError(f"Parquet file {parquet_path} contains 0 rows")
    if total_rows != metadata_rows:
        raise ParquetVerificationError(
            f"Parquet decoded row count {total_rows} disagrees with footer metadata {metadata_rows}"
        )
    if expected_rows is not None and total_rows != int(expected_rows):
        raise ParquetVerificationError(
            f"Parquet row count {total_rows} disagrees with expected {expected_rows}"
        )
    if expected_contracts is not None:
        expected_set = set(expected_contracts)
        if all_contracts != expected_set:
            raise ParquetVerificationError(
                f"Parquet contract set mismatch: missing={sorted(expected_set - all_contracts)}, "
                f"extra={sorted(all_contracts - expected_set)}"
            )

    trading_dates = sorted(
        {
            datetime.fromtimestamp(bucket * 1800, tz=IST_TIMEZONE).date().isoformat()
            for bucket in bucket_set
        }
    )
    file_size_bytes = int(parquet_path.stat().st_size)
    sha256_hex = _compute_file_sha256(parquet_path)

    return {
        "path": str(parquet_path),
        "total_rows": total_rows,
        "file_size_bytes": file_size_bytes,
        "sha256": sha256_hex,
        "unique_contracts": len(all_contracts),
        "contracts": sorted(all_contracts),
        "trading_dates": trading_dates,
        "format_version": format_version,
        "num_row_groups": num_row_groups,
    }


verify_parquet_file = verify_parquet_streaming


def finalize_expiry_parquet_streaming(
    staging_dir: Path,
    contracts: Sequence[ContractRecord],
    target_path: Path,
    zstd_level: int = 9,
    row_group_size: int = 131072,
) -> tuple[int, int, str, list[str]]:
    """Stream-merge contract staging shards into a sorted, Zstd-compressed, CRC32-verified Parquet file."""
    if row_group_size < 1:
        raise ValueError(f"row_group_size must be >= 1, got {row_group_size}")

    staging_root = Path(staging_dir)
    dst_path = Path(target_path)

    merge_contracts = [
        c
        for c in contracts
        if c.status not in (ContractStatus.NO_DATA, ContractStatus.INVALID_PARAM)
    ]
    if not merge_contracts:
        raise InvalidCandleDataError("No contracts with data provided for Parquet finalization")

    ordered_contracts = sorted(
        merge_contracts,
        key=lambda c: (c.instrument_type.value, c.right.value, float(c.strike), c.contract_symbol),
    )

    seen_symbols: set[str] = set()
    for contract in ordered_contracts:
        if contract.contract_symbol in seen_symbols:
            raise ValueError(f"Duplicate contract_symbol in finalization batch: {contract.contract_symbol!r}")
        seen_symbols.add(contract.contract_symbol)

    dst_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dst_path.parent / f".{dst_path.name}.{uuid.uuid4().hex[:8]}.tmp"
    sorting_columns = pq.SortingColumn.from_ordering(PARQUET_SCHEMA, SORT_ORDER)

    written_rows = 0
    buffer_tables: list[pa.Table] = []
    buffer_rows = 0

    try:
        with pq.ParquetWriter(
            str(tmp_path),
            PARQUET_SCHEMA,
            version="2.6",
            data_page_version="1.0",
            compression="zstd",
            compression_level=int(zstd_level),
            use_dictionary=DICTIONARY_COLUMNS,
            column_encoding=COLUMN_ENCODING,
            write_statistics=True,
            write_page_index=True,
            write_page_checksum=True,
            sorting_columns=sorting_columns,
        ) as writer:
            for shard_idx, contract in enumerate(ordered_contracts):
                shard_path = shard_path_for_contract(staging_root, contract)
                if not shard_path.is_file():
                    raise FileNotFoundError(f"Missing staging shard for {contract.contract_symbol!r}: {shard_path}")

                shard_table = feather.read_table(shard_path)
                if not shard_table.schema.equals(PARQUET_SCHEMA):
                    raise ParquetVerificationError(
                        f"Staging shard schema mismatch for {contract.contract_symbol!r}"
                    )
                if contract.status == ContractStatus.DONE and contract.row_count > 0:
                    if shard_table.num_rows != int(contract.row_count):
                        raise ParquetVerificationError(
                            f"Staging shard row_count mismatch for {contract.contract_symbol!r}: "
                            f"shard={shard_table.num_rows}, db={contract.row_count}"
                        )

                normalized = _normalize_shard_for_merge(shard_table)
                del shard_table

                norm_offset = 0
                norm_total = int(normalized.num_rows)

                # Fill exact single row_group_size boundary before slicing remaining full row groups directly.
                if buffer_rows > 0 and buffer_rows + norm_total >= row_group_size:
                    take_n = row_group_size - buffer_rows
                    head_slice = normalized.slice(0, take_n)
                    buffer_tables.append(head_slice)
                    rg_table = pa.concat_tables(buffer_tables)
                    buffer_tables.clear()
                    buffer_rows = 0
                    writer.write_table(rg_table, row_group_size=row_group_size)
                    written_rows += int(rg_table.num_rows)
                    del head_slice, rg_table
                    norm_offset = take_n
                    pa.default_memory_pool().release_unused()

                while norm_total - norm_offset >= row_group_size:
                    rg_slice = normalized.slice(norm_offset, row_group_size)
                    writer.write_table(rg_slice, row_group_size=row_group_size)
                    written_rows += int(rg_slice.num_rows)
                    del rg_slice
                    norm_offset += row_group_size
                    pa.default_memory_pool().release_unused()

                if norm_offset < norm_total:
                    rem_slice = normalized.slice(norm_offset, norm_total - norm_offset)
                    buffer_tables.append(rem_slice)
                    buffer_rows += int(rem_slice.num_rows)
                    del rem_slice

                del normalized
                if (shard_idx + 1) % 32 == 0:
                    gc.collect()
                    pa.default_memory_pool().release_unused()

            if buffer_rows > 0:
                tail = pa.concat_tables(buffer_tables) if len(buffer_tables) > 1 else buffer_tables[0]
                buffer_tables.clear()
                writer.write_table(tail, row_group_size=row_group_size)
                written_rows += int(tail.num_rows)
                del tail
                gc.collect()
                pa.default_memory_pool().release_unused()

        verify_info = verify_parquet_streaming(
            tmp_path,
            expected_rows=written_rows,
            expected_contracts=seen_symbols,
        )
        _fsync_file(tmp_path)
        atomic_replace_with_retry(tmp_path, dst_path, retries=5)
        pa.default_memory_pool().release_unused()

        return (
            int(verify_info["total_rows"]),
            int(verify_info["file_size_bytes"]),
            str(verify_info["sha256"]),
            list(verify_info["trading_dates"]),
        )
    finally:
        tmp_path.unlink(missing_ok=True)


def finalize_expiry(
    db: StateDB,
    config: AppConfig,
    underlying: UnderlyingRecord,
    expiry: ExpiryRecord,
    *,
    staging_dir: Optional[Path] = None,
    target_path: Optional[Path] = None,
) -> bool:
    """Audit shards, stream-merge Parquet, commit FINALIZED state, and clean up staging."""
    if expiry.expiry_id is None:
        raise ValueError(f"ExpiryRecord for {expiry.expiry_date!r} is missing expiry_id")

    expiry_id = int(expiry.expiry_id)
    non_terminal = db.get_contracts_for_expiry(
        expiry_id,
        [ContractStatus.PENDING, ContractStatus.IN_PROGRESS, ContractStatus.FAILED],
    )
    if non_terminal:
        raise ParquetWriterError(
            f"Cannot finalize expiry {expiry_id}: {len(non_terminal)} contract(s) still non-terminal"
        )

    done_contracts = db.get_contracts_for_expiry(expiry_id, [ContractStatus.DONE])
    sdir = Path(staging_dir) if staging_dir is not None else expiry_staging_dir(config.staging_dir, expiry_id)

    if not done_contracts:
        db.mark_expiry_empty(expiry_id)
        shutil.rmtree(sdir, ignore_errors=True)
        pa.default_memory_pool().release_unused()
        return True

    bad_contract_ids = verify_staging_shards_complete(sdir, done_contracts)
    if bad_contract_ids:
        bad_set = set(bad_contract_ids)
        for contract in done_contracts:
            if contract.contract_id is not None and int(contract.contract_id) in bad_set:
                shard_path_for_contract(sdir, contract).unlink(missing_ok=True)
        db.reset_contracts_to_pending(
            bad_contract_ids,
            error="Missing or corrupt staging shard prior to finalization",
        )
        logger.warning(
            "Aborted finalization for expiry_id=%d; reset %d broken contract(s) to PENDING",
            expiry_id,
            len(bad_contract_ids),
        )
        return False

    dst_path = (
        Path(target_path)
        if target_path is not None
        else build_expiry_parquet_path(config.data_root, underlying, expiry.expiry_date)
    )
    total_rows, file_size_bytes, sha256_hex, trading_dates = finalize_expiry_parquet_streaming(
        sdir,
        done_contracts,
        dst_path,
        zstd_level=config.parquet_zstd_level,
        row_group_size=config.parquet_row_group_size,
    )

    try:
        rel_parquet_path = dst_path.relative_to(config.parquet_dir).as_posix()
    except ValueError:
        rel_parquet_path = dst_path.as_posix()

    db.mark_expiry_finalized(
        expiry_id=expiry_id,
        parquet_path=rel_parquet_path,
        total_rows=total_rows,
        file_size_bytes=file_size_bytes,
        sha256=sha256_hex,
        trading_dates=trading_dates,
    )

    # Delete LZ4 staging shards ONLY after SQLite commits FINALIZED cleanly.
    shutil.rmtree(sdir, ignore_errors=True)
    db.checkpoint_wal_truncate()
    gc.collect()
    pa.default_memory_pool().release_unused()
    return True
