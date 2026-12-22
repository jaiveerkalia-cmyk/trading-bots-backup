"""Gate 3 benchmark: Compare Zstd compression levels (6 vs 9 vs 12) on Parquet files."""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import random
import sys
import tempfile
import time
from typing import Any, Optional, Sequence

import pyarrow as pa
import pyarrow.parquet as pq

from src.parquet_writer import (
    COLUMN_ENCODING,
    DICTIONARY_COLUMNS,
    PARQUET_SCHEMA,
    SORT_ORDER,
    configure_arrow_runtime,
    verify_parquet_streaming,
)

_BYTES_PER_MIB = 1024.0 * 1024.0
_IST_TZ = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")


def _get_peak_rss_mb() -> float:
    """Return process peak RSS in MiB across Linux/Windows with Arrow fallback."""
    try:
        import resource  # POSIX only

        ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        # Linux reports KiB; macOS reports bytes.
        divisor = (1024.0 * 1024.0) if sys.platform == "darwin" else 1024.0
        if ru > 0:
            return float(ru) / divisor
    except Exception:
        pass

    if os.name == "nt":
        try:
            import ctypes
            from ctypes import wintypes

            class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("cb", wintypes.DWORD),
                    ("PageFaultCount", wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            counters = _PROCESS_MEMORY_COUNTERS()
            counters.cb = ctypes.sizeof(counters)
            handle = ctypes.windll.kernel32.GetCurrentProcess()
            if ctypes.windll.psapi.GetProcessMemoryInfo(
                handle, ctypes.byref(counters), counters.cb
            ):
                return float(counters.PeakWorkingSetSize) / _BYTES_PER_MIB
        except Exception:
            pass

    return float(pa.default_memory_pool().max_memory()) / _BYTES_PER_MIB


def generate_synthetic_benchmark_table(
    num_rows: int = 5000,
    seed: int = 42,
) -> pa.Table:
    """Generate a sorted PARQUET_SCHEMA-compliant synthetic expiry table for offline benchmarks."""
    if num_rows < 1:
        raise ValueError(f"num_rows must be >= 1, got {num_rows}")

    rng = random.Random(seed)
    base_ts = int(datetime(2024, 3, 28, 9, 15, tzinfo=_IST_TZ).timestamp())

    contracts = [
        ("NSE:NIFTY24MAR22000CE", "OPT", "CE", 22000.0),
        ("NSE:NIFTY24MAR22000PE", "OPT", "PE", 22000.0),
    ]
    rows_per_contract = max(1, num_rows // len(contracts))

    sym_col: list[str] = []
    inst_col: list[str] = []
    right_col: list[str] = []
    strike_col: list[float] = []
    ts_col: list[int] = []
    open_col: list[float] = []
    high_col: list[float] = []
    low_col: list[float] = []
    close_col: list[float] = []
    vol_col: list[int] = []
    oi_col: list[int] = []
    iv_col: list[float] = []
    delta_col: list[float] = []
    gamma_col: list[float] = []
    theta_col: list[float] = []
    vega_col: list[float] = []

    written = 0
    for idx, (sym, inst, right, strike) in enumerate(contracts):
        count = rows_per_contract if idx == 0 else (num_rows - written)
        price = 180.0 if right == "CE" else 140.0
        oi = 2_500_000
        for step in range(count):
            delta_p = rng.uniform(-1.5, 1.5)
            o = round(max(1.0, price), 2)
            c = round(max(1.0, o + delta_p), 2)
            h = round(max(o, c) + rng.uniform(0.05, 1.2), 2)
            lo = round(max(0.5, min(o, c) - rng.uniform(0.05, 1.2)), 2)
            price = c
            oi += rng.randint(-5000, 5000)

            sym_col.append(sym)
            inst_col.append(inst)
            right_col.append(right)
            strike_col.append(strike)
            ts_col.append(base_ts + step * 60)
            open_col.append(o)
            high_col.append(h)
            low_col.append(lo)
            close_col.append(c)
            vol_col.append(rng.randint(100, 25000))
            oi_col.append(max(0, oi))
            iv_col.append(0.14 + rng.uniform(-0.005, 0.005))
            delta_col.append(0.52 if right == "CE" else -0.48)
            gamma_col.append(0.0012)
            theta_col.append(-12.5)
            vega_col.append(8.4)
            written += 1

    ts_arr = pa.array(ts_col, type=pa.timestamp("s", tz="UTC")).cast(pa.timestamp("ms", tz="Asia/Kolkata"))
    arrays: list[pa.Array] = [
        pa.array(sym_col, type=pa.string()),
        pa.array(inst_col, type=pa.string()),
        pa.array(right_col, type=pa.string()),
        pa.array(strike_col, type=pa.float64()),
        ts_arr,
        pa.array(open_col, type=pa.float64()),
        pa.array(high_col, type=pa.float64()),
        pa.array(low_col, type=pa.float64()),
        pa.array(close_col, type=pa.float64()),
        pa.array(vol_col, type=pa.int64()),
        pa.array(oi_col, type=pa.int64()),
        pa.array(iv_col, type=pa.float32()),
        pa.array(delta_col, type=pa.float32()),
        pa.array(gamma_col, type=pa.float32()),
        pa.array(theta_col, type=pa.float32()),
        pa.array(vega_col, type=pa.float32()),
    ]
    return pa.Table.from_arrays(arrays, schema=PARQUET_SCHEMA)


def benchmark_zstd_levels(
    *,
    input_parquet: Optional[Path] = None,
    levels: Sequence[int] = (6, 9, 12),
    row_group_size: int = 131_072,
    synthetic_rows: int = 5000,
    work_dir: Optional[Path] = None,
) -> list[dict[str, Any]]:
    """Benchmark Zstd compression levels on size, write speed, CRC verify speed, and peak RSS."""
    configure_arrow_runtime()
    if input_parquet is not None:
        source_path = Path(input_parquet)
        if not source_path.is_file():
            raise FileNotFoundError(f"Input Parquet file not found: {source_path}")
        pf = pq.ParquetFile(source_path, pre_buffer=False)
        total_rows = int(pf.metadata.num_rows)
    else:
        synthetic_table = generate_synthetic_benchmark_table(num_rows=synthetic_rows)
        total_rows = int(synthetic_table.num_rows)

    results: list[dict[str, Any]] = []
    sorting_cols = pq.SortingColumn.from_ordering(PARQUET_SCHEMA, SORT_ORDER)

    with tempfile.TemporaryDirectory(dir=str(work_dir) if work_dir is not None else None) as tmp_str:
        tmp_root = Path(tmp_str)
        for level in levels:
            out_path = tmp_root / f"bench_zstd_{int(level)}.parquet"
            write_start = time.perf_counter()
            with pq.ParquetWriter(
                out_path,
                PARQUET_SCHEMA,
                version="2.6",
                data_page_version="1.0",
                compression="zstd",
                compression_level=int(level),
                use_dictionary=DICTIONARY_COLUMNS,
                column_encoding=COLUMN_ENCODING,
                write_statistics=True,
                write_page_index=True,
                write_page_checksum=True,
                sorting_columns=sorting_cols,
            ) as writer:
                if input_parquet is not None:
                    for batch in pq.ParquetFile(input_parquet, pre_buffer=False).iter_batches(
                        batch_size=row_group_size, use_threads=False
                    ):
                        writer.write_table(
                            pa.Table.from_batches([batch], schema=PARQUET_SCHEMA),
                            row_group_size=row_group_size,
                        )
                else:
                    writer.write_table(synthetic_table, row_group_size=row_group_size)
            write_sec = time.perf_counter() - write_start

            verify_start = time.perf_counter()
            info = verify_parquet_streaming(out_path, expected_rows=total_rows)
            verify_sec = time.perf_counter() - verify_start

            size_bytes = int(info["file_size_bytes"])
            results.append(
                {
                    "zstd_level": int(level),
                    "total_rows": total_rows,
                    "size_bytes": size_bytes,
                    "size_mb": round(size_bytes / _BYTES_PER_MIB, 4),
                    "bytes_per_row": round(size_bytes / max(1, total_rows), 3),
                    "write_sec": round(write_sec, 4),
                    "verify_sec": round(verify_sec, 4),
                    "peak_rss_mb": round(_get_peak_rss_mb(), 2),
                }
            )
            out_path.unlink(missing_ok=True)
            pa.default_memory_pool().release_unused()

    return results


def _parse_levels(raw: str) -> list[int]:
    levels = [int(x.strip()) for x in raw.split(",") if x.strip()]
    if not levels:
        raise ValueError("--levels must contain at least one integer")
    for lvl in levels:
        if not 1 <= lvl <= 22:
            raise ValueError(f"Zstd level must be between 1 and 22, got {lvl}")
    return levels


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Gate 3: Benchmark Zstd levels 6 vs 9 vs 12 on Parquet files.")
    parser.add_argument("--input", type=Path, default=None, help="Existing Parquet file to recompress & benchmark.")
    parser.add_argument("--levels", type=str, default="6,9,12", help="Comma-separated Zstd levels (default: 6,9,12).")
    parser.add_argument("--row-group-size", type=int, default=131_072, help="Row group size (default: 131072).")
    parser.add_argument("--synthetic-rows", type=int, default=5000, help="Rows if --input is omitted.")
    parser.add_argument("--output-json", type=Path, default=None, help="Optional path to write JSON metrics.")
    args = parser.parse_args(list(argv) if argv is not None else None)

    levels = _parse_levels(args.levels)
    rows = benchmark_zstd_levels(
        input_parquet=args.input,
        levels=levels,
        row_group_size=int(args.row_group_size),
        synthetic_rows=int(args.synthetic_rows),
    )

    print("level | size_mb  | bytes/row | write_s | verify_s | peak_rss_mb")
    print("------+----------+-----------+---------+----------+------------")
    for r in rows:
        print(
            f"{r['zstd_level']:>5d} | {r['size_mb']:>8.4f} | {r['bytes_per_row']:>9.3f} | "
            f"{r['write_sec']:>7.4f} | {r['verify_sec']:>8.4f} | {r['peak_rss_mb']:>10.2f}"
        )

    if args.output_json is not None:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(json.dumps(rows, indent=2), encoding="utf-8")

    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
