"""Offline unit and compaction tests for Step 7 (src/parquet_writer.py)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import random

import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.parquet as pq
import pytest

from src.config import load_config
from src.models import (
    AssetClass,
    ContractRecord,
    ContractStatus,
    Exchange,
    ExpiryRecord,
    ExpiryStatus,
    InstrumentType,
    OptionRight,
    UnderlyingRecord,
)
from src.parquet_writer import (
    COLUMN_ENCODING,
    DICTIONARY_COLUMNS,
    ContractStagingAccumulator,
    InvalidCandleDataError,
    PARQUET_SCHEMA,
    ParquetVerificationError,
    atomic_replace_with_retry,
    build_expiry_parquet_path,
    configure_arrow_runtime,
    expiry_staging_dir,
    finalize_expiry,
    finalize_expiry_parquet_streaming,
    shard_path_for_contract,
    sweep_orphan_tmp_files,
    verify_parquet_file,
    verify_parquet_streaming,
    verify_staging_shards_complete,
    write_contract_staging_shard,
)
from src.state_db import StateDB

_IST = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")


def _make_config(tmp_path: Path):
    data_root = tmp_path / "archive_data"
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "FYERS_CLIENT_ID=TESTUSER",
                "FYERS_APP_ID=TESTAPP-100",
                "FYERS_SECRET_KEY=SECRET123",
                "FYERS_REDIRECT_URI=https://127.0.0.1/",
                "FYERS_PIN=1234",
                "FYERS_TOTP_KEY=JBSWY3DPEHPK3PXP",
                f"DATA_ROOT={data_root}",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return load_config(env_path=env_file, ensure_dirs=True)


def _seed_underlying_and_expiry(
    db: StateDB,
    *,
    exchange: Exchange = Exchange.NSE,
    asset_class: AssetClass = AssetClass.INDEX,
    root_name: str = "NIFTY",
    api_symbol: str = "NSE:NIFTY50-INDEX",
    expiry_date: str = "2024-01-25",
) -> tuple[UnderlyingRecord, ExpiryRecord]:
    db.upsert_underlyings(
        [
            UnderlyingRecord(
                exchange=exchange,
                asset_class=asset_class,
                root_name=root_name,
                api_symbol=api_symbol,
                priority_tier=1,
                source="FO_MASTER",
            )
        ]
    )
    underlying = db.get_underlyings_for_expiry_scan()[0]
    assert underlying.underlying_id is not None
    db.upsert_expiries(underlying.underlying_id, [expiry_date], [expiry_date])
    expiry = db.get_expiries_needing_contracts()[0]
    return underlying, expiry


def _make_contract(
    expiry_id: int,
    symbol: str,
    inst_type: InstrumentType,
    right: OptionRight,
    strike: float,
    *,
    contract_id: int | None = None,
) -> ContractRecord:
    return ContractRecord(
        expiry_id=expiry_id,
        contract_symbol=symbol,
        instrument_type=inst_type,
        right=right,
        strike=strike,
        supports_greeks=(inst_type == InstrumentType.OPT),
        contract_id=contract_id,
    )


def test_timestamp_ist_zero_double_offset_and_schema(tmp_path: Path) -> None:
    """UTC epoch seconds must cast strictly to Asia/Kolkata without +19800 double shift."""
    configure_arrow_runtime()
    cfg = _make_config(tmp_path)
    sdir = expiry_staging_dir(cfg.staging_dir, 1)

    dt_open = datetime(2024, 1, 25, 9, 15, tzinfo=_IST)
    dt_midnight_prev = datetime(2024, 1, 25, 23, 59, tzinfo=_IST)  # 18:29 UTC same UTC day
    dt_midnight_next = datetime(2024, 1, 26, 0, 5, tzinfo=_IST)    # 18:35 UTC (still 2024-01-25 UTC!)

    contract = _make_contract(1, "NSE:NIFTY24JAN21500CE", InstrumentType.OPT, OptionRight.CE, 21500.0, contract_id=1)
    rows = [
        (int(dt_open.timestamp()), 100.0, 102.0, 99.5, 101.5, 500, 10000, 0.145, 0.52, 0.0012, -12.4, 8.1),
        (int(dt_midnight_prev.timestamp()), 101.5, 103.0, 101.0, 102.0, 200, None, None, None, None, None, None),
        (int(dt_midnight_next.timestamp()), 102.0, 104.0, 101.8, 103.5, 300, 10100, 0.15, 0.53, 0.0011, -12.0, 8.0),
    ]

    shard_path, count, min_ts, max_ts = write_contract_staging_shard(sdir, contract, rows)
    assert count == 3
    assert min_ts == int(dt_open.timestamp())
    assert max_ts == int(dt_midnight_next.timestamp())

    table = feather.read_table(shard_path)
    assert table.schema.equals(PARQUET_SCHEMA)
    assert table.schema.field("timestamp").type == pa.timestamp("ms", tz="Asia/Kolkata")

    ts_ms_list = table["timestamp"].cast(pa.int64()).to_pylist()
    assert ts_ms_list == [
        int(dt_open.timestamp()) * 1000,
        int(dt_midnight_prev.timestamp()) * 1000,
        int(dt_midnight_next.timestamp()) * 1000,
    ]
    assert datetime.fromtimestamp(ts_ms_list[0] / 1000, tz=_IST).strftime("%Y-%m-%d %H:%M") == "2024-01-25 09:15"

    out_parquet = build_expiry_parquet_path(
        cfg.data_root,
        UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER"),
        "2024-01-25",
    )
    total_rows, _, _, trading_dates = finalize_expiry_parquet_streaming(sdir, [contract], out_parquet)
    assert total_rows == 3
    # Verify IST date bucketing across UTC 18:30 boundary (23:59 IST vs 00:05 IST).
    assert trading_dates == ["2024-01-25", "2024-01-26"]


def test_staging_dedup_nan_null_normalization_and_ohlc_rejection(tmp_path: Path) -> None:
    """Shards must deduplicate timestamps (keep-last), normalize NaN Greeks to null, and reject NaN/Inf OHLC."""
    sdir = tmp_path / "staging"
    contract = _make_contract(1, "NSE:M&M24JAN1600CE", InstrumentType.OPT, OptionRight.CE, 1600.5, contract_id=10)

    t1 = 1706154300
    t2 = 1706154360
    rows = [
        (t2, 50.0, 52.0, 49.0, 51.0, 100, float("nan"), float("nan"), float("inf"), float("-inf"), "", "NaN"),
        (t1, 40.0, 41.0, 39.0, 40.5, 50, 1000, 0.21, 0.45, 0.002, -5.0, 3.2),
        # Duplicate t1 should keep last row (close=42.25)
        (t1, 41.0, 43.0, 40.5, 42.25, 75, 1100, 0.22, 0.46, 0.0021, -5.1, 3.3),
    ]

    shard_path, row_count, min_ts, max_ts = write_contract_staging_shard(sdir, contract, rows)
    assert row_count == 2
    assert (min_ts, max_ts) == (t1, t2)

    tbl = feather.read_table(shard_path)
    assert tbl["timestamp"].cast(pa.int64()).to_pylist() == [t1 * 1000, t2 * 1000]
    assert tbl["close"].to_pylist() == [42.25, 51.0]
    assert tbl["volume"].to_pylist() == [75, 100]
    # All NaN/Inf/blank nullable values at t2 must normalize to Arrow null (None).
    assert tbl["open_interest"].to_pylist() == [1100, None]
    assert tbl["implied_volatility"][1].as_py() is None
    assert tbl["delta"][1].as_py() is None
    assert tbl["gamma"][1].as_py() is None
    assert tbl["theta"][1].as_py() is None
    assert tbl["vega"][1].as_py() is None

    # Reject NaN or Inf in OHLC strictly.
    for bad_close in (float("nan"), float("inf"), float("-inf"), None):
        with pytest.raises(InvalidCandleDataError):
            write_contract_staging_shard(
                sdir,
                contract,
                [(t1, 40.0, 41.0, 39.0, bad_close, 50, None, None, None, None, None, None)],
            )


def test_hive_paths_and_ntfs_guards(tmp_path: Path) -> None:
    """M&M/BAJAJ-AUTO stay verbatim for DuckDB Hive queries; NTFS hazards are neutralized."""
    mm = UnderlyingRecord(Exchange.NSE, AssetClass.STOCK, "M&M", "NSE:M&M-EQ", 4, "FO_MASTER")
    bajaj = UnderlyingRecord(Exchange.NSE, AssetClass.STOCK, "BAJAJ-AUTO", "NSE:BAJAJ-AUTO-EQ", 4, "FO_MASTER")
    reserved = UnderlyingRecord(Exchange.BSE, AssetClass.STOCK, "CON", "BSE:CON-A", 5, "FO_MASTER")
    illegal = UnderlyingRecord(Exchange.MCX, AssetClass.COMMODITY, "GOLD:BAR/1", "MCX:GOLD", 3, "FO_MASTER")

    p_mm = build_expiry_parquet_path(tmp_path, mm, "2024-01-25")
    assert p_mm == tmp_path / "parquet" / "exchange=NSE" / "asset_class=STOCK" / "underlying=M&M" / "year=2024" / "expiry=2024-01-25.parquet"

    p_bajaj = build_expiry_parquet_path(tmp_path, bajaj, "2024-01-25")
    assert "underlying=BAJAJ-AUTO" in p_bajaj.parts

    p_reserved = build_expiry_parquet_path(tmp_path, reserved, "2024-01-25")
    assert "underlying=CON_" in p_reserved.parts

    p_illegal = build_expiry_parquet_path(tmp_path, illegal, "2024-01-25")
    assert "underlying=GOLD_BAR_1" in p_illegal.parts


def test_end_to_end_finalize_expiry_and_compaction_metadata(tmp_path: Path) -> None:
    """Full finalize_expiry must sort canonically, enforce encodings, pass CRC/parity, and clean staging after SQLite."""
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    try:
        underlying, expiry = _seed_underlying_and_expiry(db)
        assert expiry.expiry_id is not None

        # Insert contracts in intentionally scrambled order (PE, FUT, CE high strike, CE low fractional strike).
        specs = [
            ("NSE:NIFTY24JAN21500PE", InstrumentType.OPT, OptionRight.PE, 21500.0),
            ("NSE:NIFTY24JANFUT", InstrumentType.FUT, OptionRight.XX, 0.0),
            ("NSE:NIFTY24JAN21600CE", InstrumentType.OPT, OptionRight.CE, 21600.0),
            ("NSE:NIFTY24JAN21500.5CE", InstrumentType.OPT, OptionRight.CE, 21500.5),
            ("NSE:NIFTY24JAN21999CE", InstrumentType.OPT, OptionRight.CE, 21999.0),  # NO_DATA contract
        ]
        db.mark_expiry_contracts_fetched(
            expiry.expiry_id,
            [_make_contract(expiry.expiry_id, s, it, r, k) for s, it, r, k in specs],
        )
        contracts = {
            c.contract_symbol: c
            for c in db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.PENDING])
        }

        sdir = expiry_staging_dir(cfg.staging_dir, expiry.expiry_id)
        base_ts = int(datetime(2024, 1, 25, 9, 15, tzinfo=_IST).timestamp())
        total_written = 0

        for sym, inst, right, _ in specs:
            rec = contracts[sym]
            assert rec.contract_id is not None
            if sym.endswith("21999CE"):
                db.update_contract_status(rec.contract_id, ContractStatus.NO_DATA, chunks_fetched=1)
                continue

            # 40 bars each -> 160 rows total; force multiple row groups with row_group_size=64.
            bars = [
                (
                    base_ts + i * 60,
                    100.0 + i * 0.25,
                    101.0 + i * 0.25,
                    99.5 + i * 0.25,
                    100.5 + i * 0.25,
                    1000 + i * 15,
                    50000 + i * 100,
                    0.18 if inst == InstrumentType.OPT else None,
                    0.50 if inst == InstrumentType.OPT else None,
                    0.002 if inst == InstrumentType.OPT else None,
                    -10.0 if inst == InstrumentType.OPT else None,
                    7.5 if inst == InstrumentType.OPT else None,
                )
                for i in range(40)
            ]
            _, cnt, min_ts, max_ts = write_contract_staging_shard(sdir, rec, bars)
            db.update_contract_status(
                rec.contract_id,
                ContractStatus.DONE,
                row_count=cnt,
                min_ts=min_ts,
                max_ts=max_ts,
                chunks_fetched=1,
            )
            total_written += cnt

        # Adjust row_group_size cleanly to exercise multi-row-group streaming flush.
        cfg_small_rg = cfg.__class__(**{**cfg.__dict__, "parquet_row_group_size": 64})
        assert finalize_expiry(db, cfg_small_rg, underlying, expiry) is True

        # Staging directory must be deleted ONLY after FINALIZED commit.
        assert not sdir.exists()
        fin_exp = db.get_expiry_by_id(expiry.expiry_id)
        assert fin_exp is not None
        assert fin_exp.status == ExpiryStatus.FINALIZED
        assert fin_exp.total_rows == total_written
        assert db.verify_expiry_row_parity(expiry.expiry_id) is True
        assert fin_exp.parquet_path is not None
        final_path = cfg.parquet_dir / fin_exp.parquet_path
        assert final_path.is_file()
        assert fin_exp.file_size_bytes == final_path.stat().st_size
        assert fin_exp.sha256 == hashlib.sha256(final_path.read_bytes()).hexdigest()
        assert json.loads(fin_exp.trading_dates_json or "[]") == ["2024-01-25"]

        # Strict Compaction Metadata Verification across ALL 16 columns.
        with pq.ParquetFile(final_path, page_checksum_verification=True, pre_buffer=False) as pf:
            md = pf.metadata
            assert md.format_version == "2.6"
            assert md.num_row_groups >= 2
            assert md.row_group(0).sorting_columns is not None
            assert len(md.row_group(0).sorting_columns) == 5

            rg0 = md.row_group(0)
            float_cols = {"open", "high", "low", "close", "implied_volatility", "delta", "gamma", "theta", "vega"}
            int_ts_cols = {"timestamp", "volume", "open_interest"}
            dict_cols = {"contract_symbol", "instrument_type", "right", "strike"}

            for col_idx in range(md.num_columns):
                cm = rg0.column(col_idx)
                name = cm.path_in_schema
                assert cm.compression == "ZSTD"
                encs = set(cm.encodings)

                if name in dict_cols:
                    assert cm.has_dictionary_page is True, f"{name} must use dictionary encoding"
                    assert "RLE_DICTIONARY" in encs or "PLAIN_DICTIONARY" in encs
                elif name in float_cols:
                    assert cm.has_dictionary_page is False, f"{name} must NOT use dictionary encoding"
                    assert "BYTE_STREAM_SPLIT" in encs, f"{name} expected BYTE_STREAM_SPLIT, got {encs}"
                elif name in int_ts_cols:
                    assert cm.has_dictionary_page is False, f"{name} must NOT use dictionary encoding"
                    assert "DELTA_BINARY_PACKED" in encs, f"{name} expected DELTA_BINARY_PACKED, got {encs}"
                else:
                    raise AssertionError(f"Unexpected column {name!r}")

        # Verify canonical order in the read-back Arrow table: FUT -> OPT CE 21500.5 -> OPT CE 21600 -> OPT PE 21500.
        out_tbl = pq.read_table(final_path)
        unique_order: list[str] = []
        for sym in out_tbl["contract_symbol"].to_pylist():
            if not unique_order or unique_order[-1] != sym:
                unique_order.append(sym)
        assert unique_order == [
            "NSE:NIFTY24JANFUT",
            "NSE:NIFTY24JAN21500.5CE",
            "NSE:NIFTY24JAN21600CE",
            "NSE:NIFTY24JAN21500PE",
        ]
    finally:
        db.close()


def test_ab_compaction_benchmark_vs_default_snappy(tmp_path: Path) -> None:
    """Zstd-9 + explicit column encodings + sort must shrink a realistic ~6k-row expiry by >= 30% vs Snappy."""
    rng = random.Random(42)
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    try:
        underlying, expiry = _seed_underlying_and_expiry(db)
        assert expiry.expiry_id is not None

        contract_specs = []
        for idx, strike in enumerate(range(21000, 21800, 100)):  # 8 CE + 8 PE = 16 contracts * 375 bars = 6,000 rows
            contract_specs.append((f"NSE:NIFTY24JAN{strike}CE", InstrumentType.OPT, OptionRight.CE, float(strike)))
            contract_specs.append((f"NSE:NIFTY24JAN{strike}PE", InstrumentType.OPT, OptionRight.PE, float(strike)))
        assert len(contract_specs) == 16

        db.mark_expiry_contracts_fetched(
            expiry.expiry_id,
            [_make_contract(expiry.expiry_id, s, it, r, k) for s, it, r, k in contract_specs],
        )
        contracts_map = {
            c.contract_symbol: c
            for c in db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.PENDING])
        }

        sdir = expiry_staging_dir(cfg.staging_dir, expiry.expiry_id)
        base_ts = int(datetime(2024, 1, 25, 9, 15, tzinfo=_IST).timestamp())
        shard_tables: list[pa.Table] = []

        for sym, inst, right, strike in contract_specs:
            rec = contracts_map[sym]
            assert rec.contract_id is not None
            price = max(10.0, 250.0 - abs(strike - 21400.0) * 0.25)
            oi = 1_500_000
            iv = 0.165
            delta = 0.50 if right == OptionRight.CE else -0.50
            gamma = 0.0018
            theta = -14.2
            vega = 8.4

            bars = []
            for bar_idx in range(375):  # full 1m NSE session
                step = rng.uniform(-0.85, 0.85)
                o = round(price, 2)
                c = round(max(0.5, price + step), 2)
                h = round(max(o, c) + rng.uniform(0.05, 0.45), 2)
                l = round(max(0.05, min(o, c) - rng.uniform(0.05, 0.45)), 2)
                vol = rng.randint(500, 12000)
                oi = max(0, oi + rng.randint(-1500, 2000))
                iv = max(0.05, iv + rng.uniform(-0.0005, 0.0005))
                delta += rng.uniform(-0.002, 0.002)
                gamma = max(0.0001, gamma + rng.uniform(-0.00002, 0.00002))
                theta += rng.uniform(-0.05, 0.05)
                vega += rng.uniform(-0.02, 0.02)
                price = c
                bars.append((base_ts + bar_idx * 60, o, h, l, c, vol, oi, iv, delta, gamma, theta, vega))

            shard_path, cnt, min_ts, max_ts = write_contract_staging_shard(sdir, rec, bars)
            shard_tables.append(feather.read_table(shard_path))
            db.update_contract_status(
                rec.contract_id,
                ContractStatus.DONE,
                row_count=cnt,
                min_ts=min_ts,
                max_ts=max_ts,
                chunks_fetched=1,
            )

        raw_combined = pa.concat_tables(shard_tables)
        assert raw_combined.num_rows == 6000
        snappy_path = tmp_path / "baseline_snappy.parquet"
        pq.write_table(raw_combined, snappy_path, compression="snappy")

        assert finalize_expiry(db, cfg, underlying, expiry) is True
        fin_exp = db.get_expiry_by_id(expiry.expiry_id)
        assert fin_exp is not None and fin_exp.parquet_path is not None
        final_path = cfg.parquet_dir / fin_exp.parquet_path

        snappy_bytes = snappy_path.stat().st_size
        final_bytes = final_path.stat().st_size
        assert final_bytes <= int(snappy_bytes * 0.70), (
            f"Expected >=30% compaction savings vs Snappy; snappy={snappy_bytes}, final={final_bytes}"
        )

        # Verify dictionary scoping remained strictly limited to DICTIONARY_COLUMNS.
        with pq.ParquetFile(final_path, page_checksum_verification=True, pre_buffer=False) as pf:
            rg0 = pf.metadata.row_group(0)
            dict_cols_actual = [
                rg0.column(i).path_in_schema
                for i in range(pf.metadata.num_columns)
                if rg0.column(i).has_dictionary_page
            ]
            assert dict_cols_actual == DICTIONARY_COLUMNS
            for i in range(pf.metadata.num_columns):
                cm = rg0.column(i)
                name = cm.path_in_schema
                if name in COLUMN_ENCODING:
                    assert COLUMN_ENCODING[name] in set(cm.encodings)
    finally:
        db.close()


def test_corrupted_data_page_1_byte_flip_caught_by_crc32(tmp_path: Path) -> None:
    """Flipping 1 bit inside a compressed data page must fail verify_parquet_file() via CRC32 even if metadata reads."""
    cfg = _make_config(tmp_path)
    sdir = expiry_staging_dir(cfg.staging_dir, 9)
    contract = _make_contract(9, "NSE:NIFTY24JAN21500CE", InstrumentType.OPT, OptionRight.CE, 21500.0, contract_id=1)

    base_ts = int(datetime(2024, 1, 25, 9, 15, tzinfo=_IST).timestamp())
    bars = [
        (base_ts + i * 60, 100.0 + i * 0.1, 101.0 + i * 0.1, 99.0 + i * 0.1, 100.5 + i * 0.1, 1000 + i, 50000 + i, 0.18, 0.5, 0.001, -9.0, 7.0)
        for i in range(500)
    ]
    write_contract_staging_shard(sdir, contract, bars)

    parquet_path = tmp_path / "corrupt_crc.parquet"
    finalize_expiry_parquet_streaming(sdir, [contract], parquet_path)

    # Locate interior byte inside compressed data payload of 'close' column (index 8).
    with pq.ParquetFile(parquet_path, page_checksum_verification=True, pre_buffer=False) as pf:
        cm = pf.metadata.row_group(0).column(8)
        assert cm.path_in_schema == "close"
        chunk_start = cm.dictionary_page_offset if cm.has_dictionary_page else cm.data_page_offset
        chunk_end = chunk_start + cm.total_compressed_size
        flip_offset = (cm.data_page_offset + chunk_end) // 2

    corrupted = bytearray(parquet_path.read_bytes())
    corrupted[flip_offset] ^= 0x01
    parquet_path.write_bytes(corrupted)

    # Footer metadata alone still reads cleanly!
    md = pq.read_metadata(parquet_path)
    assert md.num_rows == 500

    # Bit-level verifier MUST catch CRC32 failure!
    with pytest.raises(ParquetVerificationError, match="(?i)crc|checksum|integrity|failed"):
        verify_parquet_file(parquet_path)


def test_verifier_detects_out_of_order_and_duplicate_rows(tmp_path: Path) -> None:
    """verify_parquet_streaming must fail on unsorted rows or duplicate (contract_symbol, timestamp) pairs."""
    base_ts = int(datetime(2024, 1, 25, 9, 15, tzinfo=_IST).timestamp())
    ts_col = pa.array([base_ts + 60, base_ts], type=pa.timestamp("s", tz="UTC")).cast(
        pa.timestamp("ms", tz="Asia/Kolkata")
    )

    unsorted = pa.table(
        {
            "contract_symbol": pa.array(["NSE:NIFTY24JANFUT", "NSE:NIFTY24JANFUT"], type=pa.string()),
            "instrument_type": pa.array(["FUT", "FUT"], type=pa.string()),
            "right": pa.array(["XX", "XX"], type=pa.string()),
            "strike": pa.array([0.0, 0.0], type=pa.float64()),
            "timestamp": ts_col,
            "open": pa.array([21500.0, 21501.0], type=pa.float64()),
            "high": pa.array([21505.0, 21506.0], type=pa.float64()),
            "low": pa.array([21495.0, 21499.0], type=pa.float64()),
            "close": pa.array([21502.0, 21503.0], type=pa.float64()),
            "volume": pa.array([1000, 1200], type=pa.int64()),
            "open_interest": pa.array([50000, 50100], type=pa.int64()),
            "implied_volatility": pa.array([None, None], type=pa.float32()),
            "delta": pa.array([None, None], type=pa.float32()),
            "gamma": pa.array([None, None], type=pa.float32()),
            "theta": pa.array([None, None], type=pa.float32()),
            "vega": pa.array([None, None], type=pa.float32()),
        },
        schema=PARQUET_SCHEMA,
    )
    bad_order_path = tmp_path / "unsorted.parquet"
    pq.write_table(unsorted, bad_order_path, version="2.6", data_page_version="1.0", write_page_checksum=True)
    with pytest.raises(ParquetVerificationError, match="(?i)sort order"):
        verify_parquet_streaming(bad_order_path)

    dup_ts = pa.array([base_ts, base_ts], type=pa.timestamp("s", tz="UTC")).cast(
        pa.timestamp("ms", tz="Asia/Kolkata")
    )
    dup_tbl = unsorted.set_column(4, "timestamp", dup_ts)
    dup_path = tmp_path / "duplicate.parquet"
    pq.write_table(dup_tbl, dup_path, version="2.6", data_page_version="1.0", write_page_checksum=True)
    with pytest.raises(ParquetVerificationError, match="(?i)duplicate"):
        verify_parquet_streaming(dup_path)

    good_ts = pa.array([base_ts, base_ts + 60], type=pa.timestamp("s", tz="UTC")).cast(
        pa.timestamp("ms", tz="Asia/Kolkata")
    )
    nan_tbl = unsorted.set_column(4, "timestamp", good_ts).set_column(
        8, "close", pa.array([21502.0, float("nan")], type=pa.float64())
    )
    nan_path = tmp_path / "nan_ohlc.parquet"
    pq.write_table(nan_tbl, nan_path, version="2.6", data_page_version="1.0", write_page_checksum=True)
    with pytest.raises(ParquetVerificationError, match="(?i)nan"):
        verify_parquet_streaming(nan_path)

    inf_tbl = unsorted.set_column(4, "timestamp", good_ts).set_column(
        6, "high", pa.array([21505.0, float("inf")], type=pa.float64())
    )
    inf_path = tmp_path / "inf_ohlc.parquet"
    pq.write_table(inf_tbl, inf_path, version="2.6", data_page_version="1.0", write_page_checksum=True)
    with pytest.raises(ParquetVerificationError, match="(?i)inf"):
        verify_parquet_streaming(inf_path)


def test_missing_or_mismatched_shard_resets_only_broken_contracts(tmp_path: Path) -> None:
    """Broken shards must reset ONLY affected contracts back to PENDING and keep expiry unfinalized."""
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    try:
        underlying, expiry = _seed_underlying_and_expiry(db)
        assert expiry.expiry_id is not None

        c_specs = [
            ("NSE:NIFTY24JAN21400CE", InstrumentType.OPT, OptionRight.CE, 21400.0),
            ("NSE:NIFTY24JAN21500CE", InstrumentType.OPT, OptionRight.CE, 21500.0),
            ("NSE:NIFTY24JAN21600CE", InstrumentType.OPT, OptionRight.CE, 21600.0),
        ]
        db.mark_expiry_contracts_fetched(
            expiry.expiry_id,
            [_make_contract(expiry.expiry_id, s, it, r, k) for s, it, r, k in c_specs],
        )
        contracts = {
            c.contract_symbol: c
            for c in db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.PENDING])
        }

        sdir = expiry_staging_dir(cfg.staging_dir, expiry.expiry_id)
        base_ts = int(datetime(2024, 1, 25, 9, 15, tzinfo=_IST).timestamp())
        for sym, _, _, _ in c_specs:
            rec = contracts[sym]
            assert rec.contract_id is not None
            bars = [
                (base_ts + i * 60, 100.0, 101.0, 99.0, 100.5, 500, 10000, 0.2, 0.5, 0.001, -5.0, 4.0)
                for i in range(10)
            ]
            _, cnt, min_ts, max_ts = write_contract_staging_shard(sdir, rec, bars)
            # Deliberately record wrong row_count on 21500CE and delete 21600CE shard.
            recorded_cnt = cnt + 5 if sym.endswith("21500CE") else cnt
            db.update_contract_status(
                rec.contract_id,
                ContractStatus.DONE,
                row_count=recorded_cnt,
                min_ts=min_ts,
                max_ts=max_ts,
                chunks_fetched=1,
            )

        shard_21600 = shard_path_for_contract(sdir, contracts["NSE:NIFTY24JAN21600CE"])
        shard_21600.unlink()

        done_contracts = db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.DONE])
        bad_ids = verify_staging_shards_complete(sdir, done_contracts)
        assert set(bad_ids) == {
            contracts["NSE:NIFTY24JAN21500CE"].contract_id,
            contracts["NSE:NIFTY24JAN21600CE"].contract_id,
        }

        # finalize_expiry must abort cleanly without deleting remaining staging shards.
        assert finalize_expiry(db, cfg, underlying, expiry) is False

        assert db.get_expiry_by_id(expiry.expiry_id).status != ExpiryStatus.FINALIZED
        healthy_list = db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.DONE])
        pending_list = db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.PENDING])
        assert [c.contract_symbol for c in healthy_list] == ["NSE:NIFTY24JAN21400CE"]
        assert sorted(c.contract_symbol for c in pending_list) == [
            "NSE:NIFTY24JAN21500CE",
            "NSE:NIFTY24JAN21600CE",
        ]
        assert shard_path_for_contract(sdir, contracts["NSE:NIFTY24JAN21400CE"]).is_file()
    finally:
        db.close()


def test_sweep_orphan_tmp_files_and_atomic_replace_retry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Startup sweeper removes nested *.tmp files in staging and parquet; atomic replace retries transient locks."""
    cfg = _make_config(tmp_path)
    (cfg.staging_dir / "expiry_1").mkdir(parents=True, exist_ok=True)
    (cfg.parquet_dir / "exchange=NSE" / "asset_class=INDEX").mkdir(parents=True, exist_ok=True)

    t1 = cfg.staging_dir / "expiry_1" / ".shard.feather.tmp"
    t2 = cfg.parquet_dir / "exchange=NSE" / "asset_class=INDEX" / ".expiry=2024-01-25.parquet.tmp"
    keep1 = cfg.staging_dir / "expiry_1" / "valid.feather"
    keep2 = cfg.parquet_dir / "exchange=NSE" / "asset_class=INDEX" / "real.parquet"
    for p in (t1, t2, keep1, keep2):
        p.write_bytes(b"data")

    removed = sweep_orphan_tmp_files(cfg.parquet_dir, cfg.staging_dir)
    assert removed == 2
    assert not t1.exists() and not t2.exists()
    assert keep1.exists() and keep2.exists()

    # Transient OSError retry on atomic_replace_with_retry
    src = tmp_path / "src.tmp"
    dst = tmp_path / "dst.bin"
    src.write_bytes(b"payload")
    attempts = {"count": 0}
    real_replace = os.replace

    def _flaky_replace(s, d):
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise PermissionError("simulated AV scanner lock")
        real_replace(s, d)

    monkeypatch.setattr(os, "replace", _flaky_replace)
    monkeypatch.setattr("src.parquet_writer.time.sleep", lambda _: None)
    atomic_replace_with_retry(src, dst, retries=5)
    assert attempts["count"] == 3
    assert dst.read_bytes() == b"payload"


def test_staging_preserved_when_sqlite_finalize_commit_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Staging shards must NOT be deleted unless StateDB.mark_expiry_finalized() commits cleanly."""
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    try:
        underlying, expiry = _seed_underlying_and_expiry(db)
        assert expiry.expiry_id is not None
        contract = _make_contract(
            expiry.expiry_id, "NSE:NIFTY24JANFUT", InstrumentType.FUT, OptionRight.XX, 0.0
        )
        db.mark_expiry_contracts_fetched(expiry.expiry_id, [contract])
        rec = db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.PENDING])[0]
        assert rec.contract_id is not None

        sdir = expiry_staging_dir(cfg.staging_dir, expiry.expiry_id)
        base_ts = int(datetime(2024, 1, 25, 9, 15, tzinfo=_IST).timestamp())
        shard_path, cnt, min_ts, max_ts = write_contract_staging_shard(
            sdir,
            rec,
            [(base_ts, 21500.0, 21510.0, 21495.0, 21505.0, 1000, 50000, None, None, None, None, None)],
        )
        db.update_contract_status(
            rec.contract_id, ContractStatus.DONE, row_count=cnt, min_ts=min_ts, max_ts=max_ts, chunks_fetched=1
        )

        def _boom(*args, **kwargs):
            raise RuntimeError("simulated sqlite disk I/O failure")

        monkeypatch.setattr(db, "mark_expiry_finalized", _boom)
        with pytest.raises(RuntimeError, match="simulated sqlite"):
            finalize_expiry(db, cfg, underlying, expiry)

        assert shard_path.is_file()
        assert db.get_expiry_by_id(expiry.expiry_id).status != ExpiryStatus.FINALIZED
    finally:
        db.close()


def test_streaming_compaction_bounded_row_group_memory_on_large_expiry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even with 40k rows and oversized shards > row_group_size, concat never buffers > 1 row group."""
    cfg = _make_config(tmp_path)
    cfg = cfg.__class__(**{**cfg.__dict__, "parquet_row_group_size": 2048})
    db = StateDB(cfg.db_path)
    db.init_schema()
    try:
        underlying, expiry = _seed_underlying_and_expiry(db, expiry_date="2026-11-23")
        assert expiry.expiry_id is not None

        # Mix one huge 7,500-row shard (> 3.6x row_group_size) + 49 x 700-row shards = 41,800 rows
        specs = [("NSE:NIFTY26NOVFUT", InstrumentType.FUT, OptionRight.XX, 0.0, 7500)]
        for idx in range(49):
            specs.append((f"NSE:NIFTY26NOV{24000 + idx * 50}CE", InstrumentType.OPT, OptionRight.CE, float(24000 + idx * 50), 700))

        db.mark_expiry_contracts_fetched(
            expiry.expiry_id,
            [_make_contract(expiry.expiry_id, s, it, r, k) for s, it, r, k, _ in specs],
        )
        contracts = {
            c.contract_symbol: c
            for c in db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.PENDING])
        }
        sdir = expiry_staging_dir(cfg.staging_dir, expiry.expiry_id)
        base_ts = int(datetime(2026, 11, 1, 9, 15, tzinfo=_IST).timestamp())
        expected_rows = 0
        for sym, inst, _, _, n_bars in specs:
            rec = contracts[sym]
            assert rec.contract_id is not None
            bars = [
                (
                    base_ts + i * 60,
                    100.0 + (i % 50),
                    101.0 + (i % 50),
                    99.0 + (i % 50),
                    100.5 + (i % 50),
                    100 + i,
                    10000 + i,
                    0.15 if inst == InstrumentType.OPT else None,
                    0.5 if inst == InstrumentType.OPT else None,
                    0.01 if inst == InstrumentType.OPT else None,
                    -5.0 if inst == InstrumentType.OPT else None,
                    4.0 if inst == InstrumentType.OPT else None,
                )
                for i in range(n_bars)
            ]
            _, cnt, mn, mx = write_contract_staging_shard(sdir, rec, bars)
            db.update_contract_status(
                rec.contract_id, ContractStatus.DONE, row_count=cnt, min_ts=mn, max_ts=mx, chunks_fetched=1
            )
            expected_rows += cnt

        max_concat_rows = 0
        orig_concat = pa.concat_tables

        def _spy_concat(tables: list[pa.Table], *args, **kwargs) -> pa.Table:
            nonlocal max_concat_rows
            total = sum(int(t.num_rows) for t in tables)
            max_concat_rows = max(max_concat_rows, total)
            return orig_concat(tables, *args, **kwargs)

        monkeypatch.setattr(pa, "concat_tables", _spy_concat)
        assert finalize_expiry(db, cfg, underlying, expiry) is True

        # Concatenations MUST stay strictly bounded at <= row_group_size (2048) regardless of expiry size
        assert max_concat_rows <= 2048
        fin = db.get_expiry_by_id(expiry.expiry_id)
        assert fin is not None and fin.status == ExpiryStatus.FINALIZED
        assert fin.total_rows == expected_rows
        assert db.verify_expiry_row_parity(expiry.expiry_id) is True
        assert not sdir.exists()
    finally:
        db.close()


def test_contract_staging_accumulator_spills_merges_overlaps_and_streams_legacy_shards(
    tmp_path: Path,
) -> None:
    sdir = tmp_path / "staging"
    contract = _make_contract(1, "NSE:NIFTY25DEC22000PE", InstrumentType.OPT, OptionRight.PE, 22000.0, contract_id=1)
    base_ts = int(datetime(2025, 1, 1, 9, 15, tzinfo=_IST).timestamp())

    def _bar(idx: int, close_offset: float = 0.0) -> tuple[Any, ...]:
        return (
            base_ts + idx * 60,
            100.0 + idx,
            101.0 + idx,
            99.0 + idx,
            100.5 + idx + close_offset,
            100 + idx,
            5000 + idx,
            0.18,
            -0.45,
            0.002,
            -3.0,
            7.0,
        )

    # 1. Multi-chunk spill with reverse chunks, 1-day overlapping boundary, nested duplicate chunk, and multi-batch part
    acc = ContractStagingAccumulator(sdir, contract, spill_threshold_rows=30, batch_size=25)
    chunk_newest = [_bar(i) for i in range(70, 115)]
    chunk_mid_overlap = [_bar(i) for i in range(35, 76)]      # Overlaps [70..75] with chunk_newest
    chunk_nested_dup = [_bar(i) for i in range(45, 65)]       # Wholly contained overlap
    chunk_oldest = [_bar(i) for i in range(0, 40)]            # Overlaps [35..39] with chunk_mid_overlap
    for chunk in (chunk_newest, chunk_mid_overlap, chunk_nested_dup, chunk_oldest):
        acc.add_rows(chunk)
    assert len(acc._parts) == 4  # spilled to disk across chunks instead of holding full dict in RAM

    shard_path, total_rows, min_ts, max_ts = acc.finalize()
    assert shard_path.is_file()
    assert total_rows == 115
    assert min_ts == base_ts
    assert max_ts == base_ts + 114 * 60
    assert not list(sdir.glob("*.tmp"))  # all spilled .part files cleaned cleanly

    tbl = feather.read_table(shard_path)
    assert tbl.num_rows == 115
    ts_secs = [int(v // 1000) for v in tbl["timestamp"].cast(pa.int64()).to_pylist()]
    assert ts_secs == [base_ts + i * 60 for i in range(115)]

    # 2. Fast-path 1 small chunk never spills intermediate .part files
    c_small = _make_contract(1, "NSE:NIFTY25DEC22100PE", InstrumentType.OPT, OptionRight.PE, 22100.0, contract_id=2)
    acc_small = ContractStagingAccumulator(sdir, c_small, spill_threshold_rows=100, batch_size=50)
    acc_small.add_rows([_bar(i) for i in range(10)])
    assert len(acc_small._parts) == 0
    small_shard, small_cnt, _, _ = acc_small.finalize()
    assert small_cnt == 10 and small_shard.is_file()

    # 3. Verify legacy single-giant-batch feather file (written via feather.write_feather) streams cleanly
    c_leg = _make_contract(1, "NSE:NIFTY25DEC22200PE", InstrumentType.OPT, OptionRight.PE, 22200.0, contract_id=3)
    leg_bars = [_bar(i) for i in range(300)]
    leg_tbl = tbl.slice(0, 0)
    del leg_tbl
    leg_shard = shard_path_for_contract(sdir, c_leg)
    from src.parquet_writer import _build_contract_arrow_table

    raw_tbl, _, _ = _build_contract_arrow_table(c_leg, leg_bars)
    feather.write_feather(raw_tbl, leg_shard, compression="lz4")
    c_leg_done = ContractRecord(
        contract_id=3,
        expiry_id=1,
        contract_symbol=c_leg.contract_symbol,
        instrument_type=c_leg.instrument_type,
        right=c_leg.right,
        strike=c_leg.strike,
        supports_greeks=True,
        status=ContractStatus.DONE,
        row_count=300,
    )
    assert verify_staging_shards_complete(sdir, [c_leg_done]) == []
    pq_out = tmp_path / "merged.parquet"
    rows_out, _, _, _ = finalize_expiry_parquet_streaming(
        sdir, [c_leg_done], pq_out, zstd_level=6, row_group_size=128
    )
    assert rows_out == 300
    assert pq_out.is_file()


def test_posix_fadvise_cache_eviction_on_fsync_verify_and_finalize(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_fsync_file, shard verification, and Parquet compaction drop page cache via posix_fadvise safely."""
    from src.parquet_writer import _drop_file_cache, _fsync_file

    # Native call on Windows/Linux must always succeed cleanly.
    native_probe = tmp_path / "native_probe.bin"
    native_probe.write_bytes(b"hello")
    _fsync_file(native_probe)
    _drop_file_cache(native_probe)

    advised: list[tuple[int, int, int, int]] = []

    def _spy_fadvise(fd: int, offset: int, length: int, advice: int) -> None:
        advised.append((fd, offset, length, advice))

    monkeypatch.setattr(os, "posix_fadvise", _spy_fadvise, raising=False)
    monkeypatch.setattr(os, "POSIX_FADV_DONTNEED", 4, raising=False)

    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    try:
        underlying, expiry = _seed_underlying_and_expiry(db, expiry_date="2026-12-24")
        assert expiry.expiry_id is not None
        contracts_in = [
            _make_contract(expiry.expiry_id, "NSE:NIFTY26DECFUT", InstrumentType.FUT, OptionRight.XX, 0.0),
            _make_contract(expiry.expiry_id, "NSE:NIFTY26DEC24000CE", InstrumentType.OPT, OptionRight.CE, 24000.0),
        ]
        db.mark_expiry_contracts_fetched(expiry.expiry_id, contracts_in)
        seeded = db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.PENDING])
        sdir = expiry_staging_dir(cfg.staging_dir, expiry.expiry_id)
        base_ts = int(datetime(2026, 12, 24, 9, 15, tzinfo=_IST).timestamp())
        for rec in seeded:
            assert rec.contract_id is not None
            bars = [
                (
                    base_ts + i * 60,
                    100.0,
                    101.0,
                    99.0,
                    100.5,
                    250,
                    1000,
                    0.18 if rec.instrument_type == InstrumentType.OPT else None,
                    0.5 if rec.instrument_type == InstrumentType.OPT else None,
                    0.01 if rec.instrument_type == InstrumentType.OPT else None,
                    -3.0 if rec.instrument_type == InstrumentType.OPT else None,
                    5.0 if rec.instrument_type == InstrumentType.OPT else None,
                )
                for i in range(5)
            ]
            _, cnt, mn, mx = write_contract_staging_shard(sdir, rec, bars)
            db.update_contract_status(
                rec.contract_id, ContractStatus.DONE, row_count=cnt, min_ts=mn, max_ts=mx, chunks_fetched=1
            )

        advised.clear()
        assert finalize_expiry(db, cfg, underlying, expiry) is True
        # Expected hits: 2 shards in verify_staging + 2 shards in merge + tmp_path _fsync_file + verify_parquet_streaming = 6+
        assert len(advised) >= 6
        assert all(off == 0 and length == 0 and adv == 4 for _, off, length, adv in advised)

        # Kernel EINVAL/OSError from posix_fadvise must never fail compaction helpers.
        def _failing_fadvise(*_a: Any) -> None:
            raise OSError("EINVAL simulated")

        monkeypatch.setattr(os, "posix_fadvise", _failing_fadvise, raising=False)
        _fsync_file(native_probe)
        _drop_file_cache(native_probe)
    finally:
        db.close()

