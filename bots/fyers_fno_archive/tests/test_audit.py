"""Offline unit and end-to-end integration tests for Step 10 (scripts/audit_completeness.py)."""

from __future__ import annotations

import csv
from datetime import date, datetime, timedelta
import io
import json
from pathlib import Path
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import audit_completeness as audit
from src.config import AppConfig, PriorityTier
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
    IST_TIMEZONE,
    PARQUET_SCHEMA,
    build_expiry_parquet_path,
    expiry_staging_dir,
    finalize_expiry,
    write_contract_staging_shard,
)
from src.state_db import StateDB


def _make_config(tmp_path: Path) -> AppConfig:
    data_root = tmp_path / "data"
    cfg = AppConfig(
        fyers_client_id="XX00001",
        fyers_app_id="APP12345-100",
        fyers_secret_key="SECRETKEY123",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="1234",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=data_root,
    )
    cfg.ensure_directories()
    return cfg


def _make_bars(
    start_ist: datetime,
    count: int,
    *,
    base_price: float = 100.0,
    with_greeks: bool = True,
) -> list[tuple]:
    rows: list[tuple] = []
    for i in range(count):
        ts = int((start_ist + timedelta(minutes=i)).timestamp())
        o = round(base_price + i * 0.25, 2)
        h = round(o + 1.5, 2)
        lo = round(o - 1.0, 2)
        c = round(o + 0.5, 2)
        vol = 1000 + i * 10
        oi = 50000 + i * 5
        if with_greeks:
            rows.append((ts, o, h, lo, c, vol, oi, 0.16, 0.51, 0.0012, -8.5, 6.2))
        else:
            rows.append((ts, o, h, lo, c, vol, oi, None, None, None, None, None))
    return rows


def _seed_contract_and_finalize(
    db: StateDB,
    cfg: AppConfig,
    underlying: UnderlyingRecord,
    expiry_date: str,
    contract_specs: list[dict],
    *,
    has_futures: bool = False,
    has_options: bool = False,
    mark_offloaded: bool = False,
    keep_staging: bool = False,
    stored_path_override: str | None = None,
) -> tuple[ExpiryRecord, Path]:
    db.upsert_underlyings([underlying])
    u_rows = db.get_underlyings_for_expiry_scan()
    u_rec = next(u for u in u_rows if u.api_symbol == underlying.api_symbol)
    assert u_rec.underlying_id is not None

    db.upsert_expiries(
        u_rec.underlying_id,
        futures_dates=[expiry_date] if has_futures else [],
        options_dates=[expiry_date] if has_options else [],
    )
    exp_list = db.get_expiries_needing_contracts()
    exp_rec = next(e for e in exp_list if e.underlying_id == u_rec.underlying_id and e.expiry_date == expiry_date)
    assert exp_rec.expiry_id is not None

    contracts = [
        ContractRecord(
            expiry_id=exp_rec.expiry_id,
            contract_symbol=spec["symbol"],
            instrument_type=spec["instrument_type"],
            right=spec["right"],
            strike=float(spec.get("strike", 0.0)),
            supports_greeks=bool(spec.get("supports_greeks", False)),
        )
        for spec in contract_specs
    ]
    db.mark_expiry_contracts_fetched(exp_rec.expiry_id, contracts)
    inserted = db.get_contracts_for_expiry(exp_rec.expiry_id, [ContractStatus.PENDING])

    sdir = expiry_staging_dir(cfg.staging_dir, exp_rec.expiry_id)
    spec_by_sym = {s["symbol"]: s for s in contract_specs}
    for crec in inserted:
        spec = spec_by_sym[crec.contract_symbol]
        _, row_cnt, min_ts, max_ts = write_contract_staging_shard(sdir, crec, spec["rows"])
        db.update_contract_status(
            crec.contract_id,  # type: ignore[arg-type]
            ContractStatus.DONE,
            row_count=row_cnt,
            min_ts=min_ts,
            max_ts=max_ts,
            chunks_fetched=1,
        )

    ok = finalize_expiry(db, cfg, u_rec, exp_rec)
    assert ok is True

    finalized_exp = db.get_expiry_by_id(exp_rec.expiry_id)
    assert finalized_exp is not None
    assert finalized_exp.parquet_path is not None
    parquet_file = build_expiry_parquet_path(cfg.data_root, u_rec, expiry_date)

    if stored_path_override is not None:
        with db._lock:
            with db._conn:
                db._conn.execute(
                    "UPDATE expiries SET parquet_path = ? WHERE expiry_id = ?",
                    (stored_path_override, exp_rec.expiry_id),
                )

    if keep_staging:
        dummy_contract = inserted[0]
        write_contract_staging_shard(sdir, dummy_contract, spec_by_sym[dummy_contract.contract_symbol]["rows"])

    if mark_offloaded:
        db.mark_expiry_offloaded(exp_rec.expiry_id)

    finalized_exp = db.get_expiry_by_id(exp_rec.expiry_id)
    assert finalized_exp is not None
    return finalized_exp, parquet_file


def _flip_one_byte_in_first_data_page(parquet_path: Path) -> None:
    """Flip one byte inside the interior of compressed data page for 'close' column (keeps metadata & size intact)."""
    with pq.ParquetFile(parquet_path, page_checksum_verification=True, pre_buffer=False) as pf:
        cm = pf.metadata.row_group(0).column(8)
        assert cm.path_in_schema == "close"
        chunk_start = cm.dictionary_page_offset if cm.has_dictionary_page else cm.data_page_offset
        chunk_end = chunk_start + cm.total_compressed_size
        flip_pos = (cm.data_page_offset + chunk_end) // 2
    raw = bytearray(parquet_path.read_bytes())
    raw[flip_pos] ^= 0x01
    parquet_path.write_bytes(bytes(raw))


def _make_sample_archive(tmp_path: Path) -> tuple[AppConfig, dict[str, tuple[ExpiryRecord, Path]]]:
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    records: dict[str, tuple[ExpiryRecord, Path]] = {}

    try:
        # 1. NSE Tier-1 NIFTY (FINALIZED) - FUT (null Greeks) + OPT CE/PE (with Greeks), Windows backslash path override
        u_nifty = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")
        t_nse = datetime(2024, 3, 28, 9, 15, tzinfo=IST_TIMEZONE)
        exp_nifty_fin, p_nifty_fin = _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2024-03-28",
            [
                {
                    "symbol": "NSE:NIFTY24MARFUT",
                    "instrument_type": InstrumentType.FUT,
                    "right": OptionRight.XX,
                    "strike": 0.0,
                    "supports_greeks": False,
                    "rows": _make_bars(t_nse, 12, base_price=22100.0, with_greeks=False),
                },
                {
                    "symbol": "NSE:NIFTY24MAR22000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_nse, 10, base_price=220.0, with_greeks=True),
                },
                {
                    "symbol": "NSE:NIFTY24MAR22000PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_nse, 10, base_price=110.0, with_greeks=True),
                },
            ],
            has_futures=True,
            has_options=True,
            stored_path_override=r"exchange=NSE\asset_class=INDEX\underlying=NIFTY\year=2024\expiry=2024-03-28.parquet",
        )
        records["nifty_finalized"] = (exp_nifty_fin, p_nifty_fin)

        # 2. NSE Tier-1 NIFTY (OFFLOADED, local file deleted cleanly)
        t_nifty_off = datetime(2024, 3, 21, 9, 15, tzinfo=IST_TIMEZONE)
        exp_nifty_off, p_nifty_off = _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2024-03-21",
            [
                {
                    "symbol": "NSE:NIFTY2432122000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_nifty_off, 8, base_price=180.0, with_greeks=True),
                },
                {
                    "symbol": "NSE:NIFTY2432122000PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_nifty_off, 8, base_price=150.0, with_greeks=True),
                },
            ],
            has_options=True,
            mark_offloaded=True,
            stored_path_override="/app/data/parquet/exchange=NSE/asset_class=INDEX/underlying=NIFTY/year=2024/expiry=2024-03-21.parquet",
        )
        offload_copy = tmp_path / "offload" / "exchange=NSE" / "asset_class=INDEX" / "underlying=NIFTY" / "year=2024" / "expiry=2024-03-21.parquet"
        offload_copy.parent.mkdir(parents=True, exist_ok=True)
        offload_copy.write_bytes(p_nifty_off.read_bytes())
        p_nifty_off.unlink()
        records["nifty_offloaded"] = (exp_nifty_off, offload_copy)

        # 3. NSE Tier-4 Special-character stock M&M (FINALIZED)
        u_mm = UnderlyingRecord(Exchange.NSE, AssetClass.STOCK, "M&M", "NSE:M&M-EQ", 4, "FO_MASTER")
        exp_mm, p_mm = _seed_contract_and_finalize(
            db,
            cfg,
            u_mm,
            "2024-03-28",
            [
                {
                    "symbol": "NSE:M&M24MAR1900CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 1900.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_nse, 6, base_price=45.0, with_greeks=True),
                },
                {
                    "symbol": "NSE:M&M24MAR1900PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 1900.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_nse, 6, base_price=35.0, with_greeks=True),
                },
            ],
            has_options=True,
        )
        records["mm_finalized"] = (exp_mm, p_mm)

        # 4. BSE Tier-2 SENSEX (FINALIZED)
        u_sensex = UnderlyingRecord(Exchange.BSE, AssetClass.INDEX, "SENSEX", "BSE:SENSEX-INDEX", 2, "FO_MASTER")
        t_bse = datetime(2024, 3, 22, 9, 15, tzinfo=IST_TIMEZONE)
        exp_sensex, p_sensex = _seed_contract_and_finalize(
            db,
            cfg,
            u_sensex,
            "2024-03-22",
            [
                {
                    "symbol": "BSE:SENSEX2432273000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 73000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_bse, 6, base_price=310.0, with_greeks=True),
                },
                {
                    "symbol": "BSE:SENSEX2432273000PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 73000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_bse, 6, base_price=280.0, with_greeks=True),
                },
            ],
            has_options=True,
        )
        records["sensex_finalized"] = (exp_sensex, p_sensex)

        # 5. MCX Tier-3 CRUDEOIL (FINALIZED, 100% null Greeks - MUST emit zero warnings)
        u_mcx = UnderlyingRecord(Exchange.MCX, AssetClass.COMMODITY, "CRUDEOIL", "MCX:CRUDEOIL", 3, "FO_MASTER")
        t_mcx = datetime(2024, 3, 19, 19, 0, tzinfo=IST_TIMEZONE)
        exp_mcx, p_mcx = _seed_contract_and_finalize(
            db,
            cfg,
            u_mcx,
            "2024-03-19",
            [
                {
                    "symbol": "MCX:CRUDEOIL24MARFUT",
                    "instrument_type": InstrumentType.FUT,
                    "right": OptionRight.XX,
                    "strike": 0.0,
                    "supports_greeks": False,
                    "rows": _make_bars(t_mcx, 8, base_price=6700.0, with_greeks=False),
                },
                {
                    "symbol": "MCX:CRUDEOIL24MAR6700CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 6700.0,
                    "supports_greeks": False,
                    "rows": _make_bars(t_mcx, 8, base_price=120.0, with_greeks=False),
                },
                {
                    "symbol": "MCX:CRUDEOIL24MAR6700PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 6700.0,
                    "supports_greeks": False,
                    "rows": _make_bars(t_mcx, 8, base_price=110.0, with_greeks=False),
                },
            ],
            has_futures=True,
            has_options=True,
        )
        records["mcx_finalized"] = (exp_mcx, p_mcx)

        # 6. EMPTY expiry
        u_sensex_row = next(u for u in db.get_underlyings_for_expiry_scan() if u.api_symbol == "BSE:SENSEX-INDEX")
        db.upsert_expiries(u_sensex_row.underlying_id, [], ["2024-03-15"])  # type: ignore[arg-type]
        empty_exp = next(
            e
            for e in db.get_expiries_needing_contracts()
            if e.underlying_id == u_sensex_row.underlying_id and e.expiry_date == "2024-03-15"
        )
        db.mark_expiry_empty(empty_exp.expiry_id)  # type: ignore[arg-type]

        db.increment_daily_requests("2024-03-28", delta=150, rate_limit_hit=False)
        db.backup_gzip(cfg.backups_dir, keep_last=3)
    finally:
        db.close()

    return cfg, records


def test_clean_multi_exchange_archive_and_json_output(tmp_path: Path, capsys, monkeypatch) -> None:
    cfg, _ = _make_sample_archive(tmp_path)

    def _forbid_read_table(*_args, **_kwargs):
        raise AssertionError("pq.read_table() must NEVER be called during audit!")

    monkeypatch.setattr(pq, "read_table", _forbid_read_table)

    exit_code = audit.main(["--data-root", str(cfg.data_root), "--deep", "--json"])
    assert exit_code == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert payload["error_count"] == 0
    assert payload["warning_count"] == 0
    assert payload["audited_finalized"] == 4
    assert payload["verified_checksums_count"] == 4
    assert payload["verified_sha256_count"] == 4
    assert payload["expiries_by_status"] == {"EMPTY": 1, "FINALIZED": 4, "OFFLOADED": 1}
    assert payload["by_exchange"]["NSE"]["finalized_expiries"] == 2
    assert payload["by_exchange"]["NSE"]["offloaded_expiries"] == 1
    assert payload["by_exchange"]["BSE"]["finalized_expiries"] == 1
    assert payload["by_exchange"]["MCX"]["finalized_expiries"] == 1
    assert payload["compaction"]["total_archived_rows"] == (32 + 16 + 12 + 12 + 24)
    assert payload["compaction"]["avg_bytes_per_row"] > 0
    assert payload["compaction"]["local_gb"] >= 0
    assert payload["compaction"]["offloaded_gb"] >= 0
    assert payload["backups"]["count"] == 1
    assert payload["rate_limits"]["total_recent_requests"] == 150


def test_offload_dir_verification_pass_and_tamper_detection(tmp_path: Path) -> None:
    cfg, records = _make_sample_archive(tmp_path)
    offload_root = tmp_path / "offload"
    _, off_file = records["nifty_offloaded"]

    assert audit.main(["--data-root", str(cfg.data_root), "--offload-dir", str(offload_root), "--deep"]) == 0

    # Tamper size + content on offloaded copy
    off_file.write_bytes(off_file.read_bytes() + b"\x00")
    res = audit.audit_db_vs_parquet(cfg.db_path, cfg.parquet_dir, offload_dir=offload_root)
    assert res["ok"] is False
    codes = {e["code"] for e in res["errors"]}
    assert "FILE_SIZE_MISMATCH" in codes or "SHA256_MISMATCH" in codes or "PARQUET_CORRUPT_OR_INVALID" in codes
    assert audit.main(["--data-root", str(cfg.data_root), "--offload-dir", str(offload_root), "--deep"]) == 1

    # Missing offloaded file
    off_file.unlink()
    res_missing = audit.audit_db_vs_parquet(cfg.db_path, cfg.parquet_dir, offload_dir=offload_root)
    assert any(e["code"] == "MISSING_OFFLOADED_PARQUET" for e in res_missing["errors"])


def test_critical_errors_all_detected_and_exit_nonzero(tmp_path: Path) -> None:
    # 1. Bit-flip caught in --deep CRC32 even when DB sha256 matches tampered bytes (and file size is unchanged)
    cfg1, rec1 = _make_sample_archive(tmp_path / "case_bitflip")
    exp_mm, p_mm = rec1["mm_finalized"]
    _flip_one_byte_in_first_data_page(p_mm)
    tampered_sha = audit._compute_file_sha256(p_mm)
    db1 = StateDB(cfg1.db_path)
    try:
        with db1._lock, db1._conn:
            db1._conn.execute("UPDATE expiries SET sha256 = ? WHERE expiry_id = ?", (tampered_sha, exp_mm.expiry_id))
    finally:
        db1.close()

    # Fast mode doesn't decompress data pages so it returns 0; --deep CRC32 MUST catch the 1-byte bit-flip.
    assert audit.main(["--data-root", str(cfg1.data_root), "--underlying", "M&M"]) == 0
    assert audit.main(["--data-root", str(cfg1.data_root), "--underlying", "M&M", "--deep"]) == 1

    # 2. Missing local file + orphan file + sha256 mismatch + row count mismatch + DONE row=0 + contract mismatch + invalid floor
    cfg2, rec2 = _make_sample_archive(tmp_path / "case_parity")
    _, p_sensex = rec2["sensex_finalized"]
    p_sensex.unlink()  # Missing local file

    orphan_file = cfg2.parquet_dir / "exchange=NSE" / "asset_class=INDEX" / "underlying=NIFTY" / "year=2024" / "expiry=2024-03-07.parquet"
    orphan_file.parent.mkdir(parents=True, exist_ok=True)
    orphan_file.write_bytes(b"PAR1bad")

    exp_mcx, p_mcx = rec2["mcx_finalized"]
    db2 = StateDB(cfg2.db_path)
    try:
        with db2._lock, db2._conn:
            # 1-row mismatch on nifty_finalized & bad sha256 on M&M & pre-floor date on mcx
            db2._conn.execute("UPDATE expiries SET total_rows = total_rows + 1 WHERE expiry_id = ?", (rec2["nifty_finalized"][0].expiry_id,))
            db2._conn.execute("UPDATE contracts SET row_count = 0 WHERE contract_symbol = 'BSE:SENSEX2432273000CE'")
            db2._conn.execute("UPDATE expiries SET sha256 = ? WHERE expiry_id = ?", ("0" * 64, rec2["mm_finalized"][0].expiry_id))
            db2._conn.execute("UPDATE expiries SET expiry_date = '2018-01-01' WHERE expiry_id = ?", (exp_mcx.expiry_id,))
    finally:
        db2.close()

    res2 = audit.audit_db_vs_parquet(cfg2.db_path, cfg2.parquet_dir, verify_checksums=False, verify_sha256=True)
    err_codes = {e["code"] for e in res2["errors"]}
    assert "MISSING_LOCAL_PARQUET" in err_codes
    assert "ORPHAN_PARQUET_FILE" in err_codes
    assert "DB_ROW_PARITY_MISMATCH" in err_codes
    assert "PARQUET_ROW_COUNT_MISMATCH" in err_codes
    assert "DONE_ZERO_ROWS" in err_codes
    assert "SHA256_MISMATCH" in err_codes
    assert "EXPIRY_BEFORE_EXCHANGE_FLOOR" in err_codes
    assert audit.main(["--data-root", str(cfg2.data_root), "--verify-sha256"]) == 1

    # 3. Distinct contract_symbol mismatch inside Parquet vs SQLite
    cfg3, rec3 = _make_sample_archive(tmp_path / "case_contract_mismatch")
    exp_mm3, p_mm3 = rec3["mm_finalized"]
    db3 = StateDB(cfg3.db_path)
    try:
        with db3._lock, db3._conn:
            db3._conn.execute("UPDATE contracts SET contract_symbol = 'NSE:M&M24MAR9999CE' WHERE contract_symbol = 'NSE:M&M24MAR1900CE'")
    finally:
        db3.close()
    res3 = audit.audit_db_vs_parquet(cfg3.db_path, cfg3.parquet_dir, verify_checksums=False, verify_sha256=True)
    assert any(e["code"] == "CONTRACT_SET_MISMATCH" for e in res3["errors"])


def test_architecture_step10_five_failure_modes(tmp_path: Path) -> None:
    """Acceptance test per Architecture.md Step 10: corrupted page, 1-row mismatch, +05:30 shift, high<low, missing Bhavcopy."""
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()

    u_nifty = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")
    # Build two expiries:
    # Expiry A (2024-03-28): shifted +05:30 bar (18:45 IST on weekday), OHLC high < low, plus clean option on 2024-03-28
    # Expiry B (2024-03-21): clean, then corrupted data page + 1-row mismatch
    try:
        t_normal = datetime(2024, 3, 28, 9, 15, tzinfo=IST_TIMEZONE)
        t_shifted = datetime(2024, 3, 28, 18, 45, tzinfo=IST_TIMEZONE)  # 13:15 IST double-shifted +05:30 on Thursday!
        t_b = datetime(2024, 3, 21, 9, 15, tzinfo=IST_TIMEZONE)

        exp_a, path_a = _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2024-03-28",
            [
                {
                    "symbol": "NSE:NIFTY24MARFUT",
                    "instrument_type": InstrumentType.FUT,
                    "right": OptionRight.XX,
                    "strike": 0.0,
                    "supports_greeks": False,
                    "rows": [
                        (int(t_normal.timestamp()), 22100.0, 22050.0, 22080.0, 22060.0, 100, 5000, None, None, None, None, None),  # high < low!
                        (int(t_shifted.timestamp()), 22100.0, 22120.0, 22090.0, 22110.0, 120, 5000, None, None, None, None, None),  # +05:30 shift!
                    ],
                },
                {
                    "symbol": "NSE:NIFTY24MAR22000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_normal, 5, base_price=200.0, with_greeks=True),
                },
                {
                    "symbol": "NSE:NIFTY24MAR22000PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_normal, 5, base_price=150.0, with_greeks=True),
                },
            ],
            has_futures=True,
            has_options=True,
        )

        exp_b, path_b = _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2024-03-21",
            [
                {
                    "symbol": "NSE:NIFTY2432122000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_b, 6, base_price=180.0, with_greeks=True),
                },
                {
                    "symbol": "NSE:NIFTY2432122000PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_b, 6, base_price=170.0, with_greeks=True),
                },
            ],
            has_options=True,
        )
        # Inject 1-row mismatch on expiry B in SQLite
        with db._lock, db._conn:
            db._conn.execute("UPDATE expiries SET total_rows = total_rows + 1 WHERE expiry_id = ?", (exp_b.expiry_id,))
    finally:
        db.close()

    # Inject 1-byte page corruption in expiry B
    _flip_one_byte_in_first_data_page(path_b)

    # Create Bhavcopy dir containing BOTH legacy .csv (with missing contract-day on 2024-03-27) AND UDiFF .csv.zip (with lot sizes + unarchived symbol skipped)
    bhav_dir = tmp_path / "bhavcopy"
    bhav_dir.mkdir()
    legacy_csv = bhav_dir / "fo27MAR2024bhav.csv"
    legacy_csv.write_text(
        "INSTRUMENT,SYMBOL,EXPIRY_DT,STRIKE_PR,OPTION_TYP,OPEN,HIGH,LOW,CLOSE,SETTLE_PR,CONTRACTS,OPEN_INT,TIMESTAMP,MKT_LOT\n"
        "OPTIDX,NIFTY,28-Mar-2024,22000,CE,195,210,190,205,205,1500,50000,27-MAR-2024,50\n"
        "OPTIDX,RELIANCE,28-Mar-2024,2900,CE,50,55,48,52,52,100,1000,27-MAR-2024,250\n",
        encoding="utf-8",
    )

    udiff_zip = bhav_dir / "BhavCopy_NSE_FO_0_0_0_20240328_F_0000.csv.zip"
    udiff_buf = io.StringIO()
    writer = csv.writer(udiff_buf)
    writer.writerow(
        ["TradDt", "Src", "FinInstrmTp", "TckrSymb", "XpryDt", "StrkPric", "OptnTp", "FinInstrmNm", "OpnPric", "HghPric", "LwPric", "ClsPric", "TtlTradgVol", "NewBrdLotQty"]
    )
    writer.writerow(["2024-03-28", "NSE", "IDO", "NIFTY", "2024-03-28", "22000", "CE", "NIFTY24MAR22000CE", "200", "202.5", "199.0", "201.5", "1200", "50"])
    writer.writerow(["2024-03-28", "NSE", "IDO", "BANKNIFTY", "2024-03-28", "47000", "CE", "BANKNIFTY24MAR47000CE", "100", "110", "95", "105", "500", "15"])
    with zipfile.ZipFile(udiff_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("BhavCopy_NSE_FO_0_0_0_20240328_F_0000.csv", udiff_buf.getvalue())

    anomalies_csv = tmp_path / "anomalies_report.csv"
    lot_sizes_pq = tmp_path / "lot_sizes.parquet"

    exit_code = audit.main(
        [
            "--data-root",
            str(cfg.data_root),
            "--full",
            "--bhavcopy-dir",
            str(bhav_dir),
            "--anomalies-csv-out",
            str(anomalies_csv),
            "--lot-sizes-out",
            str(lot_sizes_pq),
            "--json",
        ]
    )
    assert exit_code == 1

    # Confirm individual checks caught every single one of the 5 faults:
    sess_res = audit.check_ist_sessions_and_truncation(cfg.parquet_dir)
    assert sess_res["outside_session_count"] >= 1
    assert sess_res["truncated_days_count"] >= 1

    ohlc_res = audit.detect_ohlc_anomalies(cfg.parquet_dir, anomalies_csv_out=anomalies_csv)
    assert ohlc_res["anomaly_count"] == 1
    assert "HIGH_LT_LOW" in ohlc_res["anomalies_by_type"]
    assert anomalies_csv.is_file()
    assert "HIGH_LT_LOW" in anomalies_csv.read_text(encoding="utf-8")

    bhav_res = audit.cross_check_bhavcopy_and_extract_lots(
        cfg.db_path, cfg.parquet_dir, bhav_dir, lot_sizes_out=lot_sizes_pq
    )
    assert bhav_res["matched_contract_days"] == 1
    assert bhav_res["missing_contract_days_count"] == 1
    assert bhav_res["missing_contract_days"][0]["trade_date"] == "2024-03-27"
    assert bhav_res["unarchived_skipped"] == 2  # RELIANCE and BANKNIFTY not in finalized DB -> ignored cleanly
    assert lot_sizes_pq.is_file()
    assert pq.ParquetFile(lot_sizes_pq).metadata.num_rows == 4


def test_ist_special_sessions_do_not_trigger_outside_violations(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    u_nifty = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")
    try:
        sat_dt = datetime(2025, 2, 1, 9, 15, tzinfo=IST_TIMEZONE)  # Union Budget Saturday!
        _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2025-02-06",
            [
                {
                    "symbol": "NSE:NIFTY25FEB23000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 23000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(sat_dt, 20, base_price=250.0, with_greeks=True),
                }
            ],
            has_options=True,
        )
    finally:
        db.close()

    res = audit.check_ist_sessions_and_truncation(cfg.parquet_dir)
    assert res["outside_session_count"] == 0
    assert res["special_session_count"] == 1
    assert res["special_sessions"][0]["kind"] == "WEEKEND_SESSION"


def test_warnings_exit_zero_and_no_false_mcx_fut_warnings(tmp_path: Path, capsys) -> None:
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()

    try:
        u_nifty = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")
        t1 = datetime(2024, 3, 7, 9, 15, tzinfo=IST_TIMEZONE)
        t2 = datetime(2024, 3, 28, 9, 15, tzinfo=IST_TIMEZONE)

        # Expiry 1: Put/Call asymmetry (CE only) + 100% null Greeks on NSE OPT + stale staging shard left behind
        _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2024-03-07",
            [
                {
                    "symbol": "NSE:NIFTY2430722000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t1, 6, base_price=210.0, with_greeks=False),
                }
            ],
            has_options=True,
            keep_staging=True,
        )

        # Expiry 2 (21 days after Expiry 1 -> >14d Tier-1 gap!): plus MCX FUT+OPT null Greeks (zero warning!)
        _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2024-03-28",
            [
                {
                    "symbol": "NSE:NIFTY24MAR22000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t2, 6, base_price=190.0, with_greeks=True),
                },
                {
                    "symbol": "NSE:NIFTY24MAR22000PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 22000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t2, 6, base_price=160.0, with_greeks=True),
                },
            ],
            has_futures=True,
            has_options=True,
        )

        u_mcx = UnderlyingRecord(Exchange.MCX, AssetClass.COMMODITY, "CRUDEOIL", "MCX:CRUDEOIL", 3, "FO_MASTER")
        t_mcx = datetime(2024, 3, 19, 19, 0, tzinfo=IST_TIMEZONE)
        _seed_contract_and_finalize(
            db,
            cfg,
            u_mcx,
            "2024-03-19",
            [
                {
                    "symbol": "MCX:CRUDEOIL24MARFUT",
                    "instrument_type": InstrumentType.FUT,
                    "right": OptionRight.XX,
                    "strike": 0.0,
                    "supports_greeks": False,
                    "rows": _make_bars(t_mcx, 5, base_price=6600.0, with_greeks=False),
                }
            ],
            has_futures=True,
            has_options=False,
        )

        # Stuck IN_PROGRESS and FAILED contracts on a PENDING expiry + futures vs options gap check
        u_nifty_db = next(u for u in db.get_underlyings_for_expiry_scan() if u.api_symbol == "NSE:NIFTY50-INDEX")
        db.upsert_expiries(u_nifty_db.underlying_id, ["2024-06-27"], ["2024-06-27"])  # type: ignore[arg-type]
        pending_exp = next(
            e for e in db.get_expiries_needing_contracts()
            if e.underlying_id == u_nifty_db.underlying_id and e.expiry_date == "2024-06-27"
        )
        db.mark_expiry_contracts_fetched(
            pending_exp.expiry_id,  # type: ignore[arg-type]
            [
                ContractRecord(pending_exp.expiry_id, "NSE:NIFTY24JUN23000CE", InstrumentType.OPT, OptionRight.CE, 23000.0, False, True),  # type: ignore[arg-type]
                ContractRecord(pending_exp.expiry_id, "NSE:NIFTY24JUN23000PE", InstrumentType.OPT, OptionRight.PE, 23000.0, False, True),  # type: ignore[arg-type]
            ],
        )
        p_contracts = db.get_contracts_for_expiry(pending_exp.expiry_id, [ContractStatus.PENDING])  # type: ignore[arg-type]
        db.update_contract_status(p_contracts[0].contract_id, ContractStatus.IN_PROGRESS)  # type: ignore[arg-type]
        db.update_contract_status(p_contracts[1].contract_id, ContractStatus.FAILED, error="Bearer APP12345-100:secret_tok_999")  # type: ignore[arg-type]
    finally:
        db.close()

    # Active PAUSE file with accidental token string that must be sanitized if echoed
    cfg.pause_file_path.write_text("Maintenance pause access_token=RAW_SECRET_ABC", encoding="utf-8")
    with cfg.missing_log_path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["timestamp_ist", "exchange", "root_name", "expiry_date", "expiry_id", "contract_symbol", "status", "message"])
        w.writerow(["2024-03-28T17:00:00+05:30", "NSE", "NIFTY", "2024-03-28", "1", "NSE:NIFTY24MAR19000CE", "NO_DATA", "empty"])
        w.writerow(["2024-03-28T17:01:00+05:30", "BSE", "SENSEX", "2024-03-22", "2", "BSE:SENSEX2432270000PE", "FAILED", "502"])

    exit_code = audit.main(["--data-root", str(cfg.data_root), "--check-gaps", "--deep", "--json"])
    assert exit_code == 0

    stdout_text = capsys.readouterr().out
    assert "RAW_SECRET_ABC" not in stdout_text
    payload = json.loads(stdout_text)
    assert payload["ok"] is True
    assert payload["error_count"] == 0

    warn_codes = [w["code"] for w in payload["warnings"]]
    assert "PUT_CALL_ASYMMETRY" in warn_codes
    assert "TIER1_EXPIRY_GAP_GT_14D" in warn_codes
    assert "NULL_GREEKS_NSE_BSE_OPT" in warn_codes
    assert "STALE_STAGING_SHARD" in warn_codes
    assert "STUCK_IN_PROGRESS" in warn_codes
    assert "FAILED_RECORDS" in warn_codes
    assert "PAUSE_FILE_ACTIVE" in warn_codes
    assert "INSTRUMENT_EXPIRY_GAP" in warn_codes

    # Verify zero false null-Greek warnings on MCX
    null_greek_warns = [w for w in payload["warnings"] if w["code"] == "NULL_GREEKS_NSE_BSE_OPT"]
    assert all(w["exchange"] != "MCX" for w in null_greek_warns)

    # Verify missing_log.csv grouped summary and independent futures vs options gaps
    assert payload["missing_log"]["total_entries"] == 2
    assert payload["missing_log"]["by_status"] == {"FAILED": 1, "NO_DATA": 1}
    gaps = payload["instrument_expiry_gaps"]
    assert {g["instrument_series"] for g in gaps} == {"futures", "options"}
    assert len(gaps) == 3  # 2 options gaps (21d, 91d > 14d) + 1 futures gap (91d > 42d)


def test_strictly_readonly_and_missing_db_behavior(tmp_path: Path) -> None:
    cfg, rec = _make_sample_archive(tmp_path / "ro_case")
    exp_mm, p_mm = rec["mm_finalized"]

    # Leave an orphan .tmp and a stale staging file to verify audit NEVER deletes them
    leftover_tmp = cfg.parquet_dir / "leftover.tmp"
    leftover_tmp.write_bytes(b"keep-me")
    stale_dir = expiry_staging_dir(cfg.staging_dir, int(exp_mm.expiry_id))  # type: ignore[arg-type]
    stale_dir.mkdir(parents=True, exist_ok=True)
    stale_file = stale_dir / "keep.feather"
    stale_file.write_bytes(b"keep-shard")

    db_sha_before = audit._compute_file_sha256(cfg.db_path)
    db_mtime_before = cfg.db_path.stat().st_mtime_ns

    assert audit.main(["--data-root", str(cfg.data_root), "--full"]) == 0

    assert cfg.db_path.stat().st_mtime_ns == db_mtime_before
    assert audit._compute_file_sha256(cfg.db_path) == db_sha_before
    assert leftover_tmp.is_file()
    assert stale_file.is_file()

    # Missing DB must exit 1 cleanly and never create database or directories
    missing_root = tmp_path / "nonexistent_root"
    assert audit.main(["--data-root", str(missing_root)]) == 1
    assert not missing_root.exists()


def test_cli_filters_exchange_underlying_tier_sample(tmp_path: Path, capsys) -> None:
    cfg, _ = _make_sample_archive(tmp_path)

    # Filter by exchange MCX
    assert audit.main(["--data-root", str(cfg.data_root), "--exchange", "MCX", "--deep", "--json"]) == 0
    mcx_rep = json.loads(capsys.readouterr().out)
    assert mcx_rep["audited_finalized"] == 1
    assert mcx_rep["orphan_files"] == []

    # Filter by special-char underlying M&M
    assert audit.main(["--data-root", str(cfg.data_root), "--underlying", "M&M", "--deep", "--json"]) == 0
    mm_rep = json.loads(capsys.readouterr().out)
    assert mm_rep["audited_finalized"] == 1
    assert mm_rep["orphan_files"] == []

    # Filter by tier 2 (BSE_INDEX)
    assert audit.main(["--data-root", str(cfg.data_root), "--tier", "2", "--json"]) == 0
    tier_rep = json.loads(capsys.readouterr().out)
    assert tier_rep["audited_finalized"] == 1
    assert tier_rep["orphan_files"] == []

    # Sample 2 across whole archive -> must NOT falsely flag other 2 FINALIZED files as orphans
    assert audit.main(["--data-root", str(cfg.data_root), "--sample", "2", "--verify-sha256", "--json"]) == 0
    sample_rep = json.loads(capsys.readouterr().out)
    assert sample_rep["ok"] is True
    assert sample_rep["audited_finalized"] == 2
    assert sample_rep["orphan_files"] == []


def test_cas_cutoff_eras_futures_preopen_muhurat_and_tail_visibility(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    u_nifty = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")
    try:
        # 1. Valid multi-era bars + FUT 09:00-09:14 preopen + 2025-10-21 & 2026-11-08 Muhurat sessions
        _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2026-12-15",
            [
                {
                    "symbol": "NSE:NIFTY26DECFUT",
                    "instrument_type": InstrumentType.FUT,
                    "right": OptionRight.XX,
                    "strike": 0.0,
                    "supports_greeks": False,
                    "rows": [
                        *_make_bars(datetime(2025, 7, 15, 9, 0, tzinfo=IST_TIMEZONE), 5, with_greeks=False),   # FUT preopen 09:00..09:04 OK
                        *_make_bars(datetime(2025, 7, 15, 15, 25, tzinfo=IST_TIMEZONE), 5, with_greeks=False),  # pre-Aug3 up to 15:29 OK
                        *_make_bars(datetime(2025, 10, 21, 13, 45, tzinfo=IST_TIMEZONE), 5, with_greeks=False), # 2025 Muhurat 13:45-14:45 OK
                        *_make_bars(datetime(2026, 9, 10, 15, 35, tzinfo=IST_TIMEZONE), 5, with_greeks=False),  # Aug3-Dec6 up to 15:39 OK
                        *_make_bars(datetime(2026, 11, 8, 14, 20, tzinfo=IST_TIMEZONE), 5, with_greeks=False),  # 2026 Sunday Muhurat 14:20-15:40 OK
                        *_make_bars(datetime(2026, 12, 8, 15, 40, tzinfo=IST_TIMEZONE), 5, with_greeks=False),  # >=Dec7 up to 15:44 OK
                    ],
                },
                {
                    "symbol": "NSE:NIFTY26DEC25000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 25000.0,
                    "supports_greeks": True,
                    "rows": [
                        *_make_bars(datetime(2026, 9, 10, 15, 35, tzinfo=IST_TIMEZONE), 5, with_greeks=True),
                        *_make_bars(datetime(2026, 12, 8, 15, 40, tzinfo=IST_TIMEZONE), 5, with_greeks=True),
                    ],
                },
            ],
            has_futures=True,
            has_options=True,
        )
    finally:
        db.close()

    res_ok = audit.check_ist_sessions_and_truncation(cfg.parquet_dir, min_nse_bse_fut_bars=1)
    assert res_ok["outside_session_count"] == 0
    assert res_ok["truncated_days_count"] == 0
    assert {s["ist_date"] for s in res_ok["special_sessions"]} == {"2025-10-21", "2026-11-08"}

    # 2. Bad era violations + OPT 09:00 pre-open + late tail visibility past 5 samples
    cfg_bad = _make_config(tmp_path / "bad_eras")
    db_bad = StateDB(cfg_bad.db_path)
    db_bad.init_schema()
    try:
        _seed_contract_and_finalize(
            db_bad,
            cfg_bad,
            u_nifty,
            "2026-12-22",
            [
                {
                    "symbol": "NSE:NIFTY26DEC25000PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 25000.0,
                    "supports_greeks": True,
                    "rows": [
                        *_make_bars(datetime(2025, 7, 15, 9, 10, tzinfo=IST_TIMEZONE), 1, with_greeks=True),   # OPT pre-open invalid
                        *_make_bars(datetime(2025, 7, 15, 15, 35, tzinfo=IST_TIMEZONE), 1, with_greeks=True),  # 15:35 invalid in 2025
                        *_make_bars(datetime(2026, 9, 10, 15, 44, tzinfo=IST_TIMEZONE), 1, with_greeks=True),  # 15:44 invalid in Sep 2026
                        *_make_bars(datetime(2026, 12, 8, 15, 45, tzinfo=IST_TIMEZONE), 7, with_greeks=True),   # 15:45..15:51 (>=15:45 invalid, late tail 15:51 visible)
                        *_make_bars(datetime(2025, 10, 21, 19, 20, tzinfo=IST_TIMEZONE), 1, with_greeks=True), # Shifted bar on Muhurat day invalid
                    ],
                }
            ],
            has_options=True,
        )
    finally:
        db_bad.close()

    res_bad = audit.check_ist_sessions_and_truncation(cfg_bad.parquet_dir)
    bad_pairs = {(v["ist_date"], v["ist_hhmm"]) for v in res_bad["outside_session_violations"]}
    assert ("2025-07-15", "09:10") in bad_pairs
    assert ("2025-07-15", "15:35") in bad_pairs
    assert ("2026-09-10", "15:44") in bad_pairs
    assert ("2026-12-08", "15:45") in bad_pairs
    assert ("2026-12-08", "15:51") in bad_pairs
    assert ("2025-10-21", "19:20") in bad_pairs


def test_tier1_monthly_vs_weekly_gap_tuning(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    try:
        db.upsert_underlyings(
            [
                UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER"),
                UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTYNXT50", "NSE:NIFTYNXT50-INDEX", 1, "FO_MASTER"),
                UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTYFPI", "NSE:NIFTYFPI150-INDEX", 1, "FO_MASTER"),
                UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "BANKNIFTY", "NSE:NIFTYBANK-INDEX", 1, "FO_MASTER"),
                UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "FINNIFTY", "NSE:FINNIFTY-INDEX", 1, "FO_MASTER"),
                UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "MIDCPNIFTY", "NSE:MIDCPNIFTY-INDEX", 1, "FO_MASTER"),
            ]
        )
        by_root = {u.root_name: u.underlying_id for u in db.get_underlyings_for_expiry_scan(tier=1)}
        # Monthly-only NIFTYNXT50 & NIFTYFPI: 35d normal -> no warning; 49d -> warns
        db.upsert_expiries(by_root["NIFTYNXT50"], [], ["2025-01-30", "2025-03-06", "2025-04-24"])  # type: ignore[arg-type]
        db.upsert_expiries(by_root["NIFTYFPI"], [], ["2025-01-30", "2025-02-27"])  # type: ignore[arg-type]
        # BANKNIFTY: pre-Nov-2024 21d weekly gap -> warns; post-Nov-2024 35d monthly -> no warning
        db.upsert_expiries(by_root["BANKNIFTY"], [], ["2024-03-06", "2024-03-27", "2025-01-30", "2025-03-06"])  # type: ignore[arg-type]
        # FINNIFTY & MIDCPNIFTY post-Nov-2024 35d monthly -> zero warning
        db.upsert_expiries(by_root["FINNIFTY"], [], ["2025-01-28", "2025-03-04"])  # type: ignore[arg-type]
        db.upsert_expiries(by_root["MIDCPNIFTY"], [], ["2025-01-27", "2025-03-03"])  # type: ignore[arg-type]
        # NIFTY in 2026 still warns on 21d (>14d) gap
        db.upsert_expiries(by_root["NIFTY"], [], ["2026-06-04", "2026-06-25"])  # type: ignore[arg-type]
    finally:
        db.close()

    rep = audit.audit_db_vs_parquet(cfg.db_path, cfg.parquet_dir)
    t1_warns = [w for w in rep["warnings"] if w["code"] == "TIER1_EXPIRY_GAP_GT_14D"]
    warned_pairs = {(w["root_name"], w["prev_expiry"], w["next_expiry"]) for w in t1_warns}

    assert warned_pairs == {
        ("NIFTYNXT50", "2025-03-06", "2025-04-24"),  # 49d > 40d
        ("BANKNIFTY", "2024-03-06", "2024-03-27"),   # 21d > 14d (pre-Nov-2024)
        ("BANKNIFTY", "2024-03-27", "2025-01-30"),   # 309d
        ("NIFTY", "2026-06-04", "2026-06-25"),       # 21d > 14d
    }


def test_tier_scoping_across_sessions_ohlc_and_gaps(tmp_path: Path, capsys) -> None:
    cfg, created = _make_sample_archive(tmp_path)
    # _make_sample_archive creates tier1 NIFTY + tier2 SENSEX + tier3 CRUDEOIL + tier4 M&M
    # Inject a bogus outside-session bar into tier-1 NIFTY directly via PyArrow rewrite? Better: seed another bad tier-1 expiry
    db = StateDB(cfg.db_path)
    try:
        u_nifty = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")
        _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2026-12-29",
            [
                {
                    "symbol": "NSE:NIFTY26DEC25100CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 25100.0,
                    "supports_greeks": True,
                    "rows": _make_bars(datetime(2026, 12, 24, 15, 55, tzinfo=IST_TIMEZONE), 2, with_greeks=True),
                }
            ],
            has_options=True,
        )
    finally:
        db.close()

    # Auditing strictly --tier 2 must ONLY scan tier-2 BSE files and pass cleanly.
    rc_t2 = audit.main(
        [
            "--data-root", str(cfg.data_root),
            "--tier", "2",
            "--deep",
            "--check-sessions",
            "--check-ohlc",
            "--check-gaps",
            "--json",
        ]
    )
    rep_t2 = json.loads(capsys.readouterr().out)
    assert rc_t2 == 0
    assert rep_t2["audited_finalized"] == 1
    assert rep_t2["ist_sessions"]["files_checked"] == 1
    assert rep_t2["ohlc_anomalies"]["files_scanned"] == 1

    # Auditing --tier 1 catches the tier-1 outside-session bar.
    rc_t1 = audit.main(
        [
            "--data-root", str(cfg.data_root),
            "--tier", "1",
            "--check-sessions",
            "--json",
        ]
    )
    rep_t1 = json.loads(capsys.readouterr().out)
    assert rc_t1 == 1
    assert any(e["code"] == "IST_OUTSIDE_SESSION_BAR" for e in rep_t1["errors"])


def test_streaming_ohlc_csv_cap_and_stderr_progress_ticker(tmp_path: Path, capsys) -> None:
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")
    try:
        for day_offset in range(1, 6):
            exp_dt = f"2026-01-0{day_offset}"
            base_t = datetime(2026, 1, day_offset, 9, 15, tzinfo=IST_TIMEZONE)
            # Inject 50 negative/invalid OHLC bars per file (250 total > 200 sample cap).
            bad_rows = [
                (int((base_t + timedelta(minutes=i)).timestamp()), 100.0, 99.0, 101.0, 100.0, 10, 100, 0.2, 0.5, 0.01, -5.0, 8.0)
                for i in range(50)
            ]
            _seed_contract_and_finalize(
                db,
                cfg,
                u,
                exp_dt,
                [
                    {
                        "symbol": f"NSE:NIFTY26JAN{24000 + day_offset * 100}CE",
                        "instrument_type": InstrumentType.OPT,
                        "right": OptionRight.CE,
                        "strike": float(24000 + day_offset * 100),
                        "supports_greeks": True,
                        "rows": bad_rows,
                    }
                ],
                has_options=True,
            )
    finally:
        db.close()

    csv_out = tmp_path / "anomalies.csv"
    rc = audit.main(
        [
            "--data-root", str(cfg.data_root),
            "--deep",
            "--check-sessions",
            "--check-ohlc",
            "--allow-ohlc-anomalies",
            "--anomalies-csv-out", str(csv_out),
            "--progress-interval", "0.001",
            "--json",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 0
    rep = json.loads(captured.out)
    assert rep["ohlc_anomalies"]["anomaly_count"] == 250
    assert len(rep["ohlc_anomalies"]["anomalies"]) == 200
    with csv_out.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 250
    assert "[AUDIT]" in captured.err


def test_report_out_and_historical_muhurat_and_nse_halt_extension(tmp_path: Path, capsys) -> None:
    cfg = _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    u_nifty = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")
    try:
        _seed_contract_and_finalize(
            db,
            cfg,
            u_nifty,
            "2021-02-25",
            [
                {
                    "symbol": "NSE:NIFTY21FEB14500CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 14500.0,
                    "supports_greeks": True,
                    "rows": [
                        *_make_bars(datetime(2018, 11, 7, 17, 30, tzinfo=IST_TIMEZONE), 4, with_greeks=True),   # 2018 Diwali Muhurat
                        *_make_bars(datetime(2021, 2, 24, 16, 15, tzinfo=IST_TIMEZONE), 5, with_greeks=True),   # Feb 24 2021 halt extension
                        *_make_bars(datetime(2021, 11, 4, 18, 30, tzinfo=IST_TIMEZONE), 3, with_greeks=True),   # <30 bars Diwali 2021
                        *_make_bars(datetime(2022, 10, 24, 18, 30, tzinfo=IST_TIMEZONE), 3, with_greeks=True),  # <30 bars Diwali 2022
                        *_make_bars(datetime(2024, 11, 1, 18, 30, tzinfo=IST_TIMEZONE), 3, with_greeks=True),   # <30 bars Diwali 2024
                    ],
                }
            ],
            has_options=True,
        )
    finally:
        db.close()

    rep_dir = tmp_path / "audit_reports"
    rc = audit.main(
        [
            "--data-root", str(cfg.data_root),
            "--tier", "1",
            "--deep",
            "--check-sessions",
            "--check-ohlc",
            "--report-out", str(rep_dir),
            "--json",
        ]
    )
    out = capsys.readouterr()
    assert rc == 0
    payload = json.loads(out.out)
    assert payload["ist_sessions"]["outside_session_count"] == 0
    txts = list(rep_dir.glob("audit_tier1_*.txt"))
    jsons = list(rep_dir.glob("audit_tier1_*.json"))
    assert len(txts) == 1 and len(jsons) == 1
    assert list(rep_dir.glob("*.tmp")) == []
    txt_body = txts[0].read_text(encoding="utf-8")
    assert "=== ERROR SUMMARY (0 total) ===" in txt_body
    assert "Saved detailed reports:" in out.err

    # Verify 17:30 on 2021-02-24 is STILL rejected cleanly
    cfg_bad = _make_config(tmp_path / "bad_ext")
    db_bad = StateDB(cfg_bad.db_path)
    db_bad.init_schema()
    try:
        _seed_contract_and_finalize(
            db_bad,
            cfg_bad,
            u_nifty,
            "2021-02-25",
            [
                {
                    "symbol": "NSE:NIFTY21FEB14500PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 14500.0,
                    "supports_greeks": True,
                    "rows": _make_bars(datetime(2021, 2, 24, 17, 30, tzinfo=IST_TIMEZONE), 1, with_greeks=True),
                }
            ],
            has_options=True,
        )
    finally:
        db_bad.close()

    res_bad = audit.check_ist_sessions_and_truncation(cfg_bad.parquet_dir)
    assert res_bad["outside_session_count"] == 1


def test_stock_null_greeks_skipped_when_pipeline_meta_opt_out_while_index_still_warns(
    tmp_path: Path, capsys
) -> None:
    cfg = _make_config(tmp_path / "optout")
    db = StateDB(cfg.db_path)
    db.init_schema()
    try:
        db.set_meta("include_greeks_stocks", "false")
        u_stk = UnderlyingRecord(Exchange.NSE, AssetClass.STOCK, "RELIANCE", "NSE:RELIANCE-EQ", 4, "FO_MASTER")
        u_idx = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        t_stk = datetime(2026, 10, 27, 9, 15, tzinfo=IST_TIMEZONE)
        t_idx = datetime(2026, 10, 27, 9, 15, tzinfo=IST_TIMEZONE)
        _seed_contract_and_finalize(
            db,
            cfg,
            u_stk,
            "2026-10-27",
            [
                {
                    "symbol": "NSE:RELIANCE26OCT2800CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 2800.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_stk, 5, base_price=50.0, with_greeks=False),
                },
                {
                    "symbol": "NSE:RELIANCE26OCT2800PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 2800.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_stk, 5, base_price=40.0, with_greeks=False),
                },
            ],
            has_options=True,
        )
        _seed_contract_and_finalize(
            db,
            cfg,
            u_idx,
            "2026-10-27",
            [
                {
                    "symbol": "NSE:NIFTY26OCT25000CE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.CE,
                    "strike": 25000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_idx, 5, base_price=120.0, with_greeks=False),
                },
                {
                    "symbol": "NSE:NIFTY26OCT25000PE",
                    "instrument_type": InstrumentType.OPT,
                    "right": OptionRight.PE,
                    "strike": 25000.0,
                    "supports_greeks": True,
                    "rows": _make_bars(t_idx, 5, base_price=110.0, with_greeks=False),
                },
            ],
            has_options=True,
        )
    finally:
        db.close()

    rc = audit.main(["--data-root", str(cfg.data_root), "--json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    null_warns = [w for w in payload["warnings"] if w["code"] == "NULL_GREEKS_NSE_BSE_OPT"]
    assert [w["root_name"] for w in null_warns] == ["NIFTY"]

