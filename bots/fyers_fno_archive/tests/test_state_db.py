"""Offline unit tests for Step 2 (src/state_db.py) using pytest tmp_path (%TEMP%)."""

from __future__ import annotations

import gzip
import json
import shutil
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from src.config import PriorityTier
from src.models import (
    AssetClass,
    ContractRecord,
    ContractStatus,
    Exchange,
    ExpiryStatus,
    InstrumentType,
    OptionRight,
    UnderlyingRecord,
)
from src.state_db import DatabaseIntegrityError, StateDB


def _seed_underlying_and_expiry(db: StateDB) -> tuple[int, int]:
    u = UnderlyingRecord(
        exchange=Exchange.NSE,
        asset_class=AssetClass.INDEX,
        root_name="NIFTY",
        api_symbol="NSE:NIFTY50-INDEX",
        priority_tier=PriorityTier.NSE_INDEX,
        source="FO_MASTER",
    )
    db.upsert_underlyings([u])
    underlyings = db.get_underlyings_for_expiry_scan(tier=PriorityTier.NSE_INDEX)
    assert len(underlyings) == 1
    uid = underlyings[0].underlying_id
    assert uid is not None

    db.upsert_expiries(uid, ["2024-06-27"], ["2024-06-27"])
    needing = db.get_expiries_needing_contracts(tier=PriorityTier.NSE_INDEX)
    assert len(needing) == 1
    eid = needing[0].expiry_id
    assert eid is not None
    return uid, eid


def test_schema_wal_mode_pragmas_and_foreign_keys(tmp_path: Path) -> None:
    db_path = tmp_path / "pipeline.db"
    with StateDB(db_path) as db:
        db.init_schema()
        mode = db._conn.execute("PRAGMA journal_mode;").fetchone()[0]
        sync = db._conn.execute("PRAGMA synchronous;").fetchone()[0]
        fk = db._conn.execute("PRAGMA foreign_keys;").fetchone()[0]
        timeout = db._conn.execute("PRAGMA busy_timeout;").fetchone()[0]
        tables = {
            row[0]
            for row in db._conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        indexes = {
            row[0]
            for row in db._conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index'"
            ).fetchall()
        }

        assert str(mode).lower() == "wal"
        assert int(sync) == 1  # NORMAL
        assert int(fk) == 1
        assert int(timeout) == 30000
        assert {"underlyings", "expiries", "contracts", "rate_limit_daily"} <= tables
        assert {
            "idx_expiries_status",
            "idx_contracts_expiry_status",
            "idx_underlyings_tier",
        } <= indexes
        assert db.quick_check() is True

        # Foreign key enforcement prevents orphan expiry rows
        with pytest.raises(sqlite3.IntegrityError):
            db.upsert_expiries(99999, ["2024-06-27"], [])


def test_upsert_idempotency_and_priority_upgrade(tmp_path: Path) -> None:
    with StateDB(tmp_path / "pipeline.db") as db:
        db.init_schema()
        hist = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.STOCK,
            root_name="INFY",
            api_symbol="NSE:INFY-EQ",
            priority_tier=PriorityTier.NSE_STOCK_HISTORICAL,
            source="CM_PROBE",
        )
        assert db.upsert_underlyings([hist]) == 1
        assert db.upsert_underlyings([hist]) == 0

        uid = db.get_underlyings_for_expiry_scan()[0].underlying_id
        assert uid is not None
        db.update_underlying_scan(uid, has_fo=True, last_scan="2024-06-28")

        active = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.STOCK,
            root_name="INFY",
            api_symbol="NSE:INFY-EQ",
            priority_tier=PriorityTier.NSE_STOCK_ACTIVE,
            source="FO_MASTER",
        )
        assert db.upsert_underlyings([active]) == 1
        stored = db.get_underlying_by_id(uid)
        assert stored is not None
        assert stored.priority_tier == PriorityTier.NSE_STOCK_ACTIVE
        assert stored.source == "FO_MASTER"
        assert stored.has_fo_history is True
        assert stored.last_expiry_scan == "2024-06-28"

        # Expiries merge futures + options flags cleanly and stay idempotent
        assert db.upsert_expiries(uid, ["2024-06-27"], []) == 1
        assert db.upsert_expiries(uid, ["2024-06-27"], []) == 0
        assert db.upsert_expiries(uid, ["2024-06-27"], ["2024-06-27"]) == 1
        exp = db.get_expiries_needing_contracts()[0]
        assert exp.has_futures is True
        assert exp.has_options is True


def test_scoped_contract_uniqueness_across_expiries(tmp_path: Path) -> None:
    with StateDB(tmp_path / "pipeline.db") as db:
        db.init_schema()
        u = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.INDEX,
            root_name="NIFTY",
            api_symbol="NSE:NIFTY50-INDEX",
            priority_tier=PriorityTier.NSE_INDEX,
            source="FO_MASTER",
        )
        db.upsert_underlyings([u])
        uid = db.get_underlyings_for_expiry_scan()[0].underlying_id
        assert uid is not None

        db.upsert_expiries(uid, ["2024-03-27", "2024-03-28"], ["2024-03-27", "2024-03-28"])
        exps = db.get_expiries_needing_contracts()
        assert len(exps) == 2
        e1_id = exps[0].expiry_id
        e2_id = exps[1].expiry_id
        assert e1_id is not None and e2_id is not None

        shared_symbol = "NSE:NIFTY24MAR22000CE"
        c1 = ContractRecord(
            expiry_id=e1_id,
            contract_symbol=shared_symbol,
            instrument_type=InstrumentType.OPT,
            right=OptionRight.CE,
            strike=22000.0,
            supports_greeks=True,
        )
        c2 = ContractRecord(
            expiry_id=e2_id,
            contract_symbol=shared_symbol,
            instrument_type=InstrumentType.OPT,
            right=OptionRight.CE,
            strike=22000.0,
            supports_greeks=True,
        )

        # Same contract_symbol allowed across two distinct expiry_ids; duplicate within same expiry is ignored
        assert db.mark_expiry_contracts_fetched(e1_id, [c1, c1]) == 1
        assert db.mark_expiry_contracts_fetched(e2_id, [c2]) == 1

        list1 = db.get_contracts_for_expiry(e1_id, [ContractStatus.PENDING])
        list2 = db.get_contracts_for_expiry(e2_id, [ContractStatus.PENDING])
        assert len(list1) == 1 and len(list2) == 1
        assert list1[0].contract_id != list2[0].contract_id


def test_contract_and_expiry_lifecycle_parity_and_offload(tmp_path: Path) -> None:
    with StateDB(tmp_path / "pipeline.db") as db:
        db.init_schema()
        _, eid = _seed_underlying_and_expiry(db)

        contracts = [
            ContractRecord(
                expiry_id=eid,
                contract_symbol="NSE:NIFTY24JUNFUT",
                instrument_type=InstrumentType.FUT,
                right=OptionRight.XX,
                strike=0.0,
                supports_greeks=False,
            ),
            ContractRecord(
                expiry_id=eid,
                contract_symbol="NSE:NIFTY24JUN23500CE",
                instrument_type=InstrumentType.OPT,
                right=OptionRight.CE,
                strike=23500.0,
                supports_greeks=True,
            ),
            ContractRecord(
                expiry_id=eid,
                contract_symbol="NSE:NIFTY24JUN99999PE",
                instrument_type=InstrumentType.OPT,
                right=OptionRight.PE,
                strike=99999.0,
                supports_greeks=True,
            ),
        ]
        assert db.mark_expiry_contracts_fetched(eid, contracts) == 3
        assert len(db.get_expiries_needing_contracts()) == 0
        pending_exp = db.get_next_pending_expiries(limit=10)
        assert len(pending_exp) == 1 and pending_exp[0].expiry_id == eid

        db.update_expiry_status(eid, ExpiryStatus.IN_PROGRESS)
        db_contracts = db.get_contracts_for_expiry(eid, [ContractStatus.PENDING])
        c_fut, c_opt, c_nodata = db_contracts

        db.update_contract_status(c_fut.contract_id, ContractStatus.IN_PROGRESS)  # type: ignore[arg-type]
        db.update_contract_status(
            c_fut.contract_id,  # type: ignore[arg-type]
            ContractStatus.FAILED,
            error="Timeout",
        )
        failed_list = db.get_contracts_for_expiry(eid, [ContractStatus.FAILED])
        assert failed_list[0].retry_count == 1
        assert failed_list[0].last_error == "Timeout"

        db.update_contract_status(
            c_fut.contract_id,  # type: ignore[arg-type]
            ContractStatus.DONE,
            row_count=375,
            min_ts=1719460500,
            max_ts=1719482940,
            chunks_fetched=1,
        )
        db.update_contract_status(
            c_opt.contract_id,  # type: ignore[arg-type]
            ContractStatus.DONE,
            row_count=350,
            min_ts=1719460500,
            max_ts=1719482940,
            chunks_fetched=1,
        )
        # Cannot finalize while c_nodata is still PENDING
        with pytest.raises(ValueError, match="non-terminal"):
            db.mark_expiry_finalized(eid, "rel/path.parquet", 725, 4096, "abc123", ["2024-06-27"])

        db.update_contract_status(c_nodata.contract_id, ContractStatus.NO_DATA)  # type: ignore[arg-type]

        # Parity mismatch must be rejected
        with pytest.raises(ValueError, match="parity mismatch"):
            db.mark_expiry_finalized(eid, "rel/path.parquet", 724, 4096, "abc123", ["2024-06-27"])

        # Cannot mark OFFLOADED before FINALIZED
        with pytest.raises(ValueError, match="must be FINALIZED"):
            db.mark_expiry_offloaded(eid)

        db.mark_expiry_finalized(
            eid,
            "exchange=NSE/asset_class=INDEX/underlying=NIFTY/year=2024/expiry=2024-06-27.parquet",
            725,
            4096,
            "deadbeef" * 8,
            ["2024-06-26", "2024-06-27"],
        )
        assert db.get_expiry_row_parity(eid) == (725, 725)
        assert db.verify_expiry_row_parity(eid) is True
        assert len(db.get_finalized_expiries()) == 1

        db.mark_expiry_offloaded(eid)
        offloaded = db.get_expiry_by_id(eid)
        assert offloaded is not None
        assert offloaded.status == ExpiryStatus.OFFLOADED
        assert offloaded.offloaded_at is not None
        assert json.loads(offloaded.trading_dates_json or "[]") == ["2024-06-26", "2024-06-27"]


def test_crash_reset_missing_shard_reset_refetch_and_empty(tmp_path: Path) -> None:
    with StateDB(tmp_path / "pipeline.db") as db:
        db.init_schema()
        _, eid = _seed_underlying_and_expiry(db)
        c1 = ContractRecord(
            expiry_id=eid,
            contract_symbol="NSE:NIFTY24JUNFUT",
            instrument_type=InstrumentType.FUT,
            right=OptionRight.XX,
        )
        c2 = ContractRecord(
            expiry_id=eid,
            contract_symbol="NSE:NIFTY24JUN23500CE",
            instrument_type=InstrumentType.OPT,
            right=OptionRight.CE,
            strike=23500.0,
            supports_greeks=True,
        )
        db.mark_expiry_contracts_fetched(eid, [c1, c2])
        rows = db.get_contracts_for_expiry(eid, [ContractStatus.PENDING])
        c1_id, c2_id = rows[0].contract_id, rows[1].contract_id
        assert c1_id is not None and c2_id is not None

        db.update_expiry_status(eid, ExpiryStatus.IN_PROGRESS)
        db.update_contract_status(c1_id, ContractStatus.DONE, row_count=100)
        db.update_contract_status(c2_id, ContractStatus.IN_PROGRESS)

        # Startup crash sweep resets IN_PROGRESS only, preserving DONE
        exp_reset, con_reset = db.reset_stale_in_progress()
        assert (exp_reset, con_reset) == (1, 1)
        assert len(db.get_contracts_for_expiry(eid, [ContractStatus.DONE])) == 1
        assert len(db.get_contracts_for_expiry(eid, [ContractStatus.PENDING])) == 1

        # Missing staging shard resets only the affected DONE contract
        assert db.reset_contracts_to_pending([c1_id], error="Missing staging shard") == 1
        reset_c1 = db.get_contracts_for_expiry(eid, [ContractStatus.PENDING])
        assert any(c.contract_id == c1_id and c.row_count == 0 and c.last_error == "Missing staging shard" for c in reset_c1)

        # Refetch clears finalized metadata and resets contracts
        db.update_contract_status(c1_id, ContractStatus.DONE, row_count=50)
        db.update_contract_status(c2_id, ContractStatus.NO_DATA)
        db.mark_expiry_finalized(eid, "p.parquet", 50, 128, "aa" * 32, ["2024-06-27"])
        assert db.reset_expiries_for_refetch([eid]) == 1
        exp_after = db.get_expiry_by_id(eid)
        assert exp_after is not None
        assert exp_after.status == ExpiryStatus.PENDING
        assert exp_after.contracts_fetched is False
        assert exp_after.sha256 is None
        assert len(db.get_contracts_for_expiry(eid, [ContractStatus.PENDING])) == 2

        db.mark_expiry_empty(eid)
        empty_exp = db.get_expiry_by_id(eid)
        assert empty_exp is not None and empty_exp.status == ExpiryStatus.EMPTY


def test_daily_quota_and_thread_safe_concurrent_writes(tmp_path: Path) -> None:
    with StateDB(tmp_path / "pipeline.db") as db:
        db.init_schema()
        assert db.get_daily_requests("2024-06-27") == 0

        def worker(idx: int) -> int:
            return db.increment_daily_requests("2024-06-27", delta=1, rate_limit_hit=(idx % 4 == 0))

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(worker, range(40)))

        assert max(results) == 40
        count, hits = db.get_daily_metrics("2024-06-27")
        assert count == 40
        assert hits == 10
        assert db.get_daily_requests("2024-06-27") == 40


def test_backup_gzip_integrity_gate_rotation_and_wal_truncate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "pipeline.db"
    backup_dir = tmp_path / "backups"

    with StateDB(db_path) as db:
        db.init_schema()
        _, eid = _seed_underlying_and_expiry(db)
        assert eid >= 1

        # WAL file has frames before checkpoint, and truncates to 0 bytes afterward
        wal_path = tmp_path / "pipeline.db-wal"
        assert wal_path.exists()
        assert wal_path.stat().st_size > 0
        db.checkpoint_wal_truncate()
        assert wal_path.stat().st_size == 0

        # Pre-seed 3 older backups to test keep_last=3 rotation
        backup_dir.mkdir(parents=True, exist_ok=True)
        for old_day in ("20261218", "20261219", "20261220"):
            (backup_dir / f"pipeline_{old_day}.db.gz").write_bytes(b"old-backup")

        monkeypatch.setattr("src.state_db._ist_date_compact", lambda: "20261221")
        gz_path = db.backup_gzip(backup_dir, keep_last=3)
        assert gz_path == backup_dir / "pipeline_20261221.db.gz"
        assert gz_path.exists()

        remaining = sorted(p.name for p in backup_dir.glob("pipeline_*.db.gz"))
        assert remaining == [
            "pipeline_20261219.db.gz",
            "pipeline_20261220.db.gz",
            "pipeline_20261221.db.gz",
        ]
        # No leftover .tmp files
        assert list(backup_dir.glob("*.tmp")) == []

        # Verify restored gzip backup is a valid SQLite database containing our seeded underlying
        restored_db = tmp_path / "restored.db"
        with gzip.open(gz_path, "rb") as src, open(restored_db, "wb") as dst:
            shutil.copyfileobj(src, dst)
        r_conn = sqlite3.connect(str(restored_db))
        try:
            cnt = r_conn.execute("SELECT COUNT(*) FROM underlyings").fetchone()[0]
            assert cnt == 1
        finally:
            r_conn.close()

        # If quick_check fails, backup_gzip must abort and NOT overwrite existing healthy backup
        original_bytes = gz_path.read_bytes()
        monkeypatch.setattr(db, "quick_check", lambda: False)
        with pytest.raises(DatabaseIntegrityError):
            db.backup_gzip(backup_dir, keep_last=3)
        assert gz_path.read_bytes() == original_bytes


def test_backup_gzip_evicts_page_cache_via_posix_fadvise_safely(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os

    db_path = tmp_path / "pipeline.db"
    backup_dir = tmp_path / "backups"
    advised: list[tuple[int, int, int, int]] = []

    def _spy_fadvise(fd: int, offset: int, length: int, advice: int) -> None:
        advised.append((fd, offset, length, advice))

    monkeypatch.setattr(os, "posix_fadvise", _spy_fadvise, raising=False)
    monkeypatch.setattr(os, "POSIX_FADV_DONTNEED", 4, raising=False)

    with StateDB(db_path) as db:
        db.init_schema()
        _seed_underlying_and_expiry(db)
        monkeypatch.setattr("src.state_db._ist_date_compact", lambda: "20261229")
        gz_path = db.backup_gzip(backup_dir, keep_last=3)
        assert gz_path.is_file()
        assert advised == [
            (advised[0][0], 0, 0, 4),
            (advised[1][0], 0, 0, 4),
        ]

        # OSError from posix_fadvise must never fail online backup.
        monkeypatch.setattr(
            os,
            "posix_fadvise",
            lambda *_a: (_ for _ in ()).throw(OSError("EINVAL")),
            raising=False,
        )
        gz_path2 = db.backup_gzip(backup_dir, keep_last=3)
        assert gz_path2.is_file()
