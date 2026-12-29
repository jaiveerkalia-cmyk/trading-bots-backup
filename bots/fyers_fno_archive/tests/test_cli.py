"""Offline tests for Step 9: CLI commands, orchestrator loop, signal teardown, bench_zstd, and Dockerfile audit."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import httpx
import io
import json
import logging
from pathlib import Path
import signal
import sys
from typing import Any, Optional

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import respx

import src.cli as cli
from src.auth import AuthFatalError, AuthManager
from src.config import AppConfig, PriorityTier
from src.discovery import DiscoveryWindowPausedError, enumerate_contracts_for_pending_expiries
from src.downloader import _FATAL_IDLE_INTERVAL_SEC, get_finalization_executor, process_expiry, shutdown_finalization_executor
from src.http_client import URL_EXPIRED_CANDLES, URL_EXPIRED_CONTRACTS, FyersDataClient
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
    PARQUET_SCHEMA,
    cleanup_stale_staging_dirs,
    expiry_staging_dir,
    shard_path_for_contract,
    write_contract_staging_shard,
)
from src.rate_limiter import DailyQuotaExhaustedError, DiskQuotaError, DiskSpaceLowError, PipelinePausedError, ThreeTierRateLimiter
from src.state_db import DatabaseIntegrityError, StateDB
from scripts.bench_zstd import benchmark_zstd_levels

_IST = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")


class _FakeClock:
    def __init__(self, start_ist: datetime) -> None:
        self.wall_sec = start_ist.timestamp()
        self.mono_sec = 1000.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.wall_sec

    def monotonic(self) -> float:
        return self.mono_sec

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.wall_sec += seconds
        self.mono_sec += seconds


def _make_config(tmp_path: Path, *, ensure_dirs: bool = True) -> AppConfig:
    cfg = AppConfig(
        fyers_client_id="XX99999",
        fyers_app_id="APP123456-100",
        fyers_secret_key="SUPER_SECRET_KEY_VALUE",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="4321",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=tmp_path / "data",
        max_concurrency=4,
        mcx_max_concurrency=2,
        mcx_chunk_days=45,
        rate_limit_per_sec=8,
        rate_limit_per_min=460,
        rate_limit_per_day=485_000,
        cooldown_on_429_sec=65,
        min_free_disk_gb=15.0,
        market_pause_enabled=True,
        use_http2=False,
    )
    if ensure_dirs:
        cfg.ensure_directories()
    return cfg


def _write_env_file(env_path: Path, data_root: Path) -> None:
    env_path.write_text(
        "\n".join(
            [
                "FYERS_CLIENT_ID=XX99999",
                "FYERS_APP_ID=APP123456-100",
                "FYERS_SECRET_KEY=SUPER_SECRET_KEY_VALUE",
                "FYERS_REDIRECT_URI=http://127.0.0.1:8080/callback",
                "FYERS_PIN=4321",
                "FYERS_TOTP_KEY=JBSWY3DPEHPK3PXP",
                f"DATA_ROOT={data_root.as_posix()}",
                "USE_HTTP2=false",
            ]
        )
        + "\n",
        encoding="utf-8",
    )


def _seed_sample_expiry(
    db: StateDB,
    *,
    tier: int = 1,
    expiry_date: str = "2024-03-28",
    exp_status: ExpiryStatus = ExpiryStatus.PENDING,
    contract_statuses: tuple[ContractStatus, ...] = (ContractStatus.PENDING,),
    row_counts: Optional[tuple[int, ...]] = None,
) -> tuple[UnderlyingRecord, ExpiryRecord, list[ContractRecord]]:
    root = "NIFTY" if tier == 1 else "RELIANCE"
    asset = AssetClass.INDEX if tier == 1 else AssetClass.STOCK
    api_sym = "NSE:NIFTY50-INDEX" if tier == 1 else "NSE:RELIANCE-EQ"
    db.upsert_underlyings(
        [
            UnderlyingRecord(
                exchange=Exchange.NSE,
                asset_class=asset,
                root_name=root,
                api_symbol=api_sym,
                priority_tier=tier,
                source="FO_MASTER",
                has_fo_history=True,
            )
        ]
    )
    underlying = db.get_underlyings_for_expiry_scan(tier=tier)[0]
    assert underlying.underlying_id is not None

    db.upsert_expiries(underlying.underlying_id, [], [expiry_date])
    expiry = db.get_expiries_needing_contracts(tier=tier)[0]
    assert expiry.expiry_id is not None

    contracts_in: list[ContractRecord] = []
    for idx, _ in enumerate(contract_statuses):
        strike = 22000.0 + idx * 100.0
        contracts_in.append(
            ContractRecord(
                expiry_id=expiry.expiry_id,
                contract_symbol=f"NSE:{root}24MAR{int(strike)}CE",
                instrument_type=InstrumentType.OPT,
                right=OptionRight.CE,
                strike=strike,
                parse_warning=False,
                supports_greeks=True,
                status=ContractStatus.PENDING,
            )
        )
    db.mark_expiry_contracts_fetched(expiry.expiry_id, contracts_in)
    stored_contracts = db.get_contracts_for_expiry(expiry.expiry_id, [ContractStatus.PENDING])

    for idx, (c_rec, target_status) in enumerate(zip(stored_contracts, contract_statuses)):
        assert c_rec.contract_id is not None
        if target_status != ContractStatus.PENDING:
            rows = row_counts[idx] if row_counts is not None else (5 if target_status == ContractStatus.DONE else 0)
            db.update_contract_status(
                c_rec.contract_id,
                target_status,
                row_count=rows,
                error="sample_error" if target_status == ContractStatus.FAILED else None,
            )

    if exp_status != ExpiryStatus.PENDING and exp_status != ExpiryStatus.FINALIZED:
        db.update_expiry_status(expiry.expiry_id, exp_status)

    refreshed_exp = db.get_expiry_by_id(expiry.expiry_id)
    assert refreshed_exp is not None
    refreshed_contracts = db.get_contracts_for_expiry(
        expiry.expiry_id,
        list(ContractStatus),
    )
    return underlying, refreshed_exp, refreshed_contracts


def test_cli_parser_subcommands_and_tier_validation() -> None:
    parser = cli.build_parser()

    args_disc = parser.parse_args(["discover", "--tiers", "1,3,5", "--no-cm-probe", "--incremental"])
    assert args_disc.command == "discover"
    assert cli.parse_tiers_arg(args_disc.tiers) == [1, 3, 5]
    assert args_disc.no_cm_probe is True
    assert args_disc.incremental is True

    args_dl = parser.parse_args(["--env-file", "custom.env", "download", "--tiers", "1,2", "--max-expiries", "5", "--ignore-market-hours"])
    assert args_dl.env_file == Path("custom.env")
    assert args_dl.max_expiries == 5
    assert args_dl.ignore_market_hours is True

    args_run = parser.parse_args(["run", "--env-file", "alt.env", "--once"])
    assert args_run.env_file == Path("alt.env")
    assert args_run.once is True

    args_off = parser.parse_args(["mark-offloaded", "--hashes", "manifest.txt", "--dry-run"])
    assert args_off.hashes == Path("manifest.txt")
    assert args_off.dry_run is True

    args_refetch = parser.parse_args(["refetch-expiries", "--expiry-ids", "101,102"])
    assert cli._parse_expiry_ids(args_refetch.expiry_ids) == [101, 102]

    args_reset = parser.parse_args(["reset-expiry", "201", "202", "--dry-run"])
    assert cli._parse_expiry_ids(args_reset.expiry_ids_pos) == [201, 202]
    assert args_reset.dry_run is True

    with pytest.raises(ValueError, match="Invalid tier"):
        cli.parse_tiers_arg("1,9")
    with pytest.raises(ValueError, match="Invalid tier"):
        cli.parse_tiers_arg("0")


def test_logging_caps_third_party_and_redacts_secrets(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    stream = io.StringIO()
    redactor = cli.configure_logging(
        level=logging.INFO,
        config=cfg,
        extra_secrets=["RAW_ACCESS_TOKEN_XYZ"],
        stream=stream,
    )
    assert redactor is not None
    assert logging.getLogger("httpx").level == logging.WARNING
    assert logging.getLogger("httpcore").level == logging.WARNING
    assert logging.getLogger("hpack").level == logging.WARNING

    test_logger = logging.getLogger("tests.redaction")
    test_logger.info(
        "Auth failed for %s pin=%s totp=%s secret=%s header=Bearer MY_BEARER_TOK %s:%s",
        cfg.fyers_client_id,
        cfg.fyers_pin,
        cfg.fyers_totp_key,
        cfg.fyers_secret_key,
        cfg.fyers_app_id,
        "RAW_ACCESS_TOKEN_XYZ",
    )
    try:
        raise RuntimeError(f"boom {cfg.fyers_secret_key} / RAW_ACCESS_TOKEN_XYZ")
    except RuntimeError:
        test_logger.exception("Caught failure")

    output = stream.getvalue()
    for secret in (
        cfg.fyers_client_id,
        cfg.fyers_pin,
        cfg.fyers_totp_key,
        cfg.fyers_secret_key,
        "RAW_ACCESS_TOKEN_XYZ",
        "MY_BEARER_TOK",
    ):
        assert secret not in output
    assert "[REDACTED]" in output


def test_sidecar_commands_never_sweep_tmp_or_reset_in_progress(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    env_path = tmp_path / ".env"
    _write_env_file(env_path, cfg.data_root)

    # Seed an active IN_PROGRESS expiry + IN_PROGRESS contract AND a separate FINALIZED expiry.
    db = StateDB(cfg.db_path)
    db.init_schema()
    _, exp_active, contracts_active = _seed_sample_expiry(
        db,
        tier=1,
        expiry_date="2024-03-28",
        exp_status=ExpiryStatus.IN_PROGRESS,
        contract_statuses=(ContractStatus.IN_PROGRESS, ContractStatus.FAILED),
    )
    _, exp_fin, _ = _seed_sample_expiry(
        db,
        tier=4,
        expiry_date="2024-04-25",
        exp_status=ExpiryStatus.PENDING,
        contract_statuses=(ContractStatus.DONE,),
        row_counts=(3,),
    )
    assert exp_active.expiry_id is not None
    assert exp_fin.expiry_id is not None
    pq_rel = "exchange=NSE/asset_class=STOCK/underlying=RELIANCE/year=2024/expiry=2024-04-25.parquet"
    pq_abs = cfg.parquet_dir / pq_rel
    pq_abs.parent.mkdir(parents=True, exist_ok=True)
    pq_abs.write_bytes(b"parquet-bytes-for-hash")
    real_sha = hashlib.sha256(b"parquet-bytes-for-hash").hexdigest()
    db.mark_expiry_finalized(exp_fin.expiry_id, pq_rel, 3, len(b"parquet-bytes-for-hash"), real_sha, ["2024-04-25"])

    # Also create live .tmp files in staging/ and parquet/ that sidecar MUST NEVER delete.
    live_staging_tmp = cfg.staging_dir / f"expiry_{exp_active.expiry_id}" / "live_shard.feather.tmp"
    live_staging_tmp.parent.mkdir(parents=True, exist_ok=True)
    live_staging_tmp.write_bytes(b"in-flight-shard")
    live_parquet_tmp = cfg.parquet_dir / "in_flight.parquet.tmp"
    live_parquet_tmp.write_bytes(b"in-flight-merge")

    # Seed another resettable PENDING expiry so refetch-expiries runs cleanly too.
    _, exp_idle, _ = _seed_sample_expiry(
        db,
        tier=4,
        expiry_date="2024-05-30",
        exp_status=ExpiryStatus.FAILED,
        contract_statuses=(ContractStatus.FAILED,),
    )
    assert exp_idle.expiry_id is not None

    manifest = tmp_path / "manifest.txt"
    manifest.write_text(f"{real_sha}  {pq_rel}\n", encoding="utf-8")

    # Monkeypatch dangerous startup calls so any sidecar invocation explodes immediately.
    monkeypatch.setattr(
        cli,
        "sweep_orphan_tmp_files",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("sidecar must not sweep .tmp")),
    )
    monkeypatch.setattr(
        cli,
        "configure_arrow_runtime",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("sidecar must not tune runtime")),
    )
    monkeypatch.setattr(
        StateDB,
        "reset_stale_in_progress",
        lambda self: (_ for _ in ()).throw(AssertionError("sidecar must not reset IN_PROGRESS")),
    )

    assert cli.main(["--env-file", str(env_path), "status", "--json"]) == 0
    status_json = json.loads(capsys.readouterr().out)
    assert status_json["expiries_by_status"]["IN_PROGRESS"] == 1
    assert status_json["contracts_by_status"]["IN_PROGRESS"] == 1

    assert cli.main(["--env-file", str(env_path), "set-token", "SECRET_SIDECAR_TOK"]) == 0
    assert "SECRET_SIDECAR_TOK" not in capsys.readouterr().out

    assert cli.main(["--env-file", str(env_path), "backup"]) == 0
    assert cli.main(["--env-file", str(env_path), "retry-failed", "--tiers", "4"]) == 0
    assert cli.main(["--env-file", str(env_path), "reset-expiry", str(exp_idle.expiry_id)]) == 0
    assert cli.main(["--env-file", str(env_path), "mark-offloaded", "--hashes", str(manifest)]) == 0

    # Refusing reset of an active IN_PROGRESS expiry must fail cleanly without touching DB state.
    assert cli.main(["--env-file", str(env_path), "refetch-expiries", "--expiry-ids", str(exp_active.expiry_id)]) == 1

    # Confirm live .tmp files and IN_PROGRESS rows are completely untouched.
    assert live_staging_tmp.exists()
    assert live_parquet_tmp.exists()
    active_exp_after = db.get_expiry_by_id(exp_active.expiry_id)
    assert active_exp_after is not None and active_exp_after.status == ExpiryStatus.IN_PROGRESS
    active_cons_after = db.get_contracts_for_expiry(exp_active.expiry_id, [ContractStatus.IN_PROGRESS])
    assert len(active_cons_after) == 1
    assert active_cons_after[0].contract_id == contracts_active[0].contract_id
    db.close()


def test_readonly_status_without_db_does_not_create_files(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    data_root = tmp_path / "uninitialized_data"
    env_path = tmp_path / ".env"
    _write_env_file(env_path, data_root)

    rc = cli.main(["--env-file", str(env_path), "status", "--json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["db_exists"] is False
    assert not data_root.exists()


def test_set_token_stdin_and_no_echo(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    env_path = tmp_path / ".env"
    _write_env_file(env_path, cfg.data_root)

    fake_stdin = io.StringIO("STDIN_ONLY_TOKEN_SECRET_999\n")
    monkeypatch.setattr(fake_stdin, "isatty", lambda: False)
    monkeypatch.setattr(sys, "stdin", fake_stdin)

    rc = cli.main(["--env-file", str(env_path), "set-token"])
    assert rc == 0
    captured = capsys.readouterr()
    assert "STDIN_ONLY_TOKEN_SECRET_999" not in captured.out
    assert "STDIN_ONLY_TOKEN_SECRET_999" not in captured.err

    cached = json.loads(cfg.token_cache_path.read_text(encoding="utf-8"))
    assert cached["access_token"] == "STDIN_ONLY_TOKEN_SECRET_999"
    assert cached["source"] == "manual"


def test_backup_integrity_gate_preserves_existing_backup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    env_path = tmp_path / ".env"
    _write_env_file(env_path, cfg.data_root)

    db = StateDB(cfg.db_path)
    db.init_schema()
    db.close()

    assert cli.main(["--env-file", str(env_path), "backup"]) == 0
    backups_before = list(cfg.backups_dir.glob("pipeline_*.db.gz"))
    assert len(backups_before) == 1
    healthy_bytes = backups_before[0].read_bytes()

    monkeypatch.setattr(StateDB, "quick_check", lambda self: False)
    assert cli.main(["--env-file", str(env_path), "backup"]) == 1
    backups_after = list(cfg.backups_dir.glob("pipeline_*.db.gz"))
    assert len(backups_after) == 1
    assert backups_after[0].read_bytes() == healthy_bytes


def test_mark_offloaded_sha256_gate_dry_run_and_windows_paths(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    env_path = tmp_path / ".env"
    _write_env_file(env_path, cfg.data_root)

    db = StateDB(cfg.db_path)
    db.init_schema()
    _, exp, _ = _seed_sample_expiry(
        db,
        tier=1,
        expiry_date="2024-03-28",
        exp_status=ExpiryStatus.PENDING,
        contract_statuses=(ContractStatus.DONE,),
        row_counts=(4,),
    )
    assert exp.expiry_id is not None

    rel_path = "exchange=NSE/asset_class=INDEX/underlying=NIFTY/year=2024/expiry=2024-03-28.parquet"
    abs_path = cfg.parquet_dir / rel_path
    abs_path.parent.mkdir(parents=True, exist_ok=True)
    content = b"PARQUET_SAMPLE_CONTENT_V1"
    abs_path.write_bytes(content)
    real_sha = hashlib.sha256(content).hexdigest()
    db.mark_expiry_finalized(exp.expiry_id, rel_path, 4, len(content), real_sha, ["2024-03-28"])
    db.close()

    # 1. Corrupted hash -> must refuse deletion and exit 1
    bad_manifest = tmp_path / "bad_hashes.txt"
    bad_manifest.write_text(f"{'0' * 64}  {rel_path}\n", encoding="utf-8")
    assert cli.main(["--env-file", str(env_path), "mark-offloaded", "--hashes", str(bad_manifest)]) == 1
    assert abs_path.exists()
    with StateDB(cfg.db_path) as check_db:
        exp_row = check_db.get_expiry_by_id(exp.expiry_id)
        assert exp_row is not None and exp_row.status == ExpiryStatus.FINALIZED

    # 2. Valid Windows-style path with --dry-run -> exits 0 but keeps file & status FINALIZED
    win_rel = r"D:\Archive\parquet\exchange=NSE\asset_class=INDEX\underlying=NIFTY\year=2024\expiry=2024-03-28.parquet"
    good_manifest = tmp_path / "good_hashes.txt"
    good_manifest.write_text(f"{real_sha}  {win_rel}\n", encoding="utf-8")
    assert cli.main(["--env-file", str(env_path), "mark-offloaded", "--hashes", str(good_manifest), "--dry-run"]) == 0
    assert abs_path.exists()

    # 3. Live mark-offloaded -> deletes file and marks OFFLOADED
    assert cli.main(["--env-file", str(env_path), "mark-offloaded", "--hashes", str(good_manifest)]) == 0
    assert not abs_path.exists()
    with StateDB(cfg.db_path) as check_db:
        exp_row = check_db.get_expiry_by_id(exp.expiry_id)
        assert exp_row is not None
        assert exp_row.status == ExpiryStatus.OFFLOADED
        assert exp_row.offloaded_at is not None


def test_retry_failed_preserves_done_and_filters_tiers(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    db = StateDB(cfg.db_path)
    db.init_schema()

    _, exp_t1, cons_t1 = _seed_sample_expiry(
        db,
        tier=1,
        expiry_date="2024-03-28",
        exp_status=ExpiryStatus.FAILED,
        contract_statuses=(ContractStatus.DONE, ContractStatus.FAILED),
    )
    _, exp_t4, _ = _seed_sample_expiry(
        db,
        tier=4,
        expiry_date="2024-04-25",
        exp_status=ExpiryStatus.FAILED,
        contract_statuses=(ContractStatus.FAILED,),
    )
    assert exp_t1.expiry_id is not None and exp_t4.expiry_id is not None

    dry = cli.retry_failed_records(db, tiers=[1], dry_run=True)
    assert dry == {"contracts_reset": 1, "expiries_reset": 1}
    assert db.get_expiry_by_id(exp_t1.expiry_id).status == ExpiryStatus.FAILED

    res = cli.retry_failed_records(db, tiers=[1], dry_run=False)
    assert res == {"contracts_reset": 1, "expiries_reset": 1}
    assert db.get_expiry_by_id(exp_t1.expiry_id).status == ExpiryStatus.PENDING
    assert db.get_contracts_for_expiry(exp_t1.expiry_id, [ContractStatus.DONE])[0].contract_id == cons_t1[0].contract_id
    assert db.get_contracts_for_expiry(exp_t1.expiry_id, [ContractStatus.PENDING])[0].contract_id == cons_t1[1].contract_id
    # Tier 4 must remain FAILED when filtered to Tier 1.
    assert db.get_expiry_by_id(exp_t4.expiry_id).status == ExpiryStatus.FAILED
    db.close()


async def test_run_continuous_loop_discover_download_blackout_backup_and_stop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    db = StateDB(cfg.db_path)
    db.init_schema()
    auth = AuthManager(cfg, cfg.token_cache_path)
    clock = _FakeClock(datetime(2024, 3, 28, 17, 0, tzinfo=_IST))
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        now_fn=clock.now,
        monotonic_fn=clock.monotonic,
        sleep_fn=clock.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client = FyersDataClient(cfg, auth, limiter)
    stop_event = asyncio.Event()
    events: list[str] = []

    async def _fake_discover(*_a: Any, **_kw: Any) -> dict[str, int]:
        events.append("discover")
        return {"underlyings_upserted": 1, "underlyings_scanned": 1, "expiries_upserted": 1, "contracts_inserted": 2}

    async def _fake_download(*_a: Any, **_kw: Any) -> dict[str, int]:
        events.append("download")
        # Move clock into Friday 08:51 IST blackout right after first download finishes.
        clock.wall_sec = datetime(2024, 3, 29, 8, 51, tzinfo=_IST).timestamp()
        return {"expiries_finalized": 1, "expiries_empty": 0, "expiries_failed": 0, "expiries_reset": 0, "contracts_done": 2}

    orig_backup = StateDB.backup_gzip
    orig_ckpt = StateDB.checkpoint_wal_truncate
    orig_quick = StateDB.quick_check

    def _spy_quick(self: StateDB) -> bool:
        events.append("quick_check")
        return orig_quick(self)

    def _spy_backup(self: StateDB, backup_dir: Path, keep_last: int = 3) -> Path:
        events.append("backup_gzip")
        return orig_backup(self, backup_dir, keep_last=keep_last)

    def _spy_ckpt(self: StateDB) -> None:
        events.append("checkpoint_wal_truncate")
        orig_ckpt(self)
        stop_event.set()

    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_discover)
    monkeypatch.setattr(cli, "run_download_loop", _fake_download)
    monkeypatch.setattr(StateDB, "quick_check", _spy_quick)
    monkeypatch.setattr(StateDB, "backup_gzip", _spy_backup)
    monkeypatch.setattr(StateDB, "checkpoint_wal_truncate", _spy_ckpt)

    stats = await cli.run_continuous_loop(
        client,
        db,
        cfg,
        tiers=[1],
        stop_event=stop_event,
        sleep_fn=clock.sleep,
    )
    assert stats["expiries_finalized"] == 1
    assert events[:4] == ["discover", "download", "quick_check", "backup_gzip"]
    assert events[-1] == "checkpoint_wal_truncate"
    assert list(cfg.backups_dir.glob("pipeline_*.db.gz"))
    await client.aclose()
    db.close()


async def test_run_loop_proactive_auth_refresh_window(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(datetime(2024, 3, 28, 6, 34, tzinfo=_IST))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.now, sleep_fn=clock.sleep)
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        now_fn=clock.now,
        monotonic_fn=clock.monotonic,
        sleep_fn=clock.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client = FyersDataClient(cfg, auth, limiter)
    stop_event = asyncio.Event()
    calls: list[str] = []

    async def _fake_refresh(_self: AuthManager, _http_client: Any, failed_token: Optional[str] = None) -> str:
        calls.append("auth_refresh")
        return "FRESH_TOKEN"

    async def _fake_discover(*_a: Any, **_kw: Any) -> dict[str, int]:
        calls.append("discover")
        return {}

    async def _fake_download(*_a: Any, **_kw: Any) -> dict[str, int]:
        calls.append("download")
        stop_event.set()
        return {"expiries_finalized": 0, "expiries_empty": 0, "expiries_failed": 0}

    monkeypatch.setattr(AuthManager, "refresh_access_token", _fake_refresh)
    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_discover)
    monkeypatch.setattr(cli, "run_download_loop", _fake_download)

    await cli.run_continuous_loop(client, db, cfg, stop_event=stop_event, sleep_fn=clock.sleep)
    assert calls == ["auth_refresh", "discover", "download"]
    await client.aclose()
    db.close()


@pytest.mark.parametrize("failure_mode", ["auth", "disk", "pause", "quota"])
async def test_run_loop_anti_lockout_idling_during_discovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure_mode: str,
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(datetime(2024, 3, 28, 22, 0, tzinfo=_IST))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.now, sleep_fn=clock.sleep)
    free_bytes = 5 * 1024**3 if failure_mode == "disk" else 50 * 1024**3

    def _disk_fn(_p: Path) -> tuple[int, int, int]:
        return (100 * 1024**3, 100 * 1024**3 - free_bytes, free_bytes)

    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        now_fn=clock.now,
        monotonic_fn=clock.monotonic,
        sleep_fn=clock.sleep,
        disk_usage_fn=_disk_fn,
    )
    client = FyersDataClient(cfg, auth, limiter)
    stop_event = asyncio.Event()
    disc_calls = 0
    canary_calls = 0

    if failure_mode == "pause":
        limiter.write_pause_file("Budget Day special session")

    async def _fake_discover(*_a: Any, **_kw: Any) -> dict[str, int]:
        nonlocal disc_calls
        disc_calls += 1
        if disc_calls == 1:
            if failure_mode == "auth":
                raise AuthFatalError(f"Bad TOTP using pin={cfg.fyers_pin} key={cfg.fyers_secret_key}")
            if failure_mode == "quota":
                raise DailyQuotaExhaustedError("Daily quota reached")
        return {}

    async def _fake_download(*_a: Any, **_kw: Any) -> dict[str, int]:
        stop_event.set()
        return {"expiries_finalized": 0, "expiries_empty": 0, "expiries_failed": 0}

    async def _fake_canary(_client: FyersDataClient) -> bool:
        nonlocal canary_calls
        canary_calls += 1
        return canary_calls >= 2

    sleep_ticks = 0

    async def _controlled_sleep(sec: float) -> None:
        nonlocal free_bytes, sleep_ticks
        sleep_ticks += 1
        await clock.sleep(sec)
        if failure_mode in ("auth", "pause") and sleep_ticks == 2:
            limiter.clear_pause_file()
        elif failure_mode == "disk" and sleep_ticks == 2:
            # Clearing PAUSE while disk is still low must keep idling; only resume once disk recovers.
            limiter.clear_pause_file()
        elif failure_mode == "disk" and sleep_ticks == 4:
            free_bytes = 50 * 1024**3
            limiter.clear_pause_file()

    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_discover)
    monkeypatch.setattr(cli, "run_download_loop", _fake_download)
    monkeypatch.setattr(cli, "canary_wakeup_probe", _fake_canary)

    await cli.run_continuous_loop(
        client,
        db,
        cfg,
        tiers=[1],
        stop_event=stop_event,
        sleep_fn=_controlled_sleep,
    )

    assert stop_event.is_set()
    assert limiter.pause_file_reason() is None
    if failure_mode == "auth":
        assert disc_calls == 2
    elif failure_mode == "disk":
        assert disc_calls == 1
        assert sleep_ticks >= 4
    elif failure_mode == "pause":
        assert disc_calls == 1
    elif failure_mode == "quota":
        assert canary_calls == 2
        assert disc_calls == 2
    await client.aclose()
    db.close()


async def test_run_loop_discovery_auth_failure_redacts_secrets_in_pause_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(datetime(2024, 3, 28, 22, 0, tzinfo=_IST))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.now, sleep_fn=clock.sleep)
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        now_fn=clock.now,
        monotonic_fn=clock.monotonic,
        sleep_fn=clock.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client = FyersDataClient(cfg, auth, limiter)
    stop_event = asyncio.Event()

    async def _boom_discover(*_a: Any, **_kw: Any) -> dict[str, int]:
        raise AuthFatalError(
            f"OTP verify rejected pin={cfg.fyers_pin} totp={cfg.fyers_totp_key} secret={cfg.fyers_secret_key}"
        )

    async def _sleep_and_stop(sec: float) -> None:
        assert sec <= _FATAL_IDLE_INTERVAL_SEC
        stop_event.set()

    monkeypatch.setattr(cli, "run_discovery_pipeline", _boom_discover)
    await cli.run_continuous_loop(client, db, cfg, stop_event=stop_event, sleep_fn=_sleep_and_stop)

    pause_text = cfg.pause_file_path.read_text(encoding="utf-8")
    assert "FATAL AUTH ERROR" in pause_text
    assert cfg.fyers_pin not in pause_text
    assert cfg.fyers_totp_key not in pause_text
    assert cfg.fyers_secret_key not in pause_text
    await client.aclose()
    db.close()


async def test_signal_handlers_posix_and_windows_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    # 1. POSIX add_signal_handler path
    registered: dict[signal.Signals, Any] = {}
    removed: list[signal.Signals] = []

    monkeypatch.setattr(loop, "add_signal_handler", lambda sig, cb: registered.__setitem__(sig, cb))
    monkeypatch.setattr(loop, "remove_signal_handler", lambda sig: removed.append(sig))

    uninstall_posix = cli.install_signal_handlers(loop, stop_event)
    assert signal.SIGINT in registered
    assert registered[signal.SIGINT] == stop_event.set
    registered[signal.SIGINT]()
    assert stop_event.is_set()
    uninstall_posix()
    assert signal.SIGINT in removed

    # 2. Windows NotImplementedError fallback path using signal.signal
    stop_win = asyncio.Event()
    win_handlers: dict[signal.Signals, Any] = {}
    orig_sigint = signal.getsignal(signal.SIGINT)

    def _raise_not_impl(_sig: signal.Signals, _cb: Any) -> None:
        raise NotImplementedError("Windows event loop does not support add_signal_handler")

    monkeypatch.setattr(loop, "add_signal_handler", _raise_not_impl)
    monkeypatch.setattr(signal, "getsignal", lambda _s: orig_sigint)

    def _fake_sig(sig: signal.Signals, handler: Any) -> Any:
        win_handlers[sig] = handler
        return orig_sigint

    monkeypatch.setattr(signal, "signal", _fake_sig)

    uninstall_win = cli.install_signal_handlers(loop, stop_win)
    assert callable(win_handlers[signal.SIGINT])
    win_handlers[signal.SIGINT](signal.SIGINT, None)
    await asyncio.sleep(0)
    assert stop_win.is_set()
    uninstall_win()
    assert win_handlers[signal.SIGINT] == orig_sigint


async def test_teardown_order_executor_before_wal_and_db_close(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    db = StateDB(cfg.db_path)
    db.init_schema()
    auth = AuthManager(cfg, cfg.token_cache_path)
    limiter = ThreeTierRateLimiter(cfg, db)
    client = FyersDataClient(cfg, auth, limiter)
    await client.__aenter__()

    stop_event = asyncio.Event()
    events: list[str] = []

    executor = get_finalization_executor()
    orig_shutdown = executor.shutdown
    orig_flush = limiter.flush_daily_counter
    orig_ckpt = db.checkpoint_wal_truncate
    orig_aclose = client.aclose
    orig_close = db.close

    def _spy_shutdown(*args: Any, **kwargs: Any) -> None:
        assert args == () or kwargs.get("wait") is True
        assert kwargs.get("wait") is True
        assert kwargs.get("cancel_futures") is True
        events.append("executor_shutdown")
        orig_shutdown(*args, **kwargs)

    def _spy_flush() -> None:
        events.append("flush_daily_counter")
        orig_flush()

    def _spy_ckpt() -> None:
        events.append("checkpoint_wal_truncate")
        orig_ckpt()

    async def _spy_aclose() -> None:
        events.append("client_aclose")
        await orig_aclose()

    def _spy_close() -> None:
        events.append("db_close")
        orig_close()

    monkeypatch.setattr(executor, "shutdown", _spy_shutdown)
    monkeypatch.setattr(limiter, "flush_daily_counter", _spy_flush)
    monkeypatch.setattr(db, "checkpoint_wal_truncate", _spy_ckpt)
    monkeypatch.setattr(client, "aclose", _spy_aclose)
    monkeypatch.setattr(db, "close", _spy_close)

    async def _worker_task() -> None:
        await stop_event.wait()
        events.append("active_task_drained")

    task = asyncio.create_task(_worker_task())
    await asyncio.sleep(0)

    await cli.shutdown_pipeline_resources(
        stop_event=stop_event,
        active_task=task,
        limiter=limiter,
        db=db,
        client=client,
    )
    monkeypatch.undo()
    shutdown_finalization_executor(wait=True)

    assert events == [
        "active_task_drained",
        "executor_shutdown",
        "flush_daily_counter",
        "checkpoint_wal_truncate",
        "client_aclose",
        "flush_daily_counter",
        "db_close",
    ]


def test_main_pipeline_commands_end_to_end_and_startup_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    env_path = tmp_path / ".env"
    _write_env_file(env_path, cfg.data_root)

    calls: list[str] = []

    monkeypatch.setattr(cli, "configure_arrow_runtime", lambda: calls.append("configure_arrow_runtime"))

    orig_sweep = cli.sweep_orphan_tmp_files

    def _spy_sweep(pq_root: Path, st_root: Path) -> int:
        calls.append("sweep_orphan_tmp_files")
        return orig_sweep(pq_root, st_root)

    orig_reset = StateDB.reset_stale_in_progress

    def _spy_reset(self: StateDB) -> tuple[int, int]:
        calls.append("reset_stale_in_progress")
        return orig_reset(self)

    async def _fake_disc(_client: Any, _db: Any, _cfg: Any, **kw: Any) -> dict[str, int]:
        calls.append(f"discover:inc={kw.get('incremental')}:cm={kw.get('include_cm_probe')}")
        return {"expiries_upserted": 1}

    async def _fake_dl(_client: Any, _db: Any, _cfg: Any, **kw: Any) -> dict[str, int]:
        calls.append(f"download:idle={kw.get('idle_on_guards')}")
        return {"expiries_finalized": 1, "expiries_empty": 0, "expiries_failed": 0}

    monkeypatch.setattr(cli, "sweep_orphan_tmp_files", _spy_sweep)
    monkeypatch.setattr(StateDB, "reset_stale_in_progress", _spy_reset)
    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_disc)
    monkeypatch.setattr(cli, "run_download_loop", _fake_dl)

    assert cli.main(["--env-file", str(env_path), "discover", "--tiers", "1", "--no-cm-probe", "--ignore-market-hours"]) == 0
    assert calls == ["discover:inc=False:cm=False"]

    calls.clear()
    assert cli.main(["--env-file", str(env_path), "download", "--tiers", "1", "--max-expiries", "1", "--ignore-market-hours"]) == 0
    assert calls == ["configure_arrow_runtime", "sweep_orphan_tmp_files", "reset_stale_in_progress", "download:idle=True"]

    calls.clear()
    assert cli.main(["--env-file", str(env_path), "run", "--tiers", "1", "--once", "--ignore-market-hours"]) == 0
    assert calls == [
        "configure_arrow_runtime",
        "sweep_orphan_tmp_files",
        "reset_stale_in_progress",
        "discover:inc=False:cm=True",
        "download:idle=True",
    ]

    calls.clear()
    assert cli.main(["--env-file", str(env_path), "incremental-sync", "--tiers", "1", "--ignore-market-hours"]) == 0
    assert calls == [
        "configure_arrow_runtime",
        "sweep_orphan_tmp_files",
        "reset_stale_in_progress",
        "discover:inc=True:cm=True",
        "download:idle=True",
    ]


def test_bench_zstd_levels_and_dockerfile_exec_form_audit(tmp_path: Path) -> None:
    metrics = benchmark_zstd_levels(
        levels=(6, 9),
        synthetic_rows=200,
        row_group_size=131_072,
        work_dir=tmp_path,
    )
    assert [m["zstd_level"] for m in metrics] == [6, 9]
    for row in metrics:
        assert row["total_rows"] == 200
        assert row["size_bytes"] > 0
        assert row["size_mb"] >= 0.0
        assert row["bytes_per_row"] > 0.0
        assert row["write_sec"] >= 0.0
        assert row["verify_sec"] >= 0.0
        assert row["peak_rss_mb"] >= 0.0

    # Read-only audit of Dockerfile & docker-compose.yml production hardening flags
    repo_root = Path(__file__).resolve().parents[1]
    dockerfile_path = repo_root / "Dockerfile"
    lines = [ln.strip() for ln in dockerfile_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    cmd_lines = [ln for ln in lines if ln.startswith("CMD ")]
    assert len(cmd_lines) == 1
    assert cmd_lines[0] == 'CMD ["python", "-m", "src.cli", "download"]'

    compose_text = (repo_root / "docker-compose.yml").read_text(encoding="utf-8")
    assert 'command: ["python", "-m", "src.cli", "run"]' in compose_text
    assert "restart: unless-stopped" in compose_text
    assert "mem_limit: 450m" in compose_text
    assert "memswap_limit: 450m" in compose_text
    assert "pids_limit: 64" in compose_text
    assert "oom_score_adj: 800" in compose_text
    assert "stop_grace_period: 45s" in compose_text
    assert "HOST_UID:-1001" in compose_text
    assert "HOST_GID:-1001" in compose_text
    assert "MALLOC_ARENA_MAX=2" in compose_text
    assert "MALLOC_CONF=dirty_decay_ms:500,muzzy_decay_ms:500" in compose_text
    assert (repo_root / ".dockerignore").is_file()


async def test_run_mode_strict_tier1_before_tier2_max_tier_idle_and_zero_crash_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = AppConfig(
        fyers_client_id="XX99999",
        fyers_app_id="APP123456-100",
        fyers_secret_key="SUPER_SECRET_KEY_VALUE",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="4321",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=tmp_path / "data",
        max_tier=5,
        progress_log_interval_sec=30,
        use_http2=False,
    )
    cfg.ensure_directories()
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(datetime(2026, 12, 22, 18, 0, tzinfo=_IST))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.now, sleep_fn=clock.sleep)
    auth.set_manual_token("VALID_TOK")
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        now_fn=clock.now,
        monotonic_fn=clock.monotonic,
        sleep_fn=clock.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client = FyersDataClient(cfg, auth, limiter)
    stop_event = asyncio.Event()
    order: list[tuple[str, Any]] = []

    async def _fake_disc(_cli: Any, _db: Any, _cfg: Any, *, tiers: Any = None, **_kw: Any) -> dict[str, int]:
        order.append(("discover", list(tiers or [])))
        return {"expiries_upserted": 1}

    async def _fake_dl(_cli: Any, _db: Any, _cfg: Any, *, tiers: Any = None, **_kw: Any) -> dict[str, int]:
        order.append(("download", list(tiers or [])))
        return {"expiries_finalized": 1, "expiries_empty": 0, "expiries_failed": 0}

    idle_sleeps = 0

    async def _idle_sleep(sec: float) -> None:
        nonlocal idle_sleeps
        await clock.sleep(sec)
        idle_sleeps += 1
        if idle_sleeps >= 2:
            stop_event.set()

    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_disc)
    monkeypatch.setattr(cli, "run_download_loop", _fake_dl)

    with caplog.at_level(logging.INFO):
        stats = await cli.run_continuous_loop(
            client,
            db,
            cfg,
            ignore_market_hours=True,
            stop_event=stop_event,
            sleep_fn=_idle_sleep,
            idle_poll_interval_sec=30.0,
        )

    assert stats["cycles_completed"] == 1
    assert order == [
        ("discover", [1]),
        ("download", [1]),
        ("discover", [2]),
        ("download", [2]),
        ("discover", [3]),
        ("download", [3]),
        ("discover", [4]),
        ("download", [4]),
        ("discover", [5]),
        ("download", [5]),
    ]
    assert any("[IDLE]" in rec.message and "ALL_DONE" in rec.message for rec in caplog.records)

    # Now test MAX_TIER=1 + recoverable [IDLE] on pending work + DiskQuotaError alias -> [PAUSED]
    cfg_t1 = AppConfig(
        fyers_client_id="XX99999",
        fyers_app_id="APP123456-100",
        fyers_secret_key="SUPER_SECRET_KEY_VALUE",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="4321",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=tmp_path / "data_t1",
        max_tier=1,
        progress_log_interval_sec=10,
        use_http2=False,
    )
    cfg_t1.ensure_directories()
    db_t1 = StateDB(cfg_t1.db_path)
    db_t1.init_schema()
    clock_t1 = _FakeClock(datetime(2026, 12, 22, 18, 0, tzinfo=_IST))
    auth_t1 = AuthManager(cfg_t1, cfg_t1.token_cache_path, now_fn=clock_t1.now, sleep_fn=clock_t1.sleep)
    limiter_t1 = ThreeTierRateLimiter(
        cfg_t1,
        db_t1,
        now_fn=clock_t1.now,
        monotonic_fn=clock_t1.monotonic,
        sleep_fn=clock_t1.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client_t1 = FyersDataClient(cfg_t1, auth_t1, limiter_t1)
    stop_t1 = asyncio.Event()
    t1_calls: list[tuple[str, Any]] = []

    async def _t1_disc(_cli: Any, _db: Any, _cfg: Any, *, tiers: Any = None, **_kw: Any) -> dict[str, int]:
        t1_calls.append(("discover", list(tiers or [])))
        return {}

    async def _t1_dl(_cli: Any, _db: Any, _cfg: Any, *, tiers: Any = None, **_kw: Any) -> dict[str, int]:
        t1_calls.append(("download", list(tiers or [])))
        return {"expiries_finalized": 0, "expiries_empty": 0, "expiries_failed": 0}

    assert DiskQuotaError is DiskSpaceLowError
    t1_ticks = 0

    async def _t1_sleep(sec: float) -> None:
        nonlocal t1_ticks
        await clock_t1.sleep(sec)
        t1_ticks += 1
        if t1_ticks == 1:
            # Simulating operator pausing then clearing PAUSE without process exit!
            limiter_t1.write_pause_file("Planned maintenance")
        elif t1_ticks == 2:
            limiter_t1.clear_pause_file()
        elif t1_ticks >= 3:
            stop_t1.set()

    monkeypatch.setattr(cli, "run_discovery_pipeline", _t1_disc)
    monkeypatch.setattr(cli, "run_download_loop", _t1_dl)
    caplog.clear()
    with caplog.at_level(logging.INFO):
        await cli.run_continuous_loop(
            client_t1,
            db_t1,
            cfg_t1,
            ignore_market_hours=True,
            stop_event=stop_t1,
            sleep_fn=_t1_sleep,
            idle_poll_interval_sec=10.0,
        )

    assert t1_calls == [("discover", [1]), ("download", [1])]
    assert any("[IDLE]" in rec.message and "MAX_TIER_1_REACHED" in rec.message for rec in caplog.records)
    assert any("[PAUSED]" in rec.message for rec in caplog.records)

    await client.aclose()
    await client_t1.aclose()
    db.close()
    db_t1.close()


async def test_heartbeats_formatting_and_interval_zero_suppression(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    for interval_sec in (1, 0):
        root_dir = tmp_path / f"hb_{interval_sec}"
        cfg = AppConfig(
            fyers_client_id="XX99999",
            fyers_app_id="APP123456-100",
            fyers_secret_key="SUPER_SECRET_KEY_VALUE",
            fyers_redirect_uri="http://127.0.0.1:8080/callback",
            fyers_pin="4321",
            fyers_totp_key="JBSWY3DPEHPK3PXP",
            data_root=root_dir / "data",
            progress_log_interval_sec=interval_sec,
            market_pause_enabled=False,
            parquet_zstd_level=9,
            use_http2=False,
        )
        cfg.ensure_directories()
        db = StateDB(cfg.db_path)
        db.init_schema()
        u, exp, _ = _seed_sample_expiry(db, tier=1, expiry_date="2026-12-15", contract_statuses=(ContractStatus.PENDING,))
        auth = AuthManager(cfg, cfg.token_cache_path)
        auth.set_manual_token("TOK_HB")
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
        )
        client = FyersDataClient(cfg, auth, limiter)
        stop_event = asyncio.Event()
        ts = int(datetime(2026, 12, 15, 10, 0, tzinfo=_IST).timestamp())

        with respx.mock(assert_all_called=False) as mock:
            async def _slow_candles(_req: Any) -> Any:
                if interval_sec == 1:
                    await asyncio.sleep(1.15)
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                        "candles": [[ts, 100.0, 101.0, 99.0, 100.5, 10, 500]],
                    },
                )

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_slow_candles)
            caplog.clear()
            with caplog.at_level(logging.INFO):
                async with client:
                    st = await process_expiry(
                        client,
                        db,
                        cfg,
                        u,
                        exp,
                        stop_event,
                        tier_done_expiries=0,
                        tier_total_expiries=5,
                    )

        assert st == ExpiryStatus.FINALIZED
        msgs = [r.message for r in caplog.records]
        assert any("[FINALIZED]" in m and "crc32=OK" in m and "sha256=OK" in m for m in msgs)
        if interval_sec == 1:
            assert any("[PROGRESS]" in m and "NSE:NIFTY:2026-12-15" in m and "mem=" in m for m in msgs)
        else:
            assert not any("[PROGRESS]" in m for m in msgs)
        db.close()


def test_backup_low_disk_guard_cleanup_staging_and_duplicate_manifest(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    env_path = tmp_path / ".env"
    _write_env_file(env_path, cfg.data_root)
    db = StateDB(cfg.db_path)
    db.init_schema()

    _, exp_fin, cons_fin = _seed_sample_expiry(db, tier=1, expiry_date="2024-03-28", contract_statuses=(ContractStatus.DONE,), row_counts=(5,))
    _, exp_pend, cons_pend = _seed_sample_expiry(db, tier=1, expiry_date="2024-04-04", contract_statuses=(ContractStatus.DONE, ContractStatus.PENDING))
    assert exp_fin.expiry_id is not None and exp_pend.expiry_id is not None

    rel_fin = "exchange=NSE/asset_class=INDEX/underlying=NIFTY/year=2024/expiry=2024-03-28.parquet"
    abs_fin = cfg.parquet_dir / rel_fin
    abs_fin.parent.mkdir(parents=True, exist_ok=True)
    abs_fin.write_bytes(b"pq-bytes")
    real_sha = hashlib.sha256(b"pq-bytes").hexdigest()
    db.mark_expiry_finalized(exp_fin.expiry_id, rel_fin, 5, len(b"pq-bytes"), real_sha, ["2024-03-28"])

    # Seed stale finalized staging dir + healthy PENDING DONE shard + orphan PENDING shard
    stale_fin_dir = expiry_staging_dir(cfg.staging_dir, exp_fin.expiry_id)
    stale_fin_dir.mkdir(parents=True, exist_ok=True)
    (stale_fin_dir / "leftover.feather").write_bytes(b"stale")
    pend_dir = expiry_staging_dir(cfg.staging_dir, exp_pend.expiry_id)
    write_contract_staging_shard(pend_dir, cons_pend[0], [(1710000000, 100.0, 101.0, 99.0, 100.5, 10, 500)])
    orphan_shard = pend_dir / "orphan_pending_contract.feather"
    orphan_shard.write_bytes(b"orphan")

    cleaned = cleanup_stale_staging_dirs(db, cfg.staging_dir)
    assert cleaned >= 2
    assert not stale_fin_dir.exists()
    assert not orphan_shard.exists()
    assert pend_dir.exists()

    # Duplicate manifest entries for the same expiry_id must be handled idempotently
    dup_manifest = tmp_path / "dup.txt"
    dup_manifest.write_text(f"{real_sha}  {rel_fin}\n{real_sha}  {rel_fin}\n", encoding="utf-8")
    res_dup = cli.mark_offloaded_from_manifest(db, cfg, dup_manifest)
    assert res_dup["matched_offloaded"] == 1
    assert res_dup["mismatched"] == 0
    db.close()

    # Sidecar backup refuses & writes PAUSE if free disk < MIN_FREE_DISK_GB
    monkeypatch.setattr(cli, "check_free_disk_gb", lambda _p: 5.0)
    assert cli.main(["--env-file", str(env_path), "backup"]) == 1
    assert cfg.pause_file_path.is_file()
    assert "Low free disk space before backup" in cfg.pause_file_path.read_text(encoding="utf-8")


async def test_blackout_discover_heartbeats_and_sigterm_graceful_shutdown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = AppConfig(
        fyers_client_id="XX99999",
        fyers_app_id="APP123456-100",
        fyers_secret_key="SUPER_SECRET_KEY_VALUE",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="4321",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=tmp_path / "data",
        progress_log_interval_sec=1,
        market_pause_enabled=True,
        use_http2=False,
    )
    cfg.ensure_directories()
    db = StateDB(cfg.db_path)
    db.init_schema()
    u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")
    db.upsert_underlyings([u])
    uid = db.get_underlyings_for_expiry_scan(tier=1)[0].underlying_id
    assert uid is not None
    db.upsert_expiries(uid, [], ["2026-12-08"])

    auth = AuthManager(cfg, cfg.token_cache_path)
    auth.set_manual_token("TOK_DISC_HB")
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client = FyersDataClient(cfg, auth, limiter)

    # 1. [DISCOVER] heartbeat during contract enumeration
    with respx.mock(assert_all_called=True) as mock:
        async def _slow_contracts(_req: httpx.Request) -> httpx.Response:
            await asyncio.sleep(1.15)
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"contracts": {"futures": [], "options": ["NSE:NIFTY26DEC25000CE"]}}},
            )

        mock.get(URL_EXPIRED_CONTRACTS).mock(side_effect=_slow_contracts)
        caplog.clear()
        with caplog.at_level(logging.INFO):
            async with client:
                c_stats = await enumerate_contracts_for_pending_expiries(
                    client, db, tier=1, concurrency=1, ignore_market_hours=True
                )
    assert c_stats["contracts_inserted"] == 1
    assert any("[DISCOVER]" in r.message and "phase=contracts" in r.message for r in caplog.records)

    # 2. [BLACKOUT] heartbeat + DiscoveryWindowPausedError resume + SIGTERM (stop_event) WAL-clean shutdown
    clock = _FakeClock(datetime(2026, 12, 22, 16, 8, 50, tzinfo=_IST))  # 70s inside Tue blackout
    auth2 = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.now, sleep_fn=clock.sleep)
    auth2.set_manual_token("TOK_BLK")
    limiter2 = ThreeTierRateLimiter(
        cfg,
        db,
        now_fn=clock.now,
        monotonic_fn=clock.monotonic,
        sleep_fn=clock.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client2 = FyersDataClient(cfg, auth2, limiter2)
    stop_ev = asyncio.Event()

    async def _fake_disc_window(*_a: Any, **_kw: Any) -> dict[str, int]:
        stop_ev.set()
        raise DiscoveryWindowPausedError("blackout")

    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_disc_window)
    caplog.clear()
    with caplog.at_level(logging.INFO):
        await cli.run_continuous_loop(
            client2,
            db,
            cfg,
            tiers=[1],
            ignore_market_hours=False,
            stop_event=stop_ev,
            sleep_fn=clock.sleep,
        )

    assert any("[BLACKOUT]" in r.message and "resume=16:10 IST" in r.message for r in caplog.records)
    assert stop_ev.is_set()
    assert db.quick_check() is True

    # Mark an expiry IN_PROGRESS -> verify shutdown_pipeline_resources flushes + truncates WAL cleanly
    await cli.shutdown_pipeline_resources(
        stop_event=stop_ev,
        active_task=None,
        limiter=limiter2,
        db=db,
        client=client2,
    )
    shutdown_finalization_executor(wait=True)
    # Reopen read-write DB cleanly to confirm zero corruption & clean WAL after teardown
    db_verify = StateDB(cfg.db_path)
    try:
        assert db_verify.quick_check() is True
    finally:
        db_verify.close()


async def test_run_loop_0001_ist_startup_then_0628_ist_proactive_refresh_once_per_day(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    cfg.token_cache_path.write_text(
        json.dumps(
            {
                "access_token": "STALE_DEC22_TOK",
                "ist_date": "2026-12-22",
                "proactive_refresh_ist_date": "2026-12-22",
            }
        ),
        encoding="utf-8",
    )
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(datetime(2026, 12, 23, 0, 1, 0, tzinfo=_IST))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.now, sleep_fn=clock.sleep)
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        now_fn=clock.now,
        monotonic_fn=clock.monotonic,
        sleep_fn=clock.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client = FyersDataClient(cfg, auth, limiter)
    stop_event = asyncio.Event()
    login_log: list[tuple[str, Optional[str]]] = []

    async def _spy_refresh(self_auth: AuthManager, _hc: Any, failed_token: Optional[str] = None) -> str:
        tok = f"TOK_{len(login_log) + 1}"
        login_log.append((datetime.fromtimestamp(clock.now(), tz=_IST).strftime("%H:%M"), failed_token))
        self_auth._access_token = tok
        self_auth._token_ist_date = "2026-12-23"
        self_auth._token_issued_at_utc = clock.now()
        self_auth._token_generation += 1
        return tok

    async def _fake_discover(*_a: Any, **_kw: Any) -> dict[str, int]:
        if auth.current_access_token is None:
            await auth.refresh_access_token(client.http_client)
        return {}

    async def _fake_download(*_a: Any, **_kw: Any) -> dict[str, int]:
        # After Cycle 1 finishes at 00:01, jump to 06:34 IST before entering [IDLE]
        clock.wall_sec = datetime(2026, 12, 23, 6, 34, 0, tzinfo=_IST).timestamp()
        return {"expiries_finalized": 0, "expiries_empty": 0, "expiries_failed": 0}

    idle_ticks = 0

    async def _test_sleep(sec: float) -> None:
        nonlocal idle_ticks
        await clock.sleep(sec)
        # Wait until 06:37 proactive login has executed, then simulate re-checking inside 06:35 window & exit.
        if len(login_log) >= 2:
            idle_ticks += 1
            if idle_ticks == 1:
                clock.wall_sec = datetime(2026, 12, 23, 6, 35, 0, tzinfo=_IST).timestamp()
            else:
                stop_event.set()

    monkeypatch.setattr(AuthManager, "refresh_access_token", _spy_refresh)
    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_discover)
    monkeypatch.setattr(cli, "run_download_loop", _fake_download)

    await cli.run_continuous_loop(
        client,
        db,
        cfg,
        tiers=[1],
        ignore_market_hours=False,
        stop_event=stop_event,
        sleep_fn=_test_sleep,
        idle_poll_interval_sec=10.0,
    )
    assert len(login_log) == 2
    assert login_log[0] == ("00:01", None)
    assert login_log[1] == ("06:37", "TOK_1")
    assert db.get_meta("proactive_refresh_ist_date") == "2026-12-23"
    await client.aclose()
    db.close()


def test_retry_failed_preserves_done_shards_and_survives_cleanup_stale_staging_dirs(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path, ensure_dirs=True)
    env_path = tmp_path / ".env"
    _write_env_file(env_path, cfg.data_root)
    db = StateDB(cfg.db_path)
    db.init_schema()

    _, exp, cons = _seed_sample_expiry(
        db,
        tier=1,
        expiry_date="2026-11-23",
        exp_status=ExpiryStatus.FAILED,
        contract_statuses=(ContractStatus.DONE, ContractStatus.NO_DATA, ContractStatus.FAILED),
        row_counts=(12, 0, 0),
    )
    assert exp.expiry_id is not None
    c_done, c_nodata, c_failed = cons
    sdir = expiry_staging_dir(cfg.staging_dir, exp.expiry_id)
    ts = int(datetime(2026, 11, 23, 10, 0, tzinfo=_IST).timestamp())
    shard_path, rc, mn, mx = write_contract_staging_shard(
        sdir,
        c_done,
        [(ts + i * 60, 100.0, 101.0, 99.0, 100.5, 100, 5000, 0.16, 0.5, 0.01, -4.0, 6.0) for i in range(12)],
    )
    assert rc == 12
    db.update_contract_status(c_done.contract_id, ContractStatus.DONE, row_count=rc, min_ts=mn, max_ts=mx, chunks_fetched=1)  # type: ignore[arg-type]
    shard_bytes_before = shard_path.read_bytes()
    db.close()

    assert cli.main(["--env-file", str(env_path), "retry-failed", "--tiers", "1"]) == 0

    with StateDB(cfg.db_path) as check_db:
        cleanup_stale_staging_dirs(check_db, cfg.staging_dir)
        assert check_db.get_expiry_by_id(exp.expiry_id).status == ExpiryStatus.PENDING  # type: ignore[union-attr]
        assert len(check_db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.DONE])) == 1
        assert len(check_db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.NO_DATA])) == 1
        rem_pending = check_db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.PENDING])
        assert len(rem_pending) == 1 and rem_pending[0].contract_id == c_failed.contract_id
        assert shard_path.is_file()
        assert shard_path.read_bytes() == shard_bytes_before
        assert shard_path_for_contract(sdir, c_done) == shard_path


@pytest.mark.asyncio
async def test_unclean_boot_crash_loop_watchdog_throttles_and_pauses(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = AppConfig(
        fyers_client_id="XX99999",
        fyers_app_id="APP123456-100",
        fyers_secret_key="SUPER_SECRET_KEY_VALUE",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="4321",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=tmp_path / "data",
        max_concurrency=8,
        use_http2=False,
    )
    cfg.ensure_directories()
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(datetime(2026, 12, 23, 18, 0, tzinfo=_IST))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.now, sleep_fn=clock.sleep)
    auth.set_manual_token("VALID_TOK")
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        sleep_fn=clock.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client = FyersDataClient(cfg, auth, limiter)
    seen_overrides: list[int | None] = []

    class _SimulatedOomKill(BaseException):
        pass

    async def _fake_disc(*_a: Any, **_kw: Any) -> dict[str, int]:
        return {"expiries_upserted": 0}

    async def _oom_dl(*_a: Any, **kw: Any) -> dict[str, int]:
        seen_overrides.append(kw.get("max_worker_override"))
        raise _SimulatedOomKill()

    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_disc)
    monkeypatch.setattr(cli, "run_download_loop", _oom_dl)

    # Simulate 3 unclean boots without progress:
    # Boot 1: streak=0 (unclean_boot_in_flight was not set) -> override None
    # Boot 2: streak=1 -> override None
    # Boot 3: streak=2 -> override = 8 // 2 = 4 ([WATCHDOG])
    # Boot 4: streak=3 -> override = 8 // 4 = 2
    for boot_idx in range(4):
        with caplog.at_level(logging.WARNING):
            with pytest.raises(_SimulatedOomKill):
                await cli.run_continuous_loop(
                    client,
                    db,
                    cfg,
                    tiers=[1],
                    ignore_market_hours=True,
                    sleep_fn=clock.sleep,
                    enable_crash_watchdog=True,
                )
        # Restore in_flight="1" just as a real kernel SIGKILL (137) bypasses Python finally blocks
        db.set_meta("unclean_boot_in_flight", "1")
        db.set_meta("unclean_boot_streak", str(boot_idx))

    assert seen_overrides == [None, None, 4, 2]
    assert any("[WATCHDOG]" in r.message and "throttling concurrency cap to 4" in r.message for r in caplog.records)

    # Boot 5 (streak becomes 4): halts safely with PAUSE file and zero download API calls until PAUSE cleared!
    stop_ev = asyncio.Event()
    pause_waits = 0

    async def _unpause_sleep(sec: float) -> None:
        nonlocal pause_waits
        await clock.sleep(sec)
        pause_waits += 1
        if pause_waits == 2:
            assert limiter.pause_file_reason() is not None
            assert "CRASH-LOOP GUARD" in (limiter.pause_file_reason() or "")
            limiter.clear_pause_file()

    async def _healthy_dl(*_a: Any, **kw: Any) -> dict[str, int]:
        seen_overrides.append(kw.get("max_worker_override"))
        stop_ev.set()
        return {"expiries_finalized": 1, "expiries_empty": 0, "expiries_failed": 0}

    monkeypatch.setattr(cli, "run_download_loop", _healthy_dl)
    await cli.run_continuous_loop(
        client,
        db,
        cfg,
        tiers=[1],
        ignore_market_hours=True,
        stop_event=stop_ev,
        sleep_fn=_unpause_sleep,
        enable_crash_watchdog=True,
    )
    assert pause_waits >= 2
    assert seen_overrides[-1] is None  # streak reset cleanly after PAUSE cleared!
    assert db.get_meta("unclean_boot_in_flight") == "0"
    assert db.get_meta("unclean_boot_streak") == "0"
    await client.aclose()
    db.close()


async def test_idle_log_interval_throttling_and_missed_0630_refresh_on_resume_and_blackout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Part 1: IDLE_LOG_INTERVAL_SEC=1800 and 0 throttle [PAUSED]/[BLACKOUT]/[IDLE] while keeping fast PAUSE checks
    for idle_sec in (1800, 0):
        sub_dir = tmp_path / f"idle_{idle_sec}"
        cfg = AppConfig(
            fyers_client_id="XX99999",
            fyers_app_id="APP123456-100",
            fyers_secret_key="SUPER_SECRET_KEY_VALUE",
            fyers_redirect_uri="http://127.0.0.1:8080/callback",
            fyers_pin="4321",
            fyers_totp_key="JBSWY3DPEHPK3PXP",
            data_root=sub_dir / "data",
            progress_log_interval_sec=60,
            idle_log_interval_sec=idle_sec,
            use_http2=False,
        )
        cfg.ensure_directories()
        db = StateDB(cfg.db_path)
        db.init_schema()
        clock = _FakeClock(datetime(2026, 12, 24, 15, 30, 0, tzinfo=_IST))  # 40m = 2400s before 16:10 IST
        auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.now, sleep_fn=clock.sleep)
        limiter = ThreeTierRateLimiter(
            cfg,
            db,
            now_fn=clock.now,
            monotonic_fn=clock.monotonic,
            sleep_fn=clock.sleep,
            disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
        )
        limiter.write_pause_file("Hold for check")
        stop_ev = asyncio.Event()
        pause_sleeps = 0

        async def _fast_pause_sleep(sec: float) -> None:
            nonlocal pause_sleeps
            pause_sleeps += 1
            await clock.sleep(sec)
            if pause_sleeps >= 5:
                limiter.clear_pause_file()

        caplog.clear()
        with caplog.at_level(logging.INFO):
            await cli._idle_until_pause_cleared(
                limiter, stop_ev, poll_interval=30.0, sleep_fn=_fast_pause_sleep, config=cfg, auth=auth
            )
            blackout_stop = asyncio.Event()
            await cli._sleep_with_heartbeat(
                2400.0,
                blackout_stop,
                heartbeat_interval_sec=idle_sec,
                heartbeat_fn=lambda rem: f"[BLACKOUT] resume=16:10 IST remaining={rem:.0f}s",
                exit_log_fn=lambda: "[BLACKOUT] exited resume=16:10 IST",
                poll_interval=30.0,
                sleep_fn=clock.sleep,
                log_immediately=True,
            )

        paused_entries = [r.message for r in caplog.records if "[PAUSED] reason=" in r.message]
        paused_exits = [r.message for r in caplog.records if "[PAUSED] exited" in r.message]
        blk_logs = [r.message for r in caplog.records if "[BLACKOUT]" in r.message]
        assert len(paused_entries) == 1  # Never spammed every 30s/60s!
        assert len(paused_exits) == 1
        assert pause_sleeps == 5  # PAUSE removal still detected promptly on 5th 30s tick!
        if idle_sec == 1800:
            # Initial (2400s), 1 heartbeat at 1800s elapsed, plus clean exit log -> 3 total (not 40!)
            assert len(blk_logs) == 3
        else:
            # Transitions only: entry + exit
            assert len(blk_logs) == 2

        # Also verify [IDLE] throttling under MAX_TIER=1 / ALL_DONE across multiple 60s sleep ticks
        async def _fake_disc_idle(*_a: Any, **_kw: Any) -> dict[str, int]:
            return {}

        async def _fake_dl_idle(*_a: Any, **_kw: Any) -> dict[str, int]:
            return {"expiries_finalized": 0, "expiries_empty": 0, "expiries_failed": 0}

        idle_ticks = 0
        stop_idle = asyncio.Event()

        async def _idle_step(sec: float) -> None:
            nonlocal idle_ticks
            idle_ticks += 1
            await clock.sleep(sec)
            if idle_ticks >= 5:
                stop_idle.set()

        monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_disc_idle)
        monkeypatch.setattr(cli, "run_download_loop", _fake_dl_idle)
        idle_client = FyersDataClient(cfg, auth, limiter)
        caplog.clear()
        with caplog.at_level(logging.INFO):
            await cli.run_continuous_loop(
                idle_client,
                db,
                cfg,
                tiers=[1],
                ignore_market_hours=True,
                stop_event=stop_idle,
                sleep_fn=_idle_step,
                idle_poll_interval_sec=60.0,
            )
        await idle_client.aclose()
        idle_msgs = [r.message for r in caplog.records if "[IDLE]" in r.message]
        assert len(idle_msgs) == 1
        assert "ALL_DONE" in idle_msgs[0]
        db.close()

    # Part 2: Post-06:30 IST startup, PAUSE removal, and blackout exit with a pre-06:30 cached token
    cfg_tok = _make_config(tmp_path / "tok_resume", ensure_dirs=True)
    issued_0003 = datetime(2026, 12, 24, 0, 3, 0, tzinfo=_IST)
    cfg_tok.token_cache_path.write_text(
        json.dumps(
            {
                "access_token": "STALE_0003_TOK",
                "ist_date": "2026-12-24",
                "updated_at_utc": issued_0003.astimezone(timezone.utc).isoformat(),
            }
        ),
        encoding="utf-8",
    )
    db_tok = StateDB(cfg_tok.db_path)
    db_tok.init_schema()
    # Keep 1 pending expiry in DB so Cycle 1 -> [IDLE] sees pending work and transitions into Cycle 2 blackout!
    _seed_sample_expiry(db_tok, tier=1, expiry_date="2026-12-22")
    clock_tok = _FakeClock(datetime(2026, 12, 24, 16, 15, 0, tzinfo=_IST))
    auth_tok = AuthManager(cfg_tok, cfg_tok.token_cache_path, now_fn=clock_tok.now, sleep_fn=clock_tok.sleep)
    lim_tok = ThreeTierRateLimiter(
        cfg_tok,
        db_tok,
        now_fn=clock_tok.now,
        monotonic_fn=clock_tok.monotonic,
        sleep_fn=clock_tok.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    lim_tok.write_pause_file("Standard plan pause")
    client_tok = FyersDataClient(cfg_tok, auth_tok, lim_tok)
    stop_tok = asyncio.Event()
    refreshed_on: list[tuple[str, str | None]] = []

    async def _spy_totp(self_auth: AuthManager, _hc: Any, failed_token: str | None = None) -> str:
        refreshed_on.append(("refresh", failed_token))
        new_tok = f"FRESH_POST_0630_{len(refreshed_on)}"
        self_auth._access_token = new_tok
        self_auth._token_ist_date = datetime.fromtimestamp(clock_tok.now(), tz=_IST).date().isoformat()
        self_auth._token_issued_at_utc = clock_tok.now()
        self_auth._token_generation += 1
        return new_tok

    cycles = 0

    async def _fake_disc(*_a: Any, **_kw: Any) -> dict[str, int]:
        refreshed_on.append(("discover", auth_tok.current_access_token))
        return {}

    async def _fake_dl(*_a: Any, **_kw: Any) -> dict[str, int]:
        nonlocal cycles
        cycles += 1
        refreshed_on.append(("download", auth_tok.current_access_token))
        if cycles == 1:
            # Next day 2026-12-25: jump into 16:09 blackout holding a 00:05 pre-06:30 token -> exits at 16:10 -> refreshes!
            clock_tok.wall_sec = datetime(2026, 12, 25, 16, 9, 0, tzinfo=_IST).timestamp()
            auth_tok._access_token = "PRE_0630_DAY2"
            auth_tok._token_ist_date = "2026-12-25"
            auth_tok._token_issued_at_utc = datetime(2026, 12, 25, 0, 5, 0, tzinfo=_IST).timestamp()
        else:
            stop_tok.set()
        return {"expiries_finalized": 1, "expiries_empty": 0, "expiries_failed": 0}

    async def _clear_pause_on_first_sleep(sec: float) -> None:
        await clock_tok.sleep(sec)
        if lim_tok.pause_file_reason() is not None:
            lim_tok.clear_pause_file()

    monkeypatch.setattr(AuthManager, "refresh_access_token", _spy_totp)
    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_disc)
    monkeypatch.setattr(cli, "run_download_loop", _fake_dl)

    await cli.run_continuous_loop(
        client_tok,
        db_tok,
        cfg_tok,
        tiers=[1],
        stop_event=stop_tok,
        sleep_fn=_clear_pause_on_first_sleep,
        idle_poll_interval_sec=10.0,
    )

    assert refreshed_on == [
        ("refresh", "STALE_0003_TOK"),
        ("discover", "FRESH_POST_0630_1"),
        ("download", "FRESH_POST_0630_1"),
        ("refresh", "PRE_0630_DAY2"),
        ("discover", "FRESH_POST_0630_4"),
        ("download", "FRESH_POST_0630_4"),
    ]
    await client_tok.aclose()
    db_tok.close()


@pytest.mark.asyncio
async def test_watchdog_ignores_premature_reset_until_sustained_uptime_and_3_expiries(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """25 contracts + 1 expiry in <15m must NOT reset unclean_boot_streak; >=15m + >=3 expiries DOES reset."""
    cfg = AppConfig(
        fyers_client_id="XX99999",
        fyers_app_id="APP123456-100",
        fyers_secret_key="SUPER_SECRET_KEY_VALUE",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="4321",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=tmp_path / "data",
        max_concurrency=8,
        use_http2=False,
    )
    cfg.ensure_directories()
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(datetime(2026, 12, 29, 20, 0, tzinfo=_IST))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.now, sleep_fn=clock.sleep)
    auth.set_manual_token("VALID_TOK")
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        sleep_fn=clock.sleep,
        disk_usage_fn=lambda _p: (100 * 1024**3, 20 * 1024**3, 80 * 1024**3),
    )
    client = FyersDataClient(cfg, auth, limiter)

    class _SimOomDuringCompaction(BaseException):
        pass

    async def _fake_disc(*_a: Any, **_kw: Any) -> dict[str, int]:
        return {"expiries_upserted": 0}

    # Part A: 30 contracts committed + 1 finalized expiry in 120s (<900s, <3 expiries), then OOM on boot 0..3.
    # Even without restoring streak manually beyond prev_in_flight="1" + persisted streak, streak climbs 0->1->2->3->4!
    seen_streaks_on_entry: list[str | None] = []

    # First boot initializes unclean_boot_in_flight="1", streak="0"; mimic SIGKILL skipping only finally cleanup.
    orig_set_meta = db.set_meta
    simulate_sigkill = {"block_finally": False}

    async def _short_progress_then_oom(*_a: Any, **kw: Any) -> dict[str, int]:
        on_contract = kw["on_contract_committed"]
        on_expiry = kw["on_expiry_completed"]
        for _ in range(30):
            on_contract()
        await clock.sleep(120.0)
        on_expiry(ExpiryStatus.FINALIZED)
        seen_streaks_on_entry.append(db.get_meta("unclean_boot_streak"))
        simulate_sigkill["block_finally"] = True
        raise _SimOomDuringCompaction()

    monkeypatch.setattr(cli, "run_discovery_pipeline", _fake_disc)
    monkeypatch.setattr(cli, "run_download_loop", _short_progress_then_oom)

    def _sigkill_safe_set_meta(key: str, value: str) -> None:
        if simulate_sigkill["block_finally"] and key in (
            "unclean_boot_in_flight",
            "unclean_boot_streak",
            "unclean_boot_timestamps_json",
        ):
            return
        orig_set_meta(key, value)

    monkeypatch.setattr(db, "set_meta", _sigkill_safe_set_meta)

    for _boot in range(4):
        simulate_sigkill["block_finally"] = False
        with pytest.raises(_SimOomDuringCompaction):
            await cli.run_continuous_loop(
                client,
                db,
                cfg,
                tiers=[1],
                ignore_market_hours=True,
                sleep_fn=clock.sleep,
                enable_crash_watchdog=True,
            )

    assert seen_streaks_on_entry == ["0", "1", "2", "3"]

    # Part B: Simulate OOM recovery while proving BOTH >=3 expiries AND >=900s uptime are required to clear streak!
    simulate_sigkill["block_finally"] = False
    stop_ev = asyncio.Event()
    recorded_streaks_after_expiry: list[tuple[int, str | None]] = []

    async def _sustained_healthy_dl(*_a: Any, **kw: Any) -> dict[str, int]:
        on_expiry = kw["on_expiry_completed"]
        # Step 1: 2 expiries after 1000s (>=900s, <3 expiries) -> still keeps streak!
        await clock.sleep(1000.0)
        on_expiry(ExpiryStatus.FINALIZED)
        recorded_streaks_after_expiry.append((1, db.get_meta("unclean_boot_streak")))
        on_expiry(ExpiryStatus.EMPTY)
        recorded_streaks_after_expiry.append((2, db.get_meta("unclean_boot_streak")))
        # Step 2: 3rd expiry now clears BOTH (>=3 expiries AND >=900s uptime)!
        on_expiry(ExpiryStatus.FINALIZED)
        recorded_streaks_after_expiry.append((3, db.get_meta("unclean_boot_streak")))
        stop_ev.set()
        return {"expiries_finalized": 2, "expiries_empty": 1, "expiries_failed": 0}

    # Test Pause-on-4 first: with streak=3 and in_flight="1", next boot hits CRASH-LOOP GUARD (streak=4)
    pause_waits = 0

    async def _unpause(sec: float) -> None:
        nonlocal pause_waits
        await clock.sleep(sec)
        pause_waits += 1
        if pause_waits == 2:
            assert "CRASH-LOOP GUARD" in (limiter.pause_file_reason() or "")
            limiter.clear_pause_file()

    monkeypatch.setattr(cli, "run_download_loop", _sustained_healthy_dl)
    await cli.run_continuous_loop(
        client,
        db,
        cfg,
        tiers=[1],
        ignore_market_hours=True,
        stop_event=stop_ev,
        sleep_fn=_unpause,
        enable_crash_watchdog=True,
    )
    assert pause_waits >= 2

    # Also verify sustained reset directly from streak=2 without clearing via PAUSE
    db.set_meta("unclean_boot_in_flight", "1")
    db.set_meta("unclean_boot_streak", "1")  # increments to 2 on boot
    recorded_streaks_after_expiry.clear()
    stop_ev2 = asyncio.Event()

    async def _sustained_check_2(*_a: Any, **kw: Any) -> dict[str, int]:
        on_expiry = kw["on_expiry_completed"]
        await clock.sleep(1000.0)
        on_expiry(ExpiryStatus.FINALIZED)
        recorded_streaks_after_expiry.append((1, db.get_meta("unclean_boot_streak")))
        on_expiry(ExpiryStatus.FINALIZED)
        recorded_streaks_after_expiry.append((2, db.get_meta("unclean_boot_streak")))
        on_expiry(ExpiryStatus.FINALIZED)
        recorded_streaks_after_expiry.append((3, db.get_meta("unclean_boot_streak")))
        stop_ev2.set()
        return {"expiries_finalized": 3, "expiries_empty": 0, "expiries_failed": 0}

    monkeypatch.setattr(cli, "run_download_loop", _sustained_check_2)
    await cli.run_continuous_loop(
        client,
        db,
        cfg,
        tiers=[1],
        ignore_market_hours=True,
        stop_event=stop_ev2,
        sleep_fn=clock.sleep,
        enable_crash_watchdog=True,
    )
    assert recorded_streaks_after_expiry == [(1, "2"), (2, "2"), (3, "0")]
    assert db.get_meta("unclean_boot_timestamps_json") == "[]"

    # Also confirm 3 expiries with <900s uptime does NOT reset streak
    db.set_meta("unclean_boot_in_flight", "1")
    db.set_meta("unclean_boot_streak", "1")  # increments to 2 on boot
    recorded_streaks_after_expiry.clear()
    stop_ev3 = asyncio.Event()

    async def _fast_3_expiries_still_keeps_streak(*_a: Any, **kw: Any) -> dict[str, int]:
        on_expiry = kw["on_expiry_completed"]
        await clock.sleep(600.0)  # < 900s
        on_expiry(ExpiryStatus.FINALIZED)
        on_expiry(ExpiryStatus.FINALIZED)
        on_expiry(ExpiryStatus.FINALIZED)
        recorded_streaks_after_expiry.append((3, db.get_meta("unclean_boot_streak")))
        stop_ev3.set()
        return {"expiries_finalized": 3, "expiries_empty": 0, "expiries_failed": 0}

    monkeypatch.setattr(cli, "run_download_loop", _fast_3_expiries_still_keeps_streak)
    await cli.run_continuous_loop(
        client,
        db,
        cfg,
        tiers=[1],
        ignore_market_hours=True,
        stop_event=stop_ev3,
        sleep_fn=clock.sleep,
        enable_crash_watchdog=True,
    )
    assert recorded_streaks_after_expiry == [(3, "2")]

    await client.aclose()
    db.close()


@pytest.mark.asyncio
async def test_watchdog_60m_window_and_startup_recovery_oom_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """_record_watchdog_boot arms before startup recovery and enforces 4-in-60m crash limit."""
    cfg = AppConfig(
        fyers_client_id="XX99999",
        fyers_app_id="APP123456-100",
        fyers_secret_key="SUPER_SECRET_KEY_VALUE",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="4321",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=tmp_path / "data",
        use_http2=False,
    )
    cfg.ensure_directories()
    db = StateDB(cfg.db_path)
    db.init_schema()

    # Prunes crashes >3600s old and counts recent crashes within 60m window
    t_now = 1_767_000_000.0
    db.set_meta("unclean_boot_in_flight", "1")
    db.set_meta("unclean_boot_streak", "1")
    db.set_meta(
        "unclean_boot_timestamps_json",
        json.dumps([t_now - 4000.0, t_now - 1200.0, t_now - 600.0, t_now - 120.0]),
    )
    streak, hits_60m = cli._record_watchdog_boot(db, now_epoch=t_now)
    assert streak == 2
    assert hits_60m == 4  # 1 stale (-4000s) pruned + 3 recent + 1 current = 4!
    db.close()

    # Verify command="run" writes unclean_boot_in_flight="1" BEFORE sweep_orphan_tmp_files() runs
    in_flight_at_sweep: list[Optional[str]] = []

    class _CrashInSweep(BaseException):
        pass

    def _spy_sweep(*_a: Any, **_kw: Any) -> int:
        with StateDB(cfg.db_path) as check_db:
            in_flight_at_sweep.append(check_db.get_meta("unclean_boot_in_flight"))
        raise _CrashInSweep()

    env_path = tmp_path / ".env"
    _write_env_file(env_path, cfg.data_root)
    monkeypatch.setattr(cli, "sweep_orphan_tmp_files", _spy_sweep)

    args = cli.build_parser().parse_args(["--env-file", str(env_path), "run"])
    with pytest.raises(_CrashInSweep):
        await cli._run_pipeline_async(args, cfg, cli.SecretRedactingFilter())

    assert in_flight_at_sweep == ["1"]
    with StateDB(cfg.db_path) as check_db:
        assert check_db.get_meta("unclean_boot_in_flight") == "1"
