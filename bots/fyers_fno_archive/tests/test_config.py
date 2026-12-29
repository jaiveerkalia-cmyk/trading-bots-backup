"""Offline unit tests for Step 1 (src/models.py and src/config.py)."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import date, time
from pathlib import Path

import pytest

from src.config import (
    EXCHANGE_FLOOR_DATES,
    PRIORITY_TIERS,
    SYMBOL_MASTER_URLS,
    AppConfig,
    PriorityTier,
    exchange_floor_date,
    format_memory_usage,
    get_container_memory_mb,
    load_config,
)
import src.config as config_mod
from src.models import (
    AssetClass,
    ContractRecord,
    ContractStatus,
    ErrorClass,
    Exchange,
    ExpiryRecord,
    ExpiryStatus,
    InstrumentType,
    OptionRight,
    UnderlyingRecord,
)

ENV_KEYS_TO_CLEAR = (
    "FYERS_CLIENT_ID",
    "FYERS_APP_ID",
    "FYERS_SECRET_KEY",
    "FYERS_REDIRECT_URI",
    "FYERS_PIN",
    "FYERS_TOTP_KEY",
    "DATA_ROOT",
    "MAX_CONCURRENCY",
    "MCX_MAX_CONCURRENCY",
    "MCX_CHUNK_DAYS",
    "NSE_BSE_CHUNK_DAYS",
    "RUN_INCREMENTAL_BOOT",
    "RATE_LIMIT_PER_SEC",
    "RATE_LIMIT_PER_MIN",
    "RATE_LIMIT_PER_DAY",
    "COOLDOWN_ON_429_SEC",
    "MIN_FREE_DISK_GB",
    "MARKET_PAUSE_ENABLED",
    "MARKET_PAUSE_START_IST",
    "MARKET_PAUSE_END_IST",
    "AUTH_REFRESH_START_IST",
    "AUTH_REFRESH_END_IST",
    "PARQUET_ZSTD_LEVEL",
    "PARQUET_ROW_GROUP_SIZE",
    "USE_HTTP2",
    "MAX_TIER",
    "PROGRESS_LOG_INTERVAL_SEC",
    "IDLE_LOG_INTERVAL_SEC",
    "HTTP_READ_TIMEOUT_SEC",
    "INCLUDE_GREEKS_STOCKS",
)


def _clear_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ENV_KEYS_TO_CLEAR:
        monkeypatch.delenv(key, raising=False)


def _write_env_file(path: Path, overrides: dict[str, str] | None = None) -> Path:
    base = {
        "FYERS_CLIENT_ID": "XY12345",
        "FYERS_APP_ID": "MYAPP12345-100",
        "FYERS_SECRET_KEY": "SECRETKEY123",
        "FYERS_REDIRECT_URI": "http://127.0.0.1:8080/callback",
        "FYERS_PIN": "9876",
        "FYERS_TOTP_KEY": "JBSWY3DPEHPK3PXP",
        "DATA_ROOT": str(path.parent / "runtime_data"),
    }
    if overrides:
        base.update(overrides)
    lines = [f"{k}={v}" for k, v in base.items()]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_models_enums_and_frozen_dataclasses() -> None:
    assert [e.value for e in Exchange] == ["NSE", "BSE", "MCX"]
    assert [a.value for a in AssetClass] == ["INDEX", "STOCK", "COMMODITY"]
    assert [i.value for i in InstrumentType] == ["FUT", "OPT"]
    assert OptionRight.UNK.value == "UNK"
    assert ExpiryStatus.OFFLOADED.value == "OFFLOADED"
    assert ContractStatus.INVALID_PARAM.value == "INVALID_PARAM"
    assert ErrorClass.PERMANENT_INVALID.value == "PERMANENT_INVALID"

    u = UnderlyingRecord(
        exchange=Exchange.NSE,
        asset_class=AssetClass.INDEX,
        root_name="NIFTY",
        api_symbol="NSE:NIFTY50-INDEX",
        priority_tier=PriorityTier.NSE_INDEX,
        source="FO_MASTER",
    )
    e = ExpiryRecord(underlying_id=1, expiry_date="2024-06-27", has_futures=True, has_options=True)
    c = ContractRecord(
        expiry_id=10,
        contract_symbol="NSE:NIFTY24JUN23500CE",
        instrument_type=InstrumentType.OPT,
        right=OptionRight.CE,
        strike=23500.0,
        supports_greeks=True,
    )

    with pytest.raises(FrozenInstanceError):
        u.root_name = "BANKNIFTY"  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        e.status = ExpiryStatus.FINALIZED  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        c.status = ContractStatus.DONE  # type: ignore[misc]


def test_exchange_floors_priority_tiers_and_symbol_masters() -> None:
    assert exchange_floor_date(Exchange.NSE) == date(2018, 10, 10)
    assert exchange_floor_date(Exchange.BSE) == date(2023, 8, 7)
    assert exchange_floor_date(Exchange.MCX) == date(2018, 10, 11)
    assert exchange_floor_date("nse") == date(2018, 10, 10)
    assert set(EXCHANGE_FLOOR_DATES.keys()) == {Exchange.NSE, Exchange.BSE, Exchange.MCX}

    with pytest.raises(ValueError):
        exchange_floor_date("NFO")

    assert PRIORITY_TIERS == {
        "NSE_INDEX": 1,
        "BSE_INDEX": 2,
        "MCX_COMMODITY": 3,
        "NSE_STOCK_ACTIVE": 4,
        "NSE_STOCK_HISTORICAL": 5,
    }
    assert set(SYMBOL_MASTER_URLS.keys()) == {"NSE_FO", "NSE_CM", "BSE_FO", "BSE_CM", "MCX_COM"}
    assert SYMBOL_MASTER_URLS["BSE_CM"] == "https://public.fyers.in/sym_details/BSE_CM_sym_master.json"


def test_load_config_defaults_blackout_and_no_auto_mkdir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)
    env_file = _write_env_file(tmp_path / ".env")
    cfg = load_config(env_file)

    assert cfg.fyers_client_id == "XY12345"
    assert cfg.mcx_max_concurrency == 6
    assert cfg.mcx_chunk_days == 45
    assert cfg.nse_bse_chunk_days == 45
    assert cfg.run_incremental_boot is False
    assert cfg.max_concurrency == 10
    assert cfg.rate_limit_per_sec == 8
    assert cfg.rate_limit_per_min == 460
    assert cfg.rate_limit_per_day == 485_000
    assert cfg.cooldown_on_429_sec == 65
    assert cfg.min_free_disk_gb == 15.0
    assert cfg.market_pause_enabled is True
    assert cfg.market_pause_start_ist == time(8, 50)
    assert cfg.market_pause_end_ist == time(16, 10)
    assert cfg.auth_refresh_start_ist == time(6, 32)
    assert cfg.auth_refresh_end_ist == time(6, 37)
    assert cfg.parquet_zstd_level == 9
    assert cfg.parquet_row_group_size == 131_072
    assert cfg.use_http2 is True
    assert cfg.idle_log_interval_sec == 1800
    assert cfg.http_read_timeout_sec == 45.0
    assert cfg.include_greeks_stocks is True

    # ensure_dirs defaults to False so loading config never writes to SSHFS/disk automatically
    assert not cfg.data_root.exists()

    with pytest.raises(FrozenInstanceError):
        cfg.rate_limit_per_sec = 5  # type: ignore[misc]


def test_load_config_ensure_dirs_creates_subdirectories_in_tmp_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    env_file = _write_env_file(tmp_path / ".env")
    cfg = load_config(env_file, ensure_dirs=True)

    for expected_dir in (
        cfg.data_root,
        cfg.state_dir,
        cfg.backups_dir,
        cfg.sym_masters_dir,
        cfg.bhavcopy_seeds_dir,
        cfg.staging_dir,
        cfg.parquet_dir,
    ):
        assert expected_dir.is_dir()

    assert cfg.db_path == cfg.state_dir / "pipeline.db"
    assert cfg.pause_file_path == cfg.state_dir / "PAUSE"
    assert cfg.token_cache_path == cfg.state_dir / "token_cache.json"
    assert cfg.missing_log_path == cfg.state_dir / "missing_log.csv"


def test_load_env_example_without_creating_dirs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)
    example_path = Path(__file__).resolve().parent.parent / ".env.example"
    cfg = load_config(example_path, ensure_dirs=False)
    assert cfg.app_id_prefix == "XXXXXXXXXX"
    assert cfg.app_type == "100"
    assert cfg.min_free_disk_gb == 15.0
    assert cfg.mcx_chunk_days == 45
    assert cfg.nse_bse_chunk_days == 45
    assert cfg.run_incremental_boot is True
    assert cfg.http_read_timeout_sec == 45.0
    assert cfg.idle_log_interval_sec == 1800
    assert cfg.include_greeks_stocks is True

    _clear_env(monkeypatch)
    no_stock_greeks_env = _write_env_file(
        tmp_path / "no_stock_greeks.env",
        {"INCLUDE_GREEKS_STOCKS": "false", "NSE_BSE_CHUNK_DAYS": "90"},
    )
    cfg_no_sg = load_config(no_stock_greeks_env)
    assert cfg_no_sg.include_greeks_stocks is False
    assert cfg_no_sg.nse_bse_chunk_days == 90
    assert isinstance(config_mod.trim_glibc_heap(), bool)


@pytest.mark.parametrize(
    ("raw_app_id", "expected_prefix", "expected_type"),
    [
        ("APP12345-100", "APP12345", "100"),
        ("APP98765-200", "APP98765", "200"),
        ("MULTI-PART-200", "MULTI-PART", "200"),
    ],
)
def test_dynamic_app_id_splitting(
    raw_app_id: str,
    expected_prefix: str,
    expected_type: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_env(monkeypatch)
    env_file = _write_env_file(tmp_path / ".env", {"FYERS_APP_ID": raw_app_id})
    cfg = load_config(env_file)
    assert cfg.app_id_prefix == expected_prefix
    assert cfg.app_type == expected_type
    assert cfg.split_app_id == (expected_prefix, expected_type)


@pytest.mark.parametrize("bad_app_id", ["NOHYPHEN100", "-100", "APP123-", "-", "   "])
def test_invalid_app_id_rejected(
    bad_app_id: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_env(monkeypatch)
    env_file = _write_env_file(tmp_path / ".env", {"FYERS_APP_ID": bad_app_id})
    with pytest.raises(ValueError):
        load_config(env_file)


@pytest.mark.parametrize(
    ("field", "valid_val", "unsafe_val"),
    [
        ("RATE_LIMIT_PER_SEC", "9", "10"),
        ("RATE_LIMIT_PER_SEC", "1", "0"),
        ("RATE_LIMIT_PER_MIN", "490", "491"),
        ("RATE_LIMIT_PER_MIN", "1", "0"),
        ("RATE_LIMIT_PER_DAY", "495000", "495001"),
        ("RATE_LIMIT_PER_DAY", "1", "-5"),
        ("MIN_FREE_DISK_GB", "5.0", "4.99"),
        ("HTTP_READ_TIMEOUT_SEC", "10.0", "9.99"),
        ("HTTP_READ_TIMEOUT_SEC", "60", "0"),
    ],
)
def test_rate_limit_and_disk_safety_bounds(
    field: str,
    valid_val: str,
    unsafe_val: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_env(monkeypatch)
    ok_env = _write_env_file(tmp_path / "ok.env", {field: valid_val})
    cfg = load_config(ok_env)
    assert isinstance(cfg, AppConfig)

    bad_env = _write_env_file(tmp_path / "bad.env", {field: unsafe_val})
    with pytest.raises(ValueError):
        load_config(bad_env)


def test_invalid_time_missing_file_and_env_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_env(monkeypatch)
    with pytest.raises(FileNotFoundError):
        load_config(tmp_path / "does_not_exist.env")

    bad_time_env = _write_env_file(tmp_path / "bad_time.env", {"MARKET_PAUSE_START_IST": "25:00"})
    with pytest.raises(ValueError, match="HH:MM"):
        load_config(bad_time_env)

    valid_env = _write_env_file(tmp_path / "valid.env")
    monkeypatch.setenv("RATE_LIMIT_PER_SEC", "7")
    monkeypatch.setenv("USE_HTTP2", "false")
    cfg = load_config(valid_env)
    assert cfg.rate_limit_per_sec == 7
    assert cfg.use_http2 is False
    assert cfg.max_tier == 5
    assert cfg.progress_log_interval_sec == 60
    assert cfg.idle_log_interval_sec == 1800


def test_max_tier_progress_interval_and_cgroup_memory_reader(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _clear_env(monkeypatch)
    custom_env = _write_env_file(
        tmp_path / "custom.env",
        {"MAX_TIER": "1", "PROGRESS_LOG_INTERVAL_SEC": "0", "IDLE_LOG_INTERVAL_SEC": "0"},
    )
    cfg = load_config(custom_env)
    assert cfg.max_tier == 1
    assert cfg.progress_log_interval_sec == 0
    assert cfg.idle_log_interval_sec == 0

    for bad_key, bad_val in (
        ("MAX_TIER", "0"),
        ("MAX_TIER", "6"),
        ("PROGRESS_LOG_INTERVAL_SEC", "-1"),
        ("IDLE_LOG_INTERVAL_SEC", "-1"),
        ("NSE_BSE_CHUNK_DAYS", "0"),
    ):
        bad_env = _write_env_file(tmp_path / f"bad_{bad_key}_{bad_val}.env", {bad_key: bad_val})
        with pytest.raises(ValueError):
            load_config(bad_env)

    # Simulate cgroup v2 current/max
    cur_file = tmp_path / "memory.current"
    max_file = tmp_path / "memory.max"
    cur_file.write_text(str(150 * 1024 * 1024), encoding="utf-8")
    max_file.write_text(str(300 * 1024 * 1024), encoding="utf-8")
    monkeypatch.setattr(config_mod, "_CGROUP_V2_CURRENT", cur_file)
    monkeypatch.setattr(config_mod, "_CGROUP_V2_MAX", max_file)

    cur_mib, max_mib = get_container_memory_mb()
    assert cur_mib == pytest.approx(150.0)
    assert max_mib == pytest.approx(300.0)
    assert format_memory_usage() == "150.0/300MiB"

    # Simulate cgroup v1 fallback with unlimited Sentinel
    v1_cur = tmp_path / "memory.usage_in_bytes"
    v1_max = tmp_path / "memory.limit_in_bytes"
    v1_cur.write_text(str(96 * 1024 * 1024), encoding="utf-8")
    v1_max.write_text(str(1 << 60), encoding="utf-8")
    monkeypatch.setattr(config_mod, "_CGROUP_V2_CURRENT", tmp_path / "missing_v2_cur")
    monkeypatch.setattr(config_mod, "_CGROUP_V2_MAX", tmp_path / "missing_v2_max")
    monkeypatch.setattr(config_mod, "_CGROUP_V1_USAGE", v1_cur)
    monkeypatch.setattr(config_mod, "_CGROUP_V1_LIMIT", v1_max)

    cur_v1, max_v1 = get_container_memory_mb()
    assert cur_v1 == pytest.approx(96.0)
    assert max_v1 is None
    assert format_memory_usage() == "96.0MiB"


def test_cgroup_working_set_memory_excludes_reclaimable_cache(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 1. cgroup v2: working_set = max(0, memory.current - inactive_file)
    v2_dir = tmp_path / "cg_v2"
    v2_dir.mkdir()
    mib = 1024 * 1024
    v2_cur = v2_dir / "memory.current"
    v2_max = v2_dir / "memory.max"
    v2_stat = v2_dir / "memory.stat"
    v2_cur.write_text(str(int(round(274.4 * mib))), encoding="utf-8")
    v2_max.write_text(str(300 * mib), encoding="utf-8")
    v2_stat.write_text(
        f"anon {int(round(62.0 * mib))}\nfile {212 * mib}\ninactive_file {212 * mib}\nactive_file 0\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(config_mod, "_CGROUP_V2_CURRENT", v2_cur)
    monkeypatch.setattr(config_mod, "_CGROUP_V2_MAX", v2_max)
    monkeypatch.setattr(config_mod, "_CGROUP_V2_STAT", v2_stat)

    work_mib, limit_mib, cache_mib = config_mod.get_container_memory_breakdown_mb()
    assert work_mib == pytest.approx(62.4, abs=0.05)
    assert limit_mib == pytest.approx(300.0)
    assert cache_mib == pytest.approx(212.0)
    assert get_container_memory_mb() == pytest.approx((62.4, 300.0), abs=0.05)
    assert format_memory_usage() == "62.4/300MiB(cache=212MiB)"

    # Clamp cleanly to 0 if stat inactive_file temporarily exceeds memory.current
    v2_cur.write_text(str(100 * mib), encoding="utf-8")
    v2_stat.write_text(f"inactive_file {150 * mib}\n", encoding="utf-8")
    assert get_container_memory_mb()[0] == 0.0
    assert format_memory_usage() == "0.0/300MiB(cache=150MiB)"

    # 2. cgroup v1 fallback: memory.usage_in_bytes - total_inactive_file
    v1_dir = tmp_path / "cg_v1"
    v1_dir.mkdir()
    v1_cur = v1_dir / "memory.usage_in_bytes"
    v1_max = v1_dir / "memory.limit_in_bytes"
    v1_stat = v1_dir / "memory.stat"
    v1_cur.write_text(str(180 * mib), encoding="utf-8")
    v1_max.write_text(str(300 * mib), encoding="utf-8")
    v1_stat.write_text(f"inactive_file {10 * mib}\ntotal_inactive_file {120 * mib}\n", encoding="utf-8")

    monkeypatch.setattr(config_mod, "_CGROUP_V2_CURRENT", tmp_path / "absent_v2_cur")
    monkeypatch.setattr(config_mod, "_CGROUP_V2_MAX", tmp_path / "absent_v2_max")
    monkeypatch.setattr(config_mod, "_CGROUP_V2_STAT", tmp_path / "absent_v2_stat")
    monkeypatch.setattr(config_mod, "_CGROUP_V1_USAGE", v1_cur)
    monkeypatch.setattr(config_mod, "_CGROUP_V1_LIMIT", v1_max)
    monkeypatch.setattr(config_mod, "_CGROUP_V1_STAT", v1_stat)

    assert get_container_memory_mb() == pytest.approx((60.0, 300.0))
    assert format_memory_usage() == "60.0/300MiB(cache=120MiB)"


def test_cgroup_v2_excludes_clean_active_and_inactive_file_keeps_real_pressure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reclaimable clean active_file + inactive_file must not trigger false memory pressure."""
    import src.config as config_mod

    mib = 1024 * 1024
    v2_cur = tmp_path / "memory.current"
    v2_max = tmp_path / "memory.max"
    v2_stat = tmp_path / "memory.stat"

    # Exact live Ubuntu cgroup v2 scenario: ~175 MiB clean file cache (inactive + active),
    # ~68.3 MiB real working memory (anon + file_dirty + slab + pagetables).
    v2_max.write_text(f"{300 * mib}\n", encoding="utf-8")
    v2_cur.write_text("255508480\n", encoding="utf-8")
    v2_stat.write_text(
        "anon 58630144\n"
        "file 185901056\n"
        "inactive_file 52932608\n"
        "active_file 132964352\n"
        "file_dirty 2052096\n"
        "file_writeback 0\n"
        "shmem 0\n"
        "unevictable 0\n"
        "slab 10067832\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(config_mod, "_CGROUP_V2_CURRENT", v2_cur)
    monkeypatch.setattr(config_mod, "_CGROUP_V2_MAX", v2_max)
    monkeypatch.setattr(config_mod, "_CGROUP_V2_STAT", v2_stat)

    work_mib, limit_mib, cache_mib = config_mod.get_container_memory_breakdown_mb()
    assert limit_mib == pytest.approx(300.0)
    assert cache_mib == pytest.approx((52932608 + 132964352 - 2052096) / mib, abs=0.01)
    assert work_mib == pytest.approx(68.34, abs=0.05)
    assert format_memory_usage() == "68.3/300MiB(cache=175MiB)"

    # Real non-reclaimable memory (shmem/tmpfs + file_dirty + file_writeback + anon) MUST remain counted.
    v2_cur.write_text(f"{260 * mib}\n", encoding="utf-8")
    v2_stat.write_text(
        f"anon {100 * mib}\n"
        f"file {200 * mib}\n"
        f"inactive_file {40 * mib}\n"
        f"active_file {40 * mib}\n"
        f"shmem {120 * mib}\n"
        f"file_dirty {20 * mib}\n"
        f"file_writeback {10 * mib}\n"
        f"unevictable {5 * mib}\n",
        encoding="utf-8",
    )
    work_mib2, _, cache_mib2 = config_mod.get_container_memory_breakdown_mb()
    assert cache_mib2 == pytest.approx(50.0)
    assert work_mib2 == pytest.approx(210.0)

    # Fallback when only aggregate `file` is present still subtracts shmem, dirty, writeback, unevictable.
    v2_stat.write_text(
        f"file {200 * mib}\n"
        f"shmem {100 * mib}\n"
        f"file_dirty {20 * mib}\n"
        f"file_writeback {10 * mib}\n"
        f"unevictable {10 * mib}\n",
        encoding="utf-8",
    )
    work_mib3, _, cache_mib3 = config_mod.get_container_memory_breakdown_mb()
    assert cache_mib3 == pytest.approx(60.0)
    assert work_mib3 == pytest.approx(200.0)


def test_cgroup_v1_excludes_clean_active_and_inactive_file_not_shmem_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """cgroup v1 excludes clean total_inactive_file + total_active_file while keeping pinned/shmem counted."""
    import src.config as config_mod

    mib = 1024 * 1024
    v1_cur = tmp_path / "memory.usage_in_bytes"
    v1_max = tmp_path / "memory.limit_in_bytes"
    v1_stat = tmp_path / "memory.stat"

    v1_cur.write_text(f"{210 * mib}\n", encoding="utf-8")
    v1_max.write_text(f"{300 * mib}\n", encoding="utf-8")
    v1_stat.write_text(
        f"cache {200 * mib}\n"
        f"total_inactive_file {40 * mib}\n"
        f"total_active_file {90 * mib}\n"
        f"total_dirty {10 * mib}\n"
        f"total_writeback {5 * mib}\n"
        f"total_unevictable {5 * mib}\n",
        encoding="utf-8",
    )

    monkeypatch.setattr(config_mod, "_CGROUP_V2_CURRENT", tmp_path / "missing_v2_cur")
    monkeypatch.setattr(config_mod, "_CGROUP_V2_MAX", tmp_path / "missing_v2_max")
    monkeypatch.setattr(config_mod, "_CGROUP_V1_USAGE", v1_cur)
    monkeypatch.setattr(config_mod, "_CGROUP_V1_LIMIT", v1_max)
    monkeypatch.setattr(config_mod, "_CGROUP_V1_STAT", v1_stat)

    work_mib, limit_mib, cache_mib = config_mod.get_container_memory_breakdown_mb()
    assert limit_mib == pytest.approx(300.0)
    assert cache_mib == pytest.approx(110.0)
    assert work_mib == pytest.approx(100.0)
    assert get_container_memory_mb() == pytest.approx((100.0, 300.0))
