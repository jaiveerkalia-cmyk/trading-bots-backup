"""Offline unit and integration tests for Step 6 (src/discovery.py)."""

from __future__ import annotations

import json
import logging
import os
import shutil
import tracemalloc
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

try:
    from zoneinfo import ZoneInfo

    _IST: Any = ZoneInfo("Asia/Kolkata")
except Exception:  # pragma: no cover - fallback when OS/PyPI tzdata is unavailable
    _IST = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")

import httpx
import pytest
import respx

from src.auth import AuthFatalError, AuthManager
from src.config import AppConfig, SYMBOL_MASTER_URLS, PriorityTier
from src.discovery import (
    _iter_master_records_streaming,
    discover_expiries_for_underlying,
    download_symbol_masters,
    enumerate_contracts_for_pending_expiries,
    extract_bhavcopy_symbols,
    extract_seed_underlyings,
    normalize_symbol_master,
    parse_contract_metadata,
    resolve_mcx_front_month_futures,
    run_discovery_pipeline,
)
from src.http_client import (
    URL_EXPIRED_CONTRACTS,
    URL_EXPIRY_DATES,
    FyersDataClient,
)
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
from src.rate_limiter import (
    DailyQuotaExhaustedError,
    DiskSpaceLowError,
    PipelinePausedError,
    ThreeTierRateLimiter,
)
from src.state_db import StateDB

_TEST_TOTP_KEY = "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP"


class _FakeClock:
    def __init__(self, start_ist: datetime, monotonic_start: float = 1000.0) -> None:
        self._now = start_ist
        self._mono = monotonic_start

    def wall_time(self) -> float:
        return self._now.timestamp()

    def monotonic(self) -> float:
        return self._mono

    async def sleep(self, seconds: float) -> None:
        self._mono += max(0.0, float(seconds))


def _make_config(
    tmp_path: Path,
    *,
    market_pause_enabled: bool = False,
    min_free_disk_gb: float = 15.0,
    rate_limit_per_day: int = 10_000,
) -> AppConfig:
    return AppConfig(
        fyers_client_id="XY12345",
        fyers_app_id="APP1234567-100",
        fyers_secret_key="SUPERSECRETKEY",
        fyers_redirect_uri="https://127.0.0.1:8080/callback",
        fyers_pin="1234",
        fyers_totp_key=_TEST_TOTP_KEY,
        data_root=tmp_path / "data",
        max_concurrency=4,
        mcx_max_concurrency=3,
        rate_limit_per_sec=8,
        rate_limit_per_min=460,
        rate_limit_per_day=rate_limit_per_day,
        min_free_disk_gb=min_free_disk_gb,
        market_pause_enabled=market_pause_enabled,
        use_http2=False,
    )


def _disk_usage_gb(free_gb: float) -> Any:
    gib = 1024**3
    total = int(100 * gib)
    free = int(free_gb * gib)
    used = max(0, total - free)
    nt = shutil._ntuple_diskusage  # type: ignore[attr-defined]
    return lambda _path: nt(total, used, free)


def _make_stack(
    tmp_path: Path,
    *,
    now_ist: datetime = datetime(2025, 1, 15, 20, 0, 0, tzinfo=_IST),
    free_gb: float = 50.0,
    rate_limit_per_day: int = 10_000,
    token: str = "valid_access_token",
) -> tuple[AppConfig, StateDB, AuthManager, ThreeTierRateLimiter, _FakeClock]:
    cfg = _make_config(tmp_path, rate_limit_per_day=rate_limit_per_day)
    cfg.ensure_directories()
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(now_ist)
    auth = AuthManager(
        cfg,
        cfg.token_cache_path,
        now_fn=clock.wall_time,
        sleep_fn=clock.sleep,
    )
    if token:
        auth.set_manual_token(token)
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        monotonic_fn=clock.monotonic,
        now_fn=clock.wall_time,
        sleep_fn=clock.sleep,
        disk_usage_fn=_disk_usage_gb(free_gb),
    )
    return cfg, db, auth, limiter, clock


def _mock_all_masters(router: respx.MockRouter, payload_overrides: dict[str, Any] | None = None) -> None:
    defaults: dict[str, Any] = {
        "NSE_FO": {
            "NSE:NIFTY24JUN23500CE": {"symTicker": "NSE:NIFTY24JUN23500CE", "underSym": "NIFTY", "exSeries": "OPTIDX"},
            "NSE:RELIANCE24JUNFUT": {"symTicker": "NSE:RELIANCE24JUNFUT", "underSym": "RELIANCE", "exSeries": "FUTSTK"},
        },
        "NSE_CM": {
            "NSE:RELIANCE-EQ": {"symTicker": "NSE:RELIANCE-EQ", "exSymbol": "RELIANCE", "exSeries": "EQ"},
            "NSE:OLDFNO-EQ": {"symTicker": "NSE:OLDFNO-EQ", "exSymbol": "OLDFNO", "exSeries": "EQ"},
            "NSE:ILLIQBE-BE": {"symTicker": "NSE:ILLIQBE-BE", "exSymbol": "ILLIQBE", "exSeries": "BE"},
            "NSE:NIFTY50-INDEX": {"symTicker": "NSE:NIFTY50-INDEX", "exSymbol": "NIFTY", "exSeries": "INDEX"},
        },
        "BSE_FO": {
            "BSE:SENSEX24JUN77000CE": {"symTicker": "BSE:SENSEX24JUN77000CE", "underSym": "SENSEX", "exSeries": "OPTIDX"},
        },
        "BSE_CM": {
            "BSE:SENSEX-INDEX": {"symTicker": "BSE:SENSEX-INDEX", "exSymbol": "SENSEX", "exSeries": "INDEX"},
        },
        "MCX_COM": {
            "MCX:CRUDEOIL24JUNFUT": {"symTicker": "MCX:CRUDEOIL24JUNFUT", "underSym": "CRUDEOIL", "exSeries": "FUTCOM"},
        },
    }
    if payload_overrides:
        defaults.update(payload_overrides)

    for key, url in SYMBOL_MASTER_URLS.items():
        val = defaults[key]
        if isinstance(val, str):
            router.get(url).mock(return_value=httpx.Response(200, text=val))
        else:
            router.get(url).mock(return_value=httpx.Response(200, json=val))


def test_parse_contract_metadata_standard_weekly_decimal_and_exotic(caplog: pytest.LogCaptureFixture) -> None:
    assert parse_contract_metadata("NSE:NIFTY24JUNFUT", "NIFTY", "2024-06-27", InstrumentType.FUT) == (
        OptionRight.XX,
        0.0,
        False,
    )
    assert parse_contract_metadata("MCX:CRUDEOILM24JUNFUT", "CRUDEOILM", "2024-06-20", InstrumentType.FUT) == (
        OptionRight.XX,
        0.0,
        False,
    )
    assert parse_contract_metadata("NSE:NIFTY2462723500CE", "NIFTY", "2024-06-27", InstrumentType.OPT) == (
        OptionRight.CE,
        23500.0,
        False,
    )
    assert parse_contract_metadata("NSE:NIFTY24O1724000PE", "NIFTY", "2024-10-17", InstrumentType.OPT) == (
        OptionRight.PE,
        24000.0,
        False,
    )
    # Roots ending in digits (NIFTYNXT50, SENSEX50) and stocks with '&'
    assert parse_contract_metadata("NSE:NIFTYNXT5024JUN65000CE", "NIFTYNXT50", "2024-06-27", InstrumentType.OPT) == (
        OptionRight.CE,
        65000.0,
        False,
    )
    assert parse_contract_metadata("BSE:SENSEX502462824500PE", "SENSEX50", "2024-06-28", InstrumentType.OPT) == (
        OptionRight.PE,
        24500.0,
        False,
    )
    assert parse_contract_metadata("NSE:M&M24JUN2800CE", "M&M", "2024-06-27", InstrumentType.OPT) == (
        OptionRight.CE,
        2800.0,
        False,
    )
    # Decimal/corporate-action strike
    assert parse_contract_metadata("NSE:RELIANCE24JUL1425.55PE", "RELIANCE", "2024-07-25", InstrumentType.OPT) == (
        OptionRight.PE,
        1425.55,
        False,
    )
    assert parse_contract_metadata("MCX:NATURALGAS24JUN215.5CE", "NATURALGAS", "2024-06-25", InstrumentType.OPT) == (
        OptionRight.CE,
        215.5,
        False,
    )

    # Exotic/malformed contract symbols must never raise; fallback to (UNK, -1.0, True)
    with caplog.at_level(logging.WARNING):
        for bad_sym, itype in (
            ("NSE:INFY24JUN1500CE1", InstrumentType.OPT),
            ("NSE:TCS24JUNCA", InstrumentType.OPT),
            ("MCX:WEIRD_CORP_ACTION", InstrumentType.OPT),
            ("NSE:EXOTIC24JUNFUTX", InstrumentType.FUT),
            ("NSE:OTHERROOT24JUN23000CE", InstrumentType.OPT),
        ):
            right, strike, warn = parse_contract_metadata(bad_sym, "NIFTY", "2024-06-27", itype)
            assert right == OptionRight.UNK
            assert strike == -1.0
            assert warn is True


@pytest.mark.asyncio
async def test_download_symbol_masters_formats_and_daily_cache(tmp_path: Path) -> None:
    cache_dir = tmp_path / "sym_masters"
    csv_bse = "symTicker,underSym,exSeries\nBSE:SENSEX24JUN77000CE,SENSEX,OPTIDX\n"
    list_mcx = [{"symTicker": "MCX:CRUDEOIL24JUNFUT", "underSym": "CRUDEOIL", "exSeries": "FUTCOM"}]
    now_dt = datetime(2025, 1, 15, 20, 0, 0, tzinfo=_IST)

    with respx.mock(assert_all_called=True) as router:
        _mock_all_masters(router, {"BSE_FO": csv_bse, "MCX_COM": list_mcx})
        async with httpx.AsyncClient() as http_client:
            masters = await download_symbol_masters(http_client, cache_dir, force=False, now_fn=lambda: now_dt)

    assert "NSE:NIFTY24JUN23500CE" in masters["NSE_FO"]
    assert masters["BSE_FO"]["BSE:SENSEX24JUN77000CE"]["underSym"] == "SENSEX"
    assert masters["MCX_COM"]["MCX:CRUDEOIL24JUNFUT"]["underSym"] == "CRUDEOIL"
    assert not list(cache_dir.glob("*.tmp"))

    # Align mtimes with now_dt to verify daily cache reuse (zero HTTP calls when force=False)
    ts = now_dt.timestamp()
    for p in cache_dir.glob("*_sym_master.json"):
        os.utime(p, (ts, ts))

    with respx.mock(assert_all_called=True):
        async with httpx.AsyncClient() as http_client:
            cached = await download_symbol_masters(http_client, cache_dir, force=False, now_fn=lambda: now_dt)
    assert cached["MCX_COM"]["MCX:CRUDEOIL24JUNFUT"]["exSeries"] == "FUTCOM"

    # Next day or force=True re-downloads cleanly
    next_day = datetime(2025, 1, 16, 1, 0, 0, tzinfo=_IST)
    with respx.mock(assert_all_called=True) as router:
        _mock_all_masters(router, {"MCX_COM": list_mcx})
        async with httpx.AsyncClient() as http_client:
            refreshed = await download_symbol_masters(http_client, cache_dir, force=False, now_fn=lambda: next_day)
    assert "MCX:CRUDEOIL24JUNFUT" in refreshed["MCX_COM"]


def test_extract_bhavcopy_symbols_legacy_udiff_and_tiers(tmp_path: Path) -> None:
    bhav_dir = tmp_path / "bhavcopy_seeds"
    assert extract_bhavcopy_symbols(bhav_dir) == set()
    bhav_dir.mkdir(parents=True)

    # 1. Legacy NSE F&O Bhavcopy CSV (includes renamed/merged HDFC, MCDOWELL-N, ZOMATO)
    (bhav_dir / "fo01JUN2023bhav.csv").write_text(
        "INSTRUMENT,SYMBOL,EXPIRY_DT,STRIKE_PR,OPTION_TYP,CLOSE\n"
        "FUTIDX,NIFTY,29-Jun-2023,0,XX,18500\n"
        "FUTSTK,HDFC,29-Jun-2023,0,XX,2650\n"
        "OPTSTK,MCDOWELL-N,29-Jun-2023,900,CE,15\n"
        "FUTSTK,ZOMATO,29-Jun-2023,0,XX,75\n",
        encoding="utf-8",
    )

    # 2. UDiFF NSE F&O Bhavcopy ZIP (post-July-8-2024 schema using TckrSymb & FinInstrmTp)
    udiff_zip = bhav_dir / "BhavCopy_NSE_FO_0_0_0_20240710_F_0000.csv.zip"
    with zipfile.ZipFile(udiff_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "BhavCopy_NSE_FO_0_0_0_20240710_F_0000.csv",
            "TradDt,Sgmt,Src,FinInstrmTp,TckrSymb,XpryDt,StrkPric,OptnTp,ClsPric\n"
            "2024-07-10,FO,NSE,STF,UNITDSPR,2024-07-25,0,,1300\n"
            "2024-07-10,FO,NSE,STO,ETERNAL,2024-07-25,220,CE,12\n"
            "2024-07-10,FO,NSE,STF,RELIANCE,2024-07-25,0,,3150\n",
        )

    # 3. CM CSV filters out non-EQ series (BE)
    (bhav_dir / "cm_extra.csv").write_text(
        "SYMBOL,SERIES,CLOSE\nMINDTREE,EQ,3500\nNON_EQ_BOND,BE,100\n",
        encoding="utf-8",
    )

    syms = extract_bhavcopy_symbols(bhav_dir)
    assert {"NIFTY", "HDFC", "MCDOWELL-N", "ZOMATO", "UNITDSPR", "ETERNAL", "RELIANCE", "MINDTREE"} == syms

    masters = {
        "NSE_FO": {
            "NSE:RELIANCE24JUNFUT": {"symTicker": "NSE:RELIANCE24JUNFUT", "underSym": "RELIANCE", "exSeries": "FUTSTK"},
            "NSE:ETERNAL24JUNFUT": {"symTicker": "NSE:ETERNAL24JUNFUT", "underSym": "ETERNAL", "exSeries": "FUTSTK"},
            "NSE:UNITDSPR24JUNFUT": {"symTicker": "NSE:UNITDSPR24JUNFUT", "underSym": "UNITDSPR", "exSeries": "FUTSTK"},
            "NSE:INDIAVIX24JUNFUT": {"symTicker": "NSE:INDIAVIX24JUNFUT", "underSym": "INDIAVIX", "exSeries": "FUTIDX"},
        },
        "NSE_CM": {
            "NSE:RELIANCE-EQ": {"symTicker": "NSE:RELIANCE-EQ", "exSymbol": "RELIANCE", "exSeries": "EQ"},
            "NSE:CMHISTORICAL-EQ": {"symTicker": "NSE:CMHISTORICAL-EQ", "exSymbol": "CMHISTORICAL", "exSeries": "EQ"},
            "NSE:IGNOREME-BE": {"symTicker": "NSE:IGNOREME-BE", "exSymbol": "IGNOREME", "exSeries": "BE"},
            "NSE:INDIAVIX-INDEX": {"symTicker": "NSE:INDIAVIX-INDEX", "exSymbol": "INDIAVIX", "exSeries": "INDEX"},
        },
        "BSE_FO": {},
        "BSE_CM": {},
        "MCX_COM": {
            "MCX:ALUMINIUM24JUNFUT": {"symTicker": "MCX:ALUMINIUM24JUNFUT", "underSym": "ALUMINIUM", "exSeries": "FUTCOM"},
        },
    }

    seeded = extract_seed_underlyings(masters, bhav_dir)
    by_sym = {u.api_symbol: u for u in seeded}

    assert by_sym["NSE:NIFTY50-INDEX"].priority_tier == int(PriorityTier.NSE_INDEX)
    assert by_sym["NSE:INDIAVIX-INDEX"].priority_tier == int(PriorityTier.NSE_INDEX)
    assert by_sym["BSE:SENSEX-INDEX"].priority_tier == int(PriorityTier.BSE_INDEX)
    assert by_sym["MCX:CRUDEOIL"].priority_tier == int(PriorityTier.MCX_COMMODITY)
    assert by_sym["MCX:CRUDEOIL"].root_name == "CRUDEOIL"
    assert by_sym["MCX:ALUMINIUM24JUNFUT"].priority_tier == int(PriorityTier.MCX_COMMODITY)
    assert by_sym["MCX:ALUMINIUM24JUNFUT"].root_name == "ALUMINIUM"
    assert by_sym["NSE:RELIANCE-EQ"].priority_tier == int(PriorityTier.NSE_STOCK_ACTIVE)
    assert by_sym["NSE:RELIANCE-EQ"].source == "FO_MASTER"
    assert by_sym["NSE:ETERNAL-EQ"].priority_tier == int(PriorityTier.NSE_STOCK_ACTIVE)
    assert by_sym["NSE:UNITDSPR-EQ"].priority_tier == int(PriorityTier.NSE_STOCK_ACTIVE)
    assert by_sym["NSE:CMHISTORICAL-EQ"].priority_tier == int(PriorityTier.NSE_STOCK_HISTORICAL)
    assert by_sym["NSE:CMHISTORICAL-EQ"].source == "CM_PROBE"
    assert "NSE:IGNOREME-EQ" not in by_sym
    assert by_sym["NSE:HDFC-EQ"].priority_tier == int(PriorityTier.NSE_STOCK_HISTORICAL)
    assert by_sym["NSE:HDFC-EQ"].source == "BHAVCOPY"
    assert by_sym["NSE:MCDOWELL-N-EQ"].source == "BHAVCOPY"
    assert by_sym["NSE:ZOMATO-EQ"].source == "BHAVCOPY"
    assert "NSE:NIFTY-EQ" not in by_sym  # Index never duplicated as -EQ

    # Verify StateDB never downgrades Tier 4 RELIANCE to Tier 5
    cfg = _make_config(tmp_path)
    cfg.ensure_directories()
    db = StateDB(cfg.db_path)
    db.init_schema()
    try:
        db.upsert_underlyings(seeded)
        downgrade_attempt = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.STOCK,
            root_name="RELIANCE",
            api_symbol="NSE:RELIANCE-EQ",
            priority_tier=int(PriorityTier.NSE_STOCK_HISTORICAL),
            source="BHAVCOPY",
        )
        assert db.upsert_underlyings([downgrade_attempt]) == 0
        stored = {u.api_symbol: u for u in db.get_underlyings_for_expiry_scan()}
        assert stored["NSE:RELIANCE-EQ"].priority_tier == int(PriorityTier.NSE_STOCK_ACTIVE)
        assert stored["NSE:RELIANCE-EQ"].source == "FO_MASTER"
    finally:
        db.close()


@pytest.mark.asyncio
async def test_discover_expiries_floors_active_exclusion_and_365d_overlap(tmp_path: Path) -> None:
    now_ist = datetime(2024, 6, 28, 20, 0, 0, tzinfo=_IST)
    cfg, db, auth, limiter, _ = _make_stack(tmp_path, now_ist=now_ist)
    try:
        db.upsert_underlyings(
            [
                UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER"),
                UnderlyingRecord(Exchange.BSE, AssetClass.INDEX, "SENSEX", "BSE:SENSEX-INDEX", 2, "FO_MASTER"),
                UnderlyingRecord(Exchange.MCX, AssetClass.COMMODITY, "CRUDEOIL", "MCX:CRUDEOIL", 3, "FO_MASTER"),
            ]
        )
        underlyings = {u.api_symbol: u for u in db.get_underlyings_for_expiry_scan()}
        captured_ranges: dict[str, list[tuple[str, str]]] = {}

        def _handle_expiries(request: httpx.Request) -> httpx.Response:
            qs = parse_qs(urlparse(str(request.url)).query)
            sym = qs["symbol"][0]
            r_from = qs["range_from"][0]
            r_to = qs["range_to"][0]
            captured_ranges.setdefault(sym, []).append((r_from, r_to))

            if sym == "NSE:NIFTY50-INDEX":
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "data": {
                            "expiry_dates": {
                                # 2018-10-09 < 2018-10-10 floor; 2024-06-28 == today_ist; 2024-07-04 future
                                "futures": ["2018-10-09", "2018-10-10", "2024-06-27", "2024-06-28", "2024-07-04"],
                                "options": ["2018-10-04", "2024-06-20", "2024-06-28"],
                            }
                        },
                    },
                )
            if sym == "BSE:SENSEX-INDEX":
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "data": {
                            "expiry_dates": {
                                # 2023-08-04 < 2023-08-07 floor
                                "futures": ["2023-08-04", "2023-08-11"],
                                "options": ["2023-08-06", "2023-08-07", "2024-06-28"],
                            }
                        },
                    },
                )
            return httpx.Response(
                200,
                json={
                    "s": "ok",
                    "data": {
                        "expiry_dates": {
                            # 2018-10-10 < 2018-10-11 floor
                            "futures": ["2018-10-10", "2018-10-11", "2024-06-19"],
                            "options": [],
                        }
                    },
                },
            )

        with respx.mock(assert_all_called=True) as router:
            router.get(URL_EXPIRY_DATES).mock(side_effect=_handle_expiries)
            async with FyersDataClient(cfg, auth, limiter) as client:
                n_cnt = await discover_expiries_for_underlying(
                    client, db, underlyings["NSE:NIFTY50-INDEX"], date(2024, 7, 10)
                )
                b_cnt = await discover_expiries_for_underlying(
                    client, db, underlyings["BSE:SENSEX-INDEX"], date(2024, 7, 10)
                )
                m_cnt = await discover_expiries_for_underlying(
                    client, db, underlyings["MCX:CRUDEOIL"], date(2024, 7, 10)
                )

        assert n_cnt == 3  # 2018-10-10, 2024-06-20, 2024-06-27
        assert b_cnt == 2  # 2023-08-07, 2023-08-11
        assert m_cnt == 2  # 2018-10-11, 2024-06-19

        # Verify 365-day chunks with exact 1-day overlap and range capped at yesterday_ist (2024-06-27)
        nse_windows = captured_ranges["NSE:NIFTY50-INDEX"]
        assert nse_windows[0][0] == "2018-10-10"
        assert nse_windows[-1][1] == "2024-06-27"
        for idx, (w_s, w_e) in enumerate(nse_windows):
            d_s, d_e = date.fromisoformat(w_s), date.fromisoformat(w_e)
            assert (d_e - d_s).days <= 364
            if idx > 0:
                prev_end = date.fromisoformat(nse_windows[idx - 1][1])
                assert d_s == prev_end  # exact 1-day overlap
        assert captured_ranges["BSE:SENSEX-INDEX"][0][0] == "2023-08-07"
        assert captured_ranges["MCX:CRUDEOIL"][0][0] == "2018-10-11"
    finally:
        db.close()


@pytest.mark.asyncio
async def test_enumerate_contracts_all_strikes_empty_and_rescheduled_uniqueness(tmp_path: Path) -> None:
    cfg, db, auth, limiter, _ = _make_stack(tmp_path)
    try:
        db.upsert_underlyings(
            [
                UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER"),
                UnderlyingRecord(Exchange.MCX, AssetClass.COMMODITY, "CRUDEOIL", "MCX:CRUDEOIL", 3, "FO_MASTER"),
            ]
        )
        by_sym = {u.api_symbol: u for u in db.get_underlyings_for_expiry_scan()}
        nifty_uid = by_sym["NSE:NIFTY50-INDEX"].underlying_id
        mcx_uid = by_sym["MCX:CRUDEOIL"].underlying_id
        assert nifty_uid is not None and mcx_uid is not None

        # Two rescheduled NIFTY expiries sharing an identical symbol + 2 empty expiries + 1 MCX expiry
        db.upsert_expiries(nifty_uid, ["2024-03-27", "2024-03-28"], ["2024-03-27", "2024-03-28"])
        db.upsert_expiries(nifty_uid, [], ["2024-04-04", "2024-04-11"])
        db.upsert_expiries(mcx_uid, ["2024-06-19"], ["2024-06-19"])

        def _handle_contracts(request: httpx.Request) -> httpx.Response:
            qs = parse_qs(urlparse(str(request.url)).query)
            sym = qs["symbol"][0]
            exp_date = qs["expiry_date"][0]
            if sym == "NSE:NIFTY50-INDEX" and exp_date in ("2024-03-27", "2024-03-28"):
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "data": {
                            "contracts": {
                                "futures": ["NSE:NIFTY24MARFUT"],
                                "options": [
                                    "NSE:NIFTY24MAR22000CE",
                                    "NSE:NIFTY24MAR19000PE",
                                    "NSE:NIFTY24MAR26000CE",
                                    "NSE:NIFTY24MAR_WEIRD_CORP",
                                ],
                            }
                        },
                    },
                )
            if sym == "NSE:NIFTY50-INDEX" and exp_date == "2024-04-04":
                return httpx.Response(200, json={"s": "no_data", "message": "No contracts found"})
            if sym == "NSE:NIFTY50-INDEX" and exp_date == "2024-04-11":
                return httpx.Response(200, json={"s": "ok", "data": {"contracts": {"futures": [], "options": []}}})
            return httpx.Response(
                200,
                json={
                    "s": "ok",
                    "data": {
                        "contracts": {
                            "futures": ["MCX:CRUDEOIL24JUNFUT"],
                            "options": ["MCX:CRUDEOIL24JUN6500CE"],
                        }
                    },
                },
            )

        with respx.mock(assert_all_called=True) as router:
            router.get(URL_EXPIRED_CONTRACTS).mock(side_effect=_handle_contracts)
            async with FyersDataClient(cfg, auth, limiter) as client:
                stats = await enumerate_contracts_for_pending_expiries(client, db, concurrency=4)

        assert stats["expiries_processed"] == 3
        assert stats["expiries_empty"] == 2
        assert stats["expiries_failed"] == 0
        assert stats["contracts_inserted"] == 12  # 5 + 5 + 2

        pending = db.get_next_pending_expiries(limit=10)
        assert len(pending) == 3
        exp_by_key = {(e.underlying_id, e.expiry_date): e for e in pending}

        # Scoped uniqueness: NSE:NIFTY24MAR22000CE stored separately for 2024-03-27 and 2024-03-28
        for exp_d in ("2024-03-27", "2024-03-28"):
            eid = exp_by_key[(nifty_uid, exp_d)].expiry_id
            assert eid is not None
            cons = {c.contract_symbol: c for c in db.get_contracts_for_expiry(eid, [ContractStatus.PENDING])}
            assert len(cons) == 5
            assert cons["NSE:NIFTY24MARFUT"].supports_greeks is False
            assert cons["NSE:NIFTY24MAR22000CE"].supports_greeks is True
            assert cons["NSE:NIFTY24MAR_WEIRD_CORP"].right == OptionRight.UNK
            assert cons["NSE:NIFTY24MAR_WEIRD_CORP"].strike == -1.0
            assert cons["NSE:NIFTY24MAR_WEIRD_CORP"].parse_warning is True

        # Both empty expiries verified (s == "no_data" and empty contracts lists)
        for empty_date in ("2024-04-04", "2024-04-11"):
            empty_row = db._conn.execute(  # noqa: SLF001
                "SELECT status, contracts_fetched FROM expiries WHERE underlying_id = ? AND expiry_date = ?",
                (nifty_uid, empty_date),
            ).fetchone()
            assert empty_row["status"] == ExpiryStatus.EMPTY.value
            assert empty_row["contracts_fetched"] == 1

        # MCX option must always have supports_greeks=False
        mcx_eid = exp_by_key[(mcx_uid, "2024-06-19")].expiry_id
        assert mcx_eid is not None
        mcx_cons = {c.contract_symbol: c for c in db.get_contracts_for_expiry(mcx_eid, [ContractStatus.PENDING])}
        assert mcx_cons["MCX:CRUDEOIL24JUNFUT"].supports_greeks is False
        assert mcx_cons["MCX:CRUDEOIL24JUN6500CE"].supports_greeks is False
    finally:
        db.close()


@pytest.mark.asyncio
async def test_discovery_idempotent_resume_incremental_and_no_cm_probe(tmp_path: Path) -> None:
    now_ist = datetime(2024, 7, 15, 20, 0, 0, tzinfo=_IST)
    cfg, db, auth, limiter, _ = _make_stack(tmp_path, now_ist=now_ist)
    try:
        # Pre-seed Tier 1 NIFTY with 1 FINALIZED and 1 OFFLOADED expiry, and 1 CM_PROBE stock already marked has_fo=False
        db.upsert_underlyings(
            [
                UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER"),
                UnderlyingRecord(Exchange.NSE, AssetClass.STOCK, "NOFOCO", "NSE:NOFOCO-EQ", 5, "CM_PROBE"),
            ]
        )
        u_map = {u.api_symbol: u for u in db.get_underlyings_for_expiry_scan(include_no_fo=True)}
        nifty_uid = u_map["NSE:NIFTY50-INDEX"].underlying_id
        nofo_uid = u_map["NSE:NOFOCO-EQ"].underlying_id
        assert nifty_uid is not None and nofo_uid is not None

        db.update_underlying_scan(nifty_uid, has_fo=True, last_scan="2024-06-25")
        db.update_underlying_scan(nofo_uid, has_fo=False, last_scan="2024-06-25")

        db.upsert_expiries(nifty_uid, ["2024-06-13", "2024-06-20"], ["2024-06-13", "2024-06-20"])
        eids = {e.expiry_date: e.expiry_id for e in db.get_expiries_needing_contracts(tier=1)}
        db.mark_expiry_contracts_fetched(
            eids["2024-06-13"],
            [ContractRecord(eids["2024-06-13"], "NSE:NIFTY24JUNFUT", InstrumentType.FUT, OptionRight.XX, 0.0)],
        )
        c1 = db.get_contracts_for_expiry(eids["2024-06-13"], [ContractStatus.PENDING])[0]
        db.update_contract_status(c1.contract_id, ContractStatus.DONE, row_count=375)
        db.mark_expiry_finalized(eids["2024-06-13"], "offloaded.parquet", 375, 1024, "sha_offload", ["2024-06-13"])
        db.mark_expiry_offloaded(eids["2024-06-13"])

        db.mark_expiry_contracts_fetched(
            eids["2024-06-20"],
            [ContractRecord(eids["2024-06-20"], "NSE:NIFTY2462023500CE", InstrumentType.OPT, OptionRight.CE, 23500.0)],
        )
        c2 = db.get_contracts_for_expiry(eids["2024-06-20"], [ContractStatus.PENDING])[0]
        db.update_contract_status(c2.contract_id, ContractStatus.DONE, row_count=200)
        db.mark_expiry_finalized(eids["2024-06-20"], "final.parquet", 200, 512, "sha_final", ["2024-06-20"])

        expiry_queries: list[tuple[str, str, str]] = []
        contract_queries: list[str] = []

        def _handle_exp(request: httpx.Request) -> httpx.Response:
            qs = parse_qs(urlparse(str(request.url)).query)
            sym, rf, rt = qs["symbol"][0], qs["range_from"][0], qs["range_to"][0]
            expiry_queries.append((sym, rf, rt))
            if sym == "NSE:NIFTY50-INDEX":
                return httpx.Response(
                    200,
                    json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-06-13", "2024-06-27"], "options": ["2024-06-20", "2024-06-27"]}}},
                )
            return httpx.Response(200, json={"s": "no_data", "message": "No expiries"})

        def _handle_con(request: httpx.Request) -> httpx.Response:
            qs = parse_qs(urlparse(str(request.url)).query)
            exp_d = qs["expiry_date"][0]
            contract_queries.append(exp_d)
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"contracts": {"futures": ["NSE:NIFTY24JUNFUT"], "options": ["NSE:NIFTY24JUN23800CE"]}}},
            )

        with respx.mock(assert_all_called=True) as router:
            _mock_all_masters(router)
            router.get(URL_EXPIRY_DATES).mock(side_effect=_handle_exp)
            router.get(URL_EXPIRED_CONTRACTS).mock(side_effect=_handle_con)
            async with FyersDataClient(cfg, auth, limiter) as client:
                summary = await run_discovery_pipeline(
                    client,
                    db,
                    cfg,
                    tiers=[1, 5],
                    include_cm_probe=False,
                    incremental=True,
                )

        # Incremental NIFTY window started at max(floor, 2024-06-25 - 14d = 2024-06-11) -> 2024-07-14
        nifty_scans = [q for q in expiry_queries if q[0] == "NSE:NIFTY50-INDEX"]
        assert nifty_scans == [("NSE:NIFTY50-INDEX", "2024-06-11", "2024-07-14")]
        # NOFOCO already had has_fo_history=0; OLDFNO from NSE_CM skipped by include_cm_probe=False
        assert not any(q[0] in ("NSE:NOFOCO-EQ", "NSE:OLDFNO-EQ") for q in expiry_queries)
        # Only new expiry 2024-06-27 enumerated; OFFLOADED & FINALIZED untouched
        assert contract_queries == ["2024-06-27"]
        assert summary["expiries_upserted"] == 1
        assert summary["contracts_inserted"] == 2
        assert db.get_expiry_by_id(eids["2024-06-13"]).status == ExpiryStatus.OFFLOADED
        assert db.get_expiry_by_id(eids["2024-06-20"]).status == ExpiryStatus.FINALIZED
        assert db.get_contracts_for_expiry(eids["2024-06-13"], [ContractStatus.DONE])[0].row_count == 375
    finally:
        db.close()


@pytest.mark.asyncio
async def test_discovery_propagates_pause_disk_quota_and_auth_fatal(tmp_path: Path) -> None:
    # 1. PAUSE file propagates PipelinePausedError immediately
    cfg, db, auth, limiter, _ = _make_stack(tmp_path / "pause")
    try:
        db.upsert_underlyings([UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")])
        u = db.get_underlyings_for_expiry_scan()[0]
        limiter.write_pause_file("Special budget session")
        with respx.mock(assert_all_called=True):
            async with FyersDataClient(cfg, auth, limiter) as client:
                with pytest.raises(PipelinePausedError, match="Special budget session"):
                    await discover_expiries_for_underlying(client, db, u, date(2024, 6, 30))
    finally:
        db.close()

    # 2. Low free disk space propagates DiskSpaceLowError cleanly
    cfg2, db2, auth2, limiter2, _ = _make_stack(tmp_path / "disk", free_gb=8.0)
    try:
        db2.upsert_underlyings([UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")])
        u2 = db2.get_underlyings_for_expiry_scan()[0]
        with respx.mock(assert_all_called=True):
            async with FyersDataClient(cfg2, auth2, limiter2) as client:
                with pytest.raises(DiskSpaceLowError):
                    await discover_expiries_for_underlying(client, db2, u2, date(2024, 6, 30))
    finally:
        db2.close()

    # 3. Exhausted daily quota propagates DailyQuotaExhaustedError during concurrent enumeration
    cfg3, db3, auth3, limiter3, _ = _make_stack(tmp_path / "quota", rate_limit_per_day=1)
    try:
        db3.upsert_underlyings([UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")])
        uid3 = db3.get_underlyings_for_expiry_scan()[0].underlying_id
        assert uid3 is not None
        db3.upsert_expiries(uid3, ["2024-06-20", "2024-06-27"], ["2024-06-20", "2024-06-27"])
        with respx.mock(assert_all_called=False) as router:
            router.get(URL_EXPIRED_CONTRACTS).mock(
                return_value=httpx.Response(200, json={"s": "ok", "data": {"contracts": {"futures": ["NSE:NIFTY24JUNFUT"], "options": []}}})
            )
            async with FyersDataClient(cfg3, auth3, limiter3) as client:
                with pytest.raises(DailyQuotaExhaustedError):
                    await enumerate_contracts_for_pending_expiries(client, db3, concurrency=2)
    finally:
        db3.close()

    # 4. Persistent HTTP 401 + failing TOTP propagates AuthFatalError without retrying endlessly
    cfg4, db4, auth4, limiter4, _ = _make_stack(tmp_path / "auth", token="")
    try:
        db4.upsert_underlyings([UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "FO_MASTER")])
        uid4 = db4.get_underlyings_for_expiry_scan()[0].underlying_id
        assert uid4 is not None
        db4.upsert_expiries(uid4, ["2024-06-27"], ["2024-06-27"])
        with respx.mock(assert_all_called=True) as router:
            router.post("https://api-t2.fyers.in/vagator/v2/send_login_otp_v2").mock(
                return_value=httpx.Response(401, json={"s": "error", "message": "Account locked"})
            )
            async with FyersDataClient(cfg4, auth4, limiter4) as client:
                with pytest.raises(AuthFatalError):
                    await enumerate_contracts_for_pending_expiries(client, db4, concurrency=2)
    finally:
        db4.close()


def test_mcx_front_month_futures_resolution_and_csv_fallback(tmp_path: Path) -> None:
    now_epoch = 1_797_920_000  # 2026-12-22 IST
    mcx_master = {
        "MCX:CRUDEOIL26NOVFUT": {
            "symTicker": "MCX:CRUDEOIL26NOVFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch - 86400 * 30),  # expired
        },
        "MCX:CRUDEOIL26DECFUT": {
            "symTicker": "MCX:CRUDEOIL26DECFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 0,  # inactive
            "expiryDate": str(now_epoch + 86400 * 5),
        },
        "MCX:CRUDEOIL26DEC9000CE": {
            "symTicker": "MCX:CRUDEOIL26DEC9000CE",
            "underSym": "CRUDEOIL",
            "exInstType": 31,
            "optType": "CE",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch + 86400 * 3),  # earlier option must be ignored
        },
        "MCX:CRUDEOIL26DEC9000PE": {
            "symTicker": "MCX:CRUDEOIL26DEC9000PE",
            "underSym": "CRUDEOIL",
            "exInstType": 31,
            "optType": "PE",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch + 86400 * 3),
        },
        "MCX:CRUDEOIL27FEBFUT": {
            "symTicker": "MCX:CRUDEOIL27FEBFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch + 86400 * 59),
        },
        "MCX:CRUDEOIL27JANFUT": {
            "symTicker": "MCX:CRUDEOIL27JANFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch + 86400 * 28),
        },
        "MCX:CRUDEOILM27FEBFUT": {
            "symTicker": "MCX:CRUDEOILM27FEBFUT",
            "underSym": "CRUDEOILM",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch + 86400 * 59),
        },
        "MCX:COPPER24MAYFUT": {
            "symTicker": "MCX:COPPER24MAYFUT",
            "underSym": "COPPER",
            "exInstType": 30,
            "optType": "XX",
            "expiryDate": "1716900000",  # past-only fixture
        },
        "MCX:COPPER24JUNFUT": {
            "symTicker": "MCX:COPPER24JUNFUT",
            "underSym": "COPPER",
            "exInstType": 30,
            "optType": "XX",
            "expiryDate": "1719500000",  # latest past expiry
        },
        "MCX:SILVER25MARFUT": {
            "symTicker": "MCX:SILVER25MARFUT",
            "underSym": "SILVER",
            "exSeries": "FUTCOM",  # missing expiryDate -> deterministic sorted fallback
        },
        "MCX:SILVER25FEBFUT": {
            "symTicker": "MCX:SILVER25FEBFUT",
            "underSym": "SILVER",
            "exSeries": "FUTCOM",
        },
    }

    assert resolve_mcx_front_month_futures(mcx_master, "CRUDEOIL", now_utc_epoch=now_epoch) == "MCX:CRUDEOIL27JANFUT"

    masters = {"NSE_FO": {}, "NSE_CM": {}, "BSE_FO": {}, "BSE_CM": {}, "MCX_COM": mcx_master}
    seeded = extract_seed_underlyings(masters, tmp_path / "no_bhav", now_utc_epoch=now_epoch)
    mcx_by_root = {u.root_name: u for u in seeded if u.exchange == Exchange.MCX}

    assert mcx_by_root["CRUDEOIL"].api_symbol == "MCX:CRUDEOIL27JANFUT"
    assert mcx_by_root["CRUDEOIL"].root_name == "CRUDEOIL"
    assert mcx_by_root["CRUDEOILM"].api_symbol == "MCX:CRUDEOILM27FEBFUT"
    assert mcx_by_root["COPPER"].api_symbol == "MCX:COPPER24JUNFUT"
    assert mcx_by_root["SILVER"].api_symbol == "MCX:SILVER25FEBFUT"
    assert mcx_by_root["GOLDM"].api_symbol == "MCX:GOLDM"  # zero futures records -> fallback

    # Also verify headerless MCX_COM.csv parsing
    headerless_csv = (
        f"1120270219582828,CRUDEOIL 19 Feb 27 FUT,30,1,1.0,,0900-2355,2026-12-22,{now_epoch + 86400 * 59},"
        "MCX:CRUDEOIL27FEBFUT,11,20,582828,CRUDEOIL,294,-1.0,XX,1120000000294\n"
        f"1120270119580377,CRUDEOIL 19 Jan 27 FUT,30,1,1.0,,0900-2355,2026-12-22,{now_epoch + 86400 * 28},"
        "MCX:CRUDEOIL27JANFUT,11,20,580377,CRUDEOIL,294,-1.0,XX,1120000000294\n"
        f"1120270115588647,CRUDEOIL 15 Jan 27 9150 CE,31,1,0.1,,0900-2355,2026-12-22,{now_epoch + 86400 * 20},"
        "MCX:CRUDEOIL27JAN9150CE,11,20,588647,CRUDEOIL,580377,9150.0,CE,1120000000580377\n"
    )
    parsed_csv = normalize_symbol_master(None, headerless_csv)
    assert resolve_mcx_front_month_futures(parsed_csv, "CRUDEOIL", now_utc_epoch=now_epoch) == "MCX:CRUDEOIL27JANFUT"


@pytest.mark.asyncio
async def test_mcx_front_month_monthly_rollover_updates_api_symbol_in_sqlite(tmp_path: Path) -> None:
    jan_exp_epoch = int(datetime(2027, 1, 19, 23, 55, 0, tzinfo=_IST).timestamp())
    feb_exp_epoch = int(datetime(2027, 2, 19, 23, 55, 0, tzinfo=_IST).timestamp())
    mar_exp_epoch = int(datetime(2027, 3, 19, 23, 55, 0, tzinfo=_IST).timestamp())

    # Month 1 (Dec 22, 2026): active front month is MCX:CRUDEOIL27JANFUT
    now_dec = datetime(2026, 12, 22, 20, 0, 0, tzinfo=_IST)
    cfg, db, auth, limiter, clock = _make_stack(tmp_path, now_ist=now_dec)
    try:
        mcx_dec = {
            "MCX:CRUDEOIL27JANFUT": {
                "symTicker": "MCX:CRUDEOIL27JANFUT",
                "underSym": "CRUDEOIL",
                "exInstType": 30,
                "optType": "XX",
                "tradeStatus": 1,
                "expiryDate": str(jan_exp_epoch),
            },
            "MCX:CRUDEOIL27FEBFUT": {
                "symTicker": "MCX:CRUDEOIL27FEBFUT",
                "underSym": "CRUDEOIL",
                "exInstType": 30,
                "optType": "XX",
                "tradeStatus": 1,
                "expiryDate": str(feb_exp_epoch),
            },
        }
        seen_expiry_symbols: list[str] = []

        def _handle_expiries(request: httpx.Request) -> httpx.Response:
            qs = parse_qs(urlparse(str(request.url)).query)
            sym = qs["symbol"][0]
            seen_expiry_symbols.append(sym)
            if sym == "MCX:CRUDEOIL27JANFUT":
                return httpx.Response(
                    200,
                    json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-12-18"], "options": []}}},
                )
            if sym == "MCX:CRUDEOIL27FEBFUT":
                return httpx.Response(
                    200,
                    json={"s": "ok", "data": {"expiry_dates": {"futures": ["2027-01-19"], "options": []}}},
                )
            return httpx.Response(200, json={"s": "no_data", "message": "No expiries"})

        def _handle_contracts(request: httpx.Request) -> httpx.Response:
            qs = parse_qs(urlparse(str(request.url)).query)
            exp_d = qs["expiry_date"][0]
            if exp_d == "2026-12-18":
                return httpx.Response(
                    200,
                    json={"s": "ok", "data": {"contracts": {"futures": ["MCX:CRUDEOIL26DECFUT"], "options": []}}},
                )
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"contracts": {"futures": ["MCX:CRUDEOIL27JANFUT"], "options": []}}},
            )

        with respx.mock(assert_all_called=False) as router:
            _mock_all_masters(router, {"MCX_COM": mcx_dec})
            router.get(URL_EXPIRY_DATES).mock(side_effect=_handle_expiries)
            router.get(URL_EXPIRED_CONTRACTS).mock(side_effect=_handle_contracts)
            async with FyersDataClient(cfg, auth, limiter) as client:
                await run_discovery_pipeline(client, db, cfg, tiers=[3], incremental=False)

        crude_rows = [u for u in db.get_underlyings_for_expiry_scan(tier=3) if u.root_name == "CRUDEOIL"]
        assert len(crude_rows) == 1
        uid_month1 = crude_rows[0].underlying_id
        assert uid_month1 is not None
        assert crude_rows[0].api_symbol == "MCX:CRUDEOIL27JANFUT"
        assert crude_rows[0].has_fo_history is True
        assert "MCX:CRUDEOIL27JANFUT" in seen_expiry_symbols

        # Idempotent re-upsert with same ticker returns 0; lower-priority downgrade cannot overwrite
        assert db.upsert_underlyings([crude_rows[0]]) == 0
        downgrade = UnderlyingRecord(
            Exchange.MCX,
            AssetClass.COMMODITY,
            "CRUDEOIL",
            "MCX:CRUDEOIL-OLD",
            int(PriorityTier.NSE_STOCK_HISTORICAL),
            "BHAVCOPY",
        )
        assert db.upsert_underlyings([downgrade]) == 0

        # Month 2 (Jan 25, 2027): JAN expired, active front month rolls to MCX:CRUDEOIL27FEBFUT
        now_jan = datetime(2027, 1, 25, 20, 0, 0, tzinfo=_IST)
        clock._now = now_jan
        auth.set_manual_token("valid_access_token_jan")
        mcx_jan = {
            "MCX:CRUDEOIL27JANFUT": {
                "symTicker": "MCX:CRUDEOIL27JANFUT",
                "underSym": "CRUDEOIL",
                "exInstType": 30,
                "optType": "XX",
                "tradeStatus": 0,
                "expiryDate": str(jan_exp_epoch),
            },
            "MCX:CRUDEOIL27FEBFUT": {
                "symTicker": "MCX:CRUDEOIL27FEBFUT",
                "underSym": "CRUDEOIL",
                "exInstType": 30,
                "optType": "XX",
                "tradeStatus": 1,
                "expiryDate": str(feb_exp_epoch),
            },
            "MCX:CRUDEOIL27MARFUT": {
                "symTicker": "MCX:CRUDEOIL27MARFUT",
                "underSym": "CRUDEOIL",
                "exInstType": 30,
                "optType": "XX",
                "tradeStatus": 1,
                "expiryDate": str(mar_exp_epoch),
            },
        }
        seen_expiry_symbols.clear()
        with respx.mock(assert_all_called=False) as router:
            _mock_all_masters(router, {"MCX_COM": mcx_jan})
            router.get(URL_EXPIRY_DATES).mock(side_effect=_handle_expiries)
            router.get(URL_EXPIRED_CONTRACTS).mock(side_effect=_handle_contracts)
            async with FyersDataClient(cfg, auth, limiter) as client:
                await run_discovery_pipeline(client, db, cfg, tiers=[3], incremental=True)

        crude_rows_after = [u for u in db.get_underlyings_for_expiry_scan(tier=3) if u.root_name == "CRUDEOIL"]
        assert len(crude_rows_after) == 1
        assert crude_rows_after[0].underlying_id == uid_month1
        assert crude_rows_after[0].api_symbol == "MCX:CRUDEOIL27FEBFUT"
        assert crude_rows_after[0].last_expiry_scan == "2027-01-24"
        assert "MCX:CRUDEOIL27FEBFUT" in seen_expiry_symbols
        assert "MCX:CRUDEOIL27JANFUT" not in seen_expiry_symbols
    finally:
        db.close()


def test_streaming_json_and_csv_parser_chunk_boundaries(tmp_path: Path) -> None:
    # 1. JSON object with BOM, escaped quotes, nested objects/arrays, Unicode, and tricky boundaries
    obj_payload = {
        'NSE:A"B26DECFUT': {
            "symTicker": 'NSE:A"B26DECFUT',
            "underSym": 'A"B',
            "exSeries": "FUTSTK",
            "nested": {"arr": [1, 2, {"note": 'quoted "ok" \\ end \u20b9'}]},
        },
        "NSE:NIFTY26DEC25000CE": {
            "symTicker": "NSE:NIFTY26DEC25000CE",
            "underSym": "NIFTY",
            "exSeries": "OPTIDX",
            "strikePrice": 25000.0,
        },
    }
    obj_path = tmp_path / "obj_bom.json"
    obj_path.write_text("\ufeff  \n" + json.dumps(obj_payload, ensure_ascii=False) + "  ", encoding="utf-8")

    for chunk_chars in (9, 13, 17):
        parsed = dict(_iter_master_records_streaming(obj_path, json_chunk_chars=chunk_chars))
        assert parsed == obj_payload

    # 2. JSON array ([{...}]) across small chunk boundaries
    arr_payload = [
        {"symTicker": "MCX:CRUDEOIL26DECFUT", "underSym": "CRUDEOIL", "exInstType": 30, "optType": "XX"},
        {"symTicker": "MCX:GOLD26DECFUT", "underSym": "GOLD", "exSeries": "FUTCOM"},
    ]
    arr_path = tmp_path / "arr.json"
    arr_path.write_text("  " + json.dumps(arr_payload), encoding="utf-8")
    assert dict(_iter_master_records_streaming(arr_path, json_chunk_chars=11)) == normalize_symbol_master(arr_payload)

    # 3. Empty JSON object & empty array
    empty_obj = tmp_path / "empty_obj.json"
    empty_obj.write_text(" { } ", encoding="utf-8")
    assert dict(_iter_master_records_streaming(empty_obj, json_chunk_chars=8)) == {}

    empty_arr = tmp_path / "empty_arr.json"
    empty_arr.write_text(" [ ] ", encoding="utf-8")
    assert dict(_iter_master_records_streaming(empty_arr, json_chunk_chars=8)) == {}

    # 4. Headered CSV and headerless MCX CSV streamed line-by-line
    headered_csv = "symTicker,underSym,exSeries\nBSE:SENSEX24JUN77000CE,SENSEX,OPTIDX\n"
    h_csv_path = tmp_path / "headered.csv"
    h_csv_path.write_text(headered_csv, encoding="utf-8")
    assert dict(_iter_master_records_streaming(h_csv_path)) == normalize_symbol_master(None, headered_csv)

    headerless_csv = (
        "1120270119580377,CRUDEOIL 19 Jan 27 FUT,30,1,1.0,,0900-2355,2026-12-22,1799999999,"
        "MCX:CRUDEOIL27JANFUT,11,20,580377,CRUDEOIL,294,-1.0,XX,1120000000294\n"
    )
    hl_csv_path = tmp_path / "headerless.csv"
    hl_csv_path.write_text(headerless_csv, encoding="utf-8")
    assert dict(_iter_master_records_streaming(hl_csv_path)) == normalize_symbol_master(None, headerless_csv)

    # 5. Truncated/malformed JSON raises ValueError cleanly
    bad_path = tmp_path / "truncated.json"
    bad_path.write_text('{"NSE:NIFTY": {"symTicker": "NSE:NIFTY"', encoding="utf-8")
    with pytest.raises(ValueError):
        list(_iter_master_records_streaming(bad_path, json_chunk_chars=11))


@pytest.mark.asyncio
async def test_run_discovery_pipeline_streaming_bounded_memory_and_disk_only(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg, db, auth, limiter, _ = _make_stack(tmp_path)
    try:
        # Stream a >10 MiB synthetic NSE_FO JSON via AsyncByteStream so mock transport does not buffer bytes.
        bulky_padding = "X" * 700
        roots = [f"STK{i:02d}" for i in range(40)]

        class _SyntheticNseFoStream(httpx.AsyncByteStream):
            async def __aiter__(self) -> Any:
                yield b"{"
                buf: list[str] = []
                buf_len = 0
                for idx in range(12_000):
                    if idx % 41 == 0:
                        ticker = f"NSE:NIFTY26DEC{20000 + idx}CE"
                        under = "NIFTY"
                        series = "OPTIDX"
                        inst = 11
                    else:
                        root = roots[idx % len(roots)]
                        ticker = f"NSE:{root}26DEC{100 + (idx % 500)}CE"
                        under = root
                        series = "OPTSTK"
                        inst = 12
                    rec_json = json.dumps(
                        {
                            "symTicker": ticker,
                            "exSymbol": under,
                            "underSym": under,
                            "exSeries": series,
                            "exInstType": inst,
                            "symDetails": f"29 Dec 26 CE {bulky_padding}",
                            "tradingSession": "0915-1530|1815-1915",
                            "upperPrice": 99999.0,
                            "lowerPrice": 0.05,
                        },
                        separators=(",", ":"),
                    )
                    prefix = "," if idx > 0 else ""
                    entry = f"{prefix}{json.dumps(ticker)}:{rec_json}"
                    buf.append(entry)
                    buf_len += len(entry)
                    if buf_len >= 65_536:
                        yield "".join(buf).encode("utf-8")
                        buf.clear()
                        buf_len = 0
                if buf:
                    yield "".join(buf).encode("utf-8")
                yield b"}"

        # Fail immediately if anything attempts to create files in system/in-memory temp dir instead of data/.
        def _forbid_tmp(*_args: Any, **_kwargs: Any) -> Any:
            raise AssertionError("Symbol master streaming must never touch system /tmp or tmpfs")

        monkeypatch.setattr("tempfile.mkstemp", _forbid_tmp)
        monkeypatch.setattr("tempfile.TemporaryFile", _forbid_tmp)

        with respx.mock(assert_all_called=True) as router:
            for m_key, m_url in SYMBOL_MASTER_URLS.items():
                if m_key == "NSE_FO":
                    router.get(m_url).mock(
                        return_value=httpx.Response(
                            200,
                            stream=_SyntheticNseFoStream(),
                            headers={"Content-Type": "application/json"},
                        )
                    )
                else:
                    router.get(m_url).mock(return_value=httpx.Response(200, json={}))
            router.get(URL_EXPIRY_DATES).mock(
                return_value=httpx.Response(200, json={"s": "no_data", "message": "No expiries"})
            )

            tracemalloc.start()
            try:
                async with FyersDataClient(cfg, auth, limiter) as client:
                    await run_discovery_pipeline(
                        client,
                        db,
                        cfg,
                        tiers=[1, 4],
                        include_cm_probe=False,
                        incremental=False,
                    )
                _, peak_bytes = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()

        # Peak traced Python memory must remain far below the >10 MiB master size (and ~35+ MiB dict tree).
        assert peak_bytes < 5 * 1024 * 1024, f"Unexpectedly high peak traced memory: {peak_bytes} bytes"

        tier1 = db.get_underlyings_for_expiry_scan(tier=1, include_no_fo=True)
        tier4 = db.get_underlyings_for_expiry_scan(tier=4, include_no_fo=True)
        assert any(u.root_name == "NIFTY" for u in tier1)
        assert {u.root_name for u in tier4} == set(roots)

        # Cached master files persist in sym_masters with zero leftover .tmp files.
        assert (cfg.sym_masters_dir / "NSE_FO_sym_master.json").stat().st_size > 10 * 1024 * 1024
        assert not list(cfg.sym_masters_dir.glob("*.tmp"))
        assert not list(cfg.sym_masters_dir.glob(".*.tmp"))
    finally:
        db.close()
