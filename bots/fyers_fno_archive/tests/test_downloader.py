"""Offline unit and integration tests for Step 8 (src/downloader.py)."""

from __future__ import annotations

import asyncio
import csv
from datetime import date, datetime, timedelta, timezone
import logging
from pathlib import Path
import shutil
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pyarrow.parquet as pq
import pytest
import respx

from src.auth import URL_SEND_LOGIN_OTP, AuthFatalError, AuthManager
from src.config import AppConfig, exchange_floor_date
from src.downloader import (
    RollingContractEtaEstimator,
    _order_contracts_interleaved,
    canary_wakeup_probe,
    fetch_and_stage_contract,
    fetch_single_contract,
    format_eta_duration,
    generate_backward_chunks,
    get_finalization_executor,
    process_expiry,
    run_download_loop,
)
import src.downloader as downloader_mod
from src.http_client import URL_EXPIRED_CANDLES, URL_EXPIRY_DATES, FyersDataClient, UpstreamWindowYieldError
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
from src.parquet_writer import (
    build_expiry_parquet_path,
    expiry_staging_dir,
    shard_path_for_contract,
    verify_parquet_streaming,
    write_contract_staging_shard,
)
from src.rate_limiter import (
    DailyQuotaExhaustedError,
    DiskSpaceLowError,
    PipelinePausedError,
    ThreeTierRateLimiter,
)
from src.state_db import StateDB

_IST = timezone(timedelta(hours=5, minutes=30), name="Asia/Kolkata")
_TEST_TOTP_KEY = "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP"


class _FakeClock:
    def __init__(self, start_ist: datetime, monotonic_start: float = 1000.0) -> None:
        self._now_ts = start_ist.timestamp()
        self._mono = monotonic_start
        self.sleeps: list[float] = []

    def wall_time(self) -> float:
        return self._now_ts

    def monotonic(self) -> float:
        return self._mono

    async def sleep(self, seconds: float) -> None:
        dt = max(0.0, float(seconds))
        self.sleeps.append(dt)
        self._mono += dt
        self._now_ts += dt
        await asyncio.sleep(0)


def _make_config(
    tmp_path: Path,
    *,
    max_concurrency: int = 10,
    mcx_max_concurrency: int = 6,
    mcx_chunk_days: int = 45,
    nse_bse_chunk_days: int = 45,
    min_free_disk_gb: float = 15.0,
    rate_limit_per_day: int = 100_000,
    market_pause_enabled: bool = False,
) -> AppConfig:
    data_root = tmp_path / "data"
    (data_root / "state").mkdir(parents=True, exist_ok=True)
    return AppConfig(
        fyers_client_id="XY12345",
        fyers_app_id="APP1234567-100",
        fyers_secret_key="SUPERSECRET999",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="1234",
        fyers_totp_key=_TEST_TOTP_KEY,
        data_root=data_root,
        max_concurrency=max_concurrency,
        mcx_max_concurrency=mcx_max_concurrency,
        mcx_chunk_days=mcx_chunk_days,
        nse_bse_chunk_days=nse_bse_chunk_days,
        rate_limit_per_sec=8,
        rate_limit_per_min=460,
        rate_limit_per_day=rate_limit_per_day,
        cooldown_on_429_sec=65,
        min_free_disk_gb=min_free_disk_gb,
        market_pause_enabled=market_pause_enabled,
        parquet_zstd_level=9,
        parquet_row_group_size=131_072,
        use_http2=False,
    )


def _fake_disk_ok(_: Any) -> Any:
    return shutil._ntuple_diskusage(100 * 1024**3, 40 * 1024**3, 60 * 1024**3)


def _fake_disk_low(_: Any) -> Any:
    return shutil._ntuple_diskusage(100 * 1024**3, 90 * 1024**3, 10 * 1024**3)


def _make_runtime(
    tmp_path: Path,
    *,
    start_ist: datetime | None = None,
    max_concurrency: int = 10,
    mcx_max_concurrency: int = 6,
    mcx_chunk_days: int = 45,
    nse_bse_chunk_days: int = 45,
    rate_limit_per_day: int = 100_000,
    market_pause_enabled: bool = False,
    disk_usage_fn: Any = _fake_disk_ok,
    token: str = "valid-test-token",
    max_retries: int = 1,
) -> tuple[AppConfig, StateDB, _FakeClock, AuthManager, ThreeTierRateLimiter, FyersDataClient]:
    config = _make_config(
        tmp_path,
        max_concurrency=max_concurrency,
        mcx_max_concurrency=mcx_max_concurrency,
        mcx_chunk_days=mcx_chunk_days,
        nse_bse_chunk_days=nse_bse_chunk_days,
        rate_limit_per_day=rate_limit_per_day,
        market_pause_enabled=market_pause_enabled,
    )
    db = StateDB(config.db_path)
    db.init_schema()
    clock = _FakeClock(start_ist or datetime(2024, 4, 2, 20, 0, 0, tzinfo=_IST))
    auth = AuthManager(config, config.token_cache_path, now_fn=clock.wall_time, sleep_fn=clock.sleep)
    if token:
        auth.set_manual_token(token)
    limiter = ThreeTierRateLimiter(
        config,
        db,
        monotonic_fn=clock.monotonic,
        now_fn=clock.wall_time,
        sleep_fn=clock.sleep,
        disk_usage_fn=disk_usage_fn,
        flush_interval=1,
    )
    client = FyersDataClient(
        config,
        auth,
        limiter,
        sleep_fn=clock.sleep,
        jitter_fn=lambda a, b: 0.0,
        max_retries=max_retries,
    )
    return config, db, clock, auth, limiter, client


def _seed_expiry_with_contracts(
    db: StateDB,
    *,
    underlying: UnderlyingRecord,
    expiry_date: str,
    contracts: list[tuple[str, InstrumentType, OptionRight, float, bool]],
    has_futures: bool = False,
    has_options: bool = True,
) -> tuple[UnderlyingRecord, Any]:
    db.upsert_underlyings([underlying])
    persisted_u = [u for u in db.get_underlyings_for_expiry_scan() if u.api_symbol == underlying.api_symbol][0]
    assert persisted_u.underlying_id is not None

    db.upsert_expiries(
        persisted_u.underlying_id,
        futures_dates=[expiry_date] if has_futures else [],
        options_dates=[expiry_date] if has_options else [],
    )
    exp = [e for e in db.get_expiries_needing_contracts() if e.expiry_date == expiry_date and e.underlying_id == persisted_u.underlying_id][0]
    assert exp.expiry_id is not None

    records = [
        ContractRecord(
            expiry_id=exp.expiry_id,
            contract_symbol=sym,
            instrument_type=inst,
            right=right,
            strike=strike,
            parse_warning=False,
            supports_greeks=greeks,
            status=ContractStatus.PENDING,
        )
        for sym, inst, right, strike, greeks in contracts
    ]
    db.mark_expiry_contracts_fetched(exp.expiry_id, records)
    persisted_exp = db.get_expiry_by_id(exp.expiry_id)
    assert persisted_exp is not None
    return persisted_u, persisted_exp


def _ist_epoch(y: int, m: int, d: int, hh: int = 9, mm: int = 15) -> int:
    return int(datetime(y, m, d, hh, mm, tzinfo=_IST).timestamp())


def test_generate_backward_chunks_floors_and_overlap() -> None:
    nse_floor = exchange_floor_date(Exchange.NSE)
    bse_floor = exchange_floor_date(Exchange.BSE)
    mcx_floor = exchange_floor_date(Exchange.MCX)
    assert nse_floor == date(2018, 10, 10)
    assert bse_floor == date(2023, 8, 7)
    assert mcx_floor == date(2018, 10, 11)

    chunks = generate_backward_chunks(date(2019, 2, 1), nse_floor, chunk_days=99, overlap_days=1)
    assert len(chunks) == 2
    assert chunks[0][1] == date(2019, 2, 1)
    assert (chunks[0][1] - chunks[0][0]).days + 1 == 99
    assert chunks[1][0] == nse_floor
    # Adjacent boundary shares exact 1-day overlap.
    assert chunks[1][1] == chunks[0][0]
    assert all(c_start >= nse_floor for c_start, _ in chunks)

    mcx_chunks = generate_backward_chunks(date(2019, 1, 15), mcx_floor, chunk_days=45, overlap_days=1)
    assert len(mcx_chunks) >= 2
    assert mcx_chunks[-1][0] == mcx_floor
    assert all((c_end - c_start).days + 1 <= 45 for c_start, c_end in mcx_chunks)

    assert generate_backward_chunks(date(2018, 10, 9), nse_floor) == []
    assert generate_backward_chunks(nse_floor, nse_floor) == [(nse_floor, nse_floor)]

    with pytest.raises(ValueError, match="overlap_days"):
        generate_backward_chunks(date(2024, 3, 28), nse_floor, chunk_days=10, overlap_days=10)


@pytest.mark.asyncio
async def test_full_expiry_download_and_single_thread_executor_finalization(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config, db, _, _, _, client = _make_runtime(tmp_path, nse_bse_chunk_days=99)
    try:
        underlying = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.INDEX,
            root_name="NIFTY",
            api_symbol="NSE:NIFTY50-INDEX",
            priority_tier=1,
            source="SEED",
        )
        u, exp = _seed_expiry_with_contracts(
            db,
            underlying=underlying,
            expiry_date="2024-03-28",
            has_futures=True,
            has_options=True,
            contracts=[
                ("NSE:NIFTY24MARFUT", InstrumentType.FUT, OptionRight.XX, 0.0, False),
                ("NSE:NIFTY24MAR22000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True),
                ("NSE:NIFTY24MAR22000PE", InstrumentType.OPT, OptionRight.PE, 22000.0, True),
            ],
        )

        recorded_queries: list[dict[str, str]] = []
        executor_calls: list[int | None] = []
        orig_run_in_executor = asyncio.BaseEventLoop.run_in_executor

        def spy_run_in_executor(self_loop: Any, executor: Any, func: Any, *args: Any) -> Any:
            executor_calls.append(getattr(executor, "_max_workers", None))
            return orig_run_in_executor(self_loop, executor, func, *args)

        monkeypatch.setattr(asyncio.BaseEventLoop, "run_in_executor", spy_run_in_executor)

        ts_boundary = _ist_epoch(2023, 12, 21, 15, 0)
        ts_late = _ist_epoch(2024, 3, 28, 15, 29)
        ts_early = _ist_epoch(2023, 11, 10, 10, 0)

        with respx.mock(assert_all_called=False) as mock:

            def handle_candles(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                recorded_queries.append(qs)
                sym = qs["symbol"]
                r_from = date.fromisoformat(qs["range_from"])
                r_to = date.fromisoformat(qs["range_to"])

                if sym.endswith("FUT"):
                    assert "include_greeks" not in qs
                else:
                    if qs.get("resolution") == "1":
                        assert qs.get("include_greeks") == "1"

                if qs.get("resolution") == "1D":
                    return httpx.Response(200, json={"s": "no_data", "candles": []})

                if r_from >= date(2023, 12, 21):
                    # Latest chunk includes boundary bar also present in next chunk -> dedup test.
                    if sym.endswith("FUT"):
                        candles = [
                            [ts_boundary, 21500.0, 21510.0, 21490.0, 21505.0, 100, 5000],
                            [ts_late, 22300.0, 22310.0, 22290.0, 22305.0, 200, 6000],
                        ]
                        cols = ["timestamp", "open", "high", "low", "close", "volume", "oi"]
                    else:
                        candles = [
                            [ts_boundary, 120.0, 122.0, 119.0, 121.0, 50, 1000, 14.5, 0.5, 0.01, -4.0, 9.0],
                            [ts_late, 300.0, 305.0, 299.0, 304.0, 75, 1200, 15.0, 0.9, 0.005, -2.0, 3.0],
                        ]
                        cols = ["timestamp", "open", "high", "low", "close", "volume", "oi", "iv", "delta", "gamma", "theta", "vega"]
                    return httpx.Response(200, json={"s": "ok", "columns": cols, "candles": candles})

                if r_to >= date(2023, 11, 10) >= r_from:
                    if sym.endswith("FUT"):
                        candles = [
                            [ts_early, 21100.0, 21110.0, 21090.0, 21105.0, 80, 4000],
                            [ts_boundary, 21500.0, 21510.0, 21490.0, 21505.0, 100, 5000],
                        ]
                        cols = ["timestamp", "open", "high", "low", "close", "volume", "oi"]
                    else:
                        candles = [
                            [ts_early, 90.0, 92.0, 89.0, 91.0, 40, 800, 13.0, 0.4, 0.01, -3.5, 8.0],
                            [ts_boundary, 120.0, 122.0, 119.0, 121.0, 50, 1000, 14.5, 0.5, 0.01, -4.0, 9.0],
                        ]
                        cols = ["timestamp", "open", "high", "low", "close", "volume", "oi", "iv", "delta", "gamma", "theta", "vega"]
                    return httpx.Response(200, json={"s": "ok", "columns": cols, "candles": candles})

                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=handle_candles)

            async with client:
                stats = await run_download_loop(
                    client,
                    db,
                    config,
                    tiers=[1],
                    max_expiries=1,
                    ignore_market_hours=True,
                )

        assert stats["expiries_finalized"] == 1
        assert stats["contracts_done"] == 3
        assert get_finalization_executor()._max_workers == 1
        assert executor_calls == [1]

        assert exp.expiry_id is not None
        final_exp = db.get_expiry_by_id(exp.expiry_id)
        assert final_exp is not None
        assert final_exp.status == ExpiryStatus.FINALIZED
        assert final_exp.total_rows == 9  # 3 deduplicated timestamps * 3 contracts

        target_parquet = build_expiry_parquet_path(config.data_root, u, "2024-03-28")
        assert target_parquet.is_file()
        assert not expiry_staging_dir(config.staging_dir, exp.expiry_id).exists()

        info = verify_parquet_streaming(
            target_parquet,
            expected_rows=9,
            expected_contracts=[
                "NSE:NIFTY24MARFUT",
                "NSE:NIFTY24MAR22000CE",
                "NSE:NIFTY24MAR22000PE",
            ],
        )
        assert info["sha256"] == final_exp.sha256
        assert info["format_version"] == "2.6"

        tbl = pq.read_table(target_parquet)
        assert tbl.num_rows == 9
    finally:
        db.close()


@pytest.mark.asyncio
async def test_mcx_chunk_days_concurrency_cap_and_no_greeks(tmp_path: Path) -> None:
    config, db, _, _, _, client = _make_runtime(
        tmp_path,
        max_concurrency=10,
        mcx_max_concurrency=6,
        mcx_chunk_days=45,
    )
    try:
        contracts_spec: list[tuple[str, InstrumentType, OptionRight, float, bool]] = [
            ("MCX:CRUDEOIL24MARFUT", InstrumentType.FUT, OptionRight.XX, 0.0, True),  # Deliberate True ignored
        ]
        for idx in range(11):
            contracts_spec.append(
                (f"MCX:CRUDEOIL24MAR{6000 + idx * 100}CE", InstrumentType.OPT, OptionRight.CE, float(6000 + idx * 100), True)
            )

        underlying = UnderlyingRecord(
            exchange=Exchange.MCX,
            asset_class=AssetClass.COMMODITY,
            root_name="CRUDEOIL",
            api_symbol="MCX:CRUDEOIL-COM",
            priority_tier=3,
            source="SEED",
        )
        _, exp = _seed_expiry_with_contracts(
            db,
            underlying=underlying,
            expiry_date="2018-12-20",  # Close to MCX floor 2018-10-11 (71 days -> two <=45d chunks)
            has_futures=True,
            has_options=True,
            contracts=contracts_spec,
        )

        in_flight = 0
        peak_in_flight = 0
        observed_spans: list[int] = []
        observed_starts: list[date] = []

        with respx.mock(assert_all_called=False) as mock:

            async def handle_mcx(request: httpx.Request) -> httpx.Response:
                nonlocal in_flight, peak_in_flight
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                assert "include_greeks" not in qs

                r_from = date.fromisoformat(qs["range_from"])
                r_to = date.fromisoformat(qs["range_to"])
                observed_starts.append(r_from)
                observed_spans.append((r_to - r_from).days + 1)

                in_flight += 1
                peak_in_flight = max(peak_in_flight, in_flight)
                try:
                    await asyncio.sleep(0.01)
                finally:
                    in_flight -= 1

                ts = int(datetime(r_from.year, r_from.month, r_from.day, 18, 0, tzinfo=_IST).timestamp())
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                        "candles": [[ts, 5200.0, 5210.0, 5190.0, 5205.0, 120, 3000]],
                    },
                )

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=handle_mcx)

            async with client:
                stats = await run_download_loop(
                    client,
                    db,
                    config,
                    tiers=[3],
                    max_expiries=1,
                    ignore_market_hours=True,
                )

        assert stats["expiries_finalized"] == 1
        assert stats["contracts_done"] == 12
        assert 2 <= peak_in_flight <= 6
        assert all(span <= 45 for span in observed_spans)
        assert all(d >= date(2018, 10, 11) for d in observed_starts)
        assert exp.expiry_id is not None
        assert db.get_expiry_by_id(exp.expiry_id).status == ExpiryStatus.FINALIZED  # type: ignore[union-attr]
    finally:
        db.close()


@pytest.mark.asyncio
async def test_illiquid_strike_1d_gap_fallback_and_unlisted_cutoff(tmp_path: Path) -> None:
    config, db, _, _, _, client = _make_runtime(tmp_path, nse_bse_chunk_days=99)
    try:
        underlying = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.INDEX,
            root_name="NIFTY",
            api_symbol="NSE:NIFTY50-INDEX",
            priority_tier=1,
            source="SEED",
        )
        expiry_dt = date(2024, 3, 28)
        nse_floor = exchange_floor_date(Exchange.NSE)

        monthly_gap = ContractRecord(
            expiry_id=1,
            contract_symbol="NSE:NIFTY24MAR22000CE",
            instrument_type=InstrumentType.OPT,
            right=OptionRight.CE,
            strike=22000.0,
            supports_greeks=True,
        )
        monthly_unlisted = ContractRecord(
            expiry_id=1,
            contract_symbol="NSE:NIFTY24MAR22500CE",
            instrument_type=InstrumentType.OPT,
            right=OptionRight.CE,
            strike=22500.0,
            supports_greeks=True,
        )
        monthly_chunk0_empty = ContractRecord(
            expiry_id=1,
            contract_symbol="NSE:NIFTY24MAR21000PE",
            instrument_type=InstrumentType.OPT,
            right=OptionRight.PE,
            strike=21000.0,
            supports_greeks=True,
        )
        weekly_empty = ContractRecord(
            expiry_id=1,
            contract_symbol="NSE:NIFTY2432823000PE",
            instrument_type=InstrumentType.OPT,
            right=OptionRight.PE,
            strike=23000.0,
            supports_greeks=True,
        )

        calls: dict[str, list[tuple[str, str, str]]] = {}

        with respx.mock(assert_all_called=False) as mock:

            def handle_gap(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                sym = qs["symbol"]
                res_param = qs["resolution"]
                calls.setdefault(sym, []).append((res_param, qs["range_from"], qs["range_to"]))
                r_from = date.fromisoformat(qs["range_from"])
                r_to = date.fromisoformat(qs["range_to"])

                if sym == monthly_gap.contract_symbol:
                    if res_param == "1" and r_from >= date(2023, 12, 21):
                        return httpx.Response(
                            200,
                            json={
                                "s": "ok",
                                "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                                "candles": [[_ist_epoch(2024, 3, 28, 15, 0), 150.0, 152.0, 149.0, 151.0, 20, 500]],
                            },
                        )
                    if res_param == "1" and r_from >= date(2023, 9, 14):
                        # Multi-week empty middle chunk.
                        return httpx.Response(200, json={"s": "no_data", "candles": []})
                    if res_param == "1D":
                        return httpx.Response(
                            200,
                            json={
                                "s": "ok",
                                "columns": ["timestamp", "open", "high", "low", "close", "volume"],
                                "candles": [
                                    [_ist_epoch(2023, 7, 10, 9, 15), 80.0, 82.0, 79.0, 81.0, 10],
                                    [_ist_epoch(2023, 8, 18, 9, 15), 95.0, 96.0, 94.0, 95.5, 12],
                                ],
                            },
                        )
                    if res_param == "1" and r_from <= date(2023, 8, 18) and r_to >= date(2023, 7, 10):
                        return httpx.Response(
                            200,
                            json={
                                "s": "ok",
                                "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                                "candles": [[_ist_epoch(2023, 7, 25, 11, 0), 84.0, 85.0, 83.0, 84.5, 15, 300]],
                            },
                        )
                    return httpx.Response(200, json={"s": "no_data", "candles": []})

                if sym == monthly_unlisted.contract_symbol:
                    if res_param == "1" and r_from >= date(2023, 12, 21):
                        return httpx.Response(
                            200,
                            json={
                                "s": "ok",
                                "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                                "candles": [[_ist_epoch(2024, 3, 28, 15, 0), 40.0, 41.0, 39.0, 40.5, 10, 200]],
                            },
                        )
                    return httpx.Response(200, json={"s": "no_data", "candles": []})

                if sym == monthly_chunk0_empty.contract_symbol:
                    if res_param == "1D":
                        return httpx.Response(
                            200,
                            json={
                                "s": "ok",
                                "columns": ["timestamp", "open", "high", "low", "close", "volume"],
                                "candles": [[_ist_epoch(2023, 10, 5, 9, 15), 50.0, 51.0, 49.0, 50.5, 5]],
                            },
                        )
                    if res_param == "1" and r_to <= date(2023, 10, 5):
                        return httpx.Response(
                            200,
                            json={
                                "s": "ok",
                                "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                                "candles": [[_ist_epoch(2023, 10, 5, 10, 30), 50.0, 51.0, 49.0, 50.5, 5, 100]],
                            },
                        )
                    return httpx.Response(200, json={"s": "no_data", "candles": []})

                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=handle_gap)

            async with client:
                st_gap, rows_gap, n_gap, _ = await fetch_single_contract(
                    client, monthly_gap, underlying, expiry_dt, nse_floor, config
                )
                st_unlisted, rows_unlisted, n_unlisted, _ = await fetch_single_contract(
                    client, monthly_unlisted, underlying, expiry_dt, nse_floor, config
                )
                st_c0, rows_c0, n_c0, _ = await fetch_single_contract(
                    client, monthly_chunk0_empty, underlying, expiry_dt, nse_floor, config
                )
                st_weekly, rows_weekly, n_weekly, _ = await fetch_single_contract(
                    client, weekly_empty, underlying, expiry_dt, nse_floor, config
                )

        assert st_gap == ContractStatus.DONE
        assert len(rows_gap) == 2
        assert rows_gap[0][0] == _ist_epoch(2023, 7, 25, 11, 0)
        assert rows_gap[1][0] == _ist_epoch(2024, 3, 28, 15, 0)
        assert any(r == "1D" for r, _, _ in calls[monthly_gap.contract_symbol])
        assert n_gap == 4  # Chunk0(1m), Chunk1(1m empty), Probe(1D), SpanChunk(1m)

        # Unlisted pre-launch span: Chunk0(1m) + Chunk1(1m empty) + 1D probe(no_data) -> ZERO extra 1m calls!
        assert st_unlisted == ContractStatus.DONE
        assert len(rows_unlisted) == 1
        assert n_unlisted == 3
        assert [r for r, _, _ in calls[monthly_unlisted.contract_symbol]] == ["1", "1", "1D"]

        # Empty Chunk 0 on monthly option still recovers earlier active window via 1D probe.
        assert st_c0 == ContractStatus.DONE
        assert len(rows_c0) == 1
        assert n_c0 == 3
        assert [r for r, _, _ in calls[monthly_chunk0_empty.contract_symbol]] == ["1", "1D", "1"]

        # Empty Chunk 0 on weekly option marks NO_DATA directly without unnecessary 1D call.
        assert st_weekly == ContractStatus.NO_DATA
        assert rows_weekly == []
        assert n_weekly == 1
        assert [r for r, _, _ in calls[weekly_empty.contract_symbol]] == ["1"]
    finally:
        db.close()


@pytest.mark.asyncio
async def test_no_data_invalid_param_and_failed_do_not_block_siblings(tmp_path: Path) -> None:
    # Part 1: Expiry with DONE + NO_DATA + INVALID_PARAM finalizes cleanly and populates missing_log.csv
    config, db, _, _, _, client = _make_runtime(tmp_path)
    try:
        underlying = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.INDEX,
            root_name="NIFTY",
            api_symbol="NSE:NIFTY50-INDEX",
            priority_tier=1,
            source="SEED",
        )
        _, exp1 = _seed_expiry_with_contracts(
            db,
            underlying=underlying,
            expiry_date="2024-03-21",
            contracts=[
                ("NSE:NIFTY2432122000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True),
                ("NSE:NIFTY2432129000CE", InstrumentType.OPT, OptionRight.CE, 29000.0, True),
                ("NSE:NIFTY24321BADCE", InstrumentType.OPT, OptionRight.UNK, -1.0, True),
            ],
        )

        # Part 2: Expiry with sibling transient/corrupt FAILED leaves sibling shard intact & blocks finalize.
        _, exp2 = _seed_expiry_with_contracts(
            db,
            underlying=underlying,
            expiry_date="2024-03-14",
            contracts=[
                ("NSE:NIFTY2431422000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True),
                ("NSE:NIFTY24314NANPE", InstrumentType.OPT, OptionRight.PE, 22000.0, True),
                ("NSE:NIFTY24314503PE", InstrumentType.OPT, OptionRight.PE, 22100.0, True),
            ],
        )

        with respx.mock(assert_all_called=False) as mock:

            def handle(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                sym = qs["symbol"]
                r_from = date.fromisoformat(qs["range_from"])

                if sym == "NSE:NIFTY2432122000CE" and r_from >= date(2023, 12, 14):
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[_ist_epoch(2024, 3, 21, 14, 0), 100.0, 102.0, 99.0, 101.0, 50, 1000]],
                        },
                    )
                if sym == "NSE:NIFTY24321BADCE":
                    return httpx.Response(422, json={"s": "error", "code": -300, "message": "Invalid symbol"})
                if sym == "NSE:NIFTY2431422000CE" and r_from >= date(2023, 12, 7):
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[_ist_epoch(2024, 3, 14, 14, 0), 110.0, 112.0, 109.0, 111.0, 60, 1200]],
                        },
                    )
                if sym == "NSE:NIFTY24314NANPE":
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[_ist_epoch(2024, 3, 14, 14, 0), "nan", 112.0, 109.0, 111.0, 60, 1200]],
                        },
                    )
                if sym == "NSE:NIFTY24314503PE":
                    return httpx.Response(503, json={"s": "error", "code": -503, "message": "Upstream down"})
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=handle)

            async with client:
                stats = await run_download_loop(
                    client, db, config, tiers=[1], ignore_market_hours=True
                )

        assert stats["expiries_finalized"] == 1
        assert stats["expiries_failed"] == 1
        assert stats["contracts_done"] == 2
        assert stats["contracts_no_data"] == 1
        assert stats["contracts_invalid_param"] == 1
        assert stats["contracts_failed"] == 2

        assert exp1.expiry_id is not None and db.get_expiry_by_id(exp1.expiry_id).status == ExpiryStatus.FINALIZED  # type: ignore[union-attr]
        assert exp2.expiry_id is not None and db.get_expiry_by_id(exp2.expiry_id).status == ExpiryStatus.FAILED  # type: ignore[union-attr]

        # Sibling DONE contract in exp2 still has its intact staging shard!
        exp2_done = db.get_contracts_for_expiry(exp2.expiry_id, [ContractStatus.DONE])
        assert len(exp2_done) == 1
        assert shard_path_for_contract(expiry_staging_dir(config.staging_dir, exp2.expiry_id), exp2_done[0]).is_file()

        assert config.missing_log_path.is_file()
        with config.missing_log_path.open("r", encoding="utf-8") as fh:
            logged = list(csv.DictReader(fh))
        logged_statuses = {row["contract_symbol"]: row["status"] for row in logged}
        assert logged_statuses == {
            "NSE:NIFTY2432129000CE": "NO_DATA",
            "NSE:NIFTY24321BADCE": "INVALID_PARAM",
            "NSE:NIFTY24314NANPE": "FAILED",
            "NSE:NIFTY24314503PE": "FAILED",
        }
    finally:
        db.close()


@pytest.mark.asyncio
async def test_missing_staging_shard_partial_reset_and_self_heal(tmp_path: Path) -> None:
    config, db, _, _, _, client = _make_runtime(tmp_path, nse_bse_chunk_days=99)
    try:
        underlying = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.INDEX,
            root_name="NIFTY",
            api_symbol="NSE:NIFTY50-INDEX",
            priority_tier=1,
            source="SEED",
        )
        u, exp = _seed_expiry_with_contracts(
            db,
            underlying=underlying,
            expiry_date="2024-03-28",
            contracts=[
                ("NSE:NIFTY2432822000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True),
                ("NSE:NIFTY2432822000PE", InstrumentType.OPT, OptionRight.PE, 22000.0, True),
            ],
        )
        assert exp.expiry_id is not None
        all_contracts = db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.PENDING])
        c1, c2 = sorted(all_contracts, key=lambda c: c.contract_symbol)

        ts1 = _ist_epoch(2024, 3, 28, 10, 0)
        ts2 = _ist_epoch(2024, 3, 28, 10, 1)
        sdir = expiry_staging_dir(config.staging_dir, exp.expiry_id)
        _, rc1, min1, max1 = write_contract_staging_shard(
            sdir, c1, [(ts1, 100.0, 101.0, 99.0, 100.5, 10, 500, 14.0, 0.5, 0.01, -3.0, 8.0)]
        )
        # Mark BOTH DONE in SQLite, but ONLY c1 has a shard on disk (c2 shard missing!).
        db.update_contract_status(c1.contract_id, ContractStatus.DONE, row_count=rc1, min_ts=min1, max_ts=max1, chunks_fetched=1)  # type: ignore[arg-type]
        db.update_contract_status(c2.contract_id, ContractStatus.DONE, row_count=1, min_ts=ts2, max_ts=ts2, chunks_fetched=1)  # type: ignore[arg-type]

        requested_symbols: list[str] = []

        with respx.mock(assert_all_called=False) as mock:

            def handle(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                requested_symbols.append(qs["symbol"])
                r_from = date.fromisoformat(qs["range_from"])
                if qs.get("resolution") == "1" and r_from >= date(2023, 12, 21):
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi", "iv", "delta", "gamma", "theta", "vega"],
                            "candles": [[ts2, 80.0, 81.0, 79.0, 80.5, 20, 600, 15.0, -0.5, 0.01, -3.0, 8.0]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=handle)

            async with client:
                stats = await run_download_loop(
                    client, db, config, tiers=[1], max_expiries=1, ignore_market_hours=True
                )

        assert stats["expiries_reset"] == 1
        assert stats["expiries_finalized"] == 1
        assert stats["contracts_done"] == 2
        # Only broken contract c2 was re-fetched! Healthy contract c1 reused its staging shard!
        assert set(requested_symbols) == {c2.contract_symbol}
        assert len(requested_symbols) == 3  # Chunk0(1m ok), Chunk1(1m no_data), Probe(1D no_data)

        final_exp = db.get_expiry_by_id(exp.expiry_id)
        assert final_exp is not None and final_exp.status == ExpiryStatus.FINALIZED
        assert final_exp.total_rows == 2
        assert build_expiry_parquet_path(config.data_root, u, "2024-03-28").is_file()
    finally:
        db.close()


@pytest.mark.asyncio
async def test_graceful_shutdown_stop_event_leaves_zero_in_progress(tmp_path: Path) -> None:
    config, db, _, _, _, client = _make_runtime(tmp_path, max_concurrency=1)
    try:
        underlying = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.INDEX,
            root_name="NIFTY",
            api_symbol="NSE:NIFTY50-INDEX",
            priority_tier=1,
            source="SEED",
        )
        _, exp = _seed_expiry_with_contracts(
            db,
            underlying=underlying,
            expiry_date="2024-03-28",
            contracts=[
                ("NSE:NIFTY2432822000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True),
                ("NSE:NIFTY2432822000PE", InstrumentType.OPT, OptionRight.PE, 22000.0, True),
                ("NSE:NIFTY2432822100CE", InstrumentType.OPT, OptionRight.CE, 22100.0, True),
            ],
        )

        stop_event = asyncio.Event()
        seen_contracts: list[str] = []

        with respx.mock(assert_all_called=False) as mock:

            def handle(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                seen_contracts.append(qs["symbol"])
                stop_event.set()
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                        "candles": [[_ist_epoch(2024, 3, 28, 12, 0), 100.0, 101.0, 99.0, 100.0, 10, 100]],
                    },
                )

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=handle)

            async with client:
                stats = await run_download_loop(
                    client,
                    db,
                    config,
                    tiers=[1],
                    ignore_market_hours=True,
                    stop_event=stop_event,
                )

        assert stats["expiries_finalized"] == 0
        assert len(seen_contracts) == 1
        assert exp.expiry_id is not None
        assert db.get_expiry_by_id(exp.expiry_id).status == ExpiryStatus.PENDING  # type: ignore[union-attr]
        assert db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.IN_PROGRESS]) == []
        pending_left = db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.PENDING])
        assert len(pending_left) == 3  # Interrupted mid-contract stopped cleanly and left PENDING.
        assert db.get_daily_requests("2024-04-02") == 1
    finally:
        db.close()


@pytest.mark.asyncio
async def test_runtime_guards_blackout_pause_disk_quota_and_auth_fatal(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # 1. Market-hours blackout (Tue 11:00 IST, market_pause_enabled=True) stops before any API call.
    blackout_dt = datetime(2024, 4, 2, 11, 0, 0, tzinfo=_IST)
    cfg1, db1, _, _, _, cli1 = _make_runtime(
        tmp_path / "case_blackout", start_ist=blackout_dt, market_pause_enabled=True
    )
    try:
        u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _seed_expiry_with_contracts(
            db1, underlying=u, expiry_date="2024-03-28",
            contracts=[("NSE:NIFTY2432822000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True)],
        )
        with respx.mock(assert_all_called=False) as mock:
            route = mock.get(URL_EXPIRED_CANDLES).mock(return_value=httpx.Response(500))
            async with cli1:
                stats1 = await run_download_loop(cli1, db1, cfg1, ignore_market_hours=False)
            assert route.call_count == 0
            assert stats1["stopped_blackout"] == 1
    finally:
        db1.close()

    # 2. Manual PAUSE file raises PipelinePausedError cleanly.
    cfg2, db2, _, _, lim2, cli2 = _make_runtime(tmp_path / "case_pause")
    try:
        lim2.write_pause_file("Budget Day special session")
        async with cli2:
            with pytest.raises(PipelinePausedError, match="Budget Day special session"):
                await run_download_loop(cli2, db2, cfg2, ignore_market_hours=True)
    finally:
        db2.close()

    # 3. Low free disk space writes PAUSE, logs CRITICAL, and raises DiskSpaceLowError.
    cfg3, db3, _, _, lim3, cli3 = _make_runtime(
        tmp_path / "case_disk", disk_usage_fn=_fake_disk_low
    )
    try:
        with caplog.at_level(logging.CRITICAL):
            async with cli3:
                with pytest.raises(DiskSpaceLowError, match="Low free disk space"):
                    await run_download_loop(cli3, db3, cfg3, ignore_market_hours=True)
        assert lim3.pause_file_reason() is not None
        assert "Low free disk space" in lim3.pause_file_reason()  # type: ignore[operator]
    finally:
        db3.close()

    # 4. DailyQuotaExhaustedError propagates cleanly.
    cfg4, db4, _, _, _, cli4 = _make_runtime(tmp_path / "case_quota", rate_limit_per_day=1)
    try:
        u4 = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _seed_expiry_with_contracts(
            db4, underlying=u4, expiry_date="2024-03-28",
            contracts=[("NSE:NIFTY2432822000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True)],
        )
        db4.increment_daily_requests("2024-04-02", delta=1)
        # Re-seed limiter with persisted quota already exhausted.
        cli4._limiter._daily_count = 1
        with respx.mock(assert_all_called=False) as mock:
            mock.get(URL_EXPIRED_CANDLES).mock(return_value=httpx.Response(200, json={"s": "no_data"}))
            async with cli4:
                with pytest.raises(DailyQuotaExhaustedError, match="Daily API request quota exhausted"):
                    await run_download_loop(cli4, db4, cfg4, ignore_market_hours=True)
    finally:
        db4.close()

    # 5. AuthFatalError writes PAUSE, clears IN_PROGRESS contracts, and propagates without retrying TOTP.
    cfg5, db5, _, _, lim5, cli5 = _make_runtime(tmp_path / "case_auth")
    try:
        u5 = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, exp5 = _seed_expiry_with_contracts(
            db5, underlying=u5, expiry_date="2024-03-28",
            contracts=[("NSE:NIFTY2432822000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True)],
        )
        with respx.mock(assert_all_called=False) as mock:
            mock.get(URL_EXPIRED_CANDLES).mock(return_value=httpx.Response(401, json={"s": "error", "code": -16}))
            otp_route = mock.post(URL_SEND_LOGIN_OTP).mock(
                return_value=httpx.Response(400, json={"s": "error", "code": -99, "message": "Invalid OTP"})
            )
            async with cli5:
                with pytest.raises(AuthFatalError):
                    await run_download_loop(cli5, db5, cfg5, ignore_market_hours=True)
            assert otp_route.call_count == 1  # Strict 1-attempt anti-lockout cap!

        assert lim5.pause_file_reason() is not None
        assert "FATAL AUTH ERROR" in lim5.pause_file_reason()  # type: ignore[operator]
        assert exp5.expiry_id is not None
        assert db5.get_contracts_for_expiry(exp5.expiry_id, [ContractStatus.IN_PROGRESS]) == []
        assert len(db5.get_contracts_for_expiry(exp5.expiry_id, [ContractStatus.PENDING])) == 1
        assert db5.get_expiry_by_id(exp5.expiry_id).status == ExpiryStatus.PENDING  # type: ignore[union-attr]
    finally:
        db5.close()


@pytest.mark.asyncio
async def test_canary_wakeup_probe_and_idle_guard_loops(tmp_path: Path) -> None:
    # Part 1: Direct canary_wakeup_probe returns False on -429 and True on success.
    _, db_p, _, _, lim_p, cli_p = _make_runtime(
        tmp_path / "canary_direct",
        rate_limit_per_day=10,
        max_retries=0,
    )
    try:
        with respx.mock(assert_all_called=False) as mock:
            mock.get(URL_EXPIRY_DATES).mock(
                side_effect=[
                    httpx.Response(429, json={"s": "error", "code": -429, "message": "Still cooling"}),
                    httpx.Response(200, json={"s": "no_data", "data": {"expiry_dates": {"futures": [], "options": []}}}),
                ]
            )
            async with cli_p:
                assert await canary_wakeup_probe(cli_p) is False
                lim_p._cooldown_until = None
                assert await canary_wakeup_probe(cli_p) is True
    finally:
        db_p.close()

    # Part 2: DailyQuotaExhaustedError with idle_on_guards=True sleeps to IST midnight + canary backoff.
    cfg_daemon, db, clock, _, lim_d, cli_d = _make_runtime(
        tmp_path / "canary_daemon",
        start_ist=datetime(2024, 4, 2, 23, 50, 0, tzinfo=_IST),
        rate_limit_per_day=10,
        max_retries=0,
    )
    try:
        u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, exp = _seed_expiry_with_contracts(
            db, underlying=u, expiry_date="2024-03-28",
            contracts=[("NSE:NIFTY2432822000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True)],
        )
        # Pre-saturate 2024-04-02 quota so first acquire raises DailyQuotaExhaustedError,
        # then rollover to 2024-04-03 resets daily_count to 0 out of 10.
        db.increment_daily_requests("2024-04-02", delta=10)
        lim_d._daily_count = 10

        canary_calls = 0
        with respx.mock(assert_all_called=False) as mock:

            def handle_canary(request: httpx.Request) -> httpx.Response:
                nonlocal canary_calls
                canary_calls += 1
                if canary_calls == 1:
                    return httpx.Response(429, json={"s": "error", "code": -429, "message": "Still cooling"})
                return httpx.Response(200, json={"s": "no_data", "data": {"expiry_dates": {"futures": [], "options": []}}})

            def handle_daemon_candles(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                r_from = date.fromisoformat(qs["range_from"])
                if qs.get("resolution") == "1" and r_from >= date(2023, 12, 21):
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[_ist_epoch(2024, 3, 28, 12, 0), 100.0, 101.0, 99.0, 100.5, 10, 500]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRY_DATES).mock(side_effect=handle_canary)
            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=handle_daemon_candles)

            async with cli_d:
                stats = await run_download_loop(
                    cli_d,
                    db,
                    cfg_daemon,
                    tiers=[1],
                    max_expiries=1,
                    ignore_market_hours=True,
                    idle_on_guards=True,
                    sleep_fn=clock.sleep,
                )

        assert canary_calls == 2  # Hit -429 (slept 1800s), then succeeded!
        assert stats["expiries_finalized"] == 1
        assert exp.expiry_id is not None and db.get_expiry_by_id(exp.expiry_id).status == ExpiryStatus.FINALIZED  # type: ignore[union-attr]
        assert sum(clock.sleeps) >= 1800.0 + 600.0  # 10m to 00:05 IST + 30m after -429
    finally:
        db.close()

    # Part 3: AuthFatalError with idle_on_guards=True writes PAUSE and idles in 60s steps until unpaused.
    cfg_a, db_a, clock_a, _, lim_a, cli_a = _make_runtime(tmp_path / "idle_auth")
    try:
        u_a = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _seed_expiry_with_contracts(
            db_a, underlying=u_a, expiry_date="2024-03-28",
            contracts=[("NSE:NIFTY2432822000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True)],
        )
        stop_a = asyncio.Event()
        idle_ticks = 0

        async def idle_sleep_and_stop(sec: float) -> None:
            nonlocal idle_ticks
            await clock_a.sleep(sec)
            idle_ticks += 1
            if idle_ticks >= 3:
                stop_a.set()

        with respx.mock(assert_all_called=False) as mock:
            mock.get(URL_EXPIRED_CANDLES).mock(return_value=httpx.Response(401, json={"s": "error", "code": -16}))
            mock.post(URL_SEND_LOGIN_OTP).mock(return_value=httpx.Response(400, json={"s": "error", "code": -99}))
            async with cli_a:
                stats_a = await run_download_loop(
                    cli_a,
                    db_a,
                    cfg_a,
                    tiers=[1],
                    ignore_market_hours=True,
                    stop_event=stop_a,
                    idle_on_guards=True,
                    sleep_fn=idle_sleep_and_stop,
                )

        assert lim_a.pause_file_reason() is not None
        assert idle_ticks >= 3
        assert stats_a["expiries_finalized"] == 0
    finally:
        db_a.close()


def test_deterministic_strike_interleaving_mixes_and_resumes_cleanly() -> None:
    contracts: list[ContractRecord] = []
    # 80 deep-OTM/ITM "empty" strikes at front + 120 "data" strikes after (sorted strike order)
    for idx in range(200):
        strike = 18000.0 + idx * 50.0
        contracts.append(
            ContractRecord(
                contract_id=idx + 1,
                expiry_id=42,
                contract_symbol=f"NSE:NIFTY26D08{int(strike)}CE",
                instrument_type=InstrumentType.OPT,
                right=OptionRight.CE,
                strike=strike,
                supports_greeks=True,
            )
        )

    empty_syms = {c.contract_symbol for c in contracts[:80]}
    ordered = _order_contracts_interleaved(42, contracts)

    assert len(ordered) == 200
    assert {c.contract_symbol for c in ordered} == {c.contract_symbol for c in contracts}
    # Must no longer match sorted strike order
    assert [c.contract_symbol for c in ordered] != [c.contract_symbol for c in contracts]

    # Every 50-contract quartile must contain a balanced mix of empty & data contracts
    for q in range(4):
        bucket = ordered[q * 50 : (q + 1) * 50]
        empty_in_q = sum(1 for c in bucket if c.contract_symbol in empty_syms)
        data_in_q = len(bucket) - empty_in_q
        assert 10 <= empty_in_q <= 35
        assert 15 <= data_in_q <= 40

    # Full resumability: any uncompleted suffix preserves exact relative order across restarts
    remaining_subset = list(reversed(ordered[75:]))
    resumed_order = _order_contracts_interleaved(42, remaining_subset)
    assert [c.contract_symbol for c in resumed_order] == [c.contract_symbol for c in ordered[75:]]


def test_rolling_ewma_eta_estimator_warmup_steady_and_regime_shift() -> None:
    est = RollingContractEtaEstimator(start_mono=1000.0)
    assert format_eta_duration(45.0) == "45s"
    assert format_eta_duration(90.0) == "1.5m"
    assert format_eta_duration(5400.0) == "1.5h"

    # Warmup: < 10 completions OR < 30s elapsed -> "calc"
    for i in range(9):
        est.record_completion(1000.0 + i * 5.0)  # up to 1040s (>30s), only 9 completions
    assert est.update_and_estimate(1041.0, remaining_contracts=500) == (None, "calc")

    est_early = RollingContractEtaEstimator(start_mono=2000.0)
    for i in range(12):
        est_early.record_completion(2001.0 + i)  # 12 completions by 2012s (<30s)
    assert est_early.update_and_estimate(2020.0, remaining_contracts=500) == (None, "calc")

    # Steady 0.50 contracts/s -> smoothly counting down ETA
    est_steady = RollingContractEtaEstimator(start_mono=0.0)
    etas: list[float] = []
    for tick in range(1, 200):
        # 1 completion every 2 seconds => 0.50 c/s
        if tick % 2 == 0:
            est_steady.record_completion(float(tick))
        if tick in (60, 90, 120, 150, 180):
            eta_s, eta_lbl = est_steady.update_and_estimate(float(tick), remaining_contracts=200 - (tick // 2))
            assert eta_s is not None
            assert eta_lbl.endswith(("s", "m"))
            etas.append(eta_s)
    assert etas == sorted(etas, reverse=True)
    assert all(etas[i] < etas[i - 1] for i in range(1, len(etas)))

    # Regime shift: fast 3.0 c/s burst during 0..10s, then steady 0.2 c/s from 15..320s
    est_shift = RollingContractEtaEstimator(start_mono=0.0)
    completed = 0
    for i in range(30):
        est_shift.record_completion(0.3 * (i + 1))
        completed += 1
    eta_by_tick: dict[int, float] = {}
    for t in range(15, 325, 5):
        est_shift.record_completion(float(t))
        completed += 1
        if t in (60, 120, 180, 260, 300, 320):
            eta_val, _ = est_shift.update_and_estimate(float(t), remaining_contracts=max(10, 500 - completed))
            assert eta_val is not None
            eta_by_tick[t] = eta_val
    eta_260 = eta_by_tick[260]
    eta_300 = eta_by_tick[300]
    eta_320 = eta_by_tick[320]
    # By 260s+ the early 10s burst left both window & EWMA -> tracks ~0.20 c/s (~1440-2000s) and counts down
    assert 1500.0 <= eta_320 <= 2300.0
    assert eta_320 < eta_300 < eta_260
    assert est_shift.update_and_estimate(320.0, remaining_contracts=10, phase="finalizing") == (0.0, "finalizing")
    assert est_shift.update_and_estimate(320.0, remaining_contracts=0, phase="download") == (0.0, "0s")


@pytest.mark.asyncio
async def test_progress_heartbeat_human_readable_contract_format(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import re

    config = AppConfig(
        fyers_client_id="XY12345",
        fyers_app_id="APP1234567-100",
        fyers_secret_key="SUPERSECRET999",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="1234",
        fyers_totp_key=_TEST_TOTP_KEY,
        data_root=tmp_path / "data",
        max_concurrency=1,
        rate_limit_per_sec=8,
        rate_limit_per_min=460,
        market_pause_enabled=False,
        progress_log_interval_sec=1,
        use_http2=False,
    )
    config.ensure_directories()
    db = StateDB(config.db_path)
    db.init_schema()
    try:
        underlying = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.INDEX,
            root_name="NIFTY",
            api_symbol="NSE:NIFTY50-INDEX",
            priority_tier=1,
            source="SEED",
        )
        contracts_spec = [
            ("NSE:NIFTY26D0822000CE", InstrumentType.OPT, OptionRight.CE, 22000.0, True),
            ("NSE:NIFTY26D0822100CE", InstrumentType.OPT, OptionRight.CE, 22100.0, True),
            ("NSE:NIFTY26D0822200CE", InstrumentType.OPT, OptionRight.CE, 22200.0, True),
            ("NSE:NIFTY26D0822300CE", InstrumentType.OPT, OptionRight.CE, 22300.0, True),
            ("NSE:NIFTY26D0822400CE", InstrumentType.OPT, OptionRight.CE, 22400.0, True),
        ]
        u, exp = _seed_expiry_with_contracts(
            db,
            underlying=underlying,
            expiry_date="2026-12-08",
            contracts=contracts_spec,
        )
        assert exp.expiry_id is not None
        seeded = db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.PENDING])
        sdir = expiry_staging_dir(config.staging_dir, exp.expiry_id)
        ts = _ist_epoch(2026, 12, 8, 10, 0)
        # Seed 2 pre-DONE + 1 pre-NO_DATA so [PROGRESS] exercises non-zero data/empty counters
        for idx in range(2):
            c_rec = seeded[idx]
            _, rc, mn, mx = write_contract_staging_shard(
                sdir, c_rec, [(ts + idx, 100.0, 101.0, 99.0, 100.5, 10, 500, 14.0, 0.5, 0.01, -3.0, 8.0)]
            )
            db.update_contract_status(c_rec.contract_id, ContractStatus.DONE, row_count=rc, min_ts=mn, max_ts=mx, chunks_fetched=1)  # type: ignore[arg-type]
        db.update_contract_status(seeded[2].contract_id, ContractStatus.NO_DATA, chunks_fetched=1)  # type: ignore[arg-type]

        auth = AuthManager(config, config.token_cache_path)
        auth.set_manual_token("valid-tok")
        limiter = ThreeTierRateLimiter(config, db, disk_usage_fn=_fake_disk_ok)
        client = FyersDataClient(config, auth, limiter)
        stop_event = asyncio.Event()

        with respx.mock(assert_all_called=False) as mock:
            async def slow_handler(_req: httpx.Request) -> httpx.Response:
                await asyncio.sleep(0.75)
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=slow_handler)
            caplog.clear()
            with caplog.at_level(logging.INFO):
                async with client:
                    status = await process_expiry(client, db, config, u, exp, stop_event)

        assert status == ExpiryStatus.FINALIZED
        progress_lines = [r.message for r in caplog.records if "[PROGRESS]" in r.message]
        assert progress_lines
        pattern = re.compile(r"contracts=4/5\(80\.0% data=2 empty=2 fail=0\)")
        assert any(pattern.search(line) and "eta_exp=calc" in line for line in progress_lines)
    finally:
        db.close()


@pytest.mark.asyncio
async def test_adaptive_date_chunk_splitting_and_lossless_merge(tmp_path: Path) -> None:
    config, db, _, _, _, client = _make_runtime(tmp_path, nse_bse_chunk_days=99, max_retries=5)
    try:
        underlying = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.INDEX,
            root_name="NIFTY",
            api_symbol="NSE:NIFTY50-INDEX",
            priority_tier=1,
            source="SEED",
        )
        contract = ContractRecord(
            expiry_id=1,
            contract_symbol="NSE:NIFTY26NOV26000CE",
            instrument_type=InstrumentType.OPT,
            right=OptionRight.CE,
            strike=26000.0,
            supports_greeks=True,
        )
        exp_dt = date(2026, 11, 23)
        floor_dt = date(2026, 8, 17)  # Exact 99-day chunk: 2026-08-17..2026-11-23

        recorded_calls: list[tuple[date, date, int]] = []
        attempt_counts: dict[tuple[date, date], int] = {}

        # Case A: 99d times out cleanly -> splits into [2026-10-06..2026-11-23] (49d) & [2026-08-17..2026-10-05] (50d)
        # 50d older half ALSO times out -> splits to 25d halves, one empty (pre-listing NO_DATA) and one active;
        # verify BOTH halves fetched, boundary days present, sorted & deduplicated!
        with respx.mock(assert_all_called=False) as mock:

            def handle_split(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                if qs.get("resolution") == "1D":
                    return httpx.Response(200, json={"s": "no_data", "candles": []})
                r_from = date.fromisoformat(qs["range_from"])
                r_to = date.fromisoformat(qs["range_to"])
                span = (r_to - r_from).days + 1
                key = (r_from, r_to)
                attempt_counts[key] = attempt_counts.get(key, 0) + 1
                recorded_calls.append((r_from, r_to, span))

                if span >= 45:
                    raise httpx.ReadTimeout("simulated heavy payload timeout")

                # Older split sub-chunks: make earliest <= 2026-09-10 pre-listing NO_DATA
                if r_to <= date(2026, 9, 10):
                    return httpx.Response(200, json={"s": "no_data", "candles": []})

                # Return exact boundary bars on first & last calendar day of every active slice
                candles = [
                    [_ist_epoch(r_from.year, r_from.month, r_from.day, 9, 15), 10.0, 11.0, 9.0, 10.5, 50, 100, 15.0, 0.4, 0.01, -2.0, 5.0],
                    [_ist_epoch(r_to.year, r_to.month, r_to.day, 15, 29), 12.0, 13.0, 11.0, 12.5, 60, 110, 15.0, 0.4, 0.01, -2.0, 5.0],
                ]
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi", "iv", "delta", "gamma", "theta", "vega"],
                        "candles": candles,
                    },
                )

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=handle_split)
            async with client:
                st, rows, calls_cnt, err = await fetch_single_contract(
                    client, contract, underlying, exp_dt, floor_dt, config
                )

        assert st == ContractStatus.DONE
        assert err is None
        assert calls_cnt == len(attempt_counts) == 7
        assert len(recorded_calls) == sum(attempt_counts.values()) == 10
        # Fast-fail timeout retry cap on splittable > 7d chunks: 1 retry = 2 total attempts on 99d and 49d/50d
        assert attempt_counts[(date(2026, 8, 17), date(2026, 11, 23))] == 2
        assert attempt_counts[(date(2026, 10, 6), date(2026, 11, 23))] == 2
        assert attempt_counts[(date(2026, 8, 17), date(2026, 10, 5))] == 2
        # Verify upstream breaker stayed CLOSED with 0 strikes (heavy chunk timeouts >= 14d never trip breaker)
        assert client._consecutive_upstream_failures == 0
        # Verify chronological strictly increasing timestamps & zero duplicates across split boundaries
        ts_list = [r[0] for r in rows]
        assert ts_list == sorted(set(ts_list))
        assert _ist_date_from_epoch_helper(ts_list[-1]) == date(2026, 11, 23)
        assert any(_ist_date_from_epoch_helper(t) == date(2026, 10, 6) for t in ts_list)

        # Case B: Floor test (<= 7d does NOT split further and uses full max_retries=5 = 6 attempts)
        config2, db2, _, _, _, client2 = _make_runtime(tmp_path / "floor7", max_retries=5)
        try:
            floor7_calls = 0
            with respx.mock(assert_all_called=False) as mock2:
                def handle_floor7(request: httpx.Request) -> httpx.Response:
                    nonlocal floor7_calls
                    floor7_calls += 1
                    qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                    r_from = date.fromisoformat(qs["range_from"])
                    r_to = date.fromisoformat(qs["range_to"])
                    if (r_to - r_from).days + 1 <= 7 and floor7_calls < 14:
                        raise httpx.ReadTimeout("timeout at 7d")
                    return httpx.Response(200, json={"s": "no_data", "candles": []})

                mock2.get(URL_EXPIRED_CANDLES).mock(side_effect=handle_floor7)
                # Direct 7d expiry -> 0 splits, exhausts all 6 attempts on the 7d chunk cleanly
                async with client2:
                    st2, _, _, _ = await fetch_single_contract(
                        client2,
                        contract,
                        underlying,
                        date(2026, 11, 23),
                        date(2026, 11, 17),  # exact 7 days
                        config2,
                    )
            assert st2 == ContractStatus.FAILED
            assert floor7_calls == 6
            assert client2._consecutive_upstream_failures == 1
        finally:
            db2.close()

        # Case C: Verify NO split on PERMANENT_INVALID or RATE_LIMITED
        config3, db3, _, _, lim3, client3 = _make_runtime(tmp_path / "nosplit", max_retries=0)
        try:
            with respx.mock(assert_all_called=False) as mock3:
                bad_route = mock3.get(URL_EXPIRED_CANDLES).mock(
                    return_value=httpx.Response(422, json={"s": "error", "code": -300, "message": "Bad sym"})
                )
                async with client3:
                    st3, _, c3, _ = await fetch_single_contract(
                        client3, contract, underlying, exp_dt, floor_dt, config3
                    )
                assert st3 == ContractStatus.INVALID_PARAM
                assert c3 == 1
                assert bad_route.call_count == 1
        finally:
            db3.close()
    finally:
        db.close()


def _ist_date_from_epoch_helper(ts: int) -> date:
    return datetime.fromtimestamp(ts, tz=_IST).date()


@pytest.mark.asyncio
async def test_upstream_window_yield_resets_contract_to_pending_without_failed(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg, db, clock, _, lim, client = _make_runtime(
        tmp_path,
        start_ist=datetime(2026, 12, 23, 8, 50, 1, tzinfo=_IST),
        market_pause_enabled=True,
    )
    try:
        underlying = UnderlyingRecord(
            exchange=Exchange.NSE,
            asset_class=AssetClass.INDEX,
            root_name="NIFTY",
            api_symbol="NSE:NIFTY50-INDEX",
            priority_tier=1,
            source="SEED",
        )
        _, exp = _seed_expiry_with_contracts(
            db,
            underlying=underlying,
            expiry_date="2026-11-23",
            contracts=[("NSE:NIFTY26NOV26000CE", InstrumentType.OPT, OptionRight.CE, 26000.0, True)],
        )
        assert exp.expiry_id is not None

        # Simulate market_pause_enabled=False initially? Start before blackout (08:49:50) -> fail into OPEN,
        # advance clock into 08:50:05 blackout inside [UPSTREAM_WAIT] -> must yield cleanly to [BLACKOUT]!
        clock._now_ts = datetime(2026, 12, 23, 8, 49, 55, tzinfo=_IST).timestamp()
        client._breaker_state = "OPEN"
        client._breaker_cooldown_until = clock.monotonic() + 300.0
        client._consecutive_upstream_failures = 3

        stop_ev = asyncio.Event()

        async def _blackout_sleep(sec: float) -> None:
            await clock.sleep(sec)
            if lim.is_market_blackout_now():
                stop_ev.set()

        caplog.clear()
        with caplog.at_level(logging.INFO):
            stats = await run_download_loop(
                client,
                db,
                cfg,
                tiers=[1],
                ignore_market_hours=False,
                stop_event=stop_ev,
                idle_on_guards=True,
                sleep_fn=_blackout_sleep,
            )

        assert stats["contracts_failed"] == 0
        assert db.get_expiry_by_id(exp.expiry_id).status == ExpiryStatus.PENDING  # type: ignore[union-attr]
        assert len(db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.PENDING])) == 1
        assert len(db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.FAILED])) == 0
    finally:
        await client.aclose()
        db.close()


@pytest.mark.asyncio
async def test_nse_45d_default_streaming_and_part_cleanup(tmp_path: Path) -> None:
    cfg, db, _, _, _, client = _make_runtime(tmp_path)
    try:
        assert cfg.nse_bse_chunk_days == 45
        u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        c = ContractRecord(
            expiry_id=1,
            contract_symbol="NSE:NIFTY25DEC22000PE",
            instrument_type=InstrumentType.OPT,
            right=OptionRight.PE,
            strike=22000.0,
            supports_greeks=True,
        )
        sdir = expiry_staging_dir(cfg.staging_dir, 1)
        exp_dt = date(2025, 12, 30)
        floor_dt = date(2025, 10, 1)
        requested_spans: list[int] = []

        with respx.mock(assert_all_called=False) as mock:
            def _handle_45d(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                if qs.get("resolution") == "1D":
                    return httpx.Response(200, json={"s": "no_data", "candles": []})
                r_from = date.fromisoformat(qs["range_from"])
                r_to = date.fromisoformat(qs["range_to"])
                requested_spans.append((r_to - r_from).days + 1)
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                        "candles": [
                            [_ist_epoch(r_from.year, r_from.month, r_from.day, 9, 15), 100.0, 101.0, 99.0, 100.5, 10, 200],
                            [_ist_epoch(r_to.year, r_to.month, r_to.day, 15, 29), 102.0, 103.0, 101.0, 102.5, 20, 300],
                        ],
                    },
                )

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_handle_45d)
            async with client:
                st, rc, mn, mx, calls_used, err = await fetch_and_stage_contract(
                    client, c, u, exp_dt, floor_dt, cfg, sdir
                )
        assert st == ContractStatus.DONE and err is None
        assert requested_spans[0] == 45  # 45-day NSE chunk default
        assert calls_used == 3
        assert rc == 6
        assert mn is not None and mx is not None
        assert shard_path_for_contract(sdir, c).is_file()
        assert not list(sdir.glob("*.tmp"))
    finally:
        db.close()


@pytest.mark.asyncio
async def test_memory_backpressure_throttles_concurrency_without_deadlock(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg, db, clock, _, _, client = _make_runtime(tmp_path, max_concurrency=4)
    try:
        u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, exp = _seed_expiry_with_contracts(
            db,
            underlying=u,
            expiry_date="2026-11-23",
            contracts=[
                (f"NSE:NIFTY26NOV{25000 + i * 100}CE", InstrumentType.OPT, OptionRight.CE, float(25000 + i * 100), True)
                for i in range(4)
            ],
        )
        in_flight = 0
        max_observed_concurrent = 0
        assert exp.expiry_id is not None

        def _fake_mem() -> tuple[float, float, float]:
            # Simulate elevated 215/300 MiB pressure while >=1 worker has a contract IN_PROGRESS
            if db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.IN_PROGRESS]):
                return 215.0, 300.0, 20.0
            return 85.0, 300.0, 20.0

        monkeypatch.setattr(downloader_mod, "get_container_memory_breakdown_mb", _fake_mem)
        monkeypatch.setattr(downloader_mod, "trim_glibc_heap", lambda: True)

        ts = _ist_epoch(2026, 11, 23, 15, 0)
        with respx.mock(assert_all_called=False) as mock:
            async def _handler(request: httpx.Request) -> httpx.Response:
                nonlocal in_flight, max_observed_concurrent
                in_flight += 1
                max_observed_concurrent = max(max_observed_concurrent, in_flight)
                await asyncio.sleep(0)
                in_flight -= 1
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                r_to = date.fromisoformat(qs["range_to"])
                if qs.get("resolution") == "1" and r_to == date(2026, 11, 23):
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[ts, 10.0, 11.0, 9.0, 10.5, 50, 100]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler)
            caplog.clear()
            with caplog.at_level(logging.WARNING):
                async with client:
                    status = await process_expiry(
                        client, db, cfg, u, exp, asyncio.Event(), sleep_fn=clock.sleep
                    )

        assert status == ExpiryStatus.FINALIZED
        assert max_observed_concurrent <= 1  # backpressure serialized pickup without deadlock
        assert any("[MEM_PRESSURE]" in r.message for r in caplog.records)
    finally:
        db.close()


@pytest.mark.asyncio
async def test_mid_expiry_blackout_pauses_preserving_done_shards(tmp_path: Path) -> None:
    start_dt = datetime(2026, 12, 23, 8, 45, 0, tzinfo=_IST)
    cfg, db, clock, _, _, client = _make_runtime(
        tmp_path, start_ist=start_dt, max_concurrency=1, market_pause_enabled=True
    )
    try:
        u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, exp = _seed_expiry_with_contracts(
            db,
            underlying=u,
            expiry_date="2026-12-22",
            contracts=[
                (f"NSE:NIFTY26D22{25000 + i * 100}CE", InstrumentType.OPT, OptionRight.CE, float(25000 + i * 100), True)
                for i in range(4)
            ],
        )
        assert exp.expiry_id is not None
        ts = _ist_epoch(2026, 12, 22, 15, 0)
        done_first = 0
        with respx.mock(assert_all_called=False) as mock:
            def _handler(request: httpx.Request) -> httpx.Response:
                nonlocal done_first
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                r_to = date.fromisoformat(qs["range_to"])
                if qs.get("resolution") == "1" and r_to == date(2026, 12, 22):
                    done_first += 1
                    if done_first >= 2:
                        # Advance wall clock past 08:50 IST mid-way through Contract #2!
                        clock._now_ts = datetime(2026, 12, 23, 8, 50, 2, tzinfo=_IST).timestamp()
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[ts, 50.0, 51.0, 49.0, 50.5, 25, 100]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler)
            async with client:
                status = await process_expiry(
                    client, db, cfg, u, exp, asyncio.Event(), ignore_market_hours=False, sleep_fn=clock.sleep
                )

        assert status == ExpiryStatus.PENDING
        assert done_first == 2
        assert len(db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.DONE])) == 1
        assert len(db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.PENDING])) == 3
        assert len(db.get_contracts_for_expiry(exp.expiry_id, [ContractStatus.FAILED])) == 0
    finally:
        db.close()


@pytest.mark.asyncio
async def test_downloader_plan_wait_recovers_and_exhaustion_leaves_zero_failed(tmp_path: Path) -> None:
    from src.http_client import PRIME_PROBE_DATE, PRIME_PROBE_SYMBOL

    # Case A: Concurrent workers hit Standard plan fallback -> recover cleanly -> FINALIZED with 0 FAILED
    cfg, db, clock, _, lim, _ = _make_runtime(
        tmp_path / "dl_rec",
        start_ist=datetime(2026, 12, 24, 2, 41, 0, tzinfo=_IST),
        max_concurrency=4,
    )
    try:
        u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, exp = _seed_expiry_with_contracts(
            db,
            underlying=u,
            expiry_date="2026-12-22",
            contracts=[
                (f"NSE:NIFTY26D22{25000 + i * 100}CE", InstrumentType.OPT, OptionRight.CE, float(25000 + i * 100), True)
                for i in range(4)
            ],
        )
        assert exp.expiry_id is not None
        ts = _ist_epoch(2026, 12, 22, 14, 0)
        client = FyersDataClient(
            cfg,
            AuthManager(cfg, cfg.token_cache_path, now_fn=clock.wall_time, sleep_fn=clock.sleep),
            lim,
            sleep_fn=clock.sleep,
            ignore_market_hours=True,
            plan_backoff_tiers_sec=(600.0, 1200.0),
        )
        client._auth.set_manual_token("TOK_REC")

        saw_probe = 0
        prime_restored = False
        with respx.mock(assert_all_called=False) as mock:
            def _dl_handler(req: httpx.Request) -> httpx.Response:
                nonlocal saw_probe, prime_restored
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(req.url)).query).items()}
                if qs.get("symbol") == PRIME_PROBE_SYMBOL:
                    saw_probe += 1
                    assert qs["range_from"] == PRIME_PROBE_DATE
                    prime_restored = True
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume"],
                            "candles": [[1703735100, 21700.0, 21710.0, 21695.0, 21705.0, 500]],
                        },
                    )
                if not prime_restored:
                    return httpx.Response(
                        400,
                        json={"s": "error", "code": -360, "message": "Standard plan limit of 50 requests/minute."},
                    )
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi", "iv", "delta", "gamma", "theta", "vega"],
                        "candles": [[ts, 50.0, 51.0, 49.0, 50.5, 25, 100, 15.0, 0.4, 0.01, -2.0, 5.0]],
                    },
                )

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_dl_handler)
            async with client:
                stats = await run_download_loop(
                    client, db, cfg, tiers=[1], ignore_market_hours=True, sleep_fn=clock.sleep
                )

        assert stats["expiries_finalized"] == 1
        assert stats["contracts_done"] == 4
        assert stats["contracts_failed"] == 0
        assert saw_probe == 1
        assert lim.daily_rate_limit_hits == 1
    finally:
        db.close()

    # Case B: Exhaustion leaves interrupted contracts cleanly PENDING (never FAILED) and enters [PAUSED]
    cfg2, db2, clock2, auth2, lim2, _ = _make_runtime(
        tmp_path / "dl_ex",
        start_ist=datetime(2026, 12, 24, 18, 0, 0, tzinfo=_IST),
        max_concurrency=2,
    )
    try:
        u2 = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, exp2 = _seed_expiry_with_contracts(
            db2,
            underlying=u2,
            expiry_date="2026-12-22",
            contracts=[
                ("NSE:NIFTY26D2225000CE", InstrumentType.OPT, OptionRight.CE, 25000.0, True),
                ("NSE:NIFTY26D2225100CE", InstrumentType.OPT, OptionRight.CE, 25100.0, True),
            ],
        )
        assert exp2.expiry_id is not None
        client2 = FyersDataClient(
            cfg2, auth2, lim2, sleep_fn=clock2.sleep, ignore_market_hours=True
        )
        stop_ev = asyncio.Event()

        async def _stop_on_pause_sleep(sec: float) -> None:
            await clock2.sleep(sec)
            if lim2.pause_file_reason() is not None:
                stop_ev.set()

        with respx.mock(assert_all_called=False) as mock2:
            mock2.get(URL_EXPIRED_CANDLES).mock(
                return_value=httpx.Response(
                    400,
                    json={"s": "error", "code": -360, "message": "Standard plan limit of 50 requests/minute. Upgrade to FYERS Prime."},
                )
            )
            async with client2:
                stats2 = await run_download_loop(
                    client2,
                    db2,
                    cfg2,
                    tiers=[1],
                    ignore_market_hours=True,
                    stop_event=stop_ev,
                    idle_on_guards=True,
                    sleep_fn=_stop_on_pause_sleep,
                )

        assert stats2["contracts_failed"] == 0
        assert lim2.pause_file_reason() is not None
        assert len(db2.get_contracts_for_expiry(exp2.expiry_id, [ContractStatus.FAILED])) == 0
        assert len(db2.get_contracts_for_expiry(exp2.expiry_id, [ContractStatus.PENDING])) == 2
    finally:
        db2.close()


@pytest.mark.asyncio
async def test_downloader_ignores_clean_active_file_cache_but_throttles_real_pressure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import src.config as config_mod

    mib = 1024 * 1024
    cg_dir = tmp_path / "cgroup"
    cg_dir.mkdir(parents=True, exist_ok=True)
    v2_cur = cg_dir / "memory.current"
    v2_max = cg_dir / "memory.max"
    v2_stat = cg_dir / "memory.stat"
    monkeypatch.setattr(config_mod, "_CGROUP_V2_CURRENT", v2_cur)
    monkeypatch.setattr(config_mod, "_CGROUP_V2_MAX", v2_max)
    monkeypatch.setattr(config_mod, "_CGROUP_V2_STAT", v2_stat)

    # Case A: 250 MiB total container cgroup usage, of which 183 MiB is clean active_file + inactive_file.
    # Working memory is ~67 MiB (< 180 MiB threshold), so process_expiry must NOT emit [MEM_PRESSURE] or throttle.
    v2_max.write_text(f"{300 * mib}\n", encoding="utf-8")
    v2_cur.write_text(f"{250 * mib}\n", encoding="utf-8")
    v2_stat.write_text(
        f"anon {65 * mib}\n"
        f"file {185 * mib}\n"
        f"inactive_file {55 * mib}\n"
        f"active_file {130 * mib}\n"
        f"file_dirty {2 * mib}\n"
        f"file_writeback 0\n"
        f"shmem 0\n",
        encoding="utf-8",
    )

    cfg_a, db_a, clock_a, _, _, client_a = _make_runtime(
        tmp_path / "cache_ok",
        start_ist=datetime(2026, 12, 25, 11, 20, 0, tzinfo=_IST),
        max_concurrency=3,
    )
    try:
        u_a = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, exp_a = _seed_expiry_with_contracts(
            db_a,
            underlying=u_a,
            expiry_date="2026-12-22",
            contracts=[
                (f"NSE:NIFTY26D22{25000 + i * 100}CE", InstrumentType.OPT, OptionRight.CE, float(25000 + i * 100), True)
                for i in range(4)
            ],
        )
        ts = _ist_epoch(2026, 12, 22, 15, 0)
        sleeps_a: list[float] = []

        async def _spy_sleep_a(sec: float) -> None:
            sleeps_a.append(sec)
            await clock_a.sleep(sec)

        caplog.clear()
        with respx.mock(assert_all_called=False) as mock_a:
            def _handler_a(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                if qs.get("resolution") == "1" and qs.get("range_to") == "2026-12-22":
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[ts, 50.0, 51.0, 49.0, 50.5, 25, 100]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock_a.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler_a)
            async with client_a:
                status_a = await process_expiry(
                    client_a, db_a, cfg_a, u_a, exp_a, asyncio.Event(), ignore_market_hours=True, sleep_fn=_spy_sleep_a
                )

        assert status_a == ExpiryStatus.FINALIZED
        assert sleeps_a == []
        assert not any("[MEM_PRESSURE]" in r.message for r in caplog.records)
    finally:
        db_a.close()

    # Case B: Real non-reclaimable memory pressure (anon + file_dirty >= 180 MiB) STILL triggers [MEM_PRESSURE].
    v2_cur.write_text(f"{250 * mib}\n", encoding="utf-8")
    v2_stat.write_text(
        f"anon {170 * mib}\n"
        f"file {80 * mib}\n"
        f"inactive_file {10 * mib}\n"
        f"active_file {20 * mib}\n"
        f"file_dirty {50 * mib}\n"
        f"file_writeback 0\n"
        f"shmem 0\n",
        encoding="utf-8",
    )

    cfg_b, db_b, clock_b, _, _, client_b = _make_runtime(
        tmp_path / "real_pressure",
        start_ist=datetime(2026, 12, 25, 11, 25, 0, tzinfo=_IST),
        max_concurrency=3,
    )
    try:
        u_b = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, exp_b = _seed_expiry_with_contracts(
            db_b,
            underlying=u_b,
            expiry_date="2026-12-22",
            contracts=[
                (f"NSE:NIFTY26D22{25000 + i * 100}CE", InstrumentType.OPT, OptionRight.CE, float(25000 + i * 100), True)
                for i in range(4)
            ],
        )
        ts = _ist_epoch(2026, 12, 22, 15, 0)
        sleeps_b: list[float] = []

        async def _spy_sleep_b(sec: float) -> None:
            sleeps_b.append(sec)
            # Simulate memory reclaim after one backpressure poll so test completes without spinning.
            v2_cur.write_text(f"{110 * mib}\n", encoding="utf-8")
            v2_stat.write_text(
                f"anon {80 * mib}\nfile {30 * mib}\ninactive_file {10 * mib}\nactive_file {20 * mib}\n",
                encoding="utf-8",
            )
            await clock_b.sleep(sec)

        caplog.clear()
        with respx.mock(assert_all_called=False) as mock_b:
            def _handler_b(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                if qs.get("resolution") == "1" and qs.get("range_to") == "2026-12-22":
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[ts, 50.0, 51.0, 49.0, 50.5, 25, 100]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock_b.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler_b)
            async with client_b:
                status_b = await process_expiry(
                    client_b, db_b, cfg_b, u_b, exp_b, asyncio.Event(), ignore_market_hours=True, sleep_fn=_spy_sleep_b
                )

        assert status_b == ExpiryStatus.FINALIZED
        assert len(sleeps_b) >= 1
        assert any("[MEM_PRESSURE]" in r.message for r in caplog.records)
    finally:
        db_b.close()


@pytest.mark.asyncio
async def test_adaptive_chunk_step_down_prevents_repeated_45d_timeouts(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    cfg, db, clock, _, _, client = _make_runtime(
        tmp_path / "adapt",
        start_ist=datetime(2026, 12, 25, 14, 50, 0, tzinfo=_IST),
        max_concurrency=1,
    )
    try:
        u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        exp_date = date(2023, 5, 25)
        _, exp = _seed_expiry_with_contracts(
            db,
            underlying=u,
            expiry_date=exp_date.isoformat(),
            contracts=[
                (f"NSE:NIFTY23MAY{18000 + i * 50}CE", InstrumentType.OPT, OptionRight.CE, float(18000 + i * 50), True)
                for i in range(12)
            ],
        )
        # Keep only the 1m window inside [2023-04-11..2023-05-25] (45d) by mocking floor via contracts' 1m span:
        # Specifically let idx=0 [2023-04-11..2023-05-25] (45d) carry data and idx=1 return NO_DATA via 1D probe.
        observed_spans: list[tuple[str, int]] = []
        timed_out_big_syms: set[str] = set()
        # Look up the deterministic pickup order so we know which first 2 contracts run!
        ordered = _order_contracts_interleaved(
            int(exp.expiry_id), db.get_contracts_for_expiry(int(exp.expiry_id), [ContractStatus.PENDING])
        )
        slow_first_two = {ordered[0].contract_symbol, ordered[1].contract_symbol}
        ts = _ist_epoch(2023, 5, 25, 15, 0)

        with caplog.at_level(logging.INFO), respx.mock(assert_all_called=False) as mock:
            def _handler(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                sym = qs["symbol"]
                r_from = date.fromisoformat(qs["range_from"])
                r_to = date.fromisoformat(qs["range_to"])
                span = (r_to - r_from).days + 1
                if qs.get("resolution") == "1D":
                    return httpx.Response(200, json={"s": "no_data", "candles": []})

                observed_spans.append((sym, span))
                # First 2 contracts time out on 45d chunks (>23d); after that NO 45d requests should fire until clean streak!
                if sym in slow_first_two and span > 23:
                    timed_out_big_syms.add(sym)
                    raise httpx.ReadTimeout("slow 45d monthly")

                if r_to == exp_date or r_from >= date(2023, 4, 11):
                    # Older subchunk may be outside [2023-04-11..2023-05-25]? No, both halves lie inside 45d; give bar in newest day
                    bar_ts = _ist_epoch(r_to.year, r_to.month, r_to.day, 15, 0)
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[min(ts, bar_ts), 50.0, 51.0, 49.0, 50.5, 25, 100]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler)
            async with client:
                status = await process_expiry(
                    client, db, cfg, u, exp, asyncio.Event(), ignore_market_hours=True, sleep_fn=clock.sleep
                )

        assert status == ExpiryStatus.FINALIZED
        assert len(timed_out_big_syms) >= 1
        # Next 8 clean contracts (after big_splits>=2 tightened cap) must NEVER query span > 23d!
        last_split_idx = max(
            idx for idx, c in enumerate(ordered) if c.contract_symbol in timed_out_big_syms
        )
        middle_syms = [c.contract_symbol for c in ordered[last_split_idx + 1 : last_split_idx + 9]]
        middle_big_calls = [s for (s, sp) in observed_spans if s in middle_syms and sp > 23]
        assert middle_big_calls == []
        # After 8 clean DONE contracts, default 45d chunks restore for trailing contracts!
        tail_syms = {c.contract_symbol for c in ordered[last_split_idx + 9 :]}
        tail_big_calls = [s for (s, sp) in observed_spans if s in tail_syms and sp > 23]
        assert len(tail_big_calls) >= 2
        assert any("[ADAPTIVE_CHUNK]" in r.message for r in caplog.records)
    finally:
        db.close()


@pytest.mark.asyncio
async def test_timeout_failed_expiry_self_heals_once_preserving_done_shards(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    cfg, db, clock, _, _, _ = _make_runtime(
        tmp_path / "heal",
        start_ist=datetime(2026, 12, 25, 14, 29, 0, tzinfo=_IST),
        max_concurrency=1,
    )
    # Build client with max_retries=2 so 7d timeout exhaustion runs cleanly on FakeClock
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.wall_time, sleep_fn=clock.sleep)
    auth.set_manual_token("TOK_HEAL")
    lim = ThreeTierRateLimiter(cfg, db, monotonic_fn=clock.monotonic, now_fn=clock.wall_time, sleep_fn=clock.sleep)
    client = FyersDataClient(
        cfg,
        auth,
        lim,
        max_retries=2,
        rotation_cooldown_sec=0.0,
        sleep_fn=clock.sleep,
        jitter_fn=lambda a, b: 0.0,
        ignore_market_hours=True,
    )

    try:
        u = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        # Direct 7d window via NSE floor so one contract hits <=7d timeout exhaustion cleanly on pass 1!
        # Wait: floor for NSE is 2022-01-01; instead have contract #3 fail only on >0d split down to 7d on pass 1!
        _, exp = _seed_expiry_with_contracts(
            db,
            underlying=u,
            expiry_date="2023-04-27",
            contracts=[
                ("NSE:NIFTY23APR18000CE", InstrumentType.OPT, OptionRight.CE, 18000.0, True),
                ("NSE:NIFTY23APR18100CE", InstrumentType.OPT, OptionRight.CE, 18100.0, True),
                ("NSE:NIFTY23APR15600CE", InstrumentType.OPT, OptionRight.CE, 15600.0, True),
            ],
        )
        assert exp.expiry_id is not None
        ts = _ist_epoch(2023, 4, 27, 15, 0)
        done_calls_per_sym: dict[str, int] = {}
        bad_7d_calls = 0

        with caplog.at_level(logging.INFO), respx.mock(assert_all_called=False) as mock:
            def _handler(request: httpx.Request) -> httpx.Response:
                nonlocal bad_7d_calls
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                sym = qs["symbol"]
                r_from = date.fromisoformat(qs["range_from"])
                r_to = date.fromisoformat(qs["range_to"])
                span = (r_to - r_from).days + 1
                done_calls_per_sym[sym] = done_calls_per_sym.get(sym, 0) + 1

                if sym in ("NSE:NIFTY23APR18000CE", "NSE:NIFTY23APR18100CE"):
                    if qs.get("resolution") == "1" and r_to == date(2023, 4, 27):
                        return httpx.Response(
                            200,
                            json={
                                "s": "ok",
                                "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                                "candles": [[ts, 100.0, 101.0, 99.0, 100.5, 50, 1000]],
                            },
                        )
                    return httpx.Response(200, json={"s": "no_data", "candles": []})

                # Contract 3: times out all the way down to <=7d on pass 1 (3 attempts at <=7d), succeeds on [SELF_HEAL] pass 2!
                if qs.get("resolution") == "1":
                    if r_to >= date(2023, 4, 21) and span > 7 and bad_7d_calls < 3:
                        raise httpx.ReadTimeout("timeout initial big chunk")
                    if span <= 7 and bad_7d_calls < 3:
                        bad_7d_calls += 1
                        raise httpx.ReadTimeout("timeout 7d pass 1")
                    if r_to >= date(2023, 3, 15):
                        bar_ts = _ist_epoch(r_to.year, r_to.month, r_to.day, 15, 0)
                        return httpx.Response(
                            200,
                            json={
                                "s": "ok",
                                "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                                "candles": [[min(ts, bar_ts), 200.0, 201.0, 199.0, 200.5, 80, 2000]],
                            },
                        )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler)
            async with client:
                stats = await run_download_loop(
                    client, db, cfg, tiers=[1], ignore_market_hours=True, sleep_fn=clock.sleep
                )

        assert stats["expiries_finalized"] == 1
        assert stats["expiries_failed"] == 0
        assert stats["contracts_done"] == 3
        assert stats["contracts_failed"] == 0
        assert db.get_expiry_by_id(exp.expiry_id).status == ExpiryStatus.FINALIZED  # type: ignore[union-attr]
        assert any("[SELF_HEAL]" in r.message for r in caplog.records)
        # Sibling DONE contracts must NOT be refetched during [SELF_HEAL] (exactly 2x1m + 1x1D calls from pass 1)
        assert done_calls_per_sym["NSE:NIFTY23APR18000CE"] == 3
        assert done_calls_per_sym["NSE:NIFTY23APR18100CE"] == 3
        # Pass 2 runs under <=14d cap
        assert bad_7d_calls == 3
    finally:
        db.close()


@pytest.mark.asyncio
async def test_eta_wait_freeze_and_upstream_half_open_unblocks_45d_split(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    # 1. RollingContractEtaEstimator freezes rate & yields "wait" instead of decaying toward 19722h
    est = RollingContractEtaEstimator(start_mono=0.0)
    for t in range(2, 102, 2):  # 50 completions over 100s = 0.50 c/s
        est.record_completion(float(t))
    eta_pre, lbl_pre = est.update_and_estimate(100.0, remaining_contracts=60, paused=False)
    assert eta_pre is not None and 110.0 <= eta_pre <= 135.0 and lbl_pre.endswith("m")

    # Simulate 600s wait across [UPSTREAM_WAIT] ticks -> always ("wait") without decaying rate!
    for wait_t in range(160, 761, 60):
        assert est.update_and_estimate(float(wait_t), remaining_contracts=60, paused=True) == (None, "wait")

    est.record_completion(762.0)
    eta_post, _ = est.update_and_estimate(762.0, remaining_contracts=59, paused=False)
    assert eta_post is not None and eta_post < 300.0

    # 2. End-to-end expiry recovery: breaker starts OPEN, 1D probe recovers, slow 45d splits 45d->22d+23d & finalizes!
    cfg, db, clock, _, _, client = _make_runtime(
        tmp_path / "half_open_e2e",
        start_ist=datetime(2026, 12, 28, 22, 30, 0, tzinfo=_IST),
        max_concurrency=1,
    )
    try:
        u = UnderlyingRecord(Exchange.NSE, AssetClass.STOCK, "HAVELLS", "NSE:HAVELLS-EQ", 4, "FO_MASTER")
        exp_date = date(2026, 10, 27)
        _, exp = _seed_expiry_with_contracts(
            db,
            underlying=u,
            expiry_date=exp_date.isoformat(),
            contracts=[("NSE:HAVELLS26OCT1150CE", InstrumentType.OPT, OptionRight.CE, 1150.0, True)],
        )
        client._breaker_state = "OPEN"
        client._breaker_tier = 2
        client._breaker_cooldown_until = clock.monotonic() + 300.0
        client._consecutive_upstream_failures = 5

        ts = _ist_epoch(2026, 10, 27, 15, 0)
        calls_seen: list[tuple[str, int]] = []
        with caplog.at_level(logging.INFO), respx.mock(assert_all_called=False) as mock:
            def _handler(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                r_from = date.fromisoformat(qs["range_from"])
                r_to = date.fromisoformat(qs["range_to"])
                span = (r_to - r_from).days + 1
                res_kind = qs.get("resolution", "1")
                calls_seen.append((res_kind, span))
                if res_kind == "1D":
                    return httpx.Response(200, json={"s": "no_data", "candles": []})
                if span > 23:
                    raise httpx.ReadTimeout("45d payload too heavy")
                if r_to == exp_date:
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                            "candles": [[ts, 42.0, 43.0, 41.0, 42.5, 10, 100]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler)
            async with client:
                status = await process_expiry(
                    client, db, cfg, u, exp, asyncio.Event(), ignore_market_hours=True, sleep_fn=clock.sleep
                )

        assert status == ExpiryStatus.FINALIZED
        assert db.get_expiry_by_id(exp.expiry_id).status == ExpiryStatus.FINALIZED  # type: ignore[union-attr]
        assert calls_seen[0] == ("1D", 1)
        assert any(sp <= 23 for res_k, sp in calls_seen if res_k == "1")
        assert any("[UPSTREAM_RECOVERED]" in r.message for r in caplog.records)
    finally:
        db.close()


@pytest.mark.asyncio
async def test_include_greeks_stocks_false_omits_stock_greeks_keeps_index_and_merges_mixed_shards(
    tmp_path: Path,
) -> None:
    cfg = AppConfig(
        fyers_client_id="XY12345",
        fyers_app_id="APP1234567-100",
        fyers_secret_key="SUPERSECRET999",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="1234",
        fyers_totp_key=_TEST_TOTP_KEY,
        data_root=tmp_path / "stock_no_greeks" / "data",
        max_concurrency=2,
        nse_bse_chunk_days=90,
        rate_limit_per_sec=8,
        rate_limit_per_min=460,
        market_pause_enabled=False,
        use_http2=False,
        include_greeks_stocks=False,
    )
    cfg.ensure_directories()
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(datetime(2026, 12, 28, 23, 30, 0, tzinfo=_IST))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.wall_time, sleep_fn=clock.sleep)
    auth.set_manual_token("TOK_SG")
    limiter = ThreeTierRateLimiter(
        cfg, db, monotonic_fn=clock.monotonic, now_fn=clock.wall_time, sleep_fn=clock.sleep
    )
    client = FyersDataClient(cfg, auth, limiter, sleep_fn=clock.sleep, jitter_fn=lambda a, b: 0.0, max_retries=1)

    try:
        # Index (Tier 1): still requests include_greeks=1 even when include_greeks_stocks=False
        u_idx = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, exp_idx = _seed_expiry_with_contracts(
            db,
            underlying=u_idx,
            expiry_date="2026-10-27",
            contracts=[("NSE:NIFTY26OCT25000CE", InstrumentType.OPT, OptionRight.CE, 25000.0, True)],
        )
        # Stock (Tier 4): mix 1 pre-existing DONE Greeks shard + 1 new OPT NO-Greeks shard + 1 FUT shard
        u_stk = UnderlyingRecord(Exchange.NSE, AssetClass.STOCK, "RELIANCE", "NSE:RELIANCE-EQ", 4, "FO_MASTER")
        _, exp_stk = _seed_expiry_with_contracts(
            db,
            underlying=u_stk,
            expiry_date="2026-10-27",
            contracts=[
                ("NSE:RELIANCE26OCT2800CE", InstrumentType.OPT, OptionRight.CE, 2800.0, True),
                ("NSE:RELIANCE26OCT2900CE", InstrumentType.OPT, OptionRight.CE, 2900.0, True),
                ("NSE:RELIANCE26OCTFUT", InstrumentType.FUT, OptionRight.XX, 0.0, False),
            ],
            has_futures=True,
            has_options=True,
        )
        stk_contracts = db.get_contracts_for_expiry(int(exp_stk.expiry_id), [ContractStatus.PENDING])
        pre_done_contract = next(c for c in stk_contracts if c.contract_symbol == "NSE:RELIANCE26OCT2800CE")
        # Write 1 DONE shard WITH non-null Greeks first (simulating HAVELLS 124/195 transition!)
        from src.parquet_writer import expiry_staging_dir, write_contract_staging_shard

        ts_pre = _ist_epoch(2026, 10, 27, 14, 0)
        write_contract_staging_shard(
            expiry_staging_dir(cfg.staging_dir, int(exp_stk.expiry_id)),
            pre_done_contract,
            [(ts_pre, 100.0, 101.0, 99.0, 100.5, 50, 1000, 18.5, 0.52, 0.01, -3.2, 12.1)],
        )
        db.update_contract_status(
            int(pre_done_contract.contract_id),
            ContractStatus.DONE,
            row_count=1,
            min_ts=ts_pre,
            max_ts=ts_pre,
            chunks_fetched=1,
        )

        seen_requests: list[tuple[str, str, int, bool]] = []
        ts_new = _ist_epoch(2026, 10, 27, 14, 1)
        with respx.mock(assert_all_called=False) as mock:
            def _handler(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                sym = qs["symbol"]
                r_from = date.fromisoformat(qs["range_from"])
                r_to = date.fromisoformat(qs["range_to"])
                span = (r_to - r_from).days + 1
                res_k = qs.get("resolution", "1")
                has_g = "include_greeks" in qs
                seen_requests.append((sym, res_k, span, has_g))
                assert qs.get("include_oi") == "1" or res_k == "1D"
                if res_k == "1" and r_to == date(2026, 10, 27):
                    if has_g:
                        return httpx.Response(
                            200,
                            json={
                                "s": "ok",
                                "columns": ["timestamp", "open", "high", "low", "close", "volume", "open_interest", "iv", "delta", "gamma", "theta", "vega"],
                                "candles": [[ts_new, 200.0, 201.0, 199.0, 200.5, 40, 2000, 15.0, 0.4, 0.01, -2.0, 5.0]],
                            },
                        )
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "open_interest"],
                            "candles": [[ts_new, 55.0, 56.0, 54.0, 55.5, 80, 3500]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler)
            async with client:
                stats = await run_download_loop(
                    client, db, cfg, tiers=[1, 4], ignore_market_hours=True, sleep_fn=clock.sleep
                )

        assert stats["expiries_finalized"] == 2
        assert db.get_meta("include_greeks_stocks") == "false"
        # Index 1m request included Greeks; Stock 1m requests omitted Greeks cleanly with 90d chunk!
        idx_1m = [x for x in seen_requests if x[0] == "NSE:NIFTY26OCT25000CE" and x[1] == "1"]
        stk_1m = [x for x in seen_requests if x[0] == "NSE:RELIANCE26OCT2900CE" and x[1] == "1"]
        assert any(g is True and sp == 90 for _, _, sp, g in idx_1m)
        assert any(g is False and sp == 90 for _, _, sp, g in stk_1m)
        assert all(g is False for _, _, _, g in stk_1m)
        # Mixed Greeks + NO-Greeks Parquet finalized & passes bit-level verification!
        stk_pq_rel = db.get_expiry_by_id(int(exp_stk.expiry_id)).parquet_path  # type: ignore[union-attr]
        tbl = pq.read_table(cfg.parquet_dir / stk_pq_rel)  # type: ignore[operator]
        assert tbl.num_rows == 3
        assert tbl["open_interest"].to_pylist() == [3500, 1000, 3500]
    finally:
        db.close()


@pytest.mark.asyncio
async def test_proactive_total_cgroup_trim_and_prefinalize_release_without_stalls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """High clean page cache (working+cache >= 85% limit) trims heap proactively without stalling workers."""
    cfg = _make_config(
        tmp_path,
        max_concurrency=2,
        nse_bse_chunk_days=90,
        rate_limit_per_day=100_000,
        market_pause_enabled=False,
    )
    cfg.ensure_directories()
    db = StateDB(cfg.db_path)
    db.init_schema()
    clock = _FakeClock(datetime(2026, 12, 29, 20, 0, 0, tzinfo=_IST))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.wall_time, sleep_fn=clock.sleep)
    auth.set_manual_token("TOK_MEM")
    limiter = ThreeTierRateLimiter(
        cfg, db, monotonic_fn=clock.monotonic, now_fn=clock.wall_time, sleep_fn=clock.sleep
    )
    client = FyersDataClient(cfg, auth, limiter, sleep_fn=clock.sleep, jitter_fn=lambda a, b: 0.0, max_retries=1)

    trim_events: list[str] = []
    finalize_trim_snapshot: list[int] = []
    orig_finalize = downloader_mod.finalize_expiry

    def _spy_trim() -> bool:
        trim_events.append("trim")
        return True

    def _spy_finalize(*args: Any, **kwargs: Any) -> bool:
        finalize_trim_snapshot.append(len(trim_events))
        return orig_finalize(*args, **kwargs)

    # working=120 (< 0.60*450=270), cache=275 => working+cache=395 (>= 0.85*450=382.5)
    monkeypatch.setattr(downloader_mod, "get_container_memory_breakdown_mb", lambda: (120.0, 450.0, 275.0))
    monkeypatch.setattr(downloader_mod, "trim_glibc_heap", _spy_trim)
    monkeypatch.setattr(downloader_mod, "finalize_expiry", _spy_finalize)

    try:
        u_idx = UnderlyingRecord(Exchange.NSE, AssetClass.INDEX, "NIFTY", "NSE:NIFTY50-INDEX", 1, "SEED")
        _, _exp = _seed_expiry_with_contracts(
            db,
            underlying=u_idx,
            expiry_date="2026-10-27",
            contracts=[
                ("NSE:NIFTY26OCT25000CE", InstrumentType.OPT, OptionRight.CE, 25000.0, True),
                ("NSE:NIFTY26OCT25100CE", InstrumentType.OPT, OptionRight.CE, 25100.0, True),
            ],
        )
        ts_bar = _ist_epoch(2026, 10, 27, 14, 0)
        with respx.mock(assert_all_called=False) as mock:
            def _handler(request: httpx.Request) -> httpx.Response:
                qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
                r_to = date.fromisoformat(qs["range_to"])
                if qs.get("resolution", "1") == "1" and r_to == date(2026, 10, 27):
                    return httpx.Response(
                        200,
                        json={
                            "s": "ok",
                            "columns": ["timestamp", "open", "high", "low", "close", "volume", "open_interest"],
                            "candles": [[ts_bar, 100.0, 101.0, 99.0, 100.5, 50, 1000]],
                        },
                    )
                return httpx.Response(200, json={"s": "no_data", "candles": []})

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler)
            with caplog.at_level(logging.WARNING):
                async with client:
                    stats = await run_download_loop(
                        client, db, cfg, tiers=[1], ignore_market_hours=True, sleep_fn=clock.sleep
                    )

        assert stats["expiries_finalized"] == 1
        assert not any("[MEM_PRESSURE]" in r.message for r in caplog.records)
        assert len(finalize_trim_snapshot) == 1
        # At least one proactive/pre-finalize trim ran before finalize_expiry() started
        assert finalize_trim_snapshot[0] >= 1
    finally:
        db.close()
