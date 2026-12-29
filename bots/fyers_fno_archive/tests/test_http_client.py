"""Offline unit tests for Step 5: FyersDataClient, error classifier, retries, and dynamic candle parsing."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
import math
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from unittest.mock import AsyncMock

import httpx
import pyotp
import pytest
import respx

from src.auth import (
    URL_SEND_LOGIN_OTP,
    URL_TOKEN,
    URL_VALIDATE_AUTHCODE,
    URL_VERIFY_OTP,
    URL_VERIFY_PIN,
    AuthFatalError,
    AuthManager,
)
from src.config import AppConfig
from src.http_client import (
    PLAN_WAIT_BACKOFF_TIERS_SEC,
    PRIME_PROBE_DATE,
    PRIME_PROBE_SYMBOL,
    URL_EXPIRED_CANDLES,
    URL_EXPIRED_CONTRACTS,
    URL_EXPIRY_DATES,
    FyersDataClient,
    ParsedCandles,
    UpstreamShutdownError,
    UpstreamWindowYieldError,
    classify_fyers_response,
    is_standard_plan_fallback,
)
from src.models import ErrorClass
from src.rate_limiter import (
    DailyQuotaExhaustedError,
    PipelinePausedError,
    ThreeTierRateLimiter,
)
from src.state_db import StateDB

IST_TZ = timezone(timedelta(hours=5, minutes=30))


class FakeClock:
    """Deterministic monotonic + IST wall clock with zero real sleep delay."""

    def __init__(self, wall_ist: datetime, monotonic_start: float = 1000.0) -> None:
        self.mono = monotonic_start
        self.wall = wall_ist.timestamp()
        self.limiter_sleeps: list[float] = []
        self.backoff_sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.mono

    def wall_time(self) -> float:
        return self.wall

    async def limiter_sleep(self, seconds: float) -> None:
        self.limiter_sleeps.append(seconds)
        self.mono += seconds
        self.wall += seconds
        await asyncio.sleep(0)

    async def backoff_sleep(self, seconds: float) -> None:
        self.backoff_sleeps.append(seconds)
        self.mono += seconds
        self.wall += seconds
        await asyncio.sleep(0)


def _make_config(
    tmp_path: Path,
    *,
    max_concurrency: int = 10,
    rate_limit_per_sec: int = 8,
    rate_limit_per_min: int = 460,
    rate_limit_per_day: int = 485_000,
    use_http2: bool = False,
) -> AppConfig:
    data_root = tmp_path / "data"
    (data_root / "state").mkdir(parents=True, exist_ok=True)
    return AppConfig(
        fyers_client_id="XY12345",
        fyers_app_id="APP1234567-100",
        fyers_secret_key="SUPERSECRET999",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="4321",
        fyers_totp_key="JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP",
        data_root=data_root,
        max_concurrency=max_concurrency,
        mcx_max_concurrency=6,
        rate_limit_per_sec=rate_limit_per_sec,
        rate_limit_per_min=rate_limit_per_min,
        rate_limit_per_day=rate_limit_per_day,
        cooldown_on_429_sec=65,
        use_http2=use_http2,
    )


def _build_stack(
    tmp_path: Path,
    clock: FakeClock,
    *,
    token: str = "DAILY_TOKEN_ABC",
    config: AppConfig | None = None,
    max_daily_hits: int = 3,
) -> tuple[AppConfig, StateDB, AuthManager, ThreeTierRateLimiter]:
    cfg = config or _make_config(tmp_path)
    db = StateDB(cfg.db_path)
    db.init_schema()
    auth = AuthManager(
        cfg,
        cfg.token_cache_path,
        now_fn=clock.wall_time,
        sleep_fn=clock.limiter_sleep,
    )
    if token:
        auth.set_manual_token(token)
    limiter = ThreeTierRateLimiter(
        cfg,
        db,
        monotonic_fn=clock.monotonic,
        now_fn=clock.wall_time,
        sleep_fn=clock.limiter_sleep,
        max_daily_rate_limit_hits=max_daily_hits,
    )
    return cfg, db, auth, limiter


def _register_totp_routes(mock: respx.MockRouter, cfg: AppConfig, new_token: str) -> dict[str, respx.Route]:
    otp = pyotp.TOTP(cfg.fyers_totp_key).now()
    r1 = mock.post(URL_SEND_LOGIN_OTP).mock(
        return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK1"})
    )
    r2 = mock.post(URL_VERIFY_OTP).mock(
        return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK2", "otp_echo": otp})
    )
    r3 = mock.post(URL_VERIFY_PIN).mock(
        return_value=httpx.Response(200, json={"s": "ok", "data": {"access_token": "SESS_TOK"}})
    )
    r4 = mock.post(URL_TOKEN).mock(
        return_value=httpx.Response(
            200,
            json={"s": "ok", "Url": f"{cfg.fyers_redirect_uri}?auth_code=AUTHCODE_1"},
        )
    )
    r5 = mock.post(URL_VALIDATE_AUTHCODE).mock(
        return_value=httpx.Response(200, json={"s": "ok", "access_token": new_token})
    )
    return {"otp1": r1, "otp2": r2, "pin": r3, "token": r4, "validate": r5}


@pytest.mark.asyncio
async def test_endpoints_success_no_data_and_client_pool_config(tmp_path: Path) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg = _make_config(tmp_path, max_concurrency=10, use_http2=True)
    cfg, db, auth, limiter = _build_stack(tmp_path, clock, config=cfg)

    with db, respx.mock(assert_all_called=True) as mock:
        exp_route = mock.get(URL_EXPIRY_DATES).mock(
            return_value=httpx.Response(
                200,
                json={
                    "s": "ok",
                    "code": 200,
                    "message": "",
                    "data": {
                        "expiry_dates": {
                            "futures": ["2024-03-28"],
                            "options": ["2024-03-07", "2024-03-14"],
                        }
                    },
                },
            )
        )
        con_route = mock.get(URL_EXPIRED_CONTRACTS).mock(
            return_value=httpx.Response(
                200,
                json={
                    "s": "ok",
                    "code": 200,
                    "data": {
                        "contracts": {
                            "futures": ["NSE:NIFTY24MARFUT"],
                            "options": ["NSE:NIFTY2430722000CE"],
                        }
                    },
                },
            )
        )
        nodata_route = mock.get(URL_EXPIRED_CANDLES).mock(
            return_value=httpx.Response(
                200,
                json={"s": "no_data", "code": -99, "message": "No data available"},
            )
        )

        async with FyersDataClient(cfg, auth, limiter, sleep_fn=clock.backoff_sleep) as client:
            assert client.http_client._transport is not None
            pool = client.http_client._transport._pool  # type: ignore[attr-defined]
            assert pool._max_connections == 12
            assert pool._max_keepalive_connections == 10
            assert client.http_client.timeout.connect == 10.0
            assert client.http_client.timeout.read == 45.0

            status, futs, opts, msg = await client.get_expiry_dates(
                "NSE:NIFTY50-INDEX", "2024-03-01", "2024-03-31"
            )
            assert status == ErrorClass.SUCCESS
            assert futs == ["2024-03-28"]
            assert opts == ["2024-03-07", "2024-03-14"]
            assert msg == ""

            c_status, c_futs, c_opts, _ = await client.get_expired_contracts(
                "NSE:NIFTY50-INDEX", "2024-03-07"
            )
            assert c_status == ErrorClass.SUCCESS
            assert c_futs == ["NSE:NIFTY24MARFUT"]
            assert c_opts == ["NSE:NIFTY2430722000CE"]

            candles = await client.get_expired_candles(
                "NSE:NIFTY2430722000CE",
                "2024-03-01",
                "2024-03-07",
                include_greeks=True,
            )
            assert candles.status == ErrorClass.NO_DATA
            assert candles.rows == []

            # Verify wire params & Authorization header
            exp_req = exp_route.calls[0].request
            assert exp_req.headers["Authorization"] == "APP1234567-100:DAILY_TOKEN_ABC"
            assert exp_req.url.params["date_format"] == "1"

            can_req = nodata_route.calls[0].request
            assert can_req.url.params["include_oi"] == "1"
            assert can_req.url.params["include_greeks"] == "1"
            assert con_route.call_count == 1
            assert nodata_route.call_count == 1  # Zero retries on no_data


def test_dynamic_columns_parsing_and_raw_ohlc_preservation() -> None:
    # 1) Full 12 columns using "iv" alias + out-of-order columns past index 5 + NaN/empty Greeks
    payload_reordered = {
        "s": "ok",
        "code": 200,
        "columns": [
            "timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "unknown_extra_col",
            "vega",
            "theta",
            "gamma",
            "delta",
            "iv",
            "oi",
        ],
        "candles": [
            # Valid row with anomalous OHLC (high < low and 0.0 open) preserved verbatim
            [1710000000, 0.0, 95.0, 105.0, 101.25, 5000, "ignored", 7.5, -12.25, 0.002, 0.55, 16.4, 250000],
            # Row with NaN / "" / None / Inf optional fields converted strictly to None
            [1710000060000, 101.25, 102.0, 100.5, 101.5, 1200, "x", "NaN", "", None, float("nan"), float("inf"), None],
        ],
    }
    parsed = FyersDataClient.parse_candle_payload(payload_reordered)
    assert parsed.status == ErrorClass.SUCCESS
    assert len(parsed.rows) == 2
    assert parsed.rows[0] == (
        1710000000,
        0.0,
        95.0,
        105.0,
        101.25,
        5000,
        250000,
        16.4,
        0.55,
        0.002,
        -12.25,
        7.5,
    )
    assert parsed.rows[1] == (
        1710000060,
        101.25,
        102.0,
        100.5,
        101.5,
        1200,
        None,
        None,
        None,
        None,
        None,
        None,
    )

    # 2) Alias "implied_volatility" + "open_interest"
    payload_iv_alias = {
        "s": "ok",
        "columns": [
            "timestamp",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "open_interest",
            "implied_volatility",
            "delta",
            "gamma",
            "theta",
            "vega",
        ],
        "candles": [[1710000120, 10.0, 12.0, 9.0, 11.0, 100, 4200, 22.5, 0.4, 0.01, -5.0, 3.1]],
    }
    p2 = FyersDataClient.parse_candle_payload(payload_iv_alias)
    assert p2.rows[0] == (1710000120, 10.0, 12.0, 9.0, 11.0, 100, 4200, 22.5, 0.4, 0.01, -5.0, 3.1)

    # 3) OI-only (7 columns) -> Greeks must all be None
    payload_oi_only = {
        "s": "ok",
        "columns": ["timestamp", "open", "high", "low", "close", "volume", "open_interest"],
        "candles": [[1710000180, 200.0, 205.0, 198.0, 202.0, 300, 9999]],
    }
    p3 = FyersDataClient.parse_candle_payload(payload_oi_only)
    assert p3.rows[0] == (1710000180, 200.0, 205.0, 198.0, 202.0, 300, 9999, None, None, None, None, None)

    # 4) OHLCV-only (6 columns, no columns header) -> OI and Greeks must all be None
    payload_ohlcv = {
        "s": "ok",
        "candles": [[1710000240, 50.0, 51.0, 49.0, 50.5, 80, 999999]],  # 7th element never hardcoded!
    }
    p4 = FyersDataClient.parse_candle_payload(payload_ohlcv)
    assert p4.rows[0] == (1710000240, 50.0, 51.0, 49.0, 50.5, 80, None, None, None, None, None, None)

    # 5) Empty ok payload -> NO_DATA
    p5 = FyersDataClient.parse_candle_payload({"s": "ok", "candles": []})
    assert p5.status == ErrorClass.NO_DATA
    assert p5.rows == []


@pytest.mark.asyncio
async def test_include_greeks_guard_omits_when_false_and_rejects_fut_or_mcx(tmp_path: Path) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg, db, auth, limiter = _build_stack(tmp_path, clock)

    with db, respx.mock(assert_all_called=True) as mock:
        can_route = mock.get(URL_EXPIRED_CANDLES).mock(
            return_value=httpx.Response(
                200,
                json={
                    "s": "ok",
                    "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                    "candles": [[1710000000, 100.0, 101.0, 99.0, 100.5, 10, 50]],
                },
            )
        )

        async with FyersDataClient(cfg, auth, limiter, sleep_fn=clock.backoff_sleep) as client:
            # Must reject include_greeks=True on FUT and MCX without hitting network or rate limiter
            for forbidden_sym in (
                "NSE:NIFTY24MARFUT",
                "BSE:SENSEX24MARFUT",
                "MCX:CRUDEOIL24MARFUT",
                "MCX:CRUDEOIL24MAR6500CE",
            ):
                with pytest.raises(ValueError, match="include_greeks=True is forbidden"):
                    await client.get_expired_candles(
                        forbidden_sym, "2024-03-01", "2024-03-10", include_greeks=True
                    )
            assert limiter.daily_requests_used == 0
            assert can_route.call_count == 0

            # When include_greeks=False on FUT and MCX OPT, param must be omitted cleanly
            res_fut = await client.get_expired_candles(
                "NSE:NIFTY24MARFUT", "2024-03-01", "2024-03-10", include_greeks=False
            )
            res_mcx = await client.get_expired_candles(
                "MCX:CRUDEOIL24MAR6500CE", "2024-03-01", "2024-03-10", include_greeks=False
            )
            assert res_fut.status == ErrorClass.SUCCESS
            assert res_mcx.status == ErrorClass.SUCCESS
            assert can_route.call_count == 2
            for call in can_route.calls:
                assert "include_greeks" not in call.request.url.params


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("http_status", "body"),
    [
        (401, {"s": "error", "code": 401, "message": "Unauthorized"}),
        (400, {"s": "error", "code": -8, "message": "Token expired"}),
        (200, {"s": "error", "code": -15, "message": "Invalid token"}),
        (200, {"s": "error", "code": -16, "message": "Could not authenticate"}),
        (401, {"s": "error", "code": -17, "message": "Token invalid"}),
    ],
)
async def test_token_expired_triggers_single_refresh_and_retries_once(
    tmp_path: Path,
    http_status: int,
    body: dict[str, Any],
) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg, db, auth, limiter = _build_stack(tmp_path, clock, token="STALE_TOKEN")

    with db, respx.mock(assert_all_called=True) as mock:
        totp_routes = _register_totp_routes(mock, cfg, new_token="FRESH_TOKEN_1")
        data_route = mock.get(URL_EXPIRY_DATES).mock(
            side_effect=[
                httpx.Response(http_status, json=body),
                httpx.Response(
                    200,
                    json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-04-25"], "options": []}}},
                ),
            ]
        )

        async with FyersDataClient(cfg, auth, limiter, sleep_fn=clock.backoff_sleep) as client:
            status, futs, opts, _ = await client.get_expiry_dates("NSE:NIFTY50-INDEX", "2024-04-01", "2024-04-30")

        assert status == ErrorClass.SUCCESS
        assert futs == ["2024-04-25"]
        assert opts == []
        assert data_route.call_count == 2
        assert data_route.calls[0].request.headers["Authorization"].endswith(":STALE_TOKEN")
        assert data_route.calls[1].request.headers["Authorization"].endswith(":FRESH_TOKEN_1")
        assert totp_routes["otp1"].call_count == 1
        assert totp_routes["validate"].call_count == 1
        assert limiter.daily_requests_used == 2


@pytest.mark.asyncio
async def test_concurrent_401_runs_exactly_one_totp_refresh_and_persistent_401_aborts(
    tmp_path: Path,
) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg, db, auth, limiter = _build_stack(tmp_path, clock, token="STALE_CONCURRENT")

    def responder(request: httpx.Request) -> httpx.Response:
        if request.headers.get("Authorization", "").endswith(":FRESH_CONCURRENT"):
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-04-25"], "options": []}}},
            )
        return httpx.Response(401, json={"s": "error", "code": -16, "message": "expired"})

    with db, respx.mock(assert_all_called=True) as mock:
        totp_routes = _register_totp_routes(mock, cfg, new_token="FRESH_CONCURRENT")
        mock.get(URL_EXPIRY_DATES).mock(side_effect=responder)

        async with FyersDataClient(cfg, auth, limiter, sleep_fn=clock.backoff_sleep) as client:
            results = await asyncio.gather(
                *(
                    client.get_expiry_dates("NSE:NIFTY50-INDEX", "2024-04-01", "2024-04-30")
                    for _ in range(8)
                )
            )
        assert all(r[0] == ErrorClass.SUCCESS for r in results)
        assert totp_routes["otp1"].call_count == 1
        assert totp_routes["validate"].call_count == 1

    # Case B: second attempt STILL returns 401 -> aborts immediately (no second login)
    clock2 = FakeClock(datetime(2026, 5, 4, 20, 5, 0, tzinfo=IST_TZ))
    cfg2, db2, auth2, limiter2 = _build_stack(tmp_path / "b", clock2, token="BAD_OLD")
    with db2, respx.mock(assert_all_called=True) as mock2:
        totp2 = _register_totp_routes(mock2, cfg2, new_token="BAD_NEW")
        always_401 = mock2.get(URL_EXPIRY_DATES).mock(
            return_value=httpx.Response(401, json={"s": "error", "code": 401, "message": "still invalid"})
        )
        async with FyersDataClient(cfg2, auth2, limiter2, sleep_fn=clock2.backoff_sleep) as client2:
            with pytest.raises(AuthFatalError, match="still rejected"):
                await client2.get_expiry_dates("NSE:NIFTY50-INDEX", "2024-04-01", "2024-04-30")
        assert always_401.call_count == 2
        assert totp2["otp1"].call_count == 1

    # Case C: refresh itself raises AuthFatalError -> aborts immediately
    clock3 = FakeClock(datetime(2026, 5, 4, 20, 10, 0, tzinfo=IST_TZ))
    cfg3, db3, auth3, limiter3 = _build_stack(tmp_path / "c", clock3, token="EXPIRED_3")
    with db3, respx.mock(assert_all_called=True) as mock3:
        mock3.get(URL_EXPIRY_DATES).mock(return_value=httpx.Response(401, json={"code": -16}))
        mock3.post(URL_SEND_LOGIN_OTP).mock(return_value=httpx.Response(401, json={"code": -1, "message": "bad"}))
        async with FyersDataClient(cfg3, auth3, limiter3, sleep_fn=clock3.backoff_sleep) as client3:
            with pytest.raises(AuthFatalError):
                await client3.get_expiry_dates("NSE:NIFTY50-INDEX", "2024-04-01", "2024-04-30")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("http_status", "body", "expect_360_warning"),
    [
        (429, {"s": "error", "code": -429, "message": "Too many requests"}, False),
        (200, {"s": "error", "code": -429, "message": "Rate limit exceeded"}, False),
        (400, {"s": "error", "code": -360, "message": "Prime plan limit exceeded"}, True),
    ],
)
async def test_rate_limit_429_360_triggers_cooldown_and_retries(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    http_status: int,
    body: dict[str, Any],
    expect_360_warning: bool,
) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg, db, auth, limiter = _build_stack(tmp_path, clock)

    with db, caplog.at_level(logging.WARNING), respx.mock(assert_all_called=True) as mock:
        route = mock.get(URL_EXPIRED_CONTRACTS).mock(
            side_effect=[
                httpx.Response(http_status, json=body),
                httpx.Response(
                    200,
                    json={"s": "ok", "data": {"contracts": {"futures": ["NSE:NIFTY24MARFUT"], "options": []}}},
                ),
            ]
        )

        async with FyersDataClient(cfg, auth, limiter, sleep_fn=clock.backoff_sleep) as client:
            status, futs, _, _ = await client.get_expired_contracts("NSE:NIFTY50-INDEX", "2024-03-28")

    assert status == ErrorClass.SUCCESS
    assert futs == ["NSE:NIFTY24MARFUT"]
    assert route.call_count == 2
    assert clock.limiter_sleeps == pytest.approx([65.0])
    assert limiter.daily_rate_limit_hits == 1
    assert limiter.daily_requests_used == 2
    has_360_warn = any("-360" in r.message and "Prime" in r.message for r in caplog.records)
    assert has_360_warn is expect_360_warning


@pytest.mark.asyncio
async def test_three_strike_429_raises_pipeline_paused_without_fourth_request(tmp_path: Path) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg, db, auth, limiter = _build_stack(tmp_path, clock, max_daily_hits=3)

    with db, respx.mock(assert_all_called=True) as mock:
        route = mock.get(URL_EXPIRY_DATES).mock(
            return_value=httpx.Response(429, json={"s": "error", "code": -429, "message": "throttled"})
        )
        async with FyersDataClient(cfg, auth, limiter, max_retries=5, sleep_fn=clock.backoff_sleep) as client:
            with pytest.raises(PipelinePausedError, match="3-strike"):
                await client.get_expiry_dates("NSE:NIFTY50-INDEX", "2024-03-01", "2024-03-31")

    assert route.call_count == 3  # Strikes 1, 2, 3 -> halts before attempt 4!
    assert limiter.pause_file_reason() is not None
    assert clock.limiter_sleeps == pytest.approx([65.0, 65.0])


@pytest.mark.asyncio
async def test_transient_5xx_and_timeout_backoff_then_exhaustion(tmp_path: Path) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg, db, auth, limiter = _build_stack(tmp_path, clock)

    with db, respx.mock(assert_all_called=True) as mock:
        route = mock.get(URL_EXPIRED_CANDLES).mock(
            side_effect=[
                httpx.Response(502, text="Bad Gateway"),
                httpx.ReadTimeout("timed out"),
                httpx.Response(503, text="Unavailable"),
                httpx.ConnectError("reset"),
                httpx.Response(500, json={"message": "server error"}),
                httpx.Response(504, text="Gateway Timeout"),
            ]
        )

        async with FyersDataClient(
            cfg,
            auth,
            limiter,
            max_retries=5,
            sleep_fn=clock.backoff_sleep,
            jitter_fn=lambda lo, hi: hi,  # deterministic upper jitter: +25% of 2**attempt
        ) as client:
            res = await client.get_expired_candles(
                "NSE:NIFTY2430722000CE", "2024-03-01", "2024-03-07", include_greeks=True
            )

    assert res.status == ErrorClass.TRANSIENT
    assert res.rows == []
    assert route.call_count == 6  # 1 initial + 5 retries
    assert limiter.daily_requests_used == 6  # Every retry acquires a rate-limiter permit
    assert clock.backoff_sleeps == pytest.approx([1.25, 2.5, 5.0, 10.0, 20.0])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("http_status", "body"),
    [
        (422, {"s": "error", "code": -50, "message": "Invalid date range"}),
        (400, {"s": "error", "code": -300, "message": "Invalid symbol"}),
        (400, {"s": "error", "code": -352, "message": "Invalid app id"}),
        (404, {"s": "error", "message": "Not found"}),
        (200, {"s": "error", "code": -50, "message": "Bad param"}),
    ],
)
async def test_permanent_invalid_4xx_fails_fast_without_retries(
    tmp_path: Path,
    http_status: int,
    body: dict[str, Any],
) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg, db, auth, limiter = _build_stack(tmp_path, clock)

    with db, respx.mock(assert_all_called=True) as mock:
        route = mock.get(URL_EXPIRED_CANDLES).mock(return_value=httpx.Response(http_status, json=body))

        async with FyersDataClient(cfg, auth, limiter, sleep_fn=clock.backoff_sleep) as client:
            res = await client.get_expired_candles(
                "NSE:BADSYMBOL2430722000CE", "2024-03-01", "2024-03-07", include_greeks=False
            )

    assert res.status == ErrorClass.PERMANENT_INVALID
    assert route.call_count == 1
    assert clock.backoff_sleeps == []
    assert limiter.daily_requests_used == 1


@pytest.mark.asyncio
async def test_pause_quota_propagation_and_zero_secret_leakage(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg = _make_config(tmp_path, rate_limit_per_day=1)
    cfg, db, auth, limiter = _build_stack(tmp_path, clock, token="TOK_SECRET_XYZ", config=cfg)

    with db, caplog.at_level(logging.DEBUG), respx.mock(assert_all_called=False) as mock:
        route = mock.get(URL_EXPIRED_CANDLES).mock(
            return_value=httpx.Response(
                400,
                json={
                    "s": "error",
                    "code": -300,
                    "message": "Invalid for TOK_SECRET_XYZ SUPERSECRET999 Bearer LEAKED_BEARER",
                },
            )
        )

        async with FyersDataClient(cfg, auth, limiter, sleep_fn=clock.backoff_sleep) as client:
            # 1) Secret leakage check
            res: ParsedCandles = await client.get_expired_candles(
                "NSE:NIFTY24MARFUT", "2024-03-01", "2024-03-10", include_greeks=False
            )
            assert res.status == ErrorClass.PERMANENT_INVALID
            assert "TOK_SECRET_XYZ" not in res.message
            assert "SUPERSECRET999" not in res.message
            assert "LEAKED_BEARER" not in res.message
            assert "[REDACTED]" in res.message

            # 2) DailyQuotaExhaustedError propagates without retrying
            with pytest.raises(DailyQuotaExhaustedError):
                await client.get_expiry_dates("NSE:NIFTY50-INDEX", "2024-03-01", "2024-03-31")
            assert route.call_count == 1

            # 3) PipelinePausedError propagates cleanly before touching network
            limiter.write_pause_file("Manual maintenance")
            with pytest.raises(PipelinePausedError, match="Manual maintenance"):
                await client.get_expiry_dates("NSE:NIFTY50-INDEX", "2024-03-01", "2024-03-31")

    for rec in caplog.records:
        text = rec.getMessage()
        assert "TOK_SECRET_XYZ" not in text
        assert "SUPERSECRET999" not in text
        assert "4321" not in text
        assert "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP" not in text


@pytest.mark.asyncio
async def test_retry_reacquires_limiter_permit_under_8_per_sec(tmp_path: Path) -> None:
    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg = _make_config(tmp_path, rate_limit_per_sec=2, rate_limit_per_min=100)
    cfg, db, auth, limiter = _build_stack(tmp_path, clock, config=cfg)

    with db, respx.mock(assert_all_called=True) as mock:
        route = mock.get(URL_EXPIRY_DATES).mock(
            side_effect=[
                httpx.Response(503),
                httpx.Response(503),
                httpx.Response(200, json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-03-28"], "options": []}}}),
            ]
        )
        # Spy on limiter.acquire to confirm every HTTP attempt acquires a permit
        real_acquire = limiter.acquire
        acquire_mock = AsyncMock(side_effect=real_acquire)
        limiter.acquire = acquire_mock  # type: ignore[method-assign]

        async with FyersDataClient(
            cfg, auth, limiter, sleep_fn=clock.backoff_sleep, jitter_fn=lambda lo, hi: 0.0
        ) as client:
            status, futs, _, _ = await client.get_expiry_dates("NSE:NIFTY50-INDEX", "2024-03-01", "2024-03-31")

    assert status == ErrorClass.SUCCESS
    assert futs == ["2024-03-28"]
    assert route.call_count == 3
    assert acquire_mock.await_count == 3
    assert clock.backoff_sleeps == pytest.approx([1.0, 2.0])


def test_classify_fyers_response_direct_and_validation(tmp_path: Path) -> None:
    assert classify_fyers_response(200, {"s": "ok"})[0] == ErrorClass.SUCCESS
    assert classify_fyers_response(200, {"s": "no_data"})[0] == ErrorClass.NO_DATA
    assert classify_fyers_response(401, None)[0] == ErrorClass.TOKEN_EXPIRED
    assert classify_fyers_response(429, None)[0] == ErrorClass.RATE_LIMITED
    assert classify_fyers_response(500, None)[0] == ErrorClass.TRANSIENT
    assert classify_fyers_response(422, {"code": -50})[0] == ErrorClass.PERMANENT_INVALID

    clock = FakeClock(datetime(2026, 5, 4, 20, 0, 0, tzinfo=IST_TZ))
    cfg, db, auth, limiter = _build_stack(tmp_path, clock)
    with db:
        with pytest.raises(ValueError, match="max_retries"):
            FyersDataClient(cfg, auth, limiter, max_retries=-1)


@pytest.mark.asyncio
async def test_6_concurrent_workers_expired_token_code_minus8_and_single_failure_pause(tmp_path: Path) -> None:
    # 1. Six concurrent workers hitting FYERS code=-8 trigger strictly 1 TOTP login & all succeed
    clock_ok = FakeClock(datetime(2026, 5, 4, 2, 15, 0, tzinfo=IST_TZ))
    cfg_ok = _make_config(tmp_path / "ok_case", max_concurrency=6, rate_limit_per_sec=9)
    cfg_ok, db_ok, auth_ok, limiter_ok = _build_stack(
        tmp_path / "ok_case", clock_ok, token="STALE_0015_TOK", config=cfg_ok
    )

    def _responder_ok(request: httpx.Request) -> httpx.Response:
        if request.headers.get("Authorization", "").endswith(":FRESH_0215_TOK"):
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-04-30"], "options": []}}},
            )
        return httpx.Response(400, json={"s": "error", "code": -8, "message": "Token expired"})

    with db_ok, respx.mock(assert_all_called=True) as mock_ok:
        totp_routes = _register_totp_routes(mock_ok, cfg_ok, new_token="FRESH_0215_TOK")
        mock_ok.get(URL_EXPIRY_DATES).mock(side_effect=_responder_ok)

        async with FyersDataClient(cfg_ok, auth_ok, limiter_ok, sleep_fn=clock_ok.backoff_sleep) as client_ok:
            res_ok = await asyncio.gather(
                *(
                    client_ok.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-04-01", "2026-04-30")
                    for _ in range(6)
                )
            )

    assert all(r[0] == ErrorClass.SUCCESS and r[1] == ["2026-04-30"] for r in res_ok)
    assert totp_routes["otp1"].call_count == 1
    assert totp_routes["validate"].call_count == 1

    # 2. Six concurrent workers hitting -8 when TOTP fails: strictly 1 login attempt, writes PAUSE, zero retries
    clock_fail = FakeClock(datetime(2026, 5, 4, 2, 20, 0, tzinfo=IST_TZ))
    cfg_fail = _make_config(tmp_path / "fail_case", max_concurrency=6, rate_limit_per_sec=9)
    cfg_fail, db_fail, auth_fail, limiter_fail = _build_stack(
        tmp_path / "fail_case", clock_fail, token="DEAD_TOK", config=cfg_fail
    )

    with db_fail, respx.mock(assert_all_called=True) as mock_fail:
        mock_fail.get(URL_EXPIRY_DATES).mock(
            return_value=httpx.Response(400, json={"s": "error", "code": -8, "message": "Token expired"})
        )

        async def _slow_bad_otp(_request: httpx.Request) -> httpx.Response:
            await asyncio.sleep(0.01)
            return httpx.Response(401, json={"s": "error", "code": -99, "message": "Locked TOTP"})

        otp_fail_route = mock_fail.post(URL_SEND_LOGIN_OTP).mock(side_effect=_slow_bad_otp)

        async with FyersDataClient(cfg_fail, auth_fail, limiter_fail, sleep_fn=clock_fail.backoff_sleep) as client_fail:
            res_fail = await asyncio.gather(
                *(
                    client_fail.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-04-01", "2026-04-30")
                    for _ in range(6)
                ),
                return_exceptions=True,
            )

    assert all(isinstance(exc, (AuthFatalError, PipelinePausedError)) for exc in res_fail)
    assert otp_fail_route.call_count == 1
    pause_reason = limiter_fail.pause_file_reason()
    assert pause_reason is not None and "FATAL AUTH ERROR" in pause_reason


@pytest.mark.asyncio
async def test_http1_connection_pool_scaling_and_decoupled_concurrency_pacing(tmp_path: Path) -> None:
    clock = FakeClock(datetime(2026, 12, 23, 0, 10, 0, tzinfo=IST_TZ))
    cfg8 = _make_config(
        tmp_path / "c8",
        max_concurrency=8,
        rate_limit_per_sec=4,
        rate_limit_per_min=200,
        use_http2=False,
    )
    cfg8, db8, auth8, lim8 = _build_stack(tmp_path / "c8", clock, config=cfg8)

    with db8, respx.mock(assert_all_called=True) as mock:
        async def _ok_resp(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-12-31"], "options": []}}},
            )

        route8 = mock.get(URL_EXPIRY_DATES).mock(side_effect=_ok_resp)
        async with FyersDataClient(cfg8, auth8, lim8, sleep_fn=clock.backoff_sleep) as cli8:
            pool8 = cli8.http_client._transport._pool  # type: ignore[attr-defined]
            assert pool8._max_connections >= 20
            assert pool8._max_keepalive_connections >= 20
            res = await cli8.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31")
            assert res[0] == ErrorClass.SUCCESS
        assert route8.call_count == 1

    # High concurrency > 16 scales pool above 20 cleanly when HTTP/2 is disabled
    cfg20 = _make_config(
        tmp_path / "c20",
        max_concurrency=20,
        rate_limit_per_sec=4,
        rate_limit_per_min=200,
        use_http2=False,
    )
    cfg20, db20, auth20, lim20 = _build_stack(tmp_path / "c20", clock, config=cfg20)
    with db20:
        async with FyersDataClient(cfg20, auth20, lim20, sleep_fn=clock.backoff_sleep) as cli20:
            pool20 = cli20.http_client._transport._pool  # type: ignore[attr-defined]
            assert pool20._max_connections == 24
            assert pool20._max_keepalive_connections == 24

    # Decoupled concurrency (MAX_CONCURRENCY=10 with RATE_LIMIT_PER_SEC=4) enforces strict >= 250ms pacing
    import tests.test_rate_limiter as rl_test_mod

    rl_clock = rl_test_mod.FakeClock(datetime(2026, 12, 23, 0, 15, 0, tzinfo=IST_TZ))
    cfg10 = _make_config(
        tmp_path / "c10",
        max_concurrency=10,
        rate_limit_per_sec=4,
        rate_limit_per_min=200,
        use_http2=False,
    )
    db10 = StateDB(cfg10.db_path)
    db10.init_schema()
    auth10 = AuthManager(cfg10, cfg10.token_cache_path, now_fn=rl_clock.wall_time, sleep_fn=rl_clock.sleep)
    auth10.set_manual_token("TOK_10_4")
    lim10 = ThreeTierRateLimiter(
        cfg10,
        db10,
        monotonic_fn=rl_clock.monotonic,
        now_fn=rl_clock.wall_time,
        sleep_fn=rl_clock.sleep,
    )
    dispatch_times: list[float] = []

    with db10, respx.mock(assert_all_called=True) as mock10:
        async def _record_dispatch(_req: httpx.Request) -> httpx.Response:
            dispatch_times.append(rl_clock.monotonic())
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-12-31"], "options": []}}},
            )

        mock10.get(URL_EXPIRY_DATES).mock(side_effect=_record_dispatch)
        async with FyersDataClient(cfg10, auth10, lim10, sleep_fn=rl_clock.sleep) as cli10:
            outcomes = await asyncio.gather(
                *(cli10.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31") for _ in range(10))
            )

    assert all(r[0] == ErrorClass.SUCCESS for r in outcomes)
    assert len(dispatch_times) == 10
    gaps = [dispatch_times[i] - dispatch_times[i - 1] for i in range(1, len(dispatch_times))]
    assert all(gap >= 0.25 - 1e-9 for gap in gaps)


@pytest.mark.asyncio
async def test_refcounted_client_rotation_lets_healthy_siblings_finish_cleanly(tmp_path: Path) -> None:
    import tests.test_rate_limiter as rl_test_mod

    clock = rl_test_mod.FakeClock(datetime(2026, 12, 23, 0, 15, 0, tzinfo=IST_TZ))
    cfg = _make_config(tmp_path, max_concurrency=4, rate_limit_per_sec=9, rate_limit_per_min=400, use_http2=False)
    cfg = cfg.__class__(**{**cfg.__dict__, "http_read_timeout_sec": 18.5})
    db = StateDB(cfg.db_path)
    db.init_schema()
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.wall_time, sleep_fn=clock.sleep)
    auth.set_manual_token("DAILY_TOKEN_ABC")
    limiter = ThreeTierRateLimiter(cfg, db, monotonic_fn=clock.monotonic, now_fn=clock.wall_time, sleep_fn=clock.sleep)

    created: list[_TrackedClient] = []
    b_entered = asyncio.Event()
    release_b = asyncio.Event()
    rot_seen = asyncio.Event()

    class _TrackedClient(httpx.AsyncClient):
        def __init__(self, idx: int) -> None:
            super().__init__(http2=False, timeout=httpx.Timeout(connect=10.0, read=cfg.http_read_timeout_sec, write=10.0, pool=10.0))
            self.idx = idx
            self.closed_flag = False
            self.calls = 0

        async def aclose(self) -> None:
            self.closed_flag = True
            await super().aclose()

        async def get(self, url: str, **kwargs: Any) -> httpx.Response:  # type: ignore[override]
            self.calls += 1
            sym = str((kwargs.get("params") or {}).get("symbol", ""))
            if self.idx == 0 and sym == "NSE:NIFTY50-INDEX":
                await b_entered.wait()
                raise httpx.RemoteProtocolError("stale keepalive dropped")
            if self.idx == 0 and sym == "NSE:BANKNIFTY-INDEX":
                assert not self.closed_flag
                b_entered.set()
                await release_b.wait()
                assert not self.closed_flag
                return httpx.Response(200, json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-12-31"], "options": []}}})
            rot_seen.set()
            return httpx.Response(200, json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-12-29"], "options": []}}})

    def _factory() -> httpx.AsyncClient:
        cli = _TrackedClient(len(created))
        created.append(cli)
        return cli

    with db:
        async with FyersDataClient(
            cfg,
            auth,
            limiter,
            sleep_fn=clock.sleep,
            jitter_fn=lambda lo, hi: 0.0,
            client_factory=_factory,
            rotation_cooldown_sec=0.0,
        ) as client:
            assert client.http_client.timeout.read == 18.5
            task_a = asyncio.create_task(client.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31"))
            task_b = asyncio.create_task(client.get_expiry_dates("NSE:BANKNIFTY-INDEX", "2026-12-01", "2026-12-31"))
            await rot_seen.wait()
            res_a = await task_a
            assert res_a[0] == ErrorClass.SUCCESS and res_a[1] == ["2026-12-29"]
            assert len(created) == 2
            # Old client MUST remain open while healthy sibling B is still mid-request!
            assert created[0].closed_flag is False

            release_b.set()
            res_b = await task_b
            assert res_b[0] == ErrorClass.SUCCESS and res_b[1] == ["2026-12-31"]
            assert created[0].closed_flag is True
            assert created[1].closed_flag is False
        assert created[1].closed_flag is True


@pytest.mark.asyncio
async def test_non_json_html_gateway_and_transport_retries_rate_limited(tmp_path: Path) -> None:
    import tests.test_rate_limiter as rl_test_mod

    clock = rl_test_mod.FakeClock(datetime(2026, 12, 23, 0, 20, 0, tzinfo=IST_TZ))
    cfg = _make_config(tmp_path, max_concurrency=4, rate_limit_per_sec=4, rate_limit_per_min=100, use_http2=False)
    db = StateDB(cfg.db_path)
    db.init_schema()
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clock.wall_time, sleep_fn=clock.sleep)
    auth.set_manual_token("TOK_RETRY_PACED")
    limiter = ThreeTierRateLimiter(
        cfg, db, monotonic_fn=clock.monotonic, now_fn=clock.wall_time, sleep_fn=clock.sleep
    )

    with db, respx.mock(assert_all_called=True) as mock:
        route = mock.get(URL_EXPIRED_CONTRACTS).mock(
            side_effect=[
                httpx.Response(502, text="<html><body>502 Bad Gateway</body></html>"),
                httpx.Response(504, text="<html><body>504 Gateway Timeout</body></html>"),
                httpx.Response(524, text="<html><body>524 A Timeout Occurred</body></html>"),
                httpx.Response(200, text="<html><body>Gateway Login Required</body></html>"),
                httpx.WriteTimeout("write stalled"),
                httpx.PoolTimeout("pool busy"),
                httpx.ReadError("reset by peer"),
                httpx.Response(200, json={"s": "ok", "data": {"contracts": {"futures": ["NSE:NIFTY26DECFUT"], "options": []}}}),
            ]
        )
        acquire_times: list[float] = []
        orig_acquire = limiter.acquire

        async def _spy_acquire() -> None:
            await orig_acquire()
            acquire_times.append(clock.monotonic())

        limiter.acquire = _spy_acquire  # type: ignore[method-assign]

        async with FyersDataClient(
            cfg,
            auth,
            limiter,
            max_retries=8,
            sleep_fn=clock.sleep,
            jitter_fn=lambda lo, hi: 0.0,
        ) as client:
            st, futs, _, _ = await client.get_expired_contracts("NSE:NIFTY50-INDEX", "2026-12-29")

    assert st == ErrorClass.SUCCESS
    assert futs == ["NSE:NIFTY26DECFUT"]
    assert route.call_count == 8
    assert len(acquire_times) == 8
    assert all((acquire_times[i] - acquire_times[i - 1]) >= 0.25 - 1e-9 for i in range(1, len(acquire_times)))
    # Upstream breaker reset cleanly on final valid response
    assert client._consecutive_upstream_failures == 0


@pytest.mark.asyncio
async def test_upstream_outage_circuit_breaker_escalation_half_open_and_interrupts(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import tests.test_rate_limiter as rl_test_mod

    # 1. Splittable >14d ReadTimeout with max_read_timeout_retries=1 returns in 2 attempts and keeps breaker CLOSED
    clock1 = rl_test_mod.FakeClock(datetime(2026, 12, 23, 0, 30, 0, tzinfo=IST_TZ))
    cfg1 = _make_config(tmp_path / "b1", max_concurrency=6, rate_limit_per_sec=4, rate_limit_per_min=200)
    db1 = StateDB(cfg1.db_path)
    db1.init_schema()
    auth1 = AuthManager(cfg1, cfg1.token_cache_path, now_fn=clock1.wall_time, sleep_fn=clock1.sleep)
    auth1.set_manual_token("TOK_B1")
    lim1 = ThreeTierRateLimiter(cfg1, db1, monotonic_fn=clock1.monotonic, now_fn=clock1.wall_time, sleep_fn=clock1.sleep)

    with db1, respx.mock(assert_all_called=True) as mock1:
        r1 = mock1.get(URL_EXPIRED_CANDLES).mock(side_effect=httpx.ReadTimeout("heavy 99d timeout"))
        async with FyersDataClient(cfg1, auth1, lim1, max_retries=5, sleep_fn=clock1.sleep, jitter_fn=lambda a, b: 0.0) as cli1:
            res_big = await cli1.get_expired_candles(
                "NSE:NIFTY26NOV26000CE",
                "2026-08-17",
                "2026-11-23",
                include_greeks=True,
                resolution="1",
                max_read_timeout_retries=1,
            )
    assert res_big.status == ErrorClass.TRANSIENT and res_big.is_timeout is True
    assert r1.call_count == 2
    assert cli1._consecutive_upstream_failures == 0
    assert cli1._breaker_state == "CLOSED"

    # 2. 3 distinct upstream failures trip [UPSTREAM_WAIT] (60 -> 180 -> 300s), single-flight probe + paced ramp
    clock2 = rl_test_mod.FakeClock(datetime(2026, 12, 23, 0, 35, 0, tzinfo=IST_TZ))
    cfg2 = _make_config(tmp_path / "b2", max_concurrency=6, rate_limit_per_sec=4, rate_limit_per_min=200)
    db2 = StateDB(cfg2.db_path)
    db2.init_schema()
    auth2 = AuthManager(cfg2, cfg2.token_cache_path, now_fn=clock2.wall_time, sleep_fn=clock2.sleep)
    auth2.set_manual_token("TOK_B2")
    lim2 = ThreeTierRateLimiter(cfg2, db2, monotonic_fn=clock2.monotonic, now_fn=clock2.wall_time, sleep_fn=clock2.sleep)

    # Probe attempts: call 1, 2 -> ConnectError; call 3 trips 60s; call 4 (half-open #1) fails -> 180s;
    # call 5 (half-open #2) fails -> 300s; call 6+ (half-open #3 & siblings) succeed!
    call_counter = 0
    success_timestamps: list[float] = []

    with db2, caplog.at_level(logging.INFO), respx.mock(assert_all_called=False) as mock2:
        def _outage_seq(_req: httpx.Request) -> httpx.Response:
            nonlocal call_counter
            call_counter += 1
            if call_counter <= 5:
                raise httpx.ConnectError(f"upstream down #{call_counter}")
            success_timestamps.append(clock2.monotonic())
            return httpx.Response(200, json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-12-31"], "options": []}}})

        mock2.get(URL_EXPIRY_DATES).mock(side_effect=_outage_seq)
        async with FyersDataClient(cfg2, auth2, lim2, max_retries=0, sleep_fn=clock2.sleep) as cli2:
            # Exhaust 2 distinct failures first -> breaker still CLOSED (returns TRANSIENT cleanly)
            r_1 = await cli2.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31")
            r_2 = await cli2.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31")
            assert r_1[0] == ErrorClass.TRANSIENT and r_2[0] == ErrorClass.TRANSIENT
            assert cli2._consecutive_upstream_failures == 2

            # Now launch 5 concurrent calls: call #3 trips 60s -> half-open probe escalates 180s -> 300s -> recovers!
            # Siblings wait quietly and all 5 succeed once probe recovers without marking anything FAILED.
            t_start = clock2.monotonic()
            results5 = await asyncio.gather(
                *(cli2.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31") for _ in range(5))
            )
            elapsed_virtual = clock2.monotonic() - t_start

    assert all(r[0] == ErrorClass.SUCCESS for r in results5)
    assert elapsed_virtual >= 60.0 + 180.0 + 300.0 - 1e-6
    assert cli2._breaker_state == "CLOSED" and cli2._consecutive_upstream_failures == 0
    # Zero PAUSE file written and zero 429 strikes recorded
    assert lim2.pause_file_reason() is None
    assert lim2.daily_rate_limit_hits == 0
    # Released siblings must still pass sequentially through ThreeTierRateLimiter (>= 250ms apart)
    assert len(success_timestamps) == 5
    assert all((success_timestamps[i] - success_timestamps[i - 1]) >= 0.25 - 1e-9 for i in range(1, 5))
    wait_logs = [r.message for r in caplog.records if "[UPSTREAM_WAIT]" in r.message]
    assert any("sleep=60s" in m for m in wait_logs)
    assert any("sleep=180s" in m for m in wait_logs)
    assert any("sleep=300s" in m for m in wait_logs)

    # 3. Critical interrupt safety during [UPSTREAM_WAIT]: stop_event, PAUSE, market blackout, auth window
    for mode in ("shutdown", "pause", "blackout", "auth_window"):
        start_dt = {
            "shutdown": datetime(2026, 12, 23, 0, 40, 0, tzinfo=IST_TZ),
            "pause": datetime(2026, 12, 23, 0, 40, 0, tzinfo=IST_TZ),
            "blackout": datetime(2026, 12, 23, 8, 50, 1, tzinfo=IST_TZ),
            "auth_window": datetime(2026, 12, 23, 6, 29, 0, tzinfo=IST_TZ),
        }[mode]
        clk_m = rl_test_mod.FakeClock(start_dt)
        cfg_m = _make_config(tmp_path / f"int_{mode}", max_concurrency=4, rate_limit_per_sec=4, rate_limit_per_min=200)
        db_m = StateDB(cfg_m.db_path)
        db_m.init_schema()
        auth_m = AuthManager(cfg_m, cfg_m.token_cache_path, now_fn=clk_m.wall_time, sleep_fn=clk_m.sleep)
        auth_m.set_manual_token("TOK_M")
        lim_m = ThreeTierRateLimiter(cfg_m, db_m, monotonic_fn=clk_m.monotonic, now_fn=clk_m.wall_time, sleep_fn=clk_m.sleep)
        stop_ev = asyncio.Event()

        with db_m:
            cli_m = FyersDataClient(
                cfg_m,
                auth_m,
                lim_m,
                stop_event=stop_ev,
                ignore_market_hours=False,
                sleep_fn=clk_m.sleep,
            )
            # Pre-put breaker OPEN for 300s
            cli_m._breaker_state = "OPEN"
            cli_m._breaker_cooldown_until = clk_m.monotonic() + 300.0
            cli_m._consecutive_upstream_failures = 3

            async def _trigger_interrupt() -> None:
                if mode == "shutdown":
                    stop_ev.set()
                elif mode == "pause":
                    lim_m.write_pause_file("Manual PAUSE during outage")

            await _trigger_interrupt()
            expected_exc = {
                "shutdown": UpstreamShutdownError,
                "pause": PipelinePausedError,
                "blackout": UpstreamWindowYieldError,
                "auth_window": UpstreamWindowYieldError,
            }[mode]
            with pytest.raises(expected_exc):
                await cli_m.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31")
            await cli_m.aclose()


@pytest.mark.asyncio
async def test_stream_error_rotates_pool_presplit_logs_warning_and_consume_clears_payload(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = _make_config(tmp_path, max_concurrency=4, rate_limit_per_sec=8, rate_limit_per_min=400)
    db = StateDB(cfg.db_path)
    db.init_schema()
    clk = FakeClock(datetime(2026, 12, 23, 18, 0, tzinfo=IST_TZ))
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clk.wall_time, sleep_fn=clk.backoff_sleep)
    auth.set_manual_token("TOK_STREAM")
    lim = ThreeTierRateLimiter(cfg, db, monotonic_fn=clk.monotonic, now_fn=clk.wall_time, sleep_fn=clk.limiter_sleep)

    with db:
        client = FyersDataClient(
            cfg,
            auth,
            lim,
            sleep_fn=clk.backoff_sleep,
            jitter_fn=lambda a, b: 0.0,
            max_retries=2,
            rotation_cooldown_sec=0.0,
        )
        attempts = 0
        with respx.mock(assert_all_called=False) as mock:
            def _handle_stream(request: httpx.Request) -> httpx.Response:
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    raise httpx.StreamClosed()
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "columns": ["timestamp", "open", "high", "low", "close", "volume"],
                        "candles": [[1700000000, 100.0, 101.0, 99.0, 100.5, 50]],
                    },
                )

            mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_handle_stream)
            async with client:
                res = await client.get_expired_candles(
                    "NSE:NIFTY25DEC22000CE", "2025-12-01", "2025-12-30", include_greeks=False
                )
                assert res.status == ErrorClass.SUCCESS
                assert len(res.rows) == 1
                assert client._rotation_count == 1

        # Pre-split max_read_timeout_retries=1 logs WARNING (never ERROR) when timing out
        client2 = FyersDataClient(
            cfg,
            auth,
            lim,
            sleep_fn=clk.backoff_sleep,
            jitter_fn=lambda a, b: 0.0,
            max_retries=2,
        )
        with respx.mock(assert_all_called=False) as mock2:
            mock2.get(URL_EXPIRED_CANDLES).mock(side_effect=httpx.ReadTimeout("slow chunk"))
            caplog.clear()
            with caplog.at_level(logging.WARNING):
                async with client2:
                    t_res = await client2.get_expired_candles(
                        "NSE:NIFTY25DEC22000CE",
                        "2025-11-16",
                        "2025-12-30",
                        include_greeks=False,
                        max_read_timeout_retries=1,
                    )
            assert t_res.status == ErrorClass.TRANSIENT and t_res.is_timeout is True
            assert not any(r.levelno >= logging.ERROR for r in caplog.records)
            assert any("fast split threshold" in r.message for r in caplog.records)

        # consume=True clears raw candle payload while returning canonical tuple rows
        raw_payload = {
            "s": "ok",
            "columns": ["timestamp", "open", "high", "low", "close", "volume"],
            "candles": [(1700000000, 10.0, 11.0, 9.0, 10.5, 25)],
        }
        # Test with list-based raw payload (standard JSON output)
        json_payload = {
            "s": "ok",
            "columns": ["timestamp", "open", "high", "low", "close", "volume"],
            "candles": [[1700000000, 10.0, 11.0, 9.0, 10.5, 25]],
        }
        parsed = FyersDataClient.parse_candle_payload(json_payload, consume=True)
        assert parsed.status == ErrorClass.SUCCESS and len(parsed.rows) == 1
        assert json_payload == {}
        assert raw_payload["candles"]  # unused untouched fixture check


def test_standard_plan_classifier_boundaries() -> None:
    assert is_standard_plan_fallback(-360, "You've reached the Standard plan limit of 50 requests/minute.")
    assert is_standard_plan_fallback(-429, "Upgrade to FYERS Prime for higher API limits")
    assert is_standard_plan_fallback(-50, "Standard plan limit exceeded; upgrade to FYERS Prime", status_code=400)
    assert is_standard_plan_fallback(None, "Standard plan limit reached", status_code=429)

    assert classify_fyers_response(
        400,
        {"s": "error", "code": -50, "message": "Upgrade to FYERS Prime to access >2 years"},
    )[0] == ErrorClass.RATE_LIMITED

    # Genuine Prime rate-limit / genuine -50 invalid symbol stay on existing paths
    assert not is_standard_plan_fallback(-360, "Prime plan limit exceeded")
    assert not is_standard_plan_fallback(-429, "Too many requests")
    assert not is_standard_plan_fallback(-50, "Invalid symbol requested")
    assert classify_fyers_response(422, {"s": "error", "code": -50, "message": "Invalid symbol"})[0] == ErrorClass.PERMANENT_INVALID


@pytest.mark.asyncio
async def test_plan_wait_coalescing_backoff_single_flight_probe_recovery_and_exhaustion(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import tests.test_rate_limiter as rl_test_mod

    # Verify canonical schedule constants match 10m -> 20m -> 30m -> 60m -> 60m -> 60m
    assert PLAN_WAIT_BACKOFF_TIERS_SEC == (600.0, 1200.0, 1800.0, 3600.0, 3600.0, 3600.0)
    assert PRIME_PROBE_SYMBOL == "NSE:NIFTY23DECFUT"
    assert PRIME_PROBE_DATE == "2023-12-28"

    # Case A: 6 concurrent workers hit Standard limit (5 minute-limit + 1 daily-limit) ->
    # only 1 strike recorded, sleep 600s -> 1200s -> 1800s in <=1.5s slices, 3 single-flight probes
    # (first 2 rejected with 0 strikes, 3rd returns 200 OK), then smooth rate-limited release!
    clk = rl_test_mod.FakeClock(datetime(2026, 12, 24, 2, 41, 0, tzinfo=IST_TZ))
    cfg = _make_config(tmp_path / "rec", max_concurrency=6, rate_limit_per_sec=4, rate_limit_per_min=200)
    db = StateDB(cfg.db_path)
    db.init_schema()
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clk.wall_time, sleep_fn=clk.sleep)
    auth.set_manual_token("TOK_0003")
    lim = ThreeTierRateLimiter(cfg, db, monotonic_fn=clk.monotonic, now_fn=clk.wall_time, sleep_fn=clk.sleep)

    sleeps_seen: list[float] = []

    async def _tracked_sleep(sec: float) -> None:
        sleeps_seen.append(sec)
        await clk.sleep(sec)

    probe_calls: list[tuple[dict[str, str], float]] = []
    worker_resume_times: list[float] = []
    in_flight_ready = asyncio.Event()
    in_flight_count = 0
    prime_restored = False

    with db, caplog.at_level(logging.INFO), respx.mock(assert_all_called=False) as mock:
        def _candles_handler(request: httpx.Request) -> httpx.Response:
            nonlocal prime_restored
            qs = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
            assert qs.get("symbol") == PRIME_PROBE_SYMBOL
            assert "include_greeks" not in qs
            assert qs["range_from"] == PRIME_PROBE_DATE and qs["range_to"] == PRIME_PROBE_DATE
            assert qs["resolution"] == "1"
            probe_calls.append((qs, clk.monotonic()))
            idx = len(probe_calls)
            if idx == 1:
                return httpx.Response(
                    400,
                    json={"s": "error", "code": -50, "message": "Upgrade to FYERS Prime for >2y history"},
                )
            if idx == 2:
                return httpx.Response(
                    400,
                    json={"s": "error", "code": -360, "message": "You've reached the Standard plan limit of 5,000 requests/day."},
                )
            prime_restored = True
            return httpx.Response(
                200,
                json={
                    "s": "ok",
                    "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                    "candles": [[1703735100, 21700.0, 21710.0, 21695.0, 21705.0, 500, 12000]],
                },
            )

        async def _exp_handler(_request: httpx.Request) -> httpx.Response:
            nonlocal in_flight_count
            if prime_restored:
                worker_resume_times.append(clk.monotonic())
                return httpx.Response(200, json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-12-31"], "options": []}}})
            in_flight_count += 1
            my_slot = in_flight_count
            if my_slot >= 6:
                in_flight_ready.set()
            await in_flight_ready.wait()
            if my_slot <= 5:
                return httpx.Response(
                    400,
                    json={"s": "error", "code": -360, "message": "You've reached the Standard plan limit of 50 requests/minute. Upgrade to FYERS Prime."},
                )
            await asyncio.sleep(0)
            return httpx.Response(
                400,
                json={"s": "error", "code": -360, "message": "You've reached the Standard plan limit of 5,000 requests/day. Upgrade to FYERS Prime."},
            )

        mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_candles_handler)
        mock.get(URL_EXPIRY_DATES).mock(side_effect=_exp_handler)

        t0 = clk.monotonic()
        async with FyersDataClient(cfg, auth, lim, sleep_fn=_tracked_sleep, ignore_market_hours=True) as client:
            results = await asyncio.gather(
                *(client.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31") for _ in range(6))
            )
            elapsed = clk.monotonic() - t0

    assert all(r[0] == ErrorClass.SUCCESS and r[1] == ["2026-12-31"] for r in results)
    assert lim.daily_rate_limit_hits == 1
    assert lim.pause_file_reason() is None
    assert len(probe_calls) == 3
    assert len(worker_resume_times) == 6
    assert all((worker_resume_times[i] - worker_resume_times[i - 1]) >= (1.0 / 4.0) - 1e-9 for i in range(1, 6))
    # Sleeps strictly <= 1.5s per slice, totaling at least 600 + 1200 + 1800 = 3600s before recovery!
    assert sleeps_seen and all(s <= 1.5 + 1e-9 for s in sleeps_seen)
    assert elapsed >= 600.0 + 1200.0 + 1800.0 - 1e-6
    assert any("[PLAN_WAIT]" in r.message for r in caplog.records)
    assert any("[PLAN_RECOVERED]" in r.message for r in caplog.records)

    # Case B: All 6 probes rejected (10m+20m+30m+60m+60m+60m = 14,400s) -> writes PAUSE cleanly, 1 strike total
    clk_ex = rl_test_mod.FakeClock(datetime(2026, 12, 24, 1, 0, 0, tzinfo=IST_TZ))
    cfg_ex = _make_config(tmp_path / "ex", max_concurrency=3, rate_limit_per_sec=4, rate_limit_per_min=200)
    db_ex = StateDB(cfg_ex.db_path)
    db_ex.init_schema()
    auth_ex = AuthManager(cfg_ex, cfg_ex.token_cache_path, now_fn=clk_ex.wall_time, sleep_fn=clk_ex.sleep)
    auth_ex.set_manual_token("TOK_EX")
    lim_ex = ThreeTierRateLimiter(cfg_ex, db_ex, monotonic_fn=clk_ex.monotonic, now_fn=clk_ex.wall_time, sleep_fn=clk_ex.sleep)

    with db_ex, respx.mock(assert_all_called=False) as mock_ex:
        mock_ex.get(URL_EXPIRY_DATES).mock(
            return_value=httpx.Response(
                400,
                json={"s": "error", "code": -360, "message": "You've reached the Standard plan limit of 50 requests/minute. Upgrade to FYERS Prime."},
            )
        )
        probe_ex = mock_ex.get(URL_EXPIRED_CANDLES).mock(
            return_value=httpx.Response(
                400,
                json={"s": "error", "code": -360, "message": "Standard plan limit of 5,000 requests/day. Upgrade to FYERS Prime."},
            )
        )
        async with FyersDataClient(cfg_ex, auth_ex, lim_ex, sleep_fn=clk_ex.sleep, ignore_market_hours=True) as cli_ex:
            t_start_ex = clk_ex.monotonic()
            outcomes_ex = await asyncio.gather(
                *(cli_ex.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31") for _ in range(3)),
                return_exceptions=True,
            )
            elapsed_ex = clk_ex.monotonic() - t_start_ex

    assert all(isinstance(o, PipelinePausedError) for o in outcomes_ex)
    assert probe_ex.call_count == 6
    assert lim_ex.daily_rate_limit_hits == 1
    assert elapsed_ex >= 14400.0 - 1e-6
    assert "FYERS Prime not restored after 6" in (lim_ex.pause_file_reason() or "")

    # Case C: Pre-probe 06:30 IST token staleness refresh + blackout / SIGTERM interrupt respect inside [PLAN_WAIT]
    clk_tok = rl_test_mod.FakeClock(datetime(2026, 12, 24, 6, 25, 0, tzinfo=IST_TZ))
    cfg_tok = _make_config(tmp_path / "tok_probe", max_concurrency=2, rate_limit_per_sec=4, rate_limit_per_min=200)
    db_tok = StateDB(cfg_tok.db_path)
    db_tok.init_schema()
    auth_tok = AuthManager(cfg_tok, cfg_tok.token_cache_path, now_fn=clk_tok.wall_time, sleep_fn=clk_tok.sleep)
    auth_tok.set_manual_token("PRE_0630_MANUAL")
    lim_tok = ThreeTierRateLimiter(cfg_tok, db_tok, monotonic_fn=clk_tok.monotonic, now_fn=clk_tok.wall_time, sleep_fn=clk_tok.sleep)

    with db_tok, respx.mock(assert_all_called=False) as mock_tok:
        _register_totp_routes(mock_tok, cfg_tok, "POST_0630_FRESH")
        saw_auth_hdrs: list[str] = []

        def _exp_tok(req: httpx.Request) -> httpx.Response:
            tok_used = req.headers.get("Authorization", "")
            saw_auth_hdrs.append(tok_used)
            if "PRE_0630_MANUAL" in tok_used:
                return httpx.Response(
                    400,
                    json={"s": "error", "code": -360, "message": "Standard plan limit of 50 requests/minute."},
                )
            return httpx.Response(200, json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-12-31"], "options": []}}})

        def _probe_tok(req: httpx.Request) -> httpx.Response:
            saw_auth_hdrs.append(req.headers.get("Authorization", ""))
            return httpx.Response(
                200,
                json={
                    "s": "ok",
                    "columns": ["timestamp", "open", "high", "low", "close", "volume"],
                    "candles": [[1703735100, 21700.0, 21710.0, 21695.0, 21705.0, 500]],
                },
            )

        mock_tok.get(URL_EXPIRY_DATES).mock(side_effect=_exp_tok)
        mock_tok.get(URL_EXPIRED_CANDLES).mock(side_effect=_probe_tok)

        # After 10m sleep (06:25 -> 06:35 IST >= 06:30 IST), probe MUST refresh stale token before probing!
        async with FyersDataClient(cfg_tok, auth_tok, lim_tok, sleep_fn=clk_tok.sleep, ignore_market_hours=True) as cli_tok:
            res_tok = await cli_tok.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31")
            assert res_tok[0] == ErrorClass.SUCCESS
            assert any("POST_0630_FRESH" in h for h in saw_auth_hdrs)

            # Blackout & SIGTERM yield respect inside [PLAN_WAIT]
            clk_tok.wall = datetime(2026, 12, 24, 8, 50, 5, tzinfo=IST_TZ).timestamp()
            cli_tok._ignore_market_hours = False
            cli_tok._plan_state = "OPEN"
            cli_tok._plan_cooldown_until = clk_tok.monotonic() + 600.0
            with pytest.raises(UpstreamWindowYieldError):
                await cli_tok._enter_plan_gate()

            stop_ev = asyncio.Event()
            cli_tok.bind_runtime(stop_event=stop_ev, ignore_market_hours=True)
            stop_ev.set()
            with pytest.raises(UpstreamShutdownError):
                await cli_tok._enter_plan_gate()


@pytest.mark.asyncio
async def test_timeout_wave_circuit_breaker_rotation_and_recovery_hysteresis(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import tests.test_rate_limiter as rl_test_mod

    # Part 1: Hysteresis prevents 1 cached NO_DATA from wiping CLOSED failures or logging false [UPSTREAM_RECOVERED]
    clk = rl_test_mod.FakeClock(datetime(2026, 12, 25, 14, 28, 0, tzinfo=IST_TZ))
    cfg = _make_config(tmp_path / "hyst", max_concurrency=4, rate_limit_per_sec=9, rate_limit_per_min=490)
    db = StateDB(cfg.db_path)
    db.init_schema()
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clk.wall_time, sleep_fn=clk.sleep)
    auth.set_manual_token("TOK_HYST")
    lim = ThreeTierRateLimiter(cfg, db, monotonic_fn=clk.monotonic, now_fn=clk.wall_time, sleep_fn=clk.sleep)

    seq_calls = 0
    with db, caplog.at_level(logging.INFO), respx.mock(assert_all_called=False) as mock:
        def _hyst_handler(_req: httpx.Request) -> httpx.Response:
            nonlocal seq_calls
            seq_calls += 1
            if seq_calls in (1, 2):
                raise httpx.ConnectError(f"fail #{seq_calls}")
            if seq_calls == 3:
                return httpx.Response(200, json={"s": "no_data", "candles": []})
            if seq_calls == 4:
                raise httpx.ConnectError("fail #3 trips breaker")
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": ["2026-12-31"], "options": []}}},
            )

        mock.get(URL_EXPIRY_DATES).mock(side_effect=_hyst_handler)
        async with FyersDataClient(
            cfg, auth, lim, max_retries=0, rotation_cooldown_sec=0.0, sleep_fn=clk.sleep, ignore_market_hours=True
        ) as cli:
            assert (await cli.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31"))[0] == ErrorClass.TRANSIENT
            assert (await cli.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31"))[0] == ErrorClass.TRANSIENT
            # 1 lucky NO_DATA must NOT clear failure count to 0 or emit [UPSTREAM_RECOVERED]
            assert (await cli.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31"))[0] == ErrorClass.NO_DATA
            assert cli._consecutive_upstream_failures == 2
            assert not any("[UPSTREAM_RECOVERED]" in r.message for r in caplog.records)

            # 3rd ConnectError immediately trips OPEN 60s -> half-open recovers -> real [UPSTREAM_RECOVERED]
            res4 = await cli.get_expiry_dates("NSE:NIFTY50-INDEX", "2026-12-01", "2026-12-31")
            assert res4[0] == ErrorClass.SUCCESS
            assert cli._breaker_state == "CLOSED" and cli._consecutive_upstream_failures == 0
            assert any("[UPSTREAM_WAIT]" in r.message for r in caplog.records)
            assert any("[UPSTREAM_RECOVERED]" in r.message for r in caplog.records)

    # Part 2: Sustained global >14d ReadTimeout wave (6 yields) rotates pool + trips [UPSTREAM_WAIT]
    clk2 = rl_test_mod.FakeClock(datetime(2026, 12, 25, 14, 49, 0, tzinfo=IST_TZ))
    cfg2 = _make_config(tmp_path / "wave", max_concurrency=6, rate_limit_per_sec=9, rate_limit_per_min=490)
    db2 = StateDB(cfg2.db_path)
    db2.init_schema()
    auth2 = AuthManager(cfg2, cfg2.token_cache_path, now_fn=clk2.wall_time, sleep_fn=clk2.sleep)
    auth2.set_manual_token("TOK_WAVE")
    lim2 = ThreeTierRateLimiter(cfg2, db2, monotonic_fn=clk2.monotonic, now_fn=clk2.wall_time, sleep_fn=clk2.sleep)

    wave_calls = 0
    caplog.clear()
    with db2, caplog.at_level(logging.INFO), respx.mock(assert_all_called=False) as mock2:
        def _wave_handler(_req: httpx.Request) -> httpx.Response:
            nonlocal wave_calls
            wave_calls += 1
            # First 5 chunks x 2 attempts = 10 calls; 6th chunk x 2 attempts = calls 11,12 (trips OPEN 60s);
            # Call 13 is single-flight probe -> succeeds cleanly and releases chunk #6 retry (call 14)!
            if wave_calls <= 12:
                raise httpx.ReadTimeout(f"slow 45d wave #{wave_calls}")
            return httpx.Response(
                200,
                json={
                    "s": "ok",
                    "columns": ["timestamp", "open", "high", "low", "close", "volume"],
                    "candles": [[1700000000, 100.0, 101.0, 99.0, 100.5, 50]],
                },
            )

        mock2.get(URL_EXPIRED_CANDLES).mock(side_effect=_wave_handler)
        async with FyersDataClient(
            cfg2,
            auth2,
            lim2,
            max_retries=5,
            rotation_cooldown_sec=0.0,
            sleep_fn=clk2.sleep,
            jitter_fn=lambda a, b: 0.0,
            ignore_market_hours=True,
        ) as cli2:
            for _ in range(5):
                r_yield = await cli2.get_expired_candles(
                    "NSE:BANKNIFTY2342041700PE",
                    "2023-03-07",
                    "2023-04-20",
                    include_greeks=False,
                    max_read_timeout_retries=1,
                )
                assert r_yield.status == ErrorClass.TRANSIENT and r_yield.is_timeout is True

            assert cli2._rotation_count >= 1
            assert cli2._breaker_state == "CLOSED"

            # 6th consecutive splittable timeout yield trips timeout_wave [UPSTREAM_WAIT] and recovers cleanly!
            r_6 = await cli2.get_expired_candles(
                "NSE:BANKNIFTY2342041700PE",
                "2023-03-07",
                "2023-04-20",
                include_greeks=False,
                max_read_timeout_retries=1,
            )
            assert r_6.status == ErrorClass.SUCCESS and len(r_6.rows) == 1
            assert cli2._breaker_state == "CLOSED"
            assert any("timeout_wave_ReadTimeout" in r.message for r in caplog.records)
            assert lim2.pause_file_reason() is None
            assert lim2.daily_rate_limit_hits == 0


@pytest.mark.asyncio
async def test_half_open_lightweight_1d_probe_unblocks_heavy_chunk_and_scales_wave(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import tests.test_rate_limiter as rl_test_mod

    # Part 1: OPEN -> HALF_OPEN fires lightweight 1D no-Greeks probe (NOT heavy 45d chunk)
    clk = rl_test_mod.FakeClock(datetime(2026, 12, 28, 22, 27, 35, tzinfo=IST_TZ))
    data_root = tmp_path / "hp1" / "data"
    (data_root / "state").mkdir(parents=True, exist_ok=True)
    cfg = AppConfig(
        fyers_client_id="XY12345",
        fyers_app_id="APP1234567-100",
        fyers_secret_key="SUPERSECRET999",
        fyers_redirect_uri="http://127.0.0.1:8080/callback",
        fyers_pin="1234",
        fyers_totp_key="JBSWY3DPEHPK3PXP",
        data_root=data_root,
        max_concurrency=12,
        rate_limit_per_sec=7,
        rate_limit_per_min=420,
        progress_log_interval_sec=60,
        idle_log_interval_sec=1800,
        use_http2=False,
    )
    db = StateDB(cfg.db_path)
    db.init_schema()
    auth = AuthManager(cfg, cfg.token_cache_path, now_fn=clk.wall_time, sleep_fn=clk.sleep)
    auth.set_manual_token("TOK_HP")
    lim = ThreeTierRateLimiter(cfg, db, monotonic_fn=clk.monotonic, now_fn=clk.wall_time, sleep_fn=clk.sleep)

    seen_calls: list[dict[str, str]] = []
    caplog.clear()
    with db, caplog.at_level(logging.INFO), respx.mock(assert_all_called=False) as mock:
        def _heavy_45d_always_slow(req: httpx.Request) -> httpx.Response:
            qs = {k: v[0] for k, v in parse_qs(urlparse(str(req.url)).query).items()}
            seen_calls.append(qs)
            if qs.get("resolution") == "1D":
                return httpx.Response(200, json={"s": "no_data", "candles": []})
            raise httpx.ReadTimeout("45d Greeks payload too heavy")

        mock.get(URL_EXPIRED_CANDLES).mock(side_effect=_heavy_45d_always_slow)
        async with FyersDataClient(
            cfg,
            auth,
            lim,
            max_retries=5,
            rotation_cooldown_sec=0.0,
            sleep_fn=clk.sleep,
            jitter_fn=lambda a, b: 0.0,
            ignore_market_hours=True,
        ) as cli:
            cli._breaker_state = "OPEN"
            cli._breaker_tier = 2
            cli._breaker_cooldown_until = clk.monotonic() + 300.0
            cli._breaker_last_log_mono = clk.monotonic()
            cli._consecutive_upstream_failures = 5
            assert cli.is_waiting_gate is True

            res = await cli.get_expired_candles(
                "NSE:HAVELLS26OCT1150CE",
                "2026-09-13",
                "2026-10-27",
                include_greeks=True,
                resolution="1",
                max_read_timeout_retries=1,
            )

    assert res.status == ErrorClass.TRANSIENT and res.is_timeout is True
    assert cli.is_waiting_gate is False
    assert cli._breaker_state == "CLOSED" and cli._consecutive_upstream_failures == 0
    # Call 0 MUST be lightweight 1D no-Greeks probe; calls 1..2 MUST be 45d retry (yielding to split)
    assert len(seen_calls) == 3
    assert seen_calls[0]["resolution"] == "1D"
    assert seen_calls[0]["range_from"] == "2026-10-27"
    assert seen_calls[0]["range_to"] == "2026-10-27"
    assert "include_greeks" not in seen_calls[0]
    assert seen_calls[1]["resolution"] == "1" and "include_greeks" in seen_calls[1]
    assert seen_calls[2]["resolution"] == "1" and "include_greeks" in seen_calls[2]
    # 300s wait respects idle_log_interval_sec=1800 -> zero periodic [UPSTREAM_WAIT] countdown spam
    assert [r.message for r in caplog.records if "[UPSTREAM_WAIT]" in r.message] == []
    assert any("[UPSTREAM_RECOVERED]" in r.message for r in caplog.records)

    # Part 2: At max_concurrency=12, isolated timeouts never accumulate across successes & wave threshold scales to 16
    clk2 = rl_test_mod.FakeClock(datetime(2026, 12, 28, 22, 40, 0, tzinfo=IST_TZ))
    cfg2 = _make_config(tmp_path / "hp2", max_concurrency=12, rate_limit_per_sec=7, rate_limit_per_min=420)
    db2 = StateDB(cfg2.db_path)
    db2.init_schema()
    auth2 = AuthManager(cfg2, cfg2.token_cache_path, now_fn=clk2.wall_time, sleep_fn=clk2.sleep)
    auth2.set_manual_token("TOK_HP2")
    lim2 = ThreeTierRateLimiter(cfg2, db2, monotonic_fn=clk2.monotonic, now_fn=clk2.wall_time, sleep_fn=clk2.sleep)

    phase = {"mode": "timeout"}
    with db2, respx.mock(assert_all_called=False) as mock2:
        def _intermittent(_req: httpx.Request) -> httpx.Response:
            if phase["mode"] == "timeout":
                raise httpx.ReadTimeout("intermittent 45d")
            return httpx.Response(
                200,
                json={
                    "s": "ok",
                    "columns": ["timestamp", "open", "high", "low", "close", "volume"],
                    "candles": [[1700000000, 100.0, 101.0, 99.0, 100.5, 50]],
                },
            )

        mock2.get(URL_EXPIRED_CANDLES).mock(side_effect=_intermittent)
        async with FyersDataClient(
            cfg2,
            auth2,
            lim2,
            max_retries=5,
            rotation_cooldown_sec=0.0,
            sleep_fn=clk2.sleep,
            jitter_fn=lambda a, b: 0.0,
            ignore_market_hours=True,
        ) as cli2:
            # 10 batches of (2 timeout yields -> 1 clean response): must NOT trip wave breaker (16) or rotate early
            for _ in range(10):
                phase["mode"] = "timeout"
                for _ in range(2):
                    ry = await cli2.get_expired_candles(
                        "NSE:HAVELLS26OCT1150CE",
                        "2026-09-13",
                        "2026-10-27",
                        include_greeks=True,
                        max_read_timeout_retries=1,
                    )
                    assert ry.status == ErrorClass.TRANSIENT and ry.is_timeout is True
                phase["mode"] = "ok"
                rok = await cli2.get_expired_candles(
                    "NSE:HAVELLS26OCT1150CE",
                    "2026-09-28",
                    "2026-10-27",
                    include_greeks=True,
                    max_read_timeout_retries=1,
                )
                assert rok.status == ErrorClass.SUCCESS
                assert cli2._breaker_state == "CLOSED"
                assert cli2._consecutive_splittable_timeouts == 0

            # Now 16 consecutive splittable timeout yields (12 concurrency + 4) DO trip [UPSTREAM_WAIT] cleanly
            phase["mode"] = "timeout"
            for _ in range(15):
                ry = await cli2.get_expired_candles(
                    "NSE:HAVELLS26OCT1150CE",
                    "2026-09-13",
                    "2026-10-27",
                    include_greeks=True,
                    max_read_timeout_retries=1,
                )
                assert ry.status == ErrorClass.TRANSIENT and ry.is_timeout is True
            assert cli2._breaker_state == "CLOSED"

            # 16th consecutive chunk (2 attempts fail -> wave triggers 60s OPEN -> 1D probe succeeds -> chunk succeeds)
            cnt16 = 0

            def _handler16(req: httpx.Request) -> httpx.Response:
                nonlocal cnt16
                cnt16 += 1
                if cnt16 <= 2:
                    raise httpx.ReadTimeout("16th chunk wave trigger")
                return httpx.Response(
                    200,
                    json={
                        "s": "ok",
                        "columns": ["timestamp", "open", "high", "low", "close", "volume"],
                        "candles": [[1700000000, 100.0, 101.0, 99.0, 100.5, 50]],
                    },
                )

            mock2.get(URL_EXPIRED_CANDLES).mock(side_effect=_handler16)
            r16 = await cli2.get_expired_candles(
                "NSE:HAVELLS26OCT1150CE",
                "2026-09-13",
                "2026-10-27",
                include_greeks=True,
                max_read_timeout_retries=1,
            )
            assert r16.status == ErrorClass.SUCCESS and cnt16 == 4
            assert cli2._breaker_state == "CLOSED"


