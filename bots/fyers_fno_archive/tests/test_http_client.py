"""Offline unit tests for Step 5: FyersDataClient, error classifier, retries, and dynamic candle parsing."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import logging
import math
from pathlib import Path
from typing import Any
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
    URL_EXPIRED_CANDLES,
    URL_EXPIRED_CONTRACTS,
    URL_EXPIRY_DATES,
    FyersDataClient,
    ParsedCandles,
    classify_fyers_response,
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
            assert client.http_client.timeout.read == 25.0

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
