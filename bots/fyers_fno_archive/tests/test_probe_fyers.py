"""Offline tests for Step 0 (scripts/probe_fyers.py) using respx + pytest tmp_path."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx
import pyotp
import pytest
import respx

from scripts import probe_fyers


def _write_test_env(env_path: Path, app_id: str = "TESTAPP123-100") -> dict[str, str]:
    totp_secret = pyotp.random_base32()
    values = {
        "FYERS_CLIENT_ID": "XY99999",
        "FYERS_APP_ID": app_id,
        "FYERS_SECRET_KEY": "SUPERSECRETKEY",
        "FYERS_REDIRECT_URI": "http://127.0.0.1:8080/callback",
        "FYERS_PIN": "4321",
        "FYERS_TOTP_KEY": totp_secret,
        "DATA_ROOT": str(env_path.parent / "data"),
        "USE_HTTP2": "true",
    }
    env_path.write_text("\n".join(f"{k}={v}" for k, v in values.items()) + "\n", encoding="utf-8")
    return values


def _clear_fyers_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in (
        "FYERS_CLIENT_ID",
        "FYERS_APP_ID",
        "FYERS_SECRET_KEY",
        "FYERS_REDIRECT_URI",
        "FYERS_PIN",
        "FYERS_TOTP_KEY",
        "DATA_ROOT",
        "USE_HTTP2",
    ):
        monkeypatch.delenv(key, raising=False)


def _mock_totp_success(
    router: respx.MockRouter,
    env_vals: dict[str, str],
    *,
    captured_requests: list[tuple[str, dict[str, Any]]] | None = None,
) -> None:
    def _record(name: str, request: httpx.Request) -> dict[str, Any]:
        body = json.loads(request.content.decode("utf-8"))
        if captured_requests is not None:
            captured_requests.append((name, body))
        return body

    def handle_send_otp(request: httpx.Request) -> httpx.Response:
        _record("send_otp", request)
        return httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "REQ_KEY_1"})

    def handle_verify_otp(request: httpx.Request) -> httpx.Response:
        _record("verify_otp", request)
        return httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "REQ_KEY_2"})

    def handle_verify_pin(request: httpx.Request) -> httpx.Response:
        _record("verify_pin", request)
        return httpx.Response(200, json={"s": "ok", "code": 200, "data": {"access_token": "SESSION_TOK_SECRET"}})

    def handle_token(request: httpx.Request) -> httpx.Response:
        _record("token", request)
        assert request.headers["Authorization"] == "Bearer SESSION_TOK_SECRET"
        return httpx.Response(
            200,
            json={
                "s": "ok",
                "code": 200,
                "Url": "http://127.0.0.1:8080/callback?s=ok&code=200&auth_code=AUTH_CODE_SECRET&state=pipeline",
            },
        )

    def handle_validate(request: httpx.Request) -> httpx.Response:
        body = _record("validate", request)
        expected_hash = hashlib.sha256(
            f"{env_vals['FYERS_APP_ID']}:{env_vals['FYERS_SECRET_KEY']}".encode("utf-8")
        ).hexdigest()
        assert body["appIdHash"] == expected_hash
        assert body["code"] == "AUTH_CODE_SECRET"
        return httpx.Response(200, json={"s": "ok", "code": 200, "access_token": "DAILY_TOKEN_SECRET"})

    router.post(probe_fyers.AUTH_SEND_OTP_URL).mock(side_effect=handle_send_otp)
    router.post(probe_fyers.AUTH_VERIFY_OTP_URL).mock(side_effect=handle_verify_otp)
    router.post(probe_fyers.AUTH_VERIFY_PIN_URL).mock(side_effect=handle_verify_pin)
    router.post(probe_fyers.AUTH_TOKEN_URL).mock(side_effect=handle_token)
    router.post(probe_fyers.AUTH_VALIDATE_URL).mock(side_effect=handle_validate)


@pytest.mark.parametrize("suffix", ["100", "200"])
async def test_single_shot_auth_and_boundary_guard(suffix: str, tmp_path: Path) -> None:
    env_vals = _write_test_env(tmp_path / ".env", app_id=f"APPXYZ999-{suffix}")
    captured: list[tuple[str, dict[str, Any]]] = []
    sleeps: list[float] = []

    async def fake_sleep(secs: float) -> None:
        sleeps.append(secs)

    with respx.mock(assert_all_called=True) as router:
        _mock_totp_success(router, env_vals, captured_requests=captured)
        async with httpx.AsyncClient() as client:
            token, meta = await probe_fyers.authenticate_single_shot(
                client,
                env_vals,
                now_fn=lambda: 28.0,  # 28 % 30 == 28 >= 27 -> triggers boundary guard
                sleep_fn=fake_sleep,
            )

    assert token == "DAILY_TOKEN_SECRET"
    assert meta == {
        "ok": True,
        "app_type": suffix,
        "boundary_guard_triggered": True,
        "token_obtained": True,
        "error": None,
    }
    assert sleeps == [4.0]
    assert captured[0][1]["app_id"] == "2" and isinstance(captured[0][1]["app_id"], str)
    token_step_body = dict(captured)[ "token" ]
    assert token_step_body["app_id"] == "APPXYZ999"
    assert token_step_body["appType"] == suffix


async def test_single_shot_auth_zero_retries_on_failure(tmp_path: Path) -> None:
    env_vals = _write_test_env(tmp_path / ".env")
    with respx.mock(assert_all_called=True) as router:
        send_route = router.post(probe_fyers.AUTH_SEND_OTP_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "REQ_1"})
        )
        otp_route = router.post(probe_fyers.AUTH_VERIFY_OTP_URL).mock(
            return_value=httpx.Response(400, json={"s": "error", "code": -1, "message": "Invalid OTP XY99999"})
        )
        async with httpx.AsyncClient() as client:
            with pytest.raises(probe_fyers.AuthProbeError) as exc_info:
                await probe_fyers.authenticate_single_shot(client, env_vals, now_fn=lambda: 10.0)

    assert send_route.call_count == 1
    assert otp_route.call_count == 1
    assert "XY99999" not in str(exc_info.value)
    assert "***REDACTED***" in str(exc_info.value)


async def test_probe_http2_reports_protocol_and_latency() -> None:
    with respx.mock(assert_all_called=True) as router:
        router.get(probe_fyers.EXPIRY_DATES_URL).mock(
            return_value=httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": [], "options": ["2024-01-25"]}}},
                extensions={"http_version": b"HTTP/2"},
            )
        )
        async with httpx.AsyncClient() as client:
            proto, latency_ms = await probe_fyers.probe_http2(client, {"Authorization": "APP:TOK"}, samples=2)

    assert proto == "HTTP/2"
    assert latency_ms >= 0.0


async def test_probe_symbol_nse_option_with_greeks_and_dynamic_iv() -> None:
    captured_candle_params: dict[str, str] = {}

    def handle_candles(request: httpx.Request) -> httpx.Response:
        nonlocal captured_candle_params
        captured_candle_params = dict(request.url.params)
        return httpx.Response(
            200,
            json={
                "s": "ok",
                "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi", "iv", "delta"],
                "candles": [[1706154300, 100.5, 105.0, 99.0, 103.25, 12500, 450000, 14.2, 0.51]],
            },
        )

    with respx.mock(assert_all_called=True) as router:
        router.get(probe_fyers.EXPIRY_DATES_URL).mock(
            return_value=httpx.Response(
                200,
                json={
                    "s": "ok",
                    "code": 200,
                    "data": {"expiry_dates": {"futures": ["2024-01-25"], "options": ["2024-01-25"]}},
                },
            )
        )
        router.get(probe_fyers.UNDERLYING_SYMBOLS_URL).mock(
            return_value=httpx.Response(
                200,
                json={
                    "s": "ok",
                    "code": 200,
                    "data": {
                        "contracts": {
                            "futures": ["NSE:NIFTY24JANFUT"],
                            "options": ["NSE:NIFTY2412521500CE", "NSE:NIFTY2412521600CE"],
                        }
                    },
                },
            )
        )
        router.get(probe_fyers.HISTORICAL_DATA_URL).mock(side_effect=handle_candles)

        async with httpx.AsyncClient() as client:
            res = await probe_fyers.probe_symbol(client, {"Authorization": "A:T"}, "NSE:NIFTY50-INDEX", "2024-01-01", "2024-02-01")

    assert res["requests_made"] == 3
    assert captured_candle_params["include_greeks"] == "1"
    assert res["candles_probe"]["include_greeks_sent"] is True
    assert res["candles_probe"]["oi_column"] == "oi"
    assert res["candles_probe"]["iv_column"] == "iv"
    assert res["candles_probe"]["greek_columns"] == ["delta"]
    assert res["candles_probe"]["row_count"] == 1
    assert "+05:30" in res["candles_probe"]["first_ts_ist"]


async def test_probe_symbol_mcx_never_sends_include_greeks_even_for_options() -> None:
    captured_candle_params: dict[str, str] = {}

    def handle_candles(request: httpx.Request) -> httpx.Response:
        nonlocal captured_candle_params
        captured_candle_params = dict(request.url.params)
        return httpx.Response(
            200,
            json={
                "s": "ok",
                "columns": ["timestamp", "open", "high", "low", "close", "volume", "open_interest"],
                "candles": [[1706153400, 6200.0, 6220.0, 6190.0, 6210.0, 800, 12000]],
            },
        )

    with respx.mock(assert_all_called=True) as router:
        router.get(probe_fyers.EXPIRY_DATES_URL).mock(
            return_value=httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": [], "options": ["2024-01-17"]}}},
            )
        )
        router.get(probe_fyers.UNDERLYING_SYMBOLS_URL).mock(
            return_value=httpx.Response(
                200,
                json={"s": "ok", "data": {"contracts": {"futures": [], "options": ["MCX:CRUDEOIL24JAN6200CE"]}}},
            )
        )
        router.get(probe_fyers.HISTORICAL_DATA_URL).mock(side_effect=handle_candles)

        async with httpx.AsyncClient() as client:
            res = await probe_fyers.probe_symbol(client, {"Authorization": "A:T"}, "MCX:CRUDEOIL", "2024-01-01", "2024-02-01")

    assert "include_greeks" not in captured_candle_params
    assert res["candles_probe"]["include_greeks_sent"] is False
    assert res["candles_probe"]["oi_column"] == "open_interest"
    assert res["candles_probe"]["iv_column"] is None


def test_main_test_auth_writes_anonymized_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_fyers_env(monkeypatch)
    env_path = tmp_path / ".env"
    report_path = tmp_path / "probe_report.json"
    env_vals = _write_test_env(env_path)

    with respx.mock(assert_all_called=True) as router:
        _mock_totp_success(router, env_vals)
        probe_fyers.main(["--test-auth", "--env-file", str(env_path), "--report-path", str(report_path)])

    raw = report_path.read_text(encoding="utf-8")
    for secret in (
        env_vals["FYERS_CLIENT_ID"],
        env_vals["FYERS_APP_ID"],
        env_vals["FYERS_SECRET_KEY"],
        env_vals["FYERS_PIN"],
        env_vals["FYERS_TOTP_KEY"],
        "DAILY_TOKEN_SECRET",
        "SESSION_TOK_SECRET",
        "AUTH_CODE_SECRET",
        "REQ_KEY_1",
        "REQ_KEY_2",
    ):
        assert secret not in raw

    data = json.loads(raw)
    assert data["mode"] == "test-auth"
    assert data["auth"]["ok"] is True
    assert data["auth"]["app_type"] == "100"
    assert data["requests_made"] == 0


def test_main_full_probe_under_15_requests_and_anonymized(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_fyers_env(monkeypatch)
    env_path = tmp_path / ".env"
    report_path = tmp_path / "probe_report.json"
    env_vals = _write_test_env(env_path)

    data_requests_seen: list[str] = []

    def handle_expiry_dates(request: httpx.Request) -> httpx.Response:
        qs = parse_qs(request.url.query.decode("utf-8"))
        symbol = qs["symbol"][0]
        r_from = qs["range_from"][0]
        data_requests_seen.append(f"exp:{symbol}:{r_from}")

        if r_from == "2018-01-01":
            return httpx.Response(200, json={"s": "error", "code": -300, "message": "Date prior to floor"})
        if symbol in ("NSE:MCDOWELL-N-EQ", "NSE:HDFC-EQ"):
            return httpx.Response(200, json={"s": "no_data", "code": 200, "message": "No data"})
        if symbol == "NSE:UNITDSPR-EQ":
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-06-27"], "options": ["2024-06-27"]}}},
            )
        if symbol == "MCX:CRUDEOIL30JANFUT":
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-06-19"], "options": []}}},
                extensions={"http_version": b"HTTP/2"},
            )
        return httpx.Response(
            200,
            json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-06-27"], "options": ["2024-06-27"]}}},
            extensions={"http_version": b"HTTP/2"},
        )

    def handle_contracts(request: httpx.Request) -> httpx.Response:
        qs = parse_qs(request.url.query.decode("utf-8"))
        symbol = qs["symbol"][0]
        data_requests_seen.append(f"con:{symbol}")
        if symbol.startswith("MCX:"):
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"contracts": {"futures": ["MCX:CRUDEOIL24JUNFUT"], "options": []}}},
            )
        if symbol.startswith("BSE:"):
            return httpx.Response(
                200,
                json={"s": "ok", "data": {"contracts": {"futures": [], "options": ["BSE:SENSEX24JUN77000CE"]}}},
            )
        return httpx.Response(
            200,
            json={"s": "ok", "data": {"contracts": {"futures": ["NSE:NIFTY24JUNFUT"], "options": ["NSE:NIFTY24JUN23500CE"]}}},
        )

    def handle_candles(request: httpx.Request) -> httpx.Response:
        qs = parse_qs(request.url.query.decode("utf-8"))
        symbol = qs["symbol"][0]
        data_requests_seen.append(f"can:{symbol}")
        if symbol.startswith("MCX:"):
            assert "include_greeks" not in qs
            return httpx.Response(
                200,
                json={
                    "s": "ok",
                    "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                    "candles": [[1718767800, 6700.0, 6705.0, 6695.0, 6702.0, 100, 5000]],
                },
            )
        assert qs["include_greeks"] == ["1"]
        return httpx.Response(
            200,
            json={
                "s": "ok",
                "columns": ["timestamp", "open", "high", "low", "close", "volume", "open_interest", "implied_volatility"],
                "candles": [[1719460500, 210.0, 215.0, 208.0, 212.5, 5000, 120000, 13.8]],
            },
        )

    mcx_sym_master = {
        "MCX:CRUDEOIL24MAYFUT": {
            "symTicker": "MCX:CRUDEOIL24MAYFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": "1716143100",
        },
        "MCX:CRUDEOIL29DECFUT": {
            "symTicker": "MCX:CRUDEOIL29DECFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 0,
            "expiryDate": "1893000000",
        },
        "MCX:CRUDEOIL30JANFUT": {
            "symTicker": "MCX:CRUDEOIL30JANFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": "1900000000",
        },
        "MCX:CRUDEOIL30FEBFUT": {
            "symTicker": "MCX:CRUDEOIL30FEBFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": "1902600000",
        },
        "MCX:CRUDEOIL30JAN6500CE": {
            "symTicker": "MCX:CRUDEOIL30JAN6500CE",
            "underSym": "CRUDEOIL",
            "exInstType": 31,
            "optType": "CE",
            "tradeStatus": 1,
            "expiryDate": "1899900000",
        },
    }

    with respx.mock(assert_all_called=True) as router:
        _mock_totp_success(router, env_vals)
        router.get(probe_fyers.MCX_SYM_MASTER_URL).mock(return_value=httpx.Response(200, json=mcx_sym_master))
        router.get(probe_fyers.EXPIRY_DATES_URL).mock(side_effect=handle_expiry_dates)
        router.get(probe_fyers.UNDERLYING_SYMBOLS_URL).mock(side_effect=handle_contracts)
        router.get(probe_fyers.HISTORICAL_DATA_URL).mock(side_effect=handle_candles)

        probe_fyers.main(
            [
                "--env-file",
                str(env_path),
                "--report-path",
                str(report_path),
                "--start",
                "2024-01-01",
                "--end",
                "2024-12-31",
            ]
        )

    assert len(data_requests_seen) == 14
    assert len(data_requests_seen) < 15
    assert "exp:MCX:CRUDEOIL30JANFUT:2024-01-01" in data_requests_seen

    raw = report_path.read_text(encoding="utf-8")
    for secret in (
        env_vals["FYERS_CLIENT_ID"],
        env_vals["FYERS_APP_ID"],
        env_vals["FYERS_SECRET_KEY"],
        env_vals["FYERS_PIN"],
        env_vals["FYERS_TOTP_KEY"],
        "DAILY_TOKEN_SECRET",
    ):
        assert secret not in raw

    report = json.loads(raw)
    assert report["requests_made"] == 14
    assert report["http"]["http_version"] == "HTTP/2"
    assert report["probes"]["nse_index"]["candles_probe"]["iv_column"] == "implied_volatility"
    assert report["probes"]["bse_index"]["candles_probe"]["include_greeks_sent"] is True
    assert report["probes"]["mcx_commodity"]["symbol"] == "MCX:CRUDEOIL30JANFUT"
    assert report["probes"]["mcx_commodity"]["candles_probe"]["include_greeks_sent"] is False
    assert report["pre_floor_probe"]["expiry_probe"]["code"] == -300
    assert report["renamed_tickers"]["NSE:MCDOWELL-N-EQ"]["expiry_probe"]["s"] == "no_data"
    assert report["renamed_tickers"]["NSE:UNITDSPR-EQ"]["expiry_probe"]["options_count"] == 1
    assert report["recommended_env"]["USE_HTTP2"] == "true"


async def test_probe_symbol_handles_timeout_gracefully() -> None:
    with respx.mock(assert_all_called=True) as router:
        router.get(probe_fyers.EXPIRY_DATES_URL).mock(side_effect=httpx.ConnectTimeout("Wi-Fi dropped"))
        async with httpx.AsyncClient() as client:
            res = await probe_fyers.probe_symbol(client, {"Authorization": "A:T"}, "NSE:NIFTY50-INDEX", "2024-01-01", "2024-12-31")

    assert res["requests_made"] == 0
    assert "ConnectTimeout" in res["error"]



async def test_probe_symbol_nse_futures_never_sends_include_greeks() -> None:
    captured_candle_params: dict[str, str] = {}

    def handle_candles(request: httpx.Request) -> httpx.Response:
        nonlocal captured_candle_params
        captured_candle_params = dict(request.url.params)
        return httpx.Response(
            200,
            json={
                "s": "ok",
                "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi"],
                "candles": [[1706154300, 21500.0, 21520.0, 21490.0, 21510.0, 900, 300000]],
            },
        )

    with respx.mock(assert_all_called=True) as router:
        router.get(probe_fyers.EXPIRY_DATES_URL).mock(
            return_value=httpx.Response(
                200,
                json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-01-25"], "options": []}}},
            )
        )
        router.get(probe_fyers.UNDERLYING_SYMBOLS_URL).mock(
            return_value=httpx.Response(
                200,
                json={"s": "ok", "data": {"contracts": {"futures": ["NSE:NIFTY24JANFUT"], "options": []}}},
            )
        )
        router.get(probe_fyers.HISTORICAL_DATA_URL).mock(side_effect=handle_candles)

        async with httpx.AsyncClient() as client:
            res = await probe_fyers.probe_symbol(client, {"Authorization": "A:T"}, "NSE:NIFTY50-INDEX", "2024-01-01", "2024-02-01")

    assert "include_greeks" not in captured_candle_params
    assert res["candles_probe"]["instrument_type"] == "FUT"
    assert res["candles_probe"]["include_greeks_sent"] is False


def test_main_mcx_fallback_stays_under_15_requests(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_fyers_env(monkeypatch)
    env_path = tmp_path / ".env"
    report_path = tmp_path / "probe_report.json"
    env_vals = _write_test_env(env_path)

    def handle_expiry_dates(request: httpx.Request) -> httpx.Response:
        symbol = request.url.params["symbol"]
        r_from = request.url.params["range_from"]
        if r_from == "2018-01-01":
            return httpx.Response(200, json={"s": "error", "code": -300, "message": "Prior to floor"})
        if symbol == "MCX:CRUDEOIL":
            return httpx.Response(200, json={"s": "error", "code": -300, "message": "Invalid MCX symbol"})
        if symbol == "MCX:CRUDEOIL-COM":
            return httpx.Response(200, json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-06-19"], "options": []}}})
        return httpx.Response(200, json={"s": "ok", "data": {"expiry_dates": {"futures": ["2024-06-27"], "options": ["2024-06-27"]}}})

    def handle_contracts(request: httpx.Request) -> httpx.Response:
        symbol = request.url.params["symbol"]
        if symbol.startswith("MCX:"):
            return httpx.Response(200, json={"s": "ok", "data": {"contracts": {"futures": ["MCX:CRUDEOIL24JUNFUT"], "options": []}}})
        return httpx.Response(200, json={"s": "ok", "data": {"contracts": {"futures": [], "options": [f"{symbol}-OPT"]}}})

    def handle_candles(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "s": "ok",
                "columns": ["timestamp", "open", "high", "low", "close", "volume", "oi", "iv"],
                "candles": [[1719460500, 100.0, 101.0, 99.0, 100.5, 10, 500, 15.0]],
            },
        )

    with respx.mock(assert_all_called=True) as router:
        _mock_totp_success(router, env_vals)
        router.get(probe_fyers.MCX_SYM_MASTER_URL).mock(return_value=httpx.Response(503, text="Upstream down"))
        router.get(probe_fyers.EXPIRY_DATES_URL).mock(side_effect=handle_expiry_dates)
        router.get(probe_fyers.UNDERLYING_SYMBOLS_URL).mock(side_effect=handle_contracts)
        router.get(probe_fyers.HISTORICAL_DATA_URL).mock(side_effect=handle_candles)

        probe_fyers.main(
            [
                "--env-file",
                str(env_path),
                "--report-path",
                str(report_path),
                "--start",
                "2024-01-01",
                "--end",
                "2024-12-31",
            ]
        )

    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["requests_made"] == 14
    assert len(report["probes"]["mcx_attempts"]) == 2
    assert report["probes"]["mcx_commodity"]["symbol"] == "MCX:CRUDEOIL-COM"
    assert report["probes"]["mcx_commodity"]["contracts_probe"]["futures_count"] == 1


def test_main_test_auth_failure_exits_1_with_redacted_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_fyers_env(monkeypatch)
    env_path = tmp_path / ".env"
    report_path = tmp_path / "probe_report.json"
    env_vals = _write_test_env(env_path)

    with respx.mock(assert_all_called=True) as router:
        router.post(probe_fyers.AUTH_SEND_OTP_URL).mock(
            return_value=httpx.Response(401, json={"s": "error", "code": -8, "message": f"Blocked {env_vals['FYERS_CLIENT_ID']}"})
        )
        with pytest.raises(SystemExit) as exc_info:
            probe_fyers.main(["--test-auth", "--env-file", str(env_path), "--report-path", str(report_path)])

    assert exc_info.value.code == 1
    raw = report_path.read_text(encoding="utf-8")
    assert env_vals["FYERS_CLIENT_ID"] not in raw
    report = json.loads(raw)
    assert report["auth"]["ok"] is False
    assert "***REDACTED***" in report["auth"]["error"]


@pytest.mark.parametrize(
    "step4_payload",
    [
        {
            "code": 308,
            "message": "",
            "Url": "http://127.0.0.1:8080/callback?s=ok&code=200&auth_code=LIVE_308_AUTH_CODE&state=pipeline",
        },
        {
            "s": "ok",
            "code": 308,
            "message": "",
            "Url": "http://127.0.0.1:8080/callback?s=ok&code=200&auth_code=LIVE_308_AUTH_CODE&state=pipeline",
        },
        {
            "code": 308,
            "message": "",
            "url": "http://127.0.0.1:8080/callback?s=ok&code=200&auth_code=LIVE_308_AUTH_CODE&state=pipeline",
        },
    ],
)
async def test_step4_token_accepts_live_http_308_without_following_redirects(
    tmp_path: Path,
    step4_payload: dict[str, Any],
) -> None:
    env_vals = _write_test_env(tmp_path / ".env")

    with respx.mock(assert_all_called=True) as router:
        router.post(probe_fyers.AUTH_SEND_OTP_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK1"})
        )
        router.post(probe_fyers.AUTH_VERIFY_OTP_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK2"})
        )
        router.post(probe_fyers.AUTH_VERIFY_PIN_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "data": {"access_token": "SESS_TOK"}})
        )
        router.post(probe_fyers.AUTH_TOKEN_URL).mock(
            return_value=httpx.Response(
                308,
                headers={"Location": "http://127.0.0.1:8080/should-not-auto-follow"},
                json=step4_payload,
            )
        )
        validate_route = router.post(probe_fyers.AUTH_VALIDATE_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "access_token": "DAILY_308_TOK"})
        )

        # Even if client has follow_redirects=True, Step 4 MUST pass follow_redirects=False.
        async with httpx.AsyncClient(follow_redirects=True) as client:
            token, meta = await probe_fyers.authenticate_single_shot(client, env_vals, now_fn=lambda: 10.0)

    assert token == "DAILY_308_TOK"
    assert meta["ok"] is True
    assert json.loads(validate_route.calls[0].request.content.decode("utf-8"))["code"] == "LIVE_308_AUTH_CODE"


async def test_step4_token_308_location_header_fallback(tmp_path: Path) -> None:
    env_vals = _write_test_env(tmp_path / ".env")

    with respx.mock(assert_all_called=True) as router:
        router.post(probe_fyers.AUTH_SEND_OTP_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK1"})
        )
        router.post(probe_fyers.AUTH_VERIFY_OTP_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK2"})
        )
        router.post(probe_fyers.AUTH_VERIFY_PIN_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "data": {"access_token": "SESS_TOK"}})
        )
        router.post(probe_fyers.AUTH_TOKEN_URL).mock(
            return_value=httpx.Response(
                308,
                headers={
                    "Location": "http://127.0.0.1:8080/callback?s=ok&code=200&auth_code=LOC_308_AUTH&state=pipeline"
                },
                json={"code": 308, "message": ""},
            )
        )
        validate_route = router.post(probe_fyers.AUTH_VALIDATE_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "access_token": "DAILY_LOC_TOK"})
        )

        async with httpx.AsyncClient(follow_redirects=True) as client:
            token, _ = await probe_fyers.authenticate_single_shot(client, env_vals, now_fn=lambda: 10.0)

    assert token == "DAILY_LOC_TOK"
    assert json.loads(validate_route.calls[0].request.content.decode("utf-8"))["code"] == "LOC_308_AUTH"


@pytest.mark.parametrize("status_code", [200, 308])
async def test_step4_token_consent_payload_without_url_or_auth_code_reports_redacted_keys(
    tmp_path: Path,
    status_code: int,
) -> None:
    env_vals = _write_test_env(tmp_path / ".env")

    with respx.mock(assert_all_called=True) as router:
        router.post(probe_fyers.AUTH_SEND_OTP_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK1"})
        )
        router.post(probe_fyers.AUTH_VERIFY_OTP_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK2"})
        )
        router.post(probe_fyers.AUTH_VERIFY_PIN_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "data": {"access_token": "SESS_TOK"}})
        )
        router.post(probe_fyers.AUTH_TOKEN_URL).mock(
            return_value=httpx.Response(
                status_code,
                json={
                    "code": status_code,
                    "message": f"App consent needed for {env_vals['FYERS_CLIENT_ID']}",
                    "consent_required": True,
                    f"ctx_{env_vals['FYERS_PIN']}": "hidden",
                },
            )
        )
        async with httpx.AsyncClient() as client:
            with pytest.raises(probe_fyers.AuthProbeError) as exc_info:
                await probe_fyers.authenticate_single_shot(client, env_vals, now_fn=lambda: 10.0)

    msg = str(exc_info.value)
    assert "consent_required" in msg
    assert env_vals["FYERS_CLIENT_ID"] not in msg
    assert env_vals["FYERS_PIN"] not in msg
    assert "***REDACTED***" in msg

    # Also verify ?s=ok&code=200 WITHOUT auth_code never grabs code=200.
    with respx.mock(assert_all_called=True) as router:
        router.post(probe_fyers.AUTH_SEND_OTP_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK1"})
        )
        router.post(probe_fyers.AUTH_VERIFY_OTP_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK2"})
        )
        router.post(probe_fyers.AUTH_VERIFY_PIN_URL).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "data": {"access_token": "SESS_TOK"}})
        )
        router.post(probe_fyers.AUTH_TOKEN_URL).mock(
            return_value=httpx.Response(
                status_code,
                json={"code": 308, "message": "", "Url": "http://127.0.0.1:8080/callback?s=ok&code=200&state=pipeline"},
            )
        )
        async with httpx.AsyncClient() as client:
            with pytest.raises(probe_fyers.AuthProbeError, match="auth_code") as exc_missing:
                await probe_fyers.authenticate_single_shot(client, env_vals, now_fn=lambda: 10.0)

    assert "Url" in str(exc_missing.value)


async def test_resolve_mcx_probe_symbol_from_sym_master_and_failure_fallback() -> None:
    now_epoch = 1_797_920_000
    mcx_sym_master = {
        "MCX:CRUDEOIL26NOVFUT": {
            "symTicker": "MCX:CRUDEOIL26NOVFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch - 1000),
        },
        "MCX:CRUDEOIL26DECFUT": {
            "symTicker": "MCX:CRUDEOIL26DECFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 0,
            "expiryDate": str(now_epoch + 1000),
        },
        "MCX:CRUDEOIL27JAN9000CE": {
            "symTicker": "MCX:CRUDEOIL27JAN9000CE",
            "underSym": "CRUDEOIL",
            "exInstType": 31,
            "optType": "CE",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch + 2000),
        },
        "MCX:CRUDEOIL27FEBFUT": {
            "symTicker": "MCX:CRUDEOIL27FEBFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch + 5_000_000),
        },
        "MCX:CRUDEOIL27JANFUT": {
            "symTicker": "MCX:CRUDEOIL27JANFUT",
            "underSym": "CRUDEOIL",
            "exInstType": 30,
            "optType": "XX",
            "tradeStatus": 1,
            "expiryDate": str(now_epoch + 2_400_000),
        },
    }

    with respx.mock(assert_all_called=True) as router:
        router.get(probe_fyers.MCX_SYM_MASTER_URL).mock(return_value=httpx.Response(200, json=mcx_sym_master))
        async with httpx.AsyncClient() as client:
            resolved = await probe_fyers.resolve_mcx_probe_symbol(client, "CRUDEOIL", now_utc_epoch=now_epoch)
    assert resolved == "MCX:CRUDEOIL27JANFUT"

    with respx.mock(assert_all_called=True) as router:
        router.get(probe_fyers.MCX_SYM_MASTER_URL).mock(side_effect=httpx.ConnectTimeout("timeout"))
        async with httpx.AsyncClient() as client:
            failed = await probe_fyers.resolve_mcx_probe_symbol(client, "CRUDEOIL", now_utc_epoch=now_epoch)
    assert failed is None
