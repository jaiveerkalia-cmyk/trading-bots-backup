"""Offline unit tests for Step 3 headless TOTP authentication (src/auth.py)."""

from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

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

TEST_TOTP_SECRET = "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP"
FIXED_TS_SAFE_WINDOW = 1766300010.0  # 1766300010 % 30 == 10 (< 27)


def _ist_date_for(ts: float) -> str:
    ist_tz = timezone(timedelta(hours=5, minutes=30))
    return datetime.fromtimestamp(ts, tz=ist_tz).date().isoformat()


def _make_config(
    tmp_path: Path,
    *,
    fyers_app_id: str = "TESTAPP123-100",
) -> AppConfig:
    return AppConfig(
        fyers_client_id="XC99887",
        fyers_app_id=fyers_app_id,
        fyers_secret_key="SUPER_SECRET_KEY_VALUE",
        fyers_redirect_uri="https://trade.fyers.in/api-login/redirect-uri/index.html",
        fyers_pin="4829",
        fyers_totp_key=TEST_TOTP_SECRET,
        data_root=tmp_path / "data",
    )


def _mock_success_flow(
    mock: respx.MockRouter,
    *,
    access_token: str = "DAILY_ACCESS_TOKEN_999",
    request_key_1: str = "REQ_KEY_STEP1_SECRET",
    request_key_2: str = "REQ_KEY_STEP2_SECRET",
    session_token: str = "SESSION_TOKEN_STEP3_SECRET",
    auth_code: str = "AUTH_CODE_STEP4_SECRET",
    delay_sec: float = 0.0,
) -> dict[str, dict[str, Any]]:
    captured: dict[str, dict[str, Any]] = {}

    async def handle_send_otp(request: httpx.Request) -> httpx.Response:
        captured["send_otp"] = json.loads(request.content.decode("utf-8"))
        return httpx.Response(200, json={"s": "ok", "code": 200, "request_key": request_key_1})

    async def handle_verify_otp(request: httpx.Request) -> httpx.Response:
        if delay_sec > 0:
            await asyncio.sleep(delay_sec)
        captured["verify_otp"] = json.loads(request.content.decode("utf-8"))
        return httpx.Response(200, json={"s": "ok", "code": 200, "request_key": request_key_2})

    async def handle_verify_pin(request: httpx.Request) -> httpx.Response:
        captured["verify_pin"] = json.loads(request.content.decode("utf-8"))
        return httpx.Response(
            200,
            json={"s": "ok", "code": 200, "data": {"access_token": session_token}},
        )

    async def handle_token(request: httpx.Request) -> httpx.Response:
        captured["token"] = {
            "body": json.loads(request.content.decode("utf-8")),
            "authorization": request.headers.get("Authorization"),
        }
        redirect_url = (
            "https://trade.fyers.in/api-login/redirect-uri/index.html"
            f"?s=ok&code=200&auth_code={auth_code}&state=pipeline"
        )
        return httpx.Response(200, json={"s": "ok", "code": 308, "Url": redirect_url})

    async def handle_validate(request: httpx.Request) -> httpx.Response:
        captured["validate"] = json.loads(request.content.decode("utf-8"))
        return httpx.Response(200, json={"s": "ok", "code": 200, "access_token": access_token})

    mock.post(URL_SEND_LOGIN_OTP).mock(side_effect=handle_send_otp)
    mock.post(URL_VERIFY_OTP).mock(side_effect=handle_verify_otp)
    mock.post(URL_VERIFY_PIN).mock(side_effect=handle_verify_pin)
    mock.post(URL_TOKEN).mock(side_effect=handle_token)
    mock.post(URL_VALIDATE_AUTHCODE).mock(side_effect=handle_validate)
    return captured


@pytest.mark.parametrize(
    ("full_app_id", "expected_app_id", "expected_app_type"),
    [
        ("NONTRADE01-100", "NONTRADE01", "100"),
        ("TRADEAPP02-200", "TRADEAPP02", "200"),
    ],
)
async def test_full_5_step_totp_login_for_100_and_200_app_ids(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    full_app_id: str,
    expected_app_id: str,
    expected_app_type: str,
) -> None:
    config = _make_config(tmp_path, fyers_app_id=full_app_id)
    cache_path = tmp_path / "state" / "token_cache.json"

    chmod_calls: list[tuple[str, int]] = []
    real_chmod = os.chmod

    def tracked_chmod(path: Any, mode: int) -> None:
        chmod_calls.append((str(path), mode))
        real_chmod(path, mode)

    monkeypatch.setattr(os, "chmod", tracked_chmod)

    auth = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)

    with respx.mock(assert_all_called=True) as mock:
        captured = _mock_success_flow(mock, access_token="DAILY_TOK_ABC")
        async with httpx.AsyncClient() as client:
            token = await auth.refresh_access_token(client)

    assert token == "DAILY_TOK_ABC"
    assert auth.get_auth_header() == {"Authorization": f"{full_app_id}:DAILY_TOK_ABC"}

    # Step 1 wire check: "app_id" MUST be string "2" and base64 client id
    expected_fy_id = base64.b64encode(config.fyers_client_id.encode("utf-8")).decode("ascii")
    assert captured["send_otp"] == {"fy_id": expected_fy_id, "app_id": "2"}
    assert isinstance(captured["send_otp"]["app_id"], str)

    # Step 2 wire check: 6-digit OTP
    assert captured["verify_otp"]["request_key"] == "REQ_KEY_STEP1_SECRET"
    otp_sent = captured["verify_otp"]["otp"]
    assert len(otp_sent) == 6 and otp_sent.isdigit()
    assert pyotp.TOTP(TEST_TOTP_SECRET).verify(otp_sent, valid_window=1)

    # Step 3 wire check: base64 PIN
    expected_pin_b64 = base64.b64encode(config.fyers_pin.encode("utf-8")).decode("ascii")
    assert captured["verify_pin"] == {
        "request_key": "REQ_KEY_STEP2_SECRET",
        "identity_type": "pin",
        "identifier": expected_pin_b64,
    }

    # Step 4 wire check: dynamic appType and Bearer session_token
    assert captured["token"]["authorization"] == "Bearer SESSION_TOKEN_STEP3_SECRET"
    assert captured["token"]["body"]["app_id"] == expected_app_id
    assert captured["token"]["body"]["appType"] == expected_app_type
    assert captured["token"]["body"]["fyers_id"] == config.fyers_client_id
    assert captured["token"]["body"]["create_cookie"] is True

    # Step 5 wire check: sha256(f"{fyers_app_id}:{fyers_secret_key}")
    expected_hash = hashlib.sha256(
        f"{full_app_id}:{config.fyers_secret_key}".encode("utf-8")
    ).hexdigest()
    assert captured["validate"] == {
        "grant_type": "authorization_code",
        "appIdHash": expected_hash,
        "code": "AUTH_CODE_STEP4_SECRET",
    }

    # Atomic cache persistence and 0o600 permissions
    assert cache_path.exists()
    persisted = json.loads(cache_path.read_text(encoding="utf-8"))
    assert persisted["access_token"] == "DAILY_TOK_ABC"
    assert persisted["ist_date"] == _ist_date_for(FIXED_TS_SAFE_WINDOW)
    assert persisted["source"] == "totp"
    assert not list(cache_path.parent.glob("*.tmp"))
    assert any(mode == 0o600 for _, mode in chmod_calls)


@pytest.mark.parametrize("mod_seconds,should_sleep", [(26, False), (27, True), (29, True), (0, False)])
async def test_totp_30s_boundary_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mod_seconds: int,
    should_sleep: bool,
) -> None:
    base_ts = 1766300010.0  # cleanly aligned to % 30 == 10
    ts_in_window = (int(base_ts) - (int(base_ts) % 30)) + mod_seconds
    sleep_durations: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        sleep_durations.append(seconds)

    monkeypatch.setattr("src.auth.time.time", lambda: float(ts_in_window))
    monkeypatch.setattr("src.auth.asyncio.sleep", fake_sleep)

    config = _make_config(tmp_path)
    auth = AuthManager(config, tmp_path / "token_cache.json")

    with respx.mock(assert_all_called=True) as mock:
        _mock_success_flow(mock, access_token="BOUNDARY_TOK")
        async with httpx.AsyncClient() as client:
            token = await auth.refresh_access_token(client)

    assert token == "BOUNDARY_TOK"
    if should_sleep:
        assert sleep_durations == [4.0]
    else:
        assert sleep_durations == []


async def test_cached_token_reused_when_fresh_and_refreshed_when_stale_or_corrupt(
    tmp_path: Path,
) -> None:
    config = _make_config(tmp_path)
    cache_path = tmp_path / "token_cache.json"
    today_ist = _ist_date_for(FIXED_TS_SAFE_WINDOW)
    yesterday_ist = _ist_date_for(FIXED_TS_SAFE_WINDOW - 86400.0)

    # 1. Valid cache from today -> zero HTTP requests
    cache_path.write_text(
        json.dumps({"access_token": "CACHED_TODAY_TOK", "ist_date": today_ist}),
        encoding="utf-8",
    )
    auth_fresh = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)
    assert auth_fresh.get_auth_header() == {"Authorization": "TESTAPP123-100:CACHED_TODAY_TOK"}

    with respx.mock() as mock:
        async with httpx.AsyncClient() as client:
            token = await auth_fresh.refresh_access_token(client)
    assert token == "CACHED_TODAY_TOK"
    assert len(mock.calls) == 0

    # 2. Stale cache from yesterday -> ignored on init, triggers 5-step login
    cache_path.write_text(
        json.dumps({"access_token": "EXPIRED_YESTERDAY_TOK", "ist_date": yesterday_ist}),
        encoding="utf-8",
    )
    auth_stale = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)
    with pytest.raises(AuthFatalError):
        auth_stale.get_auth_header()

    with respx.mock(assert_all_called=True) as mock:
        _mock_success_flow(mock, access_token="NEW_DAY_TOK")
        async with httpx.AsyncClient() as client:
            refreshed = await auth_stale.refresh_access_token(client)
    assert refreshed == "NEW_DAY_TOK"

    # 3. Corrupt JSON cache -> ignored gracefully and refreshed
    cache_path.write_text("{not-valid-json", encoding="utf-8")
    auth_corrupt = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)
    with pytest.raises(AuthFatalError):
        auth_corrupt.get_auth_header()

    with respx.mock(assert_all_called=True) as mock:
        _mock_success_flow(mock, access_token="RECOVERED_TOK")
        async with httpx.AsyncClient() as client:
            recovered = await auth_corrupt.refresh_access_token(client)
    assert recovered == "RECOVERED_TOK"

    # 4. In-memory IST midnight rollover -> next refresh re-authenticates automatically
    clock = {"now": FIXED_TS_SAFE_WINDOW}
    auth_rollover = AuthManager(config, cache_path, now_fn=lambda: clock["now"])
    assert auth_rollover.get_auth_header() == {"Authorization": "TESTAPP123-100:RECOVERED_TOK"}
    clock["now"] = FIXED_TS_SAFE_WINDOW + 86400.0
    with respx.mock(assert_all_called=True) as mock:
        _mock_success_flow(mock, access_token="NEXT_IST_DAY_TOK")
        async with httpx.AsyncClient() as client:
            rolled = await auth_rollover.refresh_access_token(client)
    assert rolled == "NEXT_IST_DAY_TOK"


async def test_concurrent_10_coroutines_single_flight_refresh(tmp_path: Path) -> None:
    config = _make_config(tmp_path)
    cache_path = tmp_path / "token_cache.json"
    today_ist = _ist_date_for(FIXED_TS_SAFE_WINDOW)
    cache_path.write_text(
        json.dumps({"access_token": "OLD_EXPIRED_401_TOK", "ist_date": today_ist}),
        encoding="utf-8",
    )

    auth = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)

    with respx.mock(assert_all_called=True) as mock:
        _mock_success_flow(mock, access_token="FRESH_SINGLE_FLIGHT_TOK", delay_sec=0.02)
        send_route = mock.routes[0]
        verify_otp_route = mock.routes[1]
        verify_pin_route = mock.routes[2]
        token_route = mock.routes[3]
        validate_route = mock.routes[4]

        async with httpx.AsyncClient() as client:
            results = await asyncio.gather(
                *(
                    auth.refresh_access_token(client, failed_token="OLD_EXPIRED_401_TOK")
                    for _ in range(10)
                )
            )

    assert results == ["FRESH_SINGLE_FLIGHT_TOK"] * 10
    assert send_route.call_count == 1
    assert verify_otp_route.call_count == 1
    assert verify_pin_route.call_count == 1
    assert token_route.call_count == 1
    assert validate_route.call_count == 1
    assert auth.get_auth_header() == {"Authorization": "TESTAPP123-100:FRESH_SINGLE_FLIGHT_TOK"}


async def test_zero_retries_on_totp_or_pin_failure_raises_auth_fatal_error(
    tmp_path: Path,
) -> None:
    config = _make_config(tmp_path)
    cache_path = tmp_path / "token_cache.json"

    # Case A: verify_otp failure must NOT retry and must NOT invoke verify_pin_v2
    auth_otp_fail = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)
    with respx.mock(assert_all_called=False) as mock:
        otp_route = mock.post(URL_SEND_LOGIN_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK1_SECRET"})
        )
        verify_otp_route = mock.post(URL_VERIFY_OTP).mock(
            return_value=httpx.Response(
                401, json={"s": "error", "code": -400, "message": "Invalid TOTP"}
            )
        )
        verify_pin_route = mock.post(URL_VERIFY_PIN).mock(
            return_value=httpx.Response(200, json={"s": "ok"})
        )

        async with httpx.AsyncClient() as client:
            with pytest.raises(AuthFatalError):
                await auth_otp_fail.refresh_access_token(client)

    assert otp_route.call_count == 1
    assert verify_otp_route.call_count == 1
    assert verify_pin_route.call_count == 0
    assert not cache_path.exists()

    # Case B: verify_pin_v2 network timeout must NOT retry
    auth_pin_timeout = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)
    with respx.mock(assert_all_called=True) as mock:
        mock.post(URL_SEND_LOGIN_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK1_SECRET"})
        )
        mock.post(URL_VERIFY_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK2_SECRET"})
        )
        pin_route = mock.post(URL_VERIFY_PIN).mock(
            side_effect=httpx.ReadTimeout("timed out")
        )

        async with httpx.AsyncClient() as client:
            with pytest.raises(AuthFatalError, match="verify_pin_v2"):
                await auth_pin_timeout.refresh_access_token(client)

    assert pin_route.call_count == 1

    # Case C: missing auth_code in /api/v3/token redirect URL fails with zero retries
    auth_bad_redirect = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)
    with respx.mock(assert_all_called=True) as mock:
        mock.post(URL_SEND_LOGIN_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK1_SECRET"})
        )
        mock.post(URL_VERIFY_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK2_SECRET"})
        )
        mock.post(URL_VERIFY_PIN).mock(
            return_value=httpx.Response(
                200, json={"s": "ok", "data": {"access_token": "SESS_TOK"}}
            )
        )
        token_route = mock.post(URL_TOKEN).mock(
            return_value=httpx.Response(
                200, json={"s": "ok", "code": 308, "Url": "https://example.com/?state=pipeline"}
            )
        )

        async with httpx.AsyncClient() as client:
            with pytest.raises(AuthFatalError, match="auth_code"):
                await auth_bad_redirect.refresh_access_token(client)

    assert token_route.call_count == 1


async def test_manual_set_token_override_and_persistence(tmp_path: Path) -> None:
    config = _make_config(tmp_path)
    cache_path = tmp_path / "token_cache.json"
    auth = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)

    with pytest.raises(AuthFatalError):
        auth.set_manual_token("   ")
    with pytest.raises(AuthFatalError):
        auth.set_manual_token("bad token with space")

    auth.set_manual_token("MANUAL_OVERRIDE_TOKEN_777")
    assert auth.get_auth_header() == {"Authorization": "TESTAPP123-100:MANUAL_OVERRIDE_TOKEN_777"}

    stored = json.loads(cache_path.read_text(encoding="utf-8"))
    assert stored["access_token"] == "MANUAL_OVERRIDE_TOKEN_777"
    assert stored["source"] == "manual"
    assert stored["ist_date"] == _ist_date_for(FIXED_TS_SAFE_WINDOW)

    # New instance picks up the manual token with zero HTTP calls
    auth_reloaded = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)
    assert auth_reloaded.get_auth_header() == {
        "Authorization": "TESTAPP123-100:MANUAL_OVERRIDE_TOKEN_777"
    }
    with respx.mock() as mock:
        async with httpx.AsyncClient() as client:
            tok = await auth_reloaded.refresh_access_token(client)
    assert tok == "MANUAL_OVERRIDE_TOKEN_777"
    assert len(mock.calls) == 0


async def test_zero_secret_leakage_in_logs_and_exceptions(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="src.auth")
    config = _make_config(tmp_path)
    cache_path = tmp_path / "token_cache.json"
    auth = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)

    leaked_msg = (
        f"Failure with pin={config.fyers_pin} totp={config.fyers_totp_key} "
        f"secret={config.fyers_secret_key} rk=RK_TOP_SECRET_1 "
        f"Authorization: Bearer SESS_SECRET_999 auth_code=AC_SECRET_888"
    )

    with respx.mock() as mock:
        mock.post(URL_SEND_LOGIN_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK_TOP_SECRET_1"})
        )
        mock.post(URL_VERIFY_OTP).mock(
            return_value=httpx.Response(
                400,
                json={"s": "error", "code": -99, "message": leaked_msg},
            )
        )

        async with httpx.AsyncClient() as client:
            with pytest.raises(AuthFatalError) as exc_info:
                await auth.refresh_access_token(client)

    auth.set_manual_token("MANUAL_SUPER_SECRET_TOKEN")
    combined_text = "\n".join(
        [str(exc_info.value), repr(auth), *(rec.getMessage() for rec in caplog.records)]
    )

    forbidden_fragments = [
        config.fyers_pin,
        config.fyers_totp_key,
        config.fyers_secret_key,
        config.fyers_client_id,
        config.fyers_app_id,
        "RK_TOP_SECRET_1",
        "SESS_SECRET_999",
        "AC_SECRET_888",
        "MANUAL_SUPER_SECRET_TOKEN",
    ]
    for fragment in forbidden_fragments:
        assert fragment not in combined_text, f"Secret fragment leaked: {fragment}"


@pytest.mark.parametrize(
    ("step4_payload", "headers", "expected_auth_code"),
    [
        (
            {
                "code": 308,
                "message": "",
                "Url": "https://trade.fyers.in/api-login/redirect-uri/index.html?s=ok&code=200&auth_code=AC_LIVE_308&state=pipeline",
            },
            {"Location": "https://trade.fyers.in/do-not-auto-follow"},
            "AC_LIVE_308",
        ),
        (
            {
                "s": "ok",
                "code": 308,
                "message": "",
                "Url": "https://trade.fyers.in/api-login/redirect-uri/index.html?s=ok&code=200&auth_code=AC_LIVE_308_OK&state=pipeline",
            },
            {},
            "AC_LIVE_308_OK",
        ),
        (
            {
                "code": 308,
                "message": "",
                "url": "https://trade.fyers.in/api-login/redirect-uri/index.html?s=ok&code=200&auth_code=AC_LOWER_URL&state=pipeline",
            },
            {},
            "AC_LOWER_URL",
        ),
        (
            {"code": 308, "message": ""},
            {
                "Location": "https://trade.fyers.in/api-login/redirect-uri/index.html?s=ok&code=200&auth_code=AC_LOC_HEADER&state=pipeline"
            },
            "AC_LOC_HEADER",
        ),
        (
            None,
            {
                "Location": "https://trade.fyers.in/api-login/redirect-uri/index.html?s=ok&code=200&auth_code=AC_EMPTY_308&state=pipeline"
            },
            "AC_EMPTY_308",
        ),
    ],
)
async def test_step4_token_live_http_308_variants_and_no_redirect_follow(
    tmp_path: Path,
    step4_payload: dict[str, Any] | None,
    headers: dict[str, str],
    expected_auth_code: str,
) -> None:
    config = _make_config(tmp_path)
    auth = AuthManager(config, tmp_path / "token_cache.json", now_fn=lambda: FIXED_TS_SAFE_WINDOW)

    with respx.mock(assert_all_called=True) as mock:
        mock.post(URL_SEND_LOGIN_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK1_S4"})
        )
        mock.post(URL_VERIFY_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "request_key": "RK2_S4"})
        )
        mock.post(URL_VERIFY_PIN).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "data": {"access_token": "SESS_S4"}})
        )
        if step4_payload is None:
            token_resp = httpx.Response(308, headers=headers)
        else:
            token_resp = httpx.Response(308, headers=headers, json=step4_payload)
        mock.post(URL_TOKEN).mock(return_value=token_resp)
        validate_route = mock.post(URL_VALIDATE_AUTHCODE).mock(
            return_value=httpx.Response(200, json={"s": "ok", "code": 200, "access_token": "DAILY_S4_TOK"})
        )

        # Explicitly configure follow_redirects=True to prove URL_TOKEN forces follow_redirects=False.
        async with httpx.AsyncClient(follow_redirects=True) as client:
            tok = await auth.refresh_access_token(client)

    assert tok == "DAILY_S4_TOK"
    validate_body = json.loads(validate_route.calls[0].request.content.decode("utf-8"))
    assert validate_body["code"] == expected_auth_code


@pytest.mark.parametrize("status_code", [200, 308])
async def test_step4_token_consent_payload_without_url_lists_redacted_keys(
    tmp_path: Path,
    status_code: int,
) -> None:
    config = _make_config(tmp_path)
    auth = AuthManager(config, tmp_path / "token_cache.json", now_fn=lambda: FIXED_TS_SAFE_WINDOW)

    with respx.mock(assert_all_called=True) as mock:
        mock.post(URL_SEND_LOGIN_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK1_CONSENT"})
        )
        mock.post(URL_VERIFY_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK2_CONSENT"})
        )
        mock.post(URL_VERIFY_PIN).mock(
            return_value=httpx.Response(200, json={"s": "ok", "data": {"access_token": "SESS_CONSENT"}})
        )
        mock.post(URL_TOKEN).mock(
            return_value=httpx.Response(
                status_code,
                json={
                    "code": status_code,
                    "message": f"Authorization pending for {config.fyers_client_id}",
                    "consent_required": True,
                    f"key_{config.fyers_pin}": "v",
                },
            )
        )

        async with httpx.AsyncClient() as client:
            with pytest.raises(AuthFatalError) as exc_info:
                await auth.refresh_access_token(client)

    err = str(exc_info.value)
    assert "consent_required" in err
    assert config.fyers_client_id not in err
    assert config.fyers_pin not in err
    assert "[REDACTED]" in err

    # Also verify redirect Url carrying ?s=ok&code=200 WITHOUT auth_code fails cleanly and reports keys.
    auth_no_ac = AuthManager(config, tmp_path / "token_cache_2.json", now_fn=lambda: FIXED_TS_SAFE_WINDOW)
    with respx.mock(assert_all_called=True) as mock:
        mock.post(URL_SEND_LOGIN_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK1_NO_AC"})
        )
        mock.post(URL_VERIFY_OTP).mock(
            return_value=httpx.Response(200, json={"s": "ok", "request_key": "RK2_NO_AC"})
        )
        mock.post(URL_VERIFY_PIN).mock(
            return_value=httpx.Response(200, json={"s": "ok", "data": {"access_token": "SESS_NO_AC"}})
        )
        mock.post(URL_TOKEN).mock(
            return_value=httpx.Response(
                status_code,
                json={
                    "code": 308,
                    "message": "",
                    "Url": "https://trade.fyers.in/api-login/redirect-uri/index.html?s=ok&code=200&state=pipeline",
                },
            )
        )
        async with httpx.AsyncClient() as client:
            with pytest.raises(AuthFatalError, match="auth_code") as exc_no_ac:
                await auth_no_ac.refresh_access_token(client)

    assert "Url" in str(exc_no_ac.value)


async def test_concurrent_single_flight_auth_failure_and_manual_recovery(tmp_path: Path) -> None:
    config = _make_config(tmp_path)
    cache_path = tmp_path / "token_cache.json"
    today_ist = _ist_date_for(FIXED_TS_SAFE_WINDOW)
    cache_path.write_text(
        json.dumps({"access_token": "EXPIRED_TOK", "ist_date": today_ist}),
        encoding="utf-8",
    )
    auth = AuthManager(config, cache_path, now_fn=lambda: FIXED_TS_SAFE_WINDOW)

    with respx.mock(assert_all_called=True) as mock:
        async def _slow_otp(_request: httpx.Request) -> httpx.Response:
            await asyncio.sleep(0.02)
            return httpx.Response(401, json={"s": "error", "code": -99, "message": "Invalid TOTP"})

        otp_route = mock.post(URL_SEND_LOGIN_OTP).mock(side_effect=_slow_otp)
        async with httpx.AsyncClient() as client:
            outcomes = await asyncio.gather(
                *(
                    auth.refresh_access_token(client, failed_token="EXPIRED_TOK")
                    for _ in range(6)
                ),
                return_exceptions=True,
            )

    assert all(isinstance(exc, AuthFatalError) for exc in outcomes)
    # Strictly 1 auth login attempt across all 6 concurrent waiting workers.
    assert otp_route.call_count == 1

    # Calling refresh_access_token again while halted stays blocked until manual recovery / clear.
    with respx.mock() as mock2:
        async with httpx.AsyncClient() as client2:
            with pytest.raises(AuthFatalError):
                await auth.refresh_access_token(client2, failed_token="EXPIRED_TOK")
        assert len(mock2.calls) == 0

    # Sidecar set-token updates cache file -> running AuthManager detects mtime/token change & recovers.
    import time as _t

    _t.sleep(0.02)
    cache_path.write_text(
        json.dumps({"access_token": "RECOVERED_MANUAL_TOK", "ist_date": today_ist, "source": "manual"}),
        encoding="utf-8",
    )
    auth.mark_proactive_refresh_done(today_ist)
    with respx.mock() as mock3:
        async with httpx.AsyncClient() as client3:
            tok = await auth.refresh_access_token(client3, failed_token="EXPIRED_TOK")
    assert tok == "RECOVERED_MANUAL_TOK"
    assert len(mock3.calls) == 0
    persisted = json.loads(cache_path.read_text(encoding="utf-8"))
    assert persisted["proactive_refresh_ist_date"] == today_ist


async def test_post_midnight_totp_login_does_not_skip_0628_proactive_refresh(tmp_path: Path) -> None:
    config = _make_config(tmp_path)
    cache_path = tmp_path / "state" / "token_cache.json"
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    ist_tz = timezone(timedelta(hours=5, minutes=30))

    # Stale cache from 2026-12-22 (even if 2026-12-22 had proactive refresh done)
    cache_path.write_text(
        json.dumps(
            {
                "access_token": "YESTERDAY_22_TOK",
                "ist_date": "2026-12-22",
                "proactive_refresh_ist_date": "2026-12-22",
            }
        ),
        encoding="utf-8",
    )

    clock = {"now": datetime(2026, 12, 23, 0, 1, 0, tzinfo=ist_tz).timestamp()}
    auth = AuthManager(config, cache_path, now_fn=lambda: clock["now"])
    assert auth.current_access_token is None

    # 1. Login at 00:01 IST on 2026-12-23
    with respx.mock(assert_all_called=True) as mock1:
        _mock_success_flow(mock1, access_token="MIDNIGHT_0001_TOK")
        async with httpx.AsyncClient() as client:
            tok_midnight = await auth.refresh_access_token(client)

    assert tok_midnight == "MIDNIGHT_0001_TOK"
    # Critical check: post-midnight login MUST NOT prematurely set proactive_refresh_ist_date to 2026-12-23!
    assert auth.proactive_refresh_ist_date != "2026-12-23"
    persisted = json.loads(cache_path.read_text(encoding="utf-8"))
    assert persisted.get("proactive_refresh_ist_date") != "2026-12-23"

    # 2. At 06:33 IST on 2026-12-23, passing failed_token forces fresh TOTP login for post-06:00 session
    clock["now"] = datetime(2026, 12, 23, 6, 33, 5, tzinfo=ist_tz).timestamp()
    with respx.mock(assert_all_called=True) as mock2:
        _mock_success_flow(mock2, access_token="MORNING_0633_TOK")
        async with httpx.AsyncClient() as client:
            tok_morning = await auth.refresh_access_token(client, failed_token=tok_midnight)

    assert tok_morning == "MORNING_0633_TOK"
    auth.mark_proactive_refresh_done("2026-12-23")
    assert auth.proactive_refresh_ist_date == "2026-12-23"


def _make_fake_jwt(claims: dict[str, Any]) -> str:
    hdr = base64.urlsafe_b64encode(b'{"alg":"HS256","typ":"JWT"}').decode("ascii").rstrip("=")
    body = base64.urlsafe_b64encode(json.dumps(claims).encode("utf-8")).decode("ascii").rstrip("=")
    return f"{hdr}.{body}.sig"


async def test_token_staleness_post_0630_and_jwt_exp_single_flight(tmp_path: Path) -> None:
    config = _make_config(tmp_path)
    cache_path = tmp_path / "state" / "token_cache.json"
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    ist_tz = timezone(timedelta(hours=5, minutes=30))

    # 1. Token issued at 00:03 IST on 2026-12-24; checked at 10:55 IST (>= 06:30 IST) -> single-flight refresh
    issued_0003 = datetime(2026, 12, 24, 0, 3, 4, tzinfo=ist_tz)
    now_1055 = datetime(2026, 12, 24, 10, 55, 0, tzinfo=ist_tz)
    cache_path.write_text(
        json.dumps(
            {
                "access_token": "PRE_0630_TOK",
                "ist_date": "2026-12-24",
                "updated_at_utc": issued_0003.astimezone(timezone.utc).isoformat(),
            }
        ),
        encoding="utf-8",
    )
    clock = {"now": now_1055.timestamp()}
    auth = AuthManager(config, cache_path, now_fn=lambda: clock["now"])
    assert auth.is_token_stale() == (True, "issued_before_0630_ist")

    fresh_jwt = _make_fake_jwt(
        {
            "iat": int(now_1055.timestamp()),
            "exp": int((now_1055 + timedelta(hours=8)).timestamp()),
        }
    )
    with respx.mock(assert_all_called=True) as mock:
        routes = _mock_success_flow(mock, access_token=fresh_jwt, delay_sec=0.02)
        send_route = mock.routes[0]
        async with httpx.AsyncClient() as client:
            res = await asyncio.gather(*(auth.ensure_fresh_token_if_stale(client) for _ in range(6)))
        assert mock.calls and len([c for c in mock.calls if str(c.request.url) == URL_SEND_LOGIN_OTP]) == 1
    assert res == [fresh_jwt] * 6
    assert send_route.call_count == 1
    assert auth.is_token_stale() == (False, None)

    # 2. Token issued at 06:35 IST stays valid at 10:55 IST -> zero HTTP calls
    with respx.mock() as mock2:
        async with httpx.AsyncClient() as client2:
            reused = await auth.ensure_fresh_token_if_stale(client2)
        assert len(mock2.calls) == 0
    assert reused == fresh_jwt

    # 3. JWT within 5 minutes of expiry triggers single-flight refresh even when issued after 06:30
    exp_soon = _make_fake_jwt(
        {
            "iat": int(now_1055.timestamp()),
            "exp": int(now_1055.timestamp()) + 240,  # 4m <= 5m leeway
        }
    )
    auth.set_manual_token(exp_soon)
    assert auth.is_token_stale() == (True, "jwt_exp_expired_or_within_5m")
    with respx.mock(assert_all_called=True) as mock3:
        _mock_success_flow(mock3, access_token=fresh_jwt)
        send_route3 = mock3.routes[0]
        async with httpx.AsyncClient() as client3:
            assert await auth.ensure_fresh_token_if_stale(client3) == fresh_jwt
    assert send_route3.call_count == 1
    assert routes is not None
