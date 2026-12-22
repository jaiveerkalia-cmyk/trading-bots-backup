"""Step 0 (Gate 2): Live FYERS API v3 & Headless TOTP Contract Probe (<15 data requests).

Verifies:
1. Single-shot headless TOTP authentication (anti-lockout: zero retries on failure).
2. HTTP/2 vs HTTP/1.1 negotiation and median round-trip latency.
3. NSE, BSE, and MCX expired expiry-dates, contract lists, and 1-minute candle columns.
4. Renamed/merged equity F&O ticker behavior (MCDOWELL-N, UNITDSPR, HDFC).
5. Pre-floor historical date error code (e.g. 2018-01-01).

Writes an anonymized diagnostic report to ``data/state/probe_report.json``.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import json
import os
import statistics
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Optional, Sequence
from urllib.parse import parse_qs, urlparse

import httpx
import pyotp
from dotenv import dotenv_values

try:
    from src.discovery import normalize_symbol_master, resolve_mcx_front_month_futures
except ImportError:  # pragma: no cover - fallback when executed directly from scripts/
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from src.discovery import normalize_symbol_master, resolve_mcx_front_month_futures

try:
    from zoneinfo import ZoneInfo

    _IST: Any = ZoneInfo("Asia/Kolkata")
except Exception:
    _IST = timezone(timedelta(hours=5, minutes=30))

AUTH_SEND_OTP_URL = "https://api-t2.fyers.in/vagator/v2/send_login_otp_v2"
AUTH_VERIFY_OTP_URL = "https://api-t2.fyers.in/vagator/v2/verify_otp"
AUTH_VERIFY_PIN_URL = "https://api-t2.fyers.in/vagator/v2/verify_pin_v2"
AUTH_TOKEN_URL = "https://api-t1.fyers.in/api/v3/token"
AUTH_VALIDATE_URL = "https://api-t1.fyers.in/api/v3/validate-authcode"

EXPIRY_DATES_URL = "https://api-t1.fyers.in/data/history/fno/expired/expiry-dates"
UNDERLYING_SYMBOLS_URL = "https://api-t1.fyers.in/data/history/fno/expired/underlying-symbols"
HISTORICAL_DATA_URL = "https://api-t1.fyers.in/data/history/fno/expired/historical-data"
MCX_SYM_MASTER_URL = "https://public.fyers.in/sym_details/MCX_COM_sym_master.json"

MAX_DATA_REQUESTS = 14
DEFAULT_TIMEOUT = httpx.Timeout(20.0, connect=10.0)


class AuthProbeError(RuntimeError):
    """Raised when single-shot TOTP authentication fails (never retried)."""


def _now_ist() -> datetime:
    return datetime.now(_IST)


def _format_ts_ist(raw_ts: Any) -> Optional[str]:
    if not isinstance(raw_ts, (int, float)):
        return None
    epoch_s = float(raw_ts)
    if epoch_s > 10_000_000_000:
        epoch_s /= 1000.0
    dt = datetime.fromtimestamp(epoch_s, tz=timezone.utc).astimezone(_IST)
    return dt.isoformat()


def _sanitize_text(text: Optional[str], secrets: Sequence[str]) -> str:
    if not text:
        return ""
    cleaned = str(text)
    for secret in secrets:
        if secret and len(secret) >= 3:
            cleaned = cleaned.replace(secret, "***REDACTED***")
    return cleaned


def _parse_bool(raw: Optional[str], default: bool = True) -> bool:
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _load_env_settings(env_file: Optional[Path]) -> dict[str, str]:
    merged: dict[str, str] = {}
    if env_file is not None and env_file.exists():
        for k, v in dotenv_values(env_file).items():
            if v is not None:
                merged[k] = str(v)
    for k, v in os.environ.items():
        if v:
            merged[k] = v
    return merged


def _extract_error_meta(resp: httpx.Response, secrets: Sequence[str]) -> tuple[Optional[str], Optional[int], str]:
    try:
        payload = resp.json()
    except ValueError:
        return None, None, _sanitize_text(resp.text[:300], secrets)
    s_val = payload.get("s")
    code_val = payload.get("code")
    msg_val = payload.get("message") or payload.get("msg") or ""
    return (
        str(s_val) if s_val is not None else None,
        int(code_val) if isinstance(code_val, (int, float)) else None,
        _sanitize_text(str(msg_val), secrets),
    )


async def authenticate_single_shot(
    client: httpx.AsyncClient,
    settings: dict[str, str],
    *,
    now_fn: Callable[[], float] = time.time,
    sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
) -> tuple[str, dict[str, Any]]:
    """Execute FYERS Section 4A headless TOTP auth in a strict single-shot pass."""
    required = (
        "FYERS_CLIENT_ID",
        "FYERS_APP_ID",
        "FYERS_SECRET_KEY",
        "FYERS_REDIRECT_URI",
        "FYERS_PIN",
        "FYERS_TOTP_KEY",
    )
    missing = [key for key in required if not settings.get(key, "").strip()]
    if missing:
        raise AuthProbeError(f"Missing required credentials in env: {', '.join(missing)}")

    client_id = settings["FYERS_CLIENT_ID"].strip()
    fyers_app_id = settings["FYERS_APP_ID"].strip()
    secret_key = settings["FYERS_SECRET_KEY"].strip()
    redirect_uri = settings["FYERS_REDIRECT_URI"].strip()
    pin = settings["FYERS_PIN"].strip()
    totp_key = settings["FYERS_TOTP_KEY"].strip()

    if "-" not in fyers_app_id:
        raise AuthProbeError("FYERS_APP_ID must include '-' suffix (e.g. XXXXXXXXXX-100)")

    app_id, app_type = fyers_app_id.rsplit("-", 1)
    secrets: list[str] = [client_id, fyers_app_id, app_id, secret_key, pin, totp_key]

    try:
        # Step 1: send_login_otp_v2 (app_id MUST be string "2")
        r1 = await client.post(
            AUTH_SEND_OTP_URL,
            json={
                "fy_id": base64.b64encode(client_id.encode("utf-8")).decode("ascii"),
                "app_id": "2",
            },
        )
        if r1.status_code != 200:
            _, code, msg = _extract_error_meta(r1, secrets)
            raise AuthProbeError(f"Step 1 send_login_otp_v2 failed (http={r1.status_code}, code={code}): {msg}")
        p1 = r1.json()
        request_key = p1.get("request_key") or (p1.get("data") or {}).get("request_key")
        if not request_key:
            raise AuthProbeError("Step 1 send_login_otp_v2 response missing request_key")
        secrets.append(str(request_key))

        # Step 2: 30-second OTP boundary guard
        boundary_guard_triggered = False
        if int(now_fn()) % 30 >= 27:
            boundary_guard_triggered = True
            await sleep_fn(4.0)

        # Step 3: verify_otp
        otp = pyotp.TOTP(totp_key).now()
        secrets.append(otp)
        r2 = await client.post(
            AUTH_VERIFY_OTP_URL,
            json={"request_key": request_key, "otp": otp},
        )
        if r2.status_code != 200:
            _, code, msg = _extract_error_meta(r2, secrets)
            raise AuthProbeError(f"Step 2 verify_otp failed (http={r2.status_code}, code={code}): {msg}")
        p2 = r2.json()
        if p2.get("s") == "error":
            raise AuthProbeError(
                f"Step 2 verify_otp rejected (code={p2.get('code')}): {_sanitize_text(p2.get('message'), secrets)}"
            )
        request_key_2 = p2.get("request_key") or (p2.get("data") or {}).get("request_key") or request_key
        secrets.append(str(request_key_2))

        # Step 4: verify_pin_v2
        r3 = await client.post(
            AUTH_VERIFY_PIN_URL,
            json={
                "request_key": request_key_2,
                "identity_type": "pin",
                "identifier": base64.b64encode(pin.encode("utf-8")).decode("ascii"),
            },
        )
        if r3.status_code != 200:
            _, code, msg = _extract_error_meta(r3, secrets)
            raise AuthProbeError(f"Step 3 verify_pin_v2 failed (http={r3.status_code}, code={code}): {msg}")
        p3 = r3.json()
        if p3.get("s") == "error":
            raise AuthProbeError(
                f"Step 3 verify_pin_v2 rejected (code={p3.get('code')}): {_sanitize_text(p3.get('message'), secrets)}"
            )
        session_token = (p3.get("data") or {}).get("access_token") or p3.get("access_token")
        if not session_token:
            raise AuthProbeError("Step 3 verify_pin_v2 response missing trade session access_token")
        secrets.append(str(session_token))

        # Step 5: api/v3/token (FYERS returns HTTP 200 or 308; never auto-follow redirects)
        r4 = await client.post(
            AUTH_TOKEN_URL,
            headers={"Authorization": f"Bearer {session_token}"},
            follow_redirects=False,
            json={
                "fyers_id": client_id,
                "app_id": app_id,
                "redirect_uri": redirect_uri,
                "appType": app_type,
                "code_challenge": "",
                "state": "pipeline",
                "scope": "",
                "nonce": "",
                "response_type": "code",
                "create_cookie": True,
            },
        )
        if r4.status_code not in (200, 308):
            _, code, msg = _extract_error_meta(r4, secrets)
            raise AuthProbeError(f"Step 4 token failed (http={r4.status_code}, code={code}): {msg}")

        p4: dict[str, Any]
        if r4.status_code == 308 and not r4.content.strip():
            p4 = {}
        else:
            try:
                parsed_p4 = r4.json()
            except ValueError as exc:
                raise AuthProbeError(
                    f"Step 4 token returned invalid JSON (http={r4.status_code})."
                ) from exc
            if not isinstance(parsed_p4, dict):
                raise AuthProbeError(
                    f"Step 4 token returned unexpected JSON payload type (http={r4.status_code})."
                )
            p4 = parsed_p4

        if str(p4.get("s", "")).lower() == "error":
            raise AuthProbeError(
                f"Step 4 token rejected (http={r4.status_code}, code={p4.get('code')}): "
                f"{_sanitize_text(p4.get('message'), secrets)}"
            )

        p4_data = p4.get("data") if isinstance(p4.get("data"), dict) else {}
        raw_redirect = (
            p4.get("Url")
            or p4.get("url")
            or p4_data.get("Url")
            or p4_data.get("url")
            or r4.headers.get("Location")
        )
        redirect_url = raw_redirect.strip() if isinstance(raw_redirect, str) else ""
        top_keys = [_sanitize_text(str(k), secrets) for k in sorted(p4.keys(), key=str)]
        if not redirect_url:
            raise AuthProbeError(
                f"Step 4 token response missing redirect Url/Location "
                f"(http={r4.status_code}, code={p4.get('code')}, keys={top_keys}): "
                f"{_sanitize_text(p4.get('message'), secrets)}"
            )
        qs = parse_qs(urlparse(redirect_url).query)
        auth_codes = qs.get("auth_code") or []
        auth_code = auth_codes[0].strip() if auth_codes and isinstance(auth_codes[0], str) else ""
        if not auth_code:
            raise AuthProbeError(
                f"Step 4 token redirect Url missing auth_code query param "
                f"(http={r4.status_code}, code={p4.get('code')}, keys={top_keys})"
            )
        secrets.append(auth_code)

        # Step 6: validate-authcode
        app_id_hash = hashlib.sha256(f"{fyers_app_id}:{secret_key}".encode("utf-8")).hexdigest()
        r5 = await client.post(
            AUTH_VALIDATE_URL,
            json={
                "grant_type": "authorization_code",
                "appIdHash": app_id_hash,
                "code": auth_code,
            },
        )
        if r5.status_code != 200:
            _, code, msg = _extract_error_meta(r5, secrets)
            raise AuthProbeError(f"Step 5 validate-authcode failed (http={r5.status_code}, code={code}): {msg}")
        p5 = r5.json()
        access_token = p5.get("access_token") or (p5.get("data") or {}).get("access_token")
        if not access_token or p5.get("s") == "error":
            raise AuthProbeError(
                f"Step 5 validate-authcode rejected (code={p5.get('code')}): {_sanitize_text(p5.get('message'), secrets)}"
            )
        secrets.append(str(access_token))
    except AuthProbeError:
        raise
    except httpx.HTTPError as exc:
        raise AuthProbeError(f"Network error during single-shot TOTP auth: {type(exc).__name__}") from exc

    return str(access_token), {
        "ok": True,
        "app_type": app_type,
        "boundary_guard_triggered": boundary_guard_triggered,
        "token_obtained": True,
        "error": None,
    }


async def probe_http2(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    *,
    samples: int = 1,
) -> tuple[str, float]:
    """Measure negotiated HTTP protocol version and median RTT latency (ms)."""
    if samples < 1:
        raise ValueError("samples must be >= 1")

    latencies_ms: list[float] = []
    http_version = "UNKNOWN"
    params = {
        "symbol": "NSE:NIFTY50-INDEX",
        "range_from": "2024-01-01",
        "range_to": "2024-01-31",
        "date_format": 1,
    }
    for _ in range(samples):
        t0 = time.perf_counter()
        resp = await client.get(EXPIRY_DATES_URL, params=params, headers=headers)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        latencies_ms.append(elapsed_ms)
        http_version = resp.http_version or http_version

    return http_version, round(statistics.median(latencies_ms), 2)


async def probe_symbol(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    symbol: str,
    start: str,
    end: str,
    *,
    fetch_contracts: bool = True,
    fetch_candles: bool = True,
) -> dict[str, Any]:
    """Probe expiry-dates, optional contracts, and optional 1m candles for a symbol."""
    exchange = symbol.split(":", 1)[0].upper()
    requests_made = 0
    latencies_ms: list[float] = []
    result: dict[str, Any] = {
        "symbol": symbol,
        "exchange": exchange,
        "range_from": start,
        "range_to": end,
        "requests_made": 0,
        "latencies_ms": latencies_ms,
        "expiry_probe": None,
        "contracts_probe": None,
        "candles_probe": None,
        "error": None,
    }

    try:
        t0 = time.perf_counter()
        exp_resp = await client.get(
            EXPIRY_DATES_URL,
            params={
                "symbol": symbol,
                "range_from": start,
                "range_to": end,
                "date_format": 1,
            },
            headers=headers,
        )
        latencies_ms.append(round((time.perf_counter() - t0) * 1000.0, 2))
        requests_made += 1

        exp_payload = exp_resp.json() if exp_resp.content else {}
        exp_data = exp_payload.get("data") or {}
        expiry_dates = exp_data.get("expiry_dates") or {}
        fut_expiries = list(expiry_dates.get("futures") or [])
        opt_expiries = list(expiry_dates.get("options") or [])
        result["expiry_probe"] = {
            "http_status": exp_resp.status_code,
            "http_version": exp_resp.http_version,
            "s": exp_payload.get("s"),
            "code": exp_payload.get("code"),
            "message": str(exp_payload.get("message") or ""),
            "futures_count": len(fut_expiries),
            "options_count": len(opt_expiries),
            "sample_futures_expiries": fut_expiries[-3:],
            "sample_options_expiries": opt_expiries[-3:],
        }

        if not fetch_contracts or exp_resp.status_code != 200 or exp_payload.get("s") != "ok":
            result["requests_made"] = requests_made
            return result

        if exchange in ("NSE", "BSE"):
            sample_expiry = opt_expiries[-1] if opt_expiries else (fut_expiries[-1] if fut_expiries else None)
        else:
            sample_expiry = fut_expiries[-1] if fut_expiries else (opt_expiries[-1] if opt_expiries else None)

        if not sample_expiry:
            result["requests_made"] = requests_made
            return result

        t1 = time.perf_counter()
        con_resp = await client.get(
            UNDERLYING_SYMBOLS_URL,
            params={"symbol": symbol, "expiry_date": sample_expiry},
            headers=headers,
        )
        latencies_ms.append(round((time.perf_counter() - t1) * 1000.0, 2))
        requests_made += 1

        con_payload = con_resp.json() if con_resp.content else {}
        contracts_obj = (con_payload.get("data") or {}).get("contracts") or {}
        fut_contracts = list(contracts_obj.get("futures") or [])
        opt_contracts = list(contracts_obj.get("options") or [])
        result["contracts_probe"] = {
            "expiry_date": sample_expiry,
            "http_status": con_resp.status_code,
            "s": con_payload.get("s"),
            "code": con_payload.get("code"),
            "message": str(con_payload.get("message") or ""),
            "futures_count": len(fut_contracts),
            "options_count": len(opt_contracts),
            "sample_futures_contracts": fut_contracts[:3],
            "sample_options_contracts": opt_contracts[:3],
        }

        if not fetch_candles or con_resp.status_code != 200 or con_payload.get("s") != "ok":
            result["requests_made"] = requests_made
            return result

        sample_contract: Optional[str] = None
        instrument_type = ""
        if exchange in ("NSE", "BSE"):
            if opt_contracts:
                sample_contract = opt_contracts[len(opt_contracts) // 2]
                instrument_type = "OPT"
            elif fut_contracts:
                sample_contract = fut_contracts[0]
                instrument_type = "FUT"
        else:
            if fut_contracts:
                sample_contract = fut_contracts[0]
                instrument_type = "FUT"
            elif opt_contracts:
                sample_contract = opt_contracts[len(opt_contracts) // 2]
                instrument_type = "OPT"

        if not sample_contract:
            result["requests_made"] = requests_made
            return result

        expiry_dt = date.fromisoformat(sample_expiry)
        start_dt = date.fromisoformat(start)
        candle_from = max(start_dt, expiry_dt - timedelta(days=5)).isoformat()
        candle_to = expiry_dt.isoformat()

        # Hard invariant: include_greeks=1 ONLY on NSE/BSE OPT; never on FUT or MCX.
        send_greeks = (exchange in ("NSE", "BSE")) and (instrument_type == "OPT")
        candle_params: dict[str, Any] = {
            "symbol": sample_contract,
            "resolution": "1",
            "date_format": 1,
            "range_from": candle_from,
            "range_to": candle_to,
            "include_oi": 1,
        }
        if send_greeks:
            candle_params["include_greeks"] = 1

        t2 = time.perf_counter()
        can_resp = await client.get(HISTORICAL_DATA_URL, params=candle_params, headers=headers)
        latencies_ms.append(round((time.perf_counter() - t2) * 1000.0, 2))
        requests_made += 1

        can_payload = can_resp.json() if can_resp.content else {}
        columns = [str(col) for col in (can_payload.get("columns") or [])]
        candles = can_payload.get("candles") or []
        col_lower = [col.lower() for col in columns]

        oi_column = next((columns[i] for i, name in enumerate(col_lower) if name in ("open_interest", "oi")), None)
        iv_column = next((columns[i] for i, name in enumerate(col_lower) if name in ("implied_volatility", "iv")), None)
        greek_columns = [columns[i] for i, name in enumerate(col_lower) if name in ("delta", "gamma", "theta", "vega")]
        ts_idx = next((i for i, name in enumerate(col_lower) if name in ("timestamp", "ts", "time", "t")), 0)

        first_ts_ist: Optional[str] = None
        last_ts_ist: Optional[str] = None
        if candles and len(candles[0]) > ts_idx and len(candles[-1]) > ts_idx:
            first_ts_ist = _format_ts_ist(candles[0][ts_idx])
            last_ts_ist = _format_ts_ist(candles[-1][ts_idx])

        result["candles_probe"] = {
            "contract_symbol": sample_contract,
            "instrument_type": instrument_type,
            "include_greeks_sent": send_greeks,
            "range_from": candle_from,
            "range_to": candle_to,
            "http_status": can_resp.status_code,
            "s": can_payload.get("s"),
            "code": can_payload.get("code"),
            "message": str(can_payload.get("message") or ""),
            "columns": columns,
            "column_count": len(columns),
            "oi_column": oi_column,
            "iv_column": iv_column,
            "greek_columns": greek_columns,
            "row_count": len(candles),
            "first_ts_ist": first_ts_ist,
            "last_ts_ist": last_ts_ist,
        }
    except (httpx.HTTPError, ValueError) as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"

    result["requests_made"] = requests_made
    return result


async def resolve_mcx_probe_symbol(
    client: httpx.AsyncClient,
    root: str = "CRUDEOIL",
    *,
    now_utc_epoch: Optional[int] = None,
) -> Optional[str]:
    """Resolve active front-month MCX futures ticker from public MCX_COM_sym_master.json."""
    try:
        resp = await client.get(MCX_SYM_MASTER_URL)
        resp.raise_for_status()
        try:
            master = normalize_symbol_master(resp.json())
        except ValueError:
            master = normalize_symbol_master(None, resp.text)
    except (httpx.HTTPError, ValueError):
        return None

    resolved = resolve_mcx_front_month_futures(master, root, now_utc_epoch=now_utc_epoch)
    fallback_bare = f"MCX:{root.strip().upper()}"
    return resolved if resolved != fallback_bare else None


def _strip_latencies(probe_dict: dict[str, Any], secrets: Sequence[str] = ()) -> dict[str, Any]:
    cleaned = dict(probe_dict)
    cleaned.pop("latencies_ms", None)
    if secrets:
        if cleaned.get("error"):
            cleaned["error"] = _sanitize_text(cleaned["error"], secrets)
        for section_key in ("expiry_probe", "contracts_probe", "candles_probe"):
            section = cleaned.get(section_key)
            if isinstance(section, dict) and section.get("message"):
                section = dict(section)
                section["message"] = _sanitize_text(section["message"], secrets)
                cleaned[section_key] = section
    return cleaned


def _write_json_report(report_path: Path, report: dict[str, Any]) -> None:
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, sort_keys=False) + "\n", encoding="utf-8")


async def run_probe(args: argparse.Namespace) -> tuple[int, dict[str, Any]]:
    settings = _load_env_settings(Path(args.env_file) if args.env_file else None)
    data_root = Path(settings.get("DATA_ROOT", "./data"))
    report_path = Path(args.report_path) if args.report_path else data_root / "state" / "probe_report.json"

    use_http2 = _parse_bool(settings.get("USE_HTTP2"), default=True) if not args.http1 else False
    secrets = [
        settings.get("FYERS_CLIENT_ID", ""),
        settings.get("FYERS_APP_ID", ""),
        settings.get("FYERS_SECRET_KEY", ""),
        settings.get("FYERS_PIN", ""),
        settings.get("FYERS_TOTP_KEY", ""),
    ]

    report: dict[str, Any] = {
        "timestamp_ist": _now_ist().isoformat(),
        "mode": "test-auth" if args.test_auth else "full",
        "auth": {
            "ok": False,
            "app_type": settings.get("FYERS_APP_ID", "").rsplit("-", 1)[-1]
            if "-" in settings.get("FYERS_APP_ID", "")
            else None,
            "boundary_guard_triggered": False,
            "token_obtained": False,
            "error": None,
        },
        "http": None,
        "probes": {},
        "renamed_tickers": {},
        "pre_floor_probe": None,
        "requests_made": 0,
        "recommended_env": {},
    }

    async with httpx.AsyncClient(http2=use_http2, timeout=DEFAULT_TIMEOUT) as client:
        access_token = args.access_token
        if access_token:
            fyers_app_id = settings.get("FYERS_APP_ID", "").strip()
            if "-" not in fyers_app_id:
                report["auth"]["error"] = "FYERS_APP_ID must include '-' suffix when using --access-token"
                _write_json_report(report_path, report)
                return 1, report
            report["auth"] = {
                "ok": True,
                "app_type": fyers_app_id.rsplit("-", 1)[1],
                "boundary_guard_triggered": False,
                "token_obtained": True,
                "error": None,
            }
        else:
            try:
                access_token, auth_meta = await authenticate_single_shot(client, settings)
                report["auth"] = auth_meta
            except AuthProbeError as exc:
                report["auth"]["error"] = _sanitize_text(str(exc), secrets)
                _write_json_report(report_path, report)
                return 1, report

        if args.test_auth:
            _write_json_report(report_path, report)
            return 0, report

        fyers_app_id = settings["FYERS_APP_ID"].strip()
        headers = {"Authorization": f"{fyers_app_id}:{access_token}"}
        data_secrets = [
            settings.get("FYERS_CLIENT_ID", ""),
            fyers_app_id,
            fyers_app_id.rsplit("-", 1)[0],
            settings.get("FYERS_SECRET_KEY", ""),
            settings.get("FYERS_TOTP_KEY", ""),
            access_token,
        ]

        yesterday_ist = _now_ist().date() - timedelta(days=1)
        end_str = args.end or yesterday_ist.isoformat()
        start_str = args.start or (date.fromisoformat(end_str) - timedelta(days=365)).isoformat()

        total_requests = 0
        all_latencies_ms: list[float] = []

        # 1. HTTP/2 & RTT probe (1 request)
        try:
            http_version, http_probe_latency = await probe_http2(client, headers, samples=1)
            total_requests += 1
            all_latencies_ms.append(http_probe_latency)
            http_error = None
        except httpx.HTTPError as exc:
            http_version = "ERROR"
            http_probe_latency = -1.0
            total_requests += 1
            http_error = type(exc).__name__

        # 2. NSE & BSE index probes (up to 3 requests each)
        nse_probe = await probe_symbol(client, headers, "NSE:NIFTY50-INDEX", start_str, end_str)
        total_requests += nse_probe["requests_made"]
        all_latencies_ms.extend(nse_probe["latencies_ms"])

        bse_probe = await probe_symbol(client, headers, "BSE:SENSEX-INDEX", start_str, end_str)
        total_requests += bse_probe["requests_made"]
        all_latencies_ms.extend(bse_probe["latencies_ms"])

        # 3. MCX probe (budget up to 3 requests total across primary + fallbacks)
        mcx_budget = 3
        mcx_candidates: list[str] = []
        if args.mcx_symbol:
            mcx_candidates.append(args.mcx_symbol)
        else:
            resolved_mcx = await resolve_mcx_probe_symbol(client, "CRUDEOIL")
            if resolved_mcx:
                mcx_candidates.append(resolved_mcx)
        for fallback in ("MCX:CRUDEOIL", "MCX:CRUDEOIL-COM", "MCX:CRUDEOILM", "MCX:GOLDM"):
            if fallback not in mcx_candidates:
                mcx_candidates.append(fallback)

        mcx_attempts: list[dict[str, Any]] = []
        mcx_selected: Optional[dict[str, Any]] = None
        mcx_used = 0
        for candidate in mcx_candidates:
            remaining_mcx = mcx_budget - mcx_used
            if remaining_mcx <= 0:
                break
            can_fetch_contracts = remaining_mcx >= 2
            can_fetch_candles = remaining_mcx >= 3
            attempt = await probe_symbol(
                client,
                headers,
                candidate,
                start_str,
                end_str,
                fetch_contracts=can_fetch_contracts,
                fetch_candles=can_fetch_candles,
            )
            mcx_used += attempt["requests_made"]
            total_requests += attempt["requests_made"]
            all_latencies_ms.extend(attempt["latencies_ms"])
            mcx_attempts.append(_strip_latencies(attempt, data_secrets))
            exp = attempt.get("expiry_probe") or {}
            if exp.get("s") == "ok" and (exp.get("futures_count", 0) + exp.get("options_count", 0)) > 0:
                mcx_selected = _strip_latencies(attempt, data_secrets)
                break

        report["probes"] = {
            "nse_index": _strip_latencies(nse_probe, data_secrets),
            "bse_index": _strip_latencies(bse_probe, data_secrets),
            "mcx_commodity": mcx_selected or (mcx_attempts[-1] if mcx_attempts else None),
            "mcx_attempts": mcx_attempts,
        }

        # 4. Renamed / merged equity F&O tickers (3 requests, expiry-dates only)
        renamed_targets = [
            ("NSE:MCDOWELL-N-EQ", "2024-01-01", "2024-12-31"),
            ("NSE:UNITDSPR-EQ", "2024-01-01", "2024-12-31"),
            ("NSE:HDFC-EQ", "2023-01-01", "2023-12-31"),
        ]
        for ticker, r_start, r_end in renamed_targets:
            if total_requests >= MAX_DATA_REQUESTS - 1:
                break
            res = await probe_symbol(
                client,
                headers,
                ticker,
                r_start,
                r_end,
                fetch_contracts=False,
                fetch_candles=False,
            )
            total_requests += res["requests_made"]
            all_latencies_ms.extend(res["latencies_ms"])
            report["renamed_tickers"][ticker] = _strip_latencies(res, data_secrets)

        # 5. Pre-floor historical error code probe (1 request: 2018-01-01 < 2018-10-10)
        if total_requests < MAX_DATA_REQUESTS:
            floor_res = await probe_symbol(
                client,
                headers,
                "NSE:NIFTY50-INDEX",
                "2018-01-01",
                "2018-01-31",
                fetch_contracts=False,
                fetch_candles=False,
            )
            total_requests += floor_res["requests_made"]
            all_latencies_ms.extend(floor_res["latencies_ms"])
            report["pre_floor_probe"] = _strip_latencies(floor_res, data_secrets)

        overall_median_ms = round(statistics.median(all_latencies_ms), 2) if all_latencies_ms else -1.0
        report["http"] = {
            "http_version": http_version,
            "probe_latency_ms": http_probe_latency,
            "overall_median_latency_ms": overall_median_ms,
            "error": http_error,
        }
        report["requests_made"] = total_requests
        report["recommended_env"] = {
            "USE_HTTP2": "true" if http_version == "HTTP/2" else "false",
            "MAX_CONCURRENCY": 10 if 0 < overall_median_ms <= 250 else 6,
        }

    _write_json_report(report_path, report)
    return 0, report


def _print_summary(report: dict[str, Any], report_path: Path) -> None:
    print("=== FYERS Gate 2 Probe Summary ===")
    auth = report.get("auth") or {}
    print(f"Auth OK         : {auth.get('ok')} (app_type={auth.get('app_type')})")
    if auth.get("error"):
        print(f"Auth Error      : {auth['error']}")
    if report.get("mode") == "test-auth":
        print(f"Report written  : {report_path}")
        return

    http_info = report.get("http") or {}
    print(
        f"HTTP Version    : {http_info.get('http_version')} "
        f"| probe_ms={http_info.get('probe_latency_ms')} "
        f"| median_ms={http_info.get('overall_median_latency_ms')}"
    )
    print(f"Data Requests   : {report.get('requests_made')} / {MAX_DATA_REQUESTS} max")

    for label, key in (("NSE Index", "nse_index"), ("BSE Index", "bse_index"), ("MCX", "mcx_commodity")):
        p = (report.get("probes") or {}).get(key) or {}
        exp = p.get("expiry_probe") or {}
        can = p.get("candles_probe") or {}
        print(
            f"{label:<15} : {p.get('symbol')} | exp(F/O)={exp.get('futures_count', 0)}/{exp.get('options_count', 0)} "
            f"| iv_col={can.get('iv_column')} | greeks={can.get('include_greeks_sent')} | rows={can.get('row_count')}"
        )

    floor = (report.get("pre_floor_probe") or {}).get("expiry_probe") or {}
    print(f"Pre-Floor 2018  : s={floor.get('s')} code={floor.get('code')} msg={floor.get('message')}")
    for ticker, res in (report.get("renamed_tickers") or {}).items():
        exp = res.get("expiry_probe") or {}
        print(f"Renamed {ticker:<18}: s={exp.get('s')} exp(F/O)={exp.get('futures_count', 0)}/{exp.get('options_count', 0)}")
    print(f"Recommended .env: {report.get('recommended_env')}")
    print(f"Report written  : {report_path}")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Step 0 (Gate 2): FYERS API v3 & TOTP Contract Probe")
    parser.add_argument("--test-auth", action="store_true", help="Run single-shot headless TOTP auth check only")
    parser.add_argument("--env-file", default=".env", help="Path to .env file (default: .env)")
    parser.add_argument("--report-path", default=None, help="Output JSON path (default: DATA_ROOT/state/probe_report.json)")
    parser.add_argument("--start", default=None, help="Probe range start YYYY-MM-DD (default: 365 days before end)")
    parser.add_argument("--end", default=None, help="Probe range end YYYY-MM-DD (default: yesterday IST)")
    parser.add_argument(
        "--mcx-symbol",
        default=None,
        help="Optional explicit MCX symbol override (default: resolve active CRUDEOIL front-month futures from MCX_COM_sym_master.json)",
    )
    parser.add_argument("--http1", action="store_true", help="Force HTTP/1.1 instead of HTTP/2")
    parser.add_argument("--access-token", default=None, help="Optional pre-fetched daily access_token (skips TOTP)")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)

    settings = _load_env_settings(Path(args.env_file) if args.env_file else None)
    data_root = Path(settings.get("DATA_ROOT", "./data"))
    report_path = Path(args.report_path) if args.report_path else data_root / "state" / "probe_report.json"

    exit_code, report = asyncio.run(run_probe(args))
    _print_summary(report, report_path)
    if exit_code != 0:
        sys.exit(exit_code)


if __name__ == "__main__":
    main()
