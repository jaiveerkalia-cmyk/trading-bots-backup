"""Headless TOTP authentication manager with strict 1-attempt anti-lockout policy."""

from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timedelta, timezone, tzinfo
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import re
import time
from typing import Any, Awaitable, Callable, Iterable, Optional
from urllib.parse import parse_qs, urlsplit

import httpx
import pyotp

from src.config import AppConfig

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover - Python 3.8 fallback
    ZoneInfo = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)

URL_SEND_LOGIN_OTP = "https://api-t2.fyers.in/vagator/v2/send_login_otp_v2"
URL_VERIFY_OTP = "https://api-t2.fyers.in/vagator/v2/verify_otp"
URL_VERIFY_PIN = "https://api-t2.fyers.in/vagator/v2/verify_pin_v2"
URL_TOKEN = "https://api-t1.fyers.in/api/v3/token"
URL_VALIDATE_AUTHCODE = "https://api-t1.fyers.in/api/v3/validate-authcode"

TOTP_ROLLOVER_THRESHOLD_SEC = 27
TOTP_ROLLOVER_SLEEP_SEC = 4.0
TOKEN_DAILY_RESET_HOUR_IST = 6
TOKEN_DAILY_RESET_MINUTE_IST = 30
TOKEN_EXP_LEEWAY_SEC = 300.0

_BEARER_RE = re.compile(r"Bearer\s+\S+", re.IGNORECASE)
_AUTH_CODE_RE = re.compile(r"(auth_code=)[^&\s\"']+", re.IGNORECASE)


def _parse_iso_epoch_utc(raw: Any) -> Optional[float]:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    val = dt.timestamp()
    return val if math.isfinite(val) else None


def _decode_jwt_timestamps(token: str) -> tuple[Optional[float], Optional[float]]:
    """Best-effort extract numeric ``(iat, exp)`` epochs from a 3-segment JWT."""
    if not isinstance(token, str):
        return None, None
    parts = token.strip().split(".")
    if len(parts) != 3 or not parts[1]:
        return None, None
    try:
        segment = parts[1].strip()
        padded = segment + ("=" * ((-len(segment)) % 4))
        raw_json = base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
        claims = json.loads(raw_json)
    except Exception:
        return None, None
    if not isinstance(claims, dict):
        return None, None

    def _finite_float(val: Any) -> Optional[float]:
        if isinstance(val, bool) or val is None:
            return None
        try:
            num = float(val)
        except (TypeError, ValueError):
            return None
        return num if math.isfinite(num) else None

    return _finite_float(claims.get("iat")), _finite_float(claims.get("exp"))


class AuthFatalError(RuntimeError):
    """Unrecoverable authentication failure requiring immediate pipeline PAUSE."""


def _get_ist_timezone() -> tzinfo:
    if ZoneInfo is not None:
        try:
            return ZoneInfo("Asia/Kolkata")
        except Exception:
            pass
    return timezone(timedelta(hours=5, minutes=30))


_IST_TZ = _get_ist_timezone()


def _redact_secrets(text: str, secrets: Iterable[Optional[str]]) -> str:
    """Replace sensitive tokens, keys, PINs, OTPs, and header fragments with [REDACTED]."""
    sanitized = _BEARER_RE.sub("Bearer [REDACTED]", text)
    sanitized = _AUTH_CODE_RE.sub(r"\1[REDACTED]", sanitized)
    unique_secrets = sorted(
        {item for item in secrets if item and len(item) >= 3},
        key=len,
        reverse=True,
    )
    for secret in unique_secrets:
        sanitized = sanitized.replace(secret, "[REDACTED]")
    return sanitized


def _extract_error_summary(response: httpx.Response, secrets: Iterable[Optional[str]]) -> str:
    """Return a concise, secret-free error description from an HTTP response."""
    status = response.status_code
    code_part = ""
    msg_part = ""
    try:
        data = response.json()
    except ValueError:
        data = None

    if isinstance(data, dict):
        if data.get("code") is not None:
            code_part = f" code={data['code']}"
        raw_msg = data.get("message") or data.get("errmsg") or ""
        if isinstance(raw_msg, str) and raw_msg.strip():
            msg_part = f" message={_redact_secrets(raw_msg.strip(), secrets)}"

    return f"HTTP {status}{code_part}{msg_part}"


def _parse_json_dict(response: httpx.Response, step_name: str, secrets: Iterable[Optional[str]]) -> dict[str, Any]:
    """Parse an HTTP response as a JSON object or raise AuthFatalError cleanly."""
    if response.status_code not in (200, 308):
        summary = _extract_error_summary(response, secrets)
        raise AuthFatalError(f"FYERS {step_name} failed ({summary}).")

    try:
        payload = response.json()
    except ValueError as exc:
        raise AuthFatalError(f"FYERS {step_name} returned invalid JSON.") from exc

    if not isinstance(payload, dict):
        raise AuthFatalError(f"FYERS {step_name} returned unexpected JSON payload type.")

    if str(payload.get("s", "")).lower() == "error":
        summary = _extract_error_summary(response, secrets)
        raise AuthFatalError(f"FYERS {step_name} rejected request ({summary}).")

    return payload


def _require_non_empty_str(value: Any, field_name: str, step_name: str) -> str:
    """Validate that a required string response field is non-empty."""
    if not isinstance(value, str) or not value.strip():
        raise AuthFatalError(f"FYERS {step_name} response missing valid '{field_name}'.")
    return value.strip()


class AuthManager:
    """Manages daily FYERS access tokens, single-flight TOTP refresh, and atomic token storage."""

    def __init__(
        self,
        config: AppConfig,
        cache_path: Path,
        *,
        now_fn: Optional[Callable[[], float]] = None,
        sleep_fn: Optional[Callable[[float], Awaitable[None]]] = None,
    ) -> None:
        self._config = config
        self._cache_path = Path(cache_path)
        self._now_fn = now_fn
        self._sleep_fn = sleep_fn
        self._lock = asyncio.Lock()
        self._access_token: Optional[str] = None
        self._token_ist_date: Optional[str] = None
        self._token_issued_at_utc: Optional[float] = None
        self._token_generation: int = 0
        self._fatal_error: Optional[AuthFatalError] = None
        self._cache_mtime_ns: Optional[int] = None
        self._proactive_refresh_ist_date: Optional[str] = None
        self._load_cached_token()

    def __repr__(self) -> str:
        return (
            f"AuthManager(cache_path={self._cache_path!r}, "
            f"authenticated={self._access_token is not None})"
        )

    def _now(self) -> float:
        return self._now_fn() if self._now_fn is not None else time.time()

    async def _sleep(self, seconds: float) -> None:
        if self._sleep_fn is not None:
            await self._sleep_fn(seconds)
        else:
            await asyncio.sleep(seconds)

    def _current_ist_date(self) -> str:
        return datetime.fromtimestamp(self._now(), tz=_IST_TZ).date().isoformat()

    def _base_secrets(self) -> list[str]:
        app_id, _ = self._config.fyers_app_id.rsplit("-", 1)
        return [
            self._config.fyers_pin,
            self._config.fyers_totp_key,
            self._config.fyers_secret_key,
            self._config.fyers_client_id,
            self._config.fyers_app_id,
            app_id,
            self._access_token or "",
        ]

    def _has_stale_cached_token_locked(
        self,
        *,
        exp_leeway_sec: float = TOKEN_EXP_LEEWAY_SEC,
    ) -> tuple[bool, Optional[str]]:
        if not self._access_token:
            return False, None
        now_ts = self._now()
        now_ist = datetime.fromtimestamp(now_ts, tz=_IST_TZ)
        today_str = now_ist.date().isoformat()
        jwt_iat, jwt_exp = _decode_jwt_timestamps(self._access_token)
        if jwt_exp is not None and jwt_exp <= (now_ts + float(exp_leeway_sec)):
            return True, "jwt_exp_expired_or_within_5m"
        cutoff_0630 = datetime(
            now_ist.year,
            now_ist.month,
            now_ist.day,
            TOKEN_DAILY_RESET_HOUR_IST,
            TOKEN_DAILY_RESET_MINUTE_IST,
            0,
            tzinfo=_IST_TZ,
        ).timestamp()
        issued_ts = self._token_issued_at_utc if self._token_issued_at_utc is not None else jwt_iat
        if now_ts >= cutoff_0630:
            if self._token_ist_date != today_str:
                return True, f"previous_ist_date:{self._token_ist_date}"
            if issued_ts is not None and issued_ts < cutoff_0630:
                return True, "issued_before_0630_ist"
        return False, None

    def _is_token_valid_for_today(self) -> bool:
        return bool(self._access_token) and not self._has_stale_cached_token_locked()[0]

    def is_token_stale(self, *, exp_leeway_sec: float = TOKEN_EXP_LEEWAY_SEC) -> tuple[bool, Optional[str]]:
        """Return ``(is_stale, reason)`` if a loaded token crossed 06:30 IST, IST date, or JWT exp."""
        self._maybe_reload_external_cache()
        return self._has_stale_cached_token_locked(exp_leeway_sec=exp_leeway_sec)

    @property
    def current_access_token(self) -> Optional[str]:
        return self._access_token

    @property
    def token_generation(self) -> int:
        return self._token_generation

    @property
    def proactive_refresh_ist_date(self) -> Optional[str]:
        return self._proactive_refresh_ist_date

    def clear_fatal_error(self) -> None:
        """Clear latched single-flight fatal error after manual pause recovery."""
        self._fatal_error = None

    def mark_proactive_refresh_done(self, ist_date: str) -> None:
        """Record proactive 06:32-06:37 IST refresh date in memory and token cache."""
        clean_date = str(ist_date).strip()
        if not clean_date:
            return
        self._maybe_reload_external_cache()
        self._proactive_refresh_ist_date = clean_date
        if self._fatal_error is None and self._access_token and self._token_ist_date:
            try:
                self._persist_token_cache(
                    self._access_token,
                    self._token_ist_date,
                    source="proactive_totp",
                    proactive_refresh_ist_date=clean_date,
                )
            except OSError as exc:
                logger.warning("Failed updating proactive_refresh_ist_date in token cache: %s", exc)

    def _stat_cache_mtime_ns(self) -> Optional[int]:
        try:
            return self._cache_path.stat().st_mtime_ns
        except OSError:
            return None

    def _maybe_reload_external_cache(self) -> None:
        """Reload externally updated token_cache.json (e.g. sidecar `set-token`) if changed."""
        if not self._cache_path.is_file():
            return
        mtime_ns = self._stat_cache_mtime_ns()
        if self._fatal_error is None and (mtime_ns is None or mtime_ns == self._cache_mtime_ns):
            return
        try:
            payload = json.loads(self._cache_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        if not isinstance(payload, dict):
            return
        token = payload.get("access_token")
        ist_date = payload.get("ist_date")
        if not isinstance(token, str) or not token.strip():
            return
        self._cache_mtime_ns = mtime_ns
        clean_token = token.strip()
        updated_ts = _parse_iso_epoch_utc(payload.get("updated_at_utc"))
        jwt_iat, _ = _decode_jwt_timestamps(clean_token)
        resolved_issued = updated_ts if updated_ts is not None else jwt_iat
        if ist_date == self._current_ist_date() and (
            clean_token != self._access_token or resolved_issued != self._token_issued_at_utc
        ):
            self._access_token = clean_token
            self._token_ist_date = ist_date
            self._token_issued_at_utc = resolved_issued
            self._token_generation += 1
            self._fatal_error = None
            raw_proactive = payload.get("proactive_refresh_ist_date")
            if isinstance(raw_proactive, str) and raw_proactive.strip():
                self._proactive_refresh_ist_date = raw_proactive.strip()
            logger.info("Reloaded updated FYERS daily access token from %s.", self._cache_path)

    def _load_cached_token(self) -> None:
        if not self._cache_path.exists():
            return
        try:
            raw = self._cache_path.read_text(encoding="utf-8")
            payload = json.loads(raw)
        except (OSError, ValueError):
            logger.warning("Ignoring unreadable or malformed token cache at %s", self._cache_path)
            return

        if not isinstance(payload, dict):
            logger.warning("Ignoring malformed token cache payload at %s", self._cache_path)
            return

        self._cache_mtime_ns = self._stat_cache_mtime_ns()
        raw_proactive = payload.get("proactive_refresh_ist_date")
        if isinstance(raw_proactive, str) and raw_proactive.strip():
            self._proactive_refresh_ist_date = raw_proactive.strip()

        token = payload.get("access_token")
        ist_date = payload.get("ist_date")
        if not isinstance(token, str) or not token.strip():
            logger.warning("Token cache missing valid access_token; fresh login required.")
            return

        if ist_date != self._current_ist_date():
            logger.info("Cached FYERS token is from a previous IST date; fresh login required.")
            return

        clean_token = token.strip()
        updated_ts = _parse_iso_epoch_utc(payload.get("updated_at_utc"))
        jwt_iat, _ = _decode_jwt_timestamps(clean_token)
        self._access_token = clean_token
        self._token_ist_date = ist_date
        self._token_issued_at_utc = updated_ts if updated_ts is not None else jwt_iat
        self._token_generation += 1
        logger.info("Loaded cached FYERS daily access token for IST date %s.", ist_date)

    def _persist_token_cache(
        self,
        access_token: str,
        ist_date: str,
        source: str,
        proactive_refresh_ist_date: Optional[str] = None,
    ) -> None:
        self._cache_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self._cache_path.with_name(f".{self._cache_path.name}.{os.getpid()}.tmp")
        effective_proactive = (
            proactive_refresh_ist_date
            if proactive_refresh_ist_date is not None
            else self._proactive_refresh_ist_date
        )
        payload: dict[str, Any] = {
            "access_token": access_token,
            "ist_date": ist_date,
            "updated_at_utc": datetime.fromtimestamp(self._now(), tz=timezone.utc).isoformat(),
            "source": source,
        }
        if effective_proactive:
            payload["proactive_refresh_ist_date"] = effective_proactive
        try:
            with open(tmp_path, "w", encoding="utf-8") as handle:
                handle.write(json.dumps(payload, indent=2))
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.chmod(tmp_path, 0o600)
            except OSError:
                pass
            os.replace(tmp_path, self._cache_path)
            try:
                os.chmod(self._cache_path, 0o600)
            except OSError:
                pass
            self._cache_mtime_ns = self._stat_cache_mtime_ns()
        except BaseException:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass
            raise

    def get_auth_header(self) -> dict[str, str]:
        """Return the FYERS Authorization header for the active daily token."""
        if not self._access_token:
            raise AuthFatalError(
                "No FYERS access token loaded; authenticate or set a manual token first."
            )
        return {"Authorization": f"{self._config.fyers_app_id}:{self._access_token}"}

    def set_manual_token(self, access_token: str) -> None:
        """Manually inject and atomically persist a daily access token override."""
        token = access_token.strip() if isinstance(access_token, str) else ""
        if not token or any(ch.isspace() for ch in token):
            raise AuthFatalError("Manual access token must be a non-empty string without whitespace.")

        ist_date = self._current_ist_date()
        self._persist_token_cache(token, ist_date, source="manual")
        self._access_token = token
        self._token_ist_date = ist_date
        self._token_issued_at_utc = self._now()
        self._token_generation += 1
        self._fatal_error = None
        logger.info("Manual FYERS access token stored for IST date %s.", ist_date)

    async def _post_json(
        self,
        client: httpx.AsyncClient,
        url: str,
        step_name: str,
        secrets: list[str],
        *,
        json_body: dict[str, Any],
        headers: Optional[dict[str, str]] = None,
        follow_redirects: Optional[bool] = None,
        allow_empty_redirect_body: bool = False,
    ) -> tuple[dict[str, Any], httpx.Response]:
        """Execute a single POST request with zero retries, raising AuthFatalError on failure."""
        post_kwargs: dict[str, Any] = {"json": json_body, "headers": headers}
        if follow_redirects is not None:
            post_kwargs["follow_redirects"] = follow_redirects
        try:
            response = await client.post(url, **post_kwargs)
        except httpx.HTTPError as exc:
            sanitized = _redact_secrets(str(exc), secrets)
            raise AuthFatalError(
                f"FYERS {step_name} network failure ({type(exc).__name__}: {sanitized})."
            ) from exc

        if (
            allow_empty_redirect_body
            and response.status_code == 308
            and not response.content.strip()
        ):
            return {}, response

        return _parse_json_dict(response, step_name, secrets), response

    async def _execute_totp_login(self, client: httpx.AsyncClient) -> tuple[str, str]:
        """Perform the 5-step headless TOTP login exactly once with zero retries."""
        secrets = self._base_secrets()
        app_id, app_type = self._config.fyers_app_id.rsplit("-", 1)
        fy_id = base64.b64encode(self._config.fyers_client_id.encode("utf-8")).decode("ascii")
        secrets.append(fy_id)

        logger.info("Starting single-shot headless FYERS TOTP authentication flow.")

        # Request 1: send_login_otp_v2 ("app_id": "2" string is mandatory per FYERS contract)
        step1_data, _ = await self._post_json(
            client,
            URL_SEND_LOGIN_OTP,
            "send_login_otp_v2",
            secrets,
            json_body={"fy_id": fy_id, "app_id": "2"},
        )
        req_key_1 = _require_non_empty_str(
            step1_data.get("request_key"), "request_key", "send_login_otp_v2"
        )
        secrets.append(req_key_1)

        # 30-second TOTP rollover guard before generating OTP
        if int(self._now()) % 30 >= TOTP_ROLLOVER_THRESHOLD_SEC:
            logger.info(
                "Within final 3s of 30s TOTP window; sleeping %.1fs before generating OTP.",
                TOTP_ROLLOVER_SLEEP_SEC,
            )
            await self._sleep(TOTP_ROLLOVER_SLEEP_SEC)

        try:
            otp = pyotp.TOTP(self._config.fyers_totp_key).now()
        except Exception as exc:
            raise AuthFatalError("Failed to generate TOTP code from configured secret.") from exc
        secrets.append(otp)

        # Request 2: verify_otp
        step2_data, _ = await self._post_json(
            client,
            URL_VERIFY_OTP,
            "verify_otp",
            secrets,
            json_body={"request_key": req_key_1, "otp": otp},
        )
        req_key_2 = _require_non_empty_str(
            step2_data.get("request_key"), "request_key", "verify_otp"
        )
        secrets.append(req_key_2)

        # Request 3: verify_pin_v2
        encoded_pin = base64.b64encode(self._config.fyers_pin.encode("utf-8")).decode("ascii")
        secrets.append(encoded_pin)
        step3_data, _ = await self._post_json(
            client,
            URL_VERIFY_PIN,
            "verify_pin_v2",
            secrets,
            json_body={
                "request_key": req_key_2,
                "identity_type": "pin",
                "identifier": encoded_pin,
            },
        )
        pin_data = step3_data.get("data")
        if not isinstance(pin_data, dict):
            raise AuthFatalError("FYERS verify_pin_v2 response missing 'data' object.")
        session_token = _require_non_empty_str(
            pin_data.get("access_token"), "data.access_token", "verify_pin_v2"
        )
        secrets.append(session_token)

        # Request 4: token (HTTP 200 or 308 redirect URL carrying auth_code; never auto-follow redirects)
        step4_data, step4_resp = await self._post_json(
            client,
            URL_TOKEN,
            "token",
            secrets,
            headers={"Authorization": f"Bearer {session_token}"},
            follow_redirects=False,
            allow_empty_redirect_body=True,
            json_body={
                "fyers_id": self._config.fyers_client_id,
                "app_id": app_id,
                "redirect_uri": self._config.fyers_redirect_uri,
                "appType": app_type,
                "code_challenge": "",
                "state": "pipeline",
                "scope": "",
                "nonce": "",
                "response_type": "code",
                "create_cookie": True,
            },
        )
        nested_data = step4_data.get("data") if isinstance(step4_data.get("data"), dict) else {}
        raw_redirect = (
            step4_data.get("Url")
            or step4_data.get("url")
            or nested_data.get("Url")
            or nested_data.get("url")
            or step4_resp.headers.get("Location")
        )
        redirect_url = raw_redirect.strip() if isinstance(raw_redirect, str) else ""
        top_keys = [_redact_secrets(str(k), secrets) for k in sorted(step4_data.keys(), key=str)]
        if not redirect_url:
            raw_msg = step4_data.get("message") or step4_data.get("errmsg") or ""
            safe_msg = _redact_secrets(str(raw_msg).strip(), secrets) if raw_msg else ""
            code_val = step4_data.get("code")
            raise AuthFatalError(
                f"FYERS token response missing redirect Url/Location "
                f"(http={step4_resp.status_code}, code={code_val}, keys={top_keys}, message={safe_msg!r})."
            )

        query_params = parse_qs(urlsplit(redirect_url).query)
        auth_codes = query_params.get("auth_code") or []
        auth_code = auth_codes[0].strip() if auth_codes and isinstance(auth_codes[0], str) else ""
        if not auth_code:
            raise AuthFatalError(
                f"FYERS token redirect URL missing 'auth_code' query param "
                f"(http={step4_resp.status_code}, code={step4_data.get('code')}, keys={top_keys})."
            )
        secrets.append(auth_code)

        # Request 5: validate-authcode -> final daily access_token
        app_id_hash = hashlib.sha256(
            f"{self._config.fyers_app_id}:{self._config.fyers_secret_key}".encode("utf-8")
        ).hexdigest()
        secrets.append(app_id_hash)
        step5_data, _ = await self._post_json(
            client,
            URL_VALIDATE_AUTHCODE,
            "validate-authcode",
            secrets,
            json_body={
                "grant_type": "authorization_code",
                "appIdHash": app_id_hash,
                "code": auth_code,
            },
        )
        access_token = _require_non_empty_str(
            step5_data.get("access_token"), "access_token", "validate-authcode"
        )
        secrets.append(access_token)

        ist_date = self._current_ist_date()
        return access_token, ist_date

    async def refresh_access_token(
        self,
        client: httpx.AsyncClient,
        failed_token: Optional[str] = None,
    ) -> str:
        """Return today's valid access token or run a single-flight TOTP refresh."""
        entry_generation = self._token_generation
        async with self._lock:
            self._maybe_reload_external_cache()
            if self._fatal_error is not None:
                logger.error(
                    "FYERS authentication already halted in current failure window (zero duplicate logins): %s",
                    self._fatal_error,
                )
                raise self._fatal_error

            if self._is_token_valid_for_today() and (
                failed_token is None
                or self._access_token != failed_token
                or self._token_generation != entry_generation
            ):
                logger.debug("Reusing valid FYERS daily access token without re-authenticating.")
                assert self._access_token is not None
                return self._access_token

            try:
                access_token, ist_date = await self._execute_totp_login(client)
            except AuthFatalError as exc:
                self._fatal_error = exc
                logger.error("FYERS authentication failed (anti-lockout stop): %s", exc)
                raise

            self._persist_token_cache(access_token, ist_date, source="totp")
            self._access_token = access_token
            self._token_ist_date = ist_date
            self._token_issued_at_utc = self._now()
            self._token_generation += 1
            self._fatal_error = None
            logger.info("FYERS daily access token refreshed and persisted for IST date %s.", ist_date)
            return access_token

    async def ensure_fresh_token_if_stale(
        self,
        client: httpx.AsyncClient,
        *,
        exp_leeway_sec: float = TOKEN_EXP_LEEWAY_SEC,
    ) -> Optional[str]:
        """Run 1 single-flight refresh if a loaded token crossed 06:30 IST, IST date, or JWT exp."""
        async with self._lock:
            self._maybe_reload_external_cache()
            if self._fatal_error is not None:
                logger.error(
                    "FYERS authentication already halted in current failure window (zero duplicate logins): %s",
                    self._fatal_error,
                )
                raise self._fatal_error

            stale, reason = self._has_stale_cached_token_locked(exp_leeway_sec=exp_leeway_sec)
            if not stale:
                return self._access_token
            stale_token = self._access_token

        logger.info(
            "[AUTH] Cached FYERS token is stale (%s); running single-flight TOTP refresh before releasing workers.",
            reason,
        )
        return await self.refresh_access_token(client, failed_token=stale_token)
