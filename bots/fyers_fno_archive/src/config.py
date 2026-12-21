"""Step 1: Typed runtime configuration, constants, priority tiers, and validation."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, time
from enum import IntEnum
from pathlib import Path
from typing import Mapping, Optional

from dotenv import dotenv_values

from src.models import Exchange


class PriorityTier(IntEnum):
    NSE_INDEX = 1
    BSE_INDEX = 2
    MCX_COMMODITY = 3
    NSE_STOCK_ACTIVE = 4
    NSE_STOCK_HISTORICAL = 5


PRIORITY_TIERS: dict[str, int] = {tier.name: int(tier) for tier in PriorityTier}

NSE_SEED_INDICES: tuple[str, ...] = (
    "NIFTY",
    "BANKNIFTY",
    "FINNIFTY",
    "MIDCPNIFTY",
    "NIFTYNXT50",
)
BSE_SEED_INDICES: tuple[str, ...] = (
    "SENSEX",
    "BANKEX",
    "SENSEX50",
)
MCX_SEED_COMMODITIES: tuple[str, ...] = (
    "CRUDEOIL",
    "NATURALGAS",
    "GOLD",
    "SILVER",
    "COPPER",
    "CRUDEOILM",
    "GOLDM",
    "GOLDGUINEA",
    "GOLDPETAL",
    "SILVERM",
    "SILVERMIC",
    "NATGASMINI",
)

EXCHANGE_FLOOR_DATES: dict[Exchange, date] = {
    Exchange.NSE: date(2018, 10, 10),
    Exchange.BSE: date(2023, 8, 7),
    Exchange.MCX: date(2018, 10, 11),
}

SYMBOL_MASTER_URLS: dict[str, str] = {
    "NSE_FO": "https://public.fyers.in/sym_details/NSE_FO_sym_master.json",
    "NSE_CM": "https://public.fyers.in/sym_details/NSE_CM_sym_master.json",
    "BSE_FO": "https://public.fyers.in/sym_details/BSE_FO_sym_master.json",
    "BSE_CM": "https://public.fyers.in/sym_details/BSE_CM_sym_master.json",
    "MCX_COM": "https://public.fyers.in/sym_details/MCX_COM_sym_master.json",
}

MAX_SAFE_RATE_LIMIT_PER_SEC = 9
MAX_SAFE_RATE_LIMIT_PER_MIN = 490
MAX_SAFE_RATE_LIMIT_PER_DAY = 495_000
MIN_SAFE_FREE_DISK_GB = 5.0

DEFAULT_MAX_CONCURRENCY = 10
DEFAULT_MCX_MAX_CONCURRENCY = 6
DEFAULT_MCX_CHUNK_DAYS = 45
DEFAULT_RATE_LIMIT_PER_SEC = 8
DEFAULT_RATE_LIMIT_PER_MIN = 460
DEFAULT_RATE_LIMIT_PER_DAY = 485_000
DEFAULT_COOLDOWN_ON_429_SEC = 65
DEFAULT_MIN_FREE_DISK_GB = 15.0
DEFAULT_MARKET_PAUSE_START = time(8, 50)
DEFAULT_MARKET_PAUSE_END = time(16, 10)
DEFAULT_AUTH_REFRESH_START = time(6, 28)
DEFAULT_AUTH_REFRESH_END = time(6, 33)
DEFAULT_PARQUET_ZSTD_LEVEL = 9
DEFAULT_PARQUET_ROW_GROUP_SIZE = 131_072


def exchange_floor_date(exchange: Exchange | str) -> date:
    """Return the earliest valid expired F&O history date for the exchange."""
    ex = exchange if isinstance(exchange, Exchange) else Exchange(str(exchange).upper())
    return EXCHANGE_FLOOR_DATES[ex]


def _parse_bool(raw: Optional[str], default: bool) -> bool:
    if raw is None or not raw.strip():
        return default
    val = raw.strip().lower()
    if val in ("1", "true", "yes", "on"):
        return True
    if val in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"Invalid boolean setting value: {raw!r}")


def _parse_int(raw: Optional[str], default: int, name: str) -> int:
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc


def _parse_float(raw: Optional[str], default: float, name: str) -> float:
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw.strip())
    except ValueError as exc:
        raise ValueError(f"{name} must be a float, got {raw!r}") from exc


def _parse_hhmm(raw: Optional[str], default: time, name: str) -> time:
    if raw is None or not raw.strip():
        return default
    text = raw.strip()
    parts = text.split(":")
    if len(parts) != 2:
        raise ValueError(f"{name} must be in HH:MM format, got {raw!r}")
    try:
        hour = int(parts[0])
        minute = int(parts[1])
        return time(hour=hour, minute=minute)
    except ValueError as exc:
        raise ValueError(f"{name} must be a valid HH:MM 24-hour time, got {raw!r}") from exc


@dataclass(frozen=True)
class AppConfig:
    fyers_client_id: str
    fyers_app_id: str
    fyers_secret_key: str
    fyers_redirect_uri: str
    fyers_pin: str
    fyers_totp_key: str
    data_root: Path = Path("./data")
    max_concurrency: int = DEFAULT_MAX_CONCURRENCY
    mcx_max_concurrency: int = DEFAULT_MCX_MAX_CONCURRENCY
    mcx_chunk_days: int = DEFAULT_MCX_CHUNK_DAYS
    rate_limit_per_sec: int = DEFAULT_RATE_LIMIT_PER_SEC
    rate_limit_per_min: int = DEFAULT_RATE_LIMIT_PER_MIN
    rate_limit_per_day: int = DEFAULT_RATE_LIMIT_PER_DAY
    cooldown_on_429_sec: int = DEFAULT_COOLDOWN_ON_429_SEC
    min_free_disk_gb: float = DEFAULT_MIN_FREE_DISK_GB
    market_pause_enabled: bool = True
    market_pause_start_ist: time = DEFAULT_MARKET_PAUSE_START
    market_pause_end_ist: time = DEFAULT_MARKET_PAUSE_END
    auth_refresh_start_ist: time = DEFAULT_AUTH_REFRESH_START
    auth_refresh_end_ist: time = DEFAULT_AUTH_REFRESH_END
    parquet_zstd_level: int = DEFAULT_PARQUET_ZSTD_LEVEL
    parquet_row_group_size: int = DEFAULT_PARQUET_ROW_GROUP_SIZE
    use_http2: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.data_root, Path):
            object.__setattr__(self, "data_root", Path(self.data_root))

        app_id_clean = self.fyers_app_id.strip()
        if "-" not in app_id_clean:
            raise ValueError("fyers_app_id must contain a '-' suffix (e.g. XXXXXXXXXX-100)")
        prefix, suffix = app_id_clean.rsplit("-", 1)
        if not prefix.strip() or not suffix.strip():
            raise ValueError("fyers_app_id must have non-empty prefix and suffix around '-'")
        object.__setattr__(self, "fyers_app_id", app_id_clean)

        if not 1 <= self.rate_limit_per_sec <= MAX_SAFE_RATE_LIMIT_PER_SEC:
            raise ValueError(
                f"rate_limit_per_sec must be between 1 and {MAX_SAFE_RATE_LIMIT_PER_SEC}, got {self.rate_limit_per_sec}"
            )
        if not 1 <= self.rate_limit_per_min <= MAX_SAFE_RATE_LIMIT_PER_MIN:
            raise ValueError(
                f"rate_limit_per_min must be between 1 and {MAX_SAFE_RATE_LIMIT_PER_MIN}, got {self.rate_limit_per_min}"
            )
        if not 1 <= self.rate_limit_per_day <= MAX_SAFE_RATE_LIMIT_PER_DAY:
            raise ValueError(
                f"rate_limit_per_day must be between 1 and {MAX_SAFE_RATE_LIMIT_PER_DAY}, got {self.rate_limit_per_day}"
            )
        if self.min_free_disk_gb < MIN_SAFE_FREE_DISK_GB:
            raise ValueError(
                f"min_free_disk_gb must be >= {MIN_SAFE_FREE_DISK_GB}, got {self.min_free_disk_gb}"
            )
        if self.max_concurrency < 1:
            raise ValueError(f"max_concurrency must be >= 1, got {self.max_concurrency}")
        if self.mcx_max_concurrency < 1:
            raise ValueError(f"mcx_max_concurrency must be >= 1, got {self.mcx_max_concurrency}")
        if self.mcx_chunk_days < 1:
            raise ValueError(f"mcx_chunk_days must be >= 1, got {self.mcx_chunk_days}")
        if self.cooldown_on_429_sec < 1:
            raise ValueError(f"cooldown_on_429_sec must be >= 1, got {self.cooldown_on_429_sec}")
        if not 1 <= self.parquet_zstd_level <= 22:
            raise ValueError(f"parquet_zstd_level must be between 1 and 22, got {self.parquet_zstd_level}")
        if self.parquet_row_group_size < 1:
            raise ValueError(f"parquet_row_group_size must be >= 1, got {self.parquet_row_group_size}")

    @property
    def app_id_prefix(self) -> str:
        return self.fyers_app_id.rsplit("-", 1)[0]

    @property
    def app_type(self) -> str:
        return self.fyers_app_id.rsplit("-", 1)[1]

    @property
    def split_app_id(self) -> tuple[str, str]:
        prefix, suffix = self.fyers_app_id.rsplit("-", 1)
        return prefix, suffix

    @property
    def state_dir(self) -> Path:
        return self.data_root / "state"

    @property
    def db_path(self) -> Path:
        return self.state_dir / "pipeline.db"

    @property
    def pause_file_path(self) -> Path:
        return self.state_dir / "PAUSE"

    @property
    def backups_dir(self) -> Path:
        return self.state_dir / "backups"

    @property
    def token_cache_path(self) -> Path:
        return self.state_dir / "token_cache.json"

    @property
    def sym_masters_dir(self) -> Path:
        return self.state_dir / "sym_masters"

    @property
    def missing_log_path(self) -> Path:
        return self.state_dir / "missing_log.csv"

    @property
    def bhavcopy_seeds_dir(self) -> Path:
        return self.data_root / "bhavcopy_seeds"

    @property
    def staging_dir(self) -> Path:
        return self.data_root / "staging"

    @property
    def parquet_dir(self) -> Path:
        return self.data_root / "parquet"

    def ensure_directories(self) -> None:
        """Create runtime data subdirectories under data_root."""
        for directory in (
            self.data_root,
            self.state_dir,
            self.backups_dir,
            self.sym_masters_dir,
            self.bhavcopy_seeds_dir,
            self.staging_dir,
            self.parquet_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)


def _merge_env(env_path: Optional[Path]) -> dict[str, str]:
    merged: dict[str, str] = {}
    if env_path is not None:
        if not env_path.exists():
            raise FileNotFoundError(f"Env file not found: {env_path}")
        for key, value in dotenv_values(env_path).items():
            if value is not None:
                merged[key] = str(value)
    else:
        default_env = Path(".env")
        if default_env.exists():
            for key, value in dotenv_values(default_env).items():
                if value is not None:
                    merged[key] = str(value)

    for key, value in os.environ.items():
        merged[key] = value
    return merged


def _require_str(env: Mapping[str, str], key: str) -> str:
    val = env.get(key, "").strip()
    if not val:
        raise ValueError(f"Missing required configuration variable: {key}")
    return val


def load_config(env_path: Optional[Path] = None, ensure_dirs: bool = False) -> AppConfig:
    """Load and validate immutable AppConfig from .env and process environment."""
    env = _merge_env(env_path)

    config = AppConfig(
        fyers_client_id=_require_str(env, "FYERS_CLIENT_ID"),
        fyers_app_id=_require_str(env, "FYERS_APP_ID"),
        fyers_secret_key=_require_str(env, "FYERS_SECRET_KEY"),
        fyers_redirect_uri=_require_str(env, "FYERS_REDIRECT_URI"),
        fyers_pin=_require_str(env, "FYERS_PIN"),
        fyers_totp_key=_require_str(env, "FYERS_TOTP_KEY"),
        data_root=Path(env.get("DATA_ROOT", "./data").strip() or "./data"),
        max_concurrency=_parse_int(env.get("MAX_CONCURRENCY"), DEFAULT_MAX_CONCURRENCY, "MAX_CONCURRENCY"),
        mcx_max_concurrency=_parse_int(
            env.get("MCX_MAX_CONCURRENCY"), DEFAULT_MCX_MAX_CONCURRENCY, "MCX_MAX_CONCURRENCY"
        ),
        mcx_chunk_days=_parse_int(env.get("MCX_CHUNK_DAYS"), DEFAULT_MCX_CHUNK_DAYS, "MCX_CHUNK_DAYS"),
        rate_limit_per_sec=_parse_int(env.get("RATE_LIMIT_PER_SEC"), DEFAULT_RATE_LIMIT_PER_SEC, "RATE_LIMIT_PER_SEC"),
        rate_limit_per_min=_parse_int(env.get("RATE_LIMIT_PER_MIN"), DEFAULT_RATE_LIMIT_PER_MIN, "RATE_LIMIT_PER_MIN"),
        rate_limit_per_day=_parse_int(env.get("RATE_LIMIT_PER_DAY"), DEFAULT_RATE_LIMIT_PER_DAY, "RATE_LIMIT_PER_DAY"),
        cooldown_on_429_sec=_parse_int(
            env.get("COOLDOWN_ON_429_SEC"), DEFAULT_COOLDOWN_ON_429_SEC, "COOLDOWN_ON_429_SEC"
        ),
        min_free_disk_gb=_parse_float(env.get("MIN_FREE_DISK_GB"), DEFAULT_MIN_FREE_DISK_GB, "MIN_FREE_DISK_GB"),
        market_pause_enabled=_parse_bool(env.get("MARKET_PAUSE_ENABLED"), True),
        market_pause_start_ist=_parse_hhmm(
            env.get("MARKET_PAUSE_START_IST"), DEFAULT_MARKET_PAUSE_START, "MARKET_PAUSE_START_IST"
        ),
        market_pause_end_ist=_parse_hhmm(
            env.get("MARKET_PAUSE_END_IST"), DEFAULT_MARKET_PAUSE_END, "MARKET_PAUSE_END_IST"
        ),
        auth_refresh_start_ist=_parse_hhmm(
            env.get("AUTH_REFRESH_START_IST"), DEFAULT_AUTH_REFRESH_START, "AUTH_REFRESH_START_IST"
        ),
        auth_refresh_end_ist=_parse_hhmm(
            env.get("AUTH_REFRESH_END_IST"), DEFAULT_AUTH_REFRESH_END, "AUTH_REFRESH_END_IST"
        ),
        parquet_zstd_level=_parse_int(
            env.get("PARQUET_ZSTD_LEVEL"), DEFAULT_PARQUET_ZSTD_LEVEL, "PARQUET_ZSTD_LEVEL"
        ),
        parquet_row_group_size=_parse_int(
            env.get("PARQUET_ROW_GROUP_SIZE"), DEFAULT_PARQUET_ROW_GROUP_SIZE, "PARQUET_ROW_GROUP_SIZE"
        ),
        use_http2=_parse_bool(env.get("USE_HTTP2"), True),
    )

    if ensure_dirs:
        config.ensure_directories()

    return config
