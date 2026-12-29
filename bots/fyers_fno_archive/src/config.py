"""Step 1: Typed runtime configuration, constants, priority tiers, and validation."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, time
from enum import IntEnum
import math
import os
from pathlib import Path
from typing import Any, Mapping, Optional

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
DEFAULT_NSE_BSE_CHUNK_DAYS = 45
DEFAULT_RATE_LIMIT_PER_SEC = 8
DEFAULT_RATE_LIMIT_PER_MIN = 460
DEFAULT_RATE_LIMIT_PER_DAY = 485_000
DEFAULT_COOLDOWN_ON_429_SEC = 65
DEFAULT_MIN_FREE_DISK_GB = 15.0
DEFAULT_MARKET_PAUSE_START = time(8, 50)
DEFAULT_MARKET_PAUSE_END = time(16, 10)
DEFAULT_AUTH_REFRESH_START = time(6, 32)
DEFAULT_AUTH_REFRESH_END = time(6, 37)
DEFAULT_PARQUET_ZSTD_LEVEL = 9
DEFAULT_PARQUET_ROW_GROUP_SIZE = 131_072
DEFAULT_MAX_TIER = 5
DEFAULT_PROGRESS_LOG_INTERVAL_SEC = 60
DEFAULT_IDLE_LOG_INTERVAL_SEC = 1800
DEFAULT_HTTP_READ_TIMEOUT_SEC = 45.0
MIN_SAFE_HTTP_READ_TIMEOUT_SEC = 10.0
DEFAULT_RUN_INCREMENTAL_BOOT = False
DEFAULT_INCLUDE_GREEKS_STOCKS = True

_BYTES_PER_MIB = 1024.0 * 1024.0
_DEFAULT_CGROUP_V2_CURRENT = Path("/sys/fs/cgroup/memory.current")
_DEFAULT_CGROUP_V2_MAX = Path("/sys/fs/cgroup/memory.max")
_DEFAULT_CGROUP_V2_STAT = Path("/sys/fs/cgroup/memory.stat")
_DEFAULT_CGROUP_V1_USAGE = Path("/sys/fs/cgroup/memory/memory.usage_in_bytes")
_DEFAULT_CGROUP_V1_LIMIT = Path("/sys/fs/cgroup/memory/memory.limit_in_bytes")
_DEFAULT_CGROUP_V1_STAT = Path("/sys/fs/cgroup/memory/memory.stat")
_CGROUP_V2_CURRENT = _DEFAULT_CGROUP_V2_CURRENT
_CGROUP_V2_MAX = _DEFAULT_CGROUP_V2_MAX
_CGROUP_V2_STAT = _DEFAULT_CGROUP_V2_STAT
_CGROUP_V1_USAGE = _DEFAULT_CGROUP_V1_USAGE
_CGROUP_V1_LIMIT = _DEFAULT_CGROUP_V1_LIMIT
_CGROUP_V1_STAT = _DEFAULT_CGROUP_V1_STAT
_UNLIMITED_CGROUP_BYTES = 1 << 50


def _read_int_file(path: Path) -> Optional[int]:
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not raw or raw.lower() == "max":
        return None
    try:
        val = int(raw)
    except ValueError:
        return None
    if val < 0 or val >= _UNLIMITED_CGROUP_BYTES:
        return None
    return val


def _read_cgroup_stat_dict(path: Path) -> Optional[dict[str, int]]:
    """Parse key-value integer metrics from a cgroup ``memory.stat`` file."""
    try:
        raw = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    parsed: dict[str, int] = {}
    for line in raw.splitlines():
        parts = line.split()
        if len(parts) != 2:
            continue
        try:
            val = int(parts[1])
        except ValueError:
            continue
        if val >= 0:
            parsed[parts[0]] = val
    return parsed


def _read_cgroup_stat_bytes(path: Path, keys: tuple[str, ...]) -> Optional[int]:
    parsed = _read_cgroup_stat_dict(path)
    if parsed is None:
        return None
    for key in keys:
        if key in parsed:
            return parsed[key]
    return None


def _extract_reclaimable_file_cache_bytes(stats: dict[str, int], *, v1: bool) -> Optional[int]:
    """Return clean reclaimable page-cache bytes from ``memory.stat``.

    Excludes ``shmem``/tmpfs, dirty/writeback, and unevictable pages so zero-swap
    containers count both clean ``active_file`` and ``inactive_file`` as reclaimable
    without masking real non-reclaimable memory pressure.
    """
    if not v1:
        if "inactive_file" in stats or "active_file" in stats:
            file_lru = stats.get("inactive_file", 0) + stats.get("active_file", 0)
            pinned = stats.get("file_dirty", 0) + stats.get("file_writeback", 0)
            return max(0, file_lru - pinned)
        if "file" in stats:
            pinned = (
                stats.get("shmem", 0)
                + stats.get("file_dirty", 0)
                + stats.get("file_writeback", 0)
                + stats.get("unevictable", 0)
            )
            return max(0, stats["file"] - pinned)
        if "total_inactive_file" in stats or "total_active_file" in stats:
            file_lru = stats.get("total_inactive_file", 0) + stats.get("total_active_file", 0)
            pinned = (
                stats.get("total_dirty", stats.get("file_dirty", 0))
                + stats.get("total_writeback", stats.get("file_writeback", 0))
            )
            return max(0, file_lru - pinned)
        return None

    if "total_inactive_file" in stats or "total_active_file" in stats:
        total_file = stats.get("total_inactive_file", 0) + stats.get("total_active_file", 0)
        pinned = (
            stats.get("total_dirty", stats.get("dirty", 0))
            + stats.get("total_writeback", stats.get("writeback", 0))
            + stats.get("total_unevictable", stats.get("unevictable", 0))
        )
        return max(0, total_file - pinned)
    if "inactive_file" in stats or "active_file" in stats:
        total_file = stats.get("inactive_file", 0) + stats.get("active_file", 0)
        pinned = stats.get("dirty", 0) + stats.get("writeback", 0) + stats.get("unevictable", 0)
        return max(0, total_file - pinned)
    return None


def _resolve_stat_path(cur_path: Path, default_cur: Path, stat_path: Path, default_stat: Path) -> Path:
    if cur_path != default_cur and stat_path == default_stat:
        return cur_path.parent / "memory.stat"
    return stat_path


def get_container_memory_breakdown_mb() -> tuple[float, Optional[float], Optional[float]]:
    """Return ``(working_set_mib, limit_mib_or_none, reclaimable_cache_mib_or_none)``."""
    v2_cur = _read_int_file(_CGROUP_V2_CURRENT)
    max_bytes = _read_int_file(_CGROUP_V2_MAX)

    if v2_cur is not None:
        v2_stat = _resolve_stat_path(
            _CGROUP_V2_CURRENT, _DEFAULT_CGROUP_V2_CURRENT, _CGROUP_V2_STAT, _DEFAULT_CGROUP_V2_STAT
        )
        v2_stats = _read_cgroup_stat_dict(v2_stat)
        cache_bytes = _extract_reclaimable_file_cache_bytes(v2_stats, v1=False) if v2_stats is not None else None
        working_bytes = max(0, v2_cur - cache_bytes) if cache_bytes is not None else v2_cur
        limit_mib = (float(max_bytes) / _BYTES_PER_MIB) if max_bytes is not None else None
        cache_mib = (float(cache_bytes) / _BYTES_PER_MIB) if cache_bytes is not None else None
        return float(working_bytes) / _BYTES_PER_MIB, limit_mib, cache_mib

    v1_cur = _read_int_file(_CGROUP_V1_USAGE)
    if max_bytes is None:
        max_bytes = _read_int_file(_CGROUP_V1_LIMIT)
    limit_mib = (float(max_bytes) / _BYTES_PER_MIB) if max_bytes is not None else None

    if v1_cur is not None:
        v1_stat = _resolve_stat_path(
            _CGROUP_V1_USAGE, _DEFAULT_CGROUP_V1_USAGE, _CGROUP_V1_STAT, _DEFAULT_CGROUP_V1_STAT
        )
        v1_stats = _read_cgroup_stat_dict(v1_stat)
        cache_bytes = _extract_reclaimable_file_cache_bytes(v1_stats, v1=True) if v1_stats is not None else None
        working_bytes = max(0, v1_cur - cache_bytes) if cache_bytes is not None else v1_cur
        cache_mib = (float(cache_bytes) / _BYTES_PER_MIB) if cache_bytes is not None else None
        return float(working_bytes) / _BYTES_PER_MIB, limit_mib, cache_mib

    # Linux /proc fallback when running outside a cgroup-capped container
    proc_status = Path("/proc/self/status")
    try:
        if proc_status.is_file():
            for line in proc_status.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        return float(int(parts[1])) / 1024.0, limit_mib, None
    except OSError:
        pass

    try:
        import resource  # POSIX fallback
        import sys

        ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        divisor = _BYTES_PER_MIB if sys.platform == "darwin" else 1024.0
        if ru > 0:
            return float(ru) / divisor, limit_mib, None
    except Exception:
        pass

    return 0.0, limit_mib, None


def get_container_memory_mb() -> tuple[float, Optional[float]]:
    """Return ``(working_set_or_rss_mib, limit_mib_or_none)`` excluding reclaimable file cache."""
    working_mib, limit_mib, _ = get_container_memory_breakdown_mb()
    return working_mib, limit_mib


def format_memory_usage() -> str:
    """Format working-set memory and reclaimable page cache compactly for Dozzle logs."""
    working_mib, max_mib, cache_mib = get_container_memory_breakdown_mb()
    base = (
        f"{working_mib:.1f}/{max_mib:.0f}MiB"
        if max_mib is not None and max_mib > 0.0
        else f"{working_mib:.1f}MiB"
    )
    if cache_mib is not None:
        return f"{base}(cache={cache_mib:.0f}MiB)"
    return base


_LIBC_MALLOC_TRIM: Any = None
_LIBC_MALLOC_TRIM_PROBED = False


def trim_glibc_heap() -> bool:
    """Ask glibc to release freed arena pages back to the OS on Linux (no-op elsewhere)."""
    global _LIBC_MALLOC_TRIM, _LIBC_MALLOC_TRIM_PROBED
    if os.name != "posix":
        return False
    if not _LIBC_MALLOC_TRIM_PROBED:
        _LIBC_MALLOC_TRIM_PROBED = True
        try:
            import ctypes

            libc = ctypes.CDLL("libc.so.6")
            fn = getattr(libc, "malloc_trim", None)
            if fn is not None:
                fn.argtypes = [ctypes.c_size_t]
                fn.restype = ctypes.c_int
                _LIBC_MALLOC_TRIM = fn
        except Exception:
            _LIBC_MALLOC_TRIM = None
    if _LIBC_MALLOC_TRIM is None:
        return False
    try:
        return bool(_LIBC_MALLOC_TRIM(0))
    except Exception:
        return False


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
    nse_bse_chunk_days: int = DEFAULT_NSE_BSE_CHUNK_DAYS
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
    max_tier: int = DEFAULT_MAX_TIER
    progress_log_interval_sec: int = DEFAULT_PROGRESS_LOG_INTERVAL_SEC
    idle_log_interval_sec: int = DEFAULT_IDLE_LOG_INTERVAL_SEC
    http_read_timeout_sec: float = DEFAULT_HTTP_READ_TIMEOUT_SEC
    run_incremental_boot: bool = DEFAULT_RUN_INCREMENTAL_BOOT
    include_greeks_stocks: bool = DEFAULT_INCLUDE_GREEKS_STOCKS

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
        if self.nse_bse_chunk_days < 1:
            raise ValueError(f"nse_bse_chunk_days must be >= 1, got {self.nse_bse_chunk_days}")
        if self.cooldown_on_429_sec < 1:
            raise ValueError(f"cooldown_on_429_sec must be >= 1, got {self.cooldown_on_429_sec}")
        if not 1 <= self.parquet_zstd_level <= 22:
            raise ValueError(f"parquet_zstd_level must be between 1 and 22, got {self.parquet_zstd_level}")
        if self.parquet_row_group_size < 1:
            raise ValueError(f"parquet_row_group_size must be >= 1, got {self.parquet_row_group_size}")
        if not 1 <= self.max_tier <= 5:
            raise ValueError(f"max_tier must be between 1 and 5, got {self.max_tier}")
        if self.progress_log_interval_sec < 0:
            raise ValueError(
                f"progress_log_interval_sec must be >= 0, got {self.progress_log_interval_sec}"
            )
        if self.idle_log_interval_sec < 0:
            raise ValueError(
                f"idle_log_interval_sec must be >= 0, got {self.idle_log_interval_sec}"
            )
        if (
            not math.isfinite(self.http_read_timeout_sec)
            or self.http_read_timeout_sec < MIN_SAFE_HTTP_READ_TIMEOUT_SEC
        ):
            raise ValueError(
                f"http_read_timeout_sec must be >= {MIN_SAFE_HTTP_READ_TIMEOUT_SEC}, got {self.http_read_timeout_sec}"
            )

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
        nse_bse_chunk_days=_parse_int(
            env.get("NSE_BSE_CHUNK_DAYS"), DEFAULT_NSE_BSE_CHUNK_DAYS, "NSE_BSE_CHUNK_DAYS"
        ),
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
        max_tier=_parse_int(env.get("MAX_TIER"), DEFAULT_MAX_TIER, "MAX_TIER"),
        progress_log_interval_sec=_parse_int(
            env.get("PROGRESS_LOG_INTERVAL_SEC"),
            DEFAULT_PROGRESS_LOG_INTERVAL_SEC,
            "PROGRESS_LOG_INTERVAL_SEC",
        ),
        idle_log_interval_sec=_parse_int(
            env.get("IDLE_LOG_INTERVAL_SEC"),
            DEFAULT_IDLE_LOG_INTERVAL_SEC,
            "IDLE_LOG_INTERVAL_SEC",
        ),
        http_read_timeout_sec=_parse_float(
            env.get("HTTP_READ_TIMEOUT_SEC"),
            DEFAULT_HTTP_READ_TIMEOUT_SEC,
            "HTTP_READ_TIMEOUT_SEC",
        ),
        run_incremental_boot=_parse_bool(
            env.get("RUN_INCREMENTAL_BOOT"),
            DEFAULT_RUN_INCREMENTAL_BOOT,
        ),
        include_greeks_stocks=_parse_bool(
            env.get("INCLUDE_GREEKS_STOCKS"),
            DEFAULT_INCLUDE_GREEKS_STOCKS,
        ),
    )

    if ensure_dirs:
        config.ensure_directories()

    return config
