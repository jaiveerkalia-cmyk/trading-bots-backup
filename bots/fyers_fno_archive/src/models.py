"""Step 1: Domain enums and immutable record dataclasses."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Optional


class Exchange(str, Enum):
    NSE = "NSE"
    BSE = "BSE"
    MCX = "MCX"


class AssetClass(str, Enum):
    INDEX = "INDEX"
    STOCK = "STOCK"
    COMMODITY = "COMMODITY"


class InstrumentType(str, Enum):
    FUT = "FUT"
    OPT = "OPT"


class OptionRight(str, Enum):
    CE = "CE"
    PE = "PE"
    XX = "XX"
    UNK = "UNK"


class ContractStatus(str, Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    DONE = "DONE"
    NO_DATA = "NO_DATA"
    FAILED = "FAILED"
    INVALID_PARAM = "INVALID_PARAM"


class ExpiryStatus(str, Enum):
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    FINALIZED = "FINALIZED"
    OFFLOADED = "OFFLOADED"
    EMPTY = "EMPTY"
    FAILED = "FAILED"


class ErrorClass(str, Enum):
    SUCCESS = "SUCCESS"
    NO_DATA = "NO_DATA"
    TOKEN_EXPIRED = "TOKEN_EXPIRED"
    RATE_LIMITED = "RATE_LIMITED"
    TRANSIENT = "TRANSIENT"
    PERMANENT_INVALID = "PERMANENT_INVALID"


@dataclass(frozen=True)
class UnderlyingRecord:
    exchange: Exchange
    asset_class: AssetClass
    root_name: str
    api_symbol: str
    priority_tier: int
    source: str
    underlying_id: Optional[int] = None
    has_fo_history: Optional[bool] = None
    last_expiry_scan: Optional[str] = None
    created_at: Optional[str] = None


@dataclass(frozen=True)
class ExpiryRecord:
    underlying_id: int
    expiry_date: str
    has_futures: bool = False
    has_options: bool = False
    contracts_fetched: bool = False
    status: ExpiryStatus = ExpiryStatus.PENDING
    expiry_id: Optional[int] = None
    parquet_path: Optional[str] = None
    total_rows: int = 0
    file_size_bytes: int = 0
    sha256: Optional[str] = None
    trading_dates_json: Optional[str] = None
    finalized_at: Optional[str] = None
    offloaded_at: Optional[str] = None


@dataclass(frozen=True)
class ContractRecord:
    expiry_id: int
    contract_symbol: str
    instrument_type: InstrumentType
    right: OptionRight
    strike: float = 0.0
    parse_warning: bool = False
    supports_greeks: bool = False
    status: ContractStatus = ContractStatus.PENDING
    contract_id: Optional[int] = None
    row_count: int = 0
    min_ts: Optional[int] = None
    max_ts: Optional[int] = None
    chunks_fetched: int = 0
    retry_count: int = 0
    last_error: Optional[str] = None
    updated_at: Optional[str] = None
