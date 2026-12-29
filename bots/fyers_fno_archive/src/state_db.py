"""Step 2: Thread-safe SQLite WAL state database, integrity-gated backups, and offload ledger."""

from __future__ import annotations

import gzip
import json
import logging
import os
import shutil
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional, Sequence

from src.models import (
    AssetClass,
    ContractRecord,
    ContractStatus,
    Exchange,
    ExpiryRecord,
    ExpiryStatus,
    InstrumentType,
    OptionRight,
    UnderlyingRecord,
)

logger = logging.getLogger(__name__)

try:
    from zoneinfo import ZoneInfo

    _IST: Any = ZoneInfo("Asia/Kolkata")
except Exception:
    _IST = timezone(timedelta(hours=5, minutes=30))

_TERMINAL_FINALIZABLE_CONTRACT_STATUSES = frozenset(
    {
        ContractStatus.DONE.value,
        ContractStatus.NO_DATA.value,
        ContractStatus.INVALID_PARAM.value,
    }
)


def _advise_dontneed_fd(fd: int) -> None:
    """Hint POSIX kernels to drop clean page-cache pages for ``fd``."""
    if hasattr(os, "posix_fadvise") and hasattr(os, "POSIX_FADV_DONTNEED"):
        try:
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        except OSError:
            pass

_SCHEMA_STATEMENTS: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS underlyings (
        underlying_id      INTEGER PRIMARY KEY AUTOINCREMENT,
        exchange           TEXT NOT NULL,
        asset_class        TEXT NOT NULL,
        root_name          TEXT NOT NULL,
        api_symbol         TEXT NOT NULL UNIQUE,
        priority_tier      INTEGER NOT NULL,
        source             TEXT NOT NULL,
        has_fo_history     INTEGER DEFAULT NULL,
        last_expiry_scan   TEXT DEFAULT NULL,
        created_at         TEXT NOT NULL,
        UNIQUE(exchange, root_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS expiries (
        expiry_id          INTEGER PRIMARY KEY AUTOINCREMENT,
        underlying_id      INTEGER NOT NULL REFERENCES underlyings(underlying_id),
        expiry_date        TEXT NOT NULL,
        has_futures        INTEGER NOT NULL DEFAULT 0,
        has_options        INTEGER NOT NULL DEFAULT 0,
        contracts_fetched  INTEGER NOT NULL DEFAULT 0,
        status             TEXT NOT NULL DEFAULT 'PENDING',
        parquet_path       TEXT DEFAULT NULL,
        total_rows         INTEGER NOT NULL DEFAULT 0,
        file_size_bytes    INTEGER NOT NULL DEFAULT 0,
        sha256             TEXT DEFAULT NULL,
        trading_dates_json TEXT DEFAULT NULL,
        finalized_at       TEXT DEFAULT NULL,
        offloaded_at       TEXT DEFAULT NULL,
        UNIQUE(underlying_id, expiry_date)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS contracts (
        contract_id        INTEGER PRIMARY KEY AUTOINCREMENT,
        expiry_id          INTEGER NOT NULL REFERENCES expiries(expiry_id),
        contract_symbol    TEXT NOT NULL,
        instrument_type    TEXT NOT NULL,
        right              TEXT NOT NULL,
        strike             REAL NOT NULL DEFAULT 0.0,
        parse_warning      INTEGER NOT NULL DEFAULT 0,
        supports_greeks    INTEGER NOT NULL,
        status             TEXT NOT NULL DEFAULT 'PENDING',
        row_count          INTEGER NOT NULL DEFAULT 0,
        min_ts             INTEGER DEFAULT NULL,
        max_ts             INTEGER DEFAULT NULL,
        chunks_fetched     INTEGER NOT NULL DEFAULT 0,
        retry_count        INTEGER NOT NULL DEFAULT 0,
        last_error         TEXT DEFAULT NULL,
        updated_at         TEXT NOT NULL,
        UNIQUE(expiry_id, contract_symbol)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS rate_limit_daily (
        ist_date           TEXT PRIMARY KEY,
        request_count      INTEGER NOT NULL DEFAULT 0,
        rate_limit_hits    INTEGER NOT NULL DEFAULT 0,
        updated_at         TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pipeline_meta (
        meta_key           TEXT PRIMARY KEY,
        meta_value         TEXT NOT NULL,
        updated_at         TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_expiries_status ON expiries(status, expiry_date)",
    "CREATE INDEX IF NOT EXISTS idx_contracts_expiry_status ON contracts(expiry_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_underlyings_tier ON underlyings(priority_tier, has_fo_history)",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_underlyings_exchange_root ON underlyings(exchange, root_name)",
)


class DatabaseIntegrityError(RuntimeError):
    """Raised when SQLite PRAGMA quick_check fails before backup."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _ist_date_compact() -> str:
    return datetime.now(_IST).strftime("%Y%m%d")


def _atomic_replace_with_retry(src: Path, dst: Path, retries: int = 5) -> None:
    last_exc: Optional[OSError] = None
    for attempt in range(retries):
        try:
            os.replace(src, dst)
            return
        except OSError as exc:
            last_exc = exc
            if attempt < retries - 1:
                time.sleep(0.1)
    assert last_exc is not None
    raise last_exc


def _row_to_underlying(row: sqlite3.Row) -> UnderlyingRecord:
    has_fo = row["has_fo_history"]
    return UnderlyingRecord(
        underlying_id=int(row["underlying_id"]),
        exchange=Exchange(row["exchange"]),
        asset_class=AssetClass(row["asset_class"]),
        root_name=str(row["root_name"]),
        api_symbol=str(row["api_symbol"]),
        priority_tier=int(row["priority_tier"]),
        source=str(row["source"]),
        has_fo_history=None if has_fo is None else bool(has_fo),
        last_expiry_scan=row["last_expiry_scan"],
        created_at=row["created_at"],
    )


def _row_to_expiry(row: sqlite3.Row) -> ExpiryRecord:
    return ExpiryRecord(
        expiry_id=int(row["expiry_id"]),
        underlying_id=int(row["underlying_id"]),
        expiry_date=str(row["expiry_date"]),
        has_futures=bool(row["has_futures"]),
        has_options=bool(row["has_options"]),
        contracts_fetched=bool(row["contracts_fetched"]),
        status=ExpiryStatus(row["status"]),
        parquet_path=row["parquet_path"],
        total_rows=int(row["total_rows"]),
        file_size_bytes=int(row["file_size_bytes"]),
        sha256=row["sha256"],
        trading_dates_json=row["trading_dates_json"],
        finalized_at=row["finalized_at"],
        offloaded_at=row["offloaded_at"],
    )


def _row_to_contract(row: sqlite3.Row) -> ContractRecord:
    return ContractRecord(
        contract_id=int(row["contract_id"]),
        expiry_id=int(row["expiry_id"]),
        contract_symbol=str(row["contract_symbol"]),
        instrument_type=InstrumentType(row["instrument_type"]),
        right=OptionRight(row["right"]),
        strike=float(row["strike"]),
        parse_warning=bool(row["parse_warning"]),
        supports_greeks=bool(row["supports_greeks"]),
        status=ContractStatus(row["status"]),
        row_count=int(row["row_count"]),
        min_ts=None if row["min_ts"] is None else int(row["min_ts"]),
        max_ts=None if row["max_ts"] is None else int(row["max_ts"]),
        chunks_fetched=int(row["chunks_fetched"]),
        retry_count=int(row["retry_count"]),
        last_error=row["last_error"],
        updated_at=row["updated_at"],
    )


class StateDB:
    """Single thread-safe owner of the pipeline SQLite WAL state & offload ledger."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._closed = False
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=30.0,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row

        try:
            mode_row = self._conn.execute("PRAGMA journal_mode = WAL;").fetchone()
            journal_mode = str(mode_row[0]).lower() if mode_row else ""
            if journal_mode != "wal":
                raise RuntimeError(f"Expected SQLite journal_mode='wal', got {journal_mode!r}")
            self._conn.execute("PRAGMA synchronous = NORMAL;")
            self._conn.execute("PRAGMA busy_timeout = 30000;")
            self._conn.execute("PRAGMA foreign_keys = ON;")
            self._conn.execute("PRAGMA wal_autocheckpoint = 1000;")
        except Exception:
            self._conn.close()
            self._closed = True
            raise

    def __enter__(self) -> StateDB:
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def init_schema(self) -> None:
        with self._lock:
            with self._conn:
                for stmt in _SCHEMA_STATEMENTS:
                    self._conn.execute(stmt)

    def reset_stale_in_progress(self) -> tuple[int, int]:
        """Reset IN_PROGRESS expiries and contracts back to PENDING on startup."""
        now_iso = _utc_now_iso()
        with self._lock:
            with self._conn:
                exp_cur = self._conn.execute(
                    "UPDATE expiries SET status = ? WHERE status = ?",
                    (ExpiryStatus.PENDING.value, ExpiryStatus.IN_PROGRESS.value),
                )
                con_cur = self._conn.execute(
                    "UPDATE contracts SET status = ?, updated_at = ? WHERE status = ?",
                    (ContractStatus.PENDING.value, now_iso, ContractStatus.IN_PROGRESS.value),
                )
                return exp_cur.rowcount, con_cur.rowcount

    def reset_contracts_to_pending(self, contract_ids: Sequence[int], error: Optional[str] = None) -> int:
        """Reset specific contract IDs (e.g. missing/corrupt staging shards) back to PENDING."""
        if not contract_ids:
            return 0
        now_iso = _utc_now_iso()
        placeholders = ",".join("?" for _ in contract_ids)
        params: list[Any] = [ContractStatus.PENDING.value, error, now_iso, *[int(cid) for cid in contract_ids]]
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    f"""
                    UPDATE contracts
                    SET status = ?,
                        row_count = 0,
                        min_ts = NULL,
                        max_ts = NULL,
                        chunks_fetched = 0,
                        last_error = ?,
                        updated_at = ?
                    WHERE contract_id IN ({placeholders})
                    """,
                    params,
                )
                return cur.rowcount

    def checkpoint_wal_truncate(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);").fetchall()

    def quick_check(self) -> bool:
        with self._lock:
            rows = self._conn.execute("PRAGMA quick_check;").fetchall()
            return len(rows) == 1 and str(rows[0][0]).strip().lower() == "ok"

    def backup_gzip(self, backup_dir: Path, keep_last: int = 3) -> Path:
        """Run integrity check, online sqlite3 backup to .tmp, fsync, gzip, atomic swap, and rotate."""
        if keep_last < 1:
            raise ValueError(f"keep_last must be >= 1, got {keep_last}")

        backup_dir = Path(backup_dir)
        with self._lock:
            if not self.quick_check():
                logger.critical(
                    "CRITICAL: PRAGMA quick_check failed for %s; aborting backup without overwriting existing backups.",
                    self.db_path,
                )
                raise DatabaseIntegrityError(f"PRAGMA quick_check failed for {self.db_path}")

            backup_dir.mkdir(parents=True, exist_ok=True)
            date_tag = _ist_date_compact()
            nonce = uuid.uuid4().hex[:8]
            tmp_sqlite_path = backup_dir / f".pipeline_{date_tag}_{nonce}.db.tmp"
            tmp_gz_path = backup_dir / f".pipeline_{date_tag}_{nonce}.db.gz.tmp"
            target_gz_path = backup_dir / f"pipeline_{date_tag}.db.gz"

            dst_conn: Optional[sqlite3.Connection] = None
            try:
                dst_conn = sqlite3.connect(str(tmp_sqlite_path))
                self._conn.backup(dst_conn)
                dst_conn.close()
                dst_conn = None

                with open(tmp_sqlite_path, "rb") as src_fh, open(tmp_gz_path, "wb") as raw_gz_fh:
                    with gzip.GzipFile(
                        filename=f"pipeline_{date_tag}.db",
                        mode="wb",
                        fileobj=raw_gz_fh,
                    ) as gz_fh:
                        shutil.copyfileobj(src_fh, gz_fh, length=65536)
                    raw_gz_fh.flush()
                    os.fsync(raw_gz_fh.fileno())
                    _advise_dontneed_fd(raw_gz_fh.fileno())
                    _advise_dontneed_fd(src_fh.fileno())

                tmp_sqlite_path.unlink(missing_ok=True)
                _atomic_replace_with_retry(tmp_gz_path, target_gz_path)

                backups = sorted(backup_dir.glob("pipeline_*.db.gz"), reverse=True)
                for stale in backups[keep_last:]:
                    stale.unlink(missing_ok=True)

                return target_gz_path
            finally:
                if dst_conn is not None:
                    dst_conn.close()
                tmp_sqlite_path.unlink(missing_ok=True)
                tmp_gz_path.unlink(missing_ok=True)

    def upsert_underlyings(self, items: Sequence[UnderlyingRecord]) -> int:
        if not items:
            return 0
        now_iso = _utc_now_iso()
        affected = 0
        with self._lock:
            with self._conn:
                for item in items:
                    has_fo_val = None if item.has_fo_history is None else (1 if item.has_fo_history else 0)
                    cur = self._conn.execute(
                        """
                        INSERT INTO underlyings (
                            exchange, asset_class, root_name, api_symbol,
                            priority_tier, source, has_fo_history, last_expiry_scan, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(exchange, root_name) DO UPDATE SET
                            asset_class = excluded.asset_class,
                            api_symbol = excluded.api_symbol,
                            priority_tier = excluded.priority_tier,
                            source = excluded.source
                        WHERE excluded.priority_tier < underlyings.priority_tier
                           OR (
                               excluded.priority_tier <= underlyings.priority_tier
                               AND excluded.api_symbol != underlyings.api_symbol
                           )
                        """,
                        (
                            item.exchange.value,
                            item.asset_class.value,
                            item.root_name,
                            item.api_symbol,
                            int(item.priority_tier),
                            item.source,
                            has_fo_val,
                            item.last_expiry_scan,
                            item.created_at or now_iso,
                        ),
                    )
                    affected += cur.rowcount
        return affected

    def get_underlyings_for_expiry_scan(
        self,
        tier: Optional[int] = None,
        *,
        include_no_fo: bool = False,
    ) -> list[UnderlyingRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if not include_no_fo:
            clauses.append("(has_fo_history IS NULL OR has_fo_history = 1)")
        if tier is not None:
            clauses.append("priority_tier = ?")
            params.append(int(tier))

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM underlyings {where_sql} ORDER BY priority_tier ASC, underlying_id ASC"
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [_row_to_underlying(row) for row in rows]

    def get_underlying_by_id(self, underlying_id: int) -> Optional[UnderlyingRecord]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM underlyings WHERE underlying_id = ?",
                (int(underlying_id),),
            ).fetchone()
            return _row_to_underlying(row) if row is not None else None

    def update_underlying_scan(self, underlying_id: int, has_fo: bool, last_scan: str) -> None:
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    "UPDATE underlyings SET has_fo_history = ?, last_expiry_scan = ? WHERE underlying_id = ?",
                    (1 if has_fo else 0, last_scan, int(underlying_id)),
                )
                if cur.rowcount == 0:
                    raise ValueError(f"Unknown underlying_id: {underlying_id}")

    def upsert_expiries(
        self,
        underlying_id: int,
        futures_dates: Sequence[str],
        options_dates: Sequence[str],
    ) -> int:
        fut_set = {d for d in futures_dates if d}
        opt_set = {d for d in options_dates if d}
        all_dates = sorted(fut_set | opt_set)
        if not all_dates:
            return 0

        affected = 0
        with self._lock:
            with self._conn:
                for exp_date in all_dates:
                    has_fut = 1 if exp_date in fut_set else 0
                    has_opt = 1 if exp_date in opt_set else 0
                    cur = self._conn.execute(
                        """
                        INSERT INTO expiries (underlying_id, expiry_date, has_futures, has_options)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT(underlying_id, expiry_date) DO UPDATE SET
                            has_futures = MAX(expiries.has_futures, excluded.has_futures),
                            has_options = MAX(expiries.has_options, excluded.has_options)
                        WHERE excluded.has_futures > expiries.has_futures
                           OR excluded.has_options > expiries.has_options
                        """,
                        (int(underlying_id), exp_date, has_fut, has_opt),
                    )
                    affected += cur.rowcount
        return affected

    def get_expiries_needing_contracts(self, tier: Optional[int] = None) -> list[ExpiryRecord]:
        params: list[Any] = []
        tier_clause = ""
        if tier is not None:
            tier_clause = "AND u.priority_tier = ?"
            params.append(int(tier))

        sql = f"""
            SELECT e.*
            FROM expiries e
            JOIN underlyings u ON e.underlying_id = u.underlying_id
            WHERE e.contracts_fetched = 0
              AND e.status NOT IN (?, ?, ?)
              {tier_clause}
            ORDER BY u.priority_tier ASC, e.expiry_date DESC, e.expiry_id ASC
        """
        query_params = [
            ExpiryStatus.FINALIZED.value,
            ExpiryStatus.OFFLOADED.value,
            ExpiryStatus.EMPTY.value,
            *params,
        ]
        with self._lock:
            rows = self._conn.execute(sql, query_params).fetchall()
            return [_row_to_expiry(row) for row in rows]

    def mark_expiry_contracts_fetched(self, expiry_id: int, contracts: Sequence[ContractRecord]) -> int:
        now_iso = _utc_now_iso()
        inserted = 0
        with self._lock:
            with self._conn:
                for contract in contracts:
                    cur = self._conn.execute(
                        """
                        INSERT INTO contracts (
                            expiry_id, contract_symbol, instrument_type, right, strike,
                            parse_warning, supports_greeks, status, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(expiry_id, contract_symbol) DO NOTHING
                        """,
                        (
                            int(expiry_id),
                            contract.contract_symbol,
                            contract.instrument_type.value,
                            contract.right.value,
                            float(contract.strike),
                            1 if contract.parse_warning else 0,
                            1 if contract.supports_greeks else 0,
                            contract.status.value,
                            contract.updated_at or now_iso,
                        ),
                    )
                    inserted += cur.rowcount

                exp_cur = self._conn.execute(
                    "UPDATE expiries SET contracts_fetched = 1 WHERE expiry_id = ?",
                    (int(expiry_id),),
                )
                if exp_cur.rowcount == 0:
                    raise ValueError(f"Unknown expiry_id: {expiry_id}")
        return inserted

    def get_next_pending_expiries(self, tier: Optional[int] = None, limit: int = 20) -> list[ExpiryRecord]:
        if limit < 1:
            return []
        params: list[Any] = [ExpiryStatus.PENDING.value]
        tier_clause = ""
        if tier is not None:
            tier_clause = "AND u.priority_tier = ?"
            params.append(int(tier))
        params.append(int(limit))

        sql = f"""
            SELECT e.*
            FROM expiries e
            JOIN underlyings u ON e.underlying_id = u.underlying_id
            WHERE e.status = ?
              AND e.contracts_fetched = 1
              {tier_clause}
            ORDER BY u.priority_tier ASC, e.expiry_date DESC, e.expiry_id ASC
            LIMIT ?
        """
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [_row_to_expiry(row) for row in rows]

    def get_expiry_by_id(self, expiry_id: int) -> Optional[ExpiryRecord]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM expiries WHERE expiry_id = ?",
                (int(expiry_id),),
            ).fetchone()
            return _row_to_expiry(row) if row is not None else None

    def update_expiry_status(self, expiry_id: int, status: ExpiryStatus) -> None:
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    "UPDATE expiries SET status = ? WHERE expiry_id = ?",
                    (status.value, int(expiry_id)),
                )
                if cur.rowcount == 0:
                    raise ValueError(f"Unknown expiry_id: {expiry_id}")

    def get_contracts_for_expiry(
        self,
        expiry_id: int,
        statuses: Sequence[ContractStatus],
    ) -> list[ContractRecord]:
        if not statuses:
            return []
        placeholders = ",".join("?" for _ in statuses)
        params: list[Any] = [int(expiry_id), *(s.value for s in statuses)]
        sql = f"""
            SELECT *
            FROM contracts
            WHERE expiry_id = ?
              AND status IN ({placeholders})
            ORDER BY contract_id ASC
        """
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [_row_to_contract(row) for row in rows]

    def update_contract_status(
        self,
        contract_id: int,
        status: ContractStatus,
        row_count: int = 0,
        min_ts: Optional[int] = None,
        max_ts: Optional[int] = None,
        chunks_fetched: int = 0,
        error: Optional[str] = None,
    ) -> None:
        now_iso = _utc_now_iso()
        retry_delta = 1 if status == ContractStatus.FAILED else 0
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    """
                    UPDATE contracts
                    SET status = ?,
                        row_count = ?,
                        min_ts = ?,
                        max_ts = ?,
                        chunks_fetched = ?,
                        retry_count = retry_count + ?,
                        last_error = ?,
                        updated_at = ?
                    WHERE contract_id = ?
                    """,
                    (
                        status.value,
                        int(row_count),
                        min_ts,
                        max_ts,
                        int(chunks_fetched),
                        retry_delta,
                        error,
                        now_iso,
                        int(contract_id),
                    ),
                )
                if cur.rowcount == 0:
                    raise ValueError(f"Unknown contract_id: {contract_id}")

    def get_expiry_row_parity(self, expiry_id: int) -> tuple[int, int]:
        """Return (sum of DONE contract row_counts, expiry.total_rows)."""
        with self._lock:
            exp_row = self._conn.execute(
                "SELECT total_rows FROM expiries WHERE expiry_id = ?",
                (int(expiry_id),),
            ).fetchone()
            if exp_row is None:
                raise ValueError(f"Unknown expiry_id: {expiry_id}")
            sum_row = self._conn.execute(
                "SELECT COALESCE(SUM(row_count), 0) AS done_rows FROM contracts WHERE expiry_id = ? AND status = ?",
                (int(expiry_id), ContractStatus.DONE.value),
            ).fetchone()
            return int(sum_row["done_rows"]), int(exp_row["total_rows"])

    def verify_expiry_row_parity(self, expiry_id: int) -> bool:
        done_rows, expiry_total_rows = self.get_expiry_row_parity(expiry_id)
        return done_rows == expiry_total_rows

    def mark_expiry_finalized(
        self,
        expiry_id: int,
        parquet_path: str,
        total_rows: int,
        file_size_bytes: int,
        sha256: str,
        trading_dates: Sequence[str],
    ) -> None:
        if not parquet_path.strip():
            raise ValueError("parquet_path must be non-empty")
        if not sha256.strip():
            raise ValueError("sha256 must be non-empty")
        if total_rows < 0 or file_size_bytes < 0:
            raise ValueError("total_rows and file_size_bytes must be non-negative")

        now_iso = _utc_now_iso()
        trading_dates_json = json.dumps(list(trading_dates))

        with self._lock:
            with self._conn:
                exp_row = self._conn.execute(
                    "SELECT expiry_id FROM expiries WHERE expiry_id = ?",
                    (int(expiry_id),),
                ).fetchone()
                if exp_row is None:
                    raise ValueError(f"Unknown expiry_id: {expiry_id}")

                non_terminal = self._conn.execute(
                    "SELECT COUNT(*) AS cnt FROM contracts WHERE expiry_id = ? AND status NOT IN (?, ?, ?)",
                    (int(expiry_id), *sorted(_TERMINAL_FINALIZABLE_CONTRACT_STATUSES)),
                ).fetchone()
                if int(non_terminal["cnt"]) > 0:
                    raise ValueError(
                        f"Cannot finalize expiry {expiry_id}: {non_terminal['cnt']} contract(s) still non-terminal"
                    )

                done_row = self._conn.execute(
                    "SELECT COALESCE(SUM(row_count), 0) AS done_rows FROM contracts WHERE expiry_id = ? AND status = ?",
                    (int(expiry_id), ContractStatus.DONE.value),
                ).fetchone()
                done_rows = int(done_row["done_rows"])
                if done_rows != int(total_rows):
                    raise ValueError(
                        f"Row-count parity mismatch for expiry {expiry_id}: "
                        f"DONE contracts sum={done_rows}, total_rows={total_rows}"
                    )

                self._conn.execute(
                    """
                    UPDATE expiries
                    SET status = ?,
                        parquet_path = ?,
                        total_rows = ?,
                        file_size_bytes = ?,
                        sha256 = ?,
                        trading_dates_json = ?,
                        finalized_at = ?
                    WHERE expiry_id = ?
                    """,
                    (
                        ExpiryStatus.FINALIZED.value,
                        parquet_path,
                        int(total_rows),
                        int(file_size_bytes),
                        sha256,
                        trading_dates_json,
                        now_iso,
                        int(expiry_id),
                    ),
                )

    def mark_expiry_offloaded(self, expiry_id: int) -> None:
        now_iso = _utc_now_iso()
        with self._lock:
            with self._conn:
                row = self._conn.execute(
                    "SELECT status FROM expiries WHERE expiry_id = ?",
                    (int(expiry_id),),
                ).fetchone()
                if row is None:
                    raise ValueError(f"Unknown expiry_id: {expiry_id}")
                if row["status"] != ExpiryStatus.FINALIZED.value:
                    raise ValueError(
                        f"Cannot mark expiry {expiry_id} OFFLOADED from status {row['status']!r}; must be FINALIZED"
                    )
                self._conn.execute(
                    "UPDATE expiries SET status = ?, offloaded_at = ? WHERE expiry_id = ?",
                    (ExpiryStatus.OFFLOADED.value, now_iso, int(expiry_id)),
                )

    def reset_expiries_for_refetch(self, expiry_ids: Sequence[int]) -> int:
        if not expiry_ids:
            return 0
        now_iso = _utc_now_iso()
        ids = [int(eid) for eid in expiry_ids]
        placeholders = ",".join("?" for _ in ids)
        with self._lock:
            with self._conn:
                self._conn.execute(
                    f"""
                    UPDATE contracts
                    SET status = ?,
                        row_count = 0,
                        min_ts = NULL,
                        max_ts = NULL,
                        chunks_fetched = 0,
                        retry_count = 0,
                        last_error = NULL,
                        updated_at = ?
                    WHERE expiry_id IN ({placeholders})
                    """,
                    [ContractStatus.PENDING.value, now_iso, *ids],
                )
                cur = self._conn.execute(
                    f"""
                    UPDATE expiries
                    SET status = ?,
                        contracts_fetched = 0,
                        parquet_path = NULL,
                        total_rows = 0,
                        file_size_bytes = 0,
                        sha256 = NULL,
                        trading_dates_json = NULL,
                        finalized_at = NULL,
                        offloaded_at = NULL
                    WHERE expiry_id IN ({placeholders})
                    """,
                    [ExpiryStatus.PENDING.value, *ids],
                )
                return cur.rowcount

    def mark_expiry_empty(self, expiry_id: int) -> None:
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    "UPDATE expiries SET status = ? WHERE expiry_id = ?",
                    (ExpiryStatus.EMPTY.value, int(expiry_id)),
                )
                if cur.rowcount == 0:
                    raise ValueError(f"Unknown expiry_id: {expiry_id}")

    def increment_daily_requests(
        self,
        ist_date: str,
        delta: int = 1,
        rate_limit_hit: bool = False,
    ) -> int:
        if delta < 0:
            raise ValueError(f"delta must be >= 0, got {delta}")
        now_iso = _utc_now_iso()
        hit_delta = 1 if rate_limit_hit else 0
        with self._lock:
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO rate_limit_daily (ist_date, request_count, rate_limit_hits, updated_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(ist_date) DO UPDATE SET
                        request_count = rate_limit_daily.request_count + excluded.request_count,
                        rate_limit_hits = rate_limit_daily.rate_limit_hits + excluded.rate_limit_hits,
                        updated_at = excluded.updated_at
                    """,
                    (ist_date, int(delta), hit_delta, now_iso),
                )
                row = self._conn.execute(
                    "SELECT request_count FROM rate_limit_daily WHERE ist_date = ?",
                    (ist_date,),
                ).fetchone()
                return int(row["request_count"])

    def get_daily_requests(self, ist_date: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT request_count FROM rate_limit_daily WHERE ist_date = ?",
                (ist_date,),
            ).fetchone()
            return int(row["request_count"]) if row is not None else 0

    def get_daily_metrics(self, ist_date: str) -> tuple[int, int]:
        """Return (request_count, rate_limit_hits) for ist_date."""
        with self._lock:
            row = self._conn.execute(
                "SELECT request_count, rate_limit_hits FROM rate_limit_daily WHERE ist_date = ?",
                (ist_date,),
            ).fetchone()
            if row is None:
                return 0, 0
            return int(row["request_count"]), int(row["rate_limit_hits"])

    def get_finalized_expiries(self, tier: Optional[int] = None) -> list[ExpiryRecord]:
        params: list[Any] = [ExpiryStatus.FINALIZED.value]
        tier_clause = ""
        if tier is not None:
            tier_clause = "AND u.priority_tier = ?"
            params.append(int(tier))
        sql = f"""
            SELECT e.*
            FROM expiries e
            JOIN underlyings u ON e.underlying_id = u.underlying_id
            WHERE e.status = ?
              {tier_clause}
            ORDER BY e.expiry_id ASC
        """
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
            return [_row_to_expiry(row) for row in rows]

    def get_meta(self, meta_key: str) -> Optional[str]:
        with self._lock:
            row = self._conn.execute(
                "SELECT meta_value FROM pipeline_meta WHERE meta_key = ?",
                (str(meta_key),),
            ).fetchone()
            return str(row["meta_value"]) if row is not None else None

    def set_meta(self, meta_key: str, meta_value: str) -> None:
        now_iso = _utc_now_iso()
        with self._lock:
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO pipeline_meta (meta_key, meta_value, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(meta_key) DO UPDATE SET
                        meta_value = excluded.meta_value,
                        updated_at = excluded.updated_at
                    """,
                    (str(meta_key), str(meta_value), now_iso),
                )

    def get_tier_expiry_progress(self, tier: Optional[int] = None) -> tuple[int, int]:
        """Return ``(completed_expiries, total_expiries)`` for ``tier`` (or all tiers)."""
        params: list[Any] = []
        tier_clause = ""
        if tier is not None:
            tier_clause = "WHERE u.priority_tier = ?"
            params.append(int(tier))
        sql = f"""
            SELECT
                SUM(CASE WHEN e.status IN ('FINALIZED', 'OFFLOADED', 'EMPTY') THEN 1 ELSE 0 END) AS done_cnt,
                COUNT(*) AS total_cnt
            FROM expiries e
            JOIN underlyings u ON e.underlying_id = u.underlying_id
            {tier_clause}
        """
        with self._lock:
            row = self._conn.execute(sql, params).fetchone()
            if row is None:
                return 0, 0
            return int(row["done_cnt"] or 0), int(row["total_cnt"] or 0)

    def has_pending_work(self, max_tier: int = 5) -> bool:
        """Return True if any expiry up to ``max_tier`` awaits contract discovery or download."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT 1
                FROM expiries e
                JOIN underlyings u ON e.underlying_id = u.underlying_id
                WHERE u.priority_tier <= ?
                  AND (
                      (e.status = ? AND e.contracts_fetched = 1)
                      OR (e.contracts_fetched = 0 AND e.status NOT IN (?, ?, ?))
                  )
                LIMIT 1
                """,
                (
                    int(max_tier),
                    ExpiryStatus.PENDING.value,
                    ExpiryStatus.FINALIZED.value,
                    ExpiryStatus.OFFLOADED.value,
                    ExpiryStatus.EMPTY.value,
                ),
            ).fetchone()
            return row is not None

    def get_expiries_by_ids(self, expiry_ids: Sequence[int]) -> dict[int, ExpiryStatus]:
        """Return mapping of existing ``expiry_id`` -> ``ExpiryStatus``."""
        clean_ids = sorted({int(eid) for eid in expiry_ids})
        if not clean_ids:
            return {}
        out: dict[int, ExpiryStatus] = {}
        with self._lock:
            for start in range(0, len(clean_ids), 500):
                chunk = clean_ids[start : start + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = self._conn.execute(
                    f"SELECT expiry_id, status FROM expiries WHERE expiry_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                for row in rows:
                    out[int(row["expiry_id"])] = ExpiryStatus(row["status"])
        return out

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._conn.close()
                self._closed = True
