"""Wi-Fi-resilient SFTP archive pull tool with byte-resume and SHA-256 verification.

Designed to be run natively on Windows (normal non-admin PowerShell) to pull
completed F&O tiers/exchanges from the Ubuntu host onto local or cloud-backed
storage without leaving temporary staging files behind.
"""

from __future__ import annotations

import argparse
import base64
from collections import deque
from dataclasses import dataclass
from datetime import datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from typing import Any, Callable, Optional, Sequence
import uuid

DEFAULT_HOST = "trading-server"
DEFAULT_REMOTE_REPO = "trading-system/bots/fyers_fno_archive"
DEFAULT_BACKOFF_SEC: tuple[float, ...] = (10.0, 20.0, 40.0, 60.0, 90.0)
DEFAULT_BATCH_MAX_FILES = 20
DEFAULT_BATCH_MAX_BYTES = 100 * 1024 * 1024
DEFAULT_STALL_TIMEOUT_SEC = 75.0
DEFAULT_LOG_INTERVAL_SEC = 10.0
_HASH_CHUNK_BYTES = 1024 * 1024
_STALL_RC = -1
_THROTTLE_RELOAD_RC = -2
_DEFAULT_BW_FILENAME = "fyers_bw_mbps.txt"

SSH_KEEPALIVE_OPTS: tuple[str, ...] = (
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=15",
    "-o", "ServerAliveInterval=10",
    "-o", "ServerAliveCountMax=3",
    "-o", "TCPKeepAlive=yes",
)

_AUTH_FAIL_MARKERS: tuple[str, ...] = (
    "permission denied",
    "authentication failed",
    "too many authentication failures",
)

_REMOTE_SNAPSHOT_SCRIPT = """
import base64, gzip, hashlib, json, os, shutil, sqlite3, sys

filters = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
run_id = filters["run_id"]
repo = os.path.abspath(".")
db_path = os.path.join(repo, "data/state/pipeline.db")
snap_raw = f"/tmp/fyers_offload_snap_{run_id}.db"
snap_gz = f"/tmp/fyers_offload_snap_{run_id}.db.gz"

for name in os.listdir("/tmp"):
    if name.startswith("fyers_offload_snap_") and (name.endswith(".db") or name.endswith(".db.gz")):
        p = os.path.join("/tmp", name)
        try:
            if os.path.getmtime(p) < (__import__("time").time() - 86400):
                os.remove(p)
        except OSError:
            pass

src = sqlite3.connect(db_path, timeout=10.0)
dst = sqlite3.connect(snap_raw)
src.backup(dst)
dst.close()
src.close()

with open(snap_raw, "rb") as fi, gzip.open(snap_gz, "wb", compresslevel=6) as fo:
    shutil.copyfileobj(fi, fo, 1048576)
os.remove(snap_raw)

h = hashlib.sha256()
with open(snap_gz, "rb") as fg:
    while chunk := fg.read(1048576):
        h.update(chunk)
gz_sha = h.hexdigest().lower()

clauses = ["e.status = 'FINALIZED'", "e.parquet_path IS NOT NULL", "e.sha256 IS NOT NULL"]
params = []
if filters.get("tiers"):
    ph = ",".join("?" for _ in filters["tiers"])
    clauses.append(f"u.priority_tier IN ({ph})")
    params.extend(int(t) for t in filters["tiers"])
if filters.get("exchanges"):
    ph = ",".join("?" for _ in filters["exchanges"])
    clauses.append(f"UPPER(u.exchange) IN ({ph})")
    params.extend(str(x).upper() for x in filters["exchanges"])
if filters.get("underlyings"):
    ph = ",".join("?" for _ in filters["underlyings"])
    clauses.append(f"UPPER(u.root_name) IN ({ph})")
    params.extend(str(x).upper() for x in filters["underlyings"])

where_sql = " AND ".join(clauses)
conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10.0)
conn.row_factory = sqlite3.Row
rows = conn.execute(
    "SELECT u.priority_tier, u.exchange, u.root_name, e.expiry_date, "
    "e.parquet_path, e.file_size_bytes, e.sha256 "
    "FROM expiries e "
    "JOIN underlyings u ON e.underlying_id = u.underlying_id "
    f"WHERE {where_sql} "
    "ORDER BY u.priority_tier, u.exchange, u.root_name, e.expiry_date",
    params,
).fetchall()
conn.close()

files = [
    {
        "rel": str(r["parquet_path"]),
        "size": int(r["file_size_bytes"]),
        "sha256": str(r["sha256"]).strip().lower(),
    }
    for r in rows
]
print(json.dumps({
    "remote_parquet_root": os.path.join(repo, "data/parquet"),
    "remote_db_gz": snap_gz,
    "db_gz_size": os.path.getsize(snap_gz),
    "db_gz_sha256": gz_sha,
    "files": files,
}))
""".strip()


_REMOTE_LIST_SCRIPT = """
import base64, json, os, sqlite3, sys

filters = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
repo = os.path.abspath(".")
db_path = os.path.join(repo, "data/state/pipeline.db")

clauses = ["e.status = 'FINALIZED'", "e.parquet_path IS NOT NULL", "e.sha256 IS NOT NULL"]
params = []
if filters.get("tiers"):
    ph = ",".join("?" for _ in filters["tiers"])
    clauses.append(f"u.priority_tier IN ({ph})")
    params.extend(int(t) for t in filters["tiers"])
if filters.get("exchanges"):
    ph = ",".join("?" for _ in filters["exchanges"])
    clauses.append(f"UPPER(u.exchange) IN ({ph})")
    params.extend(str(x).upper() for x in filters["exchanges"])
if filters.get("underlyings"):
    ph = ",".join("?" for _ in filters["underlyings"])
    clauses.append(f"UPPER(u.root_name) IN ({ph})")
    params.extend(str(x).upper() for x in filters["underlyings"])

where_sql = " AND ".join(clauses)
conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10.0)
conn.row_factory = sqlite3.Row
rows = conn.execute(
    "SELECT e.parquet_path, e.file_size_bytes, e.sha256 "
    "FROM expiries e JOIN underlyings u ON e.underlying_id = u.underlying_id "
    f"WHERE {where_sql} ORDER BY u.priority_tier, u.exchange, u.root_name, e.expiry_date",
    params,
).fetchall()
conn.close()
print(json.dumps({
    "remote_state_dir": os.path.join(repo, "data/state"),
    "files": [
        {"rel": str(r["parquet_path"]), "size": int(r["file_size_bytes"]), "sha256": str(r["sha256"]).strip().lower()}
        for r in rows
    ],
}))
""".strip()


@dataclass(frozen=True)
class RemoteFileSpec:
    """Metadata for a single finalized remote Parquet file."""

    rel: str
    size: int
    sha256: str
    stage_key: str


class PermanentAuthError(RuntimeError):
    """Raised when SSH/SFTP reports authentication rejection (never spam retries)."""


def _stage_key_for_rel(rel_path: str) -> str:
    return hashlib.sha256(rel_path.encode("utf-8")).hexdigest()[:16]


def compute_sha256(path: Path) -> str:
    """Compute lowercase SHA-256 hex digest using bounded 1 MiB reads."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(_HASH_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest().lower()


def replace_with_retry(src: Path, dst: Path, *, attempts: int = 8) -> None:
    """Atomically replace ``dst`` with retries for transient antivirus/DriveFS locks."""
    last_err: Optional[OSError] = None
    for idx in range(max(1, attempts)):
        try:
            os.replace(src, dst)
            return
        except OSError as exc:
            last_err = exc
            if idx + 1 < attempts:
                time.sleep(0.25 * (idx + 1))
    assert last_err is not None
    raise last_err


def atomic_copy_install(src: Path, dst: Path) -> None:
    """Copy verified file ``src`` to ``dst`` via ``dst.tmp`` + atomic replace."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp_dst = dst.with_name(dst.name + ".tmp")
    shutil.copyfile(src, tmp_dst)
    replace_with_retry(tmp_dst, dst)


def _format_duration(seconds: Optional[float]) -> str:
    if seconds is None or seconds < 0:
        return "calc"
    if seconds < 60:
        return f"{seconds:.0f}s"
    if seconds < 3600:
        return f"{seconds / 60.0:.1f}m"
    return f"{seconds / 3600.0:.2f}h"


def _format_bw_cap(mbps: float) -> str:
    if mbps <= 0:
        return "uncapped"
    return f"{mbps:g} Mbps (~{mbps / 8.0:.2f} MB/s)"


def _format_progress_line(
    *,
    now_str: str,
    files_done: int,
    total_files: int,
    bytes_done: int,
    total_bytes: int,
    cur_mb_s: Optional[float],
    avg_mb_s: Optional[float],
    eta_sec: Optional[float],
    retries: int,
    bw_mbps: float = 0.0,
) -> str:
    file_pct = 100.0 * files_done / max(1, total_files)
    byte_pct = 100.0 * bytes_done / max(1, total_bytes)
    cur_str = f"{cur_mb_s:.2f} MB/s" if cur_mb_s is not None else "calc"
    avg_str = f"{avg_mb_s:.2f}" if avg_mb_s is not None else "calc"
    cap_str = f" | cap={bw_mbps:g}Mbps" if bw_mbps > 0 else ""
    return (
        f"[XFER] {now_str} | files={files_done}/{total_files} ({file_pct:.1f}%) | "
        f"data={bytes_done / 1024**3:.2f}/{total_bytes / 1024**3:.2f} GiB ({byte_pct:.1f}%) | "
        f"speed={cur_str} (avg {avg_str}) | eta={_format_duration(eta_sec)} | retries={retries}{cap_str}"
    )


def _has_auth_failure(text: str) -> bool:
    low = text.lower()
    return any(marker in low for marker in _AUTH_FAIL_MARKERS)


def _last_nonempty_line(text: str, *, limit: int = 140) -> str:
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    return lines[-1][:limit] if lines else ""


def parse_csv_tokens(values: Optional[Sequence[str]], *, upper: bool = False) -> Optional[list[str]]:
    """Parse repeatable or comma-separated CLI filter values."""
    if not values:
        return None
    out: list[str] = []
    for raw in values:
        for part in str(raw).split(","):
            tok = part.strip()
            if not tok:
                continue
            if upper:
                tok = tok.upper()
            if tok not in out:
                out.append(tok)
    return out or None


def parse_tier_tokens(values: Optional[Sequence[str]]) -> Optional[list[int]]:
    """Parse repeatable or comma-separated tier numbers 1..5."""
    tokens = parse_csv_tokens(values)
    if not tokens:
        return None
    tiers: list[int] = []
    for tok in tokens:
        val = int(tok)
        if val < 1 or val > 5:
            raise ValueError(f"Invalid tier {val}; expected 1..5")
        if val not in tiers:
            tiers.append(val)
    return sorted(tiers)


class RollingTransferRate:
    """Computes smooth recent and session-average transfer speeds in MB/s."""

    def __init__(self, *, window_sec: float = 20.0) -> None:
        self._window_sec = max(5.0, float(window_sec))
        self._samples: deque[tuple[float, int]] = deque()
        self._total_gained = 0
        self._started_at: Optional[float] = None

    def record(self, now: float, delta_bytes: int) -> None:
        if self._started_at is None:
            self._started_at = now
        if delta_bytes > 0:
            self._total_gained += delta_bytes
        self._samples.append((now, self._total_gained))
        cutoff = now - self._window_sec
        while len(self._samples) > 2 and self._samples[1][0] < cutoff:
            self._samples.popleft()

    def speeds_mb_s(self, now: float) -> tuple[Optional[float], Optional[float]]:
        if self._started_at is None or self._total_gained <= 0:
            return None, None
        total_dt = now - self._started_at
        avg_mb = (self._total_gained / 1048576.0) / total_dt if total_dt >= 1.5 else None

        cur_mb: Optional[float] = None
        if len(self._samples) >= 2:
            t0, b0 = self._samples[0]
            t1, b1 = self._samples[-1]
            dt = t1 - t0
            db = b1 - b0
            if dt >= 2.0 and db >= 0:
                cur_mb = (db / 1048576.0) / dt
        return cur_mb if cur_mb is not None else avg_mb, avg_mb

    @property
    def total_gained_bytes(self) -> int:
        return self._total_gained


def _parse_specs(raw_files: Sequence[dict[str, Any]]) -> list[RemoteFileSpec]:
    specs: list[RemoteFileSpec] = []
    for item in raw_files:
        rel = str(item["rel"])
        specs.append(
            RemoteFileSpec(
                rel=rel,
                size=int(item["size"]),
                sha256=str(item["sha256"]).strip().lower(),
                stage_key=_stage_key_for_rel(rel),
            )
        )
    return specs


def _cleanup_stale_tmp_in_dest(dest_root: Path) -> None:
    if not dest_root.exists():
        return
    for tmp_file in dest_root.rglob("*.tmp"):
        if tmp_file.is_file():
            tmp_file.unlink(missing_ok=True)


def _remove_staging_dir(stage_root: Path) -> None:
    if stage_root.is_dir():
        for child in list(stage_root.iterdir()):
            if child.is_file():
                child.unlink(missing_ok=True)
            elif child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
        try:
            stage_root.rmdir()
        except OSError:
            pass
    parent = stage_root.parent
    if parent.is_dir() and parent.name == "fyers_offload_stage":
        try:
            parent.rmdir()
        except OSError:
            pass


class OffloadPuller:
    """Resumable SFTP puller with live progress, stall watchdog, and SHA-256 verification."""

    def __init__(
        self,
        *,
        dest_base: Path,
        host: str = DEFAULT_HOST,
        remote_repo: str = DEFAULT_REMOTE_REPO,
        tiers: Optional[Sequence[int]] = None,
        exchanges: Optional[Sequence[str]] = None,
        underlyings: Optional[Sequence[str]] = None,
        stage_base: Optional[Path] = None,
        backoff_sec: Sequence[float] = DEFAULT_BACKOFF_SEC,
        batch_max_files: int = DEFAULT_BATCH_MAX_FILES,
        batch_max_bytes: int = DEFAULT_BATCH_MAX_BYTES,
        stall_timeout_sec: float = DEFAULT_STALL_TIMEOUT_SEC,
        log_interval_sec: float = DEFAULT_LOG_INTERVAL_SEC,
        refresh_db: bool = True,
        bw_mbps: float = 0.0,
        bw_file: Optional[Path] = None,
        emit: Callable[[str], None] = lambda msg: print(msg, flush=True),
    ) -> None:
        self.dest_base = Path(dest_base)
        self.dest_parquet = self.dest_base / "parquet"
        self.dest_db = self.dest_base / "pipeline.db"
        self.host = host
        self.remote_repo = remote_repo.strip("/")
        self.tiers = list(tiers) if tiers else None
        self.exchanges = list(exchanges) if exchanges else None
        self.underlyings = list(underlyings) if underlyings else None
        self.backoff_sec = tuple(float(x) for x in backoff_sec) or DEFAULT_BACKOFF_SEC
        self.batch_max_files = max(1, int(batch_max_files))
        self.batch_max_bytes = max(1024, int(batch_max_bytes))
        self.stall_timeout_sec = max(10.0, float(stall_timeout_sec))
        self.log_interval_sec = max(2.0, float(log_interval_sec))
        self.refresh_db = refresh_db
        self.bw_mbps = max(0.0, float(bw_mbps))
        temp_root = Path(os.environ.get("TEMP", str(Path.home())))
        self._owns_bw_file = bw_file is None
        self.bw_file = Path(bw_file) if bw_file is not None else (temp_root / _DEFAULT_BW_FILENAME)
        self._emit = emit

        filter_sig = json.dumps(
            {
                "dest": str(self.dest_base),
                "host": self.host,
                "repo": self.remote_repo,
                "tiers": self.tiers,
                "exchanges": self.exchanges,
                "underlyings": self.underlyings,
            },
            sort_keys=True,
        )
        run_key = hashlib.sha256(filter_sig.encode("utf-8")).hexdigest()[:12]
        base_tmp = Path(stage_base) if stage_base is not None else (temp_root / "fyers_offload_stage")
        self.stage_root = base_tmp / run_key
        self.manifest_path = self.stage_root / "manifest.json"
        self.batch_file = self.stage_root / "batch.sftp"
        self.sftp_log = self.stage_root / "sftp_last.log"

    def _stage_file(self, spec: RemoteFileSpec) -> Path:
        return self.stage_root / f"{spec.stage_key}.part"

    def _dest_file(self, spec: RemoteFileSpec) -> Path:
        return self.dest_parquet / Path(spec.rel)

    def _effective_bw_mbps(self) -> float:
        if self.bw_file.is_file():
            try:
                raw = self.bw_file.read_text(encoding="utf-8", errors="replace").strip()
                if raw:
                    val = float(raw.splitlines()[0].strip())
                    if val >= 0.0:
                        return val
            except (OSError, ValueError):
                pass
        return self.bw_mbps

    def fetch_manifest_and_snapshot(self, *, force_remote: bool = False) -> dict[str, Any]:
        """Snapshot remote SQLite state and retrieve finalized Parquet manifest."""
        self.stage_root.mkdir(parents=True, exist_ok=True)
        cached: Optional[dict[str, Any]] = None
        if self.manifest_path.is_file():
            try:
                cached = json.loads(self.manifest_path.read_text(encoding="utf-8"))
            except Exception:
                cached = None

        if cached is not None and not force_remote and not self.refresh_db:
            return cached

        backoff_idx = 0
        payload_b64 = base64.b64encode(
            json.dumps(
                {
                    "run_id": uuid.uuid4().hex[:10],
                    "tiers": self.tiers,
                    "exchanges": self.exchanges,
                    "underlyings": self.underlyings,
                }
            ).encode("utf-8")
        ).decode("ascii")
        while True:
            self._emit("[INIT] Snapshotting pipeline.db and reading finalized manifest on Ubuntu...")
            try:
                proc = subprocess.run(
                    ["ssh", *SSH_KEEPALIVE_OPTS, self.host, f"cd ~/{self.remote_repo} && python3 - {payload_b64}"],
                    input=_REMOTE_SNAPSHOT_SCRIPT,
                    text=True,
                    capture_output=True,
                    timeout=300,
                )
                combined_err = (proc.stderr or "") + "\n" + (proc.stdout or "")
                if _has_auth_failure(combined_err):
                    raise PermanentAuthError(
                        f"SSH authentication failed: {_last_nonempty_line(combined_err)}"
                    )
                if proc.returncode == 0 and proc.stdout.strip():
                    last_line = proc.stdout.strip().splitlines()[-1]
                    if last_line.startswith("{"):
                        data = json.loads(last_line)
                        tmp_manifest = self.manifest_path.with_suffix(".tmp")
                        tmp_manifest.write_text(json.dumps(data), encoding="utf-8")
                        replace_with_retry(tmp_manifest, self.manifest_path)
                        total_gb = sum(int(f["size"]) for f in data["files"]) / 1024**3
                        self._emit(
                            f"[INIT] Manifest ready: {len(data['files'])} files, {total_gb:.2f} GiB total."
                        )
                        return data
                err_tail = _last_nonempty_line(proc.stderr or proc.stdout or "unknown error")
                self._emit(f"[WIFI_WAIT] Snapshot SSH rc={proc.returncode} ({err_tail}).")
            except PermanentAuthError:
                raise
            except Exception as exc:
                self._emit(f"[WIFI_WAIT] Snapshot SSH unreachable ({exc}).")

            if cached is not None and not force_remote:
                self._emit("[INIT] Server unreachable; resuming from cached local manifest first.")
                return cached

            wait_s = self.backoff_sec[backoff_idx]
            backoff_idx = min(backoff_idx + 1, len(self.backoff_sec) - 1)
            self._emit(f"[WIFI_WAIT] Retrying snapshot in {wait_s:.0f}s...")
            time.sleep(wait_s)

    def _run_sftp_watched(
        self,
        *,
        batch_lines: list[str],
        watch_specs: Sequence[tuple[Path, int]],
        label: str,
        rate_tracker: RollingTransferRate,
        base_files_done: int,
        total_files: int,
        base_bytes_done: int,
        total_bytes: int,
        retries: int,
    ) -> tuple[int, int]:
        self.batch_file.write_text("\n".join(batch_lines) + "\n", encoding="utf-8")
        before_sizes = {p: (p.stat().st_size if p.is_file() else 0) for p, _ in watch_specs}
        before_total = sum(before_sizes.values())
        active_bw = self._effective_bw_mbps()

        cmd = ["sftp", "-q", "-a", "-R", "64", "-B", "65536"]
        if active_bw > 0.0:
            kbps = max(1, int(round(active_bw * 1000.0)))
            cmd.extend(["-l", str(kbps)])
        cmd.extend([*SSH_KEEPALIVE_OPTS, "-b", str(self.batch_file), self.host])

        with self.sftp_log.open("w", encoding="utf-8", errors="replace") as logf:
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=logf, stderr=subprocess.STDOUT)
            last_total = before_total
            last_progress_ts = time.monotonic()
            last_log_ts = last_progress_ts
            exit_override: Optional[int] = None

            while proc.poll() is None:
                time.sleep(1.5)
                new_bw = self._effective_bw_mbps()
                if abs(new_bw - active_bw) > 1e-6:
                    self._emit(
                        f"[THROTTLE] Speed cap changed: {_format_bw_cap(active_bw)} -> {_format_bw_cap(new_bw)}; restarting SFTP stream cleanly..."
                    )
                    exit_override = _THROTTLE_RELOAD_RC
                    proc.kill()
                    proc.wait()
                    break

                cur_total = 0
                completed_in_batch = 0
                for path, exp_sz in watch_specs:
                    if path.is_file():
                        sz = path.stat().st_size
                        cur_total += min(sz, exp_sz)
                        if sz == exp_sz:
                            completed_in_batch += 1

                now = time.monotonic()
                delta = cur_total - last_total
                if delta > 0:
                    rate_tracker.record(now, delta)
                    last_total = cur_total
                    last_progress_ts = now
                elif now - last_progress_ts >= self.stall_timeout_sec:
                    self._emit(
                        f"[STALL] No bytes received for {self.stall_timeout_sec:.0f}s on {label}; resetting SFTP cleanly..."
                    )
                    exit_override = _STALL_RC
                    proc.kill()
                    proc.wait()
                    break

                if (now - last_log_ts) >= self.log_interval_sec and cur_total > before_total:
                    cur_mb, avg_mb = rate_tracker.speeds_mb_s(now)
                    cur_bytes_total = base_bytes_done + cur_total
                    rem_bytes = max(0, total_bytes - cur_bytes_total)
                    eta_sec = (rem_bytes / 1048576.0 / cur_mb) if (cur_mb and cur_mb > 0.01) else None
                    self._emit(
                        _format_progress_line(
                            now_str=datetime.now().strftime("%H:%M:%S"),
                            files_done=base_files_done + completed_in_batch,
                            total_files=total_files,
                            bytes_done=cur_bytes_total,
                            total_bytes=total_bytes,
                            cur_mb_s=cur_mb,
                            avg_mb_s=avg_mb,
                            eta_sec=eta_sec,
                            retries=retries,
                            bw_mbps=active_bw,
                        )
                    )
                    last_log_ts = now

            rc = exit_override if exit_override is not None else int(proc.returncode or 0)

        after_total = sum(min(p.stat().st_size, exp_sz) for p, exp_sz in watch_specs if p.is_file())
        tail_delta = max(0, after_total - last_total)
        if tail_delta > 0:
            rate_tracker.record(time.monotonic(), tail_delta)

        if self.sftp_log.is_file():
            log_text = self.sftp_log.read_text(encoding="utf-8", errors="replace")
            if _has_auth_failure(log_text):
                raise PermanentAuthError(f"SFTP authentication failed: {_last_nonempty_line(log_text)}")

        return rc, max(0, after_total - before_total)

    def _cleanup_remote_snap(self, remote_db_gz: str) -> None:
        if not remote_db_gz.startswith("/tmp/fyers_offload_snap_"):
            return
        try:
            subprocess.run(
                ["ssh", *SSH_KEEPALIVE_OPTS, self.host, f"rm -f '{remote_db_gz}'"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=20,
            )
        except Exception:
            pass

    def sync_db_snapshot(self, manifest: dict[str, Any]) -> dict[str, Any]:
        """Download compressed remote SQLite snapshot, verify SHA-256, and unpack to ``pipeline.db``."""
        if not self.refresh_db and self.dest_db.is_file() and self.dest_db.stat().st_size > 0:
            self._emit(f"[DB] Using existing snapshot at {self.dest_db}")
            return manifest

        stage_gz = self.stage_root / "pipeline_snap.db.gz"
        rate_tracker = RollingTransferRate()
        backoff_idx = 0
        retries = 0

        while True:
            exp_size = int(manifest["db_gz_size"])
            exp_sha = str(manifest["db_gz_sha256"]).strip().lower()
            if stage_gz.is_file() and stage_gz.stat().st_size > exp_size:
                stage_gz.unlink(missing_ok=True)

            if not (stage_gz.is_file() and stage_gz.stat().st_size == exp_size):
                rc, gained = self._run_sftp_watched(
                    batch_lines=[f"get -a {manifest['remote_db_gz']} {stage_gz.as_posix()}"],
                    watch_specs=[(stage_gz, exp_size)],
                    label="pipeline.db.gz",
                    rate_tracker=rate_tracker,
                    base_files_done=0,
                    total_files=1,
                    base_bytes_done=0,
                    total_bytes=exp_size,
                    retries=retries,
                )
                if not (stage_gz.is_file() and stage_gz.stat().st_size == exp_size):
                    log_txt = self.sftp_log.read_text(encoding="utf-8", errors="replace") if self.sftp_log.is_file() else ""
                    low = log_txt.lower()
                    if "not found" in low or "no such file" in low:
                        manifest = self.fetch_manifest_and_snapshot(force_remote=True)
                        stage_gz.unlink(missing_ok=True)
                        continue
                    if rc == _THROTTLE_RELOAD_RC:
                        backoff_idx = 0
                        continue
                    retries += 1
                    wait_s = self.backoff_sec[backoff_idx] if gained == 0 else 5.0
                    backoff_idx = min(backoff_idx + 1, len(self.backoff_sec) - 1) if gained == 0 else 0
                    tail = _last_nonempty_line(log_txt)
                    hint = f" ({tail})" if tail else ""
                    self._emit(f"[WIFI_WAIT] DB snapshot incomplete (rc={rc}{hint}); retrying in {wait_s:.0f}s...")
                    time.sleep(wait_s)
                    continue

            if compute_sha256(stage_gz) != exp_sha:
                self._emit("[WARN] DB gzip SHA-256 mismatch; re-fetching cleanly.")
                stage_gz.unlink(missing_ok=True)
                continue

            self.dest_base.mkdir(parents=True, exist_ok=True)
            tmp_db = self.dest_db.with_name(self.dest_db.name + ".tmp")
            with gzip.open(stage_gz, "rb") as fi, tmp_db.open("wb") as fo:
                shutil.copyfileobj(fi, fo, _HASH_CHUNK_BYTES)
            replace_with_retry(tmp_db, self.dest_db)
            stage_gz.unlink(missing_ok=True)
            self._emit(
                f"[DB] Snapshot verified and saved to {self.dest_db} ({self.dest_db.stat().st_size / 1048576.0:.1f} MiB)."
            )
            self._cleanup_remote_snap(str(manifest["remote_db_gz"]))
            return manifest

    def run(self) -> dict[str, Any]:
        """Execute resumable pull until all matching files are SHA-256-verified in ``dest_base``."""
        self.dest_parquet.mkdir(parents=True, exist_ok=True)
        _cleanup_stale_tmp_in_dest(self.dest_base)

        manifest = self.fetch_manifest_and_snapshot()
        manifest = self.sync_db_snapshot(manifest)

        specs = _parse_specs(manifest["files"])
        remote_root = str(manifest["remote_parquet_root"]).rstrip("/")
        total_files = len(specs)
        total_bytes = sum(s.size for s in specs)
        start_ts = time.monotonic()
        rate_tracker = RollingTransferRate()
        retries = 0
        backoff_idx = 0
        verified_rels: set[str] = set()

        def promote_ready(subset: Sequence[RemoteFileSpec]) -> int:
            promoted = 0
            for spec in subset:
                sp = self._stage_file(spec)
                if not sp.is_file():
                    continue
                sz = sp.stat().st_size
                if sz > spec.size:
                    sp.unlink(missing_ok=True)
                elif sz == spec.size:
                    if compute_sha256(sp) == spec.sha256:
                        atomic_copy_install(sp, self._dest_file(spec))
                        sp.unlink(missing_ok=True)
                        verified_rels.add(spec.rel)
                        promoted += 1
                    else:
                        self._emit(f"[WARN] SHA-256 mismatch for {spec.rel}; discarding staging copy.")
                        sp.unlink(missing_ok=True)
            return promoted

        promote_ready(specs)
        if total_files > 0:
            self._emit(
                f"[CTRL] Live speed cap: {_format_bw_cap(self._effective_bw_mbps())} "
                f"(write Mbps or '0' to {self.bw_file} anytime to adjust on the fly)."
            )
            self._emit(f"[SCAN] Checking existing files in {self.dest_parquet}...")
        for spec in specs:
            if spec.rel in verified_rels:
                continue
            dp = self._dest_file(spec)
            if dp.is_file():
                try:
                    dsz = dp.stat().st_size
                except OSError:
                    dsz = -1
                if dsz == spec.size:
                    verified_rels.add(spec.rel)
                else:
                    dp.unlink(missing_ok=True)

        if verified_rels:
            pre_bytes = sum(s.size for s in specs if s.rel in verified_rels)
            self._emit(
                f"[SCAN] Resuming: {len(verified_rels)}/{total_files} files "
                f"({pre_bytes / 1024**3:.2f}/{total_bytes / 1024**3:.2f} GiB) already complete."
            )

        while True:
            pending = [s for s in specs if s.rel not in verified_rels]
            if not pending:
                elapsed = max(1.0, time.monotonic() - start_ts)
                _, avg_mb = rate_tracker.speeds_mb_s(time.monotonic())
                avg_str = f"{avg_mb:.2f} MB/s" if avg_mb else "cached"
                self._emit(
                    f"[COMPLETE] All {total_files}/{total_files} files ({total_bytes / 1024**3:.2f} GiB) "
                    f"SHA-256 verified at {self.dest_base} in {_format_duration(elapsed)} (avg={avg_str}, retries={retries})."
                )
                _remove_staging_dir(self.stage_root)
                _cleanup_stale_tmp_in_dest(self.dest_base)
                if self._owns_bw_file:
                    self.bw_file.unlink(missing_ok=True)
                return {
                    "ok": True,
                    "total_files": total_files,
                    "total_bytes": total_bytes,
                    "downloaded_bytes": rate_tracker.total_gained_bytes,
                    "retries": retries,
                    "dest_base": str(self.dest_base),
                }

            done_files = len(verified_rels)
            done_bytes = sum(s.size for s in specs if s.rel in verified_rels)

            batch: list[RemoteFileSpec] = []
            batch_bytes = 0
            for spec in pending:
                if batch and (
                    len(batch) >= self.batch_max_files
                    or (batch_bytes + spec.size) > self.batch_max_bytes
                ):
                    break
                batch.append(spec)
                batch_bytes += spec.size

            batch_lines: list[str] = []
            watch_specs: list[tuple[Path, int]] = []
            for spec in batch:
                sp = self._stage_file(spec)
                if sp.is_file() and sp.stat().st_size > spec.size:
                    sp.unlink(missing_ok=True)
                batch_lines.append(f"get -a {remote_root}/{spec.rel} {sp.as_posix()}")
                watch_specs.append((sp, spec.size))

            label = f"files {done_files + 1}..{done_files + len(batch)}/{total_files}"
            rc, gained = self._run_sftp_watched(
                batch_lines=batch_lines,
                watch_specs=watch_specs,
                label=label,
                rate_tracker=rate_tracker,
                base_files_done=done_files,
                total_files=total_files,
                base_bytes_done=done_bytes,
                total_bytes=total_bytes,
                retries=retries,
            )
            promoted = promote_ready(batch)

            now = time.monotonic()
            new_done_files = len(verified_rels)
            new_done_bytes = sum(s.size for s in specs if s.rel in verified_rels)
            partial_bytes = sum(
                min(self._stage_file(s).stat().st_size, s.size)
                for s in batch
                if s.rel not in verified_rels and self._stage_file(s).is_file()
            )
            cur_mb, avg_mb = rate_tracker.speeds_mb_s(now)
            rem_bytes = max(0, total_bytes - new_done_bytes - partial_bytes)
            eta_sec = (rem_bytes / 1048576.0 / cur_mb) if (cur_mb and cur_mb > 0.01) else None
            self._emit(
                _format_progress_line(
                    now_str=datetime.now().strftime("%H:%M:%S"),
                    files_done=new_done_files,
                    total_files=total_files,
                    bytes_done=new_done_bytes + partial_bytes,
                    total_bytes=total_bytes,
                    cur_mb_s=cur_mb,
                    avg_mb_s=avg_mb,
                    eta_sec=eta_sec,
                    retries=retries,
                    bw_mbps=self._effective_bw_mbps(),
                )
            )
            if promoted > 0:
                saved_mb = sum(s.size for s in batch if s.rel in verified_rels) / 1048576.0
                self._emit(
                    f"[SAVED] +{promoted} verified ({saved_mb:.1f} MiB) -> {new_done_files}/{total_files} complete (SHA256=OK)."
                )

            if gained == 0 and promoted == 0 and rc not in (0, _THROTTLE_RELOAD_RC):
                retries += 1
                wait_s = self.backoff_sec[backoff_idx]
                backoff_idx = min(backoff_idx + 1, len(self.backoff_sec) - 1)
                err_tail = ""
                if self.sftp_log.is_file():
                    tail = _last_nonempty_line(self.sftp_log.read_text(encoding="utf-8", errors="replace"))
                    if tail:
                        err_tail = f" ({tail})"
                self._emit(f"[WIFI_WAIT] Link dropped/offline{err_tail}; backing off {wait_s:.0f}s before resume...")
                time.sleep(wait_s)
            else:
                backoff_idx = 0

    def mark_offloaded_verified(self, *, dry_run: bool = False) -> dict[str, Any]:
        """Verify local SHA-256 hashes against remote DB, upload manifest temporarily, and mark OFFLOADED."""
        payload_b64 = base64.b64encode(
            json.dumps(
                {
                    "tiers": self.tiers,
                    "exchanges": self.exchanges,
                    "underlyings": self.underlyings,
                }
            ).encode("utf-8")
        ).decode("ascii")

        self._emit("[OFFLOAD] Querying matching FINALIZED expiries on Ubuntu...")
        proc = subprocess.run(
            ["ssh", *SSH_KEEPALIVE_OPTS, self.host, f"cd ~/{self.remote_repo} && python3 - {payload_b64}"],
            input=_REMOTE_LIST_SCRIPT,
            text=True,
            capture_output=True,
            timeout=60,
        )
        combined = (proc.stderr or "") + "\n" + (proc.stdout or "")
        if _has_auth_failure(combined):
            raise PermanentAuthError(f"SSH authentication failed: {_last_nonempty_line(combined)}")
        if proc.returncode != 0 or not proc.stdout.strip():
            raise RuntimeError(f"Failed to query remote FINALIZED list: {_last_nonempty_line(combined)}")

        info = json.loads(proc.stdout.strip().splitlines()[-1])
        specs = _parse_specs(info["files"])
        if not specs:
            self._emit("[OFFLOAD] Zero matching FINALIZED files remain on Ubuntu (already offloaded).")
            return {"ok": True, "matched": 0, "dry_run": dry_run}

        self._emit(f"[OFFLOAD] Verifying SHA-256 on {len(specs)} local files before touching Ubuntu...")
        manifest_lines: list[str] = []
        last_log = time.monotonic()
        for idx, spec in enumerate(specs, start=1):
            lp = self._dest_file(spec)
            if not lp.is_file():
                raise FileNotFoundError(f"Missing local offloaded file: {lp}")
            if lp.stat().st_size != spec.size:
                raise RuntimeError(f"Size mismatch for {lp}: {lp.stat().st_size} != {spec.size}")
            actual_sha = compute_sha256(lp)
            if actual_sha != spec.sha256:
                raise RuntimeError(f"SHA-256 mismatch for {lp}: {actual_sha} != {spec.sha256}")
            manifest_lines.append(f"{actual_sha}  {spec.rel}")
            now = time.monotonic()
            if (now - last_log) >= self.log_interval_sec:
                self._emit(f"[OFFLOAD] Hashed {idx}/{len(specs)} ({100.0 * idx / len(specs):.1f}%) SHA256=OK...")
                last_log = now

        run_id = uuid.uuid4().hex[:10]
        self.stage_root.mkdir(parents=True, exist_ok=True)
        local_manifest = self.stage_root / f"offload_{run_id}.sha256"
        remote_name = f".offload_tmp_{run_id}.sha256"
        remote_host_manifest = f"{str(info['remote_state_dir']).rstrip('/')}/{remote_name}"
        remote_container_manifest = f"/app/data/state/{remote_name}"

        try:
            local_manifest.write_text("\n".join(manifest_lines) + "\n", encoding="utf-8")
            self.batch_file.write_text(
                f"put {local_manifest.as_posix()} {remote_host_manifest}\n",
                encoding="utf-8",
            )
            up = subprocess.run(
                ["sftp", "-q", *SSH_KEEPALIVE_OPTS, "-b", str(self.batch_file), self.host],
                stdin=subprocess.DEVNULL,
                text=True,
                capture_output=True,
                timeout=90,
            )
            if up.returncode != 0:
                raise RuntimeError(f"Failed uploading SHA-256 manifest: {_last_nonempty_line(up.stderr or up.stdout)}")

            dry_flag = " --dry-run" if dry_run else ""
            remote_cli = (
                f"cd ~/{self.remote_repo} && docker compose run --rm --no-deps "
                f"fyers-fno-archiver python -m src.cli mark-offloaded "
                f"--hashes {remote_container_manifest}{dry_flag}"
            )
            res = subprocess.run(
                ["ssh", *SSH_KEEPALIVE_OPTS, self.host, remote_cli],
                stdin=subprocess.DEVNULL,
                text=True,
                capture_output=True,
                timeout=900,
            )
            for line in (res.stdout or "").splitlines() + (res.stderr or "").splitlines():
                if line.strip():
                    self._emit(line)
            if res.returncode != 0:
                raise RuntimeError(f"Remote mark-offloaded failed (rc={res.returncode})")
            return {"ok": True, "matched": len(specs), "dry_run": dry_run}
        finally:
            try:
                subprocess.run(
                    ["ssh", *SSH_KEEPALIVE_OPTS, self.host, f"rm -f '{remote_host_manifest}'"],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    timeout=20,
                )
            except Exception:
                pass
            _remove_staging_dir(self.stage_root)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Wi-Fi-resilient SFTP puller for finalized FYERS F&O Parquet archive + SQLite snapshot."
    )
    parser.add_argument("--dest", type=Path, required=True, help="Local destination root (creates pipeline.db & parquet/).")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"SSH host alias (default: {DEFAULT_HOST}).")
    parser.add_argument("--remote-repo", default=DEFAULT_REMOTE_REPO, help="Remote path under ~/ containing data/.")
    parser.add_argument("--tier", action="append", default=None, help="Priority tier(s) 1..5 to pull (repeatable or CSV).")
    parser.add_argument("--exchange", action="append", default=None, help="Exchange filter(s), e.g. NSE, BSE, MCX.")
    parser.add_argument("--underlying", action="append", default=None, help="Underlying root filter(s), e.g. NIFTY.")
    parser.add_argument("--batch-files", type=int, default=DEFAULT_BATCH_MAX_FILES, help="Max files per SFTP batch.")
    parser.add_argument("--batch-mb", type=int, default=DEFAULT_BATCH_MAX_BYTES // (1024 * 1024), help="Max MiB per SFTP batch.")
    parser.add_argument("--stall-timeout", type=float, default=DEFAULT_STALL_TIMEOUT_SEC, help="Seconds of 0-byte growth before SFTP reset.")
    parser.add_argument("--log-interval", type=float, default=DEFAULT_LOG_INTERVAL_SEC, help="Live progress log interval in seconds.")
    parser.add_argument("--bw-mbps", type=float, default=0.0, help="Initial bandwidth cap in Mbps (0 = uncapped, e.g. 16 = ~2 MB/s).")
    parser.add_argument("--bw-file", type=Path, default=None, help="Optional file overriding Mbps dynamically (default: %%TEMP%%\\fyers_bw_mbps.txt).")
    parser.add_argument("--no-refresh-db", action="store_true", help="Reuse cached manifest & existing local pipeline.db if present.")
    parser.add_argument("--mark-offloaded", action="store_true", help="Verify local SHA-256 hashes vs Ubuntu DB, delete verified server Parquet files, and mark OFFLOADED.")
    parser.add_argument("--dry-run", action="store_true", help="With --mark-offloaded: verify SHA-256 hashes cleanly without deleting server files.")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        puller = OffloadPuller(
            dest_base=args.dest,
            host=args.host,
            remote_repo=args.remote_repo,
            tiers=parse_tier_tokens(args.tier),
            exchanges=parse_csv_tokens(args.exchange, upper=True),
            underlyings=parse_csv_tokens(args.underlying, upper=True),
            batch_max_files=args.batch_files,
            batch_max_bytes=max(1, int(args.batch_mb)) * 1024 * 1024,
            stall_timeout_sec=args.stall_timeout,
            log_interval_sec=args.log_interval,
            refresh_db=not args.no_refresh_db,
            bw_mbps=args.bw_mbps,
            bw_file=args.bw_file,
        )
        if args.mark_offloaded:
            puller.mark_offloaded_verified(dry_run=bool(args.dry_run))
        else:
            puller.run()
        return 0
    except KeyboardInterrupt:
        print(
            "\n[PAUSED_BY_USER] Completed files are safe at destination; partial byte offsets preserved in %TEMP%\\fyers_offload_stage. Re-run the same command to resume.",
            flush=True,
        )
        return 130
    except PermanentAuthError as exc:
        print(f"[AUTH_ABORT] {exc}", file=sys.stderr, flush=True)
        return 2
    except Exception as exc:
        print(f"[ERROR] {exc}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
