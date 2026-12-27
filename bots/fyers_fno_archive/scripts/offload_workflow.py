"""Unified interactive workflow for offloading, auditing, and cleaning FYERS F&O archive tiers.

Preloads all workflow modules into memory at startup so mid-run Wi-Fi/SSHFS
interruptions do not break local auditing or clean resumption.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime
from pathlib import Path
import sys
import threading
from typing import Any, Callable, Optional, Sequence, TextIO

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

# Preload at startup so later Z:\ SSHFS disconnects cannot affect Steps 2 or 3.
from scripts.audit_completeness import run_audit
from scripts.offload_pull import (
    DEFAULT_HOST,
    DEFAULT_REMOTE_REPO,
    OffloadPuller,
    PermanentAuthError,
    parse_tier_tokens,
)

DEFAULT_DEST_BASE = Path(
    r"G:\My Drive\eclipse\eclipse-workspace\Back_testing_engine\Custom_Backtesting\Zerodha_Scripts\GetData\fyers_fno_archive"
)


class _TeeStream:
    """Thread-safe stream wrapper mirroring stdout/stderr live to console and a local log file."""

    def __init__(self, primary: TextIO, log_fh: TextIO, lock: threading.Lock) -> None:
        self._primary = primary
        self._log_fh = log_fh
        self._lock = lock

    def write(self, data: str) -> int:
        if not data:
            return 0
        with self._lock:
            written = self._primary.write(data)
            self._primary.flush()
            self._log_fh.write(data)
            self._log_fh.flush()
            return written

    def flush(self) -> None:
        with self._lock:
            self._primary.flush()
            self._log_fh.flush()

    def isatty(self) -> bool:
        return bool(getattr(self._primary, "isatty", lambda: False)())

    @property
    def encoding(self) -> str:
        return getattr(self._primary, "encoding", "utf-8")

    def fileno(self) -> int:
        return self._primary.fileno()

# Errors outside this set are treated as critical integrity/corruption failures and hard-block Step 3 deletion.
_VENDOR_SESSION_NOTICE_CODES: frozenset[str] = frozenset(
    {
        "IST_OUTSIDE_SESSION_BAR",
        "RAW_OHLC_ANOMALIES_DETECTED",
        "PARTIAL_DAY_TRUNCATION",
    }
)


def _prompt_tiers(
    input_fn: Callable[[str], str],
    emit: Callable[[str], None],
) -> Optional[list[int]]:
    """Prompt until valid tier selection (`1..5`, CSV like `2,3`, or `'all'`) is provided."""
    while True:
        raw = input_fn("Which Tier(s) do you want to run for? (1-5, comma-separated like 2,3, or 'all'): ").strip()
        if not raw:
            emit("[INPUT] Please enter a tier number (1-5) or 'all'.")
            continue
        if raw.lower() == "all":
            return None
        try:
            tiers = parse_tier_tokens([raw])
            if tiers:
                return tiers
        except ValueError:
            pass
        emit(f"[INPUT] Invalid tier selection {raw!r}. Enter 1-5 (e.g. 1 or 2,3) or 'all'.")


def _prompt_yes_no(
    question: str,
    input_fn: Callable[[str], str],
    emit: Callable[[str], None],
) -> bool:
    """Require explicit yes/no answer (never defaults to delete/execute on bare Enter)."""
    while True:
        ans = input_fn(question).strip().lower()
        if ans in ("y", "yes"):
            return True
        if ans in ("n", "no"):
            return False
        emit("[INPUT] Please answer explicitly with 'yes' (y) or 'no' (n).")


def _format_tier_label(tiers: Optional[Sequence[int]]) -> str:
    if not tiers:
        return "ALL tiers (1-5)"
    if len(tiers) == 1:
        return f"Tier {tiers[0]}"
    return "Tiers " + ",".join(str(t) for t in tiers)


def _partition_audit_errors(
    report: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    integrity_errors: list[dict[str, Any]] = []
    vendor_notices: list[dict[str, Any]] = []
    for err in report.get("errors") or []:
        code = str(err.get("code") or "UNKNOWN")
        if code in _VENDOR_SESSION_NOTICE_CODES:
            vendor_notices.append(err)
        else:
            integrity_errors.append(err)
    return integrity_errors, vendor_notices


def _print_step2_summary(
    report: dict[str, Any],
    integrity_errors: Sequence[dict[str, Any]],
    vendor_notices: Sequence[dict[str, Any]],
    report_dir: Path,
    emit: Callable[[str], None],
) -> None:
    emit("")
    emit("=== STEP 2 AUDIT SUMMARY ===")
    emit(
        f"Checked: finalized={report.get('audited_finalized', 0)} | "
        f"crc32={report.get('verified_checksums_count', 0)} | "
        f"sha256={report.get('verified_sha256_count', 0)} | "
        f"warnings={report.get('warning_count', 0)}"
    )
    emit(f"Integrity / Corruption Errors: {len(integrity_errors)}")
    for err in list(integrity_errors)[:10]:
        emit(f"  [CRITICAL] {err.get('code')}: {err.get('message')}")
    if vendor_notices:
        grouped: Counter[tuple[str, str]] = Counter()
        for v in vendor_notices:
            grouped[(str(v.get("code") or "UNKNOWN"), str(v.get("ist_date") or v.get("expiry_date") or "-"))] += 1
        emit(f"Session / Vendor Notices: {len(vendor_notices)}")
        for (code, dt_s), cnt in sorted(grouped.items()):
            emit(f"  [NOTICE] {code} | date={dt_s} | count={cnt}")
    emit(f"Detailed .txt/.json audit reports saved in: {report_dir}")
    emit("")


def _run_with_optional_log(
    fn: Callable[[Callable[[str], None]], int],
    *,
    log_dir: Optional[Path],
    dest: Path,
    emit: Callable[[str], None],
) -> int:
    if log_dir is None:
        return fn(lambda _line: None)

    resolved_dir = Path(log_dir)
    resolved_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = resolved_dir / f"offload_{stamp}.log"
    orig_out = sys.stdout
    orig_err = sys.stderr
    lock = threading.Lock()
    with log_path.open("w", encoding="utf-8", errors="replace") as log_fh:
        log_fh.write(f"=== FYERS F&O Offload Session Started: {datetime.now().isoformat(timespec='seconds')} ===\n")
        log_fh.write(f"=== Destination: {dest} ===\n\n")
        log_fh.flush()
        sys.stdout = _TeeStream(orig_out, log_fh, lock)  # type: ignore[assignment]
        sys.stderr = _TeeStream(orig_err, log_fh, lock)  # type: ignore[assignment]

        def _log_only(text: str) -> None:
            with lock:
                log_fh.write(text)
                log_fh.flush()

        try:
            emit(f"[LOG] Saving full session output live to: {log_path}")
            rc = fn(_log_only)
            log_fh.write(
                f"\n=== Session Finished (exit_code={rc}): {datetime.now().isoformat(timespec='seconds')} ===\n"
            )
            log_fh.flush()
            return rc
        finally:
            sys.stdout = orig_out
            sys.stderr = orig_err


def run_interactive_workflow(
    *,
    dest_base: Path = DEFAULT_DEST_BASE,
    host: str = DEFAULT_HOST,
    remote_repo: str = DEFAULT_REMOTE_REPO,
    log_dir: Optional[Path] = None,
    input_fn: Callable[[str], str] = input,
    emit: Callable[[str], None] = lambda msg: print(msg, flush=True),
) -> int:
    """Run interactive Copy -> Audit -> Dry-Run & Delete workflow with per-step prompts."""
    dest = Path(dest_base)

    def _execute(log_only: Callable[[str], None]) -> int:
        def _logged_input(prompt: str) -> str:
            ans = input_fn(prompt)
            log_only(f"{ans}\n")
            return ans
        tiers = _prompt_tiers(_logged_input, emit)
        tier_label = _format_tier_label(tiers)

        emit("")
        emit(f"Target Scope : {tier_label}")
        emit(f"Destination  : {dest}")
        emit("Speed Control: Optional live throttle anytime via %TEMP%\\fyers_bw_mbps.txt")
        emit("")

        # Step 1: Resumable Copy
        if _prompt_yes_no(
            f"Step 1/3 [COPY]: Copy finalized {tier_label} files + pipeline.db snapshot to local disk? (y/n): ",
            _logged_input,
            emit,
        ):
            try:
                puller = OffloadPuller(
                    dest_base=dest,
                    host=host,
                    remote_repo=remote_repo,
                    tiers=tiers,
                    emit=emit,
                )
                puller.run()
            except KeyboardInterrupt:
                emit("\n[PAUSED] Step 1 interrupted cleanly; re-run anytime to resume from the exact byte.")
                return 130
            except PermanentAuthError as exc:
                emit(f"[AUTH_ABORT] {exc}")
                return 2
            except Exception as exc:
                emit(f"[ERROR] Step 1 (Copy) failed: {exc}")
                return 1
        else:
            emit("[SKIP] Step 1 (Copy) skipped.")

        emit("")
        db_path = dest / "pipeline.db"
        parquet_root = dest / "parquet"
        report_dir = dest / "audit_reports"

        # Step 2: Detailed Audit
        audit_ran = False
        if _prompt_yes_no(
            f"Step 2/3 [AUDIT]: Run deep CRC32 + SHA-256 + IST sessions + OHLC scan for {tier_label} & save report? (y/n): ",
            _logged_input,
            emit,
        ):
            if not db_path.is_file():
                emit(f"[ERROR] Cannot run Step 2 audit: {db_path} does not exist (run Step 1 first).")
                return 1

            audit_argv = [
                "--db", str(db_path),
                "--parquet-root", str(parquet_root),
                "--deep",
                "--check-sessions",
                "--check-ohlc",
                "--allow-ohlc-anomalies",
                "--report-out", str(report_dir),
            ]
            if tiers:
                audit_argv.extend(["--tier", ",".join(str(t) for t in tiers)])

            _, report = run_audit(audit_argv)
            audit_ran = True
            integrity_errors, vendor_notices = _partition_audit_errors(report)
            _print_step2_summary(report, integrity_errors, vendor_notices, report_dir, emit)

            if integrity_errors:
                emit("[BLOCKED] Step 3 (Server Delete) is HARD-BLOCKED due to integrity/corruption error(s). Server files untouched.")
                return 1
        else:
            emit("[SKIP] Step 2 (Audit) skipped.")
            emit("[WARN] Step 3 will still verify local SHA-256 hashes vs Ubuntu DB before deleting anything.")

        emit("")
        # Step 3: Dry-run SHA-256 check -> Explicit Server Delete confirmation
        if not _prompt_yes_no(
            f"Step 3/3 [VERIFY & DELETE]: Run SHA-256 dry-run on Ubuntu for {tier_label} and prepare server cleanup? (y/n): ",
            _logged_input,
            emit,
        ):
            emit("[DONE] Kept server files untouched. Workflow finished.")
            return 0

        try:
            verifier = OffloadPuller(
                dest_base=dest,
                host=host,
                remote_repo=remote_repo,
                tiers=tiers,
                emit=emit,
            )
            dry_res = verifier.mark_offloaded_verified(dry_run=True)
            matched = int(dry_res.get("matched") or 0)
            if matched == 0:
                emit(f"[DONE] Zero FINALIZED {tier_label} files remain on Ubuntu to delete.")
                return 0

            if not _prompt_yes_no(
                f"Dry-run PASSED ({matched} local files SHA-256 verified against Ubuntu DB). DELETE those {matched} server .parquet files and mark OFFLOADED now? (y/n): ",
                _logged_input,
                emit,
            ):
                emit("[ABORTED] Server deletion cancelled after dry-run. Ubuntu files untouched.")
                return 0

            if audit_ran is False:
                emit("[INFO] Proceeding cleanly with SHA-256-verified mark-offloaded...")
            verifier.mark_offloaded_verified(dry_run=False)
            emit(f"[COMPLETE] {tier_label} workflow finished cleanly with zero leftover temp files.")
            return 0
        except PermanentAuthError as exc:
            emit(f"[AUTH_ABORT] {exc}")
            return 2
        except Exception as exc:
            emit(f"[ERROR] Step 3 failed: {exc}")
            return 1

    return _run_with_optional_log(_execute, log_dir=log_dir, dest=dest, emit=emit)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Unified interactive Copy -> Audit -> Verified Server Delete workflow."
    )
    parser.add_argument("--dest", type=Path, default=DEFAULT_DEST_BASE, help="Local destination archive root.")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"SSH host alias (default: {DEFAULT_HOST}).")
    parser.add_argument("--remote-repo", default=DEFAULT_REMOTE_REPO, help="Remote repo path under ~/ on Ubuntu.")
    parser.add_argument("--log-dir", type=Path, default=None, help="Directory for session logs (default: <dest>\\logs).")
    parser.add_argument("--no-log", action="store_true", help="Disable writing session .log file.")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    resolved_log_dir = None if args.no_log else (args.log_dir if args.log_dir is not None else (Path(args.dest) / "logs"))
    return run_interactive_workflow(
        dest_base=args.dest,
        host=args.host,
        remote_repo=args.remote_repo,
        log_dir=resolved_log_dir,
    )


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
