"""Offline tests for the unified interactive offload workflow (`scripts/offload_workflow.py`)."""

from __future__ import annotations

from pathlib import Path
import sys
from unittest.mock import patch

from scripts.offload_workflow import run_interactive_workflow


def _fake_input_sequence(answers: list[str]):
    it = iter(answers)

    def _ask(prompt: str) -> str:
        return next(it)

    return _ask


def test_workflow_happy_path_with_vendor_session_notice_allows_verified_delete(tmp_path: Path) -> None:
    dest = tmp_path / "fyers_fno_archive"
    (dest / "pipeline.db").parent.mkdir(parents=True, exist_ok=True)
    (dest / "pipeline.db").write_bytes(b"sqlite")

    logs: list[str] = []
    calls: list[str] = []

    class FakePuller:
        def __init__(self, **kwargs) -> None:
            self.tiers = kwargs.get("tiers")

        def run(self):
            calls.append(f"pull:{self.tiers}")
            return {"ok": True}

        def mark_offloaded_verified(self, *, dry_run: bool = False):
            calls.append(f"mark:{self.tiers}:dry={dry_run}")
            return {"ok": True, "matched": 1206, "dry_run": dry_run}

    fake_report = {
        "ok": False,
        "audited_finalized": 1206,
        "verified_checksums_count": 1206,
        "verified_sha256_count": 1206,
        "warning_count": 1,
        "errors": [
            {
                "code": "IST_OUTSIDE_SESSION_BAR",
                "ist_date": "2025-01-01",
                "ist_hhmm": "15:30",
                "message": "Outside-session IST bar 2025-01-01 15:30",
            }
        ],
    }

    answers = _fake_input_sequence(["invalid", "1", "yes", "y", "y", "y"])
    with (
        patch("scripts.offload_workflow.OffloadPuller", FakePuller),
        patch("scripts.offload_workflow.run_audit", return_value=(1, fake_report)) as mock_audit,
    ):
        rc = run_interactive_workflow(dest_base=dest, input_fn=answers, emit=logs.append)

    assert rc == 0
    assert calls == ["pull:[1]", "mark:[1]:dry=True", "mark:[1]:dry=False"]
    audit_argv = mock_audit.call_args[0][0]
    assert "--tier" in audit_argv and "1" in audit_argv
    assert "--report-out" in audit_argv
    assert any("[COMPLETE]" in line for line in logs)


def test_workflow_hard_blocks_delete_on_integrity_error(tmp_path: Path) -> None:
    dest = tmp_path / "fyers_fno_archive"
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "pipeline.db").write_bytes(b"sqlite")

    logs: list[str] = []
    calls: list[str] = []

    class FakePuller:
        def __init__(self, **kwargs) -> None:
            pass

        def run(self):
            calls.append("pull")
            return {"ok": True}

        def mark_offloaded_verified(self, *, dry_run: bool = False):
            calls.append(f"mark:dry={dry_run}")
            return {"ok": True, "matched": 1}

    corrupt_report = {
        "ok": False,
        "audited_finalized": 10,
        "verified_checksums_count": 9,
        "verified_sha256_count": 9,
        "warning_count": 0,
        "errors": [
            {
                "code": "SHA256_MISMATCH",
                "expiry_date": "2026-01-01",
                "message": "Computed sha256 mismatch",
            }
        ],
    }

    # Note: no Step 3 answer provided; workflow MUST abort before asking Step 3.
    answers = _fake_input_sequence(["2", "n", "y"])
    with (
        patch("scripts.offload_workflow.OffloadPuller", FakePuller),
        patch("scripts.offload_workflow.run_audit", return_value=(1, corrupt_report)),
    ):
        rc = run_interactive_workflow(dest_base=dest, input_fn=answers, emit=logs.append)

    assert rc == 1
    assert calls == []
    assert any("[BLOCKED]" in line for line in logs)


def test_workflow_aborts_cleanly_after_dry_run_if_delete_declined(tmp_path: Path) -> None:
    dest = tmp_path / "fyers_fno_archive"
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "pipeline.db").write_bytes(b"sqlite")

    logs: list[str] = []
    calls: list[str] = []

    class FakePuller:
        def __init__(self, **kwargs) -> None:
            self.tiers = kwargs.get("tiers")

        def run(self):
            calls.append("pull")
            return {"ok": True}

        def mark_offloaded_verified(self, *, dry_run: bool = False):
            calls.append(f"mark:{self.tiers}:dry={dry_run}")
            return {"ok": True, "matched": 5}

    answers = _fake_input_sequence(["all", "n", "n", "y", "n"])
    with patch("scripts.offload_workflow.OffloadPuller", FakePuller):
        rc = run_interactive_workflow(dest_base=dest, input_fn=answers, emit=logs.append)

    assert rc == 0
    assert calls == ["mark:None:dry=True"]
    assert any("[ABORTED]" in line for line in logs)


def test_workflow_session_log_tee_captures_stdout_and_stderr_and_restores_streams(tmp_path: Path) -> None:
    dest = tmp_path / "fyers_fno_archive"
    log_dir = dest / "logs"
    orig_out = sys.stdout
    orig_err = sys.stderr

    def _noisy_input(prompt: str) -> str:
        sys.stdout.write(prompt)
        return next(ans_iter)

    ans_iter = iter(["1", "n", "n", "n"])
    rc = run_interactive_workflow(dest_base=dest, log_dir=log_dir, input_fn=_noisy_input)
    assert rc == 0
    assert sys.stdout is orig_out
    assert sys.stderr is orig_err
    log_files = list(log_dir.glob("offload_*.log"))
    assert len(log_files) == 1
    body = log_files[0].read_text(encoding="utf-8")
    assert "FYERS F&O Offload Session Started" in body
    assert "Target Scope : Tier 1" in body
    assert "Step 1/3 [COPY]" in body
    assert "Session Finished (exit_code=0)" in body
