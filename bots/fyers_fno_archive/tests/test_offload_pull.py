"""Offline tests for Wi-Fi-resilient SFTP archive pull tool (`scripts/offload_pull.py`)."""

from __future__ import annotations

import gzip
import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from scripts.offload_pull import (
    OffloadPuller,
    PermanentAuthError,
    RollingTransferRate,
    _format_progress_line,
    main as offload_main,
    parse_csv_tokens,
    parse_tier_tokens,
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest().lower()


def test_parse_filters() -> None:
    assert parse_tier_tokens(["1", "2,1"]) == [1, 2]
    assert parse_csv_tokens(["nse", "BSE,nse"], upper=True) == ["NSE", "BSE"]
    with pytest.raises(ValueError):
        parse_tier_tokens(["9"])


def test_rolling_transfer_rate_and_formatting() -> None:
    rate = RollingTransferRate(window_sec=10.0)
    rate.record(100.0, 0)
    rate.record(105.0, 5 * 1024 * 1024)
    rate.record(110.0, 5 * 1024 * 1024)
    cur_mb, avg_mb = rate.speeds_mb_s(110.0)
    assert cur_mb is not None and 0.9 <= cur_mb <= 1.1
    assert avg_mb is not None and 0.9 <= avg_mb <= 1.1

    line = _format_progress_line(
        now_str="12:15:00",
        files_done=25,
        total_files=100,
        bytes_done=2 * 1024**3,
        total_bytes=8 * 1024**3,
        cur_mb_s=cur_mb,
        avg_mb_s=avg_mb,
        eta_sec=900.0,
        retries=1,
    )
    assert "files=25/100 (25.0%)" in line
    assert "data=2.00/8.00 GiB (25.0%)" in line
    assert "speed=1.00 MB/s (avg 1.00)" in line
    assert "eta=15.0m" in line
    assert "retries=1" in line


def test_offload_puller_resumes_partial_verifies_sha256_and_cleans_all_temp(tmp_path: Path) -> None:
    dest_base = tmp_path / "dest_archive"
    stage_base = tmp_path / "fyers_offload_stage"

    raw_db = b"SQLite-format-3-dummy-db"
    gz_db = gzip.compress(raw_db)
    f1 = b"parquet-payload-alpha" * 500
    f2 = b"parquet-payload-beta" * 700
    rel1 = "exchange=NSE/asset_class=INDEX/underlying=NIFTY/year=2025/expiry=2025-01-02.parquet"
    rel2 = "exchange=NSE/asset_class=INDEX/underlying=BANKNIFTY/year=2025/expiry=2025-01-09.parquet"

    manifest = {
        "remote_parquet_root": "/home/u/repo/data/parquet",
        "remote_db_gz": "/tmp/fyers_offload_snap_abc123.db.gz",
        "db_gz_size": len(gz_db),
        "db_gz_sha256": _sha256_bytes(gz_db),
        "files": [
            {"rel": rel1, "size": len(f1), "sha256": _sha256_bytes(f1)},
            {"rel": rel2, "size": len(f2), "sha256": _sha256_bytes(f2)},
        ],
    }

    ssh_calls: list[list[str]] = []
    sftp_attempt = {"n": 0}
    logs: list[str] = []

    class FakeCompleted:
        def __init__(self, rc: int, stdout: str = "", stderr: str = "") -> None:
            self.returncode = rc
            self.stdout = stdout
            self.stderr = stderr

    def fake_run(cmd, **kwargs):
        ssh_calls.append(list(cmd))
        remote_cmd = cmd[-1]
        if "python3 -" in remote_cmd:
            return FakeCompleted(0, stdout=json.dumps(manifest) + "\n")
        if "rm -f" in remote_cmd:
            return FakeCompleted(0)
        raise AssertionError(f"Unexpected ssh command: {cmd}")

    class FakePopen:
        def __init__(self, cmd, **kwargs) -> None:
            sftp_attempt["n"] += 1
            batch_path = Path(cmd[cmd.index("-b") + 1])
            lines = [ln.strip() for ln in batch_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.rc = 0
            if sftp_attempt["n"] == 1:
                # Download DB gzip cleanly.
                local_p = lines[0].split()[-1]
                Path(local_p).write_bytes(gz_db)
            elif sftp_attempt["n"] == 2:
                # Wi-Fi drop simulation: file 1 succeeds, file 2 gets partial bytes then drops (rc=255).
                p1 = lines[0].split()[-1]
                p2 = lines[1].split()[-1]
                Path(p1).write_bytes(f1)
                Path(p2).write_bytes(f2[:4000])
                self.rc = 255
            elif sftp_attempt["n"] == 3:
                # Resume: only file 2 requested with get -a, already has 4000 bytes!
                assert len(lines) == 1
                assert lines[0].startswith("get -a ")
                p2 = lines[0].split()[-1]
                existing = Path(p2).read_bytes()
                assert existing == f2[:4000]
                Path(p2).write_bytes(existing + f2[4000:])
            else:
                raise AssertionError(f"Unexpected sftp attempt #{sftp_attempt['n']}")

        def poll(self):
            return self.rc

        def kill(self):
            pass

        def wait(self):
            return self.rc

        @property
        def returncode(self):
            return self.rc

    puller = OffloadPuller(
        dest_base=dest_base,
        tiers=[1],
        stage_base=stage_base,
        backoff_sec=(0.01,),
        emit=logs.append,
    )

    with (
        patch("scripts.offload_pull.subprocess.run", side_effect=fake_run),
        patch("scripts.offload_pull.subprocess.Popen", side_effect=FakePopen),
    ):
        res = puller.run()

    assert res["ok"] is True
    assert res["total_files"] == 2
    assert (dest_base / "pipeline.db").read_bytes() == raw_db
    assert (dest_base / "parquet" / rel1).read_bytes() == f1
    assert (dest_base / "parquet" / rel2).read_bytes() == f2
    # Remote DB temp cleanup executed and local staging temp completely removed.
    assert any("rm -f '/tmp/fyers_offload_snap_abc123.db.gz'" in " ".join(c) for c in ssh_calls)
    assert not stage_base.exists()
    assert list(dest_base.rglob("*.tmp")) == []
    assert any("[COMPLETE]" in line for line in logs)
    assert any("[SAVED]" in line for line in logs)


def test_offload_puller_stall_watchdog_resets_and_recovers(tmp_path: Path) -> None:
    dest_base = tmp_path / "dest_archive"
    stage_base = tmp_path / "fyers_offload_stage"
    payload = b"zstd-bytes" * 300
    gz_db = gzip.compress(b"db")
    rel = "exchange=BSE/asset_class=INDEX/underlying=SENSEX/year=2026/expiry=2026-10-01.parquet"

    manifest = {
        "remote_parquet_root": "/home/u/repo/data/parquet",
        "remote_db_gz": "/tmp/fyers_offload_snap_xyz.db.gz",
        "db_gz_size": len(gz_db),
        "db_gz_sha256": _sha256_bytes(gz_db),
        "files": [{"rel": rel, "size": len(payload), "sha256": _sha256_bytes(payload)}],
    }

    sftp_attempt = {"n": 0}
    killed = {"flag": False}
    logs: list[str] = []

    class FakeCompleted:
        def __init__(self, rc: int, stdout: str = "", stderr: str = "") -> None:
            self.returncode = rc
            self.stdout = stdout
            self.stderr = stderr

    def fake_run(cmd, **kwargs):
        if "python3 -" in cmd[-1]:
            return FakeCompleted(0, stdout=json.dumps(manifest) + "\n")
        return FakeCompleted(0)

    class HungThenRecoverPopen:
        def __init__(self, cmd, **kwargs) -> None:
            sftp_attempt["n"] += 1
            batch_path = Path(cmd[cmd.index("-b") + 1])
            lines = [ln.strip() for ln in batch_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
            local_p = lines[0].split()[-1]
            self.target = Path(local_p)
            self.rc = None
            if sftp_attempt["n"] == 1:
                self.target.write_bytes(gz_db)
                self.rc = 0
            elif sftp_attempt["n"] == 2:
                # Write partial bytes then hang indefinitely until stall watchdog kills it.
                self.target.write_bytes(payload[:500])
                self.rc = None
            else:
                self.target.write_bytes(payload)
                self.rc = 0

        def poll(self):
            return self.rc

        def kill(self):
            killed["flag"] = True
            self.rc = -9

        def wait(self):
            return self.rc

        @property
        def returncode(self):
            return self.rc

    puller = OffloadPuller(
        dest_base=dest_base,
        tiers=[2],
        stage_base=stage_base,
        stall_timeout_sec=10.0,
        backoff_sec=(0.01,),
        emit=logs.append,
    )

    fake_clock = {"t": 0.0}

    def fast_sleep(sec: float) -> None:
        fake_clock["t"] += 3.0 if sec < 5.0 else sec

    with (
        patch("scripts.offload_pull.subprocess.run", side_effect=fake_run),
        patch("scripts.offload_pull.subprocess.Popen", side_effect=HungThenRecoverPopen),
        patch("scripts.offload_pull.time.monotonic", side_effect=lambda: fake_clock["t"]),
        patch("scripts.offload_pull.time.sleep", side_effect=fast_sleep),
    ):
        res = puller.run()

    assert killed["flag"] is True
    assert res["ok"] is True
    assert (dest_base / "parquet" / rel).read_bytes() == payload
    assert any("[STALL]" in line for line in logs)
    assert not stage_base.exists()


def test_offload_puller_aborts_immediately_on_ssh_auth_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TEMP", str(tmp_path))

    class FakeAuthFail:
        returncode = 255
        stdout = ""
        stderr = "Permission denied (publickey)."

    puller = OffloadPuller(
        dest_base=tmp_path / "dest",
        stage_base=tmp_path / "stage",
        backoff_sec=(0.01,),
    )
    with patch("scripts.offload_pull.subprocess.run", return_value=FakeAuthFail()):
        with pytest.raises(PermanentAuthError):
            puller.fetch_manifest_and_snapshot()

    with patch("scripts.offload_pull.subprocess.run", return_value=FakeAuthFail()):
        rc = offload_main(["--dest", str(tmp_path / "dest"), "--tier", "1"])
        assert rc == 2


def test_offload_puller_emits_live_mid_batch_speed_and_eta(tmp_path: Path) -> None:
    dest_base = tmp_path / "dest_archive"
    stage_base = tmp_path / "fyers_offload_stage"
    payload = b"X" * (4 * 1024 * 1024)
    gz_db = gzip.compress(b"db")
    rel = "exchange=NSE/asset_class=INDEX/underlying=NIFTY/year=2025/expiry=2025-02-06.parquet"
    manifest = {
        "remote_parquet_root": "/home/u/repo/data/parquet",
        "remote_db_gz": "/tmp/fyers_offload_snap_spd.db.gz",
        "db_gz_size": len(gz_db),
        "db_gz_sha256": _sha256_bytes(gz_db),
        "files": [{"rel": rel, "size": len(payload), "sha256": _sha256_bytes(payload)}],
    }

    sftp_attempt = {"n": 0}
    polls = {"k": 0}
    logs: list[str] = []
    fake_clock = {"t": 100.0}

    class FakeCompleted:
        def __init__(self, rc: int, stdout: str = "", stderr: str = "") -> None:
            self.returncode = rc
            self.stdout = stdout
            self.stderr = stderr

    def fake_run(cmd, **kwargs):
        if "python3 -" in cmd[-1]:
            return FakeCompleted(0, stdout=json.dumps(manifest) + "\n")
        return FakeCompleted(0)

    class ChunkedPopen:
        def __init__(self, cmd, **kwargs) -> None:
            sftp_attempt["n"] += 1
            batch_path = Path(cmd[cmd.index("-b") + 1])
            lines = [ln.strip() for ln in batch_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.target = Path(lines[0].split()[-1])
            if sftp_attempt["n"] == 1:
                self.target.write_bytes(gz_db)
                self._done = True
            else:
                self._done = False
                self.target.write_bytes(payload[:1024 * 1024])

        def poll(self):
            if self._done:
                return 0
            polls["k"] += 1
            if polls["k"] <= 4:
                self.target.write_bytes(payload[: (polls["k"] + 1) * (1024 * 1024) // 2 + 1024 * 1024])
                return None
            self.target.write_bytes(payload)
            self._done = True
            return 0

        def kill(self):
            pass

        def wait(self):
            return 0

        @property
        def returncode(self):
            return 0

    def step_sleep(sec: float) -> None:
        fake_clock["t"] += 2.0

    puller = OffloadPuller(
        dest_base=dest_base,
        tiers=[1],
        stage_base=stage_base,
        log_interval_sec=3.0,
        backoff_sec=(0.01,),
        emit=logs.append,
    )

    with (
        patch("scripts.offload_pull.subprocess.run", side_effect=fake_run),
        patch("scripts.offload_pull.subprocess.Popen", side_effect=ChunkedPopen),
        patch("scripts.offload_pull.time.monotonic", side_effect=lambda: fake_clock["t"]),
        patch("scripts.offload_pull.time.sleep", side_effect=step_sleep),
    ):
        res = puller.run()

    assert res["ok"] is True
    xfer_logs = [ln for ln in logs if "[XFER]" in ln]
    assert len(xfer_logs) >= 2
    assert any("MB/s" in ln and "eta=" in ln for ln in xfer_logs)
    assert not stage_base.exists()


def test_offload_puller_live_bandwidth_override_and_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TEMP", str(tmp_path))
    dest_base = tmp_path / "dest_archive"
    stage_base = tmp_path / "fyers_offload_stage"
    default_bw_file = tmp_path / "fyers_bw_mbps.txt"

    payload = b"throttle-test-" * 500
    gz_db = gzip.compress(b"db")
    rel = "exchange=NSE/asset_class=INDEX/underlying=NIFTY/year=2025/expiry=2025-02-13.parquet"
    manifest = {
        "remote_parquet_root": "/home/u/repo/data/parquet",
        "remote_db_gz": "/tmp/fyers_offload_snap_bw.db.gz",
        "db_gz_size": len(gz_db),
        "db_gz_sha256": _sha256_bytes(gz_db),
        "files": [{"rel": rel, "size": len(payload), "sha256": _sha256_bytes(payload)}],
    }

    sftp_cmds: list[list[str]] = []
    polls = {"p": 0}
    logs: list[str] = []

    class FakeCompleted:
        def __init__(self, rc: int, stdout: str = "", stderr: str = "") -> None:
            self.returncode = rc
            self.stdout = stdout
            self.stderr = stderr

    def fake_run(cmd, **kwargs):
        if "python3 -" in cmd[-1]:
            return FakeCompleted(0, stdout=json.dumps(manifest) + "\n")
        return FakeCompleted(0)

    class ThrottleSwitchPopen:
        def __init__(self, cmd, **kwargs) -> None:
            sftp_cmds.append(list(cmd))
            batch_path = Path(cmd[cmd.index("-b") + 1])
            lines = [ln.strip() for ln in batch_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.target = Path(lines[0].split()[-1])
            self.rc = None
            idx = len(sftp_cmds)
            if idx == 1:
                self.target.write_bytes(gz_db)
                self.rc = 0
            elif idx == 2:
                # Download partial bytes under initial 16 Mbps cap, then simulate user live edit -> invalid -> 8 Mbps.
                self.target.write_bytes(payload[:1500])
            else:
                # Resumed under new 8 Mbps cap -> finishes remaining bytes.
                existing = self.target.read_bytes()
                assert existing == payload[:1500]
                self.target.write_bytes(payload)
                self.rc = 0

        def poll(self):
            if self.rc is not None:
                return self.rc
            polls["p"] += 1
            if polls["p"] == 1:
                # Simulate empty/half-written file briefly: must keep active cap without flapping.
                default_bw_file.write_text("", encoding="utf-8")
                return None
            # Valid live throttle change written while running -> triggers immediate clean SFTP reload.
            default_bw_file.write_text("8\n", encoding="utf-8")
            return None

        def kill(self):
            self.rc = -9

        def wait(self):
            return self.rc

        @property
        def returncode(self):
            return self.rc

    puller = OffloadPuller(
        dest_base=dest_base,
        tiers=[1],
        stage_base=stage_base,
        bw_mbps=16.0,
        backoff_sec=(60.0,),
        emit=logs.append,
    )

    with (
        patch("scripts.offload_pull.subprocess.run", side_effect=fake_run),
        patch("scripts.offload_pull.subprocess.Popen", side_effect=ThrottleSwitchPopen),
        patch("scripts.offload_pull.time.sleep", return_value=None),
    ):
        res = puller.run()

    assert res["ok"] is True
    assert res["retries"] == 0
    assert (dest_base / "parquet" / rel).read_bytes() == payload
    assert ["-l", "16000"] == sftp_cmds[1][sftp_cmds[1].index("-l") : sftp_cmds[1].index("-l") + 2]
    assert ["-l", "8000"] == sftp_cmds[2][sftp_cmds[2].index("-l") : sftp_cmds[2].index("-l") + 2]
    assert any("[THROTTLE]" in ln for ln in logs)
    assert not any("[WIFI_WAIT]" in ln for ln in logs)
    assert any("cap=8Mbps" in ln for ln in logs)
    assert not default_bw_file.exists()
    assert not stage_base.exists()


def test_mark_offloaded_verified_verifies_local_and_cleans_temp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TEMP", str(tmp_path))
    dest_base = tmp_path / "dest_archive"
    stage_base = tmp_path / "fyers_offload_stage"
    rel = "exchange=NSE/asset_class=INDEX/underlying=NIFTY/year=2025/expiry=2025-03-06.parquet"
    payload = b"verified-parquet-data" * 50
    local_file = dest_base / "parquet" / rel
    local_file.parent.mkdir(parents=True, exist_ok=True)
    local_file.write_bytes(payload)

    remote_list = {
        "remote_state_dir": "/home/u/repo/data/state",
        "files": [{"rel": rel, "size": len(payload), "sha256": _sha256_bytes(payload)}],
    }

    calls: list[list[str]] = []

    class FakeCompleted:
        def __init__(self, rc: int, stdout: str = "", stderr: str = "") -> None:
            self.returncode = rc
            self.stdout = stdout
            self.stderr = stderr

    def fake_run(cmd, **kwargs):
        calls.append(list(cmd))
        exe = cmd[0]
        if exe == "ssh":
            tail = cmd[-1]
            if "python3 -" in tail:
                return FakeCompleted(0, stdout=json.dumps(remote_list) + "\n")
            if "mark-offloaded" in tail:
                assert "--dry-run" in tail
                return FakeCompleted(0, stdout="matched_offloaded=1 mismatched=0\n")
            if "rm -f" in tail:
                return FakeCompleted(0)
        elif exe == "sftp":
            batch_txt = Path(cmd[cmd.index("-b") + 1]).read_text(encoding="utf-8")
            assert "put " in batch_txt
            return FakeCompleted(0)
        raise AssertionError(f"Unexpected cmd: {cmd}")

    puller = OffloadPuller(dest_base=dest_base, tiers=[1], stage_base=stage_base)
    with patch("scripts.offload_pull.subprocess.run", side_effect=fake_run):
        res = puller.mark_offloaded_verified(dry_run=True)

    assert res["ok"] is True
    assert res["matched"] == 1
    assert any("mark-offloaded" in c[-1] for c in calls if c[0] == "ssh")
    assert any("rm -f" in c[-1] for c in calls if c[0] == "ssh")
    assert not stage_base.exists()

    # Tampered local file MUST abort before sftp/ssh mark-offloaded!
    local_file.write_bytes(b"corrupted" + payload[9:])
    calls.clear()
    with patch("scripts.offload_pull.subprocess.run", side_effect=fake_run):
        with pytest.raises(RuntimeError, match="SHA-256 mismatch"):
            puller.mark_offloaded_verified(dry_run=False)
    assert not any(c[0] == "sftp" for c in calls)
