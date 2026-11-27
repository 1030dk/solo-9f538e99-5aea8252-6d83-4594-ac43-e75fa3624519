"""优化后 CLI 的端到端行为：crash-at 落盘后退出、续跑重读受 256 窗口约束、
故障/缺口退出码、回执沿用逐提交形式，并核对索引改写计量输出。
"""
from __future__ import annotations

import os
import subprocess
import sys

from app.config import get_paths
from app.db import init_primary, init_replica
from app.models import BatchItem
from app.primary import apply_batch
from app import replay


def _run_cli(tmp_path, *args: str) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["DATA_DIR"] = str(tmp_path)
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return subprocess.run(
        [sys.executable, os.path.join(root, "scripts", "replay.py"), *args],
        env=env,
        capture_output=True,
        text=True,
    )


def _seed_backlog(tmp_path, batches: int = 600) -> None:
    monkeypatch_env = {
        "DATA_DIR": str(tmp_path),
        "PRIMARY_DB": str(tmp_path / "primary.sqlite3"),
        "REPLICA_DB": str(tmp_path / "replica.sqlite3"),
    }
    for k, v in monkeypatch_env.items():
        os.environ[k] = v
    primary = init_primary(get_paths().primary)
    apply_batch(
        primary,
        [BatchItem(device_id=d, op="register", new_status="maintenance") for d in range(1, 33)],
    )
    for _ in range(batches - 1):
        apply_batch(
            primary,
            [BatchItem(device_id=d, op="correct", new_status="overhaul") for d in range(1, 33)],
        )
    primary.close()


def test_cli_crash_then_resume_within_reread_budget(tmp_path, monkeypatch):
    monkeypatch.delenv("DATA_DIR", raising=False)
    _seed_backlog(tmp_path, batches=600)

    # 在 seq 256（第一个折叠窗口末笔）落盘后崩溃
    crashed = _run_cli(tmp_path, "--max-commits", "600", "--crash-at", "256")
    assert crashed.returncode == 1
    assert "CRASH" in crashed.stderr
    assert "applied seq=256" in crashed.stdout
    assert "applied seq=257" not in crashed.stdout

    status = _run_cli(tmp_path, "--status")
    assert "replica_seq=256" in status.stdout
    assert "spooled_seq=256" in status.stdout

    # 续跑到原目标 600：已暂存窗口不重读，回执从 257 开始，且打印改写计量
    resumed = _run_cli(tmp_path, "--max-commits", "600")
    assert resumed.returncode == 0
    assert "applied seq=257" in resumed.stdout
    assert "applied seq=600" in resumed.stdout
    assert "applied seq=1" not in resumed.stdout
    # 每个完整窗口每台设备改写一条：剩余 344 提交跨两个窗口
    assert "index_writes=64" in resumed.stdout
    # 实际访问的主库日志提交号：仅 257..600（256..600 中第一个窗口已暂存）
    assert "log_commits_accessed=344" in resumed.stdout

    final = _run_cli(tmp_path, "--status")
    assert "replica_seq=600" in final.stdout and "pending=[]" in final.stdout


def test_cli_log_gap_exit_code_and_message(tmp_path, monkeypatch):
    monkeypatch.delenv("DATA_DIR", raising=False)
    _seed_backlog(tmp_path, batches=300)
    primary = init_primary(get_paths().primary)
    primary.execute("DELETE FROM change_log WHERE seq = 100")
    primary.commit()
    primary.close()

    proc = _run_cli(tmp_path, "--max-commits", "300")
    # 缺口退出码 3，且停在缺口前
    assert proc.returncode == 3
    assert "日志缺口" in proc.stderr and "100" in proc.stderr
    assert "replica_seq=0" in _run_cli(tmp_path, "--status").stdout


def test_cli_fault_exit_unchanged(tmp_path, monkeypatch):
    monkeypatch.delenv("DATA_DIR", raising=False)
    _seed_backlog(tmp_path, batches=10)
    replica = init_replica(get_paths().replica)
    replay.set_fault_seq(replica, 2)
    replica.close()

    proc = _run_cli(tmp_path, "--max-commits", "10")
    assert proc.returncode == 2
    assert "FAULT" in proc.stderr
    assert "replica_seq=1" in _run_cli(tmp_path, "--status").stdout
