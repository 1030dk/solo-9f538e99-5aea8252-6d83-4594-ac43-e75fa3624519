#!/usr/bin/env python3
"""命令行手动推进副本，可模拟进程级崩溃以验证“从最近完成的提交接续”。

用法：
  python -m scripts.replay --max-commits 5
  python -m scripts.replay --crash-at 3      # 回放提交 3 的折叠事务提交后 os._exit
  python -m scripts.replay --status

与 HTTP /replica/advance 共用 app.replay.advance 引擎：日志先按 256 提交一个
窗口暂存进副本再折叠，崩溃模式特意用 os._exit，不执行任何 Python 清理，模拟
真实进程被 kill -9 / 断电。SQLite 事务保证崩溃时未提交的折叠事务整体回滚；
已暂存日志与已提交进度都在副本文件里，重启最多重读一个窗口的主库日志。
"""
from __future__ import annotations

import argparse
import os
import sys

# 允许直接 `python scripts/replay.py` 运行
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import get_paths  # noqa: E402
from app.db import init_primary, init_replica  # noqa: E402
from app.primary import current_primary_seq  # noqa: E402
from app import replay  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="手动推进 SQLite 副本")
    parser.add_argument("--max-commits", type=int, default=1)
    parser.add_argument(
        "--crash-at",
        type=int,
        default=None,
        help="成功回放该提交号后立即 os._exit 模拟进程崩溃",
    )
    parser.add_argument("--status", action="store_true", help="只查看主/副本进度")
    args = parser.parse_args()

    paths = get_paths()
    primary = init_primary(paths.primary)
    replica = init_replica(paths.replica)

    if args.status:
        print(
            f"primary_seq={current_primary_seq(primary)} "
            f"replica_seq={replay.replica_last_seq(replica)} "
            f"spooled_seq={replay.spooled_seq(replica)} "
            f"pending={replay.pending_commits(primary, replica)} "
            f"fault_seq={replay.get_fault_seq(replica)}"
        )
        return 0

    head = current_primary_seq(primary)
    stats = replay.AdvanceStats()
    crash_seq: list[int] = []

    def _crash() -> None:
        crash_seq.append(args.crash_at)
        print(
            f"CRASH: 提交 {args.crash_at} 已落盘，模拟进程崩溃 os._exit(1)",
            file=sys.stderr,
        )
        sys.stderr.flush()
        os._exit(1)

    try:
        applied = replay.advance(
            primary,
            replica,
            args.max_commits,
            crash_at=args.crash_at,
            on_crash=_crash,
            on_apply=lambda seq: print(f"applied seq={seq}", flush=True),
            stats=stats,
        )
    except replay.ReplayFault as exc:
        print(f"FAULT: {exc}，进度仍为 {replay.replica_last_seq(replica)}", file=sys.stderr)
        return 2
    except replay.LogGapError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 3

    print(
        f"done applied={applied} replica_seq={replay.replica_last_seq(replica)} "
        f"primary_seq={head} index_writes={stats.index_writes} "
        f"log_commits_accessed={stats.log_commits_accessed}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
