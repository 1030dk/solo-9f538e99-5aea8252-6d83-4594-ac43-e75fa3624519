"""副本回放：日志窗口暂存 + 按窗口折叠，手动推进，状态与进度同事务落盘。

两阶段推进（每个窗口最多 SPOOL_WINDOW 个提交）：

1. 暂存（spool）：窗口开启前先只查主库日志索引，确认窗口内提交号连续、
   且没有事先设置的故障点；再把整个窗口的 change_log 读入副本文件的
   log_spool 表（单事务落盘，并推进 spool_progress.spooled_seq）。此后即使
   进程崩溃，重启后也不必再回主库重读这些提交——主库末号与故障设置不变时，
   中断前已读过的主库提交最多重读一个窗口（256 笔）。
2. 折叠（fold）：把暂存窗口按设备折叠出每台设备的最新状态/撤销标记，
   每台设备在一个窗口内最多改写一条 read_index 记录，连同删除已折叠暂存、
   推进 replica_progress 在同一事务落盘。因此 32 台设备连续 1024 批更正、
   从首批之前追平时，正常推进累计最多改写 4 个窗口 × 32 = 128 条供数索引。

物理暂存窗口始终按 SPOOL_WINDOW（256）对齐，与调用方给出的推进上限无关：
max_commits、故障点、crash_at 只截短单次折叠到的末笔，不会切碎暂存窗口、
不会放大索引改写量（已暂存未折叠的窗口尾部保留在 log_spool，后续直接复用）。

失败/重启语义：
- read_index（设备状态/撤销标记）与 replica_progress 在同一事务提交；
  崩溃时未提交事务整体回滚，已提交提交不丢，重启后从 last_seq+1 接续，
  已暂存但未折叠的数据对查询不可见（查询只读 read_index）。
- 故障注入（replica_fault）：故障点所在窗口开启前（只查日志索引阶段）
  抛出 ReplayFault，故障点之前的窗口正常落盘，故障提交及之后不应用。
- 主库日志缺口（commit_seq 声称存在但 change_log 缺行）在只查日志索引
  阶段即可发现，抛出 LogGapError，停在缺口前一笔，进度不变。
- --crash-at：在指定提交随折叠事务落盘后由调用方回调（CLI 中 os._exit）。
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field

from .primary import current_primary_seq

# 单个暂存/折叠窗口的提交数上限：同时是崩溃后续跑对主库日志的最大重读量。
SPOOL_WINDOW = 256


class ReplayError(Exception):
    """副本推进中止类错误的共同基类。"""


class ReplayFault(ReplayError):
    def __init__(self, seq: int):
        self.seq = seq
        super().__init__(f"注入故障：回放提交 {seq} 前中断")


class LogGapError(ReplayError):
    def __init__(self, seq: int):
        self.seq = seq
        super().__init__(f"主库日志缺口：缺少提交 {seq} 的变更记录，停在该提交之前")


@dataclass
class AdvanceStats:
    """一次推进的实际访问计量（按实际访问的日志提交号/实际改写的索引行计）。"""

    # 实际访问到的主库日志提交号数量（只查日志索引确认连续性也计入）
    log_commits_accessed: int = 0
    # read_index 实际改写条数（INSERT/UPDATE 都计，重复改写照计）
    index_writes: int = 0
    # 本次新暂存的日志变更行数
    spooled_rows: int = 0
    # 折叠窗口数
    windows: int = 0
    accessed_seqs: set[int] = field(default_factory=set)


def replica_last_seq(conn: sqlite3.Connection) -> int:
    return int(
        conn.execute("SELECT last_seq FROM replica_progress WHERE id = 1").fetchone()["last_seq"]
    )


def spooled_seq(conn: sqlite3.Connection) -> int:
    return int(
        conn.execute(
            "SELECT spooled_seq FROM spool_progress WHERE id = 1"
        ).fetchone()["spooled_seq"]
    )


def get_fault_seq(conn: sqlite3.Connection) -> int | None:
    row = conn.execute("SELECT fault_seq FROM replica_fault WHERE id = 1").fetchone()
    return None if row is None else int(row["fault_seq"])


def set_fault_seq(conn: sqlite3.Connection, seq: int | None) -> None:
    with conn:
        conn.execute("DELETE FROM replica_fault WHERE id = 1")
        if seq is not None:
            conn.execute(
                "INSERT INTO replica_fault (id, fault_seq) VALUES (1, ?)", (seq,)
            )


def _probe_log_seqs(
    primary: sqlite3.Connection, lo: int, hi: int, stats: AdvanceStats
) -> set[int]:
    """只查主库日志索引：返回 [lo, hi] 内实际存在的提交号集合。

    按实际访问的日志提交号计量——只查索引也算一次访问。
    """
    rows = primary.execute(
        "SELECT DISTINCT seq FROM change_log WHERE seq BETWEEN ? AND ? ORDER BY seq",
        (lo, hi),
    ).fetchall()
    present = {int(r["seq"]) for r in rows}
    stats.accessed_seqs.update(present)
    stats.log_commits_accessed = len(stats.accessed_seqs)
    return present


def _spool_window(
    primary: sqlite3.Connection,
    replica: sqlite3.Connection,
    lo: int,
    hi: int,
    stats: AdvanceStats,
) -> None:
    """把主库 [lo, hi] 窗口的日志整体读入副本暂存表并推进暂存水位。"""
    rows = primary.execute(
        "SELECT id, seq, device_id, op, old_status, new_status "
        "FROM change_log WHERE seq BETWEEN ? AND ? ORDER BY id",
        (lo, hi),
    ).fetchall()
    # 同窗口内的提交号已在只查索引阶段确认连续，这里取行不再重复计提交号
    stats.spooled_rows += len(rows)

    with replica:  # 暂存日志与暂存水位同一事务落盘
        replica.executemany(
            "INSERT INTO log_spool (id, seq, device_id, op, old_status, new_status) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            [
                (r["id"], r["seq"], r["device_id"], r["op"], r["old_status"], r["new_status"])
                for r in rows
            ],
        )
        replica.execute(
            "UPDATE spool_progress SET spooled_seq = ? WHERE id = 1", (hi,)
        )


def _fold_window(
    replica: sqlite3.Connection, lo: int, hi: int, stats: AdvanceStats
) -> int:
    """在单个事务内把暂存区间 [lo, hi] 折叠进 read_index，并推进 replica_progress。

    每台设备在区间内只取最新一条变更，因此每台设备最多改写一条索引记录。
    只删除 [lo, hi] 的暂存行；同一物理窗口内 hi 之后已暂存、尚未折叠的
    尾部提交保留在 log_spool 中，待后续窗口折叠，崩溃后也不必回主库重读。
    返回本区间实际改写的 read_index 行数。
    """
    with replica:  # 设备状态、撤销标记与进度一起生效
        cur = replica.execute(
            """
            INSERT INTO read_index (device_id, status, is_revoked, updated_seq)
            SELECT device_id,
                   CASE WHEN op = 'revoke' THEN NULL ELSE new_status END,
                   CASE WHEN op = 'revoke' THEN 1 ELSE 0 END,
                   seq
            FROM (
                SELECT device_id, op, new_status, seq,
                       ROW_NUMBER() OVER (
                           PARTITION BY device_id ORDER BY seq DESC, id DESC
                       ) AS rn
                FROM log_spool
                WHERE seq BETWEEN ? AND ?
            )
            WHERE rn = 1
            ON CONFLICT(device_id) DO UPDATE SET
                status = excluded.status,
                is_revoked = excluded.is_revoked,
                updated_seq = excluded.updated_seq
            """,
            (lo, hi),
        )
        written = cur.rowcount
        replica.execute("DELETE FROM log_spool WHERE seq BETWEEN ? AND ?", (lo, hi))
        replica.execute(
            "UPDATE replica_progress SET last_seq = ? WHERE id = 1", (hi,)
        )

    stats.index_writes += max(written, 0)
    stats.windows += 1
    return max(written, 0)


def advance(
    primary: sqlite3.Connection,
    replica: sqlite3.Connection,
    max_commits: int,
    *,
    crash_at: int | None = None,
    on_crash=None,
    on_apply=None,
    after_spool=None,
    stats: AdvanceStats | None = None,
) -> list[int]:
    """手动推进副本，沿用推进上限 max_commits，返回本次完整应用的提交号列表。

    可选参数：
    - crash_at/on_crash：crash_at 提交随折叠事务落盘后调用 on_crash()
      （CLI 用它执行 os._exit 模拟 kill -9），随后停止本次推进。
    - on_apply：每折叠完一个提交回调一次该提交号（用于逐笔回执，
      崩溃前的提交也已打印）。
    - after_spool：每个窗口暂存落盘后、折叠前回调 (lo, hi)，用于演练
      “推进暂停读取主库日志期间查询仍可先返回”。
    - stats：填入实际访问的日志提交号与实际改写的索引行数计量。

    遇到注入故障抛 ReplayFault；遇到主库日志缺口抛 LogGapError。
    """
    applied: list[int] = []
    if stats is None:
        stats = AdvanceStats()

    primary_head = current_primary_seq(primary)
    last = replica_last_seq(replica)
    # 推进上限只决定本次应用到哪个提交；物理暂存窗口仍按 SPOOL_WINDOW 对齐
    target = min(primary_head, last + max_commits)
    next_seq = last + 1

    while next_seq <= target:
        lo = next_seq
        # 物理暂存窗口按 256 对齐（同时是崩溃重读上限），不受折叠截断影响
        window_hi = min(lo + SPOOL_WINDOW - 1, primary_head)
        # 本次折叠实际到达的末笔：可被推进上限/故障点/crash_at 截短
        hi = min(window_hi, target)
        fault = get_fault_seq(replica)

        if crash_at is not None and lo <= crash_at <= window_hi:
            hi = min(hi, crash_at)
        if fault is not None and lo <= fault <= window_hi:
            hi = min(hi, fault - 1)
            if hi < lo:
                # 窗口首笔就是故障点：此前无提交可应用，直接中止
                raise ReplayFault(fault)

        # 只暂存“尚未连续暂存”的部分；已暂存行（含上次截断留下的窗口尾部）
        # 直接复用，不回主库重读。
        already = spooled_seq(replica)
        if already < window_hi:
            probe_lo = max(lo, already + 1)
            # 只查日志索引：按实际访问的提交号计量（只查索引也算），
            # 并在此阶段发现日志缺口/确认连续性，不碰副本数据。
            present = _probe_log_seqs(primary, probe_lo, window_hi, stats)
            for seq in range(probe_lo, window_hi + 1):
                if seq not in present:
                    raise LogGapError(seq)
            _spool_window(primary, replica, probe_lo, window_hi, stats)

        if after_spool is not None:
            after_spool(lo, hi)

        # 折叠 [lo, hi]；hi 之后已暂存的窗口尾部保留在 log_spool 待后续折叠
        _fold_window(replica, lo, hi, stats)
        applied.extend(range(lo, hi + 1))
        last = hi
        if on_apply is not None:
            for seq in range(lo, hi + 1):
                on_apply(seq)

        if crash_at is not None and crash_at == hi:
            if on_crash is not None:
                on_crash()
            break

        # 故障点紧随本次折叠末笔：在故障提交的事务开启前中断
        if fault is not None and fault == hi + 1:
            raise ReplayFault(fault)

        next_seq = hi + 1

    return applied


def pending_commits(primary: sqlite3.Connection, replica: sqlite3.Connection) -> list[int]:
    head = current_primary_seq(primary)
    last = replica_last_seq(replica)
    return list(range(last + 1, head + 1))
