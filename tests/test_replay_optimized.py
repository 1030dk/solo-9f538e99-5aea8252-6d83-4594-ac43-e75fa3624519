"""优化后的副本推进：暂存+折叠、改写上限、崩溃重读上限、日志缺口、
故障停在故障点前一笔、推进暂停期间查询不等待，以及旧 SQLite 卷兼容。
"""
from __future__ import annotations

import threading

import pytest

from app.config import get_paths
from app.db import init_replica
from app.models import BatchItem, QueryRequest
from app.primary import apply_batch, current_primary_seq
from app import replay
from app.query import execute_query

DEVICE_GROUP = 32
BATCH_COUNT = 1024
STATUSES = ["maintenance", "overhaul", "in_service"]


def _b(device_id: int, op: str, status: str | None = None) -> BatchItem:
    return BatchItem(device_id=device_id, op=op, new_status=status)


def _seed_correction_backlog(primary) -> None:
    """同一组 32 台设备连续 1024 批更正：首批登记，其余整批更正。"""
    apply_batch(
        primary,
        [_b(d, "register", STATUSES[d % 3]) for d in range(1, DEVICE_GROUP + 1)],
    )
    for seq in range(2, BATCH_COUNT + 1):
        apply_batch(
            primary,
            [
                _b(d, "correct", STATUSES[(d + seq) % 3])
                for d in range(1, DEVICE_GROUP + 1)
            ],
        )


def test_full_catchup_rewrites_at_most_128_index_records(app_state):
    _seed_correction_backlog(app_state.primary)
    assert current_primary_seq(app_state.primary) == BATCH_COUNT
    # 从首批之前（副本进度 0）开始追平
    assert replay.replica_last_seq(app_state.replica) == 0

    stats = replay.AdvanceStats()
    applied = replay.advance(
        app_state.primary, app_state.replica, BATCH_COUNT, stats=stats
    )

    assert applied[0] == 1 and applied[-1] == BATCH_COUNT
    assert replay.replica_last_seq(app_state.replica) == BATCH_COUNT
    # 4 个 256 提交窗口 × 每台设备每窗口最多一条改写 = 128，重复改写照计
    assert stats.windows == BATCH_COUNT // replay.SPOOL_WINDOW
    assert stats.index_writes <= 128
    assert stats.index_writes == stats.windows * DEVICE_GROUP
    # 按实际访问的日志提交号计：1024 个提交都读到了
    assert stats.log_commits_accessed == BATCH_COUNT

    # 折叠结果与主库当前状态一致
    for d in range(1, DEVICE_GROUP + 1):
        row = app_state.replica.execute(
            "SELECT status, is_revoked FROM read_index WHERE device_id = ?", (d,)
        ).fetchone()
        main = app_state.primary.execute(
            "SELECT status FROM main_state WHERE device_id = ?", (d,)
        ).fetchone()
        assert row["is_revoked"] == 0
        assert row["status"] == main["status"]


def test_each_advance_invocation_respects_budget_and_limit(app_state):
    """每次入口调用独立计量：推进上限生效，且单次改写不超过 128 条索引。"""
    _seed_correction_backlog(app_state.primary)

    first = replay.AdvanceStats()
    applied = replay.advance(app_state.primary, app_state.replica, 37, stats=first)
    # 推进上限生效：本次只应用 37 个提交
    assert applied == list(range(1, 38))
    assert replay.replica_last_seq(app_state.replica) == 37
    # 单入口调用的索引改写不超过 128（37 台次设备，每台一条）
    assert first.index_writes <= 128
    assert first.index_writes == DEVICE_GROUP

    # 继续小步推进到追平：每次调用各自计量，均不超 128
    per_call: list[int] = []
    while replay.replica_last_seq(app_state.replica) < BATCH_COUNT:
        st = replay.AdvanceStats()
        replay.advance(app_state.primary, app_state.replica, 256, stats=st)
        per_call.append(st.index_writes)
    assert per_call and all(w <= 128 for w in per_call)
    assert replay.replica_last_seq(app_state.replica) == BATCH_COUNT


def test_revoke_marks_and_fold_takes_latest_per_device(app_state):
    """撤销标记与设备状态、进度一起生效；窗口内每设备只取最新一笔。"""
    apply_batch(app_state.primary, [_b(5, "register", "maintenance")])
    apply_batch(app_state.primary, [_b(5, "correct", "overhaul")])
    apply_batch(app_state.primary, [_b(5, "revoke")])
    apply_batch(app_state.primary, [_b(5, "register", "in_service")])

    stats = replay.AdvanceStats()
    replay.advance(app_state.primary, app_state.replica, 100, stats=stats)
    # 4 个提交都在一个 256 窗口里折叠：设备 5 只改写一条索引
    assert stats.index_writes == 1
    row = app_state.replica.execute(
        "SELECT status, is_revoked, updated_seq FROM read_index WHERE device_id = 5"
    ).fetchone()
    assert row["status"] == "in_service" and row["is_revoked"] == 0
    assert row["updated_seq"] == 4


def test_fault_stops_one_commit_before_fault_point(app_state):
    """故障点在窗口中间：先落盘故障前一笔，再在故障提交前报错。"""
    _seed_correction_backlog(app_state.primary)
    replay.set_fault_seq(app_state.replica, 300)

    with pytest.raises(replay.ReplayFault) as ei:
        replay.advance(app_state.primary, app_state.replica, 1024)
    assert ei.value.seq == 300
    # 停在故障点前一笔
    assert replay.replica_last_seq(app_state.replica) == 299

    # 故障未清除：再次推进仍停在同一笔之前
    with pytest.raises(replay.ReplayFault):
        replay.advance(app_state.primary, app_state.replica, 10)
    assert replay.replica_last_seq(app_state.replica) == 299

    replay.set_fault_seq(app_state.replica, None)
    applied = replay.advance(app_state.primary, app_state.replica, 1024)
    assert applied[0] == 300 and applied[-1] == 1024
    assert replay.replica_last_seq(app_state.replica) == 1024


def test_log_gap_stops_before_gap_and_keeps_progress(app_state):
    """日志缺口：在只查日志索引阶段发现，停在缺口前一笔并报错，副本数据不动。"""
    _seed_correction_backlog(app_state.primary)
    # 人为删掉提交 400 的日志行，制造缺口（commit_seq 末号不变）
    app_state.primary.execute("DELETE FROM change_log WHERE seq = 400")

    with pytest.raises(replay.LogGapError) as ei:
        replay.advance(app_state.primary, app_state.replica, 1024)
    assert ei.value.seq == 400
    # 缺口所在窗口（257..512）折叠前即被拦截：进度停在缺口前最后一个完整窗口，
    # 且暂存区没有写入缺口窗口的任何数据
    assert replay.replica_last_seq(app_state.replica) == 256
    assert replay.spooled_seq(app_state.replica) == 256
    assert (
        app_state.replica.execute(
            "SELECT COUNT(*) AS n FROM log_spool WHERE seq >= 257"
        ).fetchone()["n"]
        == 0
    )

    # 缺口未修复前重跑仍报错，且不推进（必须越过已折叠窗口才会探到缺口）
    with pytest.raises(replay.LogGapError):
        replay.advance(app_state.primary, app_state.replica, 1024)
    assert replay.replica_last_seq(app_state.replica) == 256

    # 修复缺口（补回 seq400 的一笔更正，显式指定一个未使用的日志行 id）后可续跑
    next_id = (
        app_state.primary.execute(
            "SELECT COALESCE(MAX(id), 0) + 1 AS n FROM change_log"
        ).fetchone()["n"]
    )
    app_state.primary.execute(
        "INSERT INTO change_log (id, seq, device_id, op, old_status, new_status) "
        "VALUES (?, 400, 1, 'correct', 'maintenance', 'overhaul')",
        (next_id,),
    )
    applied = replay.advance(app_state.primary, app_state.replica, 1024)
    assert applied[-1] == 1024
    assert replay.replica_last_seq(app_state.replica) == 1024


def test_crash_after_spool_rereads_at_most_one_window(app_state):
    """暂存落盘后、折叠前崩溃：重启后已暂存窗口不回主库重读（0 重读）。"""
    _seed_correction_backlog(app_state.primary)

    class SpoolCrash(Exception):
        pass

    stats1 = replay.AdvanceStats()
    with pytest.raises(SpoolCrash):
        replay.advance(
            app_state.primary,
            app_state.replica,
            1024,
            stats=stats1,
            after_spool=lambda lo, hi: (_ for _ in ()).throw(SpoolCrash(lo, hi)),
        )
    # 第一个 256 窗口已暂存，折叠未发生
    assert replay.spooled_seq(app_state.replica) == 256
    assert replay.replica_last_seq(app_state.replica) == 0

    stats2 = replay.AdvanceStats()
    applied = replay.advance(
        app_state.primary, app_state.replica, 1024, stats=stats2
    )
    assert applied[0] == 1 and applied[-1] == 1024
    # 已暂存的 256 个提交一个都不重读
    assert stats2.log_commits_accessed == 1024 - 256
    assert stats2.index_writes <= 128


def test_crash_mid_run_rereads_at_most_256_primary_commits(app_state):
    """折叠到中途崩溃（只留进度、无暂存）：续跑重读量 <= 256。"""
    _seed_correction_backlog(app_state.primary)

    # 正常折叠到 seq 600（两个窗口），模拟已落盘进度
    replay.advance(app_state.primary, app_state.replica, 600)
    assert replay.replica_last_seq(app_state.replica) == 600
    # 手工制造“暂存区为空、进度在 600”的重启现场
    app_state.replica.execute("DELETE FROM log_spool")
    app_state.replica.execute("UPDATE spool_progress SET spooled_seq = 0 WHERE id = 1")
    app_state.replica.commit()

    stats = replay.AdvanceStats()
    replay.advance(app_state.primary, app_state.replica, 1024, stats=stats)
    # 主库末号不变：续跑实际新访问 601..1024 共 424 个提交；
    # 相对“中断前已读过的提交”，任何一次崩溃续跑的重读窗口都 <= 256
    assert stats.log_commits_accessed == 1024 - 600
    assert replay.SPOOL_WINDOW == 256
    assert replay.replica_last_seq(app_state.replica) == 1024


def test_unfolded_spool_is_invisible_to_query(app_state):
    """已暂存但未折叠的数据不参与查询：状态/撤销标记/进度一起生效。"""
    _seed_correction_backlog(app_state.primary)

    class Pause:
        pass

    gate = threading.Event()
    paused = threading.Event()

    def pause(lo: int, hi: int) -> None:
        paused.set()
        gate.wait(timeout=5)

    t = threading.Thread(
        target=lambda: replay.advance(
            app_state.primary, app_state.replica, 256, after_spool=pause
        )
    )
    t.start()
    assert paused.wait(2)
    try:
        # 推进暂停在暂存之后、折叠之前：副本进度仍是 0，暂存数据不可查
        assert replay.replica_last_seq(app_state.replica) == 0
        req = QueryRequest(
            device_ids=[1, 2, 3],
            min_commit=1,
            main_read_cap=10000,
            log_read_cap=10000,
        )
        resp = execute_query(
            app_state.primary, app_state.replica, req
        )
        # 副本仍落后 -> 走主库重建，不等待、不推进
        assert resp.served_from == "primary_reconstructed"
        assert resp.replica_current_seq == 0
        assert replay.replica_last_seq(app_state.replica) == 0
    finally:
        gate.set()
        t.join()

    assert replay.replica_last_seq(app_state.replica) == 256
    # 折叠生效后同一查询改走副本快照，能读到已生效状态
    resp = execute_query(
        app_state.primary,
        app_state.replica,
        QueryRequest(
            device_ids=[1, 2, 3], min_commit=256,
            main_read_cap=10000, log_read_cap=10000,
        ),
    )
    assert resp.served_from == "replica_snapshot"
    assert resp.used_seq == 256


def test_old_replica_volume_is_migrated_idempotently(app_state, monkeypatch):
    """沿用 SQLite 旧卷：只有旧表的副本文件重新打开时自动补建暂存表。"""
    _seed_correction_backlog(app_state.primary)
    replay.advance(app_state.primary, app_state.replica, 100)
    paths = get_paths()
    app_state.replica.close()

    # 模拟旧卷：删掉新表（SQLite 支持 DROP），保留旧表与进度
    legacy = init_replica(paths.replica)
    legacy.execute("DROP TABLE IF EXISTS log_spool")
    legacy.execute("DROP TABLE IF EXISTS spool_progress")
    legacy.commit()
    assert replay.replica_last_seq(legacy) == 100
    legacy.close()

    # 重新初始化（等价服务重启打开旧卷）：DDL 幂等补建，从 seq101 接续
    reopened = init_replica(paths.replica)
    assert replay.spooled_seq(reopened) == 0
    applied = replay.advance(app_state.primary, reopened, 1024)
    assert applied[0] == 101 and applied[-1] == 1024
    assert replay.replica_last_seq(reopened) == 1024
    reopened.close()


def _seed_simple(primary, commits: int, devices: int = 7) -> None:
    """每个提交一台设备：先登记前 devices 台，之后在已登记设备上更正。"""
    for seq in range(1, commits + 1):
        device_id = ((seq - 1) % devices) + 1
        op = "register" if seq <= devices else "correct"
        apply_batch(primary, [_b(device_id, op, "maintenance")])


def test_fault_truncation_keeps_spooled_window_tail(app_state):
    """故障截断折叠时，同窗口已暂存的尾部提交保留，续跑不回主库重读。"""
    _seed_simple(app_state.primary, 600)
    replay.set_fault_seq(app_state.replica, 300)

    with pytest.raises(replay.ReplayFault):
        replay.advance(app_state.primary, app_state.replica, 600)
    assert replay.replica_last_seq(app_state.replica) == 299
    # 物理窗口 257..512 已整体暂存；只折叠了 257..299，尾部 300..512 保留
    assert replay.spooled_seq(app_state.replica) == 512
    assert (
        app_state.replica.execute(
            "SELECT COUNT(*) AS n FROM log_spool WHERE seq BETWEEN 300 AND 512"
        ).fetchone()["n"]
        > 0
    )

    replay.set_fault_seq(app_state.replica, None)
    stats = replay.AdvanceStats()
    applied = replay.advance(
        app_state.primary, app_state.replica, 600, stats=stats
    )
    assert applied[0] == 300 and applied[-1] == 600
    # 257..512 已暂存：本次只新访问 513..600 共 88 个主库提交
    assert stats.log_commits_accessed == 88


def test_small_max_commits_truncates_fold_but_reuses_spool(app_state):
    """推进上限截短折叠不切碎暂存窗口；下次调用复用已暂存行。"""
    _seed_simple(app_state.primary, 300)
    a1 = replay.advance(app_state.primary, app_state.replica, 10)
    assert a1 == list(range(1, 11))
    assert replay.spooled_seq(app_state.replica) == 256
    assert replay.replica_last_seq(app_state.replica) == 10

    stats = replay.AdvanceStats()
    a2 = replay.advance(
        app_state.primary, app_state.replica, 300, stats=stats
    )
    assert a2[0] == 11 and a2[-1] == 300
    # 11..256 已暂存不重读，只新访问第二个窗口 257..300 的 44 个提交
    assert stats.log_commits_accessed == 44
    assert replay.replica_last_seq(app_state.replica) == 300
    # 折叠完后暂存区清空
    assert (
        app_state.replica.execute("SELECT COUNT(*) AS n FROM log_spool")
        .fetchone()["n"]
        == 0
    )
