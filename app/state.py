"""进程内共享的数据库连接与启停生命周期。

- 主库/副本各一个写入连接（primary/replica）：批量写入与副本推进使用，
  用一把 RLock 把端点级写操作串行化，避免请求线程在同一连接上交错事务。
- /query 不使用这里的连接，而是在 app.main 中每次请求各开一对独立连接：
  WAL 下读不阻塞写、写不阻塞读，即使副本推进暂停在读取/暂存主库日志的
  窗口之间，/query 也能立即开快照返回，不参与推进、不等待回放，仍按原
  规则选库和计量，整批固定在同一提交点。
"""
from __future__ import annotations

import sqlite3
import threading

from app.config import get_paths
from app.db import init_primary, init_replica


class AppState:
    def __init__(self) -> None:
        paths = get_paths()
        self.primary: sqlite3.Connection = init_primary(paths.primary)
        self.replica: sqlite3.Connection = init_replica(paths.replica)
        # 同一写连接被线程池中的请求共享，用 RLock 把端点级写操作串行化，
        # 避免两个请求在同一连接上交错开启事务。
        self.lock = threading.RLock()

    def close(self) -> None:
        self.primary.close()
        self.replica.close()


state: AppState | None = None


def init_state() -> AppState:
    global state
    if state is None:
        state = AppState()
    return state


def close_state() -> None:
    global state
    if state is not None:
        state.close()
        state = None
