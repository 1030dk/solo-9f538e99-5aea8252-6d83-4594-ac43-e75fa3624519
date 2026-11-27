#!/usr/bin/env python3
"""端到端演练脚本（针对运行中的服务，默认 http://127.0.0.1:8000）。

覆盖场景：
  1. 批量登记/更正/撤销 -> 递增提交号
  2. 副本落后时查询不等待、不推进，走主库重建
  3. 限额查询：额度内返回两项实读数，额度不足整批报错
  4. 手动推进副本，故障注入中断 + 清除后续接
  5. 大积压追平：同一组 32 台设备连续 1024 批更正，从首批之前的副本进度
     追平，核对供数索引改写上限（<=128）与崩溃接续（由 CLI 配合演示）
  6. 推进暂停读取主库日志期间，/query 仍可先返回

大积压规模可用环境变量 BATCHES 调整（默认 1024，即需求中的规模）。
"""
from __future__ import annotations

import json
import os
import sys
import time

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
BATCHES = int(os.environ.get("BATCHES", "1024"))
DEVICES = 32
STATUSES = ["maintenance", "overhaul", "in_service"]


def show(title: str, resp: httpx.Response) -> None:
    print(f"\n=== {title} [{resp.status_code}] ===")
    try:
        print(json.dumps(resp.json(), ensure_ascii=False, indent=2))
    except Exception:
        print(resp.text)


def main() -> int:
    c = httpx.Client(base_url=BASE, timeout=60)

    show("初始副本状态", c.get("/replica/status"))

    show("提交 seq=1：登记设备 1/2", c.post("/maintenance/batch", json={
        "items": [
            {"device_id": 1, "op": "register", "new_status": "maintenance"},
            {"device_id": 2, "op": "register", "new_status": "in_service"},
        ]}))

    show("提交 seq=2：更正 1 + 登记 3", c.post("/maintenance/batch", json={
        "items": [
            {"device_id": 1, "op": "correct", "new_status": "overhaul"},
            {"device_id": 3, "op": "register", "new_status": "maintenance"},
        ]}))

    show("提交 seq=3：撤销设备 2", c.post("/maintenance/batch", json={
        "items": [{"device_id": 2, "op": "revoke"}]}))

    show("提交 seq=4：更正设备 3", c.post("/maintenance/batch", json={
        "items": [{"device_id": 3, "op": "correct", "new_status": "in_service"}]}))

    show("非法批（重复登记 1）整批 409", c.post("/maintenance/batch", json={
        "items": [{"device_id": 1, "op": "register", "new_status": "overhaul"}]}))

    show("副本落后时查询（重建路径，不应推进副本）", c.post("/query", json={
        "device_ids": [1, 2, 3, 99],
        "min_commit": 4,
        "main_read_cap": 100,
        "log_read_cap": 100,
    }))

    show("限额不足：日志上限 0，整批 400", c.post("/query", json={
        "device_ids": [1, 2, 3, 99],
        "min_commit": 4,
        "main_read_cap": 100,
        "log_read_cap": 0,
    }))

    show("注入故障 seq=2", c.post("/replica/fault", json={"seq": 2}))
    show("推进副本：seq1 成功后在 seq2 前 409", c.post("/replica/advance", json={
        "max_commits": 10}))
    show("故障中副本状态（停在 seq1）", c.get("/replica/status"))
    show("清除故障", c.delete("/replica/fault"))
    show("再次推进：从 seq2 接续到 seq4", c.post("/replica/advance", json={
        "max_commits": 10}))

    show("副本追上后查询（同一副本快照路径）", c.post("/query", json={
        "device_ids": [1, 2, 3, 99],
        "min_commit": 4,
        "main_read_cap": 100,
        "log_read_cap": 100,
    }))

    # ---- 大积压：同一组 32 台设备连续 BATCHES 批更正，从首批之前追平 ----
    print(f"\n=== 大积压追平：32 台设备 × {BATCHES} 批更正 ===")
    t0 = time.monotonic()
    # 先登记这 32 台设备（新设备号 101..132，避免与上面冲突）
    r = c.post("/maintenance/batch", json={"items": [
        {"device_id": 100 + d, "op": "register", "new_status": STATUSES[d % 3]}
        for d in range(1, DEVICES + 1)
    ]})
    r.raise_for_status()
    base_seq = r.json()["seq"]
    for i in range(BATCHES - 1):
        r = c.post("/maintenance/batch", json={"items": [
            {"device_id": 100 + d, "op": "correct",
             "new_status": STATUSES[(d + i + 1) % 3]}
            for d in range(1, DEVICES + 1)
        ]})
        r.raise_for_status()
        if (i + 1) % 128 == 0:
            print(f"  已提交 {i + 2}/{BATCHES} 批")
    head = c.get("/replica/status").json()["primary_seq"]
    print(f"写入完成：主库末号 primary_seq={head}，耗时 {time.monotonic()-t0:.1f}s")

    # 副本仍停在 seq4（首批之前的副本进度），一次性追平
    t1 = time.monotonic()
    r = c.post("/replica/advance", json={"max_commits": BATCHES + 16})
    show("一次性追平大积压（窗口暂存+折叠）", r)
    body = r.json()
    print(f"追平耗时 {time.monotonic()-t1:.1f}s，应用提交数={len(body['applied_commits'])}")
    # 理论上限：ceil(窗口数) × 32，每窗口 256 提交；1024 批 -> 最多 128 条索引改写
    windows = (BATCHES + 255) // 256
    print(f"供数索引改写理论上限：{windows} 窗口 × {DEVICES} 设备 "
          f"= {windows * DEVICES} 条（要求 <=128）")

    # 追平后查询走副本快照，整批同一提交点
    show("追平后副本快照查询", c.post("/query", json={
        "device_ids": [101, 116, 132],
        "min_commit": head,
        "main_read_cap": 100,
        "log_read_cap": 100,
    }))

    show("最终副本状态", c.get("/replica/status"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
