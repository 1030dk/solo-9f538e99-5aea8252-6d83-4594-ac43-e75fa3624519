"""HTTP 层：日志缺口 409、推进暂停期间 /query 不等待不阻塞、暂存数据不参与查询。"""
from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app import replay


@pytest.fixture()
def client(app_state):
    with TestClient(app) as c:
        yield c


def _seed_corrections(client, batches: int, devices: int = 32) -> None:
    client.post(
        "/maintenance/batch",
        json={"items": [
            {"device_id": d, "op": "register", "new_status": "maintenance"}
            for d in range(1, devices + 1)
        ]},
    )
    for _ in range(batches - 1):
        client.post(
            "/maintenance/batch",
            json={"items": [
                {"device_id": d, "op": "correct", "new_status": "overhaul"}
                for d in range(1, devices + 1)
            ]},
        )


def test_log_gap_returns_409_and_keeps_progress(client, app_state):
    _seed_corrections(client, batches=300)
    app_state.primary.execute("DELETE FROM change_log WHERE seq = 100")
    app_state.primary.commit()

    r = client.post("/replica/advance", json={"max_commits": 300})
    assert r.status_code == 409
    assert "日志缺口" in r.json()["detail"] and "100" in r.json()["detail"]
    assert client.get("/replica/status").json()["replica_seq"] == 0


def test_query_returns_while_advance_paused(client, app_state):
    _seed_corrections(client, batches=256)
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
    try:
        assert paused.wait(2)
        # 推进暂停在暂存后、折叠前：/query 立即返回，走主库重建，不推进副本
        r = client.post(
            "/query",
            json={
                "device_ids": [1, 2, 3],
                "min_commit": 1,
                "main_read_cap": 10000,
                "log_read_cap": 10000,
            },
        )
        assert r.status_code == 200
        body = r.json()
        assert body["served_from"] == "primary_reconstructed"
        assert body["replica_current_seq"] == 0
        assert client.get("/replica/status").json()["replica_seq"] == 0
    finally:
        gate.set()
        t.join()

    # 折叠生效后：同批查询改走副本快照，整批读同一提交点
    r = client.post(
        "/query",
        json={
            "device_ids": [1, 2, 3],
            "min_commit": 256,
            "main_read_cap": 10000,
            "log_read_cap": 10000,
        },
    )
    body = r.json()
    assert r.status_code == 200
    assert body["served_from"] == "replica_snapshot"
    assert body["used_seq"] == 256
    assert all(row["status"] == "overhaul" for row in body["results"])


def test_advance_reports_applied_receipts_and_catches_up(client):
    _seed_corrections(client, batches=1024)
    r = client.post("/replica/advance", json={"max_commits": 1024})
    assert r.status_code == 200
    body = r.json()
    assert body["replica_seq_before"] == 0
    assert body["replica_seq_after"] == 1024
    assert body["applied_commits"][0] == 1
    assert body["applied_commits"][-1] == 1024
    assert len(body["applied_commits"]) == 1024
    status = client.get("/replica/status").json()
    assert status["replica_seq"] == 1024 and status["pending_commits"] == []
