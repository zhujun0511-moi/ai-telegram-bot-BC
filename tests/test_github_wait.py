# -*- coding: utf-8 -*-
"""courier.github.wait_run 離線測試（2026-12-07 polygon-key 同組排隊：時限從 job 真正開始才計時）。不連網。"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from courier import github as G

N = 0


def ok(c, m):
    global N
    assert c, m
    N += 1


class Resp:
    def __init__(self, j):
        self.j = j

    def json(self):
        return self.j


def make(start_at, end_at, concl="success"):
    """模擬：start_at 分鐘後 job 開始、end_at 分鐘後 run 完成（None＝永不）。"""
    clock = {"t": 0.0}

    def get(url, headers=None, timeout=None):
        m = clock["t"] / 60
        if url.endswith("/jobs"):
            st = "in_progress" if (start_at is not None and m >= start_at) else "queued"
            return Resp({"jobs": [{"status": st, "started_at": "x" if st == "in_progress" else None}]})
        if end_at is not None and m >= end_at:
            return Resp({"status": "completed", "conclusion": concl})
        return Resp({"status": "in_progress"})

    def sleep(s):
        clock["t"] += s

    return get, (lambda: clock["t"]), sleep


G.chain_token = lambda alias: "t"
logs = []
for start, end, q, lim, want, msg in [
    (0, 10, 0, 30, "success", "不排隊、時限內完成"),
    (50, 70, 60, 30, "success", "排隊 50 分＋跑 20 分：時限只算執行，成功"),
    (50, 70, 0, 30, "chain_timeout", "queue_limit=0（舊行為）：排隊超過時限就逾時"),
    (100, None, 60, 30, "chain_timeout", "排隊超過 60＋30 分還沒開始 → 逾時"),
    (5, None, 60, 30, "chain_timeout", "開始後跑超過時限 → 逾時"),
]:
    get, now, sleep = make(start, end)
    G.requests.get = get
    r = G.wait_run("o/r", 1, "BC", lim, 30, logs.append, queue_limit_min=q, now=now, sleep=sleep)
    ok(r == want, "%s：得到 %s" % (msg, r))
print("wait_run 離線測試 %d 項通過" % N)
