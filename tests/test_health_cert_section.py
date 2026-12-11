# -*- coding: utf-8 -*-
"""actions_minutes_watch.cert_section 離線測試（2026-12-11 健康報告加數據認證段）。不連網、不連 Mongo。"""
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import actions_minutes_watch as A

N = 0


def ok(c, m):
    global N
    if not c:
        print("❌", m)
        sys.exit(1)
    N += 1


class FM:
    def __init__(self, items, jobs, tasks, state):
        self.d = {("CommData", "FetchItems"): items, ("CommData", "FetchJobs"): jobs,
                  ("CommData", "PolygonTasks"): tasks}
        self.state = state

    def find(self, db, col, q=None, proj=None):
        rows = self.d[(db, col)]
        if col == "FetchJobs":
            rows = [r for r in rows if r.get("status") == "running" and not r.get("internal")]
        return iter(rows)

    def find_one(self, db, col, q=None, proj=None):
        return self.state


NOW = dt.datetime(2026, 12, 11, 14, 2, tzinfo=dt.timezone.utc)   # 美東 09:02


def run(name, h_ago, concl="success"):
    return {"name": name, "conclusion": concl, "created_at": (NOW - dt.timedelta(hours=h_ago)).isoformat()}


items = ([{"job": "datacenter-cert_repair", "status": "pending"}] * 3 + [{"job": "datacenter-cert_repair", "status": "ok"}] * 5
         + [{"job": "local-fetch_request-mpq_daily_e114", "status": "pending"}] * 7
         + [{"job": "local-fetch_request-old", "status": "pending"}] * 2)
jobs = [{"_id": "local-fetch_request-mpq_daily_e114", "status": "running"},
        {"_id": "local-fetch_request-old", "status": "cancelled"},
        {"_id": "datacenter-cert_repair", "status": "running", "internal": True}]
good = [run("Daily Cert (每日上傳認證)", 9), run("Repair Fetch (補抓站)", 23), run("Polygon Worker (x)", 11)]

A.M = FM(items, jobs, [{"status": "done"}] * 4, {"last_stats": {"done": 49, "commits": 1}})
lines, alarm = A.cert_section(None, runs=good, now=NOW)
txt = "\n".join(lines)
ok(not alarm, ("全部正常不亮紅", lines))
ok("評理：待抓 3 項、已抓等評理 5 項" in txt, txt)
ok("mpq_daily_e114：剩 7 筆" in txt and "old" not in txt and "cert_repair：" not in txt, "只列進行中的外部需求")
ok("合併提交 1 次" in txt and "每日認證：最近一次 12-11 00:02 ET success" in txt, txt)

lines, alarm = A.cert_section(None, runs=[run("Daily Cert (每日上傳認證)", 30)] + good[1:], now=NOW)
ok(alarm and any("已 30 小時沒跑" in x for x in lines), "超過 26 小時沒跑亮紅")
lines, alarm = A.cert_section(None, runs=good[:2], now=NOW)
ok(alarm and any("Polygon 工人：近 2 天沒有執行紀錄" in x for x in lines), "沒紀錄亮紅")
lines, alarm = A.cert_section(None, runs=good + [run("Polygon Worker (x)", 19, "failure")], now=NOW)
ok(alarm and any(x.startswith("⚠️ Polygon 工人") and "失敗 1 次" in x for x in lines), ("近 24 小時失敗亮紅", lines))
lines, alarm = A.cert_section(None, runs=[run("Repair Fetch (補抓站)", 2, "failure")] + good, now=NOW)
ok(alarm and any(x.startswith("🔴 補抓站") for x in lines), "最近一次失敗亮紅")
A.M = FM(items, jobs, [{"status": "failed"}], {"last_stats": {"done": 3, "flush_failed": 2}})
lines, alarm = A.cert_section(None, runs=good, now=NOW)
ok(alarm and any(x.startswith("🔴 Polygon 待辦") and "提交失敗 2 件" in x and "失敗 1" in x for x in lines), lines)
print("health cert_section 離線測試 %d 項通過" % N)
