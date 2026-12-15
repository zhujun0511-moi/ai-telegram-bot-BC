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
# ── 2026-12-12 數量摘要（System_State daily_cert／repair_arbiter）──
import daily_cert as DCm      # noqa: E402
import repair_arbiter as RAm  # noqa: E402
man = {"minutes": 3.2, "counts": {"1day": {"ok": 500}}, "categories": {"c2": 7, "c1": 3}, "polygon_ref_rows": 12,
       "repair": {"added": 10, "closed": 4, "open": 840, "total": 1300, "verdicts_applied": 6, "verdicts_closed": 4}}
dcd = DCm.cert_state("ok", "2026-12-11", "2026-12-12T00:09:00-05:00", man)
ok(dcd["last_status"] == "ok" and dcd["last_ok"]["polygon_ref_rows"] == 12 and dcd["last_ok"]["repair"]["open"] == 840, dcd)
ny = DCm.cert_state("not_yet", "2026-12-11", "2026-12-12T03:07:00-05:00")
ok("last_ok" not in ny and ny["last_status"] == "not_yet", "not_yet 不覆寫 last_ok（$set 只動有的欄）")
ra = RAm.arbiter_state("2026-12-12T10:20:00-05:00",
                       {"candidates": 18, "items": 13, "credits": 13, "waiting": 0, "pg_tasks": 8, "pg_ref": 0, "snap": 1},
                       {"judged": 354, "outcomes": {"td_confirms_yahoo": 274, "yahoo_wrong": 64}, "waiting": 13, "deleted": 161})
ok("snap" not in ra["prepare"] and ra["judge"]["judged"] == 354, ra)
L, al = A.cert_state_lines(dict(ny, last_ok=dcd["last_ok"]), ra)
t = "\n".join(L)
ok(not al and "⚠️ 每日認證：2026-12-11 的表本地尚未交" in t and "最後成功 2026-12-11" in t, t)
ok("待修清單：未結 840／累計 1300（當晚新增 10、關閉 4、套用評理 6）" in t and "Polygon 偏差參考 12 列" in t, t)
ok("評理 12-12 10:20：排 13 項" in t and "Polygon 工作 8 件、改用認證參考 0 天次" in t and "td_confirms_yahoo 274" in t, t)
L, al = A.cert_state_lines(None, RAm.arbiter_state("x", {"error": "KeyError"}, {}))
ok(al and any(x.startswith("🔴 評理出錯：挑單 KeyError") for x in L) and "還沒有紀錄" in L[0], L)
L, al = A.cert_state_lines(dict(dcd, target="2026-12-12", target_uploaded=False, backlog=3, relay_date="2026-12-13", relays=2), None)
t = "\n".join(L)
ok("⚠️ 每日認證：2026-12-12 的表本地尚未交" in t and "還有 3 天待認證（接力中，2026-12-13 第 2 棒）" in t and not al, t)
L, al = A.cert_state_lines(dict(dcd, target="2026-12-12", target_uploaded=None, backlog=0), None)
ok(not any("尚未交" in x or "待認證" in x for x in L), "週末目標日、沒有積壓：不顯示")
# 2026-12-13 Polygon 三級排隊一行
ok(A.queue_line({}) == (None, False) and A.queue_line({"done": 1}) == (None, False), "舊工人沒寫 queue → 不顯示")
t, al = A.queue_line({"queue": {"l0": 0, "l1": 2, "l2": 5, "l1_overdue": 0, "l2_oldest_days": 3}})
ok(t == "Polygon 排隊：L0 立刻 0｜L1 當天 2｜L2 有空 5（最久等 3 天）" and not al, t)
t, al = A.queue_line({"queue": {"l0": 1, "l1": 4, "l2": 0, "l1_overdue": 2, "l2_oldest_days": 0}})
ok(t.startswith("🔴 ") and t.endswith("L1 過了截止時間未做 2 件") and "最久" not in t and al, t)

# 2026-12-14 Polygon 時間戳格式
pfb = {"date": "2026-12-11", "ok": False, "daily": {"rows": 12000, "unknown": 12000, "wrong_date": 0}, "weekly": {"bars": 4, "unknown": 0}}
L, al = A.cert_state_lines({"pg_format": pfb}, None)
ok(al and any(x.startswith("🔴 Polygon 時間戳格式異常（2026-12-11）") and "不認得 12000" in x for x in L), L)
L, al = A.cert_state_lines({"pg_format": dict(pfb, ok=True, daily={"rows": 1, "unknown": 0, "wrong_date": 0})}, None)
ok(not al and not any("Polygon 時間戳" in x for x in L), ("正常不出行", L))
L, al = A.cert_state_lines({"pg_format": {"date": "2026-12-11", "ok": True, "daily": {"rows": 1}, "weekly": {"error": "取不到"}}}, None)
ok(not al and any(x.startswith("⚠️ Polygon 時間戳格式") for x in L), ("週線取不到只警示", L))
print("health cert_section 離線測試 %d 項通過" % N)
