# -*- coding: utf-8 -*-
"""workflow_watch 離線測試（2026-12-22 健康報告【GitHub 模塊】）。不連網。"""
import datetime as dt
import os
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import workflow_watch as W   # noqa: E402

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass
FAILS = []


def check(name, ok, info=""):
    print(("✅ " if ok else "❌ ") + name + ("" if ok else "  ← %s" % (info,)))
    if not ok:
        FAILS.append(name)


NOW = dt.datetime(2026, 12, 22, 20, 0, tzinfo=dt.timezone.utc)


def run(h_ago, concl, status="completed"):
    t = (NOW - dt.timedelta(hours=h_ago)).isoformat().replace("+00:00", "Z")
    return {"status": status, "conclusion": concl, "created_at": t, "updated_at": t}


wf = lambda p, st="active": {"name": p, "path": ".github/workflows/" + p, "state": st}

# cron → 間隔
check("每天＝36", W.cron_interval_hours("0 13 * * *") == 36)
check("週二～六＝100", W.cron_interval_hours("0 11 * * 2-6") == 100)
check("每週＝204", W.cron_interval_hours("0 8 * * 6") == 204)
check("每月＝768", W.cron_interval_hours("0 8 1 * *") == 768)
check("看不懂＝None", W.cron_interval_hours("bad") is None)
yml = 'on:\n  schedule:\n    - cron: "0 11 * * 2-6"   # 夏令\n    - cron: "37 0 * * *"\n'
check("抓兩行 cron", W.cron_lines(yml) == ["0 11 * * 2-6", "37 0 * * *"])
check("多行取最短", W.expected_hours(".github/workflows/x.yml", yml) == 36)
check("外部觸發用 EXTERNAL", W.expected_hours(".github/workflows/td_ready_gate.yml", "") == 100)
check("沒排程＝None", W.expected_hours(".github/workflows/x.yml", "on: workflow_dispatch") is None)

# 1 最近一次失敗
p = W.check_workflow(wf("a.yml"), [run(2, "failure"), run(26, "success")], 36, NOW)
check("最近一次失敗", len(p) == 1 and "最近一次失敗" in p[0], p)
check("失敗後又成功＝正常", W.check_workflow(wf("a.yml"), [run(1, "success"), run(2, "failure")], 36, NOW) == [])
check("cancelled 不算錯", W.check_workflow(wf("a.yml"), [run(1, "cancelled"), run(20, "success")], 80, NOW) == [])
check("手動工具 8 天前失敗不報", W.check_workflow(wf("m.yml"), [run(24 * 8, "failure")], None, NOW) == [])
check("手動工具昨天失敗要報", len(W.check_workflow(wf("m.yml"), [run(24, "failure")], None, NOW)) == 1)
check("跑到一半不算", W.check_workflow(wf("a.yml"), [run(0, None, "in_progress"), run(10, "success")], 36, NOW) == [])

# 2 該跑沒跑（上市事件 12-13～12-21 情境：十天都失敗）
ten = [run(24 * d, "failure") for d in range(1, 11)]
p = W.check_workflow(wf("listing_events.yml"), ten, 80, NOW)
check("十天都失敗＝失敗＋都沒成功", len(p) == 2 and "都沒成功" in p[1], p)
p = W.check_workflow(wf("a.yml"), [run(50, "success")], 36, NOW)
check("50 小時沒成功（應 36）", len(p) == 1 and "50 小時" in p[0], p)
check("週一早上看週五的＝80 內不報", W.check_workflow(wf("a.yml"), [run(70, "success")], 80, NOW) == [])
check("沒任何紀錄", "沒有任何執行紀錄" in W.check_workflow(wf("a.yml"), [], 36, NOW)[0])
check("沒排程不看間隔", W.check_workflow(wf("m.yml"), [run(24 * 60, "success")], None, NOW) == [])

check("週六 11:00 UTC 到週一 20:00 UTC（81h）不報", W.check_workflow(wf("listing_events.yml"), [run(81, "success")], 100, NOW) == [])

# 3 被停用
check("GitHub 自動停用", "GitHub 自動停用" in W.check_workflow(wf("a.yml", "disabled_inactivity"), [], 36, NOW)[0])
check("手動停用也報", len(W.check_workflow(wf("a.yml", "disabled_manually"), [run(1, "success")], None, NOW)) == 1)
check("退役名單不報", W.check_workflow(wf("bc_backtest_daily.yml", "disabled_manually"), [], None, NOW) == [])

# 4 倉庫太久沒提交
iso = lambda d: (NOW - dt.timedelta(days=d)).isoformat()
check("公開 46 天要提醒", W.repo_line("o/BC", {"private": False, "last_commit": iso(46)}, NOW) is not None)
check("公開 10 天不提醒", W.repo_line("o/BC", {"private": False, "last_commit": iso(10)}, NOW) is None)
check("私有不管", W.repo_line("o/BC.p", {"private": True, "last_commit": iso(90)}, NOW) is None)

# 讀不到檔 → 從 schedule 紀錄推間隔
def sch(hs): return [dict(run(h, "success"), event="schedule") for h in hs]
check("每天 8 筆（七個星期幾）＝36", W.infer_hours(sch([24 * d for d in range(8)])) == 36)
wk = [h for h in (24 * d for d in range(15)) if (NOW - dt.timedelta(hours=h)).weekday() in (1, 2, 3, 4, 5)]
check("週二～六＝100", W.infer_hours(sch(wk)) == 100, W.infer_hours(sch(wk)))
check("才 4 天＝保守 100", W.infer_hours(sch([0, 24, 48, 72])) == 100)
check("一天兩次＝36", W.infer_hours(sch([12 * i for i in range(16)])) == 36)
check("每週＝204", W.infer_hours(sch([168 * i for i in range(4)])) == 204)
check("最近一筆 60 天前＝排程已拿掉＝None", W.infer_hours(sch([24 * (60 + d) for d in range(8)]), NOW) is None)
check("最近一筆 2 天前＝照推", W.infer_hours(sch([24 * (2 + d) for d in range(8)]), NOW) == 36)
check("少於 3 筆＝None", W.infer_hours(sch([0, 24])) is None)
check("只有手動紀錄＝None", W.infer_hours([dict(run(h, "success"), event="workflow_dispatch") for h in range(0, 100, 24)]) is None)

# 彙整
l, a = W.build_section([("o/BC", "A", []), ("o/BC.p", "B", [])], [], [])
check("全正常一行", l == ["🟢 2 個模塊，全部正常"] and a is False, l)
l, a = W.build_section([("o/BC", "A", ["最近一次失敗"]), ("o/BC", "B", [])], [], [])
check("有錯只列錯的＋其餘", a and l[0].startswith("🔴 A（BC）") and l[-1] == "其餘 1 個正常", l)
l, a = W.build_section([("o/BC", "A", [])], [], ["讀不到 BC.p 的模塊清單（HTTP 403）"])
check("讀不到也拉警報", a and any("讀不到" in x for x in l), l)

print("workflow_watch 離線測試 %d 項失敗" % len(FAILS) if FAILS else "workflow_watch 離線測試全部通過")
sys.exit(1 if FAILS else 0)
