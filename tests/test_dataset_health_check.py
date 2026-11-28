# -*- coding: utf-8 -*-
"""dataset_health_check.py 離線測試（假 Polygon、假 Mongo；不連網）。用法：python tests/test_dataset_health_check.py"""
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dataset_health_check as H      # noqa: E402

PASS, FAIL = [], []


def check(name, ok, info=""):
    (PASS if ok else FAIL).append(name)
    print(("✅ " if ok else "❌ ") + name + ("" if ok else "  ← %s" % (info,)))


class FakeM:
    def __init__(self, full_set, closes):
        self.full_set, self.closes = full_set, closes   # closes：代號 → {日期: 收盤}

    def find_one(self, db, col, q, proj=None):
        if col == "Configs":
            return {"full_set": self.full_set}
        bars = [{"t": d + "T00:00:00", "c": c} for d, c in self.closes.get(q["ticker"], {}).items()]
        return {"bars": bars} if bars else None


def fake_fetch(table, fail=()):
    calls = []

    def f(day):
        calls.append(day)
        if day in fail:
            return None
        return table.get(day, {})       # 不在表內＝休市（空）
    f.calls = calls
    return f


TODAY = dt.date(2026, 11, 28)   # 週六
quiet = lambda *a, **k: None     # noqa: E731

# ── frozen_periods ──
doc = {"periods": {"d": {"status": "frozen", "frozen_since": "2026-10-18"}, "d_raw": {"file": "d_raw.csv"}}}
check("frozen_periods 只挑 status=frozen", H.frozen_periods(doc) == {"d": "2026-10-18"})
check("frozen_periods 空地圖＝空", H.frozen_periods(None) == {})

# ── recent_weekdays ──
check("週六往回 5 個平日＝11-27～11-23", H.recent_weekdays(TODAY, 5) == ["2026-11-27", "2026-11-26", "2026-11-25", "2026-11-24", "2026-11-23"])

# ── compare_day ──
n, df, mt, mp = H.compare_day("d", {"A": 10.0, "B": 20.0, "C": None, "D": 5.0}, {"A": 10.05, "B": 25.0, "C": 3.0}, 0.01)
check("compare_day：A 差 0.5% 不算、B 差 20% 算", df == [("B", 20.0)] and n == 2, (n, df))
check("compare_day：Mongo 缺 C（Polygon 有）", mt == ["C"], mt)
check("compare_day：Polygon 查無 D", mp == ["D"], mp)

# ── run_crosscheck：跳過休市日（11-26 感恩節），湊滿 5 個交易日 ──
days = ["2026-11-27", "2026-11-25", "2026-11-24", "2026-11-23", "2026-11-20"]
pg = {d: {"AAA": 10.0, "BBB": 50.0} for d in days}
H.M = FakeM(["AAA", "BBB"], {"AAA": {d: 10.0 for d in days}, "BBB": {d: 50.0 for d in days}})
f = fake_fetch(pg)
w = H.run_crosscheck(0.01, fetch=f, today=TODAY, log=quiet)
check("全部吻合＝無告警", w == [], w)
check("休市日跳過、剛好查到 5 個交易日就停", f.calls == ["2026-11-27", "2026-11-26", "2026-11-25", "2026-11-24", "2026-11-23", "2026-11-20"], f.calls)

# ── 差價、缺日各合成一條 ──
closes = {"AAA": {d: 10.0 for d in days}, "BBB": {d: 50.0 for d in days if d != "2026-11-24"}}
closes["AAA"]["2026-11-27"] = 30.0          # 一拆三沒同步那種
H.M = FakeM(["AAA", "BBB"], closes)
w = H.run_crosscheck(0.01, fetch=fake_fetch(pg), today=TODAY, log=quiet)
check("差價一條、缺日一條", len(w) == 2, w)
check("差價告警列出代號與日期", any("AAA@2026-11-27" in x and "差 200.00%" in x for x in w), w)
check("缺日告警列出代號與日期", any("BBB@2026-11-24" in x and "缺" in x for x in w), w)

# ── Polygon 查詢失敗：一條告警、不硬比 ──
H.M = FakeM(["AAA"], {"AAA": {"2026-11-27": 10.0}})
w = H.run_crosscheck(0.01, fetch=fake_fetch(pg, fail=("2026-11-27",)), today=TODAY, log=quiet)
check("Polygon 失敗＝一條「查詢失敗」告警", len(w) == 1 and "查詢失敗" in w[0], w)

# ── 告警例子最多列 SHOW 筆 ──
s = H._show(["x%d" % i for i in range(15)])
check("例子最多 %d 筆加省略號" % H.SHOW, s.count("、") == H.SHOW - 1 and s.endswith("…"), s)

print("\n%d 通過，%d 失敗" % (len(PASS), len(FAIL)))
sys.exit(1 if FAIL else 0)
