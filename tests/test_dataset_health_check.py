# -*- coding: utf-8 -*-
"""dataset_health_check.py 離線測試（假 dataset、假 Mongo；不連網）。用法：python tests/test_dataset_health_check.py"""
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import dataset_health_check as H      # noqa: E402

PASS, FAIL = [], []


def check(name, ok, info=""):
    (PASS if ok else FAIL).append(name)
    print(("✅ " if ok else "❌ ") + name + ("" if ok else "  ← %s" % (info,)))


class FakeDS:
    def __init__(self, rows):
        self.rows = rows            # 代號 → 最後一列文字（None＝缺檔）
        self.reads = 0

    def last_csv_row(self, path):
        self.reads += 1
        return self.rows.get(path.split("/")[2])


class FakeM:
    def __init__(self, full_set, closes):
        self.full_set, self.closes = full_set, closes   # closes：代號 → {日期: 收盤}

    def find_one(self, db, col, q, proj=None):
        if col == "Configs":
            return {"full_set": self.full_set}
        bars = [{"t": d, "c": c} for d, c in self.closes.get(q["ticker"], {}).items()]
        return {"bars": bars} if bars else None


TODAY = dt.date(2026, 11, 28)   # 週六

# ── frozen_periods ──
doc = {"periods": {"d": {"file": "d.csv", "status": "frozen", "frozen_since": "2026-10-18"},
                   "w": {"status": "frozen", "frozen_since": "2026-10-18"}, "d_raw": {"file": "d_raw.csv"}}}
check("frozen_periods 只挑 status=frozen", H.frozen_periods(doc) == {"d": "2026-10-18", "w": "2026-10-18"})
check("frozen_periods 空地圖＝空", H.frozen_periods(None) == {} and H.frozen_periods({}) == {})

# ── weekdays_behind ──
check("週五資料、週六檢查＝落後 0 個平日", H.weekdays_behind("2026-11-27", TODAY) == 0)
check("週一資料、週六檢查＝落後 4", H.weekdays_behind("2026-11-23", TODAY) == 4)
check("10-16 資料＝落後 30", H.weekdays_behind("2026-10-16", TODAY) == 30)
check("日期格式錯＝None", H.weekdays_behind("abc", TODAY) is None)

# ── d 凍結：整段略過，不讀檔、不告警 ──
ds = FakeDS({"ITA": "2026-10-16,1,1,1,209.07,1"})
H.M = FakeM(["ITA"], {"ITA": {"2026-10-16": 69.69}})
w = H.run_crosscheck(ds, True, 40, 0.01, frozen={"d": "2026-10-18"}, today=TODAY)
check("d 凍結：不告警", w == [], w)
check("d 凍結：一個檔都不讀", ds.reads == 0, ds.reads)

# ── 沒凍結、停更：合成一條停更告警，不比價 ──
rows = {"AAA": "2026-10-16,1,1,1,209.07,1", "BBB": "2026-10-16,1,1,1,50,1", "CCC": "2026-11-27,1,1,1,10,1"}
ds = FakeDS(rows)
H.M = FakeM(["AAA", "BBB", "CCC"], {"AAA": {"2026-10-16": 69.69}, "BBB": {"2026-10-16": 50},
                                    "CCC": {"2026-11-27": 10.0}})
w = H.run_crosscheck(ds, True, 40, 0.01, frozen={}, today=TODAY)
check("停更：只出一條告警", len(w) == 1, w)
check("停更：告警寫支數與例子", w and "2／3 支" in w[0] and "AAA@2026-10-16" in w[0], w)
check("停更的那支不出比價告警", not any("差" in x for x in w), w)

# ── 沒凍結、新鮮：照舊比價 ──
ds = FakeDS({"CCC": "2026-11-27,1,1,1,12,1", "DDD": "2026-11-27,1,1,1,20,1"})
H.M = FakeM(["CCC", "DDD"], {"CCC": {"2026-11-27": 10.0}, "DDD": {"2026-11-27": 20.0}})
w = H.run_crosscheck(ds, True, 40, 0.01, frozen={}, today=TODAY)
check("新鮮資料差 20%：照舊告警", len(w) == 1 and "CCC" in w[0] and "20.00%" in w[0], w)

# ── 停更告警最多列 STALE_SHOW 支 ──
many = [("T%02d" % i, "2026-10-01") for i in range(15)]
s = H.stale_warning(many, 20)
check("停更例子最多列 %d 支並加省略號" % H.STALE_SHOW, s.count("@") == H.STALE_SHOW and s.endswith("請查寫入方") and "…" in s, s)
check("沒停更＝None", H.stale_warning([], 5) is None)

print("\n%d 通過，%d 失敗" % (len(PASS), len(FAIL)))
sys.exit(1 if FAIL else 0)
