# -*- coding: utf-8 -*-
"""daily_cert 離線測試（不連網）。python tests/test_daily_cert.py"""
import datetime as dt
import hashlib
import io
import json
import os
import random
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import pandas as pd
import daily_cert as C
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
N = 0


def ok(cond, msg):
    global N
    assert cond, msg
    N += 1


def bar(o, h, l, c, v=100):
    return {"open": o, "high": h, "low": l, "close": c, "volume": v}


# ── 純函數 ──
ok(C.px_eq(10.0, 10.009) and not C.px_eq(10.0, 10.02), "px_eq 相對 0.1%")
ok(C.px_eq(0.50, 0.504) and not C.px_eq(0.50, 0.51), "px_eq 絕對 0.005")
ok(C.daily_eq(bar(1, 2, 1, 2, 1000), bar(1, 2, 1, 2, 1040)) and not C.daily_eq(bar(1, 2, 1, 2, 1000), bar(1, 2, 1, 2, 1100)),
   "daily_eq 量 ±5%")
ok(C.hour_key("09:30") == "09:30" and C.hour_key("10:15") == "09:30" and C.hour_key("10:30") == "10:30"
   and C.hour_key("15:45") == "15:30", "hour_key 09:30 網格")
ok(C.pg_ticker("BRK-B") == "BRK.B" and C.pg_ticker("AAPL") == "AAPL", "pg_ticker")
ok(C.hhmm(pd.Timestamp("2026-12-04 09:45")) == "09:45" and
   C.hhmm(pd.Timestamp("2026-12-04 14:45", tz="UTC")) == "09:45", "hhmm 帶不帶時區")
sc = C.self_check(bar(10, 11, 9, 10, 2600), [bar(10, 11.5, 9.5, 10, 100)] * 26)
ok(sc["hl"] > 0.04 and sc["vol"] == 0, "self_check 高超出、量比 1.0 正常")
sc = C.self_check(bar(10, 11, 9, 10, 1000), [bar(10, 10.5, 9.5, 10, 100)] * 26)
ok(sc["hl"] == 0 and abs(sc["vol"] - 1.6) < 1e-9, "self_check 灌量 2.6 → 分數 1.6")
sc = C.self_check(bar(10, 11, 9, 10, 1000), [bar(10, 10.5, 9.5, 10, 1)] * 5)
ok(sc["vol"] == 0 and sc["vr"] is None, "缺根不比量")
s = [dict(symbol="A", in_list=False, daily_bad=False, hl=0, vol=2, dollar=9e9),
     dict(symbol="B", in_list=True, daily_bad=False, hl=0, vol=0.1, dollar=1),
     dict(symbol="C", in_list=False, daily_bad=True, hl=0, vol=0, dollar=1),
     dict(symbol="D", in_list=False, daily_bad=False, hl=0, vol=2, dollar=1e3)]
ok([x["symbol"] for x in sorted(s, key=C.rank_key)] == ["B", "C", "A", "D"], "排序：清單內→價格問題→量→成交額")
ms = lambda k: int(dt.datetime.fromisoformat("2026-12-04 " + k).replace(tzinfo=ET).timestamp() * 1000)
rb = C.regular_bars([{"t": ms("09:15"), "o": 1, "h": 1, "l": 1, "c": 1, "v": 1},
                     {"t": ms("09:30"), "o": 1, "h": 1, "l": 1, "c": 1, "v": 1},
                     {"t": ms("16:00"), "o": 1, "h": 1, "l": 1, "c": 1, "v": 1}], "2026-12-04")
ok(list(rb) == ["09:30"], "regular_bars 只留正規時段")
ok(list(C.td_bars([{"datetime": "2026-12-04 09:45:00", "open": "1"}], "2026-12-04")) == ["09:45"], "td_bars")
h = C.to_hours({"09:30": bar(1, 2, 1, 1.5, 10), "09:45": bar(1.5, 3, 0.5, 2, 20), "10:30": bar(2, 2, 2, 2, 5)})
ok(h["09:30"]["high"] == 3 and h["09:30"]["low"] == 0.5 and h["09:30"]["close"] == 2 and h["09:30"]["volume"] == 30
   and "10:30" in h, "to_hours")
y, p, t = bar(10, 11, 9, 10.5, 1000), bar(10, 11, 9, 10.8, 1000), bar(10, 11, 9, 10.8, 1010)
ok(C.judge_daily(y, y, None)[0] == "certified", "日線兩家一致")
# 2026-12-08 Jun「改成只给判定」：Polygon＋TD 一致、與 Yahoo 不同 → 剔除，不給數值
jd = C.judge_daily(y, p, t)
ok(jd == ("rejected", C.REJ_BASIS), "日線 Polygon＋TD 一致 → 剔除、只回判定不回數值")
ok(C.judge_daily(y, p, y)[:2] == ("certified", "yahoo+td"), "日線 TD 站本地")
ok(C.judge_daily(y, p, None)[0] == "investigating", "日線只有 Polygon 不同 → 只判定查證中")
ok(C.judge_daily(y, p, bar(10, 11, 9, 11.5))[0] == "unresolved", "三家不同 → 無解")
ok(C.judge_daily(y, None, y)[:2] == ("certified", "yahoo+td"), "Polygon 無此代號、TD 一致 → 認證")
mine = {"09:30": bar(10, 11, 9, 10), "09:45": bar(10, 12, 9, 10)}
pgb = {"09:30": bar(10, 11, 9, 10), "09:45": bar(10, 11, 9, 10)}
ok(C.judge_intraday(mine, pgb, None)[0] == "investigating", "分時不符無 TD → 查證中")
st, basis, fx = C.judge_intraday(mine, pgb, {"09:45": bar(10, 11, 9, 10)})
ok(st == "rejected" and basis == C.REJ_BASIS and fx == ["09:45"],
   "分時 Polygon＋TD 一致 → 剔除該根、只列時間不給數值")
ok(C.judge_intraday(mine, pgb, {"09:45": bar(10, 12, 9, 10)})[:2] == ("certified", "yahoo+td"), "分時 TD 站本地")
ok(C.judge_intraday(mine, {}, None)[0] == "investigating", "Polygon 無分時 → 查證中")


# ── run() 整合（假 dataset／Polygon／TD）──
class FakeHF:
    def __init__(self, files):
        self.files, self.added = files, {}

    def read(self, p):
        b = self.files.get(p)
        return None if b is None else b.decode("utf-8")

    def read_bytes(self, p):
        return self.files.get(p)

    def list_files(self):
        return set(self.files)

    def add(self, p, t):
        self.added[p] = t


def pq(df):
    b = io.BytesIO()
    df.to_parquet(b, index=False)
    return b.getvalue()


D = "2026-12-04"
ks = ["%02d:%02d" % divmod(570 + 15 * i, 60) for i in range(26)]
daily = pd.DataFrame([dict(asset="stock", symbol=s, date=D, open=10, high=11, low=9, close=10, volume=2600, source="yahoo")
                      for s in ("GOOD", "HL", "DBAD", "NOPG")])
m15 = []
for s in ("GOOD", "HL", "DBAD", "NOPG"):
    for k in ks:
        hi = 11.5 if (s == "HL" and k == "10:00") else 10.5
        m15.append(dict(asset="stock", symbol=s, timestamp=pd.Timestamp(D + " " + k), open=10, high=hi, low=9.5,
                        close=10, volume=100, source="yahoo"))
m15 = pd.DataFrame(m15)
files = {"%s/%s/daily.parquet" % (C.UP, D): pq(daily), "%s/%s/m15.parquet" % (C.UP, D): pq(m15),
         "%s/%s/h1.parquet" % (C.UP, D): pq(m15.head(1))}
man = {"files": {n.split("/")[-1]: {"sha256": hashlib.sha256(b).hexdigest()} for n, b in files.items()}}
files["%s/%s/manifest.json" % (C.UP, D)] = json.dumps(man).encode("utf-8")


class FakePG:
    def __init__(self):
        self.calls = []

    def grouped_raw(self, day):
        self.calls.append("g")
        mk = lambda T, c: {"T": T, "o": 10, "h": 11, "l": 9, "c": c, "v": 2600}
        return {"results": [mk("GOOD", 10), mk("HL", 10), mk("DBAD", 10.6)]}

    def aggs_raw(self, tk, mult, span, a, b):
        self.calls.append(("a", tk))
        return {"results": [{"t": ms(k), "o": 10, "h": 10.5, "l": 9.5, "c": 10, "v": 100} for k in ks]}


class FakeTD:
    def __init__(self):
        self.calls = []

    def series(self, s, interval, a, b):
        self.calls.append((s, interval))
        if interval == "1day":
            return "ok", [{"datetime": D, "open": 10, "high": 11, "low": 9, "close": 10.6, "volume": 2600}]
        return "ok", [{"datetime": D + " " + k + ":00", "open": 10, "high": 10.5, "low": 9.5, "close": 10,
                       "volume": 90} for k in ks]


# Polygon 全市場日線未就緒（取不到／太少）→ not_ready、不寫、不深查
class EmptyPG(FakePG):
    def grouped_raw(self, day):
        self.calls.append("g")
        return None


hf0, pg0 = FakeHF(files), EmptyPG()
ok(C.run(D, hf0, pg0, None, set(), lambda *a: None, time.monotonic() + 600, random.Random(1)) == {"not_ready": True}
   and hf0.added == {} and pg0.calls == ["g"], "Polygon 全市場日線取不到 → not_ready、不寫")
ok(C.run(D, FakeHF(files), FakePG(), None, set(), lambda *a: None, time.monotonic() + 600,
         random.Random(1)) == {"not_ready": True}, "全市場日線少於 MIN_GROUPED → not_ready")
C.MIN_GROUPED = 1   # 假資料只有 3 筆
ok(C.et_yesterday(dt.datetime(2026, 12, 8, 0, 37, tzinfo=ET)) == "2026-12-07"
   and C.et_yesterday(dt.datetime(2026, 12, 8, 5, 37, tzinfo=dt.timezone.utc)) == "2026-12-07"
   and C.et_yesterday(dt.datetime(2026, 12, 12, 3, 7, tzinfo=ET)) == "2026-12-11", "美東昨天")

hf, pg, td = FakeHF(files), FakePG(), FakeTD()
out = C.run(D, hf, pg, td, {"DBAD"}, lambda *a: None, time.monotonic() + 600, random.Random(1))
r = out["result"]
get = lambda s, L: r[(r.symbol == s) & (r.layer == L) & (r.timestamp == "")].iloc[0]
ok(get("GOOD", "1d").status == "certified" and get("GOOD", "15min").basis == "yahoo_self+polygon_daily", "乾淨直接認證")
ok(get("DBAD", "1d").status == "rejected" and get("DBAD", "1d")["rank"] == 1,
   "日線不符、清單內排第 1、Polygon＋TD 一致 → 剔除")
ok(get("HL", "15min").status == "rejected", "高低超出 → Polygon＋TD 一致 → 分時剔除")
fx = r[(r.symbol == "HL") & (r.timestamp != "")]
ok(set(fx.layer) == {"15min", "1hour"} and (fx[fx.layer == "15min"].timestamp == D + " 10:00").all()
   and (fx.status == "rejected").all(), "剔除列：15 分 10:00＋1 小時 09:30 格")
ok(fx[fx.layer == "1hour"].iloc[0].timestamp == D + " 09:30", "1 小時列出包含被剔除根的小時")
ok(not ({"open", "high", "low", "close", "volume"} & set(r.columns)), "結果表沒有任何數值欄（只給判定）")
ok(out["rejected_bars"] == 1 and "corrected_bars" not in out, "統計改為剔除分時根數")
ok("corrected" not in set(r.status), "不再出現 corrected")
ok(get("NOPG", "1d").status == "investigating" and "Polygon 無此代號" in get("NOPG", "1d").basis, "Polygon 無此代號、TD 不同 → 只兩家，查證中")
ok(("%s/%s.parquet" % (C.REF, D)) in hf.added, "存 Polygon 參考日線")
ok(pg.calls[0] == "g" and sum(1 for c in pg.calls if c != "g") == 3, "Polygon：1 次全市場＋3 支深查")
ok(out["sample"]["n"] == 1 and out["sample"]["agree"] == 1, "抽查 1 支（只有 GOOD 可抽）")
# 2026-12-08：TD 回應狀態分深查／抽查記次數；一回 quota_day 就不再打 TD
ok(out["td_status"]["sample"] == {"ok": 1} and sum(out["td_status"]["deep"].values()) == len(td.calls) - 1
   and out["stats"]["td_calls"] == len(td.calls) and set(out["td_status"]["deep"]) == {"ok"}, "TD 狀態記次數")


class QuotaTD(FakeTD):
    def series(self, s, interval, a, b):
        self.calls.append((s, interval))
        return "quota_day", None


tdq = QuotaTD()
oq = C.run(D, FakeHF(files), FakePG(), tdq, {"DBAD"}, lambda *a: None, time.monotonic() + 600, random.Random(1))
ok(len(tdq.calls) == 1 and oq["stats"]["td_calls"] == 1 and oq["td_status"]["deep"].get("quota_day") == 1
   and oq["td_status"]["deep"].get("skipped_quota", 0) >= 1 and oq["td_status"]["sample"] == {"skipped_quota": 1}
   and oq["sample"]["no_data"] == 1, "TD 當日額度用盡 → 之後深查、抽查都不再打 TD，記 skipped_quota")


class EmptyTD(FakeTD):
    def series(self, s, interval, a, b):
        return "ok", []


tl, st0 = {}, {"td_calls": 0}
ok(C.td_call(EmptyTD(), tl, "sample", st0, "X", "15min", D) == ("ok", []) and tl == {"sample": {"ok_empty": 1}}
   and st0["td_calls"] == 1, "TD 回 ok 但空 → ok_empty")
# 時間上限：deadline 已過 → 疑點全部查證中、進 queue
hf2, pg2 = FakeHF(files), FakePG()
out2 = C.run(D, hf2, pg2, None, set(), lambda *a: None, time.monotonic() - 1, random.Random(1))
r2 = out2["result"]
ok(set(r2[(r2.symbol != "GOOD")].status) == {"investigating"} and len(out2["queue"]) == 3 and pg2.calls == ["g"],
   "到時間上限：不再打 Polygon，疑點入 queue")
# sha256 不符 → None
bad = dict(files)
bad["%s/%s/daily.parquet" % (C.UP, D)] = pq(daily.head(1))
ok(C.run(D, FakeHF(bad), FakePG(), None, set(), lambda *a: None, time.monotonic() + 9, random.Random(1)) is None,
   "sha256 不符不跑")
# ── A：一份交表兩天（前一日重抓版＋當天）、timestamp 美東帶時區；B：h1 與 15 分合成不符 ──
ok(C.et_day(pd.Timestamp("2026-12-04 09:30", tz=ET)) == D and C.et_day(pd.Timestamp("2026-12-05 03:00", tz="UTC")) == D
   and C.et_day(pd.Timestamp("2026-12-04 15:45")) == D, "et_day")
ok(C.h1_mismatch({"09:30": bar(10, 10.5, 9.5, 10)}, {k: bar(10, 10.5, 9.5, 10) for k in ks[:4]}) == (1, 0)
   and C.h1_mismatch({"09:30": bar(10, 12, 9.5, 10)}, {k: bar(10, 10.5, 9.5, 10) for k in ks[:4]}) == (1, 1),
   "h1_mismatch")
P = "2026-12-03"
d2 = pd.concat([daily.assign(date=P, close=50), daily], ignore_index=True)
m2 = m15.copy()
m2["timestamp"] = pd.to_datetime(m2["timestamp"]).dt.tz_localize(ET)
old = m2.copy()
old["timestamp"] = old["timestamp"] - pd.Timedelta(days=1)
old["high"] = 99.0          # 前一天的 15 分若沒篩掉，會覆蓋當天同時刻、全部判高低超出
m2 = pd.concat([old, m2], ignore_index=True)
h2 = m2[(m2.symbol == "GOOD") & (m2.timestamp.dt.day == 4)].head(1).assign(high=12.0)   # GOOD 的 h1 09:30 高對不上
f2 = {"%s/%s/daily.parquet" % (C.UP, D): pq(d2), "%s/%s/m15.parquet" % (C.UP, D): pq(m2),
      "%s/%s/h1.parquet" % (C.UP, D): pq(h2)}
f2["%s/%s/manifest.json" % (C.UP, D)] = json.dumps(
    {"files": {n.split("/")[-1]: {"sha256": hashlib.sha256(b).hexdigest()} for n, b in f2.items()}}).encode("utf-8")
o3 = C.run(D, FakeHF(f2), FakePG(), FakeTD(), {"DBAD"}, lambda *a: None, time.monotonic() + 600, random.Random(1))
r3 = o3["result"]
g3 = lambda s, L: r3[(r3.symbol == s) & (r3.layer == L) & (r3.timestamp == "")].iloc[0]
ok(g3("GOOD", "15min").status == "certified" and o3["suspects"] == 3, "兩天交表：只比當天，前一天的 15 分不混入")
ok(g3("GOOD", "1hour").status == "investigating" and g3("GOOD", "1hour").check == "h1_vs_15m"
   and o3["stats"]["h1_mismatch"] == 1, "h1 與 15 分合成不符 → 1 小時層查證中")
ok(out["stats"]["h1_checked"] == 1 and out["stats"]["h1_mismatch"] == 0, "h1 一致不影響")
print("daily_cert 離線測試 %d 項通過" % N)
