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
SY = ("GOOD", "HL", "DBAD", "NOPG", "C1", "CC", "CD", "CX", "VV")
VOLD = {"C1": 2600000}
daily = pd.DataFrame([dict(asset="stock", symbol=s, date=D, open=10, high=11, low=9, close=10, volume=VOLD.get(s, 2600),
                           source="yahoo") for s in SY])
m15 = []
for s in SY:
    for k in ks:
        hi = 11.5 if (s in ("HL", "C1") and k == "10:00") else 10.5
        cl = 10.2 if (s in ("CC", "CD", "CX") and k == "15:45") else 10
        m15.append(dict(asset="stock", symbol=s, timestamp=pd.Timestamp(D + " " + k), open=10, high=hi, low=9.5,
                        close=cl, volume=VOLD.get(s, 2600) / 26, source="yahoo"))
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
        r = [mk("GOOD", 10), mk("HL", 10), mk("DBAD", 10.6), mk("CC", 10), mk("CD", 10), mk("CX", 10)]
        return {"results": r + [dict(mk("C1", 10), v=2600000), dict(mk("VV", 10), v=9000)]}

    def aggs_raw(self, tk, mult, span, a, b):
        self.calls.append(("a", tk))
        hi = lambda k: 11.5 if (tk == "C1" and k == "10:00") else 10.5   # C1：Polygon 15 分也一樣超出（第一類）
        return {"results": [{"t": ms(k), "o": 10, "h": hi(k), "l": 9.5, "c": 10, "v": 100} for k in ks]}


# Polygon 全市場日線未就緒（取不到／太少）→ not_ready、不寫、不深查
class EmptyPG(FakePG):
    def grouped_raw(self, day):
        self.calls.append("g")
        return None


hf0, pg0 = FakeHF(files), EmptyPG()
ok(C.run(D, hf0, pg0, None, set(), lambda *a: None, time.monotonic() + 600, random.Random(1)) == {"not_ready": True, "pg_daily": None}
   and hf0.added == {} and pg0.calls == ["g"], "Polygon 全市場日線取不到 → not_ready、不寫")
ok(C.run(D, FakeHF(files), FakePG(), None, set(), lambda *a: None, time.monotonic() + 600,
         random.Random(1)).get("not_ready") is True, "全市場日線少於 MIN_GROUPED → not_ready")
C.MIN_GROUPED = 1   # 假資料只有 3 筆
ok(C.et_yesterday(dt.datetime(2026, 12, 8, 0, 37, tzinfo=ET)) == "2026-12-07"
   and C.et_yesterday(dt.datetime(2026, 12, 8, 5, 37, tzinfo=dt.timezone.utc)) == "2026-12-07"
   and C.et_yesterday(dt.datetime(2026, 12, 12, 3, 7, tzinfo=ET)) == "2026-12-11", "美東昨天")

TDC = {"CC": 10.0, "CD": 10.5}   # Mongo D（TD 日線）收盤：CC 與 Yahoo 一致、CD 不一致
tdq = []
tdd = lambda syms, day: (tdq.append((sorted(syms), day)), {k: v for k, v in TDC.items() if k in syms})[1]
hf, pg = FakeHF(files), FakePG()
out = C.run(D, hf, pg, tdd, {"DBAD", "CC", "CD"}, lambda *a: None, time.monotonic() + 600, random.Random(1))
r = out["result"]
get = lambda s, L: r[(r.symbol == s) & (r.layer == L) & (r.date == D)].iloc[0]
ok(get("GOOD", "1d").status == "certified" and get("GOOD", "15min").basis == "yahoo_self+polygon_daily"
   and get("GOOD", "15min").category == "" and get("GOOD", "15min").reason == "", "乾淨直接認證、無類別")
ok(get("DBAD", "1d").status == "investigating" and get("DBAD", "1d")["rank"] == 1 and get("DBAD", "1d").category == "第二類",
   "日線不符、清單內排第 1 → 第二類查證中（認證內不再打 TD）")
ok(get("HL", "15min").status == "certified" and get("HL", "15min").category == "第二類" and "1 根" in get("HL", "15min").note,
   "15 分 yahoo≠polygon 1 根（25/26 一致）→ 層仍認證、標第二類、該根進待修清單")
ok(get("C1", "15min").status == "investigating" and get("C1", "15min").category == "第一類"
   and get("C1", "15min").reason == "高低超出日線" and get("C1", "1hour").category == "第一類",
   "兩家 15 分一致但高低超出日線 → 第一類查證中")
ok(get("CC", "15min").status == "certified" and get("CC", "15min").category == "收盤口徑"
   and get("CC", "15min").reason == "收盤口徑" and get("CC", "1d").status == "certified", "清單內收盤口徑、TD 日線一致 → 認證＋標籤")
ok(get("CD", "1d").status == "investigating" and get("CD", "1d").category == "第二類" and get("CD", "15min").reason == "收盤口徑",
   "清單內收盤口徑、TD 日線收盤不同 → 日線轉第二類")
ok(get("VV", "1d").status == "certified" and get("VV", "1d").reason == "成交量口徑" and get("VV", "1d").category == "",
   "只有量不同 → 認證＋成交量口徑標籤、不進待修清單")
ok(get("CX", "15min").status == "certified" and get("CX", "15min").reason == "收盤口徑", "清單外收盤口徑只貼標籤")
ok(tdq == [(["CC", "CD"], D)], "只對清單內收盤口徑查 Mongo D，一次")
ok(out["stats"]["close_td"] == {"same": 1, "diff": 1, "missing": 0, "cold_unchecked": 1}, "收盤口徑統計")
ok(get("NOPG", "1d").status == "investigating" and get("NOPG", "1d").category == "", "Polygon 無此代號 → 查證中、不進清單")
ok(not ({"open", "high", "low", "close", "volume"} & set(r.columns)) and {"category", "reason"} <= set(r.columns),
   "結果表沒有數值欄、有類別與原因欄")
ok(out["rejected_bars"] == 0 and "rejected" not in set(r.status) and out["stats"]["td_calls"] == 0, "認證內不再剔除、不打 TD")
ok(("%s/%s.parquet" % (C.REF, D)) in hf.added, "存 Polygon 參考日線")
ok(pg.calls[0] == "g" and sum(1 for c in pg.calls if c != "g") == 4, "Polygon：1 次全市場＋4 支深查")
rl = out["repair"]
ids = set(rl.id)
ok(ids == {"DBAD|%s|1d||第二類" % D, "HL|%s|15min|10:00|第二類" % D, "C1|%s|15min|10:00|第一類" % D,
           "CD|%s|1d||第二類" % D}, "待修清單：第二類不分層、第一類只收第 0 層（C1）")
c1 = rl[rl.symbol == "C1"].iloc[0]
ok(c1.bar_time == "2026-12-04T10:00:00-05:00" and c1.fields == "high" and c1.deadline == "2027-02-02"
   and c1.status == "open" and bool(c1.tier0_approx) and c1.first_seen == D, "待修清單欄位：美東帶時區、不符欄、60 天期限")
ok(rl[rl.symbol == "DBAD"].iloc[0].fields == "close" and list(rl.columns) == C.RL_COLS, "日線不符欄位、欄位順序")
ok(not ({"open", "high", "low", "close", "volume"} & set(rl.columns)), "待修清單不含價格")
ok(out["categories"] == {"第二類": 3, "第一類": 1, "收盤口徑": 3}, "類別統計（當天、1 小時層不重算）")
# 2026-12-11 Polygon 偏差 bar 參考檔
pf = out["polyref"]
ok(list(pf.columns) == C.PREF_COLS and (set(pf.id) - {""}) <= ids and set(pf.source) == {"polygon"}, "參考檔欄位、id 只對待修項目")
# 2026-12-19：參考檔涵蓋所有有問題的列、鍵與 result 相同
rs = out["result"]
prob = {(r.symbol, r.date, r.layer) for r in rs.itertuples() if (r.status == "investigating" or r.category in (C.CAT1, C.CAT2)) and not r.timestamp}
pk = {(r.symbol, r.date, r.layer) for r in pf.itertuples()}
ok(pk <= prob, "參考檔每列都對得上 result 的問題列")
ok(all(r.ref_layer == "1d" and r.timestamp == "" for r in pf[pf.layer == "1d"].itertuples()), "日線列 ref_layer＝1d")
ok(list(rs.columns)[-2:] == ["certified", "cert_rules"] and all(rs.certified == (rs.status == "certified"))
   and set(rs.cert_rules) == {C.CERT_RULES}, "result 兩新欄")
cf = out["certified"]
ok(list(cf.columns) == C.CERTD_COLS and len(cf) == 0, "樣本日 12-04 早於正式起始日 → 累積檔不收")
hl = pf[pf.id == "HL|%s|15min|10:00|第二類" % D]
ok(len(hl) == 1 and hl.iloc[0].timestamp == "%sT10:00:00-05:00" % D and hl.iloc[0].layer == "15min", "15 分偏差給那根")
ok(all(pf[pf.layer == "1d"].timestamp == ""), "日線偏差給日線、無時間")
ok(C.polyref_rows([dict(id="X|%s|15min|10:00|第二類" % D, symbol="X", date=D, layer="15min",
                        bar_time="%sT10:00:00-05:00" % D)], D, {}, {"X": {}}) == [], "Polygon 沒那根就不寫")
ok(C.polyref_rows([dict(id="Y|2026-12-03|1d||第二類", symbol="Y", date="2026-12-03", layer="1d", bar_time="")], D,
                  {"Y": {"open": 1}}, {}) == [], "前一天的項目不寫")
# 合併：既有列不動、新列加入、修好的關閉
old = [dict(c1.to_dict(), first_seen="2026-11-01", attempts=2)]
mr, add_n, cl_n = C.merge_repair(old, out["repair"].to_dict("records"), [], D)
ok(add_n == 3 and cl_n == 0 and [x for x in mr if x["symbol"] == "C1"][0]["first_seen"] == "2026-11-01", "合併保留首見日")
mr, add_n, cl_n = C.merge_repair(mr, [], [c1.id], "2026-12-05")
z = [x for x in mr if x["symbol"] == "C1"][0]
ok(cl_n == 1 and z["status"] == "closed" and z["outcome"] == "yahoo_fixed" and z["attempts"] == 3, "前一天已修好 → 關閉")
ok(C.close_caliber(bar(10, 11, 9, 10), {"15:45": bar(10, 10, 10, 10.2)})
   and not C.close_caliber(bar(10, 11, 9, 10), {"15:30": bar(10, 10, 10, 10.2)}), "收盤口徑：沒有 15:45 那根不算")
ok(C.hl_exceed(bar(10, 11, 9, 10), {"09:30": bar(10, 11.5, 9.5, 10), "09:45": bar(10, 10.5, 8.5, 10),
                                    "10:00": bar(10, 11.005, 9, 10)}) == ["09:30", "09:45"], "hl_exceed（0.1% 容差）")
ok(C.diff_fields(bar(10, 11, 9, 10, 1000), bar(10, 11.5, 9, 10, 1200)) == "high,volume", "diff_fields")
ok(C.tier0_approx(bar(5, 5, 5, 5, 1000000)) and not C.tier0_approx(bar(4.9, 5, 4, 4.9, 9e9)), "第 0 層近似")
# 時間上限：deadline 已過 → 疑點全部查證中、進 queue
hf2, pg2 = FakeHF(files), FakePG()
out2 = C.run(D, hf2, pg2, None, set(), lambda *a: None, time.monotonic() - 1, random.Random(1))
r2 = out2["result"]
ok(set(r2[(r2.symbol.isin(["HL", "DBAD", "NOPG", "C1"]))].status) == {"investigating"} and len(out2["queue"]) == 4
   and pg2.calls == ["g"],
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
o3 = C.run(D, FakeHF(f2), FakePG(), None, {"DBAD"}, lambda *a: None, time.monotonic() + 600, random.Random(1))
r3 = o3["result"]
g3 = lambda s, L: r3[(r3.symbol == s) & (r3.layer == L) & (r3.date == D)].iloc[0]
ok(g3("GOOD", "15min").status == "certified" and o3["suspects"] == 4, "兩天交表：只比當天，前一天的 15 分不混入")
ok(o3["stats"]["prev_day"]["no_ref"] == len(SY) and set(r3[r3.date == P].status) == {"investigating"},
   "前一天沒有 Polygon 參考檔 → 前一天分時查證中")
ok(g3("GOOD", "1hour").status == "investigating" and g3("GOOD", "1hour").check == "h1_vs_15m"
   and o3["stats"]["h1_mismatch"] == 1, "h1 與 15 分合成不符 → 1 小時層查證中")
ok(out["stats"]["h1_checked"] == 1 and out["stats"]["h1_mismatch"] == 0, "h1 一致不影響")
# ── 前一天重抓版 15 分：自洽＋已存的 Polygon 參考日線；修好的第一類點關閉 ──
P4 = "2026-12-03"
d4 = pd.concat([daily.assign(date=P4), daily], ignore_index=True)
m4 = m15.copy()
m4["timestamp"] = pd.to_datetime(m4["timestamp"]).dt.tz_localize(ET)
o4 = m4.copy()
o4["timestamp"] = o4["timestamp"] - pd.Timedelta(days=1)
m4 = pd.concat([o4, m4], ignore_index=True)
f4 = {"%s/%s/daily.parquet" % (C.UP, D): pq(d4), "%s/%s/m15.parquet" % (C.UP, D): pq(m4),
      "%s/%s/h1.parquet" % (C.UP, D): pq(m4.head(0))}
f4["%s/%s/manifest.json" % (C.UP, D)] = json.dumps(
    {"files": {n.split("/")[-1]: {"sha256": hashlib.sha256(b).hexdigest()} for n, b in f4.items()}}).encode("utf-8")
ref4 = pd.DataFrame([dict(polygon_ticker=x, date=P4, open=10, high=11, low=9, close=10, volume=VOLD.get(x, 2600))
                     for x in ("GOOD", "C1", "CC")])
f4["%s/%s.parquet" % (C.REF, P4)] = pq(ref4)
oldrl = [C.repair_item("GOOD", "stock", P4, "15min", "10:00", "high", C.R_HL, C.CAT1, True, P4)]
f4[C.RL + "/repair_list.parquet"] = pq(pd.DataFrame(oldrl, columns=C.RL_COLS))
o4r = C.run(D, FakeHF(f4), FakePG(), None, set(), lambda *a: None, time.monotonic() + 600, random.Random(1))
r4 = o4r["result"]
g4 = lambda s, L: r4[(r4.symbol == s) & (r4.layer == L) & (r4.date == P4)].iloc[0]
pdx = o4r["stats"]["prev_day"]
ok(pdx["date"] == P4 and pdx["checked"] == len(SY) and g4("GOOD", "15min").status == "certified"
   and g4("GOOD", "15min").check == "prev_day_recheck", "前一天 15 分：乾淨 → 認證（前一天重抓版）")
ok(g4("C1", "15min").category == "第一類" and g4("C1", "1hour").status == "investigating", "前一天高低超出 → 第一類")
ok(g4("CC", "15min").reason == "收盤口徑" and g4("HL", "15min").status == "investigating", "前一天收盤口徑標籤；沒參考檔的查證中")
rl4 = o4r["repair"].set_index("id")
gid = "GOOD|%s|15min|10:00|第一類" % P4
ok(rl4.loc[gid].status == "closed" and rl4.loc[gid].outcome == "yahoo_fixed" and o4r["stats"]["repair"]["closed"] == 1,
   "前一天重抓版已不再超出 → 待修點關閉")
ok(("C1|%s|15min|10:00|第一類" % P4) in rl4.index and rl4.loc["C1|%s|15min|10:00|第一類" % P4].first_seen == D,
   "前一天新發現的第一類 → 首見日＝當晚")
# ── 重疊日：前一版是報價快照 → 不比；只差量 → 不算不符（2026-12-09）──
D0 = "2026-12-03"
prevd = pd.DataFrame([dict(asset="stock", symbol="GOOD", date=D0, open=9, high=12, low=8, close=10, volume=1, source="yahoo_quote"),
                      dict(asset="stock", symbol="VV", date=D0, open=10, high=11, low=9, close=10, volume=1, source="yahoo"),
                      dict(asset="stock", symbol="HL", date=D0, open=10, high=11, low=9, close=10.5, volume=2600, source="yahoo")])
f5 = dict(files)
d5 = pd.concat([daily.assign(date=D0), daily], ignore_index=True)
f5["%s/%s/daily.parquet" % (C.UP, D)] = pq(d5)
f5["%s/%s/manifest.json" % (C.UP, D)] = json.dumps({"files": {n.split("/")[-1]: {"sha256": hashlib.sha256(f5["%s/%s/%s" % (C.UP, D, n.split("/")[-1])]).hexdigest()}
    for n in ("daily.parquet", "m15.parquet", "h1.parquet")}}).encode("utf-8")
pb = {"%s/%s/daily.parquet" % (C.UP, D0): pq(prevd), "%s/%s/m15.parquet" % (C.UP, D0): pq(m15.head(0)),
      "%s/%s/h1.parquet" % (C.UP, D0): pq(m15.head(0))}
pb["%s/%s/manifest.json" % (C.UP, D0)] = json.dumps(
    {"files": {n.split("/")[-1]: {"sha256": hashlib.sha256(b).hexdigest()} for n, b in pb.items()}}).encode("utf-8")
f5.update(pb)
lines = []
C.run(D, FakeHF(f5), FakePG(), None, set(), lines.append, time.monotonic() + 600, random.Random(1))
ok(any("重疊日不符 1 支" in x for x in lines), "重疊日：快照被取代不算、只差量不算、價格不同（HL）才算")
# ── 2026-12-12 多日／遲到／重傳／跳過紀錄／接力 ──
up = {"2026-12-04": "a", "2026-12-07": "b", "2026-12-08": "c", "2026-12-09": "d2", "2026-12-11": "e", "2026-12-12": "f"}
rs = {"2026-12-07": "", "2026-12-08": "c", "2026-12-09": "d1"}
pd_ = C.pending_days(up, rs, "2026-12-12")
ok(pd_ == [("2026-12-09", True), ("2026-12-11", False)], ("選日：起始日前不補、舊結果不重認、sha 變重認、今天不做、舊到新", pd_))
ok(C.pending_days({"2026-11-01": "x", "2026-12-20": "y"}, {}, "2027-01-20") == [("2026-12-20", False)], "只看往前 35 天")
ok(C.pending_days({"2026-12-04": "a"}, {}, "2026-12-05", start="2000-01-01", lookback=3650) == [("2026-12-04", False)],
   "指定日期模式不受起始日限制")
rows = [dict(id="A", status="open", date="2026-12-09", first_seen="2026-12-09"),
        dict(id="B", status="open", date="2026-12-09", first_seen="2026-12-09"),
        dict(id="C", status="open", date="2026-12-09", first_seen="2026-12-10"),
        dict(id="D", status="closed", date="2026-12-09", first_seen="2026-12-09", outcome="yahoo_fixed"),
        dict(id="E", status="open", date="2026-12-08", first_seen="2026-12-08")]
n = C.close_superseded(rows, "2026-12-09", {"A"})
ok(n == 1 and rows[1]["outcome"] == "superseded_reupload" and rows[0]["status"] == "open" and rows[2]["status"] == "open"
   and rows[3]["outcome"] == "yahoo_fixed" and rows[4]["status"] == "open",
   "重傳重認：只關當晚自己認出、這次沒再出現的 open 列")
sd = None
for i in range(12):
    sd = C.skip_doc(sd, "2026-12-11", "t%d" % i)
ok(sd["date"] == "2026-12-11" and len(sd["attempts"]) == C.SKIP_MAX_ATTEMPTS and sd["attempts"][-1] == {"at": "t11", "reason": "not_yet"},
   "跳過紀錄追加、最多留 10 筆")
ok(C.relay_next({}, "2026-12-13") == (True, 1) and C.relay_next({"relay_date": "2026-12-12", "relays": 39}, "2026-12-13") == (True, 1)
   and C.relay_next({"relay_date": "2026-12-13", "relays": 39}, "2026-12-13") == (True, 40)
   and C.relay_next({"relay_date": "2026-12-13", "relays": 40}, "2026-12-13")[0] is False, "接力：每個美東日上限 40 棒、換日歸零")

# 2026-12-14 Polygon 時間戳格式檢查（日線 grouped＋週線 SPY）
msu = lambda iso: int(dt.datetime.fromisoformat(iso).timestamp() * 1000)
# 全市場單日實測：舊格式＝美東 16:00（12-04 21:00Z）、新格式＝美東 20:00（12-11 → 12-12 01:00Z）
gr = [{"T": "A", "t": msu("2026-12-12T01:00:00+00:00")}, {"T": "B", "t": msu("2026-12-11T21:00:00+00:00")},
      {"T": "C", "t": msu("2026-12-11T01:00:00+00:00")}, {"T": "D", "t": msu("2026-12-11T02:00:00+00:00")}, {"t": 1}]
ok(C.pg_daily_format(gr, "2026-12-11") == {"rows": 4, "unknown": 1, "wrong_date": 1}, C.pg_daily_format(gr, "2026-12-11"))
wk = C.pg_weekly_format({"results": [{"t": msu("2026-12-07T02:00:00+00:00")}, {"t": msu("2026-11-29T05:00:00+00:00")}]})
ok(wk == {"bars": 2, "unknown": 0}, wk)
ok(C.pg_weekly_format(None) == {"error": "取不到"}, "週線取不到")
ok(C.pg_format_doc("d", "at", {"rows": 3, "unknown": 0, "wrong_date": 0}, wk)["ok"]
   and not C.pg_format_doc("d", "at", {"rows": 3, "unknown": 0, "wrong_date": 1}, wk)["ok"]
   and not C.pg_format_doc("d", "at", None, {"bars": 1, "unknown": 1})["ok"]
   and C.pg_format_doc("d", "at", None, {"error": "取不到"})["ok"], "pg_format ok 判定")
# 2026-12-19 polyref_all（純函數）
D2 = "2026-12-15"
p15 = {"10:00": bar(1, 2, 0.5, 1.5, 10), "10:15": bar(1.5, 2.5, 1, 2, 20), "11:00": bar(2, 3, 1, 2, 5)}
rws = [dict(symbol="A", date=D2, layer="1d", timestamp="", status="investigating", basis="b1", category=C.CAT2),
       dict(symbol="A", date=D2, layer="15min", timestamp="", status="certified", basis="b2", category=C.CAT2),
       dict(symbol="A", date=D2, layer="1hour", timestamp="", status="certified", basis="b2", category=C.CAT2),
       dict(symbol="B", date=D2, layer="15min", timestamp="", status="investigating", basis="未查到", category=""),
       dict(symbol="P", date="2026-12-03", layer="15min", timestamp="", status="investigating", basis="前一天", category=C.CAT1),
       dict(symbol="Z", date=D2, layer="1d", timestamp="", status="certified", basis="ok", category="收盤口徑")]
its = [dict(id="A|%s|15min|10:15|第二類" % D2, symbol="A", date=D2, layer="15min", bar_time="%sT10:15:00-05:00" % D2),
       dict(id="A|%s|1d||第二類" % D2, symbol="A", date=D2, layer="1d", bar_time="")]
pa = C.polyref_all(rws, its, D2, {D2: {"A": bar(9, 9, 9, 9), "B": bar(8, 8, 8, 8), "Z": bar(1, 1, 1, 1)},
                                  "2026-12-03": {"P": bar(7, 7, 7, 7)}}, {"A": p15, "B": {}})
g = {(r["symbol"], r["layer"], r["ref_layer"], r["timestamp"][11:16]): r for r in pa}
ok(set(g) == {("A", "1d", "1d", ""), ("A", "15min", "15min", "10:15"), ("A", "1hour", "1hour", "09:30"),
              ("B", "15min", "1d", ""), ("P", "15min", "1d", "")}, sorted(g))
ok(g[("A", "1d", "1d", "")]["id"] == "A|%s|1d||第二類" % D2 and g[("A", "15min", "15min", "10:15")]["id"].endswith("10:15|第二類")
   and g[("B", "15min", "1d", "")]["id"] == "", "id 只對上待修項目")
h = g[("A", "1hour", "1hour", "09:30")]
ok(h["high"] == 2.5 and h["low"] == 0.5 and h["volume"] == 30, "1 小時＝Polygon 15 分合成（09:30 格含 10:00、10:15）")
ok(len(C.polyref_all([dict(rws[3])], [], D2, {D2: {"B": bar(8, 8, 8, 8)}}, {"B": p15})) == 3, "分時沒列偏差根 → 整天")
ok(C.polyref_all([dict(rws[0], symbol="Q")], [], D2, {D2: {}}, {}) == [], "Polygon 沒有就不寫")
# update_certified（純函數）
r1 = [dict(symbol="A", date=D2, layer="1d", timestamp="", status="certified", basis="yahoo+polygon"),
      dict(symbol="B", date=D2, layer="1d", timestamp="", status="investigating", basis="x")]
c0, s0 = C.update_certified([], r1, [], D2, "t1")
ok(s0["nightly"] == 1 and [x["symbol"] for x in c0] == ["A"] and c0[0]["via"] == "nightly" and c0[0]["cert_rules"] == C.CERT_RULES, s0)
c1_, s1 = C.update_certified(c0, r1, [], D2, "t2")
ok(s1["nightly"] == 0 and c1_[0]["changed_at"] == "t1", "已認證不重寫")
rl2 = [dict(symbol="B", date=D2, layer="1d", status="closed", outcome="td_confirms_yahoo"),
       dict(symbol="C", date=D2, layer="15min", status="closed", outcome="td_confirms_yahoo"),
       dict(symbol="C", date=D2, layer="15min", status="open", outcome=""),
       dict(symbol="E", date=D2, layer="15min", status="closed", outcome="yahoo_wrong")]
c2, s2 = C.update_certified(c1_, r1, rl2, "2026-12-05", "t3")
ok(s2["verdict"] == 1 and {(x["symbol"], x["via"]) for x in c2} == {("A", "nightly"), ("B", "verdict")}, "評理：全數確認才轉入")
r3 = [dict(r1[0], status="investigating", basis="重傳後不符")]
c3, s3 = C.update_certified(c2, r3, [], D2, "t4", reupload=True)
a3 = [x for x in c3 if x["symbol"] == "A"][0]
ok(s3["revoked"] == 1 and a3["certified"] is False and a3["via"] == "nightly_revoked" and len(c3) == 2, "重傳不再通過 → 改 False、不刪列")
c4, s4 = C.update_certified(c2, r3, [], D2, "t4", reupload=False)
ok(s4["revoked"] == 0, "非重傳不撤回")
c5, s5 = C.update_certified([], [dict(r1[0], date="2026-12-11")],
                            [dict(symbol="B", date="2026-12-13", layer="1d", status="closed", outcome="td_confirms_yahoo")], D2, "t5")
ok(c5 == [] and s5["nightly"] == 0 and s5["verdict"] == 0, "正式起始日（12-14）之前不進累積檔")
# 2026-12-19 晚 前一天日線補判（純函數）
PD = "2026-12-17"
pr = {"ST": dict(symbol="ST", date=PD, open=1, high=2, low=0.5, close=1.5, volume=100, source="yahoo"),
      "BAD": dict(symbol="BAD", date=PD, open=1, high=2, low=0.5, close=1.9, volume=100, source="yahoo"),
      "NOP": dict(symbol="NOP", date=PD, open=1, high=2, low=0.5, close=1.5, volume=100, source="yahoo"),
      "Q": dict(symbol="Q", date=PD, open=9, high=9, low=9, close=1.5, volume=100, source="yahoo_quote"),
      "DONE": dict(symbol="DONE", date=PD, open=1, high=2, low=0.5, close=1.5, volume=100, source="yahoo")}
ref = {"ST": bar(1, 2, 0.5, 1.5, 100), "BAD": bar(1, 2, 0.5, 1.5, 100), "Q": bar(1, 2, 0.5, 1.5, 100),
       "DONE": bar(1, 2, 0.5, 1.5, 100)}
jr, ji, js = C.judge_prev_daily(pr, {"DONE"}, ref, "2026-12-18", {"BAD": "etf"})
g = {r["symbol"]: r for r in jr}
ok(set(g) == {"ST", "BAD", "NOP", "Q"}, "前一天已判過的不重判")
ok(g["ST"]["status"] == "certified" and g["ST"]["date"] == PD and g["ST"]["layer"] == "1d" and g["ST"]["check"] == "prev_day_daily", g["ST"])
ok(g["BAD"]["status"] == "investigating" and g["BAD"]["category"] == C.CAT2 and len(ji) == 1
   and ji[0]["id"] == "BAD|%s|1d||第二類" % PD and ji[0]["first_seen"] == "2026-12-18" and ji[0]["asset"] == "etf", ji)
ok(g["NOP"]["status"] == "investigating" and g["NOP"]["basis"] == "前一天日線：沒有第二家", "Polygon 沒有 → 查證中")
ok(g["Q"]["status"] == "certified" and g["Q"]["category"] == C.CAT_PROV, "報價快照只認收盤")
ok(js == {"checked": 4, "certified": 2, "daily_bad": 1, "no_pg": 1}, js)
ok(C.CERT_RULES == "cert_dc.v2", "規則升號 v2")
# 2026-12-24 三點＋正式第 0 層＋修補回報
ok(C.repair_item("X", "stock", "2026-12-04", "1d", "", "close", "日線 yahoo≠polygon", C.CAT2, True, "2026-12-20")["deadline"]
   == "2027-02-02", "期限＝問題日＋60 天（不是首見日）")
it = C.repair_item("X", "stock", "2026-12-04", "15min", "10:00", "high", C.R_HL, C.CAT1, True, "2026-12-05", approx=False)
ok(it["category_code"] == "c1" and it["reason_code"] == "intraday_outside_daily" and it["tier0"] is True
   and it["tier0_approx"] is False and set(it) == set(C.RL_COLS), "新項帶代碼欄、tier0 與近似分開記")
ok([C.REASON_CODE[x] for x in ("15 分 yahoo≠polygon", "日線 yahoo≠polygon", "日線收盤 yahoo≠td")]
   == ["intraday_yahoo_ne_polygon", "daily_yahoo_ne_polygon", "daily_close_yahoo_ne_td"], "四種原因代碼")
fl = ["_tier0/2026-11/manifest.json", "_tier0/2026-12/manifest.json", "_tier0/2027-01/manifest.json", "_tier0/2026-12/tier0.csv"]
ok(C.pick_tier0(fl, "2026-12-23") == "2026-12" and C.pick_tier0(fl, "2026-11-30") == "2026-11"
   and C.pick_tier0(fl, "2026-10-01") is None, "第 0 層名單取當月以前最新一份")
ok(C.parse_tier0(b"symbol,asset\nSPY,etf\nAAPL,stock\n") == {"SPY", "AAPL"}, "名單 csv 讀代號")
old = [dict(C.repair_item("A", "stock", "2026-12-08", "1d", "", "close", "日線 yahoo≠polygon", C.CAT2, False, "2026-12-10"),
            deadline="2027-02-08", category_code="", reason_code="", tier0=None, tier0_basis=""),
       dict(C.repair_item("B", "stock", "2026-12-08", "1d", "", "close", "日線 yahoo≠polygon", C.CAT2, True, "2026-12-10"),
            deadline="2027-02-08", status="closed", category_code="", reason_code="", tier0=None, tier0_basis="")]
C._T0["set"], C._T0["basis"] = {"A"}, "tiers.v2:2026-12"
C.normalize_repair(old, C._T0["basis"])
ok(old[0]["deadline"] == "2027-02-06" and old[0]["tier0"] is True and old[0]["tier0_basis"] == "tiers.v2:2026-12"
   and old[0]["category_code"] == "c2" and old[0]["reason_code"] == "daily_yahoo_ne_polygon", "開著的舊項：重算期限、按名單定 tier0、補代碼")
ok(old[1]["deadline"] == "2027-02-08" and old[1]["tier0"] is True and old[1]["tier0_basis"] == "approx"
   and old[1]["reason_code"] == "daily_yahoo_ne_polygon", "已結案的：期限不動、tier0 取近似、只補代碼")
ok(C.is_tier0("A", None) and not C.is_tier0("Z", dict(close=100, volume=9e9)), "有名單就只看名單")
C._T0["set"], C._T0["basis"] = None, "approx"
ok(C.is_tier0("Z", dict(close=100, volume=9e9)) and not C.is_tier0("Z", None), "沒有名單退回近似")
# 修補回報核對（純函數）
r1d = C.repair_item("D1", "stock", "2026-12-08", "1d", "", "close", "日線 yahoo≠polygon", C.CAT2, True, "2026-12-09")
r15 = C.repair_item("M2", "stock", "2026-12-08", "15min", "10:00", "ohlc", "15 分 yahoo≠polygon", C.CAT2, True, "2026-12-09")
rc1 = C.repair_item("M1", "stock", "2026-12-08", "15min", "10:15", "high", C.R_HL, C.CAT1, True, "2026-12-09")
pgd = bar(10, 11, 9, 10.5)
ok(C.judge_repair(r1d, dict(source="yahoo", **bar(10, 11, 9, 10.504)), pgd, None)[0] == "closed", "日線：容差內通過")
ok(C.judge_repair(r1d, dict(source="yahoo", **bar(10, 11, 9, 10.7)), pgd, None) == ("not_passed", "日線仍與 Polygon 不符：close"), "日線：仍不符")
ok(C.judge_repair(r1d, dict(source="yahoo", **bar(10, 11, 9, 10.5)), None, None)[0] == "no_ref", "日線：沒有參考")
ok(C.judge_repair(r1d, dict(source="mpq", **bar(10, 11, 9, 10.5)), pgd, None)[0] == "not_passed", "source 只收 yahoo／td")
ok(C.judge_repair(r1d, dict(source="td", open=10, high=11, low=9, close=None), pgd, None)[0] == "not_passed", "缺值不通過")
ok(C.judge_repair(r15, dict(source="td", **bar(10.1, 10.3, 10, 10.2)), pgd, bar(10.1, 10.3, 10, 10.2))[0] == "closed", "15 分：對 Polygon 15 分")
ok(C.judge_repair(r15, dict(source="td", **bar(10.1, 10.3, 10, 10.2)), pgd, None)[0] == "no_ref", "15 分第二類沒有 Polygon 15 分 → no_ref")
ok(C.judge_repair(rc1, dict(source="yahoo", **bar(10, 10.9, 9.5, 10)), pgd, None)[0] == "closed"
   and C.judge_repair(rc1, dict(source="yahoo", **bar(10, 11.2, 9.5, 10)), pgd, None)[0] == "not_passed", "第一類：看是否仍超出 Polygon 日線")
rows = [dict(r1d), dict(r15), dict(rc1, status="closed", outcome="yahoo_fixed")]
ups = [dict(id=r1d["id"], source="yahoo", **bar(10, 11, 9, 9.0)), dict(id=r1d["id"], source="td", **bar(10, 11, 9, 10.5)),
       dict(id=r15["id"], source="yahoo", **bar(1, 1, 1, 1)), dict(id=rc1["id"], source="yahoo", **bar(10, 10.5, 9.5, 10)),
       dict(id="NOPE", source="yahoo", **bar(1, 1, 1, 1))]
its, stc = C.apply_repair_rows(rows, ups, lambda r: pgd, lambda r: bar(10.1, 10.3, 10, 10.2) if r["layer"] == "15min" else None, "2026-12-26")
ok(stc == {"closed": 1, "not_passed": 1, "not_open": 1, "unknown_id": 1}, stc)
ok(rows[0]["status"] == "closed" and rows[0]["outcome"] == "local_td_ok" and rows[0]["attempts"] == 1
   and rows[0]["last_attempt"] == "2026-12-26", "同 id 取最後一列；通過→closed＋local_td_ok")
ok(rows[1]["status"] == "open" and rows[1]["outcome_detail"].startswith("本地修補未通過") and rows[1]["attempts"] == 1, "未通過維持 open")
ok(rows[2]["outcome"] == "yahoo_fixed", "已結案的不改")
ok(all(set(x) == {"id", "source", "result", "detail"} for x in its), "回執不含價格（只有 id／來源／結果／說明）")
ok(C.ru_pending(["_repair_upload/2026-12-26/manifest.json", "_repair_upload/2026-12-25/repairs.parquet",
                 "_repair_upload/x/manifest.json"]) == ["2026-12-26"], "只認有 manifest 的日期目錄")
ok("local_refetch_ok" not in C.VERDICT_OK and "local_td_ok" not in C.VERDICT_OK, "本地修補不進已認證累積檔")
print("daily_cert 離線測試 %d 項通過" % N)
