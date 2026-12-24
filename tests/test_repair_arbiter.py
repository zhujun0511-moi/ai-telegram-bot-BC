# -*- coding: utf-8 -*-
"""P2 評理＋抓前合併離線測試（2026-12-09；假 Mongo、假 TD、假 dataset；不連網）。用法：python tests/test_repair_arbiter.py"""
import copy
import datetime as dt
import hashlib
import io
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd                 # noqa: E402
import daily_cert as DC             # noqa: E402
import polygon_worker as PW         # noqa: E402
import repair_arbiter as RA         # noqa: E402
import repair_fetch as RF           # noqa: E402

PASS, FAIL = [], []


def check(name, ok, info=""):
    (PASS if ok else FAIL).append(name)
    print(("✅ " if ok else "❌ ") + name + ("" if ok else "  ← %s" % (info,)))


# ── 假 Mongo／dataset／TD（同 test_repair_fetch 的寫法）──
def _get(d, k):
    for p in k.split("."):
        if isinstance(d, list):
            d = d[int(p)] if p.isdigit() and int(p) < len(d) else None
        elif isinstance(d, dict):
            d = d.get(p)
        else:
            return None
    return d


def _set(d, k, v):
    ps = k.split(".")
    for p in ps[:-1]:
        d = d[int(p)] if isinstance(d, list) else d.setdefault(p, {})
    if isinstance(d, list):
        d[int(ps[-1])] = v
    else:
        d[ps[-1]] = v


def _match(doc, q):
    for k, v in (q or {}).items():
        x = _get(doc, k)
        if isinstance(v, dict) and "$in" in v:
            if x not in v["$in"]:
                return False
        elif x != v:
            return False
    return True


class R:
    def __init__(self, n):
        self.modified_count = self.deleted_count = n


class FakeMongo:
    def __init__(self):
        self.c = {}

    def col(self, db, col):
        return self.c.setdefault((db, col), {})

    def find(self, db, col, q=None, proj=None, sort=None, limit=None):
        out = [copy.deepcopy(d) for d in self.col(db, col).values() if _match(d, q)]
        if isinstance(sort, list):
            out.sort(key=lambda d: tuple(str(d.get(k)) for k, _ in sort))
        return iter(out[:limit] if limit else out)

    def find_one(self, db, col, q=None, proj=None):
        return next(self.find(db, col, q), None)

    def update_one(self, db, col, q, u, upsert=False):
        c = self.col(db, col)
        if upsert and not any(_match(d, q) for d in c.values()):
            d = dict(q)
            for k, v in (u.get("$setOnInsert") or {}).items():
                _set(d, k, copy.deepcopy(v))
            c[d["_id"]] = d
        for d in c.values():
            if _match(d, q):
                for k, v in (u.get("$min") or {}).items():
                    cur = _get(d, k)
                    _set(d, k, v if cur is None else min(cur, v))
                for k, v in (u.get("$set") or {}).items():
                    _set(d, k, v)
                for k, v in (u.get("$inc") or {}).items():
                    _set(d, k, (_get(d, k) or 0) + v)
                for k, v in (u.get("$addToSet") or {}).items():
                    lst = _get(d, k) or []
                    if v not in lst:
                        lst.append(v)
                    _set(d, k, lst)
                for k, v in (u.get("$pull") or {}).items():
                    _set(d, k, [x for x in (_get(d, k) or []) if x != v])
                return R(1)
        return R(0)

    def delete_one(self, db, col, q):
        c = self.col(db, col)
        for k, d in list(c.items()):
            if _match(d, q):
                del c[k]
                return R(1)
        return R(0)

    def put(self, col, doc):
        self.col("CommData", col)[doc["_id"]] = doc


class FakeHF:
    def __init__(self):
        self.files, self.pending, self.commits = {}, [], 0

    def read(self, p):
        v = self.files.get(p)
        return v if isinstance(v, str) or v is None else None

    def read_bytes(self, p):
        v = self.files.get(p)
        return v if isinstance(v, bytes) else None

    def delete(self, p):
        self.pending.append((p, None))

    def add(self, p, t):
        self.pending.append((p, t))

    def list_files(self):
        return set(self.files)

    def flush(self, out_dir, note):
        for p, t in self.pending:
            if t is None:
                self.files.pop(p, None)
            else:
                self.files[p] = t
        self.pending, self.commits = [], self.commits + 1


BAR = {"open": "10", "high": "11", "low": "9", "close": "10.5"}


class FakeTD:
    """have＝{代號: [日期]}；15min 回 09:15～16:00 每 15 分一根（價格固定 BAR）。"""

    def __init__(self, have):
        self.have, self.calls, self.u = have, [], 0

    def usage(self):
        return self.u

    def series(self, sym, interval, a, b):
        self.calls.append((sym, interval, a, b))
        self.u += 1
        ds = [d for d in self.have.get(sym, []) if a <= d <= b]
        if not ds:
            return "not_found", None
        out = []
        for d in ds:
            if interval == "1day":
                out.append(dict(BAR, datetime=d, volume="1000"))
            else:
                for m in range(9 * 60 + 15, 16 * 60 + 1, 15):
                    out.append(dict(BAR, datetime="%s %02d:%02d:00" % (d, m // 60, m % 60), volume="100"))
        return "ok", out


def pq(df):
    b = io.BytesIO()
    df.to_parquet(b, index=False)
    return b.getvalue()


NOW = lambda: dt.datetime(2026, 12, 9, 10, 6, tzinfo=RF.ET)   # noqa: E731
log = []

# ══ A. 補抓站：15 分線＋抓前合併 ══════════════════════════════════
rows, got = RF.parse_td("15min", [{"datetime": "2026-12-08 %s:00" % h, **BAR, "volume": "1"}
                                  for h in ("09:15", "09:30", "15:45", "16:00")], ["2026-12-08"])
check("15 分只收 09:30～15:45", [r["timestamp"][11:16] for r in rows] == ["09:30", "15:45"], rows)
check("15 分 2020 前算超出深度", RF.split_dates({"interval": "15min", "dates": ["2019-12-31", "2026-12-08"]})
      == (["2026-12-08"], ["2019-12-31"]))
check("15 分是合法級別", RF.validate_item({"interval": "15min", "stage": "main", "symbol": "A", "dates": ["2026-12-08"]},
                                     ["main"]) is None)
mp = RF.merge_plan([{"symbol": "AAA", "interval": "1day", "dates": ["2026-12-08"]},
                    {"symbol": "AAA", "interval": "1day", "dates": ["2025-03-03"]},
                    {"symbol": "AAA", "interval": "5min", "dates": ["2025-03-03"]},
                    {"symbol": "X-DELISTED", "interval": "1day", "dates": ["2025-03-03"]}])
check("合併計畫：同支同級別併成一段", mp.get(("AAA", "1day")) == [("2025-03-03", "2026-12-08")], mp)
check("合併計畫：不同級別分開、無代號對應不收", set(mp) == {("AAA", "1day"), ("AAA", "5min")}, mp)

M = FakeMongo()
M.put("FetchJobs", {"_id": "cert", "status": "running", "priority": 0, "internal": True,
                    "stages": [{"name": "main", "status": "running"}], "created_at": "2026-12-09"})
M.put("FetchJobs", {"_id": "e114", "status": "running", "priority": 5, "stages": [{"name": "rest", "status": "running"}],
                    "created_at": "2026-12-02", "ticket": None})
M.put("FetchItems", {"_id": "c1", "job": "cert", "stage": "main", "symbol": "AAA", "interval": "1day",
                     "dates": ["2026-12-08"], "status": "pending"})
M.put("FetchItems", {"_id": "e1", "job": "e114", "stage": "rest", "symbol": "AAA", "interval": "1day",
                     "dates": ["2025-03-03"], "status": "pending"})
M.put("FetchItems", {"_id": "e2", "job": "e114", "stage": "rest", "symbol": "BBB", "interval": "1day",
                     "dates": ["2025-03-03"], "status": "pending"})
T = FakeTD({"AAA": ["2025-03-03", "2026-12-08"], "BBB": ["2025-03-03"]})
HF = FakeHF()
s = RF.run_jobs(M, T, None, HF, log.append, False, 0, now_fn=NOW)
st = {d["_id"]: d for d in M.find("CommData", "FetchItems")}
check("跨需求合併：AAA 兩項只打一次 TD", sum(1 for c in T.calls if c[0] == "AAA") == 1, T.calls)
check("跨需求合併：兩項都 ok", st["c1"]["status"] == "ok" and st["e1"]["status"] == "ok", st)
check("跨需求合併：額度只記一次", s["credits"] == 2 and s["merged_saved"] == 1 and s["requests"] == 2, s)
check("跨需求合併：各自只收自己的日期", st["c1"]["n_bars"] == 1 and st["e1"]["n_bars"] == 1, st)
check("內部需求不做 Polygon 備份核對", [j["_id"] for j in RF._active_jobs(M)] == ["e114"])


class QuotaTD(FakeTD):
    def series(self, sym, interval, a, b):
        if len(self.calls) == 0:
            self.calls.append("quota")
            return "quota_day", None
        return FakeTD.series(self, sym, interval, a, b)


mt = RF.MergedTD(QuotaTD({"AAA": ["2025-03-03"]}), {("AAA", "1day"): [("2025-03-03", "2025-03-03")]})
check("quota_day 不快取（換把後重抓）", mt.series("AAA", "1day", "2025-03-03", "2025-03-03")[0] == "quota_day"
      and mt.series("AAA", "1day", "2025-03-03", "2025-03-03")[0] == "ok")

# ══ B. 評理純函數 ══════════════════════════════════════════════════
today = dt.date(2026, 12, 9)
r2 = {"id": "x", "category": DC.CAT2, "layer": "1d", "date": "2026-12-08", "first_seen": "2026-12-09", "status": "open"}
r1 = {"id": "y", "category": DC.CAT1, "layer": "15min", "date": "2026-10-20", "first_seen": "2026-10-26",
      "tier0_approx": True, "status": "open"}
check("第二類隔天就請 TD", RA.due(r2, today))
check("第一類未滿 45 天不請", not RA.due(r1, dt.date(2026, 12, 9)))
check("第一類滿 45 天、第 0 層才請", RA.due(r1, dt.date(2026, 12, 10)) and not RA.due(dict(r1, tier0_approx=False),
                                                                                  dt.date(2026, 12, 10)))
import numpy as np
check("2026-12-24 tier0 欄優先於近似（numpy bool 也認）", RA.due(dict(r1, tier0_approx=False, tier0=np.bool_(True)), dt.date(2026, 12, 10))
      and not RA.due(dict(r1, tier0_approx=True, tier0=np.bool_(False)), dt.date(2026, 12, 10))
      and RA.due(dict(r1, tier0=None), dt.date(2026, 12, 10)) and RA.due(dict(r1, tier0=float("nan")), dt.date(2026, 12, 10)))
check("第一類要 TD 15 分＋日線", RA.needs(r1) == [("15min", "2026-10-20"), ("1day", "2026-10-20")])
cands = [dict(r2, id="a|%d" % i, symbol="S%d" % i) for i in range(5)] + [dict(r2, id="dup", symbol="S0", date="2026-12-05")]
cands = sorted(cands, key=lambda r: (r["first_seen"], r["date"], r["id"]))
items, taken, credits = RA.plan_items(cands, 0, 4, today)
check("每天上限：超過就停（S0 兩列併一次，4 額度排 5 列）", credits == 4 and len(taken) == 5, (credits, taken))
items, taken, credits = RA.plan_items(cands, 0, 300, today)
s0 = [it for it in items if it["symbol"] == "S0"]
check("同支同級別併一項（不同日期）", len(s0) == 1 and s0[0]["dates"] == ["2026-12-05", "2026-12-08"]
      and len(s0[0]["repair_ids"]) == 2, s0)
check("合併後額度＝5（6 列）", credits == 5 and len(items) == 5, (credits, len(items)))
check("已排過／已評過的不再當候選", RA.candidates([r2, dict(r2, id="z")], {"x"}, {"z"}, today) == [])
check("代號給 TD 用點號", items[0]["td_symbol"] == "S0" and RA.td_symbol("BRK-B") == "BRK.B")

Y = {"open": 10, "high": 11, "low": 9, "close": 10.5}
P = {"open": 10.2, "high": 11, "low": 9, "close": 10.5}
check("TD＝Yahoo → 認證結案", RA.vote(Y, P, dict(Y), False, "日線 yahoo≠polygon", False)[0::3] == ("td_confirms_yahoo", True))
check("TD＝Polygon≠Yahoo → yahoo_wrong 不結案", RA.vote(Y, P, dict(P), False, "", False)[0::3] == ("yahoo_wrong", False))
check("Yahoo 新版＝Polygon → yahoo_fixed", RA.vote(Y, dict(Y), {**Y, "close": 99}, False, "日線 yahoo≠polygon", False)[0]
      == "yahoo_fixed")
check("原因 yahoo≠td 且 Yahoo＝Polygon → polygon_confirms_yahoo",
      RA.vote(Y, dict(Y), {**Y, "close": 99}, False, "日線收盤 yahoo≠td", False)[0] == "polygon_confirms_yahoo")
T3 = {"open": 20, "high": 22, "low": 18, "close": 21}
check("三家不同＋拆股比例 → third_reason", RA.vote(Y, P, T3, False, "", False)[:2] == ("third_reason", "拆股比例"))
check("三家不同＋停牌 → third_reason", RA.vote(Y, P, {**Y, "close": 13}, False, "", True)[:2] == ("third_reason", "停牌"))
check("三家不同說不出原因 → kept_marked 結案", RA.vote(Y, P, {**Y, "close": 13}, False, "", False)[0::3]
      == ("kept_marked", True))
check("TD 缺 → td_missing 不結案", RA.vote(Y, P, None, False, "", False)[0::3] == ("td_missing", False))
check("報價快照只比收盤", RA.vote({**Y, "open": 1}, P, dict(Y), True, "", False)[0] == "td_confirms_yahoo")
yb = {"09:30": dict(Y), "09:45": {**Y, "close": 12}}
pb = {"09:30": {**Y, "close": 12}, "09:45": {**Y, "close": 13}}
check("時間錯位：Polygon 這根＝Yahoo 下一根", RA.time_shift("09:30", yb, pb, {}))
check("沒有錯位", not RA.time_shift("09:30", {"09:30": dict(Y)}, {"09:30": P}, {}))

tday = {"open": 10, "high": 11, "low": 9, "close": 10.5}
tb = {"09:30": dict(BAR, high=11, low=9), "15:45": dict(BAR, close=10.5)}
check("第一類兩關都過 → td_replace", RA.judge_cat1(Y, dict(Y), tday, tb)[0::3] == ("td_replace", True))
check("第一類 TD 15 分超出 TD 日線 → kept_marked",
      RA.judge_cat1(Y, dict(Y), tday, dict(tb, x={"open": 10, "high": 12, "low": 9, "close": 10}))[:3:2]
      == ("kept_marked", "第一關不過：TD 15 分對 TD 日線不自洽"))
check("第一類末根收盤≠TD 日線收盤 → 第一關不過",
      RA.judge_cat1(Y, dict(Y), tday, {"15:45": dict(BAR, close=10.4)})[2].startswith("第一關"))
check("第一類三家日線差太大 → 第二關不過",
      RA.judge_cat1({**Y, "open": 10.2}, dict(Y), tday, tb)[2].startswith("第二關"))
check("第一類差在 0.011 內算接近", RA.judge_cat1({**Y, "open": 10.011}, dict(Y), tday, tb)[0] == "td_replace")
check("第一類 TD 缺 → td_missing", RA.judge_cat1(Y, Y, None, {})[0] == "td_missing")

rows = [dict(id="a", status="open", outcome="", attempts=0, td_file="", outcome_detail=""),
        dict(id="b", status="open", outcome="", attempts=0, td_file="", outcome_detail=""),
        dict(id="c", status="closed", outcome="yahoo_fixed", attempts=1, td_file="", outcome_detail="")]
vs = [dict(id="a", outcome="kept_marked", reason="", detail="x", close=True, td_file="", judged_at="2026-12-09T10:00"),
      dict(id="b", outcome="yahoo_wrong", reason="", detail="y", close=False, td_file="f.parquet",
           judged_at="2026-12-09T10:00"),
      dict(id="c", outcome="kept_marked", reason="", detail="z", close=True, td_file="", judged_at="2026-12-09T10:00")]
check("評理合併：close→closed、其餘照填", DC.apply_verdicts(rows, vs) == (2, 1) and rows[0]["status"] == "closed"
      and rows[1]["status"] == "open" and rows[1]["td_file"] == "f.parquet" and rows[1]["attempts"] == 1, rows)
check("評理合併：同一筆只套一次、已結案不改", DC.apply_verdicts(rows, vs) == (0, 0) and rows[2]["outcome"] == "yahoo_fixed")
check("待修清單 23 欄（2026-12-24 加 4 欄）", len(DC.RL_COLS) == 23 and DC.RL_COLS[17:19] == ["td_file", "outcome_detail"]
      and DC.RL_COLS[-4:] == ["category_code", "reason_code", "tier0", "tier0_basis"])

# ══ C. 整段：快照→挑單→抓→評理 ══════════════════════════════════
D = "2026-12-08"
HF = FakeHF()
M = FakeMongo()


def put_upload(day, daily_rows, m15_rows):
    files = {"daily.parquet": pq(pd.DataFrame(daily_rows)), "m15.parquet": pq(pd.DataFrame(m15_rows)),
             "h1.parquet": pq(pd.DataFrame(columns=["asset", "symbol", "timestamp", "open", "high", "low", "close",
                                                    "volume", "source"]))}
    for n, b in files.items():
        HF.files["%s/%s/%s" % (DC.UP, day, n)] = b
    HF.files["%s/%s/manifest.json" % (DC.UP, day)] = json.dumps(
        {"files": {n: {"sha256": hashlib.sha256(b).hexdigest()} for n, b in files.items()}})


def m15(sym, day, px, src="yahoo"):
    out = []
    for m in range(9 * 60 + 30, 15 * 60 + 46, 15):
        out.append(dict(asset="stock", symbol=sym, timestamp="%sT%02d:%02d:00-05:00" % (day, m // 60, m % 60),
                        volume=100, source=src, **px))
    return out


YD = dict(open=10.0, high=11.0, low=9.0, close=10.5)
BAD = dict(open=20.0, high=22.0, low=18.0, close=21.0)
put_upload(D, [dict(asset="stock", symbol="AAA", date=D, volume=1000, source="yahoo", **YD),
               dict(asset="stock", symbol="BBB", date=D, volume=1000, source="yahoo", **YD),
               dict(asset="stock", symbol="OLD", date="2026-12-07", volume=1000, source="yahoo", **YD)],
           m15("BBB", D, BAD)[:1] + m15("BBB", D, YD)[1:])          # Yahoo 09:30 那根壞
HF.files["%s/%s.parquet" % (DC.REF, D)] = pq(pd.DataFrame([dict(polygon_ticker="AAA", date=D, volume=1000,
                                                                **{**YD, "open": 10.3}),
                                                           dict(polygon_ticker="BBB", date=D, volume=1000, **YD)]))
rl = [DC.repair_item("AAA", "stock", D, "1d", "", "open", "日線 yahoo≠polygon", DC.CAT2, True, "2026-12-09"),
      DC.repair_item("BBB", "stock", D, "15min", "09:30", "ohlc", "15 分 yahoo≠polygon", DC.CAT2, True, "2026-12-09"),
      DC.repair_item("CCC", "stock", "2026-12-08", "15min", "10:00", "high", DC.R_HL, DC.CAT1, True, "2026-12-09")]
HF.files[DC.RL + "/repair_list.parquet"] = pq(pd.DataFrame(rl, columns=DC.RL_COLS))
BASE_FILES = dict(HF.files)        # 2026-12-11 參考檔情境用
log = []
pr = RA.prepare(M, HF, log.append, today=dt.date(2026, 12, 9))
its = {d["_id"]: d for d in M.find("CommData", "FetchItems")}
check("快照寫出（含 Yahoo 15 分整天、Polygon 日線）", "%s/%s.parquet" % (RA.SNAP, D) in HF.files, sorted(HF.files))
snap = pd.read_parquet(io.BytesIO(HF.files["%s/%s.parquet" % (RA.SNAP, D)]))
check("快照只收問題點的代號（OLD 不收；CCC 交表沒有）", set(snap["symbol"]) == {"AAA", "BBB"}, set(snap["symbol"]))
check("快照 BBB 15 分 26 根", int(((snap["symbol"] == "BBB") & (snap["kind"] == "yahoo_15min")).sum()) == 26)
check("挑單：第二類兩項、第一類未滿 45 天不排", sorted(its) == ["cert|2026-12-09|AAA|1day", "cert|2026-12-09|BBB|15min"],
      sorted(its))
check("內部需求建立：priority 0、running、長期", (M.find_one("CommData", "FetchJobs", {"_id": RA.JOB_ID}) or {}).get("priority")
      == 0)
check("第二類 15 分向 Polygon 要當天 15 分", its["cert|2026-12-09|BBB|15min"]["pg_tasks"] == ["aggs|15min|BBB|%s|%s" % (D, D)])
check("日誌不印代號", not any("AAA" in x or "BBB" in x for x in log), log)
pr2 = RA.prepare(M, HF, log.append, today=dt.date(2026, 12, 9))
check("同一天再跑不重複排", pr2["enqueued"] == 0 and len(list(M.find("CommData", "FetchItems"))) == 2, pr2)

T = FakeTD({"AAA": [D], "BBB": [D]})
RF.run_jobs(M, T, None, HF, log.append, False, 0, now_fn=NOW)
jd = RA.judge(M, HF, log.append)
check("Polygon 15 分還沒到 → BBB 等待", jd["judged"] == 1 and jd["waiting"] == 1, jd)
pcache = "_polygon_cache/15min/BBB/%s_%s.parquet" % (D, D)
HF.files[pcache] = pq(pd.DataFrame([dict(symbol="BBB", date=D, timestamp="%sT09:30:00-05:00" % D, volume=1, **YD)]))
M.update_one("CommData", "PolygonTasks", {"_id": "aggs|15min|BBB|%s|%s" % (D, D)},
             {"$set": {"status": "done", "result": {"path": pcache, "n": 1}}})
c0 = HF.commits
jd = RA.judge(M, HF, log.append)
check("2026-12-11 提交次數：評理檔 1 次＋釋放快取合併 1 次", HF.commits - c0 == 2 and not HF.pending, HF.commits - c0)
v = {x["id"]: x for x in RA.load_verdicts(HF)}
check("AAA：TD＝Yahoo → td_confirms_yahoo", v[rl[0]["id"]]["outcome"] == "td_confirms_yahoo", v)
check("BBB：TD＝Polygon≠Yahoo → yahoo_wrong＋TD 檔", v[rl[1]["id"]]["outcome"] == "yahoo_wrong"
      and v[rl[1]["id"]]["td_file"].startswith("_repair/results/%s/" % RA.JOB_ID), v)
check("評完刪項目、release Polygon 工作", not list(M.find("CommData", "FetchItems"))
      and not list(M.find("CommData", "PolygonTasks")) and pcache not in HF.files)
check("評理檔不含價格欄", set(pd.read_parquet(io.BytesIO(HF.files[RA.VERD + "/verdicts.parquet"])).columns) == set(RA.V_COLS))
rows = DC.load_repair(HF)
DC.apply_verdicts(rows, RA.load_verdicts(HF))
st2 = {r["symbol"]: r for r in rows}
check("每日認證合併：AAA 結案、BBB 未結", st2["AAA"]["status"] == "closed" and st2["BBB"]["status"] == "open")
RA.prepare(M, HF, log.append, today=dt.date(2026, 12, 10))
check("評過的不再排", not list(M.find("CommData", "FetchItems")))
check("已無未評理問題點的日期快照刪除（CCC 仍等 45 天 → 保留）", "%s/%s.parquet" % (RA.SNAP, D) in HF.files)

# ══ D. 2026-12-11 認證當晚留了 Polygon 偏差 bar → 評理不排 Polygon 工作、當天評完 ══════════
HF2, M2 = FakeHF(), FakeMongo()
HF2.files = dict(BASE_FILES)
HF2.files[RA.polyref_path(D)] = pq(pd.DataFrame([dict(id=rl[1]["id"], symbol="BBB", polygon_ticker="BBB", date=D,
                                                       layer="15min", timestamp="%sT09:30:00-05:00" % D, volume=100,
                                                       source="polygon", **YD)], columns=DC.PREF_COLS))
pr3 = RA.prepare(M2, HF2, log.append, today=dt.date(2026, 12, 9))
its3 = {d["_id"]: d for d in M2.find("CommData", "FetchItems")}
check("有參考檔 → BBB 不排 Polygon 工作", its3["cert|2026-12-09|BBB|15min"]["pg_tasks"] == [] and pr3["pg_ref"] == 1
      and not list(M2.find("CommData", "PolygonTasks")), pr3)
RF.run_jobs(M2, FakeTD({"AAA": [D], "BBB": [D]}), None, HF2, log.append, False, 0, now_fn=NOW)
jd3 = RA.judge(M2, HF2, log.append)
v3 = {x["id"]: x for x in RA.load_verdicts(HF2)}
check("當天就評完兩筆（不等 Polygon 工人）", jd3["judged"] == 2 and jd3["waiting"] == 0, jd3)
check("BBB：參考檔 Polygon＝TD≠Yahoo → yahoo_wrong", v3[rl[1]["id"]]["outcome"] == "yahoo_wrong", v3)
check("參考檔不被評理刪除", RA.polyref_path(D) in HF2.files)
check("日誌不印代號", not any("AAA" in x or "BBB" in x for x in log), log)

print("\n通過 %d、失敗 %d" % (len(PASS), len(FAIL)))
sys.exit(1 if FAIL else 0)
