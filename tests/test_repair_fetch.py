# -*- coding: utf-8 -*-
"""repair_fetch.py 離線測試（假 Mongo、假 TD、假 Polygon、假 dataset；不連網）。用法：python tests/test_repair_fetch.py"""
import copy
import datetime as dt
import io
import json
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import repair_fetch as RF          # noqa: E402
import polygon_worker as PW        # noqa: E402
from courier import twelvedata as TDM   # noqa: E402

PASS, FAIL = [], []


def check(name, ok, info=""):
    (PASS if ok else FAIL).append(name)
    print(("✅ " if ok else "❌ ") + name + ("" if ok else "  ← %s" % (info,)))


# ── 假 Mongo ──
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
        if upsert and not any(_match(d, q) for d in c.values()):     # 12-07 Polygon 待辦清單用 upsert
            d = dict(q)
            for k, v in (u.get("$setOnInsert") or {}).items():
                _set(d, k, v)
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
                for k, v in (u.get("$push") or {}).items():
                    lst = _get(d, k) or []
                    lst.append(v)
                    _set(d, k, lst)
                return R(1)
        return R(0)

    def delete_many(self, db, col, q):
        c = self.col(db, col)
        ks = [k for k, d in c.items() if _match(d, q)]
        for k in ks:
            del c[k]
        return R(len(ks))

    def delete_one(self, db, col, q):
        c = self.col(db, col)
        for k, d in list(c.items()):
            if _match(d, q):
                del c[k]
                return R(1)
        return R(0)

    def db_stats(self, db):
        return {"dataSize": 50e6}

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


def td_values(interval, dates):
    out = []
    for d in dates:
        if interval == "1day":
            out.append({"datetime": d, "open": "10", "high": "11", "low": "9", "close": "10.5", "volume": "1000"})
        else:
            for hm in ("09:25", "09:30", "15:55", "16:00"):
                out.append({"datetime": "%s %s:00" % (d, hm), "open": "10", "high": "11", "low": "9", "close": "10.5",
                            "volume": "100"})
    return out


class FakeTD:
    def __init__(self, have, usage=0, quota_after=None, error_syms=(), plan_syms=()):
        self.have, self.u, self.calls, self.quota_after, self.err = have, usage, 0, quota_after, set(error_syms)
        self.plan = set(plan_syms)

    def usage(self):
        return self.u

    def series(self, sym, interval, a, b):
        if self.quota_after is not None and self.calls >= self.quota_after:
            return "quota_day", None
        self.calls += 1
        self.u += 1
        if sym in self.err:
            return "error", None
        if sym in self.plan:
            return "plan_restricted", None
        ds = [d for d in self.have.get(sym, []) if a <= d <= b]
        return ("ok", td_values(interval, ds)) if ds else ("not_found", None)


class FakePG:
    def __init__(self):
        self.calls = 0

    def grouped_raw(self, day):      # 12-07：Polygon 側也會抓日線備份；這裡只計 aggs 次數
        return {"results": []}

    def aggs_raw(self, sym, mult, span, a, b):
        self.calls += 1
        res = []
        d = dt.date.fromisoformat(a)
        while d <= dt.date.fromisoformat(b):
            t = dt.datetime.combine(d, dt.time(0, 0), tzinfo=RF.ET) if span == "day" else \
                dt.datetime.combine(d, dt.time(9, 30), tzinfo=RF.ET)
            res.append({"t": int(t.timestamp() * 1000), "o": 10.0, "h": 11.0, "l": 9.0, "c": 10.5 * 1.0004, "v": 1100})
            d += dt.timedelta(days=1)
        return {"results": res}


# ── 純函數 ──
check("帶 -DELISTED 無 td_symbol → 不抓", RF.fetch_symbol({"symbol": "ABC-DELISTED"}) is None)
check("有 td_symbol 用 td_symbol", RF.fetch_symbol({"symbol": "ABC-DELISTED", "td_symbol": "ABC"}) == "ABC")
check("5 分 2020 前算超出深度", RF.split_dates({"interval": "5min", "dates": ["2019-06-03", "2021-01-04"]}) ==
      (["2021-01-04"], ["2019-06-03"]))
ch = RF.plan_chunks("5min", ["2025-01-02", "2025-02-03", "2025-04-30", "2025-05-01"])
check("5 分按 84 天切段", ch == [("2025-01-02", "2025-02-03"), ("2025-04-30", "2025-05-01")], ch)
check("日線一段", RF.plan_chunks("1day", ["2023-01-17", "2025-07-23"]) == [("2023-01-17", "2025-07-23")])
job = {"_id": "J", "stages": [{"name": "control", "gate": True}, {"name": "problem"}], "sources": ["td"]}
check("需求格式對", RF.validate_job(job) == [])
check("sources 只收 td", RF.validate_job(dict(job, sources=["polygon"])) != [])
check("段名重複擋", RF.validate_job(dict(job, stages=[{"name": "a"}, {"name": "a"}])) != [])
items = [{"symbol": "AAA", "stage": "control", "interval": "1day", "dates": ["2025-03-03", "2025-03-05"]},
         {"symbol": "BBB-DELISTED", "stage": "control", "interval": "1day", "dates": ["2023-01-17"]},
         {"symbol": "CCC", "stage": "nope", "interval": "1day", "dates": ["2023-01-17"]},
         {"symbol": "DDD", "stage": "problem", "interval": "5min", "dates": ["2019-01-02", "2025-03-04"]}]
e = RF.estimate(job, items)
check("預審：credits（AAA 1＋DDD 1）", e["credits"] == 2, e)
check("預審：格式錯 1、無對應 1、超出深度 1", (e["bad_items"], e["no_symbol_map"], e["out_of_range"]) == (1, 1, 1), e)
check("active_stage：未開始→跑第 0 段", RF.active_stage(job) == (0, "run"))
j2 = copy.deepcopy(job)
j2["stages"][0]["status"] = "wait_ack"
check("active_stage：等確認", RF.active_stage(j2) == (0, "wait"))
j2["stages"][0]["ack"] = True
check("active_stage：已確認→advance", RF.active_stage(j2) == (0, "advance"))
rows, got = RF.parse_td("5min", td_values("5min", ["2025-03-04"]), ["2025-03-04"])
check("5 分只收 09:30～15:55", [r["timestamp"][11:16] for r in rows] == ["09:30", "15:55"], rows)
check("5 分時間帶美東時區", rows[0]["timestamp"].endswith("-05:00"), rows[0]["timestamp"])
rows, got = RF.parse_td("1day", td_values("1day", ["2025-03-03", "2025-03-04"]), ["2025-03-03"])
check("日線只收要的日期", got == {"2025-03-03"} and len(rows) == 1)

# ── Budget ──
class U:
    def __init__(self, seq):
        self.seq = list(seq)

    def usage(self):
        return self.seq.pop(0) if self.seq else None


b = RF.Budget(U([598]), cap=600)
check("額度 598 可再抓", b.ok())
b.spent(2)
check("自算到 600 停", not b.ok())
b = RF.Budget(U([None, None]), cap=600, sleep=lambda s: None, log=lambda m: None)
check("開跑查不到用量（重查也失敗）→ 保守停", (not b.ok()) and b.unknown)
b = RF.Budget(U([None, 100]), cap=600, sleep=lambda s: None)
check("第一次查不到、重查查到 → 照常", b.ok() and b.base == 101 and not b.unknown)
b = RF.Budget(U([500, None, None]), cap=600, sleep=lambda s: None)
b.ok(); b.spent(RF.USAGE_EVERY)
check("中途查不到 → 沿用上次＋自己計數", b.ok() and b.base == 501 and b.since == RF.USAGE_EVERY + 2)

# ── 門內 RepairTD：錯誤分類、例外不帶網址 ──
logs = []


class Resp:
    def __init__(self, j):
        self.j = j

    def json(self):
        return self.j


seq = [{"status": "error", "code": 404, "message": "**symbol** not found"}]
td = TDM.RepairTD(logs.append, sleep=lambda s: None, get=lambda *a, **k: Resp(seq.pop(0)))
td.key = "x"
check("TD 404 → not_found", td.series("X", "1day", "2025-01-02", "2025-01-03") == ("not_found", None))
td = TDM.RepairTD(logs.append, sleep=lambda s: None,
                  get=lambda *a, **k: Resp({"status": "error", "code": 429, "message": "run out of API credits for the day"}))
check("TD 當日額度用盡 → quota_day", td.series("X", "1day", "2025-01-02", "2025-01-03")[0] == "quota_day")


def boom(*a, **k):
    raise ValueError("https://api.twelvedata.com/time_series?apikey=SECRET")


td = TDM.RepairTD(logs.append, sleep=lambda s: None, get=boom)
td.series("X", "1day", "2025-01-02", "2025-01-03")
check("例外訊息不印網址與鑰匙", logs and not any("SECRET" in m or "http" in m for m in logs), logs)

# ── 12-02 查用量讀 daily_usage（current_usage 是本分鐘）──
td = TDM.RepairTD(logs.append, sleep=lambda s: None,
                  get=lambda *a, **k: Resp({"current_usage": 1, "plan_limit": 8, "daily_usage": 412, "plan_daily_limit": 800}))
check("查用量讀當日 daily_usage", td.usage() == 412)
td = TDM.RepairTD(logs.append, sleep=lambda s: None, get=lambda *a, **k: Resp({"code": 429, "message": "run out for the day"}))
check("查用量回錯誤格式 → None", td.usage() is None)

# ── 12-02 日常鑰匙：先 TWELVE_KEY_2，用完自動換 TWELVE_KEY；補抓站只用 TWELVE_KEY ──
_env = {k: os.environ.get(k) for k in ("TWELVE_KEY", "TWELVE_KEY_2")}
os.environ["TWELVE_KEY"], os.environ["TWELVE_KEY_2"] = "REPAIRKEY", "DAILYKEY"
check("日常鑰匙順序", TDM.daily_keys() == ["DAILYKEY", "REPAIRKEY"])
check("補抓站只用 TWELVE_KEY", TDM.RepairTD(logs.append).key == "REPAIRKEY")
used = []


def gget(url, params=None, headers=None, timeout=None):
    k = headers["Authorization"].split()[-1]
    used.append(k)
    if k == "DAILYKEY":
        return Resp({"code": 429, "status": "error", "message": "You have run out of API credits for the day."})
    return Resp({"AAPL": {"values": [{"datetime": "2026-12-01", "close": "1", "volume": "2"}]}, "MSFT": {"values": []}})


snap = TDM.gate_snapshot(["AAPL", "MSFT"], logs.append, get=gget)
check("閘門：日常那把用完 → 自動換另一把", used == ["DAILYKEY", "REPAIRKEY"] and snap and "AAPL" in snap, (used, snap))
used.clear()
rt = TDM.RawTD(logs.append, sleep=lambda s: None,
               get=lambda url, params=None, headers=None, timeout=None: gget(url, params, headers, timeout) if False else
               (used.append(headers["Authorization"].split()[-1]) or
                (Resp({"code": 429, "message": "run out of API credits for the day"}) if headers["Authorization"].endswith("DAILYKEY")
                 else Resp({"status": "ok", "values": [{"datetime": "2026-12-01"}]}))))
v1 = rt.daily_none("AAPL")
v2 = rt.daily_none("MSFT")
check("raw_writer：換把後續用新那把、不再回頭", v1 and v2 and used == ["DAILYKEY", "REPAIRKEY", "REPAIRKEY"], used)
used.clear()
rt = TDM.RawTD(logs.append, sleep=lambda s: None,
               get=lambda url, params=None, headers=None, timeout=None: (used.append(1) or
                   Resp({"code": 429, "message": "run out of API credits for the day"})))
check("raw_writer：兩把都用完 → 停", rt.daily_none("AAPL") is None and rt.day_exhausted and len(used) == 2)
os.environ.pop("TWELVE_KEY_2")
check("沒設 TWELVE_KEY_2 → 日常退回只用 TWELVE_KEY", TDM.daily_keys() == ["REPAIRKEY"])
check("日誌不印鑰匙", not any("DAILYKEY" in m or "REPAIRKEY" in m for m in logs))
for k, v in _env.items():
    if v is None:
        os.environ.pop(k, None)
    else:
        os.environ[k] = v

# ── 整體流程 ──
M = FakeMongo()
M.put("Tickets", {"_id": "T1", "to": "datacenter", "status": "working", "round": 1, "replies": [], "type": "fetch_request"})
M.put("FetchJobs", {"_id": "J1", "ticket": "T1", "status": "draft", "priority": 5, "created_at": "2026-12-03",
                    "stages": [{"name": "control", "gate": True}, {"name": "problem"}], "sources": ["td"]})
for it in [{"symbol": "AAA", "stage": "control", "interval": "1day", "dates": ["2025-03-03", "2025-03-05"]},
           {"symbol": "BBB-DELISTED", "stage": "control", "interval": "1day", "dates": ["2025-03-03"]},
           {"symbol": "CCC", "stage": "control", "interval": "1day", "dates": ["2025-03-03", "2025-03-05"]},
           {"symbol": "EEE", "stage": "control", "interval": "1day", "dates": ["2025-03-03"]},
           {"symbol": "DDD", "stage": "problem", "interval": "5min", "dates": ["2025-03-04"]}]:
    M.put("FetchItems", dict(it, _id="J1|%s|%s|%s" % (it["stage"], it["interval"], it["symbol"]), job="J1",
                             asset="stock", status="pending"))
log = []
RF.do_precheck(M, log.append, False, 50.0)
j = M.find_one("CommData", "FetchJobs", {"_id": "J1"})
check("預審寫入 estimate", j["estimate"]["credits"] == 4 and j["status"] == "draft", j.get("estimate"))
check("預審在工單追加 progress", len(M.find_one("CommData", "Tickets", {"_id": "T1"})["replies"]) == 1)
check("預審第二次內容沒變不重寫", RF.do_precheck(M, log.append, False, 50.0) == 0)
check("日誌不印代號", not any(s in "".join(log) for s in ("AAA", "CCC", "DDD")), log)

TD = FakeTD({"AAA": ["2025-03-03", "2025-03-05"], "CCC": ["2025-03-03"], "DDD": ["2025-03-04"]})
HF = FakeHF()
s = RF.run_jobs(M, TD, FakePG(), HF, log.append, False, 0, rnd=random.Random(1))
check("draft 不開抓", TD.calls == 0 and s["items"] == 0, s)

M.update_one("CommData", "FetchJobs", {"_id": "J1"}, {"$set": {"status": "queued"}})
s = RF.run_jobs(M, TD, FakePG(), HF, log.append, False, 0, rnd=random.Random(1))
it = {d["symbol"]: d for d in M.find("CommData", "FetchItems", {"job": "J1"})}
check("ok", it["AAA"]["status"] == "ok" and it["AAA"]["n_bars"] == 2, it["AAA"])
check("DELISTED 不花額度記 no_symbol_map", it["BBB-DELISTED"]["reason"] == "no_symbol_map" and it["BBB-DELISTED"]["credits"] == 0)
check("partial 記缺的日子", it["CCC"]["status"] == "partial" and it["CCC"]["missing_dates"] == ["2025-03-05"], it["CCC"])
check("TD 沒有 → missing not_found", it["EEE"]["status"] == "missing" and it["EEE"]["reason"] == "not_found")
check("gate 段跑完 → wait_ack，下一段不跑", M.find_one("CommData", "FetchJobs", {"_id": "J1"})["status"] == "wait_ack"
      and it["DDD"]["status"] == "pending", s)
pq = [p for p in HF.files if p.endswith(".parquet")]
check("數據寫 dataset、Mongo 只記路徑", len(pq) == 1 and it["AAA"]["result_file"] == pq[0] and "open" not in it["AAA"], pq)
import pandas as pd   # noqa: E402
df = pd.read_parquet(io.BytesIO(HF.files[pq[0]]))
check("parquet 欄位與列數", list(df.columns) == RF.COLS and len(df) == 3, df.shape)
man = json.loads(HF.files["_repair/results/J1/manifest.json"])
check("manifest 記 sha256", man["files"][pq[0]]["rows"] == 3 and len(man["files"][pq[0]]["sha256"]) == 64)

s = RF.run_jobs(M, TD, FakePG(), HF, log.append, False, 0, rnd=random.Random(1))
check("沒確認就不進下一段", it["DDD"]["status"] == "pending" and s["items"] == 0)
M.update_one("CommData", "FetchJobs", {"_id": "J1"}, {"$set": {"stages.0.ack": True}})
RF.POLY_SAMPLE = 1.0
s = RF.run_jobs(M, TD, FakePG(), HF, log.append, False, 0, rnd=random.Random(1),
                now_fn=lambda: dt.datetime(2026, 1, 5, 21, 0, tzinfo=RF.ET))
j = M.find_one("CommData", "FetchJobs", {"_id": "J1"})
d = M.find_one("CommData", "FetchItems", {"symbol": "DDD"})
check("確認後跑下一段、全部完成", d["status"] == "ok" and d["n_bars"] == 2 and j["stages"][0]["status"] == "done", (d, j["stages"]))
s2 = RF.run_jobs(M, TD, FakePG(), HF, log.append, False, 0)
check("全部段完成 → done", M.find_one("CommData", "FetchJobs", {"_id": "J1"})["status"] == "done")
cmp = [p for p in HF.files if p.startswith("_repair/poly_vs_td/rows/")]
summ = json.loads(HF.files["_repair/poly_vs_td/summary.json"])
g = summ["groups"].get("5min|stock") or {}
check("Polygon 伴隨比對寫 dataset＋統計", cmp and g.get("n") == 1 and g["close"]["within_0.05%"] == 1.0
      and abs(g["volume_ratio_pg_over_td"]["median"] - 11.0) < 1e-9, summ)

# ── 額度上限、當日用盡 ──
M2 = FakeMongo()
M2.put("FetchJobs", {"_id": "J2", "status": "queued", "stages": [{"name": "s"}], "sources": ["td"], "created_at": "x"})
for k in range(5):
    M2.put("FetchItems", {"_id": "J2|s|1day|S%d" % k, "job": "J2", "stage": "s", "interval": "1day", "symbol": "S%d" % k,
                          "dates": ["2025-03-03"], "status": "pending"})
TD2 = FakeTD({"S%d" % k: ["2025-03-03"] for k in range(5)}, usage=RF.TD_CAP - 3)   # 12-02：查用量本身計 1 → 剩 2 次
s = RF.run_jobs(M2, TD2, None, FakeHF(), log.append, False, 0)
check("用量到上限停、留 pending 隔晚續", s["stopped"] == "td_cap" and TD2.calls == 2 and
      sum(1 for _ in M2.find("CommData", "FetchItems", {"status": "pending"})) == 3, (s, TD2.calls))
TD3 = FakeTD({"S%d" % k: ["2025-03-03"] for k in range(5)}, quota_after=1)
s = RF.run_jobs(M2, TD3, None, FakeHF(), log.append, False, 0)
check("TD 回當日用盡就停", s["stopped"] == "td_quota_day" and
      sum(1 for _ in M2.find("CommData", "FetchItems", {"status": "pending"})) == 2, s)

# ── TD 一般錯誤：留 pending 重試，第 3 次記 missing ──
M3 = FakeMongo()
M3.put("FetchJobs", {"_id": "J3", "status": "queued", "stages": [{"name": "s"}], "sources": ["td"], "created_at": "x"})
M3.put("FetchItems", {"_id": "J3|s|1day|ERR", "job": "J3", "stage": "s", "interval": "1day", "symbol": "ERR",
                      "dates": ["2025-03-03"], "status": "pending"})
for n in range(3):
    RF.run_jobs(M3, FakeTD({}, error_syms={"ERR"}), None, FakeHF(), log.append, False, 0)
d = M3.find_one("CommData", "FetchItems", {"symbol": "ERR"})
check("錯誤重試 3 晚後記 missing／error", d["status"] == "missing" and d["reason"] == "error" and d["attempts"] == 3, d)

# ── TD 方案限定：直接 missing／plan_restricted，不重試；Polygon 只探查有沒有 ──
seq = [{"status": "error", "code": 404, "message": "This symbol is available starting with the Grow or Venture plan."}]
td = TDM.RepairTD(logs.append, sleep=lambda s: None, get=lambda *a, **k: Resp(seq.pop(0)))
td.key = "x"
check("TD 404 方案限定 → plan_restricted", td.series("X", "1day", "2025-01-02", "2025-01-03") == ("plan_restricted", None))
M4 = FakeMongo()
M4.put("FetchJobs", {"_id": "J4", "status": "queued", "stages": [{"name": "s"}], "sources": ["td"], "created_at": "x"})
M4.put("FetchItems", {"_id": "J4|s|1day|PLN", "job": "J4", "stage": "s", "interval": "1day", "symbol": "PLN", "asset": "stock",
                      "dates": ["2023-01-17", "2025-03-03", "2025-03-05"], "status": "pending"})
M4.put("FetchItems", {"_id": "J4|s|1day|PLD.A", "job": "J4", "stage": "s", "interval": "1day", "symbol": "PLD.A",
                      "dates": ["2025-03-03"], "status": "pending"})
PG4 = FakePG()
HF4 = FakeHF()
RF.run_jobs(M4, FakeTD({}, plan_syms={"PLN", "PLD.A"}), None, HF4, log.append, False, 0,
            now_fn=lambda: dt.datetime(2026, 12, 2, 21, 0, tzinfo=RF.ET))
check("12-07 主體不打 Polygon：方案限定先標 pending",
      M4.find_one("CommData", "FetchItems", {"symbol": "PLN"})["poly_probe"]["status"] == "pending")
NOW4 = lambda: dt.datetime(2026, 12, 2, 21, 0, tzinfo=RF.ET)   # noqa: E731
RF.request_polygon(M4, log.append, now_fn=NOW4)
check("12-07 探查寫進 Polygon 待辦清單（requested）",
      M4.find_one("CommData", "FetchItems", {"symbol": "PLN"})["poly_probe"]["status"] == "requested")
PW.run_chunk(M4, PG4, HF4, log.append, 1e18, now_fn=NOW4)
RF.shadow_audit(M4, HF4, log.append, now_fn=NOW4)
check("探查寫回後清單工作已 release", not list(M4.find("CommData", "PolygonTasks", {"kind": "probe"})))
d = M4.find_one("CommData", "FetchItems", {"symbol": "PLN"})
pp = d.get("poly_probe") or {}
check("方案限定直接記 missing、不重試", d["status"] == "missing" and d["reason"] == "plan_restricted" and not d.get("attempts"), d)
check("Polygon 探查只記數量（兩年內 2 天、找到 2 天）", pp.get("status") == "ok" and pp.get("dates_in_2y") == 2 and
      pp.get("dates_found") == 2 and pp.get("dates_wanted") == 3 and "close" not in json.dumps(pp), pp)
d2 = M4.find_one("CommData", "FetchItems", {"symbol": "PLD.A"})
check("帶點代號不問 Polygon（記 skipped）", d2["poly_probe"]["status"] == "skipped" and PG4.calls == 1, (d2, PG4.calls))
check("方案限定不寫結果檔", not any(p.endswith(".parquet") and not p.startswith(RF.SHADOW_PREFIX) for p in HF4.files))
check("這段跑完（沒有留 pending）", M4.find_one("CommData", "FetchJobs", {"_id": "J4"})["status"] == "done")

# ── Polygon 備份線：抓臨時檔、核對、全部核對完就刪；讓路；不放價格 ──
class FakeGroupedPG:
    def __init__(self, bad=()):
        self.calls, self.bad = [], set(bad)

    def grouped_raw(self, day):
        self.calls.append(day)
        if day in self.bad:
            return None
        res = [{"T": "AAA", "o": 10, "h": 11, "l": 9, "c": 10.5, "v": 1000},
               {"T": "CCC", "o": 10, "h": 11, "l": 9, "c": 10.6, "v": 1000},   # CCC 收盤差約 1% → diff
               {"T": "ZZZ", "o": 1, "h": 1, "l": 1, "c": 1, "v": 1}]          # 不在清單 → 不留
        return {"results": res}

    def aggs_raw(self, *a):
        return None


NOW = lambda: dt.datetime(2026, 12, 2, 21, 0, tzinfo=RF.ET)   # noqa: E731
M5 = FakeMongo()
M5.put("FetchJobs", {"_id": "J5", "status": "running", "created_at": "x", "sources": ["td"],
                     "stages": [{"name": "control", "gate": True, "status": "running"}, {"name": "problem"}]})
for sym, stage, dates in [("AAA", "control", ["2023-01-17", "2025-03-03"]), ("CCC", "control", ["2025-03-03"]),
                          ("OLD", "control", ["2023-01-17"]), ("XX-DELISTED", "control", ["2025-03-03"]),
                          ("AAA", "problem", ["2025-03-04"])]:
    M5.put("FetchItems", {"_id": "J5|%s|1day|%s" % (stage, sym), "job": "J5", "stage": stage, "interval": "1day",
                          "symbol": sym, "asset": "stock", "dates": dates, "status": "pending"})
HF5 = FakeHF()
TD5 = FakeTD({"AAA": ["2023-01-17", "2025-03-03"], "CCC": ["2025-03-03"], "OLD": ["2023-01-17"]})
RF.run_jobs(M5, TD5, None, HF5, log.append, False, 0, now_fn=NOW)
PG5 = FakeGroupedPG()
a0 = RF.shadow_audit(M5, HF5, log.append, now_fn=NOW)
check("12-07 主體 shadow_audit：備份還沒抓 → 只核對不需備份的（兩年前／DELISTED）、不等、不打 Polygon",
      a0["audited"] == 2 and PG5.calls == [], a0)
RF.request_polygon(M5, log.append, now_fn=NOW)
tk = {t["_id"]: t for t in M5.find("CommData", "PolygonTasks", {"type": "task"})}
check("寫進待辦：只近兩年、清單內日期（含未確認的 problem 段）",
      sorted(tk) == ["grouped|2025-03-03", "grouped|2025-03-04"] and
      all(t["requesters"] == ["repair:J5"] and t["level"] == PW.L1 and t.get("due_by") for t in tk.values()),
      sorted(tk))   # 2026-12-13 三級排隊：補抓站日線備份＝L1＋due_by
check("寫待辦不碰 audit", all("audit" not in d for d in M5.find("CommData", "FetchItems", {"job": "J5"})
                              if d["symbol"] in ("AAA", "CCC")))
w5 = PW.run_chunk(M5, PG5, HF5, log.append, 1e18, now_fn=NOW)
check("工人照清單抓兩天", w5["done"] == 2 and sorted(PG5.calls) == ["2025-03-03", "2025-03-04"], (w5, PG5.calls))
out = RF.shadow_audit(M5, HF5, log.append, now_fn=NOW)
it5 = {(d["stage"], d["symbol"]): d for d in M5.find("CommData", "FetchItems", {"job": "J5"})}
a1 = it5[("control", "AAA")]["audit"]
check("核對：AAA 吻合、只比近兩年那天", a1["status"] == "match" and a1["n"] == 1, a1)
check("核對：CCC 收盤差 → diff", it5[("control", "CCC")]["audit"]["status"] == "diff", it5[("control", "CCC")]["audit"])
check("核對：只有兩年前日期 → out_of_range", it5[("control", "OLD")]["audit"]["status"] == "out_of_range")
check("核對：DELISTED → out_of_range（不抓）", it5[("control", "XX-DELISTED")]["audit"]["status"] == "out_of_range")
check("problem 段 TD 還沒抓 → 不核對", "audit" not in it5[("problem", "AAA")])
check("audit 不放價格", not any(k in json.dumps(a1) for k in ('"open"', '"close"', '10.5')), a1)
check("核對列進統計（2 筆）", len(out["cmp_rows"]) == 2 and out["audited"] == 2, out["audited"])
left = sorted(t["_id"] for t in M5.find("CommData", "PolygonTasks", {"type": "task"}))
check("本需求都核對完的日期 release（沒人要就刪工作）、未完成的保留", left == ["grouped|2025-03-04"], left)
refs = sorted(p for p in HF5.files if p.startswith(PW.GROUPED_REF))
check("全市場參考檔留著（每日認證也用）", refs == [PW.GROUPED_REF + "/2025-03-03.parquet",
                                              PW.GROUPED_REF + "/2025-03-04.parquet"], refs)
check("不再寫補抓站臨時檔", not any(p.startswith(RF.SHADOW_PREFIX) for p in HF5.files))
check("清單不放價格", "10.5" not in json.dumps(list(M5.find("CommData", "PolygonTasks", {})), default=str))
RF.request_polygon(M5, log.append, now_fn=NOW)
PW.run_chunk(M5, PG5, HF5, log.append, 1e18, now_fn=NOW)
check("再跑：做過的不重抓、核對完的不再要", sorted(PG5.calls) == ["2025-03-03", "2025-03-04"], PG5.calls)
st_before = M5.find_one("CommData", "FetchJobs", {"_id": "J5"})["status"]
M7 = copy.deepcopy(M5)
M7.delete_one("CommData", "PolygonTasks", {"_id": "grouped|2025-03-04"})
RF.request_polygon(M7, log.append, now_fn=NOW)
for _ in range(PW.MAX_ATTEMPTS):
    PW.run_chunk(M7, FakeGroupedPG(bad={"2025-03-04"}), FakeHF(), log.append, 1e18, now_fn=NOW)
f7 = PW.get(M7, "grouped|2025-03-04")
check("Polygon 失敗只記在清單、不影響需求狀態", f7["status"] == "failed" and f7["attempts"] == PW.MAX_ATTEMPTS and
      M7.find_one("CommData", "FetchJobs", {"_id": "J5"})["status"] == st_before, f7)
P7 = FakeGroupedPG()
M7b = copy.deepcopy(M5)
M7b.update_one("CommData", "PolygonTasks", {"_id": "grouped|2025-03-04"}, {"$set": {"status": "pending"}})
PW.run_chunk(M7b, P7, FakeHF(), log.append, -1, now_fn=NOW)
check("時間到 → 不打 Polygon", P7.calls == [])

# ── 12-07 5 分抽樣：寫進待辦 → 工人抓存快取 → 主體讀來比、比完 release（快取一併刪）──
check("in_sample5 固定（同 id 同結果）", RF.in_sample5("X|s|5min|A") == RF.in_sample5("X|s|5min|A"))
ids = ["J8|s|5min|S%03d" % k for k in range(400)]
pct = sum(RF.in_sample5(x) for x in ids) / 4.0
check("in_sample5 約 5%", 1 <= pct <= 10, pct)
hit = [x for x in ids if RF.in_sample5(x)][0]
miss = [x for x in ids if not RF.in_sample5(x)][0]
M8 = FakeMongo()
M8.put("FetchJobs", {"_id": "J8", "status": "running", "created_at": "x", "sources": ["td"],
                     "stages": [{"name": "s", "status": "running"}]})
for _id, sym in ((hit, "AAA"), (miss, "BBB")):
    M8.put("FetchItems", {"_id": _id, "job": "J8", "stage": "s", "interval": "5min", "symbol": sym, "asset": "stock",
                          "dates": ["2025-03-03"], "status": "pending"})
HF8 = FakeHF()
RF.run_jobs(M8, FakeTD({"AAA": ["2025-03-03"], "BBB": ["2025-03-03"]}), None, HF8, log.append, False, 0, now_fn=NOW)
check("主體先跑、備份沒到 → 5 分不比、下次再比", RF.shadow_audit(M8, HF8, log.append, now_fn=NOW)["audited5"] == 0)
RF.request_polygon(M8, log.append, now_fn=NOW)
d8 = M8.find_one("CommData", "FetchItems", {"_id": hit})
check("只有抽中的那筆寫進待辦", (d8.get("shadow5") or {}).get("task") == "aggs|5min|AAA|2025-03-03|2025-03-03"
      and "shadow5" not in M8.find_one("CommData", "FetchItems", {"_id": miss}), d8.get("shadow5"))
check("抓之前比不了（不等）", RF.shadow_audit(M8, HF8, log.append, now_fn=NOW)["audited5"] == 0)
PG8 = FakePG()
PW.run_chunk(M8, PG8, HF8, log.append, 1e18, now_fn=NOW)
check("工人抓一次、存快取", PG8.calls == 1 and any(p.startswith(PW.CACHE + "/5min/") for p in HF8.files), PG8.calls)
o8 = RF.shadow_audit(M8, HF8, log.append, now_fn=NOW)
d8 = M8.find_one("CommData", "FetchItems", {"_id": hit})
check("主體讀備份比對（09:30 一根）", o8["audited5"] == 1 and len(o8["cmp_rows"]) == 1 and d8["cmp5"]["n"] == 1
      and d8["cmp5"]["status"] == "done", o8)
check("比完 release：快取檔、清單工作都刪", not any("/5min/" in p for p in HF8.files) and
      not list(M8.find("CommData", "PolygonTasks", {})))
check("比過不重比", RF.shadow_audit(M8, HF8, log.append, now_fn=NOW)["audited5"] == 0)
check("日線不再做 5% 抽樣", RF.poly_compare(FakePG(), {"interval": "1day", "symbol": "A"}, [{"date": "2026-01-02"}],
                                       dt.date(2026, 1, 5), random.Random(0)) == [])

# ── 工單預審辨識 fetch_request ──
import run_tickets as RT   # noqa: E402
v = RT.classify({"type": "fetch_request"}, {})
check("run_tickets 把 fetch_request 交給補抓站", v[0] == "needs_human" and v[1] == "fetch_request", v)

# ══ 2026-12-03 新時間表：兩把依序用光、時間窗、日常那把保護 ══
class FakeTD2(FakeTD):
    """兩把：各自的當日用量；next_key 換把。"""
    def __init__(self, have, usages, quota_at=None):
        super().__init__(have)
        self.us, self.k, self.quota_at, self.by_key = list(usages), 0, quota_at or {}, [0] * len(usages)

    def usage(self):
        self.us[self.k] += 1           # 查詢本身計 1
        return self.us[self.k] - 1

    def next_key(self):
        if self.k + 1 >= len(self.us):
            return False
        self.k += 1
        return True

    def series(self, sym, interval, a, b):
        if self.k in self.quota_at and self.by_key[self.k] >= self.quota_at[self.k]:
            return "quota_day", None
        self.us[self.k] += 1
        self.by_key[self.k] += 1
        self.calls += 1
        ds = [d for d in self.have.get(sym, []) if a <= d <= b]
        return ("ok", td_values(interval, ds)) if ds else ("not_found", None)


def mk_m(n):
    m = FakeMongo()
    m.put("FetchJobs", {"_id": "J9", "status": "queued", "stages": [{"name": "s"}], "sources": ["td"], "created_at": "x"})
    for k in range(n):
        m.put("FetchItems", {"_id": "J9|s|1day|S%d" % k, "job": "J9", "stage": "s", "interval": "1day", "symbol": "S%d" % k,
                             "dates": ["2025-03-03"], "status": "pending"})
    return m


HAVE = {"S%d" % k: ["2025-03-03"] for k in range(10)}
T = FakeTD2(HAVE, [RF.TD_CAP - 3, RF.TD_CAP - 4])
m9 = mk_m(10)
s = RF.run_jobs(m9, T, None, FakeHF(), log.append, False, 0)
check("12-03 第一把到上限 → 換第二把繼續、第二把也到上限才停", s["stopped"] == "td_cap" and T.by_key == [2, 3]
      and sum(1 for _ in m9.find("CommData", "FetchItems", {"status": "pending"})) == 5, (s, T.by_key))
T = FakeTD2(HAVE, [RF.TD_CAP - 3])
s = RF.run_jobs(mk_m(10), T, None, FakeHF(), log.append, False, 0)
check("12-03 只有一把（不准用日常那把）→ 照舊到上限停", s["stopped"] == "td_cap" and T.by_key == [2], (s, T.by_key))
T = FakeTD2(HAVE, [0, 0], quota_at={0: 3})
m9 = mk_m(5)
s = RF.run_jobs(m9, T, None, FakeHF(), log.append, False, 0)
check("12-03 第一把 TD 回當日用盡 → 換第二把重抓同一筆、全部完成", not s["stopped"] and T.by_key == [3, 2]
      and sum(1 for _ in m9.find("CommData", "FetchItems", {"status": "ok"})) == 5, (s, T.by_key))
T = FakeTD2(HAVE, [0, 0], quota_at={0: 1, 1: 1})
s = RF.run_jobs(mk_m(5), T, None, FakeHF(), log.append, False, 0)
check("12-03 兩把都回當日用盡 → 停", s["stopped"] == "td_quota_day" and T.by_key == [1, 1], (s, T.by_key))

UTC = dt.timezone.utc
check("12-03 時間窗：UTC 15:00 → 還有 8.5 小時", RF.window_left_s(dt.datetime(2026, 12, 3, 15, 0, tzinfo=UTC)) == 8 * 3600 + 1800)
check("12-03 時間窗：UTC 23:30 後 → 0（不開始）", RF.window_left_s(dt.datetime(2026, 12, 3, 23, 40, tzinfo=UTC)) == 0)
check("12-03 時間窗：UTC 00:30（DC 剛開始）→ 還有 23 小時", RF.window_left_s(dt.datetime(2026, 12, 4, 0, 30, tzinfo=UTC)) == 23 * 3600)

ET9 = RF.ET
LT = RF.last_trading_day
check("12-03 最近交易日：週四 10:00 → 週三", LT(dt.datetime(2026, 12, 3, 10, 0, tzinfo=ET9), set()) == dt.date(2026, 12, 2))
check("12-03 最近交易日：週四 19:30 → 週四", LT(dt.datetime(2026, 12, 3, 19, 30, tzinfo=ET9), set()) == dt.date(2026, 12, 3))
check("12-03 最近交易日：週日 → 週五", LT(dt.datetime(2026, 12, 6, 10, 0, tzinfo=ET9), set()) == dt.date(2026, 12, 4))
check("12-03 最近交易日：週一 10:00、上週五休市 → 上週四",
      LT(dt.datetime(2026, 12, 28, 10, 0, tzinfo=ET9), {"2026-12-25"}) == dt.date(2026, 12, 24))
mm = FakeMongo()
mm.col("StockData", "Configs")["c"] = {"_id": "c", "type": "market_calendar", "holidays": []}
mm.col("StockData", "System_State")["g"] = {"_id": "g", "id": "global", "after_hours_done_2026-12-02": True}
check("12-03 日常那把：最近交易日 DC 已完成 → 可用",
      RF.daily_key_allowed(mm, dt.datetime(2026, 12, 3, 10, 0, tzinfo=ET9)) == (True, "2026-12-02"))
check("12-03 日常那把：DC 還沒完成（週四 19:30 手動跑）→ 不用",
      RF.daily_key_allowed(mm, dt.datetime(2026, 12, 3, 19, 30, tzinfo=ET9)) == (False, "2026-12-03"))

os.environ["TWELVE_KEY"], os.environ["TWELVE_KEY_2"] = "REPAIRKEY", "DAILYKEY"
lg = []
r = TDM.RepairTD(lg.append)
check("12-03 RepairTD 預設不碰日常那把", r.key == "REPAIRKEY" and not r.next_key(), r.key)
r = TDM.RepairTD(lg.append, allow_daily=True)
ok1 = r.key == "REPAIRKEY" and r.next_key() and r.key == "DAILYKEY" and not r.next_key()
check("12-03 RepairTD allow_daily：補抓那把 → 日常那把", ok1 and r.label() == "日常那把")
check("12-03 換把日誌不印鑰匙", bool(lg) and all("KEY" not in x for x in lg), lg)
os.environ["TWELVE_KEY_2"] = "REPAIRKEY"
check("12-03 兩把相同時不算第二把", not TDM.RepairTD(lg.append, allow_daily=True).next_key())
os.environ.pop("TWELVE_KEY_2")
check("12-03 沒設第二把 → 只用補抓那把", not TDM.RepairTD(lg.append, allow_daily=True).next_key())

print("\n通過 %d、失敗 %d" % (len(PASS), len(FAIL)))
sys.exit(1 if FAIL else 0)
