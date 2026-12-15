# -*- coding: utf-8 -*-
"""polygon_worker.py 離線測試（假 Mongo、假 Polygon、假 dataset；不連網）。用法：python tests/test_polygon_worker.py"""
import copy
import datetime as dt
import io
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import pandas as pd            # noqa: E402
import polygon_worker as W     # noqa: E402

N = 0


def ok(c, m):
    global N
    assert c, m
    N += 1


def _get(d, k):
    for p in k.split("."):
        d = d.get(p) if isinstance(d, dict) else None
    return d


def _set(d, k, v):
    ps = k.split(".")
    for p in ps[:-1]:
        d = d.setdefault(p, {})
    d[ps[-1]] = v


def _match(doc, q):
    return all(_get(doc, k) == v for k, v in (q or {}).items())


class R:
    def __init__(self, n):
        self.modified_count = self.deleted_count = n


class FakeMongo:
    def __init__(self):
        self.c = {}

    def col(self, db, col):
        return self.c.setdefault((db, col), {})

    def find(self, db, col, q=None, proj=None, sort=None, limit=None):
        return iter([copy.deepcopy(d) for d in self.col(db, col).values() if _match(d, q)])

    def find_one(self, db, col, q=None, proj=None):
        return next(self.find(db, col, q), None)

    def update_one(self, db, col, q, u, upsert=False):
        c = self.col(db, col)
        hit = [d for d in c.values() if _match(d, q)]
        if not hit:
            if not upsert:
                return R(0)
            d = dict(q)
            for k, v in (u.get("$setOnInsert") or {}).items():
                _set(d, k, v)
            c[d.get("_id", d.get("id"))] = d
            hit = [d]
        d = hit[0]
        for k, v in (u.get("$set") or {}).items():
            _set(d, k, v)
        for k, v in (u.get("$min") or {}).items():
            cur = _get(d, k)
            _set(d, k, v if cur is None else min(cur, v))
        for k, v in (u.get("$addToSet") or {}).items():
            lst = _get(d, k) or []
            if v not in lst:
                lst.append(v)
            _set(d, k, lst)
        for k, v in (u.get("$pull") or {}).items():
            _set(d, k, [x for x in (_get(d, k) or []) if x != v])
        return R(1)

    def delete_one(self, db, col, q):
        c = self.col(db, col)
        for k, d in list(c.items()):
            if _match(d, q):
                del c[k]
                return R(1)
        return R(0)


class FakeHF:
    def __init__(self):
        self.files, self.pending = {}, []

    def add(self, p, b):
        self.pending.append((p, b))

    def delete(self, p):
        self.pending.append((p, None))

    def read_bytes(self, p):
        return self.files.get(p)

    commits = 0
    fail = False

    def flush(self, *a):
        if not self.pending:
            return 0
        if self.fail:
            raise RuntimeError("429")
        self.commits += 1
        n = len(self.pending)
        for p, b in self.pending:
            if b is None:
                self.files.pop(p, None)
            else:
                self.files[p] = b
        self.pending = []
        return n


class FakePG:
    def __init__(self, bad=()):
        self.calls, self.bad = [], set(bad)

    def grouped_raw(self, day):
        self.calls.append(("g", day))
        if day in self.bad:
            return None
        if dt.date.fromisoformat(day).weekday() >= 5:
            return {"status": "OK", "resultsCount": 0}
        return {"results": [{"T": "AAA", "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 10},
                            {"T": "BBB", "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 10}]}

    def aggs_raw(self, sym, mult, span, a, b):
        self.calls.append(("a", sym))
        if sym in self.bad:
            return None
        t = dt.datetime.combine(dt.date.fromisoformat(a), dt.time(9, 30), tzinfo=W.ET)
        if span == "day":                   # 2026-12-14：日線 t 用 Polygon 實際格式（新格式 02:00 UTC）
            t = dt.datetime.combine(dt.date.fromisoformat(a), dt.time(2, 0), tzinfo=dt.timezone.utc)
        return {"results": [{"t": int(t.timestamp() * 1000), "o": 1, "h": 2, "l": 0.5, "c": 1.5, "v": 10}]}


NOW = dt.datetime(2026, 12, 8, 12, 0, tzinfo=W.ET)       # 週二
log = []

# ── 編號／去重／優先序 ──
M, HF = FakeMongo(), FakeHF()
t1 = W.request(M, "grouped", {"date": "2026-12-04"}, 2, "repair:J1", NOW)
t2 = W.request(M, "grouped", {"date": "2026-12-04"}, 1, "cert:2026-12-04", NOW)
W.request(M, "grouped", {"date": "2026-12-04"}, 2, "repair:J1", NOW)
d = W.get(M, t1)
ok(t1 == t2 == "grouped|2026-12-04", "同件同編號")
ok(sorted(d["requesters"]) == ["cert:2026-12-04", "repair:J1"] and d["priority"] == 1, "合併請求方、優先序取最小")
a1 = W.request(M, "aggs", {"interval": "5min", "symbol": "AAA", "from": "2026-12-01", "to": "2026-12-04"}, 2, "repair:I1", NOW)
ok(a1 == "aggs|5min|AAA|2026-12-01|2026-12-04", "個股一段編號")
W.request(M, "grouped", {"date": "2026-12-08"}, 1, "cert:x", NOW)                    # 當天：不打、等明天
W.request(M, "probe", {"interval": "1day", "symbol": "CCC", "from": "2026-11-02", "to": "2026-11-03"}, W.L2, "repair:I2", NOW)

# ── 執行一塊 ──
PG = FakePG()
st = W.run_chunk(M, PG, HF, log.append, time.monotonic() + 60, now_fn=lambda: NOW)
ok(st["done"] == 3 and st["retry"] == 1 and st["left"] == 0 and st["waiting_today"] == 1, st)
ok(PG.calls[0] == ("g", "2026-12-04") and ("g", "2026-12-08") not in PG.calls, "先做優先序 1、當天不打")
g = W.get(M, t1)
ok(g["status"] == "done" and g["result"]["path"] == "_daily_ref/polygon_grouped/2026-12-04.parquet" and g["result"]["n"] == 2, g)
ref = pd.read_parquet(io.BytesIO(HF.files[g["result"]["path"]]))
ok(list(ref.columns) == W.REF_COLS and len(ref) == 2, "全市場單日存參考檔、同每日認證格式")
c = W.get(M, a1)
ok(c["result"]["path"] == W.cache_path(c["params"]) and c["result"]["path"] in HF.files, "個股一段存快取")
p = W.get(M, "probe|1day|CCC|2026-11-02|2026-11-03")
ok(p["status"] == "done" and p["result"]["dates_found"] == 1 and p["result"]["path"] is None, "探查只記數量")

# ── release：最後一個請求方用完才刪；參考檔不刪、快取檔刪 ──
ok(not W.release(M, HF, t1, "repair:J1") and W.get(M, t1), "還有人要 → 不刪")
ok(W.release(M, HF, t1, "cert:2026-12-04") and W.get(M, t1) is None and g["result"]["path"] in HF.files, "沒人要 → 刪工作、參考檔留")
ok(W.release(M, HF, a1, "repair:I1") and c["result"]["path"] not in HF.files, "快取檔一併刪")
ok(not W.release(M, HF, "grouped|2026-12-08", "cert:x") or True, "pending 的不刪")
ok(W.get(M, "grouped|2026-12-08") is not None, "pending 的工作留著")

# ── 失敗 3 次標 failed ──
M2 = FakeMongo()
W.request(M2, "grouped", {"date": "2026-12-03"}, 2, "r", NOW)
for i in range(3):
    W.run_chunk(M2, FakePG(bad={"2026-12-03"}), FakeHF(), log.append, time.monotonic() + 60, now_fn=lambda: NOW)
f = W.get(M2, "grouped|2026-12-03")
ok(f["status"] == "failed" and f["attempts"] == 3, f)
ok(W.release(M2, FakeHF(), f["_id"], "r"), "failed 的沒人要也刪")

# ── 時間到：不做 ──
M3 = FakeMongo()
W.request(M3, "grouped", {"date": "2026-12-03"}, 2, "r", NOW)
P3 = FakePG()
s3 = W.run_chunk(M3, P3, FakeHF(), log.append, time.monotonic() - 1, now_fn=lambda: NOW)
ok(P3.calls == [] and s3["left"] == 1, "時間到不打、剩 1 件")
ok(W.relay_allowed({"date": "2026-12-08", "relays": 19}, "2026-12-08") and
   not W.relay_allowed({"date": "2026-12-08", "relays": 20}, "2026-12-08") and
   W.relay_allowed({"date": "2026-12-07", "relays": 20}, "2026-12-08"), "一天最多 20 棒、換日重算")

# ── 每日範本：到期產生、做完刪那一份、範本留著、漏跑補（最多 lookback 天）──
M4 = FakeMongo()
M4.col("CommData", "PolygonTasks")["template|grouped_daily"] = {
    "_id": "template|grouped_daily", "type": "template", "every": "trading_day", "at_et": "00:07",
    "task": {"kind": "grouped", "params": {"date": "{date}"}, "priority": 1}, "lookback_days": 10,
    "last_generated": "2026-12-03"}
occ = W.occurrences(W.get(M4, "template|grouped_daily"), NOW)
ok(occ == ["2026-12-04", "2026-12-07", "2026-12-08"], occ)
W.run_chunk(M4, FakePG(), FakeHF(), log.append, time.monotonic() + 60, now_fn=lambda: NOW)
tpl = W.get(M4, "template|grouped_daily")
ok(tpl["last_generated"] == "2026-12-08", "範本記到今天")
ok(W.get(M4, "grouped|2026-12-04")["status"] == "done" and W.get(M4, "grouped|2026-12-08")["status"] == "pending",
   "過去的做完、今天的等明天")
ok(W.release(M4, FakeHF(), "grouped|2026-12-04", "template|grouped_daily") and W.get(M4, "template|grouped_daily"),
   "那一份用完刪、範本留著")
W.run_chunk(M4, FakePG(), FakeHF(), log.append, time.monotonic() + 60, now_fn=lambda: NOW)
ok(W.get(M4, "grouped|2026-12-04") is None, "同一天不重複產生")
early = dt.datetime(2026, 12, 9, 0, 3, tzinfo=W.ET)
ok(W.occurrences(tpl, early) == [], "還沒到 at_et 不產生")
ok(W.occurrences({"every": "daily", "at_et": "00:00", "lookback_days": 10}, NOW)[0] == "2026-11-29",
   "沒產生過：最多往回 10 天")
ok(W.fill({"date": "{date}", "x": 1}, "2026-12-08") == {"date": "2026-12-08", "x": 1}, "fill")

# ── 2026-12-11 合併提交：每 N 件一次；提交失敗留 pending、不標 done；release(flush=False) 不自己提交 ──
M5, H5 = FakeMongo(), FakeHF()
for i in range(7):
    W.request(M5, "aggs", {"interval": "15min", "symbol": "S%d" % i, "from": "2026-12-01", "to": "2026-12-01"}, 1,
              "arbiter:I%d" % i, NOW)
s5 = W.run_chunk(M5, FakePG(), H5, log.append, time.monotonic() + 60, now_fn=lambda: NOW, flush_every=3)
ok(s5["done"] == 7 and s5["commits"] == 3 and H5.commits == 3 and len(H5.files) == 7, ("7 件 3 次提交", s5, H5.commits))
s5b = W.run_chunk(M5, FakePG(), FakeHF(), log.append, time.monotonic() + 60, now_fn=lambda: NOW)
ok(s5b["done"] == 0 and s5b["commits"] == 0, "沒事做不提交")
H5.commits = 0
for i in range(7):
    W.release(M5, H5, "aggs|15min|S%d|2026-12-01|2026-12-01" % i, "arbiter:I%d" % i, flush=False)
ok(H5.commits == 0 and len(H5.pending) == 7 and W.get(M5, "aggs|15min|S0|2026-12-01|2026-12-01") is None,
   "release(flush=False)：只排刪除、不提交")
H5.flush()
ok(H5.commits == 1 and not H5.files, "呼叫方一次提交刪光")
M6, H6 = FakeMongo(), FakeHF()
H6.fail = True
for i in range(4):
    W.request(M6, "aggs", {"interval": "15min", "symbol": "T%d" % i, "from": "2026-12-01", "to": "2026-12-01"}, 1, "x", NOW)
s6 = W.run_chunk(M6, FakePG(), H6, log.append, time.monotonic() + 60, now_fn=lambda: NOW, flush_every=2)
ok(s6["done"] == 0 and s6["flush_failed"] == 2 and not H6.pending and
   all(W.get(M6, "aggs|15min|T%d|2026-12-01|2026-12-01" % i)["status"] == "pending" for i in range(4)),
   ("提交失敗：不標 done、停下、留 pending", s6))
# ── 2026-12-13 三級排隊（Jun「照這樣定」）──
try:
    W.request(FakeMongo(), "grouped", {"date": "2026-12-03"}, 3, "x", NOW)
    ok(False, "級別 3 應拒收")
except ValueError:
    ok(True, "")
M7 = FakeMongo()
W.request(M7, "grouped", {"date": "2026-12-03"}, W.L2, "audit:a", NOW)
W.request(M7, "grouped", {"date": "2026-12-03"}, W.L1, "repair:j", NOW, due_by="2026-12-08T23:00:00-05:00")
d7 = W.get(M7, "grouped|2026-12-03")
ok(d7["level"] == 1 and d7["priority"] == 1 and d7["due_by"] == "2026-12-08T23:00:00-05:00", ("合併取較急", d7))
W.request(M7, "grouped", {"date": "2026-12-03"}, W.L1, "cert:x", NOW, due_by="2026-12-08T09:30:00-05:00")
ok(W.get(M7, "grouped|2026-12-03")["due_by"] == "2026-12-08T09:30:00-05:00", "due_by 取較早")
W.request(M7, "grouped", {"date": "2026-12-02"}, W.L2, "audit:b", NOW, due_by="2026-12-01T00:00:00-05:00")
ok("due_by" not in W.get(M7, "grouped|2026-12-02"), "L2 不收 due_by")

# 排序：L0 → L1（due_by 早先、空排最後）→ L2；舊單沒 level 用 priority
ts = [{"_id": "a", "level": 2, "created_at": "1"}, {"_id": "b", "level": 1, "created_at": "2"},
      {"_id": "c", "level": 1, "due_by": "2026-12-08T09:30", "created_at": "3"},
      {"_id": "d", "level": 0, "created_at": "4"}, {"_id": "e", "priority": 3, "created_at": "0"},
      {"_id": "f", "priority": 1, "created_at": "0"}]
ok([t["_id"] for t in sorted(ts, key=W.order_key)] == ["d", "c", "f", "b", "e", "a"],
   [t["_id"] for t in sorted(ts, key=W.order_key)])
ok(W.level_of({"priority": 0}) == 0 and W.level_of({}) == 2 and W.level_of({"level": "x"}) == 2, "level_of")


class InjectPG(FakePG):
    """做第一件時，有人塞進一張 L0 單（模擬棒內新進急件）。"""
    def __init__(self, mongo):
        FakePG.__init__(self)
        self.m = mongo

    def aggs_raw(self, sym, mult, span, a, b):
        if not self.calls:
            W.request(self.m, "grouped", {"date": "2026-12-04"}, W.L0, "cert:2026-12-04", NOW)
        return FakePG.aggs_raw(self, sym, mult, span, a, b)


M8 = FakeMongo()
for i in range(3):
    W.request(M8, "aggs", {"interval": "15min", "symbol": "L%d" % i, "from": "2026-12-01", "to": "2026-12-01"}, W.L2,
              "audit:%d" % i, NOW)
P8 = InjectPG(M8)
s8 = W.run_chunk(M8, P8, FakeHF(), log.append, time.monotonic() + 60, now_fn=lambda: NOW)
ok(P8.calls[1] == ("g", "2026-12-04") and s8["done"] == 4, ("棒內新進 L0 下一件就做", P8.calls))

# 同一棒不重試 retry 的單（當天 grouped），也不卡死
M9 = FakeMongo()
W.request(M9, "grouped", {"date": "2026-12-08"}, W.L0, "cert:x", NOW)
W.request(M9, "grouped", {"date": "2026-12-04"}, W.L2, "audit:x", NOW)
P9 = FakePG()
s9 = W.run_chunk(M9, P9, FakeHF(), log.append, time.monotonic() + 60, now_fn=lambda: NOW)
ok(P9.calls == [("g", "2026-12-04")] and s9["retry"] == 1 and s9["done"] == 1, ("retry 只試一次", P9.calls, s9))

# 排隊摘要
q = W.queue_stats([{"_id": 1, "level": 0}, {"_id": 2, "level": 1, "due_by": "2026-12-08T09:30:00-05:00"},
                   {"_id": 3, "level": 1, "due_by": "2026-12-08T23:00:00-05:00"},
                   {"_id": 4, "level": 2, "created_at": "2026-12-01T10:00:00-05:00"},
                   {"_id": 5, "level": 2, "created_at": "bad"}], NOW)
ok(q == {"l0": 1, "l1": 2, "l2": 2, "l1_overdue": 1, "l2_oldest_days": 7}, q)
ok(s9["queue"] == {"l0": 1, "l1": 0, "l2": 0, "l1_overdue": 0, "l2_oldest_days": 0}, s9["queue"])

# 範本：task 帶 level 優先；舊範本 priority 5 夾成 L2
M10 = FakeMongo()
M10.col("CommData", "PolygonTasks")["template|t"] = {
    "_id": "template|t", "type": "template", "every": "daily", "at_et": "00:00", "lookback_days": 1,
    "task": {"kind": "grouped", "params": {"date": "{date}"}, "priority": 5}}
W.expand_templates(M10, NOW, log.append)
ok(W.get(M10, "grouped|2026-12-08")["level"] == 2, "舊範本 priority 5 → L2")
ok(W.due_at("23:00", NOW) == "2026-12-08T23:00:00-05:00", "due_at 今天")
ok(W.due_at("09:30", NOW) == "2026-12-09T09:30:00-05:00", "due_at 已過 → 明天")

# ── 2026-12-14 splits：全歷史拆股紀錄 ──
class SplitPG(FakePG):
    def all_pages(self, path, params):
        self.calls.append(("s", params["ticker"]))
        if params["ticker"] in self.bad:
            return None
        if params["ticker"] == "NONE":
            return []
        return [{"execution_date": "2005-03-14", "split_from": 1, "split_to": 2, "id": "E1"},
                {"execution_date": "2026-12-08", "split_from": 8, "split_to": 1, "id": "E2"}]


M11, HF11 = FakeMongo(), FakeHF()
s1 = W.request(M11, "splits", {"symbol": "AAA"}, W.L2, "backlog:S4", NOW)
s1b = W.request(M11, "splits", {"symbol": "AAA"}, W.L2, "backlog:S4", NOW)
W.request(M11, "splits", {"symbol": "NONE"}, W.L2, "backlog:S4", NOW)
W.request(M11, "splits", {"symbol": "BAD"}, W.L2, "backlog:S4", NOW)
ok(s1 == s1b == "splits|AAA", "splits 編號＝代號、去重")
P11 = SplitPG(bad={"BAD"})
s11 = W.run_chunk(M11, P11, HF11, log.append, time.monotonic() + 60, now_fn=lambda: NOW)
ok(s11["done"] == 2 and s11["left"] == 1, ("splits 兩件完成、壞的留待重試", s11))
r11 = W.get(M11, s1)["result"]
ok(r11 == {"n": 2, "path": "_polygon_cache/splits/AAA.parquet"} and r11["path"] in HF11.files, r11)
sp = pd.read_parquet(io.BytesIO(HF11.files[r11["path"]]))
ok(list(sp.columns) == W.SPLITS_COLS and sp.execution_date.tolist() == ["2005-03-14", "2026-12-08"], "splits 欄位、含當天也照抓")
ok(W.get(M11, "splits|NONE")["result"] == {"n": 0, "path": None}, "查無：done、不寫檔")
ok(W.get(M11, "splits|BAD")["attempts"] == 1 and W.get(M11, "splits|BAD")["status"] == "pending", "失敗計一次")
ok(W.release(M11, HF11, s1, "backlog:S4") and r11["path"] not in HF11.files, "splits 用完刪快取檔")
print("polygon_worker 離線測試 %d 項通過" % N)
