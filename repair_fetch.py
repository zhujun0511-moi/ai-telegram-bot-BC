# -*- coding: utf-8 -*-
"""
repair_fetch.py — 補抓站：常備的外部源補抓機制（2026-12-02，Jun「在 BC 單獨建一個模塊專職於此……做成常備的部分」）

登記：MongoDB_Standard_v3「2026-12-02 新增登記」；指導文件 handoff_subsystem_repair_fetch.md；給本地端的規格
      Shared `規格_補抓站fetch_request_給本地端_20261202.md`。
分工（Jun 12-02）：工單、清單、狀態放 Mongo（CommData.Tickets／FetchJobs／FetchItems，結案即刪）；
      **抓到的數據放 dataset**（_repair/results/），本地端直接讀；Mongo 不放價格。
做什麼（run，夜間鏈最後一步＋cron 保底）：
  1. 預審：status=draft 的需求，核格式、算規模（支數、筆數、預估 credits／晚數、超出深度、無代號對應）→ FetchJobs.estimate，
     並在工單追加一則 progress。沒有 Jun 確認（窗口設 queued）不開抓。
  2. 執行：queued／running 的需求按 priority、created_at 跑當前段；同支同級別同段一次請求蓋住所有日期
     （5 分每 84 個日曆天一段）。TWELVE_KEY 當天用量（/api_usage）到 TD_CAP 就停，隔晚續跑。
     ➕ 2026-12-03 Jun 新時間表：改由 cron-job.org 每天 UTC 15:00 觸發（不再由夜間鏈觸發）；先用 TWELVE_KEY 到 TD_CAP，
     最近交易日 DC 盤後已完成才再用 TWELVE_KEY_2 到 TD_CAP；UTC 23:30（STOP_UTC）後不開始、不續抓。
  3. 關卡：gate 段跑完 → wait_ack；本地端寫 stages[i].ack=true 後下一晚進下一段。
  4. 寫出順序：先把數據 commit 到 dataset，**之後**才更新 FetchItems 狀態（中途斷掉頂多重抓，不會有「狀態 ok 但沒數據」）。
  5. Polygon 伴隨比對（Jun 12-02）：TD 抓到的近兩年項目隨機抽 POLY_SAMPLE，同範圍抓 Polygon 比開高低收量，
     逐筆寫 _repair/poly_vs_td/rows/，累計寫 summary.json；Polygon 只比對、不交付。
     ➕ 2026-12-07 Jun「照範圍做並 push」（Polygon 鑰匙同組排隊 polygon-key）：**run 不再打 Polygon**。
     Polygon 只由新指令 `polygon`（repair_polygon.yml，進 polygon-key 排隊）抓：日線備份、5 分抽樣備份（固定抽樣
     in_sample5）、TD 方案限定項目的 poly_probe。比對留在 run，改讀 dataset 上的備份；備份還沒到就下次再比，不等。
     ➕ 同日稍後（Jun「同意 push」：Polygon 待辦清單＋工人）：`polygon` 指令與 repair_polygon.yml 取消，改為 run 把需要的
     Polygon 工作寫進 CommData.PolygonTasks（polygon_worker.request）並叫醒工人；比對讀清單工作的結果，用完 release。
  6. ➕ 2026-12-09 P2（Jun「照範圍開工」；登記 MongoDB_Standard_v3「2026-12-09 新增登記」）：
     - 新級別 15min（09:30～15:45 起點，一次請求日曆跨度 ≤250 天）。
     - 抓前合併：開抓前把所有需求當前段的 pending 項目按（TD 代號×級別）合併日期重新切段（MergedTD），同段 TD 回應本次共用、
       後面的項目不再花額度；各項目照舊寫自己的結果檔與狀態。
     - 抓之前 repair_arbiter.prepare（快照＋從待修清單挑單進內部常駐需求 datacenter-cert_repair，priority 0、每天 ≤300），
       抓之後 repair_arbiter.judge（評理寫 _repair_verdict）。內部需求不做 Polygon 備份核對。
本機（數據中心窗口）指令：status、queue <job>（Jun 確認後）、close <job>（提出方收妥後刪 FetchJobs／FetchItems）。
公開 repo：日誌只印數量，不印代號、不印價格。Python 3.9 相容。
"""
import argparse
import datetime as dt
import hashlib
import io
import json
import random
import sys
import time
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
DB, JOBS, ITEMS, TICKETS = "CommData", "FetchJobs", "FetchItems", "Tickets"
INTERVALS = ("1day", "5min", "15min")     # 15min：2026-12-09 P2 評理（Jun「照範圍開工」）
SOURCES = ("td",)
TD_CAP = 790                 # 2026-12-03 Jun 新時間表：補抓站 UTC 15:00 起把兩把剩下的用光，每把各留 10（手動查詢）。
                             # 以下為舊註解：每個額度日 TWELVE_KEY 當日用量（daily_usage；12-02 修，原誤讀 current_usage）上限。12-02 原 600；同日 Jun「照範圍改」DC 盤後改第二把優先、
                             # 第一把整把留給補抓站 → 760（留約 40 給 BC 定稿閘門 8×輪詢、raw_writer）
TD_NIGHT = 950               # 估天數用（12-03 新時間表：平日兩把扣 DC 盤後約 950、週末約 1,580，取保守值）
STOP_UTC = (23, 30)          # 12-03：UTC 23:30 後不開始、不續抓（UTC 午夜額度重置，00:05 DC 盤後要用新一天的日常那把）
USAGE_EVERY = 50             # 每幾次請求重查一次 /api_usage（查一次本身也計 1 個當日額度；12-02 由 20 改 50）
USAGE_RETRY_S = 65           # 查用量失敗：等這麼久再查一次；仍查不到 → 當晚 TD 線停（保守，不再當成 0）
TD_5MIN_FROM = "2020-01-02"  # 12-01 實測 TD 5 分約從 2020-01 起（AAPL 2020-01-09 完整）；15 分沿用同一起點
SPAN_DAYS = {"1day": 6000, "5min": 84, "15min": 250}   # 一次請求的日曆天上限（5000 根以內；15 分 26 根／天）
INTRADAY_LAST = {"5min": "15:55", "15min": "15:45"}   # 分時只收常規時段（最後一根的起點）
MONGO_CAP_MB = 400
POLY_SAMPLE = 0.05           # 12-07 起由 SHADOW5_PCT 固定抽樣取代（保留常數供舊說明對照）
SHADOW5_PCT = 5              # 12-07：FetchItems._id 的 sha1 取模 100 < 5 → 5 分抽樣（兩側算出同一批）
POLY_DAYS = 730
REPAIR_DUE = "23:00"   # 2026-12-13 三級排隊：補抓站日線備份 grouped／5 分抽樣 aggs＝L1，due_by 美東 23:00；probe＝L2
FLUSH_ITEMS = 150
MAX_ATTEMPTS = 3             # TD 回非「查無資料」錯誤時，最多跑幾晚
RESULT_PREFIX = "_repair/results"
POLY_PREFIX = "_repair/poly_vs_td"
# ── 2026-12-02 Polygon 備份線（Jun「poly 作為備份，放臨時位置，TD 抓完就刪，要的只是結果；背景長時間運作，安全第一」）──
SHADOW_PREFIX = "_repair/shadow/polygon"
PG_SHADOW_PAUSE = 30.0       # Polygon 免費 5 次／分鐘，我們只用每 30 秒 1 次
SHADOW_MAX_FAIL = 3          # 同一日期失敗幾次就不再試（例：超出兩年）
# 同倉庫用 Polygon 的 workflow：有在跑／排隊就讓路（下次續）
# 12-07 起不再使用（改由 workflow 層 polygon-key 同組排隊保證同時只有一個在用鑰匙）；保留供對照
PG_GUARD = ("raw_writer_daily.yml", "bc_tickets.yml", "bc_verify_weekend.yml", "catalog_roster.yml", "catalog_rules.yml",
            "change_table_fetch.yml", "dataset_health_weekly.yml", "listing_events.yml", "sector_history.yml",
            "probe_splits.yml", "probe_dividends.yml")
SHADOW_COLS = ["symbol", "date", "open", "high", "low", "close", "volume"]
COLS = ["asset", "symbol", "interval", "stage", "date", "timestamp", "open", "high", "low", "close", "volume", "source"]
WRITTEN_BY = "repair_fetch.py"
MAP_DESCRIPTOR = {
    "root": "_repair",
    "path_template": RESULT_PREFIX + "/{job}/{stage}/{YYYYMMDD_HHMM}.parquet；" + POLY_PREFIX + "/rows/{date}.csv",
    "source": "TwelveData time_series（adjust=none，America/New_York）；Polygon aggs（adjusted=false，只做比對）",
    "cols": COLS,
    "write_mode": "每晚每段一個 parquet，不覆寫；results/<job>/manifest.json 記 sha256／筆數；poly_vs_td 每日一檔＋summary.json",
    "expected_writers": ["repair_fetch.py(BC，repair_fetch.yml／nightly_chain)"],
    "expected_readers": ["本地端（補抓結果）", "數據中心窗口（Polygon 比對統計）"],
}


def now_iso(now=None):
    return (now or dt.datetime.now(ET)).isoformat(timespec="seconds")


def _d(s):
    try:
        return dt.date.fromisoformat(str(s)[:10])
    except ValueError:
        return None


# ══ 純函數（離線測試）══════════════════════════════════════════════

def validate_job(job):
    errs = []
    st = job.get("stages")
    if not isinstance(st, list) or not st or not all(isinstance(s, dict) and s.get("name") for s in st):
        errs.append("stages 要是非空陣列，每段要有 name")
    elif len({s["name"] for s in st}) != len(st):
        errs.append("stages 名稱重複")
    src = job.get("sources") or ["td"]
    if any(s not in SOURCES for s in src):
        errs.append("sources 目前只接受 td")
    return errs


def validate_item(item, stage_names):
    if item.get("interval") not in INTERVALS:
        return "interval 只能 1day／5min／15min"
    if item.get("stage") not in stage_names:
        return "stage 不在 stages 裡"
    if not item.get("symbol"):
        return "缺 symbol"
    ds = item.get("dates")
    if not isinstance(ds, list) or not ds or any(_d(x) is None for x in ds):
        return "dates 要是 YYYY-MM-DD 陣列"
    return None


def fetch_symbol(item):
    """TD 用的代號；帶 -DELISTED 又沒給 td_symbol → None（不猜，免得抓到沿用同代號的別家）。"""
    if item.get("td_symbol"):
        return item["td_symbol"]
    sym = item.get("symbol") or ""
    return None if "-DELISTED" in sym.upper() else sym


def split_dates(item):
    """→ (可抓日期, 超出深度日期)。"""
    ds = sorted(set(str(x)[:10] for x in item.get("dates") or []))
    if item.get("interval") in INTRADAY_LAST:
        return [x for x in ds if x >= TD_5MIN_FROM], [x for x in ds if x < TD_5MIN_FROM]
    return ds, []


def plan_chunks(interval, dates):
    """排好序的日期 → [(起, 訖)]，每段日曆跨度 ≤ SPAN_DAYS。"""
    out, cur = [], []
    span = SPAN_DAYS[interval]
    for x in sorted(dates):
        if cur and (_d(x) - _d(cur[0])).days > span:
            out.append((cur[0], cur[-1]))
            cur = []
        cur.append(x)
    if cur:
        out.append((cur[0], cur[-1]))
    return out


def item_credits(item):
    if fetch_symbol(item) is None:
        return 0
    ok, _ = split_dates(item)
    return len(plan_chunks(item["interval"], ok)) if ok else 0


# ── 2026-12-09 抓前合併（Jun「檢查目前需要抓的所有股票，如果有重複的，可以一次性完成」＋「照範圍開工」）──
CHARGED = ("ok", "not_found", "error", "plan_restricted")   # TD 回這些狀態＝花掉 1 credit


def merge_plan(items):
    """所有要抓的項目（跨需求）→ {(TD 代號, 級別): [(起, 訖), ...]}：同支同級別的日期合併後重新切段。"""
    dates = {}
    for it in items:
        sym = fetch_symbol(it)
        if sym is None or it.get("interval") not in INTERVALS:
            continue
        ok, _ = split_dates(it)
        if ok:
            dates.setdefault((sym, it["interval"]), set()).update(ok)
    return {k: plan_chunks(k[1], sorted(v)) for k, v in dates.items()}


class MergedTD:
    """包住補抓站的 TD：series(代號, 級別, 起, 訖) 先看合併計畫——蓋住這段的合併段只真的抓一次，本次執行內共用。
    last_cost＝這次呼叫真的花掉的 credits（共用的為 0）；saved＝共用省下的請求數；real＝真的打出去的請求數。
    quota_day 不快取（換把後重抓）。其餘屬性（usage／next_key／ready…）照原 TD。"""

    def __init__(self, td, plan):
        self.td, self.plan, self.cache = td, plan, {}
        self.last_cost, self.saved, self.real = 0, 0, 0

    def __getattr__(self, name):
        if name == "td":
            raise AttributeError(name)
        return getattr(self.td, name)

    def _get(self, sym, interval, a, b):
        k = (sym, interval, a, b)
        if k in self.cache:
            self.saved += 1
            return self.cache[k], 0
        st, vals = self.td.series(sym, interval, a, b)
        self.real += 1
        if st != "quota_day":
            self.cache[k] = (st, vals)
        return (st, vals), (1 if st in CHARGED else 0)

    def series(self, sym, interval, a, b):
        chunks = [c for c in self.plan.get((sym, interval)) or [] if not (c[1] < a or c[0] > b)]
        if not chunks or chunks[0][0] > a or chunks[-1][1] < b:   # 不在計畫裡或沒蓋全 → 照原樣抓這段
            chunks = [(a, b)]
        sts, vals, cost = [], [], 0
        for ca, cb in chunks:
            (st, v), c = self._get(sym, interval, ca, cb)
            cost += c
            if st == "quota_day":
                self.last_cost = cost
                return "quota_day", None
            sts.append(st)
            vals += list(v or [])
        self.last_cost = cost
        for s in ("plan_restricted", "error", "ok"):     # 有錯就整項隔晚重試（同原本逐段的行為）
            if s in sts:
                return s, (vals if s == "ok" else None)
        return "not_found", None


def estimate(job, items, now=None):
    names = [s["name"] for s in job.get("stages") or [] if isinstance(s, dict)]
    errs = validate_job(job)
    bad, credits, nomap, oor, n_dates = 0, 0, 0, 0, 0
    per_stage = {}
    for it in items:
        if validate_item(it, names):
            bad += 1
            continue
        c = item_credits(it)
        ok, out = split_dates(it)
        credits += c
        n_dates += len(ok) + len(out)
        oor += len(out)
        if fetch_symbol(it) is None:
            nomap += len(ok)
        ps = per_stage.setdefault(it["stage"], {"items": 0, "credits": 0})
        ps["items"] += 1
        ps["credits"] += c
    return {"at": now_iso(now), "errors": errs, "bad_items": bad, "items": len(items),
            "symbols": len({it.get("symbol") for it in items}), "symbol_dates": n_dates,
            "credits": credits, "nights": -(-credits // TD_NIGHT) if credits else 0,
            "out_of_range": oor, "no_symbol_map": nomap, "per_stage": per_stage}


def active_stage(job):
    """→ (段索引, 動作)：動作 run＝跑這段；advance＝這段已確認，可標 done 後往下；wait＝等確認；done＝全部完成。"""
    for i, s in enumerate(job.get("stages") or []):
        stt = s.get("status") or "pending"
        if stt == "done":
            continue
        if stt == "wait_ack":
            return (i, "advance") if s.get("ack") else (i, "wait")
        return i, "run"
    return None, "done"


def parse_td(interval, values, want):
    """TD values → (列, 拿到的日期)。只收 want 裡的日期；5 分只收 09:30～15:55、15 分只收 09:30～15:45 開始的 K。"""
    want, rows, got = set(want), [], set()
    for v in values or []:
        ts = str(v.get("datetime") or "")
        day = ts[:10]
        if day not in want:
            continue
        if interval in INTRADAY_LAST:
            hm = ts[11:16]
            if not ("09:30" <= hm <= INTRADAY_LAST[interval]):
                continue
            t = dt.datetime.fromisoformat(ts).replace(tzinfo=ET).isoformat()
        else:
            t = ""
        try:
            row = {"date": day, "timestamp": t, "open": float(v["open"]), "high": float(v["high"]),
                   "low": float(v["low"]), "close": float(v["close"]), "volume": float(v.get("volume") or 0)}
        except (KeyError, TypeError, ValueError):
            continue
        rows.append(row)
        got.add(day)
    return rows, got


def parse_pg(interval, results, want):
    want, out = set(want), {}
    for r in results or []:
        t = dt.datetime.fromtimestamp(r["t"] / 1000, tz=dt.timezone.utc).astimezone(ET)
        if interval == "1day":
            # 2026-12-14：日線日期經 courier.polygon.bar_date（UTC 日期）；不認得的格式整批不用（雷區 2026-12-14）
            from courier.polygon import bar_date, UnknownFormat
            day = bar_date(r["t"], "day")
            if day is None:
                raise UnknownFormat("1day")
        else:
            day = t.date().isoformat()
        if day not in want:
            continue
        if interval == "5min":
            if not ("09:30" <= t.strftime("%H:%M") <= "15:55"):
                continue
            key = (day, t.isoformat())
        else:
            key = (day, "")
        out[key] = {"open": r.get("o"), "high": r.get("h"), "low": r.get("l"), "close": r.get("c"), "volume": r.get("v")}
    return out


def compare_rows(item, td_rows, pg_map, day):
    out = []
    for r in td_rows:
        p = pg_map.get((r["date"], r["timestamp"]))
        if not p:
            continue
        row = {"run_date": day, "asset": item.get("asset", ""), "symbol": item["symbol"], "interval": item["interval"],
               "date": r["date"], "timestamp": r["timestamp"]}
        for k in ("open", "high", "low", "close"):
            row["d_" + k] = (p[k] / r[k] - 1) if (p.get(k) and r[k]) else None
        row["vol_ratio"] = (p["volume"] / r["volume"]) if (p.get("volume") and r["volume"]) else None
        out.append(row)
    return out


def _q(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * (len(xs) - 1) + 0.5))] if xs else None


def summarize(rows):
    """逐筆比對 → 按 (interval, asset) 分組統計。"""
    groups = {}
    for r in rows:
        groups.setdefault("%s|%s" % (r["interval"], r["asset"] or "?"), []).append(r)
    out = {}
    for g, rs in sorted(groups.items()):
        s = {"n": len(rs), "symbols": len({r["symbol"] for r in rs})}
        for k in ("open", "high", "low", "close"):
            xs = [abs(float(r["d_" + k])) for r in rs if r.get("d_" + k) not in (None, "")]
            s[k] = {"n": len(xs), "within_0.05%": (sum(x <= 0.0005 for x in xs) / len(xs)) if xs else None,
                    "within_0.1%": (sum(x <= 0.001 for x in xs) / len(xs)) if xs else None,
                    "median_abs": _q(xs, 0.5), "p95_abs": _q(xs, 0.95)}
        vs = [float(r["vol_ratio"]) for r in rs if r.get("vol_ratio") not in (None, "")]
        s["volume_ratio_pg_over_td"] = {"n": len(vs), "median": _q(vs, 0.5), "p05": _q(vs, 0.05), "p95": _q(vs, 0.95),
                                        "within_2%": (sum(abs(v - 1) <= 0.02 for v in vs) / len(vs)) if vs else None}
        out[g] = s
    return out


def to_parquet(rows):
    import pandas as pd
    b = io.BytesIO()
    pd.DataFrame(rows, columns=COLS).to_parquet(b, index=False)
    return b.getvalue()


def to_csv(rows, cols):
    import csv
    b = io.StringIO()
    w = csv.DictWriter(b, fieldnames=cols, extrasaction="ignore", lineterminator="\n")
    w.writeheader()
    for r in rows:
        w.writerow(r)
    return b.getvalue()


CMP_COLS = ["run_date", "asset", "symbol", "interval", "date", "timestamp", "d_open", "d_high", "d_low", "d_close",
            "vol_ratio"]


# ══ 執行 ══════════════════════════════════════════════════════════

class Budget:
    """TWELVE_KEY 當天用量守門：每 USAGE_EVERY 次請求重查 /api_usage（讀 daily_usage）。
    12-02 修：查不到 → 等 USAGE_RETRY_S 再查一次；開跑時仍查不到 → unknown，當晚停（原本當成 0 繼續跑，守門失效）；
    中途查不到 → 沿用上次結果＋自己的計數。查一次本身也計 1。"""

    def __init__(self, td, cap=TD_CAP, log=print, sleep=time.sleep):
        self.td, self.cap, self.log, self._sleep = td, cap, log, sleep
        self.base, self.since, self.unknown = None, 0, False

    def refresh(self):
        u = self.td.usage()
        if u is None:
            self._sleep(USAGE_RETRY_S)
            u = self.td.usage()
        if u is not None:
            self.base, self.since, self.unknown = u + 1, 0, False   # +1：這次查詢本身
        elif self.base is None:
            self.base, self.unknown = self.cap, True
            self.log("[補抓站] ⚠️ 查不到 TD 當日用量，今晚 TD 線停")
        else:
            self.since += 2      # 兩次失敗的查詢也可能計次

    def ok(self):
        while True:
            if self.base is None or self.since >= USAGE_EVERY:
                self.refresh()
            if self.base + self.since < self.cap:
                return True
            if self.unknown or not self._next():      # 查不到用量就停，不換把（保守）
                return False

    def switch(self):
        """TD 回當日用盡：換下一把（有的話）並重查用量。"""
        return self._next()

    def _next(self):
        nk = getattr(self.td, "next_key", None)
        if nk is None or not nk():
            return False
        self.base, self.since, self.unknown = None, 0, False
        return True

    def spent(self, n=1):
        self.since += n


def window_left_s(now_utc):
    """12-03：距 UTC 23:30 還有幾秒；已過（23:30～24:00）回 0＝不開始。"""
    stop = now_utc.replace(hour=STOP_UTC[0], minute=STOP_UTC[1], second=0, microsecond=0)
    return max(0, int((stop - now_utc).total_seconds()))


def last_trading_day(now_et, holidays):
    """最近一個「盤後該跑完」的交易日：今天是交易日且已過 16:00 → 今天；否則往前找。"""
    d = now_et.date()
    if not (d.weekday() < 5 and d.isoformat() not in holidays and now_et.hour >= 16):
        d -= dt.timedelta(days=1)
        while d.weekday() >= 5 or d.isoformat() in holidays:
            d -= dt.timedelta(days=1)
    return d


def daily_key_allowed(mongo, now_et):
    """12-03：最近交易日 DC 盤後已完成（System_State global.after_hours_done_<日>）才准用日常那把。回 (bool, 日期)。"""
    cal = mongo.find_one("StockData", "Configs", {"type": "market_calendar"}) or {}
    d = last_trading_day(now_et, set(cal.get("holidays") or []))
    g = mongo.find_one("StockData", "System_State", {"id": "global"}) or {}
    return bool(g.get("after_hours_done_%s" % d.isoformat())), d.isoformat()


def mongo_mb(mongo):
    tot = 0
    for db in ("StockData", "CommData", "FractalRadar"):
        try:
            tot += mongo.db_stats(db).get("dataSize", 0)
        except Exception:
            pass
    return tot / 1e6


def ticket_progress(mongo, job, note, body=None):
    from run_tickets import progress_update
    tid = job.get("ticket")
    if not tid:
        return False
    t = mongo.find_one(DB, TICKETS, {"_id": tid})
    if not t or t.get("status") != "working" or t.get("to") != "datacenter":
        return False
    q, u = progress_update(t, note, now_iso(), body, next_="datacenter")   # 2026-12-21：補抓還在我方手上
    return mongo.update_one(DB, TICKETS, q, u).modified_count == 1


def do_precheck(mongo, log, dry_run, cap_mb):
    n = 0
    for job in mongo.find(DB, JOBS, {"status": "draft"}):
        items = list(mongo.find(DB, ITEMS, {"job": job["_id"]}, {"symbol": 1, "stage": 1, "interval": 1, "dates": 1,
                                                                 "td_symbol": 1}))
        est = estimate(job, items)
        est["mongo_mb"] = round(cap_mb, 1)
        est["capacity_block"] = cap_mb > MONGO_CAP_MB
        old = job.get("estimate") or {}
        if old.get("items") == est["items"] and old.get("credits") == est["credits"] and old.get("errors") == est["errors"]:
            continue
        n += 1
        log("[補抓站] 預審 1 張：%d 筆、%d 支、約 %d credits、約 %d 天、格式錯 %d、超出深度 %d、無代號對應 %d" % (
            est["items"], est["symbols"], est["credits"], est["nights"], est["bad_items"], est["out_of_range"],
            est["no_symbol_map"]))
        if dry_run:
            continue
        mongo.update_one(DB, JOBS, {"_id": job["_id"], "status": "draft"}, {"$set": {"estimate": est, "updated_at": now_iso()}})
        note = ("補抓站預審：%d 筆（%d 支、%d 個代號×日），預估 %d credits、約 %d 天；超出 TD 深度 %d 個代號×日、"
                "無代號對應 %d 個代號×日；格式錯 %d 筆%s。等 Jun 確認後開抓。") % (
            est["items"], est["symbols"], est["symbol_dates"], est["credits"], est["nights"], est["out_of_range"],
            est["no_symbol_map"], est["bad_items"], ("；需求格式：" + "；".join(est["errors"])) if est["errors"] else "")
        if est["capacity_block"]:
            note += "⚠️ Mongo 目前約 %.0f MB，超過 %d MB 守門，暫不收新清單。" % (cap_mb, MONGO_CAP_MB)
        ticket_progress(mongo, job, note, {"estimate": est})
    return n


class Sink:
    """一段的待寫數據＋待更新的 Item 狀態；flush 先 commit dataset，再更新 Mongo。"""

    def __init__(self, hf, mongo, job, stage, stamp, dry_run, log):
        self.hf, self.mongo, self.job, self.stage, self.stamp = hf, mongo, job, stage, stamp
        self.dry_run, self.log = dry_run, log
        self.rows, self.updates, self.part = [], [], 0

    def path(self):
        return "%s/%s/%s/%s%s.parquet" % (RESULT_PREFIX, self.job["_id"], self.stage, self.stamp,
                                          "" if self.part == 0 else "_%d" % self.part)

    def flush(self):
        if not self.updates:
            return
        p = None
        if self.rows:
            p = self.path()
            data = to_parquet(self.rows)
            raw = self.hf.read("%s/%s/manifest.json" % (RESULT_PREFIX, self.job["_id"]))
            man = json.loads(raw) if raw else {"job": self.job["_id"], "files": {}}
            man["files"][p] = {"sha256": hashlib.sha256(data).hexdigest(), "rows": len(self.rows), "stage": self.stage,
                               "at": now_iso()}
            self.hf.add(p, data)
            self.hf.add("%s/%s/manifest.json" % (RESULT_PREFIX, self.job["_id"]),
                        json.dumps(man, ensure_ascii=False, indent=1))
            self.hf.flush("repair_dry_run", "%s %s %d 列" % (self.job["_id"], self.stage, len(self.rows)))
        for _id, st in self.updates:
            if st.get("n_bars") and p:
                st["result_file"] = p
            if not self.dry_run:
                self.mongo.update_one(DB, ITEMS, {"_id": _id}, {"$set": st})
        self.rows, self.updates = [], []
        self.part += 1


def fetch_item(td, item, log):
    """→ (Item 新狀態, 列, credits)；quota_day 時回 (None, None, n)。"""
    sym = fetch_symbol(item)
    ok_dates, out = split_dates(item)
    base = {"fetched_at": now_iso(), "source": "td"}
    if sym is None:
        return dict(base, status="missing", reason="no_symbol_map", missing_dates=ok_dates + out, n_bars=0, credits=0), [], 0
    rows, got, credits, errored = [], set(), 0, False
    for a, b in plan_chunks(item["interval"], ok_dates):
        st, vals = td.series(sym, item["interval"], a, b)
        # 12-09 抓前合併：共用到的段不再計 credits（MergedTD.last_cost＝這次真的花掉的）
        credits += td.last_cost if isinstance(td, MergedTD) else (1 if st in CHARGED else 0)
        if st == "quota_day":
            return None, None, credits
        if st == "plan_restricted":
            # 2026-12-02 Jun「改 missing」：basic 方案永久抓不到 → 直接記 missing、不重試、其餘段也不再打
            return dict(base, status="missing", reason="plan_restricted", missing_dates=ok_dates + out, n_bars=0,
                        credits=credits), [], credits
        errored = errored or st == "error"
        if st == "ok":
            r, g = parse_td(item["interval"], vals, [x for x in ok_dates if a <= x <= b])
            rows += r
            got |= g
    miss = sorted(set(ok_dates) - got) + out
    tries = int(item.get("attempts") or 0) + 1
    if errored and tries < MAX_ATTEMPTS:
        # 非「查無資料」的錯誤（伺服器錯等）：留 pending 下晚重試，最多 MAX_ATTEMPTS 次；這次抓到的不寫
        return dict(status="pending", attempts=tries, fetched_at=now_iso()), [], credits
    if errored and not got:
        return dict(base, status="missing", reason="error", missing_dates=miss, n_bars=0, credits=credits,
                    attempts=tries), [], credits
    if not got:
        reason = "out_of_range" if not ok_dates else "not_found"
        status = "missing"
    elif miss:
        reason, status = "partial", "partial"
    else:
        reason, status = "", "ok"
    for r in rows:
        r.update(asset=item.get("asset", ""), symbol=item["symbol"], interval=item["interval"], stage=item["stage"],
                 source="td")
    return dict(base, status=status, reason=reason, missing_dates=miss, n_bars=len(rows), credits=credits), rows, credits


def poly_probe(pg, item, today):
    """2026-12-02 Jun「給 poly 抓一下，看看它那邊的回應」：TD 方案限定的項目，問 Polygon 有沒有、有幾天。
    只記數量，不交付、不存價格（本地端要求不得用其他源頂替）。Polygon 免費版只到近兩年。"""
    ds = sorted(set(str(x)[:10] for x in item.get("dates") or []))
    cut = (today - dt.timedelta(days=POLY_DAYS)).isoformat()
    recent = [x for x in ds if x >= cut]
    out = {"dates_wanted": len(ds), "dates_in_2y": len(recent), "dates_found": 0, "at": now_iso()}
    sym = fetch_symbol(item)
    if pg is None or not recent or not sym or "." in sym or "/" in sym:
        return dict(out, status="skipped")
    mult, span = (1, "day") if item["interval"] == "1day" else (5, "minute")
    j = pg.aggs_raw(sym, mult, span, recent[0], recent[-1])
    if j is None:
        return dict(out, status="error")
    try:
        got = {k[0] for k in parse_pg(item["interval"], j.get("results"), recent)}
    except ValueError:                      # courier.polygon.UnknownFormat
        return dict(out, status="error", why="unknown_t_format")
    return dict(out, status="ok" if got else "empty", dates_found=len(got))


def poly_compare(pg, item, rows, today, rnd):
    # 2026-12-02：日線改由 Polygon 備份線全量核對，這裡只剩 5 分抽樣
    if not rows or pg is None or item.get("interval") == "1day" or rnd.random() >= POLY_SAMPLE:
        return []
    sym = fetch_symbol(item)
    if not sym or "." in sym or "/" in sym:
        return []
    cut = (today - dt.timedelta(days=POLY_DAYS)).isoformat()
    want = sorted({r["date"] for r in rows if r["date"] >= cut})
    if not want:
        return []
    mult, span = (1, "day") if item["interval"] == "1day" else (5, "minute")
    j = pg.aggs_raw(sym, mult, span, want[0], want[-1])
    if not j:
        return []
    try:
        pm = parse_pg(item["interval"], j.get("results"), want)
    except ValueError:                      # courier.polygon.UnknownFormat：不比
        return []
    return compare_rows(item, [r for r in rows if r["date"] in set(want)], pm, today.isoformat())


def run_jobs(mongo, td, pg, hf, log, dry_run, budget_s, rnd=None, now_fn=None):
    rnd = rnd or random.Random()
    now_fn = now_fn or (lambda: dt.datetime.now(ET))
    t0 = time.monotonic()
    stamp = now_fn().strftime("%Y%m%d_%H%M")
    cmp_rows, summary = [], {"jobs": 0, "items": 0, "credits": 0, "ok": 0, "partial": 0, "missing": 0, "stopped": "",
                             "merged_saved": 0, "requests": 0}
    jobs = sorted(mongo.find(DB, JOBS, {"status": {"$in": ["queued", "running", "wait_ack"]}}),
                  key=lambda j: (j.get("priority", 5), str(j.get("created_at"))))
    # 12-09 抓前合併：所有需求當前段的 pending 項目，同支同級別的日期合併成一次請求（本次執行內共用）
    want = []
    for job in jobs:
        i, act = active_stage(job)
        if act == "run" and not validate_job(job):
            want += list(mongo.find(DB, ITEMS, {"job": job["_id"], "stage": job["stages"][i]["name"], "status": "pending"},
                                    {"symbol": 1, "td_symbol": 1, "interval": 1, "dates": 1}))
    td = MergedTD(td, merge_plan(want))
    budget = Budget(td, log=log, sleep=getattr(td, "_sleep", time.sleep))
    for job in jobs:
        if summary["stopped"]:
            break
        if validate_job(job):
            log("[補抓站] ⚠️ 一張需求格式錯，跳過")
            continue
        jstat = {"items": 0, "credits": 0, "ok": 0, "partial": 0, "missing": 0}
        while True:
            i, act = active_stage(job)
            if act == "wait":
                break
            if act == "done":
                if job.get("status") != "done" and not dry_run:
                    mongo.update_one(DB, JOBS, {"_id": job["_id"]}, {"$set": {"status": "done", "updated_at": now_iso()}})
                    ticket_progress(mongo, job, "補抓站：全部段已完成，等數據中心正式回覆。")
                job["status"] = "done"
                break
            stage = job["stages"][i]
            if act == "advance":
                stage["status"] = "done"
                if not dry_run:
                    mongo.update_one(DB, JOBS, {"_id": job["_id"]}, {"$set": {"stages.%d.status" % i: "done", "updated_at": now_iso()}})
                continue
            if stage.get("status") != "running":
                stage["status"] = "running"
                if not dry_run:
                    mongo.update_one(DB, JOBS, {"_id": job["_id"]}, {"$set": {"stages.%d.status" % i: "running",
                                                                              "status": "running", "updated_at": now_iso()}})
            sink = Sink(hf, mongo, job, stage["name"], stamp, dry_run, log)
            pend = list(mongo.find(DB, ITEMS, {"job": job["_id"], "stage": stage["name"], "status": "pending"},
                                   sort=[("symbol", 1), ("interval", 1)]))
            names = [s["name"] for s in job["stages"]]
            done_all = True
            for it in pend:
                if budget_s and time.monotonic() - t0 > budget_s:
                    summary["stopped"] = "time"
                elif not budget.ok():
                    summary["stopped"] = "td_usage_unknown" if budget.unknown else "td_cap"
                if summary["stopped"]:
                    done_all = False
                    break
                if validate_item(it, names):
                    st, rows, c = dict(status="missing", reason="bad_item", n_bars=0, credits=0, fetched_at=now_iso()), [], 0
                else:
                    st, rows, c = fetch_item(td, it, log)
                    if st is not None and st.get("reason") == "plan_restricted" and not job.get("internal"):
                        st["poly_probe"] = (poly_probe(pg, it, now_fn().date()) if pg is not None
                                            else {"status": "pending", "at": now_iso()})   # 12-07：由 polygon 指令補問
                budget.spent(c)
                if st is None and budget.switch():        # 12-03：這把當日用盡 → 換下一把重抓這筆
                    if budget.ok():
                        st, rows, c2 = fetch_item(td, it, log)
                        budget.spent(c2)
                        c += c2
                if st is None:
                    summary["stopped"] = "td_quota_day"
                    done_all = False
                    break
                if st["status"] == "pending":
                    done_all = False          # 有項目要隔晚重試：這段還不能結束
                sink.rows += rows
                sink.updates.append((it["_id"], st))
                jstat["items"] += 1
                jstat["credits"] += c
                if st["status"] in jstat:
                    jstat[st["status"]] += 1
                cmp_rows += poly_compare(pg, it, rows, now_fn().date(), rnd)
                if len(sink.updates) >= FLUSH_ITEMS:
                    sink.flush()
            sink.flush()
            if not done_all or summary["stopped"]:
                break
            stage["status"] = "wait_ack" if stage.get("gate") else "done"
            if not dry_run:
                sets = {"stages.%d.status" % i: stage["status"], "updated_at": now_iso()}
                if stage["status"] == "wait_ack":
                    sets["status"] = "wait_ack"
                mongo.update_one(DB, JOBS, {"_id": job["_id"]}, {"$set": sets})
                if stage["status"] == "wait_ack":
                    ticket_progress(mongo, job, "補抓站：「%s」段已跑完，請確認後把 stages.%d.ack 設為 true，下一次（每天 UTC 15:00）進下一段。" % (stage["name"], i))
            if stage["status"] == "wait_ack":
                break
        if jstat["items"]:
            summary["jobs"] += 1
            for k in ("items", "credits", "ok", "partial", "missing"):
                summary[k] += jstat[k]
            left = sum(1 for _ in mongo.find(DB, ITEMS, {"job": job["_id"], "status": "pending"}, {"_id": 1}))
            if not dry_run:
                mongo.update_one(DB, JOBS, {"_id": job["_id"]},
                                 {"$set": {"progress.last_run": dict(jstat, at=now_iso(), left=left)},
                                  "$inc": {"progress.total_items": jstat["items"], "progress.total_credits": jstat["credits"]}})
                ticket_progress(mongo, job, "補抓站本次：處理 %d 筆（ok %d／partial %d／missing %d），用 %d credits；還剩 %d 筆，約 %d 天。" % (
                    jstat["items"], jstat["ok"], jstat["partial"], jstat["missing"], jstat["credits"], left,
                    -(-left // TD_NIGHT) if left else 0))
    if cmp_rows:
        write_poly(hf, cmp_rows, now_fn().date().isoformat(), log)
    summary["merged_saved"], summary["requests"] = td.saved, td.real
    return summary


def write_poly(hf, rows, day, log):
    path = "%s/rows/%s.csv" % (POLY_PREFIX, day)
    old = hf.read(path)
    allrows = []
    if old:
        import csv
        allrows = list(csv.DictReader(io.StringIO(old)))
    allrows += rows
    hf.add(path, to_csv(allrows, CMP_COLS))
    every = []
    import csv
    for p in sorted(f for f in hf.list_files() if f.startswith(POLY_PREFIX + "/rows/") and f != path):
        txt = hf.read(p)
        if txt:
            every += list(csv.DictReader(io.StringIO(txt)))
    every += allrows
    hf.add(POLY_PREFIX + "/summary.json", json.dumps({"updated_at": now_iso(), "groups": summarize(every)},
                                                      ensure_ascii=False, indent=1))
    hf.flush("repair_dry_run", "poly_vs_td %s %d 筆" % (day, len(rows)))
    log("[補抓站] Polygon 伴隨比對：本晚 %d 筆，累計 %d 筆" % (len(rows), len(every)))


# ══ Polygon 備份線 ══════════════════════════════════════════════════

def shadow_symbol(item):
    sym = fetch_symbol(item)
    if not sym or "." in sym or "/" in sym or item.get("interval") != "1day":
        return None
    return sym


def shadow_dates(item, cut):
    return sorted({str(x)[:10] for x in item.get("dates") or [] if str(x)[:10] >= cut}) if shadow_symbol(item) else []


def shadow_plan(items, done, failed, cut):
    """→ {日期: {Polygon 代號}}：還沒抓過、失敗次數未滿的近兩年日期。"""
    plan = {}
    for it in items:
        sym = shadow_symbol(it)
        for d in shadow_dates(it, cut):
            if d in done or failed.get(d, 0) >= SHADOW_MAX_FAIL:
                continue
            plan.setdefault(d, set()).add(sym)
    return plan


def parse_grouped(results, symbols, day):
    out = []
    for r in results or []:
        if r.get("T") in symbols:
            try:
                out.append({"symbol": r["T"], "date": day, "open": float(r["o"]), "high": float(r["h"]),
                            "low": float(r["l"]), "close": float(r["c"]), "volume": float(r.get("v") or 0)})
            except (KeyError, TypeError, ValueError):
                continue
    return out


def audit_item(item, td_rows, shadow, cut, today):
    """TD 抓完的一筆 → (audit, 逐筆比對列)。shadow＝{(代號, 日期): 列}；只記比例與計數，不放價格。"""
    base = {"at": now_iso()}
    ds = shadow_dates(item, cut)
    if not ds:
        return dict(base, status="out_of_range", n=0), []
    sym = shadow_symbol(item)
    if item.get("status") == "missing":
        return dict(base, status="td_missing", n=0, shadow_dates=sum(1 for d in ds if (sym, d) in shadow)), []
    rows = []
    for r in td_rows:
        p = shadow.get((sym, r["date"]))
        if r["date"] not in ds or not p:
            continue
        row = {"run_date": today.isoformat(), "asset": item.get("asset", ""), "symbol": item["symbol"],
               "interval": "1day", "date": r["date"], "timestamp": ""}
        for k in ("open", "high", "low", "close"):
            row["d_" + k] = (p[k] / r[k] - 1) if (p.get(k) and r.get(k)) else None
        row["vol_ratio"] = (p["volume"] / r["volume"]) if (p.get("volume") and r.get("volume")) else None
        rows.append(row)
    if not rows:
        return dict(base, status="no_shadow", n=0, shadow_dates=0), []
    cl = [abs(x["d_close"]) for x in rows if x["d_close"] is not None]
    close_ok = sum(1 for v in cl if v <= 0.0005)
    ohlc_ok = sum(1 for x in rows if all(x["d_" + k] is not None and abs(x["d_" + k]) <= 0.001
                                         for k in ("open", "high", "low", "close")))
    vr = [x["vol_ratio"] for x in rows if x["vol_ratio"] is not None]
    vol_ok = sum(1 for v in vr if abs(v - 1) <= 0.02)
    n = len(rows)
    return dict(base, status="match" if close_ok == n and ohlc_ok == n and vol_ok == n else "diff", n=n,
                close_ok=close_ok, ohlc_ok=ohlc_ok, vol_ok=vol_ok, max_abs_close=max(cl) if cl else None,
                vol_ratio_med=_q(vr, 0.5), shadow_dates=len({x["date"] for x in rows})), rows


def in_sample5(item_id):
    """12-07：固定抽樣（不是每次隨機）——Polygon 側抓、主體比的是同一批。"""
    return int(hashlib.sha1(str(item_id).encode("utf-8")).hexdigest(), 16) % 100 < SHADOW5_PCT


def sample5_symbol(item):
    sym = fetch_symbol(item)
    if not sym or "." in sym or "/" in sym or item.get("interval") != "5min":
        return None
    return sym


def _read_parquet_rows(hf, path, cache):
    if path not in cache:
        import pandas as pd
        b = hf.read_bytes(path)
        cache[path] = pd.read_parquet(io.BytesIO(b)).to_dict("records") if b else []
    return cache[path]


def _active_jobs(mongo):
    # 12-07：含 done——TD 全部抓完的需求在 close 之前仍要補備份、比對、清臨時檔（舊 run_shadow 漏了剛完成的需求）
    # 12-09：跳過內部需求（認證評理已有自己的 Polygon 參考，不重抓、不核對）
    return [j for j in mongo.find(DB, JOBS, {"status": {"$in": ["queued", "running", "wait_ack", "done"]}})
            if not j.get("internal")]


def _shadow_state(job):
    sh = ((job.get("shadow") or {}).get("1day") or {})
    return set(sh.get("dates_done") or []), dict(sh.get("dates_failed") or {}), set(sh.get("dates_cleaned") or [])


def request_polygon(mongo, log, now_fn=None):
    """12-07 Polygon 待辦清單：把補抓站需要的 Polygon 工作寫進 PolygonTasks（同件自動合併），回新寫入件數。
    日線備份→grouped（近兩年、尚未核對的項目要的日期）；5 分固定抽樣→aggs；方案限定 poly_probe pending→probe。"""
    import polygon_worker as PW
    now_fn = now_fn or (lambda: dt.datetime.now(ET))
    today = now_fn().date()
    cut = (today - dt.timedelta(days=POLY_DAYS)).isoformat()
    n = 0
    for job in _active_jobs(mongo):
        jid = job["_id"]
        done, failed, cleaned = _shadow_state(job)          # 12-02～12-06 舊臨時檔的日期，不再重抓
        need = set()
        for it in mongo.find(DB, ITEMS, {"job": jid, "interval": "1day"},
                             {"symbol": 1, "td_symbol": 1, "dates": 1, "interval": 1, "audit": 1, "status": 1}):
            if it.get("audit") or it.get("status") == "missing":
                continue
            need |= set(shadow_dates(it, cut))
        for d in sorted(need - done - cleaned - {x for x, c in failed.items() if c >= SHADOW_MAX_FAIL}):
            PW.request(mongo, "grouped", {"date": d}, PW.L1, "repair:%s" % jid, due_by=PW.due_at(REPAIR_DUE))
            n += 1
        for it in mongo.find(DB, ITEMS, {"job": jid, "interval": "5min"},
                             {"symbol": 1, "td_symbol": 1, "dates": 1, "interval": 1, "shadow5": 1, "cmp5": 1}):
            if not in_sample5(it["_id"]) or it.get("cmp5") or (it.get("shadow5") or {}).get("task")                     or (it.get("shadow5") or {}).get("file"):
                continue
            sym = sample5_symbol(it)
            want = sorted({str(x)[:10] for x in it.get("dates") or [] if str(x)[:10] >= cut})
            if not sym or not want:
                mongo.update_one(DB, ITEMS, {"_id": it["_id"]}, {"$set": {"cmp5": {"status": "out_of_range", "n": 0,
                                                                                     "at": now_iso()}}})
                continue
            tid = PW.request(mongo, "aggs", {"interval": "5min", "symbol": sym, "from": want[0], "to": want[-1]}, PW.L1,
                             "repair:%s" % it["_id"], due_by=PW.due_at(REPAIR_DUE))
            mongo.update_one(DB, ITEMS, {"_id": it["_id"]}, {"$set": {"shadow5": {"task": tid, "at": now_iso()}}})
            n += 1
    for it in mongo.find(DB, ITEMS, {"poly_probe.status": "pending"},
                         {"symbol": 1, "td_symbol": 1, "dates": 1, "interval": 1}):
        ds = sorted(set(str(x)[:10] for x in it.get("dates") or []))
        recent = [x for x in ds if x >= cut]
        base = {"dates_wanted": len(ds), "dates_in_2y": len(recent), "dates_found": 0, "at": now_iso()}
        sym = fetch_symbol(it)
        if not recent or not sym or "." in sym or "/" in sym:
            mongo.update_one(DB, ITEMS, {"_id": it["_id"]}, {"$set": {"poly_probe": dict(base, status="skipped")}})
            continue
        tid = PW.request(mongo, "probe", {"interval": it["interval"], "symbol": sym, "from": recent[0],
                                          "to": recent[-1], "dates": recent}, PW.L2, "repair:%s" % it["_id"])
        mongo.update_one(DB, ITEMS, {"_id": it["_id"]}, {"$set": {"poly_probe": dict(base, status="requested",
                                                                                      task=tid)}})
        n += 1
    if n:
        log("[補抓站] 寫進 Polygon 待辦清單 %d 件（同件自動合併）" % n)
    return n


def shadow_audit(mongo, hf, log, now_fn=None):
    """12-07 主體（run，不打 Polygon）：讀 Polygon 待辦清單工作的結果做核對；還沒做完就下次再比；用完 release。
    日線：TD 已抓完、還沒核對、近兩年日期的備份都到齊（或確定抓不到）→ audit；某日期本需求都核對完 → release。
         另相容 12-02～12-06 舊臨時檔（FetchJobs.shadow.1day.dates_done），核對完照舊刪。
    5 分：抽中、清單工作已 done、TD 已抓完、還沒比 → 逐根比，寫 cmp5，release。
    探查：poly_probe.status=requested 且工作已 done／failed → 寫回數量，release。回 {audited, audited5, probed, cleaned, cmp_rows}。"""
    import polygon_worker as PW
    now_fn = now_fn or (lambda: dt.datetime.now(ET))
    today = now_fn().date()
    cut = (today - dt.timedelta(days=POLY_DAYS)).isoformat()
    out = {"audited": 0, "audited5": 0, "probed": 0, "cleaned": 0, "cmp_rows": []}
    for job in _active_jobs(mongo):
        jid = job["_id"]
        req = "repair:%s" % jid
        items = list(mongo.find(DB, ITEMS, {"job": jid, "interval": "1day"},
                                {"symbol": 1, "td_symbol": 1, "dates": 1, "status": 1, "audit": 1, "interval": 1,
                                 "asset": 1, "result_file": 1, "stage": 1}))
        done, failed, cleaned = _shadow_state(job)
        shadow, cache, settled_new, tasks = {}, {}, set(), {}
        for d in sorted(done):                                   # 舊臨時檔
            for r in _read_parquet_rows(hf, "%s/%s/1day/%s.parquet" % (SHADOW_PREFIX, jid, d), cache):
                shadow[(r["symbol"], r["date"])] = r
        need = set()
        for it in items:
            need |= set(shadow_dates(it, cut))
        syms = {shadow_symbol(it) for it in items} - {None}
        for d in sorted(need - done - cleaned):
            t = PW.get(mongo, "grouped|%s" % d)
            if not t or req not in (t.get("requesters") or []):
                continue
            tasks[d] = t
            if t.get("status") == "failed":
                settled_new.add(d)
            elif t.get("status") == "done":
                settled_new.add(d)
                path = (t.get("result") or {}).get("path")
                for r in (_read_parquet_rows(hf, path, cache) if path else []):
                    if r.get("polygon_ticker") in syms:
                        shadow[(r["polygon_ticker"], d)] = {"symbol": r["polygon_ticker"], "date": d,
                                                            **{q: r.get(q) for q in ("open", "high", "low", "close",
                                                                                     "volume")}}
        settled = done | {d for d, n in failed.items() if n >= SHADOW_MAX_FAIL} | cleaned | settled_new
        for it in items:
            if it.get("status") == "pending" or it.get("audit"):
                continue
            ds = shadow_dates(it, cut)
            if it.get("status") != "missing" and any(d not in settled for d in ds):   # TD 沒抓到的不必等備份
                continue
            td_rows = []
            if it.get("result_file"):
                td_rows = [r for r in _read_parquet_rows(hf, it["result_file"], cache) if r.get("symbol") == it["symbol"]]
            a, rows = audit_item(it, td_rows, shadow, cut, today)
            mongo.update_one(DB, ITEMS, {"_id": it["_id"]}, {"$set": {"audit": a}})
            it["audit"] = a
            out["audited"] += 1
            out["cmp_rows"] += rows
        n_clean = 0
        for d in sorted(done):                                   # 舊臨時檔：核對完照舊刪
            if all(it.get("audit") for it in items if d in shadow_dates(it, cut)):
                hf.delete("%s/%s/1day/%s.parquet" % (SHADOW_PREFIX, jid, d))
                mongo.update_one(DB, JOBS, {"_id": jid}, {"$pull": {"shadow.1day.dates_done": d},
                                                          "$addToSet": {"shadow.1day.dates_cleaned": d}})
                n_clean += 1
        if n_clean:
            hf.flush("repair_dry_run", "shadow 清除 %s 舊臨時檔 %d 個日期" % (jid, n_clean))
        for d, t in tasks.items():                               # 清單工作：本需求都核對完 → release
            if t.get("status") in ("done", "failed") and all(it.get("audit") for it in items if d in shadow_dates(it, cut)):
                PW.release(mongo, hf, t["_id"], req)
                n_clean += 1
        # 5 分抽樣比對
        n5 = 0
        for it in mongo.find(DB, ITEMS, {"job": jid, "interval": "5min"},
                             {"symbol": 1, "interval": 1, "asset": 1, "status": 1, "result_file": 1, "shadow5": 1,
                              "cmp5": 1}):
            s5 = it.get("shadow5") or {}
            if it.get("cmp5") or it.get("status") == "pending" or not (s5.get("task") or s5.get("file")):
                continue
            t = PW.get(mongo, s5["task"]) if s5.get("task") else None
            if s5.get("task") and (not t or t.get("status") not in ("done", "failed")):
                continue                                         # 還沒抓到：下次再比
            f = s5.get("file") or ((t or {}).get("result") or {}).get("path")
            pm = {(r["date"], r["timestamp"]): r for r in _read_parquet_rows(hf, f, cache)} if f else {}
            td_rows = []
            if it.get("result_file"):
                td_rows = [r for r in _read_parquet_rows(hf, it["result_file"], cache)
                           if r.get("symbol") == it["symbol"] and r.get("interval", "5min") == "5min"]
            rows = compare_rows(it, td_rows, pm, today.isoformat())
            st5 = "no_polygon" if (t or {}).get("status") == "failed" else ("done" if rows else "no_overlap")
            mongo.update_one(DB, ITEMS, {"_id": it["_id"]}, {"$set": {"cmp5": {"status": st5, "n": len(rows),
                                                                                 "at": now_iso()}}})
            if s5.get("task"):
                PW.release(mongo, hf, s5["task"], "repair:%s" % it["_id"])
            elif f:                                              # 12-07 上午版留下的檔
                hf.delete(f)
                hf.flush("repair_dry_run", "shadow5 清除")
            n5 += 1
            out["audited5"] += 1
            out["cmp_rows"] += rows
        out["cleaned"] += n_clean + n5
    # 探查：寫回數量
    for it in mongo.find(DB, ITEMS, {"poly_probe.status": "requested"}, {"poly_probe": 1}):
        pp = it.get("poly_probe") or {}
        t = PW.get(mongo, pp.get("task"))
        if t and t.get("status") not in ("done", "failed"):
            continue
        if not t:
            new = dict(pp, status="error")
        elif t["status"] == "failed":
            new = dict(pp, status="error")
        else:
            f = (t.get("result") or {}).get("dates_found", 0)
            new = dict(pp, status="ok" if f else "empty", dates_found=f)
        new.pop("task", None)
        new["at"] = now_iso()
        mongo.update_one(DB, ITEMS, {"_id": it["_id"]}, {"$set": {"poly_probe": new}})
        if t:
            PW.release(mongo, hf, t["_id"], "repair:%s" % it["_id"])
        out["probed"] += 1
    return out


def to_parquet_cols(rows, cols):
    import pandas as pd
    b = io.BytesIO()
    pd.DataFrame(rows, columns=cols).to_parquet(b, index=False)
    return b.getvalue()


# ══ 指令 ══════════════════════════════════════════════════════════

def cmd_run(a):
    from courier import keys
    from courier import mongo
    from courier.dataset import RawHF, update_data_map
    from courier.twelvedata import RepairTD
    mongo.configure(strict=True, serverSelectionTimeoutMS=20000)
    if not a.dry_run:
        mongo.create_index(DB, ITEMS, [("job", 1), ("stage", 1), ("status", 1)])
    cap_mb = mongo_mb(mongo)
    log = print
    log("[補抓站] Mongo 約 %.0f MB" % cap_mb)
    n = do_precheck(mongo, log, a.dry_run, cap_mb)
    left = window_left_s(dt.datetime.now(dt.timezone.utc))
    if left <= 0 and not a.dry_run:
        log("[補抓站] 已過 UTC %02d:%02d（額度日快結束，留給 00:05 DC 盤後），本次不抓" % STOP_UTC)
        mongo.close_all()
        return 0
    allow, d = daily_key_allowed(mongo, dt.datetime.now(ET))
    log("[補抓站] 日常那把：%s（最近交易日 %s DC 盤後%s）" % ("可用" if allow else "不用", d, "已完成" if allow else "未完成"))
    td = RepairTD(log, allow_daily=allow)
    budget_s = min(a.budget_min * 60, left)
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    import repair_arbiter as RA
    if a.dry_run or not td.ready():
        if not td.ready():
            log("[補抓站] ⚠️ 沒有 TWELVE_KEY，只做預審")
        RA.prepare(mongo, RawHF(write=False, repo=repo, written_by="BC repair_fetch（試跑）"), log, dry_run=True)
        q = sum(1 for _ in mongo.find(DB, JOBS, {"status": {"$in": ["queued", "running", "wait_ack"]}}, {"_id": 1}))
        log("[補抓站] 試跑結束：預審 %d 張；排隊中 %d 張（試跑不抓）" % (n, q))
        mongo.close_all()
        return 0
    hf = RawHF(write=True, repo=repo, written_by="BC repair_fetch")
    # 12-09 P2 評理（Jun「照範圍開工」）：先快照＋從待修清單挑單（內部需求 datacenter-cert_repair，priority 0、每天 ≤300）
    try:
        prep = RA.prepare(mongo, hf, log)
    except Exception as e:                             # 評理出錯不拖累其他需求的補抓；只記錯誤類型
        hf.pending = []
        prep = {"error": type(e).__name__}
        log("[補抓站] ⚠️ 評理挑單失敗 %s，本次只抓其他需求" % type(e).__name__)
    # 12-07：run 不打 Polygon（Polygon 只由 repair_polygon.yml 在 polygon-key 排隊內抓）；比對讀 dataset 上的備份
    s = run_jobs(mongo, td, None, hf, log, False, budget_s)
    log("[補抓站] 抓前合併：實際請求 %d 次、共用省下 %d 次" % (s["requests"], s["merged_saved"]))
    try:
        jd = RA.judge(mongo, hf, log)                  # 12-09：TD（＋Polygon 15 分）都到齊的項目評理，寫 _repair_verdict
    except Exception as e:
        hf.pending = []
        jd = {"error": type(e).__name__}
        log("[補抓站] ⚠️ 評理失敗 %s，下次再評" % type(e).__name__)
    try:                                               # 2026-12-12：評理摘要（只計數）寫 Mongo 給健康報告
        mongo.update_one("StockData", "System_State", {"id": "repair_arbiter"},
                         {"$set": RA.arbiter_state(now_iso(), prep, jd)}, upsert=True)
    except Exception as e:
        log("[補抓站] ⚠️ 評理摘要寫 Mongo 失敗 %s" % type(e).__name__)
    sh = shadow_audit(mongo, hf, log)
    if sh["cmp_rows"]:
        write_poly(hf, sh["cmp_rows"], dt.datetime.now(ET).date().isoformat(), log)
    log("[補抓站] Polygon 備份比對：日線核對 %d 筆、5 分比對 %d 筆、探查寫回 %d 筆、清除 %d 件（沒到的下次再比）" % (
        sh["audited"], sh["audited5"], sh["probed"], sh["cleaned"]))
    if request_polygon(mongo, log) or prep.get("pg_tasks") or jd.get("pg_tasks"):   # 12-07 Polygon 待辦清單：寫入後叫醒工人
        import polygon_worker as PW
        PW.kick(log)
    if s["items"]:
        update_data_map(repo, "repair", MAP_DESCRIPTOR, WRITTEN_BY,
                        note="%d 張需求、%d 筆、%d credits" % (s["jobs"], s["items"], s["credits"]))
    mongo.close_all()
    log("[補抓站] 完成：%d 張需求、%d 筆（ok %d／partial %d／missing %d）、%d credits%s" % (
        s["jobs"], s["items"], s["ok"], s["partial"], s["missing"], s["credits"],
        ("｜停止原因 " + s["stopped"]) if s["stopped"] else ""))
    return 0


def cmd_status(a):
    from courier import mongo
    mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
    q = {"_id": a.job} if a.job else {}
    for j in mongo.find(DB, JOBS, q):
        cnt = {}
        for it in mongo.find(DB, ITEMS, {"job": j["_id"]}, {"status": 1}):
            cnt[it.get("status")] = cnt.get(it.get("status"), 0) + 1
        print("%s｜%s｜段 %s｜%s｜預審 %s" % (j["_id"], j.get("status"),
              "、".join("%s:%s%s" % (s.get("name"), s.get("status") or "pending", "✓" if s.get("ack") else "")
                       for s in j.get("stages") or []), cnt,
              json.dumps({k: (j.get("estimate") or {}).get(k) for k in ("items", "credits", "nights", "errors")},
                         ensure_ascii=False)))
    mongo.close_all()
    return 0


def cmd_queue(a):
    """Jun 確認後由數據中心窗口執行：draft → queued（要有預審、沒有格式錯）。"""
    from courier import mongo
    mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
    j = mongo.find_one(DB, JOBS, {"_id": a.job})
    est = (j or {}).get("estimate") or {}
    if not j or j.get("status") != "draft":
        sys.exit("找不到 draft 狀態的需求")
    if not est or est.get("errors") or est.get("bad_items"):
        sys.exit("還沒預審或有格式錯，不能排隊")
    r = mongo.update_one(DB, JOBS, {"_id": a.job, "status": "draft"},
                         {"$set": {"status": "queued", "queued_at": now_iso(), "queued_by": "datacenter"}})
    print("已排隊" if r.modified_count == 1 else "沒有改到（狀態已變）")
    mongo.close_all()
    return 0


def cmd_close(a):
    """提出方回覆收妥後：刪該需求的 FetchItems、FetchJobs（工單照工單規則處理；dataset 結果保留）。"""
    from courier import mongo
    mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
    if not a.job:
        sys.exit("要給需求 _id")
    from courier.dataset import delete_local
    from courier import keys
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    k = delete_local(repo, "%s/%s/" % (SHADOW_PREFIX, a.job), "close %s：刪 Polygon 臨時備份" % a.job, "repair_fetch close")
    print("已刪 Polygon 臨時備份 %d 檔" % k)
    n = mongo.delete_many(DB, ITEMS, {"job": a.job}).deleted_count
    m = mongo.delete_one(DB, JOBS, {"_id": a.job}).deleted_count
    print("已刪 FetchItems %d 筆、FetchJobs %d 筆" % (n, m))
    mongo.close_all()
    return 0


def main():
    ap = argparse.ArgumentParser()
    sp = ap.add_subparsers(dest="cmd")
    r = sp.add_parser("run")
    r.add_argument("--dry-run", action="store_true")
    r.add_argument("--budget-min", type=int, default=300)
    s = sp.add_parser("status")
    s.add_argument("job", nargs="?", default="")
    q = sp.add_parser("queue")
    q.add_argument("job")
    c = sp.add_parser("close")
    c.add_argument("job")
    a = ap.parse_args()
    fn = {"run": cmd_run, "status": cmd_status, "queue": cmd_queue, "close": cmd_close}.get(a.cmd)
    if not fn:
        ap.print_help()
        return 2
    return fn(a)


if __name__ == "__main__":
    sys.exit(main())
