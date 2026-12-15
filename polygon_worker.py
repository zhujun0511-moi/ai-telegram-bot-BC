# -*- coding: utf-8 -*-
"""
polygon_worker.py — Polygon 待辦清單＋工人（2026-12-07，Jun「給 poly 加一個模塊……先進行一次任務整理……只要有任務就會繼續跑」
＋「有些工作是每日都要做的……不能刪除或者要生成一個新的任務」＋「同意 push」）

登記：MongoDB_Standard_v3「2026-12-07 新增登記之二」。雷區第三十七條（POLYGON_KEY 同組排隊 polygon-key）。
所有要用 Polygon 的工作寫進 CommData.PolygonTasks；本工人（polygon_worker.yml，job 層 polygon-key 排隊）每次開工：
  1. 整理：到期的每日範本（type=template）產生當天那一份（漏跑最多往回補 lookback_days 天）；
  2. 排序：pending 的單次工作按 (priority, created_at)；同一件事 _id 相同＝已在寫入時去重；
  3. 切一塊（約 CHUNK_MIN 分鐘）做；做完還有剩 → 自己排下一棒（排到隊尾，別的 Polygon 工作可插隊）；一天最多 MAX_RELAYS 棒。
工作種類：grouped（全市場單日 → _daily_ref/polygon_grouped/<日>.parquet，全市場、與每日認證同格式，參考檔不刪）、
         aggs（個股一段 → _polygon_cache/<級別>/<代號>/<起>_<訖>.parquet）、probe（只記有沒有、有幾天）。
請求方用完呼叫 release() 把自己劃掉；沒有請求方且已 done／failed → 刪工作（_polygon_cache 檔一併刪）。
公開 repo：日誌只印數量，不印代號、不印價格。Polygon 只做比對／備份，不交付。Python 3.9 相容。
2026-12-11（Jun「兩件都開工」）：HF dataset 每小時最多 128 次提交（雷區第四十五條）→ 不再每件提交一次，
  改成累積 FLUSH_EVERY 件（或這一棒結束）合併一次提交；提交成功後才在 Mongo 標 done（提交失敗＝留 pending 下次重做、
  這一棒停下且不接力）。release(flush=False) 讓請求方先收集刪除、最後自己一次提交。
2026-12-13（Jun「工人要清楚單子是有層級的，某些要立刻做、某些不需要立刻做，有明確的排隊機制」＋「照這樣定」）：
  三級排隊（登記 MongoDB_Standard_v3「2026-12-13 新增登記之四」；指導 handoff_subsystem_data_audit.md §8-D）——
  欄位 level（0＝L0 立刻／1＝L1 當天／2＝L2 有空）＋due_by（只 L1；美東 ISO）；同 _id 合併時兩者都取較急者；
  priority 保留＝level（舊程式讀得懂）。排序＝(level, due_by〔空排最後〕, created_at, _id)。
  **每做完一件就重讀一次待辦**（不再一棒只排一次）→ L0 進來下一件就輪到它。
  System_State{id:"polygon_chain"}.last_stats.queue＝各級待辦數、L1 過時未做數、L2 最久等幾天（健康報告讀）。
2026-12-14（Jun「排程後 立刻進行乙的工作 目前poly沒有太多任務 要充分利用空閒」；登記 MongoDB_Standard_v3「2026-12-14 新增登記之三」）：
  新工作種類 splits（個股全歷史拆股紀錄 /v3/reference/splits → _polygon_cache/splits/<代號>.parquet，不含價格；
  不受美東當天限制）。
"""
import argparse
import datetime as dt
import io
import sys
import time
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
DB, COL = "CommData", "PolygonTasks"
CACHE = "_polygon_cache"
GROUPED_REF = "_daily_ref/polygon_grouped"
CHUNK_MIN = 60
MAX_RELAYS = 20
MAX_ATTEMPTS = 3
FLUSH_EVERY = 50          # 2026-12-11：每 50 件合併一次提交（一棒 158 件＝4 次）
LOOKBACK_DAYS = 10
WORKFLOW = "polygon_worker.yml"
SPAN = {"1day": (1, "day"), "1hour": (1, "hour"), "15min": (15, "minute"), "5min": (5, "minute"), "1min": (1, "minute")}
CACHE_COLS = ["symbol", "date", "timestamp", "open", "high", "low", "close", "volume"]
REF_COLS = ["polygon_ticker", "date", "open", "high", "low", "close", "volume"]
SPLITS_COLS = ["symbol", "execution_date", "split_from", "split_to", "polygon_id"]
# 2026-12-13 三級排隊（Jun「照這樣定」）：請求方只選級別，不再自己填數字
L0, L1, L2 = 0, 1, 2
LEVELS = {
    L0: "立刻：有人卡在這張單上等（每日認證要的全市場日線、本地端工單要的查詢）",
    L1: "當天：今天要做完、有下游在等（認證深查、評理 15 分、補抓站備份／抽樣）；帶 due_by，過時健康報告亮燈",
    L2: "有空：不急、可等數天（核查缺口認證、補抓站 probe、歷史回補）；不亮燈，只記最久等幾天",
}


def now_iso(now=None):
    return (now or dt.datetime.now(ET)).astimezone(ET).replace(microsecond=0).isoformat()


# ══ 工作編號（＝去重鍵）══════════════════════════════════════════════

def task_id(kind, params):
    if kind == "grouped":
        return "grouped|%s" % params["date"]
    if kind in ("aggs", "probe"):
        return "%s|%s|%s|%s|%s" % (kind, params["interval"], params["symbol"], params["from"], params["to"])
    if kind == "splits":
        return "splits|%s" % params["symbol"]
    raise ValueError("unknown kind")


def splits_path(params):
    return "%s/splits/%s.parquet" % (CACHE, params["symbol"].replace("/", "_"))


def cache_path(params):
    return "%s/%s/%s/%s_%s.parquet" % (CACHE, params["interval"], params["symbol"].replace("/", "_"),
                                       params["from"], params["to"])


def request(mongo, kind, params, level, requester, now=None, due_by=None):
    """寫入一件工作（同 _id 合併：請求方加進清單；level、due_by 都取較急者）。回 _id。
    level 只收 L0／L1／L2；due_by（美東 ISO 字串）只給 L1。priority 欄保留＝level。"""
    if level not in LEVELS:
        raise ValueError("level 只收 L0／L1／L2")
    tid = task_id(kind, params)
    mins = {"level": level, "priority": level}
    if due_by and level == L1:
        mins["due_by"] = due_by
    mongo.update_one(DB, COL, {"_id": tid}, {
        "$setOnInsert": {"type": "task", "kind": kind, "params": params, "status": "pending", "attempts": 0,
                         "created_at": now_iso(now)},
        "$addToSet": {"requesters": requester},
        "$min": mins,
        "$set": {"updated_at": now_iso(now)}}, upsert=True)
    return tid


def due_at(hhmm, now=None):
    """L1 的 due_by：美東今天 hh:mm；若現在已過，算明天同一時刻（不讓剛寫入的單立刻算過時）。"""
    now = (now or dt.datetime.now(ET)).astimezone(ET)
    hh, mm = (int(x) for x in hhmm.split(":"))
    d = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
    if d <= now:
        d += dt.timedelta(days=1)
    return d.isoformat()


def get(mongo, tid):
    return mongo.find_one(DB, COL, {"_id": tid})


def release(mongo, hf, tid, requester, flush=True):
    """請求方用完：劃掉自己；沒人要了且已 done／failed → 刪工作（_polygon_cache 檔一併刪，參考檔不刪）。回 True＝已刪。
    2026-12-11：flush=False → 只把刪檔排進 hf.pending，由呼叫方最後一次提交（大量釋放時避免每件一個 commit）。"""
    mongo.update_one(DB, COL, {"_id": tid}, {"$pull": {"requesters": requester}})
    t = get(mongo, tid)
    if not t or t.get("type") != "task" or t.get("requesters") or t.get("status") not in ("done", "failed"):
        return False
    p = (t.get("result") or {}).get("path")
    if p and p.startswith(CACHE + "/"):
        hf.delete(p)
        if flush:
            hf.flush("polygon_worker", "release %s" % tid)
    mongo.delete_one(DB, COL, {"_id": tid})
    return True


# ══ 每日範本 ══════════════════════════════════════════════════════════

def occurrences(tpl, now_et):
    """範本到期的日期（last_generated 之後、今天為止；今天要過了 at_et；最多往回 lookback_days 天）。"""
    today = now_et.date()
    hh, mm = (int(x) for x in str(tpl.get("at_et") or "00:00").split(":"))
    last_day = today if (now_et.hour, now_et.minute) >= (hh, mm) else today - dt.timedelta(days=1)
    start = last_day - dt.timedelta(days=int(tpl.get("lookback_days") or LOOKBACK_DAYS) - 1)
    lg = tpl.get("last_generated")
    if lg:
        start = max(start, dt.date.fromisoformat(lg) + dt.timedelta(days=1))
    out, d = [], start
    while d <= last_day:
        if tpl.get("every") != "trading_day" or d.weekday() < 5:
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


def fill(params, day):
    return {k: (v.replace("{date}", day) if isinstance(v, str) else v) for k, v in (params or {}).items()}


def expand_templates(mongo, now_et, log):
    """到期範本 → 產生當天那一份（範本本身永不刪）。回產生件數。"""
    n = 0
    for tpl in list(mongo.find(DB, COL, {"type": "template"})):
        days = occurrences(tpl, now_et)
        t = tpl.get("task") or {}
        for d in days:
            lv = int(t.get("level", t.get("priority", L2)))
            request(mongo, t["kind"], fill(t.get("params"), d), min(max(lv, L0), L2), tpl["_id"], now_et)
            n += 1
        if days:
            mongo.update_one(DB, COL, {"_id": tpl["_id"]}, {"$set": {"last_generated": days[-1],
                                                                       "updated_at": now_iso(now_et)}})
    if n:
        log("[Polygon 工人] 範本產生 %d 件" % n)
    return n


# ══ 執行 ══════════════════════════════════════════════════════════════

def to_parquet(rows, cols):
    import pandas as pd
    b = io.BytesIO()
    pd.DataFrame(rows, columns=cols).to_parquet(b, index=False)
    return b.getvalue()


def parse_aggs(interval, results, params):
    rows = []
    for r in results or []:
        t = dt.datetime.fromtimestamp(r["t"] / 1000, tz=dt.timezone.utc).astimezone(ET)
        if interval == "1day":
            # 2026-12-14：日線日期經 courier.polygon.bar_date（UTC 日期）；不認得的格式整件失敗（雷區 2026-12-14）
            from courier.polygon import bar_date, UnknownFormat
            day = bar_date(r["t"], "day")
            if day is None:
                raise UnknownFormat("1day")
        else:
            day = t.date().isoformat()
        if not (params["from"] <= day <= params["to"]):
            continue
        rows.append({"symbol": params["symbol"], "date": day,
                     "timestamp": "" if interval == "1day" else t.isoformat(),
                     "open": r.get("o"), "high": r.get("h"), "low": r.get("l"), "close": r.get("c"),
                     "volume": r.get("v")})
    return rows


def execute(t, pg, hf, today):
    """做一件 → (狀態, result) ；狀態 done／retry（之後再試，不計失敗）／error（計一次失敗）。"""
    k, p = t["kind"], t["params"]
    if k == "grouped":
        if p["date"] >= today:
            return "retry", None            # 美東當天（含未來）Polygon 不給（403 或 DELAYED 0 筆）
        j = pg.grouped_raw(p["date"])
        if j is None:
            return "error", None
        rows = [{"polygon_ticker": r["T"], "date": p["date"], "open": r.get("o"), "high": r.get("h"),
                 "low": r.get("l"), "close": r.get("c"), "volume": r.get("v")}
                for r in (j.get("results") or []) if r.get("T")]
        if not rows:
            return "done", {"n": 0, "path": None, "status": j.get("status")}
        path = "%s/%s.parquet" % (GROUPED_REF, p["date"])
        hf.add(path, to_parquet(rows, REF_COLS))       # 2026-12-11：由 run_chunk 合併提交
        return "done", {"n": len(rows), "path": path}
    if k == "splits":                       # 2026-12-14：全歷史拆股紀錄，不受當天限制
        res = pg.all_pages("/v3/reference/splits", {"ticker": p["symbol"], "limit": 1000})
        if res is None:
            return "error", None
        rows = [{"symbol": p["symbol"], "execution_date": r.get("execution_date"), "split_from": r.get("split_from"),
                 "split_to": r.get("split_to"), "polygon_id": r.get("id")}
                for r in res if r.get("execution_date")]
        if not rows:
            return "done", {"n": 0, "path": None}
        path = splits_path(p)
        hf.add(path, to_parquet(rows, SPLITS_COLS))
        return "done", {"n": len(rows), "path": path}
    mult, span = SPAN[p["interval"]]
    if p["to"] >= today:
        return "retry", None
    j = pg.aggs_raw(p["symbol"], mult, span, p["from"], p["to"])
    if j is None:
        return "error", None
    try:
        rows = parse_aggs(p["interval"], j.get("results"), p)
    except ValueError:                      # courier.polygon.UnknownFormat：時間戳格式不認得 → 計一次失敗、不寫
        return "error", {"why": "unknown_t_format"}
    if k == "probe":
        found = {r["date"] for r in rows}
        if p.get("dates"):                  # 只數需求要的那幾天（params.dates 不進編號）
            found &= set(p["dates"])
        return "done", {"n": len(rows), "dates_found": len(found), "path": None}
    if not rows:
        return "done", {"n": 0, "path": None}
    path = cache_path(p)
    hf.add(path, to_parquet(rows, CACHE_COLS))         # 2026-12-11：由 run_chunk 合併提交
    return "done", {"n": len(rows), "path": path}


def level_of(t):
    """沒有 level 的舊單：用 priority（舊 1／2／3 → 夾進 0～2）；都沒有＝L2。"""
    v = t.get("level", t.get("priority", L2))
    try:
        return min(max(int(v), L0), L2)
    except (TypeError, ValueError):
        return L2


def order_key(t):
    return (level_of(t), t.get("due_by") or "~", str(t.get("created_at")), t["_id"])


def pending(mongo):
    ts = [t for t in mongo.find(DB, COL, {"type": "task", "status": "pending"})]
    ts.sort(key=order_key)
    return ts


def next_task(mongo, skip):
    """重讀待辦、挑最急的一件（skip＝這一棒已試過或已暫存待提交的 _id）。沒有回 None。"""
    for t in pending(mongo):
        if t["_id"] not in skip:
            return t
    return None


def queue_stats(tasks, now_et):
    """各級待辦數、L1 過了 due_by 未做數、L2 最久等幾天（只數量，健康報告讀）。"""
    now_s = now_iso(now_et)
    q = {"l0": 0, "l1": 0, "l2": 0, "l1_overdue": 0, "l2_oldest_days": 0}
    for t in tasks:
        lv = level_of(t)
        q["l%d" % lv] += 1
        if lv == L1 and t.get("due_by") and str(t["due_by"]) < now_s:
            q["l1_overdue"] += 1
        if lv == L2 and t.get("created_at"):
            try:
                c = dt.datetime.fromisoformat(str(t["created_at"])).astimezone(ET)
                q["l2_oldest_days"] = max(q["l2_oldest_days"], (now_et - c).days)
            except ValueError:
                pass
    return q


def run_chunk(mongo, pg, hf, log, deadline, now_fn=None, flush_every=FLUSH_EVERY):
    """整理＋切一塊做到 deadline。回 {generated, done, retry, failed, errors, left, commits, flush_failed}。
    2026-12-11：做完的先暫存，每 flush_every 件（及結束時）合併一次提交，提交成功才標 done。"""
    now_fn = now_fn or (lambda: dt.datetime.now(ET))
    now_et = now_fn()
    today = now_et.date().isoformat()
    st = {"generated": expand_templates(mongo, now_et, log), "done": 0, "retry": 0, "failed": 0, "errors": 0, "left": 0,
          "commits": 0, "flush_failed": 0}
    staged = []

    def commit():
        if not staged:
            return True
        try:
            n = hf.flush("polygon_worker", "%d 件" % len(staged))
        except Exception as e:
            log("[Polygon 工人] ⚠️ 合併提交失敗（%s）：%d 件留待下次重做" % (type(e).__name__, len(staged)))
            if isinstance(getattr(hf, "pending", None), list):
                hf.pending.clear()
            st["flush_failed"] += len(staged)
            staged.clear()
            return False
        if n:
            st["commits"] += 1
        for tid, result in staged:
            mongo.update_one(DB, COL, {"_id": tid}, {"$set": {"status": "done", "result": result,
                                                              "done_at": now_iso(), "updated_at": now_iso()}})
        st["done"] += len(staged)
        staged.clear()
        return True

    tried = set()                 # 這一棒已試過（retry／error）或已暫存待提交的 _id
    while time.monotonic() <= deadline:
        t = next_task(mongo, tried)            # 2026-12-13：每件重讀待辦，L0 進來下一件就輪到它
        if t is None:
            break
        tried.add(t["_id"])
        res, result = execute(t, pg, hf, today)
        if res == "retry":
            st["retry"] += 1
            continue
        if res == "error":
            a = t.get("attempts", 0) + 1
            sets = {"attempts": a, "updated_at": now_iso()}
            if a >= MAX_ATTEMPTS:
                sets.update(status="failed", done_at=now_iso())
                st["failed"] += 1
            else:
                st["errors"] += 1
            mongo.update_one(DB, COL, {"_id": t["_id"]}, {"$set": sets})
            continue
        staged.append((t["_id"], result))
        if len(staged) >= flush_every and not commit():
            break
    commit()
    rest = pending(mongo)
    today_ok = [t for t in rest if not _not_yet(t, today)]
    st["left"] = len(today_ok)
    st["waiting_today"] = len(rest) - len(today_ok)
    st["queue"] = queue_stats(rest, now_fn())
    return st


def _not_yet(t, today):
    p = t.get("params") or {}
    return (p.get("date") or p.get("to") or "") >= today


# ══ 叫醒／接力 ══════════════════════════════════════════════════════════

def kick(log=print):
    """寫入方呼叫：叫醒工人（同倉庫 workflow_dispatch；workflow 層 polygon-worker 會把重複叫醒合併成一個等候）。"""
    from courier.outbound import dispatch_workflow
    ok = dispatch_workflow(WORKFLOW)
    log("[Polygon 工人] 叫醒%s" % ("成功" if ok else "失敗（等每日排程保底）"))
    return ok


def relay_allowed(state, today):
    return (state or {}).get("date") != today or int((state or {}).get("relays", 0)) < MAX_RELAYS


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chunk-min", type=int, default=CHUNK_MIN)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    log = print
    from courier import keys
    from courier import mongo
    from courier.dataset import RawHF
    from courier.polygon import RawPolygon, has_key
    mongo.configure(strict=True, serverSelectionTimeoutMS=20000)
    if a.dry_run:
        n = sum(1 for _ in mongo.find(DB, COL, {"type": "task", "status": "pending"}, {"_id": 1}))
        m = sum(1 for _ in mongo.find(DB, COL, {"type": "template"}, {"_id": 1}))
        log("[Polygon 工人] 試跑：待辦 %d 件、範本 %d 個（不打外部、不寫）" % (n, m))
        mongo.close_all()
        return 0
    if not has_key():
        log("[Polygon 工人] ⚠️ 沒有 POLYGON_KEY")
        mongo.close_all()
        return 1
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    hf = RawHF(write=True, repo=repo, written_by="BC polygon_worker")
    st = run_chunk(mongo, RawPolygon(log), hf, log, time.monotonic() + a.chunk_min * 60)
    today = dt.datetime.now(ET).date().isoformat()
    state = mongo.find_one("StockData", "System_State", {"id": "polygon_chain"}) or {}
    relays = int(state.get("relays", 0)) if state.get("date") == today else 0
    relay = st["left"] > 0 and relay_allowed(state, today) and not st["flush_failed"]   # 提交失敗（多半限速）不接力
    if relay:
        relays += 1
    mongo.update_one("StockData", "System_State", {"id": "polygon_chain"},
                     {"$set": {"id": "polygon_chain", "date": today, "relays": relays, "last_run": now_iso(),
                               "last_stats": st}}, upsert=True)
    mongo.close_all()
    log("[Polygon 工人] 本棒：範本產生 %d、完成 %d、等明天以後 %d、重試中 %d、失敗 %d；剩 %d 件；合併提交 %d 次%s" % (
        st["generated"], st["done"], st["waiting_today"], st["errors"], st["failed"], st["left"], st["commits"],
        "、提交失敗 %d 件（等排程重做）" % st["flush_failed"] if st["flush_failed"] else ""))
    q = st["queue"]
    log("[Polygon 工人] 排隊：L0 %d／L1 %d（過時 %d）／L2 %d（最久 %d 天）" % (
        q["l0"], q["l1"], q["l1_overdue"], q["l2"], q["l2_oldest_days"]))
    if relay:
        kick(log)
        log("[Polygon 工人] 接力第 %d 棒" % relays)
    elif st["left"]:
        log("[Polygon 工人] 今天接力已達上限 %d 棒，剩下的等明天排程" % MAX_RELAYS)
    return 0


if __name__ == "__main__":
    sys.exit(main())
