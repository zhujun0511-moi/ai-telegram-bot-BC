# -*- coding: utf-8 -*-
"""
repair_arbiter.py — 待修清單評理（P2；2026-12-09 Jun「照範圍開工」）

登記：MongoDB_Standard_v3「2026-12-09 新增登記」；指導 handoff_subsystem_data_conventions.md §8 與其後 12-09 紀錄。
在 repair_fetch.py run 的同一步內執行（不另開 workflow、不新增環境變數）：
  prepare（抓之前）：
    1. 快照：未評理的問題點，把當天 Yahoo 日線、Yahoo 15 分（整天）、Polygon 日線存到 `_daily_result/_trial/_repair_snapshot/<日>.parquet`
       （交表與 Polygon 參考只留 30 天，第一類第 45 天才評理）；有較新交表（隔天重抓版）就重建；該日已無未評理問題點即刪。
    2. 挑單：第二類隔天就請 TD 第三票；第一類首見滿 45 天、第 0 層近似才請 TD。同支同級別併成一項，寫進內部常駐需求
       `datacenter-cert_repair`（priority 0，最先跑；不走 draft／queue，Jun 長期授權）。每天新項目＋未抓完的合計預估 ≤ DAILY_CAP。
       第二類 15 分另向 Polygon 待辦清單要當天 15 分（requester arbiter:<項目>）。
  judge（抓之後）：TD（＋Polygon 15 分）到齊的問題點評理 → `_daily_result/_trial/_repair_verdict/verdicts.parquet`（累積、不含價格）；
    評完刪 FetchItems、release Polygon 工作。每日認證隔晚把評理結果合併進待修清單（待修清單仍只有每日認證一個寫入方）。
判定（§8）：
  第二類（Yahoo≠Polygon，同級）：TD＝Yahoo → td_confirms_yahoo（結案）；Yahoo 新版已＝Polygon → yahoo_fixed（結案）；
    TD＝Polygon≠Yahoo → yahoo_wrong（續等本地重抓，45 天仍錯可用 TD 值）；三家不同 → 第三種解釋（時間錯位一根／拆股比例／停牌）
    套得上 third_reason（結案），套不上 kept_marked（標記保留，結案）。
  第一類（日線一致、15 分高低超出日線）：①TD 15 分對 TD 日線自洽（高低不出界、末根收盤＝日線收盤）②三家日線開高低收兩兩差
    ≤ max(0.011, 0.5%) → 兩關都過 td_replace（整天 15 分改用 TD，結案）；任一關不過 kept_marked（結案）。
  TD 抓不到 → td_missing；快照或 Polygon 缺 → no_reference（皆未結、不再請 TD）。
公開 repo：日誌只印數量，不印代號、不印價格。Python 3.9 相容。
"""
import argparse
import datetime as dt
import io
import json
import sys
from zoneinfo import ZoneInfo

import daily_cert as DC

ET = ZoneInfo("America/New_York")
DB, JOBS, ITEMS = "CommData", "FetchJobs", "FetchItems"
JOB_ID = "datacenter-cert_repair"
DAILY_CAP = 300               # Jun 12-09：認證每天 TD 上限 300 credits、排在其他需求前
CAT1_AFTER_DAYS = 45          # 第一類：本地端第 5／20／45 天重抓 Yahoo，45 天仍不好才請 TD（提早門檻待 12-22 前後定）
PG_LEVEL, PG_DUE = 1, "23:00"  # 2026-12-13 三級排隊：評理第二類 15 分＝L1（當天），due_by 美東 23:00（原 PG_PRIORITY=1）
B_ABS, B_REL = 0.011, 0.005   # 第一類第二關：三家日線兩兩差 ≤ max(0.011, 0.5%)（暫定，試用後調）
SPLIT_FACTORS = (2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 25, 30, 40, 50, 100, 1.5, 2.5)
RATIO_TOL = 0.005             # 拆股比例：四價比值彼此差 ≤0.5%
FACTOR_TOL = 0.01             # 比值與拆股倍數差 ≤1%
SNAP = DC.RES + "/_trial/_repair_snapshot"
VERD = DC.RES + "/_trial/_repair_verdict"
HALTS = "_events/halts/v1"
SNAP_COLS = ["symbol", "date", "kind", "timestamp", "open", "high", "low", "close", "volume", "source", "upload"]
V_COLS = ["id", "judged_at", "outcome", "reason", "detail", "close", "td_file"]
CLOSING = ("yahoo_fixed", "td_confirms_yahoo", "polygon_confirms_yahoo", "third_reason", "kept_marked", "td_replace")
PX = ("open", "high", "low", "close")


def now_iso():
    return dt.datetime.now(ET).isoformat(timespec="seconds")


# ══ 純函數（離線可測）═══════════════════════════════════════════════

def td_symbol(sym):
    return str(sym).replace("-", ".")


def hm(ts):
    """ISO 時間字串（美東帶時區）→ 'HH:MM'。"""
    return str(ts)[11:16]


def shift(k, minutes):
    h, m = int(k[:2]), int(k[3:])
    t = h * 60 + m + minutes
    return "%02d:%02d" % (t // 60, t % 60)


def needs(r):
    """待修清單一列 → 要請 TD 的 [(級別, 日期)]。"""
    d = str(r["date"])[:10]
    if r["layer"] == "1d":
        return [("1day", d)]
    if r["category"] == DC.CAT1:
        return [("15min", d), ("1day", d)]        # 第一類第一關要 TD 日線核 TD 15 分
    return [("15min", d)]


def due(r, today):
    """這一列今天該不該請 TD。第二類：隔天就請（Jun 12-09）；第一類：首見滿 45 天且第 0 層（2026-12-24 起看 tier0 欄，舊列退回 tier0_approx）。"""
    if r["category"] == DC.CAT2:
        return True
    if r["category"] == DC.CAT1:
        fs = dt.date.fromisoformat(str(r["first_seen"])[:10])
        t0 = r.get("tier0")                                    # 2026-12-24 正式第 0 層優先（parquet 讀回是 numpy bool）
        if t0 is None or t0 != t0:
            t0 = r.get("tier0_approx")
        return bool(t0) and (today - fs).days >= CAT1_AFTER_DAYS
    return False


def candidates(rl, verdict_ids, requested, today):
    """未結、沒評過、沒排過、到期的列，按首見日早→晚。"""
    out = [r for r in rl if r["status"] == "open" and r["id"] not in verdict_ids and r["id"] not in requested
           and due(r, today)]
    return sorted(out, key=lambda r: (str(r["first_seen"]), str(r["date"]), r["id"]))


def plan_items(cands, pending_credits, cap, today, asset=None):
    """候選列 → 新 FetchItems（同支同級別併一項）。每加一列重算合計 credits，超過 cap 就停（剩下的明天再排）。
    回 (items, 收進來的 repair id, 預估 credits)。"""
    import repair_fetch as RF
    groups, taken = {}, []

    def cost(g):
        return sum(RF.item_credits({"symbol": s, "td_symbol": td_symbol(s), "interval": iv, "dates": sorted(v["dates"])})
                   for (s, iv), v in g.items())

    for r in cands:
        trial = {k: {"dates": set(v["dates"]), "ids": list(v["ids"])} for k, v in groups.items()}
        for iv, d in needs(r):
            g = trial.setdefault((r["symbol"], iv), {"dates": set(), "ids": []})
            g["dates"].add(d)
            g["ids"].append(r["id"])
        if pending_credits + cost(trial) > cap:
            break
        groups = trial
        taken.append(r["id"])
    items = []
    for (s, iv), g in sorted(groups.items()):
        items.append({"_id": "cert|%s|%s|%s" % (today.isoformat(), s, iv), "job": JOB_ID, "symbol": s,
                      "td_symbol": td_symbol(s), "interval": iv, "stage": "main", "dates": sorted(g["dates"]),
                      "asset": (asset or {}).get(s, ""), "repair_ids": sorted(set(g["ids"])), "status": "pending",
                      "attempts": 0, "created_at": now_iso()})
    return items, taken, cost(groups)


def eq_daily(a, b, quote=False):
    """日線一致：只比價格（量屬口徑）；報價快照只比收盤。"""
    if a is None or b is None:
        return False
    return DC.px_eq(a.get("close"), b.get("close")) if quote else DC.bar_eq(a, b)


def split_ratio(a, b):
    """兩邊四價比值一致且接近常見拆股倍數（或倒數）→ True。"""
    try:
        rs = [float(a[k]) / float(b[k]) for k in PX]
    except (TypeError, ValueError, KeyError, ZeroDivisionError):
        return False
    m = sum(rs) / len(rs)
    if m <= 0 or any(abs(x / m - 1) > RATIO_TOL for x in rs):
        return False
    for f in SPLIT_FACTORS:
        for x in (f, 1.0 / f):
            if abs(m / x - 1) <= FACTOR_TOL:
                return True
    return False


def time_shift(k, yb, pb, tb):
    """15 分某根三家不同：有一家的這根等於另一家前／後一根 → True。"""
    for mine, other in ((yb, pb), (yb, tb), (pb, tb), (pb, yb), (tb, yb), (tb, pb)):
        a = mine.get(k)
        if a is None:
            continue
        for dm in (-15, 15):
            b = other.get(shift(k, dm))
            if b is not None and DC.bar_eq(a, b):
                return True
    return False


def third(y, p, t, halted, shift_ok=False):
    """三家不同 → 第三種解釋代碼；套不上回 ''。"""
    if shift_ok:
        return "時間錯位"
    if (y is not None and p is not None and split_ratio(y, p)) or (y is not None and t is not None and split_ratio(y, t)):
        return "拆股比例"
    if halted:
        return "停牌"
    return ""


def vote(y, p, t, quote, orig_reason, halted, shift_ok=False):
    """第二類三票 → (outcome, reason, detail, close)。y／p／t＝dict 或 None。"""
    if y is None or p is None:
        return "no_reference", "", "快照缺 Yahoo" if y is None else "缺 Polygon", False
    if t is None:
        return "td_missing", "代號對不上（TD 查無）", "TD 無此日", False
    if eq_daily(y, t, quote):
        return "td_confirms_yahoo", "", "TD=Yahoo（Polygon 取法不同）", True
    if eq_daily(y, p, quote):
        if "yahoo≠td" in str(orig_reason):
            return "polygon_confirms_yahoo", "", "Yahoo=Polygon≠TD", True
        return "yahoo_fixed", "", "Yahoo 新版已與 Polygon 一致", True
    if eq_daily(p, t, quote):
        return "yahoo_wrong", "", "TD=Polygon≠Yahoo（等本地重抓，修不好可用 TD 值）", False
    code = third(y, p, t, halted, shift_ok)
    if code:
        return "third_reason", code, "三家不同，%s" % code, True
    return "kept_marked", "", "三家不同、說不出原因", True


def near(a, b):
    try:
        a, b = float(a), float(b)
    except (TypeError, ValueError):
        return False
    return abs(a - b) <= max(B_ABS, B_REL * max(abs(a), abs(b)))


def judge_cat1(y, p, td_day, tbars):
    """第一類 → (outcome, reason, detail, close)。y／p＝Yahoo／Polygon 日線；td_day＝TD 日線；tbars＝TD 15 分 {HH:MM: bar}。"""
    if td_day is None or not tbars:
        return "td_missing", "代號對不上（TD 查無）", "TD 日線或 15 分缺", False
    if y is None or p is None:
        return "no_reference", "", "快照缺 Yahoo 或 Polygon 日線", False
    H, L = float(td_day["high"]), float(td_day["low"])
    hi = max(float(b["high"]) for b in tbars.values())
    lo = min(float(b["low"]) for b in tbars.values())
    a_ok = (hi <= H * (1 + DC.HL_TOL) and lo >= L * (1 - DC.HL_TOL) and "15:45" in tbars
            and DC.px_eq(tbars["15:45"]["close"], td_day["close"]))
    if not a_ok:
        return "kept_marked", "", "第一關不過：TD 15 分對 TD 日線不自洽", True
    pairs = ((y, p), (y, td_day), (p, td_day))
    if not all(near(a[k], b[k]) for a, b in pairs for k in PX):
        return "kept_marked", "", "第二關不過：三家日線差距過大", True
    return "td_replace", "", "TD 自洽且三家日線接近 → 整天 15 分改用 TD", True


def merge_verdicts(old, new):
    """同 id 新的覆蓋舊的。"""
    by = {v["id"]: v for v in old}
    for v in new:
        by[v["id"]] = v
    return [by[k] for k in sorted(by)]


# ══ dataset 讀寫 ════════════════════════════════════════════════════

def _df(hf, path):
    import pandas as pd
    b = hf.read_bytes(path)
    return None if not b else pd.read_parquet(io.BytesIO(b))


def _pq(rows, cols):
    import pandas as pd
    b = io.BytesIO()
    pd.DataFrame(rows, columns=cols).to_parquet(b, index=False)
    return b.getvalue()


def load_verdicts(hf):
    df = _df(hf, VERD + "/verdicts.parquet")
    return [] if df is None else [{k: r.get(k) for k in V_COLS} for r in df.to_dict("records")]


def load_snapshot(hf, day, cache):
    if day not in cache:
        df = _df(hf, "%s/%s.parquet" % (SNAP, day))
        cache[day] = [] if df is None else df.to_dict("records")
    return cache[day]


def polyref_path(day):
    return "%s/_trial/%s/polygon_ref.parquet" % (DC.RES, day)


def ref_layer_of(x):
    """2026-12-19：參考檔列的 Polygon 值層級；舊檔沒有 ref_layer 欄（或空值）＝看 layer。"""
    v = x.get("ref_layer")
    return v if isinstance(v, str) and v else x["layer"]


def load_polyref(hf, day, cache):
    """2026-12-11：每日認證當晚寫的 Polygon 偏差 bar 參考檔 → {id: row}；沒有回 {}。"""
    if day not in cache:
        df = _df(hf, polyref_path(day))
        cache[day] = {} if df is None else {r["id"]: r for r in df.to_dict("records")}
    return cache[day]


def halted_symbols(hf, day, cache):
    if day not in cache:
        txt = hf.read("%s/%s/%s.csv" % (HALTS, day[:4], day))
        s = set()
        if txt:
            import csv
            for r in csv.DictReader(io.StringIO(txt)):
                if r.get("symbol"):
                    s.add(r["symbol"].strip().upper())
        cache[day] = s
    return cache[day]


def upload_days(files):
    return sorted({p.split("/")[1] for p in files if p.startswith(DC.UP + "/") and p.count("/") >= 2})


def snapshot_rows(day, symbols, uploads, ref):
    """uploads＝[(交表日, 交表 dict)]（舊→新）；ref＝{polygon_ticker: dict}。新版蓋舊版。→ list[dict]（SNAP_COLS）。"""
    import pandas as pd
    out = {}
    for up_day, up in uploads:
        d = up["daily"]
        d = d[(d["date"].astype(str).str[:10] == day) & d["symbol"].isin(symbols)]
        for r in d.to_dict("records"):
            out[(r["symbol"], "yahoo_1d", "")] = dict(symbol=r["symbol"], date=day, kind="yahoo_1d", timestamp="",
                                                      source=str(r.get("source") or ""), upload=up_day,
                                                      **{k: r.get(k) for k in PX + ("volume",)})
        m = up["m15"]
        m = m[m["symbol"].isin(symbols)]
        if len(m):
            ts = list(pd.to_datetime(m["timestamp"]))
            keep = [DC.et_day(t) == day for t in ts]
            got = {}
            for r, t, k in zip(m.to_dict("records"), ts, keep):
                if not k:
                    continue
                iso = (t.astimezone(ET) if t.tzinfo else t.replace(tzinfo=ET)).isoformat()
                got.setdefault(r["symbol"], []).append(dict(symbol=r["symbol"], date=day, kind="yahoo_15min",
                                                            timestamp=iso, source=str(r.get("source") or ""),
                                                            upload=up_day,
                                                            **{q: r.get(q) for q in PX + ("volume",)}))
            for s, rows in got.items():           # 新版整天蓋掉舊版整天
                for key in [x for x in out if x[0] == s and x[1] == "yahoo_15min"]:
                    del out[key]
                for r in rows:
                    out[(s, "yahoo_15min", r["timestamp"])] = r
    for s in symbols:
        p = (ref or {}).get(DC.pg_ticker(s))
        if p is not None:
            out[(s, "polygon_1d", "")] = dict(symbol=s, date=day, kind="polygon_1d", timestamp="", source="polygon",
                                             upload="", **{k: p.get(k) for k in PX + ("volume",)})
    return [out[k] for k in sorted(out)]


# ══ 執行 ════════════════════════════════════════════════════════════

def ensure_job(mongo):
    mongo.update_one(DB, JOBS, {"_id": JOB_ID}, {"$setOnInsert": {
        "status": "running", "internal": True, "standing": True, "priority": 0, "daily_cap": DAILY_CAP,
        "stages": [{"name": "main", "status": "running"}], "sources": ["td"], "created_at": now_iso(),
        "note": "每日認證待修清單評理（P2，Jun 12-09 長期授權）"}}, upsert=True)


def do_snapshot(hf, rl, verdict_ids, log, dry_run):
    """未評理問題點的當天快照。回 (重建日期數, 刪除日期數)。"""
    want = {}
    for r in rl:
        if r["status"] == "open" and r["id"] not in verdict_ids:
            want.setdefault(str(r["date"])[:10], set()).add(r["symbol"])
    files = hf.list_files()
    ups = upload_days(files)
    raw = hf.read(SNAP + "/manifest.json")
    man = json.loads(raw) if raw else {"dates": {}}
    built = dropped = 0
    for day in sorted(want):
        cand = [u for u in ups if u >= day][:2]      # 當天交表＋下一份（隔天重抓版）
        if not cand:
            continue
        old = man["dates"].get(day) or {}
        if old.get("upload") == cand[-1] and want[day] <= set(old.get("symbols") or []):
            continue
        uploads = []
        for u in cand:
            x = DC.load_upload(hf, u, log)
            if x is not None:
                uploads.append((u, x))
        if not uploads:
            continue
        ref = DC.load_ref(hf, day)
        syms = sorted(want[day] | set(old.get("symbols") or []))
        rows = snapshot_rows(day, syms, uploads, ref)
        built += 1
        man["dates"][day] = {"upload": uploads[-1][0], "symbols": syms, "rows": len(rows), "at": now_iso(),
                             "polygon_ref": ref is not None}
        if not dry_run:
            hf.add("%s/%s.parquet" % (SNAP, day), _pq(rows, SNAP_COLS))
    for day in sorted(set(man["dates"]) - set(want)):
        dropped += 1
        man["dates"].pop(day, None)
        if not dry_run:
            hf.delete("%s/%s.parquet" % (SNAP, day))
    if (built or dropped) and not dry_run:
        man["updated_at"] = now_iso()
        hf.add(SNAP + "/manifest.json", json.dumps(man, ensure_ascii=False, indent=1))
        hf.flush("repair_arbiter", "快照 重建 %d 日、刪 %d 日" % (built, dropped))
    log("[評理] 快照：重建 %d 個日期、刪除 %d 個日期" % (built, dropped))
    return built, dropped, man


def prepare(mongo, hf, log, dry_run=False, today=None):
    """抓之前：快照＋挑單。回 {snap, enqueued, credits, pg_tasks, waiting}。"""
    import polygon_worker as PW
    import repair_fetch as RF
    today = today or dt.datetime.now(ET).date()
    out = {"snap": 0, "enqueued": 0, "credits": 0, "pg_tasks": 0, "waiting": 0, "no_snapshot": 0, "pg_ref": 0}
    rl = DC.load_repair(hf)
    if not rl:
        log("[評理] 待修清單是空的")
        return out
    vids = {v["id"] for v in load_verdicts(hf)}
    out["snap"], _, man = do_snapshot(hf, rl, vids, log, dry_run)
    if not dry_run:
        ensure_job(mongo)
    mine = list(mongo.find(DB, ITEMS, {"job": JOB_ID}))
    requested = {i for it in mine for i in (it.get("repair_ids") or [])}
    pend = sum(RF.item_credits(it) for it in mine if it.get("status") == "pending")
    cands = candidates(rl, vids, requested, today)
    snap_syms = {d: set(v.get("symbols") or []) for d, v in (man.get("dates") or {}).items()}
    ready = [r for r in cands if r["symbol"] in snap_syms.get(str(r["date"])[:10], set())]
    out["no_snapshot"] = len(cands) - len(ready)
    out["candidates"] = len(cands)
    asset = {r["symbol"]: r.get("asset") or "" for r in rl}
    items, taken, credits = plan_items(ready, pend, DAILY_CAP, today, asset)
    out.update(enqueued=len(taken), credits=credits, waiting=len(ready) - len(taken), items=len(items))
    log("[評理] 挑單：到期候選 %d 列（無快照 %d）；今天排 %d 列→%d 項、約 %d credits（未抓完 %d）；排不下 %d 列明天再排" % (
        len(cands), out["no_snapshot"], len(taken), len(items), credits, pend, out["waiting"]))
    if dry_run or not items:
        return out
    cat = {r["id"]: r["category"] for r in rl}
    rday = {r["id"]: str(r["date"])[:10] for r in rl}
    rcache = {}
    for it in items:
        tasks = []
        if it["interval"] == "15min" and any(cat.get(i) == DC.CAT2 for i in it["repair_ids"]):
            for d in it["dates"]:
                need = [i for i in it["repair_ids"] if cat.get(i) == DC.CAT2 and rday.get(i) == d]
                ref = load_polyref(hf, d, rcache)
                if need and all(i in ref for i in need):     # 2026-12-11：認證當晚已留 Polygon 偏差 bar → 不再排工作
                    out["pg_ref"] += 1
                    continue
                tasks.append(PW.request(mongo, "aggs", {"interval": "15min", "symbol": DC.pg_ticker(it["symbol"]),
                                                        "from": d, "to": d}, PG_LEVEL, "arbiter:%s" % it["_id"],
                                        due_by=PW.due_at(PG_DUE)))
        it["pg_tasks"] = tasks
        out["pg_tasks"] += len(tasks)
        mongo.update_one(DB, ITEMS, {"_id": it["_id"]}, {"$setOnInsert": {k: v for k, v in it.items() if k != "_id"}},
                         upsert=True)
    mongo.update_one(DB, JOBS, {"_id": JOB_ID}, {"$set": {"status": "running", "stages.0.status": "running",
                                                          "updated_at": now_iso()}})
    log("[評理] 已寫 %d 項（Polygon 15 分工作 %d 件；改用認證參考 %d 天次）" % (len(items), out["pg_tasks"], out["pg_ref"]))
    return out


def _td_rows(hf, it, cache):
    f = it.get("result_file")
    if not f:
        return []
    if f not in cache:
        df = _df(hf, f)
        cache[f] = [] if df is None else df.to_dict("records")
    return [r for r in cache[f] if r.get("symbol") == it["symbol"] and r.get("interval") == it["interval"]]


def judge(mongo, hf, log, today=None):
    """抓之後：輸入到齊的問題點評理。回 {judged, waiting, deleted, outcomes, pg_tasks}。"""
    import polygon_worker as PW
    out = {"judged": 0, "waiting": 0, "deleted": 0, "outcomes": {}, "pg_tasks": 0}
    items = list(mongo.find(DB, ITEMS, {"job": JOB_ID}))
    if not items:
        return out
    rl = {r["id"]: r for r in DC.load_repair(hf)}
    old = load_verdicts(hf)
    vids = {v["id"] for v in old}
    by_id = {}
    for it in items:
        for i in it.get("repair_ids") or []:
            by_id.setdefault(i, []).append(it)
    tcache, scache, hcache, pcache, new = {}, {}, {}, {}, []
    rcache = {}

    def pg_ready(it):
        for tid in it.get("pg_tasks") or []:
            t = PW.get(mongo, tid)
            if t is not None and t.get("status") not in ("done", "failed"):
                return False
        return True

    def pg_bars(it, day):
        for tid in it.get("pg_tasks") or []:
            t = PW.get(mongo, tid)
            if not t or (t.get("params") or {}).get("from") != day:
                continue
            path = (t.get("result") or {}).get("path")
            if not path:
                return {}
            if path not in pcache:
                df = _df(hf, path)
                pcache[path] = [] if df is None else df.to_dict("records")
            return {hm(r["timestamp"]): r for r in pcache[path] if str(r.get("date")) == day}
        return None

    for rid, its in sorted(by_id.items()):
        r = rl.get(rid)
        if rid in vids or r is None:
            continue
        if any(it.get("status") == "pending" for it in its) or not all(pg_ready(it) for it in its):
            out["waiting"] += 1
            continue
        day = str(r["date"])[:10]
        snap = load_snapshot(hf, day, scache)
        y = next((x for x in snap if x["symbol"] == r["symbol"] and x["kind"] == "yahoo_1d"), None)
        p = next((x for x in snap if x["symbol"] == r["symbol"] and x["kind"] == "polygon_1d"), None)
        yb = {hm(x["timestamp"]): x for x in snap if x["symbol"] == r["symbol"] and x["kind"] == "yahoo_15min"}
        it15 = next((it for it in its if it["interval"] == "15min"), None)
        it1 = next((it for it in its if it["interval"] == "1day"), None)
        td1 = next((x for x in _td_rows(hf, it1, tcache) if str(x["date"]) == day), None) if it1 else None
        tb = {hm(x["timestamp"]): x for x in _td_rows(hf, it15, tcache) if str(x["date"]) == day} if it15 else {}
        halted = bool({r["symbol"].upper(), td_symbol(r["symbol"]).upper()} & halted_symbols(hf, day, hcache))
        k = str(r.get("bar_time") or "")[11:16]
        quote = y is not None and str(y.get("source") or "") == "yahoo_quote"
        td_file = (it15 or it1 or {}).get("result_file") or ""
        if r["category"] == DC.CAT1:
            o = judge_cat1(y, p, td1, tb)
            td_file = (it15 or {}).get("result_file") or ""
        elif r["layer"] == "1d":
            o = vote(y, p, td1, quote, r.get("reason"), halted)
        else:
            ref15 = {hm(x["timestamp"]): x for x in load_polyref(hf, day, rcache).values()
                     if x["symbol"] == r["symbol"] and x["layer"] == "15min"
                     and ref_layer_of(x) == "15min" and isinstance(x.get("timestamp"), str) and x["timestamp"]}   # 2026-12-19 排除日線退用列
            pb = ref15 if rid in load_polyref(hf, day, rcache) else (pg_bars(it15, day) if it15 else None)   # 2026-12-11 先讀參考檔
            if tb.get(k) is None:
                o = ("td_missing", "代號對不上（TD 查無）", "TD 無此根", False)
            elif not pb or pb.get(k) is None:
                if yb.get(k) is not None and DC.bar_eq(yb[k], tb[k]):
                    o = ("td_confirms_yahoo", "", "TD=Yahoo（Polygon 無此根）", True)
                else:
                    o = ("no_reference", "", "Polygon 無此根", False)
            else:
                o = vote(yb.get(k), pb.get(k), tb.get(k) if tb else None, False, r.get("reason"), halted,
                         shift_ok=time_shift(k, yb, pb, tb))
        outcome, reason, detail, close = o
        if outcome in ("td_missing", "no_reference"):
            td_file = ""
        new.append(dict(id=rid, judged_at=now_iso(), outcome=outcome, reason=reason, detail=detail, close=bool(close),
                        td_file=td_file))
        out["outcomes"][outcome] = out["outcomes"].get(outcome, 0) + 1
    out["judged"] = len(new)
    if new:
        allv = merge_verdicts(old, new)
        b = _pq(allv, V_COLS)
        import hashlib
        cnt = {}
        for v in allv:
            cnt[v["outcome"]] = cnt.get(v["outcome"], 0) + 1
        hf.add(VERD + "/verdicts.parquet", b)
        hf.add(VERD + "/manifest.json", json.dumps({"updated_at": now_iso(), "rows": len(allv), "sha256":
                                                    hashlib.sha256(b).hexdigest(), "counts": cnt, "columns": V_COLS},
                                                   ensure_ascii=False, indent=1))
        hf.flush("repair_arbiter", "評理 %d 筆" % len(new))
    done = vids | {v["id"] for v in new}
    for it in items:
        ids = it.get("repair_ids") or []
        if it.get("status") == "pending" or not all(i in done or i not in rl for i in ids):
            continue
        for tid in it.get("pg_tasks") or []:
            PW.release(mongo, hf, tid, "arbiter:%s" % it["_id"], flush=False)   # 2026-12-11：收集後一次提交
        mongo.delete_one(DB, ITEMS, {"_id": it["_id"]})
        out["deleted"] += 1
    if getattr(hf, "pending", None):
        hf.flush("repair_arbiter", "釋放 Polygon 快取 %d 檔" % len(hf.pending))   # 雷區第四十五條：一次提交
    log("[評理] 評理 %d 筆 %s；等輸入 %d 筆；刪已評完項目 %d" % (out["judged"], json.dumps(out["outcomes"], ensure_ascii=False),
                                                     out["waiting"], out["deleted"]))
    return out


def arbiter_state(at, prep, jd):
    """2026-12-12 健康報告用摘要（MongoDB_Standard_v3「2026-12-12 新增登記」）：只放計數，不放代號、價格。"""
    pk = ("candidates", "enqueued", "items", "credits", "waiting", "pg_tasks", "pg_ref", "error")
    jk = ("judged", "outcomes", "waiting", "deleted", "error")
    return {"id": "repair_arbiter", "last_run_at": at,
            "prepare": {k: prep[k] for k in pk if k in (prep or {})},
            "judge": {k: jd[k] for k in jk if k in (jd or {})}}


def cmd_status(a):
    from courier import keys
    from courier import mongo
    from courier.dataset import RawHF
    mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    hf = RawHF(write=False, repo=repo, written_by="repair_arbiter status")
    rl = DC.load_repair(hf)
    vs = load_verdicts(hf)
    cnt = {}
    for it in mongo.find(DB, ITEMS, {"job": JOB_ID}, {"status": 1}):
        cnt[it.get("status")] = cnt.get(it.get("status"), 0) + 1
    oc = {}
    for v in vs:
        oc[v["outcome"]] = oc.get(v["outcome"], 0) + 1
    print("待修清單 %d 列（未結 %d）；評理 %d 筆 %s；內部需求項目 %s" % (
        len(rl), sum(1 for r in rl if r["status"] == "open"), len(vs), json.dumps(oc, ensure_ascii=False), cnt))
    if a.plan:
        today = dt.date.fromisoformat(a.plan) if a.plan != "today" else dt.datetime.now(ET).date()
        c = candidates(rl, {v["id"] for v in vs}, set(), today)
        items, taken, credits = plan_items(c, 0, DAILY_CAP, today)
        print("試算 %s：到期 %d 列；可排 %d 列→%d 項、約 %d credits" % (today, len(c), len(taken), len(items), credits))
    mongo.close_all()
    return 0


def main():
    ap = argparse.ArgumentParser()
    sp = ap.add_subparsers(dest="cmd")
    s = sp.add_parser("status", help="本機查看：待修清單、評理、內部需求項目數")
    s.add_argument("--plan", default="", help="試算某天（YYYY-MM-DD 或 today）會排幾項，不寫")
    a = ap.parse_args()
    if a.cmd != "status":
        ap.print_help()
        return 2
    return cmd_status(a)


if __name__ == "__main__":
    sys.exit(main())
