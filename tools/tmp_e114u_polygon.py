# -*- coding: utf-8 -*-
"""
tools/tmp_e114u_polygon.py — 臨時：E114 日線壞日（TD 補不到）改用 Polygon 不復權日線（2026-12-06）

依據：Jun 12-06 拍板例外（此單限定）「本次的原因是數據源的數據都不一樣不得不採取poly的數據」＋「照範圍動工」。
「Polygon 只評估、不交付」總原則不變；本檔只服務工單 local-e114_unfixable-E114-2026-12-06-1，用完連同 workflow 刪除。
記錄：handoff_subsystem_repair_fetch.md 12-06 節。

做法：
  1. 從 Mongo CommData.Tickets 讀工單 detail.items（代號只在 Mongo，不進公開 repo）。
  2. 每個不同日期打一次 grouped daily（adjusted=false），用「當時代號」對（帶點代號用 Polygon 寫法 . → p）。
  3. grouped 沒有的近兩年代號×日，再逐支打 aggs（同一支一次蓋住所有缺的日期）。
  4. 寫 dataset `_repair/results/<工單>/`：polygon_1day.parquet（價格）、status.csv（不含價格）、manifest.json。
公開 repo：日誌只印數量，不印代號、不印價格。只讀 Mongo，不寫 Mongo。Python 3.9 相容。
"""
import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import sys
import time
from zoneinfo import ZoneInfo

sys.path.insert(0, ".")

TICKET = "local-e114_unfixable-E114-2026-12-06-1"
OUT = "_repair/results/%s" % TICKET
ET = ZoneInfo("America/New_York")
COLS = ["asset", "symbol", "polygon_ticker", "interval", "date", "open", "high", "low", "close", "volume",
        "vwap", "transactions", "source", "method"]
GUARD_WAIT_S = 1800


def pg_ticker(sym):
    """當時代號 → Polygon 寫法；只轉寫法，不換成別的代號（名冊 polygon_symbol 有指向別支的，不用）。"""
    return sym.replace(".", "p") if "." in sym else sym


def day_of_ms(ms):
    return dt.datetime.fromtimestamp(ms / 1000, tz=ET).date().isoformat()


def bar_row(asset, sym, tk, day, r, method):
    return {"asset": asset, "symbol": sym, "polygon_ticker": tk, "interval": "1day", "date": day,
            "open": float(r["o"]), "high": float(r["h"]), "low": float(r["l"]), "close": float(r["c"]),
            "volume": float(r.get("v") or 0), "vwap": r.get("vw"), "transactions": r.get("n"),
            "source": "polygon_adjusted_false", "method": method}


def plan(items):
    """→ [(asset, 代號, Polygon 代號, 日期)]"""
    out = []
    for it in items:
        sym = (it.get("symbol") or "").strip()
        if not sym:
            continue
        for d in it.get("dates") or []:
            out.append((it.get("asset") or "", sym, pg_ticker(sym), str(d)[:10]))
    return out


def fetch(pg, want, log):
    """want＝plan() 結果 → (數據列, 狀態列)。狀態：ok／not_in_polygon／polygon_refused。"""
    by_day = {}
    for w in want:
        by_day.setdefault(w[3], []).append(w)
    got, refused = {}, set()
    for i, day in enumerate(sorted(by_day)):
        j = pg.grouped_raw(day)
        if j is None:
            refused.add(day)
            continue
        idx = {r.get("T"): r for r in j.get("results") or []}
        for asset, sym, tk, d in by_day[day]:
            r = idx.get(tk)
            if r is not None:
                try:
                    got[(sym, d)] = bar_row(asset, sym, tk, d, r, "grouped")
                except (KeyError, TypeError, ValueError):
                    pass
    log("[臨時 Polygon] grouped：日期 %d 個，拒絕／無回應 %d 個，命中 %d 筆" % (len(by_day), len(refused), len(got)))
    # grouped 沒有、且該日 grouped 有回應的 → 逐支 aggs 補查
    miss = {}
    for asset, sym, tk, d in want:
        if (sym, d) not in got and d not in refused:
            miss.setdefault((asset, sym, tk), []).append(d)
    n_aggs = 0
    for (asset, sym, tk), ds in sorted(miss.items()):
        j = pg.aggs_raw(tk, 1, "day", min(ds), max(ds))
        n_aggs += 1
        if not j:
            continue
        need = set(ds)
        for r in j.get("results") or []:
            try:
                d = day_of_ms(r["t"])
                if d in need:
                    got[(sym, d)] = bar_row(asset, sym, tk, d, r, "aggs")
            except (KeyError, TypeError, ValueError):
                continue
    log("[臨時 Polygon] aggs 補查：%d 支，累計命中 %d 筆" % (n_aggs, len(got)))
    rows, status = [], []
    for asset, sym, tk, d in want:
        if (sym, d) in got:
            rows.append(got[(sym, d)])
            st = "ok"
        elif d in refused:
            st = "polygon_refused"
        else:
            st = "not_in_polygon"
        status.append({"asset": asset, "symbol": sym, "polygon_ticker": tk, "date": d, "status": st,
                       "method": got[(sym, d)]["method"] if st == "ok" else ""})
    return rows, status


def to_parquet(rows):
    import pandas as pd
    b = io.BytesIO()
    pd.DataFrame(rows, columns=COLS).to_parquet(b, index=False)
    return b.getvalue()


def to_csv(rows, cols):
    s = io.StringIO()
    w = csv.DictWriter(s, fieldnames=cols, lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return s.getvalue()


def wait_guard(log):
    from courier import github as GH
    from repair_fetch import PG_GUARD
    guard = tuple(PG_GUARD) + ("repair_fetch.yml",)
    t0 = time.time()
    while True:
        b = GH.busy_workflow(guard)
        if not b:
            return True
        if time.time() - t0 > GUARD_WAIT_S:
            log("[臨時 Polygon] ⚠️ 同倉庫用 Polygon 的工作 30 分鐘仍在跑，這次不抓")
            return False
        log("[臨時 Polygon] 讓路：有用 Polygon 的工作在跑，60 秒後再看")
        time.sleep(60)


# ── 第二批（Jun 12-06 同意）：壞日當時用舊代號的 46 代號×日 ──────────────────
# 計畫檔在私有 dataset `<OUT>/b2/plan.json`（代號不進公開 repo）：items＝[{asset, mpq_symbol, asof_ticker 或 null,
# entity_id, cik, share_class_figi, dates}]。舊代號先驗「那天屬於同一家」（CIK 或 share_class_figi 相同）才抓；
# asof_ticker 為 null 的先查 Polygon 代號變更事件找當時代號，查不到記 not_in_polygon。

def norm_cik(c):
    c = str(c or "").strip().lstrip("0")
    return c or None


def same_entity(ref, it):
    """ref＝Polygon /v3/reference/tickers/{代號}?date= 的 results；it＝計畫項。"""
    if not isinstance(ref, dict):
        return False
    a, b = norm_cik(ref.get("cik")), norm_cik(it.get("cik"))
    if a and b and a == b:
        return True
    f = (it.get("share_class_figi") or "").strip()
    return bool(f) and f in (ref.get("share_class_figi"), ref.get("composite_figi"))


def ticker_on(events, day):
    """events＝[{date, ticker}]（舊到新）→ day 當時的代號；day 早於第一筆事件回 None。"""
    cur = None
    for e in events or []:
        if e.get("date") and e["date"] <= day and e.get("ticker"):
            cur = e["ticker"]
    return cur


def resolve_b2(pg, items, events_fn, log):
    """→ {(mpq_symbol, 日期): (Polygon 代號 或 None, 狀態)}；狀態 pending／asof_unknown／asof_mismatch。"""
    from courier.polygon import PG_BASE
    out, n_ref = {}, 0
    for it in items:
        sym, ds = it["mpq_symbol"], sorted(it["dates"])
        tk_by_day = {}
        if it.get("asof_ticker"):
            tk_by_day = {d: it["asof_ticker"] for d in ds}
        else:
            ev = None
            for ident in (sym, (it.get("share_class_figi") or "")):
                if ident:
                    ev = events_fn(ident)
                    if ev:
                        break
            tk_by_day = {d: ticker_on(ev, d) for d in ds}
        for tk in sorted({t for t in tk_by_day.values() if t}):
            days = sorted(d for d, t in tk_by_day.items() if t == tk)
            ok = True
            for d in sorted({days[0], days[-1]}):          # 首尾兩天都要屬於同一家
                j = pg._get("%s/v3/reference/tickers/%s" % (PG_BASE, tk), {"date": d})
                n_ref += 1
                if not same_entity((j or {}).get("results"), it):
                    ok = False
                    break
            for d in days:
                out[(sym, d)] = (tk, "pending" if ok else "asof_mismatch")
        for d, t in tk_by_day.items():
            if not t:
                out[(sym, d)] = (None, "asof_unknown")
    log("[臨時 Polygon] 第二批：代號驗證 %d 次；可抓 %d、代號不符 %d、查不到當時代號 %d" % (
        n_ref, sum(1 for v in out.values() if v[1] == "pending"),
        sum(1 for v in out.values() if v[1] == "asof_mismatch"), sum(1 for v in out.values() if v[1] == "asof_unknown")))
    return out


def run_b2(pg, items, events_fn, log):
    """→ (數據列, 狀態列)。狀態：ok／not_in_polygon／polygon_refused／asof_mismatch／asof_unknown。"""
    res = resolve_b2(pg, items, events_fn, log)
    asset = {it["mpq_symbol"]: it.get("asset") or "" for it in items}
    by_day = {}
    for (sym, d), (tk, st) in res.items():
        if st == "pending":
            by_day.setdefault(d, []).append((sym, tk))
    got, refused = {}, set()
    for day in sorted(by_day):
        j = pg.grouped_raw(day)
        if j is None:
            refused.add(day)
            continue
        idx = {r.get("T"): r for r in j.get("results") or []}
        for sym, tk in by_day[day]:
            r = idx.get(tk)
            if r is not None:
                try:
                    got[(sym, day)] = bar_row(asset[sym], sym, tk, day, r, "grouped_asof")
                except (KeyError, TypeError, ValueError):
                    pass
    rows, status = [], []
    for (sym, d) in sorted(res):
        tk, st = res[(sym, d)]
        if st == "pending":
            if (sym, d) in got:
                rows.append(got[(sym, d)])
                st = "ok"
            else:
                st = "polygon_refused" if d in refused else "not_in_polygon"
        status.append({"asset": asset[sym], "symbol": sym, "polygon_ticker": tk or "", "date": d, "status": st,
                       "method": "grouped_asof" if st == "ok" else ""})
    log("[臨時 Polygon] 第二批 grouped：日期 %d 個，拒絕／無回應 %d 個，命中 %d 筆" % (len(by_day), len(refused), len(got)))
    return rows, status


def main_b2(a, log):
    from courier import keys
    from courier.dataset import RawHF
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    hf = RawHF(write=not a.dry_run, repo=repo, written_by="BC tmp_e114u_polygon b2")
    txt = hf.read(OUT + "/b2/plan.json")
    if not txt:
        log("[臨時 Polygon] ❌ 找不到第二批計畫檔")
        return 1
    items = json.loads(txt).get("items") or []
    log("[臨時 Polygon] 第二批計畫：%d 支、%d 代號×日" % (len(items), sum(len(it.get("dates") or []) for it in items)))
    if a.dry_run:
        log("[臨時 Polygon] 試跑結束（不打 Polygon、不寫 dataset）")
        return 0
    from courier.polygon import RawPolygon, has_key, ticket_change_events
    if not has_key():
        log("[臨時 Polygon] ❌ 沒有 POLYGON_KEY")
        return 1
    if not wait_guard(log):
        return 1
    pg = RawPolygon(log)
    pg.PG_PAUSE = 15.0
    rows, status = run_b2(pg, items, lambda ident: ticket_change_events(ident, log), log)
    pq = to_parquet(rows)
    st_csv = to_csv(status, ["asset", "symbol", "polygon_ticker", "date", "status", "method"])
    cnt = {}
    for s in status:
        cnt[s["status"]] = cnt.get(s["status"], 0) + 1
    man = {"ticket": TICKET, "batch": "b2", "source": "polygon", "adjusted": False, "interval": "1day",
           "fetched_at": dt.datetime.now(ET).isoformat(timespec="seconds"),
           "decision": "Jun 2026-12-06 例外（此單限定）＋同日同意第二批用舊代號",
           "symbol_dates": len(status), "counts": cnt, "rows": len(rows),
           "files": {"polygon_1day.parquet": hashlib.sha256(pq).hexdigest(),
                     "status.csv": hashlib.sha256(st_csv.encode("utf-8")).hexdigest()},
           "note": "symbol＝MPQ 代號；polygon_ticker＝實際查詢的當時代號；首尾日都驗過 CIK 或 share_class_figi 屬同一家才抓。"}
    hf.add(OUT + "/b2/polygon_1day.parquet", pq)
    hf.add(OUT + "/b2/status.csv", st_csv)
    hf.add(OUT + "/b2/manifest.json", json.dumps(man, ensure_ascii=False, indent=1))
    hf.flush(".", "E114 第二批：舊代號 Polygon 不復權日線（Jun 12-06）")
    log("[臨時 Polygon] ✅ 第二批已寫 dataset：%d 列；狀態 %s" % (len(rows), json.dumps(cnt, ensure_ascii=False)))
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="只讀工單、算規模，不打 Polygon、不寫 dataset")
    ap.add_argument("--batch", default="b1", choices=("b1", "b2"))
    a = ap.parse_args()
    if a.batch == "b2":
        return main_b2(a, print)
    log = print
    from courier import keys
    from courier import mongo
    mongo.configure(strict=True, serverSelectionTimeoutMS=20000)
    t = list(mongo.find("CommData", "Tickets", {"_id": TICKET}))
    mongo.close_all()
    if not t:
        log("[臨時 Polygon] ❌ 找不到工單")
        return 1
    want = plan(((t[0].get("detail") or {}).get("items")) or [])
    log("[臨時 Polygon] 工單：%d 支、%d 代號×日、%d 個日期" % (
        len({w[1] for w in want}), len(want), len({w[3] for w in want})))
    if a.dry_run:
        log("[臨時 Polygon] 試跑結束（不打 Polygon、不寫 dataset）")
        return 0
    from courier.polygon import RawPolygon, has_key
    if not has_key():
        log("[臨時 Polygon] ❌ 沒有 POLYGON_KEY")
        return 1
    if not wait_guard(log):
        return 1
    pg = RawPolygon(log)
    pg.PG_PAUSE = 15.0                   # 免費 5 次／分鐘，放慢
    rows, status = fetch(pg, want, log)
    pq = to_parquet(rows)
    st_csv = to_csv(status, ["asset", "symbol", "polygon_ticker", "date", "status", "method"])
    cnt = {}
    for s in status:
        cnt[s["status"]] = cnt.get(s["status"], 0) + 1
    man = {"ticket": TICKET, "source": "polygon", "adjusted": False, "interval": "1day",
           "fetched_at": dt.datetime.now(ET).isoformat(timespec="seconds"),
           "decision": "Jun 2026-12-06 例外：此單限定可用 Polygon 交付",
           "symbol_dates": len(status), "counts": cnt, "rows": len(rows),
           "files": {"polygon_1day.parquet": hashlib.sha256(pq).hexdigest(),
                     "status.csv": hashlib.sha256(st_csv.encode("utf-8")).hexdigest()},
           "note": "不復權（adjusted=false）；代號用當時代號（帶點轉 Polygon 寫法），不換成別的代號。"}
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    from courier.dataset import RawHF
    hf = RawHF(write=True, repo=repo, written_by="BC tmp_e114u_polygon")
    hf.add(OUT + "/polygon_1day.parquet", pq)
    hf.add(OUT + "/status.csv", st_csv)
    hf.add(OUT + "/manifest.json", json.dumps(man, ensure_ascii=False, indent=1))
    hf.flush(".", "E114 TD 補不到 → Polygon 不復權日線（Jun 12-06 例外）")
    log("[臨時 Polygon] ✅ 已寫 dataset：%d 列；狀態 %s" % (len(rows), json.dumps(cnt, ensure_ascii=False)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
