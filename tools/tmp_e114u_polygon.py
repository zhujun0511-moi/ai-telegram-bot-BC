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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="只讀工單、算規模，不打 Polygon、不寫 dataset")
    a = ap.parse_args()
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
