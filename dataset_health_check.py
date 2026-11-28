# -*- coding: utf-8 -*-
"""
dataset_health_check.py — dataset 資料地圖稽核 + Yahoo(mp_data) vs TD(Mongo) 週對帳（2026-09-05）

設計：handoff_subsystem_dataset_map.md（五、六）。補「Yahoo mp_data 無 repo 側驗證」缺口（紅隊 #6）
      + 把地圖稽核做到「資料級、非只路徑」（紅隊 #8）。取代已刪的 mp_poly_compare_summary.json。

兩塊：
  [audit] 讀 DATA_MAP.json + _map/{product}.json，比對 dataset 實況：
          ① 每 product 的 root / path_template（抽樣 ticker）能不能解到真的存在的檔；
          ② _retired 前綴是否真的沒了（還在＝告警）；
          ③ 未宣告寫入方：provenance.last_written_by ∉ expected_writers → 告警（只提示、不擋）。
  [crosscheck] 2026-11-28 改（Jun「照建議改」）：原「full_set 的 Yahoo d.csv vs TD」因 d.csv 自 2026-10-18 凍結
          （撤銷復權序列，_map/ticker_bars.json 標 frozen）不再可比 → 改成 full_set 的 TD 日線（Mongo Bars period=D）
          vs Polygon 全市場單日（courier/polygon.grouped_daily_close），最近 CHECK_DAYS 個交易日；
          收盤差 > 門檻、Mongo 缺 Polygon 有成交的交易日 → 告警（一類一條，列前幾例）。

env：MONGO_URI、HF_TOKEN、HF_REPO_ID（預設 zhujun0511-AI/ai-telegram-bot-dataset）、POLYGON_KEY。
用法：python dataset_health_check.py [--full] [--tol 0.01]（--full 保留相容，現在一律全掃）
exit 0=無告警 / 1=有告警。Python 3.9 相容。
"""
import os
import sys
import json
import datetime
from zoneinfo import ZoneInfo

# 2026-10-16「唯一的門」：HF dataset、Mongo、鑰匙（含本機備援鑰匙檔）一律經 courier。
from courier import mongo as M
from courier import keys
from courier import polygon as PG
from courier.dataset import HealthDataset

HF_REPO_DEFAULT = "zhujun0511-AI/ai-telegram-bot-dataset"
SAMPLE_TICKER = "AAPL"   # audit 抽樣解路徑用（full_set 幾乎必有）
ET = ZoneInfo("America/New_York")


# _load_env／_dl_json／_last_csv_row 已逐字搬進門（2026-10-16）：courier/keys.load_local_env、
# courier/dataset.HealthDataset.dl_json／last_csv_row（token 留在門內）。


def run_audit(ds, have_paths):
    warns = []
    root_idx = ds.dl_json("DATA_MAP.json")
    if not root_idx:
        return ["[audit] ❌ DATA_MAP.json 不存在"]
    products = root_idx.get("products", {})
    print("[audit] products=%s｜_retired=%s" % (list(products.keys()), root_idx.get("_retired")))
    # ③ _retired 真的沒了
    for pref in root_idx.get("_retired", []):
        hit = any(p == pref or p.startswith(pref + "/") for p in have_paths)
        if hit:
            warns.append("[audit] ⚠️ _retired 前綴仍有檔存在: %s" % pref)
    # 逐 product
    for name, mpath in products.items():
        doc = ds.dl_json(mpath)
        if not doc:
            warns.append("[audit] ⚠️ product 小檔缺: %s" % mpath); continue
        tmpl = doc.get("path_template")
        if tmpl:
            try:
                sample = tmpl.format(ticker=SAMPLE_TICKER, period="d")
            except Exception:
                sample = tmpl.replace("{ticker}", SAMPLE_TICKER).replace("{period}", "d")
            # 只有 ticker_bars 這種帶 {ticker} 的才好抽樣驗；signal_snapshots/prompts 抽樣較難，驗 root/前綴存在
            if "{" not in sample:
                if sample not in have_paths:
                    # 對 ticker_bars：sample d 可能真不存在（該票沒 d），放寬成「root 下有檔」
                    root = doc.get("root") or sample.split("/")[0]
                    if not any(p.startswith(root + "/") for p in have_paths):
                        warns.append("[audit] ⚠️ %s：root/路徑解不到任何檔（%s）" % (name, root))
        # ③ 未宣告寫入方
        prov = doc.get("provenance", {})
        lwb = prov.get("last_written_by")
        exp = doc.get("expected_writers", [])
        # 豁免一次性遷移/bootstrap（consolidation_*）——遷移本來就合法碰任何格
        if lwb and exp and not lwb.startswith("consolidation") \
           and not any(lwb.split("(")[0] in e for e in exp):
            warns.append("[audit] ⚠️ %s：last_written_by=%s 不在 expected_writers=%s（未宣告寫入方）"
                         % (name, lwb, exp))
    return warns


CHECK_DAYS = 5          # 2026-11-28：TD 日線對 Polygon，看最近幾個交易日
MAX_LOOKBACK = 12       # 最多往回試幾個平日（遇休市日跳過）
SHOW = 10               # 每類告警最多列幾支


def frozen_periods(ticker_bars_doc):
    """2026-11-28：_map/ticker_bars.json 裡 status＝frozen 的 period → frozen_since（沒有＝空 dict）。"""
    out = {}
    for p, v in ((ticker_bars_doc or {}).get("periods") or {}).items():
        if isinstance(v, dict) and v.get("status") == "frozen":
            out[p] = v.get("frozen_since") or "?"
    return out


def recent_weekdays(today, n):
    """today 之前（不含）往回 n 個平日，新到舊。"""
    out, d = [], today
    while len(out) < n:
        d -= datetime.timedelta(days=1)
        if d.weekday() < 5:
            out.append(d.isoformat())
    return out


def compare_day(day, td_close, pg_close, tol):
    """單日比對。td_close／pg_close：{代號: 收盤}（td 只含 full_set）。
    回 (對到數, 差超門檻 [(代號, 差%)], Mongo 缺這天 [代號], Polygon 查無 [代號])。"""
    diff, miss_td, miss_pg, n = [], [], [], 0
    for t, c in sorted(td_close.items()):
        if c is None:
            if t in pg_close:
                miss_td.append(t)
            continue
        p = pg_close.get(t)
        if p is None or p == 0:
            miss_pg.append(t); continue
        n += 1
        d = abs(c - p) / p
        if d > tol:
            diff.append((t, round(d * 100, 2)))
    return n, diff, miss_td, miss_pg


def _show(xs):
    return "、".join(xs[:SHOW]) + ("…" if len(xs) > SHOW else "")


def run_crosscheck(tol, fetch=None, today=None, log=print):
    """2026-11-28 改：原「Yahoo d.csv vs TD」因 d.csv 自 2026-10-18 凍結（撤銷復權序列）不再可比，
    改成「TD 日線（Mongo D）vs Polygon 全市場單日」最近 CHECK_DAYS 個交易日（一天一次呼叫）。
    差 > tol、Mongo 缺了 Polygon 有的交易日 → 告警；Polygon 查無的代號只計數（多半是合成籃／寫法不同）。"""
    warns = []
    fetch = fetch or PG.grouped_daily_close
    today = today or datetime.datetime.now(ET).date()
    cfg = M.find_one("StockData", "Configs", {"type": "ticker_lists"}) or {}
    full_set = sorted({str(t).upper() for t in
                       (cfg.get("full_set") or (cfg.get("lists", {}) or {}).get("full_set") or [])})
    days, pg = [], {}
    for d in recent_weekdays(today, MAX_LOOKBACK):
        got = fetch(d)
        if got is None:
            warns.append("[crosscheck] ⚠️ Polygon %s 查詢失敗，無法核對" % d)
            return warns
        if got:                       # 空＝休市
            days.append(d); pg[d] = got
        if len(days) >= CHECK_DAYS:
            break
    log("[crosscheck] TD(Mongo D) vs Polygon 全市場單日｜%d 支｜交易日 %s（tol=%.3f%%）"
        % (len(full_set), "、".join(sorted(days)), tol * 100))
    td = {d: {} for d in days}
    for t in full_set:
        doc = M.find_one("StockData", "Bars", {"ticker": t, "period": "D"}, {"bars": 1}) or {}
        by = {}
        for b in doc.get("bars") or []:
            k = str(b.get("t", ""))[:10]
            if k in td:
                try:
                    by[k] = float(b.get("c"))
                except Exception:
                    pass
        for d in days:
            td[d][t] = by.get(d)
    tot_n = 0; diffs = []; miss_td = []; miss_pg = set()
    for d in sorted(days):
        n, df, mt, mp = compare_day(d, td[d], pg[d], tol)
        tot_n += n
        diffs += ["%s@%s 差 %.2f%%" % (t, d, x) for t, x in df]
        miss_td += ["%s@%s" % (t, d) for t in mt]
        miss_pg |= set(mp)
    if diffs:
        warns.append("[crosscheck] ⚠️ TD 與 Polygon 收盤差 >%.1f%%：%d 筆（%s）" % (tol * 100, len(diffs), _show(diffs)))
    if miss_td:
        warns.append("[crosscheck] ⚠️ Mongo D 缺 Polygon 有成交的交易日：%d 筆（%s）" % (len(miss_td), _show(miss_td)))
    log("[crosscheck] 比對 %d 筆｜差超門檻 %d｜Mongo 缺日 %d｜Polygon 查無 %d 支（%s）"
        % (tot_n, len(diffs), len(miss_td), len(miss_pg), _show(sorted(miss_pg))))
    return warns


def main():
    tol = 0.01
    if "--tol" in sys.argv:
        tol = float(sys.argv[sys.argv.index("--tol") + 1])
    # 原 _load_env()：本機備援鑰匙檔（GitHub 上不存在＝空）——2026-10-16 起只在門內讀，這裡只問「有沒有」
    uri_ok = bool(keys.has_raw("MONGO_URI") or keys.local_env_has("MONGO_URI"))
    repo = keys.env_strip("HF_REPO_ID") or keys.local_env_repo_id() or HF_REPO_DEFAULT
    ds = HealthDataset(repo)
    if not ds.ready() or not uri_ok:
        print("缺 HF_TOKEN 或 MONGO_URI"); sys.exit(2)

    have_paths = ds.list_paths()
    M.configure(local_fallback=True, serverSelectionTimeoutMS=20000)   # 原 MongoClient(uri, 20000)；uri＝環境變數或本機備援檔
    M.ping()

    warns = []
    warns += run_audit(ds, have_paths)
    root_idx = ds.dl_json("DATA_MAP.json") or {}
    tb_path = (root_idx.get("products") or {}).get("ticker_bars")
    frozen = frozen_periods(ds.dl_json(tb_path)) if tb_path else {}
    if frozen:
        print("[audit] 凍結的 period：%s" % "、".join("%s（自 %s）" % kv for kv in sorted(frozen.items())))
    if PG.has_key():
        warns += run_crosscheck(tol)
    else:
        warns.append("[crosscheck] ⚠️ 缺 POLYGON_KEY，TD 日線無法核對")
    M.close_all()

    print("\n" + "=" * 60)
    if warns:
        print("HEALTH CHECK: %d 告警" % len(warns))
        for w in warns:
            print("  " + w)
        sys.exit(1)
    print("HEALTH CHECK: ✅ 無告警")
    sys.exit(0)


if __name__ == "__main__":
    main()
