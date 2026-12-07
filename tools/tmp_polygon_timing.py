# -*- coding: utf-8 -*-
"""
tools/tmp_polygon_timing.py — 臨時查證（2026-12-06，Jun「照範圍做」；每日認證 G1）：Polygon 免費版「當天日線」幾點能取到

登記：MongoDB_Standard_v3「2026-12-06 新增登記（每日上傳與整夜認證）」末條。用完連同 workflow 刪除。
模式：
  quick  — 試一次：最近交易日（--day）的全市場日線、/prev（SPY）回的是哪一天
  watch  — 從現在每 --every 分鐘試一次，直到美東 --until（例 02:07，跨午夜算隔天）或 5.7 小時
只記：時間、HTTP 是否成功、筆數、/prev 那根 K 線的日期。不印代號清單、不印價格。只讀，不寫任何地方。
讓路：同倉庫有用 Polygon 的工作在跑就跳過這一輪（Polygon 一把鑰匙每分鐘 5 次共用；DC 也用同一把）。Python 3.9 相容。
"""
import argparse
import datetime as dt
import sys
import time
from zoneinfo import ZoneInfo

sys.path.insert(0, ".")
ET = ZoneInfo("America/New_York")
MAX_S = int(5.7 * 3600)


def et_now():
    return dt.datetime.now(ET)


def until_dt(start, hhmm):
    h, m = (int(x) for x in hhmm.split(":"))
    t = start.replace(hour=h, minute=m, second=0, microsecond=0)
    return t if t > start else t + dt.timedelta(days=1)


def probe(pg, day, log):
    from courier.polygon import PG_BASE
    g = pg.grouped_raw(day)
    gn = len((g or {}).get("results") or []) if g is not None else None
    p = pg._get("%s/v2/aggs/ticker/SPY/prev" % PG_BASE, {"adjusted": "false"})
    pd_ = None
    try:
        r = ((p or {}).get("results") or [None])[0]
        if r and r.get("t") is not None:
            pd_ = dt.datetime.fromtimestamp(r["t"] / 1000, tz=ET).date().isoformat()
    except (TypeError, ValueError, IndexError):
        pd_ = "parse_error"
    log("[Polygon 時間] %s ET｜全市場日線 %s：%s｜/prev 回 %s" % (
        et_now().strftime("%m-%d %H:%M"), day, ("成功 %d 筆" % gn) if gn is not None else "被拒或無回應",
        pd_ or "被拒或無回應"))
    return gn, pd_


def busy():
    from courier import github as GH
    from repair_fetch import PG_GUARD
    return GH.busy_workflow(tuple(PG_GUARD) + ("repair_fetch.yml",))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=("quick", "watch"), default="quick")
    ap.add_argument("--day", required=True, help="要測的交易日 YYYY-MM-DD（美東）")
    ap.add_argument("--every", type=int, default=20, help="watch：每幾分鐘一次")
    ap.add_argument("--until", default="02:07", help="watch：美東幾點停（HH:MM）")
    a = ap.parse_args()
    dt.date.fromisoformat(a.day)
    log = print
    from courier.polygon import RawPolygon, has_key
    if not has_key():
        log("[Polygon 時間] ❌ 沒有 POLYGON_KEY")
        return 1
    pg = RawPolygon(log)
    pg.PG_PAUSE = 15.0
    if a.mode == "quick":
        probe(pg, a.day, log)
        return 0
    t0 = time.monotonic()
    end = until_dt(et_now(), a.until)
    log("[Polygon 時間] watch：測 %s，每 %d 分鐘，到 %s ET 停" % (a.day, a.every, end.strftime("%m-%d %H:%M")))
    first_ok = None
    while et_now() < end and time.monotonic() - t0 < MAX_S:
        b = busy()
        if b:
            log("[Polygon 時間] %s ET｜讓路（有用 Polygon 的工作在跑），本輪跳過" % et_now().strftime("%m-%d %H:%M"))
        else:
            gn, _ = probe(pg, a.day, log)
            if gn and first_ok is None:
                first_ok = et_now().strftime("%m-%d %H:%M")
        time.sleep(a.every * 60)
    log("[Polygon 時間] 結束｜全市場日線第一次成功：%s" % (first_ok or "整段都沒成功"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
