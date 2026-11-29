# -*- coding: utf-8 -*-
"""
halts_archive.py — Nasdaq Trader 停牌公告每日存檔到 dataset（2026-11-29，Jun「剩下的同意」）

登記：MongoDB_Standard_v3「2026-11-29 停牌公告每日存檔」；指導文件 handoff_subsystem_listing_events.md。
輸出：dataset `_events/halts/v1/<YYYY>/<YYYY-MM-DD>.csv`（公告原樣欄位＋fetched_at）＋`_events/halts/v1/manifest.json`。
      不進 Mongo。
模式：
  daily    ：最近 DAILY_LOOKBACK 個交易日裡，沒存過或還沒定稿的逐日補抓（GitHub 晚跑、漏跑都靠這個補回）。
             當天收盤（16:00 美東）後就先抓一版（未定稿），FINAL_ET（20:00）之後抓的才算定稿。
             2026-11-29 Jun「加入每日盤後鏈」：nightly_chain 最後一步帶 daily；workflow 另留美東清晨一次當保底。
  backfill ：手動給起訖日，補抓區間內沒存過或沒定稿的交易日（舊到新）。
定稿：在該日 FINAL_ET（20:00 美東）之後抓的＝final；之前抓的下次會再抓一次覆蓋。
限速：每次查詢間隔 ≥61 秒（條款要求不超過每分鐘一次，courier/nasdaq 強制）。
用法：python halts_archive.py [--mode daily|backfill] [--start YYYY-MM-DD --end YYYY-MM-DD]
                              [--max-days N] [--budget-min M] [--dry-run]
Python 3.9 相容。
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

from courier import keys
from courier import mongo as M
from courier import nasdaq as NQ

ET = ZoneInfo("America/New_York")
PREFIX = "_events/halts/v1"
MANIFEST = PREFIX + "/manifest.json"
DAILY_LOOKBACK = 10
FINAL_ET = (20, 0)       # 盤後停牌（例 16:50 T1）也收到才算定稿
PARTIAL_ET = (16, 0)     # 收盤後就先抓當天一版（夜間鏈），未定稿，隔天早上再覆蓋
FLUSH_EVERY = 20
COLS = [k for k, _ in NQ.FIELDS] + ["fetched_at"]
WRITTEN_BY = "halts_archive.py"
MAP_DESCRIPTOR = {
    "root": PREFIX,
    "path_template": PREFIX + "/{yyyy}/{date}.csv",
    "source": "Nasdaq Trader Trade Halt RSS（feed=tradehalts&haltdate=MMDDYYYY），原樣欄位",
    "cols": COLS,
    "write_mode": "每日一檔；未定稿的會被覆蓋；manifest.json 記 rows／sha256／fetched_at／final",
    "final_rule": "該日 20:00 ET 之後抓的＝final；16:00 後先抓的未定稿版會被覆蓋",
    "terms": "免費、不得改寫或曲解、查詢 ≤ 每分鐘一次（Trade Halt RSS Feed Terms and Conditions）",
    "expected_writers": ["halts_archive.py(BC，halts_archive.yml)"],
    "expected_readers": ["本地端（停牌／復牌事件、接續狀態）", "數據中心 ADR-081 第二步"],
}


def load_holidays():
    doc = M.find_one("StockData", "Configs", {"type": "market_calendar"}) or {}
    return set(str(h)[:10] for h in (doc.get("holidays") or []))


def is_trading_day(d, holidays):
    return d.weekday() < 5 and d.isoformat() not in holidays


def trading_days(start, end, holidays):
    out, d = [], start
    while d <= end:
        if is_trading_day(d, holidays):
            out.append(d.isoformat())
        d += dt.timedelta(days=1)
    return out


def is_final(day, fetched_at):
    """fetched_at（ISO，帶時區）是否在 day 的 FINAL_ET 之後。"""
    try:
        f = dt.datetime.fromisoformat(fetched_at).astimezone(ET)
    except (TypeError, ValueError):
        return False
    cut = dt.datetime.combine(dt.date.fromisoformat(day), dt.time(*FINAL_ET), tzinfo=ET)
    return f >= cut


def plan_dates(mode, now, manifest, holidays, start=None, end=None):
    """要抓的日期（舊到新）。now＝美東 aware datetime；manifest＝{date: {...final}}。"""
    today = now.date()
    cut_today = now >= dt.datetime.combine(today, dt.time(*PARTIAL_ET), tzinfo=ET)
    if mode == "daily":
        days, d = [], today
        while len(days) < DAILY_LOOKBACK:
            if is_trading_day(d, holidays) and (d < today or cut_today):
                days.append(d.isoformat())
            d -= dt.timedelta(days=1)
        days.reverse()
    else:
        last = min(end, today if cut_today else today - dt.timedelta(days=1))
        days = trading_days(start, last, holidays)
    return [d for d in days if not (manifest.get(d) or {}).get("final")]


def to_csv(rows, fetched_at):
    b = io.StringIO()
    w = csv.DictWriter(b, fieldnames=COLS, extrasaction="ignore", lineterminator="\n")
    w.writeheader()
    for r in rows:
        w.writerow(dict({c: r.get(c, "") for c in COLS}, fetched_at=fetched_at))
    return b.getvalue()


def halt_date_iso(s):
    """'11/20/2026' → '2026-11-20'；格式不對回空。"""
    try:
        return dt.datetime.strptime(s.strip()[:10], "%m/%d/%Y").date().isoformat()
    except ValueError:
        return ""


def run(hf, now_fn, fetch, holidays, mode, start=None, end=None, max_days=None, budget_s=None, log=print,
        flush=None):
    """回 summary dict。hf：RawHF 介面（read／add）；flush(note)：寫出一批；fetch(day)→(碼, rows|None)。"""
    t0 = time.monotonic()
    raw = hf.read(MANIFEST)
    manifest = json.loads(raw) if raw else {}
    todo = plan_dates(mode, now_fn(), manifest, holidays, start, end)
    if max_days:
        todo = todo[:max_days]
    log("[halts] 模式 %s｜待抓 %d 天%s" % (mode, len(todo), ("（%s～%s）" % (todo[0], todo[-1])) if todo else ""))
    done, failed, off_date, pending = [], [], 0, 0
    for day in todo:
        if budget_s and time.monotonic() - t0 > budget_s:
            log("[halts] ⏱️ 到時間上限，剩 %d 天下次再抓" % (len(todo) - len(done) - len(failed)))
            break
        code, rows = fetch(day)
        if rows is None:
            failed.append(day)
            log("[halts] ⚠️ %s 讀取失敗（HTTP %s）" % (day, code))
            continue
        fetched_at = now_fn().isoformat(timespec="seconds")
        bad = sum(1 for r in rows if halt_date_iso(r.get("halt_date", "")) != day)
        off_date += bad
        text = to_csv(rows, fetched_at)
        hf.add("%s/%s/%s.csv" % (PREFIX, day[:4], day), text)
        manifest[day] = {"rows": len(rows), "sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
                         "fetched_at": fetched_at, "final": is_final(day, fetched_at), "off_date_rows": bad}
        done.append(day)
        pending += 1
        log("[halts] %s：%d 筆%s%s" % (day, len(rows), "" if manifest[day]["final"] else "（未定稿）",
                                      "｜⚠️ 停牌日不符 %d 筆" % bad if bad else ""))
        if flush and pending >= FLUSH_EVERY:
            hf.add(MANIFEST, json.dumps(dict(sorted(manifest.items())), ensure_ascii=False, indent=1))
            flush("halts %s～%s" % (done[-pending], done[-1]))
            pending = 0
    if flush and pending:
        hf.add(MANIFEST, json.dumps(dict(sorted(manifest.items())), ensure_ascii=False, indent=1))
        flush("halts %s～%s" % (done[-pending], done[-1]))
    return {"todo": len(todo), "done": done, "failed": failed, "off_date_rows": off_date,
            "left": len(todo) - len(done) - len(failed)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=("daily", "backfill"), default="daily")
    ap.add_argument("--start", default="")
    ap.add_argument("--end", default="")
    ap.add_argument("--max-days", type=int, default=0)
    ap.add_argument("--budget-min", type=int, default=330)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    start = end = None
    if a.mode == "backfill":
        try:
            start, end = dt.date.fromisoformat(a.start), dt.date.fromisoformat(a.end)
        except ValueError:
            sys.exit("backfill 要給 --start、--end（YYYY-MM-DD）")
        if start > end:
            sys.exit("--start 晚於 --end")
    from courier.dataset import RawHF, update_data_map
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    M.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
    holidays = load_holidays()
    if not holidays:
        print("[halts] ⚠️ 讀不到 Mongo 交易日曆，只排週末")
    hf = RawHF(write=not a.dry_run, repo=repo, written_by="BC halts_archive")
    out_dir = "halts_dry_run"
    s = run(hf, lambda: dt.datetime.now(ET), NQ.fetch_halts, holidays, a.mode, start, end,
            a.max_days or None, a.budget_min * 60, flush=lambda note: hf.flush(out_dir, note))
    if s["done"] and not a.dry_run:
        update_data_map(repo, "halts", MAP_DESCRIPTOR, WRITTEN_BY,
                        note="%s：%d 天（%s～%s）" % (a.mode, len(s["done"]), s["done"][0], s["done"][-1]))
    M.close_all()
    print("[halts] 完成：存 %d 天｜失敗 %d 天%s｜剩 %d 天｜停牌日不符 %d 筆"
          % (len(s["done"]), len(s["failed"]), (" " + "、".join(s["failed"])) if s["failed"] else "",
             s["left"], s["off_date_rows"]))
    sys.exit(1 if s["failed"] else 0)


if __name__ == "__main__":
    main()
