# -*- coding: utf-8 -*-
"""
daily_cert.py — 每日上傳認證（2026-12-06，本地 ADR-086；Jun「照範圍做並 push」：先用 12-04 樣本試跑一次）

登記：MongoDB_Standard_v3「2026-12-06 新增登記（每日上傳與整夜認證）」；回覆 Shared `回覆_每日上傳與認證_給本地端_20261206.md`。
這一版＝**試跑版**：手動觸發，或排程（Jun 12-06「12-07 可以真實跑」：週二～週六美東 00:37＋保底 03:07，不給日期＝美東昨天）；結果寫 `_daily_result/_trial/<日>/`（不寫正式路徑）；不寫 Mongo；
接力鏈、cron-job.org、晚段 /prev 都還沒接。

流程（一個交易日）：
  1. 讀 `_daily_upload/<日>/`，核 manifest sha256。
  2. 自身一致性：15 分高低超出日線（>0.1%）、量比（15 分合計／日線量；15 分不足 26 根不比量）→ 可疑分數。
  3. 和前一天比：讀前一交易日的交表比重疊日（沒有就跳過）。
  4. Polygon 全市場日線（1 次請求）比全部代號；存 `_daily_ref/polygon_grouped/<日>.parquet`（內部參考，不交付）。
  5. 深查：疑點排序（清單內 → 價格問題〔日線不符／高低超出〕→ 量異常 → 成交額大到小），逐支抓 Polygon 15 分，
     做到時間上限為止；Polygon 與本地不符者用 TD 當第三家（上限 CERT_TD_CAP，先保留 TD_SAMPLE 給抽查）。
  6. 抽查：隨機 TD_SAMPLE 支已認證者用 TD 核 15 分，估規則錯誤率（只記統計）。
  7. 寫結果：result.parquet（代號×日×層；修正列帶 timestamp）、queue.parquet（查證中）、manifest.json。
規則（Jun 12-06）：修正值兩家以上一致才給，basis 寫來源；只有 Polygon 一家只給判定。量只做判定、不做修正（試跑版）。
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
UP, RES, REF = "_daily_upload", "_daily_result", "_daily_ref/polygon_grouped"
CERT_TD_CAP = 300            # 每日 TD 上限（試跑後定案）
TD_SAMPLE = 50               # 每晚抽查支數
HL_TOL = 0.001               # 15 分超出日線高低容差
PX_REL, PX_ABS = 0.001, 0.005  # 價格一致：相對 0.1% 或絕對 0.005 美元，取大
VOL_TOL = 0.05               # 日線量一致：±5%
VR_LO, VR_HI = 0.75, 1.0     # 量比正常帶（Yahoo 15 分常少收盤競價量）；帶外按距離算分
BAR_AGREE = 0.9              # 15 分逐根一致比例門檻
FULL_BARS = 26
MIN_GROUPED = 5000           # Polygon 全市場日線少於此筆數＝尚未就緒（全市場約 12,000）→ 不寫，留給下一次排程
LAYERS = ("1d", "15min", "1hour")


def now_iso():
    return dt.datetime.now(ET).isoformat(timespec="seconds")


# ══ 純函數（離線可測）═══════════════════════════════════════════════

def px_eq(a, b):
    try:
        a, b = float(a), float(b)
    except (TypeError, ValueError):
        return False
    return abs(a - b) <= max(PX_REL * abs(b), PX_ABS)


def bar_eq(x, y):
    return all(px_eq(x[k], y[k]) for k in ("open", "high", "low", "close"))


def daily_eq(y, p):
    """本地日線 y 與參考 p（dict：open/high/low/close/volume）是否一致。"""
    if not bar_eq(y, p):
        return False
    yv, pv = float(y.get("volume") or 0), float(p.get("volume") or 0)
    if pv <= 0 and yv <= 0:
        return True
    return pv > 0 and abs(yv / pv - 1) <= VOL_TOL


def hhmm(ts):
    """timestamp（帶或不帶時區）→ 美東 'HH:MM'。"""
    if getattr(ts, "tzinfo", None) is not None:
        ts = ts.astimezone(ET)
    return "%02d:%02d" % (ts.hour, ts.minute)


def et_day(ts):
    """timestamp（帶時區→轉美東；不帶時區＝視為美東）→ 'YYYY-MM-DD'。"""
    if getattr(ts, "tzinfo", None) is not None:
        ts = ts.astimezone(ET)
    return "%04d-%02d-%02d" % (ts.year, ts.month, ts.day)


def h1_mismatch(h1_bars, m15_bars):
    """本地 h1（Yahoo 60 分）對 15 分合成小時線：兩邊都有的小時逐一比四價（量不比）。回 (比了幾小時, 不符幾小時)。"""
    syn = to_hours(m15_bars)
    n = bad = 0
    for k, b in h1_bars.items():
        o = syn.get(k)
        if o is None:
            continue
        n += 1
        if not all(px_eq(b.get(q), o.get(q)) for q in ("open", "high", "low", "close")):
            bad += 1
    return n, bad


def pg_ticker(sym):
    return sym.replace("-", ".")


def self_check(day_row, bars):
    """day_row＝本地日線 dict；bars＝該支 15 分 list[dict]（含 high/low/volume）→ 異常分數 dict。"""
    out = {"n": len(bars), "hl": 0.0, "vol": 0.0, "vr": None}
    if not bars or day_row is None:
        return out
    hi = max(float(b["high"]) for b in bars)
    lo = min(float(b["low"]) for b in bars)
    H, L = float(day_row["high"]), float(day_row["low"])
    sev = max(hi / H - 1 if H > 0 else 0, 1 - lo / L if L > 0 else 0)
    out["hl"] = sev if sev > HL_TOL else 0.0
    dv = float(day_row.get("volume") or 0)
    if len(bars) >= FULL_BARS and dv > 0:
        vr = sum(float(b["volume"] or 0) for b in bars) / dv
        out["vr"] = vr
        out["vol"] = max(0.0, vr - VR_HI, VR_LO - vr)
    return out


def rank_key(s):
    """s＝疑點 dict：in_list、daily_bad、hl、vol、dollar → 排序鍵（小的先查）。"""
    price_issue = s["daily_bad"] or s["hl"] > 0
    return (0 if s["in_list"] else 1, 0 if price_issue else 1, -(s["hl"] + (1 if s["daily_bad"] else 0)),
            -s["vol"], -s["dollar"])


def regular_bars(rows, day):
    """Polygon aggs results（t＝毫秒 UTC 起點）→ {HH:MM: bar}，只留美東 09:30～15:45 起點、當天。"""
    out = {}
    for r in rows or []:
        try:
            t = dt.datetime.fromtimestamp(r["t"] / 1000, tz=ET)
        except (KeyError, TypeError, ValueError):
            continue
        if t.date().isoformat() != day:
            continue
        k = "%02d:%02d" % (t.hour, t.minute)
        if "09:30" <= k <= "15:45":
            out[k] = {"open": r.get("o"), "high": r.get("h"), "low": r.get("l"), "close": r.get("c"),
                      "volume": r.get("v")}
    return out


def td_bars(values, day):
    """TD values（datetime 'YYYY-MM-DD HH:MM:SS' 美東）→ {HH:MM: bar}。"""
    out = {}
    for v in values or []:
        s = str(v.get("datetime") or "")
        if s[:10] != day or len(s) < 16:
            continue
        out[s[11:16]] = {k: v.get(k) for k in ("open", "high", "low", "close", "volume")}
    return out


def compare_bars(mine, other):
    """→ (共同根數, 一致根數, 不一致的 HH:MM list)。"""
    common = sorted(set(mine) & set(other))
    bad = [k for k in common if not bar_eq(mine[k], other[k])]
    return len(common), len(common) - len(bad), bad


def hour_key(k):
    """15 分起點 HH:MM → 1 小時格起點（09:30 網格）。"""
    h, m = int(k[:2]), int(k[3:])
    mins = h * 60 + m - 570
    s = 570 + (mins // 60) * 60
    return "%02d:%02d" % (s // 60, s % 60)


def to_hours(bars):
    """{HH:MM: bar} → {1 小時格: bar}。"""
    g = {}
    for k in sorted(bars):
        hk = hour_key(k)
        b = bars[k]
        if hk not in g:
            g[hk] = dict(b)
            g[hk]["volume"] = float(b.get("volume") or 0)
        else:
            x = g[hk]
            x["high"] = max(float(x["high"]), float(b["high"]))
            x["low"] = min(float(x["low"]), float(b["low"]))
            x["close"] = b["close"]
            x["volume"] = float(x["volume"]) + float(b.get("volume") or 0)
    return g


def judge_daily(y, pg, td):
    """日線三方判定 → (status, basis, 修正值或 None)。pg／td 可為 None（沒有）。"""
    if pg is not None and daily_eq(y, pg):
        return "certified", "yahoo+polygon", None
    if td is not None:
        if daily_eq(y, td):
            return "certified", "yahoo+td", None
        if pg is not None and daily_eq(pg, td):
            return "corrected", "polygon+td", {k: pg[k] for k in ("open", "high", "low", "close", "volume")}
        if pg is None:
            return "investigating", "yahoo≠td（Polygon 無此代號）", None
        return "unresolved", "yahoo≠polygon≠td", None
    return "investigating", "yahoo≠polygon" if pg is not None else "no_second_source", None


def judge_intraday(mine, pgb, tdb):
    """15 分判定 → (status, basis, {HH:MM: 修正 bar})。只修價格；量照本地。"""
    n, ok, bad = compare_bars(mine, pgb)
    if n == 0:
        return "investigating", "no_polygon_intraday", {}
    if not bad:
        return "certified", "yahoo+polygon", {}
    if ok / n >= BAR_AGREE and tdb is None:
        return "certified", "yahoo+polygon(%d/%d)" % (ok, n), {}
    if tdb is None:
        return "investigating", "yahoo≠polygon(%d/%d)" % (ok, n), {}
    fixes, unresolved = {}, 0
    for k in bad:
        t = tdb.get(k)
        if t is None:
            unresolved += 1
        elif bar_eq(mine[k], t):
            continue
        elif bar_eq(pgb[k], t):
            fixes[k] = dict(pgb[k], volume=mine[k].get("volume"))
        else:
            unresolved += 1
    if unresolved:
        return "unresolved", "yahoo/polygon/td 不一致 %d 根" % unresolved, fixes
    if fixes:
        return "corrected", "polygon+td", fixes
    return "certified", "yahoo+td", {}


# ══ 執行 ════════════════════════════════════════════════════════════

def read_parquet(hf, path):
    import pandas as pd
    b = hf.read_bytes(path)
    return None if b is None else pd.read_parquet(io.BytesIO(b))


def to_parquet(df):
    b = io.BytesIO()
    df.to_parquet(b, index=False)
    return b.getvalue()


def load_upload(hf, day, log):
    txt = hf.read("%s/%s/manifest.json" % (UP, day))
    if not txt:
        return None
    man = json.loads(txt)
    out = {}
    for name in ("daily.parquet", "m15.parquet", "h1.parquet"):
        b = hf.read_bytes("%s/%s/%s" % (UP, day, name))
        want = ((man.get("files") or {}).get(name) or {}).get("sha256")
        if b is None or (want and hashlib.sha256(b).hexdigest() != want):
            log("[每日認證] ❌ %s 缺檔或 sha256 不符" % name)
            return None
        import pandas as pd
        out[name.split(".")[0]] = pd.read_parquet(io.BytesIO(b))
    return out


def prev_day_of(hf, day):
    """dataset 上早於 day 的最近一個交表日期；沒有回 None。"""
    ds = sorted({p.split("/")[1] for p in hf.list_files() if p.startswith(UP + "/") and p.count("/") >= 2})
    ds = [d for d in ds if d < day]
    return ds[-1] if ds else None


def td_call(td, tally, kind, st, symbol, interval, day):
    """2026-12-08 Jun「同意」：TD 每次回什麼都記次數（tally[kind][狀態]）；一回 quota_day，本次執行之後都不再打 TD。
    狀態：ok／ok_empty／quota_day／plan_restricted／not_found／error／skipped_quota。只記次數，不含代號與價格。"""
    box = tally.setdefault(kind, {})
    if tally.get("_stop"):
        box["skipped_quota"] = box.get("skipped_quota", 0) + 1
        return "skipped_quota", None
    ok_, vals = td.series(symbol, interval, day, day)
    st["td_calls"] += 1
    k = "ok_empty" if ok_ == "ok" and not vals else ok_
    box[k] = box.get(k, 0) + 1
    if ok_ == "quota_day":
        tally["_stop"] = True
    return ok_, vals


def run(day, hf, pg, td, in_list, log, deadline, rnd):
    import pandas as pd
    up = load_upload(hf, day, log)
    if up is None:
        return None
    d, m = up["daily"], up["m15"]
    d = d[d["date"].astype(str).str[:10] == day]
    days = {r["symbol"]: r for r in d.to_dict("records")}
    # 2026-12-06 Jun「同意 push」A：本地正式交表含兩天（前一交易日重抓版＋當天），15 分先按美東日期篩出當天
    m = m.copy()
    ts = list(pd.to_datetime(m["timestamp"]))
    m = m[[et_day(t) == day for t in ts]].copy()
    m["k"] = [hhmm(t) for t in pd.to_datetime(m["timestamp"])]
    bars = {}
    for r in m.to_dict("records"):
        bars.setdefault(r["symbol"], {})[r["k"]] = r
    syms = sorted(set(days) | set(bars))
    asset = {r["symbol"]: r.get("asset") for r in up["daily"].to_dict("records")}
    log("[每日認證] %s：日線 %d 支、15 分 %d 支" % (day, len(days), len(bars)))

    # 2. 自身一致性
    sc = {s: self_check(days.get(s), list(bars.get(s, {}).values())) for s in syms}
    # 3. 和前一天比（重疊日）
    overlap_bad = set()
    pday = prev_day_of(hf, day)
    if pday:
        prev = load_upload(hf, pday, log)
        if prev is not None:
            pdm = {(r["symbol"], str(r["date"])[:10]): r for r in prev["daily"].to_dict("records")}
            for r in up["daily"].to_dict("records"):
                o = pdm.get((r["symbol"], str(r["date"])[:10]))
                if o is not None and not daily_eq(r, o):
                    overlap_bad.add(r["symbol"])
    log("[每日認證] 前一天比對：%s；重疊日不符 %d 支" % (pday or "沒有前一天", len(overlap_bad)))

    # 4. Polygon 全市場日線
    g = pg.grouped_raw(day)
    pgd = {}
    for r in ((g or {}).get("results") or []):
        if r.get("T"):
            pgd[r["T"]] = {"open": r.get("o"), "high": r.get("h"), "low": r.get("l"), "close": r.get("c"),
                           "volume": r.get("v")}
    log("[每日認證] Polygon 全市場日線：%s" % (("%d 筆" % len(pgd)) if g is not None else "取不到"))
    if len(pgd) < MIN_GROUPED:
        # 取不到或筆數太少：不當「Polygon 無此代號」處理，整天不寫，留給下一次排程（Jun 12-06 範圍第 5 條）
        log("[每日認證] ⏳ Polygon 全市場日線尚未就緒（少於 %d 筆）：本次不寫結果" % MIN_GROUPED)
        return {"not_ready": True}
    ref = pd.DataFrame([dict(polygon_ticker=k, date=day, **v) for k, v in pgd.items()])
    hf.add("%s/%s.parquet" % (REF, day), to_parquet(ref))

    res, susp = {}, []
    for s in syms:
        y = days.get(s)
        p = pgd.get(pg_ticker(s))
        dok = y is not None and p is not None and daily_eq(y, p)
        c = sc[s]
        clean = c["hl"] == 0 and c["vol"] == 0 and s not in overlap_bad
        if y is not None and dok and clean:
            for L in LAYERS:
                if L == "1d" or s in bars:
                    res[(s, L)] = dict(status="certified", basis="yahoo+polygon" if L == "1d" else
                                       "yahoo_self+polygon_daily", check="daily_vs_polygon")
            continue
        dollar = float(y["close"]) * float(y.get("volume") or 0) if y is not None else 0.0
        susp.append(dict(symbol=s, in_list=s in in_list, daily_bad=(y is not None and not dok), hl=c["hl"],
                         vol=c["vol"], dollar=dollar, no_pg=p is None, overlap=s in overlap_bad,
                         check="self" if (c["hl"] or c["vol"]) else ("overlap" if s in overlap_bad
                                                                    else "daily_vs_polygon")))
    susp.sort(key=rank_key)
    log("[每日認證] 直接認證 %d 支；疑點 %d 支（清單內 %d、日線不符 %d、高低超出 %d、量異常 %d、Polygon 無此代號 %d）" % (
        len({k[0] for k in res}), len(susp), sum(x["in_list"] for x in susp), sum(x["daily_bad"] for x in susp),
        sum(x["hl"] > 0 for x in susp), sum(x["vol"] > 0 for x in susp), sum(x["no_pg"] for x in susp)))

    # 5. 深查
    td_left = CERT_TD_CAP - TD_SAMPLE if td is not None else 0
    st = {"pg_calls": 1 if g is not None else 0, "td_calls": 0, "deep_done": 0}
    tally = {"deep": {}, "sample": {}}
    fixes_rows, queue = [], []
    for rank, x in enumerate(susp, 1):
        s = x["symbol"]
        if time.monotonic() > deadline:
            for L in LAYERS:
                if L == "1d" or s in bars:
                    res[(s, L)] = dict(status="investigating", basis="未查到（時間上限）", check=x["check"], rank=rank)
            queue.append(dict(symbol=s, date=day, rank=rank, reason=x["check"], first_seen=day, attempts=0))
            continue
        y = days.get(s)
        tk = pg_ticker(s)
        j = pg.aggs_raw(tk, 15, "minute", day, day)
        st["pg_calls"] += 1
        pgb = regular_bars((j or {}).get("results"), day)
        mine = {k: v for k, v in bars.get(s, {}).items()}
        need_td_d = y is not None and x["daily_bad"]
        need_td_i = bool(mine) and bool(pgb) and bool(compare_bars(mine, pgb)[2])
        tdd = tdi = None
        if td is not None and td_left > 0 and (need_td_d or need_td_i):
            if need_td_d and td_left > 0:
                ok_, vals = td_call(td, tally, "deep", st, s, "1day", day)
                td_left -= 1
                if ok_ == "ok" and vals:
                    v = [z for z in vals if str(z.get("datetime"))[:10] == day]
                    tdd = {k: v[0].get(k) for k in ("open", "high", "low", "close", "volume")} if v else None
            if need_td_i and td_left > 0:
                ok_, vals = td_call(td, tally, "deep", st, s, "15min", day)
                td_left -= 1
                tdi = td_bars(vals, day) if ok_ == "ok" else None
        st["deep_done"] += 1
        if y is not None:
            stt, basis, fix = judge_daily(y, pgd.get(tk), tdd)
            row = dict(status=stt, basis=basis, check=x["check"], rank=rank)
            if fix:
                row.update(fix)
            res[(s, "1d")] = row
        if mine:
            stt, basis, fx = judge_intraday(mine, pgb, tdi)
            res[(s, "15min")] = dict(status=stt, basis=basis, check="intraday_deep", rank=rank)
            res[(s, "1hour")] = dict(status=stt, basis=basis, check="intraday_deep", rank=rank)
            if fx:
                for k, b in sorted(fx.items()):
                    fixes_rows.append(dict(symbol=s, date=day, layer="15min", timestamp="%s %s" % (day, k),
                                           status="corrected", basis="polygon+td", check="intraday_deep",
                                           rank=rank, note="", **{q: b[q] for q in ("open", "high", "low", "close",
                                                                                     "volume")}))
                fixed = dict(mine)
                fixed.update({k: dict(mine[k], **{q: fx[k][q] for q in ("open", "high", "low", "close")})
                              for k in fx})
                hours = to_hours(fixed)
                for hk in sorted({hour_key(k) for k in fx}):
                    b = hours[hk]
                    fixes_rows.append(dict(symbol=s, date=day, layer="1hour", timestamp="%s %s" % (day, hk),
                                           status="corrected", basis="polygon+td（由修正後 15 分合成）",
                                           check="intraday_deep", rank=rank, note="",
                                           **{q: b[q] for q in ("open", "high", "low", "close", "volume")}))
            if stt == "investigating":
                queue.append(dict(symbol=s, date=day, rank=rank, reason="intraday", first_seen=day, attempts=1))

    # 6. 抽查
    sample = {"n": 0, "agree": 0, "disagree": 0, "no_data": 0}
    if td is not None:
        cands = sorted({k[0] for k, v in res.items() if k[1] == "15min" and v["status"] == "certified"
                        and v["basis"] == "yahoo_self+polygon_daily"})
        for s in rnd.sample(cands, min(TD_SAMPLE, len(cands))):
            ok_, vals = td_call(td, tally, "sample", st, s, "15min", day)
            sample["n"] += 1
            tb = td_bars(vals, day) if ok_ == "ok" else {}
            n, ok, _ = compare_bars(bars[s], tb)
            if n == 0:
                sample["no_data"] += 1
            elif ok / n >= BAR_AGREE:
                sample["agree"] += 1
            else:
                sample["disagree"] += 1
    log("[每日認證] 深查 %d 支；Polygon %d 次、TD %d 次；抽查 %s" % (
        st["deep_done"], st["pg_calls"], st["td_calls"], json.dumps(sample, ensure_ascii=False)))
    td_status = {k: tally[k] for k in ("deep", "sample")}
    log("[每日認證] TD 回應：深查 %s；抽查 %s%s" % (
        json.dumps(td_status["deep"], ensure_ascii=False), json.dumps(td_status["sample"], ensure_ascii=False),
        "（當日額度用盡，之後未再打 TD）" if tally.get("_stop") else ""))

    # 7. B：本地 h1（Yahoo 原生 60 分，不是 15 分合成）對 15 分合成小時線；已認證但不符 → 1 小時層改查證中
    h1 = up.get("h1")
    h1b = {}
    if h1 is not None and len(h1):
        h1 = h1.copy()
        hts = list(pd.to_datetime(h1["timestamp"]))
        h1["k"] = [hhmm(t) for t in hts]
        h1 = h1[[et_day(t) == day for t in hts]]
        for r in h1.to_dict("records"):
            h1b.setdefault(r["symbol"], {})[hour_key(r["k"])] = r
    st["h1_checked"] = st["h1_mismatch"] = 0
    for (s, L), v in list(res.items()):
        if L != "1hour" or v["status"] != "certified" or s not in h1b or s not in bars:
            continue
        n, bad = h1_mismatch(h1b[s], bars[s])
        if n:
            st["h1_checked"] += 1
        if bad:
            st["h1_mismatch"] += 1
            res[(s, L)] = dict(v, status="investigating", basis="本地 h1 與 15 分合成不符（%d/%d 小時）" % (bad, n),
                               check="h1_vs_15m")
    log("[每日認證] h1 核對 %d 支；與 15 分合成不符 %d 支（1 小時層改查證中）" % (st["h1_checked"], st["h1_mismatch"]))

    rows = []
    for (s, L), v in sorted(res.items()):
        rows.append(dict(symbol=s, date=day, layer=L, timestamp="", status=v["status"], basis=v["basis"],
                         check=v.get("check", ""), rank=v.get("rank"), note=v.get("note", ""),
                         open=v.get("open"), high=v.get("high"), low=v.get("low"), close=v.get("close"),
                         volume=v.get("volume")))
    rows += fixes_rows
    cols = ["symbol", "date", "layer", "timestamp", "status", "basis", "check", "rank", "note",
            "open", "high", "low", "close", "volume"]
    df = pd.DataFrame(rows, columns=cols)
    qdf = pd.DataFrame(queue, columns=["symbol", "date", "rank", "reason", "first_seen", "attempts"])
    cnt = {}
    for r in rows:
        if not r["timestamp"]:
            cnt.setdefault(r["layer"], {}).setdefault(r["status"], 0)
            cnt[r["layer"]][r["status"]] += 1
    return dict(result=df, queue=qdf, counts=cnt, stats=st, sample=sample, td_status=td_status, suspects=len(susp),
                corrected_bars=len(fixes_rows), in_list_suspects=sum(x["in_list"] for x in susp))


def et_yesterday(now=None):
    """美東「昨天」（排程不給日期時用；週一凌晨不會跑，週二～週六凌晨＝前一個平日）。"""
    now = now or dt.datetime.now(ET)
    return (now.astimezone(ET).date() - dt.timedelta(days=1)).isoformat()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="", help="交易日 YYYY-MM-DD；不給＝美東昨天（排程）")
    ap.add_argument("--deep-min", type=int, default=120, help="深查時間上限（分鐘）")
    ap.add_argument("--trial", type=int, default=1, help="1＝寫 _daily_result/_trial/（本版只支援 1）")
    ap.add_argument("--dry-run", action="store_true", help="只讀交表、算疑點，不打外部、不寫")
    a = ap.parse_args()
    a.date = a.date or et_yesterday()
    dt.date.fromisoformat(a.date)
    log0 = print
    log0("[每日認證] 交易日 %s" % a.date)
    if a.trial != 1:
        print("[每日認證] 本版只支援試跑（--trial 1）")
        return 1
    log = print
    from courier import keys
    from courier import mongo
    from courier.dataset import RawHF
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    hf = RawHF(write=not a.dry_run, repo=repo, written_by="BC daily_cert（試跑）")
    mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
    cfg = list(mongo.find("StockData", "Configs", {"type": "ticker_lists"}, {"full_set": 1}))
    mongo.close_all()
    in_list = set((cfg[0].get("full_set") if cfg else None) or [])
    log("[每日認證] 清單 %d 支" % len(in_list))
    base = "%s/_trial/%s" % (RES, a.date)
    if not hf.read("%s/%s/manifest.json" % (UP, a.date)):
        log("[每日認證] not_yet：本地尚未交表，本次不做（保底排程會再看）")
        return 0
    if not a.dry_run and hf.read(base + "/manifest.json"):
        log("[每日認證] 當天已有結果，不重跑")
        return 0
    if a.dry_run:
        up = load_upload(hf, a.date, log)
        log("[每日認證] 試跑：交表%s（不打外部、不寫）" % ("可讀" if up is not None else "讀不到"))
        return 0 if up is not None else 1
    from courier.polygon import RawPolygon, has_key
    from courier.twelvedata import RepairTD
    if not has_key():
        log("[每日認證] ❌ 沒有 POLYGON_KEY")
        return 1
    pg = RawPolygon(log)
    td = RepairTD(log, allow_daily=False)
    if not td.ready():
        td = None
        log("[每日認證] ⚠️ 沒有 TWELVE_KEY：不用第三家、不抽查")
    # 2026-12-08：開跑前、結束後各查一次這把 TD 當日（UTC 日）已用多少，看是否被別的工作先用掉（每次查詢計 1）
    td_usage_start = td.usage() if td is not None else None
    log("[每日認證] TD 當日已用（開跑前）：%s" % td_usage_start)
    t0 = time.monotonic()
    out = run(a.date, hf, pg, td, in_list, log, t0 + a.deep_min * 60, random.Random(a.date))
    td_usage_end = td.usage() if td is not None else None
    log("[每日認證] TD 當日已用（結束後）：%s" % td_usage_end)
    if out is None:
        log("[每日認證] ❌ 交表讀不到或 sha256 不符")
        return 1
    if out.get("not_ready"):
        return 0
    rb, qb = to_parquet(out["result"]), to_parquet(out["queue"])
    man = {"date": a.date, "trial": True, "upload": "ok", "processed_at": now_iso(),
           "minutes": round((time.monotonic() - t0) / 60, 1), "counts": out["counts"], "suspects": out["suspects"],
           "in_list_suspects": out["in_list_suspects"], "corrected_bars": out["corrected_bars"],
           "polygon_calls": out["stats"]["pg_calls"], "td_calls": out["stats"]["td_calls"],
           "deep_done": out["stats"]["deep_done"], "td_sample": out["sample"],
           "td_status": out.get("td_status"), "td_usage_start": td_usage_start, "td_usage_end": td_usage_end,
           "h1_checked": out["stats"].get("h1_checked"), "h1_mismatch": out["stats"].get("h1_mismatch"),
           "rules": "修正值兩家以上一致才給（basis 寫來源）；只有 Polygon 一家只給判定；量只判定不修正（試跑版）",
           "files": {"result.parquet": hashlib.sha256(rb).hexdigest(), "queue.parquet": hashlib.sha256(qb).hexdigest()}}
    hf.add(base + "/result.parquet", rb)
    hf.add(base + "/queue.parquet", qb)
    hf.add(base + "/manifest.json", json.dumps(man, ensure_ascii=False, indent=1))
    hf.flush(".", "daily_cert 試跑 %s" % a.date)
    log("[每日認證] ✅ 已寫 %s：%s；修正根數 %d；用時 %.1f 分" % (base, json.dumps(out["counts"], ensure_ascii=False),
                                                       out["corrected_bars"], man["minutes"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
