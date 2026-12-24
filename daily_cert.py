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
  ➕ 2026-12-08 P1 認證改造（Jun「照范围做」；指導 handoff_subsystem_data_conventions.md §8；登記 MongoDB_Standard_v3
     「2026-12-08 新增登記之三」）：上面 5 的 TD 第三家與 6 的抽查**已拿掉**（開跑時 TD 額度常已用光；仲裁移補抓站 P2）。
     新增：結果加 category／reason 兩欄（第一類／第二類／收盤口徑／暫定）；收盤口徑（末根 15 分收盤≠日線收盤）只貼標籤，
     清單內用 Mongo D（TD 日線）收盤免費核對，不一致轉第二類；報價快照（yahoo_quote）只認收盤、開高低暫定；
     前一天重抓版的 15 分（清單外晚一天才有）做自洽＋Polygon 全市場日線（讀已存參考檔，不再花調用）；
     待修清單 `_daily_result/_trial/_repair_list/repair_list.parquet`（累積、60 天期限；第一類只收第 0 層近似、第二類不分層；
     前一天重抓版已不再超出的第一類點自動關閉＝yahoo_fixed）。
  ➕ 2026-12-09 P2（Jun「照範圍開工」）：TD 評理在補抓站（repair_arbiter.py）做，結果寫 `_repair_verdict/`；本程式每晚把評理結果
     合併進待修清單（apply_verdicts：close→closed、outcome／td_file／outcome_detail），清單末尾加 td_file、outcome_detail 兩欄。
  7. 寫結果：result.parquet（代號×日×層；被剔除的分時根另列並帶 timestamp）、queue.parquet（查證中）、manifest.json。
規則（Jun 12-06）：修正值兩家以上一致才給，basis 寫來源；只有 Polygon 一家只給判定。量只做判定、不做修正（試跑版）。
  ➕ 2026-12-08 Jun「改成只给判定」＋「照范围做」：**只給判定、不提供任何數值**（只用一家 Yahoo，Polygon／TD 只核對）。
     原「Polygon＋TD 一致 → corrected＋修正值」改為 rejected（剔除＝明確錯誤），不附數值；result 不再有 open～volume 欄。
     登記：MongoDB_Standard_v3「2026-12-08 變更登記」；說明 `handoff_subsystem_data_conventions.md`。
  ➕ 2026-12-19 正式化（存貨單第 1＋2 項；Jun「照範圍開工」；登記 MongoDB_Standard_v3「2026-12-19 新增登記之二」；
     範圍 handoff_subsystem_inventory_ledger.md §10-6）：**2026-12-14 起本路徑（`_daily_result/_trial/`）的結果就是正式結果，路徑不搬**；
     ⚠️ 不得往 `_daily_result/<日>/` 寫（本地端優先讀它，會蓋過 _trial；雷區 2026-12-19）。manifest 改 trial:false＋formal_since＋cert_rules；
     result 加 certified／cert_rules 兩欄；polygon_ref.parquet 擴大到所有有問題的列（鍵 symbol＋date＋layer，分時一對多帶 timestamp）；
     新累積檔 `_certified/certified.parquet`（每晚通過的＋評理確認 Yahoo 正確的；只增改不刪）；一次性宣告 `_formal.json`。
  ➕ 2026-12-24 三點＋修補回報（工單 daily_cert ③；Jun「照范围开工」；登記 MongoDB_Standard_v3「2026-12-24 新增登記」）：
     待修清單期限改為問題日＋60 天；加 category_code／reason_code／tier0／tier0_basis 欄；第 0 層改讀本地正式名單 `_tier0/<月>/`
     （沒有才用近似）；每晚順便核對本地修補回報 `_repair_upload/<日>/`（以 Polygon 為尺、同認證容差；通過→closed＋
     local_refetch_ok／local_td_ok），回執寫 `_trial/_repair_upload_log/<日>.json`。
公開 repo：日誌只印數量，不印代號、不印價格。Python 3.9 相容。
"""
import argparse
import datetime as dt
import hashlib
import io
import json
import random
import re
import sys
import time
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
UP, RES, REF = "_daily_upload", "_daily_result", "_daily_ref/polygon_grouped"
# 2026-12-08 P1：CERT_TD_CAP／TD_SAMPLE 已移除（認證內不再打 TD；TD 仲裁移補抓站 P2）
HL_TOL = 0.001               # 15 分超出日線高低容差
PX_REL, PX_ABS = 0.001, 0.005  # 價格一致：相對 0.1% 或絕對 0.005 美元，取大
VOL_TOL = 0.05               # 日線量一致：±5%
VR_LO, VR_HI = 0.75, 1.0     # 量比正常帶（Yahoo 15 分常少收盤競價量）；帶外按距離算分
BAR_AGREE = 0.9              # 15 分逐根一致比例門檻
FULL_BARS = 26
MIN_GROUPED = 5000           # Polygon 全市場日線少於此筆數＝尚未就緒（全市場約 12,000）→ 不寫，留給下一次排程
LAYERS = ("1d", "15min", "1hour")
REJ_BASIS = "polygon+td 一致、yahoo 不同"   # 2026-12-08 只給判定：剔除（明確錯誤）的依據文字
# 2026-12-12 多日／遲到／重傳／接力（Jun「照範圍開工」；MongoDB_Standard_v3「2026-12-12 新增登記之二」）
CERT_START = "2026-12-07"    # Jun 12-12 定：起始日（12-04 交表不補認證）
LOOKBACK_DAYS = 35           # 往前最多看幾天
MAX_RELAYS = 40              # 每個美東日最多接力棒數
SKIP_KEEP_DAYS, SKIP_MAX_ATTEMPTS = 30, 10
TD_DAILY_BARS = 40           # 清單內收盤核對讀 Mongo D 最近幾根（原 10；遲到約 25 個交易日內仍對得到）
WORKFLOW = "daily_cert.yml"
SKIP = RES + "/_trial/_skipped"     # 跳過紀錄（R5）
# 2026-12-19 正式化（MongoDB_Standard_v3「2026-12-19 新增登記之二」）
CERT_RULES = "cert_dc.v2"           # 認證規則版本：判定規則一改就升號，變更記在 handoff_subsystem_inventory_ledger.md
                                    # v1（12-19）正式化；v2（12-19 晚）＋前一天日線補判（prev_day_daily）
FORMAL_SINCE = "2026-12-14"
FORMAL = RES + "/_trial/_formal.json"
CERTD = RES + "/_trial/_certified"   # 已認證通過累積檔
CERTD_COLS = ["symbol", "date", "layer", "certified", "changed_at", "basis", "cert_rules", "source_day", "via"]
VERDICT_OK = ("td_confirms_yahoo", "polygon_confirms_yahoo")   # 評理確認 Yahoo 正確 → 可轉已認證


def now_iso():
    return dt.datetime.now(ET).isoformat(timespec="seconds")


def cert_state(status, day, at, man=None):
    """2026-12-12 健康報告用摘要（MongoDB_Standard_v3「2026-12-12 新增登記」）：只放計數與日期，不放代號、價格。"""
    d = {"id": "daily_cert", "last_run_at": at, "last_date": day, "last_status": status}
    if status == "ok" and man:
        d["last_ok"] = {"date": day, "at": at, "minutes": man.get("minutes"), "counts": man.get("counts") or {},
                        "categories": man.get("categories") or {}, "polygon_ref_rows": man.get("polygon_ref_rows"),
                        "repair": man.get("repair") or {}}
    return d


# ══ 純函數（離線可測）═══════════════════════════════════════════════

def pg_daily_format(results, day):
    """2026-12-14 Polygon 時間戳格式檢查（日線）：全市場單日 results → 計數（不含代號、價格）。
    unknown＝格式不認得；wrong_date＝認得但換出的日期≠查詢日（MongoDB_Standard「之四」）。"""
    from courier.polygon import bar_date
    rows = unknown = wrong = 0
    for r in results or []:
        if not r.get("T"):
            continue
        rows += 1
        d = bar_date(r.get("t"), "grouped")      # 全市場單日的 t＝美東 16:00（舊）／20:00（12-07 起），與單支日線不同
        if d is None:
            unknown += 1
        elif d != day:
            wrong += 1
    return {"rows": rows, "unknown": unknown, "wrong_date": wrong}


def pg_weekly_format(j):
    """週線（SPY 近幾週）→ {bars, unknown}；取不到 → {error}。"""
    if j is None:
        return {"error": "取不到"}
    from courier.polygon import known_format
    res = [r for r in (j.get("results") or [])]
    return {"bars": len(res), "unknown": sum(1 for r in res if not known_format(r.get("t"), "week"))}


def pg_format_doc(day, at, daily, weekly):
    """組 System_State.daily_cert.pg_format。ok＝已檢查到的部分沒有異常（取不到的部分不算格式異常，另顯示）。"""
    bad = bool(daily and (daily.get("unknown") or daily.get("wrong_date"))) or bool(weekly.get("unknown"))
    return {"date": day, "at": at, "daily": daily, "weekly": weekly, "ok": not bad}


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
    """日線三方判定 → (status, basis)。pg／td 可為 None（沒有）。2026-12-08 起只給判定、不給數值。"""
    if pg is not None and daily_eq(y, pg):
        return "certified", "yahoo+polygon"
    if td is not None:
        if daily_eq(y, td):
            return "certified", "yahoo+td"
        if pg is not None and daily_eq(pg, td):
            return "rejected", REJ_BASIS
        if pg is None:
            return "investigating", "yahoo≠td（Polygon 無此代號）"
        return "unresolved", "yahoo≠polygon≠td"
    return "investigating", "yahoo≠polygon" if pg is not None else "no_second_source"


def judge_intraday(mine, pgb, tdb):
    """15 分判定 → (status, basis, [被剔除的 HH:MM])。2026-12-08 起只給判定、不給數值。"""
    n, ok, bad = compare_bars(mine, pgb)
    if n == 0:
        return "investigating", "no_polygon_intraday", []
    if not bad:
        return "certified", "yahoo+polygon", []
    if ok / n >= BAR_AGREE and tdb is None:
        return "certified", "yahoo+polygon(%d/%d)" % (ok, n), []
    if tdb is None:
        return "investigating", "yahoo≠polygon(%d/%d)" % (ok, n), []
    rej, unresolved = [], 0
    for k in bad:
        t = tdb.get(k)
        if t is None:
            unresolved += 1
        elif bar_eq(mine[k], t):
            continue
        elif bar_eq(pgb[k], t):
            rej.append(k)
        else:
            unresolved += 1
    rej.sort()
    if unresolved:
        return "unresolved", "yahoo/polygon/td 不一致 %d 根" % unresolved, rej
    if rej:
        return "rejected", REJ_BASIS, rej
    return "certified", "yahoo+td", []


# ══ 2026-12-08 P1 認證改造（Jun「照范围做」；指導 handoff_subsystem_data_conventions.md §8）══════════
# 類別：第一類＝日線 Yahoo＝Polygon、15 分高低超出日線；第二類＝Yahoo≠Polygon（同級）；收盤口徑＝末根 15 分收盤≠日線收盤
#       （只貼標籤、不送 TD；清單內用 Mongo D〔TD 日線〕免費核對）；暫定＝報價快照（yahoo_quote）開高低。
CAT1, CAT2, CAT_CLOSE, CAT_PROV = "第一類", "第二類", "收盤口徑", "暫定"
R_HL, R_CLOSE, R_QUOTE, R_VOL = "高低超出日線", "收盤口徑", "報價快照暫定", "成交量口徑"
RL = RES + "/_trial/_repair_list"     # 待修清單（累積；登記 MongoDB_Standard_v3「2026-12-08 新增登記之三」）
REPAIR_DAYS = 60
TIER0_CLOSE, TIER0_VOL = 5.0, 1000000   # 第 0 層近似（當日收盤／當日量；本地正式定義＝20 日均量，名單待本地提供）
RL_COLS = ["id", "symbol", "asset", "entity_id", "date", "layer", "bar_time", "fields", "reason", "category",
           "tier0_approx", "first_seen", "deadline", "status", "attempts", "last_attempt", "outcome",
           "td_file", "outcome_detail",      # 末兩欄：2026-12-09 P2 評理（MongoDB_Standard_v3「2026-12-09 新增登記」）
           "category_code", "reason_code", "tier0", "tier0_basis"]   # 2026-12-24 三點＋正式第 0 層（「2026-12-24 新增登記」）
CATEGORY_CODE = {CAT1: "c1", CAT2: "c2"}
REASON_CODE = {R_HL: "intraday_outside_daily", "15 分 yahoo≠polygon": "intraday_yahoo_ne_polygon",
               "日線 yahoo≠polygon": "daily_yahoo_ne_polygon", "日線收盤 yahoo≠td": "daily_close_yahoo_ne_td"}
T0_DIR = "_tier0"                       # 2026-12-24 本地正式第 0 層名單 `_tier0/<月>/`（不得放 _daily_upload/ 下）
RU, RU_LOG = "_repair_upload", RES + "/_trial/_repair_upload_log"   # 2026-12-24 本地修補回報＋數據中心回執
RU_COLS = ["id", "source", "open", "high", "low", "close", "volume", "note"]
RU_OK = {"yahoo": "local_refetch_ok", "td": "local_td_ok"}
_T0 = {"set": None, "basis": "approx"}  # 當晚認證用的第 0 層名單（run() 開頭載入；None＝退回近似）


def hl_exceed(day_row, bars):
    """bars＝{HH:MM: bar}；回高或低超出日線（>HL_TOL）的根，依時間排序。"""
    if not bars or day_row is None:
        return []
    H, L = float(day_row["high"]), float(day_row["low"])
    out = []
    for k, b in bars.items():
        if (H > 0 and float(b["high"]) > H * (1 + HL_TOL)) or (L > 0 and float(b["low"]) < L * (1 - HL_TOL)):
            out.append(k)
    return sorted(out)


def close_caliber(day_row, bars):
    """末根（15:45）收盤≠日線收盤 → True。沒有 15:45 那根（無成交缺根）不算。"""
    if day_row is None or not bars or "15:45" not in bars:
        return False
    return not px_eq(bars["15:45"]["close"], day_row["close"])


def diff_fields(y, p):
    """日線哪幾欄不符 → 'open,close' 之類。"""
    f = [k for k in ("open", "high", "low", "close") if not px_eq(y.get(k), p.get(k))]
    yv, pv = float(y.get("volume") or 0), float(p.get("volume") or 0)
    if not (pv <= 0 and yv <= 0) and not (pv > 0 and abs(yv / pv - 1) <= VOL_TOL):
        f.append("volume")
    return ",".join(f)


def bar_fields(y, b):
    """單根 15 分對日線：超出的是 high／low。"""
    f = []
    if float(b["high"]) > float(y["high"]) * (1 + HL_TOL):
        f.append("high")
    if float(b["low"]) < float(y["low"]) * (1 - HL_TOL):
        f.append("low")
    return ",".join(f)


def tier0_approx(y):
    try:
        return float(y["close"]) >= TIER0_CLOSE and float(y.get("volume") or 0) >= TIER0_VOL
    except (TypeError, ValueError, KeyError):
        return False


def is_tier0(s, y):
    """2026-12-24：有本地正式名單就按代號查；沒有才退回近似（y 為 None 時近似一律 False）。"""
    if _T0["set"] is not None:
        return s in _T0["set"]
    return tier0_approx(y) if y is not None else False


def pick_tier0(files, day):
    """`_tier0/<YYYY-MM>/manifest.json` 中月份 ≤ day 所在月的最新一個月；沒有回 None。純函數。"""
    ms = sorted({m.group(1) for f in files for m in [re.match(r"%s/(\d{4}-\d{2})/manifest\.json$" % T0_DIR, f)] if m})
    ms = [x for x in ms if x <= day[:7]]
    return ms[-1] if ms else None


def parse_tier0(csv_bytes):
    """本地 tier0 csv → 代號集合（欄名 symbol，沒有就取第一欄）。"""
    import pandas as pd
    df = pd.read_csv(io.BytesIO(csv_bytes))
    col = "symbol" if "symbol" in df.columns else df.columns[0]
    return {str(x).strip() for x in df[col].dropna() if str(x).strip()}


def load_tier0(hf, day, log):
    """→ (代號集合 或 None, basis)。sha 不符／沒有 → (None, "approx")。"""
    mon = pick_tier0(hf.list_files(), day)
    if not mon:
        log("[每日認證] 第 0 層：dataset 沒有正式名單，用近似")
        return None, "approx"
    man = json.loads(hf.read("%s/%s/manifest.json" % (T0_DIR, mon)) or "{}")
    b = hf.read_bytes("%s/%s/tier0.csv" % (T0_DIR, mon))
    if b is None or hashlib.sha256(b).hexdigest() != man.get("sha256"):
        log("[每日認證] ⚠️ 第 0 層名單 %s 缺檔或 sha256 不符，用近似" % mon)
        return None, "approx"
    t0 = parse_tier0(b)
    log("[每日認證] 第 0 層：正式名單 %s（%s）%d 支" % (mon, man.get("rules", ""), len(t0)))
    return t0, "%s:%s" % (man.get("rules") or "tiers", mon)


def deadline_of(date):
    return (dt.date.fromisoformat(str(date)[:10]) + dt.timedelta(days=REPAIR_DAYS)).isoformat()


def normalize_repair(rows, basis_now):
    """2026-12-24：補代碼欄（全部列）；開著的列重算期限（問題日＋60 天）並按當晚名單重定 tier0；已結案的列只補缺欄。就地更新。"""
    for r in rows:
        if not r.get("category_code"):
            r["category_code"] = CATEGORY_CODE.get(r.get("category"), "")
        if not r.get("reason_code"):
            r["reason_code"] = REASON_CODE.get(r.get("reason"), "other")
        if r.get("status") == "open":
            r["deadline"] = deadline_of(r["date"])
            if _T0["set"] is not None:
                r["tier0"], r["tier0_basis"] = r["symbol"] in _T0["set"], basis_now
        if r.get("tier0") is None or r.get("tier0") == "":
            r["tier0"], r["tier0_basis"] = bool(r.get("tier0_approx")), "approx"
        r["tier0"] = bool(r["tier0"])
        if not r.get("tier0_basis"):
            r["tier0_basis"] = "approx"
    return rows


PREF_COLS = ["id", "symbol", "polygon_ticker", "date", "layer", "timestamp", "open", "high", "low", "close", "volume",
             "source",   # 2026-12-11 Polygon 偏差 bar 參考檔（MongoDB_Standard_v3「2026-12-11 新增登記」）
             "ref_layer", "status_basis"]   # 2026-12-19 擴大範圍（「2026-12-19 新增登記之二」）


def is_problem(r):
    """2026-12-19：「有問題的列」＝查證中，或類別為第一類／第二類（收盤口徑、暫定、成交量口徑只是標籤）。"""
    return r.get("status") == "investigating" or r.get("category") in (CAT1, CAT2)


def polyref_all(rows, items, day, pgd_by_day, pg15):
    """2026-12-19（Jun 選甲：獨立參考檔、鍵與 result 相同 symbol＋date＋layer、涵蓋所有有問題的列）。
    rows＝result 列（含前一天重抓版）；items＝當晚新進待修項目（對 id 用）；pgd_by_day＝{日: {polygon_ticker: bar}}；
    pg15＝{symbol: {HH:MM: bar}}（當天深查抓到的 Polygon 15 分，只對 date＝day 的列用）。
    1d → Polygon 日線；15min → 偏差那幾根（待修項目有列）或整天（沒列）；1hour → Polygon 15 分合成；
    分時沒有 Polygon 分時 → 退用 Polygon 日線（ref_layer＝1d、timestamp 空）。Polygon 沒有就不寫。"""
    ids, keys15 = {}, {}
    for it in items:
        d, k = str(it["date"])[:10], str(it.get("bar_time") or "")[11:16]
        ids[(it["symbol"], d, it["layer"], k)] = it["id"]
        if it["layer"] == "15min" and k:
            keys15.setdefault((it["symbol"], d), set()).add(k)
    out, seen = [], set()

    def add(r, ref_layer, k, b):
        s, d, L = r["symbol"], str(r["date"])[:10], r["layer"]
        ts = bar_time(d, k) if k else ""
        if not b or (s, d, L, ts, ref_layer) in seen:
            return
        seen.add((s, d, L, ts, ref_layer))
        iid = ids.get((s, d, L, k), "") if ref_layer == L else ""
        out.append(dict(id=iid, symbol=s, polygon_ticker=pg_ticker(s), date=d, layer=L, timestamp=ts,
                        open=b.get("open"), high=b.get("high"), low=b.get("low"), close=b.get("close"),
                        volume=b.get("volume"), source="polygon", ref_layer=ref_layer, status_basis=r.get("basis", "")))

    for r in rows:
        if r.get("timestamp") or not is_problem(r):
            continue
        s, d, L = r["symbol"], str(r["date"])[:10], r["layer"]
        dbar = (pgd_by_day.get(d) or {}).get(pg_ticker(s))
        p15 = (pg15.get(s) or {}) if d == day else {}
        if L == "1d":
            add(r, "1d", "", dbar)
        elif not p15:
            add(r, "1d", "", dbar)
        elif L == "15min":
            ks = sorted(keys15.get((s, d)) or []) or sorted(p15)
            for k in ks:
                add(r, "15min", k, p15.get(k))
        else:
            syn = to_hours(p15)
            hs = sorted({hour_key(k) for k in keys15.get((s, d)) or []}) or sorted(syn)
            for k in hs:
                add(r, "1hour", k, syn.get(k))
    return out


def judge_prev_daily(prows, judged, ref, today, asset=None):
    """2026-12-19 晚 認證缺口（STSY 單查出；MongoDB_Standard_v3「2026-12-19 新增登記之三」）：
    極低量代號當天 bar 晚一天才有 → 交表只帶前一天日線、沒分時，原本兩邊都不判。
    prows＝{symbol: 前一天日線 row}；judged＝前一天那晚結果已有 1d 列的代號集合（不重判）；ref＝前一天 Polygon 全市場日線
    {polygon_ticker: bar}；today＝當晚認證日（待修項目 first_seen）。回 (result 列, 待修項目, 統計)。不打外部。"""
    rows, items = [], []
    st = {"checked": 0, "certified": 0, "daily_bad": 0, "no_pg": 0}
    for s in sorted(prows):
        if s in judged:
            continue
        y = prows[s]
        d = str(y["date"])[:10]
        p = ref.get(pg_ticker(s))
        st["checked"] += 1
        quote = str(y.get("source") or "") == "yahoo_quote"
        row = dict(symbol=s, date=d, layer="1d", timestamp="", check="prev_day_daily", rank=None, note="",
                   category="", reason="")
        if p is None:
            st["no_pg"] += 1
            row.update(status="investigating", basis="前一天日線：沒有第二家")
        elif (px_eq(y.get("close"), p.get("close")) if quote else bar_eq(y, p)):
            st["certified"] += 1
            row.update(status="certified", basis="yahoo+polygon（前一天日線補判）")
            if quote:
                add_reason(row, R_QUOTE, CAT_PROV)
            if not quote and "volume" in diff_fields(y, p):
                add_reason(row, R_VOL)
        else:
            st["daily_bad"] += 1
            row.update(status="investigating", basis="前一天日線 yahoo≠polygon", category=CAT2)
            items.append(repair_item(s, (asset or {}).get(s), d, "1d", "", diff_fields(y, p), "日線 yahoo≠polygon",
                                     CAT2, is_tier0(s, y), today, tier0_approx(y)))
        rows.append(row)
    return rows, items, st


def update_certified(old, rows, rl, day, at, reupload=False, rules=CERT_RULES):
    """2026-12-19 已認證通過累積檔（鍵 symbol＋date＋layer；只增改不刪）。
    nightly：當晚 result 為 certified 且累積檔還沒有（或為 False）→ 寫入；
    nightly_revoked：重傳重認那一天（date＝day）原本 nightly 認證、這次不再通過 → certified 改 False；
    verdict：待修清單中某支某天某層（1d／15min）的項目全數結案且 outcome 都在 VERDICT_OK → 寫入。
    只收 date ≥ FORMAL_SINCE（正式起始日之前的試跑期不進累積檔）。回 (rows, stats)。"""
    by = {(r["symbol"], str(r["date"])[:10], r["layer"]): dict(r) for r in old}
    st = {"nightly": 0, "verdict": 0, "revoked": 0}

    def put(k, basis, via):
        by[k] = dict(symbol=k[0], date=k[1], layer=k[2], certified=True, changed_at=at, basis=basis, cert_rules=rules,
                     source_day=day, via=via)

    for r in rows:
        if r.get("timestamp"):
            continue
        k = (r["symbol"], str(r["date"])[:10], r["layer"])
        if k[1] < FORMAL_SINCE:
            continue
        cur = by.get(k)
        if r["status"] == "certified":
            if cur is None or not cur.get("certified"):
                put(k, r.get("basis", ""), "nightly")
                st["nightly"] += 1
        elif (reupload and k[1] == day and cur is not None and cur.get("certified")
              and cur.get("via") == "nightly"):
            cur.update(certified=False, changed_at=at, basis=r.get("basis", ""), source_day=day, via="nightly_revoked")
            st["revoked"] += 1
    groups = {}
    for r in rl or []:
        if r.get("layer") in ("1d", "15min") and str(r.get("date"))[:10] >= FORMAL_SINCE:
            groups.setdefault((r["symbol"], str(r["date"])[:10], r["layer"]), []).append(r)
    for k, g in sorted(groups.items()):
        if all(x.get("status") == "closed" and x.get("outcome") in VERDICT_OK for x in g):
            cur = by.get(k)
            if cur is None or not cur.get("certified"):
                put(k, "評理：" + "／".join(sorted({x["outcome"] for x in g})), "verdict")
                st["verdict"] += 1
    out = sorted(by.values(), key=lambda r: (r["date"], r["symbol"], r["layer"]))
    st["rows"] = len(out)
    st["certified"] = sum(1 for r in out if r.get("certified"))
    return out, st


def polyref_rows(items, day, pgd, pg15):
    """（2026-12-19 起 run() 改用 polyref_all；本函數保留給舊測試對照）
    2026-12-11（Jun「認證時有偏差把 poly 的偏差 bar 一併送上，最小 15 分」）：當天進待修清單的項目 → 對應 Polygon bar。
    日線→全市場日線那列；15 分→深查抓到的那根（沒有就不寫）。前一天的項目不寫。pgd＝{polygon_ticker: bar}，pg15＝{symbol: {HH:MM: bar}}。"""
    out, seen = [], set()
    for it in items:
        if it["date"] != day or it["id"] in seen:
            continue
        tk = pg_ticker(it["symbol"])
        if it["layer"] == "1d":
            b, ts = pgd.get(tk), ""
        elif it["layer"] == "15min":
            k = str(it.get("bar_time") or "")[11:16]
            b, ts = (pg15.get(it["symbol"]) or {}).get(k), it.get("bar_time") or ""
        else:
            continue
        if not b:
            continue
        seen.add(it["id"])
        out.append(dict(id=it["id"], symbol=it["symbol"], polygon_ticker=tk, date=day, layer=it["layer"], timestamp=ts,
                        open=b.get("open"), high=b.get("high"), low=b.get("low"), close=b.get("close"),
                        volume=b.get("volume"), source="polygon"))
    return out


def bar_time(day, k):
    """'YYYY-MM-DD' + 'HH:MM' → 美東帶時區 ISO；k 空＝日線，回 ''。"""
    if not k:
        return ""
    return dt.datetime.fromisoformat("%s %s" % (day, k)).replace(tzinfo=ET).isoformat()


def repair_item(symbol, asset, day, layer, k, fields, reason, category, tier0, today, approx=None):
    """2026-12-24：deadline＝問題日 day＋60 天（原 today＋60）；tier0＝當晚第 0 層判定；approx＝近似結果（不給＝同 tier0）。"""
    return dict(id="%s|%s|%s|%s|%s" % (symbol, day, layer, k or "", category), symbol=symbol, asset=asset or "",
                entity_id="", date=day, layer=layer, bar_time=bar_time(day, k), fields=fields, reason=reason,
                category=category, tier0_approx=bool(tier0 if approx is None else approx), first_seen=today,
                deadline=deadline_of(day), status="open", attempts=0,
                last_attempt="", outcome="", td_file="", outcome_detail="",
                category_code=CATEGORY_CODE.get(category, ""), reason_code=REASON_CODE.get(reason, "other"),
                tier0=bool(tier0), tier0_basis=_T0["basis"])


def close_superseded(rows, day, new_ids):
    """2026-12-12 重傳重認：date＝day 且 first_seen＝day（當晚自己認出的）、仍 open、這次沒再出現 → closed。回結案數。"""
    n = 0
    for r in rows:
        if (r["status"] == "open" and str(r["date"])[:10] == day and str(r.get("first_seen") or "")[:10] == day
                and r["id"] not in new_ids):
            r.update(status="closed", outcome="superseded_reupload", last_attempt=day)
            n += 1
    return n


def pending_days(uploads, results, today, start=CERT_START, lookback=LOOKBACK_DAYS):
    """2026-12-12 純函數。uploads＝{日: 交表 manifest sha256}；results＝{日: 結果記的 upload_sha256（舊結果＝""）}。
    回 [(日, 是否重傳)]，舊到新：窗口內、早於 today；沒結果 → 待認證；結果有記 sha 且不同 → 重傳重認。"""
    lo = max(start, (dt.date.fromisoformat(today) - dt.timedelta(days=lookback)).isoformat())
    out = []
    for d in sorted(uploads):
        if not (lo <= d < today):
            continue
        if d not in results:
            out.append((d, False))
        elif results[d] and results[d] != uploads[d]:
            out.append((d, True))
    return out


def skip_doc(old, day, at, reason="not_yet"):
    """2026-12-12 跳過紀錄：追加一次嘗試，最多留 SKIP_MAX_ATTEMPTS 筆。"""
    att = list((old or {}).get("attempts") or []) + [{"at": at, "reason": reason}]
    return {"date": day, "attempts": att[-SKIP_MAX_ATTEMPTS:]}


def relay_next(state, today):
    """2026-12-12 → (可否接力, 接力後當天棒數)。state＝System_State daily_cert。"""
    n = int((state or {}).get("relays") or 0) if (state or {}).get("relay_date") == today else 0
    return (n < MAX_RELAYS), n + 1


def merge_repair(old, new, fixed_ids, today):
    """old／new＝list[dict]。既有的不動（首見日、嘗試次數保留）；新 id 加入；fixed_ids（前一天重抓版已不再超出）→ 關閉。"""
    by = {r["id"]: dict(r) for r in old}
    added = 0
    for r in new:
        if r["id"] not in by:
            by[r["id"]] = dict(r)
            added += 1
    closed = 0
    for i in fixed_ids:
        r = by.get(i)
        if r is not None and r["status"] == "open":
            r.update(status="closed", outcome="yahoo_fixed", attempts=int(r.get("attempts") or 0) + 1,
                     last_attempt=today)
            closed += 1
    rows = sorted(by.values(), key=lambda r: (r["date"], r["symbol"], r["layer"], r["bar_time"], r["category"]))
    return rows, added, closed


def apply_verdicts(rows, verdicts):
    """2026-12-09 P2：補抓站評理結果（_repair_verdict）合併進待修清單。同一筆評理只套一次（欄位已相同就不動）；
    已結案的列不再改；close＝True → closed。回 (套用筆數, 因此結案筆數)。rows 就地更新。"""
    by = {r["id"]: r for r in rows}
    applied = closed = 0
    for v in verdicts:
        r = by.get(v.get("id"))
        if r is None or r.get("status") != "open":
            continue
        new = dict(outcome=v.get("outcome") or "", td_file=v.get("td_file") or "",
                   outcome_detail=v.get("reason") or v.get("detail") or "")
        if all((r.get(k) or "") == x for k, x in new.items()):
            continue
        r.update(new, attempts=int(r.get("attempts") or 0) + 1, last_attempt=str(v.get("judged_at") or "")[:10])
        applied += 1
        if v.get("close"):
            r["status"] = "closed"
            closed += 1
    return applied, closed


def judge_repair(r, u, pg_day, pg_bar):
    """2026-12-24 本地修補回報核對（純函數）。r＝待修清單列；u＝回報列（open～close）；
    pg_day＝Polygon 當日日線 dict 或 None；pg_bar＝Polygon 該根 15 分 dict 或 None。
    回 (結果, 說明)：結果 ∈ closed／not_passed／no_ref。尺＝Polygon、容差同認證（開高低收，不比量）。"""
    if str(u.get("source") or "") not in RU_OK:
        return "not_passed", "source 只能是 yahoo 或 td"
    try:
        v = {k: float(u[k]) for k in ("open", "high", "low", "close")}
    except (TypeError, ValueError, KeyError):
        return "not_passed", "開高低收缺值"
    if r["layer"] == "1d":
        if pg_day is None:
            return "no_ref", "沒有 Polygon 日線參考"
        bad = [k for k in ("open", "high", "low", "close") if not px_eq(v[k], pg_day.get(k))]
        return ("not_passed", "日線仍與 Polygon 不符：" + ",".join(bad)) if bad else ("closed", "日線與 Polygon 一致")
    if pg_bar is not None:
        bad = [k for k in ("open", "high", "low", "close") if not px_eq(v[k], pg_bar.get(k))]
        return ("not_passed", "15 分仍與 Polygon 不符：" + ",".join(bad)) if bad else ("closed", "15 分與 Polygon 一致")
    if r.get("category") == CAT1 and pg_day is not None:
        H, L = float(pg_day["high"]), float(pg_day["low"])
        if v["high"] > H * (1 + HL_TOL) or v["low"] < L * (1 - HL_TOL):
            return "not_passed", "15 分仍超出 Polygon 日線高低"
        return "closed", "15 分已不超出 Polygon 日線高低"
    return "no_ref", "沒有 Polygon 15 分參考"


def apply_repair_rows(rows, ups, pg_day_of, pg_bar_of, today):
    """2026-12-24（純函數）。rows＝待修清單（就地更新）；ups＝回報列 list；pg_day_of(r)／pg_bar_of(r) 取參考。
    回 (每個 id 的結果 list, 統計)。同一 id 多列只看最後一列。"""
    by = {r["id"]: r for r in rows}
    last = {}
    for u in ups:
        last[str(u.get("id") or "")] = u
    items, stc = [], {}
    for i, u in last.items():
        r = by.get(i)
        if r is None:
            res, why = "unknown_id", "待修清單沒有這個 id"
        elif r.get("status") != "open":
            res, why = "not_open", "此項已結案（%s）" % (r.get("outcome") or "")
        else:
            res, why = judge_repair(r, u, pg_day_of(r), pg_bar_of(r))
            r["attempts"] = int(r.get("attempts") or 0) + 1
            r["last_attempt"] = today
            if res == "closed":
                r.update(status="closed", outcome=RU_OK[str(u["source"])], outcome_detail="本地修補：" + why)
            else:
                r["outcome_detail"] = "本地修補未通過：" + why
        items.append({"id": i, "source": str(u.get("source") or ""), "result": res, "detail": why})
        stc[res] = stc.get(res, 0) + 1
    return items, stc


def ru_pending(files):
    """→ 有 manifest 的 `_repair_upload/<日>/` 日期（舊到新）。純函數；是否已處理另比回執 sha。"""
    return sorted({m.group(1) for f in files for m in [re.match(r"%s/(\d{4}-\d{2}-\d{2})/manifest\.json$" % RU, f)] if m})


def add_reason(row, reason, category=None):
    """在結果列附加原因代碼（已有就用「；」接）；category 只在原本沒有時填。"""
    rs = [x for x in (row.get("reason") or "").split("；") if x]
    if reason not in rs:
        rs.append(reason)
    row["reason"] = "；".join(rs)
    if category and not row.get("category"):
        row["category"] = category
    return row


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


def load_repair(hf):
    """讀累積待修清單 → list[dict]；沒有回 []。"""
    b = hf.read_bytes(RL + "/repair_list.parquet")
    if not b:
        return []
    import pandas as pd
    df = pd.read_parquet(io.BytesIO(b))
    out = [{k: r.get(k) for k in RL_COLS} for r in df.to_dict("records")]
    for r in out:                                   # 12-09 以前的清單沒有末兩欄；12-24 以前沒有代碼／tier0 欄
        for k in ("td_file", "outcome_detail", "category_code", "reason_code", "tier0_basis"):
            if r.get(k) is None or (isinstance(r.get(k), float) and r[k] != r[k]):
                r[k] = ""
        if r.get("tier0") is None or (isinstance(r.get("tier0"), float) and r["tier0"] != r["tier0"]):
            r["tier0"] = None
    return out


def load_certified(hf):
    """2026-12-19：讀已認證通過累積檔 → list[dict]；沒有回 []。"""
    b = hf.read_bytes(CERTD + "/certified.parquet")
    if not b:
        return []
    import pandas as pd
    return [{k: r.get(k) for k in CERTD_COLS} for r in pd.read_parquet(io.BytesIO(b)).to_dict("records")]


def apply_repair_uploads(hf, rows, today, log):
    """2026-12-24：讀本地 `_repair_upload/<日>/`，核 sha，逐 id 核對並更新 rows（就地）。回 {日: 回執 doc}（待寫）、統計。
    已處理且 sha 未變的不重做。讀不到參考的維持 open（no_ref），下次重傳再核。"""
    import pandas as pd
    files = hf.list_files()
    logs, tot = {}, {}
    ref_cache, pref_cache = {}, {}

    def pg_day_of(r):
        d = str(r["date"])[:10]
        if d not in ref_cache:
            ref_cache[d] = load_ref(hf, d)
        return (ref_cache[d] or {}).get(pg_ticker(r["symbol"]))

    def pg_bar_of(r):
        if r["layer"] != "15min":
            return None
        for d in {str(r["date"])[:10], str(r.get("first_seen") or "")[:10]}:
            if d not in pref_cache:
                df = read_parquet(hf, "%s/_trial/%s/polygon_ref.parquet" % (RES, d)) if d else None
                pref_cache[d] = {} if df is None else {x["id"]: x for x in df.to_dict("records") if x.get("id")}
            x = pref_cache[d].get(r["id"])
            if x is not None:
                return x
        return None

    for d in ru_pending(files):
        mb = hf.read_bytes("%s/%s/manifest.json" % (RU, d))
        msha = hashlib.sha256(mb).hexdigest()
        old = json.loads(hf.read("%s/%s.json" % (RU_LOG, d)) or "{}")
        if old.get("upload_sha256") == msha:
            continue
        man = json.loads(mb.decode("utf-8") or "{}")
        b = hf.read_bytes("%s/%s/repairs.parquet" % (RU, d))
        want = ((man.get("files") or {}).get("repairs.parquet") or {}).get("sha256")
        doc = {"date": d, "upload_sha256": msha, "processed_at": now_iso()}
        if b is None or not want or hashlib.sha256(b).hexdigest() != want:
            doc.update(status="bad_upload", detail="repairs.parquet 缺檔或 sha256 不符", items=[], counts={})
            log("[每日認證] ⚠️ 修補回報 %s：缺檔或 sha256 不符" % d)
        else:
            ups = pd.read_parquet(io.BytesIO(b)).to_dict("records")
            items, stc = apply_repair_rows(rows, ups, pg_day_of, pg_bar_of, today)
            doc.update(status="ok", items=items, counts=stc)
            for k, v in stc.items():
                tot[k] = tot.get(k, 0) + v
            log("[每日認證] 修補回報 %s：%d 列；%s" % (d, len(ups), json.dumps(stc, ensure_ascii=False)))
        logs[d] = doc
    return logs, tot


def load_ref(hf, day):
    """前一次存的 Polygon 全市場日線參考檔 → {polygon_ticker: dict}；沒有回 None。"""
    b = hf.read_bytes("%s/%s.parquet" % (REF, day))
    if not b:
        return None
    import pandas as pd
    df = pd.read_parquet(io.BytesIO(b))
    return {r["polygon_ticker"]: r for r in df.to_dict("records")}


def run(day, hf, pg, td_daily, in_list, log, deadline, rnd, reupload=False):
    """td_daily＝callable(symbols, day) → {代號: TD 日線收盤}（讀 Mongo D、不花額度）；None＝不核。
    2026-12-08 P1：認證內不再呼叫 TD（仲裁移補抓站 P2）；rnd 保留介面（不再抽查）。"""
    import pandas as pd
    up = load_upload(hf, day, log)
    if up is None:
        return None
    _T0["set"], _T0["basis"] = load_tier0(hf, day, log)     # 2026-12-24 本地正式第 0 層
    d_all, m_all = up["daily"], up["m15"]
    d = d_all[d_all["date"].astype(str).str[:10] == day]
    days = {r["symbol"]: r for r in d.to_dict("records")}
    # 2026-12-06 Jun「同意 push」A：本地正式交表含兩天（前一交易日重抓版＋當天），15 分先按美東日期分開
    m_all = m_all.copy()
    ts = list(pd.to_datetime(m_all["timestamp"]))
    m_all["d"] = [et_day(t) for t in ts]
    m_all["k"] = [hhmm(t) for t in ts]
    m = m_all[m_all["d"] == day]
    bars = {}
    for r in m.to_dict("records"):
        bars.setdefault(r["symbol"], {})[r["k"]] = r
    syms = sorted(set(days) | set(bars))
    asset = {r["symbol"]: r.get("asset") for r in d_all.to_dict("records")}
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
            for r in d_all.to_dict("records"):
                o = pdm.get((r["symbol"], str(r["date"])[:10]))
                # 2026-12-09 Jun「照这个修」：前一版是報價快照（開高低暫定）→ 被重抓版取代是正常的，不比；只比價格、不比量（量屬口徑）
                if o is None or str(o.get("source") or "") == "yahoo_quote":
                    continue
                if not bar_eq(r, o):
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
    fmt = pg_daily_format((g or {}).get("results"), day) if g is not None else None   # 2026-12-14 時間戳格式檢查
    if fmt and (fmt["unknown"] or fmt["wrong_date"]):
        log("[每日認證] 🔴 Polygon 日線時間戳格式異常：%d 列中不認得 %d、日期不符 %d（雷區 2026-12-14）"
            % (fmt["rows"], fmt["unknown"], fmt["wrong_date"]))
    if len(pgd) < MIN_GROUPED:
        # 取不到或筆數太少：不當「Polygon 無此代號」處理，整天不寫，留給下一次排程（Jun 12-06 範圍第 5 條）
        log("[每日認證] ⏳ Polygon 全市場日線尚未就緒（少於 %d 筆）：本次不寫結果" % MIN_GROUPED)
        return {"not_ready": True, "pg_daily": fmt}
    ref = pd.DataFrame([dict(polygon_ticker=k, date=day, **v) for k, v in pgd.items()])
    hf.add("%s/%s.parquet" % (REF, day), to_parquet(ref))

    def is_quote(y):
        return y is not None and str(y.get("source") or "") == "yahoo_quote"

    def day_ok(y, p):
        # 只比價格：報價快照只認收盤（開高低暫定，週末整週版取代）；量不同屬口徑（收盤競價量／場外成交），只貼標籤、不進待修清單
        if y is None or p is None:
            return False
        return px_eq(y.get("close"), p.get("close")) if is_quote(y) else bar_eq(y, p)

    def vol_label(row, y, p):
        if y is not None and p is not None and not is_quote(y) and "volume" in diff_fields(y, p):
            add_reason(row, R_VOL)

    res, susp, new_items = {}, [], []
    for s in syms:
        y = days.get(s)
        p = pgd.get(pg_ticker(s))
        dok = day_ok(y, p)
        c = sc[s]
        clean = c["hl"] == 0 and c["vol"] == 0 and s not in overlap_bad
        if y is not None and dok and clean:
            for L in LAYERS:
                if L == "1d" or s in bars:
                    res[(s, L)] = dict(status="certified", basis="yahoo+polygon" if L == "1d" else
                                       "yahoo_self+polygon_daily", check="daily_vs_polygon")
            if is_quote(y):
                add_reason(res[(s, "1d")], R_QUOTE, CAT_PROV)
            vol_label(res[(s, "1d")], y, p)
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

    # 5. 深查（只用 Polygon 15 分；2026-12-08 P1 起認證內不打 TD）
    st = {"pg_calls": 1 if g is not None else 0, "td_calls": 0, "deep_done": 0}
    queue = []
    pg15 = {}                                   # 2026-12-11：深查抓到的 Polygon 15 分，給偏差 bar 參考檔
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
        p = pgd.get(tk)
        dok = day_ok(y, p)
        j = pg.aggs_raw(tk, 15, "minute", day, day)
        st["pg_calls"] += 1
        pgb = regular_bars((j or {}).get("results"), day)
        pg15[s] = pgb
        mine = dict(bars.get(s, {}))
        st["deep_done"] += 1
        t0 = is_tier0(s, y)
        if y is not None:
            if dok:
                res[(s, "1d")] = dict(status="certified", basis="yahoo+polygon", check=x["check"], rank=rank)
                if is_quote(y):
                    add_reason(res[(s, "1d")], R_QUOTE, CAT_PROV)
                vol_label(res[(s, "1d")], y, p)
            else:
                stt, basis = judge_daily(y, p, None)
                res[(s, "1d")] = dict(status=stt, basis=basis, check=x["check"], rank=rank)
                if p is not None:
                    res[(s, "1d")]["category"] = CAT2
                    new_items.append(repair_item(s, asset.get(s), day, "1d", "", diff_fields(y, p),
                                                 "日線 yahoo≠polygon", CAT2, t0, day, tier0_approx(y) if y is not None else False))
        if mine:
            stt, basis, _ = judge_intraday(mine, pgb, None)
            n, okn, bad = compare_bars(mine, pgb)
            row = dict(status=stt, basis=basis, check="intraday_deep", rank=rank)
            if bad:
                row["category"] = CAT2
                if stt == "certified":
                    row["note"] = "含 %d 根 yahoo≠polygon（進待修清單）" % len(bad)
                for k in bad:
                    new_items.append(repair_item(s, asset.get(s), day, "15min", k, "ohlc", "15 分 yahoo≠polygon",
                                                 CAT2, t0, day, tier0_approx(y) if y is not None else False))
            else:
                hk = hl_exceed(y, mine) if (y is not None and dok and n) else []
                if hk:
                    # 第一類：兩家 15 分一致、日線一致，但 15 分高低超出日線 → 暫時不修、標記、第 0 層進待修清單
                    row = dict(status="investigating", basis="yahoo=polygon，15 分高低超出日線", check="intraday_deep",
                               rank=rank, category=CAT1, reason=R_HL,
                               note="" if t0 else "非第 0 層只標記")
                    if t0:
                        for k in hk:
                            new_items.append(repair_item(s, asset.get(s), day, "15min", k, bar_fields(y, mine[k]),
                                                         R_HL, CAT1, t0, day, tier0_approx(y)))
            res[(s, "15min")] = row
            res[(s, "1hour")] = dict(row)
            if stt == "investigating" and not row.get("category"):
                queue.append(dict(symbol=s, date=day, rank=rank, reason="intraday", first_seen=day, attempts=1))
    log("[每日認證] 深查 %d 支；Polygon %d 次" % (st["deep_done"], st["pg_calls"]))

    # 6. 收盤口徑（只貼標籤、不送 TD；清單內用 Mongo D〔TD 日線〕免費核對）
    cc = [s for s in syms if s in bars and close_caliber(days.get(s), bars[s])]
    tdc = td_daily([s for s in cc if s in in_list], day) if td_daily is not None else {}
    st["close_caliber"] = len(cc)
    st["close_td"] = {"same": 0, "diff": 0, "missing": 0, "cold_unchecked": 0}
    for s in cc:
        y = days[s]
        for L in ("15min", "1hour"):
            if (s, L) in res:
                add_reason(res[(s, L)], R_CLOSE, CAT_CLOSE)
        if s not in in_list:
            st["close_td"]["cold_unchecked"] += 1
            continue
        c = tdc.get(s)
        if c is None:
            st["close_td"]["missing"] += 1
        elif px_eq(c, y["close"]):
            st["close_td"]["same"] += 1
        else:
            st["close_td"]["diff"] += 1
            r1 = res.get((s, "1d"))
            if r1 is not None:
                r1.update(status="investigating", basis="日線收盤 yahoo≠td", category=CAT2)
            new_items.append(repair_item(s, asset.get(s), day, "1d", "", "close", "日線收盤 yahoo≠td", CAT2,
                                         is_tier0(s, y), day, tier0_approx(y)))
    log("[每日認證] 收盤口徑 %d 支；清單內對 TD 日線：%s" % (len(cc), json.dumps(st["close_td"], ensure_ascii=False)))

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

    # 8. 前一天重抓版的 15 分（清單外每天晚一天才有分時）：自洽＋Polygon 全市場日線（存檔，不再花調用）
    prev_rows, fixed_ids = [], []
    prev_pg = None                              # 2026-12-19：前一天的 Polygon 全市場日線（給參考檔）
    # 前一天＝交表 15 分裡早於當天的最近日期（重抓版就在同一份交表裡，不靠 dataset 上有沒有前一份交表）
    pday = max([x for x in set(m_all["d"]) if x < day] or [None], key=lambda x: x or "")
    st["prev_day"] = {"date": pday, "checked": 0, "certified": 0, "cat1": 0, "daily_bad": 0, "no_ref": 0,
                      "close_caliber": 0}
    pm = m_all[m_all["d"] == pday] if pday else m_all.iloc[0:0]
    if pday and len(pm):
        pref = load_ref(hf, pday)
        prev_pg = pref
        pdays = {r["symbol"]: r for r in d_all[d_all["date"].astype(str).str[:10] == pday].to_dict("records")}
        pbars = {}
        for r in pm.to_dict("records"):
            pbars.setdefault(r["symbol"], {})[r["k"]] = r
        pcc = [s for s in pbars if close_caliber(pdays.get(s), pbars[s])]
        ptdc = td_daily([s for s in pcc if s in in_list], pday) if (td_daily is not None and pcc) else {}
        open_cat1 = {}
        for r in load_repair(hf):
            if r["status"] == "open" and r["date"] == pday and r["layer"] == "15min" and r["category"] == CAT1:
                open_cat1.setdefault(r["symbol"], []).append(r)
        for s, bb in sorted(pbars.items()):
            y = pdays.get(s)
            p = (pref or {}).get(pg_ticker(s))
            st["prev_day"]["checked"] += 1
            t0 = is_tier0(s, y)
            if pref is None or y is None or p is None:
                st["prev_day"]["no_ref"] += 1
                row = dict(status="investigating", basis="前一天：沒有日線或 Polygon 參考", category="", reason="")
            elif not day_ok(y, p):
                st["prev_day"]["daily_bad"] += 1
                row = dict(status="investigating", basis="前一天：日線 yahoo≠polygon（分時未認證）", category=CAT2,
                           reason="")
                new_items.append(repair_item(s, asset.get(s), pday, "1d", "", diff_fields(y, p), "日線 yahoo≠polygon",
                                             CAT2, t0, day, tier0_approx(y) if y is not None else False))
            else:
                hk = hl_exceed(y, bb)
                for r in open_cat1.get(s, []):
                    k = r["bar_time"][11:16]
                    if k in bb and k not in hk:
                        fixed_ids.append(r["id"])
                if hk:
                    st["prev_day"]["cat1"] += 1
                    row = dict(status="investigating", basis="前一天：15 分高低超出日線（Polygon 15 分未查）",
                               category=CAT1, reason=R_HL, note="" if t0 else "非第 0 層只標記")
                    if t0:
                        for k in hk:
                            new_items.append(repair_item(s, asset.get(s), pday, "15min", k, bar_fields(y, bb[k]),
                                                         R_HL, CAT1, t0, day, tier0_approx(y)))
                else:
                    st["prev_day"]["certified"] += 1
                    row = dict(status="certified", basis="yahoo_self+polygon_daily（前一天重抓版）", category="",
                               reason="")
            if s in pcc:
                st["prev_day"]["close_caliber"] += 1
                add_reason(row, R_CLOSE, CAT_CLOSE)
                c = ptdc.get(s)
                if s in in_list and c is not None and not px_eq(c, y["close"]):
                    row["note"] = (row.get("note", "") + "；日線收盤 yahoo≠td").strip("；")
            for L in ("15min", "1hour"):
                prev_rows.append(dict(symbol=s, date=pday, layer=L, timestamp="", status=row["status"],
                                      basis=row["basis"], check="prev_day_recheck", rank=None,
                                      note=row.get("note", ""), category=row.get("category", ""),
                                      reason=row.get("reason", "")))
    log("[每日認證] 前一天 15 分：%s" % json.dumps(st["prev_day"], ensure_ascii=False))

    # 8b. 2026-12-19 晚 前一天日線補判（只有前一天日線、前一天那晚沒判到的代號；讀已存參考檔，不打外部）
    dd = d_all["date"].astype(str).str[:10]
    pd_d = max([x for x in set(dd) if x < day] or [None], key=lambda x: x or "")
    st["prev_daily"] = {"date": pd_d, "checked": 0, "certified": 0, "daily_bad": 0, "no_pg": 0, "skipped": ""}
    prev_daily_ref = None
    if pd_d:
        pres = read_parquet(hf, "%s/_trial/%s/result.parquet" % (RES, pd_d))
        prev_daily_ref = prev_pg if (pd_d == pday and prev_pg) else load_ref(hf, pd_d)
        if pres is None:
            st["prev_daily"]["skipped"] = "前一天沒有認證結果"
        elif not prev_daily_ref:
            st["prev_daily"]["skipped"] = "前一天沒有 Polygon 參考檔"
        else:
            judged = set(pres[(pres["layer"] == "1d") & (pres["date"].astype(str).str[:10] == pd_d)]["symbol"])
            prows = {r["symbol"]: r for r in d_all[dd == pd_d].to_dict("records")}
            pr, pit, pst = judge_prev_daily(prows, judged, prev_daily_ref, day, asset)
            prev_rows += pr
            new_items += pit
            st["prev_daily"].update(pst)
    log("[每日認證] 前一天日線補判：%s" % json.dumps(st["prev_daily"], ensure_ascii=False))

    # 9. 待修清單（累積）
    rl, added, closed = merge_repair(load_repair(hf), new_items, fixed_ids, day)
    normalize_repair(rl, _T0["basis"])          # 2026-12-24 代碼欄、期限＝問題日＋60、tier0
    sup = close_superseded(rl, day, {r["id"] for r in new_items}) if reupload else 0   # 2026-12-12 重傳重認
    closed += sup
    # 2026-12-09 P2：合併補抓站評理結果（_repair_verdict；待修清單仍只有本程式寫）
    try:
        import repair_arbiter as RA
        v_applied, v_closed = apply_verdicts(rl, RA.load_verdicts(hf))
    except Exception as e:                          # 讀不到評理結果不影響當晚認證；下晚再合併
        v_applied = v_closed = 0
        log("[每日認證] ⚠️ 評理結果合併失敗 %s，下晚再合併" % type(e).__name__)
    # 2026-12-24 本地修補回報（_repair_upload）；失敗不影響當晚認證
    try:
        ru_logs, ru_st = apply_repair_uploads(hf, rl, day, log)
    except Exception as e:
        ru_logs, ru_st = {}, {}
        log("[每日認證] ⚠️ 修補回報處理失敗 %s，下晚再處理" % type(e).__name__)
    st["repair"] = {"added": added, "closed": closed + v_closed + ru_st.get("closed", 0),
                    "open": sum(1 for r in rl if r["status"] == "open"),
                    "total": len(rl), "verdicts_applied": v_applied, "verdicts_closed": v_closed, "superseded": sup,
                    "local_repairs": ru_st, "tier0_basis": _T0["basis"]}
    log("[每日認證] 待修清單：新增 %d、關閉 %d（其中評理 %d）、未結 %d、累計 %d；套用評理 %d 筆" % (
        added, closed + v_closed, v_closed, st["repair"]["open"], len(rl), v_applied))

    rows = []
    for (s, L), v in sorted(res.items()):
        rows.append(dict(symbol=s, date=day, layer=L, timestamp="", status=v["status"], basis=v["basis"],
                         check=v.get("check", ""), rank=v.get("rank"), note=v.get("note", ""),
                         category=v.get("category", ""), reason=v.get("reason", "")))
    rows += prev_rows
    for r in rows:                              # 2026-12-19 正式化：兩新欄
        r["certified"] = r["status"] == "certified"
        r["cert_rules"] = CERT_RULES
    cols = ["symbol", "date", "layer", "timestamp", "status", "basis", "check", "rank", "note", "category", "reason",
            "certified", "cert_rules"]
    df = pd.DataFrame(rows, columns=cols)
    qdf = pd.DataFrame(queue, columns=["symbol", "date", "rank", "reason", "first_seen", "attempts"])
    rdf = pd.DataFrame(rl, columns=RL_COLS)
    cnt = {}
    for r in rows:
        if r["date"] == day and not r["timestamp"]:
            cnt.setdefault(r["layer"], {}).setdefault(r["status"], 0)
            cnt[r["layer"]][r["status"]] += 1
    cats = {}
    for r in rows:
        if r["date"] == day and r["layer"] != "1hour" and r["category"]:
            cats[r["category"]] = cats.get(r["category"], 0) + 1
    pgd_by_day = {day: pgd}
    if pday and prev_pg:
        pgd_by_day[pday] = prev_pg
    if pd_d and prev_daily_ref:
        pgd_by_day.setdefault(pd_d, prev_daily_ref)
    pref = pd.DataFrame(polyref_all(rows, new_items, day, pgd_by_day, pg15), columns=PREF_COLS)
    # 2026-12-19 已認證通過累積檔
    crows, cst = update_certified(load_certified(hf), rows, rl, day, now_iso(), reupload=reupload)
    st["certified_ledger"] = cst
    log("[每日認證] 已認證累積檔：當晚新增 %d、評理轉入 %d、撤回 %d；累計 %d 列（已認證 %d）" % (
        cst["nightly"], cst["verdict"], cst["revoked"], cst["rows"], cst["certified"]))
    cdf = pd.DataFrame(crows, columns=CERTD_COLS)
    return dict(result=df, queue=qdf, repair=rdf, polyref=pref, certified=cdf, counts=cnt, categories=cats, stats=st,
                ru_logs=ru_logs,
                suspects=len(susp),
                rejected_bars=0, in_list_suspects=sum(x["in_list"] for x in susp), pg_daily=fmt)


def et_yesterday(now=None):
    """美東「昨天」（排程不給日期時用；週一凌晨不會跑，週二～週六凌晨＝前一個平日）。"""
    now = now or dt.datetime.now(ET)
    return (now.astimezone(ET).date() - dt.timedelta(days=1)).isoformat()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default="", help="交易日 YYYY-MM-DD；不給＝美東昨天（排程）")
    ap.add_argument("--deep-min", type=int, default=120, help="深查時間上限（分鐘）")
    ap.add_argument("--trial", type=int, default=1, help="1＝寫 _daily_result/_trial/（本版只支援 1；2026-12-14 起此路徑即正式結果；不得實作寫 _daily_result/<日>/，雷區 2026-12-19）")
    ap.add_argument("--dry-run", action="store_true", help="只讀交表、算疑點，不打外部、不寫")
    a = ap.parse_args()
    auto = not a.date                         # 2026-12-12：不給日期＝排程模式（多日、遲到、重傳、接力）
    target = a.date or et_yesterday()
    dt.date.fromisoformat(target)
    a.date = target
    log0 = print
    log0("[每日認證] %s %s" % ("排程目標日" if auto else "指定交易日", target))
    if a.trial != 1:
        print("[每日認證] 本版只支援試跑（--trial 1）")
        return 1
    log = print
    from courier import keys
    from courier import mongo
    from courier.dataset import RawHF
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    hf = RawHF(write=not a.dry_run, repo=repo, written_by="BC daily_cert（正式）")
    mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
    cfg = list(mongo.find("StockData", "Configs", {"type": "ticker_lists"}, {"full_set": 1}))
    mongo.close_all()
    in_list = set((cfg[0].get("full_set") if cfg else None) or [])
    log("[每日認證] 清單 %d 支" % len(in_list))
    today = dt.datetime.now(ET).date().isoformat()
    sha = lambda b: hashlib.sha256(b).hexdigest()
    tgt_uploaded = hf.read_bytes("%s/%s/manifest.json" % (UP, target)) is not None
    if not tgt_uploaded and dt.date.fromisoformat(target).weekday() >= 5:
        tgt_uploaded = None                   # 週末本來就沒有交表，不算未交

    def save_state(status, man=None, extra=None):
        """2026-12-12：摘要寫 Mongo 給健康報告；寫失敗只記日誌，不影響認證。"""
        if a.dry_run:
            return
        try:
            mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
            doc = cert_state(status, a.date, now_iso(), man)
            doc.update(target=target, target_uploaded=tgt_uploaded, **(extra or {}))
            mongo.update_one("StockData", "System_State", {"id": "daily_cert"}, {"$set": doc}, upsert=True)
        except Exception as e:
            log("[每日認證] ⚠️ 摘要寫 Mongo 失敗 %s" % type(e).__name__)
        finally:
            mongo.close_all()

    def save_pg_format(pg, daily):
        """2026-12-14：日線格式（來自全市場日線）＋週線格式（SPY 近 4 週，1 次請求）→ System_State.daily_cert.pg_format。
        寫失敗只記日誌，不影響認證（MongoDB_Standard「2026-12-14 新增登記之四」）。"""
        if a.dry_run:
            return
        try:
            d0 = dt.date.fromisoformat(a.date)
            wj = pg.aggs_raw("SPY", 1, "week", (d0 - dt.timedelta(days=28)).isoformat(), a.date)
        except Exception as e:
            log("[每日認證] ⚠️ 週線格式檢查取不到 %s" % type(e).__name__)
            wj = None
        doc = pg_format_doc(a.date, now_iso(), daily, pg_weekly_format(wj))
        if not doc["ok"]:
            log("[每日認證] 🔴 Polygon 時間戳格式異常：日線 %s；週線 %s（雷區 2026-12-14）" % (daily, doc["weekly"]))
        else:
            log("[每日認證] Polygon 時間戳格式檢查：正常（日線 %s 列、週線 %s 根）"
                % ((daily or {}).get("rows", "-"), doc["weekly"].get("bars", "-")))
        try:
            mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
            mongo.update_one("StockData", "System_State", {"id": "daily_cert"}, {"$set": {"pg_format": doc}}, upsert=True)
        except Exception as e:
            log("[每日認證] ⚠️ 格式檢查寫 Mongo 失敗 %s" % type(e).__name__)
        finally:
            mongo.close_all()

    # R5 跳過紀錄（2026-12-12）：排程目標日（週一～週五）還沒交表
    if auto and tgt_uploaded is False:
        log("[每日認證] not_yet：%s 本地尚未交表（留跳過紀錄；保底排程會再看）" % target)
        if not a.dry_run:
            try:
                sp = "%s/%s.json" % (SKIP, target)
                old = hf.read(sp)
                hf.add(sp, json.dumps(skip_doc(json.loads(old) if old else None, target, now_iso()),
                                      ensure_ascii=False, indent=1))
                cut = (dt.date.fromisoformat(today) - dt.timedelta(days=SKIP_KEEP_DAYS)).isoformat()
                for f in hf.list_files():
                    m = re.match(r"%s/(\d{4}-\d{2}-\d{2})\.json$" % re.escape(SKIP), f)
                    if m and m.group(1) < cut:
                        hf.delete(f)
                hf.flush(".", "daily_cert 跳過紀錄 %s" % target)
            except Exception as e:
                hf.pending = []
                log("[每日認證] ⚠️ 跳過紀錄寫入失敗 %s" % type(e).__name__)

    # R1／R2 選日（2026-12-12）：有交表、沒結果或重傳 → 待認證；每次只做最舊一天
    files = hf.list_files()
    up_days = {m.group(1) for f in files for m in [re.match(r"%s/(\d{4}-\d{2}-\d{2})/manifest\.json$" % UP, f)] if m}
    res_days = {m.group(1) for f in files
                for m in [re.match(r"%s/_trial/(\d{4}-\d{2}-\d{2})/manifest\.json$" % RES, f)] if m}
    if auto:
        lo = max(CERT_START, (dt.date.fromisoformat(today) - dt.timedelta(days=LOOKBACK_DAYS)).isoformat())
        cand = {d for d in up_days if lo <= d < today}
    else:
        cand = {target} & up_days
    uploads = {d: sha(hf.read_bytes("%s/%s/manifest.json" % (UP, d)) or b"") for d in cand}
    results = {d: (json.loads(hf.read("%s/_trial/%s/manifest.json" % (RES, d)) or "{}").get("upload_sha256") or "")
               for d in cand if d in res_days}
    if auto:
        pend = pending_days(uploads, results, today)
    else:
        pend = pending_days(uploads, results, (dt.date.fromisoformat(target) + dt.timedelta(days=1)).isoformat(),
                            start="2000-01-01", lookback=3650)
    if not pend:
        if tgt_uploaded is False:
            if not auto:
                log("[每日認證] not_yet：本地尚未交表，本次不做")
            save_state("not_yet", extra={"backlog": 0})
        else:
            log("[每日認證] 沒有待認證的日子（已有結果、交表未變），不重跑")
            save_state("already_done", extra={"backlog": 0})
        return 0
    a.date, reup = pend[0]
    backlog = len(pend) - 1
    log("[每日認證] 這次認證 %s%s；之後還有 %d 天待認證" % (a.date, "（重傳重認）" if reup else "", backlog))
    base = "%s/_trial/%s" % (RES, a.date)
    if a.dry_run:
        up = load_upload(hf, a.date, log)
        log("[每日認證] 試跑：交表%s（不打外部、不寫）" % ("可讀" if up is not None else "讀不到"))
        return 0 if up is not None else 1
    from courier.polygon import RawPolygon, has_key
    if not has_key():
        log("[每日認證] ❌ 沒有 POLYGON_KEY")
        return 1
    pg = RawPolygon(log)

    def td_daily(symbols, day):
        """2026-12-08 P1：清單內收盤口徑核對用 Mongo D（DC 每天抓的 TD 日線）收盤，不花 TD 額度。
        Mongo D 是調整價：只取指定那一天；那天之後若有拆股，收盤會被換算而對不上 → 只會多一筆待查，不會誤認證。bars 陣列新到舊。"""
        out = {}
        if not symbols:
            return out
        mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
        try:
            for s in symbols:
                doc = mongo.find_one("StockData", "Bars", {"ticker": s, "period": "D"}, {"bars": {"$slice": TD_DAILY_BARS}}) or {}
                for b in doc.get("bars") or []:
                    if str(b.get("t", ""))[:10] == day:
                        out[s] = b.get("c")
                        break
        finally:
            mongo.close_all()
        return out

    t0 = time.monotonic()
    out = run(a.date, hf, pg, td_daily, in_list, log, t0 + a.deep_min * 60, random.Random(a.date), reupload=reup)
    if out is None:
        log("[每日認證] ❌ 交表讀不到或 sha256 不符")
        return 1
    save_pg_format(pg, out.get("pg_daily"))   # 2026-12-14 Polygon 時間戳格式檢查（含 not_ready）
    if out.get("not_ready"):
        return 0
    rb, qb, lb = to_parquet(out["result"]), to_parquet(out["queue"]), to_parquet(out["repair"])
    pb = to_parquet(out["polyref"])            # 2026-12-11 Polygon 偏差 bar 參考檔
    lsha = hashlib.sha256(lb).hexdigest()
    cb = to_parquet(out["certified"])          # 2026-12-19 已認證通過累積檔
    man = {"date": a.date, "trial": False, "formal_since": FORMAL_SINCE, "cert_rules": CERT_RULES,   # 2026-12-19 正式化
           "upload": "ok", "processed_at": now_iso(),
           "minutes": round((time.monotonic() - t0) / 60, 1), "counts": out["counts"], "categories": out["categories"],
           "suspects": out["suspects"], "in_list_suspects": out["in_list_suspects"],
           "rejected_bars": out["rejected_bars"], "polygon_calls": out["stats"]["pg_calls"], "td_calls": 0,
           "deep_done": out["stats"]["deep_done"], "close_caliber": out["stats"].get("close_caliber"),
           "close_td": out["stats"].get("close_td"), "prev_day": out["stats"].get("prev_day"),
           "repair": out["stats"].get("repair"), "repair_list_version": a.date, "repair_list_sha256": lsha,
           "h1_checked": out["stats"].get("h1_checked"), "h1_mismatch": out["stats"].get("h1_mismatch"),
           "rules": ("只給判定、不提供數值（2026-12-08 Jun）；P1 起認證內不打 TD：第一類（高低超出日線）暫時不修、第 0 層進待修清單；"
                     "收盤口徑只貼標籤（清單內對 Mongo D）；第二類（yahoo≠polygon）進待修清單；報價快照只認收盤、開高低暫定；"
                     "第 0 層＝本地正式名單 _tier0/<月>/（2026-12-24 起；沒有才用近似：當日收盤≥5 且當日量≥100 萬）；2026-12-11 起附 polygon_ref.parquet＝偏差點的 Polygon bar"
                     "（Polygon 沒有預設地位、是一把尺：尺對就用、不對就捨棄，Jun 12-11）"),
           "polygon_ref_rows": len(out["polyref"]),
           "polygon_ref_scope": "所有有問題的列（查證中或第一類／第二類），鍵 symbol＋date＋layer（2026-12-19）",
           "certified_rows": out["stats"].get("certified_ledger"),
           "prev_daily": out["stats"].get("prev_daily"),      # 2026-12-19 晚 前一天日線補判（cert_dc.v2）
           "upload_sha256": uploads[a.date], "reupload": reup,       # 2026-12-12 重傳判斷
           "files": {"result.parquet": hashlib.sha256(rb).hexdigest(), "queue.parquet": hashlib.sha256(qb).hexdigest(),
                     "polygon_ref.parquet": hashlib.sha256(pb).hexdigest()}}
    hf.add(base + "/result.parquet", rb)
    hf.add(base + "/queue.parquet", qb)
    hf.add(base + "/polygon_ref.parquet", pb)
    hf.add(base + "/manifest.json", json.dumps(man, ensure_ascii=False, indent=1))
    hf.add(RL + "/repair_list.parquet", lb)
    for d, doc in (out.get("ru_logs") or {}).items():      # 2026-12-24 修補回報回執
        hf.add("%s/%s.json" % (RU_LOG, d), json.dumps(doc, ensure_ascii=False, indent=1))
    cst = out["stats"].get("certified_ledger") or {}
    hf.add(CERTD + "/certified.parquet", cb)
    hf.add(CERTD + "/manifest.json", json.dumps({"version": a.date, "processed_at": now_iso(), "sha256": hashlib.sha256(cb).hexdigest(),
                                                 "rows": cst.get("rows"), "certified": cst.get("certified"),
                                                 "cert_rules": CERT_RULES, "columns": CERTD_COLS,
                                                 "key": ["symbol", "date", "layer"],
                                                 "note": "只增改不刪；via＝nightly／verdict／nightly_revoked；2026-12-19 起累積，之前的日子不回填"},
                                                ensure_ascii=False, indent=1))
    if hf.read(FORMAL) is None:                 # 2026-12-19 一次性宣告（已存在不重寫）
        hf.add(FORMAL, json.dumps({"formal_since": FORMAL_SINCE, "declared_at": now_iso(), "cert_rules_at_declare": CERT_RULES,
                                   "note": "2026-12-14 起 _daily_result/_trial/ 的結果即正式結果；路徑不搬；"
                                           "改版日以前的 manifest 不改寫（trial:true 照舊）；不使用 _daily_result/<日>/"},
                                  ensure_ascii=False, indent=1))
    hf.add(RL + "/manifest.json", json.dumps({"version": a.date, "processed_at": now_iso(), "sha256": lsha,
                                              "rows": len(out["repair"]), "repair": out["stats"].get("repair"),
                                              "columns": RL_COLS, "deadline_days": REPAIR_DAYS,
                                              "deadline_from": "date",      # 2026-12-24：期限＝問題日＋60 天
                                              "tier0_basis": (out["stats"].get("repair") or {}).get("tier0_basis")},
                                             ensure_ascii=False, indent=1))
    hf.flush(".", "daily_cert %s" % a.date)
    log("[每日認證] ✅ 已寫 %s：%s；類別 %s；Polygon 偏差參考 %d 列；用時 %.1f 分" % (
        base, json.dumps(out["counts"], ensure_ascii=False), json.dumps(out["categories"], ensure_ascii=False),
        len(out["polyref"]), man["minutes"]))
    # 2026-12-12 接力：還有待認證的日子 → 自己排下一棒（每個美東日上限 MAX_RELAYS）
    extra = {"backlog": backlog}
    if backlog:
        try:
            mongo.configure(local_fallback=True, serverSelectionTimeoutMS=20000)
            stt = mongo.find_one("StockData", "System_State", {"id": "daily_cert"}) or {}
        except Exception:
            stt = {}
        finally:
            mongo.close_all()
        allow, n = relay_next(stt, today)
        if allow:
            from courier.outbound import dispatch_workflow
            ok = dispatch_workflow(WORKFLOW)
            log("[每日認證] 接力第 %d 棒%s" % (n, "" if ok else "：觸發失敗（等下次排程）"))
            if ok:
                extra.update(relay_date=today, relays=n)
        else:
            log("[每日認證] 今天接力已達 %d 棒上限，剩下的等下次排程" % MAX_RELAYS)
    save_state("ok", man, extra)
    return 0


if __name__ == "__main__":
    sys.exit(main())
