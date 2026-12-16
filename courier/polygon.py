# -*- coding: utf-8 -*-
"""
courier/polygon.py — BC 的 Polygon（2026-10-16「唯一的門」）

來源（逐字搬來，行為不變；金鑰在門內讀 POLYGON_KEY，log 由呼叫端傳入以保持原 log 格式）：
  raw_writer.Polygon → RawPolygon（_get 節流 13 秒、429 等 65 秒、all_pages 跟 next_url）；
      daily_raw 的「原始回應 → 列」轉換留在 raw_writer（用它自己的 bar_row），門只回原始 JSON
  run_verify_weekend：_fetch_polygon、_fetch_polygon_reference、_polygon_ref_get、
      _fetch_polygon_active_map、_fetch_polygon_inactive（常數 13.5／65／2 與原檔一致）
Polygon 改名 Massive（api.polygon.io 將淘汰）時只改本檔。Python 3.9 相容。
"""
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import pytz
import requests

from courier.keys import scrub

PG_BASE = "https://api.polygon.io"
UA = {"User-Agent": "python-requests/2.32.3"}


def _key():
    return os.environ.get("POLYGON_KEY", "")


# ══ 2026-12-14 Polygon 日線／週線時間戳 → 日期（唯一換算處；雷區 2026-12-14、MongoDB_Standard「之四」）══
# 已知格式（t＝毫秒 UTC）：
#   日線 day：UTC 時刻 02:00（2026-12-07 起，＝美東前一晚 21:00）或 04:00／05:00（舊，美東午夜）
#   週線 week：週一 02:00 UTC（新）或 週日 04:00／05:00 UTC（舊，週日美東午夜）
#   全市場單日 grouped：美東 16:00（舊，收盤）或 美東 20:00（2026-12-07 起，盤後收盤；UTC 已是隔天）→ 日期＝美東日期
# 不認得 → known_format 回 False，呼叫端不寫、記日誌；格式再變時每日認證的 pg_format 檢查會亮紅燈。
_DAY_HOURS_NEW, _DAY_HOURS_OLD = (2,), (4, 5)
_ET = __import__("zoneinfo").ZoneInfo("America/New_York")


class UnknownFormat(ValueError):
    """Polygon 時間戳不是已知格式（雷區 2026-12-14）：呼叫端當成這次失敗，不寫。"""


def _utc(t_ms):
    return datetime.fromtimestamp(t_ms / 1000, timezone.utc)


def known_format(t_ms, span) -> bool:
    """span＝'day'／'week'／'grouped'。t 是否為已知的 Polygon 時間戳格式。"""
    try:
        u = _utc(t_ms)
    except (TypeError, ValueError, OverflowError, OSError):
        return False
    if u.minute or u.second or u.microsecond:
        return False
    if span == "day":
        return u.hour in _DAY_HOURS_NEW + _DAY_HOURS_OLD
    if span == "week":
        return (u.weekday() == 0 and u.hour in _DAY_HOURS_NEW) or (u.weekday() == 6 and u.hour in _DAY_HOURS_OLD)
    if span == "grouped":
        return u.astimezone(_ET).hour in (16, 20)
    return False


def bar_date(t_ms, span):
    """已知格式的 t → 'YYYY-MM-DD'（日線＝UTC 日期；週線＝當週週一）；不認得 → None。"""
    if not known_format(t_ms, span):
        return None
    if span == "grouped":
        return _utc(t_ms).astimezone(_ET).date().isoformat()
    d = _utc(t_ms).date()
    if span == "week":
        d = d + timedelta(days=1) if d.weekday() == 6 else d - timedelta(days=d.weekday())
    return d.isoformat()


# ══ raw_writer 用 ══════════════════════════════════════════════════

class RawPolygon:
    PG_PAUSE = 13.0     # Polygon 免費 5 次/分鐘

    def __init__(self, log):
        self.key, self.last = _key(), 0.0
        self._log = log

    def _get(self, url, params=None):
        _log = self._log
        for attempt in range(4):
            wait = self.PG_PAUSE - (time.time() - self.last)
            if wait > 0:
                time.sleep(wait)
            self.last = time.time()
            try:
                r = requests.get(url, params=params, headers={**UA, "Authorization": "Bearer " + self.key}, timeout=40)
            except Exception as e:
                _log(f"  ⚠️ [Polygon] 連線異常 {type(e).__name__}")
                time.sleep(15)
                continue
            if r.status_code == 429:
                time.sleep(65)
                continue
            if r.status_code != 200:
                _log(f"  ⚠️ [Polygon] HTTP {r.status_code}")
                return None
            return r.json()
        return None

    def daily_raw_json(self, ticker, frm, to):
        """原 daily_raw 的請求部分：Polygon 未調整日線原始 JSON（轉成列由 raw_writer 做）。"""
        return self._get(f"{PG_BASE}/v2/aggs/ticker/{ticker}/range/1/day/{frm}/{to}",
                         {"adjusted": "false", "sort": "asc", "limit": 5000})

    AGGS_MAX_PAGES = 50

    def aggs_raw(self, ticker, mult, span, frm, to):
        """2026-12-02 補抓站伴隨比對：不調整 K 線原始 JSON（span＝day／minute）。
        2026-12-16（Jun「先做這兩件」；登記 MongoDB_Standard_v3、雷區 2026-12-15）：limit 算的是基礎分鐘線，
        長區間分線會被切成多頁 → 跟 next_url 抓完再合併。任一頁失敗回 None（不留半段）；超過 AGGS_MAX_PAGES 也回 None。"""
        j = self._get(f"{PG_BASE}/v2/aggs/ticker/{ticker}/range/{mult}/{span}/{frm}/{to}",
                      {"adjusted": "false", "sort": "asc", "limit": 50000})
        if j is None:
            return None
        res, pages, nxt = list(j.get("results") or []), 1, j.get("next_url")
        while nxt:
            if pages >= self.AGGS_MAX_PAGES:
                self._log(f"  ⚠️ [Polygon] aggs 超過 {self.AGGS_MAX_PAGES} 頁，放棄（{ticker} {frm}～{to}）")
                return None
            k = self._get(nxt, None)
            if k is None:
                return None
            res += k.get("results") or []
            pages += 1
            nxt = k.get("next_url")
        out = dict(j)
        out.pop("next_url", None)
        out["results"], out["resultsCount"], out["pages"] = res, len(res), pages
        return out

    def grouped_raw(self, day):
        """2026-12-02 補抓站 Polygon 備份線：全市場單日、不調整（adjusted=false）原始 JSON；免費版只到近兩年。"""
        return self._get(f"{PG_BASE}/v2/aggs/grouped/locale/us/market/stocks/{day}", {"adjusted": "false"})

    def all_pages(self, path, params):
        out, url, p = [], PG_BASE + path, dict(params)
        while url:
            j = self._get(url, p)
            if j is None:
                return None
            out += j.get("results") or []
            url, p = j.get("next_url"), None
        return out


# ══ run_verify_weekend 用（語義克隆自 DC _fetch_polygon v12.32：[]=確認空 / None=狀態未知）══

EST_TZ = pytz.timezone("US/Eastern")
POLYGON_DELAY     = 13.5
POLYGON_WAIT      = 65
POLYGON_MAX_RETRY = 2


def verify_fetch_polygon(ticker: str, period_label: str, start_date: str, end_date: str, _log=print):
    POLYGON_KEY = _key()
    period_map = {"D": (1, "day"), "W": (1, "week")}
    mult, p_api = period_map[period_label]
    url = (
        f"https://api.polygon.io/v2/aggs/ticker/{ticker}/range/{mult}/{p_api}/"
        f"{start_date}/{end_date}"
        f"?adjusted=true&extended_hours=false&sort=desc&limit=50000&apiKey={POLYGON_KEY}"
    )
    for attempt in range(POLYGON_MAX_RETRY):
        try:
            resp = requests.get(url, timeout=15)
            if resp.status_code in (429, 403):
                _log(f"  ⚠️ [{ticker}/{period_label}] 限速/封鎖 "
                     f"({resp.status_code})，等待 {POLYGON_WAIT}s 重試")
                time.sleep(POLYGON_WAIT)
                continue
            if resp.status_code != 200:
                _log(f"  ❌ Polygon HTTP {resp.status_code} "
                     f"({ticker}/{period_label})，狀態未知")
                return None
            results = resp.json().get("results", [])
            if not results:
                return []
            processed, bad = [], 0
            span = "week" if period_label == "W" else "day"
            for r in results:
                # 2026-12-14：日期一律經 bar_date（日線＝UTC 日期；週線＝當週週一）；不認得的格式不寫（雷區 2026-12-14）
                d = bar_date(r.get("t"), span)
                if d is None:
                    bad += 1
                    continue
                dt_obj = datetime.strptime(d, "%Y-%m-%d")
                processed.append({
                    "t": dt_obj.strftime("%Y-%m-%d %H:%M:%S"),
                    "o": r["o"], "h": r["h"],
                    "l": r["l"], "c": r["c"], "v": r["v"],
                })
            if bad:
                # 不認得＝狀態未知（回 None，不可回 [] 被當成「確認空」）；整批不寫，等格式確認後再跑
                _log(f"  ⚠️ [{ticker}/{period_label}] Polygon 時間戳格式不認得 {bad} 根，整批不寫、狀態未知（雷區 2026-12-14）")
                return None
            return processed
        except Exception as e:
            # ⚠️ scrub：requests 連線例外的 str(e) 會帶出含 apiKey 的 Polygon URL（見 courier/keys / DANGER_ZONES §5）
            _log(f"  ❌ Polygon 連線異常 ({ticker}/{period_label}): {scrub(e)}")
            if attempt == POLYGON_MAX_RETRY - 1:
                return None
            time.sleep(POLYGON_WAIT)
    return None


def verify_fetch_reference(ticker: str, _log=print) -> Optional[dict]:
    """
    查詢 Polygon Reference API 取得 ticker 上市日期等身份資訊（v1.1 新增）。
    回傳 None → 狀態未知（限速/連線異常），下次再試
    回傳 {}   → Polygon 確認查無此 ticker 的身份資料
    回傳 dict → 正常取得 {list_date, cik, company_name}
    """
    url = f"https://api.polygon.io/v3/reference/tickers/{ticker}?apiKey={_key()}"
    try:
        resp = requests.get(url, timeout=15)
        if resp.status_code in (429, 403):
            _log(f"  ⚠️ [{ticker}] Reference API 限速/封鎖 ({resp.status_code})")
            return None
        if resp.status_code != 200:
            _log(f"  ❌ [{ticker}] Reference API HTTP {resp.status_code}")
            return None
        data = resp.json().get("results")
        if not data:
            return {}
        return {
            "list_date":    data.get("list_date"),
            "cik":          data.get("cik"),
            "company_name": data.get("name"),
        }
    except Exception as e:
        _log(f"  ❌ [{ticker}] Reference API 連線異常: {scrub(e)}")
        return None


def _polygon_ref_get(url: str, params: dict, _log=print) -> Optional[dict]:
    """Polygon Reference GET，429 退避重試。失敗回 None。（2026-10-01 E）"""
    for attempt in range(3):
        try:
            resp = requests.get(url, params=params, timeout=30)
            if resp.status_code == 429:
                _log(f"  ⚠️ Reference API 限速 429，等 {POLYGON_WAIT}s 重試")
                time.sleep(POLYGON_WAIT)
                continue
            if resp.status_code != 200:
                _log(f"  ❌ Reference API HTTP {resp.status_code}")
                return None
            return resp.json()
        except Exception as e:
            _log(f"  ❌ Reference API 連線異常: {scrub(e)}")
            time.sleep(POLYGON_DELAY)
    return None


def verify_fetch_active_map(_log=print) -> Optional[dict]:
    """（2026-10-01 E）分頁拉 Polygon 全部「現役」股票/ETF 代號 → {TICKER: {name, cik}}。失敗回 None。"""
    POLYGON_KEY = _key()
    url = "https://api.polygon.io/v3/reference/tickers"
    params = {"market": "stocks", "active": "true", "limit": 1000, "apiKey": POLYGON_KEY}
    out, pages = {}, 0
    while url and pages < 40:
        data = _polygon_ref_get(url, params, _log)
        if data is None:
            return None
        for r in data.get("results") or []:
            tk = (r.get("ticker") or "").upper()
            if tk:
                out[tk] = {"name": r.get("name"), "cik": r.get("cik")}
        url = data.get("next_url")
        params = {"apiKey": POLYGON_KEY}   # next_url 已帶其餘查詢參數
        pages += 1
        time.sleep(POLYGON_DELAY)
    return out


def verify_fetch_inactive(ticker: str, _log=print) -> Optional[dict]:
    """（2026-10-01 E）查某代號的「已停止交易」紀錄。None＝狀態未知；{}＝查無；dict＝最近一筆。"""
    data = _polygon_ref_get("https://api.polygon.io/v3/reference/tickers",
                            {"ticker": ticker, "active": "false", "limit": 10, "apiKey": _key()}, _log)
    if data is None:
        return None
    rows = [r for r in (data.get("results") or []) if r.get("delisted_utc")]
    if not rows:
        return {}
    r = max(rows, key=lambda x: x.get("delisted_utc") or "")
    return {"name": r.get("name"), "cik": r.get("cik"), "delisted_utc": r.get("delisted_utc")}


# ══ sector_history 用（2026-10-18：問題股詳查第 1 步）══════════════

def sector_fetch_reference_all(_log=print, max_pages=60, active=True) -> Optional[list]:
    """分頁拉 Polygon 全部「現役」股票類代號的完整欄位（ticker, name, type, cik, primary_exchange, currency）。
    type 例：CS 普通股、ETF、ETN、ADRC 美國存託憑證、PFD 優先股、WARRANT、UNIT、RIGHT。失敗回 None。
    放慢到每頁 13.5 秒（免費 5 次/分鐘；與正式系統共用鑰匙，只在非交易時段跑）。
    active=False＝已下市總表（2026-10-18 身份時間表用；多帶 delisted_utc、FIGI）。"""
    url = f"{PG_BASE}/v3/reference/tickers"
    params = {"market": "stocks", "active": "true" if active else "false", "limit": 1000, "apiKey": _key()}
    keep = ("ticker", "name", "type", "cik", "primary_exchange", "currency_name", "delisted_utc",
            "composite_figi", "share_class_figi", "active")
    out, pages = [], 0
    while url and pages < max_pages:
        data = _polygon_ref_get(url, params, _log)
        if data is None:
            return None
        for r in data.get("results") or []:
            if r.get("ticker"):
                out.append({k: r.get(k) for k in keep})
        url = data.get("next_url")
        params = {"apiKey": _key()}
        pages += 1
        _log(f"  Polygon {'現役' if active else '已下市'}代號總表第 {pages} 頁，累計 {len(out)} 筆")
        time.sleep(POLYGON_DELAY)
    return out


# ══ run_tickets 用（2026-10-28：工單通道預審，單一代號；免費 5 次/分鐘，每次呼叫間隔 13.5 秒）══

_TK_LAST = {"t": 0.0}


def _tk_get(path: str, params: dict = None, _log=print):
    """工單預審共用 GET：節流＋429 等待。回 (HTTP 碼, JSON 或 None)；連線失敗回 (None, None)。"""
    for attempt in range(3):
        wait = POLYGON_DELAY - (time.time() - _TK_LAST["t"])
        if wait > 0:
            time.sleep(wait)
        _TK_LAST["t"] = time.time()
        try:
            r = requests.get(PG_BASE + path, params=dict(params or {}, apiKey=_key()), headers=UA, timeout=30)
        except Exception as e:
            _log(f"  ⚠️ [Polygon 工單] 連線異常: {scrub(e)}")
            continue
        if r.status_code == 429:
            time.sleep(POLYGON_WAIT)
            continue
        try:
            return r.status_code, (r.json() if r.status_code == 200 else None)
        except ValueError:
            return r.status_code, None
    return None, None


def ticket_overview(ticker: str, _log=print) -> Optional[dict]:
    """代號現況（/v3/reference/tickers/{代號}）。None＝狀態未知；{}＝查無；dict＝精簡欄位。"""
    if not (ticker or "").strip():   # 2026-12-03：空代號會打到清單端點（results 是 list）→ 當狀態未知
        return None
    code, j = _tk_get(f"/v3/reference/tickers/{ticker}", None, _log)
    if code == 404:
        return {}
    if code != 200 or j is None:
        return None
    r = j.get("results") or {}
    if not isinstance(r, dict):
        return None
    keep = ("ticker", "name", "active", "market", "type", "primary_exchange", "cik", "composite_figi",
            "share_class_figi", "list_date", "delisted_utc")
    return {k: r.get(k) for k in keep}


def ticket_inactive(ticker: str, _log=print) -> Optional[list]:
    """該代號「已停止交易」的紀錄（新到舊）。None＝狀態未知。"""
    code, j = _tk_get("/v3/reference/tickers", {"ticker": ticker, "active": "false", "limit": 10}, _log)
    if code != 200 or j is None:
        return None
    rows = [{k: r.get(k) for k in ("ticker", "name", "cik", "composite_figi", "share_class_figi",
                                   "primary_exchange", "delisted_utc")}
            for r in (j.get("results") or [])]
    return sorted(rows, key=lambda x: x.get("delisted_utc") or "", reverse=True)


def ticket_change_events(ident: str, _log=print) -> Optional[list]:
    """代號變更事件（/vX/reference/tickers/{代號或 FIGI}/events）→ [{date, ticker}]（舊到新）。None＝狀態未知；[]＝沒有。"""
    code, j = _tk_get(f"/vX/reference/tickers/{ident}/events", {"types": "ticker_change"}, _log)
    if code == 404:
        return []
    if code != 200 or j is None:
        return None
    ev = ((j.get("results") or {}).get("events")) or []
    out = [{"date": e.get("date"), "ticker": (e.get("ticker_change") or {}).get("ticker")}
           for e in ev if e.get("type") == "ticker_change"]
    return sorted(out, key=lambda x: x.get("date") or "")


def ticket_bar_dates(ticker: str, frm: str, to: str, _log=print) -> Optional[list]:
    """frm～to 之間 Polygon 有日線的日期（美東 YYYY-MM-DD）。只回日期、不回價格（工單不放價格）。None＝狀態未知。"""
    code, j = _tk_get(f"/v2/aggs/ticker/{ticker}/range/1/day/{frm}/{to}",
                      {"adjusted": "false", "sort": "asc", "limit": 500}, _log)
    if code != 200 or j is None:
        return None
    # 2026-12-14：Polygon 日線 t 自 2026-12-07 起改 02:00 UTC（＝美東前一天 21:00），日線日期一律取 t 的 UTC 日期（雷區 2026-12-14）
    ds = [bar_date(r.get("t"), "day") for r in (j.get("results") or [])]
    if None in ds:
        _log("  ⚠️ [%s] Polygon 日線時間戳格式不認得 %d 根，略過（雷區 2026-12-14）" % (ticker, ds.count(None)))
    return sorted({d for d in ds if d})


# ══ 2026-11-28 dataset_health_check 用：TD 日線（Mongo D）對 Polygon 全市場單日（Jun 11-28「照建議改」）══

def has_key() -> bool:
    return bool(_key())


def grouped_daily_close(day: str, _log=print) -> Optional[dict]:
    """day（美東 YYYY-MM-DD）全市場股票日線收盤 → {代號: 收盤}（拆股調整口徑，與 TD 一致）。
    休市日回 {}；HTTP 失敗回 None。一次呼叫拿全部（免費版可用，11-28 實測 12,616 支）。"""
    code, j = _tk_get(f"/v2/aggs/grouped/locale/us/market/stocks/{day}", {"adjusted": "true"}, _log)
    if code != 200 or j is None:
        return None
    return {r["T"]: float(r["c"]) for r in (j.get("results") or []) if r.get("T") and r.get("c") is not None}
