# -*- coding: utf-8 -*-
"""
courier/twelvedata.py — BC 的 TwelveData（2026-10-16「唯一的門」）

來源（逐字搬來，行為不變；金鑰在門內讀，不再由呼叫端傳入）：
  td_ready_gate.td_snapshot → gate_snapshot（定稿閘門抽樣）
  raw_writer.TD 類別 → RawTD（1day adjust=none 補史；節流 8.5 秒、429 處理不變）
Python 3.9 相容。
"""
import os
import time

import requests

TD_URL = "https://api.twelvedata.com/time_series"
UA = {"User-Agent": "python-requests/2.32.3"}


def daily_keys():
    """2026-12-02 Jun「日常用一把、補抓用另外一把」：日常（定稿閘門、raw_writer）先用 TWELVE_KEY_2，
    當天用完才換 TWELVE_KEY（補抓站那把）。TWELVE_KEY_2 沒設時退回只用 TWELVE_KEY（與舊行為相同）。"""
    return [k for k in (os.environ.get("TWELVE_KEY_2", "").strip(), os.environ.get("TWELVE_KEY", "").strip()) if k]


def _day_quota(j):
    return j.get("code") == 429 and "day" in str(j.get("message", "")).lower()


def gate_snapshot(samples, log, get=None):
    """一次批量查抽樣最新日線 → {sym: {date, close, volume}}；失敗回 None。（原 td_ready_gate.td_snapshot）
    12-02：日常那把當天額度用完 → 自動換另一把再查一次。"""
    get = get or requests.get
    keys = daily_keys()
    j = None
    for n, key in enumerate(keys):
        try:
            r = get(TD_URL,
                    params={"symbol": ",".join(samples), "interval": "1day", "outputsize": "1"},
                    headers={**UA, "Authorization": "apikey " + key}, timeout=40)
            j = r.json()
        except Exception as e:
            log(f"⚠️ TD 連線異常 {type(e).__name__}")
            return None
        if _day_quota(j) and n + 1 < len(keys):
            log("⚠️ TD 日常那把今日額度用盡，換另一把")
            continue
        break
    if j is None:
        return None
    if j.get("code") == 429 or j.get("status") == "error":
        log(f"⚠️ TD {j.get('code')} {str(j.get('message', ''))[:80]}")
        return None
    out = {}
    for s in samples:
        v = ((j.get(s) or {}).get("values") or [None])[0]
        if v:
            try:
                out[s] = {"date": v["datetime"][:10], "close": v["close"], "volume": float(v.get("volume") or 0)}
            except (KeyError, ValueError, TypeError):
                pass
    return out


class RawTD:
    """原 raw_writer.TD（逐字；金鑰改在門內讀，log 由呼叫端傳入以保持原 log 格式）。
    12-02：日常先用 TWELVE_KEY_2，當天用完自動換 TWELVE_KEY（daily_keys）；一次只用一把，節流不變。"""
    TD_PAUSE = 8.5      # TD 免費 8 credits/分鐘

    def __init__(self, log, get=None, sleep=time.sleep):
        self.keys = daily_keys()
        self.key, self.last, self.day_exhausted = (self.keys[0] if self.keys else ""), 0.0, False
        self._log, self._get, self._sleep = log, get or requests.get, sleep

    def daily_none(self, ticker, start_date=None, outputsize=5000):
        """TD 1day adjust=none。回 values 或 None（失敗/額度用盡）。"""
        _log = self._log
        if self.day_exhausted or not self.key:
            return None
        params = {"symbol": ticker, "interval": "1day", "adjust": "none", "outputsize": str(outputsize)}
        if start_date:
            params["start_date"] = start_date
        for attempt in range(5):
            wait = self.TD_PAUSE - (time.time() - self.last)
            if wait > 0:
                self._sleep(wait)
            self.last = time.time()
            try:
                r = self._get(TD_URL, params=params, headers={**UA, "Authorization": "apikey " + self.key}, timeout=40)
                j = r.json()
            except Exception as e:
                _log(f"  ⚠️ [TD] {ticker} 連線異常 {type(e).__name__}")
                self._sleep(10)
                continue
            if j.get("status") == "ok":
                return j.get("values") or []
            msg = str(j.get("message", ""))[:120]
            if j.get("code") == 429 and "day" in msg.lower():
                i = self.keys.index(self.key) if self.key in self.keys else len(self.keys)
                if i + 1 < len(self.keys):
                    self.key = self.keys[i + 1]
                    _log("  ⚠️ [TD] 日常那把今日額度用盡，換另一把")
                    continue
                self.day_exhausted = True
                _log("  ⛔ [TD] 今日額度用盡，停止本輪補史")
                return None
            if j.get("code") == 429:
                _log(f"  ⏳ [TD] {ticker} 每分鐘額度撞車（{msg[:60]}），65 秒後重試")
                self._sleep(65)
                continue
            _log(f"  ⚠️ [TD] {ticker} {j.get('code')} {msg}")
            return None
        return None


# ══ repair_fetch（補抓站，2026-12-02）用 ══════════════════════════════

USAGE_URL = "https://api.twelvedata.com/api_usage"


class RepairTD:
    """補抓站的 TD：任意級別、起訖日、不復權、美東時區。金鑰只在門內讀 TWELVE_KEY；用完就停，不碰日常那把 TWELVE_KEY_2（Jun 12-02）。
    series() 回 (狀態, values)：ok／not_found／plan_restricted／quota_day／error；例外只記類型，不帶網址（DANGER_ZONES 三十）。"""
    PAUSE = 8.5         # TD basic 8 credits/分鐘

    def __init__(self, log, sleep=time.sleep, get=None):
        self.key, self.last, self.calls = os.environ.get("TWELVE_KEY", ""), 0.0, 0
        self._log, self._sleep, self._get = log, sleep, get or requests.get

    def ready(self):
        return bool(self.key)

    def usage(self):
        """當前額度日（UTC 午夜＝冬令美東 19:00 重置）已用 credits；查不到回 None。
        12-02 修：讀 daily_usage（當日，上限 800）；原讀 current_usage 是「本分鐘」用量（上限 8）。查一次本身也計 1。"""
        j = None
        try:
            j = self._get(USAGE_URL, headers={**UA, "Authorization": "apikey " + self.key}, timeout=30).json()
            return int(j["daily_usage"])
        except Exception as e:
            code = j.get("code") if isinstance(j, dict) else "-"
            self._log("  ⚠️ [TD] 查用量失敗 %s（回應碼 %s）" % (type(e).__name__, code))
            return None

    def series(self, symbol, interval, start, end):
        params = {"symbol": symbol, "interval": interval, "adjust": "none", "outputsize": "5000",
                  "timezone": "America/New_York", "order": "ASC"}
        if interval == "1day":
            params.update(start_date=start, end_date=end + " 23:59:59")
        else:
            params.update(start_date=start + " 09:30:00", end_date=end + " 16:00:00")
        for attempt in range(4):
            wait = self.PAUSE - (time.time() - self.last)
            if wait > 0:
                self._sleep(wait)
            self.last = time.time()
            try:
                j = self._get(TD_URL, params=params, headers={**UA, "Authorization": "apikey " + self.key},
                              timeout=60).json()
            except Exception as e:
                self._log("  ⚠️ [TD] 連線異常 %s" % type(e).__name__)
                self._sleep(10)
                continue
            self.calls += 1
            if j.get("status") == "ok":
                return "ok", j.get("values") or []
            code, msg = j.get("code"), str(j.get("message", "")).lower()
            if code == 429 and "day" in msg:
                return "quota_day", None
            if code == 429:
                self._sleep(65)
                continue
            if code == 404 and "plan" in msg:
                # 2026-12-02：「This symbol is available starting with the Grow or Venture plan」＝basic 方案永久抓不到
                return "plan_restricted", None
            if code in (400, 404) and ("no data" in msg or "not found" in msg or "invalid" in msg):
                return "not_found", None
            self._log("  ⚠️ [TD] 回應碼 %s" % code)
            return "error", None
        return "error", None


# ══ 臨時：兩把 TD 鑰匙是否重複（2026-12-02 Jun「測試兩把是否重複，用完立刻刪除」）══════

def key_check(get=None):
    """只回「是否相同」與各把的當日用量／方案；不回、不記任何鑰匙內容。每把查一次 /api_usage（各計 1）。"""
    import hmac
    get = get or requests.get
    k1, k2 = os.environ.get("TWELVE_KEY", "").strip(), os.environ.get("TWELVE_KEY_2", "").strip()
    out = {"has_1": bool(k1), "has_2": bool(k2), "same": bool(k1 and k2 and hmac.compare_digest(k1, k2))}
    for name, k in (("TWELVE_KEY", k1), ("TWELVE_KEY_2", k2)):
        if not k:
            continue
        j = None
        try:
            j = get(USAGE_URL, headers={**UA, "Authorization": "apikey " + k}, timeout=30).json()
            out[name] = {"daily_usage": j.get("daily_usage"), "plan_daily_limit": j.get("plan_daily_limit"),
                         "plan_category": j.get("plan_category"), "code": j.get("code")}
        except Exception as e:
            out[name] = {"error": type(e).__name__}
    return out
