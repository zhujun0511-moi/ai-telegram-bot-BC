# -*- coding: utf-8 -*-
"""
courier/nasdaq.py — Nasdaq Trader 停牌公告（Trade Halt RSS）讀取（2026-11-29，Jun「剩下的同意」）

條款（Trade Halt RSS Feed Terms and Conditions）：免費、使用即接受；不得編輯／修改／曲解內容；
說明頁要求「不要超過每分鐘查一次」→ 本模組強制兩次查詢間隔 ≥ MIN_GAP_S。內容原樣回傳，不改寫。
指定日期查歷史：feed=tradehalts&haltdate=MMDDYYYY（11-29 實測可查到 2020 年）。Python 3.9 相容。
"""
import re
import time

import requests

HALTS_URL = "https://www.nasdaqtrader.com/rss.aspx"
MIN_GAP_S = 61
UA = {"User-Agent": "Mozilla/5.0 (compatible; OpenClaw-halts-archive/1.0; daily read-only)"}
FIELDS = (("symbol", "IssueSymbol"), ("name", "IssueName"), ("mkt", "Mkt"), ("reason_code", "ReasonCode"),
          ("pause_threshold_price", "PauseThresholdPrice"), ("halt_date", "HaltDate"), ("halt_time", "HaltTime"),
          ("resumption_date", "ResumptionDate"), ("resumption_quote_time", "ResumptionQuoteTime"),
          ("resumption_trade_time", "ResumptionTradeTime"))
_LAST = {"t": 0.0}


def parse_halts(xml_text):
    """RSS 文字 → [dict]（欄位見 FIELDS；值原樣去頭尾空白，空標籤＝空字串）。回 None＝不是停牌 RSS。"""
    if not xml_text or "<rss" not in xml_text[:2000].lower():
        return None
    out = []
    for it in re.findall(r"<item>(.*?)</item>", xml_text, re.S):
        row = {}
        for k, tag in FIELDS:
            m = re.search(r"<ndaq:%s>(.*?)</ndaq:%s>" % (tag, tag), it, re.S)
            row[k] = m.group(1).strip() if m else ""
        out.append(row)
    return out


def fetch_halts(day, _sleep=time.sleep):
    """day＝美東 YYYY-MM-DD → (HTTP 碼, [dict] 或 None)。兩次呼叫間隔 ≥ MIN_GAP_S；連線失敗回 (None, None)。"""
    y, m, d = day.split("-")
    wait = MIN_GAP_S - (time.time() - _LAST["t"])
    if _LAST["t"] and wait > 0:
        _sleep(wait)
    _LAST["t"] = time.time()
    try:
        r = requests.get(HALTS_URL, params={"feed": "tradehalts", "haltdate": m + d + y}, headers=UA, timeout=30)
    except Exception:
        return None, None
    if r.status_code != 200:
        return r.status_code, None
    return 200, parse_halts(r.text)
