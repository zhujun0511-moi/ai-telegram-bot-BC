# -*- coding: utf-8 -*-
"""halts_archive.py／courier/nasdaq.py 離線測試（假 RSS、假 dataset；不連網）。用法：python tests/test_halts_archive.py"""
import datetime as dt
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import halts_archive as HA      # noqa: E402
from courier import nasdaq as NQ   # noqa: E402

PASS, FAIL = [], []


def check(name, ok, info=""):
    (PASS if ok else FAIL).append(name)
    print(("✅ " if ok else "❌ ") + name + ("" if ok else "  ← %s" % (info,)))


ET = HA.ET
HOL = {"2026-11-26", "2026-12-25"}
RSS = """<?xml version="1.0"?><rss version="2.0" xmlns:ndaq="http://www.nasdaqtrader.com/"><channel>
<item><title>AAA</title><ndaq:IssueSymbol>AAA</ndaq:IssueSymbol><ndaq:IssueName>Aaa Corp</ndaq:IssueName><ndaq:Mkt>Q</ndaq:Mkt>
<ndaq:ReasonCode>LUDP</ndaq:ReasonCode><ndaq:PauseThresholdPrice /><ndaq:HaltDate>11/20/2026</ndaq:HaltDate>
<ndaq:HaltTime>09:30:16 .186</ndaq:HaltTime><ndaq:ResumptionDate>11/20/2026</ndaq:ResumptionDate>
<ndaq:ResumptionQuoteTime>09:30:16</ndaq:ResumptionQuoteTime><ndaq:ResumptionTradeTime>09:35:16</ndaq:ResumptionTradeTime></item>
<item><title>BBB</title><ndaq:IssueSymbol>BBB</ndaq:IssueSymbol><ndaq:IssueName>Bbb, Inc.</ndaq:IssueName><ndaq:Mkt>N</ndaq:Mkt>
<ndaq:ReasonCode>T1</ndaq:ReasonCode><ndaq:PauseThresholdPrice /><ndaq:HaltDate>11/20/2026</ndaq:HaltDate>
<ndaq:HaltTime>11:02:00</ndaq:HaltTime><ndaq:ResumptionDate /><ndaq:ResumptionQuoteTime /><ndaq:ResumptionTradeTime /></item>
</channel></rss>"""

# ── 解析 ──
rows = NQ.parse_halts(RSS)
check("解析兩筆", rows is not None and len(rows) == 2, rows)
check("欄位原樣（代號、原因碼、時間含毫秒）", rows[0]["symbol"] == "AAA" and rows[0]["reason_code"] == "LUDP" and rows[0]["halt_time"] == "09:30:16 .186", rows[0])
check("空標籤＝空字串", rows[1]["resumption_date"] == "" and rows[1]["pause_threshold_price"] == "", rows[1])
check("名稱含逗號原樣", rows[1]["name"] == "Bbb, Inc.")
check("不是 RSS 回 None", NQ.parse_halts("<html>error</html>") is None)
check("0 筆 RSS 回空清單", NQ.parse_halts('<?xml version="1.0"?><rss><channel></channel></rss>') == [])

# ── 限速：第二次呼叫會等 ──
waits = []
NQ._LAST["t"] = 0.0


class R:
    status_code = 200
    text = RSS


NQ.requests.get = lambda *a, **k: R()
NQ.fetch_halts("2026-11-20", _sleep=waits.append)
NQ.fetch_halts("2026-11-19", _sleep=waits.append)
check("兩次查詢間隔 ≥61 秒", len(waits) == 1 and waits[0] > 60, waits)

# ── 定稿 ──
check("當天 20:00 後抓＝定稿", HA.is_final("2026-11-20", "2026-11-20T20:01:00-05:00"))
check("當天 19:00 抓（夜間鏈）＝未定稿", not HA.is_final("2026-11-20", "2026-11-20T19:00:00-05:00"))
check("當天 15:00 抓＝未定稿", not HA.is_final("2026-11-20", "2026-11-20T15:00:00-05:00"))
check("隔天抓＝定稿", HA.is_final("2026-11-20", "2026-11-21T05:00:00-05:00"))

# ── 每日模式挑日期 ──
now = dt.datetime(2026, 11, 30, 5, 0, tzinfo=ET)      # 週一清晨
p = HA.plan_dates("daily", now, {}, HOL)
check("週一清晨：最近 10 個交易日、不含今天、跳過感恩節", len(p) == 10 and p[-1] == "2026-11-27" and "2026-11-26" not in p and "2026-11-30" not in p, p)
now2 = dt.datetime(2026, 11, 30, 18, 30, tzinfo=ET)
check("週一 18:30（夜間鏈）：含今天", HA.plan_dates("daily", now2, {}, HOL)[-1] == "2026-11-30")
now3 = dt.datetime(2026, 11, 30, 15, 0, tzinfo=ET)
check("週一 15:00（盤中）：不含今天", HA.plan_dates("daily", now3, {}, HOL)[-1] == "2026-11-27")
man = {d: {"final": True} for d in p}
man["2026-11-27"] = {"final": False}
check("已定稿的跳過、未定稿的重抓", HA.plan_dates("daily", now, man, HOL) == ["2026-11-27"])

# ── 回補模式 ──
b = HA.plan_dates("backfill", now, {}, HOL, dt.date(2026, 11, 23), dt.date(2026, 12, 5))
check("回補：區間內交易日、訖日超過今天就截到昨天", b == ["2026-11-23", "2026-11-24", "2026-11-25", "2026-11-27"], b)


# ── run：寫檔、manifest、失敗不中斷、停牌日不符計數 ──
class FakeHF:
    def __init__(self, manifest=None):
        self.files = {}
        if manifest is not None:
            self.files[HA.MANIFEST] = json.dumps(manifest)
        self.pending, self.flushed = [], 0

    def read(self, path):
        return self.files.get(path)

    def add(self, path, text):
        self.pending.append((path, text))

    def flush(self, note):
        for p_, t in self.pending:
            self.files[p_] = t
        self.pending = []
        self.flushed += 1


def fake_fetch(day):
    if day == "2026-11-24":
        return 503, None
    return 200, NQ.parse_halts(RSS)          # 內容的停牌日都是 11-20


hf = FakeHF()
s = HA.run(hf, lambda: now, fake_fetch, HOL, "backfill", dt.date(2026, 11, 20), dt.date(2026, 11, 25),
           log=lambda *a: None, flush=hf.flush)
m = json.loads(hf.files[HA.MANIFEST])
check("run：存 3 天、失敗 1 天", s["done"] == ["2026-11-20", "2026-11-23", "2026-11-25"] and s["failed"] == ["2026-11-24"], s)
check("run：檔案路徑按年分", "_events/halts/v1/2026/2026-11-20.csv" in hf.files)
check("run：manifest 記筆數與定稿", m["2026-11-20"]["rows"] == 2 and m["2026-11-20"]["final"] is True, m.get("2026-11-20"))
check("run：停牌日不符有計數（11-23 檔內是 11-20 的紀錄）", m["2026-11-23"]["off_date_rows"] == 2 and m["2026-11-20"]["off_date_rows"] == 0)
check("run：失敗那天不進 manifest", "2026-11-24" not in m)
csv_text = hf.files["_events/halts/v1/2026/2026-11-20.csv"]
check("run：CSV 表頭含 fetched_at、名稱逗號有加引號", csv_text.splitlines()[0].endswith("fetched_at") and '"Bbb, Inc."' in csv_text, csv_text[:200])

# ── 時間上限 ──
hf2 = FakeHF()
s2 = HA.run(hf2, lambda: now, fake_fetch, HOL, "backfill", dt.date(2026, 11, 20), dt.date(2026, 11, 25),
            budget_s=-1, log=lambda *a: None, flush=hf2.flush)
check("時間上限：一天都不抓、剩下的記 left", s2["done"] == [] and s2["left"] == 4, s2)

print("\n%d 通過，%d 失敗" % (len(PASS), len(FAIL)))
sys.exit(1 if FAIL else 0)
