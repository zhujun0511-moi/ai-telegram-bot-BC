# -*- coding: utf-8 -*-
"""2026-12-14：Polygon 日線 t 自 2026-12-07 起改 02:00 UTC（美東前一天 21:00）→ 日線日期一律取 UTC 日期。離線測試。"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import datetime as dt
import polygon_worker as W
import repair_fetch as RF
from courier import polygon as PG

N = 0


def ok(c, m):
    global N
    if not c:
        raise SystemExit("❌ %s" % (m,))
    N += 1


def ms(s):
    return int(dt.datetime.fromisoformat(s).timestamp() * 1000)


# 實測三種日線 t：10 月 04:00Z（夏令美東 0 點）、11 月 05:00Z（冬令美東 0 點）、12-07 起 02:00Z（美東前一天 21:00）
DAILY = [{"t": ms("2026-10-29T04:00:00+00:00"), "o": 1, "h": 1, "l": 1, "c": 1, "v": 1},
         {"t": ms("2026-12-04T05:00:00+00:00"), "o": 2, "h": 2, "l": 2, "c": 2, "v": 2},
         {"t": ms("2026-12-07T02:00:00+00:00"), "o": 3, "h": 3, "l": 3, "c": 3, "v": 3},
         {"t": ms("2026-12-11T02:00:00+00:00"), "o": 4, "h": 4, "l": 4, "c": 4, "v": 4}]
WANT = ["2026-10-29", "2026-12-04", "2026-12-07", "2026-12-11"]

rows = W.parse_aggs("1day", DAILY, {"symbol": "X", "from": "2026-10-01", "to": "2026-12-11"})
ok([r["date"] for r in rows] == WANT, ("工人 1day", [r["date"] for r in rows]))
m15 = [{"t": ms("2026-12-07T14:30:00+00:00"), "o": 1, "h": 1, "l": 1, "c": 1, "v": 1}]
r15 = W.parse_aggs("15min", m15, {"symbol": "X", "from": "2026-12-07", "to": "2026-12-07"})
ok(r15[0]["date"] == "2026-12-07" and r15[0]["timestamp"] == "2026-12-07T09:30:00-05:00", ("分時照美東", r15))

pm = RF.parse_pg("1day", DAILY, WANT)
ok(sorted(k[0] for k in pm) == WANT, ("補抓站 1day", sorted(pm)))
p5 = RF.parse_pg("5min", m15, ["2026-12-07"])
ok(list(p5) == [("2026-12-07", "2026-12-07T09:30:00-05:00")], ("補抓站 5min 照美東", list(p5)))

PG._tk_get = lambda path, params=None, _log=print: (200, {"results": DAILY})
ok(PG.ticket_bar_dates("X", "2026-10-01", "2026-12-11") == WANT, "工單預審日期")


class R:
    status_code = 200

    def __init__(self, res):
        self.res = res

    def json(self):
        return {"results": self.res}


PG._key = lambda: "k"
PG.requests.get = lambda url, timeout=15: R(DAILY)
d = PG.verify_fetch_polygon("X", "D", "2026-10-01", "2026-12-11")
ok([x["t"] for x in d] == [w + " 00:00:00" for w in WANT], ("週末 verify D", [x["t"] for x in d]))
WK = [{"t": ms("2026-11-29T05:00:00+00:00"), "o": 1, "h": 1, "l": 1, "c": 1, "v": 1},     # 週日 0 點（冬令）
      {"t": ms("2026-12-07T02:00:00+00:00"), "o": 1, "h": 1, "l": 1, "c": 1, "v": 1}]     # 新格式（實測 AAPL）：週一 02:00Z
PG.requests.get = lambda url, timeout=15: R(WK)
w = PG.verify_fetch_polygon("X", "W", "2026-11-01", "2026-12-11")
ok([x["t"] for x in w] == ["2026-11-30 00:00:00", "2026-12-07 00:00:00"], ("週末 verify W→週一", [x["t"] for x in w]))
print("Polygon 日線日期 離線測試 %d 項通過" % N)
