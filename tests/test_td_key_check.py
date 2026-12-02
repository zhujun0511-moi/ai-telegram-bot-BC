# -*- coding: utf-8 -*-
"""臨時（2026-12-02，用完即刪）：key_check 離線測試。"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from courier import twelvedata as TDM   # noqa: E402

FAIL = []


class R:
    def __init__(self, j):
        self.j = j

    def json(self):
        return self.j


def fake(url, headers=None, timeout=None):
    k = headers["Authorization"].split()[-1]
    return R({"daily_usage": 800 if k == "AAA" else 12, "plan_daily_limit": 800, "plan_category": "basic", "apikey": k})


os.environ["TWELVE_KEY"], os.environ["TWELVE_KEY_2"] = "AAA", "BBB"
r = TDM.key_check(get=fake)
if r["same"] or r["TWELVE_KEY"]["daily_usage"] != 800 or r["TWELVE_KEY_2"]["daily_usage"] != 12:
    FAIL.append("不同的兩把")
if "AAA" in repr(r) or "BBB" in repr(r):
    FAIL.append("結果帶出鑰匙")
os.environ["TWELVE_KEY_2"] = "AAA"
if not TDM.key_check(get=fake)["same"]:
    FAIL.append("相同的兩把")
os.environ.pop("TWELVE_KEY_2")
r = TDM.key_check(get=fake)
if r["has_2"] or r["same"] or "TWELVE_KEY_2" in r:
    FAIL.append("沒設第二把")
print("失敗：", FAIL or "無")
sys.exit(1 if FAIL else 0)
