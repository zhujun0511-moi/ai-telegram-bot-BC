# -*- coding: utf-8 -*-
"""臨時（2026-12-02，用完即刪）：BC 的 TWELVE_KEY 與 TWELVE_KEY_2 是否同一把。只印相同／不同與各把當日用量，不印鑰匙。"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from courier import twelvedata as TDM   # noqa: E402

r = TDM.key_check()
print("兩把都有設：", r["has_1"] and r["has_2"])
print("兩把是否相同：", "相同（重複！）" if r["same"] else "不同")
for n in ("TWELVE_KEY", "TWELVE_KEY_2"):
    print(n, r.get(n))
