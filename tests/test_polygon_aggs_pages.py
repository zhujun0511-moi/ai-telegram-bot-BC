# -*- coding: utf-8 -*-
"""2026-12-16：RawPolygon.aggs_raw 跟 next_url 翻頁（雷區 2026-12-15：不翻頁會靜默截斷長區間分線）。離線測試，不連網。"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from courier import polygon as PG

N = 0


def ok(c, m):
    global N
    if not c:
        raise SystemExit("❌ %s" % (m,))
    N += 1


class Fake(PG.RawPolygon):
    """不讀鑰匙、不連網：_get 依 URL 回預設頁。pages＝{url: 回應 或 None}。"""
    def __init__(self, pages):
        self.key, self.last, self.logs, self.pages, self.calls = "x", 0.0, [], pages, []
        self._log = self.logs.append

    def _get(self, url, params=None):
        self.calls.append((url, params))
        k = "first" if "/v2/aggs/ticker/" in url else url
        return self.pages.get(k)


def bars(a, b):
    return [{"t": i, "o": 1, "h": 1, "l": 1, "c": 1, "v": 1} for i in range(a, b)]


# 1. 單頁：外形不變，pages＝1，只打一次
f = Fake({"first": {"status": "OK", "results": bars(0, 3), "resultsCount": 3}})
j = f.aggs_raw("VZ", 15, "minute", "2025-01-02", "2025-01-03")
ok(len(f.calls) == 1, "單頁只打一次")
ok(j["pages"] == 1 and j["resultsCount"] == 3 and len(j["results"]) == 3, "單頁結果")
ok(j["status"] == "OK", "保留原欄位")
ok(f.calls[0][1] == {"adjusted": "false", "sort": "asc", "limit": 50000}, "首頁參數不變")

# 2. 三頁：依序合併、next_url 不帶參數、回傳不含 next_url
f = Fake({"first": {"results": bars(0, 2), "next_url": "u2"},
          "u2": {"results": bars(2, 4), "next_url": "u3"},
          "u3": {"results": bars(4, 5)}})
j = f.aggs_raw("VZ", 15, "minute", "2024-12-16", "2026-10-23")
ok(len(f.calls) == 3, "三頁打三次")
ok([b["t"] for b in j["results"]] == [0, 1, 2, 3, 4], "依序合併")
ok(j["pages"] == 3 and j["resultsCount"] == 5, "頁數與筆數")
ok("next_url" not in j, "回傳不留 next_url")
ok(f.calls[1] == ("u2", None) and f.calls[2] == ("u3", None), "續頁直接用 next_url、不再帶參數")

# 3. 中途失敗：整個回 None（不留半段）
f = Fake({"first": {"results": bars(0, 2), "next_url": "u2"}, "u2": None})
ok(f.aggs_raw("VZ", 15, "minute", "2024-12-16", "2026-10-23") is None, "中途失敗回 None")

# 4. 首頁失敗
f = Fake({"first": None})
ok(f.aggs_raw("VZ", 15, "minute", "2024-12-16", "2026-10-23") is None, "首頁失敗回 None")

# 5. 空結果：results 缺 → 空陣列、pages 1
f = Fake({"first": {"status": "OK", "resultsCount": 0}})
j = f.aggs_raw("ZZZ", 1, "day", "2025-01-02", "2025-01-03")
ok(j["results"] == [] and j["resultsCount"] == 0 and j["pages"] == 1, "空結果")

# 6. 無止境 next_url：到上限放棄、記 log、回 None
loop = {"first": {"results": bars(0, 1), "next_url": "u"}, "u": {"results": bars(0, 1), "next_url": "u"}}
f = Fake(loop)
ok(f.aggs_raw("VZ", 1, "minute", "2024-12-16", "2026-10-23") is None, "超過頁數上限回 None")
ok(len(f.calls) == PG.RawPolygon.AGGS_MAX_PAGES, "最多打 AGGS_MAX_PAGES 次")
ok(any("超過" in x for x in f.logs), "超過上限有 log")

print("aggs 翻頁離線測試 %d 項通過" % N)
