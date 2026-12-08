"""臨時查證（2026-12-08 Jun「加工具去查」；用完即刪，登記：MongoDB_Standard_v3 每日上傳與整夜認證段）。

讀私有 dataset `_tmp/quote_ohl_check_20261208/input.json`（數據中心窗口寫入：代號＋快照開高低＋Polygon 日線開高低），
逐支抓 Polygon 15 分（不調整、只取正規時段 09:30–16:00），判斷快照值等於分時加總／落在分時範圍內／都不是，
結果寫回同目錄 `result.json`。公開 repo：日誌只印數量，不印代號、不印價格。
"""
import datetime as dt
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pytz  # noqa: E402

from courier import keys  # noqa: E402
from courier.dataset import RawHF  # noqa: E402
from courier.polygon import RawPolygon, has_key  # noqa: E402

BASE = "_tmp/quote_ohl_check_20261208"
ET = pytz.timezone("America/New_York")
TOL = 0.001


def near(a, b):
    return a is not None and b is not None and b != 0 and abs(a - b) / abs(b) <= TOL


def main():
    if not has_key():
        print("沒有 POLYGON_KEY")
        return 1
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    hf = RawHF(write=True, repo=repo, written_by="BC tmp_quote_ohl_check（臨時）")
    txt = hf.read(BASE + "/input.json")
    if not txt:
        print("讀不到 input.json")
        return 1
    inp = json.loads(txt)
    day = inp["date"]
    pg = RawPolygon(print)
    out, tally = [], {}
    for it in inp["items"]:
        j = pg.aggs_raw(it["pk"], 15, "minute", day, day)
        bars = []
        for r in ((j or {}).get("results") or []):
            t = dt.datetime.fromtimestamp(r["t"] / 1000, dt.timezone.utc).astimezone(ET)
            k = t.strftime("%H:%M")
            if "09:30" <= k < "16:00":
                bars.append((k, r["o"], r["h"], r["l"]))
        row = {"symbol": it["symbol"], "n_bars": len(bars)}
        if bars:
            agg = {"open": bars[0][1], "high": max(b[2] for b in bars), "low": min(b[3] for b in bars)}
            row["high_at"] = max(bars, key=lambda b: b[2])[0]
            row["low_at"] = min(bars, key=lambda b: b[3])[0]
            row["pg15"] = agg
            for f in ("open", "high", "low"):
                q, d = it["q_" + f], it["p_" + f]
                if near(q, agg[f]):
                    v = "等於Polygon分時加總"
                elif near(q, d):
                    v = "等於Polygon日線"
                elif agg["low"] <= q <= agg["high"]:
                    v = "落在Polygon分時範圍內"
                else:
                    v = "落在範圍外"
                row[f] = v
                if f in it.get("unexp", ""):
                    tally[v] = tally.get(v, 0) + 1
        else:
            row["note"] = "Polygon 15 分取不到" if j is None else "Polygon 15 分為空"
            tally[row["note"]] = tally.get(row["note"], 0) + 1
        out.append(row)
    hf.add(BASE + "/result.json", json.dumps({"date": day, "items": out}, ensure_ascii=False, indent=1))
    hf.flush(".", "tmp_quote_ohl_check 結果")
    print("[臨時查證] 查 %d 支；解釋不了的那一項分類：%s" % (len(out), json.dumps(tally, ensure_ascii=False)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
