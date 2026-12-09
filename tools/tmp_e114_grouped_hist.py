"""臨時工具（2026-12-08 Jun「同意」；本地 ADR-091；工單 local-fetch_request-mpq_daily_e114；用完即刪）。

抓 E114 日期中免費方案拿得到的 5 天 Polygon 全市場日線（adjusted=false），
寫 dataset `_daily_ref/polygon_grouped_hist/<日>.parquet`（欄位同 `_daily_ref/polygon_grouped/`）＋同目錄 manifest.json。
登記：MongoDB_Standard_v3「2026-12-08 登記（polygon_grouped_hist）」。公開 repo：日誌只印數量。
"""
import datetime as dt
import hashlib
import io
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd  # noqa: E402

from courier import keys  # noqa: E402
from courier.dataset import RawHF  # noqa: E402
from courier.polygon import RawPolygon, has_key  # noqa: E402

BASE = "_daily_ref/polygon_grouped_hist"
DATES = ["2025-03-04", "2025-04-08", "2025-07-23", "2026-03-30", "2026-03-31"]
MIN_ROWS = 5000


def main():
    if not has_key():
        print("沒有 POLYGON_KEY")
        return 1
    repo = keys.env_strip("HF_REPO_ID") or "zhujun0511-AI/ai-telegram-bot-dataset"
    hf = RawHF(write=True, repo=repo, written_by="BC tmp_e114_grouped_hist（臨時）")
    old = hf.read(BASE + "/manifest.json")
    man = json.loads(old) if old else {"kind": "polygon_grouped_hist", "adjusted": False,
                                       "note": "Polygon 全市場日線（歷史日期），交付本地端作 MPQ 修補（ADR-091）",
                                       "files": {}}
    pg = RawPolygon(print)
    ok = 0
    for day in DATES:
        g = pg.grouped_raw(day)
        rows = [dict(polygon_ticker=r["T"], date=day, open=r.get("o"), high=r.get("h"), low=r.get("l"),
                     close=r.get("c"), volume=r.get("v")) for r in ((g or {}).get("results") or []) if r.get("T")]
        if len(rows) < MIN_ROWS:
            print("[臨時] %s：取不到或筆數不足（%d）" % (day, len(rows)))
            continue
        buf = io.BytesIO()
        pd.DataFrame(rows).to_parquet(buf, index=False)
        b = buf.getvalue()
        hf.add("%s/%s.parquet" % (BASE, day), b)
        man["files"]["%s.parquet" % day] = {"sha256": hashlib.sha256(b).hexdigest(), "rows": len(rows),
                                             "fetched_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}
        ok += 1
        print("[臨時] %s：%d 筆" % (day, len(rows)))
    man["updated_at"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    if ok:
        hf.add(BASE + "/manifest.json", json.dumps(man, ensure_ascii=False, indent=1))
        hf.flush(".", "polygon_grouped_hist：E114 歷史日期 Polygon 全市場日線（ADR-091）")
    print("[臨時] 完成 %d／%d 天" % (ok, len(DATES)))
    return 0 if ok == len(DATES) else 1


if __name__ == "__main__":
    sys.exit(main())
