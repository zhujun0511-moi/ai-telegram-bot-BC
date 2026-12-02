"""
nightly_chain.py — 夜間收尾鏈（2026-10-05 用戶同意「GitHub 工作鏈式化」）

起因：每晚的歸檔／寫入各自靠 GitHub 排程時鐘，10-05 實測 GitHub 排程延遲最多 8 小時（Raw Writer
排 12:30 UTC 實際 20:38），且各時鐘彼此不知道 DC 盤後是否已寫完。改成「上一步完成才叫下一步」：

  DC 盤後 ALL_DONE ──dispatch──→ 本 workflow（trigger=dc）
      依序 dispatch 並等待完成：
        BC.p snapshot_daily → BC.p indicators_daily → BC.p commdata_daily → BC raw_writer_daily → BC.p bars_daily
      2026-10-06 改順序：bars_daily 新股票第一次建 h.csv 要讀 raw_writer 寫的 actions.csv（最近拆股日），
      原本 bars_daily 排第一、raw_writer 排最後 → 永遠讀到前一晚的，所以 bars_daily 移到 raw_writer 之後。
      同日改：某一步失敗**不再整條停**，後面照跑——五步裡只有 bars_daily 依賴 raw_writer，且它自己有
      「讀不到 actions.csv 就延後建檔」防呆；其餘互不依賴。有任何一步失敗，整條仍記 finished="failed"
      （凌晨保底排程照舊重跑整條）。✅ 10-06 實查重跑的安全性：snapshot／indicators／bars 有「今天跑過就跳過」
      的 marker（Archive_State）；commdata 按 cutoff 天生冪等（第二次刪 0）；raw_writer 沒有 marker，但
      merge_keep_existing「既有行優先、只補缺的」＝冪等，重跑只多花時間。（原說明「各有 marker」不準確。）
  凌晨保底排程（trigger=schedule）：DC 已完成、本鏈對該交易日卻沒跑完 → 自己啟動；否則直接結束

指揮放在公開 BC（Actions 免費）：等待期間只花 BC 的時間，不花 BC.p（私有、計費）的分鐘數。
跨倉庫 dispatch／查詢用 BC 既有 GH_TOKEN（CFET fan-out 同一把）；同倉庫用內建 GITHUB_TOKEN（yml 需 actions: write）。
結果寫 StockData.System_State{id:"nightly_chain"}（MongoDB_Standard_v3 已登記）；BC 每日健康報告「夜間鏈」段讀。
試跑（--dry-run）：把各工作的試跑參數一路傳下去（BC.p mode=dry_run、raw_writer write=0），整條鏈演練不寫資料。
⛔ 不印 token。Python 3.9 相容。
"""
import argparse
import datetime as dt
import os
import re
import sys
import time

import pytz

# 2026-10-16「唯一的門」：Mongo、GitHub API、dispatch 一律經 courier（權杖不離開門）。
from courier import mongo as M
from courier import github as GH

ET = pytz.timezone("US/Eastern")
POLL_S = 30
FIND_RUN_S = 180                      # dispatch 後最多等幾秒找到對應的 run
# (名稱, 倉庫別名, workflow 檔, 正式參數, 試跑參數, 單步上限分鐘)
STEPS = [
    # 2026-10-17：snapshot_daily 已移出夜間鏈（signal_snapshots 已廢，Jun 10-16 確認；BC.p 排程也已停）
    ("indicators_daily", "BCP", "indicators_daily.yml", {"mode": "full"}, {"mode": "dry_run"}, 45),
    ("commdata_daily",   "BCP", "commdata_daily.yml",   {"mode": "full"}, {"mode": "dry_run"}, 30),
    ("raw_writer_daily", "BC",  "raw_writer_daily.yml", {"write": "1"},   {"write": "0"},      165),
    ("bars_daily",       "BCP", "bars_daily.yml",       {"mode": "full"}, {"mode": "dry_run"}, 90),   # 要在 raw_writer 之後（讀 actions.csv）
    # 2026-11-18：考試庫週檔搬進回測庫（Jun 同意；沒有 sealed 的週就直接結束，只搬早於切點的週）
    ("exam_weekly_move", "BCP", "exam_weekly_move.yml", {"mode": "real"}, {"mode": "dry_run"}, 30),
    # 2026-11-29：停牌公告存 dataset（Jun「加入每日盤後鏈」；回看 10 個交易日，漏的自動補）
    ("halts_archive",    "BC",  "halts_archive.yml",    {"mode": "daily", "dry_run": "0"}, {"mode": "daily", "dry_run": "1"}, 30),
]


def _hm():
    return dt.datetime.now(ET).strftime("%H:%M")


def _log(m):
    print(f"[{dt.datetime.now(ET).strftime('%H:%M:%S ET')}] {m}", flush=True)


def _repos():
    return GH.chain_repos()


def latest_done_date():
    """DC 盤後最近一次完成的交易日（System_State{id:global} 的 after_hours_done_{date}=True 中最大者）。"""
    g = M.find_one("StockData", "System_State", {"id": "global"}) or {}
    dates = [k[len("after_hours_done_"):] for k, v in g.items()
             if k.startswith("after_hours_done_") and v and re.fullmatch(r"\d{4}-\d{2}-\d{2}", k[len("after_hours_done_"):])]
    return max(dates) if dates else None


def find_run(repo, wf, alias, since_utc):
    """找 dispatch 之後建立的那個 run（逐字搬到 courier/github.find_run）。"""
    return GH.find_run(repo, wf, alias, since_utc, FIND_RUN_S, _log)


def wait_run(repo, run_id, alias, limit_min):
    """等 run 結束（逐字搬到 courier/github.wait_run）。"""
    return GH.wait_run(repo, run_id, alias, limit_min, POLL_S, _log)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--trigger", default="manual")         # dc／schedule／manual
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--if-needed", action="store_true")    # 保底排程用：DC 未完成或本鏈已跑完就結束
    a = ap.parse_args()

    M.configure(strict=True)   # 原寫法 os.environ["MONGO_URI"]（缺就 KeyError）
    date = latest_done_date()
    prev = M.find_one("StockData", "System_State", {"id": "nightly_chain"}) or {}
    if a.if_needed:
        if not date:
            _log("DC 盤後沒有任何完成紀錄 → 結束")
            return 0
        if prev.get("date") == date and prev.get("finished") == "done" and not prev.get("dry_run"):
            _log(f"{date} 的夜間鏈已完成（{prev.get('finished_at')}）→ 保底排程結束")
            return 0
        if prev.get("date") == date and prev.get("finished") is None and not prev.get("dry_run"):
            _log(f"{date} 的夜間鏈正在跑（{prev.get('trigger')} 觸發）→ 保底排程不重複啟動")
            return 0

    repos = _repos()
    if not repos["BCP"] or not GH.chain_has_token("BCP") or not GH.chain_has_token("BC"):
        _log("❌ 缺 CFET_REPO／GH_TOKEN／GITHUB_TOKEN，無法執行")
        return 1

    rec = {"id": "nightly_chain", "date": date, "trigger": a.trigger, "dry_run": a.dry_run,
           "started_at": dt.datetime.now(dt.timezone.utc), "finished": None, "finished_at": None,
           "steps": [{"name": n, "repo": "BC.p" if al == "BCP" else "BC", "run_id": None, "start": None,
                      "end": None, "conclusion": "not_started"} for n, al, *_ in STEPS]}

    def save():
        M.update_one("StockData", "System_State", {"id": "nightly_chain"}, {"$set": rec}, upsert=True)

    save()
    _log(f"夜間鏈開始：交易日 {date}｜觸發 {a.trigger}｜{'試跑' if a.dry_run else '正式'}")
    failed = []
    for i, (name, alias, wf, inp_real, inp_dry, limit) in enumerate(STEPS):
        step = rec["steps"][i]
        repo = repos[alias]
        since = dt.datetime.now(dt.timezone.utc).replace(microsecond=0) - dt.timedelta(seconds=5)
        step["start"] = _hm()
        ok = GH.dispatch_chain_step(wf, alias, repo, inp_dry if a.dry_run else inp_real)
        if not ok:
            step["conclusion"] = "dispatch_failed"
        else:
            run_id = find_run(repo, wf, alias, since)
            step["run_id"] = run_id
            save()
            step["conclusion"] = wait_run(repo, run_id, alias, limit) if run_id else "run_not_found"
        step["end"] = _hm()
        save()
        _log(f"{name}：{step['conclusion']}（{step['start']}→{step['end']}）")
        if step["conclusion"] != "success":
            failed.append(name)
            _log(f"⚠️ {name} 失敗，繼續跑後面各步（各步互不依賴；bars_daily 讀不到 actions.csv 會自己延後建檔）")
    # 2026-12-02 補抓站（Jun「做成常備的部分」）：只觸發、不等——有排隊需求時可能跑好幾小時，不佔本鏈時限；
    # 排在所有步驟之後，TWELVE_KEY 才不會和 raw_writer 搶每分鐘額度。前面有步驟失敗也照樣觸發。
    rec["repair_fetch"] = ("dispatched" if GH.dispatch_chain_step(
        "repair_fetch.yml", "BC", repos["BC"], {"dry_run": "1" if a.dry_run else "0"}) else "dispatch_failed")
    _log(f"補抓站：{rec['repair_fetch']}（不等結果）")
    if failed:
        rec["finished"], rec["finished_at"] = "failed", _hm()
        save()
        _log(f"⛔ 夜間鏈結束，失敗：{'、'.join(failed)}（凌晨保底排程會重跑；各步重跑皆安全）")
        return 1
    rec["finished"], rec["finished_at"] = "done", _hm()
    save()
    _log("✅ 夜間鏈全部完成")
    return 0


if __name__ == "__main__":
    sys.exit(main())
