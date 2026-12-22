"""
actions_minutes_watch.py — GitHub Actions 私有 repo 分鐘用量監測（2026-09-23 新增）

背景：BC.p(私有 repo)的 Actions 吃計費分鐘，2026-09-23 因本月額度用盡被 GitHub
擋下（job "was not started"）、**事前完全無預警**、整批歸檔 job 靜默失敗。此腳本
每日在 BC(公開/免費)跑一次，估算受監測私有 repo 本計費週期已用分鐘，接近上限就
Telegram 告警，避免再度無聲撞牆。

資料來源（雙保險，自動降級）：
  1. 帳號 billing API（GH_TOKEN 有 user/billing scope 時）＝權威值（含 included/已用/付費）
  2. 退回：加總各私有 repo 的 run 時長（每 run round up 到整分鐘，近似 GitHub 計費）

env：
  GH_TOKEN          讀 run/billing 的 PAT（BC 現有 secret；跨 repo 讀 BC.p 需 repo scope）
  COMM_HUB_URL      告警出口（BC 現有；經 tasks/outbound.notify）
  MINUTES_LIMIT     免費額度（Free 2000 / Pro 3000；預設 2000。billing API 可用時以其 included 為準）
  WARN_PCT          警戒百分比（預設 0.75）
  BILLING_RESET_DAY 帳單週期重置日 1-28（預設 1；僅退回估算用，不知道就填 1）
  WATCH_REPOS       監測的私有 repo，逗號分（預設 zhujun0511-moi/ai-telegram-bot-BC.p）
  ALWAYS_NOTIFY     "1"=每次都推當日用量（預設只在超警戒/疑似被擋才推）

Python 3.9 兼容。
"""
import os
import sys
import math
import datetime as dt

# 2026-10-16「唯一的門」：GitHub API、Mongo、外部探測、通知一律經 courier（權杖不離開門）。
from courier import github as GH
from courier import mongo as M
from courier import keys
from courier.outbound import probe_comm_hub

try:                       # Windows GBK 主控台印 emoji 會崩；GitHub runner 本就 UTF-8
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass



# _token／_headers／try_billing_api 已逐字搬到 courier/github（2026-10-16）


def cycle_start(reset_day: int) -> dt.date:
    """本計費週期起點(UTC date)。今天日>=reset_day→本月reset_day；否則上月reset_day。"""
    today = dt.datetime.now(dt.timezone.utc).date()
    rd = max(1, min(28, reset_day))
    if today.day >= rd:
        return today.replace(day=rd)
    first = today.replace(day=1)
    prev_last = first - dt.timedelta(days=1)
    return prev_last.replace(day=rd)


def _iter_runs(repo: str, since_date: dt.date):
    """yield repo 在 since_date(含)之後建立的 workflow run（逐字搬到 courier/github.iter_runs）。"""
    return GH.iter_runs(repo, since_date)


def sum_run_minutes(repo: str, since_date: dt.date):
    """加總 repo 自 since_date 的 run 計費分鐘（每 run round up 整分鐘）。回 (minutes, n_runs)。"""
    total, n = 0, 0
    for run in _iter_runs(repo, since_date):
        started = run.get("run_started_at") or run.get("created_at")
        updated = run.get("updated_at")
        if not (started and updated):
            continue
        try:
            t0 = dt.datetime.fromisoformat(started.replace("Z", "+00:00"))
            t1 = dt.datetime.fromisoformat(updated.replace("Z", "+00:00"))
        except Exception:
            continue
        secs = max(0, (t1 - t0).total_seconds())
        total += int(math.ceil(secs / 60.0))   # GitHub 按整分鐘計費、每 job round up
        n += 1
    return total, n


def detect_block(repo: str):
    """疑似已被擋：最近 15 個 run 裡，有 >=2 個 failure 且時長 <90s（job 根本沒起）。
    回 (suspected: bool, sample: list[str])。"""
    since = dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=3)
    fast_fail = []
    cnt = 0
    for run in _iter_runs(repo, since):
        cnt += 1
        if cnt > 15:
            break
        if run.get("conclusion") != "failure":
            continue
        started = run.get("run_started_at") or run.get("created_at")
        updated = run.get("updated_at")
        try:
            t0 = dt.datetime.fromisoformat(started.replace("Z", "+00:00"))
            t1 = dt.datetime.fromisoformat(updated.replace("Z", "+00:00"))
            secs = (t1 - t0).total_seconds()
        except Exception:
            continue
        if secs < 90:
            fast_fail.append(f"{run.get('name','?')}({int(secs)}s)")
    return (len(fast_fail) >= 2, fast_fail[:5])


GCP_STALE_HOURS   = 26          # VM 回報超過此時數未更新＝視為未回報
# GCP_PROBE_URL（comm-hub 根網址）已搬到 courier/outbound.probe_comm_hub（2026-10-16）
MONGO_LIMIT_MB    = 512         # Atlas M0 儲存上限，滿了會拒絕寫入
MONGO_WARN_PCT    = 0.75
MONGO_DBS         = ("StockData", "CommData", "FractalRadar")


def gcp_section(mongo_client):
    """（2026-10-02）讀 VM 每日回報 StockData.System_State{id:gcp_vm_usage}。回 (lines, alarm)。
    VM 掛了＝這筆不會更新 → 報「未回報」＋外部探測 comm-hub（報告由 GitHub 發，VM 死了也收得到）。"""
    lines, alarm = [], False
    doc = M.find_one("StockData", "System_State", {"id": "gcp_vm_usage"})
    now = dt.datetime.now(dt.timezone.utc)
    rep = (doc or {}).get("reported_at")
    if isinstance(rep, dt.datetime) and rep.tzinfo is None:
        rep = rep.replace(tzinfo=dt.timezone.utc)
    age_h = max(0.0, (now - rep).total_seconds() / 3600) if isinstance(rep, dt.datetime) else None
    if age_h is None or age_h > GCP_STALE_HOURS:
        alarm = True
        code = probe_comm_hub()   # 原 requests.get(GCP_PROBE_URL, timeout=15)，逐字搬進門
        lines.append(f"🔴 VM 未回報（上次 {rep.strftime('%m-%d %H:%M UTC') if rep else '從無'}）"
                     f"｜外部探測 comm-hub：{code}")
        if not doc:
            return lines, alarm
    else:
        lines.append(f"回報時間 {rep.strftime('%m-%d %H:%M UTC')}（{age_h:.0f} 小時前）")

    free = doc.get("egress_free_mb") or 1024
    proj = doc.get("egress_month_projected_mb")
    if doc.get("vnstat_ok"):
        flag = ""
        if proj is not None and proj >= free:
            flag = "⚠️ 超過免費額度（超出部分約 0.12 美元/GB）"
            alarm = True
        lines.append(f"出站流量：昨天 {doc.get('egress_yesterday_mb')}MB｜本月 {doc.get('egress_month_mb')}MB"
                     f"｜月底推估 {proj}MB / 免費 {free}MB {flag}".rstrip())
    else:
        alarm = True
        lines.append(f"⚠️ 流量讀取失敗：{doc.get('vnstat_error')}")

    svc = doc.get("services") or {}
    bad = [k for k, v in svc.items() if v != "active"]
    if bad:
        alarm = True
    lines.append("服務：" + "、".join(f"{k} {'✅' if v == 'active' else '❌' + v}" for k, v in svc.items()))
    mem_av, disk = doc.get("mem_available_mb"), doc.get("disk_used_pct")
    if (mem_av is not None and mem_av < 100) or (disk is not None and disk >= 85):
        alarm = True
    lines.append(f"記憶體可用 {mem_av}/{doc.get('mem_total_mb')}MB｜交換區 {doc.get('swap_used_mb')}MB"
                 f"｜硬碟 {disk}%｜開機 {doc.get('uptime_days')} 天")
    return lines, alarm


def mongo_section(mongo_client):
    """（2026-10-02）Atlas M0 用量（dataSize+indexSize 加總）vs 512MB。回 (lines, alarm)。"""
    total, parts = 0.0, []
    for name in MONGO_DBS:
        try:
            st = M.db_stats(name)
            mb = (st.get("dataSize", 0) + st.get("indexSize", 0)) / 1024 / 1024
            total += mb
            parts.append(f"{name} {mb:.0f}")
        except Exception as e:
            parts.append(f"{name} 讀取失敗({type(e).__name__})")
    pct = total / MONGO_LIMIT_MB
    alarm = pct >= MONGO_WARN_PCT
    head = "🔴" if alarm else "🟢"
    return [f"{head} 已用 {total:.0f}/{MONGO_LIMIT_MB}MB（{pct*100:.0f}%｜警戒 {int(MONGO_WARN_PCT*100)}%，滿了會拒絕寫入）",
            "（" + "、".join(parts) + " MB）"], alarm


_D_GATE_LABEL = {
    "stale_latest_skip":                "⏭️ 沒有當日日線、當晚未算指標（TD 未發布）",
    "blocked":                          "⛔ 被擋未寫（保留舊值，請查）",
    "trimmed_but_shrink_guard_skipped": "⚠️ 剪齊後疑截斷（保留舊值，請查）",
    "trimmed_too_short":                "🆕 剪齊後不足 20 根（新上市）",
    "trimmed_to_list_date":             "✂️ 自動剪齊上市日（已寫入）",
}


def _lag(ref_dates, d):
    """d 落後基準幾個交易日（d 為空＝視為落後整個窗口）。"""
    if not d:
        return len(ref_dates)
    return sum(1 for x in ref_dates if x > str(d)[:10])


def freshness_section(mongo_client):
    """
    （2026-10-02）資料新鮮度：所有「該每天更新」的東西有沒有跟上基準交易日（SPY 最新日線）。
    起因：這幾週的問題幾乎都是「停了／壞了卻沒通知」——日線被閘門擋、AVB/EQR 下市、
    Key Level 自 09-23 凍結、盤中 CFET 摘要轉播過期資料。回 (lines, alarm)。
    """
    import stale_bars_watch as S
    sd = None   # 2026-10-16：資料庫物件不再外發
    ref_dates = S.ref_trading_dates(sd)
    if not ref_dates:
        return ["🔴 基準 SPY 無日線，無法判斷新鮮度"], True
    ref = ref_dates[0]
    full = S.full_set(sd)
    delisted = {d["ticker"].upper() for d in M.find("StockData", "Ticker_Identity", {"delisted": True}, {"ticker": 1})}
    live = [t for t in full if t not in delisted]
    lines, alarm = [f"基準交易日 {ref}（SPY 最新日線）｜清單 {len(full)} 支"], False

    # ① 日線停更（原 stale_bars_watch）
    sl, sa = S.stale_section(sd, ref_dates, full)
    lines += sl
    alarm = alarm or sa

    # ② 指標（扁平 Indicators 每票最新日）
    ind = {r["_id"]: r["d"] for r in M.aggregate("StockData", "Indicators", [
        {"$match": {"ticker": {"$in": live}}},
        {"$group": {"_id": "$ticker", "d": {"$max": "$date"}}}])}
    behind = sorted(t for t in live if _lag(ref_dates, ind.get(t)) >= 1)
    if behind:
        alarm = True
        lines.append(f"⚠️ 指標未更新到 {ref}：{len(behind)} 支（" + "、".join(behind[:15])
                     + (" …" if len(behind) > 15 else "") + "）")
    else:
        lines.append(f"✅ 指標：全部更新到 {ref}")

    # ③ Key Level（2026-10-02 起由 DC after_hours 計算）
    kl = {d["ticker"]: d.get("trading_date") for d in M.find(
        "StockData", "Bars", {"period": "KEY_LEVELS", "ticker": {"$in": live}}, {"ticker": 1, "trading_date": 1})}
    kl_behind = sorted(t for t in live if _lag(ref_dates, kl.get(t)) >= 1)
    kl_newest = max((v for v in kl.values() if v), default=None)
    # 無擺動點資料的年輕股本來就不會有 KL → 只在「整體落後」或「多數落後」時亮燈
    if kl_newest is None or _lag(ref_dates, kl_newest) >= 1:
        alarm = True
        lines.append(f"🔴 關鍵位（Key Level）停在 {kl_newest or '無資料'}，未更新到 {ref}")
    elif len(kl_behind) > max(10, len(live) * 0.05):
        alarm = True
        lines.append(f"⚠️ 關鍵位：{len(kl_behind)} 支未更新到 {ref}（" + "、".join(kl_behind[:15]) + " …）")
    else:
        lines.append(f"✅ 關鍵位：更新到 {ref}（未更新 {len(kl_behind)} 支，多為無擺動點的新股）")

    # ④ 新版 CFET 觀察名單（BC.p setup_scan → FractalRadar.Watchlist）
    wl = M.find_one("FractalRadar", "Watchlist", {"_id": "current"}, {"date": 1, "watchlist": 1})
    wl_date = (wl or {}).get("date")
    if _lag(ref_dates, wl_date) >= 1:
        alarm = True
        lines.append(f"🔴 CFET 觀察名單停在 {wl_date or '無資料'}，未更新到 {ref}")
    else:
        lines.append(f"✅ CFET 觀察名單：{wl_date}（{len((wl or {}).get('watchlist') or [])} 支）")

    # ⑤ dataset 列表內實際價（BC raw_writer，2026-10-02）：每日執行狀態＋首次補史進度
    rw = M.find_one("StockData", "System_State", {"id": "raw_writer_status"})
    if not rw:
        alarm = True
        lines.append("⚠️ 列表內實際價（raw_writer）：尚無執行紀錄")
    else:
        run_at = rw.get("run_at")
        if isinstance(run_at, dt.datetime) and run_at.tzinfo is None:
            run_at = run_at.replace(tzinfo=dt.timezone.utc)
        age_h = (dt.datetime.now(dt.timezone.utc) - run_at).total_seconds() / 3600 if isinstance(run_at, dt.datetime) else 999
        seed = f"補史 {rw.get('seeded_total')}/{rw.get('universe')}"
        errs = rw.get("errors") or []
        newest_lag = _lag(ref_dates, rw.get("d_raw_newest_min")) if rw.get("d_raw_newest_min") else 0
        if age_h > 30:
            alarm = True
            lines.append(f"🔴 列表內實際價（raw_writer）{age_h:.0f} 小時未執行（{seed}）")
        elif newest_lag >= 2 or len(errs) > 5:
            alarm = True
            lines.append(f"⚠️ 列表內實際價：{seed}｜最舊一支只到 {rw.get('d_raw_newest_min')}｜錯誤 {len(errs)} 筆（"
                         + "；".join(errs[:3]) + "）")
        else:
            tail = f"｜TD 缺日未補 {len(rw.get('gaps_unfilled') or [])} 支" if rw.get("gaps_unfilled") else ""
            lines.append(f"✅ 列表內實際價：{seed}（待補 {rw.get('pending_seed')}）｜今日追加 {rw.get('appended')} 支"
                         f"｜補缺日 {rw.get('gap_filled', 0)}{tail}" + (f"｜錯誤 {len(errs)} 筆" if errs else ""))

    # ⑥ TD 定稿閘門（BC td_ready_gate，2026-10-02）：昨晚 TD 何時定稿、何時觸發 DC、DC 何時跑完
    g = M.find_one("StockData", "System_State", {"id": "td_ready_gate"})
    if not g or (g.get("date") or "") < ref:
        alarm = True
        lines.append(f"🔴 定稿閘門：{ref} 沒有執行紀錄（最後一次 {(g or {}).get('date') or '無'}；DC 只能靠 23:00 保底觸發）")
    else:
        fin, reason = g.get("finished"), g.get("ready_reason")
        txt = (f"定稿閘門 {g.get('date')}：TD 定稿 {g.get('ready_at') or '—'}"
               f"（{'穩定' if reason == 'stable' else '保底強制' if reason == 'deadline' else '晚啟動直接觸發' if reason == 'late_start' else reason or '—'}）"
               f"｜觸發 DC {g.get('triggered_at') or '—'}｜DC 完成 {g.get('done_at') or '—'}"
               f"｜續打 {g.get('retriggers', 0)} 次｜查詢 {g.get('polls', 0)} 次")
        if fin in ("done", "already_done", "holiday") and reason != "deadline" and not g.get("dry_run"):
            lines.append("✅ " + txt)
        else:
            alarm = True
            lines.append(f"⚠️ {txt}｜結果 {fin}" + ("（試跑）" if g.get("dry_run") else ""))

    # ⑥b 夜間收尾鏈（BC nightly_chain，2026-10-05）：DC 盤後完成 → BC.p snapshot/indicators/commdata → BC raw_writer
    #    → BC.p bars（2026-10-06 改順序；某步失敗不再整條停 → 列出全部失敗的步驟）
    ch = M.find_one("StockData", "System_State", {"id": "nightly_chain"})
    if not ch or (ch.get("date") or "") < ref:
        alarm = True
        lines.append(f"⚠️ 夜間鏈：{ref} 沒有執行紀錄（最後一次 {(ch or {}).get('date') or '無'}；各歸檔靠原排程保底）")
    else:
        _mark = {"success": "✅", "not_started": "·"}
        seq = "→".join(f"{(st.get('name') or '?').replace('_daily', '')}{_mark.get(st.get('conclusion'), '❌')}"
                       for st in (ch.get("steps") or []))
        sa = ch.get("started_at")
        if isinstance(sa, dt.datetime):
            if sa.tzinfo is None:
                sa = sa.replace(tzinfo=dt.timezone.utc)
            from zoneinfo import ZoneInfo   # 自動處理夏令／冬令
            sa = sa.astimezone(ZoneInfo("America/New_York")).strftime("%H:%M")
        txt = (f"夜間鏈 {ch.get('date')}（{ch.get('trigger')} 觸發 {sa or '—'}→{ch.get('finished_at') or '—'}）：{seq}")
        if ch.get("finished") == "done" and not ch.get("dry_run"):
            lines.append("✅ " + txt)
        else:
            alarm = True
            bad = [st for st in (ch.get("steps") or []) if st.get("conclusion") not in ("success", "not_started")]
            where = ("｜失敗：" + "、".join(f"{st.get('name')}（{st.get('conclusion')}）" for st in bad)) if bad else ""
            lines.append(f"⚠️ {txt}｜結果 {ch.get('finished') or '進行中'}{where}" + ("（試跑）" if ch.get("dry_run") else ""))

    # ⑦ DC 日線閘門（基準交易日的自動剪齊／被擋；原 DC after_hours 單獨通知併入此處）
    last = {}
    for d in M.find("StockData", "Validation_Log", {"context": "dc_daily_d_gate", "trading_date": ref},
                    {"problems": 1}, sort=("run_at", 1)):
        for p in d.get("problems") or []:
            if p.get("ticker"):
                last[p["ticker"]] = p
    if last:
        groups = {}
        for tk, p in sorted(last.items()):
            groups.setdefault(p.get("action", "?"), []).append(p)
        for action in list(_D_GATE_LABEL) + [a for a in groups if a not in _D_GATE_LABEL]:
            ps = groups.get(action) or []
            if not ps:
                continue
            if action != "trimmed_to_list_date":
                alarm = True
            if action == "blocked":
                items = "、".join(f"{p['ticker']}({','.join(p.get('codes') or [])})" for p in ps)
            else:
                items = "、".join(f"{p['ticker']}({p.get('n_before')}→{p.get('n_after')})" for p in ps)
            # 2026-12-22 Jun：會拉紅燈的一律 🔴 開頭（原全用 🧪，內文看不出紅燈在哪）；剪齊上市日只是自動修正，保持 🧪
            mark = "🧪" if action == "trimmed_to_list_date" else "🔴"
            lines.append(f"{mark} 日線閘門 {_D_GATE_LABEL.get(action, action)} {len(ps)} 支：{items}")
    return lines, alarm


# ══ 2026-12-11 數據認證段（Jun「認證 補抓之類的情況合併進去」＋「兩件都開工」）══════════════
# 只用 GitHub runs＋Mongo（本 workflow 沒有 HF 權杖、workflow 不動）；公開日誌：只印數量與需求簡稱，不印代號、不印價格。
CERT_REPO = os.getenv("GITHUB_REPOSITORY") or "zhujun0511-moi/ai-telegram-bot-BC"
CERT_WF = (("每日認證", "Daily Cert"), ("補抓站", "Repair Fetch"), ("Polygon 工人", "Polygon Worker"))
CERT_STALE_H = 26          # 超過這麼久沒有一次執行＝沒跑（三者都是每天至少一次）
CERT_JOB = "datacenter-cert_repair"


def _et(iso):
    from zoneinfo import ZoneInfo
    return dt.datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(ZoneInfo("America/New_York"))


def _short_job(jid):
    return str(jid).split("fetch_request-")[-1]


def cert_section(_mc, runs=None, now=None):
    """回 (lines, alarm)。runs＝GitHub run 清單（新到舊；None＝即時讀近 2 天）。"""
    now = now or dt.datetime.now(dt.timezone.utc)
    if runs is None:
        runs = list(GH.iter_runs(CERT_REPO, (now - dt.timedelta(days=2)).date()))
    lines, alarm = [], False
    for label, prefix in CERT_WF:
        mine = [r for r in runs if str(r.get("name") or "").startswith(prefix)]
        if not mine:
            lines.append(f"🔴 {label}：近 2 天沒有執行紀錄")
            alarm = True
            continue
        r = mine[0]
        t = _et(r.get("created_at"))
        concl = r.get("conclusion") or r.get("status") or "?"
        mark = {"success": "✅", "failure": "🔴", "cancelled": "⚠️"}.get(concl, "⏳")
        age_h = (now - t.astimezone(dt.timezone.utc)).total_seconds() / 3600
        txt = f"{mark} {label}：最近一次 {t:%m-%d %H:%M} ET {concl}"
        fails = sum(1 for x in mine if (now - _et(x["created_at"]).astimezone(dt.timezone.utc)).total_seconds() < 86400
                    and x.get("conclusion") == "failure")
        if fails:
            txt += f"（近 24 小時失敗 {fails} 次）"
            if mark == "✅":
                txt = "⚠️" + txt[1:]
        if concl == "failure" or fails:
            alarm = True
        if age_h > CERT_STALE_H:
            txt += f"｜⚠️ 已 {age_h:.0f} 小時沒跑"
            alarm = True
        lines.append(txt)
    # 補抓站需求：評理（內部）＋其他進行中的需求
    cnt = {}
    for d in M.find("CommData", "FetchItems", {}, {"job": 1, "status": 1}):
        k = (d.get("job"), d.get("status"))
        cnt[k] = cnt.get(k, 0) + 1
    cj_pend = cnt.get((CERT_JOB, "pending"), 0)
    cj_wait = sum(v for (j, s), v in cnt.items() if j == CERT_JOB and s != "pending")
    lines.append(f"評理：待抓 {cj_pend} 項、已抓等評理 {cj_wait} 項")
    for j in M.find("CommData", "FetchJobs", {"status": "running", "internal": {"$ne": True}}, {"_id": 1}):
        left = cnt.get((j["_id"], "pending"), 0)
        lines.append(f"補抓需求 {_short_job(j['_id'])}：剩 {left} 筆")
    # Polygon 工人
    pc = {}
    for d in M.find("CommData", "PolygonTasks", {"type": "task"}, {"status": 1}):
        pc[d.get("status")] = pc.get(d.get("status"), 0) + 1
    stt = (M.find_one("StockData", "System_State", {"id": "polygon_chain"}) or {}).get("last_stats") or {}
    ptxt = f"Polygon 待辦：未做 {pc.get('pending', 0)}、失敗 {pc.get('failed', 0)}"
    if stt:
        ptxt += f"｜上一棒完成 {stt.get('done', 0)}、合併提交 {stt.get('commits', '-')} 次"
        if stt.get("flush_failed"):
            ptxt += f"、⚠️ 提交失敗 {stt['flush_failed']} 件"
    if pc.get("failed") or stt.get("flush_failed"):
        ptxt = "🔴 " + ptxt
        alarm = True
    lines.append(ptxt)
    qtxt, qa = queue_line(stt)
    if qtxt:
        lines.append(qtxt)
        alarm = alarm or qa
    sl, sa = cert_state_lines(M.find_one("StockData", "System_State", {"id": "daily_cert"}),
                              M.find_one("StockData", "System_State", {"id": "repair_arbiter"}))
    lines += sl
    ll, la = listing_state_lines(M.find_one("StockData", "System_State", {"id": "listing_events"}))
    lines += ll
    return lines, alarm or sa or la


def queue_line(stt):
    """2026-12-13（Jun「工人要清楚單子是有層級的……有明確的排隊機制」「照這樣定」）：Polygon 工人三級排隊摘要 → (行, 是否紅燈)。
    L1 過了 due_by 還沒做＝排隊塞住 → 紅燈；L2 等再久都不亮燈，只顯示最久等幾天。舊版工人沒寫 queue → 不顯示。"""
    q = (stt or {}).get("queue")
    if not q:
        return None, False
    txt = "Polygon 排隊：L0 立刻 %d｜L1 當天 %d｜L2 有空 %d" % (q.get("l0", 0), q.get("l1", 0), q.get("l2", 0))
    if q.get("l2"):
        txt += "（最久等 %d 天）" % q.get("l2_oldest_days", 0)
    if q.get("l1_overdue"):
        return "🔴 " + txt + "；L1 過了截止時間未做 %d 件" % q["l1_overdue"], True
    return txt, False


def listing_state_lines(doc):
    """2026-12-13（本地端工單 OGN；Jun「照範圍開工」）：上市事件寫進 System_State 的數量摘要 → (lines, alarm)。
    交易對帳（超過閾值、新報、查無原因）＋待出身份附件積壓。只有計數，不含代號。對帳失敗才拉紅燈。"""
    if not doc:
        return ["上市事件摘要：還沒有紀錄（新代碼首跑後才有）"], False
    lines, alarm = [], False
    r = doc.get("recon") or {}
    if r.get("error"):
        lines.append("🔴 交易對帳失敗（%s），最近一次 %s" % (r["error"], _hm(doc.get("last_run_at"))))
        alarm = True
    elif r:
        bc = r.get("by_cause") or {}
        un = bc.get("unexplained", 0)
        txt = "交易對帳（到 %s）：超過閾值 %s 支、今天新報 %s 支" % (r.get("last_day") or "?", r.get("flagged", 0), r.get("new_events", 0))
        if un:                       # 12-13 回測：平均每天約 1 支（多為冷門股暫時沒成交），只標 ⚠️、不拉紅燈
            txt = "⚠️ " + txt + "，其中查無原因 %d 支" % un
        lines.append(txt)
    p = doc.get("pending_attachment") or {}
    if p.get("error"):
        lines.append("⚠️ 待出身份附件：讀取失敗（%s）" % p["error"])
    elif p:
        tot = p.get("total", 0)
        if tot:
            lines.append("⚠️ 待出身份附件 %d 筆（%s；最早 %s 報）" % (tot, _kv(p.get("by_kind")), p.get("oldest") or "?"))
        else:
            lines.append("待出身份附件：0")
    return lines, alarm


def _hm(iso):
    """美東 ISO 字串 → 'MM-DD HH:MM'；格式不對原樣回。"""
    s = str(iso or "")
    return "%s %s" % (s[5:10], s[11:16]) if len(s) >= 16 else (s or "?")


def _kv(d):
    return "、".join("%s %s" % (k, v) for k, v in sorted((d or {}).items(), key=lambda x: -(x[1] or 0)
                                                      if isinstance(x[1], (int, float)) else 0)) or "無"


def cert_state_lines(dc, ra):
    """2026-12-12：讀認證／評理寫進 System_State 的數量摘要 → (lines, alarm)。只有計數，不含代號、價格。"""
    lines, alarm = [], False
    if not dc:
        lines.append("每日認證摘要：還沒有紀錄（新代碼首跑後才有）")
    else:
        ok = dc.get("last_ok") or {}
        if dc.get("target_uploaded") is False or ("target_uploaded" not in dc and dc.get("last_status") == "not_yet"):
            lines.append("⚠️ 每日認證：%s 的表本地尚未交（最近一次 %s 檢查；最後成功 %s）" % (
                dc.get("target") or dc.get("last_date"), _hm(dc.get("last_run_at")), ok.get("date") or "無"))
        if dc.get("backlog"):                      # 2026-12-12 多日補傳：還有幾天待認證（接力中）
            lines.append("⏳ 每日認證：還有 %s 天待認證（接力中%s）" % (
                dc["backlog"], "，%s 第 %s 棒" % (dc.get("relay_date"), dc.get("relays")) if dc.get("relays") else ""))
        if ok:
            rp = ok.get("repair") or {}
            lines.append("每日認證 %s：Polygon 偏差參考 %s 列；類別 %s" % (
                ok.get("date"), ok.get("polygon_ref_rows", "-"), _kv(ok.get("categories"))))
            lines.append("待修清單：未結 %s／累計 %s（當晚新增 %s、關閉 %s、套用評理 %s）" % (
                rp.get("open", "-"), rp.get("total", "-"), rp.get("added", "-"), rp.get("closed", "-"),
                rp.get("verdicts_applied", "-")))
    pf = (dc or {}).get("pg_format")             # 2026-12-14 Polygon 時間戳格式檢查（MongoDB_Standard「之四」）
    if pf:
        dly, wk = pf.get("daily") or {}, pf.get("weekly") or {}
        if pf.get("ok") is False:
            lines.append("🔴 Polygon 時間戳格式異常（%s）：日線 %s 列中不認得 %s、日期不符 %s；週線不認得 %s 根——"
                         "先停用 Polygon 寫入、查公告（雷區 2026-12-14）" % (
                             pf.get("date"), dly.get("rows", "-"), dly.get("unknown", "-"), dly.get("wrong_date", "-"),
                             wk.get("unknown", "-")))
            alarm = True
        elif wk.get("error"):
            lines.append("⚠️ Polygon 時間戳格式（%s）：日線正常；週線檢查取不到" % pf.get("date"))
    if not ra:
        lines.append("評理摘要：還沒有紀錄（新代碼首跑後才有）")
    else:
        pr, jd = ra.get("prepare") or {}, ra.get("judge") or {}
        lines.append("評理 %s：排 %s 項、約 %s credits、Polygon 工作 %s 件、改用認證參考 %s 天次、排不下 %s 列" % (
            _hm(ra.get("last_run_at")), pr.get("items", "-"), pr.get("credits", "-"), pr.get("pg_tasks", "-"),
            pr.get("pg_ref", "-"), pr.get("waiting", "-")))
        lines.append("評理結果 %s 筆（%s）；等輸入 %s 筆" % (jd.get("judged", "-"), _kv(jd.get("outcomes")),
                                                     jd.get("waiting", "-")))
        if pr.get("error") or jd.get("error"):
            lines.append("🔴 評理出錯：挑單 %s、評理 %s" % (pr.get("error") or "無", jd.get("error") or "無"))
            alarm = True
    return lines, alarm


_MARKS = ("🔴", "⚠️", "❌")


def _alarm_lines(sec):
    """拉了紅燈的那段 → 帶標記（🔴／⚠️／❌）的行，🔴 排前面；都沒有就回該段第一行（保底，不讓原因空白）。"""
    hit = [x for x in sec if x.lstrip().startswith(_MARKS)]
    hit.sort(key=lambda x: not x.lstrip().startswith("🔴"))
    return hit or sec[:1]


def headline(reasons, top=3, width=60):
    """純函數：[(段名, 行)] → 標題的紅燈句，例「🔴 1 項需注意：資料新鮮度｜日線閘門 …」。最多列 top 項，其餘寫「另 N 項見內文」。"""
    if not reasons:
        return "🔴 有項目需注意"
    items = []
    for title, line in reasons[:top]:
        t = line.strip()
        for m in _MARKS + ("🟢", "🧪"):
            t = t.replace(m, "", 1) if t.startswith(m) else t
        t = t.strip()
        if len(t) > width:
            t = t[:width] + "…"
        items.append(f"{title}｜{t}")
    more = f"；另 {len(reasons) - top} 項見內文" if len(reasons) > top else ""
    return f"🔴 {len(reasons)} 項需注意：" + "；".join(items) + more


def main() -> int:
    if not GH.has_token():
        print("❌ GH_TOKEN 未設定，無法查詢")
        return 1

    limit   = int(os.getenv("MINUTES_LIMIT", "2000"))
    warn    = float(os.getenv("WARN_PCT", "0.75"))
    reset_d = int(os.getenv("BILLING_RESET_DAY", "1"))
    repos   = [r.strip() for r in os.getenv(
        "WATCH_REPOS", "zhujun0511-moi/ai-telegram-bot-BC.p").split(",") if r.strip()]
    always  = os.getenv("ALWAYS_NOTIFY", "0") == "1"
    owner   = repos[0].split("/")[0]

    lines = []

    # ── 已用分鐘（billing API 優先、否則加總 run）──
    bill = GH.try_billing_api(owner)
    if bill and bill[0] is not None:
        used, included, paid = bill
        if included:
            limit = included
        lines.append(f"帳號（billing API）：已用 {used}/{included} 分，付費額外 {paid}")
    else:
        start = cycle_start(reset_d)
        used = 0
        for repo in repos:
            m, n = sum_run_minutes(repo, start)
            used += m
            lines.append(f"{repo}：~{m} 分 / {n} runs（自 {start} 起）")
        lines.append(f"本週期合計 ~{used} 分（run 時長估算，週期起 {start}）")

    pct = (used / limit) if limit else 0.0

    # ── 近 30 天滾動＝月用量 pace 投影 ──
    start30 = dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=30)
    roll = 0
    for repo in repos:
        m, _ = sum_run_minutes(repo, start30)
        roll += m
    lines.append(f"近 30 天滾動 ~{roll} 分（僅參考：會含上個週期的舊用量）")

    # 2026-10-02：警報改用「本週期實際速度」推估週期末用量（原用 30 天滾動，新週期頭一個月
    # 會被上週期殘留拖成整月假紅燈，例：10 月初 roll=2057 但本週期才 1 分）。週期滿 3 天才推估。
    _cs = cycle_start(reset_d)
    _today = dt.datetime.now(dt.timezone.utc).date()
    _elapsed = (_today - _cs).days + 1
    _next = (_cs.replace(day=1) + dt.timedelta(days=32)).replace(day=_cs.day)
    _cycle_len = (_next - _cs).days
    projected = int(used / _elapsed * _cycle_len) if _elapsed >= 3 else None
    if projected is not None:
        lines.append(f"本週期速度推估週期末 ~{projected} 分（已過 {_elapsed}/{_cycle_len} 天）")

    # ── BC.p setup_scan 上次自計時（從 FractalRadar.System_State 讀，供「job 跑多久」時間報告）──
    _uri = keys.has("MONGO_URI")   # 原 os.getenv("MONGO_URI","").strip()，只用來判斷有沒有設
    if _uri:
        M.configure(serverSelectionTimeoutMS=8000)   # 原兩處 MongoClient 都帶 8000
        try:
            _st = M.find_one("FractalRadar", "System_State", {"_id": "state"})
            if _st and _st.get("setup_scan_at"):
                lines.append(f"CFET setup 上次跑：{_st.get('setup_scan_runtime_sec')}s、"
                             f"watch {_st.get('setup_scan_watch_count')} 支（{_st.get('setup_scan_at')}）")
        except Exception as _e:
            print(f"[setup_runtime] 讀取略過: {_e}")

    # ── 疑似已被擋（快速失敗）──
    blocked_any, samples = False, []
    for repo in repos:
        b, s = detect_block(repo)
        if b:
            blocked_any = True
            samples += [f"{repo}: {', '.join(s)}"]

    over = (pct >= warn) or (projected is not None and projected >= limit) or blocked_any
    if blocked_any:
        head = "🔴🔴 GitHub Actions 疑似已被擋（額度/付款）"
    elif over:
        head = "🔴 GitHub Actions 分鐘接近上限"
    else:
        head = "🟢 GitHub Actions 分鐘用量正常"

    body = "\n".join(lines)
    tail = f"上限 {limit}｜已用 {pct*100:.0f}%｜警戒 {int(warn*100)}%"
    if blocked_any:
        tail += "\n⚠️ 近日多個 run <90s 失敗＝job 沒起，去 GitHub Billing 看付款/額度"
        if samples:
            tail += "\n" + "\n".join(samples)
    msg = f"【GitHub Actions｜BC.p】\n{head}\n{body}\n{tail}"
    reasons = []          # 2026-12-22 Jun：標題寫出「需要注意什麼」→ [(段名, 拉紅燈的那行)]
    if over:
        reasons.append(("GitHub Actions", head))

    # ── 2026-12-22：【GitHub 模塊】只報出錯（失敗／該跑沒跑／被停用／倉庫太久沒提交）；不需 Mongo ──
    other_alarm = False
    try:
        import workflow_watch as WW
        sec, alarm = WW.collect()
    except Exception as e:
        sec, alarm = [f"⚠️ 讀取失敗：{type(e).__name__}: {str(e)[:100]}"], True
    other_alarm = other_alarm or alarm
    if alarm:
        reasons += [("GitHub 模塊", x) for x in _alarm_lines(sec)]
    msg += "\n\n【GitHub 模塊】\n" + "\n".join(sec)

    # ── 2026-10-02：GCP VM + Mongo Atlas（合併成同一則每日用量報告）──
    if _uri:
        try:
            _mc = None   # 2026-10-16：連線在門內（courier.mongo），這裡不再持有用戶端
            for title, fn in (("資料新鮮度", freshness_section), ("GCP VM", gcp_section),
                              ("Mongo Atlas", mongo_section), ("數據認證", cert_section)):
                try:
                    sec, alarm = fn(_mc)
                except Exception as e:
                    sec, alarm = [f"⚠️ 讀取失敗：{type(e).__name__}: {str(e)[:100]}"], True
                other_alarm = other_alarm or alarm
                if alarm:
                    reasons += [(title, x) for x in _alarm_lines(sec)]
                msg += f"\n\n【{title}】\n" + "\n".join(sec)
        except Exception as e:
            msg += f"\n\n⚠️ GCP/Mongo 段略過：{type(e).__name__}"
            other_alarm = True
            reasons.append(("GCP/Mongo", f"段略過：{type(e).__name__}"))
    else:
        msg += "\n\n⚠️ MONGO_URI 未設，GCP/Mongo 段略過"

    today = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    alert = headline(reasons) if (over or other_alarm) else "🟢 全部正常"
    msg = f"📊 每日健康報告 {today}｜{alert}\n\n{msg}"
    print(msg)

    if over or other_alarm or always:
        try:
            from courier.outbound import notify
            ok = notify(msg, report_type="bc_backtest")
            print("[notify] 已推送" if ok else "[notify] 未推送（COMM_HUB_URL 未設或推送失敗）")
        except Exception as e:
            print(f"[notify] 失敗（不影響監測本體）: {e}")
    else:
        print("[notify] 未超警戒，不推送")

    return 0


if __name__ == "__main__":
    sys.exit(main())
