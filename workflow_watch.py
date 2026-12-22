"""
workflow_watch.py — 每日健康報告【GitHub 模塊】段（2026-12-22 新增；Jun「只報出錯、不用手動清單」）

起因：上市事件 12-13～12-21 排程每天失敗，但健康報告只讀它寫的摘要，整整十天沒人發現。

「出錯」的定義（四種，任何一種就列出來；正常的只給總數）：
  1. 最近一次跑完是 failure／timed_out／startup_failure（7 天內；更早的只靠第 2 條管）。
     cancelled 本身不算錯（td_ready_gate 同組排隊常被取消），一直沒成功會被第 2 條抓到。
  2. 該跑沒跑：有定時排程，或在 EXTERNAL 裡寫了間隔，卻超過應有間隔都沒成功（含根本沒開始跑）。
     間隔由 cron 自己推：每天 36 小時／週二～六這種多日 100 小時（週六跑完到週二，加 GitHub 延遲）／每週 204 小時／每月 32 天。
  3. 被停用（含 GitHub 自動停用），且不在 RETIRED 退役名單。
  4. 公開倉庫太久沒提交：GitHub 會在 60 天沒活動時自動停掉排程；≥45 天就提醒。

讀不到 workflow 檔（BC.p 權杖無 Contents 讀取，HTTP 403；2026-12-22 Jun 選甲）→ 改從過去的 schedule 執行紀錄推間隔
（infer_hours）；推不出來（沒有 schedule 紀錄＝手動／外部觸發）就只檢查失敗，不另報。
新模塊不用登記：有排程就自動在監控裡。只有「沒排程、靠外部觸發」的才要寫進 EXTERNAL，
退役的才寫進 RETIRED。純函數 check_workflow／repo_line 可離線測試；collect() 才連網（經 courier.github）。
"""
import datetime as dt
import re

REPOS = ("zhujun0511-moi/ai-telegram-bot-BC", "zhujun0511-moi/ai-telegram-bot-BC.p")

# 沒有自己的排程、由 cron-job.org 或別的流程觸發 → 手寫應有間隔（小時）
EXTERNAL = {
    "td_ready_gate.yml": 100,       # cron-job.org UTC 週二～六 00:05／00:35
    "bc_verify_weekend.yml": 204,   # bc_refresh_models 週六／日 dispatch
}
# 已退役（停用也不報）
RETIRED = {"bc_backtest_daily.yml"}

FAIL = ("failure", "timed_out", "startup_failure")
FAIL_FRESH_DAYS = 7
INACTIVE_WARN_DAYS = 45


def _t(iso):
    try:
        return dt.datetime.fromisoformat((iso or "").replace("Z", "+00:00"))
    except Exception:
        return None


def cron_lines(yml_text):
    """workflow 檔 → cron 字串清單（只抓 `- cron: "..."`）。"""
    return re.findall(r"""^\s*-\s*cron:\s*["']([^"']+)["']""", yml_text or "", re.M)


def _dow_count(f):
    if f in ("*", "?"):
        return 7
    days = set()
    for part in f.split(","):
        m = re.match(r"^(\d)-(\d)$", part)
        if m:
            days.update(range(int(m.group(1)), int(m.group(2)) + 1))
        elif part.isdigit():
            days.add(int(part) % 7)
        else:
            return 7
    return len(days)


def cron_interval_hours(cron):
    """一行 cron → 應有間隔（小時，含 GitHub 排程延遲的寬限）。看不懂回 None。"""
    f = cron.split()
    if len(f) != 5:
        return None
    dom, dow = f[2], f[4]
    if dom != "*":
        return 32 * 24
    n = _dow_count(dow)
    if n >= 7:
        return 36
    if n >= 2:
        return 100
    return 204


INFER_RECENT_DAYS = 30


def infer_hours(runs, now=None):
    """沒有 workflow 檔時：從 schedule 事件的執行紀錄推應有間隔（小時）。少於 3 筆回 None。
    最近一筆 schedule 已超過 30 天＝當作排程已拿掉（如 BC.p snapshot_daily 10 月改手動），回 None；
    真的無聲停掉的，停掉後 30 天內每天都已被報過。
    相鄰間隔中位數 ≤30h：七個星期幾都出現過＝每天 36，否則當多日 100（保守，不在週一誤報）；
    ≤8 天＝每週 204；更久＝每月 768。"""
    ts = sorted(t for t in (_t(r.get("created_at")) for r in runs if r.get("event") == "schedule") if t)
    if len(ts) < 3:
        return None
    if now is not None and (now - ts[-1]).days > INFER_RECENT_DAYS:
        return None
    gaps = sorted((b - a).total_seconds() / 3600 for a, b in zip(ts, ts[1:]))
    med = gaps[len(gaps) // 2]
    if med <= 30:
        return 36 if len({t.weekday() for t in ts}) >= 7 else 100
    if med <= 8 * 24:
        return 204
    return 32 * 24


def expected_hours(path, yml_text):
    base = path.rsplit("/", 1)[-1]
    if base in EXTERNAL:
        return EXTERNAL[base]
    hs = [h for h in (cron_interval_hours(c) for c in cron_lines(yml_text)) if h]
    return min(hs) if hs else None


def _et(t):
    if t is None:
        return "?"
    m = t.month
    off = -4 if 3 < m < 11 else -5          # 粗略夏令（只給人看）
    return (t + dt.timedelta(hours=off)).strftime("%m-%d %H:%M")


def check_workflow(wf, runs, exp_h, now):
    """純函數：一個 workflow → 出錯描述清單（空＝正常）。
    wf：{name, path, state}；runs：新到舊；exp_h：應有間隔小時或 None。"""
    base = (wf.get("path") or "").rsplit("/", 1)[-1]
    if base in RETIRED:
        return []
    probs = []
    st = wf.get("state") or "active"
    if st != "active":
        probs.append("被停用（%s）" % ("GitHub 自動停用" if st == "disabled_inactivity" else st))
        return probs
    done = [r for r in runs if r.get("status") == "completed"]
    if done:
        last = done[0]
        lt = _t(last.get("updated_at") or last.get("created_at"))
        if last.get("conclusion") in FAIL and lt and (now - lt).days < FAIL_FRESH_DAYS:
            probs.append("最近一次失敗（%s ET，%s）" % (_et(lt), last.get("conclusion")))
    if exp_h:
        ok = [r for r in done if r.get("conclusion") == "success"]
        if not ok:
            probs.append("最近 %d 次都沒成功（應每 %d 小時成功一次）" % (len(done), exp_h) if done
                         else "沒有任何執行紀錄（應每 %d 小時成功一次）" % exp_h)
        else:
            lt = _t(ok[0].get("updated_at") or ok[0].get("created_at"))
            if lt:
                gap = (now - lt).total_seconds() / 3600
                if gap > exp_h:
                    probs.append("已 %d 小時沒成功（上次 %s ET；應每 %d 小時）" % (gap, _et(lt), exp_h))
    return probs


def repo_line(repo, act, now):
    """公開倉庫太久沒提交 → 提醒字串；否則 None。"""
    if not act or act.get("private"):
        return None
    t = _t(act.get("last_commit") or act.get("pushed_at"))
    if t is None:
        return None
    d = (now - t).days
    if d >= INACTIVE_WARN_DAYS:
        return "⚠️ %s 已 %d 天沒提交：滿 60 天 GitHub 會自動停掉排程，請推一次提交" % (repo.split("/")[-1], d)
    return None


def build_section(results, repo_lines, errors):
    """results：[(repo, wf_name, [問題])]；→ (lines, alarm)。"""
    bad = [(r, n, p) for r, n, p in results if p]
    lines = []
    for r, n, p in bad:
        lines.append("🔴 %s（%s）：%s" % (n, r.split("/")[-1], "；".join(p)))
    lines += repo_lines
    for e in errors:
        lines.append("⚠️ " + e)
    total = len(results)
    if not bad and not repo_lines and not errors:
        lines.insert(0, "🟢 %d 個模塊，全部正常" % total)
    else:
        lines.append("其餘 %d 個正常" % (total - len(bad)))
    return lines, bool(bad or repo_lines or errors)


def collect(now=None):
    """連網：讀 REPOS 的全部 workflow → (lines, alarm)。只經 courier.github（唯讀）。"""
    from courier import github as GH
    now = now or dt.datetime.now(dt.timezone.utc)
    results, rl, errors = [], [], []
    for repo in REPOS:
        short = repo.split("/")[-1]
        wfs, err = GH.list_workflows(repo)
        if err:
            errors.append("讀不到 %s 的模塊清單（%s）" % (short, err))
            continue
        for wf in wfs:
            if not (wf.get("path") or "").startswith(".github/workflows/"):
                continue                      # dynamic/* 等內建流程不管
            runs, e1 = GH.workflow_runs(repo, wf["id"], 50)
            if e1:
                errors.append("讀不到 %s %s 的執行紀錄（%s）" % (short, wf.get("name"), e1))
                continue
            yml, e2 = GH.file_text(repo, wf["path"])
            exp = expected_hours(wf["path"], yml)
            if e2 and exp is None:
                exp = infer_hours(runs, now)  # 讀不到檔 → 從 schedule 紀錄推
                print("[workflow_watch] %s %s 讀不到檔（%s），由執行紀錄推間隔＝%s" % (short, wf.get("name"), e2, exp))
            results.append((repo, wf.get("name") or wf["path"], check_workflow(wf, runs, exp, now)))
        act, e3 = GH.repo_activity(repo)
        line = repo_line(repo, act, now)
        if line:
            rl.append(line)
    return build_section(results, rl, errors)
