# -*- coding: utf-8 -*-
"""
courier/github.py — BC 對 GitHub API 的讀取（2026-10-16「唯一的門」）

來源（逐字搬來，行為不變）：
  actions_minutes_watch.py：try_billing_api、_iter_runs（用 GH_TOKEN）
  nightly_chain.py：find_run、wait_run、跨倉庫權杖選擇（BC.p 用 GH_TOKEN、同倉庫用 GITHUB_TOKEN）
觸發 workflow_dispatch 仍在 courier/outbound.dispatch_workflow。Python 3.9 相容。
"""
import datetime as dt
import os
import time

import requests

GH_API = "https://api.github.com"


# ── actions_minutes_watch 用（GH_TOKEN）──

def has_token() -> bool:
    return bool(os.getenv("GH_TOKEN", "").strip())


def _token() -> str:
    return os.getenv("GH_TOKEN", "").strip()


def _headers() -> dict:
    return {
        "Authorization": f"Bearer {_token()}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def try_billing_api(owner: str):
    """帳號 Actions billing。回 (used, included, paid) 或 None（無權限/失敗→降級）。"""
    try:
        r = requests.get(f"{GH_API}/users/{owner}/settings/billing/actions",
                         headers=_headers(), timeout=15)
        if r.status_code != 200:
            print(f"[billing] HTTP {r.status_code}（多半是 token 無 user scope）→ 降級估算")
            return None
        j = r.json()
        return (j.get("total_minutes_used"), j.get("included_minutes"),
                j.get("total_paid_minutes_used"))
    except Exception as e:
        print(f"[billing] 例外 {e} → 降級估算")
        return None


def iter_runs(repo: str, since_date: dt.date):
    """yield repo 在 since_date(含)之後建立的 workflow run（分頁）。"""
    page = 1
    since_iso = since_date.isoformat()
    while page <= 20:   # 安全上限
        try:
            r = requests.get(f"{GH_API}/repos/{repo}/actions/runs",
                             headers=_headers(),
                             params={"per_page": 100, "page": page,
                                     "created": f">={since_iso}"},
                             timeout=20)
        except Exception as e:
            print(f"[runs] {repo} 例外 {e}")
            return
        if r.status_code != 200:
            print(f"[runs] {repo} HTTP {r.status_code}")
            return
        runs = r.json().get("workflow_runs", [])
        if not runs:
            return
        for run in runs:
            yield run
        if len(runs) < 100:
            return
        page += 1


# ── nightly_chain 用（依倉庫別名選權杖）──

def chain_repos():
    return {"BCP": os.getenv("CFET_REPO", "").strip(), "BC": os.getenv("GITHUB_REPOSITORY", "").strip()}


def chain_token(alias):
    # 跨倉庫（BC.p）用 PAT；同倉庫用內建 GITHUB_TOKEN
    return os.getenv("GH_TOKEN", "").strip() if alias == "BCP" else os.getenv("GITHUB_TOKEN", "").strip()


def chain_has_token(alias) -> bool:
    return bool(chain_token(alias))


def _hdr(token):
    return {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28"}


def busy_workflow(guard):
    """2026-11-28 從 catalog_roster.gh_busy 逐字搬進門（原本門外讀 GITHUB_TOKEN、直呼 API，door_audit 3 處）。
    同倉庫有 guard 內的 workflow 正在跑或排隊 → 回檔名；沒有 → None；不在 Actions 內 → None；API 失敗 → 'api_error'（當作忙）。"""
    tok, repo = os.environ.get("GITHUB_TOKEN"), os.environ.get("GITHUB_REPOSITORY")
    if not tok or not repo:
        return None
    for st in ("in_progress", "queued"):
        try:
            j = requests.get("%s/repos/%s/actions/runs" % (GH_API, repo), params={"status": st, "per_page": 50},
                             headers={"Authorization": "Bearer " + tok, "Accept": "application/vnd.github+json"}, timeout=20).json()
        except Exception:
            return "api_error"
        if "workflow_runs" not in j:
            return "api_error"
        for r in j["workflow_runs"]:
            name = (r.get("path") or "").split("/")[-1]
            if name in guard:
                return name
    return None


def find_run(repo, wf, alias, since_utc, find_run_s, log):
    """找 dispatch 之後建立的那個 run（同 workflow、event=workflow_dispatch、created_at ≥ since）。"""
    token = chain_token(alias)
    deadline = time.time() + find_run_s
    while time.time() < deadline:
        try:
            r = requests.get(f"{GH_API}/repos/{repo}/actions/workflows/{wf}/runs",
                             params={"event": "workflow_dispatch", "per_page": 5}, headers=_hdr(token), timeout=20)
            for run in r.json().get("workflow_runs", []):
                created = dt.datetime.strptime(run["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
                if created >= since_utc:
                    return run["id"]
        except Exception as e:
            log(f"查 run 失敗（重試）：{type(e).__name__}")
        time.sleep(10)
    return None


def _run_started(repo, run_id, token):
    """2026-12-07：job 真正開始執行了沒（job 層 concurrency 排隊時，run 是 in_progress 但 job 還在等）。"""
    r = requests.get(f"{GH_API}/repos/{repo}/actions/runs/{run_id}/jobs", headers=_hdr(token), timeout=20)
    return any(x.get("status") in ("in_progress", "completed") and x.get("started_at")
               for x in (r.json().get("jobs") or []))


def wait_run(repo, run_id, alias, limit_min, poll_s, log, queue_limit_min=0, now=time.time, sleep=time.sleep):
    """等 run 結束，回 conclusion（success/failure/cancelled/timed_out…；逾時回 chain_timeout）。
    2026-12-07 Jun「照範圍做並 push」（POLYGON_KEY 同組排隊 polygon-key）：limit_min 從 job 真正開始執行才計時；
    開始前（排隊中）最多等 queue_limit_min＋limit_min 分鐘。queue_limit_min=0 ≈ 舊行為。"""
    token = chain_token(alias)
    t0, started = now(), None
    while True:
        t = now()
        if started is None and t - t0 > (queue_limit_min + limit_min) * 60:
            return "chain_timeout"
        if started is not None and t - started > limit_min * 60:
            return "chain_timeout"
        try:
            r = requests.get(f"{GH_API}/repos/{repo}/actions/runs/{run_id}", headers=_hdr(token), timeout=20)
            j = r.json()
            if j.get("status") == "completed":
                return j.get("conclusion") or "unknown"
            if started is None and _run_started(repo, run_id, token):
                started = now()
                if t - t0 > 60:
                    log(f"排隊 {round((t - t0) / 60)} 分後開始執行")
        except Exception as e:
            log(f"查狀態失敗（重試）：{type(e).__name__}")
        sleep(poll_s)


def dispatch_chain_step(wf, alias, repo, inputs, ref="main"):
    """跨倉庫／鏈步 dispatch（權杖在門內依別名選）。nightly_chain 原呼叫帶 ref="main"；
    run_cfet_fanout 原呼叫不帶 ref（＝GITHUB_REF_NAME 或 main）→ 傳 ref=None。"""
    from courier.outbound import dispatch_workflow
    return dispatch_workflow(wf, token=chain_token(alias), repo=repo, ref=ref, inputs=inputs)


# ── 2026-12-22 每日健康報告【GitHub 模塊】用（Jun「只報出錯」）：唯讀查詢，失敗回 (None, 錯誤字串) ──
def _get_json(path, params=None):
    try:
        r = requests.get(f"{GH_API}{path}", headers=_headers(), params=params or {}, timeout=20)
    except Exception as e:
        return None, type(e).__name__
    if r.status_code != 200:
        return None, "HTTP %d" % r.status_code
    return r.json(), ""


def list_workflows(repo):
    """→ ([{id, name, path, state}], err)。"""
    j, err = _get_json(f"/repos/{repo}/actions/workflows", {"per_page": 100})
    return ((j or {}).get("workflows") or []), err


def workflow_runs(repo, wf_id, n=30):
    """→ (最近 n 個 run，新到舊, err)。"""
    j, err = _get_json(f"/repos/{repo}/actions/workflows/{wf_id}/runs", {"per_page": n})
    return ((j or {}).get("workflow_runs") or []), err


def file_text(repo, path):
    """倉庫檔案文字（預設分支）→ (text, err)。"""
    import base64
    j, err = _get_json(f"/repos/{repo}/contents/{path}")
    if j is None:
        return "", err
    try:
        return base64.b64decode(j.get("content") or "").decode("utf-8", "replace"), ""
    except Exception as e:
        return "", type(e).__name__


def repo_activity(repo):
    """→ ({private, pushed_at, last_commit}, err)。last_commit＝預設分支最新提交時間（ISO）。"""
    j, err = _get_json(f"/repos/{repo}")
    if j is None:
        return None, err
    c, err2 = _get_json(f"/repos/{repo}/commits", {"per_page": 1})
    last = ""
    if c:
        last = ((c[0].get("commit") or {}).get("committer") or {}).get("date") or ""
    return {"private": bool(j.get("private")), "pushed_at": j.get("pushed_at") or "", "last_commit": last}, err2
