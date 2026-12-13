# -*- coding: utf-8 -*-
"""
trade_recon.py — 交易對帳（2026-12-13 Jun「從是否有交易的角度評估、設閾值、再倒查」；本地端工單 local-identity_request-OGN-2026-12-11-1）

原則：名冊內每一支，要嘛最近有成交，要嘛有一個事件能解釋它為什麼沒成交；兩者都沒有＝漏洞，當天浮出來。
  · 每天用 Polygon 全市場日線（grouped，優先讀 dataset `_daily_ref/polygon_grouped/<日>.parquet`，沒有才打 1 次 Polygon）
    更新每支代號最近 WINDOW 個交易日的成交位元（1＝有成交、0＝沒有、-＝當時還不在名冊）。
  · 閾值按各支歷史（12-13 用 9-01～12-11 回測定，見 handoff_subsystem_listing_events.md 12-13 段）：
    成交率 ≥98% 且過去最長空檔 ≤1 天 → 連續 2 個交易日沒成交就標出；其他 → 過去最長空檔＋3 天（至少 3、至多 20）；
    成交率 <50% 或已知歷史 <20 天 → 不判斷。權證／單位／認股權（Polygon type WARRANT／UNIT／RIGHT）不看。
  · 標出後又恢復成交 → 呼叫端把該事件標 resolved=resumed（不算附件積壓）。
  · 倒查（由便宜到貴，前一步能解釋就停）：停牌公告 → 已有上市事件 → 今天的 Polygon 現役總表（同一實體換了代號＝改名）
    → Polygon 單支查詢（有 delisted_utc＝下市）→ 都沒有＝查無原因。
  · 結果寫 ListingEvents 新 kind `no_trade`（同一支、同一個最後成交日只報一次）。
另：`pending_attachments` 算「已報事件、還沒出身份附件」的積壓（健康報告用）。
登記：MongoDB_Standard_v3「2026-12-13 新增登記」。公開 repo：日誌只印數量。Python 3.9 相容。
"""
import csv
import io
import re

WINDOW = 60            # 交易日
MIN_HIST = 20          # 已知歷史（1／0）少於這個不判斷
HI_RATE, N_HI = 0.98, 2  # 流動股：成交率 ≥98% 且最長空檔 ≤1 天 → 2 天
LO_RATE = 0.50           # 成交率低於這個不判斷
GAP_EXTRA, N_MIN, N_MAX = 3, 3, 20   # 其他：最長空檔＋3，夾在 3～20
SKIP_TYPES = ("WARRANT", "UNIT", "RIGHT")
STATE_COLS = ["ticker", "last_trade", "bits"]
ATTACH_KINDS = ("delisted", "renamed", "relisted", "no_trade")
NO_ATTACH_CAUSES = ("halted",)        # 停牌不出結束日


# ══ 狀態 ══════════════════════════════════════════════════════════

def empty_state():
    return {"days": [], "rows": {}}


def state_from_csv(meta, text):
    rows = {r["ticker"]: {"last_trade": r.get("last_trade") or "", "bits": r.get("bits") or ""}
            for r in csv.DictReader(io.StringIO(text or ""))}
    return {"days": list((meta or {}).get("days") or []), "rows": rows}


def state_to_csv(state):
    b = io.StringIO()
    w = csv.DictWriter(b, fieldnames=STATE_COLS, lineterminator="\n")
    w.writeheader()
    for t in sorted(state["rows"]):
        r = state["rows"][t]
        w.writerow({"ticker": t, "last_trade": r["last_trade"], "bits": r["bits"]})
    return b.getvalue()


def add_day(state, day, traded, scope, window=WINDOW):
    """traded／scope：已 norm 的代號集合。同一天重複加入無效（回 False）。
    名冊內每支補一位；離開名冊的代號刪掉；新進名冊的代號前面補 '-'（不知道當時有沒有交易）。"""
    if state["days"] and day <= state["days"][-1]:
        return False
    n_before = len(state["days"])
    state["days"].append(day)
    rows = state["rows"]
    for t in list(rows):
        if t not in scope:
            del rows[t]
    for t in scope:
        r = rows.get(t)
        if r is None:
            r = rows[t] = {"last_trade": "", "bits": "-" * n_before}
        hit = t in traded
        r["bits"] = (r["bits"] + ("1" if hit else "0"))[-window:]
        if hit:
            r["last_trade"] = day
    if len(state["days"]) > window:
        state["days"] = state["days"][-window:]
    return True


def gap_days(bits):
    """結尾連續沒成交的交易日數（'-' 不算）。"""
    n = 0
    for c in reversed(bits):
        if c == "0":
            n += 1
        else:
            break
    return n


def max_gap(bits):
    return max((len(x) for x in re.findall("0+", bits or "")), default=0)


def threshold_for(bits):
    """回需要連續幾天沒成交才標出；None＝不判斷（歷史不夠、太冷門、或整段都沒成交）。
    只看「這次斷掉之前」的歷史，否則斷越久門檻越高。"""
    g = gap_days(bits)
    hist = bits[:len(bits) - g] if g else bits
    ones, zeros = hist.count("1"), hist.count("0")
    if ones == 0 or ones + zeros < MIN_HIST:
        return None
    r = ones / float(ones + zeros)
    if r < LO_RATE:
        return None
    mg = max_gap(hist)
    if r >= HI_RATE and mg <= 1:
        return N_HI
    return min(max(mg + GAP_EXTRA, N_MIN), N_MAX)


def flagged(state, skip=()):
    """→ [(代號, 連續沒成交天數, 閾值, 最後成交日)]，依代號排序。skip＝不看的代號（權證等）。"""
    out = []
    for t in sorted(state["rows"]):
        if t in skip:
            continue
        r = state["rows"][t]
        thr = threshold_for(r["bits"])
        g = gap_days(r["bits"])
        if thr is not None and g >= thr:
            out.append((t, g, thr, r["last_trade"]))
    return out


# ══ 倒查 ══════════════════════════════════════════════════════════

def halted_open(halt_rows, last_day):
    """停牌檔列 → 到 last_day 為止仍未復牌的代號（大寫原樣）。日期格式 MM/DD/YYYY。"""
    def iso(s):
        s = (s or "").strip()
        if len(s) == 10 and s[2] == "/" and s[5] == "/":
            return "%s-%s-%s" % (s[6:], s[:2], s[3:5])
        return s[:10]
    out = set()
    for r in halt_rows:
        t = (r.get("symbol") or "").strip()
        if not t:
            continue
        res = iso(r.get("resumption_date"))
        if not res or res > last_day:
            out.add(t)
        else:
            out.discard(t)
    return out


def classify(sym, halted, recent_kinds, renamed_to, lookup):
    """→ (cause, effective, new_symbol, confidence)。
    halted：停牌未復牌集合（已 norm）；recent_kinds：近 30 天此代號的上市事件種類集合；
    renamed_to：今天現役總表裡同一實體的另一個代號（沒有＝""）；lookup：Polygon 單支查詢結果（None＝沒查）。"""
    if sym in halted:
        return "halted", "", "", "high"
    for k in ("delisted", "renamed", "market_changed", "relisted", "suspected_delisted"):
        if k in recent_kinds:
            return "event:" + k, "", "", "high"
    if renamed_to:
        return "renamed", "", renamed_to, "high"
    if lookup is not None:
        dl = sorted(((r.get("delisted_utc") or "")[:10] for r in (lookup.get("inactive") or []) if r.get("delisted_utc")),
                    reverse=True)
        act = lookup.get("active") or []
        if dl and not act:
            return "polygon_delisted", dl[0], "", "high"
    return "unexplained", "", "", "suspect"


def resumed(open_no_trade, state):
    """open_no_trade：[(Mongo _id, 代號, 最後成交日)]（未 resolved 的 no_trade）→ 之後又成交的 _id 清單。"""
    out = []
    for _id, sym, lt in open_no_trade:
        r = state["rows"].get(sym)
        if r and r["last_trade"] and r["last_trade"] > (lt or ""):
            out.append(_id)
    return out


def already_reported(prev_no_trade, sym, last_trade):
    """prev_no_trade：{代號: {最後成交日…}}（Mongo 現存 no_trade）。同一支同一個最後成交日只報一次。"""
    return last_trade in (prev_no_trade.get(sym) or set())


# ══ 附件積壓 ══════════════════════════════════════════════════════

def patched_symbols(patch_texts):
    """身份附件文字（identity_patch.csv、renames_patch.csv）→ {"syms": 代號集合（大寫）, "ents": 實體集合}。
    identity_patch：set_to／add 的 symbol 與 entity_id；renames_patch（欄位 old_ticker、new_ticker）：兩個代號與 entity_id。"""
    syms, ents = set(), set()
    for t in patch_texts:
        for r in csv.DictReader(io.StringIO(t or "")):
            is_id = "action" in r
            if is_id and (r.get("action") or "") not in ("set_to", "add"):
                continue
            for k in ("symbol", "old_symbol", "new_symbol", "old_ticker", "new_ticker"):
                v = (r.get(k) or "").strip()
                if v:
                    syms.add(v.upper())
            e = (r.get("entity_id") or "").strip()
            if e:
                ents.add(e)
    return {"syms": syms, "ents": ents}


def pending_attachments(events, patched):
    """events：Mongo ListingEvents 文件（清單內）；patched：patched_symbols 結果。
    → {"by_kind": {kind: 筆數}, "total": n, "oldest": 最早 detected}。
    已標 attachment 欄（數據中心窗口出附件或註明不出）、已 resolved（恢復成交等）、停牌、不在清單內的不算。"""
    by, oldest = {}, ""
    for e in events:
        k = e.get("kind")
        if k not in ATTACH_KINDS or e.get("attachment") or e.get("resolved") or e.get("scope") not in ("dc_list", "local_universe"):
            continue
        if k == "no_trade" and (e.get("cause") in NO_ATTACH_CAUSES or str(e.get("cause") or "").startswith("event:")):
            continue
        if (e.get("symbol") or "").upper() in patched["syms"] or (e.get("entity") or "") in patched["ents"]:
            continue
        by[k] = by.get(k, 0) + 1
        d = e.get("detected") or ""
        if d and (not oldest or d < oldest):
            oldest = d
    return {"by_kind": by, "total": sum(by.values()), "oldest": oldest}
