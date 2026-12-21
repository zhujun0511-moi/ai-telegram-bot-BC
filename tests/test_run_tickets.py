# -*- coding: utf-8 -*-
"""
test_run_tickets.py — 工單通道（run_tickets.py）離線測試：只測純函數（判定、回覆格式、寫死的權限條件），不連網。
用法：python tests/test_run_tickets.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import run_tickets as RT   # noqa: E402

PASS, FAIL = [], []


def check(name, ok, info=""):
    (PASS if ok else FAIL).append(name)
    print(("✅ " if ok else "❌ ") + name + ("" if ok else "  " + str(info)))


def T(round_=1, type_="stream_break", last="2026-10-26"):
    return {"_id": "local-stream_break-ABC-2026-10-29", "from": "local", "to": "datacenter", "type": type_,
            "subject": {"symbol": "ABC", "asset": "stock"}, "evidence": {"last_data_day": last, "missing_trading_days": 3},
            "status": "working", "round": round_, "replies": []}


ACTIVE = {"ticker": "ABC", "active": True, "primary_exchange": "XNAS", "cik": "1", "composite_figi": "BBG1"}

# ── 判定 ──
v, s, r, a = RT.classify(T(), {"overview": ACTIVE, "bar_dates": ["2026-10-23", "2026-10-26", "2026-10-27", "2026-10-28"]})
check("Polygon 有斷流後日線＋現役 → 自動 source_gap", v == "auto_replied" and a[0] == "source_gap", (v, s, a))
check("source_gap 只列 last_data_day 之後的日子", a and a[1]["trading_days"] == ["2026-10-27", "2026-10-28"], a)
check("自動回覆本身通過格式檢查", a and RT.validate_reply(*a) is None, a and RT.validate_reply(*a))

v, s, r, a = RT.classify(T(round_=2), {"overview": ACTIVE, "bar_dates": ["2026-10-27"]})
check("第 2 輪（本地端追問）一律交人工", v == "needs_human" and a is None and s == "follow_up", (v, s))

v, s, r, a = RT.classify(T(), {"overview": {}, "inactive": [{"ticker": "ABC", "delisted_utc": "2026-10-27T00:00:00Z"}],
                               "events": [{"date": "2026-10-27", "ticker": "XYZ"}], "bar_dates": []})
check("有代號變更事件 → 建議 renamed、交人工（不自動回）", v == "needs_human" and s == "renamed" and a is None, (v, s))
check("理由寫出新代號", "XYZ" in r, r)

v, s, r, a = RT.classify(T(), {"overview": {}, "inactive": [{"ticker": "ABC", "delisted_utc": "2026-10-27T00:00:00Z"}],
                               "events": [], "bar_dates": [], "sec": [{"form": "25-NSE", "date": "2026-10-20", "items": ""}]})
check("已停止交易＋Form 25 → 建議 delisted、交人工", v == "needs_human" and s == "delisted" and a is None, (v, s))
check("理由含 SEC 申報", "25-NSE" in r, r)

v, s, r, a = RT.classify(T(), {"overview": {}, "inactive": [{"ticker": "ABC", "delisted_utc": "2019-01-01T00:00:00Z"}],
                               "events": [{"date": "2018-01-01", "ticker": "OLD"}], "bar_dates": []})
check("很久以前的下市／改名不算 → unknown", s == "unknown" and v == "needs_human", (v, s, r))

v, s, r, a = RT.classify(T(), {"overview": ACTIVE, "bar_dates": []})
check("現役但沒日線 → 建議停牌或換市場、交人工", s == "halted_or_market_changed" and a is None, (v, s))

v, s, r, a = RT.classify(T(), {"overview": dict(ACTIVE, market="otc", primary_exchange="OTCM"), "bar_dates": ["2026-10-27"]})
check("代號轉到場外 → 建議 market_changed、不自動回 source_gap", s == "market_changed" and a is None, (v, s, r))

v, s, r, a = RT.classify(T(), {"overview": None, "bar_dates": ["2026-10-27"]})
check("代號現況查不到（狀態未知）時不自動回", v == "needs_human" and a is None, (v, s))

v, s, r, a = RT.classify(T(type_="seam_fail"), {"overview": ACTIVE, "bar_dates": ["2026-10-27"]})
check("未支援的類型交人工", v == "needs_human" and s == "unsupported_type", (v, s))

v, s, r, a = RT.classify(T(), {"overview": None, "bar_dates": None})
check("全查不到 → unknown 並註明日線狀態未知", s == "unknown" and "狀態未知" in r, r)

# ── 回覆格式 ──
check("renamed 缺 identity_version 擋下", RT.validate_reply("renamed", {"new_symbol": "X", "effective": "2026-10-27"}, "") is not None)
check("renamed identity_version 要整數", RT.validate_reply("renamed", {"new_symbol": "X", "effective": "2026-10-27", "identity_version": "3"}, "") is not None)
check("renamed 完整通過", RT.validate_reply("renamed", {"new_symbol": "X", "effective": "2026-10-27", "identity_version": 3}, "") is None)
check("delisted 完整通過", RT.validate_reply("delisted", {"last_trading_day": "2026-10-26", "identity_version": 3}, "") is None)
check("halted 的 expected_resume 可空", RT.validate_reply("halted", {"expected_resume": None}, "") is None)
check("unknown 沒寫 note 擋下", RT.validate_reply("unknown", {}, " ") is not None)
check("market_changed 缺 effective 擋下", RT.validate_reply("market_changed", {"new_market": "OTC"}, "") is not None)
check("market_changed 完整通過（本地端 10-28 同意）", RT.validate_reply("market_changed", {"new_market": "OTC", "effective": "2026-10-27"}, "") is None)
check("market_changed new_market 空擋下", RT.validate_reply("market_changed", {"new_market": " ", "effective": "2026-10-27"}, "") is not None)
check("delisted 帶 reason／successor 通過", RT.validate_reply("delisted", {"last_trading_day": "2026-10-26", "identity_version": 3,
                                                                     "reason": "acquired", "successor": "XYZ"}, "") is None)
check("delisted reason 不在清單擋下", RT.validate_reply("delisted", {"last_trading_day": "2026-10-26", "identity_version": 3,
                                                                "reason": "bought"}, "") is not None)
check("delisted successor 空字串擋下", RT.validate_reply("delisted", {"last_trading_day": "2026-10-26", "identity_version": 3,
                                                                 "successor": ""}, "") is not None)
check("不認得的類型擋下", RT.validate_reply("ack", {}, "x") is not None)
check("source_gap 日期格式不對擋下", RT.validate_reply("source_gap", {"trading_days": ["10/27"]}, "") is not None)

q, u = RT.reply_update(T(round_=2), "unknown", {}, "查無", "2026-10-29T08:00:00-04:00", next_="closed")
check("回覆條件鎖住給我方、working、同一輪", q == {"_id": T()["_id"], "to": "datacenter", "status": "working", "round": 2}, q)
check("回覆只 $push replies＋$set status（不碰開單方欄位）",
      set(u) == {"$push", "$set"} and set(u["$push"]) == {"replies"} and u["$set"] == {"status": "replied"}, u)
check("回覆帶 by／round／美東時間", u["$push"]["replies"]["by"] == "datacenter" and u["$push"]["replies"]["round"] == 2
      and u["$push"]["replies"]["at"].endswith("-04:00"), u)
try:
    RT.reply_update(T(), "renamed", {"new_symbol": "X"}, "", "x", next_="closed")
    check("格式不合的回覆丟例外", False)
except ValueError:
    check("格式不合的回覆丟例外", True)

# ── 權限與開單 ──
_dq = RT.delete_query("x")
check("刪除條件寫死 from=datacenter＋最後一則 next=closed", _dq["_id"] == "x" and _dq["from"] == "datacenter"
      and "$expr" in _dq, _dq)
d = RT.new_ticket("spec_reply", "mongo_tickets-2026-10-28", {"spec": "x"}, "摘要", "2026-10-28T15:00:00-04:00", detail={"a": 1})
check("開單 _id 以 datacenter- 開頭、確定性", d["_id"] == "datacenter-spec_reply-mongo_tickets-2026-10-28", d["_id"])
check("開單欄位齊（from/to/status/round/replies）", d["from"] == "datacenter" and d["to"] == "local" and d["status"] == "open"
      and d["round"] == 1 and d["replies"] == [] and d["detail"] == {"a": 1}, d)
check("現在時間是美東帶時區", RT.now_et_iso()[-6:] in ("-04:00", "-05:00"), RT.now_et_iso())

# 2026-11-21：cannot_verify／no_change／progress
check("cannot_verify 沒寫 note 擋下", RT.validate_reply("cannot_verify", {}, "") is not None)
check("cannot_verify 有 note 通過", RT.validate_reply("cannot_verify", {}, "說明") is None)
check("no_change 沒寫 note 擋下", RT.validate_reply("no_change", {}, " ") is not None)
check("no_change 有 note 通過", RT.validate_reply("no_change", {}, "拆股表 v11 已有") is None)
_t = {"_id": "local-x", "round": 2}
_q, _u = RT.reply_update(_t, "no_change", {}, "n", "2026-11-21T10:00:00-05:00", next_="closed")
check("no_change 會結案", _u["$set"]["status"] == "replied" and _q["round"] == 2)
_q, _u = RT.progress_update(_t, "進度", "2026-11-21T10:00:00-05:00", next_="datacenter")
check("progress 不改 status", "$set" not in _u and _u["$push"]["replies"]["kind"] == "progress")
check("progress 條件鎖 working＋同輪＋給我方", _q == {"_id": "local-x", "to": "datacenter", "status": "working", "round": 2}, _q)
try:
    RT.progress_update(_t, " ", "2026-11-21T10:00:00-05:00", next_="datacenter")
    check("progress 沒寫 note 擋下", False)
except ValueError:
    check("progress 沒寫 note 擋下", True)
check("progress 不在一般回覆類型裡（不會結案）", "progress" not in RT.REPLY_KINDS)

# 2026-12-03：fetch_done
_fd = {"job": "local-fetch_request-x", "items": 456, "ok": 431, "partial": 12, "missing": 13, "credits": 549,
       "result_dir": "_repair/results/local-fetch_request-x/"}
check("fetch_done 合格通過", RT.validate_reply("fetch_done", dict(_fd), "完成") is None)
check("fetch_done 沒寫 note 擋下", RT.validate_reply("fetch_done", dict(_fd), "") is not None)
check("fetch_done 缺欄位擋下", RT.validate_reply("fetch_done", {k: v for k, v in _fd.items() if k != "credits"}, "n") is not None)
check("fetch_done 數字為 0 可通過", RT.validate_reply("fetch_done", dict(_fd, missing=0), "n") is None)
check("fetch_done 數字負數／字串／布林擋下", all(RT.validate_reply("fetch_done", dict(_fd, ok=v), "n") is not None
                                          for v in (-1, "431", True, 1.5)))
check("fetch_done 路徑不在 _repair/results/ 擋下",
      RT.validate_reply("fetch_done", dict(_fd, result_dir="_repair/shadow/x"), "n") is not None)
check("fetch_done job 空擋下", RT.validate_reply("fetch_done", dict(_fd, job=" "), "n") is not None)
_q, _u = RT.reply_update({"_id": "local-x", "round": 1}, "fetch_done", dict(_fd), "完成", "2026-12-03T16:00:00-05:00", next_="closed")
check("fetch_done 會結案", _u["$set"]["status"] == "replied" and _u["$push"]["replies"]["kind"] == "fetch_done")

# 2026-12-03：fetch_request／空代號不去查 Polygon（12-02 起預審崩潰）
_fr = {"_id": "local-fetch_request-x", "type": "fetch_request", "subject": {}, "round": 2}
check("fetch_request 不查證據", RT.needs_facts(_fr) is False)
check("沒代號的單不查證據", RT.needs_facts({"type": "stuck", "subject": {"symbol": " "}}) is False)
check("有代號的單照查", RT.needs_facts({"type": "stuck", "subject": {"symbol": "ABC"}}) is True)
check("fetch_request 的 _facts 不連網、回空證據", RT._facts(_fr, print) == RT.EMPTY_FACTS)
check("fetch_request 預審照舊交給補抓站", RT.classify(_fr, RT._facts(_fr, print))[1] == "fetch_request")
_v = RT.classify({"type": "stuck", "subject": {}, "evidence": {}}, dict(RT.EMPTY_FACTS))
check("空證據＋沒代號的單不崩、轉人工", _v[0] == "needs_human", _v)
from courier import polygon as PG   # noqa: E402
_orig = PG._tk_get
try:
    _calls = []
    PG._tk_get = lambda path, params, log: (_calls.append(path), (200, {"results": [{"ticker": "A"}]}))[1]
    check("ticket_overview 空代號不發請求、回 None", PG.ticket_overview("", print) is None and _calls == [])
    check("ticket_overview 回 list 時回 None 不崩", PG.ticket_overview("ABC", print) is None and len(_calls) == 1)
    PG._tk_get = lambda path, params, log: (200, {"results": {"ticker": "ABC", "active": True}})
    check("ticket_overview 正常 dict 照舊", PG.ticket_overview("ABC", print)["ticker"] == "ABC")
finally:
    PG._tk_get = _orig

print("\n通過 %d／失敗 %d" % (len(PASS), len(FAIL)))
sys.exit(1 if FAIL else 0)


# 2026-12-21：next 必填（Jun 定的規則）
for _bad in (None, "", "Local", "done"):
    try:
        RT.reply_update({"_id": "local-x", "round": 1}, "no_change", {}, "n", "x", next_=_bad)
        check("reply 的 next=%r 擋下" % (_bad,), False)
    except ValueError:
        check("reply 的 next=%r 擋下" % (_bad,), True)
try:
    RT.progress_update({"_id": "local-x", "round": 1}, "進度", "x")
    check("progress 沒給 next 擋下", False)
except TypeError:
    check("progress 沒給 next 擋下", True)
_q, _u = RT.reply_update({"_id": "local-x", "round": 1}, "no_change", {}, "n", "x", next_="jun")
check("next 寫在回覆頂層", _u["$push"]["replies"]["next"] == "jun" and "next" not in _u["$push"]["replies"]["body"])
_q, _u = RT.progress_update({"_id": "local-x", "round": 1}, "進度", "x", next_="datacenter")
check("progress 也帶頂層 next", _u["$push"]["replies"]["next"] == "datacenter")
check("自動預審寫 closed", RT.AUTO_NEXT == "closed")
check("輪到誰：沒回覆＝收單方", RT.last_next({"to": "local", "replies": []}) == "local")
check("輪到誰：只看最後一則頂層", RT.last_next({"replies": [{"next": "closed"}, {"next": "datacenter"}]}) == "datacenter")
check("輪到誰：相容 body.next 舊回覆", RT.last_next({"replies": [{"body": {"next": "local"}}]}) == "local")
check("輪到誰：舊單沒寫＝None 不推算", RT.last_next({"replies": [{"body": {}}]}) is None)
_q, _u = RT.withdraw_update("datacenter-x", "開錯", "x")
check("撤單只限自己開的單、寫 next=closed", _q == {"_id": "datacenter-x", "from": "datacenter"}
      and _u["$push"]["replies"]["next"] == "closed")
try:
    RT.withdraw_update("datacenter-x", " ", "x")
    check("撤單沒寫原因擋下", False)
except ValueError:
    check("撤單沒寫原因擋下", True)
