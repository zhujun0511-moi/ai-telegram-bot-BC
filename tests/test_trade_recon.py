# -*- coding: utf-8 -*-
"""
test_trade_recon.py — 交易對帳（trade_recon.py）＋ listing_events.recon_days ＋ 健康報告 listing_state_lines 離線測試。
不連網、不連 Mongo。用法：python tests/test_trade_recon.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import trade_recon as TR          # noqa: E402
import listing_events as L        # noqa: E402

PASS, FAIL = [], []


def check(name, ok, info=""):
    (PASS if ok else FAIL).append(name)
    print(("✅ " if ok else "❌ ") + name + ("" if ok else "  " + str(info)))


# ── 狀態 ──
st = TR.empty_state()
days = ["2026-10-%02d" % d for d in range(1, 25)]          # 24 個（只需遞增）
for i, d in enumerate(days):
    traded = {"AAA", "BBB"} | ({"CCC"} if i % 3 == 0 else set())
    if i >= 22:
        traded.discard("AAA")                          # AAA 最後兩天沒成交
    TR.add_day(st, d, traded, {"AAA", "BBB", "CCC"})
check("同一天重複加入無效", TR.add_day(st, days[-1], set(), {"AAA"}) is False)
check("AAA 位元 18 個 1＋2 個 0", st["rows"]["AAA"]["bits"] == "1" * 22 + "00", st["rows"]["AAA"])
check("AAA 最後成交日", st["rows"]["AAA"]["last_trade"] == days[21])
check("gap_days", TR.gap_days("1110100") == 2 and TR.gap_days("-1") == 0 and TR.gap_days("") == 0)
check("AAA 閾值 N_HI（只看斷掉之前）", TR.threshold_for(st["rows"]["AAA"]["bits"]) == TR.N_HI)
check("CCC 成交率約 1/3 → 太冷門不判斷", TR.threshold_for(st["rows"]["CCC"]["bits"]) is None)
check("歷史不足 20 天不判斷", TR.threshold_for("1" * 10 + "000") is None)
check("整段都沒成交不判斷", TR.threshold_for("0" * 30) is None)
check("中等成交率、最長空檔 1 → 1+3＝4", TR.threshold_for("10" * 15) == 4)
check("流動但曾空 2 天 → 2+3＝5", TR.threshold_for("1" * 50 + "00" + "1" * 8) == 5)
check("流動、最長空檔 1、成交率 ≥98% → 2", TR.threshold_for("1" * 30 + "0" + "1" * 29) == 2)
check("成交率 96%（未達 98%）→ 至少 3", TR.threshold_for("1" * 11 + "0" + "1" * 12 + "0" + "1" * 26) == 4)
check("閾值上限 20", TR.threshold_for("1" * 30 + "0" * 25 + "1" * 30) == 20)
check("權證等可略過", TR.flagged({"days": [], "rows": {"W": {"bits": "1" * 30 + "00", "last_trade": "x"}}}, {"W"}) == [])
st_r = {"days": [], "rows": {"A": {"bits": "", "last_trade": "2026-12-12"}, "B": {"bits": "", "last_trade": "2026-12-08"}}}
check("恢復成交", TR.resumed([("id1", "A", "2026-12-10"), ("id2", "B", "2026-12-08"), ("id3", "C", "2026-12-01")], st_r) == ["id1"])
fl = TR.flagged(st)
check("只標出 AAA", [f[0] for f in fl] == ["AAA"] and fl[0][1] == 2 and fl[0][3] == days[21], fl)
# 新進名冊的代號前面補 '-'；離開名冊的刪掉
TR.add_day(st, "2026-12-01", {"BBB", "NEW"}, {"BBB", "NEW"})
check("新代號補 '-'", st["rows"]["NEW"]["bits"] == "-" * 24 + "1", st["rows"]["NEW"])
check("離開名冊的刪掉", "AAA" not in st["rows"] and "CCC" not in st["rows"])
check("視窗上限", all(len(r["bits"]) <= TR.WINDOW for r in st["rows"].values()))
# CSV 來回
st2 = TR.state_from_csv({"days": st["days"]}, TR.state_to_csv(st))
check("CSV 來回一致", st2 == st)
# 視窗截斷
s3 = TR.empty_state()
for i in range(TR.WINDOW + 5):
    TR.add_day(s3, "D%03d" % i, {"X"}, {"X"})
check("days 與 bits 都截在 WINDOW", len(s3["days"]) == TR.WINDOW and len(s3["rows"]["X"]["bits"]) == TR.WINDOW)

# ── 停牌 ──
hr = [{"symbol": "HAL", "halt_date": "12/09/2026", "resumption_date": ""},
      {"symbol": "RES", "halt_date": "12/08/2026", "resumption_date": "12/09/2026"},
      {"symbol": "LATE", "halt_date": "12/08/2026", "resumption_date": "12/15/2026"},
      {"symbol": "TWICE", "halt_date": "12/01/2026", "resumption_date": ""},
      {"symbol": "TWICE", "halt_date": "12/01/2026", "resumption_date": "12/02/2026"}]
h = TR.halted_open(hr, "2026-12-10")
check("停牌未復牌＝HAL、LATE（復牌日在後）", h == {"HAL", "LATE"}, h)

# ── 倒查 ──
check("停牌優先", TR.classify("HAL", {"HAL"}, {"delisted"}, "", None)[0] == "halted")
check("已有事件", TR.classify("X", set(), {"renamed"}, "", None)[0] == "event:renamed")
check("同實體換代號＝改名", TR.classify("X", set(), set(), "XN", None) == ("renamed", "", "XN", "high"))
lk = {"active": [], "inactive": [{"delisted_utc": "2026-12-11T00:00:00Z"}]}
check("Polygon 有下市日", TR.classify("X", set(), set(), "", lk) == ("polygon_delisted", "2026-12-11", "", "high"))
check("Polygon 仍現役＝查無原因", TR.classify("X", set(), set(), "", {"active": [{}], "inactive": lk["inactive"]})[0] == "unexplained")
check("沒查＝查無原因", TR.classify("X", set(), set(), "", None) == ("unexplained", "", "", "suspect"))
check("同一支同一最後成交日只報一次", TR.already_reported({"X": {"2026-12-10"}}, "X", "2026-12-10")
      and not TR.already_reported({"X": {"2026-12-01"}}, "X", "2026-12-10"))

# ── 附件積壓 ──
ip = "action,entity_id,source,symbol,from,to\nset_to,FIGI:A,polygon,ROKU,,2026-11-09\nset_from,FIGI:B,polygon,TDAY,,2025-11-18\n"
rp = "action,entity_id,old_ticker,new_ticker,date\nadd,FIGI:C,ATEK,AGXI,2026-12-02\n"
pt = TR.patched_symbols([ip, rp])
check("附件代號：set_to／renames 收、set_from 不收", pt["syms"] == {"ROKU", "ATEK", "AGXI"} and "FIGI:B" not in pt["ents"], pt)
evs = [{"kind": "delisted", "symbol": "ROKU", "scope": "local_universe", "detected": "2026-11-09"},
       {"kind": "delisted", "symbol": "OGN", "scope": "local_universe", "detected": "2026-12-15"},
       {"kind": "renamed", "symbol": "LAB", "scope": "local_universe", "detected": "2026-12-11"},
       {"kind": "delisted", "symbol": "ZZZ", "scope": "local_universe", "detected": "2026-12-01", "attachment": "skip:otc"},
       {"kind": "delisted", "symbol": "MKT", "scope": "market", "detected": "2026-12-01"},
       {"kind": "no_trade", "symbol": "HAL", "scope": "dc_list", "detected": "2026-12-01", "cause": "halted"},
       {"kind": "no_trade", "symbol": "EV", "scope": "dc_list", "detected": "2026-12-01", "cause": "event:delisted"},
       {"kind": "no_trade", "symbol": "UNX", "scope": "dc_list", "detected": "2026-12-03", "cause": "unexplained"},
       {"kind": "market_changed", "symbol": "MC", "scope": "dc_list", "detected": "2026-12-01"},
       {"kind": "relisted", "symbol": "R", "entity": "FIGI:C", "scope": "dc_list", "detected": "2026-12-01"},
       {"kind": "no_trade", "symbol": "BACK", "scope": "dc_list", "detected": "2026-12-01", "cause": "unexplained", "resolved": "resumed"}]
pa = TR.pending_attachments(evs, pt)
check("積壓：OGN、LAB、UNX", pa == {"by_kind": {"delisted": 1, "renamed": 1, "no_trade": 1}, "total": 3, "oldest": "2026-12-03"}, pa)

# ── listing_events 接線 ──
hol = {"2026-11-26"}
check("recon_days：上次之後到昨天、跳週末假日", L.recon_days("2026-11-24", "2026-11-30", hol, 60) == ["2026-11-25", "2026-11-27"],
      L.recon_days("2026-11-24", "2026-11-30", hol, 60))
check("recon_days：首次取最近 cap 個", L.recon_days("", "2026-12-01", set(), 3) == ["2026-11-26", "2026-11-27", "2026-11-30"])
check("recon_days：已是最新＝空", L.recon_days("2026-11-30", "2026-12-01", set(), 60) == [])
e = L.event("2026-12-15", "no_trade", "OGN", {"name": "Organon", "share_class_figi": "BBG00ZQRGW42"}, "local_universe",
            last_trade="2026-12-10", gap_days=3, threshold=2, cause="unexplained", confidence="suspect")
check("no_trade 事件欄位", e["_id"] == "2026-12-15-no_trade-OGN" and e["cause"] == "unexplained" and e["gap_days"] == 3
      and e["entity"] == "FIGI:BBG00ZQRGW42", e)
check("no_trade 寫進事件 CSV", "unexplained" in L.to_csv(L.EVENT_COLS, [e]))
msg = L.message("2026-12-15", [e], False)
check("通知有停止成交行", "停止成交 OGN" in msg and "查無原因" in msg, msg)

# ── 健康報告 ──
import actions_minutes_watch as A   # noqa: E402
ln, al = A.listing_state_lines(None)
check("沒紀錄不拉警報", al is False and "還沒有紀錄" in ln[0])
doc = {"last_run_at": "2026-12-15T07:03:00-05:00", "recon": {"last_day": "2026-12-12", "flagged": 5, "new_events": 2,
                                                             "by_cause": {"unexplained": 1, "halted": 1}},
       "pending_attachment": {"by_kind": {"delisted": 3}, "total": 3, "oldest": "2026-11-24"}}
ln, al = A.listing_state_lines(doc)
check("查無原因只標 ⚠️＋積壓顯示", al is False and "⚠️" in ln[0] and "查無原因 1 支" in ln[0] and "待出身份附件 3 筆" in ln[1], ln)
ln, al = A.listing_state_lines({"recon": {"error": "KeyError"}, "pending_attachment": {"total": 0, "by_kind": {}}})
check("對帳失敗拉警報", al is True and "失敗" in ln[0] and ln[1] == "待出身份附件：0", ln)
ln, al = A.listing_state_lines({"recon": {"last_day": "2026-12-12", "flagged": 0, "new_events": 0, "by_cause": {}},
                                "pending_attachment": {"total": 0}})
check("都正常不拉警報", al is False, ln)

print("trade_recon 離線測試 %d 項通過" % len(PASS) if not FAIL else "❌ 失敗 %d 項：%s" % (len(FAIL), FAIL))
sys.exit(1 if FAIL else 0)
