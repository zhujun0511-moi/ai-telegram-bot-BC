# -*- coding: utf-8 -*-
"""td_ready_gate 離線測試（2026-12-02：第二輪接手沿用紀錄、觸發後超時交棒）。
用假時鐘＋假 Mongo＋假 TD／DC，不連網。執行：python tests/test_td_ready_gate.py"""
import datetime as _dt
import os
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import td_ready_gate as G  # noqa: E402

ET = G.ET
TODAY = _dt.date(2026, 12, 2)   # 週三、交易日


class Clock:
    def __init__(self, hh, mm):
        self.t = ET.localize(_dt.datetime.combine(TODAY, _dt.time(hh, mm)))
        self.t0 = 1_000_000.0
        self.base = self.t

    def sleep(self, s):
        self.t = self.t + _dt.timedelta(seconds=s)

    def time(self):
        return self.t0 + (self.t - self.base).total_seconds()


class FakeM:
    def __init__(self, gate=None, done_at_hm=None, clock=None):
        self.docs = {"td_ready_gate": dict(gate) if gate else None}
        self.done_at_hm, self.clock = done_at_hm, clock
        self.writes = 0

    def configure(self, strict=True):
        pass

    def find_one(self, db, col, q=None, proj=None):
        if col == "Configs":
            return {"type": "market_calendar", "holidays": []}
        if q == {"id": "global"}:
            done = bool(self.done_at_hm) and self.clock.t.strftime("%H:%M") >= self.done_at_hm
            return {"id": "global", "after_hours_done_%s" % TODAY.isoformat(): done}
        if q == {"id": "td_ready_gate"}:
            d = self.docs["td_ready_gate"]
            return dict(d, _id="x") if d else None
        return None

    def update_one(self, db, col, q, upd, upsert=False):
        self.writes += 1
        self.docs["td_ready_gate"] = dict(upd["$set"])


def run(clock, fm, snapshots=None):
    """跑一次 main，回 (回傳碼, 觸發次數, 抽樣次數, 日誌)。"""
    calls = {"trigger": 0, "snap": 0}
    logs = []
    snaps = list(snapshots or [])

    class FakeDT(_dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return clock.t if tz is not None else clock.t.astimezone(_dt.timezone.utc)

    G.dt = types.SimpleNamespace(datetime=FakeDT, time=_dt.time, timedelta=_dt.timedelta,
                                 timezone=_dt.timezone, date=_dt.date)
    G.time = types.SimpleNamespace(sleep=clock.sleep, time=clock.time)
    G.M = fm

    def trig():
        calls["trigger"] += 1

    def snap(samples):
        calls["snap"] += 1
        return snaps.pop(0) if snaps else snaps_last[0]

    snaps_last = [snaps[-1] if snaps else {}]
    G.trigger_dc = trig
    G.td_snapshot = snap
    G._log = logs.append
    try:
        rc = G.main()
    finally:
        G.dt, G.time = _dt, __import__("time")
    return rc, calls["trigger"], calls["snap"], logs


def _bars(close=100.0, vol=1000.0):
    return {s: {"date": TODAY.isoformat(), "close": close, "volume": vol} for s in G.SAMPLES}


PREV = {"id": "td_ready_gate", "date": TODAY.isoformat(), "started_at": "first-start", "samples": G.SAMPLES,
        "first_seen": {"SPY": "17:15"}, "polls": 2, "ready_at": "17:30", "ready_reason": "stable",
        "triggered_at": "17:30", "retriggers": 0, "done_at": None, "finished": None, "td_credits": 16,
        "dry_run": False}

passed = 0


def ok(cond, name):
    global passed
    assert cond, name
    passed += 1
    print("✅", name)


# 1. 純函數
ok(G.should_handover(5 * 3600 + 30 * 60) is True, "should_handover：5h30 再睡 30 分超過時限")
ok(G.should_handover(3600) is False, "should_handover：1 小時不交棒")
r = {"id": "td_ready_gate", "first_seen": {}, "triggered_at": None, "finished": None}
G.resume_record(r, dict(PREV, _id="x", takeovers=1), "17:38")
ok(r["triggered_at"] == "17:30" and r["first_seen"] == {"SPY": "17:15"} and "_id" not in r
   and r["resumed_at"] == "17:38" and r["takeovers"] == 2, "resume_record：沿用原紀錄、接手次數累加、不帶 _id")

# 2. 接手：前一輪已觸發、DC 未完成 → 不抽樣、不重觸發，盯到完成
c = Clock(17, 38)
fm = FakeM(gate=PREV, done_at_hm="19:28", clock=c)
rc, trig, snap, logs = run(c, fm)
d = fm.docs["td_ready_gate"]
ok(rc == 0 and snap == 0, "接手：不再抽樣 TD（不花額度）")
ok(trig == 3, "接手：不立即重觸發，只在每 30 分未完成時續打（18:08／18:38／19:08）")
ok(d["triggered_at"] == "17:30" and d["ready_at"] == "17:30" and d["first_seen"] == {"SPY": "17:15"},
   "接手：首見／定稿／觸發時間保留原值")
ok(d["resumed_at"] == "17:38" and d["takeovers"] == 1 and d["finished"] == "done" and d["done_at"] == "19:38",
   "接手：記 resumed_at、takeovers，完成時寫 done")
ok(d["retriggers"] == 3 and d["td_credits"] == 16, "接手：續打次數接著算、TD 用量不增加")

# 3. DC 已完成＋今天已有觸發紀錄 → 照舊保留、收工
c = Clock(18, 50)
fm = FakeM(gate=PREV, done_at_hm="18:45", clock=c)
rc, trig, snap, logs = run(c, fm)
ok(rc == 0 and trig == 0 and snap == 0 and fm.writes == 0, "DC 已完成：不抽樣、不觸發、不覆蓋紀錄")

# 4. 前一輪還沒觸發（例：等定稿時被砍）→ 走正常流程
c = Clock(17, 38)
fm = FakeM(gate=dict(PREV, triggered_at=None), done_at_hm="18:50", clock=c)
rc, trig, snap, logs = run(c, fm, snapshots=[_bars(), _bars()])
d = fm.docs["td_ready_gate"]
ok(snap == 2 and d["triggered_at"] == "17:53" and "resumed_at" not in d, "前一輪未觸發：照常等定稿後觸發")

# 5. 試跑紀錄不算數 → 走正常流程
c = Clock(17, 38)
fm = FakeM(gate=dict(PREV, dry_run=True), done_at_hm="18:50", clock=c)
rc, trig, snap, logs = run(c, fm, snapshots=[_bars(), _bars()])
ok(snap == 2 and "resumed_at" not in fm.docs["td_ready_gate"], "前一輪是試跑：不接手")

# 6. 排程延遲到 11:43 啟動、17:30 才定稿觸發 → 不睡進 GitHub 超時，交棒收工
c = Clock(11, 43)
fm = FakeM(gate=None, done_at_hm=None, clock=c)
rc, trig, snap, logs = run(c, fm, snapshots=[_bars(), _bars()])
d = fm.docs["td_ready_gate"]
ok(trig == 1 and d["triggered_at"] == "17:30" and d["finished"] == "handover", "延遲啟動：觸發後交棒，finished=handover")
ok((c.t - Clock(11, 43).t).total_seconds() <= G.JOB_BUDGET_S + 15 * 60, "延遲啟動：沒有睡超過時限")

# 7. 接續 6：下一輪 17:38 接手，不重觸發
c = Clock(17, 38)
fm2 = FakeM(gate=d, done_at_hm="18:40", clock=c)
rc, trig, snap, logs = run(c, fm2)
d2 = fm2.docs["td_ready_gate"]
ok(snap == 0 and trig == 2 and d2["triggered_at"] == "17:30" and d2["finished"] == "done" and d2["done_at"] == "19:08",
   "交棒後接手：沿用 17:30 觸發紀錄、不抽樣，18:08／18:38 未完成各續打一次，19:08 見完成")

# 8. 正常 17:03 啟動：行為不變
c = Clock(17, 3)
fm = FakeM(gate=None, done_at_hm="18:45", clock=c)
rc, trig, snap, logs = run(c, fm, snapshots=[_bars(), _bars(101.0), _bars(101.0)])
d = fm.docs["td_ready_gate"]
ok(snap == 3 and d["ready_at"] == "17:45" and d["triggered_at"] == "17:45" and d["finished"] == "done"
   and "resumed_at" not in d, "正常 17:03 啟動：17:45 定稿觸發、完成，行為不變")

print("全部 %d 項通過" % passed)
