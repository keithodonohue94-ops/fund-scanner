"""Options skew: what changed on the followed pairs (insider-scanner #145).   python tests/wing_changes_test.py
wing_changes.compute: each signal at, above and below its minimum; day and month windows; flips; fade vs thin trading;
expiry cut-off; another expiry rule never compared; uneven legs; earnings mark; the sentence. Then db.wing_change_inputs
+ save_wing_signals + GET /api/options-skew/changes on a real (SQLite, or TEST_PG_URL Postgres) database."""
import copy
import os, sys, tempfile, threading
from datetime import date
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ["DATABASE_URL"] = os.environ.get("TEST_PG_URL") or "sqlite:///" + os.path.join(tempfile.mkdtemp(), "c.db")
os.environ.setdefault("OSPREY_PASSWORD", "x")
os.environ.setdefault("OSPREY_SECRET", "y")
os.environ["AGENT_READ_KEY"] = "k" * 24
threading.Thread.start = lambda self: None
import wing_changes as C  # noqa: E402

EV = "2026-12-18"


def v(diff, piv=0.6, po=2000, co=1000, spot=100.0, passes=True, reason=None, rule="dte183", d=None):
    x = {"iv_diff": diff, "put_iv": piv, "call_iv": piv + diff, "put_oi": po, "call_oi": co, "spot": spot, "passes": passes,
         "reason": reason, "expiry_rule": rule}
    if d:
        x["date"] = d
    return x


def pair(now, base, w="day", tk="AAA", exp="2027-02-19", ps=80.0, cs=120.0, side="put", pid=1):
    return {"id": pid, "ticker": tk, "expiry": exp, "put_strike": ps, "call_strike": cs, "side": side, "first_date": "2026-12-17",
            "evenings": 2, "now": now, "base": {w: {**base, "date": "2026-12-17"}}}


def sigs(*ps, reports=None):
    return sorted((g["ticker"], g["window"], g["signal"]) for g in C.compute({"evening": EV, "pairs": list(ps), "reports": reports or {}}))


S = lambda tk="AAA", w="day", *ss: [(tk, w, s) for s in ss]
# ── IV diff move: day ≥ 5 points and ≥ 25% of the earlier gap ──
assert sigs(pair(v(-0.25), v(-0.20))) == S("AAA", "day", "put_build")                  # 5 points exactly, 25%
assert sigs(pair(v(-0.249), v(-0.20))) == []                                            # 4.9 points
assert sigs(pair(v(-0.68), v(-0.60))) == []                                             # 8 points but < 25% of a 60-point gap
assert sigs(pair(v(-0.76), v(-0.60))) == S("AAA", "day", "put_build")                  # 16 points ≥ 15 (25%)
assert sigs(pair(v(-0.12), v(-0.20))) == S("AAA", "day", "put_fade")                    # narrowed 8, still put side
assert sigs(pair(v(0.06), v(-0.20))) == S("AAA", "day", "flipped")                      # ≥ 5 points on the other side
assert sigs(pair(v(0.03), v(-0.20))) == []                                              # crossed, < 5 points, still passing? no fade
assert sigs(pair(v(0.03, passes=False, reason="skew_faded"), v(-0.20))) == S("AAA", "day", "put_fade")
assert sigs(pair(v(-0.04, passes=False, reason="skew_faded"), v(-0.08))) == S("AAA", "day", "put_fade")      # dropped off: any narrowing
assert sigs(pair(v(-0.06), v(-0.08))) == []                                              # 2 points, still passing: nothing
assert sigs(pair(v(-0.039, passes=False, reason="skew_faded"), v(-0.04, passes=False, reason="skew_faded"))) == []   # faded long ago
assert sigs(pair(v(0.03, passes=False, reason="skew_faded"), v(-0.20, passes=False, reason="unconfirmed"))) == []    # not passing then
# a thin baseline is never compared
assert sigs(pair(v(-0.20, po=3000), {**v(-0.20), "reason": "thin_oi", "passes": False})) == []
assert sigs(pair(v(0.15), v(0.08))) == S("AAA", "day", "call_build") and sigs(pair(v(0.02), v(0.08))) == S("AAA", "day", "call_fade")
# month windows need 10 points
assert sigs(pair(v(-0.28), v(-0.20), w="mtd")) == [] and sigs(pair(v(-0.30), v(-0.20), w="mtd")) == S("AAA", "mtd", "put_build")
assert sigs(pair(v(-0.30), v(-0.20), w="d1")) == S("AAA", "d1", "put_build")
# ── thin trading, missing quote, expiry, another expiry rule: never a signal ──
assert sigs(pair(v(-0.40, passes=False, reason="thin_volume"), v(-0.20))) == []
assert sigs(pair(v(-0.40, passes=False, reason="skew_faded,thin_oi"), v(-0.20))) == []
assert sigs(pair(v(-0.40, passes=None, reason="missing_quote"), v(-0.20))) == []
assert sigs(pair(v(-0.40), v(-0.20), exp="2026-12-25")) == [] and sigs(pair(v(-0.40), v(-0.20), exp="2026-12-26")) != []
assert sigs(pair(v(-0.40), v(-0.20, rule=None))) == []                                 # the old calendar-year scan
# ── IV jump: both legs ≥ 10 points and ≥ 20% ──
assert sigs(pair(v(-0.20, piv=0.72), v(-0.20, piv=0.60))) == S("AAA", "day", "iv_jump")
assert sigs(pair(v(-0.20, piv=0.69), v(-0.20, piv=0.60))) == []                        # 9 points
assert sigs(pair(v(-0.20, piv=0.71), v(-0.20, piv=0.60))) == []                        # put +11 points but only 18%
# ── P/C by open interest: up ≥ 50%, down ≥ 33% ──
assert sigs(pair(v(-0.20, po=3000), v(-0.20))) == S("AAA", "day", "pc_rising")
assert sigs(pair(v(-0.20, po=2900), v(-0.20))) == []
assert sigs(pair(v(-0.20, po=1333), v(-0.20))) == S("AAA", "day", "pc_falling") and sigs(pair(v(-0.20, po=1400), v(-0.20))) == []
assert sigs(pair(v(-0.20, co=0), v(-0.20))) == []                                      # no ratio
# ── uneven legs: left out unless the same signal shows on an equidistant pair of the stock ──
moved = pair(v(-0.30, spot=110.0), v(-0.20))                                              # put 27% out, call 9%
assert sigs(moved) == []
assert sigs(moved, pair(v(-0.30), v(-0.20), pid=2, exp="2027-03-19")) == S("AAA", "day", "put_build") * 2
# ── the card's numbers and sentence come from code ──
g = C.compute({"evening": EV, "pairs": [pair(v(-0.31, piv=0.70, po=2300), v(-0.18, piv=0.58, po=1400))], "reports": {"AAA": ["2026-12-18", "2026-11-01"]}})
by = {x["signal"]: x for x in g}
assert set(by) == {"put_build", "pc_rising"}, set(by)
b = by["put_build"]
assert b["direction"] == "put" and b["kind"] == "iv" and b["leg"] == "put IV" and abs(b["move_pts"] + 13) < 1e-9 and b["earnings"] == "2026-12-18"
assert b["sentence"] == "Feb 19 puts got dearer relative to calls: gap −18 → −31 points, P/C (open interest) 1.4 → 2.3; the put leg moved, since Dec 17.", b["sentence"]
assert by["pc_rising"]["kind"] == "pc" and by["pc_rising"]["direction"] == "put"
only_pc = C.compute({"evening": EV, "pairs": [pair(v(-0.20, po=3000), v(-0.20))], "reports": {}})[0]
assert "IV diff little changed" in only_pc["sentence"], only_pc["sentence"]
assert C.compute({"evening": EV, "pairs": [pair(v(0.06), v(-0.20))]})[0]["direction"] == "call"       # flipped to calls
assert C.compute({"evening": None, "pairs": []}) == []

# ── database: inputs, nightly save, route ──
import app as A  # noqa: E402
import db as D  # noqa: E402
D.init_db()


def snap(tk, exp, ps, cs, diff, piv=0.6, po=2000, co=1000):
    return {"ticker": tk, "expiry": exp, "dte": 60, "otm_pct": 20, "spot": 100.0, "put_strike": ps, "call_strike": cs, "put_iv": piv,
            "call_iv": piv + diff, "iv_diff": diff, "put_volume": 900, "call_volume": 500, "put_oi": po, "call_oi": co, "pcr": 1.8,
            "call_mid": 1.0, "put_mid": 1.0, "bias": "put" if diff < 0 else "call"}


def evening(d, rows, vals, rule="dte183"):
    D.save_wing_snapshot("u1", rows, d, rule)
    followed = D.open_wing_pairs(d)
    D.save_wing_pair_days(d, followed, {p["id"]: vals[p["ticker"]] for p in followed if p["ticker"] in vals}, rule)


tv = lambda diff, piv=0.6, po=2000, co=1000, passes=True, reason=None: {
    "spot": 100.0, "put_iv": piv, "call_iv": piv + diff, "iv_diff": diff, "put_volume": 900, "call_volume": 500, "put_oi": po,
    "call_oi": co, "pcr": 1.8, "passes": passes, "reason": reason}
X = "2027-02-19"
evening(date(2026, 12, 16), [snap("OLD", X, 80.0, 120.0, -0.20)], {}, rule=None)          # before the 6-month rule
evening(date(2026, 12, 17), [snap("AAA", X, 80.0, 120.0, -0.18), snap("BBB", "2027-03-19", 80.0, 120.0, 0.10)],
        {"OLD": tv(-0.20)})
with D._engine.begin() as c:
    c.execute(D.text("INSERT INTO report_calendar (ticker, report_date) VALUES ('AAA', '2026-12-18')"))
evening(date(2026, 12, 18), [snap("AAA", X, 80.0, 120.0, -0.31)],
        {"AAA": tv(-0.31, piv=0.70, po=2300, co=1000), "BBB": tv(0.02, passes=False, reason="skew_faded"), "OLD": tv(-0.40)})
inp = D.wing_change_inputs(date(2026, 12, 18))
assert inp["evening"] == "2026-12-18" and inp["sessions"]["day"] == "2026-12-17", inp["sessions"]
assert inp["rule_since"]["dte183"] == "2026-12-17" and inp["reports"] == {"AAA": ["2026-12-18"]}
fired = C.compute(inp)
got = sorted((g["ticker"], g["window"], g["signal"]) for g in fired)
# AAA: day 1 = Dec 17, so the day and since-day-1 windows are the same evening; OLD's Dec 16 day 1 is under the old rule
assert got == [("AAA", "d1", "put_build"), ("AAA", "day", "put_build"),        # P/C 2.0 → 2.3: below the minimum
               ("BBB", "d1", "call_fade"), ("BBB", "day", "call_fade"), ("OLD", "day", "put_build")], got   # BBB dropped off: skew faded
assert all(g["earnings"] == "2026-12-18" for g in fired if g["ticker"] == "AAA")
assert D.save_wing_signals(date(2026, 12, 18), fired, C.RULES_VERSION) == 5
assert D.save_wing_signals(date(2026, 12, 18), [{**fired[0], "move_pts": 99}], "later") == 1   # re-run: the first run's rows stand
with D._engine.connect() as c:
    assert c.execute(D.text("SELECT COUNT(*) FROM wing_signal_days")).scalar() == 5
    row = c.execute(D.text("SELECT rules_version, detail FROM wing_signal_days WHERE pair_id = :p AND win = :w AND signal = :s"),
                    {"p": fired[0]["pair_id"], "w": fired[0]["window"], "s": fired[0]["signal"]}).first()
    assert row[0] == C.RULES_VERSION and '"move_pts":99' not in row[1] and "sentence" not in row[1]
assert D.wing_change_inputs(date(2026, 1, 1))["evening"] is None

cl = A.app.test_client()
agent = {"Authorization": "Bearer " + "k" * 24}
assert cl.get("/api/options-skew/changes?as_of=2026-12-18").status_code == 401
r = cl.get("/api/options-skew/changes?as_of=2026-12-18", headers=agent)
j = r.get_json()
assert r.status_code == 200 and j["evening"] == "2026-12-18" and j["tracking_since"] == "2026-12-17" and len(j["signals"]) == 5, j
assert j["rules_version"] == C.RULES_VERSION and r.headers["Cache-Control"] == "no-store"
jd = cl.get("/api/options-skew/changes?as_of=2026-12-18&window=day", headers=agent).get_json()
assert jd["window"] == "day" and len(jd["signals"]) == 3 and jd["counts"] == {"day": 3, "mtd": 0, "m3": 0, "d1": 2}, jd["counts"]
assert cl.get("/api/options-skew/changes?as_of=x", headers=agent).status_code == 400
assert cl.post("/api/options-skew/changes", headers=agent).status_code == 403

# ── live overlay (#145 slice 2): a finished live scan compared as a provisional evening, nothing stored ──
live = [{**snap("AAA", X, 80.0, 120.0, -0.42, piv=0.75, po=2300), "expiry_rule": "dte183"},
        {**snap("ZZZ", X, 80.0, 120.0, -0.30), "expiry_rule": "dte183"}]                 # not a followed pair: ignored
li = D.wing_change_inputs(date(2026, 12, 19), live=live)
assert li["evening"] == "2026-12-19" and li["sessions"]["day"] == "2026-12-18", li["sessions"]
pa = {p["ticker"]: p for p in li["pairs"]}
assert pa["AAA"]["now"]["iv_diff"] == -0.42 and pa["AAA"]["now"]["passes"] is True and pa["BBB"]["now"] is None, pa
lf = sorted((g["ticker"], g["window"], g["signal"]) for g in C.compute(li))
assert ("AAA", "day", "put_build") in lf and not any(t == "BBB" for t, _, _ in lf), lf      # BBB not returned: not judged
assert D.wing_change_inputs(date(2026, 12, 18), live=live)["live_note"] == "evening stored"     # tonight already stored
flip = D.wing_change_inputs(date(2026, 12, 19), live=[{**snap("AAA", X, 80.0, 120.0, 0.08), "expiry_rule": "dte183"}])
assert next(p for p in flip["pairs"] if p["ticker"] == "AAA")["now"]["passes"] is False
assert ("AAA", "day", "flipped") in {(g["ticker"], g["window"], g["signal"]) for g in C.compute(flip)}
# a live scan with lowered minimums is still judged at the evening's rules: thin trading is never a signal
thin = D.wing_change_inputs(date(2026, 12, 19), live=[{**snap("AAA", X, 80.0, 120.0, -0.42), "put_volume": 20, "expiry_rule": "dte183"}])
tn = next(p for p in thin["pairs"] if p["ticker"] == "AAA")["now"]
assert tn["passes"] is False and "thin_volume" in tn["reason"] and not [g for g in C.compute(thin) if g["ticker"] == "AAA"], tn
small = D.wing_change_inputs(date(2026, 12, 19), live=[{**snap("AAA", X, 80.0, 120.0, -0.03), "expiry_rule": "dte183"}])
assert "skew_faded" in next(p for p in small["pairs"] if p["ticker"] == "AAA")["now"]["reason"]
with D._engine.connect() as c:
    assert c.execute(D.text("SELECT COUNT(*) FROM wing_signal_days")).scalar() == 5                # nothing stored
_ny = A._ny_today
A._ny_today = lambda: date(2026, 12, 19)
try:
    login = {"Authorization": "Bearer " + A._VALID_TOKEN}
    r = cl.post("/api/options-skew/changes/live", json={"rows": live, "window": "day"}, headers=login)
    j = r.get_json()
    assert r.status_code == 200 and j["live"] and j["evening"] == "2026-12-19" and j["matched"] == 1 and j["rows"] == 2, j
    assert ("AAA", "put_build") in {(g["ticker"], g["signal"]) for g in j["signals"]} and r.headers["Cache-Control"] == "no-store"
    assert all(g["window"] == "day" for g in j["signals"])
    assert cl.post("/api/options-skew/changes/live", json={"rows": "x"}, headers=login).status_code == 400
    assert cl.post("/api/options-skew/changes/live", json={"rows": live}, headers=agent).status_code == 403   # agent key: GET only
    assert cl.post("/api/options-skew/changes/live", json={"rows": live}).status_code == 401
finally:
    A._ny_today = _ny
print("wing_changes_test: ok", D._engine.dialect.name)
