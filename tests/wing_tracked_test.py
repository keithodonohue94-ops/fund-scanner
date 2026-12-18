"""Options skew: followed pairs as the tab reads them (insider-scanner #139 section 2).   python tests/wing_tracked_test.py
GET /api/options-skew/tracked = db.wing_tracked: baselines (day / MTD / 3 months / day 1), blanks before day 1 and on gaps,
weekend and month-start baselines, drop-off reasons as stored, expiry, duplicates across universes, per-stock streaks.
SQLite by default; set TEST_PG_URL to an empty Postgres database to run the same checks there."""
import os, sys, tempfile, threading
from datetime import date
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ["DATABASE_URL"] = os.environ.get("TEST_PG_URL") or "sqlite:///" + os.path.join(tempfile.mkdtemp(), "t.db")
os.environ.setdefault("OSPREY_PASSWORD", "x")
os.environ.setdefault("OSPREY_SECRET", "y")
os.environ["AGENT_READ_KEY"] = "k" * 24
threading.Thread.start = lambda self: None
import app as A  # noqa: E402
import db as D  # noqa: E402
D.init_db()

assert D._months_back(date(2026, 12, 18), 3) == date(2026, 9, 18)
assert D._months_back(date(2027, 5, 31), 3) == date(2027, 2, 28)
assert D._months_back(date(2027, 1, 15), 3) == date(2026, 10, 15)
assert D._months_back(date(2028, 5, 31), 3) == date(2028, 2, 29)


def pair(t, exp, ps, cs, diff, bias=None, po=2000, co=1000, pv=900, cv=500):
    piv = 0.5 - diff / 2
    return {"ticker": t, "expiry": exp, "dte": 30, "otm_pct": 20, "spot": 100.0, "put_strike": ps, "call_strike": cs,
            "put_iv": piv, "call_iv": piv + diff, "iv_diff": diff, "put_volume": pv, "call_volume": cv, "put_oi": po,
            "call_oi": co, "pcr": round(pv / cv, 3), "call_mid": 1.0, "put_mid": 1.0,
            "bias": bias or ("put" if diff < 0 else "call")}


def evening(d, scan, follow=None):
    """What the EOD does: save the scan (per universe), then store each followed pair's evening and register new ones."""
    for u, rows in scan.items():
        D.save_wing_snapshot(u, rows, d, "dte183")
    followed = D.open_wing_pairs(d)
    vals = {}
    for p in followed:
        v = (follow or {}).get(p["ticker"] + str(p["put_strike"]))
        if v is not None:
            vals[p["id"]] = v
    D.save_wing_pair_days(d, followed, vals, "dte183")


def val(diff, passes=True, reason=None):
    return {"spot": 100.0, "put_iv": 0.5 - diff / 2, "call_iv": 0.5 + diff / 2, "iv_diff": diff, "put_volume": 900,
            "call_volume": 500, "put_oi": 2000, "call_oi": 1000, "pcr": 1.8, "passes": passes, "reason": reason}


EXP, SHORT = "2027-03-19", "2026-12-24"
# Sep 3 (Thu): AAA put pair qualifies (day 1), in two universes. BBB appears later.
evening(date(2026, 9, 3), {"u1": [pair("AAA", EXP, 80.0, 120.0, -0.10)], "u2": [pair("AAA", EXP, 80.0, 120.0, -0.10)]})
evening(date(2026, 9, 4), {"u1": [pair("AAA", EXP, 80.0, 120.0, -0.11)]}, {"AAA80.0": val(-0.11)})
evening(date(2026, 11, 30), {"u1": [pair("AAA", EXP, 80.0, 120.0, -0.12), pair("BBB", EXP, 50.0, 70.0, 0.08)]},
        {"AAA80.0": val(-0.12)})
# Dec 1: BBB has no row (a gap is not a zero), AAA passes; CCC short-dated pair starts
evening(date(2026, 12, 1), {"u1": [pair("AAA", EXP, 80.0, 120.0, -0.13), pair("CCC", SHORT, 10.0, 14.0, -0.07)]},
        {"AAA80.0": val(-0.13)})
D._engine.dispose()
with D._engine.begin() as c:   # simulate a gap: delete BBB's Dec 1 row (missing quote rows are stored; this is the seed's gap)
    c.execute(D.text("DELETE FROM wing_pair_days WHERE pair_id = (SELECT id FROM wing_pairs WHERE ticker = 'BBB') "
                     "AND snapshot_date = :d").bindparams(D.bindparam("d", type_=D.Date)), {"d": date(2026, 12, 1)})
# Fri Dec 4: AAA widens; BBB skew faded (not in the scan); CCC no quote
evening(date(2026, 12, 4), {"u1": [pair("AAA", EXP, 80.0, 120.0, -0.16)]},
        {"AAA80.0": val(-0.16), "BBB50.0": val(0.02, False, "skew_faded")})
# Mon Dec 7: AAA flips (still in the scan, as a call pair); BBB thin volume only
evening(date(2026, 12, 7), {"u1": [pair("AAA", EXP, 80.0, 120.0, 0.06)]},
        {"AAA80.0": val(0.06, False, "flipped"), "BBB50.0": val(0.09, False, "thin_volume"), "CCC10.0": val(-0.07)})

# ── as of Monday Dec 7 (stored view) ──
t = D.wing_tracked(date(2026, 12, 7))
s = t["sessions"]
assert s == {"latest": "2026-12-07", "prev": "2026-12-04", "mtd": "2026-11-30", "m3": "2026-09-04"}, s   # weekend; month start
by = {p["ticker"]: p for p in t["pairs"]}
assert set(by) == {"AAA", "BBB", "CCC"} and len(t["pairs"]) == 3                       # AAA once across two universes
a = by["AAA"]
assert a["first_date"] == "2026-09-03" and a["side"] == "put" and abs(a["day1"]["iv_diff"] + 0.10) < 1e-9
assert abs(a["base"]["prev"] + 0.16) < 1e-9 and abs(a["base"]["mtd"] + 0.12) < 1e-9 and abs(a["base"]["m3"] + 0.11) < 1e-9
assert a["last"]["passes"] is False and a["last"]["reason"] == "flipped" and abs(a["last"]["iv_diff"] - 0.06) < 1e-9
b = by["BBB"]
assert b["first_date"] == "2026-11-30" and b["base"]["m3"] is None                       # window before day 1: blank
assert abs(b["base"]["mtd"] - 0.08) < 1e-9                                              # day 1 itself is a baseline
assert b["last"]["reason"] == "thin_volume" and abs(b["base"]["prev"] - 0.02) < 1e-9
c_ = by["CCC"]
assert c_["base"]["prev"] is None and c_["last"]["passes"] is True                       # Dec 4: no quote stored as missing
t4 = D.wing_tracked(date(2026, 12, 4))
c4 = {p["ticker"]: p for p in t4["pairs"]}["CCC"]
assert c4["last"]["passes"] is None and c4["last"]["reason"] == "missing_quote" and c4["last"]["iv_diff"] is None
assert {p["ticker"]: p for p in t4["pairs"]}["BBB"]["base"]["prev"] is None                # Dec 1 gap: blank, not 0
assert t4["sessions"]["mtd"] == "2026-11-30"

# live view on Tue Dec 8 (no evening yet): baselines move, latest = last evening
t8 = D.wing_tracked(date(2026, 12, 8))
assert t8["sessions"] == {"latest": "2026-12-07", "prev": "2026-12-07", "mtd": "2026-11-30", "m3": "2026-09-04"}, t8["sessions"]
# expiry: CCC gone after Dec 24
assert "CCC" not in {p["ticker"] for p in D.wing_tracked(date(2026, 12, 24))["pairs"]}
# before anything: empty, no error
e = D.wing_tracked(date(2026, 9, 1))
assert e["pairs"] == [] and e["sessions"]["latest"] is None

# ── a market holiday: the scan is saved under its date but no followed rows; it is not an evening ──
D.save_wing_snapshot("u1", [pair("AAA", EXP, 80.0, 120.0, 0.06)], date(2026, 12, 8), "dte183")   # stand-in holiday (Tue)
h = D.wing_tracked(date(2026, 12, 8), stored=True)
assert h["as_of"] == "2026-12-07" and h["sessions"]["prev"] == "2026-12-04" and h["sessions"]["latest"] == "2026-12-07", h["sessions"]
assert D.wing_tracked(date(2026, 12, 8))["sessions"]["prev"] == "2026-12-07"                 # live view that day: unchanged
assert D.wing_tracked(date(2026, 12, 8))["streaks"]["AAA"] == {"call": {"evenings": 1, "since": "2026-12-07"}}

# ── streaks: consecutive evening scans with a qualifying pair on that side ──
st = t["streaks"]
assert st["AAA"] == {"call": {"evenings": 1, "since": "2026-12-07"}}, st                    # flipped: put streak ended
assert D.wing_tracked(date(2026, 12, 4))["streaks"]["AAA"]["put"] == {"evenings": 5, "since": "2026-09-03"}
assert "BBB" not in st and "CCC" not in st

# ── ticker detail: every stored evening ──
td = D.wing_tracked(date(2026, 12, 7), "AAA")
aa = [p for p in td["pairs"] if p["ticker"] == "AAA"][0]
assert [d["date"] for d in aa["days"]] == ["2026-09-03", "2026-09-04", "2026-11-30", "2026-12-01", "2026-12-04", "2026-12-07"]
assert "days" not in [p for p in td["pairs"] if p["ticker"] == "BBB"][0]

# ── route: login or agent key, GET only; bad date 400; future as_of clamped ──
cl = A.app.test_client()
agent = {"Authorization": "Bearer " + "k" * 24}
assert cl.get("/api/options-skew/tracked?as_of=2026-12-07").status_code == 401
r = cl.get("/api/options-skew/tracked?as_of=2026-12-07&ticker=aaa", headers=agent)
assert r.status_code == 200 and r.get_json()["sessions"]["latest"] == "2026-12-07", r.get_json()
assert r.headers["Cache-Control"] == "no-store"
assert any("days" in p for p in r.get_json()["pairs"])
assert cl.get("/api/options-skew/tracked?as_of=nope", headers=agent).status_code == 400
assert cl.post("/api/options-skew/tracked", headers=agent).status_code == 403
print("wing_tracked_test: ok", D._engine.dialect.name)
