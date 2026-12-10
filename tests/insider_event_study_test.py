"""insider-scanner #12: insider-buying event study on the political study's harness. Events per (ticker, Form 4 filing
date), entry after the filing date, attributes looking back only (role, conviction, large, cluster, into weakness,
10b5-1), the pre-set primary test, Holm-adjusted p-values, the auto-run in event_study_auto's slot (after the
political study, one at a time, once per definition). Offline: temp SQLite, fake FMP.
Run: python tests/insider_event_study_test.py
"""
import os
import sys
import tempfile
import time
from datetime import date, timedelta

os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(tempfile.mkdtemp(), "t.db"))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as A  # noqa: E402
import db as D  # noqa: E402
import scanner  # noqa: E402
import pol_event_study as P  # noqa: E402
import insider_event_study as I  # noqa: E402
from sqlalchemy import text  # noqa: E402

A._scheduler.shutdown(wait=False)

# ── harness pieces ──
assert P.holm({"a": 0.01, "b": 0.04, "c": 0.03, "d": None}) == {"a": 0.03, "b": 0.06, "c": 0.06, "d": None}
assert P.p_one_sided(None) is None and P.p_one_sided(0) == 0.5 and P.p_one_sided(2.0) < 0.025 < P.p_one_sided(1.9)

# ── tiers (= insider-scanner main._insider_tier) ──
assert I.tier_of("Director, Chief Executive Officer, 10% Owner") == "C-Suite"
assert I.tier_of("SVP Operations") == "Officer" and I.tier_of("Vice President") == "Officer"
assert I.tier_of("Director") == "Director" and I.tier_of("10% Owner") == "10% Owner" and I.tier_of("") == "Unknown"


def row(tk, name, filed, traded, k, role="Director", tier=None, pct=None, new=0, plan=None, nom=None, tt="Purchase"):
    return {"ticker": tk, "insider_name": name, "filing_date": filed, "trade_date": traded, "value_k": k,
            "insider_role": role, "insider_tier": tier, "holding_pct_change": pct, "is_new_position": new,
            "planned_10b5_1": plan, "non_open_market": nom, "transaction_type": tt}


R = [
    row("AAA", "CEO A", "2026-02-03", "2026-02-02", 50, role="Chief Executive Officer", pct=30),       # conviction
    row("AAA", "Dir B", "2026-02-10", "2026-02-09", 20),
    row("AAA", "Dir C", "2026-02-12", "2026-02-11", 20),                                             # 3 within 14d
    row("AAA", "Dir C", "2026-02-12", "2026-02-11", 5),                                              # same event
    row("AAA", "Dir D", "2026-03-30", "2026-04-02", 10),                       # trade after filing: entry by filing
    row("BBB", "Owner", "2026-03-02", "2026-03-01", 5000, role="10% Owner"),   # 10% owner: never large / weak_q
    row("CCC", "VP", "2026-03-05", "2026-03-04", 1500, role="SVP Sales", new=1, plan=0),    # large + new position
    row("CCC", "Gift", "2026-03-06", "2026-03-04", 900, nom=1),                 # flagged non-open-market: dropped
    row("CCC", "Sale", "2026-03-06", "2026-03-04", 900, tt="Sale"),            # not a purchase: dropped
    row("bad ticker!", "X", "2026-03-06", "2026-03-04", 900),
]
ev = I.build_events([dict(r) for r in R], {"AAA": "Technology", "CCC": "Healthcare"})
by = {(e["ticker"], e["disc_date"]): e for e in ev}
assert len(ev) == 6, [(e["ticker"], e["disc_date"]) for e in ev]
a1, a2, a3, a4 = by[("AAA", "2026-02-03")], by[("AAA", "2026-02-10")], by[("AAA", "2026-02-12")], by[("AAA", "2026-03-30")]
assert a1["tier"] == "C-Suite" and a1["conv"] and not a1["cluster"] and a1["sector"] == "Technology", a1
assert not a2["cluster"] and a3["cluster"] and a3["n_insiders"] == 1 and a3["value_k"] == 25.0, (a2, a3)   # look-back only
assert a4["trade_date"] == "2026-03-30" and not a4["cluster"], a4                 # bad trade date -> filing date
b = by[("BBB", "2026-03-02")]
assert b["tier"] == "10% Owner" and not b["large"] and not b["weak_ok"] and b["sector"] == "", b
c = by[("CCC", "2026-03-05")]
assert c["large"] and c["new_position"] and c["conv"] and c["planned"] is False and c["tier"] == "Officer", c
assert a1["planned"] is None
assert I.radar_signal(a1) and I.radar_signal(a3) and I.radar_signal(c) and not I.radar_signal(b)
assert not I.radar_signal(a2)
a2["into_weak"] = True
assert not a2["weak_ok"] and not I.weak_q(a2)         # into weakness but $20K: not the Radar's weak_q
a2["weak_ok"] = True
assert I.weak_q(a2) and I.radar_signal(a2)
a2["into_weak"] = a2["weak_ok"] = False
# the Radar's row filter (#12 review): director fees in stock (3+ directors, small, near a quarter-end, same trade
# date) and 10b5-1 planned buys never make a cluster or any signal flag; they stay events of their own groups
Q = [row("DDD", n, "2026-04-02", "2026-03-31", 30, pct=0.5) for n in ("D1", "D2", "D3")]
Q += [row("EEE", "CEO E", "2026-05-04", "2026-05-01", 2000, role="Chief Executive Officer", new=1, plan=1)]
Q += [row("FFF", n, "2026-05-04", "2026-05-01", 30) for n in ("F1", "F2", "F3")]      # not near a quarter-end
eq = {e["ticker"]: e for e in I.build_events([dict(r) for r in Q])}
assert eq["DDD"]["comp_pattern"] and not eq["DDD"]["cluster"] and not I.radar_signal(eq["DDD"]), eq["DDD"]
assert eq["EEE"]["planned"] is True and not eq["EEE"]["conv"] and not eq["EEE"]["large"] and not I.radar_signal(eq["EEE"]), eq["EEE"]
assert eq["FFF"]["cluster"] and not eq["FFF"]["comp_pattern"] and I.radar_signal(eq["FFF"]), eq["FFF"]
assert I.GROUPS["director-fee pattern"](eq["DDD"]) and I.GROUPS["10b5-1 planned"](eq["EEE"])
# point in time: the third director's Form 4 filed later doesn't make the first two a fee pattern on their own day
Q2 = [row("GGG", "G1", "2026-04-01", "2026-03-31", 30, pct=0.5), row("GGG", "G2", "2026-04-01", "2026-03-31", 30, pct=0.5),
      row("GGG", "G3", "2026-04-06", "2026-03-31", 30, pct=0.5), row("GGG", "G4", "2026-04-06", "2026-03-31", 30, pct=0.5)]
eg = {e["disc_date"]: e for e in I.build_events([dict(r) for r in Q2])}
assert not eg["2026-04-01"]["comp_pattern"] and eg["2026-04-06"]["comp_pattern"] and not eg["2026-04-06"]["cluster"], eg
# the run-time cap stops the run (error), never stores a cut-short sample as missing tickers
_n = [0]
def capped(sym, start):
    _n[0] += 1
    if _n[0] > 14:                                 # 12 benchmarks, then a couple of tickers
        raise P.RunCapExceeded("stopped")
    return {d_: 100.0 for d_ in ("2026-01-02", "2026-06-30", "2026-12-01")}
_many = [row(f"T{i:02d}", "X", "2026-02-03", "2026-02-02", 50) for i in range(40)]
try:
    I.run_study([dict(r) for r in _many], capped)
    raise AssertionError("cap not raised")
except P.RunCapExceeded:
    pass
assert P.p_one_sided(2.0, 12) == 0.0354 and P.p_one_sided(2.0) == 0.0228

assert set(I.GROUPS) >= {"all buys", I.PRIMARY, "C-Suite", "cluster (3+ insiders, 14d)", "into weakness, >= $100K"}

# ── the run: stored rows + ticker_metadata in the shared DB; auto-run after the political study ──
with D._engine.begin() as cx:
    cx.execute(text("""CREATE TABLE IF NOT EXISTS form4_transactions (id INTEGER PRIMARY KEY AUTOINCREMENT,
        fetched_at TEXT, filing_date TEXT NOT NULL, trade_date TEXT, ticker TEXT NOT NULL, company_name TEXT,
        insider_name TEXT, insider_role TEXT, transaction_type TEXT, value_k REAL, holding_pct_change REAL,
        is_new_position INTEGER, insider_tier TEXT, planned_10b5_1 INTEGER, non_open_market INTEGER)"""))
    for r in R + [row("OLD", "Z", "1999-01-05", "1999-01-04", 10)]:
        cx.execute(text("""INSERT INTO form4_transactions (fetched_at, filing_date, trade_date, ticker, insider_name,
            insider_role, transaction_type, value_k, holding_pct_change, is_new_position, insider_tier, planned_10b5_1,
            non_open_market) VALUES ('x', :filing_date, :trade_date, :ticker, :insider_name, :insider_role,
            :transaction_type, :value_k, :holding_pct_change, :is_new_position, :insider_tier, :planned_10b5_1,
            :non_open_market)"""), r)
    cx.execute(text("INSERT INTO ticker_metadata (ticker, company_name, sector) VALUES ('AAA', 'A', 'Technology')"))

calls = []


def fake_fmp(url, params=None, *a, **k):
    sym = (params or {}).get("symbol")
    calls.append((sym, params["from"]))
    out, d, i = [], date.fromisoformat(params["from"]), 0
    while d <= date.today():
        if d.weekday() < 5:
            out.append({"date": d.isoformat(), "close": 100.0 * (1.001 ** i if sym == "AAA" else 1.0)})
            i += 1
        d += timedelta(days=1)
    return out


scanner._fmp_get = fake_fmp


def wait():
    for _ in range(1200):
        if not I.STATE.get("running") and not P.STATE.get("running"):
            return
        time.sleep(0.05)
    raise AssertionError("study did not finish")


# the political study has never run: event_study_auto runs it first, not the insider study
r = A._event_study_auto()
assert r["status"] in ("started", "skipped") and "insider" not in str(r), r
wait()
r = A._event_study_auto()                     # political done -> the insider study gets the slot
assert r == {"status": "started", "run_id": r["run_id"]}, r
wait()
L = I.latest()
assert L["status"] == "ok" and L["definition"] == I.definition(I.AUTO_SINCE), (L.get("status"), L.get("error"))
p = L["payload"]
cov = p["coverage"]
assert cov["events"] == 6 and cov["tickers"] == 3 and cov["first_filing"] == "2026-02-03", cov   # OLD is before the sample
assert p["primary"]["group"] == I.PRIMARY and p["primary"]["verdict"].startswith("insufficient evidence"), p["primary"]
assert p["primary"]["events"] == 3, p["primary"]                                            # a1, a3, c
assert set(p["ct6m_p"]) == set(I.GROUPS) and p["summary"]["all buys"]["events"] == 6
e1m = p["summary"]["C-Suite"]["1m"]["vs_sector"]
assert e1m["n"] == 1 and e1m["mean"] > 0, e1m                 # AAA rises vs a flat XLK
assert p["resources"]["auto"] is True and p["resources"]["rows_loaded"] == 9, p["resources"]   # purchases since 1999-11-17
assert "OLD" not in [s_ for s_, _ in calls]
syms = [s for s, _ in calls]
assert "AAA" in syms and "SPY" in syms and "XLK" in syms
assert ("AAA", "2025-12-21") in calls, [c for c in calls if c[0] == "AAA"]     # from the year-end before the first trade
assert ("SPY", "2025-12-21") in calls, [c for c in calls if c[0] == "SPY"]     # benchmarks too, not since 2000
n = len(calls)
import pol_event_study as _P                 # both done: the slot passes to the political full-history run (#84)
_full, _orig_auto = [], _P.auto_run
_P.auto_run = lambda since=_P.AUTO_SINCE, study="political": (
    (_full.append(study) or {"status": "skipped", "why": "full (test)"}) if study == _P.FULL_STUDY else _orig_auto(since, study))
r2 = A._event_study_auto()
_P.auto_run = _orig_auto
assert r2 == {"status": "skipped", "why": "full (test)"} and _full == [_P.FULL_STUDY] and len(calls) == n, r2   # insider not re-run
assert A.app.test_client().get("/api/insider/event-study").status_code == 401     # login token needed
print("INSIDER EVENT STUDY OK")
