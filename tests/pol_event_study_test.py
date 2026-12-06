"""Political event study on synthetic prices with known answers (no network, no DB).
    python tests/pol_event_study_test.py"""
import os, sys
from datetime import date, timedelta
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pol_event_study as S  # noqa: E402

# trading days: weekdays from 2020-01-01 for ~3 years
days, d = [], date(2020, 1, 1)
while len(days) < 800:
    if d.weekday() < 5:
        days.append(d.isoformat())
    d += timedelta(days=1)

def series(daily):           # constant daily growth
    return {x: 100 * (1 + daily) ** i for i, x in enumerate(days)}

CL = {"SPY": series(0.0002), "XLK": series(0.0004), "AAA": series(0.0010), "BBB": series(0.0004)}
for s in S.SECTOR_ETF.values():
    CL.setdefault(s, series(0.0002))
fetched = []
def fetch(sym, start):
    fetched.append(sym)
    return {k: v for k, v in CL.get(sym, {}).items() if k >= start}

T = lambda **k: {"chamber": "House", "type": "Purchase", "amount": "$50,001 - $100,000", "sector": "Technology", **k}
trades = [
    T(ticker="AAA", name="Alice", trade_date="2020-02-03", disc_date="2020-03-02"),
    T(ticker="AAA", name="Bob",   trade_date="2020-02-10", disc_date="2020-03-02"),     # same day -> one event
    T(ticker="AAA", name="Carol", trade_date="2020-03-01", disc_date="2020-03-20"),     # cluster (others within 30d)
    T(ticker="AAA", name="Alice", trade_date="2020-03-05", disc_date="2020-03-25"),     # repeat (Alice in prior 30d)
    T(ticker="BBB", name="Dan", chamber="Senate", amount="$1,001 - $15,000", trade_date="2020-04-01", disc_date="2020-04-20"),
    T(ticker="ZZZ", name="Eve", trade_date="2020-05-01", disc_date="2020-05-10"),       # no history -> missing
    T(ticker="AAA", name="Fay", type="Sale (Full)", trade_date="2020-06-01", disc_date="2020-06-15"),
    T(ticker="AAA", name="Gus", type="Exchange", trade_date="2020-06-01", disc_date="2020-06-15"),  # ignored
]
ev = S.build_events(trades)
assert len(ev) == 6, [(e["ticker"], e["side"], e["disc_date"]) for e in ev]
a1, a2, a3 = [e for e in ev if e["ticker"] == "AAA" and e["side"] == "buy"]
assert a1["n_members"] == 2 and a1["cluster"] and not a1["repeat"] and a1["trade_date"] == "2020-02-03" and a1["lag"] == 28
assert a2["cluster"] and not a2["repeat"]
assert a3["cluster"] and a3["repeat"]
bbb = next(e for e in ev if e["ticker"] == "BBB")
assert bbb["chamber"] == "Senate" and not bbb["cluster"] and bbb["amount"] == 8000.5

p = S.run_study(trades, fetch, since="2020-01-01")
assert p["coverage"]["events"] == 6 and p["coverage"]["tickers_missing_history"] == 1 and "ZZZ" in p["coverage"]["missing_sample"]

bench = {k: (v, sorted(v)) for k, v in CL.items()}
for e in ev:
    if e["ticker"] in CL:
        S.event_returns(e, CL[e["ticker"]], bench)
# AAA grows 0.10%/day, XLK 0.04%/day: over 21 trading days excess = 1.001^21 - 1.0004^21
exp = ((1.001 ** 21) - (1.0004 ** 21)) * 100
got = a1["ret"]["disc"]["1m"]["vs_sector"]
assert abs(got - exp) < 0.01, (got, exp)
exp_spy = ((1.001 ** 21) - (1.0002 ** 21)) * 100
assert abs(a1["ret"]["disc"]["1m"]["vs_spy"] - exp_spy) < 0.01
# disclosure entry is the first close AFTER disc_date
i0 = days.index("2020-03-03")
assert abs(a1["ret"]["disc"]["1m"]["raw"] - (CL["AAA"][days[i0 + 21]] / CL["AAA"]["2020-03-03"] - 1) * 100) < 1e-3
# BBB tracks its sector ETF exactly -> ~0 excess
assert abs(bbb["ret"]["disc"]["6m"]["vs_sector"]) < 1e-6

s = p["summary"]
assert s["all buys"]["events"] == 4 and s["buys >= $50K"]["events"] == 3 and s["buys, Senate"]["events"] == 1
assert s["buys, cluster"]["events"] == 3 and s["buys, repeat buyer"]["events"] == 1 and s["all sells"]["events"] == 1
assert s["all buys"]["1m"]["vs_sector"]["n"] == 4

# calendar time: holdings exist but stay below CT_MIN_HOLDINGS (5) -> no months counted
assert p["calendar_time"]["all buys"] == {}
S.CT_MIN_HOLDINGS = 1
ct = S.calendar_time([e for e in ev if e.get("ret")], {k: S.month_end_closes(v) for k, v in CL.items()}, "buy")
assert ct["1m"]["months"] >= 1 and ct["1m"]["monthly_vs_sector"]["mean"] > 0, ct["1m"]
assert ct["12m"]["months"] > ct["1m"]["months"]

# ── #7: into weakness and Keith's composite ─────────────────────────────────
# a stock that fell ~25% from the prior year-end into a June trade: YTD <= -20% -> into weakness
wd = [x for x in days if x <= "2021-12-31"]
fall = {x: (100.0 if x <= "2020-12-31" else 100.0 * (0.998 ** (i - wd.index("2020-12-31")))) for i, x in enumerate(wd)}
e = {"trade_date": "2021-06-15"}
S.weakness(e, fall)
assert e["pre_ytd"] is not None and e["pre_ytd"] <= -20 and e["into_weak"] is True, e
# flat stock: not weak; no trade date or history starting after the anchors: unknown (None), never "weak"
e2 = {"trade_date": "2021-06-15"}; S.weakness(e2, {x: 100.0 for x in wd})
assert e2["into_weak"] is False and e2["pre_qtd"] == 0 and e2["pre_ytd"] == 0, e2
e3 = {"trade_date": None}; S.weakness(e3, fall)
assert e3["into_weak"] is None
late = {x: v for x, v in fall.items() if x >= "2021-05-01"}
e4 = {"trade_date": "2021-06-15"}; S.weakness(e4, late)
assert e4["pre_ytd"] is None and e4["pre_qtd"] is None and e4["into_weak"] is None, e4   # anchors before history
# QTD alone can make it weak: -10% since the quarter start (Mar 31), YTD only -10%
qt = {x: (100.0 if x <= "2021-03-31" else 89.0) for x in wd}
e5 = {"trade_date": "2021-05-03"}; S.weakness(e5, qt)
assert e5["pre_qtd"] == -11.0 and e5["into_weak"] is True, e5
# a trade dated after its disclosure (data error): weakness unknown, never computed from a post-entry close
e7 = {"trade_date": "2021-05-03", "disc_date": "2021-04-20"}; S.weakness(e7, qt)
assert e7["into_weak"] is None and e7["pre_qtd"] is None, e7
# look-ahead: closes after the trade date never matter
qt2 = dict(qt); qt2.update({x: 50.0 for x in wd if x > "2021-05-03"})
e6 = {"trade_date": "2021-05-03"}; S.weakness(e6, qt2)
assert e6 == e5, (e6, e5)

base = {"side": "buy", "amount": 175000.5, "into_weak": True, "repeat": False, "cluster": True, "chamber": "House"}
assert S.is_composite(base)
assert not S.is_composite({**base, "amount": 75000.5})              # $50,001–$100,000 band: midpoint not > $100K
assert not S.is_composite({**base, "amount": 100000})               # strictly above
assert not S.is_composite({**base, "into_weak": None})              # unknown weakness never qualifies
assert not S.is_composite({**base, "cluster": False})
assert S.is_composite({**base, "cluster": False, "repeat": True})
assert not S.is_composite({**base, "side": "sell"})
assert S.GROUPS["Keith's composite, House"](base) and not S.GROUPS["Keith's composite, Senate"](base)

# definition hash: stable, changes with the sample window and with a threshold
d1 = S.definition("2026-01-01")
assert d1 == S.definition("2026-01-01") and d1 != S.definition("2012-01-01")
S.COMPOSITE_MIN = 100_001
assert S.definition("2026-01-01") != d1
S.COMPOSITE_MIN = 100_000

# composite test: < 30 events -> insufficient evidence, counts by chamber, 6m only from complete windows
mk = lambda n6, ch: {**base, "chamber": ch, "ret": {"disc": {"1m": {"vs_sector": 1.0}, "3m": {"vs_sector": 2.0},
                                                             **({"6m": {"vs_sector": 3.0}} if n6 else {})}}}
evs = [mk(True, "Senate")] * 3 + [mk(False, "House")] * 7
ctst = S.composite_test(evs, {})
assert ctst["events"] == 10 and ctst["events_by_chamber"] == {"Senate": 3, "House": 7}, ctst
assert ctst["events_with_complete_6m"] == 3 and ctst["event_excess_vs_sector"]["1m"]["n"] == 10
assert ctst["verdict"].startswith("insufficient evidence"), ctst
assert S.composite_test(evs * 3, {})["verdict"].startswith("insufficient evidence (no calendar-time")
six = lambda mean, t: {"6m": {"monthly_vs_sector": {"n": 20, "mean": mean, "t": t}}}
assert S.composite_test(evs * 3, six(0.8, 2.3))["verdict"] == "supported"
assert S.composite_test(evs * 3, six(0.8, 1.5))["verdict"] == "not supported"
assert S.composite_test(evs * 3, six(-0.5, -2.5))["verdict"] == "not supported"
assert S.composite_test(evs, six(0.8, 2.3))["verdict"].startswith("insufficient evidence (10 events")
# FMP trouble: most tickers without history -> error (retried), never an "ok" study on a thin sample
S.MIN_MISSING_FOR_ERROR = 1
try:
    S.run_study(trades, lambda sym, st: {} if sym in ("AAA", "BBB") else fetch(sym, st), since="2020-01-01")
    raise AssertionError("expected an error")
except RuntimeError as ex:
    assert "no price history" in str(ex), ex
S.MIN_MISSING_FOR_ERROR = 5

# the study payload carries the second pre-set test, the into-weakness coverage and the definition
assert p["second_test"]["group"] == "Keith's composite" and "composite" in p and "into_weak_coverage" in p
S.CT_MIN_HOLDINGS = 5                                               # (lowered above for the CT check)
assert p["coverage"]["definition"] == S.definition("2020-01-01")
assert "Keith's composite" in p["summary"] and "Keith's composite" in p["calendar_time"]
assert S.trades_since("2026-01-01") == "2025-11-17" and S.trades_since("2012-01-01") is None
print("POL EVENT STUDY OK")
