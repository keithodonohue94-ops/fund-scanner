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
print("POL EVENT STUDY OK")
