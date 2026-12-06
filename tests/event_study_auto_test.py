"""insider-scanner #7: the political event study's scheduled auto-run. Runs once per study definition (since
2026-01-01 = Keith's composite sample), loads only disclosures from 45 days before the sample, stores the definition
and its own resource use, and never re-runs a completed definition. Offline: temp SQLite, fake FMP.
Run: python tests/event_study_auto_test.py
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
import pol_event_study as S  # noqa: E402

_job = A._scheduler.get_job("event_study_auto")
assert _job is not None and str(_job.trigger).startswith("cron[") and "hour='3', minute='45'" in str(_job.trigger), _job
A._scheduler.shutdown(wait=False)

s = D._Session()
rows = [("AAA", "M1", "2026-02-02", "2026-02-20", "$100,001 - $250,000"),
        ("AAA", "M2", "2026-02-10", "2026-02-25", "$100,001 - $250,000"),      # cluster, > $100K
        ("BBB", "M3", "2026-03-02", "2026-03-20", "$1,001 - $15,000"),
        ("OLD", "M4", "2025-03-01", "2025-03-20", "$15,001 - $50,000"),        # long before the sample: not loaded
        ("PRE", "M5", "2025-12-01", "2025-12-05", "$15,001 - $50,000")]        # look-back window only: loaded, no event
for tk, who, td, dd, amt in rows:
    s.add(D.PoliticalTrade(chamber="House", name=who, ticker=tk, type="Purchase", amount=amt, trade_date=td,
                           disc_date=dd, sector="Technology"))
s.commit()
s.close()

calls = []


def fake_fmp(url, params=None, *a, **k):
    sym = (params or {}).get("symbol")
    calls.append(sym)
    out, d, i = [], date.fromisoformat(params["from"]), 0
    while d <= date.today():
        if d.weekday() < 5:
            px = 100.0 * (0.99 ** i if sym == "AAA" else 1.0002 ** i)       # AAA falls into the buys
            out.append({"date": d.isoformat(), "close": px})
            i += 1
        d += timedelta(days=1)
    return out


scanner._fmp_get = fake_fmp



def wait():
    for _ in range(1200):
        if not S.STATE.get("running"):
            return
        time.sleep(0.05)
    raise AssertionError("event study did not finish")


r = S.auto_run()
assert r.get("status") == "started", r
wait()
L = S.latest()
assert L["status"] == "ok", L
assert L["definition"] == S.definition(S.AUTO_SINCE)
p = L["payload"]
assert p["coverage"]["since"] == "2026-01-01" and p["coverage"]["events"] == 3, p["coverage"]   # AAA x2 disclosure days + BBB
res = p["resources"]
assert res["auto"] is True and res["trades_since"] == "2025-11-17" and res["trades_loaded"] == 4, res   # OLD not loaded
assert res["runtime_s"] >= 0 and "fmp_calls" in res and "rss_start_mb" in res
assert "OLD" not in calls and "PRE" not in calls and "AAA" in calls and "SPY" in calls, calls
assert p["into_weak_coverage"]["buys"] == 3 and p["into_weak_coverage"]["known"] == 3, p["into_weak_coverage"]
assert p["composite"]["events"] >= 1 and p["composite"]["verdict"].startswith("insufficient evidence"), p["composite"]

n = len(calls)
r2 = S.auto_run()
assert r2["status"] == "skipped" and "already done" in r2["why"] and len(calls) == n, r2   # no second run

# a changed definition runs again; failures stop after AUTO_MAX_ERRORS
S.STUDY_VERSION += "-test"
scanner._fmp_get = lambda *a, **k: []                                       # no SPY history -> error
for _ in range(S.AUTO_MAX_ERRORS):
    assert S.auto_run()["status"] == "started"
    wait()
    assert S.latest()["status"] == "error"
_l = S.latest()                                                             # newest row failed: the last good
assert _l["status"] == "error" and _l["last_ok"]["status"] == "ok" and _l["last_ok"]["payload"]["composite"], _l.keys()
assert "last_ok" not in L                                                   # (absent when the newest is ok)
r3 = S.auto_run()
assert r3["status"] == "skipped" and "failed runs" in r3["why"], r3
print("EVENT STUDY AUTO-RUN OK")
