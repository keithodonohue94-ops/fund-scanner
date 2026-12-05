"""/api/political-trades?since_date= (insider-scanner #68): disclosures on or after a date, across years.

The Radar loads a rolling window instead of the current disc_year, so early January still sees last autumn's
disclosures. A malformed since_date is a 400 (never a silent unfiltered load). Offline, temp SQLite.
Run: python tests/political_since_test.py
"""
import os
import sys
import tempfile

os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(tempfile.mkdtemp(), "t.db"))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as A  # noqa: E402
import db as D  # noqa: E402

A._scheduler.shutdown(wait=False)
s = D._Session()
for i, (tk, disc) in enumerate((("OLD", "2025-06-01"), ("SEP", "2025-09-20"), ("DEC", "2025-12-15"), ("JAN", "2026-01-03"))):
    s.add(D.PoliticalTrade(chamber="House", name=f"Member {i}", ticker=tk, type="Purchase", amount="$50,001 - $100,000",
                           trade_date=disc, disc_date=disc))
s.commit()
s.close()

c = A.app.test_client()
ok = {"Authorization": f"Bearer {A._VALID_TOKEN}"}
got = lambda q: sorted(r["ticker"] for r in c.get(f"/api/political-trades?{q}", headers=ok).get_json()["results"])

assert got("since_date=2025-09-05") == ["DEC", "JAN", "SEP"], got("since_date=2025-09-05")
assert got("disc_year=2026") == ["JAN"]                      # unchanged: the tab's current-year view
assert got("limit=100") == ["DEC", "JAN", "OLD", "SEP"]       # no filter: unchanged
for bad in ("2025-9-5x", "yesterday", "2025-13-01", "'; DROP TABLE x"):
    r = c.get(f"/api/political-trades?since_date={bad}", headers=ok)
    assert r.status_code == 400, (bad, r.status_code)
print("PASS: since_date filters by disclosure date across years; malformed dates are rejected")
