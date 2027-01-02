"""insider-scanner #260: stored-target changes over 5 sessions / 90 / 180 / 270 days. Offline (temp SQLite):
python tests/target_history_test.py"""
import os
import sys
import tempfile
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from sqlalchemy import create_engine, text  # noqa: E402
import target_history as TH  # noqa: E402

eng = create_engine("sqlite:///" + os.path.join(tempfile.mkdtemp(), "t.db"))
with eng.begin() as c:
    c.execute(text("CREATE TABLE fundamentals_snapshot (snapshot_date DATE, universe TEXT, ticker TEXT, price REAL, avg_pt REAL)"))
L = date(2026, 12, 29)
days = [L - timedelta(days=i) for i in range(0, 300) if (L - timedelta(days=i)).weekday() < 5]   # weekday evenings
rows = []
for d in days:
    age = (L - d).days
    for u in ("sp500", "all"):                                      # the same ticker in two universes: deduped
        rows.append((d, u, "UP", 100.0, 100.0 + (0 if age > 100 else 10)))   # target +10 from ~100 days ago
    rows.append((d, "sp500", "SPL", 50.0 if age < 30 else 100.0, 60.0 if age < 30 else 120.0))   # 2:1 split 30 days ago
    if age <= 60:
        rows.append((d, "sp500", "NEW", 10.0, 12.0))                   # history only 60 days deep
    rows.append((d, "sp500", "CUT", 100.0, 70.0 if age < 3 else 100.0))   # target cut 30%, price steady: not a split
    rows.append((d, "sp500", "TQ", 60.0 if age < 20 else 90.0, 80.0 if age < 20 else 120.0))   # 3:2 split 20 days ago
    rows.append((d, "sp500", "DROP", 70.0 if age < 10 else 100.0, 80.0 if age < 10 else 100.0))   # a real 30% fall, target cut 20%: kept
with eng.begin() as c:
    c.execute(text("INSERT INTO fundamentals_snapshot VALUES (:d, :u, :t, :p, :pt)"),
              [{"d": d, "u": u, "t": t, "p": p, "pt": pt} for d, u, t, p, pt in rows])
res = TH.changes(eng, L)
up = res["UP"]
assert up["pt_chg"]["5d"] == 0.0 and up["pt_chg"]["90d"] == 0.0 and up["pt_chg"]["180d"] == 10.0 and up["pt_chg"]["270d"] == 10.0, up
assert up["pt_now"] == ["2026-12-29", 110.0] and up["pt_hist"]["180d"][1] == 100.0
assert date.fromisoformat(up["pt_hist"]["5d"][0]) == days[5]                    # the 6th newest evening
assert date.fromisoformat(up["pt_hist"]["90d"][0]) <= L - timedelta(days=90)    # on or before the date
assert res["NEW"]["pt_chg"]["90d"] is None and res["NEW"]["pt_chg"]["5d"] == 0.0   # no stored target that far back
spl = res["SPL"]
assert spl["pt_chg"]["90d"] is None and "90d" in spl["pt_split"] and spl["pt_chg"]["5d"] == 0.0, spl
assert res["TQ"]["pt_chg"]["90d"] is None and "90d" in res["TQ"]["pt_split"], res["TQ"]
assert res["DROP"]["pt_chg"]["90d"] == -20.0 and "pt_split" not in res["DROP"], res["DROP"]
assert res["CUT"]["pt_chg"]["5d"] == -30.0 and "pt_split" not in res["CUT"], res["CUT"]
# a later save the same evening (another universe, a re-fetched target) recomputes; the same state is served from the cache
with eng.begin() as c:
    c.execute(text("INSERT INTO fundamentals_snapshot VALUES (:d, 'sp500', 'LATE', 5.0, 6.0)"), {"d": L})
    c.execute(text("INSERT INTO fundamentals_snapshot VALUES (:d, 'sp500', 'LATE', 5.0, 5.0)"), {"d": L - timedelta(days=91)})
assert TH.changes(eng, L)["LATE"]["pt_chg"]["90d"] == 20.0
assert TH.changes(eng, L) is TH.changes(eng, L) and len(TH._cache) <= TH.CACHE_KEYS
# attach: only the newest evening's rows; a failing engine leaves the rows untouched
out = TH.attach([{"ticker": "UP", "date": "2026-12-29"}, {"ticker": "UP", "date": "2026-12-28"}], eng)
assert "pt_chg" in out[0] and "pt_chg" not in out[1]
TH._cache.clear()
assert TH.attach([{"ticker": "UP", "date": "2026-12-29"}], None) == [{"ticker": "UP", "date": "2026-12-29"}]
src = open(os.path.join(ROOT, "app.py"), encoding="utf-8").read()
assert "target_history.attach(rows, _db._engine)" in src
# slice 2: published-target counts from price_target_summary (Brief names only); no table = no counts, never raises
TH._counts.clear()
assert TH.counts(eng, L) == {}
with eng.begin() as c:
    c.execute(text("""CREATE TABLE price_target_summary (ticker TEXT, snap_date TEXT, last_month_n INTEGER,
        last_month_avg REAL, last_quarter_n INTEGER, last_quarter_avg REAL, last_year_n INTEGER, last_year_avg REAL,
        all_time_n INTEGER, all_time_avg REAL, fetched_at TEXT)"""))
    for t, d, m, q, y in (("UP", "2026-12-24", 1, 4, 9), ("UP", "2026-12-28", 2, 5, 11), ("CUT", "2026-12-15", 3, 3, 3),
                          ("NEW", "2026-12-30", 7, 7, 7)):
        c.execute(text("INSERT INTO price_target_summary (ticker, snap_date, last_month_n, last_quarter_n, last_year_n) "
                       "VALUES (:t, :d, :m, :q, :y)"), {"t": t, "d": d, "m": m, "q": q, "y": y})
assert TH.counts(eng, L) == {}                                          # the empty answer is cached for COUNT_TTL_S
TH._counts.clear()
n = TH.counts(eng, L)
assert n == {"UP": {"month": 2, "quarter": 5, "year": 11, "date": "2026-12-28"}}, n   # newest ≤ the evening, ≤ 7 days old
out = TH.attach([{"ticker": "UP", "date": "2026-12-29"}, {"ticker": "CUT", "date": "2026-12-29"},
                 {"ticker": "UP", "date": "2026-12-28"}], eng)
assert out[0]["pt_n"]["quarter"] == 5 and "pt_n" not in out[1] and "pt_n" not in out[2], out
TH._counts.clear()
assert TH.counts(None, L) == {}
print("target_history_test: ok")
