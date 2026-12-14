"""insider-scanner #84: the political event study's full-history run. Its own study key (political_full) next to the
2026 run (both kept, both served), the two pre-set tests split out-of-sample (disclosed before 2026) / in-sample, the
auto-run chain (only after the 2026 political and the insider study are done), and the guards: a row count above
FULL_MAX_ROWS stops before any FMP call; the RSS cap stops the run. Offline: temp SQLite, fake FMP.
Run: python tests/pol_full_history_test.py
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
import insider_event_study as I  # noqa: E402

A._scheduler.shutdown(wait=False)
s = D._Session()
rows = [("AAA", "M1", "2024-02-02", "2024-02-20", "$100,001 - $250,000"),
        ("AAA", "M2", "2024-02-10", "2024-02-25", "$100,001 - $250,000"),
        ("CCC", "M3", "2025-05-02", "2025-05-20", "$50,001 - $100,000"),
        ("BBB", "M4", "2026-03-02", "2026-03-20", "$1,001 - $15,000"),
        ("DDD", "M5", "2026-04-01", "2026-04-15", "$50,001 - $100,000")]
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
            out.append({"date": d.isoformat(), "close": 100.0 * (0.999 ** i if sym == "AAA" else 1.0002 ** i)})
            i += 1
        d += timedelta(days=1)
    return out


scanner._fmp_get = fake_fmp
S._ny_hm = lambda: (3, 45)                    # the 03:45 ET slot (the full run starts only 00:30-03:59 ET)


def wait():
    for _ in range(1200):
        if not S.STATE.get("running") and not I.STATE.get("running"):
            return
        time.sleep(0.05)
    raise AssertionError("event study did not finish")


def chain():
    """app._event_study_auto, which also waits for whatever it started"""
    r = A._event_study_auto()
    wait()
    return r


# 1. the 2026 political run first; then the insider study (no purchases stored here -> it errors, gives up after 3)
r = chain()
assert r["status"] == "started" and S.latest()["status"] == "ok", r
assert S.latest(S.FULL_STUDY) == {"status": "never run"}
for _ in range(S.AUTO_MAX_ERRORS):
    chain()
assert S.latest(S.FULL_STUDY) == {"status": "never run"}, "full run waits until the insider study is done or given up"

# 1b. outside the quiet window the full run doesn't start (a late misfire waits a night)
S._ny_hm = lambda: (4, 45)
_r = S.auto_run(S.FULL_SINCE, study=S.FULL_STUDY)
assert _r["status"] == "skipped" and "quiet window" in _r["why"], _r
assert S.start(S.FULL_SINCE, study=S.FULL_STUDY)["status"] == "refused"          # by hand too, outside the window
assert S.latest(S.FULL_STUDY) == {"status": "never run"}
S._ny_hm = lambda: (3, 45)

# 2. guard: too many stored disclosures -> error before any FMP call
S.FULL_MAX_ROWS, n0 = 3, len(calls)
r = chain()
assert r["status"] == "started", r
F = S.latest(S.FULL_STUDY)
assert F["status"] == "error" and "5 stored disclosures > 3" in F["error"] and len(calls) == n0, F
assert S.latest()["status"] == "ok" and S.latest()["payload"]["coverage"]["since"] == "2026-01-01"   # 2026 run untouched

# 3. guard: RSS cap stops the run (not stored as a result)
S.FULL_MAX_ROWS, S.FULL_MAX_RSS_MB = 40_000, 0.001
chain()
F = S.latest(S.FULL_STUDY)
assert F["status"] == "error" and "RSS" in F["error"] and "before any price fetch" in F["error"] and len(calls) == n0, F
S.FULL_MAX_RSS_MB = 400
# 3b. the 04:30 ET end of the quiet window stops pricing (an error, not a partial result)
_clock = iter([(3, 45)] * 2 + [(4, 31)] * 10000)
S._ny_hm = lambda: next(_clock)
S.FULL_MAX_RSS_MB = 400
S.start(S.FULL_SINCE, study=S.FULL_STUDY)
wait()
F = S.latest(S.FULL_STUDY)
assert F["status"] == "error" and "04:30 ET" in F["error"], F
S._ny_hm = lambda: (3, 45)

# 4. the run itself (started by hand: the guard runs above used up the auto-run's 3 tries): full sample, split tests
r = S.start(S.FULL_SINCE, study=S.FULL_STUDY)
wait()
assert r["status"] == "started", r
F = S.latest(S.FULL_STUDY)
assert F["status"] == "ok" and F["definition"] == S.definition(S.FULL_SINCE), F.get("error")
p = F["payload"]
assert p["coverage"]["since"] == "2012-01-01" and p["coverage"]["events"] == 5, p["coverage"]   # AAA x2 disclosure days, CCC, BBB, DDD
sp = p["split"]
assert sp["order"] == ["out_of_sample", "in_sample"] and sp["boundary"] == "2026-01-01"
oos, ins = sp["out_of_sample"], sp["in_sample"]
assert oos["events"] == 3 and oos["first"] == "2024-02-20" and oos["last"] == "2025-05-20", oos
assert ins["events"] == 2 and ins["first"] == "2026-03-20", ins
assert oos["primary"]["events"] == 3 and ins["primary"]["events"] == 1, (oos["primary"], ins["primary"])   # >= $50K
assert oos["events_unpriced"] == 0 and ins["tickers_unpriced"] == 0 and "assumption" in sp and "survivorship" in sp
assert "split.out_of_sample" in p["pooled_note"]
assert oos["composite"]["verdict"].startswith("insufficient evidence") and oos["primary"]["verdict"].startswith("insufficient")
assert "2024" in oos["by_year_6m"] and "2026" not in oos["by_year_6m"]
assert p["resources"]["trades_since"] is None and p["resources"]["trades_loaded"] == 5, p["resources"]
assert "split" not in S.latest()["payload"]                                  # the 2026 run's payload has no split

# 5. served side by side; never re-run; manual run with an early `since` goes to the full key
r = chain()
assert r["status"] == "skipped" and "already done" in r["why"], r
c = A.app.test_client()
os.environ["AGENT_READ_KEY"] = "k" * 20
g = c.get("/api/political-trades/event-study", headers={"Authorization": "Bearer " + "k" * 20}).get_json()
assert g["status"] == "ok" and g["payload"]["coverage"]["since"] == "2026-01-01" and g["full"]["status"] == "ok", g.keys()
assert g["full"]["payload"]["split"]["out_of_sample"]["events"] == 3

# 6. insider-scanner #120: each study's run thread has its own job_runs row, so a failed run is an `error` there
#    (the watchdog's /api/jobs/health), not only in event_study_runs
import job_runs as JR  # noqa: E402
for _ in range(200):                   # the row is finished just after the thread releases the study's lock
    if not JR._exec("SELECT 1 FROM job_runs WHERE status = 'running' AND job_id LIKE '%event_study%'", fetch=True):
        break
    time.sleep(0.05)
st = {}
for jid, status, err in JR._exec("SELECT job_id, status, error FROM job_runs WHERE job_id LIKE '%event_study%_run' "
                                 "ORDER BY id", fetch=True):
    st.setdefault(jid, []).append((status, err or ""))
assert [x[0] for x in st["event_study_run"]] == ["ok"], st.get("event_study_run")
assert len(st["insider_event_study_run"]) == S.AUTO_MAX_ERRORS and all(x[0] == "error" for x in st["insider_event_study_run"])
full = st["event_study_full_run"]
assert [x[0] for x in full] == ["error", "error", "error", "ok"], full                  # rows cap, RSS cap, 04:30, the run
assert "stored disclosures" in full[0][1] and "RSS" in full[1][1], full
print("POL FULL HISTORY OK")
