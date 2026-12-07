"""job_runs.py (insider-scanner #82): one row per run with the service, ok / error / skipped, startup rows, schedules,
last runs from the DB; and the app wires its scheduled jobs and /api/eod-status to it.
The same job_runs.py lives in inst-scanner (keep them identical).   python tests/job_runs_test.py"""
import json, logging, os, sqlite3, sys, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)
DBF = os.path.join(tempfile.mkdtemp(), "j.db")
os.environ["DATABASE_URL"] = "sqlite:///" + DBF
import job_runs as J  # noqa: E402

assert J.configure("fund-scanner", lambda: sqlite3.connect(DBF), False)
assert J.configure("fund-scanner", lambda: sqlite3.connect(DBF), False)        # idempotent
rows = lambda: [dict(zip(("job_id", "status", "error", "n_rows", "service", "finished_at"), r)) for r in sqlite3.connect(DBF).execute(
    "SELECT job_id, status, error, n_rows, service, finished_at FROM job_runs ORDER BY id").fetchall()]

J.record_startup()
assert J.run_tracked("eod", lambda: {"rows": 7}) == {"rows": 7}
def boom(): raise ValueError("bad https://x/y?apikey=SECRET123 call")
assert J.run_tracked("calendar", boom) is None                                 # never raises
def logs_error():
    logging.getLogger("scanner").error("Nightly earnings fetch error: timeout")
    return None
J.run_tracked("eod", logs_error)
J.run_tracked("eod", lambda: {"status": "skipped", "reason": "an EOD is already running in another process"})
J.run_tracked("event_study_auto", lambda: {"status": "skipped", "why": "already done for this definition"})
J.run_tracked("eod", lambda: {"status": "error", "error": "nothing saved"})
R = rows()
assert [r["job_id"] for r in R] == ["_startup", "eod", "calendar", "eod", "eod", "event_study_auto", "eod"], R
assert all(r["service"] == "fund-scanner" and r["finished_at"] for r in R), R
assert R[1]["status"] == "ok" and R[1]["n_rows"] == 7
assert R[2]["status"] == "error" and "ValueError" in R[2]["error"] and "SECRET123" not in R[2]["error"], R[2]
assert R[3]["status"] == "error" and "Nightly earnings" in R[3]["error"], R[3]
assert R[4]["status"] == "skipped" and "another process" in R[4]["error"], R[4]
assert R[5]["status"] == "skipped" and R[6]["status"] == "error", R
# memory readings and pid on Linux
mem = sqlite3.connect(DBF).execute("SELECT rss_start_mb, rss_peak_mb, mem_detail FROM job_runs WHERE job_id = 'eod' LIMIT 1").fetchone()
if os.path.exists("/proc/self/status"):
    assert mem[0] and mem[1] and json.loads(mem[2])["pid"] == os.getpid(), mem

# last runs come from the DB
lr = J.last_runs(["eod", "calendar", "nope"])
assert lr["eod"]["last"]["status"] == "error" and lr["eod"]["last_ok"] == R[1]["finished_at"], lr["eod"]
assert lr["calendar"]["last_ok"] is None and lr["nope"] == {"last": None, "last_ok": None}

# schedules: cron fields + tz + grace; a job no longer scheduled is marked inactive
from apscheduler.schedulers.background import BackgroundScheduler  # noqa: E402
from apscheduler.triggers.cron import CronTrigger  # noqa: E402
s = BackgroundScheduler(timezone="America/New_York")
s.add_job(lambda: None, "cron", day_of_week="mon-fri", hour=16, minute=20, id="eod", misfire_grace_time=21600)
s.add_job(lambda: None, "cron", day_of_week="sun", hour=18, minute=0, id="calendar")
J.register_schedules(s)
sch = {r[0]: r for r in sqlite3.connect(DBF).execute("SELECT job_id, trigger, misfire_grace, active FROM job_schedules").fetchall()}
spec = json.loads(sch["eod"][1])
assert spec == {"type": "cron", "fields": {"day_of_week": "mon-fri", "hour": "16", "minute": "20"}, "tz": "America/New_York"}, spec
assert sch["eod"][2] == 21600 and sch["eod"][3] == 1
t = CronTrigger(timezone=spec["tz"], **spec["fields"])                           # osprey-markets rebuilds it like this
assert str(t) == str(s.get_job("eod").trigger), (t, s.get_job("eod").trigger)
s.remove_job("calendar")
J.register_schedules(s)
act = dict(sqlite3.connect(DBF).execute("SELECT job_id, active FROM job_schedules").fetchall())
assert act == {"eod": 1, "calendar": 0}, act

# no database: nothing recorded, jobs still run
J._ready = False
J._last_try = __import__("time").monotonic()            # just failed: not retried yet
n0 = len(rows())
assert J.run_tracked("eod", lambda: 5) == 5 and len(rows()) == n0
# a setup that failed at boot (DB down) is retried lazily after RETRY_S: tracking comes back without a restart
J._last_try -= J.RETRY_S + 1
assert J.run_tracked("eod", lambda: 6) == 6 and J._ready and len(rows()) == n0 + 1

# a running job stamps heartbeat_at (osprey-markets calls a run with a stale heartbeat killed)
import threading, time  # noqa: E402
J.HEARTBEAT_S = 0.05
gate = threading.Event()
th = threading.Thread(target=J.run_tracked, args=("calendar", lambda: gate.wait(5)))
th.start()
time.sleep(0.3)
hb = sqlite3.connect(DBF).execute("SELECT started_at, heartbeat_at, status FROM job_runs ORDER BY id DESC LIMIT 1").fetchone()
assert hb[2] == "running" and hb[1], hb
gate.set(); th.join()
assert sqlite3.connect(DBF).execute("SELECT status FROM job_runs ORDER BY id DESC LIMIT 1").fetchone()[0] == "ok"
J.HEARTBEAT_S = 300

# the app: scheduled jobs are wrapped, the scheduler's process recorded a start + its schedules, eod-status reads the DB
import app as A  # noqa: E402
funcs = {j.id: j.func.__name__ for j in A._scheduler.get_jobs()}
A._scheduler.shutdown(wait=False)
for jid in ("eod", "calendar", "event_study_auto"):
    assert funcs.get(jid) == f"tracked_{jid}", (jid, funcs)
names = {r[0] for r in sqlite3.connect(DBF).execute("SELECT job_id FROM job_schedules WHERE active = 1").fetchall()}
assert {"eod", "calendar", "event_study_auto"} <= names, names
assert A._eod_job_run.__code__ and "skipped" in open(os.path.join(ROOT, "app.py")).read()
c = A.app.test_client()
st = c.get("/api/eod-status", headers={"Authorization": f"Bearer {A._VALID_TOKEN}"}).get_json()
want = J.last_runs(["eod"])["eod"]
assert st["last_ok_source"] == "job_runs" and st["last_ok"] == want["last_ok"], st
assert st["last_run"] == want["last"] and "eod" in st["job_runs"], st["last_run"]
print("JOB RUNS OK")
