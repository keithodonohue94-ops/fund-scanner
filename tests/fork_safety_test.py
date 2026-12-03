"""Fork safety (insider-scanner #29). Under gunicorn --preload the scheduler (and its jobs) run in the master and a
forked worker serves requests. The worker inherited a frozen "startup" job in fmp_meter, so the throttle slowed live
scans all day (Dec 2 2026: 264 live calls waited 380 s), and /api/eod-status showed a stale EOD state.
Checks: after a real os.fork the child has no ghost jobs, usable locks and an unthrottled live_scan; the EOD's
cross-process advisory lock (db.JobLock) blocks a second EOD; /api/eod-status reports which process answered.
The Postgres part runs when TEST_PG_URL is set (e.g. postgresql://postgres@/postgres?host=/tmp/pg&port=55432), else
it is skipped with a message. Offline otherwise (temp SQLite).
    python tests/fork_safety_test.py"""
import os
import sys
import tempfile
import threading

os.environ["DATABASE_URL"] = "sqlite:///" + os.path.join(tempfile.mkdtemp(), "fork.db")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import fmp_meter as FM  # noqa: E402
import db  # noqa: E402

# ── fmp_meter: a ghost job and a held lock don't survive into a forked child ─────────────────────────────────────
FM.RATE_PER_MIN = 300
FM._active["startup"] += 1                       # a job "running" in the parent at fork time
held, release = threading.Event(), threading.Event()


def holder():                                    # a parent thread holding the meter lock when the fork happens
    with FM._lock:
        held.set()
        release.wait(10)


threading.Thread(target=holder, daemon=True).start()
held.wait(5)
pid = os.fork()
if pid == 0:                                     # child
    code = 0
    try:
        assert not FM._active, FM._active
        assert FM._lock.acquire(timeout=2), "meter lock still held in the child"
        FM._lock.release()
        assert FM._bucket_lock.acquire(timeout=2)
        FM._bucket_lock.release()
        with FM.job("live_scan"):
            assert FM.throttle() == 0.0          # no background job here: live scan unthrottled
        snap = FM.snapshot()
        assert snap["running_jobs"] == [] and snap["pid"] == os.getpid() and snap.get("forked_at"), snap
    except BaseException as e:                   # noqa: BLE001
        print("CHILD FAILED:", repr(e), flush=True)
        code = 1
    os._exit(code)
_, status = os.waitpid(pid, 0)
release.set()
assert os.WEXITSTATUS(status) == 0, "child checks failed"
assert FM._active["startup"] == 1               # the parent is untouched
FM._active.clear()
assert "forked_at" not in FM.snapshot()

# ── db.JobLock ──────────────────────────────────────────────────────────────────────────────────────────────────────
lk = db.JobLock()
assert lk.acquire() and db.job_lock_held() is None   # SQLite: single process, always acquires; state unknown
lk.release()

pg = os.environ.get("TEST_PG_URL")
if pg:
    from sqlalchemy import create_engine
    orig = db._engine
    db._engine = create_engine(pg, pool_pre_ping=True)
    try:
        a, b = db.JobLock(), db.JobLock()
        assert db.job_lock_held() is False
        assert a.acquire() is True
        assert db.job_lock_held() is True
        assert b.acquire() is False and b.conn is None           # a second EOD is refused
        a.release()
        assert db.job_lock_held() is False
        assert b.acquire() is True                               # free again once released
        b.release()
        # the lock connection went back to the pool without the lock
        c = db.JobLock()
        assert c.acquire() is True
        c.release()
        # a process holding the lock in a forked child: the parent sees it held, and it is freed when the child dies
        to_parent, to_child = os.pipe(), os.pipe()
        pid = os.fork()
        if pid == 0:
            db._dispose_pool_after_fork()
            ok = db.JobLock().acquire()
            os.write(to_parent[1], b"1" if ok else b"0")
            os.read(to_child[0], 1)                              # hold until the parent has checked
            os._exit(0)
        assert os.read(to_parent[0], 1) == b"1"
        assert db.job_lock_held() is True and db.JobLock().acquire() is False
        os.write(to_child[1], b"x")
        os.waitpid(pid, 0)
        import time
        for _ in range(50):
            if db.job_lock_held() is False:
                break
            time.sleep(0.1)
        assert db.job_lock_held() is False                       # Postgres released it with the dead session
        print("postgres advisory lock checked")
    finally:
        db._engine.dispose()
        db._engine = orig
else:
    print("TEST_PG_URL not set: Postgres advisory-lock checks skipped")

# ── app: /api/eod-status says which process answered; a second EOD is refused ────────────────────────────────────
import app as A  # noqa: E402
A._scheduler.shutdown(wait=False)
c = A.app.test_client()
tok = A._VALID_TOKEN
hdr = {"Authorization": f"Bearer {tok}"} if tok else {}
d = c.get("/api/eod-status", headers=hdr).get_json()
assert d["process"]["pid"] == os.getpid() and d["process"]["scheduler_in_this_process"] is True, d["process"]
assert "note" not in d["process"]
A._SCHED_PID = -1                                # as seen from a forked worker
d = c.get("/api/eod-status", headers=hdr).get_json()
assert d["process"]["scheduler_in_this_process"] is False and "forked" in d["process"]["note"]

# a worker forked while the master's EOD runs must not inherit "running" or a forever-locked _eod_lock
A._EOD_STATE["running"] = True
assert A._eod_lock.acquire(blocking=False)
pid = os.fork()
if pid == 0:
    ok = A._EOD_STATE["running"] is False and A._eod_lock.acquire(blocking=False)
    os._exit(0 if ok else 1)
_, status = os.waitpid(pid, 0)
assert os.WEXITSTATUS(status) == 0, "EOD state not reset in the forked child"
A._eod_lock.release()
A._EOD_STATE["running"] = False

ran = []
A._eod_job_locked = lambda: ran.append(1)
A._db.JobLock = type("Busy", (), {"acquire": lambda s: False, "release": lambda s: None})
A._eod_job_run()
assert ran == [] and A._eod_lock.acquire(blocking=False)    # skipped, and the in-process lock was given back
A._eod_lock.release()
A._db.job_lock_held = lambda key=None: True
d = c.get("/api/eod-status", headers=hdr).get_json()
assert d["running"] is True and d["process"]["eod_running_elsewhere"] is True
r = c.post("/api/eod-run", headers=hdr).get_json()
assert r["status"] == "already running", r
print("FORK SAFETY OK")
