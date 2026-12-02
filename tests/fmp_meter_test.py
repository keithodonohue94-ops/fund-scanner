"""FMP meter (insider-scanner #29): counts by job and endpoint, 429 back-off/retry, peak minute, daily roll-over,
thread-pool label propagation, and scanner._fmp_get going through it. Offline.
    python tests/fmp_meter_test.py"""
import os, sys, threading
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import fmp_meter as M  # noqa: E402

M.RATE_PER_MIN = 0                            # throttle off for the counting tests; tested on its own below
sleeps = []
M.time.sleep = lambda s: sleeps.append(s)
M.random.uniform = lambda a, b: 1.0          # no jitter in tests
U = "https://financialmodelingprep.com/stable/"


class R:
    def __init__(self, code, headers=None, body=None):
        self.status_code, self.headers, self._b, self.text = code, headers or {}, body, ""

    def json(self):
        return self._b


def fake(codes):
    it = iter(codes)
    def get(url, params=None, **kw):
        c = next(it)
        if c is None:
            raise ConnectionError("boom")
        return R(c, body=[{"ok": 1}])
    return get


# plain request-time call
assert M.current_job() == "request"
assert M.get(fake([200]), U + "quote", {"symbol": "A"}).status_code == 200
s = M.snapshot()["today"]
assert s["total"] == 1 and s["by_job"] == {"request": 1} and s["by_endpoint"] == {"quote": 1}, s

# 429 twice then ok: retried with back-off, every attempt counted
with M.job("eod"):
    assert M.get(fake([429, 429, 200]), U + "income-statement", {}).status_code == 200
assert sleeps == [5, 15], sleeps
s = M.snapshot()["today"]
assert s["by_job"]["eod"] == 3 and s["http_429"] == 2 and s["http_429_by_job"] == {"eod": 2} and s["retried_ok"] == 1, s

# 429 four times: gives up after 3 retries, returns the 429
sleeps.clear()
with M.job("eod"):
    assert M.get(fake([429] * 4), U + "quote", {}).status_code == 429
assert sleeps == [5, 15, 30] and M.snapshot()["today"]["gave_up_after_429"] == 1

# Retry-After honoured; all back-off for one call capped at 50 s
sleeps.clear()
with M.job("eod"):
    M.get(lambda url, params=None, **kw: R(429, {"Retry-After": "40"}) if not sleeps else R(200), U + "quote", {})
assert sleeps == [40], sleeps
sleeps.clear()
with M.job("eod"):
    assert M.get(lambda url, params=None, **kw: R(429, {"Retry-After": "45"}), U + "quote", {}).status_code == 429
assert sleeps == [45, 5] and sum(sleeps) <= M.MAX_TOTAL_WAIT_S, sleeps

# a live request retries once after ~2 s, never stalls
sleeps.clear()
M.set_thread_label("route:/api/earnings")
assert M.get(fake([429, 429]), U + "earnings", {}).status_code == 429
assert sleeps == [2], sleeps
M.set_thread_label(None)

# network error is counted and re-raised
try:
    M.get(fake([None]), U + "profile", {})
    raise AssertionError("should raise")
except ConnectionError:
    pass
assert M.snapshot()["today"]["by_endpoint"]["profile"] == 1

# unlabelled worker thread during one running job -> that job; bound() keeps the submitter's label
out = {}
with M.job("calendar"):
    t = threading.Thread(target=lambda: out.__setitem__("a", M.current_job()))
    t.start(); t.join()
    with M.job("live_scan"):
        t = threading.Thread(target=lambda: out.__setitem__("b", M.current_job()))
        t.start(); t.join()
        b2 = M.bound(lambda: M.current_job())
        t = threading.Thread(target=lambda: out.__setitem__("c", b2()))
        t.start(); t.join()
assert out == {"a": "calendar", "b": "overlap:calendar+live_scan", "c": "live_scan"}, out
seen = []
b3 = M.bound(lambda: seen.append(M.snapshot()["running_jobs"]), "route:/api/x")
b3()
assert seen == [[]], seen                     # route/request labels don't count as running jobs
snap = M.snapshot()
assert isinstance(snap["recent_minutes"], dict) and sum(snap["recent_minutes"].values()) >= 1
assert M.snapshot()["running_jobs"] == [] and M.current_job() == "request"

# daily roll-over: yesterday's summary kept, today restarts at 0
M._state["day"] = "2000-01-01"
snap = M.snapshot()
assert snap["today"]["total"] == 0 and snap["previous_days"][0]["day"] == "2000-01-01"
assert snap["previous_days"][0]["total"] >= 10 and snap["previous_days"][0]["peak_per_minute"] >= 1
assert M._endpoint(U + "historical-price-eod/full?symbol=X") == "historical-price-eod/full"

# scanner._fmp_get goes through the meter (no change to what it returns)
import scanner  # noqa: E402
scanner.requests.get = fake([429, 200])
with M.job("eod"):
    assert scanner._fmp_get(U + "ratios-ttm", {"symbol": "X"}) == [{"ok": 1}]
s = M.snapshot()["today"]
assert s["by_endpoint"] == {"ratios-ttm": 2} and s["http_429"] == 1, s

# throttle: token bucket, fake clock. 120/min = 2/s, burst 10
clock = [1000.0]
tsl = []
def fake_sleep(x):
    tsl.append(x)
    clock[0] += x
M._mono, M._tsleep = (lambda: clock[0]), fake_sleep
M.RATE_PER_MIN, M.BURST = 120, 10
M._bucket.update(tokens=10.0, t=None)
M._state["day"] = None
with M.job("eod"):
    for _ in range(10):
        assert M.throttle() == 0.0              # the burst goes straight through
    assert abs(M.throttle() - 0.5) < 1e-9       # 11th waits for one slot at 2/s
    assert abs(M.throttle() - 0.5) < 1e-9
    t0 = clock[0]
    for _ in range(120):
        M.throttle()
    assert abs(clock[0] - t0 - 60.0) < 1e-6     # 120 more calls take a minute: the rate holds
clock[0] += 3600                                 # idle: bucket refills only up to the burst
with M.job("eod"):
    for _ in range(10):
        assert M.throttle() == 0.0
    assert M.throttle() > 0
# live work with no background job running is not throttled and takes no slot
M._bucket.update(tokens=-20.0, t=clock[0])
n0 = len(tsl)
assert M.throttle() == 0.0 and len(tsl) == n0 and M._bucket["tokens"] == -20.0
with M.job("live_scan"):
    assert M.throttle() == 0.0 and M._bucket["tokens"] == -20.0
with M.job("eod"):
    # while a job runs, a live request never waits more than ROUTE_MAX_THROTTLE_S: it goes now and gives the slot back
    M.set_thread_label("route:/api/earnings")
    assert M.throttle() == 0.0 and len(tsl) == n0 and M._bucket["tokens"] == -20.0
    M._bucket.update(tokens=-1.0, t=clock[0])    # a short wait (0.5 s + 0.5 s) is fine for a live request
    assert abs(M.throttle() - 1.0) < 1e-9
    M.set_thread_label(None)
    with M.job("live_scan"):                     # a live_scan thread queues behind the job (no 2 s cap)
        M._bucket.update(tokens=-20.0, t=clock[0])
        assert M.throttle() > M.ROUTE_MAX_THROTTLE_S
th = M.snapshot()["today"]["throttle"]
assert th["rate_per_min"] == 120 and th["skipped"] == 1 and th["waited_calls"] >= 120 and th["wait_s"] > 60, th
# get() takes a slot before every attempt, retries included
M._bucket.update(tokens=0.0, t=clock[0])
n0 = len(tsl)
sleeps.clear()
with M.job("eod"):
    M.get(fake([429, 200]), U + "quote", {})
assert len(tsl) - n0 == 2, tsl[n0:]
M.RATE_PER_MIN = 0
assert M.throttle() == 0.0
print("FMP METER OK")
