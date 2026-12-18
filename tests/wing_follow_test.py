"""Options skew: six-month window (insider-scanner #138) and followed pairs (#139).   python tests/wing_follow_test.py
SQLite by default; set TEST_PG_URL to an empty Postgres database to run the same checks there."""
import os, sys, tempfile, threading
from datetime import date, timedelta
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ["DATABASE_URL"] = os.environ.get("TEST_PG_URL") or "sqlite:///" + os.path.join(tempfile.mkdtemp(), "w.db")
os.environ.setdefault("OSPREY_PASSWORD", "x")
os.environ.setdefault("OSPREY_SECRET", "y")
os.environ["TRADIER_API_KEY"] = "k"
threading.Thread.start = lambda self: None
import app as A  # noqa: E402
import db as D  # noqa: E402
import wing as W  # noqa: E402
from sqlalchemy import text  # noqa: E402
D.init_db()

# ── expiry window: DTE 1..183 from the trade date, over the year end ──
T = date(2026, 12, 17)
iso = lambda n, t=T: (t + timedelta(days=n)).isoformat()
exps = [iso(n) for n in (-1, 0, 1, 14, 15, 182, 183, 184, 400)]
assert W.target_expiries(exps, T) == [iso(n) for n in (1, 14, 15, 182, 183)]
assert W.target_expiries(["2027-01-01", "2027-07-02", "2027-07-03"], date(2026, 12, 31)) == ["2027-01-01", "2027-07-02"]


# ── one pair, every reason ──
def opt(typ, k, iv, vol=500, oi=1000):
    return {"option_type": typ, "strike": k, "volume": vol, "open_interest": oi, "greeks": {"mid_iv": iv}, "bid": 1, "ask": 1.1}


def chain(piv=0.60, civ=0.45, pv=900, cv=500, po=2000, co=1000, extra=()):
    return [opt("put", 80.0, piv, pv, po), opt("call", 120.0, civ, cv, co), *extra]


tp = lambda ch, spot=100.0, side="put", q=False, ps=80.0, cs=120.0: W.track_pair(ch, spot, ps, cs, side, q)
r = tp(chain())
assert r["passes"] is True and r["reason"] is None and abs(r["iv_diff"] + 0.15) < 1e-9 and r["pcr"] == 1.8, r
assert W.pairs_for_expiry("X", iso(30), chain(), 100.0, T)[0]["bias"] == "put"           # the scan agrees
assert tp(chain(piv=0.47))["reason"] == "skew_faded" and tp(chain(piv=0.42))["reason"] == "skew_faded"
assert tp(chain(piv=0.39, po=10, pv=10))["reason"] == "flipped,thin_volume,thin_oi"
assert tp(chain(pv=49))["reason"] == "thin_volume" and tp(chain(co=99))["reason"] == "thin_oi"
assert tp(chain(po=900))["reason"] == "unconfirmed" and tp(chain(pv=500))["reason"] == "unconfirmed"
assert tp(chain(), spot=95.0)["reason"] == "inside_otm"                                   # put 15.8% out
far = opt("call", 130.0, 0.4)
assert tp(chain(extra=[far]), spot=105.0)["reason"] == "inside_otm"                       # call 14% out, 130 is the nearer strike
assert tp(chain(), spot=101.0)["passes"] is True                                          # call 18.8% out but still the nearest
for bad in (chain()[:1], chain(civ=0), [], None, [{**chain()[0], "volume": None}, chain()[1]]):
    r = tp(bad)
    assert r["passes"] is None and r["reason"] == "missing_quote", r
assert tp(chain()[:1])["put_iv"] == 0.60 and tp(chain()[:1])["call_iv"] is None           # what is there is kept
assert tp(chain(piv=0.40, civ=0.60, po=500, pv=100), side="call")["passes"] is True
assert tp(chain(), side="call", q=True)["reason"] == "flipped"                            # qualifies, on the other side
assert tp(chain(cv=0))["pcr"] is None and tp(chain(cv=0))["reason"] == "thin_volume"

# ── Tradier getter: 429 waits and retries, 5xx once, pacing by the headers ──
import requests  # noqa: E402
slept = []
A.time.sleep = lambda s: slept.append(s)


class R:
    def __init__(self, code=200, body=None, h=None):
        self.status_code, self._b, self.headers, self.text = code, body or {}, h or {}, "x"
        self.ok = code < 400

    def json(self):
        return self._b


def feed(*rs):
    it = iter(rs)

    def get(*a, **k):
        x = next(it)
        if isinstance(x, Exception):
            raise x
        return x
    requests.get = get


dg = {}
feed(R(429), R(429, h={"X-Ratelimit-Available": "0", "X-Ratelimit-Expiry": str((A.time.time() + 20) * 1000)}), R(200, {"a": 1}))
assert A._tradier_json("/x", "k", {}, dg) == {"a": 1} and dg["http_429"] == 2 and "calls_failed" not in dg
assert slept[0] == 10 and 19 < slept[1] < 22, slept
feed(R(429), R(429), R(429), R(429)); dg = {}
assert A._tradier_json("/x", "k", {}, dg) is None and dg["calls_failed"] == 1 and dg["http_429"] == 4
feed(requests.ConnectionError(), R(200, {"b": 1})); assert A._tradier_json("/x", "k", {}, {}) == {"b": 1}
feed(R(500), R(502)); dg = {}; assert A._tradier_json("/x", "k", {}, dg) is None and dg["calls"] == 2
feed(R(400)); dg = {}; assert A._tradier_json("/x", "k", {}, dg) is None and dg["calls"] == 1
slept.clear(); dg = {}
feed(R(200, {}, {"X-Ratelimit-Available": "14", "X-Ratelimit-Expiry": str((A.time.time() + 30) * 1000)}))
A._tradier_json("/x", "k", {}, dg, reserve=15); assert 29 < slept[0] < 32 and dg["paced_s"] > 29
slept.clear(); feed(R(200, {}, {"X-Ratelimit-Available": "15", "X-Ratelimit-Expiry": "9999999999999"}))
A._tradier_json("/x", "k", {}, {}, reserve=15); assert slept == []

# ── evenings end to end ──
E1, E2 = iso(30), iso(60)
world = {}                                     # ticker -> (spot, {expiry: chain or None})


def fake(path, key, params, dg, reserve=5):
    dg["calls"] = dg.get("calls", 0) + 1
    if path == "/calendar":
        return {"calendar": {"days": {"day": [{"date": "2026-12-25", "status": "closed"}, {"date": "2026-12-17", "status": "open"}]}}}
    t = params.get("symbol") or params.get("symbols")
    if t not in world:
        dg["calls_failed"] = dg.get("calls_failed", 0) + 1
        return None
    spot, ch = world[t]
    if path == "/options/expirations":
        return {"expirations": {"date": list(ch)}}
    if path == "/quotes":
        return {"quotes": {"quote": {"last": spot}}}
    return {"options": {"option": ch[params["expiration"]]}} if ch[params["expiration"]] else None


A._tradier_json = fake
U = {"u1": ["AAA", "BBB"], "u2": ["AAA"]}
A._load_universes_from_db = lambda: {k: list(v) for k, v in U.items()}


def evening(d, hhmm=(18, 0)):
    A._last_session_day = lambda: d
    A._ny_now = lambda: A.datetime(d.year, d.month, d.day, *hhmm)
    A._run_wing_eod()


def q(sql, **p):
    with D._engine.connect() as c:
        return [dict(r._mapping) for r in c.execute(text(sql), p)]


hist = lambda t: [(str(r["d"])[:10], None if r["passes"] is None else bool(r["passes"]), r["reason"]) for r in q(
    "SELECT d.snapshot_date AS d, d.passes, d.reason FROM wing_pair_days d JOIN wing_pairs p ON p.id = d.pair_id "
    "WHERE p.ticker = :t ORDER BY p.id, d.snapshot_date", t=t)]
# old-rule evenings already saved, Thanksgiving's repeat among them (one filed under a Sunday, one pair already expired by tonight)
old = {"ticker": "AAA", "expiry": E1, "dte": 33, "otm_pct": 20, "spot": 100.0, "put_strike": 80.0, "call_strike": 120.0, "put_iv": .6,
       "call_iv": .5, "iv_diff": -.1, "bias": "put", "put_volume": 900, "call_volume": 500, "put_oi": 2000, "call_oi": 1000, "pcr": 1.8}
for u in ("u1", "u2"):
    D.save_wing_snapshot(u, [old, old], date(2026, 12, 13))
    D.save_wing_snapshot(u, [old], date(2026, 11, 26))
    D.save_wing_snapshot(u, [old, {**old, "expiry": "2026-12-16"}], date(2026, 12, 15))
world.update(AAA=(100.0, {E1: chain(), E2: chain(), iso(300): chain()}), BBB=(100.0, {E1: chain(piv=0.46)}))
evening(T, (15, 59))                          # by hand before the close: the rows are saved as before, nothing is followed
assert not q("SELECT 1 FROM wing_pairs") and q("SELECT 1 FROM wing_snapshot WHERE snapshot_date = '2026-12-17'")
evening(T)
assert hist("AAA") == [("2026-12-15", True, None), ("2026-12-17", True, None), ("2026-12-17", True, None)], hist("AAA")
assert hist("BBB") == []
ps = q("SELECT ticker, expiry, side, first_date FROM wing_pairs ORDER BY id")
assert [(p["expiry"], str(p["first_date"])[:10]) for p in ps] == [(E1, "2026-12-15"), (E2, "2026-12-17")], ps   # 300 days out: not scanned
assert {r["expiry_rule"] for r in q("SELECT expiry_rule FROM wing_snapshot WHERE snapshot_date = '2026-12-17'")} == {W.EXPIRY_RULE}
assert {r["expiry_rule"] for r in q("SELECT expiry_rule FROM wing_snapshot WHERE snapshot_date = '2026-12-15'")} == {None}
# next evening: one fades, one has no chain (missing, not a drop-off); BBB starts; the same evening run again keeps both
D2 = date(2026, 12, 18)
world.update(AAA=(100.0, {E1: chain(piv=0.46), E2: None}), BBB=(100.0, {E1: chain(piv=0.7)}))
evening(D2)
assert hist("AAA")[2] == ("2026-12-18", False, "skew_faded") and hist("AAA")[4] == ("2026-12-18", None, "missing_quote"), hist("AAA")
assert hist("BBB") == [("2026-12-18", True, None)]
# what changed (insider-scanner #145): saved by the same evening; AAA's first pair narrowed 6 points since Dec 17 and faded
sd = q("SELECT ticker, win, signal, rules_version FROM wing_signal_days WHERE snapshot_date = '2026-12-18'")
assert ("AAA", "day", "put_fade") in {(r["ticker"], r["win"], r["signal"]) for r in sd}, sd
assert '"change_signals": ' in q("SELECT stats FROM wing_runs ORDER BY id DESC LIMIT 1")[0]["stats"]
world["AAA"] = (100.0, {E1: None, E2: chain()}); world["BBB"] = (100.0, {E1: chain(piv=0.46)})
evening(D2)
assert hist("AAA")[2][2] == "skew_faded" and hist("AAA")[4][1] is True, hist("AAA")     # missing never replaces; a late quote does
assert hist("BBB") == [("2026-12-18", True, None)]                                          # its day 1 stays the scan it qualified in
# out of every universe: still followed, but no wing_snapshot rows; back after dropping off
U = {"u1": ["BBB"]}
D3 = date(2026, 12, 21)
world["AAA"] = (100.0, {E1: chain(), E2: chain(), iso(10): chain()})
evening(D3)
assert hist("AAA")[3] == ("2026-12-21", True, None) and not q("SELECT 1 FROM wing_snapshot WHERE ticker='AAA' AND snapshot_date='2026-12-21'")
assert len(q("SELECT 1 FROM wing_pairs")) == 3                                              # no new pair for a stock not scanned
# a market holiday follows nothing; an expired pair is kept but no longer followed; Tradier down = missing, then stop
n = len(q("SELECT 1 FROM wing_pair_days")); evening(date(2026, 12, 25)); assert len(q("SELECT 1 FROM wing_pair_days")) == n
assert len(D.open_wing_pairs(date.fromisoformat(E1))) == 1 and len(q("SELECT 1 FROM wing_pairs")) == 3
U = {"u1": [f"X{i}" for i in range(40)]}
errs = []; A.logger.error = lambda m, *a: errs.append(m % a if a else m)
evening(date(2026, 12, 28))
assert any("stopped after 15 of" in e for e in errs) and not any("after the 20:30 archive" in e for e in errs), errs
assert hist("AAA")[-1] == ("2026-12-28", None, "missing_quote")
U = {"u1": ["BBB"]}; evening(date(2026, 12, 28), (20, 31))
assert any("after the 20:30 archive" in e for e in errs), errs
A.WING_LIVE["u1"] = {"results": [], "scanned": 0, "pairs_by_ticker": {}, "diag": {}}
A._wing_live_scan("u1", ["AAA"], {}); assert {r["expiry_rule"] for r in A.WING_LIVE["u1"]["results"]} == {W.EXPIRY_RULE}
st = D.wing_status()
assert "error" not in st and st["runs"][1]["calls_failed"] == 15 and st["runs"][-2]["followed_new"] >= 1 and st["runs"][-1]["expiry_rule"] == W.EXPIRY_RULE, st
D.ny_today = lambda: D3
many = [{**old, "ticker": "ZZZ", "put_strike": 80.0 - i} for i in range(3)]
D.save_wing_snapshot("u1", many, date(2026, 12, 22)); D.save_wing_snapshot("u2", many, date(2026, 12, 22))
ev = D.wing_status()["evenings"][0]
assert ev == {"date": "2026-12-22", "expiry_rule": None, "pairs": 3, "stocks": 1, "put_skew_stocks": 1}, ev
print("wing_follow_test: ok", D._engine.dialect.name)
