"""Every /api/ route needs the Osprey login token except PUBLIC_PATHS.
    python tests/auth_routes_test.py"""
import os, sys, tempfile
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(tempfile.mkdtemp(), "t.db"))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as A  # noqa: E402

A._scheduler.shutdown(wait=False)
assert A.PUBLIC_PATHS == {"/api/health", "/api/ticker-sectors", "/api/version"}, A.PUBLIC_PATHS

c = A.app.test_client()
checked = 0
for rule in A.app.url_map.iter_rules():
    path = rule.rule
    if not path.startswith("/api/") or path in A.PUBLIC_PATHS:
        continue
    url = path.replace("<", "").replace(">", "")          # fill path params with dummy text
    for m in sorted(rule.methods - {"HEAD", "OPTIONS"}):
        r = c.open(url, method=m)
        assert r.status_code == 401, f"{m} {path} -> {r.status_code} without a token"
        r = c.open(url, method=m, headers={"Authorization": "Bearer wrong"})
        assert r.status_code == 401, f"{m} {path} -> {r.status_code} with a bad token"
        checked += 1

# positive cases: a valid token passes the check; public paths need none; clear is POST-only
ok = {"Authorization": f"Bearer {A._VALID_TOKEN}"}
assert c.get("/api/__no_such_route__", headers=ok).status_code == 404       # past auth, then routing
assert c.get("/api/__no_such_route__").status_code == 401
assert c.get("/api/health").status_code == 200
assert c.get("/api/ticker-sectors").status_code != 401
assert c.get("/api/political-trades/clear", headers=ok).status_code == 405
# /api/version is public, returns only the deploy fields, and is never cached
os.environ["RENDER_GIT_COMMIT"] = "abc123"
r = c.get("/api/version")
assert r.status_code == 200 and r.headers["Cache-Control"] == "no-store", (r.status_code, r.headers)
assert set(r.get_json()) == {"service", "commit", "started_at"} and r.get_json()["commit"] == "abc123", r.get_json()
# read-only agent key (#33): GET on the allowlist only; anything else with the key -> 403; unset/short key never matches
KEY = "k" * 40
agent = {"Authorization": f"Bearer {KEY}"}
os.environ.pop("AGENT_READ_KEY", None)
assert c.get("/api/eod-status", headers=agent).status_code == 401                     # unset: no match
for bad in ("", "   ", "short"):
    os.environ["AGENT_READ_KEY"] = bad
    assert c.get("/api/eod-status", headers={"Authorization": f"Bearer {bad}"}).status_code == 401, repr(bad)
    assert c.get("/api/eod-status", headers={"Authorization": "Bearer "}).status_code == 401
os.environ["AGENT_READ_KEY"] = "  " + KEY + "\n"                                      # env value is trimmed
assert A.AGENT_READ_PATHS <= {r.rule for r in A.app.url_map.iter_rules()}, A.AGENT_READ_PATHS
for p in A.AGENT_READ_PATHS:
    assert c.get(p, headers=agent).status_code not in (401, 403), p
    assert c.post(p, headers=agent).status_code == 403, p
assert c.get("/api/eod-status", headers={"Authorization": "Bearer " + "k" * 39}).status_code == 401
assert c.get("/api/eod-status", headers={"Authorization": "Bearer ünïcode"}).status_code == 401
n403 = 0
for rule in A.app.url_map.iter_rules():
    path = rule.rule
    if not path.startswith("/api/") or path in A.PUBLIC_PATHS:
        continue
    url = path.replace("<", "").replace(">", "")
    for m in sorted(rule.methods - {"HEAD", "OPTIONS"}):
        if m == "GET" and path in A.AGENT_READ_PATHS:
            continue
        code = c.open(url, method=m, headers=agent).status_code
        assert code == 403, f"agent key: {m} {path} -> {code}"
        n403 += 1
assert c.get("/api/__no_such_route__", headers=agent).status_code == 403
# /api/earnings with the agent key (insider-scanner #159 item 6): DB rows only, never a live FMP call, never CDN-cached
_fetch = A._fetch_earnings_surprises
def _no_fmp(*a, **k):
    raise AssertionError("agent key made a live FMP earnings call")
A._fetch_earnings_surprises = _no_fmp
for q in ("", "?tickers=ZZZQ,ZZZR", "?universe=all"):
    r = c.get("/api/earnings" + q, headers=agent)
    assert r.status_code == 200 and r.headers["Cache-Control"] == "no-store" and r.get_json()["agent_read"] is True, (q, r.status_code)
A._fetch_earnings_surprises = _fetch
with A.app.test_request_context(headers=agent):
    assert A._agent_only() is True
with A.app.test_request_context(headers=ok):
    assert A._agent_only() is False
with A.app.test_request_context():
    assert A._agent_only() is False
r = c.get("/api/eod-status", headers=ok)                                               # login token unaffected
assert r.status_code == 200 and "today" in r.get_json()["fmp"] and "_t0" not in r.get_json(), r.get_json()
os.environ.pop("AGENT_READ_KEY", None)
assert c.get("/api/eod-status", headers=agent).status_code == 401                     # revoked by deleting the env var
print(f"ok: {checked} route/method pairs require the token; agent key: {len(A.AGENT_READ_PATHS)} GETs allowed, {n403} refused (403)")
