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
print(f"ok: {checked} route/method pairs require the token")
