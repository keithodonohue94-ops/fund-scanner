"""Every /api/ route needs the Osprey login token except PUBLIC_PATHS.
    python tests/auth_routes_test.py"""
import os, sys, tempfile
os.environ.setdefault("DATABASE_URL", "sqlite:///" + os.path.join(tempfile.mkdtemp(), "t.db"))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app as A  # noqa: E402

A._scheduler.shutdown(wait=False)
assert A.PUBLIC_PATHS == {"/api/health", "/api/ticker-sectors"}, A.PUBLIC_PATHS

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

for p in ("/api/political-trades/clear", "/api/political-trades/reset-prices", "/api/political-trades/debug",
          "/api/political-trades/backfill-historical", "/api/earnings/catchup"):
    assert c.post(p).status_code == 401 or c.get(p).status_code == 401, p
assert c.get("/api/political-trades/clear").status_code in (401, 405)
print(f"ok: {checked} route/method pairs require the token")
