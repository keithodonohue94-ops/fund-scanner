"""_all_tickers() follows the shared universes table while the process runs (insider-scanner #15): a universe written after
boot (Discovered) is in the next EOD step; an unreadable DB keeps the last good list.   python tests/universe_refresh_test.py"""
import os, sys, tempfile
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.environ["DATABASE_URL"] = "sqlite:///" + os.path.join(tempfile.mkdtemp(), "u.db")
os.environ.setdefault("OSPREY_PASSWORD", "x")
os.environ.setdefault("OSPREY_SECRET", "y")
import threading
threading.Thread.start = lambda self: None                     # no startup scans in a test
import app as A  # noqa: E402

state = {"u": {"portfolio": ["MU", "NVDA"]}}
A._load_universes_from_db = lambda: dict(state["u"])
assert A._all_tickers() == {"MU", "NVDA"}
state["u"] = {"portfolio": ["MU"], "discovered": ["SML"]}      # edited and discovered after boot
assert A._all_tickers() == {"MU", "SML"} and A._scanner.UNIVERSES is A.UNIVERSES and "discovered" in A.UNIVERSES
state["u"] = {}                                                # DB unreadable: the loader returns {}
assert A._all_tickers() == {"MU", "SML"}
# political: the newest 100 as before, plus a Discovered name's last year (its history isn't stored when it enters)
from datetime import date  # noqa: E402
tr = [{"ticker": "MU", "disc_date": f"2026-12-{10 + i % 5:02d}", "i": i} for i in range(120)]
tr += [{"ticker": "SML", "disc_date": "2026-06-01"}, {"ticker": "SML", "disc_date": "2024-06-01"}, {"ticker": "NVDA", "disc_date": "2026-06-01"}]
got = A._eod_political(tr, {"SML"}, date(2026, 12, 16))
assert len(got) == 101 and got[-1] == {"ticker": "SML", "disc_date": "2026-06-01"} and len(A._eod_political(tr, set(), date(2026, 12, 16))) == 100
assert A._eod_political([], {"SML"}) == []
print("universe_refresh_test: ok")
