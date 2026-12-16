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
print("universe_refresh_test: ok")
