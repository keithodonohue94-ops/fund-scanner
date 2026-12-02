"""EOD rows are saved under the New York trade date, and /api/eod-status counts that date (#29): Render runs on UTC,
so at 19:00 ET in winter date.today() is already tomorrow — the watchdog saw 'nothing saved today' and started a
second full EOD (~7.9k FMP calls, 817/min peak on Dec 1 2026). Offline, temp SQLite."""
import os
import sys
import tempfile
from datetime import date, datetime, timezone

os.environ["DATABASE_URL"] = "sqlite:///" + os.path.join(tempfile.mkdtemp(), "ny.db")
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import db  # noqa: E402


class FakeDT(datetime):
    now_utc = datetime(2026, 12, 2, 0, 30, tzinfo=timezone.utc)      # 19:30 ET on Dec 1

    @classmethod
    def now(cls, tz=None):
        return cls.now_utc.astimezone(tz) if tz else cls.now_utc.replace(tzinfo=None)


db.init_db()
db.datetime = FakeDT
assert db.ny_today() == date(2026, 12, 1)
db.save_snapshot("sp500", [{"ticker": "aapl", "price": 1.0}])
db.save_technicals_snapshot("sp500", [{"ticker": "aapl"}])
assert db.snapshot_counts_for(date(2026, 12, 1)) == {"sp500": 1}
assert db.snapshot_counts_for(date(2026, 12, 2)) == {}
assert db.has_snapshot_for(date(2026, 12, 1))
FakeDT.now_utc = datetime(2026, 7, 1, 23, 59, tzinfo=timezone.utc)   # 19:59 EDT
assert db.ny_today() == date(2026, 7, 1)
print("NY DATE OK")
