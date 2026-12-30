"""Analyst target revisions (insider-scanner #260, slice 1): how the stored consensus price target moved.

The EOD stores FMP's consensus target every evening (`fundamentals_snapshot.avg_pt`, since Sep 2026). From those rows alone
(no FMP call) this works out, per ticker, the change of the target over 5 sessions and 90 / 180 / 270 days:
    change = target on the latest evening ÷ the stored target closest to, and on or before, that date − 1   (%)
- 5 sessions = the 6th newest distinct snapshot date (sessions = evenings stored); the past target must be on or within 4
  days before it. 90 / 180 / 270 days = calendar days; the past target must be on or within 10 days before the date.
  Nothing that far back (history starts ~Sep 2026, so 180 / 270 fill in from ~Mar / ~Jun 2027) = no figure.
- Splits: a stored target isn't split-adjusted. A change of 30% or more is checked against the stored daily prices: a
  day-over-day price jump above 1.8x or below 0.55x inside the window = no figure (`split`), as the scorecards treat a split.
- Coverage changes (one analyst added or dropped) move an average: shown on hover, never corrected.
Display and context only: no signal, gate or rule reads it (charter: weight only after a test set in advance).

Computed once per process per latest snapshot date for every ticker (one read per horizon + one dates read), cached in
memory; `attach(rows)` puts `pt_chg` = {"5d": %, "90d": %, ...} and `pt_hist` = {"5d": [date, target], ...} on the rows of
that evening. Never raises: a failed read leaves the rows as they were (WARNING).
"""
import logging
import threading
from datetime import date, timedelta

from sqlalchemy import bindparam, text

log = logging.getLogger(__name__)

HORIZONS = (("5d", None), ("90d", 90), ("180d", 180), ("270d", 270))
TOL_DAYS = {"5d": 4, "90d": 10, "180d": 10, "270d": 10}
SPLIT_CHECK_PCT = 30          # a change this large is checked for a split in the stored prices
SPLIT_UP, SPLIT_DOWN = 1.8, 0.55

_lock = threading.Lock()
_cache: dict = {}             # {latest date iso: {ticker: {"pt_chg": {...}, "pt_hist": {...}}}}


def _d(v):
    if isinstance(v, date):
        return v
    return date.fromisoformat(str(v)[:10]) if v else None


def _targets_on_or_before(conn, lo: date, hi: date) -> dict:
    """{ticker: (date, target, price)}: each ticker's newest stored target in [lo, hi] (any universe; same evening = same
    FMP figure, MIN only dedupes)."""
    rows = conn.execute(text("""
        SELECT f.ticker, f.snapshot_date, MIN(f.avg_pt), MIN(f.price)
        FROM fundamentals_snapshot f
        JOIN (SELECT ticker, MAX(snapshot_date) AS d FROM fundamentals_snapshot
              WHERE avg_pt > 0 AND snapshot_date >= :lo AND snapshot_date <= :hi GROUP BY ticker) m
          ON f.ticker = m.ticker AND f.snapshot_date = m.d
        WHERE f.avg_pt > 0
        GROUP BY f.ticker, f.snapshot_date"""), {"lo": lo, "hi": hi}).fetchall()
    return {r[0]: (_d(r[1]), float(r[2]), float(r[3]) if r[3] else None) for r in rows}


def _sessions(conn, latest: date, n: int = 6) -> list:
    rows = conn.execute(text("""SELECT DISTINCT snapshot_date FROM fundamentals_snapshot
                                WHERE snapshot_date <= :hi AND snapshot_date >= :lo ORDER BY snapshot_date DESC"""),
                        {"hi": latest, "lo": latest - timedelta(days=21)}).fetchall()
    return [_d(r[0]) for r in rows][:n]


def _jumps(conn, tickers: list, lo: date, hi: date) -> dict:
    """{ticker: [dates of a day-over-day stored price jump > SPLIT_UP or < SPLIT_DOWN]} for a few tickers."""
    if not tickers:
        return {}
    q = text("""SELECT ticker, snapshot_date, MIN(price) FROM fundamentals_snapshot
                WHERE ticker IN :t AND price > 0 AND snapshot_date >= :lo AND snapshot_date <= :hi
                GROUP BY ticker, snapshot_date ORDER BY ticker, snapshot_date""").bindparams(bindparam("t", expanding=True))
    out, prev = {}, {}
    for t, d, p in conn.execute(q, {"t": tickers, "lo": lo, "hi": hi}).fetchall():
        p = float(p)
        a = prev.get(t)
        if a and (p / a > SPLIT_UP or p / a < SPLIT_DOWN):
            out.setdefault(t, []).append(_d(d))
        prev[t] = p
    return out


def compute(conn, latest: date) -> dict:
    """{ticker: {"pt_chg": {h: % | None}, "pt_hist": {h: [iso date, target]}, "pt_split": [h, ...]}} for the tickers with a
    stored target on `latest`."""
    now = _targets_on_or_before(conn, latest, latest)
    if not now:
        return {}
    ses = _sessions(conn, latest)
    anchors = {}
    for h, days in HORIZONS:
        if days is None:
            if len(ses) >= 6:
                anchors[h] = ses[5]
        else:
            anchors[h] = latest - timedelta(days=days)
    past = {h: _targets_on_or_before(conn, a - timedelta(days=TOL_DAYS[h]), a) for h, a in anchors.items()}
    out = {}
    for t, (_, pt, _) in now.items():
        chg, hist = {}, {}
        for h, _ in HORIZONS:
            p = (past.get(h) or {}).get(t)
            if not p:
                chg[h] = None
                continue
            chg[h] = round((pt / p[1] - 1) * 100, 1)
            hist[h] = [p[0].isoformat(), round(p[1], 2)]
        out[t] = {"pt_chg": chg, "pt_hist": hist, "pt_now": [latest.isoformat(), round(pt, 2)]}
    big = sorted(t for t, x in out.items() if any(v is not None and abs(v) >= SPLIT_CHECK_PCT for v in x["pt_chg"].values()))
    if big:
        lo = min(a for a in anchors.values()) - timedelta(days=10)
        jumps = _jumps(conn, big, lo, latest)
        for t, ds in jumps.items():
            x = out[t]
            for h in list(x["pt_chg"]):
                since = _d((x["pt_hist"].get(h) or [None])[0])
                if x["pt_chg"][h] is not None and since and any(since < d <= latest for d in ds):
                    x["pt_chg"][h] = None
                    x.setdefault("pt_split", []).append(h)
    return out


def changes(engine, latest) -> dict:
    """compute() for `latest`, once per process (cached; the previous evening's entry is dropped)."""
    latest = _d(latest)
    if not latest:
        return {}
    key = latest.isoformat()
    with _lock:
        if key in _cache:
            return _cache[key]
        with engine.connect() as conn:
            res = compute(conn, latest)
        _cache.clear()
        _cache[key] = res
        return res


def attach(rows: list, engine) -> list:
    """Adds pt_chg / pt_hist / pt_now (and pt_split) to the rows of the newest evening among them. Never raises."""
    try:
        ds = [r.get("date") for r in rows if r.get("date")]
        if not ds:
            return rows
        latest = max(ds)
        ch = changes(engine, latest)
        for r in rows:
            x = ch.get(r.get("ticker")) if r.get("date") == latest else None
            if x:
                r.update(x)
    except Exception:
        log.warning("target_history: changes unavailable", exc_info=True)
    return rows
