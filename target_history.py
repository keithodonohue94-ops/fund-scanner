"""Analyst target revisions (insider-scanner #260, slice 1): how the stored consensus price target moved.

The EOD stores FMP's consensus target every evening (`fundamentals_snapshot.avg_pt`, since Sep 2026). From those rows alone
(no FMP call) this works out, per ticker, the change of the target over 5 sessions and 90 / 180 / 270 days:
    change = target on the latest evening ÷ the stored target closest to, and on or before, that date − 1   (%)
- 5 sessions = the 6th newest distinct snapshot date (sessions = evenings stored); the past target must be on or within 4
  days before it. 90 / 180 / 270 days = calendar days; the past target must be on or within 10 days before the date.
  Nothing that far back (history starts ~Sep 2026, so 180 / 270 fill in from ~Mar / ~Jun 2027) = no figure.
- Splits: a stored target isn't split-adjusted. A change of 15% or more is checked against the stored daily prices: a
  day-over-day price jump above 1.24x or below 0.81x inside the window that the target's own change matches (target ratio
  within 8% of the jump: 2:1, 3:2, 4:3, 5:4 …) = no figure (`split`). A real move with an unrelated target change stays.
- Coverage changes (one analyst added or dropped) move an average: shown on hover, never corrected.
Display and context only: no signal, gate or rule reads it (charter: weight only after a test set in advance).

Published-target counts (slice 2, Jan 2 2027): FMP's consensus gives no analyst count. insider-scanner's `target_summary` job
stores FMP `price-target-summary` (targets published in the last month / quarter / year) each weekday evening for the names
the Brief judges only (`price_target_summary`, shared DB). `attach` adds `pt_n` = {"month", "quarter", "year", "date"} from
a ticker's newest stored row on or before the evening and ≤ COUNT_MAX_AGE_DAYS older; other names get none. A count of
published targets, not of analysts covering the name. Read at most every COUNT_TTL_S per process; a missing table or a
failed read = no counts (never raises).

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
SPLIT_CHECK_PCT = 15          # a change this large is checked for a split in the stored prices
SPLIT_UP, SPLIT_DOWN = 1.24, 0.81
SPLIT_MATCH = 0.08            # target ratio within 8% of the price jump = the split explains the change
CACHE_KEYS = 3
COUNT_MAX_AGE_DAYS = 7
COUNT_TTL_S = 600

_lock = threading.Lock()
_cache: dict = {}             # {latest date iso: {ticker: {"pt_chg": {...}, "pt_hist": {...}}}}
_counts: dict = {}            # {latest date iso: (monotonic time read, {ticker: pt_n})}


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
        WHERE f.avg_pt > 0 AND f.snapshot_date >= :lo AND f.snapshot_date <= :hi
        GROUP BY f.ticker, f.snapshot_date"""), {"lo": lo, "hi": hi}).fetchall()
    return {r[0]: (_d(r[1]), float(r[2]), float(r[3]) if r[3] else None) for r in rows}


def _sessions(conn, latest: date, n: int = 6) -> list:
    rows = conn.execute(text("""SELECT DISTINCT snapshot_date FROM fundamentals_snapshot
                                WHERE snapshot_date <= :hi AND snapshot_date >= :lo ORDER BY snapshot_date DESC"""),
                        {"hi": latest, "lo": latest - timedelta(days=21)}).fetchall()
    return [_d(r[0]) for r in rows][:n]


def _jumps(conn, tickers: list, lo: date, hi: date) -> dict:
    """{ticker: [(date, ratio) of a day-over-day stored price jump > SPLIT_UP or < SPLIT_DOWN]} for a few tickers."""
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
            out.setdefault(t, []).append((_d(d), p / a))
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
                tr = 1 + (x["pt_chg"][h] or 0) / 100
                if x["pt_chg"][h] is not None and since and any(since < d <= latest and abs(tr / j - 1) <= SPLIT_MATCH for d, j in ds):
                    x["pt_chg"][h] = None
                    x.setdefault("pt_split", []).append(h)
    return out


def _stamp(conn, latest: date):
    """(rows, sum of targets) stored on `latest` (the unique index leads with snapshot_date): changes while the EOD is still
    saving universes or re-fetching reporters, so a partial evening never sticks in the cache."""
    r = conn.execute(text("SELECT COUNT(*), SUM(avg_pt) FROM fundamentals_snapshot WHERE snapshot_date = :d AND avg_pt > 0"),
                     {"d": latest}).fetchone()
    return (int(r[0] or 0), round(float(r[1] or 0), 2))


def changes(engine, latest) -> dict:
    """compute() for `latest`, once per process per state of that evening (cached; the last CACHE_KEYS kept, so universes
    whose newest evenings differ don't recompute in turn)."""
    latest = _d(latest)
    if not latest:
        return {}
    with _lock:
        with engine.connect() as conn:
            key = (latest.isoformat(), _stamp(conn, latest))
            if key in _cache:
                return _cache[key]
            res = compute(conn, latest)
        _cache[key] = res
        while len(_cache) > CACHE_KEYS:
            _cache.pop(next(iter(_cache)))
        return res


def _int(v):
    try:
        return int(v) if v is not None else None
    except (TypeError, ValueError):
        return None


def counts(engine, latest) -> dict:
    """{ticker: {"month", "quarter", "year", "date"}} from price_target_summary's newest row per ticker in
    [latest − COUNT_MAX_AGE_DAYS, latest]; cached COUNT_TTL_S per latest date. {} when the table isn't there."""
    import time
    latest = _d(latest)
    if not latest:
        return {}
    key = latest.isoformat()
    hit = _counts.get(key)
    if hit and time.monotonic() - hit[0] < COUNT_TTL_S:
        return hit[1]
    out = {}
    try:
        with engine.connect() as conn:            # its own connection: a failed read can't abort another transaction
            rows = conn.execute(text("""SELECT ticker, snap_date, last_month_n, last_quarter_n, last_year_n
                                        FROM price_target_summary WHERE snap_date <= :hi AND snap_date >= :lo"""),
                                {"hi": key, "lo": (latest - timedelta(days=COUNT_MAX_AGE_DAYS)).isoformat()}).fetchall()
        for t, d, m, q, y in rows:
            d = str(d)[:10]
            if t not in out or d > out[t]["date"]:
                out[t] = {"month": _int(m), "quarter": _int(q), "year": _int(y), "date": d}
    except Exception as e:
        log.info("target_history: no published-target counts (%s)", type(e).__name__)
        out = {}
    _counts[key] = (time.monotonic(), out)
    while len(_counts) > CACHE_KEYS:                  # universes whose newest evenings differ don't re-read in turn
        _counts.pop(next(iter(_counts)), None)
    return out


def attach(rows: list, engine) -> list:
    """Adds pt_chg / pt_hist / pt_now (and pt_split), and pt_n where a count is stored, to the rows of the newest evening
    among them. Never raises."""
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
    try:
        ds = [r.get("date") for r in rows if r.get("date")]
        if ds:
            latest = max(ds)
            n = counts(engine, latest)
            for r in rows:
                c = n.get(r.get("ticker")) if r.get("date") == latest else None
                if c:
                    r["pt_n"] = c
    except Exception:
        log.warning("target_history: counts unavailable", exc_info=True)
    return rows
