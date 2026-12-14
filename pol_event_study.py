"""
Political-trades event study: does following congressional stock disclosures make money, and over what horizon?

Design (agreed Nov 2026):
  * Entry on the DISCLOSURE date — the first close strictly after disc_date (the first price a follower could get).
    The same trades are also measured from the TRADE date; the gap between the two shows how much edge leaks out
    during the reporting lag.
  * Returns are measured relative to the stock's SPDR sector ETF (XLK, XLV, ...) over exactly the same days, and
    also relative to SPY. A sector-relative edge is what's left after the sector's own move.
  * Return paths at fixed trading-day horizons: 1w (5), 1m (21), 3m (63), 6m (126), 9m (189), 12m (252). The horizon
    set is fixed in advance and every horizon is reported, so nothing is picked after seeing the data.
  * One event = one (ticker, side, disclosure date): ten members disclosing NVDA buys on the same day is one bet,
    not ten. Events average with equal weight.
  * Calendar-time portfolios fix the overlap problem of long windows: each month, hold every ticker with a buy
    disclosure in the previous H months (equal weight, each ticker once), and measure that portfolio's monthly return
    minus each holding's sector ETF. One honest monthly series per holding period (1, 3, 6, 12 months).
  * Sub-groups mirror Osprey's political signals: buys >= $50K (the Radar's base signal), clusters (another member
    disclosed the same side in the prior 30 days), repeat buyers, Senate vs House, disclosure lag, large buys.

Known limits (reported in the payload):
  * Spouse / managed-account trades can't be split out: the stored disclosures carry no owner field.
  * Price returns (no dividends) for both stock and benchmark, so the comparison is like for like.
  * Tickers FMP has no history for (often delisted or acquired) are dropped and counted — a survivorship bias.
"""
from __future__ import annotations

import json
import logging
import math
import re
import threading
import time
from datetime import date, datetime, timedelta

log = logging.getLogger("pol_event_study")

HORIZONS = {"1w": 5, "1m": 21, "3m": 63, "6m": 126, "9m": 189, "12m": 252}
CT_HOLD_MONTHS = (1, 3, 6, 12)
CT_MIN_HOLDINGS = 5          # calendar-time months with fewer holdings are skipped (too noisy to count)
SECTOR_ETF = {"Technology": "XLK", "Energy": "XLE", "Financial Services": "XLF", "Industrials": "XLI",
              "Healthcare": "XLV", "Consumer Cyclical": "XLY", "Consumer Defensive": "XLP", "Utilities": "XLU",
              "Basic Materials": "XLB", "Real Estate": "XLRE", "Communication Services": "XLC"}
CLUSTER_DAYS = 30
SIGNAL_MIN = 50_000          # the Radar's political base signal: a buy of at least $50K (range midpoint)
LARGE_MIN = 250_000
# Keith's composite (#7, confirmed 2026-11-30, pre-set — never tuned after seeing results): a buy whose amount midpoint
# is ABOVE $100K, made INTO WEAKNESS, that is a REPEAT or CLUSTER buy. Weakness = the insider thresholds.
COMPOSITE_MIN = 100_000
WEAK_QTD, WEAK_YTD = -10.0, -20.0
COMPOSITE_MIN_EVENTS = 30    # fewer events: "insufficient evidence", no verdict
STUDY_VERSION = "2026-12-06.1"   # bump when GROUPS / thresholds / method change (part of the study definition hash)
AUTO_SINCE = "2026-01-01"    # Keith (2026-11-30): every qualifying political buy disclosed since 2026-01-01
AUTO_MAX_ERRORS = 3          # auto-run gives up on a definition after this many failed runs
MAX_MISSING_SHARE = 0.20     # more tickers than this without history = FMP trouble: the run is an error (retried)
MIN_MISSING_FOR_ERROR = 5    # ... once at least this many are missing (a tiny sample with one delisted name is fine)
ES_LOCK_KEY = 0x0E5D_7001    # pg advisory lock: one event-study run at a time across processes

# Full-history run (insider-scanner #84): the honest out-of-sample test of the pre-set tests. Its own study key, so the
# 2026 run (study 'political') stays as it is and both are kept. Same definition() and code, sample since FULL_SINCE.
FULL_STUDY = "political_full"
FULL_SINCE = "2012-01-01"
OOS_BEFORE = "2026-01-01"    # disclosed before this = out-of-sample (the composite's parts were chosen in summer 2026)
FULL_MAX_ROWS = 40_000       # stored disclosures above this: stop before any FMP call (stream by year first, #84)
FULL_MAX_RSS_MB = 400        # process RSS above this while pricing: stop (fund-scanner shares its instance)
FULL_MAX_RUNTIME_S = 40 * 60 # quiet-window cap (03:45 start) ...
FULL_END_NY = (4, 30)        # ... and never past 04:30 New York time (charter quiet window 00:30-04:30)
FULL_START_BY_NY = (3, 59)   # the auto-run starts it only up to 03:59 NY (a late misfire after a restart waits a night)
FULL_MAX_MISSING_SHARE = 0.50  # 2012-2025 holds many delisted / renamed tickers: missing history is expected, and reported

STATE: dict = {"running": False}
_lock = threading.Lock()


# ── helpers ───────────────────────────────────────────────────────────────────
def amt_mid(s) -> float:
    n = re.findall(r"\d+", (s or "").replace(",", ""))
    return 0.0 if not n else float(n[0]) if len(n) < 2 else (float(n[0]) + float(n[-1])) / 2


def side_of(t: str) -> str | None:
    t = (t or "").lower()
    return "buy" if ("purchase" in t or t == "buy") else "sell" if "sale" in t else None


def _d(s):
    try:
        return date.fromisoformat((s or "")[:10])
    except ValueError:
        return None


def _stats(xs: list) -> dict:
    xs = [x for x in xs if x is not None]
    n = len(xs)
    if not n:
        return {"n": 0}
    m = sum(xs) / n
    srt = sorted(xs)
    med = srt[n // 2] if n % 2 else (srt[n // 2 - 1] + srt[n // 2]) / 2
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1)) if n > 1 else None
    return {"n": n, "mean": round(m, 2), "median": round(med, 2), "hit": round(100 * sum(1 for x in xs if x > 0) / n, 1),
            "t": round(m / (sd / math.sqrt(n)), 2) if sd else None}


# ── events ────────────────────────────────────────────────────────────────────
def build_events(trades: list) -> list:
    """Cleaned API rows -> events {ticker, side, disc_date, trade_date (earliest), members, chambers, amount (max mid),
    total, lag, sector, cluster, repeat}. cluster/repeat only look BACK (disclosures on or before this one)."""
    ev: dict = {}
    for t in trades:
        side, tk, dd = side_of(t.get("type")), (t.get("ticker") or "").upper().strip(), (t.get("disc_date") or "")[:10]
        if not side or not tk or not _d(dd) or not re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,6}", tk):
            continue
        k = (tk, side, dd)
        e = ev.setdefault(k, {"ticker": tk, "side": side, "disc_date": dd, "trade_date": None, "members": set(),
                              "chambers": set(), "amount": 0.0, "total": 0.0, "sector": t.get("sector") or ""})
        who = t.get("member_id") or t.get("name") or "?"
        e["members"].add(who)
        e["chambers"].add(t.get("chamber") or "")
        a = amt_mid(t.get("amount"))
        e["amount"] = max(e["amount"], a)
        e["total"] += a
        td = (t.get("trade_date") or "")[:10]
        if _d(td) and (e["trade_date"] is None or td < e["trade_date"]):
            e["trade_date"] = td
        if not e["sector"] and t.get("sector"):
            e["sector"] = t["sector"]
    out = sorted(ev.values(), key=lambda e: (e["ticker"], e["side"], e["disc_date"]))
    # look-back flags, per (ticker, side)
    hist: dict = {}
    for e in out:
        h = hist.setdefault((e["ticker"], e["side"]), [])
        d0 = _d(e["disc_date"])
        recent = [p for p in h if (d0 - _d(p["disc_date"])).days <= CLUSTER_DAYS]
        others = set().union(*(p["members"] for p in recent)) if recent else set()
        e["cluster"] = len(e["members"]) >= 2 or bool(others - e["members"])
        e["repeat"] = bool(others & e["members"])
        lag = (_d(e["disc_date"]) - _d(e["trade_date"])).days if e["trade_date"] else None
        e["lag"] = lag if lag is not None and lag >= 0 else None
        h.append(e)
    for e in out:
        e["n_members"] = len(e["members"])
        e["chamber"] = "Senate" if "Senate" in e["chambers"] else "House"
        e.pop("members"); e.pop("chambers")
    return out


# ── returns ───────────────────────────────────────────────────────────────────
def _first_after(dates: list, d: str, inclusive: bool):
    """Index of the first trading date after d (or on d when inclusive), by bisection."""
    lo, hi = 0, len(dates)
    while lo < hi:
        mid = (lo + hi) // 2
        if dates[mid] < d or (not inclusive and dates[mid] == d):
            lo = mid + 1
        else:
            hi = mid
    return lo if lo < len(dates) else None


def _on_or_before(closes: dict, dates: list, d: str):
    i = _first_after(dates, d, inclusive=False)
    j = (len(dates) if i is None else i) - 1
    return closes[dates[j]] if j >= 0 else None


def weakness(e: dict, closes: dict, dates: list | None = None) -> dict:
    """pre_qtd / pre_ytd (%) up to the TRADE date and into_weak (QTD <= -10% or YTD <= -20%), from closes known that
    day: the close on (or before) the trade date vs the last close on or before the prior quarter-end / year-end.
    into_weak is None when neither return can be computed (no trade date, history starts too late)."""
    dates = dates if dates is not None else sorted(closes)
    e["pre_qtd"] = e["pre_ytd"] = e["into_weak"] = None
    td = _d(e.get("trade_date"))
    dd = _d(e.get("disc_date"))
    if not td or not dates or (dd and td > dd):     # a trade dated after its disclosure is a data error: its close
        return e                                    # would come after the follower's entry (look-ahead)
    p = _on_or_before(closes, dates, td.isoformat())
    q_start = date(td.year, ((td.month - 1) // 3) * 3 + 1, 1)
    for key, anchor in (("pre_qtd", q_start - timedelta(days=1)), ("pre_ytd", date(td.year - 1, 12, 31))):
        a = _on_or_before(closes, dates, anchor.isoformat()) if dates[0] <= anchor.isoformat() else None
        e[key] = round((p / a - 1) * 100, 2) if p and a else None
    if e["pre_qtd"] is not None or e["pre_ytd"] is not None:
        e["into_weak"] = bool((e["pre_qtd"] is not None and e["pre_qtd"] <= WEAK_QTD)
                              or (e["pre_ytd"] is not None and e["pre_ytd"] <= WEAK_YTD))
    return e


def is_composite(e: dict) -> bool:
    return (e["side"] == "buy" and e["amount"] > COMPOSITE_MIN and bool(e.get("into_weak"))
            and bool(e.get("repeat") or e.get("cluster")))


def event_returns(e: dict, closes: dict, bench: dict) -> dict:
    """bench: {sym: (closes, sorted dates)}. Adds e['ret'] = {entry: {horizon: {raw, vs_sector, vs_spy}}} for
    entry in ('disc', 'trade') — disc = first close AFTER the disclosure date, trade = first close on/after the trade
    date. Benchmark closes are taken on the same dates (on or before, for holidays that differ)."""
    dates = sorted(closes)
    weakness(e, closes, dates)
    etf = SECTOR_ETF.get(e.get("sector") or "")
    e["etf"] = etf
    res = {}
    for entry, d, incl in (("disc", e["disc_date"], False), ("trade", e.get("trade_date"), True)):
        if not d:
            continue
        i0 = _first_after(dates, d, inclusive=incl)
        if i0 is None:
            continue
        p0, d0 = closes[dates[i0]], dates[i0]
        res[entry] = {}
        for h, n in HORIZONS.items():
            if i0 + n >= len(dates):
                continue
            d1 = dates[i0 + n]
            raw = (closes[d1] / p0 - 1) * 100
            row = {"raw": round(raw, 3)}
            for key, sym in (("vs_sector", etf or "SPY"), ("vs_spy", "SPY")):
                bc = bench.get(sym)
                if bc:
                    b0, b1 = _on_or_before(bc[0], bc[1], d0), _on_or_before(bc[0], bc[1], d1)
                    if b0 and b1:
                        row[key] = round(raw - (b1 / b0 - 1) * 100, 3)
            res[entry][h] = row
    e["ret"] = res
    return e


def month_end_closes(closes: dict) -> dict:
    out = {}
    for d in sorted(closes):
        out[d[:7]] = closes[d]
    return out


def _next_bday(d: str) -> str:
    x = date.fromisoformat(d[:10]) + timedelta(days=1)
    while x.weekday() >= 5:
        x += timedelta(days=1)
    return x.isoformat()


def _ym_add(ym: str, k: int) -> str:
    y, m = int(ym[:4]), int(ym[5:7]) - 1 + k
    return f"{y + m // 12:04d}-{m % 12 + 1:02d}"


def calendar_time(events: list, monthly: dict, side: str = "buy", flt=None) -> dict:
    """monthly: {sym: {YYYY-MM: month-end close}} for tickers, sector ETFs and SPY.
    For hold H: in month m, hold each ticker with a `side` disclosure in months m-H .. m-1 (buy at the close of the
    disclosure month, so the position starts the month after). Equal weight, each ticker once."""
    evs = [e for e in events if e["side"] == side and (flt is None or flt(e)) and e["ticker"] in monthly]
    by_month: dict = {}
    for e in evs:
        # bucket by the month of the first trading day AFTER disclosure: a disclosure on the month's last trading
        # day (or the weekend after it) must not get that month-end close (one-day look-ahead)
        by_month.setdefault(_next_bday(e["disc_date"])[:7], {})[e["ticker"]] = e.get("etf") or "SPY"
    if not by_month:
        return {}
    first, last = min(by_month), max(max(v) for v in monthly.values() if v) if monthly else None
    out = {}
    for H in CT_HOLD_MONTHS:
        series = []
        m = _ym_add(first, 1)
        while last and m <= last:
            hold: dict = {}
            for k in range(1, H + 1):
                hold.update(by_month.get(_ym_add(m, -k), {}))
            prev = _ym_add(m, -1)
            ex_s, ex_spy = [], []
            for tk, etf in hold.items():
                c, b, s = monthly.get(tk, {}), monthly.get(etf, {}), monthly.get("SPY", {})
                if c.get(m) and c.get(prev):
                    r = c[m] / c[prev] - 1
                    if b.get(m) and b.get(prev):
                        ex_s.append(r - (b[m] / b[prev] - 1))
                    if s.get(m) and s.get(prev):
                        ex_spy.append(r - (s[m] / s[prev] - 1))
            if len(ex_s) >= CT_MIN_HOLDINGS:
                series.append({"m": m, "n": len(ex_s), "vs_sector": sum(ex_s) / len(ex_s) * 100,
                               "vs_spy": (sum(ex_spy) / len(ex_spy) * 100) if ex_spy else None})
            m = _ym_add(m, 1)
        if not series:
            continue
        st = _stats([x["vs_sector"] for x in series])
        sp = _stats([x["vs_spy"] for x in series])
        cum = 1.0
        for x in series:
            cum *= 1 + x["vs_sector"] / 100
        out[f"{H}m"] = {"months": len(series), "avg_holdings": round(sum(x["n"] for x in series) / len(series), 1),
                        "monthly_vs_sector": st, "annualised_vs_sector": round(st["mean"] * 12, 2) if st.get("n") else None,
                        "monthly_vs_spy": sp, "cumulative_vs_sector": round((cum - 1) * 100, 1),
                        "first": series[0]["m"], "last": series[-1]["m"]}
    return out


GROUPS = {
    "all buys":                lambda e: e["side"] == "buy",
    "buys >= $50K":            lambda e: e["side"] == "buy" and e["amount"] >= SIGNAL_MIN,
    "buys >= $250K":           lambda e: e["side"] == "buy" and e["amount"] >= LARGE_MIN,
    "buys, cluster":           lambda e: e["side"] == "buy" and e["cluster"],
    "buys, repeat buyer":      lambda e: e["side"] == "buy" and e["repeat"],
    "buys, Senate":            lambda e: e["side"] == "buy" and e["chamber"] == "Senate",
    "buys, House":             lambda e: e["side"] == "buy" and e["chamber"] == "House",
    "buys, disclosed <=15d":   lambda e: e["side"] == "buy" and e["lag"] is not None and e["lag"] <= 15,
    "buys, disclosed >30d":    lambda e: e["side"] == "buy" and e["lag"] is not None and e["lag"] > 30,
    "buys > $100K":            lambda e: e["side"] == "buy" and e["amount"] > COMPOSITE_MIN,
    "buys, into weakness":     lambda e: e["side"] == "buy" and bool(e.get("into_weak")),
    "buys, into weakness + (Senate, cluster or repeat)":
        lambda e: e["side"] == "buy" and bool(e.get("into_weak")) and (e["chamber"] == "Senate" or e["cluster"] or e["repeat"]),
    "Keith's composite":       is_composite,
    "Keith's composite, Senate": lambda e: is_composite(e) and e["chamber"] == "Senate",
    "Keith's composite, House":  lambda e: is_composite(e) and e["chamber"] == "House",
    "all sells":               lambda e: e["side"] == "sell",
}


def definition(since: str) -> str:
    """Hash of what the study measures: version, groups, thresholds, horizons, calendar-time holds and sample window.
    The auto-run starts the study when no completed run exists for this hash."""
    import hashlib
    spec = {"version": STUDY_VERSION, "groups": list(GROUPS), "horizons": HORIZONS, "ct": list(CT_HOLD_MONTHS),
            "ct_min": CT_MIN_HOLDINGS, "cluster_days": CLUSTER_DAYS,
            "thresholds": [SIGNAL_MIN, LARGE_MIN, COMPOSITE_MIN, WEAK_QTD, WEAK_YTD, COMPOSITE_MIN_EVENTS], "since": since}
    return hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()[:16]


def composite_test(priced: list, ct: dict) -> dict:
    """Second pre-set test (#7): Keith's composite, calendar-time 6m hold vs sector ETF, with the event count; fewer
    than COMPOSITE_MIN_EVENTS events = "insufficient evidence". Event-level 1m / 3m / 6m excess vs sector (6m only from
    events with a complete 6m window — _stats counts just those) and the Senate / House split."""
    g = [e for e in priced if is_composite(e)]
    hz = {h: _stats([e["ret"].get("disc", {}).get(h, {}).get("vs_sector") for e in g]) for h in ("1m", "3m", "6m")}
    six = (ct or {}).get("6m") or {}
    n = len(g)
    return {
        "definition": "political buy, amount midpoint > $100K, into weakness (QTD <= -10% or YTD <= -20% up to the "
                      "trade date), and a repeat or cluster buy (another / the same member in the prior 30 days)",
        "test": {"method": "calendar_time", "hold": "6m", "vs": "sector"},
        "events": n,
        "events_by_chamber": {c: sum(1 for e in g if e["chamber"] == c) for c in ("Senate", "House")},
        "events_with_complete_6m": hz["6m"].get("n", 0),
        "event_excess_vs_sector": hz,
        "calendar_time_6m": six or None,
        "rule": f">= {COMPOSITE_MIN_EVENTS} events, and the calendar-time 6m mean monthly excess vs sector > 0 with "
                "t >= 2 = supported; otherwise not supported (set 2026-12-06, before the first run)",
        "verdict": _composite_verdict(n, six),
    }


def split_tests(priced: list, monthly: dict, events: list | None = None) -> dict:
    """#84: the two pre-set tests (Keith's composite; buys >= $50K) on events disclosed before OOS_BEFORE (out-of-sample)
    and from it (in-sample, the 2026 run's period), each judged by the same rule (>= 30 events, calendar-time 6m mean
    monthly excess vs sector > 0 with t >= 2). The calendar-time portfolio of a period holds only that period's events
    (holdings of late-2025 events run into 2026: their returns are still after the event)."""
    periods = {"out_of_sample": (lambda e: e["disc_date"] < OOS_BEFORE, f"disclosed before {OOS_BEFORE}"),
               "in_sample": (lambda e: e["disc_date"] >= OOS_BEFORE, f"disclosed from {OOS_BEFORE}")}
    out = {"boundary": OOS_BEFORE, "order": ["out_of_sample", "in_sample"],
           "assumption": "2012-2025 counts as out-of-sample on the basis that the composite's parts (chosen summer 2026) "
                         "were not chosen from those years' results",
           "survivorship": "events whose ticker has no price history (often delisted or acquired) are dropped; more of "
                           "them in older years biases those results upward — see events_unpriced per period"}
    for key, (f, label) in periods.items():
        evs = [e for e in priced if f(e)]
        comp_ct = calendar_time(evs, monthly, "buy", is_composite)
        prim_f = lambda e: e["amount"] >= SIGNAL_MIN
        prim_ct = calendar_time(evs, monthly, "buy", prim_f)
        n_prim = sum(1 for e in evs if e["side"] == "buy" and prim_f(e))
        six = (prim_ct or {}).get("6m") or {}
        dates = [e["disc_date"] for e in evs]
        allp = [e for e in (events or []) if f(e)]
        out[key] = {"label": label, "events": len(evs), "events_unpriced": len(allp) - len(evs) if events is not None else None,
                    "tickers_unpriced": len({e["ticker"] for e in allp if not e.get("ret")}) if events is not None else None,
                    "first": min(dates) if dates else None,
                    "last": max(dates) if dates else None,
                    "composite": composite_test(evs, comp_ct),
                    "primary": {"group": "buys >= $50K", "hold": "6m", "vs": "sector", "events": n_prim,
                                "calendar_time_6m": six or None, "verdict": _composite_verdict(n_prim, six),
                                "rule": f">= {COMPOSITE_MIN_EVENTS} events, and the calendar-time 6m mean monthly excess "
                                        "vs sector > 0 with t >= 2 = supported (same rule as the composite)"},
                    "by_year_6m": by_year(evs, "6m")}
    return out


def _composite_verdict(n: int, six: dict) -> str:
    if n < COMPOSITE_MIN_EVENTS:
        return f"insufficient evidence ({n} events < {COMPOSITE_MIN_EVENTS})"
    m = (six or {}).get("monthly_vs_sector") or {}
    if not m.get("n"):
        return "insufficient evidence (no calendar-time months with enough holdings)"
    return "supported" if (m.get("mean") or 0) > 0 and (m.get("t") or 0) >= 2 else "not supported"


def summarise(events: list) -> dict:
    """Per group and horizon: stats of excess return vs sector (disclosure entry), vs SPY, and vs sector from the
    trade date (edge before disclosure). For sells, a NEGATIVE excess means the sale was well timed."""
    out = {}
    for name, f in GROUPS.items():
        g = [e for e in events if f(e) and e.get("ret")]
        row = {"events": len(g)}
        for h in HORIZONS:
            row[h] = {
                "vs_sector": _stats([e["ret"].get("disc", {}).get(h, {}).get("vs_sector") for e in g]),
                "vs_spy": _stats([e["ret"].get("disc", {}).get(h, {}).get("vs_spy") for e in g]),
                "trade_entry_vs_sector": _stats([e["ret"].get("trade", {}).get(h, {}).get("vs_sector") for e in g]),
            }
        out[name] = row
    return out


def by_year(events: list, horizon: str = "6m") -> dict:
    """Stability: all-buys excess vs sector at one horizon, by disclosure year."""
    out = {}
    for y in sorted({e["disc_date"][:4] for e in events}):
        xs = [e["ret"].get("disc", {}).get(horizon, {}).get("vs_sector") for e in events
              if e["side"] == "buy" and e["disc_date"].startswith(y) and e.get("ret")]
        out[y] = _stats(xs)
    return out


# ── the job ───────────────────────────────────────────────────────────────────
class RunCapExceeded(RuntimeError):
    """Raised by a fetch_closes that hit its run-time cap: stops price_events (never read as one ticker's missing
    history), so a cut-short sample is never stored as a result."""


def price_events(events: list, fetch_closes, since: str, progress=None, anchor=None, max_missing: float | None = None) -> tuple:
    """Harness (#12): price every event (event_returns) one ticker at a time, keeping only month-end closes, so memory
    stays small. fetch_closes(symbol, start) -> {date: close}. anchor(event) -> the earliest date whose closes the
    event needs (default: its trade or disclosure date). Returns (monthly, missing tickers, tickers). Raises when SPY
    has no history or too many tickers have none (FMP trouble: not a result)."""
    syms = ["SPY", *sorted(set(SECTOR_ETF.values()))]
    bench, monthly = {}, {}
    for s in syms:
        c = fetch_closes(s, since)
        if c:
            bench[s] = (c, sorted(c))
            monthly[s] = month_end_closes(c)
    if "SPY" not in bench:
        raise RuntimeError("no SPY history — check the FMP key")
    anchor = anchor or (lambda e: _d(e.get("trade_date") or e["disc_date"]) or _d(e["disc_date"]))
    by_t: dict = {}
    for e in events:
        by_t.setdefault(e["ticker"], []).append(e)
    missing = []
    for i, (tk, evs) in enumerate(sorted(by_t.items())):
        if progress and i % 25 == 0:
            progress(i, len(by_t))
        first = min(anchor(e) for e in evs)
        start = (date(first.year - 1, 12, 31) - timedelta(days=10)).isoformat()   # YTD anchor for into_weak
        try:
            c = fetch_closes(tk, start)
        except RunCapExceeded:
            raise
        except Exception as ex:
            log.warning("event study %s: %s", tk, ex)
            c = {}
        if not c:
            missing.append(tk)
            continue
        for e in evs:
            event_returns(e, c, bench)
        monthly[tk] = month_end_closes(c)
    mx = MAX_MISSING_SHARE if max_missing is None else max_missing
    if len(missing) >= MIN_MISSING_FOR_ERROR and len(missing) / len(by_t) > mx:
        raise RuntimeError(f"{len(missing)} of {len(by_t)} tickers returned no price history (> "
                           f"{mx:.0%}): FMP trouble? Not stored as a result; retried next night")
    return monthly, missing, by_t


def holm(pvals: dict) -> dict:
    """Holm-Bonferroni step-down adjustment of {name: p} (None kept as None): controls the chance of any false
    'significant' group across the whole family of tests."""
    items = sorted(((p, k) for k, p in pvals.items() if p is not None))
    m, out, run = len(items), {k: None for k in pvals}, 0.0
    for i, (p, k) in enumerate(items):
        run = max(run, min(1.0, (m - i) * p))
        out[k] = round(run, 4)
    return out


def p_one_sided(t, n=None) -> float | None:
    """P(mean <= 0) from a t statistic: Student t with n - 1 df when n is given (a short calendar-time series), else
    the normal approximation. Numerical (Simpson on the t density), no scipy."""
    if t is None:
        return None
    if not n or n < 3:
        return round(0.5 * math.erfc(t / math.sqrt(2)), 4)
    df = n - 1
    c = math.exp(math.lgamma((df + 1) / 2) - math.lgamma(df / 2)) / math.sqrt(df * math.pi)
    f = lambda x: c * (1 + x * x / df) ** (-(df + 1) / 2)
    a, k = abs(t), 400
    h = a / k
    area = (f(0) + f(a) + sum((4 if i % 2 else 2) * f(i * h) for i in range(1, k))) * h / 3 if a else 0.0
    tail = max(0.0, 0.5 - area)
    return round(tail if t >= 0 else 1 - tail, 4)


def run_study(trades: list, fetch_closes, progress=None, since: str = "2012-01-01", max_missing: float | None = None,
              release_rows: bool = False, check=None) -> dict:
    """trades: cleaned API rows. fetch_closes(symbol, start) -> {date: close}. Fetches one ticker at a time and keeps
    only month-end closes, so memory stays small. release_rows: empty `trades` once the events are built (#84: the
    caller's list then holds nothing during pricing). check(): called once before any price fetch (#84 RSS guard)."""
    n_trades = len(trades)
    events = [e for e in build_events(trades) if e["disc_date"] >= since]
    if release_rows:
        trades.clear()
    if check:
        check()
    monthly, missing, by_t = price_events(events, fetch_closes, since, progress, max_missing=max_missing)
    priced = [e for e in events if e.get("ret")]
    ct = {
        "all buys": calendar_time(priced, monthly, "buy"),
        "buys >= $50K": calendar_time(priced, monthly, "buy", lambda e: e["amount"] >= SIGNAL_MIN),
        "buys, cluster": calendar_time(priced, monthly, "buy", lambda e: e["cluster"]),
        "buys, into weakness": calendar_time(priced, monthly, "buy", lambda e: bool(e.get("into_weak"))),
        "Keith's composite": calendar_time(priced, monthly, "buy", is_composite),
        "all sells": calendar_time(priced, monthly, "sell"),
    }
    return {
        "as_of": date.today().isoformat(),
        "method": {
            "entry": "first close after the disclosure date (also shown from the trade date)",
            "benchmark": "SPDR sector ETF by the stock's sector (SPY when unknown); also vs SPY",
            "horizons_trading_days": HORIZONS, "event": "one per ticker, side and disclosure date",
            "calendar_time": f"monthly, equal-weight, months with >= {CT_MIN_HOLDINGS} holdings",
            "returns": "price returns (no dividends) for stock and benchmark",
        },
        "coverage": {"trades": n_trades, "events": len(events), "events_priced": len(priced),
                     "tickers": len(by_t), "tickers_missing_history": len(missing),
                     "missing_sample": missing[:40], "since": since, "definition": definition(since)},
        "caveats": [
            "Spouse and managed-account trades can't be separated: the stored disclosures carry no owner field.",
            "Tickers without price history (often delisted or acquired) are dropped — survivorship bias.",
            "Events overlap in time: the t-stats per horizon overstate confidence; trust the calendar-time results.",
            "Many cells are tested (groups x horizons x benchmarks): judge on the pre-set primary test below; "
            "a lone significant cell elsewhere is likely noise.",
            "Calendar-time: a holding that stops trading mid-hold drops out, so its final loss is not booked; "
            "a ticker symbol later reused by another company can pick up the wrong price history.",
            "Benchmarks adjust for sector only (no size or momentum adjustment).",
            "Keith's composite: its parts were chosen in summer 2026 using some of the same data, so a sample since "
            "2026-01-01 is partly in-sample.",
            "Trades disclosed after about June 2026 don't have 6 months of returns yet: the 6m figures count only events "
            "with a complete window (see n); the calendar-time portfolio uses whatever holding months exist.",
            "Into weakness uses the stock's close on the trade date (politicians report no price) against the prior "
            "quarter- / year-end close; buys with no trade date or too little history are never 'into weakness'.",
        ],
        "primary": {"group": "buys >= $50K", "method": "calendar_time", "hold": "6m", "vs": "sector",
                    "why": "set before the first run so the January review judges one pre-chosen test"},
        "second_test": {"group": "Keith's composite", "method": "calendar_time", "hold": "6m", "vs": "sector",
                        "min_events": COMPOSITE_MIN_EVENTS, "why": "pre-set with Keith on 2026-11-30 (#7)"},
        "composite": composite_test(priced, ct.get("Keith's composite")),
        **({"split": split_tests(priced, monthly, events),
            "pooled_note": f"composite / calendar_time / summary above pool every year since {since}, in-sample 2026 "
                           "included: judge on split.out_of_sample, not on the pooled figures"} if since < OOS_BEFORE else {}),
        "into_weak_coverage": {"buys": sum(1 for e in priced if e["side"] == "buy"),
                               "known": sum(1 for e in priced if e["side"] == "buy" and e.get("into_weak") is not None),
                               "weak": sum(1 for e in priced if e["side"] == "buy" and e.get("into_weak"))},
        "summary": summarise(priced),
        "calendar_time": ct,
        "by_year_6m": by_year(priced, "6m"),
    }


# ── storage + background run (fund-scanner) ──────────────────────────────────
def _engine():
    import db as _db
    return _db._engine


def ensure_table():
    from sqlalchemy import text
    eng = _engine()
    pk = "SERIAL PRIMARY KEY" if eng.dialect.name == "postgresql" else "INTEGER PRIMARY KEY AUTOINCREMENT"
    with eng.begin() as c:
        c.execute(text(f"""CREATE TABLE IF NOT EXISTS event_study_runs (id {pk}, study TEXT, started_at TEXT,
                           finished_at TEXT, status TEXT, progress TEXT, error TEXT, payload TEXT)"""))
    try:                                         # #7: which study definition a run measured (auto-run key)
        with eng.begin() as c:
            c.execute(text("ALTER TABLE event_study_runs ADD COLUMN " +
                           ("IF NOT EXISTS " if eng.dialect.name == "postgresql" else "") + "definition TEXT"))
    except Exception:
        if eng.dialect.name == "postgresql":     # IF NOT EXISTS can't fail for "already there": a real failure
            raise
        # SQLite: the column is already there


def _update(run_id: int, **kw):
    from sqlalchemy import text
    sets = ", ".join(f"{k} = :{k}" for k in kw)
    with _engine().begin() as c:
        c.execute(text(f"UPDATE event_study_runs SET {sets} WHERE id = :id"), {**kw, "id": run_id})


def _rss_mb(field: str = "VmRSS"):
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith(field + ":"):
                    return round(int(line.split()[1]) / 1024, 1)
    except Exception:
        return None
    return None


def _fmp_calls(job: str = "event_study"):
    try:
        import fmp_meter
        return (fmp_meter.snapshot().get("today") or {}).get("by_job", {}).get(job, 0)
    except Exception:
        return None


def trades_since(since: str) -> str | None:
    """Disclosures to load for a sample starting at `since`: 45 days earlier (cluster / repeat look back 30 days);
    None = everything (the long default sample)."""
    d = _d(since)
    return (d - timedelta(days=45)).isoformat() if d and d.year >= 2020 else None


def _ny_hm() -> tuple:
    from zoneinfo import ZoneInfo
    n = datetime.now(ZoneInfo("America/New_York"))
    return (n.hour, n.minute)


def _release_memory():
    import gc
    gc.collect()
    try:
        import ctypes
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def count_rows(since_date: str | None) -> int:
    """Stored disclosures a run would load (DB count only)."""
    from sqlalchemy import text
    q = "SELECT COUNT(*) FROM political_trades" + (" WHERE disc_date >= :d" if since_date else "")
    with _engine().begin() as c:
        return int(c.execute(text(q), {"d": since_date} if since_date else {}).scalar() or 0)


def start(since: str = "2012-01-01", auto: bool = False, study: str = "political") -> dict:
    """Kick off the study in a background thread; returns the run id. One at a time (in-process lock, plus a Postgres
    advisory lock in the thread so a second process can't run it at the same time). study = FULL_STUDY (#84): the
    same study stored under its own key, with guards (row count before any FMP call, RSS and runtime caps)."""
    from sqlalchemy import text
    if study == FULL_STUDY and not ((0, 30) <= _ny_hm() < FULL_END_NY):
        # refused before any row or lock: a daytime click would only load rows, fail and use up an auto-run try
        return {"status": "refused", "why": "the full-history run runs only 00:30-04:30 ET (quiet window, #84)"}
    if not _lock.acquire(blocking=False):
        return {"status": "already running", **STATE}
    import db as _db
    jl = _db.JobLock(ES_LOCK_KEY)          # held by the run's thread until it ends; a second process gets False
    if not jl.acquire():
        _lock.release()
        return {"status": "already running in another process"}
    defn = definition(since)
    try:
        ensure_table()
        with _engine().begin() as c:
            r = c.execute(text("""INSERT INTO event_study_runs (study, started_at, status, progress, definition)
                                  VALUES (:s, :t, 'running', '0', :d) RETURNING id"""),
                          {"s": study, "t": datetime.utcnow().isoformat(), "d": defn})
            run_id = r.scalar()
    except Exception:
        jl.release()
        _lock.release()
        raise
    STATE.update(running=True, run_id=run_id, done=0, total=None)

    def work():
        t0, rss0, calls0 = time.monotonic(), _rss_mb(), _fmp_calls()
        peak = [rss0 or 0]
        full = study == FULL_STUDY
        try:
            import legislators as _leg
            from scanner import _fmp_get, FMP_STABLE
            ts = trades_since(since)
            if full:                                   # #84: size check first, before loading rows or any FMP call
                n_stored = count_rows(ts)
                if n_stored > FULL_MAX_ROWS:
                    raise RuntimeError(f"{n_stored} stored disclosures > {FULL_MAX_ROWS}: too large to load in one "
                                       "pass; stream by year first (#84). No FMP calls made")
            rows = _leg.clean_rows(_db.get_political_trades(since_date=ts, limit=500000))

            def fetch(sym, start_d):
                if full and (time.monotonic() - t0 > FULL_MAX_RUNTIME_S or _ny_hm() >= FULL_END_NY):
                    raise RunCapExceeded(f"stopped at the quiet-window cap ({FULL_MAX_RUNTIME_S // 60} min or "
                                         f"{FULL_END_NY[0]:02d}:{FULL_END_NY[1]:02d} ET)")
                time.sleep(0.15)                     # pace FMP like the other batch jobs (avoid 429 -> "missing history")
                data = _fmp_get(f"{FMP_STABLE}/historical-price-eod/full",
                                {"symbol": sym, "from": start_d, "to": date.today().isoformat()}) or []
                if isinstance(data, dict):
                    data = data.get("historical") or data.get("data") or []
                out = {}
                for h in data:
                    c = h.get("close")                   # price return only, never mixed with adjusted (total-return) closes
                    if h.get("date") and c:
                        out[h["date"][:10]] = float(c)
                return out

            def prog(i, n):
                STATE.update(done=i, total=n)
                peak[0] = max(peak[0], _rss_mb() or 0)
                if full and peak[0] > FULL_MAX_RSS_MB:
                    raise RunCapExceeded(f"RSS {peak[0]} MB > {FULL_MAX_RSS_MB} MB at {i}/{n} tickers: stopped (#84)")
                _update(run_id, progress=f"{i}/{n} tickers")

            def check():
                r = _rss_mb() or 0
                peak[0] = max(peak[0], r)
                if full and r > FULL_MAX_RSS_MB:
                    raise RunCapExceeded(f"RSS {r} MB > {FULL_MAX_RSS_MB} MB after loading: stopped before any price fetch (#84)")

            n_rows = len(rows)
            payload = run_study(rows, fetch, prog, since=since, max_missing=FULL_MAX_MISSING_SHARE if full else None,
                                release_rows=full, check=check)
            del rows
            c1 = _fmp_calls()
            payload["resources"] = {            # measured on every run (charter: heavy work posts its numbers)
                "trades_loaded": n_rows, "trades_since": ts, "auto": auto, "pid": __import__("os").getpid(),
                "rss_start_mb": rss0, "rss_end_mb": _rss_mb(), "rss_peak_sampled_mb": max(peak[0], _rss_mb() or 0) or None,
                "process_peak_mb": _rss_mb("VmHWM"),
                "fmp_calls": (c1 - calls0) if c1 is not None and calls0 is not None else None,
                "runtime_s": round(time.monotonic() - t0, 1)}
            _update(run_id, status="ok", finished_at=datetime.utcnow().isoformat(), progress="done",
                    payload=json.dumps(payload))
        except Exception as e:
            log.exception("political event study failed (%s)", study)
            _update(run_id, status="error", finished_at=datetime.utcnow().isoformat(), error=f"{type(e).__name__}: {e}")
        finally:
            jl.release()
            STATE.update(running=False)
            _lock.release()
            if full:                               # the master also runs the EOD: hand the freed memory back (#6)
                rows = payload = None
                _release_memory()

    import fmp_meter
    import job_runs                      # insider-scanner #120: the run thread's own job_runs row (error = it failed)
    jid = "event_study_full_run" if study == FULL_STUDY else "event_study_run"
    threading.Thread(target=fmp_meter.bound(job_runs.tracked(jid, work), "event_study"), daemon=True,
                     name=f"pol-event-study-{study}").start()
    return {"status": "started", "run_id": run_id}


def auto_run(since: str = AUTO_SINCE, study: str = "political") -> dict:
    """Scheduled (fund-scanner, 03:45 ET): start the study when no completed run exists for the current definition.
    Skips while one runs, while the EOD holds its lock, and after AUTO_MAX_ERRORS failed runs of this definition."""
    from sqlalchemy import text
    import db as _db
    if STATE.get("running"):
        return {"status": "skipped", "why": "a run is in progress"}
    if study == FULL_STUDY and not ((0, 30) <= _ny_hm() <= FULL_START_BY_NY):
        return {"status": "skipped", "why": "full-history run starts only 00:30-03:59 ET (quiet window)"}
    if _db.job_lock_held(_db.EOD_LOCK_KEY):
        return {"status": "skipped", "why": "the EOD job is running"}
    ensure_table()
    defn = definition(since)
    with _engine().begin() as c:
        rs = c.execute(text("""SELECT status, started_at FROM event_study_runs WHERE study = :s
                               AND definition = :d"""), {"s": study, "d": defn}).mappings().all()
    if any(r["status"] == "ok" for r in rs):
        return {"status": "skipped", "why": "already done for this definition", "definition": defn}
    now = datetime.utcnow()
    fresh = [r for r in rs if r["status"] == "running" and r.get("started_at")
             and now - datetime.fromisoformat(r["started_at"]) < timedelta(hours=2)]
    if fresh:
        return {"status": "skipped", "why": "a run of this definition started < 2h ago", "definition": defn}
    errs = sum(1 for r in rs if r["status"] in ("error", "running"))     # a 'running' row older than 2h was killed
    if errs >= AUTO_MAX_ERRORS:
        log.warning("event study auto-run: %d failed runs for definition %s; not retrying", errs, defn)
        return {"status": "skipped", "why": f"{errs} failed runs for this definition", "definition": defn}
    log.info("event study auto-run: starting %s (since %s, definition %s)", study, since, defn)
    return start(since, auto=True, study=study)


def latest(study: str = "political") -> dict:
    from sqlalchemy import text
    ensure_table()
    with _engine().begin() as c:
        rows = c.execute(text("""SELECT id, started_at, finished_at, status, progress, error, payload, definition
                                 FROM event_study_runs WHERE study = :s ORDER BY id DESC LIMIT 1"""), {"s": study}).mappings().all()
    if not rows:
        return {"status": "never run"}
    r = dict(rows[0])
    # a Render restart mid-run leaves the row 'running' forever: report it as an error after 2h
    if r.get("status") == "running" and not STATE.get("running"):
        try:
            if datetime.utcnow() - datetime.fromisoformat(r["started_at"]) > timedelta(hours=2):
                r["status"], r["error"] = "error", "stale: run did not finish (service restarted?) - start it again"
        except Exception:
            pass
    r["payload"] = json.loads(r["payload"]) if r.get("payload") else None
    if r.get("status") != "ok":            # running / failed: keep the last completed result visible (#7 panel)
        with _engine().begin() as c:
            ok = c.execute(text("""SELECT id, started_at, finished_at, status, payload, definition FROM event_study_runs
                                   WHERE study = :s AND status = 'ok' ORDER BY id DESC LIMIT 1"""), {"s": study}).mappings().all()
        if ok:
            o = dict(ok[0])
            o["payload"] = json.loads(o["payload"]) if o.get("payload") else None
            r["last_ok"] = o
    return r
