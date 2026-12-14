"""
Insider-buying event study (insider-scanner #12): does following open-market Form 4 purchases beat the sector ETF,
and which attributes of a purchase carry the edge? Context for the charter's continuous signal review; it never
changes the Radar by itself (a rule change needs a pre-set test to pass and #22's process).

Built on the political study's harness (pol_event_study: price_events, event_returns, weakness, calendar_time, _stats,
holm), so both studies measure returns the same way.

Design (set before the first run, Dec 9 2026):
  * Events: open-market purchases (transaction_type 'Purchase', not flagged non-open-market) from the shared
    form4_transactions table, one per (ticker, FILING date): several insiders filing the same day is one bet.
  * Entry = the first close strictly AFTER the Form 4 filing date (the first price a follower could get; strict point
    in time). Also measured from the trade date, to show how much edge leaks out before filing.
  * Excess vs the stock's SPDR sector ETF (sector from ticker_metadata; SPY when unknown) and vs SPY at 1w / 1m / 3m /
    6m / 9m / 12m; calendar-time portfolios (1 / 3 / 6 / 12-month holds, equal weight, >= 5 holdings).
  * Attributes mirror the Radar's insider rules (radar_engine.ins_compute), each looking BACK only:
      role         best tier among the event's buyers: C-Suite > Officer > Director > 10% Owner
      conviction   an officer (C-Suite / Officer) opening a new position or adding >= 25% to the holding
      large        a purchase >= $1M by someone other than a 10% owner
      cluster      3+ distinct insiders buying the ticker with trade dates within 14 days, among Form 4s filed on
                   or before this one
      into weakness  QTD <= -10% or YTD <= -20% up to the trade date (weak_q: also >= $100K, not a 10% owner)
      planned      every purchase in the event was under a 10b5-1 plan (when known)
  * PRIMARY pre-set test: the Radar's insider signal (conviction, large, cluster or weak_q), calendar-time 6-month
    hold, monthly excess vs sector: supported only with >= 30 events, mean > 0 and t >= 2. All other groups are
    reported with Holm-adjusted one-sided p-values (many groups are tested; a lone "significant" cell is likely noise).

Known limits (in the payload): purchases only (Form 4 sales aren't loaded); the sample is whatever history
form4_transactions holds (universe tickers, not the whole market); tickers without FMP history drop out (survivorship).
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from datetime import date, datetime, timedelta

import pol_event_study as P

log = logging.getLogger("insider_event_study")

STUDY = "insider"
STUDY_VERSION = "2026-12-09.1"     # bump when GROUPS / thresholds / method change (part of the definition hash)
AUTO_SINCE = "2000-01-01"          # every stored purchase (the table holds what insider-scanner has fetched)
CLUSTER_DAYS, CLUSTER_MIN = 14, 3  # = radar_engine.ins_compute
CONV_PCT = 25.0                    # holding_pct_change >= this (or a new position), officers only
LARGE_K = 1000.0                   # value_k >= this ($1M), not a 10% owner
WEAK_MIN_K = 100.0                 # weak_q: into weakness AND >= $100K, not a 10% owner
MAX_RUNTIME_S = 40 * 60            # stop (error, retried next night) so a slow FMP night can't run past ~04:30 ET
MIN_EVENTS = 30                    # primary test: fewer events = insufficient evidence
INFORMED = ("C-Suite", "Officer")
TIER_RANK = {"C-Suite": 4, "Officer": 3, "Director": 2, "10% Owner": 1}
# = insider-scanner main._tag_comp_pattern (director fees paid in stock): the Radar drops these rows, and 10b5-1
# planned ones, before computing any insider flag; the study's signal flags do the same (#12 review)
COMP_MIN_DIRECTORS, COMP_MAX_VALUE_K, COMP_MAX_PCT = 3, 100.0, 2.0
COMP_QE_BEFORE, COMP_QE_AFTER = 7, 15
_CSUITE_RE = re.compile(          # = insider-scanner main._CSUITE_RE (rows stored before insider_tier existed)
    r"\bchief\b|\b(ceo|cfo|coo|cto|cio|cao|cmo|clo|cso)\b|(?<!vice )(?<!vice-)\bpresident\b|\bchair", re.I)

STATE: dict = {"running": False}


def tier_of(role: str | None) -> str:
    """= insider-scanner main._insider_tier."""
    parts = [p.strip() for p in (role or "").split(",") if p.strip()]
    if not parts:
        return "Unknown"
    director = any(p.lower() == "director" for p in parts)
    ten_pct = any("10%" in p for p in parts)
    is_other = lambda p: p.lower() == "other" or p.lower().startswith("other:")
    officers = [p for p in parts if p.lower() != "director" and "10%" not in p and not is_other(p)]
    if any(_CSUITE_RE.search(o) for o in officers):
        return "C-Suite"
    if officers:
        return "Officer"
    if director:
        return "Director"
    if ten_pct:
        return "10% Owner"
    return "Other"


def _near_quarter_end(d: str) -> bool:
    """= insider-scanner main._near_quarter_end."""
    dt = P._d(d)
    if not dt:
        return False
    for y in (dt.year - 1, dt.year):
        for m in (3, 6, 9, 12):
            qe = (datetime(y, m, 28) + timedelta(days=4)).replace(day=1).date() - timedelta(days=1)
            if -COMP_QE_BEFORE <= (dt - qe).days <= COMP_QE_AFTER:
                return True
    return False


def _is_director(r: dict) -> bool:
    """= insider-scanner main._is_director (on the stored tier / role)."""
    return (r["_tier"] == "Director" or
            ("director" in (r.get("insider_role") or "").lower() and r["_tier"] not in INFORMED))


def comp_rows(rows: list) -> set:
    """ids (index into `rows`) matching the director-fees-in-stock pattern (= main._tag_comp_pattern): 3+ distinct
    directors, same ticker and trade date near a quarter-end, each < $100K and adding < 2% (unknown = small), no new
    position. Called on the rows public by an event's filing date (point in time)."""
    groups: dict = {}
    for i, r in enumerate(rows):
        d = r["_td"]
        if not _is_director(r) or not _near_quarter_end(d) or r.get("is_new_position"):
            continue
        if _num(r.get("value_k"), 0.0) >= COMP_MAX_VALUE_K:
            continue
        pct = _num(r.get("holding_pct_change"))
        if pct is not None and pct >= COMP_MAX_PCT:
            continue
        groups.setdefault((r["ticker"], d), []).append(i)
    out = set()
    for g in groups.values():
        if len({rows[i].get("insider_name") for i in g}) >= COMP_MIN_DIRECTORS:
            out.update(g)
    return out


def _planned(r) -> bool:
    return r.get("planned_10b5_1") in (1, True, "1")


def _num(v, default=None):
    try:
        return default if v is None else float(v)
    except (TypeError, ValueError):
        return default


# ── events ────────────────────────────────────────────────────────────────────
def build_events(rows: list, sectors: dict | None = None) -> list:
    """form4_transactions purchase rows -> events {ticker, side 'buy', disc_date (= filing date), trade_date (earliest,
    not after the filing), tier, value_k, n_insiders, conv, large, cluster, planned, sector}. Look-back only."""
    sectors = sectors or {}
    rows = [r for r in rows if (r.get("transaction_type") or "") == "Purchase" and not r.get("non_open_market")
            and P._d(r.get("filing_date")) and re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,6}", (r.get("ticker") or "").upper().strip())]
    for r in rows:
        r["ticker"] = r["ticker"].upper().strip()
        r["filing_date"] = r["filing_date"][:10]
        td = (r.get("trade_date") or "")[:10]
        r["_td"] = td if P._d(td) and td <= r["filing_date"] else r["filing_date"]
        r["_tier"] = r.get("insider_tier") or tier_of(r.get("insider_role"))
    by_t: dict = {}
    for r in rows:
        by_t.setdefault(r["ticker"], []).append(r)
    out = []
    for tk, rs in by_t.items():
        rs.sort(key=lambda r: r["filing_date"])
        by_f: dict = {}
        for r in rs:
            by_f.setdefault(r["filing_date"], []).append(r)
        for fd, g in sorted(by_f.items()):
            known = [r for r in rs if r["filing_date"] <= fd]           # public by this filing date
            # the Radar's row filter (point in time): no 10b5-1 planned; the director-fee pattern is found among the
            # rest (as insider-scanner tags it after dropping planned rows) and dropped too
            unplanned = [r for r in known if not _planned(r)]
            comp_ids = {id(unplanned[i]) for i in comp_rows(unplanned)}
            radar = [r for r in unplanned if id(r) not in comp_ids]
            rg = [r for r in radar if r["filing_date"] == fd]
            td0 = min(r["_td"] for r in g)
            d0 = P._d(td0)
            near = {r.get("insider_name") or "?" for r in radar
                    if abs((P._d(r["_td"]) - d0).days) <= CLUSTER_DAYS}
            tiers = [r["_tier"] for r in g]
            best = max(tiers, key=lambda t: TIER_RANK.get(t, 0))
            val = sum(_num(r.get("value_k"), 0.0) for r in g)
            plans = [r.get("planned_10b5_1") for r in g]
            out.append({
                "ticker": tk, "side": "buy", "disc_date": fd, "trade_date": td0, "sector": sectors.get(tk) or "",
                "tier": best if best in TIER_RANK else "Other", "value_k": round(val, 1),
                "n_insiders": len({r.get("insider_name") or "?" for r in g}),
                "comp_pattern": all(id(r) in comp_ids for r in g),
                "conv": any(r["_tier"] in INFORMED and (bool(r.get("is_new_position"))
                                                        or _num(r.get("holding_pct_change"), 0.0) >= CONV_PCT) for r in rg),
                "new_position": any(r["_tier"] in INFORMED and bool(r.get("is_new_position")) for r in rg),
                "large": any(_num(r.get("value_k"), 0.0) >= LARGE_K and r["_tier"] != "10% Owner" for r in rg),
                "weak_ok": any(_num(r.get("value_k"), 0.0) >= WEAK_MIN_K and r["_tier"] != "10% Owner" for r in rg),
                "cluster": bool(rg) and len(near) >= CLUSTER_MIN,
                "planned": (all(_planned(r) for r in g) if all(p is not None for p in plans) else None),
            })
    out.sort(key=lambda e: (e["ticker"], e["disc_date"]))
    return out


def weak_q(e) -> bool:
    return bool(e.get("into_weak")) and e["weak_ok"]


def radar_signal(e) -> bool:
    return e["conv"] or e["large"] or e["cluster"] or weak_q(e)


GROUPS = {
    "all buys":                         lambda e: True,
    "Radar insider signal":             radar_signal,
    "no Radar signal":                  lambda e: not radar_signal(e),
    "C-Suite":                          lambda e: e["tier"] == "C-Suite",
    "Officer (not C-Suite)":            lambda e: e["tier"] == "Officer",
    "Director only":                    lambda e: e["tier"] == "Director",
    "10% owner only":                   lambda e: e["tier"] == "10% Owner",
    "buys >= $100K":                    lambda e: e["value_k"] >= WEAK_MIN_K,
    "large (>= $1M, not 10% owner)":    lambda e: e["large"],
    "conviction (officer new / +25%)":  lambda e: e["conv"],
    "officer new position":             lambda e: e["new_position"],
    "cluster (3+ insiders, 14d)":       lambda e: e["cluster"],
    "into weakness":                    lambda e: bool(e.get("into_weak")),
    "into weakness, >= $100K":          weak_q,
    "conviction + (cluster or weakness)": lambda e: e["conv"] and (e["cluster"] or bool(e.get("into_weak"))),
    "10b5-1 planned":                   lambda e: e["planned"] is True,
    "not planned":                      lambda e: e["planned"] is False,
    "director-fee pattern":             lambda e: e["comp_pattern"],
}
PRIMARY = "Radar insider signal"


def definition(since: str) -> str:
    import hashlib
    spec = {"study": STUDY, "version": STUDY_VERSION, "groups": list(GROUPS), "primary": PRIMARY,
            "horizons": P.HORIZONS, "ct": list(P.CT_HOLD_MONTHS), "ct_min": P.CT_MIN_HOLDINGS,
            "thresholds": [CLUSTER_DAYS, CLUSTER_MIN, CONV_PCT, LARGE_K, WEAK_MIN_K, P.WEAK_QTD, P.WEAK_YTD, MIN_EVENTS],
            "since": since}
    return hashlib.sha256(json.dumps(spec, sort_keys=True).encode()).hexdigest()[:16]


def summarise(events: list) -> dict:
    out = {}
    for name, f in GROUPS.items():
        g = [e for e in events if f(e) and e.get("ret")]
        row = {"events": len(g)}
        for h in P.HORIZONS:
            row[h] = {"vs_sector": P._stats([e["ret"].get("disc", {}).get(h, {}).get("vs_sector") for e in g]),
                      "vs_spy": P._stats([e["ret"].get("disc", {}).get(h, {}).get("vs_spy") for e in g]),
                      "trade_entry_vs_sector": P._stats([e["ret"].get("trade", {}).get(h, {}).get("vs_sector") for e in g])}
        out[name] = row
    return out


def verdict(n: int, six: dict) -> str:
    if n < MIN_EVENTS:
        return f"insufficient evidence ({n} events < {MIN_EVENTS})"
    m = (six or {}).get("monthly_vs_sector") or {}
    if not m.get("n"):
        return "insufficient evidence (no calendar-time months with enough holdings)"
    return "supported" if (m.get("mean") or 0) > 0 and (m.get("t") or 0) >= 2 else "not supported"


def run_study(rows: list, fetch_closes, progress=None, since: str = AUTO_SINCE, sectors: dict | None = None) -> dict:
    events = [e for e in build_events(rows, sectors) if e["disc_date"] >= since]
    if not events:
        raise RuntimeError("no insider purchases in form4_transactions for the sample")
    first = min(P._d(e["trade_date"]) for e in events)
    bench_since = (date(first.year - 1, 12, 31) - timedelta(days=10)).isoformat()   # not 27 years of ETF history
    monthly, missing, by_t = P.price_events(events, fetch_closes, bench_since, progress)
    priced = [e for e in events if e.get("ret")]
    ct = {name: P.calendar_time(priced, monthly, "buy", f) for name, f in GROUPS.items()}
    six = {k: (v or {}).get("6m") or {} for k, v in ct.items()}
    pvals = {k: P.p_one_sided((v.get("monthly_vs_sector") or {}).get("t"), (v.get("monthly_vs_sector") or {}).get("n"))
             for k, v in six.items()}
    adj = P.holm(pvals)
    prim = [e for e in priced if radar_signal(e)]
    return {
        "study": STUDY, "as_of": date.today().isoformat(),
        "method": {
            "entry": "first close after the Form 4 filing date (also shown from the trade date)",
            "event": "one per ticker and filing date (open-market purchases only)",
            "benchmark": "SPDR sector ETF by the stock's sector (SPY when unknown); also vs SPY",
            "horizons_trading_days": P.HORIZONS,
            "calendar_time": f"monthly, equal-weight, months with >= {P.CT_MIN_HOLDINGS} holdings",
            "returns": "price returns (no dividends) for stock and benchmark",
            "multiple_testing": "Holm-adjusted one-sided p (mean monthly excess <= 0) of each group's calendar-time "
                                "6m series, Student t with months - 1 df (no autocorrelation correction); the primary "
                                "test is judged only by its own pre-set rule",
        },
        "coverage": {"rows": len(rows), "events": len(events), "events_priced": len(priced), "tickers": len(by_t),
                     "tickers_missing_history": len(missing), "missing_sample": missing[:40], "since": since,
                     "first_filing": min(e["disc_date"] for e in events), "last_filing": max(e["disc_date"] for e in events),
                     "definition": definition(since)},
        "caveats": [
            "Purchases only: Form 4 sales aren't loaded, so selling signals can't be tested here.",
            "The sample is what form4_transactions holds (Osprey's universes as fetched), not every US stock.",
            "Tickers without price history (often delisted or acquired) are dropped: survivorship bias.",
            "Events overlap in time: per-horizon t-stats overstate confidence; trust the calendar-time results.",
            "Many groups are tested: judge on the pre-set primary test; other groups carry Holm-adjusted p-values.",
            "Benchmarks adjust for sector only (no size or momentum adjustment).",
            "Recent filings don't have long windows yet: each horizon counts only events with a complete window (n).",
            "One stored row per Form 4 (usually its first purchase line): a filing's value can be understated, so the "
            "size groups (>= $100K, >= $1M, weakness >= $100K) undercount, as in the Radar.",
            "Sector (for the ETF benchmark) is today's ticker_metadata sector, not the one at the time.",
            "Signal flags use the Radar's row filter (no 10b5-1 planned, no director-fee pattern), point in time. The "
            "cluster window is +/-14 days around the event's earliest trade date (the Radar: around each row); into "
            "weakness uses closes to the trade date (the Radar: the Form 4 price vs month-end closes).",
            "Calendar-time months overlap holdings: t-stats and p-values carry no autocorrelation correction.",
        ],
        "primary": {
            "group": PRIMARY, "method": "calendar_time", "hold": "6m", "vs": "sector",
            "definition": "conviction (officer new position or +25% holding), large (>= $1M, not a 10% owner), cluster "
                          "(3+ insiders within 14 days) or into weakness >= $100K (not a 10% owner)",
            "rule": f">= {MIN_EVENTS} events, and the calendar-time 6m mean monthly excess vs sector > 0 with t >= 2 = "
                    "supported (set 2026-12-09, before the first run)",
            "events": len(prim), "calendar_time_6m": six.get(PRIMARY) or None,
            "verdict": verdict(len(prim), six.get(PRIMARY)),
        },
        "calendar_time": ct,
        "ct6m_p": {k: {"p": pvals[k], "holm_p": adj[k]} for k in GROUPS},
        "summary": summarise(priced),
        "by_year_6m": {y: P._stats([e["ret"].get("disc", {}).get("6m", {}).get("vs_sector") for e in priced
                                    if e["disc_date"].startswith(y)]) for y in sorted({e["disc_date"][:4] for e in priced})},
        "into_weak_coverage": {"buys": len(priced), "known": sum(1 for e in priced if e.get("into_weak") is not None),
                               "weak": sum(1 for e in priced if e.get("into_weak"))},
    }


# ── storage + background run (fund-scanner; same table and lock as the political study) ─────────────────────────
COLS = ("ticker, filing_date, trade_date, insider_name, insider_role, insider_tier, transaction_type, value_k, "
        "holding_pct_change, is_new_position, planned_10b5_1, non_open_market")


def load_rows(since: str) -> list:
    """Purchase rows filed since `since - 45 days` (cluster look-back), only the columns used. The table is written by
    insider-scanner (shared osprey-db), whose startup adds every column read here."""
    from sqlalchemy import text
    eng = P._engine()
    lo = ((P._d(since) or date(2000, 1, 1)) - timedelta(days=45)).isoformat()
    cols = COLS
    with eng.begin() as c:
        try:
            rs = c.execute(text(f"SELECT {cols} FROM form4_transactions WHERE transaction_type = 'Purchase' "
                                "AND filing_date >= :lo"), {"lo": lo}).mappings().all()
        except Exception:
            raise RuntimeError("form4_transactions not readable (insider-scanner's table in the shared DB)")
    return [dict(r) for r in rs]


def load_sectors(tickers: set) -> dict:
    from sqlalchemy import text
    out, ts = {}, sorted(tickers)
    with P._engine().begin() as c:
        for i in range(0, len(ts), 500):
            part = ts[i:i + 500]
            q = "SELECT ticker, sector FROM ticker_metadata WHERE ticker IN (" + ",".join(f":t{j}" for j in range(len(part))) + ")"
            for r in c.execute(text(q), {f"t{j}": t for j, t in enumerate(part)}).fetchall():
                if r[1]:
                    out[r[0]] = r[1]
    return out


def start(since: str = AUTO_SINCE, auto: bool = False) -> dict:
    """Background run; one event study at a time (the political study's in-process lock and Postgres advisory lock)."""
    from sqlalchemy import text
    import db as _db
    if not P._lock.acquire(blocking=False):
        return {"status": "already running (an event study is in progress)"}
    jl = _db.JobLock(P.ES_LOCK_KEY)
    if not jl.acquire():
        P._lock.release()
        return {"status": "already running in another process"}
    defn = definition(since)
    try:
        P.ensure_table()
        with P._engine().begin() as c:
            r = c.execute(text("""INSERT INTO event_study_runs (study, started_at, status, progress, definition)
                                  VALUES (:s, :t, 'running', '0', :d) RETURNING id"""),
                          {"s": STUDY, "t": datetime.utcnow().isoformat(), "d": defn})
            run_id = r.scalar()
    except Exception:
        jl.release()
        P._lock.release()
        raise
    STATE.update(running=True, run_id=run_id, done=0, total=None)

    def work():
        t0, rss0, calls0 = time.monotonic(), P._rss_mb(), P._fmp_calls()
        peak = [rss0 or 0]
        try:
            from scanner import _fmp_get, FMP_STABLE
            rows = load_rows(since)
            sectors = load_sectors({(r.get("ticker") or "").upper().strip() for r in rows})

            def fetch(sym, start_d):
                if time.monotonic() - t0 > MAX_RUNTIME_S:
                    raise P.RunCapExceeded(f"stopped after {MAX_RUNTIME_S // 60} min (quiet-window cap); retried next night")
                time.sleep(0.15)                     # paced like the political study
                data = _fmp_get(f"{FMP_STABLE}/historical-price-eod/full",
                                {"symbol": sym, "from": start_d, "to": date.today().isoformat()}) or []
                if isinstance(data, dict):
                    data = data.get("historical") or data.get("data") or []
                return {h["date"][:10]: float(h["close"]) for h in data if h.get("date") and h.get("close")}

            def prog(i, n):
                STATE.update(done=i, total=n)
                peak[0] = max(peak[0], P._rss_mb() or 0)
                P._update(run_id, progress=f"{i}/{n} tickers")

            n_rows = len(rows)
            payload = run_study(rows, fetch, prog, since=since, sectors=sectors)
            del rows
            c1 = P._fmp_calls()
            payload["resources"] = {
                "rows_loaded": n_rows, "auto": auto, "pid": __import__("os").getpid(),
                "rss_start_mb": rss0, "rss_end_mb": P._rss_mb(), "rss_peak_sampled_mb": max(peak[0], P._rss_mb() or 0) or None,
                "process_peak_mb": P._rss_mb("VmHWM"),
                "fmp_calls": (c1 - calls0) if c1 is not None and calls0 is not None else None,
                "runtime_s": round(time.monotonic() - t0, 1)}
            P._update(run_id, status="ok", finished_at=datetime.utcnow().isoformat(), progress="done",
                      payload=json.dumps(payload))
        except Exception as e:
            log.exception("insider event study failed")
            P._update(run_id, status="error", finished_at=datetime.utcnow().isoformat(), error=f"{type(e).__name__}: {e}")
        finally:
            jl.release()
            STATE.update(running=False)
            P._lock.release()

    import fmp_meter
    import job_runs                      # insider-scanner #120: the run thread's own job_runs row (error = it failed)
    threading.Thread(target=fmp_meter.bound(job_runs.tracked("insider_event_study_run", work), "event_study"),
                     daemon=True, name="insider-event-study").start()
    return {"status": "started", "run_id": run_id}


def auto_run(since: str = AUTO_SINCE) -> dict:
    """From fund-scanner's event_study_auto (03:45 ET), after the political study has nothing to do: start once per
    definition; skip while any event study runs or the EOD holds its lock; give up after P.AUTO_MAX_ERRORS failures."""
    from sqlalchemy import text
    import db as _db
    if STATE.get("running") or P.STATE.get("running"):
        return {"status": "skipped", "why": "an event study is in progress"}
    if _db.job_lock_held(_db.EOD_LOCK_KEY):
        return {"status": "skipped", "why": "the EOD job is running"}
    P.ensure_table()
    defn = definition(since)
    with P._engine().begin() as c:
        rs = c.execute(text("SELECT status, started_at FROM event_study_runs WHERE study = :s AND definition = :d"),
                       {"s": STUDY, "d": defn}).mappings().all()
    if any(r["status"] == "ok" for r in rs):
        return {"status": "skipped", "why": "insider study already done for this definition", "definition": defn}
    now = datetime.utcnow()
    if any(r["status"] == "running" and r.get("started_at") and now - datetime.fromisoformat(r["started_at"]) < timedelta(hours=2)
           for r in rs):
        return {"status": "skipped", "why": "an insider run of this definition started < 2h ago", "definition": defn}
    errs = sum(1 for r in rs if r["status"] in ("error", "running"))
    if errs >= P.AUTO_MAX_ERRORS:
        log.warning("insider event study: %d failed runs for definition %s; not retrying", errs, defn)
        return {"status": "skipped", "why": f"{errs} failed insider runs for this definition", "definition": defn}
    log.info("insider event study auto-run: starting (since %s, definition %s)", since, defn)
    return start(since, auto=True)


def latest() -> dict:
    from sqlalchemy import text
    P.ensure_table()
    q = ("SELECT id, started_at, finished_at, status, progress, error, payload, definition FROM event_study_runs "
         "WHERE study = :s {} ORDER BY id DESC LIMIT 1")
    with P._engine().begin() as c:
        rows = c.execute(text(q.format("")), {"s": STUDY}).mappings().all()
    if not rows:
        return {"status": "never run"}
    r = dict(rows[0])
    if r.get("status") == "running" and not STATE.get("running"):
        try:
            if datetime.utcnow() - datetime.fromisoformat(r["started_at"]) > timedelta(hours=2):
                r["status"], r["error"] = "error", "stale: run did not finish (service restarted?)"
        except Exception:
            pass
    r["payload"] = json.loads(r["payload"]) if r.get("payload") else None
    if r.get("status") != "ok":
        with P._engine().begin() as c:
            ok = c.execute(text(q.format("AND status = 'ok'")), {"s": STUDY}).mappings().all()
        if ok:
            o = dict(ok[0])
            o["payload"] = json.loads(o["payload"]) if o.get("payload") else None
            r["last_ok"] = o
    return r
