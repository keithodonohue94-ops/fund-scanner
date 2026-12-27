"""
db.py — Persistent storage for EOD fundamentals snapshots.

Schema: one row per (snapshot_date, universe, ticker).
Duplicate scans on the same day upsert (update) rather than insert.

Requires DATABASE_URL env var pointing to a PostgreSQL instance.
Falls back to SQLite for local development.
"""

import json
import os
import logging
from collections import defaultdict
from datetime import date, datetime, timedelta

from sqlalchemy import (
    create_engine, Column, Float, String, Date, DateTime,
    Integer, Boolean, Text, UniqueConstraint, Index, bindparam, text
)
from sqlalchemy.orm import declarative_base, sessionmaker

logger = logging.getLogger(__name__)

# ── Engine setup ──────────────────────────────────────────────────────────────

_DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite:///fundamentals.db")

# Render supplies postgres:// — SQLAlchemy needs postgresql://
if _DATABASE_URL.startswith("postgres://"):
    _DATABASE_URL = _DATABASE_URL.replace("postgres://", "postgresql://", 1)

_engine = create_engine(
    _DATABASE_URL,
    pool_pre_ping=True,       # detect stale connections
    pool_recycle=300,         # recycle connections every 5 min
)
_Session = sessionmaker(bind=_engine)
Base = declarative_base()


def _dispose_pool_after_fork():
    """A forked child (gunicorn worker forked from a preloaded master) must not reuse the parent's pooled connections:
    two processes on one socket corrupt both sessions. SQLAlchemy's documented fix: drop the inherited pool without
    closing the parent's connections; the child opens its own."""
    try:
        _engine.dispose(close=False)
    except TypeError:                     # SQLAlchemy < 1.4.33 has no close=: just forget the pool
        _engine.pool = _engine.pool.recreate()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_dispose_pool_after_fork)


def raw_connection():
    """A DB-API connection from the engine's pool (job_runs.py, insider-scanner #82); close() returns it to the pool."""
    return _engine.raw_connection()


def is_postgres() -> bool:
    return _engine.dialect.name == "postgresql"


# ── Cross-process job lock ────────────────────────────────────────────────────
EOD_LOCK_KEY = 0x0F5D_E0D1            # pg advisory lock id for the EOD job (any constant unique to this app)


def job_lock_held(key: int = EOD_LOCK_KEY) -> bool | None:
    """Is the advisory lock held by any session (i.e. the job is running in some process)? None if unknown (SQLite,
    DB error). A one-bigint advisory key shows in pg_locks as classid = high 32 bits, objid = low 32 bits, objsubid 1."""
    if _engine.dialect.name != "postgresql":
        return None
    try:
        with _engine.connect() as conn:
            return bool(conn.execute(text(
                """SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND granted
                   AND classid = :hi AND objid = :lo AND objsubid = 1)"""),
                {"hi": (key >> 32) & 0xFFFFFFFF, "lo": key & 0xFFFFFFFF}).scalar())
    except Exception as exc:
        logger.warning("advisory lock check failed: %s", exc)
        return None


class JobLock:
    """Postgres session advisory lock held on its own connection for the length of a job, so the EOD can't run twice
    at once even when two processes (a preloaded gunicorn master running the scheduler and a worker serving
    /api/eod-run) each have their own in-process lock. Released on exit, or by Postgres if the process dies.
    On SQLite (local runs, tests) it always succeeds (single process)."""

    def __init__(self, key: int = EOD_LOCK_KEY):
        self.key, self.conn, self.held = key, None, False

    def acquire(self) -> bool:
        if _engine.dialect.name != "postgresql":
            self.held = True
            return True
        try:
            self.conn = _engine.connect()
            self.held = bool(self.conn.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": self.key}).scalar())
            self.conn.commit()            # a session lock outlives the transaction; don't sit "idle in transaction"
        except Exception as exc:          # DB trouble: don't block the job on the lock itself
            logger.warning("advisory lock %s unavailable (%s): running without it", self.key, exc)
            self.held = True
            self._close()
            return True
        if not self.held:
            self._close()
        return self.held

    def release(self):
        if self.conn is not None and self.held:
            try:
                self.conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": self.key})
                self.conn.commit()
            except Exception as exc:          # drop the DB connection itself so Postgres releases the lock
                logger.warning("advisory unlock %s failed (%s); invalidating the connection", self.key, exc)
                try:
                    self.conn.invalidate()
                except Exception:
                    pass
        self.held = False
        self._close()

    def _close(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None


# ── Models ────────────────────────────────────────────────────────────────────

class FundamentalsSnapshot(Base):
    __tablename__ = "fundamentals_snapshot"

    id            = Column(Integer, primary_key=True)
    snapshot_date = Column(Date,    nullable=False)
    universe      = Column(String(50), nullable=False)
    ticker        = Column(String(20), nullable=False)

    # Price & market
    price         = Column(Float)
    chg_pct       = Column(Float)
    mkt_cap       = Column(Float)

    # Valuation
    pe            = Column(Float)
    fwd_pe        = Column(Float)
    peg           = Column(Float)
    ps            = Column(Float)

    # Price target
    avg_pt        = Column(Float)   # analyst consensus price target ($)
    pt_pct        = Column(Float)   # % current price is above (+) or below (-) avg PT

    # Capital structure
    debt_to_equity = Column(Float)

    # Growth & margins
    rev_growth    = Column(Float)
    gross_margin  = Column(Float)
    op_margin     = Column(Float)
    op_delta      = Column(Float)   # QoQ op margin change
    gm_delta      = Column(Float)   # QoQ gross margin change

    # EPS components (for browser-side multiple recomputation)
    ttm_eps        = Column(Float, nullable=True)
    ntm_eps        = Column(Float, nullable=True)
    eps_growth_rate = Column(Float, nullable=True)

    created_at    = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("snapshot_date", "universe", "ticker", name="uq_snap"),
        Index("ix_snap_ticker",   "ticker"),
        Index("ix_snap_universe", "universe", "snapshot_date"),
    )


class PoliticalTrade(Base):
    __tablename__ = "political_trades"

    id          = Column(Integer, primary_key=True)
    chamber     = Column(String(10),  nullable=False)   # "Senate" | "House"
    name        = Column(String(200), nullable=False)
    party       = Column(String(20))
    district    = Column(String(100))
    ticker      = Column(String(20),  nullable=False)
    asset       = Column(String(500))
    type        = Column(String(100))                   # "Purchase", "Sale (Full)", …
    amount      = Column(String(100))                   # "$1,001 - $15,000"
    trade_date  = Column(String(10))                    # YYYY-MM-DD
    disc_date   = Column(String(10))                    # YYYY-MM-DD (disclosed / filed)
    lag_days    = Column(Integer)
    link        = Column(String(500))
    sector      = Column(String(100))                   # Technology, Healthcare, …
    price_at_trade     = Column(Float)                  # EOD close on trade_date
    price_last         = Column(Float)                  # Most recent closing price
    price_last_updated = Column(DateTime)               # When price_last was fetched
    price_30d          = Column(Float)                  # EOD close ~30 days after trade_date
    price_60d          = Column(Float)                  # EOD close ~60 days after trade_date
    price_90d          = Column(Float)                  # EOD close ~90 days after trade_date
    price_checked_at   = Column(DateTime)               # last failed attempt to price price_at_trade
    created_at  = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("chamber", "name", "ticker", "trade_date", "type", name="uq_pol_trade"),
        Index("ix_pol_ticker",    "ticker"),
        Index("ix_pol_disc_date", "disc_date"),
        Index("ix_pol_name",      "name"),
    )




class TickerMetadata(Base):
    """Shared ticker→sector/company_name cache. Populated on demand from FMP /profile."""
    __tablename__ = "ticker_metadata"

    ticker        = Column(String(20), primary_key=True)
    company_name  = Column(String(500))
    sector        = Column(String(100))
    updated_at    = Column(DateTime, default=datetime.utcnow)


class EarningsSurprise(Base):
    """One row per company per fiscal quarter — never overwritten once actuals exist."""
    __tablename__ = "earnings_surprises"

    id             = Column(Integer, primary_key=True)
    ticker         = Column(String(20), nullable=False)
    fiscal_end     = Column(String(10), nullable=False)  # YYYY-MM-DD fiscal quarter end
    announced_date = Column(String(10))                   # YYYY-MM-DD actual report date
    calendar_label = Column(String(10))                   # e.g. "Q2 '26" — quarter being reported ON
    is_upcoming    = Column(Boolean, default=False)        # True until company reports

    eps_actual     = Column(Float)
    eps_est        = Column(Float)
    eps_surp       = Column(Float)   # % beat/miss

    rev_actual     = Column(Float)
    rev_est        = Column(Float)
    rev_surp       = Column(Float)   # % beat/miss

    fetched_at     = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("ticker", "fiscal_end", name="uq_earnings"),
        Index("ix_earn_ticker",     "ticker"),
        Index("ix_earn_fiscal_end", "fiscal_end"),
        Index("ix_earn_upcoming",   "is_upcoming"),
    )


class TechnicalsSnapshot(Base):
    """Daily technicals snapshot — covers Moving Averages + Market Strength tabs."""
    __tablename__ = "technicals_snapshot"

    id            = Column(Integer, primary_key=True)
    snapshot_date = Column(Date,    nullable=False)
    universe      = Column(String(50), nullable=False)
    ticker        = Column(String(20), nullable=False)

    # Simple moving averages
    sma_20  = Column(Float)
    sma_50  = Column(Float)
    sma_200 = Column(Float)

    # Exponential moving averages
    ema_9   = Column(Float)
    ema_21  = Column(Float)

    # Price position relative to MAs (%)
    price_vs_sma20  = Column(Float)
    price_vs_sma50  = Column(Float)
    price_vs_sma200 = Column(Float)

    # Momentum
    rsi_14 = Column(Float)

    # 52-week range
    high_52w          = Column(Float)
    low_52w           = Column(Float)
    pct_from_high_52w = Column(Float)   # negative = below high
    pct_from_low_52w  = Column(Float)   # positive = above low

    # Volume
    avg_vol_20d = Column(Float)
    vol_ratio   = Column(Float)   # today / 20d avg

    # Relative strength vs SPY (excess return %)
    rel_strength_1m = Column(Float)
    rel_strength_3m = Column(Float)
    rel_strength_6m = Column(Float)

    # Beta (30-day rolling vs SPY)
    beta_30d = Column(Float)

    # MA cross signal string (mirrors frontend maGetCross return value)
    cross_signal = Column(String(20))   # 'golden_cross'|'death_cross'|'above_200'|'below_200'

    # MA alignment signal (mirrors frontend maGetAlignment return value)
    alignment    = Column(String(20))   # 'bull_stack'|'bear_stack'|'bullish'|'bearish'|'mixed'

    # ADX / Directional Movement (Market Strength tab — techCalcADX)
    adx          = Column(Float)
    plus_di      = Column(Float)
    minus_di     = Column(Float)
    di_cross     = Column(String(20))   # 'bull_cross'|'bear_cross'|'bull'|'bear'

    # ATR-14 (Market Strength tab)
    atr          = Column(Float)

    # Legacy boolean columns kept for any existing rows — new rows use cross_signal instead
    golden_cross = Column(Boolean)
    death_cross  = Column(Boolean)

    created_at = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("snapshot_date", "universe", "ticker", name="uq_tech_snap"),
        Index("ix_tech_ticker",   "ticker"),
        Index("ix_tech_universe", "universe", "snapshot_date"),
    )


class WingSnapshot(Base):
    """
    Wing Scanner results — one row per equidistant OTM put/call pair with confirmed IV skew bias.
    Mirrors the frontend Wing Scanner (panel-wing) using Tradier API.
    Multiple rows per (date, universe, ticker) — one per detected pair.
    """
    __tablename__ = "wing_snapshot"

    id            = Column(Integer, primary_key=True)
    snapshot_date = Column(Date,    nullable=False)
    universe      = Column(String(50), nullable=False)
    ticker        = Column(String(20), nullable=False)

    expiry        = Column(String(10), nullable=False)   # YYYY-MM-DD
    dte           = Column(Integer)                      # days to expiry
    otm_pct       = Column(Float)                        # % OTM of put below spot
    spot          = Column(Float)                        # underlying price at scan time

    put_strike    = Column(Float,  nullable=False)
    call_strike   = Column(Float)                        # equidistant on the call side

    # IVs stored as percentages (e.g. 35.0 = 35%)
    put_iv        = Column(Float)
    call_iv       = Column(Float)
    iv_diff       = Column(Float)   # put_iv - call_iv; negative = put bias, positive = call bias

    bias          = Column(String(10))   # 'put' | 'call'

    put_volume    = Column(Integer)
    call_volume   = Column(Integer)
    put_oi        = Column(Integer)
    call_oi       = Column(Integer)
    pcr           = Column(Float)        # put_oi / call_oi

    put_mid       = Column(Float)        # option mid price
    call_mid      = Column(Float)
    expiry_rule   = Column(String(20))   # wing.EXPIRY_RULE of the scan; NULL = this calendar year's expiries (before Dec 17 2026)

    created_at    = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("snapshot_date", "universe", "ticker", "expiry", "put_strike",
                         name="uq_wing_snap"),
        Index("ix_wing_ticker",   "ticker"),
        Index("ix_wing_universe", "universe", "snapshot_date"),
        Index("ix_wing_bias",     "bias"),
    )


class WingPair(Base):
    """A put/call pair followed from the first evening it qualified until it expires (insider-scanner #139). Kept forever."""
    __tablename__ = "wing_pairs"

    id          = Column(Integer, primary_key=True)
    ticker      = Column(String(20), nullable=False)
    expiry      = Column(String(10), nullable=False)
    put_strike  = Column(Float, nullable=False)
    call_strike = Column(Float, nullable=False)
    side        = Column(String(10), nullable=False)      # bias on day 1: 'put' | 'call'
    first_date  = Column(Date, nullable=False)            # day 1 = the first evening scan in which it passed
    created_at  = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("ticker", "expiry", "put_strike", "call_strike", name="uq_wing_pair"),
        Index("ix_wing_pair_expiry", "expiry"),
    )


class WingPairDay(Base):
    """One evening of a followed pair, whether or not it still passes (wing.track_pair). IVs are decimals. Kept forever."""
    __tablename__ = "wing_pair_days"

    pair_id       = Column(Integer, primary_key=True, autoincrement=False)
    snapshot_date = Column(Date, primary_key=True)
    spot          = Column(Float)
    put_iv        = Column(Float)
    call_iv       = Column(Float)
    iv_diff       = Column(Float)
    put_volume    = Column(Integer)
    call_volume   = Column(Integer)
    put_oi        = Column(Integer)
    call_oi       = Column(Integer)
    pcr           = Column(Float)
    passes        = Column(Boolean)                       # NULL = no quote that evening (never read as dropped off)
    reason        = Column(String(120))                   # why not, comma-separated
    expiry_rule   = Column(String(20))

    __table_args__ = (Index("ix_wing_pair_day_date", "snapshot_date"),)


class WingSignalDay(Base):
    """An evening's fired options change signal on a followed pair (insider-scanner #145; wing_changes). Kept forever, so
    the test set in advance on #145 can be run against forward returns."""
    __tablename__ = "wing_signal_days"

    id            = Column(Integer, primary_key=True)
    snapshot_date = Column(Date, nullable=False)
    pair_id       = Column(Integer, nullable=False)
    ticker        = Column(String(20), nullable=False)
    win           = Column(String(10), nullable=False)     # window: day | mtd | m3 | d1
    signal        = Column(String(30), nullable=False)
    rules_version = Column(String(20), nullable=False)
    detail        = Column(Text)                           # JSON: then / now values, move, leg, earnings mark, sentence
    created_at    = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("snapshot_date", "pair_id", "win", "signal", name="uq_wing_signal_day"),
        Index("ix_wing_signal_day_date", "snapshot_date"),
    )


class WingRun(Base):
    """Size and runtime of each evening options scan (insider-scanner #138)."""
    __tablename__ = "wing_runs"

    id            = Column(Integer, primary_key=True)
    snapshot_date = Column(Date, nullable=False)
    started_at    = Column(DateTime)
    seconds       = Column(Integer)
    expiry_rule   = Column(String(20))
    stats         = Column(Text)


class ReportCalendar(Base):
    """Upcoming earnings report dates fetched from FMP earnings calendar."""
    __tablename__ = "report_calendar"

    id          = Column(Integer, primary_key=True)
    ticker      = Column(String(20), nullable=False)
    report_date = Column(String(10), nullable=False)  # YYYY-MM-DD
    fetched_at  = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("ticker", "report_date", name="uq_cal"),
        Index("ix_cal_report_date", "report_date"),
        Index("ix_cal_ticker",      "ticker"),
    )



class IVHistory(Base):
    """
    Daily at-the-money implied volatility per ticker (one row per ticker per day),
    written by the nightly wing scan for EVERY ticker whose chain loads, whether or
    not a skew signal fired. atm_iv_30d is a constant-maturity 30-day ATM IV,
    interpolated in total variance between the expiries bracketing 30 DTE.
    Builds the history needed for IV rank / IV percentile. IVs stored as % (35.0 = 35%).
    """
    __tablename__ = "iv_history"

    id            = Column(Integer, primary_key=True)
    snapshot_date = Column(Date,       nullable=False)
    ticker        = Column(String(20), nullable=False)
    spot          = Column(Float)
    atm_iv_30d    = Column(Float)        # constant-maturity 30-day ATM IV (%)
    near_expiry   = Column(String(10))   # expiry at/below 30 DTE used for interpolation
    near_dte      = Column(Integer)
    near_iv       = Column(Float)        # ATM IV (%) of near expiry
    far_expiry    = Column(String(10))   # expiry at/above 30 DTE
    far_dte       = Column(Integer)
    far_iv        = Column(Float)
    method        = Column(String(12))   # 'interp' | 'exact' | 'near_only' | 'far_only'
    created_at    = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("snapshot_date", "ticker", name="uq_iv_hist"),
        Index("ix_iv_hist_ticker", "ticker", "snapshot_date"),
    )

# ── Public API ────────────────────────────────────────────────────────────────

def init_db():
    """Create tables if they don't exist and apply lightweight column migrations."""
    Base.metadata.create_all(_engine)
    # ── Column migrations (idempotent ALTER TABLE) ─────────────────────────
    # Add sector to political_trades if not present (new column, July 2025).
    _migrations = [
        "ALTER TABLE political_trades ADD COLUMN IF NOT EXISTS sector VARCHAR(100)",
        "ALTER TABLE political_trades ADD COLUMN IF NOT EXISTS price_at_trade FLOAT",
        "ALTER TABLE political_trades ADD COLUMN IF NOT EXISTS price_last FLOAT",
        "ALTER TABLE political_trades ADD COLUMN IF NOT EXISTS price_last_updated TIMESTAMP",
        "ALTER TABLE political_trades ADD COLUMN IF NOT EXISTS price_30d FLOAT",
        "ALTER TABLE political_trades ADD COLUMN IF NOT EXISTS price_60d FLOAT",
        "ALTER TABLE political_trades ADD COLUMN IF NOT EXISTS price_checked_at TIMESTAMP",
        # fundamentals_snapshot columns added Sep 2026
        "ALTER TABLE fundamentals_snapshot ADD COLUMN IF NOT EXISTS avg_pt FLOAT",
        "ALTER TABLE fundamentals_snapshot ADD COLUMN IF NOT EXISTS pt_pct FLOAT",
        "ALTER TABLE fundamentals_snapshot ADD COLUMN IF NOT EXISTS op_delta FLOAT",
        "ALTER TABLE fundamentals_snapshot ADD COLUMN IF NOT EXISTS gm_delta FLOAT",
        "ALTER TABLE fundamentals_snapshot ADD COLUMN IF NOT EXISTS ttm_eps FLOAT",
        "ALTER TABLE fundamentals_snapshot ADD COLUMN IF NOT EXISTS ntm_eps FLOAT",
        "ALTER TABLE fundamentals_snapshot ADD COLUMN IF NOT EXISTS eps_growth_rate FLOAT",
        # Widen uq_pol_trade to include amount (Sep 2026) — drop old, add new (idempotent via IF NOT EXISTS)
        "ALTER TABLE political_trades DROP CONSTRAINT IF EXISTS uq_pol_trade",
        "ALTER TABLE political_trades ADD CONSTRAINT uq_pol_trade UNIQUE (chamber, name, ticker, trade_date, type, amount)",
        # technicals_snapshot columns added Sep 2026
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS golden_cross BOOLEAN",
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS death_cross  BOOLEAN",
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS rel_strength_6m FLOAT",
        # technicals_snapshot: MA cross + Market Strength columns (mirrors frontend maScanTicker / techScanTicker)
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS cross_signal VARCHAR(20)",
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS alignment    VARCHAR(20)",
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS adx          FLOAT",
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS plus_di      FLOAT",
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS minus_di     FLOAT",
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS di_cross     VARCHAR(20)",
        "ALTER TABLE technicals_snapshot ADD COLUMN IF NOT EXISTS atr          FLOAT",
        # earnings_surprises: calendar_label derived from announcement date (Sep 2026)
        "ALTER TABLE earnings_surprises ADD COLUMN IF NOT EXISTS calendar_label VARCHAR(10)",
    ]
    for sql in _migrations:
        try:
            with _engine.connect() as conn:
                conn.execute(text(sql))
                conn.commit()
        except Exception as exc:
            if "duplicate" not in str(exc).lower() and "already exists" not in str(exc).lower():
                logger.warning("Migration failed (%s): %s", sql[:60], exc)
    _add_missing_model_columns()
    _run_once_migrations()
    logger.info("DB ready: %s", _DATABASE_URL.split("@")[-1])  # hide credentials


def _add_missing_model_columns():
    """create_all() never alters an existing table, so a column a model declares can be missing from the live
    table (Nov 2026: fundamentals_snapshot.debt_to_equity was, which made every nightly snapshot save and
    every read fail). Add any declared column the table lacks — nullable, no default, idempotent."""
    from sqlalchemy import inspect
    try:
        insp = inspect(_engine)
        tables = set(insp.get_table_names())
        for table in Base.metadata.sorted_tables:
            if table.name not in tables:
                continue
            have = {c["name"] for c in insp.get_columns(table.name)}
            for col in table.columns:
                if col.name in have or col.primary_key:
                    continue
                ddl = f'ALTER TABLE {table.name} ADD COLUMN {col.name} {col.type.compile(dialect=_engine.dialect)}'
                try:
                    with _engine.begin() as conn:
                        conn.execute(text(ddl))
                    logger.warning("Schema sync: added missing column %s.%s", table.name, col.name)
                except Exception as exc:
                    logger.error("Schema sync failed (%s): %s", ddl, exc)
    except Exception as exc:
        logger.error("Schema sync check failed: %s", exc)


# One-off data migrations: each runs exactly once per database (recorded in app_migrations).
_ONCE_MIGRATIONS = [
    # Nov 2026: wing_snapshot rows written before the options-skew scan was re-ported from the tab had the
    # IV-difference sign reversed (kept only pairs where IV skew contradicted open interest). Not repairable
    # (the correct pairs were never saved), so they are deleted. iv_history is unaffected and kept.
    ("2026-11-13_purge_wing_snapshot_reversed_sign", "DELETE FROM wing_snapshot"),
]


def _run_once_migrations():
    try:
        with _engine.begin() as conn:
            conn.execute(text("CREATE TABLE IF NOT EXISTS app_migrations (name VARCHAR(120) PRIMARY KEY, applied_at TIMESTAMP, detail TEXT)"))
        for name, sql in _ONCE_MIGRATIONS:
            with _engine.begin() as conn:
                if conn.execute(text("SELECT 1 FROM app_migrations WHERE name = :n"), {"n": name}).first():
                    continue
                res = conn.execute(text(sql))
                conn.execute(text("INSERT INTO app_migrations (name, applied_at, detail) VALUES (:n, :t, :d)"),
                             {"n": name, "t": datetime.utcnow(), "d": f"rows affected: {res.rowcount}"})
                logger.info("One-off migration %s applied (%s rows)", name, res.rowcount)
    except Exception as exc:
        logger.error("One-off migrations failed: %s", exc)


# ── Fundamentals snapshot functions ──────────────────────────────────────────

def ny_today() -> date:
    """Trade date in New York. Render runs on UTC, so date.today() rolls over at 19:00/20:00 ET: an EOD finishing
    (or kicked) after that was stored under tomorrow's date and the watchdog saw 'nothing saved today' (#29)."""
    from zoneinfo import ZoneInfo
    return datetime.now(ZoneInfo("America/New_York")).date()


def save_snapshot(universe: str, results: list):
    """
    Upsert a list of ticker dicts for today's date.
    If a record already exists for (today, universe, ticker) it is updated.
    """
    if not results:
        return
    today = ny_today()
    session = _Session()
    inserted = updated = 0
    try:
        for row in results:
            ticker = row.get("ticker", "").upper()
            if not ticker:
                continue

            existing = session.query(FundamentalsSnapshot).filter_by(
                snapshot_date=today,
                universe=universe,
                ticker=ticker,
            ).first()

            fields = {
                "price":          row.get("price"),
                "chg_pct":        row.get("chg_pct"),
                "mkt_cap":        row.get("mkt_cap"),
                "avg_pt":         row.get("avg_pt"),
                "pt_pct":         row.get("pt_pct"),
                "pe":             row.get("pe"),
                "fwd_pe":         row.get("fwd_pe"),
                "peg":            row.get("peg"),
                "ps":             row.get("ps"),
                "debt_to_equity": row.get("debt_to_equity"),
                "rev_growth":     row.get("rev_growth"),
                "gross_margin":   row.get("gross_margin"),
                "op_margin":      row.get("op_margin"),
                "op_delta":       row.get("op_delta"),
                "gm_delta":       row.get("gm_delta"),
                "ttm_eps":        row.get("ttm_eps"),
                "ntm_eps":        row.get("ntm_eps"),
                "eps_growth_rate": row.get("eps_growth_rate"),
            }

            if existing:
                for k, v in fields.items():
                    setattr(existing, k, v)
                updated += 1
            else:
                session.add(FundamentalsSnapshot(
                    snapshot_date=today,
                    universe=universe,
                    ticker=ticker,
                    **fields,
                ))
                inserted += 1

        session.commit()
        logger.info("DB snapshot saved — %s %s: %d inserted, %d updated",
                    today, universe, inserted, updated)
    except Exception as exc:
        session.rollback()
        logger.error("DB save_snapshot error: %s", exc)
    finally:
        session.close()


def get_ticker_history(ticker: str, universe: str | None = None, days: int = 90) -> list:
    """Return daily snapshots for a single ticker, newest-first limited to `days`."""
    session = _Session()
    try:
        q = session.query(FundamentalsSnapshot).filter(
            FundamentalsSnapshot.ticker == ticker.upper()
        )
        if universe:
            q = q.filter(FundamentalsSnapshot.universe == universe)
        rows = q.order_by(FundamentalsSnapshot.snapshot_date.desc()).limit(days).all()
        return [_row_to_dict(r) for r in reversed(rows)]
    finally:
        session.close()


def get_universe_history(universe: str, days: int = 90) -> list:
    """Return daily aggregate (average) metrics for a universe over `days` trading days."""
    session = _Session()
    try:
        rows = (
            session.query(FundamentalsSnapshot)
            .filter(FundamentalsSnapshot.universe == universe)
            .order_by(FundamentalsSnapshot.snapshot_date.asc())
            .all()
        )
        by_date = defaultdict(list)
        for r in rows:
            by_date[r.snapshot_date].append(r)

        metric_fields = ["pe", "fwd_pe", "peg", "ps",
                         "rev_growth", "gross_margin", "op_margin"]

        result = []
        for dt in sorted(by_date.keys())[-days:]:
            day = by_date[dt]
            entry = {"date": dt.isoformat(), "ticker_count": len(day)}
            for f in metric_fields:
                vals = [getattr(r, f) for r in day if getattr(r, f) is not None]
                entry[f"avg_{f}"] = round(sum(vals) / len(vals), 4) if vals else None
            result.append(entry)

        return result
    finally:
        session.close()


def get_ticker_list(universe: str | None = None) -> list:
    """Return distinct tickers that have history (optionally filtered by universe)."""
    session = _Session()
    try:
        q = session.query(FundamentalsSnapshot.ticker).distinct()
        if universe:
            q = q.filter(FundamentalsSnapshot.universe == universe)
        return sorted(r[0] for r in q.all())
    finally:
        session.close()



def has_snapshot_for(day) -> bool:
    """True if any fundamentals snapshot row exists for that date."""
    session = _Session()
    try:
        return session.query(FundamentalsSnapshot.id).filter(FundamentalsSnapshot.snapshot_date == day).first() is not None
    finally:
        session.close()


def snapshot_counts_for(day) -> dict:
    """{universe: rows saved} for that date — used by /api/eod-status."""
    from sqlalchemy import func
    session = _Session()
    try:
        rows = (session.query(FundamentalsSnapshot.universe, func.count(FundamentalsSnapshot.id))
                .filter(FundamentalsSnapshot.snapshot_date == day)
                .group_by(FundamentalsSnapshot.universe).all())
        return {u: n for u, n in rows}
    finally:
        session.close()


def get_fundamentals_snapshot(universe: str) -> list:
    """Return the latest snapshot for all tickers in a given universe."""
    session = _Session()
    try:
        from sqlalchemy import text
        rows = session.execute(text("""
            SELECT DISTINCT ON (ticker) *
            FROM fundamentals_snapshot
            WHERE universe = :u
            ORDER BY ticker, snapshot_date DESC
        """), {"u": universe}).fetchall()
        return [_row_to_dict(r) for r in rows]
    except Exception as e:
        print(f"[db] get_fundamentals_snapshot error: {e}")
        return []
    finally:
        session.close()


# ── Technicals snapshot functions ────────────────────────────────────────────

def save_technicals_snapshot(universe: str, results: list):
    """Upsert technicals rows for today. One row per (date, universe, ticker)."""
    if not results:
        return
    today = ny_today()
    session = _Session()
    inserted = updated = 0
    try:
        for row in results:
            ticker = (row.get("ticker") or "").upper()
            if not ticker:
                continue
            existing = session.query(TechnicalsSnapshot).filter_by(
                snapshot_date=today, universe=universe, ticker=ticker,
            ).first()
            fields = {k: row.get(k) for k in (
                "sma_20", "sma_50", "sma_200", "ema_9", "ema_21",
                "price_vs_sma20", "price_vs_sma50", "price_vs_sma200",
                "rsi_14", "high_52w", "low_52w",
                "pct_from_high_52w", "pct_from_low_52w",
                "avg_vol_20d", "vol_ratio",
                "rel_strength_1m", "rel_strength_3m", "rel_strength_6m",
                "beta_30d", "golden_cross", "death_cross",
                # MA cross + Market Strength (mirrors frontend maScanTicker / techScanTicker)
                "cross_signal", "alignment",
                "adx", "plus_di", "minus_di", "di_cross", "atr",
            )}
            if existing:
                for k, v in fields.items():
                    setattr(existing, k, v)
                updated += 1
            else:
                session.add(TechnicalsSnapshot(
                    snapshot_date=today, universe=universe, ticker=ticker, **fields,
                ))
                inserted += 1
        session.commit()
        logger.info("Technicals snapshot saved — %s %s: %d inserted, %d updated",
                    today, universe, inserted, updated)
    except Exception as exc:
        session.rollback()
        logger.error("save_technicals_snapshot error: %s", exc)
    finally:
        session.close()


def get_technicals_snapshot(universe: str) -> list:
    """Return the latest technicals row for each ticker in a universe."""
    session = _Session()
    try:
        rows = session.execute(text("""
            SELECT DISTINCT ON (ticker) *
            FROM technicals_snapshot
            WHERE universe = :u
            ORDER BY ticker, snapshot_date DESC
        """), {"u": universe}).fetchall()
        return [dict(r._mapping) for r in rows]
    except Exception as e:
        logger.error("get_technicals_snapshot error: %s", e)
        return []
    finally:
        session.close()


# ── Wing snapshot functions (Options Skew tab) ────────────────────────────────

_WING_COLS = ("dte", "otm_pct", "spot", "call_strike", "put_iv", "call_iv", "iv_diff", "bias", "put_volume", "call_volume",
              "put_oi", "call_oi", "pcr", "put_mid", "call_mid")


def save_wing_snapshot(universe: str, pairs: list, snap_date: date = None, expiry_rule: str = None):
    """
    Replace the universe's wing pairs for the trade date (NY date of the nightly run, passed in so a job
    that runs past midnight UTC still files under the right day). One row per qualifying pair (the last one wins).
    """
    if not pairs:
        return
    today = snap_date or date.today()
    rows = {}
    for row in pairs:
        ticker, expiry, put_strike = (row.get("ticker") or "").upper(), row.get("expiry", ""), row.get("put_strike")
        if ticker and expiry and put_strike is not None:
            rows[(ticker, expiry, put_strike)] = row
    session = _Session()
    try:
        session.query(WingSnapshot).filter_by(snapshot_date=today, universe=universe).delete()
        session.add_all(WingSnapshot(snapshot_date=today, universe=universe, ticker=t, expiry=e, put_strike=ps,
                                     expiry_rule=expiry_rule, **{k: row.get(k) for k in _WING_COLS})
                        for (t, e, ps), row in rows.items())
        session.commit()
        logger.info("Wing snapshot saved — %s %s: %d pairs", today, universe, len(rows))
    except Exception as exc:
        session.rollback()
        logger.error("save_wing_snapshot error: %s", exc)
    finally:
        session.close()


# ── Followed options pairs (insider-scanner #139) ─────────────────────────────

_PAIR_DAY_COLS = ("spot", "put_iv", "call_iv", "iv_diff", "put_volume", "call_volume", "put_oi", "call_oi", "pcr", "passes", "reason")


def _register_wing_pairs(conn, day: date, alive: date = None) -> int:
    """Start following every pair saved in wing_snapshot that evening, and store that evening's values for the new ones.
    In SQL (nothing loaded); a pair saved under several universes counts once. alive: only pairs expiring after this date
    (default: that evening). Returns the number of new pairs."""
    have = "FROM wing_snapshot w WHERE w.snapshot_date = :d AND w.expiry > :ds AND w.call_strike IS NOT NULL AND w.bias IN ('put','call')"
    p = {"d": day, "ds": (alive or day).isoformat(), "now": datetime.utcnow()}
    n0 = conn.execute(text("SELECT COUNT(*) FROM wing_pairs")).scalar() or 0
    conn.execute(text("INSERT INTO wing_pairs (ticker, expiry, put_strike, call_strike, side, first_date, created_at) "
                      f"SELECT w.ticker, w.expiry, w.put_strike, w.call_strike, w.bias, w.snapshot_date, :now {have} ORDER BY w.id "
                      "ON CONFLICT (ticker, expiry, put_strike, call_strike) DO NOTHING").bindparams(
                          bindparam("d", type_=Date), bindparam("now", type_=DateTime)), p)
    conn.execute(text("""
        INSERT INTO wing_pair_days (pair_id, snapshot_date, spot, put_iv, call_iv, iv_diff, put_volume, call_volume, put_oi, call_oi,
                                    pcr, passes, reason, expiry_rule)
        SELECT p.id, w.snapshot_date, w.spot, w.put_iv, w.call_iv, w.iv_diff, w.put_volume, w.call_volume, w.put_oi, w.call_oi,
               w.pcr, w.bias = p.side, CASE WHEN w.bias = p.side THEN NULL ELSE 'flipped' END, w.expiry_rule
        FROM wing_snapshot w JOIN wing_pairs p ON p.ticker = w.ticker AND p.expiry = w.expiry AND p.put_strike = w.put_strike
             AND p.call_strike = w.call_strike
        WHERE w.snapshot_date = :d AND w.expiry > :ds AND w.bias IN ('put','call')
        ON CONFLICT (pair_id, snapshot_date) DO NOTHING""").bindparams(bindparam("d", type_=Date)), {"d": day, "ds": p["ds"]})
    return (conn.execute(text("SELECT COUNT(*) FROM wing_pairs")).scalar() or 0) - n0


def seed_wing_pairs(today: date) -> int:
    """First run only (no pair followed yet): start from the evenings already in wing_snapshot, oldest first, so day 1 is
    a pair's first saved evening. Only pairs not expired by `today`. Evenings a pair didn't pass were never saved: gaps."""
    with _engine.begin() as conn:
        if conn.execute(text("SELECT 1 FROM wing_pairs LIMIT 1")).first():
            return 0
        days = [r[0] for r in conn.execute(text("SELECT DISTINCT snapshot_date FROM wing_snapshot WHERE snapshot_date < :d AND "
                                                "expiry > :ds ORDER BY snapshot_date").bindparams(bindparam("d", type_=Date)),
                                           {"d": today, "ds": today.isoformat()})]
        n = 0
        for d in days:
            d = d if isinstance(d, date) else date.fromisoformat(str(d)[:10])
            # not evenings: scans filed under a weekend date (before Nov 23 2026) and Thanksgiving's repeat of Nov 25
            if d.weekday() < 5 and d != date(2026, 11, 26):
                n += _register_wing_pairs(conn, d, today)
        logger.info("seed_wing_pairs: %d pairs from %d saved evenings", n, len(days))
        return n


def open_wing_pairs(today: date) -> list:
    """Followed pairs that haven't expired by that evening."""
    with _engine.connect() as conn:
        return [dict(r._mapping) for r in conn.execute(text(
            "SELECT id, ticker, expiry, put_strike, call_strike, side, first_date FROM wing_pairs WHERE expiry > :ds"),
            {"ds": today.isoformat()})]


def save_wing_pair_days(day: date, followed: list, values: dict, expiry_rule: str) -> dict:
    """
    Store the evening: each followed pair's values ({pair id: wing.track_pair dict}; no value = its chain didn't load =
    missing_quote), then start following tonight's new pairs. Re-running an evening updates it, except that a missing
    quote never replaces stored values and a pair's own day 1 keeps the scan it qualified in.
    """
    rows, missing = [], 0
    for t in followed:
        v = values.get(t["id"]) or {"passes": None, "reason": "missing_quote"}
        if v["passes"] is None:
            missing += 1
        if str(t["first_date"])[:10] == day.isoformat() and not v["passes"]:
            continue
        rows.append({"pair_id": t["id"], "snapshot_date": day, "expiry_rule": expiry_rule, **{k: v.get(k) for k in _PAIR_DAY_COLS}})
    cols = ("pair_id", "snapshot_date") + _PAIR_DAY_COLS + ("expiry_rule",)
    sql = text(f"INSERT INTO wing_pair_days ({', '.join(cols)}) VALUES ({', '.join(':' + c for c in cols)}) "
               "ON CONFLICT (pair_id, snapshot_date) DO UPDATE SET "
               + ", ".join(f"{c} = excluded.{c}" for c in _PAIR_DAY_COLS + ("expiry_rule",))
               + " WHERE excluded.passes IS NOT NULL").bindparams(bindparam("snapshot_date", type_=Date), bindparam("passes", type_=Boolean))
    with _engine.begin() as conn:
        if rows:
            conn.execute(sql, rows)
        new = _register_wing_pairs(conn, day)
    return {"followed": len(followed), "followed_passing": sum(1 for v in values.values() if v.get("passes")),
            "followed_missing": missing, "followed_new": new}


def _months_back(d: date, n: int) -> date:
    """Same day n months earlier (clamped to the month's last day: May 31 - 3 months = Feb 28)."""
    y, m = divmod(d.year * 12 + d.month - 1 - n, 12)
    m += 1
    nxt = date(y + (m == 12), m % 12 + 1, 1)
    return date(y, m, min(d.day, (nxt - timedelta(days=1)).day))


def _tri(v):
    """True / False / None from a stored boolean (SQLite gives 1 / 0 through a text query)."""
    return None if v is None else bool(v)


SESSION_DAYS = 200        # look-back for evenings: baselines need ≤ ~3 months; pairs expire within 183 days
STREAK_MAX = 140          # evenings a streak is counted back (≈ 6.5 months)


def _d(v):
    return v if isinstance(v, date) and not isinstance(v, datetime) else date.fromisoformat(str(v)[:10])


def _wing_sessions(conn, as_of: date) -> list:
    """Evenings with followed-pair rows ≤ as_of (last SESSION_DAYS), oldest first: one index lookup each (a loose index
    scan; the table is kept forever). The EOD stores none on a market holiday, so a holiday's repeated scan never counts."""
    return sorted({_d(r[0]) for r in conn.execute(text(
        "WITH RECURSIVE t(d) AS (SELECT MAX(snapshot_date) FROM wing_pair_days WHERE snapshot_date <= :a "
        "UNION ALL SELECT (SELECT MAX(w.snapshot_date) FROM wing_pair_days w WHERE w.snapshot_date < t.d AND w.snapshot_date > :lo) "
        "FROM t WHERE t.d IS NOT NULL) SELECT d FROM t WHERE d IS NOT NULL").bindparams(
            bindparam("a", type_=Date), bindparam("lo", type_=Date)), {"a": as_of, "lo": as_of - timedelta(days=SESSION_DAYS)})})


_CHANGE_COLS = ("spot", "put_iv", "call_iv", "iv_diff", "put_volume", "call_volume", "put_oi", "call_oi", "pcr", "passes",
                "reason", "expiry_rule")


def _live_key(ticker, expiry, put_strike, call_strike):
    return (str(ticker or "").upper(), str(expiry or "")[:10], round(float(put_strike or 0), 4), round(float(call_strike or 0), 4))


def wing_change_inputs(as_of: date, live: list = None) -> dict:
    """
    live (insider-scanner #145 slice 2): rows of a finished live scan (wing.scan_chain rows), compared as a provisional
    evening `as_of` (the NY date, after the newest stored evening): a followed pair the live scan returned again by its
    exact strikes gets those values as `now` (passes = the scan kept it on its day-1 side); the day window's baseline = the
    newest stored evening, mtd / m3 counted back from as_of. A pair the live scan didn't return gets no `now` (not judged:
    a live scan keeps only passing pairs, so absence isn't a fade). Nothing is stored.

    What wing_changes.compute needs for the evening `as_of` (insider-scanner #145), DB reads only: the evening = the newest
    followed evening ≤ as_of; baselines day (the evening before), mtd (≤ previous month's last day), m3 (≤ same date 3 months
    back) and d1 (the pair's day 1). Per pair alive that evening: its row on the evening and on each baseline (every
    stored column incl. expiry_rule), evenings stored so far. Plus report dates (earnings_surprises + report_calendar)
    of those tickers from the earliest baseline on, and the first evening on each expiry rule.
    """
    with _engine.connect() as conn:
        sess = _wing_sessions(conn, as_of)
        if not sess:
            return {"evening": None, "pairs": [], "sessions": {}, "reports": {}, "rule_since": {}}
        ev = sess[-1]                                  # newest stored evening: the pairs alive on it
        before = lambda lim: max((s for s in sess if s <= lim), default=None)
        if live is not None:
            if as_of <= ev:
                return {"evening": None, "pairs": [], "sessions": {}, "reports": {}, "rule_since": {}, "live_note": "evening stored"}
            cur = as_of                                # the live scan's day: every stored evening is before it
            sessions = {"day": ev, "mtd": before(cur.replace(day=1) - timedelta(days=1)), "m3": before(_months_back(cur, 3))}
        else:
            cur = ev
            sessions = {"day": max((s for s in sess if s < ev), default=None), "mtd": before(ev.replace(day=1) - timedelta(days=1)),
                        "m3": before(_months_back(ev, 3))}
        pairs = {r.id: {**dict(r._mapping), "first_date": _d(r.first_date)} for r in conn.execute(text(
            "SELECT p.id, p.ticker, p.expiry, p.put_strike, p.call_strike, p.side, p.first_date FROM wing_pairs p "
            "WHERE p.expiry > :ds AND p.first_date <= :e AND EXISTS (SELECT 1 FROM wing_pair_days d WHERE d.pair_id = p.id "
            "AND d.snapshot_date = :e)").bindparams(bindparam("e", type_=Date)), {"ds": cur.isoformat(), "e": ev})}
        want = sorted({d for d in [ev, *sessions.values()] if d})
        got = defaultdict(dict)
        for r in conn.execute(text(
                "SELECT d.pair_id, d.snapshot_date, " + ", ".join("d." + c for c in _CHANGE_COLS) + " "
                "FROM wing_pair_days d JOIN wing_pairs p ON p.id = d.pair_id "
                "WHERE p.expiry > :ds AND p.first_date <= :e AND (d.snapshot_date IN :want OR d.snapshot_date = p.first_date)"
        ).bindparams(bindparam("e", type_=Date), bindparam("want", expanding=True, type_=Date)),
                {"ds": ev.isoformat(), "e": ev, "want": want}):
            if r.pair_id in pairs:
                got[r.pair_id][_d(r.snapshot_date)] = {c: (_tri(getattr(r, c)) if c == "passes" else getattr(r, c)) for c in _CHANGE_COLS}
        counts = {r[0]: r[1] for r in conn.execute(text(
            "SELECT d.pair_id, COUNT(*) FROM wing_pair_days d JOIN wing_pairs p ON p.id = d.pair_id "
            "WHERE p.expiry > :ds AND p.first_date <= :e AND d.snapshot_date <= :e GROUP BY d.pair_id").bindparams(
                bindparam("e", type_=Date)), {"ds": ev.isoformat(), "e": ev})}
        lv = {}
        if live is not None:
            import wing as _W
            for r in live:
                try:
                    k = _live_key(r.get("ticker"), r.get("expiry"), r.get("put_strike"), r.get("call_strike"))
                except (TypeError, ValueError, AttributeError):
                    continue
                lv[k] = r
        out_pairs = []
        for pid, p in pairs.items():
            have = got.get(pid, {})
            base = {w: ({**have[d], "date": d.isoformat()} if d and d >= p["first_date"] and d in have else None)
                    for w, d in sessions.items()}
            fd = p["first_date"]
            base["d1"] = {**have[fd], "date": fd.isoformat()} if fd in have and fd < cur else None
            now = have.get(ev)
            if live is not None:
                m = lv.get(_live_key(p["ticker"], p["expiry"], p["put_strike"], p["call_strike"]))
                now = None
                if m:                                  # judged at the evening's default rules, whatever the live scan's minimums
                    now = {**{c: m.get(c) for c in _CHANGE_COLS if c not in ("passes", "reason", "expiry_rule")},
                           "expiry_rule": m.get("expiry_rule") or _W.EXPIRY_RULE}
                    why = []
                    try:
                        dflt = _W.DEFAULTS
                        if min(float(now.get("put_volume") or 0), float(now.get("call_volume") or 0)) < dflt["min_vol"]:
                            why.append("thin_volume")
                        if min(float(now.get("put_oi") or 0), float(now.get("call_oi") or 0)) < dflt["min_oi"]:
                            why.append("thin_oi")
                        if abs(float(now.get("iv_diff") or 0)) < dflt["min_iv_diff"] / 100:
                            why.append("skew_faded")
                    except (TypeError, ValueError):
                        why.append("missing_quote")
                    if m.get("bias") != p.get("side"):
                        why.append("flipped")
                    now.update(passes=None if "missing_quote" in why else not why, reason=",".join(why) or None)
            out_pairs.append({**p, "first_date": fd.isoformat(), "expiry": str(p["expiry"])[:10], "now": now,
                              "base": base, "evenings": counts.get(pid, 0) + (1 if live is not None and now else 0)})
        lo = min([d for d in sessions.values() if d] + [_d(p["first_date"]) for p in out_pairs] + [cur])
        tks = sorted({p["ticker"] for p in out_pairs})
        reports = defaultdict(set)
        if tks:
            for q in ("SELECT ticker, announced_date FROM earnings_surprises WHERE ticker IN :t AND announced_date > :lo "
                      "AND announced_date <= :hi",
                      "SELECT ticker, report_date FROM report_calendar WHERE ticker IN :t AND report_date > :lo AND report_date <= :hi"):
                for r in conn.execute(text(q).bindparams(bindparam("t", expanding=True)),
                                      {"t": tks, "lo": lo.isoformat(), "hi": cur.isoformat()}):
                    if r[1]:
                        reports[r[0]].add(str(r[1])[:10])
        rule_since = {str(r[0]): _d(r[1]).isoformat() for r in conn.execute(text(
            "SELECT expiry_rule, MIN(snapshot_date) FROM wing_pair_days WHERE expiry_rule IS NOT NULL GROUP BY expiry_rule"))}
        return {"evening": cur.isoformat(), "pairs": out_pairs, "reports": {k: sorted(v) for k, v in reports.items()},
                "sessions": {k: v.isoformat() if v else None for k, v in sessions.items()}, "rule_since": rule_since}


def save_wing_signals(day: date, signals: list, rules_version: str) -> int:
    """Store an evening's fired change signals (insider-scanner #145). Kept forever: a re-run of the same evening keeps the
    first run's rows and adds only signals it didn't have (like rate_sensitivity). detail = the values, without the
    display text (label, sentence), which the code rebuilds. Returns the rows offered."""
    if not signals:
        return 0
    rows = [{"snapshot_date": day, "pair_id": g["pair_id"], "ticker": g["ticker"], "win": g["window"], "signal": g["signal"],
             "rules_version": rules_version,
             "detail": json.dumps({k: v for k, v in g.items() if k not in ("label", "sentence")}, default=str, separators=(",", ":")), "created_at": datetime.utcnow()} for g in signals]
    sql = text("INSERT INTO wing_signal_days (snapshot_date, pair_id, ticker, win, signal, rules_version, detail, created_at) "
               "VALUES (:snapshot_date, :pair_id, :ticker, :win, :signal, :rules_version, :detail, :created_at) "
               "ON CONFLICT (snapshot_date, pair_id, win, signal) DO NOTHING").bindparams(bindparam("snapshot_date", type_=Date), bindparam("created_at", type_=DateTime))
    with _engine.begin() as conn:
        conn.execute(sql, rows)
    return len(rows)


def wing_tracked(as_of: date, ticker: str = None, stored: bool = False) -> dict:
    """
    Followed pairs as of an evening (insider-scanner #139 section 2), for the Options Skew tab. DB reads only.
    as_of = the date of what the tab shows: last evening's date for the stored view, the NY date for a live scan.
    Sessions (= evenings with followed-pair rows, ≤ as_of):
      latest  newest evening ≤ as_of            (the stored row behind a stored view; "last evening" for a live one)
      prev    newest evening <  as_of            (baseline of the day change)
      mtd     newest evening ≤ the previous month's last day
      m3      newest evening ≤ the same date 3 months earlier
    Per pair alive that evening (expiry > as_of, first_date ≤ as_of): day 1 values, the latest row (passes / reason) and the
    IV diff at each baseline. A baseline before the pair's day 1, or an evening with no row for it, is null (never 0).
    streaks: per ticker and side, consecutive evenings up to `latest` with ≥ 1 qualifying pair on that side, from the
    evening scans in wing_snapshot (expired pairs count too).
    ticker: also each of that ticker's pairs' every stored evening (`days`), to check the figures by hand.
    stored: as_of is a stored evening scan's date; on a market holiday (no followed rows that day) the view is measured
    from the last evening instead (`as_of` in the answer says which).
    """
    def d_(v):
        return v if isinstance(v, date) and not isinstance(v, datetime) else date.fromisoformat(str(v)[:10])
    keep = ("spot", "put_iv", "call_iv", "iv_diff", "put_volume", "call_volume", "put_oi", "call_oi", "pcr")
    with _engine.connect() as conn:
        # evenings with followed-pair rows, newest first, one index lookup each (a loose index scan: the table is kept forever).
        # The EOD stores none on a market holiday, so a holiday's repeated scan is never an evening here.
        sess = _wing_sessions(conn, as_of)
        latest = sess[-1] if sess else None
        if stored and latest and latest < as_of:
            as_of = latest      # a stored view dated a holiday: its rows repeat the last evening, so measure from that evening
        before = lambda lim: max((s for s in sess if s <= lim), default=None)
        prev = max((s for s in sess if s < as_of), default=None)
        mtd = before(as_of.replace(day=1) - timedelta(days=1))
        m3 = before(_months_back(as_of, 3))
        out = {"as_of": as_of.isoformat(), "sessions": {k: v.isoformat() if v else None for k, v in
                                                        (("latest", latest), ("prev", prev), ("mtd", mtd), ("m3", m3))},
               "pairs": [], "streaks": {}}
        if not latest:
            return out
        pairs = {r.id: dict(r._mapping) for r in conn.execute(text(
            "SELECT id, ticker, expiry, put_strike, call_strike, side, first_date FROM wing_pairs "
            "WHERE expiry > :ds AND first_date <= :a").bindparams(bindparam("a", type_=Date)),
            {"ds": as_of.isoformat(), "a": as_of})}
        want = sorted({d for d in (latest, prev, mtd, m3) if d})
        rows = conn.execute(text(
            "SELECT d.pair_id, d.snapshot_date, d.passes, d.reason, " + ", ".join("d." + k for k in keep) + " "
            "FROM wing_pair_days d JOIN wing_pairs p ON p.id = d.pair_id "
            "WHERE p.expiry > :ds AND p.first_date <= :a AND (d.snapshot_date IN :want OR d.snapshot_date = p.first_date)"
        ).bindparams(bindparam("a", type_=Date), bindparam("want", expanding=True, type_=Date)),
            {"ds": as_of.isoformat(), "a": as_of, "want": want})
        got = defaultdict(dict)
        for r in rows:
            got[r.pair_id][d_(r.snapshot_date)] = r
        for pid, p in pairs.items():
            fd = d_(p["first_date"])
            have = got.get(pid, {})
            vals = lambda r: {k: getattr(r, k) for k in keep} if r is not None else None
            base = {}
            for k, d in (("prev", prev), ("mtd", mtd), ("m3", m3)):
                r = have.get(d) if d and d >= fd else None
                base[k] = r.iv_diff if r is not None else None
            last = have.get(latest)
            out["pairs"].append({
                "id": pid, "ticker": p["ticker"], "expiry": str(p["expiry"])[:10], "put_strike": p["put_strike"],
                "call_strike": p["call_strike"], "side": p["side"], "first_date": fd.isoformat(),
                "day1": vals(have.get(fd)), "base": base,
                "last": None if last is None else {**vals(last), "date": latest.isoformat(), "passes": _tri(last.passes),
                                                   "reason": last.reason}})
        # streaks: walk back over the evenings, keeping (ticker, side) pairs lit on every one; stops at the first break.
        # Lit = a qualifying pair in that evening's scan (wing_snapshot, expired pairs included). One small read per evening.
        lit_on = lambda d: {(r.ticker, r.bias) for r in conn.execute(text(
            "SELECT DISTINCT ticker, bias FROM wing_snapshot WHERE snapshot_date = :d AND bias IN ('put','call')").bindparams(
                bindparam("d", type_=Date)), {"d": d})}
        active, n_ev, since = None, {}, {}
        for e in list(reversed(sess))[:STREAK_MAX]:
            on = lit_on(e)
            active = on if active is None else active & on
            if not active:
                break
            for k in active:
                n_ev[k] = n_ev.get(k, 0) + 1
                since[k] = e
        for (tk, side), n in n_ev.items():
            out["streaks"].setdefault(tk, {})[side] = {"evenings": n, "since": since[(tk, side)].isoformat()}
        if ticker:
            ids = [pid for pid, p in pairs.items() if p["ticker"] == ticker.upper()]
            days = defaultdict(list)
            if ids:
                for r in conn.execute(text(
                        "SELECT pair_id, snapshot_date, passes, reason, " + ", ".join(keep) + " FROM wing_pair_days "
                        "WHERE pair_id IN :ids AND snapshot_date <= :a ORDER BY snapshot_date").bindparams(
                            bindparam("ids", expanding=True), bindparam("a", type_=Date)), {"ids": ids, "a": as_of}):
                    days[r.pair_id].append({"date": d_(r.snapshot_date).isoformat(), "passes": _tri(r.passes), "reason": r.reason,
                                            **{k: getattr(r, k) for k in keep}})
            for p in out["pairs"]:
                if p["id"] in days:
                    p["days"] = days[p["id"]]
        return out


def save_wing_run(day: date, started: datetime, seconds: int, expiry_rule: str, stats: dict):
    session = _Session()
    try:
        session.add(WingRun(snapshot_date=day, started_at=started, seconds=seconds, expiry_rule=expiry_rule, stats=json.dumps(stats)))
        session.commit()
    except Exception as exc:
        session.rollback()
        logger.error("save_wing_run error: %s", exc)
    finally:
        session.close()


def wing_status(evenings: int = 10) -> dict:
    """Counts only, for /api/eod-status: the latest evening scans (runtime, calls) and per evening the pairs, stocks and how
    many stocks meet the put_skew trim rule (≥ 3 pairs, put-biased ≥ 2 × call-biased), so a rule change can be measured."""
    try:
        with _engine.connect() as conn:
            runs = [{**json.loads(r.stats or "{}"), "date": str(r.snapshot_date)[:10], "seconds": r.seconds, "expiry_rule": r.expiry_rule}
                    for r in conn.execute(text("SELECT snapshot_date, seconds, expiry_rule, stats FROM wing_runs ORDER BY id DESC LIMIT :n"),
                                          {"n": evenings})]
            days = [dict(r._mapping) for r in conn.execute(text("""
                SELECT snapshot_date AS date, MAX(rule) AS expiry_rule, SUM(n) AS pairs, COUNT(*) AS stocks,
                       SUM(CASE WHEN n >= 3 AND puts >= 2 * (n - puts) THEN 1 ELSE 0 END) AS put_skew_stocks
                FROM (SELECT snapshot_date, ticker, MAX(expiry_rule) AS rule, COUNT(*) AS n, SUM(CASE WHEN bias = 'put' THEN 1 ELSE 0 END) AS puts
                      FROM (SELECT DISTINCT snapshot_date, ticker, expiry, put_strike, call_strike, bias, expiry_rule
                            FROM wing_snapshot WHERE snapshot_date >= :since) a GROUP BY snapshot_date, ticker) b
                GROUP BY snapshot_date ORDER BY snapshot_date DESC LIMIT :n""").bindparams(bindparam("since", type_=Date)),
                {"since": ny_today() - timedelta(days=2 * evenings), "n": evenings})]
            for d in days:
                d.update(date=str(d["date"])[:10], pairs=int(d["pairs"]), put_skew_stocks=int(d["put_skew_stocks"]))
        return {"runs": runs, "evenings": days}
    except Exception as exc:
        logger.warning("wing_status: %s", exc)
        return {"error": type(exc).__name__}


def get_wing_snapshot(universe: str, bias: str = None) -> list:
    """
    Return the most recent wing scan results for a universe.
    bias: 'put' | 'call' | None (returns all).
    """
    session = _Session()
    try:
        rows = session.execute(text("""
            SELECT * FROM wing_snapshot
            WHERE universe = :u
              AND snapshot_date = (
                  SELECT MAX(snapshot_date) FROM wing_snapshot WHERE universe = :u
              )
            ORDER BY ticker, expiry, put_strike
        """), {"u": universe}).fetchall()
        result = [dict(r._mapping) for r in rows]
        if bias and bias != "all":
            result = [r for r in result if r.get("bias") == bias]
        return result
    except Exception as e:
        logger.error("get_wing_snapshot error: %s", e)
        return []
    finally:
        session.close()



def get_wing_snapshot_all(bias: str = None) -> list:
    """Latest nightly wing pairs across every universe (one row per ticker/expiry/put strike)."""
    session = _Session()
    try:
        rows = session.execute(text("""
            SELECT DISTINCT ON (ticker, expiry, put_strike) *
            FROM wing_snapshot
            WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM wing_snapshot)
            ORDER BY ticker, expiry, put_strike, id DESC
        """)).fetchall()
        result = [dict(r._mapping) for r in rows]
        if bias and bias != "all":
            result = [r for r in result if r.get("bias") == bias]
        return result
    except Exception as e:
        logger.error("get_wing_snapshot_all error: %s", e)
        return []
    finally:
        session.close()

def save_iv_snapshot(rows: list, snap_date: date = None) -> int:
    """Upsert the trade date's ATM IV rows (one per ticker). Returns rows written."""
    if not rows:
        return 0
    today = snap_date or date.today()
    cols = ("spot", "atm_iv_30d", "near_expiry", "near_dte", "near_iv",
            "far_expiry", "far_dte", "far_iv", "method")
    session = _Session()
    written = 0
    try:
        for row in rows:
            ticker = (row.get("ticker") or "").upper()
            if not ticker or row.get("atm_iv_30d") is None:
                continue
            existing = session.query(IVHistory).filter_by(snapshot_date=today, ticker=ticker).first()
            if existing:
                for k in cols:
                    setattr(existing, k, row.get(k))
            else:
                session.add(IVHistory(snapshot_date=today, ticker=ticker, **{k: row.get(k) for k in cols}))
            written += 1
        session.commit()
        logger.info("save_iv_snapshot: %d tickers written for %s", written, today)
        return written
    except Exception as exc:
        session.rollback()
        logger.error("save_iv_snapshot error: %s", exc)
        return 0
    finally:
        session.close()


def get_iv_history(ticker: str, days: int = 365) -> list:
    """Return [{date, atm_iv_30d, spot}] for a ticker over the last N calendar days, oldest first."""
    from datetime import timedelta
    since = date.today() - timedelta(days=days)
    session = _Session()
    try:
        rows = (
            session.query(IVHistory)
            .filter(IVHistory.ticker == ticker.upper(), IVHistory.snapshot_date >= since)
            .order_by(IVHistory.snapshot_date)
            .all()
        )
        return [{"date": r.snapshot_date.isoformat(), "atm_iv_30d": r.atm_iv_30d, "spot": r.spot}
                for r in rows]
    finally:
        session.close()

# ── Political trades functions ────────────────────────────────────────────────

def upsert_political_trades(trades: list) -> int:
    """Insert political trade records, ignoring duplicates. Returns new rows inserted.

    Duplicate check matches the DB unique constraint uq_pol_trade:
    (chamber, name, ticker, trade_date, type) — amount is intentionally excluded
    so that trades with the same key but different amount ranges don't cause
    UniqueViolation errors.
    """
    if not trades:
        return 0
    inserted = 0
    for t in trades:
        session = _Session()
        try:
            existing = session.query(PoliticalTrade).filter_by(
                chamber=t.get("chamber", ""),
                name=t.get("name", ""),
                ticker=t.get("ticker", ""),
                trade_date=t.get("trade_date", ""),
                type=t.get("type", ""),
                amount=t.get("amount", ""),
            ).first()
            if existing:
                # Backfill sector if we now have it but the row doesn't
                if t.get("sector") and not existing.sector:
                    existing.sector = t.get("sector", "")
                session.commit()
                continue
            row = PoliticalTrade(
                chamber    = t.get("chamber", ""),
                name       = t.get("name", ""),
                party      = t.get("party", ""),
                district   = t.get("district", ""),
                ticker     = t.get("ticker", ""),
                asset      = t.get("asset", ""),
                type       = t.get("type", ""),
                amount     = t.get("amount", ""),
                trade_date = t.get("trade_date", ""),
                disc_date  = t.get("disc_date", ""),
                lag_days   = t.get("lag_days"),
                link       = t.get("link", ""),
                sector     = t.get("sector", ""),
            )
            session.add(row)
            session.commit()
            inserted += 1
        except Exception as exc:
            session.rollback()
            logger.warning("upsert_political_trades skipping duplicate: %s", exc)
        finally:
            session.close()
    return inserted


def get_political_trades(tickers: set = None, since_date: str = None, limit: int = 2000,
                         trade_year: str = None, disc_year: str = None, trade_since: str = None) -> list:
    """Query stored political trades, newest disc_date first."""
    session = _Session()
    try:
        q = session.query(PoliticalTrade).order_by(PoliticalTrade.disc_date.desc())
        if trade_since:
            q = q.filter(PoliticalTrade.trade_date >= trade_since)
        if tickers:
            q = q.filter(PoliticalTrade.ticker.in_(tickers))
        if since_date:
            q = q.filter(PoliticalTrade.disc_date >= since_date)
        if trade_year:
            q = q.filter(PoliticalTrade.trade_date.like(f"{trade_year}%"))
        if disc_year:
            q = q.filter(PoliticalTrade.disc_date.like(f"{disc_year}%"))
        rows = q.limit(limit).all()
        return [_pol_row_to_dict(r) for r in rows]
    finally:
        session.close()


def get_political_trade_months() -> dict:
    """Return distinct YYYY-MM months present in disc_date, plus row count per month."""
    from sqlalchemy import text as _text
    session = _Session()
    try:
        rows = session.execute(_text(
            "SELECT SUBSTRING(disc_date, 1, 7) AS ym, COUNT(*) AS cnt "
            "FROM political_trades "
            "WHERE disc_date IS NOT NULL AND disc_date != '' "
            "GROUP BY ym ORDER BY ym ASC"
        )).fetchall()
        return {"disc_months": [{"month": r[0], "count": r[1]} for r in rows if r[0]]}
    finally:
        session.close()


def get_political_trade_years() -> dict:
    """Return distinct years present in trade_date and disc_date columns."""
    from sqlalchemy import text as _text
    session = _Session()
    try:
        trade_rows = session.execute(_text(
            "SELECT DISTINCT SUBSTRING(trade_date, 1, 4) AS yr FROM political_trades "
            "WHERE trade_date IS NOT NULL AND trade_date != '' ORDER BY yr DESC"
        )).fetchall()
        disc_rows = session.execute(_text(
            "SELECT DISTINCT SUBSTRING(disc_date, 1, 4) AS yr FROM political_trades "
            "WHERE disc_date IS NOT NULL AND disc_date != '' ORDER BY yr DESC"
        )).fetchall()
        return {
            "trade_years": [r[0] for r in trade_rows if r[0]],
            "disc_years":  [r[0] for r in disc_rows  if r[0]],
        }
    finally:
        session.close()


# ── Earnings surprise functions ───────────────────────────────────────────────

# An upcoming row is a projected report date. When the date moves (estimate 10-29 -> actual 11-02,
# or NVDA 11-18 -> 11-17) FMP keys the new date as a new row and the old projection used to linger.
# Report dates for consecutive quarters are ~90 days apart, so any other row within this window is
# the same quarter.
EARN_SAME_QTR_DAYS = 45


def _days_apart(a: str, b: str) -> int:
    try:
        return abs((date.fromisoformat(a[:10]) - date.fromisoformat(b[:10])).days)
    except Exception:
        return 10 ** 6


def drop_superseded_upcoming(rows: list) -> list:
    """Read-side filter for one ticker's earnings rows (dicts with date/fiscal_end/is_upcoming/
    eps_actual/rev_actual and optional fetched_at). Drops an upcoming row with no actuals when another
    row for the same quarter exists: a reported row, or a newer projection. Pure; order preserved."""
    def key(r):
        return (r.get("fiscal_end") or r.get("date") or "")[:10]
    out = []
    for r in rows:
        if r.get("is_upcoming") and r.get("eps_actual") is None and r.get("rev_actual") is None:
            k = key(r)
            superseded = False
            for o in rows:
                if o is r or _days_apart(key(o), k) > EARN_SAME_QTR_DAYS:
                    continue
                if not o.get("is_upcoming") or o.get("eps_actual") is not None or o.get("rev_actual") is not None:
                    superseded = True          # the quarter has been reported
                elif (o.get("fetched_at") or "") > (r.get("fetched_at") or ""):
                    superseded = True          # a newer projection replaced this one
                elif (o.get("fetched_at") or "") == (r.get("fetched_at") or "") and key(o) < k:
                    superseded = True          # same fetch: keep the earlier date
                if superseded:
                    break
            if superseded:
                continue
        out.append(r)
    return out


def upsert_earnings(ticker: str, rows: list) -> int:
    """
    Upsert earnings surprise rows for a ticker.
    - New rows are inserted.
    - Existing upcoming rows are updated when actuals arrive (eps_surp fills in).
    - Existing confirmed actuals are never overwritten.
    Returns number of new rows inserted.
    """
    if not rows:
        return 0
    session = _Session()
    inserted = updated = 0
    # rows in this batch are never treated as stale for each other (the read side picks between them)
    incoming = sorted({(r.get("fiscal_end") or "")[:10] for r in rows if (r.get("fiscal_end") or "")[:10]})
    try:
        for row in rows:
            fiscal_end = (row.get("fiscal_end") or "")[:10]
            if not fiscal_end:
                continue

            is_upcoming = bool(row.get("is_upcoming"))
            existing = session.query(EarningsSurprise).filter_by(
                ticker=ticker.upper(),
                fiscal_end=fiscal_end,
            ).first()

            ann_date = (row.get("date") or "")[:10]
            label    = _announced_to_calendar_label(ann_date) if not is_upcoming else None

            # the same quarter under a different (projected) date is stale — remove it
            for stale in session.query(EarningsSurprise).filter(
                    EarningsSurprise.ticker == ticker.upper(),
                    EarningsSurprise.fiscal_end.notin_(incoming),
                    EarningsSurprise.is_upcoming == True,
                    EarningsSurprise.eps_actual.is_(None),
                    EarningsSurprise.rev_actual.is_(None)).all():
                if _days_apart(stale.fiscal_end, fiscal_end) <= EARN_SAME_QTR_DAYS:
                    session.delete(stale)

            if existing:
                # A row is final only once BOTH actuals are stored. Until then
                # (still upcoming, or past its report date with null actuals)
                # refresh it from FMP on every fetch.
                pending = (
                    existing.is_upcoming
                    or existing.eps_actual is None
                    or existing.rev_actual is None
                )
                if pending:
                    existing.announced_date = ann_date or existing.announced_date
                    existing.calendar_label = label
                    existing.is_upcoming    = is_upcoming
                    existing.eps_actual     = row.get("eps_actual")
                    existing.eps_est        = row.get("eps_est")
                    existing.eps_surp       = row.get("eps_surp")
                    existing.rev_actual     = row.get("rev_actual")
                    existing.rev_est        = row.get("rev_est")
                    existing.rev_surp       = row.get("rev_surp")
                    existing.fetched_at     = datetime.utcnow()
                    if not is_upcoming:
                        updated += 1
                # Final rows (both actuals stored) are never overwritten
            else:
                session.add(EarningsSurprise(
                    ticker         = ticker.upper(),
                    fiscal_end     = fiscal_end,
                    announced_date = ann_date,
                    calendar_label = label,
                    is_upcoming    = is_upcoming,
                    eps_actual     = row.get("eps_actual"),
                    eps_est        = row.get("eps_est"),
                    eps_surp       = row.get("eps_surp"),
                    rev_actual     = row.get("rev_actual"),
                    rev_est        = row.get("rev_est"),
                    rev_surp       = row.get("rev_surp"),
                ))
                inserted += 1

        session.commit()
        logger.info("upsert_earnings %s: %d inserted, %d upcoming→actual", ticker, inserted, updated)
        return inserted
    except Exception as exc:
        session.rollback()
        logger.error("upsert_earnings error %s: %s", ticker, exc)
        raise
    finally:
        session.close()


def backfill_calendar_labels() -> int:
    """
    One-time migration: for every EarningsSurprise row that has an announced_date
    but no calendar_label, compute and set the label.
    Safe to run multiple times (idempotent — skips rows that already have a label).
    Returns number of rows updated.
    """
    session = _Session()
    updated = 0
    try:
        rows = (
            session.query(EarningsSurprise)
            .filter(
                EarningsSurprise.announced_date.isnot(None),
                EarningsSurprise.announced_date != "",
                EarningsSurprise.calendar_label.is_(None),
                EarningsSurprise.is_upcoming == False,
            )
            .all()
        )
        for row in rows:
            label = _announced_to_calendar_label(row.announced_date)
            if label:
                row.calendar_label = label
                updated += 1
        session.commit()
        logger.info("backfill_calendar_labels: %d rows updated", updated)
        return updated
    except Exception as exc:
        session.rollback()
        logger.error("backfill_calendar_labels error: %s", exc)
        raise
    finally:
        session.close()


def get_all_earnings_tickers() -> list:
    """Return all distinct tickers that have earnings rows in the DB."""
    session = _Session()
    try:
        from sqlalchemy import text
        rows = session.execute(text("SELECT DISTINCT ticker FROM earnings_surprises ORDER BY ticker")).fetchall()
        return [r[0] for r in rows]
    except Exception:
        return []
    finally:
        session.close()


def get_earnings_db(tickers: list) -> dict:
    """
    Return earnings surprise rows from DB keyed by ticker.
    Result format matches _fetch_earnings_surprises output.
    """
    if not tickers:
        return {}
    session = _Session()
    try:
        rows = (
            session.query(EarningsSurprise)
            .filter(EarningsSurprise.ticker.in_([t.upper() for t in tickers]))
            .order_by(EarningsSurprise.ticker, EarningsSurprise.fiscal_end.desc())
            .all()
        )
        result: dict = {}
        for r in rows:
            if r.ticker not in result:
                result[r.ticker] = []
            result[r.ticker].append({
                "date":           r.announced_date,
                "fiscal_end":     r.fiscal_end,
                "calendar_label": r.calendar_label,
                "is_upcoming":    r.is_upcoming,
                "eps_actual":     r.eps_actual,
                "eps_est":        r.eps_est,
                "eps_surp":       r.eps_surp,
                "rev_actual":     r.rev_actual,
                "rev_est":        r.rev_est,
                "rev_surp":       r.rev_surp,
                "fetched_at":     r.fetched_at.isoformat() if r.fetched_at else "",
            })
        for t in result:
            result[t] = [{k: v for k, v in x.items() if k != "fetched_at"}
                         for x in drop_superseded_upcoming(result[t])]
        return result
    finally:
        session.close()


def count_earnings() -> int:
    """Return total rows in earnings_surprises table (used for startup backfill check)."""
    session = _Session()
    try:
        return session.query(EarningsSurprise).count()
    finally:
        session.close()


def get_stale_upcoming_tickers() -> list:
    """
    Return tickers that have upcoming rows whose fiscal_end has already passed by 14+ days.
    Kept for backwards compatibility — main nightly flow now uses get_tickers_missing_recent_earnings().
    """
    from datetime import timedelta
    cutoff = (datetime.utcnow() - timedelta(days=14)).strftime("%Y-%m-%d")
    session = _Session()
    try:
        rows = (
            session.query(EarningsSurprise.ticker)
            .filter(
                EarningsSurprise.is_upcoming == True,
                EarningsSurprise.fiscal_end < cutoff,
            )
            .distinct()
            .all()
        )
        return [r[0] for r in rows]
    finally:
        session.close()


def last_elapsed_quarter_end() -> str:
    """
    Return the most recent calendar quarter-end (Mar 31 / Jun 30 / Sep 30 / Dec 31)
    that has passed, as YYYY-MM-DD.
    """
    from datetime import date as _date
    today = datetime.utcnow().date()
    candidates = []
    for year in [today.year - 1, today.year]:
        for mo, day in [(3, 31), (6, 30), (9, 30), (12, 31)]:
            candidates.append(_date(year, mo, day))
    elapsed = [d for d in candidates if d <= today]
    return elapsed[-1].strftime("%Y-%m-%d")


def _announced_to_calendar_label(announced_date: str) -> str | None:
    """
    Map an earnings announcement date to the calendar quarter label for the
    period being reported ON (not the reporting window itself).

    Reporting windows:
      Q1 window (Jan-Mar) → companies reporting on Q4 of prior year  → "Q4 'YY-1"
      Q2 window (Apr-Jun) → companies reporting on Q1                → "Q1 'YY"
      Q3 window (Jul-Sep) → companies reporting on Q2                → "Q2 'YY"
      Q4 window (Oct-Dec) → companies reporting on Q3                → "Q3 'YY"
    """
    if not announced_date:
        return None
    try:
        from datetime import date as _date
        d = _date.fromisoformat(announced_date[:10])
        y, m = d.year, d.month
        if m <= 3:
            return f"Q4 '{(y - 1) % 100:02d}"   # Jan-Mar 2026 → "Q4 '25"
        elif m <= 6:
            return f"Q1 '{y % 100:02d}"           # Apr-Jun 2026 → "Q1 '26"
        elif m <= 9:
            return f"Q2 '{y % 100:02d}"           # Jul-Sep 2026 → "Q2 '26"
        else:
            return f"Q3 '{y % 100:02d}"           # Oct-Dec 2026 → "Q3 '26"
    except Exception:
        return None


def current_target_label() -> str:
    """
    Return the calendar_label that universe companies are expected to have
    persisted by now (i.e. the label for the reporting window that just closed).

    Derived from last_elapsed_quarter_end():
      Mar 31 elapsed → Q1 window closed → companies reported Q4 prior year → "Q4 'YY-1"
      Jun 30 elapsed → Q2 window closed → companies reported Q1            → "Q1 'YY"
      Sep 30 elapsed → Q3 window closed → companies reported Q2            → "Q2 'YY"
      Dec 31 elapsed → Q4 window closed → companies reported Q3            → "Q3 'YY"
    """
    qe = last_elapsed_quarter_end()
    from datetime import date as _date
    d = _date.fromisoformat(qe)
    y, m = d.year, d.month
    if m == 3:
        return f"Q4 '{(y - 1) % 100:02d}"
    elif m == 6:
        return f"Q1 '{y % 100:02d}"
    elif m == 9:
        return f"Q2 '{y % 100:02d}"
    else:
        return f"Q3 '{y % 100:02d}"


def get_tickers_missing_recent_earnings(universe_tickers: list) -> list:
    """
    Return tickers that don't yet have a confirmed (is_upcoming=False) earnings row
    with calendar_label matching the current target label.

    Example: today is Sep 30 2026 → target = "Q2 '26"
    Any ticker without a "Q2 '26" record needs to be fetched from FMP.
    Once fetched and persisted with calendar_label="Q2 '26" it drops off nightly runs.
    """
    if not universe_tickers:
        return []
    target = current_target_label()
    session = _Session()
    try:
        upper_tickers = [t.upper() for t in universe_tickers]
        # Tickers that already have the target label confirmed
        have = {r[0] for r in session.query(EarningsSurprise.ticker)
                .filter(
                    EarningsSurprise.ticker.in_(upper_tickers),
                    EarningsSurprise.calendar_label == target,
                    EarningsSurprise.is_upcoming == False,
                    EarningsSurprise.eps_actual.isnot(None),
                    EarningsSurprise.rev_actual.isnot(None),
                ).distinct().all()}
        return sorted({t.upper() for t in universe_tickers} - have)
    finally:
        session.close()


def get_tickers_pending_actuals() -> list:
    """
    Return tickers with any earnings row whose report date has arrived
    (announced_date <= today) but whose EPS or revenue actual is still null.
    These are re-fetched every night until FMP returns both numbers.
    Covers report-day fetches (row is upcoming with today's date) and rows
    previously saved with null actuals.
    """
    from sqlalchemy import or_
    today = date.today().strftime("%Y-%m-%d")
    session = _Session()
    try:
        rows = (
            session.query(EarningsSurprise.ticker)
            .filter(
                EarningsSurprise.announced_date.isnot(None),
                EarningsSurprise.announced_date != "",
                EarningsSurprise.announced_date <= today,
                or_(
                    EarningsSurprise.eps_actual.is_(None),
                    EarningsSurprise.rev_actual.is_(None),
                ),
            )
            .distinct()
            .all()
        )
        return sorted(r[0] for r in rows)
    finally:
        session.close()


# ── Report calendar functions ─────────────────────────────────────────────────

def upsert_calendar(entries: list) -> int:
    """
    Upsert upcoming report dates. Returns number of new rows inserted.
    entries: list of {ticker, report_date} dicts.
    """
    if not entries:
        return 0
    session = _Session()
    inserted = 0
    try:
        for e in entries:
            ticker      = (e.get("ticker") or "").upper()
            report_date = (e.get("report_date") or "")[:10]
            if not ticker or not report_date:
                continue
            existing = session.query(ReportCalendar).filter_by(
                ticker=ticker, report_date=report_date
            ).first()
            if not existing:
                session.add(ReportCalendar(ticker=ticker, report_date=report_date))
                inserted += 1
        session.commit()
        logger.info("upsert_calendar: %d new entries", inserted)
        return inserted
    except Exception as exc:
        session.rollback()
        logger.error("upsert_calendar error: %s", exc)
        raise
    finally:
        session.close()


def get_todays_reporters() -> set:
    """Return set of tickers scheduled to report today."""
    today = date.today().strftime("%Y-%m-%d")
    session = _Session()
    try:
        rows = session.query(ReportCalendar).filter_by(report_date=today).all()
        return {r.ticker for r in rows}
    finally:
        session.close()


# ── Helpers ───────────────────────────────────────────────────────────────────

def _pol_row_to_dict(r: PoliticalTrade) -> dict:
    return {
        "chamber":           r.chamber,
        "name":              r.name,
        "party":             r.party,
        "district":          r.district,
        "ticker":            r.ticker,
        "asset":             r.asset,
        "type":              r.type,
        "amount":            r.amount,
        "trade_date":        r.trade_date,
        "disc_date":         r.disc_date,
        "lag_days":          r.lag_days,
        "link":              r.link,
        "sector":            r.sector or "",
        "price_at_trade":    r.price_at_trade,
        "price_last":        r.price_last,
        "price_last_updated": r.price_last_updated.isoformat() if r.price_last_updated else None,
        "price_30d":         r.price_30d,
        "price_60d":         r.price_60d,
    }


def _row_to_dict(r: FundamentalsSnapshot) -> dict:
    return {
        "date":           r.snapshot_date.isoformat(),
        "universe":       r.universe,
        "ticker":         r.ticker,
        "price":          r.price,
        "chg_pct":        r.chg_pct,
        "mkt_cap":        r.mkt_cap,
        "avg_pt":         r.avg_pt,
        "pt_pct":         r.pt_pct,
        "pe":             r.pe,
        "fwd_pe":         r.fwd_pe,
        "peg":            r.peg,
        "ps":             r.ps,
        "debt_to_equity": r.debt_to_equity,
        "rev_growth":     r.rev_growth,
        "gross_margin":   r.gross_margin,
        "op_margin":      r.op_margin,
        "op_delta":       r.op_delta,
        "gm_delta":       r.gm_delta,
        "ttm_eps":        r.ttm_eps,
        "ntm_eps":        r.ntm_eps,
        "eps_growth_rate": r.eps_growth_rate,
    }

# ── Ticker metadata (shared sector/company cache) ─────────────────────────────

def get_tickers_missing_sector(tickers: list) -> list:
    """Return subset of tickers that have no sector in ticker_metadata."""
    if not tickers:
        return []
    session = _Session()
    try:
        rows = session.query(TickerMetadata.ticker).filter(
            TickerMetadata.ticker.in_([t.upper() for t in tickers]),
            TickerMetadata.sector.isnot(None),
            TickerMetadata.sector != "",
        ).all()
        existing = {r[0] for r in rows}
        return [t for t in tickers if t.upper() not in existing]
    finally:
        session.close()


def upsert_ticker_metadata(profiles: dict):
    """
    Upsert ticker → {company_name, sector} into ticker_metadata.
    profiles: {ticker: {company_name: str, sector: str}}
    """
    if not profiles:
        return
    session = _Session()
    try:
        for ticker, data in profiles.items():
            ticker = ticker.upper()
            existing = session.query(TickerMetadata).filter_by(ticker=ticker).first()
            if existing:
                if data.get("sector"):
                    existing.sector = data["sector"]
                if data.get("company_name"):
                    existing.company_name = data["company_name"]
                existing.updated_at = datetime.utcnow()
            else:
                session.add(TickerMetadata(
                    ticker       = ticker,
                    company_name = data.get("company_name", ""),
                    sector       = data.get("sector", ""),
                ))
        session.commit()
    except Exception as exc:
        session.rollback()
        logger.error("upsert_ticker_metadata error: %s", exc)
        raise
    finally:
        session.close()


def get_ticker_sector_map(tickers: list) -> dict:
    """Return {ticker: sector} for all tickers that have sector populated."""
    if not tickers:
        return {}
    session = _Session()
    try:
        rows = session.query(TickerMetadata.ticker, TickerMetadata.sector).filter(
            TickerMetadata.ticker.in_([t.upper() for t in tickers]),
        ).all()
        return {r[0]: r[1] or "" for r in rows}
    finally:
        session.close()


def get_trades_missing_at_price(limit: int = 500, retry_after_days: int = 3) -> list:
    """{id, ticker, trade_date} for trades with no price_at_trade yet — newest trades first, skipping rows
    whose last attempt failed within `retry_after_days` (so permanently unpriceable rows, e.g. delisted
    tickers, can't block the queue: they are retried every few days, behind everything else)."""
    from sqlalchemy import or_
    session = _Session()
    try:
        cutoff = datetime.utcnow() - timedelta(days=retry_after_days)
        rows = session.query(
            PoliticalTrade.id,
            PoliticalTrade.ticker,
            PoliticalTrade.trade_date,
        ).filter(
            PoliticalTrade.price_at_trade == None,
            PoliticalTrade.trade_date != None,
            PoliticalTrade.trade_date != "",
            or_(PoliticalTrade.price_checked_at == None, PoliticalTrade.price_checked_at < cutoff),
        ).order_by(PoliticalTrade.trade_date.desc(), PoliticalTrade.id.desc()).limit(limit).all()
        return [{"id": r[0], "ticker": r[1], "trade_date": r[2]} for r in rows]
    finally:
        session.close()


def mark_price_attempted(ids: list) -> None:
    """Stamp rows whose price_at_trade could not be fetched, so the next batch moves past them."""
    if not ids:
        return
    session = _Session()
    try:
        session.query(PoliticalTrade).filter(PoliticalTrade.id.in_(list(ids))).update(
            {PoliticalTrade.price_checked_at: datetime.utcnow()}, synchronize_session=False)
        session.commit()
    except Exception as exc:
        session.rollback()
        logger.error("mark_price_attempted error: %s", exc)
    finally:
        session.close()


def bulk_update_trade_prices(updates: list) -> int:
    """
    Batch-update price_at_trade and/or price_last on PoliticalTrade rows.
    updates: list of {id, price_at_trade?, price_last?} — only non-None fields are written.
    Returns number of rows touched.
    """
    if not updates:
        return 0
    session = _Session()
    touched = 0
    try:
        for u in updates:
            trade_id = u.get("id")
            if not trade_id:
                continue
            row = session.query(PoliticalTrade).filter_by(id=trade_id).first()
            if not row:
                continue
            if u.get("price_at_trade") is not None:
                row.price_at_trade = u["price_at_trade"]
            if u.get("price_last") is not None:
                row.price_last = u["price_last"]
                row.price_last_updated = datetime.utcnow()
            touched += 1
        session.commit()
        return touched
    except Exception as exc:
        session.rollback()
        logger.error("bulk_update_trade_prices error: %s", exc)
        raise
    finally:
        session.close()


def get_trades_needing_horizon_prices(limit: int = 5000) -> list:
    """Return trades that have price_at_trade but are missing any horizon price."""
    session = _Session()
    try:
        from sqlalchemy import or_
        rows = (
            session.query(
                PoliticalTrade.id,
                PoliticalTrade.ticker,
                PoliticalTrade.trade_date,
                PoliticalTrade.type,
            )
            .filter(PoliticalTrade.price_at_trade.isnot(None))
            .filter(PoliticalTrade.trade_date.isnot(None))
            .filter(
                or_(
                    PoliticalTrade.price_30d.is_(None),
                    PoliticalTrade.price_60d.is_(None),
                    PoliticalTrade.price_90d.is_(None),
                )
            )
            .limit(limit)
            .all()
        )
        return [{"id": r[0], "ticker": r[1], "trade_date": r[2], "type": r[3]} for r in rows]
    finally:
        session.close()


def bulk_update_horizon_prices(updates: list) -> int:
    """
    Batch-update price_30d / price_60d / price_90d on PoliticalTrade rows.
    updates: list of {id, price_30d?, price_60d?, price_90d?}
    Returns number of rows touched.
    """
    if not updates:
        return 0
    session = _Session()
    touched = 0
    try:
        for u in updates:
            trade_id = u.get("id")
            if not trade_id:
                continue
            row = session.query(PoliticalTrade).filter_by(id=trade_id).first()
            if not row:
                continue
            if u.get("price_30d") is not None:
                row.price_30d = u["price_30d"]
            if u.get("price_60d") is not None:
                row.price_60d = u["price_60d"]
            if u.get("price_90d") is not None:
                row.price_90d = u["price_90d"]
            touched += 1
        session.commit()
        return touched
    except Exception as exc:
        session.rollback()
        logger.error("bulk_update_horizon_prices error: %s", exc)
        raise
    finally:
        session.close()


def get_political_leaderboard(year: int = None) -> list:
    """
    Compute per-politician performance stats from stored prices.
    Only includes politicians with ≥3 priced trades to keep stats meaningful.
    Returns list of dicts sorted by win_rate desc.

    Win logic (direction-adjusted):
      - BUY wins if price_last > price_at_trade  (return > 0)
      - SELL wins if price_last < price_at_trade (return < 0, i.e. price fell after sale)

    year: optional int — if set, only trades with trade_date starting with that year are counted.
    """
    from collections import defaultdict
    session = _Session()
    try:
        q = session.query(PoliticalTrade).filter(
            PoliticalTrade.price_at_trade != None,
            PoliticalTrade.price_last != None,
            PoliticalTrade.price_at_trade > 0,
        )
        if year:
            q = q.filter(PoliticalTrade.trade_date.like(f"{year}%"))
        rows = q.all()

        by_pol = defaultdict(list)
        for r in rows:
            by_pol[(r.name, r.party, r.chamber)].append(r)

        leaderboard = []
        for (name, party, chamber), trades in by_pol.items():
            if len(trades) < 3:
                continue

            wins = 0
            adj_returns = []
            buy_count = sell_count = 0
            trade_detail = []

            for t in trades:
                raw_pct = (t.price_last - t.price_at_trade) / t.price_at_trade * 100
                is_sale = "sale" in (t.type or "").lower()
                if is_sale:
                    sell_count += 1
                    adj = -raw_pct   # positive = price fell after sale = win
                else:
                    buy_count += 1
                    adj = raw_pct    # positive = price rose after buy = win

                if adj > 0:
                    wins += 1
                adj_returns.append(adj)
                trade_detail.append({
                    "ticker":     t.ticker,
                    "adj_return": adj,
                    "type":       t.type,
                    "trade_date": t.trade_date,
                    "sector":     t.sector or "",
                })

            total    = len(trades)
            win_rate = wins / total * 100
            avg_ret  = sum(adj_returns) / total

            trade_detail.sort(key=lambda x: x["adj_return"], reverse=True)
            best  = trade_detail[0]
            worst = trade_detail[-1]

            leaderboard.append({
                "name":         name,
                "party":        party,
                "chamber":      chamber,
                "total":        total,
                "wins":         wins,
                "win_rate":     round(win_rate, 1),
                "avg_return":   round(avg_ret, 1),
                "buy_count":    buy_count,
                "sell_count":   sell_count,
                "best_ticker":  best["ticker"],
                "best_return":  round(best["adj_return"], 1),
                "best_date":    best["trade_date"],
                "worst_ticker": worst["ticker"],
                "worst_return": round(worst["adj_return"], 1),
                "worst_date":   worst["trade_date"],
            })

        leaderboard.sort(key=lambda x: (x["win_rate"], x["avg_return"]), reverse=True)
        return leaderboard
    finally:
        session.close()


def get_political_trades_count() -> dict:
    """Return count of priced vs total political trades (for backfill progress)."""
    session = _Session()
    try:
        total   = session.query(PoliticalTrade).count()
        priced  = session.query(PoliticalTrade).filter(
            PoliticalTrade.price_at_trade != None
        ).count()
        return {"total": total, "priced": priced}
    finally:
        session.close()


def backfill_political_trade_sectors():
    """
    Update existing political_trades rows that have empty sector
    using whatever is already in ticker_metadata.
    Returns number of rows updated.
    """
    session = _Session()
    updated = 0
    try:
        # Get all tickers in political_trades that lack sector
        from sqlalchemy import text as _text
        empty_rows = session.query(PoliticalTrade).filter(
            (PoliticalTrade.sector == None) | (PoliticalTrade.sector == "")
        ).all()
        if not empty_rows:
            return 0
        tickers = list({r.ticker.upper() for r in empty_rows})
        sector_map = get_ticker_sector_map(tickers)
        for row in empty_rows:
            s = sector_map.get(row.ticker.upper(), "")
            if s:
                row.sector = s
                updated += 1
        session.commit()
        return updated
    except Exception as exc:
        session.rollback()
        logger.error("backfill_political_trade_sectors error: %s", exc)
        raise
    finally:
        session.close()
