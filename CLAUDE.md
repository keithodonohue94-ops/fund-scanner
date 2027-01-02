# fund-scanner — agent notes

> **Read the charter first:** `OSPREY_GOALS.md` in keithodonohue94-ops/insider-scanner. It sets the goals and standing
> rules for all three Osprey services and wins over anything here. The full system map (services, tabs, Radar, Brief,
> archive) is insider-scanner's `CLAUDE.md`. The backlog lives in insider-scanner GitHub issues.

## What this service is
Flask app (`app.py`) on Render as **fund-scanner**, custom domain `api.ospreysignals.com` (behind Cloudflare).
Note: osprey.html calls it on `https://fund-scanner.onrender.com` directly, so browser traffic bypasses the CDN
(except the political leaderboard, which the page calls on api.ospreysignals.com).
Serves fundamentals, earnings, political trades, options skew (`wing.py`), technicals and IV history from the shared
Postgres DB (osprey-db). `db.py` holds the models and the idempotent `ALTER TABLE … ADD COLUMN IF NOT EXISTS` startup
migrations.

## Scheduled jobs (APScheduler, America/New_York) — merging to main redeploys and kills a running job
- Tracking (insider-scanner #82): every job is wrapped by `job_runs.tracked(id, fn)` (`job_runs.py`, the SAME file
  as inst-scanner's): one `job_runs` row per run in osprey-db with `service = 'fund-scanner'` (ok / error / skipped;
  error = raised, returned `{"status": "error"}` or logged at ERROR from the job's thread), a `_startup` row from the
  scheduler's process and the cron schedules in `job_schedules`. osprey-markets' hourly `job_check` marks killed /
  missed runs and emails failures; its `/api/jobs/status` → `services.fund-scanner`. By hand: `eod_manual`
  (`/api/eod-run`), `eod_catchup` (startup catch-up). A new scheduled job: wrap it with `job_runs.tracked`.
  `/api/eod-status` `last_ok` / `last_run` come from these rows (not the fork's copy). Test: `tests/job_runs_test.py`.
- `eod` 16:20 Mon–Fri: `_eod_job` persists the day's scans, then purges the Cloudflare cache (`CF_API_TOKEN` env var).
  `POST /api/eod-run` starts it by hand; `GET /api/eod-status` shows progress. insider-scanner's watchdog
  (16:50 / 19:00 ET) kicks `/api/eod-run` if no fundamentals were saved today.
- Universes are read from the shared `universes` table at each EOD step (`_all_tickers()`, insider-scanner #15, Dec 16 2026;
  before, the list from boot was used for earnings / political / technicals / options). The key `discovered` is managed by
  insider-scanner's nightly `discovery` job (≤ 150 names, ~+20 FMP calls each per EOD day across the apps); it is scanned like
  any other universe. Test: `tests/universe_refresh_test.py`.
- Options step of the EOD (`_run_wing_eod`; insider-scanner #138 / #139, Dec 17 2026): expiries 1–183 days ahead
  (`wing.EXPIRY_RULE` `dte183`, stored per row; NULL = the old calendar-year rule). Tradier only, one token shared by all
  services and the tabs: `_tradier_json` paces itself by Tradier's `X-Ratelimit-*` headers (the evening scan leaves 15 calls a
  minute free), waits out a 429 and retries, and counts what still failed (> 10% = an ERROR, so the run alerts). Stops after
  150 min or 15 stocks in a row without an answer, with an ERROR. `wing_runs` = size and runtime per evening.
  Followed pairs: `wing_pairs` / `wing_pair_days` (`wing.track_pair`, its docstring lists the reasons): every pair that ever
  qualified in an evening scan (a run after 16:00 ET on a trading day), read by its exact strikes each evening until expiry, including stocks that left every
  universe; `passes` NULL = no quote, never a drop-off; nothing on market holidays; live scans never start one; never
  deleted. `GET /api/eod-status` → `options_skew` (runs, per evening pairs / stocks / stocks meeting `put_skew`).
  Test: `tests/wing_follow_test.py` (SQLite, or Postgres with `TEST_PG_URL`).
  Read for the tab (#139 section 2): `GET /api/options-skew/tracked?as_of=YYYY-MM-DD[&stored=1][&ticker=X]` (`db.wing_tracked`;
  agent-key allowlisted; DB read only; `no-store`; evenings = `wing_pair_days` dates, so holidays don't count): sessions latest / prev / mtd / m3, per open pair day 1,
  last stored evening and baselines, per-stock streaks; `ticker=` adds every stored evening of that ticker's pairs, to
  check figures by hand. Test: `tests/wing_tracked_test.py`.
  What changed (#145): `wing_changes.compute(db.wing_change_inputs(day))` after `save_wing_pair_days` in the options EOD
  step → `db.save_wing_signals` → `wing_signal_days` (kept forever; `stats.change_signals`); same function behind
  `GET /api/options-skew/changes` (agent-key allowlisted, DB read, no-store). Live overlay (#145 slice 2, Dec 27 2026):
  `POST /api/options-skew/changes/live {rows, window}` (login only) = `db.wing_change_inputs(NY date, live=rows)`: a finished live scan
  as a provisional evening (pairs the scan returned by their exact strikes get `now`, passes = still on the day-1 side; the rest aren't
  judged; day baseline = the newest stored evening; `evening: null` once tonight is stored). Nothing stored. Test: `tests/wing_changes_test.py`.
- `calendar` Sunday 18:00: earnings calendar refresh.
- Event-study run threads (insider-scanner #120, Dec 14 2026): `pol_event_study.start` and `insider_event_study.start`
  run their thread through `job_runs.tracked`: `event_study_run` (2026 political), `event_study_full_run` (#84),
  `insider_event_study_run`. A failed run (it logs at ERROR) is an `error` row, shown in osprey-markets `/api/jobs/health`
  and emailed like any remote job; `event_study_auto`'s own row only says whether it started one.
- `event_study_auto` daily 03:45 (insider-scanner #7, Dec 6 2026): `pol_event_study.auto_run()` starts the political
  event study (sample since `AUTO_SINCE` 2026-01-01 = Keith's composite test) only when no completed run exists for
  the current study definition (`definition()`: hash of `STUDY_VERSION`, groups, thresholds, horizons, window; stored
  in `event_study_runs.definition`). Otherwise a no-op. One run at a time (pg advisory lock `ES_LOCK_KEY`), not while
  the EOD holds its lock, gives up after 3 failed runs of a definition; > 20% of tickers without history = error (retried). Loads disclosures from 45 days before the
  sample only; each run stores `payload.resources` (RSS, FMP calls, runtime). Heavy when it runs (~1 FMP call per
  ticker): don't merge fund-scanner 03:45–04:15 ET while a new definition's first run may be going. Change the study
  (groups, thresholds) → bump `STUDY_VERSION` so it re-runs.
- Insider event study (insider-scanner #12, Dec 9 2026): `insider_event_study.py` on the political study's harness
  (`pol_event_study.price_events`, `event_returns`, `calendar_time`, `holm`). Open-market purchases from the shared
  `form4_transactions` (written by insider-scanner), one event per (ticker, filing date), entry after the filing date;
  groups = role, size, conviction, cluster, into weakness, 10b5-1, director-fee pattern; signal flags use the Radar's
  row filter (no 10b5-1, no director-fee pattern, point in time); 40-min cap; pre-set primary test = the Radar's insider signal,
  calendar-time 6m vs sector (>= 30 events, mean > 0, t >= 2); Holm-adjusted p (Student t) for the rest. Runs inside
  `event_study_auto` (03:45) only when the political study is done (or gave up); same lock (one study at a time), once per
  definition (`STUDY_VERSION`). Read: `GET /api/insider/event-study` (agent-key allowlisted); by hand: `POST
  /api/insider/event-study/run`. Test: `tests/insider_event_study_test.py`.
- Political full history (insider-scanner #84, Dec 10 2026): once the 2026 political study and the insider study are
  done (or given up), `event_study_auto` starts `pol_event_study.auto_run(FULL_SINCE, study=FULL_STUDY)`: the same study
  over every stored disclosure since 2012-01-01, stored under its own key `political_full` (the 2026 run stays `political`;
  both kept), once per definition. `payload.split` = the two pre-set tests (composite; buys >= $50K, calendar-time 6m vs
  sector, same rule) out-of-sample (disclosed before 2026) and in-sample, with unpriced events per period (survivorship);
  the pooled top-level figures carry `pooled_note`. Guards: starts only 00:30–03:59 ET; > `FULL_MAX_ROWS` (40k) stored
  disclosures = error before any FMP call; RSS > `FULL_MAX_RSS_MB` (400) after loading or while pricing, > 40 min or past
  04:30 ET = error; missing price history tolerated up to 50% (`FULL_MAX_MISSING_SHARE`); rows dropped once events are
  built and memory released (gc + malloc_trim) at the end, since the master also runs the EOD. Served as `full` in
  `GET /api/political-trades/event-study`; `POST …/run?since=<before 2026>` goes to the full key. Test:
  `tests/pol_full_history_test.py`.

## Target revisions (insider-scanner #260, Dec 30 2026)
`target_history.py`: `GET /api/fundamentals` rows of the newest evening carry `pt_chg` {5d, 90d, 180d, 270d: %}, `pt_hist` (the dated past
targets), `pt_now` (and `pt_split` when a stored price jump > 1.24x / < 0.81x inside the window matches a ≥ 15% change within 8%: a split): the stored
`avg_pt` now ÷ the stored target closest to and on or before that date (5 sessions = the 6th newest snapshot date, within 4 days;
calendar horizons within 10 days) − 1. DB reads only, once per process per latest snapshot date (in-memory cache); never raises.
Slice 2 (Jan 2 2027): `pt_n` {month, quarter, year, date} = targets published, from insider-scanner's `price_target_summary` (newest row ≤ 7 days
before the evening; Brief names only; own connection, read ≤ every 10 min per process, a missing table = none). Display only. Test: `tests/target_history_test.py`.

## Rules that bite here
- Every `/api/` route needs the Osprey login token except `PUBLIC_PATHS` (`tests/auth_routes_test.py` enforces it).
- Read-only agent key (`AGENT_READ_KEY`, insider-scanner #33): GET only on `AGENT_READ_PATHS`; anything else with it -> 403.
  For the screens (insider-scanner #159 item 6, Dec 19 2026) it also reads `/api/options-skew`, `/api/fundamentals`,
  `/api/earnings` (with the agent key: DB rows only, no live FMP fill or upcoming refresh, `no-store`; `_agent_only()`),
  `/api/political-trades` (+ `/years`, `/months`; `legislators.clean_rows` may read the public congress-legislators file
  from GitHub once a day per worker, as a browser open does) and `/api/poll`. Not `/api/political-trades/leaderboard`: it reads SPY
  closes from FMP.
  How agents use it: insider-scanner `CLAUDE.md` → "How agents read results".
- Options-skew rules must match `tests/wing_reference_worker.js` in insider-scanner (`tests/wing_parity.py` there).
- Secrets (FMP, Tradier `TRADIER_API_KEY`, `CF_API_TOKEN`, DB URL) live in env vars only.

## FMP meter (insider-scanner #29)
`fmp_meter.py` is the same file as insider-scanner's and inst-scanner's (change all three; inst-scanner throttles at 120/min, so the three apps stay ≈720/min). `scanner._fmp_get` goes through it: counts by job
(`eod`, `calendar`, `startup`, `live_scan`, `event_study`, `manual_backfill`, `earnings_backfill`, `route:<path>`) and endpoint, 429 back-off + 3 retries.
Thread pools must wrap work with `fmp_meter.bound(fn)`. Daily totals per process are persisted to `fmp_daily` (`fmp_meter.persist_to` in app.py; read on osprey-markets `/api/jobs/status` → `fmp.history`; insider-scanner #29, Dec 8 2026). `GET /api/eod-status` → `fmp`, `duration_s`, `stage_secs`.
Throttle: a per-process token bucket, `FMP_RATE_PER_MIN` (default 300/min, burst 10). Live work (requests, `live_scan`)
is unthrottled unless a background job (e.g. `eod`) is running; then live_scan queues and a request waits ≤2 s.
Snapshot rows (`save_snapshot`, `save_technicals_snapshot`) and `/api/eod-status` use the New York trade date
(`db.ny_today()`), not the container's UTC date.

## Processes (insider-scanner #29, Dec 3 2026)
Evidence suggests fund-scanner runs under gunicorn `--preload` (set in the Render dashboard, not render.yaml): the
scheduler and its jobs (EOD) run in the **master**, and requests are served by a **forked worker** with a frozen copy of
module state. So:
- `fmp_meter` clears running jobs and recreates its locks in a forked child (`os.register_at_fork`); `db` drops the
  inherited connection pool there; app.py resets `_EOD_STATE.running` and recreates `_eod_lock`. Before this, a ghost `startup` job throttled live scans in the worker.
- The EOD holds a Postgres advisory lock (`db.JobLock`, key `EOD_LOCK_KEY`) for its whole run; `/api/eod-run` and
  `/api/eod-status` (`running`, `process.eod_running_elsewhere`) see an EOD running in the other process.
- `/api/eod-status` → `process`: `pid`, `scheduler_pid`, `scheduler_in_this_process` (+ a note when false: EOD state,
  `jobs.next_run` and the meter's eod counts are copies from the fork; the EOD's log lines are authoritative).
  Since insider-scanner #29 (Dec 8 2026) a forked worker's meter counts from zero at the fork, so the worker's
  `/api/eod-status` → `fmp` shows only its own calls; each process persists its own `fmp_daily` row (test in insider-scanner
  `tests/fmp_daily_test.py`).
  Since insider-scanner #82, `last_ok` / `last_run` come from the shared `job_runs` table (`last_ok_source: "job_runs"`,
  plus `job_runs` per job), so they are true in either process.
- Test: `tests/fork_safety_test.py` (real `os.fork`; the advisory lock against Postgres when `TEST_PG_URL` is set).

## Deploy check
`GET /api/version` (public, no-store) returns `{service, commit, started_at}` (`RENDER_GIT_COMMIT`, process start).

## Tests
Run each file directly, e.g. `python tests/auth_routes_test.py` (all of `tests/*.py`).
