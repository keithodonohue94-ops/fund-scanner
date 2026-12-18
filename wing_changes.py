"""
Options skew: what changed on the followed pairs (insider-scanner #145). Pure functions over db.wing_change_inputs.

Shown in the Options Skew tab's Signals view and saved each evening (wing_signal_days) for the test set in advance on #145.
Not a Radar signal: nothing here feeds radar_engine, OPT_SIG / OPT_TAG, the Brief or the trim rules.

Per followed pair and window (day = the evening before, mtd, m3 = 3 months, d1 = since day 1), comparing the evening with
that window's baseline evening:
  put_build / call_build   IV diff (call − put) moved toward that side by the minimum, on a pair biased that side then and now
  put_fade / call_fade     a pair biased that side then: its gap narrowed by the minimum and it is still that side, or it
                           dropped off because the skew faded (any narrowing)
  flipped                  biased one side then, ≥ 5 points on the other side now
  iv_jump                  put IV and call IV both up ≥ 10 points and ≥ 20%
  pc_rising / pc_falling   put/call ratio by open interest up ≥ 50% / down ≥ 33%
Minimum IV-diff move: day ≥ 5 points, other windows ≥ 10 points, and always ≥ 25% of the earlier gap.
Never a signal: ≤ 7 days to expiry, a missing quote, thin volume or OI that evening or on the baseline, a baseline under another expiry rule
(the calendar-year scan before Dec 17 2026), legs no longer equidistant by > 5 points unless the same signal fired on an
equidistant pair of the stock in that window. A report date inside the window is marked (earnings), not excluded.

Test set in advance (posted on #145, Dec 18 2026, before any result): events = saved signals × window, one per (ticker,
signal, window) within 21 sessions (first firing); entry = first close after the evening; excess vs the sector ETF (SPY
when none) at 21 and 63 sessions. Expected sign: negative for put_build, call_fade, pc_rising; positive for call_build,
put_fade, pc_falling; flipped by the side it flipped to; iv_jump no sign. Primary = day window, 63 sessions, calendar-time
monthly portfolios: supported when ≥ 30 events, mean in the expected direction and |t| ≥ 2, Holm across the 7 directional
signals. 21 sessions and the other windows are reported, not judged. Events pool only within one RULES_VERSION. Minimums
change only on how often signals fire (10-evening calibration), never on returns.
"""
from datetime import date

RULES_VERSION = "2026-12-18.1"
WINDOWS = ("day", "mtd", "m3", "d1")
MIN_PTS = {"day": 5.0, "mtd": 10.0, "m3": 10.0, "d1": 10.0}
MIN_SHARE = 0.25            # of the earlier gap
FLIP_PTS = 5.0              # on the other side now (the default rule's minimum skew)
IV_JUMP_PTS, IV_JUMP_SHARE = 10.0, 0.20
PC_UP, PC_DOWN = 1.5, round(1 / 1.5, 6)
MIN_DTE = 7                 # ≤ 7 days to expiry: left out
UNEVEN_PTS = 5.0
LEG_PTS = 2.0               # a leg "moved" when its IV changed by ≥ 2 points

DIRECTION = {"put_build": "put", "call_fade": "put", "pc_rising": "put",
             "call_build": "call", "put_fade": "call", "pc_falling": "call", "iv_jump": None}
KIND = {"pc_rising": "pc", "pc_falling": "pc"}          # the rest are IV signals
LABEL = {"put_build": "Put skew building", "put_fade": "Put skew fading", "call_build": "Call skew building",
         "call_fade": "Call skew fading", "flipped": "Flipped", "iv_jump": "IV jump", "pc_rising": "P/C rising",
         "pc_falling": "P/C falling"}
WINDOW_WORDS = {"day": "since {d}", "mtd": "since {d} (month start)", "m3": "since {d} (3 months)", "d1": "since day 1, {d}"}


def _pcr_oi(v):
    po, co = (v or {}).get("put_oi"), (v or {}).get("call_oi")
    return po / co if po and co and po > 0 and co > 0 else None


def legs_out(spot, put_strike, call_strike):
    if not spot:
        return None, None
    return (spot - put_strike) / spot * 100, (call_strike - spot) / spot * 100


def _num(v):
    return v is not None and v == v


def _fmt_day(iso: str) -> str:
    d = date.fromisoformat(iso[:10])
    return d.strftime("%b ") + str(d.day)


def _signed(x: float) -> str:
    return ("+" if x > 0 else "−" if x < 0 else "") + f"{abs(x):.0f}"


def _pair_signals(p: dict, window: str, b: dict, evening: str, reports: list) -> list:
    now = p["now"]
    d0, d1 = b["iv_diff"], now["iv_diff"]
    mv = round((d1 - d0) * 100, 6)                          # + = toward calls (rounded: 5 points is 5, not 4.9999999)
    gap0 = round(abs(d0) * 100, 6)
    big = abs(mv) >= MIN_PTS[window] and abs(mv) >= MIN_SHARE * gap0
    side0 = "put" if d0 < 0 else "call"
    # dropped off because the skew faded inside this window: it still passed on the baseline evening
    faded_now = "skew_faded" in (now.get("reason") or "") and b.get("passes") is True
    out = []
    if big:
        toward = "call" if mv > 0 else "put"
        if toward == side0:
            if (d1 < 0) == (d0 < 0):
                out.append(side0 + "_build")
        else:
            if (d1 * 100 if side0 == "put" else -d1 * 100) >= FLIP_PTS:
                out.append("flipped")
            elif (d1 < 0) == (d0 < 0) or faded_now:
                out.append(side0 + "_fade")
    elif mv and ("call" if mv > 0 else "put") != side0 and faded_now and (d1 < 0) == (d0 < 0):
        out.append(side0 + "_fade")                         # dropped off because the skew faded: a fade whatever the size
    dp, dc = round((now["put_iv"] - b["put_iv"]) * 100, 6), round((now["call_iv"] - b["call_iv"]) * 100, 6)
    if dp >= IV_JUMP_PTS and dc >= IV_JUMP_PTS and dp >= round(IV_JUMP_SHARE * b["put_iv"] * 100, 6) and dc >= round(IV_JUMP_SHARE * b["call_iv"] * 100, 6):
        out.append("iv_jump")
    r0, r1 = _pcr_oi(b), _pcr_oi(now)
    pc = round(r1 / r0, 6) if r0 and r1 else None
    if pc is not None and pc >= PC_UP:
        out.append("pc_rising")
    elif pc is not None and pc <= PC_DOWN:
        out.append("pc_falling")
    if not out:
        return []
    legs = [n for n, x in (("put IV", dp), ("call IV", dc)) if abs(x) >= LEG_PTS]
    leg = "both" if len(legs) == 2 else legs[0] if legs else ("put IV" if abs(dp) >= abs(dc) else "call IV")
    po, co = legs_out(now.get("spot"), p["put_strike"], p["call_strike"])
    earn = [r for r in reports if b["date"] < r <= evening]
    dte = (date.fromisoformat(p["expiry"]) - date.fromisoformat(evening)).days
    base = {"pair_id": p["id"], "ticker": p["ticker"], "expiry": p["expiry"], "dte": dte, "put_strike": p["put_strike"],
            "call_strike": p["call_strike"], "side_day1": p["side"], "first_date": p["first_date"], "window": window,
            "base_date": b["date"], "evening": evening, "evenings": p.get("evenings"),
            "then": {"iv_diff": d0, "put_iv": b["put_iv"], "call_iv": b["call_iv"], "pcr_oi": r0},
            "now": {"iv_diff": d1, "put_iv": now["put_iv"], "call_iv": now["call_iv"], "pcr_oi": r1, "spot": now.get("spot"),
                    "passes": now.get("passes"), "reason": now.get("reason")},
            "move_pts": round(mv, 2), "put_iv_pts": round(dp, 2), "call_iv_pts": round(dc, 2), "leg": leg,
            "pc_change": None if pc is None else round(pc - 1, 4),
            "uneven": po is not None and abs(po - co) > UNEVEN_PTS, "earnings": earn[-1] if earn else None,
            "rules_version": RULES_VERSION}
    iv_fired, pc_fired = any(KIND.get(s) != "pc" for s in out), any(KIND.get(s) == "pc" for s in out)
    res = []
    for s in out:
        direction = DIRECTION.get(s) if s != "flipped" else ("call" if side0 == "put" else "put")
        res.append({**base, "signal": s, "label": LABEL[s], "direction": direction, "kind": KIND.get(s, "iv"),
                    "sentence": sentence(base, s, iv_fired, pc_fired)})
    return res


def sentence(g: dict, s: str, iv_fired: bool, pc_fired: bool) -> str:
    """One plain sentence from the numbers (code, never Claude)."""
    exp = _fmt_day(g["expiry"])
    when = WINDOW_WORDS[g["window"]].format(d=_fmt_day(g["base_date"]))
    t, n = g["then"], g["now"]
    gap = f"gap {_signed(t['iv_diff'] * 100)} → {_signed(n['iv_diff'] * 100)} points"
    pcs = (f"P/C (open interest) {t['pcr_oi']:.1f} → {n['pcr_oi']:.1f}" if t["pcr_oi"] and n["pcr_oi"] else "")
    lead = {
        "put_build": f"{exp} puts got dearer relative to calls",
        "call_build": f"{exp} calls got dearer relative to puts",
        "put_fade": f"{exp} put premium eased",
        "call_fade": f"{exp} call premium eased",
        "flipped": f"{exp} pair flipped to {'calls' if n['iv_diff'] > 0 else 'puts'}",
        "iv_jump": f"{exp} puts and calls both got dearer (put IV {t['put_iv'] * 100:.0f}% → {n['put_iv'] * 100:.0f}%, "
                   f"call IV {t['call_iv'] * 100:.0f}% → {n['call_iv'] * 100:.0f}%)",
        "pc_rising": f"{exp} open interest tilted toward puts",
        "pc_falling": f"{exp} open interest tilted toward calls",
    }[s]
    legw = {"both": "both legs moved", "put IV": "the put leg moved", "call IV": "the call leg moved"}[g["leg"]]
    if s == "iv_jump":
        txt = lead
    elif KIND.get(s) == "pc":
        txt = f"{lead}: {pcs}, " + (gap if iv_fired else "IV diff little changed")
    else:
        txt = f"{lead}: {gap}" + (f", {pcs}" + ("" if pc_fired else " (little changed)") if pcs else "") + f"; {legw}"
    return f"{txt}, {when}."


def compute(inp: dict) -> list:
    """Every fired signal on the evening of `inp` (db.wing_change_inputs), all windows."""
    ev = inp.get("evening")
    if not ev:
        return []
    reports = inp.get("reports") or {}
    fired = []
    for p in inp.get("pairs") or []:
        now = p.get("now")
        if not now or now.get("passes") is None or now.get("iv_diff") is None:
            continue                                        # missing quote: never a signal
        reason = now.get("reason") or ""
        if "thin_volume" in reason or "thin_oi" in reason:
            continue                                        # thin trading: never a signal
        if (date.fromisoformat(p["expiry"]) - date.fromisoformat(ev)).days <= MIN_DTE:
            continue
        if not all(_num(now.get(k)) for k in ("put_iv", "call_iv")):
            continue
        for w in WINDOWS:
            b = (p.get("base") or {}).get(w)
            if not b or b.get("expiry_rule") != now.get("expiry_rule") or not all(_num(b.get(k)) for k in ("iv_diff", "put_iv", "call_iv")):
                continue                                    # no baseline, another expiry rule, or no quote then
            if "thin_volume" in (b.get("reason") or "") or "thin_oi" in (b.get("reason") or ""):
                continue                                    # thin trading then: never compared either
            fired += _pair_signals(p, w, b, ev, reports.get(p["ticker"], []))
    # uneven legs: kept only when the same signal fired in that window on an equidistant pair of the stock
    even = {(g["ticker"], g["window"], g["signal"]) for g in fired if not g["uneven"]}
    return [g for g in fired if not g["uneven"] or (g["ticker"], g["window"], g["signal"]) in even]
