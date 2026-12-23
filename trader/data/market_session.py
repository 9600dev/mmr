"""Which minutes of the clock an instrument is actually tradeable in.

WHY THIS EXISTS
    The live runtime built OHLCV bars out of any tick it received and dispatched
    them to strategies, with nothing anywhere asking whether the exchange was
    open. ``normalize_ticker`` falls back to the bid/ask MIDPOINT when there is
    no trade price, so an out-of-hours quote carries a non-NaN close, forms a
    bar in ``resample_ticks_to_bars`` (which drops only NaN-close bars), and is
    handed to ``strategy.on_prices`` as if it were market data.

    Observed 2026-07-26: three quote ticks for WDS at 11:45 PDT on a SUNDAY —
    the ASX shut since Friday — produced a dispatched bar and dropped the
    pulse's ``bar_age_s`` from 218,093s to 263s. See AUDIT_ROADMAP G8.

EXTENDED HOURS ARE IN-SESSION, DELIBERATELY
    This is NOT an RTH filter. US pre/post-market bars must reach strategies:
    the 1-min history the roster was validated on spans 04:00-20:00 ET, and 23%
    of GOOGL's stored 1-min bars have zero volume — those ARE the extended-hours
    minutes (0% zero-volume inside RTH, 42-54% outside it). Filtering to RTH, or
    to bars containing a trade, would silently change the series every US
    strategy computes on.

WHY pandas_market_calendars AND NOT exchange_calendars
    ``exchange_calendars`` (already a dependency, used by the data service and
    the sweep freshness guard) models REGULAR hours only. Verified on 4.13.1:
    ``XNYS`` reports open=09:30 close=16:00, ``ExchangeCalendar`` has no
    ``market_times`` attribute, and no file in the package mentions pre/post
    market at all. It is the right tool for "is this a trading day" and the
    wrong one for this question.

    ``pandas_market_calendars`` models it directly — NYSE/NASDAQ carry ``pre``
    (04:00 ET) and ``post`` (20:00 ET) alongside open/close, plus break
    start/end for the venues with a lunch break. Cross-checked against our own
    stored history, and it agrees exactly on both venues we trade:
      * NYSE 2026-07-24 → pre 08:00 UTC, post 24:00 UTC. GOOGL's stored 1-min
        bars run 08:00-23:59 UTC. Exact match.
      * ASX 2026-07-24 → open 00:00 UTC, close 06:10 UTC (the closing auction
        is included). WDS's last real bar is the 06:10 UTC auction print.
        Exact match.

FAIL OPEN, ON PURPOSE
    An unknown venue, an unparseable timestamp, or a calendar lookup that raises
    all resolve to IN-SESSION. The bug this guards against costs a slightly
    polluted moving average; the failure mode of guarding too eagerly is a
    strategy silently starved of bars, which costs trades. Those are not
    symmetric, so the uncertain answer is the permissive one — and it is logged
    once per venue so the gap is visible rather than assumed.
"""

from __future__ import annotations

import datetime as dt
import math
import threading

from typing import Any, Dict, NamedTuple, Optional, Tuple

import pandas as pd

from trader.common.logging_helper import setup_logging

logging = setup_logging(module_name='market_session')


# IB exchange / primaryExchange codes → pandas_market_calendars names.
# IB reports the listing venue (ARCA, BATS, NYSE, NASDAQ, ...) while the
# calendar is per-market, so several codes collapse onto one calendar.
_EXCHANGE_CALENDARS: Dict[str, str] = {
    # United States — all share the NYSE session incl. 04:00-20:00 ET extended
    'NYSE': 'NYSE', 'NASDAQ': 'NASDAQ', 'NASDAQ.NMS': 'NASDAQ', 'ARCA': 'NYSE',
    'AMEX': 'NYSE', 'BATS': 'NYSE', 'IEX': 'NYSE', 'ISLAND': 'NASDAQ',
    'PINK': 'NYSE', 'SMART': 'NYSE', 'NYSENAT': 'NYSE',
    # Australia — ASX (pmc's 'ASX' closes 16:10, i.e. it includes the auction)
    'ASX': 'ASX',
    # Rest of the venues the scanners/universes can reach
    # IB's 'TSE' is TORONTO; Tokyo is 'TSEJ'. 'TSE' was mapped to Tokyo here,
    # which is not a fail-open gap but a wrong answer: a Toronto listing's bars
    # were judged against Tokyo's session and suppressed all day.
    'TSEJ': 'XTKS', 'JPX': 'JPX',
    'SEHK': 'HKEX', 'HKFE': 'HKEX',
    'LSE': 'LSE', 'LSEETF': 'LSE',
    'IBIS': 'XFRA', 'FWB': 'XFRA', 'SBF': 'XPAR', 'AEB': 'XAMS',
    'EBS': 'SIX', 'VSE': 'XWBO', 'BVME': 'XMIL', 'BM': 'XMAD',
    'TSE': 'TSX', 'TSX': 'TSX', 'VENTURE': 'TSXV',
    'SGX': 'XSES', 'NSE': 'NSE', 'BSE': 'XBOM',
    'KSE': 'XKRX', 'TASE': 'TASE', 'JSE': 'XJSE',
}

# Instruments that trade around the clock — no session gate applies.
_ALWAYS_OPEN_SEC_TYPES = frozenset({'CASH', 'CRYPTO'})

Window = Tuple[pd.Timestamp, pd.Timestamp]


class SessionLookup(NamedTuple):
    """Tri-state answer, because two-state was silently fail-CLOSED.

    ``window is None`` is ambiguous on its own: it means both "the venue is
    legitimately shut that day" and "we could not find out". The first must
    suppress a bar; the second must NOT, per this module's stated policy. With a
    bare ``Optional`` they collapsed, and mutation testing found the collapse —
    a calendar error logged "treating as open" and then returned False, which
    would have starved every strategy of bars from a single library exception.

    Same ``*_evaluable`` shape ``RiskInputs`` and ``PortfolioState`` use, and for
    the same reason: "could not read it" is not a value.
    """
    window: Optional[Window]
    evaluable: bool
    intervals: Tuple[Window, ...] = ()


_lock = threading.Lock()
_calendar_cache: Dict[str, object] = {}
_schedule_cache: Dict[Tuple[str, dt.date], SessionLookup] = {}
_warned_unknown: set = set()


def calendar_name_for(exchange: str, primary_exchange: str = '') -> Optional[str]:
    """Map IB venue codes to a calendar name. primaryExchange wins — `exchange`
    is frequently the routing destination (SMART), not the listing venue."""
    for code in (primary_exchange, exchange):
        key = str(code or '').strip().upper()
        if key in _EXCHANGE_CALENDARS:
            return _EXCHANGE_CALENDARS[key]
    return None


def _calendar(name: str):
    with _lock:
        if name not in _calendar_cache:
            import pandas_market_calendars as mcal
            _calendar_cache[name] = mcal.get_calendar(name)
        return _calendar_cache[name]


def _utc_stamps(row, columns, names) -> list:
    """UTC timestamps for whichever of *names* the schedule actually has.

    Venues without extended hours simply have no ``pre``/``post`` column, and a
    column can hold NaT on an irregular day — both are skipped rather than
    assumed, so a half-populated row degrades to the regular window instead of
    poisoning the comparison with NaT.
    """
    out = []
    for name in names:
        if name not in columns:
            continue
        value = row[name]
        if value is None or pd.isna(value):
            continue
        stamp = pd.Timestamp(value)
        if not isinstance(stamp, pd.Timestamp):   # NaT is not a Timestamp
            continue
        out.append(stamp.tz_convert('UTC') if stamp.tz is not None
                   else stamp.tz_localize('UTC'))
    return out


def session_window(calendar_name: str, day: dt.date) -> SessionLookup:
    """The full tradeable window (UTC) for *day*, extended hours INCLUDED.

    ``SessionLookup(window=None, evaluable=True)`` = the venue has no session
    that day (weekend, holiday) — a bar then really is out of session.
    ``evaluable=False`` = the lookup failed and the caller must fail OPEN.

    Successful lookups are cached per (calendar, day); FAILURES ARE NOT. Caching
    an error would pin that day to the wrong answer for the life of the process,
    turning one transient exception into a permanent outage for that instrument.
    """
    key = (calendar_name, day)
    with _lock:
        if key in _schedule_cache:
            return _schedule_cache[key]
    window: Optional[Window] = None
    intervals: Tuple[Window, ...] = ()
    try:
        cal = _calendar(calendar_name)
        stamp = day.isoformat()
        # market_times='all' adds pre/post where the venue has them; venues
        # without extended hours simply return open/close.
        sched = cal.schedule(start_date=stamp, end_date=stamp, market_times='all')
        if len(sched):
            row = sched.iloc[0]
            starts = _utc_stamps(row, sched.columns, ('pre', 'market_open'))
            ends = _utc_stamps(row, sched.columns, ('post', 'market_close'))
            if not starts or not ends:
                # A session row we cannot read is not evidence of a closed
                # market — do not cache it and do not suppress on it.
                logging.warning(
                    'market_session: %s has a session on %s but no readable '
                    'open/close (%s) — treating as open', calendar_name, day,
                    list(sched.columns))
                return SessionLookup(None, False)
            window = (min(starts), max(ends))
            intervals = (window,)
            break_starts = _utc_stamps(row, sched.columns, ('break_start',))
            break_ends = _utc_stamps(row, sched.columns, ('break_end',))
            if break_starts and break_ends:
                pause_start, pause_end = break_starts[0], break_ends[0]
                if window[0] <= pause_start < pause_end <= window[1]:
                    intervals = ((window[0], pause_start), (pause_end, window[1]))
    except Exception as ex:
        logging.warning(
            'market_session: could not read %s schedule for %s (%s) — treating '
            'as open, NOT caching', calendar_name, day, ex)
        return SessionLookup(None, False)
    lookup = SessionLookup(window, True, intervals)
    with _lock:
        _schedule_cache[key] = lookup
    return lookup


def session_intervals(calendar_name: str, day: dt.date) -> SessionLookup:
    """Session envelope and tradable intervals; lunch breaks are excluded.

    Internal interval ends are exclusive; the final session close is inclusive
    to preserve exchange closing-auction prints. ``window`` remains the outer
    envelope for consumers that only need the session date/open/close.
    """
    return session_window(calendar_name, day)


def in_session(
    ts,
    exchange: str,
    primary_exchange: str = '',
    sec_type: str = '',
) -> bool:
    """Is *ts* inside the venue's tradeable window, extended hours included?

    FAILS OPEN. An unmapped venue, an unreadable timestamp or a calendar error
    all return True: starving a strategy of real bars is worse than admitting a
    few synthetic ones (see the module docstring).
    """
    if str(sec_type or '').strip().upper() in _ALWAYS_OPEN_SEC_TYPES:
        return True

    name = calendar_name_for(exchange, primary_exchange)
    if name is None:
        key = f'{primary_exchange}/{exchange}'
        with _lock:
            first_time = key not in _warned_unknown
            _warned_unknown.add(key)
        if first_time:
            logging.warning(
                'market_session: no calendar mapped for exchange %r (primary %r) — '
                'bars for it are NOT session-gated. Add it to _EXCHANGE_CALENDARS.',
                exchange, primary_exchange)
        return True

    try:
        stamp = pd.Timestamp(ts)
        # pd.Timestamp(None) is NaT — it does NOT raise. Without this check the
        # NaT flows on, every schedule lookup fails, and the function returns
        # False: fail CLOSED, the exact opposite of the documented policy.
        # Caught by tests/test_market_session.py, not by reading the code.
        if stamp is pd.NaT or pd.isna(stamp):
            return True
        stamp = stamp.tz_localize('UTC') if stamp.tz is None else stamp.tz_convert('UTC')
    except Exception:
        return True

    # A session can straddle UTC midnight in both directions (NYSE post-market
    # ends at 00:00 UTC the NEXT day; the ASX session starts at 00:00 UTC on the
    # session date). Check the neighbouring days too rather than assuming the
    # UTC date and the session date agree.
    day = stamp.date()
    if not isinstance(day, dt.date):        # NaT.date() is NaT, not a date
        return True

    # A session can straddle UTC midnight in both directions (NYSE post-market
    # ends at 00:00 UTC the NEXT day; the ASX session starts at 00:00 UTC on the
    # session date), so check the neighbouring days rather than assuming the UTC
    # date and the session date agree.
    unevaluable = False
    for offset in (-1, 0, 1):
        lookup = session_window(name, day + dt.timedelta(days=offset))
        if not lookup.evaluable:
            unevaluable = True
            continue
        intervals = lookup.intervals or ((lookup.window,) if lookup.window else ())
        for start, end in intervals:
            if start <= stamp < end or (lookup.window and stamp == end == lookup.window[1]):
                return True
    if unevaluable:
        # Every relevant day answered "unknown" — fail OPEN. Returning False
        # here is what the two-state version did, and it would have suppressed
        # every bar for this instrument off one library exception.
        return True
    return False


# ---------------------------------------------------------------------------
# The US overnight session (23x5, since 2026-12-06)
# ---------------------------------------------------------------------------
#
# US equities trade 23 hours a day, five days a week: the overnight session
# runs 21:00-04:00 ET (the week opens Sunday 21:00), then pre-market, the
# regular session and post-market to 20:00. The calendars here know pre- and
# post-market and nothing of the overnight session, which is exactly what the
# rule below needs: "outside the extended session" IS "the overnight session,
# or nothing at all until it opens".
#
# Measured on the paper gateway (10.53.1b), 2026-12-08 21:15 ET:
#   * a LIMIT order with the outside-regular-hours attribute placed then
#     FILLED AT ONCE (marketable buy of F). Before 23x5 it rested until the
#     04:00 pre-market;
#   * the book is thin and jumps: F was quoted 11.77 / 11.80 and, a minute
#     later, 11.68 / 12.55. A marketable limit priced off such a quote pays it;
#   * a MARKET order was HELD ("will not be placed at the exchange until
#     2026-12-09 09:30:00 US/Eastern") and a STOP did not trigger, even placed
#     through the market: IB ignores the attribute for both (warning 2109).
# So the only order MMR sends that trades overnight is a limit order with the
# attribute set, and the only one of those that needs asking for is an OPEN.

_OVERNIGHT_CALENDARS = frozenset({'NYSE', 'NASDAQ'})


def _in_extended_session(instant, calendar_name: str) -> Optional[bool]:
    """Is ``instant`` inside the venue's session, extended hours included?
    None when the instant or the calendar cannot be read (``in_session`` gives
    that case as True, which is right for bars and wrong for an order)."""
    try:
        stamp = pd.Timestamp(instant)
        if stamp is pd.NaT or pd.isna(stamp):
            return None
        stamp = stamp.tz_localize('UTC') if stamp.tz is None else stamp.tz_convert('UTC')
    except Exception:
        return None
    day = stamp.date()
    if not isinstance(day, dt.date):        # NaT.date() is NaT, not a date
        return None
    unknown = False
    for offset in (-1, 0, 1):
        lookup = session_window(calendar_name, day + dt.timedelta(days=offset))
        if not lookup.evaluable:
            unknown = True
            continue
        intervals = lookup.intervals or ((lookup.window,) if lookup.window else ())
        for start, end in intervals:
            if start <= stamp < end:
                return True
    return None if unknown else False


# pandas_market_calendars' own model of the 23x5 week: per trading day an
# `overnight` start (21:00 ET the evening before, Sunday for Monday) and an
# `overnight_close` (03:55 ET), from the session of Monday 2026-12-07. Before
# that date - and on no trading day - there is no overnight session.
_OVERNIGHT_SCHEDULE = 'NASDAQ_23_5'
_overnight_cache: Dict[dt.date, SessionLookup] = {}


def overnight_window(day: dt.date) -> SessionLookup:
    """The US overnight session that belongs to trading day *day* (UTC), with
    ``session_window``'s three answers: a window, no such session
    (``window=None, evaluable=True``), or could not find out. A failure is not
    cached."""
    with _lock:
        if day in _overnight_cache:
            return _overnight_cache[day]
    window: Optional[Window] = None
    try:
        stamp = day.isoformat()
        sched = _calendar(_OVERNIGHT_SCHEDULE).schedule(start_date=stamp, end_date=stamp, market_times='all')
        if len(sched):
            row = sched.iloc[0]
            starts = _utc_stamps(row, sched.columns, ('overnight',))
            ends = _utc_stamps(row, sched.columns, ('overnight_close',))
            if not starts or not ends:
                return SessionLookup(None, False)
            if starts[0] < ends[0]:
                window = (starts[0], ends[0])
    except Exception as ex:
        logging.warning('market_session: could not read the overnight schedule for %s (%s)', day, ex)
        return SessionLookup(None, False)
    lookup = SessionLookup(window, True, (window,) if window else ())
    with _lock:
        _overnight_cache[day] = lookup
    return lookup


def in_overnight_session(instant, calendar_name: Optional[str]) -> Optional[bool]:
    """Is *instant* inside the US overnight session (21:00-03:55 ET before a
    trading day)? False for a venue that has none; None when the instant or
    the schedule cannot be read.

    Not a bar gate and not an order rule: bars are still dispatched only in
    the extended session, and what an order may do overnight is
    ``overnight_open_refusal`` / ``market_order_hold``. This answers "is this
    instrument trading right now", for the commands that say so.
    """
    if calendar_name not in _OVERNIGHT_CALENDARS:
        return False
    try:
        stamp = pd.Timestamp(instant)
        if stamp is pd.NaT or pd.isna(stamp):
            return None
        stamp = stamp.tz_localize('UTC') if stamp.tz is None else stamp.tz_convert('UTC')
    except Exception:
        return None
    day = stamp.date()
    if not isinstance(day, dt.date):        # NaT.date() is NaT, not a date
        return None
    unknown = False
    # 21:00 New York is 01:00 or 02:00 UTC on the trading day itself; the
    # neighbours are read too so the answer does not rest on that arithmetic.
    for offset in (-1, 0, 1):
        lookup = overnight_window(day + dt.timedelta(days=offset))
        if not lookup.evaluable:
            unknown = True
        elif lookup.window and lookup.window[0] <= stamp < lookup.window[1]:
            return True
    return None if unknown else False


REGULAR, EXTENDED, OVERNIGHT, CLOSED = 'regular', 'extended', 'overnight', 'closed'


def session_phase(instant, calendar_name: Optional[str]) -> Optional[str]:
    """Which part of the venue's day *instant* falls in: ``regular``,
    ``extended`` (pre- or post-market), ``overnight`` (US, since 23x5) or
    ``closed``. None when it cannot be said."""
    if not calendar_name:
        return None
    extended = _in_extended_session(instant, calendar_name)
    if extended is None:
        return None
    if extended:
        regular = in_regular_session(instant, calendar_name)
        if regular is None:
            return None
        return REGULAR if regular else EXTENDED
    overnight = in_overnight_session(instant, calendar_name)
    if overnight is None:
        return None
    return OVERNIGHT if overnight else CLOSED


def overnight_open_refusal(order_at, order_type: str, outside_rth: bool, exchange: str,
                           primary_exchange: str = '', sec_type: str = '',
                           allow_overnight: bool = False) -> Optional[str]:
    """Why an OPENING limit order must not go out at ``order_at`` as it
    stands - or None.

    An order with the outside-regular-hours attribute placed while the venue's
    regular and extended sessions are closed is live at once in the overnight
    session (or, at a weekend, from the moment that session opens): limit-only,
    thin, and a marketable limit fills immediately at whatever is offered. That
    is an opening the caller has to ask for (``allow_overnight``; the CLI's
    ``--overnight``), or avoid (``outside_rth=False``; ``--no-outside-rth``,
    which rests the order until the regular session).

    The caller applies this to OPENS only, after exit classification: an exit
    is never refused, and an exit limit filling overnight at its price is what
    it was placed for. Because it guards opens it fails CLOSED - an instant or
    a calendar that cannot be read refuses, with the same two ways out. Not
    under the rule: a venue with no overnight session or no calendar here, an
    instrument that is not a stock, and every order type but LIMIT (IB holds
    market and stop orders for the regular session whatever the attribute).
    """
    if allow_overnight or not outside_rth:
        return None
    if str(order_type or '').strip().upper() not in ('LIMIT', 'LMT'):
        return None
    if str(sec_type or '').strip().upper() not in ('STK', 'ETF', ''):
        return None
    name = calendar_name_for(exchange, primary_exchange)
    if name not in _OVERNIGHT_CALENDARS:
        return None
    inside = _in_extended_session(order_at, name)
    if inside is True:
        return None
    ways_out = ('allow_overnight (`--overnight`) sends it as it is; outside_rth=False '
                '(`--no-outside-rth`) rests it until the regular session opens')
    if inside is None:
        return (f'cannot tell whether the {name} extended session is open (the instant or the calendar is '
                f'unreadable), and outside it this limit order trades in the overnight session - refusing '
                f'the open (fail-closed). {ways_out}')
    return (f'the {name} regular and extended sessions are closed: with the outside-regular-hours attribute '
            f'this limit order is live in the overnight session (limit-only, thin books) and fills at once '
            f'if it is marketable. {ways_out}')


def market_order_hold(order_at, exchange: str, primary_exchange: str = '', sec_type: str = '') -> Optional[str]:
    """What happens to a MARKET order sent at ``order_at``, when that is not
    "it trades now": the venue's regular session is closed and IB holds the
    order for its next open (measured 2026-12-08: sent 21:15 ET, "will not be
    placed at the exchange until 09:30"). None when the session is open, when
    the venue has no calendar here, or when the answer cannot be read - this
    is information for an operator, not a gate, so it says nothing it does not
    know."""
    name = order_calendar(exchange, primary_exchange, sec_type)
    if not name:
        return None
    inside, why = _judge_regular(order_at, name)
    if inside is None or inside:
        return None
    return (f'{why}. A limit order can trade before that (extended hours, and the overnight session for US '
            f'stocks): state `--limit PRICE` in place of `--market`')


def session_bar_mask(index: pd.DatetimeIndex, calendar_name: str):
    """Which bars of an INTRADAY series a strategy is shown: a boolean array,
    True where the bar is stamped inside the venue's session (extended hours
    included, lunch breaks excluded, the final close inclusive).

    This is ``in_session`` for a whole frame, and it is the ONE rule: the live
    runtime applies it to every frame it hands a strategy (history half
    included) and, since 2026-12-09, the backtester applies it to the bars it
    replays under live semantics. Before that the backtester replayed whatever
    was stored - and the store holds bars the live path never shows a
    strategy: the US overnight session (IB's 1-minute history includes it
    since 23x5; 605 of PLTR's 5,311 December bars) and, on the ASX, the 09:59
    opening-auction bar every day.

    A day whose calendar cannot be read keeps its bars (fail open, as for live
    dispatch). ``index`` must be timezone-aware; daily bars carry session
    labels, not instants, and are not for this function.
    """
    if index.tz is None:
        raise ValueError('session_bar_mask needs a timezone-aware index')
    keep = pd.Series(False, index=index)
    days = set(index.date)
    # A session can start on the previous UTC day (ASX) or end on the next one
    # (New York's post-market), so the neighbours are consulted too.
    days |= {day + dt.timedelta(days=offset) for day in list(days) for offset in (-1, 1)}
    for day in sorted(days):
        lookup = session_intervals(calendar_name, day)
        if not lookup.evaluable:
            keep |= index.date == day
        elif lookup.window:
            intervals = lookup.intervals or (lookup.window,)
            for start, end in intervals:
                mask = (index >= start) & (index <= end)
                if end != lookup.window[1]:
                    mask &= index < end
                keep |= mask
    return keep.to_numpy()


def early_close(calendar_name: str, day: dt.date) -> Optional[pd.Timestamp]:
    """The regular-session close (UTC) on *day* IF the venue closes early then.

    ``None`` means an ordinary session or no session at all. A lookup that
    fails RAISES: this answers "is today unusual?", and "could not find out" is
    not "no" (the same reason ``SessionLookup`` is tri-state).

    The strategies carry their own session close (16:00 for a US class), which
    is exactly what an early close breaks: an entry after 13:00 was held by IB
    until the next session and an end-of-day flatten fired three hours late
    (AUDIT_2026-11-14 B3.5). ``mmr verify`` / ``mmr preflight`` use this to
    announce the day, and :func:`early_close_shift` / :func:`close_by_on` use
    it to move a close-by time (the executor and the backtester).
    """
    calendar: Any = _calendar(calendar_name)
    stamp = day.isoformat()
    schedule = calendar.schedule(start_date=stamp, end_date=stamp)
    if not len(schedule):
        return None
    early = calendar.early_closes(schedule)
    if not len(early):
        return None
    close = pd.Timestamp(early.iloc[0]['market_close'])
    if not isinstance(close, pd.Timestamp) or pd.isna(close):      # NaT is not a Timestamp
        raise ValueError(f'{calendar_name} reports an early close on {day} with no readable time')
    return close.tz_localize('UTC') if close.tz is None else close.tz_convert('UTC')


# ---------------------------------------------------------------------------
# The REGULAR session: where a market order actually executes.
#
# Everything above is about which bars a strategy may SEE, and deliberately
# includes extended hours. An order is a different question. IB holds a market
# order sent outside the regular session until the next one opens: an entry
# decided on Friday's 15:59 bar, or at 13:30 on a 13:00-close day, fills on
# Monday morning on a signal nobody would still act on, and a 15:45 flatten on
# that half day fires three hours after the close (AUDIT_2026-11-14 B1.11 /
# B3.5). The two helpers below are what the executor and the backtester use to
# refuse the first and move the second.
# ---------------------------------------------------------------------------

_regular_cache: Dict[Tuple[str, dt.date], SessionLookup] = {}


def regular_session(calendar_name: str, day: dt.date) -> SessionLookup:
    """The regular trading intervals (UTC) on *day*: no pre- or post-market, a
    lunch break excluded, an early close as early as it is.

    Same tri-state as :func:`session_window`: ``window=None, evaluable=True``
    is a day with no session; ``evaluable=False`` is a lookup that failed (and
    is not cached).
    """
    key = (calendar_name, day)
    with _lock:
        if key in _regular_cache:
            return _regular_cache[key]
    try:
        calendar: Any = _calendar(calendar_name)
        stamp = day.isoformat()
        schedule = calendar.schedule(start_date=stamp, end_date=stamp)
        window: Optional[Window] = None
        intervals: Tuple[Window, ...] = ()
        if len(schedule):
            row = schedule.iloc[0]
            opens = _utc_stamps(row, schedule.columns, ('market_open',))
            closes = _utc_stamps(row, schedule.columns, ('market_close',))
            if not opens or not closes or not opens[0] < closes[0]:
                raise ValueError(f'unreadable regular hours in {list(schedule.columns)}')
            window = (opens[0], closes[0])
            intervals = (window,)
            pause_starts = _utc_stamps(row, schedule.columns, ('break_start',))
            pause_ends = _utc_stamps(row, schedule.columns, ('break_end',))
            if pause_starts and pause_ends and window[0] < pause_starts[0] < pause_ends[0] < window[1]:
                intervals = ((window[0], pause_starts[0]), (pause_ends[0], window[1]))
    except Exception as ex:
        logging.warning('market_session: could not read the regular %s session for %s (%s) — NOT caching',
                        calendar_name, day, ex)
        return SessionLookup(None, False)
    lookup = SessionLookup(window, True, intervals)
    with _lock:
        _regular_cache[key] = lookup
    return lookup


def _judge_regular(order_at, calendar_name: str) -> Tuple[Optional[bool], str]:
    """(inside?, why not). ``None`` = could not be determined; the text then
    says what failed. One judgement behind both readings below, so "refuse an
    open" and "an exit waits" can never disagree about where the session is."""
    try:
        instant = pd.Timestamp(order_at)
        if not isinstance(instant, pd.Timestamp) or pd.isna(instant):
            raise ValueError('no timestamp')
        zone = getattr(_calendar(calendar_name), 'tz')
        instant = instant.tz_localize(zone) if instant.tz is None else instant
        instant = instant.tz_convert('UTC')
        local = instant.tz_convert(zone)
    except Exception as ex:
        return None, f'regular session not evaluable for {calendar_name} ({type(ex).__name__}: {ex})'
    day = local.date()
    lookup = regular_session(calendar_name, day)
    if not lookup.evaluable:
        return None, f'regular session not evaluable for {calendar_name} on {day}'
    if lookup.window is None:
        return False, (f'{calendar_name} has no regular session on {day}: '
                       f'a market order sent now is held until the next one')
    for start, end in lookup.intervals:
        if start <= instant < end:
            return True, ''
    opening, closing = lookup.window
    at = f'{local:%H:%M} {zone}'
    if instant < opening:
        return False, (f'{calendar_name} regular session has not opened ({opening.tz_convert(zone):%H:%M}); '
                       f'a market order sent at {at} is held until it does')
    if instant >= closing:
        return False, (f'{calendar_name} regular session closed at {closing.tz_convert(zone):%H:%M}; '
                       f'a market order sent at {at} is held until the next session')
    return False, f'{calendar_name} is in its trading break at {at}; a market order sent now is held until it ends'


def regular_session_refusal(order_at, calendar_name: Optional[str]) -> Optional[str]:
    """Why a market order sent at *order_at* would NOT execute in the venue's
    regular session — or None when it would.

    ``order_at`` is the instant the order goes out: for a bar-driven decision,
    the END of the bar (a 15:59 one-minute bar is acted on at 16:00:00, which
    is the close). The session is half-open, ``open <= order_at < close``, and
    a lunch break is outside it.

    ``calendar_name`` empty/None means the venue has no calendar here (an
    unmapped exchange, or an instrument that trades round the clock): the rule
    does not apply and the answer is None. Every other uncertainty is a refusal
    — an unreadable instant, a calendar that cannot answer — because this
    guards OPENS only, where refusing is the benign direction.

    A timestamp WITHOUT a zone is read as the venue's own wall clock, the
    reading the other time-of-day rules already give it (``check_time_exit``
    takes ``bar_ts.time()``; the backtester treats a naive frame as session
    wall time). The live runtime always supplies an aware instant.
    """
    if not calendar_name:
        return None
    inside, why = _judge_regular(order_at, calendar_name)
    if inside is None:
        return f'{why} — refusing to open (fail-closed)'
    return None if inside else why


def in_regular_session(instant, calendar_name: Optional[str]) -> Optional[bool]:
    """Is *instant* inside the venue's regular session? ``None`` when that
    cannot be said: no calendar for the venue, an unreadable instant, a
    calendar that cannot answer.

    The three-valued reading of the judgement :func:`regular_session_refusal`
    makes, for callers that must NOT turn "unknown" into "outside" — an exit
    is delayed only by a session known to be shut.
    """
    if not calendar_name:
        return None
    return _judge_regular(instant, calendar_name)[0]


# IB routing destinations: where an order is SENT, not where the instrument is
# listed. `_EXCHANGE_CALENDARS` maps SMART to the NYSE session so that bar
# gating has a default (and fails open); an order rule that refuses must not
# guess a listing from a router — an ASX name routed SMART is not on New York
# hours.
_ROUTERS = frozenset({'SMART', 'IBKRATS', 'BEST'})


def listing_calendar(exchange: str, primary_exchange: str = '') -> Optional[str]:
    """The session calendar of the venue an instrument is LISTED on, or None
    when only a routing destination is known or the venue is not mapped."""
    for code in (primary_exchange, exchange):
        key = str(code or '').strip().upper()
        if key and key not in _ROUTERS and key in _EXCHANGE_CALENDARS:
            return _EXCHANGE_CALENDARS[key]
    return None


def order_calendar(exchange: str, primary_exchange: str = '', sec_type: str = '') -> Optional[str]:
    """The calendar an ORDER for this instrument is judged on, or None when the
    regular-session rules do not apply to it: an instrument that trades round
    the clock (``CASH`` / ``CRYPTO``), or a listing venue that is unknown or
    has no calendar here."""
    if str(sec_type or '').strip().upper() in _ALWAYS_OPEN_SEC_TYPES:
        return None
    return listing_calendar(exchange, primary_exchange)


def bar_open_refusal(bar_ts, bar_seconds, calendar_name: Optional[str]) -> Optional[str]:
    """Why an OPEN decided on the bar starting at *bar_ts* could not execute
    in the regular session of *calendar_name* — or None.

    The order goes out when the bar completes, so the instant judged is
    ``bar_ts + bar_seconds`` (see :func:`regular_session_refusal`). A
    daily-or-slower bar is outside the rule (it is decided after the close by
    design and fills at the next open), and so is an instrument with no
    calendar (:func:`order_calendar`). An interval that is not a positive
    finite number is a refusal: without it there is no order instant.

    The live executor and the backtester both call this, with the same two
    numbers, which is what makes a validated entry one the executor will take.
    """
    try:
        seconds = float(bar_seconds)
    except (TypeError, ValueError):
        seconds = float('nan')
    if not math.isfinite(seconds) or seconds <= 0:
        return ('bar interval unknown — cannot tell when the order would be sent; '
                'refusing to open (fail-closed)')
    if seconds >= 86400:
        return None
    if not calendar_name:
        return None
    try:
        order_at = pd.Timestamp(bar_ts) + pd.Timedelta(seconds=seconds)
    except Exception as ex:
        return (f'regular session not evaluable for {calendar_name} ({type(ex).__name__}: {ex}) — '
                f'refusing to open (fail-closed)')
    return regular_session_refusal(order_at, calendar_name)


def intraday_open_refusal(bar_ts, bar_seconds, exchange: str, primary_exchange: str = '',
                          sec_type: str = '') -> Optional[str]:
    """:func:`bar_open_refusal` for an instrument named by its venue fields.

    A routing destination such as SMART is not a listing: with nothing else to
    go on the rule does not apply.
    """
    return bar_open_refusal(bar_ts, bar_seconds, order_calendar(exchange, primary_exchange, sec_type))


def send_open_refusal(sent_at, bar_seconds, exchange: str, primary_exchange: str = '',
                      sec_type: str = '') -> Optional[str]:
    """Why an OPEN that is SENT at *sent_at* could not execute in the regular
    session of the instrument's listing venue — or None.

    The second instant of the entry rule. :func:`intraday_open_refusal` judges
    the END of the signal bar, on the assumption that the bar is acted on as
    it completes; a bar is dispatched by the first tick AFTER it ends and may
    be up to the stale-bar budget old, so the instant the order really goes
    out is judged as well. Both must be inside the session.

    The same instruments as that rule, decided the same way and in the same
    order: an interval that is not a positive finite number is a refusal (the
    rule cannot be said not to apply); a daily-or-slower bar is outside it (it
    is decided after the close by design); so is an instrument with no order
    calendar (:func:`order_calendar`: ``CASH`` / ``CRYPTO``, a listing venue
    that is unknown or not mapped). Otherwise the answer is
    :func:`regular_session_refusal` for *sent_at*, which fails closed on an
    instant it cannot read and a calendar that cannot answer.

    Opens only. Nothing that reduces a position asks this.
    """
    try:
        seconds = float(bar_seconds)
    except (TypeError, ValueError):
        seconds = float('nan')
    if not math.isfinite(seconds) or seconds <= 0:
        return ('bar interval unknown — cannot tell whether the regular-session rule applies to this entry; '
                'refusing to open (fail-closed)')
    if seconds >= 86400:
        return None
    calendar_name = order_calendar(exchange, primary_exchange, sec_type)
    if not calendar_name:
        return None
    return regular_session_refusal(sent_at, calendar_name)


_early_shift_cache: Dict[Tuple[str, dt.date], dt.timedelta] = {}


def early_close_shift(calendar_name: str, day: dt.date) -> dt.timedelta:
    """How much earlier than usual the venue's regular session ends on *day*:
    three hours for a 13:00 New York close, zero on an ordinary day and on a
    day with no session. Never negative.

    A calendar that cannot answer RAISES (and nothing is remembered); an
    answer is remembered, because the backtester asks once per bar.
    """
    key = (calendar_name, day)
    with _lock:
        if key in _early_shift_cache:
            return _early_shift_cache[key]
    shift = dt.timedelta(0)
    actual = early_close(calendar_name, day)
    if actual is not None:
        calendar: Any = _calendar(calendar_name)
        usual: dt.time = calendar.close_time
        # Wall-clock arithmetic in the venue's own zone: both closes are on `day`.
        usual_at = dt.datetime.combine(day, usual.replace(tzinfo=None))
        actual_at = actual.tz_convert(calendar.tz).to_pydatetime().replace(tzinfo=None)
        shift = max(usual_at - actual_at, dt.timedelta(0))
    with _lock:
        _early_shift_cache[key] = shift
    return shift


def close_by_on(close_by: dt.time, calendar_name: Optional[str], day: dt.date) -> dt.time:
    """The time of day a holding that asked to be closed by *close_by* must be
    closed by ON *day*.

    On an ordinary day, and for a venue with no calendar here, that is
    *close_by*. On a day the venue closes early it is earlier by exactly as
    much as the close is — a 15:45 flatten on a 13:00 close (16:00 usually)
    becomes 12:45, keeping the strategy's own margin before the bell. It never
    moves later, and never earlier than midnight. A calendar that cannot
    answer RAISES; the caller keeps the unshifted time (an exit is never held
    up by a lookup).
    """
    if not calendar_name:
        return close_by
    shift = early_close_shift(calendar_name, day)
    if shift <= dt.timedelta(0):
        return close_by
    moved = dt.datetime.combine(day, close_by.replace(tzinfo=None)) - shift
    if moved.date() != day:
        return dt.time(0, 0)
    return moved.time()
