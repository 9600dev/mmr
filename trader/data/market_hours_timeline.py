"""The market-hours answer, worked out once and kept on disk.

WHY THIS EXISTS
    ``mmr market-hours`` took 1.6 s, and ``mmr verify`` / ``preflight`` pay
    the same for the row that says which venues are open (found 2026-12-21).
    Half a second of that is importing the command line; the rest is the
    calendar libraries: importing ``exchange_calendars``, building nine
    exchange calendars (0.38 s - the cost is the holiday rules, a narrower
    date range does not help) and the session-phase lookups (0.29 s). All of
    it to answer a question whose answer changes a dozen times a day.

WHAT IS KEPT
    A TIMELINE: for each exchange, the instants in the next ``HORIZON`` at
    which the answer can change, and between two such instants the answer
    itself - status, session phase, next event and its time. ``relative``
    ("in 2h 5m") is the only part that depends on the minute and is worked
    out from the time asked.

ONE RULE, NOT TWO
    The timeline does not re-implement the calendars. The instants are only
    CANDIDATES - every session open, close and break of the exchange calendar,
    every boundary the session module knows (extended hours, the regular
    session, the US overnight session), every UTC midnight - and each stretch
    between two of them is labelled by ASKING THE DIRECT COMPUTATION, at its
    start, its middle and its end. A stretch whose three answers differ holds
    a change this module did not know to look for: it is recorded as
    unanswerable, and a question that falls in it is answered directly. So a
    wrong list of candidates costs speed, never a wrong answer.

WHEN IT IS NOT USED
    A file that is missing, unreadable, of another schema, built by other
    versions of the calendar libraries or for another list of exchanges, or
    whose horizon the time asked is outside: the caller computes directly and
    writes a new one. The first command of a day therefore costs what every
    command used to.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import tempfile
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

MARKET_CALENDARS = [
    ('XNYS',  'NYSE',       'US'),
    ('XNAS',  'NASDAQ',     'US'),
    ('XASX',  'ASX',        'Australia'),
    ('XTSE',  'TSX',        'Canada'),
    ('XLON',  'LSE',        'UK'),
    ('XHKG',  'HKEX',       'Hong Kong'),
    ('XTKS',  'TSE',        'Japan'),
    ('XFRA',  'Frankfurt',  'Germany'),
    ('XPAR',  'Euronext',   'France'),
]

# Display name -> the calendar `market_session` knows it by. Only venues
# whose extended hours it models: the display names are not IB codes
# ('TSE' here is Tokyo; IB's TSE is Toronto), so nothing is looked up by
# name.
MARKET_SESSION_CALENDARS = {'NYSE': 'NYSE', 'NASDAQ': 'NASDAQ', 'ASX': 'ASX', 'HKEX': 'HKEX'}

SCHEMA = 2
HORIZON = dt.timedelta(hours=26)

# What a row of the answer holds that does not depend on the minute asked.
_LABEL_KEYS = ('status', 'session', 'next_event', 'next_event_time')


def cache_path() -> str:
    root = os.environ.get('MMR_CACHE_DIR') or os.path.join(os.path.expanduser('~'), '.cache', 'mmr')
    return os.path.join(root, 'market_hours_timeline.json')


def library_versions() -> Dict[str, str]:
    """The versions the answers depend on: a timeline built by others is not used."""
    from importlib import metadata
    versions = {}
    for name in ('exchange-calendars', 'pandas-market-calendars'):
        try:
            versions[name] = metadata.version(name)
        except Exception:
            versions[name] = 'unknown'
    return versions


def _utc(stamp) -> Optional[dt.datetime]:
    """A timezone-aware UTC ``datetime`` for a pandas or stdlib instant; None for none."""
    if stamp is None:
        return None
    try:
        if stamp != stamp:                                  # NaT
            return None
    except Exception:
        return None
    to_py = getattr(stamp, 'to_pydatetime', None)
    value = to_py() if callable(to_py) else stamp
    if not isinstance(value, dt.datetime):
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.timezone.utc)
    return value.astimezone(dt.timezone.utc)


def candidate_instants(exchange_calendar, session_calendar: Optional[str],
                       start: dt.datetime, end: dt.datetime) -> List[dt.datetime]:
    """Every instant in ``[start, end)`` at which the answer for one exchange
    could change, ``start`` first. A superset is harmless; see the module."""
    minute = dt.timedelta(minutes=1)
    found = {start}

    def add(stamp) -> None:
        instant = _utc(stamp)
        if instant is None:
            return
        for candidate in (instant, instant + minute):     # a calendar that counts its closing minute
            if start < candidate < end:
                found.add(candidate)

    # The exchange calendar: opens, closes and lunch breaks of the sessions around the window.
    try:
        schedule = exchange_calendar.schedule
        first = (start - dt.timedelta(days=2)).date().isoformat()
        last = (end + dt.timedelta(days=2)).date().isoformat()
        for _, row in schedule.loc[first:last].iterrows():
            for value in row.tolist():
                add(value)
    except Exception:
        pass

    # The session module: extended hours, the regular session, the overnight session.
    if session_calendar:
        from trader.data import market_session
        day = (start - dt.timedelta(days=1)).date()
        while day <= (end + dt.timedelta(days=1)).date():
            for lookup in (market_session.session_window, market_session.regular_session):
                try:
                    found_window = lookup(session_calendar, day)
                    for window in ((found_window.window,) if found_window.window else ()) + tuple(
                            found_window.intervals or ()):
                        for edge in window:
                            add(edge)
                except Exception:
                    pass
            try:
                overnight = market_session.overnight_window(day)
                if overnight.window:
                    for edge in overnight.window:
                        add(edge)
            except Exception:
                pass
            day += dt.timedelta(days=1)

    # Retain date boundaries for session-phase changes.
    midnight = start.replace(hour=0, minute=0, second=0, microsecond=0) + dt.timedelta(days=1)
    while midnight < end:
        found.add(midnight)
        midnight += dt.timedelta(days=1)

    return sorted(found)


def _label(row: Dict[str, Any]) -> Tuple:
    return tuple(row.get(key) for key in _LABEL_KEYS)


def build(start: dt.datetime, exchanges: Sequence[Tuple[str, str, str]],
          session_calendars: Dict[str, str],
          calendar_for: Callable[[str], Any],
          row_at: Callable[[str, str, str, Any], Dict[str, Any]]) -> Dict[str, Any]:
    """The timeline from ``start`` for ``HORIZON``.

    ``row_at(code, name, region, instant)`` is the direct computation of one
    exchange's row; ``calendar_for(code)`` its exchange calendar."""
    begins = _utc(start)
    if begins is None:
        raise ValueError(f'a timeline starts at an instant, not at {start!r}')
    start = begins.replace(microsecond=0)
    end = start + HORIZON
    timeline: Dict[str, Any] = {
        'schema': SCHEMA, 'versions': library_versions(),
        'exchanges': [list(exchange) for exchange in exchanges],
        'session_calendars': dict(session_calendars),
        'built_at': start.isoformat(), 'valid_until': end.isoformat(), 'rows': {},
    }
    for code, name, region in exchanges:
        instants = candidate_instants(calendar_for(code), session_calendars.get(name), start, end)
        stretches = []
        for index, begins in enumerate(instants):
            ends = instants[index + 1] if index + 1 < len(instants) else end
            probes = (begins, begins + (ends - begins) / 2, ends - dt.timedelta(microseconds=1))
            labels = {_label(row_at(code, name, region, probe)) for probe in probes}
            # One answer over the whole stretch, or none this timeline will give.
            stretches.append([begins.isoformat(), list(labels.pop()) if len(labels) == 1 else None])
        timeline['rows'][name] = {'region': region, 'stretches': stretches}
    return timeline


def usable(timeline: Any, now: dt.datetime, exchanges: Sequence[Tuple[str, str, str]],
           session_calendars: Dict[str, str]) -> bool:
    """Is this the timeline of these exchanges, by these libraries, covering ``now``?"""
    try:
        return (isinstance(timeline, dict)
                and timeline.get('schema') == SCHEMA
                and timeline.get('versions') == library_versions()
                and timeline.get('exchanges') == [list(exchange) for exchange in exchanges]
                and timeline.get('session_calendars') == dict(session_calendars)
                and dt.datetime.fromisoformat(timeline['built_at']) <= now
                < dt.datetime.fromisoformat(timeline['valid_until']))
    except Exception:
        return False


def relative_text(next_event_time: Optional[dt.datetime], now: dt.datetime) -> str:
    """"in 2h 5m" / "in 14m" - the part of a row that depends on the minute."""
    if next_event_time is None:
        return ''
    total_minutes = int((next_event_time - now).total_seconds() // 60)
    hours, minutes = divmod(total_minutes, 60)
    return f'in {hours}h {minutes}m' if hours > 0 else f'in {minutes}m'


def rows_at(timeline: Dict[str, Any], now: dt.datetime,
            exchanges: Sequence[Tuple[str, str, str]]) -> Optional[List[Dict[str, Any]]]:
    """The answer at ``now`` out of a usable timeline - or None when any
    exchange's stretch at that instant is one the timeline does not answer."""
    rows = []
    try:
        for _code, name, region in exchanges:
            stretches = timeline['rows'][name]['stretches']
            label = None
            for begins, held in stretches:                  # few dozen: a plain scan
                if dt.datetime.fromisoformat(begins) <= now:
                    label = held
                else:
                    break
            if label is None:
                return None
            status, session, next_event, next_event_time = label
            event_at = (dt.datetime.fromisoformat(next_event_time.replace(' ', 'T')).replace(tzinfo=dt.timezone.utc)
                        if next_event_time else None)
            rows.append({'exchange': name, 'region': region, 'status': status, 'session': session,
                         'next_event': next_event, 'next_event_time': next_event_time,
                         'relative': relative_text(event_at, now)})
    except Exception:
        return None
    return rows


def load(path: Optional[str] = None) -> Optional[Dict[str, Any]]:
    try:
        with open(path or cache_path(), 'r', encoding='utf-8') as handle:
            return json.load(handle)
    except Exception:
        return None


def save(timeline: Dict[str, Any], path: Optional[str] = None) -> bool:
    """Write the timeline in one step (a reader never sees half a file). A
    failure to write is not an error of the command: it only costs the next
    one its speed."""
    target = path or cache_path()
    try:
        os.makedirs(os.path.dirname(target), exist_ok=True)
        handle, scratch = tempfile.mkstemp(prefix='.market_hours_', dir=os.path.dirname(target))
        with os.fdopen(handle, 'w', encoding='utf-8') as out:
            json.dump(timeline, out)
        os.replace(scratch, target)
        return True
    except Exception:
        return False
