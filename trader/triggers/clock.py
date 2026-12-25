"""A time that a trigger waits for, as it is typed, and when it is next.

    close-10m NYSE              ten minutes before the regular close, on every trading day, early closes included
    open+5m ASX                 five minutes after the open
    15:50 NYSE                  that time of the exchange, on its trading days
    08:00 Europe/London         every day
    every 30m [NYSE]            from when it was set on; with an exchange only during its regular session
    2026-12-24T12:50-05:00      once; also 2026-12-24 12:50 America/New_York, or NYSE

The sessions are those of ``trader/data/market_session.py``. A day whose hours nobody could tell raises.
"""

from __future__ import annotations

import datetime as dt
import math
import re
from dataclasses import dataclass
from typing import Any, List, Optional, Tuple
from zoneinfo import ZoneInfo

FORMS = '"close-10m NYSE", "open+5m ASX", "15:50 NYSE", "08:00 Europe/London", "every 30m", "every 30m NYSE", "2026-12-24T12:50-05:00" or "2026-12-24 12:50 America/New_York"'
LOOKS_AHEAD_DAYS = 15                        # a market is not closed for longer
_UNITS = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}


@dataclass(frozen=True)
class Clock:
    kind: str                                # once | every | time | open | close
    seconds: float = 0.0                     # the moment | the period | of the day | before (-) or after (+)
    exchange: str = ''
    zone: str = ''


def read(text: str) -> Clock:
    """``ValueError`` for what is no time."""
    first, _, place = str(text).strip().partition(' ')
    place = place.strip()
    if first.lower() == 'every':
        first, _, place = place.partition(' ')
        period = _duration(first)
        if period is None or not 60 <= period <= 7 * 86400:
            raise ValueError(f'"every" needs a time from 1m to 7d, like "every 30m"; not {text!r}')
        return Clock('every', period, exchange=_exchange(place, text) if place.strip() else '')
    if found := re.fullmatch(r'(open|close)(?:([+-])(\d+[smhd]?))?', first.lower()):
        offset = _duration(found[3]) if found[3] else 0.0
        if offset is None or offset > 12 * 3600:
            raise ValueError(f'at most 12h from the {found[1]}, not {text!r}')
        return Clock(found[1], math.copysign(offset, -1.0 if found[2] == '-' else 1.0), exchange=_exchange(place, text))
    if found := re.fullmatch(r'(\d{1,2}):(\d{2})', first):
        if int(found[1]) > 23 or int(found[2]) > 59:
            raise ValueError(f'{first} is no time of day')
        if '/' in place or place.upper() == 'UTC':
            try:
                ZoneInfo(place)
            except (OSError, ValueError, KeyError):
                raise ValueError(f'{place!r} is no time zone, like America/New_York') from None
            return Clock('time', int(found[1]) * 3600 + int(found[2]) * 60, zone=place)
        return Clock('time', int(found[1]) * 3600 + int(found[2]) * 60, exchange=_exchange(place, text))
    day, _, named = str(text).strip().rpartition(' ')        # 2026-12-24 17:02 America/Denver, or NYSE
    named = named if re.fullmatch(r'[A-Za-z][A-Za-z_/+-]*', named) and re.search(r'\d:\d\d', day) else ''
    try:
        moment = dt.datetime.fromisoformat(day if named else str(text).strip())
    except ValueError:
        if ahead := re.fullmatch(r'in\s+(\d+[smhd]?)', str(text).strip().lower()):
            read(f'every {ahead[1]}')                        # raises for one that is too short or too long
            raise ValueError(f'a time from now is "every {ahead[1]}" without --repeat: it is told once') from None
        raise ValueError(f'a time is {FORMS}; not {text!r}') from None
    if named and moment.tzinfo is not None:
        raise ValueError(f'{text!r} says two zones')
    if named:
        try:
            zone = ZoneInfo('UTC') if named.upper() == 'UTC' else ZoneInfo(named) if '/' in named else _zone_of(_exchange(named, text))
        except (OSError, KeyError):
            raise ValueError(f'{named!r} is no time zone, like America/New_York') from None
        moment = moment.replace(tzinfo=zone)                 # of an hour that comes twice in autumn: the first
        if moment.astimezone(dt.timezone.utc).astimezone(zone).replace(tzinfo=None) != moment.replace(tzinfo=None):
            raise ValueError(f'{text!r} does not exist: the clocks go forward over it')
    if moment.tzinfo is None:
        raise ValueError(f'{text} says no zone: add one, like {moment.isoformat(timespec="minutes")}-05:00')
    return Clock('once', moment.timestamp())


def _duration(text: str) -> Optional[float]:
    found = re.fullmatch(r'(\d+)([smhd]?)', text.lower())
    return float(int(found[1]) * _UNITS[found[2] or 's']) if found else None


def _exchange(place: str, text: str) -> str:
    from trader.data.market_session import calendar_name_for
    if not place:
        raise ValueError(f'{text!r} says not where: a time is {FORMS}')
    if calendar_name_for(place) is None:
        raise ValueError(f'the hours of {place!r} are not known: name an exchange like NYSE, ASX, TSEJ or LSE, or for a time of day a zone like America/Chicago')
    return place.upper()


def next_after(clock: Clock, now: float, since: float) -> Optional[float]:
    """The next moment after ``now``; ``since``: when it was set. None: there is no more."""
    if clock.kind == 'once':
        return clock.seconds if clock.seconds > now else None
    if clock.kind == 'every':
        return _next_period(clock, now, since)
    if clock.zone:
        zone = ZoneInfo(clock.zone)
        today = dt.datetime.fromtimestamp(now, zone).date()
        return next(moment for ahead in range(3) if (moment := _at(today + dt.timedelta(days=ahead), clock.seconds, zone)) > now)
    zone = _zone_of(clock.exchange)
    today = dt.datetime.fromtimestamp(now, zone).date()
    for ahead in range(-1, LOOKS_AHEAD_DAYS):                # `close+10h` of yesterday can be today
        day = today + dt.timedelta(days=ahead)
        hours = _session(clock.exchange, day)
        if hours:
            moment = _at(day, clock.seconds, zone) if clock.kind == 'time' else hours[0 if clock.kind == 'open' else -1][0 if clock.kind == 'open' else 1] + clock.seconds
            if moment > now:
                return moment
    return None


def _next_period(clock: Clock, now: float, since: float) -> Optional[float]:
    moment = since + (math.floor((now - since) / clock.seconds) + 1) * clock.seconds
    if not clock.exchange:
        return moment
    today = dt.datetime.fromtimestamp(moment, _zone_of(clock.exchange)).date()
    for ahead in range(LOOKS_AHEAD_DAYS):
        for begins, ends in _session(clock.exchange, today + dt.timedelta(days=ahead)):
            if moment < begins:
                moment = since + math.ceil((begins - since) / clock.seconds) * clock.seconds
            if moment < ends:
                return moment
    return None


def outside(clock: Clock, at: float, until: float) -> List[str]:
    """The days up to ``until`` on which a time of day of an exchange is not in its session: 15:50 of a day that ends at 13:00."""
    said, moment = [], at
    while clock.kind == 'time' and clock.exchange and moment is not None and moment < until and len(said) < 3:
        hours = _session(clock.exchange, dt.datetime.fromtimestamp(moment, _zone_of(clock.exchange)).date())
        if hours and not hours[0][0] <= moment <= hours[-1][1]:
            said.append(f'{in_words(clock, moment)}: it is {"after the close" if moment > hours[-1][1] else "before the open"} then. "close-10m {clock.exchange}" and "open+5m {clock.exchange}" go with the day')
        moment = next_after(clock, moment, at)
    return said


def in_words(clock: Clock, at: float) -> str:
    """What the exchange's day is like, for whoever is woken at ``at``: 15:50 is after the close of a short day."""
    if not clock.exchange:
        return ''
    zone = _zone_of(clock.exchange)
    day = dt.datetime.fromtimestamp(at, zone)
    hours = _session(clock.exchange, day.date())
    if not hours:
        return f'{clock.exchange} has no session on {day:%a %d %b}'
    opens, closes = (dt.datetime.fromtimestamp(moment, zone) for moment in (hours[0][0], hours[-1][1]))
    return f'{clock.exchange} is open from {opens:%H:%M} to {closes:%H:%M} on {day:%a %d %b} ({zone.key})'


def _at(day: dt.date, seconds: float, zone: ZoneInfo) -> float:
    return dt.datetime(day.year, day.month, day.day, int(seconds // 3600), int(seconds % 3600 // 60), tzinfo=zone).timestamp()


def _zone_of(exchange: str) -> ZoneInfo:
    from trader.data import market_session
    calendar: Any = market_session._calendar(str(market_session.calendar_name_for(exchange)))
    return ZoneInfo(str(calendar.tz))


def _session(exchange: str, day: dt.date) -> List[Tuple[float, float]]:
    """The regular session of a day, in its parts; empty when there is none."""
    from trader.data import market_session
    found = market_session.regular_session(str(market_session.calendar_name_for(exchange)), day)
    if not found.evaluable:
        raise ValueError(f'the hours of {exchange} on {day} could not be read')
    return [(begins.timestamp(), ends.timestamp()) for begins, ends in found.intervals]
