"""An instrument at a glance: what it did in the last minute, ten minutes, ... and year, side by side.

Pure. Made of four things that IB gives in about a second (``IBAIORx.get_glance``): the minutes of two days, the days of a
year, a quote, and the hours that it states for the instrument. A window is there only if the bars reach back to its
beginning, all of it is measured from the price before it began, and a figure that cannot be told is None and not nought.
"""

from __future__ import annotations

import datetime as dt
import math
from typing import Any, Dict, List, Optional, Sequence, Tuple

MINUTES, DAYS = ('1 min', '2 D'), ('1 day', '1 Y')           # what is asked of IB: how long a bar is, and how far back
QUOTE_WITHIN_S = 3.0                                         # a quote of an open market is there within one
SHORT = (('1m', 1), ('10m', 10), ('30m', 30), ('2h', 120))   # in minutes of the clock
LONG = (('1w', 5), ('1mo', 21), ('3mo', 63), ('6mo', 126))   # in sessions
SESSION, SINCE, YEAR = 'session', 'after it', '1y'
COLUMNS = ('window', 'change_pct', 'low', 'high', 'at_pct_of_range', 'volume', 'volume_x_usual', 'moves_pct_a_day')
MEANING = ('change_pct: from the price before the window. at_pct_of_range: 0 is the low of the window and 100 its high. volume_x_usual: per minute against the average minute of two days (quiet hours included), of a session against '
           'the average of the last 20, of longer windows per session against the year; those leave a session out that is not over, in the volume too. moves_pct_a_day: how much it moves in a day at the pace of that window. '
           'session: the day that is named in `session`, from the close before it. after it: from its close to now, in the hours after it.')
STALE_S = 240                                                # minutes that end longer ago say nothing about a quote


def _good(value: Any) -> Optional[float]:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0 else None


def _short(value: Optional[float], digits: int = 2) -> Optional[float]:
    return None if value is None or not math.isfinite(value) else round(value, digits)


def _price(value: Optional[float]) -> Optional[float]:
    return None if value is None else float(f'{value:.7g}')


def _spread(returns: Sequence[float]) -> Optional[float]:
    if len(returns) < 4:
        return None
    mean = sum(returns) / len(returns)
    return math.sqrt(sum((each - mean) ** 2 for each in returns) / (len(returns) - 1))


def _log(before: float, after: float) -> List[float]:
    return [math.log(after / before)] if before > 0 and after > 0 else []


def _row(name: str, base: float, price: float, lows: Sequence[float], highs: Sequence[float], volume: Optional[float], times_usual: Optional[float], a_day: Optional[float]) -> List[Any]:
    low, high = (min([*lows, price]), max([*highs, price])) if lows and highs else (None, None)
    return [name, _short((price / base - 1) * 100) if base > 0 else None, _price(low), _price(high), round((price - low) / (high - low) * 100) if low is not None and high is not None and high > low else None,
            int(volume) if volume else None, _short(times_usual), _short(a_day * 100) if a_day is not None else None]


def minutes_a_day(minutes: Sequence[Sequence[Any]]) -> Optional[int]:
    """How many minutes this instrument trades in a day: those of the last 24 hours, or, after a night or a weekend, of the 24 before it.
    None if they do not reach back over a whole day."""
    if not minutes or minutes[-1][0] - minutes[0][0] < 20 * 3600:
        return None
    ends = [minutes[-1][0], *[before[0] for before, after in zip(minutes, minutes[1:]) if after[0] - before[0] >= 4 * 3600][-1:]]
    return max(sum(end - 86_400 < row[0] <= end for row in minutes) for end in ends)


def session_of(day: float, hours: Optional[Tuple[str, str]], now: float) -> Tuple[Optional[bool], Optional[float]]:
    """Whether the session of a daily bar is over, and when it ended or ends, by the hours that IB states: ``(hours, zone)``. ``(None, None)`` if they say nothing."""
    from trader.data import trading_windows
    if not hours or not hours[0]:
        return None, None
    try:
        there = trading_windows.zone_of(hours[1])
        stated, _closed = trading_windows._stretches(hours[0], there)
    except ValueError:
        return None, None
    date = dt.datetime.fromtimestamp(day, dt.timezone.utc).date()
    ends = [end for _begins, end in stated if end.astimezone(there).date() == date]
    if ends:
        return max(ends).timestamp() <= now, max(ends).timestamp()
    return (True, None) if stated and date < min(end.astimezone(there).date() for _begins, end in stated) else (None, None)


def told(minutes: Sequence[Sequence[Any]], days: Sequence[Sequence[Any]], quote: Dict[str, Any], now: float, money: Optional[float] = 1.0, hours: Optional[Tuple[str, str]] = None) -> Dict[str, Any]:
    """``minutes`` and ``days``: ``[epoch, open, high, low, close, volume, average, count]``, the oldest first; a day stands at the midnight of its
    date in UTC. ``quote``: ``bid``, ``ask``, ``last``. ``money``: what one unit at a price of 1 is worth in the currency (a hundredth for pence, the
    multiplier of a future; None: not known). ``hours``: when the sessions of ``days`` are, as IB states it, and its time zone."""
    minutes, days = [row for row in minutes if _good(row[4])], [row for row in days if _good(row[4])]
    notes: List[str] = []
    bid, ask, last = (_good(quote.get(name)) for name in ('bid', 'ask', 'last'))
    middle = (bid + ask) / 2 if bid and ask else None
    if minutes and now - minutes[-1][0] < STALE_S:           # a quote that is asked for once can be hours old and say nothing of it: the minutes know better
        low, high = min(row[3] for row in minutes[-5:]), max(row[2] for row in minutes[-5:])
        slack = 3 * (high - low) + 0.0005 * high
        if bid and ask and (bid > high + slack or ask < low - slack):
            notes.append(f'the quote says {_price(bid)} to {_price(ask)}, and the last five minutes were from {_price(low)} to {_price(high)}: it is old and not used')
            bid = ask = middle = None
    price = next((each for each in (minutes[-1][4] if minutes else None, last, middle, days[-1][4] if days else None) if each), None)
    if price is None:
        raise ValueError('there is no price of it, no minute and no day')
    rows, money_a_day = [], None
    # The minutes: of a clock that ends with the newest of them, for a market that is closed has its last ones.
    if minutes:
        ends = minutes[-1][0] + 60
        if now - ends > 180:
            notes.append(f'the newest minute is {_long(now - ends)} old: the market is closed, nothing is traded, or this account has no live data for it')
        usual, day = sum(row[5] or 0 for row in minutes) / len(minutes), minutes_a_day(minutes)
        for name, length in SHORT:
            first = next(number for number, row in enumerate(minutes) if row[0] >= ends - 60 * length)
            if first == 0:                                   # there is no price from before it
                continue
            inside = minutes[first:]
            spread = _spread([each for before, after in zip(minutes[first - 1:], inside) if after[0] - before[0] <= 120 for each in _log(before[4], after[4])])         # not over a night
            volume = sum(row[5] or 0 for row in inside)
            rows.append(_row(name, minutes[first - 1][4], price, [row[3] for row in inside], [row[2] for row in inside], volume, volume / len(inside) / usual if usual else None, spread * math.sqrt(day) if spread is not None and day else None))
            if len(inside) < 0.8 * length:
                notes.append(f'{name}: it was open, or traded, for {len(inside)} minutes of that')
    said: Dict[str, Any] = {'price': _price(price), 'bid': _price(bid), 'ask': _price(ask), 'spread_pct': _short((ask - bid) / middle * 100, 3) if bid and ask and middle and ask >= bid else None}
    if len(days) > 1:
        newest, before = days[-1], days[-2]
        over, ended = session_of(newest[0], hours, now)
        done = days if over else days[:-1]                   # the sessions that are over, as far as anybody knows
        close = newest[4] if over is not False else price
        volumes = [row[5] for row in done[-20:] if _good(row[5])]
        usual_day = sum(volumes) / len(volumes) if len(volumes) >= 5 else None
        said['session'] = {'day': _date(newest[0]), 'is': 'over' if over else 'running' if over is False else 'not known to be over', 'close_before_it': _price(before[4]), 'opened_pct': _short((newest[1] / before[4] - 1) * 100),
                           **({'close': _price(newest[4])} if over else {})}
        rows.append(_row(SESSION, before[4], close, [newest[3]], [newest[2]], _good(newest[5]), newest[5] / usual_day if usual_day and _good(newest[5]) else None, None))
        later = [row for row in minutes if ended is not None and over and row[0] >= ended]
        if later:
            volume = sum(row[5] or 0 for row in later)
            rows.append(_row(SINCE, newest[4], price, [row[3] for row in later], [row[2] for row in later], volume, volume / len(later) / usual if minutes and usual else None, None))
        year = [row[5] for row in done if _good(row[5])]
        long = [*LONG, *([(YEAR, len(days) - 1)] if days[-1][0] - days[0][0] >= 355 * 86_400 else [(f'{len(days) - 1} sessions', len(days) - 1)] if len(days) > 22 and len(days) - 1 not in {length for _name, length in LONG} else [])]
        for name, length in long:
            if len(days) < length + 1:
                continue
            base, *inside = days[-length - 1:]
            closes = [base[4], *(row[4] for row in inside[:-1]), close]
            traded = [row[5] for row in (inside if over else inside[:-1]) if _good(row[5])]
            rows.append(_row(name, base[4], price, [row[3] for row in [*inside, *later]], [row[2] for row in [*inside, *later]], sum(traded), sum(traded) / len(traded) / (sum(year) / len(year)) if traded and year else None,
                             _spread([each for first, second in zip(closes, closes[1:]) for each in _log(first, second)])))
        said['trend'], money_a_day = _trend(days, done, close, price), usual_day * price * money if usual_day and money else None
        said['usual_day'] = {'volume': int(usual_day) if usual_day else None, 'worth': int(money_a_day) if money_a_day else None}
        if now - (newest[0] + 86_400) > 5 * 86_400:
            notes.append(f'the newest session that IB has of it is of {_date(newest[0])}')
        if over is None:
            notes.append('IB does not say when this session ends: it is told as if it went on')
    return {**said, 'columns': list(COLUMNS), 'rows': rows, 'meaning': MEANING, **({'notes': notes} if notes else {})}


def _trend(days: Sequence[Sequence[Any]], done: Sequence[Sequence[Any]], close: float, price: float) -> Dict[str, Any]:
    """The averages and the high and low are of the days up to now, the ranges and the days up of those that are over."""
    from trader.tools.idea_scanner import compute_rsi
    closes = [*(float(row[4]) for row in days[:-1]), close]
    said: Dict[str, Any] = {}
    for length in (20, 50, 200):
        if len(closes) >= length:
            said[f'pct_from_average_of_{length}_days'] = _short((price / (sum(closes[-length:]) / length) - 1) * 100)
    ranges = [max(row[2] - row[3], abs(row[2] - before[4]), abs(row[3] - before[4])) for before, row in zip(done, done[1:])][-14:]
    if len(ranges) == 14:
        said['usual_range_of_a_day'], said['usual_range_pct'] = _price(sum(ranges) / 14), _short(sum(ranges) / 14 / price * 100)
    if len(closes) >= 30:
        said['rsi_14'] = _short(compute_rsi(closes), 1)
    if days[-1][0] - days[0][0] >= 355 * 86_400:
        said.update(pct_from_high_of_the_year=_short((price / max([price, *(row[2] for row in days)]) - 1) * 100), pct_from_low_of_the_year=_short((price / min([price, *(row[3] for row in days)]) - 1) * 100))
    if len(done) > 10:
        said['days_up_of_the_last_10'] = sum(after[4] > before[4] for before, after in zip(done[-11:], done[-10:]))
    return said


def _date(epoch: float) -> str:
    return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).strftime('%a %Y-%m-%d')


def _long(seconds: float) -> str:
    minutes = round(seconds / 60)
    return f'{minutes} minutes' if minutes < 120 else f'{round(minutes / 60)} hours' if minutes < 2_880 else f'{round(minutes / 1440)} days'


def _short_number(value: float) -> str:
    for size, letter in ((1e9, 'B'), (1e6, 'M'), (1e4, 'K')):
        if value >= size:
            return f'{value / min(size, 1e3 if letter == "K" else size):.4g}{letter}'
    return f'{value:.0f}'


def in_words(said: Dict[str, Any]) -> List[List[str]]:
    """The rows for a person."""
    def cell(name: str, value: Any) -> str:
        if value is None:
            return '-'
        return f'{value:+.2f}%' if name == 'change_pct' else f'{value:.2f}%' if name == 'moves_pct_a_day' else f'{value}%' if name == 'at_pct_of_range' else _short_number(value) if name == 'volume' else f'{value:.2f}x' if name == 'volume_x_usual' else str(value)
    return [[cell(name, value) for name, value in zip(said['columns'], row)] for row in said['rows']]
