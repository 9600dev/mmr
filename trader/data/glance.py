"""An instrument at a glance: what it did in the last minute, ten minutes, ... and year, side by side.

Pure. Made of four things that IB gives in about a second (``IBAIORx.get_glance``): the minutes of two days, the days of a
year, a quote, and the hours that it states for the instrument. A window is there only if the bars reach back to its
beginning, all of it is measured from the price before it began, and a figure that cannot be told is None and not nought.
"""

from __future__ import annotations

import datetime as dt
import math
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

MINUTES, DAYS = ('1 min', '2 D'), ('1 day', '1 Y')           # what is asked of IB: how long a bar is, and how far back
Hours = Tuple[str, str, str]                                 # as IB states them: when the sessions of the daily bars are, the time zone, and the regular hours
QUOTE_WITHIN_S = 3.0                                         # a quote of an open market is there within one
SHORT = (('1m', 1), ('10m', 10), ('30m', 30), ('2h', 120))   # in minutes of the clock
LONG = (('1w', 5), ('1mo', 21), ('3mo', 63), ('6mo', 126))   # in sessions
SESSION, SINCE, YEAR = 'session', 'after it', '1y'
COLUMNS = ('window', 'change_pct', 'low', 'high', 'at_pct_of_range', 'volume', 'volume_x_usual', 'moves_pct_a_day')
MEANING = ('change_pct: from the price before the window. at_pct_of_range: 0 is the low of the window and 100 its high. volume_x_usual: of minutes against the same time of the last day before that traded then (one day, and it can have been a loud or a quiet one), of a session against '
           'the average of the last 20 (of one that is running: against the same part of it by the clock, and a market trades more when it opens and closes), of longer windows per session against the year; those leave a session out that is not over, in the volume too. A minute that is not over is in no volume of 1m to 2h; that of the session and of the time after it can have it. moves_pct_a_day: how much it moves in a day at the pace of that window. '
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


def _volume(value: Optional[float]) -> Optional[float]:
    """As it is, to the hundred-millionth of a coin (a sum of floats has more digits than it means): what a person is shown of it is ``_short_number``."""
    return None if not value else int(value) if float(value).is_integer() else round(value, 8)


def _row(name: str, base: float, price: float, lows: Sequence[float], highs: Sequence[float], volume: Optional[float], times_usual: Optional[float], a_day: Optional[float]) -> List[Any]:
    low, high = (min([*lows, price]), max([*highs, price])) if lows and highs else (None, None)
    return [name, _short((price / base - 1) * 100) if base > 0 else None, _price(low), _price(high), round((price - low) / (high - low) * 100) if low is not None and high is not None and high > low else None,
            _volume(volume), _short(times_usual), _short(a_day * 100) if a_day is not None else None]


def minutes_a_day(minutes: Sequence[Sequence[Any]], hours: Optional[Hours]) -> Optional[int]:
    """How many minutes this instrument trades in a day: those of the last 24 hours, or, after a night or a weekend, of the 24 before it.
    None unless there are at least four fifths of its regular hours, as IB states them: a morning is no day, whatever stands beside it."""
    regular: Dict[dt.date, float] = {}
    for begins, ends in _stated(hours, 2):
        regular[ends.date()] = regular.get(ends.date(), 0.0) + (ends - begins).total_seconds() / 60
    if not minutes or not regular:
        return None
    until = [minutes[-1][0], *[before[0] for before, after in zip(minutes, minutes[1:]) if after[0] - before[0] >= 4 * 3600][-1:]]
    found = max(sum(end - 86_400 < row[0] <= end for row in minutes) for end in until)
    return found if found >= 0.8 * max(regular.values()) else None


def _stated(hours: Optional[Hours], which: int) -> List[Tuple[dt.datetime, dt.datetime]]:
    """The times in ``hours`` as they are there; none if they cannot be read."""
    from trader.data import trading_windows
    if not hours or not hours[which]:
        return []
    try:
        there = trading_windows.zone_of(hours[1])
        return [(begins.astimezone(there), ends.astimezone(there)) for begins, ends in trading_windows._stretches(hours[which], there)[0]]
    except ValueError:
        return []


def usual_at(minutes: Sequence[Sequence[Any]], hours: Optional[Hours]) -> Callable[[float], Optional[float]]:
    """What is traded in a minute at that time of the day: the average of the ones within a quarter of an hour of it by the clock there, on the
    last day before that has them, and of those that are in the regular hours only where it is. The average minute of two days has the night and
    the early morning in it: at noon every US share traded "four times the usual" (F, 2026-12-30, on a day like the one before), and a desk sold
    META short for that."""
    zone = next((begins.tzinfo for begins, _ends in _stated(hours, 2)), None)
    regular = {(begins.hour * 60 + begins.minute, ends.hour * 60 + ends.minute) for begins, ends in _stated(hours, 2)}

    def clock(epoch: float) -> int:                          # minutes as the clock there has them: a day is 1440 of them also when it is changed
        there = dt.datetime.fromtimestamp(epoch, zone or dt.timezone.utc)
        return int((epoch + (there.utcoffset() or dt.timedelta()).total_seconds()) // 60)

    def is_regular(at: int) -> bool:
        return any(begins <= at % 1440 < ends if begins < ends else not ends <= at % 1440 < begins for begins, ends in regular)
    traded = {clock(row[0]): row[5] or 0 for row in minutes}

    def usual(epoch: float) -> Optional[float]:
        at = clock(epoch)
        for days in range(1, 6):                             # over a weekend and a holiday
            then = at - 1440 * days
            of_it = [traded[each] for each in range(then - 15, then + 16) if each in traded and is_regular(each) == is_regular(at)]
            if len(of_it) >= 5:
                # An auction is one minute, larger than all around it: it is held against that minute, and is no part of what the others are held against.
                an_auction = 8 * sorted(of_it)[len(of_it) // 2]
                if 0 < an_auction < traded.get(then, 0):
                    return traded[then]
                around = [each for each in of_it if each <= an_auction] if an_auction else of_it
                return sum(around) / len(around)
        return None
    return usual


def _times(rows: Sequence[Sequence[Any]], usual: Callable[[float], Optional[float]]) -> Optional[float]:
    """How many times the usual volume of these minutes was traded in them. None where it is not known of a fifth of them, or was nothing."""
    known = [(row[5] or 0, at) for row, at in ((row, usual(row[0])) for row in rows) if at is not None]
    expected = sum(at for _volume_of_it, at in known)
    return sum(volume for volume, _at_that_time in known) / expected if expected and len(known) >= .8 * len(rows) else None


def session_of(day: float, hours: Optional[Hours], now: float) -> Tuple[Optional[bool], Optional[float], Optional[float]]:
    """Whether the session of a daily bar is over, when it began, and when it ended or ends, by the hours that IB states. None for what they do not say."""
    stated, date = _stated(hours, 0), dt.datetime.fromtimestamp(day, dt.timezone.utc).date()
    of_it = [each for each in stated if each[1].date() == date]
    if of_it:
        ends = max(end for _begins, end in of_it).timestamp()
        return ends <= now, min(begins for begins, _end in of_it).timestamp(), ends
    return (True, None, None) if stated and date < min(end.date() for _begins, end in stated) else (None, None, None)


def told(minutes: Sequence[Sequence[Any]], days: Sequence[Sequence[Any]], quote: Dict[str, Any], now: float, money: Optional[float] = 1.0, hours: Optional[Hours] = None) -> Dict[str, Any]:
    """``minutes`` and ``days``: ``[epoch, open, high, low, close, volume, average, count]``, the oldest first; a day stands at the midnight of its
    date in UTC. ``quote``: ``bid``, ``ask``, ``last``. ``money``: what one unit at a price of 1 is worth in the currency (a hundredth for pence, the
    multiplier of a future; None: not known). ``hours``: see ``Hours``; None if IB said nothing."""
    minutes, days = [row for row in minutes if _good(row[4])], [row for row in days if _good(row[4])]
    notes: List[str] = []
    bid, ask, last = (_good(quote.get(name)) for name in ('bid', 'ask', 'last'))
    middle = (bid + ask) / 2 if bid and ask else None
    if bid and ask and bid > ask:
        notes.append(f'the bid of {_price(bid)} is above the ask of {_price(ask)}: the book is crossed, as it is while orders are collected for an auction, and neither is a price')
        bid = ask = middle = None
    if minutes and now - minutes[-1][0] < STALE_S:           # a quote that is asked for once can be hours old and say nothing of it: the minutes know better
        low, high = min(row[3] for row in minutes[-5:]), max(row[2] for row in minutes[-5:])
        slack = 3 * (high - low) + 0.0005 * high
        if bid and ask and (bid > high + slack or ask < low - slack):
            notes.append(f'the quote says {_price(bid)} to {_price(ask)}, and the last five minutes were from {_price(low)} to {_price(high)}: it is old and not used')
            bid = ask = middle = None
    over, began, ended = session_of(days[-1][0], hours, now) if days else (None, None, None)
    early, night = None, []
    if began is not None and ended is not None and began > now and len(days) > 1:       # Tokyo trades at night, and that is in the daily bar of a session that begins in the morning
        early = days.pop()
        at_that_hour = ended - (early[0] - days[-1][0])
        over, began, ended = session_of(days[-1][0], hours, now)
        night = [row for row in minutes if row[0] >= (at_that_hour if ended is None else ended)]        # of the last session IB often says nothing any more
        notes.append(f'the session of {_date(early[0])} has not begun; what was traded for it already stands in "{SINCE}"')
        if minutes and not night:
            notes.append(f'the newest minute is of {_at(minutes[-1][0])}, before that: the minutes are not used')
            minutes = []
    if minutes and days and (minutes[-1][0] + 60 <= began if began is not None else over is None and now - minutes[-1][0] >= STALE_S):
        notes.append(f'the newest minute is of {_at(minutes[-1][0])}, {"before the session of the newest daily bar" if began is not None else "and whether the newest daily bar is newer is not known"}: the minutes are not used')
        minutes = []
    # The newest of what traded; a quote only where there is no bar at all: nobody knows how old it is.
    price, of = (minutes[-1][4], f'the newest minute, {_at(minutes[-1][0])}') if minutes else ((early or days[-1])[4], f'the daily bar of {_date((early or days[-1])[0])}') if days else (last or middle, 'a quote, of which nobody knows how old it is')
    if price is None:
        raise ValueError('there is no price of it, no minute and no day')
    rows, money_a_day = [], None
    # The minutes: of a clock that ends with the newest of them, for a market that is closed has its last ones.
    if minutes:
        ends = minutes[-1][0] + 60
        if now - ends > 180:
            notes.append(f'the newest minute is {_long(now - ends)} old: the market is closed, nothing is traded, or this account has no live data for it')
        # The minute that is not over belongs to the prices and to no volume: a second of it is no quiet minute.
        whole, begun = (minutes[:-1], minutes[-1:]) if ends > now else (minutes, [])
        ends = begun[0][0] if begun else ends                # and it follows the ones before it, or a night
        usual, day = usual_at(whole, hours), minutes_a_day(whole, hours)
        for name, length in SHORT:
            first = next((number for number, row in enumerate(whole) if row[0] >= ends - 60 * length), len(whole))
            if first == 0:                                   # there is no price from before it
                continue
            inside = whole[first:]
            spread = _spread([each for before, after in zip(whole[first - 1:], inside) if after[0] - before[0] <= 120 for each in _log(before[4], after[4])])         # not over a night
            volume = sum(row[5] or 0 for row in inside)
            rows.append(_row(name, whole[first - 1][4], price, [row[3] for row in [*inside, *begun]], [row[2] for row in [*inside, *begun]], volume, _times(inside, usual), spread * math.sqrt(day) if spread is not None and day else None))
            if len(inside) < 0.8 * length:
                notes.append(f'{name}: it was open, or traded, for {len(inside)} minutes of that')
    said: Dict[str, Any] = {'price': _price(price), 'price_is_of': of, 'asked_at': _at(now), 'bid': _price(bid), 'ask': _price(ask), 'spread_pct': _short((ask - bid) / middle * 100, 3) if bid and ask and middle and ask >= bid else None}
    def _since(close: float) -> List[Any]:                   # the day and the minutes are asked for one after the other: the newer of the two knows more
        volume = max(early[5] or 0, sum(row[5] or 0 for row in night if row[0] + 60 <= now)) if early else None
        return _row(SINCE, close, price, [row[3] for row in (early, *night) if row], [row[2] for row in (early, *night) if row], volume, None, None)
    if early and len(days) == 1:
        said['session'], said['usual_day'] = {'day': _date(days[0][0]), 'is': 'over', 'close': _price(days[0][4])}, {'volume': None, 'worth': None}
        rows.append(_since(days[0][4]))
    if len(days) > 1:
        newest, before = days[-1], days[-2]
        done = days if over else days[:-1]                   # the sessions that are over, as far as anybody knows
        close = newest[4] if over is not False else price
        volumes = [row[5] for row in done[-20:] if _good(row[5])]
        usual_day = sum(volumes) / len(volumes) if len(volumes) >= 5 else None
        # 0.13 times a usual day, after a third of it, was read as a dead market (SAP, 2026-12-28).
        gone = (now - began) / (ended - began) if over is False and began is not None and ended is not None and began < now < ended else None
        part = 1.0 if gone is None else gone
        said['session'] = {'day': _date(newest[0]), 'is': 'over' if over else 'running' if over is False else 'not known to be over', **({} if gone is None else {'gone_pct': round(gone * 100)}), 'close_before_it': _price(before[4]), 'opened_pct': _short((newest[1] / before[4] - 1) * 100),
                           **({'close': _price(newest[4])} if over else {})}
        rows.append(_row(SESSION, before[4], close, [newest[3]], [newest[2]], _good(newest[5]), newest[5] / usual_day / part if usual_day and _good(newest[5]) and part >= .05 else None, None))
        later = [early, *night] if early else [row for row in minutes if ended is not None and over and row[0] >= ended]
        if early:
            rows.append(_since(newest[4]))
        elif later:
            done_later = [row for row in later if row[0] + 60 <= now]
            volume = sum(row[5] or 0 for row in done_later)
            rows.append(_row(SINCE, newest[4], price, [row[3] for row in later], [row[2] for row in later], volume, _times(done_later, usual), None))
        elif over and ended is None and minutes and minutes[-1][0] >= newest[0] + 86_400:         # it was days ago: when it ended is not stated any more
            rows.append(_row(SINCE, newest[4], price, [], [], None, None, None))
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
        for name, _change, low, high, *_rest in rows:
            if name == YEAR and low and high:                # of that row, and so of nothing else
                said['trend'].update(pct_from_high_of_the_year=_short((price / high - 1) * 100), pct_from_low_of_the_year=_short((price / low - 1) * 100))
        said['usual_day'] = {'volume': _volume(round(usual_day) if usual_day and usual_day >= 100 else usual_day),         # an average: of a coin it can be a part of one
                             'worth': int(money_a_day) if money_a_day else None}
        for row, name, extreme, other in ((min(days[1:], key=lambda row: row[3]), 'low', 3, min), (max(days[1:], key=lambda row: row[2]), 'high', 2, max)):
            beside = other(row[1], row[4])
            if min(row[extreme], beside) < .6 * max(row[extreme], beside):          # BTC of PAXOS, 2026-12-04: 7,919.75 on a day about 50,000, the low of every range since
                notes.append(f'the {name} of {_date(row[0])}, {_price(row[extreme])}, is far from the first and the last price of that session ({_price(row[1])}, {_price(row[4])}): it may be one trade at a wrong price, and the windows that hold that day reach to it')
        if now - (newest[0] + 86_400) > 5 * 86_400:
            notes.append(f'the newest session that IB has of it is of {_date(newest[0])}')
        if over is None:
            notes.append('IB does not say when this session ends: it is told as if it went on')
    return {**said, 'columns': list(COLUMNS), 'rows': rows, 'meaning': MEANING, **({'notes': notes} if notes else {})}


def _trend(days: Sequence[Sequence[Any]], done: Sequence[Sequence[Any]], close: float, price: float) -> Dict[str, Any]:
    """The averages are of the days up to now, the ranges and the days up of those that are over."""
    from trader.tools.idea_scanner import compute_rsi
    closes = [*(float(row[4]) for row in days[:-1]), close]
    said: Dict[str, Any] = {}
    for length in (20, 50, 200):
        if len(closes) >= length:
            said[f'pct_from_average_of_{length}_days'] = _short((price / (sum(closes[-length:]) / length) - 1) * 100)
    ranges = [max(row[2] - row[3], abs(row[2] - before[4]), abs(row[3] - before[4])) for before, row in zip(done, done[1:])][-14:]
    if len(ranges) == 14:
        said['usual_range_of_a_day'], said['usual_range_pct'] = float(f'{sum(ranges) / 14:.4g}'), _short(sum(ranges) / 14 / price * 100)
    if len(closes) >= 30:
        said['rsi_14'] = _short(compute_rsi(closes), 1)
    if len(done) > 10:
        said['days_up_of_the_last_10'] = sum(after[4] > before[4] for before, after in zip(done[-11:], done[-10:]))
    return said


def _date(epoch: float) -> str:
    return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).strftime('%a %Y-%m-%d')


def _at(epoch: float) -> str:
    return dt.datetime.fromtimestamp(epoch).astimezone().isoformat(timespec='seconds')


def _long(seconds: float) -> str:
    minutes = round(seconds / 60)
    return f'{minutes} minutes' if minutes < 120 else f'{round(minutes / 60)} hours' if minutes < 2_880 else f'{round(minutes / 1440)} days'


def _short_number(value: float) -> str:
    for size, letter in ((1e9, 'B'), (1e6, 'M'), (1e4, 'K')):
        if value >= size:
            return f'{value / min(size, 1e3 if letter == "K" else size):.4g}{letter}'
    return f'{value:.0f}' if value >= 100 or float(value).is_integer() else f'{value:.3g}'       # 0.13 of a bitcoin is not nothing


def in_words(said: Dict[str, Any]) -> List[List[str]]:
    """The rows for a person."""
    def cell(name: str, value: Any) -> str:
        if value is None:
            return '-'
        return f'{value:+.2f}%' if name == 'change_pct' else f'{value:.2f}%' if name == 'moves_pct_a_day' else f'{value}%' if name == 'at_pct_of_range' else _short_number(value) if name == 'volume' else f'{value:.2f}x' if name == 'volume_x_usual' else str(value)
    return [[cell(name, value) for name, value in zip(said['columns'], row)] for row in said['rows']]
