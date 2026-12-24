"""An instrument at a glance: what it did in the last minute, ten minutes, ... and year, side by side.

Pure. Made of three things that IB gives in about a second: the minutes of two days, the days of a year and a quote.
All of a window is measured from the price before it began. A figure that cannot be told is None and not nought.
"""

from __future__ import annotations

import math
from typing import Any, Dict, List, Optional, Sequence

MINUTES, DAYS = ('1 min', '2 D'), ('1 day', '1 Y')           # what is asked of IB: how long a bar is, and how far back
QUOTE_WITHIN_S = 3.0                                         # a quote of an open market is there within one
SHORT = (('1m', 1), ('10m', 10), ('30m', 30), ('2h', 120))   # in minutes of the clock
LONG = (('1w', 5), ('1mo', 21), ('3mo', 63), ('6mo', 126), ('1y', 250))     # in sessions
COLUMNS = ('window', 'change_pct', 'low', 'high', 'at_pct_of_range', 'volume', 'volume_x_usual', 'volatility_pct_a_day')
MEANING = ('change_pct: from the price before the window. at_pct_of_range: 0 is the low of the window and 100 its high. volume_x_usual: of minutes against the average minute of two '
           'days, of today against a usual whole day, of days per day against the year. volatility_pct_a_day: how much it moves in a day at the pace of that window, so that they can be compared.')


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


def _returns(closes: Sequence[float]) -> List[float]:
    return [math.log(after / before) for before, after in zip(closes, closes[1:]) if before > 0 and after > 0]


def _row(name: str, base: Optional[float], price: float, low: Optional[float], high: Optional[float], volume: Optional[float], usual: Optional[float], a_day: Optional[float]) -> List[Any]:
    low, high = (min(low, price), max(high, price)) if low and high else (None, None)
    return [name, _short((price / base - 1) * 100) if base else None, _price(low), _price(high), round((price - low) / (high - low) * 100) if low and high and high > low else None,
            int(volume) if volume else None, _short(volume / usual) if volume and usual else None, _short(a_day * 100) if a_day is not None else None]


def told(minutes: Sequence[Sequence[Any]], days: Sequence[Sequence[Any]], quote: Dict[str, Any], now: float, money: Optional[float] = 1.0) -> Dict[str, Any]:
    """``minutes`` and ``days``: ``[epoch, open, high, low, close, volume, average, count]``, the oldest first. ``quote``: ``bid``, ``ask``,
    ``last``, ``open``, ``high``, ``low``, ``close`` (the close before today), ``volume``. ``money``: what one unit at a price of 1 is
    worth in the currency (a hundredth for pence; None: not known)."""
    bid, ask = _good(quote.get('bid')), _good(quote.get('ask'))
    middle = (bid + ask) / 2 if bid and ask else None
    price, notes, rows = _good(quote.get('last')) or middle, [], []
    if minutes and now - minutes[-1][0] < 240:               # a quote that is asked for once can be hours old and say nothing of it: the minutes know better
        around = minutes[-5:]
        low, high = min(row[3] for row in around), max(row[2] for row in around)
        if price is not None and not low - 3 * (high - low) - 0.0002 * low <= price <= high + 3 * (high - low) + 0.0002 * high:
            notes.append(f'the quote says {_price(price)}, and the last five minutes were from {_price(low)} to {_price(high)}: the quote is old and not used')
            price, bid, ask, middle, quote = None, None, None, None, {**quote, 'last': None}
    price = price or (_good(minutes[-1][4]) if minutes else None) or (_good(days[-1][4]) if days else None)
    if price is None:
        raise ValueError('there is no price of it, no minute and no day')
    # "today" is the newest session, over or not, until another one has begun: IB's close before today is then the close of
    # this one, and something is traded. In the hours between, IB has moved its close on and nothing else.
    before, sessions, today = _good(quote.get('close')), list(days), None
    after = bool(before and len(days) > 1 and abs(days[-1][4] - before) < abs(days[-2][4] - before))
    if days and not (after and minutes and now - minutes[-1][0] < 660):
        sessions, today = list(days[:-1]), days[-1]
        before = (None if after else before) or (sessions[-1][4] if sessions else None)
    before = before or (sessions[-1][4] if sessions else None)
    # The minutes: of a clock that ends with the newest of them, for a market that is closed has its last ones.
    if minutes:
        ends = minutes[-1][0] + 60
        if now - ends > 180:
            notes.append(f'the newest minute is {_long(now - ends)} old: the market is closed, nothing is traded, or this account has no live data for it')
        usual, day = sum(row[5] or 0 for row in minutes) / len(minutes), max(1, sum(row[0] >= ends - 86_400 for row in minutes))
        for name, length in SHORT:
            inside = [row for row in minutes if row[0] >= ends - 60 * length]
            earlier = minutes[len(minutes) - len(inside) - 1] if len(inside) < len(minutes) else None
            spread = _spread(_returns([row[4] for row in ([earlier] if earlier else []) + inside]))
            rows.append(_row(name, earlier[4] if earlier else inside[0][1], minutes[-1][4] if now - ends > 180 else price, min(row[3] for row in inside), max(row[2] for row in inside), sum(row[5] or 0 for row in inside),
                             usual * length, spread * math.sqrt(day) if spread is not None else None))
    volumes = [row[5] for row in sessions[-20:] if row[5] and row[5] > 0]
    usual_day = sum(volumes) / len(volumes) if volumes else None
    low, high = (_good(quote.get(name)) or (today[at] if today else None) for name, at in (('low', 3), ('high', 2)))
    volume = _good(quote.get('volume')) or (today[5] if today else None)
    opened = today[1] if today else _good(quote.get('open')) if low and high else None        # without a low IB still states the open of the day before
    rows.append(_row('today', before, price, low, high, volume if usual_day else None, usual_day, None))
    if today is None and low is None and minutes:
        notes.append('a new day has begun, and its low and high are not known yet')
    year = [row[5] for row in sessions if row[5] and row[5] > 0]
    for name, length in LONG:
        if len(sessions) < length and not (name == '1y' and len(sessions) >= 200):
            continue
        base, *inside = sessions[-length:]                   # from the close of ``length`` sessions ago: today is one of them
        spread, traded = _spread(_returns([base[4], *(row[4] for row in inside), price])), [row[5] for row in inside if row[5] and row[5] > 0]
        rows.append(_row(name, base[4], price, min([row[3] for row in inside] + [low or price]), max([row[2] for row in inside] + [high or price]), sum(traded) + (volume or 0) if traded else None, None, spread))
        rows[-1][6] = _short(sum(traded) / len(traded) / (sum(year) / len(year))) if traded and year else None
    said: Dict[str, Any] = {'price': _price(price), 'bid': _price(bid), 'ask': _price(ask), 'spread_pct': _short((ask - bid) / middle * 100, 3) if bid and ask and middle and ask >= bid else None,
                            'previous_close': _price(before), 'gap_today_pct': _short((opened / before - 1) * 100) if before and opened else None}
    return {**said, 'columns': list(COLUMNS), 'rows': rows, 'trend': _trend(sessions, price), 'usual_day': {
        'volume': int(usual_day) if usual_day else None, 'worth': int(usual_day * price * money) if usual_day and money else None}, 'meaning': MEANING, **({'notes': notes} if notes else {})}


def _trend(sessions: Sequence[Sequence[Any]], price: float) -> Dict[str, Any]:
    from trader.tools.idea_scanner import compute_rsi
    closes = [float(row[4]) for row in sessions]
    said: Dict[str, Any] = {}
    for length in (20, 50, 200):
        if len(closes) >= length:
            said[f'pct_from_average_of_{length}_days'] = _short((price / (sum(closes[-length:]) / length) - 1) * 100)
    ranges = [max(row[2] - row[3], abs(row[2] - before[4]), abs(row[3] - before[4])) for before, row in zip(sessions, sessions[1:])][-14:]
    if len(ranges) == 14:
        said['usual_range_of_a_day'], said['usual_range_pct'] = _price(sum(ranges) / 14), _short(sum(ranges) / 14 / price * 100)
    if len(closes) >= 15:
        said['rsi_14'] = _short(compute_rsi([*closes, price]), 1)
    if len(sessions) > 200:
        top, bottom = max(row[2] for row in sessions), min(row[3] for row in sessions)
        said.update(pct_from_high_of_the_year=_short((price / top - 1) * 100), pct_from_low_of_the_year=_short((price / bottom - 1) * 100))
    if len(closes) > 10:
        said['days_up_of_the_last_10'] = sum(after > before for before, after in zip(closes[-11:], closes[-10:]))
    return said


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
        return f'{value:+.2f}%' if name == 'change_pct' else f'{value:.2f}%' if name == 'volatility_pct_a_day' else f'{value}%' if name == 'at_pct_of_range' else _short_number(value) if name == 'volume' else f'{value:.2f}x' if name == 'volume_x_usual' else str(value)
    return [[cell(name, value) for name, value in zip(said['columns'], row)] for row in said['rows']]

