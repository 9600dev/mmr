"""The last minutes of an instrument, as bars or as every tick: what is asked of IB, and what it comes to.

Pure. The request itself is ``IBAIORx.get_recent``. Nothing of it is stored: `mmr history` and `mmr data` are for that.
"""

from __future__ import annotations

import datetime as dt
import math
from typing import Any, Callable, Dict, Iterable, List, NamedTuple, Sequence, Tuple

ROWS = 120                               # bars that an answer is made of, if nobody says how long one is
SHOWN = 200                              # ticks that are listed: the newest
LONGEST_S = 30 * 86_400
# How long a bar is, in seconds, and how far back IB goes with it in one request.
SIZES: Tuple[Tuple[str, int, int], ...] = (
    ('1 secs', 1, 1_800), ('5 secs', 5, 7_200), ('10 secs', 10, 14_400), ('15 secs', 15, 14_400), ('30 secs', 30, 28_800), ('1 min', 60, 86_400), ('2 mins', 120, 172_800),
    ('3 mins', 180, 604_800), ('5 mins', 300, 604_800), ('10 mins', 600, 604_800), ('15 mins', 900, 604_800), ('20 mins', 1_200, 604_800), ('30 mins', 1_800, LONGEST_S),
    ('1 hour', 3_600, LONGEST_S), ('2 hours', 7_200, LONGEST_S), ('4 hours', 14_400, LONGEST_S), ('1 day', 86_400, LONGEST_S))
TRADES, BID_ASK, MIDPOINT, AGGTRADES = 'TRADES', 'BID_ASK', 'MIDPOINT', 'AGGTRADES'
HALT, ODD = 'halt or resumption', 'unreported'      # kinds of a tick: no trade at all; and one that is in no official high, low or last (of US stocks: less than a hundred shares, at an average price, late)


class Asked(NamedTuple):
    what: str                            # of IB: TRADES, BID_ASK, MIDPOINT, or AGGTRADES (a cryptocurrency's trades: it refuses TRADES of one, 10299)
    bar_size: str                        # '': every tick
    duration: str                        # of the bars, as IB writes it


def asked(seconds: float, sec_type: str = 'STK', bar_size: str = '', ticks: bool = False, quotes: bool = False) -> Asked:
    """``ValueError`` for what IB does not have."""
    if not 1 <= seconds <= LONGEST_S:
        raise ValueError('--last is from 1s to 30d: older bars are in `mmr data query`')
    trades = {'CASH': MIDPOINT, 'CMDTY': MIDPOINT, 'CRYPTO': AGGTRADES}.get(sec_type.upper(), TRADES)       # of a currency pair and of metal there are quotes and no trades
    if ticks or quotes:
        if bar_size:
            raise ValueError('--ticks and --quotes are every one of them, and --bar-size is a sum of them: state one')
        if trades == AGGTRADES and not quotes:               # asked for them, IB never answers (measured 2026-12-23)
            raise ValueError('IB does not give every trade of a cryptocurrency: take bars (`--last 2m` has those of 5 seconds), or --quotes')
        return Asked(BID_ASK if quotes else trades, '', '')
    if bar_size:
        size = next((each for each in SIZES if each[0] == bar_size), None)
        if size is None:
            raise ValueError(f'{bar_size!r} is no bar here; there are: {", ".join(each[0] for each in SIZES)}')
        if seconds > size[2]:
            raise ValueError(f'IB has bars of {bar_size} for {_long(size[2])} at most: ask for longer ones, or for less')
    else:
        size = next((each for each in SIZES if seconds <= each[2] and seconds / each[1] <= ROWS), SIZES[-1])
    return Asked(trades, size[0], f'{max(30, math.ceil(seconds))} S' if seconds <= 86_400 else f'{math.ceil(seconds / 86_400)} D')


def regular_days(sec_type: str, currency: str = '') -> bool:
    """Whether the daily bars of it are asked for as the regular session alone. Of a future, a currency and metal a day is a trading day, evening
    before included; and IB counts the closing auctions of Sydney and London as outside the regular hours, so that the close of those is not
    the official one (OBM 1.42 for 1.415 and LLOY 93.98 for 94.14 on 2026-12-23)."""
    return sec_type.upper() in ('STK', 'IND', 'OPT', 'WAR') and currency.upper() not in ('AUD', 'GBP')


def bar_row(bar: Any) -> List[Any]:
    """``[epoch, open, high, low, close, volume, average, count]`` of a bar of IB. A day is the midnight of its date in UTC. What IB does not state is None."""
    from trader.common.ib_compat import num
    at = bar.date.timestamp() if hasattr(bar.date, 'timestamp') else dt.datetime.combine(bar.date, dt.time(), dt.timezone.utc).timestamp()
    volume, average, count = (num(getattr(bar, name, None)) for name in ('volume', 'average', 'barCount'))
    return [at, num(bar.open), num(bar.high), num(bar.low), num(bar.close), volume if volume >= 0 else None, average if average > 0 else None, int(count) if count >= 0 else None]


def tick_row(tick: Any, what: str) -> List[Any]:
    """``[epoch, bid, ask, bid size, ask size]`` of a quote; ``[epoch, price, size, exchange, kind]`` of a trade or a middle, with one of
    ``KINDS``."""
    from trader.common.ib_compat import num
    if what == BID_ASK:
        return [tick.time.timestamp(), num(tick.priceBid), num(tick.priceAsk), num(tick.sizeBid), num(tick.sizeAsk)]
    price, size, marks = num(tick.price), num(tick.size), getattr(tick, 'tickAttribLast', None)
    halt = what == TRADES and not size > 0 and (price == 0 or bool(getattr(marks, 'pastLimit', False)))
    return [tick.time.timestamp(), price, size, getattr(tick, 'exchange', ''), HALT if halt else ODD if getattr(marks, 'unreported', False) else '']


def begins(rows: Sequence[Sequence[Any]], now: float, seconds: float, step: float = 0.0) -> float:
    """The moment from which on ``rows`` are told: ``seconds`` before now, or, if there is nothing since then, before the newest of them
    (a market that is closed has its last minutes)."""
    return min(now, rows[-1][0] + step) - seconds if rows and rows[-1][0] + step <= now - seconds else now - seconds


def _long(seconds: float) -> str:
    for size, name in ((86_400, 'day'), (3_600, 'hour'), (60, 'minute')):
        if seconds >= size:
            number = round(seconds / size)
            return f'{number} {name}' + 's' * (number != 1)
    return f'{seconds:.0f} seconds'


def _at(epoch: float, whole: bool) -> str:
    """Local time, as everywhere in what a trigger says: with the date where the rows are of more than one day."""
    return dt.datetime.fromtimestamp(epoch).strftime('%m-%d %H:%M:%S' if whole else '%H:%M:%S')


def _day(epoch: float) -> str:
    return dt.datetime.fromtimestamp(epoch).date().isoformat()


def _session(epoch: float) -> str:
    """The date of a daily bar, which stands at the midnight of its date in UTC."""
    return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).date().isoformat()


def _stamp(epoch: float) -> str:
    return dt.datetime.fromtimestamp(epoch).astimezone().isoformat(timespec='seconds')


def _figure(value: float) -> float:
    return float(f'{value:.10g}')


def told(rows: Sequence[Sequence[Any]], of: Asked, now: float, seconds: float, whole: bool = True) -> Dict[str, Any]:
    """``now``: when they were asked for. ``rows``: those of ``bar_row`` or ``tick_row``, the oldest first; those before the last ``seconds`` are left out. ``whole``: false if
    they do not reach back that far."""
    step = next((each[1] for each in SIZES if each[0] == of.bar_size), 0)
    if not rows:
        raise ValueError('there is nothing to tell of')
    newest, start, notes = rows[-1][0] + step, begins(rows, now, seconds, step), []
    daily = of.bar_size == '1 day'                           # its bars are of a session, and of no moment of it
    rows = [row for row in rows if row[0] + step > start or (not step and row[0] == start)]          # of days: those that were not over then, anywhere the same
    if not daily:
        if newest <= now - seconds:
            notes.append(f'nothing came in the last {_long(seconds)}: this is the last {_long(seconds)} before {_stamp(newest)}, {_long(now - newest)} ago')
        elif now - newest > 120:
            notes.append(f'the newest is {_long(now - newest)} old: nothing came since, the market is closed, or this account has no live data for it')
        if step and rows[0][0] < start - 1:
            notes.append(f'the first bar began {_long(start - rows[0][0])} before that time')
        if step and newest > now:
            notes.append(f'the last bar is not over: it has {_long(max(1.0, newest - now))} to go')
    days = _day(rows[0][0]) != _day(rows[-1][0])

    def at(epoch: float) -> str:
        return _session(epoch) if daily else _at(epoch, days)
    if of.bar_size:
        traded = any(row[5] for row in rows)                 # an index and a currency have no volume, which is not one of nought
        columns = ['at', 'open', 'high', 'low', 'close', *(['volume'] if traded else [])]
        listed, summary = [[at(row[0]), *map(_figure, row[1:5]), *([_whole(row[5])] if traded else [])] for row in rows], _of_bars(rows, at)
        kind = f'bars of {of.bar_size}' + (' (middle of bid and ask)' if of.what == MIDPOINT else '')
        if traded and 'vwap' not in summary:
            notes.append('IB does not state the average price of every bar: there is no vwap')
    elif of.what == BID_ASK:
        columns, listed, summary = ['at', 'bid', 'ask', 'bid_size', 'ask_size'], [[at(row[0]), *map(_figure, row[1:3]), *map(_whole, row[3:5])] for row in rows], _of_quotes(rows, at)
        kind = 'bid and ask, each time the price of one of them changed (a change of size alone is not listed)'
        if rows[-1][1] > rows[-1][2] > 0:
            notes.append('the bid is above the ask now: the book is crossed, as it is while orders are collected for an auction, and neither is a price')
        if missing := [name for name, value in zip(('bid', 'ask'), rows[-1][1:3]) if not value > 0]:
            notes.append(f'there is no {" and no ".join(missing)} now: first, last, high and low are of the times when there were both')
    else:
        traded, marks = of.what == TRADES, [row[0] for row in rows if row[4] == HALT]
        rows = [row for row in rows if row[4] != HALT]
        if marks:
            notes.append(f'halted or resumed at {", ".join(map(at, marks[-10:]))}')
        if not rows:
            raise ValueError(f'nothing was traded in that time; {"; ".join(notes)}')
        odd = traded and any(row[4] for row in rows)
        columns = ['at', 'price', *(['size', 'exchange'] if traded else []), *(['kind'] if odd else [])]
        listed, summary = [[at(row[0]), _figure(row[1]), *([_whole(row[2]), row[3]] if traded else []), *([row[4]] if odd else [])] for row in rows], _of_ticks(rows, traded, at)
        kind = 'every trade' if traded else 'the middle of bid and ask, each time it changed'
        if odd:
            notes.append(f'{sum(bool(row[4]) for row in rows)} of the trades are unreported (of US stocks: less than a hundred shares, at an average price, or late): they are in the volume and not in first, last, high and low')
    if not whole:
        notes.append(f'these are the newest {len(rows)}, and they reach back {_long(now - rows[0][0])} only: ask for bars, or for a shorter time')
    if len(listed) > SHOWN:
        notes.append(f'the newest {SHOWN} of {len(listed)} are listed; the summary is of all of them')
        listed = listed[-SHOWN:]
    return {'of': kind, 'from': _session(rows[0][0]) if daily else _stamp(rows[0][0]), 'to': _session(rows[-1][0]) if daily else _stamp(min(rows[-1][0] + step, max(now, rows[-1][0]))), 'summary': summary,
            **({'notes': notes} if notes else {}), 'columns': columns, 'rows': listed}


def _whole(value: Any) -> Any:
    return int(value) if isinstance(value, (int, float)) and value == value and float(value).is_integer() else None if value is None or value != value else _figure(value)


def _moved(first: float, last: float, highs: Iterable[Tuple[float, float]], lows: Iterable[Tuple[float, float]], at: Callable[[float], str]) -> Dict[str, Any]:
    high, low = max(highs, key=lambda each: each[1]), min(lows, key=lambda each: each[1])
    return {'first': _figure(first), 'last': _figure(last), 'change_pct': round((last / first - 1) * 100, 3) if first > 0 and last > 0 else None,
            'high': _figure(high[1]), 'high_at': at(high[0]), 'low': _figure(low[1]), 'low_at': at(low[0])}


def _of_bars(rows: Sequence[Sequence[Any]], at: Callable[[float], str]) -> Dict[str, Any]:
    traded = [row for row in rows if row[5]]
    said = _moved(rows[0][1], rows[-1][4], ((row[0], row[2]) for row in rows), ((row[0], row[3]) for row in rows), at)
    if not traded:
        return said
    volume = sum(row[5] for row in traded)                   # and what the bars do not all state is not told
    return {**said, 'volume': _whole(volume), **({'vwap': _figure(round(sum(row[6] * row[5] for row in traded) / volume, 6))} if all(row[6] for row in traded) else {}),
            **({'trades': sum(row[7] for row in traded)} if all(row[7] for row in traded) else {})}


def _of_ticks(rows: Sequence[Sequence[Any]], traded: bool, at: Callable[[float], str]) -> Dict[str, Any]:
    told_of = [row for row in rows if not row[4]]
    said = _moved(told_of[0][1], told_of[-1][1], ((row[0], row[1]) for row in told_of), ((row[0], row[1]) for row in told_of), at) if told_of else {}
    if not traded:
        return {**said, 'changes': len(rows)}
    volume, up, down, before, side = sum(row[2] or 0 for row in rows), 0.0, 0.0, told_of[0][1] if told_of else 0.0, 0
    for row in rows:                                         # a trade at the price before it belongs to the side of that one, and so does an unreported one
        if not row[4]:
            side, before = 1 if row[1] > before else -1 if row[1] < before else side, row[1]
        up, down = up + (row[2] or 0) * (side > 0), down + (row[2] or 0) * (side < 0)
    largest = max(rows, key=lambda row: row[2] or 0)
    return {**said, 'trades': len(rows), 'volume': _whole(volume), 'vwap': _figure(round(sum(row[1] * (row[2] or 0) for row in rows) / volume, 6)) if volume else None,
            'volume_while_rising': _whole(up), 'volume_while_falling': _whole(down), 'largest': [at(largest[0]), _figure(largest[1]), _whole(largest[2])]}


def _of_quotes(rows: Sequence[Sequence[Any]], at: Callable[[float], str]) -> Dict[str, Any]:
    good, (bid, ask) = [row for row in rows if 0 < row[1] <= row[2]], (value if value > 0 else None for value in rows[-1][1:3])
    now = {'changes': len(rows), 'bid_now': bid and _figure(bid), 'ask_now': ask and _figure(ask), 'spread_now': _figure(round(ask - bid, 10)) if bid and ask and bid <= ask else None}
    if not good:
        return now
    middles, spreads = [(row[0], (row[1] + row[2]) / 2) for row in good], sorted(row[2] - row[1] for row in good)
    return {**_moved(middles[0][1], middles[-1][1], middles, middles, at), **now, 'spread_usual': _figure(round(spreads[len(spreads) // 2], 10))}
