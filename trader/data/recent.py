"""The last minutes of an instrument, as bars or as every tick: what is asked of IB, and what it comes to.

Pure. The request itself is ``IBAIORx.get_recent``. Nothing of it is stored: `mmr history` and `mmr data` are for that.
"""

from __future__ import annotations

import datetime as dt
import math
from typing import Any, Dict, List, NamedTuple, Optional, Sequence, Tuple

ROWS = 120                               # bars that an answer is made of, if nobody says how long one is
SHOWN = 200                              # ticks that are listed: the newest
LONGEST_S = 30 * 86_400
# How long a bar is, in seconds, and how far back IB goes with it in one request.
SIZES: Tuple[Tuple[str, int, int], ...] = (
    ('1 secs', 1, 1_800), ('5 secs', 5, 7_200), ('10 secs', 10, 14_400), ('15 secs', 15, 14_400), ('30 secs', 30, 28_800), ('1 min', 60, 86_400), ('2 mins', 120, 172_800),
    ('3 mins', 180, 604_800), ('5 mins', 300, 604_800), ('10 mins', 600, 604_800), ('15 mins', 900, 604_800), ('20 mins', 1_200, 604_800), ('30 mins', 1_800, LONGEST_S),
    ('1 hour', 3_600, LONGEST_S), ('2 hours', 7_200, LONGEST_S), ('4 hours', 14_400, LONGEST_S), ('1 day', 86_400, LONGEST_S))
TRADES, BID_ASK, MIDPOINT = 'TRADES', 'BID_ASK', 'MIDPOINT'


class Asked(NamedTuple):
    what: str                            # of IB: TRADES, BID_ASK or MIDPOINT
    bar_size: str                        # '': every tick
    duration: str                        # of the bars, as IB writes it


def asked(seconds: float, sec_type: str = 'STK', bar_size: str = '', ticks: bool = False, quotes: bool = False) -> Asked:
    """``ValueError`` for what IB does not have."""
    if not 1 <= seconds <= LONGEST_S:
        raise ValueError('--last is from 1s to 30d: older bars are in `mmr data query`')
    traded = sec_type.upper() not in ('CASH', 'CMDTY')       # of a currency pair and of metal there are quotes and no trades
    if ticks or quotes:
        if bar_size:
            raise ValueError('--ticks and --quotes are every one of them, and --bar-size is a sum of them: state one')
        return Asked(BID_ASK if quotes else TRADES if traded else MIDPOINT, '', '')
    if bar_size:
        size = next((each for each in SIZES if each[0] == bar_size), None)
        if size is None:
            raise ValueError(f'{bar_size!r} is no bar here; there are: {", ".join(each[0] for each in SIZES)}')
        if seconds > size[2]:
            raise ValueError(f'IB has bars of {bar_size} for {_long(size[2])} at most: ask for longer ones, or for less')
    else:
        size = next((each for each in SIZES if seconds <= each[2] and seconds / each[1] <= ROWS), SIZES[-1])
    return Asked(TRADES if traded else MIDPOINT, size[0], f'{max(30, math.ceil(seconds))} S' if seconds <= 86_400 else f'{math.ceil(seconds / 86_400)} D')


def _long(seconds: float) -> str:
    for size, name in ((86_400, 'day'), (3_600, 'hour'), (60, 'minute')):
        if seconds >= size:
            number = round(seconds / size)
            return f'{number} {name}' + 's' * (number != 1)
    return f'{seconds:.0f} seconds'


def _at(epoch: float, whole: bool) -> str:
    """Local time, as everywhere in what a trigger says: with the date where the rows are of more than one day."""
    return dt.datetime.fromtimestamp(epoch).strftime('%m-%d %H:%M:%S' if whole else '%H:%M:%S')


def _stamp(epoch: float) -> str:
    return dt.datetime.fromtimestamp(epoch).astimezone().isoformat(timespec='seconds')


def _figure(value: float) -> float:
    return float(f'{value:.10g}')


def told(rows: Sequence[Sequence[Any]], of: Asked, now: float, start: float, whole: bool = True) -> Dict[str, Any]:
    """``rows``: ``[epoch, open, high, low, close, volume, average, count]`` of bars, ``[epoch, price, size, exchange]`` of trades and
    middles, ``[epoch, bid, ask, bid size, ask size]`` of quotes, the oldest first. ``whole``: false if they do not reach back to ``start``."""
    if not rows:
        raise ValueError('there is nothing to tell of')
    days = dt.datetime.fromtimestamp(rows[0][0]).date() != dt.datetime.fromtimestamp(rows[-1][0]).date()
    notes: List[str] = []
    if of.bar_size:
        traded = any(row[5] for row in rows)                 # an index and a currency have no volume, which is not one of nought
        columns = ['at', 'open', 'high', 'low', 'close', *(['volume'] if traded else [])]
        listed, summary = [[_at(row[0], days), *map(_figure, row[1:5]), *([_whole(row[5])] if traded else [])] for row in rows], _of_bars(rows, days)
        if of.bar_size == '1 day':                           # the day of a session, and no moment of it
            listed = [[dt.datetime.fromtimestamp(row[0], dt.timezone.utc).date().isoformat(), *each[1:]] for row, each in zip(rows, listed)]
        kind = f'bars of {of.bar_size}' + (' (middle of bid and ask)' if of.what == MIDPOINT else '')
    elif of.what == BID_ASK:
        columns, listed, summary = ['at', 'bid', 'ask', 'bid_size', 'ask_size'], [[_at(row[0], days), *map(_figure, row[1:3]), *map(_whole, row[3:5])] for row in rows], _of_quotes(rows, days)
        kind = 'bid and ask, each time one of them changed'
    else:
        traded = of.what == TRADES
        columns = ['at', 'price', 'size', 'exchange'] if traded else ['at', 'price']
        listed, summary = [[_at(row[0], days), _figure(row[1]), *([_whole(row[2]), row[3]] if traded else [])] for row in rows], _of_ticks(rows, traded, days)
        kind = 'every trade' if traded else 'the middle of bid and ask, each time it changed'
    if not whole:
        notes.append(f'these are the newest {len(rows)}, and they reach back {_long(now - rows[0][0])} only: ask for bars, or for a shorter time')
    if not of.bar_size and len(listed) > SHOWN:
        notes.append(f'the newest {SHOWN} of {len(listed)} are listed; the summary is of all of them')
        listed = listed[-SHOWN:]
    step = next((each[1] for each in SIZES if each[0] == of.bar_size), 0)
    if now - rows[-1][0] - step > 120:
        notes.append(f'the newest is {_long(now - rows[-1][0] - step)} old: nothing came since, the market is closed, or this account has no live data for it')
    return {'of': kind, 'from': _stamp(rows[0][0]), 'to': _stamp(rows[-1][0]), 'summary': summary, 'columns': columns, 'rows': listed, **({'notes': notes} if notes else {})}


def _whole(value: Any) -> Any:
    return int(value) if isinstance(value, (int, float)) and value == value and float(value).is_integer() else None if value is None or value != value else _figure(value)


def _moved(first: float, last: float, high: Tuple[float, float], low: Tuple[float, float], days: bool) -> Dict[str, Any]:
    return {'first': _figure(first), 'last': _figure(last), 'change_pct': round((last / first - 1) * 100, 3) if first else None,
            'high': _figure(high[1]), 'high_at': _at(high[0], days), 'low': _figure(low[1]), 'low_at': _at(low[0], days)}


def _of_bars(rows: Sequence[Sequence[Any]], days: bool) -> Dict[str, Any]:
    volume = sum(row[5] or 0 for row in rows)
    average = sum((row[6] or row[4]) * (row[5] or 0) for row in rows) / volume if volume > 0 else None
    return {**_moved(rows[0][1], rows[-1][4], max(((row[0], row[2]) for row in rows), key=lambda each: each[1]), min(((row[0], row[3]) for row in rows), key=lambda each: each[1]), days),
            **({'volume': _whole(volume), 'vwap': _figure(round(average, 6)), 'trades': sum(int(row[7] or 0) for row in rows)} if average is not None else {})}


def _of_ticks(rows: Sequence[Sequence[Any]], traded: bool, days: bool) -> Dict[str, Any]:
    said = _moved(rows[0][1], rows[-1][1], max(((row[0], row[1]) for row in rows), key=lambda each: each[1]), min(((row[0], row[1]) for row in rows), key=lambda each: each[1]), days)
    if not traded:
        return {**said, 'changes': len(rows)}
    volume, up, down, before, side = sum(row[2] or 0 for row in rows), 0.0, 0.0, rows[0][1], 0
    for row in rows:                                         # a trade at the price before it belongs to the side of that one
        side = 1 if row[1] > before else -1 if row[1] < before else side
        up, down, before = up + (row[2] or 0) * (side > 0), down + (row[2] or 0) * (side < 0), row[1]
    largest = max(rows, key=lambda row: row[2] or 0)
    return {**said, 'trades': len(rows), 'volume': _whole(volume), 'vwap': _figure(round(sum(row[1] * (row[2] or 0) for row in rows) / volume, 6)) if volume else None,
            'volume_while_rising': _whole(up), 'volume_while_falling': _whole(down), 'largest': [_at(largest[0], days), _figure(largest[1]), _whole(largest[2])]}


def _of_quotes(rows: Sequence[Sequence[Any]], days: bool) -> Dict[str, Any]:
    good = [row for row in rows if row[1] > 0 and row[2] > 0]
    if not good:
        return {'changes': len(rows)}
    middles, spreads = [(row[0], (row[1] + row[2]) / 2) for row in good], sorted(row[2] - row[1] for row in good)
    return {**_moved(middles[0][1], middles[-1][1], max(middles, key=lambda each: each[1]), min(middles, key=lambda each: each[1]), days), 'changes': len(rows),
            'spread_now': _figure(round(good[-1][2] - good[-1][1], 10)), 'spread_usual': _figure(round(spreads[len(spreads) // 2], 10))}
