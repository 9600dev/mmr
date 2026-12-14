"""The loop's position monitor judges a position or says that it could not. (BUG-100, fix unit U18)

tests/test_loop_engine_monitor.py holds the defect's own pins. This file is the
statement the repair was written to, over everything the monitor can be handed:

* for EVERY answer of the quote helper - nothing, prose, a number, a bare list, a
  dict whose ``data`` is null / text / one quote / a tuple / a list of quotes and
  of things that are not quotes - and every price a quote can carry (a number,
  numeric text, NaN, an infinity, a negative, zero, a bool, text, a container,
  nothing), for longs and shorts: the check returns; a position whose quote has a
  usable last trade, else a usable bid, gets exactly the STOP-LOSS / TARGET-HIT /
  silence its own arithmetic gives; every other position is named in the
  MONITORING DEGRADED alert and is not judged. ``close`` - the PREVIOUS session's
  close - is never the price, whatever else the quote lacks;
* the same when the batch raises and the monitor asks symbol by symbol;
* a tracked record that cannot be evaluated is named in a second MONITORING
  DEGRADED alert and is never judged - whether it was written into ``_state`` by
  hand or stored by ``track_position``, which stores what it is given ("BUY" for
  a side, an entry of 0). A record cannot be evaluated when its side is not LONG
  or SHORT or its entry is not a finite number above zero;
* its THRESHOLDS are compared as they stand, where the check always compared
  them - the stop, and the target only when the stop did not fire. The SIGN of a
  threshold is not judged, so a stop of 0 (a break-even alert) keeps the alert
  that can be computed for it; and a threshold that is an infinity or a NaN is
  compared like any other number, as it was before the repair (decision needed:
  whether such a threshold should be named instead is the owner's). Only a
  threshold that is no number at all - where the old check raised - gets the
  record named;
* the hook: whatever the check does - also if it raises, which it is written not
  to - the model is told, in one message, and the hook returns. Cancellation is
  not swallowed.

What a value is as a price is decided here BY CONSTRUCTION - every strategy yields
the value as the quote carries it together with the price it is (or None) - and
the expected alerts are written out from the position's own arithmetic. Nothing is
asked of the code under test.
"""
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import trader.mmr_cli as cli
from agent_surface_harness import load_loop_engine, no_role_from_the_shell, nothing_leaves_the_process  # noqa: F401
from trader.sdk import normalize_ib_quote

_SETTINGS = settings(max_examples=300, deadline=None)

SYMBOLS = ('BHP', 'PLS', 'RIO', 'CBA')
NO_PRICE_LINE = 'MONITORING DEGRADED: no current price for '
NO_RECORD_LINE = 'MONITORING DEGRADED: cannot evaluate '
FAILED_LINE = 'MONITORING DEGRADED: the position check failed '


# --------------------------------------------------------------------------- the quote helper, scripted

class Quotes:
    """A scripted ``MMRHelpers``: the batch answers (or raises) what the test says,
    the per-symbol fallback likewise, and every question is kept."""

    def __init__(self, batch, single=None):
        self.batch, self.single, self.asked = batch, single or {}, []

    async def snapshots_batch(self, symbols, exchange='', currency=''):
        self.asked.append(('batch', list(symbols), exchange, currency))
        if isinstance(self.batch, BaseException):
            raise self.batch
        return self.batch

    async def snapshot(self, symbol, exchange='', currency=''):
        self.asked.append(('single', symbol, exchange, currency))
        answer = self.single.get(symbol)
        if isinstance(answer, BaseException):
            raise answer
        return answer


def engine_tracking(positions, batch, single=None):
    """A fresh engine that tracks ``positions`` - (symbol, side, entry, quantity,
    stop %, target %) - and whose quote helper is scripted."""
    quotes = Quotes(batch, single)
    engine = load_loop_engine(helpers=quotes)
    for position in positions:
        asyncio.run(engine.track_position(*position))
    return engine, quotes


def check(engine) -> list:
    return asyncio.run(engine.TradingLoop._check_tracked_positions())


# --------------------------------------------------------------------------- what the alerts must be

def own_move_pct(side: str, entry: float, price: float) -> float:
    """The position's own P&L in percent of its entry: a long gains when the price
    rises, a short when it falls."""
    return (price - entry) / entry * 100.0 if side == 'LONG' else (entry - price) / entry * 100.0


def judgement(symbol, side, entry, quantity, stop_pct, add_pct, price) -> list:
    """The alert - word for word - a priced position gets: none, or one."""
    own = own_move_pct(side, entry, price)
    if own <= stop_pct:
        return [f'STOP-LOSS {symbol}: {side} {quantity}@{entry:.2f}, now {price:.2f} ({own:+.2f}%). '
                f'Threshold: {stop_pct}%. Consider closing.']
    if own >= add_pct:
        return [f'TARGET-HIT {symbol}: {side} {quantity}@{entry:.2f}, now {price:.2f} ({own:+.2f}%). '
                f'Threshold: +{add_pct}%. Consider taking profit or adding.']
    return []


def holds_exactly(alerts: list, positions: list, prices: dict) -> None:
    """``alerts`` is what the monitor owes for ``positions`` given the price each
    symbol has (``prices``; absent = none): every priced position's judgement, in
    the order the positions were tracked, then ONE alert naming every position
    without a price - and nothing else."""
    expected, unpriced = [], []
    for symbol, side, entry, quantity, stop_pct, add_pct in positions:
        if symbol in prices:
            expected += judgement(symbol, side.upper(), entry, quantity, stop_pct, add_pct, prices[symbol])
        else:
            unpriced.append(symbol)
    assert alerts[:len(expected)] == expected
    rest = alerts[len(expected):]
    if not unpriced:
        assert rest == []
        return
    (degraded,) = rest
    assert degraded.startswith(NO_PRICE_LINE) and 'SKIPPED' in degraded
    assert degraded[len(NO_PRICE_LINE):].split(' — ', 1)[0] == ', '.join(unpriced)


# --------------------------------------------------------------------------- strategies: a value, and the price it is

_ABSENT = object()                       # the quote has no such field at all

_money = st.floats(min_value=0.01, max_value=100_000.0, allow_nan=False, allow_infinity=False)
_whole = st.integers(min_value=1, max_value=100_000)
# A price: a float, an int, or text that spells one (the helpers' JSON carries
# numbers; text has always been read with float(), and still is).
_a_price = st.one_of(_money.map(lambda x: (x, x)), _whole.map(lambda n: (n, float(n))),
                     _money.map(lambda x: (repr(x), x)), _whole.map(lambda n: (f' {n} ', float(n))))
# Not a price, each for its own reason: nothing; not finite; not above zero (IB's
# "no quote" marker is -1); a bool (float(True) is 1.0, and True is not 1.00); text
# that is no number, or spells one that is no price; a container; an integer too
# large for a float.
NOT_A_PRICE = (None, float('nan'), float('inf'), float('-inf'), 0, 0.0, -0.0, -1, -1.0, -48.25, True, False,
               'n/a', '', 'N/A', '-', 'nan', 'inf', '-inf', '-1', '0', '0.0', '-48.25', 'forty-eight',
               [], [48.25], {}, {'value': 48.25}, 10 ** 400)
_no_price = st.sampled_from(NOT_A_PRICE).map(lambda value: (value, None))
_field = st.one_of(_a_price, _no_price, st.just((_ABSENT, None)))
# `close` (yesterday's) and `ask` are in a quote too, and are never the price.
_other_field = st.one_of(_a_price, _no_price, st.just((_ABSENT, None)))


@st.composite
def quote_rows(draw, symbol):
    """One quote row for ``symbol`` as (the row, the price the monitor may judge
    on or None): the last trade when it is a price, else the bid when it is one."""
    (last, last_price), (bid, bid_price) = draw(_field), draw(_field)
    row = {'symbol': symbol}
    for name, value in (('last', last), ('bid', bid), ('close', draw(_other_field)[0]),
                        ('ask', draw(_other_field)[0])):
        if value is not _ABSENT:
            row[name] = value
    return row, (last_price if last_price is not None else bid_price)


# In a list of quotes, and not a quote: dropped, whatever else the list holds.
_not_a_row = st.sampled_from([None, 'BHP 48.25', '', 7, 4.5, True, [], ['BHP', 48.25], ('BHP', 48.25)])
# A dict that names no symbol the monitor can match: it prices nothing, and a
# symbol that cannot even be a dict key must not end the check.
_no_symbol = st.sampled_from([_ABSENT, None, '', 0, 7, 4.5, True, ['BHP'], {'ticker': 'BHP'}, ('BHP',)])


@st.composite
def nameless_rows(draw):
    row = {'last': draw(_a_price)[0], 'bid': draw(_a_price)[0]}
    symbol = draw(_no_symbol)
    if symbol is not _ABSENT:
        row['symbol'] = symbol
    return row


@st.composite
def quote_lists(draw):
    """A list as ``data`` can hold it - quotes for tracked and other symbols (none,
    one or two each, in any order), rows that name no symbol, entries that are not
    rows - with the price each symbol ends up with: the LAST row that has one."""
    entries = []
    for symbol in SYMBOLS + ('WDS',):
        for _ in range(draw(st.integers(min_value=0, max_value=2))):
            entries.append(draw(quote_rows(symbol)))
    entries += [(row, None) for row in draw(st.lists(st.one_of(_not_a_row, nameless_rows()), max_size=3))]
    entries = draw(st.permutations(entries))
    prices = {}
    for row, price in entries:
        if price is not None:
            prices[row['symbol']] = price
    return [row for row, _ in entries], prices


# Every answer that is NOT "a dict whose data is a list": none of them prices
# anything. The first two are the helper's own (a timeout; output that is not JSON).
TIMED_OUT = {'data': None, 'error': 'timed out after 60s', 'timed_out': True}
UNPARSEABLE = {'data': 'Traceback (most recent call last):\n  ...', 'title': None, 'error': 'Failed to parse JSON'}
GOOD_ROW = {'symbol': 'BHP', 'last': 48.25, 'bid': 48.2}


def _answers_without_a_list(rows) -> list:
    return [TIMED_OUT, UNPARSEABLE, None, 'IB Gateway is not connected', '', 42, 4.5, True, [], rows, tuple(rows),
            {}, {'error': True, 'message': 'IB Gateway is not connected to IBKR servers'}, {'data': GOOD_ROW},
            {'data': tuple(rows)}, {'data': 7}, {'data': True}, {'data': {'rows': rows}}, {'rows': rows}]


@st.composite
def positions_lists(draw):
    symbols = draw(st.lists(st.sampled_from(SYMBOLS), min_size=1, max_size=len(SYMBOLS), unique=True))
    return [(symbol, draw(st.sampled_from(['LONG', 'SHORT', 'long', 'Short'])),
             draw(st.floats(min_value=0.05, max_value=5000.0)), draw(st.integers(min_value=1, max_value=100_000)),
             draw(st.floats(min_value=-25.0, max_value=-0.1)), draw(st.floats(min_value=0.1, max_value=25.0)))
            for symbol in symbols]


# --------------------------------------------------------------------------- every answer, every price, both sides

@_SETTINGS
@given(positions=positions_lists(), quotes=quote_lists(), wrap=st.data())
def test_for_every_answer_and_every_price_each_position_is_judged_on_last_else_bid_or_named(positions, quotes, wrap):
    """The whole statement, in one property: whatever the batch answers, the check
    returns exactly the judgements of the positions that have a last trade or a bid
    that is a price, and one MONITORING DEGRADED alert naming all the others."""
    rows, prices = quotes
    shape = wrap.draw(st.sampled_from(['a list', 'a list and a title', 'not a list']))
    if shape == 'not a list':
        batch, prices = wrap.draw(st.sampled_from(_answers_without_a_list(rows))), {}
    else:
        batch = {'data': rows} if shape == 'a list' else {'data': rows, 'title': 'Snapshots'}
    engine, asked = engine_tracking(positions, batch)
    holds_exactly(check(engine), positions, prices)
    assert asked.asked == [('batch', [position[0] for position in positions], '', '')]     # one question, no fallback


_single_answers = st.one_of(
    st.sampled_from([None, 'timed out', 42, [], TIMED_OUT, UNPARSEABLE, {}, {'error': True},
                     {'data': [GOOD_ROW]}, {'data': 7}, RuntimeError('no market data subscription'),
                     TimeoutError('RPC timed out')]).map(lambda answer: (answer, None)),
    st.sampled_from(SYMBOLS).flatmap(quote_rows).map(lambda quote: ({'data': quote[0]}, quote)))


@_SETTINGS
@given(positions=positions_lists(), singles=st.lists(_single_answers, min_size=len(SYMBOLS), max_size=len(SYMBOLS)),
       failure=st.sampled_from([RuntimeError('snapshot-batch failed'), TimeoutError('timed out'), KeyError('data'),
                                ValueError('bad symbol')]))
def test_when_the_batch_raises_each_symbol_is_asked_alone_and_judged_or_named_the_same_way(positions, singles,
                                                                                        failure):
    """The fallback: one quote per symbol. An answer that is not ``{"data": <a
    quote>}`` - the helper's timeout answer has ``data`` null - prices nothing; a
    quote prices the symbol IT names, on last else bid, like a row of the batch."""
    single, prices = {}, {}
    for (symbol, *_), (answer, quote) in zip(positions, singles):
        single[symbol] = answer
        if quote is not None and quote[1] is not None:
            prices[quote[0]['symbol']] = quote[1]
    engine, asked = engine_tracking(positions, failure, single)
    holds_exactly(check(engine), positions, prices)
    assert asked.asked == ([('batch', [position[0] for position in positions], '', '')]
                           + [('single', position[0], '', '') for position in positions])


# --------------------------------------------------------------------------- the price, in numbers a person can check

LONG_FROM_50 = ('BHP', 'LONG', 50.00, 350, -1.5, 2.0)
STOP_AT_45 = 'STOP-LOSS BHP: LONG 350@50.00, now 45.00 (-10.00%). Threshold: -1.5%. Consider closing.'
STOP_AT_48 = 'STOP-LOSS BHP: LONG 350@50.00, now 48.00 (-4.00%). Threshold: -1.5%. Consider closing.'
TARGET_AT_52 = 'TARGET-HIT BHP: LONG 350@50.00, now 52.00 (+4.00%). Threshold: +2.0%. Consider taking profit or adding.'
BLIND = 'named'


@pytest.mark.parametrize('quote,expected', [
    # the last trade is the price when it is one - whatever the bid and yesterday's close are
    ({'last': 48.0, 'bid': 52.0, 'close': 52.0}, STOP_AT_48),
    ({'last': 52.0, 'bid': 45.0, 'close': 45.0}, TARGET_AT_52),
    ({'last': 48, 'bid': None, 'close': None}, STOP_AT_48),
    ({'last': '48.0'}, STOP_AT_48),
    ({'last': 50.2, 'bid': 45.0, 'close': 45.0}, None),
    # no last trade: the bid
    ({'last': None, 'bid': 45.0, 'close': 50.0}, STOP_AT_45),
    ({'bid': 45.0}, STOP_AT_45),
    ({'last': float('nan'), 'bid': 45.0}, STOP_AT_45),
    ({'last': 0, 'bid': 45.0, 'close': 50.0}, STOP_AT_45),
    ({'last': -1, 'bid': 45.0, 'close': 50.0}, STOP_AT_45),
    ({'last': 'n/a', 'bid': 45.0}, STOP_AT_45),
    ({'last': True, 'bid': 45.0}, STOP_AT_45),
    ({'last': float('inf'), 'bid': 45.0}, STOP_AT_45),
    ({'last': None, 'bid': 50.2, 'close': 45.0}, None),
    # neither: named - never yesterday's close, whether it would have alerted or not
    ({'last': None, 'bid': None, 'close': 50.0}, BLIND),
    ({'last': None, 'bid': None, 'close': 40.0}, BLIND),
    ({'close': 40.0}, BLIND),
    ({'last': -1, 'bid': -1, 'close': 50.0}, BLIND),
    ({'last': 0, 'bid': 0.0, 'close': 52.0}, BLIND),
    ({'last': True, 'bid': False, 'close': 40.0}, BLIND),
    ({'last': float('inf'), 'bid': float('-inf'), 'close': 40.0}, BLIND),
    ({'last': 'n/a', 'bid': '', 'close': 40.0}, BLIND),
    ({'last': 10 ** 400, 'bid': [45.0], 'close': 40.0}, BLIND),
    ({'ask': 45.1, 'close': 40.0, 'open': 44.0, 'high': 46.0, 'low': 43.0, 'previous_close': 40.0}, BLIND),
], ids=lambda value: None if not isinstance(value, dict) else ' '.join(f'{k}={v!r}' for k, v in value.items())[:70])
def test_a_long_from_fifty_is_judged_on_the_last_trade_else_the_bid_and_never_on_the_previous_close(quote, expected):
    engine, _ = engine_tracking([LONG_FROM_50], {'data': [{'symbol': 'BHP', **quote}]})
    alerts = check(engine)
    if expected is BLIND:
        (alert,) = alerts
        assert alert.startswith(NO_PRICE_LINE + 'BHP — ') and 'SKIPPED' in alert
    else:
        assert alerts == ([expected] if expected else [])


def _as_the_cli_emits_it(**fields) -> dict:
    """An IB quote through the SDK's normaliser and the CLI's JSON encoder."""
    return json.loads(cli._json_dumps({'data': [normalize_ib_quote(dict(fields))]}))['data'][0]


@pytest.mark.parametrize('fields,expected', [
    (dict(bid=47.95, bidSize=100, ask=48.05, askSize=100, last=48.0, lastSize=10, close=50.0), STOP_AT_48),
    (dict(bid=45.0, bidSize=100, ask=45.1, askSize=100, last=None, close=50.0), STOP_AT_45),
    (dict(bid=45.0, bidSize=100, ask=45.1, askSize=100, last=-1, lastSize=0, close=50.0), STOP_AT_45),
    (dict(bid=-1, bidSize=0, ask=-1, askSize=0, last=-1, lastSize=0, close=50.0), BLIND),
    (dict(bid=-1, bidSize=0, ask=-1, askSize=0, last=None, close=40.0), BLIND),
    (dict(bid=0, bidSize=0, ask=0, askSize=0, last=0, lastSize=0, close=40.0), BLIND),
], ids=['a last trade', 'no last trade, a bid', "IB's -1 for the last, a bid", 'a closed venue: every price -1',
        'no quote and a lower close', 'zeros'])
def test_the_quote_as_it_really_arrives_from_ib(fields, expected):
    """The same, on what the monitor is really handed: an IB quote after the SDK's
    normaliser (-1 and 0 become NaN) and the CLI's JSON encoder (NaN becomes null).
    A closed venue's quote has a ``close`` and nothing else - and is not judged."""
    quote = _as_the_cli_emits_it(symbol='BHP', **fields)
    engine, _ = engine_tracking([LONG_FROM_50], {'data': [quote]})
    alerts = check(engine)
    if expected is BLIND:
        assert quote['close'] == quote['previous_close'] and quote['last'] is None and quote['bid'] is None
        assert len(alerts) == 1 and alerts[0].startswith(NO_PRICE_LINE + 'BHP — ')
    else:
        assert alerts == [expected]


def test_a_short_is_judged_on_the_last_trade_else_the_bid_as_well():
    """Left as it was, and pinned: a short's stop is judged on the last trade, else
    the BID (not the ask it would be bought back at)."""
    short = ('BHP', 'SHORT', 50.00, 350, -1.5, 2.0)
    engine, _ = engine_tracking([short], {'data': [{'symbol': 'BHP', 'last': None, 'bid': 52.0, 'ask': 49.0,
                                                    'close': 48.0}]})
    assert check(engine) == ['STOP-LOSS BHP: SHORT 350@50.00, now 52.00 (-4.00%). Threshold: -1.5%. Consider closing.']


@pytest.mark.parametrize('side,price,expected', [
    ('LONG', 63.0, 'STOP-LOSS'), ('LONG', 66.0, 'TARGET-HIT'), ('SHORT', 65.0, 'STOP-LOSS'), ('SHORT', 62.0, 'TARGET-HIT'),
])
def test_a_move_that_is_exactly_the_threshold_is_through_it(side, price, expected):
    """From 64.00 with a stop of -1.5625% and a target of +3.125% (binary fractions,
    so the arithmetic is exact): a move of exactly the threshold alerts."""
    engine, _ = engine_tracking([('BHP', side, 64.0, 100, -1.5625, 3.125)], {'data': [{'symbol': 'BHP', 'last': price}]})
    (alert,) = check(engine)
    assert alert.startswith(f'{expected} BHP: {side} 100@64.00, now {price:.2f} ')
    assert own_move_pct(side, 64.0, price) in (-1.5625, 3.125)


def test_a_symbol_quoted_twice_is_judged_on_the_later_row_that_has_a_price():
    """As before: the later row wins - when it HAS a price. A later row without one
    takes nothing away from an earlier row that had."""
    rows = [{'symbol': 'BHP', 'last': 48.0}, {'symbol': 'BHP', 'last': 52.0}, {'symbol': 'BHP', 'last': None},
            {'symbol': 'BHP', 'last': 'n/a', 'close': 40.0}, None, {'symbol': None, 'last': 45.0}]
    engine, _ = engine_tracking([LONG_FROM_50], {'data': rows})
    assert check(engine) == [TARGET_AT_52]


def test_one_answer_that_cannot_be_read_blinds_nothing_but_its_own_symbol():
    """Three positions, a batch with one good quote, one quote without a price and
    one entry that is not a quote: the first is judged, the other two are named."""
    positions = [LONG_FROM_50, ('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5), ('RIO', 'LONG', 120.0, 40, -5.0, 5.0)]
    engine, _ = engine_tracking(positions, {'data': [{'symbol': 'PLS', 'last': 'n/a', 'close': 4.0}, 'RIO 121.00',
                                                     {'symbol': 'BHP', 'last': 48.0}]})
    alerts = check(engine)
    assert alerts[0] == STOP_AT_48 and len(alerts) == 2
    assert alerts[1].startswith(NO_PRICE_LINE + 'PLS, RIO — ')


# --------------------------------------------------------------------------- records nobody validated

def _record(**changes) -> dict:
    record = {'side': 'LONG', 'entry': 50.0, 'qty': 350, 'stop_pct': -1.5, 'add_pct': 2.0}
    record.update(changes)
    return {name: value for name, value in record.items() if value is not _ABSENT}


def _engine_holding(records: dict, batch):
    """An engine whose tracked records were written straight into its state - as an
    agent can do. (What ``track_position`` itself stores, and what the monitor
    makes of that, is at the end of this file.)"""
    engine = load_loop_engine(helpers=Quotes(batch))
    engine.TradingLoop._state['tracked_positions'].update(records)
    return engine


@pytest.mark.parametrize('record,reason', [
    (_record(side='long'), "side 'long' is not LONG or SHORT"),
    (_record(side='BUY'), "side 'BUY' is not LONG or SHORT"),
    (_record(side='SELL'), "side 'SELL' is not LONG or SHORT"),
    (_record(side='LONG '), "side 'LONG ' is not LONG or SHORT"),
    (_record(side=''), "side '' is not LONG or SHORT"),
    (_record(side=None), 'side None is not LONG or SHORT'),
    (_record(side=_ABSENT), 'side None is not LONG or SHORT'),
    (_record(side=1), 'side 1 is not LONG or SHORT'),
    (_record(side=['LONG']), "side ['LONG'] is not LONG or SHORT"),
    (_record(entry=0), 'entry 0 is not a finite number above 0'),
    (_record(entry=0.0), 'entry 0.0 is not a finite number above 0'),
    (_record(entry=-50.0), 'entry -50.0 is not a finite number above 0'),
    (_record(entry=float('nan')), 'entry nan is not a finite number above 0'),
    (_record(entry=float('inf')), 'entry inf is not a finite number above 0'),
    (_record(entry=None), 'entry None is not a finite number above 0'),
    (_record(entry=_ABSENT), 'entry None is not a finite number above 0'),
    (_record(entry='fifty'), "entry 'fifty' is not a finite number above 0"),
    (_record(entry=True), 'entry True is not a finite number above 0'),
    (_record(entry=[50.0]), 'entry [50.0] is not a finite number above 0'),
    # a threshold that is no number at all, where the check compares the position's move with it: the stop ...
    (_record(stop_pct=None), 'stop_pct None is not a finite number'),
    (_record(stop_pct=_ABSENT), 'stop_pct None is not a finite number'),
    (_record(stop_pct='tight'), "stop_pct 'tight' is not a finite number"),
    (_record(stop_pct=[-1.5]), 'stop_pct [-1.5] is not a finite number'),
    # ... and the target, when the stop did not fire (a stop of -10% under a move of -4%)
    (_record(stop_pct=-10.0, add_pct=None), 'add_pct None is not a finite number'),
    (_record(stop_pct=-10.0, add_pct=_ABSENT), 'add_pct None is not a finite number'),
    (_record(stop_pct=-10.0, add_pct='wide'), "add_pct 'wide' is not a finite number"),
    (_record(stop_pct=-10.0, add_pct=[2.0]), 'add_pct [2.0] is not a finite number'),
    # more than one thing wrong: one reason is given - the side before the entry, the entry before a threshold,
    # the stop before the target
    (_record(side='BUY', entry=0, stop_pct=None), "side 'BUY' is not LONG or SHORT"),
    (_record(entry=0, stop_pct=None, add_pct=None), 'entry 0 is not a finite number above 0'),
    (_record(stop_pct=None, add_pct=None), 'stop_pct None is not a finite number'),
    (None, 'the record is not a dict'),
    ('LONG 350@50.00', 'the record is not a dict'),
    (('LONG', 50.0, 350), 'the record is not a dict'),
    ([], 'the record is not a dict'),
    (7, 'the record is not a dict'),
], ids=lambda value: None if isinstance(value, str) and ' is not ' in value else repr(value)[:60])
def test_a_record_that_cannot_be_evaluated_is_named_with_the_reason_and_the_others_are_still_judged(record, reason):
    """Before the repair: any side but LONG was read as a short (a 4% fall of a
    'long' record was a TARGET-HIT), an entry of 0 raised ZeroDivisionError, a
    missing key KeyError, a record that is not a dict TypeError, and a threshold
    that is no number TypeError where the move was compared with it - out of the
    check and out of the hook, for every position. Now the record is named, with
    what is wrong with it, and the positions beside it are judged as ever.

    (A threshold that IS a number is not among these, whatever number it is: the
    table below.)"""
    batch = {'data': [{'symbol': 'BHP', 'last': 48.0}, {'symbol': 'CBA', 'last': 97.0}]}
    engine = _engine_holding({'BHP': record, 'CBA': _record(entry=100.0)}, batch)
    alerts = check(engine)
    assert alerts == [
        'STOP-LOSS CBA: LONG 350@100.00, now 97.00 (-3.00%). Threshold: -1.5%. Consider closing.',
        f'{NO_RECORD_LINE}BHP ({reason}) — stop-loss/target checks were SKIPPED for these positions this cycle. '
        'Untrack them and track them again with valid values (track_position).']


INF, NAN = float('inf'), float('nan')
TOO_LARGE_FOR_A_FLOAT = 10 ** 400


def _stopped(now, pct, threshold) -> str:
    return f'STOP-LOSS BHP: LONG 350@50.00, now {now} ({pct}%). Threshold: {threshold}%. Consider closing.'


def _reached(now, pct, threshold) -> str:
    return (f'TARGET-HIT BHP: LONG 350@50.00, now {now} ({pct}%). Threshold: +{threshold}%. '
            'Consider taking profit or adding.')


# decision needed: should a threshold that is NaN be named, and is an infinite threshold the way to say no target / no stop?
# Until that is decided, a threshold that is a number is compared AS IT STANDS, whatever number it is. Every answer
# below is the one the check of 4bbe2ef gave for the same record and the same last trade, measured with that
# commit's engine file - which returned in every one of these cases.
# (the record written into the watchlist, the last trade, the alerts)
THRESHOLDS_COMPARED_AS_THEY_STAND = [
    # an infinite target is never reached: a position with a stop only
    (_record(add_pct=INF), 48.0, [STOP_AT_48]),
    (_record(add_pct=INF), 52.0, []),
    # an infinite stop the other way never fires: a position with a target only
    (_record(stop_pct=-INF), 48.0, []),
    (_record(stop_pct=-INF), 52.0, [TARGET_AT_52]),
    # a NaN is never crossed: the record is judged on its other threshold
    (_record(stop_pct=NAN), 48.0, []),
    (_record(stop_pct=NAN), 52.0, [TARGET_AT_52]),
    (_record(add_pct=NAN), 48.0, [STOP_AT_48]),
    (_record(add_pct=NAN), 52.0, []),
    (_record(stop_pct=NAN, add_pct=NAN), 48.0, []),
    (_record(stop_pct=-INF, add_pct=INF), 52.0, []),
    # the infinity of the other sign is always crossed
    (_record(stop_pct=INF), 52.0, [_stopped('52.00', '+4.00', 'inf')]),
    (_record(add_pct=-INF), 50.0, [_reached('50.00', '+0.00', '-inf')]),
    (_record(add_pct=-INF), 48.0, [STOP_AT_48]),                    # the stop is compared first
    # a bool is the integer it is (True is 1, False is 0); an integer too large for a float is compared exactly
    (_record(stop_pct=True), 50.25, [_stopped('50.25', '+0.50', 'True')]),
    (_record(stop_pct=True), 52.0, [TARGET_AT_52]),
    (_record(stop_pct=False), 48.0, [_stopped('48.00', '-4.00', 'False')]),
    (_record(add_pct=True), 50.2, []),
    (_record(add_pct=True), 50.6, [_reached('50.60', '+1.20', 'True')]),
    (_record(add_pct=False), 50.0, [_reached('50.00', '+0.00', 'False')]),
    (_record(stop_pct=TOO_LARGE_FOR_A_FLOAT), 52.0, [_stopped('52.00', '+4.00', TOO_LARGE_FOR_A_FLOAT)]),
    (_record(stop_pct=-TOO_LARGE_FOR_A_FLOAT), 48.0, []),
    (_record(add_pct=TOO_LARGE_FOR_A_FLOAT), 52.0, []),
    # the target is not looked at when the stop fires - not even to find that it is no number
    (_record(add_pct=None), 48.0, [STOP_AT_48]),
    (_record(add_pct=_ABSENT), 48.0, [STOP_AT_48]),
    (_record(add_pct='wide'), 48.0, [STOP_AT_48]),
    (_record(add_pct=[2.0]), 48.0, [STOP_AT_48]),
    (_record(stop_pct=INF, add_pct=None), 48.0, [_stopped('48.00', '-4.00', 'inf')]),
]


def _thresholds_of(record) -> str:
    """The two thresholds of a record, for a test's name."""
    return ' '.join(f'{name}={record[name]!r:.12}' if name in record else f'no {name}'
                    for name in ('stop_pct', 'add_pct'))


@pytest.mark.parametrize('record,last,alerts', THRESHOLDS_COMPARED_AS_THEY_STAND,
                         ids=[f'{_thresholds_of(record)} at {last}' for record, last, _ in
                              THRESHOLDS_COMPARED_AS_THEY_STAND])
def test_a_threshold_that_is_a_number_is_compared_as_it_stands_as_it_was_before_the_repair(record, last, alerts):
    """decision needed: should a threshold that is NaN be named, and is an infinite
    threshold the way to say no target / no stop?

    The repair as first built named every record with such a threshold and never
    judged it. That took away alerts the old check computed from a current price:
    a long tracked with a stop only (``add_pct=float("inf")``) and 4% down was
    "STOP-LOSS ... Consider closing" before and "cannot evaluate" after. Which
    answer is right is the owner's to say, so the answer here is the one the
    check of 4bbe2ef gave: every row was measured with that commit's engine file,
    which RETURNED these alerts (it raised on none of the rows). The stop is
    compared first, as it stands; the target only when the stop did not fire, as
    it stands - so that a target which is no number at all is not even looked at
    once the stop has fired (the last rows); and nothing is named, at this check
    or at the next."""
    engine = _engine_holding({'BHP': record}, {'data': [{'symbol': 'BHP', 'last': last}]})
    assert check(engine) == alerts
    assert check(engine) == alerts


@pytest.mark.parametrize('record', [_record(stop_pct=None), _record(add_pct=None), _record(add_pct=_ABSENT),
                                    _record(stop_pct='tight', add_pct=[2.0]), _record(stop_pct=NAN),
                                    _record(add_pct=INF)], ids=_thresholds_of)
def test_without_a_price_a_threshold_is_not_looked_at_and_the_position_is_named_as_unpriced(record):
    """The thresholds are read where the check compares the position's move with
    them, and without a price there is no move: a record whose threshold is no
    number - or not a finite one - is named as a position without a current
    price, like any other, not as a record that cannot be evaluated. That is
    word for word what the check of 4bbe2ef answered for it (measured with that
    commit's engine file: it looked at a record only once it had a price)."""
    engine = _engine_holding({'BHP': record}, {'data': []})
    assert check(engine) == [f'{NO_PRICE_LINE}BHP — stop-loss/target checks were SKIPPED for these positions this cycle '
                             '(data outage?). Verify prices manually.']


@pytest.mark.parametrize('value', [None, True, False, 'n/a', '', 'nan', float('nan'), float('inf'), float('-inf'), [],
                                   [50.0], {}, TOO_LARGE_FOR_A_FLOAT], ids=lambda value: repr(value)[:14])
def test_what_is_no_finite_number_is_nothing_and_not_a_zero(value):
    """``_finite_number`` answers None - not 0, not False - for what is no finite
    number. Nothing the check does shows the difference any more: it asks the
    function about a price (which must be above zero) and about an entry (the
    same), and a zero is refused by both like a None. It did show while a
    threshold was asked the same question, which this unit no longer does (a
    threshold is compared as it stands: ``_threshold``). So the function's own
    word is pinned here, for whoever asks it next. (The engine of 4bbe2ef has
    no such function: it read a price, an entry and a threshold as they stood.)"""
    assert load_loop_engine()._finite_number(value) is None


def test_the_other_pure_functions_say_nothing_with_none_too():
    """The same for the three beside it, each on the plainest case of its
    "nothing": a quote with yesterday's close and no trade or bid has no current
    price; a record ``track_position`` stores for a documented call has no
    problem; a threshold that is None is none - and, the other way, what is a
    number is that number and not None (a zero for a stop, a NaN, an integer too
    large for a float). (4bbe2ef has none of the three.)"""
    engine = load_loop_engine()
    assert engine._current_price({'symbol': 'BHP', 'close': 50.0, 'last': None, 'bid': None}) is None
    assert engine._position_problem(_record()) is None
    assert engine._threshold(None) is None and engine._threshold('tight') is None and engine._threshold([2.0]) is None
    assert engine._threshold(0) == 0 and engine._threshold(0) is not None
    assert engine._threshold('-1.5') == -1.5 and engine._threshold(True) == 1
    assert engine._threshold(TOO_LARGE_FOR_A_FLOAT) == TOO_LARGE_FOR_A_FLOAT
    assert engine._threshold(NAN) != engine._threshold(NAN) and engine._threshold('inf') == INF


@pytest.mark.parametrize('record,expected', [
    # the SIGN of a threshold is not the check's to judge
    (_record(stop_pct=0), 'STOP-LOSS BHP: LONG 350@50.00, now 48.00 (-4.00%). Threshold: 0%. Consider closing.'),
    (_record(stop_pct=0.0), 'STOP-LOSS BHP: LONG 350@50.00, now 48.00 (-4.00%). Threshold: 0.0%. Consider closing.'),
    (_record(stop_pct=1.5), 'STOP-LOSS BHP: LONG 350@50.00, now 48.00 (-4.00%). Threshold: 1.5%. Consider closing.'),
    (_record(stop_pct=-10.0, add_pct=-5.0),
     'TARGET-HIT BHP: LONG 350@50.00, now 48.00 (-4.00%). Threshold: +-5.0%. Consider taking profit or adding.'),
    (_record(stop_pct=-10.0, add_pct=0), None),
    # numbers that are not floats, and text that spells one, compute
    (_record(entry=50, stop_pct=-2, add_pct=3),
     'STOP-LOSS BHP: LONG 350@50.00, now 48.00 (-4.00%). Threshold: -2%. Consider closing.'),
    (_record(entry='50.0', stop_pct='-1.5', add_pct='2.0'),
     'STOP-LOSS BHP: LONG 350@50.00, now 48.00 (-4.00%). Threshold: -1.5%. Consider closing.'),
    (_record(side='SHORT', entry='50.0', stop_pct='-1.5', add_pct='2.0'),
     'TARGET-HIT BHP: SHORT 350@50.00, now 48.00 (+4.00%). Threshold: +2.0%. Consider taking profit or adding.'),
    # the quantity is only printed: whatever it is, the stop is still raised
    (_record(qty=_ABSENT), 'STOP-LOSS BHP: LONG ?@50.00, now 48.00 (-4.00%). Threshold: -1.5%. Consider closing.'),
    (_record(qty=None), 'STOP-LOSS BHP: LONG None@50.00, now 48.00 (-4.00%). Threshold: -1.5%. Consider closing.'),
    (_record(qty=0), 'STOP-LOSS BHP: LONG 0@50.00, now 48.00 (-4.00%). Threshold: -1.5%. Consider closing.'),
    (_record(qty=-350), 'STOP-LOSS BHP: LONG -350@50.00, now 48.00 (-4.00%). Threshold: -1.5%. Consider closing.'),
    (_record(qty=0.4), 'STOP-LOSS BHP: LONG 0.4@50.00, now 48.00 (-4.00%). Threshold: -1.5%. Consider closing.'),
    (_record(side='SHORT'),
     'TARGET-HIT BHP: SHORT 350@50.00, now 48.00 (+4.00%). Threshold: +2.0%. Consider taking profit or adding.'),
    ({**_record(), 'note': 'entered on the breakout', 'opened': '2026-12-08'}, STOP_AT_48),
], ids=lambda value: None if value is None or isinstance(value, str) else repr(value)[:70])
def test_a_record_whose_arithmetic_has_a_meaning_keeps_its_alert(record, expected):
    """A record whose side and entry can be evaluated is evaluated. A stop of 0 (a
    break-even alert) fires as it always did; a threshold of the wrong sign is
    compared as it stands; numbers that are not floats and text that spells a
    number are read as that number; an odd quantity is printed as it is."""
    engine = _engine_holding({'BHP': record}, {'data': [{'symbol': 'BHP', 'last': 48.0}]})
    assert check(engine) == ([expected] if expected else [])


def test_a_record_that_cannot_be_evaluated_is_named_once_even_without_a_price():
    """No quote AND a record that cannot be evaluated: it is named for the record -
    a price would not have helped - and not a second time for the price."""
    engine = _engine_holding({'BHP': _record(side='BUY'), 'PLS': _record(entry=4.58), 'RIO': None}, {'data': []})
    alerts = check(engine)
    assert len(alerts) == 2
    assert alerts[0].startswith(NO_PRICE_LINE + 'PLS — ')
    assert alerts[1].startswith(f"{NO_RECORD_LINE}BHP (side 'BUY' is not LONG or SHORT), RIO (the record is not a dict) — ")
    assert 'BHP' not in alerts[0] and 'RIO' not in alerts[0] and 'PLS' not in alerts[1]


def test_a_position_tracked_under_a_key_that_is_not_text_is_named_not_raised():
    """A key that is not text (a conId as a number: written by hand, or given to
    ``track_position``, which stores it). A quote row names a symbol in text or it
    names nothing - a row whose symbol is that NUMBER prices nothing either - so
    the position has no price, and saying so does not raise (the names are joined
    as text)."""
    engine = _engine_holding({265598: _record(), 'BHP': _record()},
                             {'data': [{'symbol': 265598, 'last': 48.0}, {'symbol': 'BHP', 'last': 50.1}]})
    (alert,) = check(engine)
    assert alert.startswith(NO_PRICE_LINE + '265598 — ')


# What a record can hold for a side and an entry, each with what the monitor may
# make of it (None: the record cannot be evaluated) ...
_sides = st.sampled_from([('LONG', 'LONG'), ('SHORT', 'SHORT'), ('long', None), ('Short', None), ('BUY', None),
                          ('SELL', None), ('', None), ('LONG ', None), (None, None), (1, None), (True, None),
                          (['LONG'], None), (_ABSENT, None)])
_numbers = st.one_of(
    st.floats(min_value=-1000.0, max_value=1000.0, allow_nan=False, allow_infinity=False).map(lambda x: (x, x)),
    st.integers(min_value=-1000, max_value=1000).map(lambda n: (n, float(n))),
    st.floats(min_value=-1000.0, max_value=1000.0, allow_nan=False, allow_infinity=False).map(lambda x: (repr(x), x)),
    st.sampled_from([None, float('nan'), float('inf'), float('-inf'), True, False, 'n/a', '', [], [1.5], {},
                     10 ** 400, _ABSENT]).map(lambda value: (value, None)))
# ... and for a threshold, with what the position's move is compared with: a number
# as it stands - an infinity, a NaN, a bool and an integer too large for a float
# included -, the number that text spells, or NO_NUMBER.
NO_NUMBER = object()
_thresholds = st.one_of(
    st.floats(min_value=-1000.0, max_value=1000.0, allow_nan=False, allow_infinity=False).map(lambda x: (x, x)),
    st.integers(min_value=-1000, max_value=1000).map(lambda n: (n, n)),
    st.floats(min_value=-1000.0, max_value=1000.0, allow_nan=False, allow_infinity=False).map(lambda x: (repr(x), x)),
    st.sampled_from([float('nan'), float('inf'), float('-inf'), True, False, 10 ** 400, -(10 ** 400)]).map(
        lambda value: (value, value)),
    st.sampled_from(['nan', 'inf', '-inf', ' -1.5 ']).map(lambda text: (text, float(text))),
    st.sampled_from([None, 'n/a', '', [], [1.5], {}, _ABSENT]).map(lambda value: (value, NO_NUMBER)))
_quantities = st.sampled_from([350, 0, -5, 0.4, None, 'lots', [], _ABSENT])


@st.composite
def stored_records(draw):
    """A record as ``_state`` can hold it, with (side, entry, stop, target) as the
    monitor may read them - or None when the record cannot be evaluated whatever
    its price is (its side, its entry). A threshold is read as what the move is
    compared with, or as NO_NUMBER."""
    if draw(st.integers(min_value=0, max_value=9)) == 0:
        return draw(st.sampled_from([None, 'LONG 350@50.00', 7, [], ('LONG', 50.0)])), None
    (side, side_read), (entry, entry_read) = draw(_sides), draw(_numbers)
    (stop, stop_read), (add, add_read) = draw(_thresholds), draw(_thresholds)
    record = _record(side=side, entry=entry, stop_pct=stop, add_pct=add, qty=draw(_quantities))
    usable = side_read is not None and entry_read is not None and entry_read > 0
    return record, ((side_read, entry_read, stop_read, add_read) if usable else None)


def what_the_thresholds_say(own: float, stop, add):
    """What a move of ``own`` percent is, against the two thresholds as the monitor
    reads them, in the order it compares them: 'STOP-LOSS', 'TARGET-HIT', None
    (neither) - or the name of the threshold that is no number, when the
    comparison comes to it. The target is not looked at once the stop fires."""
    if stop is NO_NUMBER:
        return 'stop_pct'
    if own <= stop:
        return 'STOP-LOSS'
    if add is NO_NUMBER:
        return 'add_pct'
    return 'TARGET-HIT' if own >= add else None


@_SETTINGS
@given(stored=st.lists(stored_records(), min_size=1, max_size=len(SYMBOLS)), quotes=quote_lists())
def test_whatever_a_record_holds_the_position_is_judged_or_named_and_nothing_is_raised(stored, quotes):
    """For EVERY record. One whose side is not exactly LONG or SHORT, or whose entry
    is not a finite number above zero, is named in the "cannot evaluate" alert,
    priced or not. Any other record without a price is named in the "no current
    price" alert - its thresholds are not looked at. With a price it is judged
    on its own side against its thresholds as they stand, the stop first: a
    STOP-LOSS, a TARGET-HIT or nothing - or, when the threshold the comparison
    comes to is no number at all, it is named in the "cannot evaluate" alert with
    that threshold. Never two of the three, never an exception.

    (What the check of 4bbe2ef did with the same records: the same, for a record
    it could evaluate and a threshold that is a number - also one that is an
    infinity, a NaN or a bool. It raised where this one names: on a record that
    is no dict, on a side or an entry it could not compute with - or it judged
    on them, the wrong way round - and on a threshold that is no number, or is
    text, where the comparison came to it.)"""
    rows, prices = quotes
    records = dict(zip(SYMBOLS, stored))
    engine = _engine_holding({symbol: record for symbol, (record, _) in records.items()}, {'data': rows})
    alerts = check(engine)

    judged = {symbol: [alert for alert in alerts if alert.split(':')[0] in (f'STOP-LOSS {symbol}', f'TARGET-HIT {symbol}')]
              for symbol in records}
    no_price = [alert for alert in alerts if alert.startswith(NO_PRICE_LINE)]
    no_record = [alert for alert in alerts if alert.startswith(NO_RECORD_LINE)]
    assert len(no_price) <= 1 and len(no_record) <= 1
    assert len(alerts) == sum(map(len, judged.values())) + len(no_price) + len(no_record)
    unpriced = no_price[0][len(NO_PRICE_LINE):].split(' — ', 1)[0].split(', ') if no_price else []
    named = no_record[0] if no_record else ''
    for symbol, (record, read) in records.items():
        if read is None:
            assert judged[symbol] == [] and symbol not in unpriced and f'{symbol} (' in named
            assert f'{symbol} (stop_pct ' not in named and f'{symbol} (add_pct ' not in named
            continue
        if symbol not in prices:
            assert judged[symbol] == [] and symbol in unpriced and f'{symbol} (' not in named
            continue
        side, entry, stop, add = read
        own = own_move_pct(side, entry, prices[symbol])
        verdict = what_the_thresholds_say(own, stop, add)
        assert symbol not in unpriced
        if verdict in ('stop_pct', 'add_pct'):
            assert judged[symbol] == [] and f'{symbol} ({verdict} ' in named
            continue
        assert f'{symbol} (' not in named
        assert [alert.split(' ')[0] for alert in judged[symbol]] == ([verdict] if verdict else [])
        if verdict:
            assert f'now {prices[symbol]:.2f} ({own:+.2f}%)' in judged[symbol][0]


# --------------------------------------------------------------------------- the hook

class _Clock:
    def __init__(self, now: float = 1_000_000.0):
        self.now = now

    def time(self) -> float:
        return self.now


class Loop:
    """A running loop between two cycles, with a position check due. ``pass_()`` is
    one call of the hook the runtime makes."""

    def __init__(self, positions, batch, single=None, records=None):
        self.engine, self.quotes = engine_tracking(positions, batch, single)
        self.engine.TradingLoop._state['tracked_positions'].update(records or {})
        self.clock = self.engine.time = _Clock()
        self.slept: list = []
        self.engine.asyncio = SimpleNamespace(sleep=self._sleep)
        self.state = self.engine.TradingLoop._state
        self.state.update(running=True, last_cycle_time=self.clock.now - 1, last_monitor_time=0)

    async def _sleep(self, seconds):
        self.slept.append(seconds)

    def pass_(self):
        return asyncio.run(self.engine.TradingLoop._loop_hook(SimpleNamespace(messages=[])))


def message_of(alerts: list) -> str:
    """The one message the hook injects for ``alerts``, word for word."""
    return (f'[Position Monitor] {len(alerts)} alert(s) detected:\n\n' + '\n'.join(alerts) + '\n\n'
            'Review these alerts and take action if needed. '
            'Use `await MMRHelpers.propose(...)` to create proposals. Be concise — save context.')


@_SETTINGS
@given(positions=positions_lists(), quotes=quote_lists(), wrap=st.data())
def test_through_the_hook_every_answer_ends_in_one_message_or_in_silence_and_the_loop_goes_on(positions, quotes,
                                                                                            wrap):
    """What the model is told is what the hook injects. For every answer and every
    price: the hook returns and the loop continues; nothing is injected exactly
    when every position has a price and none crossed a threshold; otherwise ONE
    message carries the check's alerts, as they are, and its one instruction."""
    rows, prices = quotes
    batch = {'data': rows}
    if not wrap.draw(st.booleans()):
        batch, prices = wrap.draw(st.sampled_from(_answers_without_a_list(rows))), {}
    loop = Loop(positions, batch)
    result = loop.pass_()
    assert result.continue_loop is True
    alerts = check(loop.engine)                                  # the same question, asked again
    holds_exactly(alerts, positions, prices)
    if alerts:
        assert result.inject == [message_of(alerts)] and loop.slept == []
        assert type(result.inject[0]) is loop.engine.User        # a message of the user's kind, not bare text
    else:
        assert result.inject is None and len(loop.slept) == 1
    assert loop.state['last_monitor_time'] == loop.clock.now


class _Stop(BaseException):
    """Not an Exception: what a hook must not swallow."""


@pytest.mark.parametrize('error,shown', [
    (KeyError('entry'), "KeyError: 'entry'"),
    (RuntimeError('the watchlist changed size during iteration'),
     'RuntimeError: the watchlist changed size during iteration'),
    (TypeError("'NoneType' object is not iterable"), "TypeError: 'NoneType' object is not iterable"),
    (ZeroDivisionError('float division by zero'), 'ZeroDivisionError: float division by zero'),
])
def test_a_check_that_raises_all_the_same_reaches_the_model_as_one_alert_naming_every_position(error, shown):
    """The check is written not to raise. If it does, the hook does not: the model
    is told that no stop was looked at, for which positions, and why - in the one
    message, with the one instruction, and the loop goes on. (Before the repair the
    exception left the hook: nothing was injected on that pass or on any later
    one.)"""
    loop = Loop([LONG_FROM_50, ('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5)], {'data': []})

    async def broken(cls):
        raise error

    loop.engine.TradingLoop._check_tracked_positions = classmethod(broken)
    result = loop.pass_()
    alert = (f'{FAILED_LINE}({shown}) — stop-loss/target checks were SKIPPED for BHP, PLS this cycle. '
             'Verify prices manually.')
    assert result.inject == [message_of([alert])] and result.continue_loop is True
    assert result.inject[0].count('MMRHelpers.') == 1 and 'approve' not in result.inject[0].lower()
    assert loop.state['last_monitor_time'] == loop.clock.now      # the next check is one interval away, as ever
    assert loop.slept == []


def test_the_failure_alert_names_positions_whatever_their_keys_are():
    loop = Loop([LONG_FROM_50], {'data': []}, records={265598: _record()})

    async def broken(cls):
        raise RuntimeError('boom')

    loop.engine.TradingLoop._check_tracked_positions = classmethod(broken)
    (message,) = loop.pass_().inject
    assert 'SKIPPED for BHP, 265598 this cycle' in message


@pytest.mark.parametrize('empties_the_watchlist', [False, True],
                         ids=['the only position is tracked under an empty name',
                              'the watchlist is emptied while the check runs'])
def test_the_failure_alert_says_every_tracked_position_when_it_has_no_name_to_give(empties_the_watchlist):
    """The two ways the names of the watchlist join to nothing when a check fails:
    the one position is tracked under "" (``track_position`` stores that like any
    other symbol), or the watchlist is empty by the time the hook reads it. The
    alert then says "every tracked position" where the names would stand - not
    "SKIPPED for  this cycle", which names nothing and reads as a typing error."""
    loop = Loop([('BHP' if empties_the_watchlist else '', 'LONG', 50.00, 350, -1.5, 2.0)], {'data': []})

    async def broken(cls):
        if empties_the_watchlist:
            cls._state['tracked_positions'].clear()
        raise RuntimeError('boom')

    loop.engine.TradingLoop._check_tracked_positions = classmethod(broken)
    alert = (f'{FAILED_LINE}(RuntimeError: boom) — stop-loss/target checks were SKIPPED for every tracked position '
             'this cycle. Verify prices manually.')
    assert loop.pass_().inject == [message_of([alert])]


@pytest.mark.parametrize('stop', [asyncio.CancelledError(), _Stop()], ids=['cancelled', 'a BaseException'])
def test_the_hook_does_not_swallow_a_cancellation(stop):
    """Only an ordinary exception becomes an alert. A cancelled hook is cancelled:
    turning that into "MONITORING DEGRADED" would keep a loop alive that its
    runtime is stopping."""
    loop = Loop([LONG_FROM_50], {'data': []})

    async def stopped(cls):
        raise stop

    loop.engine.TradingLoop._check_tracked_positions = classmethod(stopped)
    with pytest.raises(type(stop)):
        loop.pass_()


@pytest.mark.parametrize('while_asking_for', ['the batch', 'the quote of one symbol'])
def test_a_cancellation_that_arrives_while_quotes_are_asked_for_leaves_the_check_and_the_hook(while_asking_for):
    """The same through the check as it is. A cancellation raised while the batch
    is awaited - or, the batch having failed, while one symbol's quote is - is not
    one of the failures the check reads as "no quote": it leaves the check and the
    hook, no alert is made of it and no further quote is asked for."""
    positions = [LONG_FROM_50, ('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5)]
    if while_asking_for == 'the batch':
        loop, asked = Loop(positions, asyncio.CancelledError()), [('batch', ['BHP', 'PLS'], '', '')]
    else:
        loop = Loop(positions, RuntimeError('snapshot-batch failed'), single={'BHP': asyncio.CancelledError()})
        asked = [('batch', ['BHP', 'PLS'], '', ''), ('single', 'BHP', '', '')]
    with pytest.raises(asyncio.CancelledError):
        loop.pass_()
    assert loop.quotes.asked == asked


def test_a_helper_that_is_not_there_at_all_is_a_degraded_monitor_not_a_dead_hook():
    """The 'mmr' skill not loaded: ``MMRHelpers`` is no helper. Asking it fails for
    the batch and for every symbol - and the model is told its positions are not
    being watched."""
    loop = Loop([LONG_FROM_50, ('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5)], None)
    loop.engine.MMRHelpers = None
    (message,) = loop.pass_().inject
    assert NO_PRICE_LINE + 'BHP, PLS — ' in message


@pytest.mark.parametrize('batch', [TIMED_OUT, UNPARSEABLE, {'data': [None, 'BHP 48.00', 7]}, {'data': GOOD_ROW},
                                   {'data': [{'symbol': ['BHP'], 'last': 48.0}]},
                                   {'data': [{'symbol': 'BHP', 'last': 10 ** 400}]},
                                   {'data': [{'symbol': 'BHP', 'last': None, 'bid': None, 'ask': None, 'close': 50.0,
                                              'previous_close': 50.0}]}],
                         ids=['timed out', 'not JSON', 'entries that are not rows', 'one quote, not a list',
                              'a symbol that cannot be a key', 'a number too large for a float',
                              'a closed venue: only the previous close'])
def test_an_outage_is_reported_on_every_pass_for_as_long_as_it_lasts(batch):
    """Not once and then never again: each monitor interval of the outage puts the
    alert before the model, and the pass after the quotes are back is judged. A
    venue that is closed is such an outage for as long as it is closed: its quote
    has yesterday's close and nothing else, so every pass names the position - a
    message, and a turn of the model, per pass."""
    loop = Loop([LONG_FROM_50], batch)
    interval = loop.engine.TradingLoop.config['monitor_interval_seconds']
    for _ in range(3):
        (message,) = loop.pass_().inject
        assert NO_PRICE_LINE + 'BHP — ' in message
        loop.clock.now += interval
        loop.state['last_cycle_time'] = loop.clock.now - 1
    loop.quotes.batch = {'data': [{'symbol': 'BHP', 'last': 48.0}]}
    assert loop.pass_().inject == [message_of([STOP_AT_48])]
    assert len(loop.quotes.asked) == 4 and all(asked[0] == 'batch' for asked in loop.quotes.asked)


def test_every_combination_of_the_three_degraded_alerts_and_a_judgement_reaches_the_model_in_one_message():
    """A stop, a position without a price and a record that cannot be evaluated, in
    one pass: one message, three alerts, each said once."""
    loop = Loop([LONG_FROM_50, ('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5)], {'data': [{'symbol': 'BHP', 'last': 48.0}]},
                records={'RIO': _record(side='BUY')})
    (message,) = loop.pass_().inject
    assert message.startswith('[Position Monitor] 3 alert(s) detected:\n\n' + STOP_AT_48 + '\n' + NO_PRICE_LINE + 'PLS — ')
    assert f"\n{NO_RECORD_LINE}RIO (side 'BUY' is not LONG or SHORT) — " in message
    assert message.count('MONITORING DEGRADED') == 2 and message.count('MMRHelpers.') == 1
    assert (message.count(STOP_AT_48), message.count(NO_PRICE_LINE), message.count(NO_RECORD_LINE)) == (1, 1, 1)


# --------------------------------------------------------------------------- what track_position stores

# ``track_position`` checks nothing: it stores the side in capitals and the numbers through float() and int(),
# whatever they are. So a position can be on the watchlist that its documentation does not describe - tracked
# with the side of the order that opened it, with a blank after the side, with an entry of 0. Whether the CALL
# should refuse such a position is the owner's decision (tests/test_loop_engine_monitor.py,
# DECISION_TRACK_POSITION: refusing means raising, and an exception ends the block the call is written in).
# What the MONITOR makes of the record does not wait for that decision, and is stated here through the call
# itself: (the call, why the record it leaves cannot be evaluated).
TRACKED_AND_NOT_EVALUABLE = [
    (('BHP', 'buy', 50.0, 350), "side 'BUY' is not LONG or SHORT"),
    (('BHP', 'sell', 50.0, 350), "side 'SELL' is not LONG or SHORT"),
    (('BHP', 'SELL', 50.0, 350), "side 'SELL' is not LONG or SHORT"),
    (('BHP', 'long ', 50.0, 350), "side 'LONG ' is not LONG or SHORT"),
    (('BHP', ' short', 50.0, 350), "side ' SHORT' is not LONG or SHORT"),
    (('BHP', 'B', 50.0, 350), "side 'B' is not LONG or SHORT"),
    (('BHP', '', 50.0, 350), "side '' is not LONG or SHORT"),
    (('BHP', 'LONGS', 50.0, 350), "side 'LONGS' is not LONG or SHORT"),
    (('BHP', 'LONG', 0, 350), 'entry 0.0 is not a finite number above 0'),
    (('BHP', 'SHORT', '0', 350), 'entry 0.0 is not a finite number above 0'),
    (('BHP', 'LONG', -50.0, 350), 'entry -50.0 is not a finite number above 0'),
    (('BHP', 'LONG', float('nan'), 350), 'entry nan is not a finite number above 0'),
    (('BHP', 'LONG', float('inf'), 350), 'entry inf is not a finite number above 0'),
]


@pytest.mark.parametrize('move', [-0.04, 0.04], ids=['4% down', '4% up'])
@pytest.mark.parametrize('position,reason', TRACKED_AND_NOT_EVALUABLE,
                         ids=[' '.join(repr(part) for part in position[1:]) for position, _ in TRACKED_AND_NOT_EVALUABLE])
def test_a_position_tracked_with_what_the_monitor_cannot_evaluate_is_named_at_every_check_and_never_judged(
        position, reason, move):
    """Before the repair `track_position("BHP", "buy", 50, 350)` was read as a SHORT:
    a 4% rise was "STOP-LOSS ... Consider closing" and a 4% fall "TARGET-HIT ...
    Consider taking profit or adding" - on a long that was 4% down. 'long ' (a
    blank after it) the same; an entry of 0 raised ZeroDivisionError out of the
    check and out of the hook. Now, 4% up or 4% down: no STOP-LOSS and no
    TARGET-HIT for the position at all - one alert that names it, with what is
    wrong with what was tracked and what to do about it - on every check, while
    the position beside it is judged as ever."""
    quotes = {'data': [{'symbol': 'BHP', 'last': 50.0 * (1 + move)}, {'symbol': 'CBA', 'last': 97.0}]}
    engine, _ = engine_tracking([position, ('CBA', 'LONG', 100.0, 350, -1.5, 2.0)], quotes)
    expected = [
        'STOP-LOSS CBA: LONG 350@100.00, now 97.00 (-3.00%). Threshold: -1.5%. Consider closing.',
        f'{NO_RECORD_LINE}BHP ({reason}) — stop-loss/target checks were SKIPPED for these positions this cycle. '
        'Untrack them and track them again with valid values (track_position).']
    assert check(engine) == expected
    assert check(engine) == expected                              # and again at the next check


@_SETTINGS
@given(side=st.one_of(st.text(max_size=8), st.sampled_from(['buy', 'sell', 'BUY', 'SELL', 'long ', ' LONG', 'short\n',
                                                             'L O N G', 'Long ', 'LONG', 'SHORT', 'short', 'Long',
                                                             'sHoRt'])),
       move=st.sampled_from([-0.04, 0.04]))
def test_whatever_text_is_tracked_as_the_side_the_advice_is_never_the_wrong_way_round(side, move):
    """For EVERY string - ``track_position`` takes them all: when its capitals spell
    LONG or SHORT, a 4% move against the position is a STOP-LOSS and one in its
    favour a TARGET-HIT; when they do not, the position gets no judgement at all
    and is named with the side it holds. Never a stop for a gain, never a target
    for a loss - the half of BUG-100's third behaviour that is the monitor's."""
    engine, _ = engine_tracking([('BHP', side, 50.0, 350, -1.5, 2.0)],
                                {'data': [{'symbol': 'BHP', 'last': 50.0 * (1 + move)}]})
    (alert,) = check(engine)
    stored = side.upper()
    if stored in ('LONG', 'SHORT'):
        against = (move < 0) if stored == 'LONG' else (move > 0)
        assert alert.startswith(f"{'STOP-LOSS' if against else 'TARGET-HIT'} BHP: {stored} 350@50.00, ")
    else:
        assert alert.startswith(f'{NO_RECORD_LINE}BHP (side {stored!r} is not LONG or SHORT) — ')
        assert 'STOP-LOSS' not in alert and 'TARGET-HIT' not in alert


def test_a_position_tracked_with_an_order_side_reaches_the_model_through_the_hook_on_every_pass():
    """What the model is told is what the hook injects: the position it tracked as
    "BUY" is named in the one message of each monitor pass, beside the stop of the
    position next to it - until it is untracked and tracked again as a LONG, after
    which it is judged."""
    loop = Loop([('BHP', 'BUY', 50.0, 350), ('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5)],
                {'data': [{'symbol': 'BHP', 'last': 48.0}, {'symbol': 'PLS', 'last': 4.80}]})
    interval = loop.engine.TradingLoop.config['monitor_interval_seconds']
    named = (f"{NO_RECORD_LINE}BHP (side 'BUY' is not LONG or SHORT) — stop-loss/target checks were SKIPPED for these "
             'positions this cycle. Untrack them and track them again with valid values (track_position).')
    stop_of_the_short = 'STOP-LOSS PLS: SHORT 3800@4.58, now 4.80 (-4.80%). Threshold: -3.0%. Consider closing.'
    for _ in range(2):
        assert loop.pass_().inject == [message_of([stop_of_the_short, named])]
        loop.clock.now += interval
        loop.state['last_cycle_time'] = loop.clock.now - 1
    asyncio.run(loop.engine.untrack_position('BHP'))
    asyncio.run(loop.engine.track_position('BHP', 'LONG', 50.0, 350))
    assert loop.pass_().inject == [message_of([stop_of_the_short, STOP_AT_48])]


# What the documentation of ``track_position`` does not describe either, and the monitor CAN evaluate: the
# arithmetic has a meaning, so the position is judged on the numbers as they stand - exactly as before the
# repair. Nothing here is repaired, and nothing here is endorsed: these are the positions only a refusal at the
# call could keep off the watchlist, and that is the decision. (the call, the last trade, the one alert)
TRACKED_AND_JUDGED_AS_GIVEN = [
    # a stop that is not a loss: break-even alerts at the entry; a stop of +1.5 alerts on a GAIN below 1.5%
    (('BHP', 'LONG', 50.0, 350, 0, 2.0), 49.99,
     'STOP-LOSS BHP: LONG 350@50.00, now 49.99 (-0.02%). Threshold: 0.0%. Consider closing.'),
    (('BHP', 'LONG', 50.0, 350, 1.5, 2.0), 50.50,
     'STOP-LOSS BHP: LONG 350@50.00, now 50.50 (+1.00%). Threshold: 1.5%. Consider closing.'),
    # a target that is not a gain: reached at the entry, and on a loss smaller than it
    (('BHP', 'LONG', 50.0, 350, -1.5, 0), 50.00,
     'TARGET-HIT BHP: LONG 350@50.00, now 50.00 (+0.00%). Threshold: +0.0%. Consider taking profit or adding.'),
    (('BHP', 'LONG', 50.0, 350, -1.5, -2.0), 49.50,
     'TARGET-HIT BHP: LONG 350@50.00, now 49.50 (-1.00%). Threshold: +-2.0%. Consider taking profit or adding.'),
    # a quantity that is not a number of shares held: it is only printed (and truncated: 0.4 reads 0)
    (('BHP', 'LONG', 50.0, 0), 48.00,
     'STOP-LOSS BHP: LONG 0@50.00, now 48.00 (-4.00%). Threshold: -1.5%. Consider closing.'),
    (('BHP', 'LONG', 50.0, 0.4), 48.00,
     'STOP-LOSS BHP: LONG 0@50.00, now 48.00 (-4.00%). Threshold: -1.5%. Consider closing.'),
    (('BHP', 'SHORT', 50.0, -350), 52.00,
     'STOP-LOSS BHP: SHORT -350@50.00, now 52.00 (-4.00%). Threshold: -1.5%. Consider closing.'),
]


@pytest.mark.parametrize('position,last,alert', TRACKED_AND_JUDGED_AS_GIVEN,
                         ids=[' '.join(repr(part) for part in position[1:]) for position, _, _ in
                              TRACKED_AND_JUDGED_AS_GIVEN])
def test_today_a_threshold_of_the_wrong_sign_and_a_quantity_that_is_not_held_are_judged_as_they_stand(
        position, last, alert):
    """TODAY, as it was before the repair and not endorsed: a stop that is not
    negative, a target that is not positive and a quantity of zero or less are
    stored by ``track_position`` and the position is judged on them as given."""
    engine, _ = engine_tracking([position], {'data': [{'symbol': 'BHP', 'last': last}]})
    assert check(engine) == [alert]


def test_with_no_configured_threshold_track_position_stores_the_engines_own_minus_1_5_and_2_0(capsys):
    """TODAY, as it was before the repair: called without thresholds,
    ``track_position`` takes them from the configuration - and when the
    configuration has no such key (it can be assigned whole), from the engine's
    own -1.5 and 2.0. The statement is 4bbe2ef's, word for word, and the unit
    leaves it. It was held until now only by the generated property over every
    call (tests/test_loop_engine_exits.py), which draws this case in some of its
    examples: in a pass of wrong changes over the engine, a default of -2.5 for
    -1.5 once went through a whole run of it. A sampler holds a rule most of the
    time; this case holds it every time."""
    engine = load_loop_engine(helpers=Quotes({'data': []}))
    del engine.TradingLoop.config['monitor_stop_pct'], engine.TradingLoop.config['monitor_add_pct']
    asyncio.run(engine.track_position('BHP', 'LONG', 50.0, 350))
    assert engine.TradingLoop._state['tracked_positions'] == {
        'BHP': {'side': 'LONG', 'entry': 50.0, 'qty': 350, 'stop_pct': -1.5, 'add_pct': 2.0}}
    assert capsys.readouterr().out == '[Position Monitor] Tracking BHP LONG 350@50.0 (stop: -1.5%, add: 2.0%)\n'


SHORT_STOPPED_AT_52 = 'STOP-LOSS BHP: SHORT 350@50.00, now 52.00 (-4.00%). Threshold: -1.5%. Consider closing.'
SHORT_AT_ITS_TARGET_AT_48 = ('TARGET-HIT BHP: SHORT 350@50.00, now 48.00 (+4.00%). Threshold: +2.0%. '
                             'Consider taking profit or adding.')

# decision needed: should a threshold that is NaN be named, and is an infinite threshold the way to say no target / no stop?
# ``track_position`` stores float("inf"), float("-inf") and float("nan") - and the texts "inf" and "nan", which
# float() reads - like any other number, as it always did, and the monitor compares what is stored as it stands.
# Every answer below is the one the check of 4bbe2ef gave for the same call and the same last trade, measured with
# that commit's engine file. (the call, the last trade, the alerts)
TRACKED_WITH_A_THRESHOLD_THAT_IS_NOT_FINITE = [
    # a stop only: an infinite target
    (('BHP', 'LONG', 50.0, 350, -1.5, INF), 48.0, [STOP_AT_48]),
    (('BHP', 'LONG', 50.0, 350, -1.5, INF), 52.0, []),
    (('BHP', 'SHORT', 50.0, 350, -1.5, INF), 52.0, [SHORT_STOPPED_AT_52]),
    (('BHP', 'SHORT', 50.0, 350, -1.5, 'inf'), 52.0, [SHORT_STOPPED_AT_52]),
    (('BHP', 'SHORT', 50.0, 350, -1.5, 'inf'), 48.0, []),
    # a target only: a stop of minus infinity
    (('BHP', 'LONG', 50.0, 350, -INF, 2.0), 52.0, [TARGET_AT_52]),
    (('BHP', 'LONG', 50.0, 350, -INF, 2.0), 48.0, []),
    (('BHP', 'SHORT', 50.0, 350, '-inf', 2.0), 48.0, [SHORT_AT_ITS_TARGET_AT_48]),
    (('BHP', 'SHORT', 50.0, 350, '-inf', 2.0), 52.0, []),
    # a NaN is never crossed: the position is judged on its other threshold
    (('BHP', 'LONG', 50.0, 350, NAN, 2.0), 48.0, []),
    (('BHP', 'LONG', 50.0, 350, NAN, 2.0), 52.0, [TARGET_AT_52]),
    (('BHP', 'LONG', 50.0, 350, -1.5, NAN), 48.0, [STOP_AT_48]),
    (('BHP', 'LONG', 50.0, 350, -1.5, NAN), 52.0, []),
    (('BHP', 'SHORT', 50.0, 350, -1.5, 'nan'), 52.0, [SHORT_STOPPED_AT_52]),
    (('BHP', 'SHORT', 50.0, 350, -1.5, 'nan'), 48.0, []),
    (('BHP', 'LONG', 50.0, 350, NAN, NAN), 48.0, []),
    # the infinity of the other sign is crossed at every price
    (('BHP', 'LONG', 50.0, 350, INF, 2.0), 50.0, [_stopped('50.00', '+0.00', 'inf')]),
    (('BHP', 'LONG', 50.0, 350, -1.5, -INF), 50.0, [_reached('50.00', '+0.00', '-inf')]),
]


@pytest.mark.parametrize('position,last,alerts', TRACKED_WITH_A_THRESHOLD_THAT_IS_NOT_FINITE,
                         ids=[' '.join(repr(part) for part in position[1:]) + f' at {last}' for position, last, _ in
                              TRACKED_WITH_A_THRESHOLD_THAT_IS_NOT_FINITE])
def test_today_a_threshold_that_is_not_finite_is_stored_and_compared_as_it_stands(position, last, alerts):
    """decision needed: should a threshold that is NaN be named, and is an infinite
    threshold the way to say no target / no stop?

    TODAY, as it was before the repair, and not endorsed: `track_position("BHP",
    "LONG", 50, 350, -1.5, float("inf"))` - a position tracked with a stop only -
    is judged on its stop, and an infinite target is never reached; a stop of
    minus infinity leaves the target only; a NaN is never crossed. The repair as
    first built named such a position at every check and never judged it, which
    took away the STOP-LOSS the old check gave it on a current price. The
    answers here are the old check's (the engine file of 4bbe2ef returned each
    of them), with the position beside it judged as ever, at this check and at
    the next."""
    quotes = {'data': [{'symbol': 'BHP', 'last': last}, {'symbol': 'CBA', 'last': 97.0}]}
    engine, _ = engine_tracking([position, ('CBA', 'LONG', 100.0, 350, -1.5, 2.0)], quotes)
    expected = alerts + ['STOP-LOSS CBA: LONG 350@100.00, now 97.00 (-3.00%). Threshold: -1.5%. Consider closing.']
    assert check(engine) == expected
    assert check(engine) == expected


# One thing ``track_position`` stores still makes the ENGINE raise: a symbol that is not text. Not in the check -
# that names such a position (it used to raise there too, where it joined the names) - but in the two lines that
# print the watchlist: the hook's cycle pass and ``TradingLoop.start()`` join its keys as text. That is the
# engine as it was before the unit, and the unit leaves it: a block that calls the hook or ``start()`` would run
# on where it ends today (tests/test_loop_engine_exits.py, part 4, is about what that means), and the refusal
# that would keep such a symbol off the watchlist is the owner's decision (DECISION_TRACK_POSITION).
@pytest.mark.parametrize('symbol,found', [(265598, 'int'), (None, 'NoneType'), (('BHP',), 'tuple')],
                         ids=['a conId', 'None', 'a tuple'])
def test_today_a_symbol_that_is_not_text_is_stored_and_every_cycle_pass_and_start_raise_on_it(symbol, found):
    """TODAY, and not endorsed. ``track_position(265598, "LONG", ...)`` - a conId
    where a symbol belongs - is stored, as it always was. The position check names
    the position at every pass (that much is the repair: the check raised where
    it joined the names). The rest is as it was before the repair: while such a
    symbol is tracked, every cycle that falls due is counted, uses up its preset
    and restarts both timers - and then ends in TypeError out of the hook, before
    the prompt is built: NO cycle prompt reaches the model, cycle after cycle. And
    ``start_trading_loop()`` marks the loop running, registers the hook - and
    raises the same error out of the block that called it. Untracked, the next
    cycle is injected."""
    loop = Loop([(symbol, 'LONG', 50.0, 350, -1.5, 2.0)], {'data': []})
    state, error = loop.state, f'sequence item 0: expected str instance, {found} found'
    assert list(state['tracked_positions']) == [symbol]

    (message,) = loop.pass_().inject                               # a check is due: named, like any unpriced position
    assert f'{NO_PRICE_LINE}{symbol} — ' in message

    for cycle in (1, 2):                                           # a cycle is due, and the one after it
        state['last_cycle_time'] = 0
        with pytest.raises(TypeError) as raised:
            loop.pass_()
        assert str(raised.value) == error
        assert (state['cycle'], state['preset_index']) == (cycle, cycle)
        assert state['last_cycle_time'] == state['last_monitor_time'] == loop.clock.now

    state['running'] = False
    with pytest.raises(TypeError) as raised:
        asyncio.run(loop.engine.start_trading_loop())
    assert str(raised.value) == error
    assert state['running'] is True and loop.engine.hooks == ['mmr_trading_loop']

    asyncio.run(loop.engine.untrack_position(symbol))
    (prompt,) = loop.pass_().inject                                # start() made a cycle due: now it is injected
    assert prompt.startswith('[Trading Loop] Cycle 1 ')


# --------------------------------------------------------------------------- what the repair costs, and when

CLOSED_VENUE = {'data': [{'symbol': 'BHP', 'last': None, 'bid': None, 'ask': None, 'close': 50.0,
                          'previous_close': 50.0}]}


@pytest.mark.parametrize('scan_interval,cycles,turns,checks', [(120, 30, 0, 30), (900, 4, 16, 20), (3600, 1, 19, 20)],
                         ids=['the shipped intervals', 'a cycle every 15 minutes', 'a cycle an hour'])
def test_an_hour_of_a_closed_venue_is_a_turn_per_position_check_between_cycles_and_none_for_a_cycles_own_check(
        scan_interval, cycles, turns, checks):
    """What a position that cannot be priced costs, in turns of the model. One long
    is tracked and its venue is closed for the hour: the quote has yesterday's
    close and nothing else. Before the repair that close was taken for the price
    and the monitor was silent; now every position check names the position.

    When the checks are made is the engine's scheduling (BUG-341, repaired since:
    tests/test_loop_engine_monitor.py). Every cycle makes one at its start, and
    what it finds is injected after the cycle's prompt - in the turn the cycle
    takes anyway; between two cycles a check is made when the monitor's interval
    is up, and each of THOSE messages is a turn of the model of its own. With the
    shipped intervals - a cycle every 120 s, a check every 180 s - that is thirty
    checks in the hour and no turn beside the thirty cycles. With a cycle every 15
    minutes there are 20 checks, 16 of them a turn of their own; with one cycle an
    hour 20, and 19.

    (Before that repair a cycle restarted the monitor's timer and checked nothing:
    this test stated 30 cycles and no check at all with the shipped intervals, 16
    with a cycle every 15 minutes, 19 with one an hour.)"""
    loop = Loop([LONG_FROM_50], CLOSED_VENUE)
    loop.state['running'] = False
    asyncio.run(loop.engine.start_trading_loop(scan_interval_seconds=scan_interval))
    assert loop.engine.TradingLoop.config['monitor_interval_seconds'] == 180
    named = message_of([f'{NO_PRICE_LINE}BHP — stop-loss/target checks were SKIPPED for these positions this cycle '
                        '(data outage?). Verify prices manually.'])
    started, seen = loop.clock.now, {'cycles': 0, 'messages': 0}
    while loop.clock.now - started < 3600:
        result = loop.pass_()
        if not result.inject:
            assert loop.slept[-1] > 0                              # (a hook that sleeps for no time would spin here)
            loop.clock.now += loop.slept[-1]                       # nothing was due: the hook slept, the model had no turn
            continue
        if result.inject == [named]:
            seen['messages'] += 1
        else:
            assert result.inject[0].startswith('[Trading Loop] Cycle ')
            assert result.inject[1:] == [named]                    # the cycle's own check, told with its prompt
            seen['cycles'] += 1
        loop.clock.now += 1                                        # the model's turn
    assert seen == {'cycles': cycles, 'messages': turns} and len(loop.quotes.asked) == checks


def test_today_the_watchlist_is_kept_in_the_loaded_module_and_nowhere_else():
    """TODAY, as it was before the repair and not endorsed: the tracked positions
    are state of the ``TradingLoop`` class of the module that was loaded, written
    nowhere. Stopping and starting the loop keeps them. A module that is loaded
    again - a new session, the skill loaded a second time - starts with none, and
    nothing says that the positions tracked before are no longer watched."""
    engine, _ = engine_tracking([LONG_FROM_50, ('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5)], {'data': []})
    for start_or_stop in (engine.start_trading_loop, engine.stop_trading_loop, engine.start_trading_loop):
        asyncio.run(start_or_stop())
    assert asyncio.run(engine.trading_loop_status())['tracked_symbols'] == ['BHP', 'PLS']

    loaded_again = load_loop_engine(helpers=Quotes({'data': []}))
    assert asyncio.run(loaded_again.trading_loop_status())['tracked_symbols'] == []
    assert check(loaded_again) == []                               # nothing to say: nothing is watched
    assert asyncio.run(engine.trading_loop_status())['tracked_symbols'] == ['BHP', 'PLS']
