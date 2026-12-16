"""What the fill pairing answers, to the last bit, recorded BEFORE it was moved.

`pair_fills_long_only`, `fill_price_or_none` and `fill_order_key` lived inline
in trader/data/event_store.py at bb94882. They were moved to a pure module so
they could carry contracts and be mutation-tested. A move must not change an
answer, so this file was written first, on the unmodified code, and records
the answers:

* a digest over the results for 4,000 generated fill sequences - clean books,
  fractional and dust-sized quantities, unknown and impossible prices, rows
  that are not fills, order keys, several strategies and instruments, six- and
  seven-field rows, magnitudes next to the float limits;
* the same through the real call path: `EventStore.realized_pnl_by_strategy`
  over a temporary database holding 150 generated books;
* the two helpers over a grid of values;
* a few answers written out, so a difference can be read and not only detected.

Everything is imported from trader.data.event_store, the path every caller
uses. Floats are compared by their hexadecimal form: equal means identical.

The generator below is a 64-bit LCG written out here, so the corpus does not
depend on the `random` module's algorithms or on the platform's libm.

IF A DIGEST CHANGES: the pairing answers differently for some input. If that
is intended (a reviewed behaviour change), print the new digests with

    python -m pytest tests/test_fill_pairing_characterization.py -q -s -k digest

and replace the constants in the same commit that explains the change. If it
is not intended, the change is wrong.
"""
import datetime as dt
import hashlib
import json
import math
import sys
from types import SimpleNamespace

import pytest

from trader.data import event_store as event_store_module
from trader.data.event_store import (EventStore, EventType, TradingEvent, fill_order_key,
                                     fill_price_or_none, pair_fills_long_only)

T0 = dt.datetime(2026, 1, 5, 9, 30)

# Recorded at bb94882, before the extraction.
PAIRING_DIGEST = '7d6fbd17811201a787b2e0bcff2d72d2e3eeefb8c37008543fa9e6df9f79f6f9'
STORE_DIGEST = 'fb9759b2706d9b2bbef16c1d92076a1e0bea18a2d7ee7b40e7e0a887cd5f923f'
HELPERS_DIGEST = '66f2989e76392592ad961de26b6573e68f88f92b8d43261b7679392f10931eb7'


class _Lcg:
    """Knuth's MMIX constants; the high bits are the output."""

    def __init__(self, seed):
        self.state = seed % 2 ** 64

    def below(self, n):
        self.state = (self.state * 6364136223846793005 + 1442695040888963407) % 2 ** 64
        return (self.state >> 33) % n

    def pick(self, values):
        return values[self.below(len(values))]

    def chance(self, percent):
        return self.below(100) < percent


def _canonical(value):
    if isinstance(value, bool) or value is None or isinstance(value, (int, str)):
        return value
    if isinstance(value, float):
        return 'f:' + (value.hex() if math.isfinite(value) else repr(value))
    if isinstance(value, dt.datetime):
        return 't:' + value.isoformat()
    if isinstance(value, dict):
        return {str(key): _canonical(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    raise TypeError(f'no canonical form for {type(value).__name__}')


def _digest(value):
    text = json.dumps(_canonical(value), sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(text.encode()).hexdigest()


QUANTITIES = [1, 2, 3, 5, 10, 25, 100, 250, 0.5, 0.1, 0.3, 7.25, 33.333333333333336, 123456.789, 1e6,
              1e-9, 2e-9, 1.5e-9, 3e-9, 1e-12, 1e15, 1e300, 1e308, 5e-324]
NOT_QUANTITIES = [0, 0.0, -1, -0.0, float('nan'), float('inf'), float('-inf'), True, False, None, '',
                  'ten', '5', ' 7 ', 10 ** 400]
PRICES = [10.0, 11.0, 12.5, 9.0, 0.01, 1e-4, 99999.99, 3.3333333333333335, 100, '12.5', 1e-9, 1e15,
          1e300, 1.7976931348623155e308]
NOT_PRICES = [None, 0, 0.0, -1.0, float('nan'), float('inf'), sys.float_info.max, True, False,
              'missing', 10 ** 400]
SIDES = ['BUY', 'SELL', 'BUY', 'SELL', 'BUY', 'SELL', 'BUY', 'SELL', 'buy', 'sell', 'Buy', 'sElL',
         '', None, 'HOLD', 'SELL ']
ORDERS = [None, None, 'a', 'b', 'c', 'broker:U1:perm:1', 'order:7', '']
STRATEGIES = ['orb_a', 'orb_a', 'vwap_b', '', 'global']
CONIDS = [1, 1, 2, 0, None]


def _row(lcg, index, keys, previous, *, wild):
    quantity = lcg.pick(QUANTITIES if wild else QUANTITIES[:15])
    if lcg.chance(45):
        quantity = (1 + lcg.below(50_000)) / lcg.pick([1, 1, 100, 10_000])
    if wild and lcg.chance(10):
        quantity = lcg.pick(NOT_QUANTITIES)
    price = lcg.pick(PRICES if wild else PRICES[:10])
    if lcg.chance(45):
        price = (1 + lcg.below(400_000)) / lcg.pick([100, 10_000])
    if lcg.chance(12 if wild else 4):
        price = lcg.pick(NOT_PRICES)
    side = lcg.pick(SIDES if wild else SIDES[:8])
    # Most rows trade the sequence's own one or two books, and a row often
    # continues the order of the row before it: lots are built, closed in
    # partial fills, and oversold. The rest are strangers.
    strategy, conid = lcg.pick(keys) if lcg.chance(85) else (lcg.pick(STRATEGIES), lcg.pick(CONIDS))
    row = (strategy, conid, side, quantity, price, T0 + dt.timedelta(seconds=index))
    if previous is not None and len(previous) > 6 and lcg.chance(40):
        return row[:2] + (previous[2],) + row[3:] + (previous[6],)
    return row + (lcg.pick(ORDERS),) if lcg.chance(75) else row


def _sequences(seed, count, *, wild):
    lcg = _Lcg(seed)
    for _ in range(count):
        keys = [(lcg.pick(STRATEGIES), lcg.pick(CONIDS)) for _ in range(1 + lcg.below(2))]
        rows = []
        for index in range(lcg.below(18)):
            rows.append(_row(lcg, index, keys, rows[-1] if rows else None, wild=wild))
        yield rows


def _pairing_answers():
    answers = []
    for wild in (False, True):
        for rows in _sequences(20261113 + wild, 2_000, wild=wild):
            closed, open_lots, unmatched = pair_fills_long_only(rows)
            answers.append([closed, open_lots, unmatched])
    return answers


def test_the_pairing_digest_is_the_one_recorded_before_the_move(capsys):
    answers = _pairing_answers()
    # The corpus is not degenerate: it closes trades, leaves lots, merges
    # partial fills, withholds PnL and counts unmatched sells.
    trades = [trade for closed, _lots, _unmatched in answers for trade in closed]
    assert len(answers) == 4_000
    assert len(trades) > 4_000
    assert sum(1 for trade in trades if trade['fills'] > 1) > 400
    assert sum(1 for trade in trades if trade['pnl'] is None) > 800
    assert sum(1 for trade in trades if trade['pnl'] is not None) > 3_000
    assert sum(len(lots) for _closed, lots, _unmatched in answers) > 4_000
    assert sum(unmatched for _closed, _lots, unmatched in answers) > 5_000

    digest = _digest(answers)
    with capsys.disabled():
        if digest != PAIRING_DIGEST:
            print(f'\nPAIRING_DIGEST = {digest!r}')
    assert digest == PAIRING_DIGEST


def test_a_generator_is_paired_like_a_list():
    for rows in _sequences(7, 200, wild=True):
        assert _canonical(pair_fills_long_only(iter(rows))) == _canonical(pair_fills_long_only(rows))
        assert _canonical(pair_fills_long_only(tuple(rows))) == _canonical(pair_fills_long_only(rows))


def test_the_ledger_digest_through_the_event_store_is_the_one_recorded_before_the_move(
        tmp_path, monkeypatch, capsys):
    class _Date(dt.date):
        @classmethod
        def today(cls):
            return dt.date(2026, 1, 5)

    monkeypatch.setattr(event_store_module, 'dt', SimpleNamespace(
        date=_Date, datetime=dt.datetime, timedelta=dt.timedelta))
    store = EventStore(str(tmp_path / 'ledger.duckdb'))
    lcg = _Lcg(99)
    instant = 0
    events = []
    for book in range(150):
        for row in next(_sequences(1_000 + book, 1, wild=book % 3 == 0)):
            strategy, conid, action, quantity, price = row[:5]
            if isinstance(quantity, (str, bool)) or isinstance(price, (str, bool)):
                continue                              # the columns are DOUBLE
            if isinstance(quantity, int) and abs(quantity) > 2 ** 62:
                continue
            if isinstance(price, int) and abs(price) > 2 ** 62:
                continue
            metadata = {}
            if lcg.chance(70):
                metadata['price_evaluable'] = lcg.pick([True, True, True, False])
            if lcg.chance(40):
                metadata['broker_identity'] = lcg.pick(['U1:perm:1', 'U1:perm:2', ''])
            if lcg.chance(6):
                metadata['excluded'] = True
            instant += lcg.pick([0, 1, 1, 30, 86_400])
            events.append(TradingEvent(
                EventType.ORDER_FILLED, T0 - dt.timedelta(days=2) + dt.timedelta(seconds=instant),
                f'{strategy}#{book % 40}', conid=conid or 0, symbol='X', action=action or '',
                quantity=quantity, price=price, order_id=lcg.pick([0, 0, 7, 8, 9]),
                metadata=metadata))
    for event in events[:25]:
        store.append(event)                           # the writer every service uses

    def _append_the_rest(connection):                 # the same statement, in one transaction
        for event in events[25:]:
            connection.execute(store._INSERT, [
                event.event_type.value, event.timestamp, event.strategy_name, event.conid,
                event.symbol, event.action, event.quantity, event.price, event.order_id,
                event.signal_probability, event.signal_risk, json.dumps(event.metadata)])

    store.db.execute_atomic(_append_the_rest)
    assert len(events) > 1_000
    report = store.realized_pnl_by_strategy()

    assert len(report['strategies']) > 100
    assert len(report['closed_trades']) > 150
    assert report['excluded_fills'] > 20 and report['unmatched_sells'] > 50
    assert report['unevaluable_trades'] > 20
    assert any(bucket['realized_today'] not in (0.0, None) for bucket in report['strategies'].values())

    digest = _digest(report)
    with capsys.disabled():
        if digest != STORE_DIGEST:
            print(f'\nSTORE_DIGEST = {digest!r}')
    assert digest == STORE_DIGEST


def test_the_helpers_digest_is_the_one_recorded_before_the_move(capsys):
    prices = PRICES + NOT_PRICES + [1e-320, 2 ** 53 + 1, ' 3.5 ', '1e3', 'inf', '-0', b'12']
    evaluable = [True, False, None, 1, 0, 'yes', 1.0]
    metadata = [None, {}, {'broker_identity': 'x'}, {'broker_identity': ''}, {'broker_identity': 5},
                {'broker_identity': None}, {'other': 'x'}, 'x', [], {'broker_identity': 'U1:perm:9'}]
    order_ids = [0, 1, -1, True, False, None, 7.0, '7', 2 ** 40, 7]
    answers = [
        [fill_price_or_none(price, price_evaluable=flag) for price in prices for flag in evaluable],
        [fill_price_or_none(price) for price in prices],
        [fill_order_key(meta, order_id) for meta in metadata for order_id in order_ids],
    ]
    assert sum(1 for answer in answers[0] if answer is not None) == 19
    assert sum(1 for answer in answers[2] if answer is not None) == 44

    digest = _digest(answers)
    with capsys.disabled():
        if digest != HELPERS_DIGEST:
            print(f'\nHELPERS_DIGEST = {digest!r}')
    assert digest == HELPERS_DIGEST


# ---------------------------------------------------------------------------
# A few answers written out
# ---------------------------------------------------------------------------

def _hex(value):
    return None if value is None else float(value).hex()


def test_written_out_an_add_at_another_price_then_two_exits_of_one_order():
    closed, open_lots, unmatched = pair_fills_long_only([
        ('orb_a', 1, 'BUY', 100, 10.0, T0, 'entry'),
        ('orb_a', 1, 'BUY', 10, 20.0, T0 + dt.timedelta(seconds=1), 'add'),
        ('orb_a', 1, 'SELL', 30, 12.0, T0 + dt.timedelta(seconds=2), 'exit'),
        ('orb_a', 1, 'SELL', 50, 12.5, T0 + dt.timedelta(seconds=3), 'exit'),
    ])
    assert unmatched == 0
    trade, = closed
    assert trade == {'strategy': 'orb_a', 'conid': 1, 'quantity': 80.0,
                     'entry_price': trade['entry_price'], 'exit_price': trade['exit_price'],
                     'pnl': trade['pnl'], 'closed_at': T0 + dt.timedelta(seconds=3), 'fills': 2}
    assert _hex(trade['entry_price']) == '0x1.5d1745d1745d1p+3'        # 100/110 x 10 + 10/110 x 20
    assert _hex(trade['exit_price']) == '0x1.8a00000000000p+3'         # (12 x 30 + 12.5 x 50) / 80
    assert _hex(trade['pnl']) == '0x1.c11745d1745d6p+6'                # 112.2727...
    lot, = open_lots
    assert lot == {'strategy': 'orb_a', 'conid': 1, 'quantity': 30.0, 'entry_price': trade['entry_price']}


def test_written_out_fractional_quantities_round_as_they_always_did():
    closed, open_lots, unmatched = pair_fills_long_only([
        ('s', 2, 'BUY', 0.1, 3.3333333333333335, T0),
        ('s', 2, 'BUY', 0.2, 1e-4, T0),
        ('s', 2, 'SELL', 0.3, 99999.99, T0),
        ('s', 2, 'SELL', 0.3, 99999.99, T0),
    ])
    # 0.1 + 0.2 is 0.30000000000000004: the first SELL leaves 5.5e-17 shares,
    # which is flat, and the second finds no lot.
    assert unmatched == 1 and open_lots == []
    trade, = closed
    assert _hex(trade['quantity']) == '0x1.3333333333333p-2'
    assert _hex(trade['entry_price']) == '0x1.1c76259798f68p+0'
    assert _hex(trade['pnl']) == '0x1.d4bea792fde5bp+14'


def test_written_out_an_unknown_price_withholds_money_and_keeps_shares():
    closed, open_lots, unmatched = pair_fills_long_only([
        ('s', 1, 'BUY', 10, 100.0, T0),
        ('s', 1, 'BUY', 10, None, T0),
        ('s', 1, 'SELL', 5, 120.0, T0, 'x'),
        ('s', 1, 'SELL', 5, sys.float_info.max, T0, 'x'),
        ('s', 1, 'SELL', 10, 120.0, T0, 'y'),
        ('s', 1, 'BUY', 4, 105.0, T0),
    ])
    assert [(t['quantity'], t['entry_price'], t['exit_price'], t['pnl'], t['fills']) for t in closed] == [
        (10.0, None, None, None, 2), (10.0, None, 120.0, None, 1)]
    assert open_lots == [{'strategy': 's', 'conid': 1, 'quantity': 4.0, 'entry_price': 105.0}]
    assert unmatched == 0


def test_written_out_a_lot_is_flat_at_exactly_a_billionth_of_a_share():
    def left(bought, sold):
        closed, lots, _unmatched = pair_fills_long_only([('s', 1, 'BUY', bought, 10.0, T0),
                                                         ('s', 1, 'SELL', sold, 11.0, T0)])
        assert closed[0]['quantity'] == sold
        return [lot['quantity'] for lot in lots]

    assert 2e-9 - 1e-9 == 1e-9
    assert left(2e-9, 1e-9) == []                                  # exactly 1e-9 left: flat
    assert left(3e-9, 1e-9) == [1.9999999999999997e-09]            # more than 1e-9 left: a lot
    assert left(1.5, 1.0) == [0.5]
    assert left(1.0 + 2 ** -29, 1.0) == [2 ** -29]                 # 1.86e-9
    assert left(1.0 + 2 ** -30, 1.0) == []                         # 9.3e-10


@pytest.mark.parametrize('row, error', [
    (('s', 1, 'BUY', 1.0, 10.0), ValueError),                          # five fields
    (('s', 1, 5, 1.0, 10.0, T0), AttributeError),                      # a side that is not text
    ((['s'], 1, 'BUY', 1.0, 10.0, T0), TypeError),                     # an unhashable strategy
    (None, TypeError),
])
def test_a_malformed_row_raises_what_it_always_raised(row, error):
    with pytest.raises(error):
        pair_fills_long_only([('s', 1, 'BUY', 1.0, 10.0, T0), row])


def test_a_malformed_row_that_is_not_a_fill_is_skipped_before_its_side_is_read():
    # The quantity is judged first: a row that moves nothing never has its
    # side upper-cased, so a non-text side does not raise.
    assert pair_fills_long_only([('s', 1, 5, 0, 10.0, T0), ('s', 1, None, 'x', 10.0, T0)]) == ([], [], 0)
