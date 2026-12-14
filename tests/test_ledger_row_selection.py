"""Which rows the PnL ledger reads, in what order, and what it adds up.

Register gap G63 (S15-D13, D14, D16, D17, D23, D24, D25, D28). The pairing
arithmetic is pure and has its own spec (tests/invariants/test_fill_pairing.py).
What reaches it is decided here, in SQL and in a loop over rows, where no
property of the pairing can see it:

* with the event-type filter removed every SIGNAL and ORDER_SUBMITTED row is
  paired as a fill, and every position in the ledger doubles;
* with `ORDER BY id` a fill delivered late (an outbox retry, a replay that
  learns an older fill) is paired before the entry it closed.

Both passed every test until this file. Everything runs on a temporary
EventStore; instants are fixed, and "today" is pinned where it matters.
"""
import datetime as dt
import math
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st

from trader.data import event_store as event_store_module
from trader.data.event_store import EventStore, EventType, TradingEvent, fill_order_key

T0 = dt.datetime(2026, 11, 13, 10, 0)


def _event(kind, action, quantity, price, seconds, *, order_id=0, strategy='orb_a', conid=1,
           symbol='AAA', **metadata):
    if kind is EventType.ORDER_FILLED:
        metadata.setdefault('price_evaluable', True)
    return TradingEvent(kind, T0 + dt.timedelta(seconds=seconds), strategy, conid=conid,
                        symbol=symbol, action=action, quantity=quantity, price=price,
                        order_id=order_id, metadata=metadata)


def _fill(action, quantity, price, seconds, **kwargs):
    return _event(EventType.ORDER_FILLED, action, quantity, price, seconds, **kwargs)


@pytest.fixture
def store(tmp_path):
    return EventStore(str(tmp_path / 'ledger.duckdb'))


def _raw_fill(store, action, quantity, price, seconds, *, metadata='{}', strategy='orb_a', conid=1,
              order_id=0):
    """A fill row written as stored text, for metadata `json.dumps` cannot produce."""
    store.db.execute(store._INSERT, [
        EventType.ORDER_FILLED.value, T0 + dt.timedelta(seconds=seconds), strategy, conid, 'AAA',
        action, quantity, price, order_id, 0.0, 0.0, metadata])


def _summary(report):
    """The report without the instants (compared separately where they matter)."""
    return {
        'strategies': report['strategies'],
        'closed': [{k: v for k, v in trade.items() if k != 'closed_at'}
                   for trade in report['closed_trades']],
        'unmatched_sells': report['unmatched_sells'],
        'excluded_fills': report['excluded_fills'],
        'unevaluable_trades': report['unevaluable_trades'],
    }


# The book every selection test starts from: two strategies, two instruments,
# a partial close, an add at another price, an open lot and one unmatched sell.
BOOK = [
    _fill('BUY', 100, 10.0, 0, order_id=1),
    _fill('BUY', 10, 20.0, 5, order_id=2),                                # an add: basis 1200 / 110
    _fill('SELL', 40, 12.0, 10, order_id=3),
    _fill('BUY', 7, 50.0, 12, order_id=4, strategy='vwap_b', conid=2),    # stays open
    _fill('SELL', 3, 9.0, 14, order_id=5, strategy='vwap_b', conid=1),    # nothing attributed
    _fill('SELL', 30, 9.5, 20, order_id=6),
]


def _book_report(store, extra=()):
    for event in list(BOOK) + list(extra):
        store.append(event)
    return store.realized_pnl_by_strategy()


def test_the_book_the_selection_tests_start_from(store):
    """The numbers the comparisons below would otherwise only compare with themselves."""
    report = _book_report(store)
    basis = 1200.0 / 110
    orb = report['strategies']['orb_a']
    assert orb['closed_trades'] == 2 and orb['wins'] == 1
    assert orb['realized_total'] == pytest.approx(40 * (12.0 - basis) + 30 * (9.5 - basis))
    assert orb['open_lots'] == [{'conid': 1, 'quantity': pytest.approx(40.0),
                                 'entry_price': pytest.approx(basis)}]
    vwap = report['strategies']['vwap_b']
    assert vwap['closed_trades'] == 0 and vwap['realized_total'] == 0.0
    assert vwap['open_lots'] == [{'conid': 2, 'quantity': 7.0, 'entry_price': 50.0}]
    assert report['unmatched_sells'] == 1
    assert [trade['fills'] for trade in report['closed_trades']] == [1, 1]


# ---------------------------------------------------------------------------
# D13: only ORDER_FILLED rows are fills
# ---------------------------------------------------------------------------

# Written out, not computed from the enum. Computed ("every member that is not
# ORDER_FILLED") the list grew with the enum, so a ninth event type - one
# called ORDER_PARTIALLY_FILLED, say - was listed as not-a-fill by nobody and
# the test below passed. A type that is added to EventType is now on neither
# side until somebody puts it on one.
NOT_A_FILL = [
    EventType.SIGNAL,
    EventType.ORDER_SUBMITTED,
    EventType.ORDER_CANCELLED,
    EventType.ORDER_REJECTED,
    EventType.RISK_GATE_REJECTED,
    EventType.RESERVATION_SETTLED,
    EventType.RESTORE_MARKER_ACKNOWLEDGED,
]


def test_every_event_type_is_either_a_fill_or_listed_as_not_one():
    # A new event type must be classified here before it can reach the ledger unseen.
    unclassified = sorted(kind.value for kind in set(EventType) - set(NOT_A_FILL) - {EventType.ORDER_FILLED})
    assert unclassified == [], (
        f'{unclassified}: is a row of this type a fill the ledger pairs, or not? List it in '
        'NOT_A_FILL (the parametrised tests then hold it to moving nothing), or teach the ledger and '
        'these tests that it is one')
    assert set(NOT_A_FILL) | {EventType.ORDER_FILLED} == set(EventType)
    assert len(NOT_A_FILL) == len(EventType) - 1 >= 7


def test_the_list_of_what_is_not_a_fill_is_the_one_written_down():
    """By value, so that the list cannot follow the enum: these seven and
    ORDER_FILLED are the eight kinds of event the journal can hold today."""
    assert sorted(kind.value for kind in NOT_A_FILL) == [
        'ORDER_CANCELLED', 'ORDER_REJECTED', 'ORDER_SUBMITTED', 'RESERVATION_SETTLED',
        'RESTORE_MARKER_ACKNOWLEDGED', 'RISK_GATE_REJECTED', 'SIGNAL']
    assert EventType.ORDER_FILLED.value == 'ORDER_FILLED' and EventType.ORDER_FILLED not in NOT_A_FILL


@pytest.mark.parametrize('kind', NOT_A_FILL, ids=lambda kind: kind.value)
@pytest.mark.parametrize('action, quantity, price', [('BUY', 100, 10.0), ('SELL', 25, 12.0)])
def test_an_event_that_is_not_a_fill_never_moves_the_ledger(tmp_path, kind, action, quantity, price):
    """A SIGNAL, a submission, a cancel, a rejection, a refusal or an operator
    record shaped exactly like a fill - same strategy, instrument, side, size,
    price and order id - leaves every figure where the fills alone put it."""
    alone = _book_report(EventStore(str(tmp_path / 'fills.duckdb')))
    beside = _book_report(EventStore(str(tmp_path / 'mixed.duckdb')), extra=[
        _event(kind, action, quantity, price, 7, order_id=2),       # between the fills
        _event(kind, action, quantity, price, 30, order_id=6),      # and after them
    ])
    assert _summary(beside) == _summary(alone)


def test_a_submission_is_not_counted_before_its_fill(store):
    """The row an order writes when it is SENT carries the same side and size as
    the fill that follows. Paired as a fill it buys the position twice."""
    store.append(_event(EventType.SIGNAL, 'BUY', 10, 100.0, 0))
    store.append(_event(EventType.ORDER_SUBMITTED, 'BUY', 10, 100.0, 1, order_id=1))
    store.append(_fill('BUY', 10, 100.0, 2, order_id=1))
    store.append(_event(EventType.ORDER_SUBMITTED, 'SELL', 10, 110.0, 11, order_id=2))
    store.append(_event(EventType.ORDER_CANCELLED, 'SELL', 10, 110.0, 12, order_id=2))
    store.append(_event(EventType.ORDER_SUBMITTED, 'SELL', 10, 110.0, 13, order_id=3))
    store.append(_fill('SELL', 10, 110.0, 14, order_id=3))
    store.append(_event(EventType.RISK_GATE_REJECTED, 'BUY', 10, 100.0, 15))

    report = store.realized_pnl_by_strategy()
    bucket = report['strategies']['orb_a']
    assert bucket['realized_total'] == pytest.approx(100.0)
    assert bucket['closed_trades'] == 1
    assert bucket['open_lots'] == []
    assert report['unmatched_sells'] == 0


# ---------------------------------------------------------------------------
# D13: fills are paired in the order they happened
# ---------------------------------------------------------------------------

def test_fills_are_paired_by_their_instant_not_by_the_order_they_were_stored(store):
    # The SELL (later instant) reaches the store BEFORE the BUY (earlier instant).
    store.append(_fill('SELL', 10, 110.0, 60, order_id=2))
    store.append(_fill('BUY', 10, 100.0, 0, order_id=1))

    report = store.realized_pnl_by_strategy()
    assert report['unmatched_sells'] == 0
    assert report['strategies']['orb_a']['realized_total'] == pytest.approx(100.0)
    assert report['strategies']['orb_a']['open_lots'] == []
    assert report['closed_trades'][0]['closed_at'] == T0 + dt.timedelta(seconds=60)


def test_a_late_delivery_in_the_middle_of_a_book_changes_nothing(tmp_path):
    """The same six fills, stored in every rotation of their order, are one ledger."""
    in_order = _book_report(EventStore(str(tmp_path / 'in-order.duckdb')))
    for shift in range(1, len(BOOK)):
        shuffled = EventStore(str(tmp_path / f'rotated-{shift}.duckdb'))
        for event in BOOK[shift:] + BOOK[:shift]:
            shuffled.append(event)
        report = shuffled.realized_pnl_by_strategy()
        assert _summary(report)['closed'] == _summary(in_order)['closed'], shift
        assert report['strategies'] == in_order['strategies'], shift
        assert report['unmatched_sells'] == in_order['unmatched_sells'] == 1, shift


def test_fills_stamped_at_one_instant_are_paired_in_the_order_they_were_stored(store):
    # An entry and its exit can be observed within one clock tick. The row id
    # is the tie-break: the BUY was stored first, so it is the entry.
    instant = 0
    store.append(_fill('BUY', 10, 100.0, instant, order_id=1))
    store.append(_fill('SELL', 10, 110.0, instant, order_id=2))
    store.append(_fill('BUY', 4, 120.0, instant, order_id=3))

    report = store.realized_pnl_by_strategy()
    assert report['unmatched_sells'] == 0
    bucket = report['strategies']['orb_a']
    assert bucket['realized_total'] == pytest.approx(100.0)
    assert bucket['open_lots'] == [{'conid': 1, 'quantity': 4.0, 'entry_price': 120.0}]


# ---------------------------------------------------------------------------
# D14: a fill annotated excluded leaves the ledger; an unreadable annotation does not
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('metadata', ['not json', '[1, 2]', '"text"', '7', 'null', '', None,
                                      '{"excluded": false}', '{"excluded": 0}',
                                      '{"exclude_reason": "typed the reason only"}'],
                         ids=repr)
def test_a_fill_whose_annotation_cannot_be_read_stays_in_the_ledger(store, metadata):
    _raw_fill(store, 'BUY', 10, 100.0, 0)
    _raw_fill(store, 'SELL', 10, 110.0, 1, metadata=metadata)

    report = store.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 0
    assert report['strategies']['orb_a']['realized_total'] == pytest.approx(100.0)
    assert report['strategies']['orb_a']['closed_trades'] == 1


@pytest.mark.parametrize('metadata', [
    '{"excluded": true}', '{"excluded": 1}', '{"excluded": "yes"}',
    # what `set_fill_exclusion` writes when no reason is given, and with one
    '{"excluded": true, "exclude_reason": ""}', '{"excluded": true, "exclude_reason": "UTC bug"}'])
def test_a_fill_annotated_excluded_is_counted_and_not_paired(store, metadata):
    _raw_fill(store, 'BUY', 10, 100.0, 0, metadata=metadata)
    _raw_fill(store, 'SELL', 10, 110.0, 1)

    report = store.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 1
    assert report['unmatched_sells'] == 1                     # the survivor is visible
    assert report['closed_trades'] == []


def test_the_price_evidence_of_a_row_is_read_from_its_annotation(store):
    _raw_fill(store, 'BUY', 10, 99.0, 0, metadata='{"price_evaluable": false}')
    _raw_fill(store, 'SELL', 10, 110.0, 1, metadata='{"price_evaluable": true}')
    _raw_fill(store, 'BUY', 5, 100.0, 2)                                       # legacy row: no flag
    _raw_fill(store, 'SELL', 5, 104.0, 3, metadata='not json')                 # unreadable: no flag

    report = store.realized_pnl_by_strategy()
    assert [trade['pnl'] for trade in report['closed_trades']] == [None, pytest.approx(20.0)]
    assert [trade['entry_price'] for trade in report['closed_trades']] == [None, 100.0]
    assert report['unevaluable_trades'] == 1


# ---------------------------------------------------------------------------
# D17: rows that are not fills do not move the ledger
# ---------------------------------------------------------------------------

NOT_A_QUANTITY = [0.0, -5.0, -0.0, float('nan'), float('inf'), float('-inf'), None]
NOT_A_SIDE = ['', None, 'HOLD', 'SELL ', 'B', 'BUYSELL']


@pytest.mark.parametrize('quantity', NOT_A_QUANTITY, ids=repr)
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
def test_a_row_without_a_positive_finite_quantity_moves_nothing(tmp_path, quantity, action):
    alone = _book_report(EventStore(str(tmp_path / 'fills.duckdb')))
    beside = _book_report(EventStore(str(tmp_path / 'mixed.duckdb')), extra=[
        _fill(action, quantity, 15.0, 7, order_id=77),
        _fill(action, quantity, 15.0, 30, order_id=78),
    ])
    assert _summary(beside) == _summary(alone)


@pytest.mark.parametrize('action', NOT_A_SIDE, ids=repr)
def test_a_row_that_names_no_side_moves_nothing(tmp_path, action):
    """The order tracker can write a fill row whose action is empty
    (test_order_lifecycle_contract_gaps: a native empty action is not invented).
    The ledger cannot place it; it must not be guessed into a BUY or a SELL."""
    alone = _book_report(EventStore(str(tmp_path / 'fills.duckdb')))
    beside = _book_report(EventStore(str(tmp_path / 'mixed.duckdb')), extra=[
        _fill(action, 25, 15.0, 7, order_id=77),         # while a lot is open
        _fill(action, 25, 15.0, 30, order_id=78),
    ])
    assert _summary(beside) == _summary(alone)


@pytest.mark.parametrize('buy, sell', [('buy', 'sell'), ('Buy', 'Sell'), ('bUY', 'sELL')])
def test_the_side_is_read_whatever_its_case(store, buy, sell):
    store.append(_fill(buy, 10, 100.0, 0, order_id=1))
    store.append(_fill(sell, 4, 110.0, 1, order_id=2))

    report = store.realized_pnl_by_strategy()
    bucket = report['strategies']['orb_a']
    assert bucket['realized_total'] == pytest.approx(40.0)
    assert bucket['open_lots'] == [{'conid': 1, 'quantity': pytest.approx(6.0), 'entry_price': 100.0}]
    assert report['unmatched_sells'] == 0


def test_stored_quantities_include_the_values_the_guard_refuses(store):
    """The parametrised cases above are not vacuous: DuckDB stores NaN, the
    infinities and NULL in a DOUBLE column and hands them back."""
    for index, quantity in enumerate(NOT_A_QUANTITY):
        store.append(_fill('BUY', quantity, 15.0, index))
    stored = [row[0] for row in store.db.execute(
        'SELECT quantity FROM trading_events ORDER BY id', [], fetch='all')]
    assert stored[0] == 0.0 and stored[1] == -5.0
    assert math.isnan(stored[3]) and stored[4] == math.inf and stored[5] == -math.inf
    assert stored[6] is None


# ---------------------------------------------------------------------------
# D16: which rows are partial fills of one order
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('metadata, order_id, expected', [
    ({'broker_identity': 'U1:perm:9'}, 7, 'broker:U1:perm:9'),       # the broker identity wins
    ({'broker_identity': 'U1:perm:9'}, 0, 'broker:U1:perm:9'),
    ({'broker_identity': ''}, 7, 'order:7'),                         # an empty identity is none
    ({'broker_identity': 9}, 7, 'order:7'),                          # nor is a number
    ({'broker_identity': None}, 7, 'order:7'),
    ({}, 7, 'order:7'),
    (None, 7, 'order:7'),
    ('{"broker_identity": "U1"}', 7, 'order:7'),                     # text is not an annotation
    ({}, 1, 'order:1'),
    ({}, 0, None),                                                   # zero is "not recorded"
    ({}, -3, None),
    ({}, True, None),                                                # a boolean is not an order id
    ({}, False, None),
    ({}, None, None),
    ({}, 7.0, None),
    ({}, '7', None),
    (None, None, None),
])
def test_the_order_a_fill_row_belongs_to(metadata, order_id, expected):
    assert fill_order_key(metadata, order_id) == expected


def test_rows_with_no_recorded_order_are_never_merged_into_one_exit(store):
    # Order id 0 is "not recorded". Two such exits are two decisions.
    store.append(_fill('BUY', 20, 100.0, 0, order_id=0))
    store.append(_fill('SELL', 10, 110.0, 1, order_id=0))
    store.append(_fill('SELL', 10, 111.0, 2, order_id=0))

    report = store.realized_pnl_by_strategy()
    assert report['strategies']['orb_a']['closed_trades'] == 2
    assert [trade['fills'] for trade in report['closed_trades']] == [1, 1]


def test_partial_fills_are_one_exit_by_broker_identity_before_order_id(store):
    # One broker order whose rows carry two numeric ids (a re-issued id) is one
    # exit; two broker orders that share a numeric id are two.
    store.append(_fill('BUY', 40, 100.0, 0, order_id=1))
    store.append(_fill('SELL', 10, 110.0, 1, order_id=7, broker_identity='U1:perm:111'))
    store.append(_fill('SELL', 10, 112.0, 2, order_id=8, broker_identity='U1:perm:111'))
    store.append(_fill('SELL', 10, 114.0, 3, order_id=8, broker_identity='U1:perm:222'))
    store.append(_fill('SELL', 10, 116.0, 4, order_id=8))                   # no identity: order 8

    report = store.realized_pnl_by_strategy()
    assert [(trade['quantity'], trade['fills']) for trade in report['closed_trades']] == [
        (20.0, 2), (10.0, 1), (10.0, 1)]
    assert report['closed_trades'][0]['exit_price'] == pytest.approx(111.0)
    assert report['strategies']['orb_a']['closed_trades'] == 3


# ---------------------------------------------------------------------------
# D23: what a strategy's bucket adds up
# ---------------------------------------------------------------------------

@pytest.fixture
def today_is(monkeypatch):
    """Pin the ledger's "today" - only inside trader.data.event_store."""
    def pin(day):
        class _Date(dt.date):
            @classmethod
            def today(cls):
                return day
        monkeypatch.setattr(event_store_module, 'dt', SimpleNamespace(
            date=_Date, datetime=dt.datetime, timedelta=dt.timedelta))
    return pin


def test_a_strategy_total_is_the_sum_of_its_closed_trades(store, today_is):
    today_is(dt.date(2026, 11, 13))
    yesterday = -86_400
    store.append(_fill('BUY', 10, 100.0, yesterday, order_id=1))
    store.append(_fill('SELL', 10, 110.0, yesterday + 1, order_id=2))        # +100, yesterday
    store.append(_fill('BUY', 10, 100.0, 0, order_id=3))
    store.append(_fill('SELL', 10, 97.0, 1, order_id=4))                     # -30, today
    store.append(_fill('BUY', 9, 20.0, 2, order_id=5, conid=2))
    store.append(_fill('SELL', 9, 25.0, 3, order_id=6, conid=2))             # +45, today, another instrument
    store.append(_fill('BUY', 5, 50.0, 4, order_id=7, strategy='vwap_b'))
    store.append(_fill('SELL', 5, 51.0, 5, order_id=8, strategy='vwap_b'))   # +5, another strategy

    report = store.realized_pnl_by_strategy()
    orb = report['strategies']['orb_a']
    assert orb['realized_total'] == pytest.approx(100.0 - 30.0 + 45.0)
    assert orb['realized_today'] == pytest.approx(-30.0 + 45.0)
    assert orb['closed_trades'] == 3 and orb['wins'] == 2
    assert orb['unevaluable_trades'] == 0 and orb['unevaluable_trades_today'] == 0
    vwap = report['strategies']['vwap_b']
    assert vwap['realized_total'] == pytest.approx(5.0) and vwap['realized_today'] == pytest.approx(5.0)
    assert vwap['closed_trades'] == 1 and vwap['wins'] == 1
    assert [trade['pnl'] for trade in report['closed_trades']] == [
        pytest.approx(100.0), pytest.approx(-30.0), pytest.approx(45.0), pytest.approx(5.0)]
    assert report['unevaluable_trades'] == 0
    assert report['pnl_basis'] == 'gross' and report['commissions_included'] is False


def test_the_day_boundary_of_realized_today_is_the_closing_fill(store, today_is):
    today_is(dt.date(2026, 11, 13))
    midnight = dt.datetime(2026, 11, 13) - T0                                # negative offset
    last_second = int(midnight.total_seconds()) - 1
    store.append(_fill('BUY', 20, 100.0, last_second - 10, order_id=1))
    store.append(_fill('SELL', 10, 103.0, last_second, order_id=2))          # 23:59:59 the day before
    store.append(_fill('SELL', 10, 107.0, last_second + 1, order_id=3))      # 00:00:00 today

    bucket = store.realized_pnl_by_strategy()['strategies']['orb_a']
    assert bucket['realized_total'] == pytest.approx(100.0)
    assert bucket['realized_today'] == pytest.approx(70.0)


def test_an_exit_filled_across_midnight_is_a_trade_of_the_day_its_last_share_was_sold(store, today_is):
    """One exit order in two partial fills, a second either side of midnight.
    It is one trade, closed when its last share was sold, so all of its PnL is
    today's. Dated by its first fill it would be yesterday's, and today's
    column would show nothing."""
    today_is(dt.date(2026, 11, 13))
    midnight = int((dt.datetime(2026, 11, 13) - T0).total_seconds())         # negative offset
    store.append(_fill('BUY', 20, 100.0, midnight - 60, order_id=1))
    store.append(_fill('SELL', 10, 103.0, midnight - 1, order_id=2))         # 23:59:59 the day before
    store.append(_fill('SELL', 10, 107.0, midnight + 1, order_id=2))         # 00:00:01 today, same order

    report = store.realized_pnl_by_strategy()
    trade, = report['closed_trades']
    assert (trade['fills'], trade['closed_at']) == (2, T0 + dt.timedelta(seconds=midnight + 1))
    bucket = report['strategies']['orb_a']
    assert bucket['closed_trades'] == 1
    assert bucket['realized_total'] == pytest.approx(100.0)
    assert bucket['realized_today'] == pytest.approx(100.0)


def test_an_exit_whose_last_share_was_sold_yesterday_is_not_today_s(store, today_is):
    today_is(dt.date(2026, 11, 13))
    midnight = int((dt.datetime(2026, 11, 13) - T0).total_seconds())
    store.append(_fill('BUY', 20, 100.0, midnight - 60, order_id=1))
    store.append(_fill('SELL', 10, 103.0, midnight - 2, order_id=2))
    store.append(_fill('SELL', 10, 107.0, midnight - 1, order_id=2))         # 23:59:59 the day before

    bucket = store.realized_pnl_by_strategy()['strategies']['orb_a']
    assert bucket['closed_trades'] == 1
    assert bucket['realized_total'] == pytest.approx(100.0)
    assert bucket['realized_today'] == 0.0


def test_the_rest_of_an_exit_order_that_finds_the_lot_flat_does_not_move_its_trade_to_another_day(
        store, today_is):
    """An exit order for 15 against the 10 shares the strategy holds. Its first
    fill sells the 10 at 23:59:59; the rest of the order - 5 shares the
    strategy never held, the capped excess - fills at 00:00:01. The trade is
    the 10 shares, in one fill, closed when they were sold: yesterday's.
    Re-dated by a fill that sold none of its shares, +100.00 would be reported
    under today, and counted among its fills that row would make it two."""
    today_is(dt.date(2026, 11, 13))
    midnight = int((dt.datetime(2026, 11, 13) - T0).total_seconds())         # negative offset
    store.append(_fill('BUY', 10, 100.0, midnight - 300, order_id=1))
    store.append(_fill('SELL', 10, 110.0, midnight - 1, order_id=2))         # 23:59:59: closes the lot
    store.append(_fill('SELL', 5, 110.0, midnight + 1, order_id=2))          # 00:00:01: the rest of order 2

    report = store.realized_pnl_by_strategy()
    trade, = report['closed_trades']
    assert (trade['quantity'], trade['fills'], trade['closed_at']) == (
        10.0, 1, T0 + dt.timedelta(seconds=midnight - 1))
    bucket = report['strategies']['orb_a']
    assert bucket['closed_trades'] == 1
    assert bucket['realized_total'] == pytest.approx(100.0)
    assert bucket['realized_today'] == 0.0
    assert report['unmatched_sells'] == 0                     # the order's own excess: capped, not counted


def test_a_trade_dated_after_today_is_not_today_s(store, today_is):
    """The journal is stamped by another process than the one that asks what
    day it is. A fill stamped tomorrow is in the total and not in today's
    column: "today" is the trades dated today, not those dated today or later."""
    today_is(dt.date(2026, 11, 13))
    tomorrow = 86_400
    store.append(_fill('BUY', 10, 100.0, 0, order_id=1))
    store.append(_fill('SELL', 4, 105.0, 1, order_id=2))                     # +20, today
    store.append(_fill('SELL', 6, 110.0, tomorrow, order_id=3))              # +60, dated tomorrow
    store.append(_fill('BUY', 5, 99.0, tomorrow + 1, order_id=4, price_evaluable=False))
    store.append(_fill('SELL', 5, 110.0, tomorrow + 2, order_id=5))          # unknown, dated tomorrow

    bucket = store.realized_pnl_by_strategy()['strategies']['orb_a']
    assert bucket['realized_today'] == pytest.approx(20.0)
    assert bucket['realized_total'] is None
    assert bucket['closed_trades'] == 3
    assert bucket['unevaluable_trades'] == 1 and bucket['unevaluable_trades_today'] == 0


def test_one_unpriced_trade_withholds_the_total_of_its_own_period_only(store, today_is):
    today_is(dt.date(2026, 11, 13))
    yesterday = -86_400
    store.append(_fill('BUY', 10, 99.0, yesterday, order_id=1, price_evaluable=False))
    store.append(_fill('SELL', 10, 110.0, yesterday + 1, order_id=2))        # unknown, yesterday
    store.append(_fill('BUY', 5, 100.0, 0, order_id=3))
    store.append(_fill('SELL', 5, 110.0, 1, order_id=4))                     # +50, today

    report = store.realized_pnl_by_strategy()
    bucket = report['strategies']['orb_a']
    assert bucket['realized_total'] is None and bucket['wins'] is None
    assert bucket['realized_today'] == pytest.approx(50.0)
    assert bucket['closed_trades'] == 2
    assert bucket['unevaluable_trades'] == 1 and bucket['unevaluable_trades_today'] == 0
    assert report['unevaluable_trades'] == 1


# Fills dated yesterday, today and tomorrow (a journal stamped ahead of the
# clock that says what day it is): a trade dated after today is not today's.
_LEDGER_FILL = st.tuples(
    st.sampled_from(['orb_a', 'vwap_b']), st.sampled_from([1, 2]), st.sampled_from(['BUY', 'SELL']),
    st.integers(1, 200), st.one_of(st.integers(1, 50_000).map(lambda cents: cents / 100.0), st.just(0.0)),
    st.sampled_from([-86_400, 0, 86_400]), st.integers(1, 4))


# The pinned "today" is the same for every example, so the function-scoped
# fixture that pins it is safe to share between them.
@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(fills=st.lists(_LEDGER_FILL, max_size=12))
def test_for_every_ledger_a_strategy_s_figures_are_those_of_its_own_closed_trades(
        tmp_path_factory, today_is, fills):
    """Whatever was traded: a strategy's total is the sum of its trades' PnL
    and its win count the number of them above zero - or both are withheld,
    exactly when one of its trades has no PnL; today's total likewise over
    the trades closed today. Never a figure borrowed from another strategy,
    never a zero for an unknown."""
    today = dt.date(2026, 11, 13)
    today_is(today)
    store = EventStore(str(tmp_path_factory.mktemp('ledger') / 'ledger.duckdb'))
    for index, (strategy, conid, action, quantity, price, day, order_id) in enumerate(fills):
        store.append(_fill(action, quantity, price, day + index, strategy=strategy, conid=conid,
                           order_id=order_id, price_evaluable=price > 0))
    report = store.realized_pnl_by_strategy()

    # A strategy is in the report exactly when it bought something.
    assert set(report['strategies']) == {strategy for strategy, _c, action, *_rest in fills
                                         if action == 'BUY'}
    for name, bucket in report['strategies'].items():
        trades = [trade for trade in report['closed_trades'] if trade['strategy'] == name]
        todays = [trade for trade in trades if trade['closed_at'].date() == today]
        unknown = [trade for trade in trades if trade['pnl'] is None]
        assert bucket['closed_trades'] == len(trades)
        assert bucket['unevaluable_trades'] == len(unknown)
        assert bucket['unevaluable_trades_today'] == sum(1 for trade in todays if trade['pnl'] is None)
        if unknown:
            assert bucket['realized_total'] is None and bucket['wins'] is None
        else:
            assert bucket['realized_total'] == pytest.approx(sum(trade['pnl'] for trade in trades))
            assert bucket['wins'] == sum(1 for trade in trades if trade['pnl'] > 0)
        if any(trade['pnl'] is None for trade in todays):
            assert bucket['realized_today'] is None
        else:
            assert bucket['realized_today'] == pytest.approx(sum(trade['pnl'] for trade in todays))
        assert len({lot['conid'] for lot in bucket['open_lots']}) == len(bucket['open_lots'])
        assert all(lot['quantity'] > 0 for lot in bucket['open_lots'])
    assert report['unevaluable_trades'] == sum(1 for trade in report['closed_trades'] if trade['pnl'] is None)
    assert sum(bucket['closed_trades'] for bucket in report['strategies'].values()) == len(report['closed_trades'])


def test_a_losing_trade_and_a_flat_trade_are_not_wins(store):
    store.append(_fill('BUY', 30, 100.0, 0, order_id=1))
    store.append(_fill('SELL', 10, 100.0, 1, order_id=2))                    # flat
    store.append(_fill('SELL', 10, 99.0, 2, order_id=3))                     # loss
    store.append(_fill('SELL', 10, 100.5, 3, order_id=4))                    # win

    bucket = store.realized_pnl_by_strategy()['strategies']['orb_a']
    assert bucket['closed_trades'] == 3 and bucket['wins'] == 1
    assert bucket['realized_total'] == pytest.approx(-5.0)


# ---------------------------------------------------------------------------
# D23: a win is a trade that made anything at all
# ---------------------------------------------------------------------------
#
# The win above makes +5.00, and the property over ledgers draws 1-200 shares
# at prices spread over 0.01-500.00: next to none of its trades makes a dollar
# or less. With a win defined as "made more than a dollar" every test passed,
# and a strategy whose winners each make fifty cents showed a win rate of 0%.

@pytest.mark.parametrize('shares, bought_at, sold_at, made, wins', [
    (4, 37.25, 37.375, 0.50, 1),             # fifty cents
    (1, 20.0, 20.5, 0.50, 1),                # ... on one share
    (2, 12.5, 12.505, 0.01, 1),              # a cent
    (7, 3.31, 3.311, 0.007, 1),              # most of a cent
    (8, 0.5, 0.5005, 0.004, 1),              # less than half a cent: shown as 0.00, and a win
    (3, 0.0625, 0.0626, 0.0003, 1),          # a currency pair, three units
    (5, 19.8, 20.0, 1.00, 1),                # a dollar
    (5, 19.75, 20.0, 1.25, 1),
    (4, 37.25, 37.25, 0.0, 0),               # flat: made nothing
    (3, 0.0626, 0.0625, -0.0003, 0),
    (8, 0.5005, 0.5, -0.004, 0),
    (2, 12.505, 12.5, -0.01, 0),             # a cent lost is not a win either
    (4, 37.375, 37.25, -0.50, 0),
    (5, 20.0, 19.75, -1.25, 0),
])
def test_a_trade_is_a_win_exactly_when_it_made_more_than_nothing(store, shares, bought_at, sold_at,
                                                                  made, wins):
    """However little: there is no smallest win. A threshold of a dollar, of a
    cent, or of what rounds to a cent each calls one of these rows wrong."""
    store.append(_fill('BUY', shares, bought_at, 0, order_id=1, strategy='vwap_b', conid=2))
    store.append(_fill('SELL', shares, sold_at, 60, order_id=2, strategy='vwap_b', conid=2))

    report = store.realized_pnl_by_strategy()
    trade, = report['closed_trades']
    assert trade['pnl'] == pytest.approx(made, abs=1e-9)
    assert (made > 0) == (sold_at > bought_at) == bool(wins)       # the row says what it means to
    bucket = report['strategies']['vwap_b']
    assert (bucket['closed_trades'], bucket['wins']) == (1, wins)


# Three strategies whose every trade makes or loses less than a dollar.
#   orb_a   +0.50, +0.01, +0.004 and -0.25, over two instruments: three wins of four
#   vwap_b  a flat trade and -0.75: no win of two
#   gap_c   +0.50 on one share and +0.01: two wins of two
SMALL_TRADES = [
    _fill('BUY', 4, 37.25, 0, order_id=1),
    _fill('SELL', 4, 37.375, 1, order_id=2),                                        # +0.50
    _fill('BUY', 2, 12.5, 2, order_id=3, conid=2),
    _fill('SELL', 2, 12.505, 3, order_id=4, conid=2),                               # +0.01
    _fill('BUY', 8, 0.5, 4, order_id=5, conid=2),
    _fill('SELL', 8, 0.5005, 5, order_id=6, conid=2),                               # +0.004
    _fill('BUY', 2, 9.375, 6, order_id=7),
    _fill('SELL', 2, 9.25, 7, order_id=8),                                          # -0.25
    _fill('BUY', 6, 41.1, 8, order_id=9, strategy='vwap_b'),
    _fill('SELL', 6, 41.1, 9, order_id=10, strategy='vwap_b'),                      # flat
    _fill('BUY', 3, 15.75, 10, order_id=11, strategy='vwap_b'),
    _fill('SELL', 3, 15.5, 11, order_id=12, strategy='vwap_b'),                     # -0.75
    _fill('BUY', 1, 20.0, 12, order_id=13, strategy='gap_c', conid=3),
    _fill('SELL', 1, 20.5, 13, order_id=14, strategy='gap_c', conid=3),             # +0.50, one share
    _fill('BUY', 5, 7.31, 14, order_id=15, strategy='gap_c', conid=3),
    _fill('SELL', 5, 7.312, 15, order_id=16, strategy='gap_c', conid=3),            # +0.01
]


def test_a_strategy_whose_winners_each_make_less_than_a_dollar_has_every_one_of_them_counted(store):
    for event in SMALL_TRADES:
        store.append(event)

    report = store.realized_pnl_by_strategy()
    assert [trade['pnl'] for trade in report['closed_trades']] == [
        pytest.approx(made, abs=1e-9) for made in (0.50, 0.01, 0.004, -0.25, 0.0, -0.75, 0.50, 0.01)]
    figures = {name: (bucket['closed_trades'], bucket['wins']) for name, bucket in report['strategies'].items()}
    assert figures == {'orb_a': (4, 3), 'vwap_b': (2, 0), 'gap_c': (2, 2)}
    assert report['strategies']['orb_a']['realized_total'] == pytest.approx(0.264, abs=1e-9)
    assert report['strategies']['vwap_b']['realized_total'] == pytest.approx(-0.75, abs=1e-9)
    assert report['strategies']['gap_c']['realized_total'] == pytest.approx(0.51, abs=1e-9)


# ---------------------------------------------------------------------------
# D23: every unpriced trade is counted, in the total and in today's
# ---------------------------------------------------------------------------

def _unpriced_round_trip(store, seconds, order_id, *, side, strategy='orb_a', conid=1, shares=6):
    """Bought and sold, flat again - with no price evidence on one side."""
    store.append(_fill('BUY', shares, 41.1, seconds, order_id=order_id, strategy=strategy, conid=conid,
                       price_evaluable=side != 'entry'))
    store.append(_fill('SELL', shares, 43.7, seconds + 1, order_id=order_id + 1, strategy=strategy,
                       conid=conid, price_evaluable=side != 'exit'))


@pytest.mark.parametrize('closed_today', [0, 1, 2, 3])
def test_every_unpriced_trade_closed_today_is_counted_among_today_s(store, today_is, closed_today):
    """Two unpriced trades closed today count two, and three count three -
    beside two of yesterday and one dated tomorrow, which are in the total
    and not in today's, and beside another strategy's, which is in neither.
    With today's count set to one instead of raised by one, only a ledger the
    property happened to draw with two such trades on one day noticed."""
    today_is(dt.date(2026, 11, 13))
    yesterday, tomorrow = -86_400, 86_400
    _unpriced_round_trip(store, yesterday, 1, side='entry')
    _unpriced_round_trip(store, yesterday + 10, 3, side='exit')
    for index in range(closed_today):
        _unpriced_round_trip(store, 10 * index, 5 + 2 * index, side=('entry', 'exit', 'entry')[index])
    store.append(_fill('BUY', 5, 100.0, 50, order_id=21))
    store.append(_fill('SELL', 5, 102.5, 51, order_id=22))                   # +12.50, today, priced
    _unpriced_round_trip(store, tomorrow, 23, side='exit')
    _unpriced_round_trip(store, 60, 31, side='entry', strategy='vwap_b', conid=2, shares=9)

    report = store.realized_pnl_by_strategy()
    orb = report['strategies']['orb_a']
    assert orb['closed_trades'] == closed_today + 4
    assert orb['unevaluable_trades'] == closed_today + 3
    assert orb['unevaluable_trades_today'] == closed_today
    assert orb['realized_total'] is None and orb['wins'] is None
    if closed_today:
        assert orb['realized_today'] is None
    else:
        assert orb['realized_today'] == pytest.approx(12.5)
    vwap = report['strategies']['vwap_b']
    assert (vwap['closed_trades'], vwap['unevaluable_trades'], vwap['unevaluable_trades_today']) == (1, 1, 1)
    assert vwap['realized_total'] is None and vwap['realized_today'] is None
    assert report['unevaluable_trades'] == closed_today + 4


# ---------------------------------------------------------------------------
# D23: an unpriced trade is ONE trade, whatever its fill rows and unknown prices
# ---------------------------------------------------------------------------
#
# Every unpriced trade above is one BUY row and one SELL row with one of its
# two prices unproven, and so is every one the property over round trips
# draws further down. Counted per fill ROW of its exit order
# (`+= trade['fills']` for `+= 1`), or per unknown PRICE, such a trade is
# still one. Only the older property over ledgers could notice, when it
# happened to draw one order id twice or no proven price on either side:
# with the first on today's count the ledger files passed under six
# Hypothesis seeds of eight, with the second under two. One exit order
# filled 5 + 7 against a lot with no proven basis then read as two unpriced
# trades closed today, and one filled in three partials as three.

# What ONE trade with no PnL can look like in the journal: its BUY row, then
# the fill rows of its one exit order. (side, shares, price, has price evidence)
ONE_UNPRICED_TRADE = {
    'two partials against an unproven lot': [                               # 2 rows, 1 unknown price
        ('BUY', 12, 41.1, False), ('SELL', 5, 43.7, True), ('SELL', 7, 43.9, True)],
    'three partials, the middle one unpriced': [                            # 3 rows, 1 unknown price
        ('BUY', 9, 31.5, True), ('SELL', 4, 33.25, True), ('SELL', 3, 0.0, False), ('SELL', 2, 33.5, True)],
    'neither price proven': [                                               # 1 row, 2 unknown prices
        ('BUY', 6, 0.0, False), ('SELL', 6, 27.3, False)],
    'neither price proven, in three partials': [                            # 3 rows, 2 unknown prices
        ('BUY', 11, 19.8, False), ('SELL', 4, 0.0, False), ('SELL', 5, 20.4, True), ('SELL', 2, 0.0, False)],
}
# A trade that differs from those in its evidence only: an exit in three partials, every price proven.
ONE_PRICED_TRADE = [('BUY', 10, 31.5, True), ('SELL', 4, 31.75, True), ('SELL', 3, 32.0, True),
                    ('SELL', 3, 32.25, True)]                               # +1.00 +1.50 +2.25


def _one_trade(store, rows, seconds, order_id, *, strategy, conid):
    """The BUY under one order, every SELL row under the next: one exit order
    against one lot, which it leaves flat."""
    assert sum(shares for side, shares, _px, _proven in rows if side == 'SELL') == rows[0][1]
    for offset, (side, shares, price, proven) in enumerate(rows):
        store.append(_fill(side, shares, price, seconds + offset, order_id=order_id + (side == 'SELL'),
                           strategy=strategy, conid=conid, price_evaluable=proven))


@pytest.mark.parametrize('day', ['yesterday', 'today'])
@pytest.mark.parametrize('shape', sorted(ONE_UNPRICED_TRADE))
def test_one_unpriced_trade_is_counted_once_whatever_its_fill_rows_and_unknown_prices(
        store, today_is, shape, day):
    """One exit order against one lot is one trade. With no PnL it is one
    unpriced trade - in its strategy's count, in the report's and, when its
    last share was sold today, among today's - whether its exit was filled in
    one row or in three, and whether one of its prices is unknown or both.
    Beside it the strategy closes a priced trade in three partials on the
    same day, in another instrument: a trade, and in neither count."""
    today_is(dt.date(2026, 11, 13))
    at = {'yesterday': -86_400, 'today': 0}[day]
    rows = ONE_UNPRICED_TRADE[shape]
    _one_trade(store, rows, at, 1, strategy='vwap_b', conid=2)
    _one_trade(store, ONE_PRICED_TRADE, at + 30, 3, strategy='vwap_b', conid=3)

    report = store.realized_pnl_by_strategy()
    unpriced, priced = report['closed_trades']
    assert (unpriced['quantity'], unpriced['fills'], unpriced['pnl']) == (rows[0][1], len(rows) - 1, None)
    assert (priced['quantity'], priced['fills'], priced['pnl']) == (10.0, 3, pytest.approx(4.75))
    bucket = report['strategies']['vwap_b']
    assert bucket['closed_trades'] == 2
    assert bucket['unevaluable_trades'] == 1
    assert bucket['unevaluable_trades_today'] == (1 if day == 'today' else 0)
    assert report['unevaluable_trades'] == 1
    assert bucket['realized_total'] is None and bucket['wins'] is None
    assert bucket['realized_today'] == (None if day == 'today' else 0.0)


def test_unpriced_trades_of_every_shape_are_one_each_in_three_strategies_over_two_days(store, today_is):
    """The four shapes yesterday and the four again today in one strategy,
    the four today in a second, the four yesterday in a third, and a priced
    trade in partials on each day. Four trades are four: not the nine fill
    rows of their exits, and not their six unknown prices."""
    today_is(dt.date(2026, 11, 13))
    yesterday = -86_400
    shapes = [ONE_UNPRICED_TRADE[name] for name in sorted(ONE_UNPRICED_TRADE)]
    assert sum(len(rows) - 1 for rows in shapes) == 9
    assert sum((not rows[0][3]) + (not all(proven for _side, _shares, _px, proven in rows[1:]))
               for rows in shapes) == 6

    def the_four(seconds, order_id, **book):
        for index, rows in enumerate(shapes):
            _one_trade(store, rows, seconds + 10 * index, order_id + 2 * index, **book)

    the_four(yesterday, 1, strategy='orb_a', conid=1)
    _one_trade(store, ONE_PRICED_TRADE, yesterday + 50, 9, strategy='orb_a', conid=1)
    the_four(yesterday + 100, 11, strategy='gap_c', conid=3)
    the_four(0, 21, strategy='orb_a', conid=1)
    _one_trade(store, ONE_PRICED_TRADE, 50, 29, strategy='orb_a', conid=2)
    the_four(100, 31, strategy='vwap_b', conid=2)

    report = store.realized_pnl_by_strategy()
    unpriced = [(float(rows[0][1]), len(rows) - 1, True) for rows in shapes]
    in_partials = [(10.0, 3, False)]
    assert [(trade['quantity'], trade['fills'], trade['pnl'] is None) for trade in report['closed_trades']] == (
        unpriced + in_partials + unpriced + unpriced + in_partials + unpriced)
    figures = {name: (bucket['closed_trades'], bucket['unevaluable_trades'], bucket['unevaluable_trades_today'])
               for name, bucket in report['strategies'].items()}
    assert figures == {'orb_a': (10, 8, 4), 'gap_c': (4, 4, 0), 'vwap_b': (4, 4, 4)}
    assert report['unevaluable_trades'] == 16
    assert report['strategies']['orb_a']['realized_today'] is None
    assert report['strategies']['gap_c']['realized_today'] == 0.0           # none of its trades closed today
    assert all(bucket['realized_total'] is None and bucket['wins'] is None
               for bucket in report['strategies'].values())


@pytest.mark.parametrize('unpriced', ['the partial before midnight', 'the partial after midnight'])
def test_an_unpriced_exit_filled_across_midnight_is_one_unpriced_trade_of_today(store, today_is, unpriced):
    """One exit order in two partial fills, a second either side of midnight,
    one of them with no price evidence: one trade with no PnL, closed when
    its last share was sold - today's, whichever partial lacks the price.
    Dated by its last PRICED partial, or left where it was once its PnL is
    unknown, it would be yesterday's, and today's column would show 0.00 - a
    figure - for a day on which a trade closed that nobody can value."""
    today_is(dt.date(2026, 11, 13))
    midnight = int((dt.datetime(2026, 11, 13) - T0).total_seconds())         # negative offset
    first_proven = unpriced == 'the partial after midnight'
    book = dict(strategy='vwap_b', conid=2)
    store.append(_fill('BUY', 12, 41.1, midnight - 60, order_id=1, **book))
    store.append(_fill('SELL', 5, 43.7, midnight - 1, order_id=2, price_evaluable=first_proven, **book))
    store.append(_fill('SELL', 7, 43.9, midnight + 1, order_id=2, price_evaluable=not first_proven, **book))

    report = store.realized_pnl_by_strategy()
    trade, = report['closed_trades']
    assert (trade['quantity'], trade['fills'], trade['pnl']) == (12.0, 2, None)
    assert trade['closed_at'] == T0 + dt.timedelta(seconds=midnight + 1)
    bucket = report['strategies']['vwap_b']
    assert (bucket['closed_trades'], bucket['unevaluable_trades'], bucket['unevaluable_trades_today']) == (1, 1, 1)
    assert bucket['realized_today'] is None and bucket['realized_total'] is None


@pytest.mark.parametrize('unpriced', ['the first partial', 'the last partial'])
def test_an_unpriced_exit_whose_last_share_was_sold_yesterday_is_not_among_today_s(store, today_is, unpriced):
    today_is(dt.date(2026, 11, 13))
    midnight = int((dt.datetime(2026, 11, 13) - T0).total_seconds())
    first_proven = unpriced == 'the last partial'
    book = dict(strategy='vwap_b', conid=2)
    store.append(_fill('BUY', 12, 41.1, midnight - 60, order_id=1, **book))
    store.append(_fill('SELL', 5, 43.7, midnight - 2, order_id=2, price_evaluable=first_proven, **book))
    store.append(_fill('SELL', 7, 43.9, midnight - 1, order_id=2, price_evaluable=not first_proven, **book))

    bucket = store.realized_pnl_by_strategy()['strategies']['vwap_b']
    assert (bucket['closed_trades'], bucket['unevaluable_trades'], bucket['unevaluable_trades_today']) == (1, 1, 0)
    assert bucket['realized_today'] == 0.0 and bucket['realized_total'] is None


# A ledger of exits in partials: each trip buys once and sells the same shares
# under ONE exit order of its own, in one to five partial fills, and its book
# is flat before the next - so each is exactly one closed trade, whatever the
# number of its fill rows. Its partials are all above, all at or all below the
# entry, so whether it won is read off that side without doing the ledger's
# arithmetic. One entry in three has no proven price and so has one partial
# in four: a trade with no PnL has one unknown price or two, in one row or in
# several, and most are closed today.
_PARTIAL = st.tuples(st.integers(1, 9),                                      # shares
                     st.integers(1, 6),                                      # ticks away from the entry
                     st.sampled_from([True, True, True, False]))             # has price evidence
_EXIT_IN_PARTIALS = st.tuples(
    st.sampled_from(['orb_a', 'vwap_b']), st.sampled_from([1, 2]),
    st.integers(100, 5_000).map(lambda cents: cents / 100.0),               # bought at
    st.sampled_from([True, True, False]),                                   # the entry has price evidence
    st.sampled_from([-1, 0, 1]), st.sampled_from([0.0025, 0.01, 0.125]),    # sold below, at or above; the tick
    st.lists(_PARTIAL, min_size=1, max_size=5),
    st.sampled_from([0, 0, 0, -86_400, 86_400]))                            # closed today, yesterday, tomorrow


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(trips=st.lists(_EXIT_IN_PARTIALS, max_size=6))
@example(trips=[('vwap_b', 2, 41.1, False, 1, 0.01, [(5, 2, True), (7, 3, True)], 0)])      # 5 + 7, lot unproven
@example(trips=[('orb_a', 1, 31.5, True, 1, 0.125, [(4, 1, True), (3, 2, False), (2, 3, True)], 0)])
@example(trips=[('orb_a', 2, 27.3, False, -1, 0.0025, [(6, 1, False)], 0)])                 # neither price proven
@example(trips=[('vwap_b', 1, 12.5, False, 1, 0.01,                                         # five rows, no price at all
                 [(2, 1, False), (1, 2, False), (3, 1, False), (2, 4, False), (1, 1, False)], 0),
                ('vwap_b', 1, 12.5, True, 1, 0.01,                                          # four priced rows: +0.18
                 [(1, 1, True), (2, 2, True), (3, 3, True), (1, 4, True)], 0),
                ('orb_a', 1, 20.25, True, -1, 0.01,                                         # four rows, one unpriced,
                 [(1, 1, True), (1, 2, False), (1, 3, True), (1, 1, True)], -86_400)])      # yesterday
def test_for_every_ledger_of_exits_in_partials_a_trade_is_counted_once_whatever_its_rows(
        tmp_path_factory, today_is, trips):
    """Whatever was traded, and in however many partial fills: a strategy's
    trades are its exit orders; those with no proven price on either side or
    in any partial are counted once each, in the total and among today's when
    closed today; its wins are withheld exactly when it has one, and are
    otherwise its trades that sold above their entry. The expectation is
    taken from the fills, not from the trades the report lists."""
    today_is(dt.date(2026, 11, 13))
    store = EventStore(str(tmp_path_factory.mktemp('partials') / 'ledger.duckdb'))
    for index, (strategy, conid, bought_at, proven, side, tick, partials, day) in enumerate(trips):
        book = dict(strategy=strategy, conid=conid)
        store.append(_fill('BUY', sum(shares for shares, _ticks, _priced in partials), bought_at,
                           day + 10 * index, order_id=2 * index + 1, price_evaluable=proven, **book))
        for offset, (shares, ticks, priced) in enumerate(partials, start=1):
            store.append(_fill('SELL', shares, bought_at + side * ticks * tick if priced else 0.0,
                               day + 10 * index + offset, order_id=2 * index + 2, price_evaluable=priced, **book))
    report = store.realized_pnl_by_strategy()

    def unknown(trip):
        return not trip[3] or not all(priced for _shares, _ticks, priced in trip[6])

    def made(some):
        return sum(shares * side * ticks * tick
                   for _s, _c, _p, _proven, side, tick, partials, _d in some for shares, ticks, _priced in partials)

    # One trade per trip, in the order they happened, each holding every row of its exit order.
    in_time = sorted(range(len(trips)), key=lambda index: (trips[index][7], index))
    assert [(trade['strategy'], trade['conid'], trade['quantity'], trade['fills'], trade['pnl'] is None)
            for trade in report['closed_trades']] == [
        (trips[index][0], trips[index][1], float(sum(shares for shares, _t, _p in trips[index][6])),
         len(trips[index][6]), unknown(trips[index])) for index in in_time]
    assert report['unmatched_sells'] == 0
    assert set(report['strategies']) == {trip[0] for trip in trips}
    for name, bucket in report['strategies'].items():
        mine = [trip for trip in trips if trip[0] == name]
        todays = [trip for trip in mine if trip[7] == 0]
        assert bucket['closed_trades'] == len(mine)
        assert bucket['unevaluable_trades'] == sum(1 for trip in mine if unknown(trip))
        assert bucket['unevaluable_trades_today'] == sum(1 for trip in todays if unknown(trip))
        if any(unknown(trip) for trip in mine):
            assert bucket['wins'] is None and bucket['realized_total'] is None
        else:
            assert bucket['wins'] == sum(1 for trip in mine if trip[4] > 0)
            assert bucket['realized_total'] == pytest.approx(made(mine), abs=1e-9)
        if any(unknown(trip) for trip in todays):
            assert bucket['realized_today'] is None
        else:
            assert bucket['realized_today'] == pytest.approx(made(todays), abs=1e-9)
        assert bucket['open_lots'] == []
    assert report['unevaluable_trades'] == sum(1 for trip in trips if unknown(trip))


# A ledger of round trips: each buys and then sells the same shares of one
# book under two orders of its own, so each is exactly one closed trade and
# its book is flat before the next. The exit is a few ticks above, at or below
# the entry - ticks down to a hundredth of a cent - so most trades make or
# lose well under a dollar, many make nothing, and whether a trade won is read
# off its two prices without doing the ledger's arithmetic. Two in five have
# no price evidence on one side, and most are closed today: several unpriced
# trades on one day are the rule here, not a lucky draw.
_ROUND_TRIP = st.tuples(
    st.sampled_from(['orb_a', 'vwap_b']), st.sampled_from([1, 2]),
    st.integers(1, 9),                                                      # shares
    st.integers(100, 5_000).map(lambda cents: cents / 100.0),               # bought at
    st.integers(-6, 6), st.sampled_from([0.0001, 0.0025, 0.01, 0.125]),     # sold so many ticks above
    st.sampled_from(['priced', 'priced', 'priced', 'entry unproven', 'exit unproven']),
    st.sampled_from([0, 0, 0, -86_400, 86_400]))                            # closed today, yesterday, tomorrow


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(trips=st.lists(_ROUND_TRIP, max_size=8))
@example(trips=[('orb_a', 1, 3, 20.25, 1, 0.0001, 'priced', 0)])            # made +0.0003: a win
@example(trips=[('orb_a', 1, 1, 20.0, 4, 0.125, 'priced', 0),               # one share, +0.50
                ('orb_a', 2, 2, 12.5, 1, 0.0025, 'priced', 0),              # +0.005
                ('orb_a', 1, 2, 9.25, -1, 0.125, 'priced', 0)])             # -0.25
@example(trips=[('vwap_b', 2, 6, 41.1, 2, 0.01, 'entry unproven', 0),       # two unpriced trades closed today
                ('vwap_b', 2, 4, 43.7, -3, 0.01, 'exit unproven', 0),
                ('vwap_b', 1, 5, 7.31, 0, 0.01, 'priced', 0)])
def test_for_every_ledger_of_round_trips_the_wins_and_the_unknowns_are_counted_one_by_one(
        tmp_path_factory, today_is, trips):
    """Whatever was traded: a strategy's wins are its trades that sold above
    what they were bought at - by a hundredth of a cent or by dollars - and
    are withheld exactly when one of its trades has no proven price; its
    unpriced trades are counted, each, in the total and among today's when
    closed today. The expectation is taken from the fills, not from the
    trades the report lists."""
    today_is(dt.date(2026, 11, 13))
    store = EventStore(str(tmp_path_factory.mktemp('round-trips') / 'ledger.duckdb'))
    for index, (strategy, conid, shares, bought_at, ticks, tick, evidence, day) in enumerate(trips):
        store.append(_fill('BUY', shares, bought_at, day + 2 * index, strategy=strategy, conid=conid,
                           order_id=2 * index + 1, price_evaluable=evidence != 'entry unproven'))
        store.append(_fill('SELL', shares, bought_at + ticks * tick, day + 2 * index + 1, strategy=strategy,
                           conid=conid, order_id=2 * index + 2, price_evaluable=evidence != 'exit unproven'))
    report = store.realized_pnl_by_strategy()

    assert set(report['strategies']) == {trip[0] for trip in trips}
    assert report['unmatched_sells'] == 0 and len(report['closed_trades']) == len(trips)
    for name, bucket in report['strategies'].items():
        mine = [trip for trip in trips if trip[0] == name]
        todays = [trip for trip in mine if trip[7] == 0]
        unknown = [trip for trip in mine if trip[6] != 'priced']
        unknown_today = [trip for trip in todays if trip[6] != 'priced']

        def made(some):
            return sum(shares * ticks * tick for _s, _c, shares, _p, ticks, tick, _e, _d in some)

        assert bucket['closed_trades'] == len(mine)
        assert bucket['unevaluable_trades'] == len(unknown)
        assert bucket['unevaluable_trades_today'] == len(unknown_today)
        if unknown:
            assert bucket['wins'] is None and bucket['realized_total'] is None
        else:
            assert bucket['wins'] == sum(1 for trip in mine if trip[4] > 0)
            assert bucket['realized_total'] == pytest.approx(made(mine), abs=1e-9)
        if unknown_today:
            assert bucket['realized_today'] is None
        else:
            assert bucket['realized_today'] == pytest.approx(made(todays), abs=1e-9)
        assert bucket['open_lots'] == []
    assert report['unevaluable_trades'] == sum(1 for trip in trips if trip[6] != 'priced')


# ---------------------------------------------------------------------------
# D25: the fill listing
# ---------------------------------------------------------------------------

def test_the_fill_listing_is_newest_first_and_only_fills(store):
    store.append(_fill('BUY', 10, 100.0, 0, order_id=1))
    store.append(_event(EventType.ORDER_SUBMITTED, 'SELL', 10, 110.0, 1, order_id=2))
    store.append(_fill('SELL', 4, 110.0, 30, order_id=2))
    store.append(_fill('SELL', 6, 111.0, 20, order_id=2))                    # stored late
    store.append(_fill('BUY', 3, 50.0, 10, order_id=9, strategy='vwap_b'))

    listed = store.list_fills()
    assert [(e.action, e.quantity) for e in listed] == [
        ('SELL', 4), ('SELL', 6), ('BUY', 3), ('BUY', 10)]
    assert all(e.event_type is EventType.ORDER_FILLED and e.id is not None for e in listed)
    assert [(e.action, e.quantity) for e in store.list_fills(limit=2)] == [('SELL', 4), ('SELL', 6)]
    assert [(e.strategy_name, e.quantity) for e in store.list_fills(strategy='vwap_b')] == [('vwap_b', 3)]
    assert store.list_fills(strategy='nobody') == []


def test_fills_at_one_instant_are_listed_newest_row_first(store):
    store.append(_fill('BUY', 1, 100.0, 0, order_id=1))
    store.append(_fill('BUY', 2, 100.0, 0, order_id=2))
    assert [e.quantity for e in store.list_fills()] == [2, 1]


@pytest.mark.parametrize('kind', NOT_A_FILL, ids=lambda kind: kind.value)
def test_an_event_that_is_not_a_fill_is_never_listed_among_the_fills(store, kind):
    """The listing is the third reader of "which rows are fills": it shows the
    ids `exclude-fill` takes. Each kind of event that is not a fill, shaped
    like one and stored between two fills of its own order and strategy,
    stays out of it - with and without the strategy filter. (The test above
    has a submission beside the fills and no other kind: a listing that also
    showed cancellations passed.)"""
    store.append(_fill('BUY', 7, 31.5, 0, order_id=1))
    store.append(_event(kind, 'SELL', 7, 33.25, 30, order_id=2))
    store.append(_fill('SELL', 3, 33.25, 60, order_id=2))

    for listed in (store.list_fills(), store.list_fills(strategy='orb_a'), store.list_fills(limit=3)):
        assert [(e.event_type, e.action, e.quantity) for e in listed] == [
            (EventType.ORDER_FILLED, 'SELL', 3), (EventType.ORDER_FILLED, 'BUY', 7)]


# ---------------------------------------------------------------------------
# D24: annotating fills out of the ledger
# ---------------------------------------------------------------------------

def _round_trip(store):
    store.append(_fill('BUY', 10, 100.0, 0, order_id=1))
    store.append(_fill('SELL', 10, 95.0, 3600, order_id=2))
    buy_id, sell_id = sorted(e.id for e in store.list_fills())
    return buy_id, sell_id


def test_a_batch_of_exclusions_removes_the_round_trip_and_says_how_many(store):
    buy_id, sell_id = _round_trip(store)
    assert store.set_fill_exclusion([buy_id, sell_id], True, 'UTC bug') == 2

    report = store.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 2 and report['strategies'] == {}
    assert {e.metadata['exclude_reason'] for e in store.list_fills()} == {'UTC bug'}
    # the annotation is added to the row's metadata, not written over it
    assert all(e.metadata['price_evaluable'] is True for e in store.list_fills())

    assert store.set_fill_exclusion([sell_id, buy_id], False) == 2
    restored = store.realized_pnl_by_strategy()
    assert restored['excluded_fills'] == 0
    assert restored['strategies']['orb_a']['realized_total'] == pytest.approx(-50.0)
    assert all('excluded' not in e.metadata and 'exclude_reason' not in e.metadata
               for e in store.list_fills())


def test_an_exclusion_with_no_reason_given_is_an_exclusion(store):
    """`set_fill_exclusion` writes an empty reason when none is given. The
    ledger reads the annotation, not the reason beside it."""
    buy_id, sell_id = _round_trip(store)
    assert store.set_fill_exclusion([buy_id, sell_id], True) == 2
    assert {e.metadata['exclude_reason'] for e in store.list_fills()} == {''}

    report = store.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 2 and report['strategies'] == {}
    assert report['closed_trades'] == [] and report['unmatched_sells'] == 0


@pytest.mark.xfail(strict=True, reason='BUG-57: a batch of exclusions is one transaction per id, '
                                       'so a batch that fails on a later id has already excluded '
                                       'the earlier ones')
@pytest.mark.parametrize('bad', ['unknown id', 'not a fill'])
def test_a_refused_batch_of_exclusions_changes_nothing(store, bad):
    buy_id, sell_id = _round_trip(store)
    store.append(_event(EventType.ORDER_SUBMITTED, 'SELL', 10, 95.0, 3599, order_id=2))
    submitted_id = store.db.execute(
        "SELECT id FROM trading_events WHERE event_type = 'ORDER_SUBMITTED'", [], fetch='one')[0]
    before = _summary(store.realized_pnl_by_strategy())

    with pytest.raises(ValueError):
        store.set_fill_exclusion(
            [buy_id, 424242 if bad == 'unknown id' else submitted_id, sell_id], True, 'typo')

    after = store.realized_pnl_by_strategy()
    assert after['excluded_fills'] == 0, 'the refused batch excluded its first id'
    assert _summary(after) == before
    assert after['strategies']['orb_a']['realized_total'] == pytest.approx(-50.0)


def test_a_fill_whose_annotation_cannot_be_read_can_still_be_excluded(store):
    """The annotation is rewritten: what could not be read is replaced by the
    exclusion, and the ledger then reads it."""
    _raw_fill(store, 'BUY', 10, 100.0, 0, metadata='not json')
    _raw_fill(store, 'SELL', 10, 110.0, 1)
    buy_id, _sell_id = sorted(e_id for (e_id,) in store.db.execute(
        'SELECT id FROM trading_events ORDER BY id', [], fetch='all'))
    assert store.realized_pnl_by_strategy()['excluded_fills'] == 0

    assert store.set_fill_exclusion([buy_id], True, 'bad row') == 1
    stored = store.db.execute('SELECT metadata FROM trading_events WHERE id = ?', [buy_id], fetch='one')[0]
    assert stored == '{"excluded": true, "exclude_reason": "bad row"}'
    report = store.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 1 and report['unmatched_sells'] == 1


def test_restoring_a_fill_that_was_never_excluded_is_not_an_error_and_changes_nothing(store):
    """`strategies include-fill` with the id of a fill nobody excluded: a typo
    for the one that was, or the same command run a second time. There is
    nothing to take back - each row keeps its annotation and the ledger its
    figures - and the row is counted among those the command went through.
    With the flag taken off without a default this raised KeyError, and
    nothing noticed: every restore in the tests followed an exclusion."""
    buy_id, sell_id = _round_trip(store)
    before = _summary(store.realized_pnl_by_strategy())
    stored = store.db.execute('SELECT id, metadata FROM trading_events ORDER BY id', [], fetch='all')

    assert store.set_fill_exclusion([sell_id, buy_id], False) == 2
    assert store.db.execute('SELECT id, metadata FROM trading_events ORDER BY id', [], fetch='all') == stored
    assert _summary(store.realized_pnl_by_strategy()) == before
    assert store.set_fill_exclusion([buy_id], False) == 1                    # ... and again


def test_a_fill_annotated_by_hand_with_the_flag_or_the_reason_alone_can_be_restored(store):
    """The annotation is two keys and either can be there without the other:
    a flag set by hand with no reason, a reason left behind with no flag.
    Restoring takes off whichever is there."""
    _raw_fill(store, 'BUY', 7, 31.5, 0, metadata='{"excluded": true}')
    _raw_fill(store, 'SELL', 7, 33.25, 1, metadata='{"exclude_reason": "left over", "note": "kept"}')
    buy_id, sell_id = sorted(e.id for e in store.list_fills())
    assert store.realized_pnl_by_strategy()['excluded_fills'] == 1

    assert store.set_fill_exclusion([buy_id, sell_id], False) == 2
    assert [metadata for (metadata,) in store.db.execute(
        'SELECT metadata FROM trading_events ORDER BY id', [], fetch='all')] == ['{}', '{"note": "kept"}']
    report = store.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 0
    assert report['strategies']['orb_a']['realized_total'] == pytest.approx(7 * 1.75)


@pytest.mark.xfail(strict=True, reason=(
    'NEW-WP-17-1: EventStore.set_fill_exclusion raises TypeError for a fill whose stored annotation is '
    'JSON but not an object (a list, text, a number, null), a fill the ledger keeps and pairs - so it '
    'cannot be annotated out'))
@pytest.mark.parametrize('metadata', ['[1, 2]', '"text"', '7', 'null'], ids=repr)
def test_a_fill_whose_annotation_is_not_an_object_can_still_be_excluded(store, metadata):
    """The ledger reads such an annotation as none: the fill stays in
    (test_a_fill_whose_annotation_cannot_be_read_stays_in_the_ledger).
    Excluding the fill should replace the annotation, as it does for one
    that is not JSON at all
    (test_a_fill_whose_annotation_cannot_be_read_can_still_be_excluded)."""
    _raw_fill(store, 'BUY', 7, 31.5, 0, metadata=metadata)
    _raw_fill(store, 'SELL', 7, 33.25, 1)
    buy_id, _sell_id = sorted(e_id for (e_id,) in store.db.execute(
        'SELECT id FROM trading_events ORDER BY id', [], fetch='all'))
    assert store.realized_pnl_by_strategy()['excluded_fills'] == 0

    assert store.set_fill_exclusion([buy_id], True, 'bad row') == 1
    report = store.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 1 and report['unmatched_sells'] == 1


@pytest.mark.xfail(strict=True, reason=(
    'NEW-WP-17-2: EventStore.list_fills raises JSONDecodeError when one listed fill has an annotation '
    'that is not JSON, and hands back a list, text, a number or None as the annotation of one that is '
    'JSON but not an object - the listing `strategies fills` shows, for a fill the ledger keeps'))
@pytest.mark.parametrize('metadata', ['not json', '[1, 2]', '"text"', '7', 'null'], ids=repr)
def test_a_fill_whose_annotation_cannot_be_read_is_still_listed_with_no_annotation(store, metadata):
    """The listing is where the id to exclude comes from. One row with an
    annotation that cannot be read should cost that row its annotation, not
    the operator the whole listing."""
    _raw_fill(store, 'BUY', 7, 31.5, 0, metadata=metadata)
    _raw_fill(store, 'SELL', 7, 33.25, 1)

    listed = store.list_fills()
    assert [(e.action, e.quantity, e.metadata) for e in listed] == [('SELL', 7, {}), ('BUY', 7, {})]


def test_a_batch_refused_on_its_first_id_changes_nothing(store):
    """The part of all-or-nothing that holds today: nothing precedes the bad id."""
    buy_id, sell_id = _round_trip(store)
    before = _summary(store.realized_pnl_by_strategy())
    with pytest.raises(ValueError, match='424242'):
        store.set_fill_exclusion([424242, buy_id, sell_id], True, 'typo')
    assert _summary(store.realized_pnl_by_strategy()) == before


@pytest.mark.parametrize('kind', NOT_A_FILL, ids=lambda kind: kind.value)
@pytest.mark.parametrize('excluded', [True, False], ids=['exclude', 'include'])
def test_only_a_fill_can_be_annotated(store, kind, excluded):
    """An id that names a submission, a signal or a cancel is a typo. It is
    refused by name and the event is left as it was: annotating it would hide
    the mistake the annotation exists to make auditable."""
    _round_trip(store)
    store.append(_event(kind, 'SELL', 10, 95.0, 3599, order_id=2, note='as recorded'))
    event_id, stored = store.db.execute(
        'SELECT id, metadata FROM trading_events WHERE event_type = ?', [kind.value], fetch='one')
    before = _summary(store.realized_pnl_by_strategy())

    with pytest.raises(ValueError, match=f'{event_id}.*{kind.value}'):
        store.set_fill_exclusion([event_id], excluded, 'typo')

    assert store.db.execute('SELECT metadata FROM trading_events WHERE id = ?', [event_id],
                            fetch='one')[0] == stored
    assert _summary(store.realized_pnl_by_strategy()) == before


# ---------------------------------------------------------------------------
# The CLI above the store: D28 (manual tags), D31 (the exclusion handler)
# ---------------------------------------------------------------------------

@pytest.fixture
def ledger_cli(tmp_path, monkeypatch):
    from trader import mmr_cli, sdk
    from trader.container import Container

    path = str(tmp_path / 'cli-ledger.duckdb')
    ledger = EventStore(path)
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {'duckdb_path': path})))
    rpc = SimpleNamespace(rpc=lambda **kwargs: SimpleNamespace(get_portfolio=lambda: []))
    monkeypatch.setattr(sdk, 'MMR', lambda **kwargs: SimpleNamespace(
        connect=lambda: SimpleNamespace(_rpc=rpc)))
    rendered, said = [], []
    monkeypatch.setattr(mmr_cli, 'print_dict', lambda obj, **kwargs: rendered.append(obj))
    monkeypatch.setattr(mmr_cli, 'print_status',
                        lambda message, success=True: said.append((success, message)))
    monkeypatch.setattr(mmr_cli, '_json_mode', True)
    return ledger, rendered, said, mmr_cli


def _manual_and_strategy_fills(ledger):
    for index, tag in enumerate(EventStore.NON_STRATEGY_TAGS):
        ledger.append(_fill('BUY', 1, 10.0, index, strategy=tag, conid=100 + index))
    ledger.append(_fill('BUY', 10, 100.0, 50, strategy='orb_a'))
    ledger.append(_fill('SELL', 10, 110.0, 51, strategy='orb_a'))


def test_manual_order_tags_are_not_shown_as_strategies(ledger_cli):
    ledger, rendered, _said, cli = ledger_cli
    _manual_and_strategy_fills(ledger)

    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    assert [row['strategy'] for row in rendered[0]['rows']] == ['orb_a']
    assert set(rendered[0]['strategies']) == {'orb_a'}


def test_all_shows_the_manual_tags_beside_the_strategies(ledger_cli):
    ledger, rendered, _said, cli = ledger_cli
    _manual_and_strategy_fills(ledger)

    cli._handle_strategy_pnl(SimpleNamespace(all=True))
    assert {row['strategy'] for row in rendered[0]['rows']} == set(EventStore.NON_STRATEGY_TAGS) | {'orb_a'}
    assert EventStore.NON_STRATEGY_TAGS == ('', 'order', 'proposal', 'to_market', 'global', 'manual')


def test_a_strategy_s_row_shows_each_figure_of_its_bucket_in_its_own_column(ledger_cli, today_is):
    """`strategies pnl` copies each strategy's bucket into a row, column by
    column. Three strategies, so that no two columns of a row agree by
    accident: with today's column showing the all-time total, or the win rate
    showing the share of losses, nothing failed.

        gap_c   yesterday's trade has no proven basis; today +12.34
        orb_a   yesterday +100; today -29.339 and +45; four shares still open
        vwap_b  today's only trade has no proven basis

    The money columns are shown to the cent: 15.661 and 115.661 are 15.66 and
    115.66. With every figure a whole number of dollars, rounding the two
    realized columns to the dollar passed every test."""
    today_is(dt.date(2026, 11, 13))
    ledger, rendered, _said, cli = ledger_cli
    yesterday = -86_400
    ledger.append(_fill('BUY', 10, 100.0, yesterday, order_id=1))
    ledger.append(_fill('SELL', 10, 110.0, yesterday + 1, order_id=2))                   # +100, yesterday
    ledger.append(_fill('BUY', 10, 100.0, 0, order_id=3))
    ledger.append(_fill('SELL', 10, 97.0661, 1, order_id=4))                             # -29.339, today
    ledger.append(_fill('BUY', 9, 20.0, 2, order_id=5, conid=2))
    ledger.append(_fill('SELL', 9, 25.0, 3, order_id=6, conid=2))                        # +45, today
    ledger.append(_fill('BUY', 4, 50.0, 4, order_id=7))                                  # stays open
    ledger.append(_fill('BUY', 10, 99.0, yesterday, order_id=8, strategy='gap_c', price_evaluable=False))
    ledger.append(_fill('SELL', 10, 110.0, yesterday + 1, order_id=9, strategy='gap_c'))  # unknown, yesterday
    ledger.append(_fill('BUY', 5, 100.0, 5, order_id=10, strategy='gap_c'))
    ledger.append(_fill('SELL', 5, 102.468, 6, order_id=11, strategy='gap_c'))           # +12.34, today
    ledger.append(_fill('BUY', 5, 99.0, 7, order_id=12, strategy='vwap_b', price_evaluable=False))
    ledger.append(_fill('SELL', 5, 110.0, 8, order_id=13, strategy='vwap_b'))            # unknown, today

    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    assert rendered[0]['rows'] == [
        {'strategy': 'gap_c', 'realized_today': 12.34, 'realized_total': None, 'trades': 2,
         'win_rate': None, 'unevaluable_trades': 1, 'open_qty': 0, 'unrealized': None},
        {'strategy': 'orb_a', 'realized_today': 15.66, 'realized_total': 115.66, 'trades': 3,
         'win_rate': '67%', 'unevaluable_trades': 0, 'open_qty': 4, 'unrealized': None},
        {'strategy': 'vwap_b', 'realized_today': None, 'realized_total': None, 'trades': 1,
         'win_rate': None, 'unevaluable_trades': 1, 'open_qty': 0, 'unrealized': None},
    ]
    assert rendered[0]['unevaluable_trades'] == 2 and rendered[0]['unmatched_sells'] == 0
    # The buckets beside the rows keep what the ledger computed, unrounded.
    assert rendered[0]['strategies']['orb_a']['realized_today'] == pytest.approx(15.661, abs=1e-9)
    assert rendered[0]['strategies']['orb_a']['realized_total'] == pytest.approx(115.661, abs=1e-9)


def test_the_win_rate_counts_winners_of_less_than_a_dollar_and_shows_no_win_as_zero_percent(
        ledger_cli, today_is):
    """The column an operator reads. Three strategies whose every trade makes
    or loses less than a dollar (SMALL_TRADES): three wins of four are 75%,
    two of two 100% - not the 0% that "a win makes more than a dollar" shows
    for both - and a strategy that traded and never won shows 0%, a figure,
    not the dash of a win rate that is withheld."""
    today_is(dt.date(2026, 11, 13))
    ledger, rendered, _said, cli = ledger_cli
    for event in SMALL_TRADES:
        ledger.append(event)

    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    assert [(row['strategy'], row['trades'], row['win_rate'], row['realized_total'], row['unevaluable_trades'])
            for row in rendered[0]['rows']] == [
        ('gap_c', 2, '100%', 0.51, 0), ('orb_a', 4, '75%', 0.26, 0), ('vwap_b', 2, '0%', -0.75, 0)]
    assert {name: bucket['wins'] for name, bucket in rendered[0]['strategies'].items()} == {
        'gap_c': 2, 'orb_a': 3, 'vwap_b': 0}


@pytest.mark.parametrize('exit_price, shown', [
    (104.1137, 12.34),           # +12.3411: to the dollar 12, to a tenth 12.3, unrounded 12.3411
    (104.1163, 12.35),           # +12.3489: the nearest cent is the one above
    (95.8863, -12.34),           # -12.3411
    (100.0013, 0.0),             # +0.0039: less than half a cent
    (100.0017, 0.01),            # +0.0051
])
def test_the_realized_columns_are_rounded_to_the_cent(ledger_cli, today_is, exit_price, shown):
    """Three shares bought at 100.00 and sold today, in today's column and in
    the total."""
    today_is(dt.date(2026, 11, 13))
    ledger, rendered, _said, cli = ledger_cli
    ledger.append(_fill('BUY', 3, 100.0, 0, order_id=1))
    ledger.append(_fill('SELL', 3, exit_price, 1, order_id=2))

    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    row, = rendered[0]['rows']
    assert (row['realized_today'], row['realized_total']) == (shown, shown)


def test_the_command_says_how_many_sells_found_nothing_to_sell(ledger_cli, monkeypatch):
    """A SELL attributed to a strategy that holds nothing is in no trade and
    in no figure; the count of them is all the report says about it. It is in
    the JSON output and under the table - and only when there is one."""
    ledger, rendered, _said, cli = ledger_cli
    printed = []

    def table():
        monkeypatch.setattr(cli, '_json_mode', False)
        monkeypatch.setattr(cli, 'print_df', lambda frame, **kwargs: None)
        monkeypatch.setattr(cli.console, 'print',
                            lambda *args, **kwargs: printed.append(' '.join(map(str, args))))
        del printed[:]
        cli._handle_strategy_pnl(SimpleNamespace(all=False))
        monkeypatch.setattr(cli, '_json_mode', True)
        return [line for line in printed if 'had no matching attributed BUY' in line]

    ledger.append(_fill('BUY', 10, 100.0, 0, order_id=1))
    ledger.append(_fill('SELL', 10, 110.0, 1, order_id=2))
    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    assert rendered[-1]['unmatched_sells'] == 0
    assert table() == []

    ledger.append(_fill('SELL', 4, 111.0, 2, order_id=3))                     # nothing left to sell
    ledger.append(_fill('SELL', 2, 9.0, 3, order_id=4, strategy='vwap_b'))    # never held anything
    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    assert rendered[-1]['unmatched_sells'] == 2
    assert [row['strategy'] for row in rendered[-1]['rows']] == ['orb_a']     # a strategy that only sold has no row
    assert rendered[-1]['rows'][0]['realized_total'] == 100.0
    line, = table()
    assert line.startswith('[dim]2 SELL fill(s) had no matching attributed BUY')


def test_the_command_says_how_many_closes_have_no_pnl_in_trades_not_in_fill_rows(
        ledger_cli, today_is, monkeypatch):
    """Where a person reads the count: the strategy's column, the report's
    figure in the JSON output, and the line under the table - "N matched
    close(s) lack a usable fill price or cost basis". N is trades. One
    strategy closes the four shapes of ONE_UNPRICED_TRADE (nine fill rows,
    six unknown prices) and a priced trade in three partials; another closes
    a priced trade in partials and nothing else. The line is under the table
    only when there is such a close."""
    today_is(dt.date(2026, 11, 13))
    ledger, rendered, _said, cli = ledger_cli
    printed = []

    def table():
        monkeypatch.setattr(cli, '_json_mode', False)
        monkeypatch.setattr(cli, 'print_df', lambda frame, **kwargs: None)
        monkeypatch.setattr(cli.console, 'print',
                            lambda *args, **kwargs: printed.append(' '.join(map(str, args))))
        del printed[:]
        cli._handle_strategy_pnl(SimpleNamespace(all=False))
        monkeypatch.setattr(cli, '_json_mode', True)
        return [line for line in printed if 'matched close(s) lack' in line]

    _one_trade(ledger, ONE_PRICED_TRADE, 0, 1, strategy='orb_a', conid=1)
    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    assert rendered[-1]['unevaluable_trades'] == 0
    assert table() == []

    for index, shape in enumerate(sorted(ONE_UNPRICED_TRADE)):
        _one_trade(ledger, ONE_UNPRICED_TRADE[shape], 100 + 10 * index, 11 + 2 * index,
                   strategy='vwap_b', conid=2)
    _one_trade(ledger, ONE_PRICED_TRADE, 200, 21, strategy='vwap_b', conid=3)
    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    assert [(row['strategy'], row['trades'], row['unevaluable_trades'], row['win_rate'], row['realized_total'])
            for row in rendered[-1]['rows']] == [('orb_a', 1, 0, '100%', 4.75), ('vwap_b', 5, 4, None, None)]
    assert rendered[-1]['unevaluable_trades'] == 4
    line, = table()
    assert line.startswith('[dim]4 matched close(s) lack a usable fill price or cost basis')


def _a_strategy_and_an_unpriced_manual_close(ledger):
    """A strategy whose only trade is priced, and one close with no price
    evidence under a manual order tag - which `strategies pnl` shows with
    --all only."""
    _one_trade(ledger, ONE_PRICED_TRADE, 0, 1, strategy='orb_a', conid=1)
    _one_trade(ledger, ONE_UNPRICED_TRADE['neither price proven'], 100, 11, strategy='proposal', conid=2)


def test_with_all_the_count_of_closes_with_no_pnl_is_that_of_the_rows_shown(ledger_cli, today_is):
    today_is(dt.date(2026, 11, 13))
    ledger, rendered, _said, cli = ledger_cli
    _a_strategy_and_an_unpriced_manual_close(ledger)

    cli._handle_strategy_pnl(SimpleNamespace(all=True))
    assert [(row['strategy'], row['trades'], row['unevaluable_trades'], row['realized_total'])
            for row in rendered[-1]['rows']] == [('orb_a', 1, 0, 4.75), ('proposal', 1, 1, None)]
    assert rendered[-1]['unevaluable_trades'] == 1


@pytest.mark.xfail(strict=True, reason=(
    'NEW-WP-17-3: without --all `strategies pnl` leaves the manual order tags out of its rows and still '
    'counts their unpriced closes: beside one strategy row with a realized total, a win rate and no unpriced '
    'trade, the JSON says unevaluable_trades 1, and the table is followed by "1 matched close(s) lack a '
    'usable fill price or cost basis" and the words that affected PnL and win rates are unavailable'))
def test_the_count_of_closes_with_no_pnl_is_that_of_the_rows_shown_or_says_where_the_others_are(
        ledger_cli, today_is, monkeypatch):
    """What the command says about unpriced closes is about the rows it
    shows: no row lacks a PnL or a win rate here, so nothing says that one
    does. Either the figure and the line are the rows' own - none, and no
    line - or they say where the close is (--all, which shows its row)."""
    import json
    today_is(dt.date(2026, 11, 13))
    ledger, rendered, _said, cli = ledger_cli
    _a_strategy_and_an_unpriced_manual_close(ledger)

    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    payload = rendered[-1]
    assert [(row['strategy'], row['realized_total'], row['win_rate'], row['unevaluable_trades'])
            for row in payload['rows']] == [('orb_a', 4.75, '100%', 0)]
    assert set(payload['strategies']) == {'orb_a'}

    printed = []
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, 'print_df', lambda frame, **kwargs: None)
    monkeypatch.setattr(cli.console, 'print', lambda *args, **kwargs: printed.append(' '.join(map(str, args))))
    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    about_unpriced = [line for line in printed if 'matched close(s) lack' in line]

    said_of_no_row = [line for line in about_unpriced if '--all' not in line]
    if payload['unevaluable_trades'] != 0 and '--all' not in json.dumps(payload):
        said_of_no_row.append(f"JSON: unevaluable_trades {payload['unevaluable_trades']} beside rows that hold none")
    assert said_of_no_row == []


def test_a_ledger_of_manual_orders_only_says_there_is_nothing_attributed(ledger_cli):
    ledger, rendered, said, cli = ledger_cli
    ledger.append(_fill('BUY', 1, 10.0, 0, strategy='global'))

    cli._handle_strategy_pnl(SimpleNamespace(all=False))
    assert rendered == []
    assert len(said) == 1 and said[0][0] is True and '--all' in said[0][1]


def test_exclude_fill_and_include_fill_do_what_they_are_called(ledger_cli):
    ledger, _rendered, said, cli = ledger_cli
    buy_id, sell_id = _round_trip(ledger)

    cli._handle_fill_exclusion(SimpleNamespace(ids=[buy_id, sell_id], reason='UTC bug'), excluded=True)
    assert said[-1] == (True, '2 fill(s) excluded from the PnL ledger')
    report = ledger.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 2 and report['strategies'] == {}
    assert {e.metadata.get('exclude_reason') for e in ledger.list_fills()} == {'UTC bug'}

    cli._handle_fill_exclusion(SimpleNamespace(ids=[buy_id]), excluded=False)
    assert said[-1] == (True, '1 fill(s) restored to the PnL ledger')
    report = ledger.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 1 and report['unmatched_sells'] == 0
    assert report['strategies']['orb_a']['open_lots'] == [
        {'conid': 1, 'quantity': 10.0, 'entry_price': 100.0}]


@pytest.mark.xfail(strict=True, reason='BUG-57: `strategies exclude-fill` reports failure for a '
                                       'batch with a bad id after excluding the ids before it')
def test_an_exclude_fill_command_that_reports_failure_has_excluded_nothing(ledger_cli):
    ledger, _rendered, said, cli = ledger_cli
    buy_id, sell_id = _round_trip(ledger)

    cli._handle_fill_exclusion(
        SimpleNamespace(ids=[buy_id, 424242, sell_id], reason='typo in the middle'), excluded=True)

    # It reports failure and names the id it could not use; how it words that is free.
    assert said and not any(success for success, _message in said), said
    assert '424242' in said[-1][1]
    report = ledger.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 0
    assert report['strategies']['orb_a']['realized_total'] == pytest.approx(-50.0)
