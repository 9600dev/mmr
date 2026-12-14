"""Every fill records the currency of the instrument that filled; older fills resolve by conId.

Owner decision 51 (BUG-58): "fill currency recorded from now on".

Rule 3 of the unit: from now on every ORDER_FILLED event the order tracker
journals carries `currency` in its metadata - the currency of the contract
that filled. For an older event the ledger takes the catalogue's currency for
its conId when the universes give exactly one; otherwise the currency is
`unknown`, a bucket of its own.

The key is written beside a fill that is being journaled anyway. It is never
a reason to lose the fill: for a contract whose currency cannot be read, or
that states none, nothing is recorded and the event is written exactly as
before (the ledger then asks the catalogue for the conId). And it is kept
beside the tracker's rows, not in them: a row is what the executor and the
reduction coordinator read, and it holds what it always held.

The orders are real ib_async ``Trade`` / ``Order`` / ``Fill`` objects; the
tracker, its SQLite journal, the DuckDB event store, the universe store and
the `strategies pnl` handler are real.
"""
import asyncio
import datetime as dt
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ib_async import Contract
from ib_async.objects import CommissionReport, Execution, Fill
from ib_async.order import Order, OrderStatus, Trade

from catalogue_harness import LIBRARY, definition
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.universe import Universe, UniverseAccessor
from trader.trading.execution_replay import replay_execution_history
from trader.trading.order_lifecycle import OrderLifecycleTracker

ACCOUNT = 'DUM000001'
TRADED_AT = dt.datetime(2026, 12, 8, 20, 0, tzinfo=dt.timezone.utc)
AAA = Contract(conId=111, symbol='AAA', secType='STK', currency='USD')
BHP = Contract(conId=222, symbol='BHP', secType='STK', exchange='ASX', currency='AUD')


class Unreadable:
    """A contract whose currency cannot be read."""
    conId, symbol, secType = 333, 'ODD', 'STK'

    @property
    def currency(self):
        raise RuntimeError('no currency to read')


@pytest.fixture
def book(tmp_path):
    store = EventStore(str(tmp_path / 'events.duckdb'))
    tracker = OrderLifecycleTracker(store)
    yield SimpleNamespace(store=store, tracker=tracker, path=str(tmp_path / 'events.duckdb'))
    tracker.close(timeout=2)


def _filled(contract, order_id, *, action='BUY', shares=10, price='41.25', perm_id=None):
    """One order, filled in one execution, as IB delivers it: (trade, fill)."""
    perm_id = perm_id or 9000 + order_id
    trade = Trade(contract, Order(orderId=order_id, clientId=7, permId=perm_id, account=ACCOUNT,
                                  totalQuantity=D(shares), action=action, orderType='MKT',
                                  orderRef='orb|mmr:i-%d' % order_id),
                  OrderStatus(orderId=order_id, status='Filled', filled=D(shares), remaining=D(0),
                              avgFillPrice=float(price), permId=perm_id, clientId=7))
    fill = Fill(contract, Execution(execId=f'x{order_id}', time=TRADED_AT, orderId=order_id, clientId=7,
                                    permId=perm_id, acctNumber=ACCOUNT, side='BOT' if action == 'BUY' else 'SLD',
                                    shares=D(shares), cumQty=D(shares), price=D(price), avgPrice=D(price),
                                    orderRef='orb|mmr:i-%d' % order_id), CommissionReport(), TRADED_AT)
    return trade, fill


def _fill_events(store):
    return sorted(store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_FILLED), key=lambda e: e.id)


# ---------------------------------------------------------------------------
# From now on: the tracker writes it
# ---------------------------------------------------------------------------

def test_a_fill_records_the_currency_of_the_instrument_that_filled(book):
    for order_id, contract in ((1, AAA), (2, BHP)):
        trade, fill = _filled(contract, order_id)
        book.tracker.on_execution(trade, fill)
    assert book.tracker.flush(10.0), book.tracker.health

    events = _fill_events(book.store)
    assert [(e.symbol, e.conid, e.quantity, e.price, e.metadata['currency']) for e in events] == [
        ('AAA', 111, 10, 41.25, 'USD'), ('BHP', 222, 10, 41.25, 'AUD')]
    assert book.tracker.health['healthy'] is True


def test_a_fill_reported_by_a_status_alone_records_it_too(book):
    trade, _fill = _filled(BHP, 5)
    book.tracker.on_trade(trade)
    assert book.tracker.flush(10.0), book.tracker.health
    event, = _fill_events(book.store)
    assert (event.quantity, event.metadata['currency']) == (10, 'AUD')


def test_the_executions_of_an_order_learned_in_a_replay_record_it(book):
    """The other place a fill row is written: one receipt of a completed order, journaled
    below the completed quantity (decision 73)."""
    lots = [(D(37), D('9.41')), (D(63), D('9.30'))]
    done = Trade(BHP, Order(orderId=0, clientId=0, permId=1818, account=ACCOUNT, totalQuantity=D(100),
                            action='SELL', orderType='STP', orderRef='orb|mmr:i-stop', filledQuantity=D(100)),
                 OrderStatus(status='Filled'))
    fills, cumulative = [], D(0)
    for number, (shares, price) in enumerate(lots, 1):
        cumulative += shares
        fills.append(Fill(BHP, Execution(execId=f'e{number}', time=TRADED_AT, orderId=18, clientId=7, permId=1818,
                                         acctNumber=ACCOUNT, side='SLD', shares=shares, cumQty=cumulative,
                                         price=price, avgPrice=D(0), orderRef='orb|mmr:i-stop'),
                          CommissionReport(), TRADED_AT))
    answer = SimpleNamespace(reqCompletedOrdersAsync=AsyncMock(return_value=[done]),
                             reqExecutionsAsync=AsyncMock(return_value=fills), trades=lambda: [done])
    asyncio.run(replay_execution_history(answer, book.tracker))
    assert book.tracker.flush(10.0), book.tracker.health

    events = _fill_events(book.store)
    assert [(e.quantity, e.price, e.metadata['currency']) for e in events] == [(37, 9.41, 'AUD'), (63, 9.30, 'AUD')]


def test_a_currency_that_cannot_be_read_is_not_recorded_and_the_fill_is_journaled_as_before(book):
    trade, fill = _filled(Unreadable(), 3, action='SELL')
    book.tracker.on_execution(trade, fill)
    assert book.tracker.flush(10.0), book.tracker.health

    event, = _fill_events(book.store)
    assert (event.symbol, event.conid, event.action, event.quantity, event.price) == ('ODD', 333, 'SELL', 10, 41.25)
    # the metadata of a fill as it was before the key existed, to the key
    assert event.metadata == {
        'status': 'Filled', 'cumulative_filled': 10, 'remaining': 0, 'broker_identity': f'{ACCOUNT}:perm:9003',
        'broker_status': 'Filled', 'fill_quantity_known': True, 'price_evaluable': True, 'execId': 'x3'}
    # the observation was ingested: nothing was refused and no replay is asked for
    assert book.tracker.health['healthy'] is True
    assert book.tracker.replay_refusal() == ('', False)
    row, = book.tracker.snapshot()
    assert (row['status'], row['filled'], row['fillQuantityKnown']) == ('Filled', 10, True)


@pytest.mark.parametrize('currency', [None, 0, 12.5, b'USD', '', '  '])
def test_a_currency_that_is_not_text_is_not_recorded(book, currency):
    contract = SimpleNamespace(conId=444, symbol='NUM', secType='STK', currency=currency)
    trade, fill = _filled(contract, 4)
    book.tracker.on_execution(trade, fill)
    assert book.tracker.flush(10.0), book.tracker.health
    event, = _fill_events(book.store)
    assert 'currency' not in event.metadata and event.quantity == 10
    assert book.tracker.health['healthy'] is True


def test_a_later_fill_of_a_contract_that_states_nothing_keeps_what_the_instrument_stated(book):
    """The currency is the instrument's: once a contract of the conId has stated it, a
    later observation whose contract is blank does not take it back."""
    trade, fill = _filled(BHP, 7)
    book.tracker.on_execution(trade, fill)
    blank = SimpleNamespace(conId=BHP.conId, symbol='BHP', secType='STK')
    trade, fill = _filled(blank, 8, action='SELL')
    book.tracker.on_execution(trade, fill)
    assert book.tracker.flush(10.0), book.tracker.health
    assert [e.metadata.get('currency') for e in _fill_events(book.store)] == ['AUD', 'AUD']


def test_the_tracker_s_row_holds_what_it_always_held(book):
    """What the executor and the reduction coordinator read is not where the currency is kept."""
    trade, fill = _filled(BHP, 6)
    book.tracker.on_execution(trade, fill)
    assert book.tracker.flush(10.0), book.tracker.health
    row, = book.tracker.snapshot()
    assert 'currency' not in row and 'currency' not in (row.get('execution') or {})
    assert set(row) <= {'orderId', 'status', 'brokerStatus', 'filled', 'fillQuantityKnown', 'remaining',
                        'totalQuantity', 'avgFillPrice', 'orderRef', 'brokerOrderRef', 'clientIntentId',
                        'action', 'orderType', 'conId', 'symbol', 'account', 'clientId', 'permId',
                        'observed_at', 'identity', 'execution'}


# ---------------------------------------------------------------------------
# Older rows: the catalogue's currency for the conId, or `unknown`
# ---------------------------------------------------------------------------

def _old_fills(path, round_trips):
    """Round trips recorded before the key existed: (strategy, conid, symbol, pnl per share)."""
    store = EventStore(path)
    t0 = dt.datetime(2026, 11, 13, 10, 0)
    for number, (strategy, conid, symbol, gain) in enumerate(round_trips):
        for step, (action, price) in enumerate((('BUY', 50.0), ('SELL', 50.0 + gain))):
            store.append(TradingEvent(
                EventType.ORDER_FILLED, t0 + dt.timedelta(seconds=10 * number + step), strategy, conid=conid,
                symbol=symbol, action=action, quantity=100, price=price, order_id=10 * number + step + 1,
                metadata={'price_evaluable': True}))
    return store


def _strategies_pnl(monkeypatch, path):
    from trader import mmr_cli, sdk
    from trader.container import Container
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {'duckdb_path': path})))
    rpc = SimpleNamespace(rpc=lambda **kwargs: SimpleNamespace(get_portfolio=lambda: []))
    monkeypatch.setattr(sdk, 'MMR', lambda **kwargs: SimpleNamespace(connect=lambda: SimpleNamespace(_rpc=rpc)))
    rendered = []
    monkeypatch.setattr(mmr_cli, 'print_dict', lambda obj, **kwargs: rendered.append(obj))
    monkeypatch.setattr(mmr_cli, '_json_mode', True)
    mmr_cli._handle_strategy_pnl(SimpleNamespace(all=False))
    return rendered[0]


def _catalogue(path, **universes):
    accessor = UniverseAccessor(path, LIBRARY)
    for name, definitions in universes.items():
        accessor.update(Universe(name, list(definitions)))


def test_an_old_fill_takes_the_catalogue_s_currency_for_its_conid(monkeypatch, tmp_path):
    path = str(tmp_path / 'mmr.duckdb')
    _old_fills(path, [('pairs', 111, 'AAA', 1.0), ('pairs', 222, 'BHP', 2.0)])
    _catalogue(path, us=[definition(111, 'AAA', 'SMART', 'NASDAQ', 'USD')],
               asx=[definition(222, 'BHP', 'ASX', 'ASX', 'AUD')],
               portfolio=[definition(222, 'BHP', 'ASX', 'ASX', 'AUD')])       # twice, one currency

    output = _strategies_pnl(monkeypatch, path)
    assert [(row['strategy'], row['currency'], row['realized_total'], row['trades'])
            for row in output['rows']] == [('pairs', 'AUD', 200.0, 1), ('pairs', 'USD', 100.0, 1)]
    assert output['strategies']['pairs']['realized_total'] is None            # 300.0 is not an amount
    assert output['strategies']['pairs']['mixed_currencies'] is True


def test_a_conid_the_catalogue_holds_in_two_currencies_or_not_at_all_is_unknown(monkeypatch, tmp_path):
    path = str(tmp_path / 'mmr.duckdb')
    _old_fills(path, [('two', 555, 'DUAL', 1.0), ('none', 666, 'GONE', 1.0), ('one', 111, 'AAA', 1.0)])
    _catalogue(path, us=[definition(111, 'AAA', 'SMART', 'NASDAQ', 'USD'),
                         definition(555, 'DUAL', 'SMART', 'NYSE', 'USD')],
               other=[definition(555, 'DUAL', 'TSE', 'TSE', 'CAD')])

    output = _strategies_pnl(monkeypatch, path)
    assert {row['strategy']: (row.get('currency'), row['realized_total']) for row in output['rows']} == {
        'two': (None, 100.0), 'none': (None, 100.0), 'one': ('USD', 100.0)}
    assert 'currency' not in output['strategies']['two'] and 'currency' not in output['strategies']['none']


def test_an_unknown_currency_is_a_row_of_its_own_beside_a_known_one(monkeypatch, tmp_path):
    """One strategy, one instrument the catalogue knows and one it does not: two rows, and
    the 100 of the unknown one is in neither the USD figure nor a total."""
    path = str(tmp_path / 'mmr.duckdb')
    _old_fills(path, [('pairs', 111, 'AAA', 1.0), ('pairs', 666, 'GONE', 3.0)])
    _catalogue(path, us=[definition(111, 'AAA', 'SMART', 'NASDAQ', 'USD')])

    output = _strategies_pnl(monkeypatch, path)
    assert [(row['strategy'], row['currency'], row['realized_total']) for row in output['rows']] == [
        ('pairs', 'USD', 100.0), ('pairs', 'unknown', 300.0)]
    entry = output['strategies']['pairs']
    assert entry['mixed_currencies'] is True and entry['realized_total'] is None
    assert list(entry['by_currency']) == ['USD', 'unknown']


def test_a_ledger_of_old_rows_read_without_a_resolver_is_one_bucket_with_the_keys_it_had(tmp_path):
    store = _old_fills(str(tmp_path / 'mmr.duckdb'), [('pairs', 111, 'AAA', 1.0), ('pairs', 222, 'BHP', 2.0)])
    entry = store.realized_pnl_by_strategy()['strategies']['pairs']
    assert entry == {'realized_total': 300.0, 'realized_today': 0.0, 'closed_trades': 2, 'wins': 2,
                     'open_lots': [], 'unevaluable_trades': 0, 'unevaluable_trades_today': 0}


def test_what_was_recorded_with_the_fill_wins_over_the_catalogue(monkeypatch, tmp_path):
    path = str(tmp_path / 'mmr.duckdb')
    store = EventStore(path)
    t0 = dt.datetime(2026, 12, 14, 10, 0)
    for step, (action, price) in enumerate((('BUY', 50.0), ('SELL', 51.0))):
        store.append(TradingEvent(EventType.ORDER_FILLED, t0 + dt.timedelta(seconds=step), 'orb', conid=222,
                                  symbol='BHP', action=action, quantity=100, price=price, order_id=step + 1,
                                  metadata={'price_evaluable': True, 'currency': 'AUD'}))
    _catalogue(path, wrong=[definition(222, 'BHP', 'NYSE', 'NYSE', 'USD')])
    row, = _strategies_pnl(monkeypatch, path)['rows']
    assert (row['strategy'], row['currency'], row['realized_total']) == ('orb', 'AUD', 100.0)


def test_a_catalogue_that_cannot_be_read_leaves_old_fills_unknown_and_the_ledger_readable(monkeypatch, tmp_path):
    path = str(tmp_path / 'mmr.duckdb')
    _old_fills(path, [('pairs', 111, 'AAA', 1.0)])

    def broken(self):
        raise RuntimeError('universes unreadable')

    monkeypatch.setattr(UniverseAccessor, 'get_all', broken)
    row, = _strategies_pnl(monkeypatch, path)['rows']
    assert (row['realized_total'], row['trades']) == (100.0, 1)
    assert list(row) == ['strategy', 'realized_today', 'realized_total', 'trades', 'win_rate',
                         'unevaluable_trades', 'open_qty', 'unrealized']         # the row as it always was
