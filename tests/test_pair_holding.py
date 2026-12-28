"""What is held of a currency pair is what this service's own orders have filled (trader/trading/pair_holding.py).

The numbers are those of the paper account on 2026-12-27: IBKR's list of positions left out the first trade in each pair."""
import itertools
from decimal import Decimal
from types import SimpleNamespace

import deal
import pytest
from hypothesis import given, strategies as st
from ib_async import Contract, Order, OrderStatus, Position, Stock, Trade

from tests.test_account_pnl_contract import ACCOUNT, account_trader, prepare_order_path, subscribe     # noqa: F401 - a fixture
from trader.trading import order_lifecycle, pair_holding
from trader.trading.pair_holding import OwnOrder, checked_held, net_of
from trader.trading.proposal import ExecutionSpec
from trader.trading.trading_runtime import Trader

AUDUSD = Contract(secType='CASH', symbol='AUD', currency='USD', exchange='IDEALPRO', conId=14433401)
EURUSD = Contract(secType='CASH', symbol='EUR', currency='USD', exchange='IDEALPRO', conId=12087792)
SHARE = Stock('PNLTEST', 'SMART', 'USD', conId=99101)


def bought(quantity, certain=True, at=0.0):
    return OwnOrder(True, float(quantity), certain, at)


def sold(quantity, certain=True, at=0.0):
    return OwnOrder(False, float(quantity), certain, at)


def in_time(*orders):
    return tuple(order._replace(at=float(place)) for place, order in enumerate(orders))


# ── the rule ──

@pytest.mark.parametrize('told, orders, holds', [
    # as measured: each of these rows was IBKR's, with what was traded before it
    (-300.0, in_time(bought(300), sold(300)), 0.0), (700.0, in_time(sold(700), bought(700), bought(700), sold(700)), 0.0), (-49_000.0, in_time(bought(49_000), sold(49_000)), 0.0),
    (0.0, in_time(bought(700)), 700.0), (300.0, in_time(bought(700), bought(300)), 1_000.0), (-700.0, in_time(bought(700), bought(300), sold(1_000)), 0.0),
    (0.0, in_time(sold(20_000), bought(0), bought(0)), -20_000.0), (0.0, in_time(bought(20_000), sold(20_000), bought(49_000)), 49_000.0),
    # held overnight, and a part of it sold the next day: the list knows neither
    (0.0, in_time(bought(49_000), sold(20_000)), 29_000.0), (-29_000.0, in_time(bought(49_000), sold(20_000), sold(29_000)), 0.0),
    # nothing of it was ever filled here
    (25_000.0, (), 25_000.0), (25_000.0, (bought(0),), 25_000.0),
    # bought elsewhere: IBKR's row counts, and every unit of it can be sold
    (10_000.0, in_time(sold(10_000)), 10_000.0), (10_000.0, in_time(sold(20_000)), 10_000.0), (25_000.0, in_time(bought(5_000)), 25_000.0), (3_000.0, in_time(sold(10_000), bought(8_000)), 3_000.0), (-7_000.0, in_time(bought(3_000), sold(3_000)), -7_000.0),
    # the first order was filled in two parts, and IBKR left out the first part alone
    (29_000.0, in_time(bought(49_000)), 49_000.0),
    # in doubt
    (-300.0, in_time(bought(300), sold(300, certain=False)), -300.0), (5.0, (bought(float('nan')),), 5.0), (5.0, (bought(-1),), 5.0),
    (0.0, (bought(float('nan')),), 0.0), (0.0, (bought(-1),), 0.0),
    (0.0, in_time(bought(0.1), bought(0.2), sold(0.3)), 0.0), (0.1, in_time(sold(700), bought(1e9 + 0.1), sold(1e9)), -699.9)])
def test_what_is_held(told, orders, holds):
    assert pair_holding.held(told, orders) == pytest.approx(holds, abs=1e-6) and (pair_holding.held(told, orders) == 0.0) is (holds == 0.0)
    assert pair_holding.held(told, orders[::-1]) == pytest.approx(holds, abs=1e-6)                                # by when it was filled, and not as it is listed


SIZES = st.sampled_from([0.0, 300.0, 700.0, 1_000.0, 20_000.0, 49_000.0]) | st.floats(0, 1e6)


@given(orders=st.lists(st.tuples(st.booleans(), SIZES), min_size=1, max_size=10), first=st.integers(0, 9))
def test_whatever_moment_ibkr_begins_at_the_pair_is_held_as_it_was_traded(orders, first):
    """The list of an account that trades nowhere else: what came after some moment, without the first trade of it."""
    own = in_time(*(OwnOrder(buys, size, True) for buys, size in orders))
    told = sum(pair_holding.signed(order) for order in own[first + 1:])
    true = sum(pair_holding.signed(order) for order in own)
    assert checked_held(told, own) == pytest.approx(true, abs=1e-3) or not any(order.filled for order in own)


@given(told=st.floats(-1e6, 1e6) | SIZES, orders=st.lists(st.tuples(st.booleans(), SIZES, st.booleans()), max_size=8))
def test_what_closes_by_ibkrs_word_closes_still(told, orders):
    """The clauses, on anything: never less on that side, but where the word is what the own orders add up to."""
    checked_held(told, in_time(*(OwnOrder(*order) for order in orders)))


@pytest.mark.parametrize('orders, wrong', [((), 7.0), ((bought(5, False),), 5.0), ((bought(5),), 6.0), ((sold(5),), -5.0)])
def test_a_clause_that_is_broken_is_named(monkeypatch, orders, wrong):
    monkeypatch.setattr(pair_holding, 'held', lambda *_: wrong)
    with pytest.raises(deal.PostContractError):
        checked_held(1.0, orders)


def test_an_order_has_ended_where_the_record_says_so():
    assert set(Trader._TERMINAL_STATUSES) >= order_lifecycle._FILLED | order_lifecycle._DEAD and net_of((bought(1), sold(2))) == -1.0


# ── the real Trader ──

MINUTE = itertools.count()


def row(contract, action, filled, status='Filled', seen=True, account=ACCOUNT, **more):
    return {'conId': contract.conId, 'account': account, 'action': action, 'filled': filled, 'status': status, 'fillQuantityKnown': True, 'observedSinceReplay': seen,
            'observed_at': f'2026-12-28T06:{next(MINUTE) % 60:02d}:00+00:00', **more}


@pytest.fixture
def trader(account_trader):                              # noqa: F811
    account_trader.rows, account_trader.listed = [], []
    account_trader.order_tracker = SimpleNamespace(marked_snapshot=lambda: account_trader.rows)
    account_trader.client.ib.positions = lambda account='': [Position(ACCOUNT, contract, size, 1.0) for contract, size in account_trader.listed]
    account_trader._positions_synced_ib = account_trader.client.ib
    del account_trader.get_positions                     # the real one
    return account_trader


def test_a_row_of_a_pair_that_is_not_held_makes_no_order_an_exit(trader):
    """The hole: with IBKR's -49,000 a purchase of 49,000 was an exit, and no gate was asked."""
    trader.listed = [(AUDUSD, -49_000.0)]
    trader.rows = [row(AUDUSD, 'BUY', 49_000.0), row(AUDUSD, 'SELL', 49_000.0)]
    assert not trader.order_reduces_exposure(AUDUSD, 'BUY', 49_000.0) and trader._classified_as_opening
    assert trader.split_for_order(AUDUSD, 'BUY', 49_000.0).open_qty == 49_000.0
    assert trader.get_positions() == []


def test_a_pair_that_is_held_and_not_listed_can_be_closed(trader):
    trader.rows = [row(AUDUSD, 'BUY', 49_000.0), row(AUDUSD, 'SELL', 0.0, 'Submitted'), row(EURUSD, 'BUY', 5.0), row(AUDUSD, 'SELL', 9.0, account='DU_ANOTHER')]
    assert trader.order_reduces_exposure(AUDUSD, 'SELL', 49_000.0) and not trader.order_reduces_exposure(AUDUSD, 'BUY', 1.0)
    plan = trader.split_for_order(AUDUSD, 'SELL', 60_000.0)
    assert (plan.reduce_qty, plan.open_qty) == (49_000.0, 11_000.0)


def test_the_list_says_what_is_held(trader):
    trader.listed = [(AUDUSD, 700.0), (EURUSD, 40.0), (SHARE, 3.0)]
    trader.rows = [row(AUDUSD, 'BUY', 1_000.0), row(AUDUSD, 'BUY', 700.0), row(SHARE, 'SELL', 3.0)]
    assert [(said.contract.symbol, said.position) for said in trader.get_positions()] == [('AUD', 1_700.0), ('EUR', 40.0), ('PNLTEST', 3.0)]


def test_a_pair_that_was_bought_elsewhere_is_sold_in_two_halves(trader):
    """As before: the second half is an exit too (tests/test_forex_quote_orders_at_the_broker.py, R11)."""
    trader.listed = [(EURUSD, 10_000.0)]
    trader.rows = [row(EURUSD, 'SELL', 10_000.0)]
    assert trader.order_reduces_exposure(EURUSD, 'SELL', 10_000.0) and trader.get_positions()[0].position == 10_000.0


def test_the_time_of_a_fill_is_that_of_its_execution(trader):
    """A connection that is made anew says all of the day's orders once more: they are all observed in one second."""
    trader.listed = [(AUDUSD, -29_000.0)]
    trader.rows = [{**row(AUDUSD, action, filled), 'observed_at': '2026-12-28T06:59:07.13+00:00', 'execution': {'time': f'2026-12-28T0{hour}:00:00+00:00'}}
                   for action, filled, hour in (('SELL', 29_000.0, 5), ('SELL', 20_000.0, 4), ('BUY', 49_000.0, 3))]
    assert trader.get_positions() == []


@pytest.mark.parametrize('doubt', [
    {'fillQuantityKnown': False}, {'identityAmbiguous': True}, {'status': 'Submitted', 'observedSinceReplay': False}])
def test_an_order_in_doubt_leaves_ibkrs_word(trader, doubt):
    """Its stop may have been filled while nobody was listening."""
    trader.listed = [(AUDUSD, -20_000.0)]
    trader.rows = [row(AUDUSD, 'BUY', 20_000.0), {**row(AUDUSD, 'SELL', 0.0), **doubt}]
    assert trader.order_reduces_exposure(AUDUSD, 'BUY', 1.0) and trader.get_positions()[0].position == -20_000.0


def test_a_record_that_cannot_be_read_leaves_ibkrs_word(trader, caplog):
    trader.listed = [(AUDUSD, -20_000.0)]
    trader.order_tracker = SimpleNamespace(marked_snapshot=lambda: (_ for _ in ()).throw(OSError('no')))
    assert trader.order_reduces_exposure(AUDUSD, 'BUY', 1.0) and 'OSError' in caplog.text


def test_a_share_is_held_as_ibkr_says_whatever_the_record_has(trader):
    """An exit of anything else is what it was: the record is not asked."""
    trader.listed = [(SHARE, 3.0)]
    trader.order_tracker = SimpleNamespace(marked_snapshot=lambda: pytest.fail('asked'))
    assert trader.order_reduces_exposure(SHARE, 'SELL', 5.0) and trader.split_for_order(SHARE, 'SELL', 5.0).open_qty == 2.0
    assert [said.position for said in trader.get_positions()] == [3.0]


@pytest.mark.asyncio
async def test_a_pair_is_closed_when_nothing_may_be_opened(trader):
    """The day has lost 1,975 of 1,000: what opens is refused, and what closes the pair goes out."""
    ib, item = subscribe(trader)
    ib.emit(item, -1_975.0)
    prepare_order_path(trader)
    trader.order_tracker = tracker = order_lifecycle.OrderLifecycleTracker(None)         # the real record, told by the broker's own event
    tracker.on_trade(Trade(contract=AUDUSD, order=Order(orderId=11162, clientId=5, permId=77, action='BUY', totalQuantity=Decimal(49_000), orderType='LMT', account=ACCOUNT),
                           orderStatus=OrderStatus(orderId=11162, status='Filled', filled=Decimal(49_000), remaining=Decimal(0), avgFillPrice=0.64935, permId=77, clientId=5)))
    assert trader._held_of_a_pair(AUDUSD.conId, 0.0) == 49_000.0
    spec = ExecutionSpec(order_type='LIMIT', limit_price=0.65, exit_type='NONE').to_dict()
    refused = await trader.place_expressive_order(AUDUSD, 'BUY', 1_000.0, spec)
    assert not refused.is_success() and 'daily loss limit exceeded' in refused.error and trader.executioner.placed == []
    closed = await trader.place_expressive_order(AUDUSD, 'SELL', 49_000.0, spec)
    assert closed.is_success(), closed.error
    assert [(each.is_exit, each.order.action, float(each.order.totalQuantity)) for each in trader.executioner.placed] == [(True, 'SELL', 49_000.0)]


def test_an_order_on_a_pair_waits_for_no_report(trader):
    trader._positions_synced_ib = trader.client.ib
    trader.POSITION_PICTURE_WAIT_S = 3.0
    trader._note_a_pair(AUDUSD)
    trader._picture_of = lambda conid: pytest.fail('asked')
    assert trader._report_behind_until(AUDUSD.conId) is None
