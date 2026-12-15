"""A strategy's orders in a book of manual orders, through the real AutoExecutor (BUG-10, the half that is repaired).

The concentration check now counts every working order the broker reports on
an opening order's side (``tests/test_every_working_order.py``,
``tests/test_concentration_counts_manual_orders.py``). Those files drive the
trader. This one drives what stands in front of it in production - the real
``AutoExecutor``, ``MMR.propose`` / ``approve``, the RPC handler, the
durable-intent ``Trader`` and its gate on a real event store
(``tests/test_executor_close_identity.py::native``) - and asks the two
questions the repair raises for a strategy:

  * its CLOSE: does it still go out, as it did, in every book of manual
    orders that leaves its shares free - the ones on its own side, the ones
    in which an entry is now refused? (Since owner decision 12, D38, a
    manual order on the close's side holds its shares: here 100 of 104 are
    held by hand-typed orders and the strategy's 4 are free. The book whose
    first manual order cannot be read is state C8 of that unit: the close is
    refused UNKNOWN, nothing sent, and retried.)
  * its ENTRY, when it is now refused: is it filed as a refusal that sent
    nothing, so that the key is not kept and the next bar's signal opens once
    there is room? (An entry filed UNKNOWN reserves its key: no later open.)

The account: 100,000, cap 10% = 10,000; 100 shares of the instrument are held
by hand at 10.00, and the strategy trades 4.
"""
from decimal import Decimal

import pandas as pd
import pytest
from ib_async import Order, OrderStatus, Trade

from review.test_review_strategy_contract import TS, make_work
from test_executor_close_identity import (  # noqa: F401  (native is a fixture)
    HELD, NATIVE_OWNER, _native_holding_of_four, native)
from trader.objects import Action

DONE = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
UNREADABLE = None


def manual(ctx, side, quantity, perm_id, kind='LMT'):
    """A manual TWS / mobile order in the session's open orders: client id 0,
    no API order id, a permId of its own."""
    total = None if quantity is UNREADABLE else Decimal(str(quantity))
    order = Order(orderId=0, clientId=0, permId=perm_id, action=side, totalQuantity=total, orderType=kind,
                  lmtPrice=9.0 if kind == 'LMT' else None, auxPrice=8.0 if kind == 'STP' else None,
                  account=ctx.server.ib_account, tif='GTC')
    trade = Trade(HELD, order, OrderStatus(orderId=0, permId=perm_id, clientId=0, status='Submitted',
                                           filled=Decimal(0), remaining=total))
    if not hasattr(ctx, 'manual_orders'):
        ctx.manual_orders = []
        own = ctx.server.client.ib.openTrades
        ctx.server.client.ib.openTrades = lambda: [
            *(order for order in ctx.manual_orders if order.orderStatus.status not in DONE), *own()]
    ctx.manual_orders.append(trade)
    return trade


def filed(ctx, kind):
    """How each intent of this kind was filed: by the executor, by ``approve``
    (the proposal) and by the trader (its journal: status, broker orders)."""
    rows = []
    for intent in ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind=kind):
        proposal = ctx.proposals.get(intent['payload']['proposal_id'])
        journal = ctx.server.server_order_journal().get(intent['intent_id'])
        rows.append((intent['status'], proposal.status, (journal['status'], len(journal['orders']))))
    return rows


def at_the_broker(ctx, side):
    return [(trade.order.orderType, float(trade.order.totalQuantity))
            for trade in ctx.server.placed if trade.order.action == side]


def untouched(ctx):
    ctx.server.client.ib.cancelOrder.assert_not_called()
    return all(trade.orderStatus.status == 'Submitted' for trade in ctx.manual_orders)


PLACED = ('WORKING', 'EXECUTED', ('SUBMITTED', 1))

BOOKS = {
    'two manual SELL orders, on the close\'s own side': [('SELL', 60, 'STP'), ('SELL', 40, 'LMT')],
    'two manual SELL orders, the first of unreadable size': [('SELL', UNREADABLE, 'STP'), ('SELL', 40, 'LMT')],
    'two manual BUY orders that fill the cap': [('BUY', 600, 'LMT'), ('BUY', 400, 'LMT')],
    'two manual BUY orders, the first of unreadable size': [('BUY', UNREADABLE, 'LMT'), ('BUY', 40, 'LMT')],
    'five manual orders on both sides': [('BUY', 300, 'LMT'), ('SELL', 30, 'STP'), ('BUY', 300, 'LMT'),
                                         ('SELL', 30, 'LMT'), ('BUY', 400, 'LMT')],
}


UNREADABLE_ON_THE_CLOSES_SIDE = 'two manual SELL orders, the first of unreadable size'


@pytest.mark.parametrize('book', [book for book in BOOKS if book != UNREADABLE_ON_THE_CLOSES_SIDE])
def test_a_strategys_close_goes_out_in_every_book_of_manual_orders(native, book):
    ctx = native
    _native_holding_of_four(ctx)
    for index, (side, quantity, kind) in enumerate(BOOKS[book]):
        manual(ctx, side, quantity, 9001 + index, kind)

    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=1)))

    assert at_the_broker(ctx, 'SELL') == [('MKT', 4.0)]
    assert filed(ctx, 'CLOSE') == [PLACED]
    assert untouched(ctx)


def test_a_strategys_close_beside_a_manual_order_of_unreadable_size_is_refused_and_nothing_is_sent(native):
    """State C8 of D38 (owner decision 12; NOT covered by the answer, built
    as the standing rule). A manual SELL order whose quantity the broker did
    not report is on the close's side. It is a competing order of unreadable
    size like any other: 'UNKNOWN: competing reduction quantity is
    unreadable', raised in the first pass - nothing sent, nothing cancelled,
    and the trader states that nothing was sent, so the executor files a
    refusal it retries, not an UNKNOWN that reserves the key.

    Until D38 the first pass did not see an order without an API order id and
    the close went out: SELL 4 MKT."""
    ctx = native
    _native_holding_of_four(ctx)
    for index, (side, quantity, kind) in enumerate(BOOKS[UNREADABLE_ON_THE_CLOSES_SIDE]):
        manual(ctx, side, quantity, 9001 + index, kind)

    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=1)))

    assert at_the_broker(ctx, 'SELL') == []
    assert untouched(ctx)
    (intent,) = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    assert intent['status'] == 'REJECTED', intent
    assert 'UNKNOWN: competing reduction quantity is unreadable' in str(intent['payload'].get('error')), intent
    journal = ctx.server.server_order_journal().get(intent['intent_id'])
    assert (journal['status'], len(journal['orders'])) == ('RETRYABLE', 0)
    assert ctx.manager.state.open_position(NATIVE_OWNER, HELD.conId) is not None, 'the holding was retired'

    # The manual order is worked off or cancelled where it was placed; the close is asked for again.
    ctx.manual_orders.clear()
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=2)))

    assert at_the_broker(ctx, 'SELL') == [('MKT', 4.0)]


@pytest.mark.parametrize(('book', 'refused_as'), [
    # 100 held by hand + 4 + 600 + 400 = 1,104 shares at 10.00: 11.04% of the account
    ('two manual BUY orders that fill the cap', ('REJECTED', 'FAILED', ('REJECTED', 0))),
    ('five manual orders on both sides', ('REJECTED', 'FAILED', ('REJECTED', 0))),
    # The trader journals it RETRYABLE and says nothing was sent. ``approve`` leaves a proposal
    # APPROVED on any reply that carries the word UNKNOWN (as it does when the one order the old
    # list kept cannot be read); the executor goes by what was sent.
    ('two manual BUY orders, the first of unreadable size', ('REJECTED', 'APPROVED', ('RETRYABLE', 0))),
])
def test_an_entry_that_does_not_fit_beside_every_manual_order_is_refused_and_its_key_is_not_kept(
        native, book, refused_as):
    ctx = native
    for index, (side, quantity, kind) in enumerate(BOOKS[book]):
        manual(ctx, side, quantity, 9001 + index, kind)

    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, quantity=4))

    assert ctx.server.placed == [], 'the entry went out'
    assert filed(ctx, 'OPEN') == [refused_as]
    assert ctx.manager.state.open_position(NATIVE_OWNER, HELD.conId) is None
    assert untouched(ctx)

    # The manual orders are worked off or cancelled where they were placed; the next bar signals again.
    ctx.manual_orders.clear()
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, quantity=4,
                                          bar_ts=TS + pd.Timedelta(minutes=10)))

    assert at_the_broker(ctx, 'BUY') == [('MKT', 4.0)]
    assert filed(ctx, 'OPEN') == [refused_as, PLACED]


@pytest.mark.parametrize('book', ['two manual SELL orders, on the close\'s own side',
                                  'two manual SELL orders, the first of unreadable size'])
def test_an_entry_beside_manual_orders_on_the_other_side_goes_out(native, book):
    ctx = native
    for index, (side, quantity, kind) in enumerate(BOOKS[book]):
        manual(ctx, side, quantity, 9001 + index, kind)

    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, quantity=4))

    assert at_the_broker(ctx, 'BUY') == [('MKT', 4.0)]
    assert filed(ctx, 'OPEN') == [PLACED]
    assert untouched(ctx)


def test_an_entry_that_fits_beside_two_manual_orders_goes_out(native):
    """100 + 4 + 60 + 40 = 204 shares: 2.04% of the account."""
    ctx = native
    manual(ctx, 'BUY', 60, 9001)
    manual(ctx, 'BUY', 40, 9002)

    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, quantity=4))

    assert at_the_broker(ctx, 'BUY') == [('MKT', 4.0)]
    assert filed(ctx, 'OPEN') == [PLACED]
