"""Exits beside a cancel the trader would not make: the differential.

``mmr cancel N`` ends in ``TradeExecutioner.cancel_order_id``, and so does
every cancel the strategy executor asks for: of its own stop before it sends a
close, and of an entry order that is still working when the close is decided.
The repair of BUG-234 / BUG-271 / BUG-431 changes what that routine SAYS - the
reply of a cancel that was not made carries its reason, the trader's ERROR for
the same cancel asked again and again is said at intervals, and a cancel asked
with no IB socket names the order. It must change nothing that is SENT: which
cancels are written, which exits go out, and when a strategy's close that
waits on its stop's cancel goes out. The first rule of the system is that an
exit is never refusable.

This file is the acceptance test for that. It was written BEFORE the repair
and uses nothing the repair added: every test passes unchanged on the tree
before it, cell for cell (``EXPECTED`` is the table of
tests/test_exchange_rate_rows_exit_differential.py, measured there; the
numbers of the strategy's close are stated here). Passing on both trees is the
differential.

* Every kind of exit the trader places - a plain close, a partial close at a
  limit, a cover, a close beside its owner's working stop, the reduction half
  of a position-crossing order, a protective stop, an emergency close, a
  resize trim, a strategy's close as ``approve`` sends it - is sent through
  the real stack right after the trader has declined a cancel, three times in
  a row, in each of the ways it can: no order of that number, another API
  client's order, an order placed by hand in TWS, and an own order the broker
  session does not track.
* A strategy's close, through the real ``AutoExecutor`` and ``MMR.propose`` /
  ``approve``: in the same states, beside its working stop and with its entry
  order still working (two of four filled); and while the trader declines the
  cancel of the strategy's OWN stop, or of its own entry order - the close
  waits, the cancel is asked once per pass, and the close goes out in the
  pass in which the cancel is made.

HARM: a close, a stop or a strategy's exit that does not go out, goes out
later, or is preceded by a cancel it was not preceded by, because the trader
had something to say about another cancel.
"""

from __future__ import annotations

from types import SimpleNamespace

import pandas as pd
import pytest
from ib_async import Order

from gate_harness import shut_down, submissions
from review.test_review_strategy_contract import TS, make_work
from test_account_rows_order_paths import _sent, _trader
from test_exchange_rate_rows_exit_differential import (EXPECTED, _FLIP, _a_holding_of_four, _the_strategys_account_rows,
                                                       _the_strategy_says_sell)
from test_executor_close_identity import HELD, NATIVE_OWNER, native  # noqa: F401  (native is a fixture)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action

OWN = 7                     # the review harness's API client id
ASKED = 3                   # how often the cancel is asked before the exit


def _order(order_id, client_id):
    return Order(orderId=order_id, clientId=client_id, permId=770000 + order_id, action='SELL',
                 totalQuantity=10, orderType='STP', auxPrice=7.0)


# name -> (the number the operator asks to cancel, the order the book holds under it or None,
#          whether a cancel request is written for it)
DECLINED = {
    'no-cancel-was-asked': None,
    'no-order-of-that-number': (987_654, None, False),
    'another-api-clients-order': (13, _order(13, 9), False),
    'an-order-placed-by-hand-in-tws': (0, _order(0, 0), False),
    'an-own-order-the-session-does-not-track': (4242, _order(4242, OWN), True),
}


def _decline_a_cancel(server, api, state, *, placed_orders=False) -> int:
    """The trader is asked ``ASKED`` times for the cancel of ``state`` and
    declines each time. Returns how many cancel requests that wrote."""
    if DECLINED[state] is None:
        return 0
    number, held_under_it, written = DECLINED[state]
    book = server.book

    def get_order(order_id):
        if order_id == number:
            return held_under_it
        return book.get_order(order_id) if placed_orders else None

    server.book = SimpleNamespace(get_open_order_count=lambda *_: 0, get_order=get_order)
    before = server.client.ib.cancelOrder.call_count
    replies = [api.cancel_order(number) for _ in range(ASKED)]
    assert not any(reply.is_success() for reply in replies), 'the trader made a cancel this state says it declines'
    wrote = server.client.ib.cancelOrder.call_count - before
    assert wrote == (ASKED if written else 0)
    if placed_orders:
        server.book = book
    return wrote


# --------------------------------------------------------------------------
# The exits the trader places
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(DECLINED))
@pytest.mark.parametrize('exit_order, path', list(EXPECTED),
                         ids=[f'{function.__name__.strip("_")}-{path}' for function, path in EXPECTED])
async def test_an_exit_reaches_the_broker_as_it_did_before_beside_a_declined_cancel(tmp_path, exit_order, path, state):
    trader, books = _trader(durable_dir=tmp_path)
    api = TraderServiceApi(trader)
    try:
        wrote = _decline_a_cancel(trader, api, state)
        replies = await exit_order(trader, books, api, path)
    finally:
        shut_down(trader)

    stamped = {row.order_id: bool((row.metadata or {}).get('exit_class'))
               for row in submissions(trader.event_store.events)}
    exits = [row for row, trade in zip(_sent(trader), trader.placed) if stamped[trade.order.orderId]]
    others = [row for row, trade in zip(_sent(trader), trader.placed) if not stamped[trade.order.orderId]]
    cancels = trader.client.ib.cancelOrder.call_count - wrote

    assert (exits, cancels) == EXPECTED[exit_order, path]
    if exit_order is not _FLIP:
        assert others == []
        assert all(reply.is_success() for reply in replies), [reply.error for reply in replies]
    else:
        # the 50 that open a short are an opening order, placed on a healthy account as before
        assert others == [(100, 'SELL', 50.0, 'MKT', None, None, 'Submitted')]


# --------------------------------------------------------------------------
# A strategy's close: the real AutoExecutor, through propose / approve
# --------------------------------------------------------------------------

def _count_the_cancels_asked(ctx) -> list:
    """Every cancel the executor asks the trader for from here on, by order number."""
    asked: list = []
    rpc = ctx.sdk._client.rpc()

    def cancel_order(order_id):
        asked.append(order_id)
        return ctx.api.cancel_order(order_id)

    rpc.cancel_order = cancel_order
    return asked


@pytest.mark.parametrize('state', list(DECLINED))
def test_a_strategys_close_reaches_the_broker_as_it_did_before(native, monkeypatch, state):
    ctx = native
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=False)
    wrote = _decline_a_cancel(ctx.server, ctx.api, state, placed_orders=True)

    sent = _the_strategy_says_sell(ctx)

    assert sent == [('SELL', 4.0, 'MKT', None, 'Submitted')]
    assert ctx.server.client.ib.cancelOrder.call_count - wrote == 0
    closing, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    assert ctx.proposals.get(closing['payload']['proposal_id']).status == 'EXECUTED'


@pytest.mark.parametrize('state', list(DECLINED))
def test_a_strategys_close_beside_its_working_stop_reaches_the_broker_as_it_did_before(native, monkeypatch, state):
    """The executor cancels its own stop and sells the four shares; no other
    order is cancelled and no stop is placed again."""
    ctx = native
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=True)
    asked = _count_the_cancels_asked(ctx)
    wrote = _decline_a_cancel(ctx.server, ctx.api, state, placed_orders=True)
    stop = ctx.server.placed[1]

    sent = _the_strategy_says_sell(ctx)

    assert sent == [('SELL', 4.0, 'STP', 9.2, 'Cancelled'), ('SELL', 4.0, 'MKT', None, 'Submitted')]
    assert asked == [stop.order.orderId]
    assert ctx.server.client.ib.cancelOrder.call_count - wrote == 1


# What the book answers for the strategy's own stop while the trader declines its cancel.
STOP_HIDDEN_BY = {
    'the-book-no-longer-holds-it': lambda stop: None,
    'another-clients-order-of-its-number': lambda stop: _order(stop.order.orderId, 9),
}
PASSES = 4


@pytest.mark.parametrize('hidden_by', list(STOP_HIDDEN_BY))
def test_a_close_that_waits_on_its_stops_cancel_asks_every_pass_and_goes_out_when_it_is_made(
        native, monkeypatch, hidden_by):
    """The trader declines the cancel of the strategy's own stop (BUG-271's
    state). Pass after pass the executor asks again, writes no cancel and
    sends no close; the stop stays working. In the pass in which the trader
    makes the cancel, the close goes out - once."""
    ctx = native
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=True)
    asked = _count_the_cancels_asked(ctx)
    stop = ctx.server.placed[1]
    book = ctx.server.book
    ctx.server.book = SimpleNamespace(
        get_open_order_count=lambda *_: 0,
        get_order=lambda order_id: (STOP_HIDDEN_BY[hidden_by](stop) if order_id == stop.order.orderId
                                    else book.get_order(order_id)))

    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=1)))
    during = []
    for _ in range(PASSES):
        ctx.manager.manage_positions()
        during.append((len(asked), ctx.server.client.ib.cancelOrder.call_count, len(ctx.server.placed),
                       stop.orderStatus.status))

    # one request per pass after the signal's own, none written, nothing placed, the stop working
    assert during == [(n, 0, 2, 'Submitted') for n in range(2, PASSES + 2)], during
    assert set(asked) == {stop.order.orderId}
    closing, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    assert closing['status'] == 'WAITING'

    ctx.server.book = book                              # the trader can reach the stop again
    ctx.manager.manage_positions()
    ctx.manager.manage_positions()

    assert len(asked) == PASSES + 2 and ctx.server.client.ib.cancelOrder.call_count == 1
    assert [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType, trade.orderStatus.status)
            for trade in ctx.server.placed[1:]] == [('SELL', 4.0, 'STP', 'Cancelled'), ('SELL', 4.0, 'MKT', 'Submitted')]


# --------------------------------------------------------------------------
# A close decided while the strategy's ENTRY order is still working
# --------------------------------------------------------------------------

def _an_entry_that_filled_two_of_four(ctx) -> None:
    """BUY 4 is working at the broker and two shares have filled: the
    strategy holds 2 and its entry order is still live for the other 2."""
    ctx.sdk._contract_map = {}
    _the_strategys_account_rows(ctx, 'healthy')
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, quantity=4))
    entry, = ctx.server.placed
    ctx.inventory[HELD.conId] += 2
    entry.orderStatus.filled = 2.0
    entry.orderStatus.remaining = 2.0
    entry.orderStatus.avgFillPrice = 10
    ctx.server.order_tracker.on_trade(entry)
    assert ctx.server.order_tracker.flush(timeout=1)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(NATIVE_OWNER, HELD.conId)['quantity'] == 2


def _everything_sent(ctx) -> list:
    return [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType, trade.orderStatus.status)
            for trade in ctx.server.placed]


@pytest.mark.parametrize('state', list(DECLINED))
def test_a_close_cancels_the_entry_order_that_is_still_working_and_sells_what_filled(native, state):
    ctx = native
    _an_entry_that_filled_two_of_four(ctx)
    asked = _count_the_cancels_asked(ctx)
    wrote = _decline_a_cancel(ctx.server, ctx.api, state, placed_orders=True)
    entry = ctx.server.placed[0]

    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=1)))
    ctx.manager.manage_positions()
    ctx.manager.manage_positions()

    assert _everything_sent(ctx) == [('BUY', 4.0, 'MKT', 'Cancelled'), ('SELL', 2.0, 'MKT', 'Submitted')]
    assert asked == [entry.order.orderId]
    assert ctx.server.client.ib.cancelOrder.call_count - wrote == 1


@pytest.mark.parametrize('hidden_by', list(STOP_HIDDEN_BY))
def test_a_close_that_waits_on_its_entry_orders_cancel_asks_every_pass_and_goes_out_when_it_is_made(
        native, hidden_by):
    """The same wait as for the stop, one step earlier in the close: the
    trader declines the cancel of the strategy's working entry order."""
    ctx = native
    _an_entry_that_filled_two_of_four(ctx)
    asked = _count_the_cancels_asked(ctx)
    entry = ctx.server.placed[0]
    book = ctx.server.book
    ctx.server.book = SimpleNamespace(
        get_open_order_count=lambda *_: 0,
        get_order=lambda order_id: (STOP_HIDDEN_BY[hidden_by](entry) if order_id == entry.order.orderId
                                    else book.get_order(order_id)))

    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=1)))
    during = []
    for _ in range(PASSES):
        ctx.manager.manage_positions()
        during.append((len(asked), ctx.server.client.ib.cancelOrder.call_count, _everything_sent(ctx)))

    assert during == [(n, 0, [('BUY', 4.0, 'MKT', 'Submitted')]) for n in range(2, PASSES + 2)], during
    assert set(asked) == {entry.order.orderId}

    ctx.server.book = book
    ctx.manager.manage_positions()
    ctx.manager.manage_positions()

    assert len(asked) == PASSES + 2 and ctx.server.client.ib.cancelOrder.call_count == 1
    assert _everything_sent(ctx) == [('BUY', 4.0, 'MKT', 'Cancelled'), ('SELL', 2.0, 'MKT', 'Submitted')]
