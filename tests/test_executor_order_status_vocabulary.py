"""The executor, the warning marker and the open-order count - end to end.

A real ``AutoExecutor`` over the real SDK (``propose`` / ``approve`` /
``place_protective_order``), the real RPC handlers and the real ``Trader``,
with the gate reading a real ``BookSubject`` and the real account reader
(``tests/test_auto_executor.py``'s native fixtures; the broker is the review
harness's fake, which takes every order and fills none by itself).

Two changes to the order-status vocabulary are followed up to the executor:

* The open-order count (BUG-46, part b). A live order carrying ib_async's
  warning marker (``ValidationError``) or in ``ApiUpdate`` counts toward
  ``max_open_orders``. At the executor that must refuse an OPEN at the cap -
  filed REJECTED, nothing sent - and must not change a CLOSE by one order:
  the same stop is cancelled and the same market order is sent whatever else
  is open.
* A notice is not a rejection (BUG-43). The executor's own protective stop
  that draws the "held until the venue opens" notice - or a 2109 and then a
  10349 - before its first status used to come back "IB REJECTED" while the
  stop was live at the broker, and the executor filed the protective intent
  UNKNOWN. It is WORKING now, no second stop is placed, and the close that
  follows cancels that stop and sells. Since the owner's decision 48
  (2026-12-13) the same holds for 404, 481, 10233, 131 and 10018, alone and
  behind the 2109 every stop draws.
"""
import datetime as dt

import pandas as pd
import pytest
from ib_async import Order, OrderStatus, Stock, Trade
from ib_async.objects import TradeLogEntry

from test_auto_executor import (TS, Action, _freeze_clock, _native_open_with_protection,  # noqa: F401 (fixtures)
                                _native_protection_intents, native_protection_owner, native_submit_owner)
from trader.strategy.execution_intents import IntentStore

CAP = 15                                # RiskLimits().max_open_orders
MARKERS = ('ValidationError', 'ApiUpdate')
HOLD = ('Order Message:\nSELL 40 AUDIT NYSE\nWarning: Your order will not be placed at the exchange until '
        '2026-12-09 09:30:00 US/Eastern')


def _the_gate_reads_the_book(ctx):
    """The review harness fixes the gate's inputs (open orders 0); put the
    real reader back, so the count comes from the server's book."""
    del ctx.server.gather_risk_inputs                       # -> Trader.gather_risk_inputs
    ctx.server._read_account_daily_pnl = lambda: (0.0, True)


def _other_orders(ctx, how_many, status):
    """``how_many`` orders in other instruments on the server's book, each in
    ``status`` (somebody else's working orders, as far as this strategy goes)."""
    for index in range(how_many):
        order = Order(orderId=900 + index, clientId=7, permId=7000 + index, action='BUY', totalQuantity=1,
                      orderType='LMT', lmtPrice=5.0, account=ctx.server.ib_account, orderRef='elsewhere')
        ctx.server.book.add_update_trade(Trade(
            Stock(f'OTH{index:02d}', 'SMART', 'USD', conId=500 + index), order,
            OrderStatus(orderId=900 + index, clientId=7, status=status)))


def _placed(ctx):
    return [(str(t.order.action), t.order.orderType, float(t.order.totalQuantity), t.orderStatus.status)
            for t in ctx.server.placed]


def _intents(ctx, kind):
    store = IntentStore(ctx.path)
    try:
        return store.all(strategy=ctx.owner, conid=ctx.contract.conId, kind=kind)
    finally:
        store.journal.close()


def _sell(ctx):
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))


# --------------------------------------------------------------------------
# The open-order count
# --------------------------------------------------------------------------

class TestTheOpenOrderCountAtTheExecutor:
    @pytest.mark.parametrize('others', [None, *MARKERS])
    def test_a_close_sends_the_same_orders_whatever_else_is_open(self, native_protection_owner, others):
        ctx = native_protection_owner
        stop, _ = _native_open_with_protection(ctx, quantity=40)
        _the_gate_reads_the_book(ctx)
        if others:
            _other_orders(ctx, CAP, others)
        # the strategy's own stop is open too
        assert ctx.server.book.get_open_order_count() == (CAP + 1 if others else 1)

        _sell(ctx)

        assert _placed(ctx) == [('BUY', 'MKT', 40.0, 'Filled'), ('SELL', 'STP', 40.0, 'Cancelled'),
                                ('SELL', 'MKT', 40.0, 'Submitted')]
        assert ctx.cancel_calls == [stop.order.orderId]
        closing, = _intents(ctx, 'CLOSE')
        assert closing['status'] == 'WORKING'
        assert closing['payload']['order_ids'] == [ctx.server.placed[-1].order.orderId]

    @pytest.mark.parametrize('marker', MARKERS)
    def test_an_open_at_the_cap_is_refused_and_filed_rejected(self, native_protection_owner, marker):
        ctx = native_protection_owner
        _the_gate_reads_the_book(ctx)
        _other_orders(ctx, CAP, marker)
        assert ctx.server.book.get_open_order_count() == CAP

        ctx.manager._process_signal(ctx.work(quantity=40))

        assert ctx.server.placed == []
        opening, = _intents(ctx, 'OPEN')
        assert opening['status'] == 'REJECTED'                 # a clean refusal: nothing reserved, the key is free
        assert f'max open orders exceeded: {CAP} >= {CAP}' in opening['payload']['error']
        assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None

    @pytest.mark.parametrize('marker', MARKERS)
    def test_an_open_one_below_the_cap_is_placed(self, native_protection_owner, marker):
        ctx = native_protection_owner
        _the_gate_reads_the_book(ctx)
        _other_orders(ctx, CAP - 1, marker)

        ctx.manager._process_signal(ctx.work(quantity=40))

        assert _placed(ctx) == [('BUY', 'MKT', 40.0, 'Submitted')]
        opening, = _intents(ctx, 'OPEN')
        assert opening['status'] == 'WORKING'


# --------------------------------------------------------------------------
# A notice on the executor's own stop
# --------------------------------------------------------------------------

def _stops_come_back_as(ctx, monkeypatch, entries):
    """Every STP the fake broker takes comes back carrying ib_async's warning
    marker with ``entries(order)`` as its log - the shape the real wrapper
    leaves when the messages arrive before the order's first status
    (tests/test_acceptance_real_wrapper.py builds it from the wire)."""
    place = ctx.server.client.subscribe_place_order.side_effect

    async def place_and_mark(contract, order):
        result = await place(contract, order)
        if order.orderType == 'STP':
            trade = next(t for t in ctx.server.placed if t.order.orderId == order.orderId)
            at = dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc)
            trade.log.extend(TradeLogEntry(at, 'ValidationError', text, code) for code, text in entries(order))
            trade.orderStatus.status = 'ValidationError'
            ctx.server.book.add_update_trade(trade)
            ctx.server.order_tracker.on_trade(trade)
            assert ctx.server.order_tracker.flush(timeout=1)
        return result

    monkeypatch.setattr(ctx.server.client.subscribe_place_order, 'side_effect', place_and_mark)


NOTICES = {
    'held until the venue opens': lambda order: [(399, f'Warning 399, reqId {order.orderId}: {HOLD}')],
    '2109 then 10349': lambda order: [
        (2109, f"Warning 2109, reqId {order.orderId}: Order Event Warning:Attribute 'Outside Regular Trading "
               "Hours' is ignored based on the order type and destination."),
        (10349, 'Info 10349: Order TIF was set to DAY based on order preset.')],
}

# The five order messages the owner decided are notices about an order IB
# accepted (decision 48, 2026-12-13), in IBKR's own words.
DECIDED_NOTICES = {
    404: 'Shares for this order are not immediately available for short sale. The order will be held while '
         'we attempt to locate the shares.',
    481: 'Order size was reduced.',
    10233: 'Defaults were inherited from CASH preset during the creation of this order.',
    131: 'The sweep-to-fill flag and display size are only valid for US stocks routed through SMART, and '
         'will be ignored.',
    10018: 'Orders use EV warning.',
}


def _one_of_the_five(code, *, after_2109=False):
    def entries(order):
        outside = [(2109, f"Warning 2109, reqId {order.orderId}: Order Event Warning:Attribute 'Outside Regular "
                          "Trading Hours' is ignored based on the order type and destination.")]
        return (outside if after_2109 else []) + [
            (code, f'Warning {code}, reqId {order.orderId}: {DECIDED_NOTICES[code]}')]
    return entries


# Each of the five alone, and the two a stop is likeliest to draw (held; size reduced) behind its 2109.
NOTICES.update({f'{code}': _one_of_the_five(code) for code in DECIDED_NOTICES})
NOTICES.update({f'2109 then {code}': _one_of_the_five(code, after_2109=True) for code in (404, 481)})


class TestANoticeOnTheExecutorsStop:
    @pytest.mark.parametrize('notice', sorted(NOTICES))
    def test_the_stop_is_working_not_unknown_and_the_close_that_follows_goes_out(
            self, native_protection_owner, monkeypatch, notice):
        ctx = native_protection_owner
        _stops_come_back_as(ctx, monkeypatch, NOTICES[notice])
        ctx.manager._process_signal(ctx.work(quantity=40))
        opening, = ctx.server.placed
        ctx.fill(opening)

        ctx.manager.manage_positions()                       # places the protective stop

        assert _placed(ctx) == [('BUY', 'MKT', 40.0, 'Filled'), ('SELL', 'STP', 40.0, 'ValidationError')]
        stop = ctx.server.placed[1]
        protective, = _native_protection_intents(ctx)
        assert protective['status'] == 'WORKING'
        assert protective['payload']['order_ids'] == [stop.order.orderId]
        assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['protective_order_id'] == stop.order.orderId

        for _ in range(3):                                    # later passes leave that stop alone
            ctx.manager.manage_positions()
        assert len(ctx.server.placed) == 2 and len(ctx.protection_calls) == 1 and ctx.cancel_calls == []
        assert stop.orderStatus.status == 'ValidationError'

        _sell(ctx)                                            # and the exit is what it always was

        assert _placed(ctx) == [('BUY', 'MKT', 40.0, 'Filled'), ('SELL', 'STP', 40.0, 'Cancelled'),
                                ('SELL', 'MKT', 40.0, 'Submitted')]
        assert ctx.cancel_calls == [stop.order.orderId]
        closing, = _intents(ctx, 'CLOSE')
        assert closing['status'] == 'WORKING'
