"""What the AutoExecutor does after one of its orders met a closed socket.

The owner's decision 17b: a send ib_async refuses on a closed socket proves
that nothing left the process. The trader then releases the order's
reservation and says "not sent" (tests/test_send_refused_by_a_closed_socket.py
holds that through real ib_async). This file is the other half: what the
strategy's executor then DOES with that answer - which is where a holding was
left stranded before.

Until 2026-12 such an order was answered UNKNOWN:

* a CLOSE, sent after its stop had been cancelled, was filed UNKNOWN for good:
  the shares had neither an exit nor a stop until an operator settled the
  reservation and resolved the intent;
* a protective STOP was filed UNKNOWN with no order id, which blocked the
  stop's own repair and every close of the holding.

Now each is REJECTED - nothing was sent - and takes the path every refused
close and every refused stop already takes: the close is attempted again on
the next pass and then with backoff, with the stop put back while it waits;
the stop is placed on the next pass.

Everything is real except the broker: ``MMR.propose`` / ``approve``, the
proposal store, ``TraderServiceApi``, the ``Trader`` with its chokepoint and
intent journal, and the ``AutoExecutor`` with its intent store - the fixtures
of tests/test_auto_executor.py and the helpers of
tests/test_approve_exit_orders.py. The broker stands where the adapter does
(``client.subscribe_place_order``) and, for the order under test, raises what
the adapter raises for a send ib_async refused on a closed socket:
``ib_compat.OrderNotSent``. The controls raise a plain ``ConnectionError`` in
the same words, from the same place - a receipt that was lost - and end as
they always did.
"""
from __future__ import annotations

import pandas as pd

from test_approve_exit_orders import (
    EXECUTOR, PROTECTED, PROTECTED_AND_THE_STOP_CANCELLED, _a_protected_holding, _a_sell_signal, _decided, _holding,
    _in_that_order, _intents, _manage_and_fill_the_close, _passes, _rows, _seen,
    _the_wait_after_a_second_refusal_outlasts_the_test, _the_wait_has_run_out, _trace, cancelled, placed,
    record_the_wire,
)
from test_auto_executor import TS, _freeze_clock, native_protection_owner, native_submit_owner  # noqa: F401
from trader.common.ib_compat import OrderNotSent
from trader.trading.executioner import ORDER_NOT_SENT

NOT_ACKNOWLEDGED = 'UNKNOWN: intent auto-*: UNKNOWN: broker submission did not return a receipt: Not connected'
FLAT = dict(holding=None, lots=None, tracked_stop=None, working_stops=[], inventory=100.0)


def _a_market_sell(order) -> bool:
    return order.action == 'SELL' and order.orderType == 'MKT'


def _a_stop(order) -> bool:
    return order.orderType == 'STP'


def _the_socket_is_closed_for(ctx, monkeypatch, which, *, times=1, proof=True) -> list:
    """The next ``times`` orders that ``which`` picks meet a closed socket
    where they are handed to ib_async. ``proof``: the adapter raises
    ``OrderNotSent`` (ib_async refused the send: nothing left the process);
    otherwise a plain ``ConnectionError`` in the same words (the control: no
    receipt came back, and nothing says what was sent). Every other order is
    placed as it is. Returns the list the cut orders are recorded in."""
    place = ctx.server.client.subscribe_place_order.side_effect
    cut = []

    async def the_socket_is_closed(contract, order):
        if which(order) and len(cut) < times:
            cut.append([order.orderId, order.action, order.orderType, float(order.totalQuantity)])
            raise (OrderNotSent if proof else ConnectionError)('Not connected')
        return await place(contract, order)

    monkeypatch.setattr(ctx.server.client.subscribe_place_order, 'side_effect', the_socket_is_closed)
    return cut


# --------------------------------------------------------------------------
# The exit that was cut
# --------------------------------------------------------------------------

def test_a_close_whose_send_met_a_closed_socket_is_attempted_again_on_the_next_pass_and_sold(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """40 shares and the strategy's stop. A SELL signal: the stop is
    cancelled, the close's SELL meets the closed socket. The trader says not
    sent, the executor files the attempt REJECTED and its proposal is FAILED.
    One pass later the close is attempted again, with a new proposal, and goes
    out - order 4: order 3 was the one that was never sent. Filled, and the
    holding is flat."""
    ctx = native_protection_owner
    wire = _a_protected_holding(ctx)
    cut = _the_socket_is_closed_for(ctx, monkeypatch, _a_market_sell)

    _a_sell_signal(ctx)
    on_the_signal = _seen(ctx, wire)
    filed, rows = _decided(ctx)[-1], _rows(ctx)
    _passes(ctx, 1)
    one_pass_later = _seen(ctx, wire)
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, on_the_signal=on_the_signal, one_pass_later=one_pass_later, cut=cut,
           decisions=_decided(ctx), rows=_rows(ctx), intents=_intents(ctx), **_holding(ctx))
    assert cut == [[3, 'SELL', 'MKT', 40.0]]
    assert on_the_signal == dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED,
        intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]],
                               ['CLOSE', 'REJECTED', 2, None]),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)
    assert filed == ('SELL', 'close_failed', ORDER_NOT_SENT)
    assert rows == [[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'FAILED', []]]
    the_close = placed(4, 'SELL', 'MKT', 40, owner=EXECUTOR)
    assert one_pass_later['wire'] == PROTECTED_AND_THE_STOP_CANCELLED + [the_close]
    assert ['CLOSE', 'WORKING', 3, [4]] in one_pass_later['intents']
    assert _seen(ctx, wire) == dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED + [the_close],
        intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]],
                               ['CLOSE', 'REJECTED', 2, None], ['CLOSE', 'FILLED', 3, [4]]),
        **FLAT)
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'FAILED', []], [3, 'SELL', 'EXECUTED', [4]]]


def test_between_two_attempts_that_met_a_closed_socket_the_stop_is_put_back(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """The link stays down for the second attempt too. A close refused twice
    waits before its third attempt, and while it waits the holding has its
    stop again (order 5; 3 and 4 were the two SELLs that were never sent).
    When the wait is over the stop is cancelled once more and the close goes
    out. The same as for a close the trader refused in so many words."""
    ctx = native_protection_owner
    wire = _a_protected_holding(ctx)
    _the_wait_after_a_second_refusal_outlasts_the_test(ctx, monkeypatch)
    cut = _the_socket_is_closed_for(ctx, monkeypatch, _a_market_sell, times=2)

    _a_sell_signal(ctx)
    _passes(ctx, 4)
    waiting = _seen(ctx, wire)
    _the_wait_has_run_out(ctx)
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, waiting=waiting, cut=cut, decisions=_decided(ctx), rows=_rows(ctx),
           intents=_intents(ctx), **_holding(ctx))
    assert cut == [[3, 'SELL', 'MKT', 40.0], [4, 'SELL', 'MKT', 40.0]]
    the_stop_again = placed(5, 'SELL', 'STP', 40, stop=9.2, tif='GTC', owner=EXECUTOR)
    assert waiting == dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED + [the_stop_again],
        intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]],
                               ['CLOSE', 'REJECTED', 2, None], ['CLOSE', 'REJECTED', 3, None],
                               ['PROTECTIVE', 'WORKING', None, [5]]),
        holding=40.0, lots=1, tracked_stop=5, working_stops=[[5, 40.0]], inventory=140.0)
    assert _seen(ctx, wire) == dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED + [the_stop_again, cancelled(5),
                                                 placed(6, 'SELL', 'MKT', 40, owner=EXECUTOR)],
        intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]],
                               ['CLOSE', 'REJECTED', 2, None], ['CLOSE', 'REJECTED', 3, None],
                               ['PROTECTIVE', 'CANCELLED', None, [5]], ['CLOSE', 'FILLED', 4, [6]]),
        **FLAT)
    assert [decision for _action, decision, _reason in _decided(ctx)] == [
        'open', 'close_failed', 'close_failed', 'close']


def test_the_control_a_close_whose_receipt_was_lost_is_unknown_and_nothing_is_retried(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """UNCHANGED. The same words from the same place, without the proof: the
    receipt did not come back and nobody can say what was sent. The close is
    UNKNOWN on that pass and on every later one - 40 shares with neither an
    exit nor a stop - until an operator settles the reservation and resolves
    the intent."""
    ctx = native_protection_owner
    wire = _a_protected_holding(ctx)
    cut = _the_socket_is_closed_for(ctx, monkeypatch, _a_market_sell, proof=False)

    _a_sell_signal(ctx)
    on_the_signal = _seen(ctx, wire)
    _passes(ctx, 4)
    _the_wait_has_run_out(ctx)
    _passes(ctx, 4)

    _trace(record_property, wire, on_the_signal=on_the_signal, cut=cut, decisions=_decided(ctx), rows=_rows(ctx),
           intents=_intents(ctx), **_holding(ctx))
    stranded = dict(
        wire=PROTECTED_AND_THE_STOP_CANCELLED,
        intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'CANCELLED', None, [2]],
                               ['CLOSE', 'UNKNOWN', 2, None]),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)
    assert cut == [[3, 'SELL', 'MKT', 40.0]]
    assert on_the_signal == stranded
    assert _seen(ctx, wire) == stranded, 'eight more passes changed something'
    assert _decided(ctx)[-1] == ('SELL', 'close_failed', NOT_ACKNOWLEDGED)
    assert _rows(ctx) == [[1, 'BUY', 'EXECUTED', [1]], [2, 'SELL', 'APPROVED', []]]


# --------------------------------------------------------------------------
# The protective stop that was cut
# --------------------------------------------------------------------------

def _forty_shares_and_no_stop_yet(ctx) -> list:
    """40 shares bought and filled; the first management pass is about to
    place the stop. Returns the wire."""
    wire = record_the_wire(ctx.server)
    ctx.manager._process_signal(ctx.work(quantity=40))
    entry, = ctx.server.placed
    ctx.fill(entry)
    return wire


def test_a_stop_whose_send_met_a_closed_socket_is_placed_on_the_next_pass_and_the_holding_can_be_closed(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """The stop's send meets the closed socket: REJECTED, with no order. On
    the next pass the stop is placed (order 3; 2 was never sent), and a SELL
    signal later cancels it and sells - the holding is not held up behind an
    intent that only an operator could resolve."""
    ctx = native_protection_owner
    wire = _forty_shares_and_no_stop_yet(ctx)
    cut = _the_socket_is_closed_for(ctx, monkeypatch, _a_stop)

    ctx.manager.manage_positions()
    after_the_cut = _seen(ctx, wire)
    _passes(ctx, 1)
    one_pass_later = _seen(ctx, wire)
    _a_sell_signal(ctx)
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, after_the_cut=after_the_cut, one_pass_later=one_pass_later, cut=cut,
           decisions=_decided(ctx), rows=_rows(ctx), intents=_intents(ctx), **_holding(ctx))
    assert cut == [[2, 'SELL', 'STP', 40.0]]
    assert after_the_cut == dict(
        wire=PROTECTED[:1],
        intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'REJECTED', None, None]),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)
    the_stop = placed(3, 'SELL', 'STP', 40, stop=9.2, tif='GTC', owner=EXECUTOR)
    assert one_pass_later == dict(
        wire=PROTECTED[:1] + [the_stop],
        intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'REJECTED', None, None],
                               ['PROTECTIVE', 'WORKING', None, [3]]),
        holding=40.0, lots=1, tracked_stop=3, working_stops=[[3, 40.0]], inventory=140.0)
    assert _seen(ctx, wire) == dict(
        wire=PROTECTED[:1] + [the_stop, cancelled(3), placed(4, 'SELL', 'MKT', 40, owner=EXECUTOR)],
        intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'REJECTED', None, None],
                               ['PROTECTIVE', 'CANCELLED', None, [3]], ['CLOSE', 'FILLED', 2, [4]]),
        **FLAT)


def test_the_control_a_stop_whose_receipt_was_lost_is_unknown_and_holds_up_the_close(
        native_protection_owner, monkeypatch, record_property):  # noqa: F811
    """UNCHANGED. No receipt and no proof: the stop is UNKNOWN with no order
    id. It is not placed again, and a close asked for afterwards waits behind
    it - until an operator resolves that intent."""
    ctx = native_protection_owner
    wire = _forty_shares_and_no_stop_yet(ctx)
    cut = _the_socket_is_closed_for(ctx, monkeypatch, _a_stop, proof=False)

    ctx.manager.manage_positions()
    _passes(ctx, 2)
    _the_wait_has_run_out(ctx)
    _passes(ctx, 2)
    _a_sell_signal(ctx)
    _manage_and_fill_the_close(ctx)

    _trace(record_property, wire, cut=cut, decisions=_decided(ctx), rows=_rows(ctx), intents=_intents(ctx), **_holding(ctx))
    assert cut == [[2, 'SELL', 'STP', 40.0]]
    assert _seen(ctx, wire) == dict(
        wire=PROTECTED[:1],
        intents=_in_that_order(['OPEN', 'FILLED', 1, [1]], ['PROTECTIVE', 'UNKNOWN', None, None],
                               ['CLOSE', 'WAITING', None, None]),
        holding=40.0, lots=1, tracked_stop=None, working_stops=[], inventory=140.0)


# --------------------------------------------------------------------------
# The opening that was cut
# --------------------------------------------------------------------------

def test_an_opening_whose_send_met_a_closed_socket_frees_its_key_and_the_next_signal_opens(
        native_submit_owner, monkeypatch, record_property):  # noqa: F811
    """The same fact for the other side. The BUY is REJECTED - the key is
    free and holds no cooldown - and the next BUY signal opens, where the old
    UNKNOWN reserved the instrument until somebody resolved the intent."""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    cut = _the_socket_is_closed_for(ctx, monkeypatch, lambda order: order.action == 'BUY')

    ctx.manager._process_signal(ctx.work())
    after_the_cut = dict(wire=list(wire), decisions=_decided(ctx), rows=_rows(ctx))
    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=1)))

    _trace(record_property, wire, after_the_cut=after_the_cut, cut=cut, decisions=_decided(ctx), rows=_rows(ctx))
    assert cut == [[1, 'BUY', 'MKT', 4.0]]
    assert after_the_cut == dict(wire=[], decisions=[('BUY', 'open_failed', ORDER_NOT_SENT)],
                                 rows=[[1, 'BUY', 'FAILED', []]])
    assert wire == [placed(2, 'BUY', 'MKT', 4, owner=EXECUTOR)]
    assert _rows(ctx) == [[1, 'BUY', 'FAILED', []], [2, 'BUY', 'EXECUTED', [2]]]
