"""Exits reach the broker as before in the states where fix unit C39 newly refuses or reports.

Unit C39 changes what the strategy executor WRITES around a submission:

  * BUG-325 - a close taken over from the broker's record starts the cooldown
    (so a BUY inside it is newly held); a taken-over order gets its OPENING /
    CLOSING line. It does NOT mark its bar: the last section says why;
  * BUG-328 - an opening stopped between its proposal and its approval is
    logged and recorded as a decision.

(BUG-225 and BUG-168 add text to lines of a close that has already been
filed; their own files hold that the close is filed and sent as before.)

This file is the differential for the system's first rule (an exit is never
refusable). Five different exits - a plain close, a partial close, an exit
beside a working stop, the reduction half of a position-crossing order, a
strategy's close - are sent through the real stack (``MMR.propose`` /
``approve``, the proposal store, ``TraderServiceApi``, the coordinated
``Trader``, the ``AutoExecutor`` with its intent store; only the broker is a
fake) in each of those two states, and every SELL the broker receives, and
every cancel of a SELL, is compared with what the tree BEFORE the unit sent.

The expected rows below were recorded on that tree (the unit's base) by
running this very file there; it passes on both.
"""
from __future__ import annotations

import asyncio

import pandas as pd
import pytest

from test_approve_exit_orders import _ADOPTED, _manage_and_fill_the_close, _open_and_fill, _the_reply_is_lost
from test_auto_executor import (  # noqa: F401  (fixtures)
    TS, _freeze_clock, native_protection_owner, native_submit_owner)
from trader.objects import Action
from trader.trading.proposal import ExecutionSpec

GENERATION = 'generation-7'


def _sells(ctx) -> list:
    """Every SELL the broker received and every cancel of a SELL, in order:
    (what, order type, quantity, owner class)."""
    by_id = {}
    rows = []
    for kind, contract, order in ctx.sent:
        owner = str(order.orderRef or '').split('|')[0]
        if kind == 'PLACE':
            by_id[order.orderId] = order
            if order.action == 'SELL':
                rows.append(('PLACE', order.orderType, float(order.totalQuantity), owner))
        elif order.action == 'SELL':
            rows.append(('CANCEL', order.orderType, float(order.totalQuantity), owner))
    return rows


def _record(ctx) -> None:
    ctx.sent = []
    place = ctx.server.client.subscribe_place_order.side_effect
    cancel = ctx.server.client.ib.cancelOrder.side_effect

    async def recording_place(contract, order):
        result = await place(contract, order)
        ctx.sent.append(('PLACE', contract, order))
        return result

    def recording_cancel(order, *args, **kwargs):
        ctx.sent.append(('CANCEL', None, order))
        return cancel(order, *args, **kwargs)

    ctx.server.client.subscribe_place_order.side_effect = recording_place
    ctx.server.client.ib.cancelOrder.side_effect = recording_cancel


def _answers(replies):
    replies = iter(replies)
    return lambda strategy, generation: next(replies)


# -- the two states, for an operator's exit (the strategy holds nothing) ----

def _a_close_was_taken_over(ctx, monkeypatch) -> None:
    """BUG-325: the strategy's close was taken over from the broker's record
    (cooldown clock written); the strategy is flat."""
    _open_and_fill(ctx)
    _the_reply_is_lost(ctx, monkeypatch)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    _manage_and_fill_the_close(ctx)
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100


def _an_opening_was_stopped_before_approval(ctx, monkeypatch) -> None:
    """BUG-328: authority is withdrawn while the proposal is being created
    (refused on both trees; newly logged and recorded)."""
    ctx.manager.authority_check = _answers([True, False])
    ctx.manager._process_signal(ctx.work(deployment_generation=GENERATION))
    opening, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='OPEN')
    assert opening['status'] == 'REJECTED'


# -- the same two states around a holding of the strategy -------------------

def _an_opening_was_taken_over_and_filled(ctx, monkeypatch) -> pd.Timestamp:
    _the_reply_is_lost(ctx, monkeypatch)
    ctx.manager._process_signal(ctx.work())
    ctx.manager.manage_positions()
    entry, = [trade for trade in ctx.server.placed if trade.order.action == 'BUY']
    ctx.fill(entry)
    ctx.manager.manage_positions()
    return TS                                   # the SELL comes on the bar of the taken-over opening


def _an_add_was_stopped_before_approval(ctx, monkeypatch) -> pd.Timestamp:
    _open_and_fill(ctx)
    ctx.manager.authority_check = _answers([True, False])
    ctx.manager._process_signal(ctx.work(pyramid_max_adds=1, bar_ts=TS + pd.Timedelta(minutes=1),
                                         deployment_generation=GENERATION))
    return TS + pd.Timedelta(minutes=2)


STATES = {
    'a close was taken over (BUG-325)': (_a_close_was_taken_over, _an_opening_was_taken_over_and_filled),
    'an opening was stopped before approval (BUG-328)': (
        _an_opening_was_stopped_before_approval, _an_add_was_stopped_before_approval),
}


# -- the exits -----------------------------------------------------------------

def _operator_sells(ctx, quantity) -> None:
    proposal_id, _, _ = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action='SELL', quantity=quantity,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
        metadata={'con_id': ctx.contract.conId})
    ctx.sdk.approve(proposal_id)


def _beside_a_working_stop(ctx) -> None:
    stop = asyncio.run(ctx.server.place_standalone_order(ctx.contract, 'SELL', 100, 'STP', aux_price=8, order_ref=''))
    assert stop.is_success(), stop.error
    _operator_sells(ctx, 100)


OPERATOR_EXITS = {
    'a plain close': (lambda ctx: _operator_sells(ctx, 100), [('PLACE', 'MKT', 100.0, 'proposal')]),
    'a partial close': (lambda ctx: _operator_sells(ctx, 30), [('PLACE', 'MKT', 30.0, 'proposal')]),
    'an exit beside a working stop': (_beside_a_working_stop, None),
    'the reduction half of a position-crossing order': (lambda ctx: _operator_sells(ctx, 150), None),
}

# Recorded on the unit's base (see the module docstring), the same in both states.
OPERATOR_EXITS['an exit beside a working stop'] = (_beside_a_working_stop, [
    ('PLACE', 'STP', 100.0, ''), ('CANCEL', 'STP', 100.0, ''), ('PLACE', 'MKT', 100.0, 'proposal')])
OPERATOR_EXITS['the reduction half of a position-crossing order'] = (
    lambda ctx: _operator_sells(ctx, 150), [('PLACE', 'MKT', 100.0, 'proposal'), ('PLACE', 'MKT', 50.0, 'proposal')])


@pytest.mark.parametrize('exit_', list(OPERATOR_EXITS))
@pytest.mark.parametrize('state', list(STATES))
def test_an_operators_exit_reaches_the_broker_as_on_the_tree_before_the_unit(
        native_submit_owner, monkeypatch, state, exit_):  # noqa: F811
    ctx = native_submit_owner
    STATES[state][0](ctx, monkeypatch)
    send, expected = OPERATOR_EXITS[exit_]
    _record(ctx)

    send(ctx)

    assert _sells(ctx) == expected


@pytest.mark.parametrize('state', list(STATES))
def test_a_strategys_close_reaches_the_broker_as_on_the_tree_before_the_unit(
        native_protection_owner, monkeypatch, state):  # noqa: F811
    """With the executor's protective stop on (8%) and the broker's cancel
    path wired (the protection fixture): the holding's stop is placed, the
    close cancels it and sells the holding."""
    ctx = native_protection_owner
    _record(ctx)
    bar = STATES[state][1](ctx, monkeypatch)
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar))
    _manage_and_fill_the_close(ctx)

    assert _sells(ctx) == [('PLACE', 'STP', 4.0, ctx.owner), ('CANCEL', 'STP', 4.0, ctx.owner),
                           ('PLACE', 'MKT', 4.0, ctx.owner)]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None


# -- a close taken over, ended by the broker, and a second SELL on its bar ---
#
# Found by the review of this unit and measured on both trees. The first build
# of BUG-325 also wrote the 'close' row of the per-bar log at the take-over.
# That row makes ``executed_for_bar()`` true, and the per-bar rule skips EVERY
# later signal of the bar, a SELL included. The state: the close's reply is
# lost (or its result cannot be recorded), the order is taken over, the broker
# then ends it Cancelled - unfilled, or after a partial fill - with the holding
# still open (and, where the executor protects, its stop already cancelled),
# and a second SELL signal arrives on the same bar. The unit's base sends the
# replacement SELL AT THAT SIGNAL. With the row the signal was skipped
# ('already executed for bar') and the SELL waited for the next management
# pass - and, while the close's retry backoff was running (up to 60 s), for
# the end of the backoff: three passes sent nothing, the holding stayed open.
#
# The take-over therefore writes the cooldown clock and the CLOSING line and
# no bar row; the cooldown is read for a BUY only. What reaches the broker
# below was recorded on the unit's base by running this file there.

BAR = TS + pd.Timedelta(minutes=1)

ENDED = {'unfilled': 0, 'after a partial fill': 1}

BACKOFF = pytest.mark.parametrize('backoff', [False, True], ids=['no backoff', 'the backoff of the close is running'])


def _market_sells(ctx) -> list:
    return [trade for trade in ctx.server.placed
            if trade.order.action == 'SELL' and trade.order.orderType == 'MKT']


def _the_backoff_of_the_close_is_running(ctx) -> None:
    """As after clean refusals of earlier closes, at its longest (60 s)."""
    for _refusal in range(len(ctx.manager.RETRY_BACKOFF_S)):
        ctx.manager._retry_failed('close', ctx.owner, ctx.contract.conId)
    assert ctx.manager._retry_blocked('close', ctx.owner, ctx.contract.conId)


def _a_close_is_taken_over_and_the_broker_ends_it(ctx, monkeypatch, how, *, filled, backoff) -> None:
    if backoff:
        _the_backoff_of_the_close_is_running(ctx)
    _ADOPTED[how](ctx, monkeypatch)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=BAR))
    close, = _market_sells(ctx)
    closing, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
    assert (closing['payload'].get('order_ids') == [close.order.orderId]
            and not closing['payload'].get('receipt_observed_at')), (
        'the close was not taken over from the broker: the scenario is not the one this section is about')
    ctx.fill(close, filled, status='Cancelled')
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is not None


@BACKOFF
@pytest.mark.parametrize('ended', list(ENDED))
@pytest.mark.parametrize('how', list(_ADOPTED))
def test_a_second_sell_on_the_bar_of_a_taken_over_close_the_broker_cancelled_sells_at_the_signal(
        native_submit_owner, monkeypatch, how, ended, backoff):  # noqa: F811
    ctx = native_submit_owner
    _open_and_fill(ctx)
    _record(ctx)
    _a_close_is_taken_over_and_the_broker_ends_it(ctx, monkeypatch, how, filled=ENDED[ended], backoff=backoff)
    left = 4.0 - ENDED[ended]
    assert _sells(ctx) == [('PLACE', 'MKT', 4.0, ctx.owner)]

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=BAR))

    assert _sells(ctx) == [('PLACE', 'MKT', 4.0, ctx.owner), ('PLACE', 'MKT', left, ctx.owner)], (
        'the replacement SELL did not go out at the signal, as it does on the tree before the unit')
    _manage_and_fill_the_close(ctx)
    assert _sells(ctx) == [('PLACE', 'MKT', 4.0, ctx.owner), ('PLACE', 'MKT', left, ctx.owner)]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100


@BACKOFF
@pytest.mark.parametrize('how', list(_ADOPTED))
def test_the_same_with_the_holdings_stop_already_cancelled_for_the_close(
        native_protection_owner, monkeypatch, how, backoff):  # noqa: F811
    """With the executor's protective stop on: the close cancelled it before
    it sold, so between the broker's cancel of the taken-over close and the
    replacement the holding has neither stop nor exit. The replacement goes
    out at the signal, as on the tree before the unit, and nothing else is
    placed or cancelled in between."""
    ctx = native_protection_owner
    _record(ctx)
    _open_and_fill(ctx)
    ctx.manager.manage_positions()
    _a_close_is_taken_over_and_the_broker_ends_it(ctx, monkeypatch, how, filled=0, backoff=backoff)
    before = [('PLACE', 'STP', 4.0, ctx.owner), ('CANCEL', 'STP', 4.0, ctx.owner), ('PLACE', 'MKT', 4.0, ctx.owner)]
    assert _sells(ctx) == before

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=BAR))

    assert _sells(ctx) == before + [('PLACE', 'MKT', 4.0, ctx.owner)], (
        'the replacement SELL did not go out at the signal, as it does on the tree before the unit')
    _manage_and_fill_the_close(ctx)
    assert _sells(ctx) == before + [('PLACE', 'MKT', 4.0, ctx.owner)]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100
