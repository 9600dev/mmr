"""An exit reaches the broker as it always did, in the states where fix unit C15 refuses or reports.

Unit C15 (BUG-348, BUG-349, BUG-281) changed what the direct order path does with an order
that may NOT be sent: the executioner refuses an order that is no exit at its own look when
the caller's authority to open is withheld, the trader says its own such refusal in the log,
and a refusal whose audit row cannot be written is answered with its own reason. None of it
is meant to touch an order that reduces a position.

This file sends exits through the real stack - the RPC handler, the Trader on the journal
branch production takes, the splitter, the executioner, the risk gate, the lifecycle tracker;
a broker that acknowledges every order and fills none - in the state where ALL of those
refusals are live at once:

* proposals are required, so the handler withholds the authority to open from every direct
  order (the state of the trader's refusal and its log line);
* the risk gate refuses every opening (no open order is allowed), so whatever is not an exit
  is refused by a gate;
* the trading database cannot take a refusal's audit row (another process holds it), the
  state BUG-281 is about.

and beside each a control: the same request against the same book with none of that - no
requirement, an open gate, a healthy store. The broker must receive the same order, field for
field, stamped an exit; the same working orders must have been cancelled; the caller must be
told it was placed.

It names nothing the unit added, so the same file runs on the tree before the unit: what it
states there is what it states here.
"""
import duckdb
import pytest

from review.test_review_order_contract import _stock
from test_direct_gate_opening_authority import _at_the_broker, _direct, servers  # noqa: F401  (a fixture)
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi


def _refusing(server):
    """Every refusal of the unit is live: the requirement is on (set by the fixture), no opening
    passes the risk gate, and a refusal's audit row cannot be written."""
    server.risk_gate.limits.max_open_orders = 0
    append = server.event_store.append

    def held(event):
        if event.event_type == EventType.RISK_GATE_REJECTED:
            raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held')
        append(event)

    server.event_store.append = held
    return server


async def _a_working_stop(server, quantity, owner):
    """A protective stop over ``quantity`` shares of the long, placed under ``owner``."""
    placed = await server.place_standalone_order(
        _stock(), 'SELL', quantity, 'STP', aux_price=8.0, order_ref=owner, client_intent_id=f'{owner}-stop')
    assert placed.is_success(), placed.error


def _cancelled(server):
    return [(trade.order.orderType, float(trade.order.totalQuantity)) for trade in server.placed
            if trade.orderStatus.status == 'Cancelled']


async def _direct_exit(server, action, quantity, limit=None):
    return await _direct(server, action, quantity, None, limit)


async def _strategy_close(server, action, quantity, limit=None):
    """A strategy's close as its executor sends it: the expressive RPC, under the strategy's
    name, with no proposal (an exit needs none)."""
    return await TraderServiceApi(server).place_expressive_order(
        _stock(), action, quantity, {'order_type': 'MARKET'}, algo_name='orb_audit',
        client_intent_id='orb_audit:close:1')


# name -> (position, a working stop of the operator's own over that many shares or None,
#          how it is sent, action, quantity, limit, the order(s) the broker must be handed)
EXITS = {
    'a plain close': (100.0, None, _direct_exit, 'SELL', 100.0, None, [('SELL', 100.0, 'MKT')]),
    'a partial close': (100.0, None, _direct_exit, 'SELL', 40.0, None, [('SELL', 40.0, 'MKT')]),
    'a cover': (-50.0, None, _direct_exit, 'BUY', 50.0, None, [('BUY', 50.0, 'MKT')]),
    'a limit exit': (100.0, None, _direct_exit, 'SELL', 100.0, 12.0, [('SELL', 100.0, 'LMT')]),
    'a close beside the operator\'s own working stop': (
        100.0, 100.0, _direct_exit, 'SELL', 100.0, None, [('SELL', 100.0, 'STP'), ('SELL', 100.0, 'MKT')]),
    'a partial close beside the operator\'s own working stop': (
        100.0, 100.0, _direct_exit, 'SELL', 40.0, None, [('SELL', 100.0, 'STP'), ('SELL', 40.0, 'MKT')]),
    'the reduction half of a position-crossing order': (
        100.0, None, _direct_exit, 'SELL', 150.0, None, [('SELL', 100.0, 'MKT')]),
    'a strategy\'s close': (100.0, None, _strategy_close, 'SELL', 100.0, None, [('SELL', 100.0, 'MKT')]),
}


async def _sent(servers, state, *, refusing):
    held, stop, send, action, quantity, limit, _expected = EXITS[state]
    server = servers(held, required=refusing)
    if stop:
        await _a_working_stop(server, stop, 'global')
    if refusing:
        _refusing(server)
    reply = await send(server, action, quantity, limit)
    return server, reply


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(EXITS))
async def test_an_exit_is_the_same_order_in_the_refusing_states_as_in_none_of_them(servers, state):
    held, stop, send, action, quantity, limit, expected = EXITS[state]
    refusing, reply = await _sent(servers, state, refusing=True)
    plain, control = await _sent(servers, state, refusing=False)

    at_the_broker = _at_the_broker(refusing)
    exits = [order for order in at_the_broker if order['orderType'] != 'STP']
    assert exits and all(order['exit'] is True for order in exits), at_the_broker
    assert [(order['action'], order['quantity'], order['orderType']) for order in at_the_broker] == expected
    # A stop that would over-reduce beside the new exit is cancelled to make room for it.
    assert _cancelled(refusing) == ([('STP', stop)] if stop else [])
    crossing = quantity > abs(held)
    if crossing:
        # The opening half is the control's to place (it may open) and nobody's here; the
        # reduction - the first order - is the same order.
        assert at_the_broker == _at_the_broker(plain)[:len(at_the_broker)]
        assert [(order['quantity'], order['exit']) for order in _at_the_broker(plain)[len(at_the_broker):]] == [
            (quantity - abs(held), False)]
        assert reply.execution_outcome['reduction']['status'] == 'SUBMITTED'
        assert reply.execution_outcome['opening']['status'] == 'REJECTED'
    else:
        assert at_the_broker == _at_the_broker(plain), 'the refusing states changed an exit'
        assert reply.is_success() and not reply.error, reply.error
        assert control.is_success() and not control.error, control.error
    assert _cancelled(refusing) == _cancelled(plain)
    assert refusing.client.ib.cancelOrder.call_count == plain.client.ib.cancelOrder.call_count


@pytest.mark.asyncio
async def test_a_reduction_stands_when_a_gate_refuses_the_opening_half_and_cannot_record_it(servers):
    """The other way an opening half is refused: the request MAY open (no requirement), the
    risk gate refuses the half that would, and that refusal's audit row cannot be written.
    The reduction - sent first - is the order it is in a book with none of that, and it
    stands; the caller is told both halves."""
    refusing, plain = _refusing(servers(100.0, required=False)), servers(100.0, required=False)

    reply = await _direct(refusing, 'SELL', 150.0)
    await _direct(plain, 'SELL', 150.0)

    at_the_broker = _at_the_broker(refusing)
    assert [(order['action'], order['quantity'], order['orderType'], order['exit']) for order in at_the_broker] == [
        ('SELL', 100.0, 'MKT', True)]
    assert at_the_broker == _at_the_broker(plain)[:1]
    assert [(order['quantity'], order['exit']) for order in _at_the_broker(plain)[1:]] == [(50.0, False)]
    assert reply.execution_outcome['reduction'] == dict(
        status='SUBMITTED', quantity=100.0, order_ids=[refusing.placed[0].order.orderId])
    assert (reply.execution_outcome['opening']['status'], reply.execution_outcome['opening']['quantity']) == (
        'REJECTED', 50.0)
    assert refusing.client.ib.cancelOrder.call_count == 0


@pytest.mark.asyncio
async def test_the_refusing_states_do_refuse_what_is_not_an_exit(servers):
    """Why "the same order" above means something: in the refusing states an order that only
    opens is not sent - by the requirement, and without it by the gate - while the control
    book places it."""
    for required in (True, False):
        refusing = _refusing(servers(0.0, required=required))
        refused = await _direct(refusing, 'BUY', 50.0)
        assert not refused.is_success() and refusing.placed == []
    plain = servers(0.0, required=False)
    assert (await _direct(plain, 'BUY', 50.0)).is_success()
    assert [(order['action'], order['quantity'], order['exit']) for order in _at_the_broker(plain)] == [
        ('BUY', 50.0, False)]
