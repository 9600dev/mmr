"""Refusing an opening over a number that is not usable never reaches an exit.

Two refusals were added to the OPENING branch of
``Trader._place_expressive_order`` in 2026-12, both before the margin preview:
a leg of the stated exit type whose price or trailing distance is IBKR's "no
value" number (1.797e308; BUG-246), and a quantity that is not a number (text;
BUG-416). The states those refusals live in are: a spec carrying that number
in a stop, a target or a trailing distance; a quantity that arrives as text.
This file sends EXITS through the real stack in exactly those states and
states what reaches the broker, order by order.

Every expectation here is a literal, and every one of them holds on the tree
BEFORE the two refusals as well: the file was run, unchanged, on the base of
the change (a scratch worktree) and on its tip. It is the differential of
exits for that change, kept as a test: an exit that either rule starts to
refuse, delay, shrink or strip fails here.

  * a plain close, a partial close, the cover of a short, a partial cover: ONE
    order, no legs, whatever the legs say;
  * a close beside the owner's working stop;
  * the reduction half of an order that crosses the position: it goes out
    first and stands, whatever becomes of the opening half;
  * a strategy's close, as its executor sends it, carrying such a spec;
  * a close whose quantity is text - alone, and together with such a spec;
  * a text-quantity close of a holding the server could NOT read (the read
    raises, or the row's size is not a number): the server takes the order for
    an opening, and for a currency pair - which has no size cap - it is placed.
    The holding being there, it reduces it: whole, in part, a cover, beside a
    working stop, larger than the holding, under a strategy's name;
  * a close on the direct path (``mmr close`` / ``sell --quantity``).

WHAT IS REAL: ``TraderServiceApi``, ``Trader`` (both order paths, the durable
intent journal), ``TradeExecutioner`` (the chokepoint, reduction
coordination), ``RiskGate`` on a real ``EventStore``, the lifecycle tracker.
WHAT IS FAKE: the far side of the IB adapter (``tests/staged_broker.py``).
"""
import sys

import pytest
from ib_async import Forex, Position

from staged_broker import ACCOUNT, audit, staged_stack

OWNER = 'orb_audit'
NO_VALUE = sys.float_info.max            # ib_async's UNSET_DOUBLE: 1.7976931348623157e308

# Specs an OPENING entry is refused for since BUG-246: the one field named is the "no value"
# number, everything else about the entry is sound. Keyed by the side of the ENTRY.
_SPECS = {
    'SELL': {
        'limit-stop': {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'STOP_LOSS',
                       'stop_loss_price': NO_VALUE},
        'market-stop': {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': NO_VALUE},
        'bracket-stop': {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'BRACKET',
                         'take_profit_price': 9.0, 'stop_loss_price': NO_VALUE},
        'trailing-amount': {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'TRAILING_STOP',
                            'trailing_stop_amount': NO_VALUE},
        'trailing-percent': {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'TRAILING_STOP',
                             'trailing_stop_percent': NO_VALUE},
    },
    'BUY': {
        'bracket-target': {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
                           'take_profit_price': NO_VALUE, 'stop_loss_price': 9.0},
        'market-stop': {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': NO_VALUE},
        'market-bracket-both': {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': NO_VALUE,
                                'stop_loss_price': NO_VALUE},
        'trailing-amount': {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP',
                            'trailing_stop_amount': NO_VALUE},
    },
}
_EVERY_SPEC = [(side, name) for side in _SPECS for name in _SPECS[side]]
_SPEC_IDS = [f'{side.lower()}-{name}' for side, name in _EVERY_SPEC]


def _orders(broker):
    """Every order that crossed the adapter: (type, side, quantity, stop, limit, is it a child, transmit)."""
    return [(s.order_type, s.action, s.quantity, s.aux_price, s.limit_price, s.parent_id != 0, s.transmit)
            for s in broker.sent]


def _one(spec, side, quantity):
    """The whole of an exit: ONE order of that size - the entry itself - no parent, sent to the exchange."""
    if spec['order_type'] == 'MARKET':
        return [('MKT', side, float(quantity), None, None, False, True)]
    return [('LMT', side, float(quantity), None, spec['limit_price'], False, True)]


async def _expressive(stack, side, quantity, spec, intent='exit', owner=OWNER):
    return await stack.api.place_expressive_order(
        audit(), side, quantity, dict(spec), algo_name=owner, client_intent_id=intent)


# =========================================================================== the leg that is no number

@pytest.mark.asyncio
@pytest.mark.parametrize('side, name', _EVERY_SPEC, ids=_SPEC_IDS)
@pytest.mark.parametrize('quantity', [100, 40, 0.5], ids=['all-of-it', 'part-of-it', 'half-a-share'])
async def test_a_close_goes_out_as_one_order_whatever_number_its_legs_carry(tmp_path, side, name, quantity):
    """100 held on the other side (a long for a SELL, a short for a BUY)."""
    spec = _SPECS[side][name]
    stack = staged_stack(tmp_path, held=100 if side == 'SELL' else -100, gate=True)
    broker = stack.broker
    try:
        result = await _expressive(stack, side, quantity, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == _one(spec, side, quantity)
        assert [s.order_id for s in broker.working()] == [broker.sent[0].order_id] and broker.cancels == []
        assert stack.journal('exit')['status'] == 'SUBMITTED'
        assert stack.trader.check_order_margin.await_count == 0           # an exit is not previewed for margin
        assert stack.trader.client.get_snapshot.await_count == 0          # ... and asks for no quote
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(_SPECS['SELL']))
async def test_a_close_beside_the_owners_working_stop(tmp_path, name):
    """100 held under the owner's own stop at 8.00. The close replaces the stop and goes out
    whole: the cancel, then ONE order - with the "no value" number in its spec."""
    spec = _SPECS['SELL'][name]
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.0, order_ref=OWNER)
        assert stop.is_success(), stop.error
        (protective,) = broker.sent
        result = await _expressive(stack, 'SELL', 100, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == [('STP', 'SELL', 100.0, 8.0, None, False, True)] + _one(spec, 'SELL', 100)
        assert broker.cancels == [protective.order_id]
        assert [s.order_id for s in broker.working()] == [broker.sent[1].order_id]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side, name', _EVERY_SPEC, ids=_SPEC_IDS)
async def test_the_reduction_of_an_order_that_crosses_the_position_goes_out_first_and_stands(tmp_path, side, name):
    """137 against 100 held: the 100 are an exit. They are the FIRST order sent, one order
    with no legs, and they are working when the call returns - whatever is decided about the
    37 that would open the other way (their leg is the "no value" number)."""
    spec = _SPECS[side][name]
    stack = staged_stack(tmp_path, held=100 if side == 'SELL' else -100, gate=True)
    broker = stack.broker
    try:
        await _expressive(stack, side, 137, spec, intent='crossing')
        assert _orders(broker)[:1] == _one(spec, side, 100)
        reduction = broker.sent[0]
        assert reduction.order_id in [s.order_id for s in broker.working()]
        assert reduction.order_id not in broker.cancels
        assert reduction.order_id in [order['orderId'] for order in stack.journal('crossing')['orders']]
        # nothing but the entry's own side ever leaves without a parent
        assert all(s.action == side for s in broker.sent if s.parent_id == 0)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(_SPECS['SELL']))
async def test_a_strategys_close(tmp_path, name):
    """The executor's sequence for a holding it protects: its stop is cancelled, then the
    close goes out under the strategy's name with the executor's intent id."""
    spec = _SPECS['SELL'][name]
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(
            audit(), 'SELL', 100, 'STP', aux_price=9.2, order_ref=OWNER, client_intent_id='orb_audit:stop:1')
        assert stop.is_success(), stop.error
        (protective,) = broker.sent
        stack.trader.client.ib.cancelOrder(broker.trades[protective.order_id].order)
        assert broker.cancels == [protective.order_id] and broker.working() == []
        result = await _expressive(stack, 'SELL', 100, spec, intent='orb_audit:close:1')
        assert result.is_success(), result.error
        assert _orders(broker)[1:] == _one(spec, 'SELL', 100)
        close = broker.sent[1]
        assert close.owner == OWNER and close.intent == 'orb_audit:close:1'
        assert [s.order_id for s in broker.working()] == [close.order_id]
        assert broker.cancels == [protective.order_id]                    # the close cancelled nothing more
        assert stack.journal('orb_audit:close:1')['status'] == 'SUBMITTED'
    finally:
        stack.close()


# =========================================================================== the quantity that is text

_PLAIN = {'market': {'order_type': 'MARKET'}, 'limit': {'order_type': 'LIMIT', 'limit_price': 10.0}}


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', list(_PLAIN))
@pytest.mark.parametrize('held, side, quantity, size', [
    (100, 'SELL', '100', 100), (100, 'SELL', '40', 40), (-100, 'BUY', '100', 100), (-100, 'BUY', '25', 25),
    (100, 'SELL', '0.5', 0.5),
], ids=['close', 'part-close', 'cover', 'part-cover', 'half-a-share'])
async def test_a_close_whose_quantity_is_text_is_placed_for_that_size(tmp_path, kind, held, side, quantity, size):
    spec = _PLAIN[kind]
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        result = await _expressive(stack, side, quantity, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == _one(spec, side, size)
        assert [s.order_id for s in broker.working()] == [broker.sent[0].order_id] and broker.cancels == []
        assert stack.journal('exit')['status'] == 'SUBMITTED'
        assert stack.trader.check_order_margin.await_count == 0
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side, name', _EVERY_SPEC, ids=_SPEC_IDS)
async def test_a_close_in_both_states_at_once_text_for_a_quantity_and_a_leg_that_is_no_number(tmp_path, side, name):
    spec = _SPECS[side][name]
    stack = staged_stack(tmp_path, held=100 if side == 'SELL' else -100, gate=True)
    broker = stack.broker
    try:
        result = await _expressive(stack, side, '100', spec)
        assert result.is_success(), result.error
        assert _orders(broker) == _one(spec, side, 100) and broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_text_close_beside_the_owners_working_stop(tmp_path):
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.0, order_ref=OWNER)
        assert stop.is_success(), stop.error
        (protective,) = broker.sent
        result = await _expressive(stack, 'SELL', '100', _PLAIN['market'])
        assert result.is_success(), result.error
        assert _orders(broker) == [('STP', 'SELL', 100.0, 8.0, None, False, True)] + _one(_PLAIN['market'], 'SELL', 100)
        assert broker.cancels == [protective.order_id]
        assert [s.order_id for s in broker.working()] == [broker.sent[1].order_id]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('held, side', [(100, 'SELL'), (-100, 'BUY')], ids=['sell', 'buy'])
async def test_the_reduction_of_a_crossing_order_whose_quantity_is_text_goes_out_first_and_stands(
        tmp_path, held, side):
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        await _expressive(stack, side, '137', _PLAIN['market'], intent='crossing')
        assert _orders(broker)[:1] == _one(_PLAIN['market'], side, 100)
        reduction = broker.sent[0]
        assert reduction.order_id in [s.order_id for s in broker.working()] and broker.cancels == []
        assert reduction.order_id in [order['orderId'] for order in stack.journal('crossing')['orders']]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_strategys_close_whose_quantity_is_text(tmp_path):
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(
            audit(), 'SELL', 100, 'STP', aux_price=9.2, order_ref=OWNER, client_intent_id='orb_audit:stop:1')
        assert stop.is_success(), stop.error
        (protective,) = broker.sent
        stack.trader.client.ib.cancelOrder(broker.trades[protective.order_id].order)
        result = await _expressive(stack, 'SELL', '100', _PLAIN['market'], intent='orb_audit:close:1')
        assert result.is_success(), result.error
        assert _orders(broker)[1:] == _one(_PLAIN['market'], 'SELL', 100)
        assert broker.sent[1].owner == OWNER and broker.sent[1].intent == 'orb_audit:close:1'
        assert broker.cancels == [protective.order_id]
    finally:
        stack.close()


# =========================================================================== text, and a position that could not be read

_UNREAD = ['the-read-raises', 'a-size-that-is-no-number']


def _pair(stack, held):
    """EURUSD (conId 400), quoted 1.0998 / 1.1002, ``held`` of it in the pinned account."""
    pair = Forex('EURUSD', conId=400)
    stack.broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
    stack.broker.hold(pair, held, 1.08)
    return pair


def _unread(stack, contract, state):
    """From here on the server cannot read the position: the read raises, or the
    instrument's row states a size that is not a number."""
    if state == 'the-read-raises':
        def no_answer():
            raise ConnectionError('positions unreadable')
        stack.trader.get_positions = no_answer
    else:
        stack.trader.get_positions = lambda: [Position(ACCOUNT, contract, float('nan'), 1.08)]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', _UNREAD)
@pytest.mark.parametrize('kind, spec', [('MKT', {'order_type': 'MARKET'}),
                                        ('LMT', {'order_type': 'LIMIT', 'limit_price': 1.11})], ids=['market', 'limit'])
@pytest.mark.parametrize('held, side, quantity, size', [
    (50_000, 'SELL', '50000', 50000.0), (50_000, 'SELL', '20000', 20000.0), (-50_000, 'BUY', '20000', 20000.0),
    (50_000, 'SELL', '70000', 70000.0),
], ids=['close', 'part-close', 'part-cover', 'larger-than-the-holding'])
async def test_a_text_close_of_a_pair_whose_position_could_not_be_read_is_placed_for_that_size(
        tmp_path, state, kind, spec, held, side, quantity, size):
    """The server cannot show that the order reduces anything and takes it for an opening; a
    pair has no size cap, so ONE order of that size goes out - and, the holding being there,
    reduces it. (The order larger than the holding is not split: nothing was read to split
    it against. One order of 70,000, the first 50,000 of which close the holding.)"""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = _pair(stack, held)
        _unread(stack, pair, state)
        result = await stack.api.place_expressive_order(
            pair, side, quantity, dict(spec), algo_name=OWNER, client_intent_id='exit')
        assert result.is_success(), result.error
        assert _orders(broker) == [(kind, side, size, None, spec.get('limit_price'), False, True)]
        assert [s.order_id for s in broker.working()] == [broker.sent[0].order_id] and broker.cancels == []
        assert stack.journal('exit')['status'] == 'SUBMITTED'
        assert stack.trader.check_order_margin.await_count == 0           # a pair is not previewed for margin
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('state', _UNREAD)
async def test_a_text_close_of_an_unread_pair_beside_the_owners_working_stop(tmp_path, state):
    """50,000 held under the owner's own stop at 1.05, placed while the position could be
    read. The close, taken for an opening, goes out beside the stop and cancels nothing."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = _pair(stack, 50_000)
        stop = await stack.api.place_standalone_order(pair, 'SELL', 50_000, 'STP', aux_price=1.05, order_ref=OWNER)
        assert stop.is_success(), stop.error
        (protective,) = broker.sent
        _unread(stack, pair, state)
        result = await stack.api.place_expressive_order(
            pair, 'SELL', '20000', {'order_type': 'MARKET'}, algo_name=OWNER, client_intent_id='exit')
        assert result.is_success(), result.error
        assert _orders(broker) == [('STP', 'SELL', 50000.0, 1.05, None, False, True),
                                   ('MKT', 'SELL', 20000.0, None, None, False, True)]
        assert broker.cancels == []
        assert [s.order_id for s in broker.working()] == [protective.order_id, broker.sent[1].order_id]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('state', _UNREAD)
async def test_a_strategys_text_close_of_an_unread_pair(tmp_path, state):
    """As its executor sends it: under the strategy's name, with the executor's intent id."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = _pair(stack, 50_000)
        _unread(stack, pair, state)
        result = await stack.api.place_expressive_order(
            pair, 'SELL', '50000', {'order_type': 'MARKET'}, algo_name=OWNER, client_intent_id='orb_audit:close:1')
        assert result.is_success(), result.error
        assert _orders(broker) == [('MKT', 'SELL', 50000.0, None, None, False, True)]
        (close,) = broker.sent
        assert close.owner == OWNER and close.intent == 'orb_audit:close:1'
        assert [s.order_id for s in broker.working()] == [close.order_id] and broker.cancels == []
        assert stack.journal('orb_audit:close:1')['status'] == 'SUBMITTED'
    finally:
        stack.close()


# =========================================================================== the other path

@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, quantity', [(100, 'SELL', 100), (100, 'SELL', 30), (-100, 'BUY', 100)],
                         ids=['close', 'part-close', 'cover'])
async def test_a_close_on_the_direct_path(tmp_path, held, side, quantity):
    """``mmr close`` / ``sell --quantity``: not the path either rule is on, and as it was."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        result = await stack.api.place_order_simple(
            audit(), side, None, quantity, None, market_order=True, algo_name='manual', client_intent_id='direct')
        assert result.is_success(), result.error
        assert _orders(broker) == [('MKT', side, float(quantity), None, None, False, True)] and broker.cancels == []
    finally:
        stack.close()
