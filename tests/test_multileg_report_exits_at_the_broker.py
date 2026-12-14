"""Reporting a leg the broker has ended never reaches an exit.

Since 2026-12 a multi-leg placement answers ``UNKNOWN:`` - not success - when
the broker has ended one of its protective legs unfilled, and the failure for
an entry that ended after a partial fill says what filled (BUG-31, the report
half; ``Trader._place_expressive_order``, the verdict block). The states that
change lives in are: an attached order of the placement dead at the broker,
and an entry that part-filled and was then ended. This file sends EXITS
through the real stack in exactly those states and states what reaches the
broker, order by order: which orders were sent, which cancels, what is left
working, what is held, and what the durable intent journal says.

Every expectation here is a literal, and every one of them holds on the tree
BEFORE the change as well: the file was run, unchanged, on the base of the
change (a scratch worktree) and on its tip. It is the differential of exits
for that change, kept as a test: an exit that the report starts to cancel,
refuse, delay, shrink or strip fails here.

  * a plain close and the cover of a short, a partial close - carrying no
    legs, a stop, a bracket - with a broker that ends every attached order it
    is sent: ONE order, nothing cancelled;
  * the same exits ended by the broker after a partial fill: one order, the
    one cancel today's code sends for it, the fill held;
  * a close beside the owner's working stop, whole and ended part-filled;
  * the reduction half of an order that crosses the position: it goes out
    first and stands when the opening half's stop is dead, and when it is
    itself ended part-filled the opening half is not attempted;
  * the close that FOLLOWS a placement whose protective orders died (the
    placement the report is about), on both order paths: one order, whole;
  * a strategy's close, as its executor sends it;
  * a close on the direct path (``mmr close`` / ``sell --quantity``);
  * an order whose position the server could not read when it classified it
    (it may be a close; it is gated like an open and keeps its legs): what is
    sent and what is cancelled when its stop is dead.

What the change is ALLOWED to alter is not asserted here and is pinned in
``tests/test_multileg_verdict.py``: the words after 'Order rejected by IB
(entry status=...)' when the ended order had filled something, and the reply
(success before, ``UNKNOWN:`` now) of an OPENING group with a dead leg - the
opening half of a crossing order and the unreadable-position order included.

WHAT IS REAL: ``TraderServiceApi``, ``Trader`` (both order paths, the durable
intent journal), ``TradeExecutioner`` (the chokepoint, reduction
coordination), ``RiskGate`` on a real ``EventStore``, the lifecycle tracker.
WHAT IS FAKE: the far side of the IB adapter (``tests/staged_broker.py``).
"""
import pytest

from staged_broker import audit, staged_stack

OWNER = 'orb_audit'

PLAIN = {'order_type': 'MARKET'}
SELL_STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 11.75}
SELL_BRACKET = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
                'take_profit_price': 7.5, 'stop_loss_price': 11.75}
BUY_STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}
BUY_BRACKET = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
               'take_profit_price': 12.5, 'stop_loss_price': 8.25}
BUY_TRAIL = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5}

# (held, side, quantity, spec): each a reduction of the position the broker reports.
EXITS = {
    'close-long': (100, 'SELL', 100, PLAIN),
    'close-long-carrying-a-stop': (100, 'SELL', 100, SELL_STOP),
    'close-long-carrying-a-bracket': (100, 'SELL', 100, SELL_BRACKET),
    'part-close-long': (100, 'SELL', 40, PLAIN),
    'part-close-long-carrying-a-stop': (100, 'SELL', 40, SELL_STOP),
    'cover-short': (-100, 'BUY', 100, PLAIN),
    'cover-short-carrying-a-stop': (-100, 'BUY', 100, BUY_STOP),
    'cover-short-carrying-a-bracket': (-100, 'BUY', 100, BUY_BRACKET),
    'part-cover-short-carrying-a-trail': (-100, 'BUY', 25, BUY_TRAIL),
}


def _is_leg(sent):
    return sent.parent_id != 0


def _is_exit_order(sent):
    """The exit itself: an order with no parent that is not a standing stop."""
    return sent.parent_id == 0 and sent.order_type in ('MKT', 'LMT')


def _every_attached_order_dies(broker):
    """Whatever attached order this broker is sent, it ends it unfilled (three scripts: a
    bracket has two legs, and one to spare)."""
    for _ in range(3):
        broker.on_exchange(_is_leg, broker.reject(code=110, message='The price does not conform to the minimum '
                                                                    'price variation for this contract'))


def _orders(broker):
    """Every order that crossed the adapter: (type, side, quantity, is it a child, transmit)."""
    return [(s.order_type, s.action, s.quantity, s.parent_id != 0, s.transmit) for s in broker.sent]


def _one(side, quantity, spec):
    """The whole of an exit: ONE order of that size, no parent, sent to the exchange."""
    return [('LMT' if spec['order_type'] == 'LIMIT' else 'MKT', side, float(quantity), False, True)]


async def _expressive(stack, side, quantity, spec, intent='exit', owner=OWNER):
    return await stack.api.place_expressive_order(
        audit(), side, quantity, dict(spec), algo_name=owner, client_intent_id=intent)


# =========================================================================== a dead leg

@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', list(EXITS))
@pytest.mark.parametrize('entry', ['accepted', 'filled', 'no-answer'])
async def test_an_exit_is_one_order_and_nothing_is_cancelled_where_attached_orders_die(tmp_path, exit_, entry):
    """The broker ends every attached order it is sent. An exit has none: its legs are
    dropped when it is classified, so there is no leg to find dead - whatever the broker
    answers for the exit itself."""
    held, side, quantity, spec = EXITS[exit_]
    stack = staged_stack(tmp_path, held=held, gate=True, verdict_wait=0.05)
    broker = stack.broker
    _every_attached_order_dies(broker)
    if entry != 'accepted':
        broker.on_exchange(_is_exit_order, broker.filled if entry == 'filled' else broker.silent)
    try:
        result = await _expressive(stack, side, quantity, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == _one(side, quantity, spec) and broker.cancels == []
        (sent,) = broker.sent
        assert [t.order.orderId for t in result.obj] == [sent.order_id]
        assert stack.journal('exit')['status'] == 'SUBMITTED'
        signed = quantity if side == 'BUY' else -quantity
        if entry == 'filled':
            assert broker.working() == [] and broker.held(audit()) == held + signed
        else:
            assert broker.working() == [sent] and broker.held(audit()) == held
            assert broker.status(sent.order_id) == ('Submitted' if entry == 'accepted' else 'PendingSubmit')
    finally:
        stack.close()


# =========================================================================== an exit ended after a partial fill

@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', list(EXITS))
@pytest.mark.parametrize('ended_as', ['Cancelled', 'Inactive'])
async def test_an_exit_the_broker_ends_after_a_partial_fill(tmp_path, exit_, ended_as):
    """The exit fills 10 and the broker ends the rest. One order was sent; the one cancel is
    the cancel today's code sends for an order it reads as ended (it finds it ended); the 10
    are gone from the position; the reply is the failure it always was, with its prefix."""
    held, side, quantity, spec = EXITS[exit_]
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    _every_attached_order_dies(broker)
    broker.on_exchange(_is_exit_order, broker.part_fill_then_cancel(10, status=ended_as))
    try:
        result = await _expressive(stack, side, quantity, spec)
        (sent,) = broker.sent
        assert _orders(broker) == _one(side, quantity, spec)
        assert broker.cancels == [sent.order_id] and broker.working() == [] and broker.staged() == []
        assert broker.held(audit()) == held + (10 if side == 'BUY' else -10)
        assert not result.is_success() and result.not_submitted is not True
        assert f'Order rejected by IB (entry status={ended_as})' in str(result.error)
        assert str(result.error).startswith('UNKNOWN: intent exit: Order rejected by IB')
        row = stack.journal('exit')
        assert row['status'] == 'UNKNOWN' and [o['orderId'] for o in row['orders']] == [sent.order_id]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', ['close-long', 'close-long-carrying-a-stop', 'cover-short-carrying-a-bracket'])
@pytest.mark.parametrize('ended_as', ['Cancelled', 'ApiCancelled', 'Inactive'])
async def test_an_exit_the_broker_ends_unfilled(tmp_path, exit_, ended_as):
    held, side, quantity, spec = EXITS[exit_]
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    _every_attached_order_dies(broker)
    broker.on_exchange(_is_exit_order, broker.reject(status=ended_as))
    try:
        result = await _expressive(stack, side, quantity, spec)
        (sent,) = broker.sent
        assert _orders(broker) == _one(side, quantity, spec)
        assert broker.cancels == [sent.order_id] and broker.working() == [] and broker.held(audit()) == held
        assert not result.is_success()
        assert str(result.error) == f'UNKNOWN: intent exit: Order rejected by IB (entry status={ended_as})'
        assert stack.journal('exit')['status'] == 'UNKNOWN'
    finally:
        stack.close()


# =========================================================================== beside the owner's working stop

@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [PLAIN, SELL_STOP, SELL_BRACKET], ids=['plain', 'carrying-a-stop', 'carrying-a-bracket'])
@pytest.mark.parametrize('close', ['accepted', 'ended-part-filled'])
async def test_a_close_beside_the_owners_working_stop(tmp_path, spec, close):
    """100 held under the owner's own stop at 8.00. The close replaces the stop and goes out
    whole: the cancel of the stop, then ONE order. Ended after 10 filled, the close gets
    today's one cancel as well, and nothing is sent after it."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.0, order_ref=OWNER)
        assert stop.is_success(), stop.error
        (protective,) = broker.sent
        _every_attached_order_dies(broker)
        if close == 'ended-part-filled':
            broker.on_exchange(_is_exit_order, broker.part_fill_then_cancel(10))
        result = await _expressive(stack, 'SELL', 100, spec)
        assert _orders(broker) == [('STP', 'SELL', 100.0, False, True)] + _one('SELL', 100, spec)
        closing = broker.sent[1]
        if close == 'accepted':
            assert result.is_success(), result.error
            assert broker.cancels == [protective.order_id]
            assert broker.working() == [closing] and broker.held(audit()) == 100
        else:
            assert not result.is_success()
            assert 'Order rejected by IB (entry status=Cancelled)' in str(result.error)
            assert broker.cancels == [protective.order_id, closing.order_id]
            assert broker.working() == [] and broker.held(audit()) == 90
            assert stack.journal('exit')['status'] == 'UNKNOWN'
    finally:
        stack.close()


# =========================================================================== the reduction of a crossing order

@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, spec, legs', [
    (100, 'SELL', SELL_STOP, [('STP', 'BUY', 37.0, True, True)]),
    (-100, 'BUY', BUY_STOP, [('STP', 'SELL', 37.0, True, True)]),
    (-100, 'BUY', BUY_BRACKET, [('LMT', 'SELL', 37.0, True, False), ('STP', 'SELL', 37.0, True, True)]),
    (-100, 'BUY', BUY_TRAIL, [('TRAIL', 'SELL', 37.0, True, True)]),
], ids=['sell-stop', 'buy-stop', 'buy-bracket', 'buy-trail'])
async def test_the_reduction_of_a_crossing_order_goes_out_first_and_stands_beside_a_dead_leg(
        tmp_path, held, side, spec, legs):
    """137 against 100 held: the 100 are an exit. They are the FIRST order sent, one order
    with no legs, and they are working when the call returns - with every attached order of
    the opening 37 ended by the broker. The opening half is sent as it always was (its entry
    staged, its legs after it) and NOTHING is cancelled, the reduction least of all."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    _every_attached_order_dies(broker)
    try:
        result = await _expressive(stack, side, 137, spec, intent='crossing')
        entry_type = 'LMT' if spec['order_type'] == 'LIMIT' else 'MKT'
        assert _orders(broker) == [(entry_type, side, 100.0, False, True),
                                   (entry_type, side, 37.0, False, False)] + legs
        reduction, opening = broker.sent[0], broker.sent[1]
        assert broker.cancels == []
        assert broker.working() == [reduction, opening] + [s for s in broker.sent[2:]
                                                           if broker.status(s.order_id) == 'Submitted']
        assert broker.status(reduction.order_id) == 'Submitted' and broker.held(audit()) == held
        row = stack.journal('crossing')
        assert [o['orderId'] for o in row['orders']] == [s.order_id for s in broker.sent]
        # the reply names the reduction's order whichever way it words the opening half
        outcome = result.obj if isinstance(result.obj, dict) else result.execution_outcome
        assert outcome['reduction'] == {'status': 'SUBMITTED', 'quantity': 100.0, 'order_ids': [reduction.order_id]}
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, spec', [(100, 'SELL', SELL_STOP), (-100, 'BUY', BUY_BRACKET)],
                         ids=['sell-stop', 'buy-bracket'])
async def test_a_reduction_ended_after_a_partial_fill_is_not_followed_by_the_opening_half(tmp_path, held, side, spec):
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    _every_attached_order_dies(broker)
    broker.on_exchange(_is_exit_order, broker.part_fill_then_cancel(60))
    try:
        result = await _expressive(stack, side, 137, spec, intent='crossing')
        (reduction,) = broker.sent
        assert _orders(broker) == _one(side, 100, spec)
        assert broker.cancels == [reduction.order_id] and broker.working() == []
        assert broker.held(audit()) == held + (60 if side == 'BUY' else -60)
        assert not result.is_success() and 'the opening remainder of 37 was NOT attempted' in str(result.error)
        assert 'Order rejected by IB (entry status=Cancelled)' in str(result.error)
        assert stack.journal('crossing')['status'] == 'UNKNOWN'
    finally:
        stack.close()


# =========================================================================== the exit that follows

@pytest.mark.asyncio
@pytest.mark.parametrize('side, spec, way_out', [('BUY', BUY_STOP, 'SELL'), ('BUY', BUY_BRACKET, 'SELL'),
                                                 ('SELL', SELL_STOP, 'BUY')],
                         ids=['long-stop', 'long-bracket', 'short-stop'])
@pytest.mark.parametrize('path', ['expressive', 'direct'])
async def test_the_close_of_a_position_whose_protective_orders_died_goes_out_whole(tmp_path, side, spec, way_out, path):
    """An opening entry of 23 whose attached orders the broker ended (the placement the
    report is about - its reply is not asserted here), then filled. The close of those 23 is
    an exit like any other: ONE order, whole, nothing held back for the placement that came
    before it and nothing cancelled."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    _every_attached_order_dies(broker)
    try:
        await _expressive(stack, side, 23, spec, intent='opening')
        entry = broker.sent[0]
        assert broker.cancels == [] and broker.working() == [entry]
        broker.fill(entry.order_id)
        assert broker.held(audit()) == (23 if side == 'BUY' else -23) and broker.working() == []
        before = len(broker.sent)

        if path == 'expressive':
            result = await _expressive(stack, way_out, 23, PLAIN, intent='the-close')
        else:
            result = await stack.api.place_order_simple(
                audit(), way_out, None, 23, None, market_order=True, algo_name=OWNER, client_intent_id='the-close')
        assert result.is_success(), result.error
        assert _orders(broker)[before:] == _one(way_out, 23, PLAIN)
        assert broker.cancels == [] and broker.working() == [broker.sent[-1]]
        assert stack.journal('the-close')['status'] == 'SUBMITTED'
    finally:
        stack.close()


# =========================================================================== a strategy's close

@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [PLAIN, SELL_STOP], ids=['as-the-executor-sends-it', 'carrying-a-stop'])
@pytest.mark.parametrize('close', ['accepted', 'ended-part-filled'])
async def test_a_strategys_close(tmp_path, spec, close):
    """The executor's sequence for a holding it protects: its stop is cancelled, then the
    close goes out under the strategy's name with the executor's intent id."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(
            audit(), 'SELL', 100, 'STP', aux_price=9.2, order_ref=OWNER, client_intent_id='orb_audit:stop:1')
        assert stop.is_success(), stop.error
        (protective,) = broker.sent
        stack.trader.client.ib.cancelOrder(broker.trades[protective.order_id].order)
        assert broker.cancels == [protective.order_id] and broker.working() == []
        _every_attached_order_dies(broker)
        if close == 'ended-part-filled':
            broker.on_exchange(_is_exit_order, broker.part_fill_then_cancel(10))
        result = await _expressive(stack, 'SELL', 100, spec, intent='orb_audit:close:1')
        assert _orders(broker)[1:] == _one('SELL', 100, spec)
        closing = broker.sent[1]
        assert closing.owner == OWNER and closing.intent == 'orb_audit:close:1'
        if close == 'accepted':
            assert result.is_success(), result.error
            assert broker.working() == [closing] and broker.cancels == [protective.order_id]
            assert stack.journal('orb_audit:close:1')['status'] == 'SUBMITTED'
        else:
            assert not result.is_success() and result.not_submitted is not True
            # the words the executor files this reply by
            assert 'unknown' in str(result.error).lower() and 'rejected' in str(result.error).lower()
            assert broker.working() == [] and broker.cancels == [protective.order_id, closing.order_id]
            assert broker.held(audit()) == 90
            assert stack.journal('orb_audit:close:1')['status'] == 'UNKNOWN'
    finally:
        stack.close()


# =========================================================================== the direct path

@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, quantity', [(100, 'SELL', 100), (100, 'SELL', 30), (-100, 'BUY', 100)],
                         ids=['close', 'part-close', 'cover'])
async def test_a_close_on_the_direct_path(tmp_path, held, side, quantity):
    """``mmr close`` / ``sell --quantity``: not the path the report is on, and as it was -
    also when the broker ends the order after a partial fill (this path answers at the
    receipt and judges nothing afterwards)."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    _every_attached_order_dies(broker)
    broker.on_exchange(_is_exit_order, broker.part_fill_then_cancel(10))
    try:
        result = await stack.api.place_order_simple(
            audit(), side, None, quantity, None, market_order=True, algo_name='manual', client_intent_id='direct')
        assert result.is_success(), result.error
        assert _orders(broker) == _one(side, quantity, PLAIN) and broker.cancels == []
        assert broker.held(audit()) == held + (10 if side == 'BUY' else -10)
    finally:
        stack.close()


# =========================================================================== a position that could not be read

@pytest.mark.asyncio
@pytest.mark.parametrize('really_held, side, spec', [(100, 'SELL', SELL_STOP), (-100, 'BUY', BUY_STOP)],
                         ids=['sell', 'buy'])
async def test_an_order_whose_position_was_not_read_at_classification_is_sent_and_nothing_is_cancelled(
        tmp_path, really_held, side, spec):
    """37 AUDIT against 100 really held on the other side - a close, if the server could
    know. The classifier's read of the position fails, so the order is gated like an open and
    keeps its stop; the broker ends the stop. What is sent is the entry and its stop, as it
    always was, the entry is working, and nothing is cancelled. (What the REPLY says about
    the dead stop is the change, and is not asserted here.)"""
    stack = staged_stack(tmp_path, held=really_held, gate=True)
    broker = stack.broker
    trader, answers, classify = stack.trader, stack.trader.get_positions, stack.trader.order_reduces_exposure
    state = {'classifying': False, 'failed': 0}

    def positions():
        if state['classifying']:
            state['failed'] += 1
            raise ConnectionError('positions unreadable')
        return answers()

    def classifier(*args, **kwargs):
        state['classifying'] = True
        try:
            return classify(*args, **kwargs)
        finally:
            state['classifying'] = False

    trader.get_positions = positions
    trader.order_reduces_exposure = classifier
    _every_attached_order_dies(broker)
    try:
        await _expressive(stack, side, 37, spec, intent='unread')
        assert state['failed'] >= 1
        other_side = 'BUY' if side == 'SELL' else 'SELL'
        assert _orders(broker) == [('MKT', side, 37.0, False, False), ('STP', other_side, 37.0, True, True)]
        entry, stop = broker.sent
        assert broker.cancels == [] and broker.working() == [entry]
        assert broker.status(entry.order_id) == 'Submitted' and broker.status(stop.order_id) == 'Inactive'
        assert [o['orderId'] for o in stack.journal('unread')['orders']] == [entry.order_id, stop.order_id]
    finally:
        stack.close()
