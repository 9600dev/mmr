"""Judging a MARKET entry's legs against the quote never reaches an exit.

Since 2026-12 the server refuses an OPENING MARKET entry whose stop or target
the market is already through (BUG-44; ``Trader._place_expressive_order``,
the valuation step). The state that refusal lives in is: a MARKET order, legs
on the wrong side of the quote, a quote the server can read. This file sends
EXITS through the real stack in exactly that state and states what reaches
the broker, order by order - and the same for the orders the new rule
deliberately leaves alone because the server could not read their position
when it classified them (one of them may be a close).

Every expectation here is a literal, and every one of them holds on the tree
BEFORE the rule as well: the file was run, unchanged, on the base of the
change (a scratch worktree) and on its tip. It is the differential of exits
for that change, kept as a test: an exit that the rule starts to refuse,
delay, shrink or strip fails here.

  * a plain close, a partial close, the cover of a short, the close of a
    currency pair: ONE order, no legs, whatever the legs say;
  * a close beside the owner's working stop;
  * the reduction half of an order that crosses the position: it goes out
    first and stands, whatever becomes of the opening half;
  * a strategy's close - as its executor sends it, and carrying legs;
  * a close on the direct path (``mmr close`` / ``sell --quantity``);
  * a close whatever the quote is: two-sided, one-sided, a close only, none;
  * the guard: an order whose position the server could NOT read when it
    classified it is not judged against the quote - unreadable throughout,
    readable again by the time the quote is in hand, unreadable for the
    classifier's read alone, and a size that is not a number (NaN, an
    infinity); for a stock and for a currency pair.

WHAT IS REAL: ``TraderServiceApi``, ``Trader`` (both order paths, the durable
intent journal), ``TradeExecutioner`` (the chokepoint, reduction
coordination), ``RiskGate`` on a real ``EventStore``, the lifecycle tracker.
WHAT IS FAKE: the far side of the IB adapter (``tests/staged_broker.py``).
"""
import math
from types import SimpleNamespace

import pytest
from ib_async import Forex

from staged_broker import audit, staged_stack

OWNER = 'orb_audit'
NAN = float('nan')

# AUDIT is quoted 9.98 / 10.02, last 10.00 (staged_stack). Legs that an OPENING entry on that
# side would be refused for since BUG-44 - through the market, and not inverted, so that
# nothing but the quote is wrong with them.
SELL_STOP_BELOW = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 5.0}
SELL_TARGET_ABOVE = {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': 12.0,
                     'stop_loss_price': 13.0}
BUY_STOP_ABOVE = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 50.0}
BUY_TARGET_BELOW = {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': 9.0,
                    'stop_loss_price': 8.0}


def _eurusd():
    return Forex('EURUSD', conId=400)


def _orders(broker):
    """Every order that crossed the adapter: (type, side, quantity, stop, limit, is it a child, transmit)."""
    return [(s.order_type, s.action, s.quantity, s.aux_price, s.limit_price, s.parent_id != 0, s.transmit)
            for s in broker.sent]


def _one(side, quantity):
    """The whole of an exit: ONE market order of that size, no parent, sent to the exchange."""
    return [('MKT', side, float(quantity), None, None, False, True)]


async def _expressive(stack, contract, side, quantity, spec, intent='exit', owner=OWNER):
    return await stack.api.place_expressive_order(
        contract, side, quantity, dict(spec), algo_name=owner, client_intent_id=intent)


# =========================================================================== exits

@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, quantity, spec', [
    (100, 'SELL', 100, SELL_STOP_BELOW),
    (100, 'SELL', 100, SELL_TARGET_ABOVE),
    (100, 'SELL', 40, SELL_STOP_BELOW),
    (100, 'SELL', 40, SELL_TARGET_ABOVE),
    (-100, 'BUY', 100, BUY_STOP_ABOVE),
    (-100, 'BUY', 100, BUY_TARGET_BELOW),
    (-100, 'BUY', 25, BUY_STOP_ABOVE),
    (0.5, 'SELL', 0.5, SELL_STOP_BELOW),
], ids=['close-long-stop', 'close-long-bracket', 'part-close-long-stop', 'part-close-long-bracket',
        'cover-short-stop', 'cover-short-bracket', 'part-cover-short-stop', 'close-half-a-share'])
async def test_a_close_goes_out_as_one_order_whatever_its_legs_say_against_the_quote(
        tmp_path, held, side, quantity, spec):
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        result = await _expressive(stack, audit(), side, quantity, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == _one(side, quantity)
        assert [s.order_id for s in broker.working()] == [broker.sent[0].order_id] and broker.cancels == []
        assert stack.journal('exit')['status'] == 'SUBMITTED'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, quantity, spec', [
    (50_000, 'SELL', 20_000, {**SELL_STOP_BELOW, 'stop_loss_price': 1.0525}),
    (-50_000, 'BUY', 50_000, {**BUY_STOP_ABOVE, 'stop_loss_price': 1.4975}),
], ids=['part-close-long-pair', 'cover-short-pair'])
async def test_the_close_of_a_currency_pair_goes_out_as_one_order(tmp_path, held, side, quantity, spec):
    """EURUSD is quoted 1.0998 / 1.1002, last 1.1001; no size cap applies to a pair, so for
    an OPENING entry the judgement of the legs is all there is."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = _eurusd()
        broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        broker.hold(pair, held, 1.08)
        result = await _expressive(stack, pair, side, quantity, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == _one(side, quantity)
        assert broker.sent[0].con_id == pair.conId and broker.cancels == []
    finally:
        stack.close()


_QUOTES = {
    'two-sided-with-a-last': dict(bid=9.98, ask=10.02, last=10.0, close=10.0),
    'two-sided-no-last': dict(bid=9.96, ask=10.02, last=NAN, close=NAN),
    'a-bid-and-a-close': dict(bid=9.96, ask=NAN, last=NAN, close=10.0),
    'a-close-only': dict(bid=NAN, ask=NAN, last=NAN, close=10.0),
    'the-brokers-minus-ones': dict(bid=-1.0, ask=-1.0, last=-1.0, close=-1.0),
    'no-market-data': None,
}


@pytest.mark.asyncio
@pytest.mark.parametrize('quote', list(_QUOTES), ids=list(_QUOTES))
@pytest.mark.parametrize('held, side, spec', [(100, 'SELL', SELL_STOP_BELOW), (-100, 'BUY', BUY_TARGET_BELOW)],
                         ids=['close-long', 'cover-short'])
async def test_a_close_needs_no_quote_and_is_not_judged_against_one(tmp_path, quote, held, side, spec):
    """Whatever the snapshot would answer - and when it would answer nothing at all."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        if _QUOTES[quote] is None:
            del broker.quotes[audit().conId]
        else:
            broker.quotes[audit().conId] = SimpleNamespace(contract=audit(), **_QUOTES[quote])
        result = await _expressive(stack, audit(), side, 100, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == _one(side, 100)
        assert stack.trader.client.get_snapshot.await_count == 0          # an exit asks for no quote at all
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_close_beside_the_owners_working_stop(tmp_path):
    """100 held under the owner's own stop at 8.00. The close replaces the stop and goes out
    whole: the cancel, then ONE market order - with legs through the market in its spec."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.0, order_ref=OWNER)
        assert stop.is_success(), stop.error
        (protective,) = broker.sent
        result = await _expressive(stack, audit(), 'SELL', 100, SELL_STOP_BELOW)
        assert result.is_success(), result.error
        assert _orders(broker) == [('STP', 'SELL', 100.0, 8.0, None, False, True)] + _one('SELL', 100)
        assert broker.cancels == [protective.order_id]
        assert [s.order_id for s in broker.working()] == [broker.sent[1].order_id]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, spec', [
    (100, 'SELL', SELL_STOP_BELOW), (100, 'SELL', SELL_TARGET_ABOVE),
    (-100, 'BUY', BUY_STOP_ABOVE), (-100, 'BUY', BUY_TARGET_BELOW),
], ids=['sell-stop', 'sell-bracket', 'buy-stop', 'buy-bracket'])
async def test_the_reduction_of_an_order_that_crosses_the_position_goes_out_first_and_stands(
        tmp_path, held, side, spec):
    """137 against 100 held: the 100 are an exit. They are the FIRST order sent, one market
    order with no legs, and they are working when the call returns - whatever is decided
    about the 37 that would open the other way (their legs are through the market)."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        await _expressive(stack, audit(), side, 137, spec, intent='crossing')
        assert _orders(broker)[:1] == _one(side, 100)
        reduction = broker.sent[0]
        assert reduction.order_id in [s.order_id for s in broker.working()] and broker.cancels == []
        assert reduction.order_id in [order['orderId'] for order in stack.journal('crossing')['orders']]
        # nothing but the entry's own side ever leaves without a parent
        assert all(s.action == side for s in broker.sent if s.parent_id == 0)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [{'order_type': 'MARKET'}, SELL_STOP_BELOW, SELL_TARGET_ABOVE],
                         ids=['as-the-executor-sends-it', 'carrying-a-stop', 'carrying-a-bracket'])
async def test_a_strategys_close(tmp_path, spec):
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
        result = await _expressive(stack, audit(), 'SELL', 100, spec, intent='orb_audit:close:1')
        assert result.is_success(), result.error
        assert _orders(broker)[1:] == _one('SELL', 100)
        close = broker.sent[1]
        assert close.owner == OWNER and close.intent == 'orb_audit:close:1'
        assert [s.order_id for s in broker.working()] == [close.order_id]
        assert broker.cancels == [protective.order_id]                    # the close cancelled nothing more
        assert stack.journal('orb_audit:close:1')['status'] == 'SUBMITTED'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, quantity', [(100, 'SELL', 100), (100, 'SELL', 30), (-100, 'BUY', 100)],
                         ids=['close', 'part-close', 'cover'])
async def test_a_close_on_the_direct_path(tmp_path, held, side, quantity):
    """``mmr close`` / ``sell --quantity``: not the path the rule is on, and as it was."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        result = await stack.api.place_order_simple(
            audit(), side, None, quantity, None, market_order=True, algo_name='manual', client_intent_id='direct')
        assert result.is_success(), result.error
        assert _orders(broker) == _one(side, quantity) and broker.cancels == []
    finally:
        stack.close()


# =========================================================================== the guard
#
# "Opening" has two meanings at the server: the position was READ and the order does not
# reduce it - or the position could not be read, and an order that cannot be shown to reduce
# is gated like an open. The second kind may be a close. The rule judges the first kind only,
# and decides which kind an order is on the read made when the order was classified.

def _positions_cannot_be_read(stack, contract=None, really_held=0):
    def no_answer():
        raise ConnectionError('positions unreadable')

    stack.trader.get_positions = no_answer


def _positions_readable_once_the_quote_is_asked_for(stack, contract=None, really_held=0):
    """Unreadable while the order is classified; readable again where the server values the
    order - so readable where the legs are judged.

    The name is the staging this had until the owner's decision 16a (D41): the read came
    back "from the moment the server asks for the quote", which was after the order had been
    classified. That quote is now asked for BEFORE the order takes the account order lock,
    so before it is classified. The moment between the two that is still there is the margin
    preview: the position is readable from the moment that has answered."""
    trader, answers = stack.trader, stack.trader.get_positions
    preview = trader.margin_checks
    state = {'readable': False, 'failed': 0}

    def positions():
        if not state['readable']:
            state['failed'] += 1
            raise ConnectionError('positions unreadable')
        return answers()

    async def margin(contract, order):
        try:
            return await preview(contract, order)
        finally:
            state['readable'] = True

    trader.get_positions = positions
    trader.margin_checks = margin
    return state


def _the_classifiers_read_alone_fails(stack, contract=None, really_held=0):
    """Every read of the position answers but the one ``order_reduces_exposure`` makes."""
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
    return state


def _the_size_is_not_a_number(stack, contract, really_held):
    """The row is there and its size is NaN: nothing to read a position from."""
    stack.broker.hold(contract, float('nan'), 1.08)


def _the_size_is_infinite(stack, contract, really_held):
    stack.broker.hold(contract, math.copysign(math.inf, really_held), 1.08)


_UNREADABLE = {
    'unreadable-throughout': _positions_cannot_be_read,
    'readable-once-the-quote-is-asked-for': _positions_readable_once_the_quote_is_asked_for,
    'unreadable-for-the-classifier-alone': _the_classifiers_read_alone_fails,
    'a-size-that-is-not-a-number': _the_size_is_not_a_number,
    'an-infinite-size': _the_size_is_infinite,
}


@pytest.mark.asyncio
@pytest.mark.parametrize('how', list(_UNREADABLE), ids=list(_UNREADABLE))
@pytest.mark.parametrize('really_held, side, spec', [
    (50_000, 'SELL', {**SELL_STOP_BELOW, 'stop_loss_price': 1.0525}),
    (-50_000, 'BUY', {**BUY_STOP_ABOVE, 'stop_loss_price': 1.4975}),
], ids=['sell', 'buy'])
async def test_a_pair_whose_position_was_not_read_at_classification_is_sent_as_it_was(
        tmp_path, how, really_held, side, spec):
    """20,000 EURUSD against 50,000 really held on the other side - a close, if the server
    could know. It could not when it classified the order, so the order is "opening", keeps
    its legs and (a pair has no size cap) is sent: the entry and its stop, as before the
    rule. The stop is through the market; refusing FOR THE STOP here would refuse what may
    be a close on a judgement the server does not make of a position it did not read.

    One cell is no longer sent. Where the position cannot be read THROUGHOUT - the read
    made to value the order fails as well - a currency-pair order is refused since the
    owner's answer of 2026-12-15 ("Refuse, as for stocks ... a forex close typed as a plain
    sell is refused during a failed read"). It is refused for the position, and still not
    for its stop. Where a later read answers, the order goes out as it did."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = _eurusd()
        broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        broker.hold(pair, really_held, 1.08)
        state = _UNREADABLE[how](stack, pair, really_held)
        result = await _expressive(stack, pair, side, 20_000, spec, intent='unread')
        assert state is None or state['failed'] >= 1                       # the staged failure did happen
        if how == 'unreadable-throughout':
            assert not result.is_success()
            assert 'the position could not be read' in str(result.error), result.error
            assert 'Invalid execution spec' not in str(result.error)
            assert _orders(broker) == [] and broker.cancels == []
            return
        assert result.is_success(), result.error
        other_side = 'BUY' if side == 'SELL' else 'SELL'
        assert _orders(broker) == [
            ('MKT', side, 20_000.0, None, None, False, False),
            ('STP', other_side, 20_000.0, spec['stop_loss_price'], None, True, True)]
        assert broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('how', ['unreadable-throughout', 'a-size-that-is-not-a-number', 'an-infinite-size'])
@pytest.mark.parametrize('side, really_held, spec', [(
    'SELL', 100, SELL_STOP_BELOW), ('BUY', -100, BUY_STOP_ABOVE)], ids=['sell', 'buy'])
async def test_a_stock_whose_position_cannot_be_read_is_refused_by_the_gate_as_it_was(
        tmp_path, how, side, really_held, spec):
    """Unreadable throughout, or a size that is not a number: the size cap cannot be
    evaluated and the gate refuses the open in its own words - not as an invalid spec, and
    nothing is sent."""
    stack = staged_stack(tmp_path, held=really_held, gate=True)
    broker = stack.broker
    try:
        _UNREADABLE[how](stack, audit(), really_held)
        result = await _expressive(stack, audit(), side, 37, spec, intent='unread')
        assert not result.is_success()
        assert 'Invalid execution spec' not in str(result.error)
        assert str(result.error).startswith('Risk gate:'), result.error
        assert broker.sent == [] and broker.cancels == []
        assert stack.journal('unread')['status'] == 'REJECTED' and result.not_submitted is True
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('how', ['readable-once-the-quote-is-asked-for', 'unreadable-for-the-classifier-alone'])
@pytest.mark.parametrize('side, really_held, spec', [(
    'SELL', 100, SELL_STOP_BELOW), ('BUY', -100, BUY_STOP_ABOVE)], ids=['sell', 'buy'])
async def test_a_stock_whose_position_was_not_read_at_classification_is_sent_as_it_was(
        tmp_path, how, side, really_held, spec):
    """37 AUDIT against 100 really held on the other side. Unreadable when the order was
    classified and readable when it is valued: the gate can evaluate it and the order is
    sent as before the rule - entry and stop. Judged against the quote at that point it
    would be refused: an order that reduces the position the server now reads."""
    stack = staged_stack(tmp_path, held=really_held, gate=True)
    broker = stack.broker
    try:
        state = _UNREADABLE[how](stack, audit(), really_held)
        result = await _expressive(stack, audit(), side, 37, spec, intent='unread')
        assert state['failed'] >= 1
        assert result.is_success(), result.error
        other_side = 'BUY' if side == 'SELL' else 'SELL'
        assert _orders(broker) == [
            ('MKT', side, 37.0, None, None, False, False),
            ('STP', other_side, 37.0, spec['stop_loss_price'], None, True, True)]
        assert broker.cancels == []
    finally:
        stack.close()


# =========================================================================== no quote

@pytest.mark.asyncio
async def test_with_no_quote_a_stock_is_refused_by_the_gate_and_a_pair_is_sent(tmp_path):
    """No market data at all, flat, an opening MARKET entry with a stop that would be through
    any market: there is nothing to judge the stop against. A stock cannot be valued and the
    gate says so; a pair is not valued and goes out, entry and stop. Neither is an invalid
    spec - unknown is never treated as wrong."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        del broker.quotes[audit().conId]
        stock = await _expressive(stack, audit(), 'BUY', 37, BUY_STOP_ABOVE, intent='stock')
        assert not stock.is_success() and 'Invalid execution spec' not in str(stock.error)
        assert str(stock.error).startswith('Risk gate:'), stock.error
        assert broker.sent == []

        pair = _eurusd()                                                  # never quoted
        sent = await _expressive(stack, pair, 'BUY', 20_000, {**BUY_STOP_ABOVE, 'stop_loss_price': 1.4975},
                                 intent='pair')
        assert sent.is_success(), sent.error
        assert _orders(broker) == [('MKT', 'BUY', 20_000.0, None, None, False, False),
                                   ('STP', 'SELL', 20_000.0, 1.4975, None, True, True)]
    finally:
        stack.close()
