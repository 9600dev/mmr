"""An OPENING whose quantity is not a number is refused before the broker is asked anything (BUG-416).

The structural check on the approve path reads a quantity as the broker's
encoder would: text ``'100'`` is 100. So BUY ``'100'`` from flat - which only a
raw RPC caller can send - passed it, was classified as an opening, was
previewed for margin at the broker, and then failed on an internal error where
the gate valued it (``'<=' not supported between instances of 'str' and
'int'``). Measured through the real stack before the repair: one margin
preview (and, for a MARKET entry, one quote request), then that reply.

Since the repair ``Trader._place_expressive_order`` refuses such an opening
after it has classified the order and before the margin preview, in words that
name the quantity - when the server has READ the order as an opening: the
position was read, as a number, and the order does not reduce it. An order the
server takes for an opening only because the position could NOT be read may be
a close, and is left exactly as it was (section 5). What is stated here
(``tests/staged_broker.py``):

1. an opening with a text quantity (a Decimal fails the same way): no margin
   preview, no quote, nothing sent, "nothing was sent" in the reply;
2. a number is a number: an int, a float and the numpy numbers are placed as
   they were;
3. PINNED AS FOUND - today's behaviour, not a rule: an EXIT with a text
   quantity is placed for that size (whether it should be refused as malformed
   is not decided), and so is an order that crosses the position (its two
   halves are sized by the splitter, as numbers);
4. what the first, structural check refuses - for an opening and an exit
   alike - is as it was: a boolean, text that is not a number;
5. PINNED AS FOUND: an order whose position could not be read (the read
   raises, or the instrument's row states a size that is not a number) is
   handled as on the tree before the repair, text quantity or not. For a
   currency pair that is a PLACED order - a pair has no size cap, so nothing
   else stops it - and with 50,000 held it really reduces the holding; for a
   stock it is one margin preview and the gate's own refusal.
"""
from decimal import Decimal

import numpy as np
import pytest
from ib_async import Forex, Position

from staged_broker import ACCOUNT, audit, staged_stack

OWNER = 'orb_audit'
MARKET = {'order_type': 'MARKET'}
LIMIT = {'order_type': 'LIMIT', 'limit_price': 10.0}


def _orders(broker):
    return [(s.order_type, s.action, s.quantity, s.parent_id != 0, s.transmit) for s in broker.sent]


async def _expressive(stack, side, quantity, spec, intent='order'):
    return await stack.api.place_expressive_order(
        audit(), side, quantity, dict(spec), algo_name=OWNER, client_intent_id=intent)


# =========================================================================== 1. refused, nothing asked

@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [MARKET, LIMIT], ids=['market', 'limit'])
@pytest.mark.parametrize('held, side, quantity, named', [
    (0, 'BUY', '100', "quantity '100' is str, not a number"),
    (0, 'SELL', '100', "quantity '100' is str, not a number"),
    (100, 'BUY', '37', "quantity '37' is str, not a number"),             # adds to a long: an opening
    (0, 'BUY', Decimal('100'), "quantity Decimal('100') is Decimal, not a number"),
], ids=['buy-from-flat', 'short-from-flat', 'adds-to-a-long', 'a-decimal'])
async def test_an_opening_whose_quantity_is_not_a_number_is_refused_before_the_margin_preview(
        tmp_path, spec, held, side, quantity, named):
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        result = await _expressive(stack, side, quantity, spec)
        assert not result.is_success()
        assert named in str(result.error), result.error                    # the refusal names the quantity
        assert 'not supported between' not in str(result.error) and 'unsupported operand' not in str(result.error)
        assert stack.trader.check_order_margin.await_count == 0
        assert stack.trader.client.get_snapshot.await_count == 0
        assert broker.sent == [] and broker.cancels == []
        row = stack.journal('order')
        assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True
    finally:
        stack.close()


# =========================================================================== 2. a number is a number

@pytest.mark.asyncio
@pytest.mark.parametrize('quantity', [100, 100.0, np.float64(100), np.int64(100)],
                         ids=['int', 'float', 'numpy-float', 'numpy-int'])
async def test_an_opening_whose_quantity_is_a_number_is_placed_as_it_was(tmp_path, quantity):
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await _expressive(stack, 'BUY', quantity, LIMIT)
        assert result.is_success(), result.error
        assert _orders(stack.broker) == [('LMT', 'BUY', 100.0, False, True)]
        assert stack.trader.check_order_margin.await_count == 1
    finally:
        stack.close()


# =========================================================================== 3. pinned as found: exits

@pytest.mark.asyncio
@pytest.mark.parametrize('spec, kind', [(MARKET, 'MKT'), (LIMIT, 'LMT')], ids=['market', 'limit'])
@pytest.mark.parametrize('held, side, quantity, size', [
    (100, 'SELL', '100', 100.0), (100, 'SELL', '40', 40.0), (-100, 'BUY', '100', 100.0),
    (100, 'SELL', Decimal('100'), 100.0),
], ids=['close', 'part-close', 'cover', 'close-a-decimal'])
async def test_an_exit_with_a_text_quantity_is_placed_for_that_size(tmp_path, spec, kind, held, side, quantity, size):
    """TODAY'S BEHAVIOUR, NOT A RULE. With 100 held, SELL '100' is an exit and is placed for
    100. Nothing here may make an exit harder to place; whether a text quantity on an exit
    should be refused as malformed is not decided, and this test is revised when it is."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        result = await _expressive(stack, side, quantity, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == [(kind, side, size, False, True)]
        assert [s.order_id for s in broker.working()] == [broker.sent[0].order_id] and broker.cancels == []
        assert stack.trader.check_order_margin.await_count == 0
        assert stack.journal('order')['status'] == 'SUBMITTED'
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_order_that_crosses_the_position_with_a_text_quantity_is_placed_in_its_two_halves(tmp_path):
    """TODAY'S BEHAVIOUR, NOT A RULE. SELL '137' against 100 held: the splitter reads the
    size and hands on two numbers - the 100 that close, sent first, and the 37 that open,
    gated as an opening of 37."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        result = await _expressive(stack, 'SELL', '137', MARKET)
        assert result.is_success(), result.error
        assert _orders(stack.broker) == [('MKT', 'SELL', 100.0, False, True), ('MKT', 'SELL', 37.0, False, True)]
        assert stack.trader.check_order_margin.await_count == 1
    finally:
        stack.close()


# =========================================================================== 4. the structural check, as it was

@pytest.mark.asyncio
@pytest.mark.parametrize('held, side', [(0, 'BUY'), (100, 'SELL')], ids=['opening', 'exit'])
@pytest.mark.parametrize('quantity', [True, 'abc', None], ids=['a-boolean', 'text-that-is-no-number', 'nothing'])
async def test_what_the_structural_check_refuses_is_refused_as_it_was_for_an_opening_and_an_exit(
        tmp_path, held, side, quantity):
    stack = staged_stack(tmp_path, held=held, gate=True)
    try:
        result = await _expressive(stack, side, quantity, MARKET)
        assert not result.is_success()
        assert str(result.error) == 'structurally malformed order — non-positive or non-finite quantity None'
        assert stack.broker.sent == [] and stack.trader.check_order_margin.await_count == 0
        assert result.not_submitted is True
    finally:
        stack.close()


# =========================================================================== 5. a position that could not be read

def _unread(stack, contract, state):
    """The two ways the server can fail to read a position: the read raises, or the
    instrument's row states a size that is not a number."""
    if state == 'the-read-raises':
        def no_answer():
            raise ConnectionError('positions unreadable')
        stack.trader.get_positions = no_answer
    else:
        stack.trader.get_positions = lambda: [Position(ACCOUNT, contract, float('nan'), 1.0)]


_UNREAD = ['the-read-raises', 'a-size-that-is-no-number']


@pytest.mark.asyncio
@pytest.mark.parametrize('state', _UNREAD)
@pytest.mark.parametrize('spec, kind, price', [
    ({'order_type': 'LIMIT', 'limit_price': 1.11}, 'LMT', 1.11), (MARKET, 'MKT', None)], ids=['limit', 'market'])
@pytest.mark.parametrize('quantity', ['20000', Decimal('20000')], ids=['text', 'a-decimal'])
async def test_a_sell_of_a_pair_whose_position_could_not_be_read_is_placed_as_it_was(
        tmp_path, state, spec, kind, price, quantity):
    """TODAY'S BEHAVIOUR, NOT A RULE - and the reason the refusal of section 1 asks for a READ.
    EURUSD with 50,000 held and the position unreadable: the server cannot show that SELL
    '20000' reduces anything and takes it for an opening; a pair has no size cap, so the gate
    lets it through and ONE SELL 20,000 goes out - which, the holding being there, reduces it.
    The first cut of the repair refused this order as malformed; the tree before it placed it."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = Forex('EURUSD', conId=400)
        broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        broker.hold(pair, 50_000, 1.08)
        _unread(stack, pair, state)
        result = await stack.api.place_expressive_order(
            pair, 'SELL', quantity, dict(spec), algo_name=OWNER, client_intent_id='order')
        assert result.is_success(), result.error
        assert [(s.order_type, s.action, s.quantity, s.limit_price, s.parent_id != 0, s.transmit)
                for s in broker.sent] == [(kind, 'SELL', 20000.0, price, False, True)]
        assert [s.order_id for s in broker.working()] == [broker.sent[0].order_id] and broker.cancels == []
        assert stack.trader.check_order_margin.await_count == 0            # a pair is not previewed for margin
        assert stack.journal('order')['status'] == 'SUBMITTED'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('state', _UNREAD)
@pytest.mark.parametrize('spec', [MARKET, LIMIT], ids=['market', 'limit'])
async def test_a_sell_of_a_stock_whose_position_could_not_be_read_is_refused_by_the_gate_as_it_was(
        tmp_path, state, spec):
    """The stock twin, unchanged from the tree before the repair: SELL '100' AUDIT with the
    position unreadable is previewed for margin once and refused by the gate's own reason -
    not as malformed: the server has not read it as an opening."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        _unread(stack, audit(), state)
        result = await _expressive(stack, 'SELL', '100', spec)
        assert not result.is_success()
        assert str(result.error) == 'Risk gate: aggregate position could not be valued'
        assert stack.trader.check_order_margin.await_count == 1
        assert broker.sent == [] and broker.cancels == [] and result.not_submitted is True
        assert stack.journal('order')['status'] == 'REJECTED'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [MARKET, LIMIT], ids=['market', 'limit'])
async def test_a_read_that_recovers_after_classification_and_shows_a_close_is_not_a_read_of_an_opening(tmp_path, spec):
    """100 held; the position read fails while the order is classified (so it is taken for an
    opening) and answers from then on. The rule's own read then shows that SELL '100' REDUCES
    the holding: the server has not read it as an opening, and it is not refused as malformed.
    It goes on as it did before the rule - one margin preview, and nothing sent."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        readable = stack.trader.get_positions
        classify = stack.trader.order_reduces_exposure

        def no_answer():
            raise ConnectionError('positions unreadable')

        def classify_then_recover(*args, **kwargs):
            answer = classify(*args, **kwargs)
            stack.trader.get_positions = readable
            return answer

        stack.trader.get_positions = no_answer
        stack.trader.order_reduces_exposure = classify_then_recover
        result = await _expressive(stack, 'SELL', '100', spec)
        assert not result.is_success()
        assert 'structurally malformed' not in str(result.error), result.error
        assert stack.trader.check_order_margin.await_count == 1
        assert broker.sent == [] and broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [MARKET, {'order_type': 'LIMIT', 'limit_price': 1.11}], ids=['market', 'limit'])
async def test_a_sell_of_a_pair_read_as_flat_is_an_opening_the_server_has_read_and_is_refused(tmp_path, spec):
    """The other side of section 5: the pair's position READ, as nothing held. SELL '20000'
    is then an opening the server has read as one, and is refused before anything is asked
    (before the repair: a quote request and the internal error)."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = Forex('EURUSD', conId=400)
        broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        result = await stack.api.place_expressive_order(
            pair, 'SELL', '20000', dict(spec), algo_name=OWNER, client_intent_id='order')
        assert not result.is_success()
        assert "quantity '20000' is str, not a number" in str(result.error), result.error
        assert stack.trader.check_order_margin.await_count == 0
        assert stack.trader.client.get_snapshot.await_count == 0
        assert broker.sent == [] and result.not_submitted is True
    finally:
        stack.close()
