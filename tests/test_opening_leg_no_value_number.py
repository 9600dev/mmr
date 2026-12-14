"""IBKR's "no value" number is not a price and not a distance for the leg of an OPENING entry (BUG-246).

ib_async's ``UNSET_DOUBLE`` (``sys.float_info.max``, 1.797e308) is finite and
positive, so it passed the spec's "must be finite and positive" as the price
of an attached stop or target and as a trailing distance. Measured through the
real order path before the repair:

  * SELL 100 LMT 11 from flat with a stop of that number: one margin preview,
    the entry staged at the broker, the stop refused at the last check as
    having no price, the entry cancelled, the request filed ``UNKNOWN`` - two
    messages on the wire for a request no broker could act on;
  * the same entry with that number as its trailing AMOUNT: answered
    ``submitted`` with two orders - the entry and a BUY 100 TRAIL that states
    neither a percent nor an amount (the order builder turns the number into
    "no value").

Since the repair, where the legs of an OPENING entry are judged
(``ExecutionSpec.validate`` given a side - the server after it has classified
the order, ``propose`` for an opening proposal) a stop price, target price,
trailing percent or trailing amount of 1e300 or more is refused, the field
named, before the margin preview and before anything is staged. What is stated
here, through the real stack (``tests/staged_broker.py``):

1. the four entries are refused with nothing asked of the broker, and the
   reply says nothing was sent; ``propose`` refuses the same proposals;
2. the same entries with ordinary values are placed and their legs carry the
   values;
3. a CLOSING entry carrying each of those specs is placed as it always was,
   one order, its legs dropped - the first, unconditional validation does not
   know the rule;
4. only the fields the stated exit type uses are judged: an order with no exit
   legs and a stray trailing amount is placed.

The exits these states must never touch are in
``tests/test_unusable_numbers_exits_at_the_broker.py``, which also holds on the
tree before the repair.
"""
import sys

import pytest
from ib_async import Forex

from staged_broker import audit, staged_stack
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, exit_geometry_errors

OWNER = 'orb_audit'
NO_VALUE = sys.float_info.max            # ib_async's UNSET_DOUBLE: 1.7976931348623157e308

# AUDIT is quoted 9.98 / 10.02, last 10.00 (staged_stack). Each entry is sound but for the
# one field named: on the side of the entry where a real price of that leg belongs.
SELL_LIMIT_STOP = {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': NO_VALUE}
BUY_BRACKET_TARGET = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
                      'take_profit_price': NO_VALUE, 'stop_loss_price': 9.0}
SELL_MARKET_STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': NO_VALUE}
BUY_MARKET_STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': NO_VALUE}
SELL_BRACKET_STOP = {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'BRACKET',
                     'take_profit_price': 9.0, 'stop_loss_price': NO_VALUE}
SELL_TRAILING_AMOUNT = {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'TRAILING_STOP',
                        'trailing_stop_amount': NO_VALUE}

_REFUSED = {
    # id: (side, spec, the field the refusal names)
    'sell-limit-stop': ('SELL', SELL_LIMIT_STOP, 'stop_loss_price'),
    'buy-bracket-target': ('BUY', BUY_BRACKET_TARGET, 'take_profit_price'),
    'sell-market-stop': ('SELL', SELL_MARKET_STOP, 'stop_loss_price'),
    # above any market: since BUG-44 the quote refuses it - AFTER the margin preview, and only when there is a quote
    'buy-market-stop': ('BUY', BUY_MARKET_STOP, 'stop_loss_price'),
    'sell-bracket-stop': ('SELL', SELL_BRACKET_STOP, 'stop_loss_price'),
    'sell-trailing-amount': ('SELL', SELL_TRAILING_AMOUNT, 'trailing_stop_amount'),
}


def _orders(broker):
    """Every order that crossed the adapter: (type, side, quantity, limit, stop/aux, trailing percent, child?)."""
    return [(s.order_type, s.action, s.quantity, s.limit_price, s.aux_price, s.trailing_percent, s.parent_id != 0)
            for s in broker.sent]


async def _expressive(stack, side, quantity, spec, intent='entry'):
    return await stack.api.place_expressive_order(
        audit(), side, quantity, dict(spec), algo_name=OWNER, client_intent_id=intent)


# =========================================================================== 1. refused, nothing asked

@pytest.mark.asyncio
@pytest.mark.parametrize('side, spec, field', list(_REFUSED.values()), ids=list(_REFUSED))
async def test_an_opening_entry_whose_leg_is_the_no_value_number_is_refused_before_the_broker_is_asked_anything(
        tmp_path, side, spec, field):
    stack = staged_stack(tmp_path, gate=True)                 # flat: every entry opens
    broker = stack.broker
    try:
        result = await _expressive(stack, side, 100, spec)
        assert not result.is_success()
        assert str(result.error).startswith('Invalid execution spec: '), result.error
        assert field in str(result.error), result.error
        # no margin preview, no quote, nothing staged, sent or cancelled - and the reply says so
        assert stack.trader.check_order_margin.await_count == 0
        assert stack.trader.client.get_snapshot.await_count == 0
        assert broker.sent == [] and broker.cancels == []
        row = stack.journal('entry')
        assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_opening_half_of_an_order_that_crosses_the_position_is_refused_and_its_reduction_stands(tmp_path):
    """SELL 137 LMT 11 against 100 held, the stop is the "no value" number. The 100 are an
    exit: sent first, one order with no legs, and working when the call returns. The 37 that
    open a short are refused for the stop before any margin preview."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        result = await _expressive(stack, 'SELL', 137, SELL_LIMIT_STOP, intent='crossing')
        assert not result.is_success()
        assert str(result.error).startswith('PARTIAL: ') and 'stop_loss_price' in str(result.error), result.error
        assert _orders(broker) == [('LMT', 'SELL', 100.0, 11.0, None, None, False)]
        assert [s.order_id for s in broker.working()] == [broker.sent[0].order_id] and broker.cancels == []
        assert stack.trader.check_order_margin.await_count == 0
    finally:
        stack.close()


class _Sdk:
    """A real ``MMR`` with a real proposal store, beside the stack: its RPC answers the one
    question ``propose`` asks about the book."""

    def __init__(self, stack, directory):
        class Rpc:
            is_setup = True

            def rpc(self, return_type=None):
                class Calls:
                    def get_positions(self):
                        return stack.trader.get_positions()

                    def __getattr__(self, name):
                        raise ConnectionError(f'{name} is not part of this test')
                return Calls()

        mmr = MMR.__new__(MMR)
        mmr._client = Rpc()
        mmr._position_map, mmr._contract_map = {}, {}
        mmr._container = type('Container', (), {
            'config_file': str(directory / 'trader.yaml'),
            'config': staticmethod(lambda: {'duckdb_path': str(directory / 'proposals.duckdb')})})()
        mmr.snapshot = lambda symbol, **kwargs: {'last': 10.0, 'bid': 9.98, 'ask': 10.02}
        self.mmr = mmr

    def propose(self, side, spec):
        return self.mmr.propose('AUDIT', side, quantity=100, execution=ExecutionSpec.from_dict(dict(spec)),
                                metadata={'con_id': audit().conId, 'strategy': OWNER})

    def stored(self):
        return self.mmr._proposal_store().query()


@pytest.mark.parametrize('side, spec, field', list(_REFUSED.values()), ids=list(_REFUSED))
def test_propose_refuses_the_same_opening_proposals_and_stores_nothing(tmp_path, side, spec, field):
    stack = staged_stack(tmp_path)
    try:
        sdk = _Sdk(stack, tmp_path)
        with pytest.raises(ValueError) as refused:
            sdk.propose(side, spec)
        assert str(refused.value).startswith('Invalid execution spec: ') and field in str(refused.value)
        assert sdk.stored() == []
    finally:
        stack.close()


@pytest.mark.parametrize('side, spec, field', list(_REFUSED.values()), ids=list(_REFUSED))
def test_the_two_doors_refuse_in_the_same_words_and_name_the_field_and_the_number(side, spec, field):
    """The words, at the one place both doors ask: the field, the value, and what it is not -
    a price for a stop or a target, a distance for a trail. No word by which a caller files a
    reply (rule R9) is among them."""
    errors = ExecutionSpec.from_dict(dict(spec)).validate(action=side)
    not_a = 'not a distance' if field.startswith('trailing') else 'not a price'
    assert any(error.startswith(f'{field} 1.79769e+308 is {not_a}') for error in errors), errors
    filing_words = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection',
                    'reject', 'refus', 'risk gate', 'margin', 'leverage')
    assert not any(word in error for error in errors for word in filing_words), errors


def test_the_bound_is_1e300_and_the_first_validation_does_not_know_the_rule():
    """From 1e300 up - the magnitude the tree already reads as "could not be read"
    (``ib_compat.ACCOUNT_MONEY_BOUND``, ``rebalance.plan.NOT_A_PRICE_FROM``). Just below it
    is a number like any other. Without a side nothing is refused: that validation also runs
    for a closing entry, whose legs are dropped."""
    def spec(stop):
        return ExecutionSpec(order_type='LIMIT', limit_price=11.0, exit_type='STOP_LOSS', stop_loss_price=stop)

    assert spec(9.99e299).validate(action='SELL') == []
    for stop in (1e300, 1.5e305, NO_VALUE):
        assert spec(stop).validate() == []
        (error,) = spec(stop).validate(action='SELL')
        assert error.startswith('stop_loss_price ') and 'is not a price' in error


def test_the_wrong_side_function_is_as_it_was_it_refuses_only_a_leg_on_the_wrong_side():
    """The rule sits BESIDE ``exit_geometry_errors``, not inside it: that function's contract
    is that a refusal names a leg on the wrong side, and the number is on the right side of
    each of these entries."""
    assert exit_geometry_errors('SELL', 'LIMIT', 11.0, 'STOP_LOSS', stop_loss_price=NO_VALUE) == []
    assert exit_geometry_errors('BUY', 'LIMIT', 10.0, 'BRACKET', take_profit_price=NO_VALUE, stop_loss_price=9.0) == []
    assert exit_geometry_errors('SELL', 'LIMIT', 11.0, 'TRAILING_STOP', trailing_stop_amount=NO_VALUE) == []


# =========================================================================== controls: already refused

@pytest.mark.asyncio
async def test_the_buy_twin_of_the_trailing_amount_is_refused_by_the_rule_that_always_refused_it(tmp_path):
    """BUY 100 LMT 11 with that trailing amount: the amount is not below the entry, and the
    wrong-side rule says so - before and after the repair, with nothing asked of the broker."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await _expressive(stack, 'BUY', 100, SELL_TRAILING_AMOUNT)
        assert not result.is_success()
        assert 'is not below the limit entry 11' in str(result.error), result.error
        assert stack.trader.check_order_margin.await_count == 0 and stack.broker.sent == []
        assert result.not_submitted is True
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side', ['BUY', 'SELL'])
async def test_a_trailing_percent_of_the_no_value_number_is_refused_as_it_always_was(tmp_path, side):
    """A percent of 100 or more can never trigger: the existing rule, on either side."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        spec = {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'TRAILING_STOP',
                'trailing_stop_percent': NO_VALUE}
        result = await _expressive(stack, side, 100, spec)
        assert not result.is_success() and 'must be below 100' in str(result.error), result.error
        assert stack.trader.check_order_margin.await_count == 0 and stack.broker.sent == []
    finally:
        stack.close()


# =========================================================================== 2. ordinary values are placed

_PLACED = {
    # id: (side, spec, what crosses the adapter)
    'sell-limit-stop': ('SELL', {**SELL_LIMIT_STOP, 'stop_loss_price': 12.5}, [
        ('LMT', 'SELL', 100.0, 11.0, None, None, False), ('STP', 'BUY', 100.0, None, 12.5, None, True)]),
    'buy-bracket-target': ('BUY', {**BUY_BRACKET_TARGET, 'take_profit_price': 11.5}, [
        ('LMT', 'BUY', 100.0, 10.0, None, None, False), ('LMT', 'SELL', 100.0, 11.5, None, None, True),
        ('STP', 'SELL', 100.0, None, 9.0, None, True)]),
    'sell-market-stop': ('SELL', {**SELL_MARKET_STOP, 'stop_loss_price': 12.5}, [
        ('MKT', 'SELL', 100.0, None, None, None, False), ('STP', 'BUY', 100.0, None, 12.5, None, True)]),
    'sell-trailing-amount': ('SELL', {**SELL_TRAILING_AMOUNT, 'trailing_stop_amount': 0.5}, [
        ('LMT', 'SELL', 100.0, 11.0, None, None, False), ('TRAIL', 'BUY', 100.0, None, 0.5, None, True)]),
    # just under the bound: a number like any other to this rule (what a broker makes of it is not its business)
    'sell-limit-stop-under-the-bound': ('SELL', {**SELL_LIMIT_STOP, 'stop_loss_price': 9.99e299}, [
        ('LMT', 'SELL', 100.0, 11.0, None, None, False), ('STP', 'BUY', 100.0, None, 9.99e299, None, True)]),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('side, spec, sent', list(_PLACED.values()), ids=list(_PLACED))
async def test_the_same_entries_with_ordinary_values_are_placed_and_their_legs_carry_the_values(
        tmp_path, side, spec, sent):
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        result = await _expressive(stack, side, 100, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == sent
        assert [s.order_id for s in broker.working()] == [s.order_id for s in broker.sent]
        assert stack.trader.check_order_margin.await_count == 1
    finally:
        stack.close()


# =========================================================================== 3. a closing entry

@pytest.mark.asyncio
@pytest.mark.parametrize('side, spec, field', list(_REFUSED.values()), ids=list(_REFUSED))
@pytest.mark.parametrize('part', [1.0, 0.4], ids=['close', 'part-close'])
async def test_a_closing_entry_carrying_such_a_spec_is_placed_as_it_was_with_its_legs_dropped(
        tmp_path, side, spec, field, part):
    """100 held on the other side: the entry is an exit. One order, the entry itself, no leg;
    no margin preview and no quote - as before the repair."""
    held = 100 if side == 'SELL' else -100
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        quantity = 100 * part
        result = await _expressive(stack, side, quantity, spec)
        assert result.is_success(), result.error
        kind = 'MKT' if spec['order_type'] == 'MARKET' else 'LMT'
        assert _orders(broker) == [(kind, side, quantity, spec.get('limit_price'), None, None, False)]
        assert broker.sent[0].transmit is True
        assert [s.order_id for s in broker.working()] == [broker.sent[0].order_id] and broker.cancels == []
        assert stack.trader.check_order_margin.await_count == 0
        assert stack.journal('entry')['status'] == 'SUBMITTED'
    finally:
        stack.close()


def test_propose_stores_a_closing_proposal_carrying_such_a_spec(tmp_path):
    """Its legs will never be placed; the proposal is not refused over them."""
    stack = staged_stack(tmp_path, held=100)
    try:
        sdk = _Sdk(stack, tmp_path)
        for side, spec, _ in _REFUSED.values():
            if side == 'SELL':
                sdk.propose(side, spec)
        assert len(sdk.stored()) == sum(1 for side, _, _ in _REFUSED.values() if side == 'SELL') == 4
    finally:
        stack.close()


# =========================================================================== 4. only the fields the exit type uses

_STRAY = {
    'no-legs-stray-trailing-amount': (
        'SELL', {'order_type': 'LIMIT', 'limit_price': 11.0, 'trailing_stop_amount': NO_VALUE},
        [('LMT', 'SELL', 100.0, 11.0, None, None, False)]),
    'no-legs-stray-stop-and-target': (
        'BUY', {'order_type': 'LIMIT', 'limit_price': 10.0, 'stop_loss_price': NO_VALUE,
                'take_profit_price': NO_VALUE},
        [('LMT', 'BUY', 100.0, 10.0, None, None, False)]),
    'stop-loss-stray-target': (
        'SELL', {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.5,
                 'take_profit_price': NO_VALUE},
        [('LMT', 'SELL', 100.0, 11.0, None, None, False), ('STP', 'BUY', 100.0, None, 12.5, None, True)]),
    'stop-loss-stray-trailing-amount': (
        'SELL', {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 12.5,
                 'trailing_stop_amount': NO_VALUE},
        [('LMT', 'SELL', 100.0, 11.0, None, None, False), ('STP', 'BUY', 100.0, None, 12.5, None, True)]),
    'trailing-stray-stop': (
        'SELL', {'order_type': 'LIMIT', 'limit_price': 11.0, 'exit_type': 'TRAILING_STOP',
                 'trailing_stop_amount': 0.5, 'stop_loss_price': NO_VALUE},
        [('LMT', 'SELL', 100.0, 11.0, None, None, False), ('TRAIL', 'BUY', 100.0, None, 0.5, None, True)]),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('side, spec, sent', list(_STRAY.values()), ids=list(_STRAY))
async def test_a_field_the_stated_exit_type_does_not_use_is_not_judged(tmp_path, side, spec, sent):
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        result = await _expressive(stack, side, 100, spec)
        assert result.is_success(), result.error
        assert _orders(broker) == sent
    finally:
        stack.close()


# =========================================================================== 5. a position that could not be read

@pytest.mark.asyncio
@pytest.mark.parametrize('legs, field', [
    ({'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': NO_VALUE}, 'trailing_stop_amount'),
    ({'exit_type': 'STOP_LOSS', 'stop_loss_price': NO_VALUE}, 'stop_loss_price'),
], ids=['trailing-amount', 'stop'])
async def test_an_order_whose_position_could_not_be_read_is_judged_as_the_opening_the_server_takes_it_for(
        tmp_path, legs, field):
    """SELL 20,000 EURUSD LMT 1.11 while the position cannot be read: the server cannot show
    that the order reduces anything, so it is an opening - gated like one, and its legs KEPT
    (a pair has no size cap, so nothing else stops it). This is the place where a LIMIT
    entry's legs have always been judged for their side, unread position or not; the "no
    value" number is refused there too. Before the repair the trailing case was answered as
    placed - the entry and a BUY trail stating no distance - and the stop case staged the
    entry and rolled it back."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = Forex('EURUSD', conId=400)
        broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        broker.hold(pair, 50_000, 1.08)

        def no_answer():
            raise ConnectionError('positions unreadable')

        stack.trader.get_positions = no_answer
        result = await stack.api.place_expressive_order(
            pair, 'SELL', 20_000, {'order_type': 'LIMIT', 'limit_price': 1.11, **legs},
            algo_name=OWNER, client_intent_id='unread')
        assert not result.is_success()
        assert str(result.error).startswith('Invalid execution spec: ') and field in str(result.error), result.error
        assert broker.sent == [] and broker.cancels == [] and result.not_submitted is True
        assert stack.trader.check_order_margin.await_count == 0
    finally:
        stack.close()
