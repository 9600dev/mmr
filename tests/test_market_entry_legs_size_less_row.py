"""A position row that states NO size, and the judgement of a MARKET entry's legs.

FOUND 2026-12-15 while BUG-247 was checked on the tree (fix unit C31); NOT
fixed here - pinned, and handed back.

The server judges an opening MARKET entry's stop and target against the quote
only for an entry it has READ as opening (BUG-44); an order whose position it
could not read may be a close and is left as it was (BUG-247: "read" means a
finite number). Owner decision 72 says of a position row that states no size:
"unknown for opens" - ``Trader._opening_position`` answers None for it, and
the concentration check refuses a stock on it. The flag that switches the
leg check on asks the EXIT CLASSIFIER's reader instead
(``Trader._signed_position``), which counts such a row as 0.0: a finite
number, so the entry is "read as flat" and its legs are judged.

Measured through the real server door, a MARKET entry with a stop the market
is through, the instrument's only position row stating no size:

                     before the leg check (a4687dfe)      since (dced4ec7)
  a currency pair    sent, entry and stop                 'Invalid execution spec: ...'
  a stock            'Risk gate: aggregate position       'Invalid execution spec: ...'
                     could not be valued'

That is BUG-247's own statement ("handled exactly as on the tree before the
check: forex sent with its stop; stock refused by the gate's own reason,
never by 'Invalid execution spec'") for the third way a row has no readable
size. The repair is one line - the flag reads ``_opening_position`` - and it
is not made in this unit because
``tests/test_opening_position_order_paths.py::TestWhoReadsWhichReader::
test_the_opening_sides_reader_has_one_caller_and_it_is_the_concentration_check``
requires that nothing else under trader/ names that reader, and the unit's
brief does not name that test for revision. The two cells are strict expected
failures; the controls beside them pass and say what is not in question.

Such a row is what MMR's cache keeps when the last position message for an
instrument carried no size; ``get_positions`` serves the cache before a
connection's first positions sync and when the live read raises.

WHAT IS REAL: ``TraderServiceApi``, ``Trader``, ``TradeExecutioner``,
``RiskGate`` on a real ``EventStore``. WHAT IS FAKE: the far side of the IB
adapter (``tests/staged_broker.py``) and the one position row.
"""
import pytest
from ib_async import Forex, Position

from staged_broker import audit, staged_stack

OWNER = 'orb_audit'

SIZE_LESS_ROW_IS_READ_AS_FLAT = (
    'BUG-247 follow-up (found in C31, decision needed): a position row that states no size is "unknown for '
    'opens" (decision 72), but the flag that switches the MARKET-entry leg check on reads the exit '
    'classifier\'s 0.0 for it, so an order whose position was not read is judged and refused for its stop')


def _eurusd():
    return Forex('EURUSD', conId=400)


def _a_row_that_states_no_size(stack, contract):
    trader = stack.trader
    trader.get_positions = lambda: [Position(trader.ib_account, contract, None, 1.0)]


def _orders(broker):
    return [(s.order_type, s.action, s.quantity, s.aux_price, s.parent_id != 0) for s in broker.sent]


def _market_entry_with_a_stop_at(stop):
    return {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': stop}


@pytest.mark.asyncio
@pytest.mark.xfail(strict=True, raises=AssertionError, reason=SIZE_LESS_ROW_IS_READ_AS_FLAT)
@pytest.mark.parametrize('side, stop', [('BUY', 1.4975), ('SELL', 1.0525)], ids=['buy', 'sell'])
async def test_a_pair_whose_row_states_no_size_is_sent_with_its_stop_as_it_was(tmp_path, side, stop):
    """EURUSD quoted 1.0998 / 1.1002, last 1.1001; the stop is through all of it. No size cap
    applies to a pair: before the leg check the entry and its stop went out."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = _eurusd()
        broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        _a_row_that_states_no_size(stack, pair)
        result = await stack.api.place_expressive_order(
            pair, side, 20_000, _market_entry_with_a_stop_at(stop), algo_name=OWNER, client_intent_id='no-size')
        assert result.is_success(), result.error
        assert _orders(broker) == [('MKT', side, 20_000.0, None, False),
                                   ('STP', 'SELL' if side == 'BUY' else 'BUY', 20_000.0, stop, True)]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.xfail(strict=True, raises=AssertionError, reason=SIZE_LESS_ROW_IS_READ_AS_FLAT)
@pytest.mark.parametrize('side, stop', [('BUY', 50.0), ('SELL', 5.0)], ids=['buy', 'sell'])
async def test_a_stock_whose_row_states_no_size_is_refused_in_the_gates_words_as_it_was(tmp_path, side, stop):
    """AUDIT quoted 9.98 / 10.02, last 10.00. Nothing is sent either way; what differs is the
    reason the operator is given - the stop, for an order whose position was not read."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        _a_row_that_states_no_size(stack, audit())
        result = await stack.api.place_expressive_order(
            audit(), side, 37, _market_entry_with_a_stop_at(stop), algo_name=OWNER, client_intent_id='no-size')
        assert not result.is_success() and broker.sent == []           # holds today as well
        assert 'Invalid execution spec' not in str(result.error)
        assert str(result.error).startswith('Risk gate:'), result.error
    finally:
        stack.close()


# --------------------------------------------------------------------------- controls (pass)

@pytest.mark.asyncio
@pytest.mark.parametrize('side, stop', [('BUY', 8.25), ('SELL', 11.75)], ids=['buy', 'sell'])
async def test_control_a_stock_whose_row_states_no_size_is_refused_by_the_gate_when_its_stop_is_sound(
        tmp_path, side, stop):
    """Decision 72 at work, and untouched by the leg check: unknown for opens."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        _a_row_that_states_no_size(stack, audit())
        result = await stack.api.place_expressive_order(
            audit(), side, 37, _market_entry_with_a_stop_at(stop), algo_name=OWNER, client_intent_id='no-size')
        assert not result.is_success() and stack.broker.sent == []
        assert str(result.error) == 'Risk gate: aggregate position could not be valued'
        assert stack.journal('no-size')['status'] == 'REJECTED' and result.not_submitted is True
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side, stop', [('BUY', 1.0525), ('SELL', 1.4975)], ids=['buy', 'sell'])
async def test_control_a_pair_whose_row_states_no_size_is_sent_when_its_stop_is_sound(tmp_path, side, stop):
    """A pair has no size cap, so nothing refuses it on that row: entry and stop go out.
    What is in question above is the stop the market is through, and only that."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        pair = _eurusd()
        stack.broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        _a_row_that_states_no_size(stack, pair)
        result = await stack.api.place_expressive_order(
            pair, side, 20_000, _market_entry_with_a_stop_at(stop), algo_name=OWNER, client_intent_id='no-size')
        assert result.is_success(), result.error
        assert _orders(stack.broker) == [('MKT', side, 20_000.0, None, False),
                                         ('STP', 'SELL' if side == 'BUY' else 'BUY', 20_000.0, stop, True)]
    finally:
        stack.close()
