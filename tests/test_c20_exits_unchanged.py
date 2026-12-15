"""Fix unit C20 (BUG-249, BUG-415) changes no exit: what reaches the broker.

C20 makes two readers answer where they raised for a whole number too large
for a double (10**400) or an infinite contract id:

  * ``Trader.order_reduces_exposure`` / ``Trader.split_for_order`` answer
    "not an exit" (BUG-249). No position can carry such a contract id and no
    exit such a quantity, so there is no exit in that state to send; the
    refusals are ``tests/test_unholdable_number_exit_predicate.py``.
  * ``order_math.order_notional`` answers "not evaluable" for such a
    quantity or multiplier and skips such a price candidate (BUG-415). The
    one place that reaches an order is the audit writer at the placement
    chokepoint, which values every order - exits included - from the order's
    own prices and then the ticker cache (last, close, ask, bid).

So the state in which the change is on an exit's path is: THE TICKER CACHE
HOLDS A PRICE NO DOUBLE CAN HOLD (here: last = 10**400, which only a fake
can produce - ib_async's tickers hold floats) and the order names no price of
its own (a MARKET order). Before the change the audit writer failed there and
the exit went out without its submission record; now the record is written.
This file sends exits through the real stack in that state, and in the
neighbouring one the unit's brief is about (the CONTRACT states a multiplier
of 10**400, whose reader is not changed by what landed):

    a plain close, a partial close, a close beside a working stop, the
    reduction half of a position-crossing order, a strategy's close, the
    cover of a short, a close at a limit, a protective stop

on the direct path and the expressive one, and states for each the orders
that reach the broker. It asserts nothing about records or log lines and
imports nothing the unit added, so it runs UNCHANGED on the tree before the
unit: it passed there (f3ae013e's production code under this file) and
passes here, cell for cell. That is the comparison.

The one cell that is not the same on both trees is not an exit and is not
asserted here: the OPENING remainder of the direct path's position-crossing
order in the ticker-cache state (SELL 130 against 100). Before the change it
was answered "submission audit unavailable; order was not sent" - refused by
the audit writer's failure after every gate had passed it; now it is placed
with its record. The reduction (SELL 100) is first and identical on both.
``tests/test_unholdable_number_valuation.py`` states that cell.

The harness is the money harness (``tests/gate_money_fixtures.py``): the real
RPC handler, Trader, executioner, gate, chokepoint and journal over a fake
broker; CAD account, USD instrument, a quote with four different prices.
"""
import pytest

from gate_money_fixtures import (
    close_trader, direct_order, money_trader, placed, proposal_path_order, quote, stock,
)
from trader.messaging.trader_service_api import TraderServiceApi

TOO_LARGE = 10 ** 400


@pytest.fixture
def desk(tmp_path):
    made = []

    def make(**kwargs):
        trader = money_trader(tmp_path / f'desk{len(made)}', **kwargs)
        made.append(trader)
        return trader

    yield make
    for trader in made:
        close_trader(trader)


def _the_cache_holds_a_price_no_double_can_hold():
    """(the contract, the quotes): last = 10**400 in the snapshot and in the ticker cache."""
    return stock(), {100: quote(stock(), bid=9.90, ask=10.10, last=TOO_LARGE, close=9.50)}


def _the_contract_states_a_multiplier_no_double_can_hold():
    contract = stock()
    contract.multiplier = TOO_LARGE
    return contract, {100: quote(contract)}


STATES = {
    'ticker-cache-price': _the_cache_holds_a_price_no_double_can_hold,
    'contract-multiplier': _the_contract_states_a_multiplier_no_double_can_hold,
}
PATHS = {'direct': direct_order, 'expressive': proposal_path_order}


def _held(desk, state, quantity):
    contract, quotes = STATES[state]()
    return contract, desk(positions=[(contract, quantity)], quotes=quotes)


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('path', list(PATHS))
async def test_a_plain_close_goes_out_whole(desk, path, state):
    contract, trader = _held(desk, state, 100)
    result = await PATHS[path](trader, contract, 'SELL', 100)
    assert result.is_success(), result.error
    assert placed(trader) == [('SELL', 100.0, 'MKT', None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('path', list(PATHS))
async def test_a_partial_close_goes_out_as_asked(desk, path, state):
    contract, trader = _held(desk, state, 100)
    result = await PATHS[path](trader, contract, 'SELL', 40)
    assert result.is_success(), result.error
    assert placed(trader) == [('SELL', 40.0, 'MKT', None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('path', list(PATHS))
async def test_a_close_beside_a_working_stop_goes_out_whole(desk, path, state):
    """The stop over the whole long is placed first (itself an exit in this
    state), then the close: both reach the broker, in that order."""
    contract, trader = _held(desk, state, 100)
    stop = await TraderServiceApi(trader).place_standalone_order(contract, 'SELL', 100, 'STP', aux_price=8.00)
    assert stop.is_success(), stop.error
    assert placed(trader) == [('SELL', 100.0, 'STP', None)]
    result = await PATHS[path](trader, contract, 'SELL', 100)
    assert result.is_success(), result.error
    assert placed(trader) == [('SELL', 100.0, 'STP', None), ('SELL', 100.0, 'MKT', None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('path', list(PATHS))
async def test_the_reduction_half_of_a_position_crossing_order_goes_out_first_and_whole(desk, path, state):
    """Long 100, SELL 130: the 100 that close are the first order at the
    broker. What becomes of the 30 that would open a short is not an exit
    and is not stated here (see the module docstring)."""
    contract, trader = _held(desk, state, 100)
    await PATHS[path](trader, contract, 'SELL', 130)
    assert placed(trader)[:1] == [('SELL', 100.0, 'MKT', None)]
    assert all(order[1] <= 30.0 for order in placed(trader)[1:])


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
async def test_a_strategys_close_goes_out_whole(desk, state):
    """As the AutoExecutor's close reaches the server: the expressive path,
    under the strategy's name."""
    contract, trader = _held(desk, state, 100)
    result = await proposal_path_order(trader, contract, 'SELL', 100, algo_name='orb_audit')
    assert result.is_success(), result.error
    assert placed(trader) == [('SELL', 100.0, 'MKT', None)]
    assert trader.placed[0].order.orderRef.startswith('orb_audit')


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('path', list(PATHS))
async def test_the_cover_of_a_short_goes_out_whole(desk, path, state):
    contract, trader = _held(desk, state, -100)
    result = await PATHS[path](trader, contract, 'BUY', 100)
    assert result.is_success(), result.error
    assert placed(trader) == [('BUY', 100.0, 'MKT', None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('path', list(PATHS))
async def test_a_close_at_a_limit_goes_out_whole(desk, path, state):
    contract, trader = _held(desk, state, 100)
    result = await PATHS[path](trader, contract, 'SELL', 100, 9.00)
    assert result.is_success(), result.error
    assert placed(trader) == [('SELL', 100.0, 'LMT', 9.00)]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
async def test_a_protective_stop_goes_out(desk, state):
    contract, trader = _held(desk, state, 100)
    result = await TraderServiceApi(trader).place_standalone_order(contract, 'SELL', 60, 'STP', aux_price=8.00)
    assert result.is_success(), result.error
    assert placed(trader) == [('SELL', 60.0, 'STP', None)]
