"""A number the exit predicate cannot HOLD is "not an exit", never an exception (BUG-249).

``Trader.order_reduces_exposure`` and ``Trader.split_for_order`` promise an
answer for anything they cannot read: "not an exit" / "the whole quantity is
an opening" (and an empty plan for an unreadable quantity). They caught
TypeError and ValueError around ``int(conId)`` and ``float(quantity)`` - and
two unreadable numbers raise neither:

    int(float('inf'))   OverflowError: cannot convert float infinity to integer
    float(10 ** 400)    OverflowError: int too large to convert to float

so for an infinite contract id, or a whole-number quantity too large for a
double, both raised. Only a raw RPC peer can send either. No order went
wrong - every entry point refused the request through the raw error - but
the predicate is also asked where no placement wrapper stands around it.

What is stated here:

  * the table: contract id in (inf, -inf, NaN, 10**400) x quantity in
    (10**400, inf, NaN, a readable 5), both sides, with a real long of 100
    on another (readable) contract id - never raises, never an exit, never a
    reducing part;
  * the controls, so that "always False" does not pass: the readable order
    against the real holding IS an exit, and a sale through zero IS a flip;
  * one request per entry point with an infinite contract id, and one with a
    quantity of 10**400: a refusal reply, the request's journal row ended
    (not left CLAIMED), nothing at the broker, no submission record.

The harness is the money harness (``tests/gate_money_fixtures.py``): the real
RPC handler, Trader, executioner, gate, chokepoint and journal over a fake
broker.
"""
import math

import pytest

from gate_money_fixtures import (
    close_trader, direct_order, money_trader, placed, proposal_path_order, stock, submissions,
)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.order_split import SplitPlan

INF = float('inf')
NAN = float('nan')
TOO_LARGE = 10 ** 400           # a whole number no double can hold

UNHOLDABLE_CONTRACT_IDS = {'inf': INF, 'minus-inf': -INF, 'nan': NAN, 'ten-to-the-400': TOO_LARGE}
UNREADABLE_QUANTITIES = {'ten-to-the-400': TOO_LARGE, 'inf': INF, 'nan': NAN}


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


def _with_contract_id(contract_id):
    contract = stock()
    contract.conId = contract_id
    return contract


# ---------------------------------------------------------------------------
# The table
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('action', ['SELL', 'BUY'])
@pytest.mark.parametrize('contract_id', list(UNHOLDABLE_CONTRACT_IDS.values()), ids=list(UNHOLDABLE_CONTRACT_IDS))
def test_a_contract_id_that_cannot_be_held_is_not_an_exit_and_the_whole_quantity_opens(desk, action, contract_id):
    """Long 100 of the real instrument; the order names a contract id no
    position can have. Not an exit, and all 5 are new exposure."""
    trader = desk(positions=[(stock(), 100)])
    contract = _with_contract_id(contract_id)
    assert trader.order_reduces_exposure(contract, action, 5) is False
    assert trader.split_for_order(contract, action, 5) == SplitPlan(0.0, 5.0)
    assert trader._opening_exposure_quantity(contract, action, 5) == 5.0


@pytest.mark.parametrize('action', ['SELL', 'BUY'])
@pytest.mark.parametrize('held', [100, -100], ids=['long', 'short'])
@pytest.mark.parametrize('quantity', list(UNREADABLE_QUANTITIES.values()), ids=list(UNREADABLE_QUANTITIES))
def test_a_quantity_that_cannot_be_read_is_not_an_exit_and_the_plan_is_empty(desk, action, held, quantity):
    """The real holding, the real contract id, a quantity that is no number
    of shares: not an exit, and neither half of a plan."""
    trader = desk(positions=[(stock(), held)])
    assert trader.order_reduces_exposure(stock(), action, quantity) is False
    assert trader.split_for_order(stock(), action, quantity) == SplitPlan(0.0, 0.0)


@pytest.mark.parametrize('action', ['SELL', 'BUY'])
@pytest.mark.parametrize('quantity', list(UNREADABLE_QUANTITIES.values()), ids=list(UNREADABLE_QUANTITIES))
@pytest.mark.parametrize('contract_id', list(UNHOLDABLE_CONTRACT_IDS.values()), ids=list(UNHOLDABLE_CONTRACT_IDS))
def test_neither_readable_never_raises_and_never_reduces(desk, action, contract_id, quantity):
    trader = desk(positions=[(stock(), 100)])
    contract = _with_contract_id(contract_id)
    assert trader.order_reduces_exposure(contract, action, quantity) is False
    plan = trader.split_for_order(contract, action, quantity)
    assert plan.reduce_qty == 0.0 and not plan.is_flip


def test_the_readable_order_is_still_an_exit_and_a_sale_through_zero_still_a_flip(desk):
    """The controls: with the same holding the predicate still says yes."""
    trader = desk(positions=[(stock(), 100)])
    assert trader.order_reduces_exposure(stock(), 'SELL', 5) is True
    assert trader.split_for_order(stock(), 'SELL', 5) == SplitPlan(5.0, 0.0)
    assert trader.split_for_order(stock(), 'SELL', 130) == SplitPlan(100.0, 30.0)
    assert trader.order_reduces_exposure(stock(), 'BUY', 5) is False
    assert trader.split_for_order(stock(), 'BUY', 5) == SplitPlan(0.0, 5.0)


# ---------------------------------------------------------------------------
# One request per entry point
# ---------------------------------------------------------------------------

async def _direct(trader, contract, quantity):
    return await direct_order(trader, contract, 'SELL', quantity, 9.00, client_intent_id='the-request')


async def _expressive(trader, contract, quantity):
    return await proposal_path_order(trader, contract, 'SELL', quantity, 9.00, client_intent_id='the-request')


async def _standalone(trader, contract, quantity):
    return await TraderServiceApi(trader).place_standalone_order(
        contract, 'SELL', quantity, 'STP', aux_price=8.00, client_intent_id='the-request')


ENTRY_POINTS = {'direct': _direct, 'expressive': _expressive, 'standalone': _standalone}


def _refused_with_nothing_sent(trader, result):
    assert not result.is_success()
    assert trader.placed == [] and submissions(trader) == []
    row = trader.server_order_journal().get('the-request')
    assert row is None or (row['status'] != 'CLAIMED' and not row['orders']), row


@pytest.mark.asyncio
@pytest.mark.parametrize('entry', list(ENTRY_POINTS))
@pytest.mark.parametrize('contract_id', [INF, -INF], ids=['inf', 'minus-inf'])
async def test_a_request_with_an_infinite_contract_id_is_refused_with_nothing_sent(desk, entry, contract_id):
    """Long 100 of the real instrument, so that an exit would be possible: the
    request is answered with a refusal, its journal row is ended and the
    broker hears nothing."""
    trader = desk(positions=[(stock(), 100)])
    result = await ENTRY_POINTS[entry](trader, _with_contract_id(contract_id), 5)
    _refused_with_nothing_sent(trader, result)


@pytest.mark.asyncio
@pytest.mark.parametrize('entry', list(ENTRY_POINTS))
async def test_a_request_for_a_quantity_too_large_to_hold_is_refused_with_nothing_sent(desk, entry):
    trader = desk(positions=[(stock(), 100)])
    result = await ENTRY_POINTS[entry](trader, stock(), TOO_LARGE)
    _refused_with_nothing_sent(trader, result)


def test_the_two_conversions_raise_what_the_readers_did_not_catch():
    """The premise, from the standard library."""
    with pytest.raises(OverflowError):
        int(INF)
    with pytest.raises(OverflowError):
        float(TOO_LARGE)
    with pytest.raises(ValueError):
        int(NAN)
    assert math.isinf(float('1e400'))       # text reads as infinity, not as an error
