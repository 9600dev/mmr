"""Options, futures and options on futures at the margin preview and the size check.

For a WRITTEN option the value the limits see is the premium it collects
(ten written 250-calls at 0.50 count as 500), so the margin preview - IB's
``whatIfOrder`` - is the only check that sees what the position obliges. The
suite passed with that preview switched off for OPT / FUT / FOP, with the
preview's answer ignored for them, with the size cap skipping them, and with
the multiplier dropped from the value on either order path: no test asserted
the value of an option order, or sent a future through the real gate.

The universal statements are in ``tests/invariants/test_gates_by_security_type.py``;
these are the examples behind them, with their numbers and the REASON each
refusal gives, through the real RPC handler, Trader, executioner and risk
gate (the review harness), on both order paths.

Fixtures: an option with multiplier 100, a future and an option on a future
with multiplier 50, quotes whose bid, ask and last differ - and, in one
section, three other instruments of the same name (the underlying, another
strike, another contract month) held beside the contract being ordered.
"""
import pytest
from ib_async import Contract

from non_stock_harness import (
    INSTRUMENTS, QUOTES, coordinated_trader, future, future_option, multiplier_of, option, placed_orders, run,
    same_name_as, send, started_trader,
)
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader a test built)
from trader.objects import Action, ExecutorCondition

PATHS = ('direct', 'expressive')
DERIVATIVES = ('OPT', 'FUT', 'FOP')


def _watched(trader):
    """Record what the risk gate is handed, without changing its answer."""
    seen = {}
    evaluate = trader.risk_gate.evaluate
    trader.risk_gate.evaluate = lambda **kwargs: (seen.update(kwargs), evaluate(**kwargs))[1]
    return seen


# --------------------------------------------------------------------------
# What the gate is told
# --------------------------------------------------------------------------

def _priced(sec_type, action, limit_kind):
    """(limit price to send, price the order is valued at) for this harness's quote."""
    bid, ask, _last = QUOTES[sec_type]
    if limit_kind == 'market':
        return None, (ask if action == 'BUY' else bid)
    limit = round(ask * 1.1, 4) if action == 'BUY' else round(bid * 1.1, 4)     # a BUY above the ask; a SELL above the bid
    return limit, limit


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
@pytest.mark.parametrize('limit_kind', ['market', 'limit'])
def test_an_opening_derivative_is_valued_at_contracts_times_price_times_multiplier_and_previewed_once(
        path, sec_type, action, limit_kind):
    contract = INSTRUMENTS[sec_type]()
    limit, price = _priced(sec_type, action, limit_kind)
    trader = started_trader(contract, held=0)
    seen = _watched(trader)

    result = run(send(trader, path, contract, action, 3, limit))

    assert result.is_success(), result.error
    assert placed_orders(trader) == [(action, 3.0, 'MKT' if limit is None else 'LMT')]
    assert seen['position_value'] == pytest.approx(3 * price * multiplier_of(contract))
    assert seen['aggregate_position_value'] == pytest.approx(3 * price * multiplier_of(contract))
    assert seen['sec_type'] == sec_type                      # the contract's own type, never another
    previewed, = trader.check_order_margin.await_args_list
    asked_contract, asked_order = previewed.args
    assert asked_contract.conId == contract.conId
    assert (asked_order.action, float(asked_order.totalQuantity)) == (action, 3.0)


@pytest.mark.parametrize('path', PATHS)
def test_today_ten_written_calls_at_a_premium_of_50_cents_count_as_500(path):
    """Pin of today's measure (owner decision 18): the credit, not the
    obligation. SELL 10 calls LMT 0.50 on a 100,000 account is placed, with
    one margin preview - the only check that sees the 200,000 it obliges."""
    contract = option(right='C', strike=200.0)
    trader = started_trader(contract, held=0)
    seen = _watched(trader)
    result = run(send(trader, path, contract, 'SELL', 10, 0.50))
    assert result.is_success(), result.error
    assert seen['position_value'] == 10 * 0.50 * 100 == 500
    assert trader.check_order_margin.await_count == 1


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', ('STK',) + DERIVATIVES + ('CASH',))
def test_the_gate_is_told_the_security_type_of_the_contract_being_ordered(path, sec_type):
    contract = INSTRUMENTS[sec_type]()
    trader = started_trader(contract, held=0)
    seen = _watched(trader)
    assert run(send(trader, path, contract, 'BUY', 2)).is_success()
    assert seen['sec_type'] == sec_type


# --------------------------------------------------------------------------
# The margin preview decides
# --------------------------------------------------------------------------

PREVIEWS = {
    'the preview raises': (dict(side_effect=RuntimeError('whatIf failed')), 'margin impact could not be computed'),
    'the preview comes back empty': (dict(return_value={}), 'margin impact came back empty'),
    'the preview has no margin figure': (dict(return_value={'equityWithLoanAfter': 100_000}), 'no initMarginAfter'),
    'leverage after the trade is 2.5x': (
        dict(return_value={'initMarginAfter': 250_000, 'equityWithLoanAfter': 100_000}),
        'post-trade leverage 2.50x exceeds limit 1.00x'),
    'the cushion after the trade is 5%': (
        dict(return_value={'initMarginAfter': 95_000, 'equityWithLoanAfter': 100_000}),
        'margin cushion 5.00% below minimum 10.00%'),
}


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
@pytest.mark.parametrize('preview', sorted(PREVIEWS))
def test_an_opening_derivative_is_refused_when_the_preview_fails_or_breaches_a_limit(
        path, sec_type, action, preview):
    from unittest.mock import AsyncMock
    behaviour, says = PREVIEWS[preview]
    contract = INSTRUMENTS[sec_type]()
    trader = started_trader(contract, held=0)
    trader.check_order_margin = AsyncMock(**behaviour)

    result = run(send(trader, path, contract, action, 3, 0.5))

    assert not result.is_success() and placed_orders(trader) == []
    assert says in str(result.error)
    assert trader.check_order_margin.await_count == 1


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('held, action', [(5, 'SELL'), (-5, 'BUY')])
def test_closing_a_derivative_position_asks_for_no_preview_and_survives_one_that_would_fail(
        path, sec_type, held, action):
    from unittest.mock import AsyncMock
    contract = INSTRUMENTS[sec_type]()
    trader = started_trader(contract, held=held)
    trader.check_order_margin = AsyncMock(side_effect=RuntimeError('whatIf failed'))
    result = run(send(trader, path, contract, action, 5))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [(action, 5.0, 'MKT')]
    assert trader.check_order_margin.await_count == 0


# --------------------------------------------------------------------------
# A position in another contract of the same underlying is not a position in this one
# --------------------------------------------------------------------------

def _held_under_the_same_name(contract, units):
    """``units`` (signed) of every other instrument that carries the
    contract's symbol: for the option, the underlying stock, its second
    listing and another strike; for the future, the next contract month and
    an option on it; for the option on a future, the future and another
    strike."""
    others = same_name_as(contract)
    assert len(others) == 3 and all(other.symbol == contract.symbol for other in others)
    return [(other, units) for other in others]


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('action, elsewhere', [('SELL', 500), ('BUY', -500)])
def test_a_holding_in_another_contract_of_the_same_name_does_not_make_a_derivative_order_an_exit(
        path, sec_type, action, elsewhere):
    """500 of the underlying (and of another strike, another month) held long
    do not make the SALE of a contract that is not held a reduction, nor do
    500 short make a purchase one. The order is the opening it would be in an
    empty book: valued at its own contracts x price x multiplier, previewed
    once - and refused when nothing can authorize an opening."""
    contract = INSTRUMENTS[sec_type]()
    limit, price = _priced(sec_type, action, 'limit')

    trader = started_trader(contract, held=0, beside=_held_under_the_same_name(contract, elsewhere))
    seen = _watched(trader)
    result = run(send(trader, path, contract, action, 3, limit))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [(action, 3.0, 'LMT')]
    assert seen['position_value'] == pytest.approx(3 * price * multiplier_of(contract))
    assert seen['aggregate_position_value'] == pytest.approx(3 * price * multiplier_of(contract))
    assert trader.check_order_margin.await_count == 1

    trader = started_trader(contract, held=0, gate_enabled=False,
                            beside=_held_under_the_same_name(contract, elsewhere))
    refused = run(send(trader, path, contract, action, 3, limit))
    assert not refused.is_success() and placed_orders(trader) == []
    assert 'risk gate unavailable' in str(refused.error)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('held, action', [(5, 'SELL'), (-5, 'BUY')])
def test_a_close_is_still_a_close_beside_larger_opposite_holdings_under_the_same_name(path, sec_type, held, action):
    """Five contracts are held and a hundred times as much of every neighbour
    on the other side: summed by name the account is net the other way. The
    order still closes what is held in ITS contract, and is placed with no
    risk gate object at all."""
    contract = INSTRUMENTS[sec_type]()
    trader = started_trader(contract, held=held, gate_enabled=False,
                            beside=_held_under_the_same_name(contract, -100 * held))
    result = run(send(trader, path, contract, action, 5))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [(action, 5.0, 'MKT')]


# --------------------------------------------------------------------------
# The size cap: 10% of a 100,000 account
# --------------------------------------------------------------------------

# security type -> contracts at a price of 10.00 whose value is exactly the 10,000 cap
AT_THE_CAP = {'OPT': 10, 'FUT': 20, 'FOP': 20}


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
def test_a_derivative_at_the_size_cap_is_placed_and_one_contract_more_is_refused(path, sec_type, action):
    contract = INSTRUMENTS[sec_type]()
    contracts = AT_THE_CAP[sec_type]
    assert contracts * 10.0 * multiplier_of(contract) == 10_000

    trader = started_trader(contract, held=0, quote=(10.0, 10.0, 10.0))
    at_cap = run(send(trader, path, contract, action, contracts, 10.0))
    assert at_cap.is_success(), at_cap.error
    assert placed_orders(trader) == [(action, float(contracts), 'LMT')]

    trader = started_trader(contract, held=0, quote=(10.0, 10.0, 10.0))
    over = run(send(trader, path, contract, action, contracts + 1, 10.0))
    assert not over.is_success() and placed_orders(trader) == []
    assert 'position concentration too high' in str(over.error)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('action, side', [('BUY', 1), ('SELL', -1)],
                         ids=['buying more of a long', 'writing more of a short'])
def test_adding_to_a_derivative_position_is_judged_on_the_holding_it_makes(path, sec_type, action, side):
    """One contract under the cap is held; one more is at the cap (placed),
    two more are over it (refused) - although each ORDER alone is far below.
    A written position is added to by SELLING: the holding it makes is judged
    the same way, not as the order alone beside a short that does not count."""
    contract = INSTRUMENTS[sec_type]()
    held = side * (AT_THE_CAP[sec_type] - 1)

    trader = started_trader(contract, held=held, quote=(10.0, 10.0, 10.0))
    at_cap = run(send(trader, path, contract, action, 1, 10.0))
    assert at_cap.is_success(), at_cap.error
    assert placed_orders(trader) == [(action, 1.0, 'LMT')]

    trader = started_trader(contract, held=held, quote=(10.0, 10.0, 10.0))
    over = run(send(trader, path, contract, action, 2, 10.0))
    assert not over.is_success() and placed_orders(trader) == []
    assert 'position concentration too high' in str(over.error)


# --------------------------------------------------------------------------
# A derivative with no multiplier cannot be valued
# --------------------------------------------------------------------------

def _without_multiplier(sec_type):
    contract = INSTRUMENTS[sec_type]()
    contract.multiplier = ''
    return contract


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('limit', [None, 0.5])
def test_an_opening_derivative_with_no_multiplier_is_refused_not_valued_at_one(path, sec_type, limit):
    contract = _without_multiplier(sec_type)
    trader = started_trader(contract, held=0)
    result = run(send(trader, path, contract, 'BUY', 1, limit))
    assert not result.is_success() and placed_orders(trader) == []
    assert 'no price available to value the position' in str(result.error)


@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('approval_required', [False, True])
def test_an_amount_cannot_be_turned_into_contracts_without_a_multiplier(sec_type, approval_required, tmp_path):
    """Through the journaled Trader (the branch production takes): the sizing
    kernel's refusal comes back as a refusal, and nothing is sent."""
    from trader.messaging.trader_service_api import TraderServiceApi
    contract = _without_multiplier(sec_type)
    trader = coordinated_trader(tmp_path, contract, held=0, gate_enabled=True)
    trader.require_proposal_approval = approval_required
    result = run(TraderServiceApi(trader).place_order_simple(contract, 'BUY', 5_000.0, None, None, True, 0.0))
    assert not result.is_success() and placed_orders(trader) == []
    assert 'multiplier must be a finite number > 0' in str(result.error)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
def test_closing_a_derivative_with_no_multiplier_is_still_placed(path, sec_type):
    """An exit is never valued, so it is never refused for want of a value."""
    contract = _without_multiplier(sec_type)
    trader = started_trader(contract, held=4)
    result = run(send(trader, path, contract, 'SELL', 4))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [('SELL', 4.0, 'MKT')]


# --------------------------------------------------------------------------
# The executioner's own fallback value
# --------------------------------------------------------------------------

@pytest.mark.parametrize('contract, contracts', [(option(), 10), (future(), 20), (future_option(), 20)],
                         ids=['OPT', 'FUT', 'FOP'])
def test_a_limit_order_handed_to_the_executioner_without_a_value_is_valued_with_its_multiplier(contract, contracts):
    """``TradeExecutioner.place_order`` values a limit order itself when its
    caller passes no value. No production caller does today (the direct path
    always computes one when the order has a limit), so this is the
    executioner's own boundary: the fallback must not be the one place where a
    contract is worth a hundredth of itself."""
    def place(quantity):
        trader = started_trader(contract, held=0, quote=(10.0, 10.0, 10.0))
        seen = _watched(trader)
        order = trader.executioner.helper_create_order(
            contract, Action.BUY, trader.client.ib.tickers()[0], None, quantity, 10.0, False, 0.0, 'global')
        outcome = []

        async def go():
            observable = await trader.executioner.place_order(
                contract_order=order, condition=ExecutorCondition.SANITY_CHECK, position_value_hint=None)
            observable.subscribe(on_next=outcome.append, on_error=outcome.append)

        run(go())
        return trader, seen, outcome

    trader, seen, _ = place(contracts)
    assert seen['position_value'] == contracts * 10.0 * multiplier_of(contract) == 10_000
    assert placed_orders(trader) == [('BUY', float(contracts), 'LMT')]

    trader, seen, outcome = place(contracts + 1)
    assert placed_orders(trader) == []
    assert 'position concentration too high' in str(outcome[0])
