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
    GATE_STATES, INSTRUMENTS, QUOTES, broker_drops_the_first_order, coordinated_trader, floor_value, future,
    future_option, multiplier_of, option, placed_orders, run, same_name_as, send, started_trader,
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
# An order for more than is held on the other side: a reduction, and an opening of the rest
# --------------------------------------------------------------------------
#
# Three contracts are held and five are ordered the other way. Three close the
# position; two open a new one on the other side - for a SELL that is two
# contracts WRITTEN. An order is an exit whatever its size, so labelled as one
# thing this would be five contracts past every gate. The server splits it.

CROSSINGS = [(3, 'SELL'), (-3, 'BUY')]          # held, the side of an order for 5


def _every_question(trader):
    """Record every question the risk gate is asked, without changing its answers."""
    asked = []
    evaluate = trader.risk_gate.evaluate

    def recording(**kwargs):
        asked.append(kwargs)
        return evaluate(**kwargs)

    trader.risk_gate.evaluate = recording
    return asked


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('held, action', CROSSINGS)
@pytest.mark.parametrize('limit_kind', ['market', 'limit'])
def test_the_rest_of_a_crossing_derivative_order_is_valued_and_previewed_as_the_rest_alone(
        path, sec_type, held, action, limit_kind):
    """The three that close are placed first and judged by nothing. The two
    that open are judged once, as the two they are: two contracts x price x
    multiplier at the size check, two contracts at the margin preview - not
    the five that were ordered, and not nothing."""
    contract = INSTRUMENTS[sec_type]()
    limit, price = _priced(sec_type, action, limit_kind)
    trader = started_trader(contract, held=held)
    asked = _every_question(trader)

    result = run(send(trader, path, contract, action, 5, limit))

    assert result.is_success(), result.error
    kind = 'MKT' if limit is None else 'LMT'
    assert placed_orders(trader) == [(action, 3.0, kind), (action, 2.0, kind)]
    question, = asked
    assert question['position_value'] == pytest.approx(2 * price * multiplier_of(contract))
    assert question['aggregate_position_value'] == pytest.approx(2 * price * multiplier_of(contract))
    assert question['sec_type'] == sec_type
    previewed, = trader.check_order_margin.await_args_list
    asked_contract, asked_order = previewed.args
    assert asked_contract.conId == contract.conId
    assert (asked_order.action, float(asked_order.totalQuantity)) == (action, 2.0)


# gate state -> what the answer says about the two contracts it did not place
THE_REST_IS_REFUSED = {
    'no risk gate object': 'risk gate unavailable',
    'trading filter denies the type': 'is denied',
    'margin preview raises': 'margin impact could not be computed',
    'margin preview over the leverage limit': 'post-trade leverage 2.50x exceeds limit 1.00x',
    'size cap exceeded': 'position concentration too high',
    'approver tier above the threshold, no key': 'exceeds the approver threshold',
    'proposal approval required': 'requires an approved proposal',
}


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('held, action', CROSSINGS)
@pytest.mark.parametrize('state', sorted(THE_REST_IS_REFUSED))
def test_a_crossing_derivative_order_closes_the_position_and_opens_nothing_that_a_gate_refuses(
        path, sec_type, held, action, state):
    """Whatever is wrong with the account, the order or the policy, the three
    that are held are closed. The two that would open are not placed, and the
    answer says both things: that the order was placed in part, and why the
    rest was not."""
    contract = INSTRUMENTS[sec_type]()
    trader = started_trader(contract, held=held)
    GATE_STATES[state](trader, contract, floor_value(contract, 2))

    result = run(send(trader, path, contract, action, 5))

    assert placed_orders(trader) == [(action, 3.0, 'MKT')]
    assert 'PARTIAL' in str(result.error) and THE_REST_IS_REFUSED[state] in str(result.error)
    # ... and in the form the callers read: the direct path's answer carries
    # the two halves beside the order it placed, the expressive path's in place of it
    halves = result.execution_outcome if path == 'direct' else result.obj
    assert halves['reduction'] == {'status': 'SUBMITTED', 'quantity': 3.0,
                                   'order_ids': [trader.placed[0].order.orderId]}
    assert (halves['opening']['status'], halves['opening']['quantity']) == ('REJECTED', 2.0)
    assert THE_REST_IS_REFUSED[state] in str(halves['opening']['error'])


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('held, action', CROSSINGS)
def test_the_part_of_a_crossing_derivative_order_that_closes_asks_for_no_preview(path, sec_type, held, action):
    """With the preview failing, the only order placed is the reduction, and
    the one preview that was asked for was about the two contracts that open."""
    from unittest.mock import AsyncMock
    contract = INSTRUMENTS[sec_type]()
    trader = started_trader(contract, held=held)
    trader.check_order_margin = AsyncMock(side_effect=RuntimeError('whatIf failed'))

    run(send(trader, path, contract, action, 5))

    assert placed_orders(trader) == [(action, 3.0, 'MKT')]
    previewed, = trader.check_order_margin.await_args_list
    assert (previewed.args[1].action, float(previewed.args[1].totalQuantity)) == (action, 2.0)


@pytest.mark.parametrize('path, says', [('direct', 'did not return a receipt'),
                                        ('expressive', 'opening remainder of 2 was NOT attempted')])
@pytest.mark.parametrize('sec_type', DERIVATIVES)
@pytest.mark.parametrize('held, action', CROSSINGS)
def test_when_the_broker_does_not_take_the_part_that_closes_the_part_that_opens_is_not_sent(
        path, says, sec_type, held, action):
    """Every check passes, so the two that open WOULD be placed - behind the
    three that close. Here the link drops under the first order and no
    receipt comes back. Nothing is opened on top of a close whose fate is not
    known: the broker is handed the reduction and nothing after it, and the
    answer is UNKNOWN - not PARTIAL, which would say the reduction is working."""
    contract = INSTRUMENTS[sec_type]()
    trader = started_trader(contract, held=held)
    handed = broker_drops_the_first_order(trader)

    result = run(send(trader, path, contract, action, 5))

    assert handed == [(action, 3.0, 'MKT')]
    assert placed_orders(trader) == []
    assert not result.is_success()
    assert 'UNKNOWN' in str(result.error) and says in str(result.error)
    assert 'PARTIAL' not in str(result.error)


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
