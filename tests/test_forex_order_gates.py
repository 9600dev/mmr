"""A currency-pair order at the real gates: the figures of the assessment's probes.

No test placed an order on a CASH contract before this wave. The universal
statements are in ``tests/invariants/test_gates_by_security_type.py``; this
file is the examples behind them, each with its numbers and with the REASON a
refusal gives:

  * what bounds a forex open under the shipped defaults (today: nothing in
    MMR - pinned by name, and stated the other way as a decision-needed
    xfail in the invariants file);
  * which gates a flat pair does meet, and what each one says;
  * that an order which ADDS to a pair position already held meets the same
    gates, and says the same;
  * which it does not meet today - the documented exemption, pinned by name
    as today's answer to the owner's decision 18;
  * that a position in ANOTHER pair with the same base currency (EUR.USD
    beside EUR.GBP) is not a position in this one, in either direction;
  * that an order for MORE than the pair position is two things - a reduction
    of what is held, which nothing refuses, and an opening of the rest, which
    meets every gate a flat pair meets (and is valued by the tier as the rest
    alone);
  * that the approver tier values a pair through its QUOTE currency;
  * that "held" for a pair is IB's position in that pair - both directions of
    which need an owner decision (decision 18) and are written here as strict
    xfails of the alternative reading;
  * the amount-sized twin of the proposal gate at a rate that is not 1.

The pair is EUR.GBP on a USD account (GBP = 1.25 USD), quoted 0.8599 / 0.8601
with no last trade.
"""
from types import SimpleNamespace

import pytest
from ib_async import Forex

from non_stock_harness import (
    FX_TO_BASE, GATE_STATES, broker_drops_the_first_order, floor_value, pair, placed_orders, run, same_name_as, send,
    started_trader, stock,
)
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader a test built)
from non_stock_harness import one_calendar_day  # noqa: F401  (autouse: "today" does not change during a test)
from trader.messaging.trader_service_api import TraderServiceApi

PATHS = ('direct', 'expressive')
BID, ASK = 0.8599, 0.8601
# The examples of a gate's REASON and of the tier's valuation send 20,000 to
# 50,000 units: 21,500 to 53,750 USD. On the harness's usual 100,000 account an
# order of that size is placed only because a pair is exempt from the size cap
# - and none of those examples is about size. They run on an account where the
# order is 2% to 5% of it, so that what they state does not rest on the
# exemption (owner decision 18); the pins of the exemption itself, named
# `today`, keep the usual account.
LARGE_ACCOUNT = 1_000_000


# --------------------------------------------------------------------------
# What bounds the size today
# --------------------------------------------------------------------------

@pytest.mark.parametrize('path', PATHS)
def test_today_a_pair_open_500_times_the_account_is_placed_and_no_margin_preview_is_asked_for(path):
    """Pin of today's behaviour (owner decision 18). SELL 5,000,000 EUR on a
    10,000 account under the default limits: placed, with no whatIf."""
    contract = pair()
    trader = started_trader(contract, held=0, portfolio_value=10_000)
    result = run(send(trader, path, contract, 'SELL', 5_000_000))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [('SELL', 5_000_000.0, 'MKT')]
    assert trader.check_order_margin.await_count == 0


@pytest.mark.parametrize('path', PATHS)
def test_the_same_notional_in_a_stock_is_refused_for_size(path):
    shares = 537_500                                         # x 10.00 = the pair order's 5,375,000 USD
    trader = started_trader(stock(), held=0, portfolio_value=10_000)
    trader.check_order_margin.return_value = {'initMarginAfter': 100.0, 'equityWithLoanAfter': 10_000.0}
    result = run(send(trader, path, stock(), 'SELL', shares))
    assert not result.is_success() and placed_orders(trader) == []
    assert 'concentration' in str(result.error)


def test_today_a_pair_open_spends_the_turnover_budget_it_is_itself_exempt_from():
    """Pin of today's behaviour, reported as a finding. With a daily turnover
    cap of 12,000 a 21,502.50 pair open is placed (CASH is exempt from the cap)
    - and its notional is then counted against the account's budget, so a 100
    USD stock open that follows is refused for turnover."""
    contract = pair()
    trader = started_trader(contract, held=0, portfolio_value=1_000_000)
    trader.risk_gate.limits.max_daily_open_notional = 12_000.0
    assert run(send(trader, 'direct', contract, 'BUY', 20_000)).is_success()

    share = stock()
    quote = SimpleNamespace(contract=share, bid=9.98, ask=10.02, last=10.0, close=10.0)
    trader.contracts[share.conId] = share
    trader.client.ib.tickers = lambda: [quote]
    trader.client.get_snapshot.return_value = quote
    after = run(send(trader, 'direct', share, 'BUY', 10))
    assert not after.is_success()
    assert 'daily account turnover cap: $21,502 opened today + $100 this order > $12,000' in str(after.error)
    assert placed_orders(trader) == [('BUY', 20_000.0, 'MKT')]


# --------------------------------------------------------------------------
# The gates a flat pair does meet, and what each says
# --------------------------------------------------------------------------

SAYS = {
    'no risk gate object': 'risk gate unavailable',
    'trading filter denies the type': 'sec_type CASH is denied',
    'daily PnL unreadable': 'daily PnL could not be read',
    'daily loss limit hit': 'daily loss limit exceeded',
    'open-order limit hit': 'max open orders exceeded',
    'approver tier above the threshold, no key': 'exceeds the approver threshold',
}


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
@pytest.mark.parametrize('state', sorted(SAYS))
def test_an_open_on_a_flat_pair_is_refused_and_the_refusal_names_the_gate(state, action, path):
    contract = pair()
    trader = started_trader(contract, held=0, portfolio_value=LARGE_ACCOUNT)
    GATE_STATES[state](trader, contract, floor_value(contract, 20_000))
    result = run(send(trader, path, contract, action, 20_000))
    assert not result.is_success() and placed_orders(trader) == []
    assert SAYS[state] in str(result.error)


@pytest.mark.parametrize('path, says', [('direct', 'require_proposal_approval is true'),
                                        ('expressive', 'an approved proposal ID is required')])
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
def test_with_approval_required_an_open_on_a_flat_pair_needs_a_proposal(path, says, action):
    contract = pair()
    trader = started_trader(contract, held=0)
    trader.require_proposal_approval = True
    result = run(send(trader, path, contract, action, 20_000))
    assert not result.is_success() and placed_orders(trader) == []
    assert says in str(result.error)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('held, action', [(20_000, 'SELL'), (-20_000, 'BUY')])
def test_a_reduction_of_a_pair_position_is_placed_with_no_gate_object_and_approval_required(path, held, action):
    contract = pair()
    trader = started_trader(contract, held=held, gate_enabled=False)
    trader.require_proposal_approval = True
    result = run(send(trader, path, contract, action, 20_000))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT')]


# --------------------------------------------------------------------------
# An order that ADDS to a pair position meets the same gates
# --------------------------------------------------------------------------

ADDING = [(20_000, 'BUY'), (-20_000, 'SELL')]            # held, the side of an order for 20,000 MORE


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('held, action', ADDING)
@pytest.mark.parametrize('state', sorted(SAYS))
def test_an_order_that_adds_to_a_pair_position_is_refused_by_each_gate_a_flat_pair_meets(
        state, held, action, path):
    """20,000 EUR.GBP are held and 20,000 more are ordered on the same side.
    Nothing is reduced: it is an opening order, as the first one was, and a
    position already held is no authorization to enlarge it."""
    contract = pair()
    trader = started_trader(contract, held=held, portfolio_value=LARGE_ACCOUNT)
    GATE_STATES[state](trader, contract, floor_value(contract, 20_000))
    result = run(send(trader, path, contract, action, 20_000))
    assert not result.is_success() and placed_orders(trader) == []
    assert SAYS[state] in str(result.error)


@pytest.mark.parametrize('path, says', [('direct', 'require_proposal_approval is true'),
                                        ('expressive', 'an approved proposal ID is required')])
@pytest.mark.parametrize('held, action', ADDING)
def test_with_approval_required_an_order_that_adds_to_a_pair_position_needs_a_proposal(path, says, held, action):
    contract = pair()
    trader = started_trader(contract, held=held)
    trader.require_proposal_approval = True
    result = run(send(trader, path, contract, action, 20_000))
    assert not result.is_success() and placed_orders(trader) == []
    assert says in str(result.error)


# --------------------------------------------------------------------------
# The gates a flat pair does NOT meet today (owner decision 18)
# --------------------------------------------------------------------------

# Each of these refuses an opening order in a stock, an option or a future.
EXEMPT_TODAY = [
    'margin preview raises', 'margin preview is empty', 'margin preview over the leverage limit',
    'margin preview under the cushion', 'size cap exceeded', 'daily turnover cap spent',
    'account value unreadable', 'no quote',
]


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
@pytest.mark.parametrize('state', EXEMPT_TODAY)
def test_today_an_open_on_a_flat_pair_is_placed_in_the_states_a_pair_is_exempt_from(state, action, path):
    """Pin of today's behaviour (owner decision 18), by name: a pair is not
    margin-previewed, not size-capped and not counted against the turnover
    cap, so it needs neither the account's value nor a price to be admitted.
    This is the documented exemption ("a known gap, not a judgement").
    Whether forex stays unbounded is the owner's to decide; a pin of today's
    answer belongs among the examples, where changing it is an ordinary edit
    and not a revision of the invariants."""
    contract = pair()
    for limit in (None, round(ASK * 1.01, 4) if action == 'BUY' else round(BID * 0.99, 4)):
        trader = started_trader(contract, held=0)
        GATE_STATES[state](trader, contract, floor_value(contract, 20_000, limit))
        result = run(send(trader, path, contract, action, 20_000, limit))
        assert result.is_success(), result.error
        assert placed_orders(trader) == [(action, 20_000.0, 'MKT' if limit is None else 'LMT')]
        assert trader.check_order_margin.await_count == 0          # the preview is not even asked for


# --------------------------------------------------------------------------
# Another pair with the same base currency is another instrument
# --------------------------------------------------------------------------

@pytest.mark.parametrize('path, says', [('direct', 'require_proposal_approval is true'),
                                        ('expressive', 'an approved proposal ID is required')])
@pytest.mark.parametrize('action, in_dollars', [('SELL', 50_000), ('BUY', -50_000)])
def test_a_position_in_eur_usd_does_not_make_an_order_in_eur_gbp_an_exit(path, says, action, in_dollars):
    """EUR.USD and EUR.GBP are both `EUR` to everything that reads a symbol;
    only the conId tells them apart. 50,000 EUR.USD held long does not make a
    sale of EUR.GBP a reduction, nor a short position a purchase: nothing is
    held in EUR.GBP, so the order opens and needs its proposal."""
    contract = pair()
    eur_usd, = same_name_as(contract)
    assert (eur_usd.symbol, eur_usd.currency, eur_usd.secType) == ('EUR', 'USD', 'CASH')
    trader = started_trader(contract, held=0, beside=[(eur_usd, in_dollars)])
    trader.require_proposal_approval = True
    result = run(send(trader, path, contract, action, 20_000))
    assert not result.is_success() and placed_orders(trader) == []
    assert says in str(result.error)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('action, in_dollars', [('SELL', 50_000), ('BUY', -50_000)])
def test_with_no_risk_gate_object_a_position_in_eur_usd_admits_nothing_in_eur_gbp(path, action, in_dollars):
    contract = pair()
    eur_usd, = same_name_as(contract)
    trader = started_trader(contract, held=0, gate_enabled=False, beside=[(eur_usd, in_dollars)])
    result = run(send(trader, path, contract, action, 20_000))
    assert not result.is_success() and placed_orders(trader) == []
    assert 'risk gate unavailable' in str(result.error)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('held, action', [(20_000, 'SELL'), (-20_000, 'BUY')])
def test_a_reduction_of_eur_gbp_is_placed_beside_a_larger_opposite_position_in_eur_usd(path, held, action):
    """The other way round: 20,000 EUR.GBP are held and five times as much
    EUR.USD on the other side. Summed by name the account is net the other
    way; the order still reduces what is held in ITS pair, and is placed with
    no gate object and approval required."""
    contract = pair()
    eur_usd, = same_name_as(contract)
    trader = started_trader(contract, held=held, gate_enabled=False, beside=[(eur_usd, -5 * held)])
    trader.require_proposal_approval = True
    result = run(send(trader, path, contract, action, 20_000))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT')]


# --------------------------------------------------------------------------
# The approver tier: a pair is valued through its quote currency, in USD
# --------------------------------------------------------------------------

def _tier(threshold, held=0):
    contract = pair()
    trader = started_trader(contract, held=held, portfolio_value=LARGE_ACCOUNT)
    trader.approver_required_above_usd = threshold
    trader.approver_key = 'held-by-the-approver-only'
    return contract, trader


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('action, price', [('SELL', BID), ('BUY', ASK)])
def test_the_tier_values_a_pair_at_units_times_price_times_the_quote_currency_s_rate(path, action, price):
    """20,000 EUR at 0.8599 GBP = 17,198 GBP = 21,497.50 USD; a BUY is valued
    at the ask. One dollar under that the tier refuses; one over, it does not."""
    notional = 20_000 * price * FX_TO_BASE['GBP']
    assert round(notional, 2) == {'SELL': 21_497.50, 'BUY': 21_502.50}[action]

    contract, trader = _tier(notional - 1)
    refused = run(send(trader, path, contract, action, 20_000))
    assert not refused.is_success() and placed_orders(trader) == []
    assert f'${notional:,.2f}' in str(refused.error)

    contract, trader = _tier(notional + 1)
    placed = run(send(trader, path, contract, action, 20_000))
    assert placed.is_success(), placed.error
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT')]


@pytest.mark.parametrize('path', PATHS)
def test_the_right_key_admits_a_pair_open_above_the_threshold_and_a_wrong_one_does_not(path):
    contract, trader = _tier(1_000.0)
    wrong = run(send(trader, path, contract, 'SELL', 20_000, approver_key='not-the-key'))
    assert not wrong.is_success() and placed_orders(trader) == []
    right = run(send(trader, path, contract, 'SELL', 20_000, approver_key='held-by-the-approver-only'))
    assert right.is_success(), right.error
    assert placed_orders(trader) == [('SELL', 20_000.0, 'MKT')]


@pytest.mark.parametrize('path', PATHS)
def test_the_tier_refuses_a_pair_whose_quote_currency_has_no_rate(path):
    """EUR.JPY on an account with no JPY rate: the notional cannot be put in
    USD, and an unvalued open is refused, not waved through."""
    contract = Forex('EURJPY', conId=14321016)
    trader = started_trader(contract, held=0, quote=(170.10, 170.14, float('nan')))
    trader.approver_required_above_usd = 1_000.0
    trader.approver_key = 'held-by-the-approver-only'
    result = run(send(trader, path, contract, 'BUY', 20_000))
    assert not result.is_success() and placed_orders(trader) == []
    assert 'could not be valued' in str(result.error)


# --------------------------------------------------------------------------
# An order for more than the pair position: a reduction, and an opening of the rest
# --------------------------------------------------------------------------
#
# 20,000 EUR.GBP are held and 50,000 are ordered the other way: 20,000 close
# the position, 30,000 open one on the other side. An exit is "any order
# against the position, whatever its size" - so an order that is all exit by
# its label would open 30,000 that no gate ever saw. The server splits it:
# the reduction goes first and nothing refuses it, the rest is an opening.

CROSSINGS = [(20_000, 'SELL'), (-20_000, 'BUY')]        # held, the side of an order for 50,000


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('held, action', CROSSINGS)
@pytest.mark.parametrize('state', sorted(SAYS))
def test_the_rest_of_an_order_that_crosses_a_pair_position_is_refused_by_each_gate_a_flat_pair_meets(
        state, held, action, path):
    """The position is closed in every one of these states; the 30,000 that
    would open the other way are not placed, and the answer says both - that
    the order was placed in part, and which gate refused the rest."""
    contract = pair()
    trader = started_trader(contract, held=held, portfolio_value=LARGE_ACCOUNT)
    GATE_STATES[state](trader, contract, floor_value(contract, 30_000))
    result = run(send(trader, path, contract, action, 50_000))
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT')]
    assert 'PARTIAL' in str(result.error) and SAYS[state] in str(result.error)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('held, action', CROSSINGS)
def test_with_approval_required_an_order_that_crosses_a_pair_position_closes_it_and_opens_nothing(
        path, held, action):
    contract = pair()
    trader = started_trader(contract, held=held)
    trader.require_proposal_approval = True
    result = run(send(trader, path, contract, action, 50_000))
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT')]
    assert 'PARTIAL' in str(result.error) and 'requires an approved proposal' in str(result.error)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('held, action, price', [(20_000, 'SELL', BID), (-20_000, 'BUY', ASK)])
def test_the_tier_values_the_rest_of_a_crossing_pair_order_and_not_the_part_that_closes(path, held, action, price):
    """The tier is the only value check that reaches a pair, and what it has
    to judge is the 30,000 that open: 30,000 x 0.8599 GBP = 25,797 GBP =
    32,246.25 USD for the sale (a purchase is valued at the ask). One dollar
    under that it refuses them; one over, it does not - although the whole
    order is worth 53,743.75 and the part that closes 21,497.50. The 20,000
    that close the position are placed either way."""
    rest = 30_000 * price * FX_TO_BASE['GBP']
    assert round(rest, 2) == {'SELL': 32_246.25, 'BUY': 32_253.75}[action]

    contract, trader = _tier(rest - 1, held=held)
    refused = run(send(trader, path, contract, action, 50_000))
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT')]
    assert 'PARTIAL' in str(refused.error) and f'${rest:,.2f}' in str(refused.error)

    contract, trader = _tier(rest + 1, held=held)
    placed = run(send(trader, path, contract, action, 50_000))
    assert placed.is_success(), placed.error
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT'), (action, 30_000.0, 'MKT')]


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('held, action', CROSSINGS)
def test_the_right_key_admits_the_rest_of_a_crossing_pair_order_and_a_wrong_one_only_the_reduction(
        path, held, action):
    contract, trader = _tier(1_000.0, held=held)
    wrong = run(send(trader, path, contract, action, 50_000, approver_key='not-the-key'))
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT')]
    assert 'PARTIAL' in str(wrong.error) and 'exceeds the approver threshold' in str(wrong.error)

    contract, trader = _tier(1_000.0, held=held)
    right = run(send(trader, path, contract, action, 50_000, approver_key='held-by-the-approver-only'))
    assert right.is_success(), right.error
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT'), (action, 30_000.0, 'MKT')]


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('held, action', CROSSINGS)
@pytest.mark.parametrize('state', EXEMPT_TODAY)
def test_today_the_rest_of_a_crossing_pair_order_is_placed_in_the_states_a_pair_is_exempt_from(
        state, held, action, path):
    """Pin of today's behaviour (owner decision 18), by name: the 30,000 that
    open are an opening order in a pair, and a pair is exempt from the margin
    preview, the size cap and the turnover cap. Both halves are placed, the
    reduction first, and no preview is asked for either."""
    contract = pair()
    trader = started_trader(contract, held=held)
    GATE_STATES[state](trader, contract, floor_value(contract, 30_000))
    result = run(send(trader, path, contract, action, 50_000))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT'), (action, 30_000.0, 'MKT')]
    assert trader.check_order_margin.await_count == 0


@pytest.mark.parametrize('path, says', [('direct', 'did not return a receipt'),
                                        ('expressive', 'opening remainder of 30000 was NOT attempted')])
@pytest.mark.parametrize('held, action', CROSSINGS)
def test_when_the_broker_does_not_take_the_reduction_of_a_crossing_pair_order_the_rest_is_not_sent(
        path, says, held, action):
    """Nothing refuses the 30,000 that open - they would be placed behind the
    20,000 that close. Here the link drops under the first order. The rest is
    never handed to the broker: an opening is not what is left of an order
    whose close did not go out. The answer is UNKNOWN, and it is not PARTIAL,
    which would say the reduction is working."""
    contract = pair()
    trader = started_trader(contract, held=held)
    handed = broker_drops_the_first_order(trader)

    result = run(send(trader, path, contract, action, 50_000))

    assert handed == [(action, 20_000.0, 'MKT')]
    assert placed_orders(trader) == []
    assert not result.is_success()
    assert 'UNKNOWN' in str(result.error) and says in str(result.error)
    assert 'PARTIAL' not in str(result.error)


# --------------------------------------------------------------------------
# An amount is in the ACCOUNT's currency: the proposal gate's own sizing
# --------------------------------------------------------------------------

def _amount_order(trader, action, amount):
    return run(TraderServiceApi(trader).place_order_simple(pair(), action, amount, None, None, True, 0.0))


@pytest.mark.parametrize('held, action, price', [(20_000, 'SELL', BID), (-20_000, 'BUY', ASK)])
def test_with_approval_required_an_amount_is_sized_through_the_quote_currency_s_rate(held, action, price):
    """1,000 USD is 800 GBP, and 800 GBP is 930 EUR at either side of this
    quote. Sized without the rate it would be 1,162 - a different order."""
    trader = started_trader(pair(), held=held, gate_enabled=False)
    trader.require_proposal_approval = True
    result = _amount_order(trader, action, 1_000.0)
    assert result.is_success(), result.error
    assert int(1_000.0 / FX_TO_BASE['GBP'] / price) == 930
    assert placed_orders(trader) == [(action, 930.0, 'MKT')]


def test_the_same_amount_without_the_approval_requirement_is_the_same_order():
    trader = started_trader(pair(), held=0)
    result = _amount_order(trader, 'BUY', 1_000.0)
    assert result.is_success(), result.error
    assert placed_orders(trader) == [('BUY', 930.0, 'MKT')]


def test_with_approval_required_an_amount_on_a_flat_pair_is_an_open_and_is_refused():
    trader = started_trader(pair(), held=0)
    trader.require_proposal_approval = True
    result = _amount_order(trader, 'BUY', 1_000.0)
    assert not result.is_success() and placed_orders(trader) == []
    assert 'require_proposal_approval is true' in str(result.error)


@pytest.mark.parametrize('approval', [True, False])
def test_an_amount_in_a_pair_whose_quote_currency_has_no_rate_is_refused(approval):
    contract = Forex('EURJPY', conId=14321016)
    trader = started_trader(contract, held=20_000, quote=(170.10, 170.14, float('nan')))
    trader.require_proposal_approval = approval
    result = run(TraderServiceApi(trader).place_order_simple(contract, 'SELL', 1_000.0, None, None, True, 0.0))
    assert not result.is_success() and placed_orders(trader) == []
    assert 'FX rate unavailable' in str(result.error)


# --------------------------------------------------------------------------
# What "reduces exposure" means for a pair (owner decision 18)
# --------------------------------------------------------------------------

def _with_cash(trader, **balances):
    """Add the per-currency cash ledger IB reports beside the account values."""
    rows = trader.client.ib.accountValues()
    ledger = [SimpleNamespace(tag='$LEDGER-CashBalance', currency=currency, account=trader.ib_account,
                              value=str(amount)) for currency, amount in balances.items()]
    trader.client.ib.accountValues = lambda: rows + ledger
    return trader


@pytest.mark.xfail(strict=True, reason='decision needed: 18 - "held" for a pair is IB\'s position in the pair, '
                                       'not the currency balance: a SELL against a pair position whose currency '
                                       'has been spent is exit-class and meets no gate')
@pytest.mark.parametrize('path', PATHS)
def test_a_sale_against_a_pair_position_whose_currency_was_spent_is_gated_as_an_open(path):
    """EUR was bought as EUR.GBP and then spent on European stock: IB still
    shows +20,000 in the pair, the account holds no EUR. Selling 20,000 EUR
    now creates a short EUR balance - new exposure - and with no risk gate
    object at all nothing that opens exposure may be placed."""
    contract = pair()
    trader = _with_cash(started_trader(contract, held=20_000, gate_enabled=False), EUR=0.0, GBP=0.0, USD=10_000.0)
    result = run(send(trader, path, contract, 'SELL', 20_000))
    assert not result.is_success() and placed_orders(trader) == []


@pytest.mark.xfail(strict=True, reason='decision needed: 18 - converting a balance the account really holds is '
                                       'an open when IB shows no position in that pair, and is refused until '
                                       'proposed')
@pytest.mark.parametrize('path', PATHS)
def test_converting_a_balance_the_account_holds_is_not_refused_as_an_open(path):
    """50,000 EUR sits in the account (the proceeds of a stock sale), never
    traded as EUR.GBP. Converting 20,000 of it to GBP reduces the account's
    foreign exposure; it is refused for want of a proposal."""
    contract = pair()
    trader = _with_cash(started_trader(contract, held=0), EUR=50_000.0, GBP=0.0, USD=10_000.0)
    trader.require_proposal_approval = True
    result = run(send(trader, path, contract, 'SELL', 20_000))
    assert result.is_success(), result.error
    assert placed_orders(trader) == [('SELL', 20_000.0, 'MKT')]
