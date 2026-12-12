"""`mmr buy X --amount N`: an amount is in the ACCOUNT's currency.

The live account is CAD-based and trades USD and AUD names, so a direct
``--amount`` order always crosses a currency: the amount is divided by the
base-per-instrument FX rate, then by the price (and the multiplier), and
floored to whole shares. Two implementations of that first division exist -
``Trader._place_order_simple`` and, when ``require_proposal_approval`` is on,
``TraderServiceApi.place_order_simple`` - and before this file neither was
executed at a rate other than 1.0: the trading-runtime lines by no test at
all, the RPC twin only in a USD account. Multiplying instead of dividing,
skipping the conversion and reading a missing rate as 1 all passed.

At 1 USD = 1.40 CAD the three differ by a wide margin:

    1,420 CAD on a USD stock offered at 10.10
        divided by the rate:   1,014.29 USD  ->  100 shares      (right)
        multiplied:            1,988.00 USD  ->  196 shares
        not converted:         1,420.00 USD  ->  140 shares

Everything runs through the real RPC handler, intent journal, executioner
sizing (``whole_shares_for_notional``), gates and chokepoint.
"""

import asyncio
import pathlib
import tempfile
from fractions import Fraction
from unittest.mock import AsyncMock

import pytest
from hypothesis import HealthCheck, event, example, given, settings, strategies as st
from ib_async import Stock

from gate_money_fixtures import (
    base_stock, close_trader, dark, direct_order, money_trader, option, orphan_stock, placed,
    quote, second_stock, sent, stock,
)

NO_RATE = 'Cannot size base-currency amount: FX rate unavailable'


def euro_stock():
    return Stock('EURO', 'SMART', 'EUR', conId=500)


@pytest.fixture
def desk(tmp_path):
    made = []

    def make(approval=False, **kwargs):
        kwargs.setdefault('net_liquidation', 10_000_000.0)       # the cap is not the subject here
        kwargs.setdefault('rates', {'USD': 1.40, 'EUR': 1.50})
        kwargs.setdefault('quotes', {})
        kwargs['quotes'].setdefault(500, quote(euro_stock()))
        trader = money_trader(tmp_path / f'desk{len(made)}', **kwargs)
        trader.require_proposal_approval = approval
        made.append(trader)
        return trader

    yield make
    for trader in made:
        close_trader(trader)


# ---------------------------------------------------------------------------
# An amount buys what it buys at the account's rate
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'action', 'amount', 'shares'), [
    pytest.param(stock, 'BUY', 1420.0, 100, id='usd-stock-buy-at-the-ask'),       # 1,014.29 USD / 10.10
    pytest.param(stock, 'SELL', 1420.0, 102, id='usd-stock-short-at-the-bid'),    # 1,014.29 USD /  9.90
    pytest.param(option, 'BUY', 2900.0, 4, id='usd-option-x100'),                 # 2,071.43 USD / 510
    pytest.param(euro_stock, 'BUY', 1530.0, 100, id='eur-stock'),                 # 1,020.00 EUR / 10.10
    pytest.param(base_stock, 'BUY', 1420.0, 100, id='base-currency-stock'),       # 1,420.00 CAD / 14.10
    pytest.param(stock, 'BUY', 14.14, 1, id='exactly-one-share'),                 # 10.10 USD
])
async def test_an_amount_is_converted_from_the_base_currency_and_floored(
        desk, instrument, action, amount, shares):
    trader = desk()
    result = await direct_order(trader, instrument(), action, None, amount=amount)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, float(shares), 'MKT', None)]


@pytest.mark.asyncio
async def test_an_amount_with_a_limit_price_is_still_sized_at_the_quote(desk):
    trader = desk()
    result = await direct_order(trader, stock(), 'BUY', None, 9.00, amount=1420.0)
    assert result.is_success(), result.error
    assert placed(trader) == [('BUY', 100.0, 'LMT', 9.00)]


@pytest.mark.asyncio
@pytest.mark.parametrize('approval', [False, True])
async def test_a_reduction_sized_by_amount_is_converted_the_same_way_under_either_policy(desk, approval):
    """With ``require_proposal_approval`` on, the RPC layer sizes the amount
    itself (it has to know the quantity to tell a close from an open) - the
    second implementation of the conversion. 1,420 CAD of a 500-share long at
    a 9.90 bid is 102 shares either way."""
    trader = desk(approval=approval, positions=[(stock(), 500)])
    result = await direct_order(trader, stock(), 'SELL', None, amount=1420.0)
    assert result.is_success(), result.error
    assert sent(trader) == [('SELL', 102.0)]


@pytest.mark.asyncio
async def test_under_approval_an_opening_amount_is_sized_before_it_is_refused(desk):
    """The quantity the proposal gate judges is the converted one (100), not
    196 or 140 - then the open is refused, as every direct open is."""
    trader = desk(approval=True)
    judged = []
    real = trader.split_for_order
    trader.split_for_order = lambda contract, action, quantity: (
        judged.append((action, quantity)), real(contract, action, quantity))[1]
    result = await direct_order(trader, stock(), 'BUY', None, amount=1420.0)
    assert judged == [('BUY', 100.0)]
    assert not result.is_success() and 'require_proposal_approval' in result.error
    assert trader.placed == []


# ---------------------------------------------------------------------------
# An amount sent with a limit price, under either policy
# ---------------------------------------------------------------------------
#
# `mmr sell X --amount N --limit P`. The limit is the price on the order; the
# AMOUNT is still an amount in the account's currency, converted at the
# account's rate and sized at the quote (what the order trades against), not
# at the limit. Both implementations of the conversion see such an order, and
# until a review (2026-12-10) the RPC twin - the one that runs when
# ``require_proposal_approval`` is on - was never run with a limit: "not
# converted when a limit price is given" passed every test in the package.
#
# These are REDUCTIONS, because under that policy a direct opening is refused
# whatever its size. Each expected count is written out beside the counts the
# wrong conversions give; no two of them agree.
#
#     1,420 CAD of a USD stock bid at 9.90, sold with a limit of 9.00
#         divided by the rate, at the bid:     1,014.29 USD / 9.90  ->  102   (right)
#         not converted:                       1,420.00 USD / 9.90  ->  143
#         multiplied:                          1,988.00 USD / 9.90  ->  200
#         converted, sized at the limit:       1,014.29 USD / 9.00  ->  112
#         converted at the dollar rate, for a stock that is not in dollars
#                                              (the EUR and CAD rows: 110 for 103, 72 for 102)

# (instrument, position, action, amount in CAD, limit, shares)
AMOUNTS_OF_A_POSITION = [
    pytest.param(stock, 500, 'SELL', 1420.0, 9.00, 102, id='usd-stock-sell-limit-below-the-bid'),      # 1,014.29 USD / 9.90
    pytest.param(stock, 500, 'SELL', 1420.0, 12.00, 102, id='usd-stock-sell-limit-above-the-bid'),     # the limit does not size it
    pytest.param(stock, -500, 'BUY', 1420.0, 11.00, 100, id='usd-stock-cover-limit-above-the-ask'),    # 1,014.29 USD / 10.10 (not 140, 196, 92)
    pytest.param(stock, -500, 'BUY', 1420.0, 9.00, 100, id='usd-stock-cover-limit-below-the-ask'),
    pytest.param(option, 50, 'SELL', 2900.0, 4.00, 4, id='usd-option-x100-limit'),                     # 2,071.43 USD / 490 (not 5, 8)
    pytest.param(euro_stock, 500, 'SELL', 1530.0, 9.00, 103, id='eur-stock-limit'),                    # 1,020.00 EUR / 9.90 (not 154, 231, 110)
    pytest.param(base_stock, 500, 'SELL', 1420.0, 13.00, 102, id='base-currency-stock-limit'),         # 1,420.00 CAD / 13.90 (not 72)
    # ... and without a limit, for what is not a USD stock (the USD stock is
    # the test above): the RPC twin has its own read of the rate
    pytest.param(option, 50, 'SELL', 2900.0, None, 4, id='usd-option-x100-market'),
    pytest.param(euro_stock, 500, 'SELL', 1530.0, None, 103, id='eur-stock-market'),
    pytest.param(euro_stock, -500, 'BUY', 1530.0, None, 100, id='eur-stock-cover-market'),             # 1,020.00 EUR / 10.10
    pytest.param(base_stock, 500, 'SELL', 1420.0, None, 102, id='base-currency-stock-market'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('approval', [False, True], ids=['approval-off', 'approval-on'])
@pytest.mark.parametrize(('instrument', 'held', 'action', 'amount', 'limit', 'shares'), AMOUNTS_OF_A_POSITION)
async def test_an_amount_of_a_position_is_converted_and_sized_the_same_way_with_a_limit_under_either_policy(
        desk, approval, instrument, held, action, amount, limit, shares):
    trader = desk(approval=approval, positions=[(instrument(), held)])
    result = await direct_order(trader, instrument(), action, None, limit, amount=amount)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, float(shares), 'MKT' if limit is None else 'LMT', limit)]


@pytest.mark.asyncio
@pytest.mark.parametrize('approval', [False, True], ids=['approval-off', 'approval-on'])
@pytest.mark.parametrize(('held', 'action', 'limit', 'closes', 'opens'), [
    pytest.param(50, 'SELL', 12.00, 50, 52, id='sell-102-through-a-long-of-50'),     # 1,014.29 USD / 9.90 = 102
    pytest.param(-30, 'BUY', 9.00, 30, 70, id='buy-100-through-a-short-of-30'),      # 1,014.29 USD / 10.10 = 100
])
async def test_an_amount_with_a_limit_that_crosses_the_position_closes_it_and_the_rest_is_an_opening(
        desk, approval, held, action, limit, closes, opens):
    """The amount is worth more shares than are held. What is held is closed
    under either policy; the rest - the converted count less the position, so
    52 and 70, not 93 and 110 - is an opening: placed when direct openings are
    allowed, refused when they need a proposal."""
    trader = desk(approval=approval, positions=[(stock(), held)])
    result = await direct_order(trader, stock(), action, None, limit, amount=1420.0)
    outcome = result.execution_outcome
    assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['reduction']['quantity'] == float(closes)
    assert outcome['opening']['quantity'] == float(opens)
    if approval:
        assert outcome['opening']['status'] == 'REJECTED'
        assert 'approved proposal' in outcome['opening']['error']
        assert placed(trader) == [(action, float(closes), 'LMT', limit)]
    else:
        assert outcome['opening']['status'] == 'SUBMITTED'
        assert placed(trader) == [(action, float(closes), 'LMT', limit), (action, float(opens), 'LMT', limit)]


@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'limit', 'shares'), [('BUY', 9.00, 100.0), ('BUY', 12.00, 100.0),
                                                        ('SELL', 12.00, 102.0)])
async def test_under_approval_an_opening_amount_with_a_limit_is_sized_before_it_is_refused(
        desk, action, limit, shares):
    """From flat. The quantity the proposal gate judges is the converted one,
    sized at the quote - then the open is refused, as every direct open is."""
    trader = desk(approval=True)
    judged = []
    real = trader.split_for_order
    trader.split_for_order = lambda contract, action, quantity: (
        judged.append((action, quantity)), real(contract, action, quantity))[1]
    result = await direct_order(trader, stock(), action, None, limit, amount=1420.0)
    assert judged == [(action, shares)]
    assert not result.is_success() and 'require_proposal_approval' in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('approval', [False, True], ids=['approval-off', 'approval-on'])
@pytest.mark.parametrize(('action', 'limit'), [('BUY', 9.00), ('SELL', 12.00)])
async def test_an_amount_with_a_limit_in_a_currency_with_no_rate_sizes_nothing(desk, approval, action, limit):
    """A limit price is not a rate: no SEK rate, no size - for the order that
    would open and for the one that would reduce the 500 held."""
    trader = desk(approval=approval, positions=[(orphan_stock(), 500)])
    result = await direct_order(trader, orphan_stock(), action, None, limit, amount=1420.0)
    assert not result.is_success()
    assert NO_RATE in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('approval', [False, True], ids=['approval-off', 'approval-on'])
@pytest.mark.parametrize('book', ['snapshot-fails', 'dark', 'the-side-it-trades-against-unset'])
@pytest.mark.parametrize(('held', 'action', 'limit'), [(500, 'SELL', 9.00), (-500, 'BUY', 11.00)])
async def test_an_amount_with_a_limit_is_not_sized_at_the_limit_when_there_is_no_quote(
        desk, approval, book, held, action, limit):
    """The limit is the price ON the order, not the price the amount is sized
    at: with no bid to sell at (no ask to buy at) there is no share count, and
    nothing is sent - not the 112 shares that 1,014.29 USD would be at the
    9.00 limit, nor the 92 at 11.00. Under either policy, for a reduction too:
    an exit of a size nobody asked for is not the exit that was asked for."""
    unset = {'ask' if action == 'BUY' else 'bid': float('nan')}
    quotes = {'dark': {100: dark(stock())},
              'the-side-it-trades-against-unset': {100: quote(stock(), **unset)}}.get(book, {})
    trader = desk(approval=approval, positions=[(stock(), held)], quotes=quotes)
    if book == 'snapshot-fails':
        trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('10197: no market data'))
    result = await direct_order(trader, stock(), action, None, limit, amount=1420.0)
    assert not result.is_success()
    assert trader.placed == []


# ---------------------------------------------------------------------------
# What cannot be sized sizes nothing
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('approval', [False, True])
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_an_amount_in_a_currency_with_no_rate_sizes_nothing(desk, approval, action):
    """No SEK rate. A missing rate is not a rate of one."""
    trader = desk(approval=approval, positions=[(orphan_stock(), 500)])
    result = await direct_order(trader, orphan_stock(), action, None, amount=1420.0)
    assert not result.is_success()
    assert NO_RATE in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('rate', ['0', '-1.4', 'nan', 'inf', 'n/a'])
async def test_a_rate_that_is_not_a_positive_number_is_no_rate(desk, rate):
    trader = desk(rates={'USD': rate})
    result = await direct_order(trader, stock(), 'BUY', None, amount=1420.0)
    assert not result.is_success() and NO_RATE in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('approval', [False, True])
async def test_an_amount_cannot_be_sized_without_market_data(desk, approval):
    trader = desk(approval=approval, positions=[(stock(), 500)])
    trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('10197: no market data'))
    result = await direct_order(trader, stock(), 'SELL', None, amount=1420.0)
    assert not result.is_success()
    assert trader.placed == []
    dark_book = desk(approval=approval, positions=[(stock(), 500)], quotes={100: dark(stock())})
    result = await direct_order(dark_book, stock(), 'SELL', None, amount=1420.0)
    assert not result.is_success() and 'price' in result.error
    assert dark_book.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'amount'), [
    (stock, 14.13),          # 10.09 USD: a cent short of one share at 10.10
    (stock, 1.0),
    (option, 700.0),         # 500 USD: less than one contract (510)
])
async def test_an_amount_that_does_not_cover_one_share_buys_nothing(desk, instrument, amount):
    """Never rounded up to one: a 700 CAD budget is not a 714 CAD option."""
    trader = desk()
    result = await direct_order(trader, instrument(), 'BUY', None, amount=amount)
    assert not result.is_success()
    assert 'does not cover one whole share' in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('approval', [False, True])
@pytest.mark.parametrize(('held', 'action'), [(0, 'BUY'), (500, 'SELL')])
async def test_an_amount_cannot_be_sized_for_a_derivative_whose_multiplier_is_unknown(
        desk, approval, held, action):
    """An option contract with no multiplier is not 'x1': 2,900 CAD would be
    406 contracts at 5.10 a "share" where it is 4 at a hundred shares each.
    It sizes nothing - an exit included, under either policy: an exit of a
    hundred times the size asked for is not the exit that was asked for."""
    nameless = option(multiplier='')
    trader = desk(approval=approval, positions=[(nameless, held)])
    result = await direct_order(trader, nameless, action, None, amount=2900.0)
    assert not result.is_success()
    assert 'multiplier must be a finite number > 0' in result.error
    assert trader.placed == []


@pytest.mark.asyncio
async def test_a_quantity_is_not_an_amount_and_is_not_converted(desk):
    trader = desk()
    assert (await direct_order(trader, stock(), 'BUY', 100)).is_success()
    assert (await direct_order(trader, second_stock(), 'BUY', 100, 9.00)).is_success()
    assert placed(trader) == [('BUY', 100.0, 'MKT', None), ('BUY', 100.0, 'LMT', 9.00)]


@pytest.mark.asyncio
async def test_an_order_with_a_quantity_does_not_need_a_rate_for_an_amount_it_ignores(desk):
    """A quantity wins over an amount sent with it, so the amount is never
    converted - and an exit in a currency with no rate is not held up by it."""
    trader = desk(positions=[(orphan_stock(), 500)])
    result = await direct_order(trader, orphan_stock(), 'SELL', 40, amount=1000.0)
    assert result.is_success(), result.error
    assert sent(trader) == [('SELL', 40.0)]


# ---------------------------------------------------------------------------
# An amount sent as an integer
# ---------------------------------------------------------------------------
#
# The RPC accepts an integer amount. Dividing it by the rate turns it into a
# double, and an integer above 2**53 is not exactly any double: 2**53 + 1
# divided by a rate of exactly 1 (every instrument in the account's own
# currency) is 2**53. That is absurd money and it must stay what it always
# was, an ordinary oversized order - the reduction in it goes out, the opening
# half meets the cap. When the conversion was first extracted, a contract
# clause compared the quotient with the INTEGER, called the missing one
# "converted in the wrong direction", and raised out of the order path:
# nothing placed, not even the exit (found in review, 2026-12-10).

@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'amount', 'shares'), [
    pytest.param(stock, 1420, 100, id='usd-stock'),                       # as 1420.0
    pytest.param(base_stock, 1420, 100, id='base-currency-stock'),
    pytest.param(option, 2900, 4, id='usd-option-x100'),
    pytest.param(stock, True, None, id='true-is-one-dollar-and-buys-nothing'),
])
async def test_an_amount_sent_as_an_integer_is_sized_like_the_same_number_as_a_float(
        desk, instrument, amount, shares):
    trader = desk()
    result = await direct_order(trader, instrument(), 'BUY', None, amount=amount)
    if shares is None:
        assert not result.is_success() and 'does not cover one whole share' in result.error
        assert trader.placed == []
    else:
        assert result.is_success(), result.error
        assert placed(trader) == [('BUY', float(shares), 'MKT', None)]


BEYOND_A_DOUBLE = [2 ** 53 + 1, 9007199254740995, 10 ** 17 + 1, 2 ** 63 - 1]


@pytest.mark.asyncio
@pytest.mark.parametrize('approval', [False, True])
@pytest.mark.parametrize('amount', BEYOND_A_DOUBLE)
async def test_an_integer_amount_no_double_represents_is_still_an_ordinary_oversized_order(
        desk, approval, amount):
    """Long 500 of a stock in the account's own currency (rate exactly 1),
    SELL for an amount of quadrillions: the 500 are sold; the short the rest
    would open is refused - by the cap, or by the approval policy."""
    assert float(amount) != amount                              # no double is this number
    trader = desk(approval=approval, positions=[(base_stock(), 500)], net_liquidation=100_000.0)
    result = await direct_order(trader, base_stock(), 'SELL', None, amount=amount)
    assert sent(trader) == [('SELL', 500.0)]
    outcome = result.execution_outcome
    assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['reduction']['quantity'] == 500.0
    assert outcome['opening']['status'] == 'REJECTED'
    assert ('position concentration too high' in outcome['opening']['error']
            or 'approved proposal' in outcome['opening']['error'])


@pytest.mark.asyncio
@pytest.mark.parametrize('amount', BEYOND_A_DOUBLE)
async def test_an_integer_amount_no_double_represents_opens_nothing_and_says_why(desk, amount):
    trader = desk(net_liquidation=100_000.0)
    result = await direct_order(trader, base_stock(), 'BUY', None, amount=amount)
    assert not result.is_success()
    assert 'position concentration too high' in result.error
    assert trader.placed == []


# ---------------------------------------------------------------------------
# For all amounts, prices, multipliers and rates
# ---------------------------------------------------------------------------

def _size_once(instrument, action, amount, rate, bid, ask):
    with tempfile.TemporaryDirectory(prefix='mmr-amount-') as directory:
        contract = instrument()
        book = {contract.conId: quote(contract, bid=bid, ask=ask, last=(bid + ask) / 2, close=bid)}
        trader = money_trader(pathlib.Path(directory), net_liquidation=1e15, quotes=book,
                              rates={} if rate is None else {'USD': rate})
        try:
            result = asyncio.run(direct_order(trader, contract, action, None, amount=amount))
            return result, [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed]
        finally:
            close_trader(trader)


_cents = st.integers(min_value=5, max_value=500_000).map(lambda cents: cents / 100)


@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    instrument=st.sampled_from([stock, option]),
    action=st.sampled_from(['BUY', 'SELL']),
    rate=st.integers(min_value=200, max_value=500_000).map(lambda n: n / 10_000),   # 0.02 .. 50
    bid=_cents,
    spread=st.integers(min_value=1, max_value=200).map(lambda cents: cents / 100),
    whole=st.one_of(st.integers(min_value=0, max_value=3), st.integers(min_value=0, max_value=20_000)),
    part=st.integers(min_value=5, max_value=95).map(lambda hundredths: hundredths / 100),
)
@example(instrument=stock, action='BUY', rate=1.4, bid=9.9, spread=0.2, whole=100, part=0.42)
@example(instrument=stock, action='BUY', rate=0.5, bid=9.9, spread=0.2, whole=100, part=0.5)
@example(instrument=option, action='SELL', rate=1.4, bid=4.9, spread=0.2, whole=4, part=0.06)
@example(instrument=option, action='BUY', rate=3.0, bid=4.9, spread=0.2, whole=0, part=0.95)
def test_an_amount_worth_n_and_a_bit_shares_buys_exactly_n(
        instrument, action, rate, bid, spread, whole, part):
    """The amount is built to be worth ``whole + part`` shares at the price
    the order is sized at (the ask for a BUY, the bid for a SELL), times the
    multiplier, times the FX rate - so the answer is known without repeating
    the production arithmetic: exactly ``whole`` shares, or nothing when that
    is zero. And the harm, stated on its own with exact fractions:

        quantity x price x multiplier x rate  <=  amount       (never over)
    """
    ask = round(bid + spread, 2)
    multiplier = 100 if instrument is option else 1
    per_share = (ask if action == 'BUY' else bid) * multiplier * rate
    amount = (whole + part) * per_share
    result, orders = _size_once(instrument, action, amount, rate, bid, ask)
    if whole == 0:
        event('does not cover one share')
        assert not result.is_success() and 'does not cover one whole share' in result.error
        assert orders == []
        return
    event('sized')
    assert result.is_success(), result.error
    assert orders == [(action, float(whole))]
    exact_cost = whole * Fraction(ask if action == 'BUY' else bid) * multiplier * Fraction(rate)
    assert exact_cost <= Fraction(amount)
