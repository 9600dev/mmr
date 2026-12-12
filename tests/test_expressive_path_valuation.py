"""What an opening order is valued at on the EXPRESSIVE path (`approve`, the
AutoExecutor, every bracket entry), and what is added for shares already held
or working.

Two rules meet here and both were inline in ``Trader._place_expressive_order``:

  * the VALUE of the order itself - a BUY limit is bounded by its limit; any
    other opening order (a market order, a SELL that opens a short) can fill
    at or above the live price, so it is valued at ``max(live, limit)`` and is
    not evaluable without a live price;
  * the EXPOSURE it leaves (``Trader.aggregate_position_value``) - the order
    plus what is already held on that side plus same-side working openings.

The suite could not tell either from a wrong version: a BUY limit valued at
zero, at a tenth, or without the contract multiplier, the multiplier divided
instead of multiplied, ``sign = 1`` for a short, and an unreadable position
read as flat each left every test green, because no test stood on the cap
with a multiplier, an FX rate or a spread that mattered.

Same account as tests/test_direct_path_valuation.py:

    NetLiquidation 100,000 CAD, cap 10% = 10,000 CAD, 1 USD = 1.40 CAD
    stock   bid 9.90   ask 10.10   last 10.00   close 9.50    (USD)
    option  bid 4.90   ask  5.10   last  5.00                 (USD, x100)

and every case is one share either side of the cap, through the real RPC
handler, intent journal, gates and chokepoint.
"""

from decimal import Decimal

import pytest
from ib_async import OrderStatus
from unittest.mock import AsyncMock

from gate_money_fixtures import (
    NAN, OTHER_ACCOUNT, base_stock, close_trader, dark, money_trader, option, orphan_stock, placed,
    proposal_path_order, quote, resting_order, second_stock, sent, stock, submissions,
)

TOO_CONCENTRATED = 'position concentration too high'
NO_PRICE = 'no price available to value the position'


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


# ---------------------------------------------------------------------------
# The cap boundary: one share either side
# ---------------------------------------------------------------------------

# (instrument, action, limit, last quantity that fits the 10,000 CAD cap)
BOUNDARIES = [
    # a BUY limit is bounded by its limit, wherever the market is
    pytest.param(stock, 'BUY', 9.00, 793, id='stock-buy-limit-below-the-market'),        # 793 x  9.00 x 1.4 = 9,991.80
    pytest.param(stock, 'BUY', 12.00, 595, id='stock-buy-limit-above-the-market'),       # 595 x 12.00 x 1.4 = 9,996.00
    pytest.param(option, 'BUY', 5.00, 14, id='option-buy-limit-x100'),                   # 14 x 5.00 x 100 x 1.4 = 9,800
    pytest.param(base_stock, 'BUY', 14.00, 714, id='base-currency-buy-limit-no-fx'),     # 714 x 14.00 = 9,996
    # a market order is valued at the side it trades against
    pytest.param(stock, 'BUY', None, 707, id='stock-buy-market-at-the-ask'),             # 707 x 10.10 x 1.4 = 9,996.98
    pytest.param(stock, 'SELL', None, 721, id='stock-short-market-at-the-bid'),          # 721 x  9.90 x 1.4 = 9,993.06
    pytest.param(option, 'BUY', None, 14, id='option-buy-market-x100'),                  # 14 x 5.10 x 100 x 1.4 = 9,996
    pytest.param(option, 'SELL', None, 14, id='option-short-market-x100'),               # 14 x 4.90 x 100 x 1.4 = 9,604
    pytest.param(base_stock, 'BUY', None, 709, id='base-currency-buy-market-no-fx'),     # 709 x 14.10 = 9,996.90
    pytest.param(base_stock, 'SELL', None, 719, id='base-currency-short-market-no-fx'),  # 719 x 13.90 = 9,994.10
    # a SELL limit is a floor: valued at max(live bid, limit)
    pytest.param(stock, 'SELL', 1.00, 721, id='stock-short-lowball-limit-valued-at-the-bid'),
    pytest.param(stock, 'SELL', 12.00, 595, id='stock-short-limit-above-the-market'),
    pytest.param(option, 'SELL', 0.05, 14, id='option-short-lowball-limit-x100'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'action', 'limit', 'fits'), BOUNDARIES)
async def test_the_largest_order_inside_the_cap_is_placed(desk, instrument, action, limit, fits):
    trader = desk()
    result = await proposal_path_order(trader, instrument(), action, fits, limit)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, float(fits), 'MKT' if limit is None else 'LMT', limit)]


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'action', 'limit', 'fits'), BOUNDARIES)
async def test_one_more_share_than_the_cap_allows_is_refused(desk, instrument, action, limit, fits):
    trader = desk()
    result = await proposal_path_order(trader, instrument(), action, fits + 1, limit)
    assert not result.is_success()
    assert TOO_CONCENTRATED in result.error
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'fits'), [('BUY', 707), ('SELL', 721)])
async def test_a_market_order_ignores_a_limit_price_left_in_its_spec(desk, action, fits):
    """``order_type: MARKET`` with a ``limit_price`` of 0.01 is a market order."""
    spec = {'order_type': 'MARKET', 'limit_price': 0.01}
    trader = desk()
    assert (await proposal_path_order(trader, stock(), action, fits, spec=spec)).is_success()
    assert placed(trader) == [(action, float(fits), 'MKT', None)]
    refused = await proposal_path_order(desk(), stock(), action, fits + 1, spec=spec)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error


# ---------------------------------------------------------------------------
# Which live price
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(('live', 'action', 'fits'), [
    # the marketable side is unusable: the last trade, then the close
    pytest.param(dict(ask=NAN), 'BUY', 714, id='no-ask-then-last'),                    # 714 x 10.00 x 1.4 = 9,996
    pytest.param(dict(ask=-1.0), 'BUY', 714, id='ask-minus-one-is-not-a-price'),
    pytest.param(dict(ask=0.0), 'BUY', 714, id='ask-zero-is-not-a-price'),
    pytest.param(dict(ask=None, last=None), 'BUY', 751, id='no-ask-no-last-then-close'),  # 751 x 9.50 x 1.4 = 9,988.30
    pytest.param(dict(bid=NAN), 'SELL', 714, id='no-bid-then-last'),
    pytest.param(dict(bid=NAN, last=NAN), 'SELL', 751, id='no-bid-no-last-then-close'),
    # the other side of the quote is irrelevant to this order
    pytest.param(dict(bid=NAN), 'BUY', 707, id='a-buy-does-not-need-the-bid'),
    pytest.param(dict(ask=NAN), 'SELL', 721, id='a-sell-does-not-need-the-ask'),
])
async def test_a_market_open_is_valued_at_the_first_usable_live_price(desk, live, action, fits):
    book = {100: quote(stock(), **live)}
    trader = desk(quotes=book)
    assert (await proposal_path_order(trader, stock(), action, fits)).is_success()
    refused = await proposal_path_order(desk(quotes=book), stock(), action, fits + 1)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error


@pytest.mark.asyncio
async def test_a_buy_limit_is_valued_without_asking_for_a_quote(desk):
    """Its limit bounds what it can cost, so market data being dark does not
    stop it - and the snapshot (seconds, under the account order lock) is not
    even requested."""
    trader = desk(quotes={100: dark(stock())})
    assert (await proposal_path_order(trader, stock(), 'BUY', 793, 9.00)).is_success()
    assert trader.client.get_snapshot.await_count == 0
    refused = await proposal_path_order(trader, second_stock(), 'BUY', 794, 9.00)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert trader.client.get_snapshot.await_count == 0


# ---------------------------------------------------------------------------
# An open that cannot be valued is refused
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'limit'), [
    ('BUY', None), ('SELL', None),
    ('SELL', 9.00),          # a sell limit says nothing about what the short will be worth
    ('SELL', 0.01),
])
async def test_an_open_that_needs_a_live_price_and_has_none_is_refused(desk, action, limit):
    trader = desk(quotes={100: dark(stock())})
    result = await proposal_path_order(trader, stock(), action, 5, limit)
    assert not result.is_success()
    assert NO_PRICE in result.error
    assert trader.placed == []


@pytest.mark.asyncio
async def test_a_snapshot_request_that_fails_is_no_price(desk):
    trader = desk()
    trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('10197: no market data'))
    result = await proposal_path_order(trader, stock(), 'SELL', 5, 9.00)
    assert not result.is_success() and NO_PRICE in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', [None, 9.00])
async def test_an_open_in_a_currency_with_no_exchange_rate_is_refused(desk, limit):
    trader = desk()
    result = await proposal_path_order(trader, orphan_stock(), 'BUY', 5, limit)
    assert not result.is_success()
    assert NO_PRICE in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', [None, 5.00])
async def test_a_derivative_whose_multiplier_is_unknown_is_refused(desk, limit):
    """An option contract with no multiplier is not 'x1': one contract valued
    as one share is a hundredth of what it is."""
    trader = desk()
    result = await proposal_path_order(trader, option(multiplier=''), 'BUY', 1, limit)
    assert not result.is_success()
    assert NO_PRICE in result.error
    assert trader.placed == []


# ---------------------------------------------------------------------------
# The opening half of a position-crossing order
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_the_opening_half_of_a_flip_is_valued_at_its_own_size(desk):
    trader = desk(positions=[(stock(), 10)])
    result = await proposal_path_order(trader, stock(), 'SELL', 731)       # close 10, short 721
    assert result.is_success(), result.error
    assert sent(trader) == [('SELL', 10.0), ('SELL', 721.0)]
    assert [r.metadata.get('exit_class') for r in submissions(trader)] == [True, None]

    over = desk(positions=[(stock(), 10)])
    refused = await proposal_path_order(over, stock(), 'SELL', 732)        # close 10, short 722
    assert sent(over) == [('SELL', 10.0)]
    assert not refused.is_success() and refused.error.startswith('PARTIAL')
    assert TOO_CONCENTRATED in refused.error


# That flip is a MARKET order. A flip sent with a LIMIT values its opening
# half by the other branch of the rule, and until a follow-up to the review of
# 2026-12-10 no example on this path reached it: with the opening half of a
# limit flip valued at zero, every example passed. (On the direct path the
# same hole was the review's finding; tests/test_direct_path_valuation.py has
# the same five orders.)
#
# The answers are the direct path's, and that is the point: a BUY limit
# bounds what the order can cost on either path, and a SELL limit ABOVE the
# market is where the short can fill on either path.
#
# (instrument, position, action, limit, the largest opening half inside the 10,000 CAD cap)
LIMIT_FLIPS = [
    pytest.param(stock, -10, 'BUY', 9.00, 793, id='buy-limit-below-the-market-through-a-short'),    # 793 x  9.00 x 1.4 = 9,991.80
    pytest.param(stock, -10, 'BUY', 12.00, 595, id='buy-limit-above-the-market-through-a-short'),   # 595 x 12.00 x 1.4 = 9,996.00
    pytest.param(stock, 10, 'SELL', 12.00, 595, id='sell-limit-above-the-market-through-a-long'),   # max(9.90, 12.00)
    pytest.param(option, -3, 'BUY', 5.00, 14, id='option-buy-limit-x100-through-a-short'),          # 14 x 5.00 x 100 x 1.4 = 9,800
    pytest.param(stock, -250, 'BUY', 9.00, 793, id='buy-limit-through-a-short-of-250'),             # the close is a quarter of the order
]


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'held', 'action', 'limit', 'fits'), LIMIT_FLIPS)
async def test_the_opening_half_of_a_limit_flip_is_valued_at_its_own_size_and_its_limit(
        desk, instrument, held, action, limit, fits):
    closes = float(abs(held))
    trader = desk(positions=[(instrument(), held)])
    result = await proposal_path_order(trader, instrument(), action, abs(held) + fits, limit)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, closes, 'LMT', limit), (action, float(fits), 'LMT', limit)]
    assert [r.metadata.get('exit_class') for r in submissions(trader)] == [True, None]


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'held', 'action', 'limit', 'fits'), LIMIT_FLIPS)
async def test_the_opening_half_of_a_limit_flip_one_share_over_the_cap_is_refused_and_the_close_stands(
        desk, instrument, held, action, limit, fits):
    closes = float(abs(held))
    trader = desk(positions=[(instrument(), held)])
    refused = await proposal_path_order(trader, instrument(), action, abs(held) + fits + 1, limit)
    assert placed(trader) == [(action, closes, 'LMT', limit)]          # only the close reached the broker
    assert not refused.is_success() and refused.error.startswith('PARTIAL')
    assert TOO_CONCENTRATED in refused.error
    assert [r.metadata.get('exit_class') for r in submissions(trader)] == [True]


# ---------------------------------------------------------------------------
# What is already held or working counts toward the cap
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'action', 'fits'), [
    pytest.param(100, 'BUY', 41, id='adding-to-a-long'),      # (100 + 41) x 10.10 x 1.4 = 1,993.74 of 2,000
    pytest.param(-100, 'SELL', 44, id='adding-to-a-short'),   # (100 + 44) x  9.90 x 1.4 = 1,995.84 of 2,000
    pytest.param(-37.5, 'SELL', 106, id='adding-to-a-fractional-short'),   # 143.5 x 13.86 = 1,988.91
])
async def test_an_add_is_judged_on_the_position_it_leaves(desk, held, action, fits):
    trader = desk(positions=[(stock(), held)], net_liquidation=20_000.0)
    assert (await proposal_path_order(trader, stock(), action, fits)).is_success()
    assert sent(trader) == [(action, float(fits))]

    over = desk(positions=[(stock(), held)], net_liquidation=20_000.0)
    refused = await proposal_path_order(over, stock(), action, fits + 1)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert over.placed == []


# The adds above stand beside a position that is not the order's size (41 and
# 44 beside 100, 106 beside 37.5). An order of exactly the position's size is
# the usual size of its close - AGAINST the position. On the position's own
# side it doubles it. With "a BUY of exactly the position's size is its
# close" (the direction forgotten) in the exit classifier that every gate
# asks, an order that doubles a long goes out past this cap as an exit, and no
# example in the package's test files noticed (second follow-up, 2026-12-12).

@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'fits'), [
    pytest.param('BUY', 70, id='doubling-a-long'),      # (70 + 70) x 10.10 x 1.4 = 1,979.60 of 2,000; 71 + 71: 2,007.88
    pytest.param('SELL', 72, id='doubling-a-short'),    # (72 + 72) x  9.90 x 1.4 = 1,995.84 of 2,000; 73 + 73: 2,023.56
])
async def test_an_add_of_the_positions_own_size_is_judged_on_twice_the_position(desk, action, fits):
    """NetLiquidation 20,000 CAD, cap 2,000: each of these orders alone is
    half the cap, and beside a position of its own size it is the whole of
    it. One share more on both - still an order of the position's size - is
    over, and is refused: it is an opening, not the position's close."""
    side = 1 if action == 'BUY' else -1
    trader = desk(positions=[(stock(), side * fits)], net_liquidation=20_000.0)
    assert (await proposal_path_order(trader, stock(), action, fits)).is_success()
    assert sent(trader) == [(action, float(fits))]
    record, = submissions(trader)
    assert record.metadata.get('exit_class') is None         # placed as the opening it is

    over = desk(positions=[(stock(), side * (fits + 1))], net_liquidation=20_000.0)
    refused = await proposal_path_order(over, stock(), action, fits + 1)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert over.placed == []


@pytest.mark.asyncio
async def test_a_position_in_another_instrument_or_another_account_does_not_count(desk):
    trader = desk(positions=[(second_stock(), -1000)], net_liquidation=20_000.0)
    assert (await proposal_path_order(trader, stock(), 'SELL', 144)).is_success()     # 1,995.84 of 2,000
    refused = await proposal_path_order(
        desk(positions=[(second_stock(), -1000)], net_liquidation=20_000.0), stock(), 'SELL', 145)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error


@pytest.mark.asyncio
async def test_working_opening_orders_on_the_same_side_count_toward_the_cap(desk):
    """Two resting BUYs (60 and 40 at 9.00) hold 1,260 CAD of the 2,000 cap;
    a third BUY at 9.00 has room for 58 shares (158 x 12.60 = 1,990.80)."""
    trader = desk(net_liquidation=20_000.0)
    assert (await proposal_path_order(trader, stock(), 'BUY', 60, 9.00)).is_success()
    assert (await proposal_path_order(trader, stock(), 'BUY', 40, 9.00)).is_success()
    refused = await proposal_path_order(trader, stock(), 'BUY', 59, 9.00)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert (await proposal_path_order(trader, stock(), 'BUY', 58, 9.00)).is_success()
    assert sent(trader) == [('BUY', 60.0), ('BUY', 40.0), ('BUY', 58.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('unreported', [None, Decimal(0)])
async def test_an_opening_order_the_broker_has_not_reported_on_yet_counts_toward_the_cap(desk, unreported):
    """A just-sent order is PendingSubmit, and until TWS reports on it its
    ``filled`` / ``remaining`` are unset (None in ib_async 3; a native
    PendingSubmit says 0). It is still 100 shares on their way to the market:
    counted by ``remaining`` alone it is nothing, and the next BUY is judged
    as if it did not exist."""
    trader = desk(net_liquidation=20_000.0)
    assert (await proposal_path_order(trader, stock(), 'BUY', 100, 9.00)).is_success()
    first = trader.placed[0]
    first.orderStatus = OrderStatus(orderId=first.order.orderId, status='PendingSubmit',
                                    filled=unreported, remaining=unreported)
    refused = await proposal_path_order(trader, stock(), 'BUY', 59, 9.00)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert (await proposal_path_order(trader, stock(), 'BUY', 58, 9.00)).is_success()
    assert sent(trader) == [('BUY', 100.0), ('BUY', 58.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('remaining', [NAN, float('inf'), Decimal('-1')])
async def test_a_working_order_whose_quantity_cannot_be_read_is_not_counted_as_nothing(desk, remaining):
    """A resting BUY 100 whose remaining quantity the broker reports as
    something that is not a quantity. What it still reserves is unknown, and
    unknown is not zero: the next BUY - one share, 12.60 CAD of a 2,000 CAD
    cap if the first order did not exist - is not judged as if it did not."""
    trader = desk(net_liquidation=20_000.0)
    assert (await proposal_path_order(trader, stock(), 'BUY', 100, 9.00)).is_success()
    first = trader.placed[0]
    first.orderStatus = OrderStatus(orderId=first.order.orderId, status='Submitted',
                                    filled=Decimal(0), remaining=remaining)
    refused = await proposal_path_order(trader, stock(), 'BUY', 1, 9.00)
    assert not refused.is_success()
    assert 'competing reduction quantity is unreadable' in refused.error
    assert sent(trader) == [('BUY', 100.0)] and len(submissions(trader)) == 1


@pytest.mark.asyncio
async def test_a_working_order_on_the_other_side_or_another_instrument_does_not_count(desk):
    trader = desk(net_liquidation=20_000.0)
    assert (await proposal_path_order(trader, stock(), 'SELL', 100, 12.00)).is_success()
    assert (await proposal_path_order(trader, second_stock(), 'BUY', 100, 9.00)).is_success()
    assert (await proposal_path_order(trader, stock(), 'BUY', 141)).is_success()     # the full cap is free
    assert sent(trader) == [('SELL', 100.0), ('BUY', 100.0), ('BUY', 141.0)]


@pytest.mark.asyncio
async def test_a_working_order_of_the_other_managed_account_does_not_count(desk):
    """The login manages a second account, and that account has a SELL 100
    resting on this very instrument. It is that account's exposure, not this
    one's: the full cap is free here (a short of 144, 1,995.84 of 2,000 CAD)
    - and it is still a cap (145 are one too many)."""
    trader = desk(net_liquidation=20_000.0)
    theirs = resting_order(trader, stock(), 'SELL', 100, account=OTHER_ACCOUNT, limit=12.00)
    assert (await proposal_path_order(trader, stock(), 'SELL', 144)).is_success()
    assert sent(trader) == [('SELL', 100.0), ('SELL', 144.0)]         # theirs, then ours
    assert theirs.orderStatus.status == 'Submitted'                    # and theirs was not touched
    trader.client.ib.cancelOrder.assert_not_called()

    over = desk(net_liquidation=20_000.0)
    resting_order(over, stock(), 'SELL', 100, account=OTHER_ACCOUNT, limit=12.00)
    refused = await proposal_path_order(over, stock(), 'SELL', 145)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert sent(over) == [('SELL', 100.0)]


def _positions_unreadable(trader):
    def unreadable(account=''):
        raise ConnectionError('positions feed down')

    trader.client.ib.positions = unreadable
    trader.portfolio = None                                   # and no cache to fall back to


def _working_orders_unreadable(trader):
    def unreadable():
        raise ConnectionError('open orders unavailable')

    trader.client.ib.openTrades = unreadable


@pytest.mark.asyncio
async def test_an_open_is_refused_when_the_position_cannot_be_read(desk):
    trader = desk()
    _positions_unreadable(trader)
    result = await proposal_path_order(trader, stock(), 'BUY', 5)
    assert not result.is_success()
    assert result.error == 'Risk gate: aggregate position could not be valued'
    assert trader.placed == []


@pytest.mark.asyncio
async def test_an_open_is_refused_when_the_working_orders_cannot_be_read(desk):
    trader = desk()
    _working_orders_unreadable(trader)
    result = await proposal_path_order(trader, stock(), 'BUY', 5)
    assert not result.is_success()
    assert result.error.startswith('Risk gate: concentration unevaluable')
    assert trader.placed == []


@pytest.mark.asyncio
async def test_with_the_position_unreadable_the_working_orders_are_not_what_is_reported(desk):
    """Both reads broken: the refusal names the position, the first thing the
    exposure needs. (The working-order book is not consulted for an exposure
    that cannot be computed anyway.)"""
    trader = desk()
    _positions_unreadable(trader)
    _working_orders_unreadable(trader)
    result = await proposal_path_order(trader, stock(), 'BUY', 5)
    assert not result.is_success()
    assert result.error == 'Risk gate: aggregate position could not be valued'
