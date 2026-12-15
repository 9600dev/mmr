"""What an opening order is valued at on the DIRECT path (`mmr buy` / `mmr sell`).

The concentration check compares ``value / NetLiquidation`` with a cap, so the
whole of its protection is the value it is handed. On the direct path that
value is assembled inline in three places - ``Trader._place_order_simple``
(the price), ``TradeExecutioner.place_order`` (the base-currency conversion
and a fallback from the order's own limit) and ``Trader.
aggregate_position_value`` (what is already held or working) - and no test
before this file could tell a right value from a wrong one, because every
fixture was a unit: FX rate 1.0, multiplier 1, bid = ask = last. Valuing every
order a hundred times too low, dropping the multiplier, swapping bid and ask,
and treating a missing FX rate as 1 each passed the suite.

So every test here sits ON the cap, in an account where the numbers differ:

    NetLiquidation 100,000 CAD, cap 10% = 10,000 CAD, 1 USD = 1.40 CAD
    stock   bid 9.90   ask 10.10   last 10.00   close 9.50    (USD)
    option  bid 4.90   ask  5.10   last  5.00                 (USD, x100)

    BUY  n at market: n x 10.10 x 1.40 <= 10,000   ->  707 placed, 708 refused
    SELL n at market: n x  9.90 x 1.40 <= 10,000   ->  721 placed, 722 refused

One share either side of the boundary is the assertion; a value that is off by
the spread, the FX rate or the multiplier moves the boundary.

These pin what the direct path got RIGHT before BUG-01 was repaired, and still
does. What it got wrong - an order valued at the client's own limit when that
limit says nothing about what the position will be worth - was BUG-01. Its
harmful direction (an order valued too LOW, and placed) is repaired: the
direct path hands the gate the larger of its old figure and the expressive
path's rule (tests/test_direct_path_valuation_rule.py,
tests/invariants/test_valuation_path_parity.py). Its harmless direction (an
order valued too HIGH, and refused) is the owner's decision 22 and is still
pinned at the end of this file.
"""

from decimal import Decimal

import pytest
import reactivex.operators as ops
from ib_async import OrderStatus
from unittest.mock import AsyncMock

from gate_money_fixtures import (
    NAN, OTHER_ACCOUNT, base_stock, close_trader, dark, direct_order, money_trader, option, orphan_stock,
    placed, quote, resting_order, second_stock, sent, stock, submissions,
)
from trader.objects import Action, ContractOrderPair, ExecutorCondition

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
    pytest.param(stock, 'BUY', None, 707, id='stock-buy-market-at-the-ask'),          # 707 x 10.10 x 1.4 = 9,996.98
    pytest.param(stock, 'SELL', None, 721, id='stock-short-market-at-the-bid'),       # 721 x  9.90 x 1.4 = 9,993.06
    pytest.param(stock, 'BUY', 9.00, 793, id='stock-buy-limit-below-the-market'),     # 793 x  9.00 x 1.4 = 9,991.80
    pytest.param(stock, 'BUY', 12.00, 595, id='stock-buy-limit-above-the-market'),    # 595 x 12.00 x 1.4 = 9,996.00
    pytest.param(stock, 'SELL', 12.00, 595, id='stock-short-limit-above-the-market'),
    pytest.param(option, 'BUY', None, 14, id='option-buy-market-x100'),               # 14 x 5.10 x 100 x 1.4 = 9,996
    pytest.param(option, 'SELL', None, 14, id='option-short-market-x100'),            # 14 x 4.90 x 100 x 1.4 = 9,604
    pytest.param(option, 'BUY', 5.00, 14, id='option-buy-limit-x100'),                # 14 x 5.00 x 100 x 1.4 = 9,800
    pytest.param(base_stock, 'BUY', None, 709, id='base-currency-stock-no-fx'),       # 709 x 14.10 = 9,996.90
    pytest.param(base_stock, 'SELL', None, 719, id='base-currency-short-no-fx'),      # 719 x 13.90 = 9,994.10
]


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'action', 'limit', 'fits'), BOUNDARIES)
async def test_the_largest_order_inside_the_cap_is_placed(desk, instrument, action, limit, fits):
    trader = desk()
    result = await direct_order(trader, instrument(), action, fits, limit)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, float(fits), 'MKT' if limit is None else 'LMT', limit)]


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'action', 'limit', 'fits'), BOUNDARIES)
async def test_one_more_share_than_the_cap_allows_is_refused(desk, instrument, action, limit, fits):
    trader = desk()
    result = await direct_order(trader, instrument(), action, fits + 1, limit)
    assert not result.is_success()
    assert TOO_CONCENTRATED in result.error
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.asyncio
async def test_an_order_is_valued_against_this_accounts_net_liquidation(desk):
    """Twice the account, twice the room: the cap is a fraction of THIS
    account's NetLiquidation row (another account's row says 987,654,321)."""
    trader = desk(net_liquidation=200_000.0)
    assert (await direct_order(trader, stock(), 'BUY', 1414)).is_success()        # 19,993.96 CAD
    refused = await direct_order(trader, second_stock(), 'BUY', 1415)             # 20,008.10 CAD
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error


# ---------------------------------------------------------------------------
# An open that cannot be valued is refused
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_a_market_open_with_no_quote_is_refused(desk, action):
    trader = desk(quotes={100: dark(stock())})
    result = await direct_order(trader, stock(), action, 5)
    assert not result.is_success()
    assert NO_PRICE in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_a_market_open_whose_snapshot_request_fails_is_refused(desk, action):
    trader = desk()
    trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('10197: no market data'))
    result = await direct_order(trader, stock(), action, 5)
    assert not result.is_success()
    assert NO_PRICE in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', [None, 9.00])
async def test_an_open_in_a_currency_with_no_exchange_rate_is_refused(desk, limit):
    """SEK, and the account reports no SEK rate. A missing rate is not a rate
    of one: 5 x 10.10 SEK would be 50.50 "CAD" and pass."""
    trader = desk()
    result = await direct_order(trader, orphan_stock(), 'BUY', 5, limit)
    assert not result.is_success()
    assert NO_PRICE in result.error
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'limit'), [
    ('BUY', None),           # 1,000 x 5.10 x 1.4 =  7,140 CAD "as shares";  714,000 at x100
    ('BUY', 5.00),           # 1,000 x 5.00 x 1.4 =  7,000
    ('SELL', None),          # 1,000 x 4.90 x 1.4 =  6,860
    ('SELL', 6.00),          # 1,000 x 6.00 x 1.4 =  8,400
])
async def test_a_derivative_whose_multiplier_is_unknown_is_refused(desk, action, limit):
    """An option contract with no multiplier is not 'x1'. A thousand contracts
    valued as a thousand shares are inside the 10,000 CAD cap, every way this
    path can price them, and seventy times the cap at a hundred shares a
    contract. (The expressive path's twin of this test stood alone until a
    review, 2026-12-10: read as 1.0 here, the unknown multiplier passed.)"""
    trader = desk()
    result = await direct_order(trader, option(multiplier=''), action, 1000, limit)
    assert not result.is_success()
    assert NO_PRICE in result.error
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'limit'), [('BUY', None), ('BUY', 5.00), ('SELL', None)])
async def test_one_contract_of_a_derivative_whose_multiplier_is_unknown_is_refused_too(desk, action, limit):
    """Not a question of size: there is no number of such contracts whose value
    is known."""
    trader = desk()
    result = await direct_order(trader, option(multiplier=''), action, 1, limit)
    assert not result.is_success() and NO_PRICE in result.error
    assert trader.placed == []


# ---------------------------------------------------------------------------
# A quote with one side missing
# ---------------------------------------------------------------------------
#
# The direct path values a market order at the side it trades against - the
# ask for a BUY, the bid for a SELL - and at nothing else. The last trade and
# the close are not read. That is today's rule, pinned here as it is, because
# it is NOT the expressive path's: `_marketable_price` goes on to the last
# trade and then the close, so the same order with the same quote is valued
# and placed there (tests/test_expressive_path_valuation.py::
# test_a_market_open_is_valued_at_the_first_usable_live_price). The direct
# path's answer is the cautious one - it refuses an open it could have valued -
# so this is a second difference between the paths beside BUG-01, in the
# harmless direction, and one that adopting the expressive rule ALONE on the
# direct path would change. The repair of BUG-01 (2026-12) did not: it takes
# the larger of this path's own figure and the expressive rule, and is not
# evaluable where this path's figure does not exist, so these cases stand
# exactly as they were. Valuing them as the expressive path does places
# orders that are refused today and is the owner's decision 22. If that is
# taken these cases change with it, deliberately: they exist so that it
# cannot happen unnoticed.

@pytest.mark.asyncio
@pytest.mark.parametrize(('live', 'action'), [
    pytest.param(dict(ask=NAN), 'BUY', id='no-ask'),
    pytest.param(dict(ask=None), 'BUY', id='ask-unset'),
    pytest.param(dict(ask=-1.0), 'BUY', id='ask-minus-one-is-not-a-price'),
    pytest.param(dict(ask=0.0), 'BUY', id='ask-zero-is-not-a-price'),
    pytest.param(dict(ask=float('inf')), 'BUY', id='ask-infinite-is-not-a-price'),
    pytest.param(dict(ask=None, last=None), 'BUY', id='no-ask-no-last'),
    pytest.param(dict(bid=NAN), 'SELL', id='no-bid'),
    pytest.param(dict(bid=-1.0), 'SELL', id='bid-minus-one-is-not-a-price'),
    pytest.param(dict(bid=0.0, last=NAN), 'SELL', id='no-bid-no-last'),
])
async def test_a_market_open_is_refused_when_the_side_it_trades_against_is_unset(desk, live, action):
    """Five shares, a last trade at 10.00 and a close at 9.50 in the quote:
    refused, because the side the order trades against is not a price."""
    trader = desk(quotes={100: quote(stock(), **live)})
    result = await direct_order(trader, stock(), action, 5)
    assert not result.is_success()
    assert NO_PRICE in result.error
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(('live', 'action', 'fits'), [
    pytest.param(dict(bid=NAN), 'BUY', 707, id='a-buy-does-not-need-the-bid'),             # 707 x 10.10 x 1.4
    pytest.param(dict(ask=NAN), 'SELL', 721, id='a-sell-does-not-need-the-ask'),           # 721 x  9.90 x 1.4
    pytest.param(dict(last=NAN, close=None), 'BUY', 707, id='nor-the-last-trade-nor-the-close'),
    pytest.param(dict(last=50.0, close=0.01), 'SELL', 721, id='whatever-they-say'),
])
async def test_a_market_open_is_valued_at_the_side_it_trades_against_and_nothing_else(
        desk, live, action, fits):
    book = {100: quote(stock(), **live)}
    trader = desk(quotes=book)
    assert (await direct_order(trader, stock(), action, fits)).is_success()
    assert sent(trader) == [(action, float(fits))]
    refused = await direct_order(desk(quotes=book), stock(), action, fits + 1)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error


@pytest.mark.asyncio
@pytest.mark.parametrize('book', ['dark', 'one-sided', 'snapshot-fails'])
async def test_a_buy_limit_is_valued_at_its_limit_whatever_the_quote(desk, book):
    """Its limit bounds what it can cost: 793 x 9.00 x 1.4 = 9,991.80 CAD."""
    def server():
        trader = desk(quotes={100: dark(stock()) if book == 'dark' else quote(stock(), ask=NAN)})
        if book == 'snapshot-fails':
            trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('10197: no market data'))
        return trader

    trader = server()
    assert (await direct_order(trader, stock(), 'BUY', 793, 9.00)).is_success()
    assert placed(trader) == [('BUY', 793.0, 'LMT', 9.00)]
    refused = await direct_order(server(), stock(), 'BUY', 794, 9.00)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error


@pytest.mark.asyncio
async def test_an_exit_needs_neither_a_quote_nor_a_rate_nor_room_under_the_cap(desk):
    """Reducing a position is never valued, so nothing above can refuse it:
    no market data, an account worth 1 CAD, the whole holding at once."""
    trader = desk(positions=[(stock(), 100)], net_liquidation=1.0)
    trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('10197: no market data'))
    result = await direct_order(trader, stock(), 'SELL', 100)
    assert result.is_success(), result.error
    assert sent(trader) == [('SELL', 100.0)]
    record, = submissions(trader)
    assert record.metadata['exit_class'] is True


# ---------------------------------------------------------------------------
# The opening half of a position-crossing order
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_the_opening_half_of_a_flip_is_valued_at_its_own_size(desk):
    """Long 10, SELL 731: 10 close, 721 open a short worth 9,993.06 CAD - the
    largest short that fits. Valued at the whole order (731) it would not fit."""
    trader = desk(positions=[(stock(), 10)])
    result = await direct_order(trader, stock(), 'SELL', 731)
    assert result.is_success(), result.error
    assert sent(trader) == [('SELL', 10.0), ('SELL', 721.0)]
    outcome = result.execution_outcome
    assert outcome['reduction'] == {'status': 'SUBMITTED', 'quantity': 10.0, 'order_ids': [1]}
    assert outcome['opening'] == {'status': 'SUBMITTED', 'quantity': 721.0, 'order_ids': [2]}
    assert [r.metadata.get('exit_class') for r in submissions(trader)] == [True, None]


@pytest.mark.asyncio
async def test_an_opening_half_one_share_over_the_cap_is_refused_and_the_close_stands(desk):
    """Long 10, SELL 732: the 722-share short is 10,006.92 CAD. Valued at the
    10 shares of the reduction, or at nothing, it would have gone out."""
    trader = desk(positions=[(stock(), 10)])
    result = await direct_order(trader, stock(), 'SELL', 732)
    assert sent(trader) == [('SELL', 10.0)]                      # only the close reached the broker
    opening = result.execution_outcome['opening']
    assert opening['status'] == 'REJECTED' and opening['quantity'] == 722.0
    assert TOO_CONCENTRATED in opening['error']
    assert result.error.startswith('PARTIAL: reduction SUBMITTED; opening REJECTED')


@pytest.mark.asyncio
async def test_the_opening_half_of_a_buy_through_a_short_is_valued_at_the_ask(desk):
    """Short 10, BUY 717: 10 cover, 707 open a long at the ask (9,996.98 CAD)."""
    trader = desk(positions=[(stock(), -10)])
    result = await direct_order(trader, stock(), 'BUY', 717)
    assert sent(trader) == [('BUY', 10.0), ('BUY', 707.0)]
    over = desk(positions=[(stock(), -10)])
    refused = await direct_order(over, stock(), 'BUY', 718)
    assert sent(over) == [('BUY', 10.0)]
    assert TOO_CONCENTRATED in refused.execution_outcome['opening']['error']
    assert result.is_success()


# The three flips above are MARKET orders. A flip sent with a LIMIT takes the
# same branch with another number in hand - the value of the WHOLE order at its
# limit, of which the opening half is given its share - and until a review
# (2026-12-10) no example reached it: "the opening half of a limit flip is
# valued at zero" passed every example in the package, and the parity property
# in tests/invariants/test_valuation_path_parity.py caught it under 19 of 20
# Hypothesis seeds (a limit order crossing a position and refused was drawn
# once in 120 examples).
#
# Each row is a limit that is the same valuation on both order paths today
# and after BUG-01 is fixed: a BUY limit bounds what the order can cost
# wherever the market is, and a SELL limit ABOVE the market is where the short
# can fill. (A SELL limit BELOW the market is BUG-01: pinned as expected
# failures in tests/invariants/test_valuation_path_parity.py.)
#
# (instrument, position, action, limit, the largest opening half inside the 10,000 CAD cap)
LIMIT_FLIPS = [
    pytest.param(stock, -10, 'BUY', 9.00, 793, id='buy-limit-below-the-market-through-a-short'),    # 793 x  9.00 x 1.4 = 9,991.80
    pytest.param(stock, -10, 'BUY', 12.00, 595, id='buy-limit-above-the-market-through-a-short'),   # 595 x 12.00 x 1.4 = 9,996.00
    pytest.param(stock, 10, 'SELL', 12.00, 595, id='sell-limit-above-the-market-through-a-long'),   # (at the market: 721)
    pytest.param(option, -3, 'BUY', 5.00, 14, id='option-buy-limit-x100-through-a-short'),          # 14 x 5.00 x 100 x 1.4 = 9,800
    pytest.param(stock, -250, 'BUY', 9.00, 793, id='buy-limit-through-a-short-of-250'),             # the close is a quarter of the order
]


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'held', 'action', 'limit', 'fits'), LIMIT_FLIPS)
async def test_the_opening_half_of_a_limit_flip_is_valued_at_its_own_size_and_its_limit(
        desk, instrument, held, action, limit, fits):
    """The position is closed and the largest opening half that fits the cap
    goes out behind it - both as LIMIT orders at the price that was asked.
    Valued at the whole order, at the market below a sell limit, or at the
    market above a buy limit, this opening half would not fit."""
    closes = float(abs(held))
    trader = desk(positions=[(instrument(), held)])
    result = await direct_order(trader, instrument(), action, abs(held) + fits, limit)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, closes, 'LMT', limit), (action, float(fits), 'LMT', limit)]
    outcome = result.execution_outcome
    assert outcome['reduction'] == {'status': 'SUBMITTED', 'quantity': closes, 'order_ids': [1]}
    assert outcome['opening'] == {'status': 'SUBMITTED', 'quantity': float(fits), 'order_ids': [2]}
    assert [r.metadata.get('exit_class') for r in submissions(trader)] == [True, None]


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'held', 'action', 'limit', 'fits'), LIMIT_FLIPS)
async def test_the_opening_half_of_a_limit_flip_one_share_over_the_cap_is_refused_and_the_close_stands(
        desk, instrument, held, action, limit, fits):
    """One share more. Valued at nothing, at the shares of the reduction, or
    at the market on the far side of the limit, it would have gone out."""
    closes = float(abs(held))
    trader = desk(positions=[(instrument(), held)])
    result = await direct_order(trader, instrument(), action, abs(held) + fits + 1, limit)
    assert placed(trader) == [(action, closes, 'LMT', limit)]          # only the close reached the broker
    opening = result.execution_outcome['opening']
    assert opening['status'] == 'REJECTED' and opening['quantity'] == float(fits + 1)
    assert TOO_CONCENTRATED in opening['error']
    assert result.error.startswith('PARTIAL: reduction SUBMITTED; opening REJECTED')
    assert [r.metadata.get('exit_class') for r in submissions(trader)] == [True]


# ---------------------------------------------------------------------------
# The executioner's own fallback and its base-currency conversion
# (trader/trading/executioner.py - another package's file, covered from here)
# ---------------------------------------------------------------------------

async def _through_the_executioner(trader, contract, action, quantity, limit, **kwargs):
    """``TradeExecutioner.place_order`` with NO value from its caller: it falls
    back to the order's own limit price - for a BUY, whose limit bounds its
    cost. An opening SELL has no such fallback since BUG-01's repair
    (tests/test_direct_path_valuation_rule.py)."""
    pair = trader.executioner.helper_create_order(
        contract, action, quote(contract), None, quantity, limit, False, 0.0, 'global')
    assert isinstance(pair, ContractOrderPair)
    observable = await trader.executioner.place_order(pair, ExecutorCondition.SANITY_CHECK, **kwargs)
    try:
        return await observable.pipe(ops.take(1)), ''
    except Exception as ex:
        return None, str(ex)


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'limit', 'fits'), [
    pytest.param(option, 5.00, 14, id='option-x100'),          # 14 x 5.00 x 100 x 1.4 = 9,800
    pytest.param(stock, 9.00, 793, id='stock'),                # 793 x 9.00 x 1.4 = 9,991.80
    pytest.param(base_stock, 14.00, 714, id='base-currency'),  # 714 x 14.00 = 9,996
])
async def test_an_order_handed_over_without_a_value_is_valued_at_its_limit(desk, instrument, limit, fits):
    trader = desk()
    trade, error = await _through_the_executioner(trader, instrument(), Action.BUY, fits, limit)
    assert error == '' and trade is not None
    assert placed(trader) == [('BUY', float(fits), 'LMT', limit)]

    over = desk()
    trade, error = await _through_the_executioner(over, instrument(), Action.BUY, fits + 1, limit)
    assert trade is None and TOO_CONCENTRATED in error
    assert over.placed == []


@pytest.mark.asyncio
async def test_a_value_handed_to_the_executioner_is_in_the_instruments_currency(desk):
    """The caller's hint is in the instrument's currency; the executioner
    converts it. 7,142 USD is 9,998.80 CAD and fits; 7,143 USD does not."""
    trader = desk()
    trade, error = await _through_the_executioner(
        trader, stock(), Action.BUY, 700, 9.00, position_value_hint=7142.0)
    assert error == '' and sent(trader) == [('BUY', 700.0)]
    over = desk()
    trade, error = await _through_the_executioner(
        over, stock(), Action.BUY, 700, 9.00, position_value_hint=7143.0)
    assert trade is None and TOO_CONCENTRATED in error


@pytest.mark.asyncio
async def test_a_derivative_without_a_multiplier_handed_over_without_a_value_is_not_valued_at_its_limit(desk):
    """The executioner's fallback multiplies the order's limit by the
    contract's multiplier as well. With that multiplier unknown, 1,000
    contracts at 5.00 are not 7,000 CAD."""
    trader = desk()
    trade, error = await _through_the_executioner(trader, option(multiplier=''), Action.BUY, 1000, 5.00)
    assert trade is None and NO_PRICE in error
    assert trader.placed == [] and submissions(trader) == []


# ---------------------------------------------------------------------------
# The submission record (the daily turnover caps sum it)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_the_recorded_notional_carries_the_multiplier_and_the_base_currency(desk):
    trader = desk()
    assert (await direct_order(trader, option(), 'BUY', 14)).is_success()
    assert (await direct_order(trader, second_stock(), 'BUY', 100, 9.00)).is_success()
    first, second = submissions(trader)
    # market order: the cached last trade, 14 x 5.00 x 100 x 1.40
    assert first.metadata['notional'] == pytest.approx(9800.0, rel=1e-12)
    # limit order: its own limit, 100 x 9.00 x 1.40
    assert second.metadata['notional'] == pytest.approx(1260.0, rel=1e-12)
    for record in (first, second):
        assert record.metadata['notional_evaluable'] is True
        assert record.metadata['notional_currency'] == 'BASE'
        assert record.metadata['account'] == trader.ib_account
        assert 'exit_class' not in record.metadata


@pytest.mark.asyncio
async def test_a_submission_that_cannot_be_valued_says_so_rather_than_recording_zero(desk):
    trader = desk(positions=[(stock(), 100)])
    trader.client.ib.tickers = lambda: []                    # nothing in the ticker cache
    assert (await direct_order(trader, stock(), 'SELL', 40)).is_success()
    record, = submissions(trader)
    assert record.metadata['notional_evaluable'] is False
    assert record.metadata['notional'] == 0.0


@pytest.mark.asyncio
async def test_an_exit_in_a_derivative_whose_multiplier_is_unknown_is_recorded_as_not_valued(desk):
    """An exit is never refused, so this one goes out - with a price in the
    ticker cache (5.00). What the record may not do is file 40 contracts as
    40 shares' worth (280 CAD)."""
    nameless = option(multiplier='')
    trader = desk(positions=[(nameless, 100)])
    assert (await direct_order(trader, nameless, 'SELL', 40)).is_success()
    assert sent(trader) == [('SELL', 40.0)]
    record, = submissions(trader)
    assert record.metadata['exit_class'] is True
    assert record.metadata['notional_evaluable'] is False
    assert record.metadata['notional'] == 0.0


# ---------------------------------------------------------------------------
# What is already held or working counts toward the cap
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'action', 'fits'), [
    pytest.param(100, 'BUY', 41, id='adding-to-a-long'),      # (100 + 41) x 10.10 x 1.4 = 1,993.74 of 2,000
    pytest.param(-100, 'SELL', 44, id='adding-to-a-short'),   # (100 + 44) x  9.90 x 1.4 = 1,995.84 of 2,000
])
async def test_an_add_is_judged_on_the_position_it_leaves(desk, held, action, fits):
    """NetLiquidation 20,000 CAD, cap 2,000. The order alone is a third of the
    cap; with the 100 already held it is the whole of it."""
    trader = desk(positions=[(stock(), held)], net_liquidation=20_000.0)
    assert (await direct_order(trader, stock(), action, fits)).is_success()
    assert sent(trader) == [(action, float(fits))]

    over = desk(positions=[(stock(), held)], net_liquidation=20_000.0)
    refused = await direct_order(over, stock(), action, fits + 1)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert over.placed == []


# The adds above stand beside a position LARGER than the order (41 and 44
# beside 100). An order of exactly the position's size is the usual size of
# its close - AGAINST the position. On the position's own side it doubles it.
# With "a BUY of exactly the position's size is its close" (the direction
# forgotten) in the exit classifier that every gate asks, an order that
# doubles a long goes out past this cap as an exit, and no example in the
# package's test files noticed (second follow-up, 2026-12-12).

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
    assert (await direct_order(trader, stock(), action, fits)).is_success()
    assert sent(trader) == [(action, float(fits))]
    record, = submissions(trader)
    assert record.metadata.get('exit_class') is None         # placed as the opening it is

    over = desk(positions=[(stock(), side * (fits + 1))], net_liquidation=20_000.0)
    refused = await direct_order(over, stock(), action, fits + 1)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert over.placed == []


@pytest.mark.asyncio
async def test_a_position_in_another_instrument_or_another_account_does_not_count(desk):
    """The other account's 5,000,000 shares of this stock and our own 1,000 of
    another one leave the full cap for this order."""
    trader = desk(positions=[(second_stock(), 1000)], net_liquidation=20_000.0)
    assert (await direct_order(trader, stock(), 'BUY', 141)).is_success()       # 1,993.74 of 2,000
    refused = await direct_order(desk(positions=[(second_stock(), 1000)], net_liquidation=20_000.0),
                                 stock(), 'BUY', 142)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error


@pytest.mark.asyncio
async def test_a_working_opening_order_on_the_same_side_counts_toward_the_cap(desk):
    """A resting BUY 100 at 9.00 is 1,260 CAD of the 2,000 cap. A second BUY
    at 9.00 has room for 58 more shares (158 x 12.60 = 1,990.80), not 59."""
    trader = desk(net_liquidation=20_000.0)
    assert (await direct_order(trader, stock(), 'BUY', 100, 9.00)).is_success()
    refused = await direct_order(trader, stock(), 'BUY', 59, 9.00)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert (await direct_order(trader, stock(), 'BUY', 58, 9.00)).is_success()
    assert sent(trader) == [('BUY', 100.0), ('BUY', 58.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('unreported', [None, Decimal(0)])
async def test_an_opening_order_the_broker_has_not_reported_on_yet_counts_toward_the_cap(desk, unreported):
    """A just-sent order is PendingSubmit, and until TWS reports on it its
    ``filled`` / ``remaining`` are unset (None in ib_async 3; a native
    PendingSubmit says 0). It is still 100 shares on their way to the market.
    Counted by ``remaining`` alone it is nothing, and the second BUY is judged
    as if the first did not exist: 59 more shares, then 59 more."""
    trader = desk(net_liquidation=20_000.0)
    assert (await direct_order(trader, stock(), 'BUY', 100, 9.00)).is_success()
    first = trader.placed[0]
    first.orderStatus = OrderStatus(orderId=first.order.orderId, status='PendingSubmit',
                                    filled=unreported, remaining=unreported)
    refused = await direct_order(trader, stock(), 'BUY', 59, 9.00)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert (await direct_order(trader, stock(), 'BUY', 58, 9.00)).is_success()
    assert sent(trader) == [('BUY', 100.0), ('BUY', 58.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('remaining', [NAN, float('inf'), Decimal('-1')])
async def test_a_working_order_whose_quantity_cannot_be_read_is_not_counted_as_nothing(desk, remaining):
    """A resting BUY 100 whose remaining quantity the broker reports as
    something that is not a quantity. What it still reserves is unknown, and
    unknown is not zero: the next BUY - one share, 12.60 CAD of a 2,000 CAD
    cap if the first order did not exist - is not judged as if it did not."""
    trader = desk(net_liquidation=20_000.0)
    assert (await direct_order(trader, stock(), 'BUY', 100, 9.00)).is_success()
    first = trader.placed[0]
    first.orderStatus = OrderStatus(orderId=first.order.orderId, status='Submitted',
                                    filled=Decimal(0), remaining=remaining)
    refused = await direct_order(trader, stock(), 'BUY', 1, 9.00)
    assert not refused.is_success()
    assert 'competing reduction quantity is unreadable' in refused.error
    assert sent(trader) == [('BUY', 100.0)] and len(submissions(trader)) == 1


@pytest.mark.asyncio
async def test_a_working_order_on_the_other_side_does_not_count(desk):
    trader = desk(net_liquidation=20_000.0)
    assert (await direct_order(trader, stock(), 'SELL', 100, 12.00)).is_success()   # a resting short offer
    assert (await direct_order(trader, stock(), 'BUY', 141)).is_success()           # the full cap is free
    assert sent(trader) == [('SELL', 100.0), ('BUY', 141.0)]


@pytest.mark.asyncio
async def test_a_working_order_of_the_other_managed_account_does_not_count(desk):
    """The login manages a second account, and that account has a BUY 100
    resting on this very instrument. It is that account's exposure, not this
    one's: the full cap is free here (141 shares, 1,993.74 of 2,000 CAD) - and
    it is still a cap (142 are one too many)."""
    trader = desk(net_liquidation=20_000.0)
    theirs = resting_order(trader, stock(), 'BUY', 100, account=OTHER_ACCOUNT)
    assert (await direct_order(trader, stock(), 'BUY', 141)).is_success()
    assert sent(trader) == [('BUY', 100.0), ('BUY', 141.0)]           # theirs, then ours
    assert theirs.orderStatus.status == 'Submitted'                    # and theirs was not touched
    trader.client.ib.cancelOrder.assert_not_called()

    over = desk(net_liquidation=20_000.0)
    resting_order(over, stock(), 'BUY', 100, account=OTHER_ACCOUNT)
    refused = await direct_order(over, stock(), 'BUY', 142)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error
    assert sent(over) == [('BUY', 100.0)]


@pytest.mark.asyncio
async def test_an_open_is_refused_when_the_position_cannot_be_read(desk):
    """Unreadable is not flat: the value of what is already held is unknown,
    so the concentration of what the order leaves is too."""
    trader = desk()

    def unreadable(account=''):
        raise ConnectionError('positions feed down')

    trader.client.ib.positions = unreadable
    trader.portfolio = None                                   # and no cache to fall back to
    result = await direct_order(trader, stock(), 'BUY', 5)
    assert not result.is_success()
    assert 'aggregate position could not be valued' in result.error
    assert trader.placed == []


# ---------------------------------------------------------------------------
# BUG-01, the harmless direction: decided (the owner's decision 6 of
# 2026-12-13, question 22c; fix unit D79)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_an_opening_that_says_market_and_states_a_limit_is_refused_and_nothing_is_valued(desk):
    """`mmr buy X --market --limit 100 --quantity 700` on a flat instrument.

    Until D79 the builder made a market order of it and the direct path valued
    it at no less than the stray limit (70,000 a share-lot it would never
    cost), so it was refused for its concentration; this test asked for it to
    be valued at the market and PLACED, and was a strict xfail for the owner.
    The owner decided otherwise: an order that opens exposure must say one or
    the other. It is not sent, in the contradiction's own words, and the
    question of what to value it at is gone - the gate is never asked."""
    trader = desk()
    asked = []
    evaluate = trader.risk_gate.evaluate
    trader.risk_gate.evaluate = lambda **kwargs: asked.append(kwargs) or evaluate(**kwargs)
    result = await direct_order(trader, stock(), 'BUY', 700, 100.00, market=True)
    assert not result.is_success()
    assert 'this order says market and states a limit price of 100.0' in result.error
    assert 'nothing was sent for the opening part' in result.error
    assert 'position concentration too high' not in result.error
    assert asked == [], 'an opening that contradicts itself was valued'
    assert placed(trader) == [] and trader.placed == []
