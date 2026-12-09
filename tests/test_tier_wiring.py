"""The approver notional tier, wired: what it values an order at and who it asks.

With ``approver_required_above_usd > 0`` an OPENING order whose server-side
value is above the threshold needs the approver key. Everything rests on that
value (``Trader._tier_notional``) and on the tier being told what is an
opening (``enforce_approver_tier(force_open=...)``). Every existing test of it
used a stock at one price (bid = ask = last = 100), a multiplier of 1 and a
``convert_notional`` replaced by the identity, so none of these could be seen:

    the multiplier ignored             an option valued 100x too low
    bid and ask swapped                a BUY valued at the bid
    no quote + a client limit          valued at the client's own limit
    no FX rate                         the unconverted figure used as dollars
    the opening half of a direct flip  exempted as "an exit"

Here the account is CAD-based (1 USD = 1.40 CAD), quotes have four different
prices, there is an option (x100) and a stock in a third currency, and each
case sits just either side of the threshold - through the real RPC handler,
gates and chokepoint, on both order paths.

The last test is BUG-28: a NaN or infinite threshold switches the tier off.
"""

import asyncio
import math
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ib_async import Stock

from gate_money_fixtures import (
    NAN, ORDER_PATHS, account_rows, base_stock, close_trader, dark, money_trader, option,
    orphan_stock, quote, sent, stock, submissions,
)
from trader.trading.trading_runtime import Trader

KEY = 'server-secret'
NEEDS_KEY = 'exceeds the approver threshold'
NOT_VALUED = 'could not be valued'


def euro_stock():
    """A stock in a third currency: 1 EUR = 1.50 CAD."""
    return Stock('EURO', 'SMART', 'EUR', conId=500)


@pytest.fixture
def desk(tmp_path):
    made = []

    def make(threshold=3000.0, key=KEY, **kwargs):
        kwargs.setdefault('quotes', {})
        kwargs['quotes'].setdefault(500, quote(euro_stock()))
        trader = money_trader(tmp_path / f'desk{len(made)}', **kwargs)
        trader.approver_required_above_usd = threshold
        trader.approver_key = key
        made.append(trader)
        return trader

    yield make
    for trader in made:
        close_trader(trader)


# ---------------------------------------------------------------------------
# The value the tier compares with the threshold
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(('arguments', 'expected'), [
    # the marketable side: a BUY pays the ask, a SELL receives the bid
    ((stock, 'BUY', 10, 'MARKET', None), 101.0),
    ((stock, 'SELL', 10, 'MARKET', None), 99.0),
    ((stock, ' buy ', 10, 'MARKET', None), 101.0),
    ((stock, 'sell', 10, 'market', None), 99.0),
    ((stock, 'BUY', -10, 'MARKET', None), 101.0),            # a size, not a direction
    # a client limit can push the value UP, never down
    ((stock, 'SELL', 10, 'LIMIT', 1.00), 99.0),
    ((stock, 'SELL', 10, 'LIMIT', 12.00), 120.0),
    ((stock, 'BUY', 10, 'LIMIT', 9.00), 101.0),
    ((stock, 'BUY', 10, 'LIMIT', 12.00), 120.0),
    ((stock, 'BUY', 10, 'LMT', 12.00), 120.0),               # the direct path's spelling
    ((stock, 'BUY', 10, 'LIMIT', NAN), 101.0),
    ((stock, 'BUY', 10, 'LIMIT', -5.0), 101.0),
    ((stock, 'BUY', 10, 'LIMIT', 'twelve'), 101.0),
    # a MARKET order has no limit, whatever rides along
    ((stock, 'BUY', 10, 'MARKET', 99.0), 101.0),
    ((stock, 'BUY', 10, ' market ', 99.0), 101.0),
    # the multiplier
    ((option, 'BUY', 6, 'MARKET', None), 3060.0),            # 6 x 5.10 x 100
    ((option, 'SELL', 6, 'MARKET', None), 2940.0),           # 6 x 4.90 x 100
    ((option, 'SELL', 6, 'LIMIT', 6.00), 3600.0),
])
async def test_the_tier_values_an_order_at_the_live_marketable_price(desk, arguments, expected):
    trader = desk()
    instrument, *order = arguments
    notional, evaluable = await trader._tier_notional(instrument(), *order)
    assert evaluable is True
    assert notional == pytest.approx(expected, rel=1e-12)


@pytest.mark.asyncio
@pytest.mark.parametrize(('live', 'action', 'expected'), [
    (dict(ask=NAN), 'BUY', 100.0),                           # no ask: the last trade
    (dict(ask=None), 'BUY', 100.0),
    (dict(ask=-1.0), 'BUY', 100.0),                          # IB's "none"
    (dict(ask=0.0), 'BUY', 100.0),
    (dict(ask=NAN, last=NAN), 'BUY', 95.0),                  # then the close
    (dict(bid=NAN), 'SELL', 100.0),
    (dict(bid=NAN, last=None), 'SELL', 95.0),
    (dict(bid=NAN), 'BUY', 101.0),                           # the other side is irrelevant
    (dict(ask=NAN), 'SELL', 99.0),
])
async def test_the_tier_falls_back_to_the_last_trade_and_then_the_close(desk, live, action, expected):
    trader = desk(quotes={100: quote(stock(), **live)})
    assert await trader._tier_notional(stock(), action, 10, 'MARKET', None) == (
        pytest.approx(expected, rel=1e-12), True)


@pytest.mark.asyncio
async def test_the_budget_anchor_values_at_the_last_trade_and_ignores_the_limit(desk):
    """``anchor='last', limit_pushes_up=False`` is how an approved amount is
    matched: the last trade first, then the marketable side, then the close;
    no client limit; here in the account's base currency."""
    budget = dict(target_currency='BASE', anchor='last', limit_pushes_up=False)
    trader = desk()
    assert await trader._tier_notional(stock(), 'BUY', 10, 'LIMIT', 99.0, **budget) == (
        pytest.approx(140.0, rel=1e-12), True)               # 10 x 10.00 x 1.40
    no_last = desk(quotes={100: quote(stock(), last=NAN)})
    assert await no_last._tier_notional(stock(), 'BUY', 10, 'LIMIT', 99.0, **budget) == (
        pytest.approx(141.4, rel=1e-12), True)               # the ask
    assert await no_last._tier_notional(stock(), 'SELL', 10, 'LIMIT', 99.0, **budget) == (
        pytest.approx(138.6, rel=1e-12), True)               # the bid
    only_close = desk(quotes={100: quote(stock(), last=None, ask=NAN, bid=NAN)})
    assert await only_close._tier_notional(stock(), 'BUY', 10, 'LIMIT', 99.0, **budget) == (
        pytest.approx(133.0, rel=1e-12), True)               # 10 x 9.50 x 1.40


@pytest.mark.asyncio
async def test_the_tier_converts_to_dollars(desk):
    trader = desk(rates={'USD': 1.40, 'EUR': 1.50})
    # 10 x 14.10 CAD = 141 CAD = 100.71 USD;  10 x 10.10 EUR = 151.50 CAD = 108.21 USD
    assert await trader._tier_notional(base_stock(), 'BUY', 10, 'MARKET', None) == (
        pytest.approx(141.0 / 1.4, rel=1e-12), True)
    assert await trader._tier_notional(euro_stock(), 'BUY', 10, 'MARKET', None) == (
        pytest.approx(101.0 * 1.5 / 1.4, rel=1e-12), True)
    # and into the base currency when asked
    assert await trader._tier_notional(stock(), 'BUY', 10, 'MARKET', None, target_currency='BASE') == (
        pytest.approx(141.4, rel=1e-12), True)


@pytest.mark.asyncio
@pytest.mark.parametrize('case', [
    'no-quote', 'no-quote-with-a-client-limit', 'snapshot-fails', 'no-multiplier',
    'no-rate-for-the-instrument', 'no-dollar-rate', 'zero-quantity', 'nan-quantity',
])
async def test_what_the_tier_cannot_value_is_not_evaluable(desk, case):
    trader = desk()
    order = (stock(), 'BUY', 20, 'MARKET', None)
    if case == 'no-quote':
        trader = desk(quotes={100: dark(stock())})
    elif case == 'no-quote-with-a-client-limit':
        trader = desk(quotes={100: dark(stock())})
        order = (stock(), 'SELL', 20, 'LIMIT', 1.00)          # never 20 dollars at the proposer's limit
    elif case == 'snapshot-fails':
        trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('10197'))
        order = (stock(), 'BUY', 20, 'LIMIT', 1.00)
    elif case == 'no-multiplier':
        order = (option(multiplier=''), 'BUY', 1, 'MARKET', None)
    elif case == 'no-rate-for-the-instrument':
        order = (orphan_stock(), 'BUY', 20, 'MARKET', None)
    elif case == 'no-dollar-rate':
        trader = desk(rates={'EUR': 1.50})                    # the account reports no USD rate
        order = (euro_stock(), 'BUY', 20, 'MARKET', None)
    elif case == 'zero-quantity':
        order = (stock(), 'BUY', 0, 'MARKET', None)
    elif case == 'nan-quantity':
        order = (stock(), 'BUY', NAN, 'MARKET', None)
    assert await trader._tier_notional(*order) == (0.0, False)
    if case not in ('zero-quantity', 'nan-quantity'):
        refusal = await trader.enforce_approver_tier(*order, '')
        assert refusal is not None and NOT_VALUED in refusal
        assert await trader.enforce_approver_tier(*order, KEY) is not None    # a key is not a price


# ---------------------------------------------------------------------------
# Through both order paths: just under and just over the threshold
# ---------------------------------------------------------------------------

BOTH_PATHS = pytest.mark.parametrize('path', ['direct', 'proposal'])


@BOTH_PATHS
@pytest.mark.asyncio
async def test_an_option_is_tiered_at_a_hundred_shares_a_contract(desk, path):
    """Threshold 3,000 USD. Five contracts at 5.10 are 2,550; six are 3,060."""
    order = ORDER_PATHS[path]
    under = desk()
    assert (await order(under, option(), 'BUY', 5)).is_success()                  # no key needed
    over = desk()
    refused = await order(over, option(), 'BUY', 6)
    assert not refused.is_success() and NEEDS_KEY in refused.error
    assert '3,060.00' in refused.error and '3,000.00' in refused.error
    assert over.placed == []
    keyed = desk()
    assert (await order(keyed, option(), 'BUY', 6, approver_key=KEY)).is_success()
    assert sent(keyed) == [('BUY', 6.0)]


@BOTH_PATHS
@pytest.mark.asyncio
async def test_a_buy_is_tiered_at_the_ask_and_a_short_at_the_bid(desk, path):
    """Threshold 100 USD, ten shares: 101 at the ask, 99 at the bid."""
    order = ORDER_PATHS[path]
    buy = desk(threshold=100.0)
    refused = await order(buy, stock(), 'BUY', 10)
    assert not refused.is_success() and NEEDS_KEY in refused.error and buy.placed == []
    short = desk(threshold=100.0)
    assert (await order(short, stock(), 'SELL', 10)).is_success()
    assert sent(short) == [('SELL', 10.0)]


@BOTH_PATHS
@pytest.mark.asyncio
async def test_a_lowball_limit_does_not_talk_an_order_under_the_threshold(desk, path):
    """SELL 20 limit 1.00 on a 9.90 bid is a 198-dollar short, not 20 dollars.
    (Threshold 100; NetLiquidation large enough that only the tier can refuse.)"""
    order = ORDER_PATHS[path]
    trader = desk(threshold=100.0, net_liquidation=10_000_000.0)
    refused = await order(trader, stock(), 'SELL', 20, 1.00)
    assert not refused.is_success() and NEEDS_KEY in refused.error
    assert trader.placed == []


@BOTH_PATHS
@pytest.mark.asyncio
async def test_with_no_quote_a_client_limit_is_not_a_valuation(desk, path):
    """Market data dark, BUY 20 limit 1.00. The concentration check accepts a
    BUY limit at its limit; the tier does not take the client's word."""
    order = ORDER_PATHS[path]
    trader = desk(quotes={100: dark(stock())})
    refused = await order(trader, stock(), 'BUY', 20, 1.00)
    assert not refused.is_success() and NOT_VALUED in refused.error
    assert trader.placed == []
    assert not (await order(trader, stock(), 'BUY', 20, 1.00, approver_key=KEY)).is_success()


@BOTH_PATHS
@pytest.mark.asyncio
async def test_an_order_in_a_currency_with_no_dollar_rate_is_refused(desk, path):
    """A EUR stock in an account that reports EUR but no USD rate: 202 EUR is
    303 CAD (inside the cap) and an unknown number of dollars."""
    order = ORDER_PATHS[path]
    trader = desk(rates={'EUR': 1.50})
    refused = await order(trader, euro_stock(), 'BUY', 20)
    assert not refused.is_success() and NOT_VALUED in refused.error
    assert trader.placed == []


@BOTH_PATHS
@pytest.mark.asyncio
async def test_the_threshold_is_compared_with_dollars_not_with_the_local_figure(desk, path):
    """202 EUR is 216.43 USD. Against a threshold of 210 the euro figure would
    pass and the dollar figure does not."""
    order = ORDER_PATHS[path]
    trader = desk(threshold=210.0, rates={'USD': 1.40, 'EUR': 1.50})
    refused = await order(trader, euro_stock(), 'BUY', 20)
    assert not refused.is_success() and NEEDS_KEY in refused.error
    assert '216.43' in refused.error
    assert trader.placed == []
    roomy = desk(threshold=217.0, rates={'USD': 1.40, 'EUR': 1.50})
    assert (await order(roomy, euro_stock(), 'BUY', 20)).is_success()


# ---------------------------------------------------------------------------
# A limit ABOVE the market: each path hands the tier the order's own limit
# ---------------------------------------------------------------------------
#
# The valuation is max(live, limit), and `_tier_notional` is pinned above. What
# is pinned here is the hand-over: each order path has its own call to the tier
# (`TradeExecutioner.place_order` for the direct path, `_place_expressive_order`
# for the other) and passes the limit along itself. With the limit dropped at
# either call - `None` in its place - every case above still passes, because
# none of them has a limit above the market, and this goes out with no key:
#
#     SELL 10 LIMIT 12.00 on a 9.90 bid, threshold 110 USD
#     at the market: 99 USD (under)      where it can fill: 120 USD (over)

@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'at_the_market'), [('SELL', 9.90), ('BUY', 10.10)])
async def test_an_order_whose_limit_is_above_the_market_is_tiered_at_its_limit(
        desk, path, action, at_the_market):
    """Ten shares are 99 USD at the bid and 101 at the ask: under a threshold
    of 110 either way. With a limit of 12.00 the order can fill at 120."""
    order = ORDER_PATHS[path]
    trader = desk(threshold=110.0, net_liquidation=10_000_000.0)
    refused = await order(trader, stock(), action, 10, 12.00)
    assert not refused.is_success()
    assert NEEDS_KEY in refused.error and '120.00' in refused.error and '110.00' in refused.error
    assert trader.placed == [] and submissions(trader) == []

    # the control: the same ten shares with the limit AT the market need no key,
    # so what refused the order above is its limit and nothing else
    control = desk(threshold=110.0, net_liquidation=10_000_000.0)
    assert (await order(control, stock(), action, 10, at_the_market)).is_success()
    assert sent(control) == [(action, 10.0)]

    keyed = desk(threshold=110.0, net_liquidation=10_000_000.0)
    assert (await order(keyed, stock(), action, 10, 12.00, approver_key=KEY)).is_success()
    assert sent(keyed) == [(action, 10.0)]


@BOTH_PATHS
@pytest.mark.asyncio
async def test_the_opening_half_of_a_flip_is_tiered_at_its_limit_too(desk, path):
    """Long 10, SELL 20 LIMIT 12.00, threshold 110, no key. The 10 close. The
    10-share short is 99 USD at the bid and 120 where it can fill."""
    trader = desk(threshold=110.0, positions=[(stock(), 10)], net_liquidation=10_000_000.0)
    result = await ORDER_PATHS[path](trader, stock(), 'SELL', 20, 12.00)
    assert sent(trader) == [('SELL', 10.0)]                  # only the reduction reached the broker
    outcome = result.execution_outcome if path == 'direct' else result.obj
    assert outcome['opening']['status'] == 'REJECTED' and outcome['opening']['quantity'] == 10.0
    assert NEEDS_KEY in outcome['opening']['error'] and '120.00' in outcome['opening']['error']

    control = desk(threshold=110.0, positions=[(stock(), 10)], net_liquidation=10_000_000.0)
    assert (await ORDER_PATHS[path](control, stock(), 'SELL', 20, 9.90)).is_success()
    assert sent(control) == [('SELL', 10.0), ('SELL', 10.0)]


@BOTH_PATHS
@pytest.mark.asyncio
async def test_an_order_exactly_at_the_threshold_needs_no_key(desk, path):
    """A key is required ABOVE the threshold, not at it. The threshold is set
    to the server's own figure for this order (101 USD, to the last bit), then
    to the next number below it."""
    notional, evaluable = await desk()._tier_notional(stock(), 'BUY', 10, 'MARKET', None)
    assert evaluable is True and notional == pytest.approx(101.0, rel=1e-12)

    at = desk(threshold=notional)
    assert (await ORDER_PATHS[path](at, stock(), 'BUY', 10)).is_success()
    assert sent(at) == [('BUY', 10.0)]

    a_hair_under = desk(threshold=math.nextafter(notional, 0.0))
    refused = await ORDER_PATHS[path](a_hair_under, stock(), 'BUY', 10)
    assert not refused.is_success() and NEEDS_KEY in refused.error
    assert a_hair_under.placed == []


# ---------------------------------------------------------------------------
# The key
# ---------------------------------------------------------------------------

@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize(('server_key', 'sent_key', 'opens'), [
    (KEY, KEY, True),
    (KEY, 'WRONG', False),
    (KEY, '', False),
    (KEY, KEY + ' ', False),
    (KEY, ' ' + KEY, False),
    (KEY, KEY.upper(), False),       # the key is compared as it is, not case-folded
    (KEY, KEY.title(), False),
    (KEY, KEY[:-1], False),          # nor is the beginning of the key the key
    (KEY, KEY[1:], False),
    ('', '', False),                 # no key configured: nothing above the threshold opens
    ('', KEY, False),
])
async def test_only_the_configured_key_opens_above_the_threshold(desk, path, server_key, sent_key, opens):
    trader = desk(threshold=100.0, key=server_key)
    result = await ORDER_PATHS[path](trader, stock(), 'BUY', 10, approver_key=sent_key)
    assert result.is_success() is opens
    assert (sent(trader) == [('BUY', 10.0)]) is opens
    if not opens:
        assert NEEDS_KEY in result.error and '101.00' in result.error and '100.00' in result.error


@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize('threshold', [0.0, -1.0])
async def test_a_threshold_of_zero_or_less_is_the_tier_switched_off(desk, path, threshold):
    trader = desk(threshold=threshold, key='')
    assert (await ORDER_PATHS[path](trader, option(), 'BUY', 14)).is_success()
    assert sent(trader) == [('BUY', 14.0)]


# ---------------------------------------------------------------------------
# Exits and the opening half of a flip
# ---------------------------------------------------------------------------

@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'action', 'quantity'), [(500, 'SELL', 500), (500, 'SELL', 20),
                                                          (-500, 'BUY', 500), (-500, 'BUY', 20)])
async def test_an_exit_never_needs_a_key(desk, path, held, action, quantity):
    """Thousands of dollars over the threshold, no key, no configured key."""
    trader = desk(threshold=100.0, key='', positions=[(stock(), held)])
    result = await ORDER_PATHS[path](trader, stock(), action, quantity)
    assert result.is_success(), result.error
    assert sent(trader) == [(action, float(quantity))]
    assert submissions(trader)[0].metadata['exit_class'] is True


@BOTH_PATHS
@pytest.mark.asyncio
async def test_the_opening_half_of_a_flip_needs_the_key_and_the_close_does_not(desk, path):
    """Long 10, SELL 30, threshold 100 USD, no key. The 10 close; the 20-share
    short is 198 USD and is an OPENING - the position read still shows +10,
    which is exactly why the tier has to be told."""
    trader = desk(threshold=100.0, positions=[(stock(), 10)])
    result = await ORDER_PATHS[path](trader, stock(), 'SELL', 30)
    assert sent(trader) == [('SELL', 10.0)]                  # only the reduction reached the broker
    outcome = result.execution_outcome if path == 'direct' else result.obj
    assert outcome['reduction']['status'] == 'SUBMITTED'
    assert outcome['opening']['status'] == 'REJECTED' and outcome['opening']['quantity'] == 20.0
    assert NEEDS_KEY in outcome['opening']['error'] and '198.00' in outcome['opening']['error']


@BOTH_PATHS
@pytest.mark.asyncio
async def test_with_the_key_both_halves_of_a_flip_are_placed(desk, path):
    trader = desk(threshold=100.0, positions=[(stock(), 10)])
    result = await ORDER_PATHS[path](trader, stock(), 'SELL', 30, approver_key=KEY)
    assert result.is_success(), result.error
    assert sent(trader) == [('SELL', 10.0), ('SELL', 20.0)]
    assert result.execution_outcome['opening']['status'] == 'SUBMITTED'


@BOTH_PATHS
@pytest.mark.asyncio
async def test_an_opening_half_under_the_threshold_needs_no_key(desk, path):
    trader = desk(threshold=100.0, positions=[(stock(), 10)])
    result = await ORDER_PATHS[path](trader, stock(), 'SELL', 20)          # the short is 99 USD
    assert result.is_success(), result.error
    assert sent(trader) == [('SELL', 10.0), ('SELL', 10.0)]


# ---------------------------------------------------------------------------
# BUG-28
# ---------------------------------------------------------------------------

def _server(tmp_path, threshold):
    """The real constructor: where a threshold from trader.yaml or the
    environment arrives. Only the broker client is attached afterwards."""
    server = Trader(
        ib_server_address='127.0.0.1', ib_server_port=0, trading_runtime_ib_client_id=7,
        ib_account='DU_REVIEW_FAKE', duckdb_path=str(tmp_path / 'never-opened.duckdb'),
        universe_library='Universes',
        zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=0,
        zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=0,
        zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=0,
        zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=0,
        approver_required_above_usd=threshold, approver_key=KEY)
    broker = SimpleNamespace(positions=lambda account='': [], isConnected=lambda: True)
    broker.accountValues = lambda: account_rows(server, 100_000_000.0)
    server.client = SimpleNamespace(ib=broker, get_snapshot=AsyncMock(return_value=quote(stock())))
    server._positions_synced_ib = broker
    return server


async def _a_ten_million_dollar_open_without_a_key(server):
    return await server.enforce_approver_tier(stock(), 'BUY', 1_000_000, 'MARKET', None, '')


def test_a_server_built_with_a_real_threshold_refuses_a_large_open_without_the_key(tmp_path, monkeypatch):
    """The control for the test below: same constructor, a threshold of 1,000."""
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    server = _server(tmp_path, 1000.0)
    refusal = asyncio.run(_a_ten_million_dollar_open_without_a_key(server))
    assert refusal is not None and NEEDS_KEY in refusal and '10,100,000.00' in refusal
    assert asyncio.run(server.enforce_approver_tier(stock(), 'BUY', 1_000_000, 'MARKET', None, KEY)) is None


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-28: a NaN or +inf approver_required_above_usd is stored unvalidated; every comparison '
    'with it is False, so the tier never asks for a key'))
@pytest.mark.parametrize('threshold', [NAN, float('inf')])
def test_a_threshold_that_is_not_a_number_does_not_switch_the_tier_off(tmp_path, monkeypatch, threshold):
    """Either the server refuses to be built with such a threshold (what the
    risk limits do), or the tier fails closed. What must not happen is a
    10.1-million-dollar open going out with no key because ``x > nan`` is False."""
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    try:
        server = _server(tmp_path, threshold)
    except ValueError:
        return                                               # refused at construction
    refusal = asyncio.run(_a_ten_million_dollar_open_without_a_key(server))
    assert refusal is not None
