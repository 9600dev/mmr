"""The price an order is recorded at is its own instrument's.

Every submission is valued for the audit trail from prices already to hand:
the order's limit or stop, else the instrument's live Ticker in ib_async's
cache (``TradeExecutioner._cached_prices``). The daily turnover caps sum that
figure. The lookup walks the cache and keeps the Ticker whose conId is the
order's - and before this file no test's cache held two instruments, so
"the first Ticker, whoever it belongs to" and "the last one wins" passed
every test, and four existing tests record an order at a neighbour's price
under those implementations without noticing (gap G77).

Here the cache is ib_async's own (``tests/snapshot_path_harness.py``): three
live streams, the order's instrument in the MIDDLE, each filled by tick
messages with bid != ask != last != close, so a record taken from the wrong
Ticker, or from the wrong field of the right one, is a different number. The
order goes through the real Trader, gates and chokepoint of the review
harness; the quote it is valued on comes from the real quote path.

"Its own instrument" is the conId, not the ticker. An option and its
underlying share a symbol, and so do two listings of one company (BHP in
Sydney and in New York); two strikes of one underlying share everything but
the strike. A lookup that keeps the first Ticker with the order's SYMBOL agrees
with the right one whenever every instrument in the cache has a different
ticker - so the second half of this file puts a NAMESAKE (same symbol,
another conId, another price) AHEAD of the order's own Ticker, on opens and
on exits: three option contracts at a 5.00 premium are worth 1,500 to the
turnover budget, not the 3,000 their underlying's 10.00 would make them.
"""
import datetime as dt
from types import SimpleNamespace

import pytest
from ib_async import Option, Position, Stock

from quote_support import live_now
from review.test_review_order_contract import _stock, _trader
from snapshot_path_harness import Wire, stock
from trader.common.ib_compat import new_ticker
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits

OWN = _stock()                                                         # conId 100, USD
CHEAP = stock(900_001, 'CHEAP')                                        # a neighbour at five cents
CHEAP_2 = stock(900_003, 'CHEAP2')                                     # and another
DEAR = stock(900_002, 'DEAR')                                          # a neighbour at five hundred
FOREIGN = Stock('NIPPON', 'SMART', 'JPY', conId=101, primaryExchange='TSEJ')
OPTION = Option('AUDIT', '20261218', 200, 'C', 'SMART', multiplier='100', conId=200, currency='USD')

OWN_QUOTE = dict(bid=9.0, ask=12.0, last=10.0, close=11.0, volume=1_000.0)
CHEAP_QUOTE = dict(bid=0.04, ask=0.06, last=0.05, close=0.07, volume=10.0)
DEAR_QUOTE = dict(bid=499.0, ask=502.0, last=500.0, close=501.0, volume=10.0)
JPY_TO_BASE = 0.0065

# Instruments that share OWN's ticker ('AUDIT') and nothing else. OPTION, above, is one: its underlying is OWN.
NAMESAKE = Stock('AUDIT', 'SMART', 'USD', conId=777, primaryExchange='ARCA')        # a second listing, at twice the price
PENNY_NAMESAKE = Stock('AUDIT', 'SMART', 'USD', conId=778, primaryExchange='PINK')  # ... and one at five cents
NAMESAKE_QUOTE = dict(bid=19.0, ask=22.0, last=20.0, close=21.0, volume=500.0)
PREMIUM = dict(bid=4.9, ask=5.1, last=5.0, close=4.5, volume=40.0)                  # the option's own quote
# ... and one that shares everything with OPTION but its strike and its conId: symbol, security type, expiry,
# right, multiplier, exchange and currency are the same.
OTHER_STRIKE = Option('AUDIT', '20261218', 150, 'C', 'SMART', multiplier='100', conId=201, currency='USD')
OTHER_STRIKE_PREMIUM = dict(bid=51.5, ask=52.5, last=52.0, close=51.0, volume=4.0)


def _world(*, held=0, portfolio_value=1_000_000, streams=((CHEAP, CHEAP_QUOTE), (OWN, OWN_QUOTE), (DEAR, DEAR_QUOTE)),
           contract=OWN, limits=None):
    """The review harness's real Trader over ib_async's real ticker cache.

    ``streams`` are opened in order, so that order is the cache's; the
    default puts the order's instrument between two neighbours."""
    trader = _trader(held=0, gate_enabled=True, portfolio_value=portfolio_value)
    trader.startup_time = dt.datetime.now()      # the review fixture has none; a refusal's exception reads it
    if limits is not None:
        trader.risk_gate = RiskGate(limits, trader.event_store)
    if held:
        trader.get_positions = lambda: [Position(trader.ib_account, contract, held, 10)]
    wire = Wire(account=trader.ib_account)
    for instrument, quote in streams:
        wire.quote(wire.open_stream(instrument), **quote)
    trader.client.ib.tickers = wire.ib.tickers           # ib_async's cache, not a list a test wrote
    trader.client.get_snapshot = wire.rx.get_snapshot    # the real quote path (a live stream answers at once)
    trader.client.ib.accountValues = lambda: [
        SimpleNamespace(account=trader.ib_account, tag='NetLiquidation', currency='USD', value=str(portfolio_value)),
        SimpleNamespace(account=trader.ib_account, tag='ExchangeRate', currency='JPY', value=str(JPY_TO_BASE)),
        SimpleNamespace(account='DU_SOMEBODY_ELSE', tag='ExchangeRate', currency='JPY', value='99'),
    ]
    return trader, wire


async def _place(trader, path, contract, action, quantity, *, limit=None):
    if path == 'expressive':
        spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
        return await trader.place_expressive_order(contract, action, quantity, spec)
    return await TraderServiceApi(trader).place_order_simple(
        contract, action, equity_amount=None, quantity=quantity, limit_price=limit, market_order=limit is None)


def _records(trader):
    return [event.metadata for event in trader.event_store.events if event.event_type == EventType.ORDER_SUBMITTED]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct'])
async def test_a_market_open_is_recorded_at_its_own_instruments_price_not_a_neighbours(path):
    trader, wire = _world()
    try:
        cached = [ticker.contract.conId for ticker in wire.ib.tickers()]
        assert cached == [CHEAP.conId, OWN.conId, DEAR.conId], 'the fixture: the order\'s Ticker is neither first nor last'
        result = await _place(trader, path, OWN, 'BUY', 100)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True and record['notional_currency'] == 'BASE'
        assert record['notional'] == 100 * 10.0, (
            '100 x the last trade of the ORDER\'s instrument; 5 would be CHEAP\'s price and 50,000 DEAR\'s')
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('others', [
    ((CHEAP, CHEAP_QUOTE),), ((DEAR, DEAR_QUOTE),), ((CHEAP, CHEAP_QUOTE), (DEAR, DEAR_QUOTE)), (),
    ((NAMESAKE, NAMESAKE_QUOTE),), ((OPTION, PREMIUM), (NAMESAKE, NAMESAKE_QUOTE)),
], ids=['one-cheap-neighbour', 'one-dear-neighbour', 'two-neighbours', 'empty-cache',
        'a-namesake', 'its-own-option-and-a-namesake'])
async def test_an_instrument_with_no_stream_of_its_own_is_recorded_as_not_evaluable(others):
    """An exit (no price needed to place it) of an instrument nothing is
    streaming: there is no price to hand, and a neighbour's is not one -
    whether or not the neighbour carries the same ticker."""
    trader, wire = _world(held=100, streams=others)
    try:
        result = await _place(trader, 'expressive', OWN, 'SELL', 100)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is False and record['notional'] == 0.0
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('quote, expected', [
    (dict(bid=9.0, ask=12.0, last=10.0, close=11.0), 10.0),         # the last trade first
    (dict(bid=9.0, ask=12.0, last=-1, close=11.0), 11.0),           # no last trade today (IBKR: -1): the close
    (dict(bid=9.0, ask=12.0), 12.0),                                # neither: the ask
    (dict(bid=9.0, ask=-1), 9.0),                                   # no offer (IBKR: -1): the bid
    (dict(bid=-1, ask=-1, last=-1), None),                          # IBKR has spoken and there is no price
], ids=['last', 'close', 'ask', 'bid', 'none'])
async def test_a_market_exit_is_recorded_at_the_first_real_price_of_its_own_ticker(quote, expected):
    """last, close, ask, bid - of the order's own Ticker, skipping what is not
    a price. The neighbours hold a real last throughout."""
    trader, wire = _world(held=100, streams=((CHEAP, CHEAP_QUOTE), (OWN, quote), (DEAR, DEAR_QUOTE)))
    try:
        result = await _place(trader, 'expressive', OWN, 'SELL', 100)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        if expected is None:
            assert record['notional_evaluable'] is False and record['notional'] == 0.0
        else:
            assert record['notional_evaluable'] is True and record['notional'] == 100 * expected
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
async def test_a_limit_order_is_recorded_at_its_limit_whatever_is_streaming():
    trader, wire = _world(held=100)
    try:
        result = await _place(trader, 'expressive', OWN, 'SELL', 40, limit=13.5)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True and record['notional'] == 40 * 13.5
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('contract, quote, quantity, expected', [
    (FOREIGN, dict(bid=2_990.0, ask=3_010.0, last=3_000.0, close=2_950.0), 100, 100 * 3_000.0 * JPY_TO_BASE),
    (OPTION, dict(bid=4.9, ask=5.1, last=5.0, close=4.5), 3, 3 * 5.0 * 100),
], ids=['a-yen-stock', 'an-option-x100'])
async def test_the_record_is_in_the_base_currency_and_counts_the_multiplier(contract, quote, quantity, expected):
    """Not a unit world: the instrument's own price, times its multiplier,
    converted at THIS account's rate (another account's rate is in the feed)."""
    trader, wire = _world(held=quantity, contract=contract,
                          streams=((CHEAP, CHEAP_QUOTE), (contract, quote), (DEAR, DEAR_QUOTE)))
    try:
        result = await _place(trader, 'expressive', contract, 'SELL', quantity)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True
        assert record['notional'] == pytest.approx(expected)
    finally:
        trader.order_tracker.close(timeout=1)


# --------------------------------------------------------------------------- its own instrument is the conId, not the ticker
@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct'])
@pytest.mark.parametrize('ordered, quote, ahead, ahead_quote, expected', [
    (NAMESAKE, NAMESAKE_QUOTE, OWN, OWN_QUOTE, 100 * 20.0),
    (OWN, OWN_QUOTE, NAMESAKE, NAMESAKE_QUOTE, 100 * 10.0),
], ids=['the-second-listing', 'the-first-listing'])
async def test_a_market_open_is_recorded_at_its_own_price_when_a_namesake_streams_ahead_of_it(
        path, ordered, quote, ahead, ahead_quote, expected):
    """Two listings of one ticker, the OTHER one first in the cache. 100
    shares at 20.00 are 2,000 and 100 at 10.00 are 1,000, whichever listing
    happened to be streamed first."""
    trader, wire = _world(streams=((ahead, ahead_quote), (ordered, quote), (DEAR, DEAR_QUOTE)))
    try:
        cached = [(ticker.contract.symbol, ticker.contract.conId) for ticker in wire.ib.tickers()]
        assert cached[:2] == [('AUDIT', ahead.conId), ('AUDIT', ordered.conId)], (
            'the fixture: the same ticker twice, the order\'s own Ticker second')
        result = await _place(trader, path, ordered, 'BUY', 100)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True
        assert record['notional'] == expected, (
            f'100 x the last trade of conId {ordered.conId}; {100 * ahead_quote["last"]:,.0f} is the price of '
            f'conId {ahead.conId}, which only shares its ticker')
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct'])
@pytest.mark.parametrize('ahead, ahead_quote', [(OWN, OWN_QUOTE), (OTHER_STRIKE, OTHER_STRIKE_PREMIUM)],
                         ids=['its-underlying-ahead', 'another-strike-ahead'])
async def test_an_option_exit_is_recorded_at_its_own_premium_not_at_a_namesakes_price(path, ahead, ahead_quote):
    """The commonest namesakes there are. An option's symbol IS its
    underlying's, and a book that holds the option usually streams the stock;
    two strikes of one underlying differ in nothing but the strike and the
    conId. SELL 3 contracts at a 5.00 premium x100 is 1,500 - valued at the
    underlying's 10.00 it would be 3,000, at the other strike's 52.00
    premium 15,600."""
    trader, wire = _world(held=3, contract=OPTION, streams=((ahead, ahead_quote), (OPTION, PREMIUM), (DEAR, DEAR_QUOTE)))
    try:
        cached = [(ticker.contract.symbol, ticker.contract.conId) for ticker in wire.ib.tickers()]
        assert cached[:2] == [('AUDIT', ahead.conId), ('AUDIT', OPTION.conId)], 'the fixture: the namesake first'
        result = await _place(trader, path, OPTION, 'SELL', 3)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True
        assert record['notional'] == pytest.approx(3 * 5.0 * 100), (
            f'recorded {record["notional"]}: 3 x the last {ahead_quote["last"]} of conId {ahead.conId} x100 is '
            f'{3 * ahead_quote["last"] * 100:,.0f}')
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct'])
async def test_a_stock_exit_is_recorded_at_its_own_price_when_its_option_streams_ahead_of_it(path):
    """... and the other way round: SELL 100 shares at 10.00 is 1,000, not the
    500 that 100 x the option's 5.00 premium would make it."""
    trader, wire = _world(held=100, streams=((OPTION, PREMIUM), (OWN, OWN_QUOTE), (DEAR, DEAR_QUOTE)))
    try:
        cached = [(ticker.contract.symbol, ticker.contract.conId) for ticker in wire.ib.tickers()]
        assert cached[:2] == [('AUDIT', OPTION.conId), ('AUDIT', OWN.conId)], 'the fixture: the option first'
        result = await _place(trader, path, OWN, 'SELL', 100)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True and record['notional'] == 100 * 10.0, record['notional']
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct'])
@pytest.mark.parametrize('cheap', [CHEAP, PENNY_NAMESAKE], ids=['another-ticker-ahead', 'a-namesake-ahead'])
async def test_the_daily_opening_budget_is_spent_at_the_orders_own_price(path, cheap):
    """The harm: the turnover cap sums the recorded figure. Two market opens
    of 100 shares at about 10 against a 1,500 daily budget - the second must
    be refused. Recorded at the five-cent neighbour's price the first open
    costs the budget 5 and the cap is exceeded without a word - and the
    neighbour may carry the order's own ticker."""
    limits = RiskLimits(max_daily_open_notional=1_500.0)
    trader, wire = _world(limits=limits, streams=((cheap, CHEAP_QUOTE), (OWN, OWN_QUOTE), (CHEAP_2, CHEAP_QUOTE)))
    try:
        first = await _place(trader, path, OWN, 'BUY', 100)
        assert first.is_success(), first.error
        try:
            second = await _place(trader, path, OWN, 'BUY', 100)
            refusal = '' if second.is_success() else str(second.error)
        except Exception as ex:                  # noqa: BLE001 - the direct path raises its refusals
            refusal = str(ex)
        assert len(trader.placed) == 1, 'the second open went out: the day\'s budget was not charged for the first'
        assert 'turnover' in refusal.lower() or 'notional' in refusal.lower(), refusal
    finally:
        trader.order_tracker.close(timeout=1)


# --------------------------------------------------------------------------- as the code stands: no book, a last trade
NO_BOOK = dict(bid=-1, ask=-1, last=10.0, close=11.0, volume=1_000.0)      # after the close, as IBKR words it


@pytest.mark.asyncio
async def test_today_a_market_open_with_no_book_is_valued_behind_ibkrs_minus_one_on_the_expressive_path_only():
    """PIN OF TODAY'S BEHAVIOUR, for the owner (decision 14) - not a statement
    that it is right.

    After the close a stream holds bid = ask = -1 beside the day's last trade.
    The expressive path values a market open at the marketable side, then the
    last trade, then the previous close: IBKR's "no quote" is passed over and
    the order is judged on the prices behind it - placed when it is inside the
    position cap at both, refused when it is over the cap at both, and
    recorded at the last. The direct path reads the book and nothing behind
    it: there the same order has no value, and is refused whatever its size.

    That -1 is never TAKEN for a price is the invariant
    (tests/invariants/test_no_quote_is_not_a_price.py). That the search goes
    on past it - on one order path and not on the other - is a choice nothing
    else pins: stopping at the -1 on the expressive path refuses the open,
    which is safe, and changes what an order sent after hours does."""
    streams = ((CHEAP, CHEAP_QUOTE), (OWN, NO_BOOK), (DEAR, DEAR_QUOTE))

    # the cap is 10% of 1,000,000. 9,000 shares are 90,000 at the last and 99,000 at the close: inside it at both
    trader, wire = _world(streams=streams)
    try:
        result = await _place(trader, 'expressive', OWN, 'BUY', 9_000)
        assert result.is_success(), f'a market open inside the cap at every price behind the -1 was refused: {result.error}'
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True and record['notional'] == 9_000 * 10.0
    finally:
        trader.order_tracker.close(timeout=1)

    # 12,000 shares are 120,000 at the last and 132,000 at the close: over it at both
    trader, wire = _world(streams=streams)
    try:
        result = await _place(trader, 'expressive', OWN, 'BUY', 12_000)
        assert not result.is_success() and trader.placed == [] and _records(trader) == []
    finally:
        trader.order_tracker.close(timeout=1)

    # the direct path: 100 shares - 1,000 at any price here - and no value to judge them at
    trader, wire = _world(streams=streams)
    try:
        try:
            result = await _place(trader, 'direct', OWN, 'BUY', 100)
            refused = not result.is_success()
        except Exception as ex:                  # noqa: BLE001 - the direct path raises its refusals
            assert not isinstance(ex, (AttributeError, NameError, KeyError, TypeError)), (
                f'not a refusal - the order path fell over: {ex!r}')
            refused = True
        assert refused and trader.placed == [] and _records(trader) == []
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct'])
async def test_an_opening_judged_on_a_one_time_quote_is_recorded_at_that_quote(path):
    """No stream of its own (PFE on the paper stack, 2026-12-22): the quote the
    opening was judged on leaves no Ticker in the cache, and the submission was
    recorded as not evaluable - which a daily turnover cap refuses the day's
    next opening over until the order fills."""
    trader, wire = _world(streams=((CHEAP, CHEAP_QUOTE), (DEAR, DEAR_QUOTE)))
    one_time = new_ticker(OWN)
    for name, value in OWN_QUOTE.items():
        setattr(one_time, name, value)

    async def snapshot(contract, delayed=False):
        assert contract.conId == OWN.conId
        return live_now(one_time)
    trader.client.get_snapshot = snapshot
    try:
        result = await _place(trader, path, OWN, 'BUY', 100)
        assert result.is_success(), result.error
        assert OWN.conId not in [ticker.contract.conId for ticker in wire.ib.tickers()]
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True and record['notional'] == 100 * 10.0
    finally:
        trader.order_tracker.close(timeout=1)
