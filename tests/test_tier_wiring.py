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
import logging
import math
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from ib_async import Stock

from gate_money_fixtures import (
    NAN, ORDER_PATHS, account_rows, base_stock, close_trader, dark, money_trader, option,
    orphan_stock, quote, sent, stock, submissions,
)
from quote_support import live_at_each_read, live_now
from trader.trading.executioner import TradeExecutioner
from trader.trading.order_math import order_notional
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


# ---------------------------------------------------------------------------
# What the tier reads from the snapshot, and what it does when it cannot
# ---------------------------------------------------------------------------
#
# Three things about the read are behaviour, and the first extraction of this
# valuation into a pure function changed two of them without a test noticing
# (found in review, 2026-12-10):
#
#   * only the side the order trades against is read. A snapshot object that
#     lacks the OTHER side is still a quote for this order;
#   * the walk is lazy: the first field that is a price ends it, and a field
#     after it is never looked at;
#   * anything that goes wrong on the way - the request fails, the side the
#     order trades against is not there, a field cannot be read as a number at
#     all - is "no live price": one warning, (0.0, False), an open refused.
#     It is never an exception out of the tier.

class _NotANumber:
    """A field whose float() raises something that is neither TypeError nor
    ValueError - what an integer too large for a double does, by another route."""

    def __float__(self):
        raise RuntimeError('this field has no float')

    def __repr__(self):
        return '_NotANumber()'


def _snapshot_of(**fields):
    """A snapshot with exactly these attributes and no others."""
    return {100: SimpleNamespace(contract=stock(), **fields)}


NO_SNAPSHOT = 'approver tier: no snapshot price to value order'


@pytest.mark.asyncio
@pytest.mark.parametrize(('fields', 'action', 'expected'), [
    (dict(ask=10.10, last=10.00, close=9.50), 'BUY', 101.0),          # no `bid` attribute at all
    (dict(bid=9.90, last=10.00, close=9.50), 'SELL', 99.0),           # no `ask` attribute
    (dict(ask=10.10), 'BUY', 101.0),                                  # nothing but the side it trades against
    (dict(bid=9.90), 'SELL', 99.0),
    (dict(ask=NAN, last=10.00), 'BUY', 100.0),                        # ... and its fallbacks still apply
    (dict(bid=None, close=9.50), 'SELL', 95.0),
])
async def test_a_snapshot_without_the_side_the_order_does_not_trade_against_is_still_a_quote(
        desk, caplog, fields, action, expected):
    trader = desk(quotes=_snapshot_of(**fields))
    with caplog.at_level('WARNING'):
        assert await trader._tier_notional(stock(), action, 10, 'MARKET', None) == (
            pytest.approx(expected, rel=1e-12), True)
    assert NO_SNAPSHOT not in caplog.text
    assert await trader.enforce_approver_tier(stock(), action, 10, 'MARKET', None, '') is None


@pytest.mark.asyncio
@pytest.mark.parametrize(('fields', 'action'), [
    (dict(bid=9.90, last=10.00, close=9.50), 'BUY'),                  # the ask is not there to be read
    (dict(ask=10.10, last=10.00, close=9.50), 'SELL'),
    (dict(last=10.00, close=9.50), 'BUY'),
])
async def test_a_snapshot_without_the_side_the_order_trades_against_is_no_live_price(
        desk, caplog, fields, action):
    """Not the last trade instead: an object without that side is not a quote."""
    trader = desk(quotes=_snapshot_of(**fields))
    with caplog.at_level('WARNING'):
        assert await trader._tier_notional(stock(), action, 10, 'MARKET', None) == (0.0, False)
    assert caplog.text.count(NO_SNAPSHOT) == 1
    refusal = await trader.enforce_approver_tier(stock(), action, 10, 'LIMIT', 1.00, KEY)
    assert refusal is not None and NOT_VALUED in refusal


@pytest.mark.asyncio
@pytest.mark.parametrize(('live', 'action'), [
    (dict(ask=10 ** 400), 'BUY'),                                     # too large for a double
    (dict(ask=_NotANumber()), 'BUY'),
    (dict(bid=-(10 ** 400)), 'SELL'),
    (dict(ask=NAN, last=10 ** 400), 'BUY'),                           # reached after an unset ask
    (dict(ask=None, last=None, close=_NotANumber()), 'BUY'),
])
async def test_a_quote_field_that_cannot_be_read_as_a_number_is_no_live_price_not_an_error(
        desk, caplog, live, action):
    """The last trade (10.00) and the close (9.50) are prices, and are not
    used: the walk ended on the field that could not be read."""
    trader = desk(quotes={100: quote(stock(), **live)})
    with caplog.at_level('WARNING'):
        assert await trader._tier_notional(stock(), action, 10, 'MARKET', None) == (0.0, False)
    assert caplog.text.count(NO_SNAPSHOT) == 1
    refusal = await trader.enforce_approver_tier(stock(), action, 10, 'MARKET', None, '')
    assert refusal is not None and NOT_VALUED in refusal


@pytest.mark.asyncio
@pytest.mark.parametrize(('live', 'action', 'expected'), [
    (dict(last=10 ** 400), 'BUY', 101.0),                             # the ask is a price: the walk ends there
    (dict(close=_NotANumber()), 'BUY', 101.0),
    (dict(ask=_NotANumber()), 'SELL', 99.0),                          # the other side is never read
    (dict(ask=NAN, close=10 ** 400), 'BUY', 100.0),                   # the last trade ends it
])
async def test_a_field_after_the_first_usable_price_is_never_looked_at(desk, caplog, live, action, expected):
    trader = desk(quotes={100: quote(stock(), **live)})
    with caplog.at_level('WARNING'):
        assert await trader._tier_notional(stock(), action, 10, 'MARKET', None) == (
            pytest.approx(expected, rel=1e-12), True)
    assert NO_SNAPSHOT not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_with_the_budget_anchor_the_side_traded_against_is_not_looked_at_after_a_last_trade(
        desk, caplog, action):
    """``anchor='last'`` walks the last trade FIRST. The side the order trades
    against comes after it and is never coerced - so a bid or an ask that
    cannot be read at all is not an error for this valuation. (A contract
    clause that re-read the quote in its own order made it one.)"""
    budget = dict(target_currency='BASE', anchor='last', limit_pushes_up=False)
    trader = desk(quotes={100: quote(stock(), bid=10 ** 400, ask=_NotANumber())})
    with caplog.at_level('WARNING'):
        assert await trader._tier_notional(stock(), action, 10, 'LIMIT', 99.0, **budget) == (
            pytest.approx(140.0, rel=1e-12), True)             # 10 x 10.00 x 1.40
    assert NO_SNAPSHOT not in caplog.text


@pytest.mark.asyncio
async def test_a_snapshot_request_that_fails_or_answers_nothing_is_no_live_price(desk, caplog):
    trader = desk()
    with caplog.at_level('WARNING'):
        trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('10197: no market data'))
        assert await trader._tier_notional(stock(), 'BUY', 10, 'LIMIT', 1.00) == (0.0, False)
        trader.client.get_snapshot = AsyncMock(return_value=None)
        assert await trader._tier_notional(stock(), 'SELL', 10, 'LIMIT', 1.00) == (0.0, False)
    assert caplog.text.count(NO_SNAPSHOT) == 2
    assert trader.client.get_snapshot.await_count == 1                # asked once, not again


def _tier_notional_at_a46ee8a(trader, contract, action, quantity, order_type, limit_price,
                              target_currency='USD', anchor='marketable', limit_pushes_up=True):
    """trading_runtime.py@a46ee8a, ``Trader._tier_notional``, lines 1926-1972,
    as it stood before any of it was extracted (``self`` is ``trader``; the
    snapshot is requested through the same client). Frozen: it is what
    "behaviour-preserving" is measured against."""
    async def inline():
        multiplier = TradeExecutioner._multiplier(contract)

        act = str(action).strip().upper()
        snapshot_price = None
        try:
            tick = await trader.client.get_snapshot(contract)
            marketable = tick.ask if act == 'BUY' else tick.bid
            last = getattr(tick, 'last', None)
            candidates = ((last, marketable) if anchor == 'last' else (marketable, last))
            for candidate in (*candidates, getattr(tick, 'close', None)):
                try:
                    price = float(candidate)
                except (TypeError, ValueError):
                    continue
                if math.isfinite(price) and price > 0:
                    snapshot_price = price
                    break
        except Exception as ex:
            logging.warning(
                'approver tier: no snapshot price to value order: %s', ex)

        limit_val = None
        if limit_pushes_up and str(order_type).strip().upper() != 'MARKET':
            try:
                lp = float(limit_price)
                if math.isfinite(lp) and lp > 0:
                    limit_val = lp
            except (TypeError, ValueError):
                pass

        if snapshot_price is None:
            return (0.0, False)
        price = max(snapshot_price, limit_val) if limit_val is not None else snapshot_price
        notional, evaluable = order_notional((price,), quantity, multiplier)
        converted = trader.convert_notional(notional, contract.currency, target_currency) if evaluable else None
        return (converted, True) if converted is not None else (0.0, False)

    return inline()


class _Warnings(logging.Handler):
    """The 'no snapshot price' warnings one call logs."""

    def __init__(self):
        super().__init__(level=logging.WARNING)
        self.lines = []

    def emit(self, record):
        if record.getMessage().startswith(NO_SNAPSHOT):
            self.lines.append(record.getMessage())


def _what_happened(trader, call, tick, mode):
    """Run one valuation against one snapshot: its value or its exception
    (type and text), how often the snapshot was asked for, and the warnings."""
    async def snapshot(contract, *args, **kwargs):
        if mode == 'raises':
            raise RuntimeError('10197: no market data')
        return None if mode == 'none' else live_now(tick)      # received at this read, live

    trader.client.get_snapshot = AsyncMock(side_effect=snapshot)
    heard = _Warnings()
    logging.getLogger().addHandler(heard)
    try:
        try:
            outcome = ('value', asyncio.run(call()))
        except Exception as ex:
            outcome = ('raised', type(ex).__name__, str(ex))
    finally:
        logging.getLogger().removeHandler(heard)
    return outcome, trader.client.get_snapshot.await_count, heard.lines


def _same_outcome(a, b):
    """Equal, where NaN equals NaN."""
    if isinstance(a, tuple) and isinstance(b, tuple):
        return len(a) == len(b) and all(_same_outcome(x, y) for x, y in zip(a, b))
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b):
        return True
    return type(a) is type(b) and a == b


_MISSING = object()
_field = st.one_of(
    st.integers(min_value=1, max_value=100_000).map(lambda cents: cents / 100),
    st.integers(min_value=1, max_value=100_000).map(lambda cents: cents / 100),
    st.sampled_from([None, NAN, float('inf'), -float('inf'), -1.0, 0.0, -0.0, 'abc', '12.5', '',
                     Decimal('10.25'), 7, 0, True, 2 ** 53 + 1, 10 ** 400, -(10 ** 400), 5e-324,
                     1.7976931348623157e308]),
    st.floats(allow_nan=True, allow_infinity=True),
    st.just(_MISSING),
    st.builds(_NotANumber),
)
_size = st.one_of(
    st.integers(min_value=-5, max_value=10 ** 6),
    st.floats(min_value=-1e6, max_value=1e6),
    st.sampled_from([0, 0.0, NAN, float('inf'), 2 ** 53 + 1, 10 ** 400, '10', 'ten', None, Decimal('7')]),
)
_TIER_CONTRACTS = {
    'stock': stock, 'option': option, 'option-no-multiplier': lambda: option(multiplier=''),
    'base': base_stock, 'no-rate': orphan_stock, 'euro': euro_stock,
}


@pytest.fixture(scope='module')
def tier_server(tmp_path_factory):
    trader = money_trader(tmp_path_factory.mktemp('tier-read'), rates={'USD': 1.40, 'EUR': 1.50})
    yield trader
    close_trader(trader)


@settings(max_examples=1500, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(bid=_field, ask=_field, last=_field, close=_field,
       mode=st.sampled_from(['ok'] * 8 + ['raises', 'none']),
       instrument=st.sampled_from(sorted(_TIER_CONTRACTS)),
       action=st.sampled_from(['BUY', 'SELL', 'buy', ' sell ', 'Sell', 'HOLD', '', None, 5]),
       quantity=_size,
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'MKT', 'LMT', ' market ', 'limit', '', None]),
       limit=_field,
       target=st.sampled_from(['USD', 'USD', 'BASE', 'EUR', 'SEK', '']),
       anchor=st.sampled_from(['marketable', 'marketable', 'last', 'other']),
       pushes=st.booleans())
@example(bid=_MISSING, ask=10.10, last=10.00, close=9.50, mode='ok', instrument='stock', action='BUY',
         quantity=10, order_type='MARKET', limit=None, target='USD', anchor='marketable', pushes=True)
@example(bid=9.90, ask=_MISSING, last=10.00, close=9.50, mode='ok', instrument='stock', action='SELL',
         quantity=10, order_type='LIMIT', limit=12.0, target='USD', anchor='marketable', pushes=True)
@example(bid=9.90, ask=10 ** 400, last=10.00, close=9.50, mode='ok', instrument='stock', action='BUY',
         quantity=10, order_type='MARKET', limit=None, target='USD', anchor='marketable', pushes=True)
@example(bid=9.90, ask=10.10, last=_NotANumber(), close=9.50, mode='ok', instrument='option', action='BUY',
         quantity=6, order_type='MARKET', limit=None, target='BASE', anchor='last', pushes=False)
@example(bid=9.90, ask=10.10, last=10.00, close=9.50, mode='ok', instrument='stock', action='BUY',
         quantity=10, order_type='LIMIT', limit=10 ** 400, target='USD', anchor='marketable', pushes=True)
@example(bid=_MISSING, ask=_NotANumber(), last=0.01, close=_MISSING, mode='ok', instrument='base',
         action='BUY', quantity=1, order_type='MARKET', limit=_MISSING, target='USD', anchor='last',
         pushes=False)                                 # found by this property: a clause that re-read the ask
def test_the_tier_notional_is_what_the_inline_code_returned_for_any_snapshot(
        tier_server, bid, ask, last, close, mode, instrument, action, quantity, order_type, limit,
        target, anchor, pushes):
    """``Trader._tier_notional`` - the snapshot read, the pure valuation, the
    currency conversion - against the method as it stood at a46ee8a, on
    snapshots with missing attributes, fields that are not numbers and fields
    that cannot be coerced at all: the same value or the same exception, the
    same number of snapshot requests, the same warnings."""
    fields = {name: value for name, value in
              (('bid', bid), ('ask', ask), ('last', last), ('close', close)) if value is not _MISSING}
    tick = SimpleNamespace(contract=stock(), **fields)
    contract = _TIER_CONTRACTS[instrument]()
    order = (contract, action, quantity, order_type, limit, target, anchor, pushes)
    now = _what_happened(tier_server, lambda: tier_server._tier_notional(*order), tick, mode)
    then = _what_happened(tier_server, lambda: _tier_notional_at_a46ee8a(tier_server, *order), tick, mode)
    assert _same_outcome(now, then), f'now {now}\nthen {then}'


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


# The four flips above are SELLs through a long. The other direction takes the
# same lines with another answer from the position read - a BUY against a
# short is "an exit" to the classifier until the short is covered - and until
# a follow-up to the review of 2026-12-10 no example sent one over the
# threshold: with the opening half of a BUY through a short exempted at the
# tier, every example in this file passed, and the property in
# tests/invariants/test_gate_valuation.py passed under one Hypothesis seed in
# twelve.

@BOTH_PATHS
@pytest.mark.asyncio
async def test_the_opening_half_of_a_buy_through_a_short_needs_the_key_and_the_cover_does_not(desk, path):
    """Short 10, BUY 20, threshold 100 USD, no key. The 10 cover; the ten
    that open a long are 101 USD at the ask and are an OPENING."""
    trader = desk(threshold=100.0, positions=[(stock(), -10)])
    result = await ORDER_PATHS[path](trader, stock(), 'BUY', 20)
    assert sent(trader) == [('BUY', 10.0)]                   # only the cover reached the broker
    outcome = result.execution_outcome if path == 'direct' else result.obj
    assert outcome['reduction']['status'] == 'SUBMITTED'
    assert outcome['opening']['status'] == 'REJECTED' and outcome['opening']['quantity'] == 10.0
    assert NEEDS_KEY in outcome['opening']['error'] and '101.00' in outcome['opening']['error']
    assert [record.metadata.get('exit_class') for record in submissions(trader)] == [True]


@BOTH_PATHS
@pytest.mark.asyncio
async def test_with_the_key_both_halves_of_a_buy_through_a_short_are_placed(desk, path):
    trader = desk(threshold=100.0, positions=[(stock(), -10)])
    result = await ORDER_PATHS[path](trader, stock(), 'BUY', 20, approver_key=KEY)
    assert result.is_success(), result.error
    assert sent(trader) == [('BUY', 10.0), ('BUY', 10.0)]
    assert [record.metadata.get('exit_class') for record in submissions(trader)] == [True, None]


@BOTH_PATHS
@pytest.mark.asyncio
async def test_an_opening_half_of_a_buy_through_a_short_under_the_threshold_needs_no_key(desk, path):
    """One share fewer: the nine that open are 90.90 USD."""
    trader = desk(threshold=100.0, positions=[(stock(), -10)])
    result = await ORDER_PATHS[path](trader, stock(), 'BUY', 19)
    assert result.is_success(), result.error
    assert sent(trader) == [('BUY', 10.0), ('BUY', 9.0)]


# ---------------------------------------------------------------------------
# An order that ADDS to a position
# ---------------------------------------------------------------------------
#
# The tier exempts an order that REDUCES the position. An order on the
# position's own side - a BUY onto a long, a SELL onto a short - reduces
# nothing: every share of it is new exposure, and it is tiered exactly as the
# same order from flat. Until a review (2026-12-10) no example on either path
# said so: every exit above holds a position and every open holds none, so
#
#     any order in an instrument that is held is "an exit"
#     a BUY onto a long is "an exit"            (and the mirror, a SELL onto a short)
#
# passed every example in this file, and the property in
# tests/invariants/test_gate_valuation.py caught them only when Hypothesis
# happened to draw an add that told (22 of 24 seeds for the first, 16 of 20
# for the second).
#
#     threshold 100 USD, stock 9.90 / 10.10
#     BUY  onto a long:    9 shares =  90.90 at the ask (under)    10 = 101.00 (over)
#     SELL onto a short:  10 shares =  99.00 at the bid (under)    11 = 108.90 (over)
#
# One share either side, so that the add is tiered on ITS OWN notional at the
# side IT trades against - not on the position it leaves (5,140.90 beside 500
# shares: every add would need the key), not on the shares beyond the position
# (none beside 500: no add would) - and beside a position larger than the
# order and one smaller than it, because "an order no larger than the
# position is an exit" is one more way to get this wrong.
#
# ... and beside a position of exactly the order's OWN SIZE. Larger and smaller
# left the third case to chance: with
#
#     an order of exactly the position's size is "a close"   (the direction forgotten)
#
# every example in this file passed - a close is the usual order of that size,
# and so is a fixed-size pyramid add, on the other side: long 500, BUY 500,
# over the threshold, out with no key - and the property passed under 4 of 12
# Hypothesis seeds (found by the verifier of the first follow-up, 2026-12-12).
# In the last two rows the order over the threshold is the position's size:
# ten onto a long of ten, eleven onto a short of eleven.

ADDS = pytest.mark.parametrize(('held', 'action', 'under', 'over', 'figure'), [
    pytest.param(500, 'BUY', 9, 10, '101.00', id='buy-onto-a-larger-long'),
    pytest.param(3, 'BUY', 9, 10, '101.00', id='buy-onto-a-smaller-long'),
    pytest.param(-500, 'SELL', 10, 11, '108.90', id='sell-onto-a-larger-short'),
    pytest.param(-4, 'SELL', 10, 11, '108.90', id='sell-onto-a-smaller-short'),
    pytest.param(10, 'BUY', 9, 10, '101.00', id='buy-onto-a-long-of-the-orders-own-size'),
    pytest.param(-11, 'SELL', 10, 11, '108.90', id='sell-onto-a-short-of-the-orders-own-size'),
])


def _desk_holding(desk, held, **kwargs):
    """Threshold 100 USD; an account large enough that only the tier can refuse."""
    return desk(threshold=100.0, positions=[(stock(), held)], net_liquidation=10_000_000.0, **kwargs)


@BOTH_PATHS
@ADDS
@pytest.mark.asyncio
@pytest.mark.parametrize('sent_key', [pytest.param('', id='no-key'), pytest.param('WRONG', id='a-wrong-key')])
async def test_an_order_that_adds_to_a_position_needs_the_key_above_the_threshold(
        desk, path, held, action, under, over, figure, sent_key):
    """The position is on the order's own side, so nothing in the order is an
    exit: the whole of it is tiered, and above the threshold it does not go
    out without the key."""
    trader = _desk_holding(desk, held)
    refused = await ORDER_PATHS[path](trader, stock(), action, over, approver_key=sent_key)
    assert not refused.is_success()
    assert NEEDS_KEY in refused.error and figure in refused.error and '100.00' in refused.error
    assert trader.placed == [] and submissions(trader) == []


@BOTH_PATHS
@ADDS
@pytest.mark.asyncio
async def test_with_the_key_an_add_above_the_threshold_is_placed_and_recorded_as_an_opening(
        desk, path, held, action, under, over, figure):
    trader = _desk_holding(desk, held)
    result = await ORDER_PATHS[path](trader, stock(), action, over, approver_key=KEY)
    assert result.is_success(), result.error
    assert sent(trader) == [(action, float(over))]
    record, = submissions(trader)
    assert record.metadata.get('exit_class') is None        # it went through the gates as an opening


@BOTH_PATHS
@ADDS
@pytest.mark.asyncio
async def test_an_add_under_the_threshold_needs_no_key(desk, path, held, action, under, over, figure):
    """One share fewer. The order is what is tiered - not the position it
    leaves, which is far over the threshold beside 500 shares."""
    trader = _desk_holding(desk, held)
    result = await ORDER_PATHS[path](trader, stock(), action, under)
    assert result.is_success(), result.error
    assert sent(trader) == [(action, float(under))]


# The adds above are MARKET orders. An order of exactly the position's size
# with a LIMIT on it is what the position's own exit usually looks like - a
# take-profit, a stop-limit - and that exit is on the OTHER side. On the
# position's side it is an add like any other, tiered where it can fill: at
# the live price when its limit is under that, at its limit when it is over.
# With
#
#     a LIMIT order of exactly the position's size is "its exit"   (the direction forgotten)
#
# every MARKET example passes, the own-size rows of ADDS included.

@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'action', 'limit', 'figure'), [
    pytest.param(10, 'BUY', 9.00, '101.00', id='buy-limit-under-the-ask'),           # 10 x 10.10, the ask
    pytest.param(10, 'BUY', 10.50, '105.00', id='buy-limit-over-the-ask'),           # 10 x 10.50, its limit
    pytest.param(-11, 'SELL', 9.00, '108.90', id='sell-limit-under-the-bid'),        # 11 x  9.90, the bid
    pytest.param(-11, 'SELL', 10.50, '115.50', id='sell-limit-over-the-bid'),        # 11 x 10.50, its limit
])
async def test_a_limit_order_of_the_positions_own_size_on_the_positions_side_is_an_add_and_needs_the_key(
        desk, path, held, action, limit, figure):
    """Threshold 100 USD, no key: ten more onto a long of ten, eleven more
    onto a short of eleven, at a limit. Nothing goes out. With the key the
    same order is placed, as an opening."""
    quantity = abs(held)
    trader = _desk_holding(desk, held)
    refused = await ORDER_PATHS[path](trader, stock(), action, quantity, limit)
    assert not refused.is_success()
    assert NEEDS_KEY in refused.error and figure in refused.error and '100.00' in refused.error
    assert trader.placed == [] and submissions(trader) == []

    keyed = _desk_holding(desk, held)
    result = await ORDER_PATHS[path](keyed, stock(), action, quantity, limit, approver_key=KEY)
    assert result.is_success(), result.error
    assert sent(keyed) == [(action, float(quantity))]
    record, = submissions(keyed)
    assert record.metadata.get('exit_class') is None        # it went through the gates as an opening


@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'action', 'limit'), [
    pytest.param(9, 'BUY', None, id='buy-nine-onto-a-long-of-nine'),                 #  9 x 10.10 = 90.90
    pytest.param(-10, 'SELL', None, id='sell-ten-onto-a-short-of-ten'),              # 10 x  9.90 = 99.00
    pytest.param(9, 'BUY', 10.50, id='buy-nine-onto-a-long-of-nine-at-a-limit'),     #  9 x 10.50 = 94.50
    pytest.param(-10, 'SELL', 9.95, id='sell-ten-onto-a-short-of-ten-at-a-limit'),   # 10 x  9.95 = 99.50
])
async def test_an_add_of_the_positions_own_size_under_the_threshold_needs_no_key(
        desk, path, held, action, limit):
    """The other half, so that "an order of the position's own size on its
    side never goes out" is not an answer either: under the threshold of 100
    USD it is placed with no key, every share of it, and recorded as the
    opening it is. (It doubles the position; what is tiered is the order.)"""
    quantity = abs(held)
    trader = _desk_holding(desk, held)
    result = await ORDER_PATHS[path](trader, stock(), action, quantity, limit)
    assert result.is_success(), result.error
    assert sent(trader) == [(action, float(quantity))]
    record, = submissions(trader)
    assert record.metadata.get('exit_class') is None


# What the tier asks is `Trader.order_reduces_exposure`, and what the order
# paths and the proposal gate ask about an order that may cross the position
# is `Trader.split_for_order`. Every gate that exempts an exit asks one of
# the two - the trading filter, the leverage check, the risk gate with its
# cap, the approval requirement, this tier - so a wrong answer there is a
# wrong answer at every one of them, with the tier switched on or off. With
#
#     a BUY of exactly the position's size is "its close"    (in order_reduces_exposure)
#
# every pinned line of this package's nine test files passed, and nothing
# pinned in thirty test files around it that touch exit classification and
# the gates told it from the unchanged code (measured in the second
# follow-up, 2026-12-12; an order that doubles a long then goes out past the
# cap and past the tier). The examples above catch it through the tier, and
# tests/invariants/test_gate_valuation.py through the cap; this says it
# where it is decided.

@pytest.mark.parametrize(('held', 'action', 'quantity', 'reducing'), [
    # the position's own size: its close against the position, an opening on its side
    (10, 'SELL', 10, 10.0), (10, 'BUY', 10, 0.0),
    (-11, 'BUY', 11, 11.0), (-11, 'SELL', 11, 0.0),
    # ... as beside a larger position and beside a smaller one, which the order crosses
    (500, 'SELL', 11, 11.0), (500, 'BUY', 11, 0.0),
    (-4, 'BUY', 11, 4.0), (-4, 'SELL', 11, 0.0),
    # ... and from flat no share reduces anything
    (0, 'BUY', 10, 0.0), (0, 'SELL', 10, 0.0),
])
def test_what_reduces_the_position_goes_by_the_side_of_the_order_and_not_by_its_size(
        desk, held, action, quantity, reducing):
    """The two answers every gate's exit exemption rests on, read from the
    real position rows (which also hold five million shares of another
    account): an order reduces only AGAINST the position, and of an order that
    crosses it only the shares up to the position's size do."""
    trader = desk(positions=[(stock(), held)])
    assert trader.order_reduces_exposure(stock(), action, quantity) is (reducing > 0)
    plan = trader.split_for_order(stock(), action, quantity)
    assert (plan.reduce_qty, plan.open_qty) == (reducing, quantity - reducing)
    assert trader._opening_exposure_quantity(stock(), action, quantity) == quantity - reducing


@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'action', 'under', 'over', 'figure'), [
    pytest.param(20, 'BUY', 5, 6, '3,060.00', id='buy-onto-a-long'),         # 6 x 5.10 x 100; five are 2,550
    pytest.param(-20, 'SELL', 6, 7, '3,430.00', id='sell-onto-a-short'),     # 7 x 4.90 x 100; six are 2,940
])
async def test_an_add_to_an_option_position_is_tiered_at_a_hundred_shares_a_contract(
        desk, path, held, action, under, over, figure):
    """Threshold 3,000 USD, twenty contracts already held on the order's side."""
    def holding():
        return desk(positions=[(option(), held)], net_liquidation=10_000_000.0)

    refused_desk = holding()
    refused = await ORDER_PATHS[path](refused_desk, option(), action, over)
    assert not refused.is_success()
    assert NEEDS_KEY in refused.error and figure in refused.error and '3,000.00' in refused.error
    assert refused_desk.placed == []

    keyed = holding()
    assert (await ORDER_PATHS[path](keyed, option(), action, over, approver_key=KEY)).is_success()
    assert sent(keyed) == [(action, float(over))]

    under_desk = holding()
    assert (await ORDER_PATHS[path](under_desk, option(), action, under)).is_success()
    assert sent(under_desk) == [(action, float(under))]


@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'add', 'reduce'), [
    (500, 'BUY', 'SELL'), (-500, 'SELL', 'BUY'),
    # a position of exactly eleven: eleven against it is its close, and eleven
    # on its side is not ("an order of the position's own size is a close"
    # would treat the two alike as well)
    (11, 'BUY', 'SELL'), (-11, 'SELL', 'BUY'),
])
async def test_which_side_of_the_position_the_order_is_on_decides_and_nothing_else_does(
        desk, path, held, add, reduce):
    """The same desk, the same position, the same eleven shares, no key: the
    order on the position's side is refused and the order against it goes
    out. (An exemption that looked at the instrument being held, and not at
    the direction, would treat the two alike.)"""
    trader = _desk_holding(desk, held)
    refused = await ORDER_PATHS[path](trader, stock(), add, 11)
    assert not refused.is_success() and NEEDS_KEY in refused.error
    assert trader.placed == []

    result = await ORDER_PATHS[path](trader, stock(), reduce, 11)
    assert result.is_success(), result.error
    assert sent(trader) == [(reduce, 11.0)]
    record, = submissions(trader)
    assert record.metadata['exit_class'] is True


@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize(('stock_held', 'action', 'contracts', 'figure'), [
    pytest.param(-500, 'BUY', 6, '3,060.00', id='short-the-stock-buying-its-option'),      # 6 x 5.10 x 100
    pytest.param(500, 'SELL', 7, '3,430.00', id='long-the-stock-selling-its-option'),      # 7 x 4.90 x 100
])
async def test_a_position_in_the_stock_makes_no_order_in_its_option_an_exit(
        desk, path, stock_held, action, contracts, figure):
    """The option carries the stock's ticker and is another instrument. The
    order runs against the direction of what is held in the STOCK and against
    nothing held in the option, so every contract of it is new exposure:
    threshold 3,000 USD, no key, refused. (Read by ticker, the position would
    make it "an exit".)"""
    trader = desk(positions=[(stock(), stock_held)], net_liquidation=10_000_000.0)
    refused = await ORDER_PATHS[path](trader, option(), action, contracts)
    assert not refused.is_success()
    assert NEEDS_KEY in refused.error and figure in refused.error and '3,000.00' in refused.error
    assert trader.placed == [] and submissions(trader) == []

    keyed = desk(positions=[(stock(), stock_held)], net_liquidation=10_000_000.0)
    assert (await ORDER_PATHS[path](keyed, option(), action, contracts, approver_key=KEY)).is_success()
    assert sent(keyed) == [(action, float(contracts))]
    record, = submissions(keyed)
    assert record.metadata.get('exit_class') is None


@BOTH_PATHS
@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'add', 'reduce'), [
    (500, 'BUY', 'SELL'), (-500, 'SELL', 'BUY'),
    # twenty onto a position of exactly twenty, and twenty against it
    (20, 'BUY', 'SELL'), (-20, 'SELL', 'BUY'),
])
async def test_with_no_quote_an_add_is_refused_whatever_key_came_with_it_and_a_reduction_is_not(
        desk, path, held, add, reduce):
    """Market data dark, twenty shares at a limit of 12.00, the RIGHT key. A
    key is not a price: the add cannot be valued and opens nothing. The same
    twenty shares against the position need neither a price nor a key.

    (For a BUY it is the tier that says so: the cap takes a buy limit at its
    limit. For a SELL it is the tier or, on a path whose cap does not value a
    short at the seller's own limit, the cap before it.)"""
    trader = _desk_holding(desk, held, quotes={100: dark(stock())})
    refused = await ORDER_PATHS[path](trader, stock(), add, 20, 12.00, approver_key=KEY)
    assert not refused.is_success()
    cannot_be_valued = (NOT_VALUED,) if add == 'BUY' else (NOT_VALUED, 'no price available to value the position')
    assert any(reason in refused.error for reason in cannot_be_valued), refused.error
    assert trader.placed == [] and submissions(trader) == []

    result = await ORDER_PATHS[path](trader, stock(), reduce, 20, 12.00)
    assert result.is_success(), result.error
    assert sent(trader) == [(reduce, 20.0)]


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
    server.client = SimpleNamespace(
        ib=broker, get_snapshot=live_at_each_read(AsyncMock(return_value=quote(stock()))))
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
    10.1-million-dollar open going out with no key because ``x > nan`` is False.

    "Refuses to be built" is whatever the constructor raises for this
    threshold - the fix is free to choose the exception - given that the very
    same constructor builds a server for a real one."""
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    _server(tmp_path, 1000.0)                                # the constructor itself is sound ...
    try:
        server = _server(tmp_path, threshold)
    except Exception:
        return                                               # ... and refuses this threshold
    refusal = asyncio.run(_a_ten_million_dollar_open_without_a_key(server))
    assert refusal is not None
