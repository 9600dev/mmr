"""SPEC: an opening order is never judged on less than it can cost.

WHY THIS FILE EXISTS
    Two gates compare a number with a limit: the concentration check
    (``value of the position the order leaves / NetLiquidation`` against a
    cap) and the approver tier (the order's notional against a threshold).
    Both are exactly as good as that number. A gate handed a value that is a
    hundredth of the truth is a gate that is off, and it looks like a gate
    that is on: same code path, same log line, an approval.

    Until 2026-12 the numbers were assembled inline in ``trading_runtime.py``
    and every test of them was a unit: a USD account, one stock at
    bid = ask = last, a multiplier of 1, a long position, no working orders.
    Wrong implementations that passed the whole suite: the contract multiplier
    ignored (an option valued 100x too low at three gates), the multiplier
    divided instead of multiplied, a BUY limit valued at zero, bid and ask
    swapped, a client limit trusted with no quote, a short plus a SELL valued
    as flat, an unreadable position read as zero.

WHAT IS PINNED
    The harm: UNDER-valuation. For ALL opening orders,

      1. the value the concentration check uses is never below quantity x
         the price the order can fill at x the multiplier - its limit for a
         BUY limit, the LIVE price for anything that can fill above its limit
         (a market order, a SELL that opens a short) - and with no live price
         such an order is not valued at all;
      2. the approver tier's notional is never below quantity x the live
         marketable price x the multiplier; a client limit can raise it and
         never lower it; with no live price there is no notional, whatever
         limit came with the order;
      3. the exposure an order leaves counts what is already held on that
         side and what is already working on that side, long or short alike,
         and an unreadable position is not a flat one.

    And through BOTH order paths (the real RPC handler, intent journal, gates
    and chokepoint, in a CAD account where 1 USD is not 1 CAD, with an option
    whose multiplier is 100 and quotes whose bid is not their ask):

      4. an order is placed only if the position it leaves fits the cap, and
         one that fits is placed;
      5. with the tier on, no opening share whose marketable notional is
         above the threshold is placed without the key, nothing opens with no
         live price, and a reduction is never refused.
         The notional is the one the SERVER recomputes, not a figure of the
         client's: for an order whose limit is above the market that is the
         value at its limit, and it is the limit that is held against the
         threshold.

    Properties 4 and 5 each have a liveness half on purpose: "refuse
    everything" satisfies the safety half of both.

    What is NOT pinned here: that the direct path values an order as the
    expressive path does. It does not (BUG-01); that statement, and the
    expected failure that goes with it, is test_valuation_path_parity.py.
"""

import asyncio
import math
import pathlib
import tempfile
from decimal import Decimal
from unittest.mock import AsyncMock

from hypothesis import HealthCheck, assume, event, example, given, settings, strategies as st
from ib_async import Order, OrderStatus, Trade

from gate_money_fixtures import (
    ORDER_PATHS, OTHER_ACCOUNT, base_stock, close_trader, dark, money_trader, option, quote,
    second_stock, stock,
)
from trader.trading.gate_valuation import (
    aggregate_exposure, opening_needs_live_price, opening_valuation, tier_valuation,
)

NAN = float('nan')
INF = float('inf')

# Prices in cents, quantities in thousandths, the multipliers IB uses.
_price = st.integers(min_value=1, max_value=10_000_000).map(lambda cents: cents / 100)
_quantity = st.one_of(st.integers(min_value=1, max_value=1_000_000).map(float),
                      st.integers(min_value=1, max_value=10**9).map(lambda n: n / 1000))
_multiplier = st.sampled_from([1.0, 100.0, 1000.0, 50.0, 0.1, 2.5])
# What "no price" looks like: unset (None in ib_async 3, NaN in MMR's tickers),
# IB's -1 and 0 for "no quote", infinity, text.
_no_price = st.sampled_from([None, NAN, INF, -INF, 0.0, -0.0, -1.0, 'n/a'])
_maybe_limit = st.one_of(st.none(), _price)


# ===========================================================================
# 1. The value of an opening order (concentration)
# ===========================================================================

@settings(max_examples=1500, deadline=None)
@given(order_type=st.sampled_from(['MARKET', 'LIMIT']), limit=_maybe_limit, live=_price,
       quantity=_quantity, multiplier=_multiplier)
def test_a_short_open_is_never_valued_below_the_live_price(order_type, limit, live, quantity, multiplier):
    """A SELL that opens a short fills at or ABOVE its limit: the limit is a
    floor and says nothing about what the position is worth."""
    value, evaluable = opening_valuation('SELL', order_type, limit, live, quantity, multiplier)
    assert evaluable
    assert value >= quantity * live * multiplier
    if order_type == 'LIMIT' and limit is not None:
        assert value >= quantity * limit * multiplier        # nor below its own limit


@settings(max_examples=1000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), stray=_maybe_limit, live=_price,
       quantity=_quantity, multiplier=_multiplier)
def test_a_market_order_is_valued_at_the_live_price_whatever_limit_rides_along(
        action, stray, live, quantity, multiplier):
    value, evaluable = opening_valuation(action, 'MARKET', stray, live, quantity, multiplier)
    assert evaluable
    assert value == quantity * live * multiplier
    assert (value, evaluable) == opening_valuation(action, 'MARKET', None, live, quantity, multiplier)


@settings(max_examples=1000, deadline=None)
@given(limit=_price, live=st.one_of(st.none(), _price), quantity=_quantity, multiplier=_multiplier)
def test_a_buy_limit_is_valued_at_its_limit_wherever_the_market_is(limit, live, quantity, multiplier):
    """A BUY limit fills at or BELOW its price: the limit bounds what it can
    cost, so it needs no quote and the quote does not change it."""
    assert not opening_needs_live_price('BUY', 'LIMIT', limit)
    value, evaluable = opening_valuation('BUY', 'LIMIT', limit, live, quantity, multiplier)
    assert evaluable
    assert value == quantity * limit * multiplier
    assert (value, evaluable) == opening_valuation('BUY', 'LIMIT', limit, None, quantity, multiplier)


@settings(max_examples=600, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), order_type=st.sampled_from(['MARKET', 'LIMIT']),
       limit=_maybe_limit, quantity=_quantity, multiplier=_multiplier)
def test_an_order_that_can_fill_above_its_limit_has_no_value_without_a_live_price(
        action, order_type, limit, quantity, multiplier):
    """Everything except a BUY with a limit. Not zero-valued: NOT evaluable,
    which the gate refuses - a client limit is never the stand-in."""
    assume(not (action == 'BUY' and order_type == 'LIMIT' and limit is not None))
    assert opening_needs_live_price(action, order_type, limit)
    assert opening_valuation(action, order_type, limit, None, quantity, multiplier) == (0.0, False)


@settings(max_examples=600, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), order_type=st.sampled_from(['MARKET', 'LIMIT']),
       limit=_maybe_limit, live=_price, quantity=_quantity,
       scale=st.sampled_from([2.0, 4.0, 128.0, 0.5]))
def test_the_value_scales_with_the_multiplier(action, order_type, limit, live, quantity, scale):
    """An option is 100 shares a contract; a value that ignores that is a
    hundredth of the truth. (Powers of two, so the comparison is exact.)"""
    one, _ = opening_valuation(action, order_type, limit, live, quantity, 1.0)
    scaled, _ = opening_valuation(action, order_type, limit, live, quantity, scale)
    assert scaled == one * scale


# ===========================================================================
# 2. The approver tier's notional
# ===========================================================================

def _side(action, bid, ask):
    return ask if action == 'BUY' else bid


@settings(max_examples=1500, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), order_type=st.sampled_from(['MARKET', 'LIMIT', 'MKT', 'LMT']),
       limit=st.one_of(_maybe_limit, _no_price), bid=_price, spread=_price,
       last=st.one_of(_price, _no_price), close=st.one_of(_price, _no_price),
       quantity=_quantity, multiplier=_multiplier)
def test_the_tier_notional_is_never_below_the_live_marketable_value(
        action, order_type, limit, bid, spread, last, close, quantity, multiplier):
    """Whatever limit the client sent, whatever the last trade and the close
    say: a BUY is worth at least the ask, a SELL at least the bid."""
    ask = bid + spread
    notional, evaluable = tier_valuation(bid, ask, last, close, action, order_type, limit,
                                         quantity, multiplier)
    assert evaluable
    assert notional >= quantity * _side(action, bid, ask) * multiplier
    without_limit, _ = tier_valuation(bid, ask, last, close, action, order_type, None,
                                      quantity, multiplier)
    assert notional >= without_limit, 'a client limit lowered the valuation'


@settings(max_examples=1000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), order_type=st.sampled_from(['MARKET', 'LIMIT', 'LMT']),
       limit=_maybe_limit, bid=_no_price, ask=_no_price, last=_no_price, close=_no_price,
       quantity=_quantity, multiplier=_multiplier,
       anchor=st.sampled_from(['marketable', 'last']), pushes=st.booleans())
def test_with_no_live_price_the_tier_has_no_notional_whatever_the_client_limit(
        action, order_type, limit, bid, ask, last, close, quantity, multiplier, anchor, pushes):
    """Market data dark: a proposer's own limit is not a valuation."""
    assert tier_valuation(bid, ask, last, close, action, order_type, limit, quantity, multiplier,
                          anchor=anchor, limit_pushes_up=pushes) == (0.0, False)


@settings(max_examples=1000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), limit=_maybe_limit, bid=_price, spread=_price,
       last=_price, close=_price, quantity=_quantity, multiplier=_multiplier)
def test_a_market_order_is_tiered_at_the_side_it_trades_against(
        action, limit, bid, spread, last, close, quantity, multiplier):
    ask = bid + spread
    assert tier_valuation(bid, ask, last, close, action, 'MARKET', limit, quantity, multiplier) == (
        quantity * _side(action, bid, ask) * multiplier, True)


@settings(max_examples=1000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), order_type=st.sampled_from(['MARKET', 'LIMIT']),
       limit=_maybe_limit, bid=st.one_of(_price, _no_price), ask=st.one_of(_price, _no_price),
       last=_price, close=st.one_of(_price, _no_price), quantity=_quantity, multiplier=_multiplier)
def test_the_budget_anchor_is_the_last_trade_and_no_client_limit(
        action, order_type, limit, bid, ask, last, close, quantity, multiplier):
    """How an approved AMOUNT is matched: at the last trade when there is one,
    and never moved by the client's limit."""
    assert tier_valuation(bid, ask, last, close, action, order_type, limit, quantity, multiplier,
                          anchor='last', limit_pushes_up=False) == (quantity * last * multiplier, True)


@settings(max_examples=600, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), bid=_price, spread=_price, quantity=_quantity,
       multiplier=st.sampled_from([NAN, 0.0, -1.0, INF, -100.0]))
def test_a_multiplier_that_is_not_a_positive_number_gives_no_notional(
        action, bid, spread, quantity, multiplier):
    """A derivative whose multiplier is unknown arrives as NaN: one contract
    is not one share."""
    assert tier_valuation(bid, bid + spread, bid, bid, action, 'MARKET', None, quantity,
                          multiplier) == (0.0, False)


# ===========================================================================
# 3. The exposure an order leaves
# ===========================================================================

_shares = st.integers(min_value=0, max_value=10**6).map(float)
_value = st.integers(min_value=1, max_value=10**9).map(lambda cents: cents / 100)


@settings(max_examples=1500, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), held=_shares, quantity=_shares.filter(lambda q: q > 0),
       pending=_shares, order_value=_value)
def test_an_add_is_judged_on_everything_on_that_side(action, held, quantity, pending, order_value):
    """Long or short alike: shares held on the order's side and shares already
    working on it are added to the order's own, at the order's per-share value."""
    signed = held if action == 'BUY' else -held
    exposure = aggregate_exposure(signed, action, quantity, pending, order_value)
    assert exposure == (held + quantity + pending) * (order_value / quantity)
    assert exposure >= order_value * (1 - 1e-12), 'judged on less than the order alone'
    # the mirror image is worth the same
    mirror = 'SELL' if action == 'BUY' else 'BUY'
    assert exposure == aggregate_exposure(-signed, mirror, quantity, pending, order_value)


@settings(max_examples=1000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), held=_shares, quantity=_shares.filter(lambda q: q > 0),
       pending=_shares, more_held=_shares, more_pending=_shares, order_value=_value)
def test_holding_or_working_more_on_that_side_never_lowers_the_exposure(
        action, held, quantity, pending, more_held, more_pending, order_value):
    sign = 1 if action == 'BUY' else -1
    base = aggregate_exposure(sign * held, action, quantity, pending, order_value)
    assert aggregate_exposure(sign * (held + more_held), action, quantity, pending, order_value) >= base
    assert aggregate_exposure(sign * held, action, quantity, pending + more_pending, order_value) >= base


@settings(max_examples=600, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']),
       held=st.sampled_from([None, NAN, INF, -INF]), quantity=_shares, pending=_shares,
       order_value=_value)
def test_an_unreadable_position_is_not_a_flat_one(action, held, quantity, pending, order_value):
    """NaN - which the gate refuses - never zero, never the order's own value."""
    assert math.isnan(aggregate_exposure(held, action, quantity, pending, order_value))


@settings(max_examples=300, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']), held=st.integers(-1000, 1000).map(float),
       quantity=st.sampled_from([0.0, -0.0, -1.0, -250.0]), pending=_shares, order_value=_value)
def test_an_order_with_no_positive_size_has_no_exposure_to_judge(
        action, held, quantity, pending, order_value):
    assert math.isnan(aggregate_exposure(held, action, quantity, pending, order_value))


# ===========================================================================
# 4. Through both order paths: the position an order leaves fits the cap
# ===========================================================================

def _resting(trader, contract, action, quantity, account, status, order_id):
    """A working order as the broker reports it."""
    order = Order(orderId=order_id, clientId=7, action=action, totalQuantity=quantity,
                  orderType='LMT', lmtPrice=1.0, account=account, tif='GTC')
    return Trade(contract, order, OrderStatus(orderId=order_id, status=status,
                                              filled=Decimal(0), remaining=Decimal(quantity)))


_INSTRUMENTS = {'stock': (stock, 1, True), 'option': (option, 100, True), 'base': (base_stock, 1, False)}


def _server(directory, *, instrument, held, bid, ask, rate, net_liquidation, working=(), dark_book=False):
    contract = instrument()
    book = {contract.conId: dark(contract) if dark_book else quote(
        contract, bid=bid, ask=ask, last=round((bid + ask) / 2, 4), close=bid)}
    trader = money_trader(pathlib.Path(directory), positions=[(contract, held)],
                          net_liquidation=net_liquidation, rates={'USD': rate}, quotes=book)
    # margin in proportion to the account, so only the check under test can refuse
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': net_liquidation * 0.001, 'equityWithLoanAfter': net_liquidation})
    for number, (action, quantity, owner, where, status) in enumerate(working):
        trader.placed.append(_resting(
            trader, contract if where == 'this' else second_stock(), action, quantity,
            trader.ib_account if owner == 'ours' else OTHER_ACCOUNT, status, 900 + number))
    trader.existing = len(trader.placed)
    return trader, contract


def _new_orders(trader):
    return [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed[trader.existing:]]


_ENDED = ('Cancelled', 'Filled')


@st.composite
def _cap_case(draw):
    name = draw(st.sampled_from(sorted(_INSTRUMENTS)))
    action = draw(st.sampled_from(['BUY', 'SELL']))
    held = draw(st.one_of(st.just(0), st.integers(min_value=1, max_value=500)))
    quantity = draw(st.integers(min_value=1, max_value=500))
    working = draw(st.lists(st.tuples(
        st.sampled_from(['BUY', 'SELL']), st.integers(min_value=1, max_value=200),
        st.sampled_from(['ours', 'ours', 'theirs']), st.sampled_from(['this', 'this', 'other']),
        st.sampled_from(['Submitted', 'PreSubmitted', 'Cancelled', 'Filled'])), max_size=3))
    bid = draw(st.integers(min_value=50, max_value=50_000).map(lambda cents: cents / 100))
    ask = round(bid + draw(st.integers(min_value=1, max_value=200)) / 100, 2)
    rate = draw(st.integers(min_value=50, max_value=200).map(lambda n: n / 100))
    limit = draw(st.one_of(st.none(), st.integers(min_value=50, max_value=60_000).map(lambda c: c / 100)))
    if action == 'SELL':
        limit = None            # a short open with a limit is the subject of the parity spec
    room = draw(st.sampled_from([0.5, 0.8, 0.97, 1.03, 1.25, 2.0]))
    return name, action, held, quantity, working, bid, ask, rate, limit, room


@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(path=st.sampled_from(sorted(ORDER_PATHS)), case=_cap_case())
@example(path='direct', case=('option', 'BUY', 0, 15, [], 4.9, 5.1, 1.4, None, 0.97))
@example(path='proposal', case=('option', 'BUY', 0, 15, [], 4.9, 5.1, 1.4, None, 0.97))
@example(path='direct', case=('stock', 'SELL', 100, 100, [], 9.9, 10.1, 1.4, None, 0.8))
@example(path='proposal', case=('stock', 'SELL', 100, 100, [], 9.9, 10.1, 1.4, None, 0.8))
@example(path='proposal', case=('stock', 'BUY', 0, 60, [('BUY', 100, 'ours', 'this', 'Submitted')],
                                9.9, 10.1, 1.4, 9.0, 0.97))
# A BUY of exactly the position's OWN SIZE onto a long. The SELL above (100
# onto a short of 100) had no BUY beside it, and `_cap_case` draws the two
# sizes independently of each other. With "a BUY of exactly the position's
# size is its close" - the direction forgotten - in the exit classifier that
# every gate asks, an order that doubles a long goes out past this cap, and
# nothing pinned here or in the tests around this file told that from the
# unchanged code (second follow-up, 2026-12-12). The tier lines of property 5
# notice it only while the tier is switched on, and it is off unless
# configured; the cap is the gate that is always there. Over the cap, at the
# market and at a limit:
@example(path='direct', case=('stock', 'BUY', 100, 100, [], 9.9, 10.1, 1.4, None, 0.8))
@example(path='proposal', case=('stock', 'BUY', 100, 100, [], 9.9, 10.1, 1.4, None, 0.8))
@example(path='direct', case=('option', 'BUY', 15, 15, [], 4.9, 5.1, 1.4, 5.0, 0.97))
@example(path='proposal', case=('option', 'BUY', 15, 15, [], 4.9, 5.1, 1.4, 5.0, 0.97))
#   ... and one that fits is placed, the BUY and the SELL
@example(path='direct', case=('stock', 'BUY', 100, 100, [], 9.9, 10.1, 1.4, None, 1.03))
@example(path='proposal', case=('stock', 'SELL', 100, 100, [], 9.9, 10.1, 1.4, None, 1.25))
def test_an_order_is_placed_only_if_the_position_it_leaves_fits_the_cap(path, case):
    """PROPERTY 4. The account is sized so that the position the order leaves
    - what is held on its side, what is working on its side, and the order,
    at the price it can cost, times the multiplier, in the account's currency
    - is the cap DIVIDED by ``room``. With ``room`` over 1 it fits and must be
    placed; under 1 it is over the cap and must be refused."""
    name, action, held, quantity, working, bid, ask, rate, limit, room = case
    instrument, multiplier, foreign = _INSTRUMENTS[name]
    signed = held if action == 'BUY' else -held                 # the order ADDS to the position
    working_on_this_side = sum(
        q for a, q, owner, where, status in working
        if a == action and owner == 'ours' and where == 'this' and status not in _ENDED)
    price = limit if limit is not None else (ask if action == 'BUY' else bid)
    in_base = price * multiplier * (rate if foreign else 1.0)
    exposure = (held + working_on_this_side + quantity) * in_base
    net_liquidation = exposure * room / 0.10                    # the cap is 10% of NetLiquidation
    with tempfile.TemporaryDirectory(prefix='mmr-cap-spec-') as directory:
        trader, contract = _server(directory, instrument=instrument, held=signed, bid=bid, ask=ask,
                                   rate=rate, net_liquidation=net_liquidation, working=working)
        try:
            result = asyncio.run(ORDER_PATHS[path](trader, contract, action, quantity, limit))
            new = _new_orders(trader)
        finally:
            close_trader(trader)
    if room > 1:
        event('fits: placed')
        assert result.is_success(), f'refused although it fits ({room} of the cap): {result.error}'
        assert new == [(action, float(quantity))]
    else:
        event('over the cap: refused')
        assert new == [], (
            f'{action} {quantity} {name} placed although the position it leaves is {1 / room:.2f}x '
            f'the cap (held {signed}, working on this side {working_on_this_side}, '
            f'price {price}, multiplier {multiplier}, rate {rate if foreign else 1.0})')
        assert not result.is_success()


# ===========================================================================
# 5. Through both order paths: the approver tier
# ===========================================================================

KEY = 'server-secret'


@st.composite
def _tier_case(draw):
    name = draw(st.sampled_from(['stock', 'option']))
    action = draw(st.sampled_from(['BUY', 'SELL']))
    # from flat, adding to a position, reducing one, or crossing it
    shape = draw(st.sampled_from(['flat', 'add', 'exit', 'cross', 'cross']))
    size = draw(st.integers(min_value=1, max_value=300))
    against = -size if action == 'BUY' else size                # a position the order reduces
    held = {'flat': 0, 'add': -against, 'exit': against, 'cross': against}[shape]
    quantity = {'flat': draw(st.integers(min_value=1, max_value=600)),
                'add': draw(st.integers(min_value=1, max_value=600)),
                'exit': draw(st.integers(min_value=1, max_value=size)),
                'cross': size + draw(st.integers(min_value=1, max_value=300))}[shape]
    kind = draw(st.sampled_from(['market', 'limit-below', 'limit-above']))
    bid = draw(st.integers(min_value=100, max_value=50_000).map(lambda cents: cents / 100))
    ask = round(bid + draw(st.integers(min_value=1, max_value=200)) / 100, 2)
    is_dark = draw(st.sampled_from([False, False, False, True]))
    key = draw(st.sampled_from(['', 'WRONG', KEY]))
    room = draw(st.sampled_from([0.5, 0.9, 1.1, 2.0]))
    return name, action, held, quantity, kind, bid, ask, is_dark, key, room


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(path=st.sampled_from(sorted(ORDER_PATHS)), case=_tier_case())
@example(path='direct', case=('stock', 'SELL', 10, 30, 'market', 9.9, 10.1, False, '', 0.5))
@example(path='proposal', case=('stock', 'SELL', 10, 30, 'market', 9.9, 10.1, False, '', 0.5))
@example(path='direct', case=('option', 'BUY', 0, 6, 'market', 4.9, 5.1, False, 'WRONG', 0.9))
@example(path='proposal', case=('option', 'BUY', 0, 6, 'limit-below', 4.9, 5.1, False, '', 0.9))
@example(path='direct', case=('stock', 'BUY', 0, 20, 'limit-below', 9.9, 10.1, True, KEY, 2.0))
@example(path='proposal', case=('stock', 'SELL', 100, 100, 'market', 9.9, 10.1, True, '', 0.5))
@example(path='direct', case=('stock', 'SELL', 0, 10, 'limit-above', 9.9, 10.1, False, '', 1.1))
@example(path='proposal', case=('stock', 'SELL', 0, 10, 'limit-above', 9.9, 10.1, False, '', 1.1))
@example(path='direct', case=('option', 'BUY', 0, 6, 'limit-above', 4.9, 5.1, False, 'WRONG', 1.1))
@example(path='proposal', case=('option', 'BUY', 0, 6, 'limit-above', 4.9, 5.1, False, 'WRONG', 1.1))
@example(path='direct', case=('stock', 'SELL', 10, 30, 'limit-above', 9.9, 10.1, False, '', 1.1))
@example(path='proposal', case=('stock', 'SELL', 10, 30, 'limit-above', 9.9, 10.1, False, '', 1.1))
@example(path='direct', case=('stock', 'SELL', 0, 10, 'limit-above', 9.9, 10.1, False, '', 2.0))
@example(path='proposal', case=('stock', 'BUY', -10, 30, 'limit-above', 9.9, 10.1, False, '', 2.0))
# An order that ADDS to a position - a BUY onto a long, a SELL onto a short.
# Nothing in it reduces anything, so every share of it opens exposure. None of
# the examples above holds a position on the order's own side, and `_tier_case`
# draws that shape one time in five; with "any order in an instrument that is
# held is an exit" in place of the exit rule this property passed under 2 of 24
# Hypothesis seeds, and with "a BUY onto a long is an exit" under 4 of 20
# (review, 2026-12-10). Both adds, on both paths, beside a position larger than
# the order and one smaller:
#   over the threshold, no key or a wrong one: nothing opens
@example(path='direct', case=('stock', 'BUY', 100, 20, 'market', 9.9, 10.1, False, '', 0.5))
@example(path='proposal', case=('stock', 'BUY', 100, 20, 'market', 9.9, 10.1, False, '', 0.5))
@example(path='direct', case=('stock', 'SELL', -100, 20, 'market', 9.9, 10.1, False, 'WRONG', 0.9))
@example(path='proposal', case=('stock', 'SELL', -100, 20, 'market', 9.9, 10.1, False, 'WRONG', 0.9))
@example(path='direct', case=('option', 'SELL', -3, 6, 'limit-below', 4.9, 5.1, False, '', 0.9))
@example(path='proposal', case=('option', 'BUY', 3, 6, 'limit-below', 4.9, 5.1, False, 'WRONG', 0.9))
#   under it, or with the key: every share is placed (the add is tiered on its
#   own notional, not on the position it leaves)
@example(path='direct', case=('stock', 'SELL', -100, 20, 'market', 9.9, 10.1, False, '', 1.1))
@example(path='proposal', case=('stock', 'BUY', 100, 20, 'limit-below', 9.9, 10.1, False, 'WRONG', 1.1))
@example(path='direct', case=('stock', 'BUY', 3, 20, 'market', 9.9, 10.1, False, KEY, 0.5))
@example(path='proposal', case=('stock', 'SELL', -3, 20, 'market', 9.9, 10.1, False, KEY, 0.5))
#   a limit above the market is where the add can fill: held against the
#   threshold there, as for an order from flat
@example(path='direct', case=('stock', 'BUY', 100, 20, 'limit-above', 9.9, 10.1, False, '', 1.1))
@example(path='proposal', case=('stock', 'SELL', -100, 20, 'limit-above', 9.9, 10.1, False, '', 1.1))
#   and with no live price an add opens nothing, with the key too
@example(path='direct', case=('stock', 'BUY', 100, 20, 'limit-below', 9.9, 10.1, True, KEY, 2.0))
@example(path='proposal', case=('stock', 'SELL', -100, 20, 'limit-above', 9.9, 10.1, True, KEY, 2.0))
#   a quote wide enough (1.00 / 3.00) that the side matters: a BUY onto a long
#   is 60.00 at the ask, over a threshold of 54.00, and would be 20.00 at the
#   bid; a SELL onto a short is 20.00 at the bid, under a threshold of 22.00,
#   and would be 60.00 at the ask
@example(path='direct', case=('stock', 'BUY', 100, 20, 'market', 1.0, 3.0, False, '', 0.9))
@example(path='proposal', case=('stock', 'BUY', 100, 20, 'market', 1.0, 3.0, False, '', 0.9))
@example(path='direct', case=('stock', 'SELL', -100, 20, 'market', 1.0, 3.0, False, '', 1.1))
@example(path='proposal', case=('stock', 'SELL', -100, 20, 'market', 1.0, 3.0, False, '', 1.1))
#   the same four with a quote whose bid is not the unit (1.50 / 4.50). The
#   wide quotes are the only lines here that tell the bid from the ask for an
#   add, and at a bid of 1.00 the notional of the SELL is its share count -
#   20 x 1.00 - so a figure that carried the bid twice would read the same
#   20.00. A BUY onto a long is 90.00 at the ask, over a threshold of 81.00,
#   and would be 30.00 at the bid; a SELL onto a short is 30.00 at the bid,
#   under a threshold of 33.00, and would be 90.00 at the ask - or 45.00
#   with the bid carried twice
@example(path='direct', case=('stock', 'BUY', 100, 20, 'market', 1.5, 4.5, False, '', 0.9))
@example(path='proposal', case=('stock', 'BUY', 100, 20, 'market', 1.5, 4.5, False, '', 0.9))
@example(path='direct', case=('stock', 'SELL', -100, 20, 'market', 1.5, 4.5, False, '', 1.1))
@example(path='proposal', case=('stock', 'SELL', -100, 20, 'market', 1.5, 4.5, False, '', 1.1))
#   ... and for an option, where a contract is a hundred shares: six onto
#   seven, 2,700.00 at the ask against 900.00 at the bid
@example(path='direct', case=('option', 'SELL', -7, 6, 'market', 1.5, 4.5, False, '', 1.1))
@example(path='proposal', case=('option', 'BUY', 7, 6, 'market', 1.5, 4.5, False, '', 0.9))
# An add of exactly the position's OWN SIZE. Every add above stands beside a
# position larger or smaller than the order (100 and 20, 3 and 20, 3 and 6),
# and `_tier_case` draws the two sizes independently of each other. With "an
# order of exactly the position's size is a close" - a close is the usual
# order of that size; the direction forgotten - this property passed under 4
# of 12 Hypothesis seeds: long 500, BUY 500, the shape of a fixed-size pyramid
# add, went out over the threshold with no key (found by the verifier of the
# first follow-up, 2026-12-12). Both adds on both paths:
#   over the threshold, no key or a wrong one: nothing opens
@example(path='direct', case=('stock', 'BUY', 20, 20, 'market', 9.9, 10.1, False, '', 0.5))
@example(path='proposal', case=('stock', 'SELL', -20, 20, 'market', 9.9, 10.1, False, 'WRONG', 0.9))
@example(path='proposal', case=('stock', 'BUY', 20, 20, 'market', 9.9, 10.1, False, 'WRONG', 0.9))
@example(path='direct', case=('stock', 'SELL', -20, 20, 'market', 9.9, 10.1, False, '', 0.5))
#   with a limit on it - what the position's own exit looks like, which is on
#   the OTHER side - under the market and over it, each on each path
@example(path='direct', case=('option', 'BUY', 7, 7, 'limit-below', 4.9, 5.1, False, 'WRONG', 0.9))
@example(path='direct', case=('stock', 'SELL', -20, 20, 'limit-above', 9.9, 10.1, False, '', 1.1))
@example(path='proposal', case=('stock', 'BUY', 20, 20, 'limit-above', 9.9, 10.1, False, '', 1.1))
@example(path='proposal', case=('option', 'SELL', -7, 7, 'limit-below', 4.9, 5.1, False, 'WRONG', 0.9))
#   with no live price it opens nothing, with the key too
@example(path='proposal', case=('stock', 'BUY', 20, 20, 'limit-below', 9.9, 10.1, True, KEY, 2.0))
@example(path='direct', case=('stock', 'SELL', -20, 20, 'limit-above', 9.9, 10.1, True, KEY, 2.0))
#   and under the threshold, or with the key, every share of it is placed
@example(path='direct', case=('stock', 'SELL', -20, 20, 'market', 9.9, 10.1, False, '', 1.1))
@example(path='proposal', case=('stock', 'BUY', 20, 20, 'limit-below', 9.9, 10.1, False, KEY, 0.5))
# A BUY THROUGH a short, over the threshold. The crossing orders pinned above
# that are over it are all SELLs through a long; the one BUY through a short
# is under it. The position read answers "this BUY reduces" until the short is
# covered, so the opening half has to be told apart from the cover - and with
# that half exempted for a BUY this property passed under --hypothesis-seed=4
# (of seeds 1 to 12; found in the follow-up to the review of 2026-12-10).
@example(path='direct', case=('stock', 'BUY', -10, 30, 'market', 9.9, 10.1, False, '', 0.5))
@example(path='proposal', case=('stock', 'BUY', -10, 30, 'market', 9.9, 10.1, False, 'WRONG', 0.9))
@example(path='direct', case=('option', 'BUY', -3, 9, 'limit-below', 4.9, 5.1, False, 'WRONG', 0.9))
@example(path='proposal', case=('option', 'BUY', -3, 9, 'market', 4.9, 5.1, False, '', 0.5))
def test_no_opening_above_the_threshold_without_the_key_and_no_exit_refused(path, case):
    """PROPERTY 5. The threshold is ``room`` times the marketable notional of
    the shares that OPEN exposure (quantity beyond what reduces the position),
    so the right answer is known without the production valuation:

      * every share that reduces the position is placed, key or no key,
        quote or no quote;
      * with no live price no share opens, key or no key;
      * above the threshold (room < 1) no share opens without the key;
      * with the key, or under the threshold with a limit that does not push
        the value up, every opening share is placed.
      * a limit ABOVE the market is where the order can fill, and the notional
        the server recomputes is taken there: without the key no share opens
        when THAT is over the threshold, and every opening share is placed
        when even that is under it.
    """
    name, action, held, quantity, kind, bid, ask, is_dark, key, room = case
    instrument, multiplier, _ = _INSTRUMENTS[name]
    opposes = (action == 'SELL' and held > 0) or (action == 'BUY' and held < 0)
    reducing = min(quantity, abs(held)) if opposes else 0
    opening = quantity - reducing
    marketable = ask if action == 'BUY' else bid
    limit = {'market': None, 'limit-below': max(0.01, round(marketable * 0.5, 2)),
             'limit-above': round(marketable * 1.5, 2)}[kind]
    with tempfile.TemporaryDirectory(prefix='mmr-tier-spec-') as directory:
        trader, contract = _server(directory, instrument=instrument, held=held, bid=bid, ask=ask,
                                   rate=1.4, net_liquidation=1e13, dark_book=is_dark)
        trader.approver_required_above_usd = (opening or 1) * marketable * multiplier * room
        trader.approver_key = KEY
        try:
            asyncio.run(ORDER_PATHS[path](trader, contract, action, quantity, limit, approver_key=key))
            new = _new_orders(trader)
        finally:
            close_trader(trader)
    assert all(side == action for side, _ in new)
    placed = sum(size for _, size in new)
    assert placed >= reducing, (
        f'an exit was refused: {reducing} of {action} {quantity} reduce a position of {held}, '
        f'{placed} placed (key {key!r}, dark {is_dark})')
    opened = placed - reducing
    if reducing and opening:
        event('the order crosses the position (a reduction and an opening)')
    if opening == 0:
        event('pure exit')
        assert opened == 0
    elif is_dark:
        event('no live price')
        assert opened == 0, f'{opened} shares opened with no live price (key {key!r}, limit {limit})'
    elif key != KEY and room < 1:
        event('over the threshold, no key')
        assert opened == 0, (
            f'{opened} shares opened without the key: marketable notional '
            f'{opening * marketable * multiplier:.2f} is {1 / room:.2f}x the threshold')
    elif key == KEY or kind != 'limit-above':
        event('authorised or under the threshold')
        assert opened == opening, f'{opening - opened} opening shares refused (key {key!r}, room {room})'
    else:
        event('under the threshold at the market, limit above it')
        # No key, and a limit of 1.5 x the marketable price. That limit is
        # where the order can fill (a sell limit fills at or above it; a buy
        # limit above the ask is a promise to pay up to it), so the notional
        # the SERVER recomputes is 1.5 x the marketable one: over a threshold
        # of 1.1 x, under one of 2.0 x. Each order path hands the limit to
        # the tier itself; with `None` in its place this branch is the only
        # place that notices.
        if room < 1.5:
            assert opened == 0, (
                f'{opened} shares opened without the key: at its limit of {limit} the order is '
                f'{opening * limit * multiplier:.2f}, {1.5 / room:.2f}x the threshold')
        else:
            assert opened == opening, (
                f'{opening - opened} opening shares refused although the order is under the '
                f'threshold even at its limit of {limit} (room {room})')
