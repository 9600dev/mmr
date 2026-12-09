"""The trader's money kernel as plain functions: examples, and proof that each
extraction is the code it replaced.

``trader/trading/resize_plan.py``, ``gate_valuation.py`` and ``base_amount.py``
were lifted out of ``trading_runtime.py`` unchanged. Three kinds of test here:

  * EXAMPLES for every branch, with numbers that are not units (a short, a
    multiplier of 100, bid != ask != last). The properties in
    tests/invariants say what must hold for all inputs; these say what the
    answer IS for one.

  * EQUIVALENCE: each function against a transcription of the inline code it
    replaced (``trading_runtime.py`` at a46ee8a, line numbers given), over
    generated inputs that include everything a caller could hand in - None,
    NaN, infinity, IB's -1, zero, text, Decimal, a zero or negative
    multiplier - comparing value, flag, the I/O the caller is told it needs,
    and the exception type when there is one. That is what "behaviour-
    preserving" means, and it is checked rather than argued. The
    transcriptions are frozen: when a rule is deliberately changed (the fix
    for BUG-01, the sign test in resize_plan), its transcription goes with it.

  * The contracts hold on whatever ``deal`` generates from the type hints.
"""

import math
from decimal import Decimal
from types import SimpleNamespace

import deal
import pytest
from hypothesis import example, given, settings, strategies as st

from trader.trading import base_amount, gate_valuation, resize_plan as resize_rule
from trader.trading.base_amount import NO_RATE, local_amount, shares_for_base_amount
from trader.trading.gate_valuation import (
    aggregate_exposure, exposure_readable, opening_needs_live_price, opening_valuation,
    tier_valuation,
)
from trader.trading.order_math import order_notional, whole_shares_for_notional
from trader.trading.resize_plan import ResizePlan, resize_plan
from trader.trading.trading_runtime import _is_transient_refusal

NAN = float('nan')
INF = float('inf')


def _same(a, b):
    """Equal, where NaN equals NaN."""
    if isinstance(a, tuple) and isinstance(b, tuple):
        return len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b):
        return True
    return a == b


def _outcome(call):
    """What a call did: ('value', result) or ('raised', exception type)."""
    try:
        return ('value', call())
    except Exception as ex:
        return ('raised', type(ex))


# ===========================================================================
# resize_plan
# ===========================================================================

GROWTH = 'DEFERRED: coordinated resize supports reductions; use a reviewed proposal to grow'


@pytest.mark.parametrize(('held', 'target', 'expected'), [
    # a trim: the difference, on the side that reduces
    (100, 60, ResizePlan('TRIM', 'SELL', 40, '')),
    (100, 0, ResizePlan('TRIM', 'SELL', 100, '')),
    (100, -0.0, ResizePlan('TRIM', 'SELL', 100, '')),
    (-100, -60, ResizePlan('TRIM', 'BUY', 40, '')),
    (-100, 0, ResizePlan('TRIM', 'BUY', 100, '')),
    (7.5, 2.25, ResizePlan('TRIM', 'SELL', 5.25, '')),
    (-7.5, -2.25, ResizePlan('TRIM', 'BUY', 5.25, '')),
    # already there
    (100, 100, ResizePlan('UNCHANGED', '', 0.0, '')),
    (-100, -100, ResizePlan('UNCHANGED', '', 0.0, '')),
    (0, 0, ResizePlan('UNCHANGED', '', 0.0, '')),
    (0.0, -0.0, ResizePlan('UNCHANGED', '', 0.0, '')),
    # a grow, a sign cross, an opening from flat
    (100, 100.0001, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (100, 150, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (100, -50, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (100, -100, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (100, -0.0001, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (-100, -150, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (-100, 50, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (0, 5, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (0, -5, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (1e308, -1e308, ResizePlan('DEFERRED', '', 0.0, GROWTH)),        # the product overflows: still a cross
    # not numbers
    (100, NAN, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
    (100, INF, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
    (100, -INF, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
    (NAN, 60, ResizePlan('DEFERRED', '', 0.0, 'DEFERRED: broker position is not finite')),
    (INF, 60, ResizePlan('DEFERRED', '', 0.0, 'DEFERRED: broker position is not finite')),
    (-INF, 60, ResizePlan('DEFERRED', '', 0.0, 'DEFERRED: broker position is not finite')),
    # both wrong: the target is judged first
    (NAN, NAN, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
    (INF, -INF, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
])
def test_resize_plan_examples(held, target, expected):
    assert resize_plan(held, target) == expected


def test_resize_verdict_names_are_the_four_the_caller_branches_on():
    assert (resize_rule.UNCHANGED, resize_rule.DEFERRED, resize_rule.REFUSED, resize_rule.TRIM) == (
        'UNCHANGED', 'DEFERRED', 'REFUSED', 'TRIM')


def test_a_deferred_resize_is_retryable_and_a_malformed_one_is_not():
    """The refusal text is behaviour: the intent journal files a ``DEFERRED:``
    refusal as RETRYABLE (the same intent can be asked again once the position
    reads properly) and anything else as REJECTED."""
    assert _is_transient_refusal(resize_plan(NAN, 60).reason)
    assert _is_transient_refusal(resize_plan(100, 150).reason)
    assert not _is_transient_refusal(resize_plan(100, NAN).reason)
    assert (resize_rule.REASON_POSITION, resize_rule.REASON_GROWTH, resize_rule.REASON_TARGET) == (
        resize_plan(NAN, 60).reason, resize_plan(100, 150).reason, resize_plan(100, NAN).reason)


def _resize_inline(held, target):
    """trading_runtime.py@a46ee8a, Trader._resize_position, lines 3863-3882
    (the conId half of the first check and the broker reads left out)."""
    if not math.isfinite(target):
        return 'resize requires finite target and exact conId'
    if not math.isfinite(held):
        return 'DEFERRED: broker position is not finite'
    if target == held:
        return 'UNCHANGED'
    if held * target < 0 or abs(target) > abs(held):
        return 'DEFERRED: coordinated resize supports reductions; use a reviewed proposal to grow'
    action = 'SELL' if held > 0 else 'BUY'
    trim_qty = abs(held - target)
    return (action, trim_qty)


_any_number = st.one_of(
    st.floats(allow_nan=True, allow_infinity=True, allow_subnormal=True),
    st.floats(min_value=-1e6, max_value=1e6),
    st.integers(min_value=-1000, max_value=1000),
    st.sampled_from([0, 0.0, -0.0, 5e-324, -5e-324, 1e-170, -1e-170, 1e308, -1e308]),
)


@settings(max_examples=5000, deadline=None)
@given(held=_any_number, target=_any_number)
@example(held=1e-170, target=-1e-170)
@example(held=-3.647716365040595e-304, target=1.6465652757783702e-304)
@example(held=100.0, target=-100.0)
@example(held=0, target=0.0)
def test_resize_plan_is_the_inline_code_it_replaced(held, target):
    """Including the corner the contract exempts: two magnitudes so small
    that ``held * target`` underflows (a target through zero then reads as a
    trim). The extraction preserves it; the spec pins it as a defect."""
    plan = resize_plan(held, target)
    then = _resize_inline(held, target)
    now = ((plan.action, plan.quantity) if plan.verdict == 'TRIM'
           else 'UNCHANGED' if plan.verdict == 'UNCHANGED' else plan.reason)
    assert then == now


# ===========================================================================
# opening_valuation
# ===========================================================================

@pytest.mark.parametrize(('order', 'expected'), [
    # (action, order_type, limit, live, quantity, multiplier)
    # a BUY limit: its limit bounds it, whatever the market
    (('BUY', 'LIMIT', 9.00, None, 793, 1.0), (7137.0, True)),
    (('BUY', 'LIMIT', 9.00, 10.10, 793, 1.0), (7137.0, True)),
    (('BUY', 'LIMIT', 12.00, 10.10, 595, 1.0), (7140.0, True)),
    (('BUY', 'LIMIT', 5.00, 5.10, 14, 100.0), (7000.0, True)),
    (('BUY', 'LIMIT', 9.00, None, -793, 1.0), (7137.0, True)),            # a size, not a direction
    # a MARKET order: the live price; a limit left in the spec is not on it
    (('BUY', 'MARKET', None, 10.10, 707, 1.0), (7140.7, True)),
    (('BUY', 'MARKET', 0.01, 10.10, 707, 1.0), (7140.7, True)),
    (('SELL', 'MARKET', 99.0, 9.90, 721, 1.0), (7137.9, True)),
    (('BUY', 'MARKET', None, 5.10, 14, 100.0), (7140.0, True)),
    # a SELL limit is a floor: max(live, limit)
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (7137.9, True)),
    (('SELL', 'LIMIT', 12.00, 9.90, 595, 1.0), (7140.0, True)),
    (('SELL', 'LIMIT', 0.05, 4.90, 14, 100.0), (6860.0, True)),
    # no live price where one is needed: not evaluable, never the client's limit
    (('SELL', 'LIMIT', 12.00, None, 595, 1.0), (0.0, False)),
    (('SELL', 'MARKET', None, None, 595, 1.0), (0.0, False)),
    (('BUY', 'MARKET', 0.01, None, 595, 1.0), (0.0, False)),
    # a limit that is no limit: None, zero, empty - the order needs a live price
    (('BUY', 'LIMIT', None, 10.10, 100, 1.0), (1010.0, True)),
    (('BUY', 'LIMIT', 0, 10.10, 100, 1.0), (1010.0, True)),
    (('BUY', 'LIMIT', 0.0, None, 100, 1.0), (0.0, False)),
    (('BUY', 'LIMIT', '', None, 100, 1.0), (0.0, False)),
    (('BUY', 'LIMIT', 'nine', 10.10, 100, 1.0), (1010.0, True)),
    # only an exact BUY is a BUY here: the caller normalises the action first
    (('buy', 'LIMIT', 9.00, 10.10, 100, 1.0), (1010.0, True)),
])
def test_opening_valuation_examples(order, expected):
    value, evaluable = opening_valuation(*order)
    assert evaluable is expected[1]
    assert value == pytest.approx(expected[0], rel=1e-12)


@pytest.mark.parametrize(('action', 'order_type', 'limit', 'needs'), [
    ('BUY', 'LIMIT', 9.00, False),          # the one order that is bounded by its own limit
    ('BUY', 'LIMIT', '9', False),
    ('BUY', 'LMT', 9.00, False),            # anything that is not 'MARKET' carries its limit
    ('BUY', 'LIMIT', None, True),
    ('BUY', 'LIMIT', 0, True),
    ('BUY', 'LIMIT', 'nine', True),
    ('BUY', 'MARKET', 9.00, True),
    ('BUY', 'MARKET', None, True),
    ('SELL', 'LIMIT', 9.00, True),
    ('SELL', 'MARKET', None, True),
    ('buy', 'LIMIT', 9.00, True),
])
def test_which_opening_orders_need_a_live_price(action, order_type, limit, needs):
    assert opening_needs_live_price(action, order_type, limit) is needs


def _opening_inline(action, order_type, limit_price, marketable_price, quantity, multiplier):
    """trading_runtime.py@a46ee8a, Trader._place_expressive_order, lines
    3509-3538. ``marketable_price`` stands for ``await self._marketable_price``
    and is only called where the original called it; returns the two values
    and whether the snapshot was asked for."""
    asked = []
    position_value = 0.0
    position_value_evaluable = False
    limit_value = None
    if order_type != 'MARKET' and limit_price:
        try:
            limit_value = float(limit_price)
        except (TypeError, ValueError):
            limit_value = None
    if limit_value is not None and action == 'BUY':
        position_value = abs(float(quantity) * limit_value) * multiplier
        position_value_evaluable = True
    else:
        asked.append(True)
        live = marketable_price
        if live is not None:
            price = max(live, limit_value) if limit_value is not None else live
            position_value = abs(float(quantity)) * price * multiplier
            position_value_evaluable = True
    return (position_value, position_value_evaluable), bool(asked)


_odd = st.sampled_from([None, NAN, INF, -INF, -1.0, 0.0, -0.0, 'abc', '12.5', '', Decimal('10.25'),
                        7, 0, True, False, 1.7976931348623157e308, 5e-324])
_limit = st.one_of(_odd, st.floats(allow_nan=True, allow_infinity=True),
                   st.floats(min_value=0.01, max_value=1e6))
_live = st.one_of(st.none(), st.floats(min_value=1e-3, max_value=1e6),
                  st.floats(allow_nan=True, allow_infinity=True))
_quantity = st.one_of(st.floats(allow_nan=True, allow_infinity=True),
                      st.floats(min_value=-1e6, max_value=1e6),
                      st.integers(min_value=-5, max_value=10**6),
                      st.sampled_from([0, 0.0, -0.0, NAN, 1e308, 5e-324, '10', 'ten', None]))
_multiplier = st.one_of(st.floats(allow_nan=True, allow_infinity=True),
                        st.sampled_from([1.0, 100.0, 0.0, -1.0, 0.001, NAN]))


@settings(max_examples=5000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL', 'buy', 'HOLD', '']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'MKT', 'LMT', 'market', '']),
       limit=_limit, live=_live, quantity=_quantity, multiplier=_multiplier)
def test_opening_valuation_is_the_inline_code_it_replaced(
        action, order_type, limit, live, quantity, multiplier):
    then = _outcome(lambda: _opening_inline(action, order_type, limit, live, quantity, multiplier))

    def now():
        needs = opening_needs_live_price(action, order_type, limit)
        return opening_valuation(action, order_type, limit, live if needs else None,
                                 quantity, multiplier), needs

    assert _same(then, _outcome(now))


# ===========================================================================
# tier_valuation
# ===========================================================================

QUOTE = dict(bid=9.90, ask=10.10, last=10.00, close=9.50)


@pytest.mark.parametrize(('quote', 'order', 'expected'), [
    # (action, order_type, limit, quantity, multiplier[, anchor, limit_pushes_up])
    (QUOTE, ('BUY', 'MARKET', None, 10, 1.0), (101.0, True)),
    (QUOTE, ('SELL', 'MARKET', None, 10, 1.0), (99.0, True)),
    (QUOTE, (' sell ', 'MARKET', None, 10, 1.0), (99.0, True)),
    (QUOTE, ('SELL', 'LIMIT', 1.00, 10, 1.0), (99.0, True)),
    (QUOTE, ('SELL', 'LIMIT', 12.00, 10, 1.0), (120.0, True)),
    (QUOTE, ('BUY', 'LIMIT', 9.00, 10, 1.0), (101.0, True)),
    (QUOTE, ('BUY', 'MARKET', 99.0, 10, 1.0), (101.0, True)),
    (QUOTE, ('BUY', 'LMT', 99.0, 10, 1.0), (990.0, True)),
    (QUOTE, ('BUY', 'MARKET', None, 6, 100.0), (6060.0, True)),
    (QUOTE, ('BUY', 'MARKET', None, -6, 100.0), (6060.0, True)),
    (QUOTE, ('BUY', 'LIMIT', 99.0, 10, 1.0, 'last', False), (100.0, True)),
    (QUOTE, ('BUY', 'LIMIT', 99.0, 10, 1.0, 'last', True), (990.0, True)),
    (QUOTE, ('BUY', 'LIMIT', 99.0, 10, 1.0, 'marketable', False), (101.0, True)),
    (dict(QUOTE, ask=NAN), ('BUY', 'MARKET', None, 10, 1.0), (100.0, True)),
    (dict(QUOTE, ask=None, last=-1.0), ('BUY', 'MARKET', None, 10, 1.0), (95.0, True)),
    (dict(QUOTE, last=None), ('BUY', 'MARKET', None, 10, 1.0, 'last'), (101.0, True)),
    (dict(QUOTE, last=None, ask=0.0), ('BUY', 'MARKET', None, 10, 1.0, 'last'), (95.0, True)),
    (dict(bid=NAN, ask=NAN, last=None, close=None), ('SELL', 'LIMIT', 1.00, 20, 1.0), (0.0, False)),
    (dict(bid=None, ask=None, last=None, close=None), ('BUY', 'LIMIT', 1.00, 20, 1.0), (0.0, False)),
    (QUOTE, ('BUY', 'MARKET', None, 1, NAN), (0.0, False)),
    (QUOTE, ('BUY', 'MARKET', None, 1, 0.0), (0.0, False)),
    (QUOTE, ('BUY', 'MARKET', None, 0, 1.0), (0.0, False)),
    (QUOTE, ('BUY', 'MARKET', None, NAN, 1.0), (0.0, False)),
])
def test_tier_valuation_examples(quote, order, expected):
    action, order_type, limit, quantity, multiplier, *options = order
    keywords = dict(zip(('anchor', 'limit_pushes_up'), options))
    notional, evaluable = tier_valuation(quote['bid'], quote['ask'], quote['last'], quote['close'],
                                         action, order_type, limit, quantity, multiplier, **keywords)
    assert evaluable is expected[1]
    assert notional == pytest.approx(expected[0], rel=1e-12)


def _tier_inline(tick, action, order_type, limit_price, quantity, multiplier,
                 anchor='marketable', limit_pushes_up=True):
    """trading_runtime.py@a46ee8a, Trader._tier_notional, lines 1928-1970 (the
    snapshot request and the currency conversion left out)."""
    act = str(action).strip().upper()
    snapshot_price = None
    try:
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
    except Exception:
        pass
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
    return order_notional((price,), quantity, multiplier)


_tick_price = st.one_of(_odd, st.floats(allow_nan=True, allow_infinity=True),
                        st.floats(min_value=0.01, max_value=1e6))


@settings(max_examples=5000, deadline=None)
@given(bid=_tick_price, ask=_tick_price, last=_tick_price, close=_tick_price,
       action=st.sampled_from(['BUY', 'SELL', 'buy', ' sell ', 'Buy', 'HOLD', '', 'BUY ']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'MKT', 'LMT', ' market ', 'limit', '']),
       limit=_tick_price, quantity=_quantity, multiplier=_multiplier,
       anchor=st.sampled_from(['marketable', 'last', 'other']), pushes=st.booleans())
def test_tier_valuation_is_the_inline_code_it_replaced(
        bid, ask, last, close, action, order_type, limit, quantity, multiplier, anchor, pushes):
    tick = SimpleNamespace(bid=bid, ask=ask, last=last, close=close)
    then = _outcome(lambda: tuple(_tier_inline(tick, action, order_type, limit, quantity, multiplier,
                                               anchor, pushes)))
    now = _outcome(lambda: tuple(tier_valuation(bid, ask, last, close, action, order_type, limit,
                                                quantity, multiplier, anchor=anchor,
                                                limit_pushes_up=pushes)))
    assert _same(then, now)


# ===========================================================================
# aggregate_exposure
# ===========================================================================

@pytest.mark.parametrize(('order', 'expected'), [
    # (held, action, quantity, pending, order_value)
    ((0, 'BUY', 100, 0.0, 1414.0), 1414.0),                 # from flat: the order itself
    ((100, 'BUY', 41, 0.0, 579.74), 1993.74),               # 141 shares at 14.14
    ((-100, 'SELL', 44, 0.0, 609.84), 1995.84),             # a short plus a SELL: 144 shares
    ((-100, 'SELL', 100, 0.0, 1386.0), 2772.0),             # "short 100 plus SELL 100 is 200 shares"
    ((0, 'BUY', 58, 100.0, 730.8), 1990.8),                 # 100 already working on this side
    ((-37.5, 'SELL', 106, 0.0, 1469.16), 1988.91),
    ((0, 'buy', 100, 0.0, 1414.0), 1414.0),
    # an order against the position: what is left of it
    ((-100, 'BUY', 30, 0.0, 300.0), 700.0),
    ((100, 'SELL', 130, 0.0, 1300.0), 300.0),
    ((100, 'SELL', 100, 0.0, 1000.0), 0.0),
])
def test_aggregate_exposure_examples(order, expected):
    assert aggregate_exposure(*order) == pytest.approx(expected, rel=1e-12)


@pytest.mark.parametrize('order', [
    (None, 'BUY', 100, 0.0, 1414.0),
    (NAN, 'BUY', 100, 0.0, 1414.0),
    (INF, 'SELL', 100, 0.0, 1414.0),
    (-INF, 'SELL', 100, 0.0, 1414.0),
    (100, 'BUY', 0, 0.0, 1414.0),
    (100, 'BUY', -5, 0.0, 1414.0),
    (100, 'BUY', -0.0, 0.0, 1414.0),
])
def test_an_exposure_that_cannot_be_computed_is_nan(order):
    assert math.isnan(aggregate_exposure(*order))
    assert exposure_readable(order[0], order[2]) is False


@pytest.mark.parametrize(('held', 'quantity'), [(0, 1), (0.0, 0.001), (-100, 5), (100.5, 5), (1e12, 1e-9)])
def test_an_exposure_that_can_be_computed_is_readable(held, quantity):
    assert exposure_readable(held, quantity) is True


def _aggregate_inline(held, action, quantity, working, order_value):
    """trading_runtime.py@a46ee8a, Trader.aggregate_position_value, lines
    1689-1702. ``working`` stands for the working-order read and is only
    called where the original read the book."""
    if held is None or not math.isfinite(held) or quantity <= 0:
        return float('nan')
    sign = 1 if str(action).upper() == 'BUY' else -1
    pending = working()
    return abs(held + sign * (quantity + pending)) * (order_value / quantity)


_held = st.one_of(st.none(), st.floats(allow_nan=True, allow_infinity=True),
                  st.floats(min_value=-1e6, max_value=1e6), st.integers(min_value=-1000, max_value=1000))


@settings(max_examples=5000, deadline=None)
@given(held=_held, action=st.sampled_from(['BUY', 'SELL', 'buy', 'Sell', ' BUY', '']),
       quantity=st.one_of(st.floats(allow_nan=True, allow_infinity=True),
                          st.floats(min_value=-10, max_value=1e6), st.integers(-3, 1000),
                          st.sampled_from(['10', None])),
       pending=st.one_of(st.floats(min_value=0, max_value=1e6),
                         st.floats(allow_nan=True, allow_infinity=True)),
       order_value=st.one_of(st.floats(min_value=0, max_value=1e9),
                             st.floats(allow_nan=True, allow_infinity=True)))
def test_aggregate_exposure_is_the_inline_code_it_replaced(held, action, quantity, pending, order_value):
    """Value, exception type, and whether the working-order book is read."""
    then_reads, now_reads = [], []

    def then():
        return _aggregate_inline(held, action, quantity,
                                 lambda: then_reads.append(1) or pending, order_value)

    def now():                                  # Trader.aggregate_position_value, as it is now
        working = 0.0
        if exposure_readable(held, quantity):
            now_reads.append(1)
            working = pending
        return aggregate_exposure(held, action, quantity, working, order_value)

    assert _same(_outcome(then), _outcome(now))
    assert then_reads == now_reads


# ===========================================================================
# base_amount
# ===========================================================================

@pytest.mark.parametrize(('amount', 'rate', 'expected'), [
    (1420.0, 1.40, 1420.0 / 1.40),          # 1,014.29 USD
    (1420.0, 1.0, 1420.0),
    (1420.0, 0.5, 2840.0),                  # a currency worth half a base unit
    (0.0, 1.40, 0.0),
    (1420, 2, 710.0),
])
def test_a_base_amount_is_divided_by_the_rate(amount, rate, expected):
    assert local_amount(amount, rate) == expected


@pytest.mark.parametrize('rate', [None, 0, 0.0, -0.0, -1.40, -INF])
def test_no_usable_rate_is_no_amount(rate):
    assert local_amount(1420.0, rate) is None


@pytest.mark.parametrize(('order', 'shares'), [
    # (amount_base, price_local, base_per_local, multiplier)
    ((1420.0, 10.10, 1.40, 1.0), 100),
    ((1420.0, 9.90, 1.40, 1.0), 102),
    ((2900.0, 5.10, 1.40, 100.0), 4),
    ((1420.0, 14.10, 1.0, 1.0), 100),
    ((14.14, 10.10, 1.40, 1.0), 1),
    ((1420.0, 10.10, 0.5, 1.0), 281),       # 2,840 / 10.10
])
def test_shares_for_a_base_amount(order, shares):
    assert shares_for_base_amount(*order) == shares
    amount, price, rate, multiplier = order
    assert shares == whole_shares_for_notional(amount / rate, price, multiplier)


def test_shares_for_a_base_amount_defaults_to_a_multiplier_of_one():
    assert shares_for_base_amount(1420.0, 10.10, 1.40) == 100


@pytest.mark.parametrize(('order', 'message'), [
    ((1420.0, 10.10, None, 1.0), NO_RATE),
    ((1420.0, 10.10, 0.0, 1.0), NO_RATE),
    ((1420.0, 10.10, -1.40, 1.0), NO_RATE),
    ((14.13, 10.10, 1.40, 1.0), 'does not cover one whole share'),
    ((700.0, 5.10, 1.40, 100.0), 'does not cover one whole share'),
    ((1420.0, NAN, 1.40, 1.0), 'price must be a finite number > 0'),
    ((1420.0, 0.0, 1.40, 1.0), 'price must be a finite number > 0'),
    ((NAN, 10.10, 1.40, 1.0), 'amount must be a finite number > 0'),
    ((-5.0, 10.10, 1.40, 1.0), 'amount must be a finite number > 0'),
    ((1420.0, 10.10, NAN, 1.0), 'amount must be a finite number > 0'),     # a NaN rate is a NaN amount
    ((1420.0, 10.10, 1.40, 0.0), 'multiplier must be a finite number > 0'),
])
def test_what_cannot_be_sized_raises_and_names_why(order, message):
    with pytest.raises(ValueError, match=message):
        shares_for_base_amount(*order)


def test_the_refusal_text_is_the_one_the_order_path_reports():
    assert NO_RATE == 'Cannot size base-currency amount: FX rate unavailable'
    assert base_amount.NO_RATE is NO_RATE


def _amount_inline(equity_amount, base_per_local):
    """trading_runtime.py@a46ee8a, Trader._place_order_simple, lines 4227-4230."""
    if base_per_local is None or base_per_local <= 0:
        return 'Cannot size base-currency amount: FX rate unavailable'
    return equity_amount / base_per_local


@settings(max_examples=3000, deadline=None)
@given(amount=st.one_of(st.floats(allow_nan=True, allow_infinity=True),
                        st.floats(min_value=0, max_value=1e9), st.integers(-5, 10**7),
                        st.sampled_from(['1420', Decimal('1420')])),
       rate=st.one_of(st.none(), st.floats(allow_nan=True, allow_infinity=True),
                      st.floats(min_value=0.001, max_value=1000), st.integers(-2, 5),
                      st.sampled_from(['1.4', Decimal('1.4')])))
def test_local_amount_is_the_inline_code_it_replaced(amount, rate):
    then = _outcome(lambda: _amount_inline(amount, rate))

    def now():
        local = local_amount(amount, rate)
        return NO_RATE if local is None else local

    assert _same(then, _outcome(now))


# ===========================================================================
# The contract clauses have teeth
# ===========================================================================
#
# A postcondition is only worth what it would refuse. Each clause below is
# handed a result that commits the harm it names and must say no - and the
# right result, and must say yes. (The clauses are private helpers of the
# modules; they are tested directly because a clause that quietly accepts
# everything looks exactly like one that is satisfied.)

@pytest.mark.parametrize(('held', 'target', 'exact'), [
    (100.0, -50.0, True), (100.0, 60.0, True), (-100.0, 50.0, True),
    (0.0, 5.0, True), (0.0, -5.0, True), (100.0, 0.0, True), (100.0, -0.0, True), (0.0, 0.0, True),
    (1e-150, -1e-150, True),                    # 1e-300: still representable
    (1e-170, -1e-170, False),                   # the product underflows to zero
    (-3.647716365040595e-304, 1.6465652757783702e-304, False),
    (5e-324, 5e-324, False),
])
def test_the_resize_contract_exempts_only_the_underflowing_sign_test(held, target, exact):
    assert resize_rule._sign_test_is_exact(held, target) is exact


@pytest.mark.parametrize(('held', 'target', 'other_side'), [
    (100.0, -50.0, True), (-100.0, 50.0, True), (1e-170, -1e-170, True), (-1e-170, 1e-170, True),
    (1.0, -100.0, True), (-100.0, 1.0, True), (100.0, -1.0, True), (-1.0, 100.0, True),
    (100.0, 50.0, False), (-100.0, -50.0, False), (100.0, 0.0, False), (100.0, -0.0, False),
    (-100.0, 0.0, False), (-100.0, -0.0, False),
    (0.0, 5.0, False), (0.0, -5.0, False), (0.0, 0.0, False),
])
def test_the_resize_contract_knows_the_other_side_of_zero(held, target, other_side):
    assert resize_rule._other_side_of_zero(held, target) is other_side


@pytest.mark.parametrize(('order', 'result', 'holds'), [
    # (action, order_type, limit, live, quantity, multiplier), (value, evaluable)
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (721 * 9.90 * 1.0, True), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (721.0, True), False),         # valued at its own limit
    (('SELL', 'LIMIT', 12.00, 9.90, 595, 1.0), (7140.0, True), True),
    (('BUY', 'MARKET', 0.01, 10.10, 707, 1.0), (7.07, True), False),         # valued at a stray limit
    (('BUY', 'MARKET', None, 10.10, 707, 1.0), (707 * 10.10 * 1.0, True), True),
    (('BUY', 'MARKET', None, 5.10, 14, 100.0), (71.4, True), False),         # the multiplier dropped
    (('BUY', 'MARKET', None, 5.10, 14, 100.0), (0.714, True), False),        # ... or divided
    (('BUY', 'LIMIT', 9.00, 10.10, 793, 1.0), (7137.0, True), True),         # a BUY limit: its limit
    (('BUY', 'LIMIT', 9.00, 10.10, 793, 1.0), (0.0, True), False),
    (('BUY', 'LIMIT', 9.00, 10.10, 793, 1.0), (713.7, True), False),
    (('BUY', 'LIMIT', 5.00, None, 14, 100.0), (70.0, True), False),
    (('BUY', 'LIMIT', 5.00, None, 14, 100.0), (7000.0, True), True),
    (('BUY', 'MARKET', None, 10.10, 707, 0.5), (100.0, True), False),        # a multiplier below one is one
    (('BUY', 'MARKET', None, 10.10, 707, 0.5), (707 * 10.10 * 0.5, True), True),
    (('BUY', 'MARKET', None, 10.10, 707, 0.0), (-5.0, True), False),         # worth nothing is not worth less
    (('BUY', 'MARKET', None, 10.10, 707, 0.0), (0.0, True), True),
    # no claim: not evaluable, not a number, or inputs the clause cannot express
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (0.0, False), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (NAN, True), True),
    (('SELL', 'LIMIT', 1.00, None, 721, 1.0), (5.0, True), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 721, NAN), (5.0, True), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 721, -1.0), (5.0, True), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 'many', 1.0), (5.0, True), True),
    (('BUY', 'LIMIT', -9.00, None, 793, 1.0), (5.0, True), True),
])
def test_the_opening_value_clause_refuses_a_value_below_what_the_order_can_cost(order, result, holds):
    action, order_type, limit, live, quantity, multiplier = order
    assert gate_valuation._opening_not_below_what_it_can_fill_at(
        action, order_type, limit, live, quantity, multiplier, result) is holds


@pytest.mark.parametrize(('action', 'order_type', 'limit', 'bounded'), [
    ('BUY', 'LIMIT', 9.00, True), ('BUY', 'LMT', 9.00, True),
    ('BUY', 'MARKET', 9.00, False), ('SELL', 'LIMIT', 9.00, False),
    ('BUY', 'LIMIT', None, False), ('BUY', 'LIMIT', 0, False), ('BUY', 'LIMIT', '', False),
])
def test_the_contracts_own_statement_of_a_buy_limit(action, order_type, limit, bounded):
    assert gate_valuation._is_a_buy_limit(action, order_type, limit) is bounded


@pytest.mark.parametrize(('order', 'result', 'holds'), [
    # (bid, ask, action, quantity, multiplier, anchor), (notional, evaluable)
    ((9.90, 10.10, 'BUY', 10, 1.0, 'marketable'), (101.0, True), True),
    ((9.90, 10.10, 'BUY', 10, 1.0, 'marketable'), (99.0, True), False),      # a BUY valued at the bid
    ((9.90, 10.10, 'SELL', 10, 1.0, 'marketable'), (99.0, True), True),
    ((9.90, 10.10, 'SELL', 10, 1.0, 'marketable'), (10.0, True), False),     # at a lowball limit
    ((4.90, 5.10, 'BUY', 6, 100.0, 'marketable'), (30.6, True), False),      # the multiplier dropped
    ((4.90, 5.10, ' buy ', 6, 100.0, 'marketable'), (3060.0, True), True),
    ((9.90, 10.10, 'BUY', -10, 1.0, 'marketable'), (99.0, True), False),     # a size, not a direction
    # no claim: the last anchor, no marketable price, not evaluable
    ((9.90, 10.10, 'BUY', 10, 1.0, 'last'), (99.0, True), True),
    ((9.90, NAN, 'BUY', 10, 1.0, 'marketable'), (1.0, True), True),
    ((9.90, 10.10, 'BUY', 10, 1.0, 'marketable'), (0.0, False), True),
    ((9.90, 10.10, 'BUY', 'ten', 1.0, 'marketable'), (1.0, True), True),
])
def test_the_tier_clause_refuses_a_notional_below_the_marketable_value(order, result, holds):
    bid, ask, action, quantity, multiplier, anchor = order
    assert gate_valuation._tier_not_below_the_market(
        bid, ask, action, quantity, multiplier, anchor, result) is holds


@pytest.mark.parametrize(('quote', 'action', 'result', 'holds'), [
    ((NAN, NAN, None, None), 'SELL', (20.0, True), False),       # a notional with no live price at all
    ((NAN, NAN, None, None), 'SELL', (0.0, True), False),        # "evaluable" is the claim, not the number
    ((NAN, NAN, None, None), 'SELL', (0.0, False), True),
    ((9.90, NAN, None, None), 'BUY', (20.0, True), False),       # only the side it does not trade against
    ((9.90, NAN, None, None), 'SELL', (99.0, True), True),
    ((NAN, NAN, 10.0, None), 'BUY', (100.0, True), True),        # the last trade is a live price
    ((NAN, NAN, None, 9.5), 'BUY', (95.0, True), True),          # so is the close
    ((0.0, -1.0, 'x', INF), 'BUY', (5.0, True), False),
])
def test_the_tier_clause_refuses_a_notional_with_no_live_price_behind_it(quote, action, result, holds):
    bid, ask, last, close = quote
    assert gate_valuation._tier_used_a_live_price(bid, ask, last, close, action, result) is holds


@pytest.mark.parametrize(('bid', 'ask', 'action', 'side'), [
    (9.90, 10.10, 'BUY', 10.10), (9.90, 10.10, ' buy ', 10.10),
    (9.90, 10.10, 'SELL', 9.90), (9.90, 10.10, 'sell', 9.90), (9.90, 10.10, 'HOLD', 9.90),
])
def test_the_contracts_own_statement_of_the_marketable_side(bid, ask, action, side):
    assert gate_valuation._marketable_side(bid, ask, action) == side


@pytest.mark.parametrize(('price', 'usable'), [
    (10.1, 10.1), ('12.5', 12.5), (Decimal('10.25'), 10.25), (7, 7.0), (5e-324, 5e-324),
    (None, None), (NAN, None), (INF, None), (-INF, None), (0.0, None), (-0.0, None), (-1.0, None),
    ('n/a', None), ('', None),
])
def test_what_counts_as_a_price(price, usable):
    assert gate_valuation._usable_price(price) == usable


@pytest.mark.parametrize(('order', 'result', 'holds'), [
    # (held, action, quantity, pending, order_value), result
    ((100, 'BUY', 41, 0.0, 579.74), 1993.74, True),
    ((100, 'BUY', 41, 0.0, 579.74), 579.74, True),               # at least the order itself: the floor
    ((100, 'BUY', 41, 0.0, 579.74), 579.0, False),               # less than the order alone
    ((-100, 'SELL', 100, 0.0, 1386.0), 0.0, False),              # a short plus a SELL read as flat
    ((-100, 'SELL', 100, 0.0, 1386.0), 2772.0, True),
    ((0, 'SELL', 100, 50.0, 1386.0), 100.0, False),
    ((0, 'BUY', 100, 50.0, 1414.0), 100.0, False),               # from flat counts as adding, either side
    ((0, 'buy', 100, 0.0, 1414.0), 100.0, False),
    ((0, 'BUY', 1, 0.0, 10.10), 5.0, False),                     # one share is an order too
    ((0, 'SELL', 0.5, 0.0, 4.95), 1.0, False),                   # ... and so is half of one
    ((0, 'BUY', 1, 0.0, 10.10), 10.10, True),
    ((100, 'BUY', 41, 0.0, 0.0), -1.0, False),                   # a zero-value order: still not negative
    ((100, 'BUY', 41, 0.0, 0.0), 0.0, True),
    ((0, 'BUY', 100, 0.0, 1414.0), NAN, True),                   # NaN is refused by the gate
    # no claim: the order reduces, or inputs the clause cannot express
    ((-100, 'BUY', 30, 0.0, 300.0), 0.0, True),
    ((100, 'SELL', 30, 0.0, 300.0), 0.0, True),
    ((None, 'BUY', 30, 0.0, 300.0), 0.0, True),
    ((NAN, 'BUY', 30, 0.0, 300.0), 0.0, True),
    ((100, 'BUY', 0, 0.0, 300.0), 0.0, True),
    ((100, 'BUY', 30, -1.0, 300.0), 0.0, True),
    ((100, 'BUY', 30, 0.0, -300.0), -900.0, True),
    ((100, 'BUY', 30, INF, 300.0), 0.0, True),
    ((100, 'BUY', '30', 0.0, 300.0), 0.0, True),
])
def test_the_exposure_clause_refuses_an_add_judged_on_less_than_itself(order, result, holds):
    assert gate_valuation._never_below_the_order_itself(*order, result) is holds


@pytest.mark.parametrize(('amount', 'rate', 'result', 'holds'), [
    (1420.0, 1.40, 1014.2857142857144, True),
    (1420.0, 1.40, 1988.0, False),               # multiplied: more units of a dearer currency
    (1420.0, 0.5, 2840.0, True),
    (1420.0, 0.5, 710.0, False),                 # multiplied: fewer units of a cheaper currency
    (1420.0, 1.0, 1420.0, True),
    (1420.0, 1.0, 1421.0, False),
    (1420.0, 1.0, 1419.0, False),
    (0.0, 1.40, 5.0, False),                     # nothing converts to something
    (0.0, 1.40, 0.0, True),
    # no claim
    (1420.0, None, None, True), (1420.0, 1.40, None, True), (-5.0, 1.40, 99.0, True),
    (NAN, 1.40, 99.0, True), (1420.0, INF, 99.0, True), ('1420', 1.40, 99.0, True),
])
def test_the_conversion_clause_refuses_an_amount_converted_the_wrong_way(amount, rate, result, holds):
    assert base_amount._converted_in_the_right_direction(amount, rate, result) is holds


# ===========================================================================
# The contracts, on whatever deal generates from the type hints
# ===========================================================================

@pytest.mark.parametrize('function', [
    resize_plan, opening_valuation, tier_valuation, aggregate_exposure, local_amount,
], ids=lambda function: function.__name__)
def test_the_contracts_hold_on_generated_inputs(function):
    """``deal.cases`` draws arguments from the annotations and runs the
    postconditions on every call; a violated contract raises."""
    for case in deal.cases(function, count=400):
        case()


def test_the_modules_export_what_the_order_path_imports():
    assert gate_valuation.opening_valuation is opening_valuation
    assert gate_valuation.tier_valuation is tier_valuation
    assert gate_valuation.aggregate_exposure is aggregate_exposure
