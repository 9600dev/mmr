"""``gate_valuation.direct_opening_valuation``: what the DIRECT order path hands
the concentration check for an order with an opening part (BUG-01).

Until 2026-12 ``Trader._place_order_simple`` (`mmr buy` / `mmr sell`) valued an
order inline at ``quantity x (the caller's limit, else the side the order
trades against) x multiplier`` - the limit first, whatever the order's type or
side. That is right for a BUY limit, whose limit bounds what it can cost, and
wrong wherever the limit bounds nothing: a short opened with ``--limit 0.01``
on a 10.00 stock was a one-cent-a-share position, and a MARKET order was
valued at whatever limit rode along with it. The expressive path has had the
rule (``opening_valuation``) since 2026-11-14.

The direct path now hands the gate the LARGER of the two figures, and nothing
where either has none. Call them

    T  "today":  quantity x (limit if it is a price, else marketable) x multiplier
    E  the rule: opening_valuation for the order that was built, with the first
                 of (marketable, last, close) that is a price as the live price

    order                                  T        E          max(T, E)
    BUY LIMIT L                            L        L          L
    SELL LIMIT L, a price in the quote     L        max(X, L)  max(X, L)       <- BUG-01
    SELL LIMIT L, no price at all          L        none       none            <- BUG-01
    MARKET, marketable side M present      M        M          M
    MARKET, M unset, last / close present  none     X          none            (the owner's)
    MARKET + limit L, a price in the quote L        X          max(X, L)       <- BUG-01 when L < X;
                                                                                  the owner's when L > X
    MARKET + limit L, no price at all      L        none       none            <- BUG-01

``max(T, E)`` is the least strict value that is never below either: every
order it newly refuses is one the documented rule refuses, and it permits
nothing the direct path refused. Where T is the stricter figure the direct
path stays stricter than the expressive one - the two rows marked "the
owner's". Valuing those as the expressive path does would PLACE orders that
are refused today, and that is a decision, not a repair.

This file is about the function: the table, the function against the two
figures it combines (each written out here independently), and its contract.
What reaches the broker is in tests/test_direct_path_valuation_rule.py and
tests/invariants/test_valuation_path_parity.py.
"""

import math
from decimal import Decimal
from fractions import Fraction

import deal
import numpy as np
import pytest
from hypothesis import example, given, settings, strategies as st

from trader.trading.gate_valuation import direct_opening_valuation, opening_valuation

NAN = float('nan')
INF = float('inf')

# A quote with four different prices: the ask a BUY pays, the bid a SELL
# receives, the last trade between them and yesterday's close apart.
ASK, BID, LAST, CLOSE = 10.10, 9.90, 10.00, 9.50


# ---------------------------------------------------------------------------
# The two figures, written out independently of the module
# ---------------------------------------------------------------------------

def _today(limit_price, marketable, quantity, multiplier):
    """trading_runtime.py@a46ee8a, Trader._place_order_simple, lines 4245-4263:
    the position-value hint as it was computed inline. ``quantity`` stands for
    ``num(contract_order.order.totalQuantity)``. None = no usable price."""
    position_value_hint = None
    for candidate in (limit_price, marketable):
        try:
            price = float(candidate)
        except (TypeError, ValueError):
            continue
        if math.isfinite(price) and price > 0:
            position_value_hint = abs(quantity) * price * multiplier
            break
    return position_value_hint


def _live(marketable, last, close):
    """trading_runtime.py@a46ee8a, Trader._marketable_price, lines 1947-1959:
    the price the expressive path values an order at - the side it trades
    against, then the last trade, then the close."""
    for candidate in (marketable, last, close):
        try:
            price = float(candidate)
        except (TypeError, ValueError):
            continue
        if math.isfinite(price) and price > 0:
            return price
    return None


def _rule(action, order_type, built_limit, marketable, last, close, quantity, multiplier):
    return opening_valuation(action, order_type, built_limit, _live(marketable, last, close),
                             quantity, multiplier)


def _the_larger(action, order_type, limit_price, built_limit, marketable, last, close,
                quantity, multiplier):
    """What the function must answer, from the two figures."""
    today = _today(limit_price, marketable, quantity, multiplier)
    rule, rule_evaluable = _rule(action, order_type, built_limit, marketable, last, close,
                                 quantity, multiplier)
    if today is None or not rule_evaluable or not (math.isfinite(today) and math.isfinite(rule)):
        return (0.0, False)
    return (max(today, rule), True)


def _same(a, b):
    """Equal, where NaN equals NaN."""
    if isinstance(a, tuple) and isinstance(b, tuple):
        return len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    try:
        if math.isnan(a) and math.isnan(b):
            return True
    except TypeError:
        pass
    return a == b


def _outcome(call):
    """What a call did: ('value', result) or ('raised', exception type)."""
    try:
        return ('value', call())
    except Exception as ex:
        return ('raised', type(ex))


# ---------------------------------------------------------------------------
# The table
# ---------------------------------------------------------------------------

# (id, (action, order_type, limit_price, built_limit, marketable, last, close),
#  the price a share is valued at, or None for "not evaluable")
TABLE = [
    # --- a BUY limit: its limit, wherever the market is, quote or no quote
    ('buy-limit-below-the-market', ('BUY', 'LIMIT', 9.00, 9.00, ASK, LAST, CLOSE), 9.00),
    ('buy-limit-above-the-market', ('BUY', 'LIMIT', 12.00, 12.00, ASK, LAST, CLOSE), 12.00),
    ('buy-limit-no-quote', ('BUY', 'LIMIT', 9.00, 9.00, NAN, None, None), 9.00),
    ('buy-limit-no-ask', ('BUY', 'LIMIT', 9.00, 9.00, -1.0, LAST, CLOSE), 9.00),
    # --- a SELL limit is a floor: the market when it is above the limit (BUG-01)
    ('sell-limit-lowball', ('SELL', 'LIMIT', 0.01, 0.01, BID, LAST, CLOSE), BID),
    ('sell-limit-just-below-the-market', ('SELL', 'LIMIT', 9.89, 9.89, BID, LAST, CLOSE), BID),
    ('sell-limit-at-the-market', ('SELL', 'LIMIT', 9.90, 9.90, BID, LAST, CLOSE), 9.90),
    ('sell-limit-above-the-market', ('SELL', 'LIMIT', 12.00, 12.00, BID, LAST, CLOSE), 12.00),
    # ... with no bid it is valued at the last trade, then the close, as on the expressive path
    ('sell-limit-no-bid-a-last-trade', ('SELL', 'LIMIT', 1.00, 1.00, NAN, LAST, CLOSE), LAST),
    ('sell-limit-no-bid-no-last-a-close', ('SELL', 'LIMIT', 1.00, 1.00, 0.0, None, CLOSE), CLOSE),
    ('sell-limit-above-the-last-trade', ('SELL', 'LIMIT', 12.00, 12.00, None, LAST, CLOSE), 12.00),
    # ... and with no price at all it has no value, whatever its limit (BUG-01)
    ('sell-limit-no-quote', ('SELL', 'LIMIT', 1.00, 1.00, NAN, None, None), None),
    ('sell-limit-above-any-market-no-quote', ('SELL', 'LIMIT', 500.0, 500.0, -1.0, 0.0, NAN), None),
    # --- a plain MARKET order: the side it trades against, and nothing else
    ('buy-market', ('BUY', 'MARKET', None, None, ASK, LAST, CLOSE), ASK),
    ('sell-market', ('SELL', 'MARKET', None, None, BID, LAST, CLOSE), BID),
    ('buy-market-whatever-the-last-trade-says', ('BUY', 'MARKET', None, None, ASK, 50.0, 0.01), ASK),
    # the owner's row: the side unset, a last trade in the quote - still no value
    ('buy-market-no-ask-a-last-trade', ('BUY', 'MARKET', None, None, NAN, LAST, CLOSE), None),
    ('sell-market-no-bid-a-last-trade', ('SELL', 'MARKET', None, None, -1.0, LAST, CLOSE), None),
    ('buy-market-no-quote', ('BUY', 'MARKET', None, None, None, None, None), None),
    # --- a MARKET order with a limit riding along (the limit is not on the order)
    ('buy-market-stray-low-limit', ('BUY', 'MARKET', 0.01, None, ASK, LAST, CLOSE), ASK),          # BUG-01
    ('sell-market-stray-low-limit', ('SELL', 'MARKET', 0.01, None, BID, LAST, CLOSE), BID),        # BUG-01
    ('buy-market-stray-low-limit-no-ask', ('BUY', 'MARKET', 0.01, None, NAN, LAST, CLOSE), LAST),  # BUG-01
    ('sell-market-stray-low-limit-only-a-close', ('SELL', 'MARKET', 0.01, None, None, None, CLOSE), CLOSE),
    ('buy-market-stray-limit-no-quote', ('BUY', 'MARKET', 0.01, None, NAN, None, None), None),     # BUG-01
    ('sell-market-stray-limit-no-quote', ('SELL', 'MARKET', 99.0, None, NAN, None, None), None),   # BUG-01
    # the owner's row: a stray limit ABOVE the market still values the order
    ('buy-market-stray-high-limit', ('BUY', 'MARKET', 100.0, None, ASK, LAST, CLOSE), 100.0),
    ('sell-market-stray-high-limit', ('SELL', 'MARKET', 100.0, None, BID, LAST, CLOSE), 100.0),
    # a MARKET order has no limit for the rule, whatever is handed in as "the
    # limit on the built order" (the caller hands in None: the order has none)
    ('buy-market-a-low-limit-handed-in-as-built', ('BUY', 'MARKET', None, 5.00, ASK, LAST, CLOSE), ASK),
    ('sell-market-a-high-limit-handed-in-as-built', ('SELL', 'MARKET', None, 100.0, BID, LAST, CLOSE), BID),
    # --- an order built at another limit than the caller named: the rule is asked
    # about the order that was BUILT, "today" keeps the argument. Rows of the PURE
    # rule: no order path produces the difference since `debug` was retired (the
    # owner's decision 57) - the direct path builds a limit order at its limit.
    ('sell-limit-built-ten-per-cent-up', ('SELL', 'LIMIT', 10.00, 11.00, BID, LAST, CLOSE), 11.00),
    ('sell-limit-built-above-a-lowball-argument', ('SELL', 'LIMIT', 1.00, 1.10, BID, LAST, CLOSE), BID),
    ('buy-limit-built-below-the-argument', ('BUY', 'LIMIT', 10.00, 8.10, ASK, LAST, CLOSE), 10.00),
    # --- a limit that is no price: zero, negative, NaN, infinite, absent
    ('sell-limit-zero', ('SELL', 'LIMIT', 0.0, 0.0, BID, LAST, CLOSE), BID),
    ('sell-limit-negative-argument', ('SELL', 'LIMIT', -5.0, None, BID, LAST, CLOSE), BID),
    ('buy-nan-limit-argument', ('BUY', 'MARKET', NAN, None, ASK, LAST, CLOSE), ASK),
    ('buy-infinite-limit-argument', ('BUY', 'MARKET', INF, None, ASK, LAST, CLOSE), ASK),
]


@pytest.mark.parametrize('multiplier', [1.0, 100.0])
@pytest.mark.parametrize(('order', 'per_share'), [row[1:] for row in TABLE], ids=[row[0] for row in TABLE])
def test_what_an_order_with_an_opening_part_is_valued_at(order, per_share, multiplier):
    value, evaluable = direct_opening_valuation(*order, 700, multiplier)
    if per_share is None:
        assert (value, evaluable) == (0.0, False)
    else:
        assert evaluable is True
        assert value == pytest.approx(700 * per_share * multiplier, rel=1e-12)


@pytest.mark.parametrize(('order', 'per_share'), [row[1:] for row in TABLE], ids=[row[0] for row in TABLE])
def test_each_row_of_the_table_is_the_larger_of_the_two_figures(order, per_share):
    """The table is not a second opinion on the arithmetic: each row is
    ``max(T, E)`` of the two figures as they are written out in this file."""
    assert _same(direct_opening_valuation(*order, 700, 100.0), _the_larger(*order, 700, 100.0))


# The seven rows of the plan's table, by the names used in the module docstring.
@pytest.mark.parametrize(('order', 'today', 'rule', 'fix'), [
    (('BUY', 'LIMIT', 9.00, 9.00, ASK, LAST, CLOSE), 9.00, 9.00, 9.00),
    (('SELL', 'LIMIT', 1.00, 1.00, BID, LAST, CLOSE), 1.00, BID, BID),
    (('SELL', 'LIMIT', 1.00, 1.00, NAN, None, None), 1.00, None, None),
    (('BUY', 'MARKET', None, None, ASK, LAST, CLOSE), ASK, ASK, ASK),
    (('BUY', 'MARKET', None, None, NAN, LAST, CLOSE), None, LAST, None),
    (('BUY', 'MARKET', 1.00, None, ASK, LAST, CLOSE), 1.00, ASK, ASK),
    (('BUY', 'MARKET', 100.0, None, ASK, LAST, CLOSE), 100.0, ASK, 100.0),
    (('BUY', 'MARKET', 1.00, None, NAN, None, None), 1.00, None, None),
], ids=['buy-limit', 'sell-limit', 'sell-limit-dark', 'market', 'market-side-unset',
        'market-low-limit', 'market-high-limit', 'market-limit-dark'])
def test_the_seven_rows_today_the_rule_and_the_fix(order, today, rule, fix):
    action, order_type, limit_price, built_limit, marketable, last, close = order
    then = _today(limit_price, marketable, 100.0, 1.0)
    assert then == (None if today is None else pytest.approx(100 * today))
    documented = _rule(action, order_type, built_limit, marketable, last, close, 100.0, 1.0)
    assert documented == ((0.0, False) if rule is None else (pytest.approx(100 * rule), True))
    now = direct_opening_valuation(*order, 100.0, 1.0)
    assert now == ((0.0, False) if fix is None else (pytest.approx(100 * fix), True))


def test_a_quantity_is_a_size_not_a_direction():
    """In both figures: where the rule's is the larger (a lowball short) and
    where today's is (a MARKET order with a limit above the market)."""
    assert direct_opening_valuation('SELL', 'LIMIT', 1.0, 1.0, BID, LAST, CLOSE, -700, 1.0) == (
        pytest.approx(700 * BID), True)
    assert direct_opening_valuation('BUY', 'MARKET', 100.0, None, ASK, LAST, CLOSE, -700, 1.0) == (
        pytest.approx(700 * 100.0), True)


@pytest.mark.parametrize('multiplier', [NAN, INF, -INF])
@pytest.mark.parametrize('order', [
    ('BUY', 'LIMIT', 9.00, 9.00, ASK, LAST, CLOSE),
    ('SELL', 'LIMIT', 12.00, 12.00, BID, LAST, CLOSE),
    ('BUY', 'MARKET', None, None, ASK, LAST, CLOSE),
])
def test_a_multiplier_that_is_not_a_number_makes_the_order_not_evaluable(order, multiplier):
    """A derivative whose multiplier is unknown arrives as NaN. The inline code
    handed the gate a NaN, which the currency conversion then refused; the
    function says "not evaluable" itself."""
    assert direct_opening_valuation(*order, 5, multiplier) == (0.0, False)


@pytest.mark.parametrize('quantity', [NAN, INF])
def test_a_quantity_that_is_not_a_number_makes_the_order_not_evaluable(quantity):
    assert direct_opening_valuation('BUY', 'LIMIT', 9.0, 9.0, ASK, LAST, CLOSE, quantity, 1.0) == (0.0, False)


@pytest.mark.parametrize('order', [
    ('SELL', 'LIMIT', 1.0, 1e300, BID, LAST, CLOSE, 1e10, 1.0),         # today 1e10; the rule overflows
    ('BUY', 'LIMIT', 1e300, 1.0, ASK, LAST, CLOSE, 1e10, 1.0),          # today overflows; the rule 1e10
    ('SELL', 'LIMIT', 1e300, 1e300, 1e300, None, None, 1e308, 100.0),   # both
], ids=['the-rule-overflows', 'todays-figure-overflows', 'both-overflow'])
def test_a_figure_that_overflows_makes_the_order_not_evaluable(order):
    """BOTH figures have to be finite: one that is, beside one that is not,
    is not a valuation - and never an infinite value flagged evaluable."""
    assert direct_opening_valuation(*order) == (0.0, False)


# ---------------------------------------------------------------------------
# For all inputs: the larger of the two, never below either
# ---------------------------------------------------------------------------

_not_a_price = st.sampled_from([None, NAN, -1.0, 0.0, -0.0, INF, -INF])
_a_price = st.one_of(st.floats(min_value=0.01, max_value=1e5),
                     st.sampled_from([0.01, 1.0, 9.89, 9.90, 9.91, 10.0, 10.10, 100.0, 5e-324, 1e300]))
_field = st.one_of(_not_a_price, _a_price)
_quantity = st.one_of(st.integers(min_value=1, max_value=10 ** 6).map(float),
                      st.floats(min_value=1e-6, max_value=1e6),
                      st.sampled_from([1.0, 0.5, 700.0, -700.0, 0.0, NAN, INF, 1e308, 5e-324]))
_multiplier = st.sampled_from([1.0, 100.0, 0.001, 50.0, 0.0, -1.0, NAN, INF])
_action = st.sampled_from(['BUY', 'SELL'])
_order_type = st.sampled_from(['MARKET', 'LIMIT'])


@st.composite
def _direct_orders(draw):
    """What ``Trader._place_order_simple`` can hand in: the limit the caller
    named and the limit on the order that was built from it - the same, or
    another (only ``debug`` ever built one, and it is retired; the rule is
    total either way), or absent on a MARKET order - and a quote any of whose
    fields may not be a price."""
    action, order_type = draw(_action), draw(_order_type)
    limit_price = draw(_field)
    if order_type == 'MARKET':
        built_limit = None
    else:
        built_limit = draw(st.one_of(st.just(limit_price), _field,
                                     st.sampled_from([0.81, 1.1]).map(
                                         lambda factor: limit_price * factor
                                         if isinstance(limit_price, float) else limit_price)))
    return (action, order_type, limit_price, built_limit,
            draw(_field), draw(_field), draw(_field), draw(_quantity), draw(_multiplier))


@settings(max_examples=5000, deadline=None)
@given(order=_direct_orders())
@example(order=('SELL', 'LIMIT', 0.01, 0.01, 9.90, 10.0, 9.5, 5000.0, 1.0))        # the register's orders
@example(order=('BUY', 'MARKET', 0.01, None, 10.10, 10.0, 9.5, 5000.0, 1.0))
@example(order=('BUY', 'MARKET', 100.0, None, 10.10, 10.0, 9.5, 700.0, 1.0))       # the owner's
@example(order=('BUY', 'MARKET', None, None, NAN, 10.0, 9.5, 5.0, 1.0))            # the owner's
@example(order=('SELL', 'LIMIT', 1.0, 1.0, NAN, None, None, 100.0, 1.0))
@example(order=('SELL', 'LIMIT', 1e300, 1e300, 1e300, None, None, 1e308, 100.0))   # a product that overflows
def test_the_direct_value_is_the_larger_of_todays_figure_and_the_rules(order):
    """Value and flag, for every order and quote: exactly ``max(T, E)`` when
    both figures exist and are finite, and ``(0.0, False)`` otherwise."""
    assert _same(_outcome(lambda: direct_opening_valuation(*order)), _outcome(lambda: _the_larger(*order)))


@settings(max_examples=5000, deadline=None)
@given(order=_direct_orders())
def test_an_evaluable_direct_value_is_never_below_the_rule_nor_below_todays_figure(order):
    """The two halves of the repair, each on its own.

    Never below the rule: the defect is closed (the gate is not handed less
    than the documented valuation, and nothing where that has none).
    Never below today's figure, and not evaluable where today's was not: the
    repair places no order the direct path refused."""
    action, order_type, limit_price, built_limit, marketable, last, close, quantity, multiplier = order
    value, evaluable = direct_opening_valuation(*order)
    today = _today(limit_price, marketable, quantity, multiplier)
    rule, rule_evaluable = _rule(action, order_type, built_limit, marketable, last, close,
                                 quantity, multiplier)
    if not evaluable:
        assert value == 0.0
        return
    assert math.isfinite(value)
    assert rule_evaluable and value >= rule
    assert today is not None and value >= today
    # ... and it is one of the two: it adds no strictness of its own
    assert value == today or value == rule


@settings(max_examples=3000, deadline=None)
@given(order=_direct_orders())
def test_what_the_repair_newly_refuses_is_what_the_documented_rule_refuses(order):
    """Wherever the function answers differently from the inline code it
    replaced, its answer is the rule's: a larger value is the rule's value,
    and "not evaluable" for an order the inline code valued (at a finite
    figure) means the rule cannot value it."""
    action, order_type, limit_price, built_limit, marketable, last, close, quantity, multiplier = order
    value, evaluable = direct_opening_valuation(*order)
    today = _today(limit_price, marketable, quantity, multiplier)
    rule, rule_evaluable = _rule(action, order_type, built_limit, marketable, last, close,
                                 quantity, multiplier)
    if today is None or not math.isfinite(today):
        assert not evaluable                      # no order gains a value it did not have
    elif evaluable and value != today:
        assert value == rule and rule > today
    elif not evaluable:
        assert not rule_evaluable or not math.isfinite(rule)


# ---------------------------------------------------------------------------
# The contract
# ---------------------------------------------------------------------------

FINITE = 'an evaluable direct value is a finite number; a non-evaluable one is 0.0, never a guess'
BELOW_THE_RULE = ('the direct path valued an opening order below the documented rule, '
                  'or valued one the rule cannot value')
BELOW_TODAY = ('the direct path valued an opening order below the figure it used before, '
               'or valued one it could not value before')


def _clauses_that_refuse(arguments, result):
    """The messages of the postconditions that refuse ``result`` as the
    function's answer for ``arguments``."""
    refused = []
    for contract in deal.introspection.get_contracts(direct_opening_valuation):
        try:
            contract.validate(*arguments, result=result)
        except deal.PostContractError:
            refused.append(contract.message)
    return sorted(refused)


@pytest.mark.parametrize(('order', 'wrong', 'refused_by'), [
    # BUG-01 itself: the caller's limit taken as the value
    (('SELL', 'LIMIT', 0.01, 0.01, BID, LAST, CLOSE, 5000.0, 1.0), (5000.0 * 0.01, True), [BELOW_THE_RULE]),
    (('BUY', 'MARKET', 0.01, None, ASK, LAST, CLOSE, 5000.0, 1.0), (5000.0 * 0.01, True), [BELOW_THE_RULE]),
    (('SELL', 'LIMIT', 1.00, 1.00, NAN, None, None, 100.0, 1.0), (100.0, True), [BELOW_THE_RULE]),
    (('BUY', 'MARKET', 1.00, None, NAN, None, None, 100.0, 1.0), (100.0, True), [BELOW_THE_RULE]),
    # one cent below the market
    (('SELL', 'LIMIT', 1.00, 1.00, BID, LAST, CLOSE, 100.0, 1.0), (100.0 * 9.89, True), [BELOW_THE_RULE]),
    # the side unset: the rule's live price is the LAST TRADE (10.00), not the
    # close below it (9.50) - a value between the two is too low
    (('SELL', 'LIMIT', 1.00, 1.00, NAN, LAST, CLOSE, 100.0, 1.0), (100.0 * 9.75, True), [BELOW_THE_RULE]),
    (('BUY', 'MARKET', 0.01, None, None, LAST, CLOSE, 100.0, 1.0), (100.0 * 9.75, True), [BELOW_THE_RULE]),
    # ... and with no last trade either it is the close
    (('SELL', 'LIMIT', 1.00, 1.00, NAN, None, CLOSE, 100.0, 1.0), (100.0 * 9.49, True), [BELOW_THE_RULE]),
    (('SELL', 'LIMIT', 1.00, 1.00, NAN, None, CLOSE, 100.0, 1.0), (100.0 * CLOSE, True), []),
    # the rule alone, where today's figure is the stricter: it would PLACE what is refused today
    (('BUY', 'MARKET', 100.0, None, ASK, LAST, CLOSE, 700.0, 1.0), (700.0 * ASK, True), [BELOW_TODAY]),
    (('BUY', 'MARKET', None, None, NAN, LAST, CLOSE, 5.0, 1.0), (5.0 * LAST, True), [BELOW_TODAY]),
    (('SELL', 'MARKET', None, None, -1.0, LAST, CLOSE, 5.0, 1.0), (5.0 * LAST, True), [BELOW_TODAY]),
    # a built limit that is not the named one: the rule is asked about the BUILT limit, today keeps the argument
    (('SELL', 'LIMIT', 10.00, 11.00, BID, LAST, CLOSE, 100.0, 1.0), (100.0 * 10.00, True), [BELOW_THE_RULE]),
    (('BUY', 'LIMIT', 10.00, 8.10, ASK, LAST, CLOSE, 100.0, 1.0), (100.0 * 8.10, True), [BELOW_TODAY]),
    # below both
    (('SELL', 'LIMIT', 5.00, 5.00, BID, LAST, CLOSE, 100.0, 1.0), (1.0, True), [BELOW_THE_RULE, BELOW_TODAY]),
    # the multiplier dropped
    (('BUY', 'MARKET', None, None, 5.10, 5.00, 4.50, 14.0, 100.0), (14.0 * 5.10, True),
     [BELOW_THE_RULE, BELOW_TODAY]),
    # not a number, flagged evaluable
    (('BUY', 'LIMIT', 9.00, 9.00, ASK, LAST, CLOSE, 100.0, 1.0), (INF, True), [FINITE]),
    (('BUY', 'LIMIT', 9.00, 9.00, ASK, LAST, CLOSE, 100.0, 1.0), (NAN, True),
     [FINITE, BELOW_THE_RULE, BELOW_TODAY]),
    (('BUY', 'LIMIT', 9.00, 9.00, ASK, LAST, CLOSE, 100.0, NAN), (NAN, True),
     [FINITE, BELOW_THE_RULE, BELOW_TODAY]),
    # a guess reported beside "not evaluable"
    (('SELL', 'LIMIT', 1.00, 1.00, NAN, None, None, 100.0, 1.0), (100.0, False), [FINITE]),
    # what is right is not refused
    (('SELL', 'LIMIT', 0.01, 0.01, BID, LAST, CLOSE, 5000.0, 1.0), (5000.0 * BID, True), []),
    (('BUY', 'MARKET', 100.0, None, ASK, LAST, CLOSE, 700.0, 1.0), (700.0 * 100.0, True), []),
    (('BUY', 'LIMIT', 9.00, 9.00, NAN, None, None, 100.0, 1.0), (900.0, True), []),
    (('SELL', 'LIMIT', 1.00, 1.00, NAN, None, None, 100.0, 1.0), (0.0, False), []),
    # ... and neither is refusing an order that could have been valued, nor a
    # value above both figures: the contract states the harm (never too low),
    # not the exact figure. The exact figure is pinned by the properties above.
    (('BUY', 'LIMIT', 9.00, 9.00, ASK, LAST, CLOSE, 100.0, 1.0), (0.0, False), []),
    (('BUY', 'LIMIT', 9.00, 9.00, ASK, LAST, CLOSE, 100.0, 1.0), (5000.0, True), []),
    # ... and the two "never below" clauses are silent about arguments the
    # arithmetic itself refuses (the function raises on them and has no answer
    # to judge): a quantity that is text or absent, a quote field too large to
    # be a double. Silent means True - a clause that answered False here would
    # be an error of its own on the order path.
    (('SELL', 'LIMIT', 1.00, 1.00, BID, LAST, CLOSE, 'x', 1.0), (5.0, True), []),
    (('SELL', 'LIMIT', 1.00, 1.00, BID, LAST, CLOSE, None, 1.0), (5.0, True), []),
    (('SELL', 'MARKET', None, None, 10 ** 400, LAST, CLOSE, 100.0, 1.0), (5.0, True), []),
])
def test_the_contract_refuses_a_value_below_either_figure(order, wrong, refused_by):
    assert _clauses_that_refuse(order, wrong) == sorted(refused_by)


def test_the_contract_is_enforced_when_the_function_runs(monkeypatch):
    """Not only stated: an answer that is too low raises at the call - and the
    clause walks the quote for itself, so a wrong walk in the body is caught
    rather than repeated. Here the body is made to take the LAST candidate it
    is offered (the close, 0.50) for the live price of a short bid at 9.90."""
    from trader.trading import gate_valuation

    order = ('SELL', 'LIMIT', 0.01, 0.01, BID, LAST, 0.50, 5000.0, 1.0)
    assert direct_opening_valuation(*order) == (pytest.approx(5000 * BID), True)
    monkeypatch.setattr(gate_valuation, '_first_usable_price', lambda *candidates: candidates[-1])
    with pytest.raises(deal.PostContractError, match='below the documented rule'):
        direct_opening_valuation(*order)


def test_the_contract_holds_on_generated_inputs():
    """``deal.cases`` draws arguments from the annotations and runs the
    postconditions on every call; a violated contract raises."""
    for case in deal.cases(direct_opening_valuation, count=400):
        case()


# Callers hand in more than floats: the RPC carries a limit as whatever number
# the client sent, ib_async delivers Decimals, a frame delivers numpy scalars.
# A postcondition that is false for one of those is not a caught bug - it is
# an exception where the inline code returned a number. (At this call site the
# exception is caught and the order is handed over as "not evaluable"; an open
# is then refused for a reason that is not one.)
_any_kind_of_number = st.one_of(
    st.floats(allow_nan=True, allow_infinity=True, allow_subnormal=True),
    st.floats(min_value=-1e6, max_value=1e6),
    st.integers(min_value=-1000, max_value=1000),
    st.integers(min_value=-2 ** 70, max_value=2 ** 70),
    st.sampled_from([
        None, 0, 0.0, -0.0, 1, 1.0, True, False, 5e-324, 1e-170, 1e308, 0.9999999999999999,
        2 ** 53 + 1, 9007199254740996.0, 10 ** 30, 1e30, 10 ** 400, -10 ** 400,
        Decimal('10.5'), Decimal('0.1'), Decimal(2 ** 53 + 1), Decimal('NaN'), Decimal('-3'),
        Fraction(1, 3), Fraction(2 ** 53 + 1), Fraction(-7, 2),
        np.float64(10.1), np.float64(2.0 ** 53), np.float32(1.4), np.float16(2.5), np.int64(7),
        np.int8(100), np.int8(-128), np.int16(300), np.int32(2 ** 30), np.int64(2 ** 62),
        np.uint8(200), np.uint64(2 ** 63), np.float32(16777217.0),
        '10', 'ten', '',
    ]),
)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@settings(max_examples=6000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL', 'buy', 'HOLD', '']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'MKT', 'LMT', 'market', '']),
       limit_price=_any_kind_of_number, built_limit=_any_kind_of_number,
       marketable=_any_kind_of_number, last=_any_kind_of_number, close=_any_kind_of_number,
       quantity=_any_kind_of_number, multiplier=_any_kind_of_number)
@example(action='SELL', order_type='LIMIT', limit_price=Decimal('0.01'), built_limit=Decimal('0.01'),
         marketable=np.float32(9.9), last=10, close=Fraction(19, 2), quantity=5000, multiplier=np.int8(100))
@example(action='BUY', order_type='MARKET', limit_price=2 ** 53 + 1, built_limit=None,
         marketable=9007199254740996.0, last=None, close=None, quantity=1, multiplier=1)
def test_no_postcondition_fires_on_what_the_function_returns(
        action, order_type, limit_price, built_limit, marketable, last, close, quantity, multiplier):
    """For arguments of every kind the function either returns - and then no
    postcondition objects - or the arithmetic refuses the argument itself."""
    try:
        direct_opening_valuation(action, order_type, limit_price, built_limit, marketable, last, close,
                                 quantity, multiplier)
    except deal.PostContractError as ex:
        raise AssertionError(f'a postcondition fired on the function\'s own answer: {ex}')
    except (TypeError, ValueError, ArithmeticError):
        pass                                                # the arithmetic's own refusal
