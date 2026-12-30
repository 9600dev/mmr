"""How much a called LLM may lose (trader/triggers/risk_budget.py): the evening of 2026-12-27 and what is around it."""
import math

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from trader.triggers.risk_budget import A_TRADE_PCT, ALL_TRADES_PCT, PAIRS_VALUE_PCT, chance_needed, largest_quantity, loss_at_stop

USD = 1.4354                             # one of them in CAD
WORTH = 92_000.0
A_TRADE = WORTH * A_TRADE_PCT / 100


def test_the_limits_are_the_owners():
    assert (A_TRADE_PCT, ALL_TRADES_PCT, PAIRS_VALUE_PCT) == (0.25, 0.5, 50.0)


@pytest.mark.parametrize('quantity, entry, stop, sells, point, loss', [
    (1, 3624.0, 3644.0, True, USD, 20 * USD), (20_000, 0.64967, 0.6504, True, USD, 14.6 * USD), (100, 50.0, 48.0, False, 1.0, 200.0),
    (2, 447.5, 440.0, False, 1000 / 100 * USD, 150 * USD),                    # corn: 1,000 bushels, in cents
    (100, 50.0, 51.0, False, 1.0, 0.0), (100, 50.0, 49.0, True, 1.0, 0.0),     # the stop has been moved to the side of a gain
    (100, 50.0, None, False, 1.0, 5000.0), (0, 50.0, None, True, 1.0, 0.0)])
def test_what_is_lost_at_the_stop(quantity, entry, stop, sells, point, loss):
    assert loss_at_stop(quantity, entry, stop, sells, point) == pytest.approx(loss)


def test_a_short_sale_without_a_stop_has_no_end():
    assert loss_at_stop(1, 50.0, None, True, 1.0) == math.inf and largest_quantity(1e9, 1e9, 50.0, None, True, 1.0, 1.0) == 0


def test_the_trades_of_that_evening_at_a_quarter_of_a_percent():
    assert largest_quantity(A_TRADE, WORTH * 0.10, 3624.0, 3644.0, True, USD, 1.0) == 1             # eight by the loss, one by the tenth of the account that a position may be
    assert largest_quantity(A_TRADE, math.inf, 3624.0, 3644.0, True, USD, 1.0) == 8
    assert largest_quantity(A_TRADE, math.inf, 0.64967, 0.6504, True, USD, 1000.0) == 219_000       # more than twice the account
    assert largest_quantity(A_TRADE, WORTH * PAIRS_VALUE_PCT / 100, 0.64967, 0.6504, True, USD, 1000.0) == 49_000


def test_a_stop_on_the_side_of_a_gain_is_none():
    assert largest_quantity(100.0, 1e6, 50.0, 51.0, False, 1.0, 1.0) == 0 and largest_quantity(100.0, 1e6, 50.0, 50.0, False, 1.0, 1.0) == 0


_price = st.floats(0.0001, 1e6)


@settings(max_examples=400, deadline=None)
@given(loss=st.floats(0, 1e6), value=st.floats(0, 1e8), entry=_price, stop=st.one_of(st.none(), _price), sells=st.booleans(), point=st.floats(1e-4, 1e4), lot=st.sampled_from([1.0, 100.0, 1000.0]))
def test_no_quantity_is_beyond_either_limit_and_one_lot_more_would_be(loss, value, entry, stop, sells, point, lot):
    most = largest_quantity(loss, value, entry, stop, sells, point, lot)
    assert most % lot == 0 and most * entry * point <= value * (1 + 1e-6)
    if most:
        assert loss_at_stop(most, entry, stop, sells, point) <= loss * (1 + 1e-6)
    if 0 < loss_at_stop(1.0, entry, stop, sells, point) < math.inf:
        more = most + lot
        assert loss_at_stop(more, entry, stop, sells, point) > loss * (1 - 1e-6) or more * entry * point > value * (1 - 1e-6)


@pytest.mark.parametrize('gain, loss, cost, needed', [
    (117.0, 112.5, 2.5, 0.501), (100.0, 100.0, 0.0, 0.5), (200.0, 100.0, 0.0, 1 / 3), (10.0, 100.0, 0.0, 10 / 11), (100.0, 0.0, 0.0, 0.0), (2.0, 10.0, 4.0, 14 / 12)])
def test_the_chance_that_a_trade_needs(gain, loss, cost, needed):
    """NVDA on 2026-12-30: 1.30 to gain and 1.25 to lose on 90 shares, at a chance of 42%. And one whose costs are more than its gain needs more than there is."""
    assert chance_needed(gain, loss, cost) == pytest.approx(needed, abs=5e-4)


@settings(max_examples=200, deadline=None)
@given(st.floats(0.01, 1e6), st.floats(0.0, 1e6), st.floats(0.0, 1e4))
def test_at_that_chance_it_comes_to_nothing(gain, loss, cost):
    needed = chance_needed(gain, loss, cost)
    assert needed * gain - (1 - needed) * loss - cost == pytest.approx(0.0, abs=1e-6 * (gain + loss + cost))
