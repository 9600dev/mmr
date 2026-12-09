"""A standalone protective order never executes on arrival.

THE HARM. ``mmr protect IOVA --stop 50`` on a stock trading at 7.72 was
accepted on 2026-11-14 (paper). A SELL stop above the market is marketable the
instant it is live: the "protection" sells the whole position at the next
print. A take-profit on the wrong side is the same thing as a limit order.
``trader.trading.proposal.protective_trigger_error`` is the pure decision
that refuses both; ``mmr protect`` asks it before anything is cancelled or
placed.

WHAT IS PINNED (weak about everything but the harm):

  1. ACCEPTED IMPLIES SAFE. Whatever the inputs, an accepted stop is strictly
     on the losing side of the market and an accepted take-profit strictly on
     the winning side. AT the market is not safe.
  2. UNKNOWN IS NEVER GUESSED. With no usable market price a stop or a
     take-profit is refused: guessing "fine" loses the position, guessing
     "wrong" leaves the operator believing a position is protected.
  3. A TRIGGER ON THE RIGHT SIDE IS NEVER REFUSED. A check that cries wolf gets
     `--force`d, and `--force` is exactly the door the incident came through.
  4. A trailing stop is judged by its percentage alone (below 100), whatever
     the market is or is not.

Before 2026-12-10 seven examples covered this function: the equality
boundaries, the whole BUY take-profit branch, an invalid side and an
unsupported type could each be changed with every test green (register gap
G45, S05-D76).
"""
import math

import pytest
from hypothesis import given, settings, strategies as st

from trader.trading.proposal import protective_trigger_error

# Where a trigger must sit relative to the market to be protection rather than an order
# that executes at once. Written out, not derived from the implementation.
BELOW, ABOVE = 'below the market', 'above the market'
SAFE_SIDE = {
    ('SELL', 'STP'): BELOW,     # a stop for a long: sells when the price FALLS to it
    ('BUY', 'STP'): ABOVE,      # a stop for a short: buys when the price RISES to it
    ('SELL', 'LMT'): ABOVE,     # a take-profit for a long
    ('BUY', 'LMT'): BELOW,      # a take-profit for a short
}

_PRICES = st.floats(min_value=0.0001, max_value=1e7, allow_nan=False, allow_infinity=False)
_NOT_A_PRICE = [None, float('nan'), float('inf'), float('-inf'), 0, 0.0, -0.01, -7.72, True, False, '7.72', [7.72]]
_SETTINGS = settings(max_examples=400, deadline=None)


def _accepted(side, kind, trigger, market):
    return protective_trigger_error(side, kind, trigger, market) is None


def _is_safe(side, kind, trigger, market):
    return trigger < market if SAFE_SIDE[(side, kind)] == BELOW else trigger > market


# ---------------------------------------------------------------------------
# The grid: 2 sides x 2 priced types x {below, at, above} the market
# ---------------------------------------------------------------------------

MARKET = 7.72
_GRID = [(side, kind, position, trigger)
         for (side, kind) in SAFE_SIDE
         for position, trigger in (('below', 7.71), ('one float below', math.nextafter(MARKET, 0.0)),
                                   ('at', MARKET),
                                   ('one float above', math.nextafter(MARKET, math.inf)), ('above', 7.73))]


@pytest.mark.parametrize('side, kind, position, trigger', _GRID,
                         ids=[f'{s}-{k}-{p.replace(" ", "-")}' for s, k, p, _t in _GRID])
def test_every_side_and_type_at_every_position_relative_to_the_market(side, kind, position, trigger):
    safe = (SAFE_SIDE[(side, kind)] == BELOW) == ('below' in position) and position != 'at'
    reason = protective_trigger_error(side, kind, trigger, MARKET)
    assert (reason is None) == safe, f'{side} {kind} {position} ({trigger!r} vs {MARKET}): {reason!r}'


def test_the_incident():
    """`mmr protect IOVA --stop 50` at 7.72: refused, and the refusal says which way round."""
    reason = protective_trigger_error('SELL', 'STP', 50.0, 7.72)
    assert reason is not None and '50' in reason and '7.72' in reason
    assert protective_trigger_error('SELL', 'STP', 7.0, 7.72) is None


# ---------------------------------------------------------------------------
# 1 + 3. For ALL prices: accepted exactly when the trigger is on the safe side
# ---------------------------------------------------------------------------

@_SETTINGS
@given(side=st.sampled_from(['SELL', 'BUY']), kind=st.sampled_from(['STP', 'LMT']),
       trigger=_PRICES, market=_PRICES)
def test_accepted_exactly_when_the_trigger_is_on_the_safe_side_of_the_market(side, kind, trigger, market):
    assert _accepted(side, kind, trigger, market) == _is_safe(side, kind, trigger, market)


@_SETTINGS
@given(side=st.sampled_from(['SELL', 'BUY']), kind=st.sampled_from(['STP', 'LMT']), market=_PRICES,
       steps=st.integers(min_value=0, max_value=3))
def test_the_boundary_is_the_market_itself_to_the_last_float(side, kind, market, steps):
    """At the market: refused. One representable float to the safe side: accepted. The
    comparison is not allowed a tolerance - a stop a hair inside the market is a stop that
    triggers on the next tick."""
    assert not _accepted(side, kind, market, market)
    toward_safe = 0.0 if SAFE_SIDE[(side, kind)] == BELOW else math.inf
    safe = market
    for _ in range(steps + 1):
        safe = math.nextafter(safe, toward_safe)
    unsafe = market
    for _ in range(steps + 1):
        unsafe = math.nextafter(unsafe, math.inf if toward_safe == 0.0 else 0.0)
    if safe > 0:
        assert _accepted(side, kind, safe, market)
    if unsafe > 0:
        assert not _accepted(side, kind, unsafe, market)


@_SETTINGS
@given(side=st.sampled_from(['SELL', 'BUY', 'sell', 'buy', 'Sell']), kind=st.sampled_from(['STP', 'LMT', 'stp', 'Lmt']),
       trigger=_PRICES, market=_PRICES)
def test_the_spelling_of_the_side_and_type_does_not_change_the_answer(side, kind, trigger, market):
    assert _accepted(side, kind, trigger, market) == _accepted(side.upper(), kind.upper(), trigger, market)


# ---------------------------------------------------------------------------
# 2. Unknown is never guessed
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('market', _NOT_A_PRICE, ids=repr)
@pytest.mark.parametrize('side, kind', list(SAFE_SIDE))
def test_without_a_market_price_a_stop_or_take_profit_is_refused(side, kind, market):
    for trigger in (0.01, 7.72, 5000.0):
        reason = protective_trigger_error(side, kind, trigger, market)
        assert reason is not None and 'market price' in reason, (side, kind, trigger, market)


@pytest.mark.parametrize('trigger', _NOT_A_PRICE, ids=repr)
@pytest.mark.parametrize('side, kind', list(SAFE_SIDE) + [('SELL', 'TRAIL'), ('BUY', 'TRAIL')])
def test_a_trigger_that_is_not_a_finite_positive_number_is_refused(side, kind, trigger):
    assert protective_trigger_error(side, kind, trigger, 7.72) is not None


@pytest.mark.parametrize('side', ['HOLD', '', None, ' SELL', 'SELL ', 'SELLL', 'S', 'LONG', 0])
def test_a_side_that_is_not_buy_or_sell_is_refused(side):
    """Including a padded one: this function does not strip, and "close enough" is not a side."""
    for kind, trigger in (('STP', 7.0), ('LMT', 9.0), ('TRAIL', 5.0)):
        reason = protective_trigger_error(side, kind, trigger, 7.72)
        assert reason is not None and 'BUY or SELL' in reason


@pytest.mark.parametrize('kind', ['MKT', 'MARKET', 'STP LMT', 'STOP', '', None, 'TRAIL LIMIT', 0])
def test_an_order_type_that_is_not_protective_is_refused(kind):
    for side, trigger in (('SELL', 7.0), ('BUY', 9.0)):
        assert protective_trigger_error(side, kind, trigger, 7.72) is not None


# ---------------------------------------------------------------------------
# 4. A trailing stop: its percentage, nothing else
# ---------------------------------------------------------------------------

@_SETTINGS
@given(side=st.sampled_from(['SELL', 'BUY']), percent=st.floats(min_value=0.0001, max_value=1e6, allow_nan=False),
       market=st.one_of(_PRICES, st.sampled_from(_NOT_A_PRICE[:8])))
def test_a_trailing_stop_is_accepted_exactly_when_its_percentage_is_below_one_hundred(side, percent, market):
    assert _accepted(side, 'TRAIL', percent, market) == (percent < 100)


def test_the_trailing_boundary():
    assert protective_trigger_error('SELL', 'TRAIL', math.nextafter(100.0, 0.0), None) is None
    for percent in (100, 100.0, math.nextafter(100.0, math.inf), 250):
        reason = protective_trigger_error('SELL', 'TRAIL', percent, 7.72)
        assert reason is not None and 'below 100' in reason


# ---------------------------------------------------------------------------
# Every refusal is a sentence
# ---------------------------------------------------------------------------

@_SETTINGS
@given(side=st.sampled_from(['SELL', 'BUY', 'HOLD', '', None]),
       kind=st.sampled_from(['STP', 'LMT', 'TRAIL', 'MKT', '', None]),
       trigger=st.one_of(_PRICES, st.sampled_from(_NOT_A_PRICE)),
       market=st.one_of(_PRICES, st.sampled_from(_NOT_A_PRICE)))
def test_the_answer_is_none_or_a_reason(side, kind, trigger, market):
    reason = protective_trigger_error(side, kind, trigger, market)
    assert reason is None or (isinstance(reason, str) and len(reason.strip()) > 10)
    if reason is None:
        # the whole of property 1, restated over arbitrary input: nothing is accepted that
        # is not a BUY/SELL of a known protective type with a real trigger ...
        assert side in ('SELL', 'BUY') and kind in ('STP', 'LMT', 'TRAIL')
        assert isinstance(trigger, float) and math.isfinite(trigger) and trigger > 0
        if kind == 'TRAIL':
            assert trigger < 100
        else:
            # ... judged against a real market, on the safe side of it
            assert isinstance(market, float) and math.isfinite(market) and market > 0
            assert _is_safe(side, kind, trigger, market)
