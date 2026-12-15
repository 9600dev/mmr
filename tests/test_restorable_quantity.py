"""How much of a cancelled exit is put back: ``reduction_capacity.restorable_quantity``.

Owner decision 4 of 2026-12-13: "after an IB rejection on an operator command the cancelled
exits are put back no larger than the live position; `protect` restore gets the same clamp".
The size is one pure rule and this file is its oracle:

    None                          the position cannot be read
    0                             nothing is held, or the order would ADD to what is held
    min(what was left, |held|)    otherwise

"What was left" is the remaining quantity recorded when the order was cancelled, or the
order's own quantity when none was recorded - the rule the restore always had.

The oracle below is written a second time and differently (a table of cases, not a min), over
every combination of quantities in eighths of a share: fractional positions exist, and a rule
that is right for whole shares and rounds a half is wrong.
"""
import itertools
import math

import deal
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from trader.trading.reduction_capacity import restorable_quantity

EIGHTHS = [n / 8 for n in range(0, 21)]                       # 0 .. 2.5 shares
RECORDED = [None] + EIGHTHS                                   # the remaining quantity on the record
OWN = [n / 8 for n in range(1, 21)]                           # the order's own quantity: above zero
HELD = [n / 8 for n in range(-20, 21)]                        # signed
UNREADABLE = [None, float('nan'), float('inf'), float('-inf')]


def _expected(left, total, held, action):
    """The rule again, case by case."""
    was_left = total if left is None or left == 0 else left
    if action == 'SELL':
        long = held if held > 0 else 0.0
        return was_left if was_left <= long else long
    short = -held if held < 0 else 0.0
    return was_left if was_left <= short else short


def test_every_quantity_in_eighths_is_put_back_for_what_was_left_or_what_is_held_whichever_is_less():
    wrong = []
    for left, total, held, action in itertools.product(RECORDED, OWN, HELD, ('SELL', 'BUY')):
        answer = restorable_quantity(left, total, held, action)
        if answer is None or answer != _expected(left, total, held, action):
            wrong.append((left, total, held, action, answer))
    assert wrong == [], wrong[:10]


@pytest.mark.parametrize('held', UNREADABLE, ids=['none', 'nan', 'inf', 'minus-inf'])
@pytest.mark.parametrize('action', ['SELL', 'BUY'])
def test_a_position_that_cannot_be_read_is_none_whatever_the_order(held, action):
    for left, total in itertools.product(RECORDED, OWN):
        assert restorable_quantity(left, total, held, action) is None


def test_the_cases_the_decision_names():
    # "SELL STP 100 over 40 shares, or over a flat position, where it opens a short when it triggers"
    assert restorable_quantity(None, 100.0, 40.0, 'SELL') == 40.0
    assert restorable_quantity(None, 100.0, 0.0, 'SELL') == 0.0
    # flipped: the order would add to what is held
    assert restorable_quantity(None, 100.0, -25.0, 'SELL') == 0.0
    assert restorable_quantity(None, 100.0, 25.0, 'BUY') == 0.0
    # the position is at least what was left: all of it, and never more
    assert restorable_quantity(None, 100.0, 100.0, 'SELL') == 100.0
    assert restorable_quantity(None, 100.0, 250.0, 'SELL') == 100.0
    # a part-filled stop: what was left of it, not what it was placed for
    assert restorable_quantity(60.0, 100.0, 100.0, 'SELL') == 60.0
    assert restorable_quantity(60.0, 100.0, 45.5, 'SELL') == 45.5
    # a short position's buy stop
    assert restorable_quantity(None, 100.0, -40.0, 'BUY') == 40.0
    # a recorded remainder of nothing is "none recorded"
    assert restorable_quantity(0.0, 100.0, 100.0, 'SELL') == 100.0
    assert restorable_quantity(float('nan'), 100.0, 70.0, 'SELL') == 70.0


_QUANTITY = st.floats(min_value=1e-9, max_value=1e12, allow_nan=False, allow_infinity=False)
_RECORDED = st.one_of(st.none(), st.just(0.0), st.just(float('nan')), _QUANTITY)
_POSITION = st.one_of(st.none(), st.just(float('nan')), st.just(float('inf')), st.just(float('-inf')),
                      st.floats(min_value=-1e12, max_value=1e12, allow_nan=False, allow_infinity=False))


@settings(max_examples=400, deadline=None)
@given(left=_RECORDED, total=_QUANTITY, held=_POSITION, action=st.sampled_from(['SELL', 'BUY']))
def test_never_above_the_position_never_above_what_was_left_and_none_only_when_unread(left, total, held, action):
    answer = restorable_quantity(left, total, held, action)
    readable = held is not None and math.isfinite(held)
    assert (answer is None) == (not readable)
    if answer is None:
        return
    was_left = left if left is not None and left > 0 else total
    assert 0 <= answer <= abs(held) and answer <= was_left
    reduces = (action == 'SELL' and held > 0) or (action == 'BUY' and held < 0)
    assert (answer > 0) == reduces
    if reduces:
        assert answer == min(was_left, abs(held))


@pytest.mark.parametrize('left, total, action', [
    (None, 0.0, 'SELL'), (None, -5.0, 'SELL'), (None, float('nan'), 'SELL'), (0.0, float('nan'), 'BUY'),
    (None, 100.0, 'HOLD'), (None, 100.0, ''),
], ids=['nothing-left', 'negative', 'not-a-number', 'no-record-and-not-a-number', 'no-side', 'blank-side'])
def test_an_order_with_no_quantity_or_no_side_is_not_sized(left, total, action):
    """Such an order has nothing to put back and no side to judge: the rule answers no number
    for it (the caller's failure arm reports the exit as not restored)."""
    with pytest.raises(deal.PreContractError):
        restorable_quantity(left, total, 100.0, action)
