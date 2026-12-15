"""A close reduces, and only a size that is a number says how.

Invariant of record (G28, BUG-24): `close` sends one market order, on the side
that reduces the position, for no more than is held. Both facts are read off
the position's size, so -

1. *No number, no order.* A size that is not a finite, non-zero number - NaN
   (what the server reports for a position IB has listed and not yet sized),
   an infinity, zero, a word, nothing - states no side and no bound.
   ``close_order`` plans nothing for it, whatever quantity is asked.
2. *Otherwise, the order it always was.* For a finite, non-zero size the plan
   is, to the digit, what the two inline comparisons it replaces computed:
   SELL a long, BUY a short; what is held, or the size asked when that is not
   more; a size asked with a minus sign is that size; an infinite one is the
   whole position. (This is the exit-safety statement of the repair: no close
   that was right is a different order.)
3. *Never more than is held, never the other side.* Stated on its own, not as
   a consequence of 2: for every plan, the side reduces and the quantity is
   not above the position.
4. *What the positions read may confirm.* When the size a close holds is
   unreadable, the positions read can stand in for ONE order only: a stated
   quantity against a reported short - the BUY that was sent in that state -
   and then for no more than that short. A reported long, a flat row, no
   readable report, or no quantity asked: nothing, and the caller is told.

WHAT IS NOT SAID
    What a request for zero shares or for NaN shares means. ``close_order``
    passes both on as they were (property 2 covers them: an order for 0, an
    order for NaN, on the position's own side) and the server refuses them;
    that is pinned as it stands in tests/test_cli_buy_sell_dispatch.py and is
    the owner's to change.

    Whether a reported LONG may be closed with a SELL, or a reported short
    closed whole, from the positions read alone (register, decision 6).
    Property 4 holds the repair to "no": either would be an order MMR does not
    send today.
"""
import math

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from trader.trading.close_order import (CloseOrder, close_order, finite_size, may_close_from_positions_report,
                                        unreadable_size_refusal)

_SETTINGS = settings(max_examples=3000, deadline=None)

_magnitude = st.one_of(st.integers(min_value=1, max_value=10_000_000).map(float),
                       st.floats(min_value=1e-9, max_value=1e12, allow_nan=False, allow_infinity=False))
_held = st.one_of(_magnitude, _magnitude.map(lambda size: -size))
# Anything a float can be, the sizes that are no size drawn on purpose; and whole numbers as a caller types them.
_requested = st.one_of(st.none(),
                       st.sampled_from([0.0, -0.0, float('nan'), float('inf'), float('-inf')]),
                       st.floats(allow_nan=True, allow_infinity=True),
                       st.integers(min_value=-1_000_000, max_value=1_000_000),
                       _magnitude)
_no_size = st.one_of(st.sampled_from([float('nan'), float('inf'), float('-inf'), 0.0, -0.0, 0, None, '', 'eleven',
                                      '11', b'11']),
                     st.text(max_size=5), st.lists(st.floats(), max_size=2), st.dictionaries(st.text(), st.none()))


def _same(left, right) -> bool:
    return (left != left and right != right) or left == right


def _as_it_was(position, requested):
    """The lines ``close_order`` replaced, copied from ``MMR.close_position`` as
    it stood (the CLI handler held the same three)."""
    close_qty = abs(requested) if requested is not None else abs(position)
    if close_qty > abs(position):
        close_qty = abs(position)
    action = 'SELL' if position > 0 else 'BUY'
    return action, close_qty


class TestNoNumberNoOrder:
    @_SETTINGS
    @given(position=_no_size, requested=_requested)
    def test_a_size_that_is_not_a_finite_non_zero_number_plans_nothing(self, position, requested):
        plan = close_order(position, requested)
        assert plan.refusal and plan.action == '' and plan.quantity == 0.0

    @pytest.mark.parametrize('requested', [None, 5, 5.0, 250.0, -5.0, float('inf')])
    @pytest.mark.parametrize('position', [float('nan'), float('inf'), float('-inf')], ids=repr)
    def test_the_counterexample_of_bug_24(self, position, requested):
        """`close AMD --quantity 5` on a row whose size is NaN was BUY 5, and for
        250 it was BUY 250: NaN is not above zero, and nothing is above NaN."""
        assert _as_it_was(float('nan'), 5) == ('BUY', 5) and _as_it_was(float('nan'), 250.0) == ('BUY', 250.0)

        plan = close_order(position, requested)

        assert plan == CloseOrder('', 0.0, plan.refusal) and plan.refusal


class TestTheOrderItAlwaysWas:
    @_SETTINGS
    @given(position=_held, requested=_requested)
    @example(position=11.0, requested=None)
    @example(position=-40.0, requested=40)
    @example(position=-40.0, requested=-40.0)
    @example(position=11.0, requested=float('inf'))
    @example(position=-40.0, requested=float('-inf'))
    @example(position=11.0, requested=float('nan'))
    @example(position=11.0, requested=0)
    @example(position=33.333333333333336, requested=33.33333333333334)
    def test_a_size_that_is_a_number_plans_the_order_the_inline_code_sent(self, position, requested):
        """THE DIFFERENTIAL of the repair, kept: 3,000 cases against the lines it
        replaced. The side is the same word, the quantity the same number (NaN
        where it was NaN), and the same KIND of number - a whole number asked
        as an int goes on as an int, as it did."""
        action, quantity = _as_it_was(position, requested)

        plan = close_order(position, requested)

        assert plan.refusal == ''
        assert plan.action == action
        assert _same(plan.quantity, quantity) and type(plan.quantity) is type(quantity)

    @pytest.mark.parametrize('requested', ['five', b'5', [5.0], {'quantity': 5}, object()], ids=repr)
    def test_a_request_that_is_not_a_number_at_all_plans_nothing(self, requested):
        """The inline code raised TypeError on these where it took ``abs()``."""
        plan = close_order(11.0, requested)
        assert plan.refusal and plan.action == '' and plan.quantity == 0.0


class TestNeverMoreThanIsHeldNeverTheOtherSide:
    @_SETTINGS
    @given(position=st.one_of(_held, _no_size, st.floats(allow_nan=True, allow_infinity=True)), requested=_requested)
    def test_every_plan_reduces_and_is_bounded(self, position, requested):
        plan = close_order(position, requested)
        if plan.refusal:
            assert plan.action == '' and plan.quantity == 0.0
            return
        size = finite_size(position)
        assert size is not None and size != 0
        assert plan.action == ('SELL' if size > 0 else 'BUY')
        assert not plan.quantity > abs(size)
        assert not plan.quantity < 0


class TestWhatThePositionsReadMayConfirm:
    @_SETTINGS
    @given(reported=st.one_of(_held, _no_size, st.floats(allow_nan=True, allow_infinity=True)), requested=_requested)
    def test_only_a_stated_quantity_against_a_reported_short(self, reported, requested):
        size = finite_size(reported)
        expected = requested is not None and size is not None and size < 0

        assert may_close_from_positions_report(reported, requested) is expected

    @_SETTINGS
    @given(reported=_magnitude.map(lambda size: -size), requested=_requested.filter(lambda asked: asked is not None))
    def test_what_it_confirms_is_a_buy_for_no_more_than_the_reported_short(self, reported, requested):
        assert may_close_from_positions_report(reported, requested)

        plan = close_order(reported, requested)

        assert plan.refusal == '' and plan.action == 'BUY'
        assert not plan.quantity > abs(reported)

    @_SETTINGS
    @given(held=st.sampled_from([float('nan'), float('inf'), float('-inf')]),
           reported=st.one_of(st.none(), _held, st.sampled_from([0.0, float('nan'), float('inf')])),
           requested=_requested)
    def test_the_caller_is_told_exactly_when_nothing_may_be_sent(self, held, reported, requested):
        """The refusal is empty exactly when the order may go out; otherwise it
        names the position, says what each read answered and that nothing was
        sent - and for a reported long, the command that does sell."""
        said = unreadable_size_refusal('AMD', held, reported, requested)

        assert (said == '') is may_close_from_positions_report(reported, requested)
        if said:
            assert said.startswith('close AMD: ') and repr(held) in said and 'Nothing was sent.' in said
            size = finite_size(reported)
            assert ('`mmr sell AMD --quantity N --market`' in said) is (size is not None and size > 0)

    @pytest.mark.parametrize(('reported', 'requested'), [
        (11.0, 5.0),                # a long is not sold from the report
        (11.0, None),
        (-40.0, None),              # a short is not closed whole from the report
        (0.0, 5.0), (None, 5.0), (float('nan'), 5.0), (float('-inf'), 5.0), ('-40', 5.0),
    ], ids=repr)
    def test_the_orders_the_repair_does_not_build(self, reported, requested):
        assert may_close_from_positions_report(reported, requested) is False
        assert unreadable_size_refusal('AMD', float('nan'), reported, requested)

    def test_what_a_number_is(self):
        assert finite_size(11) == 11.0 and finite_size(-0.5) == -0.5 and finite_size(True) == 1.0
        assert all(finite_size(value) is None for value in (
            float('nan'), float('inf'), float('-inf'), None, '11', b'11', 'nan', [11.0], object(), 10 ** 400))
        assert math.isfinite(finite_size(1e308))


# --------------------------------------------------------------------------- which read a close believes
#
# ADDED 2026-12-15 - the owner's decision 11 of 2026-12-13 (fix unit D64): "`close` takes side and size
# from the positions read when the cached row has no size or reads zero". A pure addition; the properties
# above are unchanged. Property 4 still describes ``may_close_from_positions_report`` and
# ``unreadable_size_refusal`` as functions; since that decision `close` no longer refuses by them - it
# believes the size ``close_source`` names, stated here:
#
# 5. *One believed size.* The portfolio row's, when it is a finite number other than zero - whatever
#    the positions read says. Otherwise the positions read's, when THAT is one. Otherwise none. Never a
#    size that neither read states, never zero, never a size that is not a number - and whatever is
#    believed, ``close_order`` plans an order for it.

from trader.trading.close_order import close_source                                # noqa: E402

_NAN, _INF = float('nan'), float('inf')
_a_read = st.one_of(st.none(), st.sampled_from([0.0, -0.0, _NAN, _INF, -_INF]), _held,
                    st.floats(allow_nan=True, allow_infinity=True))


def _is_a_size(said) -> bool:
    return said is not None and math.isfinite(said) and said != 0


class TestWhichReadACloseBelieves:
    @_SETTINGS
    @given(portfolio=_a_read, positions=_a_read, requested=_requested)
    def test_the_portfolio_row_when_it_states_a_size_else_the_positions_read_else_neither(
            self, portfolio, positions, requested):
        size, source = close_source(portfolio, positions)

        if _is_a_size(portfolio):
            assert (size, source) == (portfolio, 'portfolio')
        elif _is_a_size(positions):
            assert (size, source) == (positions, 'positions')
        else:
            assert (size, source) == (None, '')
        if size is not None:
            plan = close_order(size, requested)
            assert plan.refusal == '' and plan.action == ('SELL' if size > 0 else 'BUY')

    @pytest.mark.parametrize(('portfolio', 'positions', 'expected'), [
        (11.0, None, (11.0, 'portfolio')),          # a row that states a size: believed, whatever else is said
        (11.0, -40.0, (11.0, 'portfolio')),
        (-40.0, 11.0, (-40.0, 'portfolio')),
        (11.0, 0.0, (11.0, 'portfolio')),
        (11.0, _NAN, (11.0, 'portfolio')),
        (0.0, 11.0, (11.0, 'positions')),           # a row that reads zero says nothing (BUG-23)
        (-0.0, -40.0, (-40.0, 'positions')),
        (_NAN, 11.0, (11.0, 'positions')),          # nor does a row with no size (BUG-24)
        (_INF, -40.0, (-40.0, 'positions')),
        (None, 11.0, (11.0, 'positions')),          # no row at all
        (0.0, 0.0, (None, '')),                     # neither read states a size
        (0.0, None, (None, '')),
        (_NAN, _NAN, (None, '')),
        (_NAN, 0.0, (None, '')),
        (0.0, -_INF, (None, '')),
        (None, None, (None, '')),
    ], ids=repr)
    def test_the_table(self, portfolio, positions, expected):
        assert close_source(portfolio, positions) == expected

