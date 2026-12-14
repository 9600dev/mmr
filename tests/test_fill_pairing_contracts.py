"""The contracts of trader.data.fill_pairing, tested as code.

A contract is only worth what it refuses. This file

  * hands each contract a WRONG answer and checks that it says no - the
    swapped weights, the plain mean, the flipped sign, the missing cap, a
    share or a dollar lost between the fills and the report;
  * replaces each arithmetic step with a wrong implementation and checks that
    the ledger refuses to answer (`deal.PostContractError`) instead of
    reporting the wrong number;
  * checks the other direction: on the arithmetic as it is, no contract fires
    for any input - a contract that is stricter than the code would turn a
    report that works today into an exception;
  * pins the tolerance of each statement from both sides, and the edges of the
    range the statements are made over.

The properties that say what the ledger must do are the spec
(tests/invariants/test_fill_pairing.py). This file is about the verifier.
"""
import datetime as dt
import math
import re
import sys

import deal
import pytest
from deal import introspection
from hypothesis import given, settings, strategies as st

from trader.data import fill_pairing as fp
from trader.data.fill_pairing import (FLAT_SHARES, closed_against_lot, extended_lot,
                                      fill_price_or_none, fill_quantity_or_none, merged_exit,
                                      pair_fills_long_only, summed_pnl)

T0 = dt.datetime(2026, 11, 13, 10, 0)
REL = 1e-12                     # the relative tolerance the contracts state
_SETTINGS = settings(max_examples=300, deadline=None)


def _row(action, quantity, price, order=None, *, strategy='orb_a', conid=1, seconds=0):
    return (strategy, conid, action, quantity, price, T0 + dt.timedelta(seconds=seconds), order)


# ---------------------------------------------------------------------------
# Adding to a lot
# ---------------------------------------------------------------------------

class TestExtendedLot:

    def test_the_basis_is_weighted_by_the_shares_at_each_price(self):
        assert extended_lot(100.0, 10.0, 10.0, 20.0) == (110.0, pytest.approx(1200.0 / 110))
        assert extended_lot(10.0, 20.0, 100.0, 10.0) == (110.0, pytest.approx(1200.0 / 110))
        assert extended_lot(1.0, 5.0, 3.0, 5.0) == (4.0, 5.0)
        assert extended_lot(0.5, 100.0, 0.25, 130.0) == (0.75, pytest.approx(110.0))

    @pytest.mark.parametrize('held_px, px', [(None, 20.0), (10.0, None), (None, None)])
    def test_an_unknown_price_on_either_side_leaves_the_basis_unknown(self, held_px, px):
        assert extended_lot(100.0, held_px, 10.0, px) == (110.0, None)

    @pytest.mark.parametrize('wrong', [
        (110.0, 100 / 110 * 20.0 + 10 / 110 * 10.0),       # weights swapped: 19.09
        (110.0, 15.0),                                      # a plain mean
        (110.0, 10.0),                                      # the basis did not move
        (110.0, 20.0),                                      # the basis became the new price
        (110.0, None),                                      # known prices, no basis
        (100.0, 1200.0 / 110),                              # the shares bought are missing
        (120.0, 1200.0 / 110),
        (110.0, -1200.0 / 110),
    ])
    def test_the_contract_refuses_a_lot_that_lost_or_invented_cost_or_shares(self, wrong):
        assert fp._lot_keeps_its_cost(100.0, 10.0, 10.0, 20.0, (110.0, 1200.0 / 110)) is True
        assert fp._lot_keeps_its_cost(100.0, 10.0, 10.0, 20.0, wrong) is False

    def test_the_contract_refuses_a_basis_when_a_price_is_unknown(self):
        assert fp._lot_keeps_its_cost(100.0, None, 10.0, 20.0, (110.0, None)) is True
        assert fp._lot_keeps_its_cost(100.0, None, 10.0, 20.0, (110.0, 20.0)) is False
        assert fp._lot_keeps_its_cost(100.0, 10.0, 10.0, None, (110.0, 10.0)) is False
        assert fp._lot_keeps_its_cost(100.0, None, 10.0, 20.0, (111.0, None)) is False

    def test_the_cost_statement_holds_to_one_part_in_a_trillion(self):
        basis = 1200.0 / 110
        assert fp._lot_keeps_its_cost(100.0, 10.0, 10.0, 20.0, (110.0, basis * (1 + 0.5 * REL))) is True
        assert fp._lot_keeps_its_cost(100.0, 10.0, 10.0, 20.0, (110.0, basis * (1 - 0.5 * REL))) is True
        assert fp._lot_keeps_its_cost(100.0, 10.0, 10.0, 20.0, (110.0, basis * (1 + 2 * REL))) is False
        assert fp._lot_keeps_its_cost(100.0, 10.0, 10.0, 20.0, (110.0, basis * (1 - 2 * REL))) is False

    @pytest.mark.parametrize('held_qty, held_px, qty, px', [
        (1e300, 10.0, 10.0, 20.0), (100.0, 1e-300, 10.0, 20.0), (100.0, 10.0, 1e-12, 20.0),
        (100.0, 10.0, 10.0, 1e16), (math.inf, 10.0, 10.0, 20.0), (100.0, math.nan, 10.0, 20.0),
        (1e-12, 10.0, 10.0, 20.0), (100.0, 1e16, 10.0, 20.0), (100.0, 10.0, 1e16, 20.0),
        (100.0, 10.0, 10.0, 1e-12),
    ])
    def test_outside_the_book_range_the_cost_statement_is_silent(self, held_qty, held_px, qty, px):
        # Whichever of the four numbers is not ledger-sized, whatever basis is claimed.
        assert fp._lot_keeps_its_cost(held_qty, held_px, qty, px, (held_qty + qty, 12345.0)) is True
        assert fp._lot_is_the_same_bought_in_halves(held_qty, held_px, qty, px, (held_qty + qty, 12345.0)) is True

    @pytest.mark.parametrize('edge', [1e-9, 1e15])
    def test_the_edges_of_the_book_range_are_inside_it(self, edge):
        assert fp._of_book_size(edge) is True
        assert fp._lot_keeps_its_cost(edge, edge, edge, edge, (edge + edge, edge * 3)) is False
        assert fp._lot_is_the_same_bought_in_halves(edge, edge, edge, edge, (edge + edge, edge * 3)) is False

    def test_an_error_is_within_its_allowance_up_to_and_including_it(self):
        assert fp._within(0.0, 0.0) is True             # an exact answer, no allowance needed
        assert fp._within(1e-9, 1e-9) is True and fp._within(-1e-9, 1e-9) is True
        assert fp._within(0.5, 1.0) is True and fp._within(-0.5, 1.0) is True
        assert fp._within(math.nextafter(1e-9, 1.0), 1e-9) is False
        assert fp._within(-1.5, 1.0) is False and fp._within(1e-300, 0.0) is False
        assert fp._within(math.nan, 1.0) is False and fp._within(math.inf, 1e300) is False

    def test_the_book_range(self):
        assert fp._of_book_size(1.0, 2.5, 1e-9, 1e15) is True
        assert fp._of_book_size() is True
        for outside in (0.0, -1.0, 9.99e-10, 1.01e15, math.inf, -math.inf, math.nan):
            assert fp._of_book_size(outside) is False
            assert fp._of_book_size(1.0, outside) is False
            assert fp._of_book_size(outside, 1.0) is False

    @pytest.mark.parametrize('wrong', [(110.0, 15.0), (110.0, 19.09), (110.5, 1200.0 / 110),
                                       (110.0, 1200.0 / 110 * (1 + 2 * REL))])
    def test_the_contract_refuses_a_lot_that_two_halves_would_not_make(self, wrong):
        assert fp._lot_is_the_same_bought_in_halves(100.0, 10.0, 10.0, 20.0, (110.0, 1200.0 / 110)) is True
        assert fp._lot_is_the_same_bought_in_halves(100.0, 10.0, 10.0, 20.0, wrong) is False

    def test_the_halves_statement_is_silent_about_an_unknown_basis(self):
        assert fp._lot_is_the_same_bought_in_halves(100.0, None, 10.0, 20.0, (110.0, None)) is True
        assert fp._lot_is_the_same_bought_in_halves(100.0, 10.0, 10.0, None, (110.0, None)) is True
        assert fp._lot_is_the_same_bought_in_halves(100.0, 10.0, 10.0, 20.0, (110.0, None)) is True
        # One unknown price is enough, whatever basis is claimed beside it (the
        # cost statement refuses that claim; this one has nothing to compare).
        assert fp._lot_is_the_same_bought_in_halves(100.0, None, 10.0, 20.0, (110.0, 15.0)) is True
        assert fp._lot_is_the_same_bought_in_halves(100.0, 10.0, 10.0, None, (110.0, 15.0)) is True

    def test_the_halves_statement_holds_to_one_part_in_a_trillion(self):
        basis = 1200.0 / 110
        for shares, cost, same in ((110.0 * (1 + 0.5 * REL), basis, True), (110.0 * (1 + 2 * REL), basis, False),
                                   (110.0, basis * (1 + 0.5 * REL), True), (110.0, basis * (1 - 0.5 * REL), True),
                                   (110.0, basis * (1 + 2 * REL), False), (110.0, basis * (1 - 2 * REL), False)):
            assert fp._lot_is_the_same_bought_in_halves(100.0, 10.0, 10.0, 20.0, (shares, cost)) is same

    @pytest.mark.parametrize('held_qty, qty', [(0.0, 1.0), (-1.0, 1.0), (math.nan, 1.0), (1.0, 0.0),
                                               (1.0, -1.0), (1.0, math.inf), (1.0, math.nan)])
    def test_a_lot_without_shares_or_a_fill_without_a_finite_quantity_is_refused(self, held_qty, qty):
        with pytest.raises(deal.PreContractError):
            extended_lot(held_qty, 10.0, qty, 20.0)

    def test_a_lot_that_overflowed_is_still_answered(self):
        # What the arithmetic always did with absurd sizes; the contract is silent.
        assert extended_lot(math.inf, 10.0, 5.0, 20.0)[0] == math.inf
        assert extended_lot(1e308, 10.0, 1e308, 20.0) == (math.inf, 0.0)


# ---------------------------------------------------------------------------
# Closing against a lot
# ---------------------------------------------------------------------------

class TestClosedAgainstLot:

    def test_a_sell_within_the_lot_closes_what_was_sold(self):
        assert closed_against_lot(10.0, 100.0, 4.0, 105.0) == (4.0, pytest.approx(20.0), 6.0)
        assert closed_against_lot(10.0, 100.0, 4.0, 95.0) == (4.0, pytest.approx(-20.0), 6.0)
        assert closed_against_lot(10.0, 100.0, 10.0, 100.0) == (10.0, 0.0, 0.0)

    def test_a_sell_beyond_the_lot_closes_the_lot_and_no_more(self):
        assert closed_against_lot(10.0, 100.0, 15.0, 110.0) == (10.0, pytest.approx(100.0), 0.0)
        assert closed_against_lot(0.5, 100.0, 1e6, 110.0) == (0.5, pytest.approx(5.0), 0.0)

    @pytest.mark.parametrize('held_px, px', [(None, 110.0), (100.0, None), (None, None)])
    def test_an_unknown_price_withholds_the_pnl_and_still_closes_the_shares(self, held_px, px):
        assert closed_against_lot(10.0, held_px, 4.0, px) == (4.0, None, 6.0)

    def test_a_pnl_that_is_not_a_finite_number_is_unknown(self):
        huge = 1.7976931348623155e308                       # a price just below the unset sentinel
        assert closed_against_lot(1e9, 1e-9, 1e9, huge) == (1e9, None, 0.0)
        assert closed_against_lot(1e9, huge, 1e9, 1e-9) == (1e9, None, 0.0)
        assert closed_against_lot(10.0, math.nan, 4.0, 110.0) == (4.0, None, 6.0)
        assert closed_against_lot(1.0, 1e-9, 1.0, huge)[1] == pytest.approx(huge)   # finite: reported

    RIGHT = (4.0, 20.0, 6.0)

    @pytest.mark.parametrize('wrong', [
        (5.0, 25.0, 5.0),                                   # more shares than the fill sold
        (0.0, 0.0, 10.0),                                   # nothing closed
        (-4.0, -20.0, 14.0),
        (4.0, 20.0, -6.0),                                  # a negative lot
        (4.0, 20.0, 0.0),                                   # emptied by a fill that did not cover it
        (4.0, -20.0, 6.0),                                  # the sign flipped
        (4.0, 0.0, 6.0),
        (4.0, 20.0001, 6.0),                                # a hundredth of a cent
        (4.0, None, 6.0),                                   # both prices known, no PnL
        (4.0, math.inf, 6.0),
        (4.0, math.nan, 6.0),
    ])
    def test_the_contract_refuses_a_close_outside_the_lot_or_a_wrong_pnl(self, wrong):
        assert fp._close_stays_within_the_lot(10.0, 100.0, 4.0, 105.0, self.RIGHT) is True
        assert fp._close_stays_within_the_lot(10.0, 100.0, 4.0, 105.0, wrong) is False

    def test_the_contract_refuses_a_close_of_more_than_the_lot_holds(self):
        assert fp._close_stays_within_the_lot(10.0, 100.0, 15.0, 110.0, (10.0, 100.0, 0.0)) is True
        assert fp._close_stays_within_the_lot(10.0, 100.0, 15.0, 110.0, (15.0, 150.0, -5.0)) is False
        assert fp._close_stays_within_the_lot(10.0, 100.0, 15.0, 110.0, (15.0, 150.0, 0.0)) is False
        assert fp._close_stays_within_the_lot(10.0, 100.0, 15.0, 110.0, (10.0, 100.0, 5.0)) is False
        # a fill of exactly the lot empties it
        assert fp._close_stays_within_the_lot(10.0, 100.0, 10.0, 110.0, (10.0, 100.0, 0.0)) is True
        assert fp._close_stays_within_the_lot(10.0, 100.0, 10.0, 110.0, (10.0, 100.0, 1e-12)) is False

    @pytest.mark.parametrize('wrong', [
        # the fill sold 4 of the 10 held: every one of them is closed ...
        (2.0, 10.0, 8.0),                                   # half of what was sold closed, the rest still in the lot
        (1.0, 5.0, 9.0),
        (math.nextafter(4.0, 3.0), 20.0, 6.0),              # one bit short: the shares are exact
        (math.nextafter(4.0, 5.0), 20.0, 6.0),
        # ... and the lot is left with exactly the other 6
        (4.0, 20.0, 10.0),                                  # the lot as it was
        (4.0, 20.0, 5.0),                                   # a share gone that nobody sold
        (4.0, 20.0, 7.0),                                   # a share nobody bought
        (4.0, 20.0, math.nextafter(6.0, 7.0)),
        (4.0, 20.0, math.nextafter(6.0, 5.0)),
        (2.0, 10.0, 6.0),                                   # both
    ])
    def test_the_contract_holds_the_shares_closed_and_the_shares_left_exactly(self, wrong):
        """Each wrong answer keeps its PnL in step with the shares it claims,
        and none empties or overdraws the lot: only the share count is wrong.
        To the books a partial sell that closes half of what it sold has lost
        nothing - the other half looks like shares sold beyond the lot - so
        this is the statement that sees it."""
        assert fp._close_stays_within_the_lot(10.0, 100.0, 4.0, 105.0, self.RIGHT) is True
        assert fp._close_stays_within_the_lot(10.0, 100.0, 4.0, 105.0, wrong) is False

    def test_the_shares_are_held_exactly_at_any_size_and_without_prices(self):
        # Outside the book range and with no price the money statement is silent; the shares are not.
        assert fp._close_stays_within_the_lot(1e300, None, 4.0, None, (4.0, None, 1e300)) is True
        assert fp._close_stays_within_the_lot(1e300, None, 4.0, None, (2.0, None, 1e300)) is False
        assert fp._close_stays_within_the_lot(1e300, None, 4.0, None, (4.0, None, 1e299)) is False
        assert fp._close_stays_within_the_lot(1e-12, None, 4.0, None, (1e-12, None, 0.0)) is True
        assert fp._close_stays_within_the_lot(1e-12, None, 4.0, None, (5e-13, None, 5e-13)) is False
        assert fp._close_stays_within_the_lot(math.inf, 100.0, 4.0, 105.0, (4.0, 20.0, math.inf)) is True
        assert fp._close_stays_within_the_lot(math.inf, 100.0, 4.0, 105.0, (4.0, 20.0, 0.0)) is False
        # A share count that is not a number is nobody's.
        assert fp._close_stays_within_the_lot(10.0, None, 4.0, None, (math.nan, None, 6.0)) is False
        assert fp._close_stays_within_the_lot(10.0, None, 4.0, None, (4.0, None, math.nan)) is False

    def test_the_contract_refuses_a_pnl_when_a_price_is_unknown(self):
        assert fp._close_stays_within_the_lot(10.0, None, 4.0, 105.0, (4.0, None, 6.0)) is True
        assert fp._close_stays_within_the_lot(10.0, None, 4.0, 105.0, (4.0, 20.0, 6.0)) is False
        assert fp._close_stays_within_the_lot(10.0, 100.0, 4.0, None, (4.0, 0.0, 6.0)) is False

    def test_the_sign_of_a_pnl_is_judged_at_any_size(self):
        """Outside the book range the money statement is silent, the sign is
        not: a sale above the basis never loses, one below it never gains, and
        one at the basis does neither."""
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 105.0, (4.0, 20.0, 1e300)) is True
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 105.0, (4.0, 123.0, 1e300)) is True
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 105.0, (4.0, -20.0, 1e300)) is False
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 105.0, (4.0, -1e-9, 1e300)) is False
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 95.0, (4.0, 20.0, 1e300)) is False
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 95.0, (4.0, 0.5, 1e300)) is False
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 95.0, (4.0, -20.0, 1e300)) is True
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 100.0, (4.0, 0.0, 1e300)) is True
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 100.0, (4.0, 5.0, 1e300)) is False
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 100.0, (4.0, -5.0, 1e300)) is False
        # Unknown because not finite: allowed outside the range, not inside it.
        assert fp._close_stays_within_the_lot(1e300, 100.0, 4.0, 105.0, (4.0, None, 1e300)) is True

    def test_a_pnl_too_small_to_represent_is_zero_and_that_is_no_violation(self):
        # (1e-200 - 2e-200) x 1e-200 underflows to -0.0; (2e-200 - 1e-200) x 1e-200 to 0.0.
        assert closed_against_lot(1.0, 2e-200, 1e-200, 1e-200) == (1e-200, 0.0, 1.0)
        assert closed_against_lot(1.0, 1e-200, 1e-200, 2e-200) == (1e-200, 0.0, 1.0)
        assert fp._close_stays_within_the_lot(1.0, 2e-200, 1e-200, 1e-200, (1e-200, -0.0, 1.0)) is True
        assert fp._close_stays_within_the_lot(1.0, 1e-200, 1e-200, 2e-200, (1e-200, 0.0, 1.0)) is True

    @pytest.mark.parametrize('held_qty, held_px, qty, px', [
        # one of the four numbers at a time is not ledger-sized, too large or too small
        (1e16, 100.0, 4.0, 105.0), (1e-12, 100.0, 4.0, 105.0),
        (10.0, 1e16, 4.0, 1e15), (10.0, 1e-12, 4.0, 105.0),
        (10.0, 100.0, 1e16, 105.0), (10.0, 100.0, 1e-12, 105.0),
        (10.0, 100.0, 4.0, 1e16), (10.0, 100.0, 4.0, 1e-12),
    ])
    def test_outside_the_book_range_the_money_statement_is_silent(self, held_qty, held_px, qty, px):
        close_qty = min(qty, held_qty)
        # The right sign and the wrong amount: only the money statement could refuse it.
        claimed = (close_qty, math.copysign(1e-30, px - held_px), held_qty - close_qty)
        assert fp._close_stays_within_the_lot(held_qty, held_px, qty, px, claimed) is True
        assert fp._close_is_the_same_sold_in_halves(held_qty, held_px, qty, px, claimed) is True
        # ... and it would: the same claim about ledger-sized numbers is refused by both.
        assert fp._close_stays_within_the_lot(10.0, 100.0, 4.0, 105.0, (4.0, 1e-30, 6.0)) is False
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 4.0, 105.0, (4.0, 1e-30, 6.0)) is False

    def test_the_money_statement_holds_to_one_part_in_a_trillion_of_the_turnover(self):
        turnover = 4.0 * (100.0 + 105.0)
        for delta, accepted in ((0.5 * REL * turnover, True), (-0.5 * REL * turnover, True),
                                (2 * REL * turnover, False), (-2 * REL * turnover, False)):
            assert fp._close_stays_within_the_lot(10.0, 100.0, 4.0, 105.0, (4.0, 20.0 + delta, 6.0)) is accepted

    @pytest.mark.parametrize('wrong', [(4.0, 21.0, 6.0), (3.0, 20.0, 6.0), (4.0, 20.0, 5.0),
                                       (4.0, 20.0 + 2 * REL * 820.0, 6.0), (4.0 * (1 + 2 * REL), 20.0, 6.0),
                                       (4.0, 20.0, 6.0 + 2 * REL * 10.0)])
    def test_the_contract_refuses_a_close_that_two_halves_would_not_make(self, wrong):
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 4.0, 105.0, self.RIGHT) is True
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 4.0, 105.0, wrong) is False

    def test_two_halves_of_an_oversized_sell_close_the_lot_once(self):
        # 15 against 10 in halves of 7.5: the first closes 7.5, the second the other 2.5.
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 15.0, 110.0, (10.0, 100.0, 0.0)) is True
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 15.0, 110.0, (10.0, 75.0, 0.0)) is False
        # 30 against 10: the first half closes everything; the second finds nothing.
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 30.0, 110.0, (10.0, 100.0, 0.0)) is True
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 30.0, 110.0, (10.0, 200.0, 0.0)) is False
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 30.0, 110.0, (20.0, 100.0, 0.0)) is False

    def test_the_halves_statement_is_silent_without_a_pnl_or_outside_the_book_range(self):
        assert fp._close_is_the_same_sold_in_halves(10.0, None, 4.0, 105.0, (4.0, None, 6.0)) is True
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 4.0, None, (4.0, None, 6.0)) is True
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 4.0, 105.0, (4.0, None, 6.0)) is True
        assert fp._close_is_the_same_sold_in_halves(1e300, 100.0, 4.0, 105.0, (4.0, 999.0, 1e300)) is True
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 4.0, 1e16, (4.0, 999.0, 6.0)) is True
        # One unknown price is enough, whatever PnL is claimed beside it.
        assert fp._close_is_the_same_sold_in_halves(10.0, None, 4.0, 105.0, (4.0, 20.0, 6.0)) is True
        assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 4.0, None, (4.0, 20.0, 6.0)) is True

    def test_the_halves_statement_holds_to_one_part_in_a_trillion(self):
        turnover = 4.0 * (100.0 + 105.0)
        for claimed, same in (((4.0 * (1 + 0.5 * REL), 20.0, 6.0), True),
                              ((4.0, 20.0 + 0.5 * REL * turnover, 6.0), True),
                              ((4.0, 20.0 - 0.5 * REL * turnover, 6.0), True),
                              ((4.0, 20.0, 6.0 + 0.5 * REL * 10.0), True),
                              ((4.0, 20.0, 6.0 - 0.5 * REL * 10.0), True),
                              ((4.0, 20.0 - 2 * REL * turnover, 6.0), False),
                              ((4.0, 20.0, 6.0 - 2 * REL * 10.0), False)):
            assert fp._close_is_the_same_sold_in_halves(10.0, 100.0, 4.0, 105.0, claimed) is same

    @pytest.mark.parametrize('held_qty, qty', [(0.0, 1.0), (-1.0, 1.0), (math.nan, 1.0), (1.0, 0.0),
                                               (1.0, -1.0), (1.0, math.inf), (1.0, math.nan)])
    def test_a_lot_without_shares_or_a_fill_without_a_finite_quantity_is_refused(self, held_qty, qty):
        with pytest.raises(deal.PreContractError):
            closed_against_lot(held_qty, 100.0, qty, 105.0)

    def test_a_lot_that_overflowed_is_still_answered(self):
        assert closed_against_lot(math.inf, 100.0, 4.0, 105.0) == (4.0, pytest.approx(20.0), math.inf)


# ---------------------------------------------------------------------------
# Merging the partial fills of one exit
# ---------------------------------------------------------------------------

class TestMergedExit:

    def test_the_exit_price_is_weighted_by_the_shares_at_each_price(self):
        assert merged_exit(30.0, 12.0, 50.0, 12.5) == (80.0, pytest.approx(12.3125))
        assert merged_exit(1.0, 100.0, 3.0, 104.0) == (4.0, pytest.approx(103.0))

    @pytest.mark.parametrize('trade_px, px', [(None, 12.5), (12.0, None), (None, None)])
    def test_one_unpriced_partial_leaves_the_exit_price_unknown(self, trade_px, px):
        assert merged_exit(30.0, trade_px, 50.0, px) == (80.0, None)

    @pytest.mark.parametrize('wrong', [
        (80.0, 12.25),                                      # a plain mean
        (80.0, (12.0 * 50 + 12.5 * 30) / 80),               # weights swapped
        (80.0, 12.0), (80.0, 12.5), (80.0, None),
        (50.0, 12.3125), (30.0, 12.3125), (81.0, 12.3125),
        (80.0, 12.3125 * (1 + 2 * REL)), (80.0, 12.3125 * (1 - 2 * REL)),
    ])
    def test_the_contract_refuses_an_exit_that_lost_or_invented_notional_or_shares(self, wrong):
        assert fp._exit_keeps_its_notional(30.0, 12.0, 50.0, 12.5, (80.0, 12.3125)) is True
        assert fp._exit_keeps_its_notional(30.0, 12.0, 50.0, 12.5, (80.0, 12.3125 * (1 + 0.5 * REL))) is True
        assert fp._exit_keeps_its_notional(30.0, 12.0, 50.0, 12.5, wrong) is False

    def test_the_contract_refuses_an_exit_price_when_a_partial_is_unpriced(self):
        assert fp._exit_keeps_its_notional(30.0, None, 50.0, 12.5, (80.0, None)) is True
        assert fp._exit_keeps_its_notional(30.0, None, 50.0, 12.5, (80.0, 12.5)) is False
        assert fp._exit_keeps_its_notional(30.0, 12.0, 50.0, None, (80.0, 12.0)) is False
        assert fp._exit_keeps_its_notional(30.0, None, 50.0, 12.5, (81.0, None)) is False

    @pytest.mark.parametrize('trade_qty, trade_px, close_qty, px', [
        (1e300, 12.0, 50.0, 12.5), (30.0, 12.0, 50.0, 1e-12), (1e-12, 12.0, 50.0, 12.5),
        (30.0, 1e16, 50.0, 12.5), (30.0, 1e-12, 50.0, 12.5), (30.0, 12.0, 1e16, 12.5),
        (30.0, 12.0, 1e-12, 12.5), (30.0, 12.0, 50.0, 1e16),
    ])
    def test_outside_the_book_range_the_notional_statement_is_silent(self, trade_qty, trade_px,
                                                                     close_qty, px):
        assert fp._exit_keeps_its_notional(trade_qty, trade_px, close_qty, px,
                                           (trade_qty + close_qty, 999.0)) is True

    @pytest.mark.parametrize('trade_qty, close_qty', [(0.0, 1.0), (-1.0, 1.0), (math.nan, 1.0),
                                                      (1.0, 0.0), (1.0, math.inf), (1.0, math.nan)])
    def test_an_exit_without_shares_is_refused(self, trade_qty, close_qty):
        with pytest.raises(deal.PreContractError):
            merged_exit(trade_qty, 12.0, close_qty, 12.5)

    def test_the_pnl_of_an_exit_is_the_sum_of_its_partials(self):
        assert summed_pnl(20.0, -5.5) == 14.5
        assert summed_pnl(0.0, 0.0) == 0.0
        assert summed_pnl(math.inf, 1.0) == math.inf        # an overflowed total is not hidden

    @pytest.mark.parametrize('trade_pnl, pnl', [(None, 5.0), (20.0, None), (None, None)])
    def test_one_unknown_partial_makes_the_pnl_of_the_exit_unknown(self, trade_pnl, pnl):
        assert summed_pnl(trade_pnl, pnl) is None

    def test_the_contract_refuses_a_pnl_that_is_not_the_sum(self):
        assert fp._pnl_is_summed_or_unknown(20.0, -5.5, 14.5) is True
        assert fp._pnl_is_summed_or_unknown(20.0, -5.5, 25.5) is False
        assert fp._pnl_is_summed_or_unknown(20.0, -5.5, None) is False
        assert fp._pnl_is_summed_or_unknown(None, -5.5, None) is True
        assert fp._pnl_is_summed_or_unknown(20.0, None, None) is True
        assert fp._pnl_is_summed_or_unknown(None, -5.5, -5.5) is False
        assert fp._pnl_is_summed_or_unknown(20.0, None, 20.0) is False

    @pytest.mark.parametrize('trade_pnl, pnl', [(math.nan, 1.0), (1.0, math.nan), (1.0, math.inf),
                                                (1.0, -math.inf)])
    def test_a_pnl_that_is_not_a_number_is_refused(self, trade_pnl, pnl):
        with pytest.raises(deal.PreContractError):
            summed_pnl(trade_pnl, pnl)


# ---------------------------------------------------------------------------
# Which rows are fills, and at what price
# ---------------------------------------------------------------------------

class TestFillRows:

    @pytest.mark.parametrize('quantity, shares', [
        (1, 1.0), (10.5, 10.5), (5e-324, 5e-324), (1e300, 1e300), ('7', 7.0), (' 2.5 ', 2.5),
    ])
    def test_a_positive_finite_quantity_is_the_shares_moved(self, quantity, shares):
        assert fill_quantity_or_none(quantity) == shares

    @pytest.mark.parametrize('quantity', [0, 0.0, -0.0, -1, -1e-300, math.nan, math.inf, -math.inf,
                                          True, False, None, '', 'ten', 'nan', 'inf', 10 ** 400,
                                          [], [1.0], {}, pytest.param(object(), id='an object')],
                             ids=repr)
    def test_anything_else_is_not_a_fill(self, quantity):
        assert fill_quantity_or_none(quantity) is None

    @pytest.mark.parametrize('price, proven', [
        (10.0, 10.0), (1, 1.0), ('12.5', 12.5), (5e-324, 5e-324),
        (math.nextafter(sys.float_info.max, 0.0), math.nextafter(sys.float_info.max, 0.0)),
    ])
    def test_a_positive_finite_price_below_the_sentinel_is_proven(self, price, proven):
        assert fill_price_or_none(price) == proven
        assert fill_price_or_none(price, price_evaluable=True) == proven

    @pytest.mark.parametrize('price', [None, 0, 0.0, -0.0, -1.0, math.nan, math.inf, -math.inf,
                                       sys.float_info.max, True, False, 'missing', '', 10 ** 400,
                                       [], pytest.param(object(), id='an object')], ids=repr)
    def test_anything_else_is_not_a_price(self, price):
        assert fill_price_or_none(price) is None

    @pytest.mark.parametrize('flag', [False, None, 0, 1, 'true', 1.0])
    def test_a_price_is_proven_only_when_the_row_says_exactly_true(self, flag):
        assert fill_price_or_none(10.0, price_evaluable=flag) is None

    def test_a_row_the_guard_refuses_is_skipped_and_the_rows_after_it_are_read(self):
        book = [_row('BUY', 10, 100.0), _row('SELL', 10, 110.0, seconds=9)]
        for stray in (0, -3, math.nan, math.inf, True, None, 'ten', 10 ** 400, [], object()):
            for side in ('BUY', 'SELL'):
                rows = [book[0], _row(side, stray, 105.0, seconds=1), book[1]]
                closed, open_lots, unmatched = pair_fills_long_only(rows)
                assert [trade['pnl'] for trade in closed] == [pytest.approx(100.0)], (stray, side)
                assert open_lots == [] and unmatched == 0, (stray, side)


# ---------------------------------------------------------------------------
# The books: what the contract on the pairing accepts and refuses
# ---------------------------------------------------------------------------

BOOK = [
    _row('BUY', 100.0, 10.0, 'e1', seconds=0),
    _row('BUY', 10.0, 20.0, 'e2', seconds=1),                              # basis 1200 / 110
    _row('SELL', 30.0, 12.0, 'x1', seconds=2),
    _row('SELL', 50.0, 12.5, 'x1', seconds=3),                             # one exit, two partials
    _row('BUY', 7.0, 50.0, 'e3', strategy='vwap_b', conid=2, seconds=4),   # another book, stays open
    _row('SELL', 3.0, 9.0, 'x2', strategy='vwap_b', conid=1, seconds=5),   # nothing attributed
    _row('SELL', 40.0, 9.5, 'x3', seconds=6),                              # oversized: 30 are held
    _row('BUY', 2.0, 31.0, 'e4', seconds=7),
]


def _paired_book():
    closed, open_lots, unmatched = pair_fills_long_only(BOOK)
    return [dict(trade) for trade in closed], [dict(lot) for lot in open_lots], unmatched


class TestTheBooksBalance:

    def test_the_book_the_refusals_below_start_from(self):
        closed, open_lots, unmatched = _paired_book()
        basis = 1200.0 / 110
        assert [(t['quantity'], t['fills']) for t in closed] == [(80.0, 2), (30.0, 1)]
        assert closed[0]['exit_price'] == pytest.approx(12.3125)
        assert closed[0]['pnl'] == pytest.approx(30 * (12.0 - basis) + 50 * (12.5 - basis))
        assert closed[1]['pnl'] == pytest.approx(30 * (9.5 - basis))
        assert open_lots == [{'strategy': 'vwap_b', 'conid': 2, 'quantity': 7.0, 'entry_price': 50.0},
                             {'strategy': 'orb_a', 'conid': 1, 'quantity': 2.0, 'entry_price': 31.0}]
        assert unmatched == 1
        assert fp._books_balance(BOOK, (closed, open_lots, unmatched)) is True

    @pytest.mark.parametrize('doctor', [
        lambda closed, lots: closed[0].update(quantity=79.0),              # a share lost
        lambda closed, lots: closed[0].update(quantity=81.0),              # a share invented
        lambda closed, lots: closed[1].update(quantity=40.0),              # the cap ignored: 10 never held
        lambda closed, lots: closed.pop(),                                 # a trade lost
        lambda closed, lots: closed.append(dict(closed[1])),               # a trade counted twice
        lambda closed, lots: lots.pop(),                                   # the open lot lost
        lambda closed, lots: lots.append(dict(lots[1])),                   # ... or held twice
        lambda closed, lots: lots[1].update(quantity=3.0),
        lambda closed, lots: lots[1].update(quantity=0.0),
        lambda closed, lots: lots[1].update(quantity=-2.0),
        lambda closed, lots: lots[0].update(conid=7),                      # a lot in something never bought
        lambda closed, lots: closed[0].update(strategy='nobody'),          # a trade nobody made
        lambda closed, lots: closed[1].update(strategy='vwap_b'),          # ... in a book that only sold
        lambda closed, lots: lots[0].update(conid=1),                      # a lot in a book that only sold
        lambda closed, lots: closed[0].update(quantity=0.0),
        lambda closed, lots: closed[0].update(quantity=math.nan),
        lambda closed, lots: closed[0].update(fills=0),
        lambda closed, lots: closed[0].update(pnl=closed[0]['pnl'] + 1.0),     # a dollar invented
        lambda closed, lots: closed[0].update(pnl=closed[0]['pnl'] - 0.01),    # a cent lost
        lambda closed, lots: closed[0].update(pnl=-closed[0]['pnl']),
        lambda closed, lots: closed[0].update(pnl=None),                   # every price known, no PnL
        lambda closed, lots: closed[0].update(exit_price=None),
        lambda closed, lots: closed[0].update(exit_price=12.25),           # a plain mean of the partials
        lambda closed, lots: lots[1].update(entry_price=None),
        lambda closed, lots: lots[1].update(entry_price=30.0),             # the cost in the lot changed
        lambda closed, lots: lots[0].update(entry_price=51.0),
    ])
    def test_the_contract_refuses_a_report_that_lost_or_invented_a_share_or_a_dollar(self, doctor):
        closed, open_lots, unmatched = _paired_book()
        doctor(closed, open_lots)
        assert fp._books_balance(BOOK, (closed, open_lots, unmatched)) is False

    def test_a_trade_or_a_lot_without_shares_is_not_a_report_even_when_nothing_else_is_wrong(self):
        closed, open_lots, unmatched = _paired_book()
        empty_trade = dict(closed[1], quantity=0.0, pnl=0.0)
        assert fp._books_balance(BOOK, (closed + [empty_trade], open_lots, unmatched)) is False
        assert fp._books(BOOK, (closed + [empty_trade], open_lots, unmatched)) is None
        # A flat book reported with a lot of nothing.
        rows = [_row('BUY', 10.0, 100.0), _row('SELL', 10.0, 110.0, seconds=1)]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        assert open_lots == [] and fp._books_balance(rows, (closed, open_lots, unmatched)) is True
        nothing = {'strategy': 'orb_a', 'conid': 1, 'quantity': 0.0, 'entry_price': 100.0}
        assert fp._books_balance(rows, (closed, [nothing], unmatched)) is False
        assert fp._books(rows, (closed, [nothing], unmatched)) is None

    def test_the_two_sides_of_each_book_as_they_are_drawn_up(self):
        """What the fill rows say (left) and what the report says (right), for
        the three books of the fixture. The allowances are computed from
        these counts, so the counts are part of the statement."""
        books = fp._books(BOOK, pair_fills_long_only(BOOK))
        assert set(books) == {('orb_a', 1), ('vwap_b', 2), ('vwap_b', 1)}
        basis = 1200.0 / 110

        orb = books[('orb_a', 1)]
        assert (orb.fills, orb.sells, orb.sized, orb.priced) == (6, 3, True, True)
        assert (orb.bought, orb.cost, orb.buy_px) == (112.0, 1000.0 + 200.0 + 62.0, 31.0)
        assert (orb.sold, orb.proceeds, orb.sell_px) == (120.0, 360.0 + 625.0 + 380.0, 12.5)
        assert orb.closed == 110.0 and orb.open == 2.0 and orb.basis == 31.0
        assert orb.realized == pytest.approx(30 * (12.0 - basis) + 50 * (12.5 - basis) + 30 * (9.5 - basis))
        assert orb.exits == pytest.approx(360.0 + 625.0 + 285.0)

        held = books[('vwap_b', 2)]
        assert (held.fills, held.sells, held.bought, held.cost, held.buy_px) == (1, 0, 7.0, 350.0, 50.0)
        assert (held.sold, held.proceeds, held.sell_px, held.closed) == (0.0, 0.0, 0.0, 0.0)
        assert (held.realized, held.exits, held.open, held.basis) == (0.0, 0.0, 7.0, 50.0)

        stray = books[('vwap_b', 1)]                       # sold what it was never attributed
        assert (stray.fills, stray.sells, stray.bought, stray.cost) == (1, 1, 0.0, 0.0)
        assert (stray.sold, stray.proceeds, stray.sell_px) == (3.0, 27.0, 9.0)
        assert (stray.closed, stray.open, stray.realized, stray.exits, stray.basis) == (0.0, 0.0, 0.0, 0.0, 0.0)

    def test_a_book_with_an_unknown_or_outsized_price_is_drawn_up_as_unpriced(self):
        rows = [_row('BUY', 10.0, None), _row('BUY', 5.0, 0.5, seconds=1),
                _row('SELL', 4.0, 1e16, seconds=2), _row('SELL', 2.0, 0.75, seconds=3),
                _row('BUY', 1e-12, 20.0, strategy='vwap_b', seconds=4)]
        books = fp._books(rows, pair_fills_long_only(rows))
        book = books[('orb_a', 1)]
        assert book.priced is False and book.sized is True
        # Only the rows with a usable price are in the money columns.
        assert (book.cost, book.buy_px, book.proceeds, book.sell_px) == (2.5, 0.5, 1.5, 0.75)
        assert (book.bought, book.sold, book.fills, book.sells) == (15.0, 6.0, 4, 2)
        assert book.realized is None and book.exits == pytest.approx(4e16 + 1.5) and book.basis is None
        dust = books[('vwap_b', 1)]
        assert dust.sized is False and dust.priced is True and dust.cost == pytest.approx(2e-11)

    def test_an_empty_book(self):
        book = fp._Book()
        assert (book.fills, book.sells, book.sized, book.priced) == (0, 0, True, True)
        assert (book.bought, book.cost, book.buy_px, book.sold, book.proceeds, book.sell_px) == (0.0,) * 6
        assert (book.closed, book.realized, book.exits, book.open, book.basis) == (0.0,) * 5
        assert fp._books([], ([], [], 0)) == {}
        assert fp._books_balance([], ([], [], 0)) is True

    @pytest.mark.parametrize('unmatched, possible', [(1, True), (0, True), (2, True), (4, True),
                                                     (5, False), (-1, False)])
    def test_there_cannot_be_more_unmatched_sells_than_sell_rows(self, unmatched, possible):
        closed, open_lots, _unmatched = _paired_book()
        assert fp._books_balance(BOOK, (closed, open_lots, unmatched)) is possible

    def test_a_consistently_wrong_exit_is_caught_at_the_proceeds(self):
        """PnL and exit price moved together keep 'realized = exits - cost'
        true. With every share sold matched, the exits must still be what the
        SELL rows brought in."""
        rows = BOOK[:4]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is True
        trade = dict(closed[0])
        trade['exit_price'] += 1.0
        trade['pnl'] += 80.0
        assert fp._books_balance(rows, ([trade], open_lots, unmatched)) is False

    def test_what_the_books_cannot_see_in_a_book_with_an_oversized_sell(self):
        """The limit, written down. Shares sold beyond the lot are capped and
        their proceeds are nobody's, so in such a book the SELL rows no longer
        say what the exits must add up to: an exit price and its PnL moved
        TOGETHER pass the books. Each alone does not, and the step that
        computes them carries its own contract."""
        closed, open_lots, unmatched = _paired_book()                  # SELL 40 against 30 held
        basis = 1200.0 / 110
        closed[1].update(exit_price=12.0, pnl=30 * (12.0 - basis))
        assert fp._books_balance(BOOK, (closed, open_lots, unmatched)) is True
        closed[1].update(pnl=30 * (9.5 - basis))                       # the PnL put back: inconsistent
        assert fp._books_balance(BOOK, (closed, open_lots, unmatched)) is False

    def test_an_unpriced_book_is_still_held_to_its_shares(self):
        rows = [_row('BUY', 10.0, None), _row('SELL', 4.0, 110.0, seconds=1)]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        assert closed[0]['pnl'] is None and open_lots[0]['entry_price'] is None
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is True
        # No money statement without prices: any PnL is unverifiable, not refused ...
        assert fp._books_balance(rows, ([dict(closed[0], pnl=123.0)], open_lots, unmatched)) is True
        # ... but a share is a share.
        assert fp._books_balance(rows, ([dict(closed[0], quantity=5.0)], open_lots, unmatched)) is False
        assert fp._books_balance(rows, (closed, [], unmatched)) is False

    def test_one_unpriced_book_does_not_excuse_another(self):
        rows = [_row('BUY', 10.0, None, strategy='vwap_b'), _row('BUY', 10.0, 100.0),
                _row('SELL', 10.0, 110.0, seconds=1)]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is True
        assert fp._books_balance(rows, ([dict(closed[0], pnl=101.0)], open_lots, unmatched)) is False

    @pytest.mark.parametrize('price', [1e-12, 1e16, 9.9e-10, 1.01e15])
    def test_a_price_outside_the_book_range_silences_the_money_and_not_the_shares(self, price):
        rows = [_row('BUY', 10.0, price), _row('SELL', 4.0, 110.0, seconds=1)]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        assert fp._books_balance(rows, ([dict(closed[0], pnl=123.0)], open_lots, unmatched)) is True
        assert fp._books_balance(rows, ([dict(closed[0], quantity=5.0)], open_lots, unmatched)) is False

    @pytest.mark.parametrize('quantity', [1e-12, 1e16, 9.9e-10, 1.01e15, 1e300])
    def test_a_quantity_outside_the_book_range_silences_the_book(self, quantity):
        rows = [_row('BUY', quantity, 100.0), _row('BUY', 10.0, 100.0, seconds=1)]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        doctored = [dict(open_lots[0], quantity=open_lots[0]['quantity'] * 2)]
        assert fp._books_balance(rows, (closed, doctored, unmatched)) is True
        # ... but not a book of ordinary size beside it.
        rows.append(_row('BUY', 5.0, 50.0, strategy='vwap_b', seconds=2))
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        other = [lot for lot in open_lots if lot['strategy'] == 'vwap_b'][0]
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is True
        other['quantity'] = 6.0
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is False

    @pytest.mark.parametrize('edge', [1e-9, 1e15])
    def test_a_book_at_the_edge_of_the_range_is_held_to_account(self, edge):
        rows = [_row('BUY', edge, edge), _row('BUY', edge, edge, seconds=1)]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is True
        assert fp._books_balance(rows, (closed, [dict(open_lots[0], entry_price=edge * 1.5)], unmatched)) is False
        assert fp._books_balance(rows, (closed, [dict(open_lots[0], quantity=edge * 3)], unmatched)) is False

    def test_rows_that_are_not_fills_are_on_neither_side_of_the_books(self):
        rows = BOOK + [_row('HOLD', 5.0, 10.0), _row('BUY', 0.0, 10.0), _row('SELL', math.nan, 10.0),
                       _row(None, 5.0, 10.0), _row('buy', True, 10.0), ('orb_a', 1, 'SELL', 'x', 1.0, T0)]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        assert (closed, open_lots, unmatched) == pair_fills_long_only(BOOK)
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is True
        assert fp._books_balance(rows, (closed, open_lots, 4)) is True
        assert fp._books_balance(rows, (closed, open_lots, 5)) is False     # still only four SELL fills

    def test_lower_case_sides_are_fills_on_both_sides_of_the_books(self):
        rows = [_row('buy', 10.0, 100.0), _row('Sell', 4.0, 110.0, seconds=1)]
        result = pair_fills_long_only(rows)
        assert fp._books_balance(rows, result) is True
        assert fp._books_balance(rows, (result[0], result[1], 1)) is True
        assert fp._books_balance(rows, (result[0], result[1], 2)) is False

    def test_a_book_of_exactly_one_share_balances(self):
        # The smallest whole position. Nothing about the number one is special
        # to the books: bought one, sold one, a trade; bought one more, a lot.
        rows = [_row('BUY', 1.0, 10.0), _row('SELL', 1.0, 11.0, seconds=1)]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        assert [(trade['quantity'], trade['pnl']) for trade in closed] == [(1.0, pytest.approx(1.0))]
        assert open_lots == [] and unmatched == 0
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is True
        closed, open_lots, unmatched = pair_fills_long_only([_row('BUY', 1.0, 10.0, strategy='vwap_b')])
        assert open_lots == [{'strategy': 'vwap_b', 'conid': 1, 'quantity': 1.0, 'entry_price': 10.0}]

    def test_six_field_rows_balance_like_seven_field_rows(self):
        rows = [row[:6] for row in BOOK]
        closed, open_lots, unmatched = pair_fills_long_only(rows)
        assert [(t['quantity'], t['fills']) for t in closed] == [(30.0, 1), (50.0, 1), (30.0, 1)]
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is True


class TestTheToleranceOfTheBooks:
    """Each statement, from just inside its allowance and from just outside."""

    def _book(self, **figures):
        book = fp._Book()
        for name, value in figures.items():
            setattr(book, name, value)
        return book

    def _flat(self, **figures):
        """Bought 1,000 @ 10 in two fills, sold 1,000 @ 12 in two fills, flat."""
        base = dict(fills=4, sells=2, bought=1_000.0, cost=10_000.0, buy_px=10.0, sold=1_000.0,
                    proceeds=12_000.0, sell_px=12.0, closed=1_000.0, realized=2_000.0,
                    exits=12_000.0, open=0.0, basis=0.0)
        base.update(figures)
        return self._book(**base)

    def test_a_balanced_book_balances(self):
        assert fp._book_balances(self._flat()) is True
        assert fp._book_balances(fp._Book()) is True

    def test_shares_bought_and_not_accounted_for(self):
        slack = REL * 4 * 1_000.0                 # 4e-9
        dust = FLAT_SHARES * 2                    # 2e-9: each of two exits may leave a billionth
        for gap, balanced in ((0.9 * (dust + slack), True), (1.1 * (dust + slack), False)):
            assert fp._book_balances(self._flat(closed=1_000.0 - gap, sold=1_000.0 - gap,
                                                proceeds=12_000.0 - 12 * gap,
                                                exits=12_000.0 - 12 * gap,
                                                realized=2_000.0 - 2 * gap)) is balanced
            assert fp._book_balances(self._flat(open=gap, basis=10.0, closed=1_000.0,
                                                priced=False)) is balanced
        # With no exit there is no flat rule: only rounding is allowed.
        only_bought = dict(fills=4, sells=0, sold=0.0, proceeds=0.0, sell_px=0.0, closed=0.0,
                           realized=0.0, exits=0.0, basis=10.0)
        assert fp._book_balances(self._flat(open=1_000.0, **only_bought)) is True
        assert fp._book_balances(self._flat(open=1_000.0 - 0.9 * slack, priced=False, **only_bought)) is True
        assert fp._book_balances(self._flat(open=1_000.0 - 1.1 * slack, priced=False, **only_bought)) is False
        assert fp._book_balances(self._flat(open=1_000.0 + 1.1 * slack, priced=False, **only_bought)) is False

    def test_the_allowances_grow_with_the_number_of_fills_and_of_exits(self):
        gap = 5e-9
        tight = dict(closed=1_000.0 - gap, priced=False)
        assert fp._book_balances(self._flat(fills=1, sells=1, **tight)) is False       # 1e-9 + 1e-9
        assert fp._book_balances(self._flat(fills=4, sells=1, **tight)) is True        # 1e-9 + 4e-9
        assert fp._book_balances(self._flat(fills=1, sells=4, **tight)) is True        # 4e-9 + 1e-9
        assert fp._book_balances(self._flat(fills=2, sells=2, **tight)) is False       # 2e-9 + 2e-9

    def test_shares_closed_and_never_sold(self):
        slack = REL * 4 * 800.0
        for excess, balanced in ((0.9 * slack, True), (1.1 * slack, False)):
            assert fp._book_balances(self._flat(bought=800.0 + excess, closed=800.0 + excess,
                                                sold=800.0, priced=False)) is balanced

    def test_money_in_the_lot(self):
        slack = REL * 4 * (10_000.0 + 12_000.0)   # 8.8e-8
        dust = FLAT_SHARES * 2 * 10.0             # 2e-8: two flat lots at the highest buy price
        for gap, balanced in ((0.9 * (dust + slack), True), (1.1 * (dust + slack), False)):
            assert fp._book_balances(self._flat(realized=2_000.0 + gap)) is balanced
            assert fp._book_balances(self._flat(realized=2_000.0 - gap)) is balanced
        # The same book with half still open at a basis of 10.
        half = dict(sold=500.0, proceeds=6_000.0, closed=500.0, exits=6_000.0, open=500.0, basis=10.0,
                    realized=1_000.0)
        assert fp._book_balances(self._flat(**half)) is True
        assert fp._book_balances(self._flat(**dict(half, basis=10.0 + 1e-9))) is False
        assert fp._book_balances(self._flat(**dict(half, realized=1_000.0 + 1e-6))) is False
        assert fp._book_balances(self._flat(**dict(half, cost=10_000.0 + 1e-6))) is False
        assert fp._book_balances(self._flat(**dict(half, exits=6_000.0 + 1e-6, proceeds=6_000.0 + 1e-6))) is False

    def test_money_at_the_exit(self):
        allowance = (FLAT_SHARES * 2 + REL * 4 * 1_000.0) * 12.0      # 7.2e-8
        for gap, balanced in ((0.9 * allowance, True), (1.1 * allowance, False)):
            assert fp._book_balances(self._flat(proceeds=12_000.0 + gap)) is balanced
            assert fp._book_balances(self._flat(proceeds=12_000.0 - gap)) is balanced
        # Shares sold beyond what was matched are capped: their proceeds are nobody's.
        oversold = dict(sold=1_000.0 + 3e-9, proceeds=12_000.0 + 500.0)
        assert fp._book_balances(self._flat(**oversold)) is True
        assert fp._book_balances(self._flat(sold=1_000.0 + 1.9e-9, proceeds=12_000.0 + 500.0)) is False

    def test_the_proceeds_are_held_to_account_up_to_and_including_the_flat_rule(self):
        """Two exits may each leave a billionth of a share: 2e-9 sold and not
        matched is still 'every share sold was matched'. One bit more is an
        oversized sell, and its proceeds are nobody's."""
        allowed = FLAT_SHARES * 2
        book = dict(bought=4e-9, cost=4e-8, closed=2e-9, open=2e-9, basis=10.0,
                    realized=2e-9 * 2.0, exits=2e-9 * 12.0)
        assert 4e-9 - 2e-9 == allowed
        # 2e-9 unmatched shares at 12 may account for 2.4e-8 of proceeds, no more.
        assert fp._book_balances(self._flat(sold=4e-9, proceeds=4e-9 * 12.0, **book)) is True
        assert fp._book_balances(self._flat(sold=4e-9, proceeds=1.0, **book)) is False       # judged
        beyond = math.nextafter(4e-9, 1.0)
        assert fp._book_balances(self._flat(sold=beyond, proceeds=1.0, **book)) is True      # not judged

    def test_a_priced_book_has_no_unknown_figure(self):
        assert fp._book_balances(self._flat(realized=None)) is False
        assert fp._book_balances(self._flat(exits=None)) is False
        assert fp._book_balances(self._flat(basis=None)) is False
        for figure in ('realized', 'exits', 'basis'):
            assert fp._book_balances(self._flat(priced=False, **{figure: None})) is True

    def test_a_book_with_a_quantity_outside_the_range_is_not_judged(self):
        assert fp._book_balances(self._flat(sized=False, closed=1.0, realized=None)) is True
        assert fp._book_balances(self._flat(sized=True, closed=1.0)) is False


# ---------------------------------------------------------------------------
# A wrong step makes the ledger refuse to answer
# ---------------------------------------------------------------------------

def _swapped_weights(held_qty, held_px, qty, px):
    new_qty = held_qty + qty
    return new_qty, qty / new_qty * held_px + held_qty / new_qty * px


def _plain_mean(held_qty, held_px, qty, px):
    return held_qty + qty, (held_px + px) / 2


def _sign_flipped(held_qty, held_px, qty, px):
    close_qty = min(qty, held_qty)
    return close_qty, (held_px - px) * close_qty, held_qty - close_qty


def _uncapped(held_qty, held_px, qty, px):
    return qty, (px - held_px) * qty, max(0.0, held_qty - qty)


def _nothing_left(held_qty, held_px, qty, px):
    close_qty = min(qty, held_qty)
    return close_qty, (px - held_px) * close_qty, 0.0


def _mean_exit(trade_qty, trade_exit_px, close_qty, px):
    return trade_qty + close_qty, (trade_exit_px + px) / 2


def _last_exit(trade_qty, trade_exit_px, close_qty, px):
    return close_qty, px


@pytest.mark.parametrize('step, wrong', [
    ('extended_lot', _swapped_weights),
    ('extended_lot', _plain_mean),
    ('extended_lot', lambda held_qty, held_px, qty, px: (held_qty + qty, held_px)),
    ('extended_lot', lambda held_qty, held_px, qty, px: (held_qty + qty, None)),
    ('extended_lot', lambda held_qty, held_px, qty, px: (qty, px)),
    ('closed_against_lot', _sign_flipped),
    ('closed_against_lot', _uncapped),
    ('closed_against_lot', _nothing_left),
    ('closed_against_lot', lambda held_qty, held_px, qty, px: (min(qty, held_qty), None, held_qty - min(qty, held_qty))),
    ('closed_against_lot', lambda held_qty, held_px, qty, px: (min(qty, held_qty), 0.0, held_qty - min(qty, held_qty))),
    ('merged_exit', _mean_exit),
    ('merged_exit', _last_exit),
    ('merged_exit', lambda trade_qty, trade_exit_px, close_qty, px: (trade_qty + close_qty, None)),
    ('summed_pnl', lambda trade_pnl, pnl: pnl),
    ('summed_pnl', lambda trade_pnl, pnl: trade_pnl - pnl),
    ('summed_pnl', lambda trade_pnl, pnl: None),
])
def test_a_wrong_step_makes_the_ledger_refuse_to_answer(monkeypatch, step, wrong):
    """The steps' own contracts are bypassed here (the wrong step is a plain
    function). The books still have to balance, and they do not."""
    assert fp._books_balance(BOOK, pair_fills_long_only(BOOK)) is True
    monkeypatch.setattr(fp, step, wrong)
    with pytest.raises(deal.PostContractError, match='the ledger does not balance'):
        pair_fills_long_only(BOOK)


@pytest.mark.parametrize('reader, wrong', [
    ('fill_price_or_none', lambda price, price_evaluable=True: None),
    ('fill_price_or_none', lambda price, price_evaluable=True: float(price) * 2),
    ('fill_quantity_or_none', lambda quantity: float(quantity) * 2),
])
def test_the_books_take_the_row_readers_at_their_word(monkeypatch, reader, wrong):
    """The limit, written down. The books are drawn up with the same two
    readers the pairing uses, so a reader that doubles every price or
    quantity, or knows no price, is wrong on both sides and the books
    balance. What a reader may answer is its own contract's business: "the
    price reported is the price given", "a fill quantity is positive and
    finite"."""
    monkeypatch.setattr(fp, reader, wrong)
    assert fp._books_balance(BOOK, pair_fills_long_only(BOOK)) is True


def _half_closed(held_qty, held_px, qty, px):
    """A partial sell closes only half of what it sold; the PnL, the lot and a
    sell that covers the lot are consistent with that."""
    close_qty = held_qty if qty >= held_qty else qty / 2.0
    return close_qty, (px - held_px) * close_qty, held_qty - close_qty


def test_the_books_cannot_see_a_sell_that_closes_fewer_shares_than_it_sold(monkeypatch):
    """The limit, written down. To the books, shares sold and not closed are
    shares sold beyond the lot: capped, nobody's (the ledger does not count
    them). So a step that closes half of every partial sell loses no share
    and no dollar from the books, and the ledger answers - with half the
    realized PnL. The statement the step itself carries is the one that
    refuses it: the fill closes every share it sold, up to the lot."""
    rows = [_row('BUY', 10.0, 100.0, 'e'), _row('SELL', 4.0, 105.0, 'x', seconds=1)]
    closed, open_lots, _unmatched = pair_fills_long_only(rows)
    assert [(trade['quantity'], trade['pnl']) for trade in closed] == [(4.0, pytest.approx(20.0))]
    assert [lot['quantity'] for lot in open_lots] == [6.0]

    with monkeypatch.context() as patched:
        patched.setattr(fp, 'closed_against_lot', _half_closed)
        closed, open_lots, unmatched = pair_fills_long_only(rows)      # no PostContractError
        assert fp._books_balance(rows, (closed, open_lots, unmatched)) is True
    assert [(trade['quantity'], trade['pnl']) for trade in closed] == [(2.0, pytest.approx(10.0))]
    assert [lot['quantity'] for lot in open_lots] == [8.0]

    ensure, = [contract for contract in _attached('closed_against_lot')
               if isinstance(contract, introspection.Ensure)
               and contract.message.startswith('a close must stay within the lot')]
    ensure.validate(10.0, 100.0, 4.0, 105.0, result=closed_against_lot(10.0, 100.0, 4.0, 105.0))
    with pytest.raises(deal.PostContractError, match='a close must stay within the lot'):
        ensure.validate(10.0, 100.0, 4.0, 105.0, result=_half_closed(10.0, 100.0, 4.0, 105.0))
    # ... and where the half-closing step does what the real one does, it is not refused.
    ensure.validate(10.0, 100.0, 15.0, 105.0, result=_half_closed(10.0, 100.0, 15.0, 105.0))


@pytest.mark.parametrize('price, evaluable, refused', [
    (sys.float_info.max, True, 'below the unset sentinel'),
    (0.0, True, 'positive, finite'),
    (math.inf, True, 'positive, finite'),
    (True, True, 'never a price'),
    (10.0, False, 'never a price'),
    (10.0, 1, 'never a price'),
])
def test_a_reader_that_called_anything_a_price_is_refused_by_its_own_contract(price, evaluable, refused):
    def wrong(price, *, price_evaluable=True):
        return float(price)

    # The contracts as production holds them, handed the wrong reader's answer.
    ensures = [contract for contract in introspection.get_contracts(fill_price_or_none)
               if isinstance(contract, introspection.Ensure)]
    assert len(ensures) == 3
    with pytest.raises(deal.PostContractError, match=refused):
        for contract in ensures:
            contract.validate(price, price_evaluable=evaluable,
                              result=wrong(price, price_evaluable=evaluable))


@pytest.mark.parametrize('rows, error', [
    ([_row('BUY', 100.0, 10.0), _row('BUY', 10.0, 20.0)], 'adding to a lot'),
])
def test_a_wrong_step_is_refused_by_its_own_contract_first(monkeypatch, rows, error):
    def swapped(held_qty, held_px, qty, px):
        return _swapped_weights(held_qty, held_px, qty, px)

    contracted = deal.ensure(
        lambda _: fp._lot_keeps_its_cost(_.held_qty, _.held_px, _.qty, _.px, _.result),
        message='adding to a lot must add exactly the shares bought and their cost')(swapped)
    monkeypatch.setattr(fp, 'extended_lot', contracted)
    with pytest.raises(deal.PostContractError, match=error):
        pair_fills_long_only(rows)


# ---------------------------------------------------------------------------
# The statements are ATTACHED: a predicate nobody calls refuses nothing
# ---------------------------------------------------------------------------

# Every contract the module states, function by function. The tests above hand
# wrong answers to the predicates; with the decorators deleted from
# extended_lot, closed_against_lot, merged_exit or fill_quantity_or_none they
# all still passed, CrossHair had nothing left to refute, and mutmut does not
# mutate decorators.
_LOT = 'a lot holds shares and a fill moves a finite number of them'
STATED = {
    'fill_price_or_none': [
        ('Ensure', 'a fill price is positive, finite and below the unset sentinel, or it is unknown'),
        ('Ensure', 'a price marked unproven, or a boolean, is never a price'),
        ('Ensure', 'the price reported is the price given, never another number')],
    'fill_quantity_or_none': [
        ('Ensure', 'a boolean is never a quantity'),
        ('Ensure', 'a fill quantity is positive and finite, or the row is not a fill')],
    'extended_lot': [
        ('Ensure', 'a buy filled in two halves must leave the lot one fill leaves'),
        ('Ensure', 'adding to a lot must add exactly the shares bought and their cost'),
        ('Pre', _LOT), ('Raises', None)],
    'closed_against_lot': [
        ('Ensure', 'a close must stay within the lot and realise the proceeds less the cost removed'),
        ('Ensure', 'a sell filled in two halves must close and realise what one fill does'),
        ('Pre', _LOT), ('Raises', None)],
    'merged_exit': [
        ('Ensure', 'merging a partial fill must add exactly its shares and its notional'),
        ('Pre', 'an exit has closed shares and a partial fill closes a finite number of them'),
        ('Raises', None)],
    'summed_pnl': [
        ('Ensure', 'merging a partial fill must add exactly its PnL, or leave the PnL unknown'),
        ('Pre', 'the PnL of a partial fill is finite or it is unknown'),
        ('Pre', 'the PnL of an exit is a number or it is unknown'),
        ('Raises', None)],
    '_paired': [
        ('Ensure', 'the ledger does not balance: a share or a dollar appeared or disappeared '
                   'between the fills and the report')],
    # Undecorated on purpose: it takes any iterable and hands a tuple to _paired.
    'pair_fills_long_only': [],
    'fill_order_key': [],
}


def _attached(name):
    return list(introspection.get_contracts(getattr(fp, name)))


@pytest.mark.parametrize('name', sorted(STATED))
def test_each_function_carries_every_contract_the_module_states(name):
    carried = sorted((type(contract).__name__, contract.message) for contract in _attached(name))
    assert carried == sorted(STATED[name])


def test_the_steps_that_cannot_raise_say_so():
    # deal.safe: no exception is allowed out of the four float steps.
    for name in ('extended_lot', 'closed_against_lot', 'merged_exit', 'summed_pnl'):
        raises = [contract for contract in _attached(name) if isinstance(contract, introspection.Raises)]
        assert len(raises) == 1 and tuple(raises[0].exceptions) == (), name


def _doctored_book():
    closed, open_lots, unmatched = _paired_book()
    closed[0]['quantity'] = 79.0                                    # a share lost
    return closed, open_lots, unmatched


@pytest.mark.parametrize('name, arguments, wrong, statement', [
    ('fill_quantity_or_none', (0,), 0.0, 'a fill quantity is positive and finite'),
    ('fill_quantity_or_none', (math.inf,), math.inf, 'a fill quantity is positive and finite'),
    ('fill_quantity_or_none', (True,), 1.0, 'a boolean is never a quantity'),
    ('extended_lot', (100.0, 10.0, 10.0, 20.0), (110.0, 15.0), 'adding to a lot must add exactly'),
    ('extended_lot', (100.0, 10.0, 10.0, 20.0), (110.0, 15.0), 'a buy filled in two halves'),
    ('closed_against_lot', (10.0, 100.0, 4.0, 105.0), (4.0, -20.0, 6.0), 'a close must stay within the lot'),
    ('closed_against_lot', (10.0, 100.0, 15.0, 110.0), (15.0, 150.0, 0.0), 'a close must stay within the lot'),
    ('closed_against_lot', (10.0, 100.0, 4.0, 105.0), (2.0, 10.0, 8.0), 'a close must stay within the lot'),
    ('closed_against_lot', (10.0, 100.0, 4.0, 105.0), (4.0, 20.0, 10.0), 'a close must stay within the lot'),
    ('closed_against_lot', (10.0, 100.0, 4.0, 105.0), (4.0, 21.0, 6.0), 'a sell filled in two halves'),
    ('merged_exit', (30.0, 12.0, 50.0, 12.5), (80.0, 12.25), 'merging a partial fill must add exactly its shares'),
    ('summed_pnl', (20.0, -5.5), 25.5, 'merging a partial fill must add exactly its PnL'),
    ('summed_pnl', (20.0, None), 20.0, 'merging a partial fill must add exactly its PnL'),
    ('_paired', (tuple(BOOK),), _doctored_book, 'the ledger does not balance'),
])
def test_each_attached_statement_refuses_a_wrong_answer_and_accepts_the_right_one(
        name, arguments, wrong, statement):
    """The contract as the function carries it - not the predicate beside it -
    is handed a wrong answer. An attached statement that tested nothing, or
    read its arguments in another order, would accept it."""
    function = getattr(fp, name)
    ensure, = [contract for contract in _attached(name)
               if isinstance(contract, introspection.Ensure) and contract.message.startswith(statement)]
    ensure.validate(*arguments, result=function(*arguments))        # the right answer: no objection
    with pytest.raises(deal.PostContractError, match=statement):
        ensure.validate(*arguments, result=wrong() if callable(wrong) else wrong)


# ---------------------------------------------------------------------------
# On the arithmetic as it is, no contract fires - for any input
# ---------------------------------------------------------------------------

_ANY_NUMBER = st.one_of(
    st.floats(allow_nan=True, allow_infinity=True),
    st.floats(min_value=1e-9, max_value=1e15),
    st.integers(min_value=-5, max_value=10 ** 6),
    st.sampled_from([None, True, False, '', '5', 'x', 0, 1e-9, 1e15, 1e300, 1e308, 5e-324,
                     sys.float_info.max, 10 ** 400, 2e-9, 1.5e-9, 0.1, 0.2, 0.3]))
_ANY_ROW = st.tuples(st.sampled_from(['orb_a', 'vwap_b', '']), st.sampled_from([1, 2, None]),
                     st.sampled_from(['BUY', 'SELL', 'BUY', 'SELL', 'buy', 'sell', '', None, 'HOLD']),
                     _ANY_NUMBER, _ANY_NUMBER, st.just(T0), st.sampled_from([None, 'o1', 'o2', '']))


@settings(max_examples=1_500, deadline=None)
@given(rows=st.lists(_ANY_ROW, max_size=16))
def test_no_contract_fires_on_the_arithmetic_as_it_is_whatever_the_rows(rows):
    """A contract stricter than the code would turn a report that works today
    into an exception. Garbage, absurd sizes, dust: the ledger answers, and
    what it answers balances."""
    result = pair_fills_long_only(rows)
    assert fp._books_balance(rows, result) is True
    assert fp._books(rows, result) is not None


@_SETTINGS
@given(held_qty=st.one_of(st.floats(min_value=5e-324, allow_nan=False), st.just(math.inf)),
       qty=st.floats(min_value=5e-324, max_value=sys.float_info.max),
       held_px=st.one_of(st.none(), st.floats(allow_nan=True, allow_infinity=True)),
       px=st.one_of(st.none(), st.floats(min_value=5e-324, max_value=sys.float_info.max,
                                         exclude_max=True)))
def test_the_lot_steps_answer_every_lot_and_fill_the_pairing_can_hand_them(held_qty, qty, held_px, px):
    new_qty, basis = extended_lot(held_qty, held_px, qty, px)
    assert new_qty == held_qty + qty and (basis is None) == (held_px is None or px is None)
    close_qty, pnl, remaining = closed_against_lot(held_qty, held_px, qty, px)
    assert close_qty == min(qty, held_qty) and remaining == held_qty - close_qty
    assert pnl is None or math.isfinite(pnl)


@_SETTINGS
@given(trade_qty=st.one_of(st.floats(min_value=5e-324, allow_nan=False), st.just(math.inf)),
       close_qty=st.floats(min_value=5e-324, max_value=sys.float_info.max),
       trade_px=st.one_of(st.none(), st.floats(allow_nan=True, allow_infinity=True)),
       px=st.one_of(st.none(), st.floats(min_value=5e-324, max_value=sys.float_info.max,
                                         exclude_max=True)),
       trade_pnl=st.one_of(st.none(), st.floats(allow_nan=False, allow_infinity=True)),
       pnl=st.one_of(st.none(), st.floats(allow_nan=False, allow_infinity=False)))
def test_the_merge_steps_answer_every_exit_the_pairing_can_hand_them(trade_qty, close_qty, trade_px, px,
                                                                    trade_pnl, pnl):
    merged_qty, exit_price = merged_exit(trade_qty, trade_px, close_qty, px)
    assert merged_qty == trade_qty + close_qty
    assert (exit_price is None) == (trade_px is None or px is None)
    total = summed_pnl(trade_pnl, pnl)
    assert (total is None) == (trade_pnl is None or pnl is None)


# ---------------------------------------------------------------------------
# What the pairing does with the steps: the rules around the arithmetic
# ---------------------------------------------------------------------------

class TestThePairingAroundTheSteps:

    def test_a_buy_between_two_partials_of_one_order_ends_the_exit(self):
        closed, open_lots, unmatched = pair_fills_long_only([
            _row('BUY', 10, 100.0, 'e'), _row('SELL', 5, 110.0, 'x', seconds=1),
            _row('BUY', 5, 120.0, 'a', seconds=2), _row('SELL', 10, 110.0, 'x', seconds=3)])
        assert [(t['quantity'], t['fills'], t['entry_price']) for t in closed] == [
            (5.0, 1, 100.0), (10.0, 1, pytest.approx(110.0))]
        assert open_lots == [] and unmatched == 0

    def test_a_buy_in_one_book_does_not_end_an_exit_in_another(self):
        closed, _lots, _unmatched = pair_fills_long_only([
            _row('BUY', 10, 100.0, 'e'), _row('SELL', 5, 110.0, 'x', seconds=1),
            _row('BUY', 5, 120.0, 'a', strategy='vwap_b', seconds=2),
            _row('SELL', 5, 112.0, 'x', seconds=3)])
        assert [(t['strategy'], t['quantity'], t['fills']) for t in closed] == [('orb_a', 10.0, 2)]

    def test_the_merged_exit_carries_the_last_partial_s_instant_and_every_figure(self):
        closed, _lots, _unmatched = pair_fills_long_only([
            _row('BUY', 80, 10.0, 'e'), _row('SELL', 30, 12.0, 'x', seconds=5),
            _row('SELL', 50, 12.5, 'x', seconds=9)])
        assert closed == [{'strategy': 'orb_a', 'conid': 1, 'quantity': 80.0, 'entry_price': 10.0,
                           'exit_price': pytest.approx(12.3125), 'pnl': pytest.approx(185.0),
                           'closed_at': T0 + dt.timedelta(seconds=9), 'fills': 2}]

    def test_the_rest_of_an_order_that_flattened_the_lot_is_not_an_unmatched_sell(self):
        rows = [_row('BUY', 10, 100.0, 'e'), _row('SELL', 10, 110.0, 'x', seconds=1),
                _row('SELL', 5, 110.0, 'x', seconds=2), _row('SELL', 5, 110.0, 'x', seconds=3)]
        assert pair_fills_long_only(rows)[2] == 0
        assert pair_fills_long_only(rows + [_row('SELL', 5, 110.0, 'y', seconds=4)])[2] == 1
        assert pair_fills_long_only(rows + [_row('SELL', 5, 110.0, None, seconds=4)])[2] == 1
        # Without an order key nothing says the second sell continues the first.
        keyless = [row[:6] + (None,) for row in rows]
        assert pair_fills_long_only(keyless)[2] == 2

    def test_the_rest_of_an_order_that_flattened_the_lot_is_no_part_of_its_trade(self):
        """SELL 15 of one order against a lot of 10, filled 10 then 5. The 5
        closed nothing: the trade is what it is without them - its one fill,
        its instant, its exit price and PnL - whatever the rest traded at,
        whenever it arrived, in however many rows."""
        entry, exit_fill = _row('BUY', 10, 100.0, 'e'), _row('SELL', 10, 110.0, 'x', seconds=1)
        alone = pair_fills_long_only([entry, exit_fill])
        assert alone == ([{'strategy': 'orb_a', 'conid': 1, 'quantity': 10.0, 'entry_price': 100.0,
                           'exit_price': 110.0, 'pnl': pytest.approx(100.0),
                           'closed_at': T0 + dt.timedelta(seconds=1), 'fills': 1}], [], 0)
        for rest in ([_row('SELL', 5, 110.0, 'x', seconds=2)],
                     [_row('SELL', 5, 120.0, 'x', seconds=86_400)],                 # the next day, another price
                     [_row('SELL', 5, None, 'x', seconds=2)],                       # with no price evidence
                     [_row('SELL', 3, 111.0, 'x', seconds=2), _row('SELL', 2, 112.0, 'x', seconds=3)]):
            assert pair_fills_long_only([entry, exit_fill] + rest) == alone

    def test_the_rest_of_an_order_after_a_merged_exit_leaves_it_with_the_fills_that_closed_shares(self):
        rows = [_row('BUY', 10, 100.0, 'e'), _row('SELL', 4, 110.0, 'x', seconds=1),
                _row('SELL', 6, 112.0, 'x', seconds=2)]
        merged = pair_fills_long_only(rows)
        assert [(t['quantity'], t['fills'], t['closed_at'], t['exit_price']) for t in merged[0]] == [
            (10.0, 2, T0 + dt.timedelta(seconds=2), pytest.approx(111.2))]
        assert pair_fills_long_only(rows + [_row('SELL', 5, 115.0, 'x', seconds=3)]) == merged
        # A sell of the same order that is partly beyond the lot IS a fill of the trade,
        # for the shares it closed: 6 of its 9.
        capped = pair_fills_long_only(rows[:2] + [_row('SELL', 9, 112.0, 'x', seconds=2)])
        assert capped == merged

    def test_an_unmatched_sell_does_not_become_the_order_a_later_sell_continues(self):
        closed, _lots, unmatched = pair_fills_long_only([
            _row('SELL', 5, 110.0, 'x'), _row('SELL', 5, 110.0, 'x', seconds=1),
            _row('BUY', 10, 100.0, 'e', seconds=2), _row('SELL', 10, 111.0, 'x', seconds=3)])
        assert unmatched == 2
        assert [(t['quantity'], t['fills']) for t in closed] == [(10.0, 1)]

    def test_the_seventh_field_is_the_order_key_and_six_fields_have_none(self):
        seven = [_row('BUY', 10, 100.0, 'e'), _row('SELL', 4, 110.0, 'x', seconds=1),
                 _row('SELL', 6, 111.0, 'x', seconds=2)]
        assert [t['fills'] for t in pair_fills_long_only(seven)[0]] == [2]
        assert [t['fills'] for t in pair_fills_long_only([row[:6] for row in seven])[0]] == [1, 1]
        eight = [row + ('ignored',) for row in seven]
        assert [t['fills'] for t in pair_fills_long_only(eight)[0]] == [2]

    def test_a_book_is_one_strategy_in_one_instrument(self):
        closed, open_lots, unmatched = pair_fills_long_only([
            _row('BUY', 10, 100.0), _row('BUY', 10, 200.0, strategy='vwap_b'),
            _row('BUY', 10, 300.0, conid=2), _row('SELL', 10, 101.0, seconds=1)])
        assert [(t['strategy'], t['conid'], t['pnl']) for t in closed] == [('orb_a', 1, pytest.approx(10.0))]
        assert {(lot['strategy'], lot['conid'], lot['entry_price']) for lot in open_lots} == {
            ('vwap_b', 1, 200.0), ('orb_a', 2, 300.0)}
        assert unmatched == 0

    def test_a_new_lot_after_a_flat_one_starts_at_its_own_price(self):
        closed, open_lots, _unmatched = pair_fills_long_only([
            _row('BUY', 10, None), _row('SELL', 10, 110.0, seconds=1),
            _row('BUY', 5, 100.0, seconds=2), _row('BUY', 5, 110.0, seconds=3)])
        assert closed[0]['pnl'] is None
        assert open_lots == [{'strategy': 'orb_a', 'conid': 1, 'quantity': 10.0, 'entry_price': 105.0}]

    def test_a_lot_with_exactly_a_billionth_of_a_share_left_is_flat(self):
        def left(bought, sold):
            return [lot['quantity'] for lot in pair_fills_long_only(
                [_row('BUY', bought, 10.0), _row('SELL', sold, 11.0, seconds=1)])[1]]

        assert FLAT_SHARES == 1e-9 and 2e-9 - 1e-9 == FLAT_SHARES
        assert left(2e-9, 1e-9) == []                              # exactly FLAT_SHARES left
        assert left(3e-9, 1e-9) == [1.9999999999999997e-09]        # more: still a lot
        assert left(1.5, 1.0) == [0.5]
        assert left(1.0 + 2 ** -29, 1.0) == [2 ** -29]             # 1.86e-9
        assert left(1.0 + 2 ** -30, 1.0) == []                     # 9.3e-10

    def test_a_lot_smaller_than_a_billionth_of_a_share_can_still_be_bought_and_sold(self):
        # The flat rule is about what a SELL leaves, not about how small a lot may be.
        closed, open_lots, unmatched = pair_fills_long_only([
            _row('BUY', 1e-12, 10.0), _row('BUY', 1e-12, 30.0, seconds=1),
            _row('SELL', 2e-12, 25.0, seconds=2)])
        assert [(t['quantity'], t['entry_price']) for t in closed] == [(2e-12, pytest.approx(20.0))]
        assert open_lots == [] and unmatched == 0
        _closed, open_lots, _unmatched = pair_fills_long_only([_row('BUY', 1e-12, 10.0)])
        assert open_lots == [{'strategy': 'orb_a', 'conid': 1, 'quantity': 1e-12, 'entry_price': 10.0}]

    def test_nothing_in_nothing_out(self):
        assert pair_fills_long_only([]) == ([], [], 0)
        assert pair_fills_long_only(iter(())) == ([], [], 0)


# ---------------------------------------------------------------------------
# The defects the CrossHair gate was measured on, held when the contract runs
# ---------------------------------------------------------------------------
#
# scripts/crosshair_check.py says what an OK from that gate means for this
# module. It says so from measurements: one defect at a time seeded into a
# copy of the module, the gate's command run on the function at the gate's
# budget. These are the defects. What CrossHair says about a single one of
# them is not a fixed fact: the budget is wall-clock, and three measurements
# under three machine loads disagree - in both directions, and each of them
# repeatably - on the ARITHMETIC of extended_lot and merged_exit and on the
# AMOUNT of realized PnL in closed_against_lot. They agree, run after run, on
# the shares, the unknown prices, the sign and the row readers.
#
# What does not depend on the machine is held here, for every one of them:
# on an ordinary call the defect's answer is refused by the contract the
# function carries. That is the half of "an OK is weak evidence for the
# amount; the amount is carried by the contract when it runs" that a test can
# hold.

def _basis(held_qty, held_px, qty, px):
    return held_qty / (held_qty + qty) * held_px + qty / (held_qty + qty) * px


def _vwap_exit(trade_qty, trade_px, close_qty, px):
    return (trade_px * trade_qty + px * close_qty) / (trade_qty + close_qty)


def _pnl(held_qty, held_px, qty, px):
    return (px - held_px) * min(qty, held_qty)


def _left(held_qty, qty):
    return held_qty - min(qty, held_qty)


ADD = (120.0, 37.25, 45.0, 41.5)                    # 120 held at a basis of 37.25; 45 bought at 41.50
ADD_UNPRICED = (120.0, 37.25, 45.0, None)
SOLD = (60.0, 37.25, 25.0, 39.75)                   # 60 held at 37.25; 25 sold at 39.75
OVERSOLD = (60.0, 37.25, 80.0, 39.75)               # 80 sold against the 60 held
SOLD_UNPRICED = (60.0, None, 25.0, 39.75)
PARTIAL = (30.0, 12.0, 50.0, 12.5)                  # an exit of 30 at 12.00; 50 more of its order at 12.50
PARTIAL_UNPRICED = (30.0, 12.0, 50.0, None)

_COST = 'adding to a lot must add exactly the shares bought and their cost'
_CLOSE = 'a close must stay within the lot and realise the proceeds less the cost removed'
_NOTIONAL = 'merging a partial fill must add exactly its shares and its notional'
_SUMMED = 'merging a partial fill must add exactly its PnL, or leave the PnL unknown'
_QUANTITY = 'a fill quantity is positive and finite, or the row is not a fill'

# (function, what is wrong, what CrossHair has to see it through, the wrong
# function, an ordinary call, the statement of the function that refuses it)
SEEDED_DEFECTS = [
    # extended_lot - its shares, its unknown prices, its cost
    ('extended_lot', 'the shares bought are missing from the lot', 'shares',
     lambda h, hp, q, p: (h, _basis(h, hp, q, p)), ADD, _COST),
    ('extended_lot', 'an unknown fill price leaves the old basis standing', 'unknown price',
     lambda h, hp, q, p: (h + q, hp), ADD_UNPRICED, _COST),
    ('extended_lot', 'the basis is a plain mean', 'arithmetic',
     lambda h, hp, q, p: (h + q, (hp + p) / 2), ADD, _COST),
    ('extended_lot', 'the weights are swapped', 'arithmetic',
     lambda h, hp, q, p: (h + q, q / (h + q) * hp + h / (h + q) * p), ADD, _COST),
    ('extended_lot', 'the basis does not move', 'arithmetic',
     lambda h, hp, q, p: (h + q, hp), ADD, _COST),
    ('extended_lot', 'the basis is the price of the new fill', 'arithmetic',
     lambda h, hp, q, p: (h + q, p), ADD, _COST),
    ('extended_lot', 'the basis is one part in a million too high', 'arithmetic',
     lambda h, hp, q, p: (h + q, _basis(h, hp, q, p) * (1 + 1e-6)), ADD, _COST),
    ('extended_lot', 'the basis is the higher of the two prices', 'arithmetic',
     lambda h, hp, q, p: (h + q, max(hp, p)), ADD, _COST),
    # merged_exit - its shares, its unknown prices, its notional
    ('merged_exit', 'the shares of the partial are missing', 'shares',
     lambda tq, tp, cq, p: (tq, _vwap_exit(tq, tp, cq, p)), PARTIAL, _NOTIONAL),
    ('merged_exit', 'an unpriced partial leaves the exit price standing', 'unknown price',
     lambda tq, tp, cq, p: (tq + cq, tp), PARTIAL_UNPRICED, _NOTIONAL),
    ('merged_exit', 'the exit is priced at its latest partial', 'arithmetic',
     lambda tq, tp, cq, p: (tq + cq, p), PARTIAL, _NOTIONAL),
    ('merged_exit', 'the exit is priced at its first partial', 'arithmetic',
     lambda tq, tp, cq, p: (tq + cq, tp), PARTIAL, _NOTIONAL),
    ('merged_exit', 'the exit price is a plain mean', 'arithmetic',
     lambda tq, tp, cq, p: (tq + cq, (tp + p) / 2), PARTIAL, _NOTIONAL),
    ('merged_exit', 'the exit price is one part in a million too high', 'arithmetic',
     lambda tq, tp, cq, p: (tq + cq, _vwap_exit(tq, tp, cq, p) * (1 + 1e-6)), PARTIAL, _NOTIONAL),
    ('merged_exit', 'the exit is priced at its larger partial', 'arithmetic',
     lambda tq, tp, cq, p: (tq + cq, tp if tq >= cq else p), PARTIAL, _NOTIONAL),
    # closed_against_lot - its shares, its unknown prices, the sign and the amount of its PnL
    ('closed_against_lot', 'no cap: the whole fill is closed', 'shares',
     lambda h, hp, q, p: (q, (p - hp) * q, h - q), OVERSOLD, _CLOSE),
    ('closed_against_lot', 'half of a partial sell is closed', 'shares', _half_closed, SOLD, _CLOSE),
    ('closed_against_lot', 'the lot is left as it was', 'shares',
     lambda h, hp, q, p: (min(q, h), _pnl(h, hp, q, p), h), SOLD, _CLOSE),
    ('closed_against_lot', 'the lot is left as it was by a partial close', 'shares',
     lambda h, hp, q, p: (min(q, h), _pnl(h, hp, q, p), h if q < h else 0.0), SOLD, _CLOSE),
    ('closed_against_lot', 'the sign of the PnL is flipped', 'sign', _sign_flipped, SOLD, _CLOSE),
    ('closed_against_lot', 'an unknown price is given a PnL of zero', 'unknown price',
     lambda h, hp, q, p: (min(q, h), 0.0, _left(h, q)), SOLD_UNPRICED, _CLOSE),
    ('closed_against_lot', 'one and a half times the PnL', 'amount',
     lambda h, hp, q, p: (min(q, h), _pnl(h, hp, q, p) * 1.5, _left(h, q)), SOLD, _CLOSE),
    ('closed_against_lot', 'half the PnL', 'amount',
     lambda h, hp, q, p: (min(q, h), _pnl(h, hp, q, p) * 0.5, _left(h, q)), SOLD, _CLOSE),
    ('closed_against_lot', 'the PnL of the whole oversized fill', 'amount',
     lambda h, hp, q, p: (min(q, h), (p - hp) * q, _left(h, q)), OVERSOLD, _CLOSE),
    ('closed_against_lot', 'no PnL: always zero', 'amount',
     lambda h, hp, q, p: (min(q, h), 0.0, _left(h, q)), SOLD, _CLOSE),
    ('closed_against_lot', 'the PnL is one part in a million too high', 'amount',
     lambda h, hp, q, p: (min(q, h), _pnl(h, hp, q, p) * (1 + 1e-6), _left(h, q)), SOLD, _CLOSE),
    ('closed_against_lot', 'a cent a share is skimmed off the PnL', 'amount',
     lambda h, hp, q, p: (min(q, h), (p - hp - 0.01) * min(q, h), _left(h, q)), SOLD, _CLOSE),
    # the two row readers and summed_pnl
    ('fill_quantity_or_none', 'zero is read as a quantity', 'reader', lambda quantity: 0.0, (0,), _QUANTITY),
    ('fill_quantity_or_none', 'a boolean is read as a quantity', 'reader', lambda quantity: 1.0, (True,),
     'a boolean is never a quantity'),
    ('fill_quantity_or_none', 'infinity is read as a quantity', 'reader', lambda quantity: math.inf,
     (math.inf,), _QUANTITY),
    ('fill_price_or_none', 'the unset sentinel is read as a price', 'reader',
     lambda price, price_evaluable=True: float(price), (sys.float_info.max,),
     'a fill price is positive, finite and below the unset sentinel, or it is unknown'),
    ('fill_price_or_none', 'a price marked unproven is read as a price', 'reader',
     lambda price, price_evaluable=True: float(price), ((41.5,), {'price_evaluable': False}),
     'a price marked unproven, or a boolean, is never a price'),
    ('fill_price_or_none', 'zero is read as a price', 'reader',
     lambda price, price_evaluable=True: float(price), (0.0,),
     'a fill price is positive, finite and below the unset sentinel, or it is unknown'),
    ('fill_price_or_none', 'twice the price given is read', 'reader',
     lambda price, price_evaluable=True: float(price) * 2, (41.5,),
     'the price reported is the price given, never another number'),
    ('summed_pnl', 'the PnL of a merged partial is ignored', 'reader',
     lambda trade_pnl, pnl: trade_pnl, (18.75, -6.5), _SUMMED),
    ('summed_pnl', 'the PnL of a merged partial is subtracted', 'reader',
     lambda trade_pnl, pnl: trade_pnl - pnl, (18.75, -6.5), _SUMMED),
    ('summed_pnl', 'an unknown PnL is passed over', 'reader',
     lambda trade_pnl, pnl: trade_pnl, (18.75, None), _SUMMED),
]
_DEFECT_IDS = [f'{name}: {defect}' for name, defect, *_rest in SEEDED_DEFECTS]


def _an_ordinary_call(call):
    """(positional arguments, keyword arguments)."""
    return (call[0], call[1]) if len(call) == 2 and isinstance(call[1], dict) else (call, {})


def test_the_defects_are_the_thirty_seven_the_registry_counts_function_by_function():
    per_function = {}
    for name, _defect, _seen_through, *_rest in SEEDED_DEFECTS:
        per_function[name] = per_function.get(name, 0) + 1
    assert per_function == {'extended_lot': 8, 'merged_exit': 7, 'closed_against_lot': 12,
                            'fill_quantity_or_none': 3, 'fill_price_or_none': 4, 'summed_pnl': 3}
    assert len(SEEDED_DEFECTS) == 37 == len(set(_DEFECT_IDS))
    # Every defect of the three steps that needs both prices is judged with the fill priced above
    # the lot and below it: all but the three about an unknown price.
    both_ways = [defect for _name, defect, _seen, _wrong, call, _statement in SEEDED_DEFECTS
                 if any(one is call for one, _other in _THE_OTHER_WAY)]
    assert len(both_ways) == 24


# The same calls with the fill on the other side of the lot's price: bought
# below the basis, sold at a loss, a later partial below the earlier one. A
# statement that held the amount of a gain and not of a loss would pass the
# calls above.
_THE_OTHER_WAY = [
    (ADD, (120.0, 37.25, 45.0, 33.5)),
    (SOLD, (60.0, 37.25, 25.0, 35.5)),
    (OVERSOLD, (60.0, 37.25, 80.0, 35.5)),
    (PARTIAL, (30.0, 12.5, 50.0, 12.0)),
]


@pytest.mark.parametrize('name, defect, seen_through, wrong, call, statement', SEEDED_DEFECTS, ids=_DEFECT_IDS)
def test_every_defect_the_crosshair_gate_was_measured_on_is_refused_when_the_contract_runs(
        name, defect, seen_through, wrong, call, statement):
    """The contract as the function carries it. On the call the function
    itself answers without objection from any of its statements; the
    defect's answer to the same call is refused by the statement named -
    and again with the fill priced on the other side of the lot."""
    ensures = [contract for contract in _attached(name) if isinstance(contract, introspection.Ensure)]
    refuses, = [ensure for ensure in ensures if ensure.message == statement]
    for each in [call] + [other for one, other in _THE_OTHER_WAY if one is call]:
        arguments, keywords = _an_ordinary_call(each)
        right = getattr(fp, name)(*arguments, **keywords)
        answer = wrong(*arguments, **keywords)
        assert answer != right, f'the defect answers as the function does on {each}'
        for ensure in ensures:
            ensure.validate(*arguments, **keywords, result=right)
        with pytest.raises(deal.PostContractError, match=re.escape(statement)):
            refuses.validate(*arguments, **keywords, result=answer)


_ARITHMETIC_AND_AMOUNT = [(name, defect, wrong) for name, defect, seen_through, wrong, _call, _statement
                          in SEEDED_DEFECTS if seen_through in ('arithmetic', 'amount')]


def test_seventeen_of_the_defects_are_in_the_arithmetic_and_in_the_amount():
    """Six in the basis of a lot, five in the price of a merged exit, six in
    the amount of realized PnL: the three places where a verdict of CrossHair
    changed from one measurement to the next, so that an OK from the gate is
    weak evidence for them."""
    counted = {}
    for name, _defect, _wrong in _ARITHMETIC_AND_AMOUNT:
        counted[name] = counted.get(name, 0) + 1
    assert counted == {'extended_lot': 6, 'merged_exit': 5, 'closed_against_lot': 6}


@pytest.mark.parametrize('name, defect, wrong', _ARITHMETIC_AND_AMOUNT,
                         ids=[f'{name}: {defect}' for name, defect, _wrong in _ARITHMETIC_AND_AMOUNT])
def test_with_a_wrong_basis_exit_price_or_amount_the_ledger_refuses_to_answer(monkeypatch, name, defect, wrong):
    """The second thing that holds them when CrossHair does not. The wrong
    step is put in as a plain function, so its own contract is not there to
    refuse it: the books of the ledger are, on every call."""
    assert fp._books_balance(BOOK, pair_fills_long_only(BOOK)) is True
    monkeypatch.setattr(fp, name, wrong)
    with pytest.raises(deal.PostContractError, match='the ledger does not balance'):
        pair_fills_long_only(BOOK)


def test_the_defects_are_twenty_that_every_run_found_and_seventeen_that_some_did_not():
    """By what CrossHair has to see each one through. The comment of
    scripts/crosshair_check.py draws its conclusions from these two numbers;
    it is held to them, and to this table, in
    tests/test_fill_pairing_crosshair_registry.py - a file of its own,
    because this one is in the mutation oracle and a mutation run copies
    tests/ and trader/ but not scripts/."""
    kinds = [seen_through for _name, _defect, seen_through, *_rest in SEEDED_DEFECTS]
    assert {kind: kinds.count(kind) for kind in set(kinds)} == {
        'reader': 10, 'shares': 6, 'unknown price': 3, 'sign': 1, 'arithmetic': 11, 'amount': 6}
    found_every_time = sum(1 for kind in kinds if kind in ('reader', 'shares', 'unknown price', 'sign'))
    assert (found_every_time, len(_ARITHMETIC_AND_AMOUNT)) == (20, 17)


def test_two_counterexamples_crosshair_itself_produced_are_refused_when_the_contract_runs():
    """Pinned. Both are answers CrossHair printed when it found a seeded
    defect through the statement about MONEY - in runs of the same command on
    which other runs reported the function clean.

    The first is the one the text of the registry said had never been
    produced: half the realized PnL, refused through "the PnL is the proceeds
    less the cost removed". Its shares are right and so is its sign (a sale
    below the basis that loses), so nothing else in the statement could have
    refused it. The second is a basis that is the higher of the two prices."""
    held_qty, held_px, qty, px = 999750062482381.0, 4001.5, 999750062482380.0, 0.75
    halved = (qty, (px - held_px) * qty * 0.5, 1.0)
    assert closed_against_lot(held_qty, held_px, qty, px) == (qty, (px - held_px) * qty, 1.0)
    assert fp._of_book_size(held_qty, held_px, qty, px)                    # numbers a ledger may hold
    assert halved[0] == min(qty, held_qty) and halved[2] == held_qty - halved[0] and halved[1] < 0
    assert fp._close_stays_within_the_lot(held_qty, held_px, qty, px, (qty, (px - held_px) * qty, 1.0)) is True
    assert fp._close_stays_within_the_lot(held_qty, held_px, qty, px, halved) is False
    refuses, = [contract for contract in _attached('closed_against_lot')
                if isinstance(contract, introspection.Ensure) and contract.message == _CLOSE]
    with pytest.raises(deal.PostContractError, match=re.escape(_CLOSE)):
        refuses.validate(held_qty, held_px, qty, px, result=halved)

    held_qty, held_px, qty, px = 1.0, 3.0, 500000000000001.0, 1.0
    assert fp._of_book_size(held_qty, held_px, qty, px)
    assert extended_lot(held_qty, held_px, qty, px) == (500000000000002.0, pytest.approx(1.0, rel=1e-12))
    refuses, = [contract for contract in _attached('extended_lot')
                if isinstance(contract, introspection.Ensure) and contract.message == _COST]
    with pytest.raises(deal.PostContractError, match=re.escape(_COST)):
        refuses.validate(held_qty, held_px, qty, px, result=(500000000000002.0, 3.0))


def test_a_third_counterexample_crosshair_produced_is_refused_through_the_amount_alone():
    """Pinned beside the two above: one and a half times the realized PnL.

    The registry listed this defect among those of the AMOUNT that no run
    had found: the first follow-up's three runs had reported the function
    clean with it. The next measurement (the follow-up's verifier) found it
    in four runs of four, each with this call, and the one after that in
    some of its runs and not in others. Its shares are right and so is its
    sign - a sale below the basis that loses - so nothing but "the PnL is
    the proceeds less the cost removed" could have refused it.

    The call is on the edge of what that statement refuses. The PnL is two
    parts in a trillion of the turnover and the amount is held to one part
    (test_the_money_statement_holds_to_one_part_in_a_trillion_of_the_turnover):
    half the PnL again is just outside it, and with the sale one unit of
    price nearer the basis the same defect is inside."""
    held_qty, held_px, qty, px = 1000000000000000.0, 1000000000000000.0, 1000000000000000.0, 999999999996000.0
    right = (1000000000000000.0, -4e+18, 0.0)
    printed = (1000000000000000.0, -6e+18, 0.0)                    # what CrossHair said the defect returns
    assert closed_against_lot(held_qty, held_px, qty, px) == right
    assert fp._of_book_size(held_qty, held_px, qty, px)             # numbers a ledger may hold
    assert printed == (right[0], right[1] * 1.5, right[2])          # the defect, and nothing else
    assert printed[0] == min(qty, held_qty) and printed[2] == held_qty - printed[0]
    assert px < held_px and printed[1] < 0
    assert fp._close_stays_within_the_lot(held_qty, held_px, qty, px, right) is True
    assert fp._close_stays_within_the_lot(held_qty, held_px, qty, px, printed) is False
    refuses, = [contract for contract in _attached('closed_against_lot')
                if isinstance(contract, introspection.Ensure) and contract.message == _CLOSE]
    refuses.validate(held_qty, held_px, qty, px, result=right)
    with pytest.raises(deal.PostContractError, match=re.escape(_CLOSE)):
        refuses.validate(held_qty, held_px, qty, px, result=printed)

    turnover = qty * (held_px + px)
    assert abs(right[1]) / turnover == pytest.approx(2 * REL, rel=1e-9)
    nearer = 999999999996001.0                                      # sold one unit of price nearer the basis
    assert closed_against_lot(held_qty, held_px, qty, nearer) == (qty, -3.999e+18, 0.0)
    assert fp._close_stays_within_the_lot(held_qty, held_px, qty, nearer, (qty, -3.999e+18 * 1.5, 0.0)) is True


# The counterexamples CrossHair itself printed, as the registry quotes them:
# the three pinned above, and a second call for the last of their defects
# from the measurement after. The function, the seeded defect by the words
# SEEDED_DEFECTS gives it, the call CrossHair printed, and the answer it said
# the defect returns (None where only the call is on record).
PINNED_COUNTEREXAMPLES = [
    ('closed_against_lot', 'half the PnL',
     (999750062482381.0, 4001.5, 999750062482380.0, 0.75), None),
    ('extended_lot', 'the basis is the higher of the two prices',
     (1.0, 3.0, 500000000000001.0, 1.0), (500000000000002.0, 3.0)),
    ('closed_against_lot', 'one and a half times the PnL',
     (1000000000000000.0, 1000000000000000.0, 1000000000000000.0, 999999999996000.0),
     (1000000000000000.0, -6e+18, 0.0)),
    # the same defect in the measurement after that one: another call, the same sale
    ('closed_against_lot', 'one and a half times the PnL',
     (1000000000000000.0, 999999999999999.5, 1000000000000000.0, 999999999995999.5),
     (1000000000000000.0, -6e+18, 0.0)),
]


@pytest.mark.parametrize('name, defect, call, printed', PINNED_COUNTEREXAMPLES,
                         ids=[f'{name}{call}: {defect}' for name, defect, call, _printed in PINNED_COUNTEREXAMPLES])
def test_each_pinned_counterexample_is_the_answer_of_its_seeded_defect_and_is_refused(
        name, defect, call, printed):
    """A counterexample is one FOR a defect. Each call is put to the wrong
    function the table holds under that name: its answer is the one CrossHair
    printed, differs from the function's own, and is refused by the statement
    the table names - on numbers a ledger may hold, which the function itself
    answers without objection from any of its statements. A call copied with
    one figure wrong, or filed under another defect, fails here - where the
    printed answer is on record. Where only the call is, what is held is that
    the defect it is filed under is refused on it."""
    (wrong, statement), = [(wrong, statement) for function, what, _seen, wrong, _call, statement
                           in SEEDED_DEFECTS if (function, what) == (name, defect)]
    assert (name, defect) in [(function, what) for function, what, _wrong in _ARITHMETIC_AND_AMOUNT]
    assert fp._of_book_size(*call)
    right = getattr(fp, name)(*call)
    answer = wrong(*call)
    assert answer != right
    if printed is not None:
        assert answer == printed
    ensures = [contract for contract in _attached(name) if isinstance(contract, introspection.Ensure)]
    for ensure in ensures:
        ensure.validate(*call, result=right)
    refuses, = [ensure for ensure in ensures if ensure.message == statement]
    with pytest.raises(deal.PostContractError, match=re.escape(statement)):
        refuses.validate(*call, result=answer)
