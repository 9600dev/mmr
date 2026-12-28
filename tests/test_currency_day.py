"""What the daily-loss check judges when a currency was traded (trader/trading/currency_day.py).

The first tests are the figures of the paper account on 2026-12-27, in the order in which they were told."""
import math
import os
import random

import deal
import pytest
from hypothesis import given, settings, strategies as st

from trader.trading import currency_day as cd
from trader.trading.currency_day import (
    A_DAY_S, AWAIT_S, HOLDS_S, NONE, STANDS_S, Day, Entry, Heard, Since, Trade, after_break, checked_after_figures, checked_after_trade, checked_judged)

RATE = 1.4350865                                         # CAD for a USD
SOLD, BOUGHT_EUR = 700 * 0.6492 * RATE, -300 * 1.06845 * RATE
WORTH = 90_000.0
EXAMPLES = int(os.environ.get("CURRENCY_DAY_EXAMPLES", "60"))


def told(day, *rows, at=100.0):
    """``rows``: daily, realized, unrealized, worth."""
    for step, row in enumerate(rows):
        day = checked_after_figures(day, *row, at + step)
    return day


def lasting(day, row, at):
    """Told at ``at``, and again when it has lasted long enough to be believed: at ``at + HOLDS_S``."""
    return checked_after_figures(checked_after_figures(day, *row, at), *row, at + HOLDS_S)


def says(day, worth=None):
    return checked_judged(day, day.figure, day.worth if worth is None else worth)


def traded(amount, figure, *, start=0.0, worth=WORTH):
    """One currency trade that IBKR put into its figure."""
    day = checked_after_trade(told(NONE, (start, 0.0, start, WORTH)), amount, 101.0)
    return told(day, (figure, 0.0, start, worth), at=102.0)


# ── as it was measured ──

def test_the_measured_evening():
    """Every trade of it, with the figures as IBKR told them. The account lost 21.2 on its currency trades, spread and fees."""
    day = told(NONE, (-132.56, -82.86, -160.43, 90_000.00), (-131.47, -82.86, -159.34, 90_000.00))
    day = told(checked_after_trade(day, SOLD, 102.0), (517.92, -82.82, -159.34, 89_996.54), at=103.0)
    assert [round(entry.amount, 2) for entry in day.standing] == [649.35] and says(day) == pytest.approx(-136.02, abs=0.01)   # by the worth
    day = told(checked_after_trade(day, -700 * 0.64955 * RATE, 175.0), (514.85, -82.83, -159.37, 89_992.70), at=176.0)
    day = told(checked_after_trade(day, BOUGHT_EUR, 240.0), (49.74, -82.83, -158.55, 89_987.64), at=242.0)
    assert says(day) == pytest.approx(-144.92, abs=0.01)
    day = told(day, (-127.67, -82.84, -155.55, 89_983.70), at=560.0)                     # IBKR took all of it out
    assert day.standing == () and says(day) == pytest.approx(-148.86, abs=0.01)          # ... the costs too, and they were paid
    assert day.base == pytest.approx(110.72, abs=0.02)


def test_the_end_of_entries_that_were_revalued():
    """2026-12-28: IBKR keeps an entry at the rate of the day, and the offset moved by -2.70 while a purchase stood. When both entries
    went, the offset was where it had been before them. The rule had moved that place along, knew neither for gone, and would have
    judged the day at -38,466: every opening refused, over a loss that nobody had."""
    day = told(NONE, (-115.30, -84.76, -141.31, 90_000.00))                              # its offset: 110.77
    day = told(checked_after_trade(day, -23_299.0, 101.0), (-23_427.49, -84.76, -139.64, 90_003.33), at=102.0)
    day = told(day, (-23_425.99, -84.76, -135.44, 89_999.90), at=300.0)                  # -2.70, by the rate alone
    assert [round(entry.amount, 2) for entry in day.standing] == [-23_316.56] and day.base == pytest.approx(110.77)
    day = told(checked_after_trade(day, 38_340.0, 334.0), (14_937.89, -84.76, -131.85, 90_002.69), at=335.0)
    for seconds, offset in enumerate((15_154.10, 15_154.26, 15_152.33, 15_155.13, 15_157.01)):
        day = told(day, (offset - 84.76 - 135.0, -84.76, -135.0, 89_999.0), at=500.0 + 180 * seconds)
        assert day.base == pytest.approx(110.77) and says(day) == pytest.approx(-116.30, abs=0.01)
        over = told(day, (110.76 - 84.76 - 135.0, -84.76, -135.0, 89_999.0), at=600.0 + 180 * seconds)
        assert over.standing == () and says(over) == pytest.approx(-116.30, abs=0.01)
    one = lasting(day, (110.77 + 38_360.0 - 84.76 - 135.0, -84.76, -135.0, 89_999.0), at=1_300.0)
    assert [round(entry.amount, 2) for entry in one.standing] == [38_360.0]              # the purchase alone: what is left is the sale's


def test_a_sale_hides_no_loss():
    day = traded(20_000 * 0.65 * RATE, 18_650.0)
    assert says(day) == 0.0
    lost = told(day, (17_150.0, 0.0, -1_500.0, WORTH - 1_500.0), at=103.0)
    assert says(lost) == -1_500.0


def test_a_large_purchase_does_not_refuse_every_opening():
    amount = -49_000 * 0.64935 * RATE
    day = traded(amount, amount - 2.87, worth=WORTH - 3.0)
    assert says(day) == pytest.approx(-3.0, abs=0.01)


def test_what_a_currency_trade_loses_counts():
    """IBKR's figure never has it: 5,000 lost on a pair were no loss of the day."""
    day = traded(-60_000.0, -60_003.0)
    day = told(day, (0.0, 0.0, 0.0, WORTH - 3.0), at=600.0)
    assert day.standing == () and says(day, WORTH - 5_000.0) == -5_000.0                 # asked now, with no new message of IBKR's


def test_without_a_currency_trade_the_figure_is_ibkrs_to_the_last_digit():
    day = told(NONE, (0.1, 0.0, 0.1, WORTH), (-46_000.7, 3.0, 9.0, 20.0), (12.3, 0.0, -4.0, None), (-999.999999, math.nan, None, WORTH))
    assert day.standing == () and day.since is None and says(day) == -999.999999


@pytest.mark.parametrize('amount', [SOLD, BOUGHT_EUR])
def test_it_is_over_when_ibkr_takes_it_out(amount):
    day = traded(amount, amount - 2.87)
    assert len(day.standing) == 1
    over = told(day, (amount - 7.87, 0.0, -5.0, WORTH - 7.87), (-5.0, 0.0, -5.0, WORTH - 7.87), at=1000.0)
    assert over.standing == () and says(over) == pytest.approx(-7.87)


# ── what it is not ──

@pytest.mark.parametrize('daily, realized, unrealized', [(-5_000.0, 0.0, -5_000.0), (-5_000.0, -5_000.0, 0.0)])
def test_a_loss_of_exactly_that_amount_is_a_loss(daily, realized, unrealized):
    """It moves both sides."""
    day = checked_after_trade(told(NONE, (0.0, 0.0, 0.0, WORTH)), -5_000.0, 101.0)
    day = told(day, (daily, realized, unrealized, WORTH - 5_000.0), at=102.0)
    assert day.standing == () and says(day) == -5_000.0


def test_nor_is_one_hidden_that_ibkr_would_book_in_the_offset():
    day = traded(-5_000.0, -5_000.0, worth=WORTH - 5_000.0)
    assert says(day) == -5_000.0


@pytest.mark.parametrize('before, now', [(None, WORTH), (WORTH, None), (math.nan, WORTH), (None, None)])
def test_a_purchase_is_taken_out_only_where_the_worth_is_known(before, now):
    day = cd.after_figures(NONE, 0.0, 0.0, 0.0, before, 100.0)
    day = cd.after_figures(cd.after_trade(day, -650.0, 101.0), -652.0, 0.0, 0.0, now, 102.0)
    assert checked_judged(day, -652.0, now) == -652.0
    sale = cd.after_figures(NONE, 0.0, 0.0, 0.0, before, 100.0)
    sale = cd.after_figures(cd.after_trade(sale, 650.0, 101.0), 648.0, 0.0, 0.0, now, 102.0)
    assert checked_judged(sale, 648.0, now) == 0.0                                      # refusing more asks for no proof


def test_a_move_that_comes_too_late_is_nobodys():
    day = checked_after_trade(told(NONE, (0.0, 0.0, 0.0, WORTH)), -650.0, 100.0)
    for seconds in (AWAIT_S, 30.0, 300.0):
        late = told(day, (-652.0, 0.0, 0.0, WORTH), at=100.0 + seconds)
        assert late.standing == () and says(late) == -652.0
    assert AWAIT_S <= 30.0                                                               # a new day begins within it once in a few hundred trades at most


def test_what_is_very_old_is_not_believed():
    day = traded(-650.0, -652.0)
    assert told(day, (-652.0, 0.0, 0.0, WORTH), at=101.9 + STANDS_S).standing
    assert says(told(day, (-652.0, 0.0, 0.0, WORTH), at=102.0 + STANDS_S)) == -652.0


def test_an_order_that_is_filled_in_parts():
    parts = checked_after_trade(checked_after_trade(told(NONE, (0.0, 0.0, 0.0, WORTH)), -400.0, 101.0), -250.0, 101.1)
    assert says(told(parts, (-652.9, 0.0, 0.0, WORTH - 2.9), at=102.0)) == pytest.approx(-2.9)
    first = told(parts, (-402.0, 0.0, 0.0, WORTH), at=102.0)
    assert says(first) == pytest.approx(0.0)
    both = told(first, (-652.9, 0.0, 0.0, WORTH), at=103.0)
    assert says(both) == pytest.approx(0.0) and len(both.standing) == 2


def test_a_pair_that_is_closed_a_moment_before_another_is_bought():
    """The one that closes is not told of, and is not what the move is held against."""
    day = checked_after_trade(checked_after_trade(told(NONE, (0.0, 0.0, 0.0, WORTH)), -2_118.0, 101.0), -2_000.0, 103.0)
    day = told(day, (-1_975.0, 0.0, 0.0, WORTH), at=104.0)
    assert [entry.amount for entry in day.standing] == [-1_975.0] and says(day) == 0.0


def test_the_worth_is_set_beside_the_figure_of_its_own_moment():
    """It was told at a figure of -10, and 200 were lost since: it does not know of them, and they are not counted twice."""
    day = told(NONE, (-10.0, 0.0, -10.0, WORTH), (-110.0, 0.0, -110.0, WORTH), (-210.0, 0.0, -210.0, WORTH))
    day = told(checked_after_trade(day, -650.0, 103.0), (-862.0, 0.0, -210.0, WORTH - 203.0), at=104.0)
    assert day.since == Since(-10.0, WORTH, 103.0) and says(day) == pytest.approx(-213.0)


def test_two_pairs_that_are_traded_in_one_second_the_one_up_and_the_other_down():
    day = checked_after_trade(checked_after_trade(told(NONE, (0.0, 0.0, 0.0, WORTH)), 2_176.0, 101.0), -2_000.0, 101.0)
    day = told(day, (211.0, 0.0, 0.0, WORTH - 6.0), at=102.0)
    assert says(day) == pytest.approx(-6.0) and day.since == Since(0.0, WORTH, 101.0)


@pytest.mark.parametrize('moved', [1_100.0, -40.0, -900.0])
def test_a_move_that_no_trade_can_have_made_is_none_of_it(moved):
    """1,000 were sold: at most that much goes into the figure, and a fee out of it."""
    day = checked_after_trade(told(NONE, (0.0, 0.0, 0.0, WORTH)), 1_000.0, 101.0)
    once = told(day, (moved, 0.0, 0.0, WORTH), at=102.0)
    assert bool(once.standing) is (moved == -40.0) and says(once) == (0.0 if moved == -40.0 else min(moved, 0.0))
    assert says(lasting(day, (moved, 0.0, 0.0, WORTH), at=102.0)) == (0.0 if moved == -40.0 else moved)


def test_two_pairs_end_together_or_one_by_one():
    day = traded(650.0, 648.0)
    day = told(checked_after_trade(day, -460.0, 103.0), (185.0, 0.0, 0.0, WORTH), at=104.0)
    assert len(day.standing) == 2 and says(day) == 0.0
    assert told(day, (0.0, 0.0, 0.0, WORTH), at=200.0).standing == ()
    one = lasting(day, (-463.0, 0.0, 0.0, WORTH), at=200.0)
    assert [entry.amount for entry in one.standing] == [-463.0] and says(one) == 0.0


@pytest.mark.parametrize('offset', [150.0, -2_000.0])
def test_a_new_day_gives_a_purchase_up(offset):
    """What moved is nobody's amount: IBKR's figure is judged with the purchase in it, if it still is."""
    day = lasting(traded(-650.0, -652.0), (offset, 0.0, 0.0, WORTH), at=5_000.0)
    assert day.standing == () and says(day) == offset and day.since == Since(offset, WORTH, 5_000.0 + HOLDS_S)


def test_a_purchase_and_a_sale_of_one_amount_are_not_the_end_of_both():
    """The offset is back where it was. They stand, the rate moves them by 30, and what a pair has lost since is not forgotten."""
    day = told(checked_after_trade(traded(30_000.0, 30_000.0), -30_000.5, 200.0), (-0.5, 0.0, 0.0, WORTH - 6.0), at=201.0)
    assert len(day.standing) == 2 and says(day) == -6.0
    day = told(day, (-30.0, 0.0, 0.0, WORTH - 806.0), (0.2, 0.0, 0.0, WORTH - 806.0), at=400.0)
    assert len(day.standing) == 2 and day.since == Since(0.0, WORTH, 101.0) and says(day) == -806.0
    assert told(day, (0.0, 0.0, 0.0, WORTH - 806.0), at=900.0).since == day.since            # when both have gone in truth, too


def test_the_rate_can_look_like_the_end_of_a_small_entry():
    """62,000 were bought and as much sold in one second, -3.50 of it is left in the figure, and the rate moves that to nothing and on."""
    day = checked_after_trade(checked_after_trade(told(NONE, (0.0, 0.0, 0.0, WORTH)), 62_000.0, 101.0), -62_000.0, 101.0)
    day = told(day, (-3.5, 0.0, 0.0, WORTH - 6.0), at=102.0)
    day = told(day, (0.06, 0.0, 0.0, WORTH - 806.0), (1.4, 0.0, 0.0, WORTH - 806.0), at=400.0)
    assert day.since == Since(0.0, WORTH, 101.0) and says(day) == -806.0


def test_the_offset_may_wander_by_hundredths_for_hours():
    """The rate of exchange: ten times half a unit. It is the entries that wander, and the end of both at once is where they began."""
    day = told(checked_after_trade(traded(-650.0, -652.0), 460.0, 103.0), (-194.0, 0.0, 0.0, WORTH), at=104.0)
    day = told(day, *((-194.0 + step / 2, 0.0, 0.0, WORTH) for step in range(1, 11)), at=200.0)
    assert day.base == pytest.approx(0.0, abs=1e-6)
    day = told(day, (0.0, 0.0, 0.0, WORTH), at=900.0)
    assert day.standing == () and day.since == Since(0.0, WORTH, 101.0)


def test_a_small_unexplained_move_gives_no_purchase_up():
    """It is what the purchase is worth by now; and were it a loss, the account would be worth less."""
    day = lasting(traded(-60_000.0, -60_003.0), (-60_503.0, 0.0, 0.0, WORTH), at=5_000.0)
    assert [entry.amount for entry in day.standing] == [-60_503.0] and says(day) == 0.0 and says(day, WORTH - 500.0) == -500.0
    assert told(day, (0.0, 0.0, 0.0, WORTH), at=6_000.0).standing == ()


def test_a_purchase_and_a_sale_in_one_second_are_revalued_by_what_was_traded():
    """Together they are an entry of -26, and the rate moves it by 10: no new day, and what a pair has lost stays lost."""
    day = checked_after_trade(checked_after_trade(told(NONE, (0.0, 0.0, 0.0, WORTH)), 60_000.0, 101.0), -60_026.0, 101.0)
    day = told(day, (-26.0, 0.0, 0.0, WORTH - 6.0), at=102.0)
    day = told(day, (-16.0, 0.0, 0.0, WORTH - 406.0), (11.0, 0.0, 0.0, WORTH - 406.0), at=300.0)
    assert day.standing == (Entry(11.0, 102.0, 120_026.0),) and day.since == Since(0.0, WORTH, 101.0) and says(day) == -406.0
    # ... but what no rate can have made of them is a new day
    assert lasting(day, (1_300.0, 0.0, 0.0, WORTH - 406.0), at=5_000.0).since == Since(1_289.0, WORTH - 406.0, 5_000.0 + HOLDS_S)


def test_each_entry_bears_what_the_rate_does_by_its_size():
    """60,000 were bought and 500 sold; the rate moves the two by 300, in six steps, and then the small one ends."""
    day = told(checked_after_trade(traded(-60_000.0, -60_000.0), 500.0, 113.0), (-59_500.0, 0.0, 0.0, WORTH), at=114.0)
    day = told(day, *((-59_500.0 - 50.0 * step, 0.0, 0.0, WORTH) for step in range(1, 7)), at=300.0)
    assert [round(entry.amount, 1) for entry in day.standing] == [-60_297.5, 497.5]
    one = lasting(day, (-60_297.5, 0.0, 0.0, WORTH), at=900.0)
    assert [round(entry.amount, 1) for entry in one.standing] == [-60_297.5, 0.0] and abs(one.base) < 1e-6 and abs(says(one)) < 1e-6


def test_an_entry_that_is_too_old_is_part_of_the_place_from_then_on():
    """... and is not laid on the one that stands; nor is it while a new connection is not believed yet."""
    day = told(checked_after_trade(traded(-100.0, -100.0), -60_000.0, 5_000.0), (-60_100.0, 0.0, 0.0, WORTH), at=5_001.0)
    later = told(day, (-60_100.0, 0.0, 0.0, WORTH), at=103.0 + STANDS_S)
    assert [entry.amount for entry in later.standing] == [-60_000.0] and later.base == -100.0
    broken = told(after_break(day), (-9.0, 0.0, 0.0, WORTH), at=103.0 + STANDS_S)
    assert [entry.amount for entry in broken.standing] == [-60_000.0] and broken.base == -100.0 and broken.broken


def test_an_entry_of_which_nothing_was_traded_is_left_as_it_is():
    day = Day(-650.0, 0.0, -650.0, WORTH, base=0.0, standing=(Entry(-650.0, 1.0, 0.0),))
    assert told(day, (-650.2, 0.0, 0.0, WORTH), at=5.0).standing == told(day, (-650.0, 0.0, 0.0, WORTH), at=5.0).standing == day.standing


def test_what_the_entries_cannot_have_become_is_no_part_of_them():
    """60,000 went, and 2,000 beside it that nobody can explain: they are not laid on the 1,000 that stand."""
    day = told(checked_after_trade(traded(-60_000.0, -60_000.0), 1_000.0, 103.0), (-59_000.0, 0.0, 0.0, WORTH), at=104.0)
    day = lasting(day, (-1_000.0, 0.0, 0.0, WORTH), at=900.0)
    assert [entry.amount for entry in day.standing] == [1_000.0] and day.base == -2_000.0 and says(day) == -2_000.0


def test_a_trade_on_a_new_day_is_measured_from_that_day():
    """Nothing was traded the day before, which lost 900, and the worth was not told anew since."""
    day = told(NONE, (-900.0, -900.0, 0.0, WORTH), (-10.0, 0.0, -10.0, WORTH))
    day = told(checked_after_trade(day, -650.0, 103.0), (-662.0, 0.0, -10.0, WORTH - 3.0), at=104.0)
    assert says(day) == -13.0
    # ... and a second one is held against the offset of the new day
    day = told(day, (-10.0, 0.0, -10.0, WORTH - 3.0), at=800.0)
    assert day.standing == () and day.since == Since(-10.0, WORTH, 103.0)


def test_the_offset_of_a_new_day_is_where_entries_end():
    day = lasting(told(NONE, (-200.0, 0.0, 300.0, WORTH), at=80.0), (0.0, 0.0, 300.0, WORTH), at=81.0)              # its offset: -500, then -300
    day = told(checked_after_trade(checked_after_trade(day, -650.0, 103.0), 460.0, 103.0), (-196.0, 0.0, 300.0, WORTH - 6.0), at=104.0)
    day = told(checked_after_trade(day, -80.0, 200.0), (-279.0, 0.0, 300.0, WORTH - 9.0), at=201.0)
    day = told(day, (0.0, 0.0, 300.0, WORTH - 9.0), at=800.0)
    assert day.standing == () and day.since == Since(0.0, WORTH, 103.0)


def test_a_new_day_gives_a_sale_up_only_when_it_is_gone():
    day = traded(20_000.0, 19_997.0)
    gone = lasting(day, (-1_900.0, 0.0, 0.0, WORTH), at=5_000.0)
    assert gone.standing == () and says(gone) == -1_900.0
    stands = lasting(day, (18_000.0, 0.0, 0.0, WORTH), at=5_000.0)
    assert len(stands.standing) == 1 and says(stands) == -1_997.0 and stands.since == Since(-1_997.0, WORTH, 5_000.0 + HOLDS_S)


def test_a_new_day_is_measured_from_its_beginning():
    """The day before lost 900, realized: its loss is none of this day's."""
    day = told(checked_after_trade(told(NONE, (-900.0, -900.0, 0.0, WORTH)), -650.0, 101.0), (-900.0, -900.0, 0.0, WORTH - 3.0), at=102.0)
    assert says(day) == -903.0
    day = told(day, (0.0, 0.0, 0.0, WORTH - 3.0), at=9_000.0)
    assert says(day) == 0.0 and says(day, WORTH - 103.0) == -100.0
    later = told(day, (-5.0, -5.0, 0.0, WORTH - 500.0), at=9_000.0 + A_DAY_S)            # and never for longer than a day
    assert says(later) == -5.0


def test_money_that_is_paid_in_hides_nothing_and_a_fee_begins_no_new_day():
    day = traded(-650.0, -652.0)
    paid = told(day, (-2_652.0, 0.0, -2_000.0, WORTH + 25_000.0), at=103.0)
    assert says(paid) == -2_000.0
    fee = told(checked_after_trade(paid, 655.0, 104.0), (-2_655.0, 0.0, -2_000.0, WORTH - 2_005.0), at=105.0)
    assert fee.since == day.since and says(fee) == pytest.approx(-2_005.0)


def test_a_trade_just_before_a_lost_connection_is_looked_for_after_it():
    day = after_break(checked_after_trade(told(NONE, (0.0, 0.0, 0.0, WORTH)), -650.0, 101.0))
    day = told(day, (-652.0, 0.0, 0.0, WORTH - 2.0), (-652.0, 0.0, 0.0, WORTH - 2.0), at=107.0)
    assert len(day.standing) == 1 and says(day) == -2.0
    stands = told(after_break(traded(650.0, 648.0)), (600.0, 0.0, -48.0, WORTH - 50.0), at=900.0)
    assert says(stands) == pytest.approx(-50.0)


def test_the_first_word_after_a_lost_connection_is_not_believed_alone():
    """As it was told on 2026-12-27 at 23:59: +351 unrealized, and -146 a second later. What was lost on a pair stays lost."""
    day = told(NONE, (-119.86, -84.73, -145.80, WORTH), at=90.0)
    day = told(checked_after_trade(day, -60_000.0, 101.0), (-60_122.86, -84.73, -145.80, WORTH - 400.0), at=102.0)
    day = after_break(day)
    half = told(day, (-68.99, -53.91, 351.31, WORTH - 400.0), at=5_000.0)
    assert half.standing == day.standing and half.since == day.since and half.base == day.base
    whole = told(half, (-60_123.04, -84.73, -145.98, WORTH - 400.0), at=5_001.0)
    assert says(whole) == pytest.approx(-519.86) and not whole.broken and len(whole.standing) == 1


def test_the_second_in_which_a_foreign_share_is_paid_and_not_there_yet():
    """5 SAP on 2026-12-28, as it was told, while a purchase and a sale of a currency stood."""
    day = told(checked_after_trade(told(NONE, (-115.30, -84.76, -141.31, WORTH)), -23_299.0, 101.0), (-23_427.49, -84.76, -139.64, WORTH), at=102.0)
    day = told(checked_after_trade(day, 38_340.0, 334.0), (14_937.89, -84.76, -131.85, WORTH), at=335.0)
    before = told(day, (14_902.14, -84.76, -170.38, WORTH - 38.0), at=900.0)
    paid = told(before, (13_435.12, -84.76, -170.38, WORTH - 42.0), at=903.0)
    assert paid.standing == before.standing and paid.since == before.since and paid.heard == Heard(pytest.approx(13_690.26), 903.0)
    after = told(paid, (14_897.39, -84.76, -175.14, WORTH - 42.0), at=904.0)
    assert [round(entry.amount) for entry in after.standing] == [-23_313, 38_359] and after.since == before.since and after.heard is None and says(after) == pytest.approx(-157.3)
    # the next one is another second, however soon it comes
    assert told(told(after, (13_435.12, -84.76, -170.38, WORTH), at=912.0), (13_435.12, -84.76, -170.38, WORTH), at=914.0).standing == after.standing


def test_what_is_told_first_after_a_lost_connection_ends_nothing_by_itself():
    """Half an account can look like the place where the offset was before the trade."""
    day = after_break(traded(-60_000.0, -60_003.0))
    once = told(day, (0.0, 0.0, 0.0, WORTH), at=5_000.0)
    assert once.standing == day.standing and once.broken
    assert told(once, (0.0, 0.0, 0.0, WORTH), at=5_001.0).standing == ()


def test_a_restart_of_the_gateway_ends_everything_at_once_and_is_believed_at_once():
    """The deploy of 2026-12-28 at 05:56: 15,044 were in the figure, the first message after it was -88.10, and the next one came 24 seconds
    later (it can be three minutes). Every opening was refused for as long, at -15,132."""
    day = told(NONE, (-115.30, -84.76, -141.31, WORTH))
    day = told(checked_after_trade(day, -23_299.0, 101.0), (-23_427.49, -84.76, -139.64, WORTH), at=102.0)
    day = after_break(told(checked_after_trade(day, 38_340.0, 334.0), (14_937.89, -84.76, -131.85, WORTH), at=335.0))
    half = told(day, (8.19, 0.0, 306.34, WORTH - 83.0), at=9_000.0)                      # of the same restart, on another connection
    assert half.standing == day.standing and half.broken
    for before in (day, half):
        over = told(before, (-88.10, -32.54, -166.35, WORTH - 83.0), at=9_005.0)
        assert over.standing == () and not over.broken and says(over) == pytest.approx(-198.30)
    # nothing told yet is not that place, where an account begins its day at nothing
    empty = after_break(traded(-60_000.0, -60_003.0))
    assert told(empty, (0.0, 0.0, 0.0, WORTH), at=9_000.0).standing == empty.standing


def test_two_different_words_are_not_one_that_lasts():
    day = traded(-650.0, -652.0)
    first = told(day, (-2_119.0, 0.0, 0.0, WORTH), at=900.0)
    other = told(first, (-3_300.0, 0.0, 0.0, WORTH), at=900.0 + HOLDS_S)
    assert other.standing == day.standing and other.since == day.since and other.heard == Heard(-3_300.0, 900.0 + HOLDS_S)


def test_a_new_day_after_a_lost_connection_is_believed_when_it_is_told_twice():
    day = after_break(traded(-650.0, -652.0))
    once = told(day, (0.0, 0.0, 300.0, WORTH), at=5_000.0)
    assert once.standing == day.standing and once.heard == Heard(-300.0, 5_000.0)
    twice = told(once, (-1.0, 0.0, 299.0, WORTH), at=5_000.0 + HOLDS_S)
    assert twice.standing == () and twice.since == Since(-1.0, WORTH, 5_000.0 + HOLDS_S) and not twice.broken and says(twice) == -1.0
    # ... and one that is told as it was before needs no second time
    assert not told(day, (-660.0, 0.0, -8.0, WORTH - 11.0), at=5_000.0).broken


@pytest.mark.parametrize('amount', [0.0, math.nan, math.inf, 1.7976931348623157e308, None])
def test_an_amount_that_is_none_changes_nothing(amount):
    day = told(NONE, (5.0, 0.0, 0.0, WORTH))
    assert cd.after_trade(day, amount, 101.0) == day


def test_figures_that_ibkr_leaves_out_change_no_entry():
    day = traded(-650.0, -652.0)
    assert told(day, (-660.0, 1.7976931348623157e308, 5.0, WORTH), at=103.0).standing == day.standing


# ── in a market ──

class Broker:
    """An account whose true result is known, and IBKR's three figures of it, wrong in the ways that were measured."""

    def __init__(self, seed, lag):
        self.random, self.lag = random.Random(seed), lag
        self.shares, self.pairs, self.realized, self.in_it, self.fees, self.paid_in = 0.0, 0.0, -40.0, {}, 0.0, 0.0
        self.worth, self.worth_at, self.traded, self.rated_at = WORTH, -1e9, False, 0.0
        self.paid, self.paid_at, self.busy = 0.0, -9.0, frozenset()

    @property
    def true(self):
        return self.shares + self.pairs + self.realized

    def move(self, now):
        self.shares += self.random.gauss(0, 2.0)
        # A foreign share is bought: for a second or two the money is gone, and the share is not there yet.
        if self.random.random() < .7 or now - self.paid_at >= 3.0:
            self.paid = 0.0
            if self.random.random() < .01 and now not in self.busy:
                self.paid, self.paid_at = self.random.uniform(-9_000.0, -300.0), now
                if abs(self.paid + sum(self.in_it.values()) - self.fees) < 5.0:
                    self.paid -= 50.0                    # not to the very place where the offset was before the trades
        self.pairs += self.random.gauss(0, 2.0) * self.traded
        if now - self.rated_at >= 180.0:                 # what stands is kept at the rate of the day (measured: 1 in 10,000 in three minutes)
            self.rated_at = now
            self.in_it = {pair: amount * (1 + self.random.gauss(0, 1.5e-4)) for pair, amount in self.in_it.items()}
        if now - self.worth_at >= self.lag:
            self.tell_worth(now)

    def tell_worth(self, now):
        self.worth, self.worth_at = WORTH + self.true + self.paid_in, now

    def figures(self):
        return self.shares + self.realized + sum(self.in_it.values()) - self.fees + self.paid, self.realized, self.shares + 110.7

    def trade(self, pair, amount, now):
        self.pairs -= 2.87
        self.traded = True
        self.fees += 2.87                                # in the figure until the entries go
        if pair not in self.in_it:
            self.in_it[pair] = amount * self.random.uniform(0.985, 1.015)
        self.tell_worth(now)

    def end(self):
        self.in_it.clear()
        self.fees = 0.0


def lived(broker, trades, ends=(), paid=0.0, loses=None, on_pairs=False, seconds=1500):
    """Second by second: the day, what is judged, and the second."""
    day, at = NONE, {}
    for pair, amount, sells, when in trades:
        at.setdefault(when, []).append((pair, amount if sells else -amount))
    broker.busy = frozenset(second for *_, when in trades for second in range(when - 5, when + 11)) | {0, 1}   # not in the seconds around a currency trade
    for now in range(seconds):
        broker.move(float(now))
        before = sum(broker.in_it.values()) - broker.fees
        if now == 700:
            broker.paid_in += paid
        if now == loses:
            broker.pairs -= 5_000.0 * (on_pairs and broker.traded)
            broker.shares -= 5_000.0 * (not on_pairs)
        for pair, amount in at.get(now, ()):
            day = cd.after_trade(day, amount, float(now))
            broker.trade(pair, amount, float(now))
        if at.get(now) and abs(sum(broker.in_it.values()) - broker.fees - before) < 1.5 * cd.SLIGHT:
            broker.in_it = {pair: amount + 5.0 for pair, amount in broker.in_it.items()}     # two that cancel out to the last unit are told nowhere
        if now in ends:
            broker.end()
        day = cd.after_figures(day, *broker.figures(), broker.worth, float(now))
        yield now, day, cd.judged(day, broker.figures()[0], broker.worth)


TRADES = st.lists(st.tuples(st.sampled_from(['AUD', 'EUR', 'GBP']), st.floats(2_000, 60_000), st.booleans(), st.integers(20, 900)), max_size=6)


@settings(max_examples=EXAMPLES, deadline=None)
@given(seed=st.integers(0, 10**6), lag=st.sampled_from([1.0, 180.0]), paid=st.sampled_from([0.0, 25_000.0, -25_000.0]), trades=TRADES,
       ends=st.lists(st.integers(300, 1500), max_size=3), loses=st.one_of(st.none(), st.integers(50, 1400)), on_pairs=st.booleans())
def test_no_loss_is_hidden(seed, lag, paid, trades, ends, loses, on_pairs):
    """Twenty-five minutes with money paid in or out, and at some instant a loss of 5,000, on shares or on a pair. A loss on shares counts at
    once, whatever was traded. One on a pair, which IBKR's figure never has, counts as soon as NetLiquidation tells it, and money that is
    paid in hides as much of it."""
    broker, first = Broker(seed, lag), min((when for *_, when in trades), default=10**6)
    for now, day, judged in lived(broker, trades, ends, paid, loses, on_pairs):
        if now < first:
            assert judged == broker.figures()[0]         # no currency trade, no other figure
            continue
        if day.heard is None:                            # else for ten seconds by what the account is worth, which is below
            assert judged <= broker.shares + broker.realized + 3.0
        if paid <= 0 and broker.worth_at == now and now != loses:
            assert judged <= broker.true + 3.0


@settings(max_examples=EXAMPLES, deadline=None)
@given(seed=st.integers(0, 10**6), trades=TRADES, end=st.integers(910, 1400))
def test_and_none_is_made_up(seed, trades, end):
    """With one end of all entries it is the true result all the way, but that a pair's gain makes up for nothing, and that a move
    has to last ten seconds to be believed."""
    broker, off = Broker(seed, 1.0), 0
    for now, _day, judged in lived(broker, trades, (end,)):
        off = off + 1 if judged < min(broker.true, broker.shares + broker.realized) - 2.0 else 0
        assert off <= HOLDS_S + 3


# ── the contracts are there, and each would fail on a body that breaks it ──

AFTER_A_TRADE = Day(0.0, 0.0, 0.0, WORTH, Since(0.0, WORTH, 100.0), 0.0, (Trade(-650.0, 101.0),), (), Since(0.0, WORTH, 101.0))
ROW = (-652.0, 0.0, 0.0, WORTH)


@pytest.mark.parametrize('body, day', [
    (lambda day, *row: day, AFTER_A_TRADE),
    (lambda day, figure, *_: Day(figure, standing=(Entry(-650.0, 102.0, 650.0),)), NONE),
    (lambda day, figure, *_: Day(figure, since=Since(0.0, WORTH, 102.0)), NONE),
    (lambda day, figure, *_: Day(figure, standing=(Entry(-650.0, 102.0 - STANDS_S, 650.0),)), AFTER_A_TRADE),
    (lambda day, figure, *_: Day(figure, awaited=(Trade(-650.0, 102.0 - AWAIT_S),)), AFTER_A_TRADE),
])
def test_a_clause_of_the_figures_that_is_broken_is_named(monkeypatch, body, day):
    monkeypatch.setattr(cd, 'after_figures', body)
    with pytest.raises(deal.PostContractError):
        checked_after_figures(day, *ROW, 102.0)


@pytest.mark.parametrize('body', [
    lambda day, amount, now: day._replace(standing=(Entry(1.0, now, 650.0),)), lambda day, amount, now: day._replace(figure=9.0), lambda day, amount, now: day._replace(base=9.0),
    lambda day, amount, now: day._replace(awaited=(Trade(1.0, now),) * 5), lambda day, amount, now: day._replace(since=None)])
def test_a_clause_of_the_trade_that_is_broken_is_named(monkeypatch, body):
    monkeypatch.setattr(cd, 'after_trade', body)
    with pytest.raises(deal.PostContractError):
        checked_after_trade(AFTER_A_TRADE, 650.0, 102.0)


@pytest.mark.parametrize('day, worth, wrong', [
    (NONE, WORTH, -6.0), (NONE, WORTH, -4.0), (Day(standing=(Entry(650.0, 1.0, 650.0),)), WORTH, -5.0), (Day(standing=(Entry(-650.0, 1.0, 650.0),)), WORTH, 645.0),
    (Day(standing=(Entry(-650.0, 1.0, 650.0),), since=Since(0.0, WORTH, 1.0)), WORTH - 100.0, -5.0)])
def test_a_clause_of_the_judgement_that_is_broken_is_named(monkeypatch, day, worth, wrong):
    monkeypatch.setattr(cd, 'judged', lambda *_: wrong)
    with pytest.raises(deal.PostContractError):
        checked_judged(day, -5.0, worth)


@pytest.mark.parametrize('call', [
    lambda: checked_after_figures(NONE, math.nan, 0.0, 0.0, WORTH, 1.0), lambda: checked_after_trade(NONE, 1.0, -1.0),
    lambda: checked_after_figures(AFTER_A_TRADE, *ROW, 1.0), lambda: checked_judged(NONE, math.inf, WORTH)])
def test_what_is_no_figure_or_no_clock_is_refused_by_the_contract(call):
    with pytest.raises(deal.PreContractError):
        call()
