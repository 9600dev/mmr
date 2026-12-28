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
    A_DAY_S, AWAIT_S, NONE, STANDS_S, Day, Entry, Since, Trade, after_break, checked_after_figures, checked_after_trade, checked_judged)

RATE = 1.4350865                                         # CAD for a USD
SOLD, BOUGHT_EUR = 700 * 0.6492 * RATE, -300 * 1.06845 * RATE
WORTH = 90_000.0
EXAMPLES = int(os.environ.get("CURRENCY_DAY_EXAMPLES", "60"))


def told(day, *rows, at=100.0):
    """``rows``: daily, realized, unrealized, worth."""
    for step, row in enumerate(rows):
        day = checked_after_figures(day, *row, at + step)
    return day


def says(day, worth=None):
    return checked_judged(day, day.figure, day.worth if worth is None else worth)


def traded(amount, figure, *, start=0.0, worth=WORTH):
    """One currency trade that IBKR put into its figure."""
    day = checked_after_trade(told(NONE, (start, 0.0, start, WORTH)), amount, 101.0)
    return told(day, (figure, 0.0, start, worth), at=102.0)


# ── as it was measured ──

def test_the_measured_evening():
    """Every trade of it, with the figures as IBKR told them. The account lost 21.2 on its currency trades, spread and fees."""
    day = told(NONE, (-132.56, -82.86, -160.43, 92_605.30), (-131.47, -82.86, -159.34, 92_605.30))
    day = told(checked_after_trade(day, SOLD, 102.0), (517.92, -82.82, -159.34, 92_601.84), at=103.0)
    assert [round(entry.amount, 2) for entry in day.standing] == [649.35] and says(day) == pytest.approx(-136.02, abs=0.01)   # by the worth
    day = told(checked_after_trade(day, -700 * 0.64955 * RATE, 175.0), (514.85, -82.83, -159.37, 92_598.0), at=176.0)
    day = told(checked_after_trade(day, BOUGHT_EUR, 240.0), (49.74, -82.83, -158.55, 92_592.94), at=242.0)
    assert says(day) == pytest.approx(-144.92, abs=0.01)
    day = told(day, (-127.67, -82.84, -155.55, 92_589.00), at=560.0)                     # IBKR took all of it out
    assert day.standing == () and says(day) == pytest.approx(-148.86, abs=0.01)          # ... the costs too, and they were paid
    assert day.base == pytest.approx(110.72, abs=0.02)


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
    day = told(day, (moved, 0.0, 0.0, WORTH), at=102.0)
    assert bool(day.standing) is (moved == -40.0) and says(day) == (0.0 if moved == -40.0 else moved)


def test_two_pairs_end_together_or_one_by_one():
    day = traded(650.0, 648.0)
    day = told(checked_after_trade(day, -460.0, 103.0), (185.0, 0.0, 0.0, WORTH), at=104.0)
    assert len(day.standing) == 2 and says(day) == 0.0
    assert told(day, (0.0, 0.0, 0.0, WORTH), at=200.0).standing == ()
    one = told(day, (-463.0, 0.0, 0.0, WORTH), at=200.0)
    assert [entry.amount for entry in one.standing] == [-463.0] and says(one) == 0.0


@pytest.mark.parametrize('offset', [150.0, -2_000.0])
def test_a_new_day_gives_a_purchase_up(offset):
    """What moved is nobody's amount: IBKR's figure is judged with the purchase in it, if it still is."""
    day = told(traded(-650.0, -652.0), (offset, 0.0, 0.0, WORTH), at=5_000.0)
    assert day.standing == () and says(day) == offset and day.since == Since(offset, WORTH, 5_000.0)


def test_the_offset_may_wander_by_hundredths_for_hours():
    """The rate of exchange: ten times half a unit, and the end of two entries at once is still known for what it is."""
    day = told(checked_after_trade(traded(-650.0, -652.0), 460.0, 103.0), (-194.0, 0.0, 0.0, WORTH), at=104.0)
    day = told(day, *((-194.0 + step / 2, 0.0, 0.0, WORTH) for step in range(1, 11)), at=200.0)
    day = told(day, (5.0, 0.0, 0.0, WORTH), at=900.0)
    assert day.standing == () and day.since == Since(0.0, WORTH, 101.0)


def test_a_small_unexplained_move_gives_no_purchase_up():
    day = told(traded(-60_000.0, -60_003.0), (-61_003.0, 0.0, 0.0, WORTH), at=5_000.0)
    assert len(day.standing) == 1 and says(day) == -1_000.0
    assert told(day, (-1_000.0, 0.0, 0.0, WORTH), at=6_000.0).standing == ()


def test_a_trade_on_a_new_day_is_measured_from_that_day():
    """Nothing was traded the day before, which lost 900, and the worth was not told anew since."""
    day = told(NONE, (-900.0, -900.0, 0.0, WORTH), (-10.0, 0.0, -10.0, WORTH))
    day = told(checked_after_trade(day, -650.0, 103.0), (-662.0, 0.0, -10.0, WORTH - 3.0), at=104.0)
    assert says(day) == -13.0
    # ... and a second one is held against the offset of the new day
    day = told(day, (-10.0, 0.0, -10.0, WORTH - 3.0), at=800.0)
    assert day.standing == () and day.since == Since(-10.0, WORTH, 103.0)


def test_the_offset_of_a_new_day_is_where_entries_end():
    day = told(NONE, (-200.0, 0.0, 300.0, WORTH), (0.0, 0.0, 300.0, WORTH))              # its offset: -500, then -300
    day = told(checked_after_trade(checked_after_trade(day, -650.0, 103.0), 460.0, 103.0), (-196.0, 0.0, 300.0, WORTH - 6.0), at=104.0)
    day = told(checked_after_trade(day, -80.0, 200.0), (-279.0, 0.0, 300.0, WORTH - 9.0), at=201.0)
    day = told(day, (0.0, 0.0, 300.0, WORTH - 9.0), at=800.0)
    assert day.standing == () and day.since == Since(0.0, WORTH, 103.0)


def test_a_new_day_gives_a_sale_up_only_when_it_is_gone():
    day = traded(20_000.0, 19_997.0)
    gone = told(day, (-1_900.0, 0.0, 0.0, WORTH), at=5_000.0)
    assert gone.standing == () and says(gone) == -1_900.0
    stands = told(day, (18_000.0, 0.0, 0.0, WORTH), at=5_000.0)
    assert len(stands.standing) == 1 and says(stands) == -1_997.0 and stands.since == Since(-1_997.0, WORTH, 5_000.0)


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


def test_a_new_day_after_a_lost_connection_is_believed_when_it_is_told_twice():
    day = after_break(traded(-650.0, -652.0))
    once = told(day, (0.0, 0.0, 300.0, WORTH), at=5_000.0)
    assert once.standing == day.standing and once.heard == -300.0
    twice = told(once, (-1.0, 0.0, 299.0, WORTH), at=5_001.0)
    assert twice.standing == () and twice.since == Since(-1.0, WORTH, 5_001.0) and not twice.broken and says(twice) == -1.0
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
        self.worth, self.worth_at, self.traded = WORTH, -1e9, False

    @property
    def true(self):
        return self.shares + self.pairs + self.realized

    def move(self, now):
        self.shares += self.random.gauss(0, 2.0)
        self.pairs += self.random.gauss(0, 2.0) * self.traded
        if now - self.worth_at >= self.lag:
            self.tell_worth(now)

    def tell_worth(self, now):
        self.worth, self.worth_at = WORTH + self.true + self.paid_in, now

    def figures(self):
        return self.shares + self.realized + sum(self.in_it.values()) - self.fees, self.realized, self.shares + 110.7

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
    for now in range(seconds):
        broker.move(float(now))
        if now == 700:
            broker.paid_in += paid
        if now == loses:
            broker.pairs -= 5_000.0 * (on_pairs and broker.traded)
            broker.shares -= 5_000.0 * (not on_pairs)
        for pair, amount in at.get(now, ()):
            day = cd.after_trade(day, amount, float(now))
            broker.trade(pair, amount, float(now))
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
    for now, _day, judged in lived(broker, trades, ends, paid, loses, on_pairs):
        if now < first:
            assert judged == broker.figures()[0]         # no currency trade, no other figure
            continue
        assert judged <= broker.shares + broker.realized + 2.0
        if paid <= 0 and broker.worth_at == now and now != loses:
            assert judged <= broker.true + 2.0


@settings(max_examples=EXAMPLES, deadline=None)
@given(seed=st.integers(0, 10**6), trades=TRADES, end=st.integers(910, 1400))
def test_and_none_is_made_up(seed, trades, end):
    """With one end of all entries it is the true result all the way, but that a pair's gain makes up for nothing."""
    broker = Broker(seed, 1.0)
    for now, _day, judged in lived(broker, trades, (end,)):
        assert judged >= min(broker.true, broker.shares + broker.realized) - 2.0


# ── the contracts are there, and each would fail on a body that breaks it ──

AFTER_A_TRADE = Day(0.0, 0.0, 0.0, WORTH, Since(0.0, WORTH, 100.0), 0.0, (Trade(-650.0, 101.0),), (), Since(0.0, WORTH, 101.0))
ROW = (-652.0, 0.0, 0.0, WORTH)


@pytest.mark.parametrize('body, day', [
    (lambda day, *row: day, AFTER_A_TRADE),
    (lambda day, figure, *_: Day(figure, standing=(Entry(-650.0, 102.0),)), NONE),
    (lambda day, figure, *_: Day(figure, since=Since(0.0, WORTH, 102.0)), NONE),
    (lambda day, figure, *_: Day(figure, standing=(Entry(-650.0, 102.0 - STANDS_S),)), AFTER_A_TRADE),
    (lambda day, figure, *_: Day(figure, awaited=(Trade(-650.0, 102.0 - AWAIT_S),)), AFTER_A_TRADE),
])
def test_a_clause_of_the_figures_that_is_broken_is_named(monkeypatch, body, day):
    monkeypatch.setattr(cd, 'after_figures', body)
    with pytest.raises(deal.PostContractError):
        checked_after_figures(day, *ROW, 102.0)


@pytest.mark.parametrize('body', [
    lambda day, amount, now: day._replace(standing=(Entry(1.0, now),)), lambda day, amount, now: day._replace(figure=9.0), lambda day, amount, now: day._replace(base=9.0),
    lambda day, amount, now: day._replace(awaited=(Trade(1.0, now),) * 5), lambda day, amount, now: day._replace(since=None)])
def test_a_clause_of_the_trade_that_is_broken_is_named(monkeypatch, body):
    monkeypatch.setattr(cd, 'after_trade', body)
    with pytest.raises(deal.PostContractError):
        checked_after_trade(AFTER_A_TRADE, 650.0, 102.0)


@pytest.mark.parametrize('day, worth, wrong', [
    (NONE, WORTH, -6.0), (NONE, WORTH, -4.0), (Day(standing=(Entry(650.0, 1.0),)), WORTH, -5.0), (Day(standing=(Entry(-650.0, 1.0),)), WORTH, 645.0),
    (Day(standing=(Entry(-650.0, 1.0),), since=Since(0.0, WORTH, 1.0)), WORTH - 100.0, -5.0)])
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
