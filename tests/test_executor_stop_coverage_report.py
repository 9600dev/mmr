"""A working stop that can no longer be planned is LEFT ALONE, and what it no longer covers is SAID.

The owner's decision 60 (2026-12-13), on the state the fix of BUG-54 handed back: "Report
(ERROR naming covered vs held), leave the stop".

The state. Every attributed holding gets a GTC stop ``MMR_PROTECTIVE_STOP_PCT`` below its
entry. A stop was placed while one could be priced; now none can be planned FOR THE PRICE
(the percentage became 100 or more across a restart; a pyramid add moved the average to
where no cent price fits), and that stop is still working. The executor returns before it
compares sizes: the stop is neither cancelled nor re-sized, because nothing could be placed
in its stead. It may still cover the whole holding - or 140 of a stack of 280, and until
this unit nothing said that 140 shares had no broker-side stop.

Held here, against a REAL AutoExecutor (temporary DuckDB, SQLite intent journal, its own
queue and worker dispatch) over the model broker of tests/executor_model_broker.py:

* THE TABLE: what the holding's own working stops cover (nothing, part of it, all of it,
  more than it) x why no stop can be planned (the price, the owned cost, a position read
  that is incomplete, a position the broker does not list). One cell each: which line is
  written, that it is written once, and that the orders at the broker are the ones that
  were there - nothing cancelled, placed or re-sized, in any cell.
* The ERROR is written in exactly two of those cells: the reason is the price and the
  stops cover another quantity than the holding. It names what is covered, what is held,
  why the stop cannot be re-sized and which order(s) it is.
* A stop that covers the whole holding: nothing, as before. A None that is not the price
  (the cost is unknown, the position read): as quiet as it was - the cost has its own notice.
* Once per (strategy, instrument, holding, stop distance, covered, held) per process.
* "Held" is the quantity attributed to the holding - also when the account holds less.

The pure rule - the two guards, the coverage sum, the key - is also asked of a bare
executor, as tests/test_executor_unpriceable_stop.py asks its own.

That the report changes nothing an exit does is tests/test_executor_stop_coverage_report_exits.py.
"""
import copy
import logging
import os

import pytest

from executor_model_broker import ALPHA, BRAVO
from test_executor_unpriceable_stop import (
    OTHER, OWNER, coverage_line, executor_under, listening, open_holding, report_line)
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.protective_stop import protective_stop_plan

PCT = 'MMR_PROTECTIVE_STOP_PCT'


def said(heard):
    """Every line at WARNING or above, with its level, in the order it was written."""
    return [(level, line) for level, line in heard.records if level >= logging.WARNING]


def cost_line(held, strategy=OWNER, conid=ALPHA.conid):
    """The existing notice for a holding whose owned cost is unknown."""
    return (f'auto-executor: owned fill price unavailable for {strategy} conId {conid}; protective repair '
            f"deferred for holding {held['ownership_epoch']} ({held['cost_unavailable_reason']})")


def covered_by(broker, strategy=OWNER, conid=ALPHA.conid):
    return sum(broker.remainder(stop) for stop in broker.working_stops(strategy, conid))


def the_position_read_turns_incomplete_behind_the_entry(broker):
    """Integration (batch 19), for fix unit D68 (owner decision 59, the U24 rider: "the
    executor sends no entry on a position read that says it is incomplete"). A holding can
    no longer be BOUGHT, or added to, while the read is incomplete - which is how the cells
    below were built (``snapshot_fault`` set before the buy). The read turns incomplete where
    the next entry's proposal is made instead: after that entry's own position read, before
    its fill and before anything is read for the holding's stop. That is every read the
    earlier staging made incomplete but the entry's own; what is asserted is unchanged."""
    propose = broker.propose

    def proposing(**kwargs):
        broker.propose = propose
        broker.snapshot_fault = 'positions_incomplete'
        return propose(**kwargs)

    broker.propose = proposing


def stack_with_a_stop_for_its_first_lot(harness, *, strategy=OWNER, instrument=ALPHA, first=140, add=140):
    """A stop placed for the first lot while it could be priced (8%); the service then runs
    under 100% and a pyramid add fills: the stop covers ``first`` of ``first + add``."""
    open_holding(harness, strategy, instrument, quantity=first, pyramid_max_adds=1)
    stop, = harness.broker.working_stops(strategy, instrument.conid)
    os.environ[PCT] = '100'                                 # restored by the harness
    harness.clock.advance(5)
    harness.buy(strategy, instrument.conid, add, pyramid_max_adds=1)
    return stop


# ---------------------------------------------------------------------------
# The table.
# ---------------------------------------------------------------------------

NOTHING, PART, ALL, MORE = 'nothing', 'part of the holding', 'the whole holding', 'more than the holding'
PRICE, COST, INCOMPLETE, NOT_LISTED = ('the price', 'the owned cost is unknown',
                                       'the position read is incomplete', 'the broker does not list the position')
# covered -> (what the stops cover, what is held) once the cell is built
QUANTITIES = {NOTHING: (0, 140), PART: (140, 280), ALL: (140, 140), MORE: (200, 140)}


def bring_about(harness, covered, why):
    """Bring OWNER's holding in ALPHA to one cell: what its own working stops cover, and why
    no stop can be planned for it. Returns what the executor must have said, and may say
    only once: (level, line) in order."""
    broker, conid = harness.broker, ALPHA.conid
    if why == NOT_LISTED:
        broker.hold_manual(BRAVO.conid, 5)                  # the account's book is not empty

    def the_reason_sets_in(first_fill=False):
        if why == PRICE:
            os.environ[PCT] = '100'                         # restored by the harness
        elif why == INCOMPLETE and covered in (NOTHING, PART):
            the_position_read_turns_incomplete_behind_the_entry(broker)     # an entry follows (D68)
        elif why == INCOMPLETE:
            broker.snapshot_fault = 'positions_incomplete'
        elif why == NOT_LISTED and first_fill:
            broker.report_lag = True                        # this fill's position report trails it
        elif why == NOT_LISTED:
            broker.stale_reports[conid] = 0.0               # the report being served has no such position

    if why == COST:
        if covered == PART:
            open_holding(harness, pyramid_max_adds=1)       # 140 at 100, and their stop at 92
            broker.instruments[conid] = ALPHA._replace(price=0.0)
            harness.clock.advance(5)
            harness.buy(OWNER, conid, 140, pyramid_max_adds=1)      # the add is reported without a price
        else:
            broker.instruments[conid] = ALPHA._replace(price=0.0)
            harness.buy(OWNER, conid, 140)                  # the only fill is reported without a price
            if covered != NOTHING:                          # a stop in the strategy's name, placed elsewhere
                broker.stop_placed_elsewhere(OWNER, conid, {ALL: 140, MORE: 200}[covered], 92.0)
            harness.manage()
        return [(logging.WARNING, cost_line(harness.holding(OWNER, conid)))]

    if covered == NOTHING:
        the_reason_sets_in(first_fill=True)
        harness.buy(OWNER, conid, 140)
        return [(logging.WARNING, report_line(OWNER, conid, 100.0, '100'))] if why == PRICE else []

    open_holding(harness, pyramid_max_adds=1)               # 140 at 100, and their stop at 92
    first, = broker.working_stops(OWNER, conid)
    the_reason_sets_in()
    if covered == PART:
        harness.clock.advance(5)
        harness.buy(OWNER, conid, 140, pyramid_max_adds=1)
        named = [first['orderId']]
    elif covered == MORE:
        named = [first['orderId'], broker.stop_placed_elsewhere(OWNER, conid, 60, 92.0)]
    if why != PRICE or covered == ALL:
        return []
    stops, held = QUANTITIES[covered]
    return [(logging.ERROR, coverage_line(OWNER, conid, float(stops), float(held), 100.0, '100', *named))]


@pytest.mark.parametrize('why', [PRICE, COST, INCOMPLETE, NOT_LISTED])
@pytest.mark.parametrize('covered', [NOTHING, PART, ALL, MORE])
def test_in_every_cell_the_line_is_the_one_due_it_is_said_once_and_the_orders_at_the_broker_are_the_ones_that_were_there(
        covered, why):
    """Sixteen cells. The new line is due in two of them - the reason is the price and the
    stops cover another quantity than the holding, less or more (``bring_about``) - and in no
    cell is anything else written at ERROR, an order touched, or a line repeated."""
    with executor_under('8') as (harness, heard):
        broker, conid = harness.broker, ALPHA.conid
        due = bring_about(harness, covered, why)

        # The cell is the one it claims to be.
        held = harness.holding(OWNER, conid)
        assert (covered_by(broker), held['quantity']) == QUANTITIES[covered]
        read = broker.execution_snapshot()
        listed = [row for row in read['positions'] if row['conId'] == conid]
        pct = float(os.environ[PCT])
        priceable = (held['cost_evaluable']
                     and protective_stop_plan(held['quantity'], held['quantity'], held['avg_cost'], pct) is not None)
        assert read['complete'] and harness.executor._protective_plan(conid, held, read) is None, 'premise: no plan'
        assert {
            PRICE: held['cost_evaluable'] and not priceable and read['positions_complete'] and bool(listed),
            COST: not held['cost_evaluable'] and read['positions_complete'] and bool(listed),
            INCOMPLETE: priceable and not read['positions_complete'],
            NOT_LISTED: priceable and read['positions_complete'] and bool(read['positions']) and not listed,
        }[why], 'premise: this is why there is no plan'

        orders = copy.deepcopy(broker.orders)
        placed, tracked = len(broker.protective_calls), held['protective_order_id']
        harness.manage()
        after_one_pass = said(heard)
        harness.manage()
        harness.manage()

        # Which line, and once.
        assert after_one_pass == due
        assert said(heard) == due, 'a second and a third pass said it again'
        # Nothing is cancelled, placed or re-sized: every order is as it was, whatever was said.
        assert broker.orders == orders
        assert broker.cancel_calls == [] and len(broker.protective_calls) == placed
        still = harness.holding(OWNER, conid)
        assert (still['quantity'], still['protective_order_id']) == (held['quantity'], tracked)
        assert harness.retirements == [] and broker.violations == []


# ---------------------------------------------------------------------------
# What the line says.
# ---------------------------------------------------------------------------

def test_the_line_names_what_is_covered_what_is_held_why_and_which_order():
    """Written out once in full, so that a change of wording is a change of this test."""
    with executor_under('8') as (harness, heard):
        stop = stack_with_a_stop_for_its_first_lot(harness, add=60)
        harness.manage()
        assert stop['orderId'] == 501
        assert said(heard) == [(logging.ERROR, (
            'auto-executor: the protective stop of orb_alpha conId 1111 covers 140.0 of 200.0 held and cannot '
            'be re-sized: no stop price strictly between 0 and the entry cost 100.0 exists at a stop distance '
            'of 100.0% (MMR_PROTECTIVE_STOP_PCT); working stop order(s) 501 left as they are'))]
        # It is never the line of a holding WITHOUT a stop: that one would be false here.
        assert heard.reports() == [] and not any('has no broker-side' in line for line in heard.loud())


def test_a_stop_one_share_short_is_a_shortfall():
    """4 of 5 at an ordinary price (the review's own case of the handed-back state)."""
    with executor_under('8', 10.0) as (harness, heard):
        stop = stack_with_a_stop_for_its_first_lot(harness, first=4, add=1)
        harness.manage()
        assert (stop['totalQuantity'], stop['auxPrice']) == (4, 9.2)
        assert said(heard) == [(logging.ERROR, coverage_line(OWNER, ALPHA.conid, 4.0, 5.0, 10.0, '100',
                                                             stop['orderId']))]
        assert harness.broker.working_stops(OWNER, ALPHA.conid) == [stop] and harness.broker.cancel_calls == []


def test_a_position_the_broker_cannot_show_does_not_silence_a_price_that_is_reason_enough():
    """Both at once: the position read is incomplete AND no price fits. The second is a
    reason by itself - it does not pass when the read comes back - so it is said, as the
    line of a holding without a stop is in the same pair of circumstances."""
    with executor_under('8') as (harness, heard):
        stop = stack_with_a_stop_for_its_first_lot(harness)
        harness.broker.snapshot_fault = 'positions_incomplete'
        harness.restart()                                   # a process that has said nothing yet
        for _ in range(2):
            harness.manage()
        assert said(heard) == [(logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 280.0, 100.0, '100',
                                                             stop['orderId']))] * 2
    with executor_under('100') as (harness, heard):
        the_position_read_turns_incomplete_behind_the_entry(harness.broker)     # was set before the buy (D68)
        open_holding(harness)
        harness.manage()
        assert said(heard) == [(logging.WARNING, report_line(OWNER, ALPHA.conid, 100.0, '100'))]


# ---------------------------------------------------------------------------
# Once per (strategy, instrument, holding, stop distance, covered, held) per process.
# ---------------------------------------------------------------------------

def test_each_holding_is_told_for_itself():
    """Two strategies in one instrument and one strategy in two: three stops, three lines,
    each with its own strategy, instrument, quantities, entry cost and order."""
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        open_holding(harness, OWNER, ALPHA, pyramid_max_adds=1)
        open_holding(harness, OTHER, ALPHA, quantity=30, pyramid_max_adds=1)
        open_holding(harness, OWNER, BRAVO, quantity=20, pyramid_max_adds=1)
        stops = {key: broker.working_stops(*key)[0]['orderId']
                 for key in ((OWNER, ALPHA.conid), (OTHER, ALPHA.conid), (OWNER, BRAVO.conid))}
        os.environ[PCT] = '100'                             # restored by the harness
        harness.clock.advance(5)
        harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)
        harness.buy(OTHER, ALPHA.conid, 10, pyramid_max_adds=1)
        harness.buy(OWNER, BRAVO.conid, 5, pyramid_max_adds=1)
        for _ in range(2):
            harness.manage()
        assert sorted(said(heard)) == sorted([
            (logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 280.0, 100.0, '100', stops[OWNER, ALPHA.conid])),
            (logging.ERROR, coverage_line(OTHER, ALPHA.conid, 30.0, 40.0, 100.0, '100', stops[OTHER, ALPHA.conid])),
            (logging.ERROR, coverage_line(OWNER, BRAVO.conid, 20.0, 25.0, BRAVO.price, '100',
                                          stops[OWNER, BRAVO.conid]))])
        assert broker.cancel_calls == [] and len(broker.protective_calls) == 3 and broker.violations == []


def test_the_next_holding_is_told_again_and_the_sell_between_them_cancels_the_stop_and_closes_as_before():
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        stop = stack_with_a_stop_for_its_first_lot(harness)
        first = harness.holding(OWNER, ALPHA.conid)
        harness.manage()
        harness.clock.advance(60)
        harness.sell(OWNER, ALPHA.conid)
        sold, = broker.placed(owner=OWNER, action='SELL', kinds=('close',))
        assert (sold['orderType'], sold['totalQuantity'], sold['status']) == ('MKT', 280, 'Filled')
        assert broker.cancel_calls == [stop['orderId']] and harness.holding(OWNER, ALPHA.conid) is None

        os.environ[PCT] = '8'
        harness.clock.advance(60)
        again = stack_with_a_stop_for_its_first_lot(harness)
        for _ in range(2):
            harness.manage()

        second = harness.holding(OWNER, ALPHA.conid)
        assert second['ownership_epoch'] != first['ownership_epoch'] and again['orderId'] != stop['orderId']
        assert said(heard) == [
            (logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 280.0, 100.0, '100', stop['orderId'])),
            (logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 280.0, 100.0, '100', again['orderId']))]
        assert broker.working_stops(OWNER, ALPHA.conid) == [again] and broker.violations == []


def test_a_restarted_service_tells_it_again():
    """Once per PROCESS: each session writes its own log files, and the one that is running
    must carry the line."""
    with executor_under('8') as (harness, heard):
        stop = stack_with_a_stop_for_its_first_lot(harness)
        harness.manage()
        harness.restart()
        for _ in range(2):
            harness.manage()
        assert said(heard) == [(logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 280.0, 100.0, '100',
                                                             stop['orderId']))] * 2
        assert harness.broker.working_stops(OWNER, ALPHA.conid) == [stop] and harness.broker.cancel_calls == []


def test_a_changed_distance_is_told_anew_and_one_that_can_be_priced_re_sizes_the_stop_without_a_word():
    """Every pass still retries: the report is not a state. Under a percentage that can be
    priced again the stop is cancelled and placed for the whole stack, as it always was."""
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        stop = stack_with_a_stop_for_its_first_lot(harness)
        harness.manage()
        os.environ[PCT] = '150'                             # restored by the harness
        for _ in range(2):
            harness.manage()
        told = [(logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 280.0, 100.0, pct, stop['orderId']))
                for pct in ('100', '150')]
        assert said(heard) == told
        assert broker.working_stops(OWNER, ALPHA.conid) == [stop] and broker.cancel_calls == []

        os.environ[PCT] = '8'
        for _ in range(2):
            harness.manage()

        whole, = broker.working_stops(OWNER, ALPHA.conid)
        assert (whole['totalQuantity'], whole['auxPrice']) == (280, 92.0) and whole['orderId'] != stop['orderId']
        assert broker.cancel_calls == [stop['orderId']] and len(broker.protective_calls) == 2
        assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] == whole['orderId']
        assert said(heard) == told and broker.violations == []


def test_a_stack_that_grows_again_and_a_second_stop_beside_the_first_are_each_told():
    """What is held changes and what is covered does not; then the other way round. Each is
    another fact about the same holding, and each is said once."""
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        open_holding(harness, pyramid_max_adds=2)
        stop, = broker.working_stops(OWNER, ALPHA.conid)
        os.environ[PCT] = '100'                             # restored by the harness
        for _ in range(2):
            harness.clock.advance(5)
            harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=2)
            harness.manage()
        beside = broker.stop_placed_elsewhere(OWNER, ALPHA.conid, 60, 92.0)
        for _ in range(2):
            harness.manage()
        assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 420 and covered_by(broker) == 200
        assert said(heard) == [
            (logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 280.0, 100.0, '100', stop['orderId'])),
            (logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 420.0, 100.0, '100', stop['orderId'])),
            (logging.ERROR, coverage_line(OWNER, ALPHA.conid, 200.0, 420.0, 100.0, '100', stop['orderId'], beside))]
        assert broker.cancel_calls == [] and len(broker.protective_calls) == 1 and broker.violations == []


def test_a_stop_that_trades_is_told_with_what_it_covers_now_and_when_it_is_gone_the_holding_has_none():
    """Covered and held are part of what is said once: 50 of the stop's 140 trade, and it
    covers 90 of 230. When the rest has traded no stop is working, none can be placed, and
    that is the other line (BUG-54's), as for any holding without a stop."""
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        stop = stack_with_a_stop_for_its_first_lot(harness)
        harness.manage()
        harness.clock.advance(3600)
        broker.fill(stop['orderId'], 50, price=92.0)
        for _ in range(2):
            harness.manage()
        assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 230 and broker.remainder(stop) == 90
        told = [(logging.ERROR, coverage_line(OWNER, ALPHA.conid, covered, held, 100.0, '100', stop['orderId']))
                for covered, held in ((140.0, 280.0), (90.0, 230.0))]
        assert said(heard) == told and broker.cancel_calls == []

        broker.fill(stop['orderId'], price=92.0)
        for _ in range(2):
            harness.manage()

        assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.working_stops(OWNER, ALPHA.conid) == []
        assert said(heard)[:2] == told and said(heard)[2:] == [
            (logging.WARNING, f'auto-executor: PROTECTIVE STOP FILLED for {OWNER} conId {ALPHA.conid} - '
                              f'sold 140 at avg 92.0000'),
            (logging.WARNING, report_line(OWNER, ALPHA.conid, 100.0, '100'))]
        assert broker.cancel_calls == [] and len(broker.protective_calls) == 1 and broker.violations == []


# ---------------------------------------------------------------------------
# "Held" is the quantity attributed to the holding.
# ---------------------------------------------------------------------------

def test_held_is_what_the_holding_is_attributed_also_when_the_account_holds_less():
    """Half of a stack of 280 is sold outside MMR while a stop can still be priced: the stop
    is re-sized to the 140 the account holds, as always. Under a percentage that cannot be
    priced that stop covers 140 of the 280 the holding is attributed, and that is what is
    said - the line is about the holding, and so is its "held"."""
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        open_holding(harness, pyramid_max_adds=1)
        harness.clock.advance(5)
        harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)
        harness.clock.advance(3600)
        broker.external_sell(ALPHA.conid, 140)
        harness.manage()
        stop, = broker.working_stops(OWNER, ALPHA.conid)
        assert stop['totalQuantity'] == 140 and broker.position(ALPHA.conid) == 140
        assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 280 and said(heard) == []
        cancelled = list(broker.cancel_calls)

        os.environ[PCT] = '100'                             # restored by the harness
        for _ in range(3):
            harness.manage()

        assert said(heard) == [(logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 280.0, 100.0, '100',
                                                             stop['orderId']))]
        assert broker.working_stops(OWNER, ALPHA.conid) == [stop] and broker.cancel_calls == cancelled


def test_today_a_stop_for_the_whole_holding_is_not_told_when_the_account_holds_less_than_it_covers():
    """TODAY'S behaviour, which this unit leaves as it found it: it is not the state the
    owner's decision 60 names, and what should happen there (leave the stop, cut it, cancel
    it; say what) is the owner's to state and is not decided.

    140 bought and their stop placed; the percentage then cannot be priced; 100 shares are
    sold outside MMR. The stop still covers all 140 the holding is attributed - there is no
    "covered vs held" of the HOLDING to name - while the account holds 40. With a plan the
    executor would cut the stop to 40; without one it returns before it compares sizes. The
    stop is left as it is and nothing is said, before this unit and after it.
    """
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        open_holding(harness)
        stop, = broker.working_stops(OWNER, ALPHA.conid)
        os.environ[PCT] = '100'                             # restored by the harness
        harness.clock.advance(3600)
        broker.external_sell(ALPHA.conid, 100)
        for _ in range(3):
            harness.manage()
        assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 40
        assert broker.working_stops(OWNER, ALPHA.conid) == [stop] and broker.remainder(stop) == 140
        assert broker.cancel_calls == [] and len(broker.protective_calls) == 1
        assert said(heard) == []


# ---------------------------------------------------------------------------
# The rule itself, asked of a bare executor: the two guards, the coverage sum, the key.
# ---------------------------------------------------------------------------

STACK = {'quantity': 280.0, 'avg_cost': 100.0, 'cost_evaluable': True, 'ownership_epoch': 'one-holding'}
STOP = {'orderId': 501, 'totalQuantity': 140.0, 'filled': 0.0}


@pytest.fixture
def bare(monkeypatch):
    """An executor with no state of its own, as the tests that drive one method build it:
    the report needs none. Under 100%, where nothing can be priced."""
    monkeypatch.setenv(PCT, '100')
    executor = AutoExecutor.__new__(AutoExecutor)
    with listening() as heard:
        yield executor, heard


def _line(covered, held, *orders, cost=100.0, pct='100', strategy=OWNER, conid=ALPHA.conid):
    return (logging.ERROR, coverage_line(strategy, conid, covered, held, cost, pct, *orders))


@pytest.mark.parametrize('own, covered, orders', [
    ([STOP], 140.0, [501]),
    ([dict(STOP, filled=None)], 140.0, [501]),                              # nothing reported filled yet
    ([{'orderId': 501, 'totalQuantity': 140.0}], 140.0, [501]),             # a row that states no fill
    ([dict(STOP, filled=50.0)], 90.0, [501]),                               # what is left of a stop that traded
    ([STOP, {'orderId': 502, 'totalQuantity': 60.0, 'filled': 0.0}], 200.0, [501, 502]),
    ([STOP, {'orderId': 502, 'totalQuantity': 100.0, 'filled': 120.0}], 140.0, [501, 502]),    # never below zero
    ([STOP, {'orderId': 502, 'totalQuantity': 0.5, 'filled': 0.0}], 140.5, [501, 502]),
    ([STOP, {'orderId': 502}], 140.0, [501, 502]),                          # a row that states no quantity
    ([{'orderId': 501, 'totalQuantity': 420.0, 'filled': 0.0}], 420.0, [501]),                 # more than is held
    ([{'orderId': 501, 'totalQuantity': 279.0, 'filled': 0.0}], 279.0, [501]),                 # one share short
], ids=['one-stop', 'fill-not-reported', 'no-fill-field', 'part-filled', 'two-stops', 'over-filled-row',
        'half-a-share', 'no-quantity-field', 'more-than-held', 'one-share-short'])
def test_what_is_covered_is_what_is_left_of_every_working_stop_of_the_holding(bare, own, covered, orders):
    executor, heard = bare
    executor._warn_stop_cannot_be_resized(OWNER, ALPHA.conid, STACK, own)
    assert said(heard) == [_line(covered, 280.0, *orders)]


@pytest.mark.parametrize('own', [
    [dict(STOP, totalQuantity=280.0)],
    [STOP, dict(STOP, orderId=502)],
    [dict(STOP, totalQuantity=300.0, filled=20.0)],
    [dict(STOP, totalQuantity=280.0), {'orderId': 502, 'totalQuantity': 100.0, 'filled': 120.0}],
    [dict(STOP, totalQuantity=280.0), {'orderId': 502}],
    [dict(STOP, totalQuantity=280.0, filled=None)],
], ids=['one-stop', 'two-halves', 'what-is-left', 'beside-an-over-filled-row', 'beside-a-row-without-quantity',
        'fill-not-reported'])
def test_stops_that_cover_the_whole_holding_are_not_told(bare, own):
    executor, heard = bare
    executor._warn_stop_cannot_be_resized(OWNER, ALPHA.conid, STACK, own)
    assert said(heard) == []


def test_the_tolerance_is_the_one_the_re_size_itself_uses(bare):
    """``_ensure_protective`` re-sizes a stop whose coverage is not within 1e-9 of the plan;
    the report draws the line in the same place."""
    executor, heard = bare
    for quantity in (280.0 + 5e-10, 280.0 - 5e-10):
        executor._warn_stop_cannot_be_resized(OWNER, ALPHA.conid, STACK, [dict(STOP, totalQuantity=quantity)])
    assert said(heard) == []
    speck = dict(STACK, quantity=1e-9)
    executor._warn_stop_cannot_be_resized(OWNER, ALPHA.conid, speck, [dict(STOP, totalQuantity=0.0)])
    assert said(heard) == [_line(0.0, 1e-9, 501)]


@pytest.mark.parametrize('holding', [
    {key: value for key, value in STACK.items() if key != 'cost_evaluable'},
    dict(STACK, cost_evaluable=False),
    dict(STACK, cost_evaluable=None),
    dict(STACK, cost_evaluable=False, avg_cost=None),
], ids=['does-not-say', 'says-no', 'says-nothing', 'no-cost'])
def test_a_holding_that_does_not_say_its_cost_is_known_is_not_told(bare, holding):
    """An unknown cost is the existing notice's to report; "the entry cost no stop fits
    under" is never said of a cost nobody vouches for."""
    executor, heard = bare
    executor._warn_stop_cannot_be_resized(OWNER, ALPHA.conid, holding, [STOP])
    assert said(heard) == []


@pytest.mark.parametrize('pct, cost, told', [
    ('8', 100.0, False), ('99', 100.0, False), ('8', 0.02, False),
    ('100', 100.0, True), ('150', 100.0, True), ('8', 0.0101, True), ('99.999', 100.0, True),
], ids=['default', 'ninety-nine-percent', 'two-cent-entry',
        'hundred-percent', 'above-hundred-percent', 'sub-cent-stop', 'a-thousandth-short'])
def test_a_stop_that_could_be_planned_at_this_distance_is_not_told(bare, monkeypatch, pct, cost, told):
    """The plan is asked again with the attributed quantity standing in for the broker's. With
    a price that can be planned the None the caller saw came from the position read, which
    passes by itself: the stop is re-sized as soon as the position can be read."""
    executor, heard = bare
    monkeypatch.setenv(PCT, pct)
    assert (protective_stop_plan(280.0, 280.0, cost, float(pct)) is None) is told, 'premise'
    executor._warn_stop_cannot_be_resized(OWNER, ALPHA.conid, dict(STACK, avg_cost=cost), [STOP])
    assert said(heard) == ([_line(140.0, 280.0, 501, cost=cost, pct=pct)] if told else [])


def test_it_is_said_once_for_the_same_facts_and_again_when_any_one_of_them_is_another(bare, monkeypatch):
    """(strategy, instrument, holding, stop distance, covered, held): six facts, and a line
    for every combination that has not been said. The order number is not one of them."""
    executor, heard = bare
    legacy = dict(STACK, ownership_epoch=None)              # a holding from before ownership epochs

    def tell(strategy=OWNER, conid=ALPHA.conid, holding=legacy, own=(STOP,)):
        executor._warn_stop_cannot_be_resized(strategy, conid, holding, list(own))

    tell()
    tell()
    tell(own=[dict(STOP, orderId=777)])                     # the same facts under another order number
    assert said(heard) == [_line(140.0, 280.0, 501)]

    tell(strategy=OTHER)
    tell(conid=BRAVO.conid)
    tell(holding=STACK)
    monkeypatch.setenv(PCT, '150')
    tell()
    monkeypatch.setenv(PCT, '100')
    tell(own=[dict(STOP, filled=50.0)])
    tell(holding=dict(legacy, quantity=420.0))
    another = [_line(140.0, 280.0, 501, strategy=OTHER), _line(140.0, 280.0, 501, conid=BRAVO.conid),
               _line(140.0, 280.0, 501), _line(140.0, 280.0, 501, pct='150'),
               _line(90.0, 280.0, 501), _line(140.0, 420.0, 501)]
    assert said(heard)[1:] == another

    for again in (tell, lambda: tell(strategy=OTHER), lambda: tell(conid=BRAVO.conid), lambda: tell(holding=STACK),
                  lambda: tell(own=[dict(STOP, filled=50.0)]), lambda: tell(holding=dict(legacy, quantity=420.0))):
        again()
    assert len(said(heard)) == 7, 'a fact already said was said again'
