"""A disaster stop that cannot be priced is REPORTED (BUG-54): what the executor says, and when.

Every attributed holding gets a GTC stop ``MMR_PROTECTIVE_STOP_PCT`` below its entry; it is
the only protection that survives a dead feed. When no cent price lies strictly between zero
and the entry at that distance (a percentage of 100 or more; an entry of about a cent) the
pure plan answers None and the executor places nothing - correctly - and, until this was
fixed, said nothing: the holding sat without its stop and no line at INFO or above showed it.

Held here, against a REAL AutoExecutor (temporary DuckDB, SQLite intent journal, its own
queue and worker dispatch) over the model broker of tests/executor_model_broker.py:

* one WARNING per holding per process, naming the strategy, the instrument, the entry cost
  and the percentage - and it is the only thing said at WARNING or above;
* nothing when a stop is placed;
* nothing when the plan is missing for a reason that passes by itself: the broker does not
  list the position yet, or the owned fill has no price yet (which has a notice of its own);
* nothing about a holding that does not say its cost is known;
* nothing at percentage 0, the documented off switch;
* never "the holding has no stop" beside a stop of that holding that is still working;
* still nothing is placed, every pass retries, and a percentage that can be priced places
  the stop on the next pass.

That the report changes nothing an exit does is tests/test_executor_unpriceable_stop_exits.py.
What is said of a stop that IS still working and covers another quantity than its holding
(the owner's decision 60) is tests/test_executor_stop_coverage_report.py.
"""
import contextlib
import logging
import os

import pytest
from hypothesis import HealthCheck, Phase, given, settings, strategies as st

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.protective_stop import protective_stop_plan

OWNER = 'orb_alpha'
OTHER = 'vwap_bravo'


class Heard(logging.Handler):
    """Every record the executor's own logger emits, kept as (level, message)."""

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append((record.levelno, record.getMessage()))

    def loud(self):
        """Every line at WARNING or above, whatever it is about."""
        return [message for level, message in self.records if level >= logging.WARNING]

    def reports(self):
        return [message for message in self.loud() if 'NO protective stop' in message]


@contextlib.contextmanager
def listening():
    heard = Heard()
    executor_log = auto_executor_module.logging
    executor_log.addHandler(heard)
    try:
        yield heard
    finally:
        executor_log.removeHandler(heard)


@contextlib.contextmanager
def executor_under(pct, price=ALPHA.price):
    """A real executor under a stop percentage, ALPHA trading at ``price``, and what it logs."""
    with listening() as heard, ExecutorHarness(protective_pct=pct, quiet=False) as harness:
        harness.broker.instruments[ALPHA.conid] = ALPHA._replace(price=price)
        yield harness, heard


def report_line(strategy, conid, cost, pct):
    """The line, written out: who, which instrument, the entry cost, the percentage, what it means."""
    return (f'auto-executor: NO protective stop can be placed for {strategy} conId {conid}: no stop price '
            f'strictly between 0 and the entry cost {cost!r} exists at a stop distance of {float(pct)!r}% '
            f'(MMR_PROTECTIVE_STOP_PCT); the holding has no broker-side disaster stop')


def coverage_line(strategy, conid, covered, held, cost, pct, *orders):
    """The other line (decision 60), written out: a stop that is still working, what it covers
    of what is held, why it cannot be re-sized, and which order(s) it is."""
    return (f'auto-executor: the protective stop of {strategy} conId {conid} covers {covered!r} of {held!r} '
            f'held and cannot be re-sized: no stop price strictly between 0 and the entry cost {cost!r} exists '
            f'at a stop distance of {float(pct)!r}% (MMR_PROTECTIVE_STOP_PCT); working stop order(s) '
            f"{', '.join(str(order) for order in orders)} left as they are")


def open_holding(harness, strategy=OWNER, instrument=ALPHA, quantity=140, **fields):
    harness.buy(strategy, instrument.conid, quantity, **fields)
    held = harness.holding(strategy, instrument.conid)
    assert held is not None and held['quantity'] == quantity and held['cost_evaluable'], held
    return held


UNPRICEABLE = [('100', 100.0), ('150', 100.0), ('8', 0.0101), ('99.999', 100.0)]


@pytest.mark.parametrize('pct, cost', UNPRICEABLE,
                         ids=['hundred-percent', 'above-hundred-percent', 'sub-cent-stop', 'a-thousandth-short'])
def test_a_stop_that_cannot_be_priced_is_reported_once_and_nothing_is_placed(pct, cost):
    assert protective_stop_plan(140, 140, cost, float(pct)) is None, 'premise: the price alone has no plan'
    with executor_under(pct, cost) as (harness, heard):
        held = open_holding(harness)
        harness.manage()
        after_the_first_pass = heard.loud()
        harness.manage()
        harness.manage()
        broker = harness.broker
        assert held['avg_cost'] == cost
        assert any('OPENED' in message for _level, message in heard.records), 'premise: the executor is heard'
        # One line, and it is the only thing the executor has to say at WARNING or above.
        assert after_the_first_pass == [report_line(OWNER, ALPHA.conid, cost, pct)]
        assert heard.loud() == after_the_first_pass, 'a second and a third pass said it again'
        # Still nothing is placed, tracked, cancelled or retired: the holding is as it was.
        assert broker.protective_calls == [] and broker.cancel_calls == []
        assert broker.placed(owner=OWNER, action='SELL') == []
        still = harness.holding(OWNER, ALPHA.conid)
        assert still['quantity'] == 140 and still['protective_order_id'] is None
        assert harness.intents(kind='PROTECTIVE') == [] and harness.retirements == []
        assert broker.position(ALPHA.conid) == 140 and broker.violations == []


@pytest.mark.parametrize('pct, cost, stop_price', [('8', 100.0, 92.0), ('99', 100.0, 1.0), ('8', 0.02, 0.01)],
                         ids=['default', 'ninety-nine-percent', 'two-cent-entry'])
def test_a_stop_that_can_be_priced_is_placed_and_nothing_is_reported(pct, cost, stop_price):
    with executor_under(pct, cost) as (harness, heard):
        open_holding(harness)
        for _ in range(3):
            harness.manage()
        stop, = harness.broker.working_stops(OWNER, ALPHA.conid)
        assert (stop['orderType'], stop['totalQuantity'], stop['auxPrice']) == ('STP', 140, stop_price)
        assert len(harness.broker.protective_calls) == 1
        assert heard.loud() == []


# No shrinking, as for the property this one sharpens (tests/test_executor_holding_scenarios.py,
# "a holding has a stop or says why"): the smallest failing example says nothing the first does
# not, and would cost every mutant that reaches the executor.
@settings(max_examples=16, derandomize=True, deadline=None, database=None, phases=[Phase.generate],
          suppress_health_check=[HealthCheck.too_slow])
@given(pct=st.one_of(st.integers(1, 250), st.sampled_from([1e-20, 0.5, 99.5, 99.999])).map(str),
       cost=st.sampled_from([0.0101, 0.011, 0.02, 0.05, 1.37, 37.25, 100.0, 4810.5]))
def test_for_any_percentage_and_entry_cost_a_holding_has_its_stop_or_its_report_and_never_both(pct, cost):
    """Which of the two it is, is the pure plan's to say (tests/invariants/test_protective_stop.py
    holds the plan itself): its stop, at its price, for the whole holding - or the one line."""
    plan = protective_stop_plan(140, 140, cost, float(pct))
    with executor_under(pct, cost) as (harness, heard):
        open_holding(harness)
        for _ in range(2):
            harness.manage()
        stops = [(stop['orderType'], stop['totalQuantity'], stop['auxPrice'])
                 for stop in harness.broker.working_stops(OWNER, ALPHA.conid)]
        if plan is None:
            assert stops == [] and heard.loud() == [report_line(OWNER, ALPHA.conid, cost, pct)], (pct, cost)
        else:
            assert stops == [('STP', 140, plan.stop_price)] and heard.loud() == [], (pct, cost)
        assert harness.broker.violations == []


def test_nothing_is_reported_while_the_broker_does_not_list_the_position_yet():
    """The plan is None here too - the position report trails the fill (2026-12-09) - but that
    passes by itself, and a line saying no stop CAN be placed would be false: one is placed as
    soon as the report arrives."""
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        broker.hold_manual(BRAVO.conid, 5)      # the account's book is not empty...
        broker.report_lag = True                # ...and this fill's position report trails it
        open_holding(harness)
        harness.manage()
        harness.clock.advance(30)
        harness.manage()
        assert [row['conId'] for row in broker.position_rows()] == [BRAVO.conid], 'premise: not listed yet'
        assert broker.protective_calls == [] and heard.loud() == []

        broker.deliver_position_reports()
        harness.manage()

        stop, = broker.working_stops(OWNER, ALPHA.conid)
        assert (stop['totalQuantity'], stop['auxPrice']) == (140, 92.0) and heard.loud() == []


def test_a_fill_without_a_price_is_reported_by_its_own_notice_only():
    """No owned cost, no stop: that is the existing notice's to say ("owned fill price
    unavailable ... protective repair deferred"), and it mends itself when the price arrives.
    At 100% the stop could not be priced either - which nobody can know before there is a cost."""
    with executor_under('100', 0.0) as (harness, heard):     # the fill is reported at price 0: no price
        harness.buy(OWNER, ALPHA.conid, 140)
        for _ in range(3):
            harness.manage()
        held = harness.holding(OWNER, ALPHA.conid)
        assert held['quantity'] == 140 and held['cost_evaluable'] is False and held['avg_cost'] is None
        assert heard.loud() == [
            f'auto-executor: owned fill price unavailable for {OWNER} conId {ALPHA.conid}; protective repair '
            f"deferred for holding {held['ownership_epoch']} ({held['cost_unavailable_reason']})"]
        assert harness.broker.protective_calls == []


def test_a_holding_that_does_not_say_its_cost_is_known_is_not_reported(monkeypatch):
    """As the existing notice reads a holding: a cost nobody vouches for is unknown, and an
    unknown cost is never reported as "the entry cost no stop fits under". Asked of a bare
    executor, as the tests that drive one method are: the report needs no state of its own."""
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    executor = AutoExecutor.__new__(AutoExecutor)
    with listening() as heard:
        executor._warn_stop_unpriceable(OWNER, ALPHA.conid, {'quantity': 140.0, 'avg_cost': 0.01})
        assert heard.loud() == []
        vouched = {'quantity': 140.0, 'avg_cost': 0.01, 'cost_evaluable': True, 'ownership_epoch': 'one-holding'}
        executor._warn_stop_unpriceable(OWNER, ALPHA.conid, vouched)
        executor._warn_stop_unpriceable(OWNER, ALPHA.conid, vouched)
        assert heard.loud() == [report_line(OWNER, ALPHA.conid, 0.01, '8')]


def test_nothing_is_said_when_disaster_stops_are_switched_off():
    """``MMR_PROTECTIVE_STOP_PCT=0`` is the documented off switch: no stop is wanted, so none is missing."""
    with executor_under('0', 0.0101) as (harness, heard):
        open_holding(harness)
        for _ in range(3):
            harness.manage()
        assert heard.loud() == [] and harness.broker.protective_calls == []


def test_each_holding_is_reported_for_itself():
    """Two strategies in one instrument and one strategy in two: three holdings, three lines,
    each with its own strategy, instrument and entry cost."""
    with executor_under('100') as (harness, heard):
        open_holding(harness, OWNER, ALPHA)
        open_holding(harness, OTHER, ALPHA)
        open_holding(harness, OWNER, BRAVO)
        for _ in range(2):
            harness.manage()
        assert sorted(heard.loud()) == sorted([
            report_line(OWNER, ALPHA.conid, ALPHA.price, '100'),
            report_line(OTHER, ALPHA.conid, ALPHA.price, '100'),
            report_line(OWNER, BRAVO.conid, BRAVO.price, '100')])
        assert harness.broker.protective_calls == [] and harness.broker.violations == []


def test_the_next_holding_is_reported_again_and_the_sell_between_them_closes_as_before():
    with executor_under('100') as (harness, heard):
        broker = harness.broker
        first = open_holding(harness)
        harness.manage()
        harness.clock.advance(60)
        harness.sell(OWNER, ALPHA.conid)
        sold, = broker.placed(owner=OWNER, action='SELL')
        assert (sold['orderType'], sold['totalQuantity'], sold['status']) == ('MKT', 140, 'Filled')
        assert broker.fact(sold)['kind'] == 'close' and broker.cancel_calls == []
        assert harness.holding(OWNER, ALPHA.conid) is None and broker.position(ALPHA.conid) == 0
        assert heard.loud() == [report_line(OWNER, ALPHA.conid, 100.0, '100')]

        harness.clock.advance(60)
        second = open_holding(harness)
        for _ in range(2):
            harness.manage()

        assert second['ownership_epoch'] != first['ownership_epoch']
        assert heard.loud() == [report_line(OWNER, ALPHA.conid, 100.0, '100')] * 2
        assert [row[2] for row in harness.rows()] == ['CLOSED', 'OPEN'] and broker.violations == []


def test_a_restarted_service_reports_the_holding_again():
    """Once per holding per PROCESS: each session writes its own log files, and the one that is
    running must carry the line."""
    with executor_under('150') as (harness, heard):
        open_holding(harness)
        harness.manage()
        harness.restart()
        for _ in range(2):
            harness.manage()
        assert heard.loud() == [report_line(OWNER, ALPHA.conid, 100.0, '150')] * 2
        assert harness.broker.protective_calls == [] and harness.holding(OWNER, ALPHA.conid)['quantity'] == 140


def test_every_pass_still_retries_a_changed_percentage_is_reported_anew_and_a_usable_one_places_the_stop():
    with executor_under('100') as (harness, heard):
        open_holding(harness)
        harness.manage()
        os.environ['MMR_PROTECTIVE_STOP_PCT'] = '150'       # restored by the harness
        for _ in range(2):
            harness.manage()
        assert heard.loud() == [report_line(OWNER, ALPHA.conid, 100.0, '100'),
                                report_line(OWNER, ALPHA.conid, 100.0, '150')]
        assert harness.broker.protective_calls == []

        os.environ['MMR_PROTECTIVE_STOP_PCT'] = '8'
        harness.manage()

        stop, = harness.broker.working_stops(OWNER, ALPHA.conid)
        assert (stop['totalQuantity'], stop['auxPrice']) == (140, 92.0)
        assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] == stop['orderId']
        assert len(heard.loud()) == 2


def test_an_add_that_moves_the_average_to_an_unpriceable_cost_while_the_stop_is_resized_is_reported():
    """The second place the plan can come back empty: after the old stop has been cancelled.

    140 bought at 1.1 cents; the stop sits at 1 cent. A pyramid add is working at 1.0 cent and
    10 of it have traded, so the stop must grow: the executor cancels it to place one for 150.
    While that cancel is on its way the rest of the add trades. The stack is now 280 at 1.05
    cents, 8% below that is under a cent, and no stop can be placed for it - the old one is
    gone (that hand-over has always been unprotected for a moment; here it stays so)."""
    with executor_under('8', 0.011) as (harness, heard):
        broker = harness.broker
        open_holding(harness, pyramid_max_adds=1)
        stop, = broker.working_stops(OWNER, ALPHA.conid)
        assert (stop['totalQuantity'], stop['auxPrice']) == (140, 0.01)
        broker.instruments[ALPHA.conid] = ALPHA._replace(price=0.010)
        broker.fill_next = 0                                # the add is accepted and rests
        harness.clock.advance(60)
        harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)
        broker.fill_next = None
        add, = broker.working(owner=OWNER, conid=ALPHA.conid, action='BUY')
        broker.fill(add['orderId'], 10)
        cancel = broker.cancel

        def the_rest_of_the_add_trades_while_the_stop_is_cancelled(order_id):
            reply = cancel(order_id)
            broker.fill(add['orderId'])
            return reply

        broker.cancel = the_rest_of_the_add_trades_while_the_stop_is_cancelled
        assert heard.loud() == [] and broker.working_stops(OWNER, ALPHA.conid) == [stop]

        harness.manage()

        held = harness.holding(OWNER, ALPHA.conid)
        assert held['quantity'] == 280 and held['cost_evaluable'] and held['avg_cost'] == pytest.approx(0.0105)
        assert protective_stop_plan(280, 280, held['avg_cost'], 8.0) is None
        assert broker.cancel_calls == [stop['orderId']] and broker.working_stops(OWNER, ALPHA.conid) == []
        assert len(broker.protective_calls) == 1, 'a stop was placed although none can be priced'
        assert heard.loud() == [report_line(OWNER, ALPHA.conid, held['avg_cost'], '8')]

        for _ in range(2):
            harness.manage()
        assert len(heard.loud()) == 1 and len(broker.protective_calls) == 1 and broker.violations == []


def _said_to_have_no_stop(heard):
    return [line for line in heard.loud() if 'has no broker-side disaster stop' in line]


def test_a_holding_whose_stop_is_still_working_is_never_told_it_has_none():
    """The stop was placed under a percentage that could be priced; the service now runs under
    one that cannot (a restart with a changed setting). The plan is None, the executor leaves
    that stop as it is, and "the holding has no broker-side disaster stop" would be false.
    When the stop is gone it is true, and it is said then."""
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        open_holding(harness)
        stop, = broker.working_stops(OWNER, ALPHA.conid)
        os.environ['MMR_PROTECTIVE_STOP_PCT'] = '100'       # restored by the harness
        for _ in range(3):
            harness.manage()
        assert broker.working_stops(OWNER, ALPHA.conid) == [stop] and broker.cancel_calls == []
        assert _said_to_have_no_stop(heard) == [], 'a working stop, and a line that says there is none'

        broker.broker_cancels(stop['orderId'])              # the broker ends the stop by itself
        for _ in range(3):
            harness.manage()

        assert heard.loud() == [report_line(OWNER, ALPHA.conid, 100.0, '100')]
        assert broker.working_stops(OWNER, ALPHA.conid) == [] and len(broker.protective_calls) == 1
        assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.violations == []


@pytest.mark.parametrize('covered', ['the whole holding'])
def test_today_a_working_stop_that_can_no_longer_be_planned_is_left_as_it_is_and_nothing_is_said(covered):
    """TODAY'S behaviour for a stop that still covers THE WHOLE holding. It was pinned because
    the intended one was the owner's to state, and it stays after the owner's decision 60
    (2026-12-13, "Report (ERROR naming covered vs held), leave the stop"): nothing is
    uncovered here, so there is no "covered vs held" to name.

    The holding has a working stop and the plan for it is None for the price: the percentage
    changed. The executor returns at once: the stop is neither cancelled nor re-sized, and no
    line is written - "the holding has no stop" would be false. (The stop that covers only
    part of its holding was this test's second case until decision 60; it is the next test.)
    """
    with executor_under('8', 100.0) as (harness, heard):
        broker = harness.broker
        open_holding(harness, pyramid_max_adds=1)
        stop, = broker.working_stops(OWNER, ALPHA.conid)
        os.environ['MMR_PROTECTIVE_STOP_PCT'] = '100'       # restored by the harness
        held_now, cost_now, pct_now = 140, 100.0, 100.0
        for _ in range(3):
            harness.manage()

        held = harness.holding(OWNER, ALPHA.conid)
        assert held['quantity'] == held_now and held['cost_evaluable'] and held['avg_cost'] == cost_now
        assert protective_stop_plan(held_now, held_now, held['avg_cost'], pct_now) is None, 'premise: no plan'
        assert broker.working_stops(OWNER, ALPHA.conid) == [stop] and broker.remainder(stop) == 140
        assert broker.cancel_calls == [] and len(broker.protective_calls) == 1
        assert heard.loud() == [] and broker.violations == []


def test_a_working_stop_that_covers_half_of_its_holding_is_left_as_it_is_and_one_error_names_140_covered_of_280_held():
    """Decision 60: "Report (ERROR naming covered vs held), leave the stop".

    A pyramid add at a lower price moved the average to where no cent price fits; the stop
    placed for the first lot still covers 140 of 280. As before the decision the executor
    returns at once and the stop is neither cancelled nor re-sized - nothing could be placed
    in its stead. What is new is that it SAYS so, once, at ERROR: how much of how much, why
    the stop cannot be re-sized, and which order it is. (Until then this was the second case
    of the today-pin above, and asserted that nothing is said.)
    tests/test_executor_stop_coverage_report.py holds the rule over every case.
    """
    with executor_under('8', 0.011) as (harness, heard):
        broker = harness.broker
        open_holding(harness, pyramid_max_adds=1)
        stop, = broker.working_stops(OWNER, ALPHA.conid)
        broker.instruments[ALPHA.conid] = ALPHA._replace(price=0.010)
        harness.clock.advance(60)
        harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)    # the add fills at once, at 1.0 cent
        held_now, cost_now, pct_now = 280, pytest.approx(0.0105), 8.0
        for _ in range(3):
            harness.manage()

        held = harness.holding(OWNER, ALPHA.conid)
        assert held['quantity'] == held_now and held['cost_evaluable'] and held['avg_cost'] == cost_now
        assert protective_stop_plan(held_now, held_now, held['avg_cost'], pct_now) is None, 'premise: no plan'
        assert broker.working_stops(OWNER, ALPHA.conid) == [stop] and broker.remainder(stop) == 140
        assert broker.cancel_calls == [] and len(broker.protective_calls) == 1
        assert [(level, line) for level, line in heard.records if level >= logging.WARNING] == [
            (logging.ERROR, coverage_line(OWNER, ALPHA.conid, 140.0, 280.0, held['avg_cost'], '8', stop['orderId']))]
        assert broker.violations == []
