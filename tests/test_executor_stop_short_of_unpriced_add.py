"""A stop that covers less than its holding because an add's fill has no price is SAID (BUG-267).

The state. 140 bought at 100 and their GTC stop for 140 placed at 92. A pyramid add of 140
fills, and the fill is reported without a price: 280 are held, the stack cannot be valued,
no stop can be planned, and the old stop - for the first lot only - is left as it is. That
is right (nothing could be placed in its stead). Until this unit the only line was the
notice "owned fill price unavailable ...; protective repair deferred", which reads as a
short delay of a repair and does not say that half the stack has no broker-side stop.

The owner's decision 60 (2026-12-13) is "report (ERROR naming covered against held), leave
the stop", and tests/test_executor_stop_coverage_report.py holds it for the reason "no
cent price fits". This file holds the same line for the reason "the owned cost is unknown".

WHEN it is said - the builder's choice, stated here and pinned below: NOT at the first
pass. Stop repair runs in the very work item that applied the add's fill, and a price
usually follows its fill within moments; an ERROR there would be written for a state that
mends itself before anybody could read the line. The ERROR is written once the SAME facts
(holding, what the stops cover, what is held) have stood for
``AutoExecutor.STOP_REPAIR_WAIT_REPORT_S`` (a minute), and then once. The existing WARNING
is written at the first pass, as before.

Held here, against a REAL AutoExecutor over the model broker of
tests/executor_model_broker.py:

* nothing but the existing WARNING inside the minute; one ERROR after it, naming what is
  covered, what is held, why the stop cannot be re-sized yet and which order it is; never
  a second one for the same facts;
* the stop is left exactly as it is: nothing cancelled, placed or re-sized;
* a price that arrives - inside the minute or after the ERROR - re-sizes the stop to the
  whole stack as it always did, and nothing more is said;
* no ERROR when the FIRST fill of a holding has no price: there is no stop to name;
* no ERROR for stops that cover the whole holding, or more than it (the oversized twin is
  the owner's decision 160 and is not built here).

That the report changes nothing an exit does is tests/test_c41_exits_reach_the_broker.py.
"""
import copy
import logging

import pytest

from executor_model_broker import ALPHA
from test_executor_stop_coverage_report import cost_line, covered_by, said
from test_executor_unpriceable_stop import OWNER, executor_under, listening, open_holding
from trader.strategy.auto_executor import AutoExecutor

MINUTE = AutoExecutor.STOP_REPAIR_WAIT_REPORT_S


def shortfall_line(strategy, conid, covered, held, reason, *orders):
    """The line, written out: the stop, what it covers of what is held, why it cannot be
    re-sized yet, and which order(s) it is."""
    return (f'auto-executor: the protective stop of {strategy} conId {conid} covers {covered!r} of {held!r} '
            f'held and cannot be re-sized yet: the owned fill price has been unavailable for more than '
            f'{MINUTE:g}s ({reason}), so no stop can be planned for the whole holding; working stop order(s) '
            f"{', '.join(str(order) for order in orders)} left as they are")


def an_add_without_a_price(harness, *, first=140, add=140):
    """140 at 100 with their stop at 92, then a pyramid add whose fill is reported at price 0.
    Returns (the first lot's stop, the add's order row at the broker)."""
    broker, conid = harness.broker, ALPHA.conid
    open_holding(harness, quantity=first, pyramid_max_adds=1)
    stop, = broker.working_stops(OWNER, conid)
    broker.instruments[conid] = ALPHA._replace(price=0.0)
    harness.clock.advance(5)
    harness.buy(OWNER, conid, add, pyramid_max_adds=1)
    entry = broker.placed(owner=OWNER, conid=conid, action='BUY')[-1]
    assert (entry['totalQuantity'], entry['status'], entry['avgFillPrice']) == (add, 'Filled', 0.0)
    return stop, entry


def the_price_arrives(harness, entry, price=100.0):
    harness.broker.orders[entry['orderId']]['avgFillPrice'] = float(price)


def test_the_first_passes_say_what_they_said_and_after_a_minute_one_error_names_covered_against_held():
    """The measured case: 280 held, the stop still for 140. Inside the minute: the existing
    WARNING and nothing about coverage (what the executor said before this unit, at every
    pass). After it: ONE ERROR. The stop is as it was throughout."""
    with executor_under('8') as (harness, heard):
        broker, conid = harness.broker, ALPHA.conid
        stop, _entry = an_add_without_a_price(harness)
        held = harness.holding(OWNER, conid)
        assert (covered_by(broker), held['quantity'], held['cost_evaluable']) == (140, 280, False)
        orders, placed = copy.deepcopy(broker.orders), len(broker.protective_calls)
        notice = (logging.WARNING, cost_line(held))

        for _ in range(3):
            harness.manage()
        assert said(heard) == [notice], 'the ERROR is not written at the first passes'
        harness.clock.advance(MINUTE - 1)
        harness.manage()
        assert said(heard) == [notice], 'the minute has not passed'

        harness.clock.advance(2)
        harness.manage()
        told = [notice, (logging.ERROR, shortfall_line(OWNER, conid, 140.0, 280.0,
                                                       held['cost_unavailable_reason'], stop['orderId']))]
        assert said(heard) == told
        for _ in range(3):
            harness.clock.advance(MINUTE)
            harness.manage()
        assert said(heard) == told, 'said again at a later pass'

        # The stop is left exactly as it is: nothing cancelled, placed or re-sized.
        assert broker.orders == orders and broker.working_stops(OWNER, conid) == [stop]
        assert broker.cancel_calls == [] and len(broker.protective_calls) == placed
        still = harness.holding(OWNER, conid)
        assert (still['quantity'], still['protective_order_id']) == (280, stop['orderId'])
        assert harness.retirements == [] and broker.violations == []


def test_the_line_written_out():
    with executor_under('8') as (harness, heard):
        stop, _entry = an_add_without_a_price(harness, add=60)
        harness.manage()
        harness.clock.advance(MINUTE + 1)
        harness.manage()
        assert stop['orderId'] == 501
        assert [line for level, line in said(heard) if level == logging.ERROR] == [
            'auto-executor: the protective stop of orb_alpha conId 1111 covers 140.0 of 200.0 held and cannot '
            'be re-sized yet: the owned fill price has been unavailable for more than 60s (owned fill price is '
            'unavailable or contradictory), so no stop can be planned for the whole holding; working stop '
            'order(s) 501 left as they are']


def test_control_a_price_that_arrives_inside_the_minute_re_sizes_the_stop_and_nothing_more_is_said():
    with executor_under('8') as (harness, heard):
        broker, conid = harness.broker, ALPHA.conid
        stop, entry = an_add_without_a_price(harness)
        notice = (logging.WARNING, cost_line(harness.holding(OWNER, conid)))
        harness.manage()
        harness.clock.advance(10)

        the_price_arrives(harness, entry)
        for _ in range(2):
            harness.manage()

        whole, = broker.working_stops(OWNER, conid)
        assert (whole['totalQuantity'], whole['auxPrice']) == (280, 92.0) and whole['orderId'] != stop['orderId']
        assert broker.cancel_calls == [stop['orderId']] and len(broker.protective_calls) == 2
        for _ in range(3):
            harness.clock.advance(MINUTE)
            harness.manage()
        assert said(heard) == [notice] and broker.working_stops(OWNER, conid) == [whole]
        assert broker.violations == []


def test_a_price_that_arrives_after_the_error_re_sizes_the_stop_and_nothing_more_is_said():
    with executor_under('8') as (harness, heard):
        broker, conid = harness.broker, ALPHA.conid
        stop, entry = an_add_without_a_price(harness)
        harness.manage()
        harness.clock.advance(MINUTE + 1)
        harness.manage()
        told = said(heard)
        assert [level for level, _line in told] == [logging.WARNING, logging.ERROR]

        the_price_arrives(harness, entry)
        for _ in range(3):
            harness.clock.advance(MINUTE)
            harness.manage()

        whole, = broker.working_stops(OWNER, conid)
        assert (whole['totalQuantity'], whole['auxPrice']) == (280, 92.0)
        assert broker.cancel_calls == [stop['orderId']] and said(heard) == told and broker.violations == []


@pytest.mark.parametrize('elsewhere', [None, 140, 200], ids=['no stop', 'a stop for all of it', 'stops for more'])
def test_no_error_when_the_first_fill_of_a_holding_has_no_price(elsewhere):
    """There is no stop of the executor's to name. With a stop in the strategy's name placed
    elsewhere that covers the whole holding there is no shortfall; with one that covers MORE
    nothing is said either - that state is the owner's decision 160 (BUG-265), not built."""
    with executor_under('8', 0.0) as (harness, heard):
        broker, conid = harness.broker, ALPHA.conid
        harness.buy(OWNER, conid, 140)
        if elsewhere:
            broker.stop_placed_elsewhere(OWNER, conid, elsewhere, 92.0)
        orders = copy.deepcopy(broker.orders)
        for _ in range(3):
            harness.manage()
            harness.clock.advance(MINUTE)
        held = harness.holding(OWNER, conid)
        assert held['quantity'] == 140 and held['cost_evaluable'] is False
        assert said(heard) == [(logging.WARNING, cost_line(held))]
        assert broker.orders == orders and broker.cancel_calls == [] and broker.protective_calls == []


def test_a_restarted_service_tells_it_again_after_its_own_minute():
    with executor_under('8') as (harness, heard):
        stop, _entry = an_add_without_a_price(harness)
        harness.manage()
        harness.clock.advance(MINUTE + 1)
        harness.manage()
        harness.restart()
        harness.manage()
        assert [level for level, _line in said(heard)] == [logging.WARNING, logging.ERROR, logging.WARNING]
        harness.clock.advance(MINUTE + 1)
        harness.manage()
        errors = [line for level, line in said(heard) if level == logging.ERROR]
        assert len(errors) == 2 and errors[0] == errors[1]
        assert harness.broker.working_stops(OWNER, ALPHA.conid) == [stop] and harness.broker.cancel_calls == []


# ---------------------------------------------------------------------------
# The rule itself, asked of a bare executor.
# ---------------------------------------------------------------------------

UNPRICED = {'quantity': 280.0, 'avg_cost': None, 'cost_evaluable': False, 'ownership_epoch': 'one-holding',
            'cost_unavailable_reason': 'owned fill price is unavailable or contradictory'}
STOP = {'orderId': 501, 'totalQuantity': 140.0, 'filled': 0.0}


class Clock:
    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now


@pytest.fixture
def bare(monkeypatch):
    from trader.strategy import auto_executor as module
    clock = Clock()
    monkeypatch.setattr(module, 'time', clock)
    executor = AutoExecutor.__new__(AutoExecutor)
    with listening() as heard:
        yield executor, heard, clock


def tell(executor, clock, seconds, holding=UNPRICED, own=(STOP,)):
    executor._warn_stop_short_while_cost_pending(OWNER, ALPHA.conid, holding, list(own))
    clock.now += seconds
    executor._warn_stop_short_while_cost_pending(OWNER, ALPHA.conid, holding, list(own))


def test_a_shortfall_of_an_unpriced_holding_is_told_once_it_has_stood_for_the_minute(bare):
    executor, heard, clock = bare
    tell(executor, clock, MINUTE - 0.5)
    assert heard.loud() == []
    tell(executor, clock, 0.5)
    assert heard.loud() == [shortfall_line(OWNER, ALPHA.conid, 140.0, 280.0, UNPRICED['cost_unavailable_reason'], 501)]
    tell(executor, clock, 10 * MINUTE)
    assert len(heard.loud()) == 1


@pytest.mark.parametrize('own', [
    [],
    [dict(STOP, totalQuantity=280.0)],
    [STOP, dict(STOP, orderId=502)],
    [dict(STOP, totalQuantity=400.0)],
], ids=['no stop', 'one for the whole holding', 'two that cover it', 'more than the holding'])
def test_only_working_stops_that_cover_less_than_the_holding_are_told(bare, own):
    executor, heard, clock = bare
    tell(executor, clock, 2 * MINUTE, own=own)
    assert heard.loud() == []


def test_a_holding_whose_cost_is_known_is_not_this_lines_to_tell(bare):
    executor, heard, clock = bare
    tell(executor, clock, 2 * MINUTE, holding=dict(UNPRICED, avg_cost=100.0, cost_evaluable=True))
    assert heard.loud() == []


def test_other_facts_start_their_own_minute(bare):
    """What is covered and what is held are part of the fact: a stack that grows, or a stop
    that trades, is another shortfall and gets its own minute and its own line."""
    executor, heard, clock = bare
    tell(executor, clock, MINUTE)
    grown = dict(UNPRICED, quantity=420.0)
    executor._warn_stop_short_while_cost_pending(OWNER, ALPHA.conid, grown, [STOP])
    assert len(heard.loud()) == 1, 'the grown stack has not stood for a minute'
    clock.now += MINUTE
    executor._warn_stop_short_while_cost_pending(OWNER, ALPHA.conid, grown, [STOP])
    assert heard.loud()[1:] == [
        shortfall_line(OWNER, ALPHA.conid, 140.0, 420.0, UNPRICED['cost_unavailable_reason'], 501)]


def test_a_clock_that_cannot_be_read_says_nothing_and_raises_nothing(bare, monkeypatch):
    """The report runs inside stop repair: whatever goes wrong in it must not end the pass."""
    executor, heard, clock = bare
    monkeypatch.setattr(clock, 'monotonic', lambda: 1 / 0)
    executor._warn_stop_short_while_cost_pending(OWNER, ALPHA.conid, UNPRICED, [STOP])
    assert heard.loud() == []
