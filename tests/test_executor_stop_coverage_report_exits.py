"""Saying that a stop no longer covers its holding changes nothing an exit does (decision 60's exit safety).

The report (tests/test_executor_stop_coverage_report.py) is a log line written where the
executor was about to return anyway: a stop of the holding is working, no stop can be
planned for the price, and the stop is left as it is. This file is the measurement behind
"left as it is, and nothing else": every exit a holding can take from that state is driven
twice - with the report, and with the report switched off, which is the executor as it was
before decision 60 was built - and the two runs are compared. It is the file
tests/test_executor_unpriceable_stop_exits.py made for the line of a holding WITHOUT a
stop, moved to the state in which a stop is working, and it uses that file's comparison.

OVER THE MODEL BROKER (a real AutoExecutor, tests/executor_model_broker.py), from a stack of
280 whose stop covers the first 140: a SELL signal, an operator's close, a time exit, a
close clamped to what the account still holds, a close beside shares nobody attributes, a
close deferred behind somebody else's order (stop repair, and with it the report, runs
while it waits), the journal-independent emergency path, a part-filled close, a close after
a restart, one of two strategies selling, two stacks sold one after the other; the stop
itself trading, in part and in full, before the rest is sold; two stops that cover MORE than
the holding; the sub-cent stack the report was decided on. And three controls the report has
nothing to say about: a stop that covers the whole holding, the same stack under a
percentage that can be priced, and a holding with no stop at all. Compared: every call the
executor makes to the trader (name and arguments, in order), every order at the broker,
the executor's own tables, its intent journal, and the model clock at the end - which
moves on every reading, so one more or one fewer clock read would show. The same
comparison is made for a holding that is only managed, over every cell of the report's
table (what its stops cover x why there is no plan).

THROUGH THE REAL SDK AND TRADER (``native_protection_owner``: MMR's propose and approve, the
RPC handlers, the Trader's coordinator and placement sink over a fake broker transport): a
stop for 4 placed at 9.2, the service then under 100%, a pyramid add of 1 - 4 of 5 covered.
The orders that reach the broker for a SELL signal, an operator's close and a time exit are
written out, and are the same with the report as without it: the stop is cancelled by the
close and by nothing before it.
"""
import contextlib
import logging
import os
import threading
from unittest import mock

import pandas as pd
import pytest

from executor_model_broker import ALPHA
from test_auto_executor import (  # noqa: F401  (fixtures: the real SDK, proposal store, RPC handlers and Trader)
    TS, native_protection_owner, native_submit_owner)
from test_executor_stop_coverage_report import (
    ALL, COST, INCOMPLETE, MORE, NOT_LISTED, NOTHING, PART, PCT, PRICE, bring_about, said,
    stack_with_a_stop_for_its_first_lot)
from test_executor_unpriceable_stop import OTHER, OWNER, coverage_line, executor_under, open_holding
from test_executor_unpriceable_stop_exits import _at, _everything, _record_calls, reached_the_broker
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor, BarWork


# ---------------------------------------------------------------------------
# The exits, over the model broker.
# ---------------------------------------------------------------------------

def _sell_signal(harness):
    stack_with_a_stop_for_its_first_lot(harness)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _operator_close(harness):
    stack_with_a_stop_for_its_first_lot(harness)
    harness.manage()
    harness.clock.advance(3600)
    harness.operator_close(OWNER, ALPHA.conid, 'flatten before the close')
    harness.drain()
    harness.manage()


def _time_exit(harness):
    open_holding(harness, max_hold_bars=2, pyramid_max_adds=1)
    os.environ[PCT] = '100'                                 # restored by the harness
    harness.clock.advance(5)
    harness.buy(OWNER, ALPHA.conid, 140, max_hold_bars=2, pyramid_max_adds=1)
    for _ in range(3):
        harness.clock.advance(60)
        harness.bar(OWNER, ALPHA.conid)
    harness.manage()


def _close_clamped_to_what_the_account_still_holds(harness):
    stack_with_a_stop_for_its_first_lot(harness)
    harness.clock.advance(3600)
    harness.broker.external_sell(ALPHA.conid, 200)          # the operator sold 200 of the 280 in TWS
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _close_beside_shares_nobody_attributes(harness):
    harness.broker.hold_manual(ALPHA.conid, 25)
    stack_with_a_stop_for_its_first_lot(harness)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _close_deferred_behind_somebody_elses_order(harness):
    broker = harness.broker
    stack_with_a_stop_for_its_first_lot(harness)
    foreign = broker.foreign_sell_order(ALPHA.conid, 280)   # an operator's resting limit reserves every share
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)                        # DEFERRED: nothing sent, the stop stays
    for _ in range(3):
        harness.clock.advance(5)
        harness.manage()                                    # stop repair runs while the close waits
    broker.broker_cancels(foreign)
    for _ in range(3):
        harness.clock.advance(301)
        harness.manage()


def _emergency_exit(harness):
    stack_with_a_stop_for_its_first_lot(harness)
    harness.manage()
    harness.clock.advance(60)
    harness.break_journal()                                 # the SELL takes the journal-independent path
    harness.sell(OWNER, ALPHA.conid)
    harness.mend_journal()
    for _ in range(3):
        harness.clock.advance(5)
        harness.manage()


def _part_filled_close(harness):
    broker = harness.broker
    stack_with_a_stop_for_its_first_lot(harness)
    harness.manage()
    harness.clock.advance(60)
    broker.fill_next = 50                                   # the close is accepted and 50 of 280 trade
    harness.sell(OWNER, ALPHA.conid)
    broker.fill_next = None
    harness.manage()                                        # 230 are still held: stop repair looks at them
    close, = broker.working_closes(OWNER, ALPHA.conid)
    broker.fill(close['orderId'])
    harness.manage()


def _close_after_a_restart(harness):
    stack_with_a_stop_for_its_first_lot(harness)
    harness.manage()
    harness.restart()
    harness.manage()                                        # the new process says it again
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _one_strategy_sells_and_the_other_keeps_its_half_covered_stack(harness):
    open_holding(harness, OWNER, pyramid_max_adds=1)
    open_holding(harness, OTHER, quantity=30, pyramid_max_adds=1)
    os.environ[PCT] = '100'                                 # restored by the harness
    harness.clock.advance(5)
    harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)
    harness.buy(OTHER, ALPHA.conid, 10, pyramid_max_adds=1)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _sold_between_two_stacks(harness):
    stack_with_a_stop_for_its_first_lot(harness)
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    os.environ[PCT] = '8'
    harness.clock.advance(60)
    stack_with_a_stop_for_its_first_lot(harness)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _the_stop_trades_and_the_rest_is_sold(harness):
    broker = harness.broker
    stop = stack_with_a_stop_for_its_first_lot(harness)
    harness.manage()
    harness.clock.advance(3600)
    broker.fill(stop['orderId'], price=92.0)                # the stop triggers: 140 of the 280 are sold
    harness.manage()                                        # 140 left, no stop, none can be placed
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _the_stop_trades_in_part_and_the_rest_is_sold(harness):
    broker = harness.broker
    stop = stack_with_a_stop_for_its_first_lot(harness)
    harness.manage()
    harness.clock.advance(3600)
    broker.fill(stop['orderId'], 50, price=92.0)            # 50 of the stop's 140 trade: 90 of 230 covered
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _two_stops_that_cover_more_than_the_holding(harness):
    open_holding(harness)                                   # 140, and their stop
    os.environ[PCT] = '100'                                 # restored by the harness
    harness.broker.stop_placed_elsewhere(OWNER, ALPHA.conid, 60, 92.0)      # 200 of 140 covered
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _a_sub_cent_stack_is_sold_whole(harness):
    broker = harness.broker
    open_holding(harness, pyramid_max_adds=1)               # 140 at 1.1 cents: the stop sits at 1 cent
    broker.instruments[ALPHA.conid] = ALPHA._replace(price=0.010)
    harness.clock.advance(60)
    harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)    # 280 at 1.05 cents: no stop can be planned
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _a_stop_for_the_whole_holding_is_cancelled_before_the_close(harness):
    open_holding(harness)                                   # under 8%: the stop is placed
    os.environ[PCT] = '100'                                 # restored by the harness
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _a_stack_whose_stop_can_follow_it(harness):
    open_holding(harness, pyramid_max_adds=1)
    harness.clock.advance(5)
    harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)    # under 8%: the stop is re-sized to 280
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _a_holding_that_never_had_a_stop(harness):
    os.environ[PCT] = '100'                                 # restored by the harness
    open_holding(harness)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


FIRST_STOP = ('stop', 'STP', 140, 'Cancelled')
STACK_SOLD = [FIRST_STOP, ('close', 'MKT', 280, 'Filled')]
# name -> (ALPHA's price, the scenario, OWNER's SELLs that must have reached the broker as
# (kind, order type, quantity, final status), whether the report is heard on the way)
EXITS = {
    'sell signal': (100.0, _sell_signal, STACK_SOLD, True),
    'operator close': (100.0, _operator_close, STACK_SOLD, True),
    'time exit': (100.0, _time_exit, STACK_SOLD, True),
    'close clamped to the account': (100.0, _close_clamped_to_what_the_account_still_holds,
                                     [FIRST_STOP, ('close', 'MKT', 80, 'Filled')], True),
    'close beside manual shares': (100.0, _close_beside_shares_nobody_attributes, STACK_SOLD, True),
    'deferred close': (100.0, _close_deferred_behind_somebody_elses_order, STACK_SOLD, True),
    'emergency exit': (100.0, _emergency_exit, [FIRST_STOP, ('emergency', 'MKT', 280, 'Filled')], True),
    'part-filled close': (100.0, _part_filled_close, STACK_SOLD, True),
    'close after a restart': (100.0, _close_after_a_restart, STACK_SOLD, True),
    'two strategies, one sells': (100.0, _one_strategy_sells_and_the_other_keeps_its_half_covered_stack,
                                  STACK_SOLD, True),
    'sold between two stacks': (100.0, _sold_between_two_stacks, STACK_SOLD * 2, True),
    'the stop trades, then sold': (100.0, _the_stop_trades_and_the_rest_is_sold,
                                   [('stop', 'STP', 140, 'Filled'), ('close', 'MKT', 140, 'Filled')], True),
    'the stop trades in part, then sold': (100.0, _the_stop_trades_in_part_and_the_rest_is_sold,
                                           [FIRST_STOP, ('close', 'MKT', 230, 'Filled')], True),
    'two stops cover more than is held': (100.0, _two_stops_that_cover_more_than_the_holding,
                                          [FIRST_STOP, ('stop', 'STP', 60, 'Cancelled'),
                                           ('close', 'MKT', 140, 'Filled')], True),
    'sub-cent stack': (0.011, _a_sub_cent_stack_is_sold_whole, STACK_SOLD, True),
    # The controls: nothing is uncovered, or the stop can follow, or there is no stop to speak of.
    'stop for the whole holding': (100.0, _a_stop_for_the_whole_holding_is_cancelled_before_the_close,
                                   [FIRST_STOP, ('close', 'MKT', 140, 'Filled')], False),
    'priceable stack': (100.0, _a_stack_whose_stop_can_follow_it,
                        [FIRST_STOP, ('stop', 'STP', 280, 'Cancelled'), ('close', 'MKT', 280, 'Filled')], False),
    'no stop at all': (100.0, _a_holding_that_never_had_a_stop, [('close', 'MKT', 140, 'Filled')], False),
}


def _the_report_switched_off():
    """The executor as it was before decision 60 was built: the stop is left, and nothing is said."""
    return mock.patch.object(AutoExecutor, '_warn_stop_cannot_be_resized',
                             lambda self, strategy, conid, position, own: None)


def run_exit(name, *, report=True):
    """Drive one exit scenario; return (everything that can be compared, the reports heard)."""
    price, scenario, _sells, _told = EXITS[name]
    with contextlib.ExitStack() as stack:
        if not report:
            stack.enter_context(_the_report_switched_off())
        harness, heard = stack.enter_context(executor_under('8', price))
        calls = _record_calls(harness.broker)
        scenario(harness)
        return _everything(harness, calls), [line for level, line in said(heard)
                                             if level == logging.ERROR and 'cannot be re-sized' in line]


@pytest.mark.parametrize('name', sorted(EXITS))
def test_an_exit_reaches_the_broker_the_same_with_the_report_as_without_it(name):
    _price, _scenario, sells, told = EXITS[name]

    with_it, reports = run_exit(name)
    without, none = run_exit(name, report=False)

    # The scenario is the one it claims to be: the exit went out in full, and nothing harmful was asked for.
    assert [(row['kind'], row['orderType'], row['totalQuantity'], row['status'])
            for row in with_it['orders'] if row['orderRef'] == OWNER and row['action'] == 'SELL'] == sells
    assert with_it['violations'] == [] and [row for row in with_it['owned'] if row[0] == OWNER and row[2]] == []
    assert any(call[0] in ('approve', 'emergency_close_position') for call in with_it['calls'])
    # ...it passed through the state that is reported (or, for the three controls, did not)...
    assert bool(reports) is told and none == []
    # ...and not one call, order, row or clock reading differs.
    assert with_it == without


def run_cell(covered, why, *, report=True):
    """Bring about one cell of the report's table and manage it three times; return
    (everything that can be compared, the reports heard)."""
    with contextlib.ExitStack() as stack:
        if not report:
            stack.enter_context(_the_report_switched_off())
        harness, heard = stack.enter_context(executor_under('8'))
        calls = _record_calls(harness.broker)
        bring_about(harness, covered, why)
        for _ in range(3):
            harness.manage()
        return _everything(harness, calls), [line for level, line in said(heard)
                                             if level == logging.ERROR and 'cannot be re-sized' in line]


@pytest.mark.parametrize('why', [PRICE, COST, INCOMPLETE, NOT_LISTED])
@pytest.mark.parametrize('covered', [NOTHING, PART, ALL, MORE])
def test_in_every_cell_of_the_table_the_trader_and_the_broker_see_the_same_with_the_report_as_without_it(
        covered, why):
    """No exit here: the holding is only managed. What the holding's stops cover x why there
    is no plan, sixteen cells (tests/test_executor_stop_coverage_report.py), each with the
    report and with it switched off - the same calls to the trader, the same orders at the
    broker, the same rows, the same clock. The report is heard in two of them and no other."""
    with_it, reports = run_cell(covered, why)
    without, none = run_cell(covered, why, report=False)

    assert len(reports) == (1 if (covered, why) in {(PART, PRICE), (MORE, PRICE)} else 0) and none == []
    assert with_it['violations'] == [] and not any(call[0] == 'cancel' for call in with_it['calls'])
    assert with_it == without


def test_the_stop_is_cancelled_by_the_close_and_by_nothing_before_it():
    """The order of what the executor asks of the trader, written out for the plain case:
    while the holding is open and reported, nothing but reads; the first cancel is the
    close's, of the stop that was left; then the close for all 280."""
    with executor_under('8') as (harness, _heard):
        calls = _record_calls(harness.broker)
        stop = stack_with_a_stop_for_its_first_lot(harness)
        before_the_exit = len(calls)
        for _ in range(3):
            harness.manage()
        assert {call[0] for call in calls[before_the_exit:]} == {'execution_snapshot'}
        assert harness.broker.cancel_calls == [] and harness.broker.working_stops(OWNER, ALPHA.conid) == [stop]

        harness.clock.advance(60)
        asked = len(calls)
        harness.sell(OWNER, ALPHA.conid)

        acts = [call for call in calls[asked:] if call[0] not in ('execution_snapshot', 'resolve')]
        assert [call[0] for call in acts] == ['cancel', 'propose', 'approve']
        assert acts[0][1] == [stop['orderId']] and acts[1][2]['quantity'] == 280
        assert harness.holding(OWNER, ALPHA.conid) is None and harness.broker.position(ALPHA.conid) == 0


# ---------------------------------------------------------------------------
# The same through the real SDK, the RPC handlers and the Trader.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('report', [True, False], ids=['with the report', 'the report switched off'])
@pytest.mark.parametrize('exit_by', ['sell signal', 'operator close', 'time exit'])
def test_through_the_real_sdk_and_trader_the_shortfall_is_said_and_the_exit_goes_out(
        native_protection_owner, monkeypatch, caplog, report, exit_by):
    ctx = native_protection_owner
    owner, conid = ctx.owner, ctx.contract.conId
    if not report:
        monkeypatch.setattr(AutoExecutor, '_warn_stop_cannot_be_resized',
                            lambda self, strategy, conid, position, own: None)
    _at(ctx, monkeypatch, TS)
    with caplog.at_level('WARNING', logger='auto_executor'):
        ctx.manager._process_signal(ctx.work(quantity=4, max_hold_bars=2, pyramid_max_adds=1))
        opening, = ctx.server.placed
        ctx.fill(opening)                       # 4 bought at 10; the account already held 100 of its own
        ctx.manager.manage_positions()          # under 8%: their stop is placed at 9.2
        _opening, stop = ctx.server.placed
        monkeypatch.setenv(PCT, '100')          # the service now runs under a percentage no price fits
        added = TS + pd.Timedelta(minutes=1)
        _at(ctx, monkeypatch, added)
        ctx.manager._process_signal(ctx.work(quantity=1, bar_ts=added, max_hold_bars=2, pyramid_max_adds=1))
        ctx.fill(ctx.server.placed[2])          # the pyramid add: 5 held, 4 covered
        ctx.manager.manage_positions()
        ctx.manager.manage_positions()
        held = ctx.manager.state.open_position(owner, conid)
        assert held['quantity'] == 5 and held['avg_cost'] == 10
        assert held['protective_order_id'] == stop.order.orderId
        # The stop is exactly as it was placed: not cancelled, not re-sized, not placed again.
        assert reached_the_broker(ctx)[1] == ('SELL', 'STP', 4.0, 9.2, 'GTC', owner, conid, 'Submitted')
        assert len(ctx.protection_calls) == 1 and ctx.cancel_calls == [] and len(ctx.server.placed) == 3

        later = added + pd.Timedelta(minutes=2)
        _at(ctx, monkeypatch, later)
        if exit_by == 'sell signal':
            ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=later))
        elif exit_by == 'operator close':
            ctx.manager._worker, ctx.manager._started = threading.current_thread(), True    # this thread is the worker
            assert ctx.manager.operator_close(owner, conid, 'flatten')['status'] == 'SUBMITTED'
        else:
            ctx.manager._process_bar(BarWork(owner, conid, later, 2))
        closing = ctx.server.placed[3]
        ctx.fill(closing)
        ctx.manager.manage_positions()

    assert reached_the_broker(ctx) == [
        ('BUY', 'MKT', 4.0, 0.0, 'DAY', owner, conid, 'Filled'),
        ('SELL', 'STP', 4.0, 9.2, 'GTC', owner, conid, 'Cancelled'),
        ('BUY', 'MKT', 1.0, 0.0, 'DAY', owner, conid, 'Filled'),
        ('SELL', 'MKT', 5.0, 0.0, 'DAY', owner, conid, 'Filled')]
    assert len(ctx.protection_calls) == 1 and ctx.cancel_calls == [stop.order.orderId]
    assert ctx.manager.state.open_position(owner, conid) is None and ctx.server.inventory == 100
    assert [(record.levelno, record.getMessage()) for record in caplog.records
            if record.levelno >= logging.WARNING] == (
        [(logging.ERROR, coverage_line(owner, conid, 4.0, 5.0, 10.0, '100', stop.order.orderId))] if report else [])
