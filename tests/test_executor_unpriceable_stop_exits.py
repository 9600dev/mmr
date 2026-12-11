"""Reporting a stop that cannot be priced changes nothing an exit does (BUG-54's exit safety).

The report (tests/test_executor_unpriceable_stop.py) is a log line written where the executor
was about to return anyway. This file is the measurement behind "and nothing else": every
exit a holding can take while its stop cannot be priced is driven twice - with the report,
and with the report switched off, which is the executor as it was before the fix - and the
two runs are compared.

OVER THE MODEL BROKER (a real AutoExecutor, tests/executor_model_broker.py): a SELL signal,
an operator's close, a time exit, a close clamped to what the account still holds, a close
beside shares nobody attributes, a close deferred behind somebody else's order, the
journal-independent emergency path, a part-filled close, a close after a restart, a pyramided
stack, one of two strategies selling, a holding sold between two others, a holding whose stop
the broker ended, and a close beside a stop placed while a stop could still be priced (the
whole holding's, and one that covers half of a stack). Compared: every call the
executor makes to the trader (name and arguments, in order), every order at the broker, the
executor's own tables, its intent journal, and the model clock at the end - which moves on
every reading, so one more or one fewer clock read would show.

THROUGH THE REAL SDK AND TRADER (``native_protection_owner``: MMR's propose and approve, the
RPC handlers, the Trader's coordinator and placement sink over a fake broker transport): the
order that reaches the broker for a SELL signal, an operator's close and a time exit is
written out, and is the same with the report as without it.
"""
import contextlib
import json
import logging
import os
import re
import threading
from unittest import mock

import pandas as pd
import pytest

from executor_model_broker import ALPHA, SDK_CALLS
from test_auto_executor import (  # noqa: F401  (fixtures: the real SDK, proposal store, RPC handlers and Trader)
    TS, native_protection_owner, native_submit_owner)
from test_executor_unpriceable_stop import OTHER, OWNER, executor_under, open_holding, report_line
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor, BarWork


# ---------------------------------------------------------------------------
# The exits, over the model broker.
# ---------------------------------------------------------------------------

def _sell_signal(harness):
    open_holding(harness)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _operator_close(harness):
    open_holding(harness)
    harness.manage()
    harness.clock.advance(3600)
    harness.operator_close(OWNER, ALPHA.conid, 'flatten before the close')
    harness.drain()
    harness.manage()


def _time_exit(harness):
    open_holding(harness, max_hold_bars=2)
    for _ in range(3):
        harness.clock.advance(60)
        harness.bar(OWNER, ALPHA.conid)
    harness.manage()


def _close_clamped_to_what_the_account_still_holds(harness):
    open_holding(harness)
    harness.clock.advance(3600)
    harness.broker.external_sell(ALPHA.conid, 80)           # the operator sold 80 of the 140 in TWS
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _close_beside_shares_nobody_attributes(harness):
    harness.broker.hold_manual(ALPHA.conid, 25)
    open_holding(harness)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _close_deferred_behind_somebody_elses_order(harness):
    broker = harness.broker
    open_holding(harness)
    foreign = broker.foreign_sell_order(ALPHA.conid, 140)   # an operator's resting limit reserves every share
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)                        # DEFERRED: nothing sent
    for _ in range(3):
        harness.clock.advance(5)
        harness.manage()                                    # stop repair runs while the close waits
    broker.broker_cancels(foreign)
    for _ in range(3):
        harness.clock.advance(301)
        harness.manage()


def _emergency_exit(harness):
    open_holding(harness)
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
    open_holding(harness)
    harness.manage()
    harness.clock.advance(60)
    broker.fill_next = 50                                   # the close is accepted and 50 of 140 trade
    harness.sell(OWNER, ALPHA.conid)
    broker.fill_next = None
    harness.manage()                                        # 90 are still held: stop repair looks at them
    close, = broker.working_closes(OWNER, ALPHA.conid)
    broker.fill(close['orderId'])
    harness.manage()


def _close_after_a_restart(harness):
    open_holding(harness)
    harness.manage()
    harness.restart()
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _a_pyramided_stack_is_sold_whole(harness):
    open_holding(harness, pyramid_max_adds=1)
    harness.clock.advance(60)
    harness.buy(OWNER, ALPHA.conid, 60, pyramid_max_adds=1)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _one_strategy_sells_and_the_other_keeps_its_shares(harness):
    open_holding(harness, OWNER)
    open_holding(harness, OTHER, quantity=30)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _sold_between_two_holdings(harness):
    open_holding(harness)
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.clock.advance(60)
    open_holding(harness)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _a_working_stop_is_cancelled_before_the_close(harness):
    open_holding(harness)                                   # under 8%: the stop is placed
    os.environ['MMR_PROTECTIVE_STOP_PCT'] = '100'           # restored by the harness
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _a_stop_the_broker_ended_is_not_replaced_and_the_holding_is_sold(harness):
    open_holding(harness)                                   # under 8%: the stop is placed
    stop, = harness.broker.working_stops(OWNER, ALPHA.conid)
    os.environ['MMR_PROTECTIVE_STOP_PCT'] = '100'           # restored by the harness
    harness.manage()
    harness.broker.broker_cancels(stop['orderId'])
    harness.manage()                                        # no stop, and none can be priced: reported
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _a_half_covered_stack_is_sold_whole(harness):
    broker = harness.broker
    open_holding(harness, pyramid_max_adds=1)               # 140 at 1.1 cents: the stop sits at 1 cent
    broker.instruments[ALPHA.conid] = ALPHA._replace(price=0.010)
    harness.clock.advance(60)
    harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)    # 280 at 1.05 cents: no stop can be planned
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


CLOSED_WHOLE = [('close', 'MKT', 140, 'Filled')]
# name -> (percentage, ALPHA's price, the scenario, OWNER's SELLs that must have reached the
# broker as (kind, order type, quantity, final status), whether the report is heard on the way)
EXITS = {
    'sell signal': ('100', 100.0, _sell_signal, CLOSED_WHOLE, True),
    'sell signal, sub-cent stop': ('8', 0.0101, _sell_signal, CLOSED_WHOLE, True),
    'operator close': ('150', 100.0, _operator_close, CLOSED_WHOLE, True),
    'time exit': ('100', 100.0, _time_exit, CLOSED_WHOLE, True),
    'close clamped to the account': ('100', 100.0, _close_clamped_to_what_the_account_still_holds,
                                     [('close', 'MKT', 60, 'Filled')], True),
    'close beside manual shares': ('100', 100.0, _close_beside_shares_nobody_attributes, CLOSED_WHOLE, True),
    'deferred close': ('100', 100.0, _close_deferred_behind_somebody_elses_order, CLOSED_WHOLE, True),
    'emergency exit': ('100', 100.0, _emergency_exit, [('emergency', 'MKT', 140, 'Filled')], True),
    'part-filled close': ('100', 100.0, _part_filled_close, CLOSED_WHOLE, True),
    'close after a restart': ('100', 100.0, _close_after_a_restart, CLOSED_WHOLE, True),
    'pyramided stack': ('100', 100.0, _a_pyramided_stack_is_sold_whole, [('close', 'MKT', 200, 'Filled')], True),
    'two strategies, one sells': ('100', 100.0, _one_strategy_sells_and_the_other_keeps_its_shares,
                                  CLOSED_WHOLE, True),
    'sold between two holdings': ('100', 100.0, _sold_between_two_holdings, CLOSED_WHOLE * 2, True),
    'stop ended by the broker, then sold': ('8', 100.0, _a_stop_the_broker_ended_is_not_replaced_and_the_holding_is_sold,
                                            [('stop', 'STP', 140, 'Cancelled')] + CLOSED_WHOLE, True),
    # The stop of the holding is working when the percentage stops being priceable: nothing is
    # reported, and the close cancels that stop first, as it always did.
    'close beside a working stop': ('8', 100.0, _a_working_stop_is_cancelled_before_the_close,
                                    [('stop', 'STP', 140, 'Cancelled')] + CLOSED_WHOLE, False),
    'half-covered stack': ('8', 0.011, _a_half_covered_stack_is_sold_whole,
                           [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 280, 'Filled')], False),
    # The control: a stop that can be priced. The report has nothing to say and nothing to change.
    'sell signal, priceable stop': ('8', 100.0, _sell_signal,
                                    [('stop', 'STP', 140, 'Cancelled')] + CLOSED_WHOLE, False),
}

_IDENTIFIERS = re.compile(r'emergency-[0-9a-f]+-[0-9a-f]{12}(?:-parent-[0-9a-f]{64})?'
                          r'|auto-[0-9a-f]{32}|\b[0-9a-f]{64}\b|\b[0-9a-f]{32}\b')


def _frozen(value):
    """``value`` as it is now, in plain JSON types (the caller may go on changing the original)."""
    return json.loads(json.dumps(value, default=repr, sort_keys=True))


def comparable(value):
    """``value`` with every generated identifier replaced by the order in which it first appears.

    Only identifiers - an intent id, an ownership epoch, an exit request id - which are random
    and differ between any two runs. Quantities, prices and the model clock's instants are
    compared as they are.
    """
    names = {}
    text = json.dumps(_frozen(value), sort_keys=True)
    return json.loads(_IDENTIFIERS.sub(lambda found: names.setdefault(found.group(), f'<id {len(names)}>'), text))


def _record_calls(broker):
    """Every call the executor makes to the trader from now on: name and arguments, in order."""
    calls = []

    def recorded(name, original):
        def call(*args, **kwargs):
            calls.append(_frozen([name, args, kwargs]))
            return original(*args, **kwargs)
        return call

    for name in SDK_CALLS:
        setattr(broker, name, recorded(name, getattr(broker, name)))
    return calls


def _everything(harness, calls):
    """What reached the trader and the broker, and what the executor wrote down."""
    broker, state = harness.broker, harness.executor.state
    return comparable(dict(
        calls=calls,
        orders=[dict(row, kind=broker.fact(row)['kind'], placed_at=broker.fact(row)['placed_at'])
                for row in broker.orders.values()],
        positions=sorted(broker.positions.items()),
        owned=sorted((owner, conid, quantity) for (owner, conid), quantity in broker.owned.items()),
        violations=broker.violations,
        holdings=state.db.execute('SELECT * FROM auto_exec_positions ORDER BY entry_time, updated', fetch='all'),
        decisions=state.db.execute('SELECT * FROM auto_exec_bar_log ORDER BY created', fetch='all'),
        costs=state.db.execute('SELECT * FROM auto_exec_cost_events ORDER BY sequence', fetch='all'),
        intents=harness.intents(),
        retirements=harness.retirements,
        clock=harness.clock.now))


def _the_report_switched_off():
    """The executor as it was before the fix: the plan is missing, and nothing more happens."""
    return mock.patch.object(AutoExecutor, '_warn_stop_unpriceable', lambda self, strategy, conid, position: None)


def run_exit(name, *, report=True):
    """Drive one exit scenario; return (everything that can be compared, the reports heard)."""
    pct, price, scenario, _sells, _reported = EXITS[name]
    with contextlib.ExitStack() as stack:
        if not report:
            stack.enter_context(_the_report_switched_off())
        harness, heard = stack.enter_context(executor_under(pct, price))
        calls = _record_calls(harness.broker)
        scenario(harness)
        return _everything(harness, calls), heard.reports()


@pytest.mark.parametrize('name', sorted(EXITS))
def test_an_exit_reaches_the_broker_the_same_with_the_report_as_without_it(name):
    _pct, _price, _scenario, sells, reported = EXITS[name]

    said, reports = run_exit(name)
    unsaid, none = run_exit(name, report=False)

    # The scenario is the one it claims to be: the exit went out in full, and nothing harmful was asked for.
    assert [(row['kind'], row['orderType'], row['totalQuantity'], row['status'])
            for row in said['orders'] if row['orderRef'] == OWNER and row['action'] == 'SELL'] == sells
    assert said['violations'] == [] and [row for row in said['owned'] if row[0] == OWNER and row[2]] == []
    assert any(call[0] in ('approve', 'emergency_close_position') for call in said['calls'])
    # ...it passed through the state the fix reports (or, for the two that say so, did not)...
    assert bool(reports) is reported and none == []
    # ...and not one call, order, row or clock reading differs.
    assert said == unsaid


def test_the_comparison_can_tell_two_runs_apart():
    """The control of the comparison itself: the same scenario under another entry price, or
    with one more management pass while the holding is open, is NOT equal - so "equal" above
    is a finding, not a habit of the comparison."""
    said, _ = run_exit('sell signal')
    cheaper, _ = run_exit('sell signal, sub-cent stop')
    assert said != cheaper
    with executor_under('100') as (harness, _heard):
        calls = _record_calls(harness.broker)
        open_holding(harness)
        harness.manage()
        harness.manage()                                    # the one pass run_exit did not make
        harness.clock.advance(60)
        harness.sell(OWNER, ALPHA.conid)
        harness.manage()
        longer = _everything(harness, calls)
    # The same orders reach the broker; one more read of the trader, and the clock has moved on.
    assert [dict(row, placed_at=None, brokerIntentCreatedAt=None) for row in longer['orders']] \
        == [dict(row, placed_at=None, brokerIntentCreatedAt=None) for row in said['orders']]
    assert len(longer['calls']) == len(said['calls']) + 1 and longer['clock'] > said['clock']
    assert longer != said
    # Identifiers are replaced by their order of appearance, and nothing else is.
    assert comparable(['auto-' + 'ab' * 16, 'c0' * 16, 0.0101, 140.0, 'orb_alpha', 1783334410.0013986]) \
        == ['<id 0>', '<id 1>', 0.0101, 140.0, 'orb_alpha', 1783334410.0013986]


# ---------------------------------------------------------------------------
# The same through the real SDK, the RPC handlers and the Trader.
# ---------------------------------------------------------------------------

def _at(ctx, monkeypatch, bar_ts):
    monkeypatch.setattr(ctx.manager, '_now_utc',
                        lambda: (bar_ts.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())


def reached_the_broker(ctx):
    """Every order the Trader's placement sink handed to the broker transport, as it stands."""
    return [(trade.order.action, trade.order.orderType, float(trade.order.totalQuantity),
             float(trade.order.auxPrice or 0), trade.order.tif, trade.order.orderRef.split('|')[0],
             trade.contract.conId, trade.orderStatus.status) for trade in ctx.server.placed]


@pytest.mark.parametrize('report', [True, False], ids=['with the report', 'the report switched off'])
@pytest.mark.parametrize('exit_by', ['sell signal', 'operator close', 'time exit'])
def test_through_the_real_sdk_and_trader_the_holding_is_reported_and_its_exit_goes_out(
        native_protection_owner, monkeypatch, caplog, report, exit_by):
    ctx = native_protection_owner
    owner, conid = ctx.owner, ctx.contract.conId
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '100')
    if not report:
        monkeypatch.setattr(AutoExecutor, '_warn_stop_unpriceable', lambda self, strategy, conid, position: None)
    _at(ctx, monkeypatch, TS)
    with caplog.at_level('WARNING', logger='auto_executor'):
        ctx.manager._process_signal(ctx.work(quantity=4, max_hold_bars=2))
        opening, = ctx.server.placed
        ctx.fill(opening)                       # 4 bought at 10; the account already held 100 of its own
        ctx.manager.manage_positions()
        ctx.manager.manage_positions()
        held = ctx.manager.state.open_position(owner, conid)
        assert held['quantity'] == 4 and held['avg_cost'] == 10 and held['protective_order_id'] is None
        assert ctx.protection_calls == [] and ctx.cancel_calls == [] and len(ctx.server.placed) == 1

        later = TS + pd.Timedelta(minutes=2)
        _at(ctx, monkeypatch, later)
        if exit_by == 'sell signal':
            ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=later))
        elif exit_by == 'operator close':
            ctx.manager._worker, ctx.manager._started = threading.current_thread(), True    # this thread is the worker
            assert ctx.manager.operator_close(owner, conid, 'flatten')['status'] == 'SUBMITTED'
        else:
            ctx.manager._process_bar(BarWork(owner, conid, later, 2))
        closing = ctx.server.placed[1]
        ctx.fill(closing)
        ctx.manager.manage_positions()

    assert reached_the_broker(ctx) == [
        ('BUY', 'MKT', 4.0, 0.0, 'DAY', owner, conid, 'Filled'),
        ('SELL', 'MKT', 4.0, 0.0, 'DAY', owner, conid, 'Filled')]
    assert ctx.protection_calls == [] and ctx.cancel_calls == []
    assert ctx.manager.state.open_position(owner, conid) is None and ctx.server.inventory == 100
    assert [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING] == (
        [report_line(owner, conid, 10.0, '100')] if report else [])
