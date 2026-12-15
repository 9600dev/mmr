"""Exits reach the broker as before in the states where fix unit C41 newly reports.

Unit C41 changes what the strategy executor WRITES inside stop repair
(``AutoExecutor._ensure_protective``), in two states:

  * BUG-267 - a working stop covers less than its holding because a pyramid
    add's fill has no price, and that has stood for a minute: one ERROR
    (tests/test_executor_stop_short_of_unpriced_add.py);
  * BUG-168 - stop repair has had no complete read from the trader for a
    minute: one WARNING per holding
    (tests/test_executor_stop_repair_read_wait.py).

Nothing is refused, sent, cancelled or filed differently. This file is the
differential for the system's first rule (an exit is never refusable).

THROUGH THE REAL STACK (``MMR.propose`` / ``approve``, the proposal store,
``TraderServiceApi``, the coordinated ``Trader``, the ``AutoExecutor`` with
its intent store; only the broker is a fake): in each of the two states five
different exits - a plain close, a partial close, an exit beside a working
stop, the reduction half of a position-crossing order, a strategy's close -
and every SELL the broker receives, and every cancel of a SELL, is compared
with what the tree BEFORE the unit sent.

OVER THE MODEL BROKER (a real AutoExecutor, tests/executor_model_broker.py):
the exits a strategy holding takes from each state - a SELL signal, the
operator's close routed to the executor, a time exit, a close clamped to what
the account still holds (a partial close), the journal-independent emergency
exit - with the SELLs that reached the broker, their final status, and the
cancels asked for.

The expected rows below were recorded on that tree (the unit's base: this
unit changes one production file, trader/strategy/auto_executor.py, and the
rows were recorded with that file as it is on the base) by running this very
file there; it passes on both. Only the last line of each state check - that
the state IS the newly reported one - is asked of the tree that has the
report.
"""
from __future__ import annotations

import logging
import threading
import time as real_time

import pandas as pd
import pytest

from executor_model_broker import ALPHA
from test_approve_exit_orders import _manage_and_fill_the_close
from test_auto_executor import (  # noqa: F401  (fixtures)
    TS, _freeze_clock, native_protection_owner, native_submit_owner)
from test_c39_exits_reach_the_broker import _beside_a_working_stop, _operator_sells, _record, _sells
from test_executor_unpriceable_stop import OWNER, executor_under, open_holding
from test_executor_unpriceable_stop_exits import _at
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor

# The tree that has the unit's reports (False on the unit's base, where the rows were recorded).
REPORTS = hasattr(AutoExecutor, 'STOP_REPAIR_WAIT_REPORT_S')
MINUTE = 60.0
SHORTFALL, READ_WAIT = 'cannot be re-sized yet', 'has had no complete read from the trader'


class LaterClock:
    """The executor module's ``time``, with a monotonic clock that can be moved on."""

    def __init__(self):
        self.offset = 0.0

    def __getattr__(self, name):
        return getattr(real_time, name)

    def monotonic(self):
        return real_time.monotonic() + self.offset


@pytest.fixture
def clock(monkeypatch):
    later = LaterClock()
    monkeypatch.setattr(auto_executor_module, 'time', later)
    return later


def _loud(caplog) -> list:
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]


def _reported(caplog, what) -> None:
    """On the tree that has the report: the state is the one that is newly reported."""
    if REPORTS:
        assert [line for line in _loud(caplog) if what in line], _loud(caplog)


# ---------------------------------------------------------------------------
# Through the real SDK, the RPC handlers and the Trader.
# ---------------------------------------------------------------------------

def _fill_without_a_price(ctx, trade) -> None:
    """``ctx.fill`` with the one difference that the broker reports no price for the fill."""
    quantity = float(trade.order.totalQuantity)
    ctx.server.inventory += quantity
    trade.order.filledQuantity = quantity
    trade.orderStatus.filled = quantity
    trade.orderStatus.remaining = 0.0
    trade.orderStatus.avgFillPrice = 0.0
    trade.orderStatus.status = 'Filled'
    ctx.server.order_tracker.on_trade(trade)
    assert ctx.server.order_tracker.flush(timeout=1)


def _four_with_their_stop(ctx, monkeypatch) -> None:
    _at(ctx, monkeypatch, TS)
    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=1))
    opening, = ctx.server.placed
    ctx.fill(opening)                           # 4 bought at 10; the account already held 100 of its own
    ctx.manager.manage_positions()              # their stop is placed at 9.2
    assert [(t.order.action, t.order.orderType, float(t.order.totalQuantity)) for t in ctx.server.placed] == [
        ('BUY', 'MKT', 4.0), ('SELL', 'STP', 4.0)]


def _a_stop_short_of_an_unpriced_add(ctx, monkeypatch, clock, caplog):
    """BUG-267: 4 held with their stop, an add of 1 whose fill has no price - 4 of 5 covered -
    and a minute has passed. Returns the bar a SELL signal comes on."""
    _four_with_their_stop(ctx, monkeypatch)
    added = TS + pd.Timedelta(minutes=1)
    _at(ctx, monkeypatch, added)
    ctx.manager._process_signal(ctx.work(quantity=1, bar_ts=added, pyramid_max_adds=1))
    _fill_without_a_price(ctx, ctx.server.placed[2])
    ctx.manager.manage_positions()
    clock.offset += MINUTE + 1
    ctx.manager.manage_positions()
    held = ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)
    assert held['quantity'] == 5 and held['cost_evaluable'] is False
    assert len(ctx.server.placed) == 3 and ctx.cancel_calls == [], 'the stop is as it was placed'
    _reported(caplog, SHORTFALL)
    later = added + pd.Timedelta(minutes=2)
    _at(ctx, monkeypatch, later)
    return later, lambda: None


def _no_complete_read_for_a_minute(ctx, monkeypatch, clock, caplog):
    """BUG-168: the executor's read of the trader has been incomplete for over a minute, and
    still is. Returns the bar a SELL signal comes on, and what makes the read complete again."""
    _four_with_their_stop(ctx, monkeypatch)
    sdk = ctx.manager._get_sdk()
    read = sdk.execution_snapshot

    def incomplete(*args, **kwargs):
        return dict(read(*args, **kwargs), complete=False)

    monkeypatch.setattr(sdk, 'execution_snapshot', incomplete)
    ctx.manager.manage_positions()
    clock.offset += MINUTE + 1
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4
    assert len(ctx.server.placed) == 2 and ctx.cancel_calls == [], 'the stop is as it was placed'
    _reported(caplog, READ_WAIT)
    later = TS + pd.Timedelta(minutes=3)
    _at(ctx, monkeypatch, later)
    return later, lambda: monkeypatch.setattr(sdk, 'execution_snapshot', read)


STATES = {
    "a stop short of an add's unpriced fill (BUG-267)": _a_stop_short_of_an_unpriced_add,
    'no complete read for a minute (BUG-168)': _no_complete_read_for_a_minute,
}

OPERATOR_EXITS = {
    'a plain close': lambda ctx: _operator_sells(ctx, 100),
    'a partial close': lambda ctx: _operator_sells(ctx, 30),
    'an exit beside a working stop': _beside_a_working_stop,
    'the reduction half of a position-crossing order': lambda ctx: _operator_sells(ctx, 150),
}

# Recorded on the unit's base (see the module docstring): (state, exit) -> the SELLs and
# the cancels of SELLs the broker received from the exit on.
RECORDED: dict = {
    ("a stop short of an add's unpriced fill (BUG-267)", 'a plain close'):
        [('PLACE', 'MKT', 100.0, 'proposal')],
    ("a stop short of an add's unpriced fill (BUG-267)", 'a partial close'):
        [('PLACE', 'MKT', 30.0, 'proposal')],
    ("a stop short of an add's unpriced fill (BUG-267)", 'an exit beside a working stop'):
        [('PLACE', 'STP', 100.0, ''), ('CANCEL', 'STP', 100.0, ''), ('PLACE', 'MKT', 100.0, 'proposal')],
    ("a stop short of an add's unpriced fill (BUG-267)", 'the reduction half of a position-crossing order'):
        [('PLACE', 'MKT', 101.0, 'proposal'), ('PLACE', 'MKT', 45.0, 'proposal')],
    ('no complete read for a minute (BUG-168)', 'a plain close'):
        [('PLACE', 'MKT', 100.0, 'proposal')],
    ('no complete read for a minute (BUG-168)', 'a partial close'):
        [('PLACE', 'MKT', 30.0, 'proposal')],
    ('no complete read for a minute (BUG-168)', 'an exit beside a working stop'):
        [('PLACE', 'STP', 100.0, ''), ('CANCEL', 'STP', 100.0, ''), ('PLACE', 'MKT', 100.0, 'proposal')],
    ('no complete read for a minute (BUG-168)', 'the reduction half of a position-crossing order'):
        [('PLACE', 'MKT', 100.0, 'proposal'), ('PLACE', 'MKT', 46.0, 'proposal')],
    ("a stop short of an add's unpriced fill (BUG-267)", "a strategy's close"):
        ([('CANCEL', 'STP', 4.0, 'native_submit'), ('PLACE', 'MKT', 5.0, 'native_submit')], [('CANCEL', 'STP', 4.0, 'native_submit'), ('PLACE', 'MKT', 5.0, 'native_submit')]),
    ('no complete read for a minute (BUG-168)', "a strategy's close"):
        ([], [('CANCEL', 'STP', 4.0, 'native_submit'), ('PLACE', 'MKT', 4.0, 'native_submit')]),
    ("a stop short of an add's unpriced fill (BUG-267)", "the operator's close of the holding"):
        ('SUBMITTED', [('CANCEL', 'STP', 4.0, 'native_submit'), ('PLACE', 'MKT', 5.0, 'native_submit')], [('CANCEL', 'STP', 4.0, 'native_submit'), ('PLACE', 'MKT', 5.0, 'native_submit')]),
    ('no complete read for a minute (BUG-168)', "the operator's close of the holding"):
        ('PENDING', [], [('CANCEL', 'STP', 4.0, 'native_submit'), ('PLACE', 'MKT', 4.0, 'native_submit')]),
}


@pytest.mark.parametrize('exit_', list(OPERATOR_EXITS))
@pytest.mark.parametrize('state', list(STATES))
def test_an_operators_exit_reaches_the_broker_as_on_the_tree_before_the_unit(
        native_protection_owner, monkeypatch, clock, caplog, state, exit_):  # noqa: F811
    ctx = native_protection_owner
    with caplog.at_level('WARNING', logger='auto_executor'):
        STATES[state](ctx, monkeypatch, clock, caplog)
        _record(ctx)

        OPERATOR_EXITS[exit_](ctx)
        ctx.manager.manage_positions()

    assert _sells(ctx) == RECORDED[state, exit_]


@pytest.mark.parametrize('state', list(STATES))
def test_a_strategys_close_reaches_the_broker_as_on_the_tree_before_the_unit(
        native_protection_owner, monkeypatch, clock, caplog, state):  # noqa: F811
    ctx = native_protection_owner
    with caplog.at_level('WARNING', logger='auto_executor'):
        bar, the_read_completes = STATES[state](ctx, monkeypatch, clock, caplog)
        _record(ctx)

        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar))
        ctx.manager.manage_positions()
        while_it_lasts = _sells(ctx)
        the_read_completes()
        _manage_and_fill_the_close(ctx)

    assert (while_it_lasts, _sells(ctx)) == RECORDED[state, "a strategy's close"]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100


@pytest.mark.parametrize('state', list(STATES))
def test_an_operators_close_of_the_strategy_holding_reaches_the_broker_as_on_the_tree_before_the_unit(
        native_protection_owner, monkeypatch, clock, caplog, state):  # noqa: F811
    """`mmr close` of what the strategy holds, routed to its executor."""
    ctx = native_protection_owner
    with caplog.at_level('WARNING', logger='auto_executor'):
        _bar, the_read_completes = STATES[state](ctx, monkeypatch, clock, caplog)
        _record(ctx)

        ctx.manager._worker, ctx.manager._started = threading.current_thread(), True    # this thread is the worker
        answer = ctx.manager.operator_close(ctx.owner, ctx.contract.conId, 'flatten')['status']
        while_it_lasts = _sells(ctx)
        the_read_completes()
        _manage_and_fill_the_close(ctx)

    assert (answer, while_it_lasts, _sells(ctx)) == RECORDED[state, "the operator's close of the holding"]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100


# ---------------------------------------------------------------------------
# Over the model broker: the exits a strategy holding takes from each state.
# ---------------------------------------------------------------------------

def _model_shortfall(harness, heard, **fields):
    """280 held, the stop for the first 140, the add's fill without a price, a minute on."""
    broker, conid = harness.broker, ALPHA.conid
    open_holding(harness, pyramid_max_adds=1, **fields)
    broker.instruments[conid] = ALPHA._replace(price=0.0)
    harness.clock.advance(5)
    harness.buy(OWNER, conid, 140, pyramid_max_adds=1, **fields)
    harness.manage()
    harness.clock.advance(MINUTE + 1)
    harness.manage()
    assert harness.holding(OWNER, conid)['quantity'] == 280 and broker.cancel_calls == []
    if REPORTS:
        assert any(SHORTFALL in line for line in heard.loud()), heard.loud()
    return lambda: None


def _model_read_wait(fault):
    def state(harness, heard, **fields):
        """140 held with their stop; the trader's read incomplete for over a minute, and still."""
        broker = harness.broker
        open_holding(harness, **fields)
        broker.snapshot_fault = fault
        harness.manage()
        for _ in range(7):
            harness.clock.advance(10)
            harness.manage()
        assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.cancel_calls == []
        if REPORTS:
            assert any(READ_WAIT in line for line in heard.loud()), heard.loud()

        def the_read_completes():
            broker.snapshot_fault = None
        return the_read_completes
    return state


MODEL_STATES = {
    'shortfall (BUG-267)': _model_shortfall,
    'order snapshot incomplete (BUG-168)': _model_read_wait('incomplete'),
    'position read incomplete (BUG-168)': _model_read_wait('positions_incomplete'),
}


def _sell_signal(harness, _fields):
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)


def _operator_close(harness, _fields):
    harness.clock.advance(60)
    try:
        harness.operator_close(OWNER, ALPHA.conid, 'flatten before the close')
    except Exception as ex:                     # refused or failed, and the operator was told so
        harness.operator_answer = type(ex).__name__
    harness.drain()


def _time_exit(harness, _fields):
    for _ in range(3):
        harness.clock.advance(60)
        harness.bar(OWNER, ALPHA.conid)


def _clamped_close(harness, _fields):
    harness.clock.advance(60)
    harness.broker.external_sell(ALPHA.conid, 100)          # sold in TWS: the account holds less
    harness.sell(OWNER, ALPHA.conid)


def _emergency_exit(harness, _fields):
    harness.clock.advance(60)
    harness.break_journal()                                 # the SELL takes the journal-independent path
    harness.sell(OWNER, ALPHA.conid)
    harness.mend_journal()


MODEL_EXITS = {
    'sell signal': (_sell_signal, {}),
    'operator close': (_operator_close, {}),
    'time exit': (_time_exit, {'max_hold_bars': 2}),
    'close clamped to the account': (_clamped_close, {}),
    'emergency exit': (_emergency_exit, {}),
}


def _owner_sells(harness) -> list:
    broker = harness.broker
    return [(broker.fact(row)['kind'], row['orderType'], row['totalQuantity'], row['status'])
            for row in broker.orders.values() if row['orderRef'] == OWNER and row['action'] == 'SELL']


# Recorded on the unit's base: (state, exit) -> (OWNER's SELLs at the broker and the cancels
# asked for while the state lasts, the same once the read is complete again and five
# management passes have run, what the account holds at the end).
MODEL_RECORDED: dict = {
    ('shortfall (BUG-267)', 'sell signal'):
        (([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 280.0, 'Filled')], [501]), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 280.0, 'Filled')], [501]), 0.0),
    ('shortfall (BUG-267)', 'operator close'):
        (([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 280.0, 'Filled')], [501]), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 280.0, 'Filled')], [501]), 0.0),
    ('shortfall (BUG-267)', 'time exit'):
        (([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 280.0, 'Filled')], [501]), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 280.0, 'Filled')], [501]), 0.0),
    ('shortfall (BUG-267)', 'close clamped to the account'):
        (([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 180.0, 'Filled')], [501]), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 180.0, 'Filled')], [501]), 0.0),
    ('shortfall (BUG-267)', 'emergency exit'):
        (([('stop', 'STP', 140.0, 'Cancelled'), ('emergency', 'MKT', 280.0, 'Filled')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('emergency', 'MKT', 280.0, 'Filled')], []), 0.0),
    ('order snapshot incomplete (BUG-168)', 'sell signal'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 140.0, 'Filled')], [501]), 0.0),
    ('order snapshot incomplete (BUG-168)', 'operator close'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 140.0, 'Filled')], [501]), 0.0),
    ('order snapshot incomplete (BUG-168)', 'time exit'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 140.0, 'Filled')], [501]), 0.0),
    ('order snapshot incomplete (BUG-168)', 'close clamped to the account'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 40.0, 'Filled')], [501]), 0.0),
    ('order snapshot incomplete (BUG-168)', 'emergency exit'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('emergency', 'MKT', 140.0, 'Filled')], []), 0.0),
    ('position read incomplete (BUG-168)', 'sell signal'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 140.0, 'Filled')], [501]), 0.0),
    ('position read incomplete (BUG-168)', 'operator close'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 140.0, 'Filled')], [501]), 0.0),
    ('position read incomplete (BUG-168)', 'time exit'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 140.0, 'Filled')], [501]), 0.0),
    ('position read incomplete (BUG-168)', 'close clamped to the account'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('close', 'MKT', 40.0, 'Filled')], [501]), 0.0),
    ('position read incomplete (BUG-168)', 'emergency exit'):
        (([('stop', 'STP', 140.0, 'Submitted')], []), ([('stop', 'STP', 140.0, 'Cancelled'), ('emergency', 'MKT', 140.0, 'Filled')], []), 0.0),
}


@pytest.mark.parametrize('exit_', list(MODEL_EXITS))
@pytest.mark.parametrize('state', list(MODEL_STATES))
def test_a_strategy_holdings_exit_over_the_model_broker_is_what_it_was_before_the_unit(state, exit_):
    send, fields = MODEL_EXITS[exit_]
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        the_read_completes = MODEL_STATES[state](harness, heard, **fields)

        send(harness, fields)
        harness.manage()
        while_it_lasts = (_owner_sells(harness), list(broker.cancel_calls))
        the_read_completes()
        for _ in range(5):
            harness.clock.advance(5)
            harness.manage()
        at_the_end = (_owner_sells(harness), list(broker.cancel_calls))

        assert (while_it_lasts, at_the_end, broker.position(ALPHA.conid)) == MODEL_RECORDED[state, exit_]
        assert broker.violations == []
