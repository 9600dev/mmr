"""'time exits are deferred' is said when it is true, and again when it becomes true (C49, BUG-312).

A holding adopted with ``mmr strategies adopt``, or opened before exit
policies were recorded, has no bar interval and no session clock of its own:
the runtime takes both from the strategy loaded under its name and, when none
is loaded, defers its time exits with one ERROR
(``StrategyRuntime._note_policy_unknown``). Two things were wrong with WHEN
that line was said, and nothing with what is deferred:

1. ``_run_services`` starts the one-second management loop before it loads
   strategy_runtime.yaml. The loop's first pass therefore found no strategy
   loaded for ANY such holding and said the ERROR for each of them, at every
   start of the service - also for a holding whose strategy loaded a moment
   later and whose time exit then went out on its bar.
2. The line is said once per (strategy, conId) per process and the mark was
   never taken back. So the one real case - the entry removed, or edited into
   something that does not load, while the service runs - said nothing: the
   false line of the start had used the pair up.

Now: the ERROR waits until the start-up load of the configuration has
returned; the mark of a (strategy, conId) is taken back when a strategy of
that name is loaded, with one WARNING for a holding that is still there
('time exits are no longer deferred'); and so a later deferral is said again.

What is deferred and what is exited is the same line for line: the second
half of this file sends the exits of such a holding - the time exit by bars
and by the clock, the one beside a working broker stop, the retired
deployment's, the operator's close, the close of what a sale outside left,
the strategy's own SELL and the reduction of a SELL for more than is held -
in the states the unit touches. Each of those tests passes unchanged on the
tree before the unit (ae500ef3): same order, same size, same second.

The harness is that of tests/test_runtime_conid_exits.py: the real
``StrategyRuntime`` and the real ``AutoExecutor``; ``_a_start`` is the real
constructor, ``connect()`` and ``run()``.
"""
import datetime as dt
import logging
import os
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from test_intent_support import inline_worker
from test_runtime_authority_machine import _armed_and_running, _environment  # noqa: F401  (an autouse fixture)
from test_runtime_conid_exits import (  # noqa: F401  (running, service, _no_history_left_over: fixtures)
    BETA_GOES, HELD, NUMERIC, _a_start, _adopted, _bars, _beta_holds_the_listing, _exited, _no_history_left_over,
    _orders, _seen, _sold, _tick_of_the_service, running, service)
from test_runtime_holding_feeds_exits import _signal, gone  # noqa: F401  (gone: a fixture)
from trader.objects import Action
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import StrategyState

INTEGERS = [1111, 2222, 3333]
DEFERRED = 'time exits are deferred'
ENDED = 'time exits are no longer deferred'


def _said(caplog, words):
    return [record for record in caplog.records if words in record.getMessage()]


# ---------------------------------------------------------------------------
# A start of the service, in the order the service makes it.
# ---------------------------------------------------------------------------

@pytest.fixture
def start(monkeypatch, caplog):
    """A start in which the management loop has made a pass BEFORE the
    start-up load of the configuration begins - the order of every real start
    (``_run_services`` creates the loop's task, then connects three sockets,
    then loads the file), which the harness, whose sockets answer at once,
    would otherwise leave to the scheduler. Notes what had been said when the
    load began and when it returned."""
    caplog.set_level(logging.WARNING)
    note = SimpleNamespace(loads=0, passes_before_the_load=0, contexts_before_the_load=None,
                           said_before_the_load=None, said_when_the_load_returned=None)
    passed = threading.Event()
    refresh, load = StrategyRuntime._refresh_management_contexts, StrategyRuntime.config_loader

    def a_pass(self):
        refresh(self)
        if not note.loads and '_loop' in self.__dict__:  # the started service, before its load
            note.passes_before_the_load += 1
            note.contexts_before_the_load = dict(self._managed_contexts)
            passed.set()

    def the_load(self, config_file):
        first = not note.loads
        if first:
            assert passed.wait(20), 'the management loop made no pass before the configuration load'
            note.said_before_the_load = len(_said(caplog, DEFERRED))
        note.loads += 1
        try:
            return load(self, config_file)
        finally:
            if first:
                note.said_when_the_load_returned = len(_said(caplog, DEFERRED))

    monkeypatch.setattr(StrategyRuntime, '_refresh_management_contexts', a_pass)
    monkeypatch.setattr(StrategyRuntime, 'config_loader', the_load)
    return note


@pytest.fixture
def removed_at_the_first_reconcile(monkeypatch, caplog):
    """The operator removes every entry from strategy_runtime.yaml while the
    service runs; its first reconcile pass (second 30) picks the edit up."""
    note = SimpleNamespace(removed=False, said_before=None, loaded_before=None)
    reconcile = StrategyRuntime._reconcile_sync

    def a_reconcile(self):
        if not note.removed:
            note.removed = True
            note.said_before = len(_said(caplog, DEFERRED))
            note.loaded_before = self.get_strategy('watcher') is not None
            Path(self.strategy_config_file).write_text(yaml.safe_dump({'strategies': []}))
            stamp = os.path.getmtime(self.strategy_config_file) + 100
            os.utime(self.strategy_config_file, (stamp, stamp))
        return reconcile(self)

    monkeypatch.setattr(StrategyRuntime, '_reconcile_sync', a_reconcile)
    return note


class TestWhatAStartOfTheServiceSays:
    """A previous process left 7 BHP behind, adopted: no interval, no session."""

    def test_nothing_when_the_holdings_strategy_loads(self, service, tmp_path, monkeypatch, start, caplog):
        """Before: one ERROR 'time exits are deferred' at every start - and the
        SELL of that very time exit two bars later."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=INTEGERS, adopted=True, max_hold_bars=2,
                        seconds=210, step=30)

        assert start.passes_before_the_load >= 1 and start.contexts_before_the_load == {}, \
            'a pass over the holding before anything was loaded: no context was made up for it'
        assert _said(caplog, DEFERRED) == [], caplog.text
        assert _said(caplog, ENDED) == [], 'nothing was said, so nothing has ended'
        assert _exited(seen, 'BHP', 7.0), seen

    def test_once_and_after_the_load_when_no_strategy_of_that_name_loads(
            self, service, tmp_path, monkeypatch, start, gone, caplog):
        """The entry was removed while the service was down: the deferral is
        real. Before: also one line - said before the file had been read."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=gone, adopted=True, max_hold_bars=2,
                        seconds=120, step=30)

        assert start.passes_before_the_load >= 1 and start.contexts_before_the_load == {}
        assert (start.said_before_the_load, start.said_when_the_load_returned) == (0, 0), \
            'not before the configuration has been loaded: until then nobody knows what will load'
        said = _said(caplog, DEFERRED)
        assert len(said) == 1 and said[0].levelno == logging.ERROR, caplog.text
        assert 'watcher conId 2222' in said[0].getMessage()
        assert seen.sent == [] and seen.held == 7.0 and seen.still_attributed, seen

    def test_once_at_the_moment_its_entry_is_removed_from_the_running_service(
            self, service, tmp_path, monkeypatch, start, removed_at_the_first_reconcile, caplog):
        """Loaded at the start, removed thirty seconds later. Before: the one
        line had been said at the start, falsely, and the removal said nothing."""
        removal = removed_at_the_first_reconcile
        seen = _a_start(service, tmp_path, monkeypatch, conids=INTEGERS, adopted=True, max_hold_bars=4,
                        seconds=120, step=30)

        assert removal.removed and removal.loaded_before
        assert removal.said_before == 0, 'nothing was deferred while the strategy was loaded'
        said = _said(caplog, DEFERRED)
        assert len(said) == 1 and said[0].levelno == logging.ERROR, caplog.text
        assert seen.sent == [] and seen.held == 7.0, 'four bars to hold: nothing was due in these two minutes'


# ---------------------------------------------------------------------------
# In the running service: said when it becomes true, each time.
# ---------------------------------------------------------------------------

def _beta_comes_back(stack):
    stack.entries['beta'] = stack.entry('beta', conids=[NUMERIC])
    stack.apply()
    assert stack.runtime.get_strategy('beta') is not None


def _beta_goes(stack, how):
    BETA_GOES[how](stack)
    stack.apply()
    assert stack.runtime.get_strategy('beta') is None


class TestWhatTheRunningServiceSays:
    """'beta' holds 5 of a listing, adopted, and is loaded."""

    def test_each_deferral_once_and_each_end_once(self, running, caplog):
        """Before: the first deferral was the only line of the process."""
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _beta_holds_the_listing(stack)
        caplog.set_level(logging.WARNING)

        heard = []
        for how in ('removed from the file', 'an edit that does not load', 'removed from the file'):
            _beta_goes(stack, how)
            for _ in range(3):
                _tick_of_the_service(stack)
            assert ('beta', NUMERIC) not in stack.runtime._managed_contexts
            heard.append((len(_said(caplog, DEFERRED)), len(_said(caplog, ENDED))))
            _beta_comes_back(stack)
            for _ in range(3):
                _tick_of_the_service(stack)
            assert ('beta', NUMERIC) in stack.runtime._managed_contexts
            heard.append((len(_said(caplog, DEFERRED)), len(_said(caplog, ENDED))))

        assert heard == [(1, 0), (1, 1), (2, 1), (2, 2), (3, 2), (3, 3)], caplog.text
        assert {record.levelno for record in _said(caplog, DEFERRED)} == {logging.ERROR}
        ended = _said(caplog, ENDED)
        assert {record.levelno for record in ended} == {logging.WARNING}
        assert all('beta conId {}'.format(NUMERIC) in record.getMessage() for record in ended), caplog.text

    def test_a_holding_that_went_while_it_was_deferred_is_not_said_to_have_ended(self, running, caplog):
        """The operator closed it (what the ERROR recommends). When a strategy
        of that name loads again there is no holding to speak of - and should
        the pair ever be deferred again, that is said."""
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _beta_holds_the_listing(stack)
        caplog.set_level(logging.WARNING)
        _beta_goes(stack, 'removed from the file')
        _tick_of_the_service(stack)
        inline_worker(stack.executor).operator_close('beta', NUMERIC, 'flatten')
        stack.run_executor()
        assert stack.flat('beta', NUMERIC)

        _beta_comes_back(stack)
        _tick_of_the_service(stack)
        assert _said(caplog, ENDED) == [], caplog.text
        assert stack.runtime._policy_unknown_logged == set(), 'the mark went with the strategy\'s load'

    def test_a_runtime_that_was_never_started_as_a_service_says_it_at_once(self, running, caplog):
        """No start-up load is pending in a runtime nobody started: the mark
        that holds the line back is put up by ``_run_services`` and by nothing
        else. (Every test that drives a pass by hand relies on it.)"""
        stack, trader = running(numeric_ticker=True)
        assert '_configuration_loaded_once' not in stack.runtime.__dict__
        _adopted(stack, name='nobody', conid=NUMERIC, quantity=5, max_hold_bars=2)
        with caplog.at_level(logging.ERROR):
            _tick_of_the_service(stack)
            _tick_of_the_service(stack)
        assert len(_said(caplog, DEFERRED)) == 1, caplog.text


# ---------------------------------------------------------------------------
# What reaches the broker is the same. Every test below passes unchanged on
# the tree before the unit.
# ---------------------------------------------------------------------------

class TestTheExitsOfAStartAreTheSame:
    def test_the_time_exit_by_bars(self, service, tmp_path, monkeypatch, start):
        seen = _a_start(service, tmp_path, monkeypatch, conids=INTEGERS, adopted=True, max_hold_bars=2,
                        seconds=210, step=30)
        assert seen.sent == [(120, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen

    def test_the_flatten_by_time(self, service, tmp_path, monkeypatch, start):
        """BAR is 20:39 on the New York clock the loaded strategy gives the
        holding; the service starts a minute later; flat by 20:41."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=INTEGERS, adopted=True,
                        close_by_time=dt.time(20, 41), seconds=130)
        assert seen.sent == [(120, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen

    def test_the_exit_beside_a_working_broker_stop(self, service, tmp_path, monkeypatch, start):
        seen = _a_start(service, tmp_path, monkeypatch, conids=INTEGERS, adopted=True, max_hold_bars=3,
                        stop_pct=8, seconds=190)
        stop, = seen.stops_before
        assert seen.sent == [(180, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen
        assert seen.stops_placed == [(HELD, 7.0)], 'placed once, by the previous process'
        assert seen.cancels == [stop] and seen.stops == []

    def test_no_time_exit_when_no_strategy_of_that_name_loads(self, service, tmp_path, monkeypatch, start, gone):
        """Deferred, as before: no order on an interval nobody recorded."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=gone, adopted=True, max_hold_bars=2,
                        seconds=300, step=30)
        assert seen.sent == [] and seen.held == 7.0 and seen.still_attributed, seen
        assert seen.trader.first_asked(HELD) == 0, 'and fed, as before'

    def test_the_retired_deployments_time_exit_after_its_entry_was_removed(
            self, service, tmp_path, monkeypatch, start, removed_at_the_first_reconcile):
        """Removed thirty seconds after the start: no managed context, but in
        the same process the retired deployment still carries the rule."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=INTEGERS, adopted=True, max_hold_bars=3,
                        seconds=240, step=30)
        assert removed_at_the_first_reconcile.removed
        assert seen.sent == [(180, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen


class TestTheExitsOfTheRunningServiceAreTheSame:
    """'beta' holds 5 of the listing (RIO at the broker), adopted."""

    def _deferred(self, running, max_hold_bars=3):
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _beta_holds_the_listing(stack, max_hold_bars=max_hold_bars)
        _beta_goes(stack, 'removed from the file')
        _tick_of_the_service(stack)
        assert ('beta', NUMERIC) not in stack.runtime._managed_contexts
        return stack, trader

    def _and_loaded_again(self, running, **rule):
        stack, trader = self._deferred(running, **rule)
        _beta_comes_back(stack)
        _tick_of_the_service(stack)
        assert ('beta', NUMERIC) in stack.runtime._managed_contexts
        return stack, trader

    def test_the_time_exit_after_the_strategy_was_loaded_again(self, running):
        stack, trader = self._and_loaded_again(running)
        _bars(stack, trader, 6, NUMERIC)
        assert _sold(stack, 'RIO', 5.0, NUMERIC, name='beta'), _seen(stack)

    def test_the_retired_deployments_time_exit_while_it_is_deferred(self, running):
        stack, trader = self._deferred(running)
        _bars(stack, trader, 6, NUMERIC)
        assert _sold(stack, 'RIO', 5.0, NUMERIC, name='beta'), _seen(stack)

    def test_a_plain_close_by_the_operator_while_it_is_deferred(self, running):
        stack, trader = self._deferred(running, max_hold_bars=None)
        report = inline_worker(stack.executor).operator_close('beta', NUMERIC, 'flatten')
        stack.run_executor()
        assert report['status'] in ('SUBMITTED', 'CLOSED'), report
        assert _sold(stack, 'RIO', 5.0, NUMERIC, name='beta'), _seen(stack)

    def test_a_close_of_what_is_left_after_a_partial_sale_outside(self, running):
        stack, trader = self._deferred(running, max_hold_bars=None)
        stack.sdk.broker[NUMERIC] = 2.0
        inline_worker(stack.executor).operator_close('beta', NUMERIC, 'flatten what is left')
        stack.run_executor()
        assert _orders(stack) == [('SELL', 'RIO', 2.0, 'beta')] and stack.sdk.broker[NUMERIC] == 0.0, _seen(stack)

    def test_the_strategys_own_sell_after_it_was_loaded_again(self, running):
        stack, trader = self._and_loaded_again(running, max_hold_bars=None)
        assert stack.runtime.get_strategy('beta').state == StrategyState.RUNNING
        _signal(stack, Action.SELL, 5, name='beta', conid=NUMERIC)
        assert _sold(stack, 'RIO', 5.0, NUMERIC, name='beta'), _seen(stack)

    def test_the_reduction_of_a_sell_for_more_than_is_held(self, running):
        """The strategy's SELL 9 against 5 held closes the 5 and opens nothing."""
        stack, trader = self._and_loaded_again(running, max_hold_bars=None)
        _signal(stack, Action.SELL, 9, name='beta', conid=NUMERIC)
        assert _sold(stack, 'RIO', 5.0, NUMERIC, name='beta'), _seen(stack)
