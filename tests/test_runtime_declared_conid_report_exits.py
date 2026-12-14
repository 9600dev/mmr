"""The exits that go out in the states the declared-conId lines are said in (BUG-304, BUG-305).

The lines of tests/test_runtime_declared_conid_unanswered.py and
tests/test_runtime_declared_conid_misanswered.py are made inside the three
places that maintain a strategy's feeds - the reconcile pass, the service's
start, the history backfill - and a holding's time exit goes out only while the
feed of its instrument ticks. So each test here sends an exit through a real
``StrategyRuntime`` and a real ``AutoExecutor`` IN A STATE IN WHICH A LINE IS
SAID, and states two things at once: the line was said, and what reached the
broker is what tests/test_runtime_conid_exits.py states for the tree without
the lines - the same order, at the same second where the harness keeps one.

The exits:

* a real start of the service (``_a_start``), the holding on the listing that
  answered a quoted conId: the max-hold exit, the flatten-by-time, the exit
  beside a working broker stop (the stop kept, then cancelled by the exit and
  by nothing else), the exit that counts the bars a real backfill fetched;
* a real start, the holding on a declared instrument while the quoted conId is
  answered by nothing;
* the reconcile pass after a restart of the trader: the time exit of a retired
  strategy's adopted holding, which today rides on the wrong subscription;
* the reconcile pass after a restart of the service, the quoted conId answered
  by nothing;
* the strategy's own SELL of what it bought;
* and each kind once more with a log that FAILS on the new lines: the exit goes
  out all the same.

Nothing here endorses the subscription that serves these exits (BUG-22 is the
owner's decision 58). They are what a line must leave alone.
"""
import datetime as dt

import pytest

import trader.strategy.strategy_runtime as runtime_module
from test_runtime_authority_machine import _armed_and_running, _environment  # noqa: F401  (autouse fixture)
from test_runtime_conid_exits import (  # noqa: F401  (running, _no_history_left_over: fixtures)
    HELD, NUMERIC, QUOTED_BESIDE_THE_INTEGERS, RECORDED, _a_start, _adopted, _bars, _beta_holds_the_listing,
    _exited, _no_history_left_over, _orders, _seen, _sold, _the_entry_is_written, _the_service_restarts,
    _the_trader_restarts, _tick_of_the_service, running)
from test_runtime_conid_identity import _its_code_answers
from test_runtime_declared_conid_unanswered import declared, said  # noqa: F401  (said: a fixture)
from test_runtime_executor_composition import service  # noqa: F401  (a fixture)
from trader.objects import Action

ANSWERED = f'(conId {NUMERIC}, 4391, ASX)'               # the listing whose TICKER the quoted number is


def _the_line_was_said(lines, name, *parts, times=1):
    about = [line for line in declared(lines.errors, name) if all(part in line for part in parts)]
    assert len(about) == times, (parts, lines.errors)


@pytest.fixture(params=['the lines are said', 'the log fails on them'])
def log(request, monkeypatch, said):
    """Each exit twice: with the lines said, and with a logger that raises on
    every one of them. ``log.check(...)`` asserts a line only where one can be
    said."""
    fails = request.param == 'the log fails on them'
    if fails:
        spied = runtime_module.logging.error

        def broken(message, *args, **kwargs):
            if 'declares conId' in str(message):
                raise RuntimeError('the log cannot be written')
            return spied(message, *args, **kwargs)
        monkeypatch.setattr(runtime_module.logging, 'error', broken)

    def check(name, *parts, times=1):
        if not fails:
            _the_line_was_said(said, name, *parts, times=times)
    said.check = check
    return said


class TestAStartOfTheServiceWithTheHoldingOnTheListingThatAnswered:
    """``conids: [1111, 2222, 3333, '4391']``; 5 of the listing whose ticker is
    4391 were left behind by a previous process. The start says the line."""

    def test_the_max_hold_exit_at_second_180(self, service, tmp_path, monkeypatch, log):
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=3, backfill_seconds=90)

        assert seen.sent == [(180, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen
        assert seen.trader.first_asked(NUMERIC) == 0, 'its feed is asked for by the startup, as before'
        log.check('watcher', 'conId "4391"', ANSWERED, 'not that instrument')

    def test_the_flatten_by_time_at_second_120(self, service, tmp_path, monkeypatch, log):
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, close_by_time=dt.time(20, 41), backfill_seconds=90, seconds=130)

        assert seen.sent == [(120, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen
        log.check('watcher', 'conId "4391"', ANSWERED)

    def test_the_exit_beside_a_working_broker_stop(self, service, tmp_path, monkeypatch, log):
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=3, backfill_seconds=90, stop_pct=8)

        stop, = seen.stops_before
        assert seen.sent == [(180, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen
        assert seen.stops_placed == [(NUMERIC, 5.0)], 'the one stop is the previous process\'s: none is added'
        assert seen.cancels == [stop] and seen.stops == [], 'cancelled by the exit and by nothing else'
        log.check('watcher', 'conId "4391"', ANSWERED)

    def test_the_exit_that_counts_the_bars_a_real_backfill_fetched(self, service, tmp_path, monkeypatch, log):
        """Down for fifteen bars, twenty to hold: the backfill - the third place
        that resolves the quoted conId - fetches the listing's history, and the
        line is not said a second time by it."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=20, down_bars=15, seconds=310)

        assert seen.at_start.history_requested == [1111, 2222, 3333, NUMERIC]
        assert seen.sent == [(300, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen
        log.check('watcher', 'conId "4391"', ANSWERED)


def test_a_start_with_the_holding_on_a_declared_instrument_and_a_quoted_conid_nothing_answers(
        service, tmp_path, monkeypatch, log):
    """The catalogue holds no listing whose ticker is 4391. The start says that
    nothing answered the text (and, as it always did, puts the strategy in
    ERROR); the adopted holding on BHP is exited all the same."""
    seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, numeric_ticker=False,
                    adopted=True, max_hold_bars=2, seconds=210, step=30)

    assert _exited(seen, 'BHP', 7.0), seen
    log.check('watcher', 'conId "4391"', 'answered with nothing')
    log.check('watcher', 'conId "4391"', 'no row')            # and the first reconcile pass, its own line


class TestTheReconcilePass:
    def test_the_time_exit_of_a_retired_strategys_adopted_holding_after_a_trader_restart(self, running, log):
        """alpha's wrong subscription is what asks the restarted trader for the
        listing's feed again; beta's holding on it is exited while it ticks."""
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _beta_holds_the_listing(stack)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        stack.entries.pop('beta')
        stack.apply()
        _tick_of_the_service(stack)
        assert stack.runtime.get_strategy('beta') is None, 'nothing is loaded under its name any more'

        _the_trader_restarts(stack, trader)
        assert NUMERIC in trader.publishing, 'the listing is asked for again'
        _bars(stack, trader, 6, NUMERIC)

        assert _sold(stack, 'RIO', 5.0, NUMERIC, name='beta'), _seen(stack)
        log.check('alpha', 'conId "4391"', ANSWERED, 'not that instrument')

    def test_the_time_exit_after_a_service_restart_with_a_quoted_conid_nothing_answers(self, running, log):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _adopted(stack, max_hold_bars=2)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)

        _the_service_restarts(stack)
        _bars(stack, trader, 5)

        assert _sold(stack), _seen(stack)
        log.check('alpha', 'conId "4391"', 'no row', times=2)   # once per process: before the restart and after

    def test_the_strategys_own_sell_of_what_it_bought(self, running, log):
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        assert _its_code_answers(stack, trader, HELD, Action.BUY) >= 1
        assert _orders(stack) == [('BUY', 'BHP', 5, 'alpha')] and stack.sdk.broker == {HELD: 5}

        _tick_of_the_service(stack)
        assert _its_code_answers(stack, trader, HELD, Action.SELL) >= 1

        assert _orders(stack)[1:] == [('SELL', 'BHP', 5.0, 'alpha')] and stack.sdk.broker[HELD] == 0, _seen(stack)
        assert stack.flat('alpha', HELD)
        log.check('alpha', 'conId "4391"', ANSWERED)
