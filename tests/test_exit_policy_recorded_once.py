"""A holding's exit policy is written into its record once, while its strategy is loaded (D76).

Owner decision 58 ("decouple exits, then strict") and decision 22 ("retired
(no more signals; time exits and stop remain)") together must not cost a
holding its time exit. A holding adopted with ``mmr strategies adopt``, or
attributed before exit policies were recorded, has no bar interval and no
session of its own: the runtime takes both from the strategy LOADED under its
name and defers its time exits when none is. After a restart in which that
strategy does not load (its entry refused, removed, failing) there was
nothing to evaluate its time exit on.

The rules, one test (or more) each:

1. While a strategy is loaded under the holding's name, the interval and
   session the management pass USED for it are written into the holding's
   record, once - by the executor's worker, never by the runtime's pass.
   Nothing is evaluated differently in that pass.
2. A later start of the service reads them where the holding's time exits were
   deferred: with NO strategy loaded under its name. A strategy that does load
   is what they are evaluated on, exactly as before the unit - the record is
   never read in place of what a loaded strategy declares, nor in a process
   that had one loaded (the deployment it retired carries the rule), nor
   before the start-up load of strategy_runtime.yaml has returned.
3. Nothing is ever recorded from an entry that did not load, from a default,
   or without a strategy: such a holding stays deferred, with the ERROR.
4. The record is written under the executor's account gate: a holding of
   another account is not touched.

What reaches the broker, old tree against new, is
tests/test_exit_policy_recorded_once_exits.py. What the process that WROTE the
record goes on doing with the holding (it reads it as it found it; the retired
deployment carries the rule) is held by tests/test_runtime_deferral_said.py,
which this unit leaves as it is.
"""
import datetime as dt
import logging
import math

import pytest

from stale_state_support import LIVE, WDS
from test_executor_account_exits import ALPHA, Stack as AccountStack, trader_moves_to
from test_runtime_authority_machine import _armed_and_running, _environment  # noqa: F401  (an autouse fixture)
from test_runtime_conid_exits import (  # noqa: F401  (running, _no_history_left_over: fixtures)
    NUMERIC, _adopted, _manage, _no_history_left_over, _the_service_restarts, _tick_of_the_service, running)
from trader.objects import BarSize
from trader.strategy.auto_executor import AutoExecState
from trader.trading.strategy import StrategyState

RECORDED = 'is recorded with the holding'
DEFERRED = 'time exits are deferred'
# Neither a default of the runtime (one minute, New York) nor of anything else.
FIVE_MINUTES, SYDNEY = 300.0, 'Australia/Sydney'


def _beta(stack, bar_size='5 mins', session=SYDNEY, **changes):
    return stack.entry('beta', conids=[NUMERIC], bar_size=bar_size,
                       params={'THRESHOLD': 5, 'SESSION_TZ': session}, **changes)


def _on_record(state, name='beta', conid=NUMERIC):
    """What the holding's own row says about its interval and session."""
    return tuple(state.db.execute(
        "SELECT exit_bar_size_seconds, exit_session_tz FROM auto_exec_positions "
        "WHERE strategy=? AND conid=? AND status='OPEN'", [name, conid], fetch='one'))


def _context(stack):
    context = stack.runtime._managed_contexts[('beta', NUMERIC)]
    return context.bar_size, context.params['SESSION_TZ']


def _adopted_beside_its_strategy(stack):
    """'beta' is loaded on five-minute bars and the Sydney session, and holds 5
    of the listing by adoption: no interval, no session of its own."""
    _armed_and_running(stack)
    stack.entries['beta'] = _beta(stack)
    stack.apply()
    assert stack.runtime.enable_strategy('beta') == StrategyState.RUNNING
    _adopted(stack, name='beta', conid=NUMERIC, quantity=5, max_hold_bars=3)


def _said(caplog, words):
    return [record for record in caplog.records if words in record.getMessage()]


# -- rule 1 ------------------------------------------------------------------------

def test_what_the_pass_used_is_written_into_the_record_once_and_by_the_executors_worker(running, caplog):
    stack, trader = running(numeric_ticker=True)
    caplog.set_level(logging.INFO)
    _adopted_beside_its_strategy(stack)
    assert _on_record(stack.executor.state) == (None, None)

    # The runtime's pass: the context it builds is the one it always built...
    _manage(stack)
    assert _context(stack) == (BarSize.Mins5, SYDNEY)
    # ...and it has written NOTHING: the record is the executor's, and its worker's.
    assert _on_record(stack.executor.state) == (None, None), 'written by the runtime\'s pass'
    assert _said(caplog, RECORDED) == []

    # The executor's next management pass, on its worker.
    _manage(stack)
    assert _on_record(stack.executor.state) == (FIVE_MINUTES, SYDNEY)
    assert _context(stack) == (BarSize.Mins5, SYDNEY), 'nothing is evaluated differently'

    for _ in range(4):
        _tick_of_the_service(stack)
    said = _said(caplog, RECORDED)
    assert len(said) == 1 and said[0].levelno == logging.INFO, [r.getMessage() for r in said]
    assert 'beta conId {}'.format(NUMERIC) in said[0].getMessage()
    assert _on_record(stack.executor.state) == (FIVE_MINUTES, SYDNEY)


def test_what_a_reloaded_strategy_declares_later_does_not_replace_the_record_in_the_same_process(running):
    """The entry is edited while the service runs - fifteen-minute bars, London.
    The runtime hands that over every second; the record keeps what was
    written first."""
    stack, trader = running(numeric_ticker=True)
    _adopted_beside_its_strategy(stack)
    _manage(stack)
    _manage(stack)
    assert _on_record(stack.executor.state) == (FIVE_MINUTES, SYDNEY)

    stack.entries['beta'] = _beta(stack, bar_size='15 mins', session='Europe/London')
    stack.apply()
    assert stack.runtime.get_strategy('beta') is not None
    for _ in range(3):
        _tick_of_the_service(stack)

    assert _on_record(stack.executor.state) == (FIVE_MINUTES, SYDNEY)


# -- rule 2 ------------------------------------------------------------------------

NOT_LOADED = {
    'removed from the file': lambda stack: stack.entries.pop('beta'),
    'refused (no class name)': lambda stack: stack.entries.update(beta=_beta(stack, class_name='')),
    'failing inside the loader (weekly bars)': lambda stack: stack.entries.update(beta=_beta(stack, bar_size='1 week')),
}


@pytest.mark.parametrize('how', sorted(NOT_LOADED))
def test_after_a_restart_in_which_its_strategy_does_not_load_the_record_is_what_its_exits_run_on(
        running, caplog, how):
    """Before: no managed context, 'time exits are deferred', and no time exit."""
    stack, trader = running(numeric_ticker=True)
    _adopted_beside_its_strategy(stack)
    _manage(stack)
    _manage(stack)

    NOT_LOADED[how](stack)
    stack.write()
    with caplog.at_level(logging.ERROR):
        _the_service_restarts(stack)
        for _ in range(3):                       # a load that fails inside the loader is tried three times
            _tick_of_the_service(stack)

    assert stack.runtime.get_strategy('beta') is None, 'nothing is loaded under its name'
    assert stack.runtime._load_retry_pending() == [], 'and no load is still to be tried'
    assert _context(stack) == (BarSize.Mins5, SYDNEY)
    assert _said(caplog, DEFERRED) == [], caplog.text
    record, = [row for row in stack.executor.managed_positions() if row['strategy_name'] == 'beta']
    # Under keys of its own: the holding's OPEN intent still states none.
    assert (record['bar_size_seconds'], record['session_tz']) == (None, None)
    assert (record['recorded_bar_size_seconds'], record['recorded_session_tz']) == (FIVE_MINUTES, SYDNEY)


def _restarted_on_fifteen_minute_bars_and_the_london_session(stack):
    _adopted_beside_its_strategy(stack)
    _manage(stack)
    _manage(stack)
    assert _on_record(stack.executor.state) == (FIVE_MINUTES, SYDNEY)
    stack.entries['beta'] = _beta(stack, bar_size='15 mins', session='Europe/London')
    stack.write()
    _the_service_restarts(stack)
    for _ in range(3):
        _tick_of_the_service(stack)
    assert stack.runtime.get_strategy('beta').bar_size == BarSize.Mins15


def test_after_a_restart_in_which_its_strategy_loads_the_loaded_strategy_is_used_and_not_the_record(running):
    """As before the unit: a holding whose OPEN intent states no policy is
    evaluated on what the strategy loaded under its name declares. Reading the
    record here sent a time exit at another minute than the base tree
    (tests/test_exit_policy_recorded_once_exits.py). The record stays what was
    written first, and is not asked for again."""
    stack, trader = running(numeric_ticker=True)
    _restarted_on_fifteen_minute_bars_and_the_london_session(stack)

    assert _context(stack) == (BarSize.Mins15, 'Europe/London')
    assert _on_record(stack.executor.state) == (FIVE_MINUTES, SYDNEY)
    assert not stack.executor._exit_policies_handed, 'a holding with a record is not handed over again'


def test_a_process_that_had_its_strategy_loaded_does_not_read_the_record_once_the_entry_is_removed(
        running, caplog):
    """As before the unit: the deployment that process retired carries the
    holding's rule, on what IT declared, and the deferral is said. The record
    (five minutes, Sydney) would replace it."""
    stack, trader = running(numeric_ticker=True)
    _restarted_on_fifteen_minute_bars_and_the_london_session(stack)

    stack.entries.pop('beta')
    with caplog.at_level(logging.ERROR):
        stack.apply()
        for _ in range(3):
            _tick_of_the_service(stack)

    assert stack.runtime.get_strategy('beta') is None
    assert ('beta', NUMERIC) not in stack.runtime._managed_contexts
    assert len(_said(caplog, DEFERRED)) == 1, caplog.text
    assert [retired.bar_size for retired in stack.runtime._retired_strategies
            if retired.name == 'beta'] == [BarSize.Mins15]


def test_the_record_made_first_is_what_a_later_start_without_the_strategy_runs_on(running, caplog):
    """Recorded on five-minute bars; restarted with the strategy on fifteen;
    restarted again with its entry removed. The record was written once - by
    the first process - and is what the third evaluates on."""
    stack, trader = running(numeric_ticker=True)
    _restarted_on_fifteen_minute_bars_and_the_london_session(stack)

    stack.entries.pop('beta')
    stack.write()
    with caplog.at_level(logging.ERROR):
        _the_service_restarts(stack)
        _tick_of_the_service(stack)

    assert stack.runtime.get_strategy('beta') is None
    assert _context(stack) == (BarSize.Mins5, SYDNEY)
    assert _said(caplog, DEFERRED) == [], caplog.text


def test_the_record_is_not_read_before_the_start_up_load_has_returned(running, caplog):
    """A service start runs its management passes before strategy_runtime.yaml
    is loaded: no strategy is loaded for any holding yet, and the one of this
    holding may be about to load on other bars. The holding waits, silently,
    as before; once the load has returned with nothing under its name the
    record is what its exits run on."""
    stack, trader = running(numeric_ticker=True)
    _adopted_beside_its_strategy(stack)
    _manage(stack)
    _manage(stack)
    stack.entries.pop('beta')
    stack.write()
    _the_service_restarts(stack)
    assert _context(stack) == (BarSize.Mins5, SYDNEY), 'the control: this harness has no start-up window'

    with caplog.at_level(logging.ERROR):
        stack.runtime._configuration_loaded_once = False      # _run_services, before its start-up load
        _manage(stack)
        assert ('beta', NUMERIC) not in stack.runtime._managed_contexts
        stack.runtime._configuration_loaded_once = True       # the load has returned: nothing under its name
        _manage(stack)
    assert _context(stack) == (BarSize.Mins5, SYDNEY)
    assert _said(caplog, DEFERRED) == [], caplog.text


def test_the_record_is_not_read_while_a_load_under_its_name_is_still_to_be_tried_again(running, caplog):
    """A load that fails is tried again by the next reconcile passes, three
    attempts in all. Until they are spent the strategy may still load - on
    other bars than the record's - so the holding waits, without a word; then
    the record is what its exits run on."""
    stack, trader = running(numeric_ticker=True)
    _adopted_beside_its_strategy(stack)
    _manage(stack)
    _manage(stack)
    stack.entries['beta'] = _beta(stack, bar_size='1 week')      # fails inside the loader
    stack.write()

    with caplog.at_level(logging.ERROR):
        stack.start()                                            # the first attempt
        assert stack.runtime._load_retry_pending() == ['beta']
        _manage(stack)
        assert ('beta', NUMERIC) not in stack.runtime._managed_contexts, 'read while a load is still to be tried'
        for _ in range(4):
            _tick_of_the_service(stack)
        assert stack.runtime._load_retry_pending() == []

    assert stack.runtime.get_strategy('beta') is None
    assert _context(stack) == (BarSize.Mins5, SYDNEY)
    assert _said(caplog, DEFERRED) == [], caplog.text


def test_a_load_that_fails_once_and_succeeds_when_tried_again_is_what_the_holding_runs_on(
        running, caplog, monkeypatch):
    """The restart finds the entry sound, on fifteen-minute bars; its first
    load fails for a passing reason (a busy host) and the next reconcile pass
    loads it. The record (five minutes, Sydney) is never what a context is
    built on meanwhile."""
    stack, trader = running(numeric_ticker=True)
    _adopted_beside_its_strategy(stack)
    _manage(stack)
    _manage(stack)
    stack.entries['beta'] = _beta(stack, bar_size='15 mins', session='Europe/London')
    stack.write()
    load, failed = type(stack.runtime).load_strategy, []

    def fails_once(runtime, **entry):
        if entry['name'] == 'beta' and not failed:
            failed.append('beta')
            runtime._note_load_failure('beta', 'V1', None, TimeoutError('the child missed its start deadline'))
            return None
        return load(runtime, **entry)
    monkeypatch.setattr(type(stack.runtime), 'load_strategy', fails_once)

    with caplog.at_level(logging.ERROR):
        stack.start()
        assert failed == ['beta'] and stack.runtime.get_strategy('beta') is None
        _manage(stack)
        assert ('beta', NUMERIC) not in stack.runtime._managed_contexts, 'read while a load is still to be tried'
        _tick_of_the_service(stack)                              # the reconcile pass tries again: it loads
        _manage(stack)

    assert stack.runtime.get_strategy('beta').bar_size == BarSize.Mins15
    assert _context(stack) == (BarSize.Mins15, 'Europe/London')
    assert _said(caplog, DEFERRED) == [], caplog.text
    assert _on_record(stack.executor.state) == (FIVE_MINUTES, SYDNEY)


# -- rule 3 ------------------------------------------------------------------------

NEVER_LOADED = {
    'no entry of that name': lambda stack: None,
    'an entry that is refused (no class name)': lambda stack: stack.entries.update(beta=_beta(stack, class_name='')),
    'an entry failing inside the loader (weekly bars)':
        lambda stack: stack.entries.update(beta=_beta(stack, bar_size='1 week')),
}


@pytest.mark.parametrize('entry', sorted(NEVER_LOADED))
def test_nothing_is_recorded_without_a_loaded_strategy_and_the_holding_stays_deferred(running, caplog, entry):
    """Not from the entry that did not load (five minutes, Sydney, is what it
    says), not a default, nothing: before a restart and after one."""
    stack, trader = running(numeric_ticker=True)
    _armed_and_running(stack)
    NEVER_LOADED[entry](stack)
    stack.apply()
    assert stack.runtime.get_strategy('beta') is None
    _adopted(stack, name='beta', conid=NUMERIC, quantity=5, max_hold_bars=3)

    with caplog.at_level(logging.INFO):
        for _ in range(3):
            _tick_of_the_service(stack)
        assert _on_record(stack.executor.state) == (None, None)
        assert ('beta', NUMERIC) not in stack.runtime._managed_contexts
        assert len(_said(caplog, DEFERRED)) == 1, caplog.text

        _the_service_restarts(stack)
        for _ in range(3):
            _tick_of_the_service(stack)
        assert _on_record(stack.executor.state) == (None, None)
        assert ('beta', NUMERIC) not in stack.runtime._managed_contexts
        assert len(_said(caplog, DEFERRED)) == 2, 'said again by the process that started'
        assert _said(caplog, RECORDED) == []


# -- the record itself ---------------------------------------------------------------

@pytest.fixture
def state(tmp_path):
    built = AutoExecState(str(tmp_path / 'holdings.duckdb'))
    built.record_open('alpha', 7, 3.0, dt.datetime(2026, 7, 6, 0, 39), None, None, 4)
    return built


def _epoch(state):
    return state.open_position('alpha', 7)['ownership_epoch']


def test_a_recorded_policy_is_never_overwritten(state):
    assert state.record_exit_policy('alpha', 7, _epoch(state), FIVE_MINUTES, SYDNEY) is True
    assert state.record_exit_policy('alpha', 7, _epoch(state), 60.0, 'UTC') is False
    assert _on_record(state, 'alpha', 7) == (FIVE_MINUTES, SYDNEY)


def test_the_record_is_the_holding_the_caller_saw_and_no_other(state):
    assert state.record_exit_policy('alpha', 7, 'another-epoch', FIVE_MINUTES, SYDNEY) is False
    assert state.record_exit_policy('alpha', 8, _epoch(state), FIVE_MINUTES, SYDNEY) is False
    assert state.record_exit_policy('other', 7, _epoch(state), FIVE_MINUTES, SYDNEY) is False
    epoch = _epoch(state)
    state.record_close('alpha', 7, 'CLOSED', 'sold')
    assert state.record_exit_policy('alpha', 7, epoch, FIVE_MINUTES, SYDNEY) is False, 'a closed holding'
    rows = state.db.execute('SELECT exit_bar_size_seconds, exit_session_tz FROM auto_exec_positions', fetch='all')
    assert [tuple(row) for row in rows] == [(None, None)]


@pytest.mark.parametrize('seconds,zone', [(math.nan, SYDNEY), (math.inf, SYDNEY), (0.0, SYDNEY), (-60.0, SYDNEY),
                                          (FIVE_MINUTES, ''), (FIVE_MINUTES, None)])
def test_what_is_not_an_interval_and_a_session_is_not_recorded(state, seconds, zone):
    with pytest.raises(ValueError):
        state.record_exit_policy('alpha', 7, _epoch(state), seconds, zone)
    assert _on_record(state, 'alpha', 7) == (None, None)


def test_a_database_written_before_the_unit_gains_the_two_fields_empty(tmp_path):
    """The migration: an existing holdings table has neither column."""
    path = str(tmp_path / 'older.duckdb')
    older = AutoExecState(path)
    older.record_open('alpha', 7, 3.0, dt.datetime(2026, 7, 6, 0, 39), None, None, 4)
    older.db.execute('ALTER TABLE auto_exec_positions DROP COLUMN exit_bar_size_seconds')
    older.db.execute('ALTER TABLE auto_exec_positions DROP COLUMN exit_session_tz')

    state = AutoExecState(path)

    positions, _ = state.ownership_snapshot([])
    assert [(row['bar_size_seconds'], row['session_tz']) for row in positions] == [(None, None)]
    assert state.open_position('alpha', 7)['quantity'] == 3.0


# -- rule 4 ------------------------------------------------------------------------

def test_a_holding_of_another_account_is_never_written(caplog):
    """Handed over while the trader was on the holdings' account; the trader is
    then restarted on another one. Nothing of the holding is written - by the
    pass that finds the switch, by a hand-over made after it, or by the
    recording step itself."""
    s = AccountStack('0', manual={LIVE: {WDS.conId: 500.0}})
    try:
        s.buy()
        s.manage()
        executor = s.executor
        epoch = executor.state.open_position(ALPHA, WDS.conId)['ownership_epoch']
        executor.record_exit_policy(ALPHA, WDS.conId, epoch, FIVE_MINUTES, SYDNEY)
        assert _on_record(executor.state, ALPHA, WDS.conId) == (None, None)

        trader_moves_to(s, LIVE)
        with caplog.at_level(logging.INFO):
            s.manage()
        assert executor._account_frozen() is not None
        assert _on_record(executor.state, ALPHA, WDS.conId) == (None, None)

        executor._exit_policies_handed.clear()
        executor.record_exit_policy(ALPHA, WDS.conId, epoch, FIVE_MINUTES, SYDNEY)
        assert not executor._exit_policies_handed, 'nothing is kept for another account\'s holding'
        executor._exit_policies_handed[(ALPHA, WDS.conId)] = (epoch, FIVE_MINUTES, SYDNEY)
        executor._record_exit_policies()
        assert _on_record(executor.state, ALPHA, WDS.conId) == (None, None)
        assert _said(caplog, RECORDED) == []
    finally:
        s.close()


def test_on_the_holdings_own_account_the_same_hand_over_is_written(caplog):
    """The control of the test above: without the switch the pass writes it."""
    s = AccountStack('0')
    try:
        s.buy()
        s.manage()
        executor = s.executor
        epoch = executor.state.open_position(ALPHA, WDS.conId)['ownership_epoch']
        executor.record_exit_policy(ALPHA, WDS.conId, epoch, FIVE_MINUTES, SYDNEY)
        assert _on_record(executor.state, ALPHA, WDS.conId) == (None, None)
        with caplog.at_level(logging.INFO):
            s.manage()
        assert _on_record(executor.state, ALPHA, WDS.conId) == (FIVE_MINUTES, SYDNEY)
        assert len(_said(caplog, RECORDED)) == 1
    finally:
        s.close()


def test_a_write_that_fails_is_said_once_and_stops_nothing(caplog, monkeypatch):
    """The record is not what a management pass is for: the pass ends as it
    always did, and the hand-over is simply made again."""
    s = AccountStack('0')
    try:
        s.buy()
        s.manage()
        executor = s.executor
        epoch = executor.state.open_position(ALPHA, WDS.conId)['ownership_epoch']

        def locked(*args):
            raise OSError('the holdings database is locked')
        write = executor.state.record_exit_policy
        monkeypatch.setattr(executor.state, 'record_exit_policy', locked)
        with caplog.at_level(logging.WARNING):
            for _ in range(3):
                executor.record_exit_policy(ALPHA, WDS.conId, epoch, FIVE_MINUTES, SYDNEY)
                s.manage()
        assert len(_said(caplog, 'could not be recorded with the holding')) == 1
        assert executor.managed_positions(), 'the pass still published its view'

        monkeypatch.setattr(executor.state, 'record_exit_policy', write)
        executor.record_exit_policy(ALPHA, WDS.conId, epoch, FIVE_MINUTES, SYDNEY)
        s.manage()
        assert _on_record(executor.state, ALPHA, WDS.conId) == (FIVE_MINUTES, SYDNEY)
    finally:
        s.close()
