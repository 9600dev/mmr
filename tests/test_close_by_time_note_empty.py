"""A close-by time that is empty or zero is said to be no time rule (unit C43, BUG-319).

``close_by_time`` is tested by truthiness twice on its way to a holding: in the strategy's
own process, where the signal is flattened for the pipe (``signal_codec.signal_to_wire``),
and in the executor, where the entry's record is built (``AutoExecutor._execute_open``). A
value that is not a time and is empty or zero - ``''``, ``0``, ``False`` - is read as "no
time rule" by both. The entry opens, the holding has no flatten-by-time, and until this unit
no line said so. Decision 8 of 2026-12-13 keeps that outcome ("no order refused") and asks
for an ERROR when a rule is dropped.

What is pinned here, on both paths:

  * as found and unchanged: the entry opens, the stored rule is none, the worker delivers
    the signal with close-by time none and keeps serving;
  * new: one ERROR, ``close_by_time=<value> is not a time of day: the holding has no time
    exit``, once per strategy, instrument and value - not once per bar;
  * midnight is a time and is kept, with no line; a SELL is not examined;
  * the note travels BESIDE the signal in the worker's response, and what the parent does
    with a note that is not one is nothing.

The in-process half runs the real stack of ``native_protection_owner`` (MMR's propose and
approve, the RPC handlers, the Trader over a fake broker transport, the real executor and
its journals); the other half sends real signals through real spawned workers.
"""
import datetime as dt
import hashlib
import json
import logging
import queue
import textwrap
from types import SimpleNamespace

import pandas as pd
import pytest

import trader.strategy.callback_worker as callback_worker
from test_auto_executor import (  # noqa: F401  (fixtures: the real SDK, proposal store, RPC handlers and Trader)
    AWARE_TS, TS, native_protection_owner, native_submit_owner)
from test_exit_rule_record_exits_at_the_broker import _at, a_strategy_holding_with_its_stop, at_the_broker
from trader.objects import Action, BarSize
from trader.strategy.callback_worker import StrategyCallbackWorker, _result_response, _signal_from_dict
from trader.strategy.signal_handoff import build_signal_work
from trader.trading.signal_codec import close_by_time_note
from trader.trading.strategy import Signal, StrategyContext, StrategyState

EMPTY_OR_ZERO = {"''": '', '0': 0, 'False': False}
SYDNEY_BAR = AWARE_TS.tz_convert('Australia/Sydney')


def the_line_for(shown):
    return f'close_by_time={shown} is not a time of day: the holding has no time exit'


def said_by(caplog, logger, level=logging.WARNING):
    return [(record.levelname, record.getMessage()) for record in caplog.records
            if record.name == logger and record.levelno >= level]


# ---------------------------------------------------------------------------
# The rule itself
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('shown', list(EMPTY_OR_ZERO))
def test_a_value_that_is_no_time_and_is_empty_or_zero_is_named(shown):
    assert close_by_time_note(EMPTY_OR_ZERO[shown], SYDNEY_BAR) == {
        'level': 'ERROR', 'value': shown, 'text': the_line_for(shown)}


@pytest.mark.parametrize('value', [None, dt.time(0, 0), dt.time(15, 45), dt.time(9, 30, 15, 500)],
                         ids=['no rule', 'midnight', 'a time of day', 'a time with microseconds'])
def test_no_rule_and_a_time_of_day_lose_nothing(value):
    assert close_by_time_note(value, SYDNEY_BAR) is None


@pytest.mark.parametrize('value', ['15:45', 1, 1545, dt.datetime(2026, 7, 6, 15, 45), [15, 45]],
                         ids=['text', 'one', 'a number', 'a date and time', 'a list'])
def test_a_value_the_conversion_itself_fails_on_or_hands_on_gets_no_note(value):
    """These are not read as "no rule": ``isoformat`` fails on them, or the reader of its
    text refuses it. Those failures are reported where they happen; this note is not theirs."""
    assert close_by_time_note(value, SYDNEY_BAR) is None


def test_the_value_shown_is_bounded():
    class Empty(str):
        def __repr__(self):
            return 'x' * 5000
    note = close_by_time_note(Empty(''), SYDNEY_BAR)
    assert len(note['value']) == 120 and len(note['text']) < 200


def test_a_value_whose_truth_cannot_be_read_gets_no_note_and_does_not_raise():
    class NoTruth:
        def __bool__(self):
            raise RuntimeError('no truth value')
    assert close_by_time_note(NoTruth(), SYDNEY_BAR) is None


# ---------------------------------------------------------------------------
# In-process: the executor says it where it builds the entry's record
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('shown', list(EMPTY_OR_ZERO))
def test_in_process_the_entry_opens_with_no_time_rule_and_one_error_says_so(
        native_protection_owner, monkeypatch, caplog, shown):
    ctx = native_protection_owner
    conid = ctx.contract.conId
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        held = a_strategy_holding_with_its_stop(ctx, monkeypatch, dict(close_by_time=EMPTY_OR_ZERO[shown]))

    # as found: the entry opened, its stop is working, the holding has no time rule
    assert at_the_broker(ctx) == [(1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'),
                                  (2, 'SELL', 'STP', 4.0, 'exit', 'Submitted')]
    assert held['close_by_time'] is None
    opening, = ctx.manager.intents.all(strategy=ctx.owner, conid=conid, kind='OPEN')
    assert opening['payload']['close_by_time'] is None and opening['status'] == 'FILLED'
    # new: it is said, once
    assert said_by(caplog, 'auto_executor') == [
        ('ERROR', f'auto-executor: {ctx.owner} conId {conid}: {the_line_for(shown)} (once for this value)')]


def test_in_process_it_is_said_once_per_strategy_instrument_and_value_not_once_per_entry(
        native_protection_owner, monkeypatch, caplog):
    ctx = native_protection_owner
    conid = ctx.contract.conId
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        a_strategy_holding_with_its_stop(ctx, monkeypatch, dict(close_by_time=''))
        first = said_by(caplog, 'auto_executor')
        assert len(first) == 1

        # the same strategy and value again (a pyramid add would be the same call): nothing more
        ctx.manager._say_exit_rule_note(ctx.work(close_by_time='', bar_ts=TS + pd.Timedelta(minutes=1)))
        assert said_by(caplog, 'auto_executor') == first

        # another value: a line of its own
        ctx.manager._say_exit_rule_note(ctx.work(close_by_time=0))
        # another strategy on the same instrument: a line of its own, through a real entry
        ctx.manager._process_signal(ctx.work(strategy_name='another_strategy', quantity=3, close_by_time=''))

    assert said_by(caplog, 'auto_executor') == first + [
        ('ERROR', f'auto-executor: {ctx.owner} conId {conid}: {the_line_for("0")} (once for this value)'),
        ('ERROR', f'auto-executor: another_strategy conId {conid}: {the_line_for(repr(""))} (once for this value)')]
    assert [row[1:5] for row in at_the_broker(ctx)] == [
        ('BUY', 'MKT', 4.0, 'opening'), ('SELL', 'STP', 4.0, 'exit'), ('BUY', 'MKT', 3.0, 'opening')]


@pytest.mark.parametrize('rule', [dict(), dict(close_by_time=dt.time(0, 0)), dict(close_by_time=dt.time(15, 45))],
                         ids=['no rule', 'midnight', 'a time of day'])
def test_in_process_a_rule_that_is_kept_is_kept_and_nothing_is_said(native_protection_owner, monkeypatch, caplog, rule):
    ctx = native_protection_owner
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        held = a_strategy_holding_with_its_stop(ctx, monkeypatch, rule)
    assert held['close_by_time'] == rule.get('close_by_time')
    assert said_by(caplog, 'auto_executor') == []


def test_a_report_that_fails_does_not_cost_the_entry(native_protection_owner, monkeypatch, caplog):
    """The line is a report: were the rule itself to raise, the entry opens as it did."""
    import trader.strategy.auto_executor as auto_executor

    def raises(*_args):
        raise RuntimeError('the note could not be made')
    monkeypatch.setattr(auto_executor, 'close_by_time_note', raises)
    ctx = native_protection_owner
    held = a_strategy_holding_with_its_stop(ctx, monkeypatch, dict(close_by_time=''))
    assert held['close_by_time'] is None


# ---------------------------------------------------------------------------
# The strategy's process: a note beside the signal
# ---------------------------------------------------------------------------

FRAME = pd.DataFrame({'close': [0.0]}, index=pd.DatetimeIndex(['2026-09-08T16:00:00Z'], name='date'))


def _signal(**changes):
    values = dict(source_name='orb', action=Action.BUY, probability=0.6, risk=0.4, quantity=3.0,
                  date_time=dt.datetime(2026, 9, 8, 14, 30))
    values.update(changes)
    return Signal(**values)


@pytest.mark.parametrize('shown', list(EMPTY_OR_ZERO))
def test_the_child_puts_the_note_beside_the_signal_and_the_signal_is_as_it_was(shown):
    response = _result_response(_signal(close_by_time=EMPTY_OR_ZERO[shown]), FRAME, {})
    assert set(response) == {'kind', 'signal', 'note'}
    assert response['kind'] == 'result' and response['signal']['close_by_time'] is None
    assert response['signal'] == callback_worker._signal_dict(_signal(close_by_time=EMPTY_OR_ZERO[shown]))
    assert response['note'] == {'level': 'ERROR', 'value': shown, 'text': the_line_for(shown)}
    assert json.loads(json.dumps(response)) == response, 'the note is plain JSON'


@pytest.mark.parametrize('signal', [
    None,
    _signal(),
    _signal(close_by_time=dt.time(0, 0)),
    _signal(close_by_time=dt.time(15, 45), max_hold_bars=20),
    _signal(action=Action.SELL, close_by_time=''),            # only an entry reads the rule
], ids=['no signal', 'no rule', 'midnight', 'a rule', 'a SELL'])
def test_a_response_with_nothing_to_say_has_exactly_the_two_keys_it_always_had(signal):
    assert _result_response(signal, FRAME, {}) == {'kind': 'result', 'signal': callback_worker._signal_dict(signal)}


def test_a_note_that_cannot_be_made_costs_the_response_nothing(monkeypatch):
    import trader.trading.signal_codec as signal_codec

    def raises(*_args):
        raise RuntimeError('the note could not be made')
    monkeypatch.setattr(signal_codec, 'close_by_time_note', raises)
    signal = _signal(close_by_time='')
    assert _result_response(signal, FRAME, {}) == {'kind': 'result', 'signal': callback_worker._signal_dict(signal)}
    assert _result_response(signal, None, {}) == {'kind': 'result', 'signal': callback_worker._signal_dict(signal)}


def _a_worker(tmp_path, name='orb'):
    context = StrategyContext(
        name=name, bar_size=BarSize.Mins1, conids=[123], universe=None, historical_days_prior=0, paper_only=True,
        storage=SimpleNamespace(duckdb_path=str(tmp_path / 'history.duckdb')), universe_accessor=None,
        logger=logging.getLogger('note-test'), params={}, deployment_generation='generation-1')
    return StrategyCallbackWorker(str(tmp_path / 'never_started.py'), 'hash', 'Never', context)


NOT_A_NOTE = [
    'ERROR', 7, ['ERROR', 'x', 'y'], {}, {'level': 'ERROR'}, {'level': 'CRITICAL', 'value': 'v', 'text': 't'},
    {'level': 'ERROR', 'value': 7, 'text': 't'}, {'level': 'ERROR', 'value': 'v', 'text': None},
    {'level': ['ERROR'], 'value': 'v', 'text': 't'},
]


def test_the_parent_says_a_note_once_per_instrument_level_and_value(tmp_path, monkeypatch, caplog):
    import trader.container as container
    monkeypatch.setattr(container, 'MMR_CONFIG_DIR', tmp_path / 'config')
    worker = _a_worker(tmp_path)
    note = close_by_time_note('', SYDNEY_BAR)
    with caplog.at_level(logging.WARNING, logger='strategy_runtime'):
        for _bar in range(5):
            worker._say_note(123, dict(note))
        worker._say_note(456, dict(note))                               # another instrument
        worker._say_note(123, close_by_time_note(0, SYDNEY_BAR))        # another value
        worker._say_note(123, None)
        for not_a_note in NOT_A_NOTE:                                    # dropped, and never raised on
            worker._say_note(123, not_a_note)
        worker._say_note([123], dict(note))                              # an instrument that cannot be a key
    tail = " (said by the strategy's process, where the value was whole; once for this value)"
    assert said_by(caplog, 'strategy_runtime') == [
        ('ERROR', f'strategy orb conId 123: {the_line_for(repr(""))}{tail}'),
        ('ERROR', f'strategy orb conId 456: {the_line_for(repr(""))}{tail}'),
        ('ERROR', f'strategy orb conId 123: {the_line_for("0")}{tail}')]


def test_the_parent_stops_saying_new_notes_after_a_bound_and_says_that_once(tmp_path, monkeypatch, caplog):
    """The child is the strategy's process: what it sends is bounded by the parent."""
    import trader.container as container
    monkeypatch.setattr(container, 'MMR_CONFIG_DIR', tmp_path / 'config')
    worker = _a_worker(tmp_path)
    with caplog.at_level(logging.WARNING, logger='strategy_runtime'):
        for number in range(200):
            worker._say_note(123, {'level': 'ERROR', 'value': f'value {number}', 'text': 'x' * 5000})
    said = said_by(caplog, 'strategy_runtime')
    assert [level for level, _text in said] == ['ERROR'] * 32 + ['WARNING']
    assert said[-1][1] == ('strategy orb: 32 different notes about its signals have been said; no further ones '
                           'are logged for this worker')
    assert all(len(text) < 800 for _level, text in said)


# ---------------------------------------------------------------------------
# Real spawned workers
# ---------------------------------------------------------------------------

_STRATEGY = '''
    import datetime as dt
    from zoneinfo import ZoneInfo
    from trader.trading.strategy import Strategy, Signal
    from trader.objects import Action

    class Isolated(Strategy):
        def on_prices(self, prices):
            return CASES[int(prices['close'].iloc[-1])](self)

    CASES = [{cases}]
'''


@pytest.fixture
def spawn(tmp_path, monkeypatch):
    """Real workers; ``start(params, *expressions)``: the strategy answers bar N (the close
    of the bar) with expression N."""
    import trader.container as container
    monkeypatch.setattr(container, 'MMR_CONFIG_DIR', tmp_path / 'config')
    workers = []

    def start(params, *expressions):
        path = tmp_path / f'strategy_{len(workers)}.py'
        path.write_text(textwrap.dedent(_STRATEGY).replace(
            '{cases}', ', '.join(f'lambda self: {expression}' for expression in expressions)))
        context = StrategyContext(
            name='Isolated', bar_size=BarSize.Mins1, conids=[123], universe=None, historical_days_prior=0,
            paper_only=True, storage=SimpleNamespace(duckdb_path=str(tmp_path / 'history.duckdb')),
            universe_accessor=None, logger=logging.getLogger('note-test'),
            params=dict(params), deployment_generation='generation-1')
        worker = StrategyCallbackWorker(str(path), hashlib.sha256(path.read_bytes()).hexdigest(), 'Isolated',
                                        context, callback_timeout_s=60, startup_timeout_s=240)
        workers.append(worker)
        worker.wait_ready()
        return worker

    yield start
    for worker in workers:
        worker.stop()


def answer(worker, case, minute=0):
    """The signal delivered for one bar whose close selects the strategy's answer."""
    reported = queue.Queue()
    frame = pd.DataFrame({'open': [100.0], 'high': [101.0], 'low': [99.0], 'close': [float(case)], 'volume': [5.0]},
                         index=pd.DatetimeIndex([f'2026-09-08T16:{minute:02d}:00Z'], name='date'))
    assert worker.submit(123, frame, frame.index[-1], 'generation-1',
                         lambda result: reported.put(('result', result)),
                         lambda failure: reported.put(('failure', failure)))
    kind, result = reported.get(timeout=120)
    assert kind == 'result', f'the worker failed: {result.error_type}: {result.message}'
    assert reported.empty() and not worker.failed
    return result.signal


@pytest.mark.timeout(300)
def test_through_a_real_worker_the_signal_arrives_with_no_rule_the_worker_serves_on_and_it_is_said_once(
        spawn, caplog):
    worker = spawn({},
                   "Signal(self.name, Action.BUY, 0.6, 0.4, quantity=3, close_by_time='')",
                   "Signal(self.name, Action.BUY, 0.6, 0.4, quantity=3, close_by_time=0)",
                   "Signal(self.name, Action.BUY, 0.6, 0.4, quantity=3, close_by_time=False)",
                   "Signal(self.name, Action.BUY, 0.6, 0.4, quantity=3, close_by_time=dt.time(0, 0))",
                   "Signal(self.name, Action.SELL, 0.6, 0.4, close_by_time='')")
    with caplog.at_level(logging.WARNING, logger='strategy_runtime'):
        for bar in range(3):                                   # the same answer on three bars
            delivered = answer(worker, 0, minute=bar)
            # as found: delivered, with close-by time none
            assert (delivered.action, delivered.quantity, delivered.close_by_time) == (Action.BUY, 3, None)
        assert answer(worker, 1, minute=3).close_by_time is None
        assert answer(worker, 2, minute=4).close_by_time is None
        assert answer(worker, 3, minute=5).close_by_time == dt.time(0, 0), 'midnight is a time'
        assert answer(worker, 4, minute=6).close_by_time is None, 'a SELL: delivered, not examined'
        assert answer(worker, 0, minute=7).close_by_time is None, 'the worker is still serving'
    tail = " (said by the strategy's process, where the value was whole; once for this value)"
    assert said_by(caplog, 'strategy_runtime') == [
        ('ERROR', f'strategy Isolated conId 123: {the_line_for(shown)}{tail}') for shown in EMPTY_OR_ZERO]


@pytest.mark.timeout(300)
def test_what_a_real_worker_delivered_opens_the_entry_with_no_time_rule_and_the_executor_adds_no_second_line(
        spawn, native_protection_owner, monkeypatch, caplog):
    """The two halves joined by the real hand-off: the worker's signal becomes the executor's
    work through ``build_signal_work``, and the entry is placed through the real stack."""
    ctx = native_protection_owner
    worker = spawn({}, "Signal(self.name, Action.BUY, 0.6, 0.4, quantity=4, close_by_time='')")
    with caplog.at_level(logging.WARNING):
        delivered = answer(worker, 0)
        deployment = SimpleNamespace(params={}, auto_execute=True, paper_only=False, pyramid_max_adds=0,
                                     trade_amount=0.0, manifest_allowed_conids=None, manifest_direction=None,
                                     manifest_max_opens_per_day=None, manifest_max_opens_per_hour=None,
                                     deployment_generation='')
        work = build_signal_work(delivered, deployment, StrategyState.RUNNING, ctx.contract.conId, AWARE_TS,
                                 name=ctx.owner, bar_size=BarSize.Mins1)
        assert work.close_by_time is None
        _at(ctx, monkeypatch, TS)
        ctx.manager._process_signal(work)
        opening, = ctx.server.placed
        ctx.fill(opening)
        for _pass in range(3):
            ctx.manager.manage_positions()
    assert at_the_broker(ctx) == [(1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'),
                                  (2, 'SELL', 'STP', 4.0, 'exit', 'Submitted')]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['close_by_time'] is None
    assert len(said_by(caplog, 'strategy_runtime')) == 1
    assert said_by(caplog, 'auto_executor') == []
