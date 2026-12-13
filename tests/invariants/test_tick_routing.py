"""A strategy only ever sees, and so only ever trades, the instruments it declared.

    For ALL configurations and ALL interleavings of ticks, a deployment's
    ``on_prices`` (or its worker's ``submit``) is called only for an instrument in
    the set it declared - its integer ``conids`` and the members of its
    ``universe`` - with that instrument's own bars, each completed bar exactly
    once, and the ``SignalWork`` the executor is handed carries that conId and
    the deployment's name. A strategy that is not enabled - never enabled,
    disabled, failed, or retired by an edit of the file - is handed nothing,
    from the moment it stops being enabled. One that was enabled and is
    waiting for its history is handed its bars as a running one is, and
    nothing of its reaches the executor as a running strategy's.
    What a deployment HOLDS changes none of it: a strategy that is not
    enabled is handed nothing whether or not it has a position in the
    instrument that ticks, an enabled one is handed its bars whether or not
    it has one, and neither is ever handed the bars of an instrument that it
    holds and did not declare.

The harm is an order on the wrong instrument (H6). Nothing downstream checks the
conId of a signal against the deployment unless a manifest declares
``allowed_conids``: the executor trades ``SignalWork.conid``, and that is whatever
instrument the runtime dispatched.

Before this file the suite could not tell. Dispatching every tick to every
subscribed strategy, or to the subscribers of the first registered instrument,
passed every test that calls ``on_ticker_next``; the one test named for the
restriction ran a copy of the method defined in the test file.

Real ``StrategyRuntime``: real loader, real ``_reconcile_sync`` (which builds the
routing table from the configuration), real ``on_ticker_next`` (ticks -> bars ->
dispatch -> signal -> hand-off). The trader service is a stand-in that resolves
conIds, the executor records what it is handed, and in the process-isolated
variant the child process is a recorder.

Two regressions are pinned as ``xfail(strict)`` and name BUG-22: the definition a
strategy is subscribed to is never compared with the conId that was asked for,
and a quoted conId in the configuration is looked up as a TICKER. Both wait for
a decision. (A repair was built in the 2026-12 remediation and taken out again:
the wrong subscription is also what asks for a feed that time exits depend on
today. tests/test_runtime_conid_exits.py states those exits.)

"Not enabled" is said with care. The last sentence of the property used to read
"a strategy that is not running is handed nothing", and that is not what the
runtime does: a strategy whose own ``enable()`` answered WAITING_HISTORICAL_DATA
is not RUNNING, and it is handed every bar (``on_ticker_next`` names that state
beside RUNNING; ``_note_dropped_buy`` says what becomes of its BUYs). That is
what keeps its SELL - an exit - being computed while it waits. Nor was the
sentence tested: of the six states a strategy can be in, a tick found one in two
(RUNNING, and INSTALLED - never enabled), so the check on the state could be
widened to every state but INSTALLED, or narrowed to RUNNING alone, and nothing
failed. A later section of this file ("In whatever state") puts a strategy in
each state by the instruction or the failure that leads there, and says what
each is handed.

"Handed nothing" was then still said of strategies that HOLD nothing, and of no
others. In every test up to and including that section the executor stand-in
answers "no open position" to whatever it is asked and the runtime's record of
holdings is never built - which is the one configuration in which the runtime
has nothing left to do for a strategy that is stopped. For one that has a
position in the instrument that ticks it keeps position management alive (the
holding is told every bar, so that its time exits go on running), and it does
so one line above the check on the strategy's state. With that check moved
under the line above it by one level of indentation, or skipped for a strategy
that holds the instrument, a stopped strategy was handed every bar of what it
holds, its answers were published and handed to the executor, and nothing
failed in any test file that calls ``on_ticker_next``. Nor did anything there
fail when an ENABLED strategy stopped being handed bars the moment the
management loop had picked its holding up - the ordinary state of a strategy
in a position, whose exit is then never computed.

The last section ("Whatever it holds") gives the strategies positions: in the
instrument that ticks, in another one they declared, in one they never
declared; picked up by the management loop or not yet. It also says what the
HOLDING is told, because that is the other half of the same lines: its bars,
whatever became of its strategy - which is position management, and is not the
strategy being handed anything.
"""
import dataclasses
import os
import shutil
import tempfile
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
import yaml
from hypothesis import HealthCheck, given, settings, strategies as st
from hypothesis import event
from ib_async import Contract, Ticker

import trader.strategy.callback_worker as callback_worker_module
from trader.data.data_access import SecurityDefinition
from trader.data.duckdb_store import DuckDBConnection
from trader.data.universe import Universe, UniverseAccessor
from trader.strategy.callback_worker import CallbackResult
from trader.strategy.callback_worker import CallbackFailure
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import Signal, StrategyState
from trader.objects import Action

CONIDS = (11, 22, 33)
UNIVERSES = {'left': (11, 22), 'right': (33,)}
NAMES = ('a', 'b', 'c')
OPEN = pd.Timestamp('2026-09-08 14:00:00', tz='UTC')            # 10:00 in New York, a Tuesday

_ECHO = '''
from trader.trading.strategy import Strategy, Signal
from trader.objects import Action

class Echo(Strategy):
    """Buys on every bar and says which prices it was shown."""
    def on_prices(self, prices):
        return Signal(self.name, Action.BUY, 0.6, 0.4,
                      metadata={'closes': sorted({float(value) for value in prices['close']})})
'''


def _listing(conid, symbol=None, venue='NASDAQ'):
    return Contract(conId=conid, symbol=symbol or f'S{conid}', secType='STK', exchange='SMART', primaryExchange=venue)


class TraderService:
    """Resolves a conId to the listing with that conId, and nothing else."""

    def __init__(self, rows=None):
        self.rows = rows if rows is not None else {conid: [_listing(conid)] for conid in CONIDS}
        self.asked, self.published = [], []

    def get_status(self):
        return {'boot_id': 'boot'}

    def resolve_symbol(self, symbol):
        self.asked.append(symbol)
        return list(self.rows.get(symbol, []))

    def publish_contract(self, contract, delayed=False):
        self.published.append(contract.conId)


class RecordingChild:
    """Stands in for the child process of the process-isolated runtime: records
    what it was asked to compute and answers BUY at once."""
    seen = []

    def __init__(self, *, context, initial_state, **_):
        self.name = context.name
        self._ready = dict(effective_params=dict(context.params), effective_config_hash='c' * 64,
                           state=int(initial_state))
        self.pid, self.failed = 4242, False

    def start(self):
        pass

    def wait_ready(self):
        return dict(self._ready)

    def submit(self, conid, frame, bar_ts, generation, on_result, on_error, max_pending=None):
        type(self).seen.append((self.name, conid, bar_ts, sorted({float(value) for value in frame['close']})))
        on_result(CallbackResult(conid, bar_ts, generation, Signal(self.name, Action.BUY, 0.6, 0.4)))
        return True

    def stop(self):
        pass


def _service(directory, trader, isolated=False, universes=None):
    """A strategy runtime over temporary files, never connected to anything."""
    directory = Path(directory)
    (directory / 'strategies').mkdir(parents=True, exist_ok=True)
    (directory / 'strategies' / 'echo.py').write_text(_ECHO)
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime.strategies_directory = str(directory / 'strategies')
    runtime.strategy_config_file = str(directory / 'strategy_runtime.yaml')
    runtime.duckdb_path = str(directory / 'runtime.duckdb')
    runtime.history_duckdb_path = str(directory / 'history.duckdb')
    runtime.strategy_implementations, runtime.strategies, runtime.streams = [], {}, {}
    runtime._hist_bars, runtime._last_dispatched_bar = {}, {}
    runtime._oos_bars, runtime._oos_logged, runtime._oos_last = {}, set(), {}
    runtime._tick_retention_days = 2
    runtime._config_mtime = 0.0
    runtime.paper_trading = True
    runtime._published_conids, runtime._trader_boot_id = set(), None
    runtime._isolate_callbacks = isolated
    runtime.storage = None
    members = universes if universes is not None else UNIVERSES
    runtime.universe_accessor = SimpleNamespace(get=lambda name: SimpleNamespace(
        security_definitions=[_listing(conid) for conid in members[name]]))
    runtime.event_store = MagicMock()
    runtime.zmq_messagebus_client = MagicMock()
    runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: trader)
    runtime.handed = []
    runtime.auto_executor = SimpleNamespace(submit_signal=runtime.handed.append,
                                            open_entry_bar=lambda *args: None)
    return runtime


def _configure(runtime, entries):
    path = Path(runtime.strategy_config_file)
    path.write_text(yaml.safe_dump({'strategies': entries}))
    stamp = runtime._config_mtime + 1_700_000_000 + 10
    os.utime(path, (stamp, stamp))
    runtime._reconcile_sync()


def _entry(name, conids=(), universe=None):
    entry = dict(name=name, module='echo.py', class_name='Echo', bar_size='1 min', conids=list(conids),
                 historical_days_prior=0)
    if universe:
        entry['universe'] = universe
    return entry


def _tick(runtime, conid, when, volume):
    ticker = Ticker(contract=_listing(conid), time=when.to_pydatetime())
    ticker.last, ticker.volume = float(conid), volume          # every instrument trades at its own conId
    runtime.on_ticker_next(ticker)


def _routed(runtime, name):
    strategy = runtime.get_strategy(name)
    return sorted(conid for conid, subscribers in runtime.strategies.items() if strategy in subscribers)


@pytest.fixture(autouse=True)
def _a_recording_child_process(monkeypatch):
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    monkeypatch.setattr(callback_worker_module, 'StrategyCallbackWorker', RecordingChild)
    yield
    DuckDBConnection._instances.clear()


# ---------------------------------------------------------------------------
# The property.
# ---------------------------------------------------------------------------

_DEPLOYMENT = st.fixed_dictionaries({
    'conids': st.lists(st.sampled_from(CONIDS), unique=True, max_size=3),
    'universe': st.sampled_from([None, None, 'left', 'right']),
    'running': st.booleans(),
})


@settings(max_examples=60, deadline=None, suppress_health_check=list(HealthCheck))
@given(deployments=st.fixed_dictionaries({name: _DEPLOYMENT for name in NAMES}),
       steps=st.lists(st.tuples(st.sampled_from(CONIDS), st.integers(min_value=1, max_value=45)),
                      min_size=6, max_size=45),
       isolated=st.booleans())
def test_a_strategy_is_handed_exactly_the_bars_of_the_instruments_it_declared(deployments, steps, isolated):
    directory = tempfile.mkdtemp(prefix='wp13-routing-')
    RecordingChild.seen = []
    try:
        runtime = _service(directory, TraderService(), isolated=isolated)
        _configure(runtime, [_entry(name, d['conids'], d['universe']) for name, d in deployments.items()])
        declared = {name: set(d['conids']) | set(UNIVERSES.get(d['universe'], ())) for name, d in deployments.items()}
        for name, d in deployments.items():
            if d['running']:
                assert runtime.enable_strategy(name) == StrategyState.RUNNING

        clock, volume, ticks = OPEN, dict.fromkeys(CONIDS, 1000), {conid: [] for conid in CONIDS}
        for conid, seconds in steps:
            clock += pd.Timedelta(seconds=seconds)
            volume[conid] += 5
            ticks[conid].append(clock)
            _tick(runtime, conid, clock, volume[conid])

        # What the model says: every bar of an instrument that a LATER tick of the
        # same instrument completed, once, to every running strategy that declared it.
        completed = {conid: sorted({stamp.floor('min') for stamp in stamps} - {stamps[-1].floor('min')})
                     if stamps else [] for conid, stamps in ticks.items()}
        expected = Counter((name, conid, bar) for name, d in deployments.items() if d['running']
                           for conid in declared[name] for bar in completed[conid])

        if isolated:
            shown = RecordingChild.seen
        else:
            shown = [(call.args[1].source_name, call.args[1].conid, None, call.args[1].metadata['closes'])
                     for call in runtime.zmq_messagebus_client.write.call_args_list]
        for name, conid, _, closes in shown:
            assert conid in declared[name], f'{name} declared {sorted(declared[name])} and was shown conId {conid}'
            assert closes == [float(conid)], f'{name} was shown prices {closes} as the bars of conId {conid}'

        handed = Counter((work.strategy_name, work.conid, pd.Timestamp(work.bar_ts).tz_convert('UTC'))
                         for work in runtime.handed)
        assert handed == expected, 'a bar was lost, repeated, or handed over for another strategy or instrument'
        assert len(shown) == sum(expected.values())
        if isolated:
            assert Counter((name, conid, pd.Timestamp(bar)) for name, conid, bar, _ in shown) == expected
    finally:
        DuckDBConnection._instances.clear()
        shutil.rmtree(directory, ignore_errors=True)


# ---------------------------------------------------------------------------
# The routing table is built from what the configuration declares.
# ---------------------------------------------------------------------------

class TestWhatAStrategyIsSubscribedTo:
    def test_two_strategies_on_three_instruments(self, tmp_path):
        """The case to read first: a watches 11 and 22, b watches 22 and 33."""
        runtime = _service(tmp_path, TraderService())
        _configure(runtime, [_entry('a', [11, 22]), _entry('b', [22, 33])])
        runtime.enable_strategy('a')
        runtime.enable_strategy('b')
        for minute, conid in enumerate([11, 22, 33, 11, 22, 33]):
            _tick(runtime, conid, OPEN + pd.Timedelta(minutes=minute, seconds=5), 1000 + minute)
        assert sorted((work.strategy_name, work.conid) for work in runtime.handed) == [
            ('a', 11), ('a', 22), ('b', 22), ('b', 33)]

    def test_a_universe_strategy_is_routed_every_member_and_a_member_added_later(self, tmp_path):
        members = {'portfolio': [11, 22]}
        trader = TraderService()
        runtime = _service(tmp_path, trader, universes=members)
        _configure(runtime, [_entry('a', universe='portfolio')])
        assert _routed(runtime, 'a') == [11, 22] and trader.published == [11, 22]

        members['portfolio'].append(33)                  # a new position joins the universe
        runtime._reconcile_sync()

        assert _routed(runtime, 'a') == [11, 22, 33] and trader.published == [11, 22, 33]

    def test_a_universe_is_not_routed_to_a_strategy_that_did_not_name_it(self, tmp_path):
        runtime = _service(tmp_path, TraderService())
        _configure(runtime, [_entry('a', universe='left'), _entry('b', [33]), _entry('c', universe='right')])
        assert (_routed(runtime, 'a'), _routed(runtime, 'b'), _routed(runtime, 'c')) == ([11, 22], [33], [33])

    def test_the_row_subscribed_is_the_one_for_the_conid_that_was_asked(self, tmp_path):
        """The trader answers an integer conId with at most one row. If it ever
        answers with more, the strategy is routed the instrument it asked for."""
        trader = TraderService({22: [_listing(22), _listing(999, 'OTHER')]})
        runtime = _service(tmp_path, trader)
        _configure(runtime, [_entry('a', [22])])
        assert _routed(runtime, 'a') == [22] and trader.published == [22]

    def test_an_instrument_nobody_can_resolve_is_not_routed(self, tmp_path):
        trader = TraderService({11: [_listing(11)]})
        runtime = _service(tmp_path, trader)
        _configure(runtime, [_entry('a', [11, 404])])
        assert _routed(runtime, 'a') == [11] and trader.asked == [11, 404]

    def test_a_conid_that_is_not_a_number_does_not_load(self, tmp_path):
        trader = TraderService({'AMD': [_listing(4391, 'AMD')]})
        runtime = _service(tmp_path, trader)
        _configure(runtime, [_entry('a', ['AMD'])])
        assert runtime.get_strategy('a') is None and runtime.strategies == {} and trader.published == []

    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: new (BUG-22; no number in the decision list) - the first definition resolve_symbol '
        'returns is subscribed without checking that its conId is the one that was asked for'))
    def test_a_definition_for_another_conid_is_never_subscribed_in_its_place(self, tmp_path):
        trader = TraderService({22: [_listing(999, 'OTHER')]})
        runtime = _service(tmp_path, trader)
        _configure(runtime, [_entry('a', [22])])
        assert 999 not in runtime.strategies and trader.published in ([], [22])


# ---------------------------------------------------------------------------
# BUG-22 against the real universe store.
# ---------------------------------------------------------------------------

def _definition(**values):
    blank = {'str': '', 'int': 0, 'float': 0.0, 'bool': False}
    fields = {}
    for field in dataclasses.fields(SecurityDefinition):
        kind = field.type if isinstance(field.type, str) else field.type.__name__
        fields[field.name] = blank[kind]
    fields.update(values)
    return SecurityDefinition(**fields)


class _UniverseBackedTrader(TraderService):
    """``Trader.resolve_symbol`` reduced to what it does: ask the universe store,
    first match only for an integer."""

    def __init__(self, directory):
        super().__init__({})
        self.accessor = UniverseAccessor(str(Path(directory) / 'universe.duckdb'), 'Universes')
        self.accessor.update(Universe('us', [_definition(
            symbol='AMD', conId=4391, secType='STK', exchange='SMART', primaryExchange='NASDAQ', currency='USD')]))
        self.accessor.update(Universe('jp', [_definition(
            symbol='4391', conId=999001, secType='STK', exchange='TSEJ', primaryExchange='TSEJ', currency='JPY')]))

    def resolve_symbol(self, symbol):
        self.asked.append(symbol)
        return self.accessor.resolve_symbol(symbol, first_only=type(symbol) is int)


def _configured_with(tmp_path, conids_text):
    trader = _UniverseBackedTrader(tmp_path)
    runtime = _service(tmp_path, trader)
    path = Path(runtime.strategy_config_file)
    path.write_text('strategies:\n'
                    '  - name: a\n'
                    '    module: echo.py\n'
                    '    class_name: Echo\n'
                    '    bar_size: 1 min\n'
                    '    historical_days_prior: 0\n'
                    f'    conids: {conids_text}\n')
    runtime._reconcile_sync()
    return runtime, trader


class TestAConIdIsNeverLookedUpAsATicker:
    def test_control_the_integer_4391_is_amd(self, tmp_path):
        runtime, trader = _configured_with(tmp_path, '[4391]')
        assert _routed(runtime, 'a') == [4391] and trader.published == [4391]

    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: new (BUG-22; no number in the decision list) - a quoted conId in strategy_runtime.yaml '
        'reaches resolve_symbol as a string, is matched against the TICKER, and the strategy is subscribed to '
        'the Tokyo listing whose ticker is 4391'))
    def test_a_quoted_4391_is_refused_or_is_amd_and_never_the_tokyo_ticker(self, tmp_path):
        runtime, trader = _configured_with(tmp_path, '["4391"]')
        assert 999001 not in runtime.strategies and 999001 not in trader.published


# ---------------------------------------------------------------------------
# Whatever instrument a signal NAMES.
# ---------------------------------------------------------------------------
#
# ``Signal`` has a ``conid`` field, and a strategy's own code fills it in. The
# stand-ins above leave it at 0, so with them alone the sentence "the SignalWork
# the executor is handed carries that conId" was checked only for signals that
# name nothing: a runtime that executed a signal on the instrument the signal
# NAMES - passing ``signal.conid or conId`` on, for an in-process strategy or for
# a worker's result - passed this file and every other test in the repository.
# A strategy would then trade whatever instrument its code wrote, declared or
# not. Below, every signal names an instrument: the one its bar came from,
# another one the strategy declared, one only another strategy declared, or one
# nobody declared.

NOBODYS = 404

_ELSEWHERE = '''
from trader.trading.strategy import Strategy, Signal
from trader.objects import Action

class Elsewhere(Strategy):
    """Buys on every bar and addresses its signal to the instrument it was told to name."""
    NAMED = 0
    def on_prices(self, prices):
        return Signal(self.name, Action.BUY, 0.6, 0.4, conid=self.NAMED,
                      metadata={'named': self.NAMED, 'closes': sorted({float(value) for value in prices['close']})})
'''


class ChildThatNamesAnInstrument(RecordingChild):
    """The child process of an ``Elsewhere`` strategy: answers BUY at once, with
    a signal addressed to the instrument in its deployment's ``NAMED``."""
    answered = []

    def __init__(self, *, context, initial_state, **_):
        super().__init__(context=context, initial_state=initial_state)
        self.named = context.params['NAMED']

    def submit(self, conid, frame, bar_ts, generation, on_result, on_error, max_pending=None):
        type(self).answered.append((self.name, conid, self.named))
        on_result(CallbackResult(conid, bar_ts, generation,
                                 Signal(self.name, Action.BUY, 0.6, 0.4, conid=self.named)))
        return True


def _naming_service(directory, isolated):
    runtime = _service(directory, TraderService(), isolated=isolated)
    (Path(directory) / 'strategies' / 'elsewhere.py').write_text(_ELSEWHERE)
    return runtime


def _naming_entry(name, conids, universe, named):
    entry = _entry(name, conids, universe)
    entry.update(module='elsewhere.py', class_name='Elsewhere', params={'NAMED': named})
    return entry


def _what_the_signals_named(runtime, isolated):
    """(strategy, the instrument its bar came from, the instrument its signal
    named), for every signal a stand-in returned."""
    if isolated:
        return list(ChildThatNamesAnInstrument.answered)
    return [(call.args[1].source_name, int(call.args[1].metadata['closes'][0]), call.args[1].metadata['named'])
            for call in runtime.zmq_messagebus_client.write.call_args_list]


@settings(max_examples=60, deadline=None, suppress_health_check=list(HealthCheck))
@given(deployments=st.fixed_dictionaries({name: _DEPLOYMENT for name in NAMES}),
       named=st.fixed_dictionaries({name: st.sampled_from(CONIDS + (NOBODYS,)) for name in NAMES}),
       steps=st.lists(st.tuples(st.sampled_from(CONIDS), st.integers(min_value=1, max_value=45)),
                      min_size=6, max_size=45),
       isolated=st.booleans())
def test_a_signal_is_executed_on_the_instrument_its_bar_came_from_whatever_instrument_it_names(
        deployments, named, steps, isolated):
    directory = tempfile.mkdtemp(prefix='wp13-named-')
    ChildThatNamesAnInstrument.answered = []
    installed = callback_worker_module.StrategyCallbackWorker
    callback_worker_module.StrategyCallbackWorker = ChildThatNamesAnInstrument
    try:
        runtime = _naming_service(directory, isolated)
        _configure(runtime, [_naming_entry(name, d['conids'], d['universe'], named[name])
                             for name, d in deployments.items()])
        for name, d in deployments.items():
            if d['running']:
                assert runtime.enable_strategy(name) == StrategyState.RUNNING

        clock, volume, ticks = OPEN, dict.fromkeys(CONIDS, 1000), {conid: [] for conid in CONIDS}
        for conid, seconds in steps:
            clock += pd.Timedelta(seconds=seconds)
            volume[conid] += 5
            ticks[conid].append(clock)
            _tick(runtime, conid, clock, volume[conid])

        # The model is the one above: the instrument is the one whose bar completed.
        declared = {name: set(d['conids']) | set(UNIVERSES.get(d['universe'], ())) for name, d in deployments.items()}
        completed = {conid: sorted({stamp.floor('min') for stamp in stamps} - {stamps[-1].floor('min')})
                     if stamps else [] for conid, stamps in ticks.items()}
        expected = Counter((name, conid, bar) for name, d in deployments.items() if d['running']
                           for conid in declared[name] for bar in completed[conid])

        handed = Counter((work.strategy_name, work.conid, pd.Timestamp(work.bar_ts).tz_convert('UTC'))
                         for work in runtime.handed)
        assert handed == expected, 'a signal was executed on an instrument other than the one its bar came from'

        # ...and the stand-ins did what this test is about: every signal was
        # addressed to its deployment's NAMED instrument, whichever bar it was for.
        answers = _what_the_signals_named(runtime, isolated)
        assert Counter((name, conid) for name, conid, _ in answers) == Counter(
            (name, conid) for name, conid, _ in expected.elements())
        assert all(instrument == named[name] for name, _, instrument in answers)
    finally:
        callback_worker_module.StrategyCallbackWorker = installed
        DuckDBConnection._instances.clear()
        shutil.rmtree(directory, ignore_errors=True)


class TestASignalThatNamesAnotherInstrument:
    """One at a time: 'a' watches 11 and nothing else, 'b' watches 22."""

    @pytest.mark.parametrize('isolated', [False, True], ids=['in-process', 'child-process'])
    @pytest.mark.parametrize('named', [22, 33, NOBODYS],
                             ids=['one-another-strategy-declared', 'one-the-trader-knows-and-nobody-declared',
                                  'one-nobody-knows'])
    def test_is_executed_on_the_instrument_its_bar_came_from(self, tmp_path, monkeypatch, isolated, named):
        ChildThatNamesAnInstrument.answered = []
        monkeypatch.setattr(callback_worker_module, 'StrategyCallbackWorker', ChildThatNamesAnInstrument)
        runtime = _naming_service(tmp_path, isolated)
        _configure(runtime, [_naming_entry('a', [11], None, named), _naming_entry('b', [22], None, 0)])
        assert runtime.enable_strategy('a') == StrategyState.RUNNING

        for minute in range(3):                          # two completed bars of 11; 22 trades and b is not running
            _tick(runtime, 11, OPEN + pd.Timedelta(minutes=minute, seconds=5), 1000 + minute)
            _tick(runtime, 22, OPEN + pd.Timedelta(minutes=minute, seconds=7), 1000 + minute)

        assert _what_the_signals_named(runtime, isolated) == [('a', 11, named)] * 2, 'the stand-in did name it'
        assert [(work.strategy_name, work.conid) for work in runtime.handed] == [('a', 11)] * 2
        assert _routed(runtime, 'a') == [11], 'and naming an instrument does not subscribe to it'

    @pytest.mark.parametrize('isolated', [False, True], ids=['in-process', 'child-process'])
    def test_control_a_signal_that_names_its_own_instrument_is_executed_there(self, tmp_path, monkeypatch, isolated):
        ChildThatNamesAnInstrument.answered = []
        monkeypatch.setattr(callback_worker_module, 'StrategyCallbackWorker', ChildThatNamesAnInstrument)
        runtime = _naming_service(tmp_path, isolated)
        _configure(runtime, [_naming_entry('a', [11], None, 11)])
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        for minute in range(2):
            _tick(runtime, 11, OPEN + pd.Timedelta(minutes=minute, seconds=5), 1000 + minute)
        assert [(work.strategy_name, work.conid) for work in runtime.handed] == [('a', 11)]


# ---------------------------------------------------------------------------
# In whatever state.
# ---------------------------------------------------------------------------
#
# Every strategy above is in one of two states when a tick arrives: RUNNING, or
# INSTALLED because nobody enabled it. The rule can be wrong in two directions,
# and no test noticed either:
#
# * bars handed to a strategy that is no longer enabled - one the operator
#   disabled, one whose code failed, a deployment that an edit of the file
#   retired. Its code goes on running, and what it answers is published and
#   handed to the executor in the name of a strategy that was stopped;
# * no bars handed to a strategy that was enabled and is waiting for its
#   history. Its SELL is then never computed.
#
# Below, each state is reached the way the service reaches it: by
# ``enable_strategy`` and ``disable_strategy``, by an edit of the file, by the
# strategy's own ``enable()`` answering "waiting for my history", by its own
# code raising, by its child process dying. Only the last test sets the state by
# hand: every state there is, NOT_INSTALLED included, which no instruction
# leads to.

_IN_ANY_STATE = '''
from trader.trading.strategy import Strategy, Signal, StrategyState
from trader.objects import Action

class InAnyState(Strategy):
    """Answers every bar it is shown, and says which bar that was and which
    prices it saw. Its deployment can tell it to answer enable() with "waiting
    for my history" - as strategies/smi_crossover.py does while bars are
    missing - and to sell instead of buy; REVISION is there to be edited.
    ``fails_next`` is set from outside: its next callback raises, once."""
    WAITS = False
    SELLS = False
    REVISION = 0

    def __init__(self):
        super().__init__()
        self.fails_next = False

    def enable(self):
        self.state = StrategyState.WAITING_HISTORICAL_DATA if self.WAITS else StrategyState.RUNNING
        return self.state

    def on_prices(self, prices):
        if self.fails_next:
            self.fails_next = False
            raise RuntimeError('raised by the strategy on this bar')
        return Signal(self.name, Action.SELL if self.SELLS else Action.BUY, 0.6, 0.4,
                      metadata={'bar': prices.index[-1].isoformat(),
                                'closes': sorted({float(value) for value in prices['close']})})
'''


class ChildOfAStrategyInAnyState(RecordingChild):
    """The child process of an ``InAnyState`` strategy. Like the real child it
    answers its start with the state its strategy's own ``enable()`` left it in,
    and it keeps the callback through which the runtime hears that it died."""
    seen = []

    def __init__(self, *, context, initial_state, on_fatal=None, **_):
        super().__init__(context=context, initial_state=initial_state)
        self.on_fatal, self.generation = on_fatal, str(context.deployment_generation)
        self.sells = bool(context.params.get('SELLS'))
        if int(initial_state) == int(StrategyState.RUNNING) and context.params.get('WAITS'):
            self._ready['state'] = int(StrategyState.WAITING_HISTORICAL_DATA)

    def submit(self, conid, frame, bar_ts, generation, on_result, on_error, max_pending=None):
        type(self).seen.append((self.name, conid, bar_ts, sorted({float(value) for value in frame['close']})))
        on_result(CallbackResult(conid, bar_ts, generation,
                                 Signal(self.name, Action.SELL if self.sells else Action.BUY, 0.6, 0.4)))
        return True

    def dies(self):
        """The process exits between two bars; this is what its supervisor reports."""
        self.on_fatal(CallbackFailure(None, None, self.generation, 'CallbackWorkerError',
                                      'strategy process exited while idle'))


def _service_in_any_state(directory, isolated):
    runtime = _service(directory, TraderService(), isolated=isolated)
    (Path(directory) / 'strategies' / 'in_any_state.py').write_text(_IN_ANY_STATE)
    return runtime


def _entry_in_any_state(name, conids, universe=None, waits=False, sells=False, revision=0):
    entry = _entry(name, conids, universe)
    entry.update(module='in_any_state.py', class_name='InAnyState',
                 params={'WAITS': waits, 'SELLS': sells, 'REVISION': revision})
    return entry


def _fails(runtime, strategy, isolated):
    """The strategy's code fails. With a child process, the process dies between
    two bars and the runtime is told at once; in-process, the strategy raises on
    the next bar it is shown."""
    if isolated:
        runtime._callback_workers[strategy.name].dies()
    else:
        strategy.fails_next = True


def _bars_shown(runtime, isolated):
    """(strategy, instrument, bar, the prices in the frame) for every bar a
    strategy's code was shown and answered: what the child process was asked to
    compute, or what the in-process strategy says it saw."""
    if isolated:
        return [(name, conid, pd.Timestamp(bar).tz_convert('UTC'), closes)
                for name, conid, bar, closes in ChildOfAStrategyInAnyState.seen]
    return [(call.args[1].source_name, call.args[1].conid,
             pd.Timestamp(call.args[1].metadata['bar']).tz_convert('UTC'), call.args[1].metadata['closes'])
            for call in runtime.zmq_messagebus_client.write.call_args_list]


class Market:
    """Ticks into a runtime, and the model's account of which bars they completed."""

    def __init__(self, runtime):
        self.runtime, self.clock = runtime, OPEN
        self.volume, self.ticks = dict.fromkeys(CONIDS, 1000), {conid: [] for conid in CONIDS}

    def trades(self, steps):
        for conid, seconds in steps:
            self.clock += pd.Timedelta(seconds=seconds)
            self.volume[conid] += 5
            self.ticks[conid].append(self.clock)
            _tick(self.runtime, conid, self.clock, self.volume[conid])

    def completed(self):
        """Per instrument: every bar that a LATER tick of the same instrument completed."""
        return {conid: sorted({stamp.floor('min') for stamp in stamps} - {stamps[-1].floor('min')}) if stamps else []
                for conid, stamps in self.ticks.items()}


# What becomes of a deployment in the course of one example. Half-way through
# the ticks something happens to it, or nothing does:
#
# * 'never enabled', 'running', 'waiting for its history' are in one state from
#   the first tick to the last;
# * 'disabled and enabled again' and 'edited' are enabled before and after: the
#   operator toggles the first, and an edit of the second's entry retires the
#   deployment and loads its replacement under the same name. Neither loses a
#   bar, and neither is shown one twice;
# * 'disabled', 'failed' and 'removed from the file' are enabled, trade, and
#   are stopped.
#
# Every example has one deployment of EACH fate, named for it: a wrong runtime
# shows under one or two of these fates only, and an example that happens not
# to deal that fate says nothing.
NAMED_FOR_ITS_FATE = {
    'idle': 'never enabled', 'runs': 'running', 'waits': 'waiting for its history',
    'toggled': 'disabled and enabled again', 'edited': 'edited',
    'disabled': 'disabled', 'failed': 'failed', 'removed': 'removed from the file',
}
ENABLED_THROUGHOUT = ('running', 'waiting for its history', 'disabled and enabled again', 'edited')
STOPPED_HALF_WAY = ('disabled', 'failed', 'removed from the file')
# The state of the deployment that was there at the first tick, at the last.
IN_THE_END = {
    'never enabled': StrategyState.INSTALLED, 'running': StrategyState.RUNNING,
    'waiting for its history': StrategyState.WAITING_HISTORICAL_DATA,
    'disabled and enabled again': StrategyState.RUNNING, 'edited': StrategyState.DISABLED,
    'disabled': StrategyState.DISABLED, 'failed': StrategyState.ERROR,
    'removed from the file': StrategyState.DISABLED,
}

# Every deployment here declares at least one instrument, and the market always
# trades on after the half-way point, a tick every minute or so: a fate says
# nothing about a strategy that watches nothing, or after whose stop no bar
# completes. (``before`` may be empty: the state is then the one the very first
# tick finds.) The two variants of the runtime are two tests and not a coin
# tossed per example, for the reason the fates are all dealt every time: most of
# these fates show a wrong runtime in one variant only. With
# --hypothesis-show-statistics the events say how often each fate was really met.
_WHAT_IT_DECLARES = st.fixed_dictionaries({
    'conids': st.lists(st.sampled_from(CONIDS), unique=True, min_size=1, max_size=3),
    'universe': st.sampled_from([None, None, 'left', 'right']),
    'sells': st.booleans(),
})
_A_TICK = st.tuples(st.sampled_from(CONIDS), st.integers(min_value=1, max_value=90))


# Twenty examples of a real runtime with eight deployments and up to forty ticks
# each: a few seconds on a quiet machine, and no business of the suite's default
# per-test budget (60 s) on a loaded one. The budget here also has to cover what
# Hypothesis does when the property FAILS: it shrinks the example for up to five
# minutes before it reports it, and a test that is killed meanwhile is reported
# as a timeout, with no example and none of the messages below.
@pytest.mark.timeout(900)
@pytest.mark.parametrize('isolated', [False, True], ids=['in-process', 'child-process'])
@settings(max_examples=20, deadline=None, suppress_health_check=list(HealthCheck))
@given(declares=st.fixed_dictionaries({name: _WHAT_IT_DECLARES for name in NAMED_FOR_ITS_FATE}),
       before=st.lists(_A_TICK, max_size=16), after=st.lists(_A_TICK, min_size=12, max_size=24))
def test_a_strategy_is_handed_its_bars_while_it_is_enabled_and_none_once_it_is_not(
        isolated, declares, before, after):
    deployments = {name: dict(declares[name], fate=fate) for name, fate in NAMED_FOR_ITS_FATE.items()}
    directory = tempfile.mkdtemp(prefix='wp13-states-')
    ChildOfAStrategyInAnyState.seen = []
    installed = callback_worker_module.StrategyCallbackWorker
    callback_worker_module.StrategyCallbackWorker = ChildOfAStrategyInAnyState
    try:
        runtime = _service_in_any_state(directory, isolated)
        entries = {name: _entry_in_any_state(name, d['conids'], d['universe'], sells=d['sells'],
                                             waits=d['fate'] == 'waiting for its history')
                   for name, d in deployments.items()}
        _configure(runtime, list(entries.values()))
        declared = {name: set(d['conids']) | set(UNIVERSES.get(d['universe'], ())) for name, d in deployments.items()}
        deployed = {name: runtime.get_strategy(name) for name in deployments}
        for name, d in deployments.items():
            if d['fate'] != 'never enabled':
                assert runtime.enable_strategy(name) == (
                    StrategyState.WAITING_HISTORICAL_DATA if d['fate'] == 'waiting for its history'
                    else StrategyState.RUNNING)

        market = Market(runtime)
        market.trades(before)
        completed_before = market.completed()

        # Half-way: the instruction, the edit or the failure of each deployment's fate.
        file_changed = False
        for name, d in deployments.items():
            if d['fate'] in ('disabled', 'disabled and enabled again'):
                assert runtime.disable_strategy(name) == StrategyState.DISABLED
            if d['fate'] == 'disabled and enabled again':
                assert runtime.enable_strategy(name) == StrategyState.RUNNING
            elif d['fate'] == 'failed':
                _fails(runtime, deployed[name], isolated)
            elif d['fate'] == 'edited':
                entries[name] = _entry_in_any_state(name, d['conids'], d['universe'], sells=d['sells'], revision=1)
                file_changed = True
            elif d['fate'] == 'removed from the file':
                del entries[name]
                file_changed = True
        if file_changed:
            _configure(runtime, list(entries.values()))

        market.trades(after)
        completed = market.completed()

        # The model. A bar of an instrument is shown, once, to every strategy
        # that declared the instrument and was enabled - running, or waiting
        # for its history - when the tick that completed the bar arrived: to
        # the last tick for a strategy that stayed enabled, up to the
        # instruction for one that was stopped half-way, never for one that
        # nobody enabled.
        def bars_of(name):
            fate = deployments[name]['fate']
            while_enabled = (completed if fate in ENABLED_THROUGHOUT
                             else completed_before if fate in STOPPED_HALF_WAY else {})
            return Counter((name, conid, bar) for conid in declared[name] for bar in while_enabled.get(conid, []))

        expected = sum((bars_of(name) for name in deployments), Counter())

        # What this example can tell (for --hypothesis-show-statistics): the
        # rule is only tested where a bar of a declared instrument completed
        # while the strategy was in the state in question.
        for name, d in deployments.items():
            if any(completed[conid] != completed_before[conid] for conid in declared[name]):
                event(f'a bar completed on an instrument of a strategy that was by then: {d["fate"]}')

        shown = _bars_shown(runtime, isolated)
        for name, conid, _, closes in shown:
            assert conid in declared[name], f'{name} declared {sorted(declared[name])} and was shown conId {conid}'
            assert closes == [float(conid)], f'{name} was shown prices {closes} as the bars of conId {conid}'
        assert Counter((name, conid, bar) for name, conid, bar, _ in shown) == expected, (
            'a strategy that is not enabled was shown a bar, or one that is enabled - running, or waiting '
            'for its history - was not shown a bar of an instrument it declared')

        # What reaches the executor. Whatever a strategy answered while it was
        # enabled, and nothing else - with one latitude, for the BUY of a
        # strategy that is waiting for its history: with a child process the
        # runtime drops it, in-process it is handed on marked "not running" and
        # the executor skips it. Neither opens anything; both are accepted.
        handed = Counter((work.strategy_name, work.conid, pd.Timestamp(work.bar_ts).tz_convert('UTC'))
                         for work in runtime.handed)
        for name, d in deployments.items():
            mine = Counter({key: count for key, count in handed.items() if key[0] == name})
            if d['fate'] == 'waiting for its history' and not d['sells']:
                assert not mine - bars_of(name), f'{name}: a BUY was handed over for a bar the strategy was not shown'
            else:
                assert mine == bars_of(name), (
                    f'{name} ({d["fate"]}): the executor was handed something other than what the strategy '
                    f'answered while it was enabled - a SELL is never dropped, a stopped strategy never heard')
        for work in runtime.handed:
            d = deployments[work.strategy_name]
            assert work.action == (Action.SELL if d['sells'] else Action.BUY)
            assert work.state_running is (d['fate'] != 'waiting for its history'), (
                f'{work.strategy_name} ({d["fate"]}) was handed to the executor with state_running='
                f'{work.state_running}')

        # ...and each deployment did end where its fate says. A strategy that
        # fails in-process fails ON a bar: the first one it is shown after the
        # fault, if any bar of its instruments completed after it.
        for name, d in deployments.items():
            strategy, fate, current = deployed[name], d['fate'], runtime.get_strategy(name)
            if fate == 'failed' and not isolated:
                raised = any(completed[conid] != completed_before[conid] for conid in declared[name])
                assert strategy.state == (StrategyState.ERROR if raised else StrategyState.RUNNING)
            else:
                assert strategy.state == IN_THE_END[fate]
            if fate == 'removed from the file':
                assert current is None and strategy in runtime._retired_strategies
            elif fate == 'edited':
                assert current is not strategy and strategy in runtime._retired_strategies
                assert current.state == StrategyState.RUNNING, 'the operator had enabled it: its replacement runs'
            else:
                assert current is strategy
    finally:
        callback_worker_module.StrategyCallbackWorker = installed
        DuckDBConnection._instances.clear()
        shutil.rmtree(directory, ignore_errors=True)


def _one_strategy(directory, isolated, monkeypatch, conids=(11,), **told):
    """'a', deployed on instrument 11 and on nothing else; nobody has enabled it."""
    ChildOfAStrategyInAnyState.seen = []
    monkeypatch.setattr(callback_worker_module, 'StrategyCallbackWorker', ChildOfAStrategyInAnyState)
    runtime = _service_in_any_state(directory, isolated)
    _configure(runtime, [_entry_in_any_state('a', list(conids), **told)])
    return runtime, runtime.get_strategy('a')


def _a_minute_each(runtime, minutes, conids=(11,)):
    """One tick of each instrument in each of ``minutes`` (counted from the
    open). A tick in minute m completes the instrument's bar of the minute
    before it that had a tick."""
    for minute in minutes:
        for offset, conid in enumerate(conids):
            _tick(runtime, conid, OPEN + pd.Timedelta(minutes=minute, seconds=5 + 2 * offset), 1000 + minute)


def _minute(stamp):
    return int((pd.Timestamp(stamp).tz_convert('UTC') - OPEN).total_seconds() // 60)


def _shown_to_a(runtime, isolated):
    """(instrument, minute of the bar) for every bar the code of 'a' was shown and answered."""
    return [(conid, _minute(bar)) for name, conid, bar, _ in _bars_shown(runtime, isolated) if name == 'a']


def _handed_for_a(runtime):
    """(instrument, minute of the bar) for everything of 'a' the executor was handed."""
    return [(work.conid, _minute(work.bar_ts)) for work in runtime.handed if work.strategy_name == 'a']


_BOTH = pytest.mark.parametrize('isolated', [False, True], ids=['in-process', 'child-process'])


class TestWhatAStrategyIsHandedInEachState:
    """One at a time. 'a' watches instrument 11, which trades once a minute: the
    tick of minute 1 completes the bar of minute 0 while 'a' is enabled, and the
    ticks of minutes 2, 3 and 4 complete three more bars after whatever happens."""

    @_BOTH
    def test_disabled_it_is_handed_nothing_more(self, tmp_path, monkeypatch, isolated):
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        _a_minute_each(runtime, [0, 1])
        assert _shown_to_a(runtime, isolated) == [(11, 0)], 'while it was running'

        assert runtime.disable_strategy('a') == StrategyState.DISABLED
        _a_minute_each(runtime, [2, 3, 4])

        assert _shown_to_a(runtime, isolated) == [(11, 0)], 'a disabled strategy was shown a bar'
        assert _handed_for_a(runtime) == [(11, 0)], 'a signal of a disabled strategy reached the executor'

    @_BOTH
    def test_enabled_again_it_is_handed_bars_again(self, tmp_path, monkeypatch, isolated):
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        _a_minute_each(runtime, [0, 1])
        assert runtime.disable_strategy('a') == StrategyState.DISABLED

        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        _a_minute_each(runtime, [2, 3])

        assert _shown_to_a(runtime, isolated) == [(11, 0), (11, 1), (11, 2)]
        assert _handed_for_a(runtime) == [(11, 0), (11, 1), (11, 2)]
        assert all(work.state_running for work in runtime.handed)

    @_BOTH
    def test_failed_it_is_handed_nothing_more(self, tmp_path, monkeypatch, isolated):
        """Its code raised on a bar (in-process) or its child process died
        (isolated). It is in ERROR, and it stays unheard until somebody enables
        it again - also when its code would have answered the next bar."""
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        _a_minute_each(runtime, [0, 1])

        _fails(runtime, strategy, isolated)
        _a_minute_each(runtime, [2, 3, 4])

        assert strategy.state == StrategyState.ERROR
        assert isolated or strategy.fails_next is False, 'in-process, it did raise: on the bar of minute 1'
        assert _shown_to_a(runtime, isolated) == [(11, 0)], 'a failed strategy was shown a bar'
        assert _handed_for_a(runtime) == [(11, 0)], 'a signal of a failed strategy reached the executor'

    @_BOTH
    @pytest.mark.parametrize('sells', [False, True], ids=['its-code-answers-BUY', 'its-code-answers-SELL'])
    def test_waiting_for_its_history_it_is_handed_every_bar(self, tmp_path, monkeypatch, isolated, sells):
        """Enabled, and its own enable() answered WAITING_HISTORICAL_DATA. It is
        not RUNNING and it is shown every bar all the same: that is how its exit
        is still computed. Nothing it answers reaches the executor as a running
        strategy's, and its SELL always reaches it."""
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch, waits=True, sells=sells)
        assert runtime.enable_strategy('a') == StrategyState.WAITING_HISTORICAL_DATA

        _a_minute_each(runtime, [0, 1, 2, 3])

        assert strategy.state == StrategyState.WAITING_HISTORICAL_DATA
        assert _shown_to_a(runtime, isolated) == [(11, 0), (11, 1), (11, 2)], (
            'a strategy that is waiting for its history was not shown the bars of its instrument')
        assert all(work.state_running is False for work in runtime.handed), 'waiting is not running'
        if sells:
            assert _handed_for_a(runtime) == [(11, 0), (11, 1), (11, 2)], 'an exit is never dropped'
        else:
            assert set(_handed_for_a(runtime)) <= {(11, 0), (11, 1), (11, 2)}

    @_BOTH
    def test_removed_from_the_file_it_is_handed_nothing_more(self, tmp_path, monkeypatch, isolated):
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        _a_minute_each(runtime, [0, 1])

        _configure(runtime, [])
        assert runtime.get_strategy('a') is None and strategy in runtime._retired_strategies
        _a_minute_each(runtime, [2, 3, 4])

        assert _shown_to_a(runtime, isolated) == [(11, 0)], 'a deployment that was removed was shown a bar'
        assert _handed_for_a(runtime) == [(11, 0)], 'a signal of a removed deployment reached the executor'

    @_BOTH
    def test_edited_to_watch_another_instrument_the_deployment_it_replaced_is_handed_nothing_more(
            self, tmp_path, monkeypatch, isolated):
        """An edit retires the deployment and loads another under the same name.
        The retired one stays known to the runtime for the sake of what it holds;
        it is not shown the bars of the instrument it used to watch, and the new
        one is shown those of the instrument it watches now."""
        runtime, retired = _one_strategy(tmp_path, isolated, monkeypatch)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        _a_minute_each(runtime, [0, 1], conids=(11, 22))

        _configure(runtime, [_entry_in_any_state('a', [22])])
        current = runtime.get_strategy('a')
        assert current is not retired and retired in runtime._retired_strategies
        assert (retired.state, current.state) == (StrategyState.DISABLED, StrategyState.RUNNING)
        assert (_routed(runtime, 'a'), retired.conids) == ([22], [11]), (
            'the replacement is routed what its own entry declares, not what the deployment it replaced watched')
        _a_minute_each(runtime, [2, 3, 4], conids=(11, 22))

        expected = [(11, 0), (22, 1), (22, 2), (22, 3)]
        assert _shown_to_a(runtime, isolated) == expected, (
            'the retired deployment was shown a bar of 11, or its replacement was not shown the bars of 22')
        assert _handed_for_a(runtime) == expected

    # Every state there is, each with what it is handed. The examples above
    # reach four of them and the properties a fifth (INSTALLED: nobody enabled
    # it); NOT_INSTALLED is where a strategy is before the loader has installed
    # it, and nothing the service does leads back there.
    HANDED_ITS_BARS = {
        StrategyState.NOT_INSTALLED: False,
        StrategyState.INSTALLED: False,
        StrategyState.WAITING_HISTORICAL_DATA: True,
        StrategyState.RUNNING: True,
        StrategyState.DISABLED: False,
        StrategyState.ERROR: False,
    }

    def test_the_table_names_every_state_there_is(self):
        assert set(self.HANDED_ITS_BARS) == set(StrategyState), 'a new state needs a line: is it handed bars?'

    @_BOTH
    @pytest.mark.parametrize('state', sorted(StrategyState), ids=lambda state: state.name)
    def test_for_every_state_there_is(self, tmp_path, monkeypatch, isolated, state):
        """The state set by hand on an enabled strategy - so that with a child
        process there is always a child to hand a bar to, also in the states in
        which the service would have stopped it."""
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        strategy.state = state

        _a_minute_each(runtime, [0, 1, 2])

        assert strategy.state == state
        assert _shown_to_a(runtime, isolated) == ([(11, 0), (11, 1)] if self.HANDED_ITS_BARS[state] else []), (
            f'a strategy that is {state.name} was ' + ('not shown its bars' if self.HANDED_ITS_BARS[state]
                                                       else 'shown a bar'))


# ---------------------------------------------------------------------------
# Whatever it holds.
# ---------------------------------------------------------------------------
#
# Nothing above has a position. The executor stand-in of ``_service`` answers "no
# open position" to whatever it is asked, and the runtime's record of open
# holdings (``_managed_contexts``, which the management loop rebuilds from the
# executor's own records once a second) is never built. That is the one
# configuration in which ``on_ticker_next`` has nothing more to do for a
# strategy that is stopped. For one that HOLDS the instrument that ticks it
# keeps position management alive - the holding is told every bar, so that its
# close_by_time and its max_hold_bars go on being evaluated - and the check on
# the strategy's state is the line below that. Two wrong runtimes passed every
# test above, and every other test file that calls ``on_ticker_next``:
#
# * the check on the state indented one level, under "the management loop has
#   not picked up a holding of this strategy in this instrument" - whitespace
#   only. A strategy that is DISABLED, in ERROR, never enabled or removed from
#   the file, and whose holding the loop has picked up (in production: any
#   holding older than a second), is handed every bar of the instrument it
#   holds;
# * the check skipped for a strategy that holds the instrument, whether or not
#   the loop has picked its holding up.
#
# In both, what the stopped strategy answers is published and handed to the
# executor. And a third, in the other direction: a strategy that is ENABLED and
# holds - the ordinary state of a strategy in a position - is handed no more
# bars once the loop has picked its holding up, so that its exit is never
# computed. And a fourth, which is the harm this file is named for: the
# deployment under whose name a position is open is dispatched the bars of the
# instrument it HOLDS, whether or not it declared it.
#
# Below, the executor holds what the test says it holds and writes down every
# bar a holding is told about. Three things are said throughout:
#
# * what a strategy's code is shown, and what of its reaches the executor, is
#   what it would be if the strategy held nothing;
# * a strategy is shown the bars of the instruments it DECLARED, never those of
#   an instrument it merely holds;
# * its holding is told its bars all the same, each of them once. That is
#   position management, and it is not the strategy being handed anything.

class HoldingExecutor:
    """The executor, as far as the runtime asks it about positions: it holds
    what the test says it holds, records what it is handed, and writes down
    every bar a holding is told about."""

    def __init__(self):
        self.handed, self.told, self.holdings = [], [], {}

    def submit_signal(self, work):
        self.handed.append(work)

    def hold(self, name, conid, entry, quantity=3.0):
        """``name`` has ``quantity`` shares of ``conid``, opened on the bar ``entry``."""
        self.holdings[(name, conid)] = dict(entry=entry, quantity=quantity)

    def open_entry_bar(self, name, conid):
        holding = self.holdings.get((name, conid))
        return holding['entry'] if holding else None

    def managed_positions(self):
        """What the management loop reads once a second: every open holding,
        with the interval and the session clock it was opened under."""
        return [dict(strategy_name=name, conid=conid, quantity=holding['quantity'], entry_bar_ts=holding['entry'],
                     bar_size_seconds=60.0, session_tz='Australia/Sydney')
                for (name, conid), holding in self.holdings.items()]

    def submit_bar(self, name, conid, bar_ts, bars_held, *, entry_bar_ts=None, observed_bar_timestamps=None):
        self.told.append((name, conid, pd.Timestamp(bar_ts).tz_convert('UTC')))
        return True

    def bars_told(self, name, conid):
        return [bar for owner, instrument, bar in self.told if (owner, instrument) == (name, conid)]


def _holding(runtime):
    """The same runtime with an executor that can hold positions."""
    executor = HoldingExecutor()
    runtime.auto_executor, runtime.handed = executor, executor.handed
    return executor


def _told(executor, name, conid):
    """The minute of every bar the holding of ``name`` in ``conid`` was told about, in order."""
    return [_minute(bar) for bar in executor.bars_told(name, conid)]


# Whether the management loop has run since the position was opened. Until it
# has, the holding is told its bars by the dispatch of its own strategy; from
# then on, by the record the loop made of it. The check on the strategy's state
# stands between the two, which is why every example is run both ways.
_PICKED_UP = pytest.mark.parametrize('picked_up', [False, True],
                                     ids=['before-the-management-loop', 'after-the-management-loop'])


class TestWhatAStrategyThatHoldsIsHandedInEachState:
    """One at a time, as in the section before: 'a' watches instrument 11, which
    trades once a minute - and 'a' has a position."""

    @_BOTH
    @_PICKED_UP
    @pytest.mark.parametrize('state', sorted(StrategyState), ids=lambda state: state.name)
    def test_for_every_state_there_is(self, tmp_path, monkeypatch, isolated, picked_up, state):
        """The table of the section before, for a strategy that holds 3 shares
        of the instrument it watches, opened on the bar before the open. The
        state is set by hand on an enabled strategy, as it is there."""
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch)
        executor = _holding(runtime)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        executor.hold('a', 11, OPEN - pd.Timedelta(minutes=1))
        if picked_up:
            runtime._refresh_management_contexts()
        strategy.state = state

        _a_minute_each(runtime, [0, 1, 2])

        handed_its_bars = TestWhatAStrategyIsHandedInEachState.HANDED_ITS_BARS[state]
        assert strategy.state == state
        assert _shown_to_a(runtime, isolated) == ([(11, 0), (11, 1)] if handed_its_bars else []), (
            f'a strategy that is {state.name} and holds the instrument was '
            + ('not shown its bars' if handed_its_bars else 'shown a bar'))
        if not handed_its_bars:
            assert _handed_for_a(runtime) == [], (
                f'something of a strategy that is {state.name} and holds the instrument reached the executor')
        elif state == StrategyState.RUNNING:
            assert _handed_for_a(runtime) == [(11, 0), (11, 1)]
        assert _told(executor, 'a', 11) == [0, 1], (
            f'the holding of a strategy that is {state.name} was not told each bar of its instrument once: '
            f'that is position management, whatever state the strategy is in')

    def _running_and_then_holding(self, directory, monkeypatch, isolated, picked_up, conids=(11,), trading=None):
        """'a' is enabled and is shown the bar of minute 0 of each instrument it
        watches. It answers BUY, and from then on it has 3 shares of 11, opened
        on that bar."""
        runtime, strategy = _one_strategy(directory, isolated, monkeypatch, conids=conids)
        executor = _holding(runtime)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        _a_minute_each(runtime, [0, 1], conids=trading or conids)
        assert _shown_to_a(runtime, isolated) == [(conid, 0) for conid in conids], 'while it was running'
        assert executor.told == [], 'and while it held nothing'
        executor.hold('a', 11, OPEN)
        if picked_up:
            runtime._refresh_management_contexts()
        return runtime, strategy, executor

    @_BOTH
    @_PICKED_UP
    def test_running_and_holding_the_instrument_it_is_handed_every_bar(self, tmp_path, monkeypatch, isolated,
                                                                       picked_up):
        """The ordinary state of a strategy in a position. It is shown every
        bar - that is how its exit is computed - and what it answers reaches
        the executor. Its holding is told every bar as well."""
        runtime, strategy, executor = self._running_and_then_holding(tmp_path, monkeypatch, isolated, picked_up)

        _a_minute_each(runtime, [2, 3, 4])

        assert strategy.state == StrategyState.RUNNING
        assert _shown_to_a(runtime, isolated) == [(11, 0), (11, 1), (11, 2), (11, 3)], (
            'a running strategy that holds the instrument was not shown the bars of its instrument')
        assert _handed_for_a(runtime) == [(11, 0), (11, 1), (11, 2), (11, 3)]
        assert all(work.state_running for work in runtime.handed)
        assert _told(executor, 'a', 11) == [1, 2, 3], 'every bar after the one it was opened on, once'

    @_BOTH
    @_PICKED_UP
    @pytest.mark.parametrize('sells', [False, True], ids=['its-code-answers-BUY', 'its-code-answers-SELL'])
    def test_waiting_for_its_history_and_holding_the_instrument_it_is_handed_every_bar(
            self, tmp_path, monkeypatch, isolated, picked_up, sells):
        """A service that restarts with a position open: the strategy is enabled
        again, its own enable() answers WAITING_HISTORICAL_DATA, and the position
        it opened before the restart is still there. It is shown every bar all
        the same, and its SELL - the exit of that position - always reaches the
        executor."""
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch, waits=True, sells=sells)
        executor = _holding(runtime)
        assert runtime.enable_strategy('a') == StrategyState.WAITING_HISTORICAL_DATA
        executor.hold('a', 11, OPEN - pd.Timedelta(minutes=2), quantity=140.0)
        if picked_up:
            runtime._refresh_management_contexts()

        _a_minute_each(runtime, [0, 1, 2, 3])

        assert strategy.state == StrategyState.WAITING_HISTORICAL_DATA
        assert _shown_to_a(runtime, isolated) == [(11, 0), (11, 1), (11, 2)], (
            'a strategy that is waiting for its history and holds the instrument was not shown its bars')
        assert all(work.state_running is False for work in runtime.handed), 'waiting is not running'
        if sells:
            assert _handed_for_a(runtime) == [(11, 0), (11, 1), (11, 2)], 'an exit is never dropped'
        else:
            assert set(_handed_for_a(runtime)) <= {(11, 0), (11, 1), (11, 2)}
        assert _told(executor, 'a', 11) == [0, 1, 2]

    @_BOTH
    @_PICKED_UP
    def test_disabled_while_it_holds_the_instrument_it_is_handed_nothing_more(self, tmp_path, monkeypatch, isolated,
                                                                              picked_up):
        runtime, strategy, executor = self._running_and_then_holding(tmp_path, monkeypatch, isolated, picked_up)

        assert runtime.disable_strategy('a') == StrategyState.DISABLED
        _a_minute_each(runtime, [2, 3, 4])

        assert _shown_to_a(runtime, isolated) == [(11, 0)], (
            'a disabled strategy that holds the instrument was shown a bar')
        assert _handed_for_a(runtime) == [(11, 0)], (
            'a signal of a disabled strategy that holds the instrument reached the executor')
        assert _told(executor, 'a', 11) == [1, 2, 3], (
            'the holding of a disabled strategy was not told each bar after its entry, once')

    @_BOTH
    @_PICKED_UP
    def test_failed_while_it_holds_the_instrument_it_is_handed_nothing_more(self, tmp_path, monkeypatch, isolated,
                                                                            picked_up):
        """Its code raised on the bar of minute 1 (in-process) or its child
        process died (isolated). The position it leaves behind is told every
        bar; the strategy is not shown another one."""
        runtime, strategy, executor = self._running_and_then_holding(tmp_path, monkeypatch, isolated, picked_up)

        _fails(runtime, strategy, isolated)
        _a_minute_each(runtime, [2, 3, 4])

        assert strategy.state == StrategyState.ERROR
        assert isolated or strategy.fails_next is False, 'in-process, it did raise: on the bar of minute 1'
        assert _shown_to_a(runtime, isolated) == [(11, 0)], 'a failed strategy that holds the instrument was shown a bar'
        assert _handed_for_a(runtime) == [(11, 0)], (
            'a signal of a failed strategy that holds the instrument reached the executor')
        assert _told(executor, 'a', 11) == [1, 2, 3], (
            'the holding of a failed strategy was not told each bar after its entry, once')

    @_BOTH
    @_PICKED_UP
    def test_removed_from_the_file_while_it_holds_the_instrument_it_is_handed_nothing_more(
            self, tmp_path, monkeypatch, isolated, picked_up):
        """The deployment is retired and stays known to the runtime for the sake
        of what it holds. That is a reason to tell its holding the bars, and no
        reason to show them to its code."""
        runtime, strategy, executor = self._running_and_then_holding(tmp_path, monkeypatch, isolated, picked_up)

        _configure(runtime, [])
        assert runtime.get_strategy('a') is None and strategy in runtime._retired_strategies
        _a_minute_each(runtime, [2, 3, 4])

        assert _shown_to_a(runtime, isolated) == [(11, 0)], (
            'a deployment that was removed and holds the instrument was shown a bar')
        assert _handed_for_a(runtime) == [(11, 0)], (
            'a signal of a removed deployment that holds the instrument reached the executor')
        assert _told(executor, 'a', 11) == [1, 2, 3], (
            'the holding of a removed deployment was not told each bar after its entry, once')

    @_BOTH
    @_PICKED_UP
    def test_edited_to_watch_another_instrument_while_it_holds_the_one_it_used_to_watch(
            self, tmp_path, monkeypatch, isolated, picked_up):
        """The edit retires the deployment that opened the position in 11 and
        loads another under the same name, which watches 22. The position stays
        open, under the name both carry. From then on neither is handed a bar
        of 11: not the retired deployment, which is stopped, and not its
        replacement, which holds 11 and never declared it. The replacement is
        shown the bars of 22, and the holding in 11 is told its own."""
        runtime, retired, executor = self._running_and_then_holding(tmp_path, monkeypatch, isolated, picked_up,
                                                                    trading=(11, 22))

        _configure(runtime, [_entry_in_any_state('a', [22])])
        current = runtime.get_strategy('a')
        assert current is not retired and retired in runtime._retired_strategies
        assert (retired.state, current.state) == (StrategyState.DISABLED, StrategyState.RUNNING)
        _a_minute_each(runtime, [2, 3, 4], conids=(11, 22))

        expected = [(11, 0), (22, 1), (22, 2), (22, 3)]
        assert _shown_to_a(runtime, isolated) == expected, (
            'a bar of 11, which the name holds and its current deployment does not declare, was shown to the '
            'retired deployment or to its replacement - or the replacement was not shown the bars of 22')
        assert _handed_for_a(runtime) == expected
        assert _routed(runtime, 'a') == [22], 'and holding an instrument does not subscribe a strategy to it'
        assert _told(executor, 'a', 11) == [1, 2, 3], 'the holding in 11 was not told each bar after its entry, once'
        assert _told(executor, 'a', 22) == [], 'a bar of 22 was reported for a position nobody holds'

    @_BOTH
    @_PICKED_UP
    @pytest.mark.parametrize('stopped_by', ['a disable', 'a failure'])
    def test_stopped_while_it_holds_another_instrument_it_watches_it_is_handed_nothing_more(
            self, tmp_path, monkeypatch, isolated, picked_up, stopped_by):
        """'a' watches 11 and 22, and its position is in 22. After it is stopped
        only 11 trades: a strategy is not handed the bars of one instrument for
        holding another, and the holding in 22 is not told the bars of 11."""
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch, conids=(11, 22))
        executor = _holding(runtime)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        _a_minute_each(runtime, [0, 1], conids=(11, 22))
        executor.hold('a', 22, OPEN, quantity=7.0)
        if picked_up:
            runtime._refresh_management_contexts()

        if stopped_by == 'a disable':
            assert runtime.disable_strategy('a') == StrategyState.DISABLED
        else:
            _fails(runtime, strategy, isolated)
        _a_minute_each(runtime, [2, 3, 4])

        assert strategy.state == (StrategyState.DISABLED if stopped_by == 'a disable' else StrategyState.ERROR)
        assert _shown_to_a(runtime, isolated) == [(11, 0), (22, 0)], (
            'a stopped strategy that holds another instrument was shown a bar of the one that trades')
        assert _handed_for_a(runtime) == [(11, 0), (22, 0)]
        assert executor.told == [], 'no bar of 22 completed after its entry: there was nothing to tell its holding'

    @_BOTH
    @_PICKED_UP
    @pytest.mark.parametrize('enabled', [True, False], ids=['running', 'disabled'])
    def test_it_is_never_handed_the_bars_of_an_instrument_it_holds_and_did_not_declare(
            self, tmp_path, monkeypatch, isolated, picked_up, enabled):
        """'a' watches 11 and has 7 shares of 33, which its entry does not list
        (an entry edited while the position was open leaves such a holding
        behind). Both trade. Running, 'a' is shown the bars of 11 and no bar of
        33; disabled, it is shown nothing. Once the management loop has the
        holding it is told the bars of 33 - nothing else can tell it, for its
        strategy does not watch the instrument."""
        runtime, strategy = _one_strategy(tmp_path, isolated, monkeypatch)
        executor = _holding(runtime)
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        executor.hold('a', 33, OPEN - pd.Timedelta(minutes=3), quantity=7.0)
        if picked_up:
            runtime._refresh_management_contexts()
        if not enabled:
            assert runtime.disable_strategy('a') == StrategyState.DISABLED

        _a_minute_each(runtime, [0, 1, 2], conids=(11, 33))

        assert _shown_to_a(runtime, isolated) == ([(11, 0), (11, 1)] if enabled else []), (
            'a strategy was shown a bar of an instrument it holds and did not declare, or a bar while it was '
            'disabled - or, running, it was not shown the bars of the instrument it does declare')
        assert _handed_for_a(runtime) == ([(11, 0), (11, 1)] if enabled else [])
        assert _routed(runtime, 'a') == [11], 'and holding an instrument does not subscribe a strategy to it'
        assert _told(executor, 'a', 11) == [], 'it has no position in 11'
        if picked_up:
            assert _told(executor, 'a', 33) == [0, 1], 'the holding in 33 was not told each bar of 33, once'
        else:
            assert set(_told(executor, 'a', 33)) <= {0, 1}


# What a deployment holds when the first tick arrives, in the property below.
# Three times in four a position in the first instrument its entry lists - so
# that an example all but always has stopped strategies that hold what they
# watch (four of its eight deployments are stopped). And, as often as not, a
# position in some other instrument as well: one it declared, or one it did not
# (an entry edited while the position was open leaves such a holding behind).
# Each was opened one to three bars before the open - and either before the
# management loop last ran, so that the loop has it from the first tick, or
# since. In production the loop runs once a second; a tick can come sooner than
# that. Both kinds are dealt within one example, a coin for each deployment,
# for the reason the fates are: a runtime that is wrong about a stopped
# strategy's holding is wrong on one side of the loop only. (In about one
# example in three the loop runs again half-way, after the instructions, and
# has every holding from then on.) These are draws, not a guarantee: with
# --hypothesis-show-statistics the events say how often each fate was met with
# a holding the loop had, and with one it did not have. What is certain in
# every run is in the examples above.
_WHAT_IT_HOLDS = st.fixed_dictionaries({
    'the_first_it_lists': st.sampled_from([True, True, True, False]),
    'another': st.sampled_from((None, None, None) + CONIDS),
    'bars_before_the_open': st.integers(min_value=1, max_value=3),
    'the_loop_has_run_since': st.booleans(),
})


@pytest.mark.timeout(900)
@pytest.mark.parametrize('isolated', [False, True], ids=['in-process', 'child-process'])
@settings(max_examples=20, deadline=None, suppress_health_check=list(HealthCheck))
@given(declares=st.fixed_dictionaries({name: _WHAT_IT_DECLARES for name in NAMED_FOR_ITS_FATE}),
       holds=st.fixed_dictionaries({name: _WHAT_IT_HOLDS for name in NAMED_FOR_ITS_FATE}),
       the_loop_runs_half_way=st.sampled_from([False, False, True]),
       before=st.lists(_A_TICK, max_size=16), after=st.lists(_A_TICK, min_size=12, max_size=24))
def test_what_a_strategy_holds_changes_nothing_about_what_it_is_handed(
        isolated, declares, holds, the_loop_runs_half_way, before, after):
    """The property of the section before - a deployment of each fate, the same
    model of what each is shown and of what of its reaches the executor - with
    positions open. The model of what a STRATEGY is handed does not mention
    them."""
    deployments = {name: dict(declares[name], fate=fate) for name, fate in NAMED_FOR_ITS_FATE.items()}
    directory = tempfile.mkdtemp(prefix='wp13-holdings-')
    ChildOfAStrategyInAnyState.seen = []
    installed = callback_worker_module.StrategyCallbackWorker
    callback_worker_module.StrategyCallbackWorker = ChildOfAStrategyInAnyState
    try:
        runtime = _service_in_any_state(directory, isolated)
        executor = _holding(runtime)
        entries = {name: _entry_in_any_state(name, d['conids'], d['universe'], sells=d['sells'],
                                             waits=d['fate'] == 'waiting for its history')
                   for name, d in deployments.items()}
        _configure(runtime, list(entries.values()))
        declared = {name: set(d['conids']) | set(UNIVERSES.get(d['universe'], ())) for name, d in deployments.items()}
        deployed = {name: runtime.get_strategy(name) for name in deployments}
        for name, d in deployments.items():
            if d['fate'] != 'never enabled':
                assert runtime.enable_strategy(name) == (
                    StrategyState.WAITING_HISTORICAL_DATA if d['fate'] == 'waiting for its history'
                    else StrategyState.RUNNING)

        # The positions that are open when the first tick arrives: first the
        # ones the management loop has seen, then the ones opened since it ran.
        held, the_loop_has = {}, set()
        for seen_by_the_loop in (True, False):
            for name, d in deployments.items():
                if holds[name]['the_loop_has_run_since'] is not seen_by_the_loop:
                    continue
                instruments = [d['conids'][0]] if holds[name]['the_first_it_lists'] else []
                if holds[name]['another'] is not None:
                    instruments.append(holds[name]['another'])
                for conid in dict.fromkeys(instruments):
                    held[(name, conid)] = OPEN - pd.Timedelta(minutes=holds[name]['bars_before_the_open'])
                    executor.hold(name, conid, held[(name, conid)], quantity=3.0 + len(held))
            if seen_by_the_loop:
                runtime._refresh_management_contexts()
                the_loop_has = set(held)

        market = Market(runtime)
        market.trades(before)
        completed_before = market.completed()
        ticks_before = {conid: len(stamps) for conid, stamps in market.ticks.items()}

        # Half-way: the instruction, the edit or the failure of each deployment's fate.
        file_changed = False
        for name, d in deployments.items():
            if d['fate'] in ('disabled', 'disabled and enabled again'):
                assert runtime.disable_strategy(name) == StrategyState.DISABLED
            if d['fate'] == 'disabled and enabled again':
                assert runtime.enable_strategy(name) == StrategyState.RUNNING
            elif d['fate'] == 'failed':
                _fails(runtime, deployed[name], isolated)
            elif d['fate'] == 'edited':
                entries[name] = _entry_in_any_state(name, d['conids'], d['universe'], sells=d['sells'], revision=1)
                file_changed = True
            elif d['fate'] == 'removed from the file':
                del entries[name]
                file_changed = True
        if file_changed:
            _configure(runtime, list(entries.values()))
        if the_loop_runs_half_way:
            runtime._refresh_management_contexts()

        market.trades(after)
        completed = market.completed()

        def the_loop_had_it(name, conid, after_half_way):
            return (name, conid) in the_loop_has or (the_loop_runs_half_way and after_half_way)

        # The model of the section before, word for word: it knows what each
        # deployment declared and what became of it, and nothing of what it holds.
        def bars_of(name):
            fate = deployments[name]['fate']
            while_enabled = (completed if fate in ENABLED_THROUGHOUT
                             else completed_before if fate in STOPPED_HALF_WAY else {})
            return Counter((name, conid, bar) for conid in declared[name] for bar in while_enabled.get(conid, []))

        expected = sum((bars_of(name) for name in deployments), Counter())

        # What this example can tell (for --hypothesis-show-statistics): a bar
        # completed, after the half-way point, on an instrument that a strategy
        # both declared and holds.
        for name, conid in held:
            if conid in declared[name] and completed[conid] != completed_before[conid]:
                event(f'a bar completed on an instrument HELD by a strategy that was by then: '
                      f'{deployments[name]["fate"]}; the management loop '
                      + ('had its holding' if the_loop_had_it(name, conid, True) else 'did not have its holding'))

        shown = _bars_shown(runtime, isolated)
        for name, conid, _, closes in shown:
            assert conid in declared[name], (
                f'{name} declared {sorted(declared[name])}, holds '
                f'{sorted(instrument for owner, instrument in held if owner == name)} and was shown conId {conid}')
            assert closes == [float(conid)], f'{name} was shown prices {closes} as the bars of conId {conid}'
        assert Counter((name, conid, bar) for name, conid, bar, _ in shown) == expected, (
            'with positions open, a strategy that is not enabled was shown a bar, or one that is enabled - '
            'running, or waiting for its history - was not shown a bar of an instrument it declared')

        handed = Counter((work.strategy_name, work.conid, pd.Timestamp(work.bar_ts).tz_convert('UTC'))
                         for work in runtime.handed)
        for name, d in deployments.items():
            mine = Counter({key: count for key, count in handed.items() if key[0] == name})
            if d['fate'] == 'waiting for its history' and not d['sells']:
                assert not mine - bars_of(name), f'{name}: a BUY was handed over for a bar the strategy was not shown'
            else:
                assert mine == bars_of(name), (
                    f'{name} ({d["fate"]}), with positions open: the executor was handed something other than '
                    f'what the strategy answered while it was enabled')
        for work in runtime.handed:
            d = deployments[work.strategy_name]
            assert work.action == (Action.SELL if d['sells'] else Action.BUY)
            assert work.state_running is (d['fate'] != 'waiting for its history'), (
                f'{work.strategy_name} ({d["fate"]}) was handed to the executor with state_running='
                f'{work.state_running}')

        # The holdings. Each is told about a bar at most once, in order, and
        # only about bars that completed on its own instrument. And it IS told
        # every bar that completed at a tick from which the runtime certainly
        # serves it, whatever became of its strategy: every tick after the
        # management loop has run with the position open and, before that,
        # every tick of an instrument that a deployment under its strategy's
        # name is dispatched - one that declares the instrument, or one that
        # was removed from the file and listed it by conId. (Who serves a
        # holding in an instrument its strategy does not watch, before the loop
        # has run, is not this file's to say: such a bar may be told or not.)
        def must_be_told(name, conid):
            d, stamps, told = deployments[name], market.ticks[conid], []
            for index, stamp in enumerate(stamps):
                after_half_way = index >= ticks_before[conid]
                if the_loop_had_it(name, conid, after_half_way):
                    served = True
                elif d['fate'] == 'removed from the file' and after_half_way:
                    served = conid in d['conids']
                else:
                    served = conid in declared[name]
                bars = sorted({earlier.floor('min') for earlier in stamps[:index]} - {stamp.floor('min')})
                if served and bars and bars[-1] not in told:
                    told.append(bars[-1])
            return told

        for name, conid in held:
            told, fate = executor.bars_told(name, conid), deployments[name]['fate']
            assert told == sorted(set(told)), (
                f'the holding of {name} ({fate}) in conId {conid} was told about a bar twice, or out of order')
            assert set(told) <= set(completed[conid]), (
                f'the holding of {name} ({fate}) in conId {conid} was told about a bar that did not complete '
                f'on its instrument')
            missed = [bar for bar in must_be_told(name, conid) if bar not in told]
            assert not missed, (
                f'the holding of {name} ({fate}) in conId {conid} was not told about {missed}: its time exits '
                f'were not evaluated on those bars (the management loop had it from the first tick: '
                f'{(name, conid) in the_loop_has}; it ran half-way: {the_loop_runs_half_way})')
        assert {(name, conid) for name, conid, _ in executor.told} <= set(held), (
            'a bar was reported for a position nobody holds')

        # ...and each deployment did end where its fate says, as in the section before.
        for name, d in deployments.items():
            strategy, fate, current = deployed[name], d['fate'], runtime.get_strategy(name)
            if fate == 'failed' and not isolated:
                raised = any(completed[conid] != completed_before[conid] for conid in declared[name])
                assert strategy.state == (StrategyState.ERROR if raised else StrategyState.RUNNING)
            else:
                assert strategy.state == IN_THE_END[fate]
            if fate == 'removed from the file':
                assert current is None and strategy in runtime._retired_strategies
            elif fate == 'edited':
                assert current is not strategy and strategy in runtime._retired_strategies
                assert current.state == StrategyState.RUNNING, 'the operator had enabled it: its replacement runs'
            else:
                assert current is strategy
    finally:
        callback_worker_module.StrategyCallbackWorker = installed
        DuckDBConnection._instances.clear()
        shutil.rmtree(directory, ignore_errors=True)
