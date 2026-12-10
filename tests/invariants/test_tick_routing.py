"""A strategy only ever sees, and so only ever trades, the instruments it declared.

    For ALL configurations and ALL interleavings of ticks, a deployment's
    ``on_prices`` (or its worker's ``submit``) is called only for an instrument in
    the set it declared - its integer ``conids`` and the members of its
    ``universe`` - with that instrument's own bars, each completed bar exactly
    once, and the ``SignalWork`` the executor is handed carries that conId and
    the deployment's name. A strategy that is not running is handed nothing.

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
and a quoted conId in the configuration is looked up as a TICKER.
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
from ib_async import Contract, Ticker

import trader.strategy.callback_worker as callback_worker_module
from trader.data.data_access import SecurityDefinition
from trader.data.duckdb_store import DuckDBConnection
from trader.data.universe import Universe, UniverseAccessor
from trader.strategy.callback_worker import CallbackResult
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
        'BUG-22: the first definition resolve_symbol returns is subscribed without checking that '
        'its conId is the one that was asked for'))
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
        'BUG-22: a quoted conId in strategy_runtime.yaml reaches resolve_symbol as a string, is matched '
        'against the TICKER, and the strategy is subscribed to the Tokyo listing whose ticker is 4391'))
    def test_a_quoted_4391_is_refused_or_is_amd_and_never_the_tokyo_ticker(self, tmp_path):
        runtime, trader = _configured_with(tmp_path, '["4391"]')
        assert 999001 not in runtime.strategies and 999001 not in trader.published
