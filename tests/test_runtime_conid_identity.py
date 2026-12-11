"""A deployment's conIds are integers, and it is subscribed only to the conId it asked for (BUG-22).

``strategy_runtime.yaml`` reaches the loader untyped, and the resolver decides
what a value means by its TYPE: an ``int`` is a conId, a ``str`` is a TICKER.
Measured on the tree before this fix, against the real universe store holding
AMD (conId 4391) beside a Tokyo listing whose ticker is '4391':

    conids: ['4391']   loaded; the resolver was asked the STRING and the
                       strategy was subscribed to the Tokyo listing (999001)
    conids: [4391.0]   loaded; matched nothing; subscribed to nothing, silently
    conids: [true]     the same
    conids: '4391'     loaded; the resolver was asked '4', '3', '9', '1'
    conids: 0          loaded as a deployment with no conIds at all

and, separately, the first row of a resolver's answer was subscribed (and its
history backfilled) without comparing its conId with the one that was asked.

What is stated here:

* the loader accepts ``conids`` only when it is absent or a list of integers
  that are not booleans. Every other shape is that ENTRY's failure - nothing is
  loaded for it, the deployment it would have replaced is retired, the retry is
  bounded - and never the file's: the entries around it are applied;
* nothing is coerced: a quoted number is not read as the number;
* the three places that resolve a configured conId (the reconcile pass, the
  service's startup, the history backfill) use a row only when its conId IS the
  one asked, compared by value, and say so once when an answer is for something
  else;
* for ALL configurations and ALL resolver answers, a deployment is routed only
  instruments it declared as integers or that are members of its universe;
* an exit is untouched: the holding of a deployment whose edited entry is
  refused still gets its time exit and an operator's close, exactly as it does
  after any other edit that does not load.

Real ``StrategyRuntime`` (loader, reconcile, startup, backfill), a real
``UniverseAccessor`` over a temporary DuckDB, and for the exits a real
``AutoExecutor``. The trader service is a stand-in that records what it is asked.
"""
import asyncio
import dataclasses
import os
import shutil
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest
import yaml
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Contract

import trader.strategy.callback_worker as callback_worker_module
import trader.strategy.strategy_runtime as runtime_module
from test_intent_support import inline_worker
from test_runtime_authority_machine import (  # noqa: F401  (_environment: the stack's autouse fixture)
    BASE, ELSEWHERE, Stack, _EXECUTOR_NOW, _armed_and_running, _dispatch_one_bar, _environment)
from test_runtime_executor_composition import _row, _started, service  # noqa: F401  (service: a fixture)
from trader.data.data_access import SecurityDefinition
from trader.data.duckdb_store import DuckDBConnection
from trader.data.universe import Universe, UniverseAccessor
from trader.objects import Action, BarSize
from trader.strategy.callback_worker import CallbackResult
from trader.strategy.strategy_runtime import StrategyRuntime, _conids_refusal
from trader.trading.strategy import Signal, StrategyState

AMD, TOKYO = 4391, 999001                               # AMD's conId; the Tokyo listing whose TICKER is '4391'

_SOURCE = '''
from trader.trading.strategy import Strategy

class Watcher(Strategy):
    def on_prices(self, prices):
        return None
'''


def _listing(conid, symbol=None, venue='NASDAQ'):
    return Contract(conId=conid, symbol=symbol or f'S{conid}', secType='STK', exchange='SMART', primaryExchange=venue)


class Resolver:
    """Stands in for trader_service. Records every argument of resolve_symbol AS
    IT ARRIVED - value and type - and every contract it was asked to publish."""

    def __init__(self, rows=None):
        self.rows = rows if rows is not None else {}
        self.asked, self.published = [], []

    def get_status(self):
        return {'boot_id': 'boot'}

    def resolve_symbol(self, symbol):
        self.asked.append(symbol)
        return list(self.rows.get(symbol, [])) if isinstance(symbol, (int, str)) else []

    def publish_contract(self, contract, delayed=False):
        self.published.append(contract.conId)

    def asked_types(self):
        return sorted({type(symbol).__name__ for symbol in self.asked})


def _definition(**values):
    blank = {'str': '', 'int': 0, 'float': 0.0, 'bool': False}
    fields = {}
    for field in dataclasses.fields(SecurityDefinition):
        kind = field.type if isinstance(field.type, str) else field.type.__name__
        fields[field.name] = blank[kind]
    fields.update(values)
    return SecurityDefinition(**fields)


class Catalogue(Resolver):
    """``Trader.resolve_symbol`` reduced to what it does - ask the real universe
    store, first match only for an integer - over the catalogue the project's
    rules use as their example: AMD is conId 4391, and '4391' is a Tokyo ticker."""

    def __init__(self, directory, amd_conid=AMD):
        super().__init__()
        self.accessor = UniverseAccessor(str(Path(directory) / 'universe.duckdb'), 'Universes')
        self.accessor.update(Universe('us', [_definition(
            symbol='AMD', conId=amd_conid, secType='STK', exchange='SMART', primaryExchange='NASDAQ',
            currency='USD')]))
        self.accessor.update(Universe('jp', [_definition(
            symbol='4391', conId=TOKYO, secType='STK', exchange='TSEJ', primaryExchange='TSEJ', currency='JPY')]))

    def resolve_symbol(self, symbol):
        self.asked.append(symbol)
        return self.accessor.resolve_symbol(symbol, first_only=type(symbol) is int)


def _runtime(directory, trader, universes=None):
    """A strategy runtime over temporary files, never connected to anything."""
    directory = Path(directory)
    (directory / 'strategies').mkdir(parents=True, exist_ok=True)
    (directory / 'strategies' / 'watcher.py').write_text(_SOURCE)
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
    runtime._isolate_callbacks = False
    runtime.storage = None
    members = universes if universes is not None else {}
    runtime.universe_accessor = SimpleNamespace(get=lambda name: SimpleNamespace(
        security_definitions=[_listing(conid) for conid in members[name]]))
    runtime.event_store = MagicMock()
    runtime.zmq_messagebus_client = MagicMock()
    runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: trader)
    runtime.auto_executor = SimpleNamespace(submit_signal=lambda work: True, open_entry_bar=lambda *args: None)
    return runtime


_STAMP = [1_700_000_000]


def _apply(runtime, text):
    """Write the configuration file as TEXT - the types are the YAML parser's,
    not this test's - and run one reconcile pass over it."""
    path = Path(runtime.strategy_config_file)
    path.write_text(text)
    _STAMP[0] += 10
    os.utime(path, (_STAMP[0], _STAMP[0]))
    runtime._reconcile_sync()


def _entry_text(name='a', conids_line='conids: [4391]', extra=''):
    return (f'  - name: {name}\n'
            '    module: watcher.py\n'
            '    class_name: Watcher\n'
            '    bar_size: 1 min\n'
            '    historical_days_prior: 0\n'
            f'    {conids_line}\n' + extra)


def _file(*entries):
    return 'strategies:\n' + ''.join(entries)


def _routed(runtime, name):
    strategy = runtime.get_strategy(name)
    return sorted(conid for conid, subscribers in runtime.strategies.items() if strategy in subscribers)


@pytest.fixture
def runtime_log(monkeypatch):
    """ERROR messages of the runtime's own logger.

    Spied at the module's logger rather than read through caplog: the runtime
    imports some modules lazily, each of which re-applies the logging config on
    first import and can drop caplog's handler mid-test. A count of 'said once'
    must not depend on that."""
    seen = []
    original = runtime_module.logging.error

    def spy(message, *args, **kwargs):
        seen.append(str(message) % args if args else str(message))
        return original(message, *args, **kwargs)
    monkeypatch.setattr(runtime_module.logging, 'error', spy)
    return seen


@pytest.fixture(autouse=True)
def _no_enforcement_and_no_leaked_connections(monkeypatch):
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    yield
    DuckDBConnection._instances.clear()


# ---------------------------------------------------------------------------
# The rule, as a function.
# ---------------------------------------------------------------------------

ACCEPTED = [None, [], (), [4391], (4391,), [4391, 265598], [0], [-1], [2 ** 40]]
REFUSED = {
    # (the value, what the refusal must name)
    'a quoted number in a list': (['4391'], "'4391' (str)"),
    'a ticker in a list': (['AMD'], "'AMD' (str)"),
    'a float in a list': ([4391.0], '4391.0 (float)'),
    'a fractional float in a list': ([4391.5], '4391.5 (float)'),
    'true in a list': ([True], 'True (bool)'),
    'false in a list': ([False], 'False (bool)'),
    'null in a list': ([None], 'None (NoneType)'),
    'a nested list': ([[1]], '[1] (list)'),
    'a mapping in a list': ([{'conid': 1}], "{'conid': 1} (dict)"),
    'one bad member among good ones': ([7, '4391', 8], "'4391' (str)"),
    'a bare quoted number': ('4391', "'4391' (str, not a list)"),
    'a bare ticker': ('AMD', "'AMD' (str, not a list)"),
    'a bare integer': (4391, '4391 (int, not a list)'),
    'a bare zero': (0, '0 (int, not a list)'),
    'a bare float': (4391.0, '4391.0 (float, not a list)'),
    'a bare true': (True, 'True (bool, not a list)'),
    'a bare false': (False, 'False (bool, not a list)'),
    'an empty string': ('', "'' (str, not a list)"),
    'a mapping': ({}, '{} (dict, not a list)'),
    'a set': ({4391}, '{4391} (set, not a list)'),
}


class TestTheRule:
    @pytest.mark.parametrize('conids', ACCEPTED, ids=repr)
    def test_absent_or_a_list_of_integers_is_accepted(self, conids):
        assert _conids_refusal(conids) is None

    @pytest.mark.parametrize('label', sorted(REFUSED))
    def test_every_other_shape_is_refused_naming_what_is_wrong(self, label):
        conids, named = REFUSED[label]
        assert _conids_refusal(conids) == named

    def test_every_offending_member_is_named_and_no_good_one(self):
        assert _conids_refusal([7, '4391', 4391.0, True, 8]) == "'4391' (str), 4391.0 (float), True (bool)"

    @settings(max_examples=300, deadline=None)
    @given(st.recursive(
        st.one_of(st.none(), st.booleans(), st.integers(), st.floats(allow_nan=True), st.text(max_size=4)),
        lambda children: st.lists(children, max_size=4), max_leaves=8))
    def test_it_is_accepted_exactly_when_it_is_absent_or_a_list_of_integers_that_are_not_booleans(self, conids):
        """The whole rule, over values of the shapes a YAML document can hold."""
        is_a_list_of_conids = isinstance(conids, list) and all(type(conid) is int for conid in conids)
        assert (_conids_refusal(conids) is None) == (conids is None or is_a_list_of_conids)


# ---------------------------------------------------------------------------
# The shapes, through the YAML parser and the real loader, against the real
# universe store.
# ---------------------------------------------------------------------------

# conids as written in the file -> does the entry load, and if not, what the
# failure names. The first nine are the shapes of the remediation brief.
YAML_SHAPES = {
    '[4391]': None,
    '["4391"]': "'4391' (str)",
    '[4391.0]': '4391.0 (float)',
    '[true]': 'True (bool)',
    '"4391"': "'4391' (str, not a list)",
    '4391': '4391 (int, not a list)',
    '[AMD]': "'AMD' (str)",
    '[null]': 'None (NoneType)',
    '[[1]]': '[1] (list)',
    # ... and the ones found while writing the fix.
    "['4391']": "'4391' (str)",
    '[4391, "4391"]': "'4391' (str)",
    # What the YAML parser makes of a spelling decides the type, so these are
    # written as measured (PyYAML, YAML 1.1), not as one might expect:
    '[0x1127]': None,                                   # a hex integer: it IS 4391
    '[+4391]': None,                                    # a signed integer: 4391
    '[4.391e+3]': '4391.0 (float)',                     # a float needs a point AND a signed exponent ...
    '[4391e0]': "'4391e0' (str)",                       # ... without them it is a string
    '[04391]': "'04391' (str)",                         # a zero-padded number is a string, not 4391
    '[yes]': 'True (bool)',                             # yes / no / on / off are booleans
    '[~]': 'None (NoneType)',
    'AMD': "'AMD' (str, not a list)",
    '0': '0 (int, not a list)',
    'false': 'False (bool, not a list)',
    '""': "'' (str, not a list)",
    '{}': '{} (dict, not a list)',
    '[]': None,
    '~': None,                                          # an explicit null: the key is absent
}


class TestEveryShapeAConfigurationFileCanHold:
    @pytest.mark.parametrize('written', sorted(YAML_SHAPES))
    def test_it_loads_only_as_a_list_of_integers_and_a_refusal_names_the_value(self, tmp_path, written, runtime_log):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(_entry_text(conids_line=f'conids: {written}')))

        named = YAML_SHAPES[written]
        strategy = runtime.get_strategy('a')
        if named is None:
            assert strategy is not None, f'conids: {written} did not load'
            parsed = yaml.safe_load(f'c: {written}')['c']
            assert strategy.conids == (parsed or []), 'and it holds the integers as written, or none'
            assert all(type(conid) is int for conid in strategy.conids)
            return
        assert strategy is None, f'conids: {written} loaded with conids {getattr(strategy, "conids", None)!r}'
        assert 'a' in runtime._load_failures, 'it is this entry\'s recorded failure'
        said, = [message for message in runtime_log if 'failed to load strategy a ' in message]
        assert f'conids must be a list of integer conIds, got {named}; a quoted number is a ticker' in said
        assert trader.asked == [] and trader.published == [] and runtime.strategies == {}, (
            'nothing was asked of the resolver, published or routed for it')

    def test_control_the_integer_is_amd_and_only_amd(self, tmp_path):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: [4391]')))
        assert _routed(runtime, 'a') == [AMD] and trader.published == [AMD]
        assert trader.asked == [AMD] and trader.asked_types() == ['int']

    @pytest.mark.parametrize('written', ['["4391"]', '"4391"', '[4391, "4391"]', "['4391']"])
    def test_a_quoted_4391_never_reaches_the_tokyo_listing_whose_ticker_it_is(self, tmp_path, written):
        """The case the project's rules name. Nothing is asked as a string,
        nothing is published, nothing is routed - and it is not read as AMD
        either: a quoted number is refused, not guessed at."""
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)

        for _ in range(4):                               # the first pass and every retry of the failed load
            _apply(runtime, _file(_entry_text(conids_line=f'conids: {written}')))

        assert runtime.get_strategy('a') is None
        assert trader.asked == [], f'the resolver was asked {trader.asked!r}'
        assert TOKYO not in runtime.strategies and TOKYO not in trader.published
        assert AMD not in runtime.strategies and AMD not in trader.published, 'and nothing was coerced'

    def test_no_shape_is_ever_asked_of_the_resolver_as_anything_but_an_integer(self, tmp_path):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        for index, written in enumerate(sorted(YAML_SHAPES)):
            _apply(runtime, _file(_entry_text(name=f's{index}', conids_line=f'conids: {written}')))
        assert trader.asked_types() in ([], ['int']), f'asked: {trader.asked!r}'
        assert set(trader.published) <= {AMD}

    def test_the_refusal_is_retried_a_bounded_number_of_times_and_then_parked(self, tmp_path, runtime_log):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: ["4391"]')))
        for _ in range(6):
            runtime._reconcile_sync()
        attempts = [message for message in runtime_log if 'failed to load strategy a ' in message]
        assert len(attempts) == runtime_module._MAX_LOAD_ATTEMPTS
        assert 'giving up until its YAML entry or source changes' in attempts[-1]
        assert runtime._load_retry_pending() == []

    def test_repairing_the_entry_loads_it(self, tmp_path):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: ["4391"]')))
        assert runtime.get_strategy('a') is None
        _apply(runtime, _file(_entry_text(conids_line='conids: [4391]')))
        assert _routed(runtime, 'a') == [AMD] and 'a' not in runtime._load_failures


class TestARefusedEntryIsItsOwnFailureAndNotTheFiles:
    """Raised beside the loader's required-field check, the same refusal would
    end the pass over the file (and, at startup, the service). It is raised
    inside the loader's own handling instead: the entries around it are applied."""

    @pytest.mark.parametrize('position', ['first', 'middle', 'last'])
    def test_the_entries_around_it_are_loaded_and_subscribed(self, tmp_path, position):
        trader = Resolver({11: [_listing(11)], 22: [_listing(22)]})
        runtime = _runtime(tmp_path, trader)
        good = [_entry_text(name='left', conids_line='conids: [11]'),
                _entry_text(name='right', conids_line='conids: [22]')]
        bad = _entry_text(name='bad', conids_line='conids: ["4391"]')
        entries = {'first': [bad] + good, 'middle': [good[0], bad, good[1]], 'last': good + [bad]}[position]

        _apply(runtime, _file(*entries))

        assert sorted(s.name for s in runtime.strategy_implementations) == ['left', 'right']
        assert (_routed(runtime, 'left'), _routed(runtime, 'right')) == ([11], [22])
        assert runtime._config_mtime == _STAMP[0], 'the file was accepted as applied'

    def test_config_loader_does_not_raise_for_it(self, tmp_path):
        """What the service's startup awaits, unguarded."""
        runtime = _runtime(tmp_path, Resolver())
        Path(runtime.strategy_config_file).write_text(_file(_entry_text(conids_line='conids: ["4391"]')))
        runtime.config_loader(runtime.strategy_config_file)
        assert runtime.get_strategy('a') is None and 'a' in runtime._load_failures

    def test_load_strategy_itself_does_not_raise_for_it(self, tmp_path):
        runtime = _runtime(tmp_path, Resolver())
        runtime.load_strategy(name='a', bar_size_str='1 min', conids=['4391'], universe=None,
                              historical_days_prior=0, module='watcher.py', class_name='Watcher', description='')
        assert runtime.get_strategy('a') is None and 'a' in runtime._load_failures

    def test_control_load_strategy_still_raises_for_a_missing_required_field(self, tmp_path):
        """Untouched: the check that precedes the loader's own handling."""
        runtime = _runtime(tmp_path, Resolver())
        with pytest.raises(ValueError, match='need name, bar_size, class_name and module'):
            runtime.load_strategy(name='a', bar_size_str='1 min', conids=[4391], universe=None,
                                  historical_days_prior=0, module='watcher.py', class_name='', description='')

    def test_an_edit_from_integers_to_a_refused_shape_retires_the_running_deployment(self, tmp_path):
        """As every edit that does not load does: the old deployment's opening
        authority does not outlive the entry that granted it."""
        trader = Resolver({11: [_listing(11)]})
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: [11]', extra='    auto_execute: true\n')))
        assert runtime.enable_strategy('a') == StrategyState.RUNNING
        strategy = runtime.get_strategy('a')
        generation = strategy.ctx.deployment_generation
        assert runtime._opening_authorized('a', generation)

        _apply(runtime, _file(_entry_text(conids_line='conids: [11, "4391"]', extra='    auto_execute: true\n')))

        assert runtime.get_strategy('a') is None and strategy in runtime._retired_strategies
        assert not runtime._opening_authorized('a', generation)
        assert strategy.state == StrategyState.DISABLED and strategy.ctx.auto_execute is False
        assert all(strategy not in subscribers for subscribers in runtime.strategies.values())

    def test_an_unchanged_integer_entry_is_not_reloaded(self, tmp_path):
        trader = Resolver({11: [_listing(11)]})
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: [11]')))
        strategy = runtime.get_strategy('a')
        _apply(runtime, _file(_entry_text(conids_line='conids: [11]')))
        assert runtime.get_strategy('a') is strategy


# ---------------------------------------------------------------------------
# A row is used only when it is the instrument that was asked for.
# ---------------------------------------------------------------------------

M1 = BarSize.Mins1


def _backfill(runtime):
    """Run the history backfill with the IB fetch replaced by a recorder."""
    fetched = []

    async def fetch(security, bar_size, historical_days, strategy_name):
        fetched.append((security.conId, strategy_name))
    runtime._fetch_history_with_resume = fetch
    runtime._reconnect_historical_client = AsyncMock()
    asyncio.run(runtime.get_historical_data())
    return fetched


def _inexact(messages):
    return [message for message in messages if 'the resolver answered with' in message]


class TestTheRowUsedIsTheInstrumentAskedFor:
    def test_exact_definitions_keeps_the_rows_for_the_conid_and_drops_the_rest(self, tmp_path):
        runtime = _runtime(tmp_path, Resolver())
        strategy = SimpleNamespace(name='a')
        rows = [_listing(999, 'OTHER'), _listing(22), _listing(7), _listing(22, 'AGAIN')]
        assert [row.symbol for row in runtime._exact_definitions(rows, 22, strategy)] == ['S22', 'AGAIN']
        assert runtime._exact_definitions([], 22, strategy) == []
        assert runtime._exact_definitions(None, 22, strategy) == []
        assert runtime._exact_definitions([SimpleNamespace(symbol='no conId at all')], 22, strategy) == []

    def test_it_compares_by_value_so_a_row_stored_as_a_float_is_the_instrument(self, tmp_path):
        runtime = _runtime(tmp_path, Resolver())
        row = _listing(4391.0, 'AMD')
        assert runtime._exact_definitions([row], 4391, SimpleNamespace(name='a')) == [row]

    @pytest.mark.parametrize('answer', ['another instrument', 'another instrument first, then the one asked',
                                        'the one asked first, then another'])
    def test_the_reconcile_pass(self, tmp_path, answer, runtime_log):
        rows = {'another instrument': [_listing(999, 'OTHER')],
                'another instrument first, then the one asked': [_listing(999, 'OTHER'), _listing(22)],
                'the one asked first, then another': [_listing(22), _listing(999, 'OTHER')]}[answer]
        trader = Resolver({22: rows})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(_entry_text(conids_line='conids: [22]')))
        for _ in range(3):
            runtime._reconcile_sync()

        assert 999 not in runtime.strategies and 999 not in trader.published
        if answer == 'another instrument':
            assert _routed(runtime, 'a') == [] and trader.published == []
            said, = _inexact(runtime_log)                # once, over four passes
            assert 'strategy a declares conId 22' in said and "(conId 999, 'OTHER', 'NASDAQ')" in said
        else:
            assert _routed(runtime, 'a') == [22] and trader.published == [22]
            assert _inexact(runtime_log) == []

    def test_the_history_backfill(self, tmp_path, runtime_log):
        trader = Resolver({11: [_listing(11)], 22: [_listing(999, 'OTHER')], 33: [_listing(999, 'OTHER'), _listing(33)]})
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: [11, 22, 33]')))
        runtime_log.clear()                              # what the reconcile pass said is its own test

        fetched = _backfill(runtime)

        assert fetched == [(11, 'a'), (33, 'a')], 'history is fetched for the instrument asked, never for 999'
        assert not runtime._backfill_due(22, M1), 'and the instrument that has no definition is not held for ever'
        assert (22, M1) not in runtime._backfill_failures and (22, M1) not in runtime._backfill_pending

    def test_the_service_startup(self, service, tmp_path, monkeypatch, runtime_log):
        """At startup an instrument with no definition is the strategy's
        failure (ERROR state), as it always was; an answer for another
        instrument is no definition."""
        rows = {1111: [_row(1111, 'WDS')], 2222: [_row(999, 'OTHER')]}
        strategy, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows,
                                               [1111, 2222])
        assert routed == [1111] and published == [1111]
        assert strategy.state == StrategyState.ERROR
        said, = _inexact(runtime_log)
        assert 'strategy watcher declares conId 2222' in said and "(conId 999, 'OTHER', 'ASX')" in said

    def test_it_is_said_once_per_strategy_and_conid_across_all_three_places(self, tmp_path, runtime_log):
        trader = Resolver({22: [_listing(999, 'OTHER')], 33: [_listing(998, 'THIRD')]})
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(name='a', conids_line='conids: [22, 33]'),
                              _entry_text(name='b', conids_line='conids: [22]')))
        for _ in range(3):
            runtime._reconcile_sync()
        _backfill(runtime)
        _backfill(runtime)

        said = _inexact(runtime_log)
        assert sorted((message.split(' declares conId ')[0], message.split(' declares conId ')[1].split(' ')[0])
                      for message in said) == [('strategy a', '22'), ('strategy a', '33'), ('strategy b', '22')]

    def test_an_answer_of_many_rows_is_named_by_its_first_five(self, tmp_path, runtime_log):
        runtime = _runtime(tmp_path, Resolver())
        rows = [_listing(900 + n, f'X{n}') for n in range(8)]
        assert runtime._exact_definitions(rows, 22, SimpleNamespace(name='a')) == []
        said, = _inexact(runtime_log)
        assert "(conId 904, 'X4', 'NASDAQ'), ..." in said and 'X5' not in said

    def test_an_empty_answer_says_nothing_here(self, tmp_path, runtime_log):
        """Unchanged: 'no definition' has its own branch in each caller."""
        trader = Resolver({})
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: [404]')))
        assert _routed(runtime, 'a') == [] and trader.asked == [404]
        assert _inexact(runtime_log) == []


class TestACatalogueRowThatStoresTheConIdAsAFloat:
    """The comparison is by value on purpose. A catalogue written by an older
    importer can hold 4391.0 where it means 4391; the resolver matches such a
    row for the integer, and requiring ``type(row.conId) is int`` here would
    silently take the feed of a deployment that has one today."""

    def test_an_integer_conid_whose_row_carries_a_float_is_still_subscribed(self, tmp_path, runtime_log):
        trader = Catalogue(tmp_path, amd_conid=4391.0)
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(_entry_text(conids_line='conids: [4391]')))

        assert trader.asked == [4391] and trader.asked_types() == ['int']
        assert _routed(runtime, 'a') == [4391] and trader.published == [4391]
        assert _inexact(runtime_log) == []

    def test_and_its_history_is_still_backfilled(self, tmp_path):
        trader = Catalogue(tmp_path, amd_conid=4391.0)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: [4391]')))
        assert _backfill(runtime) == [(4391, 'a')]


# ---------------------------------------------------------------------------
# For ALL configurations and ALL resolver answers.
# ---------------------------------------------------------------------------

POOL = (11, 22, 33)
UNIVERSES = {'left': (11, 22), 'right': (33,)}
STRANGERS = (901, 902)                                   # instruments no deployment here ever declares

# One member of a conids list as a YAML document can hold it: an integer from
# the pool, or the same number in a shape that is not an integer.
_MEMBER = st.one_of(
    st.sampled_from(POOL),
    st.sampled_from(POOL).map(str),
    st.sampled_from(POOL).map(float),
    st.sampled_from(['AMD', True, False, None, [11], 11.5]))
_CONIDS = st.one_of(
    st.lists(st.sampled_from(POOL), unique=True, max_size=3),            # weighted towards entries that load
    st.lists(_MEMBER, max_size=3),
    st.sampled_from(['11', 11, 0, True, {}]))
_DEPLOYMENT = st.fixed_dictionaries({'conids': _CONIDS, 'universe': st.sampled_from([None, None, 'left', 'right'])})
# What the resolver answers for one conId: any rows, in any order - the one
# asked, the same number as a float, strangers, or nothing.
_ANSWER = st.lists(st.sampled_from(['exact', 'as a float', 'stranger', 'other stranger']), max_size=3, unique=True)


def _answer_rows(conid, answer):
    rows = {'exact': _listing(conid), 'as a float': _listing(float(conid)),
            'stranger': _listing(STRANGERS[0], 'X'), 'other stranger': _listing(STRANGERS[1], 'Y')}
    return [rows[kind] for kind in answer]


@settings(max_examples=150, deadline=None, suppress_health_check=list(HealthCheck))
@given(deployments=st.fixed_dictionaries({name: _DEPLOYMENT for name in ('a', 'b', 'c')}),
       answers=st.fixed_dictionaries({conid: _ANSWER for conid in POOL}),
       passes=st.integers(min_value=1, max_value=3))
def test_a_deployment_is_routed_only_instruments_it_declared_as_integers_or_that_are_in_its_universe(
        deployments, answers, passes):
    directory = tempfile.mkdtemp(prefix='u11-identity-')
    try:
        trader = Resolver({conid: _answer_rows(conid, answer) for conid, answer in answers.items()})
        runtime = _runtime(directory, trader, universes=UNIVERSES)
        entries = [dict(name=name, module='watcher.py', class_name='Watcher', bar_size='1 min',
                        historical_days_prior=0, conids=deployment['conids'],
                        **({'universe': deployment['universe']} if deployment['universe'] else {}))
                   for name, deployment in deployments.items()]
        Path(runtime.strategy_config_file).write_text(yaml.safe_dump({'strategies': entries}))
        _STAMP[0] += 10
        os.utime(runtime.strategy_config_file, (_STAMP[0], _STAMP[0]))
        for _ in range(passes):
            runtime._reconcile_sync()
        fetched = _backfill(runtime)

        declared = {}
        for name, deployment in deployments.items():
            conids = deployment['conids']
            loads = isinstance(conids, list) and all(type(conid) is int for conid in conids)
            assert (runtime.get_strategy(name) is not None) == loads, (
                f'{name}: conids {conids!r} {"did not load" if loads else "loaded"}')
            if loads:
                declared[name] = (set(conids), set(UNIVERSES.get(deployment['universe'], ())))

        # No resolver call was ever made with anything but an integer.
        assert all(type(asked) is int for asked in trader.asked), trader.asked

        for name, (integers, members) in declared.items():
            routed = set(_routed(runtime, name))
            # Only what it declared ...
            assert routed <= integers | members, (
                f'{name} declared conIds {sorted(integers)} and universe members {sorted(members)} '
                f'and is routed {sorted(routed)}')
            # ... and every instrument it declared for which the resolver HAD the
            # row: refusing the wrong row must not cost a deployment the right one.
            resolvable = {conid for conid in integers if {'exact', 'as a float'} & set(answers[conid])}
            assert resolvable | members <= routed, (
                f'{name} is routed {sorted(routed)} and not {sorted((resolvable | members) - routed)}')

        # Nothing was published, routed or backfilled that nobody declared.
        everything = set().union(*[integers | members for integers, members in declared.values()]) if declared else set()
        assert set(trader.published) <= everything and set(runtime.strategies) <= everything
        assert not set(STRANGERS) & (set(trader.published) | set(runtime.strategies))
        assert {conid for conid, _ in fetched} <= everything
    finally:
        DuckDBConnection._instances.clear()
        shutil.rmtree(directory, ignore_errors=True)


# ---------------------------------------------------------------------------
# An exit is untouched.
# ---------------------------------------------------------------------------
#
# The state this fix newly refuses for opens: a deployment whose edited entry
# holds a conId that is not an integer is not loaded, and the deployment it
# would have replaced is retired. The reference is an edit that already did
# not load before this fix (a weekly bar size): the holding's exits after the
# two must be the same.

HELD = 2222                                              # BHP

EDITS_THAT_DO_NOT_LOAD = {
    'the reference: a weekly bar size': dict(bar_size='1 week'),
    'a quoted conId beside the integers': dict(conids=[1111, 2222, 3333, '4391']),
    'every conId quoted': dict(conids=['1111', '2222', '3333']),
    'a float conId': dict(conids=[1111, 2222.0, 3333]),
    'conids as a bare string': dict(conids='2222'),
}


@pytest.fixture
def stack(tmp_path):
    built = Stack(tmp_path)
    yield built
    built.close()


def _a_signal_comes_back(stack, item, action, **exit_rule):
    _EXECUTOR_NOW[0] = pd.Timestamp(item.bar_ts) + pd.Timedelta(seconds=70)
    item.worker.inbox.remove(item)
    item.on_result(CallbackResult(item.conid, item.bar_ts, item.generation,
                                  Signal('x', action, 0.6, 0.4, conid=ELSEWHERE, quantity=7, **exit_rule)))
    stack.run_executor()


def _orders(stack):
    return [(call['action'], call['symbol'], call['quantity']) for call in stack.sdk.propose_calls]


def _holding(stack, **exit_rule):
    strategy = _armed_and_running(stack)
    _a_signal_comes_back(stack, _dispatch_one_bar(stack, HELD), Action.BUY, **exit_rule)
    assert _orders(stack) == [('BUY', 'BHP', 7.0)] and stack.sdk.broker == {HELD: 7.0}
    return strategy


def _edited(stack, edit):
    """The operator edits the entry of the strategy that holds the position."""
    stack.entries['alpha'] = stack.entry('alpha', **EDITS_THAT_DO_NOT_LOAD[edit])
    stack.apply()
    assert stack.runtime.get_strategy('alpha') is None, 'the edit did not load'


@pytest.mark.parametrize('edit', sorted(EDITS_THAT_DO_NOT_LOAD))
class TestTheHoldingOfADeploymentWhoseEditedEntryIsRefused:
    def test_the_deployment_is_retired_and_kept_for_its_exits(self, stack, edit):
        strategy = _holding(stack)
        generation = strategy.ctx.deployment_generation
        _edited(stack, edit)
        assert strategy in stack.runtime._retired_strategies
        assert not stack.authorized('alpha', generation)
        assert stack.executor.state.open_position('alpha', HELD)['quantity'] == 7.0, 'the holding is still its own'

    def test_its_time_exit_fires_on_the_bar_it_is_due(self, stack, edit):
        _holding(stack, max_hold_bars=2)

        _edited(stack, edit)
        sold_after = []
        for _ in range(4):
            stack.bar(HELD)
            _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
            stack.run_executor()
            sold_after.append(_orders(stack)[1:])

        assert sold_after == [[], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)]]
        assert stack.sdk.broker == {HELD: 0.0} and stack.flat('alpha', HELD)

    def test_an_operator_close_goes_through_its_executor(self, stack, edit):
        _holding(stack)

        _edited(stack, edit)
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
        report = inline_worker(stack.executor).operator_close('alpha', HELD, 'the operator closes it')

        assert report['status'] in ('SUBMITTED', 'CLOSED'), report
        assert _orders(stack) == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)]
        assert stack.sdk.broker == {HELD: 0.0}

    def test_no_new_position_is_opened_for_it(self, stack, edit):
        _holding(stack)
        stack.bar(HELD)
        waiting, = stack.in_flight()                     # a BUY its code was still computing

        _edited(stack, edit)
        _a_signal_comes_back(stack, waiting, Action.BUY)
        for _ in range(3):
            stack.bar(HELD)
        stack.run_executor()

        assert _orders(stack) == [('BUY', 'BHP', 7.0)], 'only the position it already held'
        assert stack.in_flight() == [], 'and no bar is handed to code nobody deployed'


def _everything_the_executor_and_the_broker_saw(directory, edit):
    """A holding, a SELL already with the strategy's code, the edit that does
    not load, that SELL coming back, and then three more bars."""
    directory.mkdir()
    stack = Stack(directory)
    try:
        _holding(stack, max_hold_bars=5)
        stack.bar(HELD)
        waiting, = stack.in_flight()
        _edited(stack, edit)
        _a_signal_comes_back(stack, waiting, Action.SELL)
        for _ in range(3):
            stack.bar(HELD)
            _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
            stack.run_executor()
        decisions = [(action, decision) for action, decision, _reason in stack.executor.state.db.execute(
            'SELECT action, decision, reason FROM auto_exec_bar_log ORDER BY rowid', fetch='all')]
        return dict(orders=_orders(stack), approved=len(stack.sdk.approve_calls), broker=dict(stack.sdk.broker),
                    decisions=decisions, flat=stack.flat('alpha', HELD))
    finally:
        stack.close()


@pytest.mark.parametrize('edit', sorted(set(EDITS_THAT_DO_NOT_LOAD) - {'the reference: a weekly bar size'}))
def test_what_reaches_the_broker_is_what_reaches_it_after_any_other_edit_that_does_not_load(edit, tmp_path):
    """No outcome is written down here: the reference is an edit this fix did
    not touch. Whatever the executor does with a SELL the retired deployment
    had computed, and with the bars that follow, it does the same for a
    refused conId."""
    reference = _everything_the_executor_and_the_broker_saw(tmp_path / 'reference', 'the reference: a weekly bar size')
    refused = _everything_the_executor_and_the_broker_saw(tmp_path / 'refused', edit)
    assert refused == reference
    assert reference['orders'][0] == ('BUY', 'BHP', 7.0), 'the holding both sides started from'


# ---------------------------------------------------------------------------
# The stated limit.
# ---------------------------------------------------------------------------
#
# The one thing that reaches the broker before this fix and does not after it,
# measured against the tree before it: an entry edited so that it holds a
# non-integer BESIDE valid integers (`[1111, 2222, 3333, '4391']`, a float
# member, a boolean member) used to load a replacement that kept the feed of the
# valid integers - and was authorized to open on a configuration naming an
# instrument nobody meant. That replacement went on computing bars, so a SELL
# it computed afterwards closed the holding. Now nothing is loaded for such an
# entry, as for every other entry that cannot be loaded: no bar is handed to
# any code, so no signal - a SELL included - is computed for it. It is the
# documented outcome ('the strategy will log an error and be disabled'), it is
# why the refusal is logged at ERROR on every attempt, and it is stated here so
# that it is a known fact and not a discovery: the holding is NOT stranded. Its
# time exit and an operator's close are what exit it.

VALID_INTEGERS_BESIDE_A_MEMBER_THAT_IS_NOT_ONE = {
    'a quoted conId beside the integers': [1111, 2222, 3333, '4391'],
    'a float beside the integers': [1111, 2222.0, 3333],
    'a boolean beside the integers': [1111, 2222, 3333, True],
}


@pytest.mark.parametrize('shape', sorted(VALID_INTEGERS_BESIDE_A_MEMBER_THAT_IS_NOT_ONE))
class TestTheStatedLimit:
    def _held_and_then_edited(self, stack, shape, **exit_rule):
        _holding(stack, **exit_rule)
        stack.entries['alpha'] = stack.entry('alpha', conids=VALID_INTEGERS_BESIDE_A_MEMBER_THAT_IS_NOT_ONE[shape])
        stack.apply()

    def test_nothing_is_deployed_under_the_name_and_nothing_may_open(self, stack, shape):
        self._held_and_then_edited(stack, shape)
        assert stack.runtime.get_strategy('alpha') is None
        assert stack.current_generation('alpha') is None, 'no deployment generation holds opening authority'
        assert all(s.name != 'alpha' for subscribers in stack.runtime.strategies.values() for s in subscribers)

    def test_no_bar_is_handed_to_any_code_so_no_signal_is_computed_for_it(self, stack, shape):
        self._held_and_then_edited(stack, shape)
        for conid in (1111, 2222, 3333) * 2:             # the valid integers trade on
            stack.bar(conid)
        assert stack.in_flight() == [], 'the replacement that used to keep these feeds is not there to compute'
        stack.run_executor()
        assert _orders(stack) == [('BUY', 'BHP', 7.0)] and stack.sdk.broker == {HELD: 7.0}, 'and the holding is held'

    def test_the_holding_is_exited_by_its_time_exit(self, stack, shape):
        self._held_and_then_edited(stack, shape, max_hold_bars=2)
        for _ in range(3):
            stack.bar(HELD)
            _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
            stack.run_executor()
        assert _orders(stack) == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)]
        assert stack.sdk.broker == {HELD: 0.0} and stack.flat('alpha', HELD)

    def test_the_holding_is_exited_by_an_operator_close(self, stack, shape):
        self._held_and_then_edited(stack, shape)
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
        report = inline_worker(stack.executor).operator_close('alpha', HELD, 'the operator closes it')
        assert report['status'] in ('SUBMITTED', 'CLOSED'), report
        assert _orders(stack) == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)] and stack.sdk.broker == {HELD: 0.0}

    def test_repairing_the_entry_deploys_it_again_under_a_new_generation(self, stack, shape):
        """The way back is the operator's: write the integers."""
        strategy = _armed_and_running(stack)
        before = strategy.ctx.deployment_generation
        stack.entries['alpha'] = stack.entry('alpha', conids=VALID_INTEGERS_BESIDE_A_MEMBER_THAT_IS_NOT_ONE[shape])
        stack.apply()
        assert stack.runtime.get_strategy('alpha') is None

        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()

        repaired = stack.runtime.get_strategy('alpha')
        assert repaired is not None and repaired.state == StrategyState.RUNNING, 'the operator had it enabled'
        assert repaired.ctx.deployment_generation != before
        assert stack.authorized('alpha', repaired.ctx.deployment_generation) and not stack.authorized('alpha', before)
