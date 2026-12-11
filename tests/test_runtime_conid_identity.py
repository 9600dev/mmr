"""A deployment is subscribed only to the conId it asked for (BUG-22).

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

What is fixed, and stated here:

* the three places that resolve a configured conId (the reconcile pass, the
  service's startup, the history backfill) use a row only when its conId IS the
  one asked, compared by value, and say so once when an answer is for something
  else;
* so a quoted number is subscribed to nothing: not to the listing whose ticker
  it is, and - nothing is coerced - not to the conId it spells either;
* for ALL configurations and ALL resolver answers, a deployment is routed only
  an instrument whose conId equals a number it declared, or a member of its
  universe.

What is NOT fixed, and pinned here as ``xfail(strict)``: the loader still
accepts an entry whose conids are not all integers. It loads; the resolver is
still ASKED the quoted number as a ticker (the answer is refused, above), a
float and a boolean as themselves, a bare string one character at a time; and
unless another instrument's row comes back, a reconcile pass says nothing
about it. Refusing such an entry was the first shape of this fix and was taken
out: with nothing loaded under the strategy's name, a holding whose exit
policy was not recorded with it lost its time exit at the next restart
(tests/test_runtime_conid_exits.py). What the loader should do with such an
entry is the owner's decision.

Real ``StrategyRuntime`` (loader, reconcile, startup, backfill) and a real
``UniverseAccessor`` over a temporary DuckDB. The trader service is a stand-in
that records what it is asked. What exits a holding is the other file's.
"""
import asyncio
import dataclasses
import os
import shutil
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Contract

import trader.strategy.strategy_runtime as runtime_module
from test_runtime_executor_composition import _row, _started, service  # noqa: F401  (service: a fixture)
from trader.data.data_access import SecurityDefinition
from trader.data.duckdb_store import DuckDBConnection
from trader.data.universe import Universe, UniverseAccessor
from trader.objects import BarSize
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import StrategyState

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
    IT ARRIVED - value and type - and every contract it was asked to publish.

    It is more generous than the real resolver: it answers with the rows filed
    under whatever EQUALS the value asked, so a float 22.0 finds what is filed
    under 22 and a quoted '22' what is filed under the string."""

    def __init__(self, rows=None):
        self.rows = rows if rows is not None else {}
        self.asked, self.published = [], []

    def get_status(self):
        return {'boot_id': 'boot'}

    def resolve_symbol(self, symbol):
        self.asked.append(symbol)
        try:
            return list(self.rows.get(symbol, []))
        except TypeError:                                # a value that cannot be a key answers nothing
            return []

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


def _inexact(messages):
    return [message for message in messages if 'the resolver answered with' in message]


# ---------------------------------------------------------------------------
# The case the project's rules name, against the real universe store.
# ---------------------------------------------------------------------------

# conids as written in the file -> what the strategy is routed. AMD only where
# the INTEGER 4391 is written; the Tokyo listing never.
QUOTED_4391 = {
    '["4391"]': [],
    "['4391']": [],
    '"4391"': [],                                       # a bare string: asked '4', '3', '9', '1'
    '[4391, "4391"]': [AMD],
    '["4391", 4391]': [AMD],
}


class TestAQuotedNumberIsNeitherTheListingWhoseTickerItIsNorTheNumber:
    def test_control_the_integer_is_amd_and_only_amd(self, tmp_path):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: [4391]')))
        assert _routed(runtime, 'a') == [AMD] and trader.published == [AMD]
        assert trader.asked == [AMD] and trader.asked_types() == ['int']

    @pytest.mark.parametrize('written', sorted(QUOTED_4391))
    def test_it_is_never_subscribed_to_the_tokyo_listing_and_nothing_is_coerced(self, tmp_path, written):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(_entry_text(conids_line=f'conids: {written}')))
        for _ in range(3):
            runtime._reconcile_sync()

        assert TOKYO not in runtime.strategies and TOKYO not in trader.published
        assert _routed(runtime, 'a') == QUOTED_4391[written], 'AMD only where the integer is written'
        assert sorted(set(trader.published)) == QUOTED_4391[written]

    def test_it_is_said_once_what_the_quoted_number_was_answered_with(self, tmp_path, runtime_log):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: ["4391"]')))
        for _ in range(3):
            runtime._reconcile_sync()
        said, = _inexact(runtime_log)                    # once, over four passes
        assert "strategy a declares conId '4391'" in said and "(conId 999001, '4391', 'TSEJ')" in said
        assert 'it is not subscribed and its history is not backfilled' in said

    def test_its_history_is_not_backfilled_either(self, tmp_path):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file(_entry_text(conids_line='conids: [4391, "4391"]')))
        assert _backfill(runtime) == [(AMD, 'a')], 'history is fetched for AMD and never for the Tokyo listing'


# ---------------------------------------------------------------------------
# Every shape a configuration file can hold: only a declared integer is routed.
# ---------------------------------------------------------------------------

# What the YAML parser makes of a spelling decides the type, so the comments
# are as measured (PyYAML, YAML 1.1), not as one might expect. The first nine
# are the shapes of the remediation brief.
YAML_SHAPES = [
    '[4391]',
    '["4391"]',
    '[4391.0]',
    '[true]',
    '"4391"',
    '4391',
    '[AMD]',
    '[null]',
    '[[1]]',
    "['4391']",
    '[4391, "4391"]',
    '[0x1127]',                                         # a hex integer: it IS 4391
    '[+4391]',                                          # a signed integer: 4391
    '[4.391e+3]',                                       # a float needs a point AND a signed exponent ...
    '[4391e0]',                                         # ... without them it is a string
    '[04391]',                                          # a zero-padded number is a string, not 4391
    '[yes]',                                            # yes / no / on / off are booleans
    '[~]',
    'AMD',
    '0',
    'false',
    '""',
    '{}',
    '[]',
    '~',                                                # an explicit null: the key is absent
]


def _integers_written(written):
    """The members of ``conids: <written>`` that the YAML parser reads as integers."""
    parsed = yaml.safe_load(f'c: {written}')['c']
    return sorted({member for member in parsed if type(member) is int}) if isinstance(parsed, list) else []


class TestEveryShapeAConfigurationFileCanHold:
    @pytest.mark.parametrize('written', YAML_SHAPES)
    def test_only_an_integer_it_declared_is_ever_routed_or_published(self, tmp_path, written):
        """Whether the entry loads is not this test's business (most of these
        do, as they did before). Whatever it does, the deployment watches AMD
        exactly when the integer 4391 is written, and nothing else ever."""
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(_entry_text(conids_line=f'conids: {written}')))
        for _ in range(2):
            runtime._reconcile_sync()

        expected = [AMD] if AMD in _integers_written(written) else []
        if runtime.get_strategy('a') is not None:
            assert _routed(runtime, 'a') == expected
        assert sorted(runtime.strategies) in ([], expected) and sorted(set(trader.published)) in ([], expected)
        assert TOKYO not in runtime.strategies and TOKYO not in trader.published

    def test_control_the_spellings_that_are_the_integer(self):
        assert [written for written in YAML_SHAPES if _integers_written(written) == [AMD]] == [
            '[4391]', '[4391, "4391"]', '[0x1127]', '[+4391]']


# ---------------------------------------------------------------------------
# NOT fixed: the loader accepts an entry whose conids are not all integers.
# ---------------------------------------------------------------------------
#
# Each of these LOADS today (a quoted number, a float and a boolean pass the
# loader's int(); a falsy value reads as 'no conIds'). The resolver is then
# asked the value as it was written - a string is a TICKER to it - and when
# nothing answers, as here, a reconcile pass says nothing. The pin states the
# defect and no particular repair: it is met by an entry that is refused AND
# by one that is loaded with the offending member reported and skipped. It is
# not met today, for any of them (an entry that did NOT load would meet it:
# nothing asked, and a failed load is an ERROR that names the strategy).

LOADS_THOUGH_NOT_ALL_INTEGERS = [
    '["4391"]', '[4391, "4391"]', '[04391]', '[4391.0]', '[4.391e+3]', '[true]', '[yes]', '"4391"',
    '0', 'false', '""', '{}',
]


class TestTheLoaderStillAcceptsAnEntryWhoseConIdsAreNotAllIntegers:
    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: new - BUG-22, the loader half (no number in the decision list yet). An entry whose '
        'conids are not all integers still loads: the resolver is asked the quoted number as a TICKER, a float '
        'or a boolean as itself, a bare string per character, and when nothing answers a reconcile pass says '
        'nothing about it. '
        'Refusing the entry was taken out of U11: with nothing loaded under the name, a holding with no '
        'recorded exit policy lost its time exit after a restart (tests/test_runtime_conid_exits.py). The '
        'owner decides between refusing it (and then what gives such a holding its bar interval and session) '
        'and loading it with the offending member reported and never asked'))
    @pytest.mark.parametrize('written', LOADS_THOUGH_NOT_ALL_INTEGERS)
    def test_a_conid_that_is_not_an_integer_is_reported_and_never_asked_of_the_resolver(
            self, tmp_path, written, runtime_log):
        trader = Resolver()                              # answers nothing: what is said is not about an answer
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(_entry_text(name='watcher', conids_line=f'conids: {written}')))
        runtime._reconcile_sync()

        assert all(type(asked) is int for asked in trader.asked), f'the resolver was asked {trader.asked!r}'
        assert any('watcher' in message for message in runtime_log), 'and nothing was said about the entry'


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

    def test_no_row_is_the_instrument_a_quoted_number_asks_for(self, tmp_path):
        """Not the listing whose ticker it is, and not the conId it spells."""
        runtime = _runtime(tmp_path, Resolver())
        rows = [_listing(TOKYO, '4391', 'TSEJ'), _listing(AMD, 'AMD'), _listing(4391.0, 'AMD')]
        assert runtime._exact_definitions(rows, '4391', SimpleNamespace(name='a')) == []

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
            assert runtime.get_strategy('a').state != StrategyState.ERROR, 'a reconcile pass fails no strategy'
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
    st.lists(st.sampled_from(POOL), unique=True, max_size=3),            # weighted towards plain integers
    st.lists(_MEMBER, max_size=3),
    st.sampled_from(['11', 11, 0, True, {}]))
_DEPLOYMENT = st.fixed_dictionaries({'conids': _CONIDS, 'universe': st.sampled_from([None, None, 'left', 'right'])})
# What the resolver answers for one number: any rows, in any order - the one
# asked, the same number as a float, strangers, or nothing. Generated once for
# the number asked as a number and once for it asked as a QUOTED string (a
# ticker to the resolver), so that a string can be answered with the very
# instrument whose conId it spells.
_ANSWER = st.lists(st.sampled_from(['exact', 'as a float', 'stranger', 'other stranger']), max_size=3, unique=True)


def _answer_rows(conid, answer):
    rows = {'exact': _listing(conid), 'as a float': _listing(float(conid)),
            'stranger': _listing(STRANGERS[0], 'X'), 'other stranger': _listing(STRANGERS[1], 'Y')}
    return [rows[kind] for kind in answer]


def _members(conids):
    """The members of a ``conids`` value that is a list; nothing else has any
    that could be an instrument of the pool (a bare string is its characters)."""
    return conids if isinstance(conids, list) else []


def _numbers_declared(conids):
    """The pool instruments a ``conids`` value declares: a member that is a
    NUMBER equal to one. A quoted number declares nothing, wherever it stands."""
    return {conid for conid in POOL
            if any(isinstance(member, (int, float)) and member == conid for member in _members(conids))}


@settings(max_examples=150, deadline=None, suppress_health_check=list(HealthCheck))
@given(deployments=st.fixed_dictionaries({name: _DEPLOYMENT for name in ('a', 'b', 'c')}),
       answers=st.fixed_dictionaries({conid: _ANSWER for conid in POOL}),
       quoted_answers=st.fixed_dictionaries({str(conid): _ANSWER for conid in POOL}),
       passes=st.integers(min_value=1, max_value=3))
def test_a_deployment_is_routed_only_an_instrument_whose_conid_is_a_number_it_declared_or_a_universe_member(
        deployments, answers, quoted_answers, passes):
    directory = tempfile.mkdtemp(prefix='u11-identity-')
    try:
        rows = {conid: _answer_rows(conid, answer) for conid, answer in answers.items()}
        rows.update({quoted: _answer_rows(int(quoted), answer) for quoted, answer in quoted_answers.items()})
        trader = Resolver(rows)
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

        allowed = set()
        for name, deployment in deployments.items():
            if runtime.get_strategy(name) is None:
                assert _routed(runtime, name) == []
                continue
            numbers, members = _numbers_declared(deployment['conids']), set(UNIVERSES.get(deployment['universe'], ()))
            allowed |= numbers | members
            routed = set(_routed(runtime, name))
            # Only what it declared ...
            assert routed <= numbers | members, (
                f'{name} declared {deployment["conids"]!r} and universe members {sorted(members)} '
                f'and is routed {sorted(routed)}')
            # ... and every INTEGER it declared for which the resolver HAD the row:
            # refusing the wrong row must not cost a deployment the right one.
            integers = {member for member in _members(deployment['conids']) if type(member) is int} & set(POOL)
            resolvable = {conid for conid in integers if {'exact', 'as a float'} & set(answers[conid])}
            assert resolvable | members <= routed, (
                f'{name} is routed {sorted(routed)} and not {sorted((resolvable | members) - routed)}')

        # Nothing was published, routed or backfilled that nobody declared.
        assert set(trader.published) <= allowed and set(runtime.strategies) <= allowed
        assert not set(STRANGERS) & (set(trader.published) | set(runtime.strategies))
        assert {conid for conid, _ in fetched} <= allowed
    finally:
        DuckDBConnection._instances.clear()
        shutil.rmtree(directory, ignore_errors=True)
