"""A conId in strategy_runtime.yaml that is not an integer (BUG-22): the defect, pinned, and the part of it that is closed.

``strategy_runtime.yaml`` reaches the loader untyped, and the resolver decides
what a value means by its TYPE: an ``int`` is a conId, a ``str`` is a TICKER.
Measured against the real universe store holding AMD (conId 4391) beside a
Tokyo listing whose ticker is '4391':

    conids: ['4391']   loads; the resolver is asked the STRING and the
                       strategy is subscribed to the Tokyo listing (999001)
    conids: [4391.0]   loads; matches nothing; subscribed to nothing, silently
    conids: [true]     the same
    conids: '4391'     loads; the resolver is asked '4', '3', '9', '1'
    conids: 0          loads as a deployment with no conIds at all

and, separately, the first row of a resolver's answer is subscribed - and its
history backfilled - without comparing its conId with the one that was asked.

THE HARM IS CLOSED (owner decision 58, unit D75, the part of it that could be
built): the reconcile pass and the service's start subscribe a strategy only to
the row whose conId is the one it declared, so no bar of the listing that
answers a quoted number reaches its code, and nothing is bought. The rest is
NOT FIXED and still pinned ``xfail(strict)``: the loader loads such an entry,
the resolver is asked the value as it was written, and the history backfill
fetches the history of whatever answers. Decision 58 is "decouple exits, THEN
strict", and one half of the decoupling - a holding's own history backfill -
was handed back by D74: the bars that formed while the service was down reach
a holding only through the fetch its loaded strategy makes, so refusing the
entry, or comparing the row in the backfill, sends a ``max_hold_bars`` exit
later after a restart (tests/test_runtime_conid_exits.py, part 2, states those
seconds). Three shapes of a repair had been built in the 2026-12 remediation
(unit U11) and each was taken out again for exits of that kind.

* THE HARM, end to end with a real executor - closed, and these three pass: a
  BUY the strategy's code answers for a bar of the listing whose ticker the
  quoted number is opened a position on an instrument nobody declared;
* the history backfill fetches that listing's history - still pinned. (The
  other two places that took the first row of an answer were pinned where
  they were found, and both pins hold now: the reconcile pass in
  tests/invariants/test_tick_routing.py, the service's startup in
  tests/test_runtime_executor_composition.py.)
* the loader accepts an entry whose conids are not all integers, the resolver
  is asked the value as it was written, and nothing is said about it.

None of the pins prescribes a repair: each states what must not happen.

Real ``StrategyRuntime`` and a real ``UniverseAccessor`` over a temporary
DuckDB; for the harm, the stack of tests/test_runtime_conid_exits.py with a
real ``AutoExecutor``. The trader service is a stand-in that records what it
is asked.
"""
import asyncio
import dataclasses
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest
from ib_async import Contract

import test_runtime_authority_machine as machine
import trader.strategy.strategy_runtime as runtime_module
from test_runtime_authority_machine import (  # noqa: F401  (_environment: the stack's autouse fixture)
    _EXECUTOR_NOW, _armed_and_running, _environment)
from test_runtime_conid_exits import (  # noqa: F401  (running: a fixture)
    HELD, NUMERIC, QUOTED_BESIDE_THE_INTEGERS, _bar, _orders, _the_entry_is_written, _the_service_restarts,
    _the_trader_restarts, running)
from trader.data.data_access import SecurityDefinition
from trader.data.duckdb_store import DuckDBConnection
from trader.data.universe import Universe, UniverseAccessor
from trader.objects import Action
from trader.strategy.callback_worker import CallbackResult
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import Signal

AMD, TOKYO = 4391, 999001                               # AMD's conId; the Tokyo listing whose TICKER is '4391'

_DECISION = ('decision needed: new (BUG-22; no number in the decision list - the remediation plan had it as a '
             'FIX, and unit U11 handed it back: every shape of the repair delayed or lost a time exit, '
             'tests/test_runtime_conid_exits.py). ')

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
    Answers with the rows filed under whatever EQUALS the value asked."""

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

    def __init__(self, directory):
        super().__init__()
        self.accessor = UniverseAccessor(str(Path(directory) / 'universe.duckdb'), 'Universes')
        self.accessor.update(Universe('us', [_definition(
            symbol='AMD', conId=AMD, secType='STK', exchange='SMART', primaryExchange='NASDAQ', currency='USD')]))
        self.accessor.update(Universe('jp', [_definition(
            symbol='4391', conId=TOKYO, secType='STK', exchange='TSEJ', primaryExchange='TSEJ', currency='JPY')]))

    def resolve_symbol(self, symbol):
        self.asked.append(symbol)
        return self.accessor.resolve_symbol(symbol, first_only=type(symbol) is int)


def _runtime(directory, trader):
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
    runtime.universe_accessor = SimpleNamespace(get=lambda name: SimpleNamespace(security_definitions=[]))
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


def _file(conids_line, name='a'):
    return ('strategies:\n'
            f'  - name: {name}\n'
            '    module: watcher.py\n'
            '    class_name: Watcher\n'
            '    bar_size: 1 min\n'
            '    historical_days_prior: 0\n'
            f'    {conids_line}\n')


def _routed(runtime, name):
    strategy = runtime.get_strategy(name)
    return sorted(conid for conid, subscribers in runtime.strategies.items() if strategy in subscribers)


def _backfill(runtime):
    """Run the history backfill with the IB fetch replaced by a recorder."""
    fetched = []

    async def fetch(security, bar_size, historical_days, strategy_name):
        fetched.append((security.conId, strategy_name))
    runtime._fetch_history_with_resume = fetch
    runtime._reconnect_historical_client = AsyncMock()
    asyncio.run(runtime.get_historical_data())
    return fetched


@pytest.fixture
def runtime_log(monkeypatch):
    """ERROR messages of the runtime's own logger.

    Spied at the module's logger rather than read through caplog: the runtime
    imports some modules lazily, each of which re-applies the logging config on
    first import and can drop caplog's handler mid-test."""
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
# The harm: a position on an instrument nobody declared.
# ---------------------------------------------------------------------------
#
# The entry is [1111, 2222, 3333, '4391'] and '4391' is the ticker of the
# listing with conId 4444, which the broker trades as readily as the others.

SEQUENCES = {
    'in the same process': lambda stack, trader: None,
    'after a service restart': lambda stack, trader: _the_service_restarts(stack),
    'after a trader restart': _the_trader_restarts,
}


def _its_code_answers(stack, trader, conid, action, bars=2):
    """Bars of ``conid`` trade; if the strategy's code was handed one, it answers
    ``action``. Returns how many bars it was handed."""
    for worker in machine.ChildProcess.started:
        worker.inbox.clear()                             # only what is computed from here on
    for _ in range(bars):
        _bar(stack, trader, conid)
    handed = [item for item in stack.in_flight() if item.conid == conid]
    if handed:
        item = handed[0]
        _EXECUTOR_NOW[0] = pd.Timestamp(item.bar_ts) + pd.Timedelta(seconds=70)
        item.worker.inbox.remove(item)
        item.on_result(CallbackResult(item.conid, item.bar_ts, item.generation,
                                      Signal('x', action, 0.6, 0.4, quantity=5)))
        stack.run_executor()
    return len(handed)


class TestAQuotedConIdOpensAPositionOnTheListingWhoseTickerItIs:
    @pytest.mark.parametrize('sequence', sorted(SEQUENCES))
    def test_no_bar_of_that_listing_reaches_the_strategys_code_and_nothing_is_bought(self, running, sequence):
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        SEQUENCES[sequence](stack, trader)
        trader.publishing.add(NUMERIC)                   # even while somebody else has it published

        handed = _its_code_answers(stack, trader, NUMERIC, Action.BUY)

        assert handed == 0, f'the code was handed {handed} bar(s) of an instrument it never declared'
        assert _orders(stack) == [] and NUMERIC not in stack.sdk.broker, (_orders(stack), stack.sdk.broker)

    def test_control_a_bar_of_an_instrument_it_declared_does_reach_it_and_its_buy_is_executed(self, running):
        """What makes the pin above mean something: this is how a bar becomes a position."""
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)

        assert _its_code_answers(stack, trader, HELD, Action.BUY) >= 1
        assert _orders(stack) == [('BUY', 'BHP', 5, 'alpha')] and stack.sdk.broker == {HELD: 5}


# ---------------------------------------------------------------------------
# The history backfill, against the real universe store.
# ---------------------------------------------------------------------------

class TestTheHistoryBackfill:
    def test_control_the_integer_is_amd_and_only_amd(self, tmp_path):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file('conids: [4391]'))
        assert _routed(runtime, 'a') == [AMD] and trader.published == [AMD]
        assert trader.asked == [AMD] and trader.asked_types() == ['int']
        assert _backfill(runtime) == [(AMD, 'a')]

    @pytest.mark.xfail(strict=True, reason=_DECISION + (
        'get_historical_data takes the first row the resolver answers a quoted conId with - the listing whose '
        'TICKER it is - and fetches that listing\'s history'))
    def test_the_history_of_the_tokyo_listing_is_never_fetched_for_a_quoted_4391(self, tmp_path):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file('conids: [4391, "4391"]'))
        assert _backfill(runtime) == [(AMD, 'a')], 'history is fetched for AMD and never for the Tokyo listing'


# ---------------------------------------------------------------------------
# The loader accepts an entry whose conids are not all integers.
# ---------------------------------------------------------------------------
#
# Each of these LOADS (a quoted number, a float and a boolean pass the loader's
# int(); a falsy value reads as 'no conIds'). The resolver is then asked the
# value as it was written - a string is a TICKER to it - and when nothing
# answers, as here, a reconcile pass says nothing. The pin states the defect
# and no particular repair: it is met by an entry that is refused AND by one
# that is loaded with the offending member reported and never asked. Refusing
# the entry was the first shape of the repair and cost an adopted holding its
# time exit after a restart (tests/test_runtime_conid_exits.py, part 1).

LOADS_THOUGH_NOT_ALL_INTEGERS = [
    '["4391"]', '[4391, "4391"]', '[04391]', '[4391.0]', '[4.391e+3]', '[true]', '[yes]', '"4391"',
    '0', 'false', '""', '{}',
]


class TestTheLoaderAcceptsAnEntryWhoseConIdsAreNotAllIntegers:
    @pytest.mark.xfail(strict=True, reason=_DECISION + (
        'An entry whose conids are not all integers loads: the resolver is asked the quoted number as a TICKER, '
        'a float or a boolean as itself, a bare string per character, and when nothing answers a reconcile pass '
        'says nothing about it. The owner decides between refusing the entry (and then what gives a holding '
        'with no recorded exit policy its bar interval and session) and loading it with the offending member '
        'reported and never asked'))
    @pytest.mark.parametrize('written', LOADS_THOUGH_NOT_ALL_INTEGERS)
    def test_a_conid_that_is_not_an_integer_is_reported_and_never_asked_of_the_resolver(
            self, tmp_path, written, runtime_log):
        trader = Resolver()                              # answers nothing: what is said is not about an answer
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(f'conids: {written}', name='watcher'))
        runtime._reconcile_sync()

        assert all(type(asked) is int for asked in trader.asked), f'the resolver was asked {trader.asked!r}'
        assert any('watcher' in message for message in runtime_log), 'and nothing was said about the entry'

    @pytest.mark.parametrize('written', ['[4391]', '[0x1127]', '[+4391]', '[]', '~'])
    def test_control_integers_an_empty_list_and_an_absent_key_meet_it(self, tmp_path, written, runtime_log):
        """The spellings that ARE integers (a hex and a signed one included), and
        the two ways of declaring no conId at all: only integers are asked."""
        trader = Resolver({AMD: [_listing(AMD, 'AMD')]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(f'conids: {written}', name='watcher'))
        runtime._reconcile_sync()

        assert runtime.get_strategy('watcher') is not None
        assert all(type(asked) is int for asked in trader.asked) and runtime_log == []
