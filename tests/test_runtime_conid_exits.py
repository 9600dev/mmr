"""What exits a holding while its strategy's entry holds a conId that is not an integer (BUG-22).

``conids`` reaches the loader untyped. Three things are true of this unit's
fix, and each is a part of this file:

1. THE LOADER STILL LOADS SUCH AN ENTRY (``TestTheTimeExitOfAnAdoptedHolding``).
   Refusing it - nothing loaded under the strategy's name - was the first shape
   of the fix and was taken out again, because of a holding whose exit policy
   was not recorded with it (adopted with ``mmr strategies adopt``, or
   attributed before 2026-09-13). Such a holding takes its bar interval and its
   session from the strategy LOADED under its name; with none loaded it gets no
   managed context, no exit feed and no time exit ('time exits are deferred'),
   and that is what a restart of the strategy service, or of the trader
   service, then left it with. Measured on the tree before this unit against
   the tree with the refusal, a real runtime and a real executor: before, SELL
   BHP 7 and flat; with the refusal, no order and 7 still held, in every case
   of part 1 that is not the control. Whether an entry that is not all
   integers may be refused is therefore the owner's question and not a repair;
   it is pinned as a strict xfail in tests/test_runtime_conid_identity.py.
   Pinned here the same way is what the refusal had closed in the other
   direction, and what is open again as it was before this unit: an entry
   written as a bare string and then repaired stops every tick of the process.

2. WHAT IS FIXED is what the strategy is subscribed to: at the three places
   that resolve a configured conId a row is used only when its conId is the one
   asked. A quoted number is asked of the resolver as a TICKER; when a listing
   with that ticker exists the strategy used to be subscribed to it - and
   could open a position on it. It no longer is.
   ``TestAQuotedConIdThatIsAnotherListingsTicker`` is every exit of a holding
   in that state: the time exit, an operator's close and the broker stop are
   what they were, and so is a SELL the strategy's own code computes for an
   instrument it declared after an edit in the running service.

3. THE LIMIT of 2 (``TestTheLimit``), stated so that it is a known fact and
   not a discovery. A strategy computes signals only for instruments it is
   subscribed to, and only while it is not in ERROR.
   * It is not handed the bars of the listing it is no longer subscribed to,
     so a SELL of its own for a holding ON THAT LISTING is never computed.
     Such a holding exists only if the defect opened it before this fix ran.
   * At the START of the service an instrument with no definition is the
     strategy's failure (its ERROR state). That was so for a quoted conId that
     NOTHING answers and is now so for one that another listing answers. In
     ERROR it computes nothing, a SELL of its own for a declared instrument
     included - the documented outcome for a conId that does not resolve ('the
     strategy will log an error and be disabled').
   In both cases the holding is exited by its time exit, by an operator's close
   and by its broker stop, as before: parts 2 and 3 say so test by test.

Every test of parts 1 and 2 has the same outcome on the tree before this unit:
they state exits, not the fix. The tests of part 3 that state the fix or its
limit do not, and say so.

Real ``StrategyRuntime`` and real ``AutoExecutor`` throughout; the trader
service is a stand-in that answers ``resolve_symbol`` through the real
``UniverseAccessor``. Two harnesses: the stack of
tests/test_runtime_authority_machine.py (a service process is a new runtime and
one reconcile pass; the strategy's code is a stand-in the test answers for),
and the real service start of tests/test_runtime_executor_composition.py (the
real constructor, ``connect()`` and ``run()``; the strategy's code runs).
"""
import asyncio
import dataclasses
import datetime as dt
import queue
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest
import yaml
from ib_async import Contract

import test_runtime_authority_machine as machine
import trader.strategy.strategy_runtime as runtime_module
from review.test_review_market_data_contract import _ticker
from review.test_review_strategy_contract import _write_strategy
from test_intent_support import inline_worker
from test_runtime_authority_machine import (  # noqa: F401  (_environment: the stack's autouse fixture)
    BASE, ELSEWHERE, Stack, _EXECUTOR_NOW, _armed_and_running, _environment)
from test_runtime_executor_composition import (  # noqa: F401  (service: a fixture)
    BAR, _NoHistory, _NoTicks, _buy, _row, _wire_broker, service)
from trader.data.data_access import SecurityDefinition
from trader.data.universe import Universe, UniverseAccessor
from trader.objects import Action
from trader.strategy.auto_executor import BarWork, SignalWork
from trader.strategy.callback_worker import CallbackResult
from trader.strategy.execution_queue import ManagementWork
from trader.trading.strategy import Signal, StrategyState

LISTED = dict(machine.LISTINGS)                          # 1111 WDS, 2222 BHP, 3333 CSL: what the strategy declares
HELD = 2222                                              # BHP
QUOTED = '4391'                                          # a conId as an operator's hand wrote it: in quotes
NUMERIC = ELSEWHERE                                      # conId 4444: the listing whose TICKER is 4391

# An entry's conids that are not all integers. Each LOADS, as it did before
# this unit, and what it is subscribed to differs from shape to shape; what
# must not differ is that a holding of the strategy is exited.
NOT_ALL_INTEGERS = {
    'a quoted conId beside the integers': [1111, 2222, 3333, QUOTED],
    'every conId quoted': ['1111', '2222', '3333'],
    'a float beside the integers': [1111, 2222.0, 3333],
    'a boolean beside the integers': [1111, 2222, 3333, True],
    'conids false': False,
}
EVERY_SHAPE = {'control: the integers': [1111, 2222, 3333], **NOT_ALL_INTEGERS}
QUOTED_BESIDE_THE_INTEGERS = NOT_ALL_INTEGERS['a quoted conId beside the integers']


def _definition(**values):
    blank = {'str': '', 'int': 0, 'float': 0.0, 'bool': False}
    fields = {}
    for field in dataclasses.fields(SecurityDefinition):
        kind = field.type if isinstance(field.type, str) else field.type.__name__
        fields[field.name] = blank[kind]
    fields.update(values)
    return SecurityDefinition(**fields)


class Catalogue:
    """trader_service reduced to what the runtime asks of it: ``Trader.resolve_symbol``
    over the real universe store (first match only for an integer), a boot id,
    and what it is publishing ticks for.

    ``numeric_ticker``: whether the catalogue also holds the listing whose
    TICKER is the quoted number. Without it a quoted conId is answered with
    nothing; with it, with that listing's row."""

    def __init__(self, directory, numeric_ticker):
        Path(directory).mkdir(parents=True, exist_ok=True)
        self.accessor = UniverseAccessor(str(Path(directory) / 'catalogue.duckdb'), 'Universes')
        self.accessor.update(Universe('asx', [_definition(
            symbol=ticker, conId=conid, secType='STK', exchange='SMART', primaryExchange='ASX', currency='AUD')
            for conid, ticker in sorted(LISTED.items())]))
        if numeric_ticker:
            self.accessor.update(Universe('numeric', [_definition(
                symbol=QUOTED, conId=NUMERIC, secType='STK', exchange='SMART', primaryExchange='ASX',
                currency='AUD')]))
        self.boot = 'boot-1'
        self.publishing = set()

    def get_status(self):
        return {'boot_id': self.boot}

    def resolve_symbol(self, symbol):
        return self.accessor.resolve_symbol(symbol, first_only=type(symbol) is int)

    def publish_contract(self, contract, delayed=False):
        self.publishing.add(contract.conId)

    def restart(self):
        """A new trader process: nothing the previous one published is published any more."""
        self.boot = 'boot-2'
        self.publishing.clear()


def _tick_contract(conid):
    return Contract(conId=conid, symbol=LISTED.get(conid, QUOTED), secType='STK', exchange='ASX',
                    primaryExchange='ASX', currency='AUD')


# ---------------------------------------------------------------------------
# The stack: a service process is a new runtime and one reconcile pass.
# ---------------------------------------------------------------------------

@pytest.fixture
def running(tmp_path, monkeypatch):
    """``stack, trader = running(numeric_ticker=...)``: a strategy service whose
    every process - the first and each restarted one - talks to one trader."""
    built = []

    def build(numeric_ticker):
        trader = Catalogue(tmp_path / 'trader', numeric_ticker)
        monkeypatch.setattr(machine, '_TraderRpc', lambda: trader)
        stack = Stack(tmp_path / 'service')
        built.append(stack)
        return stack, trader

    yield build
    for stack in built:
        stack.close()


def _bar(stack, trader, conid=HELD):
    """One more minute passes. The instrument's tick reaches the service only if
    the trader process is publishing it: nobody asked, nothing arrives."""
    stack.minute += 1
    if conid in trader.publishing:
        stack.volume[conid] = stack.volume.get(conid, 1000) + 7
        when = BASE + pd.Timedelta(minutes=stack.minute, seconds=10)
        stack.runtime.on_ticker_next(_ticker(_tick_contract(conid), when, 100.0, stack.volume[conid]))
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
    stack.run_executor()


def _manage(stack):
    """One pass of the service's one-second management loop."""
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
    stack.process(ManagementWork())
    stack.runtime._refresh_management_contexts()


def _tick_of_the_service(stack):
    """What the running service does between two bars: a management pass and a reconcile pass."""
    _manage(stack)
    stack.runtime._reconcile_sync()


def _bars(stack, trader, count, conid=HELD):
    for _ in range(count):
        _bar(stack, trader, conid)
        _tick_of_the_service(stack)


def _orders(stack):
    """What was sent to the broker since the holding existed."""
    return [(call['action'], call['symbol'], call['quantity'])
            for call in stack.sdk.propose_calls[getattr(stack, 'orders_counted_from', 0):]]


def _adopted(stack, conid=HELD, quantity=7, max_hold_bars=None, close_by_time=None):
    """A holding attributed to 'alpha' by a build that recorded no opening
    intent, adopted by the operator. Its bar interval and its session are
    recorded nowhere: only the strategy loaded under its name knows them."""
    executor = stack.executor
    entry = (BASE + pd.Timedelta(minutes=stack.minute)).to_pydatetime()
    executor.state.record_open('alpha', conid, float(quantity), entry, 51, close_by_time, max_hold_bars)
    executor.state.db.execute(
        "UPDATE auto_exec_positions SET ownership_epoch=NULL, ownership_started_at=NULL "
        "WHERE strategy=? AND conid=?", ['alpha', conid])
    stack.sdk.broker[conid] = float(quantity)
    inline_worker(executor).adopt_legacy_holding('alpha', conid, avg_cost=100.0)
    stack.run_executor()
    assert stack.executor.state.open_position('alpha', conid)['quantity'] == float(quantity)
    assert _orders(stack) == [], 'the holding was adopted, not bought'


def _opened_by_the_executor(stack, conid=HELD, quantity=7, **exit_rule):
    """The strategy's BUY, handed to the executor the way the runtime hands every
    signal over. The bar interval and the session are recorded with the holding."""
    strategy = stack.runtime.get_strategy('alpha')
    bar_ts = BASE + pd.Timedelta(minutes=stack.minute)
    _EXECUTOR_NOW[0] = bar_ts + pd.Timedelta(seconds=70)
    stack.runtime._submit_auto_execution(
        strategy, conid, Signal('x', Action.BUY, 0.6, 0.4, quantity=quantity, **exit_rule), bar_ts)
    stack.run_executor()
    assert stack.executor.state.open_position('alpha', conid)['quantity'] == float(quantity)
    stack.orders_counted_from = len(stack.sdk.propose_calls)     # the orders that count start after the entry


HOLDINGS = {'policy recorded with it': _opened_by_the_executor, 'adopted, no recorded policy': _adopted}


def _the_entry_is_written(stack, conids):
    """The operator edits the entry of the strategy that holds the position; the
    running service picks the edit up on its next pass."""
    stack.entries['alpha'] = stack.entry('alpha', conids=conids)
    stack.apply()
    _tick_of_the_service(stack)


def _the_service_restarts(stack):
    stack.start()
    _tick_of_the_service(stack)


def _the_trader_restarts(stack, trader):
    trader.restart()
    _tick_of_the_service(stack)


SEQUENCES = {
    'in the same process': lambda stack, trader: None,
    'after a service restart': lambda stack, trader: _the_service_restarts(stack),
    'after a trader restart': _the_trader_restarts,
}


def _sold(stack, symbol='BHP', quantity=7.0, conid=HELD):
    return (_orders(stack) == [('SELL', symbol, quantity)] and stack.sdk.broker.get(conid) == 0.0
            and stack.flat('alpha', conid))


def _seen(stack):
    return f'orders {_orders(stack)}, the broker holds {stack.sdk.broker}'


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


def _operator_closes(stack, conid=HELD):
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
    return inline_worker(stack.executor).operator_close('alpha', conid, 'the operator closes it')


# ---------------------------------------------------------------------------
# The real service start: real constructor, real connect(), real run().
# ---------------------------------------------------------------------------

_WATCHES = '''
from trader.trading.strategy import Strategy

class Watcher(Strategy):
    THRESHOLD = 20
    def on_prices(self, prices):
        return None
'''

_SELLS = '''
from trader.objects import Action
from trader.trading.strategy import Signal, Strategy

class Watcher(Strategy):
    """Answers SELL on every bar it is handed."""
    THRESHOLD = 20
    def on_prices(self, prices):
        return Signal(self.name, Action.SELL, 0.6, 0.4)
'''


def _drain(executor):
    """What the executor's worker thread does, until its queue is empty."""
    while True:
        try:
            work = executor._queue.get(timeout=0)
        except queue.Empty:
            return
        if isinstance(work, SignalWork):
            executor._reconcile_once()
            executor._process_signal(work)
        elif isinstance(work, BarWork):
            executor._process_bar(work)
        elif isinstance(work, ManagementWork):
            executor._management_queued = False
            executor.manage_positions()


def _a_real_start(service, tmp_path, monkeypatch, *, conids, numeric_ticker, held=HELD, adopted=True,
                  max_hold_bars=2, code=_WATCHES, operator_closes=False, bars=7):
    """A previous process leaves a holding of 'watcher' behind, the operator
    having enabled the strategy there; then the service is started on an entry
    whose conids are ``conids``: the configuration is loaded and the
    instruments subscribed by the startup's own loop, the management loop is
    the service's own task. Then what the running service does - a management
    pass each second, a reconcile pass every thirty - is made to happen
    ``bars`` times, and the held instrument ticks if anything asked the trader
    to publish it.

    Returns what reached the broker after the start, and the strategy's state."""
    quantity = 7.0 if held == HELD else 5.0
    # ---- the previous process ----------------------------------------------------------------
    first = service(trading_mode='paper')
    executor, sdk = _wire_broker(first, monkeypatch)
    sdk.LISTINGS = {**sdk.LISTINGS, NUMERIC: ('RIO', 'ASX', 'AUD')}      # the broker trades it as readily
    module = _write_strategy(tmp_path / 'strategies', 'watcher', _WATCHES)
    first.load_strategy(name='watcher', bar_size_str='1 min', conids=[1111, 2222, 3333], universe=None,
                        historical_days_prior=0, module=str(module), class_name='Watcher', description='',
                        auto_execute=True, params={'THRESHOLD': 5})
    assert first.enable_strategy('watcher') == StrategyState.RUNNING     # and that is saved
    if adopted:
        executor.state.record_open('watcher', held, quantity, BAR.to_pydatetime(), 51, None, max_hold_bars)
        executor.state.db.execute(
            "UPDATE auto_exec_positions SET ownership_epoch=NULL, ownership_started_at=NULL "
            "WHERE strategy=? AND conid=?", ['watcher', held])
        sdk.broker[held] = quantity
        inline_worker(executor).adopt_legacy_holding('watcher', held, avg_cost=100.0)
    else:
        first._submit_auto_execution(first.get_strategy('watcher'), held,
                                     _buy(quantity=quantity, max_hold_bars=max_hold_bars), BAR)
    _drain(executor)
    assert sdk.broker.get(held) == quantity and executor.state.open_position('watcher', held)['quantity'] == quantity
    orders_before = len(sdk.propose_calls)
    stops_before = sorted(sdk.active_stops)               # its broker stop, when stops are switched on
    executor.intents.journal.close()                      # that process is gone

    # ---- the entry and the code the service finds when it starts ------------------------------
    _write_strategy(tmp_path / 'strategies', 'watcher', code)
    written = dict(name='watcher', module=str(module), class_name='Watcher', bar_size='1 min',
                   historical_days_prior=0, auto_execute=True, params={'THRESHOLD': 5}, conids=conids)
    runtime = service(trading_mode='paper')
    Path(runtime.strategy_config_file).write_text(yaml.safe_dump({'strategies': [written]}))
    started = runtime.auto_executor
    started._sdk_factory = lambda: sdk                    # the same broker
    started.cooldown_seconds = 0
    monkeypatch.setattr(started, 'start', lambda: None)   # this thread is its worker
    trader = Catalogue(tmp_path / 'trader', numeric_ticker)
    runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: trader, connect=AsyncMock(),
                                            close=lambda: None)
    runtime.zmq_messagebus_client = SimpleNamespace(connect=AsyncMock(), disconnect=AsyncMock(), write=MagicMock())
    runtime.zmq_strategy_rpc_server = SimpleNamespace(serve=AsyncMock(), aclose=AsyncMock())
    monkeypatch.setattr(runtime_module, 'TopicPubSub', _NoTicks)
    monkeypatch.setattr(runtime_module, 'IBHistoryWorker', _NoHistory)
    said = []
    original = runtime_module.logging.error

    def spy(message, *args, **kwargs):
        said.append(str(message) % args if args else str(message))
        return original(message, *args, **kwargs)
    monkeypatch.setattr(runtime_module.logging, 'error', spy)

    async def run_the_service():
        subscribed = asyncio.Event()

        async def backfill(retry_failed=False):
            subscribed.set()                              # every startup subscription is behind us
            await asyncio.Event().wait()
        runtime.get_historical_data = backfill
        service_task = asyncio.ensure_future(runtime.run())
        reached = asyncio.ensure_future(subscribed.wait())
        await asyncio.wait({service_task, reached}, return_when=asyncio.FIRST_COMPLETED)
        assert not service_task.done(), f'the service did not start: {service_task.exception()!r}'
        loaded = runtime.get_strategy('watcher')
        at_start = SimpleNamespace(
            state=getattr(loaded, 'state', None),
            routed=sorted(conid for conid, subscribers in runtime.strategies.items() if loaded in subscribers))
        close = None
        for step in range(bars):
            await asyncio.sleep(0)                        # the service's own tasks get their turn
            _drain(started)                               # the executor's worker
            runtime._refresh_management_contexts()        # the management loop, each second
            runtime._reconcile_sync()                     # the reconcile loop, every thirty
            if operator_closes and step == 2:
                close = inline_worker(started).operator_close('watcher', held, 'the operator closes it')
            if held in trader.publishing:                 # only a published instrument ticks
                when = BAR + pd.Timedelta(minutes=step + 1, seconds=10)
                runtime.on_ticker_next(_ticker(_row(held, LISTED.get(held, QUOTED)), when, 100.0, 1000 + 7 * step))
            _drain(started)
        for task in (service_task, reached):
            task.cancel()
        await asyncio.gather(service_task, reached, return_exceptions=True)
        return at_start, close

    at_start, close = asyncio.run(run_the_service())
    return SimpleNamespace(
        orders=[(call['action'], call['symbol'], call['quantity']) for call in sdk.propose_calls[orders_before:]],
        held=sdk.broker.get(held), still_attributed=started.state.open_position('watcher', held) is not None,
        state_at_start=at_start.state, routed_at_start=at_start.routed, publishing=set(trader.publishing),
        close=close, said=said, stops_before=stops_before, stops=sorted(sdk.active_stops),
        cancels=list(sdk.cancel_calls), stops_placed=len(sdk.protective_calls))


def _sold_after_the_start(seen, symbol='BHP', quantity=7.0):
    return seen.orders == [('SELL', symbol, quantity)] and seen.held == 0.0 and not seen.still_attributed


# ---------------------------------------------------------------------------
# 1. The loader still loads an entry whose conids are not all integers, because
#    of what refusing it did to a holding with no recorded exit policy.
# ---------------------------------------------------------------------------
#
# The catalogue here holds no listing whose ticker is a number: a quoted conId,
# a float and a boolean are answered with nothing, and the strategy is not
# subscribed to them. What its adopted holding needs is that it is LOADED.

@pytest.mark.parametrize('shape', sorted(EVERY_SHAPE))
class TestTheTimeExitOfAnAdoptedHolding:
    def test_after_a_service_restart(self, running, shape):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _adopted(stack, max_hold_bars=2)
        _the_entry_is_written(stack, EVERY_SHAPE[shape])

        _the_service_restarts(stack)
        _bars(stack, trader, 5)

        assert _sold(stack), _seen(stack)

    def test_the_flatten_by_time_after_a_service_restart(self, running, shape):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        # 00:39 UTC is 20:39 on the New York clock: the session clock a holding
        # without a recorded one is given when its strategy declares none.
        _adopted(stack, close_by_time=dt.time(20, 44))
        _the_entry_is_written(stack, EVERY_SHAPE[shape])

        _the_service_restarts(stack)
        _bars(stack, trader, 8)

        assert _sold(stack), _seen(stack)

    def test_after_an_edit_in_the_running_service_and_then_a_trader_restart(self, running, shape):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _adopted(stack, max_hold_bars=3)
        _tick_of_the_service(stack)
        _the_entry_is_written(stack, EVERY_SHAPE[shape])

        _the_trader_restarts(stack, trader)              # nothing is published any more, until the service
        _bars(stack, trader, 6)                          # asks again for the feed of what it holds

        assert _sold(stack), _seen(stack)

    def test_after_a_real_start_of_the_service(self, service, tmp_path, monkeypatch, shape):
        seen = _a_real_start(service, tmp_path, monkeypatch, conids=EVERY_SHAPE[shape], numeric_ticker=False)
        assert _sold_after_the_start(seen), seen


def test_control_in_the_same_process_the_adopted_holding_was_exited_under_the_refusal_too(running):
    """Before any restart the retired deployment itself carries the interval and
    the session; it is the restart that leaves only the entry to go by."""
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    _adopted(stack, max_hold_bars=2)
    _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
    _bars(stack, trader, 5)
    assert _sold(stack), _seen(stack)


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: new - a finding that goes with the loader half of BUG-22. A deployment loaded from conids '
    'written as a BARE STRING and then retired - by the very edit that repairs the entry - makes every later '
    'tick raise TypeError in on_ticker_next (`conId in (s.conids or [])` is `2222 in "2222"`), so no bar reaches '
    'any strategy or any time exit in that process. So on 768b2d5, and so again now: refusing the entry had '
    'closed it, and the refusal was taken out for the time exit it cost an adopted holding'))
def test_a_bare_string_entry_that_is_then_repaired_does_not_stop_the_ticks(running):
    """The other direction, written down so that it is not lost: what the
    refusal protected against. Not this unit's to repair - it is the tick
    path, which the remediation brief does not name."""
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    _opened_by_the_executor(stack, max_hold_bars=3)
    _the_entry_is_written(stack, '2222')                 # the operator's slip: quotes, no brackets ...
    _the_entry_is_written(stack, [1111, 2222, 3333])     # ... and the repair

    _bars(stack, trader, 6)

    assert _sold(stack), _seen(stack)


# ---------------------------------------------------------------------------
# 2. A quoted conId that is another listing's ticker: every exit of a holding.
# ---------------------------------------------------------------------------
#
# The catalogue BUG-22 is about. The entry is [1111, 2222, 3333, '4391'] and
# '4391' is the ticker of the listing with conId 4444. Before this unit the
# strategy was subscribed to that listing; now the answer is no definition.

@pytest.mark.parametrize('holding', sorted(HOLDINGS))
class TestAQuotedConIdThatIsAnotherListingsTicker:
    @pytest.mark.parametrize('sequence', sorted(SEQUENCES))
    def test_the_time_exit(self, running, holding, sequence):
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        HOLDINGS[holding](stack, max_hold_bars=2)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)

        SEQUENCES[sequence](stack, trader)
        _bars(stack, trader, 6)

        assert _sold(stack), _seen(stack)

    @pytest.mark.parametrize('sequence', sorted(SEQUENCES))
    def test_an_operator_close(self, running, holding, sequence):
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        HOLDINGS[holding](stack, max_hold_bars=40)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)

        SEQUENCES[sequence](stack, trader)
        report = _operator_closes(stack)

        assert report['status'] in ('SUBMITTED', 'CLOSED'), report
        assert _sold(stack), _seen(stack)

    def test_the_broker_stop_is_kept_and_cancelled_only_by_the_exit(self, running, holding, monkeypatch):
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        HOLDINGS[holding](stack, max_hold_bars=3)
        for _ in range(3):
            _manage(stack)
        stop, = stack.sdk.active_stops
        assert (stack.sdk.active_stops[stop]['con_id'], stack.sdk.active_stops[stop]['quantity']) == (HELD, 7.0)

        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        _the_service_restarts(stack)
        for _ in range(3):
            _manage(stack)
        assert list(stack.sdk.active_stops) == [stop] and stack.sdk.cancel_calls == [], 'kept, and placed once'

        _bars(stack, trader, 7)
        assert _sold(stack), _seen(stack)
        assert stack.sdk.cancel_calls == [stop] and not stack.sdk.active_stops, 'cancelled by the exit, and only then'

    def test_the_time_exit_after_a_real_start_of_the_service(self, service, tmp_path, monkeypatch, holding):
        seen = _a_real_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS,
                             numeric_ticker=True, adopted=holding.startswith('adopted'))
        assert _sold_after_the_start(seen), seen

    def test_an_operator_close_after_a_real_start_of_the_service(self, service, tmp_path, monkeypatch, holding):
        seen = _a_real_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS,
                             numeric_ticker=True, adopted=holding.startswith('adopted'), max_hold_bars=40,
                             operator_closes=True)
        assert seen.close['status'] in ('SUBMITTED', 'CLOSED'), seen.close
        assert _sold_after_the_start(seen), seen

    @pytest.mark.parametrize('exit_falls_due', [False, True], ids=['no exit falls due', 'the time exit falls due'])
    def test_the_broker_stop_through_a_real_start_of_the_service(self, service, tmp_path, monkeypatch, holding,
                                                                 exit_falls_due):
        """The stop the previous process placed is the holding's one stop: the
        service that starts keeps it and places no second one, and only the
        exit cancels it."""
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
        seen = _a_real_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS,
                             numeric_ticker=True, adopted=holding.startswith('adopted'),
                             max_hold_bars=3 if exit_falls_due else 40)
        stop, = seen.stops_before
        assert seen.stops_placed == 1
        if exit_falls_due:
            assert _sold_after_the_start(seen), seen
            assert seen.cancels == [stop] and seen.stops == []
        else:
            assert seen.orders == [] and seen.held == 7.0 and seen.still_attributed
            assert seen.cancels == [] and seen.stops == [stop]

    @pytest.mark.parametrize('sequence', ['in the same process', 'after a service restart'])
    def test_a_sell_its_own_code_computes_for_a_declared_instrument(self, running, holding, sequence):
        """An entry edited in the running service: the strategy goes on computing
        for the instruments it declared, and so does the process a restart leaves
        behind in this harness, which reads the entry the way a reconcile pass
        does. (The real start of the service is ``TestTheLimit``.)"""
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        HOLDINGS[holding](stack, max_hold_bars=40)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        SEQUENCES[sequence](stack, trader)

        assert _its_code_answers(stack, trader, HELD, Action.SELL) >= 1
        assert _sold(stack), _seen(stack)


# ---------------------------------------------------------------------------
# 3. The limit.
# ---------------------------------------------------------------------------

class TestTheLimit:
    """What reaches the broker before this unit and does not after it, with the
    catalogue of part 2. Measured against the tree before the unit, the same
    file run inside each tree: of 138 scenarios (a holding on a declared
    instrument or on the numeric-ticker listing, recorded or adopted; the same
    process, a service restart, a trader restart, a real start; the time exit,
    the strategy's own SELL, an operator's close, the broker stop) 15 differ -
    3 in which the DEFECT opened a position on the listing nobody declared, 10
    in which the strategy's own code sold a holding ON that listing, and 2 in
    which, after a real start, its own code sold a holding on a declared
    instrument. Each kind is a test below marked 'not so before this unit'.
    The other 123 are identical, every time exit, operator close and stop
    among them."""

    # -- the listing the strategy is no longer subscribed to ------------------

    @pytest.mark.parametrize('sequence', sorted(SEQUENCES))
    def test_no_bar_of_the_listing_whose_ticker_it_is_reaches_the_strategys_code(self, running, sequence):
        """The fix (not so before this unit: the bar was handed over, and a BUY
        the code answered opened a position on an instrument nobody declared)."""
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        SEQUENCES[sequence](stack, trader)
        assert NUMERIC not in trader.publishing and NUMERIC not in stack.runtime.strategies
        trader.publishing.add(NUMERIC)                   # even while somebody else has it published

        assert _its_code_answers(stack, trader, NUMERIC, Action.BUY) == 0
        assert _orders(stack) == [] and NUMERIC not in stack.sdk.broker

    @pytest.mark.parametrize('holding', sorted(HOLDINGS))
    @pytest.mark.parametrize('sequence', sorted(SEQUENCES))
    def test_a_holding_on_that_listing_gets_no_sell_from_the_strategys_own_code(self, running, holding, sequence):
        """The limit (not so before this unit: the code was handed the bar and
        its SELL closed the holding). Such a holding exists only if the defect
        opened it before this fix was running. The instrument does tick - the
        exit feed of a holding is its own, and exact - but the strategy is not
        subscribed to it."""
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        HOLDINGS[holding](stack, conid=NUMERIC, quantity=5, max_hold_bars=40)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        SEQUENCES[sequence](stack, trader)
        assert NUMERIC in trader.publishing, 'the feed of what is held'

        assert _its_code_answers(stack, trader, NUMERIC, Action.SELL) == 0
        assert _orders(stack) == [] and stack.sdk.broker[NUMERIC] == 5.0

    @pytest.mark.parametrize('holding', sorted(HOLDINGS))
    @pytest.mark.parametrize('sequence', sorted(SEQUENCES))
    def test_a_holding_on_that_listing_is_exited_by_its_time_exit(self, running, holding, sequence):
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        HOLDINGS[holding](stack, conid=NUMERIC, quantity=5, max_hold_bars=2)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)

        SEQUENCES[sequence](stack, trader)
        _bars(stack, trader, 6, NUMERIC)

        assert _sold(stack, 'RIO', 5.0, NUMERIC), _seen(stack)

    @pytest.mark.parametrize('holding', sorted(HOLDINGS))
    def test_a_holding_on_that_listing_is_exited_by_an_operator_close(self, running, holding):
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        HOLDINGS[holding](stack, conid=NUMERIC, quantity=5, max_hold_bars=40)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        _the_service_restarts(stack)

        report = _operator_closes(stack, NUMERIC)

        assert report['status'] in ('SUBMITTED', 'CLOSED'), report
        assert _sold(stack, 'RIO', 5.0, NUMERIC), _seen(stack)

    @pytest.mark.parametrize('holding', sorted(HOLDINGS))
    def test_a_holding_on_that_listing_is_exited_by_its_time_exit_after_a_real_start(
            self, service, tmp_path, monkeypatch, holding):
        seen = _a_real_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, numeric_ticker=True,
                             held=NUMERIC, adopted=holding.startswith('adopted'))
        assert _sold_after_the_start(seen, 'RIO', 5.0), seen

    # -- the start of the service ---------------------------------------------

    @pytest.mark.parametrize('numeric_ticker', [False, True], ids=['nothing answers it', 'another listing answers it'])
    def test_at_the_start_of_the_service_a_quoted_conid_is_the_strategys_failure_whatever_answers_it(
            self, service, tmp_path, monkeypatch, numeric_ticker):
        """'Nothing answers it' is so before this unit as well. 'Another listing
        answers it' is not: there the strategy started RUNNING, subscribed to
        that listing. This is the start whose exits part 2 states."""
        seen = _a_real_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS,
                             numeric_ticker=numeric_ticker, max_hold_bars=40, bars=1)
        assert seen.state_at_start == StrategyState.ERROR
        assert seen.routed_at_start == [1111, 2222, 3333], 'what it declared as integers, and nothing else'
        assert NUMERIC not in seen.publishing
        inexact = [message for message in seen.said if 'the resolver answered with' in message]
        assert len(inexact) == (1 if numeric_ticker else 0)
        if numeric_ticker:
            assert f'strategy watcher declares conId {QUOTED!r}' in inexact[0]
            assert f"(conId {NUMERIC}, {QUOTED!r}, 'ASX')" in inexact[0]

    @pytest.mark.parametrize('holding', sorted(HOLDINGS))
    def test_started_in_error_its_code_is_handed_no_bar_so_a_sell_of_its_own_is_not_computed(
            self, service, tmp_path, monkeypatch, holding):
        """The limit (not so before this unit: the strategy started RUNNING and
        the SELL its code answers closed the holding). The code below answers
        SELL on every bar it is handed, and the instrument trades seven bars."""
        seen = _a_real_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, numeric_ticker=True,
                             adopted=holding.startswith('adopted'), max_hold_bars=40, code=_SELLS)
        assert seen.state_at_start == StrategyState.ERROR
        assert seen.orders == [] and seen.held == 7.0 and seen.still_attributed

    def test_control_with_the_integers_the_same_code_started_running_closes_the_holding(
            self, service, tmp_path, monkeypatch):
        """What makes the test above mean something: the code does answer SELL,
        and a strategy that is not in ERROR is handed the bar."""
        seen = _a_real_start(service, tmp_path, monkeypatch, conids=[1111, 2222, 3333], numeric_ticker=True,
                             adopted=False, max_hold_bars=40, code=_SELLS)
        assert seen.state_at_start == StrategyState.RUNNING
        assert _sold_after_the_start(seen), seen
