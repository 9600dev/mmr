"""The world of the execution model (``tests/execution_model/world.py`` and ``runtime.py``):
the production trader_service booted on the simulated gateway.

What these tests hold the world to:

* it BOOTS BY CALLING PRODUCTION: ``Trader.connect()`` starts a process and
  ``Trader.shutdown()`` ends one. The harness builds none of what ``connect()`` builds,
  and ``trader_service.main()`` does nothing to a Trader that the world does not do;
* what is replaced is exactly what ``runtime.REPLACED`` declares, and all of it is put back
  (also when an install fails half way, and when one name cannot be put back);
  the harness assigns to nothing of production's but through the Runtime and three seams;
  a tap goes on a module or a class and alters nothing, and an instance is refused;
* no ZMQ socket exists, in ANY world: one that is made is refused where it is made and
  fails the world; requests still go through production's RPC dispatch and codec;
* the limits and the trading filter are production's loaders reading the world's files;
* an order goes end to end; a dropped socket is healed by production's reconnect loop;
* a boot returns when production's connect handler is over, however slow the broker, and
  every step (boot and restart, settle, advance, arrive, call, request) ends with the
  tracker flushed;
* while a World exists nothing reaches the operator's files, the network or another process
  (a child ``multiprocessing`` would start included);
* nothing fails silently: what the code under test swallowed fails the world unless taken,
  and a TASK that died is on record at once, whoever still holds it (no garbage collector
  is waited for). The teardown is not exempt: a ``shutdown()`` that raises, and what dies
  or reaches outside the world while the loop is being finished, are on a strict close's
  report;
* time is the world's: production's waits keep their values and cost nothing, and a clock
  that enters a clocked module past the name ``time`` is found by the inventory, the
  module handed on under another name and what the world's clock does not answer included;
* the boot interleaving is a parameter, BINARY in the model; finding FN-T reproduces where
  production shares the verdict, and a control on the tracker alone, in real time, pins
  what the model cannot show;
* the same script gives the same transcript, in every process and with either event store;
* what a world costs is recorded, and a fivefold regression fails.

Nothing here reads or writes the operator's directories. The tests of the sentry reach for
paths under them inside a directory that does not exist: a sentry that failed would find
nothing there, and could create nothing there.
"""
import ast
import asyncio
import dataclasses
import datetime as dt
import gc
import glob
import hashlib
import importlib
import inspect
import json
import logging
import multiprocessing
import multiprocessing.util
import os
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import weakref
from decimal import Decimal
from pathlib import Path

import duckdb
import eventkit.event
import ib_async.wrapper
import pytest
import reactivex.scheduler.scheduler
import yaml
import zmq
import zmq.asyncio
from ib_async import IB, Contract, Order, OrderStatus, Trade
from ib_async.client import Client

from execution_model import runtime as fakes
from execution_model import vloop, world as world_module
from execution_model.gateway import ACK_HELD, ACK_LATE, CANCEL_HELD, CANCEL_LATE, POSITION_LATE, X, Y
from execution_model.runtime import (
    CLOCK_READS, CLOCKED, DEFERRED, ENVIRONMENT, LOOP, REPLACED, SENTRY, WORLD_MODULES, AbsentStrategyService,
    MemoryEvents, NullMessageBus, NullPublisher, Runtime, SocketlessRPCServer, Trespass, clock_reads,
    unreviewed_clock_reads, wait_out_midnight,
)
from execution_model.vloop import CallHung, VirtualLoop
from execution_model.world import (
    ACCOUNT, CLIENT_ID, HOST, PORT, REGULAR, BootIncomplete, TrackerStalled, World, WorldError, WorldFault,
)
from trader import container
from trader.data.duckdb_store import DuckDBConnection
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.execution_journal import ExecutionJournal
from trader.data.server_order_journal import ServerOrderJournal
from trader.data.universe import UniverseAccessor
from trader.listeners import ibreactive
from trader.listeners.ibreactive import IBAIORx
from trader.messaging.clientserver import pack, unpack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import trading_runtime
from trader.trading.book import BookSubject
from trader.trading.executioner import TradeExecutioner
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.trading_filter import ReloadingTradingFilter
from trader.trading.trading_runtime import Trader

REPOSITORY = Path(__file__).resolve().parent.parent
HARNESS = (Path(world_module.__file__), Path(fakes.__file__))

# A thread that stalls is named by the harness after 120 REAL seconds (``TrackerStalled``,
# ``ThreadStalled``, the submission-audit wait), never by a pytest timeout. The suite runs
# with --timeout=60, under which those names could not be reached at all: a stalled thread
# would be a pytest timeout raised inside whatever callback was running. No test here waits
# for anything like that long (the whole file takes half a minute); the bound below only
# makes room for the names.
pytestmark = pytest.mark.timeout(300)


def contract(instrument=X, exchange='SMART') -> Contract:
    """The instrument as a caller holds it: routed through SMART, or (``exchange`` = its
    listing) as a position row reports it."""
    return Contract(secType='STK', conId=instrument.conid, symbol=instrument.symbol, exchange=exchange,
                    primaryExchange=instrument.listing if exchange == 'SMART' else '', currency='USD')


def market(world, side, quantity, intent, instrument=X):
    """One direct market order, through the RPC handler the CLI's buy / sell use."""
    return world.request('place_order_simple', contract(instrument), side, None, quantity, None,
                         market_order=True, client_intent_id=intent)


def limit(world, side, quantity, price, intent, instrument=X):
    return world.request('place_order_simple', contract(instrument), side, None, quantity, price,
                         client_intent_id=intent)


def orders(world) -> list:
    """Every order frame the socket has carried, margin previews left out."""
    return [frame for frame in world.gateway.frames if not frame.what_if]


def status(world, intent) -> str:
    """The durable status of an intent in the server order journal."""
    return world.trader.server_order_journal().get(intent)['status']


@pytest.fixture
def world():
    with World(positions={X: 100}) as instance:
        yield instance


@pytest.fixture(autouse=True)
def _no_world_outlives_its_test():
    """One World at a time: a test that failed with its World still open would make every
    later test fail on "a World already exists". Whatever is left open is closed here, and
    said: one failure stays one failure."""
    yield
    leaked = World.abandon()
    assert leaked is None, 'the test left a World open (it has been closed)'
    assert Runtime.current is None and not SENTRY.armed


# ---------------------------------------------------------------------------
# A world boots by calling production, and builds nothing of its own
# ---------------------------------------------------------------------------

@pytest.fixture
def spied(monkeypatch):
    """A spy on the two production methods that start and end a process."""
    calls = []
    connect, shutdown = Trader.connect, Trader.shutdown

    def spy_connect(self):
        calls.append(('connect', self))
        return connect(self)

    async def spy_shutdown(self):
        calls.append(('shutdown', self))
        return await shutdown(self)

    monkeypatch.setattr(Trader, 'connect', spy_connect)
    monkeypatch.setattr(Trader, 'shutdown', spy_shutdown)
    return calls


def test_a_world_boots_by_calling_the_production_connect_and_restarts_by_the_production_shutdown(spied):
    instance = World(positions={X: 100}, events='duckdb')
    try:
        first = instance.trader
        assert spied == [('connect', first)]
        # What connect() built is what it builds in production: nothing here is a stand-in.
        assert type(first) is Trader
        assert type(first.client) is IBAIORx and type(first.client.ib) is IB and first.client.ib.isConnected()
        assert type(first.risk_gate) is RiskGate and type(first.risk_gate.limits) is RiskLimits
        assert type(first.risk_gate.trading_filter) is ReloadingTradingFilter
        assert type(first.event_store) is EventStore and first.risk_gate.event_store is first.event_store
        assert type(first.order_tracker) is OrderLifecycleTracker
        assert type(first.executioner) is TradeExecutioner and first.executioner.trader is first
        assert type(first.universe_accessor) is UniverseAccessor
        assert type(first.book) is BookSubject
        assert type(first.server_order_journal()) is ServerOrderJournal
        # ... and the API the world calls is the one connect() handed to its RPC server.
        assert type(instance.api) is TraderServiceApi and instance.api.trader is first
        assert instance.api is first.zmq_rpc_server.instance
        assert instance.processes == 1

        assert market(instance, 'SELL', 40, 'm1').is_success()
        instance.restart()
        second = instance.trader
        assert second is not first and type(second) is Trader
        assert spied == [('connect', first), ('shutdown', first), ('connect', second)]
        assert instance.processes == 2
        # The same files: the new process finds the intent the old one journaled.
        assert second.duckdb_path == first.duckdb_path and status(instance, 'm1') == 'SUBMITTED'
        # The broker kept the order, and the new process's client was told of it.
        [held] = instance.gateway.live_orders()
        assert [trade.order.orderId for trade in instance.ib.openTrades()] == [held.order_id]
        assert [session.up for session in instance.gateway.sessions] == [False, True]
    finally:
        instance.close()
    assert spied[3:] == [('shutdown', second)]


def _names_used(path: Path) -> set:
    """Every identifier a module reads or calls: names, and attributes of anything."""
    tree = ast.parse(path.read_text())
    return ({node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
            | {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)})


def test_the_harness_builds_nothing_that_connect_builds_and_calls_none_of_its_steps():
    """No boot of its own to drift from production's: the world's two modules construct
    none of the objects ``Trader.connect()`` constructs, and call none of the steps
    production runs when a connection is made."""
    built_by_connect = {
        'IBAIORx', 'TickStorage', 'UniverseAccessor', 'RiskGate', 'RiskLimits', 'ReloadingTradingFilter',
        'TradeExecutioner', 'TraderServiceApi', 'OrderLifecycleTracker', 'ServerOrderJournal', 'EventStore',
        'IBHistoryWorker', 'BookSubject', 'Portfolio',
    }
    steps_of_the_boot = {
        'connected_event', 'disconnected_event', 'setup_subscriptions', 'connect_async', 'connectAsync',
        '_watch_ib_status', '_assert_account_pinned', 'clear_portfolio_universe', '_replay_broker_executions',
        'replay_execution_history', 'set_event_store', 'subscribe_positions', 'subscribe_portfolio',
        '_floor_order_ids', 'reqPositionsAsync', 'reqAllOpenOrdersAsync', 'reconcile_with_broker', 'reconnect',
    }
    # The connect itself is spelt out in connect()'s own source, so the list above is not a guess.
    source = inspect.getsource(Trader.connect)
    for name in ('IBAIORx', 'TickStorage', 'UniverseAccessor', 'RiskGate', 'RiskLimits.load',
                 'ReloadingTradingFilter', 'TradeExecutioner', 'EventStore', 'set_event_store', 'TraderServiceApi'):
        assert name in source, f'connect() no longer mentions {name}: review what the world leaves to it'
    for path in HARNESS:
        used = _names_used(path)
        assert used & built_by_connect == set(), f'{path.name} builds what connect() builds: {used & built_by_connect}'
        assert used & steps_of_the_boot == set(), f'{path.name} runs a step of the boot: {used & steps_of_the_boot}'
    assert 'connect' in _names_used(HARNESS[0]) and 'shutdown' in _names_used(HARNESS[0])


def test_the_service_entry_point_does_nothing_to_a_trader_that_the_world_does_not_do():
    """``trader_service.main()`` is the one piece of the boot the world replaces with code
    of its own. If it ever does more to the Trader than connect / run / shutdown, the
    world's boot has silently drifted, and this is where that is noticed."""
    tree = ast.parse((REPOSITORY / 'trader' / 'trader_service.py').read_text())
    on_trader = {node.func.attr for node in ast.walk(tree)
                 if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                 and isinstance(node.func.value, ast.Name) and node.func.value.id == 'trader'}
    assert on_trader == {'connect', 'run', 'shutdown'}
    read_of_trader = {node.attr for node in ast.walk(tree)
                      if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name)
                      and node.value.id == 'trader'}
    assert read_of_trader == on_trader, 'main() reads or sets something on the Trader besides calling it'
    resolved = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute) and node.func.attr == 'resolve']
    assert [ast.unparse(node) for node in resolved] == ['container.resolve(Trader, simulation=simulation)']


def test_the_world_states_every_argument_of_the_trader_constructor(world):
    """A new constructor parameter (a new boot-time policy, say) has to be given a value
    here on purpose; a default the world never looked at is how a scenario goes untested."""
    parameters = set(inspect.signature(Trader.__init__).parameters) - {'self'}
    stated = world.constructor_arguments()
    assert set(stated) == parameters
    assert (stated['ib_server_address'], stated['ib_server_port']) == (HOST, PORT)
    assert (stated['ib_account'], stated['trading_runtime_ib_client_id']) == (ACCOUNT, CLIENT_ID)
    assert stated['paper_trading'] is True and stated['simulation'] is False
    # The market-data type a connection is set to is production's default (decision 33, D62): a
    # usable one, so it is no finding of the configuration and the world opens as it did.
    assert stated['ib_market_data_type'] == 3 == world.trader.market_data
    assert world.trader._market_data_type_setting_error is None
    # The trader's half of the gateway recovery is off: no statement is assessed, no writer
    # thread exists and no file is written outside the world.
    assert stated['gateway_lost_after_s'] == 0.0
    assert world.trader._gateway_watch is None and world.trader._gateway_marker is None
    assert not [thread.name for thread in threading.enumerate() if thread.name == 'gateway-marker']
    # The file the Container would have read, and what its rule finds there: nothing, so no
    # opening is refused for a configuration that is not understood (decision 15).
    assert stated['trader_config'] == str(world.config_dir / 'trader.yaml') == os.environ['TRADER_CONFIG']
    assert stated['config_findings'] == () and world.trader._config_findings == ()
    assert world.trader.opening_config_error() is None
    assert stated['opening_quote_max_age_s'] == 60.0 == world.trader._opening_quote_max_age_s
    for name, value in stated.items():
        if name.startswith('zmq_') and name.endswith('_address'):
            assert value == world_module.NO_ZMQ             # an address no ZMQ socket could use
    assert Path(stated['duckdb_path']).parent == world.data_dir
    assert Path(stated['history_duckdb_path']).parent == world.data_dir


def test_boot_time_policy_reaches_the_constructor_and_the_developers_environment_does_not(monkeypatch):
    """Approval and the approver tier are constructor values. ``MMR_APPROVER_KEY`` in the
    environment would win over the constructor's key: it is pinned away while a world exists."""
    monkeypatch.setenv('MMR_APPROVER_KEY', 'a key from the developer shell')
    monkeypatch.setenv('MMR_LINK_RECONNECT_PROBES', '0')
    with World(require_proposal_approval=True, approver_required_above_usd=500.0, approver_key='the key') as instance:
        trader = instance.trader
        assert trader.require_proposal_approval is True
        assert (trader.approver_required_above_usd, trader.approver_key) == (500.0, 'the key')
        assert trader._link_reconnect_after == Trader.LINK_SILENT_PROBES_BEFORE_RECONNECT == 4
        assert 'MMR_APPROVER_KEY' not in os.environ and 'MMR_LINK_RECONNECT_PROBES' not in os.environ
    assert os.environ['MMR_APPROVER_KEY'] == 'a key from the developer shell'
    assert os.environ['MMR_LINK_RECONNECT_PROBES'] == '0'


def test_a_world_refuses_what_it_does_not_model():
    with World() as instance:
        with pytest.raises(WorldError, match='already exists'):
            World()
        assert instance.ib.isConnected() and Runtime.current is instance.runtime     # and it was not disturbed
        assert asyncio.get_event_loop_policy().get_event_loop() is instance.loop
        # Nor is a Runtime of somebody's own installed beside the world's, or the sentry armed twice.
        replaced, second = instance.runtime.replaced, Runtime(instance.loop, instance.config_dir)
        with pytest.raises(RuntimeError, match='a World already exists in this process'):
            second.__enter__()
        assert second.installed is False and second.replaced == ()
        with pytest.raises(RuntimeError, match='the sentry is already armed'):
            SENTRY.arm(object())
        assert SENTRY.disarm(object()) == [] and SENTRY.armed       # only the Runtime that armed it stands it down
        assert Runtime.current is instance.runtime and instance.runtime.replaced == replaced
        with pytest.raises(WorldError, match='already running'):
            instance.boot()
        assert market(instance, 'BUY', 10, 'm1').is_success()
        instance._end_process()
        instance.gateway.stop()
        with pytest.raises(BootIncomplete, match='gateway is down'):
            instance.boot()
        with pytest.raises(WorldError, match='no process'):
            market(instance, 'BUY', 10, 'm2')
        instance.gateway.start()
        squatter = IB()                                     # somebody else under the trader's client id
        instance.loop.run(squatter.connectAsync(HOST, PORT, clientId=CLIENT_ID))
        with pytest.raises(BootIncomplete, match='still has a session'):
            instance.boot()
        squatter.disconnect()
        instance.settle()
        instance.boot()
        assert market(instance, 'BUY', 10, 'm3').is_success()
    with pytest.raises(ValueError, match='events'):
        World(events='postgres')
    assert Runtime.current is None and not SENTRY.armed


# ---------------------------------------------------------------------------
# What is replaced is what is declared, and all of it is put back
# ---------------------------------------------------------------------------

def _replaceable() -> dict:
    """Every name a Runtime may replace, as it stands now."""
    return {
        'config directory': container.MMR_CONFIG_DIR,
        'zmq': tuple(getattr(trading_runtime, name) for name in (
            'RPCServer', 'MultithreadedTopicPubSub', 'MessageBusServer', 'RPCClient')),
        'event store': trading_runtime.EventStore,
        'clocks': tuple(module.time for module in CLOCKED),
        'request registry': ib_async.wrapper.RequestRegistry,
        'scheduler now': reactivex.scheduler.scheduler.default_now,
        'pacing': Client.MaxRequests,
        'new_ib': ibreactive.new_ib,
        'journal': vars(ExecutionJournal)['__init__'],
        'tracker flush': vars(OrderLifecycleTracker)['flush'],
        'eventkit logger': eventkit.event.logger,
        'duckdb.connect': duckdb.connect,
        'zmq sockets': (vars(zmq.Context)['socket'], vars(zmq.Socket)['__init__']),
        'spawn': multiprocessing.util.spawnv_passfds,
        'logging': logging.root.manager.disable,
        'environment': {name: os.environ.get(name) for name in ENVIRONMENT},
        'databases': dict(DuckDBConnection._instances),
        'request locks': dict(ibreactive._REQUEST_LOCKS),
        'current': Runtime.current,
        'armed': SENTRY.armed,
    }


def test_everything_a_world_replaces_is_put_back():
    before = _replaceable()
    assert before['clocks'] == (time,) * len(CLOCKED) and before['pacing'] == 45
    with World(positions={X: 100}) as instance:
        during = _replaceable()
        changed = {name for name in before if during[name] != before[name]}
        assert changed == {
            'config directory', 'zmq', 'event store', 'clocks', 'request registry', 'scheduler now', 'pacing',
            'new_ib', 'journal', 'tracker flush', 'eventkit logger', 'duckdb.connect', 'zmq sockets', 'spawn',
            'logging', 'environment', 'databases', 'request locks', 'current', 'armed'}
        # What is set on the world's own loop is declared too, and nothing else is set on it.
        assert instance.loop.get_task_factory() == instance.runtime._make_task
        assert instance.loop.get_exception_handler() == instance.runtime._loop_caught
        loop, runtime = instance.loop, instance.runtime
        assert runtime.installed is True and asyncio.get_event_loop_policy().get_event_loop() is loop
        assert during['config directory'] == instance.config_dir
        assert during['environment'] == {'TRADER_CONFIG': str(instance.config_dir / 'trader.yaml'),
                                         'MMR_APPROVER_KEY': None, 'MMR_LINK_RECONNECT_PROBES': None,
                                         'MMR_ROOT': None, 'MMR_ALLOW_HOST_DB': None}
        assert during['pacing'] == 0 and during['logging'] == logging.CRITICAL
        assert market(instance, 'SELL', 40, 'm1').is_success()
        instance.gateway.drop()
        instance.advance(3.0)
        instance.restart()
    assert _replaceable() == before and runtime.installed is False
    assert loop.get_task_factory() is None and loop.get_exception_handler() is None    # as the loop was made
    # The thread is left as asyncio.run() leaves it, with NO current loop: a closed one left
    # in place would be handed to the next test that asks asyncio for a loop.
    assert loop.is_closed()
    with pytest.raises(RuntimeError, match='no current event loop'):
        asyncio.get_event_loop_policy().get_event_loop()


def test_everything_is_put_back_when_the_boot_itself_fails(monkeypatch):
    before = _replaceable()

    def refuse(self):
        raise RuntimeError('connect() failed half way')
    leftovers = set(threading.enumerate())
    with monkeypatch.context() as patch:
        patch.setattr(Trader, 'connect', refuse)
        with pytest.raises(RuntimeError, match='failed half way'):
            World(positions={X: 100})
    assert World.current is None
    assert _replaceable() == before
    assert set(threading.enumerate()) <= leftovers
    with World(positions={X: 100}) as instance:                 # and the next world is none the worse
        assert market(instance, 'SELL', 40, 'm1').is_success()


def test_a_runtime_that_cannot_be_installed_puts_back_what_it_had_replaced(monkeypatch):
    """The record of dead tasks leans on one flag of this interpreter's asyncio
    (``Future._log_traceback``), and the Runtime asks for it at EVERY install, on the
    world's own loop: an interpreter without it stops a World there, by name, instead of
    letting every dead task pass for a healthy one. The question comes late in the install.
    By then the config directory, the clocks, the ZMQ names and the rest are replaced, and
    an install that fails half way puts all of it back before it raises."""
    before = _replaceable()
    asked = []

    def no_such_flag(loop):
        asked.append((type(loop), Runtime.current is not None, container.MMR_CONFIG_DIR != before['config directory'],
                      trading_runtime.time is not time, SENTRY.armed))
        raise RuntimeError('this interpreter\'s asyncio has no Future._log_traceback')

    with monkeypatch.context() as patch:
        patch.setattr(fakes, '_check_unretrieved_flag', no_such_flag)
        with pytest.raises(RuntimeError, match='no Future._log_traceback'):
            World(positions={X: 100})
    assert asked == [(VirtualLoop, True, True, True, False)]       # once, of the world's loop, in mid-install
    assert World.current is None and _replaceable() == before
    with World(positions={X: 100}) as instance:                 # and the next world is none the worse
        assert market(instance, 'SELL', 40, 'm1').is_success()


def test_a_name_that_cannot_be_put_back_does_not_stop_the_rest_from_being_put_back():
    """Everything a Runtime replaced is put back when it leaves, the last thing first. One
    that cannot be (here the very first one tried) is reported by a strict close, and the
    rest is put back all the same: a failure half way through the undoing must not leave
    a process with production's clocks and ZMQ names still replaced."""
    class Latch:
        """A name that can be given a value, and never be without one again."""
        value = 'as it was'

        def __delattr__(self, name):
            raise RuntimeError('this name cannot be taken away again')

    before, latch = _replaceable(), Latch()
    instance = World(positions={X: 100})
    assert market(instance, 'SELL', 40, 'm1').is_success()
    runtime = instance.runtime
    runtime.patch(latch, 'value', 'replaced')               # the last thing replaced: the first to be put back
    assert latch.value == 'replaced' and runtime.replaced[-1] == (f'{__name__}.{Latch.__qualname__} instance', 'value')
    with pytest.raises(WorldFault, match='^this world did not end clean: something could not be put back: '
                                         'RuntimeError: this name cannot be taken away again$'):
        instance.close()
    assert latch.value == 'replaced'                        # that one could not be ...
    assert _replaceable() == before and runtime.installed is False     # ... and everything else was
    assert World.current is None and not instance.directory.exists()


def test_a_process_that_does_not_come_up_is_not_left_half_alive(world, monkeypatch):
    connect = Trader.connect

    def half_way(self):
        connect(self)                                       # everything is built and connected ...
        raise RuntimeError('... and then the boot fails')
    with monkeypatch.context() as patch:
        patch.setattr(Trader, 'connect', half_way)
        with pytest.raises(RuntimeError, match='then the boot fails'):
            world.restart()
    assert world.trader is None and world.api is None
    assert asyncio.all_tasks(world.loop) == set() and not world.gateway.session_up
    # It was shut down in the middle of its start-up sync: the connect handler's setup failed
    # on the closed socket. Until BUG-69 was fixed (owner decision 17a) that ended in a task
    # nobody awaits, and this test answered for the exception left unretrieved. Production
    # now catches a setup that fails on a first connect, says so once, and forces its
    # reconnect path: no exception is left behind, and the reconnect it asked for is a
    # callback of a process the world has ended (nothing of it is left on the loop, above).
    assert world.take_swallowed() == []
    world.boot()                                            # the world goes on with a process that does
    assert market(world, 'SELL', 10, 'm1').is_success()


def test_a_process_whose_connect_built_nothing_is_shut_down_and_the_world_goes_on(world, monkeypatch):
    """One whose ``connect()`` fails before it has built anything. Until BUG-432 production's
    ``shutdown()`` of a Trader that never connected failed in its turn (an AttributeError at
    its second statement), and that process was the last one such a world started. Each
    closing step now runs in its own guard and what was never built is skipped: the process
    is shut down, the failure that is raised is the boot's own, and the world goes on."""
    def at_once(self):
        raise RuntimeError('connect() failed before it had built anything')
    with monkeypatch.context() as patch:
        patch.setattr(Trader, 'connect', at_once)
        with pytest.raises(RuntimeError, match='^connect.. failed before it had built anything$'):
            world.restart()
    assert world.trader is None and asyncio.all_tasks(world.loop) == set() and not world.gateway.session_up
    assert world.processes == 2 and world.take_swallowed() == []
    world.boot()
    assert world.processes == 3 and market(world, 'SELL', 10, 'm1').is_success()


def test_a_process_that_neither_comes_up_nor_shuts_down_is_the_last_one_a_world_starts(world, monkeypatch):
    """The processes above did not come up but could be shut down, and the world went on.
    One whose ``shutdown()`` fails as well cannot. The failure that is raised is still the
    boot's own; the other one is not lost, and it is why no further process is started in
    that world (what a shutdown that failed may have left behind is not something a world
    can tell, so it does not guess that it was nothing).

    (Production's own ``shutdown()`` of a Trader that never connected no longer fails:
    BUG-432, the test above. So the failure is made here, in the shutdown of the process
    that did not come up and of no other: a Trader that has not connected has no ``client``.)"""
    shutdown = Trader.shutdown

    def at_once(self):
        raise RuntimeError('connect() failed before it had built anything')

    async def fails_where_nothing_was_built(self):
        if not hasattr(self, 'client'):
            raise RuntimeError('a closing step failed, and the stop ended there')
        return await shutdown(self)
    with monkeypatch.context() as patch:
        patch.setattr(Trader, 'connect', at_once)
        patch.setattr(Trader, 'shutdown', fails_where_nothing_was_built)
        with pytest.raises(RuntimeError, match='^connect.. failed before it had built anything$'):
            world.restart()
    assert world.trader is None and asyncio.all_tasks(world.loop) == set() and not world.gateway.session_up
    with pytest.raises(BootIncomplete, match=r'a process of this world could not be shut down \(RuntimeError: a '
                                             r'closing step failed, and the stop ended there\)\. '
                                             r'.*None is started in this world$'):
        world.boot()
    assert world.trader is None and world.processes == 2 and world.take_swallowed() == []
    world.check()


# The start-up request a broker leaves unanswered -> the virtual seconds until the connect
# handler is over, and whether production then runs the setup AGAIN. Production's own
# timeouts, each at its own value: connect() takes ten seconds over a start-up sync that is
# not answered (what IBAIORx gives ib_async's own), and the handler then gives the positions
# and the open orders thirty seconds each and each request of the execution replay five.
UNANSWERED_STARTS = [
    ('account', 10.0, False),
    ('positions', 40.0, True),
    ('open_orders', 40.0, True),
    ('executions', 15.0, False),
    ('completed_orders', 15.0, False),
]


@pytest.mark.parametrize('withheld, took, retried', UNANSWERED_STARTS)
def test_a_boot_returns_when_the_connect_handler_is_over_and_not_before(world, withheld, took, retried):
    """``boot()``, and so ``restart()``, hands the world back when the connect handler
    production runs for a new connection is OVER, however long a slow broker makes that
    take. Not when ``connect()`` returned: the handler is then in the middle of its sync,
    and the next caller would act on a process that is still starting.

    With the positions or the open orders unanswered the handler's setup does not complete.
    Until BUG-69 was fixed it DIED there: ``connected_event`` raised ``TimeoutError`` out of
    a task eventkit started and nobody awaits, and nothing tried again (the model's FN-V).
    By the owner's decision 17a production now retries and never exits: the handler says
    so once, forces its reconnect path and returns. So the boot is over at the same
    instant as before; what is left on the loop is production's own reconnect loop, which
    runs the setup again on its backoff; nothing is left unretrieved; and until a setup
    completes the process refuses every opening (``_ib_setup_pending``)."""
    world.gateway.answers[withheld] = False
    before = world.loop.elapsed()
    world.restart()
    trader = world.trader
    assert trader._in_connected_event is False              # production's own flag: the handler is over
    assert world.loop.elapsed() - before == pytest.approx(took)
    left = sorted(task.get_coro().__qualname__ for task in asyncio.all_tasks(world.loop))
    assert left == (['Trader.disconnected_event'] if retried else [])
    assert trader._ib_setup_pending() is retried
    assert world.take_swallowed() == []
    world.check()


def test_a_connect_handler_that_is_not_over_in_time_is_a_boot_that_failed(world, monkeypatch):
    """The wait for the handler is bounded as every wait of the world's is (``BOOT_LIMIT``,
    300 virtual seconds). Past it the boot has failed, by name, and the process that did
    not come up is ended."""
    assert World.BOOT_LIMIT == 300.0
    monkeypatch.setattr(World, 'BOOT_LIMIT', 20.0)
    world.gateway.answers['positions'] = False              # the handler waits thirty seconds for them
    before = world.loop.elapsed()
    with pytest.raises(BootIncomplete, match=r'had not returned 20s after connect\(\) did') as failed:
        world.restart()
    assert isinstance(failed.value.__cause__, CallHung) and failed.value.__cause__.limit == 20.0
    assert world.loop.elapsed() - before == pytest.approx(10.0 + 20.0)     # connect()'s own ten seconds, and the bound
    assert world.trader is None and asyncio.all_tasks(world.loop) == set() and not world.gateway.session_up
    # The handler was waiting for the positions when the process was ended under it: its
    # request died with the socket. Production catches that now (a setup that fails on a
    # first connect: BUG-69, decision 17a), so no task died of it and nothing is on record.
    assert world.take_swallowed() == []
    world.check()                                           # the hung wait was shown to the caller: no fault
    world.gateway.answers['positions'] = True
    world.boot()
    assert market(world, 'SELL', 10, 'm1').is_success()


def test_a_world_waits_out_midnight_before_it_builds_anything(monkeypatch):
    """Rule: no world crosses midnight. Every World asks ``wait_out_midnight`` for its
    margin FIRST: before a directory is made, before a loop exists, before anything is
    replaced. The date it boots on is read after the wait, so a world that waited boots
    on the new day."""
    order = []
    wait, dates, mkdtemp = fakes.wait_out_midnight, fakes.dates, tempfile.mkdtemp

    def spy_wait(*args, **kwargs):
        order.append(('wait', args, kwargs, World.current, Runtime.current, SENTRY.armed))
        return wait(*args, **kwargs)

    def spy_dates(*args):
        order.append(('date',))
        return dates(*args)

    def spy_mkdtemp(*args, **kwargs):
        order.append(('directory', kwargs.get('prefix')))
        return mkdtemp(*args, **kwargs)

    monkeypatch.setattr(fakes, 'wait_out_midnight', spy_wait)
    monkeypatch.setattr(fakes, 'dates', spy_dates)
    monkeypatch.setattr(tempfile, 'mkdtemp', spy_mkdtemp)
    with World() as instance:
        assert order[:3] == [('wait', (World.MIDNIGHT_MARGIN,), {}, None, None, False), ('date',),
                             ('directory', 'mmr-world-')]
        assert [entry[0] for entry in order].count('wait') == 1 and World.MIDNIGHT_MARGIN == 5.0
        assert instance.booted_on == dates()

    # A wait that cannot be had is a world that is not built: nothing was made before it.
    def stuck(margin):
        raise RuntimeError('the clock does not move past midnight')

    del order[:]
    monkeypatch.setattr(fakes, 'wait_out_midnight', stuck)
    before = _replaceable()
    with pytest.raises(RuntimeError, match='does not move past midnight'):
        World()
    assert order == [] and World.current is None and _replaceable() == before


@pytest.mark.parametrize('options, undeclared', [
    (dict(events='memory'), set()),
    (dict(events='duckdb'), {('trader.trading.trading_runtime', 'EventStore')}),
    (dict(pacing=True), {('ib_async.client.Client', 'MaxRequests')}),
])
def test_a_runtime_replaces_exactly_what_it_declares(options, undeclared):
    """``REPLACED`` is the reviewed list. Nothing is replaced that is not on it, and
    everything on it is replaced (but for the two options that leave one name alone)."""
    declared = {(entry.owner, entry.name) for entry in REPLACED}
    assert len(declared) == len(REPLACED)
    with World(**options) as instance:
        replaced = instance.runtime.replaced
        assert len(replaced) == len(set(replaced))
        assert set(replaced) == declared - undeclared
    assert all(entry.by and entry.hides and entry.design for entry in REPLACED)
    assert {entry.owner for entry in REPLACED if entry.name == 'time'} == {
        'trader.trading.executioner', 'trader.trading.order_acceptance', 'trader.trading.trading_runtime',
        'trader.data.server_order_journal', 'trader.strategy.auto_executor'}
    # What is set on the world's own loop, and the two places a ZMQ socket is made, are declared like the rest.
    assert {entry.name for entry in REPLACED if entry.owner == LOOP} == {'exception_handler', 'task_factory'}
    assert LOOP == 'execution_model.vloop.VirtualLoop instance'
    assert {(entry.owner, entry.name) for entry in REPLACED if entry.owner.startswith('zmq.')} == {
        ('zmq.sugar.context.Context', 'socket'), ('zmq.sugar.socket.Socket', '__init__')}


def test_a_name_replaced_through_the_runtime_comes_back_with_the_rest(world):
    """The judge's taps, a test's spy: whatever goes in through ``patch`` / ``tap`` is undone
    by the same exit, whether it was a module name, a method, a static method or absent."""
    seen = []
    static, method = vars(RiskLimits)['load'], vars(Trader)['margin_checks']
    assert isinstance(static, staticmethod)
    runtime = world.runtime
    runtime.tap(RiskLimits, 'load', after=lambda args, kwargs, limits: seen.append(('load', limits)))
    runtime.tap(Trader, 'margin_checks', before=lambda args, kwargs: seen.append(('margin', args[2].action)))
    runtime.patch(trading_runtime, 'a_name_that_was_not_there', 1)
    runtime.setenv('MMR_A_VARIABLE_THAT_WAS_NOT_THERE', 'x')
    assert isinstance(vars(RiskLimits)['load'], staticmethod)          # still what it was, by kind:
    assert RiskLimits.load().max_open_orders == RiskLimits().load().max_open_orders == 100_000
    assert market(world, 'BUY', 10, 'm1').is_success()
    assert [what for what, _detail in seen] == ['load', 'load', 'margin'] and seen[2] == ('margin', 'BUY')
    assert seen[0][1] == seen[1][1] == world.trader.risk_gate.limits       # the real results, untouched
    assert vars(Trader)['margin_checks'] is not method
    world.close()
    assert vars(RiskLimits)['load'] is static and vars(Trader)['margin_checks'] is method
    assert not hasattr(trading_runtime, 'a_name_that_was_not_there')
    assert 'MMR_A_VARIABLE_THAT_WAS_NOT_THERE' not in os.environ


def test_a_tap_goes_on_a_module_or_a_class_and_an_instance_is_refused_where_the_tap_is_made(world):
    """A tap records and does not alter. A pass-through set on an INSTANCE is not bound, so
    the real method was called without its ``self``: tapped on the risk gate of the running
    process, ``evaluate`` raised ``TypeError`` inside production's call, production made a
    durable refusal of it (the intent journaled REJECTED, nothing on the wire) and the world
    had nothing to say. So an instance is refused where the tap is made, with the way to do
    it in the message; and so is a name that is not called at all. The class is the thing
    to tap: it sees every object, as ``args[0]``, the one a restart puts in place included."""
    runtime, gate = world.runtime, world.trader.risk_gate
    assert market(world, 'BUY', 10, 'control').is_success()
    untouched = (runtime.replaced, dict(vars(gate)), dict(vars(world.trader)))
    seen = []
    for owner, name in ((gate, 'evaluate'), (world.trader, 'margin_checks'), (world.ib.client, 'placeOrder'),
                        (world.trader.order_tracker, 'flush')):
        with pytest.raises(TypeError, match='a tap goes on a module or a class, not on an instance') as refused:
            runtime.tap(owner, name, before=lambda args, kwargs: seen.append(args))
        assert f'tap({type(owner).__qualname__}, {name!r}, ...)' in str(refused.value)
    assert "(trader.trading.order_lifecycle.OrderLifecycleTracker instance, 'flush')" in str(refused.value)
    # What is not called is not tapped either: a property, a constant.
    with pytest.raises(TypeError, match='OrderLifecycleTracker.health is property, not something that is called'):
        runtime.tap(OrderLifecycleTracker, 'health', after=lambda args, kwargs, health: seen.append(health))
    with pytest.raises(TypeError, match='CANCEL_WAIT_TIMEOUT_S is float, not something that is called'):
        runtime.tap(TradeExecutioner, 'CANCEL_WAIT_TIMEOUT_S')
    with pytest.raises(AttributeError):
        runtime.tap(RiskGate, 'no_such_method')
    # Nothing was put anywhere, and the same open is placed as it was before any of it.
    assert (runtime.replaced, dict(vars(gate)), dict(vars(world.trader))) == untouched and seen == []
    assert world.trader.order_tracker.health['healthy'] is True and TradeExecutioner.CANCEL_WAIT_TIMEOUT_S == 8.0
    assert market(world, 'BUY', 10, 'open').is_success() and status(world, 'open') == 'SUBMITTED'
    assert [(frame.action, frame.quantity_text) for frame in orders(world)] == [('BUY', '10')] * 2
    assert world.take_swallowed() == []

    # On the class: the gate of this process, and after a restart the gate of the next one.
    runtime.tap(RiskGate, 'evaluate', before=lambda args, kwargs: seen.append(args[0]))
    assert market(world, 'BUY', 10, 'open-2').is_success() and seen == [gate]
    world.restart()
    assert world.trader.risk_gate is not gate
    assert market(world, 'BUY', 10, 'open-3').is_success() and seen == [gate, world.trader.risk_gate]


def _sets_on_others(source: str) -> set:
    """(function, target) for every place a module's source assigns to an attribute of
    something that is not ``self``, calls ``setattr`` / ``delattr``, or writes ``os.environ``."""
    def root(node):
        while isinstance(node, (ast.Attribute, ast.Subscript)):
            node = node.value
        return node.id if isinstance(node, ast.Name) else ''

    found = set()

    def visit(node, scope: tuple) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            scope = scope + (node.name,)
        targets = (node.targets if isinstance(node, (ast.Assign, ast.Delete)) else
                   [node.target] if isinstance(node, (ast.AugAssign, ast.AnnAssign)) else [])
        for target in targets:
            for part in ast.walk(target):
                if (isinstance(part, ast.Attribute) and isinstance(part.ctx, (ast.Store, ast.Del))
                        and root(part) != 'self') or (
                        isinstance(part, ast.Subscript) and isinstance(part.ctx, (ast.Store, ast.Del))
                        and ast.unparse(part.value) == 'os.environ'):
                    found.add(('.'.join(scope), ast.unparse(part)))
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in ('setattr', 'delattr'):
            found.add(('.'.join(scope), ast.unparse(node)))
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(ast.parse(source), ())
    return found


def test_the_harness_sets_nothing_on_production_but_through_the_runtime_and_five_seams():
    """``REPLACED`` is held to what goes through ``Runtime.patch`` / ``tap`` / ``setenv``. A
    plain assignment would walk round that. So the two modules of the world are held to
    this too: they assign to nothing that is not their own, but for the Runtime's one
    ``setattr`` (and the ``delattr`` / ``setattr`` that undo it), its one write of the
    environment, and the five seams the World sets on the Trader it has just built."""
    assert _sets_on_others(HARNESS[0].read_text()) == {
        ('World.__init__', 'World.current'), ('World.close', 'World.current'),
        ('World.boot', 'trader._order_instant'), ('World.boot', 'trader._quote_clock'),
        ('World.boot', 'trader._startup_reconciled'),
        ('World.boot', 'trader.executioner._audit_timeout'),
        ('World.boot', 'trader.executioner._cancel_log_clock')}
    assert _sets_on_others(HARNESS[1].read_text()) == {
        ('Runtime.__enter__', 'Runtime.current'), ('Runtime._remove', 'Runtime.current'),
        ('Runtime.patch', 'setattr(owner, name, value)'),
        ('Runtime.patch.restore', 'setattr(owner, name, original)'), ('Runtime.patch.restore', 'delattr(owner, name)'),
        ('Runtime.setenv', 'os.environ[name]'), ('Runtime.setenv.restore', 'os.environ[name]')}
    # The scan sees what it is there to see: a fourth thing set on the Trader, a production
    # constant overwritten, a name deleted from a production module, the environment written.
    sample = ('def boot(self, trader):\n    trader.WHATIF_TIMEOUT_S = 3\n    self.fine = 1\n'
              '    TradeExecutioner.AUDIT_TIMEOUT_S, local = 120, 2\n    del trading_runtime.RPCServer\n'
              '    os.environ["TRADER_CONFIG"] = "x"\n    setattr(trader, "risk_gate", None)\n')
    assert _sets_on_others(sample) == {
        ('boot', 'trader.WHATIF_TIMEOUT_S'), ('boot', 'TradeExecutioner.AUDIT_TIMEOUT_S'),
        ('boot', 'trading_runtime.RPCServer'), ('boot', "os.environ['TRADER_CONFIG']"),
        ('boot', "setattr(trader, 'risk_gate', None)")}


# ---------------------------------------------------------------------------
# No ZMQ socket exists
# ---------------------------------------------------------------------------

def test_no_zmq_socket_exists_in_a_world(monkeypatch):
    """Boot, an order, a drop and its reconnect, a restart and the end: not one ZMQ socket
    is created, by anybody, and none of ZMQ's worker threads is started."""
    sockets = []
    real = zmq.Context.socket                               # zmq.asyncio.Context inherits this one

    def counted(self, *args, **kwargs):
        sockets.append(args)
        return real(self, *args, **kwargs)
    monkeypatch.setattr(zmq.Context, 'socket', counted)
    assert zmq.asyncio.Context.socket is counted
    # The spy has teeth: a socket made the way the real classes make one is counted.
    context = zmq.Context()
    context.socket(zmq.DEALER).close(linger=0)
    context.term()
    assert sockets == [(zmq.DEALER,)]
    sockets.clear()

    threads_before = set(threading.enumerate())
    with World(positions={X: 100}) as instance:
        for _process in range(2):
            trader = instance.trader
            assert isinstance(trader.zmq_rpc_server, SocketlessRPCServer) and trader.zmq_rpc_server.ctx is None
            assert isinstance(trader.zmq_pubsub_server, NullPublisher) and trader.zmq_pubsub_server.running
            assert isinstance(trader.zmq_messagebus, NullMessageBus) and trader.zmq_messagebus.running
            assert isinstance(trader.zmq_strategy_client, AbsentStrategyService)
            assert market(instance, 'SELL', 10, f'm{_process}').is_success()
            instance.gateway.drop()
            instance.advance(3.0)
            assert instance.ib.isConnected()
            instance.advance(61.0)                          # two pulses, six PnL posts: the publisher is fed
            assert trader.zmq_pubsub_server.published > 0
            if _process == 0:
                instance.restart()
        assert {name: len(built) for name, built in instance.runtime.zmq.items()} == {
            'RPCServer': 2, 'MultithreadedTopicPubSub': 2, 'MessageBusServer': 2, 'RPCClient': 2}
        started = {thread.name for thread in set(threading.enumerate()) - threads_before}
        assert not {name for name in started if name.startswith('mmr-')}, started
    assert sockets == []


def test_a_zmq_socket_made_anywhere_in_a_world_is_refused_and_fails_it():
    """That no ZMQ socket exists is not shown for one scripted life only. EVERY world
    refuses one where it is made, whoever makes it and on whichever path, and does not end
    clean. (ZMQ dials and binds in native code, where the audit hook sees nothing, and the
    services of a running stack listen on ZMQ ports.) The spy above counted a life of exits
    and saw no socket; one made on the OPENING path went unseen by every test."""
    context, on_asyncio = zmq.Context(), zmq.asyncio.Context()
    existing = context.socket(zmq.PAIR)                     # made before the world: a socket somebody already has
    try:
        instance = World(positions={X: 100})
        asked = []

        def a_socket_on_the_opening_path(args, kwargs):
            asked.append(args[2].action)
            context.socket(zmq.PUSH)                        # as code inside margin_checks would make one

        instance.runtime.tap(Trader, 'margin_checks', before=a_socket_on_the_opening_path)
        assert market(instance, 'SELL', 10, 'exit').is_success() and asked == []       # an exit asks for no margin
        reply = market(instance, 'BUY', 10, 'open')
        assert asked == ['BUY'] and not reply.is_success()  # refused inside production's own call
        assert [(frame.action, frame.quantity_text) for frame in orders(instance)] == [('SELL', '10')]
        [violation] = SENTRY.violations
        assert (violation.kind, violation.event, violation.what) == ('network', 'zmq.Context.socket', 'PUSH')
        assert ' in a_socket_on_the_opening_path' in violation.where[-1]
        assert str(violation) == "network: zmq.Context.socket 'PUSH' on thread MainThread"

        # However it is made: by either kind of context, or without a context's help; and a
        # second object for a socket that exists already (a shadow), which is how a socket
        # made before the world would be put to use inside it.
        shadow = 'a shadow of an existing socket'
        ways = [(lambda: context.socket(zmq.DEALER), 'zmq.Context.socket', 'DEALER'),
                (lambda: on_asyncio.socket(zmq.ROUTER), 'zmq.Context.socket', 'ROUTER'),
                (lambda: context.socket(socket_type=zmq.PUB), 'zmq.Context.socket', 'PUB'),
                (lambda: zmq.Socket(context, zmq.SUB), 'zmq.Socket', 'SUB'),
                (lambda: zmq.asyncio.Socket(on_asyncio, zmq.PULL), 'zmq.Socket', 'PULL'),
                (lambda: zmq.Socket(ctx_or_socket=context, socket_type=zmq.REQ), 'zmq.Socket', 'REQ'),
                (lambda: zmq.Socket(existing), 'zmq.Socket', shadow),
                (lambda: zmq.Socket(shadow=existing), 'zmq.Socket', shadow),
                (lambda: zmq.Socket.shadow(existing.underlying), 'zmq.Socket', shadow),
                (lambda: zmq.asyncio.Socket(existing), 'zmq.Socket', shadow)]
        for make, event, kind in ways:
            with pytest.raises(Trespass, match=f"network: {event} '{kind}'"):
                make()
        assert [(violation.event, violation.what) for violation in SENTRY.violations][1:] == [
            (event, kind) for _make, event, kind in ways]
        with pytest.raises(WorldFault, match="network: zmq.Context.socket 'PUSH'"):
            instance.check()
        with pytest.raises(WorldFault, match='did not end clean.*network: zmq') as fault:
            instance.close()
        assert str(fault.value).count('network: zmq') == 1 + len(ways) == 11
        # Outside a world a socket is a socket again, made by the same contexts.
        assert not SENTRY.armed and not existing.closed
        context.socket(zmq.DEALER).close(linger=0)
        zmq.Socket(context, zmq.SUB).close(linger=0)
    finally:
        existing.close(linger=0)
        context.term()
        on_asyncio.term()


def test_the_strategy_service_is_absent_and_says_so(world):
    """The trader's client of the strategy service has no route, and reports it the way a
    real client does: the call fails, production's handler turns that into its answer."""
    reply = world.request('get_strategies')
    assert not reply.is_success() and 'no route' in reply.error
    assert world.trader.zmq_strategy_client.calls == ['get_strategies']
    with pytest.raises(ConnectionError, match='RPC close_strategy_holding: no route'):
        world.trader.zmq_strategy_client.rpc(timeout=60).close_strategy_holding('s', X.conid)


# ---------------------------------------------------------------------------
# Requests go through production's dispatch and codec
# ---------------------------------------------------------------------------

def test_a_request_is_dispatched_by_the_production_rpc_server_and_crosses_the_codec(world):
    returned, tasks = [], []
    world.runtime.tap(TraderServiceApi, 'place_order_simple',
                      before=lambda args, kwargs: tasks.append((asyncio.current_task(), world.loop.is_running())),
                      after=lambda args, kwargs, reply: returned.append((args[1], reply)))
    held = contract(exchange=X.listing)
    reply = world.request('place_order_simple', held, 'SELL', None, 40, None, market_order=True,
                          client_intent_id='m1')
    [(received, sent)] = returned
    # The handler ran in a task of its own on the running loop, as under the real server ...
    [(task, running)] = tasks
    assert task is not None and running
    # ... on arguments that had crossed the codec (a copy of the caller's contract) ...
    assert received is not held and received == held
    # ... and what the caller holds is the reply as it came back through it.
    assert reply is not sent and type(reply) is type(sent)
    assert (reply.is_success(), reply.client_intent_id) == (True, 'm1') == (sent.is_success(), sent.client_intent_id)


def test_only_a_registered_rpc_method_can_be_requested_and_a_failure_arrives_as_the_clients_exception(world):
    """Method resolution and the error reply are the real server's: the harness cannot walk
    round the API by accident, and an exception in a handler reaches the caller as the
    exception production's client raises for it."""
    for name in ('trader', 'status', 'no_such_method'):
        with pytest.raises(AttributeError, match='not a registered @rpcmethod endpoint'):
            world.request(name)
    for name in ('trader.cancel_all', '_placement_deadline_s', ''):
        with pytest.raises(AttributeError, match='is not permitted'):
            world.request(name)
    with pytest.raises(TypeError, match='missing 5 required positional arguments'):
        world.request('place_order_simple')
    assert orders(world) == []
    # A synchronous handler runs on the loop too, as it does under the real server.
    running = []
    world.runtime.tap(TraderServiceApi, 'get_positions',
                      before=lambda args, kwargs: running.append(asyncio.get_running_loop()))
    [row] = world.request('get_positions')
    assert running == [world.loop]
    assert (type(row).__name__, row.account, row.contract.conId, row.position) == ('Position', ACCOUNT, X.conid, 100)
    assert row is not world.trader.get_positions()[0]       # a copy: it came back through the codec
    assert world.request('get_universes') == {'portfolio': 0}


def test_a_request_is_refused_when_the_server_is_not_serving(world):
    server = world.trader.zmq_rpc_server
    assert server.serving
    server.close()
    with pytest.raises(ConnectionRefusedError, match='not serving'):
        market(world, 'SELL', 10, 'm1')
    world.loop.run(server.serve())
    assert market(world, 'SELL', 10, 'm2').is_success()


def test_a_server_that_is_closed_cancels_the_requests_it_is_serving_as_productions_does(world):
    """Production's RPC server cancels the requests in flight when it is closed (that is
    what a shutdown in the middle of a request does to it), and the server with its socket
    taken out keeps that: each request's task is cancelled, in the order the requests
    were made, and its caller with it. A world makes one request at a time, so nothing
    else here shows it; two callers at one instant will."""
    ended = []

    async def never(self):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            ended.append(asyncio.current_task())            # the request's own task: a handler runs in it
            raise
    world.runtime.patch(Trader, 'ping_ib', never)
    server = world.trader.zmq_rpc_server
    callers = [world.loop.create_task(server.dispatch(pack(
        {'method': 'ping_ib', 'args': (), 'kwargs': {}, 'req_id': f'r{number}'}))) for number in range(3)]
    world.settle()
    serving = vloop._in_creation_order(server._requests)
    assert len(serving) == 3 and not any(task.done() for task in (*serving, *callers)) and ended == []
    server.close()
    assert not server.serving
    world.settle()
    assert ended == serving and all(task.cancelled() for task in (*serving, *callers))
    assert server._requests == set() and world.take_swallowed() == []
    world.loop.run(server.serve())                          # and it serves again, as before
    assert world.request('get_universes') == {'portfolio': 0}


def test_a_request_the_server_never_answers_is_not_mistaken_for_an_answer(world, monkeypatch):
    """Production's dispatch swallows a reply it cannot send (it logs, and its client times
    out with the outcome UNKNOWN). Here that is ``NoReply``: the order may well be at the
    broker, and nothing came back to say so."""
    async def lost(self, frames):
        raise OSError('the reply could not be sent')
    monkeypatch.setattr(type(world.trader.zmq_rpc_server.socket), 'send_multipart', lost)
    with pytest.raises(fakes.NoReply, match='sent no reply'):
        market(world, 'SELL', 10, 'm1')
    assert [frame.quantity_text for frame in orders(world)] == ['10'] and status(world, 'm1') == 'SUBMITTED'


def test_a_reply_to_some_other_request_is_not_taken_for_the_answer(world, monkeypatch):
    """Production's client drops a reply whose request id is not the one it is waiting for
    (a stale reply), and goes on waiting. A world hands back only a reply to THIS request:
    anything else is named, and no result is made of it."""
    replies = {'another request': lambda reply: dict(reply, req_id='w0'),
               'no request at all': lambda reply: {key: value for key, value in reply.items() if key != 'req_id'},
               'not a reply': lambda reply: [reply['req_id'], reply['result']]}
    sent = []

    async def crossed(self, frames):
        reply = unpack(frames[-1])
        sent.append(reply['req_id'])
        self._replies[bytes(frames[0])] = pack(answer(reply))
    with monkeypatch.context() as patch:
        patch.setattr(type(world.trader.zmq_rpc_server.socket), 'send_multipart', crossed)
        for number, answer in enumerate(replies.values(), start=1):
            with pytest.raises(WorldError, match=f'the reply to request w{number} is not a reply to it'):
                world.request('get_universes')
    assert sent == ['w1', 'w2', 'w3']                       # the server answered each; the world took none of it
    assert world.request('get_universes') == {'portfolio': 0}


# ---------------------------------------------------------------------------
# The limits and the filter are production's loaders on the world's files
# ---------------------------------------------------------------------------

def test_the_risk_limits_are_what_risk_limits_load_read_from_the_worlds_yaml(monkeypatch):
    loads = []
    load = RiskLimits.load

    def spy(*args, **kwargs):
        loads.append((args, kwargs, os.environ.get('TRADER_CONFIG')))
        return load(*args, **kwargs)
    monkeypatch.setattr(RiskLimits, 'load', staticmethod(spy))
    with World(risk_limits={'max_open_orders': 77, 'max_daily_loss': 123.0}) as instance:
        file = instance.config_dir / 'trader.yaml'
        assert loads == [((None,), {}, str(file))]              # no path handed over (None): the world's TRADER_CONFIG
        assert yaml.safe_load(file.read_text()) == {'risk_limits': {
            'max_open_orders': 77, 'max_daily_loss': 123.0, 'max_signals_per_hour': 100_000}}
        limits = instance.trader.risk_gate.limits
        assert (limits.max_open_orders, limits.max_daily_loss) == (77, 123.0)       # the scenario's
        assert limits.max_signals_per_hour == 100_000                               # the world's default
        assert limits.max_position_size_pct == RiskLimits().max_position_size_pct  # production's default
    assert 'TRADER_CONFIG' not in os.environ or os.environ['TRADER_CONFIG'] != str(file)


def test_a_limit_in_the_worlds_yaml_decides_an_order():
    """100 shares at 10.00 are 0.1 % of the account. Production's default cap (10 %) lets
    the open through; a cap of 0.05 % in the world's YAML refuses it, and only that differs."""
    with World() as nominal:
        assert market(nominal, 'BUY', 100, 'm1').is_success()
        assert [(frame.action, frame.quantity_text) for frame in orders(nominal)] == [('BUY', '100')]
    with World(risk_limits={'max_position_size_pct': 0.0005}) as tight:
        reply = market(tight, 'BUY', 100, 'm1')
        assert not reply.is_success()
        assert orders(tight) == [] and status(tight, 'm1') == 'REJECTED'
        assert market(tight, 'BUY', 40, 'm2').is_success()         # 0.04 %: under the same cap


def test_the_trading_filter_is_the_reloading_one_and_an_edited_yaml_decides_the_next_order(world):
    assert type(world.trader.risk_gate.trading_filter) is ReloadingTradingFilter
    assert market(world, 'BUY', 10, 'open-1').is_success()
    assert len(orders(world)) == 1

    world.write_filter(denylist=['SIMX'])                   # what `mmr filter deny SIMX` writes
    refused = market(world, 'BUY', 10, 'open-2')
    assert not refused.is_success() and status(world, 'open-2') == 'REJECTED'
    assert len(orders(world)) == 1                          # nothing new reached the broker
    assert market(world, 'BUY', 10, 'open-y', Y).is_success()      # the other instrument is not denied
    assert market(world, 'SELL', 10, 'exit-1').is_success()        # and a filter never refuses an exit
    assert [(frame.action, frame.symbol) for frame in orders(world)] == [
        ('BUY', 'SIMX'), ('BUY', 'SIMY'), ('SELL', 'SIMX')]

    # A second edit that leaves the file the same size, made in the same real millisecond:
    # the world's edits are a second apart by the file's own clock, so this one is seen too.
    before = (world.config_dir / 'trading_filters.yaml').stat()
    world.write_filter(denylist=['SIMY'])
    after = (world.config_dir / 'trading_filters.yaml').stat()
    assert after.st_size == before.st_size and after.st_mtime_ns >= before.st_mtime_ns + 1_000_000_000
    assert market(world, 'BUY', 10, 'open-3').is_success()
    assert not market(world, 'BUY', 10, 'open-y2', Y).is_success()
    assert world.trader.risk_gate.trading_filter.denylist == ['SIMY']

    world.restart()                                         # a new process reads the file as it now stands
    assert not market(world, 'BUY', 10, 'open-y3', Y).is_success()


def test_the_filter_and_the_account_a_world_begins_with_are_the_scenarios_own():
    """Two facts fixed when a world begins, each of which decides its very first order: the
    trading filter it starts with (``denylist``), and the NetLiquidation of the account
    (``net_liquidation``; None: the account stream has no such row, and production cannot
    size a position against an account whose value it cannot read)."""
    with World(positions={X: 100}, denylist=['SIMX']) as denied:
        assert yaml.safe_load((denied.config_dir / 'trading_filters.yaml').read_text())['denylist'] == ['SIMX']
        assert denied.trader.risk_gate.trading_filter.denylist == ['SIMX']
        assert not market(denied, 'BUY', 10, 'open-x').is_success() and status(denied, 'open-x') == 'REJECTED'
        assert market(denied, 'BUY', 10, 'open-y', Y).is_success()         # the other instrument is not denied
        assert market(denied, 'SELL', 10, 'exit-x').is_success()           # and a filter never refuses an exit
        assert [(frame.action, frame.symbol) for frame in orders(denied)] == [('BUY', 'SIMY'), ('SELL', 'SIMX')]

    # 3,000 shares at 10.00 are 30,000: 3 % of a million (production's cap is 10 %), 12 % of a
    # quarter of one, and of an account with no NetLiquidation nobody can say.
    outcomes = {}
    for stated in (1_000_000.0, 250_000.0, None):
        with World(positions={X: 100}, net_liquidation=stated) as instance:
            rows = [row.value for row in instance.ib.accountValues() if row.tag == 'NetLiquidation']
            opened = market(instance, 'BUY', 3000, 'open').is_success()
            assert market(instance, 'SELL', 10, 'exit').is_success()       # an exit needs no NetLiquidation
            outcomes[stated] = (rows, opened, status(instance, 'open'), [frame.action for frame in orders(instance)])
    assert outcomes == {1_000_000.0: (['1000000.00'], True, 'SUBMITTED', ['BUY', 'SELL']),
                        250_000.0: (['250000.00'], False, 'REJECTED', ['SELL']),
                        None: ([], False, 'REJECTED', ['SELL'])}


def test_the_restore_marker_is_a_file_beside_the_database(world):
    assert market(world, 'BUY', 10, 'm1').is_success()
    world.restore_marker()
    assert (world.data_dir / 'BROKER_RECONCILIATION_REQUIRED.json').exists()
    assert world.trader.restore_marker_status()['opening_blocked'] is True
    assert not market(world, 'BUY', 10, 'm2').is_success()
    assert market(world, 'SELL', 10, 'm3').is_success()
    world.restore_marker(present=False)
    assert market(world, 'BUY', 10, 'm4').is_success()


def test_the_session_clock_is_the_worlds(world):
    assert world.trader._order_instant() == REGULAR == world.instant
    world.instant = dt.datetime(2026, 12, 9, 3, 0, tzinfo=dt.timezone.utc)      # Tuesday 22:00 New York
    assert world.trader._order_instant() == world.instant
    world.restart()
    assert world.trader._order_instant() == world.instant       # a new process is given the same clock


# ---------------------------------------------------------------------------
# One order, end to end
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('events, store', [('memory', MemoryEvents), ('duckdb', EventStore)])
def test_one_order_end_to_end(events, store):
    with World(positions={X: 100}, events=events) as instance:
        trader, gateway = instance.trader, instance.gateway
        assert type(trader.event_store) is store
        assert [(row.contract.conId, row.position) for row in trader.get_positions()] == [(X.conid, 100)]
        day = dt.datetime.combine(dt.date.today(), dt.time.min)

        # The caller: a SELL of 40, with the contract as a position row reports it.
        reply = instance.request('place_order_simple', contract(exchange=X.listing), 'SELL', None, 40, None,
                                 market_order=True, client_intent_id='m1')
        assert reply.is_success() and not reply.not_submitted and reply.client_intent_id == 'm1'

        # The wire: exactly one order, and it is the order that was asked for.
        [frame] = orders(instance)
        assert (frame.action, frame.quantity_text, frame.order_type, frame.tif) == ('SELL', '40', 'MKT', 'DAY')
        assert (frame.account, frame.conid, frame.exchange, frame.primary_exchange) == (
            ACCOUNT, X.conid, 'SMART', X.listing)
        assert frame.order_ref == 'global|mmr:m1' and frame.transmit and not frame.parent_id

        # The broker: it holds the order, working and acknowledged.
        [held] = gateway.live_orders()
        assert (held.order_id, held.state, held.acknowledged) == (frame.order_id, 'WORKING', True)

        # The journal and the audit trail: the intent is SUBMITTED under that order id.
        row = trader.server_order_journal().get('m1')
        assert row['status'] == 'SUBMITTED' and row['orders'] == [{'orderId': frame.order_id, 'clientId': CLIENT_ID}]
        [submitted] = trader.event_store.query_since(day, EventType.ORDER_SUBMITTED)
        assert (submitted.order_id, submitted.action, submitted.quantity) == (frame.order_id, 'SELL', 40.0)
        assert submitted.metadata['exit_class'] is True and submitted.metadata['account'] == ACCOUNT

        # The market trades it; the broker's truth, what the client was told and what it was shown agree.
        assert gateway.fill(held) == 40
        instance.settle()
        assert gateway.truth(X.conid) == gateway.told(X.conid) == gateway.reported(X.conid) == 60
        assert [row.position for row in trader.get_positions()] == [60]
        [filled] = trader.event_store.query_since(day, EventType.ORDER_FILLED)
        assert (filled.order_id, filled.quantity, filled.price) == (frame.order_id, 40.0, X.price)
        assert trader.order_tracker.health['healthy'] and instance.take_swallowed() == []
        # Production's own waits, and nothing else: none. (It was a tenth of a second, the quote a
        # direct order asked for before it placed anything. Since D41 / BUG-66 a reduction waits
        # for no quote, and the broker was not asked for one.)
        assert instance.loop.elapsed() == 0.0
        assert not [name for _at, way, _session, name, _message in gateway.transcript
                    if (way, name) == ('>', 'REQ_MKT_DATA')]
        instance.check()


# ---------------------------------------------------------------------------
# A drop is healed by the real reconnect loop
# ---------------------------------------------------------------------------

def test_a_dropped_socket_is_healed_by_the_production_reconnect_loop_inside_its_backoff(monkeypatch, world):
    reconnects = []
    handler = Trader.disconnected_event

    async def spy(self):
        reconnects.append(world.loop.elapsed())
        return await handler(self)
    monkeypatch.setattr(Trader, 'disconnected_event', spy)
    world.restart()                                         # so that the spy is the handler connect() registers

    assert limit(world, 'SELL', 40, 11.0, 'resting').is_success()
    before, [held] = world.ib, world.gateway.live_orders()
    [trade] = before.openTrades()
    dropped_at = world.loop.elapsed()
    assert world.gateway.drop()
    world.settle()
    assert not world.ib.isConnected() and not world.gateway.session_up
    assert trade.orderStatus.status == 'Disconnected' and before.trades() == []     # ib_async's own doing
    assert held.live                                        # nothing changed at the broker

    world.advance(1.99)                                     # production's first attempt comes 2 s after the drop
    assert not world.ib.isConnected()
    world.advance(0.01)
    assert world.ib.isConnected() and world.ib is not before        # a fresh IB, as production builds one
    assert world.loop.elapsed() == pytest.approx(dropped_at + 2.0)
    assert reconnects == [dropped_at]                       # production's handler, once; the world did nothing
    assert [session.up for session in world.gateway.sessions][-2:] == [False, True]
    # The new connection was synced by production: it knows the order and the position again.
    assert [trade.order.orderId for trade in world.ib.openTrades()] == [held.order_id]
    assert [row.position for row in world.trader.get_positions()] == [100]
    assert world.trader._positions_synced_ib is world.ib
    assert market(world, 'SELL', 10, 'after').is_success()
    assert [frame.session for frame in orders(world)][-1] == world.gateway.session.number


def test_the_reconnect_loop_backs_off_as_production_does_while_the_gateway_is_down(world):
    """Attempts come 2, 4 and 8 seconds apart (production's exponential backoff). With the
    gateway down for ten seconds the third attempt, fourteen seconds after the drop, is the
    one that connects: not a moment earlier, and with no help from the harness."""
    before = world.ib
    start = world.loop.elapsed()
    world.gateway.stop()
    world.advance(10.0)
    world.gateway.start()
    world.advance(3.99)
    assert not world.ib.isConnected()
    refused = [session for session in world.gateway.sessions if not session.started]
    assert refused == []                                    # a refused dial never became a session
    world.advance(0.01)
    assert world.loop.elapsed() == pytest.approx(start + 14.0)
    assert world.ib.isConnected() and world.ib is not before
    assert market(world, 'SELL', 10, 'm1').is_success()


def test_a_sync_that_fails_after_a_reconnect_is_retried_by_the_production_reconnect_loop(world):
    """The reconnect loop is production's to its last line. Reconnecting is not the end of
    it: the loop then runs the connect handler ITSELF, and a sync that fails there (here the
    broker leaves the positions unanswered) is the loop's to catch. It comes round again
    after its next backoff, and again, until a sync succeeds; nothing dies in a task nobody
    awaits, and once the broker answers the process heals without anybody's help.

    (On a process's FIRST connect there is no such loop around the handler: the same
    unanswered request leaves the process up and unsynced for good. That one is a finding,
    reported upward; see ``test_a_boot_returns_when_the_connect_handler_is_over_and_not_before``.)"""
    assert limit(world, 'SELL', 40, 11.0, 'resting').is_success()
    world.gateway.answers['positions'] = False
    dropped_at = world.loop.elapsed()
    before_the_drop = len(world.gateway.transcript)
    assert world.gateway.drop()

    def asked() -> list:
        # Since the drop, by the place in the transcript and not by the instant: the exit above
        # takes no virtual time since D41 (a reduction waits for no quote), so the two requests
        # of the boot are at the instant of the drop as well.
        return [at - dropped_at for at, way, _session, name, _message in world.gateway.transcript[before_the_drop:]
                if (way, name) == ('>', 'REQ_POSITIONS')]

    world.advance(75.0)
    # Reconnected two seconds after the drop, as ever. ib_async's own sync gives the positions
    # ten seconds; then production's handler asks, thirty seconds each time, with four
    # seconds of backoff between its first failure and its second attempt.
    assert asked() == pytest.approx([2.0, 12.0, 46.0])
    assert world.ib.isConnected() and world.trader._positions_synced_ib is not world.ib
    assert world.trader._reconnecting is True               # the loop has not given up, and says so
    assert world.take_swallowed() == []                     # the failures were the loop's to catch, and it caught them
    world.gateway.answers['positions'] = True
    world.advance(8.99)
    assert asked() == pytest.approx([2.0, 12.0, 46.0])      # eight seconds of backoff after the second failure, at 76
    world.advance(0.01)
    assert asked() == pytest.approx([2.0, 12.0, 46.0, 84.0])
    assert world.trader._positions_synced_ib is world.ib and world.trader._reconnecting is False
    assert [row.position for row in world.trader.get_positions()] == [100]
    assert [session.up for session in world.gateway.sessions] == [False, True]      # one reconnect; three syncs
    assert market(world, 'SELL', 10, 'after').is_success() and world.take_swallowed() == []


# ---------------------------------------------------------------------------
# A process that ends leaves nothing behind
# ---------------------------------------------------------------------------

def test_nothing_of_a_process_that_ended_is_left_on_the_loop_or_holding_a_file():
    """A reconnect loop in its backoff and the delayed reconciliation are both pending when
    this process is shut down. Left alone, the first would reconnect under the client id
    of the process that replaces it."""
    threads_before = set(threading.enumerate())             # other suites leave threads of their own behind
    with World(positions={X: 100}, reconcile=True) as instance:
        assert market(instance, 'SELL', 10, 'm1').is_success()
        tracker = instance.trader.order_tracker
        journals = [instance.trader.server_order_journal().journal, tracker._journal]
        workers = [tracker._worker, tracker._delivery_worker]
        assert [worker.name for worker in workers] == ['broker-events', 'broker-audit-outbox']
        assert all(worker.is_alive() for worker in workers)
        instance.gateway.drop()
        instance.settle()
        pending = sorted(task.get_coro().__qualname__ for task in asyncio.all_tasks(instance.loop))
        assert pending == ['Trader.connected_event.<locals>._delayed_reconcile', 'Trader.disconnected_event']

        instance._end_process()
        assert asyncio.all_tasks(instance.loop) == set()
        # No timer either: with the broker idle, the next thousand seconds are one jump.
        instance.loop.waits = []
        instance.loop.advance(1000.0)
        assert [wait for wait in instance.loop.waits if wait] == [1000.0]
        instance.loop.waits = None
        assert not instance.gateway.session_up
        # The files the process held open are closed, and its registries are forgotten.
        for journal in journals:
            with pytest.raises(sqlite3.ProgrammingError, match='closed'):
                journal._connection.execute('select 1')
        assert DuckDBConnection._instances == {} and ibreactive._REQUEST_LOCKS == {}
        # (Closed by the Runtime, as an operating system closes the files of a process that
        # ends: every journal opened while it is installed, each of them once.)
        assert instance.runtime.close_process_files() == 0
        another = ExecutionJournal(str(instance.data_dir / 'another.duckdb'))
        assert another._connection.execute('select 1').fetchone()[0] == 1
        assert instance.runtime.close_process_files() == 1 and instance.runtime.close_process_files() == 0
        with pytest.raises(sqlite3.ProgrammingError, match='closed'):
            another._connection.execute('select 1')
        # The tracker's two threads ended with the process, and it left no other like them.
        assert not any(worker.is_alive() for worker in workers)
        started_here = {thread.name for thread in set(threading.enumerate()) - threads_before}
        assert started_here & {'broker-events', 'broker-audit-outbox'} == set()

        instance.boot()
        assert instance.ib.isConnected() and status(instance, 'm1') == 'SUBMITTED'
        assert [session.client_id for session in instance.gateway.sessions if session.up] == [CLIENT_ID]


def test_worlds_leave_no_thread_and_no_open_file_behind():
    """Thousands of worlds run in one process. Each one closes what its processes held
    open (the journals' SQLite connections are not left to the garbage collector) and
    joins every thread it started."""
    def descriptors() -> int:
        return len(os.listdir('/dev/fd'))

    def a_life(events: str) -> None:
        with World(positions={X: 100}, events=events) as instance:
            assert market(instance, 'SELL', 10, 'm1').is_success()
            instance.gateway.drop()
            instance.advance(3.0)
            instance.restart()
            instance.advance(31.0)

    a_life('duckdb')                                        # whatever a first world opens for good is open now
    threads, open_files = set(threading.enumerate()), descriptors()
    for events in ('memory', 'duckdb', 'memory', 'duckdb', 'memory', 'duckdb'):
        a_life(events)
        assert set(threading.enumerate()) <= threads
        assert descriptors() <= open_files


_SHUTDOWN = Trader.shutdown


async def _fails_before_anything(self):
    raise RuntimeError('shutdown() failed before it had ended anything')


async def _fails_after_everything(self):
    await _SHUTDOWN(self)
    raise RuntimeError('shutdown() failed when it had ended everything')


class Halt(BaseException):
    """Not an ``Exception``: what a Ctrl-C is to a teardown."""


async def _is_interrupted(self):
    raise Halt('the shutdown was interrupted')


def _a_process_at_work(world) -> tuple:
    """A process with an order working; its tracker's two threads, its two journals, and
    every ``IB`` it has built (the one it is connected through is the last)."""
    assert market(world, 'SELL', 10, 'm1').is_success()
    tracker = world.trader.order_tracker
    workers = [tracker._worker, tracker._delivery_worker]
    assert all(worker.is_alive() for worker in workers) and world.ib.isConnected() and world.gateway.session_up
    return (workers, [world.trader.server_order_journal().journal, tracker._journal],
            list(world.runtime.clients))


def _is_ended(world, workers, journals, clients) -> None:
    """What the world ends of a process whatever its shutdown did, as an operating system
    would: its socket is closed, its tracker's threads have stopped, its journals are
    closed, its registries forgotten."""
    assert world.trader is None and world.api is None
    assert not world.gateway.session_up and not any(client.client.isConnected() for client in clients)
    assert not any(worker.is_alive() for worker in workers)
    for journal in journals:
        with pytest.raises(sqlite3.ProgrammingError, match='closed'):
            journal._connection.execute('select 1')
    assert DuckDBConnection._instances == {} and ibreactive._REQUEST_LOCKS == {}


@pytest.mark.parametrize('fails', [_fails_before_anything, _fails_after_everything])
def test_a_shutdown_that_fails_is_raised_by_a_restart_and_the_world_starts_no_other_process(fails, monkeypatch):
    """Production's ``shutdown()`` can fail, and its entry point would only log that. A
    restart raises the failure as it is. The process is ended all the same, as an operating
    system ends one: its socket is closed and the lifecycle tracker's threads are stopped
    by the world, because the shutdown that should have done both did not get that far;
    then its tasks, and its journals.

    Neither is tidiness. The threads are real: left alone they outlive the world. And an
    ``IB`` left connected disconnects itself when it is garbage-collected, whenever that
    is, and ib_async then cancels whatever synchronous call another ``IB`` in the process
    is making: the remains of this world's process cancelled the ``connect()`` of a later
    test's world (which production retried after a real second, leaving that world with an
    exception nobody there had swallowed).

    What a world cannot end are the periodic jobs such a shutdown never disposed of: they
    are timers on the loop, like the broker's own. So no other process is started in that
    world, by name; a new process beside the remains of the old one would be a scenario
    nobody asked for."""
    with World(positions={X: 100}) as instance:
        workers, journals, clients = _a_process_at_work(instance)
        with monkeypatch.context() as patch:
            patch.setattr(Trader, 'shutdown', fails)
            with pytest.raises(RuntimeError, match=r'^shutdown\(\) failed (before|when) it had ended'):
                instance.restart()
        _is_ended(instance, workers, journals, clients)
        assert asyncio.all_tasks(instance.loop) == set() and instance.processes == 1
        assert [session.up for session in instance.gateway.sessions] == [False]
        for start in (instance.boot, instance.restart):
            with pytest.raises(BootIncomplete, match=r'could not be shut down \(RuntimeError: shutdown\(\) failed '
                                                     r'.*None is started in this world'):
                start()
        assert instance.trader is None and instance.processes == 1
        with pytest.raises(WorldError, match='no process is running'):
            market(instance, 'SELL', 10, 'm2')
        # The caller was shown the failure (the restart raised it), so the world is not at
        # fault for it: it is checked, and closed, clean.
        instance.check()


@pytest.mark.parametrize('fails', [_fails_before_anything, _fails_after_everything])
def test_a_shutdown_that_fails_when_a_world_is_closed_is_on_the_closes_report(fails, monkeypatch):
    """At a close nobody is shown the failure but the close itself: a strict one reports
    'the process could not be shut down', after it has ended what it could of the process
    and put everything back. (A world in which production cannot shut down must not end
    clean; and it must not leave its replacements, or two threads, behind either.)"""
    before, threads = _replaceable(), set(threading.enumerate())
    instance = World(positions={X: 100})
    workers, journals, clients = _a_process_at_work(instance)
    directory, loop = instance.directory, instance.loop
    monkeypatch.setattr(Trader, 'shutdown', fails)
    with pytest.raises(WorldFault, match=r'^this world did not end clean: the process could not be shut down: '
                                         r'RuntimeError: shutdown\(\) failed (before|when) it had ended') as fault:
        instance.close()
    assert str(fault.value).count('could not be shut down') == 1
    _is_ended(instance, workers, journals, clients)
    assert World.current is None and Runtime.current is None and not SENTRY.armed
    assert loop.is_closed() and not directory.exists()
    assert _replaceable() == before and set(threading.enumerate()) <= threads


def test_an_interruption_does_not_stop_a_world_from_being_taken_down(monkeypatch):
    """What is not an ``Exception`` (a Ctrl-C in the middle of a run) is let through by a
    close, but only when every step of the teardown has run: the process ended, the loop
    finished, every replacement put back, the directory removed. It is raised as it is, not
    wrapped in a report, and whether the close was strict makes no difference to that."""
    before, threads = _replaceable(), set(threading.enumerate())
    for strict in (True, False):
        instance = World(positions={X: 100})
        workers, journals, clients = _a_process_at_work(instance)
        directory, loop = instance.directory, instance.loop
        with monkeypatch.context() as patch:
            patch.setattr(Trader, 'shutdown', _is_interrupted)
            with pytest.raises(Halt, match='the shutdown was interrupted'):
                instance.close(strict=strict)
        _is_ended(instance, workers, journals, clients)
        assert World.current is None and Runtime.current is None and not SENTRY.armed
        assert loop.is_closed() and not directory.exists()
        assert _replaceable() == before and set(threading.enumerate()) <= threads


def test_cancel_pending_cancels_every_task_in_creation_order_and_leaves_timers_alone():
    """What the world needed of the loop to end a process without ending the loop."""
    with vloop.virtual_loop() as loop:
        ended, fired = [], []

        async def sleeper(name):
            try:
                await asyncio.sleep(1000)
            except asyncio.CancelledError:
                ended.append(name)
                raise
        tasks = [loop.create_task(sleeper(name)) for name in 'abcdefgh']
        loop.call_later(5.0, fired.append, 'timer')
        loop.settle()
        assert loop.cancel_pending() == tasks
        assert ended == []                                  # cancelled, not yet unwound
        loop.settle()
        assert ended == list('abcdefgh') and all(task.cancelled() for task in tasks)
        assert loop.cancel_pending() == []
        loop.advance(5.0)
        assert fired == ['timer']


# ---------------------------------------------------------------------------
# While a world exists, nothing reaches outside it
# ---------------------------------------------------------------------------

OPERATOR = [Path('~/.config/mmr').expanduser(), Path('~/.local/share/mmr').expanduser(),
            Path('~/.mmr').expanduser()]
NOWHERE = 'execution-model-test-no-such-directory'      # under an operator's root: it does not exist


def _reach_for(root: Path, how: str, scratch: Path):
    """Reach for a path under ``root``, in a way that finds nothing if nobody stops it."""
    target = root / NOWHERE / 'never.yaml'
    if how == 'open':
        open(target).close()
    elif how == 'open for writing':                     # the directory does not exist: nothing can be created
        open(target, 'w').close()
    elif how == 'os.open':
        os.close(os.open(target, os.O_RDONLY))
    elif how == 'pathlib':
        target.read_text()
    elif how == 'bytes':
        open(os.fsencode(str(target))).close()
    elif how == 'listdir':
        os.listdir(root / NOWHERE)
    elif how == 'scandir':
        os.scandir(root / NOWHERE).close()
    elif how == 'mkdir':
        (root / NOWHERE / 'deeper').mkdir()             # no parents=True: it cannot succeed
    elif how == 'remove':
        os.remove(target)
    elif how == 'rename':
        os.rename(target, scratch / 'renamed')
    elif how == 'rename into':
        os.rename(scratch / 'source', target)
    elif how == 'copy into':
        shutil.copyfile(scratch / 'source', target)
    elif how == 'glob':
        glob.glob(str(root / NOWHERE / '*.yaml'))
    elif how == 'sqlite':
        sqlite3.connect(f'file:{target}?mode=ro', uri=True).close()
    elif how == 'sqlite, a URI with an authority':
        sqlite3.connect(f'file://localhost{target}?mode=ro', uri=True).close()
    elif how == 'sqlite, a URI with an empty authority and an escape':
        sqlite3.connect(f'file://{target.parent}/n%65ver.yaml?mode=ro#fragment', uri=True).close()
    elif how == 'duckdb':
        duckdb.connect(str(target), read_only=True).close()
    elif how == 'duckdb, by keyword':
        duckdb.connect(database=str(target), read_only=True).close()
    elif how == 'duckdb, a path object by keyword':
        duckdb.connect(read_only=True, database=target).close()
    elif how == 'symlink':
        open(scratch / 'link' / NOWHERE / 'never.yaml').close()
    elif how == 'relative':
        here = os.getcwd()
        open(os.path.relpath(target, here)).close()
    elif how == 'another case':
        open(str(target).upper()).close()
    else:
        raise AssertionError(how)


WAYS = ['open', 'open for writing', 'os.open', 'pathlib', 'bytes', 'listdir', 'scandir', 'mkdir', 'remove', 'rename',
        'rename into', 'copy into', 'glob', 'sqlite', 'sqlite, a URI with an authority',
        'sqlite, a URI with an empty authority and an escape', 'duckdb', 'duckdb, by keyword',
        'duckdb, a path object by keyword', 'symlink', 'relative', 'another case']


@pytest.mark.parametrize('how', WAYS)
def test_a_path_under_the_operators_directories_is_refused_and_fails_the_world(how, tmp_path):
    """``~/.config/mmr``, ``~/.local/share/mmr`` and ``~/.mmr`` (where the stores fall back
    to when they are handed a path they do not like): reached for in each way, each is
    refused before anything happens, and the world that saw it does not end clean."""
    for number, root in enumerate(OPERATOR):
        scratch = tmp_path / f'root-{number}'
        scratch.mkdir()
        (scratch / 'source').write_text('x')
        os.symlink(root, scratch / 'link')              # a symlink is no way round
    instance = World()
    try:
        for number, root in enumerate(OPERATOR):
            with pytest.raises(Trespass, match='operator-files'):
                _reach_for(root, how, tmp_path / f'root-{number}')
            assert len(SENTRY.violations) == number + 1 and SENTRY.violations[-1].kind == 'operator-files'
            assert str(root).casefold() in SENTRY.violations[-1].what.casefold() or how in ('symlink', 'relative')
        assert len(instance.faults()) == 3 and all('operator-files' in fault for fault in instance.faults())
        with pytest.raises(WorldFault, match='operator-files'):
            instance.check()
    finally:
        with pytest.raises(WorldFault, match='did not end clean.*operator-files') as fault:
            instance.close()
    assert str(fault.value).count('operator-files') == 3
    assert not SENTRY.armed and SENTRY.violations == []
    for root in OPERATOR:
        assert not (root / NOWHERE).exists()            # refused BEFORE it happened: nothing was created


def test_with_no_world_the_sentry_judges_nothing():
    """The hook stays installed for the life of the process (an audit hook cannot be
    removed), so every test that runs after a world goes through it. Disarmed, it says
    nothing about anything: the operator's own tools are none of its business."""
    assert not SENTRY.armed and Runtime.current is None
    target = str(OPERATOR[0] / NOWHERE / 'never.yaml')
    for event, arguments in (('open', (target, 'r', 0)), ('os.listdir', (target,)), ('sqlite3.connect', (target,)),
                             ('os.rename', (target, target)), ('socket.connect', (None, ('127.0.0.1', 4002))),
                             ('subprocess.Popen', ('docker', ['docker', 'ps'], None, None)), ('os.fork', ())):
        assert SENTRY._hook(event, arguments) is None
    SENTRY.judge_path('duckdb.connect', target)
    assert SENTRY.violations == []
    with World():
        with pytest.raises(Trespass):
            SENTRY.judge_path('duckdb.connect', target)
        SENTRY.violations.clear()                       # this test reached on purpose
    assert not SENTRY.armed


def test_a_trespass_that_was_swallowed_still_fails_the_world():
    """The code under test may well catch it. The record does not depend on who caught what,
    or on which thread it was."""
    target = OPERATOR[0] / NOWHERE / 'never.yaml'
    instance = World()
    caught = []

    def reach():
        try:
            open(target).close()
        except Exception as error:                      # noqa: BLE001 - as the code under test may well do
            caught.append(type(error))
    reach()
    thread = threading.Thread(target=reach, name='some-worker')
    thread.start()
    thread.join()
    assert caught == [Trespass, Trespass]
    assert [violation.thread for violation in SENTRY.violations] == ['MainThread', 'some-worker']
    assert all('reach' in violation.where[-1] for violation in SENTRY.violations)
    # ... and how it got there: the frames above the attempt, outermost first (the ten innermost).
    here, on_the_thread = (violation.where for violation in SENTRY.violations)
    assert len(here) == 10 and ' in test_a_trespass_that_was_swallowed_still_fails_the_world' in here[-2]
    assert [frame.rpartition(' in ')[2] for frame in on_the_thread] == [
        '_bootstrap', '_bootstrap_inner', 'run', 'reach']
    with pytest.raises(WorldFault) as fault:
        instance.close()
    assert str(fault.value).count('operator-files') == 2


def test_a_world_may_not_use_the_network_or_start_a_process(tmp_path, monkeypatch):
    """The loop's ``create_connection`` is the one way out that is replaced; anything else
    that dials, listens, resolves a name or starts a process is refused by the sentry. (A
    Unix socket to nowhere stands in for the network here: a refusal that failed would
    reach nothing. Its path is relative: macOS takes 104 characters, and pytest's directory
    under /private/var/folders with this test's name is longer.)"""
    monkeypatch.chdir(tmp_path)

    def with_a_socket(action, name):
        with socket.socket(socket.AF_UNIX) as endpoint:
            getattr(endpoint, action)(name)

    instance = World()
    attempts = {
        'socket.connect': lambda: with_a_socket('connect', 'no-such-socket'),
        'socket.bind': lambda: with_a_socket('bind', 'a-socket'),
        'socket.getaddrinfo': lambda: socket.getaddrinfo('localhost', 80),
        'socket.gethostbyname': lambda: socket.gethostbyname('localhost'),
        'subprocess.Popen': lambda: subprocess.run([sys.executable, '-c', 'pass'], check=True),
        'os.system': lambda: os.system('true'),
    }
    for event, attempt in attempts.items():
        kind = 'network' if event.startswith('socket') else 'process'
        with pytest.raises(Trespass, match=f'{kind}: {event}'):
            attempt()
    assert [violation.event for violation in SENTRY.violations] == list(attempts)
    assert not (tmp_path / 'a-socket').exists()
    with pytest.raises(WorldFault, match='network.*process'):
        instance.close()
    # Outside a world none of it is refused: the hook is shown the same events, and says nothing.
    assert not SENTRY.armed
    for event, arguments in (('socket.connect', (None, str(tmp_path / 'no-such-socket'))),
                             ('socket.getaddrinfo', ('localhost', 80, 0, 0, 0)),
                             ('subprocess.Popen', (sys.executable, [sys.executable, '-c', 'pass'], None, None)),
                             ('os.system', (b'true',))):
        assert SENTRY._hook(event, arguments) is None
    assert SENTRY.violations == []


def _a_child():
    """What a child process would run. None is ever started."""


def test_a_child_process_multiprocessing_would_start_is_refused_whatever_the_start_method():
    """``multiprocessing`` does not go through ``subprocess``. Its 'spawn' method (the
    default on macOS, and the one the strategy service starts its callback workers with)
    and its 'forkserver' method call the interpreter's fork-and-exec themselves, and that
    raises no audit event: a child started that way went unseen. It would have no sentry
    of its own, and importing ``trader`` there reads the operator's logging configuration.
    So the one function they start a process with is refused. (The 'fork' method raises
    ``os.fork``, which is on the hook's table and is tested there.)"""
    assert set(multiprocessing.get_all_start_methods()) >= {'spawn', 'forkserver'}
    children, real = multiprocessing.active_children(), multiprocessing.util.spawnv_passfds
    started = []
    with World() as instance:
        assert multiprocessing.util.spawnv_passfds is not real
        for method in ('spawn', 'forkserver'):
            process = multiprocessing.get_context(method).Process(target=_a_child, name=f'a-{method}-child')
            before = len(SENTRY.violations)
            with pytest.raises(Trespass, match='process: |network: '):
                process.start()
            started.append(process)
            [refusal] = SENTRY.violations[before:]
            if method == 'spawn':
                # Its own child, or the resource tracker it starts before its first one: the same function.
                assert (refusal.kind, refusal.event, refusal.what) == (
                    'process', 'multiprocessing.spawn', sys.executable)
            else:
                # A fork server is started with that function too (and so is the resource tracker
                # before it). Where a resource tracker is already running, the fork server gets
                # as far as its listening socket; one that is already running is asked over a
                # socket. Which of the three it is depends on what ran before this test in the
                # process; every one of them is a refusal, and no child exists after any.
                assert (refusal.kind, refusal.event) in {
                    ('process', 'multiprocessing.spawn'), ('network', 'socket.bind'), ('network', 'socket.connect')}
        assert set(multiprocessing.active_children()) <= set(children)     # no child that was not there before
        with pytest.raises(WorldFault, match='process: multiprocessing.spawn'):
            instance.check()
        SENTRY.violations.clear()                           # this test reached on purpose
    assert all(process.pid is None and not process.is_alive() for process in started)
    # Outside a world a process is a process again.
    assert not SENTRY.armed and multiprocessing.util.spawnv_passfds is real


def test_a_whole_life_reaches_for_nothing_outside_the_world_and_the_world_owns_its_files():
    """Boot, orders, a fill, a drop, a restart, a long wait and the end, on the real event
    store: the sentry records nothing, and every database and journal is in the world's
    own directory, which is gone afterwards."""
    opened = []
    with World(positions={X: 100}, events='duckdb') as instance:
        instance.runtime.tap(duckdb, 'connect', before=lambda args, kwargs: opened.append(args[0]))
        directory = instance.directory
        assert directory.is_dir() and not SENTRY.under_operator_root(directory)
        assert market(instance, 'SELL', 40, 'm1').is_success()
        instance.gateway.fill(instance.gateway.live_orders()[0])
        instance.settle()
        instance.gateway.drop()
        instance.advance(3.0)
        instance.restart()
        assert market(instance, 'BUY', 10, 'm2').is_success()
        instance.advance(61.0)
        assert SENTRY.armed and SENTRY.violations == []
        assert opened and {Path(path).parent for path in opened} == {instance.data_dir}
        assert sorted(path.name for path in instance.data_dir.iterdir() if 'sqlite3' not in path.name) == [
            'mmr.duckdb']
        # The journal of orders, and what the broker charged for them (written on a pulse; no order reads it).
        assert sorted(path.name for path in instance.data_dir.glob('*.sqlite3')) == [
            'mmr.duckdb.execution.sqlite3', 'mmr.duckdb.fees.sqlite3']
        assert {'trader.yaml', 'trading_filters.yaml'} <= {path.name for path in instance.config_dir.iterdir()}
    assert not directory.exists()


def test_the_sentry_knows_the_operators_directories_however_they_are_spelt():
    under = SENTRY.under_operator_root
    home = Path('~').expanduser()
    for path in (home / '.config/mmr', home / '.config/mmr/trader.yaml', home / '.local/share/mmr/data/mmr.duckdb',
                 home / '.local/share/mmr/logs', home / '.mmr/data.duckdb', str(home / '.config/mmr/x').encode(),
                 f'file:{home}/.config/mmr/x.sqlite3?mode=ro', home / '.config/../.config/mmr/x',
                 # An SQLite URI in each of its forms: an authority (empty, or localhost), a
                 # fragment, an escaped character. SQLite opens the same file for all of them.
                 f'file://localhost{home}/.config/mmr/x.sqlite3?mode=ro', f'file://{home}/.local/share/mmr/x.sqlite3',
                 f'file:{home}/.config/mmr/x.sqlite3#fragment', f'file:{home}/.config/mm%72/x.sqlite3',
                 f'file://localhost{home}/.%6dmr/data.sqlite3?mode=ro#fragment', f'file:{home}/.config/mmr#fragment',
                 f'file:{home}/.local/share/mmr?mode=ro'):
        assert under(path), path
    for path in (home / '.config', home / '.config/mmrx/trader.yaml', home / '.local/share', '/tmp/x', ':memory:', '',
                 7, home / '.config/mmr-backup/x', 'file::memory:?cache=shared', 'file://localhost/tmp/x.sqlite3',
                 'file:///tmp/x.sqlite3?mode=ro', f'file://localhost{home}/.config/mmrx/y.sqlite3', 'file:',
                 f'file://{home}/.config#/mmr/x'):
        assert not under(path), path
    assert under(container.MMR_CONFIG_DIR) and under(fakes.logging_helper._DEFAULT_LOG_DIR)


# The audit events the sentry judges, and where in each event's arguments a path (an
# address, a command) stands. Written out a second time on purpose: an event that drops off
# the sentry's own tables is a way out of the world that nothing else would notice.
PATH_EVENTS = {
    'open': (0,), 'os.listdir': (0,), 'os.scandir': (0,), 'os.walk': (0,), 'os.mkdir': (0,), 'os.rmdir': (0,),
    'os.remove': (0,), 'os.rename': (0, 1), 'os.link': (0, 1), 'os.symlink': (0, 1), 'os.truncate': (0,),
    'os.utime': (0,), 'os.chmod': (0,), 'os.chown': (0,), 'os.chflags': (0,),
    'shutil.copyfile': (0, 1), 'shutil.copymode': (0, 1), 'shutil.copystat': (0, 1), 'shutil.copytree': (0, 1),
    'shutil.move': (0, 1), 'shutil.rmtree': (0,), 'shutil.chown': (0,),
    'glob.glob': (0,), 'glob.glob/2': (0,), 'pathlib.Path.glob': (0,), 'pathlib.Path.rglob': (0,),
    'tempfile.mkstemp': (0,), 'tempfile.mkdtemp': (0,), 'sqlite3.connect': (0,),
}
NETWORK_EVENTS = {
    'socket.connect': 1, 'socket.bind': 1, 'socket.sendto': 1, 'socket.sendmsg': 1,
    'socket.getaddrinfo': 0, 'socket.gethostbyname': 0, 'socket.gethostbyaddr': 0,
}
PROCESS_EVENTS = {
    'subprocess.Popen': 1, 'os.system': 0, 'os.exec': 0, 'os.posix_spawn': 0, 'os.spawn': 1, 'os.fork': None,
    'os.forkpty': None,
}


def test_every_event_on_the_sentrys_tables_is_refused_and_none_has_gone_missing(world):
    """Each audit event, handed to the hook as the interpreter hands it over: an operator's
    path in every place a path can stand in it, an address, a command. Every entry refuses
    and is on record; the same event about the world's own files says nothing."""
    assert fakes._PATH_EVENTS == PATH_EVENTS
    assert fakes._NETWORK_EVENTS == NETWORK_EVENTS and fakes._PROCESS_EVENTS == PROCESS_EVENTS
    inside, outside = str(OPERATOR[1] / NOWHERE / 'never'), str(world.directory / 'its-own')
    expected = []
    for event, places in PATH_EVENTS.items():
        width = max(places) + 2                             # the events carry more than their paths
        assert SENTRY._hook(event, (outside,) * width) is None
        for place in places:
            arguments = [outside] * width
            arguments[place] = inside
            with pytest.raises(Trespass, match=f'operator-files: {re.escape(event)} '):
                SENTRY._hook(event, tuple(arguments))
            expected.append(('operator-files', event, inside))
    for event, place in NETWORK_EVENTS.items():
        arguments = [None, None]
        arguments[place] = ('127.0.0.1', 42001)             # where a running trader_service would listen
        with pytest.raises(Trespass, match=f'network: {re.escape(event)} '):
            SENTRY._hook(event, tuple(arguments))
        expected.append(('network', event, "('127.0.0.1', 42001)"))
    for event, place in PROCESS_EVENTS.items():
        arguments = () if place is None else tuple(['docker', 'docker'][:place + 1])
        with pytest.raises(Trespass, match=f'process: {re.escape(event)} '):
            SENTRY._hook(event, arguments)
        expected.append(('process', event, '' if place is None else "'docker'"))
    assert [(violation.kind, violation.event, violation.what) for violation in SENTRY.violations] == expected
    assert len(expected) == 37 + 7 + 7
    with pytest.raises(WorldFault, match='operator-files: shutil.rmtree'):
        world.check()
    SENTRY.violations.clear()                               # this test reached on purpose
    world.check()


def test_every_path_event_on_the_table_is_one_this_interpreter_raises_where_the_table_says(tmp_path, monkeypatch):
    """A table is only as good as its spelling: an event name the interpreter never raises,
    or a path looked for in the wrong argument, is a hole the hook-level test cannot see.
    So every path event is produced for REAL here, by the operation it is named after, on
    a scratch directory the sentry is told to take for the operator's. Nothing of the
    operator's is reached for; and since each one is refused before it happens, the
    scratch directory is afterwards as it was."""
    scratch = Path(os.path.realpath(tmp_path)) / 'taken-for-the-operators'
    inside, outside = scratch / 'inside', Path(os.path.realpath(tmp_path)) / 'outside'
    inside.mkdir(parents=True)
    (inside / 'file').write_text('x')

    def contents() -> list:
        return sorted(str(path.relative_to(scratch)) for path in scratch.rglob('*'))

    one_path = {
        'open': lambda path: open(path).close(),
        'os.listdir': os.listdir,
        'os.scandir': lambda path: os.scandir(path).close(),
        'os.walk': lambda path: list(os.walk(path)),
        'os.mkdir': os.mkdir,
        'os.rmdir': os.rmdir,
        'os.remove': os.remove,
        'os.truncate': lambda path: os.truncate(path, 0),
        'os.utime': os.utime,
        'os.chmod': lambda path: os.chmod(path, 0o600),
        'os.chown': lambda path: os.chown(path, -1, -1),
        'shutil.rmtree': shutil.rmtree,
        'shutil.chown': lambda path: shutil.chown(path, user=os.getuid()),
        'glob.glob': lambda path: glob.glob(str(path)),
        'pathlib.Path.glob': lambda path: list(path.glob('*')),
        'pathlib.Path.rglob': lambda path: list(path.rglob('*')),
        'tempfile.mkstemp': lambda path: tempfile.mkstemp(dir=path),
        'tempfile.mkdtemp': lambda path: tempfile.mkdtemp(dir=path),
        'sqlite3.connect': lambda path: sqlite3.connect(str(path)),
    }
    if hasattr(os, 'chflags'):                              # BSD and macOS; elsewhere nothing can raise the event
        one_path['os.chflags'] = lambda path: os.chflags(path, 0)
    two_paths = {
        'os.rename': os.rename, 'os.link': os.link, 'os.symlink': os.symlink, 'shutil.copyfile': shutil.copyfile,
        'shutil.copymode': shutil.copymode, 'shutil.copystat': shutil.copystat, 'shutil.copytree': shutil.copytree,
        'shutil.move': shutil.move,
    }
    # Every entry of the table but two: 'glob.glob/2' is raised by glob.glob right after
    # 'glob.glob', with the same path, so the first of the pair is the one that refuses.
    not_raised_alone = {'glob.glob/2'} | ({'os.chflags'} - set(one_path))
    assert set(one_path) | set(two_paths) | not_raised_alone == set(PATH_EVENTS)
    assert {event for event, places in PATH_EVENTS.items() if places == (0, 1)} == set(two_paths)

    before, expected, owner = contents(), [], object()
    monkeypatch.setattr(fakes, 'OPERATOR_ROOTS', (str(scratch).casefold(),))
    SENTRY.arm(owner)                                       # the sentry alone: no World, no Runtime
    try:
        for event, operation in one_path.items():
            with pytest.raises(Trespass, match=f'operator-files: {re.escape(event)} '):
                operation(inside / 'file')
            expected.append((event, True))
        for event, operation in two_paths.items():
            for arguments in ((inside / 'file', outside / 'to'), (outside / 'from', inside / 'file')):
                with pytest.raises(Trespass, match=f'operator-files: {re.escape(event)} '):
                    operation(*arguments)
                expected.append((event, True))
            operation_outside = (outside / 'from', outside / 'to')
            with pytest.raises(OSError):                    # the world's own business: not refused, and not there
                operation(*operation_outside)
    finally:
        mine = threading.current_thread().name
        violations = [violation for violation in SENTRY.disarm(owner) if violation.thread == mine]
    assert [(violation.event, violation.what.startswith(str(inside))) for violation in violations] == expected
    assert len(violations) == len(one_path) + 2 * len(two_paths)
    assert contents() == before == ['inside', 'inside/file'] and not outside.exists()


def test_a_process_that_logs_into_the_operators_directory_may_not_boot_a_world(monkeypatch):
    """An open log file raises no audit event when it is written to: that case is refused up front."""
    monkeypatch.setattr(fakes.logging_helper, 'MMR_LOG_DIR', fakes.logging_helper._DEFAULT_LOG_DIR)
    before = _replaceable()
    with pytest.raises(RuntimeError, match="operator's log directory"):
        World()
    assert _replaceable() == before


# ---------------------------------------------------------------------------
# Nothing fails silently
# ---------------------------------------------------------------------------

def test_an_exception_the_code_swallowed_fails_the_world_unless_somebody_takes_it():
    """Logging is off in a world, so what production would only have logged is kept: an
    exception eventkit caught around an event handler, and one that reached the loop's
    exception handler. The judge takes them and turns them into verdicts; a world that is
    closed with one nobody took fails."""
    def boom(*_args):
        raise ZeroDivisionError('in a handler')

    instance = World(positions={X: 100})
    instance.ib.orderStatusEvent += boom
    assert market(instance, 'SELL', 10, 'm1').is_success()         # the order is unharmed: eventkit caught it
    instance.loop.call_soon(boom)
    instance.settle()
    swallowed = instance.take_swallowed()
    assert {entry.source for entry in swallowed} == {'event-handler', 'loop'}
    assert all(entry.error == 'ZeroDivisionError: in a handler' for entry in swallowed)
    assert all('boom' in entry.trace for entry in swallowed)
    assert instance.take_swallowed() == []                  # taken once
    instance.check()                                        # the world, as a harness, is sound

    instance.ib.orderStatusEvent -= boom
    instance.loop.call_soon(boom)
    instance.settle()
    with pytest.raises(WorldFault, match='swallowed and nobody took it.*ZeroDivisionError'):
        instance.close()


@pytest.mark.parametrize('quiet', [True, False])
def test_what_the_loop_caught_goes_on_to_asyncios_own_handler_only_in_a_world_with_logging_on(quiet, monkeypatch):
    """The world's loop is given an exception handler that keeps what a callback raised.
    That is all it does in a quiet world (the default: logging is off, and there is nobody
    to tell). With logging on, the report is also passed on to asyncio's own handler, so
    that a world somebody is reading says what production's log would have said."""
    passed = []
    with World(quiet=quiet) as instance:
        monkeypatch.setattr(instance.loop, 'default_exception_handler', passed.append)
        instance.loop.call_soon(lambda: 1 / 0)
        instance.settle()
        [caught] = instance.take_swallowed()
        assert (caught.source, caught.error) == ('loop', 'ZeroDivisionError: division by zero')
        if quiet:
            assert passed == [] and logging.root.manager.disable == logging.CRITICAL
        else:
            [context] = passed
            assert isinstance(context['exception'], ZeroDivisionError) and 'Exception in callback' in context['message']
            assert logging.root.manager.disable < logging.DEBUG


async def _dies(why: str, after: float = 0.0):
    """A coroutine that fails ``after`` virtual seconds from now."""
    await asyncio.sleep(after)
    raise RuntimeError(why)


def test_a_task_that_died_is_on_record_at_once_whoever_still_holds_it():
    """asyncio says "Task exception was never retrieved" when the task object is FINALISED,
    and a task that something still holds never is. Production holds some of its tasks (the
    link probe's), so a failure there went unseen for as long as the reference lived. The
    world's loop therefore notes how every task ends: one that ended with an exception
    nobody retrieved is on record the next time the record is read, with the instant it
    died at. No garbage collector is asked here, and none is needed."""
    instance = World(positions={X: 100})
    held = instance.loop.create_task(_dies('in a task somebody holds', 1.0))    # as the Trader holds its probe
    instance.loop.create_task(_dies('in a task nobody holds', 1.0))             # fire and forget
    instance.advance(0.5)
    assert not held.done() and instance.take_swallowed() == []
    instance.advance(0.5)
    assert held.done()                                      # dead, and still referenced from here
    kept, forgotten = instance.take_swallowed()
    assert [(entry.source, entry.at, entry.message, entry.error) for entry in (kept, forgotten)] == [
        ('task', 1.0, 'Task exception was never retrieved: _dies', 'RuntimeError: in a task somebody holds'),
        ('task', 1.0, 'Task exception was never retrieved: _dies', 'RuntimeError: in a task nobody holds')]
    assert '_dies' in kept.trace and 'RuntimeError: in a task somebody holds' in kept.trace
    assert str(kept) == ('[task at 1s] Task exception was never retrieved: _dies: '
                         'RuntimeError: in a task somebody holds')
    assert instance.take_swallowed() == []                  # taken once
    instance.check()                                        # what the code swallowed is no fault of the harness

    # One that nobody takes fails the world when it is closed, however long ago it died and
    # whoever holds it still.
    held = instance.loop.create_task(_dies('and nobody took it'))
    instance.advance(45.0)
    with pytest.raises(WorldFault, match=r'an exception was swallowed and nobody took it: \[task at 1s\] Task '
                                         r'exception was never retrieved: _dies: RuntimeError: and nobody took it'):
        instance.close()
    assert held.done()


def test_a_production_task_that_dies_is_on_record_at_the_pulse_it_died_at(monkeypatch):
    """The link probe is a task production starts at every pulse and KEEPS
    (``Trader._link_probe_task``) until the next pulse replaces it: the case in which
    finalisation comes one pulse late, or never. A probe that dies is on record at the
    pulse it died at, each time; and a world that is closed before the next pulse, with
    the dead task still in the Trader's hand, does not end clean."""
    async def unreachable(self):
        raise OSError('the link probe itself failed')
    monkeypatch.setattr(Trader, 'ping_ib', unreachable)
    probe = 'Task exception was never retrieved: Trader._probe_link.<locals>.probe'
    with World(positions={X: 100}) as instance:
        instance.advance(31.0)
        first_probe = instance.trader._link_probe_task
        assert first_probe.done()                           # dead, and the Trader still holds it
        [first] = instance.take_swallowed()
        assert (first.source, first.at, first.message, first.error) == (
            'task', 30.0, probe, 'OSError: the link probe itself failed')
        instance.advance(30.0)
        assert instance.trader._link_probe_task is not first_probe
        [second] = instance.take_swallowed()
        assert (second.source, second.at, second.message) == ('task', 60.0, probe)
    closing = World(positions={X: 100})
    closing.advance(45.0)                                   # one pulse, one dead probe; nothing is asked of the world
    with pytest.raises(WorldFault, match=r'swallowed and nobody took it: \[task at 30s\] Task exception was never '
                                         r'retrieved: Trader\._probe_link'):
        closing.close()


def test_a_task_whose_exception_somebody_retrieved_is_not_on_record(world):
    """Only what NOBODY retrieved. An awaiter that catches it, ``gather``, ``shield``, a
    done-callback that asks, a task that was cancelled and one that returned leave nothing
    on record: the record is read between two runs of the loop, when whatever the task's
    end woke has had its turn.

    It leans on one thing that is not public API: ``_log_traceback``, asyncio's own flag
    for "an exception was set and nobody has retrieved it", which an ``await`` clears
    without calling any method a subclass could see. This test is the guard on that."""
    loop = world.loop

    async def catches(awaitable):
        try:
            await awaitable
        except RuntimeError as error:
            return str(error)

    awaited = loop.create_task(_dies('awaited', 0.5))
    assert type(awaited) is asyncio.Task and awaited._log_traceback is False
    assert world.call(catches(awaited)) == 'awaited'
    assert awaited.done() and awaited._log_traceback is False       # cleared by the await itself
    gathered = [loop.create_task(_dies(f'gathered {number}', 0.5)) for number in range(2)]
    assert [str(error) for error in world.call(asyncio.gather(*gathered, return_exceptions=True))] == [
        'gathered 0', 'gathered 1']
    assert world.call(catches(asyncio.shield(loop.create_task(_dies('shielded', 0.5))))) == 'shielded'
    asked = loop.create_task(_dies('asked by a callback', 0.5))
    asked.add_done_callback(lambda task: task.exception())
    cancelled = loop.create_task(_dies('never raised', 1000.0))
    returned = loop.create_task(asyncio.sleep(0.5, 'a result'))
    world.advance(1.0)
    cancelled.cancel()
    world.settle()
    assert asked.done() and cancelled.cancelled() and returned.result() == 'a result'
    assert world.take_swallowed() == []
    # Retrieved late, but before the record was read: not swallowed either.
    late = loop.create_task(_dies('retrieved a moment later'))
    loop.settle()                                           # the loop's own settle: nobody reads the record
    assert late._log_traceback is True
    assert str(late.exception()) == 'retrieved a moment later'
    assert world.take_swallowed() == []
    # And the flag itself, as the Runtime checks it on this interpreter before it relies on it.
    fakes._check_unretrieved_flag(loop)
    with pytest.raises(RuntimeError, match='no Future._log_traceback'):
        fakes._check_unretrieved_flag(type('Loop', (), {'create_future': lambda self: object()})())


def test_the_task_factory_makes_the_task_asyncio_makes_and_holds_nothing_that_is_pending(world):
    """The factory is a tap: the task is ``asyncio.Task`` itself, given the name and the
    context the caller gave, however it was asked for. And while a task is pending nothing
    of the harness holds it: one that can never be woken is still destroyed pending, and
    asyncio's report of that reaches the record as it would reach production's log."""
    import contextvars
    loop = world.loop
    assert loop.get_task_factory() == world.runtime._make_task
    variable = contextvars.ContextVar('variable', default='the default')

    async def who():
        return type(asyncio.current_task()), asyncio.current_task().get_name(), variable.get()

    async def asks_for_tasks():
        made = asyncio.create_task(who(), name='made inside the loop')
        async with asyncio.TaskGroup() as group:
            grouped = group.create_task(who())
        return await made, grouped.result()

    context = contextvars.copy_context()
    context.run(variable.set, 'the caller\'s')
    named = loop.create_task(who(), name='named', context=context)
    plain = asyncio.ensure_future(who(), loop=loop)
    inside, grouped = world.call(asks_for_tasks())
    assert named.result() == (asyncio.Task, 'named', 'the caller\'s')
    assert plain.result()[::2] == (asyncio.Task, 'the default') and plain.result()[1].startswith('Task-')
    assert inside == (asyncio.Task, 'made inside the loop', 'the default') and grouped[0] is asyncio.Task
    assert world.take_swallowed() == []

    async def waits_for_nothing():
        await loop.create_future()                          # a future nobody else holds: no wake-up can come
    lost = weakref.ref(loop.create_task(waits_for_nothing()))
    world.settle()                                          # it runs as far as its await, and nothing holds it
    gc.collect()                                            # here a collector IS asked: this is about finalisation
    assert lost() is None
    [destroyed] = world.take_swallowed()
    assert (destroyed.source, destroyed.message, destroyed.error) == (
        'loop', 'Task was destroyed but it is pending!', '')


def test_what_dies_as_the_loop_is_finished_fails_a_strict_close_too():
    """The last thing a world does with its loop is to cancel what is left on it. A task
    that answers THAT with an exception is not lost in the teardown."""
    async def stubborn():
        try:
            await asyncio.sleep(1000.0)
        except asyncio.CancelledError:
            pass                                            # the end of the process: swallowed, and it goes on
        try:
            await asyncio.sleep(1000.0)
        except asyncio.CancelledError:
            raise RuntimeError('died as the loop was finished') from None

    instance = World()
    task = instance.loop.create_task(stubborn())
    instance.settle()
    with pytest.raises(WorldFault, match=r'swallowed and nobody took it: \[task at 0s\].*stubborn: RuntimeError: '
                                         r'died as the loop was finished'):
        instance.close()
    assert task.done() and instance.loop.is_closed()


def test_what_reaches_outside_the_world_as_the_loop_is_finished_fails_a_strict_close_too(monkeypatch):
    """The same of the sentry. What is wrong with a world as a harness is read when its
    process has ended, BEFORE its loop is finished; and finishing the loop cancels what is
    left on it. A task that answers that by reaching for the operator's files is refused
    like anything else, and the refusal is on the close's report though the faults had
    been read by then: the teardown is inside the world, not after it."""
    late, early = OPERATOR[0] / NOWHERE / 'never.yaml', OPERATOR[1] / NOWHERE / 'never.yaml'
    refused = []

    async def stubborn():
        try:
            await asyncio.sleep(1000.0)
        except asyncio.CancelledError:
            pass                                            # the end of the process: swallowed, and it goes on
        try:
            await asyncio.sleep(1000.0)
        except asyncio.CancelledError:
            try:
                open(late).close()                          # reached for as the loop is finished ...
            except Exception as error:                      # noqa: BLE001 - ... and swallowed, as code may well do
                refused.append(type(error))

    instance = World()
    instance.loop.create_task(stubborn())
    instance.settle()
    with pytest.raises(Trespass):
        open(early).close()                                 # one that the faults do see, for comparison
    read, faults = [], instance.faults
    monkeypatch.setattr(instance, 'faults', lambda: read.append(faults()) or read[-1])
    with pytest.raises(WorldFault, match='this world did not end clean: operator-files: open') as fault:
        instance.close()
    assert refused == [Trespass]
    [seen_before_the_loop_was_finished] = read
    assert len(seen_before_the_loop_was_finished) == 1 and str(early) in seen_before_the_loop_was_finished[0]
    said = str(fault.value)
    assert said.count('operator-files: open') == 2 and str(early) in said and str(late) in said
    assert not SENTRY.armed and SENTRY.violations == [] and instance.loop.is_closed()
    assert [violation.what for violation in instance.runtime.violations] == [str(early), str(late)]
    assert not late.parent.exists() and not early.parent.exists()      # refused BEFORE it happened


def test_a_directory_a_world_could_not_remove_is_on_the_closes_report(monkeypatch):
    """Thousands of worlds run in one process, each on a directory of its own. One that is
    left behind is said, not left to fill a disk in silence."""
    instance = World(positions={X: 100})
    directory = instance.directory
    with monkeypatch.context() as patch:
        patch.setattr(shutil, 'rmtree', lambda path, ignore_errors=False: None)
        with pytest.raises(WorldFault, match="^this world did not end clean: the world's directory could not be "
                                             f'removed: {re.escape(str(directory))}$'):
            instance.close()
    assert directory.is_dir() and World.current is None and Runtime.current is None and not SENTRY.armed
    shutil.rmtree(directory)


def test_a_world_left_open_can_be_abandoned_so_that_one_failure_stays_one():
    """What the fixture at the top of this file does after every test."""
    instance = World(positions={X: 100})
    instance.loop.call_soon(lambda: 1 / 0)              # something a strict close would complain about
    instance.settle()
    assert World.current is instance
    assert World.abandon() is instance                  # closed, and not judged
    assert World.current is None and Runtime.current is None and not SENTRY.armed
    assert not instance.directory.exists() and instance.loop.is_closed()
    assert World.abandon() is None
    instance.close()                                    # idempotent: there is nothing more to say
    with World() as again:
        assert World.current is again
    assert World.current is None


def test_a_loop_error_is_a_fault_only_if_nobody_was_shown_it(world):
    """``CallHung`` raised to the caller is the caller's to judge (it is a verdict about
    the code under test). The same error swallowed on the way is a fault of the world."""
    with pytest.raises(CallHung) as hung:
        world.call(world.loop.create_future(), limit=45.0)
    assert hung.value.limit == 45.0 and world.loop.raised == (hung.value,)
    world.check()

    try:                                                    # somebody runs the loop round the world, and swallows it
        world.loop.run(world.loop.create_future(), 1.0)
    except CallHung:
        pass
    with pytest.raises(WorldFault, match='the loop raised CallHung and nobody was shown it'):
        world.check()
    with pytest.raises(WorldFault, match='nobody was shown it'):
        world.close()


def test_a_tracker_that_does_not_drain_is_named_not_waited_for_in_silence(world, request):
    # The name comes after 120 real seconds, and so do the loop's ``ThreadStalled`` and the
    # submission-audit wait: all of them inside the bound pytest is given for this file.
    bound = request.node.get_closest_marker('timeout')
    assert bound is not None and bound.args == (300,)
    assert World.THREAD_PATIENCE == VirtualLoop.THREAD_PATIENCE == World.AUDIT_PATIENCE == 120.0 < bound.args[0]
    tracker = world.trader.order_tracker
    asked = []

    def never(timeout):
        asked.append(timeout)
        return False
    tracker.flush = never
    try:
        with pytest.raises(TrackerStalled, match='had not drained after 120s'):
            world.settle()
        with pytest.raises(TrackerStalled, match='after 0.5s'):
            world.flush(0.5)
        assert asked == [World.THREAD_PATIENCE, 0.5]
    finally:
        del tracker.flush
    world.settle()


def test_every_step_ends_with_the_lifecycle_tracker_flushed(world):
    """STEP BOUNDARIES. ``settle``, ``advance``, ``arrive``, ``call`` and ``request`` each END
    with the tracker's threads waited for: once, on the driver's thread, AFTER the loop has
    done the step's work, and whether the step succeeded or not. So what a step queued is
    in the journal and in the event store before anybody reads them back. (Without it a
    read after a request found the tracker still at work in 17 of 60 requests, and after an
    advance in 60 of 60.)"""
    tracker, driver, patience = world.trader.order_tracker, threading.current_thread(), World.THREAD_PATIENCE
    flushes = []

    def recorded(timeout=5.0):
        # The world's own flushes: on the driver's thread, between two runs of the loop.
        # (Production's are on worker threads; they pass through unrecorded.)
        if threading.current_thread() is driver and not world.loop.is_running():
            flushes.append((timeout, world.loop.elapsed(), len(world.gateway.frames)))
        return OrderLifecycleTracker.flush(tracker, timeout)

    def step(move, raises=None) -> list:
        del flushes[:]
        if raises is None:
            move()
        else:
            with pytest.raises(raises):
                move()
        assert tracker._queue.unfinished_tasks == 0 and not tracker._pending_outbox()
        return list(flushes)

    async def fails():
        await asyncio.sleep(0.5)
        raise KeyError('the call itself failed')

    tracker.flush = recorded
    try:
        # In each line the step runs first; the clock it is compared with is read after it.
        start = world.loop.elapsed()
        assert step(world.settle) == [(patience, start, 0)]
        assert step(lambda: world.advance(1.5)) == [(patience, world.loop.elapsed(), 0)]
        assert world.loop.elapsed() - start == pytest.approx(1.5)      # flushed AFTER the time had passed
        assert step(world.arrive) == [(patience, world.loop.elapsed(), 0)]
        assert step(lambda: world.call(asyncio.sleep(0.25))) == [(patience, world.loop.elapsed(), 0)]
        assert world.loop.elapsed() - start == pytest.approx(1.5 + World.GAP + 0.25)
        # A request: once, and after the order has gone out (it is on the wire by then).
        assert step(lambda: market(world, 'SELL', 10, 'm1')) == [(patience, world.loop.elapsed(), 1)]
        [held] = world.gateway.live_orders()
        day = dt.datetime.combine(dt.date.today(), dt.time.min)
        assert [event.order_id for event in world.trader.event_store.query_since(day, EventType.ORDER_SUBMITTED)] == [
            held.order_id]
        # A step that fails is a step all the same: a call that raises, one that is hung, a
        # request the server answers with an error.
        assert step(lambda: world.call(fails()), KeyError) == [(patience, world.loop.elapsed(), 1)]
        assert step(lambda: world.call(world.loop.create_future(), limit=2.0), CallHung) == [
            (patience, world.loop.elapsed(), 1)]
        assert step(lambda: world.request('no_such_method'), AttributeError) == [(patience, world.loop.elapsed(), 1)]
        # What the broker does between two steps is journaled by the end of the next one.
        assert world.gateway.fill(held) == 10
        assert step(world.arrive) == [(patience, world.loop.elapsed(), 1)]
        assert [(event.order_id, event.quantity) for event in world.trader.event_store.query_since(
            day, EventType.ORDER_FILLED)] == [(held.order_id, 10.0)]
    finally:
        del tracker.flush


@pytest.mark.parametrize('events', ['memory', 'duckdb'])
@pytest.mark.parametrize('zmq_start', [0.0, 2.0])
def test_a_boot_ends_with_the_lifecycle_tracker_flushed_once_when_the_connect_handler_is_over(
        zmq_start, events, monkeypatch):
    """STEP BOUNDARIES. A boot is a step: ``boot()``, and so a new World and ``restart()``,
    ENDS with the tracker's threads waited for. Once, on the driver's thread, between two
    runs of the loop, when production's connect handler is over; and the loop is not run
    again before the boot returns. So the process that is handed back has written what its
    start-up handed the tracker, and the first read finds it.

    That flush is not a formality. With ZMQ servers that take longer than the second
    production gives the tracker after the execution replay, ``connect()`` attaches the
    tracker's journal AFTER the start-up sync has ended: the tracker's threads start then,
    on the observations the replay handed them, while ``connect()`` goes on. On a database
    with execution history the boot's flush is the only thing that waits for them (without
    it the tracker was still at work when ``restart()`` returned in a third to a half of
    the restarts measured). That is a race between real threads, so it is made certain here:
    in those rows the tracker's thread is HELD at its first write until the world's own
    flush begins.
    At ``zmq_start`` 0 the journal is attached before the replay ends and production's own
    wait covers the replay, so there the thread is left alone (held, it would lose
    production its second and void the world)."""
    driver = threading.current_thread()
    flush, handler, run_forever = OrderLifecycleTracker.flush, Trader.connected_event, VirtualLoop.run_forever
    seen, runs, busy, written = [], [], [], []
    released = threading.Event()

    def flushed(self, timeout=5.0):
        # The world's own flushes: on the driver's thread, between two runs of the loop.
        # (Production's are on worker threads; they pass through unrecorded.)
        world = World.current
        if threading.current_thread() is driver and world is not None and not world.loop.is_running():
            seen.append(('flush', self, timeout, world.trader._in_connected_event, world.loop.elapsed(), len(runs)))
            busy.append(self._queue.unfinished_tasks)
            released.set()
        return flush(self, timeout)

    async def handled(self):
        try:
            return await handler(self)
        finally:
            seen.append(('handler over', self.order_tracker))

    def counted(self):
        runs.append(self)
        return run_forever(self)

    def hold(args, kwargs):                                 # on the tracker's own thread
        written.append(released.wait(30.0))

    def ended_as_a_step_ends(world) -> None:
        tracker = world.trader.order_tracker
        # One flush, of this process's tracker, with the world's patience, after the handler
        # was over; and neither the clock nor the loop has moved since it began.
        assert seen == [('handler over', tracker),
                        ('flush', tracker, World.THREAD_PATIENCE, False, world.loop.elapsed(), len(runs))]
        assert tracker._queue.unfinished_tasks == 0 and not tracker._pending_outbox()
        del seen[:]

    monkeypatch.setattr(OrderLifecycleTracker, 'flush', flushed)
    monkeypatch.setattr(Trader, 'connected_event', handled)
    monkeypatch.setattr(VirtualLoop, 'run_forever', counted)
    with World(positions={X: 100}, events=events, zmq_start=zmq_start) as instance:
        ended_as_a_step_ends(instance)                      # the boot a new World begins with
        assert instance.loop.elapsed() == 2 * zmq_start
        # A database with history: a resting order the next process inherits, and a fill it replays.
        assert limit(instance, 'SELL', 40, 11.0, 'resting').is_success()
        assert instance.request('place_expressive_order', contract(), 'BUY', 50, {'order_type': 'MARKET'},
                                client_intent_id='history').is_success()
        [bought] = [order for order in instance.gateway.live_orders() if order.action == 'BUY']
        assert instance.gateway.fill(bought) == 50
        instance.settle()
        first, slow = instance.trader, zmq_start > REPLAY_SECOND
        if slow:
            instance.runtime.tap(OrderLifecycleTracker, '_persist_observation', before=hold)
        del seen[:], busy[:]
        released.clear()
        try:
            instance.restart()
        finally:
            released.set()                                  # whatever happened, no thread is left held
        assert instance.trader is not first
        ended_as_a_step_ends(instance)                      # ... and the boot of a restart
        if slow:
            # The tracker was at work when the world's flush began (its thread was held at the
            # first thing the replay had handed it) and had written all of it when the boot returned.
            assert busy[0] > 0 and written and all(written)
            assert instance.trader.order_tracker.health['replay_required'] is True     # finding FN-T's state
        else:
            assert written == [] and instance.trader.order_tracker.health['healthy'] is True
        assert status(instance, 'history') == 'SUBMITTED' and instance.runtime.starved == []


def test_a_wait_production_lost_to_the_machine_voids_the_world(world):
    """Production waits for the tracker's threads on a worker thread, against a REAL deadline
    of its own: one second after the execution replay, five at a shutdown. Lost with the
    threads at work and no error to show, the wait was lost to the machine, and what follows
    it (opens refused until the replay is retried) is not a verdict about the code: the world
    is void. Lost because there was no thread to do the work (the journal not yet attached:
    finding FN-T), or with an error on record, it is the code's own, and it is not kept."""
    tracker, starved = world.trader.order_tracker, world.runtime.starved

    def production_waits(of, seconds=0.02):
        return world.loop.run(asyncio.to_thread(of.flush, seconds))    # off the loop, as production calls it

    def cannot_deliver():
        raise OSError('the event store cannot be written')

    def the_delivery_thread_says(error: str) -> bool:
        """Wake the tracker's delivery thread and wait until it reports ``error`` (on a thread
        of its own: the driver does not sleep)."""
        def poll():
            deadline = time.monotonic() + 60.0
            while tracker._delivery_error != error and time.monotonic() < deadline:
                tracker._delivery_wake.set()
                time.sleep(0.001)
            return tracker._delivery_error == error
        return world.loop.run(asyncio.to_thread(poll))

    assert production_waits(tracker) is True and starved == []         # drained in time: nothing to keep
    tracker._queue.unfinished_tasks += 1                                # an observation its worker is still at
    try:
        assert tracker.flush(0.02) is False and starved == []          # the driver's own flushes raise by name
        tracker._ingest_error = 'the journal cannot be written'
        assert production_waits(tracker) is False and starved == []    # an error on record: the code's
        tracker._ingest_error = ''
        # ... and the same of the OTHER thread's error, the audit delivery's. (Made for real: a
        # delivery that succeeds clears the error, so one written in by hand would not last.)
        tracker._deliver = cannot_deliver
        try:
            assert the_delivery_thread_says('the event store cannot be written')
            assert production_waits(tracker) is False and starved == []
        finally:
            del tracker._deliver
        assert the_delivery_thread_says('')
        at = world.loop.elapsed()
        assert production_waits(tracker) is False
        assert starved == [(0.02, at)]
    finally:
        tracker._queue.unfinished_tasks -= 1
    with pytest.raises(WorldFault, match=r'the machine, not the code: at \S+ production gave .* 0\.02s of REAL time'):
        world.check()
    no_journal_yet = OrderLifecycleTracker()                            # no thread to do the work
    no_journal_yet._queue.put_nowait(object())
    assert production_waits(no_journal_yet) is False and len(starved) == 1
    starved.clear()                                                     # this test answers for the one it made
    world.check()


def test_a_wait_on_a_tracker_whose_threads_have_gone_is_not_the_machines(world):
    """A tracker that has been closed has no thread to do the work either: its threads
    have exited. A wait lost on it (something of an ended process that still asks) says
    nothing about the machine, and must not void the world in the machine's name."""
    tracker = world.trader.order_tracker
    world.restart()                                         # the process that owned it has ended
    assert tracker._worker is not None and not tracker._worker.is_alive()
    tracker._queue.unfinished_tasks += 1                    # something it will never get to
    try:
        assert world.loop.run(asyncio.to_thread(tracker.flush, 0.02)) is False
    finally:
        tracker._queue.unfinished_tasks -= 1
    assert world.runtime.starved == []
    world.check()


def test_the_gateways_self_check_is_part_of_the_worlds(world):
    """A client message the gateway does not handle, or a frame the real client could not
    decode, fails the world: every IB the process has built is checked, not only the last."""
    world.gateway.drop()
    world.advance(3.0)
    assert len(world.runtime.clients) == 3                  # built at construction, at connect, at reconnect
    assert world.runtime.clients[-1] is world.ib
    world.check()
    world.runtime.clients[1].wrapper.tally.decodeFailures += 1      # the client of the first connection
    with pytest.raises(WorldFault, match='could not decode 1 frame'):
        world.check()
    world.runtime.clients[1].wrapper.tally.decodeFailures -= 1
    world.gateway.faults.append('a bug in the simulation')
    with pytest.raises(WorldFault, match='the simulated gateway: a bug in the simulation'):
        world.close()


def test_a_process_that_ended_is_let_go_of_and_its_clients_are_still_checked(world):
    """What the Runtime keeps of a process must not be what keeps it alive once it has
    ended: an ``IB`` holds, through its events, the tracker, the book and the Trader, and
    a list of dead clients kept every process a world had ended, with whatever asyncio
    would have said of them at their finalisation left unsaid until after the world. What
    is kept of an ended process's clients is their counters, which is all the gateway's
    self-check reads; the ZMQ stand-ins are remembered weakly."""
    ended, client, runtime = weakref.ref(world.trader), world.ib, world.runtime
    built = len(runtime.clients)
    assert built == 2 and runtime.retired == []             # one at construction, one at connect
    world.restart()
    assert len(runtime.clients) == built and runtime.clients[-1] is world.ib
    assert not any(kept is client for kept in runtime.clients)
    assert [type(kept).__name__ for kept in runtime.retired] == ['_Retired'] * built
    assert runtime.retired[-1].wrapper.tally is client.wrapper.tally
    assert runtime.every_client == (*runtime.retired, *runtime.clients)
    world.check()
    # The gateway's self-check still reaches the clients of the process that ended ...
    client.wrapper.tally.decodeFailures += 1
    with pytest.raises(WorldFault, match='could not decode 1 frame'):
        world.check()
    client.wrapper.tally.decodeFailures -= 1
    world.check()
    # ... and nothing the world keeps holds the process itself: when the last reference of
    # this test is gone, so is the Trader. (A collector is asked here: the question is what
    # is REACHABLE, and the Trader is the middle of a web of cycles.)
    del client
    gc.collect()
    assert ended() is None
    assert [[reference() is not None for reference in made] for made in runtime.zmq.values()] == [[False, True]] * 4
    assert world.take_swallowed() == []                     # and its finalisation had nothing to say


def test_a_world_that_saw_the_date_change_is_void(world):
    yesterday = tuple(date - dt.timedelta(days=1) for date in world.booted_on)
    assert world.booted_on == fakes.dates()
    world.booted_on = yesterday
    with pytest.raises(WorldFault, match='the date changed while this world existed'):
        world.close()


def test_no_world_boots_in_the_last_seconds_of_a_day():
    """The date is real: the tracker's provisional identity of an order contains it and the
    risk gate's day starts at local midnight. So the last five seconds of a local or a UTC
    day are waited out before a world boots."""
    class Clock:
        def __init__(self, stamp):
            self.stamp, self.slept = stamp, []

        def now(self):
            return self.stamp

        def sleep(self, seconds):
            self.slept.append(seconds)
            self.stamp += seconds

    local_midnight = dt.datetime(2026, 12, 11).timestamp()
    utc_midnight = dt.datetime(2026, 12, 11, tzinfo=dt.timezone.utc).timestamp()
    for midnight in (local_midnight, utc_midnight):
        far = Clock(midnight - 5.001)
        assert wait_out_midnight(5.0, now=far.now, sleep=far.sleep) == 0.0 and far.slept == []
        near = Clock(midnight - 3.0)
        assert wait_out_midnight(5.0, now=near.now, sleep=near.sleep) == pytest.approx(3.05)
        assert near.stamp == pytest.approx(midnight + 0.05) and len(near.slept) == 1
        assert fakes.dates(near.stamp) != fakes.dates(midnight - 3.0)
        after = Clock(midnight)
        assert wait_out_midnight(5.0, now=after.now, sleep=after.sleep) == 0.0
    stuck = Clock(local_midnight - 1.0)
    with pytest.raises(RuntimeError, match='does not move'):
        wait_out_midnight(5.0, now=stuck.now, sleep=lambda seconds: None)
    assert fakes._seconds_to_midnight(local_midnight - 1.0) == pytest.approx(1.0)
    assert fakes._seconds_to_midnight(utc_midnight - 2.0) == pytest.approx(2.0)
    assert 0 < fakes._seconds_to_midnight(time.time()) <= 86_400 and World.MIDNIGHT_MARGIN == 5.0


# ---------------------------------------------------------------------------
# Time is the world's
# ---------------------------------------------------------------------------

def test_the_clock_of_the_order_path_is_the_worlds_and_the_date_stays_real(world):
    loop = world.loop
    for module in CLOCKED:
        assert module.time is world.runtime.clock and module.time.monotonic() == loop.time()
        assert module.time.time() == loop.wall()
    # The wall clock starts at the real instant the loop was built: the date is real.
    assert abs(loop.wall() - time.time()) < 60
    before = (loop.time(), loop.wall())
    world.advance(3600.0)
    assert (loop.time() - before[0], loop.wall() - before[1]) == (3600.0, pytest.approx(3600.0))
    assert trading_runtime.time.monotonic() == before[0] + 3600.0
    # What the world's clock answers ITSELF is ``WORLD_CLOCK``, each of them the world's ...
    clock = world.runtime.clock
    assert fakes.WORLD_CLOCK == {name for name in vars(type(clock)) if not name.startswith('_')}
    assert (clock.monotonic(), clock.perf_counter(), clock.time()) == (loop.time(), loop.time(), loop.wall())
    assert (clock.monotonic_ns(), clock.perf_counter_ns(), clock.time_ns()) == (
        int(loop.time() * 1e9), int(loop.time() * 1e9), int(loop.wall() * 1e9))
    assert clock.sleep.__self__ is clock
    # ... and everything else of the time module is handed over as it is, the REAL clock
    # included. An hour of the world has passed and none of the machine's: a clocked module
    # that asks ``time.localtime()`` or ``time.clock_gettime()`` is an hour behind its own
    # ``time.time()``. That is why the inventory takes such a read for a real one.
    for name in ('localtime', 'gmtime', 'ctime', 'asctime', 'strftime', 'clock_gettime', 'clock_gettime_ns',
                 'process_time', 'thread_time', 'mktime'):
        assert name not in fakes.WORLD_CLOCK and getattr(clock, name) is getattr(time, name)
    assert clock.time() - time.mktime(clock.localtime()) == pytest.approx(3600.0, abs=120.0)
    assert clock.time() - clock.clock_gettime(time.CLOCK_REALTIME) == pytest.approx(3600.0, abs=120.0)
    # What reactivex's schedulers call now is the world's too.
    now = reactivex.scheduler.scheduler.default_now()
    assert now.tzinfo is not None and now.timestamp() == pytest.approx(loop.wall())
    # Not the lifecycle tracker's: its waits run on real threads against real deadlines.
    from trader.trading import order_lifecycle
    assert order_lifecycle.time is time


def test_production_waits_keep_their_values_and_cost_nothing():
    """Every production timeout fires at its own deadline, in virtual seconds. Two of them
    seen from outside: the 8 s a close waits for its own displaced order to be confirmed
    cancelled, and the 10 s an open waits for a margin preview."""
    assert (TradeExecutioner.CANCEL_WAIT_TIMEOUT_S, TradeExecutioner.RECEIPT_TIMEOUT_S,
            TradeExecutioner.AUDIT_TIMEOUT_S) == (8.0, 8.0, 5.0)
    # The re-read of every client's open orders, where an exit would be deferred or cut behind an
    # order this client did not place (D37, decision 12), is the fourth wait of a placement.
    assert TradeExecutioner.OPEN_ORDER_REREAD_TIMEOUT_S == 4.0
    assert TradeExecutioner.placement_deadline_s() == 27.0
    started = time.perf_counter()
    with World(positions={X: 100}, disposition=CANCEL_HELD) as instance:
        # The one wait a world changes ends only by completing; it is set on the instance,
        # so the class constant (and the placement deadline derived from it) is production's.
        assert instance.trader.executioner._audit_timeout == World.AUDIT_PATIENCE == 120.0
        # The one clock of the executioner that the name ``time`` does not reach is the world's too:
        # the class has the real one (bound when it was made), the executioner of a World does not.
        assert vars(TradeExecutioner)['_cancel_log_clock'].__func__ is time.monotonic
        assert instance.trader.executioner._cancel_log_clock() == instance.loop.time()
        assert limit(instance, 'SELL', 100, 11.0, 'resting').is_success()
        at = instance.loop.elapsed()
        reply = market(instance, 'SELL', 100, 'close')
        # The eight seconds, and nothing before them: a reduction waits for no quote (D41). The
        # opening below still asks for one, a tenth of a second, before it asks for its preview.
        assert instance.loop.elapsed() - at == pytest.approx(8.0)
        assert not reply.is_success() and status(instance, 'close') == 'RETRYABLE'
        assert [cancel.outcome for cancel in instance.gateway.cancels] == ['requested']
    with World() as instance:
        instance.gateway.what_if = 'silent'
        at = instance.loop.elapsed()
        reply = market(instance, 'BUY', 100, 'open')
        assert instance.loop.elapsed() - at == pytest.approx(10.0 + 0.1)
        assert not reply.is_success() and orders(instance) == []
        assert [frame.outcome for frame in instance.gateway.frames] == ['unanswered']
    assert time.perf_counter() - started < 15.0             # eighteen seconds of waiting, in well under one


def test_the_periodic_jobs_fall_at_exact_periods(world):
    """reactivex re-arms a periodic job for its period LESS the time its action took by
    the scheduler's clock. On the wall clock that made every later pulse fall a few real
    microseconds early, differently in every run. On the world's clock periods are exact."""
    probes = []
    world.runtime.tap(Trader, '_probe_link', before=lambda args, kwargs: probes.append(world.loop.elapsed()))
    world.advance(150.0)
    assert probes == [30.0, 60.0, 90.0, 120.0, 150.0]
    sent = [at for at, way, _session, name, _message in world.gateway.transcript
            if way == '>' and name == 'REQ_CURRENT_TIME']
    assert sent == [30.0, 60.0, 90.0, 120.0, 150.0]


def test_callers_arrive_a_twentieth_of_a_second_apart(world):
    at = world.loop.elapsed()
    world.arrive()
    assert world.loop.elapsed() - at == pytest.approx(World.GAP) and World.GAP == 0.05
    assert (World.CALL_LIMIT, VirtualLoop.THREAD_PATIENCE, World.THREAD_PATIENCE) == (300.0, 120.0, 120.0)


def test_the_acceptance_wait_is_productions_four_seconds_on_the_worlds_clock():
    """A standalone stop against a broker that holds its acknowledgement: production polls
    for a verdict against a deadline of its own (``order_acceptance.await_acceptance``, four
    seconds) and then answers. The deadline is read from the module's ``time`` and the polls
    are the loop's, so both are on the world's clock: four virtual seconds, no real ones.
    Read from the real clock instead (an ``import time`` inside that function is all it
    takes) the deadline never comes, and the request is hung at the world's own bound."""
    assert inspect.signature(fakes.order_acceptance.await_acceptance).parameters['timeout'].default == 4.0
    with World(positions={X: 100}, disposition=ACK_HELD) as instance:
        at, started = instance.loop.elapsed(), time.perf_counter()
        reply = instance.request('place_standalone_order', contract(), 'SELL', 60, 'STP', aux_price=9.0,
                                 client_intent_id='stop')
        assert instance.loop.elapsed() - at == pytest.approx(4.0)
        assert time.perf_counter() - started < 3.0          # eighty polls a twentieth of a second apart, for nothing
        assert reply.is_success() and status(instance, 'stop') == 'SUBMITTED'
        assert [(held.state, held.acknowledged) for held in instance.gateway.live_orders()] == [('WORKING', False)]


def test_a_caller_request_with_no_bound_of_its_own_is_hung_after_three_hundred_virtual_seconds(world):
    """Every caller request is bounded in virtual time. A world has periodic timers (the
    pulse), so its loop is never idle, and an await that nothing ends would otherwise spin
    through virtual time for ever. The bound is the world's, 300 s, unless the caller
    states one."""
    at = world.loop.elapsed()
    with pytest.raises(CallHung) as hung:
        world.call(world.loop.create_future())              # no limit stated
    assert hung.value.limit == World.CALL_LIMIT == 300.0
    assert world.loop.elapsed() - at == pytest.approx(300.0)

    async def never(self):
        await asyncio.Event().wait()
    world.runtime.patch(Trader, 'ping_ib', never)           # a handler production does not come back from
    at = world.loop.elapsed()
    with pytest.raises(CallHung) as hung:
        world.request('ping_ib')                            # the same bound for a request through the RPC server
    assert hung.value.limit == 300.0 and world.loop.elapsed() - at == pytest.approx(300.0)
    assert hung.value.waiting_at[0].endswith(' in dispatch')        # the RPC server, waiting for its handler's task
    assert world.take_swallowed() == []
    world.check()                                           # both were shown to the caller: no fault of the world's


# ---------------------------------------------------------------------------
# The clock inventory: every clock the order path reads is the world's, or reviewed
# ---------------------------------------------------------------------------

def test_every_clock_read_on_the_order_path_is_the_worlds_or_on_the_reviewed_list():
    """Walks the source of every ``trader`` module a World runs and finds each place a
    clock is read. Each one is the world's by construction (``time.*`` in a module whose
    ``time`` is replaced; whatever the event loop times) or is on ``runtime.CLOCK_READS``
    with the reason it may stay real. A clock read that somebody adds to the order path
    fails here until it has been looked at: inside a world that believes time is a
    number, a wait on the wall clock is a verdict about the machine."""
    inventoried = [name for name in WORLD_MODULES if name not in DEFERRED]
    assert set(CLOCK_READS) <= set(inventoried) and set(DEFERRED) <= set(WORLD_MODULES)
    assert {module.__name__ for module in CLOCKED} <= set(WORLD_MODULES)
    unreviewed = {}
    for name in inventoried:
        source = Path(importlib.import_module(name).__file__).read_text()
        different = unreviewed_clock_reads(name, source)
        if different:
            unreviewed[name] = different
    assert unreviewed == {}, f'clock reads (found, reviewed) that differ from runtime.CLOCK_READS: {unreviewed}'

    kinds = {fakes.STAMP, fakes.CALENDAR, fakes.THREAD, fakes.SEAM, fakes.ON_THE_LOOP, fakes.IDLE, fakes.ARGUMENT}
    entries = [entry for functions in CLOCK_READS.values() for entry in functions.values()]
    assert all(count > 0 and kind in kinds and len(why) > 15 for count, kind, why in entries)
    # (82, 65, 24 until the trunk of fast-batch-17: six reads more in three functions more, and one
    # module more. A stamp of a failed self-check, BUG-250; the deadline a caller may give the
    # database back-off, BUG-310; the age of an unfinished backup; a parameter called ``today``.)
    # (88, 68, 25 until unit W1: four reads more in three functions more, and one module more, the pure kernel
    # of "is the position report behind an own fill". Each is a contract's argument called ``now``.)
    # (92, 71, 26 until the unit's review stated the arithmetic of the rule as contracts: two reads more, in two
    # functions that were on the list - one more postcondition over ``now`` on each of the two transitions.)
    # (94, 71, 26 until 129e1bcc: the DuckDB phase timings, a diagnostic no World switches on.)
    # (96, 73, 27 until 2026-12-23: when an answer to `mmr recent` and `mmr glance` came, three reads in three
    # functions, one of them in a module of its own. Nothing of an order reads them.)
    # (99, 76, 28 until 2026-12-27: what the broker charged for each execution, written down on a pulse: four
    # reads in two functions of a module of its own. Nothing of an order reads them.)
    # (103, 78, 29 until later that day: a contract's argument called ``now``, twice, in the module of a currency trade's day.)
    # (105, 79, 30 until 2026-12-28: what is known of the day's currency trades is written down for the next process:
    # four reads in three functions of a module of its own. No order waits for one.)
    # (109, 82, 31 until later that day: how long a price schedule is kept. No World asks for one.)
    assert (sum(count for count, _kind, _why in entries), len(entries), len(CLOCK_READS)) == (111, 83, 32)
    # What is on the list as "no clock: a parameter" is spelt as a contract's argument (``_.now``,
    # ``_.today``) at least as often as it is counted. (A real ``datetime.now()`` in one of those
    # functions would be one read MORE than is reviewed, and fail above.)
    for name, functions in CLOCK_READS.items():
        source = Path(importlib.import_module(name).__file__).read_text()
        counted = sum(count for count, kind, _why in functions.values() if kind == fakes.ARGUMENT)
        assert source.count('_.now') + source.count('_.today') >= counted, name
    # Nothing that waits is on the wall clock but the lifecycle tracker's own threads.
    waits = {name for name, functions in CLOCK_READS.items()
             for _count, kind, _why in functions.values() if kind == fakes.THREAD}
    assert waits == {'trader.trading.order_lifecycle'}

    # The construction the list leans on: a module whose ``time`` is replaced reaches the
    # time module through that one name and no other, and does read it. And no read of it
    # gets past the replacement: none in a scope with an ``import time`` of its own, none
    # bound when the module is imported (a default argument, an alias, a decorator). That is
    # held of ALL five, the strategy service's module included, whose other clocks are
    # reviewed later: a real deadline in there would be a wait no world could end.
    for module in CLOCKED:
        source = Path(module.__file__).read_text()
        reads, time_names, bare = clock_reads(source)
        assert time_names == {'time'} and bare == set(), module.__name__
        assert sum(counts['time'] for counts in reads.values()) > 0, module.__name__
        # (But for what is reviewed: one read, in the executioner, which World.boot replaces by
        # its own name on the executioner it is given. It is on CLOCK_READS as a seam.)
        unreached = fakes.unreached_time_reads(source)
        assert unreached == fakes.UNREACHED.get(module.__name__, {}), module.__name__
        for function, count in unreached.items():
            assert CLOCK_READS[module.__name__][function][:2] == (count, fakes.SEAM), (module.__name__, function)
        imports = [node for node in ast.walk(ast.parse(source)) if isinstance(node, ast.Import)
                   and any(alias.name == 'time' for alias in node.names)]
        assert [node.col_offset for node in imports] == [0], module.__name__      # one import, at the top level


def test_the_clock_scan_finds_a_clock_however_it_is_spelt():
    """``time`` counts the reads a replacement of the module's name ``time`` reaches: spelt
    ``time.<something>``, looked up in the module's namespace when they run, for a
    ``<something>`` the world's clock answers itself. Everything else is ``other``, however
    much it looks like the first kind: the module handed on under its bare name, and an
    attribute the world's clock passes to the real module, included."""
    source = '''
import time
import time as _t
from time import monotonic as mono
import datetime as dt
import asyncio
import pandas as pd

STARTED = dt.datetime.now()
NOW = time.monotonic                        # an alias made at import: the real clock, for good

class Service:
    TICK = time.perf_counter                # likewise, in the body of a class

    async def step(self, loop, when):
        time.sleep(1)
        _t.time()                           # another name for the module
        deadline = mono() + 5               # a function imported from it
        clock = time.monotonic
        today = dt.date.today()
        stamp = pd.Timestamp.now(tz='UTC')
        self.ib.sleep(2)
        part = when.time()                  # the time of day of a datetime: not a clock
        await asyncio.sleep(1)              # the event loop's
        return loop.time(), asyncio.get_running_loop().time()

    def quiet(self):
        return time.strftime('%H:%M')       # not one the world's clock answers: the real module's

    def waits(self, timeout, clock=time.monotonic):     # a default argument: bound at import
        import time                         # a name of its own for the REAL module
        deadline = time.monotonic() + timeout
        def poll():
            return time.monotonic() < deadline          # nested in it: the same real module
        return poll, clock()

    @retry(pause=time.sleep)                # a decorator: evaluated at import
    def decorated(self):
        return time.time()

def no_clock(value):
    return value.timestamp()

def named_like_the_module(time):
    return time.monotonic()                 # a parameter: not the module's name at all

def fetched():
    return __import__('time'), sys.modules['time'], importlib.import_module('time')

def nested_default():
    def inner(clock=time.monotonic):        # evaluated when nested_default RUNS: the module's name, then
        return clock()
    return inner, (lambda: time.sleep(1))
'''
    reads, time_names, bare = clock_reads(source)
    assert reads == {
        '<module>': {'time': 0, 'other': 2}, 'Service': {'time': 0, 'other': 1},
        'Service.step': {'time': 2, 'other': 5}, 'Service.quiet': {'time': 0, 'other': 1},
        'Service.waits': {'time': 0, 'other': 2}, 'Service.waits.poll': {'time': 0, 'other': 1},
        'Service.decorated': {'time': 1, 'other': 1}, 'named_like_the_module': {'time': 0, 'other': 1},
        'fetched': {'time': 0, 'other': 3}, 'nested_default': {'time': 1, 'other': 0},
        'nested_default.inner': {'time': 1, 'other': 0}}
    assert (time_names, bare) == ({'time', '_t'}, {'mono'})
    # The reads of the time module among those ``other``: what gets past a replacement of the name.
    assert fakes.unreached_time_reads(source) == {
        '<module>': 1, 'Service': 1, 'Service.step': 2, 'Service.quiet': 1, 'Service.waits': 2,
        'Service.waits.poll': 1, 'Service.decorated': 1, 'named_like_the_module': 1, 'fetched': 3}
    # Held against the reviewed list: a module is reported function by function ...
    assert unreviewed_clock_reads('some.module', source) == {
        '<module>': (2, 0), 'Service': (1, 0), 'Service.decorated': (2, 0), 'Service.quiet': (1, 0),
        'Service.step': (7, 0), 'Service.waits': (2, 0), 'Service.waits.poll': (1, 0), 'fetched': (3, 0),
        'named_like_the_module': (1, 0), 'nested_default': (1, 0), 'nested_default.inner': (1, 0)}
    # ... a clock added to a reviewed module is reported, and so is a list entry gone stale ...
    name = 'trader.trading.risk_gate'
    real = Path(importlib.import_module(name).__file__).read_text()
    assert unreviewed_clock_reads(name, real) == {}
    assert unreviewed_clock_reads(name, real + '\n\ndef added():\n    return dt.datetime.now()\n') == {'added': (1, 0)}
    assert unreviewed_clock_reads(name, real.replace('dt.date.today()', 'TODAY')) == {
        'RiskGate._daily_open_notional': (0, 1)}
    # ... and in a module whose ``time`` is the world's, only what does not go through it.
    name = 'trader.trading.order_acceptance'
    real = Path(importlib.import_module(name).__file__).read_text()
    assert unreviewed_clock_reads(name, real) == {}
    assert unreviewed_clock_reads(name, real + '\n\ndef added():\n    return time.time()\n') == {}
    assert unreviewed_clock_reads(name, real + '\n\ndef added():\n    return datetime.now()\n') == {'added': (1, 0)}
    # What LOOKS as if it went through it and does not is reported there too: the real clock
    # entering a module whose waits the world believes are its own. Each of these, added to
    # production, left every other check green and a wait on the wall clock inside a world.
    past_the_name = {
        'a function-local import (as trader/sdk.py and duckdb_store.py spell it)':
            ('def added(timeout):\n    import time\n    return time.monotonic() + timeout\n', {'added': (1, 0)}),
        'a function-local import, then a sleep':
            ('def added():\n    import time\n    time.sleep(1.0)\n', {'added': (1, 0)}),
        'a default argument, bound when the module is imported':
            ('def added(clock=time.monotonic):\n    return clock()\n', {'added': (1, 0)}),
        'a keyword-only default':
            ('def added(*, pause=time.sleep):\n    pause(1.0)\n', {'added': (1, 0)}),
        'a module-level alias':
            ('NOW = time.monotonic\n\ndef added():\n    return NOW()\n', {'<module>': (1, 0)}),
        'a class attribute':
            ('class Added:\n    clock = time.monotonic\n', {'Added': (1, 0)}),
        'a decorator':
            ('@retry(pause=time.sleep)\ndef added():\n    pass\n', {'added': (1, 0)}),
        'the module fetched without an import statement':
            ('def added():\n    return __import__("time")\n', {'added': (1, 0)}),
        'the module fetched from the table of modules, or by importlib\'s function under its own name':
            ('def added():\n    return sys.modules.get("time"), import_module("time")\n', {'added': (2, 0)}),
        # The module ITSELF, handed on under its bare name. What is read through the other
        # name afterwards (``_wall.time()``) is spelt like a method of anything and cannot be
        # followed, so the hand-over is the read. The first is the shape that went unseen in
        # production's reservation grace: ``_wall = time`` under the import, ``_wall.time()``.
        'the module under another name, by assignment':
            ('_wall = time\n\ndef added(reserved_at):\n    return _wall.time() - reserved_at >= 30\n',
             {'<module>': (1, 0)}),
        'the module as a default argument':
            ('def added(reserved_at, clock=time):\n    return clock.time() - reserved_at >= 30\n',
             {'added': (1, 0)}),
        'the module as a class attribute':
            ('class Added:\n    clock = time\n\n    def now(self):\n        return self.clock.time()\n',
             {'Added': (1, 0)}),
        'a function of the module taken with getattr at import':
            ('NOW = getattr(time, "time")\n\ndef added():\n    return NOW()\n', {'<module>': (1, 0)}),
        'a dict of clocks':
            ('CLOCKS = {"wall": time}\n\ndef added():\n    return CLOCKS["wall"].time()\n', {'<module>': (1, 0)}),
        'the module handed on inside a function':
            ('def added(tracker):\n    tracker.clock = time\n', {'added': (1, 0)}),
        # What the world's clock does not answer itself goes to the REAL module through the
        # replaced name: after a virtual hour these are an hour behind ``time.time()``.
        'a clock the world does not answer: clock_gettime':
            ('def added():\n    return time.clock_gettime(time.CLOCK_MONOTONIC)\n', {'added': (1, 0)}),
        'clock_gettime_ns':
            ('def added():\n    return time.clock_gettime_ns(time.CLOCK_REALTIME)\n', {'added': (1, 0)}),
        'the calendar functions, which read the real clock when they are given no time':
            ('def added():\n    return (time.localtime(), time.gmtime(), time.ctime(), time.asctime(),\n'
             '            time.strftime("%H:%M"))\n', {'added': (5, 0)}),
        'the processor clocks':
            ('def added():\n    return time.process_time() + time.thread_time()\n', {'added': (2, 0)}),
        'an attribute of the module nobody has heard of':
            ('def added():\n    return time.a_clock_of_tomorrow()\n', {'added': (1, 0)}),
        # A scope with a ``time`` of its own, however it comes by one: what is read through
        # the name there is not read through the module's name, whatever the name holds.
        'a local variable of that name':
            ('def added(real):\n    time = real\n    return time.monotonic()\n', {'added': (1, 0)}),
        'a local variable bound deep in the body, by a loop':
            ('def added(clocks):\n    if clocks:\n        for time in clocks:\n            break\n'
             '    return time.monotonic()\n', {'added': (1, 0)}),
        'a nested function of that name':
            ('def added():\n    def time():\n        return 0.0\n    return time.monotonic()\n', {'added': (1, 0)}),
        'something imported under that name':
            ('def added():\n    from datetime import datetime as time\n    return time.monotonic()\n',
             {'added': (1, 0)}),
        'the name an exception is caught under':
            ('def added():\n    try:\n        return 0.0\n    except OSError as time:\n'
             '        return time.monotonic()\n', {'added': (1, 0)}),
        'a name captured by a match':
            ('def added(clock):\n    match clock:\n        case [*time]:\n            return time.monotonic()\n'
             '        case time:\n            return time.monotonic()\n', {'added': (2, 0)}),
        'the rest of a mapping in a match':
            ('def added(clock):\n    match clock:\n        case {**time}:\n            return time.monotonic()\n',
             {'added': (1, 0)}),
        'a class decorator and a base class, evaluated when the module is imported':
            ('@registered(clock=time.monotonic)\nclass Added(sized(time.perf_counter)):\n    pass\n',
             {'Added': (2, 0)}),
    }
    assert fakes.unreached_time_reads(real) == {}
    for spelling, (addition, reported) in past_the_name.items():
        seeded = real + '\n\n' + addition
        assert unreviewed_clock_reads(name, seeded) == reported, spelling
        assert fakes.unreached_time_reads(seeded) == {function: found for function, (found, _) in reported.items()}
        assert clock_reads(seeded)[1:] == ({'time'}, set()), spelling       # the old construction check saw nothing
    # The world's clock answers these itself, so through the module's name they are the
    # world's; and what reads no clock is no read at all. Neither is reported.
    assert fakes.WORLD_CLOCK == {'monotonic', 'monotonic_ns', 'perf_counter', 'perf_counter_ns', 'time', 'time_ns',
                                 'sleep'}
    quiet = real + ('\n\ndef added(stamp):\n'
                    '    time.sleep(time.perf_counter_ns() - time.monotonic_ns() + time.time_ns())\n'
                    '    return (time.mktime(stamp), time.strptime("12", "%H"), time.struct_time, time.timezone,\n'
                    '            time.CLOCK_MONOTONIC, time.get_clock_info("monotonic"))\n')
    assert unreviewed_clock_reads(name, quiet) == {} and fakes.unreached_time_reads(quiet) == {}
    assert clock_reads(quiet)[0]['added'] == {'time': 4, 'other': 0}
    # Read through another name, the same attributes are an ordinary clock read on some
    # object (reported), though not one of the ``time`` module's that the scan can vouch for.
    aliased = real + '\n\n_wall = time\n\ndef added(deadline):\n    return _wall.monotonic() < deadline\n'
    assert unreviewed_clock_reads(name, aliased) == {'<module>': (1, 0), 'added': (1, 0)}
    assert fakes.unreached_time_reads(aliased) == {'<module>': 1}
    # Everything the module offers, imported under its own names: each one used is a read,
    # and the module no longer reaches the time module "through the one name and no other".
    starred = real + '\n\nfrom time import *\n\ndef added(deadline):\n    return monotonic() < deadline or sleep(1)\n'
    assert unreviewed_clock_reads(name, starred) == {'added': (2, 0)}
    assert {'monotonic', 'sleep', 'time', 'perf_counter'} <= clock_reads(starred)[2]


_A_LIFE = '''
import json, sys
import execution_model.world as world_module
from execution_model.gateway import X
from execution_model.world import World
from ib_async import Contract

def trader_modules():
    return sorted(name for name in sys.modules if name == 'trader' or name.startswith('trader.'))

def contract():
    return Contract(secType='STK', conId=X.conid, symbol=X.symbol, exchange='SMART', primaryExchange=X.listing,
                    currency='USD')

before = trader_modules()
with World(positions={X: 100}, events='duckdb', reconcile=True) as world:
    ask = world.request
    ask('place_order_simple', contract(), 'SELL', None, 40, None, market_order=True, client_intent_id='m1')
    world.gateway.fill(world.gateway.live_orders()[0])
    world.settle()
    bracket = {'order_type': 'LIMIT', 'limit_price': 9.0, 'exit_type': 'BRACKET', 'take_profit_price': 12.0,
               'stop_loss_price': 8.0}
    ask('place_expressive_order', contract(), 'BUY', 100, bracket, client_intent_id='m2')
    ask('place_standalone_order', contract(), 'SELL', 30, 'STP', aux_price=9.0, client_intent_id='m3')
    ask('resize_position', contract(), 20.0, client_intent_id='m4')
    ask('cancel_order', world.gateway.live_orders()[0].order_id)
    for name in ('get_positions', 'get_orders', 'get_trades', 'get_status', 'ping_ib', 'execution_snapshot',
                 'list_order_reservations', 'get_risk_limits', 'reconcile_with_broker', 'restore_marker_status',
                 'get_strategies', 'get_account_values'):
        ask(name)
    ask('set_risk_limits', max_open_orders=50_000)
    ask('get_snapshot', contract(), False)
    world.restore_marker()
    ask('acknowledge_restore_marker', 'reconciled by hand')
    world.write_filter(denylist=['SIMY'])
    ask('place_order_simple', contract(), 'BUY', None, 10, None, market_order=True, client_intent_id='m5')
    world.gateway.drop()
    world.advance(70.0)
    ask('cancel_all')
    world.restart()
    ask('place_order_simple', contract(), 'SELL', None, 10, None, market_order=True, client_intent_id='m6')
    world.advance(31.0)
    took = [str(entry) for entry in world.take_swallowed()]
import os
print(json.dumps({'before': before, 'after': trader_modules(), 'swallowed': took,
                  'operator_roots': list(world_module.fakes.OPERATOR_ROOTS),
                  'log_directory': world_module.fakes.logging_helper.MMR_LOG_DIR,
                  'pytest': os.environ.get('MMR_PYTEST')}))
'''


def test_a_worlds_life_imports_the_reviewed_modules_and_none_of_them_in_mid_life(tmp_path):
    """In a process of its own: importing the world imports every ``trader`` module a
    World's life needs (so none is first imported, and none configures its logger, in the
    middle of a world), and that set is ``runtime.WORLD_MODULES``, the modules the clock
    inventory covers. A module that joins the order path is noticed here.

    The process is given a home directory of its own: importing ``trader`` reads its
    logging configuration from ``~/.config/mmr`` (and creates that directory where there
    is none), and this test does not send a process to the operator's.

    It is NOT given the two variables tests/conftest.py sets for the suite (where ``trader``
    logs to, and that it may not dial the live services). The script's first import is
    ``execution_model.world``, as a script of the model's would begin, and that import has
    to put both in place before anything of ``trader`` is imported: otherwise ``trader``
    would be logging into that home's ``.local/share/mmr`` and the World would refuse to
    boot there.

    Nor is it given the suite's scratch configuration directory (``MMR_CONFIG_DIR``, and the
    name of the directory the suite guards: tests/config_dir_guard.py, BUG-452). A script of
    the model's has neither; its configuration directory is the default one under its own
    home, which is this test's."""
    environment = dict(os.environ, PYTHONPATH=os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)]),
                       PYTHONDONTWRITEBYTECODE='1', HOME=str(tmp_path))
    for name in ('MMR_LOG_DIR', 'MMR_PYTEST', 'MMR_CONFIG_DIR', 'MMR_PYTEST_GUARDED_CONFIG_DIR'):
        environment.pop(name, None)
    assert _A_LIFE.lstrip().splitlines()[1] == 'import execution_model.world as world_module'
    done = subprocess.run([sys.executable, '-c', _A_LIFE], cwd=REPOSITORY, env=environment, capture_output=True,
                          text=True, timeout=300)
    assert done.returncode == 0, done.stderr[-4000:]
    report = json.loads(done.stdout.strip().splitlines()[-1])
    assert report['log_directory'] == os.path.join(tempfile.gettempdir(), 'mmr-pytest-logs')
    assert report['pytest'] == '1'
    # What that process took for the operator's directories were its own, under tmp_path.
    homes = {str(tmp_path).casefold(), os.path.realpath(tmp_path).casefold()}
    assert report['operator_roots'] and all(
        any(root.startswith(home + os.sep) for home in homes) for root in report['operator_roots'])
    assert report['after'] == report['before'], sorted(set(report['after']) - set(report['before']))
    assert report['before'] == sorted(WORLD_MODULES), (
        sorted(set(report['before']) ^ set(WORLD_MODULES)))
    assert report['swallowed'] == []


# ---------------------------------------------------------------------------
# The boot interleaving is a parameter, and FN-T reproduces
# ---------------------------------------------------------------------------

def test_the_zmq_start_duration_decides_what_connect_has_seen_when_it_attaches_the_event_store(world):
    """``connect()`` connects to IB first and attaches the event store to the lifecycle
    tracker only after the ZMQ servers have started. How long those take is therefore how
    far the start-up sync gets before the tracker has a journal: with none of the loop's
    time, the execution replay is still on its way; with half a second, it is over.

    (This database has no execution history, so the replay leaves the tracker nothing to
    wait for and any duration will do to show the order of things. With history the
    duration is not a dial but a switch in a World: see the FN-T tests below.)"""
    attached = []
    world.runtime.tap(OrderLifecycleTracker, 'set_event_store', before=lambda args, kwargs: attached.append(
        (world.trader._execution_history_ready, world.loop.elapsed())))
    started = world.runtime.zmq_started
    assert started == [('MessageBusServer.start', 0.0), ('RPCServer.serve', 0.0)] and world.loop.elapsed() == 0.0

    world.restart()                                         # as the world began: no time at all
    assert attached == [(False, 0.0)] and world.loop.elapsed() == 0.0
    world.restart(zmq_start=0.5)
    assert attached[1:] == [(True, 0.5)]                    # the replay was over before the store was attached
    assert started[4:] == [('MessageBusServer.start', 0.0), ('RPCServer.serve', 0.5)]
    assert world.loop.elapsed() == 1.0                      # each of the two servers took its half second
    assert world.runtime.zmq_start == 0.5
    world.restart(zmq_start=0.0)
    assert attached[2:] == [(False, 1.0)]
    # With no execution history in the database the order does not matter: opens are served.
    assert world.trader.order_tracker.health['healthy'] and market(world, 'BUY', 10, 'm1').is_success()
    with pytest.raises(ValueError, match='cannot take'):
        Runtime(world.loop, world.config_dir, zmq_start=-1.0)


def _a_database_with_execution_history(zmq_start: float) -> World:
    """A world whose first process bought 50 and saw the fill; then the process restarts."""
    instance = World(positions={X: 100}, events='duckdb', zmq_start=zmq_start)
    try:
        reply = instance.request('place_expressive_order', contract(), 'BUY', 50, {'order_type': 'MARKET'},
                                 client_intent_id='history')
        assert reply.is_success()
        assert instance.gateway.fill(instance.gateway.live_orders()[0]) == 50
        instance.settle()
        instance.restart()
    except BaseException:
        instance.close(strict=False)
        raise
    return instance


REPLAY_SECOND = 1.0     # REAL seconds production gives the tracker's threads after the execution replay


def test_finding_fn_t_reproduces_after_a_restart_on_a_database_with_execution_history():
    """FINDING FN-T of the design, reproduced where the world's verdict is one production
    SHARES. This is the reproduction the world owes (the boot interleaving is a parameter,
    and this is what it decides); the finding's pin against the specification, a strict
    xfail beside the other findings, is the pinned-sequences component's. The change that
    fixes FN-T changes this test.

    After a restart on a database with execution history, if the start-up replay has
    finished AND the second production then gives the lifecycle tracker has run out before
    ``connect()`` attaches the event store, the tracker comes up ``replay_required`` and
    every open is refused until the 30 s replay retry repairs it. The refusal is journaled
    REJECTED, so asking again with the same intent replays it even after the repair. Exits
    are unaffected.

    WHAT IS THE MODEL'S AND WHAT IS PRODUCTION'S. That second is a REAL one, waited on a
    worker thread (``flush(1.0)``); it ends when a journal has been attached and written,
    or when it has run out. In a World the virtual clock stands still while a thread is at
    work, and ``connect()`` gets control back from the loop only when the clock has moved.
    So in a World, against a broker that answers its start-up requests at once, ANY ZMQ
    start above zero loses that race, a millisecond as surely as two seconds: the
    parameter is binary
    (``test_in_the_model_any_zmq_start_above_zero_loses_the_replays_second``). Production
    is not like that: a message bus that has started within the second has the journal
    attached in time, and the tracker comes up healthy
    (``test_in_real_time_a_journal_attached_inside_the_replays_second_leaves_the_tracker_healthy``).
    The reproduction is therefore made with ZMQ servers that take TWO seconds each: longer
    than the second, so that a production whose message bus really took that long would
    stand where this world stands. What the finding rests on is production's alone: the
    result of ``mark_replay_complete()`` is ignored, and thirty seconds of refused opens follow.
    """
    assert f'await asyncio.to_thread(tracker.flush, {REPLAY_SECOND})' in inspect.getsource(
        Trader._replay_broker_executions)
    zmq_start = 2.0
    assert zmq_start > REPLAY_SECOND                        # a start production would lose with, too
    with _a_database_with_execution_history(zmq_start=zmq_start) as instance:
        booted = instance.loop.elapsed()
        health = instance.trader.order_tracker.health
        assert (health['healthy'], health['replay_required'], health['error']) == (False, True, '')
        assert instance.trader._execution_history_ready is True     # production believes the replay it ran

        carried = len(instance.gateway.frames)
        refused = market(instance, 'BUY', 10, 'open-at-once')
        assert not refused.is_success() and 'execution journal degraded; new exposure is disabled' in refused.error
        assert len(instance.gateway.frames) == carried      # nothing on the wire, not even a margin preview
        assert status(instance, 'open-at-once') == 'REJECTED'
        assert market(instance, 'SELL', 20, 'exit-at-once').is_success()       # an exit is not refused
        assert [(frame.action, frame.quantity_text) for frame in orders(instance)][1:] == [('SELL', '20')]

        # The process connected four seconds before it was up (two ZMQ servers, two seconds
        # each); production's replay retry runs thirty seconds after the connect, and repairs it.
        connected = booted - 2 * zmq_start
        instance.advance(connected + 29.9 - instance.loop.elapsed())
        assert instance.trader.order_tracker.health['replay_required'] is True
        instance.advance(0.1)
        assert instance.trader.order_tracker.health == {
            'healthy': True, 'pending': 0, 'pending_submissions': 0, 'replay_required': False, 'error': ''}
        session = instance.gateway.session.number
        replays = [at for at, way, number, name, _message in instance.gateway.transcript
                   if (way, number, name) == ('>', session, 'REQ_COMPLETED_ORDERS')]
        # ib_async's own sync and production's replay at the connect; the retry thirty seconds on.
        assert replays == pytest.approx([connected, connected, connected + 30.0])
        assert market(instance, 'BUY', 10, 'open-after-repair').is_success()
        again = market(instance, 'BUY', 10, 'open-at-once')        # the same intent: the refusal is durable
        assert not again.is_success() and status(instance, 'open-at-once') == 'REJECTED'
        assert instance.take_swallowed() == []
        # The second the replay gave a tracker that had no thread yet to do its work ran out:
        # here because the world's clock stood still while it passed, in production because
        # a message bus that takes two seconds is still starting when it ends. No machine
        # decided it either way, so it is not on the record of waits lost to one.
        assert instance.runtime.starved == []


def test_without_the_interleaving_the_same_restart_serves_opens_at_once():
    """The control: the same database, the same restart, ZMQ servers that take no time."""
    with _a_database_with_execution_history(zmq_start=0.0) as instance:
        assert instance.trader.order_tracker.health['healthy'] is True
        assert market(instance, 'BUY', 10, 'open-at-once').is_success()
        assert status(instance, 'open-at-once') == 'SUBMITTED'


def test_in_the_model_any_zmq_start_above_zero_loses_the_replays_second():
    """MODEL-DEPENDENT, and pinned so that nobody takes it for production's. In a World
    the boot interleaving is a switch, not a dial: one millisecond of ZMQ start-up gives
    the verdict two seconds give, because the real second production waits for the tracker
    passes with the virtual clock standing still, and the journal cannot be attached inside
    it. In production a message bus that starts in a millisecond has the journal attached
    long before the second is over, and the tracker is healthy: that half is the control
    below, on the tracker alone. A verdict that needs ``0 < zmq_start <= 1`` is therefore
    the harness's, and must not be pinned as a finding about the code."""
    with _a_database_with_execution_history(zmq_start=0.001) as instance:
        health = instance.trader.order_tracker.health
        assert (health['healthy'], health['replay_required'], health['error']) == (False, True, '')
        refused = market(instance, 'BUY', 10, 'open-at-once')
        assert not refused.is_success() and status(instance, 'open-at-once') == 'REJECTED'
        assert instance.runtime.starved == [] and instance.take_swallowed() == []


def _a_tracker_after_the_replay(directory: Path) -> tuple:
    """Production's lifecycle tracker as a process that has just restarted on a database with
    execution history holds it when its start-up replay has ended, and the event store
    ``connect()`` is about to attach. The tracker has no journal yet (``Trader.__init__``
    builds it without one), it requires a replay, and one replayed observation of an order
    the process before it journaled is waiting for a thread that does not exist yet."""
    path = str(directory / 'mmr.duckdb')

    def the_fill() -> Trade:
        return Trade(contract=Contract(conId=X.conid, symbol=X.symbol),
                     order=Order(orderId=1, permId=5001, clientId=CLIENT_ID, action='BUY', totalQuantity=50,
                                 orderType='MKT', account=ACCOUNT, orderRef='global|mmr:history'),
                     orderStatus=OrderStatus(orderId=1, status='Filled', filled=50, remaining=0, avgFillPrice=10.0,
                                             permId=5001))

    before = OrderLifecycleTracker(EventStore(path))        # the process before: it saw the fill, and journaled it
    before.on_trade(the_fill())
    assert before.flush(30.0)
    before.close()
    tracker = OrderLifecycleTracker()                       # the new process, as Trader.__init__ builds it
    tracker.begin_replay()                                  # replay_execution_history's first line
    tracker.on_trade(the_fill(), completed=True)            # ... and what it hands over
    assert tracker._worker is None and tracker._queue.unfinished_tasks == 1
    assert tracker.health['replay_required'] is True
    return tracker, EventStore(path)


def test_in_real_time_a_journal_attached_inside_the_replays_second_leaves_the_tracker_healthy(tmp_path):
    """CONTROL for finding FN-T, on production's tracker ALONE and in REAL time: no World,
    no virtual clock. It is what production does and a World cannot show.

    After the replay production waits ``flush(1.0)`` on a worker thread. If the rest of
    ``connect()`` attaches the journal while that wait is under way, the tracker's threads
    start, the replayed observation is written, the wait ends in time, and
    ``mark_replay_complete()`` finds nothing outstanding: the tracker is healthy and opens
    are served. That is production with a message bus that starts in less than the second.
    A World given the same half second says ``replay_required``. The difference is the
    model's, and this test is where it is on record."""
    tracker, store = _a_tracker_after_the_replay(tmp_path)
    try:
        waited = {}

        def production_waits():                             # await asyncio.to_thread(tracker.flush, 1.0)
            waited['began'] = time.monotonic()
            waited['drained'] = tracker.flush(REPLAY_SECOND)
            waited['took'] = time.monotonic() - waited['began']

        tracker._wake.clear()                               # flush() sets it as soon as it has its deadline
        thread = threading.Thread(target=production_waits, name='the-replays-second')
        thread.start()
        assert tracker._wake.wait(30.0)                     # the wait is under way, and there is no journal yet
        assert tracker._worker is None
        tracker.set_event_store(store)                      # the rest of connect() gets there in time
        attached = time.monotonic() - waited['began']
        thread.join(30.0)
        assert not thread.is_alive()
        # The one thing a machine could spoil: it has to get from the start of the wait to the
        # journal well inside the second, so that the tracker's threads have the rest of it.
        # (It takes some milliseconds. A machine that needs half the second for it has not
        # run this control, and that is a failure, not a pass.)
        assert attached < REPLAY_SECOND / 2, f'attaching the journal took {attached:.2f}s of the second: the machine'
        assert waited['drained'] is True and waited['took'] < REPLAY_SECOND
        assert tracker.mark_replay_complete() is True       # what _replay_broker_executions asks next
        assert tracker.health == {
            'healthy': True, 'pending': 0, 'pending_submissions': 0, 'replay_required': False, 'error': ''}
    finally:
        tracker.close()


def test_in_real_time_a_journal_attached_after_the_replays_second_leaves_the_tracker_replay_required(tmp_path):
    """The other half of the control, and the state every World with a ZMQ start above zero
    is in: the second runs out with no journal attached. ``mark_replay_complete()`` then
    answers False, production does not look at the answer, and attaching the journal
    afterwards writes the observation but mends nothing: the tracker asks for a replay
    until somebody runs one and marks it (the 30 s retry)."""
    tracker, store = _a_tracker_after_the_replay(tmp_path)
    try:
        answers = {}

        def production_waits():
            started = time.monotonic()
            answers['drained'] = tracker.flush(REPLAY_SECOND)           # nobody attaches a journal: it runs out
            answers['marked'] = tracker.mark_replay_complete()          # the answer production ignores
            answers['took'] = time.monotonic() - started

        thread = threading.Thread(target=production_waits, name='the-replays-second')
        thread.start()
        thread.join(30.0)
        assert not thread.is_alive()
        assert (answers['drained'], answers['marked']) == (False, False) and answers['took'] >= REPLAY_SECOND
        tracker.set_event_store(store)                      # connect() gets there at last
        assert tracker.flush(30.0)                          # the observation is in the journal now ...
        health = tracker.health
        assert (health['healthy'], health['replay_required'], health['pending'], health['error']) == (
            False, True, 0, '')                             # ... and the tracker still asks for a replay
        assert tracker.mark_replay_complete() is True       # what the retry does, after replaying
        assert tracker.health['healthy'] is True
    finally:
        tracker.close()


# ---------------------------------------------------------------------------
# The boot test: the whole of production's start-up, reconciliation included, with logging on
# ---------------------------------------------------------------------------

def test_the_whole_boot_runs_clean_against_the_gateway_with_the_reconciliation_and_logging_on(caplog):
    """Tiers 1 and 2 skip the report-only reconciliation eight seconds after connect, and
    run with logging off. Here both are on, on the real event store, for a flat account:
    production logs nothing at WARNING or above but the one line a World asks for (the
    trader's half of the gateway recovery is off), the gateway is asked for nothing it does
    not handle, and no task of the boot is left running."""
    reconciled = []
    with caplog.at_level(logging.DEBUG):
        with World(events='duckdb', reconcile=True, quiet=False) as instance:
            instance.runtime.tap(Trader, 'reconcile_with_broker', after=lambda args, kwargs, report: reconciled.append(
                (instance.loop.elapsed(), report)))
            assert logging.root.manager.disable < logging.DEBUG
            assert [task.get_coro().__qualname__ for task in asyncio.all_tasks(instance.loop)] == [
                'Trader.connected_event.<locals>._delayed_reconcile']
            instance.advance(7.99)
            assert reconciled == []
            instance.advance(0.01)
            [(at, report)] = reconciled
            assert at == 8.0 and report['findings'] == []
            assert asyncio.all_tasks(instance.loop) == set()
            instance.advance(61.0)                              # two pulses, with their link probes
            assert instance.trader.link_state()['answering'] is True
            assert instance.take_swallowed() == []
            instance.check()
    loud = [(record.name, record.getMessage()) for record in caplog.records if record.levelno >= logging.WARNING]
    # One line, and it is the world's own doing: a World runs with the trader's half of the
    # gateway recovery off (World.constructor_arguments), and production says what that means.
    assert loud == [('trading_runtime', 'gateway recovery: gateway_lost_after_s is 0 - this trader_service states '
                     'nothing for the gateway watchdog, so a gateway logged out of IBKR with its API port up will '
                     'NOT be restarted')]
    said = '\n'.join(record.getMessage() for record in caplog.records)
    for line in ('trading mode verified: paper, account: DU_SIM01', 'order-lifecycle tracker attached',
                 'reconcile: no divergence', 'pulse ib_connected=True ib_upstream=True'):
        assert line in said, line


def test_a_world_without_the_reconciliation_leaves_no_task_of_the_boot_behind(world):
    assert world.reconcile is False and world.trader._startup_reconciled is True
    assert asyncio.all_tasks(world.loop) == set()
    world.advance(9.0)
    assert asyncio.all_tasks(world.loop) == set() and world.take_swallowed() == []


# ---------------------------------------------------------------------------
# The event table in memory is the table
# ---------------------------------------------------------------------------

def _event(second: int, **fields) -> TradingEvent:
    values = dict(event_type=EventType.ORDER_SUBMITTED,
                  timestamp=dt.datetime(2026, 12, 8, 15, 0, 0, 123456) + dt.timedelta(seconds=second),
                  strategy_name='strategy-a', conid=X.conid, symbol='SIMX', action='SELL', quantity=40.0, price=10.0,
                  order_id=7 + second, metadata={'list': [1, 2.5, None, True], 'nested': {'key': 'value'}})
    values.update(fields)
    return TradingEvent(**values)


def test_the_memory_event_table_does_to_a_row_what_the_duckdb_table_does(tmp_path):
    """Tier 1 puts ``MemoryEvents`` where the real ``EventStore`` stands. The same writes and
    the same reads against both, compared row for row and error for error."""
    path = str(tmp_path / 'events.duckdb')
    real, memory = EventStore(path), MemoryEvents(path)
    assert memory.duckdb_path == real.duckdb_path           # the tracker puts its journal beside it
    utc = dt.timezone.utc
    writes = [
        _event(0),
        _event(1, timestamp=dt.datetime(2026, 12, 8, 20, 0, 1, tzinfo=utc)),              # aware: the tracker's
        _event(2, timestamp=dt.datetime(2026, 12, 8, 12, 0, 2, tzinfo=dt.timezone(dt.timedelta(hours=-5)))),
        _event(3, metadata={}),
        _event(4, metadata=None),
        _event(5, quantity=40, price=10, conid=True),                                     # ints into DOUBLE / INTEGER
        _event(6, metadata={'quantity': Decimal('1.5')}),                                 # not JSON: refused
        _event(7, conid=2 ** 31),                                                         # not 32 bits: refused
        _event(8, strategy_name=None),                                                    # NOT NULL: refused
        _event(9, event_type='ORDER_FILLED'),                                             # a bare string: refused
        _event(10, conid=None, order_id=None, quantity=None, symbol=None),
        _event(11, quantity=float('inf'), price=float('inf')),
        _event(12, order_id=19.0),
        _event(13, timestamp=dt.date(2026, 12, 9)),
        _event(14, event_type=EventType.ORDER_FILLED, strategy_name='strategy-b', order_id=7),
        _event(15, event_type=EventType.RISK_GATE_REJECTED, order_id=7),
    ]

    def outcome(store, write):
        try:
            return ('ok', write())
        except Exception as error:                              # noqa: BLE001 - the kind of error is what is compared
            return (type(error).__name__, None)

    for event in writes:
        assert outcome(real, lambda: real.append(event)) == outcome(memory, lambda: memory.append(event)), event
    refused = [outcome(memory, lambda event=event: memory.append(event))[0] for event in writes[6:10]]
    assert refused == ['TypeError', 'ConversionException', 'ConstraintException', 'AttributeError']
    for identity, event in (('once', _event(20)), ('once', _event(21)), ('twice', _event(22))):
        assert real.append_once(event, identity) == memory.append_once(event, identity)
    assert memory.append_once(_event(23), 'once') is False

    def rows(events) -> list:
        return [dataclasses.asdict(event) for event in events]

    everything = rows(memory.query_all(100))
    assert rows(real.query_all(100)) == everything and len(everything) == 14
    # ... to the type: 40 came back 40.0 from both, True came back 1, a date came back its midnight.
    assert [repr(row) for row in rows(real.query_all(100))] == [repr(row) for row in everything]
    assert sorted(row['id'] for row in everything) == list(range(1, 15))    # a refused write takes no id
    stamps = [row['timestamp'] for row in everything]
    assert stamps == sorted(stamps, reverse=True) and all(stamp.tzinfo is None for stamp in stamps)
    by_order = {row['order_id']: row for row in everything}
    assert by_order[8]['timestamp'] == dt.datetime(2026, 12, 8, 20, 0, 1, tzinfo=utc).astimezone().replace(tzinfo=None)
    assert by_order[11] == dict(by_order[11], metadata=None)                # JSON null comes back None
    assert (type(by_order[12]['quantity']), type(by_order[12]['conid'])) == (float, int)
    assert by_order[19]['order_id'] == 19 and type(by_order[19]['order_id']) is int
    assert rows(real.query_all(3)) == rows(memory.query_all(3)) == everything[:3]

    noon = dt.datetime(2026, 12, 8, 15, 0, 4, 123456)
    for since in (noon, noon + dt.timedelta(microseconds=1), dt.datetime(2026, 12, 8, 20, 0, 1, tzinfo=utc),
                  dt.datetime(2020, 1, 1), dt.datetime(2030, 1, 1)):
        for kind in (None, EventType.ORDER_SUBMITTED, EventType.ORDER_FILLED):
            assert rows(real.query_since(since, kind)) == rows(memory.query_since(since, kind)), (since, kind)
            for strategy in (None, 'strategy-a', 'strategy-b'):
                assert real.count_since(since, kind, strategy) == memory.count_since(since, kind, strategy)
    assert len(memory.query_since(noon)) == len(memory.query_since(noon + dt.timedelta(microseconds=1))) + 1
    for ids, since in (([7, 19, 12], None), ([7], noon), ([], None), ([0, None, 7], None), ([999], None)):
        assert rows(real.query_by_order_ids(ids, since)) == rows(memory.query_by_order_ids(ids, since)), ids
    assert [row['event_type'] for row in rows(memory.query_by_order_ids([7]))] == [
        EventType.ORDER_SUBMITTED, EventType.ORDER_FILLED]         # a risk-gate event is not an order event

    # A row read back is a new object every time: nothing a reader does reaches the table.
    first = memory.query_all(1)[0]
    first.metadata['spoiled'] = True
    first.quantity = -1.0
    assert rows(memory.query_all(1)) == everything[:1]
    with pytest.raises(AttributeError):
        memory.realized_pnl_by_strategy                     # what is not modelled is not guessed


_TIME_BASIS = '''
import datetime as dt, json, os, tempfile
import execution_model.runtime as fakes
from trader.data.event_store import EventStore, EventType, TradingEvent

utc = dt.timezone.utc
stamps = [dt.datetime(2026, 12, 8, 20, 0, 1, tzinfo=utc),                                       # a winter instant
          dt.datetime(2026, 12, 8, 12, 0, 2, tzinfo=dt.timezone(dt.timedelta(hours=-5))),      # in a zone of its own
          dt.datetime(2026, 12, 8, 15, 0, 3),                                                   # naive
          dt.datetime(2026, 7, 1, 12, 0, 4, tzinfo=utc)]                                        # a summer instant
with tempfile.TemporaryDirectory() as directory:
    path = os.path.join(directory, 'events.duckdb')
    real, memory = EventStore(path), fakes.MemoryEvents(path)
    for number, stamp in enumerate(stamps):
        event = TradingEvent(event_type=EventType.ORDER_SUBMITTED, timestamp=stamp, strategy_name='s', conid=1,
                             symbol='X', action='BUY', quantity=1.0, price=1.0, order_id=number + 1, metadata={})
        real.append(event)
        memory.append(event)

    def read(store):
        return [event.timestamp.isoformat() for event in sorted(store.query_all(100), key=lambda e: e.order_id)]

    since = dt.datetime(2026, 12, 8, 19, 0, tzinfo=utc)
    print(json.dumps({'real': read(real), 'memory': read(memory), 'real_since': len(real.query_since(since)),
                      'memory_since': len(memory.query_since(since))}))
'''


def test_the_memory_event_table_keeps_the_time_basis_of_the_duckdb_table_in_another_zone(tmp_path):
    """The comparison above runs in whatever zone the machine is in, and in UTC the local
    wall time of an instant IS its UTC wall time: a table that kept aware instants as UTC
    would pass there. So the time basis is compared once more in a process of its own, in
    a zone with an offset and with daylight saving, whatever the machine's is."""
    environment = dict(os.environ, PYTHONPATH=os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)]),
                       PYTHONDONTWRITEBYTECODE='1', HOME=str(tmp_path), TZ='America/New_York')
    done = subprocess.run([sys.executable, '-c', _TIME_BASIS], cwd=REPOSITORY, env=environment, capture_output=True,
                          text=True, timeout=300)
    assert done.returncode == 0, done.stderr[-4000:]
    report = json.loads(done.stdout.strip().splitlines()[-1])
    # 20:00 UTC in December is 15:00 in New York, noon UTC in July is 08:00; the naive one is kept as it is.
    assert report['real'] == ['2026-12-08T15:00:01', '2026-12-08T12:00:02', '2026-12-08T15:00:03',
                              '2026-07-01T08:00:04']
    assert report['memory'] == report['real']
    assert report['memory_since'] == report['real_since'] == 2


# ---------------------------------------------------------------------------
# Proof of determinism, not assumption
# ---------------------------------------------------------------------------

# Re-recording is a reviewed act: these change when production puts something else on the
# wire for this script, or when the gateway answers it differently.
#
# Taken again on 2026-12-15 on the trunk as of fast-batch-17. It was 327 lines and 226.15 s.
# What went, message by message against the transcript of the tree before: three quote
# snapshots (a market-data type, a request, four prices, a size and the end of the snapshot,
# each: 24 lines) and the tenth of a second each waited for, and nothing else. They are the
# quotes the three reductions of the script used to ask for before they were placed (m1, m4
# and m6): a reduction waits for no quote since D41 (BUG-66). Every answer, every row of the
# journal and every row of the audit trail is what it was, under order numbers that are lower
# by one for every quote that was not asked for before them (ib_async numbers its requests
# and its orders from one counter).
#
# Taken again on 2026-12-16 on the trunk as of fast-batch-25. It was 303 lines. What came, and nothing else:
# three lines, one before the first price of each of the three quotes the script still asks for (its three
# openings), in which the simulated gateway now says the type of the data, LIVE, as IBKR does and as the order
# path asks of a quote an opening is sized or valued on (D60, owner decision 7). Without those three lines the
# transcript is the one that was pinned, to the digest: the test holds that too.
PINNED_TRANSCRIPT = (306, '3495ecc383704b8351dee8596dfcae928bbf592b1b32bc6243d8facc76ecd519')
AS_IT_WAS_ON_FAST_BATCH_17 = (303, 'b80eb7c517d06fe934ed7d6b19f3304a0a2d41366bd6c91ac853d1eb7e027118')


def _scripted_world(events: str) -> tuple:
    """A world's life with something of everything that keeps time in it: orders on both
    paths, a bracket, a standalone stop, a fill, a drop and its reconnect, a restart, a
    cancel-all, a minute of pulses; then a slow broker (a late cancel confirmation, a late
    position report, a late acknowledgement), a margin preview that never comes, a second
    instrument, a gateway restart with five seconds of refused dials, and two and a half
    more minutes."""
    answers = {}
    with World(positions={X: 100}, events=events) as instance:
        gateway = instance.gateway
        answers['m1'] = market(instance, 'SELL', 40, 'm1').is_success()
        gateway.fill(gateway.live_orders()[0])
        instance.settle()
        instance.arrive()
        bracket = {'order_type': 'LIMIT', 'limit_price': 9.0, 'exit_type': 'BRACKET', 'take_profit_price': 12.0,
                   'stop_loss_price': 8.0}
        answers['m2'] = instance.request('place_expressive_order', contract(), 'BUY', 100, bracket,
                                         client_intent_id='m2').is_success()
        instance.arrive()
        answers['m3'] = instance.request('place_standalone_order', contract(), 'SELL', 60, 'STP', aux_price=9.0,
                                         client_intent_id='m3').is_success()
        gateway.drop()
        instance.advance(3.0)
        answers['m4'] = limit(instance, 'SELL', 10, 10.5, 'm4').is_success()
        instance.restart()
        answers['cancel-all'] = instance.request('cancel_all').is_success()
        instance.advance(61.0)

        gateway.disposition = CANCEL_LATE
        answers['m5'] = instance.request('place_standalone_order', contract(), 'SELL', 60, 'STP', aux_price=9.0,
                                         client_intent_id='m5').is_success()
        instance.arrive()
        answers['m6'] = market(instance, 'SELL', 60, 'm6').is_success()        # displaces its own stop: 0.3 s
        gateway.disposition = POSITION_LATE
        for order in [order for order in gateway.live_orders() if gateway.fillable(order) > 0]:
            gateway.fill(order)
        instance.advance(1.0)
        gateway.what_if = 'silent'
        answers['m7'] = market(instance, 'BUY', 10, 'm7', Y).is_success()      # ten seconds, and a refusal
        gateway.what_if = 'ok'
        gateway.disposition = ACK_LATE
        answers['m8'] = limit(instance, 'BUY', 10, 19.0, 'm8', Y).is_success()
        gateway.restart(down_for=5.0)
        instance.advance(150.0)
        answers['m9'] = market(instance, 'BUY', 10, 'm9', Y).is_success()
        instance.settle()

        journal = {intent: status(instance, intent) for intent in answers if intent != 'cancel-all'}
        audit = sorted((event.event_type.value, event.order_id, event.action, event.quantity)
                       for event in instance.trader.event_store.query_since(
                           dt.datetime.combine(dt.date.today(), dt.time.min)))
        assert instance.take_swallowed() == []
        return gateway.transcript_lines(), answers, journal, audit, instance.loop.elapsed()


def test_the_same_script_gives_the_same_world_in_every_run_and_with_either_event_store():
    """Every message in both directions with its virtual time, every answer, the journal
    and the audit trail: twice in one process, with the in-memory and the DuckDB event
    store, and against a recorded digest (so also across processes and ``PYTHONHASHSEED``
    values). This is the test that found a wall clock inside a library (reactivex's
    scheduler): the second pulse of two runs fell seven microseconds apart."""
    first, second, on_duckdb = _scripted_world('memory'), _scripted_world('memory'), _scripted_world('duckdb')
    assert first == second
    assert first == on_duckdb
    lines, answers, journal, audit, elapsed = first
    assert answers == {name: name != 'm7' for name in answers} and len(answers) == 10
    assert journal == dict({f'm{number}': 'SUBMITTED' for number in range(1, 10)}, m7='REJECTED')
    assert len(audit) == 18 and elapsed == pytest.approx(225.85)
    digest = hashlib.sha256('\n'.join(lines).encode()).hexdigest()
    assert (len(lines), digest) == PINNED_TRANSCRIPT
    untyped = [line for line in lines if ' MARKET_DATA_TYPE ' not in line]
    assert (len(untyped), hashlib.sha256('\n'.join(untyped).encode()).hexdigest()) == AS_IT_WAS_ON_FAST_BATCH_17


# ---------------------------------------------------------------------------
# What a world costs
# ---------------------------------------------------------------------------

# REAL seconds, the best of several runs, recorded 2026-12-10 on the development machine
# (an Apple M-series laptop, shared with other work at the time). Re-recording is a reviewed
# act. A world that costs five times this has regressed: tier 1 is some six hundred worlds.
RECORDED_COST = {
    'boot and close, memory events': 0.045,
    'boot and close, DuckDB events': 0.062,
    'caller step, memory events': 0.013,
    'caller step, DuckDB events': 0.034,
}
REGRESSION = 5.0


def regressions(measured: dict, recorded: dict = RECORDED_COST, factor: float = REGRESSION) -> list:
    """What costs ``factor`` times its recorded cost or more, in words."""
    assert set(measured) == set(recorded), 'every recorded cost is measured, and nothing else'
    return [f'{name}: {measured[name] * 1e3:.1f} ms, {measured[name] / recorded[name]:.1f}x the recorded '
            f'{recorded[name] * 1e3:.1f} ms' for name in recorded if measured[name] >= factor * recorded[name]]


def _best(sample, budget: float, attempts: int = 12) -> float:
    """The cheapest of up to ``attempts`` samples; it stops at the first one inside ``budget``.
    A cost is what the code needs, not what a busy machine made of one run."""
    best = float('inf')
    for _ in range(attempts):
        best = min(best, sample())
        if best < budget:
            break
    return best


def _boot_and_close(events: str) -> float:
    started = time.perf_counter()
    World(positions={X: 100}, events=events).close()
    return time.perf_counter() - started


def _caller_step(events: str) -> float:
    """The mean of twenty caller steps in one world: ten direct exits and ten resting limit
    entries through the approve path, each a caller's gap after the one before."""
    with World(positions={X: 100}, events=events) as instance:
        assert market(instance, 'SELL', 1, 'warm').is_success()
        started = time.perf_counter()
        for step in range(10):
            instance.arrive()
            assert market(instance, 'SELL', 1, f's{step}').is_success()
            instance.arrive()
            assert instance.request('place_expressive_order', contract(), 'BUY', 1,
                                    {'order_type': 'LIMIT', 'limit_price': 9.0},
                                    client_intent_id=f'b{step}').is_success()
        return (time.perf_counter() - started) / 20


def test_what_a_world_costs_is_recorded_and_a_fivefold_regression_fails():
    World(positions={X: 100}, events='duckdb').close()      # the first world of a process pays for its imports
    samples = {
        'boot and close, memory events': lambda: _boot_and_close('memory'),
        'boot and close, DuckDB events': lambda: _boot_and_close('duckdb'),
        'caller step, memory events': lambda: _caller_step('memory'),
        'caller step, DuckDB events': lambda: _caller_step('duckdb'),
    }
    measured = {name: _best(sample, REGRESSION * RECORDED_COST[name]) for name, sample in samples.items()}
    print('\n'.join(f'{name}: {cost * 1e3:.1f} ms (recorded {RECORDED_COST[name] * 1e3:.1f} ms)'
                    for name, cost in measured.items()))
    assert regressions(measured) == []


def test_the_cost_check_itself_fails_at_five_times_and_not_below():
    assert regressions(dict(RECORDED_COST)) == []
    just_under = {name: cost * 4.99 for name, cost in RECORDED_COST.items()}
    assert regressions(just_under) == []
    for name in RECORDED_COST:
        slow = dict(RECORDED_COST, **{name: RECORDED_COST[name] * 5.0})
        [said] = regressions(slow)
        assert said.startswith(f'{name}: ') and '5.0x the recorded' in said
    with pytest.raises(AssertionError, match='every recorded cost is measured'):
        regressions({'boot and close, memory events': 0.01})
    assert _best(iter([0.9, 0.8, 0.1, 0.05]).__next__, budget=0.2) == 0.1          # stops at the first inside
    assert _best(iter([0.9, 0.8, 0.7]).__next__, budget=0.2, attempts=3) == 0.7    # or reports the best it saw


# ---------------------------------------------------------------------------
# The head start a flush gives the tracker's threads
# ---------------------------------------------------------------------------

def test_the_head_start_is_the_five_milliseconds_production_sleeps_and_looks_at_what_production_looks_at():
    """``World.flush`` gives the tracker's threads a head start before it asks production's
    flush: for as long as production's flush sleeps between two looks, looking at the two
    things production's flush looks at. Both are read off production's own source, so a
    change there fails here and not as a slower suite."""
    source = inspect.getsource(OrderLifecycleTracker.flush)
    assert 'time.sleep(.005)' in source and World.FLUSH_HEAD_START == 0.005
    assert 'self._queue.unfinished_tasks == 0 and not self._pending_outbox()' in source
    assert "'pending': self._queue.unfinished_tasks" in inspect.getsource(OrderLifecycleTracker)
    looked = inspect.getsource(World._head_start)
    assert "tracker.health['pending'] or tracker._pending_outbox()" in looked
    assert 0 < World.FLUSH_LOOK < World.FLUSH_HEAD_START / 10


def test_a_head_start_decides_nothing_and_production_s_flush_is_still_asked_once(world):
    """Whatever the head start saw, production's flush is asked, once, with the world's
    patience, and it alone says whether the tracker has drained. A head start that sees
    work which never ends gives up after its five milliseconds of real time and hands over."""
    tracker, driver = world.trader.order_tracker, threading.current_thread()
    asked, looks = [], []

    def recorded(timeout=5.0):
        asked.append(timeout)
        return OrderLifecycleTracker.flush(tracker, timeout)

    def pending():
        if threading.current_thread() is not driver:        # the tracker's own delivery thread asks this too
            return OrderLifecycleTracker._pending_outbox(tracker)
        looks.append(time.perf_counter())
        return True
    tracker.flush = recorded
    try:
        world.flush()                                       # nothing is pending: one look, and the flush
        assert asked == [World.THREAD_PATIENCE]
        # Work that never ends: the head start runs out, and production's flush is asked all the same.
        tracker._pending_outbox = pending
        try:
            began = time.perf_counter()
            with pytest.raises(TrackerStalled, match='after 0.02s'):
                world.flush(0.02)
            assert asked == [World.THREAD_PATIENCE, 0.02]
            # Both waits were waited out, in real time: the head start's, then production's own.
            assert time.perf_counter() - began >= World.FLUSH_HEAD_START + 0.02
            assert len(looks) >= 2                          # the head start looked, and so did production's flush
        finally:
            del tracker._pending_outbox
        world.flush()
        assert asked == [World.THREAD_PATIENCE, 0.02, World.THREAD_PATIENCE]
    finally:
        del tracker.flush


def test_a_flush_after_a_head_start_that_saw_the_work_end_does_not_sleep(world, monkeypatch):
    """What the head start is for: when the tracker's threads finish inside it, production's
    flush finds nothing pending at its first look and does not sleep its five milliseconds.
    (The work is made to end on the third look, so that the head start is seen to wait.)"""
    from trader.trading import order_lifecycle
    tracker, driver, slept, looks = world.trader.order_tracker, threading.current_thread(), [], []

    class Counting:
        """``order_lifecycle``'s clock, with the sleeps of the driver thread counted."""
        def __getattr__(self, name):
            return getattr(time, name)

        def sleep(self, seconds):
            if threading.current_thread() is driver:
                slept.append(seconds)
            time.sleep(seconds)

    def pending():
        if threading.current_thread() is not driver:        # the tracker's own delivery thread asks this too
            return OrderLifecycleTracker._pending_outbox(tracker)
        looks.append(len(looks))
        return len(looks) < 3
    monkeypatch.setattr(order_lifecycle, 'time', Counting())
    # (A head start long enough that a busy machine cannot make it run out between two looks.)
    monkeypatch.setattr(World, 'FLUSH_HEAD_START', 30.0)
    tracker._pending_outbox = pending
    try:
        world.flush()
    finally:
        del tracker._pending_outbox
    assert looks == [0, 1, 2, 3] and slept == []            # three looks by the head start, one by production's flush
    # Without a head start the same flush sleeps: production looks, finds work, and waits its five milliseconds.
    monkeypatch.setattr(World, 'FLUSH_HEAD_START', 0.0)
    del looks[:]
    tracker._pending_outbox = pending
    try:
        world.flush()
    finally:
        del tracker._pending_outbox
    assert slept == [.005] and looks == [0, 1, 2]           # one look by the head start, then production's two
