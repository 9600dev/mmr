"""The world of the execution model (``tests/execution_model/world.py`` and ``runtime.py``):
the production trader_service booted on the simulated gateway.

What these tests hold the world to:

* it BOOTS BY CALLING PRODUCTION: ``Trader.connect()`` starts a process and
  ``Trader.shutdown()`` ends one. The harness builds none of what ``connect()`` builds,
  and ``trader_service.main()`` does nothing to a Trader that the world does not do;
* what is replaced is exactly what ``runtime.REPLACED`` declares, and all of it is put back;
* no ZMQ socket exists; requests still go through production's RPC dispatch and codec;
* the limits and the trading filter are production's loaders reading the world's files;
* an order goes end to end; a dropped socket is healed by production's reconnect loop;
* while a World exists nothing reaches the operator's files, the network or another process;
* nothing fails silently: what the code under test swallowed fails the world unless taken;
* time is the world's: production's waits keep their values and cost nothing;
* the boot interleaving is a parameter, and finding FN-T reproduces with it;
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
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time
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
from ib_async import IB, Contract
from ib_async.client import Client

from execution_model import runtime as fakes
from execution_model import vloop, world as world_module
from execution_model.gateway import ACK_LATE, CANCEL_HELD, CANCEL_LATE, POSITION_LATE, X, Y
from execution_model.runtime import (
    CLOCK_READS, CLOCKED, DEFERRED, ENVIRONMENT, REPLACED, SENTRY, WORLD_MODULES, AbsentStrategyService,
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
            'new_ib', 'journal', 'tracker flush', 'eventkit logger', 'duckdb.connect', 'logging', 'environment',
            'databases', 'request locks', 'current', 'armed'}
        assert during['config directory'] == instance.config_dir
        assert during['environment'] == {'TRADER_CONFIG': str(instance.config_dir / 'trader.yaml'),
                                         'MMR_APPROVER_KEY': None, 'MMR_LINK_RECONNECT_PROBES': None,
                                         'MMR_ROOT': None, 'MMR_ALLOW_HOST_DB': None}
        assert during['pacing'] == 0 and during['logging'] == logging.CRITICAL
        assert market(instance, 'SELL', 40, 'm1').is_success()
        instance.gateway.drop()
        instance.advance(3.0)
        instance.restart()
    assert _replaceable() == before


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
    # It was shut down in the middle of its start-up sync: the connect handler's task failed
    # on the closed socket and nobody retrieves that. Production would only log it; here it
    # is on the record, and this test answers for it.
    #
    # WHICH of two failures it is belongs to the machine. connect() runs the loop itself, and
    # when it returns the handler is waiting for a worker thread (the tracker flush after the
    # execution replay). If that thread's answer reached the loop before connect() returned,
    # the handler had already asked for the positions and the request died with the socket;
    # if not, it asked after the socket was closed. That is a race between two real threads
    # (the one thing the virtual loop does not hide), and it is over before a boot that
    # succeeds is looked at: the world settles first. Only a process ended right here shows it.
    gc.collect()
    [left] = world.take_swallowed()
    assert left.source == 'loop'
    assert left.error in ('ConnectionError: Socket disconnect', 'ConnectionError: Not connected')
    assert 'connected_event' in left.trace and 'subscribe_positions' in left.trace
    world.boot()                                            # the world goes on with a process that does
    assert market(world, 'SELL', 10, 'm1').is_success()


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
        assert loads == [((), {}, str(file))]                   # no path handed over: the world's TRADER_CONFIG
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
        assert instance.loop.elapsed() == pytest.approx(0.1)        # production's own waits; nothing else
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
    elif how == 'duckdb':
        duckdb.connect(str(target), read_only=True).close()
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
        'rename into', 'copy into', 'glob', 'sqlite', 'duckdb', 'symlink', 'relative', 'another case']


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
    with pytest.raises(WorldFault) as fault:
        instance.close()
    assert str(fault.value).count('operator-files') == 2


def test_a_world_may_not_use_the_network_or_start_a_process(tmp_path):
    """The loop's ``create_connection`` is the one way out that is replaced; anything else
    that dials, listens, resolves a name or starts a process is refused by the sentry. (A
    Unix socket to nowhere stands in for the network here: a refusal that failed would
    reach nothing.)"""
    def with_a_socket(action, name):
        with socket.socket(socket.AF_UNIX) as endpoint:
            getattr(endpoint, action)(str(tmp_path / name))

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
        assert [path.name for path in instance.data_dir.glob('*.sqlite3')] == ['mmr.duckdb.execution.sqlite3']
        assert {'trader.yaml', 'trading_filters.yaml'} <= {path.name for path in instance.config_dir.iterdir()}
    assert not directory.exists()


def test_the_sentry_knows_the_operators_directories_however_they_are_spelt():
    under = SENTRY.under_operator_root
    home = Path('~').expanduser()
    for path in (home / '.config/mmr', home / '.config/mmr/trader.yaml', home / '.local/share/mmr/data/mmr.duckdb',
                 home / '.local/share/mmr/logs', home / '.mmr/data.duckdb', str(home / '.config/mmr/x').encode(),
                 f'file:{home}/.config/mmr/x.sqlite3?mode=ro', home / '.config/../.config/mmr/x'):
        assert under(path), path
    for path in (home / '.config', home / '.config/mmrx/trader.yaml', home / '.local/share', '/tmp/x', ':memory:', '',
                 7, home / '.config/mmr-backup/x'):
        assert not under(path), path
    assert under(container.MMR_CONFIG_DIR) and under(fakes.logging_helper._DEFAULT_LOG_DIR)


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


def test_a_tracker_that_does_not_drain_is_named_not_waited_for_in_silence(world):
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

    assert production_waits(tracker) is True and starved == []         # drained in time: nothing to keep
    tracker._queue.unfinished_tasks += 1                                # an observation its worker is still at
    try:
        assert tracker.flush(0.02) is False and starved == []          # the driver's own flushes raise by name
        tracker._ingest_error = 'the journal cannot be written'
        assert production_waits(tracker) is False and starved == []    # an error on record: the code's
        tracker._ingest_error = ''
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
    # ... and so is what reactivex's schedulers call now.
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
    assert TradeExecutioner.placement_deadline_s() == 23.0
    started = time.perf_counter()
    with World(positions={X: 100}, disposition=CANCEL_HELD) as instance:
        # The one wait a world changes ends only by completing; it is set on the instance,
        # so the class constant (and the placement deadline derived from it) is production's.
        assert instance.trader.executioner._audit_timeout == World.AUDIT_PATIENCE == 120.0
        assert limit(instance, 'SELL', 100, 11.0, 'resting').is_success()
        at = instance.loop.elapsed()
        reply = market(instance, 'SELL', 100, 'close')
        assert instance.loop.elapsed() - at == pytest.approx(8.0 + 0.1)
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

    kinds = {fakes.STAMP, fakes.CALENDAR, fakes.THREAD, fakes.SEAM, fakes.ON_THE_LOOP, fakes.IDLE}
    entries = [entry for functions in CLOCK_READS.values() for entry in functions.values()]
    assert all(count > 0 and kind in kinds and len(why) > 15 for count, kind, why in entries)
    assert (sum(count for count, _kind, _why in entries), len(entries), len(CLOCK_READS)) == (67, 56, 20)
    # Nothing that waits is on the wall clock but the lifecycle tracker's own threads.
    waits = {name for name, functions in CLOCK_READS.items()
             for _count, kind, _why in functions.values() if kind == fakes.THREAD}
    assert waits == {'trader.trading.order_lifecycle'}

    # The construction the list leans on: a module whose ``time`` is replaced reaches the
    # time module through that one name and no other, and does read it.
    for module in CLOCKED:
        reads, time_names, bare = clock_reads(Path(module.__file__).read_text())
        assert time_names == {'time'} and bare == set(), module.__name__
        assert sum(counts['time'] for counts in reads.values()) > 0, module.__name__


def test_the_clock_scan_finds_a_clock_however_it_is_spelt():
    source = '''
import time
import time as _t
from time import monotonic as mono
import datetime as dt
import asyncio
import pandas as pd

STARTED = dt.datetime.now()

class Service:
    async def step(self, loop, when):
        time.sleep(1)
        _t.time()
        deadline = mono() + 5
        clock = time.monotonic
        today = dt.date.today()
        stamp = pd.Timestamp.now(tz='UTC')
        self.ib.sleep(2)
        part = when.time()                  # the time of day of a datetime: not a clock
        await asyncio.sleep(1)              # the event loop's
        return loop.time(), asyncio.get_running_loop().time()

    def quiet(self):
        return time.strftime('%H:%M')

def no_clock(value):
    return value.timestamp()
'''
    reads, time_names, bare = clock_reads(source)
    assert reads == {'<module>': {'time': 0, 'other': 1}, 'Service.step': {'time': 4, 'other': 3},
                     'Service.quiet': {'time': 1, 'other': 0}}
    assert (time_names, bare) == ({'time', '_t'}, {'mono'})
    # Held against the reviewed list: a module is reported function by function ...
    assert unreviewed_clock_reads('some.module', source) == {
        '<module>': (1, 0), 'Service.quiet': (1, 0), 'Service.step': (7, 0)}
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
print(json.dumps({'before': before, 'after': trader_modules(), 'swallowed': took,
                  'operator_roots': list(world_module.fakes.OPERATOR_ROOTS)}))
'''


def test_a_worlds_life_imports_the_reviewed_modules_and_none_of_them_in_mid_life(tmp_path):
    """In a process of its own: importing the world imports every ``trader`` module a
    World's life needs (so none is first imported, and none configures its logger, in the
    middle of a world), and that set is ``runtime.WORLD_MODULES``, the modules the clock
    inventory covers. A module that joins the order path is noticed here.

    The process is given a home directory of its own: importing ``trader`` reads its
    logging configuration from ``~/.config/mmr`` (and creates that directory where there
    is none), and this test does not send a process to the operator's."""
    environment = dict(os.environ, PYTHONPATH=os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)]),
                       PYTHONDONTWRITEBYTECODE='1', HOME=str(tmp_path))
    done = subprocess.run([sys.executable, '-c', _A_LIFE], cwd=REPOSITORY, env=environment, capture_output=True,
                          text=True, timeout=300)
    assert done.returncode == 0, done.stderr[-4000:]
    report = json.loads(done.stdout.strip().splitlines()[-1])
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
    time, the execution replay is still on its way; with half a second, it is over."""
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


def test_finding_fn_t_reproduces_after_a_restart_on_a_database_with_execution_history():
    """FINDING FN-T of the design, as production behaves TODAY. This is the reproduction
    the world owes (the boot interleaving is a parameter, and this is what it decides); the
    finding's pin against the specification, a strict xfail beside the other findings, is
    the pinned-sequences component's. The change that fixes FN-T changes this test.

    After a restart on a database with execution history, if the start-up replay finishes
    before ``connect()`` attaches the event store, the tracker comes up ``replay_required``
    and every open is refused until the 30 s replay retry repairs it. The refusal is
    journaled REJECTED, so asking again with the same intent replays it even after the
    repair. Exits are unaffected. Half a virtual second of ZMQ start-up is enough.
    """
    with _a_database_with_execution_history(zmq_start=0.5) as instance:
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

        # The process connected one second before it was up (two ZMQ servers, half a second
        # each); production's replay retry runs thirty seconds after the connect, and repairs it.
        connected = booted - 1.0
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
        # The second the replay waited for a tracker with no thread yet to do the work ran out
        # by the code's own doing, on any machine: it is not on the record of waits lost to one.
        assert instance.runtime.starved == []


def test_without_the_interleaving_the_same_restart_serves_opens_at_once():
    """The control: the same database, the same restart, ZMQ servers that take no time."""
    with _a_database_with_execution_history(zmq_start=0.0) as instance:
        assert instance.trader.order_tracker.health['healthy'] is True
        assert market(instance, 'BUY', 10, 'open-at-once').is_success()
        assert status(instance, 'open-at-once') == 'SUBMITTED'


# ---------------------------------------------------------------------------
# The boot test: the whole of production's start-up, reconciliation included, with logging on
# ---------------------------------------------------------------------------

def test_the_whole_boot_runs_clean_against_the_gateway_with_the_reconciliation_and_logging_on(caplog):
    """Tiers 1 and 2 skip the report-only reconciliation eight seconds after connect, and
    run with logging off. Here both are on, on the real event store, for a flat account:
    production logs nothing at WARNING or above, the gateway is asked for nothing it does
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
    assert loud == []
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


# ---------------------------------------------------------------------------
# Proof of determinism, not assumption
# ---------------------------------------------------------------------------

# Re-recording is a reviewed act: these change when production puts something else on the
# wire for this script, or when the gateway answers it differently.
PINNED_TRANSCRIPT = (327, '03323c5933abccaa262f32be79f099ffde82f0270a543cf2cf238b7e5e5ebf2c')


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
    assert len(audit) == 18 and elapsed == pytest.approx(226.15)
    digest = hashlib.sha256('\n'.join(lines).encode()).hexdigest()
    assert (len(lines), digest) == PINNED_TRANSCRIPT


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
