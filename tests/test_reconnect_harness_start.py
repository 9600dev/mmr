"""A world of the reconnect harness starts the way a production trader starts.

``tests/reconnect_harness.py`` cannot run ``Trader.connect()`` - that builds
the ZMQ servers, the RPC server, the storage - so it does by hand what that
method does to bring a trader up. Until 2026-12-12 it did one thing
differently, and said so: it made the trader's FIRST connection with
``IBAIORx.connect_async`` ("the reconnect's own entry"), where production
makes it with the synchronous ``IBAIORx.connect()`` and uses
``connect_async`` only to replace a connection (trading_runtime.py 397, 985).
Both send the same; the difference was thought to be none.

It was this: whatever a reconnect could go by to tell a trader that HAS BEEN
UP from one that has not - a mark the synchronous connect leaves in the
wrapper, the trader's ``last_connect_time`` (written by ``Trader.connect()``,
which no world ran) - was in every production trader at every reconnect it
ever makes, and in no trader of any test. So "no failed attempt is a reason
to come back as somebody else" was asserted, with IB 326 and all, for a
trader no process has ever been: one that answered 326 by taking another
client id ONCE IT HAD BEEN STARTED passed every test of the package
(261 passed) - and a running service that did so, told 326 as the trader of
2026-12-09 was, would have come back under an id none of its orders belong
to (in a probe: started as client 23, refused as 23, let in as 25).

The harness's ``start`` is now ``Trader.connect()``'s own sequence from its
connect on. That is a claim about two pieces of code that nothing ties
together, so it is checked from both sides here:

* what a world DOES - which way in made each of its connections, what its
  trader is left with, which login it refuses, what its trader has heard of
  its own start;
* what PRODUCTION does - read off the source of ``Trader.connect()``, so that
  a change there (one more thing a start leaves behind) fails here until the
  harness leaves it too.

And once with no stand-in for the start at all. A world's start is still a
copy: it leaves the two things named above and not the rest of what
``Trader.connect()`` builds (the gate, the stores, the servers), and a
reconnect could go by any of those as well. So the last test here starts a
trader with ``Trader.connect()`` ITSELF, on the harness that exists for
that (``tests/trader_connect_harness.py``: the real method and everything it
builds, with ib_async's own connect scripted), turns its reconnect away, and
reads who each attempt was made as. What that harness does not have is the
wire; what this one does not have is the real start; a wrong answer has to
get past both.
"""
import ast
import collections
import datetime
import inspect
import textwrap
from types import SimpleNamespace

import backoff._sync
import pytest
from ib_async import IB

from reconnect_harness import CLIENT_ID_IN_USE, LinkWorld, stock
from trader.trading.trading_runtime import AccountNotPinnedError, Trader
from trader_connect_harness import LIVE_ACCOUNT, LIVE_PORT, PAPER_ACCOUNT, PAPER_PORT, Stage

AAPL = stock(265598, 'AAPL')
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')
NVDA = stock(4815747, 'NVDA')
DATA_LOST = 'Connectivity between IB and TWS has been restored - data lost.'


def _a_world(tmp_path, monkeypatch, **who) -> LinkWorld:
    """Not the harness's defaults: client 23 of the gateway at
    ib-gateway:4004, pinned to DU5550001 - long 100 AAPL, short 40 BHP."""
    who = {'account': 'DU5550001', 'client_id': 23, 'host': 'ib-gateway', 'port': 4004, **who}
    world = LinkWorld(tmp_path, monkeypatch, **who)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    return world


# ---------------------------------------------------------------------------------- what a world does

def test_a_worlds_first_connection_is_the_synchronous_connects_and_every_later_one_is_connect_asyncs(
        tmp_path, monkeypatch):
    """PRODUCTION'S SEQUENCE, attempt by attempt. The start; a drop whose
    reconnect is refused, told the client id is in use and hung up on before
    it gets in; a forced reconnect (IB 1101); and a drop whose first setup
    times out on a live socket - where ``connect_async`` is CALLED again and
    makes no connection. Seven attempts reach the gateway: the first was
    made by the synchronous connect, as ``Trader.connect()`` makes it, and
    each of the six after it by ``connect_async``, called by the trader's
    own reconnect loop."""
    world = _a_world(tmp_path, monkeypatch)
    try:
        gateway = world.gateway
        world.start()
        world.publish(NVDA)
        assert gateway.attempt_ways == ['connect'] and world.set_up()

        gateway.connects.extend(['refuse', 'in_use', 'hangup'])
        world.drop()
        world.reconnected()
        gateway.error(1101, DATA_LOST)
        world.reconnected()
        gateway.unanswered['allOpenOrders'] = 1
        world.drop()
        world.reconnected()

        assert gateway.attempt_outcomes == ['ok', 'refuse', 'in_use', 'hangup', 'ok', 'ok', 'ok']
        assert gateway.attempt_ways == ['connect'] + ['connect_async'] * 6
        assert len(gateway.session.asked('allOpenOrders')) == 2, 'the setup was not run again on the live socket'
        me = ('ib-gateway', 4004, 23, ['DU5550001'])
        assert [made for made in world.connections() if made[3]] == [me] * 4
        assert world.set_up() and world.errors == []
    finally:
        world.close()


def test_a_started_world_is_left_with_what_trader_connect_leaves(tmp_path, monkeypatch):
    """``Trader.connect()`` writes down the instant it connected
    (``last_connect_time``, trading_runtime.py 413), and a trader has no
    such instant before: one that has it is one that was started. A world's
    trader has it, set when its start was made; and the status watcher is
    attached once, and still once after a reconnect. (What a reconnect does
    to that instant is production's own doing here as in a service - today
    it leaves it, which is NEW-WP-22-4 in
    tests/test_connected_event_reestablishment.py.)"""
    world = _a_world(tmp_path, monkeypatch)
    try:
        trader = world.trader
        assert not hasattr(trader, 'last_connect_time'), 'a trader that has not started has no such instant'
        assert world.client.farm_ok_listeners == []
        world.start()
        connected_at = getattr(trader, 'last_connect_time', None)
        assert isinstance(connected_at, datetime.datetime), (
            'the trader of a started world does not carry the instant it connected: every production trader does')
        # it is the instant of THIS start (the wall clock's, as production's is): a moment ago, after the
        # process began - not a placeholder
        assert abs(datetime.datetime.now() - connected_at) < datetime.timedelta(minutes=1)
        assert trader.startup_time <= connected_at
        assert world.client.farm_ok_listeners == [trader._on_farm_ok]
        world.drop()
        world.reconnected()
        assert world.set_up() and isinstance(trader.last_connect_time, datetime.datetime)
        assert world.client.farm_ok_listeners == [trader._on_farm_ok]
    finally:
        world.close()


def test_the_wall_clock_a_worlds_trader_reads_runs_on_with_every_other_clock_it_reads(tmp_path):
    """What tells a trader that has been UP from one that has not is, in the
    end, a clock: and a reconnect that goes by it can keep a record of its
    own - "when was this link set up" - read off the wall clock, as the
    trader's two existing records are (``dt.datetime.now()``).

    In a world that clock stood still until 2026-12-12. A trader that had
    answered heartbeats for twenty-six hours on the loop's clock had been up
    for milliseconds by the wall clock; ``up_for`` moved its two records
    back by hand and could not move a third it did not know of. So a
    reconnect loop that took another client id on IB 326 "when the link had
    been up for an hour, by its own note of when it was set up" passed every
    test, the ones of a trader up since the day before among them.

    Now the wall clock as the trader's module and its wrapper's read it runs
    on with the loop's. At first it is the real clock. After twenty-six
    hours of heartbeats it is twenty-six hours ahead of the real one - which
    has not moved - and a record the trader made of it when it connected is
    that old by it. What it hands out is an ordinary ``datetime``, aware
    when asked to be; and when the world is gone, both modules read the real
    clock again."""
    from trader.listeners import ibreactive
    from trader.trading import trading_runtime

    began = datetime.datetime.now()
    nothing, a_moment, an_hour = datetime.timedelta(0), datetime.timedelta(seconds=10), datetime.timedelta(hours=1)
    with pytest.MonkeyPatch.context() as patch:
        world = _a_world(tmp_path, patch)
        try:
            assert trading_runtime.dt is ibreactive.dt is ibreactive.datetime is world.dates
            read = trading_runtime.dt.datetime.now

            def ahead_of_the_real_clock() -> datetime.timedelta:
                return read() - datetime.datetime.now()     # (the real one is read a moment later)

            world.start()
            world.publish(NVDA)
            trader = world.trader
            connected = trader.last_connect_time
            assert type(connected) is datetime.datetime and type(read()) is datetime.datetime
            # at first it IS the real clock, and the trader's two records are of this moment, in order
            assert -a_moment < ahead_of_the_real_clock() <= nothing
            assert began <= trader.startup_time <= connected <= read()

            with world.quietly():
                world.advance(26 * 3600.0)
            assert len(world.gateway.sessions) == 1 and world.probes() == 26 * 120

            a_day_and_two_hours = datetime.timedelta(hours=26)
            assert a_day_and_two_hours - a_moment < ahead_of_the_real_clock() <= a_day_and_two_hours
            assert a_day_and_two_hours <= read() - connected < a_day_and_two_hours + an_hour
            assert datetime.datetime.now() - began < an_hour, 'the real clock ran on as well?'
            aware = ibreactive.dt.datetime.now(datetime.timezone.utc)
            assert aware.tzinfo is datetime.timezone.utc
            assert a_day_and_two_hours - a_moment < aware - datetime.datetime.now(datetime.timezone.utc)
            # everything else of the module is the real thing
            assert trading_runtime.dt.timedelta is datetime.timedelta and ibreactive.dt.timezone is datetime.timezone
        finally:
            world.close()
    assert trading_runtime.dt is datetime and ibreactive.dt is datetime and ibreactive.datetime is datetime


REFUSED_AT_START = [
    pytest.param({}, ['DF_MASTER', 'DU_SIBLING', 'DU_ELDER'],
                 'configured ib_account "DU5550001" is not among IB managed accounts', id='a login without the account'),
    pytest.param({'account': 'U5550001'}, ['F5550001', 'U5550001', 'U5550002'],
                 'trading_mode is "paper" but ib_account "U5550001" looks live', id='a paper trader, a live account'),
    pytest.param({'paper_trading': False}, ['DF_MASTER', 'DU5550001', 'DU_ELDER'],
                 'trading_mode is "live" but ib_account "DU5550001" looks like a paper account',
                 id='a live trader, a paper account'),
]


@pytest.mark.parametrize('who, managed, reason', REFUSED_AT_START)
def test_a_world_does_not_start_where_a_production_trader_refuses_to(tmp_path, monkeypatch, who, managed, reason):
    """A production trader looks at the login as soon as it is connected and
    refuses to run on one that does not manage its account, or whose account
    does not match its trading mode (``_assert_account_pinned``,
    trading_runtime.py 405-411): it closes the connection and is gone. A
    world whose trader connected and carried on there would be a trader
    production cannot be - so the world does what production does."""
    world = _a_world(tmp_path, monkeypatch, **who)
    try:
        world.gateway.managed = list(managed)
        with pytest.raises(AccountNotPinnedError, match=reason):
            world.start()
        assert world.ib.isConnected() is False and world.gateway.live == []
        assert world.gateway.session.closed_by == 'client'
        assert not hasattr(world.trader, 'last_connect_time')
    finally:
        world.close()


def test_a_world_whose_start_is_turned_away_is_the_trader_of_a_restart(tmp_path, monkeypatch):
    """The documented restart: the service is started while the gateway
    still holds the previous process's connection, so its FIRST connection -
    the synchronous one, with a retry of its own - is told IB 326 until the
    gateway lets go. Twice here. Then the trader runs, its link drops, and
    the reconnect is told 326 once more before it is let in: what was seen
    on 2026-12-09, in a trader whose start had already been turned away.

    Five connections, each client 23's, and the two that were let in asked
    for DU5550001's updates. The three attempts of the start were the
    synchronous connect's; the two of the reconnect ``connect_async``'s.

    And what the trader ITSELF heard: nothing of what its start was told -
    in production its watcher of IB's messages is attached when the connect
    has returned (trading_runtime.py 400), not before - and the 326 of the
    reconnect, once."""
    waits = []
    monkeypatch.setattr(backoff._sync, 'time', SimpleNamespace(sleep=waits.append))     # the retry's own sleep
    heard = []
    original = Trader._on_ib_error

    def tapped(self, error):                                # a tap: it alters nothing
        heard.append(error.errorCode)
        return original(self, error)

    monkeypatch.setattr(Trader, '_on_ib_error', tapped)
    world = _a_world(tmp_path, monkeypatch)
    try:
        gateway = world.gateway
        gateway.connects.extend(['in_use', 'in_use'])
        world.start()
        assert len(waits) == 2, 'the start was not retried once for each time it was turned away'
        assert heard == [], 'the trader heard what its own start was told: a production trader is not listening yet'
        assert world.set_up()
        world.publish(NVDA)

        gateway.connects.append('in_use')
        world.drop()
        world.reconnected()

        me = ('ib-gateway', 4004, 23, ['DU5550001'])
        told_in_use = ('ib-gateway', 4004, 23, [])
        assert world.connections() == [told_in_use, told_in_use, me, told_in_use, me]
        assert [session.told for session in gateway.sessions] == [
            [CLIENT_ID_IN_USE], [CLIENT_ID_IN_USE], [], [CLIENT_ID_IN_USE], []]
        assert gateway.attempt_ways == ['connect'] * 3 + ['connect_async'] * 2
        assert heard == [326], 'the trader did not hear what its reconnect was told'
        mine = [('DU5550001', AAPL.conId, 100.0), ('DU5550001', BHP.conId, -40.0)]
        assert sorted((p.account, p.contract.conId, float(p.position)) for p in world.trader.get_positions()) == mine
        assert world.set_up() and gateway.session.streams() == {NVDA.conId: 1}
        assert len(waits) == 2 and world.errors == []
    finally:
        world.close()


# ----------------------------------------------------------------------------- what production does

class _WhatItDoes(ast.NodeVisitor):
    """What a stretch of code does through ``self``, in source order:
    ('call', 'self.a.b') for each call of something reached from ``self``,
    ('set', 'self.a') for each attribute it assigns. Everything else - log
    lines, locals - is left out."""

    def __init__(self, roots=('self',)) -> None:
        self.roots = roots
        self.done = []

    def _dotted(self, node):
        parts = []
        while isinstance(node, ast.Attribute):
            parts.append(node.attr)
            node = node.value
        if parts and isinstance(node, ast.Name) and node.id in self.roots:
            return '.'.join([node.id] + parts[::-1])
        return None

    def visit_Call(self, node):
        name = self._dotted(node.func)
        if name is not None:
            self.done.append(('call', name))
        self.generic_visit(node)

    def visit_Assign(self, node):
        self.visit(node.value)
        for target in node.targets:
            name = self._dotted(target)
            if name is not None:
                self.done.append(('set', name))

    def visit_AugAssign(self, node):
        self.visit(node.value)
        name = self._dotted(node.target)
        if name is not None:
            self.done.append(('set', name))


def _what(statements, roots=('self',)) -> list:
    visitor = _WhatItDoes(roots)
    for statement in statements:
        visitor.visit(statement)
    return visitor.done


def _function(function) -> ast.AST:
    return ast.parse(textwrap.dedent(inspect.getsource(function))).body[0]


def _methods_of_the_trader() -> dict:
    """name -> the syntax tree of each method ``Trader`` defines."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(Trader)))
    return {node.name: node for node in tree.body[0].body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}


# From its connect to the instant it writes down, in the order it does them
# (trading_runtime.py 397-413): the connect; the status watcher; the login's
# accounts; the refusal to run on a login that does not manage this one (and
# the disconnect that goes with a refusal); the instant.
FROM_ITS_CONNECT_ON = [('call', 'self.client.connect'),
                       ('call', 'self._watch_ib_status'),
                       ('call', 'self.client.ib.managedAccounts'),
                       ('call', 'self._assert_account_pinned'),
                       ('call', 'self.client.ib.disconnect'),
                       ('set', 'self.last_connect_time')]


def test_from_its_connect_on_a_worlds_start_does_what_trader_connect_does_in_that_order():
    """Read off the two sources. ``Trader.connect()``, from the statement
    that connects to the one that writes the instant down, does six things
    through ``self``; ``LinkWorld.start`` does the same six through its
    trader, in the same order, and beside them only what belongs to the
    harness (the collector, letting the first setup finish).

    When this fails because ``Trader.connect()`` has changed - one more
    thing done or left behind between its connect and its servers - the
    harness's ``start`` must do it too before this list is brought up to
    date: a trader of the tests that lacks something every production
    trader has is how a wrong reconnect came to pass every test here."""
    body = next(node for node in _function(Trader.connect).body if isinstance(node, ast.Try)).body
    done = [_what([statement]) for statement in body]
    first = next(index for index, what in enumerate(done) if ('call', 'self.client.connect') in what)
    last = next(index for index, what in enumerate(done) if ('set', 'self.last_connect_time') in what)
    production = [step for what in done[first:last + 1] for step in what]
    assert production == FROM_ITS_CONNECT_ON, (
        'Trader.connect() no longer does, from its connect to the instant it writes down, what '
        'tests/reconnect_harness.py LinkWorld.start() does in its place')

    start = _what(_function(LinkWorld.start).body, roots=('self', 'trader'))
    # the world's trader is ``trader`` there, its wrapper ``self.client``; and the last thing is the harness's own
    as_the_trader = [(kind, name.replace('trader.', 'self.', 1) if name.startswith('trader.') else name)
                     for kind, name in start]
    assert as_the_trader == FROM_ITS_CONNECT_ON + [('call', 'self.settle')]


def test_in_production_the_synchronous_connect_is_made_once_by_the_start_and_connect_async_only_replaces_it():
    """The fact the harness's start rests on, read off the source: of all
    the methods of ``Trader``, ``connect`` alone calls the wrapper's
    synchronous ``connect``, and ``disconnected_event`` (the reconnect loop)
    alone calls its ``connect_async``. A second caller of either way in - a
    start that connects asynchronously, a reconnect that goes through the
    synchronous connect - is a sequence no world of the harness makes."""
    callers = {'self.client.connect': [], 'self.client.connect_async': []}
    for name, method in _methods_of_the_trader().items():
        done = _what(method.body)
        for way_in in callers:
            if ('call', way_in) in done:
                callers[way_in].append(name)
    assert callers == {'self.client.connect': ['connect'], 'self.client.connect_async': ['disconnected_event']}


# --------------------------------------------------- with no stand-in: Trader.connect() itself starts it

def _the_first_setup_is_done(trader) -> bool:
    return trader.scheduler is not None and getattr(trader, '_positions_synced_ib', None) is trader.client.ib


# (mode of the trader.yaml, the account and the port that mode means, what the login manages)
STARTED_BY_TRADER_CONNECT = [
    pytest.param('paper', PAPER_ACCOUNT, PAPER_PORT, ('DF7001', 'DU222', PAPER_ACCOUNT, 'DU333'), id='a paper trader'),
    pytest.param('live', LIVE_ACCOUNT, LIVE_PORT, ('F7001', 'U222', LIVE_ACCOUNT, 'U333'), id='a live trader'),
]
UP_FOR = [pytest.param(datetime.timedelta(0), id='started a moment ago'),
          pytest.param(datetime.timedelta(hours=26), id='up since the day before')]
# How the start itself went: let in at once - or refused five times running, which is what a stack that
# comes up before its gateway meets. The wrapper's synchronous connect makes five tries of its own; when
# the fifth is refused too, ``Trader.connect()`` ITSELF starts again (its own retry: a new wrapper, the
# same configuration) and the sixth try gets in. A trader whose start needed that is an ordinary
# production trader, and "this one came up the hard way" is one more thing a reconnect could go by.
HOW_THE_START_WENT = [pytest.param(0, id='let in at once'),
                      pytest.param(5, id='refused five times: Trader.connect() itself starts again')]


@pytest.mark.parametrize('refused_at_the_start', HOW_THE_START_WENT)
@pytest.mark.parametrize('up_for', UP_FOR)
@pytest.mark.parametrize('mode, account, port, managed', STARTED_BY_TRADER_CONNECT)
def test_a_trader_that_trader_connect_itself_started_is_the_same_client_when_its_reconnect_is_turned_away(
        tmp_path, monkeypatch, mode, account, port, managed, up_for, refused_at_the_start):
    """The real start: ``Trader.connect()`` from a trader.yaml, with all it
    builds and leaves - the risk gate, the stores, the executioner, the
    servers (recorded), ``last_connect_time`` - on the real ``IBAIORx``. Only
    ib_async's own ``connect`` / ``connectAsync`` are scripted, and here each
    call of them is written down first: where to, as which client, for
    which account, read-only or not.

    The socket closes. The reconnect loop's attempts are answered as a
    gateway that still holds the dead connection answers them - IB 326 on
    the error event and then the connect fails with it, twice - then
    refused once, then told 326 again, and the fifth is let in. Six calls in
    all: the synchronous one of the start and five ``connectAsync``, every
    one of them to the trader's gateway, as client 905, for the trader's
    account, with its orders.

    For a paper trader and a live one, each on a login that lists its
    account third of four; for one that connected a moment ago and one
    whose records say it has been up since the day before; and for one
    whose start was let in at once and one whose start was refused five
    times - so that the wrapper gave up and ``Trader.connect()`` itself
    began again - before the sixth try got in: six synchronous calls then,
    each of them as client 905 as well."""
    waits = []
    monkeypatch.setattr(backoff._sync, 'time', SimpleNamespace(sleep=waits.append))     # the retries' own sleeps
    stage = Stage(tmp_path, monkeypatch)
    try:
        stage.gateway.positions = ((managed[0], 265598, 'AAPL', '9000', 171.4), (managed[1], 4391, 'AMD', '-310', 160.02),
                                   (account, 4391, 'AMD', '140', 162.37), (account, 265598, 'AAPL', '-40', 344.17))
        stage.shorten_runtime_sleeps()                      # the backoff's waits; nothing here is about their length
        connect, connect_async = IB.connect, IB.connectAsync        # the stage's: an IB object driven to API-ready
        made, to_come = [], collections.deque()
        starts_refused = collections.deque(['refuse'] * refused_at_the_start)

        def asked_for(way, asked) -> tuple:
            return (way, asked['host'], asked['port'], asked['clientId'], asked['account'], asked['readonly'])

        def recorded_connect(ib, **asked):
            made.append(asked_for('connect', asked))
            if starts_refused:
                starts_refused.popleft()
                raise ConnectionRefusedError(61, 'Connect call failed')
            return connect(ib, **asked)

        async def recorded_connect_async(ib, **asked):
            made.append(asked_for('connectAsync', asked))
            how = to_come.popleft() if to_come else 'ok'
            if how == 'in_use':
                # as ib_async reports IB's refusal: on the error event, and then the connect fails with it
                ib.errorEvent.emit(-1, *CLIENT_ID_IN_USE, None)
                raise ConnectionError('Error {}: {}'.format(*CLIENT_ID_IN_USE))
            if how == 'refuse':
                raise ConnectionRefusedError(61, 'Connect call failed')
            return await connect_async(ib, **asked)

        monkeypatch.setattr(IB, 'connect', recorded_connect)
        monkeypatch.setattr(IB, 'connectAsync', recorded_connect_async)

        trader = stage.build(mode=mode, managed=managed)
        trader.connect()
        assert stage.settle(lambda: _the_first_setup_is_done(trader)), 'the first setup did not finish'
        me = ('127.0.0.1', port, 905, account, False)
        assert made == [('connect',) + me] * (refused_at_the_start + 1)
        # (a wrapper makes five tries, so four waits: the fifth wait is Trader.connect()'s own, before it began again)
        assert len(waits) == refused_at_the_start and not starts_refused
        # what only a real start leaves behind is all there - a reconnect may go by any of it
        assert isinstance(trader.last_connect_time, datetime.datetime) and trader.risk_gate is not None
        assert trader.executioner.trader is trader and stage.endpoint('RPCServer') is trader.zmq_rpc_server
        assert trader.paper_trading is (mode == 'paper') and trader.client.ib.managedAccounts() == list(managed)
        trader.startup_time -= up_for
        trader.last_connect_time -= up_for

        first = trader.client.ib
        to_come.extend(['in_use', 'in_use', 'refuse', 'in_use'])
        first.client.conn.connection_lost(None)             # the peer closes the socket
        assert stage.settle(lambda: stage.gateway.connections == 2 and trader.client.ib.isConnected()
                            and not trader._reconnecting and _the_first_setup_is_done(trader), timeout=10.0), (
            f'the trader did not come back: {made}')

        assert made == [('connect',) + me] * (refused_at_the_start + 1) + [('connectAsync',) + me] * 5
        assert not to_come and trader.client.ib is not first
        assert (trader.client.ib_server_address, trader.client.ib_server_port, trader.client.ib_client_id,
                trader.client.ib_account, trader.client.read_only) == me
        mine = sorted((account, con_id, float(quantity)) for holder, con_id, _symbol, quantity, _cost
                      in stage.gateway.positions if holder == account)
        assert sorted((p.account, p.contract.conId, float(p.position)) for p in trader.get_positions()) == mine
        assert stage.unhandled == []
    finally:
        stage.close()
