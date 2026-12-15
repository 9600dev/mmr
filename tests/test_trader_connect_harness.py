"""The connect harness, held to what it says of itself: a stage is ALONE in its process.

Review of WP-21, 2026-12-11. ``tests/test_service_entrypoints.py::TestTraderService::
test_it_is_started_on_the_file_it_is_given`` failed once, in a run of 109 test files: against the
in-memory gateway ``Trader.connect()`` raised ``TraderConnectionException('trading_runtime
connect() exception' ... ConnectionError: Socket disconnect)``, right after the log line 'order-
lifecycle tracker attached to orderStatusEvent'. It passed alone and in the full suite.

The cause was neither the test nor the start it runs. It is three facts about ib_async 3 (pinned
below as a premise, with nothing of the harness in the way):

    1. ``IB.__del__`` disconnects: an ``IB`` object is closed when the garbage collector frees it;
    2. when an API-READY one closes, ``Wrapper.connectionClosed`` emits
       ``ib_async.util.globalErrorEvent`` - one event for the whole PROCESS - and the object's own
       listeners run; a listener that hands back a coroutine gets it run as a task of whatever
       loop is current at that instant;
    3. ``ib_async.util.run(awaitable)`` listens to that event for as long as it runs, cancels
       what it is running and raises the error. ``Trader.connect()`` runs three awaitables so.

Eighteen other files of that run leave API-ready ``IB`` objects behind (driven to that state
without a socket - ``tests/ib3_harness.make_ready``, the scripted transport of
``tests/reconnect_harness`` - and never disconnected). ``IB`` and its ``Wrapper`` refer to each
other, so such an object lives until the cycle collector happens to run: measured over those 109
files, 710 of them were freed during a LATER test than the one that made them, 19 of those inside
a stage. A collection that fell inside one of the three runs of a stage's ``connect()`` told the
start that a socket of the process had closed.

A service process holds no connection but its own, and a stage stands for one service process.
So (``trader_connect_harness.Stage``): inside a stage an ``IB`` object that the stage's gateway
never accepted is freed WITHOUT ib_async's teardown - nothing of an earlier test runs inside a
stage; a connection of the stage itself closes exactly as ib_async closes it; and a stage that
closes disconnects every connection it made, so it leaves nothing behind for the tests after it.

Here the collector's timing is a parameter: it is switched off, API-ready ``IB`` objects are left
behind the way those eighteen files leave them, and the test frees them at the instant it names
(``LeftBehind.free``).
"""
import asyncio
import contextlib
import gc
import logging
import threading
import weakref

import pytest
from ib_async import IB, util

import trader.trader_service as trader_service
import trader.trading.trading_runtime as trading_runtime
from ib3_harness import make_ready
from trader.common.exceptions import TraderConnectionException
from trader.common.ib_compat import new_ib
from trader_connect_harness import (
    OTHER_PAPER_ACCOUNT, POSITIONS, WORKING_ORDERS, Stage, _loop_state, _restore_loop_state,
)

# The entries a start makes in the stage's log, in order (tests/test_trader_connect_composition.py
# is about them) ...
STEPS_OF_A_START = [
    'ib.connect', 'ib.managedAccounts', 'construct:RPCServer', 'construct:PubSub', 'PubSub.start',
    'construct:MessageBus', 'MessageBus.start', 'construct:StrategyRPCClient', 'StrategyRPCClient.connect',
    'RPCServer.serve',
]
# ... the three of them that happen INSIDE an ``ib_async.util.run`` (what connect() awaits through
# ``self.run``) ...
UNDER_A_RUN = ['MessageBus.start', 'StrategyRPCClient.connect', 'RPCServer.serve']
# ... and the requests the start and its first subscription setup send to the gateway, in order.
# The first ones are sent from inside those runs, before the awaited coroutine has had its turn;
# where the later ones fall depends on a thread (the tracker's flush after the replay): as a rule
# after connect() has returned, on the service's running loop.
REQUESTS_OF_A_START = ['pnl', 'completedOrders', 'executions', 'positions', 'marketDataType', 'openOrders']
# Where the start of 2026-12-11 was when it was ended: inside the first run, between the first
# two of those requests.
THE_LOGGED_INSTANT = 'order-lifecycle tracker attached to orderStatusEvent'

# Two logins of two other tests - a paper id and a live id, neither of them a stage's - and the
# client ids they connected with.
LOGINS_LEFT_BEHIND = [('DU424242', 31), ('U515151', 44)]


@contextlib.contextmanager
def a_loop_of_its_own():
    """A new event loop, made current, as a service has; the caller's is put back afterwards."""
    state = _loop_state()
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        yield loop
    finally:
        loop.close()
        _restore_loop_state(state)


def _with_a_loop_to_run_on(act) -> None:
    """Call ``act`` OUTSIDE any stage, on a running loop of its own: what it tears down is torn
    down as ib_async tears it down, and what that schedules is run here, not on a loop made for
    it and left behind."""
    async def run():
        act()
        await asyncio.sleep(0)

    with a_loop_of_its_own() as loop:
        loop.run_until_complete(run())


_MADE_HERE: list = []                           # the LeftBehind of the test that is running


@pytest.fixture
def collector_held():
    """The cycle collector runs when the test says so and at no other time. (Nothing is promoted
    meanwhile, so what a test makes is still in the youngest generation when it frees it: one
    young collection, not a full one per test.) What a test did not get to free is disconnected
    afterwards: this file, too, leaves nothing API-ready behind."""
    was_enabled = gc.isenabled()
    gc.disable()
    del _MADE_HERE[:]
    yield
    for left in _MADE_HERE:
        _with_a_loop_to_run_on(left.disconnect_what_is_left)
    del _MADE_HERE[:]
    if was_enabled:
        gc.enable()


class LeftBehind:
    """What tests of other files leave behind: ``IB`` objects driven to API-ready by
    ``tests/ib3_harness.make_ready`` that nobody disconnected and nobody references. Two
    listeners stay attached to what the teardown of each emits (eventkit holds a plain function
    strongly); one of them hands back a coroutine, as an ``async def`` handler does.

    ``ran`` is what of them ran after they were left behind; ``all_of_it`` is what ib_async's
    teardown makes run."""

    def __init__(self, ready: bool = True):
        self.ran: list[str] = []
        self.all_of_it: list[str] = []
        self._listening_before = len(util.globalErrorEvent)
        self._objects = [self._one(account, client_id, ready) for account, client_id in LOGINS_LEFT_BEHIND]
        self.inside_a_run = None                 # at the instant of free(): was an ib_async run under way?
        self.freed_when_asked = False
        _MADE_HERE.append(self)

    def _one(self, account: str, client_id: int, ready: bool):
        ib = new_ib()
        if ready:
            make_ready(ib, client_id=client_id, account=account)
        assert ib.isConnected() is ready
        ran = self.ran
        called, handed_back, coroutine_ran = (
            f'{account}: a listener of the earlier test was called',
            f'{account}: one that hands back a coroutine was called',
            f'{account}: and that coroutine ran, as a task of the loop that was current')
        self.all_of_it += [called, handed_back, coroutine_ran]

        async def its_coroutine():
            ran.append(coroutine_ran)

        def a_handler_with_work_to_do():
            ran.append(handed_back)
            return its_coroutine()

        ib.client.apiEnd += lambda: ran.append(called)
        ib.client.apiEnd += a_handler_with_work_to_do
        return weakref.ref(ib)

    @property
    def freed(self) -> bool:
        return all(ib() is None for ib in self._objects)

    def free(self, on_another_thread: bool = False) -> None:
        """The collector runs, here and now (a young collection: ``collector_held``). It never
        raises: it is called from inside a start."""
        if self.inside_a_run is not None:
            return
        self.inside_a_run = len(util.globalErrorEvent) > self._listening_before
        if on_another_thread:
            collector = threading.Thread(target=gc.collect, args=(0,))
            collector.start()
            collector.join()
        else:
            gc.collect(0)
        self.freed_when_asked = self.freed

    def disconnect_what_is_left(self) -> None:
        for ib in filter(None, (ib() for ib in self._objects)):
            ib.disconnect()


@contextlib.contextmanager
def when_logged(text: str, act, logger: str = 'trading_runtime'):
    """Call ``act`` at the instant the first log record carrying ``text`` is made."""
    target, seen = logging.getLogger(logger), []

    class At(logging.Handler):
        def emit(self, record):
            if not seen and text in record.getMessage():
                seen.append(record.getMessage())
                act()

    handler, level = At(level=logging.DEBUG), target.level
    target.addHandler(handler)
    if target.getEffectiveLevel() > logging.INFO:
        target.setLevel(logging.INFO)
    try:
        yield seen
    finally:
        target.removeHandler(handler)
        target.setLevel(level)


def at_the_instant(stage, kind: str, name: str, act) -> None:
    """Arrange for ``act`` to be called at one instant of a start: when the stage's log gets the
    entry ``name`` (kind 'step'), or when the gateway receives the request ``name`` ('request')."""
    if kind == 'step':
        stage.log.on_step = lambda entry: entry == name and act()
        return
    received = stage.gateway._received

    def and_then(ib, frame):
        before = len(stage.gateway.requests)
        received(ib, frame)
        if name in stage.gateway.requests[before:]:
            act()

    stage.gateway._received = and_then


def how_it_ended(call):
    """None when ``call()`` returned, else the exception it raised."""
    try:
        call()
    except Exception as error:
        return error
    return None


@pytest.fixture
def stage(collector_held, tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    stage.gateway.positions = POSITIONS
    stage.gateway.orders = WORKING_ORDERS
    yield stage
    stage.close()


def _started(stage):
    trader = stage.build()
    trader.connect()
    assert stage.settle(lambda: trader.scheduler is not None), 'the first setup did not finish'
    return trader


# --------------------------------------------------------------------------------------------
# The premise: what ib_async does when an API-ready IB object is garbage collected
# --------------------------------------------------------------------------------------------

class TestPremiseIbAsyncTellsTheWholeProcess:
    def test_freeing_an_api_ready_ib_object_ends_a_run_that_has_nothing_to_do_with_it(self, collector_held):
        """No stage here: this is ib_async and eventkit alone, and the reason for everything
        below. If an upgrade makes this test fail, the guard in the harness has lost its reason."""
        _with_a_loop_to_run_on(gc.collect)       # what earlier tests left behind goes first
        left = LeftBehind()

        async def unrelated_work():
            left.free()
            return 'finished'

        with a_loop_of_its_own() as loop:
            ended = how_it_ended(lambda: util.run(unrelated_work()))
            loop.run_until_complete(asyncio.sleep(0))               # one more turn, for what was scheduled
        assert isinstance(ended, ConnectionError) and str(ended) == 'Socket disconnect'
        assert left.freed_when_asked and left.inside_a_run is True
        assert sorted(left.ran) == sorted(left.all_of_it) and len(left.all_of_it) == 6

    def test_an_ib_object_that_never_connected_is_freed_without_a_word(self, collector_held):
        """The control: it is the API-ready state that makes a freed IB object speak."""
        _with_a_loop_to_run_on(gc.collect)       # what earlier tests left behind goes first
        left = LeftBehind(ready=False)

        async def unrelated_work():
            left.free()
            return 'finished'

        with a_loop_of_its_own():
            assert util.run(unrelated_work()) == 'finished'
        assert left.freed_when_asked and left.inside_a_run is True and left.ran == []


# --------------------------------------------------------------------------------------------
# Inside a stage
# --------------------------------------------------------------------------------------------

EVERY_INSTANT = ([('step', step, False) for step in STEPS_OF_A_START]
                 + [('request', request, False) for request in REQUESTS_OF_A_START]
                 + [('step', step, True) for step in UNDER_A_RUN])


class TestIbObjectsOfEarlierTestsFreedInsideAStage:
    def test_premise_the_instants_named_here_are_the_steps_and_the_requests_of_a_start(self, stage):
        """If a start gains a step or a request, it gains an instant: add it to the lists."""
        _started(stage)
        assert stage.composition == STEPS_OF_A_START
        assert stage.gateway.requests == REQUESTS_OF_A_START

    @pytest.mark.parametrize('kind, name, on_another_thread', EVERY_INSTANT, ids=[
        f'at the {kind} {name}{", by a collection on another thread" if thread else ""}'
        for kind, name, thread in EVERY_INSTANT])
    def test_at_no_instant_of_a_start_do_they_end_it(self, stage, kind, name, on_another_thread):
        trader = stage.build()
        left = LeftBehind()
        at_the_instant(stage, kind, name, lambda: left.free(on_another_thread))
        ended = how_it_ended(trader.connect)
        assert ended is None, f'freeing IB objects of earlier tests at the {kind} {name} ended the start: {ended!r}'
        assert stage.composition == STEPS_OF_A_START                # it ran to its end, in order
        assert trader.client.ib.isConnected() is True and trader.risk_gate is not None
        assert stage.settle(lambda: trader.scheduler is not None), 'the first setup did not finish'
        assert left.freed_when_asked, f'nothing was freed at the {kind} {name}: the test examined nothing'
        if kind == 'step':
            # Premise: three of the ten steps are inside an ib_async run - there the collection
            # is the one that ended the start of 2026-12-11; at the other seven nothing listens.
            assert left.inside_a_run is (name in UNDER_A_RUN), name
        assert left.ran == [], 'something of the earlier tests ran inside the stage'
        assert stage.kept_out >= len(LOGINS_LEFT_BEHIND)            # (more, if another file's went too)
        assert stage.gateway.connections == 1 and stage.unhandled == []

    def test_the_start_that_failed_on_2026_12_11_goes_through(self, collector_held, tmp_path, monkeypatch):
        """The incident as it was: the objects predate the stage, the service is started by its
        entry point on a file of its own, and the collector runs at the logged instant."""
        left = LeftBehind()
        stage = Stage(tmp_path, monkeypatch)
        try:
            stage.gateway.positions, stage.gateway.orders = POSITIONS, WORKING_ORDERS
            elsewhere = stage.write_config(path=stage.tmp_path / 'elsewhere.yaml', paper=OTHER_PAPER_ACCOUNT,
                                           stores='elsewhere')
            stage.gateway.managed = (OTHER_PAPER_ACCOUNT,)
            with when_logged(THE_LOGGED_INSTANT, left.free) as logged:
                ended = stage.serve(trader_service, None, simulation=False, debug=False, config=elsewhere)
            assert logged == [THE_LOGGED_INSTANT] and left.freed_when_asked
            assert left.inside_a_run is True, 'premise: that line is logged inside a run of connect()'
            assert ended.code == 0 and ended.error is None, ended
            assert stage.killed == [] and stage.trader.ib_account == OTHER_PAPER_ACCOUNT
            assert left.ran == [] and stage.kept_out >= len(LOGINS_LEFT_BEHIND)
        finally:
            stage.close()

    def test_nothing_of_them_runs_on_the_loop_of_a_service_that_is_up(self, stage):
        """What a teardown inside the stage starts, whether or not a run is listening: the
        earlier tests' listeners, and what they hand back as tasks of THIS loop."""
        trader = _started(stage)
        left = LeftBehind()

        async def free_them_while_the_loop_runs():
            left.free()
            await asyncio.sleep(0)

        stage.run(free_them_while_the_loop_runs())
        assert left.freed_when_asked and left.inside_a_run is False
        assert left.ran == [] and stage.kept_out >= len(LOGINS_LEFT_BEHIND)
        assert stage.gateway.connections == 1 and trader.client.ib.isConnected() is True

    def test_the_finalizer_of_a_stage_tears_nothing_down_and_counts_what_would_have_spoken(self, stage):
        """The finalizer the stage installs, called by hand (so that the count is exact) on two
        objects that are not the stage's: one that never connected - IBAIORx holds such an object
        until it connects, and it is freed in every start - and one that is API-ready on another
        login. Neither is torn down; the second is counted. What is kept out is the COLLECTOR's
        teardown: disconnected by hand, an object of another test closes as it always did."""
        _started(stage)
        never_connected, ready, heard = new_ib(), new_ib(), []
        make_ready(ready, client_id=LOGINS_LEFT_BEHIND[1][1], account=LOGINS_LEFT_BEHIND[1][0])
        ready.client.apiEnd += lambda: heard.append('its teardown ran')
        before = stage.kept_out
        try:
            never_connected.__del__()
            assert stage.kept_out == before
            ready.__del__()
            assert stage.kept_out == before + 1
            assert ready.isConnected() is True and heard == []
        finally:
            ready.disconnect()
        assert ready.isConnected() is False and heard == ['its teardown ran']
        assert stage.kept_out == before + 1 and 'ib.disconnect' not in stage.log     # not a connection of the stage


# --------------------------------------------------------------------------------------------
# The stage's own connection is not shielded
# --------------------------------------------------------------------------------------------

class TestAConnectionOfTheStageItself:
    @pytest.mark.parametrize('step', UNDER_A_RUN)
    def test_today_a_socket_that_closes_while_connect_is_building_its_endpoints_ends_the_start(self, stage, step):
        """The same three instants, when it IS the service's socket that closes, through the
        entry point: the start ends there with ib_async's error and the process with status 1,
        never having run its loop. Pinned by name; and the control for the tests above - the
        instants are live, and what the harness keeps out of a stage is other tests' objects,
        not its own socket."""
        at_the_instant(stage, 'step', step, lambda: stage.trader.client.ib.client.conn.connection_lost(None))
        # (serve(), not run_entry_point(): a start that went on is stopped and reported, not waited for.)
        ended = stage.serve(trader_service, None, simulation=False, debug=False, config=stage.write_config())
        assert ended.code == 1 and isinstance(ended.error, TraderConnectionException), (
            f'the socket of the service closed at {step} and the start did not end with it: {ended!r}')
        assert isinstance(ended.error.inner, ConnectionError) and str(ended.error.inner) == 'Socket disconnect'
        assert stage.composition == ['prune_old_logs'] + STEPS_OF_A_START[:STEPS_OF_A_START.index(step) + 1]
        assert 'loop.run_forever' not in stage.log
        assert stage.trader.client.ib.isConnected() is False

    def test_closed_by_hand_it_is_torn_down_as_ib_async_tears_it_down(self, stage):
        trader = _started(stage)
        ib, heard = trader.client.ib, []
        ib.disconnectedEvent -= trader.disconnected_event           # this test is not about the reconnect
        ib.disconnectedEvent += lambda: heard.append('disconnectedEvent')
        util.globalErrorEvent.connect(heard.append)
        try:
            ib.disconnect()
        finally:
            util.globalErrorEvent.disconnect(heard.append)
        assert [str(item) for item in heard] == ['Socket disconnect', 'disconnectedEvent']
        assert ib.isConnected() is False and stage.composition[-1] == 'ib.disconnect'

    def test_freed_inside_its_stage_it_is_closed_by_ib_asyncs_own_finalizer(self, stage):
        """The finalizer a stage installs is ib_async's own for the stage's connections: called
        on the connection in use (what the collector would call, if the stage let go of it), it
        disconnects, and every run of the process hears it."""
        trader = _started(stage)
        ib, heard, before = trader.client.ib, [], stage.kept_out
        ib.disconnectedEvent -= trader.disconnected_event
        util.globalErrorEvent.connect(heard.append)
        try:
            ib.__del__()
        finally:
            util.globalErrorEvent.disconnect(heard.append)
        assert [str(item) for item in heard] == ['Socket disconnect']
        assert ib.isConnected() is False and stage.composition[-1] == 'ib.disconnect'
        assert stage.kept_out == before


# --------------------------------------------------------------------------------------------
# A stage is not a source either
# --------------------------------------------------------------------------------------------

class TestWhatAStageLeavesBehind:
    @staticmethod
    def _a_service_that_reconnected_once(stage):
        stage.gateway.positions = POSITIONS
        stage.shorten_runtime_sleeps()
        trader = _started(stage)
        trader.client.ib.client.conn.connection_lost(None)           # the peer closes the socket
        assert stage.settle(lambda: stage.gateway.connections == 2 and trader.client.ib.isConnected()
                            and not trader._reconnecting, timeout=10.0)
        return trader

    def test_a_closed_stage_leaves_nothing_behind_that_could_end_a_later_tests_run(self, collector_held, tmp_path):
        """The other half of being alone: the tests AFTER a stage. A service that was never shut
        down is still connected when its stage closes; the stage disconnects every connection it
        made - the one the reconnect replaced and the one in use - so that when the collector
        frees them, whenever that is, no run anywhere hears of it."""
        with pytest.MonkeyPatch.context() as patch:
            stage = Stage(tmp_path, patch)
            try:
                trader = self._a_service_that_reconnected_once(stage)
                made = list(stage.gateway.accepted)
                assert len(made) == 2 and made[0] is not made[1] and made[1] is trader.client.ib
                assert made[1].isConnected() is True                # the service was never shut down
            finally:
                stage.close()
        assert [ib.isConnected() for ib in made] == [False, False]
        heard = []

        async def a_later_test():
            for ib in made:
                ib.__del__()                    # what the collector calls when it frees them
            return 'finished'

        util.globalErrorEvent.connect(heard.append)
        try:
            with a_loop_of_its_own():
                assert util.run(a_later_test()) == 'finished'
        finally:
            util.globalErrorEvent.disconnect(heard.append)
        assert heard == []

    def test_once_the_stage_is_closed_ib_objects_are_freed_as_ib_async_frees_them(self, collector_held, tmp_path):
        """The guard lasts as long as the stage: afterwards the finalizer is ib_async's again."""
        ib_asyncs_own = IB.__del__
        with pytest.MonkeyPatch.context() as patch:
            stage = Stage(tmp_path, patch)
            assert IB.__del__ is not ib_asyncs_own
            stage.close()
        assert IB.__del__ is ib_asyncs_own
        left = LeftBehind()

        async def a_later_test():
            left.free()
            await asyncio.sleep(0)

        with a_loop_of_its_own() as loop:
            loop.run_until_complete(a_later_test())
        assert left.freed_when_asked and sorted(left.ran) == sorted(left.all_of_it)


# --------------------------------------------------------------------------------------------
# A request bound is short only where the gateway never answers
# --------------------------------------------------------------------------------------------

SHORT_BOUND_S = 0.2
READS = ('positions', 'openOrders')
EACH_READ = pytest.mark.parametrize('key, request_of, answered_with', [
    ('positions', lambda ib: ib.reqPositionsAsync, len(POSITIONS)),
    ('openOrders', lambda ib: ib.reqAllOpenOrdersAsync, len(WORKING_ORDERS)),
], ids=['positions', 'open orders'])


class TestARequestBoundIsShortOnlyWhereTheGatewayNeverAnswers:
    """``Stage.shorten_request_bounds`` makes the 30 s MMR waits for the positions and for the
    open orders short, so that a test about a read that is NOT answered does not take 30 s.
    Until 2026-12-15 it made every such wait short, answered or not. The gateway answers on a
    later turn of the loop; on a loaded machine that turn can come later than the short bound,
    and then a read that was answered is given up: a clean start reads as a failed first setup
    (tests/test_first_connect_setup.py), a clean reconnect as one on which a request was given
    up (tests/test_disconnected_orders_resync.py). The load is a parameter here: the turn of the
    loop that delivers an answer comes twice the short bound after the request
    (``Gateway.answers_after``)."""

    @staticmethod
    def _reads_left_unanswered(stage) -> list:
        return [name for _connection, name in stage.gateway.left_unanswered if name in READS]

    def test_a_start_whose_answers_come_later_than_the_short_bound_is_a_clean_start(self, stage):
        stage.shorten_request_bounds(SHORT_BOUND_S)
        stage.shorten_runtime_sleeps()
        stage.gateway.answers_after = 2 * SHORT_BOUND_S
        trader = _started(stage)
        ib = trader.client.ib
        assert stage.settle(lambda: getattr(trader, '_setup_complete_ib', None) is ib)
        assert stage.gateway.connections == 1 and not getattr(trader, '_reconnecting', False)
        assert [name for name in stage.gateway.requests if name in READS] == list(READS)     # each asked once
        assert self._reads_left_unanswered(stage) == []
        assert trader._no_request_given_up(ib) is True
        assert sorted(float(position.position) for position in trader.get_positions()) == [-40.0, 140.0]
        assert trader.book.get_open_order_count() == len(WORKING_ORDERS)

    @EACH_READ
    def test_a_read_the_gateway_answers_keeps_productions_bound(self, stage, key, request_of, answered_with):
        trader = _started(stage)
        ib = trader.client.ib
        stage.shorten_request_bounds(SHORT_BOUND_S)
        stage.gateway.answers_after = 2 * SHORT_BOUND_S
        answer = stage.run(trading_runtime.single_flight(ib, key, request_of(ib), 30.0))
        assert len(answer) == answered_with
        assert self._reads_left_unanswered(stage) == []

    @EACH_READ
    def test_so_does_a_read_whose_name_is_silent_for_earlier_requests_only(self, stage, key, request_of, answered_with):
        """``silent_times``: the name is on the gateway's list and THIS request is answered.
        What decides is what the gateway did with the request, not what the list says."""
        trader = _started(stage)
        ib = trader.client.ib
        stage.shorten_request_bounds(SHORT_BOUND_S)
        stage.gateway.silent, stage.gateway.silent_times = {key}, stage.gateway.requests.count(key)
        stage.gateway.answers_after = 2 * SHORT_BOUND_S
        answer = stage.run(trading_runtime.single_flight(ib, key, request_of(ib), 30.0))
        assert len(answer) == answered_with
        assert self._reads_left_unanswered(stage) == []

    @EACH_READ
    def test_a_read_the_gateway_never_answers_is_given_up_after_the_short_bound_and_withdrawn(
            self, stage, key, request_of, answered_with):
        """... counted from the moment the gateway has the request, and with everything a
        timeout does in production: ``single_flight`` withdraws the request from ib_async, so
        the next one - answered - is not discarded as the late answer of the one given up."""
        trader = _started(stage)
        ib, loop = trader.client.ib, stage.loop
        stage.shorten_request_bounds(SHORT_BOUND_S)
        stage.gateway.silent = {key}
        asked = loop.time()
        with pytest.raises(TimeoutError):
            stage.run(trading_runtime.single_flight(ib, key, request_of(ib), 30.0))
        waited = loop.time() - asked
        assert stage.gateway.left_unanswered[-1] == (ib, key)
        # Not before the short bound - and the 10 s only tell it from production's 30.
        assert SHORT_BOUND_S * 0.9 <= waited < 10.0, waited
        stage.gateway.silent = set()
        answer = stage.run(trading_runtime.single_flight(ib, key, request_of(ib), 30.0))
        assert len(answer) == answered_with
