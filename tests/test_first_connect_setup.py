"""A subscription setup that fails at the FIRST connect (verification plan, wave 2: G95, BUG-69).

At start-up ``Trader.connect()`` attaches ``connected_event`` to IB's ``connectedEvent`` and IB
fires it at the end of the handshake; eventkit turns the coroutine into a task that
``connect()`` never awaits. ``setup_subscriptions`` asks for the positions and the open orders
with a 30 s bound each. Until owner decision 17a was built, a ``TimeoutError`` there ended in
that task and nothing ran the setup again: the retry existed only inside the reconnect loop,
and the process kept serving RPC half-wired.

Decision 17a (2026-12-13): "Retry, never exit: force the reconnect path with one ERROR; opens
refused, exits served until setup completes". So now:

    * a setup that does not complete at the first connect is said once, at ERROR, and the
      reconnect path is forced: a second connection is made and the setup is run on it (and
      again, on the loop's backoff, for as long as it fails);
    * the service never exits for it and serves RPC throughout;
    * while the CURRENT connection's setup has not completed - from ``connect()`` on, and
      again after every reconnect - every opening is refused by the shared opening policy
      (``broker_setup: unevaluable:setup-incomplete``), ``status()`` says
      ``ib_setup_complete: False`` and a pulse that runs says `` setup=pending``.

The retry is the service's: it is owed by a Trader that ``Trader.connect()`` started (every
production trader). A Trader a harness wired by hand, whose caller awaits ``connected_event``
itself, is told of the failure by that call, as it always was
(tests/test_setup_subscriptions_wiring.py, tests/test_book_attached_once.py); inside the
reconnect loop the failure is the loop's, as it always was (the contrast test below).

Everything here runs through the REAL ``Trader.connect()`` on ``tests/trader_connect_harness.py``:
the real IBAIORx and ``ib_async`` IB, with a scripted gateway that stays silent on one request.
Two liberties, both about time and both stated where they are taken: the 30 s request bound is
0.5 s, and the reconnect loop's backoff sleeps are 10 ms.

What an EXIT sends in these states, on the tree before the decision and on this one, is
tests/test_exits_while_a_connection_setup_is_pending.py.
"""
import gc
import logging
from types import SimpleNamespace

import pytest
from ib_async import Contract, Order

import trader.trader_service as trader_service
import trader.trading.trading_runtime as trading_runtime
from trader.trading.trading_runtime import Trader
from trader_connect_harness import DENIED_SYMBOL, MAX_OPEN_ORDERS, POSITIONS, WORKING_ORDERS, Stage

REQUEST_BOUND_S = 0.5
SETUP_ERROR = 'IB subscription setup did not complete on this connection'
REFUSAL = ('IB subscriptions are not set up on this connection (setup pending or being retried); '
           'new exposure is disabled')
REFUSED_CHECKS = {'broker_setup': 'unevaluable:setup-incomplete'}


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    stage.gateway.positions = POSITIONS         # the account is NOT flat: 140 AMD long, 40 AAPL short
    stage.gateway.orders = WORKING_ORDERS       # ... and has two orders working
    stage.shorten_request_bounds(REQUEST_BOUND_S)
    stage.shorten_runtime_sleeps()
    yield stage
    stage.close()


def _set_up(trader) -> bool:
    """The setup ran to its end on the connection the trader holds."""
    return (trader.scheduler is not None
            and getattr(trader, '_positions_synced_ib', None) is trader.client.ib)


def _settled_set_up(stage, trader) -> bool:
    return stage.settle(lambda: _set_up(trader) and not getattr(trader, '_reconnecting', False), timeout=10.0)


def _forex():
    """An opening the shared policy passes without a margin preview (once nothing else refuses)."""
    return Contract(secType='CASH', symbol='EUR', currency='USD', exchange='IDEALPRO', conId=12087792)


def _opening(stage, trader):
    return stage.run(trader.margin_checks(_forex(), Order(action='BUY', totalQuantity=20000)))


def _connect_with_the_first_request_unanswered(stage, unanswered: str):
    """The first ``unanswered`` request - the first setup's - gets no answer; every later one does."""
    stage.gateway.silent, stage.gateway.silent_times = {unanswered}, 1
    trader = stage.build()
    trader.connect()
    return trader


def _connect_and_let_the_first_setup_fail(stage, unanswered: str):
    """No ``unanswered`` request is answered until the test says so (:func:`_answer_again`).
    Returns once the first setup has failed, a SECOND connection is up and the setup that was
    run again on it is waiting for the same request: the pending state, held."""
    stage.gateway.silent, stage.gateway.silent_times = {unanswered}, None
    trader = stage.build()
    trader.connect()
    assert stage.settle(lambda: stage.gateway.connections == 2 and stage.gateway.requests.count(unanswered) >= 2
                        and trader.client.ib.isConnected(), timeout=10.0)
    return trader


def _answer_again(stage, trader) -> None:
    stage.gateway.silent = set()
    assert _settled_set_up(stage, trader), 'the retried setup never completed'


def _errors(caplog) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]


UNANSWERED = pytest.mark.parametrize('unanswered', ['positions', 'openOrders'])


class TestAFailedFirstSetupIsRunAgain:
    @UNANSWERED
    def test_the_request_is_made_again_on_a_second_connection_and_the_trader_ends_set_up(self, stage, unanswered):
        stage.gateway.silent, stage.gateway.silent_times = {unanswered}, 1
        trader, setups = stage.build(), []
        real_setup = trader.setup_subscriptions

        async def counted_setup():
            setups.append(trader.client.ib)
            await real_setup()

        trader.setup_subscriptions = counted_setup
        trader.connect()
        first_connection = trader.client.ib
        assert _settled_set_up(stage, trader)
        assert setups == [first_connection, trader.client.ib] and trader.client.ib is not first_connection
        assert stage.gateway.connections == 2 and stage.gateway.requests.count(unanswered) >= 2
        assert not first_connection.isConnected() and trader.client.ib.isConnected()
        assert trader.status()['ib_setup_complete'] is True
        stage.settle(timeout=3 * REQUEST_BOUND_S)          # and that is the end of it: nothing keeps reconnecting
        assert stage.gateway.connections == 2 and len(setups) == 2
        assert not trader._reconnecting

    @UNANSWERED
    def test_the_report_is_one_error_that_names_the_failure_and_no_task_exception_is_left(
            self, stage, unanswered, caplog):
        trader = _connect_with_the_first_request_unanswered(stage, unanswered)
        assert _settled_set_up(stage, trader)
        gc.collect()                                 # asyncio reports an unretrieved exception when the task dies
        (error,) = _errors(caplog)
        assert error == (f'{SETUP_ERROR} (TimeoutError): reconnecting to run it again. New exposure is refused '
                         f'until a setup completes; exits are still served.')
        assert stage.unhandled == []

    @UNANSWERED
    def test_rpc_is_served_throughout_and_the_status_says_pending_until_the_retry_completes(self, stage, unanswered):
        stage.gateway.silent = {unanswered}
        trader = stage.build()
        trader.connect()
        assert trader.status()['ib_setup_complete'] is False        # from the connect on: the first setup is running
        trader = _hold_pending(stage, trader, unanswered)
        status = trader.status()
        assert status['ib_connected'] is True and status['ib_upstream_connected'] is True
        assert status['ib_setup_complete'] is False                 # a second connection, and still not set up
        _answer_again(stage, trader)
        assert trader.status()['ib_setup_complete'] is True
        assert 'RPCServer.serve' in stage.composition and 'RPCServer.close' not in stage.composition

    @UNANSWERED
    def test_the_pulse_the_pnl_pump_and_the_replay_retry_exist_after_the_retry(self, stage, unanswered):
        """All three are scheduled at the very end of the setup, on a scheduler that is created
        there: without them there is no link probe, no farm alert and no stale-proposal sweep."""
        periods = []
        scheduler = trading_runtime.AsyncIOThreadSafeScheduler
        real = scheduler.schedule_periodic

        def schedule_periodic(self, period, action, *args, **kwargs):
            periods.append(period)
            return real(self, period, action, *args, **kwargs)

        stage.monkeypatch.setattr(scheduler, 'schedule_periodic', schedule_periodic)
        trader = _connect_and_let_the_first_setup_fail(stage, unanswered)
        assert trader.scheduler is None and periods == []
        _answer_again(stage, trader)
        assert sorted(periods) == sorted([10, 30, Trader._EXECUTION_REPLAY_RETRY_S])

    @UNANSWERED
    def test_a_pulse_that_runs_while_the_setup_is_pending_says_so(self, stage, unanswered, caplog):
        trader = _connect_and_let_the_first_setup_fail(stage, unanswered)
        trader._log_pulse()
        _answer_again(stage, trader)
        trader._log_pulse()
        pending, complete = [record.getMessage() for record in caplog.records
                             if record.getMessage().startswith('pulse ')]
        assert pending.endswith(' setup=pending')
        assert 'setup=' not in complete

    @UNANSWERED
    def test_the_tracker_is_wired_the_replay_is_done_and_an_opening_is_refused_while_the_setup_is_pending(
            self, stage, unanswered):
        """The order tracker is attached and its replay finished BEFORE the request that failed,
        so the one start-up guard that refused opens before ('replay required') is released -
        and the opening is refused all the same, by the setup that has not completed."""
        trader = _connect_and_let_the_first_setup_fail(stage, unanswered)
        ib = trader.client.ib
        assert trader.order_tracker.on_trade in ib.orderStatusEvent
        assert trader.order_tracker.on_execution in ib.execDetailsEvent
        assert trader._execution_history_ready is True
        assert trader.order_tracker.health['replay_required'] is False
        refused = _opening(stage, trader)
        assert (refused.approved, refused.reason, refused.checks) == (False, REFUSAL, REFUSED_CHECKS)
        _answer_again(stage, trader)
        admitted = _opening(stage, trader)
        assert admitted.approved is True and 'broker_setup' not in admitted.checks

    def test_with_positions_unanswered_the_book_reads_as_empty_until_the_retry_has_read_it(self, stage):
        trader = _connect_and_let_the_first_setup_fail(stage, 'positions')
        assert getattr(trader, '_positions_synced_ib', None) is not trader.client.ib
        assert trader.get_positions() == []              # the account holds two positions
        _answer_again(stage, trader)
        assert trader._positions_synced_ib is trader.client.ib
        assert sorted(float(position.position) for position in trader.get_positions()) == [-40.0, 140.0]
        assert trader.book.get_open_order_count() == len(WORKING_ORDERS)

    def test_with_open_orders_unanswered_the_positions_are_in_and_the_order_book_is_read_by_the_retry(self, stage):
        trader = _connect_and_let_the_first_setup_fail(stage, 'openOrders')
        assert trader._positions_synced_ib is trader.client.ib
        assert sorted(float(position.position) for position in trader.get_positions()) == [-40.0, 140.0]
        assert trader.book.get_open_order_count() == 0   # two orders are working at the broker
        assert len(trader.disposables) > 0               # what was subscribed before the failure stays subscribed
        _answer_again(stage, trader)
        assert trader.book.get_open_order_count() == len(WORKING_ORDERS)
        assert sorted(float(position.position) for position in trader.get_positions()) == [-40.0, 140.0]


def _hold_pending(stage, trader, unanswered: str):
    assert stage.settle(lambda: stage.gateway.connections == 2 and stage.gateway.requests.count(unanswered) >= 2
                        and trader.client.ib.isConnected(), timeout=10.0)
    return trader


class TestAnOpeningIsRefusedAtEveryInstantBetweenAConnectionAndTheEndOfItsSetup:
    """Rule 3, at the FIRST connect and after a RECONNECT, and rule 6 beside it."""

    @UNANSWERED
    def test_while_the_first_setup_is_still_running(self, stage, unanswered):
        stage.gateway.silent = {unanswered}
        trader = stage.build()
        trader.connect()
        assert stage.gateway.connections == 1 and not getattr(trader, '_reconnecting', False)
        refused = _opening(stage, trader)
        assert (refused.approved, refused.reason, refused.checks) == (False, REFUSAL, REFUSED_CHECKS)

    def test_from_connect_on_before_the_connected_event_has_run_at_all(self, stage):
        """``connect()`` itself records that a setup is owed - it does not leave that to the
        handler it attaches. Here the handler is a no-op, so nothing but ``connect()`` can have
        said so: the socket is up, no setup was started, and the opening is refused. (In every
        other test here the handler records it as well, in its first statement, so none of
        them can tell whether ``connect()`` does.)"""
        trader, ran = stage.build(), []

        async def connected_event():
            ran.append(trader.client.ib)

        trader.connected_event = connected_event
        trader.connect()
        assert stage.settle(lambda: ran == [trader.client.ib]) and trader.client.ib.isConnected()
        assert trader.scheduler is None and not hasattr(trader, '_setup_complete_ib')    # no setup ran
        refused = _opening(stage, trader)
        assert (refused.approved, refused.reason, refused.checks) == (False, REFUSAL, REFUSED_CHECKS)
        assert trader.status()['ib_setup_complete'] is False

    def test_after_a_reconnect_until_the_new_connections_setup_has_completed(self, stage):
        """A clean start; the socket drops; on the new connection the open-orders request waits.
        The connection before it WAS set up: that is not this connection's setup."""
        trader = stage.build()
        trader.connect()
        assert _settled_set_up(stage, trader)
        assert _opening(stage, trader).approved is True
        first_connection = trader.client.ib
        stage.gateway.silent = {'openOrders'}
        first_connection.client.conn.connection_lost(None)                       # the peer closes the socket
        assert stage.settle(lambda: stage.gateway.connections == 2
                            and stage.gateway.requests.count('openOrders') >= 2, timeout=10.0)
        assert trader.client.ib is not first_connection and trader.client.ib.isConnected()
        refused = _opening(stage, trader)
        assert (refused.approved, refused.reason, refused.checks) == (False, REFUSAL, REFUSED_CHECKS)
        assert trader.status()['ib_setup_complete'] is False
        _answer_again(stage, trader)
        assert _opening(stage, trader).approved is True and trader.status()['ib_setup_complete'] is True

    def test_a_set_up_connection_admits_it_and_the_status_and_the_pulse_say_nothing_is_pending(self, stage, caplog):
        trader = stage.build()
        trader.connect()
        assert _settled_set_up(stage, trader)
        assert _opening(stage, trader).approved is True
        assert trader.status()['ib_setup_complete'] is True
        trader._log_pulse()
        (pulse,) = [record.getMessage() for record in caplog.records if record.getMessage().startswith('pulse ')]
        assert 'setup=' not in pulse
        assert _errors(caplog) == []

    @pytest.mark.asyncio
    async def test_a_trader_on_which_no_connection_setup_was_ever_owed_is_not_refused(self):
        """Rule 6: the suite's bare Traders (built without ``connect()``, never through
        ``connected_event``) owe no setup. The same object, once a setup is owed, is refused
        until a setup has completed on the IB object it holds - and again on the next one."""
        trader = object.__new__(Trader)
        trader.ib_account = 'DU_FAKE'
        trader.duckdb_path = None                        # no restore marker to consult
        trader.order_tracker = None
        trader.server_order_journal = lambda: SimpleNamespace(reservations=lambda account: [])
        order = Order(action='BUY', totalQuantity=20000)
        assert (await trader.margin_checks(_forex(), order)).approved is True

        first, second = object(), object()
        trader.client = SimpleNamespace(ib=first)
        trader._setup_owed = True
        assert (await trader.margin_checks(_forex(), order)).checks == REFUSED_CHECKS
        trader._setup_complete_ib = first
        assert (await trader.margin_checks(_forex(), order)).approved is True
        trader.client.ib = second                        # a reconnect: a new IB object
        assert (await trader.margin_checks(_forex(), order)).checks == REFUSED_CHECKS


@pytest.mark.parametrize('unanswered', ['positions', 'openOrders'])
def test_after_a_failed_first_setup_an_open_is_still_judged_by_the_services_own_gate(stage, unanswered):
    """The half of the start that connect() itself does stays in force whatever happens to the
    setup: RPC was bound with the gate, its limits and the on-disk filter already built."""
    trader = _connect_and_let_the_first_setup_fail(stage, unanswered)
    gate = trader.risk_gate
    assert gate.limits.max_open_orders == MAX_OPEN_ORDERS
    assert gate.check_instrument(DENIED_SYMBOL, 'SMART', 'STK', primary_exchange='NASDAQ').approved is False
    assert gate.check_instrument('AMD', 'SMART', 'STK', primary_exchange='NASDAQ').approved is True
    assert trader.executioner.trader is trader and trader.order_tracker._journal is not None


def test_contrast_the_same_failure_inside_the_reconnect_loop_is_retried(stage):
    """The retry that always existed. After a clean start the socket drops; the first positions
    request of the new connection goes unanswered; the reconnect loop runs the setup again."""
    trader = stage.build()
    trader.connect()
    assert stage.settle(lambda: _set_up(trader))
    first_connection = trader.client.ib
    stage.gateway.silent, stage.gateway.silent_times = {'positions'}, 2      # the next request only
    first_connection.client.conn.connection_lost(None)                       # the peer closes the socket
    assert stage.settle(lambda: stage.gateway.requests.count('positions') >= 3 and _set_up(trader)
                        and not trader._reconnecting, timeout=10.0)
    assert trader.client.ib is not first_connection
    assert stage.gateway.connections == 2


def test_a_setup_that_keeps_failing_is_run_again_for_as_long_as_it_fails_and_is_said_once(stage, caplog):
    """The gateway stays silent for five requests. The forced reconnect's loop runs the setup
    again on its backoff, on the SAME second connection (the loop's own, older rule), and says
    each of its own failed attempts as it always did; the first setup's ERROR is said once."""
    stage.gateway.silent, stage.gateway.silent_times = {'openOrders'}, 5
    trader = stage.build()
    trader.connect()
    assert stage.settle(lambda: _set_up(trader) and not getattr(trader, '_reconnecting', False), timeout=20.0)
    assert stage.gateway.requests.count('openOrders') == 6 and stage.gateway.connections == 2
    errors = _errors(caplog)
    assert [error.startswith(SETUP_ERROR) for error in errors] == [True] + [False] * 4
    assert all(error.startswith('reconnection attempt') for error in errors[1:])
    assert trader.status()['ib_setup_complete'] is True and stage.unhandled == []


def test_the_one_start_up_reconciliation_waits_for_a_setup_that_completed(stage):
    """A setup that failed ends ``connected_event`` there. The start-up broker-truth
    reconciliation after it runs ONCE per process, a few seconds (here 10 ms) after it is
    scheduled: scheduled off the failed first setup it would read a connection that is being
    replaced, before the positions and the orders were read - and, being one-shot, would
    never run after the setup that does complete. It is scheduled by that one: once, on the
    connection the trader ended set up on."""
    stage.gateway.silent, stage.gateway.silent_times = {'openOrders'}, None
    trader, reconciled = stage.build(), []

    async def reconcile_with_broker():
        reconciled.append(trader.client.ib)

    trader.reconcile_with_broker = reconcile_with_broker
    trader.connect()
    _hold_pending(stage, trader, 'openOrders')              # the first setup failed; the retry is waiting
    stage.settle(timeout=0.5)
    assert reconciled == [] and not getattr(trader, '_startup_reconciled', False)
    _answer_again(stage, trader)
    assert stage.settle(lambda: reconciled != [])
    stage.settle(timeout=0.5)
    assert len(reconciled) == 1 and reconciled[0] is trader.client.ib
    assert trader._startup_reconciled is True and trader.client.ib.isConnected()


STOPPED = 'start-up read interrupted by shutdown: '


def _warnings(caplog) -> list[str]:
    return [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]


class TestAStopDuringTheFirstAccountRead:
    """BUG-434 (fix unit C53). The service is stopped while the first setup - a task of IB's
    ``connectedEvent`` that nothing awaits - is waiting for the account: ``shutdown()`` closes
    the socket under the read and it fails with 'Socket disconnect'. Before decision 17a was
    built the only trace was asyncio's 'Task exception was never retrieved' when the process
    ended; with it (measured on that tree, 2026-12-15) the same stop was answered like any
    other failed first setup: one ERROR, 'IB subscription setup did not complete on this
    connection (ConnectionError: Socket disconnect): reconnecting to run it again', and a
    forced reconnect that started nothing (shutdown had already taken the trader's disconnect
    handler off the connection). "Retry, never exit" is read as an answer about a service that
    is meant to keep running. One that was told to stop says so once, at WARNING, and
    reconnects nothing."""

    def _stop_during(self, stage, unanswered: str):
        stage.gateway.silent = {unanswered}                 # never answered: the read is waiting
        trader, forced, periods = stage.build(), [], []
        force = trader._schedule_reconnect
        trader._schedule_reconnect = lambda: (forced.append(trader.client.ib), force())[1]
        scheduler = trading_runtime.AsyncIOThreadSafeScheduler
        schedule = scheduler.schedule_periodic
        stage.monkeypatch.setattr(scheduler, 'schedule_periodic', lambda self, period, *args, **kwargs: (
            periods.append(period), schedule(self, period, *args, **kwargs))[1])
        trader.connect()
        assert stage.settle(lambda: unanswered in stage.gateway.requests, timeout=REQUEST_BOUND_S / 2), (
            'control: the first setup never got as far as the read')
        assert trader._ib_setup_pending() and not getattr(trader, '_reconnecting', False)
        stage.run(trader.shutdown())                        # ... and the stop closes the socket under it
        stage.settle(timeout=3 * REQUEST_BOUND_S)           # longer than the read's own bound
        gc.collect()                                        # asyncio reports an unread failure when the task dies
        stage.settle(timeout=0.05)
        return trader, forced, periods

    @UNANSWERED
    def test_it_is_one_warning_that_names_the_stop_and_no_error(self, stage, unanswered, caplog):
        self._stop_during(stage, unanswered)
        said = [warning for warning in _warnings(caplog) if warning.startswith(STOPPED)]
        assert said == [f'{STOPPED}ConnectionError: Socket disconnect. The setup is not run again: '
                        f'trader_service is shutting down.']
        assert _errors(caplog) == [], 'a stop was reported as an error'
        assert 'reconnecting' not in ' '.join(_warnings(caplog)), 'a stopping service said it was reconnecting'

    @UNANSWERED
    def test_nothing_is_left_unread_and_no_reconnect_and_no_timer_is_started(self, stage, unanswered):
        trader, forced, periods = self._stop_during(stage, unanswered)
        assert stage.unhandled == [], 'the failed read was left for asyncio to report'
        assert forced == [], 'a stopping service forced a reconnect'
        assert stage.gateway.connections == 1 and not trader.client.ib.isConnected()
        assert not getattr(trader, '_reconnecting', False)
        assert periods == [] and trader.scheduler is None           # no pulse, no PnL pump, no replay retry
        assert stage.pending_tasks() == []

    @UNANSWERED
    def test_control_a_socket_that_drops_under_the_same_read_with_no_stop_is_an_error_and_is_retried(
            self, stage, unanswered, caplog):
        """The same failure of the same read - 'ConnectionError: Socket disconnect' - when
        nobody asked the service to stop: the peer closes the socket. That is decision 17a's
        (one ERROR, the setup run again on a second connection), and stays so: a stop is told
        from a drop by what ``shutdown()`` said, never by the kind of error."""
        stage.gateway.silent, stage.gateway.silent_times = {unanswered}, 1
        trader = stage.build()
        trader.connect()
        assert stage.settle(lambda: unanswered in stage.gateway.requests, timeout=REQUEST_BOUND_S / 2)
        trader.client.ib.client.conn.connection_lost(None)          # the peer closes the socket
        assert _settled_set_up(stage, trader)
        assert [error for error in _errors(caplog) if error.startswith(SETUP_ERROR)] == [
            f'{SETUP_ERROR} (ConnectionError: Socket disconnect): reconnecting to run it again. New exposure '
            f'is refused until a setup completes; exits are still served.']
        assert not [warning for warning in _warnings(caplog) if warning.startswith(STOPPED)]
        assert stage.gateway.connections == 2 and trader.status()['ib_setup_complete'] is True
        assert stage.unhandled == []


def test_after_a_failed_first_setup_the_service_retries_until_it_is_set_up_or_exits_non_zero(stage):
    """Through ``trader_service.main``, the real entry point: the first positions request goes
    unanswered, every later one is answered. Within the bound the service must either have set
    itself up, or have ended with a non-zero status for the supervisor to restart it."""
    stage.gateway.silent, stage.gateway.silent_times = {'positions'}, 1
    observed = {}

    async def watch():
        await stage.wait_until(lambda: _set_up(stage.trader), timeout=3.0)
        observed['set_up'] = _set_up(stage.trader)

    ended = stage.serve(trader_service, watch, simulation=False, debug=False, config=stage.write_config())
    assert observed.get('set_up') is True or ended.code != 0, (
        f'the first setup failed and the service neither retried it nor exited: {ended}')


def test_the_service_does_not_exit_for_a_failed_first_setup(stage):
    """Rule 2 (decision 17a: "never exit" - the breaker would take strategy_service and its
    executor down): with EVERY positions request unanswered the service is still running when
    the test stops it, and it stops with status 0 when told to."""
    stage.gateway.silent = {'positions'}
    observed = {}

    async def watch():
        await stage.wait_until(lambda: stage.gateway.requests.count('positions') >= 4, timeout=10.0)
        observed['connections'] = stage.gateway.connections
        observed['asked'] = stage.gateway.requests.count('positions')
        observed['status'] = stage.trader.status()['ib_setup_complete']

    ended = stage.serve(trader_service, watch, simulation=False, debug=False, config=stage.write_config())
    assert observed == {'connections': 2, 'asked': observed['asked'], 'status': False} and observed['asked'] >= 4
    assert ended.code == 0 and not ended.hard and stage.killed == []
