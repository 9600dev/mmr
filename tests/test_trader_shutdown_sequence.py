"""``Trader.shutdown()`` to its end, and ``IBAIORx.shutdown()`` (verification plan, wave 2: G114).

One existing test enters ``Trader.shutdown`` and leaves it at its fourth statement. Everything
after the disconnect - disposing the subscriptions, stopping the endpoints, closing RPC, flushing
and closing the order tracker - and all of ``IBAIORx.shutdown`` was executed by no test, and nine
of ten wrong stop sequences passed the suite.

Here a Trader that was really started (``tests/trader_connect_harness.py``: real connect(), real
setup against a real ``ib_async`` IB, an account with a long, a short and two working orders) is
really shut down. What a stop must leave behind:

    * the socket closed, and NO reconnect: the handlers are detached before the disconnect;
    * nothing served: RPC closed, the publisher, the bus and the strategy client stopped;
    * every broker observation received before the stop durable: the tracker flushed and closed;
    * no order sent and none cancelled: stops and resting limits stay working at the broker.

A close that raises does not end the stop (BUG-432, fix unit C52): every closing step runs in
its own guard, in the same order, a failure is logged at ERROR by the step's name and the FIRST
one is raised again at the end; an object the start has not built yet is skipped. Until then
there was no guard at all, and the first failure - or a missing request server - skipped the
order tracker's flush and close and left RPC serving.

A reconnect loop that is already running when the stop begins ends without connecting
(BUG-433, same unit): shutdown() says that it has begun before it closes the socket, and the
loop reads that before each attempt, after each wait and when a connect returns. Until then
the loop connected again after shutdown() had returned.
"""
import contextlib
import datetime as dt
from types import SimpleNamespace

import pytest
from ib_async import IB
from reactivex.internal.exceptions import DisposedException

from trader.data.event_store import EventStore, EventType
from trader.trading import trading_runtime
from trader_connect_harness import PAPER_ACCOUNT, POSITIONS, WORKING_ORDERS, Stage

A_LATER_FILL = dict(order_id=43, perm_id=880043, con_id=4391, symbol='AMD', action='SELL', quantity='40',
                    order_type='LMT', limit_price=171.25, tif='DAY', order_ref='orb_amd', status='Submitted')


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    stage.gateway.positions = POSITIONS
    stage.gateway.orders = WORKING_ORDERS
    yield stage
    stage.close()


@pytest.fixture
def said(monkeypatch):
    """What the trader logs at WARNING and ERROR, as ``(level, message)``, read off its own
    logger. Not caplog: the first stage a process builds configures logging while it is being
    built (``setup_logging`` runs ``dictConfig`` for each module it meets for the first time),
    which takes caplog's handler off the root logger - the first such test of a process, or of
    an xdist worker, would see no line at all."""
    lines, logger = [], trading_runtime.logging
    for level in ('warning', 'error'):
        def record(message, *args, _level=level, _real=getattr(logger, level), **kwargs):
            lines.append((_level, message % args if args else message))
            return _real(message, *args, **kwargs)

        monkeypatch.setattr(logger, level, record)
    return lines


def _started(stage):
    """A Trader whose start-up ran to its end: connected, subscribed, order book read."""
    trader = stage.build()
    trader.connect()
    assert stage.settle(lambda: trader.scheduler is not None), 'the first setup did not finish'
    assert trader.book.get_open_order_count() == len(WORKING_ORDERS)
    return trader


class _Recorded:
    """One of the trader's own subscriptions, disposed for real and said to have been."""

    def __init__(self, inner, log, name):
        self.inner, self.log, self.name = inner, log, name

    def dispose(self):
        self.log.append(f'dispose:{self.name}')
        self.inner.dispose()


def _record_the_stop(stage, trader):
    """Make the two silent steps of the stop visible in the stage's log; nothing is replaced."""
    trader.disposables[:] = [_Recorded(inner, stage.log, f'subscription {index}')
                             for index, inner in enumerate(trader.disposables)]
    real_close = trader.order_tracker.close

    def close(*args, **kwargs):
        stage.log.append('tracker.close')
        return real_close(*args, **kwargs)

    trader.order_tracker.close = close


def _stop_steps(stage) -> list[str]:
    steps = stage.composition
    return steps[steps.index('RPCServer.serve') + 1:]


# --------------------------------------------------------------------------------------------
# A clean stop
# --------------------------------------------------------------------------------------------

class TestShutdownRunsToItsEnd:
    def test_the_socket_is_closed_and_nothing_reconnects(self, stage):
        stage.shorten_runtime_sleeps()                   # a reconnect, if one started, would be quick
        trader = _started(stage)
        ib = trader.client.ib
        stage.run(trader.shutdown())
        assert ib.isConnected() is False and trader.client.ib is ib
        stage.settle(timeout=0.3)                        # thirty shortened backoff sleeps
        assert not getattr(trader, '_reconnecting', False), 'the stop started a reconnect'
        assert stage.gateway.connections == 1 and 'ib.connectAsync' not in stage.log
        assert trader.connected_event not in ib.connectedEvent
        assert trader.disconnected_event not in ib.disconnectedEvent

    def test_every_endpoint_is_stopped_and_rpc_is_closed(self, stage):
        trader = _started(stage)
        stage.run(trader.shutdown())
        stopped = _stop_steps(stage)
        assert {'PubSub.stop', 'MessageBus.stop', 'StrategyRPCClient.close', 'RPCServer.close'} <= set(stopped)
        assert stopped.count('RPCServer.close') == 1

    def test_every_subscription_and_the_order_book_are_disposed(self, stage):
        trader = _started(stage)
        _record_the_stop(stage, trader)
        subscriptions = [f'dispose:{recorded.name}' for recorded in trader.disposables]
        assert len(subscriptions) >= 5                   # positions, portfolio (two), PnL, book, timers
        stage.run(trader.shutdown())
        assert [step for step in _stop_steps(stage) if step.startswith('dispose:')] == subscriptions
        assert trader.book.is_disposed is True

    def test_the_order_tracker_is_flushed_and_closed_after_the_socket_and_after_rpc(self, stage):
        """Closed last: no observation can arrive after the socket is gone, and no submission
        can be journaled after RPC is closed."""
        trader = _started(stage)
        _record_the_stop(stage, trader)
        tracker = trader.order_tracker
        stage.run(trader.shutdown())
        stopped = _stop_steps(stage)
        assert stopped.count('tracker.close') == 1
        assert stopped.index('ib.disconnect') < stopped.index('RPCServer.close') < stopped.index('tracker.close')
        assert tracker._closed.is_set()
        assert not tracker._worker.is_alive() and not tracker._delivery_worker.is_alive()

    def test_a_fill_observed_just_before_the_stop_is_in_the_event_store_afterwards(self, stage):
        trader = _started(stage)
        stage.gateway.report(A_LATER_FILL)                                           # a third order is placed ...
        stage.gateway.report(A_LATER_FILL, status='Filled', filled='40', average_price=171.31)   # ... and fills
        stage.run(trader.shutdown())
        fills = EventStore(trader.duckdb_path).query_since(since=dt.datetime(2020, 1, 1),
                                                           event_type=EventType.ORDER_FILLED)
        assert [(fill.order_id, fill.action, fill.quantity, fill.price, fill.strategy_name, fill.conid)
                for fill in fills] == [(43, 'SELL', 40.0, 171.31, 'orb_amd', 4391)]

    def test_the_client_is_shut_down(self, stage):
        trader = _started(stage)
        client = trader.client
        stage.run(trader.shutdown())
        assert client._shutdown is True
        assert client.positions_subject.is_disposed and client.error_subject.is_disposed

    def test_no_order_is_sent_and_none_is_cancelled(self, stage):
        """Deliberate: the stop and the resting limit stay working at the broker."""
        trader = _started(stage)
        before = len(stage.gateway.requests)
        stage.run(trader.shutdown())
        stage.settle(timeout=0.1)
        during = stage.gateway.requests[before:]
        assert not {'placeOrder', 'cancelOrder', 'globalCancel'} & set(during), during
        assert set(during) <= {'cancelPnL'}

    def test_shutdown_can_be_awaited_from_the_service_loop_without_blocking_it(self, stage):
        """The thread-bound stops (publisher, bus, strategy client, tracker) run off the loop."""
        trader = _started(stage)
        turns = []

        async def stop_while_the_loop_turns():
            import asyncio
            ticker = asyncio.ensure_future(_tick(turns))
            await trader.shutdown()
            ticker.cancel()

        async def _tick(seen):
            import asyncio
            while True:
                seen.append(1)
                await asyncio.sleep(0)

        stage.run(stop_while_the_loop_turns())
        assert len(turns) > 1


# --------------------------------------------------------------------------------------------
# A close that raises
# --------------------------------------------------------------------------------------------

def _make_raise(stage, trader, resource: str) -> BaseException:
    """Make one resource fail when the stop closes it. Returns the error it raises."""
    error = TimeoutError(f'{resource} did not stop')

    def fail(*args, **kwargs):
        stage.log.append(f'raised:{resource}')
        raise error

    class Failing:
        dispose = staticmethod(fail)

    if resource == 'a ticker sink':
        trader.contract_subscriptions['a ticker'] = Failing()
    elif resource == 'the ticker publication':
        trader.zmq_pubsub_contract_subscription = Failing()
    elif resource == 'a subscription':
        trader.disposables.insert(0, Failing())
    elif resource == 'the order book':
        trader.book.dispose = fail
    elif resource == 'the publisher':
        stage.endpoint('PubSub').stop = fail
    elif resource == 'the message bus':
        stage.endpoint('MessageBus').stop = fail
    elif resource == 'the strategy client':
        stage.endpoint('StrategyRPCClient').close = fail
    elif resource == 'the RPC server':
        stage.endpoint('RPCServer').close = fail
    else:
        raise AssertionError(resource)
    return error


BEFORE_RPC_IS_CLOSED = ['a ticker sink', 'the ticker publication', 'a subscription', 'the order book',
                        'the publisher', 'the message bus', 'the strategy client']
BEFORE_THE_TRACKER_IS_CLOSED = BEFORE_RPC_IS_CLOSED + ['the RPC server']


def _stop_with_a_failing(stage, resource):
    trader = _started(stage)
    _record_the_stop(stage, trader)
    error = _make_raise(stage, trader, resource)
    with pytest.raises(TimeoutError, match=str(error)):      # (a copy of it, when it crossed a thread)
        stage.run(trader.shutdown())
    assert f'raised:{resource}' in stage.log
    return trader


def _failed_steps(said) -> list[str]:
    """The closing steps shutdown() said had failed, by the name it gave each, in order."""
    return [message[len('shutdown: closing '):message.index(' failed (')] for level, message in said
            if level == 'error' and message.startswith('shutdown: closing ')]


class TestAResourceThatRaisesOnClose:
    @pytest.mark.parametrize('resource', BEFORE_THE_TRACKER_IS_CLOSED)
    def test_whatever_raises_the_socket_is_already_closed_and_nothing_reconnects(self, stage, resource):
        stage.shorten_runtime_sleeps()
        trader = _stop_with_a_failing(stage, resource)
        assert trader.client.ib.isConnected() is False
        stage.settle(timeout=0.3)
        assert not getattr(trader, '_reconnecting', False) and stage.gateway.connections == 1

    @pytest.mark.parametrize('resource', BEFORE_THE_TRACKER_IS_CLOSED)
    def test_a_close_that_raises_is_logged_by_name_and_every_step_after_it_still_runs(self, stage, resource,
                                                                                      said):
        """BUG-432. It read "today a close that raises ends the stop there": the failing step was
        the last one, RPC stayed open, the tracker was neither flushed nor closed and the client
        was not shut down. Now the failure is said once, by the step's name, and the stop goes on
        to its end in the order of a clean stop."""
        trader = _stop_with_a_failing(stage, resource)
        stopped = _stop_steps(stage)
        assert stopped.count(f'raised:{resource}') == 1
        closed_rpc = 'raised:the RPC server' if resource == 'the RPC server' else 'RPCServer.close'
        assert stopped.index(f'raised:{resource}') <= stopped.index(closed_rpc) < stopped.index('tracker.close')
        assert stopped.count('tracker.close') == 1 and trader.order_tracker._closed.is_set()
        assert trader.client._shutdown is True
        assert _failed_steps(said) == [resource]

    @pytest.mark.parametrize('resource', BEFORE_THE_TRACKER_IS_CLOSED)
    def test_whatever_raised_before_it_the_order_tracker_is_flushed_and_closed(self, stage, resource):
        trader = _stop_with_a_failing(stage, resource)
        assert 'tracker.close' in _stop_steps(stage) and trader.order_tracker._closed.is_set()

    @pytest.mark.parametrize('resource', BEFORE_RPC_IS_CLOSED)
    def test_whatever_raised_before_it_rpc_stops_being_served(self, stage, resource):
        _stop_with_a_failing(stage, resource)
        assert 'RPCServer.close' in _stop_steps(stage)

    def test_two_steps_that_raise_are_both_logged_the_rest_still_runs_and_the_first_error_is_the_one_raised(
            self, stage, said):
        trader = _started(stage)
        _record_the_stop(stage, trader)
        first = _make_raise(stage, trader, 'the order book')
        _make_raise(stage, trader, 'the strategy client')
        with pytest.raises(TimeoutError) as raised:
            stage.run(trader.shutdown())
        assert raised.value is first                             # the book is disposed on the loop: no copy
        assert _failed_steps(said) == ['the order book', 'the strategy client']
        stopped = _stop_steps(stage)
        assert {'PubSub.stop', 'MessageBus.stop', 'RPCServer.close', 'tracker.close'} <= set(stopped)
        assert stopped.index('raised:the strategy client') < stopped.index('RPCServer.close') < stopped.index(
            'tracker.close')
        assert trader.order_tracker._closed.is_set() and trader.client._shutdown is True

    def test_when_every_step_raises_the_order_record_is_still_closed_and_the_first_error_is_raised(
            self, stage, said):
        """Every resource of the stop fails, the order record's own close and the client's
        shutdown included. Each is tried once, in the order of a clean stop; the tracker's real
        close has still run (the failure is raised after it)."""
        trader = _started(stage)
        _record_the_stop(stage, trader)
        first = _make_raise(stage, trader, BEFORE_THE_TRACKER_IS_CLOSED[0])
        for resource in BEFORE_THE_TRACKER_IS_CLOSED[1:]:
            _make_raise(stage, trader, resource)
        recorded_close = trader.order_tracker.close

        def close_then_fail():
            recorded_close()
            stage.log.append('raised:the order record')
            raise OSError('the journal could not be closed')

        async def client_fails():
            stage.log.append('raised:the IB client')
            raise RuntimeError('the client did not shut down')

        trader.order_tracker.close = close_then_fail
        trader.client.shutdown = client_fails
        with pytest.raises(TimeoutError) as raised:
            stage.run(trader.shutdown())
        assert raised.value is first                             # a ticker sink is disposed on the loop
        everything = BEFORE_THE_TRACKER_IS_CLOSED + ['the order record', 'the IB client']
        assert _failed_steps(said) == everything
        stopped = _stop_steps(stage)
        assert [step[len('raised:'):] for step in stopped if step.startswith('raised:')] == everything
        assert stopped.index('raised:the RPC server') < stopped.index('tracker.close')
        assert trader.order_tracker._closed.is_set()
        assert trader.client.ib.isConnected() is False


# --------------------------------------------------------------------------------------------
# A stop before the start has finished
# --------------------------------------------------------------------------------------------

class TestAStopBeforeTheStartHasBuiltEverything:
    def test_a_trader_that_never_connected_is_shut_down_without_raising(self, stage):
        """It has no IB client and no request server (the constructor only declares them): both
        are skipped - shutdown used to raise AttributeError at its second statement - and the
        order record is closed. It goes on having no ``client``."""
        trader = stage.build()
        tracker = trader.order_tracker
        stage.run(trader.shutdown())
        assert tracker._closed.is_set()
        assert not hasattr(trader, 'client') and not hasattr(trader, 'zmq_rpc_server')
        assert stage.log == [] and stage.endpoints == {}

    def test_a_stop_acted_on_while_the_start_is_inside_its_ib_connect_closes_the_socket_and_the_order_record(
            self, stage):
        """trader_service's signal handler runs on the loop, and the synchronous IB connect of
        the start RUNS the loop: a stop can be acted on inside it, when the IB client exists and
        no request server does. What the start does once its connect returns to a Trader that
        has been shut down is not under test."""
        trader = stage.build()
        connect_as_staged, stops = IB.connect, []

        def connect_and_be_stopped(ib, *args, **kwargs):
            connected = connect_as_staged(ib, *args, **kwargs)
            try:
                stage.run(trader.shutdown())
                stops.append('returned')
            except BaseException as error:               # noqa: BLE001 - the outcome is the assertion
                stops.append(error)
            return connected

        stage.monkeypatch.setattr(IB, 'connect', connect_and_be_stopped)
        with contextlib.suppress(Exception):
            trader.connect()
        assert stops == ['returned']
        assert 'RPCServer' not in stage.endpoints and 'RPCServer.close' not in stage.log
        assert 'ib.disconnect' in stage.log and trader.client.ib.isConnected() is False
        assert trader.order_tracker._closed.is_set() and trader.client._shutdown is True


# --------------------------------------------------------------------------------------------
# An order record whose flush gives up
# --------------------------------------------------------------------------------------------

def _order_record_lines(said) -> list:
    return [(level, message) for level, message in said
            if message.startswith('shutdown: the order record was closed with ')]


def _report_on_the_loop(stage, order, **status) -> None:
    """As a socket delivers it: inside the loop, where the tracker waits for no write."""
    async def report():
        stage.gateway.report(order, **status)

    stage.run(report())


def _close_gives_up_quickly(trader, timeout: float = 0.2) -> None:
    """The stop calls ``close()`` with its 5 s; here the same close gives up after ``timeout``."""
    real_close = trader.order_tracker.close
    trader.order_tracker.close = lambda: real_close(timeout)


def _stuck(*args, **kwargs):
    raise OSError('database is locked')


class TestAnOrderRecordWhoseFlushGivesUp:
    """The go-ahead part of decision 137 (BUG-194): the tracker's close ignores its flush's
    answer, so a stop that left something unwritten said nothing. One line now says what."""

    def test_order_events_not_yet_in_the_journal_are_said_at_error(self, stage, said):
        trader = _started(stage)
        tracker = trader.order_tracker
        assert tracker.flush()
        tracker._persist_observation = _stuck                    # the journal cannot be written
        _report_on_the_loop(stage, A_LATER_FILL)
        _report_on_the_loop(stage, A_LATER_FILL, status='Filled', filled='40', average_price=171.31)
        assert tracker.health['pending'] >= 1
        _close_gives_up_quickly(trader)
        stage.run(trader.shutdown())                             # said, not raised
        left = tracker.health['pending']
        assert left >= 1
        (level, message), = _order_record_lines(said)
        assert level == 'error'
        assert f'with {left} broker order event(s) not yet in the journal' in message
        assert tracker._closed.is_set() and trader.client._shutdown is True

    def test_only_audit_copies_not_yet_delivered_are_said_at_warning(self, stage, said):
        trader = _started(stage)
        tracker = trader.order_tracker
        assert tracker.flush()
        tracker._deliver = _stuck                                # the event store cannot be written
        _report_on_the_loop(stage, A_LATER_FILL)
        _report_on_the_loop(stage, A_LATER_FILL, status='Filled', filled='40', average_price=171.31)
        assert stage.settle(lambda: tracker.health['pending'] == 0 and tracker._pending_outbox(), timeout=5.0), \
            'the fill never reached the journal'
        _close_gives_up_quickly(trader)
        stage.run(trader.shutdown())
        (level, message), = _order_record_lines(said)
        assert level == 'warning'
        assert 'audit copies not yet delivered' in message and 'the next start delivers' in message
        assert tracker.health['pending'] == 0 and tracker._pending_outbox()

    def test_a_stop_that_wrote_everything_says_neither(self, stage, said):
        trader = _started(stage)
        _report_on_the_loop(stage, A_LATER_FILL)
        _report_on_the_loop(stage, A_LATER_FILL, status='Filled', filled='40', average_price=171.31)
        stage.run(trader.shutdown())
        assert _order_record_lines(said) == []
        assert not [message for level, message in said if 'could not be read' in message]

    def test_a_tracker_that_cannot_be_asked_does_not_fail_the_stop(self, stage, said):
        trader = _started(stage)
        tracker = trader.order_tracker
        real_close = tracker.close

        def close_and_then_be_unreadable():
            real_close()
            tracker._pending_outbox = _stuck

        tracker.close = close_and_then_be_unreadable
        stage.run(trader.shutdown())                             # does not raise
        assert _order_record_lines(said) == [] and tracker._closed.is_set()
        assert [level for level, message in said
                if message.startswith('shutdown: what the order record left unwritten could not be read')
                ] == ['warning']


# --------------------------------------------------------------------------------------------
# A reconnect that is already running
# --------------------------------------------------------------------------------------------

def _stop_while_a_reconnect_is_waiting(stage, backoff_s: float = 1.0):
    stage.shorten_runtime_sleeps(backoff_s)                          # the first backoff: 1 s instead of 2 s
    trader = _started(stage)
    trader.client.ib.client.conn.connection_lost(None)               # the peer closes the socket
    assert stage.settle(lambda: getattr(trader, '_reconnecting', False) is True, timeout=5.0)
    assert 'ib.connectAsync' not in stage.log                        # still in its first backoff sleep
    stage.run(trader.shutdown())
    return trader


def test_a_reconnect_that_was_waiting_when_the_stop_began_ends_without_connecting(stage):
    """BUG-433. It read "today a reconnect that was waiting when the stop began connects again
    afterwards": shutdown() detached the handlers so that ITS disconnect started no reconnect,
    but a reconnect loop that was already running was neither cancelled nor told to stop. It
    opened a new connection and kept retrying the setup of a Trader whose subscriptions were
    disposed. Now the stop is said before the socket is closed and the loop reads it after its
    wait: it returns, and no connection is made."""
    trader = _stop_while_a_reconnect_is_waiting(stage)
    assert stage.settle(lambda: not trader._reconnecting, timeout=10.0), 'the loop outlived its backoff wait'
    stage.settle(timeout=0.3)
    assert stage.gateway.connections == 1 and 'ib.connectAsync' not in stage.log
    assert trader.client.ib.isConnected() is False and trader.client._shutdown is True
    assert trader.order_tracker._closed.is_set()


def test_after_shutdown_returned_no_connection_to_the_gateway_is_made(stage):
    _stop_while_a_reconnect_is_waiting(stage)
    stage.settle(lambda: 'ib.connectAsync' in stage.log, timeout=5.0)     # five backoff sleeps, or until it does
    assert stage.gateway.connections == 1 and 'ib.connectAsync' not in stage.log


# --------------------------------------------------------------------------------------------
# IBAIORx.shutdown
# --------------------------------------------------------------------------------------------

class TestTheClientShutsDown:
    def test_it_closes_the_socket_and_disposes_every_stream(self, stage):
        trader = _started(stage)
        client, ib = trader.client, trader.client.ib
        history, filters = [], []
        client.history_worker.shutdown = lambda: history.append('shutdown')
        client.error_disposables[7] = SimpleNamespace(dispose=lambda: filters.append(7))    # a quote's error filter
        stage.run(client.shutdown())
        assert ib.isConnected() is False and stage.composition[-1] == 'ib.disconnect'
        assert client._shutdown is True and history == ['shutdown'] and filters == [7]
        for subject in (client.market_data_subject, client.historical_data_subject, client.bars_data_subject,
                        client.positions_subject, client.portfolio_subject, client.trades_subject,
                        client._contracts_source, client.error_subject):
            assert subject.is_disposed
        with pytest.raises(DisposedException):
            client.error_subject.subscribe(lambda error: None)

    def test_it_ends_the_market_data_recovery_loop(self, stage):
        """The 10197 retry loop runs `while not self._shutdown`: a stop must end it."""
        trader = _started(stage)
        client = trader.client
        client._md_retry_interval = 0.01

        async def start_the_loop():
            client._ensure_md_retry_task()

        stage.run(start_the_loop())
        loop_task = client._md_retry_task
        assert loop_task is not None and not loop_task.done()
        stage.run(client.shutdown())
        assert stage.settle(loop_task.done, timeout=5.0), 'the recovery loop outlived the shutdown'

    def test_a_second_shutdown_does_nothing(self, stage):
        trader = _started(stage)
        client = trader.client
        stage.run(client.shutdown())
        steps = list(stage.log)
        stage.run(client.shutdown())
        assert stage.log == steps and client._shutdown is True

    def test_a_client_that_never_connected_has_nothing_to_shut_down(self, stage):
        from trader.listeners.ibreactive import IBAIORx
        client = IBAIORx('127.0.0.1', 1, 905, ib_account=PAPER_ACCOUNT)
        stage.start_loop()
        stage.run(client.shutdown())
        assert client.error_subject.is_disposed is False and stage.log == []


def test_premise_a_voluntary_disconnect_of_a_ready_ib_async_connection_emits_the_disconnected_event(stage):
    """What 'nothing reconnects' above rests on: if ``IB.disconnect()`` stopped emitting
    ``disconnectedEvent``, a shutdown that forgot to detach its handlers would look the same."""
    trader = _started(stage)
    ib = trader.client.ib
    emitted = []
    ib.disconnectedEvent += lambda: emitted.append('disconnectedEvent')
    ib.disconnectedEvent -= trader.disconnected_event
    ib.disconnect()
    assert emitted == ['disconnectedEvent'] and ib.isConnected() is False


def test_premise_the_gateway_knows_an_order_and_a_cancel_when_it_sees_one(stage):
    """What 'no order is sent and none is cancelled' rests on: the names the scripted gateway
    gives to the three requests that would be one."""
    from ib_async import Stock

    from trader.common.ib_compat import new_limit_order
    trader = _started(stage)
    ib = trader.client.ib
    before = len(stage.gateway.requests)
    trade = ib.placeOrder(Stock(conId=4391, symbol='AMD', exchange='SMART', currency='USD'),
                          new_limit_order('BUY', 3, 151.25, tif='DAY', account=PAPER_ACCOUNT))
    ib.cancelOrder(trade.order)
    ib.reqGlobalCancel()
    assert stage.gateway.requests[before:] == ['placeOrder', 'cancelOrder', 'globalCancel']
