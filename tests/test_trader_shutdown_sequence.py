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

Two things do not hold today and are pinned BY NAME (``test_today_...``), with the property
stated as ``xfail(strict)`` 'decision needed: 21' (the reconnect and stop contract):
a close that raises ends shutdown there, before RPC is closed and the tracker flushed; and a
reconnect that was already waiting when the stop began connects again afterwards.
"""
import datetime as dt
from types import SimpleNamespace

import pytest
from reactivex.internal.exceptions import DisposedException

from trader.data.event_store import EventStore, EventType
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


class TestAResourceThatRaisesOnClose:
    @pytest.mark.parametrize('resource', BEFORE_THE_TRACKER_IS_CLOSED)
    def test_whatever_raises_the_socket_is_already_closed_and_nothing_reconnects(self, stage, resource):
        stage.shorten_runtime_sleeps()
        trader = _stop_with_a_failing(stage, resource)
        assert trader.client.ib.isConnected() is False
        stage.settle(timeout=0.3)
        assert not getattr(trader, '_reconnecting', False) and stage.gateway.connections == 1

    @pytest.mark.parametrize('resource', BEFORE_THE_TRACKER_IS_CLOSED)
    def test_today_a_close_that_raises_ends_the_stop_there(self, stage, resource):
        """Pinned by name, not endorsed: there is no try / finally in shutdown(). What comes
        after the failing step - closing RPC, flushing the tracker, shutting the client down -
        does not happen (trader_service then logs the error and stops the loop)."""
        trader = _stop_with_a_failing(stage, resource)
        stopped = _stop_steps(stage)
        assert stopped[-1] == f'raised:{resource}'
        assert 'tracker.close' not in stopped and not trader.order_tracker._closed.is_set()
        assert trader.client._shutdown is False
        if resource in BEFORE_RPC_IS_CLOSED:
            assert 'RPCServer.close' not in stopped

    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: 21 (shutdown() has no try / finally: a close that raises skips the order '
        'tracker\'s flush and close, leaving non-terminal journal rows behind - the input of G92)'))
    @pytest.mark.parametrize('resource', BEFORE_THE_TRACKER_IS_CLOSED)
    def test_whatever_raised_before_it_the_order_tracker_is_flushed_and_closed(self, stage, resource):
        trader = _stop_with_a_failing(stage, resource)
        assert 'tracker.close' in _stop_steps(stage) and trader.order_tracker._closed.is_set()

    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: 21 (shutdown() has no try / finally: a close that raises before the RPC '
        'server is closed leaves it serving)'))
    @pytest.mark.parametrize('resource', BEFORE_RPC_IS_CLOSED)
    def test_whatever_raised_before_it_rpc_stops_being_served(self, stage, resource):
        _stop_with_a_failing(stage, resource)
        assert 'RPCServer.close' in _stop_steps(stage)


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


def test_today_a_reconnect_that_was_waiting_when_the_stop_began_connects_again_afterwards(stage):
    """Pinned by name, not endorsed: shutdown() detaches the handlers so that ITS disconnect
    starts no reconnect, but a reconnect loop that is already running is neither cancelled nor
    told to stop. It opens a new connection and keeps retrying the setup of a Trader whose
    subscriptions are disposed (in the service: until graceful_shutdown cancels it, 5 s later)."""
    trader = _stop_while_a_reconnect_is_waiting(stage)
    assert stage.settle(lambda: 'ib.connectAsync' in stage.log, timeout=10.0)
    assert stage.gateway.connections == 2
    assert trader._reconnecting is True
    assert trader.order_tracker._closed.is_set()                     # nothing would journal what it now observes


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: 21 (a reconnect loop already running when shutdown() begins is not stopped: '
    'it reconnects after shutdown returned)'))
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
