"""A subscription setup that fails at the FIRST connect (verification plan, wave 2: G95, BUG-69).

At start-up ``Trader.connect()`` attaches ``connected_event`` to IB's ``connectedEvent`` and IB
fires it at the end of the handshake; eventkit turns the coroutine into a task that
``connect()`` never awaits. ``setup_subscriptions`` asks for the positions and the open orders
with a 30 s bound each. If either goes unanswered, the ``TimeoutError`` ends in that task and
nothing runs the setup again: the retry exists only inside the reconnect loop. The process keeps
serving RPC half-wired.

Everything here runs through the REAL ``Trader.connect()`` on ``tests/trader_connect_harness.py``:
the real IBAIORx and ``ib_async`` IB, with a scripted gateway that stays silent on one request.
Two liberties, both about time and both stated where they are taken: the 30 s request bound is
0.5 s, and the reconnect loop's backoff sleeps are 10 ms.

    * today's outcome is pinned BY NAME (the tests called ``test_today_...``): they describe what
      the defect leaves behind, they do not endorse it;
    * what the service should do instead - retry until it is set up, or exit non-zero - is one
      ``xfail(strict)`` test naming BUG-69. Which of the two is owner decision 21.
"""
import gc
import traceback

import pytest

import trader.trader_service as trader_service
from trader_connect_harness import DENIED_SYMBOL, MAX_OPEN_ORDERS, POSITIONS, Stage

REQUEST_BOUND_S = 0.5


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    stage.gateway.positions = POSITIONS         # the account is NOT flat: 140 AMD long, 40 AAPL short
    stage.shorten_request_bounds(REQUEST_BOUND_S)
    yield stage
    stage.close()


def _set_up(trader) -> bool:
    """The first setup ran to its end on the connection the trader holds."""
    return (trader.scheduler is not None
            and getattr(trader, '_positions_synced_ib', None) is trader.client.ib)


def _connect_and_let_the_first_setup_fail(stage, unanswered: str):
    stage.gateway.silent = {unanswered}
    trader = stage.build()
    trader.connect()
    # Until nothing is left running: the request bound is short, the timeout below only limits a wrong outcome.
    assert stage.settle(lambda: unanswered in stage.gateway.requests and not stage.pending_tasks(), timeout=10.0)
    gc.collect()                                 # asyncio reports an unretrieved exception when the task dies
    return trader


UNANSWERED = pytest.mark.parametrize('unanswered', ['positions', 'openOrders'])


class TestTodayAFailedFirstSetupIsNeverRunAgain:
    @UNANSWERED
    def test_today_the_setup_is_attempted_once_and_nothing_is_left_that_could_retry_it(self, stage, unanswered):
        trader = _connect_and_let_the_first_setup_fail(stage, unanswered)
        stage.settle(timeout=5 * REQUEST_BOUND_S)          # five more request bounds: still nothing
        assert stage.gateway.requests.count(unanswered) == 1
        assert stage.gateway.connections == 1
        assert stage.pending_tasks() == []
        assert not getattr(trader, '_reconnecting', False)
        assert _set_up(trader) is False

    @UNANSWERED
    def test_today_the_only_report_is_a_task_exception_nobody_retrieved(self, stage, unanswered):
        _connect_and_let_the_first_setup_fail(stage, unanswered)
        (report,) = stage.unhandled
        assert report['message'] == 'Task exception was never retrieved'
        assert isinstance(report['exception'], TimeoutError)
        frames = [frame.name for frame in traceback.extract_tb(report['exception'].__traceback__)]
        assert frames[:2] == ['connected_event', 'setup_subscriptions']

    @UNANSWERED
    def test_today_the_process_keeps_serving_rpc_and_every_status_flag_reads_healthy(self, stage, unanswered):
        trader = _connect_and_let_the_first_setup_fail(stage, unanswered)
        assert stage.composition[-1] == 'RPCServer.serve'           # served, and never closed since
        status = trader.status()
        assert status['ib_connected'] is True and status['ib_upstream_connected'] is True
        assert status['ib_answering'] is None                       # no probe ever ran, and none will

    @UNANSWERED
    def test_today_no_pulse_no_pnl_pump_and_no_replay_retry_exist(self, stage, unanswered):
        """All three are scheduled at the very end of the setup, on a scheduler that is created
        there: without it there is no link probe, no farm alert and no stale-proposal sweep either."""
        trader = _connect_and_let_the_first_setup_fail(stage, unanswered)
        assert trader.scheduler is None

    @UNANSWERED
    def test_today_the_tracker_is_wired_and_opens_are_not_held_back_by_a_pending_replay(self, stage, unanswered):
        """The order tracker is attached and its replay finished BEFORE the request that failed,
        so the one start-up guard that refuses opens ('replay required') is already released."""
        trader = _connect_and_let_the_first_setup_fail(stage, unanswered)
        ib = trader.client.ib
        assert trader.order_tracker.on_trade in ib.orderStatusEvent
        assert trader.order_tracker.on_execution in ib.execDetailsEvent
        assert trader._execution_history_ready is True
        assert trader.order_tracker.health['replay_required'] is False

    def test_today_with_positions_unanswered_the_book_reads_as_empty(self, stage):
        trader = _connect_and_let_the_first_setup_fail(stage, 'positions')
        assert not hasattr(trader, '_positions_synced_ib')
        assert trader.get_positions() == []              # the account holds two positions
        assert trader.disposables == []

    def test_today_with_open_orders_unanswered_the_positions_are_in_and_the_order_book_was_never_read(self, stage):
        trader = _connect_and_let_the_first_setup_fail(stage, 'openOrders')
        assert trader._positions_synced_ib is trader.client.ib
        assert sorted(float(position.position) for position in trader.get_positions()) == [-40.0, 140.0]
        assert trader.book.get_open_order_count() == 0
        assert len(trader.disposables) > 0               # what was subscribed before the failure stays subscribed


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
    """The retry that exists. After a clean start the socket drops; the first positions request
    of the new connection goes unanswered; the reconnect loop runs the setup again."""
    stage.shorten_runtime_sleeps()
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


@pytest.mark.xfail(strict=True, reason=(
    'BUG-69: a subscription setup that fails at the first connect is never retried; the process '
    'keeps serving RPC with no pulse, no position sync and no order book (retry or exit: owner decision 21)'))
def test_after_a_failed_first_setup_the_service_retries_until_it_is_set_up_or_exits_non_zero(stage):
    """Through ``trader_service.main``, the real entry point: the first positions request goes
    unanswered, every later one is answered. Within the bound the service must either have set
    itself up, or have ended with a non-zero status for the supervisor to restart it."""
    stage.gateway.silent, stage.gateway.silent_times = {'positions'}, 1
    stage.shorten_runtime_sleeps()
    observed = {}

    async def watch():
        await stage.wait_until(lambda: _set_up(stage.trader), timeout=3.0)
        observed['set_up'] = _set_up(stage.trader)

    ended = stage.serve(trader_service, watch, simulation=False, debug=False, config=stage.write_config())
    assert observed.get('set_up') is True or ended.code != 0, (
        f'the first setup failed and the service neither retried it nor exited: {ended}')
