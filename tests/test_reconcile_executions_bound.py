"""The reconciliation's request for executions is bounded (BUG-438).

``mmr reconcile``, and the one-off reconciliation eight seconds after every
start, ask IB for the day's executions. Until 2026-12-15
``IBAIORx.get_executions`` was a bare wait on the library's request: a gateway
that never answered it left the start-up reconciliation waiting for ever (no
line in the log, not even that it had failed) and every ``mmr reconcile``
waiting until the command line gave up after 30 s - each one leaving its
handler, and the one of the RPC server's 64 request slots that handler holds,
behind in trader_service until the socket next closed.

The same request has 5 s in the start-up replay
(``execution_replay.replay_execution_history``), and the open-orders read
beside it has 15 s. Stated here, on the real ``Trader`` and the real
``IBAIORx`` over real ib_async, with a gateway that exists only in memory and
a clock that jumps from timer to timer (``tests/reconnect_harness.py``):

  1. the request is given up after exactly 5 s, with a timeout that says what
     was not answered (``asyncio.TimeoutError`` alone has no text);
  2. the reconciliation then returns - at 5 s - and its report names the
     executions as the one input it could not read;
  3. with the open-orders request unanswered as well the whole report is back
     after 15 + 5 = 20 s, inside the command line's 30 s;
  4. the one-shot start-up reconciliation ends, and its log says once why the
     executions were not read;
  5. the request given up on leaves nothing waiting in ib_async - the next
     one is answered with its own answer - and the RPC server's request slot
     is given back when the handler returns;
  6. (control) an answered request is what it was: no wait, the same report;
  7. nothing is placed or cancelled on the way.
"""
import asyncio
import inspect
import logging

import pytest

from reconnect_harness import LinkWorld, stock
from trader.listeners.ibreactive import IBAIORx
from trader.messaging import clientserver
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading import execution_replay

AAPL = stock(265598, 'AAPL')

#: What the report (and the log) say of an executions request nobody answered.
NOT_ANSWERED = 'IB did not answer the request for executions within 5s'
#: Virtual seconds a test is prepared to wait for something that should take 5 or 20.
PATIENCE_S = 600.0


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    world.hold(AAPL, 100.0, 150.25)
    world.start()
    yield world
    world.close()


def _timed(world, awaitable):
    """(result or the exception raised, virtual seconds it took)."""
    started = world.loop.time()

    async def bounded():
        try:
            return await asyncio.wait_for(awaitable, PATIENCE_S)
        except BaseException as ex:      # noqa: BLE001 - the exception is what is asserted
            return ex

    outcome = world.run(bounded())
    return outcome, world.loop.time() - started


def _sent(world, *names):
    return [name for name in world.gateway.session.names() if name in names]


# --------------------------------------------------------------------------- the limit itself

def test_the_limit_is_the_start_up_replays_and_two_unanswered_reads_fit_the_command_lines_limit():
    replay_limit = inspect.signature(execution_replay.replay_execution_history).parameters['timeout'].default
    assert IBAIORx.EXECUTIONS_TIMEOUT_S == replay_limit == 5.0
    cli_limit = inspect.signature(MMR.__init__).parameters['timeout'].default
    open_orders_limit = 15.0             # IBAIORx.get_open_orders; measured in the test of both reads below
    assert open_orders_limit + IBAIORx.EXECUTIONS_TIMEOUT_S < cli_limit == 30


def test_an_executions_request_nobody_answers_is_given_up_after_five_seconds_and_says_so(world):
    world.gateway.unanswered['executions'] = 1
    outcome, took = _timed(world, world.client.get_executions())
    assert isinstance(outcome, asyncio.TimeoutError), outcome
    assert took == 5.0
    assert str(outcome) == NOT_ANSWERED
    assert world.gateway.session.outcomes_of('executions')[-1] == 'silent'


def test_an_answered_executions_request_takes_no_time_and_answers_what_it_did(world):
    outcome, took = _timed(world, world.client.get_executions())
    assert (outcome, took) == ([], 0.0)


# --------------------------------------------------------------------------- the reconciliation

def test_the_reconciliation_returns_at_the_limit_and_names_the_executions_as_unread(world, caplog):
    healthy, took = _timed(world, world.trader.reconcile_with_broker())
    assert took == 0.0 and (healthy['incomplete'], healthy['unreadable']) == (False, {})

    world.gateway.unanswered['executions'] = 1
    before = _sent(world, 'placeOrder', 'cancelOrder')
    with caplog.at_level(logging.WARNING):
        report, took = _timed(world, world.trader.reconcile_with_broker())
    assert isinstance(report, dict), report
    assert took == 5.0
    assert report['incomplete'] is True
    assert report['unreadable'] == {'executions': f'TimeoutError: {NOT_ANSWERED}'}
    unread = [f for f in report['findings'] if f['kind'] == 'input_unreadable']
    assert len(unread) == 1 and unread[0]['severity'] == 'warning'
    assert unread[0]['detail'].startswith(f"IB's executions could not be read (TimeoutError: {NOT_ANSWERED}): ")
    # every other read was made and answered: the rest of the report is the healthy one's
    assert report['ib_executions'] == 0
    assert {key: report[key] for key in ('checked_proposals', 'checked_positions', 'ib_open_orders')} == {
        key: healthy[key] for key in ('checked_proposals', 'checked_positions', 'ib_open_orders')}
    assert [f for f in report['findings'] if f['kind'] != 'input_unreadable'] == healthy['findings']
    said = [record.getMessage() for record in caplog.records
            if record.getMessage().startswith('reconcile: get_executions failed')]
    assert said == [f'reconcile: get_executions failed: {NOT_ANSWERED}']
    assert _sent(world, 'placeOrder', 'cancelOrder') == before          # it places and cancels nothing


def test_with_the_open_orders_unanswered_as_well_the_report_is_back_inside_the_command_lines_limit(world):
    world.gateway.unanswered['allOpenOrders'] = 1
    world.gateway.unanswered['executions'] = 1
    report, took = _timed(world, world.trader.reconcile_with_broker())
    assert isinstance(report, dict), report
    assert took == 20.0 < inspect.signature(MMR.__init__).parameters['timeout'].default
    assert report['incomplete'] is True
    assert report['unreadable'] == {
        'open_orders': 'TimeoutError (no reply within the request deadline)',
        'executions': f'TimeoutError: {NOT_ANSWERED}'}
    assert sorted(f['kind'] for f in report['findings'] if f['kind'] == 'input_unreadable') == ['input_unreadable'] * 2


# --------------------------------------------------------------------------- the one-shot at start

def test_the_start_up_reconciliation_ends_and_says_once_that_the_executions_were_not_read(tmp_path, monkeypatch, caplog):
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        world.hold(AAPL, 100.0, 150.25)
        trader = world.trader
        trader._startup_reconciled = False           # the world switches the one-shot off; this test is about it
        real, ended = trader.reconcile_with_broker, []

        async def recorded():
            report = await real()
            ended.append((world.loop.time(), report))
            return report

        trader.reconcile_with_broker = recorded
        world.start()
        started = world.loop.time()
        world.gateway.unanswered['executions'] = 1   # after the setup's own replay: only the one-shot meets it
        with caplog.at_level(logging.WARNING):
            world.advance(8 + 60)
        assert [at for at, _report in ended] == [started + 8 + 5]
        report = ended[0][1]
        assert report['incomplete'] is True and list(report['unreadable']) == ['executions']
        lines = [record.getMessage() for record in caplog.records]
        assert [line for line in lines if line.startswith('reconcile: get_executions failed')] == [
            f'reconcile: get_executions failed: {NOT_ANSWERED}']
        assert not [line for line in lines if line.startswith('startup reconciliation failed')]
        assert world.errors == []
    finally:
        world.close()


# --------------------------------------------------------------------------- nothing left behind

def test_the_request_given_up_on_leaves_nothing_waiting_in_the_library_and_the_next_is_answered(world):
    requests = world.ib.wrapper.requests
    live_before = len(requests)
    world.gateway.unanswered['executions'] = 1
    outcome, took = _timed(world, world.client.get_executions())
    assert isinstance(outcome, asyncio.TimeoutError) and took == 5.0, (outcome, took)
    abandoned = world.gateway.session.asked('executions')[-1]       # the request id it went out under
    assert requests.find_by_reqid(abandoned) is None and len(requests) == live_before
    # a number of its own: the next request is another one, and its answer is its own
    outcome, took = _timed(world, world.client.get_executions())
    assert (outcome, took) == ([], 0.0)
    assert world.gateway.session.asked('executions')[-1] != abandoned
    assert len(requests) == live_before


def test_the_rpc_servers_request_slot_is_given_back_when_the_reconciliation_has_given_up(world):
    """``RPCServer._dispatch`` holds one of the server's request slots until
    the handler ends. The real dispatch, with one slot, around the real RPC
    method: the slot is free again at the limit."""
    api = TraderServiceApi(world.trader)
    server = object.__new__(clientserver.RPCServer)
    server._request_slots = asyncio.Semaphore(1)
    answered = []

    async def handle(client_id, request):
        answered.append(await api.reconcile_with_broker())

    server._handle_request = handle
    world.gateway.unanswered['executions'] = 1

    async def one_request():
        await server._request_slots.acquire()        # as _serve_loop does before it reads a request
        task = asyncio.ensure_future(server._dispatch([b'client', clientserver.pack(('reconcile_with_broker', [], {}))]))
        await asyncio.sleep(IBAIORx.EXECUTIONS_TIMEOUT_S - 0.5)
        held = server._request_slots.locked()
        await asyncio.sleep(1.0)
        free = not server._request_slots.locked()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return held, free

    assert world.run(one_request()) == (True, True)
    assert len(answered) == 1 and list(answered[0]['unreadable']) == ['executions']
