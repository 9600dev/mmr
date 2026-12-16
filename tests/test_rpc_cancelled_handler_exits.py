"""Exits whose RPC handler ends cancelled: the differential (BUG-140).

``RPCServer._handle_request`` answers a request whose handler ended in
``CancelledError`` while nobody cancelled the request itself (work the handler
was waiting for was withdrawn). Before the repair such a request got no reply
and its caller read its own timeout; now the caller reads the same thing - a
``TimeoutError`` that says "outcome UNKNOWN" - at once
(tests/test_rpc_request_slots.py holds the answer itself, rule by rule).

Every order goes through that server, so this file is the acceptance test that
the repair changes nothing for an exit. Each kind of exit below is sent the way
a caller sends it - a real ``RPCClient``, the wire, a real ``RPCServer``, the
real ``TraderServiceApi`` handlers and behind them the Trader on its
durable-intent branch (the splitter, the gate, the reduction coordinator, the
chokepoint, the audit writer) - in the two states the repair newly reports:

    before   the handler's work is withdrawn before the order path has run;
    after    the order path has run to its end (whatever it sends is at the
             broker) and the work is withdrawn then, so the handler still ends
             cancelled.

What reaches the broker (orders, their statuses, cancels), and what the caller
is left with, is compared with one table, ``EXPECTED``.

The table is what the tree BEFORE the repair does (ec19a4fd): this file uses
nothing the repair added and passes there unchanged, cell for cell - there the
caller's ``TimeoutError`` is its own, after ``CALLER_WAITS_S``. Passing on both
trees is the differential. To compare everything else an exit leaves behind,
old tree against new, run it on each with
``MMR_EXIT_DIFFERENTIAL_DUMP=<file>`` and compare the two files. Measured, 22
cells: the two files are identical, byte for byte (the old tree takes 35 s
over them, waiting out the caller's timeout in each; the new one 1.5 s).

HARM: a close, a stop or a strategy's exit that does not go out, goes out
smaller or twice, or cancels a working stop it would not have cancelled,
because the request that carried it ended cancelled inside its handler.
"""

from __future__ import annotations

import asyncio
import json
import os

import pytest
import zmq

from gate_harness import audit, shut_down, submissions
from test_account_rows_order_paths import _sent, _trader
from trader.messaging.clientserver import RPCClient, RPCHandler, RPCServer, rpcmethod
from trader.messaging.trader_service_api import TraderServiceApi

# How long the caller waits for a reply. On the tree before the repair every
# call in this file waits it out; with the repair none does.
CALLER_WAITS_S = 1.5

STATES = ['before', 'after']


async def _withdrawn_work():
    """Work that something else cancels: what a handler awaits when a broker
    request it is a follower of is withdrawn (ib_async 3 cancels the awaiter
    and all followers). Nobody cancels the request's own task."""
    loop = asyncio.get_running_loop()
    work = loop.create_future()
    loop.call_soon(work.cancel)
    return await work


class _OrderEntry(RPCHandler):
    """The trader's order entry points, each ending cancelled: the real handler
    is run (or, in state ``before``, never reached) and the request then waits
    for work that is withdrawn."""

    def __init__(self, api: TraderServiceApi, state: str):
        self.api = api
        self.state = state
        self.entered = 0

    async def _through(self, name: str, args, kwargs):
        self.entered += 1
        if self.state == 'before':
            await _withdrawn_work()
        result = await getattr(self.api, name)(*args, **kwargs)
        await _withdrawn_work()
        return result  # never reached: the request ends cancelled

    @rpcmethod
    async def place_expressive_order(self, *args, **kwargs):
        return await self._through('place_expressive_order', args, kwargs)

    @rpcmethod
    async def place_order_simple(self, *args, **kwargs):
        return await self._through('place_order_simple', args, kwargs)

    @rpcmethod
    async def place_standalone_order(self, *args, **kwargs):
        return await self._through('place_standalone_order', args, kwargs)

    @rpcmethod
    async def emergency_close_position(self, *args, **kwargs):
        return await self._through('emergency_close_position', args, kwargs)


class _Stack:
    """A real server on the test's loop in front of the harness trader, and a
    real client; ``send`` is one call as a caller makes it."""

    def __init__(self, trader, state: str):
        with zmq.Context() as probe:                      # an ephemeral port nobody else holds
            sock = probe.socket(zmq.ROUTER)
            port = sock.bind_to_random_port('tcp://127.0.0.1')
            sock.close(linger=0)
        self.api = TraderServiceApi(trader)
        self.entry = _OrderEntry(self.api, state)
        self.server = RPCServer[_OrderEntry](
            instance=self.entry, zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=port)
        self.client = RPCClient[_OrderEntry](zmq_server_address='tcp://127.0.0.1', zmq_server_port=port)
        self.readings: list = []

    async def start(self) -> None:
        await self.server.serve()
        await self.client.connect()

    async def send(self, method: str, *args, **kwargs) -> None:
        """The call, on a thread as the SDK makes it; what the caller is left
        with is kept, and the request has ENDED on the server before this
        returns (so what it sent, if anything, is at the broker)."""
        def call():
            try:
                getattr(self.client.rpc(timeout=CALLER_WAITS_S), method)(*args, **kwargs)
            except BaseException as raised:  # noqa: BLE001 - whatever the caller is left with is the datum
                return raised
            return None

        entered = self.entry.entered
        raised = await asyncio.to_thread(call)
        deadline = asyncio.get_running_loop().time() + 30
        while (self.entry.entered == entered or self.server._requests) \
                and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.01)
        assert self.entry.entered == entered + 1 and not self.server._requests, 'the request never ended'
        self.readings.append((type(raised).__name__, 'outcome UNKNOWN' in str(raised)))

    async def stop(self) -> None:
        self.client.close()
        await self.server.aclose()


# --------------------------------------------------------------------------
# The exits: each sets the book up and sends its order as a caller does
# --------------------------------------------------------------------------

def _expressive(limit=None) -> dict:
    return {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}


async def _place(stack, path, action, quantity, limit=None) -> None:
    if path == 'expressive':
        await stack.send('place_expressive_order', audit(), action, quantity, _expressive(limit))
    else:
        assert path == 'direct', path
        await stack.send('place_order_simple', audit(), action, equity_amount=None, quantity=quantity,
                         limit_price=limit, market_order=limit is None)


async def _a_plain_close(stack, trader, books, path):
    books.hold(audit(), 100)
    await _place(stack, path, 'SELL', 100)


async def _a_partial_close_at_a_limit(stack, trader, books, path):
    books.hold(audit(), 500)
    await _place(stack, path, 'SELL', 200, limit=10.0)


async def _a_close_beside_its_own_working_stop(stack, trader, books, path):
    """The stop is working before anything is cancelled (placed at the handler,
    answered); the close is the request that ends cancelled."""
    books.hold(audit(), 100)
    stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=7.0)
    assert stop.is_success(), stop.error
    await _place(stack, path, 'SELL', 100)


async def _the_reduction_half_of_a_position_crossing_order(stack, trader, books, path):
    books.hold(audit(), 100)
    await _place(stack, path, 'SELL', 150)


async def _a_strategys_close_as_approve_sends_it(stack, trader, books, path):
    """What ``MMR.approve`` sends for a strategy's close in the deployed
    configuration (``require_proposal_approval: true``)."""
    books.hold(audit(), 100)
    trader.require_proposal_approval = True
    await stack.send('place_expressive_order', audit(), 'SELL', 100, {'order_type': 'MARKET'},
                     algo_name='orb_alpha', client_intent_id='close:orb_alpha:100:7')


async def _a_protective_stop(stack, trader, books, path):
    books.hold(audit(), 100)
    await stack.send('place_standalone_order', audit(), 'SELL', 100, 'STP', aux_price=7.0)


async def _an_emergency_close(stack, trader, books, path):
    books.hold(audit(), 100)
    await stack.send('emergency_close_position', 100, 100.0, 'orb_alpha', 'emergency:orb_alpha:100:1')


_CLOSE_100 = (100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')
_STOP_100 = (100, 'SELL', 100.0, 'STP', None, 7.0)
_OPENING_50 = (100, 'SELL', 50.0, 'MKT', None, None, 'Submitted')
_FLIP = _the_reduction_half_of_a_position_crossing_order

# (the exit, the order path it enters by) -> what is at the broker once the
# order path has run: (the exit orders, the orders that are not exits, the
# cancels sent). Measured on the tree before the repair, state ``after``.
SENT = {
    (_a_plain_close, 'expressive'): ([_CLOSE_100], [], 0),
    (_a_plain_close, 'direct'): ([_CLOSE_100], [], 0),
    (_a_partial_close_at_a_limit, 'expressive'): ([(100, 'SELL', 200.0, 'LMT', 10.0, None, 'Submitted')], [], 0),
    (_a_partial_close_at_a_limit, 'direct'): ([(100, 'SELL', 200.0, 'LMT', 10.0, None, 'Submitted')], [], 0),
    # the caller's own stop makes room for the close, and nothing else is cancelled
    (_a_close_beside_its_own_working_stop, 'expressive'): ([_STOP_100 + ('Cancelled',), _CLOSE_100], [], 1),
    (_a_close_beside_its_own_working_stop, 'direct'): ([_STOP_100 + ('Cancelled',), _CLOSE_100], [], 1),
    # the 100 that close are placed; the 50 that would open a short are an opening order of their own
    (_FLIP, 'expressive'): ([_CLOSE_100], [_OPENING_50], 0),
    (_FLIP, 'direct'): ([_CLOSE_100], [_OPENING_50], 0),
    (_a_strategys_close_as_approve_sends_it, 'expressive'): ([_CLOSE_100], [], 0),
    (_a_protective_stop, 'standalone'): ([_STOP_100 + ('Submitted',)], [], 0),
    (_an_emergency_close, 'emergency'): ([_CLOSE_100], [], 0),
}

# ... and when the work is withdrawn BEFORE the order path has run: nothing is
# sent, nothing is cancelled - and the stop that was working is still working.
_NOTHING = ([], [], 0)
NOT_SENT = {key: _NOTHING for key in SENT}
NOT_SENT[_a_close_beside_its_own_working_stop, 'expressive'] = ([_STOP_100 + ('Submitted',)], [], 0)
NOT_SENT[_a_close_beside_its_own_working_stop, 'direct'] = ([_STOP_100 + ('Submitted',)], [], 0)

EXPECTED = {'before': NOT_SENT, 'after': SENT}


def _dump(record: dict) -> None:
    path = os.environ.get('MMR_EXIT_DIFFERENTIAL_DUMP')
    if path:
        with open(path, 'a') as out:
            out.write(json.dumps(record, sort_keys=True) + '\n')


@pytest.mark.asyncio
@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('exit_order, path', list(SENT),
                         ids=[f'{function.__name__.strip("_")}-{path}' for function, path in SENT])
async def test_an_exit_whose_request_ends_cancelled_reaches_the_broker_as_it_did_before(
        tmp_path, exit_order, path, state):
    trader, books = _trader(durable_dir=tmp_path)
    stack = _Stack(trader, state)
    await stack.start()
    try:
        await exit_order(stack, trader, books, path)
    finally:
        await stack.stop()
        shut_down(trader)

    # Every order that reached the broker has its audit row, stamped exit-class or not.
    audit_rows = [(row.order_id, row.quantity, bool((row.metadata or {}).get('exit_class')))
                  for row in submissions(trader.event_store.events)]
    stamped = {order_id: exit_class for order_id, _, exit_class in audit_rows}
    exits = [row for row, trade in zip(_sent(trader), trader.placed) if stamped[trade.order.orderId]]
    others = [row for row, trade in zip(_sent(trader), trader.placed) if not stamped[trade.order.orderId]]
    cancels = trader.client.ib.cancelOrder.call_count
    _dump(dict(exit=exit_order.__name__, path=path, state=state, exits=exits, others=others, cancels=cancels,
               caller=stack.readings, audit=[row[1:] for row in audit_rows]))

    assert (exits, others, cancels) == EXPECTED[state][exit_order, path]
    # The caller is left with what its own timeout leaves it with, on either
    # tree: nothing it could read as "sent" or as "nothing was sent".
    assert stack.readings == [('TimeoutError', True)]
