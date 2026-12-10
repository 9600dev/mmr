"""The RPC server keeps answering: every request gives its slot back.

``RPCServer`` serves at most 64 requests at a time. The receive loop takes a
slot BEFORE it reads the socket and the request's task gives it back when it
ends - however it ends. A slot that is not given back is never noticed until
the 64th one is gone, and from then on the server reads nothing: no status,
no cancel, no close (harm H2). Until this file no test sent more than a handful
of requests to one server, and none looked at the slots: the release removed
from the dispatcher's ``finally``, or moved to the success path only, passed
every RPC test (G99).

A real ``RPCServer`` on its own thread and event loop, a raw DEALER socket for
the client: the client side is not under test, and a raw socket is the only way
to send a request the server cannot decode.

One correction to the obvious assertion: an idle server shows 63 free slots, not
64 - the slot for the request it is waiting for is already taken.
"""
import asyncio
import os
import threading
import time

import dill
import msgpack
import pytest
import zmq
from hypothesis import HealthCheck, given, settings, strategies as st

from trader.messaging.clientserver import (EXT_OBJECT, RPCHandler, RPCServer, ext_pack, rpcmethod,
                                           unpack)

CAPACITY = 64


class _Service(RPCHandler):
    def __init__(self):
        self.hold_gate = None        # an asyncio.Event on the server's loop
        self.holding = 0

    @rpcmethod
    def add(self, a: int, b: int) -> int:
        return a + b

    @rpcmethod
    def refuse(self):
        raise ValueError('refused')

    @rpcmethod
    def echo(self, payload):
        return payload

    @rpcmethod
    async def pause(self, seconds: float):
        await asyncio.sleep(seconds)
        return seconds

    @rpcmethod
    async def hold(self):
        self.holding += 1
        await self.hold_gate.wait()
        return 'released'

    def not_an_endpoint(self):
        return 'never reachable'


class _Refused:
    """Pickles as a call of a global the wire's unpickler does not allow. The
    global is harmless on purpose: this file is about slots, not about what a
    refused payload could have done."""

    def __reduce__(self):
        return (os.getcwd, ())


class _Server:
    def __init__(self):
        with zmq.Context() as probe:                      # an ephemeral port nobody else holds
            sock = probe.socket(zmq.ROUTER)
            self.port = sock.bind_to_random_port('tcp://127.0.0.1')
            sock.close(linger=0)
        self.service = _Service()
        self.loop = None
        self.server = None
        ready = threading.Event()

        def run():
            self.loop = asyncio.new_event_loop()
            asyncio.set_event_loop(self.loop)
            self.service.hold_gate = asyncio.Event()
            self.server = RPCServer[_Service](
                instance=self.service, zmq_rpc_server_address='tcp://127.0.0.1',
                zmq_rpc_server_port=self.port)
            self.loop.run_until_complete(self.server.serve())
            ready.set()
            try:
                self.loop.run_forever()
            finally:
                self.loop.close()

        self.thread = threading.Thread(target=run, daemon=True, name='rpc-server-under-test')
        self.thread.start()
        assert ready.wait(10), 'the RPC server did not start'
        self.context = zmq.Context()
        self.socket = self.context.socket(zmq.DEALER)
        self.socket.setsockopt(zmq.LINGER, 0)
        self.socket.connect(f'tcp://127.0.0.1:{self.port}')
        self.poller = zmq.Poller()
        self.poller.register(self.socket, zmq.POLLIN)
        self.sent = 0

    # -- the server's own view
    def on_loop(self, function):
        """Run ``function()`` on the server's loop, after the tasks that are ready have run."""
        async def settled():
            for _ in range(5):
                await asyncio.sleep(0)
            return function()
        return asyncio.run_coroutine_threadsafe(settled(), self.loop).result(10)

    def free_slots(self) -> int:
        return self.on_loop(lambda: self.server._request_slots._value)

    def in_flight(self) -> int:
        return self.on_loop(lambda: len(self.server._requests))

    # -- the wire
    def send(self, kind: str) -> str:
        """Send one request of ``kind``; returns the id its reply will carry ('' when
        the server cannot recover one)."""
        self.sent += 1
        req_id = f'{kind}-{self.sent}'
        body = {'method': 'add', 'args': [self.sent, 1], 'kwargs': {}, 'req_id': req_id}
        if kind == 'raising':
            body.update(method='refuse', args=[])
        elif kind == 'undecodable':
            body.update(method='echo', args=[msgpack.ExtType(EXT_OBJECT, dill.dumps(_Refused()))])
        elif kind == 'unknown method':
            body.update(method='no_such_method', args=[])
        elif kind == 'not an endpoint':
            body.update(method='not_an_endpoint', args=[])
        elif kind == 'slow':
            body.update(method='pause', args=[0.002])
        elif kind == 'held':
            body.update(method='hold', args=[])
        if kind == 'garbage':
            self.socket.send_multipart([b'', b'\xc1 this is not msgpack'])
            return ''
        if kind == 'not a mapping':
            self.socket.send_multipart([b'', msgpack.packb(['add', 1, 2])])
            return ''
        self.socket.send_multipart([b'', msgpack.packb(body, default=ext_pack, use_bin_type=True)])
        return req_id

    def replies(self, expected: int, within_s: float = 15.0) -> list:
        """Up to ``expected`` replies; gives up ``within_s`` after the last one arrived."""
        received = []
        deadline = time.monotonic() + within_s
        while len(received) < expected and time.monotonic() < deadline:
            if self.poller.poll(50):
                received.append(unpack(self.socket.recv_multipart()[-1]))
                deadline = time.monotonic() + within_s
        return received

    def nothing_arrives(self, for_s: float = 0.3) -> bool:
        return not self.poller.poll(int(for_s * 1000))

    def close(self):
        self.socket.close(linger=0)
        self.context.term()
        asyncio.run_coroutine_threadsafe(self.server.aclose(), self.loop).result(10)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(10)


@pytest.fixture
def rpc():
    server = _Server()
    try:
        yield server
    finally:
        server.close()


KINDS = ['answered', 'raising', 'undecodable', 'unknown method', 'not an endpoint', 'slow',
         'garbage', 'not a mapping']


def _check(replies_by_id: dict, req_id: str) -> None:
    """Each kind gets the answer that kind deserves - a wrong reply is not 'answered'."""
    reply = replies_by_id[req_id]
    kind, number = req_id.rsplit('-', 1)
    if kind == 'answered':
        assert reply['error'] is False and reply['result'] == int(number) + 1
    elif kind == 'slow':
        assert reply['error'] is False and reply['result'] == 0.002
    elif kind == 'raising':
        assert reply['error'] is True and reply['exc_type'] == 'ValueError'
    elif kind == 'undecodable':
        assert reply['error'] is True and reply['exc_type'] == 'DillDeserializationError'
    else:
        assert reply['error'] is True and reply['exc_type'] == 'AttributeError'


def _send_and_collect(rpc, kinds) -> None:
    """Send the sequence; every request is answered, and answered correctly."""
    ids = [rpc.send(kind) for kind in kinds]
    received = rpc.replies(len(ids))
    assert len(received) == len(ids), (
        f'{len(ids)} requests sent, {len(received)} answered: the server stopped reading')
    named = {reply['req_id']: reply for reply in received if reply['req_id']}
    for req_id in ids:
        if req_id:
            _check(named, req_id)
    anonymous = [reply for reply in received if not reply['req_id']]
    assert len(anonymous) == ids.count('') and all(reply['error'] is True for reply in anonymous)


def test_an_idle_server_holds_one_slot_for_the_request_it_is_waiting_for(rpc):
    assert rpc.free_slots() == CAPACITY - 1 == 63
    assert rpc.in_flight() == 0


def test_seventy_one_mixed_requests_are_all_answered_and_every_slot_comes_back(rpc):
    """24 answered, 23 raising, 23 undecodable - then one more, which is the
    request a server that lost its slots would never read."""
    idle = rpc.free_slots()
    _send_and_collect(rpc, [('answered', 'raising', 'undecodable')[n % 3] for n in range(70)])
    assert rpc.free_slots() == idle, 'a request did not give its slot back'
    _send_and_collect(rpc, ['answered'])
    assert rpc.free_slots() == idle and rpc.in_flight() == 0


@pytest.mark.parametrize('kind', KINDS)
def test_more_requests_of_one_kind_than_there_are_slots_are_all_answered(rpc, kind):
    """Twice the capacity and two more of a single kind, then an ordinary one.

    The slot count below is private to the server; this is the same statement
    made with nothing but the wire: whatever kind of request leaked a slot, 130
    of it would leave the server deaf before the last one."""
    idle = rpc.free_slots()
    _send_and_collect(rpc, [kind] * (2 * CAPACITY + 2))
    _send_and_collect(rpc, ['answered'])
    assert rpc.free_slots() == idle


@settings(max_examples=40, deadline=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(kinds=st.lists(st.sampled_from(KINDS), min_size=0, max_size=90))
def test_for_all_request_sequences_the_free_slots_return_to_idle(rpc, kinds):
    """One server for every generated sequence: a slot lost by an earlier
    sequence is still lost in the next, so the count is checked cumulatively."""
    idle = CAPACITY - 1
    _send_and_collect(rpc, kinds)
    assert rpc.free_slots() == idle and rpc.in_flight() == 0
    _send_and_collect(rpc, ['answered'])


def test_at_capacity_the_server_reads_nothing_more_until_a_slot_is_free_and_then_serves_everyone(rpc):
    """Why one leaked slot per request is fatal: with all 64 in use nothing is read."""
    idle = rpc.free_slots()
    held = [rpc.send('held') for _ in range(CAPACITY)]
    deadline = time.monotonic() + 10
    while rpc.on_loop(lambda: rpc.service.holding) < CAPACITY and time.monotonic() < deadline:
        time.sleep(0.01)
    assert rpc.on_loop(lambda: rpc.service.holding) == CAPACITY
    assert rpc.free_slots() == 0
    waiting = [rpc.send('answered') for _ in range(6)]
    assert rpc.nothing_arrives(), 'a request was served beyond the 64 in flight'
    rpc.loop.call_soon_threadsafe(rpc.service.hold_gate.set)
    received = {reply['req_id']: reply for reply in rpc.replies(CAPACITY + 6)}
    assert sorted(received) == sorted(held + waiting)
    assert all(received[req_id]['result'] == 'released' for req_id in held)
    for req_id in waiting:
        _check(received, req_id)
    assert rpc.free_slots() == idle and rpc.in_flight() == 0


def test_a_restart_with_requests_in_flight_starts_with_every_slot(rpc):
    """Requests cancelled by a close are the fourth way a request can end.

    What this pins is the outcome, and two things produce it today: a
    cancelled request gives its slot back, and ``serve()`` starts with a new
    set of slots. Either alone is enough - a cancelled request that kept its
    slot passes here as long as the restart replaces the set - so this test
    fails only when both are gone, which is when a restarted server would come
    up ten slots short."""
    for _ in range(10):
        rpc.send('held')
    deadline = time.monotonic() + 10
    while rpc.on_loop(lambda: rpc.service.holding) < 10 and time.monotonic() < deadline:
        time.sleep(0.01)
    assert rpc.free_slots() == CAPACITY - 1 - 10

    async def restart():
        await rpc.server.aclose()
        await rpc.server.serve()

    asyncio.run_coroutine_threadsafe(restart(), rpc.loop).result(10)
    assert rpc.free_slots() == CAPACITY - 1 and rpc.in_flight() == 0
    _send_and_collect(rpc, ['answered', 'raising', 'undecodable'])
    assert rpc.free_slots() == CAPACITY - 1
