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
import logging
import os
import threading
import time

import dill
import msgpack
import pytest
import zmq
from hypothesis import HealthCheck, given, settings, strategies as st
from hypothesis import Phase

from trader.messaging.clientserver import (EXT_OBJECT, RPCClient, RPCHandler, RPCServer, ext_pack,
                                           rpcmethod, unpack)

CAPACITY = 64


class _Service(RPCHandler):
    def __init__(self):
        self.hold_gate = None        # an asyncio.Event on the server's loop
        self.holding = 0
        self.abandoned = 0           # how often ``abandon`` was entered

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

    @rpcmethod
    async def abandon(self):
        """Awaits work that something else cancels. Nobody cancels the request
        and the server goes on serving, but the request ends in CancelledError:
        what a handler sees when a broker request it waits for is withdrawn."""
        self.abandoned += 1
        loop = asyncio.get_running_loop()
        work = loop.create_future()
        loop.call_soon(work.cancel)
        return await work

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
        elif kind == 'cancelled':
            body.update(method='abandon', args=[])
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


# --------------------------------------------------------------------------- a request that ends cancelled
#
# The fourth way a request can end, without a close and without a restart: the
# handler awaits work and something else cancels that work. ib_async 3 does
# this to every awaiter of a broker request that is withdrawn (its registry's
# ``cancel``: "the awaiter and all followers get asyncio.CancelledError"), and
# the trader withdraws requests it has given up on. The handler's task then
# ends in CancelledError while the server goes on serving - and the dispatcher
# treats CancelledError apart from every other exception, so "gives its slot
# back however it ends" has a branch of its own there. Until this part of the
# file the only cancelled requests were those of a restart, where ``serve()``
# starts with a new set of slots and hides whatever they kept.

KINDS_WITH_CANCELLED = KINDS + ['cancelled']


def _read_until_answered(rpc, awaited, unnamed=0) -> None:
    """Read replies until every id of ``awaited`` (and ``unnamed`` replies
    without one) has come; each is the answer its kind deserves. A request that
    ends cancelled got no reply until BUG-140 was repaired and gets one now,
    some time after it was read: whenever it comes it has to be an error, and
    it is never read as another request's answer."""
    named, anonymous = {}, []
    deadline = time.monotonic() + 15
    while (awaited - named.keys() or len(anonymous) < unnamed) and time.monotonic() < deadline:
        if not rpc.poller.poll(50):
            continue
        reply = unpack(rpc.socket.recv_multipart()[-1])
        deadline = time.monotonic() + 15
        if not reply['req_id']:
            anonymous.append(reply)
        elif reply['req_id'].startswith('cancelled'):
            assert reply['error'] is True, f'a request that ended cancelled was answered as a success: {reply}'
        else:
            named[reply['req_id']] = reply
    unanswered = awaited - named.keys()
    assert not unanswered, (
        f'{len(unanswered)} of the {len(awaited)} requests that do not end cancelled were never answered: '
        'the server stopped reading')
    for req_id in awaited:
        _check(named, req_id)
    assert len(anonymous) == unnamed and all(reply['error'] is True for reply in anonymous)


def _send_and_settle(rpc, kinds) -> None:
    """Send the sequence and one ordinary request after it; return when every
    request has ENDED and nothing of the sequence is left on the wire.

    The server reads its socket in order, so once the last request is answered
    all of them have been read; the ones that end cancelled do so a turn or
    two of the loop later, which is waited for on the server's own count of
    requests in flight. One more ordinary request then: whatever the server
    sent for a request of this sequence is on the wire ahead of its reply."""
    ids = [rpc.send(kind) for kind in kinds] + [rpc.send('answered')]
    _read_until_answered(rpc, {req_id for req_id in ids if req_id and not req_id.startswith('cancelled')},
                         unnamed=ids.count(''))
    deadline = time.monotonic() + 10
    while rpc.in_flight() and time.monotonic() < deadline:
        time.sleep(0.005)
    _read_until_answered(rpc, {rpc.send('answered')})


def test_ten_requests_that_end_cancelled_give_ten_slots_back_and_not_one_more(rpc):
    """Fewer than there are slots, so that the count itself is read: 63 free
    before and 63 after - not 53 (each kept its slot) and not 73 (each gave it
    back twice, and the limit of 64 is no limit any more)."""
    idle = rpc.free_slots()
    _send_and_settle(rpc, ['cancelled'] * 10)
    assert rpc.on_loop(lambda: rpc.service.abandoned) == 10, 'the handler was not entered ten times: nothing is shown'
    assert rpc.free_slots() == idle == CAPACITY - 1, (
        f'{CAPACITY - 1} slots were free before ten requests ended cancelled inside their handler, '
        f'{rpc.free_slots()} are free after')
    assert rpc.in_flight() == 0, 'a request that ended cancelled is still listed as in flight'


def test_more_requests_than_there_are_slots_end_cancelled_inside_their_handler_and_the_server_keeps_answering(rpc):
    """Twice the capacity and two more, with no close and no restart; then an
    ordinary request, which a server that had kept one slot per cancelled
    request would never read."""
    idle = rpc.free_slots()
    _send_and_settle(rpc, ['cancelled'] * (2 * CAPACITY + 2))
    assert rpc.on_loop(lambda: rpc.service.abandoned) == 2 * CAPACITY + 2
    assert rpc.free_slots() == idle and rpc.in_flight() == 0
    _send_and_collect(rpc, ['answered', 'raising', 'undecodable'])
    assert rpc.free_slots() == idle


def test_cancelled_requests_among_seventy_one_others_take_no_slot_from_them(rpc):
    """The mixed case of the top of the file with a fourth kind in it: 18 of
    each, in turn, and the request after them."""
    idle = rpc.free_slots()
    _send_and_settle(rpc, [('answered', 'cancelled', 'raising', 'undecodable')[n % 4] for n in range(72)])
    assert rpc.on_loop(lambda: rpc.service.abandoned) == 18
    assert rpc.free_slots() == idle and rpc.in_flight() == 0
    _send_and_collect(rpc, ['answered'])


# No shrinking: the server is one for every generated sequence, so a slot lost
# in one example is still lost in the next and a "smaller" example proves
# nothing - while each attempt on a server that has stopped reading costs the
# whole wait for a reply that cannot come.
@settings(max_examples=40, deadline=None, phases=(Phase.explicit, Phase.reuse, Phase.generate),
          suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(kinds=st.lists(st.sampled_from(KINDS_WITH_CANCELLED + ['cancelled', 'cancelled']), min_size=0, max_size=90))
def test_for_all_request_sequences_with_cancelled_requests_among_them_the_free_slots_return_to_idle(rpc, kinds):
    """[X05 property 8] names four ways a request ends - answered, failing,
    undecodable, cancelled. This is the property above with the fourth."""
    idle = CAPACITY - 1
    _send_and_settle(rpc, kinds)
    assert rpc.free_slots() == idle and rpc.in_flight() == 0, (
        f'after {kinds.count("cancelled")} request(s) of this sequence ended cancelled, {rpc.free_slots()} slots '
        f'are free and {rpc.in_flight()} request(s) in flight; an idle server has {idle} and none')


def test_a_request_that_ends_cancelled_inside_its_handler_is_answered_with_an_error(rpc):
    """An undecodable request is answered with an error rather than left to
    time out (the dispatcher's ``_reject_request``); so is a handler that
    raises. A handler whose awaited work was cancelled is the one failure the
    caller is told nothing about.

    How it is read without a timer: the request has ended (the server lists
    nothing in flight) before a second ordinary request is sent, so a reply to
    it - were there one - is on the wire ahead of that request's reply."""
    received = {}

    def answered(req_id):
        """Read until ``req_id`` is answered. Not an assertion: a strict xfail
        expects its own to fail, and must not hide a server that went deaf."""
        while req_id not in received:
            replies = rpc.replies(1)
            if not replies:
                raise LookupError(f'{req_id} was never answered: the server stopped reading')
            received[replies[0]['req_id']] = replies[0]

    cancelled = rpc.send('cancelled')
    answered(rpc.send('answered'))
    deadline = time.monotonic() + 10
    while (rpc.in_flight() or not rpc.on_loop(lambda: rpc.service.abandoned)) and time.monotonic() < deadline:
        time.sleep(0.005)
    if rpc.on_loop(lambda: rpc.service.abandoned) != 1 or rpc.in_flight():
        raise LookupError('the request did not end cancelled inside its handler: nothing is shown')
    answered(rpc.send('answered'))
    assert cancelled in received, 'the request ended cancelled inside its handler and its caller was never told'
    assert received[cancelled]['error'] is True, received[cancelled]


# --------------------------------------------------------------------------- what that answer is (BUG-140)
#
# Until BUG-140 was repaired the test above was a strict xfail (NEW-WP-24-1):
# the request got no reply and no log line, and its caller waited out its whole
# RPC timeout. The answer it gets now has four rules, one test each:
#
#   1  it is the caller's own timeout, said at once: the type TimeoutError and
#      the words "outcome UNKNOWN" - a handler that ended this way may already
#      have sent an order, so the reply may not say more than the server knows
#      (not a success, not a refusal, not another exception type, which callers
#      would file differently);
#   2  the server logs it, at WARNING, with the method's name;
#   3  a real client raises it as its own timeout and goes on using its socket;
#   4  a request that the server's close() cancelled is NOT answered: its task
#      ends cancelled, as before, and nothing is written to a socket that is gone.

CANCELLED_WORDS = 'RPC abandon: the request ended cancelled inside its handler; outcome UNKNOWN'


def _reply_to(rpc, req_id) -> dict:
    """The reply that carries ``req_id``. An ordinary request is sent once the
    server lists nothing in flight (a request ends cancelled a turn or two of
    the loop after it was read), so that a server which says nothing is not
    waited for: a reply to ``req_id`` is on the wire ahead of that one's."""
    deadline = time.monotonic() + 10
    while (rpc.in_flight() or not rpc.on_loop(lambda: rpc.service.abandoned)) and time.monotonic() < deadline:
        time.sleep(0.005)
    last = rpc.send('answered')
    received = {}
    while last not in received:
        replies = rpc.replies(1)
        assert replies, 'the server stopped reading'
        received[replies[0]['req_id']] = replies[0]
    assert req_id in received, 'the request ended cancelled inside its handler and its caller was never told'
    return received[req_id]


def test_the_answer_to_a_request_that_ended_cancelled_is_a_timeout_whose_outcome_is_unknown(rpc):
    """Rule 1. The whole reply, field by field: nothing in it says that the
    handler did nothing, and nothing in it is a result."""
    cancelled = rpc.send('cancelled')
    reply = _reply_to(rpc, cancelled)
    assert set(reply) == {'req_id', 'error', 'exc_type', 'exc_args'}, reply
    assert reply['error'] is True and reply['exc_type'] == 'TimeoutError', reply
    assert list(reply['exc_args']) == [CANCELLED_WORDS], reply


@pytest.mark.parametrize('kind', ['OPEN', 'CLOSE', 'PROTECTIVE'])
def test_the_executor_files_that_answer_exactly_as_it_files_its_own_timeout(kind):
    """Rule 1, read by the one place that classifies a failed submission by its
    words: an open, a close and a stop that ended this way are UNKNOWN - as
    they are for the client's own "timed out" - whether the words arrive as an
    exception or inside a failed reply, and never a refusal ("nothing sent")."""
    from trader.trading.submission_outcome import UNKNOWN, classify_submission
    words = CANCELLED_WORDS.replace('abandon', 'place_expressive_order')
    own = 'RPC place_expressive_order timed out after 30.0s; outcome UNKNOWN'
    for raised in (True, False):
        filed = classify_submission(kind, True, raised, words, False, False)
        assert filed == classify_submission(kind, True, raised, own, False, False) == UNKNOWN


def test_a_request_that_ended_cancelled_is_logged_at_warning_with_its_method(rpc, caplog):
    """Rule 2. One line per request, and none for a request that was answered."""
    with caplog.at_level(logging.WARNING):
        _reply_to(rpc, rpc.send('cancelled'))
        _reply_to(rpc, rpc.send('cancelled'))
    lines = [record for record in caplog.records if 'ended cancelled inside its handler' in record.getMessage()]
    assert len(lines) == 2, [record.getMessage() for record in caplog.records]
    assert all(record.levelno == logging.WARNING and 'abandon' in record.getMessage() for record in lines)


def test_a_real_client_reads_the_answer_as_its_own_timeout_at_once_and_keeps_its_socket(rpc):
    """Rule 3. The client's timeout here is a minute: without the answer this
    test waits it out and then reads "timed out after 60s" instead."""
    client = RPCClient[_Service](zmq_server_address='tcp://127.0.0.1', zmq_server_port=rpc.port, timeout=60)
    asyncio.run(client.connect())
    try:
        socket = client.socket
        began = time.monotonic()
        with pytest.raises(TimeoutError) as raised:
            client.rpc().abandon()
        assert raised.value.args == (CANCELLED_WORDS,)
        assert time.monotonic() - began < 30, 'the caller waited for its own timeout'
        # an answer, not a timeout of the client's: the socket was not thrown away,
        # and the next request on it is answered
        assert client.socket is socket
        assert client.rpc().add(20, 22) == 42
    finally:
        client.close()


def test_a_request_cancelled_by_the_servers_close_is_not_answered_and_ends_cancelled(rpc, caplog):
    """Rule 4. close() cancels the request's own task. That is not "the work it
    waited for was cancelled": the cancellation goes on (the task ends
    cancelled - an answered one would end normally), nothing is logged as a
    request that ended cancelled inside its handler, and no reply is attempted
    on the socket close() has just taken away."""
    for _ in range(3):
        rpc.send('held')
    deadline = time.monotonic() + 10
    while rpc.on_loop(lambda: rpc.service.holding) < 3 and time.monotonic() < deadline:
        time.sleep(0.01)
    tasks = rpc.on_loop(lambda: tuple(rpc.server._requests))
    assert len(tasks) == 3

    async def restart():
        await rpc.server.aclose()
        await rpc.server.serve()

    with caplog.at_level(logging.DEBUG):
        asyncio.run_coroutine_threadsafe(restart(), rpc.loop).result(10)
        assert rpc.on_loop(lambda: [task.cancelled() for task in tasks]) == [True, True, True]
        assert rpc.nothing_arrives(), 'a request the close cancelled was answered'
    said = [record.getMessage() for record in caplog.records]
    assert not [line for line in said if 'ended cancelled inside its handler' in line], said
    assert not [line for line in said if 'failed to send response' in line], said
    _send_and_collect(rpc, ['answered', 'raising', 'undecodable'])
    assert rpc.free_slots() == CAPACITY - 1 and rpc.in_flight() == 0


# --------------------------------------------------------------------------- when no slot is free, it is said

def _no_slot_lines(caplog):
    return [r.getMessage() for r in caplog.records
            if r.levelno == logging.ERROR and 'request slots are held' in r.getMessage()]


def _wait_until(condition, within_s=10.0):
    deadline = time.monotonic() + within_s
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.01)
    return condition()


def test_a_server_with_no_free_slot_says_so_once_and_names_what_holds_them(rpc, caplog):
    """The caller of a request that is not read is told only that it timed
    out, and the server said nothing at all. One line per spell, however many
    requests wait."""
    with caplog.at_level(logging.ERROR):
        held = [rpc.send('held') for _ in range(CAPACITY)]
        assert _wait_until(lambda: rpc.on_loop(lambda: rpc.service.holding) == CAPACITY)
        waiting = [rpc.send('answered') for _ in range(6)]
        assert _wait_until(lambda: _no_slot_lines(caplog)), 'nothing was said'
        time.sleep(1.5)
        lines = _no_slot_lines(caplog)
        assert len(lines) == 1, lines
        assert f'tcp://127.0.0.1:{rpc.port}' in lines[0] and 'all 64 request slots are held' in lines[0]
        assert 'hold x64' in lines[0]
        rpc.loop.call_soon_threadsafe(rpc.service.hold_gate.set)
        assert len(rpc.replies(len(held) + len(waiting))) == len(held) + len(waiting)

        # a second spell is a second line
        rpc.on_loop(rpc.service.hold_gate.clear)
        held = [rpc.send('held') for _ in range(CAPACITY)]
        assert _wait_until(lambda: len(_no_slot_lines(caplog)) == 2), 'the second spell was not said'
        rpc.loop.call_soon_threadsafe(rpc.service.hold_gate.set)
        assert len(rpc.replies(len(held))) == len(held)


def test_a_burst_that_takes_every_slot_for_a_moment_is_not_an_error(rpc, caplog):
    with caplog.at_level(logging.ERROR):
        _send_and_collect(rpc, ['answered'] * (3 * CAPACITY))
    assert _no_slot_lines(caplog) == []
