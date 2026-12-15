"""BUG-440: the history connection's synchronous connect, held as it behaves.

``IBHistoryWorker.connect`` carried a handler written to move the history
connection to a RANDOM other client id when the socket closes
("ib_client_id already in use, randomizing and trying again"), and a
three-try retry wrapped around the whole connect that waited for the
``ValueError`` only that handler raised. The handler was never attached - the
one line that named it REMOVED it from the socket's event - so neither could
run: a failed attempt went straight to the caller. It was a trap for a later
edit: attached "to make the retry work", any socket that closed during that
connect (a gateway restart is enough) would have moved the history connection
to a client id up to 19 higher, which is what the main connection is forbidden
to do (tests/test_connect_async_replacement.py).

Both are gone. What is left is held here, on real ib_async against the
in-memory gateway of ``tests/reconnect_harness.py``:

  * a failed synchronous history connect - told IB 326 "client id is already
    in use", hung up on inside the handshake, refused - raises the library's
    own error to the caller after ONE attempt, says nothing about another
    client id, and leaves the worker on the configured client id plus one;
    the next attempt is made under that same id;
  * a successful one, and a socket lost after it, leave the id alone too;
  * the function is not a retry, and nothing but the constructor assigns the
    worker's client id (these two fail on the old code).

No broker, account or service is contacted.
"""
import ast
import inspect
import logging
import textwrap

import pytest

from reconnect_harness import CLIENT_ID_IN_USE, Wire, collector_off
from trader.listeners import ib_history_worker
from trader.listeners.ib_history_worker import IBHistoryWorker

MAIN_CLIENT_ID = 23
HISTORY_CLIENT_ID = MAIN_CLIENT_ID + 1


@pytest.fixture
def wire(monkeypatch):
    wire = Wire(monkeypatch, account='DU5550001')
    yield wire
    wire.close()


@pytest.fixture
def worker(wire):
    """The history client as a service's wrapper builds it: on the main
    connection's client id plus one, not yet connected."""
    client = wire.wrapper(client_id=MAIN_CLIENT_ID, host='ib-gateway', port=4004)
    wire.run(client.connect_async())            # the main connection: the gateway's first session
    assert _history_attempts(wire) == 0
    worker = client.history_worker
    assert isinstance(worker, IBHistoryWorker) and worker.ib_client_id == HISTORY_CLIENT_ID
    yield worker
    worker.ib_client.disconnect()               # before the world closes its loop


def _history_attempts(wire) -> int:
    """Connection attempts after the main connection's one."""
    return len(wire.gateway.attempts) - 1


def _history_sessions(wire) -> list:
    """What the gateway accepted after the main connection, oldest first."""
    return wire.gateway.sessions[1:]


def _about_another_client_id(caplog):
    return [record.getMessage() for record in caplog.records
            if 'randomizing' in record.getMessage() or 'ib_client_id' in record.getMessage()]


HOW_AN_ATTEMPT_FAILS = {
    # IB 326, as TWS says it: on the error channel, then the socket is closed.
    'in_use': (ConnectionError, '^Error 326: Unable to connect as the client id is already in use'),
    # the socket hung up on inside the handshake
    'hangup': (ConnectionError, 'Peer closed connection'),
    # the port is closed
    'refuse': (ConnectionRefusedError, 'Connect call failed'),
}


@pytest.mark.parametrize('outcome', sorted(HOW_AN_ATTEMPT_FAILS))
def test_a_failed_synchronous_connect_raises_once_and_keeps_its_client_id(wire, worker, outcome, caplog):
    error, reason = HOW_AN_ATTEMPT_FAILS[outcome]
    wire.gateway.connects.append(outcome)
    with caplog.at_level(logging.DEBUG):
        with collector_off():                   # see reconnect_harness.collector_off
            with pytest.raises(error, match=reason):
                worker.connect()
    wire.settle()

    assert _history_attempts(wire) == 1, 'ONE attempt: nothing retries a failed history connect'
    assert worker.ib_client_id == HISTORY_CLIENT_ID
    assert worker.connected is False and worker.ib_client.isConnected() is False
    assert _about_another_client_id(caplog) == []
    if outcome == 'in_use':
        # it had said who it was, and was told 326 for it
        assert wire.connections()[1:] == [('ib-gateway', 4004, HISTORY_CLIENT_ID, [])]
        assert _history_sessions(wire)[0].told == [CLIENT_ID_IN_USE]

    # ... and the next attempt, which the gateway lets in, is the same client.
    with collector_off():
        assert worker.connect() is worker
    assert worker.connected is True and worker.ib_client.isConnected() is True
    assert worker.ib_client_id == HISTORY_CLIENT_ID
    assert _history_attempts(wire) == 2
    assert wire.gateway.session.client_id == HISTORY_CLIENT_ID


def test_every_failed_attempt_in_a_row_is_made_as_the_same_client(wire, worker, caplog):
    """Three in a row is what the deleted retry would have made of one call,
    each under an id drawn from the 20 above the last."""
    wire.gateway.connects.extend(['in_use', 'hangup', 'in_use'])
    with caplog.at_level(logging.DEBUG):
        for attempt in range(1, 4):
            with collector_off():
                with pytest.raises(ConnectionError):
                    worker.connect()
            wire.settle()
            assert _history_attempts(wire) == attempt
            assert worker.ib_client_id == HISTORY_CLIENT_ID
    assert [session.client_id for session in _history_sessions(wire) if session.client_id is not None] == [
        HISTORY_CLIENT_ID, HISTORY_CLIENT_ID]
    assert _about_another_client_id(caplog) == []


def test_a_socket_lost_after_a_successful_connect_leaves_the_client_id_alone(wire, worker, caplog):
    socket_closed = worker.ib_client.client.conn.disconnected
    listeners_before = len(socket_closed)
    with collector_off():
        assert worker.connect() is worker
    assert len(socket_closed) == listeners_before, 'the connect left a listener of its own on the socket'
    assert wire.connections()[1:] == [('ib-gateway', 4004, HISTORY_CLIENT_ID, [])]
    assert 'openOrders' not in wire.gateway.session.names(), 'the history connection is read-only'
    with caplog.at_level(logging.DEBUG):
        wire.drop()
        wire.settle()
    assert worker.ib_client.isConnected() is False
    assert worker.ib_client_id == HISTORY_CLIENT_ID
    assert _about_another_client_id(caplog) == []


def test_a_connected_worker_does_not_connect_again(wire, worker):
    with collector_off():
        worker.connect()
        assert worker.connect() is worker
    assert _history_attempts(wire) == 1


# ------------------------------------------------------------------ what the code may not hold

def _worker_class() -> ast.ClassDef:
    tree = ast.parse(textwrap.dedent(inspect.getsource(ib_history_worker)))
    return next(node for node in ast.walk(tree)
                if isinstance(node, ast.ClassDef) and node.name == 'IBHistoryWorker')


def test_the_synchronous_connect_is_not_a_retry():
    """``backoff.on_exception`` leaves the function it wraps on ``__wrapped__``.
    A retry around a connect that changes nothing between attempts is three
    identical failures; one that does change something changes the client id."""
    assert not hasattr(IBHistoryWorker.connect, '__wrapped__')
    assert not hasattr(IBHistoryWorker.connect_async, '__wrapped__')
    connect = next(node for node in _worker_class().body
                   if isinstance(node, ast.FunctionDef) and node.name == 'connect')
    assert connect.decorator_list == []


def test_only_the_constructor_assigns_the_workers_client_id():
    assigned_in = []
    for function in _worker_class().body:
        if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for node in ast.walk(function):
            targets = (node.targets if isinstance(node, ast.Assign)
                       else [node.target] if isinstance(node, (ast.AugAssign, ast.AnnAssign)) else [])
            for target in targets:
                for name in ast.walk(target):
                    if isinstance(name, ast.Attribute) and name.attr == 'ib_client_id':
                        assigned_in.append(function.name)
    assert assigned_in == ['__init__']


def test_the_worker_puts_no_listener_of_its_own_on_the_sockets_close():
    """The handler was written for ``conn.disconnected``; the stray line that
    named it there (a removal of something never added) went with it."""
    touched = [node.attr for node in ast.walk(_worker_class())
               if isinstance(node, ast.Attribute) and node.attr == 'disconnected']
    assert touched == []
