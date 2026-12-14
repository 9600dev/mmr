"""A refusal's diagnosis prints each connection flag under its own name (BUG-430, fix unit C59).

Every refusal of the direct order path, and every failed start-up or subscription step of
trader_service, is reported through one error object (``TraderException``, built by
``trader_exception()``) whose text ends with two lines::

    storage_connected: <is the trading database there>
    ib_connected: <is the socket to the gateway connected>

The text named storage first and IB second and was filled with the IB flag first and the
storage flag second. Measured on the tree before the repair, through the real executioner: a
direct order refused by the risk gate while the database was fine and the socket to the
gateway was down came back with ``storage_connected: False`` / ``ib_connected: True`` - the
operator was sent looking for a database fault while the broker link was the one that was
down. The factory passed the two flags in the right order and the error's own fields were
right; the print was the only swap.

What is stated here:

1. THE TEXT. An error built with storage up and IB down prints ``storage_connected: True``
   and ``ib_connected: False``; the reverse prints the reverse; two flags that agree print
   as they did.
2. TEXT ONLY. Everything else the text holds - the message, the two times, the order of the
   lines, the call stack, the inner exception - is what it was, and the error's fields are
   the flags it was built with.
3. THE FACTORY reads storage from ``trader.data`` and the link from the client's socket,
   and each lands under its own name.
4. THROUGH THE REAL EXECUTIONER: a direct order the risk gate refuses, with the IB socket
   down (a real ``ib_async`` client that was never connected, read by the production
   ``IBAIORx.is_connected``), says ``ib_connected: False`` - and is the refusal it was:
   nothing at the broker, the gate's reason, a failed reply.
5. NO EXIT IS TOUCHED. Nothing reads these two lines to decide anything. Eight exits - a
   plain close, a partial close, a cover, a limit exit, a close and a partial close beside a
   working stop, the reduction half of a position-crossing order, a strategy's close - are
   sent in both states in which the text changed (the link down with storage up; storage
   absent with the link up) and reach the broker as the order they are with both up, field
   for field. And the one way an exit meets the text - a placement that fails before
   anything is handed over - is answered the same in all three states but for the two lines.
   This part names nothing the unit added: it states the same on the tree before the repair.
"""
import datetime as dt
from types import SimpleNamespace

import pytest

from test_direct_exits_in_the_refusing_states import EXITS, _a_working_stop, _cancelled
from test_direct_gate_opening_authority import _at_the_broker, _direct, servers  # noqa: F401  (a fixture)
from trader.common.exceptions import TraderConnectionException, TraderException, trader_exception
from trader.common.ib_compat import new_ib
from trader.listeners.ibreactive import IBAIORx

STARTED = dt.datetime(2026, 12, 8, 15, 0)
NEVER = dt.datetime.min

BOTH_ERRORS = pytest.mark.parametrize('error_type', [TraderException, TraderConnectionException])
EVERY_PAIR = pytest.mark.parametrize('storage, ib', [(True, False), (False, True), (True, True), (False, False)])


def _flag_lines(text):
    """The two diagnosis lines of an error's text, as {name: printed value}."""
    lines = [line.split(': ', 1) for line in str(text).split('\n')
             if line.startswith(('storage_connected: ', 'ib_connected: '))]
    assert [name for name, _ in lines] == ['storage_connected', 'ib_connected'], text
    return dict(lines)


# --------------------------------------------------------------------------- 1. the text

@BOTH_ERRORS
@EVERY_PAIR
def test_each_flag_is_printed_under_its_own_name(error_type, storage, ib):
    error = error_type('place_order()', storage, ib, STARTED, NEVER)
    assert _flag_lines(error) == {'storage_connected': str(storage), 'ib_connected': str(ib)}


def test_the_link_down_with_storage_up_does_not_read_as_a_database_fault():
    """The measured case, in the words the operator reads."""
    text = str(TraderException('place_order()', True, False, STARTED, NEVER))
    assert 'storage_connected: True\n' in text and 'ib_connected: False\n' in text
    assert 'storage_connected: False' not in text and 'ib_connected: True' not in text


# --------------------------------------------------------------------------- 2. text only

@BOTH_ERRORS
def test_nothing_else_of_the_text_changed(error_type):
    error = error_type('place_order()', True, False, STARTED, NEVER, RuntimeError('risk gate rejected: too large'),
                       ['trader.common.exceptions.trader_exception', 'trader.trading.executioner.place_order'])
    assert str(error) == (
        'place_order()\n'
        'startup_time: 2026-12-08 15:00:00\n'
        'last_connect_time: 0001-01-01 00:00:00\n'
        'storage_connected: True\n'
        'ib_connected: False\n'
        'call_stack:\n'
        '    trader.common.exceptions.trader_exception\n'
        '    trader.trading.executioner.place_order\n'
        'inner_exception:\n'
        "    <class 'RuntimeError'>: risk gate rejected: too large")
    assert str(error_type('setup_subscriptions()', False, True, STARTED, NEVER)) == (
        'setup_subscriptions()\n'
        'startup_time: 2026-12-08 15:00:00\n'
        'last_connect_time: 0001-01-01 00:00:00\n'
        'storage_connected: False\n'
        'ib_connected: True\n')


@BOTH_ERRORS
@EVERY_PAIR
def test_the_error_s_fields_are_the_flags_it_was_built_with(error_type, storage, ib):
    """A control (it holds before the repair too): the print was the only swap, so a repair
    that moved the swap into the fields or the argument order fails here."""
    error = error_type('place_order()', storage, ib, STARTED, NEVER)
    assert (error.storage_connected, error.ib_connected) == (storage, ib)
    assert error.args[:3] == ('place_order()', storage, ib)
    assert (error.message, error.startup_time, error.last_connect_time) == ('place_order()', STARTED, NEVER)


# --------------------------------------------------------------------------- 3. the factory

def _a_trader(*, storage, ib):
    trader = SimpleNamespace(client=SimpleNamespace(is_connected=lambda: ib), startup_time=STARTED,
                             last_connect_time=NEVER)
    if storage:
        trader.data = object()
    return trader


@EVERY_PAIR
def test_the_factory_s_error_says_which_of_the_two_is_down(storage, ib):
    error = trader_exception(_a_trader(storage=storage, ib=ib), TraderException, message='publish_contract()')
    assert _flag_lines(error) == {'storage_connected': str(storage), 'ib_connected': str(ib)}
    assert (error.storage_connected, error.ib_connected) == (storage, ib)


def test_a_trader_that_never_built_its_client_reads_as_not_connected():
    """connect() can fail before there is a client or a database at all."""
    error = trader_exception(SimpleNamespace(startup_time=STARTED), TraderConnectionException,
                             message='trading_runtime connect() exception', inner=OSError('refused'))
    assert _flag_lines(error) == {'storage_connected': 'False', 'ib_connected': 'False'}


# --------------------------------------------------------------------------- 4. the real executioner

def _storage_up(server):
    server.data = object()                     # what trader_exception() reads as "storage is there"
    return server


def _socket_down(server):
    """The link as production reads it - ``IBAIORx.is_connected`` over the IB client's own
    ``isConnected`` - on a real ib_async client that was never connected."""
    socket = new_ib()
    assert socket.isConnected() is False
    server.client.ib.isConnected = socket.isConnected
    server.client.is_connected = lambda: IBAIORx.is_connected(server.client)
    return server


@pytest.mark.asyncio
async def test_a_direct_order_refused_with_the_ib_socket_down_says_so(servers):
    server = _socket_down(_storage_up(servers(0.0, required=False)))
    server.risk_gate.limits.max_open_orders = 0                # the gate refuses every opening

    reply = await _direct(server, 'BUY', 50.0)

    # The refusal it always was: a failed reply in the gate's words, nothing at the broker ...
    assert not reply.is_success() and server.placed == []
    assert 'risk gate rejected' in reply.error
    # ... whose diagnosis now names the link, not the database.
    assert _flag_lines(reply.error) == {'storage_connected': 'True', 'ib_connected': 'False'}


@pytest.mark.asyncio
async def test_a_direct_order_refused_with_no_database_and_the_link_up_says_that(servers):
    server = servers(0.0, required=False)                      # the fixture: no `data`, a connected client
    server.risk_gate.limits.max_open_orders = 0

    reply = await _direct(server, 'BUY', 50.0)

    assert not reply.is_success() and server.placed == []
    assert _flag_lines(reply.error) == {'storage_connected': 'False', 'ib_connected': 'True'}


# --------------------------------------------------------------------------- 5. no exit is touched

# The two states in which the text changed, and the state in which it did not (both up).
STATES = {
    'the link down, storage up': lambda server: _socket_down(_storage_up(server)),
    'storage absent, the link up': lambda server: server,
}


async def _sent(servers, exit_name, prepare):
    held, stop, send, action, quantity, limit, _expected = EXITS[exit_name]
    server = prepare(servers(held, required=False))
    if stop:
        await _a_working_stop(server, stop, 'global')
    return server, await send(server, action, quantity, limit)


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(STATES))
@pytest.mark.parametrize('exit_name', sorted(EXITS))
async def test_an_exit_is_the_same_order_whichever_flag_is_down(servers, exit_name, state):
    held, stop, _send, _action, quantity, _limit, expected = EXITS[exit_name]
    changed, reply = await _sent(servers, exit_name, STATES[state])
    plain, control = await _sent(servers, exit_name, _storage_up)       # both up: the text is as it was

    at_the_broker = _at_the_broker(changed)
    crossing = quantity > abs(held)
    # Without the proposal requirement the opening half of a crossing order may be placed too:
    # the reduction is the first order, and the whole list is compared below.
    assert [(order['action'], order['quantity'], order['orderType']) for order in at_the_broker][:len(expected)] == (
        expected)
    exits = [order for order in at_the_broker[:len(expected)] if order['orderType'] != 'STP']
    assert exits and all(order['exit'] is True for order in exits), at_the_broker
    assert at_the_broker == _at_the_broker(plain), 'a connection flag changed what reached the broker'
    assert _cancelled(changed) == _cancelled(plain) == ([('STP', stop)] if stop else [])
    assert changed.client.ib.cancelOrder.call_count == plain.client.ib.cancelOrder.call_count
    assert reply.is_success() == control.is_success() and reply.error == control.error
    # Both servers number their orders from the same start, so the outcomes compare as they are.
    assert getattr(reply, 'execution_outcome', None) == getattr(control, 'execution_outcome', None)
    if not crossing:
        assert reply.is_success() and not reply.error, reply.error


def _without_the_flags(text):
    return [line for line in str(text).split('\n') if not line.startswith(('storage_connected: ', 'ib_connected: '))]


@pytest.mark.asyncio
async def test_an_exit_that_is_answered_with_the_diagnosis_is_answered_the_same_whichever_flag_is_down(servers):
    """The one way an exit meets this text: its placement fails before anything is handed to
    the broker (here the reservation raises), and the executioner wraps the failure in the
    diagnosis. The answer - failed, marked as having sent nothing, the intent's verdict, every
    other line of the text - does not depend on the two flags; only their two lines differ."""
    answers = {}
    for state, prepare in {**STATES, 'both up': _storage_up}.items():
        server = prepare(servers(100.0, required=False))

        async def no_reservation(order, **_):
            raise RuntimeError('the reservation could not be made')

        server.reserve_broker_order = no_reservation
        reply = await _direct(server, 'SELL', 100.0, client_intent_id='the-close')
        assert server.placed == [] and server.client.ib.cancelOrder.call_count == 0
        answers[state] = (reply.is_success(), bool(getattr(reply, 'not_submitted', False)),
                          server.server_order_journal().get('the-close')['status'], _without_the_flags(reply.error))
        assert 'the reservation could not be made' in reply.error and 'storage_connected: ' in reply.error

    assert answers['the link down, storage up'] == answers['storage absent, the link up'] == answers['both up']
    assert answers['both up'][:3] == (False, True, 'REJECTED')


def test_the_exits_compared_are_the_kinds_an_exit_can_be():
    assert {'a plain close', 'a partial close', "a close beside the operator's own working stop",
            'the reduction half of a position-crossing order', "a strategy's close"} <= set(EXITS)
