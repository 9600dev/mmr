"""Exits beside the silent-link count: what reaches the broker (BUG-104, owner decision 17c).

"Four unanswered requests made on that connection; requests made while disconnected neither
counted nor reported." The count of unanswered live requests now belongs to one connection.
No order path reads it: what it decides is WHEN the trader closes a socket for silence, and a
closed socket is a window in which nothing can be sent. This file is the differential of
exits for that change: the same orders, in the same states, on the tree before it and on the
tree with it.

THE STATES (each is one the change counts or reports differently in). All begin alike: the
service is up and has answered one live request; the gateway goes away; the socket drops; the
pulse fires three times during the outage; the gateway comes back and the trader is connected
and subscribed on a second connection.

    ``AFTER_THE_OUTAGE``    nothing more. Before: three failures counted during the outage
                            (and the dead-link ERROR said for them), ``ib_answering=False`` on
                            a connection nothing had asked. Now: zero, ``None``, no ERROR.
    ``ONE_MISS``            the second connection's first live request gets no answer, and
                            the gateway accepts no new connection meanwhile. Before: that was
                            the fourth "in a row" - the trader closed the fresh socket and was
                            in its reconnect loop when the order arrived. Now: one of four.
    ``HALF_OPEN``           the second connection is half-open from then on: nothing sent on
                            it arrives anywhere, and the gateway would accept a new one. One
                            live request has gone unanswered. Before: the carried count closed
                            it at once and the order went out on a third, working connection.
                            Now: it is the first of four, the order is handed to the dead
                            socket, and the trader closes it at the fourth.
    ``SILENT_FIRST``        the control, with no outage in it: the FIRST connection goes
                            half-open after one answered request, and one more has gone
                            unanswered. Nothing is carried on either tree.

THE ORDERS  tests/limits_file_harness.py: ten exits (a plain close, a partial close at a limit,
the cover of a short, a partial cover, a close beside the operator's own stop, a forex close, a
strategy's close beside its own stop, a protective stop, a resize trim, the operator's close
behind a strategy's stop) and two position-crossing orders - each handed to the
``TraderServiceApi`` method the RPC server calls, in a service of its own, and read at the wire.

WHAT WAS MEASURED (``MMR_D08_EXITS_OUT=<path>`` writes every record as JSON; all twelve orders
in all four states on both trees, the files compared, 2026-12-15) and is pinned below:

    * AFTER_THE_OUTAGE: no difference in anything an order meets. Every exit and both halves
      of every position-crossing order reach the broker as the same request, field for field
      but the order id, with the same cancels and the same answer on both trees. (What the
      trader says of the link differs: before, ``ib_answering=False`` with three failures and
      one dead-link ERROR; now ``None``, zero, no ERROR.)
    * ONE_MISS: before, NOTHING reached the broker - the trader had closed its own fresh
      socket ('closing it and reconnecting'), and every exit was answered 'place_order()' (not
      sent) or 'DEFERRED: complete broker state unavailable: Not connected'. Now every exit
      goes out as a set-up service sends it. The unit's brief: "one spurious forced reconnect
      on a fresh connection goes (BUG-104), and with it one window in which live orders read
      Disconnected".
    * HALF_OPEN, the other direction: before, the half-open connection was closed at its first
      unanswered request and eleven of the twelve orders went out on a third connection (the
      twelfth is held behind a strategy's stop on both). Now the order is handed to a socket
      nobody reads, and the connection is closed at ITS OWN fourth unanswered request.
      Accepted by the owner's "four unanswered requests made on that connection" (the brief:
      "a fresh connection that is itself half-open is closed after four unanswered requests
      (about two minutes) where a carried count could have closed it after one; exits handed
      to it meanwhile are ... as on any silent link"). What that is, is the control:
    * SILENT_FIRST: identical on both trees, and identical to HALF_OPEN on the tree with the
      change, order by order (but for the order id). Nothing is cancelled at the broker, shrunk
      or resized in any state on either tree.

The silent-link states wait out production's own deadlines for an order nobody acknowledges
(5 to 24 s each), so the file drives five orders there and three in the control; the measurement
above drove all twelve.
"""
import json
import logging
import os

import pytest
from ib_async._pb import CurrentTime_pb2

import trader.trading.trading_runtime as trading_runtime
from ib3_harness import proto_frame
from limits_file_harness import EXITS, FLIPS, LOOSE, WORKING_AT_THE_BROKER, Broker, on_the_wire, said
from trader.container import Container
from trader.trading.trading_runtime import Trader
from trader_connect_harness import Stage

AFTER_THE_OUTAGE = 'the first connection after an outage of three pulses'
ONE_MISS = 'the same, and its first live request unanswered'
HALF_OPEN = 'the same, half-open from its first live request on'
SILENT_FIRST = 'no outage: the first connection, half-open from its second live request on'
STATES = (AFTER_THE_OUTAGE, ONE_MISS, HALF_OPEN, SILENT_FIRST)
PULSES_IN_THE_OUTAGE = 3
PING_DEADLINE_S = 0.05               # production: 5 s
REQUEST_BOUND_S = 0.3                # production: 15 s and 30 s (the open-orders and positions reads)
_CURRENT_TIME = 49
ORDERS = {**{('exit', name): order.send for name, order in EXITS.items()},
          **{('flip', name): flip[0] for name, flip in FLIPS.items()}}
_RECORDS: dict = {}



class LinkBroker(Broker):
    """The limits harness's broker, which in addition answers a live request (currentTime),
    can be away (every connection attempt refused), can leave the live requests of one
    connection unanswered, and can make one connection half-open (nothing arrives)."""

    def __init__(self, stop_owner: str = 'manual'):
        super().__init__(stop_owner)
        self.away = False
        self.refused = 0                 # connection attempts made while it was away
        self.no_time = set()             # connections (1-based) whose live requests get no answer
        self.half_open = set()           # connections (1-based) on which nothing arrives at all
        self.into_the_void: list = []    # requests written to a half-open connection
        self.live_requests: dict = {}    # connection -> live requests received on it

    def accept(self, ib, client_id: int) -> None:
        if self.away:
            self.refused += 1
            raise ConnectionRefusedError('the gateway is away')
        super().accept(ib, client_id)

    def _received(self, ib, frame: bytes) -> None:
        self._serving = 1 + [id(accepted) for accepted in self.accepted].index(id(ib))
        if self._serving in self.half_open:
            self.into_the_void.append(frame)
            return
        super()._received(ib, frame)

    def _replies(self, name: str, payload: bytes):
        if name == 'currentTime':
            self.live_requests[self._serving] = self.live_requests.get(self._serving, 0) + 1
            if self._serving not in self.no_time:
                yield proto_frame(_CURRENT_TIME, CurrentTime_pb2.CurrentTime(currentTime=1_800_000_000))
            return
        yield from super()._replies(name, payload)


class _Errors(logging.Handler):
    """What trading_runtime said at ERROR."""

    def __init__(self, texts: list):
        super().__init__(level=logging.ERROR)
        self.texts = texts

    def emit(self, record) -> None:
        self.texts.append(record.getMessage())


def _short_ping_deadline(stage: Stage) -> None:
    """The 5 s a live request waits for its answer become ``PING_DEADLINE_S`` (and the 1 s
    between two of them is already shortened with the module's other sleeps)."""
    shortened = trading_runtime.asyncio
    real_wait_for = shortened.wait_for

    class _ShortDeadlines:
        def __getattr__(self, name):
            return getattr(shortened, name)

        @staticmethod
        async def wait_for(awaitable, timeout):
            return await real_wait_for(awaitable, None if timeout is None else min(timeout, PING_DEADLINE_S))

    stage.monkeypatch.setattr(trading_runtime, 'asyncio', _ShortDeadlines())


def _pulse(stage: Stage, trader: Trader) -> None:
    """One heartbeat, as the scheduler fires it, and the live request it started run to its end."""
    async def beat():
        trader._log_pulse()
        task = getattr(trader, '_link_probe_task', None)
        if task is not None:
            await task

    stage.run(beat())
    stage.settle(timeout=0.02)


def _enter(stage: Stage, trader: Trader, state: str) -> None:
    broker = stage.gateway
    trader.connect()
    assert stage.settle(lambda: trader.scheduler is not None
                        and trader.book.get_open_order_count() == WORKING_AT_THE_BROKER)
    stage.settle(timeout=0.2)                    # the start-up reconciliation has run
    _pulse(stage, trader)
    assert trader.link_state()['answering'] is True
    if state == SILENT_FIRST:                    # the control: a silent link that carries nothing, on either tree
        broker.half_open.add(1)
        _pulse(stage, trader)
        stage.settle(timeout=0.3)
        return
    broker.away = True
    trader.client.ib.client.conn.connection_lost(None)                      # the peer closes the socket
    assert stage.settle(lambda: broker.refused >= 1 and not trader.client.ib.isConnected())
    for _ in range(PULSES_IN_THE_OUTAGE):
        _pulse(stage, trader)
    broker.away = False
    assert stage.settle(lambda: broker.connections == 2 and trader.client.ib.isConnected()
                        and not getattr(trader, '_reconnecting', False)
                        and trader.book.get_open_order_count() == WORKING_AT_THE_BROKER, timeout=10.0)
    stage.settle(timeout=0.2)
    if state == AFTER_THE_OUTAGE:
        return
    if state == ONE_MISS:
        broker.no_time.add(2)
        broker.away = True                       # were the socket closed now, nothing could be reached
    else:
        broker.half_open.add(2)
    _pulse(stage, trader)
    stage.settle(timeout=0.3)                    # a forced reconnect, if one was asked for, has been made


def drive(tmp_path, kind: str, name: str, state: str) -> dict:
    """One order, in one state, through a service of its own: what reached the broker."""
    stop_owner = EXITS[name].stop_owner if kind == 'exit' else 'manual'
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path, patch)
        records: list = []
        said_at_error = _Errors(records)
        try:
            stage.write_config(max_open_orders=LOOSE)
            stage.gateway = broker = LinkBroker(stop_owner)
            stage.shorten_runtime_sleeps()
            stage.shorten_request_bounds(REQUEST_BOUND_S)
            _short_ping_deadline(stage)
            stage.start_loop()
            trader = Container().resolve(Trader, simulation=False)
            trading_runtime.logging.addHandler(said_at_error)        # after the Container has configured logging
            _enter(stage, trader, state)
            api = stage.endpoint('RPCServer').arguments['instance']
            at_the_order = {'connected': trader.client.ib.isConnected(), 'connections': broker.connections,
                            'answering': trader.link_state()['answering'],
                            'failures': getattr(getattr(trader, '_link_state', None), 'failures', None)}
            send = ORDERS[kind, name]

            async def hand_over():
                return await send(api)

            result = stage.run(hand_over())
            answer = said(result)
            got = {
                'orders': [[order['contract']['symbol'], order['contract']['secType'], order['order']['action'],
                            float(order['order']['totalQuantity']), order['order']['orderType']]
                           for order in map(on_the_wire, broker.placed)],
                'cancelled': list(broker.cancelled), 'previews': len(broker.previews),
                'success': answer['success'], 'error': answer['error'], 'outcome': answer['outcome'],
                'wire': [on_the_wire(request) for request in broker.placed],
                'into_the_void': len(broker.into_the_void),
                'at_the_order': at_the_order,
                'dead_link_alarms': sum('has not answered a live request' in text for text in records),
                'closed_for_silence': sum('closing it and reconnecting' in text for text in records),
            }
            if state in (HALF_OPEN, SILENT_FIRST):   # nothing is stranded: the fourth of ITS OWN closes it
                before = broker.connections
                for _ in range(3):
                    _pulse(stage, trader)
                stage.settle(lambda: broker.connections == before + 1 and trader.client.ib.isConnected()
                             and not getattr(trader, '_reconnecting', False), timeout=5.0)
                got['afterwards'] = {'connections': broker.connections, 'live_requests': dict(broker.live_requests),
                                     'connected': trader.client.ib.isConnected(),
                                     'closed_for_silence': sum('closing it and reconnecting' in t for t in records)}
            return got
        finally:
            trading_runtime.logging.removeHandler(said_at_error)
            stage.close()


@pytest.fixture(scope='module')
def driven(tmp_path_factory):
    cache = {}

    def get(kind, name, state):
        key = (kind, name, state)
        if key not in cache:
            cache[key] = drive(tmp_path_factory.mktemp('service'), kind, name, state)
            _RECORDS[' | '.join(key)] = cache[key]
            path = os.environ.get('MMR_D08_EXITS_OUT')
            if path:
                with open(path, 'w') as out:
                    json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
        return cache[key]
    return get


def _sent(got) -> list:
    return [tuple(order) for order in got['orders']]


def _without_order_ids(outcome):
    """The answer's per-half detail without the order ids, which are a counter."""
    if not isinstance(outcome, dict):
        return outcome
    return {half: {key: value for key, value in detail.items() if key != 'order_ids'}
            for half, detail in outcome.items()}


def _orders(*states, only=None):
    return [pytest.param(kind, name, state, id=f'{name}; {state}')
            for state in states for kind, name in (only or ORDERS)]


class TestTheStatesAreTheOnesTheChangeCountsDifferentlyIn:
    def test_after_the_outage_nothing_is_counted_and_nothing_was_said(self, driven):
        """Before: ``answering`` False with three failures counted, and one dead-link ERROR."""
        got = driven('exit', 'a plain close', AFTER_THE_OUTAGE)
        assert got['at_the_order'] == {'connected': True, 'connections': 2, 'answering': None, 'failures': 0}
        assert (got['dead_link_alarms'], got['closed_for_silence']) == (0, 0)

    def test_one_unanswered_request_on_the_fresh_connection_is_one_and_the_socket_stays(self, driven):
        """Before: it was "the fourth" - ``connected`` False, the socket closed by the trader
        ('closing it and reconnecting'), and the gateway not to be reached."""
        got = driven('exit', 'a plain close', ONE_MISS)
        assert got['at_the_order'] == {'connected': True, 'connections': 2, 'answering': False, 'failures': 1}
        assert (got['dead_link_alarms'], got['closed_for_silence']) == (0, 0)

    def test_a_half_open_fresh_connection_is_still_the_connection_after_one_unanswered_request(self, driven):
        """Before: closed at once, and the order was handed to a third connection."""
        got = driven('exit', 'a strategy\'s close beside its own stop', HALF_OPEN)
        assert got['at_the_order'] == {'connected': True, 'connections': 2, 'answering': False, 'failures': 1}
        assert got['closed_for_silence'] == 0

    def test_the_control_is_a_first_connection_with_one_unanswered_request(self, driven):
        got = driven('exit', 'a strategy\'s close beside its own stop', SILENT_FIRST)
        assert got['at_the_order'] == {'connected': True, 'connections': 1, 'answering': False, 'failures': 1}


class TestOnALiveFreshConnectionEveryOrderGoesOutAsASetUpServiceSendsIt:
    """AFTER_THE_OUTAGE: the same on both trees. ONE_MISS: before the change NOTHING below
    reached the broker - the trader had closed its own fresh socket - and every exit was
    answered 'place_order()' (not sent) or 'DEFERRED: complete broker state unavailable: Not
    connected'."""

    @pytest.mark.parametrize('kind, name, state', _orders(AFTER_THE_OUTAGE, ONE_MISS,
                                                          only=[key for key in ORDERS if key[0] == 'exit']))
    def test_an_exit(self, driven, kind, name, state):
        order, got = EXITS[name], driven(kind, name, state)
        if order.reaches is None:                # held behind another owner's stop, which stays working
            assert _sent(got) == [] and got['cancelled'] == []
            assert got['success'] is False and 'DEFERRED' in got['error']
        else:
            assert got['success'] is True, got['error']
            assert _sent(got) == [order.reaches] and got['cancelled'] == list(order.displaces)
        assert got['previews'] == 0 and got['into_the_void'] == 0

    @pytest.mark.parametrize('kind, name, state', _orders(AFTER_THE_OUTAGE, ONE_MISS,
                                                          only=[key for key in ORDERS if key[0] == 'flip']))
    def test_a_position_crossing_order_goes_out_as_its_reduction_and_its_remainder(self, driven, kind, name, state):
        _, reduction, remainder = FLIPS[name]
        got = driven(kind, name, state)
        assert got['success'] is True, got['error']
        assert _sent(got) == [reduction, remainder] and got['previews'] == 1 and got['into_the_void'] == 0

    def test_the_table_has_every_kind_of_exit(self):
        """A plain close, a partial close, a cover, an exit beside a working stop, a strategy's
        close, a forex close, a protective stop, a resize trim, a close behind another owner's
        stop, and the reduction of an order that crosses the position."""
        assert len(EXITS) == 10 and len(FLIPS) == 2
        assert {order.reaches[4] for order in EXITS.values() if order.reaches} == {'MKT', 'LMT', 'STP'}
        assert {order.reaches[2] for order in EXITS.values() if order.reaches} == {'BUY', 'SELL'}


# The orders driven on a link that answers nothing. Each takes the production waits of an order
# nobody acknowledges (5 to 24 s), so: one of each kind.
ON_A_SILENT_LINK = [('exit', 'a plain close'), ('exit', 'a partial close at a limit'),
                    ('exit', 'a close beside the operator\'s own stop'),
                    ('exit', 'a strategy\'s close beside its own stop'), ('flip', 'a sell through a long')]
THE_CONTROL = [('exit', 'a plain close'), ('exit', 'a strategy\'s close beside its own stop'),
               ('flip', 'a sell through a long')]


class TestAFreshConnectionThatIsItselfHalfOpenIsASilentLinkLikeAnyOther:
    """The other direction, and the one difference that goes against an exit: before, three
    failures carried from the outage closed the half-open connection at its first unanswered
    request, and the order went out on a third connection (measured: each of these was SENT).
    Now the order is handed to the dead socket, as on any link that has just fallen silent,
    until that connection's own fourth unanswered request. What "as on any silent link" is
    today, on both trees (measured, not changed here): a close with nothing to displace is
    written to the socket and answered as submitted; one that must first cancel a working stop
    is answered UNKNOWN ('competing reduction cancellation not confirmed'); a resize is
    DEFERRED."""

    @pytest.mark.parametrize('kind, name, state', _orders(HALF_OPEN, only=ON_A_SILENT_LINK))
    def test_nothing_reaches_the_broker_and_nothing_at_the_broker_is_cancelled(self, driven, kind, name, state):
        got = driven(kind, name, state)
        assert _sent(got) == [] and got['cancelled'] == [] and got['previews'] == 0
        assert got['into_the_void'] > 0, 'the request was not even written to the half-open socket'

    @pytest.mark.parametrize('kind, name', THE_CONTROL)
    def test_the_order_is_answered_exactly_as_on_a_first_connection_that_fell_silent(self, driven, kind, name):
        """The control carries no count on either tree, and reads the same on both."""
        fresh, control = driven(kind, name, HALF_OPEN), driven(kind, name, SILENT_FIRST)
        for key in ('orders', 'cancelled', 'previews', 'success', 'error', 'into_the_void'):
            assert fresh[key] == control[key], key
        assert _without_order_ids(fresh['outcome']) == _without_order_ids(control['outcome'])

    @pytest.mark.parametrize('kind, name, state', _orders(HALF_OPEN, only=ON_A_SILENT_LINK)
                             + _orders(SILENT_FIRST, only=THE_CONTROL))
    def test_nothing_is_stranded_the_connections_own_fourth_unanswered_request_closes_it(
            self, driven, kind, name, state):
        got = driven(kind, name, state)
        made = 2 if state == HALF_OPEN else 1
        assert got['closed_for_silence'] == 0, 'closed before the order, on fewer than four of its own'
        assert got['afterwards']['closed_for_silence'] == 1
        assert got['afterwards']['connections'] == made + 1 and got['afterwards']['connected'] is True
