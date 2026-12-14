"""Exits while a connection's subscription setup has not completed: what reaches the broker.

Owner decision 17a: "Retry, never exit: force the reconnect path with one ERROR; opens refused,
exits served until setup completes". A setup that does not complete at the first connect now
forces the reconnect path, and while the CURRENT connection's setup has not completed every
opening is refused by the shared opening policy (``broker_setup: unevaluable:setup-incomplete``).
This file is the differential of exits for that change: the same orders, in the same states,
on the tree before it and on the tree with it.

THE STATES (each is one the change newly refuses or reports in)

    ``FIRST_NO_ORDERS``     the service starts and the first setup's open-orders request is
                            never answered. Before: the setup failed once and the process
                            served RPC half-wired on its first connection, for good. Now: one
                            ERROR, a second connection, and the setup run again on it - where
                            the same request waits (held there for as long as the order takes).
    ``FIRST_NO_POSITIONS``  the same with the positions request. The harness makes no start-up
                            sync of ib_async's own, so in this state NO read of the account's
                            positions exists on either tree.
    ``RECONNECT``           a clean start; the socket drops; on the new connection the setup's
                            open-orders request waits. Both trees are on their second
                            connection, half-way through its setup.

THE ORDERS  tests/limits_file_harness.py: ten exits (a plain close, a partial close at a limit,
the cover of a short, a partial cover, a close beside the operator's own stop, a forex close, a
strategy's close beside its own stop, a protective stop, a resize trim, the operator's close
behind a strategy's stop), two position-crossing orders and four openings - each handed to the
``TraderServiceApi`` method the RPC server calls, in a service of its own, and read at the wire.

WHAT WAS MEASURED (``MMR_D07_EXITS_OUT=<path>`` writes every record as JSON; the two trees'
files were compared, 2026-12-14), and is pinned below as ``BEFORE_...`` - what the tree before
the change sent:

    * FIRST_NO_ORDERS and RECONNECT: every exit, and the reduction of every position-crossing
      order, reaches the broker as the same order - every field of the request as it arrived
      on the wire but the order id, which is a counter - with the same cancels beside it (none)
      and the same answer on both trees. Nothing is cancelled, shrunk or resized by the change.
    * The differences, each with the sentence that accepts it:
        - the tree with the change is on a SECOND connection after a failed first setup
          ("force the reconnect path with one ERROR"), and no task exception is left
          unretrieved;
        - an OPENING, and the opening remainder of a position-crossing order, is refused in
          all three states ("opens refused ... until setup completes") where the tree before
          sent it;
        - FIRST_NO_POSITIONS: with no read of the positions at all, the server classifies
          every order as an OPENING, on both trees, as it always has (an order whose position
          cannot be read is an opening). Before, such an order was judged by the opening gates
          of a half-wired process and SENT AS AN OPENING when they passed; now it is refused
          like any other opening until the setup has read the positions ("opens refused,
          exits served until setup completes"; rule 4 of the unit: "An order whose position
          cannot be read is still classified as an opening, as today, and is then refused").
          In production ib_async's own start-up sync reads the positions before the setup
          asks; this state is the one where that read failed as well.
    * After the retried setup completes, every exit goes out as a set-up service sends it
      (tests/test_limits_file_exit_safety.py's table), which is the last class here.
"""
import json
import os

import pytest

import trader.listeners.ibreactive as ibreactive
import trader.trading.trading_runtime as trading_runtime
from limits_file_harness import EXITS, FLIPS, LOOSE, OPENS, WORKING_AT_THE_BROKER, Broker, on_the_wire, said
from trader.container import Container
from trader.trading.trading_runtime import Trader
from trader_connect_harness import Stage

FIRST_NO_ORDERS = 'first connect, the open orders unanswered'
FIRST_NO_POSITIONS = 'first connect, the positions unanswered'
RECONNECT = 'a reconnect whose setup waits for the open orders'
AFTER_THE_RETRY = 'first connect, the open orders unanswered once: after the retried setup'
STATES = (FIRST_NO_ORDERS, FIRST_NO_POSITIONS, RECONNECT)
POSITIONS_READ = (FIRST_NO_ORDERS, RECONNECT)        # the states in which the server can classify an exit
FIRST_BOUND_S, HELD_S = 0.3, 300.0
REFUSED = 'IB subscriptions are not set up on this connection (setup pending or being retried); new exposure is disabled'
ORDERS = {**{('exit', name): order.send for name, order in EXITS.items()},
          **{('flip', name): flip[0] for name, flip in FLIPS.items()},
          **{('open', name): order.send for name, order in OPENS.items()}}
_RECORDS: dict = {}

# BEFORE: what the tree before the change sent (measured on it, 2026-12-14), as
# (symbol, security type, action, quantity, order type). In FIRST_NO_ORDERS and in RECONNECT
# every exit went out as asked, whole, with no cancel beside it and no margin preview - the
# book of working orders has not been read in either state, so no stop is displaced and
# nothing is held behind one (which is what a half-wired process does, on both trees).
BEFORE_EXITS = {
    'a plain close': ('MSFT', 'STK', 'SELL', 60.0, 'MKT'),
    'a partial close at a limit': ('MSFT', 'STK', 'SELL', 25.0, 'LMT'),
    'the cover of a short': ('AAPL', 'STK', 'BUY', 40.0, 'MKT'),
    'a partial cover at a limit': ('AAPL', 'STK', 'BUY', 10.0, 'LMT'),
    'a close beside the operator\'s own stop': ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
    'the close of a forex position': ('EUR', 'CASH', 'SELL', 20000.0, 'MKT'),
    'a strategy\'s close beside its own stop': ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
    'a protective stop under an unprotected long': ('MSFT', 'STK', 'SELL', 60.0, 'STP'),
    'a resize that trims a long': ('MSFT', 'STK', 'SELL', 15.0, 'MKT'),
    'the operator\'s close behind a strategy\'s stop': ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
}
# ... a position-crossing order went out as its reduction and its opening remainder ...
BEFORE_FLIPS = {name: (flip[1], flip[2]) for name, flip in FLIPS.items()}
# ... and every opening went out (after one margin preview), in all three states.
BEFORE_OPENS = {name: order.reaches for name, order in OPENS.items()}
# FIRST_NO_POSITIONS, before: nothing could be classified as an exit, so each of these was
# judged as an OPENING (one margin preview; none for forex) and sent whole when the gates
# passed - the position-crossing orders as ONE order of the whole quantity. The two that ask
# the server to prove a reduction first were not sent, and are not now.
BEFORE_SENT_AS_AN_OPENING = {name: order for name, order in BEFORE_EXITS.items()
                             if name not in ('a protective stop under an unprotected long',
                                             'a resize that trims a long')}
BEFORE_NOT_SENT_WITHOUT_POSITIONS = {
    'a protective stop under an unprotected long': 'standalone orders are protective/exit-class only',
    'a resize that trims a long': 'DEFERRED: complete broker state unavailable',
}


class _Bounds:
    """How long MMR waits for its own positions and open-orders requests: ``seconds`` (the
    production value is 30 s). After the FIRST request that is given up on, every later one
    waits ``HELD_S`` - longer than a test - so the state after the failure holds still."""

    def __init__(self, stage: Stage):
        self.seconds, self.given_up = 30.0, []
        real, bounds = ibreactive.single_flight, self

        async def bounded(ib, key, call, timeout=10.0):
            try:
                return await real(ib, key, call, min(timeout, bounds.seconds))
            except TimeoutError:
                bounds.given_up.append(key)
                bounds.seconds = HELD_S
                raise

        stage.monkeypatch.setattr(ibreactive, 'single_flight', bounded)
        stage.monkeypatch.setattr(trading_runtime, 'single_flight', bounded)


def _enter(stage: Stage, trader: Trader, bounds: _Bounds, state: str) -> None:
    gateway = stage.gateway
    if state == RECONNECT:
        trader.connect()
        assert stage.settle(lambda: trader.scheduler is not None
                            and trader.book.get_open_order_count() == WORKING_AT_THE_BROKER)
        stage.settle(timeout=0.2)                # the start-up reconciliation (10 ms after the setup) has run
        bounds.seconds, asked = HELD_S, len(gateway.requests)
        gateway.silent = {'openOrders'}
        trader.client.ib.client.conn.connection_lost(None)                  # the peer closes the socket
        assert stage.settle(lambda: gateway.connections == 2 and 'openOrders' in gateway.requests[asked:]
                            and trader.client.ib.isConnected(), timeout=10.0)
        return
    if state == AFTER_THE_RETRY:
        gateway.silent, gateway.silent_times = {'openOrders'}, 1
        bounds.seconds = FIRST_BOUND_S
        trader.connect()
        assert stage.settle(lambda: gateway.connections == 2 and trader.scheduler is not None
                            and trader.book.get_open_order_count() == WORKING_AT_THE_BROKER
                            and not getattr(trader, '_reconnecting', False), timeout=10.0)
        stage.settle(timeout=0.2)                # the start-up reconciliation has run
        return
    unanswered = 'openOrders' if state == FIRST_NO_ORDERS else 'positions'
    gateway.silent = {unanswered}
    bounds.seconds = FIRST_BOUND_S
    trader.connect()
    assert stage.settle(lambda: bounds.given_up, timeout=10.0), 'the first setup never gave up on its request'
    # Before the change nothing more happens, ever. With it: a second connection, and the
    # setup's request made again on it (and held). A second is far more than that takes.
    stage.settle(lambda: gateway.connections == 2 and gateway.requests.count(unanswered) >= 2
                 and trader.client.ib.isConnected(), timeout=1.0)


def drive(tmp_path, kind: str, name: str, state: str) -> dict:
    """One order, in one state, through a service of its own: what reached the broker."""
    stop_owner = EXITS[name].stop_owner if kind == 'exit' else 'manual'
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path, patch)
        try:
            stage.write_config(max_open_orders=LOOSE)
            stage.gateway = Broker(stop_owner)
            bounds = _Bounds(stage)
            stage.shorten_runtime_sleeps()
            stage.start_loop()
            trader = Container().resolve(Trader, simulation=False)
            _enter(stage, trader, bounds, state)
            api = stage.endpoint('RPCServer').arguments['instance']
            connected, connections = trader.client.ib.isConnected(), stage.gateway.connections
            send = ORDERS[kind, name]

            async def hand_over():
                return await send(api)

            result = stage.run(hand_over())
            broker = stage.gateway
            answer = said(result)
            return {
                'orders': [[order['contract']['symbol'], order['contract']['secType'], order['order']['action'],
                            float(order['order']['totalQuantity']), order['order']['orderType']]
                           for order in map(on_the_wire, broker.placed)],
                'cancelled': list(broker.cancelled), 'previews': len(broker.previews),
                'success': answer['success'], 'error': answer['error'], 'outcome': answer['outcome'],
                'wire': [on_the_wire(request) for request in broker.placed],
                'connected': connected, 'connections': [connections, broker.connections],
                'unretrieved': len(stage.unhandled),
                'setup_complete': trader.status().get('ib_setup_complete'),
            }
        finally:
            stage.close()


@pytest.fixture(scope='module')
def driven(tmp_path_factory):
    cache = {}

    def get(kind, name, state):
        key = (kind, name, state)
        if key not in cache:
            cache[key] = drive(tmp_path_factory.mktemp('service'), kind, name, state)
            _RECORDS[' | '.join(key)] = cache[key]
            path = os.environ.get('MMR_D07_EXITS_OUT')
            if path:
                with open(path, 'w') as out:
                    json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
        return cache[key]
    return get


def _exits(*states):
    return [pytest.param(name, state, id=f'{name}; {state}') for state in states for name in EXITS]


def _sent(got) -> list:
    return [tuple(order) for order in got['orders']]


class TestTheStatesAreTheOnesTheChangeRefusesOrReportsIn:
    @pytest.mark.parametrize('state', STATES)
    def test_the_order_is_handed_over_on_a_live_second_connection_whose_setup_has_not_completed(self, driven, state):
        got = driven('exit', 'a plain close', state)
        assert got['connected'] is True and got['connections'] == [2, 2]
        assert got['setup_complete'] is False
        assert got['unretrieved'] == 0           # the failed setup's exception is nobody's unretrieved task exception

    def test_after_the_retry_the_setup_is_complete_on_the_second_connection(self, driven):
        got = driven('exit', 'a plain close', AFTER_THE_RETRY)
        assert got['connected'] is True and got['connections'] == [2, 2] and got['setup_complete'] is True


class TestEveryExitReachesTheBrokerAsItDidBeforeTheChange:
    """FIRST_NO_ORDERS and RECONNECT: the positions were read, so the server knows an exit."""

    @pytest.mark.parametrize('name, state', _exits(*POSITIONS_READ))
    def test_the_same_order_whole_with_nothing_cancelled_and_no_margin_preview(self, driven, name, state):
        got = driven('exit', name, state)
        assert _sent(got) == [BEFORE_EXITS[name]]
        assert got['cancelled'] == [] and got['previews'] == 0
        assert (got['success'], got['error']) == (True, '')

    def test_the_table_has_every_kind_of_exit(self):
        """A plain close, a partial close, a cover, an exit beside a working stop, a strategy's
        close, a forex close, a protective stop, a resize trim, a close behind another owner's
        stop: "the same" is not one order ten times."""
        assert set(BEFORE_EXITS) == set(EXITS) and len(set(BEFORE_EXITS.values())) == 8
        assert {order[4] for order in BEFORE_EXITS.values()} == {'MKT', 'LMT', 'STP'}
        assert {order[2] for order in BEFORE_EXITS.values()} == {'BUY', 'SELL'}

    @pytest.mark.parametrize('state', POSITIONS_READ)
    @pytest.mark.parametrize('name', list(FLIPS))
    def test_the_reduction_of_a_position_crossing_order_is_sent_and_its_opening_remainder_is_refused(
            self, driven, name, state):
        reduction, remainder = BEFORE_FLIPS[name]
        got = driven('flip', name, state)
        assert _sent(got) == [reduction], 'the reduction, whole, once - and the remainder that used to follow it is not sent'
        assert got['cancelled'] == [] and got['previews'] == 0
        assert got['error'].startswith('PARTIAL: reduction SUBMITTED; opening REJECTED: ' + REFUSED)
        assert remainder[3] > 0


class TestAnOpeningIsRefusedUntilTheSetupHasCompleted:
    @pytest.mark.parametrize('state', STATES)
    @pytest.mark.parametrize('name', list(OPENS))
    def test_on_both_order_paths_in_every_state(self, driven, name, state):
        """Before the change each of these was sent (BEFORE_OPENS), after one margin preview."""
        got = driven('open', name, state)
        assert BEFORE_OPENS[name] is not None
        assert _sent(got) == [] and got['cancelled'] == [] and got['previews'] == 0
        assert got['success'] is False and REFUSED in got['error']


class TestWithNoReadOfThePositionsAtAllAnOrderIsAnOpeningAsItAlwaysWas:
    """FIRST_NO_POSITIONS. The server cannot classify anything as an exit here, on either tree."""

    @pytest.mark.parametrize('name', list(BEFORE_SENT_AS_AN_OPENING) + list(FLIPS))
    def test_what_was_judged_and_sent_as_an_opening_is_refused_like_any_other_opening(self, driven, name):
        got = driven('flip' if name in FLIPS else 'exit', name, FIRST_NO_POSITIONS)
        assert _sent(got) == [] and got['cancelled'] == [] and got['previews'] == 0
        assert got['success'] is False and REFUSED in got['error']
        assert 'PARTIAL' not in got['error'], 'no part of it was classified as a reduction'

    @pytest.mark.parametrize('name', list(BEFORE_NOT_SENT_WITHOUT_POSITIONS))
    def test_what_asks_the_server_to_prove_a_reduction_first_is_answered_as_before(self, driven, name):
        got = driven('exit', name, FIRST_NO_POSITIONS)
        assert _sent(got) == [] and got['cancelled'] == [] and got['previews'] == 0
        assert got['success'] is False and got['error'].startswith(BEFORE_NOT_SENT_WITHOUT_POSITIONS[name])


class TestAfterTheRetriedSetupEveryExitGoesOutAsASetUpServiceSendsIt:
    """Nothing is stranded: the forced reconnect's setup completes and the service is the one
    tests/test_limits_file_exit_safety.py measures - stops are displaced, another owner's stop
    holds the operator's close, an opening is judged by the gates again."""

    @pytest.mark.parametrize('name', list(EXITS))
    def test_an_exit(self, driven, name):
        order, got = EXITS[name], driven('exit', name, AFTER_THE_RETRY)
        if order.reaches is None:
            assert _sent(got) == [] and got['cancelled'] == []
            assert got['success'] is False and 'DEFERRED' in got['error']
        else:
            assert got['success'] is True, got['error']
            assert _sent(got) == [order.reaches] and got['cancelled'] == list(order.displaces)
        assert got['previews'] == 0

    @pytest.mark.parametrize('name', list(OPENS))
    def test_an_opening_is_sent_again(self, driven, name):
        got = driven('open', name, AFTER_THE_RETRY)
        assert got['success'] is True, got['error']
        assert _sent(got) == [OPENS[name].reaches] and got['previews'] == 1
