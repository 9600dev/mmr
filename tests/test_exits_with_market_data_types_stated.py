"""Exits on a service that states its market-data types: what reaches the broker.

D62 (owner decision 33) edits no order path. It changes what is written about MARKET DATA -
which market-data type a stream is asked for under - and adds one setting,
``ib_market_data_type``, the type the connection is set to at connect. The ways the unit can
touch an order are therefore two, and this file is the differential of exits for both: the
same orders, on services started in each state, on the tree before the unit and on the tree
with it.

  * the setting: a value that is not 1, 2, 3 or 4 does not end the start (decision 15: "start,
    ERROR, refuse opens (never exits)") - it is one more configuration finding, and while it
    stands every OPENING is refused;
  * the streams: a live stream and a delayed one are published before the order is handed
    over, so the order is placed on a connection that carries them and their type messages.

THE STATES (``CLEAN`` is the control)

    ``CLEAN``             the harness's file as it is: the key is not stated; the type is 3.
    ``LIVE_ONLY``         ``ib_market_data_type: 1`` - a type. (BEFORE the unit the key was one
                          nothing read: a finding, and every opening refused.)
    ``ZERO``              ``ib_market_data_type: 0`` - no type.
    ``TEXT``              ``ib_market_data_type: 3x``.
    ``FIVE_BY_VARIABLE``  ``IB_MARKET_DATA_TYPE=5`` in the environment over a clean file: the
                          finding is on the value the Trader HOLDS. (BEFORE the unit nothing
                          read the variable.)
    ``STREAMS``           the clean file; a live stream and a delayed stream are published
                          (as strategy_service publishes them) before the order.

THE ORDERS  tests/limits_file_harness.py: ten exits (a plain close, a partial close at a limit,
the cover of a short, a partial cover, a close beside the operator's own stop, a forex close, a
strategy's close beside its own stop, a protective stop, a resize trim, the operator's close
behind a strategy's stop), two position-crossing orders and two openings (one on each order
path) - each handed to the ``TraderServiceApi`` method the RPC server calls, in a service of
its own, and read at the wire.

WHAT WAS MEASURED (``MMR_D62_EXITS_OUT=<path>`` writes every record as JSON; the two trees'
files were compared, 2026-12-15):

    * every exit, in every state, reaches the broker as the same order on both trees - every
      field of the request as it arrived on the wire - with the same cancels beside it, the
      same answer and no margin preview. Nothing is cancelled, shrunk, resized, delayed or
      withheld by the unit;
    * the reduction of a position-crossing order is sent as before, in every state; its
      opening remainder is refused where a finding stands ("refuse opens (never exits)");
    * an OPENING is refused in ``ZERO`` and ``TEXT`` on both trees (before: the key was read
      by nothing; now: its value is no type), is refused in ``FIVE_BY_VARIABLE`` on the tree
      with the unit only (the variable is read now), and is SENT in ``LIVE_ONLY`` on the tree
      with the unit only (the key is one the file may state now).
"""
import json
import os

import pytest
from ib_async import Stock

from limits_file_harness import EXITS, FLIPS, LOOSE, OPENS, WORKING_AT_THE_BROKER, Broker, on_the_wire, said
from trader.container import Container
from trader.trading.trading_runtime import Trader
from trader_connect_harness import Stage

CLEAN = 'the key is not stated'
LIVE_ONLY = 'the live type, 1'
ZERO = 'a type of 0'
TEXT = 'text where the type should be'
FIVE_BY_VARIABLE = 'IB_MARKET_DATA_TYPE=5 over a clean file'
STREAMS = 'a live and a delayed stream published before the order'
WRITTEN = {
    CLEAN: '',
    LIVE_ONLY: 'ib_market_data_type: 1\n',
    ZERO: 'ib_market_data_type: 0\n',
    TEXT: 'ib_market_data_type: 3x\n',
    FIVE_BY_VARIABLE: '',
    STREAMS: '',
}
STATES = tuple(WRITTEN)
WITH_A_FINDING = (ZERO, TEXT, FIVE_BY_VARIABLE)
WITHOUT = (CLEAN, LIVE_ONLY, STREAMS)
NOT_UNDERSTOOD = 'trader.yaml is not understood (1 finding(s): '
UNTIL = '); new exposure is disabled until trader_service is restarted on a corrected file'
PHRASE = "'ib_market_data_type' is not 1, 2, 3 or 4"
FILING_WORDS = ('unknown', 'refus', 'reject', 'connection', 'timeout', 'timed out', 'margin', 'leverage',
                'risk gate', 'deferred')
OPENINGS = {name: OPENS[name] for name in ('a new long at a limit', 'an approved opening at the market')}
ORDERS = {**{('exit', name): order.send for name, order in EXITS.items()},
          **{('flip', name): flip[0] for name, flip in FLIPS.items()},
          **{('open', name): order.send for name, order in OPENINGS.items()}}
# Two instruments no order here names and the broker has no quote for: a strategy's feed
# (live) and a feed asked for as delayed.
LIVE_STREAM = Stock(conId=15124833, symbol='NFLX', exchange='SMART', currency='USD')
DELAYED_STREAM = Stock(conId=4036818, symbol='BHP', exchange='ASX', currency='AUD')
_RECORDS: dict = {}


def drive(tmp_path, kind: str, name: str, state: str) -> dict:
    """One order, on a service of its own started in ``state``: what reached the broker."""
    stop_owner = EXITS[name].stop_owner if kind == 'exit' else 'manual'
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path, patch)
        try:
            stage.write_config(max_open_orders=LOOSE, extra=WRITTEN[state])
            patch.delenv('IB_MARKET_DATA_TYPE', raising=False)
            if state == FIVE_BY_VARIABLE:
                patch.setenv('IB_MARKET_DATA_TYPE', '5')
            stage.gateway = Broker(stop_owner)
            stage.start_loop()
            try:
                trader = Container().resolve(Trader, simulation=False)
                trader.connect()
            except Exception as ex:      # noqa: BLE001 - "no service" is the record
                return {'started': False, 'why': f'{type(ex).__name__}: {ex}'.splitlines()[0]}
            assert stage.settle(lambda: trader.scheduler is not None), 'the first setup never finished'
            assert trader.book.get_open_order_count() == WORKING_AT_THE_BROKER
            api = stage.endpoint('RPCServer').arguments['instance']
            send = ORDERS[kind, name]
            before = len(stage.gateway.requests)

            async def hand_over():
                if state == STREAMS:
                    api.publish_contract(LIVE_STREAM, False)
                    api.publish_contract(DELAYED_STREAM, True)
                return await send(api)

            result = stage.run(hand_over())
            assert stage.unhandled == [], stage.unhandled
            broker, answer = stage.gateway, said(result)
            return {
                'started': True,
                'orders': [[order['contract']['symbol'], order['contract']['secType'], order['order']['action'],
                            float(order['order']['totalQuantity']), order['order']['orderType']]
                           for order in map(on_the_wire, broker.placed)],
                'wire': [on_the_wire(request) for request in broker.placed],
                'cancelled': list(broker.cancelled), 'previews': len(broker.previews),
                'success': answer['success'], 'error': answer['error'], 'outcome': answer['outcome'],
                'not_submitted': getattr(result, 'not_submitted', None) is True,
                'config_findings': trader.status().get('config_findings'),
                'type_at_connect': trader.market_data,
                # how many market-data requests the service wrote for this order (the type
                # messages beside them are what the unit changes, and are not compared)
                'market_data_requests': broker.requests[before:].count('message 1'),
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
            path = os.environ.get('MMR_D62_EXITS_OUT')
            if path:
                with open(path, 'w') as out:
                    json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
        return cache[key]
    return get


def _sent(got) -> list:
    return [tuple(order) for order in got['orders']]


def _wire(got, state) -> list:
    """The orders as they arrived. A stream takes a request id, and ib_async numbers orders
    and requests from one counter: on a service that published two streams first every order
    id is two higher (on both trees). There, the orders are compared without their ids."""
    if state != STREAMS:
        return got['wire']
    return [{key: value for key, value in order.items() if key != 'orderId'} for order in got['wire']]


def _each(names, states):
    return [pytest.param(name, state, id=f'{name}; {state}') for state in states for name in names]


class TestEveryExitReachesTheBrokerAsItDidBeforeTheUnit:
    """Nothing here names anything the unit adds: this class is run, as it is, on the tree
    before the unit too, and the records of the two trees are compared."""

    @pytest.mark.parametrize('name, state', _each(EXITS, STATES))
    def test_the_same_order_with_the_same_cancels_and_the_same_answer(self, driven, name, state):
        """``EXITS[name].reaches`` / ``.displaces`` are what the tree before sent and cancelled
        (tests/test_limits_file_exit_safety.py holds the same table)."""
        order, got = EXITS[name], driven('exit', name, state)
        assert got['started'] is True, got
        if order.reaches is None:                 # held behind another owner's stop, as before
            assert _sent(got) == [] and got['cancelled'] == []
            assert got['success'] is False and 'DEFERRED' in got['error']
        else:
            assert got['success'] is True, got['error']
            assert _sent(got) == [order.reaches] and got['cancelled'] == list(order.displaces)
        assert got['previews'] == 0
        assert NOT_UNDERSTOOD not in got['error']

    @pytest.mark.parametrize('name, state', _each(EXITS, STATES[1:]))
    def test_field_for_field_what_the_service_that_does_not_state_the_key_sends(self, driven, name, state):
        clean, got = driven('exit', name, CLEAN), driven('exit', name, state)
        assert _wire(got, state) == _wire(clean, state)
        for part in ('cancelled', 'previews', 'success', 'error', 'outcome'):
            assert got[part] == clean[part], part

    def test_the_table_has_every_kind_of_exit(self):
        reaches = [order.reaches for order in EXITS.values() if order.reaches is not None]
        assert len(EXITS) == 10 and len(set(reaches)) == 8
        assert {order[4] for order in reaches} == {'MKT', 'LMT', 'STP'}
        assert {order[2] for order in reaches} == {'BUY', 'SELL'}
        assert any(order.stop_owner != 'manual' for order in EXITS.values())

    @pytest.mark.parametrize('name, state', _each(FLIPS, STATES))
    def test_the_reduction_of_a_position_crossing_order_is_sent_whole_and_first(self, driven, name, state):
        clean, got = driven('flip', name, CLEAN), driven('flip', name, state)
        assert _sent(got)[:1] == [FLIPS[name][1]]
        assert _wire(got, state)[:1] == _wire(clean, state)[:1] and got['cancelled'] == clean['cancelled']


class TestTheStatesAreTheOnesTheUnitReportsIn:
    @pytest.mark.parametrize('state', STATES)
    def test_the_service_starts_in_every_state_and_says_what_it_found(self, driven, state):
        got = driven('exit', 'a plain close', state)
        assert got['started'] is True, got
        if state in WITH_A_FINDING:
            assert got['config_findings'] == [PHRASE] and got['type_at_connect'] == 3
        else:
            assert got['config_findings'] is None
            assert got['type_at_connect'] == {CLEAN: 3, LIVE_ONLY: 1, STREAMS: 3}[state]


class TestAnOpeningWhileTheTypeIsNone:
    @pytest.mark.parametrize('name, state', _each(OPENINGS, WITH_A_FINDING))
    def test_on_both_order_paths_nothing_is_reserved_previewed_or_sent(self, driven, name, state):
        got = driven('open', name, state)
        assert _sent(got) == [] and got['cancelled'] == [] and got['previews'] == 0
        assert got['success'] is False and got['not_submitted'] is True
        assert NOT_UNDERSTOOD + PHRASE + UNTIL in got['error']
        sentence = (NOT_UNDERSTOOD + PHRASE + UNTIL).lower()
        assert not [word for word in FILING_WORDS if word in sentence]
        assert 'UNKNOWN:' not in got['error'] and 'DEFERRED:' not in got['error']

    @pytest.mark.parametrize('name, state', _each(FLIPS, WITH_A_FINDING))
    def test_the_opening_remainder_of_a_position_crossing_order_is_not_sent(self, driven, name, state):
        got = driven('flip', name, state)
        assert _sent(got) == [FLIPS[name][1]], 'the reduction, whole, once - and no remainder after it'
        assert got['error'].startswith('PARTIAL: reduction SUBMITTED; opening REJECTED: ' + NOT_UNDERSTOOD + PHRASE)

    @pytest.mark.parametrize('name, state', _each(OPENINGS, WITHOUT))
    def test_with_a_type_or_none_stated_an_opening_is_sent_as_before(self, driven, name, state):
        got = driven('open', name, state)
        assert got['success'] is True, got['error']
        assert _sent(got) == [OPENINGS[name].reaches] and got['previews'] == 1

    @pytest.mark.parametrize('name, state', _each(FLIPS, WITHOUT))
    def test_with_a_type_or_none_stated_a_position_crossing_order_goes_out_whole(self, driven, name, state):
        got = driven('flip', name, state)
        assert _sent(got) == [FLIPS[name][1], FLIPS[name][2]] and got['success'] is True
