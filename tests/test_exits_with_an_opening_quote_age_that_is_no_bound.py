"""Exits on a service whose ``opening_quote_max_age_s`` is no bound: what reaches the broker.

D58 (owner decision 7) adds one setting, ``opening_quote_max_age_s``, and no call site: nothing
on an order path asks the rule it bounds. The ONE way the unit can touch an order is the
setting itself: a value that is no number of seconds from 1 to 86400 does not end the start
(decision 15: "start, ERROR, refuse opens (never exits)") - it is one more configuration
finding, and while it stands every OPENING is refused. This file is the differential of exits
for that: the same orders, on services started in each state the unit newly reports in, on
the tree before the unit and on the tree with it.

THE STATES (``CLEAN`` is the control)

    ``CLEAN``            the harness's file as it is: the key is not stated; the bound is 60 s.
    ``NINETY``           ``opening_quote_max_age_s: 90`` - a bound. (BEFORE the unit the key was
                         one nothing read: a finding, and every opening refused.)
    ``ZERO``             ``opening_quote_max_age_s: 0`` - there is no value that means "off".
    ``TEXT``             ``opening_quote_max_age_s: soon``.
    ``NAN_BY_VARIABLE``  ``OPENING_QUOTE_MAX_AGE_S=nan`` in the environment over a clean file:
                         the finding is on the value the Trader HOLDS. (BEFORE the unit nothing
                         read the variable.)

THE ORDERS  tests/limits_file_harness.py: ten exits (a plain close, a partial close at a limit,
the cover of a short, a partial cover, a close beside the operator's own stop, a forex close, a
strategy's close beside its own stop, a protective stop, a resize trim, the operator's close
behind a strategy's stop), two position-crossing orders and two openings (one on each order
path) - each handed to the ``TraderServiceApi`` method the RPC server calls, in a service of
its own, and read at the wire.

WHAT WAS MEASURED (``MMR_D58_EXITS_OUT=<path>`` writes every record as JSON; the two trees'
files were compared, 2026-12-15):

    * every exit, in every state, reaches the broker as the same order on both trees - every
      field of the request as it arrived on the wire - with the same cancels beside it, the
      same answer and no margin preview. Nothing is cancelled, shrunk, resized, delayed or
      withheld by the unit;
    * the reduction of a position-crossing order is sent as before, in every state; its
      opening remainder is refused where a finding stands ("refuse opens (never exits)");
    * an OPENING is refused in ``ZERO`` and ``TEXT`` on both trees (before: the key was read
      by nothing; now: its value is no bound), is refused in ``NAN_BY_VARIABLE`` on the tree
      with the unit only (the variable is read now), and is SENT in ``NINETY`` on the tree with
      the unit only (the key is one the file may state now).
"""
import json
import os

import pytest

from limits_file_harness import EXITS, FLIPS, LOOSE, OPENS, WORKING_AT_THE_BROKER, Broker, on_the_wire, said
from trader.container import Container
from trader.trading.trading_runtime import Trader
from trader_connect_harness import Stage

CLEAN = 'the key is not stated'
NINETY = 'a bound of 90 s'
ZERO = 'a bound of 0'
TEXT = 'text where the bound should be'
NAN_BY_VARIABLE = 'OPENING_QUOTE_MAX_AGE_S=nan over a clean file'
WRITTEN = {
    CLEAN: '',
    NINETY: 'opening_quote_max_age_s: 90\n',
    ZERO: 'opening_quote_max_age_s: 0\n',
    TEXT: 'opening_quote_max_age_s: soon\n',
    NAN_BY_VARIABLE: '',
}
STATES = tuple(WRITTEN)
WITH_A_FINDING = (ZERO, TEXT, NAN_BY_VARIABLE)
WITHOUT = (CLEAN, NINETY)
NOT_UNDERSTOOD = 'trader.yaml is not understood (1 finding(s): '
UNTIL = '); new exposure is disabled until trader_service is restarted on a corrected file'
PHRASE = "'opening_quote_max_age_s' is not a number of seconds from 1 to 86400"
FILING_WORDS = ('unknown', 'refus', 'reject', 'connection', 'timeout', 'timed out', 'margin', 'leverage',
                'risk gate', 'deferred')
OPENINGS = {name: OPENS[name] for name in ('a new long at a limit', 'an approved opening at the market')}
ORDERS = {**{('exit', name): order.send for name, order in EXITS.items()},
          **{('flip', name): flip[0] for name, flip in FLIPS.items()},
          **{('open', name): order.send for name, order in OPENINGS.items()}}
_RECORDS: dict = {}


def drive(tmp_path, kind: str, name: str, state: str) -> dict:
    """One order, on a service of its own started in ``state``: what reached the broker."""
    stop_owner = EXITS[name].stop_owner if kind == 'exit' else 'manual'
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path, patch)
        try:
            stage.write_config(max_open_orders=LOOSE, extra=WRITTEN[state])
            patch.delenv('OPENING_QUOTE_MAX_AGE_S', raising=False)
            if state == NAN_BY_VARIABLE:
                patch.setenv('OPENING_QUOTE_MAX_AGE_S', 'nan')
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

            async def hand_over():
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
                'bound': getattr(trader, '_opening_quote_max_age_s', 'not held'),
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
            path = os.environ.get('MMR_D58_EXITS_OUT')
            if path:
                with open(path, 'w') as out:
                    json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
        return cache[key]
    return get


def _sent(got) -> list:
    return [tuple(order) for order in got['orders']]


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
        for part in ('wire', 'cancelled', 'previews', 'success', 'error', 'outcome'):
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
        assert got['wire'][:1] == clean['wire'][:1] and got['cancelled'] == clean['cancelled']


class TestTheStatesAreTheOnesTheUnitReportsIn:
    @pytest.mark.parametrize('state', STATES)
    def test_the_service_starts_in_every_state_and_says_what_it_found(self, driven, state):
        got = driven('exit', 'a plain close', state)
        assert got['started'] is True, got
        if state in WITH_A_FINDING:
            assert got['config_findings'] == [PHRASE] and got['bound'] is None
        else:
            assert got['config_findings'] is None and got['bound'] == {CLEAN: 60.0, NINETY: 90.0}[state]


class TestAnOpeningWhileTheBoundIsNone:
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
    def test_with_a_bound_or_none_stated_an_opening_is_sent_as_before(self, driven, name, state):
        got = driven('open', name, state)
        assert got['success'] is True, got['error']
        assert _sent(got) == [OPENINGS[name].reaches] and got['previews'] == 1

    @pytest.mark.parametrize('name, state', _each(FLIPS, WITHOUT))
    def test_with_a_bound_or_none_stated_a_position_crossing_order_goes_out_whole(self, driven, name, state):
        got = driven('flip', name, state)
        assert _sent(got) == [FLIPS[name][1], FLIPS[name][2]] and got['success'] is True
