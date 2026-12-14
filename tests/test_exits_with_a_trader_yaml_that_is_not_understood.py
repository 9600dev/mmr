"""Exits on a service whose trader.yaml is not understood: what reaches the broker.

Owner decision 15 (2026-12-13): "Start, refuse opens (recommended): start, ERROR, refuse opens
(never exits) until the file is understood; ... 0 is the only off for the approver tier". A
trader_service started on a trader.yaml with a FINDING - a key no component reads, a key
stated twice, a policy value that is not one - now refuses every order the server classifies
as an OPENING, at the shared opening policy and at the placement chokepoint. This file is the
differential of exits for that change: the same orders, on services started on such files, on
the tree before the change and on the tree with it.

THE STATES (each is one the change newly refuses or reports in; ``CLEAN`` is the control)

    ``CLEAN``            the harness's file as it is: every key known, nothing stated twice.
    ``MISSPELT``         ``require_proposal_aproval: true`` appended: a key nothing reads.
    ``TWICE``            ``require_proposal_approval`` stated twice, true then false.
    ``NEGATIVE``         ``approver_required_above_usd: -5000``.
    ``TEXT``             ``approver_required_above_usd: '5,000'``. BEFORE the change this
                         service did not start: ``Trader.connect()`` compared the text with 0,
                         raised, and took every exit with it ("old: no service").
    ``NAN_BY_VARIABLE``  ``APPROVER_REQUIRED_ABOVE_USD=nan`` in the environment over a clean
                         file: the finding is on the value the Trader HOLDS.

THE ORDERS  tests/limits_file_harness.py: ten exits (a plain close, a partial close at a limit,
the cover of a short, a partial cover, a close beside the operator's own stop, a forex close, a
strategy's close beside its own stop, a protective stop, a resize trim, the operator's close
behind a strategy's stop), two position-crossing orders and four openings - each handed to the
``TraderServiceApi`` method the RPC server calls, in a service of its own, and read at the wire.

WHAT WAS MEASURED (``MMR_D27_EXITS_OUT=<path>`` writes every record as JSON; the two trees'
files were compared, 2026-12-15):

    * every exit, in every state in which the tree before started, reaches the broker as the
      same order on both trees - every field of the request as it arrived on the wire - with
      the same cancels beside it, the same answer and no margin preview; and on the tree with
      the change it is the same in all six states. Nothing is cancelled, shrunk, resized,
      delayed or withheld by the change;
    * the reduction of a position-crossing order is sent as before; its opening remainder is
      refused where a finding stands ("refuse opens (never exits)");
    * an OPENING is refused in the five states with a finding, nothing reserved, previewed or
      sent, and the reply says ``not_submitted`` ("start, ERROR, refuse opens");
    * ``TEXT``: the tree before has no service; the tree with the change serves every exit
      ("start ... (never exits)" - the reason the owner gave for the answer).
"""
import json
import os

import pytest

from limits_file_harness import EXITS, FLIPS, LOOSE, OPENS, WORKING_AT_THE_BROKER, Broker, on_the_wire, said
from trader.container import Container
from trader.trading.trading_runtime import Trader
from trader_connect_harness import Stage

CLEAN = 'a file with no finding'
MISSPELT = 'a key nothing reads'
TWICE = 'a policy key stated twice'
NEGATIVE = 'a negative approver threshold'
TEXT = 'text where the approver threshold should be'
NAN_BY_VARIABLE = 'APPROVER_REQUIRED_ABOVE_USD=nan over a clean file'
WRITTEN = {
    CLEAN: '',
    MISSPELT: 'require_proposal_aproval: true\n',
    TWICE: 'require_proposal_approval: true\nrequire_proposal_approval: false\n',
    NEGATIVE: 'approver_required_above_usd: -5000\n',
    TEXT: "approver_required_above_usd: '5,000'\n",
    NAN_BY_VARIABLE: '',
}
STATES = tuple(WRITTEN)
WITH_A_FINDING = tuple(state for state in STATES if state != CLEAN)
# What an opening is told, and the finding each state's sentence names.
NOT_UNDERSTOOD = 'trader.yaml is not understood (1 finding(s): '
UNTIL = '); new exposure is disabled until trader_service is restarted on a corrected file'
NAMED = {
    MISSPELT: "key 'require_proposal_aproval' is read by no component",
    TWICE: "key 'require_proposal_approval' is stated on lines ",
    NEGATIVE: "'approver_required_above_usd' is not an amount",
    TEXT: "'approver_required_above_usd' is not an amount",
    NAN_BY_VARIABLE: "'approver_required_above_usd' is not an amount",
}
# Words by which a caller files a failed reply (trader/trading/submission_outcome.py).
FILING_WORDS = ('unknown', 'refus', 'reject', 'connection', 'timeout', 'timed out', 'margin', 'leverage',
                'risk gate', 'deferred')
ORDERS = {**{('exit', name): order.send for name, order in EXITS.items()},
          **{('flip', name): flip[0] for name, flip in FLIPS.items()},
          **{('open', name): order.send for name, order in OPENS.items()}}
_RECORDS: dict = {}


def drive(tmp_path, kind: str, name: str, state: str) -> dict:
    """One order, on a service of its own started in ``state``: what reached the broker."""
    stop_owner = EXITS[name].stop_owner if kind == 'exit' else 'manual'
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path, patch)
        try:
            stage.write_config(max_open_orders=LOOSE, extra=WRITTEN[state])
            if state == NAN_BY_VARIABLE:
                patch.setenv('APPROVER_REQUIRED_ABOVE_USD', 'nan')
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
            path = os.environ.get('MMR_D27_EXITS_OUT')
            if path:
                with open(path, 'w') as out:
                    json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
        return cache[key]
    return get


def _sent(got) -> list:
    return [tuple(order) for order in got['orders']]


def _each(names, states):
    return [pytest.param(name, state, id=f'{name}; {state}') for state in states for name in names]


class TestTheStatesAreTheOnesTheChangeRefusesOrReportsIn:
    @pytest.mark.parametrize('state', STATES)
    def test_the_service_starts_in_every_state_and_says_what_it_found(self, driven, state):
        """TEXT included: before the change that service did not start at all."""
        got = driven('exit', 'a plain close', state)
        assert got['started'] is True, got
        found = got['config_findings']
        if state == CLEAN:
            assert found is None
        else:
            assert isinstance(found, list) and len(found) == 1 and found[0].startswith(NAMED[state])


class TestEveryExitReachesTheBrokerAsItDidBeforeTheChange:
    @pytest.mark.parametrize('name, state', _each(EXITS, STATES))
    def test_the_same_order_with_the_same_cancels_and_the_same_answer(self, driven, name, state):
        """``EXITS[name].reaches`` / ``.displaces`` are what the tree before sent and cancelled
        (measured on it; tests/test_limits_file_exit_safety.py holds the same table)."""
        order, got = EXITS[name], driven('exit', name, state)
        if order.reaches is None:                 # held behind another owner's stop, as before
            assert _sent(got) == [] and got['cancelled'] == []
            assert got['success'] is False and 'DEFERRED' in got['error']
        else:
            assert got['success'] is True, got['error']
            assert _sent(got) == [order.reaches] and got['cancelled'] == list(order.displaces)
        assert got['previews'] == 0
        assert NOT_UNDERSTOOD not in got['error']

    @pytest.mark.parametrize('name, state', _each(EXITS, WITH_A_FINDING))
    def test_field_for_field_what_the_service_with_no_finding_sends(self, driven, name, state):
        clean, got = driven('exit', name, CLEAN), driven('exit', name, state)
        for part in ('wire', 'cancelled', 'previews', 'success', 'error', 'outcome'):
            assert got[part] == clean[part], part

    def test_the_table_has_every_kind_of_exit(self):
        """A plain close, a partial close, a cover, an exit beside a working stop, a strategy's
        close, a forex close, a protective stop, a resize trim, a close behind another owner's
        stop: "the same" is not one order ten times."""
        reaches = [order.reaches for order in EXITS.values() if order.reaches is not None]
        assert len(EXITS) == 10 and len(set(reaches)) == 8
        assert {order[4] for order in reaches} == {'MKT', 'LMT', 'STP'}
        assert {order[2] for order in reaches} == {'BUY', 'SELL'}
        assert any(order.stop_owner != 'manual' for order in EXITS.values())

    @pytest.mark.parametrize('name, state', _each(FLIPS, WITH_A_FINDING))
    def test_the_reduction_of_a_position_crossing_order_is_sent_and_its_opening_remainder_is_not(
            self, driven, name, state):
        reduction, remainder = FLIPS[name][1], FLIPS[name][2]
        clean, got = driven('flip', name, CLEAN), driven('flip', name, state)
        assert _sent(got) == [reduction], 'the reduction, whole, once - and no remainder after it'
        # ... field for field the reduction a service with no finding sends, displacing what it displaces
        assert got['wire'] == clean['wire'][:1] and got['cancelled'] == clean['cancelled']
        assert got['previews'] == 0             # the remainder was not even previewed
        assert got['error'].startswith('PARTIAL: reduction SUBMITTED; opening REJECTED: ' + NOT_UNDERSTOOD)
        assert remainder[3] > 0

    @pytest.mark.parametrize('name', list(FLIPS))
    def test_with_no_finding_a_position_crossing_order_goes_out_whole_as_before(self, driven, name):
        got = driven('flip', name, CLEAN)
        assert _sent(got) == [FLIPS[name][1], FLIPS[name][2]] and got['success'] is True


class TestAnOpeningIsRefusedWhileAFindingStands:
    @pytest.mark.parametrize('name, state', _each(OPENS, WITH_A_FINDING))
    def test_on_both_order_paths_nothing_is_reserved_previewed_or_sent(self, driven, name, state):
        got = driven('open', name, state)
        assert _sent(got) == [] and got['cancelled'] == [] and got['previews'] == 0
        assert got['success'] is False and got['not_submitted'] is True
        assert NOT_UNDERSTOOD + NAMED[state] in got['error'] and UNTIL in got['error']

    @pytest.mark.parametrize('name, state', _each(OPENS, WITH_A_FINDING))
    def test_the_sentence_carries_no_word_a_caller_files_a_reply_by(self, driven, name, state):
        """The executor files a failed reply by its words; this one is a plain "nothing was
        sent" (``not_submitted``), and must not read as a transport failure or a deferral."""
        error = driven('open', name, state)['error']
        sentence = error[error.index(NOT_UNDERSTOOD):error.index(UNTIL) + len(UNTIL)].lower()
        assert not [word for word in FILING_WORDS if word in sentence]
        assert 'UNKNOWN:' not in error and 'DEFERRED:' not in error

    @pytest.mark.parametrize('name', list(OPENS))
    def test_with_no_finding_an_opening_is_sent_as_before(self, driven, name):
        got = driven('open', name, CLEAN)
        assert got['success'] is True, got['error']
        assert _sent(got) == [OPENS[name].reaches] and got['previews'] == 1
