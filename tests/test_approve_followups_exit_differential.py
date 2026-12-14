"""What reaches the broker for an EXIT in the states unit C60 changed.

Unit C60 is four follow-ups to ``MMR.approve`` (BUG-343, BUG-344, BUG-347,
BUG-345). Three of them report more and one changes what a REPEATED approval
is built from. ``approve`` is an exit path - every operator close of a
proposal and every executor close goes through it - so this file sends exits
through it in exactly the states those repairs touch and pins, order by order
and cancel by cancel, what the broker receives.

It was written as a DIFFERENTIAL: every scenario was run on the tree before
the unit (9976c304) and on the tree after it.

  * UNCHANGED - thirteen exits: a plain close, a partial close, an exit beside
    a working stop of its own owner, the reduction half and both halves of a
    position-crossing order, a strategy's close, an amount-sized exit; each in
    a state the unit touches - a result that could not be recorded, a list
    field that is not a list, a proposal with no creation time, a repeat after
    a lost request and after a lost reply, a repeat with no record, a record
    that can be neither read nor written. The orders and cancels the broker
    received, in order, and the orders left working, were identical on the
    two trees. The expected values below are the ones recorded BEFORE.

  * CHANGED - the one difference, which is the repair of BUG-345 as its brief
    states it ("a change made to the metadata keys after the first attempt no
    longer changes what a repeat sends"): the proposal's free-form metadata is
    changed between the first attempt and its repeat. Each test says what the
    older tree sent. No exit that was sent is withheld: in every one of them
    the holding is sold once.

Everything runs for real except the broker (``tests/test_approve_exit_
orders.py``: the SDK, the proposal store, ``TraderServiceApi`` and the
coordinated ``Trader`` with the approval requirement ON, the deployed
setting). Only the wire is asserted here, so that the same file can be run on
both trees; what approve ANSWERS in these states is in
``tests/test_approve_reports_replaced_exits.py``,
``tests/test_approve_unrecorded_submission.py``,
``tests/test_approve_return_paths.py`` and
``tests/test_approve_repeat_request.py``.
"""
from __future__ import annotations

import functools
import json

import pytest

from test_approve_exit_orders import Stack, cancelled, placed, stack  # noqa: F401  (stack: the fixture)

STRATEGY = {'strategy': 'orb_audit', 'client_intent_id': 'orb_audit:close:1'}
STRATEGY_OWNER = 'orb_audit|mmr:orb_audit:close:1'
_NO_ANSWER = TimeoutError('no reply within the RPC timeout')


def _approve(s: Stack, proposal_id: int, **kwargs):
    """approve, as a caller that survives whatever it does: the wire is what
    is compared, and on the older tree one of these states raised."""
    try:
        return s.sdk.approve(proposal_id, **kwargs)
    except Exception as ex:                                   # noqa: BLE001  (the older tree: BUG-347)
        return ex


def _seen(s: Stack) -> dict:
    return dict(wire=s.wire, working=s.working())


def _the_result_cannot_be_recorded(s: Stack) -> None:
    real = s.proposals.try_transition

    def status_write_fails(id, from_status, to_status, **kwargs):
        if to_status == 'EXECUTED':
            raise OSError('status write failed')
        return real(id, from_status, to_status, **kwargs)

    s.proposals.try_transition = status_write_fails


def _the_reply_names_what_it_replaced_as(s: Stack, field) -> None:
    real = s.rpc.place_expressive_order

    @functools.wraps(real)
    def place(**kwargs):
        result = real(**kwargs)
        result.warnings = field
        return result

    s.rpc.place_expressive_order = place


def _reads_as_undated(s: Stack, proposal_id: int) -> None:
    real = s.proposals._rows_to_proposals

    def undated(rows):
        proposals = real(rows)
        for proposal in proposals:
            if proposal.id == proposal_id:
                proposal.created_at = None
        return proposals

    s.proposals._rows_to_proposals = undated


def _first_attempt(s: Stack, proposal_id: int, lost: str) -> None:
    """The first approval gets no answer: its request never arrives, or the
    trader acts on it and the reply is lost."""
    s.lose.append((lost, _NO_ANSWER))
    first = _approve(s, proposal_id)
    assert not first.is_success() and first.not_submitted is False
    assert s.proposals.get(proposal_id).status == 'APPROVED'


def _the_record_can_be_neither_read_nor_written(s: Stack) -> None:
    """The store operations the repeat's record goes through fail. (The older
    tree has no such operations: there this changes nothing, by construction.)"""
    def fails(*args, **kwargs):
        raise OSError('IO Error: could not lock the proposal store')

    s.proposals.submission_request = fails
    s.proposals.record_submission_request = fails


# --------------------------------------------------------------------------
# UNCHANGED: thirteen exits, in the states the unit touches
# --------------------------------------------------------------------------

def _plain_close_unrecorded(make):
    s = make(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    _the_result_cannot_be_recorded(s)
    _approve(s, proposal_id)
    return s


def _partial_close_beside_a_stop_unrecorded(make):
    s = make(held=100)
    s.working_stop(100)
    proposal_id = s.propose('SELL', quantity=40)
    _the_result_cannot_be_recorded(s)
    _approve(s, proposal_id)
    return s


def _reduction_half_of_a_retired_crossing_order(make):
    s = make(held=2)
    proposal_id = s.propose('SELL', quantity=3)
    s.before_the_trader_acts = lambda: s.sdk.reject(proposal_id, 'operator: looks stale')
    _approve(s, proposal_id)
    return s


def _strategy_close_beside_its_stop_malformed_list(make):
    s = make(held=100)
    s.working_stop(100, owner='orb_audit')
    proposal_id = s.propose('SELL', quantity=100, metadata={'strategy': 'orb_audit'})
    _the_reply_names_what_it_replaced_as(s, 5)
    _approve(s, proposal_id)
    return s


def _undated_close(make):
    s = make(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    _reads_as_undated(s, proposal_id)
    _approve(s, proposal_id)
    return s


def _plain_close_repeated_after_a_lost_request(make):
    s = make(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    _first_attempt(s, proposal_id, 'request')
    _approve(s, proposal_id, resume=True)
    return s


def _partial_close_repeated_after_a_lost_reply(make):
    s = make(held=100)
    proposal_id = s.propose('SELL', quantity=40)
    _first_attempt(s, proposal_id, 'reply')
    _approve(s, proposal_id, resume=True)
    return s


def _exit_beside_its_own_stop_repeated(make):
    s = make(held=100)
    s.working_stop(100)
    proposal_id = s.propose('SELL', quantity=100)
    _first_attempt(s, proposal_id, 'request')
    _approve(s, proposal_id, resume=True)
    return s


def _crossing_order_repeated(make):
    s = make(held=2)
    proposal_id = s.propose('SELL', quantity=3)
    _first_attempt(s, proposal_id, 'request')
    _approve(s, proposal_id, resume=True)
    return s


def _strategy_close_repeated(make):
    s = make(held=100)
    proposal_id = s.propose('SELL', quantity=100, metadata=dict(STRATEGY))
    _first_attempt(s, proposal_id, 'request')
    _approve(s, proposal_id, resume=True)
    return s


def _amount_sized_exit_repeated_at_another_price(make):
    s = make(held=100)
    proposal_id = s.propose('SELL', amount=500.0)                 # 500 at 10.00: 50 shares
    _first_attempt(s, proposal_id, 'reply')
    ticker = s.server.client.ib.tickers()[0]
    ticker.last = ticker.close = ticker.ask = ticker.bid = 5      # the amount buys 100 now
    _approve(s, proposal_id, resume=True)
    return s


def _close_whose_claimer_never_reached_transport(make):
    s = make(held=100)
    proposal_id = s.propose('SELL', quantity=100)
    assert s.proposals.try_transition(proposal_id, 'PENDING', 'APPROVED')
    _approve(s, proposal_id, resume=True)
    return s


def _close_repeated_with_no_usable_record(make):
    s = make(held=100)
    proposal_id = s.propose('SELL', quantity=40, metadata=dict(STRATEGY))
    _the_record_can_be_neither_read_nor_written(s)
    _first_attempt(s, proposal_id, 'request')
    _approve(s, proposal_id, resume=True)
    return s


_STOP = placed(1, 'SELL', 'STP', 100, stop=8.0, tif='GTC', owner='|mmr:protective-*')

# name -> (the scenario, the orders and cancels the broker receives, the orders left working)
UNCHANGED = {
    'a plain close whose result could not be recorded': (
        _plain_close_unrecorded, [placed(1, 'SELL', 'MKT', 100)], [1]),
    "a partial close beside the operator's stop, whose result could not be recorded": (
        _partial_close_beside_a_stop_unrecorded, [_STOP, cancelled(1), placed(2, 'SELL', 'MKT', 40)], [2]),
    'the reduction half of a position-crossing order whose proposal was retired in flight': (
        _reduction_half_of_a_retired_crossing_order, [placed(1, 'SELL', 'MKT', 2)], [1]),
    "a strategy's close beside its stop, answered with a list field that is not a list": (
        _strategy_close_beside_its_stop_malformed_list,
        [placed(1, 'SELL', 'STP', 100, stop=8.0, tif='GTC', owner='orb_audit|mmr:protective-*'), cancelled(1),
         placed(2, 'SELL', 'MKT', 100, owner='orb_audit|mmr:proposal:1')], [2]),
    'a close whose proposal has no creation time': (_undated_close, [], []),
    'a plain close repeated after its request never arrived': (
        _plain_close_repeated_after_a_lost_request, [placed(1, 'SELL', 'MKT', 100)], [1]),
    'a partial close repeated after its reply was lost': (
        _partial_close_repeated_after_a_lost_reply, [placed(1, 'SELL', 'MKT', 40)], [1]),
    'an exit beside its own stop, repeated after its request never arrived': (
        _exit_beside_its_own_stop_repeated, [_STOP, cancelled(1), placed(2, 'SELL', 'MKT', 100)], [2]),
    'both halves of a position-crossing order, repeated after the request never arrived': (
        _crossing_order_repeated, [placed(1, 'SELL', 'MKT', 2), placed(2, 'SELL', 'MKT', 1)], [1, 2]),
    "a strategy's close repeated after its request never arrived": (
        _strategy_close_repeated, [placed(1, 'SELL', 'MKT', 100, owner=STRATEGY_OWNER)], [1]),
    'an amount-sized exit repeated after its reply was lost and the price halved': (
        _amount_sized_exit_repeated_at_another_price, [placed(1, 'SELL', 'MKT', 50)], [1]),
    'a close whose claimer never reached transport': (
        _close_whose_claimer_never_reached_transport, [placed(1, 'SELL', 'MKT', 100)], [1]),
    "a strategy's partial close repeated while its record can be neither written nor read": (
        _close_repeated_with_no_usable_record, [placed(1, 'SELL', 'MKT', 40, owner=STRATEGY_OWNER)], [1]),
}


@pytest.mark.parametrize('name', list(UNCHANGED))
def test_the_exit_reaches_the_broker_as_it_did_before_the_unit(stack, record_property, name):  # noqa: F811
    scenario, wire, working = UNCHANGED[name]

    s = scenario(stack)

    record_property('trace', json.dumps(_seen(s), default=str, sort_keys=True))
    assert s.wire == wire
    assert s.working() == working


# --------------------------------------------------------------------------
# CHANGED: the metadata is changed between the first attempt and its repeat
# --------------------------------------------------------------------------

def _repeat_after_a_change(make, lost, changed, **proposal):
    s = make(held=100)
    proposal_id = s.propose('SELL', **proposal)
    _first_attempt(s, proposal_id, lost)
    s.proposals.update_metadata(proposal_id, dict(changed))
    _approve(s, proposal_id, resume=True)
    return s


def test_changed_a_close_repeated_after_a_lost_request_goes_out_under_the_owner_it_was_first_sent_for(
        stack, record_property):  # noqa: F811
    """A strategy's close of the 100 held; the request never arrives; the
    owner label in the proposal is changed; the approval is repeated. One SELL
    100 goes out, under the strategy's name and intent - the request that was
    first sent.

    The older tree sent the same one SELL 100 as ``someone_else``'s order
    (``someone_else|mmr:orb_audit:close:1``): the name the trader's reduction
    coordination and the fill ledger go by."""
    s = _repeat_after_a_change(stack, 'request', {'strategy': 'someone_else'}, quantity=100,
                               metadata=dict(STRATEGY))

    record_property('trace', json.dumps(_seen(s), default=str, sort_keys=True))
    assert s.wire == [placed(1, 'SELL', 'MKT', 100, owner=STRATEGY_OWNER)]
    assert s.working() == [1]


def test_changed_a_close_repeated_after_a_lost_request_goes_out_under_the_identity_it_was_first_sent_under(
        stack, record_property):  # noqa: F811
    """The same, with the order's identity changed instead. One SELL 100,
    under the intent id the first attempt used (and journalled nothing under,
    since the request never arrived).

    The older tree sent the same one SELL 100 under the changed id
    (``orb_audit|mmr:another:id``) - an order the strategy's executor, which
    looks for its own intent id, does not recognise as its close."""
    s = _repeat_after_a_change(stack, 'request', {'client_intent_id': 'another:id'}, quantity=100,
                               metadata=dict(STRATEGY))

    record_property('trace', json.dumps(_seen(s), default=str, sort_keys=True))
    assert s.wire == [placed(1, 'SELL', 'MKT', 100, owner=STRATEGY_OWNER)]
    assert s.working() == [1]


def test_changed_a_partial_close_repeated_after_a_lost_reply_is_not_sold_a_second_time(
        stack, record_property):  # noqa: F811
    """SELL 40 of the 100 held is placed and its reply is lost; the order's
    identity in the proposal is changed; the approval is repeated. Nothing
    more reaches the broker: the 40 are sold once.

    The older tree sent the repeat as a NEW intent: a second SELL 40 beside
    the first - 80 sold for a proposal reviewed as 40."""
    s = _repeat_after_a_change(stack, 'reply', {'client_intent_id': 'another:id'}, quantity=40)

    record_property('trace', json.dumps(_seen(s), default=str, sort_keys=True))
    assert s.wire == [placed(1, 'SELL', 'MKT', 40)]
    assert s.working() == [1]


def test_changed_an_amount_sized_exit_repeated_after_a_lost_request_is_the_size_first_sent(
        stack, record_property):  # noqa: F811
    """An exit sized by an amount (500 at 10.00: 50 shares); the request never
    arrives; the size key in the proposal is changed to 100; the approval is
    repeated. SELL 50 - what the first attempt sent.

    The older tree sent SELL 100: the whole holding, for a proposal reviewed
    as half of it."""
    s = _repeat_after_a_change(stack, 'request', {'submission_quantity': 100.0}, amount=500.0)

    record_property('trace', json.dumps(_seen(s), default=str, sort_keys=True))
    assert s.wire == [placed(1, 'SELL', 'MKT', 50)]
    assert s.working() == [1]
