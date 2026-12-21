"""An exit that was cut down around other working orders says so in its reply (BUG-206).

When another owner's working exits - or an earlier send IB has not confirmed -
already hold part of a position, reduction coordination places a new exit only
for what is left. That cut is the rule there was (decisions 3, 16b and 12 are
about it; nothing here changes it). What was missing is the sentence: the exit
was answered as a plain success, and the only trace was one WARNING in the
trader's log that named two numbers and no order. Measured: 100 held, a
strategy's stop for 80 working, `sell --quantity 100` - SELL 20 at the broker,
"success", `replaced: []`.

(The WARNING itself is as it was: landed tests of two later units hold its
exact words. ``test_the_trader_log_names_the_orders_that_hold_the_rest`` pins
that half as a strict expected failure.)

Now the step that makes the cut puts it on record for the placement that made
it (``TradeExecutioner._record_cut``): the size asked, the size sent, and every
order that holds the difference. Every door that places an exit hands the
record on in the reply's ``cut`` - a field of its own, because ``warnings`` is
where CANCELLED exits are named and the command line prints those as
"replaced" - and the command line prints the line under its own label, with
``quantity_sent`` beside ``quantity`` under --json.

The rules, one test each:

  1. each of the three doors (direct, approve, protect): the order at the
     broker is the cut one - as before - and the reply names the cut, the
     other order by its number, and its owner;
  2. an exit that fits says nothing about a cut;
  3. the closing half of a position-crossing order that is cut says so, also
     when its opening half is refused (a PARTIAL failure);
  4. an order another API client placed is named with that client;
  5. an earlier send IB has not confirmed is named as that;
  6. the record belongs to the placement that made it: a failed placement
     reports no cut, and a later request is never told about it;
  7. the line carries none of the words a reply is filed by, and the record
     is plain values (it crosses the wire);
  8. the command line: `sell`, `approve` and `protect` print the line under
     its own label - never as "replaced" - and do not print the size asked as
     the size placed;
  9. making the record can never cost the exit.

Real stack (tests/staged_broker.py): RPC entry, Trader, chokepoint, reduction
coordination, the durable intent journal.
"""
import asyncio
import copy
import json
import logging
from types import SimpleNamespace

import pytest

import trader.mmr_cli as cli
from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process, run_mmr)
from staged_broker import audit, other, staged_stack
from trader.common.ib_compat import new_market_order, set_order_number
from trader.common.reactivex import SuccessFail
from trader.sdk import MMR
from trader.trading.executioner import TradeExecutioner, cut_line, take_cuts

MARKET = {'order_type': 'MARKET'}
OPERATOR = 'proposal'          # the owner name `approve` stamps: the operator class
STRATEGY = 'orb_audit'         # a strategy is its own owner class

# Every word a reader files a reply by (the plan's rule R9).
FILING_WORDS = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection',
                'reject', 'refus', 'risk gate', 'margin', 'leverage')

DOORS = {
    'direct': lambda stack, quantity=100: stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True),
    'approve': lambda stack, quantity=100: stack.api.place_expressive_order(
        audit(), 'SELL', quantity, MARKET, algo_name=OPERATOR),
    'protect': lambda stack, quantity=100: stack.api.place_standalone_order(
        audit(), 'SELL', quantity, 'STP', aux_price=8.25),
}
SENT_AS = {'direct': 'MKT', 'approve': 'MKT', 'protect': 'STP'}


def _sent(stack, start=0):
    return [(s.symbol, s.order_type, s.action, s.quantity) for s in stack.broker.sent[start:]]


async def _stop(stack, quantity, owner=STRATEGY, stop=7.5):
    result = await stack.api.place_standalone_order(audit(), 'SELL', quantity, 'STP', aux_price=stop, order_ref=owner)
    assert result.is_success(), result.error
    return result.obj.order.orderId


def _cut(reply):
    """The reply's one cut record."""
    cuts = getattr(reply, 'cut', None)
    assert isinstance(cuts, list) and len(cuts) == 1, f'the reply names no cut: {cuts!r}'
    return cuts[0]


# ---------------------------------------------------------------------------
# 1. The three doors
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
async def test_an_exit_cut_down_around_another_owners_stop_says_so_on_every_door(tmp_path, door):
    """100 held, a strategy's stop for 80 working. An operator's exit of 100 places SELL 20
    - as it always did - and the reply, a success, names the cut, the size sent, the stop by
    its number and the stop's owner. Nothing is cancelled, and nothing is "replaced"."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stop_id = await _stop(stack, 80)

        reply = await DOORS[door](stack)

        assert reply.is_success(), reply.error
        assert _sent(stack, 1) == [('AUDIT', SENT_AS[door], 'SELL', 20.0)]          # the order: unchanged
        assert stack.broker.cancels == [] and stack.broker.status(stop_id) not in ('Cancelled', 'ApiCancelled')
        assert list(reply.warnings) == []                                            # nothing was cancelled
        cut = _cut(reply)
        assert (cut['quantity'], cut['quantity_sent'], cut['symbol'], cut['action']) == (100.0, 20.0, 'AUDIT', 'SELL')
        assert cut['held_by'] == [{'order_id': stop_id, 'order_type': 'STP', 'owner': STRATEGY,
                                   'client_id': None, 'quantity': 80.0}]
        assert cut['unconfirmed'] == 0.0 and cut['unconfirmed_sends'] == []
        line = cut['line']
        assert 'only 20 of the 100 asked for were sent' in line
        assert f'working order {stop_id} (STP SELL 80, owner {STRATEGY})' in line
    finally:
        stack.close()


@pytest.mark.xfail(strict=True, reason=(
    'BUG-206, the log half, handed back by fix unit C27: the WARNING of the cut still carries two numbers '
    'and no order. Its exact words are held by landed tests of two later units, which this unit may not '
    'revise - tests/test_exits_beside_orders_mmr_did_not_place.py::'
    'test_an_exit_whose_position_has_shrunk_is_cut_beside_an_order_typed_into_tws_and_not_without_one (the '
    'whole line, and that it is the only WARNING) and two tests of '
    'tests/test_exits_reread_at_the_point_of_deferral.py (the END of the line). The REPLY names the orders'))
@pytest.mark.asyncio
async def test_the_trader_log_names_the_orders_that_hold_the_rest(tmp_path, caplog):
    """The WARNING of the cut carries two numbers and no order."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stop_id = await _stop(stack, 80)
        with caplog.at_level(logging.WARNING):
            reply = await DOORS['direct'](stack)
        assert reply.is_success(), reply.error
        said = [record.getMessage() for record in caplog.records if 'clamped to' in record.getMessage()]
        assert len(said) == 1
        assert said[0].startswith('reduction SELL 100 clamped to 20: 80 reserved by other working reductions or '
                                  'unconfirmed sends: ')
        assert f'working order {stop_id} (STP SELL 80, owner {STRATEGY})' in said[0]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 2. An exit that fits says nothing
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
@pytest.mark.parametrize('beside', ['nothing', 'another-owners-stop-that-leaves-room', 'its-own-stop'])
async def test_an_exit_that_fits_says_nothing_about_a_cut(tmp_path, door, beside):
    """An exit of 20 beside nothing, beside another owner's stop for 80 (it fits exactly),
    and beside the caller's own stop for 100 (which it replaces: that is a cancelled exit,
    named in ``warnings``, and no cut)."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        before = 0
        if beside != 'nothing':
            await _stop(stack, 80 if beside.startswith('another') else 100,
                        owner=STRATEGY if beside.startswith('another') else '')
            before = 1

        reply = await DOORS[door](stack, 20)

        assert reply.is_success(), reply.error
        assert _sent(stack, before) == [('AUDIT', SENT_AS[door], 'SELL', 20.0)]
        assert not hasattr(reply, 'cut')
        assert len(reply.warnings) == (1 if beside == 'its-own-stop' else 0)
        assert take_cuts(stack.trader.executioner) == []                  # and nothing is left on record
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 3. The closing half of a position-crossing order
# ---------------------------------------------------------------------------

CROSSING = {
    'direct': lambda stack: stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=130, limit_price=None, market_order=True),
    'approve': lambda stack: stack.api.place_expressive_order(audit(), 'SELL', 130, MARKET, algo_name=OPERATOR),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(CROSSING))
@pytest.mark.parametrize('opening', ['refused', 'placed'])
async def test_the_closing_half_of_a_crossing_order_that_is_cut_says_so(tmp_path, door, opening):
    """SELL 130 against 100 held, a strategy's stop for 80 working. The closing half (100)
    goes out for 20; the opening 30 is refused (no gate: an open is refused) or placed (the
    real risk gate lets it through). Either way the reply names the cut of the closing half
    - on the direct door the SDK turns the first into a PARTIAL failure, which keeps it."""
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=opening == 'placed')
    try:
        stop_id = await _stop(stack, 80)

        reply = await CROSSING[door](stack)
        if door == 'direct':
            reply = MMR._direct_order_outcome(reply, 'crossing')         # what `mmr sell` reads

        assert _sent(stack, 1) == [('AUDIT', 'MKT', 'SELL', 20.0)] + (
            [('AUDIT', 'MKT', 'SELL', 30.0)] if opening == 'placed' else [])
        assert reply.is_success() is (opening == 'placed'), reply.error
        outcome = reply.execution_outcome if reply.is_success() else reply.obj
        assert outcome['reduction']['status'] == 'SUBMITTED'
        cut = _cut(reply)
        assert (cut['quantity'], cut['quantity_sent']) == (100.0, 20.0)
        assert [holder['order_id'] for holder in cut['held_by']] == [stop_id]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 4. / 5. Who holds the rest: another API client's order; an unconfirmed send
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_an_order_another_api_client_placed_is_named_with_that_client(tmp_path):
    """The step that makes the record, given the working orders coordination counted: the
    stop this client placed carries no client, the one API client 9 placed (as an
    all-clients open-order read reports it) is named with it."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stop_id = await _stop(stack, 50)
        ours = stack.broker.trades[stop_id]
        theirs = copy.copy(ours)
        theirs.order = copy.copy(ours.order)
        theirs.order.orderId, theirs.order.clientId, theirs.order.orderRef = 41, 9, ''
        set_order_number(theirs.order, 'totalQuantity', 30)
        theirs.orderStatus = copy.copy(ours.orderStatus)
        theirs.orderStatus.remaining = 30.0
        asked = new_market_order(action='SELL', totalQuantity=100)
        executioner = stack.trader.executioner

        cut = executioner._record_cut(audit(), asked, 100.0, 20.0, 100.0, 80.0, [ours, theirs], 0.0)

        assert cut['held_by'] == [
            {'order_id': stop_id, 'order_type': 'STP', 'owner': STRATEGY, 'client_id': None, 'quantity': 50.0},
            {'order_id': 41, 'order_type': 'STP', 'owner': 'operator', 'client_id': 9, 'quantity': 30.0}]
        assert 'working order 41 (STP SELL 30, owner operator, placed by API client 9)' in cut['line']
        assert take_cuts(executioner) == [cut] and take_cuts(executioner) == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
async def test_an_earlier_send_that_was_never_confirmed_is_named_as_that(tmp_path, door):
    """30 of the 100 are held by a send IB has not confirmed (no working order shows it).
    The exit goes out for 70, and the reply says what holds the other 30."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        trader = stack.trader

        async def unobserved(contract, action):
            trader._unobserved_reservation_detail = [
                {'intent_id': 'direct:earlier', 'client_id': 7, 'order_id': 41, 'quantity': 30.0}]
            return 30.0

        trader.unobserved_reduction_quantity = unobserved

        reply = await DOORS[door](stack)

        assert reply.is_success(), reply.error
        assert _sent(stack) == [('AUDIT', SENT_AS[door], 'SELL', 70.0)]
        cut = _cut(reply)
        assert (cut['quantity'], cut['quantity_sent'], cut['held_by']) == (100.0, 70.0, [])
        assert cut['unconfirmed'] == 30.0
        assert cut['unconfirmed_sends'] == [
            {'intent_id': 'direct:earlier', 'client_id': 7, 'order_id': 41, 'quantity': 30.0}]
        assert '30 by earlier send(s) that IB has not confirmed [direct:earlier/7/41 (30)]' in cut['line']
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 6. The record is the placement's own
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
async def test_a_cut_exit_that_was_not_placed_reports_no_cut_and_leaves_none_behind(tmp_path, door):
    """The record is made when the order is cut, BEFORE it is sent. The send then gets no
    order id: the reply is the failure it always was, it names no cut, and the next request
    - an exit of another instrument that fits - is not told about this one's."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        await _stop(stack, 80)
        stack.broker.no_order_id()

        failed = await DOORS[door](stack)

        assert not failed.is_success()
        assert _sent(stack, 1) == []
        assert not hasattr(failed, 'cut')
        assert not any(word in str(failed.error) for word in ('only 20 of the 100', 'asked for were sent'))

        later = await stack.api.place_order_simple(
            other(), 'SELL', equity_amount=None, quantity=20, limit_price=None, market_order=True)
        assert later.is_success(), later.error
        assert not hasattr(later, 'cut')
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_record_nobody_read_is_dropped_when_the_next_workflow_takes_the_lock(tmp_path):
    """A path that does not report cuts leaves its record behind; the next placement, of
    another instrument, must not carry it."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        stack.trader.executioner._cuts = [{'symbol': 'AUDIT', 'quantity': 100.0, 'quantity_sent': 20.0,
                                           'line': 'left by an earlier placement'}]
        later = await stack.api.place_expressive_order(other(), 'SELL', 20, MARKET, algo_name=OPERATOR)
        assert later.is_success(), later.error
        assert not hasattr(later, 'cut')
        assert take_cuts(stack.trader.executioner) == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 7. The line and the record
# ---------------------------------------------------------------------------

def _record(**changes):
    cut = {'symbol': 'AUDIT', 'con_id': 100, 'action': 'SELL', 'order_type': 'MKT', 'quantity': 100.0,
           'quantity_sent': 20.0, 'held': 100.0, 'reserved': 80.0,
           'held_by': [{'order_id': 5, 'order_type': 'STP', 'owner': 'orb_audit', 'client_id': None, 'quantity': 50.0},
                       {'order_id': 6, 'order_type': 'LMT', 'owner': 'operator', 'client_id': 0, 'quantity': 20.0}],
           'unconfirmed': 10.0,
           'unconfirmed_sends': [{'intent_id': 'direct:x', 'client_id': 7, 'order_id': 41, 'quantity': 10.0}]}
    cut.update(changes)
    return cut


def test_the_line_carries_none_of_the_words_a_reply_is_filed_by():
    line = cut_line(_record())
    assert line == (
        'SELL AUDIT: only 20 of the 100 asked for were sent - of the 100 held, 80 are already held by: '
        'working order 5 (STP SELL 50, owner orb_audit); '
        'working order 6 (LMT SELL 20, owner operator, placed by API client 0); '
        '10 by earlier send(s) that IB has not confirmed [direct:x/7/41 (10)]. '
        'Reducing orders may not exceed the position; this order does not cover what those hold')
    assert [word for word in FILING_WORDS if word.lower() in line.lower()] == []
    bare = cut_line(_record(held_by=[], unconfirmed=0.0, unconfirmed_sends=[]))
    assert 'already held by: other working orders on that side.' in bare
    assert [word for word in FILING_WORDS if word.lower() in bare.lower()] == []


@pytest.mark.asyncio
async def test_the_record_is_plain_values_and_survives_the_wire(tmp_path):
    """The reply crosses RPC through the restricted unpickler: the record must be made of
    plain values only, and come out as it went in."""
    from trader.messaging.clientserver import ext_pack, ext_unpack
    import msgpack
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        await _stop(stack, 80)
        reply = await DOORS['approve'](stack)
        cut = _cut(reply)

        def plain(value):
            if isinstance(value, dict):
                return all(isinstance(key, str) and plain(item) for key, item in value.items())
            if isinstance(value, list):
                return all(plain(item) for item in value)
            return value is None or type(value) in (str, int, float)

        assert plain(cut)
        carried = SuccessFail.success(obj=[1])
        carried.cut = reply.cut
        back = msgpack.unpackb(msgpack.packb(carried, default=ext_pack), ext_hook=ext_unpack, raw=False)
        assert back.cut == reply.cut
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 8. The command line
# ---------------------------------------------------------------------------

LINE = cut_line(_record(held_by=[_record()['held_by'][0] | {'quantity': 80.0}], unconfirmed=0.0,
                        unconfirmed_sends=[]))


def _cut_reply(obj, **changes):
    reply = SuccessFail.success(obj=obj)
    reply.cut = [dict(_record(**changes), line=LINE)]
    return reply


def test_sell_prints_the_cut_under_its_own_label_and_not_as_replaced(capsys):
    reply = _cut_reply(None)
    sdk = RecordingSdk(sell=lambda *args, **kwargs: reply)

    text = run_mmr(['sell', 'AUDIT', '--market', '--quantity', '100'], sdk)
    assert f'cut: {LINE}' in text.flat
    assert 'replaced' not in text.flat

    document = json.loads(run_mmr(['--json', 'sell', 'AUDIT', '--market', '--quantity', '100'], sdk).stdout)
    assert document['success'] is True
    assert document['replaced'] == []
    assert document['cut'] == [LINE]
    assert (document['quantity'], document['quantity_sent']) == (100.0, 20.0)


def test_sell_says_nothing_about_a_cut_for_an_order_that_fitted():
    sdk = RecordingSdk(sell=lambda *args, **kwargs: SuccessFail.success(obj=None))
    text = run_mmr(['sell', 'AUDIT', '--market', '--quantity', '100'], sdk)
    assert 'cut' not in text.flat
    document = json.loads(run_mmr(['--json', 'sell', 'AUDIT', '--market', '--quantity', '100'], sdk).stdout)
    assert not {'cut', 'quantity', 'quantity_sent'} & set(document)


def test_a_partial_sell_prints_the_cut_of_the_half_that_was_placed():
    partial = SuccessFail.fail(error='PARTIAL: reduction SUBMITTED; opening REJECTED: no approval')
    partial.obj = {'reduction': {'status': 'SUBMITTED', 'order_ids': [1090], 'quantity': 20.0},
                   'opening': {'status': 'REJECTED', 'quantity': 30.0}}
    partial.cut = [dict(_record(), line=LINE)]
    sdk = RecordingSdk(sell=lambda *args, **kwargs: partial)

    text = run_mmr(['sell', 'AUDIT', '--market', '--quantity', '130'], sdk)
    assert f'cut: {LINE}' in text.flat
    document = json.loads(run_mmr(['--json', 'sell', 'AUDIT', '--market', '--quantity', '130'], sdk).stdout)
    assert document['success'] is False and document['cut'] == [LINE] and document['quantity_sent'] == 20.0


def test_a_failed_sell_that_placed_nothing_prints_no_cut():
    failed = SuccessFail.fail(error='the order was not placed')
    failed.cut = [dict(_record(), line=LINE)]              # a reply that should never carry one
    sdk = RecordingSdk(sell=lambda *args, **kwargs: failed)
    assert 'cut:' not in run_mmr(['sell', 'AUDIT', '--market', '--quantity', '100'], sdk).flat
    assert 'cut' not in json.loads(run_mmr(['--json', 'sell', 'AUDIT', '--market', '--quantity', '100'], sdk).stdout)


def _approving(outcome):
    from types import SimpleNamespace
    store = SimpleNamespace(query=lambda status=None, limit=50: [], get=lambda proposal_id: None)
    return RecordingSdk(approve=lambda proposal_id, approver_key=None: outcome, _proposal_store=lambda: store)


def test_approve_says_the_cut_in_its_one_message_under_its_own_word():
    reply = _cut_reply([1082])
    text = run_mmr(['approve', '3'], _approving(reply))
    assert f'Proposal #3 approved and submitted. Order IDs: [1082]. Cut: {LINE}' in text.flat
    assert 'Replaced' not in text.flat and text.returncode == 0

    document = json.loads(run_mmr(['--json', 'approve', '3'], _approving(reply)).stdout)
    assert document['success'] is True
    assert document['message'] == f'Proposal #3 approved and submitted. Order IDs: [1082]. Cut: {LINE}'

    both = _cut_reply([1082])
    both.warnings = ['cancelled working STP SELL 10 AUDIT stop 8 (order 4)']
    said = run_mmr(['approve', '3'], _approving(both)).flat
    assert 'Replaced: cancelled working STP SELL 10 AUDIT stop 8 (order 4). Cut: ' in said


def test_the_sdk_hands_the_cut_on_through_approve_and_reads_nothing_that_is_not_a_record():
    reply = _cut_reply([1082])
    assert MMR._cut_of(reply) == reply.cut
    for junk in (5, 'a line', None, [5, 'a line'], {'line': 'x'}):
        odd = SuccessFail.success(obj=[1])
        odd.cut = junk
        assert MMR._cut_of(odd) == []
        assert cli._cut_report(odd) == ([], None, None)
    assert MMR._cut_of(SuccessFail.success(obj=[1])) == []
    unreadable = SuccessFail.success(obj=[1])
    unreadable.cut = [{'line': 'the sentence', 'quantity': 'many'}]
    assert cli._cut_report(unreadable) == (['the sentence'], None, None)      # the sentence is kept


def test_a_partial_reply_keeps_its_cut_where_the_name_mmr_is_something_else(monkeypatch):
    """Two landed test worlds put a function under ``trader.sdk.MMR``
    (tests/catalogue_order_world.py, tests/test_catalogue_row_identity.py).
    ``_direct_order_outcome`` is a staticmethod: read through the class's
    name, a PARTIAL reply then raised "AttributeError: 'function' object has
    no attribute '_cut_of'" where it says what became of the two halves."""
    import trader.sdk as sdk
    outcome_of = MMR._direct_order_outcome
    monkeypatch.setattr(sdk, 'MMR', lambda *args, **kwargs: None)

    reply = SuccessFail.success(obj=[1082])
    reply.error = 'PARTIAL: reduction SUBMITTED; opening REJECTED'
    reply.execution_outcome = {'reduction': {'status': 'SUBMITTED', 'order_ids': [1082]},
                               'opening': {'status': 'REJECTED', 'order_ids': []}}
    reply.cut = [{'line': 'the sentence', 'quantity': 7.0, 'quantity_sent': 3.0}, 'not a record']

    told = outcome_of(reply, 'crossing')

    assert not told.is_success() and told.error == 'PARTIAL: reduction SUBMITTED; opening REJECTED'
    assert told.cut == [{'line': 'the sentence', 'quantity': 7.0, 'quantity_sent': 3.0}]


# ---------------------------------------------------------------------------
# 8b. The real ``MMR.approve`` and the real `mmr protect`
# ---------------------------------------------------------------------------

def _trader_answers(kind):
    """What the trader answers ``place_expressive_order`` with: an exit that was cut."""
    def place(**kwargs):
        if kind == 'opening half refused, reduction placed':
            reply = SuccessFail.fail(error='PARTIAL: flip split: reduction 2 submitted, but the opening '
                                           'remainder of 5 was refused')
            reply.obj = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [91]},
                         'opening': {'status': 'REJECTED', 'quantity': 5.0, 'error': 'Opening authorization refused'}}
        else:
            reply = SuccessFail.success(obj=[SimpleNamespace(orderId=41)])
        reply.cut = [dict(_record(), line=LINE)]
        return reply
    return place


@pytest.mark.parametrize('kind', ['placed', 'opening half refused, reduction placed',
                                  'placed, and the result could not be recorded'])
def test_approve_keeps_what_the_trader_says_about_a_cut(tmp_duckdb_path, kind):
    """Through the real ``MMR.approve``: its success reply and its "could not record the
    submission result" reply are NEW objects, built from the trader's - and each keeps the
    cut, as each keeps the exits the placement replaced. The verdict is the one it was."""
    from approve_pipeline_fakes import NVDA, RecordingRpc, make_sdk
    rpc = RecordingRpc()
    rpc.place = _trader_answers(kind)
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    if kind == 'placed, and the result could not be recorded':
        store = sdk._proposal_store()
        real = store.try_transition

        def status_write_fails(id, from_status, to_status, **kwargs):
            if to_status == 'EXECUTED':
                raise OSError('status write failed')
            return real(id, from_status, to_status, **kwargs)

        store.try_transition = status_write_fails

    reply = sdk.approve(proposal_id)

    assert reply.is_success() is (kind == 'placed'), reply.error
    if kind == 'placed, and the result could not be recorded':
        assert str(reply.error).startswith('UNKNOWN: proposal #')
    assert reply.cut == [dict(_record(), line=LINE)]
    assert list(reply.warnings) == []
    assert cli._cut_report(reply) == ([LINE], 100.0, 20.0)


@pytest.fixture
def protecting(tmp_path, capsys, monkeypatch):
    from test_protect_handler import Command
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    stack = staged_stack(tmp_path, held=100, other_held=-40)
    yield Command(stack, capsys, {'AUDIT': 10.0, 'OTHER': 20.0})
    stack.close()


def test_protect_prints_the_size_placed_and_the_cut_under_its_own_label(protecting, monkeypatch):
    """`mmr protect AUDIT --stop 8.25` with 100 held and a strategy's stop for 80 working -
    the real parser, handler, SDK, RPC handler and Trader. A stop for 20 is placed, as before;
    the command no longer says it placed one "for 100", and it names the strategy's stop."""
    stack = protecting.stack
    stop_id = asyncio.run(_stop(stack, 80))

    document = protecting.protect('AUDIT', '--stop', '8.25')

    assert _sent(stack, 1) == [('AUDIT', 'STP', 'SELL', 20.0)]
    assert document['success'] is True and document['replaced'] == []
    assert (document['quantity'], document['quantity_sent']) == (100.0, 20.0)
    assert document['message'] == 'SELL STP (stop @ 8.25) for 20 (of 100 asked) AUDIT'
    assert len(document['cut']) == 1
    assert f'working order {stop_id} (STP SELL 80, owner {STRATEGY})' in document['cut'][0]
    assert cli._exit_code == 0

    # as text, at a terminal: a second stop, for what is left (its own first one is replaced)
    monkeypatch.setattr(cli, '_json_mode', False)
    text = protecting.protect_as_text('AUDIT', '--stop', '8.5')
    assert 'placed: stop @ 8.5 for 20 (of 100 asked) AUDIT' in text
    assert 'cut: SELL AUDIT: only 20 of the 100 asked for were sent' in text
    assert f'working order {stop_id} (STP SELL 80, owner {STRATEGY})' in text


def test_protect_that_fits_prints_what_it_always_printed(protecting):
    document = protecting.protect('AUDIT', '--stop', '8.25')
    assert document['success'] is True
    assert document['message'] == 'SELL STP (stop @ 8.25) for 100 AUDIT'
    assert not {'cut', 'quantity', 'quantity_sent'} & set(document)


# ---------------------------------------------------------------------------
# 9. Making the record can never cost the exit
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
async def test_a_record_that_cannot_be_made_costs_the_exit_nothing(tmp_path, door, monkeypatch, caplog):
    """The sentence cannot be worded (the wording raises). The exit goes out exactly as it
    does with the record - cut to 20 - and is answered as the success it is, without one."""
    import trader.trading.executioner as executioner

    def broken(cut):
        raise ValueError('the wording failed')

    monkeypatch.setattr(executioner, 'cut_line', broken)
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        await _stop(stack, 80)
        with caplog.at_level(logging.WARNING):
            reply = await DOORS[door](stack)
        assert reply.is_success(), reply.error
        assert _sent(stack, 1) == [('AUDIT', SENT_AS[door], 'SELL', 20.0)]
        assert not hasattr(reply, 'cut')
        assert any('reduction SELL 100 clamped to 20: 80 reserved' in record.getMessage() for record in caplog.records)
        assert isinstance(stack.trader.executioner, TradeExecutioner)
    finally:
        stack.close()
