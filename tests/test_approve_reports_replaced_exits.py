"""approve says which working exits its placement replaced (BUG-05, the SDK / CLI half).

An order that reduces a position may not, together with the exits already
working, exceed it. So when one is placed, reduction coordination CANCELS the
caller's own working exits that would over-reduce: a close beside a protective
stop replaces the stop. The server names what it cancelled on its reply
(``SuccessFail.warnings``), and `close`, `protect`, `buy` and `sell` print it
as ``replaced``.

``MMR.approve`` built a NEW success object and dropped the list, and
`mmr approve` printed nothing of it: an approved close took the operator's stop
away without a word. This file holds the client half of the repair -

  * whatever the server's reply names is on approve's reply: on a success, and
    on the failure that still placed something (a PARTIAL flip, whose
    reduction went out);
  * `mmr approve` says it once, inside its one status message, so that
    ``--json`` stays one document; with nothing replaced it prints exactly what
    it always printed; and the note never changes how a failure is classified.

One outcome in the table below is ``xfail(strict)``: a placement whose proposal
row could not be marked. What approve ANSWERS then - the UNKNOWN the rows here
expect, or the success it gives today - is a decision for the owner (BUG-36 A,
``tests/test_approve_unrecorded_submission.py``). That the replaced exits ride
on the reply either way is asserted there, without the success flag.

The server half - that the approve path fills ``warnings`` at all - is the other
part of BUG-05 and is pinned in ``tests/test_displaced_record_lifetime.py``.
Until it lands, a reply from the real server names nothing on this path; the
last test here stands in for it at the RPC seam, with the real record of what
the real coordination cancelled.
"""
from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace

import pytest

from approve_pipeline_fakes import AMD, BHP, NVDA, RecordingRpc, make_sdk, sent
from review.test_review_order_contract import _stock
from test_sdk_submission_receipt_persistence import receipt_owner  # noqa: F401  (fixture: the real server)
from trader import mmr_cli as cli
from trader.common.reactivex import SuccessFail
from trader.trading.executioner import describe_displaced
from trader.trading.proposal import ExecutionSpec

STOP = 'cancelled working STP SELL 7 NVDA stop 90 (order 12) — reducing orders may not exceed the position'
TARGET = 'cancelled working LMT SELL 7 NVDA limit 140 (order 13) — reducing orders may not exceed the position'

_SPLIT = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [71]},
          'opening': {'status': 'SUBMITTED', 'quantity': 5.0, 'order_ids': [72]}}
_PARTIAL = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [91]},
            'opening': {'status': 'REJECTED', 'quantity': 5.0, 'error': 'Opening authorization refused'}}
_PARTIAL_TEXT = 'PARTIAL: flip split: reduction 2 submitted, but the opening remainder of 5 was refused'


def _placed(replaced):
    def place(**kwargs):
        reply = SuccessFail.success(obj=[SimpleNamespace(orderId=41)])
        reply.warnings = list(replaced)
        return reply
    return place


def _placed_as_two_halves(replaced):
    def place(**kwargs):
        reply = SuccessFail.success(obj=[SimpleNamespace(orderId=71), SimpleNamespace(orderId=72)])
        reply.execution_outcome = dict(_SPLIT)
        reply.warnings = list(replaced)
        return reply
    return place


def _opening_half_refused(replaced):
    def place(**kwargs):
        reply = SuccessFail.fail(error=_PARTIAL_TEXT)
        reply.obj = dict(_PARTIAL)
        reply.warnings = list(replaced)
        return reply
    return place


def _the_row_cannot_be_marked(store, proposal_id) -> None:
    """Another writer retires the claim while the order is in flight."""
    real = store.try_transition

    def another_writer_wins(id, from_status, to_status, **kwargs):
        if (from_status, to_status) == ('APPROVED', 'EXECUTED'):
            assert real(id, 'APPROVED', 'FAILED', rejection_reason='another writer')
        return real(id, from_status, to_status, **kwargs)

    store.try_transition = another_writer_wins


# kind -> (what the trader answers, is approve's reply a success, the ids it carries)
OUTCOMES = {
    'placed': (_placed, True, [41]),
    'placed as a reduction and an opening': (_placed_as_two_halves, True, [71, 72]),
    'placed, and the proposal row could not be marked': (_placed, False, [41]),
    'opening half refused, reduction placed': (_opening_half_refused, False, _PARTIAL),
}
# The third row states the UNKNOWN reply for a lost final transition. approve
# answers success there today, and which it should be is undecided.
_THE_REPLY_IS_A_DECISION = pytest.mark.xfail(strict=True, reason=(
    'decision needed: new (U05 review; decide with N5 and U29) - BUG-36 A, the reply: approve answers plain '
    'success, and `mmr approve` prints "approved and submitted", for a placement whose proposal row could not '
    'be marked. Answering UNKNOWN moves an AutoExecutor close onto a return that records neither the bar nor '
    'the cooldown (tests/test_approve_unrecorded_submission.py, tests/test_approve_exit_orders.py)'))
_KINDS = [pytest.param(kind, marks=_THE_REPLY_IS_A_DECISION)
          if kind == 'placed, and the proposal row could not be marked' else kind for kind in OUTCOMES]


def _approval(tmp_duckdb_path, kind, replaced):
    place, _success, _ids = OUTCOMES[kind]
    rpc = RecordingRpc()
    rpc.place = place(replaced)
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    if kind == 'placed, and the proposal row could not be marked':
        _the_row_cannot_be_marked(sdk._proposal_store(), proposal_id)
    return sdk, rpc, proposal_id


@pytest.mark.parametrize('replaced', [[], [STOP], [STOP, TARGET]], ids=['nothing', 'a stop', 'a stop and a target'])
@pytest.mark.parametrize('kind', _KINDS)
def test_approve_keeps_what_the_placement_replaced(tmp_duckdb_path, kind, replaced):
    """For every outcome in which an order was placed, and for none, one and
    two replaced exits: approve's reply names exactly what the server's did."""
    _place, success, ids = OUTCOMES[kind]
    sdk, rpc, proposal_id = _approval(tmp_duckdb_path, kind, replaced)

    reply = sdk.approve(proposal_id)

    assert reply.is_success() is success, reply.error
    assert reply.obj == ids
    assert reply.warnings == replaced and isinstance(reply.warnings, list)
    assert len(sent(rpc)) == 1


# --------------------------------------------------------------------------
# `mmr approve`
# --------------------------------------------------------------------------

_SAID = {      # kind -> what `mmr approve 1` prints with nothing replaced (as it always did)
    'placed': 'Proposal #1 approved and submitted. Order IDs: [41]',
    'placed as a reduction and an opening': 'Proposal #1 approved and submitted. Order IDs: [71, 72]',
    'placed, and the proposal row could not be marked': (
        'Approve #1 failed: UNKNOWN: proposal #1: order(s) [41] were submitted; the proposal is FAILED, not '
        'APPROVED, and could not be marked EXECUTED - reconcile broker orders before retrying'),
    'opening half refused, reduction placed': f'Approve #1 failed: {_PARTIAL_TEXT}',
}


def _run_approve(sdk, monkeypatch, capsys, *argv, as_json):
    """`mmr approve ...` as the command runs it: one handler call, with log
    records switched off (``main()`` does that for every command without
    ``--debug``, which is why a log line never lands in the JSON document)."""
    monkeypatch.setattr(cli, '_json_mode', as_json)
    monkeypatch.setattr(cli, '_exit_code', 0)
    logging.disable(logging.CRITICAL)
    try:
        cli._handle_approve(sdk, cli.build_parser().parse_args(['approve', *argv]))
    finally:
        logging.disable(logging.NOTSET)
    return capsys.readouterr().out, cli._exit_code


@pytest.mark.parametrize('as_json', [False, True], ids=['text', 'json'])
@pytest.mark.parametrize('kind', _KINDS)
def test_mmr_approve_says_once_which_exits_were_replaced(tmp_duckdb_path, monkeypatch, capsys, kind, as_json):
    """One status message, which ends by naming each replaced exit once - on a
    success and on a failure that still placed an order. In ``--json`` mode
    the whole output is ONE document."""
    _place, success, _ids = OUTCOMES[kind]
    sdk, _rpc, proposal_id = _approval(tmp_duckdb_path, kind, [STOP, TARGET])
    assert proposal_id == 1

    out, exit_code = _run_approve(sdk, monkeypatch, capsys, '1', as_json=as_json)

    expected = f'{_SAID[kind]}. Replaced: {STOP}; {TARGET}'
    if as_json:
        assert json.loads(out) == {'success': success, 'message': expected}
    else:
        assert ' '.join(out.split()) == ' '.join(expected.split())
    assert out.count('order 12') == 1 and out.count('order 13') == 1
    assert exit_code == (0 if success else 1)


@pytest.mark.parametrize('as_json', [False, True], ids=['text', 'json'])
@pytest.mark.parametrize('kind', _KINDS)
def test_with_nothing_replaced_mmr_approve_prints_what_it_always_printed(
        tmp_duckdb_path, monkeypatch, capsys, kind, as_json):
    _place, success, _ids = OUTCOMES[kind]
    sdk, _rpc, _proposal_id = _approval(tmp_duckdb_path, kind, [])

    out, exit_code = _run_approve(sdk, monkeypatch, capsys, '1', as_json=as_json)

    if as_json:
        assert json.loads(out) == {'success': success, 'message': _SAID[kind]}
    else:
        assert ' '.join(out.split()) == ' '.join(_SAID[kind].split())
    assert 'Replaced' not in out and exit_code == (0 if success else 1)


def test_a_sentence_that_already_ends_is_not_ended_twice(tmp_duckdb_path, monkeypatch, capsys):
    rpc = RecordingRpc()

    def refused_with_a_full_stop(**kwargs):
        reply = SuccessFail.fail(error=f'{_PARTIAL_TEXT}.')
        reply.obj = dict(_PARTIAL)
        reply.warnings = [STOP]
        return reply

    rpc.place = refused_with_a_full_stop
    sdk = make_sdk(tmp_duckdb_path, rpc)
    sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)

    out, _exit_code = _run_approve(sdk, monkeypatch, capsys, '1', as_json=True)

    assert json.loads(out)['message'] == f'Approve #1 failed: {_PARTIAL_TEXT}. Replaced: {STOP}'


def test_the_note_does_not_decide_how_a_failure_is_classified(tmp_duckdb_path, monkeypatch, capsys):
    """`mmr approve` calls a failure whose text mentions margin, leverage or
    the risk gate "rejected by risk gate". That is read off the ERROR alone:
    a replaced exit described with one of those words changes nothing, and a
    risk-gate refusal stays one with the note behind it."""
    rpc = RecordingRpc()
    mentions_margin = 'cancelled working STP SELL 7 MARGIN stop 90 (order 12) — reducing orders may not exceed the position'

    def partial(**kwargs):
        reply = SuccessFail.fail(error=_PARTIAL_TEXT)
        reply.obj = dict(_PARTIAL)
        reply.warnings = [mentions_margin]
        return reply

    def partial_at_the_gate(**kwargs):
        reply = SuccessFail.fail(error=f'{_PARTIAL_TEXT}: Risk gate: daily loss limit reached')
        reply.obj = dict(_PARTIAL)
        reply.warnings = [STOP]
        return reply

    sdk = make_sdk(tmp_duckdb_path, rpc)
    for instrument in (NVDA, AMD):
        sdk.propose(instrument.symbol, 'SELL', quantity=7.0, **instrument.hints)

    rpc.place = partial
    out, _ = _run_approve(sdk, monkeypatch, capsys, '1', as_json=True)
    assert json.loads(out)['message'] == f'Approve #1 failed: {_PARTIAL_TEXT}. Replaced: {mentions_margin}'

    rpc.place = partial_at_the_gate
    out, _ = _run_approve(sdk, monkeypatch, capsys, '2', as_json=True)
    assert json.loads(out)['message'] == (
        f'Proposal #2 rejected by risk gate: {_PARTIAL_TEXT}: Risk gate: daily loss limit reached. Replaced: {STOP}')


def test_approve_all_says_for_each_proposal_what_its_own_placement_replaced(tmp_duckdb_path, monkeypatch, capsys):
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    for instrument in (NVDA, BHP):
        sdk.propose(instrument.symbol, 'SELL', quantity=7.0, **instrument.hints)

    def only_the_nvda_close_replaced_a_stop(**kwargs):
        reply = rpc.trader.place_expressive_order(**kwargs)
        if kwargs['contract'].symbol == 'NVDA':
            reply.warnings = [STOP]
        return reply

    rpc.place = only_the_nvda_close_replaced_a_stop

    out, exit_code = _run_approve(sdk, monkeypatch, capsys, '--all', as_json=False)

    ids = {order['proposal_id']: order['order_id'] for order in rpc.trader.orders}
    said = ' '.join(out.split())
    assert f'Proposal #1 approved and submitted. Order IDs: [{ids[1]}]. Replaced: {STOP}' in said
    assert f'Proposal #2 approved and submitted. Order IDs: [{ids[2]}]' in said
    assert said.count('Replaced:') == 1 and said.count('order 12') == 1 and exit_code == 0


# --------------------------------------------------------------------------
# With the real record of what the real coordination cancelled
# --------------------------------------------------------------------------

def test_an_approved_close_beside_the_operators_stop_tells_the_operator_the_stop_is_gone(
        receipt_owner, monkeypatch, capsys):  # noqa: F811
    """Two shares held and the operator's GTC stop working on them. A closing
    proposal is approved from the command line: the real coordination cancels
    the stop to make room, the SELL goes out, and the message the operator
    reads names the stop.

    The trader's approve path does not fill ``warnings`` in this tree (the
    server half of BUG-05), so the RPC seam does it here, from the executioner's
    own record of what was cancelled - and only when the server's reply names
    nothing, so that this test says the same once the server half lands.
    """
    ctx = receipt_owner
    stop = asyncio.run(ctx.server.place_standalone_order(_stock(), 'SELL', 2, 'STP', aux_price=8))
    assert stop.is_success(), stop.error
    stop_id = stop.obj.order.orderId
    proposal_id, _, _ = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action='SELL', quantity=2,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'), sec_type=ctx.contract.secType,
        exchange=ctx.contract.exchange, currency=ctx.contract.currency, metadata={'con_id': ctx.contract.conId})
    rpc = ctx.sdk._client.rpc()
    real_place = rpc.place_expressive_order

    def the_server_names_what_it_replaced(**kwargs):
        result = real_place(**kwargs)
        if not getattr(result, 'warnings', None):
            result.warnings = describe_displaced(ctx.server.executioner.pop_displaced())
        return result

    monkeypatch.setattr(rpc, 'place_expressive_order', the_server_names_what_it_replaced)

    out, exit_code = _run_approve(ctx.sdk, monkeypatch, capsys, str(proposal_id), as_json=True)

    stop_trade, close_trade = ctx.server.placed
    assert stop_trade.orderStatus.status == 'Cancelled' and stop_trade.order.orderId == stop_id
    assert (close_trade.order.action, close_trade.order.orderType, float(close_trade.order.totalQuantity)) == (
        'SELL', 'MKT', 2.0)
    said = json.loads(out)
    assert said['success'] is True and exit_code == 0
    assert said['message'] == (
        f'Proposal #{proposal_id} approved and submitted. Order IDs: [{close_trade.order.orderId}]. Replaced: '
        f'cancelled working STP SELL 2 AUDIT stop 8 (order {stop_id}) — reducing orders may not exceed the position')


# --------------------------------------------------------------------------
# Placed, and the result could not be recorded (BUG-343)
# --------------------------------------------------------------------------
#
# approve answers "UNKNOWN: ... could not record the submission result" when a
# step after the placement raises. That reply is built in approve's exception
# handler, as a NEW failure object, and it carried the order ids and nothing
# of what the trader said it had cancelled: 100 held under a stop, an approved
# SELL 40 placed, the stop cancelled for it, the status write failing - the
# operator was told to reconcile and not that 60 shares had no stop.
#
# Two ways into that reply. The first needs a store that fails. The second
# needs none: an order that crosses the position is answered with the outcome
# of its two halves, approve writes that outcome onto the row before the final
# status, and a row that was retired while the request was with the trader is
# terminal - the write is refused.

_COULD_NOT_RECORD = ('UNKNOWN: proposal #1: could not record the submission result; reconcile broker orders '
                     'before retrying. ({why})')


def _the_status_write_raises(sdk, rpc, proposal_id, replaced):
    rpc.place = _placed(replaced)
    store = sdk._proposal_store()
    real = store.try_transition

    def status_write_fails(id, from_status, to_status, **kwargs):
        if to_status == 'EXECUTED':
            raise OSError('status write failed')
        return real(id, from_status, to_status, **kwargs)

    store.try_transition = status_write_fails
    return [41], None, 'status write failed', 'APPROVED'


def _retired_while_the_request_was_with_the_trader(sdk, rpc, proposal_id, replaced):
    store = sdk._proposal_store()
    answer = _placed_as_two_halves(replaced)

    def place(**kwargs):
        # A reject that found no broker evidence yet: the row is FAILED when
        # the trader's answer comes back.
        assert store.try_transition(proposal_id, 'APPROVED', 'FAILED', rejection_reason='another writer')
        return answer(**kwargs)

    rpc.place = place
    return [71, 72], _SPLIT, (f"proposal {proposal_id} is 'FAILED' (terminal) — metadata is immutable on "
                              f'terminal proposals'), 'FAILED'


_UNRECORDED = {
    'the status write raises': _the_status_write_raises,
    'a crossing order whose proposal was retired while the request was with the trader':
        _retired_while_the_request_was_with_the_trader,
}


def _an_unrecorded_placement(tmp_duckdb_path, way, replaced):
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    assert proposal_id == 1
    ids, outcome, why, status = _UNRECORDED[way](sdk, rpc, proposal_id, replaced)
    return sdk, rpc, SimpleNamespace(ids=ids, outcome=outcome, error=_COULD_NOT_RECORD.format(why=why), status=status)


@pytest.mark.parametrize('replaced', [[], [STOP], [STOP, TARGET]], ids=['nothing', 'a stop', 'a stop and a target'])
@pytest.mark.parametrize('way', list(_UNRECORDED))
def test_the_reply_for_a_result_that_could_not_be_recorded_names_what_the_placement_replaced(
        tmp_duckdb_path, way, replaced):
    """The order is at the broker and its result could not be written down:
    the reply is the UNKNOWN failure it was - the same words, the order ids,
    the outcome of the two halves, never "nothing was sent" - and it names
    each exit the trader said the placement cancelled. With nothing replaced
    it is the reply it always was."""
    sdk, rpc, expect = _an_unrecorded_placement(tmp_duckdb_path, way, replaced)

    reply = sdk.approve(1)

    assert not reply.is_success() and reply.not_submitted is False
    assert str(reply.error) == expect.error
    assert reply.obj == expect.ids and getattr(reply, 'execution_outcome', None) == expect.outcome
    assert reply.warnings == replaced and isinstance(reply.warnings, list)
    assert len(sent(rpc)) == 1 and sdk._proposal_store().get(1).status == expect.status


@pytest.mark.parametrize('as_json', [False, True], ids=['text', 'json'])
@pytest.mark.parametrize('replaced', [[], [STOP]], ids=['nothing', 'a stop'])
@pytest.mark.parametrize('way', list(_UNRECORDED))
def test_mmr_approve_says_once_what_an_unrecorded_placement_replaced(
        tmp_duckdb_path, monkeypatch, capsys, way, replaced, as_json):
    """`mmr approve` prints the UNKNOWN failure and, once, the stop that is
    gone; with nothing replaced it prints the failure and no more."""
    sdk, _rpc, expect = _an_unrecorded_placement(tmp_duckdb_path, way, replaced)

    out, exit_code = _run_approve(sdk, monkeypatch, capsys, '1', as_json=as_json)

    expected = f'Approve #1 failed: {expect.error}' + (f'. Replaced: {STOP}' if replaced else '')
    if as_json:
        assert json.loads(out) == {'success': False, 'message': expected}
    else:
        assert ' '.join(out.split()) == ' '.join(expected.split())
    assert out.count('order 12') == len(replaced) and out.count('Replaced') == len(replaced) and exit_code == 1


# --------------------------------------------------------------------------
# A list field that is not a list (BUG-344)
# --------------------------------------------------------------------------
#
# Naming the replaced exits is a REPORT. The line that copied the trader's
# list onto the success reply ran after the proposal had been marked EXECUTED,
# inside the block whose failures are answered "UNKNOWN: could not record the
# submission result": a field holding the number 5 turned a placed and
# recorded order into UNKNOWN beside a row that read EXECUTED. Today's trader
# always sends a list; what is held here is that the report cannot decide the
# answer if it ever does not.

def _sdk_warnings(caplog) -> list:
    return [record.getMessage() for record in caplog.records
            if record.name == 'trader.sdk' and record.levelno == logging.WARNING]


def _placed_naming(field):
    def place(**kwargs):
        reply = SuccessFail.success(obj=[SimpleNamespace(orderId=41)])
        reply.warnings = field
        return reply
    return place


@pytest.mark.parametrize('field', [5, True, 0.5, STOP, {'order': 12}, {STOP}],
                         ids=['a number', 'True', 'a fraction', 'one line that is not in a list', 'a dict', 'a set'])
def test_a_list_field_that_is_not_a_list_does_not_change_the_answer(tmp_duckdb_path, caplog, field):
    """The order was placed and is recorded: the reply is the success it is
    with nothing replaced - the order ids, an empty list - the row reads
    EXECUTED with those ids, and ONE warning says what the field held."""
    rpc = RecordingRpc()
    rpc.place = _placed_naming(field)
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)

    with caplog.at_level(logging.WARNING):
        reply = sdk.approve(proposal_id)

    assert reply.is_success(), reply.error
    assert reply.obj == [41] and reply.warnings == [] and reply.error is None
    row = sdk._proposal_store().get(proposal_id)
    assert (row.status, row.order_ids) == ('EXECUTED', [41])
    (line,) = _sdk_warnings(caplog)
    assert f'proposal #{proposal_id}' in line and repr(field) in line and 'not a list' in line


@pytest.mark.parametrize('field, named', [(None, []), (0, []), ('', []), ((), []), ([], []),
                                          ((STOP, TARGET), [STOP, TARGET]), ([STOP], [STOP])],
                         ids=['None', 'zero', 'an empty string', 'an empty tuple', 'an empty list',
                              'a tuple of lines', 'a list of lines'])
def test_a_list_a_tuple_or_nothing_is_taken_as_it_was_and_nothing_is_logged(tmp_duckdb_path, caplog, field, named):
    """The control: what the trader sends today, and a field that names
    nothing, are read as before - no warning."""
    rpc = RecordingRpc()
    rpc.place = _placed_naming(field)
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)

    with caplog.at_level(logging.WARNING):
        reply = sdk.approve(proposal_id)

    assert reply.is_success() and reply.obj == [41]
    assert reply.warnings == named and isinstance(reply.warnings, list)
    assert _sdk_warnings(caplog) == []
