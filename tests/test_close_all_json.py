"""`mmr --json close-all-positions` prints one document that says what was closed.
(BUG-358; fix unit C71)

The liquidation command had no JSON form. Under ``--json`` every line it prints goes to
standard error and standard output stayed empty: a script or an agent that ran it learned
the exit status and nothing else - not which positions were closed, which closes failed
and why, or whether the cancel-all worked.

What holds now:

1. With ``--json`` the command prints ONE document on standard output, at the end:
   ``cancel_all`` (whether it succeeded, and its words when it did not), ``positions`` -
   for every position its ``symbol``, ``conId``, ``size``, ``side`` and ``outcome`` -
   ``not_confirmed`` (the positions not confirmed closed) and ``message``.
2. ``outcome`` is ``submitted`` (a direct order, with its ``order_id``), ``strategy``
   (handed to a strategy's executor: ``strategy_closes`` holds each report with its
   status), ``refused`` (a failure that states nothing was sent), ``unknown`` (the close
   was not answered, or raised: the order may be working) or ``failed`` (any other
   failure); the last three carry ``error``. A close the server sent smaller behind other
   working orders carries the server's line (``cut``) beside ``quantity_sent``.
3. ``success`` is false, and the exit status 1, exactly when a position is not confirmed
   closed - as in text mode.
4. Without ``--yes`` it is the "confirmation required" document it was; ``--dry-run``
   lists the positions and sends nothing; a book with nothing to close says so.
5. What is sent is the same with ``--json`` and without, call for call.
"""
import json

import pytest

from agent_surface_harness import (AccountRpc, Holding, SentOrder, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader.common.reactivex import SuccessFail

F, T = 9599491, 37018770
BOOK = (Holding('F', F, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
        Holding('T', T, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0))
EVERY_CLOSE = [SentOrder(F, 'F', 'SELL', 100.0, True, None), SentOrder(T, 'T', 'BUY', 34.0, True, None)]


def _liquidate(rpc, *argv):
    return run_mmr(['--json', 'close-all-positions', *argv], sdk_over(rpc))


def _the_one_document(result) -> dict:
    """Standard output IS one JSON document: the whole of it parses, as one object."""
    document = json.loads(result.stdout)
    assert isinstance(document, dict)
    return document


def _by_symbol(document) -> dict:
    return {position['symbol']: position for position in document['positions']}


def _with_an_order_id(**order):
    from types import SimpleNamespace
    order_id = 1082 if int(order['contract'].conId) == F else 1083
    return SuccessFail.success(obj=SimpleNamespace(order=SimpleNamespace(orderId=order_id),
                                                   orderStatus=SimpleNamespace(status='Submitted')))


# --------------------------------------------------------------------------- 1, 2. the document

def test_a_two_position_book_is_one_document_that_names_both_positions_and_their_outcomes():
    rpc = AccountRpc(BOOK, place_order_simple=_with_an_order_id)
    result = _liquidate(rpc, '--yes')
    document = _the_one_document(result)

    assert document['success'] is True and result.returncode == 0
    assert document['cancel_all'] == {'success': True, 'error': None}
    assert document['not_confirmed'] == []
    assert document['positions'] == [
        {'symbol': 'F', 'conId': F, 'size': 100.0, 'side': 'LONG', 'outcome': 'submitted', 'confirmed': True,
         'order_id': 1082},
        {'symbol': 'T', 'conId': T, 'size': 34.0, 'side': 'SHORT', 'outcome': 'submitted', 'confirmed': True,
         'order_id': 1083}]
    assert rpc.orders == EVERY_CLOSE


def test_with_one_close_that_failed_success_is_false_and_the_exit_status_is_1():
    rpc = AccountRpc(BOOK, refuses={F})
    result = _liquidate(rpc, '--yes')
    document = _the_one_document(result)

    assert document['success'] is False and result.returncode == 1
    assert document['not_confirmed'] == ['F']
    f, t = _by_symbol(document)['F'], _by_symbol(document)['T']
    assert (f['outcome'], f['confirmed'], f['error']) == ('failed', False, rpc.refusals[F])
    assert (t['outcome'], t['confirmed']) == ('submitted', True)
    assert '1 of 2 position(s) NOT confirmed closed: F.' in document['message']
    assert rpc.orders == EVERY_CLOSE                                    # the other close still went out


def test_a_close_that_states_nothing_was_sent_is_refused_and_one_not_answered_is_unknown():
    def reply(**order):
        if int(order['contract'].conId) == F:
            return SuccessFail.never_sent(error='REJECTED: intent direct:1: no share of this order reduces the '
                                                'position held now')
        raise TimeoutError('RPC place_order_simple timed out after 30s')

    document = _the_one_document(_liquidate(AccountRpc(BOOK, place_order_simple=reply), '--yes'))
    f, t = _by_symbol(document)['F'], _by_symbol(document)['T']
    assert f['outcome'] == 'refused' and f['error'].startswith('F is no longer held')
    assert t['outcome'] == 'unknown' and t['error'].startswith('UNKNOWN: close BUY 34 T')
    assert document['not_confirmed'] == ['F', 'T'] and document['success'] is False


@pytest.mark.parametrize(('status', 'confirmed'), [('SUBMITTED', True), ('CLOSED', True), ('PENDING', False),
                                                  ('DEFERRED', False)])
def test_a_strategy_holding_carries_the_executors_status(status, confirmed):
    def holdings(conid=None):
        return [row for row in [dict(strategy='orb_f', conid=F, quantity=100.0, protective_order_id=41)]
                if conid is None or row['conid'] == conid]

    def executor(strategy, conid, reason=''):
        return SuccessFail.success(obj=dict(strategy=strategy, conid=conid, quantity=100.0, status=status,
                                            order_ids=[3090] if status == 'SUBMITTED' else [], intent_id='c-1',
                                            emergency_pending=False, detail=''))

    rpc = AccountRpc(BOOK, list_strategy_holdings=holdings, close_strategy_holding=executor)
    result = _liquidate(rpc, '--yes')
    document = _the_one_document(result)
    f = _by_symbol(document)['F']
    assert (f['outcome'], f['confirmed']) == ('strategy', confirmed)
    assert [(report['strategy'], report['status']) for report in f['strategy_closes']] == [('orb_f', status)]
    assert 'order_id' not in f
    assert document['success'] is confirmed and result.returncode == (0 if confirmed else 1)
    assert document['not_confirmed'] == ([] if confirmed else ['F'])
    assert rpc.orders == [EVERY_CLOSE[1]]                               # the operator's own: closed in every case


def test_a_cancel_all_that_failed_is_said_and_the_closes_still_go_out():
    rpc = AccountRpc(BOOK, cancel_all=lambda: SuccessFail.fail(error='Failed to cancel: [1090]'))
    document = _the_one_document(_liquidate(rpc, '--yes'))
    assert document['cancel_all'] == {'success': False, 'error': 'Failed to cancel: [1090]'}
    assert document['success'] is True and rpc.orders == EVERY_CLOSE


def test_a_note_and_a_size_that_cannot_be_read_are_in_the_document():
    def part_placed(**order):
        reply = SuccessFail.success(obj=None)
        reply.execution_outcome = {'reduction': {'status': 'SUBMITTED', 'quantity': 40.0, 'order_ids': [7]},
                                   'opening': {'status': 'REJECTED', 'quantity': 60.0, 'error': 'no authority'}}
        return reply

    book = (BOOK[0], Holding('GOOGL', 208813719, float('nan'), primary='NASDAQ'))
    rpc = AccountRpc(book, place_order_simple=part_placed)
    result = _liquidate(rpc, '--yes')
    document = _the_one_document(result)
    f, googl = _by_symbol(document)['F'], _by_symbol(document)['GOOGL']
    assert (f['outcome'], f['quantity_sent']) == ('submitted', 40.0)
    assert f['notes'] == ['40 of 100 were still held and are being closed; the rest was not sent: close only reduces']
    assert (googl['outcome'], googl['size'], googl['side'], googl['confirmed']) == ('refused', None, None, False)
    assert 'no order was built for it' in googl['error']
    assert document['not_confirmed'] == ['GOOGL'] and result.returncode == 1
    assert rpc.orders == [EVERY_CLOSE[0]]


def test_a_close_that_raised_is_a_row_of_the_document_and_the_next_close_goes_out():
    """Not the SDK's ``UNKNOWN:`` failure REPLY (the test above): a close that RAISED out of
    ``close_position`` - here the strategy's executor could not be asked. The document names
    EVERY position with its outcome, so this one is a row too - ``unknown``, with its size,
    side and conId and the exception's words - and the position after it is still closed."""
    def holdings(conid=None):
        return [row for row in [dict(strategy='orb_f', conid=F, quantity=100.0, protective_order_id=41)]
                if conid is None or row['conid'] == conid]

    def executor(strategy, conid, reason=''):
        raise TimeoutError('RPC close_strategy_holding timed out after 30s')

    rpc = AccountRpc(BOOK, list_strategy_holdings=holdings, close_strategy_holding=executor)
    result = _liquidate(rpc, '--yes')
    document = _the_one_document(result)
    assert [position['symbol'] for position in document['positions']] == ['F', 'T']
    f, t = _by_symbol(document)['F'], _by_symbol(document)['T']
    assert (f['outcome'], f['confirmed']) == ('unknown', False)
    assert f['error'].startswith('TimeoutError: ') and 'close_strategy_holding timed out' in f['error']
    assert (f['size'], f['side'], f['conId']) == (100.0, 'LONG', F)
    assert (t['outcome'], t['confirmed']) == ('submitted', True)
    assert document['not_confirmed'] == ['F'] and document['success'] is False and result.returncode == 1
    assert rpc.orders == [EVERY_CLOSE[1]]                               # T's close still went out


def test_the_row_of_a_close_sent_smaller_behind_other_orders_carries_the_cut():
    """The server sent F's close for 20 of the 100 because another owner's stop holds the
    other 80, and said so in one line. That line is in F's row (``cut``) beside the size
    sent - and in no other row."""
    cut_line = ('SELL of conId 9599491 sent for 20 of the 100 asked: the other 80 are held by working order(s) '
                '#41 (STP SELL 80, orb_f)')

    def reply(**order):
        placed = SuccessFail.success(obj=None)
        if int(order['contract'].conId) == F:
            placed.cut = [{'quantity': float(order['quantity']), 'quantity_sent': 20.0, 'line': cut_line,
                           'held_by': [{'order_id': 41, 'quantity': 80.0}]}]
        return placed

    rpc = AccountRpc(BOOK, place_order_simple=reply)
    result = _liquidate(rpc, '--yes')
    document = _the_one_document(result)
    f, t = _by_symbol(document)['F'], _by_symbol(document)['T']
    assert (f['outcome'], f['confirmed'], f['quantity_sent']) == ('submitted', True, 20.0)
    assert f['cut'] == [cut_line]
    assert 'cut' not in t and 'quantity_sent' not in t
    assert document['success'] is True and result.returncode == 0       # a cut close was sent: it is confirmed
    assert rpc.orders == EVERY_CLOSE


# --------------------------------------------------------------------------- 4. consent, dry run, nothing to close

def test_without_yes_it_is_the_confirmation_required_document_and_nothing_is_touched():
    rpc = AccountRpc(BOOK)
    result = _liquidate(rpc)
    assert _the_one_document(result) == {
        'success': False,
        'message': 'close-all-positions: confirmation required — pass --yes for non-interactive use'}
    assert result.returncode == 1 and rpc.more_than_reads == []


def test_a_dry_run_lists_the_positions_and_sends_nothing():
    rpc = AccountRpc(BOOK)
    result = _liquidate(rpc, '--dry-run', '--yes')
    document = _the_one_document(result)
    assert document['success'] is True and document['dry_run'] is True and result.returncode == 0
    assert document['cancel_all'] is None and document['not_confirmed'] == []
    assert [(p['symbol'], p['conId'], p['size'], p['side'], p['outcome']) for p in document['positions']] == [
        ('F', F, 100.0, 'LONG', 'dry_run'), ('T', T, 34.0, 'SHORT', 'dry_run')]
    assert rpc.more_than_reads == []


@pytest.mark.parametrize('book', [(), (Holding('F', F, 0.0, primary='NYSE'),)], ids=['no rows', 'every row flat'])
def test_a_book_with_nothing_to_close_says_so_in_one_document(book):
    rpc = AccountRpc(book)
    result = _liquidate(rpc, '--yes')
    document = _the_one_document(result)
    assert (document['success'], document['positions'], document['cancel_all']) == (True, [], None)
    assert result.returncode == 0 and rpc.more_than_reads == []


# --------------------------------------------------------------------------- 5. what is sent

@pytest.mark.parametrize('trouble', [dict(), dict(refuses={F}), dict(raises={F}),
                                     dict(cancel_all=lambda: SuccessFail.fail(error='Failed to cancel: [1090]'))],
                         ids=['all placed', 'one refused', 'one not answered', 'cancel-all failed'])
def test_what_is_sent_is_the_same_with_json_and_without(trouble):
    def calls(*argv):
        rpc = AccountRpc(BOOK, **trouble)
        result = run_mmr([*argv, 'close-all-positions', '--yes'], sdk_over(rpc))
        return [(call.name, call.args, {k: v for k, v in call.kwargs.items() if k != 'contract'},
                 getattr(call.kwargs.get('contract'), 'conId', None)) for call in rpc.calls], rpc.orders, result

    in_text, text_orders, text_result = calls()
    in_json, json_orders, json_result = calls('--json')
    assert in_json == in_text and json_orders == text_orders == EVERY_CLOSE
    assert json_result.returncode == text_result.returncode


def test_text_mode_prints_no_document():
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(AccountRpc(BOOK)))
    assert '{' not in result.stdout and 'Close F: submitted' in result.flat
