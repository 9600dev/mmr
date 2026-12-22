"""A close that failed half way still says which of its orders are at the broker.

A position can be held by more than one strategy, or by a strategy and by nobody in
part. `mmr close` and `mmr close-all-positions` then make several requests: one to each
strategy's executor, and one direct order for the rest. When a later one failed, the
reply was that failure alone: the closing order an executor had already sent was in
neither the text nor the ``--json`` document, and an operator who read "failed" would
close again.

Only the reply changed. ``CALLS`` below is everything trader_service was asked for,
recorded on the tree before the change (b7c24bcd) and compared call for call.
"""
import json

import pytest

from agent_surface_harness import (AccountRpc, Holding, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader.common.reactivex import SuccessFail

F, T = 9599491, 37018770
BOOK = (Holding('F', F, 100.0, primary='NYSE', price=11.37), Holding('T', T, -34.0, primary='NYSE', price=28.4))


def _rpc(trouble):
    """F: 60 are held by strategy ``first`` and either 40 by ``second`` or 40 by nobody."""
    held = [dict(strategy='first', conid=F, quantity=60.0, protective_order_id=41)]
    if trouble != 'the direct order is refused':
        held.append(dict(strategy='second', conid=F, quantity=40.0, protective_order_id=42))

    def holdings(conid=None):
        return [row for row in held if conid is None or row['conid'] == conid]

    def executor(strategy, conid, reason=''):
        if strategy == 'second':
            if trouble == 'the second executor refuses':
                return SuccessFail.fail(error='strategy second is not configured')
            raise TimeoutError('RPC close_strategy_holding timed out after 30s')
        return SuccessFail.success(obj=dict(strategy=strategy, conid=conid, quantity=60.0, status='SUBMITTED',
                                            order_ids=[3090], intent_id='c-1', emergency_pending=False, detail=''))

    return AccountRpc(BOOK, refuses={F}, list_strategy_holdings=holdings, close_strategy_holding=executor)


def _asked(rpc) -> list:
    """Every call that is more than a read, with what an order says."""
    return [(call.name, *call.args) if call.args else
            (call.name, *(call.kwargs[k] for k in ('action', 'quantity', 'reduce_only') if k in call.kwargs))
            for call in rpc.calls if call.name in rpc.more_than_reads]


FIRST = ('close_strategy_holding', 'first', F, 'mmr close')
SECOND = ('close_strategy_holding', 'second', F, 'mmr close')
CALLS = {'the second executor refuses': [FIRST, SECOND],
         'the second executor does not answer': [FIRST, SECOND],
         'the direct order is refused': [FIRST, ('place_order_simple', 'SELL', 40.0, True)]}
OTHER_CLOSE = ('place_order_simple', 'BUY', 34.0, True)
TROUBLES = pytest.mark.parametrize('trouble', list(CALLS))


@TROUBLES
@pytest.mark.parametrize('mode', [(), ('--json',)], ids=['text', 'json'])
def test_what_is_sent_is_what_was_sent_before(trouble, mode):
    rpc = _rpc(trouble)
    run_mmr([*mode, 'close', 'F', '--yes'], sdk_over(rpc))
    assert _asked(rpc) == CALLS[trouble]

    rpc = _rpc(trouble)
    run_mmr([*mode, 'close-all-positions', '--yes'], sdk_over(rpc))
    assert _asked(rpc) == [('cancel_all',), *CALLS[trouble], OTHER_CLOSE]


@TROUBLES
def test_close_names_the_order_the_first_executor_sent(trouble):
    result = run_mmr(['--json', 'close', 'F', '--yes'], sdk_over(_rpc(trouble)))
    document = json.loads(result.stdout)
    assert document['success'] is False and result.returncode == 1
    assert [(r['strategy'], r['status'], r['order_ids']) for r in document['strategy_closes']] == [
        ('first', 'SUBMITTED', [3090])]
    assert 'strategy first: SUBMITTED, order(s) [3090]' in document['message']

    text = run_mmr(['close', 'F', '--yes'], sdk_over(_rpc(trouble)))
    assert 'Close F: failed' in text.flat and text.returncode == 1
    assert 'Close F: 60 held by strategy first: SUBMITTED, order(s) [3090]' in text.flat


@TROUBLES
def test_close_all_names_it_in_the_position_that_is_not_confirmed(trouble):
    result = run_mmr(['--json', 'close-all-positions', '--yes'], sdk_over(_rpc(trouble)))
    document = json.loads(result.stdout)
    f, t = document['positions']
    assert (f['symbol'], f['confirmed']) == ('F', False)
    assert [(r['strategy'], r['order_ids']) for r in f['strategy_closes']] == [('first', [3090])]
    assert (t['outcome'], 'strategy_closes' in t) == ('submitted', False)
    assert document['not_confirmed'] == ['F'] and result.returncode == 1

    text = run_mmr(['close-all-positions', '--yes'], sdk_over(_rpc(trouble)))
    assert 'Close F: 60 held by strategy first: SUBMITTED, order(s) [3090]' in text.flat


def test_an_executor_that_did_not_answer_is_unknown_and_not_a_plain_failure():
    trouble = 'the second executor does not answer'
    document = json.loads(run_mmr(['--json', 'close-all-positions', '--yes'], sdk_over(_rpc(trouble))).stdout)
    assert document['positions'][0]['outcome'] == 'unknown'
    assert 'close_strategy_holding timed out' in document['positions'][0]['error']
    message = json.loads(run_mmr(['--json', 'close', 'F', '--yes'], sdk_over(_rpc(trouble))).stdout)['message']
    assert 'UNKNOWN: ' in message and 'MAY have been closed' in message
