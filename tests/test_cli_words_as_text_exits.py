"""Printing the server's words as text changed no exit. (BUG-126, BUG-130, BUG-135, BUG-141)

The CLI used to print what the far side said - a refusal, an exception, the
exits an order replaced - as console markup: a "[lower-case]" word was cut and
a "[/...]" raised MarkupError out of the command. The repair prints the words
as text. It is a change to what is PRINTED, on paths that orders take, so this
file states what must not have moved: what each exit asks of trader_service.

Every row below is an exit, sent through the real ``main()``, the real handler
and the real SDK over a recording trader_service (``AccountRpc``), with the far
side answering in the very words the repair is about - a closing tag, a style,
and plain words as the control:

* a plain close, and a partial close;
* a sell placed beside a working stop (the answer names the exit it replaced);
* the reduction half of a position-crossing sell (placed; the opening refused);
* a strategy's holding closed through its executor;
* every close of `close-all-positions`, refused, and after a refused cancel-all;
* a closing proposal approved, alone and in `approve --all`.

``test_what_an_exit_asks_of_trader_service_does_not_depend_on_the_words`` is the
differential: it looks only at what was asked of trader_service, whatever the
command printed or raised, so the same file runs on the tree before the repair.
There it fails for exactly the rows that carry ``before`` - the one difference
the register states (BUG-126): `close-all-positions`, answered in words with a
closing tag, used to end at that line, and the closes after it were never
sent; now each position's own closing order goes out, once, as it does after
the same refusal in plain words. ``before`` is what the old tree sent, and is
held to be a part of what is sent now: the repair only ever ADDS those closes.

`approve --all` is the row that could have moved and did not: at a report the
console could not print the loop used to end, and it still ends there.
"""
from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Callable, NamedTuple, Optional

import pytest
from ib_async import Contract

from agent_surface_harness import (AccountRpc, Holding, RecordingSdk, SentOrder,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)
from trader.common.reactivex import SuccessFail

# The liquidation walks the portfolio as the SDK lists it - the day's best position first: F, WDS, T.
BOOK = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
        Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0),
        Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=-2.0))
SELL_F = SentOrder(9599491, 'F', 'SELL', 100.0, True, None)
COVER_T = SentOrder(37018770, 'T', 'BUY', 34.0, True, None)
SELL_WDS = SentOrder(500001, 'WDS', 'SELL', 7.5, True, None)

WORDS = {
    'a closing tag': 'DEFERRED: not placed: all held are reserved by working reductions [/stop 1090]',
    'a style': 'DEFERRED: not placed: all held are reserved by working reductions [stop 1090, trail 1091]',
    'plain words': 'DEFERRED: not placed: all held are reserved by working reductions owned elsewhere',
}


def _refused(words: str) -> Callable:
    return lambda **order: SuccessFail.fail(error=words)


def _placed_beside_a_stop(words: str) -> Callable:
    def place(**order):
        trade = SimpleNamespace(order=SimpleNamespace(orderId=1091), orderStatus=SimpleNamespace(status='Submitted'),
                                log=[])
        answer = SuccessFail.success(obj=trade)
        answer.warnings = [f'cancelled working STP SELL 100 at 10.4 (order 1090): {words}']
        return answer
    return place


def _the_reduction_placed_the_opening_refused(words: str) -> Callable:
    def place(**order):
        answer = SuccessFail.fail(error=f'PARTIAL: reduction of 100 submitted (order 1091); the opening remainder of '
                                        f'200 was refused: {words}')
        answer.obj = {'reduction': {'status': 'SUBMITTED', 'order_ids': [1091], 'quantity': 100.0},
                      'opening': {'status': 'REFUSED', 'quantity': 200.0}}
        answer.warnings = [f'cancelled working STP SELL 100 at 10.4 (order 1090): {words}']
        return answer
    return place


class Exit(NamedTuple):
    argv: list
    answers: Callable[[str], dict]          # the words -> how trader_service answers
    orders: list                            # what reaches the direct order entry, in order
    asked: list                             # everything asked of trader_service that is more than a read
    exit_status: int
    before: Optional[dict] = None           # the stated difference: {words: orders the old tree sent}


_F_HELD_BY_A_STRATEGY = [{'strategy': 'orb_f', 'conid': 9599491, 'quantity': 100.0, 'protective_order_id': 1090}]

EXITS = {
    'a plain close': Exit(
        ['close', 'F', '--yes'], lambda words: {'place_order_simple': _refused(words)},
        [SELL_F], ['place_order_simple'], 1),
    'a partial close': Exit(
        ['close', 'F', '--quantity', '40', '--yes'], lambda words: {'place_order_simple': _refused(words)},
        [SentOrder(9599491, 'F', 'SELL', 40.0, True, None)], ['place_order_simple'], 1),
    'a close of a fractional holding': Exit(
        ['close', 'WDS', '--yes'], lambda words: {'place_order_simple': _refused(words)},
        [SELL_WDS], ['place_order_simple'], 1),
    'a sell beside a working stop': Exit(
        ['sell', 'F', '--market', '--quantity', '100'],
        lambda words: {'place_order_simple': _placed_beside_a_stop(words)},
        [SELL_F], ['place_order_simple'], 0),
    'the reduction half of a position-crossing sell': Exit(
        ['sell', 'F', '--market', '--quantity', '300'],
        lambda words: {'place_order_simple': _the_reduction_placed_the_opening_refused(words)},
        [SentOrder(9599491, 'F', 'SELL', 300.0, True, None)], ['place_order_simple'], 1),
    "a strategy's holding, closed through its executor": Exit(
        ['close', 'F', '--yes'],
        lambda words: {'list_strategy_holdings': lambda conid=None: list(_F_HELD_BY_A_STRATEGY),
                       'close_strategy_holding': lambda strategy, conid, reason: SuccessFail.fail(error=words)},
        [], ['close_strategy_holding'], 1),
    'every close of the liquidation, each refused': Exit(
        ['close-all-positions', '--yes'], lambda words: {'place_order_simple': _refused(words)},
        [SELL_F, SELL_WDS, COVER_T], ['cancel_all'] + ['place_order_simple'] * 3, 1,
        before={'a closing tag': [SELL_F]}),
    'every close of the liquidation, after a refused cancel-all': Exit(
        ['close-all-positions', '--yes'], lambda words: {'cancel_all': lambda: SuccessFail.fail(error=words)},
        [SELL_F, SELL_WDS, COVER_T], ['cancel_all'] + ['place_order_simple'] * 3, 0,
        before={'a closing tag': []}),
}


def _send(named: str, said: str):
    """Run the exit with the far side answering in ``said``. What was asked of
    trader_service is in the rpc whatever the command printed - or raised."""
    exit_ = EXITS[named]
    rpc = AccountRpc(BOOK, **exit_.answers(WORDS[said]))
    sdk = sdk_over(rpc)
    sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': Contract(
        conId=9599491, symbol=str(symbol), secType=sec_type, exchange=exchange or 'SMART', primaryExchange='NYSE',
        currency=currency or 'USD')
    result: Any = None
    raised: Optional[BaseException] = None
    try:
        result = run_mmr(exit_.argv, sdk)
    except Exception as error:                                     # the old tree: MarkupError out of main()
        raised = error
    return rpc, result, raised


@pytest.mark.parametrize('said', WORDS)
@pytest.mark.parametrize('named', EXITS)
def test_what_an_exit_asks_of_trader_service_does_not_depend_on_the_words(named, said):
    """THE DIFFERENTIAL. Each exit, answered in each kind of words: the orders that
    reach the order entry, and everything else asked of trader_service, are
    those of the table - the same for a closing tag, a style and plain words."""
    rpc, _, _ = _send(named, said)
    assert rpc.orders == EXITS[named].orders
    assert rpc.more_than_reads == EXITS[named].asked


@pytest.mark.parametrize('said', WORDS)
@pytest.mark.parametrize('named', EXITS)
def test_the_exit_is_reported_in_the_far_sides_words_and_not_by_a_traceback(named, said):
    rpc, result, raised = _send(named, said)
    assert raised is None, f'the command raised {raised!r}'
    assert WORDS[said] in result.flat and 'Traceback' not in result.text
    assert result.returncode == EXITS[named].exit_status


@pytest.mark.parametrize('named', [name for name, exit_ in EXITS.items() if exit_.before])
def test_where_the_old_tree_sent_less_it_sent_a_part_of_what_is_sent_now(named):
    """The one stated difference, as data: for the words the old tree raised on, it
    had sent the first closes of the same list and no other order."""
    exit_ = EXITS[named]
    for said, sent_before in exit_.before.items():
        assert said == 'a closing tag' and sent_before == exit_.orders[:len(sent_before)]
    assert [name for name, row in EXITS.items() if row.before] == [
        'every close of the liquidation, each refused', 'every close of the liquidation, after a refused cancel-all']


# ---------------------------------------------------------------------------- approving a closing proposal

def _approving(answers: dict, pending):
    store = SimpleNamespace(query=lambda status=None, limit=50: [SimpleNamespace(id=number) for number in pending],
                            get=lambda proposal_id: None)
    return RecordingSdk(approve=lambda proposal_id, approver_key=None: answers[proposal_id],
                        _proposal_store=lambda: store)


@pytest.mark.parametrize('said', WORDS)
def test_a_closing_proposal_is_approved_once_whatever_the_words_of_the_answer(said):
    sdk = _approving({3: SuccessFail.fail(error=WORDS[said])}, pending=[3])
    try:
        run_mmr(['approve', '3'], sdk)
    except Exception:                                              # the old tree
        pass
    assert [(call.args, call.kwargs) for call in sdk.made('approve')] == [((3,), {'approver_key': None})]


@pytest.mark.parametrize('said, approved', [('a closing tag', [3]), ('a style', [3, 4, 5]), ('plain words', [3, 4, 5])])
@pytest.mark.parametrize('json_mode, approved_under_json', [(False, None), (True, [3, 4, 5])])
def test_approve_all_approves_the_proposals_it_approved_before(said, approved, json_mode, approved_under_json):
    """Three closing proposals, the first failing in each kind of words. Which of
    them are approved is what it was before the words were printed: all three,
    but for the report the console could not print in text mode, where the
    command ended - and still ends."""
    answers = {3: SuccessFail.fail(error=WORDS[said]), 4: SuccessFail.success(obj=[11]),
               5: SuccessFail.success(obj=[12])}
    sdk = _approving(answers, pending=[3, 4, 5])
    try:
        run_mmr([*(['--json'] if json_mode else []), 'approve', '--all'], sdk)
    except Exception:                                              # the old tree
        pass
    assert [call.args[0] for call in sdk.made('approve')] == (approved_under_json or approved)
