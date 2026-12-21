"""`close-all-positions` after a cancel-all that RAISED (fix unit D77, the owner's decision 5b).

The owner's answer: "Go on and report: carry on to the closes, report the step that raised,
name orders left working". Until then a cancel-all that did not answer - the RPC timed out, the
connection was lost, the reply could not be decoded - ended the command before any close was
sent, although the handler carried on after a cancel-all that was REFUSED.

The rules, each held here (the property over every book is in
tests/invariants/test_close_all_liquidation.py):

1. One line says that the cancel-all did not answer, with the type and the words of what was
   raised, printed as text.
2. Every non-zero position then gets its close attempt, exactly as after a cancel-all that
   answered.
3. After the last close, and only then, ONE read of the trader's orders; every order still
   working is named on a line of its own - order id, symbol, side, order type, quantity, status,
   owner - but for the closes this command has just placed. A read that fails is one line that
   says so and points at `mmr orders`.
4. The exit status is 1 whatever the closes answered, and the closing line says that the
   cancel-all step raised and how many orders are left working.
5. The cancel-all is asked for once; no close is repeated.
6. A cancel-all that ANSWERS - with a success or with a failure - is the line, the flow and the
   exit status it always was: nothing is read and nothing is listed.

Everything below the command line is real (the parser, ``main()``, the handler, ``MMR``); the
fake is the RPC client (``AccountRpc``), which holds the working orders: its own cancel-all
cancels them, a close that is placed ends the caller's own working exits of its instrument, and
``get_trades`` answers with what is working when it is asked.
"""
from __future__ import annotations

import json
import re
from collections import Counter

import pytest

from agent_surface_harness import (UNANSWERED, AccountRpc, Holding, Resting, SentOrder,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)
from trader.common.reactivex import SuccessFail

F = Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0)
T = Holding('T', 37018770, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)
BOOK = (F, T)
CLOSES = Counter([SentOrder(9599491, 'F', 'SELL', 100.0, True, None),
                  SentOrder(37018770, 'T', 'BUY', 34.0, True, None)])

F_STOP = Resting(1090, 9599491, 'F', 'SELL', 'STP', 100.0)                      # our own exit of F
T_STOP = Resting(1091, 37018770, 'T', 'BUY', 'STP', 34.0, status='PreSubmitted')  # our own exit of T
GOOGL_BID = Resting(1088, 208813719, 'GOOGL', 'BUY', 'LMT', 10.0, own_exit=False)   # a resting OPENING order
ORB_STOP = Resting(1093, 4036812, 'BHP', 'SELL', 'STP', 7.5, order_ref='orb_bhp|mmr:5f0c', own_exit=False)
WORKING = (GOOGL_BID, F_STOP, T_STOP, ORB_STOP)

TIMED_OUT = 'RPC cancel_all timed out after 30s; outcome UNKNOWN'


def _raises(error):
    def unanswered(*args, **kwargs):
        raise error
    return unanswered


def _liquidate(rpc, *argv):
    return run_mmr([*argv, 'close-all-positions', '--yes'], sdk_over(rpc))


def _named(result) -> list:
    """The order ids on the lines that name an order left working, as printed."""
    return [int(order_id) for order_id in re.findall(r'^\s*order (\d+): ', result.text, flags=re.M)]


def _nothing_cancelled(**fake):
    """The cancel-all raised and had cancelled nothing: every working order still works."""
    return AccountRpc(BOOK, working=WORKING, cancel_all=_raises(TimeoutError(TIMED_OUT)), **fake)


# --------------------------------------------------------------------------- rules 1 and 2

@pytest.mark.parametrize('error', [
    TimeoutError(TIMED_OUT), ConnectionError('trader_service closed the connection'),
    ConnectionResetError('Connection reset by peer'), OSError('Bad file descriptor'),
    RuntimeError('RPC error (ZMQError): Socket operation on non-socket'), KeyError('result'),
    ValueError('the reply could not be decoded'),
], ids=lambda error: type(error).__name__)
def test_however_the_cancel_all_raises_every_position_is_still_closed_and_the_step_is_reported(error):
    """Not a timeout only: a lost connection, a reply that cannot be decoded - any Exception."""
    rpc = AccountRpc(BOOK, cancel_all=_raises(error))
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == CLOSES
    assert (f'cancel-all did not answer ({type(error).__name__}: {error}): whether the working orders were '
            f'cancelled is unknown. Going on to close the positions.') in result.flat
    assert result.returncode == 1


@pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
def test_each_way_the_client_ends_a_call_every_position_is_still_closed(ending):
    """The endings the real RPC client has for a call that got no answer, each made by it."""
    rpc = AccountRpc(BOOK, cancel_all=_raises(ending.of('cancel_all')))
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == CLOSES and result.returncode == 1
    assert 'cancel-all did not answer (' in result.flat


@pytest.mark.parametrize('words', [
    'see [/home/trader/.local/share/mmr/logs/trader_service.log]', 'refused [/x]', '[/]',
    'held by [stop 1090, trail 1091]', 'the journal ended in \\'],
    ids=['a path in brackets', 'a closing tag', 'a bare closing tag', 'a style', 'a backslash at the end'])
def test_what_was_raised_is_printed_as_text_whatever_the_console_would_read_into_it(words):
    """Read as markup, "[/x]" raised where the line is printed - which would have ended the
    command exactly where it now goes on - and "[stop 1090]" was dropped as a style."""
    rpc = AccountRpc(BOOK, cancel_all=_raises(RuntimeError(words)), get_trades=_raises(OSError(words)))
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == CLOSES and result.returncode == 1
    assert f'cancel-all did not answer (RuntimeError: {words})' in result.flat
    assert f'could not be read (OSError: {words})' in result.flat


class _CannotBeSaid(Exception):
    """An exception that cannot be turned into words: its ``__str__`` raises."""

    def __str__(self) -> str:
        raise RuntimeError('this exception has no words')


def test_a_cancel_all_whose_exception_cannot_be_put_into_words_still_ends_nothing():
    """The line of rule 1 is built from the exception's own words. When they cannot be had the
    line is lost and nothing else is: the closes go out, the exit status is 1 and the closing
    line names what was raised by its type. Without the guard around that line the command ends
    where the line is built - before any close, which is the defect of the unit."""
    rpc = _nothing_cancelled()
    rpc.answers['cancel_all'] = _raises(_CannotBeSaid())
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == CLOSES
    assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple']
    assert 'cancel-all did not answer (' not in result.flat         # the line itself could not be made
    assert ('The cancel-all step raised (_CannotBeSaid) and was not asked for again: whether it cancelled '
            'the working orders is unknown; 2 order(s) left working (listed above).') in result.flat
    assert _named(result) == [1088, 1093]
    assert result.returncode == 1


# --------------------------------------------------------------------------- rule 3

def test_the_orders_left_working_are_named_one_line_each_after_the_closes():
    """Nothing was cancelled. F's close is placed and displaces F's own stop, so that stop has
    ended when the list is read and is NOT named (a list read before the closes names it); T's
    close is refused, so T's stop still works and IS named, beside the resting opening order
    and the strategy's stop."""
    rpc = _nothing_cancelled(refuses={T.con_id})
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == CLOSES
    assert _named(result) == [1088, 1091, 1093]
    assert 'order 1088: GOOGL BUY LMT 10 - Submitted, owner manual' in result.flat
    assert 'order 1091: T BUY STP 34 - PreSubmitted, owner manual' in result.flat
    assert 'order 1093: BHP SELL STP 7.5 - Submitted, owner orb_bhp' in result.flat
    assert 'Orders left working (3)' in result.flat
    assert result.returncode == 1


def test_the_list_is_read_once_and_after_the_last_close():
    rpc = _nothing_cancelled()
    _liquidate(rpc)
    assert rpc.names.count('get_trades') == 1
    assert rpc.names.index('get_trades') > max(i for i, name in enumerate(rpc.names) if name == 'place_order_simple')


def test_an_order_that_has_ended_is_not_an_order_left_working():
    ended = [Resting(1100 + index, 208813719, 'GOOGL', 'BUY', 'LMT', 10.0, status=status, own_exit=False)
             for index, status in enumerate(['Cancelled', 'ApiCancelled', 'Inactive', 'Filled'])]
    pending = Resting(1110, 208813719, 'GOOGL', 'BUY', 'LMT', 10.0, status='PendingCancel', own_exit=False)
    rpc = AccountRpc(BOOK, working=[*ended, pending], cancel_all=_raises(TimeoutError(TIMED_OUT)))
    result = _liquidate(rpc)
    assert _named(result) == [1110]                      # a cancel that is not confirmed has cancelled nothing yet
    assert 'order 1110: GOOGL BUY LMT 10 - PendingCancel, owner manual' in result.flat


def test_the_closes_this_command_has_just_placed_are_not_orders_left_working():
    """Outside the session a market close is HELD: it is working when the list is read. Its
    order id came back in the close's own reply, and it is not an order the cancel-all left."""
    rpc = _nothing_cancelled(closes_rest=True)
    result = _liquidate(rpc)
    assert len(rpc.resting_closes) == 2 and {order.order_id for order in rpc.working} >= set(rpc.resting_closes)
    assert _named(result) == [1088, 1093]                # both stops were displaced by their closes
    assert not set(_named(result)) & set(rpc.resting_closes)


EXECUTOR_CLOSE = 9500           # the order id of the close a strategy's executor sends for F


def _a_strategy_holds(quantity: float, report=None, **fake):
    """The account of this file, but F is not protected by a stop of ours: ``orb_f`` attributes
    ``quantity`` of F to itself and has a stop for it, so a full close of F is handed to its
    executor (``close_strategy_holding``). The cancel-all raised and cancelled nothing. The
    executor cancels its stop, sends a market SELL that is HELD - it is working, under
    ``EXECUTOR_CLOSE``, when the orders are read - and answers with ``report``: by default its
    own report, which names that order id."""
    its_stop = Resting(1094, F.con_id, 'F', 'SELL', 'STP', quantity, order_ref='orb_f|mmr:5f0d', own_exit=False)
    rpc = AccountRpc(BOOK, working=(GOOGL_BID, its_stop, T_STOP, ORB_STOP),
                     cancel_all=_raises(TimeoutError(TIMED_OUT)), **fake)

    def holdings(conid=None):
        return [dict(strategy='orb_f', conid=F.con_id, quantity=quantity, protective_order_id=None)
                ] if conid == F.con_id else []

    def executor_closes(strategy, conid, reason=''):
        rpc.working.remove(its_stop)
        rpc.working.append(Resting(EXECUTOR_CLOSE, int(conid), 'F', 'SELL', 'MKT', quantity, status='PreSubmitted',
                                   order_ref='orb_f|mmr:c105e', own_exit=False))
        said = dict(strategy=strategy, conid=int(conid), quantity=quantity, status='SUBMITTED',
                    order_ids=[EXECUTOR_CLOSE], intent_id='c105e', emergency_pending=False, detail='')
        return SuccessFail.success(obj=said if report is None else report[0])

    rpc.answers['list_strategy_holdings'] = holdings
    rpc.answers['close_strategy_holding'] = executor_closes
    return rpc


@pytest.mark.parametrize('held_by_the_strategy, sent_directly', [(100.0, None), (60.0, 40.0)],
                         ids=['the whole holding', 'part of it, the rest closed directly'])
def test_the_close_a_strategys_executor_has_just_sent_is_not_an_order_left_working(held_by_the_strategy,
                                                                                   sent_directly):
    """Rule 3 on the executor's path, the twin of the direct close above. F is closed THROUGH
    the strategy that holds it: the order is the executor's, its id comes back in the close's
    reply (``strategy_closes[..]['order_ids']``), and held outside the session it is working
    when the list is read. It is a close of this command, not an order the cancel-all left."""
    rpc = _a_strategy_holds(held_by_the_strategy, closes_rest=True)
    result = _liquidate(rpc)
    f_directly = [] if sent_directly is None else [SentOrder(F.con_id, 'F', 'SELL', sent_directly, True, None)]
    assert Counter(rpc.orders) == Counter([*f_directly, SentOrder(T.con_id, 'T', 'BUY', 34.0, True, None)])
    assert rpc.names.count('close_strategy_holding') == 1
    working = {order.order_id for order in rpc.working}
    assert EXECUTOR_CLOSE in working and set(rpc.resting_closes) <= working      # all of them still work
    assert len(rpc.resting_closes) == len(rpc.orders)
    assert EXECUTOR_CLOSE not in _named(result)
    assert _named(result) == [1088, 1093]                # the stops of F and of T ended with their closes
    assert f'order {EXECUTOR_CLOSE}' not in result.flat
    # Adapted at integration (batch 14) for fix unit C71 (BUG-236): "Close X: submitted" is the
    # word for a DIRECT order, and none goes out when the executor took the whole position; the
    # executor's close is said on the line `mmr close` prints for it. Before C71 this read
    # `'Close F: submitted' in result.flat` for both rows.
    assert ('Close F: submitted' in result.flat) is (sent_directly is not None)
    assert (f'Close F: {held_by_the_strategy:g} held by strategy orb_f: SUBMITTED, order(s) [{EXECUTOR_CLOSE}]'
            in result.flat)
    assert '2 order(s) left working (listed above)' in result.flat
    assert result.returncode == 1


@pytest.mark.parametrize('report', ['SUBMITTED', None, 7, ['9500'], {'order_ids': 7}],
                         ids=['a word', 'nothing', 'a number', 'a list', 'ids that are no list'])
def test_an_executors_report_that_cannot_be_read_for_order_ids_fails_no_close(report):
    """Reading the reply for the order ids to leave out must cost nothing: the executor took the
    close and said so (a success), whatever it sent as its report. F is reported as submitted -
    not as UNKNOWN, and not among the positions not confirmed closed - and T is closed.

    Adapted at integration (batch 14) for fix unit C71 (BUG-236), for ONE row: a report that IS
    a record ('ids that are no list': ``{'order_ids': 7}``) is read as the executor's answer,
    and "a report that is not SUBMITTED or CLOSED puts the position among those NOT confirmed
    closed" - this one names no status. So for that row F is said on the executor's line and
    named as not confirmed; before C71 it read "Close F: submitted" like the other four. What
    this test is for holds of all five: no close fails, T is closed, nothing is UNKNOWN."""
    rpc = _a_strategy_holds(100.0, report=[report])
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == Counter([SentOrder(T.con_id, 'T', 'BUY', 34.0, True, None)])
    assert rpc.more_than_reads == ['cancel_all', 'close_strategy_holding', 'place_order_simple']
    assert 'Close T: submitted' in result.flat and 'Close F: UNKNOWN' not in result.flat
    if isinstance(report, dict):        # C71: a record without a status is a close that was not sent
        assert 'Close F: strategy None: None, NOT sent yet - waiting' in result.flat
        assert 'Close F: submitted' not in result.flat
        assert 'close-all-positions: 1 of 2 position(s) NOT confirmed closed: F.' in result.flat
        assert 'was answered as submitted' not in result.flat
    else:
        assert 'Close F: submitted' in result.flat and 'NOT confirmed closed' not in result.flat
        assert ('close-all-positions: the close of each of the 2 position(s) was answered as submitted.'
                in result.flat)
    assert rpc.names.count('get_trades') == 1 and result.returncode == 1


def test_the_reply_was_lost_and_everything_had_been_cancelled_nothing_is_named():
    """E1 of the brief: the cancel-all did its work and its reply was lost."""
    rpc = AccountRpc(BOOK, working=WORKING)

    def reply_lost():
        rpc.working.clear()
        raise TimeoutError(TIMED_OUT)

    rpc.answers['cancel_all'] = reply_lost
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == CLOSES and _named(result) == []
    assert 'No order is left working' in result.flat and '0 order(s) left working' in result.flat
    assert result.returncode == 1


@pytest.mark.parametrize('answer', [
    _raises(TimeoutError('RPC get_trades timed out after 30s')), _raises(ConnectionError('closed')),
    lambda: None, lambda: 'ok', lambda: SuccessFail.success(), lambda: {1090: []}],
    ids=['timed out', 'the connection was lost', 'nothing came back', 'a word', 'an answer object', 'no trade'])
def test_a_list_that_cannot_be_read_is_said_and_every_close_was_still_attempted(answer):
    rpc = _nothing_cancelled(get_trades=answer)
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == CLOSES and _named(result) == []
    assert 'The list of orders left working could not be read (' in result.flat
    assert 'look at `mmr orders`' in result.flat
    assert 'the list of orders left working could not be read - look at `mmr orders`' in result.flat
    assert rpc.names.count('get_trades') == 1 and result.returncode == 1


# --------------------------------------------------------------------------- rules 4 and 5

def test_the_exit_status_is_1_when_every_close_was_placed_and_the_closing_line_says_why():
    rpc = _nothing_cancelled()
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == CLOSES and not rpc.refusals
    assert result.returncode == 1
    assert ('close-all-positions: the close of each of the 2 position(s) was answered as submitted. The '
            'cancel-all step raised (TimeoutError) and was not asked for again: whether it cancelled the '
            'working orders is unknown; 2 order(s) left working (listed above).') in result.flat


def test_the_closing_line_keeps_what_it_said_of_the_closes_and_adds_the_step_that_raised():
    rpc = _nothing_cancelled(refuses={T.con_id})
    result = _liquidate(rpc)
    assert ('close-all-positions: 1 of 2 position(s) NOT confirmed closed: T. Check `mmr orders` and '
            '`mmr portfolio` before closing again. The cancel-all step raised (TimeoutError) and was not asked '
            'for again: whether it cancelled the working orders is unknown; 3 order(s) left working '
            '(listed above).') in result.flat
    assert result.returncode == 1


def test_the_cancel_all_is_asked_for_once_and_no_close_is_repeated():
    rpc = _nothing_cancelled(refuses={T.con_id}, raises={F.con_id})
    _liquidate(rpc)
    assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple']
    assert Counter(rpc.orders) == CLOSES


def test_with_json_the_document_names_the_orders_left_working():
    """With --json the lines go to stderr and stdout carries one document: it names the orders."""
    rpc = _nothing_cancelled()
    result = _liquidate(rpc, '--json')
    documents = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
    assert len(documents) == 1 and documents[0]['success'] is False
    message = documents[0]['message']
    assert 'The cancel-all step raised (TimeoutError)' in message
    assert ('2 order(s) left working: order 1088: GOOGL BUY LMT 10 - Submitted, owner manual; '
            'order 1093: BHP SELL STP 7.5 - Submitted, owner orb_bhp') in message
    assert result.returncode == 1


# --------------------------------------------------------------------------- rule 6

@pytest.mark.parametrize('answer, line, status', [
    (None, 'All open orders cancelled', 0),
    (lambda: SuccessFail.fail(error='Failed to cancel: [1088, 1090]'),
     'Warning: cancel-all failed: Failed to cancel: [1088, 1090]', 0),
], ids=['a success', 'a failure'])
def test_a_cancel_all_that_answers_is_the_flow_it_always_was_nothing_is_read_and_nothing_listed(answer, line, status):
    """Not covered by the owner's answer, and unchanged: after a cancel-all that ANSWERED with
    a failure the orders it left stay working and are not listed here."""
    answers = {} if answer is None else {'cancel_all': answer}
    rpc = AccountRpc(BOOK, working=WORKING, **answers)
    result = _liquidate(rpc)
    assert Counter(rpc.orders) == CLOSES
    assert rpc.names.count('get_trades') == 0 and _named(result) == []
    assert line in result.flat and result.returncode == status
    assert 'cancel-all step raised' not in result.flat and 'left working' not in result.flat
    assert rpc.more_than_reads == ['cancel_all', 'place_order_simple', 'place_order_simple']


def test_a_refused_close_after_an_answered_cancel_all_ends_in_the_line_it_always_did():
    rpc = AccountRpc(BOOK, refuses={T.con_id})
    result = _liquidate(rpc)
    assert result.flat.endswith('close-all-positions: 1 of 2 position(s) NOT confirmed closed: T. Check '
                                '`mmr orders` and `mmr portfolio` before closing again.')
    assert rpc.names.count('get_trades') == 0 and result.returncode == 1


@pytest.mark.parametrize('identify', [True, False])
def test_close_report_preserves_another_clients_order_under_our_close_number(identify, monkeypatch):
    from trader import mmr_cli

    own = AccountRpc._as_a_trade(F_STOP)
    other = AccountRpc._as_a_trade(ORB_STOP)
    other.order.orderId = own.order.orderId
    other.order.clientId = 9
    other.order.permId = 9001
    rpc = _nothing_cancelled(get_trades=lambda: {own.order.orderId: [own, other]})
    mmr = sdk_over(rpc)

    def snapshot(order_ids):
        assert order_ids == [own.order.orderId]
        if not identify:
            raise TimeoutError()
        return {'client_id': own.order.clientId}

    monkeypatch.setattr(mmr, 'execution_snapshot', snapshot)
    lines = mmr_cli._report_orders_left_working(mmr, [own.order.orderId])
    assert len(lines) == (1 if identify else 2)
    assert any('BHP' in line and 'client 9, permId 9001' in line for line in lines)
    assert all(('may be a close' in line) != identify for line in lines)
