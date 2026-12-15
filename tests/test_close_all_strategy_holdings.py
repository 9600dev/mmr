"""`close-all-positions` says what a strategy's executor answered. (BUG-236; fix unit C71)

A holding a strategy attributes to itself is closed THROUGH that strategy's executor, and
the executor answers with a status: SUBMITTED (orders are out), CLOSED (already flat),
DEFERRED or PENDING (no closing order has been sent). `mmr close X` reads that status. The
liquidation command did not: it printed a green "Close X: submitted" and exited 0 for every
success - also for a holding whose executor answered PENDING, that is, whose close was NOT
sent. Its own cancel-all had by then cancelled every working order, that holding's stop
included.

What holds now:

1. For every position whose close was handed to a strategy's executor the command prints
   the line `mmr close` prints (the size held, the strategy, the status, the order ids or
   what it waits for).
2. "submitted" is printed only for a direct order.
3. A report that is not SUBMITTED or CLOSED is printed as NOT sent, the position is among
   those not confirmed closed, and the exit status is 1.
4. Nothing else changes: each holding is handed to its executor once, the operator's own
   positions are closed as they were - in every case - and nothing is sent twice.
"""
import pytest

from agent_surface_harness import (AccountRpc, Holding, SentOrder, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader.common.reactivex import SuccessFail

F, T = 9599491, 37018770
STRATEGY_HOLDING = Holding('F', F, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0)
THE_OPERATORS = Holding('T', T, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0)

WAITS = 'the close is a durable request and is retried every management pass'
RESERVED = 'all 100 held are reserved by working reductions owned elsewhere'

# status -> (the executor's order ids, its detail, what the command says after "strategy orb_f: ")
ANSWERS = {
    'SUBMITTED': ([3090], '', 'SUBMITTED, order(s) [3090]'),
    'CLOSED': ([], '', 'CLOSED, already flat at the broker; the holding is retired'),
    'PENDING': ([], WAITS, f'PENDING, NOT sent yet - {WAITS} (`mmr strategies intents --strategy orb_f`)'),
    'DEFERRED': ([], RESERVED, f'DEFERRED, NOT sent yet - {RESERVED} (`mmr strategies intents --strategy orb_f`)'),
}
SENT = ('SUBMITTED', 'CLOSED')


def _a_book_a_strategy_holds_part_of(status, *, held_by_the_strategy=100.0, book=(STRATEGY_HOLDING, THE_OPERATORS)):
    order_ids, detail, _ = ANSWERS[status]

    def holdings(conid=None):
        rows = [dict(strategy='orb_f', conid=F, quantity=held_by_the_strategy, protective_order_id=41)]
        return [row for row in rows if conid is None or row['conid'] == conid]

    def executor(strategy, conid, reason=''):
        return SuccessFail.success(obj=dict(strategy=strategy, conid=conid, quantity=held_by_the_strategy,
                                            status=status, order_ids=list(order_ids), intent_id='c-1',
                                            emergency_pending=False, detail=detail))

    return AccountRpc(book, list_strategy_holdings=holdings, close_strategy_holding=executor)


def _liquidate(rpc):
    return run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))


@pytest.mark.parametrize('status', sorted(ANSWERS))
@pytest.mark.parametrize('alone', [True, False], ids=['alone', 'beside an operator-owned position'])
def test_the_line_names_the_executors_status_and_the_exit_status_follows_it(status, alone):
    rpc = _a_book_a_strategy_holds_part_of(status, book=(STRATEGY_HOLDING,) if alone else (STRATEGY_HOLDING,
                                                                                         THE_OPERATORS))
    result = _liquidate(rpc)

    assert f'Close F: 100 held by strategy orb_f: {ANSWERS[status][2]}' in result.flat
    assert 'Close F: submitted' not in result.flat                      # no direct order went out for F
    # handed to its executor once, after the one cancel-all, and nothing sent for it directly
    assert rpc.more_than_reads.count('close_strategy_holding') == 1
    assert rpc.more_than_reads[0] == 'cancel_all' and rpc.more_than_reads.count('cancel_all') == 1
    assert [order for order in rpc.orders if order.con_id == F] == []
    if status in SENT:
        assert 'NOT confirmed closed' not in result.flat and result.returncode == 0
    else:
        assert f'1 of {1 if alone else 2} position(s) NOT confirmed closed: F.' in result.flat
        assert result.returncode == 1
    if not alone:                                                       # the operator's own: closed in every case
        assert rpc.orders == [SentOrder(T, 'T', 'BUY', 34.0, True, None)]
        assert 'Close T: submitted' in result.flat


@pytest.mark.parametrize('status', sorted(ANSWERS))
def test_a_position_a_strategy_holds_part_of_shows_the_direct_order_and_the_executors_answer(status):
    """60 of the 100 are the strategy's: the other 40 go out as the operator's own order, and
    both are reported - the direct order as submitted, the strategy's part by its status."""
    def placed(**order):
        from types import SimpleNamespace
        return SuccessFail.success(obj=SimpleNamespace(order=SimpleNamespace(orderId=1082),
                                                       orderStatus=SimpleNamespace(status='Submitted')))

    rpc = _a_book_a_strategy_holds_part_of(status, held_by_the_strategy=60.0, book=(STRATEGY_HOLDING,))
    rpc.answers['place_order_simple'] = placed
    result = _liquidate(rpc)

    assert rpc.orders == [SentOrder(F, 'F', 'SELL', 40.0, True, None)]
    assert 'Close F: submitted' in result.flat
    assert f'Close F: 60 held by strategy orb_f: {ANSWERS[status][2]}' in result.flat
    assert result.returncode == (0 if status in SENT else 1)
    assert ('NOT confirmed closed: F.' in result.flat) is (status not in SENT)


def test_an_executor_that_did_not_take_the_close_is_a_failure_as_it_was():
    """The control: an executor that REFUSES was reported and counted before, and still is."""
    rpc = _a_book_a_strategy_holds_part_of('PENDING')
    rpc.answers['close_strategy_holding'] = lambda strategy, conid, reason='': SuccessFail.fail(error='executor busy')
    result = _liquidate(rpc)
    assert 'Close F: failed — F: 100 are held by strategy orb_f and its executor did not take the close: ' \
           'executor busy' in result.flat
    assert rpc.orders == [SentOrder(T, 'T', 'BUY', 34.0, True, None)]
    assert '1 of 2 position(s) NOT confirmed closed: F.' in result.flat and result.returncode == 1


def test_a_book_no_strategy_owns_is_reported_as_it_was():
    result = _liquidate(AccountRpc((STRATEGY_HOLDING, THE_OPERATORS)))
    assert 'Close F: submitted' in result.flat and 'Close T: submitted' in result.flat
    assert 'strategy' not in result.flat and result.returncode == 0
