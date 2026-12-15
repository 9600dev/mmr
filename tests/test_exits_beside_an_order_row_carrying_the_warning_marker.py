"""THE DIFFERENTIAL OF EXITS for fix unit D56: the executor's lists of working statuses are one set.

Owner decision 74 (2026-12-13; BUG-151, BUG-152), "Which order statuses count as working":
"Complete both executor lists from one shared classifier (recommended); delete the reconciler's
unused list".

WHAT THE UNIT CHANGES. The executor asked "is this order row working?" from two hand-written
lists of five statuses. ib_async keeps an order live under two more: ``ValidationError`` - its
marker on a LIVE order that drew a warning (2109 on every MKT / STP order, the "held until the
venue opens" notice) - and ``ApiUpdate``. A row carrying one was not a working order to the
executor. Both lists are now ``trader/trading/order_status.ACTIVE``: ib_async's active
statuses. ``Disconnected`` is not among them, as it was not before.

THIS FILE runs the same exits on the tree before the unit and on the tree with it and states
what reaches the broker. On the tree before, run it with ``MMR_D56_TREE=before`` (a scratch
worktree of the base commit; the file imports nothing the unit adds). Everything goes through
the real stack: a real ``AutoExecutor`` over ``MMR.propose`` / ``approve`` /
``place_protective_order`` / ``cancel``, the RPC handlers and the coordinated ``Trader`` with
its tracker, journals and book (``native_protection_owner`` of tests/test_auto_executor.py;
only the broker transport is the review fake). A row "reads" a status because the order's
Trade carries it and the trader's tracker was told, which is how the marker arrives.

THE BOOKS. The strategy holds 40 behind its own 8% stop (order 2); the account holds more.

  W1  beside ANOTHER OWNER'S order for the whole position: the operator's resting SELL limit
      for 100 (order 3, placed through the trader) and 40 of the account's shares sold
      elsewhere since, so that 100 are held and that order covers them all. Order 3's row
      reads each status in turn.
  W2  the strategy's OWN stop's row reads each status in turn, nothing else in the book.
  W3  a row that outlived its order, in two shapes. (i) W1, and order 3 then ENDS at the
      broker without the trader's tracker being told: its row goes on reading the status it
      had. (ii) "row only": 140 held and another owner's SELL limit for all 140 of which only
      the tracker's row is left - not at the broker, nothing reserved for it.
  corner  a stop under the strategy's name that this trader placed and that NO protective
      intent of the executor records (order 2 here, placed before the executor's first
      management pass); its row reads the marker.

THE EXITS, and EVERY DIFFERENCE with the sentence of the brief (remediation_plan_stage_d.md,
D56, "Exits and protective orders") that accepts it:

  the strategy's close, W1
      row reads ValidationError or ApiUpdate -
        before: the executor predicts nothing, cancels its own stop and sends the close; the
        trader defers it behind order 3 and then defers the stop's re-placement as well: no
        exit sent, and the holding left with no stop of its own.
        now: the close is deferred on the executor's own prediction; nothing is cancelled
        and the strategy's stop stays working.
        "W1, another owner's marker-carrying order over the whole holding: the close waits
        (predicted) and the stop stays, instead of stop cancelled / close deferred by the
        trader / stop not re-placed. Accepted: 'Complete both executor lists from one shared
        classifier'."
      row reads one of the five statuses both lists always had - identical (predicted).
      the socket dropped (ib_async marks the Trade ``Disconnected``) - identical: the
        trader's tracker does not record that status, the row keeps the broker's last word
        (Submitted) and the deferral is predicted, on both trees. What a row that READS
        ``Disconnected`` means to the executor is unchanged and is pinned where it can be
        built: tests/test_order_status_tables.py (C21, not covered by the answer).
  the operator's close of the strategy's holding, W1, row reads ValidationError
      the same difference as the strategy's close; same sentence.
  the strategy's close, W3 (the row is stale: the order has ended)
      (i) no exit is sent on EITHER tree: the trader still holds the shares for an order it
        was never told has ended. before: the strategy's stop is cancelled for the attempt
        the trader defers. now: predicted, the stop stays. W1's sentence.
      (ii) row only, reading ValidationError or ApiUpdate - THE ONE CELL WHERE AN EXIT THE
        TREE BEFORE SENT IS WITHHELD.
        before: the stop is cancelled and SELL 40 is SENT.  now: the close is deferred on the
        prediction and waits, the strategy's stop working, until the row is retired.
        "W3 ... with the lists completed the close is withheld where today it goes out ...
        and nothing retires such a row. This is why the unit waits for decision 1's release
        (area A, D05 and D06): with it the operator can release the row". The release is on
        both trees here: a row the operator released predicts nothing, whatever it reads (the
        last test of this file).
      (ii) row only, reading Submitted - identical: withheld on both trees. The unit adds no
        new kind of wait; it gives the two statuses the wait the five always had.
  the strategy's close, W2 (its own stop carries any status)
      identical: the stop is cancelled and SELL 40 is sent. (The protective intent's own
      record of the order id gets it cancelled, as it did.)
  the strategy's close, an exit beside a working stop that does NOT cover the position
      (order 3 for 100 of 140 held, its row reading the marker) - identical: sent.
  the operator's direct orders beside the strategy's marker-carrying stop - a partial close
      (SELL 30), a plain close of the shares no strategy owns (SELL 100), and the reduction
      half of a position-crossing order (SELL 150 against 140 held) - identical: they do not
      pass through the executor.
  the corner
      before: the executor does not see the stop as its protection and has a second stop
      placed beside it (two stops for one holding of 40). A close then cancels the second,
      sells 40, and leaves the first working with no holding behind it.
      now: the stop is the holding's protection: nothing is placed and nothing cancelled on
      a management pass; a close cancels it and sells the same 40.
      "W2, the strategy's own marker-carrying stop: it is the holding's protection - counted
      as coverage, cancelled before a close, cancelled and re-placed when the plan differs",
      "No longer sent: a second disaster stop beside such a stop".

In no cell but W3 (ii) is an exit that the tree before sent withheld; in none is one cut or
resized; and no protective order that stayed working on the tree before is cancelled, other
than the corner's stop by the close that replaces it (the brief's "Sent that was not").
"""
import asyncio
import os

from decimal import Decimal

import pandas as pd
import pytest
from ib_async import Order, OrderStatus, Trade

from test_auto_executor import (TS, Action, _freeze_clock, _native_open_with_protection,  # noqa: F401 (fixtures)
                                native_protection_owner, native_submit_owner)
from trader.strategy.auto_executor import AutoExecutor
from trader.strategy.execution_intents import IntentStore

TREE = os.environ.get('MMR_D56_TREE', 'now')
assert TREE in ('before', 'now'), TREE

MARKERS = ('ValidationError', 'ApiUpdate')
ALWAYS_LISTED = ('PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel')
EVERY_ACTIVE = ALWAYS_LISTED + MARKERS
PREDICTED = '(predicted before cancelling own protection)'


# ---------------------------------------------------------------------------
# The book
# ---------------------------------------------------------------------------

def the_row_reads(ctx, trade, status):
    """The order carries ``status`` and the trader's tracker and book are told - the way
    ib_async's marker reaches the trader's snapshot."""
    trade.orderStatus.status = status
    ctx.server.book.add_update_trade(trade)
    ctx.server.order_tracker.on_trade(trade)
    assert ctx.server.order_tracker.flush(timeout=1)


def as_the_executor_reads_it(ctx, trade):
    row, = [row for row in asyncio.run(ctx.api.execution_snapshot())['orders']
            if row['orderId'] == trade.order.orderId]
    return row['status']


def the_operators_limit_for_100(ctx):
    resting = asyncio.run(ctx.api.place_standalone_order(
        contract=ctx.contract, action='SELL', quantity=100, order_type='LMT', limit_price=12.0))
    assert resting.is_success(), resting.error
    return ctx.server.placed[-1]


def w1(ctx, status):
    """100 held, the strategy's 40 behind its stop (order 2), the operator's SELL limit for
    all 100 (order 3) whose row reads ``status``."""
    stop, _ = _native_open_with_protection(ctx, quantity=40)
    theirs = the_operators_limit_for_100(ctx)
    ctx.server.inventory -= 40                       # 40 of the account's shares were sold elsewhere
    the_row_reads(ctx, theirs, status)
    return stop, theirs


def strategy_sells(ctx, minute=1):
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=minute)))
    for _pass in range(2):
        ctx.manager.manage_positions()


def operator_closes_the_holding(ctx):
    ctx.manager._operator_close_on_worker(ctx.owner, ctx.contract.conId, 'differential')
    for _pass in range(2):
        ctx.manager.manage_positions()


def operator_sells_directly(ctx, quantity):
    return asyncio.run(ctx.api.place_order_simple(ctx.contract, 'SELL', None, quantity, None, True))


def reached_the_broker(ctx):
    """Every order at the broker after the entry, every cancel the executor asked for, and
    where the close stands."""
    store = IntentStore(ctx.path)
    try:
        closes = store.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
    finally:
        store.journal.close()
    payload = closes[-1]['payload'] if closes else {}
    reason = str(payload.get('deferred_reason') or '')
    position = ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)
    return dict(
        orders=[(t.order.orderId, str(t.order.action), t.order.orderType, float(t.order.totalQuantity),
                 t.orderStatus.status) for t in ctx.server.placed[1:]],
        cancels_asked=list(ctx.cancel_calls),
        close=closes[-1]['status'] if closes else None,
        deferred=None if not reason else ('predicted' if reason.endswith(PREDICTED) else 'by the trader'),
        stop_on_record=position['protective_order_id'] if position else None)


# ---------------------------------------------------------------------------
# The exits
# ---------------------------------------------------------------------------

def the_strategys_close_w1(ctx, status):
    w1(ctx, status)
    strategy_sells(ctx)


def the_strategys_close_after_the_socket_dropped(ctx):
    _stop, theirs = w1(ctx, 'Submitted')
    the_row_reads(ctx, theirs, 'Disconnected')
    assert as_the_executor_reads_it(ctx, theirs) == 'Submitted', "premise: the tracker keeps the broker's last word"
    strategy_sells(ctx)


def the_operators_close_of_the_holding_w1(ctx):
    w1(ctx, 'ValidationError')
    operator_closes_the_holding(ctx)


def the_strategys_close_w3(ctx):
    _stop, theirs = w1(ctx, 'ValidationError')
    theirs.orderStatus.status = 'Cancelled'          # ended at the broker; the tracker is told nothing
    assert as_the_executor_reads_it(ctx, theirs) == 'ValidationError', 'premise: the row is stale'
    strategy_sells(ctx)


def the_strategys_close_beside_a_row_only_the_tracker_remembers(ctx, status):
    """W3 as the review of BUG-151 built it: another owner's SELL limit for all 140 held that
    is no longer at the broker and that nothing reserves for - only the trader's tracker still
    has its row, reading ``status``."""
    _native_open_with_protection(ctx, quantity=40)
    order = Order(orderId=41, clientId=7, permId=7041, action='SELL', totalQuantity=Decimal(140), orderType='LMT',
                  lmtPrice=12.0, account=ctx.server.ib_account, tif='GTC', orderRef='orb_other')
    ctx.server.order_tracker.on_trade(Trade(ctx.contract, order, OrderStatus(
        orderId=41, clientId=7, permId=7041, status=status, filled=Decimal(0), remaining=Decimal(140))))
    assert ctx.server.order_tracker.flush(timeout=1)
    strategy_sells(ctx)


def the_strategys_close_w2(ctx, status):
    stop, _ = _native_open_with_protection(ctx, quantity=40)
    the_row_reads(ctx, stop, status)
    ctx.manager.manage_positions()
    strategy_sells(ctx)


def the_strategys_close_beside_an_order_that_does_not_cover_the_position(ctx):
    _native_open_with_protection(ctx, quantity=40)
    the_row_reads(ctx, the_operators_limit_for_100(ctx), 'ValidationError')      # 100 of the 140 held
    strategy_sells(ctx)


def the_operators_direct_order(ctx, quantity):
    stop, _ = _native_open_with_protection(ctx, quantity=40)
    the_row_reads(ctx, stop, 'ValidationError')
    ctx.direct = operator_sells_directly(ctx, quantity)


def the_corner(ctx, then_close):
    ctx.manager._process_signal(ctx.work(quantity=40))
    opening, = ctx.server.placed
    ctx.fill(opening)
    placed = asyncio.run(ctx.api.place_standalone_order(
        contract=ctx.contract, action='SELL', quantity=40, order_type='STP', aux_price=9.0, order_ref=ctx.owner))
    assert placed.is_success(), placed.error
    the_row_reads(ctx, ctx.server.placed[-1], 'ValidationError')
    for _pass in range(2):
        ctx.manager.manage_positions()
    if then_close:
        strategy_sells(ctx)


EXITS = {
    **{f'strategy-close/W1/{status}': (lambda ctx, status=status: the_strategys_close_w1(ctx, status))
       for status in EVERY_ACTIVE},
    'strategy-close/W1/socket-dropped': the_strategys_close_after_the_socket_dropped,
    'operator-close-of-the-holding/W1/ValidationError': the_operators_close_of_the_holding_w1,
    'strategy-close/W3/ValidationError': the_strategys_close_w3,
    **{f'strategy-close/W3-row-only/{status}':
       (lambda ctx, status=status: the_strategys_close_beside_a_row_only_the_tracker_remembers(ctx, status))
       for status in ('Submitted',) + MARKERS},
    **{f'strategy-close/W2/{status}': (lambda ctx, status=status: the_strategys_close_w2(ctx, status))
       for status in EVERY_ACTIVE + ('Disconnected',)},
    'strategy-close/beside-an-order-for-part/ValidationError':
        the_strategys_close_beside_an_order_that_does_not_cover_the_position,
    'operator-direct/partial-close-30': lambda ctx: the_operators_direct_order(ctx, 30),
    'operator-direct/plain-close-100': lambda ctx: the_operators_direct_order(ctx, 100),
    'operator-direct/crossing-150': lambda ctx: the_operators_direct_order(ctx, 150),
    'corner/management': lambda ctx: the_corner(ctx, then_close=False),
    'corner/then-the-strategy-closes': lambda ctx: the_corner(ctx, then_close=True),
}


# ---------------------------------------------------------------------------
# What reaches the broker, on the tree before and on the tree with the unit
# ---------------------------------------------------------------------------

STOP, THEIRS = 2, 3


def _predicted_and_the_stop_stays(theirs):
    return dict(orders=[(STOP, 'SELL', 'STP', 40.0, 'Submitted'), *theirs], cancels_asked=[], close='WAITING',
                deferred='predicted', stop_on_record=STOP)


def _stop_cancelled_and_the_trader_defers(theirs):
    return dict(orders=[(STOP, 'SELL', 'STP', 40.0, 'Cancelled'), *theirs], cancels_asked=[STOP], close='WAITING',
                deferred='by the trader', stop_on_record=None)


def _sold(*between):
    last = STOP + len(between) + 1
    return dict(orders=[(STOP, 'SELL', 'STP', 40.0, 'Cancelled'), *between, (last, 'SELL', 'MKT', 40.0, 'Submitted')],
                cancels_asked=[STOP], close='WORKING', deferred=None, stop_on_record=None)


def _same(cell):
    return dict(before=cell, now=cell)


def _limit(status):
    return [(THEIRS, 'SELL', 'LMT', 100.0, status)]


def _direct(quantity):
    return _same(dict(orders=[(STOP, 'SELL', 'STP', 40.0, 'ValidationError'), (3, 'SELL', 'MKT', quantity, 'Submitted')],
                      cancels_asked=[], close=None, deferred=None, stop_on_record=STOP))


EXPECTED = {
    # W1: identical for the five statuses both lists always had ...
    **{f'strategy-close/W1/{status}': _same(_predicted_and_the_stop_stays(_limit(status)))
       for status in ALWAYS_LISTED},
    # ... and THE difference for the two they lacked.
    **{f'strategy-close/W1/{status}': dict(before=_stop_cancelled_and_the_trader_defers(_limit(status)),
                                          now=_predicted_and_the_stop_stays(_limit(status)))
       for status in MARKERS},
    'strategy-close/W1/socket-dropped': _same(_predicted_and_the_stop_stays(_limit('Disconnected'))),
    'operator-close-of-the-holding/W1/ValidationError': dict(
        before=_stop_cancelled_and_the_trader_defers(_limit('ValidationError')),
        now=_predicted_and_the_stop_stays(_limit('ValidationError'))),
    # W3, the order placed through this trader: no exit is sent on either tree (the trader
    # still holds the shares for an order it was never told has ended); the tree before
    # gives up the strategy's stop for the attempt.
    'strategy-close/W3/ValidationError': dict(before=_stop_cancelled_and_the_trader_defers(_limit('Cancelled')),
                                              now=_predicted_and_the_stop_stays(_limit('Cancelled'))),
    # W3, a row only the tracker remembers: a row reading Submitted withholds the close on
    # both trees; one reading a marker let it out before and withholds it now.
    'strategy-close/W3-row-only/Submitted': _same(_predicted_and_the_stop_stays([])),
    **{f'strategy-close/W3-row-only/{status}': dict(before=_sold(), now=_predicted_and_the_stop_stays([]))
       for status in MARKERS},
    **{f'strategy-close/W2/{status}': _same(_sold()) for status in EVERY_ACTIVE + ('Disconnected',)},
    'strategy-close/beside-an-order-for-part/ValidationError': _same(_sold(_limit('ValidationError')[0])),
    'operator-direct/partial-close-30': _direct(30.0),
    'operator-direct/plain-close-100': _direct(100.0),
    'operator-direct/crossing-150': _direct(100.0),                     # the reduction half
    'corner/management': dict(
        before=dict(orders=[(2, 'SELL', 'STP', 40.0, 'ValidationError'), (3, 'SELL', 'STP', 40.0, 'Submitted')],
                    cancels_asked=[], close=None, deferred=None, stop_on_record=3),
        now=dict(orders=[(2, 'SELL', 'STP', 40.0, 'ValidationError')],
                 cancels_asked=[], close=None, deferred=None, stop_on_record=2)),
    'corner/then-the-strategy-closes': dict(
        before=dict(orders=[(2, 'SELL', 'STP', 40.0, 'ValidationError'), (3, 'SELL', 'STP', 40.0, 'Cancelled'),
                            (4, 'SELL', 'MKT', 40.0, 'Submitted')],
                    cancels_asked=[3], close='WORKING', deferred=None, stop_on_record=None),
        now=dict(orders=[(2, 'SELL', 'STP', 40.0, 'Cancelled'), (3, 'SELL', 'MKT', 40.0, 'Submitted')],
                 cancels_asked=[2], close='WORKING', deferred=None, stop_on_record=None)),
}

# The cells that differ between the trees, and nothing else may.
DIFFERS = {name for name, cell in EXPECTED.items() if cell['before'] != cell['now']}


def _exits_sent(cell):
    return [order[1:4] for order in cell['orders'] if order[2] == 'MKT']


def test_every_exit_has_a_statement_for_both_trees_and_the_differences_are_the_ones_the_answer_accepts():
    assert set(EXPECTED) == set(EXITS)
    assert DIFFERS == {
        'strategy-close/W1/ValidationError', 'strategy-close/W1/ApiUpdate',
        'operator-close-of-the-holding/W1/ValidationError',
        'strategy-close/W3/ValidationError',
        'strategy-close/W3-row-only/ValidationError', 'strategy-close/W3-row-only/ApiUpdate',
        'corner/management', 'corner/then-the-strategy-closes'}
    # An exit the tree before SENT and the tree with the unit withholds: W3's row-only shape
    # and no other cell.
    assert {name for name in DIFFERS
            if _exits_sent(EXPECTED[name]['before']) and not _exits_sent(EXPECTED[name]['now'])} == {
        'strategy-close/W3-row-only/ValidationError', 'strategy-close/W3-row-only/ApiUpdate'}
    for name, cell in EXPECTED.items():
        # No exit is sent now that was not sent before ...
        assert _exits_sent(cell['before']) or not _exits_sent(cell['now']), name
        # ... and where both trees send it, it is the same order: never cut, never resized.
        if _exits_sent(cell['before']) and _exits_sent(cell['now']):
            assert _exits_sent(cell['before']) == _exits_sent(cell['now']), name


@pytest.mark.parametrize('exit_', list(EXITS))
def test_what_reaches_the_broker(native_protection_owner, exit_):
    ctx = native_protection_owner
    EXITS[exit_](ctx)
    assert reached_the_broker(ctx) == EXPECTED[exit_][TREE]
    direct = getattr(ctx, 'direct', None)
    if direct is not None:
        assert direct.is_success(), direct.error


# ---------------------------------------------------------------------------
# W3's release (decision 1; area A's D05 and D06, on both trees)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('status', EVERY_ACTIVE)
def test_a_row_the_operator_released_predicts_nothing_whatever_it_reads(status):
    row = {'orderId': 41, 'clientId': 7, 'conId': 100, 'action': 'SELL', 'orderType': 'LMT', 'orderRef': 'orb_other',
           'totalQuantity': 140.0, 'filled': 0.0, 'status': status, 'brokerStatus': status,
           'observedSinceReplay': False, 'operatorReleased': True}
    assert AutoExecutor._foreign_reservation_covering(None, 'orb_x', 100, 140.0, [row], 7) is None
    if TREE == 'now' or status in ALWAYS_LISTED:
        held = dict(row, operatorReleased=False)
        assert AutoExecutor._foreign_reservation_covering(None, 'orb_x', 100, 140.0, [held], 7) is not None
