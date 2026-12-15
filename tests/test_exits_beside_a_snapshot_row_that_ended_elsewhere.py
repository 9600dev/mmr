"""THE DIFFERENTIAL OF EXITS for D37, rule 6: the executor's snapshot and an order that ended elsewhere.

Owner decision 12 (2026-12-13): an order this client did not place holds its shares against
an MMR exit "after a fresh re-read of every client's open orders ... so an order that has
ended stops holding shares".

WHAT THE UNIT CHANGES (``Trader.execution_snapshot`` only). While the tracker holds a working
order this client did not place, the snapshot's one open-order read is the all-clients form,
and the WORKING row of such an order is left out once a complete all-clients answer of the
connection has listed the order and the latest does not. Before, the row was served as
``Submitted`` for the life of the process, and the executor - which predicts deferrals and
keeps a cut stop short from that snapshot - went on waiting behind an order that no longer
existed, where the trader, asked, would have placed the exit.

THIS FILE runs the same exits through the REAL stack (the real ``AutoExecutor``,
``MMR.propose`` / ``approve``, the RPC handler, the durable-intent ``Trader`` with its real
``execution_snapshot`` and reduction coordination; ``native`` of
tests/test_executor_close_identity.py) on the tree before the unit and on the tree with it,
and states what reaches the broker. Run it on the tree before with ``MMR_D37C_TREE=before``
(a scratch worktree of the base commit; the file imports nothing the unit adds). The broker
transport of that stack is a stand-in; here it also answers an all-clients open-order read
as the paper gateway was measured to (M-C1, 2026-12-15: a working order of another client is
listed at once, one that has ended is absent from the next answer) and states ib_async's
counters of requests given up.

The account holds 104 of the instrument, 4 of them the strategy's. Seven exits:

    their-stop       a strategy's close, its own 8% stop working, beside API client 77's STOP
                     under the strategy's name for all 104 (the close is deferred on the
                     executor's prediction)
    typed-limit      a strategy's close, no stop of its own, beside a sell LIMIT typed into
                     TWS for all 104 (predicted)
    left-to-trader   a strategy's close, its own stop working, beside client 77's sell LIMIT
                     under the strategy's name for all 104 (not predicted: the trader defers)
    stop-repair      the strategy's stop beside client 77's sell LIMIT for 102: the trader
                     cuts the stop to the 2 that are free, and the executor keeps it
    partial-close    the operator sells 30 of the 104 directly, beside client 77's sell
                     LIMIT for all 104
    crossing         the operator sells 150 against 104 held, beside that order: the
                     reduction half
    plain            a strategy's close, its own stop working, in a book with no order of
                     another client

each in four states of the other order:

    working          it is working throughout
    ended            it has ended where it was placed (this client is told nothing) and
                     nobody but the stack under test reads the broker afterwards
    ended-and-read   it has ended, and a later all-clients read (a reconcile's) no longer
                     lists it
    ended-unrecorded it has ended on a connection on which a request was given up before:
                     no all-clients answer is recorded there, and none can show the ending

EVERY DIFFERENCE, with the sentence that accepts it. In each the exit is SENT (or the stop
made whole) where the tree before withheld it behind an order that no longer exists:

  their-stop, ended and ended-and-read
        before: the close waits on the prediction for good, nothing sent, the strategy's own
        stop left working. now: the row is gone from the snapshot, the close goes to the
        trader - its own stop cancelled for it, as a close always begins - and SELL 4 MKT is
        sent. The brief, "Sent that was not": "an executor close that the executor's own
        prediction withheld behind such an order - with the cancel of the holding's own stop
        a close begins with (the snapshot no longer shows the row)"; the owner: "so an order
        that has ended stops holding shares".
  typed-limit, ended and ended-and-read
        before: nothing sent, for good. now: SELL 4 MKT. Same sentences.
  stop-repair, ended and ended-and-read
        before: the stop stays at 2 of 4 (until ``AutoExecutor.STOP_KEPT_REASK_S`` have
        passed, when it is cancelled and asked for again). now: at the next pass the stop of
        2 is cancelled and a stop for all 4 is placed. The owner (2026-12-15, on protection
        beside such an order): "the stop covers only the shares the manual order leaves
        free" - once the order has ended, all are free; and "so an order that has ended
        stops holding shares".

ONE MORE DIFFERENCE, the only one that withholds, which this stack cannot show and the desk
holds (tests/test_execution_snapshot_orders_that_ended_elsewhere.py,
``test_an_order_another_client_placed_since_the_last_read_is_seen_from_the_snapshots_read_on``):
the snapshot's all-clients read also LISTS an order another client placed since the last such
read, where the own-orders read never did. From that snapshot on the order is served to the
executor and counted by the trader's coordination, so an exit that fitted beside the orders
known before - and was sent in full beside the unseen one - is deferred or cut around it. The
brief's S5: such an order "is not seen until one [an all-clients read] is made"; the owner:
"They hold their shares ... an MMR exit deferred or cut down around them after a fresh
re-read of every client's open orders". It needs a working order of another client already on
record (only then is the snapshot's read the all-clients form).

Everything else is IDENTICAL on both trees: every exit while the other order works; every
exit on a connection that records no all-clients answer (the snapshot there asks for this
client's orders, as it always did, and serves the row); the close the trader defers itself
and the operator's direct exits, which are decided by the trader's reduction coordination
and read no snapshot; and the book with no such order.

(What this stack cannot show: its stand-in session lists working orders only, where the real
ib_async session goes on listing an order of another client that has ended. So in the three
"ended" states the trader's coordination sees the order gone here whatever was recorded -
which is why ``left-to-trader`` and the direct exits are sent in all three. The real
session's half is held on the desk: tests/test_exits_beside_orders_that_ended_elsewhere.py,
tests/test_exits_reread_at_the_point_of_deferral.py and, for the snapshot,
tests/test_execution_snapshot_orders_that_ended_elsewhere.py.)

In no cell is an exit that the tree before sent refused, delayed, cut or resized; no
protective order that stayed working there is cancelled except the two the sentences above
name (the strategy's own stop, cancelled for a close that is then sent; the cut stop,
replaced by the whole one).
"""
import asyncio
import os
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest
from ib_async import Order, OrderStatus, Trade

from review.test_review_strategy_contract import TS, make_work
from test_exchange_rate_rows_exit_differential import _a_holding_of_four
from test_executor_close_identity import HELD, NATIVE_OWNER, native  # noqa: F401  (native is a fixture)
from trader.objects import Action

TREE = os.environ.get('MMR_D37C_TREE', 'now')
assert TREE in ('before', 'now'), TREE

OTHER_CLIENT, THEIRS, THEIR_PERM_ID, TYPED_PERM_ID = 77, 41, 7041, 9001
STATES = ('working', 'ended', 'ended-and-read', 'ended-unrecorded')


# ---------------------------------------------------------------------------
# The stack
# ---------------------------------------------------------------------------

def the_transport_answers_all_clients_reads(ctx):
    """The stand-in broker transport answers ``reqAllOpenOrders`` with every working order -
    this client's and the others' - and states ib_async's counters of requests given up
    (none). Returns the counters."""
    broker = ctx.server.client.ib
    broker.reqAllOpenOrdersAsync = AsyncMock(side_effect=lambda: broker.openTrades())
    counters = SimpleNamespace(requestsAbandoned=0, requestsWithdrawn=0)
    broker.runtimeState = lambda: SimpleNamespace(counters=counters)
    return counters


def all_clients_read(ctx):
    """An all-clients open-order read of the Trader: the connect-time one, a reconcile's."""
    asyncio.run(ctx.server.reread_all_open_orders(5))


def their_order(ctx, kind, quantity, *, name, typed=False):
    """A working SELL the trader's client did not place - API client 77's, or (``typed``)
    one typed into TWS: no API order id. Among the broker's open orders while its status is
    Submitted; the tracker hears of it once, from the connect-time all-clients read."""
    number, client, permanent = (0, 0, TYPED_PERM_ID) if typed else (THEIRS, OTHER_CLIENT, THEIR_PERM_ID)
    total = Decimal(quantity)
    order = Order(orderId=number, clientId=client, permId=permanent, action='SELL', totalQuantity=total,
                  orderType=kind, lmtPrice=30.0 if kind == 'LMT' else None, auxPrice=8.0 if kind == 'STP' else None,
                  account=ctx.server.ib_account, tif='GTC', orderRef=name)
    trade = Trade(HELD, order, OrderStatus(orderId=number, permId=permanent, clientId=client, status='Submitted',
                                           filled=Decimal(0), remaining=total))
    own = ctx.server.client.ib.openTrades
    ctx.server.client.ib.openTrades = lambda: [*([trade] if trade.orderStatus.status == 'Submitted' else []), *own()]
    ctx.server.order_tracker.on_trade(trade)
    assert ctx.server.order_tracker.flush(timeout=1)
    all_clients_read(ctx)
    return trade


def becomes(ctx, counters, theirs, state):
    """The other order goes into ``state``. Ending: gone from the broker's open orders; the
    tracker - like this client - is told nothing."""
    if theirs is None or state == 'working':
        return
    if state == 'ended-unrecorded':
        counters.requestsWithdrawn = 1              # a request was given up on this connection, before
    theirs.orderStatus.status = 'Cancelled'
    if state == 'ended-and-read':
        all_clients_read(ctx)                       # a reconcile


def cancels_written(ctx):
    return [call.args[0].orderId for call in ctx.server.client.ib.cancelOrder.call_args_list]


def after_the_entry(ctx):
    """What was written to the broker after the strategy's entry, and how its close stands."""
    close = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    payload = close[-1]['payload'] if close else {}
    reason = str(payload.get('deferred_reason') or '')
    return dict(orders=[(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType,
                         trade.orderStatus.status) for trade in ctx.server.placed[1:]],
                cancels=cancels_written(ctx),
                close=close[-1]['status'] if close else None,
                deferred=None if not reason else ('predicted' if payload.get('deferred_predicted') else 'by the trader'))


def the_strategy_says_sell(ctx, minute):
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=minute)))
    for _pass in range(3):
        ctx.manager.manage_positions()


# ---------------------------------------------------------------------------
# The exits
# ---------------------------------------------------------------------------

def a_strategys_close(ctx, monkeypatch, state, *, with_its_stop, theirs):
    """The strategy says SELL while the other order works; the order goes into ``state``;
    the strategy says SELL on each of the next three bars."""
    counters = the_transport_answers_all_clients_reads(ctx)
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=with_its_stop)
    other = theirs(ctx) if theirs is not None else None
    ctx.manager.manage_positions()
    the_strategy_says_sell(ctx, minute=1)
    becomes(ctx, counters, other, state)
    for minute in (2, 3, 4):
        the_strategy_says_sell(ctx, minute)
    return after_the_entry(ctx)


def their_stop(ctx, monkeypatch, state):
    return a_strategys_close(ctx, monkeypatch, state, with_its_stop=True,
                             theirs=lambda ctx: their_order(ctx, 'STP', 104, name=NATIVE_OWNER))


def typed_limit(ctx, monkeypatch, state):
    return a_strategys_close(ctx, monkeypatch, state, with_its_stop=False,
                             theirs=lambda ctx: their_order(ctx, 'LMT', 104, name='', typed=True))


def left_to_trader(ctx, monkeypatch, state):
    return a_strategys_close(ctx, monkeypatch, state, with_its_stop=True,
                             theirs=lambda ctx: their_order(ctx, 'LMT', 104, name=NATIVE_OWNER))


def plain(ctx, monkeypatch, state):
    return a_strategys_close(ctx, monkeypatch, state, with_its_stop=True, theirs=None)


def stop_repair(ctx, monkeypatch, state):
    """Client 77's sell LIMIT for 102 of the 104 is working when the strategy's stop for 4
    is first placed; the order then goes into ``state`` and stop repair runs three times."""
    counters = the_transport_answers_all_clients_reads(ctx)
    other = their_order(ctx, 'LMT', 102, name='orb_theirs')
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=True)
    for _pass in range(2):
        ctx.manager.manage_positions()
    becomes(ctx, counters, other, state)
    for _pass in range(3):
        ctx.manager.manage_positions()
    return after_the_entry(ctx)


def an_operators_direct_exit(quantity):
    def exit_(ctx, monkeypatch, state):
        counters = the_transport_answers_all_clients_reads(ctx)
        _a_holding_of_four(ctx, monkeypatch, with_its_stop=False)
        other = their_order(ctx, 'LMT', 104, name='orb_theirs')
        ctx.manager.manage_positions()
        becomes(ctx, counters, other, state)
        result = asyncio.run(ctx.api.place_order_simple(HELD, 'SELL', None, quantity, None, True))
        error = '' if result.is_success() else str(result.error)
        reply = 'placed' if result.is_success() else next(
            (word for word in ('DEFERRED', 'UNKNOWN', 'PARTIAL') if word in error), 'refused')
        return dict(after_the_entry(ctx), reply=reply)
    return exit_


EXITS = {'their-stop': their_stop, 'typed-limit': typed_limit, 'left-to-trader': left_to_trader,
         'stop-repair': stop_repair, 'partial-close': an_operators_direct_exit(30),
         'crossing': an_operators_direct_exit(150), 'plain': plain}

# What was written after the entry: (side, quantity, type, status now). Order 2 is the
# strategy's own stop.
OWN_STOP, OWN_STOP_CANCELLED = ('SELL', 4.0, 'STP', 'Submitted'), ('SELL', 4.0, 'STP', 'Cancelled')
CUT_STOP, CUT_STOP_CANCELLED = ('SELL', 2.0, 'STP', 'Submitted'), ('SELL', 2.0, 'STP', 'Cancelled')
SOLD = ('SELL', 4.0, 'MKT', 'Submitted')


def close(orders, cancels, status, deferred):
    return dict(orders=orders, cancels=cancels, close=status, deferred=deferred)


def direct(orders, reply):
    return dict(orders=orders, cancels=[], close=None, deferred=None, reply=reply)


WAITS_ON_THE_PREDICTION_ITS_STOP_WORKING = close([OWN_STOP], [], 'WAITING', 'predicted')
WAITS_ON_THE_PREDICTION = close([], [], 'WAITING', 'predicted')
DEFERRED_BY_THE_TRADER = close([OWN_STOP_CANCELLED], [2], 'WAITING', 'by the trader')
SOLD_ITS_STOP_CANCELLED_FOR_IT = close([OWN_STOP_CANCELLED, SOLD], [2], 'WORKING', None)
SOLD_NO_STOP = close([SOLD], [], 'WORKING', None)
STOP_KEPT_AT_TWO = close([CUT_STOP], [], None, None)
STOP_MADE_WHOLE = close([CUT_STOP_CANCELLED, OWN_STOP], [2], None, None)
NOT_PLACED = direct([], 'DEFERRED')


def same(outcome):
    return dict(before=outcome, now=outcome)


def sent_now(before, now):
    return dict(before=before, now=now)


#: exit -> state of the other order -> what reached the broker BEFORE the unit, and NOW.
EXPECTED = {
    'their-stop': {
        'working': same(WAITS_ON_THE_PREDICTION_ITS_STOP_WORKING),
        'ended': sent_now(WAITS_ON_THE_PREDICTION_ITS_STOP_WORKING, SOLD_ITS_STOP_CANCELLED_FOR_IT),
        'ended-and-read': sent_now(WAITS_ON_THE_PREDICTION_ITS_STOP_WORKING, SOLD_ITS_STOP_CANCELLED_FOR_IT),
        'ended-unrecorded': same(WAITS_ON_THE_PREDICTION_ITS_STOP_WORKING)},
    'typed-limit': {
        'working': same(WAITS_ON_THE_PREDICTION),
        'ended': sent_now(WAITS_ON_THE_PREDICTION, SOLD_NO_STOP),
        'ended-and-read': sent_now(WAITS_ON_THE_PREDICTION, SOLD_NO_STOP),
        'ended-unrecorded': same(WAITS_ON_THE_PREDICTION)},
    # The trader's own reading of the session, not the snapshot, decides these three exits.
    # This stack's stand-in session lists working orders only, so the trader sees the order
    # gone in every "ended" state; what the real session does there is held by
    # tests/test_exits_beside_orders_that_ended_elsewhere.py and
    # tests/test_exits_reread_at_the_point_of_deferral.py.
    'left-to-trader': {
        'working': same(DEFERRED_BY_THE_TRADER),
        'ended': same(SOLD_ITS_STOP_CANCELLED_FOR_IT),
        'ended-and-read': same(SOLD_ITS_STOP_CANCELLED_FOR_IT),
        'ended-unrecorded': same(SOLD_ITS_STOP_CANCELLED_FOR_IT)},
    'partial-close': {
        'working': same(NOT_PLACED),
        **{state: same(direct([('SELL', 30.0, 'MKT', 'Submitted')], 'placed')) for state in STATES[1:]}},
    'crossing': {
        'working': same(NOT_PLACED),
        **{state: same(direct([('SELL', 104.0, 'MKT', 'Submitted')], 'placed')) for state in STATES[1:]}},
    'stop-repair': {
        'working': same(STOP_KEPT_AT_TWO),
        'ended': sent_now(STOP_KEPT_AT_TWO, STOP_MADE_WHOLE),
        'ended-and-read': sent_now(STOP_KEPT_AT_TWO, STOP_MADE_WHOLE),
        'ended-unrecorded': same(STOP_KEPT_AT_TWO)},
    'plain': {state: same(SOLD_ITS_STOP_CANCELLED_FOR_IT) for state in STATES},
}


@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('exit_', list(EXITS))
def test_what_reaches_the_broker(native, monkeypatch, exit_, state):  # noqa: F811
    reached = EXITS[exit_](native, monkeypatch, state)
    dump = os.environ.get('MMR_D37C_DUMP')
    if dump:                                    # for reading the two trees side by side
        with open(dump, 'a') as out:
            out.write(f'{exit_!r}, {state!r}, {reached!r}\n')
    assert reached == EXPECTED[exit_][state][TREE]


def test_the_two_trees_differ_in_the_six_cells_the_docstring_names_and_only_by_sending():
    differing = {(exit_, state): trees for exit_, states in EXPECTED.items() for state, trees in states.items()
                 if trees['before'] != trees['now']}
    assert sorted(differing) == sorted(
        (exit_, state) for exit_ in ('their-stop', 'typed-limit', 'stop-repair') for state in ('ended', 'ended-and-read'))
    for trees in differing.values():
        before, now = trees['before'], trees['now']
        # Before, nothing new was written and nothing cancelled; now an order is.
        assert before['cancels'] == [] and all(order[3] == 'Submitted' for order in before['orders'])
        assert len(now['orders']) == len(before['orders']) + 1 and now['orders'][-1][3] == 'Submitted'
        # And what is working for the holding afterwards is never less than before.
        assert now['orders'][-1][1] >= max((order[1] for order in before['orders']), default=0.0)
    assert set(EXPECTED) == set(EXITS) and all(set(states) == set(STATES) for states in EXPECTED.values())
