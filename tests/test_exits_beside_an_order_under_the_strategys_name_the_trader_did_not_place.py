"""THE DIFFERENTIAL OF EXITS for fix unit D40: the executor recognises a foreign order by who placed it.

Owner decision 12 (2026-12-13, decisions 3 + 13b), the question as put: "the executor
recognises a foreign order by client, not by owner name"; and of such orders: "They hold their
shares: never cancelled by MMR; an MMR exit deferred or cut down around them".

WHAT THE UNIT CHANGES (trader/strategy/auto_executor.py only). A row of the trader's snapshot
that carries the strategy's name used to be the strategy's own whoever placed it. Another API
client's stop under that name (or one typed into TWS) was adopted as the holding's protection;
the trader never cancels an order its client did not place, so a close that first asked for
that cancel waited on it for good (BUG-11, the executor's half). Now such a row is FOREIGN: it
is not adopted, no cancel is asked for it, and the close is deferred on the executor's own
prediction while that order covers the whole position and otherwise goes to the trader, which
cuts it around the order (D38).

NOT every order under the strategy's name that another client placed is foreign for that
PREDICTION: only a STOP is - the order that used to be adopted, behind which no close ever
left. A sell LIMIT another client placed under that name was never adopted and never
predicted behind: the close goes to the trader, which defers it while the order works and,
asked again, places it once the order has ended (the trader reads every client's open orders
anew; the snapshot a prediction is made from goes on listing such an order after it has
ended - D37 rule 6 is not built). That close is as it was: ``ends`` below.

THIS FILE runs the same twelve exits on the tree before the unit and on the tree with it and
states what reaches the broker. Run it on the tree before with ``MMR_D40_TREE=before`` (a
scratch worktree of the base commit; the file imports nothing the unit adds).

  through the REAL stack (the real AutoExecutor, ``MMR.propose`` / ``approve``, the RPC
  handler, the durable-intent ``Trader``, coordination; tests/test_executor_close_identity.py
  ``native``) - the account holds 104 of the instrument, 4 of them the strategy's:

    plain            a strategy's close in a book with no order the trader did not place
    whole            ... beside client 77's stop UNDER THE STRATEGY'S NAME for all 104
    part             ... beside client 77's stop under the strategy's name for 4
    manual           ... beside an order typed into TWS for all 104
    partial-close    the operator sells 30 of the 104 directly, beside client 77's stop for 4
    crossing         the operator sells 150 against 104 held, beside client 77's stop for 4:
                     the reduction half
    ends             a strategy's close, its own 8% stop working, beside an order for all 104
                     UNDER THE STRATEGY'S NAME that then ENDS where it was placed - gone from
                     the open orders, the trader's client told nothing, so the trader's
                     snapshot still lists it as Submitted: client 77's sell LIMIT, a sell
                     limit typed into TWS, client 77's STOP

  through the real AutoExecutor over the model broker (tests/executor_model_broker.py) with
  the trader as it is since D38 modelled on top (its snapshot states its client id, it cuts
  or defers what is asked beside an order its client did not place, and it refuses to cancel
  one) - 140 held by the strategy, its own stop for 140 working, client 77's stop under the
  strategy's name for 40:

    beside-own-stop  a strategy's close
    operator         the operator's close of the strategy's holding
    restart          a strategy's close after the service restarted

EVERY DIFFERENCE, with the sentence of the brief (remediation_plan_stage_d.md, D40, "Exits and
protective orders", G1) that accepts it:

  whole            before: the executor adopts client 77's order as the holding's stop; the
                   close waits behind it (here: its ownership cannot be proved, so the close
                   does not even ask for its cancel; in the model below it asks and is
                   refused) - nothing sent, on every pass. now: the order is not adopted; the
                   close is DEFERRED on the executor's prediction and names the order and the
                   client - nothing sent. "Today it is adopted as the holding's protection and
                   a close can never complete (its cancel is refused). After: it is foreign -
                   the close is deferred on the prediction while it covers the whole holding".
  part             before: the same wait - nothing sent. now: SELL 4 MKT is sent. "...and
                   otherwise proceeds and is cut around it by the trader".
  beside-own-stop, operator, restart
                   before: stop repair had cancelled the strategy's OWN stop (it read 180
                   covered for 140 held) and went on asking for the cancel of client 77's; the
                   close waits on that cancel - nothing sent, the holding with no stop of its
                   own. now: the strategy's own stop stays until the close cancels it; the
                   close is sent and the trader cuts it to the 100 that are free; the rest
                   waits, deferred, behind client 77's order. Same sentence, and "No longer
                   sent: the executor's cancel request for such an order".
  manual           the same on both trees but for the words: the deferral names the order as
                   the trader does, ``manual order (permId <p>; owner <name>)``, where it
                   said ``0 (owner <name>)``. "G2 ... only the wording changes".
  plain, partial-close, crossing
                   identical. "G4, every book without such orders: identical"; the direct
                   orders do not pass through the executor.
  ends             the two sell LIMITs: IDENTICAL on both trees. While the order works the
                   close is deferred by the TRADER (the strategy's own stop cancelled for the
                   attempt); once it has ended, the close asked again, SELL 4 MKT is sent.
                   (Predicted behind such an order, that close waited for good on the row the
                   snapshot still lists: the review of this unit found it, and the part of the
                   brief's rule 2 that predicts behind a non-stop order under the strategy's
                   name is handed back with D37.)
                   client 77's STOP: nothing is sent on either tree, while it works or after
                   it has ended - before, the order is adopted and the close waits on it;
                   now it waits on the prediction, the strategy's own stop left working. No
                   close that the tree before sent is withheld. Sentence as for ``whole``.

In no cell is an exit that the tree before sent refused, delayed, cut or resized, and no
protective order that stayed working there is cancelled.
"""
import asyncio
import os
from decimal import Decimal

import pandas as pd
import pytest
from ib_async import Order, OrderStatus, Trade

from executor_model_broker import Reply
from review.test_review_strategy_contract import TS, make_work
from test_executor_beside_manual_orders import manual
from test_executor_close_identity import (  # noqa: F401  (native is a fixture)
    HELD, NATIVE_OWNER, _native_holding_of_four, native)
from test_executor_keeps_a_stop_cut_around_an_order_not_ours import (
    CONID, OTHER_CLIENT, TRADER, trader_cuts_stops_around_orders_not_ours)
from test_executor_unpriceable_stop import OWNER, executor_under, open_holding
from trader.objects import Action

TREE = os.environ.get('MMR_D40_TREE', 'now')
assert TREE in ('before', 'now'), TREE

THEIRS, THEIR_PERM_ID, TYPED_PERM_ID = 41, 7041, 9001


# ---------------------------------------------------------------------------
# The real stack
# ---------------------------------------------------------------------------

def another_clients_stop(ctx, quantity, name=NATIVE_OWNER):
    """A working SELL stop that API client 77 placed, under ``name``: in the session's open
    orders (what coordination reads) and reported to the lifecycle tracker (what the
    executor's snapshot is built from)."""
    total = Decimal(str(quantity))
    order = Order(orderId=THEIRS, clientId=OTHER_CLIENT, permId=THEIR_PERM_ID, action='SELL', totalQuantity=total,
                  orderType='STP', auxPrice=8.0, account=ctx.server.ib_account, tif='GTC', orderRef=name)
    trade = Trade(HELD, order, OrderStatus(orderId=THEIRS, permId=THEIR_PERM_ID, clientId=OTHER_CLIENT,
                                           status='Submitted', filled=Decimal(0), remaining=total))
    own = ctx.server.client.ib.openTrades
    ctx.server.client.ib.openTrades = lambda: [trade, *own()]
    reported(ctx, trade)
    return trade


def reported(ctx, trade):
    ctx.server.order_tracker.on_trade(trade)
    assert ctx.server.order_tracker.flush(timeout=1)


def cancels_reach_the_trader(ctx):
    """The executor's cancel requests go to the real RPC handler; each is recorded."""
    asked = []

    def cancel_order(order_id):
        asked.append(int(order_id))
        return ctx.api.cancel_order(order_id)

    ctx.sdk._client.rpc().cancel_order = cancel_order
    return asked


def the_strategy_closes(ctx):
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=1)))
    ctx.manager.manage_positions()


def the_operator_sells(ctx, quantity):
    return asyncio.run(ctx.api.place_order_simple(HELD, 'SELL', None, quantity, None, True))


def what_reached_the_broker(ctx, asked):
    close = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    payload = close[-1]['payload'] if close else {}
    reason = str(payload.get('deferred_reason') or '')
    return dict(
        sold=[(trade.order.orderType, float(trade.order.totalQuantity))
              for trade in ctx.server.placed if trade.order.action == 'SELL'],
        cancels_asked=sorted(set(asked)),
        cancels_written=[call.args[0].orderId for call in ctx.server.client.ib.cancelOrder.call_args_list],
        close=close[-1]['status'] if close else None,
        deferred=None if not reason else ('predicted' if payload.get('deferred_predicted') else 'by the trader'),
        names=reason[reason.find('['):reason.find(']') + 1])


NOTHING_SENT_WAITING_BEHIND_THEIR_ORDER = dict(sold=[], cancels_asked=[], cancels_written=[], close='WAITING',
                                               deferred=None, names='')

REAL = {
    'plain': dict(
        before=dict(sold=[('MKT', 4.0)], cancels_asked=[], cancels_written=[], close='WORKING', deferred=None,
                    names=''),
        now=dict(sold=[('MKT', 4.0)], cancels_asked=[], cancels_written=[], close='WORKING', deferred=None,
                 names='')),
    'whole': dict(
        before=NOTHING_SENT_WAITING_BEHIND_THEIR_ORDER,
        now=dict(sold=[], cancels_asked=[], cancels_written=[], close='WAITING', deferred='predicted',
                 names=f'[{THEIRS} (owner {NATIVE_OWNER}) placed by API client {OTHER_CLIENT}]')),
    'part': dict(
        before=NOTHING_SENT_WAITING_BEHIND_THEIR_ORDER,
        now=dict(sold=[('MKT', 4.0)], cancels_asked=[], cancels_written=[], close='WORKING', deferred=None,
                 names='')),
    'manual': dict(
        before=dict(sold=[], cancels_asked=[], cancels_written=[], close='WAITING', deferred='predicted',
                    names='[0 (owner order)]'),
        now=dict(sold=[], cancels_asked=[], cancels_written=[], close='WAITING', deferred='predicted',
                 names=f'[manual order (permId {TYPED_PERM_ID}; owner order)]')),
}


@pytest.mark.parametrize('book', list(REAL))
def test_a_strategys_close_through_the_real_stack(native, book):
    ctx = native
    asked = cancels_reach_the_trader(ctx)
    _native_holding_of_four(ctx)
    if book == 'whole':
        another_clients_stop(ctx, 104)
    elif book == 'part':
        another_clients_stop(ctx, 4)
    elif book == 'manual':
        reported(ctx, manual(ctx, 'SELL', 104, TYPED_PERM_ID, 'LMT'))
    ctx.manager.manage_positions()

    the_strategy_closes(ctx)

    assert what_reached_the_broker(ctx, asked) == REAL[book][TREE]


def an_order_under_the_strategys_name_that_can_end(ctx, kind, typed):
    """A working SELL for all 104 under the strategy's name that the trader's client did not
    place - API client 77's, or (``typed``) one typed into TWS: no API order id. It is among
    the session's open orders while its status is Submitted, and reported to the tracker
    once."""
    number, client, permanent = (0, 0, TYPED_PERM_ID) if typed else (THEIRS, OTHER_CLIENT, THEIR_PERM_ID)
    total = Decimal(104)
    order = Order(orderId=number, clientId=client, permId=permanent, action='SELL', totalQuantity=total,
                  orderType=kind, lmtPrice=30.0 if kind == 'LMT' else None, auxPrice=8.0 if kind == 'STP' else None,
                  account=ctx.server.ib_account, tif='GTC', orderRef=NATIVE_OWNER)
    trade = Trade(HELD, order, OrderStatus(orderId=number, permId=permanent, clientId=client, status='Submitted',
                                           filled=Decimal(0), remaining=total))
    own = ctx.server.client.ib.openTrades
    ctx.server.client.ib.openTrades = lambda: [*([trade] if trade.orderStatus.status == 'Submitted' else []), *own()]
    reported(ctx, trade)
    return trade


def the_strategy_says_sell(ctx, minute):
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, action=Action.SELL,
                                          bar_ts=TS + pd.Timedelta(minutes=minute)))
    for _pass in range(3):
        ctx.manager.manage_positions()


def sent_after_the_entry(ctx, asked):
    reached = what_reached_the_broker(ctx, asked)
    return dict(orders=[(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType)
                        for trade in ctx.server.placed[1:]],
                own_stop=ctx.server.placed[1].orderStatus.status, cancels_written=reached['cancels_written'],
                close=reached['close'], deferred=reached['deferred'], names=reached['names'])


def _left_to_the_trader(names):
    """A sell LIMIT under the strategy's name, on BOTH trees: deferred by the trader while it
    works; sold once it has ended."""
    return dict(
        while_it_works=dict(orders=[('SELL', 4.0, 'STP')], own_stop='Cancelled', cancels_written=[2],
                            close='WAITING', deferred='by the trader', names=names),
        after_it_ended=dict(orders=[('SELL', 4.0, 'STP'), ('SELL', 4.0, 'MKT')], own_stop='Cancelled',
                            cancels_written=[2], close='WORKING', deferred=None, names=''))


_BY_CLIENT_77 = f'[{THEIRS} (owner {NATIVE_OWNER}) placed by API client {OTHER_CLIENT}]'
_NOTHING_SENT_ADOPTED = dict(orders=[('SELL', 4.0, 'STP')], own_stop='Submitted', cancels_written=[],
                             close='WAITING', deferred=None, names='')
_NOTHING_SENT_PREDICTED = dict(orders=[('SELL', 4.0, 'STP')], own_stop='Submitted', cancels_written=[],
                               close='WAITING', deferred='predicted', names=_BY_CLIENT_77)

ENDS = {
    'client-77s-limit': ('LMT', False, dict(before=_left_to_the_trader(_BY_CLIENT_77),
                                            now=_left_to_the_trader(_BY_CLIENT_77))),
    'a-limit-typed-into-tws': ('LMT', True, dict(
        before=_left_to_the_trader(f'[manual order (permId {TYPED_PERM_ID}; owner {NATIVE_OWNER})]'),
        now=_left_to_the_trader(f'[manual order (permId {TYPED_PERM_ID}; owner {NATIVE_OWNER})]'))),
    'client-77s-stop': ('STP', False, dict(
        before=dict(while_it_works=_NOTHING_SENT_ADOPTED, after_it_ended=_NOTHING_SENT_ADOPTED),
        now=dict(while_it_works=_NOTHING_SENT_PREDICTED, after_it_ended=_NOTHING_SENT_PREDICTED))),
}


@pytest.mark.parametrize('book', list(ENDS))
def test_a_strategys_close_beside_an_order_under_its_name_that_then_ends_where_it_was_placed(
        native, monkeypatch, book):
    """``ends``. 104 held, 4 of them the strategy's with its own 8% stop working (order 2).
    An order for all 104 under the strategy's name that the trader's client did not place;
    the strategy says SELL; that order then ends where it was placed and the trader's client
    is told nothing - its snapshot goes on listing the order as Submitted - and the strategy
    says SELL on each of the next three bars."""
    from test_exchange_rate_rows_exit_differential import _a_holding_of_four
    kind, typed, expected = ENDS[book]
    ctx = native
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=True)
    asked = cancels_reach_the_trader(ctx)
    theirs = an_order_under_the_strategys_name_that_can_end(ctx, kind, typed)
    ctx.manager.manage_positions()
    assert [(trade.order.orderId, trade.order.orderType, trade.orderStatus.status)
            for trade in ctx.server.placed[1:]] == [(2, 'STP', 'Submitted')], 'premise: its own stop is working'

    the_strategy_says_sell(ctx, minute=1)
    while_it_works = sent_after_the_entry(ctx, asked)

    theirs.orderStatus.status = 'Cancelled'      # ended at the broker; the tracker is told nothing
    listed = [(row['clientId'], row['orderId'], row['status'])
              for row in asyncio.run(ctx.api.execution_snapshot())['orders']
              if row.get('permId') == theirs.order.permId]
    assert listed == [(theirs.order.clientId, theirs.order.orderId, 'Submitted')], 'premise: the snapshot is stale'
    for minute in (2, 3, 4):
        the_strategy_says_sell(ctx, minute)

    assert dict(while_it_works=while_it_works, after_it_ended=sent_after_the_entry(ctx, asked)) == expected[TREE]


@pytest.mark.parametrize('exit_, sold', [('partial-close', [('MKT', 30.0)]), ('crossing', [('MKT', 100.0)])])
def test_an_operators_direct_exit_beside_such_an_order_is_what_it_was(native, exit_, sold):
    """Not the executor's: a direct order goes from the RPC handler to the trader. 104 held,
    client 77's stop under the strategy's name for 4: a sale of 30 goes out whole; of 150,
    the 100 that are free are sold and the part that would open a short is refused. The same
    on both trees."""
    ctx = native
    asked = cancels_reach_the_trader(ctx)
    _native_holding_of_four(ctx)
    another_clients_stop(ctx, 4)
    ctx.manager.manage_positions()

    the_operator_sells(ctx, 30 if exit_ == 'partial-close' else 150)

    reached = what_reached_the_broker(ctx, asked)
    assert (reached['sold'], reached['cancels_written'], reached['cancels_asked']) == (sold, [], [])


# ---------------------------------------------------------------------------
# The real executor over the model broker, the trader since D38 modelled on top
# ---------------------------------------------------------------------------

def the_trader_since_d38(harness):
    """``trader_cuts_stops_around_orders_not_ours`` (the snapshot states the client id; a
    stop is cut or deferred) and, as the real trader: a close is cut to what orders its
    client did not place leave free and DEFERRED when they leave nothing, and a cancel of
    such an order is refused."""
    trader_cuts_stops_around_orders_not_ours(harness)
    broker = harness.broker
    cancel, approve = broker.cancel, broker.approve

    def theirs(conid):
        return [row for row in broker.working(conid=conid, action='SELL') if row['clientId'] != TRADER]

    def cancel_only_what_this_client_placed(order_id):
        row = broker.orders.get(int(order_id))
        if row is not None and row['clientId'] != TRADER:
            broker.cancel_calls.append(int(order_id))
            return Reply(ok=False, error=f"order {order_id} was placed by API client {row['clientId']}")
        return cancel(order_id)

    def approve_around_them(proposal_id, resume=False):
        proposal = broker.proposals[proposal_id]
        conid = int(proposal['metadata']['con_id'])
        held_elsewhere = sum(broker.remainder(row) for row in theirs(conid))
        if proposal['action'] == 'SELL' and held_elsewhere:
            free = broker.position(conid) - held_elsewhere
            if free <= 0:
                intent_id = str(proposal['metadata'].get('client_intent_id') or f'proposal:{proposal_id}')
                broker.approve_calls.append((proposal_id, bool(resume)))
                broker.claims[intent_id] = 'RETRYABLE'
                proposal['status'] = 'FAILED'
                named = ', '.join(f"{row['orderId']} (owner {row['orderRef']}) placed by API client {row['clientId']}"
                                  for row in theirs(conid))
                return Reply(ok=False, not_submitted=True, error=(
                    f'REJECTED: intent {intent_id}: DEFERRED: SELL not placed: all held are reserved by working '
                    f'reductions owned elsewhere [{named}]; that owner must retire them (or cancel them '
                    f'explicitly) before this close'))
            quantity = proposal['metadata'].get('submission_quantity', proposal['quantity'])
            proposal['metadata']['submission_quantity'] = min(float(quantity), free)
        return approve(proposal_id, resume)

    broker.cancel = cancel_only_what_this_client_placed
    broker.approve = approve_around_them


def _a_strategys_close(harness):
    harness.advance(61)
    harness.sell(OWNER, CONID)


def _the_operators_close(harness):
    harness.operator_close(OWNER, CONID, 'the operator')
    harness.manage()


def _a_close_after_a_restart(harness):
    harness.restart()
    harness.manage()
    harness.advance(61)
    harness.sell(OWNER, CONID)


MODEL = {
    'before': dict(sold=[], own_stop='cancelled by stop repair', cancels_of_their_order=True, their_order='Submitted',
                   left=140.0),
    'now': dict(sold=[('MKT', 100.0)], own_stop='cancelled for the close', cancels_of_their_order=False,
                their_order='Submitted', left=40.0),
}


@pytest.mark.parametrize('exit_', [_a_strategys_close, _the_operators_close, _a_close_after_a_restart],
                         ids=['beside-own-stop', 'operator', 'restart'])
def test_a_close_beside_the_strategys_own_stop_and_another_clients_under_its_name(exit_):
    with executor_under('8') as (harness, _heard):
        the_trader_since_d38(harness)
        open_holding(harness)
        broker = harness.broker
        own_stop, = broker.working_stops(OWNER, CONID)
        their_order = broker.stop_placed_elsewhere(OWNER, CONID, 40, 90.0)
        broker.orders[their_order]['clientId'] = OTHER_CLIENT
        harness.manage()
        harness.manage()
        own_stop_before_the_exit = own_stop['status']
        known = set(broker.orders)

        exit_(harness)

        sold = [(order['orderType'], order['totalQuantity']) for number, order in broker.orders.items()
                if number not in known and order['action'] == 'SELL' and order['orderType'] == 'MKT']
        assert dict(
            sold=sold,
            own_stop=('cancelled by stop repair' if own_stop_before_the_exit == 'Cancelled'
                      else 'cancelled for the close' if own_stop['status'] == 'Cancelled' else own_stop['status']),
            cancels_of_their_order=their_order in broker.cancel_calls,
            their_order=broker.orders[their_order]['status'],
            left=broker.position(CONID)) == MODEL[TREE]
