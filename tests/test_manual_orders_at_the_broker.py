"""What reaches the broker beside manual orders: the differential check of BUG-10's repair, kept.

The repair (2026-12-13) gives the concentration check a reader of its own for
the working orders it counts - one row per order, where the list it used to
read holds one row for all the orders of a client that have no API order id -
and hands the gate the larger of the two readings. It adds one function and
changes one, both reached only from the two branches an order takes when the
server has NOT classified it as an exit. That argument is by construction;
this file is the same statement measured. One set of scenarios was run
through the real stack on the tree before the repair (ceda644) and on the
tree with it, in books that hold two or more manual orders - the state the
repair is about - and what the recording broker was sent was compared. This
file is that set, with the orders written down, so that the comparison can be
repeated and goes on running.

Every row is one order as it crossed the IB adapter (``tests/staged_broker.py``;
the RPC handler, the Trader, the real risk gate on a real event store, the
chokepoint, reduction coordination and the durable intent journal above it
are the real ones):

    (symbol, side, quantity, type, limit, stop / trailing amount, trailing percent,
     parent order, transmit, time in force, owner)

``cancels`` are the order ids the requests cancelled, in order; ``working`` is
what this client has left at the exchange when the scenario ends; ``replies``
is the success of each request in turn. A manual order is not in any of them:
it is the broker's, it is never sent by this client, and every scenario also
checks that none was cancelled or touched.

THE RESULT OF THE COMPARISON. 61 scenarios, 76 requests; 56 orders at the
broker and 5 cancels on the tree with the repair, 77 and 5 on the tree before
it. In the 44 scenarios that are not marked, everything the broker saw is
identical on both trees - every order in every field, the cancels and their
order, the status each order ends in, the book that is left working, the
positions - and so is every reply, word for word: every exit beside manual
orders on its own side or on the other (a plain and a partial close, a cover,
an executor-style close, an option close, the emergency close, the resize
trim, `protect`), every exit beside the caller's own or another owner's
working stop with manual orders around it, the reduction half of every
position-crossing order, every exit in the book whose first manual order
cannot be read, the opening half that is refused because its reduction has
filled while the position lags (E06, E07: the state in which counting MORE
orders would have admitted it), and every opening order in a book where the
two lists agree (one manual order, numbered orders, manual orders on the
other side, on another instrument, of another account, finished ones, small
ones). (Eleven more runs drove a strategy's close and its entry through the
real AutoExecutor and ``MMR.propose`` / ``approve`` on both trees - five
closes and three entries that are the same on both, three entries that are
refused now; that stack is kept in tests/test_executor_beside_manual_orders.py.)

THE SEVENTEEN THAT DIFFER are marked ``placed_before`` with the orders the
base tree put at the broker and this tree does not: twenty-one orders. Twenty
are OPENING orders, or the opening half of a position-crossing order whose
reduction is in ``sent`` on both trees, in a book that holds two or more
orders without an API order id - of which the old list kept one, the last
one read, whatever its side. Judged beside every one of them that is on its
side the order does not fit under the concentration cap (F11: the ONE on its
side, which a manual order on the other side had hidden; D08's and F09's,
D06's and D07's opening halves: one of them cannot be read). The twenty-first
is the stop-loss leg of such an entry (F07): there is no entry for it to
protect. Nothing is sent on this tree that the base tree did not send, no
order is cancelled on one tree and not on the other, and no exit of a
position that exists is missing.

To repeat it for a later change to these paths: run this file before and
after. Every scenario without ``placed_before`` passes on ceda644 as it does
here; the marked ones fail there on exactly the orders named.

RE-RECORDED FOR OWNER DECISION 12 (fix unit D38, 2026-12-15): "orders this
client did not place hold their shares: never cancelled by MMR; an MMR exit
deferred or cut down around them". That is a change to what an EXIT does in
exactly these books, so the comparison was repeated: the same 61 scenarios on
the tree before D38 (80008a9d) and on the tree with it. What each scenario
registers (``sent``, ``cancels``, ``replies``, ``working``) is still the
record of the tree BEFORE D38; ``AFTER_DECISION_12`` at the end of the file
is what the same request does now, with the state of D38's brief that each
difference is filed under. 35 scenarios differ; the other 26 are the same on
both trees in every field (the opening orders of F and G, every exit beside
manual orders on the OTHER side, D10).

  * F2 - an exit beside manual orders on its own side that hold the whole
    position (60 + 40 of 100 held; 25 + 15 of a short of 40; 2 + 1 of 3
    contracts): sent in full before; now DEFERRED naming each manual order,
    nothing sent, nothing cancelled. The plain and the partial close, the
    cover, the executor's close, the option close, the emergency close, the
    amount-sized exit, and the reduction half of every position-crossing
    order (whose opening half is then not attempted).
  * F7 - the resize trim: the same.
  * F6 - `protect` (owner's answer to C10, 2026-12-15: "the stop waits or
    shrinks"): the stop is not placed while manual orders hold every share.
    In B01-B06 that is the FIRST request, so the stop the second request
    was to displace does not exist, nothing is cancelled, and the second
    request is deferred behind the manual orders as well (F2).
  * C8 - the book whose first manual order cannot be read (D01-D07): the
    exit went out before; now 'UNKNOWN: competing reduction quantity is
    unreadable' in the first pass, nothing sent, nothing cancelled. NOT
    covered by the owner's answer; built as the standing rule, as planned.
  * E06, E07 - manual SELL 30 + 30 beside 100 held, SELL 110: the reduction
    is CUT to the 40 that are free (before: 100, all of it beside the manual
    orders). It is then not the order of 100 the scenario fills at once, so
    it stays working, and the opening 10 are judged beside it and the manual
    orders: 100 - 100 - 10, ten shares short, under the cap - and are sent.
    On the tree before, in the same book WITHOUT the instant fill, the
    reduction of 100 stayed working and the opening 10 were refused at 70
    shares short. The gate is unchanged; what it is handed is the book as it
    now is. (With the instant fill at the size now sent, 40, the opening is
    refused exactly as before: tests/test_exits_beside_orders_mmr_did_not_place.py.)

Nothing is sent on this tree that the tree before did not send, except the
ten shares of E06 / E07; no order is cancelled on this tree at all in a
scenario that differs; no manual order is touched on either.
"""
import asyncio
import datetime as dt
from decimal import Decimal

import pytest
from ib_async import Order, OrderStatus, Trade

from gate_harness import GateClock
from staged_broker import ACCOUNT, OTHER_ACCOUNT, TERMINAL, audit, audit_call, other, staged_stack
from trader.trading.risk_gate import RiskLimits

SCENARIOS = {}
UNREADABLE = None                      # a manual order whose quantity the broker did not report


# order rows --------------------------------------------------------------------------------
def mkt(symbol, side, quantity, owner='global'):
    return (symbol, side, float(quantity), 'MKT', None, None, None, 0, True, 'DAY', owner)


def lmt(symbol, side, quantity, price, owner='global', tif='DAY'):
    return (symbol, side, float(quantity), 'LMT', price, None, None, 0, True, tif, owner)


def stp(symbol, side, quantity, trigger, owner=''):
    return (symbol, side, float(quantity), 'STP', None, trigger, None, 0, True, 'GTC', owner)


def trail(symbol, side, quantity, percent, owner=''):
    return (symbol, side, float(quantity), 'TRAIL', None, None, percent, 0, True, 'GTC', owner)


class Run:
    """One real stack, the manual orders in its book, a sequence of requests,
    and what the broker saw."""

    def __init__(self, tmp_path, **kwargs):
        self.stack = staged_stack(tmp_path, gate=True, **kwargs)
        self.api, self.broker, self.trader = self.stack.api, self.stack.broker, self.stack.trader
        self.replies = []
        self.manual_orders = []
        own = self.trader.client.ib.openTrades
        # As a session lists them: the orders that were there at connect, then this client's own.
        self.trader.client.ib.openTrades = lambda: [
            *(trade for trade in self.manual_orders if trade.orderStatus.status not in TERMINAL), *own()]

    # the book --------------------------------------------------------------------------
    def manual(self, contract, side, quantity, perm_id, kind='LMT', *, status='Submitted', account=ACCOUNT,
               client_id=0, order_id=0):
        """A working order this client did not place, as an all-clients open-order read
        delivers it. By default a manual TWS / mobile order: client id 0, NO API order id."""
        total = None if quantity is UNREADABLE else Decimal(str(quantity))
        order = Order(orderId=order_id, clientId=client_id, permId=perm_id, action=side, totalQuantity=total,
                      orderType=kind, lmtPrice=9.0 if kind == 'LMT' else None,
                      auxPrice=8.0 if kind == 'STP' else None, account=account, tif='GTC')
        trade = Trade(contract, order, OrderStatus(orderId=order_id, permId=perm_id, clientId=client_id,
                                                   status=status, filled=Decimal(0), remaining=total))
        self.manual_orders.append(trade)
        return trade

    def cap(self, fraction):
        """The concentration cap, as a fraction of the 100,000 the account is worth."""
        self.trader.risk_gate.limits = RiskLimits(max_position_size_pct=fraction)

    async def do(self, awaitable):
        result = await awaitable
        self.replies.append(result)
        return result

    # the doors -------------------------------------------------------------------------
    def protect(self, contract, side, quantity, order_type='STP', owner='', **prices):
        """`mmr protect`, the disaster stop: a standalone exit."""
        if order_type == 'STP' and not prices:
            prices = dict(aux_price=8.25 if side == 'SELL' else 23.5)
        return self.do(self.api.place_standalone_order(contract, side, quantity, order_type,
                                                       order_ref=owner, **prices))

    def direct(self, contract, side, quantity=None, *, amount=None, limit=None, **kwargs):
        """`mmr buy` / `sell` / `close`. A MARKET order unless a limit is given."""
        return self.do(self.api.place_order_simple(contract, side, amount, quantity, limit,
                                                   market_order=limit is None, **kwargs))

    def approve(self, contract, side, quantity, *, limit=None, owner='proposal', spec=None, **kwargs):
        """`approve` and the AutoExecutor: the expressive path."""
        if spec is None:
            spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
        return self.do(self.api.place_expressive_order(contract, side, quantity, spec, algo_name=owner, **kwargs))

    def emergency(self, contract, quantity, strategy, intent='emergency:probe'):
        return self.do(self.api.emergency_close_position(contract.conId, float(quantity), strategy, intent))

    def resize(self, contract, target):
        return self.do(self.api.resize_position(contract, target))

    # what the broker does --------------------------------------------------------------
    def fills_at_once_and_the_position_lags(self, quantity):
        """The next order of this size fills the moment it reaches the exchange, and the
        position read does not show it yet (IB reports an execution before the position
        it makes)."""
        def verdict(trade):
            trade.orderStatus.status = 'Filled'
            trade.orderStatus.filled = trade.order.totalQuantity
            trade.orderStatus.remaining = Decimal(0)
            self.trader.order_tracker.on_trade(trade)

        self.broker.on_exchange(lambda sent: sent.quantity == float(quantity), verdict)

    # what was seen ---------------------------------------------------------------------
    def sent(self):
        return [(s.symbol, s.action, s.quantity, s.order_type, s.limit_price, s.aux_price,
                 s.trailing_percent, s.parent_id, s.transmit, s.tif, s.owner) for s in self.broker.sent]

    def working(self):
        return sorted(((s.symbol, s.action, s.quantity, s.order_type) for s in self.broker.working()), key=str)

    def manual_orders_as_they_were(self):
        return all(trade.orderStatus.status == 'Submitted' or trade.orderStatus.status in TERMINAL
                   for trade in self.manual_orders)


def scenario(name, *, sent, cancels=(), replies=None, working=(), placed_before=None, **stack_kwargs):
    """Register a scenario with the orders and cancels it puts at the broker, the success
    of each request (every one succeeds unless stated) and the book this client leaves
    working. ``placed_before``: the orders the tree before the repair sent in addition -
    opening orders that are refused now."""
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = (function, stack_kwargs, list(sent), list(cancels), replies,
                           sorted(working, key=str), placed_before)
        return function
    return register


# ---------------------------------------------------------------------------
# A. Exits beside manual orders on their own side
# ---------------------------------------------------------------------------
# What an exit does about working orders this client did not place is the
# owner's decision 3 (BUG-10's other half, BUG-34): today an order without an
# API order id does not hold its shares against an exit. These rows are what
# that is today, on both trees.

def two_manual_sells(run, first=60, second=40):
    run.manual(audit(), 'SELL', first, 9001, 'STP')
    run.manual(audit(), 'SELL', second, 9002)


@scenario('A01 plain close, direct MARKET', held=100, sent=[mkt('AUDIT', 'SELL', 100)],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.direct(audit(), 'SELL', 100)


@scenario('A02 plain close, approve MARKET', held=100, sent=[mkt('AUDIT', 'SELL', 100, owner='proposal')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.approve(audit(), 'SELL', 100)


@scenario('A03 partial close, direct LIMIT', held=100, sent=[lmt('AUDIT', 'SELL', 40, 9.5)],
          working=[('AUDIT', 'SELL', 40.0, 'LMT')])
async def _(run):
    two_manual_sells(run)
    await run.direct(audit(), 'SELL', 40, limit=9.5)


@scenario('A04 partial close, approve LIMIT', held=100, sent=[lmt('AUDIT', 'SELL', 40, 9.5, owner='proposal')],
          working=[('AUDIT', 'SELL', 40.0, 'LMT')])
async def _(run):
    two_manual_sells(run)
    await run.approve(audit(), 'SELL', 40, limit=9.5)


@scenario('A05 cover of a short, direct MARKET', other_held=-40, sent=[mkt('OTHER', 'BUY', 40)],
          working=[('OTHER', 'BUY', 40.0, 'MKT')])
async def _(run):
    run.manual(other(), 'BUY', 25, 9001, 'STP')
    run.manual(other(), 'BUY', 15, 9002)
    await run.direct(other(), 'BUY', 40)


@scenario('A06 partial cover of a short, approve LIMIT', other_held=-40,
          sent=[lmt('OTHER', 'BUY', 15, 20.5, owner='proposal')], working=[('OTHER', 'BUY', 15.0, 'LMT')])
async def _(run):
    run.manual(other(), 'BUY', 25, 9001, 'STP')
    run.manual(other(), 'BUY', 15, 9002)
    await run.approve(other(), 'BUY', 15, limit=20.5)


@scenario('A07 executor close: expressive, a strategy as owner, its own intent id', held=100,
          sent=[mkt('AUDIT', 'SELL', 100, owner='orb_audit')], working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.approve(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')


@scenario('A08 option close, direct MARKET', sent=[mkt('AUDIT', 'SELL', 3)],
          working=[('AUDIT', 'SELL', 3.0, 'MKT')])
async def _(run):
    run.broker.hold(audit_call(), 3)
    run.manual(audit_call(), 'SELL', 2, 9001, 'STP')
    run.manual(audit_call(), 'SELL', 1, 9002)
    await run.direct(audit_call(), 'SELL', 3)


@scenario('A09 option partial close, approve LIMIT', sent=[lmt('AUDIT', 'SELL', 2, 2.0, owner='proposal')],
          working=[('AUDIT', 'SELL', 2.0, 'LMT')])
async def _(run):
    run.broker.hold(audit_call(), 3)
    run.manual(audit_call(), 'SELL', 2, 9001, 'STP')
    run.manual(audit_call(), 'SELL', 1, 9002)
    await run.approve(audit_call(), 'SELL', 2, limit=2.0)


@scenario('A10 emergency close', held=100, sent=[mkt('AUDIT', 'SELL', 100, owner='orb_audit')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.emergency(audit(), 100, 'orb_audit')


@scenario('A11 resize trim', held=100, sent=[mkt('AUDIT', 'SELL', 40, owner='')],
          working=[('AUDIT', 'SELL', 40.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.resize(audit(), 60)


@scenario('A12 protect: a stop for the whole holding', held=100, sent=[stp('AUDIT', 'SELL', 100, 8.25)],
          working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    two_manual_sells(run)
    await run.protect(audit(), 'SELL', 100)


@scenario('A13 protect: a trailing stop and a take-profit that fit together', held=100, sent=[
    trail('AUDIT', 'SELL', 60, 5.5), lmt('AUDIT', 'SELL', 40, 12.5, owner='', tif='GTC')],
    working=[('AUDIT', 'SELL', 60.0, 'TRAIL'), ('AUDIT', 'SELL', 40.0, 'LMT')])
async def _(run):
    two_manual_sells(run)
    await run.protect(audit(), 'SELL', 60, 'TRAIL', trailing_percent=5.5)
    await run.protect(audit(), 'SELL', 40, 'LMT', limit_price=12.5)


@scenario('A14 amount-sized exit, direct MARKET: 500 dollars at a bid of 9.98', held=100,
          sent=[mkt('AUDIT', 'SELL', 50)], working=[('AUDIT', 'SELL', 50.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.direct(audit(), 'SELL', None, amount=500.0)


@scenario('A15 three manual orders that hold more than the position, then a close', held=100,
          sent=[mkt('AUDIT', 'SELL', 100)], working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    two_manual_sells(run, 100, 100)
    run.manual(audit(), 'SELL', 100, 9003, 'TRAIL')
    await run.direct(audit(), 'SELL', 100)


# ---------------------------------------------------------------------------
# B. Exits beside numbered working exits, with manual orders around them
# ---------------------------------------------------------------------------
# Where an exit meets a numbered order on its side, coordination counts
# twice: before it cancels anything it does not see an order without an id at
# all; after, it sees ONE of them (the row the list keeps, the last one
# read: here the 40). So an exit that makes its owner's stop give way goes
# out for the position less that one manual order, and an exit beside another
# owner's order that leaves it room finds the room gone at the recount. That
# is the list as it is, on both trees, and the half of BUG-10 the owner
# decides (3); these rows are here so that a change to it is seen.

@scenario('B01 direct close beside the operator\'s own stop: sized around one manual order',
          held=100, cancels=[1], sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 60)],
          working=[('AUDIT', 'SELL', 60.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.protect(audit(), 'SELL', 100)
    await run.direct(audit(), 'SELL', 100)


@scenario('B02 a strategy\'s close beside its own stop: the same', held=100, cancels=[1],
          sent=[stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit'), mkt('AUDIT', 'SELL', 60, owner='orb_audit')],
          working=[('AUDIT', 'SELL', 60.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    await run.approve(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')


@scenario('B03 an operator close beside a strategy\'s stop that holds everything: deferred', held=100,
          replies=[True, False], sent=[stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit')],
          working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    two_manual_sells(run)
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    await run.direct(audit(), 'SELL', 100)


@scenario('B04 an operator close beside a strategy\'s stop for 60: no room at the recount, nothing sent',
          held=100, replies=[True, False], sent=[stp('AUDIT', 'SELL', 60, 8.25, owner='orb_audit')],
          working=[('AUDIT', 'SELL', 60.0, 'STP')])
async def _(run):
    two_manual_sells(run)
    await run.protect(audit(), 'SELL', 60, owner='orb_audit')
    await run.direct(audit(), 'SELL', 100)


@scenario('B05 a second stop replaces the first, sized around one manual order', held=100, cancels=[1],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), stp('AUDIT', 'SELL', 60, 9.0)],
          working=[('AUDIT', 'SELL', 60.0, 'STP')])
async def _(run):
    two_manual_sells(run)
    await run.protect(audit(), 'SELL', 100)
    await run.protect(audit(), 'SELL', 100, aux_price=9.0)


@scenario('B06 a cover beside the operator\'s own buy stop, sized around one manual order', other_held=-40,
          cancels=[1], sent=[stp('OTHER', 'BUY', 40, 23.5), mkt('OTHER', 'BUY', 25, owner='proposal')],
          working=[('OTHER', 'BUY', 25.0, 'MKT')])
async def _(run):
    run.manual(other(), 'BUY', 25, 9001, 'STP')
    run.manual(other(), 'BUY', 15, 9002)
    await run.protect(other(), 'BUY', 40)
    await run.approve(other(), 'BUY', 40)


# ---------------------------------------------------------------------------
# C. Exits beside manual orders on the other side
# ---------------------------------------------------------------------------

def two_manual_buys(run, first=600, second=400, contract=None):
    run.manual(contract or audit(), 'BUY', first, 9001)
    run.manual(contract or audit(), 'BUY', second, 9002)


@scenario('C01 close of a long beside two manual BUY orders, direct', held=100, sent=[mkt('AUDIT', 'SELL', 100)],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    two_manual_buys(run)
    await run.direct(audit(), 'SELL', 100)


@scenario('C02 close of a long beside two manual BUY orders, approve', held=100,
          sent=[mkt('AUDIT', 'SELL', 100, owner='proposal')], working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    two_manual_buys(run)
    await run.approve(audit(), 'SELL', 100)


@scenario('C03 a stop for a long beside two manual BUY orders', held=100, sent=[stp('AUDIT', 'SELL', 100, 8.25)],
          working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    two_manual_buys(run)
    await run.protect(audit(), 'SELL', 100)


@scenario('C04 cover of a short beside two manual SELL orders', other_held=-40, sent=[mkt('OTHER', 'BUY', 40)],
          working=[('OTHER', 'BUY', 40.0, 'MKT')])
async def _(run):
    run.manual(other(), 'SELL', 300, 9001)
    run.manual(other(), 'SELL', 250, 9002)
    await run.direct(other(), 'BUY', 40)


# ---------------------------------------------------------------------------
# D. The book whose first manual order cannot be read
# ---------------------------------------------------------------------------
# Two manual SELL orders without an order id, the first of a size the broker
# did not report. The list reduction coordination reads holds the second only,
# and an exit goes out in full. (With one row per order in THAT list the
# reservation reader met the first, could not read it, and an exit answered
# UNKNOWN: why that list is left as it is.)

def the_unreadable_book(run):
    run.manual(audit(), 'SELL', UNREADABLE, 9001, 'STP')
    run.manual(audit(), 'SELL', 40, 9002)


@scenario('D01 direct close', held=100, sent=[mkt('AUDIT', 'SELL', 100)], working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    the_unreadable_book(run)
    await run.direct(audit(), 'SELL', 100)


@scenario('D02 approve close', held=100, sent=[mkt('AUDIT', 'SELL', 100, owner='proposal')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    the_unreadable_book(run)
    await run.approve(audit(), 'SELL', 100)


@scenario('D03 a stop', held=100, sent=[stp('AUDIT', 'SELL', 100, 8.25)], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    the_unreadable_book(run)
    await run.protect(audit(), 'SELL', 100)


@scenario('D04 emergency close', held=100, sent=[mkt('AUDIT', 'SELL', 100, owner='orb_audit')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    the_unreadable_book(run)
    await run.emergency(audit(), 100, 'orb_audit')


@scenario('D05 a close beside the operator\'s own stop: sized around the manual order that can be read', held=100,
          cancels=[1], sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 60)],
          working=[('AUDIT', 'SELL', 60.0, 'MKT')])
async def _(run):
    # The stop has been cancelled by the time the book is counted again. With one row per
    # order in that list the count would have met the unreadable order HERE: UNKNOWN, the
    # stop gone and no close sent.
    the_unreadable_book(run)
    await run.protect(audit(), 'SELL', 100)
    await run.direct(audit(), 'SELL', 100)


@scenario('D06 a direct SELL 150 of 100 held: the close goes out, the short is not opened', held=100,
          sent=[mkt('AUDIT', 'SELL', 100)], working=[('AUDIT', 'SELL', 100.0, 'MKT')],
          placed_before=[mkt('AUDIT', 'SELL', 50)])
async def _(run):
    the_unreadable_book(run)
    await run.direct(audit(), 'SELL', 150)


@scenario('D07 an approved SELL 150 of 100 held: the close goes out, the short is not opened', held=100,
          replies=[False], sent=[mkt('AUDIT', 'SELL', 100, owner='proposal')], working=[('AUDIT', 'SELL', 100.0, 'MKT')],
          placed_before=[mkt('AUDIT', 'SELL', 50, owner='proposal')])
async def _(run):
    the_unreadable_book(run)
    await run.approve(audit(), 'SELL', 150)


@scenario('D08 flat: a short is not opened beside an order that cannot be read', replies=[False, False], sent=[],
          placed_before=[mkt('AUDIT', 'SELL', 1), mkt('AUDIT', 'SELL', 1, owner='proposal')])
async def _(run):
    the_unreadable_book(run)
    await run.direct(audit(), 'SELL', 1)
    await run.approve(audit(), 'SELL', 1)


@scenario('D09 flat: an order on the other side does not ask it', sent=[mkt('AUDIT', 'BUY', 10)],
          working=[('AUDIT', 'BUY', 10.0, 'MKT')])
async def _(run):
    the_unreadable_book(run)
    await run.direct(audit(), 'BUY', 10)


@scenario('D10 the order that cannot be read is the one read LAST: nothing goes out, as it was', held=100,
          replies=[False, False, False], sent=[])
async def _(run):
    # The same two orders the other way round. Now the unreadable one is the row the old list
    # keeps, and every reader of that list meets it: the close and both halves of a crossing
    # order answer UNKNOWN before anything is sent - on both trees. In D06 / D07 / D08 only
    # the concentration check meets the unreadable order, so only an opening order is refused.
    run.manual(audit(), 'SELL', 40, 9001)
    run.manual(audit(), 'SELL', UNREADABLE, 9002, 'STP')
    await run.direct(audit(), 'SELL', 100)
    await run.approve(audit(), 'SELL', 150)
    await run.direct(audit(), 'SELL', 150)


# ---------------------------------------------------------------------------
# E. Position-crossing orders
# ---------------------------------------------------------------------------

@scenario('E01 direct SELL 150 of 100 held, two small manual SELL orders: both halves', held=100,
          sent=[mkt('AUDIT', 'SELL', 100), mkt('AUDIT', 'SELL', 50)],
          working=[('AUDIT', 'SELL', 100.0, 'MKT'), ('AUDIT', 'SELL', 50.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.direct(audit(), 'SELL', 150)


@scenario('E02 approved SELL 150 of 100 held, two small manual SELL orders: both halves', held=100,
          sent=[mkt('AUDIT', 'SELL', 100, owner='proposal'), mkt('AUDIT', 'SELL', 50, owner='proposal')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT'), ('AUDIT', 'SELL', 50.0, 'MKT')])
async def _(run):
    two_manual_sells(run)
    await run.approve(audit(), 'SELL', 150)


@scenario('E03 direct SELL 150 of 100 held, manual SELL 600 + 500: the short does not fit beside both', held=100,
          sent=[mkt('AUDIT', 'SELL', 100)], working=[('AUDIT', 'SELL', 100.0, 'MKT')],
          placed_before=[mkt('AUDIT', 'SELL', 50)])
async def _(run):
    two_manual_sells(run, 600, 500)
    await run.direct(audit(), 'SELL', 150)


@scenario('E04 approved SELL 150 of 100 held, manual SELL 600 + 500: the short does not fit beside both', held=100,
          replies=[False], sent=[mkt('AUDIT', 'SELL', 100, owner='proposal')], working=[('AUDIT', 'SELL', 100.0, 'MKT')],
          placed_before=[mkt('AUDIT', 'SELL', 50, owner='proposal')])
async def _(run):
    two_manual_sells(run, 600, 500)
    await run.approve(audit(), 'SELL', 150)


@scenario('E05 a cover that crosses, manual BUY 300 + 250: the long does not fit beside both', other_held=-40,
          sent=[mkt('OTHER', 'BUY', 40)], working=[('OTHER', 'BUY', 40.0, 'MKT')],
          placed_before=[mkt('OTHER', 'BUY', 10)])
async def _(run):
    two_manual_buys(run, 300, 250, contract=other())
    await run.direct(other(), 'BUY', 50)


@scenario('E06 the reduction has filled and the position lags: the short is refused as it was, direct', held=100,
          sent=[mkt('AUDIT', 'SELL', 100)])
async def _(run):
    # A cap of 500 dollars. SELL 110 of 100 held beside manual SELL 30 + 30: the reduction fills
    # at once, the position read still says 100, and the opening 10 are judged on what is netted
    # against it. Counting one manual order: |100 - 40| = 60 shares, 598.80, refused. Counting
    # both would have been 30 shares, 299.40 - under the cap. The first reading stands.
    run.cap(0.005)
    two_manual_sells(run, 30, 30)
    run.fills_at_once_and_the_position_lags(100)
    await run.direct(audit(), 'SELL', 110)


@scenario('E07 the reduction has filled and the position lags: the short is refused as it was, approve', held=100,
          replies=[False], sent=[mkt('AUDIT', 'SELL', 100, owner='proposal')])
async def _(run):
    run.cap(0.005)
    two_manual_sells(run, 30, 30)
    run.fills_at_once_and_the_position_lags(100)
    await run.approve(audit(), 'SELL', 110)


# ---------------------------------------------------------------------------
# F. Opening orders
# ---------------------------------------------------------------------------
# The account is worth 100,000 and the cap is a tenth of it: 1,000 shares of
# AUDIT at about 10. Manual BUY 600 + 400 are the whole of it.

@scenario('F01 direct BUY beside manual BUY 600 + 400', replies=[False], sent=[], placed_before=[mkt('AUDIT', 'BUY', 10)])
async def _(run):
    two_manual_buys(run)
    await run.direct(audit(), 'BUY', 10)


@scenario('F02 approved BUY beside manual BUY 600 + 400', replies=[False], sent=[],
          placed_before=[mkt('AUDIT', 'BUY', 10, owner='proposal')])
async def _(run):
    two_manual_buys(run)
    await run.approve(audit(), 'BUY', 10)


@scenario('F03 approved BUY LIMIT beside manual BUY 600 + 400', replies=[False], sent=[],
          placed_before=[lmt('AUDIT', 'BUY', 120, 9.5, owner='proposal')])
async def _(run):
    two_manual_buys(run)
    await run.approve(audit(), 'BUY', 120, limit=9.5)


@scenario('F04 a short opened beside manual SELL 600 + 400, both paths', replies=[False, False], sent=[],
          placed_before=[mkt('AUDIT', 'SELL', 10), mkt('AUDIT', 'SELL', 10, owner='orb_audit')])
async def _(run):
    two_manual_sells(run, 600, 400)
    await run.direct(audit(), 'SELL', 10)
    await run.approve(audit(), 'SELL', 10, owner='orb_audit')


@scenario('F05 an add to a long beside manual BUY 300 + 150', held=500, replies=[False], sent=[],
          placed_before=[mkt('AUDIT', 'BUY', 60)])
async def _(run):
    two_manual_buys(run, 300, 150)
    await run.direct(audit(), 'BUY', 60)


@scenario('F06 an option BUY beside manual BUY 30 + 15 contracts', replies=[False], sent=[],
          placed_before=[mkt('AUDIT', 'BUY', 5)])
async def _(run):
    two_manual_buys(run, 30, 15, contract=audit_call())
    await run.direct(audit_call(), 'BUY', 5)


@scenario('F07 an entry with a stop-loss beside manual BUY 600 + 400: neither leg', replies=[False], sent=[],
          placed_before=[('AUDIT', 'BUY', 10.0, 'MKT', None, None, None, 0, False, 'DAY', 'proposal'),
                         ('AUDIT', 'SELL', 10.0, 'STP', None, 9.0, None, 1, True, 'GTC', 'proposal')])
async def _(run):
    two_manual_buys(run)
    await run.approve(audit(), 'BUY', 10, spec={'order_type': 'MARKET', 'exit_type': 'STOP_LOSS',
                                                'stop_loss_price': 9.0})


@scenario('F08 the open is refused and the holding still leaves: BUY, then the close', held=100,
          replies=[False, True], sent=[mkt('AUDIT', 'SELL', 100)], working=[('AUDIT', 'SELL', 100.0, 'MKT')],
          placed_before=[mkt('AUDIT', 'BUY', 10)])
async def _(run):
    two_manual_buys(run, 600, 300)
    await run.direct(audit(), 'BUY', 10)
    await run.direct(audit(), 'SELL', 100)


@scenario('F09 BUY beside two manual BUY orders one of which cannot be read', replies=[False], sent=[],
          placed_before=[mkt('AUDIT', 'BUY', 10)])
async def _(run):
    run.manual(audit(), 'BUY', UNREADABLE, 9001)
    run.manual(audit(), 'BUY', 40, 9002)
    await run.direct(audit(), 'BUY', 10)


@scenario('F10 five manual BUY orders that fill the cap between them', replies=[False], sent=[],
          placed_before=[mkt('AUDIT', 'BUY', 10)])
async def _(run):
    for index, quantity in enumerate((100, 150, 200, 250, 300)):
        run.manual(audit(), 'BUY', quantity, 9001 + index)
    await run.direct(audit(), 'BUY', 10)


@scenario('F11 ONE manual BUY for the whole cap, and a manual SELL read after it', replies=[False, False], sent=[],
          placed_before=[mkt('AUDIT', 'BUY', 10), mkt('AUDIT', 'BUY', 10, owner='proposal')])
async def _(run):
    # The one row the old list keeps is the last manual order read, whatever its side: here
    # the SELL. The BUY for the whole cap was not counted at all (compare G01, where it is the
    # only manual order and always was).
    run.manual(audit(), 'BUY', 1000, 9001)
    run.manual(audit(), 'SELL', 30, 9002, 'STP')
    await run.direct(audit(), 'BUY', 10)
    await run.approve(audit(), 'BUY', 10)


# ---------------------------------------------------------------------------
# G. Opening orders in books where nothing was miscounted
# ---------------------------------------------------------------------------

@scenario('G01 one manual BUY for the whole cap: refused, as it always was', replies=[False], sent=[])
async def _(run):
    run.manual(audit(), 'BUY', 1000, 9001)
    await run.direct(audit(), 'BUY', 10)


@scenario('G02 two numbered orders of another client for the whole cap: refused, as it always was',
          replies=[False], sent=[])
async def _(run):
    run.manual(audit(), 'BUY', 600, 9001, client_id=9, order_id=21)
    run.manual(audit(), 'BUY', 400, 9002, client_id=9, order_id=22)
    await run.direct(audit(), 'BUY', 10)


@scenario('G03 two manual SELL orders: a BUY has the whole cap', sent=[mkt('AUDIT', 'BUY', 990)],
          working=[('AUDIT', 'BUY', 990.0, 'MKT')])
async def _(run):
    two_manual_sells(run, 600, 400)
    await run.direct(audit(), 'BUY', 990)


@scenario('G04 two manual BUY orders on another instrument', sent=[mkt('AUDIT', 'BUY', 990)],
          working=[('AUDIT', 'BUY', 990.0, 'MKT')])
async def _(run):
    two_manual_buys(run, 300, 190, contract=other())
    await run.direct(audit(), 'BUY', 990)


@scenario('G05 two manual BUY orders of the other account', sent=[mkt('AUDIT', 'BUY', 990, owner='proposal')],
          working=[('AUDIT', 'BUY', 990.0, 'MKT')])
async def _(run):
    run.manual(audit(), 'BUY', 600, 9001, account=OTHER_ACCOUNT)
    run.manual(audit(), 'BUY', 400, 9002, account=OTHER_ACCOUNT)
    await run.approve(audit(), 'BUY', 990)


@scenario('G06 two manual BUY orders that have ended', sent=[mkt('AUDIT', 'BUY', 990)],
          working=[('AUDIT', 'BUY', 990.0, 'MKT')])
async def _(run):
    run.manual(audit(), 'BUY', 600, 9001, status='Cancelled')
    run.manual(audit(), 'BUY', 400, 9002, status='Filled')
    await run.direct(audit(), 'BUY', 990)


@scenario('G07 two small manual BUY orders: the order fits beside both', sent=[mkt('AUDIT', 'BUY', 890)],
          working=[('AUDIT', 'BUY', 890.0, 'MKT')])
async def _(run):
    two_manual_buys(run, 60, 40)
    await run.direct(audit(), 'BUY', 890)


@scenario('G08 an opening order, then a second one beside it and two small manual orders',
          sent=[mkt('AUDIT', 'BUY', 400), lmt('AUDIT', 'BUY', 300, 9.5, owner='proposal')],
          working=[('AUDIT', 'BUY', 400.0, 'MKT'), ('AUDIT', 'BUY', 300.0, 'LMT')])
async def _(run):
    two_manual_buys(run, 60, 40)
    await run.direct(audit(), 'BUY', 400)
    await run.approve(audit(), 'BUY', 300, limit=9.5)


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------

def observe(name, tmp_path):
    """Run one scenario on a stack of its own. What is compared between two trees is all
    of it: the success of each reply and its text, every order sent in every field, the
    cancels, the status each order ended in, what is left working, the positions, the
    accounts the orders named, and that no manual order was touched."""
    function, stack_kwargs = SCENARIOS[name][:2]

    async def go():
        run = Run(tmp_path, **stack_kwargs)
        try:
            await function(run)
            return dict(
                succeeded=[reply.is_success() for reply in run.replies],
                errors=[str(reply.error) for reply in run.replies],
                sent=run.sent(), cancels=list(run.broker.cancels), working=run.working(),
                statuses=[run.broker.status(sent.order_id) for sent in run.broker.sent],
                positions=sorted((conid, row[1]) for conid, row in run.broker.positions.items()),
                accounts=sorted({sent.account for sent in run.broker.sent}),
                manual_untouched=run.manual_orders_as_they_were())
        finally:
            run.stack.close()

    return asyncio.run(go())


@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker(name, tmp_path, monkeypatch):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one trading day, whatever the wall clock
    _function, _kwargs, sent, cancels, replies, working, _placed_before = SCENARIOS[name]
    says = None
    if name[:3] in AFTER_DECISION_12:                # what the same request does since owner decision 12 (D38)
        _state, sent, cancels, replies, working, says = after_decision_12(name[:3])

    seen = observe(name, tmp_path)

    assert seen['succeeded'] == (replies if replies is not None else [True] * len(seen['succeeded'])), seen['errors']
    for words, error in zip(says or [], seen['errors']):
        assert (error == 'None') if words is None else (words in error), error
    assert seen['sent'] == sent
    assert seen['cancels'] == cancels
    assert seen['working'] == working
    assert seen['accounts'] in ([], [ACCOUNT])
    assert seen['manual_untouched'], 'a manual order was cancelled or changed'


# ---------------------------------------------------------------------------
# What the same requests do since owner decision 12 (fix unit D38)
# ---------------------------------------------------------------------------

def _held_by(side, quantity, held, *perm_ids):
    """How a DEFERRED answer begins when manual orders hold every share."""
    return (f'DEFERRED: {side} {quantity:g} not placed: all {held:g} held are reserved by working reductions owned '
            f"elsewhere [{', '.join(f'manual order (permId {perm_id}; owner operator)' for perm_id in perm_ids)}]")


def _long(quantity, *perm_ids):
    return _held_by('SELL', quantity, 100, *(perm_ids or (9001, 9002)))


def _short(quantity):
    return _held_by('BUY', quantity, 40, 9001, 9002)


def _contracts(quantity):
    return _held_by('SELL', quantity, 3, 9001, 9002)


UNREADABLE_SIZE = 'UNKNOWN: competing reduction quantity is unreadable'
NEVER_CANCELLED = 'MMR never cancels an order it did not place: cancel it where it was placed'

# scenario: (the state of D38's brief it is filed under, what each reply says). Nothing is sent,
# nothing is cancelled and nothing of this client's is left working, in every one of them ...
AFTER_DECISION_12 = {
    'A01': ('F2', [_long(100)]), 'A02': ('F2', [_long(100)]), 'A03': ('F2', [_long(40)]),
    'A04': ('F2', [_long(40)]), 'A05': ('F2', [_short(40)]), 'A06': ('F2', [_short(15)]),
    'A07': ('F2', [_long(100)]), 'A08': ('F2', [_contracts(3)]), 'A09': ('F2', [_contracts(2)]),
    'A10': ('F2', [_long(100)]), 'A11': ('F7', [_long(40)]), 'A12': ('F6', [_long(100)]),
    'A13': ('F6', [_long(60), _long(40)]), 'A14': ('F2', [_long(50)]),
    'A15': ('F2', [_long(100, 9001, 9002, 9003)]),
    'B01': ('F6, F2', [_long(100), _long(100)]), 'B02': ('F6, F2', [_long(100), _long(100)]),
    'B03': ('F6, F2', [_long(100), _long(100)]), 'B04': ('F6, F2', [_long(60), _long(100)]),
    'B05': ('F6, F6', [_long(100), _long(100)]), 'B06': ('F6, F2', [_short(40), _short(40)]),
    'D01': ('C8', [UNREADABLE_SIZE]), 'D02': ('C8', [UNREADABLE_SIZE]), 'D03': ('C8', [UNREADABLE_SIZE]),
    'D04': ('C8', [UNREADABLE_SIZE]), 'D05': ('C8', [UNREADABLE_SIZE, UNREADABLE_SIZE]),
    'D06': ('C8', [UNREADABLE_SIZE]), 'D07': ('C8', [UNREADABLE_SIZE]),
    'E01': ('F2', [_long(100)]), 'E02': ('F2', [_long(100)]), 'E03': ('F2', [_long(100)]),
    'E04': ('F2', [_long(100)]), 'E05': ('F2', [_short(40)]),
}
# ... but two: the reduction is cut to what the manual orders leave free, and the opening half is
# judged beside it (the module docstring has the arithmetic).
CUT_TO_WHAT_IS_FREE = {
    'E06': ('F2', [mkt('AUDIT', 'SELL', 40), mkt('AUDIT', 'SELL', 10)]),
    'E07': ('F2', [mkt('AUDIT', 'SELL', 40, owner='proposal'), mkt('AUDIT', 'SELL', 10, owner='proposal')]),
}
AFTER_DECISION_12.update(CUT_TO_WHAT_IS_FREE)


def after_decision_12(scenario_id):
    """(state, sent, cancels, replies, working, what each reply says) of a scenario that differs."""
    state, second = AFTER_DECISION_12[scenario_id]
    if scenario_id in CUT_TO_WHAT_IS_FREE:
        return state, second, [], [True], sorted([('AUDIT', 'SELL', 10.0, 'MKT'), ('AUDIT', 'SELL', 40.0, 'MKT')],
                                                 key=str), [None]
    return state, [], [], [False] * len(second), [], second


def test_what_decision_12_changed_is_what_was_filed():
    """The size and the kind of the re-recording the module docstring reports: 35 of the 61
    scenarios; in 33 nothing is sent and nothing cancelled where the tree before D38 sent the
    registered orders; in two a reduction is cut. No scenario that differs cancels anything now,
    and nothing is sent now that was not sent before but the ten shares of E06 / E07."""
    ids = {name[:3]: name for name in SCENARIOS}
    assert len(AFTER_DECISION_12) == 35 and set(AFTER_DECISION_12) <= set(ids)
    assert sorted(AFTER_DECISION_12) == sorted(
        [f'A{n:02d}' for n in range(1, 16)] + [f'B{n:02d}' for n in range(1, 7)]
        + [f'D{n:02d}' for n in range(1, 8)] + [f'E{n:02d}' for n in range(1, 8)])
    states = {state for state, _second in AFTER_DECISION_12.values()}
    assert states == {'F2', 'F6', 'F7', 'C8', 'F6, F2', 'F6, F6'}
    for scenario_id in AFTER_DECISION_12:
        _function, _kwargs, sent_before, cancels_before, _replies, _working, _placed_before = SCENARIOS[ids[scenario_id]]
        _state, sent, cancels, replies, working, says = after_decision_12(scenario_id)
        assert cancels == [] and len(says) == len(replies)
        assert sent_before, f'{scenario_id}: the tree before D38 sent nothing either'
        if scenario_id not in CUT_TO_WHAT_IS_FREE:
            assert sent == [] and working == [] and not any(replies)
            assert all(words.startswith(('DEFERRED: ', 'UNKNOWN: competing reduction quantity')) for words in says)
        else:
            (reduction_before,), (reduction, opening) = sent_before, sent
            assert reduction_before[2] == 100.0 and (reduction[2], opening[2]) == (40.0, 10.0)
            assert reduction[:2] == opening[:2] == reduction_before[:2]
    # The manual orders are named by their permanent id, in a form the executor's pattern for an
    # order number does not match.
    import re
    for _state, second in AFTER_DECISION_12.values():
        for words in second:
            if isinstance(words, str) and words.startswith('DEFERRED'):
                assert re.findall(r'(\d+) \(owner ', words) == [] and 'manual order (permId 9001; owner operator)' in words


def test_a_deferral_behind_manual_orders_says_where_they_are_cancelled(tmp_path, monkeypatch):
    """The whole sentence, once: the plain close of A02 (the expressive path, whose reply is the
    coordinator's own words)."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    (error,) = observe(next(name for name in SCENARIOS if name.startswith('A02')), tmp_path)['errors']
    assert error.startswith(
        _long(100) + '; that owner must retire them (or cancel them explicitly) before this close; ' + NEVER_CANCELLED)


def test_the_set_is_the_one_that_was_compared():
    """The size of the comparison the module docstring reports. A scenario dropped from it,
    or one more marked as differing, would otherwise go unnoticed."""
    assert len(SCENARIOS) == 61
    assert sum(len(sent) for _f, _k, sent, *_rest in SCENARIOS.values()) == 56
    assert sum(len(cancels) for _f, _k, _s, cancels, *_rest in SCENARIOS.values()) == 5
    differing = sorted(name for name, row in SCENARIOS.items() if row[6] is not None)
    assert [name[:3] for name in differing] == [
        'D06', 'D07', 'D08', 'E03', 'E04', 'E05', 'F01', 'F02', 'F03', 'F04', 'F05', 'F06', 'F07', 'F08', 'F09',
        'F10', 'F11']
    assert sum(len(SCENARIOS[name][6]) for name in differing) == 21
    for name in differing:
        _function, _kwargs, sent, cancels, _replies, _working, placed_before = SCENARIOS[name]
        # What the base tree placed and this tree does not is never something this tree
        # sent as well, and no scenario that differs cancels anything on either tree.
        assert placed_before and not any(row in sent for row in placed_before), name
        assert cancels == [], name
        # ... and it is never a reduction of what the scenario holds: an order on the side
        # that adds to the position, the opening half of an order that crosses it (the
        # other half, for the whole holding, is in ``sent``), or - once - the stop-loss
        # leg of an entry that is itself among them.
        held = SCENARIOS[name][1].get('held', 0) or SCENARIOS[name][1].get('other_held', 0)
        reduces = 'SELL' if held > 0 else 'BUY' if held < 0 else None
        for row in placed_before:
            side, quantity, parent = row[1], row[2], row[7]
            crossing = [other for other in sent if other[1] == side and other[2] == float(abs(held))]
            assert side != reduces or crossing or parent, (name, row)
    assert max(len(name) for name in SCENARIOS) <= 100, 'a longer name is not used as the test id'
