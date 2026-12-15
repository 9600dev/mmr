"""What reaches the broker around a displaced exit: the differential check of the BUG-05 / BUG-55 / BUG-30 repairs, kept.

The three repairs (2026-12-12) change who READS the record of the exits a
placement cancelled, and when: the placement itself, under its own hold of the
order lock, on every path; a record nobody read is thrown away when the next
request takes the lock. They sit on every order path - the lock, the public
entry of the expressive path, the direct path's tail, the chokepoint's start -
so one set of scenarios was run through the real stack on the tree before them
(d0959c5) and on the tree with them, and what the recording broker was sent
was compared. This file is that set, with the orders written down, so that the
comparison can be repeated and goes on running.

Every row is one order as it crossed the IB adapter (``tests/staged_broker.py``;
the RPC handler, the Trader, the gates, the chokepoint, reduction coordination
and the durable intent journal above it are the real ones):

    (symbol, side, quantity, type, limit, stop / trailing amount, trailing percent,
     parent order, transmit, time in force, owner)

``cancels`` are the order ids the requests cancelled, in order; ``working`` is
what is left at the exchange for the two instruments when the scenario ends;
``replies`` is the success of each request in turn.

THE RESULT OF THE COMPARISON. 68 scenarios, 149 requests; 134 orders at the
broker and 58 cancels on the tree with the repairs, 139 and 60 on the tree
before them. In 63 of the scenarios everything the broker saw is identical on
both trees - every order in every field, the cancels and their order, the
status each order ends in, the book that is left working, the positions - and
so is the success of every reply: every exit that is asked for with nothing in
its way, every exit beside the caller's own working exits (through all four
doors, long and short, a stock and an option), every exit beside another
owner's (deferred, or sized around it), the reduction of every
position-crossing order, every close that fails after it has cancelled
something, and every restore. (Nine more runs drove a strategy's close through
the real AutoExecutor and ``MMR.propose`` / ``approve`` on both trees - placed,
refused, lost, rejected, deferred; beside the strategy's own exit and beside
nothing - with the same orders, cancels, intent and proposal status and
journal row on both; that stack is kept in
tests/test_displaced_record_one_placement.py.)

THE FIVE THAT DIFFER are the ones the repairs exist for, and they differ in
one direction only: an order the base tree SENT, which no request had asked
for, is not sent. They are marked ``replayed_before`` with the order the base
tree put at the broker (G13 is the review's: the one scenario of its own
thirty-one that differed, added here afterwards):

  * G01: a refused `protect` of another instrument re-placed the stop an
    earlier approve had cancelled - on a position that had gone flat;
  * G02: the same with an older MARKET close on record: a market order, at
    once, on a flat position;
  * G03: the "accident" the plan states as its honest caveat. An approve-style
    close had cancelled the stop and was then rejected by the broker (UNKNOWN to
    the trader: an order was reserved), so the position was still held, without
    its stop; a later, unrelated refused request used to put that stop back.
    That no longer happens: the failed close's own reply names the stop
    (tests/test_displaced_record_one_placement.py), and whether a close puts
    back what it cancelled is the owner's decision N1;
  * G04: a restore whose second re-placement cancelled its first left THAT
    cancel on record; a later refused request re-placed the leg a third time,
    and its coordination cancelled the take-profit that was working;
  * G13: the same for a cancel of an order the restore had NOT placed. A
    trailing stop that replaces the stop is refused with a validation error
    which leaves its status at ``ValidationError``: rejected for `protect`,
    still a working reduction for coordination, so putting the stop back
    cancels it. That cancel stayed on record; a later refused request
    re-placed the REJECTED trailing stop, and its coordination cancelled the
    stop that had just been put back. Here the stop is what stays working.

Nothing is sent on the tree with the repairs that the base tree did not send,
no working order is cancelled there that stays working on the base tree (in
G04 and G13 it is the base tree that cancels one more), and no exit the base
tree sends is missing: in each of the five, the orders the requests themselves
asked for are the same on both trees.

To repeat it for a later change to these paths: run this file before and
after. Every scenario without ``replayed_before`` passes on d0959c5 as it does
here; the five with it fail there on exactly the replayed order (and, G04 and
G13, the cancel it caused).

RE-RECORDED FOR FIX UNIT D35 (owner decision 4, 2026-12-13: "no exit cancelled
before every refusal knowable in advance has passed"). Reduction coordination
asks for the order's id BEFORE ITS FIRST CANCEL, so "no order id to be had"
refuses a placement before anything is cancelled for it. The set was run on the tree before the
unit and on the tree with it; 63 scenarios are identical in everything the
broker saw and in every reply, and five differ, in one direction only - a
working exit the tree before CANCELLED is left working, under its own id:

  * E01, E02, E03, E08: a close refused for want of an order id (direct,
    approve, emergency; a cover of a short). Before: the caller's stop was
    cancelled and nothing was sent - the position was left with neither. Now:
    no cancel, the stop is working.
  * F02: a `protect` replacement refused for want of an order id. Before: the
    stop was cancelled and put back as a NEW order. Now: no cancel and no new
    order - the old stop was never touched.

So the totals are 133 orders (one fewer: F02's re-placement) and 53 cancels
(five fewer). Nothing is sent that the tree before did not send, nothing is
cancelled that it left working, and no reply changes its success. G08 and G09
(a refused close, then the same close again) end as they did: the stop is
cancelled once - by the second close now, not by the refused one.

RE-RECORDED FOR FIX UNIT D36 (owner decision 4, 2026-12-13: "after an IB
rejection on an operator command the cancelled exits are put back no larger
than the live position ... executor and emergency closes only report"). Two
scenarios differ from the tree before the unit, in one direction only - an
order is SENT that was not: the operator's approve close that the broker
rejected puts the stop it had cancelled back, as a new order on its old terms,
for the 100 shares that are held.

  * E06: before, the position was left without its stop and the reply named
    it. Now the stop is working again.
  * G03: the same close, followed by a refused request for another
    instrument. That request still sends nothing; the stop that is working at
    the end was put back by the rejected close itself, inside its own
    placement - not replayed by the later request, which is what the tree
    before the repairs did (``replayed_before``) and the reason the scenario
    exists.

So the totals are 135 orders (two more) and 53 cancels (unchanged). No cancel
is made that the tree before did not make, no reply changes its success, and
the 66 other scenarios - every exit through the direct door, every executor
and emergency close, every `protect` (each restores into a position at least
as large as what was left) - are identical in everything the broker saw.
What a put-back is sized by when the position has shrunk, and the doors that
only report, are tests/test_exits_put_back_no_larger_than_the_position.py and
tests/test_exits_put_back_differential.py.
"""
import asyncio
import datetime as dt

import pytest

from gate_harness import GateClock
from staged_broker import ACCOUNT, audit, audit_call, other, staged_stack

SCENARIOS = {}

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
    """One real stack, a sequence of requests, and what the broker saw."""

    def __init__(self, tmp_path, **kwargs):
        self.stack = staged_stack(tmp_path, **kwargs)
        self.api, self.broker, self.trader = self.stack.api, self.stack.broker, self.stack.trader
        self.replies = []

    async def do(self, awaitable):
        result = await awaitable
        self.replies.append(result)
        return result

    # the four doors ---------------------------------------------------------------------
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

    # what the broker does ------------------------------------------------------------------
    def fill(self, reply):
        """The exchange fills the (first) order of a placed reply completely."""
        placed = reply.obj[0] if isinstance(reply.obj, list) else reply.obj
        self.broker.fill(placed.order.orderId)

    def sent(self):
        return [(s.symbol, s.action, s.quantity, s.order_type, s.limit_price, s.aux_price,
                 s.trailing_percent, s.parent_id, s.transmit, s.tif, s.owner) for s in self.broker.sent]

    def working(self):
        return sorted(((s.symbol, s.action, s.quantity, s.order_type) for s in self.broker.working()), key=str)


def scenario(name, *, sent, cancels=(), replies=None, working=(), replayed_before=None, **stack_kwargs):
    """Register a scenario with the orders and cancels it puts at the broker, the success
    of each request (every one succeeds unless stated) and the book it leaves working.
    ``replayed_before``: the order the tree before the repairs sent in addition - a replay
    of a stale record, which no request of the scenario asked for."""
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = (function, stack_kwargs, list(sent), list(cancels), replies,
                           sorted(working, key=str), replayed_before)
        return function
    return register


# ---------------------------------------------------------------------------
# A. Exits with nothing in their way
# ---------------------------------------------------------------------------

@scenario('A01 plain close, direct MARKET', held=100, sent=[mkt('AUDIT', 'SELL', 100)],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.direct(audit(), 'SELL', 100)


@scenario('A02 partial close, direct LIMIT', held=100, sent=[lmt('AUDIT', 'SELL', 40, 9.5)],
          working=[('AUDIT', 'SELL', 40.0, 'LMT')])
async def _(run):
    await run.direct(audit(), 'SELL', 40, limit=9.5)


@scenario('A03 cover of a short, direct MARKET', other_held=-40, sent=[mkt('OTHER', 'BUY', 40)],
          working=[('OTHER', 'BUY', 40.0, 'MKT')])
async def _(run):
    await run.direct(other(), 'BUY', 40)


@scenario('A04 partial cover of a short, approve LIMIT', other_held=-40,
          sent=[lmt('OTHER', 'BUY', 15, 20.5, owner='proposal')], working=[('OTHER', 'BUY', 15.0, 'LMT')])
async def _(run):
    await run.approve(other(), 'BUY', 15, limit=20.5)


@scenario('A05 executor close: expressive, a strategy as owner, its own intent id', held=100,
          sent=[mkt('AUDIT', 'SELL', 100, owner='orb_audit')], working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.approve(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')


@scenario('A06 option close, direct MARKET', sent=[mkt('AUDIT', 'SELL', 3)],
          working=[('AUDIT', 'SELL', 3.0, 'MKT')])
async def _(run):
    run.broker.hold(audit_call(), 3)
    await run.direct(audit_call(), 'SELL', 3)


@scenario('A07 option partial close, approve LIMIT', sent=[lmt('AUDIT', 'SELL', 2, 2.0, owner='proposal')],
          working=[('AUDIT', 'SELL', 2.0, 'LMT')])
async def _(run):
    run.broker.hold(audit_call(), 3)
    await run.approve(audit_call(), 'SELL', 2, limit=2.0)


@scenario('A08 emergency close', held=100, sent=[mkt('AUDIT', 'SELL', 100, owner='orb_audit')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.emergency(audit(), 100, 'orb_audit')


@scenario('A09 resize trim', held=100, sent=[mkt('AUDIT', 'SELL', 40, owner='')],
          working=[('AUDIT', 'SELL', 40.0, 'MKT')])
async def _(run):
    await run.resize(audit(), 60)


@scenario('A10 a stop, a trailing stop and a take-profit that fit together', held=100, sent=[
    stp('AUDIT', 'SELL', 60, 8.25), trail('AUDIT', 'SELL', 20, 5.5), lmt('AUDIT', 'SELL', 20, 12.5, owner='', tif='GTC')],
    working=[('AUDIT', 'SELL', 60.0, 'STP'), ('AUDIT', 'SELL', 20.0, 'TRAIL'), ('AUDIT', 'SELL', 20.0, 'LMT')])
async def _(run):
    await run.protect(audit(), 'SELL', 60)
    await run.protect(audit(), 'SELL', 20, 'TRAIL', trailing_percent=5.5)
    await run.protect(audit(), 'SELL', 20, 'LMT', limit_price=12.5)


@scenario('A11 amount-sized exit, direct MARKET: 500 dollars at a bid of 9.98', held=100,
          sent=[mkt('AUDIT', 'SELL', 50)], working=[('AUDIT', 'SELL', 50.0, 'MKT')])
async def _(run):
    await run.direct(audit(), 'SELL', None, amount=500.0)


@scenario('A12 two exits in two instruments, one after the other', held=100, other_held=-40, sent=[
    mkt('AUDIT', 'SELL', 100), mkt('OTHER', 'BUY', 40, owner='proposal')],
    working=[('AUDIT', 'SELL', 100.0, 'MKT'), ('OTHER', 'BUY', 40.0, 'MKT')])
async def _(run):
    await run.direct(audit(), 'SELL', 100)
    await run.approve(other(), 'BUY', 40)


# ---------------------------------------------------------------------------
# B. Exits beside the caller's OWN working exits: they are cancelled, the exit goes out
# ---------------------------------------------------------------------------

@scenario('B01 direct close beside the operator\'s stop', held=100, cancels=[1],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100)], working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.direct(audit(), 'SELL', 100)


@scenario('B02 approve close beside the operator\'s stop and take-profit', held=100, cancels=[1, 2], sent=[
    stp('AUDIT', 'SELL', 60, 8.25), lmt('AUDIT', 'SELL', 40, 12.5, owner='', tif='GTC'),
    mkt('AUDIT', 'SELL', 100, owner='proposal')], working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 60)
    await run.protect(audit(), 'SELL', 40, 'LMT', limit_price=12.5)
    await run.approve(audit(), 'SELL', 100)


@scenario('B03 executor close beside the strategy\'s own stop', held=100, cancels=[1], sent=[
    stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit'), mkt('AUDIT', 'SELL', 100, owner='orb_audit')],
    working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    await run.approve(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')


@scenario('B04 emergency close beside the strategy\'s own stop', held=100, cancels=[1], sent=[
    stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit'), mkt('AUDIT', 'SELL', 100, owner='orb_audit')],
    working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    await run.emergency(audit(), 100, 'orb_audit')


@scenario('B05 a trailing stop replaces the operator\'s stop', held=100, cancels=[1], sent=[
    stp('AUDIT', 'SELL', 100, 8.25), trail('AUDIT', 'SELL', 100, 5.5)], working=[('AUDIT', 'SELL', 100.0, 'TRAIL')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.protect(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)


@scenario('B06 direct cover of a short beside the operator\'s buy stop', other_held=-40, cancels=[1], sent=[
    stp('OTHER', 'BUY', 40, 23.5), mkt('OTHER', 'BUY', 40)], working=[('OTHER', 'BUY', 40.0, 'MKT')])
async def _(run):
    await run.protect(other(), 'BUY', 40)
    await run.direct(other(), 'BUY', 40)


@scenario('B07 approve cover of a short beside the operator\'s buy stop', other_held=-40, cancels=[1], sent=[
    stp('OTHER', 'BUY', 40, 23.5), mkt('OTHER', 'BUY', 40, owner='proposal')], working=[('OTHER', 'BUY', 40.0, 'MKT')])
async def _(run):
    await run.protect(other(), 'BUY', 40)
    await run.approve(other(), 'BUY', 40)


@scenario('B08 option close beside the option\'s own stop', cancels=[1], sent=[
    stp('AUDIT', 'SELL', 3, 1.25), mkt('AUDIT', 'SELL', 3)], working=[('AUDIT', 'SELL', 3.0, 'MKT')])
async def _(run):
    run.broker.hold(audit_call(), 3)
    await run.protect(audit_call(), 'SELL', 3, aux_price=1.25)
    await run.direct(audit_call(), 'SELL', 3)


@scenario('B09 partial close that fits beside the stop: nothing is cancelled', held=100, sent=[
    stp('AUDIT', 'SELL', 60, 8.25), mkt('AUDIT', 'SELL', 40)],
    working=[('AUDIT', 'SELL', 60.0, 'STP'), ('AUDIT', 'SELL', 40.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 60)
    await run.direct(audit(), 'SELL', 40)


@scenario('B10 partial close that does not fit beside the stop: the stop is cancelled', held=100, cancels=[1], sent=[
    stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 40, owner='proposal')],
    working=[('AUDIT', 'SELL', 40.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.approve(audit(), 'SELL', 40)


@scenario('B11 a part-filled stop is replaced by a close of what is left', held=100, cancels=[1], sent=[
    stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 60)], working=[('AUDIT', 'SELL', 60.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.fill(1, 40)
    await run.direct(audit(), 'SELL', 60)


@scenario('B12 close, then protect: the pending close is cancelled for the stop', held=100, cancels=[1], sent=[
    mkt('AUDIT', 'SELL', 100, owner='proposal'), stp('AUDIT', 'SELL', 100, 8.25)],
    working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.approve(audit(), 'SELL', 100)
    await run.protect(audit(), 'SELL', 100)


# ---------------------------------------------------------------------------
# C. Exits beside ANOTHER owner's working exits: deferred, or sized around them
# ---------------------------------------------------------------------------

@scenario('C01 direct close beside a strategy\'s stop for everything: deferred', held=100, replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit')], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    await run.direct(audit(), 'SELL', 100)


@scenario('C02 approve close beside a strategy\'s stop for everything: deferred', held=100, replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit')], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    await run.approve(audit(), 'SELL', 100)


@scenario('C03 executor close beside the operator\'s stop for everything: deferred', held=100, replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25)], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.approve(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')


@scenario('C04 emergency close beside the operator\'s stop for everything: deferred', held=100, replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25)], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.emergency(audit(), 100, 'orb_audit')


@scenario('C05 direct close sized around a strategy\'s stop for 40', held=100, sent=[
    stp('AUDIT', 'SELL', 40, 8.25, owner='orb_audit'), mkt('AUDIT', 'SELL', 60)],
    working=[('AUDIT', 'SELL', 40.0, 'STP'), ('AUDIT', 'SELL', 60.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 40, owner='orb_audit')
    await run.direct(audit(), 'SELL', 100)


@scenario('C06 approve close: the operator\'s stop cancelled, sized around the strategy\'s', held=100, cancels=[2], sent=[
    stp('AUDIT', 'SELL', 40, 7.5, owner='orb_audit'), stp('AUDIT', 'SELL', 60, 8.25),
    mkt('AUDIT', 'SELL', 60, owner='proposal')],
    working=[('AUDIT', 'SELL', 40.0, 'STP'), ('AUDIT', 'SELL', 60.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 40, owner='orb_audit', aux_price=7.5)
    await run.protect(audit(), 'SELL', 60)
    await run.approve(audit(), 'SELL', 100)


@scenario('C07 resize beside a working stop: deferred, nothing changed', held=100, replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25)], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.resize(audit(), 60)


@scenario('C08 a close beside an earlier close whose receipt was lost: deferred', held=100, replies=[False, False],
          sent=[])
async def _(run):
    run.broker.lose_receipt(lambda sent: sent.order_type == 'MKT')
    await run.approve(audit(), 'SELL', 100, client_intent_id='lost-close')
    await run.direct(audit(), 'SELL', 100)


# ---------------------------------------------------------------------------
# D. Position-crossing orders: the reduction, then the opening half
# ---------------------------------------------------------------------------

@scenario('D01 direct flip, both halves', held=100, gate=True, sent=[
    mkt('AUDIT', 'SELL', 100), mkt('AUDIT', 'SELL', 50)],
    working=[('AUDIT', 'SELL', 100.0, 'MKT'), ('AUDIT', 'SELL', 50.0, 'MKT')])
async def _(run):
    await run.direct(audit(), 'SELL', 150)


@scenario('D02 direct flip beside the operator\'s stop, both halves', held=100, gate=True, cancels=[1], sent=[
    stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100), mkt('AUDIT', 'SELL', 50)],
    working=[('AUDIT', 'SELL', 100.0, 'MKT'), ('AUDIT', 'SELL', 50.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.direct(audit(), 'SELL', 150)


@scenario('D03 approve flip beside the operator\'s stop, both halves', held=100, gate=True, cancels=[1], sent=[
    stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal'),
    mkt('AUDIT', 'SELL', 50, owner='proposal')],
    working=[('AUDIT', 'SELL', 100.0, 'MKT'), ('AUDIT', 'SELL', 50.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.approve(audit(), 'SELL', 150)


@scenario('D04 direct flip, no gate: the reduction goes out, the opening half is refused', held=100, cancels=[1], sent=[
    stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100)], working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.direct(audit(), 'SELL', 150)


@scenario('D05 approve flip, no gate: the reduction goes out, the opening half is refused', held=100, cancels=[1],
          replies=[True, False], sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.approve(audit(), 'SELL', 150)


@scenario('D06 flip beside a strategy\'s stop for everything: the reduction is deferred, nothing is sent', held=100,
          gate=True, replies=[True, False, False], sent=[stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit')],
          working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    await run.direct(audit(), 'SELL', 150)
    await run.approve(audit(), 'SELL', 150)


@scenario('D07 cover that crosses a short beside the operator\'s buy stop, both halves', other_held=-40, gate=True,
          cancels=[1], sent=[stp('OTHER', 'BUY', 40, 23.5), mkt('OTHER', 'BUY', 40), mkt('OTHER', 'BUY', 10)],
          working=[('OTHER', 'BUY', 10.0, 'MKT'), ('OTHER', 'BUY', 40.0, 'MKT')])
async def _(run):
    await run.protect(other(), 'BUY', 40)
    await run.direct(other(), 'BUY', 50)


@scenario('D08 approve flip whose opening half gets no order id: the reduction stands', held=100, gate=True,
          cancels=[1], replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.no_order_id(nth=2)
    await run.approve(audit(), 'SELL', 150)


# ---------------------------------------------------------------------------
# E. A close that fails after it has cancelled the caller's exits - or, refused
#    for want of an order id, before it has cancelled anything (E01-E03, E08)
# ---------------------------------------------------------------------------

@scenario('E01 direct close, no order id: nothing is cancelled, nothing is sent', held=100, cancels=[],
          replies=[True, False], sent=[stp('AUDIT', 'SELL', 100, 8.25)], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.no_order_id()
    await run.direct(audit(), 'SELL', 100)


@scenario('E02 approve close, no order id', held=100, cancels=[], replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25)], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.no_order_id()
    await run.approve(audit(), 'SELL', 100)


@scenario('E03 emergency close, no order id', held=100, cancels=[], replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit')], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    run.broker.no_order_id()
    await run.emergency(audit(), 100, 'orb_audit')


@scenario('E04 direct close, receipt lost', held=100, cancels=[1], replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25)])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.lose_receipt(lambda sent: sent.order_type == 'MKT')
    await run.direct(audit(), 'SELL', 100)


@scenario('E05 approve close, receipt lost and the order arrived', held=100, cancels=[1], replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.lose_receipt(lambda sent: sent.order_type == 'MKT', reaches_broker=True)
    await run.approve(audit(), 'SELL', 100)


@scenario('E06 approve close rejected by the broker', held=100, cancels=[1, 2], replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal'),
                stp('AUDIT', 'SELL', 100, 8.25)],                 # the stop, put back (owner decision 4)
          working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.on_exchange(lambda sent: sent.order_type == 'MKT', run.broker.reject())
    await run.approve(audit(), 'SELL', 100)


@scenario('E07 executor close of two strategy exits, receipt lost', held=100, cancels=[1, 2], replies=[True, True, False],
          sent=[stp('AUDIT', 'SELL', 60, 8.25, owner='orb_audit'),
                lmt('AUDIT', 'SELL', 40, 12.5, owner='orb_audit', tif='GTC')])
async def _(run):
    await run.protect(audit(), 'SELL', 60, owner='orb_audit')
    await run.protect(audit(), 'SELL', 40, 'LMT', owner='orb_audit', limit_price=12.5)
    run.broker.lose_receipt(lambda sent: sent.order_type == 'MKT')
    await run.approve(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')


@scenario('E08 direct cover of a short, no order id', other_held=-40, cancels=[], replies=[True, False],
          sent=[stp('OTHER', 'BUY', 40, 23.5)], working=[('OTHER', 'BUY', 40.0, 'STP')])
async def _(run):
    await run.protect(other(), 'BUY', 40)
    run.broker.no_order_id()
    await run.direct(other(), 'BUY', 40)


@scenario('E09 flip whose reduction loses its receipt: the opening half is not attempted', held=100, gate=True,
          cancels=[1], replies=[True, False, False], sent=[stp('AUDIT', 'SELL', 100, 8.25)])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.lose_receipt(lambda sent: sent.order_type == 'MKT')
    await run.direct(audit(), 'SELL', 150)
    await run.approve(other(), 'SELL', 0)                  # and a malformed request after it sends nothing


# ---------------------------------------------------------------------------
# F. `protect`: the replacement fails and the cancelled exits are put back
#    (F02: refused before anything was cancelled, so there is nothing to put back)
# ---------------------------------------------------------------------------

@scenario('F01 replacement rejected: the stop is put back', held=100, cancels=[1], replies=[True, False], sent=[
    stp('AUDIT', 'SELL', 100, 8.25), trail('AUDIT', 'SELL', 100, 5.5), stp('AUDIT', 'SELL', 100, 8.25)],
    working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', run.broker.reject())
    await run.protect(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)


@scenario('F02 replacement gets no order id: the stop is never touched', held=100, cancels=[], replies=[True, False], sent=[
    stp('AUDIT', 'SELL', 100, 8.25)], working=[('AUDIT', 'SELL', 100.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.no_order_id()
    await run.protect(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)


@scenario('F03 replacement of two strategy exits rejected: both are put back', held=100, cancels=[1, 2],
          replies=[True, True, False], sent=[
              stp('AUDIT', 'SELL', 60, 8.25, owner='orb_audit'), lmt('AUDIT', 'SELL', 40, 12.5, owner='orb_audit', tif='GTC'),
              trail('AUDIT', 'SELL', 100, 5.5, owner='orb_audit'),
              stp('AUDIT', 'SELL', 60, 8.25, owner='orb_audit'), lmt('AUDIT', 'SELL', 40, 12.5, owner='orb_audit', tif='GTC')],
          working=[('AUDIT', 'SELL', 60.0, 'STP'), ('AUDIT', 'SELL', 40.0, 'LMT')])
async def _(run):
    await run.protect(audit(), 'SELL', 60, owner='orb_audit')
    await run.protect(audit(), 'SELL', 40, 'LMT', owner='orb_audit', limit_price=12.5)
    run.broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', run.broker.reject())
    await run.protect(audit(), 'SELL', 100, 'TRAIL', owner='orb_audit', trailing_percent=5.5)


@scenario('F04 replacement loses its receipt: nothing is put back', held=100, cancels=[1], replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25)])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.lose_receipt(lambda sent: sent.order_type == 'TRAIL')
    await run.protect(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)


@scenario('F05 a part-filled stop is put back for what was left of it', held=100, cancels=[1], replies=[True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), trail('AUDIT', 'SELL', 60, 5.5), stp('AUDIT', 'SELL', 60, 8.25)],
          working=[('AUDIT', 'SELL', 60.0, 'STP')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.fill(1, 40)
    run.broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', run.broker.reject())
    await run.protect(audit(), 'SELL', 60, 'TRAIL', trailing_percent=5.5)


def _sold_elsewhere_then_refused(run, left):
    """The verdict of F06 and G04: while the order is on its way shares are sold elsewhere, so
    that ``left`` are held, and the broker then refuses the order.

    (Until 2026-12-15 the position shrank by the replacement's OWN part fill: the trailing stop
    filled 30 and was then cancelled, which read as a rejection. A fill is acceptance - the
    owner's answer of that day: an order that has traded is never called rejected and the exits
    it replaced are not put back - so the two scenarios would no longer reach the restore they
    are about. What they hold is unchanged, row for row: two exits put back on a position that
    shrank, where the second re-placement cancels the first; and, in G04, that cancel is not
    replayed by a later refused request. The traded-then-ended replacement of two exits is
    ``tests/test_d52b_fill_is_acceptance.py``.)"""
    def verdict(trade):
        run.broker.hold(audit(), left)
        run.broker.reject()(trade)
    return verdict


@scenario('F06 two exits put back on a position that shrank: the second cancels the first', held=100,
          cancels=[1, 2, 4], replies=[True, True, False], sent=[
              stp('AUDIT', 'SELL', 60, 8.25), lmt('AUDIT', 'SELL', 40, 12.5, owner='', tif='GTC'),
              trail('AUDIT', 'SELL', 100, 5.5), stp('AUDIT', 'SELL', 60, 8.25),
              lmt('AUDIT', 'SELL', 40, 12.5, owner='', tif='GTC')],
          working=[('AUDIT', 'SELL', 40.0, 'LMT')])
async def _(run):
    await run.protect(audit(), 'SELL', 60)
    await run.protect(audit(), 'SELL', 40, 'LMT', limit_price=12.5)
    run.broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', _sold_elsewhere_then_refused(run, 70))
    await run.protect(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)


# ---------------------------------------------------------------------------
# G. After a placement that cancelled something: what the NEXT request sends
# ---------------------------------------------------------------------------

@scenario('G01 after an approve close filled: a refused protect of another instrument sends nothing', held=100,
          other_held=50, cancels=[1], replies=[True, True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal')],
          replayed_before=stp('AUDIT', 'SELL', 100, 8.25))
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.fill(await run.approve(audit(), 'SELL', 100))
    await run.do(run.api.place_standalone_order(other(), 'SELL', 50, 'STP'))          # no stop price


@scenario('G02 after an approve close replaced an older MARKET close: a refused protect sends nothing', held=100,
          other_held=50, cancels=[1], replies=[True, True, False],
          sent=[mkt('AUDIT', 'SELL', 25, owner='proposal'), mkt('AUDIT', 'SELL', 100, owner='proposal')],
          replayed_before=mkt('AUDIT', 'SELL', 25, owner='proposal'))
async def _(run):
    await run.approve(audit(), 'SELL', 25)
    run.fill(await run.approve(audit(), 'SELL', 100))
    await run.do(run.api.place_standalone_order(other(), 'SELL', 50, 'STP'))          # no stop price


@scenario('G03 after an approve close the broker rejected: a refused protect elsewhere sends nothing',
          held=100, other_held=50, cancels=[1, 2], replies=[True, False, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal'),
                stp('AUDIT', 'SELL', 100, 8.25)],                 # put back by the rejected close itself
          working=[('AUDIT', 'SELL', 100.0, 'STP')],
          replayed_before=stp('AUDIT', 'SELL', 100, 8.25))
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.on_exchange(lambda sent: sent.order_type == 'MKT', run.broker.reject())
    await run.approve(audit(), 'SELL', 100)                # UNKNOWN to the trader: an order was reserved
    await run.do(run.api.place_standalone_order(other(), 'SELL', 50, 'STP'))          # no stop price


@scenario('G04 after a restore cancelled its own re-placement: a refused protect sends nothing', held=100,
          other_held=50, cancels=[1, 2, 4], replies=[True, True, False, False], sent=[
              stp('AUDIT', 'SELL', 60, 8.25), lmt('AUDIT', 'SELL', 40, 12.5, owner='', tif='GTC'),
              trail('AUDIT', 'SELL', 100, 5.5), stp('AUDIT', 'SELL', 60, 8.25),
              lmt('AUDIT', 'SELL', 40, 12.5, owner='', tif='GTC')],
          working=[('AUDIT', 'SELL', 40.0, 'LMT')], replayed_before=stp('AUDIT', 'SELL', 60, 8.25))
async def _(run):
    await run.protect(audit(), 'SELL', 60)
    await run.protect(audit(), 'SELL', 40, 'LMT', limit_price=12.5)
    run.broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', _sold_elsewhere_then_refused(run, 70))
    await run.protect(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)
    await run.do(run.api.place_standalone_order(other(), 'SELL', 50, 'STP'))          # no stop price


@scenario('G05 after an approve close filled: a refused direct open of another instrument sends nothing', held=100,
          cancels=[1], replies=[True, True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.fill(await run.approve(audit(), 'SELL', 100))
    await run.direct(other(), 'BUY', 5)                    # no risk gate: refused


@scenario('G06 after an approve close filled: a protect elsewhere that the broker rejects puts nothing back',
          held=100, other_held=50, cancels=[1], replies=[True, True, False], sent=[
              stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal'),
              stp('OTHER', 'SELL', 50, 15.5)])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.fill(await run.approve(audit(), 'SELL', 100))
    run.broker.on_exchange(lambda sent: sent.symbol == 'OTHER', run.broker.reject())
    await run.protect(other(), 'SELL', 50, aux_price=15.5)


@scenario('G07 after an approve close filled: the exits of another instrument go out as asked', held=100,
          other_held=50, cancels=[1, 3], sent=[
              stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100, owner='proposal'),
              stp('OTHER', 'SELL', 50, 15.5), mkt('OTHER', 'SELL', 50), ],
          working=[('OTHER', 'SELL', 50.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.fill(await run.approve(audit(), 'SELL', 100))
    await run.protect(other(), 'SELL', 50, aux_price=15.5)
    await run.direct(other(), 'SELL', 50)


@scenario('G08 a refused close, then the same close again: the stop is cancelled once, the close goes out',
          held=100, cancels=[1], replies=[True, False, True],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100)], working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    run.broker.no_order_id()
    await run.direct(audit(), 'SELL', 100)
    await run.direct(audit(), 'SELL', 100)


@scenario('G10 after an approve close lost its receipt: a refused protect elsewhere sends nothing',
          held=100, other_held=50, cancels=[1], replies=[True, False, False], sent=[stp('AUDIT', 'SELL', 100, 8.25)])
async def _(run):
    # The same on both trees, for different reasons: before the repairs the stale record
    # WAS applied here, and its re-placement was deferred behind the close that may be working.
    await run.protect(audit(), 'SELL', 100)
    run.broker.lose_receipt(lambda sent: sent.order_type == 'MKT')
    await run.approve(audit(), 'SELL', 100)
    await run.do(run.api.place_standalone_order(other(), 'SELL', 50, 'STP'))          # no stop price


@scenario('G11 after a direct flip whose reduction cancelled the stop: a refused protect sends nothing', held=100,
          other_held=50, gate=True, cancels=[1], replies=[True, True, False],
          sent=[stp('AUDIT', 'SELL', 100, 8.25), mkt('AUDIT', 'SELL', 100), mkt('AUDIT', 'SELL', 50)],
          working=[('AUDIT', 'SELL', 100.0, 'MKT'), ('AUDIT', 'SELL', 50.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100)
    await run.direct(audit(), 'SELL', 150)
    await run.do(run.api.place_standalone_order(other(), 'SELL', 50, 'STP'))          # no stop price


@scenario('G12 an approve close that names what it cancelled, then the next close of another instrument', held=100,
          other_held=-40, cancels=[1, 3], sent=[
              stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit'), mkt('AUDIT', 'SELL', 100, owner='orb_audit'),
              stp('OTHER', 'BUY', 40, 23.5, owner='orb_audit'), mkt('OTHER', 'BUY', 40, owner='orb_audit')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT'), ('OTHER', 'BUY', 40.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    await run.approve(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')
    await run.protect(other(), 'BUY', 40, owner='orb_audit')
    await run.emergency(other(), 40, 'orb_audit')


@scenario('G13 after a restore cancelled the refused replacement: a refused protect elsewhere sends nothing',
          held=100, other_held=50, cancels=[1, 2], replies=[True, False, False], sent=[
              stp('AUDIT', 'SELL', 100, 8.25), trail('AUDIT', 'SELL', 100, 5.5), stp('AUDIT', 'SELL', 100, 8.25)],
          working=[('AUDIT', 'SELL', 100.0, 'STP')], replayed_before=trail('AUDIT', 'SELL', 100, 5.5))
async def _(run):
    # The replacement is refused with a validation error that leaves its status at
    # ValidationError: rejected for `protect`, still a working reduction for coordination.
    # Putting the stop back cancels it - a cancel of an order the restore had not placed.
    await run.protect(audit(), 'SELL', 100)
    run.broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', run.broker.reject(
        status='ValidationError', code=321, message='Error validating request: Missing order exchange'))
    await run.protect(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5)
    await run.do(run.api.place_standalone_order(other(), 'SELL', 50, 'STP'))          # no stop price


@scenario('G09 a refused approve close, then an emergency close of the same position', held=100, cancels=[1],
          replies=[True, False, True], sent=[stp('AUDIT', 'SELL', 100, 8.25, owner='orb_audit'),
                                             mkt('AUDIT', 'SELL', 100, owner='orb_audit')],
          working=[('AUDIT', 'SELL', 100.0, 'MKT')])
async def _(run):
    await run.protect(audit(), 'SELL', 100, owner='orb_audit')
    run.broker.no_order_id()
    await run.approve(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')
    await run.emergency(audit(), 100, 'orb_audit')


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------

def observe(name, tmp_path):
    """Run one scenario on a stack of its own: (success of each reply, their errors, the
    orders sent, the cancels, what is left working, the accounts the orders named)."""
    function, stack_kwargs = SCENARIOS[name][:2]

    async def go():
        run = Run(tmp_path, **stack_kwargs)
        try:
            await function(run)
            return ([reply.is_success() for reply in run.replies], [str(reply.error) for reply in run.replies],
                    run.sent(), list(run.broker.cancels), run.working(), {s.account for s in run.broker.sent})
        finally:
            run.stack.close()

    return asyncio.run(go())


@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker(name, tmp_path, monkeypatch):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one trading day, whatever the wall clock
    _function, _kwargs, sent, cancels, replies, working, _replayed_before = SCENARIOS[name]

    succeeded, errors, was_sent, was_cancelled, is_working, accounts = observe(name, tmp_path)

    assert succeeded == (replies if replies is not None else [True] * len(succeeded)), errors
    assert was_sent == sent
    assert was_cancelled == cancels
    assert is_working == working
    assert accounts <= {ACCOUNT}


def test_the_set_is_the_one_that_was_compared():
    """The size of the comparison the module docstring reports. A scenario dropped from it,
    or one more marked as differing, would otherwise go unnoticed."""
    assert len(SCENARIOS) == 68
    # 134 and 58 until fix unit D35: F02's re-placement is no longer sent, and five cancels
    # (E01, E02, E03, E08, F02) are no longer made (the module docstring's last section)
    # 133 until fix unit D36: E06 and G03 put the stop back after the broker's rejection
    assert sum(len(sent) for _f, _k, sent, *_rest in SCENARIOS.values()) == 135
    assert sum(len(cancels) for _f, _k, _s, cancels, *_rest in SCENARIOS.values()) == 53
    differing = sorted(name for name, row in SCENARIOS.items() if row[6] is not None)
    assert [name[:3] for name in differing] == ['G01', 'G02', 'G03', 'G04', 'G13']
    # what the base tree replayed was a copy of an order the scenario itself had placed
    # earlier and a later request of it had cancelled
    for name in differing:
        _function, _kwargs, sent, _cancels, _replies, _working, replayed = SCENARIOS[name]
        assert replayed in sent, name
    assert max(len(name) for name in SCENARIOS) <= 100, 'a longer name is not used as the test id'
