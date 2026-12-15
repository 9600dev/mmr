"""The exits of the retirement of ``debug``: what reaches the broker, before and after.

The owner retired the ``debug`` argument of the direct order path (decision 57
of 2026-12-13: "removed from the order path; argument accepted on the wire and
ignored with a warning"). The change is on the path every direct exit takes -
``mmr close``, ``mmr sell --quantity``, a cover - so one set of exits was sent
through the real stack on the tree before it (7986a417) and on the tree with
it, and what the recording broker was sent was compared. This file is that
set, with the orders written down, so that the comparison can be repeated and
goes on running. It has the shape of ``tests/test_exits_at_the_broker.py``.

Every scenario is run TWICE: as it is typed (``plain``) and with ``debug=True``
added to each direct request (``debug``). Every row is one order as it crossed
the IB adapter (``tests/staged_broker.py``; the RPC handler, the Trader, the
gates, the chokepoint, reduction coordination and the durable intent journal
above it are the real ones):

    (symbol, side, quantity, type, limit, stop / trailing amount, trailing percent,
     parent order, transmit, time in force, owner)

``cancels`` are the order ids the placement cancelled on the way.

THE RESULT OF THE COMPARISON (2026-12-15).

  * ``plain``: every scenario put exactly these orders and cancels at the
    broker on both trees. A request that does not carry the flag is the
    request it was.
  * ``debug``: on this tree every scenario puts the SAME rows at the broker as
    its ``plain`` run - that is the rule, and the test. On the tree before,
    the scenarios that name a limit differed, and these are all the
    differences there are:

      - a SELL exit with a limit went out ten per cent above it (12.00 as
        13.20, 9.50 as 10.45, an option's 2.00 as 2.20) and a BUY cover at
        0.81 of it (20.50 as 16.61): the exit is now built at the limit it
        names, nearer the market. The reduction of a position-crossing order
        is built by the same call and changed the same way, and so did its
        opening half;
      - under a cent the shaded price rounded to no price: a BUY cover at
        0.006 and a SELL exit at 0.004 were refused as malformed before
        anything was sent or cancelled, and the caller's own working stop
        beside them stayed. They are now built at their limit and placed, and
        placing a reduction cancels the caller's own working exits to make
        room - what the same order without the flag does on both trees (its
        ``plain`` run).

    Both are what the owner's answer says: "argument accepted on the wire and
    ignored with a warning" - the order is the order it would be without the
    flag. MARKET orders, amount sizing, the deferral behind another owner's
    stop, ``reduce_only`` and the expressive path (which never had the flag)
    are the same on both trees with the flag as without.

No exit that was sent before is refused, delayed, shrunk or resized, and no
protective order that stays working for a request without the flag is
cancelled for one with it.
"""
import asyncio
import logging

import pytest

from staged_broker import audit, audit_call, other, staged_stack

KEY = 'server-secret'
RETIRED = 'debug is retired and ignored: the order is built at the price asked for'
SCENARIOS = {}


class Run:
    """One real stack, a sequence of requests, and what the broker saw."""

    def __init__(self, tmp_path, flag, **kwargs):
        self.stack = staged_stack(tmp_path, gate=True, **kwargs)
        self.api, self.broker, self.trader = self.stack.api, self.stack.broker, self.stack.trader
        self.flag = dict(flag)
        self.replies = []
        self.flagged = 0

    async def do(self, awaitable):
        result = await awaitable
        self.replies.append(result)
        return result

    def tier_on(self, threshold=100.0):
        """The approver tier, with a key configured that no request here supplies."""
        self.trader.approver_required_above_usd = threshold
        self.trader.approver_key = KEY

    def direct(self, contract, action, quantity=None, *, amount=None, limit=None, **kwargs):
        """`mmr buy` / `sell` / `close`: the direct path, with this run's flag. A MARKET
        order unless a limit is given."""
        self.flagged += bool(self.flag)
        return self.api.place_order_simple(contract, action, amount, quantity, limit,
                                           market_order=limit is None, **self.flag, **kwargs)

    def sent(self):
        return [(s.symbol, s.action, s.quantity, s.order_type, s.limit_price, s.aux_price,
                 s.trailing_percent, s.parent_id, s.transmit, s.tif, s.owner) for s in self.broker.sent]


def scenario(name, *, sent, cancels=(), replies=None, **stack_kwargs):
    """Register a scenario with the orders and cancels it puts at the broker - with the
    flag and without. ``replies`` is the success of each request in turn (every one
    succeeds unless stated)."""
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = (function, stack_kwargs, list(sent), list(cancels), replies)
        return function
    return register


# ---------------------------------------------------------------------------
# A plain close and a partial close
# ---------------------------------------------------------------------------

@scenario('plain close, LIMIT', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.direct(audit(), 'SELL', 100, limit=12.0))


@scenario('plain close, MARKET', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.direct(audit(), 'SELL', 100))


@scenario('partial close, LIMIT', held=100, sent=[
    ('AUDIT', 'SELL', 40.0, 'LMT', 9.5, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.direct(audit(), 'SELL', 40, limit=9.5))


@scenario('cover of a short, LIMIT', other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'LMT', 20.5, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.direct(other(), 'BUY', 40, limit=20.5))


@scenario('partial cover of a short, LIMIT', other_held=-40, sent=[
    ('OTHER', 'BUY', 15.0, 'LMT', 20.5, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.direct(other(), 'BUY', 15, limit=20.5))


@scenario('what `mmr close` sends: MARKET, reduce-only', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.direct(audit(), 'SELL', 100, reduce_only=True))


@scenario('amount-sized exit at a LIMIT: 500 dollars at a bid of 9.98', held=100, sent=[
    ('AUDIT', 'SELL', 50.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.direct(audit(), 'SELL', None, amount=500.0, limit=12.0))


@scenario('option close, LIMIT', sent=[
    ('AUDIT', 'SELL', 3.0, 'LMT', 2.0, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.broker.hold(audit_call(), 3)
    await run.do(run.direct(audit_call(), 'SELL', 3, limit=2.0))


# ---------------------------------------------------------------------------
# An exit beside a working stop
# ---------------------------------------------------------------------------

@scenario('close at a LIMIT beside its own working stop: the stop is displaced', held=100, cancels=[1], sent=[
    ('AUDIT', 'SELL', 100.0, 'STP', None, 8.25, None, 0, True, 'GTC', ''),
    ('AUDIT', 'SELL', 100.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25))
    await run.do(run.direct(audit(), 'SELL', 100, limit=12.0))


@scenario('cover at a LIMIT beside its own working stop: the stop is displaced', other_held=-40, cancels=[1], sent=[
    ('OTHER', 'BUY', 40.0, 'STP', None, 24.0, None, 0, True, 'GTC', ''),
    ('OTHER', 'BUY', 40.0, 'LMT', 20.5, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.api.place_standalone_order(other(), 'BUY', 40, 'STP', aux_price=24.0))
    await run.do(run.direct(other(), 'BUY', 40, limit=20.5))


@scenario('close at a LIMIT beside a strategy stop: deferred, the stop left working', held=100,
          replies=[True, False], sent=[
              ('AUDIT', 'SELL', 100.0, 'STP', None, 8.25, None, 0, True, 'GTC', 'orb_audit')])
async def _(run):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25,
                                                order_ref='orb_audit'))
    await run.do(run.direct(audit(), 'SELL', 100, limit=12.0))


# ---------------------------------------------------------------------------
# The reduction half of a position-crossing order
# ---------------------------------------------------------------------------

@scenario('flip of a long at a LIMIT: the reduction, then the opening half', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'global'),
    ('AUDIT', 'SELL', 50.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.direct(audit(), 'SELL', 150, limit=12.0))


@scenario('flip of a short at a LIMIT: the reduction, then the opening half', other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'LMT', 20.5, None, None, 0, True, 'DAY', 'global'),
    ('OTHER', 'BUY', 20.0, 'LMT', 20.5, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.direct(other(), 'BUY', 60, limit=20.5))


@scenario('flip at a LIMIT where an opening needs a proposal: the reduction alone', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.trader.require_proposal_approval = True
    await run.do(run.direct(audit(), 'SELL', 150, limit=12.0))


@scenario('flip at a LIMIT with the approver tier on and no key: the reduction alone', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    await run.do(run.direct(audit(), 'SELL', 150, limit=12.0))


# ---------------------------------------------------------------------------
# A strategy's close
# ---------------------------------------------------------------------------

@scenario('a strategy\'s close on the direct path: a LIMIT under its own name', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'orb_audit')])
async def _(run):
    await run.do(run.direct(audit(), 'SELL', 100, limit=12.0, algo_name='orb_audit',
                            client_intent_id='close:orb_audit:100:1'))


@scenario('a strategy\'s close beside its own stop on the direct path: the stop is displaced', held=100,
          cancels=[1], sent=[
              ('AUDIT', 'SELL', 100.0, 'STP', None, 8.25, None, 0, True, 'GTC', 'orb_audit'),
              ('AUDIT', 'SELL', 100.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'orb_audit')])
async def _(run):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25,
                                                order_ref='orb_audit'))
    await run.do(run.direct(audit(), 'SELL', 100, limit=12.0, algo_name='orb_audit'))


@scenario('the executor\'s close: the expressive path, which never had the flag', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'orb_audit')])
async def _(run):
    await run.do(run.api.place_expressive_order(
        audit(), 'SELL', 100, {'order_type': 'LIMIT', 'limit_price': 12.0}, algo_name='orb_audit',
        client_intent_id='close:orb_audit:100:1'))


# ---------------------------------------------------------------------------
# Under a cent: the exits the flag used to refuse
# ---------------------------------------------------------------------------

@scenario('cover at 0.006 beside its own working stop: placed, the stop displaced', other_held=-40,
          cancels=[1], sent=[
              ('OTHER', 'BUY', 40.0, 'STP', None, 24.0, None, 0, True, 'GTC', ''),
              ('OTHER', 'BUY', 40.0, 'LMT', 0.006, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.api.place_standalone_order(other(), 'BUY', 40, 'STP', aux_price=24.0))
    await run.do(run.direct(other(), 'BUY', 40, limit=0.006))


@scenario('close at 0.004 beside its own working stop: placed, the stop displaced', held=100,
          cancels=[1], sent=[
              ('AUDIT', 'SELL', 100.0, 'STP', None, 8.25, None, 0, True, 'GTC', ''),
              ('AUDIT', 'SELL', 100.0, 'LMT', 0.004, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25))
    await run.do(run.direct(audit(), 'SELL', 100, limit=0.004))


@scenario('cover at 0.006 beside a strategy stop: deferred, the stop left working', other_held=-40,
          replies=[True, False], sent=[
              ('OTHER', 'BUY', 40.0, 'STP', None, 24.0, None, 0, True, 'GTC', 'orb_audit')])
async def _(run):
    await run.do(run.api.place_standalone_order(other(), 'BUY', 40, 'STP', aux_price=24.0,
                                                order_ref='orb_audit'))
    await run.do(run.direct(other(), 'BUY', 40, limit=0.006))


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('flag', [{}, {'debug': True}], ids=['plain', 'debug'])
@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker(tmp_path, caplog, name, flag):
    """With the flag and without: the same orders, the same cancels, the same answers.
    With it, one WARNING per direct request, and nothing else."""
    function, stack_kwargs, sent, cancels, replies = SCENARIOS[name]
    run = Run(tmp_path, flag, **stack_kwargs)
    try:
        with caplog.at_level(logging.WARNING):
            asyncio.run(function(run))
        assert run.sent() == sent
        assert run.broker.cancels == cancels
        assert [reply.is_success() for reply in run.replies] == (replies or [True] * len(run.replies)), [
            reply.error for reply in run.replies]
        told = [record for record in caplog.records
                if record.levelno == logging.WARNING and RETIRED in record.getMessage()]
        assert len(told) == run.flagged
    finally:
        run.stack.close()


def test_the_set_holds_the_five_kinds_of_exit():
    """A plain close, a partial close, an exit beside a working stop, the reduction half
    of a position-crossing order and a strategy's close - each at a LIMIT, the only thing
    the flag ever touched - and the exits under a cent that the flag used to refuse."""
    names = list(SCENARIOS)
    for words in ('plain close, LIMIT', 'partial close, LIMIT', 'beside its own working stop',
                  'the reduction, then the opening half', 'a strategy\'s close', 'at 0.006', 'at 0.004'):
        assert any(words in name for name in names), words
    assert len(names) >= 20
