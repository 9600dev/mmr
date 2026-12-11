"""What an exit is when it reaches the broker: the differential check of BUG-61's fixes, kept.

Two repairs were made on 2026-12-11: ``order_notional`` no longer reports a
product that underflows as a valuation of zero, and ``debug=True`` shades a BUY
limit once instead of twice. Both sit on the order path, so before they were
accepted one set of scenarios was run through the real stack on the tree
before them (768b2d5) and on the tree after, and what the recording broker was
sent was compared. This file is that set, with the orders written down, so that
the comparison can be repeated and goes on running.

Every row is one order as it crossed the IB adapter (``tests/staged_broker.py``;
the RPC handler, the Trader, the gates, the chokepoint, reduction coordination
and the durable intent journal above it are the real ones):

    (symbol, side, quantity, type, limit, stop / trailing amount, trailing percent,
     parent order, transmit, time in force, owner)

``cancels`` are the order ids the placement cancelled on the way.

THE RESULT OF THE COMPARISON. On 768b2d5 every scenario here produces exactly
these orders and cancels, with one exception that the fix intends and this
file marks ``# 0.81x before``: the limit price of a BUY LIMIT built with
``debug=True`` (16.20 for a limit of 20.00, now 18.00). Nothing else about
those orders differs, and no order without ``debug`` differs at all - in
particular none of the thirteen exits whose own value underflows, for which
the only thing that changed is the ``notional_evaluable`` flag of their audit
row. To repeat it: copy this file into a checkout of 768b2d5 and run it; the
seven scenarios with a marked row fail on that row's limit price (16.2 or
1.62 where 18.0 or 1.8 is written), the other forty-one pass.

What the fixes newly REFUSE is not here: these are exits, the flips that
contain one (with the opening half the gates let through), and the bracket
whose legs are exits by construction. For the refusals see
``tests/test_notional_underflow_paths.py`` and ``tests/test_debug_limit_shading.py``.
"""
import asyncio
import datetime as dt

import pytest

from gate_harness import GateClock
from staged_broker import ACCOUNT, audit, audit_call, other, staged_stack
from trader.data.proposal_store import ProposalStore
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.risk_gate import RiskLimits

TINY = 1e-200                  # shares, and the price of one: an order whose value rounds to zero
KEY = 'server-secret'
SCENARIOS = {}


class Run:
    """One real stack, a sequence of requests, and what the broker saw."""

    def __init__(self, tmp_path, **kwargs):
        self.stack = staged_stack(tmp_path, gate=True, **kwargs)
        self.api, self.broker, self.trader = self.stack.api, self.stack.broker, self.stack.trader
        self.replies = []

    async def do(self, awaitable):
        result = await awaitable
        self.replies.append(result)
        return result

    def tier_on(self, threshold=100.0):
        """The approver tier, with a key configured that no request here supplies."""
        self.trader.approver_required_above_usd = threshold
        self.trader.approver_key = KEY

    def quote(self, contract, price):
        self.broker.quote(contract, bid=price, ask=price, last=price)

    def sent(self):
        return [(s.symbol, s.action, s.quantity, s.order_type, s.limit_price, s.aux_price,
                 s.trailing_percent, s.parent_id, s.transmit, s.tif, s.owner) for s in self.broker.sent]


def direct(run, contract, action, quantity=None, *, amount=None, limit=None, **kwargs):
    """`mmr buy` / `sell` / `close`: the direct path. A MARKET order unless a limit is given."""
    return run.api.place_order_simple(contract, action, amount, quantity, limit,
                                      market_order=limit is None, **kwargs)


def expressive(run, contract, action, quantity, spec=None, *, limit=None, owner='global', **kwargs):
    """`approve` and the AutoExecutor: the expressive path."""
    if spec is None:
        spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
    return run.api.place_expressive_order(contract, action, quantity, spec, algo_name=owner, **kwargs)


def approved_amount(run, action, amount):
    """An APPROVED proposal for a MARKET order sized by an amount, and the request that names it."""
    run.trader.require_proposal_approval = True
    store = ProposalStore(run.trader.duckdb_path)
    proposal = TradeProposal(symbol='AUDIT', action=action, amount=amount, sec_type='STK',
                             execution=ExecutionSpec(order_type='MARKET'), metadata={'con_id': 100})
    pid = store.add(proposal)
    assert store.try_transition(pid, 'PENDING', 'APPROVED')
    return dict(contract=audit(), action=action, execution_spec=proposal.execution.to_dict(),
                algo_name='proposal', client_intent_id=f'proposal:{pid}', proposal_id=pid)


def scenario(name, *, sent, cancels=(), replies=None, **stack_kwargs):
    """Register a scenario with the orders and cancels it puts at the broker. ``replies``
    is the success of each request in turn (every one succeeds unless stated)."""
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = (function, stack_kwargs, list(sent), list(cancels), replies)
        return function
    return register


# ---------------------------------------------------------------------------
# Ordinary exits
# ---------------------------------------------------------------------------

@scenario('plain close, direct MARKET', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, audit(), 'SELL', 100))


@scenario('partial close, direct LIMIT', held=100, sent=[
    ('AUDIT', 'SELL', 40.0, 'LMT', 9.5, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, audit(), 'SELL', 40, limit=9.5))


@scenario('cover of a short, direct MARKET', other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, other(), 'BUY', 40))


@scenario('partial cover of a short, direct LIMIT', other_held=-40, sent=[
    ('OTHER', 'BUY', 15.0, 'LMT', 20.5, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, other(), 'BUY', 15, limit=20.5))


@scenario('cover of a short, expressive LIMIT', other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'LMT', 20.2, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(expressive(run, other(), 'BUY', 40, limit=20.2))


@scenario('close beside its own working stop: the stop is displaced', held=100, cancels=[1], sent=[
    ('AUDIT', 'SELL', 100.0, 'STP', None, 8.25, None, 0, True, 'GTC', ''),
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25))
    await run.do(direct(run, audit(), 'SELL', 100))


@scenario('close beside a strategy stop: deferred, the stop left working', held=100, replies=[True, False], sent=[
    ('AUDIT', 'SELL', 100.0, 'STP', None, 8.25, None, 0, True, 'GTC', 'orb_audit')])
async def _(run):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25,
                                                order_ref='orb_audit'))
    await run.do(direct(run, audit(), 'SELL', 100))


@scenario('flip, direct MARKET: the reduction, then the opening half', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'global'),
    ('AUDIT', 'SELL', 50.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, audit(), 'SELL', 150))


@scenario('flip, expressive LIMIT: the reduction, then the opening half', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'LMT', 9.9, None, None, 0, True, 'DAY', 'global'),
    ('AUDIT', 'SELL', 50.0, 'LMT', 9.9, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(expressive(run, audit(), 'SELL', 150, limit=9.9))


@scenario('executor-style close: expressive, a strategy as owner, its own intent id', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'orb_audit')])
async def _(run):
    await run.do(expressive(run, audit(), 'SELL', 100, owner='orb_audit',
                            client_intent_id='close:orb_audit:100:1'))


@scenario('option close, direct MARKET', sent=[
    ('AUDIT', 'SELL', 3.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.broker.hold(audit_call(), 3)
    await run.do(direct(run, audit_call(), 'SELL', 3))


@scenario('option partial close, expressive LIMIT', sent=[
    ('AUDIT', 'SELL', 2.0, 'LMT', 2.0, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.broker.hold(audit_call(), 3)
    await run.do(expressive(run, audit_call(), 'SELL', 2, limit=2.0))


@scenario('standalone stop, trailing stop and take-profit', held=100, sent=[
    ('AUDIT', 'SELL', 60.0, 'STP', None, 8.25, None, 0, True, 'GTC', ''),
    ('AUDIT', 'SELL', 20.0, 'TRAIL', None, None, 5.5, 0, True, 'GTC', ''),
    ('AUDIT', 'SELL', 20.0, 'LMT', 12.5, None, None, 0, True, 'GTC', '')])
async def _(run):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 60, 'STP', aux_price=8.25))
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 20, 'TRAIL', trailing_percent=5.5))
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 20, 'LMT', limit_price=12.5))


@scenario('bracket entry: its two legs are exits by construction', sent=[
    ('AUDIT', 'BUY', 37.0, 'LMT', 10.0, None, None, 0, False, 'DAY', 'global'),
    ('AUDIT', 'SELL', 37.0, 'LMT', 12.5, None, None, 1, False, 'GTC', 'global'),
    ('AUDIT', 'SELL', 37.0, 'STP', None, 8.25, None, 1, True, 'GTC', 'global')])
async def _(run):
    await run.do(expressive(run, audit(), 'BUY', 37, {
        'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
        'take_profit_price': 12.5, 'stop_loss_price': 8.25}))


@scenario('resize trim', held=100, sent=[
    ('AUDIT', 'SELL', 40.0, 'MKT', None, None, None, 0, True, 'DAY', '')])
async def _(run):
    await run.do(run.api.resize_position(audit(), 60))


@scenario('emergency close', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'orb_audit')])
async def _(run):
    await run.do(run.api.emergency_close_position(100, 100.0, 'orb_audit', 'emergency:probe'))


@scenario('amount-sized exit, direct MARKET: 500 dollars at a bid of 9.98', held=100, sent=[
    ('AUDIT', 'SELL', 50.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, audit(), 'SELL', None, amount=500.0))


# ---------------------------------------------------------------------------
# The same with the approver tier on at 100 dollars and no key
# ---------------------------------------------------------------------------

@scenario('tier on: plain close needs no key', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    await run.do(direct(run, audit(), 'SELL', 100))


@scenario('tier on: cover needs no key', other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    await run.do(direct(run, other(), 'BUY', 40))


@scenario('tier on: flip - the reduction is placed, the opening half needs the key', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    await run.do(direct(run, audit(), 'SELL', 150))


@scenario('tier on: executor-style close', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'orb_audit')])
async def _(run):
    run.tier_on()
    await run.do(expressive(run, audit(), 'SELL', 100, owner='orb_audit'))


@scenario('tier on: option close', sent=[
    ('AUDIT', 'SELL', 3.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    run.broker.hold(audit_call(), 3)
    await run.do(direct(run, audit_call(), 'SELL', 3))


# ---------------------------------------------------------------------------
# Exits whose own value underflows: 1e-200 shares at a price of 1e-200
# ---------------------------------------------------------------------------

@scenario('underflow: part of a long, direct MARKET, tier on', held=100, sent=[
    ('AUDIT', 'SELL', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    run.quote(audit(), TINY)
    await run.do(direct(run, audit(), 'SELL', TINY))


@scenario('underflow: part of a long, direct LIMIT at a tiny price, tier on', held=100, sent=[
    ('AUDIT', 'SELL', TINY, 'LMT', TINY, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    await run.do(direct(run, audit(), 'SELL', TINY, limit=TINY))


@scenario('underflow: part of a short, direct MARKET, tier on', other_held=-40, sent=[
    ('OTHER', 'BUY', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    run.quote(other(), TINY)
    await run.do(direct(run, other(), 'BUY', TINY))


@scenario('underflow: part of a long, expressive MARKET, tier on', held=100, sent=[
    ('AUDIT', 'SELL', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    run.quote(audit(), TINY)
    await run.do(expressive(run, audit(), 'SELL', TINY))


@scenario('underflow: standalone stop of a tiny size at a tiny price', held=100, sent=[
    ('AUDIT', 'SELL', TINY, 'STP', None, TINY, None, 0, True, 'GTC', '')])
async def _(run):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', TINY, 'STP', aux_price=TINY))


@scenario('underflow: the whole of a tiny long, direct MARKET, tier on', held=TINY, sent=[
    ('AUDIT', 'SELL', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    run.quote(audit(), TINY)
    await run.do(direct(run, audit(), 'SELL', TINY))


@scenario('underflow: exit beside its own working stop', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'STP', None, 8.25, None, 0, True, 'GTC', ''),
    ('AUDIT', 'SELL', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25))
    run.quote(audit(), TINY)
    await run.do(direct(run, audit(), 'SELL', TINY))


@scenario('underflow: emergency close of a tiny long', held=TINY, sent=[
    ('AUDIT', 'SELL', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'orb_audit')])
async def _(run):
    run.quote(audit(), TINY)
    await run.do(run.api.emergency_close_position(100, TINY, 'orb_audit', 'emergency:tiny'))


@scenario('underflow: resize trim of a tiny long', held=3 * TINY, sent=[
    ('AUDIT', 'SELL', 2 * TINY, 'MKT', None, None, None, 0, True, 'DAY', '')])
async def _(run):
    run.quote(audit(), TINY)
    await run.do(run.api.resize_position(audit(), TINY))


@scenario('underflow: option close at a premium of 1e-300, tier on', sent=[
    ('AUDIT', 'SELL', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.tier_on()
    run.broker.hold(audit_call(), 3)
    run.quote(audit_call(), 1e-300)
    await run.do(direct(run, audit_call(), 'SELL', TINY))


@scenario('underflow: executor-style close with its own intent id, tier on', held=100, sent=[
    ('AUDIT', 'SELL', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'orb_audit')])
async def _(run):
    run.tier_on()
    run.quote(audit(), TINY)
    await run.do(expressive(run, audit(), 'SELL', TINY, owner='orb_audit',
                            client_intent_id='close:orb_audit:100:2'))


@scenario('underflow: exit on a day that holds an open nobody could value, turnover cap on', other_held=30, sent=[
    ('AUDIT', 'BUY', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'global'),
    ('OTHER', 'SELL', 30.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.trader.risk_gate.limits = RiskLimits(max_daily_open_notional=1_000_000.0)
    run.quote(audit(), TINY)
    await run.do(direct(run, audit(), 'BUY', TINY))
    await run.do(direct(run, other(), 'SELL', 30))


@scenario('underflow: exit under an approved amount, approval required', held=100, sent=[
    ('AUDIT', 'SELL', TINY, 'MKT', None, None, None, 0, True, 'DAY', 'proposal')])
async def _(run):
    run.quote(audit(), TINY)
    await run.do(run.api.place_expressive_order(quantity=TINY, **approved_amount(run, 'SELL', 500.0)))


# ---------------------------------------------------------------------------
# debug=True
# ---------------------------------------------------------------------------

@scenario('debug: SELL LIMIT close', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'LMT', 13.2, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, audit(), 'SELL', 100, limit=12.0, debug=True))


@scenario('debug: BUY LIMIT cover of a short', other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'LMT', 18.0, None, None, 0, True, 'DAY', 'global')])       # 0.81x before: 16.2
async def _(run):
    await run.do(direct(run, other(), 'BUY', 40, limit=20.0, debug=True))


@scenario('debug: BUY MARKET cover of a short', other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, other(), 'BUY', 40, debug=True))


@scenario('debug: SELL MARKET close', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, audit(), 'SELL', 100, debug=True))


@scenario('debug: BUY LIMIT flip of a short, both halves', other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'LMT', 18.0, None, None, 0, True, 'DAY', 'global'),        # 0.81x before: 16.2
    ('OTHER', 'BUY', 20.0, 'LMT', 18.0, None, None, 0, True, 'DAY', 'global')])       # 0.81x before: 16.2
async def _(run):
    await run.do(direct(run, other(), 'BUY', 60, limit=20.0, debug=True))


@scenario('debug: SELL LIMIT flip of a long, both halves', held=100, sent=[
    ('AUDIT', 'SELL', 100.0, 'LMT', 13.2, None, None, 0, True, 'DAY', 'global'),
    ('AUDIT', 'SELL', 50.0, 'LMT', 13.2, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, audit(), 'SELL', 150, limit=12.0, debug=True))


@scenario('debug: amount-sized BUY LIMIT cover: 400 dollars at an ask of 20.10', other_held=-40, sent=[
    ('OTHER', 'BUY', 19.0, 'LMT', 18.0, None, None, 0, True, 'DAY', 'global')])       # 0.81x before: 16.2
async def _(run):
    await run.do(direct(run, other(), 'BUY', None, amount=400.0, limit=20.0, debug=True))


@scenario('no debug: BUY LIMIT cover and SELL LIMIT close', held=100, other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'LMT', 20.0, None, None, 0, True, 'DAY', 'global'),
    ('AUDIT', 'SELL', 100.0, 'LMT', 12.0, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    await run.do(direct(run, other(), 'BUY', 40, limit=20.0))
    await run.do(direct(run, audit(), 'SELL', 100, limit=12.0))


@scenario('debug: BUY LIMIT cover of a short, tier on, no key', other_held=-40, sent=[
    ('OTHER', 'BUY', 40.0, 'LMT', 18.0, None, None, 0, True, 'DAY', 'global')])       # 0.81x before: 16.2
async def _(run):
    run.tier_on()
    await run.do(direct(run, other(), 'BUY', 40, limit=20.0, debug=True))


@scenario('debug: amount-sized BUY LIMIT cover, approval required', other_held=-40, sent=[
    ('OTHER', 'BUY', 19.0, 'LMT', 18.0, None, None, 0, True, 'DAY', 'global')])       # 0.81x before: 16.2
async def _(run):
    run.trader.require_proposal_approval = True
    await run.do(direct(run, other(), 'BUY', None, amount=400.0, limit=20.0, debug=True))


@scenario('debug: amount-sized SELL MARKET close, approval required', held=100, sent=[
    ('AUDIT', 'SELL', 50.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')])
async def _(run):
    run.trader.require_proposal_approval = True
    await run.do(direct(run, audit(), 'SELL', None, amount=500.0, debug=True))


@scenario('debug: BUY LIMIT cover beside its own working stop', other_held=-40, cancels=[1], sent=[
    ('OTHER', 'BUY', 40.0, 'STP', None, 24.0, None, 0, True, 'GTC', ''),
    ('OTHER', 'BUY', 40.0, 'LMT', 18.0, None, None, 0, True, 'DAY', 'global')])       # 0.81x before: 16.2
async def _(run):
    await run.do(run.api.place_standalone_order(other(), 'BUY', 40, 'STP', aux_price=24.0))
    await run.do(direct(run, other(), 'BUY', 40, limit=20.0, debug=True))


@scenario('debug: BUY LIMIT cover of a short option', sent=[
    ('AUDIT', 'BUY', 3.0, 'LMT', 1.8, None, None, 0, True, 'DAY', 'global')])         # 0.81x before: 1.62
async def _(run):
    run.broker.hold(audit_call(), -3)
    await run.do(direct(run, audit_call(), 'BUY', 3, limit=2.0, debug=True))


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker(name, tmp_path, monkeypatch):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one trading day, whatever the wall clock
    function, stack_kwargs, sent, cancels, replies = SCENARIOS[name]

    async def go():
        run = Run(tmp_path, **stack_kwargs)
        try:
            await function(run)
            return ([reply.is_success() for reply in run.replies], [reply.error for reply in run.replies],
                    run.sent(), list(run.broker.cancels), {s.account for s in run.broker.sent})
        finally:
            run.stack.close()

    succeeded, errors, was_sent, was_cancelled, accounts = asyncio.run(go())

    assert succeeded == (replies if replies is not None else [True] * len(succeeded)), errors
    assert was_sent == sent
    assert was_cancelled == cancels
    assert accounts <= {ACCOUNT}


def test_the_set_is_the_one_that_was_compared():
    """48 scenarios, 61 orders at the broker, two cancels: the size of the comparison the
    module docstring reports. A scenario dropped from it would otherwise go unnoticed."""
    assert len(SCENARIOS) == 48
    assert sum(len(sent) for _f, _k, sent, _c, _r in SCENARIOS.values()) == 61
    assert sum(len(cancels) for _f, _k, _s, cancels, _r in SCENARIOS.values()) == 2
