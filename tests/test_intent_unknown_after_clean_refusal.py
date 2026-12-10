"""A lost reply, a clean refusal, and an executor that can never open again (BUG-85; register G56).

The auto-executor opens through ``sdk.approve`` -> the ``place_expressive_order``
RPC. When that RPC outlives the SDK's 30 s budget - a stalled event loop
(BUG-68), a quote wait under the order lock (BUG-66), or simply the sum of the
bounded waits - the executor sees a timeout and files its OPEN intent UNKNOWN:
correct, it cannot know. The request is still executed by the trader. If the
trader then REFUSES it cleanly (the risk gate, say), its own journal holds the
proof that nothing was sent - the claim ends ``REJECTED`` with no reserved
order, and the reply that was lost said ``not_submitted`` - but nothing the
executor can read says so: ``execution_snapshot.retry_safe`` is true only for
a ``RETRYABLE`` claim (``trading_runtime.py:3282``).

The documented contract says the executor resolves such an OPEN itself ("approve
was called and the complete intent-scoped snapshot shows no reserved physical
order"). It does not: the intent stays UNKNOWN through every management pass
and across a restart, every later BUY for that (strategy, instrument) is
skipped, and for a pyramiding strategy the SELL of the stack already held
stays WAITING with no order at the broker - until an operator runs
``mmr strategies resolve-intent``.

Real AutoExecutor, real SDK propose / approve, real Trader, journal and risk
gate (the ``native_submit_owner`` fixture of ``tests/test_auto_executor.py``);
the reply is lost at the one place a reply can be lost, the RPC seam.

Plain tests: what must stay true when this is fixed - an open that DID reach
the broker is not sent again after its reply was lost, whether the loss reaches
the executor as a failed result or as an exception, and without the phantom
add the stack is sold at once. Strict xfails naming BUG-85: the three ways the
defect shows.
"""
import pandas as pd
import pytest

from test_auto_executor import TS, _native_submit_read_intents, native_submit_owner  # noqa: F401 - the fixture
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.risk_gate import RiskInputs

_BUG_85 = ('BUG-85: a lost reply plus a clean refusal leaves an executor OPEN intent UNKNOWN for good - '
           'execution_snapshot.retry_safe is true only for a RETRYABLE claim (trading_runtime.py:3282), so a '
           'claim that ended REJECTED with no reserved order is never proof for the executor '
           '(auto_executor.py:3147-3148, 3380-3384, 3449-3456)')


class _Setup(Exception):
    """The scenario did not come about. Not an AssertionError on purpose: a strict
    xfail below expects its ASSERTION to fail, and must not hide a broken setup."""


def _need(condition, what):
    if not condition:
        raise _Setup(what)


@pytest.fixture
def clock(monkeypatch):
    """The executor's "now": every bar handed to it below is ten seconds old."""
    state = {'now': TS.tz_localize('UTC') + pd.Timedelta(seconds=10)}
    monkeypatch.setattr(auto_executor_module.AutoExecutor, '_now_utc', lambda self: state['now'].to_pydatetime())
    return state


def _the_trader_refuses_every_open(ctx, monkeypatch):
    """At the risk gate: a clean refusal - nothing is reserved, nothing is sent."""
    ctx.server.risk_gate.limits.max_open_orders = 1
    monkeypatch.setattr(ctx.server, 'gather_risk_inputs', lambda: RiskInputs(
        open_order_count=1, daily_pnl=0, daily_pnl_evaluable=True,
        portfolio_value=100_000, portfolio_value_evaluable=True))


def _the_trader_accepts_opens_again(ctx):
    ctx.server.risk_gate.limits.max_open_orders = 100


def _the_reply_is_lost(ctx, monkeypatch):
    """The trader handles the request to its end; the client hears a timeout.
    Returns the replies the trader actually gave, and the way to heal the link."""
    place = ctx.rpc.place_expressive_order
    replies = []

    def lost(**kwargs):
        replies.append(place(**kwargs))
        raise TimeoutError('RPC place_expressive_order timed out after 30s; outcome UNKNOWN')

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', lost)
    return replies, lambda: monkeypatch.setattr(ctx.rpc, 'place_expressive_order', place)


def _a_cleanly_refused_open_whose_reply_was_lost(ctx, monkeypatch, **work):
    """Brings the defect's starting state about, and checks every part of it."""
    _the_trader_refuses_every_open(ctx, monkeypatch)
    replies, heal = _the_reply_is_lost(ctx, monkeypatch)
    before = len(ctx.server.placed)
    ctx.manager._process_signal(ctx.work(**work))
    heal()
    _need(len(replies) == 1, f'the trader was asked {len(replies)} times')
    reply = replies[0]
    unknown = [i for i in _native_submit_read_intents(ctx) if i['status'] == 'UNKNOWN']
    _need(len(unknown) == 1, 'the executor did not file exactly one UNKNOWN open')
    intent = unknown[0]
    broker_intent = intent['payload'].get('broker_intent_id') or intent['intent_id']
    row = ctx.server.server_order_journal().get(broker_intent)
    # the trader PROVED that nothing was sent ...
    _need(not reply.is_success() and reply.not_submitted is True, f'the refusal was not clean: {reply.error}')
    _need(row is not None and row['status'] == 'REJECTED' and row['orders'] == [], f'journal row: {row}')
    _need(len(ctx.server.placed) == before, 'an order reached the broker')
    # ... and the executor, which saw only a timeout, could not know it yet
    _need(not intent['payload'].get('order_ids'), 'the executor recorded order ids')
    return intent


def _buys(ctx):
    return [float(t.order.totalQuantity) for t in ctx.server.placed if t.order.action == 'BUY']


def _sells(ctx):
    return [float(t.order.totalQuantity) for t in ctx.server.placed if t.order.action == 'SELL']


# --------------------------------------------------------------------------- what a fix must keep

def test_the_starting_state_is_one_the_trader_has_proof_for(native_submit_owner, monkeypatch, clock):
    """The trader's side of the defect, on its own: the refusal is clean, the
    journal says so, and the executor - rightly, at that instant - files UNKNOWN."""
    ctx = native_submit_owner
    intent = _a_cleanly_refused_open_whose_reply_was_lost(ctx, monkeypatch, quantity=4)
    assert intent['status'] == 'UNKNOWN'
    assert ctx.server.placed == []


def test_an_open_that_did_reach_the_broker_is_not_sent_again_after_its_reply_was_lost(
        native_submit_owner, monkeypatch, clock):
    """The other lost reply: the trader PLACED the order. That intent must stay
    unresolved-or-adopted, and no second BUY may follow - whatever a fix of
    BUG-85 does for the refused one."""
    ctx = native_submit_owner
    replies, heal = _the_reply_is_lost(ctx, monkeypatch)
    ctx.manager._process_signal(ctx.work(quantity=4))
    heal()
    reply, = replies
    assert reply.is_success(), reply.error
    assert _buys(ctx) == [4.0]

    for _ in range(4):
        ctx.manager.manage_positions()
    clock['now'] += pd.Timedelta(minutes=5)
    ctx.manager._process_signal(ctx.work(quantity=4, bar_ts=TS + pd.Timedelta(minutes=5)))
    assert _buys(ctx) == [4.0], 'a second opening order followed a lost reply for one that is at the broker'


def test_an_approve_that_raises_once_the_trader_has_the_order_is_not_followed_by_a_second_open(
        native_submit_owner, monkeypatch, clock):
    """The same lost reply, arriving as an exception instead of a failed result.

    The SDK turns a lost reply into a failed result and does not raise, so the
    tests around this one never reach the executor's own guard for an approve
    that does: "the absence of a reply is never proof that the broker did
    nothing". Filing such an open REJECTED frees the instrument, and the next
    signal buys again beside an order that is at the broker."""
    ctx = native_submit_owner
    approve = ctx.sdk.approve

    def raises_once_the_order_is_out(proposal_id, **kwargs):
        reply = approve(proposal_id, **kwargs)
        _need(reply.is_success(), f'the trader did not place the order: {reply.error}')
        raise ConnectionError('the connection closed while the reply was being read')

    monkeypatch.setattr(ctx.sdk, 'approve', raises_once_the_order_is_out)
    ctx.manager._process_signal(ctx.work(quantity=4))
    monkeypatch.setattr(ctx.sdk, 'approve', approve)
    assert _buys(ctx) == [4.0]

    for _ in range(4):
        ctx.manager.manage_positions()
    clock['now'] += pd.Timedelta(minutes=5)
    ctx.manager._process_signal(ctx.work(quantity=4, bar_ts=TS + pd.Timedelta(minutes=5)))
    assert _buys(ctx) == [4.0], 'a second opening order followed an approve that raised for one that is at the broker'


def test_without_a_phantom_add_the_stack_is_sold_at_once(native_submit_owner, clock):
    """The control for the pyramiding case below: same holding, same SELL signal."""
    ctx = native_submit_owner
    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=2))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4

    clock['now'] += pd.Timedelta(minutes=10)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, quantity=0, pyramid_max_adds=2,
                                         bar_ts=TS + pd.Timedelta(minutes=10)))
    ctx.manager.manage_positions()
    assert _sells(ctx) == [4.0]


# --------------------------------------------------------------------------- BUG-85

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_BUG_85)
def test_the_executor_opens_again_once_the_trader_has_proved_nothing_was_sent(
        native_submit_owner, monkeypatch, clock):
    ctx = native_submit_owner
    _a_cleanly_refused_open_whose_reply_was_lost(ctx, monkeypatch, quantity=4)
    _the_trader_accepts_opens_again(ctx)

    for _ in range(4):
        ctx.manager.manage_positions()
    clock['now'] += pd.Timedelta(minutes=5)
    ctx.manager._process_signal(ctx.work(quantity=4, bar_ts=TS + pd.Timedelta(minutes=5)))

    assert _buys(ctx) == [4.0], (
        'the next BUY was skipped: the open that provably never left still reserves the instrument')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_BUG_85)
def test_a_restarted_executor_resolves_the_open_the_trader_proved_unsent(
        native_submit_owner, monkeypatch, clock):
    ctx = native_submit_owner
    intent = _a_cleanly_refused_open_whose_reply_was_lost(ctx, monkeypatch, quantity=4)
    _the_trader_accepts_opens_again(ctx)

    restarted = AutoExecutor(ctx.path, paper_trading=True, event_store=ctx.events,
                             cooldown_seconds=0, sdk_factory=lambda: ctx.sdk)
    # In production the executor's database is the SDK's proposal database;
    # this fixture keeps them in two files.
    restarted._proposal_store = ctx.proposals
    try:
        for _ in range(3):
            restarted.manage_positions()
        after = restarted.intents.get(intent['intent_id'])
        assert after['status'] != 'UNKNOWN', (
            'still UNKNOWN after a restart although the trader\'s journal holds the proof: '
            'an operator has to run `mmr strategies resolve-intent`')
        clock['now'] += pd.Timedelta(minutes=5)
        restarted._process_signal(ctx.work(quantity=4, bar_ts=TS + pd.Timedelta(minutes=5)))
        assert _buys(ctx) == [4.0]
    finally:
        restarted.intents.journal.close()


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_BUG_85 + (
    '. For a pyramiding strategy the SELL of the stack already held stays WAITING, with no order at the '
    'broker, behind the add that never left (auto_executor.py:2607-2609)'))
def test_a_phantom_add_does_not_keep_the_strategy_from_selling_the_stack_it_holds(
        native_submit_owner, monkeypatch, clock):
    ctx = native_submit_owner
    # a real, filled first lot: 4 shares attributed to the strategy
    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=2))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()
    _need(ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4, 'no filled first lot')

    # the add: handled and cleanly refused by the trader, its reply lost
    clock['now'] += pd.Timedelta(minutes=5)
    _a_cleanly_refused_open_whose_reply_was_lost(
        ctx, monkeypatch, quantity=4, pyramid_max_adds=2, bar_ts=TS + pd.Timedelta(minutes=5))

    # the strategy says SELL: close the stack
    clock['now'] += pd.Timedelta(minutes=5)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, quantity=0, pyramid_max_adds=2,
                                         bar_ts=TS + pd.Timedelta(minutes=10)))
    for _ in range(4):
        ctx.manager.manage_positions()

    assert _sells(ctx) == [4.0], 'the exit of 4 held shares is withheld behind an add that never left'
