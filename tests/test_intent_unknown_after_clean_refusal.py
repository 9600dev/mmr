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
gate (the ``native_submit_owner`` fixture of ``tests/test_auto_executor.py``,
with one proposal database as in production: the ``owner`` fixture below);
the reply is lost at the one place a reply can be lost, the RPC seam.

Plain tests: what must stay true when this is fixed - an open that DID reach
the broker is not sent again after its reply was lost, whether the loss reaches
the executor as a failed result or as an exception; nor is one the trader had
not reached yet when the reply was given up on, nor one the trader's view of
the broker no longer lists (the two proofs a fix may NOT take: "the trader
shows nothing for it" and "no order is listed"); and without the phantom add
the stack is sold at once. The three ways the defect showed were strict xfails
naming BUG-85 until the owner's decisions 18 and 19 were built: the trader's
snapshot states the proof in a field of its own (``never_sent``), and the
executor retires an OPEN on it - in the process that sent it, once its
submission call has returned, and after a restart.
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


@pytest.fixture
def owner(native_submit_owner):
    """``native_submit_owner`` with ONE proposal database, as production has it.

    The fixture keeps the executor's DuckDB and the SDK's proposals in two
    files. In production they are one file, and the executor's proof that an
    open never left begins by reading the proposal it approved
    (``auto_executor.py:3407-3432``). On two files that read finds nothing and
    every test below would end at "proposal #N is not in the proposal store":
    the three tests of the defect could not pass once it is fixed, and the
    ones a fix must keep would pass for that reason alone, whatever the fix
    went on to resolve.
    """
    native_submit_owner.manager._proposal_store = native_submit_owner.proposals
    return native_submit_owner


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

def test_the_starting_state_is_one_the_trader_has_proof_for(owner, monkeypatch, clock):
    """The trader's side of the defect, on its own: the refusal is clean, the
    journal says so, and the executor - rightly, at that instant - files UNKNOWN."""
    ctx = owner
    intent = _a_cleanly_refused_open_whose_reply_was_lost(ctx, monkeypatch, quantity=4)
    assert intent['status'] == 'UNKNOWN'
    assert ctx.server.placed == []


def test_an_open_that_did_reach_the_broker_is_not_sent_again_after_its_reply_was_lost(
        owner, monkeypatch, clock):
    """The other lost reply: the trader PLACED the order. That intent must stay
    unresolved-or-adopted, and no second BUY may follow - whatever a fix of
    BUG-85 does for the refused one."""
    ctx = owner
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
        owner, monkeypatch, clock):
    """The same lost reply, arriving as an exception instead of a failed result.

    The SDK turns a lost reply into a failed result and does not raise, so the
    tests around this one never reach the executor's own guard for an approve
    that does: "the absence of a reply is never proof that the broker did
    nothing". Filing such an open REJECTED frees the instrument, and the next
    signal buys again beside an order that is at the broker."""
    ctx = owner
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


def _a_restarted_executor(ctx):
    restarted = AutoExecutor(ctx.path, paper_trading=True, event_store=ctx.events,
                             cooldown_seconds=0, sdk_factory=lambda: ctx.sdk)
    restarted._proposal_store = ctx.proposals       # one proposal database, as for ``owner``
    return restarted


@pytest.mark.parametrize('executor', ['the executor that sent it', 'a restarted executor'])
def test_an_open_the_trader_had_not_reached_yet_is_not_taken_for_one_that_was_never_sent(
        owner, monkeypatch, clock, executor):
    """The first proof a fix of BUG-85 may not take: "the trader shows nothing
    for it".

    The reply is given up on while the request is still queued at the trader -
    behind the order lock, behind a stalled loop: the cases this package
    measures. Nothing is claimed in its journal and no order exists; both come
    when the trader gets to the request. An executor that resolved the open on
    that silence would buy again beside the order that is about to be placed.
    """
    ctx = owner
    place = ctx.rpc.place_expressive_order
    queued = []

    def given_up_on(**kwargs):
        queued.append(kwargs)
        raise TimeoutError('RPC place_expressive_order timed out after 30s; outcome UNKNOWN')

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', given_up_on)
    ctx.manager._process_signal(ctx.work(quantity=4))
    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', place)
    _need(len(queued) == 1 and ctx.server.placed == [], 'the request was not left queued')
    intent, = [i for i in _native_submit_read_intents(ctx) if i['kind'] == 'OPEN']
    _need(intent['status'] == 'UNKNOWN', f'the executor filed the open {intent["status"]}')

    manager = ctx.manager if executor == 'the executor that sent it' else _a_restarted_executor(ctx)
    try:
        for _ in range(4):
            manager.manage_positions()              # the trader has no claim and no order for it
        served = place(**queued[0])                 # ... and now it gets to the request
        _need(served.is_success() and _buys(ctx) == [4.0], f'the trader did not place the queued open: {served.error}')

        clock['now'] += pd.Timedelta(minutes=5)
        manager._process_signal(ctx.work(quantity=4, bar_ts=TS + pd.Timedelta(minutes=5)))
        for _ in range(2):
            manager.manage_positions()
        assert _buys(ctx) == [4.0], 'a second opening order followed one the trader had not reached yet'
    finally:
        if manager is not ctx.manager:
            manager.intents.journal.close()


@pytest.mark.parametrize('executor', ['the executor that sent it', 'a restarted executor'])
def test_an_open_at_the_broker_that_the_traders_view_no_longer_lists_is_not_sent_again(
        owner, monkeypatch, clock, executor):
    """The second proof a fix may not take: "no order is listed for it".

    The order is at the broker, its reply was lost, and the trader's view of
    the broker's orders does not list it (a session that began after it was
    placed sees what the broker re-sends, when it re-sends it). What is left is
    the trader's journal, whose claim holds the reserved order id: that claim
    is never "retry-safe", and an executor that took the empty list for proof
    would buy again.
    """
    ctx = owner
    snapshot = ctx.rpc.execution_snapshot

    def without_its_orders(**kwargs):
        answer = dict(snapshot(**kwargs))
        answer['orders'] = []
        return answer

    # From the start: no executor below is ever shown the order.
    monkeypatch.setattr(ctx.rpc, 'execution_snapshot', without_its_orders)
    replies, heal = _the_reply_is_lost(ctx, monkeypatch)
    ctx.manager._process_signal(ctx.work(quantity=4))
    heal()
    reply, = replies
    _need(reply.is_success() and _buys(ctx) == [4.0], f'the trader did not place the open: {reply.error}')
    intent, = [i for i in _native_submit_read_intents(ctx) if i['kind'] == 'OPEN']
    _need(intent['status'] == 'UNKNOWN' and not intent['payload'].get('order_ids'),
          f'the executor filed the open {intent["status"]} with order ids {intent["payload"].get("order_ids")}')
    # What the trader itself says of that intent: an order was reserved for it.
    truth = snapshot(intent_id=intent['payload'].get('broker_intent_id') or intent['intent_id'])
    _need(len(truth['orders']) == 1, f'the trader lists {len(truth["orders"])} orders for the intent')
    assert truth['retry_safe'] is False, 'the trader calls a claim that reserved a broker order retry-safe'
    assert truth['never_sent'] is False, 'the trader states "never sent" of a claim that reserved a broker order'

    manager = ctx.manager if executor == 'the executor that sent it' else _a_restarted_executor(ctx)
    try:
        for _ in range(4):
            manager.manage_positions()
        clock['now'] += pd.Timedelta(minutes=5)
        manager._process_signal(ctx.work(quantity=4, bar_ts=TS + pd.Timedelta(minutes=5)))
        assert _buys(ctx) == [4.0], (
            'a second opening order followed one that is at the broker and that the trader no longer lists')
    finally:
        if manager is not ctx.manager:
            manager.intents.journal.close()


def test_without_a_phantom_add_the_stack_is_sold_at_once(owner, clock):
    """The control for the pyramiding case below: same holding, same SELL signal."""
    ctx = owner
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
# (strict xfails until the executor read the trader's `never_sent`: _BUG_85 is what they said)

def test_the_executor_opens_again_once_the_trader_has_proved_nothing_was_sent(
        owner, monkeypatch, clock):
    ctx = owner
    _a_cleanly_refused_open_whose_reply_was_lost(ctx, monkeypatch, quantity=4)
    _the_trader_accepts_opens_again(ctx)

    for _ in range(4):
        ctx.manager.manage_positions()
    clock['now'] += pd.Timedelta(minutes=5)
    ctx.manager._process_signal(ctx.work(quantity=4, bar_ts=TS + pd.Timedelta(minutes=5)))

    assert _buys(ctx) == [4.0], (
        'the next BUY was skipped: the open that provably never left still reserves the instrument')


def test_a_restarted_executor_resolves_the_open_the_trader_proved_unsent(
        owner, monkeypatch, clock):
    ctx = owner
    intent = _a_cleanly_refused_open_whose_reply_was_lost(ctx, monkeypatch, quantity=4)
    _the_trader_accepts_opens_again(ctx)

    restarted = _a_restarted_executor(ctx)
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


# (...and, for a pyramiding strategy, the SELL of the stack already held stayed WAITING, with no
# order at the broker, behind the add that never left.)
def test_a_phantom_add_does_not_keep_the_strategy_from_selling_the_stack_it_holds(
        owner, monkeypatch, clock):
    ctx = owner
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
