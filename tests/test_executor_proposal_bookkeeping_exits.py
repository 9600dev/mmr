"""What the executor's proposal bookkeeping changes for an exit, and what it does not (BUG-82; BUG-13 as it stands).

ONE THING WAS ADDED to ``AutoExecutor._submit_intent``: before a recorded proposal number
is approved the row is read, and a number that names somebody else's proposal is dropped
(BUG-82, tests/test_executor_recorded_proposal_identity.py). It may not refuse, delay,
shrink or resize an exit, or cancel a protective order that stays working. This file is
the measurement behind that: the exits that pass through the check are driven twice - with
it, and with it switched off, which is the executor as it was before - and the two runs
are compared.

A SECOND THING WAS BUILT AND IS NOT HERE: an opening that is refused, or fails, between
``propose`` and ``approve`` withdrew the proposal it created (BUG-13). The second review of
the unit found the one order that repair refuses which the server can classify as an exit:
a later approval of the abandoned opening's OWN proposal, when the account has gone short
by then (outside the strategy, which is long-only). That BUY reduces the short; it goes
out today; the repair answered 'Proposal #N is REJECTED, not PENDING'. It cannot be
separated from the repair - a proposal is withdrawn or it is not, and what the account
will hold when somebody approves it later is not known when the opening is refused - and a
fix may not refuse an exit-class order that is sent today without the owner's word. So
BUG-13 is handed back, and this file states that order AS IT GOES OUT TODAY
(``test_the_leftover_of_an_abandoned_opening_approved_while_the_account_is_short_goes_out_as_an_exit``:
BUY 4 stamped exit-class against a short of ten; BUY 2 exit-class and BUY 2 opening against
a short of two), with what the repair as built made of it in the docstring. The repair, and
this file as it measured it (every exit below with the withdrawal and without: nothing but
the abandoned proposal's own row differed), are in this unit's history, in the commits
before the one that handed it back.

OVER THE MODEL BROKER (a real AutoExecutor, tests/executor_model_broker.py), with the
proposals ALSO written to a real ``ProposalStore`` in the executor's database, so that the
identity check has rows to read. Every exit a holding can take, AFTER an opening of the
same strategy and instrument was abandoned between propose and approve - the state BUG-13
is about: a SELL signal, an operator's close, a time exit, a close clamped to what the
account still holds, a close beside shares nobody attributes, a close deferred behind
somebody else's order, the journal-independent emergency path, a part-filled close, a
close after a restart, a pyramided stack, one of two strategies selling, a holding sold
between two others, a holding bought on the next bar under a 300 s cooldown (an abandoned
opening arms none). And the exits around a pyramid ADD that is refused, or fails, while the
strategy holds: the stack sold by signal, by the operator, by its time exit, by the
emergency path, by its own stop, after a later add that is bought. Each goes out in full
and nothing harmful is asked for: that is what happens today, and what any repair of
BUG-13 has to keep. The two that pass through the identity check - a close that is RESUMED
after a lost reply, alone and beside an abandoned add - are compared with the check
switched off: every call the executor makes to the trader (name and arguments, in order),
every order at the broker, the executor's own tables, its intent journal and the model
clock at the end, which moves on every reading, so one more or one fewer clock read would
show. Nothing differs.

THROUGH THE REAL SDK AND TRADER (``stale_state_support.native_stack``: MMR's propose and
approve, the proposal store, the RPC handlers, the Trader's coordinator and placement sink
over a fake broker transport): the orders and cancels that reach the broker for a SELL
signal, an operator's close, a time exit and a resumed close, each after a refused add,
with no stop and beside the strategy's own - written out; and the resumed close the same
with the check as without. Beside the leftover of the refused add, an operator's pending
close in the same store is approved and goes out, and the strategy's own SELL goes out.

ONE SCENARIO DIFFERS, AND IS MEANT TO: a close whose recorded number names another
proposal. It is stated at the end, as it is with the check and as it was without - over
the model broker, and through both real services for every status the other proposal can
be in: that proposal is unchanged, no order goes out under its intent id, and the
strategy's own SELL does. Two corners of it are stated by themselves, because "the exit
was not sent at all before" is not the whole of either:

* the other proposal can itself be an EXIT. Then the check takes an order the server
  classifies as an exit out of the executor's hand - an order that went out before, and
  went out only through the defect itself: the executor approving a proposal that is not
  its own. There are TWO such exits, and they end differently:

  - one that NOBODY HAS APPROVED (an operator's PENDING SELL of the instrument; an
    operator's PENDING BUY that covers a short in another one). As it was, the executor's
    resume sent it, on nobody's request. With the check it stays PENDING and goes out
    when its owner approves it;
  - one that ITS OWNER HAS APPROVED AND THAT WAS NEVER SENT (the row APPROVED with nothing
    at the broker: the trader refused the operator's own placement transiently, or the
    approval never reached the trader). As it was, the executor's resume sent it, under
    the close's name. With the check it STAYS UNSENT: the executor leaves it alone, and
    the operator's own second approval is answered 'Proposal #N is APPROVED, not PENDING'
    and places nothing - exactly as when no number is crossed at all, which is the
    control beside it.

  In both, the strategy's own SELL goes out in the pass that drops the number, where
  before it was never sent;
* the strategy's SELL did go out before the check in some states: wherever the executor
  read the answer to its approval of the OTHER proposal as a clean refusal - nothing was
  sent - it filed the close REJECTED, and a second close sold in the same management
  pass. Two kinds of that state are driven here. A REJECTED other row: the resume is
  refused in so many words ('is REJECTED, not PENDING'). And a PENDING or an APPROVED
  other proposal whose ORDER the trader refuses without sending it - an opening the risk
  gate refuses, for want of a price (market data dark) or for its size; there the
  executor's call had reached the trader, and the other proposal was left FAILED: spent
  by the executor, on nobody's request. With the check that first, wasted attempt is not
  made, the other proposal stays as it was, and the SELL is on the wire in the same
  management pass, never a later one.

LAST, THE ONE WRITE THE CHECK ADDS - the record that a number was dropped - is made to
fail: that attempt is filed as any close that fails before approve, and the strategy's
SELL is at the broker after the same management pass, under a second close.
"""
import contextlib
import functools
import logging
import threading
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pytest
from ib_async import Contract, Position

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness
from stale_state_support import Clock, executor_environment, native_stack
from test_approve_exit_orders import cancelled, placed, record_the_wire
from test_auto_executor import TS, native_submit_owner  # noqa: F401  (a fixture: the real SDK, store and Trader)
from test_executor_recorded_proposal_identity import _drive, _foreign_warnings, _row, warning_line
from test_executor_unpriceable_stop import OWNER, listening, open_holding
from test_executor_unpriceable_stop_exits import (
    _a_pyramided_stack_is_sold_whole, _close_after_a_restart, _close_beside_shares_nobody_attributes,
    _close_clamped_to_what_the_account_still_holds, _close_deferred_behind_somebody_elses_order, _emergency_exit,
    _everything, _one_strategy_sells_and_the_other_keeps_its_shares, _operator_close, _part_filled_close,
    _record_calls, _sell_signal, _sold_between_two_holdings, _time_exit, comparable)
from trader.data.event_store import EventType
from trader.data.proposal_store import ProposalStore
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor, BarWork
from trader.trading.order_split import SplitPlan
from trader.trading.proposal import ExecutionSpec, TradeProposal

GENERATION = 'generation-1'
REFUSAL = 'opening authority revoked before approval'


def _the_bookkeeping_switched_off():
    """The executor as it was before the check: no recorded number is ever found to be
    somebody else's."""
    return mock.patch.object(AutoExecutor, '_recorded_proposal_is_foreign', lambda self, intent, proposal_id: False)


# ---------------------------------------------------------------------------
# Over the model broker, with a real proposal store.
# ---------------------------------------------------------------------------

@contextlib.contextmanager
def executor_with_a_proposal_store(protective_pct='8'):
    """A real executor over the model broker whose proposals are ALSO rows of a real
    ``ProposalStore`` in the executor's database, under the same numbers, exposed the way
    ``MMR`` exposes its store. The model still decides what an approval does."""
    with listening() as heard, ExecutorHarness(protective_pct=protective_pct, quiet=False) as harness:
        store, broker = ProposalStore(harness.path), harness.broker
        broker._next_proposal_id = 1                # the store's own sequence starts there
        model_propose = broker.propose

        def propose(**kwargs):
            answered = model_propose(**kwargs)
            number = store.add(TradeProposal(
                symbol=kwargs['symbol'], action=kwargs['action'], quantity=kwargs.get('quantity'),
                amount=kwargs.get('amount'), source=kwargs.get('source', ''),
                metadata=dict(kwargs.get('metadata') or {})))
            assert number == answered[0], 'the model and the store number proposals alike'
            return answered

        broker.propose = propose
        broker._proposal_store = lambda: store
        yield harness, heard, store


def _refuse_the_next_opening(harness):
    """Authority is there when the next BUY is decided and gone when it is to be approved."""
    answers = iter([True, False])
    harness.executor.authority_check = lambda strategy, generation: next(answers, True)


def _fail_the_next_opening_before_approve(harness):
    answers = iter([True])

    def check(strategy, generation):
        for answer in answers:
            return answer
        raise RuntimeError('authority unavailable')

    harness.executor.authority_check = check


def _a_refused_buy(harness, quantity, *, fails=False, **fields):
    (_fail_the_next_opening_before_approve if fails else _refuse_the_next_opening)(harness)
    proposed, approved = len(harness.broker.propose_calls), len(harness.broker.approve_calls)
    harness.buy(OWNER, ALPHA.conid, quantity, deployment_generation=GENERATION, **fields)
    assert len(harness.broker.propose_calls) == proposed + 1, 'premise: the opening got as far as its proposal'
    assert len(harness.broker.approve_calls) == approved, 'premise: and no further'
    harness.executor.authority_check = None
    harness.clock.advance(60)


def after_a_refused_opening(scenario):
    """``scenario``, preceded by an opening of the same strategy and instrument that was
    refused between propose and approve: its exits run beside the proposal that opening
    left behind."""
    @functools.wraps(scenario)
    def run(harness):
        _a_refused_buy(harness, 140)
        assert harness.holding(OWNER, ALPHA.conid) is None
        scenario(harness)
    return run


def _refused_opening_then_bought_inside_the_cooldown_and_sold(harness):
    """A refused opening arms no cooldown and holds no reservation: under a 300 s cooldown
    the BUY of the next bar opens, and its holding is sold."""
    harness.executor.cooldown_seconds = 300.0
    _a_refused_buy(harness, 140)                            # one minute passes
    open_holding(harness)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _stack_with_a_refused_add(harness, *, fails=False, **fields):
    open_holding(harness, pyramid_max_adds=1, **fields)
    harness.manage()
    harness.clock.advance(60)
    _a_refused_buy(harness, 60, fails=fails, pyramid_max_adds=1)
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140
    harness.manage()


def _refused_add_then_sell_signal(harness):
    _stack_with_a_refused_add(harness)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _failed_add_then_sell_signal(harness):
    _stack_with_a_refused_add(harness, fails=True)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _refused_add_then_operator_close(harness):
    _stack_with_a_refused_add(harness)
    harness.clock.advance(3600)
    harness.operator_close(OWNER, ALPHA.conid, 'flatten before the close')
    harness.drain()
    harness.manage()


def _refused_add_then_time_exit(harness):
    _stack_with_a_refused_add(harness, max_hold_bars=3)
    for _ in range(3):
        harness.clock.advance(60)
        harness.bar(OWNER, ALPHA.conid)
    harness.manage()


def _refused_add_then_emergency_exit(harness):
    _stack_with_a_refused_add(harness)
    harness.break_journal()                                 # the SELL takes the journal-independent path
    harness.sell(OWNER, ALPHA.conid)
    harness.mend_journal()
    for _ in range(3):
        harness.clock.advance(5)
        harness.manage()


def _refused_add_then_the_stop_fills(harness):
    _stack_with_a_refused_add(harness)
    stop, = harness.broker.working_stops(OWNER, ALPHA.conid)     # placed for the 140, untouched by the add
    harness.clock.advance(3600)
    harness.broker.fill(stop['orderId'])
    for _ in range(3):
        harness.manage()


def _refused_add_then_a_later_add_and_the_stack_is_sold(harness):
    _stack_with_a_refused_add(harness)
    harness.buy(OWNER, ALPHA.conid, 60, pyramid_max_adds=1)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    harness.manage()


def _lose_the_reply_of_the_close_then_let_it_resume(harness):
    """The close's approval never comes back; the trader, asked, says its claim for the
    intent ended with nothing reserved. The executor resumes the proposal it recorded."""
    broker = harness.broker
    broker.faults['approve'] = 'vanish'
    harness.sell(OWNER, ALPHA.conid)
    close, = harness.intents(kind='CLOSE', active=True)
    assert close['status'] == 'UNKNOWN' and close['payload']['proposal_id'] is not None
    broker.claims[close['intent_id']] = 'RETRYABLE'
    for _ in range(3):
        harness.clock.advance(61)
        harness.manage()
    return close


def _resumed_close(harness):
    open_holding(harness)
    harness.manage()
    harness.clock.advance(60)
    _lose_the_reply_of_the_close_then_let_it_resume(harness)


def _refused_add_then_a_resumed_close(harness):
    _stack_with_a_refused_add(harness)
    _lose_the_reply_of_the_close_then_let_it_resume(harness)


STOPPED_THEN_CLOSED = [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]
# name -> (the scenario, OWNER's SELLs that must have reached the broker as (kind, order type,
# quantity, final status))
EXITS = {
    # Every exit a holding can take, after an opening of the same key was refused.
    'sell signal': (after_a_refused_opening(_sell_signal), STOPPED_THEN_CLOSED),
    'operator close': (after_a_refused_opening(_operator_close), STOPPED_THEN_CLOSED),
    'time exit': (after_a_refused_opening(_time_exit), STOPPED_THEN_CLOSED),
    'close clamped to the account': (after_a_refused_opening(_close_clamped_to_what_the_account_still_holds),
                                     [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 60, 'Cancelled'),
                                      ('close', 'MKT', 60, 'Filled')]),
    'close beside manual shares': (after_a_refused_opening(_close_beside_shares_nobody_attributes),
                                   STOPPED_THEN_CLOSED),
    'deferred close': (after_a_refused_opening(_close_deferred_behind_somebody_elses_order),
                       STOPPED_THEN_CLOSED),
    'emergency exit': (after_a_refused_opening(_emergency_exit),
                       [('stop', 'STP', 140, 'Cancelled'), ('emergency', 'MKT', 140, 'Filled')]),
    'part-filled close': (after_a_refused_opening(_part_filled_close), STOPPED_THEN_CLOSED),
    'close after a restart': (after_a_refused_opening(_close_after_a_restart), STOPPED_THEN_CLOSED),
    'pyramided stack': (after_a_refused_opening(_a_pyramided_stack_is_sold_whole),
                        [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 200, 'Cancelled'),
                         ('close', 'MKT', 200, 'Filled')]),
    'two strategies, one sells': (after_a_refused_opening(_one_strategy_sells_and_the_other_keeps_its_shares),
                                  STOPPED_THEN_CLOSED),
    'sold between two holdings': (after_a_refused_opening(_sold_between_two_holdings), STOPPED_THEN_CLOSED * 2),
    'bought inside the cooldown, then sold': (_refused_opening_then_bought_inside_the_cooldown_and_sold,
                                              STOPPED_THEN_CLOSED),
    # A pyramid add is refused (or fails) while the strategy holds; then the stack leaves.
    'refused add, then sell signal': (_refused_add_then_sell_signal, STOPPED_THEN_CLOSED),
    'failed add, then sell signal': (_failed_add_then_sell_signal, STOPPED_THEN_CLOSED),
    'refused add, then operator close': (_refused_add_then_operator_close, STOPPED_THEN_CLOSED),
    'refused add, then time exit': (_refused_add_then_time_exit, STOPPED_THEN_CLOSED),
    'refused add, then emergency exit': (_refused_add_then_emergency_exit,
                                         [('stop', 'STP', 140, 'Cancelled'), ('emergency', 'MKT', 140, 'Filled')]),
    # The holding's own stop: working before the add, untouched by its refusal, and it fills.
    'refused add, then the stop fills': (_refused_add_then_the_stop_fills, [('stop', 'STP', 140, 'Filled')]),
    'refused add, a later add, then sold': (_refused_add_then_a_later_add_and_the_stack_is_sold,
                                           [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 200, 'Cancelled'),
                                            ('close', 'MKT', 200, 'Filled')]),
    # A close resumed after a lost reply: the identity check reads its own proposal's row
    # (the two entries named in RESUMED below).
    'resumed close': (_resumed_close, STOPPED_THEN_CLOSED),
    'refused add, then a resumed close': (_refused_add_then_a_resumed_close, STOPPED_THEN_CLOSED),
}


RESUMED = ('resumed close', 'refused add, then a resumed close')


def _bookkeeping_heard(heard):
    return [message for message in heard.loud() if 'was not created for it' in message]


def run_exit(name, *, bookkeeping=True):
    """Drive one exit scenario. Returns (everything that can be compared, what the
    identity check said)."""
    scenario, _sells = EXITS[name]
    with contextlib.ExitStack() as stack:
        if not bookkeeping:
            stack.enter_context(_the_bookkeeping_switched_off())
        harness, heard, _store = stack.enter_context(executor_with_a_proposal_store())
        calls = _record_calls(harness.broker)
        scenario(harness)
        return _everything(harness, calls), _bookkeeping_heard(heard)


@pytest.mark.parametrize('name', sorted(EXITS))
def test_every_exit_of_the_table_goes_out_in_full(name):
    """What happens today, and what any repair of BUG-13 has to keep: beside the proposal an
    abandoned opening left behind - every entry of the table has one but the plain 'resumed
    close' - the exit goes out in full and nothing harmful is asked for. (With the repair
    as built - that proposal withdrawn - each of these was driven twice, with the withdrawal
    and without it: nothing but that proposal's own row differed.)"""
    _scenario, sells = EXITS[name]

    done, heard = run_exit(name)

    assert [(row['kind'], row['orderType'], row['totalQuantity'], row['status'])
            for row in done['orders'] if row['orderRef'] == OWNER and row['action'] == 'SELL'] == sells
    assert done['violations'] == [] and [row for row in done['owned'] if row[0] == OWNER and row[2]] == []
    assert heard == []


@pytest.mark.parametrize('name', RESUMED)
def test_a_resumed_close_reaches_the_broker_the_same_with_the_check_as_without_it(name):
    """The exits that pass through the identity check: a close resumed on the proposal it
    recorded. Its own proposal carries its id, so the check has nothing to say - and not one
    call to the trader, order, row of the executor or clock reading differs."""
    done, heard = run_exit(name)
    undone, heard_before = run_exit(name, bookkeeping=False)

    assert heard == [] and heard_before == []
    assert done == undone


def test_the_comparison_can_tell_two_runs_apart():
    """The control of the comparison itself: two different scenarios are NOT equal, and one
    more management pass shows - so "equal" above is a finding, not a habit."""
    signal, _heard = run_exit('refused add, then sell signal')
    operator, _heard = run_exit('refused add, then operator close')
    assert signal != operator
    with executor_with_a_proposal_store() as (harness, _heard, _store):
        calls = _record_calls(harness.broker)
        _stack_with_a_refused_add(harness)
        harness.manage()                                    # the one pass the scenario did not make
        harness.sell(OWNER, ALPHA.conid)
        harness.manage()
        longer = _everything(harness, calls)
    assert len(longer['calls']) > len(signal['calls']) and longer['clock'] > signal['clock']
    assert [dict(row, placed_at=None, brokerIntentCreatedAt=None) for row in longer['orders']] \
        == [dict(row, placed_at=None, brokerIntentCreatedAt=None) for row in signal['orders']]
    assert longer != signal


def test_the_resumed_closes_pass_through_the_check():
    """So that "the same with as without" is about code that ran: the identity check is
    asked once for each resumed close, about a CLOSE that is being resumed, and answers that
    the proposal is its own."""
    checks = []
    check = AutoExecutor._recorded_proposal_is_foreign

    def checking(self, intent, proposal_id):
        answer = check(self, intent, proposal_id)
        checks.append((intent['kind'], intent['payload'].get('resume_approval'), answer))
        return answer

    with mock.patch.object(AutoExecutor, '_recorded_proposal_is_foreign', checking):
        for name in RESUMED:
            with executor_with_a_proposal_store() as (harness, _heard, _store):
                EXITS[name][0](harness)
    assert checks == [('CLOSE', True, False)] * 2


# ---------------------------------------------------------------------------
# The same through the real SDK, the RPC handlers and the Trader.
# ---------------------------------------------------------------------------

EXECUTOR = 'native_owner|mmr:auto-*'


def _native(tmp_path, monkeypatch, name, protective_pct, held=100):
    clock = Clock()
    executor_environment(monkeypatch, clock, protective_pct=protective_pct)
    directory = tmp_path / name
    directory.mkdir()
    ctx = native_stack(directory, monkeypatch, held=held)
    ctx.clock = clock
    return ctx


def _holding_of_four_with_a_refused_add(ctx):
    """The strategy buys 4 (the account holds 100 of its own); then a pyramid add of 4 is
    refused between propose and approve."""
    ctx.executor._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, max_hold_bars=3,
                                          bar_ts=ctx.clock.bar))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.executor.manage_positions()
    assert ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4
    answers = iter([True, False])
    ctx.executor.authority_check = lambda strategy, generation: next(answers, True)
    ctx.executor._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, deployment_generation=GENERATION,
                                          bar_ts=ctx.clock.next_bar()))
    add, = [intent for intent in ctx.executor.intents.all(kind='OPEN') if intent['status'] == 'REJECTED']
    assert add['payload']['error'] == REFUSAL
    ctx.executor.manage_positions()


def _native_exit(ctx, monkeypatch, exit_by):
    conid = ctx.contract.conId
    if exit_by == 'sell signal':
        ctx.executor._process_signal(ctx.work(action=Action.SELL, bar_ts=ctx.clock.next_bar()))
    elif exit_by == 'operator close':
        ctx.clock.next_bar()
        ctx.executor._worker, ctx.executor._started = threading.current_thread(), True  # this thread is the worker
        assert ctx.executor.operator_close(ctx.owner, conid, 'flatten')['status'] == 'SUBMITTED'
    elif exit_by == 'time exit':
        ctx.executor._process_bar(BarWork(ctx.owner, conid, ctx.clock.next_bar(minutes=3), 3))
    else:
        assert exit_by == 'resumed close'
        real, raised = ctx.server._place_expressive_order, []

        @functools.wraps(real)
        async def transient_once(*args, **kwargs):
            if not raised:
                raised.append(1)
                raise RuntimeError('UNKNOWN: cancellation coordination pending; no order submitted')
            return await real(*args, **kwargs)

        monkeypatch.setattr(ctx.server, '_place_expressive_order', transient_once)
        ctx.executor._process_signal(ctx.work(action=Action.SELL, bar_ts=ctx.clock.next_bar()))
        assert raised == [1]
    for _pass in range(4):
        ctx.executor.manage_positions()
    closing = [trade for trade in ctx.server.placed
               if trade.order.action == 'SELL' and trade.order.orderType == 'MKT'][-1]
    ctx.fill(closing)
    for _pass in range(2):
        ctx.executor.manage_positions()


def run_native_exit(tmp_path, monkeypatch, exit_by, protective_pct, *, bookkeeping=True):
    """One exit after a refused add, through the real SDK and Trader. Returns what reached
    the broker and what the executor and the proposal store hold afterwards."""
    with contextlib.ExitStack() as stack:
        if not bookkeeping:
            stack.enter_context(_the_bookkeeping_switched_off())
        ctx = _native(tmp_path, monkeypatch, 'with' if bookkeeping else 'without', protective_pct)
        try:
            wire = record_the_wire(ctx.server)
            _holding_of_four_with_a_refused_add(ctx)
            _native_exit(ctx, monkeypatch, exit_by)
            position = ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)
            return comparable(dict(
                wire=wire,
                intents=[[intent['kind'], intent['status'], intent['payload'].get('proposal_id'),
                          intent['payload'].get('order_ids'), intent['payload'].get('error')]
                         for intent in ctx.executor.intents.all(strategy=ctx.owner, conid=ctx.contract.conId)],
                rows=[[row.id, row.action, row.quantity, row.status, row.order_ids]
                      for row in sorted(ctx.proposals.query(), key=lambda row: row.id)],
                inventory=float(ctx.server.inventory), holding=position['quantity'] if position else None,
                protection_calls=[[call['action'], call['quantity'], call['order_type'], call['aux_price']]
                                  for call in ctx.protection_calls],
                cancels=list(ctx.cancel_calls)))
        finally:
            ctx.stop()


NATIVE_WIRE = {
    # (how the holding leaves, the stop percentage) -> every order and cancel the broker received
    ('sell signal', '0'): [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    ('operator close', '0'): [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR),
                              placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    ('time exit', '0'): [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    ('resumed close', '0'): [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR),
                             placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    # Beside the strategy's own stop: placed for the 4, left alone by the refused add,
    # cancelled by the close and by nothing else.
    ('sell signal', '8'): [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR),
                           placed(2, 'SELL', 'STP', 4, stop=9.2, tif='GTC', owner=EXECUTOR),
                           cancelled(2), placed(3, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    ('operator close', '8'): [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR),
                              placed(2, 'SELL', 'STP', 4, stop=9.2, tif='GTC', owner=EXECUTOR),
                              cancelled(2), placed(3, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    ('time exit', '8'): [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR),
                         placed(2, 'SELL', 'STP', 4, stop=9.2, tif='GTC', owner=EXECUTOR),
                         cancelled(2), placed(3, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    ('resumed close', '8'): [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR),
                             placed(2, 'SELL', 'STP', 4, stop=9.2, tif='GTC', owner=EXECUTOR),
                             cancelled(2), placed(3, 'SELL', 'MKT', 4, owner=EXECUTOR)],
}


@pytest.mark.parametrize('exit_by,protective_pct', sorted(NATIVE_WIRE))
def test_through_the_real_sdk_and_trader_an_exit_after_a_refused_add_goes_out(
        tmp_path, monkeypatch, exit_by, protective_pct):
    done = run_native_exit(tmp_path, monkeypatch, exit_by, protective_pct)

    assert done['wire'] == NATIVE_WIRE[(exit_by, protective_pct)]
    assert done['holding'] is None and done['inventory'] == 100.0
    if exit_by == 'resumed close':
        # The one of the four that passes through the identity check: the same orders and
        # cancels in the same order, the same intents and proposals, the same calls for
        # protection with the check as without it.
        assert done == run_native_exit(tmp_path, monkeypatch, exit_by, protective_pct, bookkeeping=False)


# ---------------------------------------------------------------------------
# Beside the proposal an abandoned opening left behind.
# ---------------------------------------------------------------------------

def _a_holding_of_four_whose_add_was_refused(ctx, monkeypatch, before_the_add=lambda: None):
    """Real ``MMR.propose`` / ``MMR.approve``, the real proposal store and the coordinated
    Trader with ``require_proposal_approval`` on (the ``native_submit_owner`` fixture). The
    strategy buys 4 of the account's 104; a pyramid add of 4 is then refused between
    propose and approve. Returns (the clock setter, the add's intent)."""
    def at(bar_ts):
        monkeypatch.setattr(ctx.manager, '_now_utc',
                            lambda: (bar_ts.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
        return bar_ts

    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, bar_ts=at(TS)))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4
    before_the_add()
    # The add: authority is there when it is decided and gone when it is to be approved.
    answers = iter([True, False])
    ctx.manager.authority_check = lambda strategy, generation: next(answers, False)
    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, deployment_generation=GENERATION,
                                         bar_ts=at(TS + pd.Timedelta(minutes=1))))
    add = next(intent for intent in ctx.manager.intents.all(kind='OPEN') if intent['status'] == 'REJECTED')
    assert add['payload']['error'] == REFUSAL and len(ctx.server.placed) == 1
    return at, add


def test_exits_go_out_beside_the_leftover_of_an_abandoned_opening(native_submit_owner, monkeypatch):  # noqa: F811
    """An operator's SELL 10 waits for review when the strategy's pyramid add is refused.
    The operator's close is approved and goes out; the strategy's own SELL goes out for the
    4 it holds. (So it was with the repair of BUG-13 as built, which withdrew the add's
    proposal: the operator's proposal is not the add's, and was not touched.)"""
    ctx = native_submit_owner
    conid = ctx.contract.conId
    waiting = []

    def the_operator_proposes_a_close():
        number, _leverage, _snapshot = ctx.sdk.propose(
            symbol=ctx.contract.symbol, action='SELL', quantity=10,
            execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
            sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
            source='manual', reasoning='trim', metadata={'con_id': conid})
        waiting.append(number)

    at, _add = _a_holding_of_four_whose_add_was_refused(ctx, monkeypatch, the_operator_proposes_a_close)
    operators_close, = waiting
    assert ctx.proposals.get(operators_close).status == 'PENDING', "the operator's proposal is not the add's"

    assert ctx.sdk.approve(operators_close).is_success()
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=at(TS + pd.Timedelta(minutes=2))))
    _buy, trim, closing = ctx.server.placed
    ctx.fill(closing)
    ctx.manager.manage_positions()

    assert [(trade.order.action, trade.order.orderType, float(trade.order.totalQuantity),
             trade.order.orderRef.split('|')[0]) for trade in ctx.server.placed] == [
        ('BUY', 'MKT', 4.0, ctx.owner), ('SELL', 'MKT', 10.0, 'proposal'), ('SELL', 'MKT', 4.0, ctx.owner)]
    assert trim.order.orderRef == f'proposal|mmr:proposal:{operators_close}'
    assert ctx.manager.state.open_position(ctx.owner, conid) is None
    assert ctx.manager.intents.all(strategy=ctx.owner, conid=conid, active=True) == []


# ---------------------------------------------------------------------------
# The order a repair of BUG-13 takes away that the server classifies as an exit: as it goes out TODAY.
# ---------------------------------------------------------------------------

def _submitted(ctx, trade):
    """What the trader recorded when it sent ``trade``: (action, quantity, stamped exit-class)."""
    return [(event.action, event.quantity, bool((event.metadata or {}).get('exit_class')))
            for event in ctx.server.event_store.query_by_order_ids([trade.order.orderId])
            if event.event_type == EventType.ORDER_SUBMITTED]


@pytest.mark.parametrize('short,reduces,opens,sent,ends', [
    # Short ten: the leftover's BUY 4 only reduces. One order, stamped exit-class.
    (10, 4.0, 0.0, [('BUY', 4.0, True)], -6),
    # Short two: it crosses. The trader sends the reduction as an exit and the rest as an opening
    # (on the approval just given); the account ends long 2.
    (2, 2.0, 2.0, [('BUY', 2.0, True), ('BUY', 2.0, False)], 2),
], ids=['short ten - the BUY only reduces', 'short two - the BUY crosses'])
def test_the_leftover_of_an_abandoned_opening_approved_while_the_account_is_short_goes_out_as_an_exit(
        native_submit_owner, monkeypatch, short, reduces, opens, sent, ends):  # noqa: F811
    """WHAT GOES OUT TODAY. The strategy's pyramid add is refused between propose and
    approve and leaves its proposal PENDING (BUG-13). The strategy sells its 4. Outside the
    strategy - the executor is long-only - the account then goes short, and somebody
    approves the leftover. The server classifies that BUY against the position the broker
    reports: against a short of ten all of it reduces, and BUY 4 goes out stamped
    exit-class; against a short of two, BUY 2 goes out exit-class and BUY 2 as an opening.
    Both under the REJECTED intent's id: the strategy gets no holding from them, and in the
    second case the account ends long 2 with no holding and no stop - BUG-13 itself.

    THE REPAIR AS BUILT (the executor withdraws the proposal when it abandons the opening)
    answers 'Proposal #N is REJECTED, not PENDING' in both cases and places nothing: the
    cover of a short that goes out today does not go out. The operator's OWN cover - a
    proposal of their own for the short, the last step below - goes out either way. That
    refusal of an exit-class order is why the repair was handed back; whether it may stand
    is the owner's to say, and this test is what the answer changes."""
    ctx = native_submit_owner
    conid = ctx.contract.conId
    at, add = _a_holding_of_four_whose_add_was_refused(ctx, monkeypatch)
    abandoned = add['payload']['proposal_id']
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=at(TS + pd.Timedelta(minutes=2))))
    _buy, closing = ctx.server.placed
    ctx.fill(closing)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, conid) is None and ctx.server.inventory == 100

    # Outside the strategy the account goes short. The server now calls the add's BUY 4 a reduction.
    ctx.server.inventory = -short
    assert ctx.server.order_reduces_exposure(ctx.contract, 'BUY', 4.0) is True
    assert ctx.server.split_for_order(ctx.contract, 'BUY', 4.0) == SplitPlan(reduces, opens)

    # Somebody approves the leftover: it goes out, the reducing part as an exit.
    assert ctx.sdk.approve(abandoned).is_success()
    orders = ctx.server.placed[2:]
    assert [stamp for trade in orders for stamp in _submitted(ctx, trade)] == sent
    assert {trade.order.orderRef for trade in orders} == {f"{ctx.owner}|mmr:{add['intent_id']}"}
    assert ctx.proposals.get(abandoned).status == 'EXECUTED'
    for trade in orders:
        ctx.fill(trade)
    ctx.manager.manage_positions()
    assert ctx.server.inventory == ends
    # The fills are nobody's: the add's intent stays REJECTED and the strategy holds nothing.
    assert ctx.manager.state.open_position(ctx.owner, conid) is None
    assert [intent['status'] for intent in ctx.manager.intents.all(kind='OPEN')] == ['FILLED', 'REJECTED']

    # What is left of a short is covered by a proposal of the operator's own - today, and with the repair.
    if ends < 0:
        cover, _leverage, _snapshot = ctx.sdk.propose(
            symbol=ctx.contract.symbol, action='BUY', quantity=-ends,
            execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
            sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
            source='manual', reasoning='cover the short', metadata={'con_id': conid})
        assert ctx.sdk.approve(cover).is_success()
        covering = ctx.server.placed[-1]
        assert covering.order.orderRef == f'proposal|mmr:proposal:{cover}'
        assert _submitted(ctx, covering) == [('BUY', float(-ends), True)]
        ctx.fill(covering)
        assert ctx.server.inventory == 0


# ---------------------------------------------------------------------------
# The one scenario that differs, and is meant to.
# ---------------------------------------------------------------------------

def _a_close_whose_number_is_another_proposals(harness):
    """The strategy holds 140. An operator's BUY 9 of the OTHER instrument waits for review.
    The close's reply is lost, and the number its intent recorded is the operator's
    proposal's (a proposal store older than the intent journal)."""
    broker = harness.broker
    open_holding(harness)
    harness.manage()
    harness.clock.advance(60)
    operators, _leverage, _snapshot = broker.propose(
        symbol=BRAVO.symbol, action='BUY', quantity=9, source='manual', metadata={'con_id': BRAVO.conid},
        sec_type=BRAVO.sec_type, exchange=BRAVO.exchange, currency=BRAVO.currency)
    broker.faults['approve'] = 'vanish'
    harness.sell(OWNER, ALPHA.conid)
    close, = harness.intents(kind='CLOSE', active=True)
    broker.claims[close['intent_id']] = 'RETRYABLE'
    harness.executor.intents.update(close, proposal_id=operators)
    for _ in range(3):
        harness.clock.advance(61)
        harness.manage()
    return operators


@pytest.mark.parametrize('bookkeeping', [True, False], ids=['with the check', 'as it was'])
def test_a_close_whose_recorded_number_is_another_proposals(bookkeeping):
    """WITH the check the operator's proposal is left alone and the strategy's 140 are sold.
    AS IT WAS, the operator's BUY 9 is approved in the close's place and filed as the
    close's order; the 140 are still held, with no close working and no stop."""
    with contextlib.ExitStack() as stack:
        if not bookkeeping:
            stack.enter_context(_the_bookkeeping_switched_off())
        harness, heard, store = stack.enter_context(executor_with_a_proposal_store())
        operators = _a_close_whose_number_is_another_proposals(harness)
        broker = harness.broker
        bought = [(row['orderRef'], row['conId'], row['totalQuantity'])
                  for row in broker.placed(action='BUY') if row['conId'] == BRAVO.conid]
        sold = [(broker.fact(row)['kind'], row['orderType'], row['totalQuantity'], row['status'])
                for row in broker.placed(owner=OWNER, conid=ALPHA.conid, action='SELL')]
        approved = [number for number, _resume in broker.approve_calls]
        said = _bookkeeping_heard(heard)
        if bookkeeping:
            assert operators not in approved and bought == []
            assert sold == STOPPED_THEN_CLOSED
            assert harness.holding(OWNER, ALPHA.conid) is None and broker.owned_by(OWNER, ALPHA.conid) == 0
            assert broker.proposals[operators]['status'] == 'PENDING' and store.get(operators).status == 'PENDING'
            assert len(said) == 1 and f'recorded proposal #{operators},' in said[0]
        else:
            assert approved[-1] == operators and bought == [('proposal', BRAVO.conid, 9.0)]
            assert sold == STOPPED_THEN_CLOSED[:1], 'the stop was cancelled for a close that never went out'
            assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140
            assert broker.working_stops(OWNER, ALPHA.conid) == [] and said == []


# ---------------------------------------------------------------------------
# The same scenario through both real services, for every state of the other proposal.
# ---------------------------------------------------------------------------

@pytest.fixture
def clock(monkeypatch):
    clock = Clock()
    executor_environment(monkeypatch, clock, protective_pct='0')
    return clock


@pytest.mark.parametrize('owner_of_the_row', ['nobody', 'another intent'])
@pytest.mark.parametrize('status', ['PENDING', 'APPROVED', 'REJECTED', 'EXPIRED', 'EXECUTED', 'FAILED'])
def test_a_retried_close_leaves_the_other_proposal_alone_and_sells_its_own_holding(
        tmp_path, monkeypatch, clock, caplog, status, owner_of_the_row):
    """The strategy holds 4 it bought through the real pipeline. Its journal holds a close
    whose approve reply was lost; the trader's claim for it is RETRYABLE with no order; and
    the number the close recorded is carried, in the (older) proposal store, by a BUY 9 that
    is not the strategy's. Before the fix: PENDING - the BUY was approved and placed as the
    close's order; APPROVED - it was re-sent; EXPIRED, EXECUTED, FAILED - nothing was placed
    and the close stayed UNKNOWN on a proposal that was never its own; REJECTED - the
    strategy's SELL did go out, one attempt later, because the executor read 'is REJECTED,
    not PENDING' as a clean refusal of the close. (It read the trader's refusal of the other
    proposal's ORDER the same way: not of this BUY 9, which the trader places, but of an
    opening the risk gate refuses. Both are stated further down, under 'Where the close went
    out BEFORE the check too': with the check the SELL is never later.)"""
    ctx = native_stack(tmp_path, monkeypatch, held=100)
    try:
        conid = ctx.contract.conId
        ctx.executor._process_signal(ctx.work())
        opening, = ctx.server.placed
        ctx.fill(opening)
        ctx.executor.manage_positions()
        position = ctx.executor.state.open_position(ctx.owner, conid)
        assert position['quantity'] == 4

        metadata = {'con_id': conid}
        if owner_of_the_row == 'another intent':
            metadata.update(strategy='beta', client_intent_id='auto-an-opening-of-beta')
        other, _leverage, _snapshot = ctx.sdk.propose(
            symbol=ctx.contract.symbol, action='BUY', quantity=9,
            execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
            sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
            source='manual', reasoning='not reviewed yet', metadata=metadata)
        _drive(ctx.proposals, other, status)
        before = _row(ctx.proposals, other)
        assert before[6].get('client_intent_id') == metadata.get('client_intent_id')

        close = ctx.executor.intents.create(ctx.owner, conid, 'CLOSE', dict(
            bar_ts=str(position['entry_bar_ts']), quantity=4.0, reason='SELL signal',
            ident=ctx.executor._resolve_exact(conid), proposal_id=int(other),
            ownership_epoch=position['ownership_epoch'],
            ownership_started_at=position.get('ownership_started_at')), status='UNKNOWN')
        journal = ctx.server.server_order_journal()
        assert journal.claim(close['intent_id'], 'fingerprint-of-the-lost-close', ctx.server.ib_account)
        journal.finish(close['intent_id'], 'RETRYABLE', 'transient refusal; nothing reserved')
        assert ctx.sdk.execution_snapshot(intent_id=close['intent_id'])['retry_safe'] is True

        with caplog.at_level(logging.WARNING):
            ctx.executor._advance_close(close)
            # The trader refuses the re-used intent id here (this journal row carries a made-up
            # fingerprint): that attempt is filed REJECTED, and the standing request is retried.
            for _pass in range(4):
                ctx.executor.manage_positions()
            closing, = [trade for trade in ctx.server.placed[1:] if trade.order.action == 'SELL']
            ctx.fill(closing)
            ctx.executor.manage_positions()

        placed = [(trade.order.action, trade.order.orderType, float(trade.order.totalQuantity),
                   trade.order.orderRef.split('|')[0]) for trade in ctx.server.placed]
        references = [trade.order.orderRef for trade in ctx.server.placed]
        holding = ctx.executor.state.open_position(ctx.owner, conid)
        recorded = ctx.executor.intents.get(close['intent_id'])['payload']
        warnings = _foreign_warnings(caplog)
        after = _row(ctx.proposals, other)
    finally:
        ctx.stop()
    # The other proposal is exactly as it was...
    assert after == before
    # ...no order went out for it - not under 'proposal:N', not under the intent it names...
    assert not any(f'proposal:{other}' in reference or 'auto-an-opening-of-beta' in reference
                   for reference in references), references
    # ...and the broker received the strategy's entry and the strategy's exit, nothing else.
    assert placed == [('BUY', 'MKT', 4.0, ctx.owner), ('SELL', 'MKT', 4.0, ctx.owner)]
    assert holding is None and ctx.server.inventory == 100
    # The number is dropped, on the record, and said once.
    assert recorded['foreign_proposal_ids'] == [other] and recorded['proposal_id'] != other
    assert warnings == [warning_line(close, other, status, metadata.get('client_intent_id'))]


# ---------------------------------------------------------------------------
# The other proposal is itself an exit. Two exits leave the executor's hand with the check:
# one that nobody has approved, and one that its owner approved and that was never sent.
# ---------------------------------------------------------------------------

TRANSIENT = 'UNKNOWN: cancellation coordination pending; no order submitted'


def _orders(trades):
    return [(trade.order.action, trade.order.orderType, float(trade.order.totalQuantity), trade.order.orderRef)
            for trade in trades]


def _the_trader_refuses_the_next_placement(ctx, monkeypatch):
    """The next expressive placement that reaches the trader is refused transiently, before
    anything is reserved; the ones after it go through. Returns the list the refusal is
    noted in."""
    real, refusals = ctx.server._place_expressive_order, []

    @functools.wraps(real)          # the trader fingerprints an intent by the callable's signature
    async def transient_once(*args, **kwargs):
        if not refusals:
            refusals.append(1)
            raise RuntimeError(TRANSIENT)
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', transient_once)
    return refusals


def _a_holding_whose_close_was_refused_once(ctx, monkeypatch, clock):
    """The strategy buys 4 through the real pipeline and sells on the next bar; the trader
    refuses that first placement transiently, before anything is reserved. Returns the close
    as it then waits: UNKNOWN, with the number of the proposal it created on the record."""
    executor = ctx.executor
    executor._process_signal(ctx.work(bar_ts=clock.bar))
    opening, = ctx.server.placed
    ctx.fill(opening)
    executor.manage_positions()
    refusals = _the_trader_refuses_the_next_placement(ctx, monkeypatch)
    executor._process_signal(ctx.work(action=Action.SELL, bar_ts=clock.next_bar()))
    close, = executor.intents.all(kind='CLOSE', active=True)
    assert refusals == [1] and close['status'] == 'UNKNOWN' and close['payload']['proposal_id'] is not None
    return close


def _operators_proposal(ctx, action, quantity, reasoning, contract=None):
    contract = contract or ctx.contract
    number, _leverage, _snapshot = ctx.sdk.propose(
        symbol=contract.symbol, action=action, quantity=quantity,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=contract.secType, exchange=contract.exchange, currency=contract.currency,
        source='manual', reasoning=reasoning, metadata={'con_id': contract.conId})
    return number


def _stamps(ctx, trades):
    """What the trader recorded when it sent each of ``trades``: (action, quantity, stamped exit-class)."""
    return [stamp for trade in trades for stamp in _submitted(ctx, trade)]


@pytest.mark.parametrize('held,moved_to,operators_orders,as_it_was', [
    # The account holds 104 (the strategy's 4 and 100 more), then 103: SELL 10 only reduces.
    (100, 103, [10.0], [10.0]),
    # The account holds 9, then 8: SELL 10 crosses the position. As it was, the executor sent it
    # against the 8 (8 reduce, 2 open a short). With the check it waits for its owner: once the
    # strategy's 4 are sold and the operator approves it, it is 4 and 6 - and the operator's own
    # approval is what the opening half goes out on.
    (5, 8, [4.0, 6.0], [8.0, 2.0]),
], ids=['the sell only reduces', 'the sell would cross the position'])
@pytest.mark.parametrize('bookkeeping', [True, False], ids=['with the check', 'as it was'])
def test_a_close_whose_recorded_number_is_an_operators_unapproved_sell(
        tmp_path, monkeypatch, clock, caplog, bookkeeping, held, moved_to, operators_orders, as_it_was):
    """The other proposal can itself be an exit - here one that NOBODY HAS APPROVED (the next
    test: such an exit that is a BUY; the one after it: an exit its owner HAS approved and
    that was never sent, which ends differently). The strategy holds 4; its close was refused
    transiently and waits to be resumed; the number it recorded is carried - a proposal store
    older than the intent journal - by an operator's SELL 10 of the same instrument that
    nobody has approved; one share is sold outside MMR meanwhile.

    AS IT WAS the executor's resume approved the operator's proposal: SELL 10 went out with
    nobody having approved it (crossing into a short of 2 where the account held 8) and was
    filed as the close's order; the strategy's own 4 were never sold, and the operator's
    later approval was refused ('is EXECUTED, not PENDING').

    WITH the check the operator's proposal is left as it is; the strategy's SELL 4 goes out
    under its own intent, in the pass that drops the number; and the operator's SELL goes
    out when the operator approves it. So an order the server classifies as an exit is NOT
    sent at the moment it was sent before - when nobody had asked for it - and is sent on
    its owner's approval instead."""
    with contextlib.ExitStack() as stack:
        if not bookkeeping:
            stack.enter_context(_the_bookkeeping_switched_off())
        ctx = native_stack(tmp_path, monkeypatch, held=held)
        try:
            conid, executor = ctx.contract.conId, ctx.executor
            close = _a_holding_whose_close_was_refused_once(ctx, monkeypatch, clock)
            operators = _operators_proposal(ctx, 'SELL', 10, 'trim ten')
            executor.intents.update(close, proposal_id=int(operators))
            ctx.server.inventory = moved_to
            assert ctx.server.order_reduces_exposure(ctx.contract, 'SELL', 10.0) is True, 'premise: an exit'

            with caplog.at_level(logging.WARNING):
                for _pass in range(5):
                    executor.manage_positions()
            sent_by_the_executor = _orders(ctx.server.placed[1:])
            operators_row = ctx.proposals.get(operators)
            before_the_operator_decides = (operators_row.status, list(operators_row.order_ids))
            for trade in ctx.server.placed[1:]:
                ctx.fill(trade)
            for _pass in range(2):
                executor.manage_positions()
            holding = executor.state.open_position(ctx.owner, conid)
            closed = executor.intents.get(close['intent_id'])
            mark = len(ctx.server.placed)
            approval = ctx.sdk.approve(operators)
            sent_on_the_operators_approval = _orders(ctx.server.placed[mark:])
            warnings = _foreign_warnings(caplog)
        finally:
            ctx.stop()

    own, the_operators = f"{ctx.owner}|mmr:{close['intent_id']}", f'proposal|mmr:proposal:{operators}'
    if bookkeeping:
        # The executor sent the strategy's exit and nothing else; the operator's proposal is untouched.
        assert sent_by_the_executor == [('SELL', 'MKT', 4.0, own)]
        assert before_the_operator_decides == ('PENDING', [])
        assert holding is None and closed['status'] == 'FILLED'
        assert closed['payload']['foreign_proposal_ids'] == [operators]
        assert warnings == [warning_line(close, operators, 'PENDING', None)]
        # The operator's exit goes out when the operator approves it.
        assert approval.is_success()
        assert sent_on_the_operators_approval == [('SELL', 'MKT', quantity, the_operators)
                                                  for quantity in operators_orders]
    else:
        # The operator's SELL went out on nobody's approval, as the close's order.
        assert sent_by_the_executor == [('SELL', 'MKT', quantity, the_operators) for quantity in as_it_was]
        assert before_the_operator_decides[0] == 'EXECUTED' and len(before_the_operator_decides[1]) == len(as_it_was)
        assert closed['payload']['order_ids'] == before_the_operator_decides[1]
        assert holding['quantity'] == 4, "the strategy's own shares were never sold"
        assert not approval.is_success() and approval.error == f'Proposal #{operators} is EXECUTED, not PENDING'
        assert sent_on_the_operators_approval == [] and warnings == []


def _a_short_in_a_second_instrument(ctx, quantity):
    """The account is also short ``quantity`` of a second stock: the trader's position read,
    the quotes and the catalogue answer for both instruments. Returns (the contract, the
    broker filling an order in it, what the account holds of it)."""
    server = ctx.server
    other = Contract(secType='STK', conId=101, symbol='OTHER', exchange='SMART', currency='USD')
    both = {ctx.contract.conId: ctx.contract, other.conId: other}
    quotes = {con_id: SimpleNamespace(contract=contract, last=10, close=10, ask=10, bid=10)
              for con_id, contract in both.items()}
    held = [-float(quantity)]
    server.get_positions = lambda: [Position(server.ib_account, ctx.contract, server.inventory, 10),
                                    Position(server.ib_account, other, held[0], 10)]
    server.client.ib.reqPositionsAsync = mock.AsyncMock(side_effect=lambda: server.get_positions())
    server.client.ib.tickers = lambda: list(quotes.values())
    server.client.get_snapshot = mock.AsyncMock(side_effect=lambda contract, *args, **kwargs: quotes[contract.conId])
    ctx.rpc.get_snapshot = lambda contract, generic: quotes[contract.conId]
    ctx.rpc.resolve_contract = lambda wanted: [contract for contract in both.values()
                                               if wanted.symbol == contract.symbol or wanted.conId == contract.conId]
    ctx.sdk.resolve = lambda symbol, **kwargs: [contract for contract in both.values()
                                                if symbol in (contract.conId, contract.symbol)]

    def fill(trade):
        assert trade.contract.conId == other.conId and any(existing is trade for existing in server.placed)
        filled = float(trade.order.totalQuantity)
        held[0] += filled if trade.order.action == 'BUY' else -filled
        trade.order.filledQuantity = filled
        trade.orderStatus.filled, trade.orderStatus.remaining = filled, 0.0
        trade.orderStatus.avgFillPrice, trade.orderStatus.status = 10, 'Filled'
        server.order_tracker.on_trade(trade)
        assert server.order_tracker.flush(timeout=2)

    return other, fill, lambda: held[0]


@pytest.mark.parametrize('bookkeeping', [True, False], ids=['with the check', 'as it was'])
def test_a_close_whose_recorded_number_is_an_operators_unapproved_cover_of_a_short(
        tmp_path, monkeypatch, clock, caplog, bookkeeping):
    """An exit nobody has approved need not be a SELL, nor of the strategy's instrument. The
    account is short 50 of a SECOND instrument, and the operator's BUY 50 that covers it
    waits for review. The strategy holds 4 of the first; its close was refused transiently,
    and the number it recorded is carried by that cover.

    AS IT WAS - and on 4e44d43, the unit's base, where there is no check, measured in a
    tree of it: the same orders, stamps and rows - the executor's resume approved the
    operator's proposal: BUY 50 of the other instrument went out with nobody having approved
    it, stamped exit-class (it only reduces the short), and was filed as the close's order;
    the strategy's own 4 were never sold, and the operator's later approval was refused
    ('is EXECUTED, not PENDING').

    WITH the check the cover is left PENDING, the strategy's SELL 4 goes out in the pass
    that drops the number, and the cover goes out - the same BUY 50, stamped exit-class -
    when the operator approves it."""
    with contextlib.ExitStack() as stack:
        if not bookkeeping:
            stack.enter_context(_the_bookkeeping_switched_off())
        ctx = native_stack(tmp_path, monkeypatch, held=100)
        try:
            conid, executor = ctx.contract.conId, ctx.executor
            other, fill_in_the_other, short = _a_short_in_a_second_instrument(ctx, 50)
            close = _a_holding_whose_close_was_refused_once(ctx, monkeypatch, clock)
            cover = _operators_proposal(ctx, 'BUY', 50, 'cover the short', contract=other)
            executor.intents.update(close, proposal_id=int(cover))
            assert ctx.server.order_reduces_exposure(other, 'BUY', 50.0) is True, 'premise: an exit'
            assert ctx.server.split_for_order(other, 'BUY', 50.0) == SplitPlan(50.0, 0.0)

            with caplog.at_level(logging.WARNING):
                for _pass in range(5):
                    executor.manage_positions()
            by_the_executor = list(ctx.server.placed[1:])
            sent_by_the_executor = [(trade.contract.conId, *order, *stamp) for trade, order, stamp in zip(
                by_the_executor, _orders(by_the_executor), _stamps(ctx, by_the_executor), strict=True)]
            covers_row = ctx.proposals.get(cover)
            before_the_operator_decides = (covers_row.status, list(covers_row.order_ids))
            for trade in by_the_executor:
                (fill_in_the_other if trade.contract.conId == other.conId else ctx.fill)(trade)
            for _pass in range(2):
                executor.manage_positions()
            holding = executor.state.open_position(ctx.owner, conid)
            closed = executor.intents.get(close['intent_id'])
            mark = len(ctx.server.placed)
            approval = ctx.sdk.approve(cover)
            on_the_approval = list(ctx.server.placed[mark:])
            sent_on_the_operators_approval = [(trade.contract.conId, *order, *stamp) for trade, order, stamp in zip(
                on_the_approval, _orders(on_the_approval), _stamps(ctx, on_the_approval), strict=True)]
            for trade in on_the_approval:
                fill_in_the_other(trade)
            warnings = _foreign_warnings(caplog)
            account = (ctx.server.inventory, short())
        finally:
            ctx.stop()

    own, the_covers = f"{ctx.owner}|mmr:{close['intent_id']}", f'proposal|mmr:proposal:{cover}'
    the_cover_as_sent = (other.conId, 'BUY', 'MKT', 50.0, the_covers, 'BUY', 50.0, True)    # stamped exit-class
    if bookkeeping:
        # The executor sent the strategy's exit and nothing else; the cover is untouched.
        assert sent_by_the_executor == [(conid, 'SELL', 'MKT', 4.0, own, 'SELL', 4.0, True)]
        assert before_the_operator_decides == ('PENDING', [])
        assert holding is None and closed['status'] == 'FILLED'
        assert closed['payload']['foreign_proposal_ids'] == [cover]
        assert warnings == [warning_line(close, cover, 'PENDING', None)]
        # The operator's exit goes out when the operator approves it.
        assert approval.is_success() and sent_on_the_operators_approval == [the_cover_as_sent]
        assert account == (100, 0)
    else:
        # The cover went out on nobody's approval, as the close's order.
        assert sent_by_the_executor == [the_cover_as_sent]
        assert before_the_operator_decides[0] == 'EXECUTED'
        assert closed['payload']['order_ids'] == before_the_operator_decides[1]
        assert holding['quantity'] == 4, "the strategy's own shares were never sold"
        assert not approval.is_success() and approval.error == f'Proposal #{cover} is EXECUTED, not PENDING'
        assert sent_on_the_operators_approval == [] and warnings == []
        assert account == (104, 0)


# How an exit its owner approved comes to be APPROVED in the store with nothing at the broker.
NEVER_SENT = ['the trader refused it transiently', 'the approval never reached the trader']


def _an_operators_sell_approved_and_never_sent(ctx, monkeypatch, never_sent):
    """An operator's SELL 10 of the strategy's instrument that ITS OWNER HAS APPROVED and
    that is not at the broker. Returns (its number, its row as it then is)."""
    operators = _operators_proposal(ctx, 'SELL', 10, 'trim ten')
    if never_sent == 'the trader refused it transiently':
        # The operator approves; the trader refuses that placement before anything is
        # reserved. The claim it keeps for the operator's order ended with nothing sent.
        refusals = _the_trader_refuses_the_next_placement(ctx, monkeypatch)
        first = ctx.sdk.approve(operators)
        assert refusals == [1] and not first.is_success()
        assert str(first.error) == f'RETRYABLE: intent proposal:{operators}: {TRANSIENT}'
        assert ctx.sdk.execution_snapshot(intent_id=f'proposal:{operators}')['retry_safe'] is True
    else:
        # The approving process stopped between its claim and the placement call: the row
        # says APPROVED and the trader has never heard of the order.
        assert never_sent == 'the approval never reached the trader'
        assert ctx.proposals.try_transition(operators, 'PENDING', 'APPROVED')
        assert [call for call in ctx.rpc_calls if call.get('client_intent_id') == f'proposal:{operators}'] == []
        heard = ctx.sdk.execution_snapshot(intent_id=f'proposal:{operators}')
        assert (heard['intent_outcome'], heard['retry_safe'], heard['orders']) == (None, False, [])
    row = _row(ctx.proposals, operators)
    assert (row[3], row[5]) == ('APPROVED', []), 'premise: approved by its owner, and not at the broker'
    assert ctx.server.order_reduces_exposure(ctx.contract, 'SELL', 10.0) is True, 'premise: an exit'
    assert ctx.server.split_for_order(ctx.contract, 'SELL', 10.0) == SplitPlan(10.0, 0.0)
    return operators, row


@pytest.mark.parametrize('never_sent', NEVER_SENT)
@pytest.mark.parametrize('bookkeeping', [True, False], ids=['with the check', 'as it was'])
def test_a_close_whose_recorded_number_is_an_operators_approved_sell_that_was_never_sent(
        tmp_path, monkeypatch, clock, caplog, bookkeeping, never_sent):
    """The SECOND exit the check takes out of the executor's hand: one ITS OWNER HAS APPROVED
    and that is not at the broker. The strategy holds 4 of the account's 104; its close was
    refused transiently and waits to be resumed; the number it recorded is carried by an
    operator's SELL 10 of the same instrument whose row is APPROVED with no order - the
    trader refused the operator's own placement transiently (its claim ended with nothing
    reserved), or the approval never reached the trader.

    AS IT WAS - and on 4e44d43, the unit's base, where there is no check, measured in a
    tree of it: the same orders, stamps and rows - the executor's resume RE-SENT the
    operator's proposal: SELL 10 went out, stamped exit-class, as the close's order; the
    account went 104 -> 94; the proposal ended EXECUTED; the strategy's own 4 were never
    sold; and the operator's second approval was answered 'is EXECUTED, not PENDING'.

    WITH the check the row stays APPROVED with no order, the strategy's SELL 4 goes out in
    the pass that drops the number - and the operator's SELL 10 is NOT sent: not by the
    executor, and not by the operator's second approval either, which is answered
    'Proposal #N is APPROVED, not PENDING'. So this exit-class order went out before the
    check and does not go out with it. What sent it was the executor's approval of a
    proposal that was not its own; where no number is crossed nothing sends it, with the
    check or without (the test after this one). The operator's own second approval places
    nothing either way - as it was because the executor had already sent the order, with
    the check because an APPROVED proposal is not approved a second time."""
    with contextlib.ExitStack() as stack:
        if not bookkeeping:
            stack.enter_context(_the_bookkeeping_switched_off())
        ctx = native_stack(tmp_path, monkeypatch, held=100)
        try:
            conid, executor = ctx.contract.conId, ctx.executor
            close = _a_holding_whose_close_was_refused_once(ctx, monkeypatch, clock)
            operators, before = _an_operators_sell_approved_and_never_sent(ctx, monkeypatch, never_sent)
            executor.intents.update(close, proposal_id=int(operators))

            with caplog.at_level(logging.WARNING):
                for _pass in range(5):
                    executor.manage_positions()
            by_the_executor = list(ctx.server.placed[1:])
            sent_by_the_executor, stamped = _orders(by_the_executor), _stamps(ctx, by_the_executor)
            after = _row(ctx.proposals, operators)
            for trade in by_the_executor:
                ctx.fill(trade)
            for _pass in range(2):
                executor.manage_positions()
            holding = executor.state.open_position(ctx.owner, conid)
            closed = executor.intents.get(close['intent_id'])
            account = ctx.server.inventory
            mark = len(ctx.server.placed)
            second = ctx.sdk.approve(operators)
            sent_on_the_second_approval = _orders(ctx.server.placed[mark:])
            warnings = _foreign_warnings(caplog)
        finally:
            ctx.stop()

    own, the_operators = f"{ctx.owner}|mmr:{close['intent_id']}", f'proposal|mmr:proposal:{operators}'
    if bookkeeping:
        # The executor sent the strategy's exit and nothing else; the operator's proposal is as it was.
        assert sent_by_the_executor == [('SELL', 'MKT', 4.0, own)] and stamped == [('SELL', 4.0, True)]
        assert after == before
        assert holding is None and closed['status'] == 'FILLED' and account == 100
        assert closed['payload']['foreign_proposal_ids'] == [operators]
        assert warnings == [warning_line(close, operators, 'APPROVED', None)]
        # The operator's exit stays unsent: a second approval does not send it either.
        assert not second.is_success() and second.error == f'Proposal #{operators} is APPROVED, not PENDING'
        assert sent_on_the_second_approval == []
    else:
        # The operator's SELL - an exit, stamped as one - went out by the executor's hand, as the close's order.
        assert sent_by_the_executor == [('SELL', 'MKT', 10.0, the_operators)] and stamped == [('SELL', 10.0, True)]
        assert (after[3], len(after[5])) == ('EXECUTED', 1) and closed['payload']['order_ids'] == after[5]
        assert holding['quantity'] == 4 and account == 94, "the strategy's own shares were never sold"
        assert not second.is_success() and second.error == f'Proposal #{operators} is EXECUTED, not PENDING'
        assert sent_on_the_second_approval == [] and warnings == []


@pytest.mark.parametrize('never_sent', NEVER_SENT)
def test_an_operators_approved_sell_that_was_never_sent_stays_unsent_when_no_number_is_crossed(
        tmp_path, monkeypatch, clock, caplog, never_sent):
    """The control of the test before this one: the same operator's SELL 10, approved and
    never sent, and the same refused close - which recorded ITS OWN number. Nothing sends
    the operator's order: the close is resumed on its own proposal and sells the strategy's
    4, the operator's row stays APPROVED with no order, and the operator's second approval
    is answered 'Proposal #N is APPROVED, not PENDING'. That is what "it stays unsent" means
    for the crossed number with the check: what happens to such an order anyway.

    Identical with the check and as it was - and on 4e44d43, the unit's base, measured in a
    tree of it: the same orders, stamps, rows and answers."""
    def run(bookkeeping):
        with contextlib.ExitStack() as stack:
            if not bookkeeping:
                stack.enter_context(_the_bookkeeping_switched_off())
            directory = tmp_path / ('with' if bookkeeping else 'without')
            directory.mkdir()
            ctx = native_stack(directory, monkeypatch, held=100)
            try:
                executor = ctx.executor
                close = _a_holding_whose_close_was_refused_once(ctx, monkeypatch, clock)
                own_number = close['payload']['proposal_id']
                operators, before = _an_operators_sell_approved_and_never_sent(ctx, monkeypatch, never_sent)
                assert own_number != operators
                with caplog.at_level(logging.WARNING):
                    for _pass in range(5):
                        executor.manage_positions()
                by_the_executor = list(ctx.server.placed[1:])
                for trade in by_the_executor:
                    ctx.fill(trade)
                for _pass in range(2):
                    executor.manage_positions()
                closed = executor.intents.get(close['intent_id'])
                mark = len(ctx.server.placed)
                second = ctx.sdk.approve(operators)
                return dict(
                    sent_by_the_executor=[(action, order_type, quantity, reference.split('|')[0])
                                          for action, order_type, quantity, reference in _orders(by_the_executor)],
                    stamped=_stamps(ctx, by_the_executor),
                    resumed_on_its_own=(closed['payload']['proposal_id'] == own_number,
                                        closed['payload'].get('resume_approval'),
                                        closed['payload'].get('foreign_proposal_ids')),
                    close=closed['status'], holding=executor.state.open_position(ctx.owner, ctx.contract.conId),
                    account=ctx.server.inventory,
                    operators_row_unchanged=_row(ctx.proposals, operators) == before,
                    second_approval=(second.is_success(),
                                     str(second.error).replace(f'#{operators}', '#N')),
                    sent_on_the_second_approval=_orders(ctx.server.placed[mark:]),
                    warnings=_foreign_warnings(caplog))
            finally:
                ctx.stop()

    with_the_check, as_it_was = run(True), run(False)

    assert with_the_check == as_it_was == dict(
        sent_by_the_executor=[('SELL', 'MKT', 4.0, 'native_owner')], stamped=[('SELL', 4.0, True)],
        resumed_on_its_own=(True, True, None), close='FILLED', holding=None, account=100,
        operators_row_unchanged=True,
        second_approval=(False, 'Proposal #N is APPROVED, not PENDING'),
        sent_on_the_second_approval=[], warnings=[])


# ---------------------------------------------------------------------------
# Where the close went out BEFORE the check too: the executor read the answer to its approval
# of the other proposal as a clean refusal. The other row REJECTED; the other proposal's order
# refused by the trader without being sent.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('held,sold_outside_to,quantity', [(100, None, 4.0), (0, 3, 3.0)],
                         ids=['the account as it was', 'one of the four sold outside before the retry'])
def test_where_the_close_went_out_before_the_check_it_goes_out_no_later_with_it(
        tmp_path, monkeypatch, clock, held, sold_outside_to, quantity):
    """"A foreign number is a state in which the exit was not sent at all" is not true of
    every such state. Wherever the executor read the answer to its approval of the OTHER
    proposal as a clean refusal, it filed the close REJECTED and the standing request was
    retried with a proposal of its own: the strategy's SELL went out before the check as
    well, one attempt later. Those are the states in which the check could have DELAYED an
    exit, and two kinds of them are driven. This test is the first, a REJECTED other row:
    the resume is refused in so many words ('is REJECTED, not PENDING'). The test after it
    is the second: a PENDING or an APPROVED other proposal whose order the trader refuses
    without sending it.

    With the check the first, wasted attempt is not made, and the exit is not delayed:
    counted in management passes, the SELL is on the wire no later with the check than as
    it was - with the account unchanged, and when the fresh proposal is sized to a position
    that moved (with the check the trader then refuses the re-used intent id once and a
    second close sells: one refused attempt, as there was before the check)."""
    def passes_until_the_sell(bookkeeping):
        with contextlib.ExitStack() as stack:
            if not bookkeeping:
                stack.enter_context(_the_bookkeeping_switched_off())
            directory = tmp_path / ('with' if bookkeeping else 'without')
            directory.mkdir()
            ctx = native_stack(directory, monkeypatch, held=held)
            try:
                executor = ctx.executor
                close = _a_holding_whose_close_was_refused_once(ctx, monkeypatch, clock)
                other = _operators_proposal(ctx, 'BUY', 9, 'not reviewed yet')
                _drive(ctx.proposals, other, 'REJECTED')
                before = _row(ctx.proposals, other)
                executor.intents.update(close, proposal_id=int(other))
                if sold_outside_to is not None:
                    ctx.server.inventory = sold_outside_to
                sells = []
                for _pass in range(6):
                    executor.manage_positions()
                    sells.append(len([trade for trade in ctx.server.placed if trade.order.action == 'SELL']))
                assert _row(ctx.proposals, other) == before, 'REJECTED before and after, with the check and without'
                attempts = [(intent['status'], (intent['payload'].get('error') or '').replace(f'#{other}', '#N'))
                            for intent in executor.intents.all(kind='CLOSE')]
                return sells, _orders(ctx.server.placed[1:]), attempts
            finally:
                ctx.stop()

    with_the_check, sent, attempts = passes_until_the_sell(True)
    as_it_was, sent_before, attempts_before = passes_until_the_sell(False)

    # One SELL, the strategy's, for what it holds - with the check and as it was.
    for orders in (sent, sent_before):
        (action, order_type, sold, reference), = orders
        assert (action, order_type, sold) == ('SELL', 'MKT', quantity)
        assert reference.startswith('native_owner|mmr:auto-')
    assert with_the_check[-1] == as_it_was[-1] == 1
    # As it was, the first attempt was spent on the other proposal and a second close sold.
    assert attempts_before == [('REJECTED', 'Proposal #N is REJECTED, not PENDING'), ('WORKING', '')]
    # With the check that attempt is not made: the same close sells, under its own intent id -
    # unless the fresh proposal is sized to a position that moved, which the trader refuses
    # once for a re-used intent id; then a second close sells, as it did before.
    assert attempts == ([('WORKING', f'RETRYABLE: intent {sent[0][3].split(":")[1]}: {TRANSIENT}')]
                        if sold_outside_to is None else
                        [('REJECTED', 'intent ID reused with a different account or payload'), ('WORKING', '')])
    # Either way it is on the wire in the same management pass, or an earlier one.
    assert with_the_check.index(1) <= as_it_was.index(1), (with_the_check, as_it_was)


def _market_data_goes_dark(ctx):
    """No quote anywhere: not for the SDK, and not for the trader's own valuation of an opening."""
    def dark(*args, **kwargs):
        raise ConnectionError('market data farm connection is broken')

    ctx.sdk.snapshot = dark
    ctx.rpc.get_snapshot = dark
    ctx.server.client.get_snapshot = mock.AsyncMock(side_effect=dark)
    ctx.server.client.ib.tickers = lambda: []


def _at_the_broker(ctx):
    """(market SELLs, stop placements, cancels) the broker has received so far."""
    return (len([trade for trade in ctx.server.placed
                 if trade.order.action == 'SELL' and trade.order.orderType == 'MKT']),
            len([trade for trade in ctx.server.placed if trade.order.orderType == 'STP']),
            len(ctx.cancel_calls))


NO_PRICE = 'Risk gate: no price available to value the position'
TOO_LARGE = 'Risk gate: position concentration too high'
# The other proposal is an operator's BUY that the trader REFUSES without sending anything:
# (what it is, the account before the strategy's 4, what the account holds at the retry, what
# the strategy then sells) -> (its quantity, already APPROVED by its owner, market data dark,
# how the risk gate's refusal begins)
REFUSED_BY_THE_TRADER = {
    ('PENDING, and there is no price to value it', 100, None, 4.0): (9, False, True, NO_PRICE),
    ('PENDING, no price, and one of the four sold outside before the retry', 0, 3, 3.0): (9, False, True, NO_PRICE),
    ('PENDING, and far over the position limit', 100, None, 4.0): (5_000_000, False, False, TOO_LARGE),
    ('APPROVED and never sent, and there is no price to value it', 100, None, 4.0): (9, True, True, NO_PRICE),
}


@pytest.mark.parametrize('the_other,held,sold_outside_to,quantity', list(REFUSED_BY_THE_TRADER),
                         ids=[case[0] for case in REFUSED_BY_THE_TRADER])
def test_where_the_trader_refused_the_other_proposals_order_the_close_goes_out_no_later_with_the_check(
        tmp_path, monkeypatch, the_other, held, sold_outside_to, quantity):
    """The other state in which the close went out before the check too: the number names a
    PENDING or an APPROVED proposal whose ORDER the trader refuses without sending it - here
    an operator's BUY the risk gate refuses, for want of a price (market data dark) or for
    its size. Beside the strategy's own stop.

    AS IT WAS - and on 4e44d43, the unit's base, where there is no check, measured in a
    tree of it: the same counts after each pass, calls, rows and filings - the executor's
    resume put the OTHER proposal to the trader (one call under 'proposal:N'); the risk gate
    refused it and nothing was sent; that left the operator's proposal FAILED - spent by the
    executor, on nobody's request; the close was filed REJECTED ('refused, nothing sent') and
    a second close sold, in the same management pass.

    WITH the check no call is made for the other proposal, its row stays exactly as it was
    (PENDING, or APPROVED), and the same close sells under its own intent id - or, where the
    position moved, the trader refuses the re-used intent id once and a second close sells:
    one refused attempt, as before. So the exit is not delayed here either: after each of
    six management passes the broker has received the same with the check as it had before
    it - one SELL from the first pass on, the one stop placed for the holding, and its one
    cancel, made by the close."""
    amount, approved, dark, refusal = REFUSED_BY_THE_TRADER[(the_other, held, sold_outside_to, quantity)]

    def six_passes(bookkeeping):
        with contextlib.ExitStack() as stack:
            if not bookkeeping:
                stack.enter_context(_the_bookkeeping_switched_off())
            ctx = _native(tmp_path, monkeypatch, 'with' if bookkeeping else 'without', '8', held=held)
            try:
                executor = ctx.executor
                close = _a_holding_whose_close_was_refused_once(ctx, monkeypatch, ctx.clock)
                assert _at_the_broker(ctx) == (0, 1, 1), 'premise: the refused close had cancelled the stop'
                other = _operators_proposal(ctx, 'BUY', amount, 'not reviewed yet')
                if approved:
                    assert ctx.proposals.try_transition(other, 'PENDING', 'APPROVED')
                before = _row(ctx.proposals, other)
                executor.intents.update(close, proposal_id=int(other))
                if dark:
                    _market_data_goes_dark(ctx)
                if sold_outside_to is not None:
                    ctx.server.inventory = sold_outside_to
                after_each_pass = []
                for _pass in range(6):
                    executor.manage_positions()
                    after_each_pass.append(_at_the_broker(ctx))
                return dict(
                    after_each_pass=after_each_pass, before=before, after=_row(ctx.proposals, other),
                    sells=[order for order in _orders(ctx.server.placed[1:]) if order[:2] == ('SELL', 'MKT')],
                    put_to_the_trader=[(call['action'], float(call['quantity'])) for call in ctx.rpc_calls
                                       if call.get('client_intent_id') == f'proposal:{other}'],
                    attempts=[(intent['status'], intent['payload'].get('error') or '')
                              for intent in executor.intents.all(kind='CLOSE')])
            finally:
                ctx.stop()

    with_the_check, as_it_was = six_passes(True), six_passes(False)

    # At the broker, after each pass: one SELL, the holding's one stop, its one cancel - the same.
    assert with_the_check['after_each_pass'] == as_it_was['after_each_pass'] == [(1, 1, 1)] * 6
    # The SELL is the strategy's, for what it holds - with the check and as it was.
    for run in (with_the_check, as_it_was):
        (_action, _order_type, sold, reference), = run['sells']
        assert sold == quantity and reference.startswith('native_owner|mmr:auto-')
    # As it was, the executor put the other proposal to the trader, which refused it: the first
    # attempt was spent on it, the operator's proposal was left FAILED, and a second close sold.
    assert as_it_was['put_to_the_trader'] == [('BUY', float(amount))]
    assert as_it_was['before'][3] == ('APPROVED' if approved else 'PENDING')
    assert (as_it_was['after'][3], as_it_was['after'][5]) == ('FAILED', [])
    (first, error), second = as_it_was['attempts']
    assert first == 'REJECTED' and error.startswith(refusal) and second == ('WORKING', '')
    # With the check nothing is asked of the trader for it and its row is as it was...
    assert with_the_check['put_to_the_trader'] == [] and with_the_check['after'] == with_the_check['before']
    assert with_the_check['before'][3] == ('APPROVED' if approved else 'PENDING')
    # ...and the same close sells under its own intent id - unless the fresh proposal is sized
    # to a position that moved: the trader refuses that once, and a second close sells.
    own = with_the_check['sells'][0][3].split(':')[1]
    assert with_the_check['attempts'] == (
        [('WORKING', f'RETRYABLE: intent {own}: {TRANSIENT}')] if sold_outside_to is None else
        [('REJECTED', 'intent ID reused with a different account or payload'), ('WORKING', '')])


# ---------------------------------------------------------------------------
# The one write the check adds, failing.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('bookkeeping', [True, False], ids=['with the check', 'as it was'])
def test_a_close_still_goes_out_in_the_same_pass_when_the_drop_cannot_be_written(
        tmp_path, monkeypatch, caplog, bookkeeping):
    """Beside the strategy's stop. The number the refused close recorded is an operator's
    PENDING BUY 9, and the intent journal fails once - at the write that would record the
    number as dropped, the one write the check adds.

    WITH the check that attempt is filed as any close that fails before approve is filed
    (REJECTED, 'journal write failed'); the standing request is retried in the same pass by
    a second close with a proposal of its own, and the strategy's SELL 4 is at the broker
    after the FIRST management pass. The operator's proposal is untouched, nothing is asked
    of the trader for it, and no stop is placed in between. The WARNING had by then said
    'the number is dropped and a proposal is created for this intent': in that attempt
    neither happened - the number is still on the REJECTED attempt's record - and the exit
    went out all the same, under the second close.

    AS IT WAS - and on 4e44d43, the unit's base, where there is no check, measured in a
    tree of it: the same orders, rows and filings - no such write is made: the executor
    approved the operator's BUY 9, which was placed and filed as the close's order, and the
    strategy's 4 were never sold - held with the stop already cancelled."""
    with contextlib.ExitStack() as stack:
        if not bookkeeping:
            stack.enter_context(_the_bookkeeping_switched_off())
        ctx = _native(tmp_path, monkeypatch, 'stack', '8')
        try:
            conid, executor = ctx.contract.conId, ctx.executor
            close = _a_holding_whose_close_was_refused_once(ctx, monkeypatch, ctx.clock)
            operators = _operators_proposal(ctx, 'BUY', 9, 'not reviewed yet')
            before = _row(ctx.proposals, operators)
            executor.intents.update(close, proposal_id=int(operators))
            update, writes_refused = executor.intents.update, []

            def the_drop_is_not_written(intent, **changes):
                if 'foreign_proposal_ids' in changes and not writes_refused:
                    writes_refused.append(dict(changes))
                    raise OSError('journal write failed')
                return update(intent, **changes)

            monkeypatch.setattr(executor.intents, 'update', the_drop_is_not_written)
            after_each_pass = []
            with caplog.at_level(logging.WARNING):
                for _pass in range(5):
                    executor.manage_positions()
                    after_each_pass.append(_at_the_broker(ctx))
            sent = _orders(ctx.server.placed[2:])                   # after the entry and its stop
            after = _row(ctx.proposals, operators)
            put_to_the_trader = [call for call in ctx.rpc_calls
                                 if call.get('client_intent_id') == f'proposal:{operators}']
            attempts = [(intent['status'], intent['payload'].get('error') or '',
                         intent['payload'].get('proposal_id') == operators,
                         intent['payload'].get('foreign_proposal_ids'))
                        for intent in executor.intents.all(kind='CLOSE')]
            for trade in ctx.server.placed[2:]:
                if trade.order.action == 'SELL':
                    ctx.fill(trade)
            for _pass in range(2):
                executor.manage_positions()
            holding = executor.state.open_position(ctx.owner, conid)
            working_stops = [trade for trade in ctx.server.placed if trade.order.orderType == 'STP'
                             and trade.orderStatus.status in ('Submitted', 'PreSubmitted', 'PendingSubmit')]
            warnings = _foreign_warnings(caplog)
        finally:
            ctx.stop()

    if bookkeeping:
        # The write failed once; the attempt was filed REJECTED with the number still on it...
        assert writes_refused == [dict(proposal_id=None, resume_approval=False, foreign_proposal_ids=[operators])]
        assert attempts == [('REJECTED', 'journal write failed', True, None), ('WORKING', '', False, None)]
        # ...and a second close sold the strategy's 4 in the same pass: no stop placed in between.
        assert after_each_pass == [(1, 1, 1)] * 5
        (action, order_type, sold, reference), = sent
        assert (action, order_type, sold) == ('SELL', 'MKT', 4.0) and reference.startswith('native_owner|mmr:auto-')
        assert reference != f"{ctx.owner}|mmr:{close['intent_id']}", 'under the second close, not the refused attempt'
        assert holding is None and ctx.server.inventory == 100
        # The operator's proposal: untouched, and never put to the trader.
        assert after == before and put_to_the_trader == []
        assert warnings == [warning_line(close, operators, 'PENDING', None)]
    else:
        # No such write. The operator's BUY 9 went out as the close's order; the 4 were never sold.
        assert writes_refused == [] and warnings == []
        assert after_each_pass == [(0, 1, 1)] * 5
        assert sent == [('BUY', 'MKT', 9.0, f'proposal|mmr:proposal:{operators}')]
        assert after[3] == 'EXECUTED' and len(put_to_the_trader) == 1
        assert [attempt[0] for attempt in attempts] == ['WORKING']
        assert holding['quantity'] == 4 and working_stops == [], 'held, with its stop already cancelled'
