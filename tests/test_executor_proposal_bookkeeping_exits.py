"""The executor's proposal bookkeeping changes nothing an exit does (exit safety of BUG-13 and BUG-82).

Two things were added to ``AutoExecutor._submit_intent``:

* an opening that is refused, or fails, between ``propose`` and ``approve`` withdraws the
  proposal it created (BUG-13, tests/test_executor_refused_opening_proposal.py);
* before a recorded proposal number is approved the row is read, and a number that names
  somebody else's proposal is dropped (BUG-82, tests/test_executor_recorded_proposal_identity.py).

Neither may refuse, delay, shrink or resize an exit, or cancel a protective order that
stays working. This file is the measurement behind that: every exit is driven twice - with
the bookkeeping, and with it switched off, which is the executor as it was before - and
the two runs are compared.

ONE ORDER IS REFUSED THAT THE SERVER CAN CLASSIFY AS AN EXIT, and it is the order the
withdrawal exists to refuse: a later approval of the abandoned opening's OWN proposal. It
was created as an opening and is refused whatever the position is by then. If the account
has gone short by then - outside the strategy, which is long-only - that BUY would reduce
the short, and before the withdrawal it went out (the review of this unit measured it:
BUY 4 stamped exit-class against a short of ten; BUY 2 exit-class and BUY 2 opening against
a short of two). It cannot be separated from the withdrawal - a proposal is withdrawn or it
is not, and what the account holds when somebody approves it later is not known when the
opening is refused - so it is stated here and tested as it is
(``test_the_abandoned_openings_own_approval_is_refused_also_when_the_account_is_short_by_then``):
the leftover's approval places nothing; a cover the operator asks for as one is approved
and goes out. Whether that refusal may stand is the owner's to say.

OVER THE MODEL BROKER (a real AutoExecutor, tests/executor_model_broker.py), with the
proposals ALSO written to a real ``ProposalStore`` in the executor's database, so that the
withdrawal has rows to withdraw and the identity check has rows to read. Each exit comes
AFTER an opening of the same strategy and instrument was refused between propose and
approve - the state the withdrawal creates: a SELL signal, an operator's close, a time
exit, a close clamped to what the account still holds, a close beside shares nobody
attributes, a close deferred behind somebody else's order, the journal-independent
emergency path, a part-filled close, a close after a restart, a pyramided stack, one of two
strategies selling, a holding sold between two others, a holding bought on the next bar
under a 300 s cooldown (a refused opening arms none). And the exits around a pyramid ADD
that is refused, or fails, while the strategy holds: the stack sold by signal, by the
operator, by its time exit, by the emergency path, by its own stop, after a later add that
is bought; and a close that is RESUMED after a lost reply (the path the identity check sits
on). Compared: every call the executor makes to the trader (name and arguments, in order),
every order at the broker, the executor's own tables, its intent journal and the model
clock at the end - which moves on every reading, so one more or one fewer clock read would
show. What differs is what the fix is: the abandoned proposal's own row (REJECTED instead
of PENDING), stated per scenario.

THROUGH THE REAL SDK AND TRADER (``stale_state_support.native_stack``: MMR's propose and
approve, the proposal store, the RPC handlers, the Trader's coordinator and placement sink
over a fake broker transport): the orders and cancels that reach the broker for a SELL
signal, an operator's close, a time exit and a close beside the strategy's own stop, each
after a refused add, and for a resumed close - written out, and the same either way. And
what is newly refused in that state beside what is not: a later approval of the abandoned
add places nothing; an operator's pending close in the same store is approved and goes
out; the strategy's own SELL goes out.

ONE SCENARIO DIFFERS, AND IS MEANT TO: a close whose recorded number names another
proposal. It is stated at the end, as it is with the check and as it was without - over
the model broker, and through both real services for every status the other proposal can
be in: that proposal is unchanged, no order goes out under its intent id, and the
strategy's own SELL does. Two corners of it are stated by themselves, because "the exit
was not sent at all before" is not the whole of either:

* the other proposal can itself be an EXIT - an operator's SELL nobody has approved. As
  it was, the executor's resume sent it, on nobody's request; with the check it stays
  PENDING and goes out when its owner approves it, and the strategy's own SELL goes out
  meanwhile;
* for a REJECTED other proposal the strategy's SELL went out before the check too, one
  attempt later. With the check it is on the wire in the same management pass, never a
  later one.
"""
import contextlib
import functools
import logging
import threading
from unittest import mock

import pandas as pd
import pytest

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
    """The executor as it was before the fix: nothing is withdrawn, and no recorded number
    is ever found to be somebody else's."""
    stack = contextlib.ExitStack()
    stack.enter_context(mock.patch.object(
        AutoExecutor, '_withdraw_unapproved_proposals', lambda self, intent, reason: [], create=True))
    stack.enter_context(mock.patch.object(
        AutoExecutor, '_recorded_proposal_is_foreign', lambda self, intent, proposal_id: False, create=True))
    return stack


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
    refused between propose and approve: its exits run in the state the withdrawal creates."""
    @functools.wraps(scenario)
    def run(harness):
        _a_refused_buy(harness, 140)
        assert harness.holding(OWNER, ALPHA.conid) is None
        scenario(harness)
    return run


def _refused_opening_then_bought_inside_the_cooldown_and_sold(harness):
    """A refused opening arms no cooldown and holds no reservation, before the fix and after
    it: under a 300 s cooldown the BUY of the next bar opens, and its holding is sold."""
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
# quantity, final status), the proposals the bookkeeping withdraws on the way: how many)
EXITS = {
    # Every exit a holding can take, after an opening of the same key was refused.
    'sell signal': (after_a_refused_opening(_sell_signal), STOPPED_THEN_CLOSED, 1),
    'operator close': (after_a_refused_opening(_operator_close), STOPPED_THEN_CLOSED, 1),
    'time exit': (after_a_refused_opening(_time_exit), STOPPED_THEN_CLOSED, 1),
    'close clamped to the account': (after_a_refused_opening(_close_clamped_to_what_the_account_still_holds),
                                     [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 60, 'Cancelled'),
                                      ('close', 'MKT', 60, 'Filled')], 1),
    'close beside manual shares': (after_a_refused_opening(_close_beside_shares_nobody_attributes),
                                   STOPPED_THEN_CLOSED, 1),
    'deferred close': (after_a_refused_opening(_close_deferred_behind_somebody_elses_order),
                       STOPPED_THEN_CLOSED, 1),
    'emergency exit': (after_a_refused_opening(_emergency_exit),
                       [('stop', 'STP', 140, 'Cancelled'), ('emergency', 'MKT', 140, 'Filled')], 1),
    'part-filled close': (after_a_refused_opening(_part_filled_close), STOPPED_THEN_CLOSED, 1),
    'close after a restart': (after_a_refused_opening(_close_after_a_restart), STOPPED_THEN_CLOSED, 1),
    'pyramided stack': (after_a_refused_opening(_a_pyramided_stack_is_sold_whole),
                        [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 200, 'Cancelled'),
                         ('close', 'MKT', 200, 'Filled')], 1),
    'two strategies, one sells': (after_a_refused_opening(_one_strategy_sells_and_the_other_keeps_its_shares),
                                  STOPPED_THEN_CLOSED, 1),
    'sold between two holdings': (after_a_refused_opening(_sold_between_two_holdings), STOPPED_THEN_CLOSED * 2, 1),
    'bought inside the cooldown, then sold': (_refused_opening_then_bought_inside_the_cooldown_and_sold,
                                              STOPPED_THEN_CLOSED, 1),
    # A pyramid add is refused (or fails) while the strategy holds; then the stack leaves.
    'refused add, then sell signal': (_refused_add_then_sell_signal, STOPPED_THEN_CLOSED, 1),
    'failed add, then sell signal': (_failed_add_then_sell_signal, STOPPED_THEN_CLOSED, 1),
    'refused add, then operator close': (_refused_add_then_operator_close, STOPPED_THEN_CLOSED, 1),
    'refused add, then time exit': (_refused_add_then_time_exit, STOPPED_THEN_CLOSED, 1),
    'refused add, then emergency exit': (_refused_add_then_emergency_exit,
                                         [('stop', 'STP', 140, 'Cancelled'), ('emergency', 'MKT', 140, 'Filled')],
                                         1),
    # The holding's own stop: working before the add, untouched by its refusal, and it fills.
    'refused add, then the stop fills': (_refused_add_then_the_stop_fills, [('stop', 'STP', 140, 'Filled')], 1),
    'refused add, a later add, then sold': (_refused_add_then_a_later_add_and_the_stack_is_sold,
                                           [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 200, 'Cancelled'),
                                            ('close', 'MKT', 200, 'Filled')], 1),
    # A close resumed after a lost reply: the identity check reads its own proposal's row.
    'resumed close': (_resumed_close, STOPPED_THEN_CLOSED, 0),
    'refused add, then a resumed close': (_refused_add_then_a_resumed_close, STOPPED_THEN_CLOSED, 1),
}


def _bookkeeping_heard(heard):
    return [message for message in heard.loud()
            if 'could be withdrawn' in message or 'was not created for it' in message]


def run_exit(name, *, bookkeeping=True):
    """Drive one exit scenario. Returns (everything that can be compared, the proposal
    store's rows as (number, action, status, reason), what the bookkeeping said)."""
    scenario, _sells, _withdrawn = EXITS[name]
    with contextlib.ExitStack() as stack:
        if not bookkeeping:
            stack.enter_context(_the_bookkeeping_switched_off())
        harness, heard, store = stack.enter_context(executor_with_a_proposal_store())
        calls = _record_calls(harness.broker)
        scenario(harness)
        rows = [(int(number), action, status, reason) for number, action, status, reason in store.db.execute(
            'SELECT id, action, status, rejection_reason FROM trade_proposals ORDER BY id', fetch='all')]
        return _everything(harness, calls), rows, _bookkeeping_heard(heard)


@pytest.mark.parametrize('name', sorted(EXITS))
def test_an_exit_reaches_the_broker_the_same_with_the_bookkeeping_as_without_it(name):
    _scenario, sells, withdrawn = EXITS[name]

    done, rows, heard = run_exit(name)
    undone, rows_before, heard_before = run_exit(name, bookkeeping=False)

    # The scenario is the one it claims to be: the exit went out in full, nothing harmful was asked for.
    assert [(row['kind'], row['orderType'], row['totalQuantity'], row['status'])
            for row in done['orders'] if row['orderRef'] == OWNER and row['action'] == 'SELL'] == sells
    assert done['violations'] == [] and [row for row in done['owned'] if row[0] == OWNER and row[2]] == []
    # ...it passed through the bookkeeping: the abandoned proposal is withdrawn, and was not before
    # (this model never moves a proposal's row, so every row that is not PENDING is the bookkeeping's)...
    moved = [row for row in rows if row[2] != 'PENDING']
    assert len(moved) == withdrawn and all(
        (action, status) == ('BUY', 'REJECTED')
        and reason in (REFUSAL, 'opening failed before approval: authority unavailable')
        for _number, action, status, reason in moved)
    assert rows_before == [(number, action, 'PENDING', '') for number, action, _status, _reason in rows]
    # ...which had nothing to report, because nothing was left behind...
    assert heard == [] and heard_before == []
    # ...and not one call to the trader, order, row of the executor or clock reading differs.
    assert done == undone


def test_the_comparison_can_tell_two_runs_apart():
    """The control of the comparison itself: two different scenarios are NOT equal, and one
    more management pass shows - so "equal" above is a finding, not a habit."""
    signal, _rows, _heard = run_exit('refused add, then sell signal')
    operator, _rows, _heard = run_exit('refused add, then operator close')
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


def test_the_scenarios_pass_through_the_new_code():
    """So that "the same with as without" is about code that ran: the withdrawal is called
    for the refused and for the failed add, and the identity check for the resumed close."""
    withdrawals, checks = [], []
    withdraw, check = AutoExecutor._withdraw_unapproved_proposals, AutoExecutor._recorded_proposal_is_foreign

    def withdrawing(self, intent, reason):
        answer = withdraw(self, intent, reason)
        withdrawals.append((intent['kind'], reason, answer))
        return answer

    def checking(self, intent, proposal_id):
        answer = check(self, intent, proposal_id)
        checks.append((intent['kind'], intent['payload'].get('resume_approval'), answer))
        return answer

    with mock.patch.object(AutoExecutor, '_withdraw_unapproved_proposals', withdrawing), \
            mock.patch.object(AutoExecutor, '_recorded_proposal_is_foreign', checking):
        for name in ('refused add, then a resumed close', 'failed add, then sell signal'):
            with executor_with_a_proposal_store() as (harness, _heard, _store):
                EXITS[name][0](harness)
    assert withdrawals == [('OPEN', REFUSAL, []),
                           ('OPEN', 'opening failed before approval: authority unavailable', [])]
    assert checks == [('CLOSE', True, False)]


# ---------------------------------------------------------------------------
# The same through the real SDK, the RPC handlers and the Trader.
# ---------------------------------------------------------------------------

EXECUTOR = 'native_owner|mmr:auto-*'


def _native(tmp_path, monkeypatch, name, protective_pct):
    clock = Clock()
    executor_environment(monkeypatch, clock, protective_pct=protective_pct)
    directory = tmp_path / name
    directory.mkdir()
    ctx = native_stack(directory, monkeypatch, held=100)
    ctx.clock = clock
    return ctx


def _holding_of_four_with_a_refused_add(ctx):
    """The strategy buys 4 (the account holds 100 of its own); then a pyramid add of 4 is
    refused between propose and approve. Returns the add's proposal number."""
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
    return add['payload']['proposal_id']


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
    the broker, what the executor and the proposal store hold afterwards, and the add's
    proposal as it was left."""
    with contextlib.ExitStack() as stack:
        if not bookkeeping:
            stack.enter_context(_the_bookkeeping_switched_off())
        ctx = _native(tmp_path, monkeypatch, 'with' if bookkeeping else 'without', protective_pct)
        try:
            wire = record_the_wire(ctx.server)
            abandoned = _holding_of_four_with_a_refused_add(ctx)
            _native_exit(ctx, monkeypatch, exit_by)
            position = ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)
            state = comparable(dict(
                wire=wire,
                intents=[[intent['kind'], intent['status'], intent['payload'].get('proposal_id'),
                          intent['payload'].get('order_ids'), intent['payload'].get('error')]
                         for intent in ctx.executor.intents.all(strategy=ctx.owner, conid=ctx.contract.conId)],
                rows=[[row.id, row.action, row.quantity, row.status if row.id != abandoned else 'the abandoned add',
                       row.order_ids] for row in sorted(ctx.proposals.query(), key=lambda row: row.id)],
                inventory=float(ctx.server.inventory), holding=position['quantity'] if position else None,
                protection_calls=[[call['action'], call['quantity'], call['order_type'], call['aux_price']]
                                  for call in ctx.protection_calls],
                cancels=list(ctx.cancel_calls)))
            row = ctx.proposals.get(abandoned)
            return state, (row.action, row.quantity, row.status, row.rejection_reason)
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
def test_through_the_real_sdk_and_trader_the_exit_after_a_refused_add_is_the_same(
        tmp_path, monkeypatch, exit_by, protective_pct):
    done, abandoned = run_native_exit(tmp_path, monkeypatch, exit_by, protective_pct)
    undone, abandoned_before = run_native_exit(tmp_path, monkeypatch, exit_by, protective_pct, bookkeeping=False)

    assert done['wire'] == NATIVE_WIRE[(exit_by, protective_pct)]
    assert done['holding'] is None and done['inventory'] == 100.0
    # What the fix is: the add's proposal can no longer be approved...
    assert abandoned == ('BUY', 4.0, 'REJECTED', REFUSAL) and abandoned_before == ('BUY', 4.0, 'PENDING', '')
    # ...and nothing else: the same orders and cancels in the same order, the same intents
    # and proposals, the same calls for protection.
    assert done == undone


# ---------------------------------------------------------------------------
# What is newly refused in that state, and what is not.
# ---------------------------------------------------------------------------

def test_exits_still_go_out_beside_an_opening_whose_proposal_was_withdrawn(
        native_submit_owner, monkeypatch):  # noqa: F811
    """Real ``MMR.propose`` / ``MMR.approve``, the real proposal store and the coordinated
    Trader with ``require_proposal_approval`` on. The strategy holds 4 of the account's 104
    and an operator's SELL 10 waits for review. A pyramid add is refused between propose and
    approve, and its proposal is withdrawn - the one thing that is newly refused is a later
    approval of THAT proposal. The operator's close is approved and goes out; the strategy's
    own SELL goes out for the 4 it holds."""
    ctx = native_submit_owner
    conid = ctx.contract.conId

    def at(bar_ts):
        monkeypatch.setattr(ctx.manager, '_now_utc',
                            lambda: (bar_ts.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
        return bar_ts

    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, bar_ts=at(TS)))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, conid)['quantity'] == 4
    operators_close, _leverage, _snapshot = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action='SELL', quantity=10,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
        source='manual', reasoning='trim', metadata={'con_id': conid})

    # The add: authority is there when it is decided and gone when it is to be approved.
    answers = iter([True, False])
    ctx.manager.authority_check = lambda strategy, generation: next(answers, False)
    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, deployment_generation='generation-1',
                                         bar_ts=at(TS + pd.Timedelta(minutes=1))))
    add = next(intent for intent in ctx.manager.intents.all(kind='OPEN') if intent['status'] == 'REJECTED')
    abandoned = add['payload']['proposal_id']
    assert add['payload']['error'] == REFUSAL and len(ctx.server.placed) == 1
    assert ctx.proposals.get(abandoned).status == 'REJECTED'
    assert ctx.proposals.get(abandoned).rejection_reason == REFUSAL
    assert ctx.proposals.get(operators_close).status == 'PENDING', "the operator's proposal is not the add's"

    # Newly refused: the abandoned opening.
    refused = ctx.sdk.approve(abandoned)
    assert not refused.is_success() and refused.error == f'Proposal #{abandoned} is REJECTED, not PENDING'
    assert len(ctx.server.placed) == 1
    # Not refused: the operator's close, in the same store...
    assert ctx.sdk.approve(operators_close).is_success()
    # ...and the strategy's own exit, for exactly what it holds.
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
# The one order the withdrawal refuses that the server can call an exit.
# ---------------------------------------------------------------------------

def _submitted(ctx, trade):
    """What the trader recorded when it sent ``trade``: (action, quantity, stamped exit-class)."""
    return [(event.action, event.quantity, bool((event.metadata or {}).get('exit_class')))
            for event in ctx.server.event_store.query_by_order_ids([trade.order.orderId])
            if event.event_type == EventType.ORDER_SUBMITTED]


@pytest.mark.parametrize('short,reduces,opens', [(10, 4.0, 0.0), (2, 2.0, 2.0)],
                         ids=['short ten - the BUY would only reduce', 'short two - the BUY would cross'])
def test_the_abandoned_openings_own_approval_is_refused_also_when_the_account_is_short_by_then(
        native_submit_owner, monkeypatch, short, reduces, opens):  # noqa: F811
    """THE EXCEPTION, as built. The approval the withdrawal refuses is the approval of the
    abandoned opening's own proposal - whatever the position is by then. If the account is
    SHORT by then (the executor is long-only: a short comes from outside the strategy), that
    BUY is an order the server classifies as an exit: the whole of it against a short of ten,
    its first two shares against a short of two. Before the withdrawal it went out, under the
    REJECTED intent's id: BUY 4 stamped exit-class against the ten; BUY 2 exit-class and
    BUY 2 opening against the two, which left the account long 2 with no holding and no
    stop. With the withdrawal it is refused at once, in so many words, and nothing is placed.
    What is not refused is a cover somebody asks for as one: the operator's own proposal for
    the short is approved, goes out stamped exit-class, and the account is flat.

    Real ``MMR.propose`` / ``MMR.approve``, the real proposal store and the coordinated
    Trader with ``require_proposal_approval`` on; only the broker transport is a fake."""
    ctx = native_submit_owner
    conid = ctx.contract.conId

    def at(bar_ts):
        monkeypatch.setattr(ctx.manager, '_now_utc',
                            lambda: (bar_ts.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
        return bar_ts

    # The strategy buys 4; its pyramid add is refused between propose and approve; it sells its 4.
    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, bar_ts=at(TS)))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()
    answers = iter([True, False])
    ctx.manager.authority_check = lambda strategy, generation: next(answers, False)
    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, deployment_generation=GENERATION,
                                         bar_ts=at(TS + pd.Timedelta(minutes=1))))
    add = next(intent for intent in ctx.manager.intents.all(kind='OPEN') if intent['status'] == 'REJECTED')
    abandoned = add['payload']['proposal_id']
    assert add['payload']['error'] == REFUSAL and ctx.proposals.get(abandoned).status == 'REJECTED'
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=at(TS + pd.Timedelta(minutes=2))))
    _buy, closing = ctx.server.placed
    ctx.fill(closing)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, conid) is None and ctx.server.inventory == 100

    # Outside the strategy the account goes short. The server would now call the add's BUY 4 a reduction.
    ctx.server.inventory = -short
    assert ctx.server.order_reduces_exposure(ctx.contract, 'BUY', 4.0) is True
    assert ctx.server.split_for_order(ctx.contract, 'BUY', 4.0) == SplitPlan(reduces, opens)

    # Refused all the same: the proposal was withdrawn with the opening it was created for.
    refused = ctx.sdk.approve(abandoned)
    assert not refused.is_success() and refused.error == f'Proposal #{abandoned} is REJECTED, not PENDING'
    assert len(ctx.server.placed) == 2 and ctx.server.inventory == -short
    assert ctx.proposals.get(abandoned).order_ids == []

    # Not refused: the cover the operator asks for. It is an exit, and it is sent as one.
    cover, _leverage, _snapshot = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action='BUY', quantity=short,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
        source='manual', reasoning='cover the short', metadata={'con_id': conid})
    assert ctx.sdk.approve(cover).is_success()
    _buy, _sell, covering = ctx.server.placed
    assert (covering.order.action, covering.order.orderType, float(covering.order.totalQuantity),
            covering.order.orderRef) == ('BUY', 'MKT', float(short), f'proposal|mmr:proposal:{cover}')
    assert _submitted(ctx, covering) == [('BUY', float(short), True)]
    ctx.fill(covering)
    assert ctx.server.inventory == 0
    assert ctx.manager.state.open_position(ctx.owner, conid) is None
    assert [intent['status'] for intent in ctx.manager.intents.all(kind='OPEN')] == ['FILLED', 'REJECTED']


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
    and the close stayed UNKNOWN on a proposal that was never its own; REJECTED - the one
    status for which the strategy's SELL did go out, one attempt later (the test after the
    next: with the check it is never later)."""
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
# The other proposal is itself an exit: an operator's SELL that nobody has approved.
# ---------------------------------------------------------------------------

TRANSIENT = 'UNKNOWN: cancellation coordination pending; no order submitted'


def _orders(trades):
    return [(trade.order.action, trade.order.orderType, float(trade.order.totalQuantity), trade.order.orderRef)
            for trade in trades]


def _a_holding_whose_close_was_refused_once(ctx, monkeypatch, clock):
    """The strategy buys 4 through the real pipeline and sells on the next bar; the trader
    refuses that first placement transiently, before anything is reserved. Returns the close
    as it then waits: UNKNOWN, with the number of the proposal it created on the record."""
    executor = ctx.executor
    executor._process_signal(ctx.work(bar_ts=clock.bar))
    opening, = ctx.server.placed
    ctx.fill(opening)
    executor.manage_positions()
    real, refusals = ctx.server._place_expressive_order, []

    @functools.wraps(real)          # the trader fingerprints an intent by the callable's signature
    async def transient_once(*args, **kwargs):
        if not refusals:
            refusals.append(1)
            raise RuntimeError(TRANSIENT)
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', transient_once)
    executor._process_signal(ctx.work(action=Action.SELL, bar_ts=clock.next_bar()))
    close, = executor.intents.all(kind='CLOSE', active=True)
    assert refusals == [1] and close['status'] == 'UNKNOWN' and close['payload']['proposal_id'] is not None
    return close


def _operators_proposal(ctx, action, quantity, reasoning):
    number, _leverage, _snapshot = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action=action, quantity=quantity,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
        source='manual', reasoning=reasoning, metadata={'con_id': ctx.contract.conId})
    return number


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
    """The other proposal can itself be an exit. The strategy holds 4; its close was refused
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


# ---------------------------------------------------------------------------
# The one state in which the close went out BEFORE the check too: the other proposal REJECTED.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('held,sold_outside_to,quantity', [(100, None, 4.0), (0, 3, 3.0)],
                         ids=['the account as it was', 'one of the four sold outside before the retry'])
def test_where_the_close_went_out_before_the_check_it_goes_out_no_later_with_it(
        tmp_path, monkeypatch, clock, held, sold_outside_to, quantity):
    """"A foreign number is a state in which the exit was not sent at all" is true of five of
    the six statuses the other proposal can be in - not of REJECTED. There the resume of the
    other proposal is refused in so many words ('is REJECTED, not PENDING'), the executor
    reads that as a clean refusal of the close, and the standing request is retried with a
    proposal of its own: the strategy's SELL went out before the check as well, one attempt
    later. With the check that first, wasted attempt is not made. So this is the state in
    which the check could have DELAYED an exit, and it does not: counted in management
    passes, the SELL is on the wire no later with the check than as it was - with the
    account unchanged, and when the fresh proposal is sized to a position that moved (the
    trader then refuses the re-used intent id once, in both)."""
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
