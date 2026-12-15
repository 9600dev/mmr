"""What a CLOSE resolved by the trader's journal changes for an EXIT (owner decisions 18 and 19).

A strategy's close that was submitted and left no broker order is now resumed, re-attempted
or left by the trader's journal - and, after a restart, by its proposal
(``AutoExecutor._resolve_unsubmitted_close``; the rules are held in
tests/test_close_resolved_by_the_traders_journal.py). Until then the one thing read was the
trader's ``retry_safe``, and everything else waited for an operator with the holding's stop
already cancelled. The system's first rule is that an exit is never refusable; this file
sends five exits through the real stack in each of the three states the change touches,
writes out what the broker received, and compares it with the tree before the change.

THE THREE STATES - a strategy holds 4 of the account's 104, bought through the real
pipeline; its close is asked for, and then:

* ``the close's refusal was lost``: the trader refuses the close cleanly - nothing reserved,
  the journal claim REJECTED - and the reply is lost. The executor files the close UNKNOWN.
  BEFORE the change it stayed UNKNOWN until an operator resolved it: no SELL, and no stop.
  NOW it is filed as the refusal it was on the next pass, and the close is attempted again.
* ``the process stopped between propose and approve``: the closing proposal is written,
  PENDING, and strategy_service stops before it is approved; it starts again. The trader
  never heard of the close. BEFORE: SUBMITTING for good. NOW the proposal is rejected and
  the close attempted again on the first pass.
* ``the proposal to resume was retired``: the close's first attempt ends inside the trader
  with nothing reserved (the claim RETRYABLE), so the recorded proposal is to be resumed -
  and that proposal, stuck APPROVED, has meanwhile been retired by hand (`mmr reject` files
  such a row FAILED). BEFORE: every pass resumed it, ``approve`` refused it before any claim
  ("is FAILED, not PENDING") and the close was UNKNOWN again. NOW the resume is tried once,
  as before; on the next pass that attempt is filed as a refusal and the close attempted
  again. (A row that reads REJECTED was filed so before
  as well, by the wording of approve's answer: tests/test_close_resolved_by_the_traders_journal.py.)

THE FIVE EXITS: a plain close (an operator's SELL of the hundred shares that are the
account's own), a partial close (an operator's SELL of ten), an exit beside a working stop
(the strategy's SELL signal, its 8% stop working), the reduction half of a position-crossing
order (an operator's SELL of 110 against 104), and a strategy's close (its time exit). The
strategy's exits ARE the close the state happens to; the operator's orders are sent while
the strategy's close (a SELL signal) is in that state, before the executor's next pass.

``stale_state_support.native_stack``: MMR's own propose and approve, the proposal store, the
RPC handlers, the Trader's coordinator, journals, risk gate and placement sink, and a real
AutoExecutor, on one trading database; only the IB transport is a fake.

THE COMPARISON WITH THE TREE BEFORE THE CHANGE. ``WIRE_BEFORE`` is every order and cancel
the broker received when this file's scenarios were run in a tree of the commit before the
change (ea8eeb57); ``WIRE`` is what it receives now. In all fifteen scenarios everything the
broker received before, it receives now, in the same order and of the same size: every
operator's order goes out whole, and no stop that was working is cancelled. What is NEW is
the strategy's own SELL where its close was stuck: "open and close are resolved (the close
retried) once the trader's journal shows the claim ended with no reserved order" (decision
18), "Give the CLOSE the same rule: a close interrupted between propose and approve is
never retried today" (the question it answers), "resolved by decision 18's journal rule on
the executor's next pass" (decision 19). The retried SELL is sized against the account
then: after the operator has sold 110 of the 104 the account is short and the strategy has
nothing left to sell - no SELL follows, as none would after a refusal given in so many
words.

Nothing is shrunk or resized in any scenario, and the resolution itself cancels nothing.
"""
import functools

import pytest

from test_abandoned_opening_withdrawal_exits import _operator_sells
from test_approve_exit_orders import cancelled, placed, record_the_wire
from test_executor_proposal_bookkeeping_exits import EXECUTOR, _native
from test_open_journal_resolution_exits import BOUGHT, STOP, _a_holding_of_four, _the_operators
from trader.common.reactivex import SuccessFail
from trader.data.event_store import EventStore
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor, BarWork

LOST_REFUSAL = "the close's refusal was lost"
STOPPED = 'the process stopped between propose and approve'
RESUME_RETIRED = 'the proposal to resume was retired'


class ProcessStops(BaseException):
    """strategy_service is gone. Not an Exception: nothing in the executor may catch it."""


def closes(ctx) -> list:
    """The strategy's CLOSE intents, oldest first."""
    return sorted(ctx.executor.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE'),
                  key=lambda intent: intent['payload'].get('intent_created_at') or 0)


def claim_of(ctx, intent):
    """The row the trader's journal holds for the intent, or None."""
    return ctx.server.server_order_journal().get(intent['payload'].get('broker_intent_id') or intent['intent_id'])


def ask_for_the_close(ctx, exit_by) -> None:
    if exit_by == 'sell signal':
        ctx.executor._process_signal(ctx.work(action=Action.SELL, bar_ts=ctx.clock.next_bar()))
    else:
        ctx.executor._process_bar(BarWork(ctx.owner, ctx.contract.conId, ctx.clock.next_bar(minutes=3), 3))


def the_trader_refuses_the_strategys_closes(ctx, monkeypatch, times=1) -> list:
    """The next ``times`` closes of the strategy reach the trader, which refuses each cleanly:
    nothing is reserved and its journal claim ends REJECTED."""
    real, refused = ctx.server._place_expressive_order, []

    @functools.wraps(real)
    async def refuse_the_close(*args, **kwargs):
        action = args[1] if len(args) > 1 else kwargs.get('action')
        if str(action) == 'SELL' and kwargs.get('algo_name') == ctx.owner and len(refused) < times:
            refused.append(1)
            return SuccessFail.fail(error='the trader says no to this close')
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', refuse_the_close)
    return refused


def the_replies_to_the_strategys_closes_are_lost(ctx, monkeypatch, times=1) -> list:
    """The trader handles the strategy's next ``times`` closes to their end; the client hears
    a timeout. Returns the replies the trader actually gave."""
    place, replies = ctx.rpc.place_expressive_order, []

    def lost(**kwargs):
        reply = place(**kwargs)
        if str(kwargs.get('action')) == 'SELL' and kwargs.get('algo_name') == ctx.owner and len(replies) < times:
            replies.append(reply)
            raise TimeoutError('RPC place_expressive_order timed out after 30s; outcome UNKNOWN')
        return reply

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', lost)
    return replies


def the_closes_refusal_is_lost(ctx, monkeypatch, exit_by) -> str:
    the_trader_refuses_the_strategys_closes(ctx, monkeypatch)
    replies = the_replies_to_the_strategys_closes_are_lost(ctx, monkeypatch)
    sells = [trade for trade in ctx.server.placed if trade.order.orderType == 'MKT' and trade.order.action == 'SELL']
    ask_for_the_close(ctx, exit_by)
    reply, = replies
    assert not reply.is_success() and reply.not_submitted is True, reply.error
    assert sells == [trade for trade in ctx.server.placed
                     if trade.order.orderType == 'MKT' and trade.order.action == 'SELL'], 'the refused close was sent'
    closing, = closes(ctx)
    claim = claim_of(ctx, closing)
    assert closing['status'] == 'UNKNOWN' and not closing['payload'].get('order_ids')
    assert claim['status'] == 'REJECTED' and claim['orders'] == []
    return closing['intent_id']


def restart_the_executor(ctx) -> None:
    """strategy_service starts again on the same database: a NEW AutoExecutor."""
    ctx.executor.stop()
    ctx.executor.intents.journal.close()
    ctx.executor = AutoExecutor(ctx.path, paper_trading=True, event_store=EventStore(ctx.path),
                                cooldown_seconds=0, sdk_factory=lambda: ctx.sdk)


def the_process_stops_between_propose_and_approve(ctx, monkeypatch, exit_by) -> str:
    def stops(proposal_id, **kwargs):
        raise ProcessStops()

    with monkeypatch.context() as patch:
        patch.setattr(ctx.sdk, 'approve', stops)
        with pytest.raises(ProcessStops):
            ask_for_the_close(ctx, exit_by)
    restart_the_executor(ctx)
    closing, = closes(ctx)
    assert closing['status'] == 'SUBMITTING' and not closing['payload'].get('order_ids')
    assert ctx.proposals.get(closing['payload']['proposal_id']).status == 'PENDING'
    assert claim_of(ctx, closing) is None, 'the trader heard of a close that was never approved'
    return closing['intent_id']


def a_close_to_resume(ctx, monkeypatch, exit_by) -> dict:
    """The close's first attempt ends inside the trader with nothing reserved: the claim
    RETRYABLE, the proposal APPROVED, the close UNKNOWN - to be resumed on the next pass."""
    real, raised = ctx.server._place_expressive_order, []

    @functools.wraps(real)
    async def transient_once(*args, **kwargs):
        if not raised:
            raised.append(1)
            raise RuntimeError('UNKNOWN: cancellation coordination pending; no order submitted')
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', transient_once)
    ask_for_the_close(ctx, exit_by)
    assert raised == [1]
    closing, = closes(ctx)
    claim = claim_of(ctx, closing)
    assert closing['status'] == 'UNKNOWN' and not closing['payload'].get('order_ids')
    assert claim['status'] == 'RETRYABLE' and claim['orders'] == []
    assert ctx.proposals.get(closing['payload']['proposal_id']).status == 'APPROVED'
    return closing


def the_proposal_to_resume_was_retired(ctx, monkeypatch, exit_by) -> str:
    """What `mmr reject` makes of a proposal that is stuck APPROVED: FAILED."""
    closing = a_close_to_resume(ctx, monkeypatch, exit_by)
    assert ctx.proposals.try_transition(closing['payload']['proposal_id'], 'APPROVED', 'FAILED')
    return closing['intent_id']


def passes_and_fills(ctx, passes=4) -> None:
    """The executor's next passes; the broker fills what is working at the market; two more."""
    for _pass in range(passes):
        ctx.executor.manage_positions()
    for trade in list(ctx.server.placed):
        if (trade.order.action, trade.order.orderType) == ('SELL', 'MKT') and trade.orderStatus.status != 'Filled':
            ctx.fill(trade)
    for _pass in range(2):
        ctx.executor.manage_positions()


STATES = {LOST_REFUSAL: the_closes_refusal_is_lost, STOPPED: the_process_stops_between_propose_and_approve,
          RESUME_RETIRED: the_proposal_to_resume_was_retired}
PLAIN, PARTIAL, BESIDE_A_STOP, CROSSING, TIME_EXIT = (
    'a plain close - the operator sells the hundred that are the account\'s own',
    'a partial close - the operator sells ten',
    'an exit beside a working stop - the strategy\'s sell signal',
    'the reduction half of a crossing order - the operator sells 110 of 104',
    'a strategy\'s close - its time exit')
# name -> (the stop percentage, how the strategy's close is asked for, the operator's order or None)
EXITS = {
    PLAIN: ('0', 'sell signal', _operator_sells(100)),
    PARTIAL: ('0', 'sell signal', _operator_sells(10)),
    BESIDE_A_STOP: ('8', 'sell signal', None),
    CROSSING: ('0', 'sell signal', _operator_sells(110)),
    TIME_EXIT: ('0', 'time exit', None),
}
SCENARIOS = [(state, name) for state in STATES for name in EXITS]


def trace(tmp_path, monkeypatch, state, name):
    """Run one scenario; everything it leaves behind, in plain values."""
    protective_pct, exit_by, operator = EXITS[name]
    ctx = _native(tmp_path, monkeypatch, 'stack', protective_pct)
    try:
        wire = record_the_wire(ctx.server)
        _a_holding_of_four(ctx)
        first = STATES[state](ctx, monkeypatch, exit_by)
        if operator is not None:
            operator(ctx, monkeypatch)          # before the executor's next pass
        passes_and_fills(ctx)
        position = ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)
        return dict(
            wire=[list(row) for row in wire],
            first=ctx.executor.intents.get(first)['status'],
            closes=[intent['status'] for intent in closes(ctx)],
            inventory=float(ctx.server.inventory), holding=position['quantity'] if position else None,
            cancels=list(ctx.cancel_calls))
    finally:
        ctx.stop()


CANCELLED_STOP = [BOUGHT, STOP, cancelled(2)]


def _the_strategys(number, quantity=4):
    return placed(number, 'SELL', 'MKT', quantity, owner=EXECUTOR)


# Every order and cancel the broker received in the tree BEFORE the change (ea8eeb57): the
# operator's order whole, and of the strategy's close nothing but the stop it cancelled.
WIRE_BEFORE = {(state, name): wire for state in STATES for name, wire in {
    PLAIN: _the_operators([(2, 100)]),
    PARTIAL: _the_operators([(2, 10)]),
    BESIDE_A_STOP: CANCELLED_STOP,
    CROSSING: _the_operators([(2, 104), (3, 6)]),
    TIME_EXIT: [BOUGHT],
}.items()}
# ...and in this tree: the same, and then the strategy's close, attempted again.
WIRE = {(state, name): wire for state in STATES for name, wire in {
    PLAIN: _the_operators([(2, 100)]) + [_the_strategys(3)],
    PARTIAL: _the_operators([(2, 10)]) + [_the_strategys(3)],
    BESIDE_A_STOP: CANCELLED_STOP + [_the_strategys(3)],
    CROSSING: _the_operators([(2, 104), (3, 6)]),       # the account is short by then: nothing left to sell
    TIME_EXIT: [BOUGHT, _the_strategys(2)],
}.items()}
# The close's first attempt, before and now.
FIRST_BEFORE = {LOST_REFUSAL: 'UNKNOWN', STOPPED: 'SUBMITTING', RESUME_RETIRED: 'UNKNOWN'}


@pytest.mark.parametrize('state,name', SCENARIOS)
def test_what_the_broker_receives_for_an_exit_beside_such_a_close(tmp_path, monkeypatch, state, name):
    done = trace(tmp_path, monkeypatch, state, name)

    assert done['wire'] == WIRE[(state, name)]
    if (state, name) == (RESUME_RETIRED, CROSSING):
        # The account is short by the executor's next pass, so the resume is never tried - and
        # a resume that was not tried is not filed. As before the change, in every respect.
        assert done['first'] == FIRST_BEFORE[state]
    else:
        assert done['first'] == 'REJECTED', f"the first attempt was {FIRST_BEFORE[state]} before, for good"
    # Everything the broker received before the change, it receives now, first and unchanged.
    before = WIRE_BEFORE[(state, name)]
    assert done['wire'][:len(before)] == before
    asked = {PLAIN: 100, PARTIAL: 10, CROSSING: 110}.get(name)
    sold = sum(row[4] for row in done['wire'] if row[0] == 'PLACE' and row[2:4] == ['SELL', 'MKT'])
    if name == CROSSING:
        # The operator's 110 went out whole; the account is short and the strategy's four are gone.
        assert sold == 110 and done['inventory'] == -6.0
    elif asked is not None:
        # The operator's order whole, and the strategy's four after it.
        assert sold == asked + 4 and done['holding'] is None and done['inventory'] == 100.0 - asked
    else:
        # The strategy's exit goes out, whole: the four it holds.
        assert sold == 4 and done['holding'] is None and done['inventory'] == 100.0
        assert done['closes'] == ['REJECTED', 'FILLED']
    # The only cancel is the one the close's first attempt made of the strategy's own stop.
    assert done['cancels'] == ([2] if name == BESIDE_A_STOP else [])


def test_the_only_difference_from_the_tree_before_is_the_strategys_own_sell():
    assert set(WIRE) == set(WIRE_BEFORE) == set(SCENARIOS)
    for key in SCENARIOS:
        before, now = WIRE_BEFORE[key], WIRE[key]
        assert now[:len(before)] == before, key
        assert now[len(before):] in ([], [_the_strategys(len(before))], [_the_strategys(len(before) + 1)]), key
    differ = sorted(key for key in SCENARIOS if WIRE[key] != WIRE_BEFORE[key])
    assert differ == sorted((state, name) for state in STATES for name in EXITS if name != CROSSING)
