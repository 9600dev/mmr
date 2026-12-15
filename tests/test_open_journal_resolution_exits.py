"""What an OPEN resolved by the trader's journal changes for an EXIT (owner decisions 18 and 19).

An executor OPEN intent with no broker order is now resolved by the trader's journal, and
only then (tests/test_executor_pending_proposal.py,
tests/test_intent_unknown_after_clean_refusal.py). An unresolved pyramid ADD is what every
exit of its holding waits behind, so the change moves exits in both directions. The
system's first rule is that an exit is never refusable; this file sends five exits through
the real stack in each of the two states the change touches, writes out what the broker
received, and compares it with the tree before the change.

THE THREE STATES - a strategy holds 4 of the account's 104, bought through the real
pipeline, and then:

* ``the add's refusal was lost``: its pyramid add of 4 is refused by the trader at the risk
  gate - cleanly: nothing reserved, the journal claim REJECTED - and the reply is lost. The
  executor files the add UNKNOWN. BEFORE the change it stayed UNKNOWN until an operator
  resolved it; NOW it is retired on the next pass.
* ``the add's proposal was claimed elsewhere``: the add is stopped between propose and
  approve (its deployment authority is withdrawn) and the withdrawal of its proposal finds
  that an approver has already claimed it. The approval never reaches the trader. BEFORE
  the change the add was filed REJECTED; NOW it is UNKNOWN - "an open stays unresolved
  while its proposal was claimed elsewhere".
* ``the add failed before approval, its proposal claimed elsewhere``: the same proposal,
  claimed by the same approver - but the add is not REFUSED when the executor asks again
  whether it is still wanted: the question itself RAISES (the deployment registry cannot be
  read). That is the other place an abandoned opening's proposal is withdrawn from, and the
  withdrawal comes too late there in the same way. BEFORE the change the add was filed
  REJECTED; NOW it is UNKNOWN, by the same sentence.

THE FIVE EXITS: a plain close (an operator's SELL of the hundred shares that are the
account's own), a partial close (an operator's SELL of ten), an exit beside a working stop
(the strategy's SELL signal, its 8% stop working), the reduction half of a position-crossing
order (an operator's SELL of 110 against 104), and a strategy's close (its time exit).

``stale_state_support.native_stack``: MMR's own propose and approve, the proposal store, the
RPC handlers, the Trader's coordinator, journals, risk gate and placement sink, and a real
AutoExecutor, on one trading database; only the IB transport is a fake.

THE COMPARISON WITH THE TREE BEFORE THE CHANGE. ``WIRE_BEFORE`` is every order and cancel
the broker received when this file's scenarios were run in a tree of the commit before the
change (1ea61916); ``WIRE`` is what it receives now. They are the same in nine of the
fifteen scenarios - every operator's order, in all three states. The six that differ are the
strategy's own exits, and each difference is one the owner's answer names:

* after a lost refusal (2 scenarios) the strategy's exit GOES OUT where it was withheld: the
  stop is cancelled as the first step of the close and the SELL of 4 is placed. Decision 18:
  "open and close are resolved (the close retried) once the trader's journal shows the claim
  ended with no reserved order"; decision 19: "resolved by decision 18's journal rule on
  the executor's next pass".
* beside a proposal claimed elsewhere (4 scenarios: the add refused, the add failed) the
  strategy's exit WAITS where it went out: no SELL is placed, and the holding's stop is
  neither cancelled nor replaced - it stays working. Decision 18: "an open stays
  unresolved while its proposal was claimed elsewhere"; the question it answers (13a) said
  so in as many words: "an exit can then wait behind an open that today is resolved,
  wrongly, at once". The operator's own orders for the instrument go out as before (the
  three other rows of each state).

WHAT THE WAIT IS FOR (the last test of the file). The approval somebody else began places a
BUY of 4 under the add's id. Filed REJECTED - the tree before, and until the second
withdrawal site was built like the first - that order was never attributed: the strategy's
SELL sold 4 of the 8 it had bought and the account kept 4 shares that no holding owned and
no stop covered. Filed UNKNOWN the order is adopted, the stop is re-placed for 8 and the
SELL sells 8.

Nothing is shrunk or resized in any scenario, and no working order is cancelled by the
resolution itself.
"""
import pytest

from test_abandoned_opening_withdrawal_exits import _operator_sells
from test_approve_exit_orders import cancelled, placed, record_the_wire
from test_executor_proposal_bookkeeping_exits import EXECUTOR, GENERATION, _native, _stamps
from trader.objects import Action
from trader.strategy.auto_executor import BarWork
from trader.trading.risk_gate import RiskInputs

LOST_REFUSAL = "the add's refusal was lost"
CLAIMED_ELSEWHERE = "the add's proposal was claimed elsewhere"
FAILED_CLAIMED_ELSEWHERE = "the add failed before approval, its proposal claimed elsewhere"


def _a_holding_of_four(ctx):
    ctx.executor._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, max_hold_bars=3, bar_ts=ctx.clock.bar))
    opening, = [trade for trade in ctx.server.placed if trade.order.action == 'BUY']
    ctx.fill(opening)
    ctx.executor.manage_positions()
    assert ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4


def _the_adds_refusal_is_lost(ctx, monkeypatch):
    """The trader handles the add to its end - refused at the risk gate, nothing reserved,
    the claim REJECTED - and the client hears a timeout."""
    rpc = ctx.sdk._client.rpc()
    place, replies = rpc.place_expressive_order, []

    def lost(**kwargs):
        replies.append(place(**kwargs))
        raise TimeoutError('RPC place_expressive_order timed out after 30s; outcome UNKNOWN')

    orders_before = len(ctx.server.placed)
    with monkeypatch.context() as patch:
        patch.setattr(ctx.server.risk_gate.limits, 'max_open_orders', 1)
        patch.setattr(ctx.server, 'gather_risk_inputs', lambda: RiskInputs(
            open_order_count=1, daily_pnl=0, daily_pnl_evaluable=True,
            portfolio_value=100_000, portfolio_value_evaluable=True))
        patch.setattr(rpc, 'place_expressive_order', lost)
        ctx.executor._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, max_hold_bars=3,
                                              bar_ts=ctx.clock.next_bar()))
    reply, = replies
    assert not reply.is_success() and reply.not_submitted is True, reply.error
    assert len(ctx.server.placed) == orders_before, 'the refused add reached the broker'
    # (The add is the opening with no broker order. It is filed UNKNOWN when its approval
    # returns; with a stop to re-place, the same signal's reconciliation already reads the
    # trader's journal.)
    add, = [intent for intent in ctx.executor.intents.all(kind='OPEN') if not intent['payload'].get('order_ids')]
    claim =ctx.server.server_order_journal().get(add['payload'].get('broker_intent_id') or add['intent_id'])
    assert claim['status'] == 'REJECTED' and claim['orders'] == []
    return add['intent_id']


def _the_adds_proposal_is_claimed_elsewhere(ctx, monkeypatch):
    """The add is stopped between propose and approve, and an approver has claimed its
    proposal before the executor withdraws it. That approval never reaches the trader."""
    propose = ctx.sdk.propose

    def propose_and_a_rival_claims_it(**kwargs):
        answer = propose(**kwargs)
        assert ctx.proposals.try_transition(answer[0], 'PENDING', 'APPROVED')
        return answer

    answers = iter([True, False])
    with monkeypatch.context() as patch:
        patch.setattr(ctx.sdk, 'propose', propose_and_a_rival_claims_it)
        patch.setattr(ctx.executor, 'authority_check', lambda strategy, generation: next(answers, True))
        ctx.executor._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, max_hold_bars=3,
                                              deployment_generation=GENERATION, bar_ts=ctx.clock.next_bar()))
    add, = [intent for intent in ctx.executor.intents.all(kind='OPEN')
            if intent['payload'].get('deployment_generation') == GENERATION]
    assert ctx.proposals.get(add['payload']['proposal_id']).status == 'APPROVED'
    return add['intent_id']


def _the_add_fails_before_approval_its_proposal_claimed_elsewhere(ctx, monkeypatch):
    """The same proposal claimed by the same approver; but asked again whether the add is
    still wanted, the executor's authority check RAISES instead of answering no."""
    propose = ctx.sdk.propose

    def propose_and_a_rival_claims_it(**kwargs):
        answer = propose(**kwargs)
        assert ctx.proposals.try_transition(answer[0], 'PENDING', 'APPROVED')
        return answer

    asked = []

    def authority(strategy, generation):
        asked.append(generation)
        if len(asked) > 1:
            raise RuntimeError('the deployment registry could not be read')
        return True

    with monkeypatch.context() as patch:
        patch.setattr(ctx.sdk, 'propose', propose_and_a_rival_claims_it)
        patch.setattr(ctx.executor, 'authority_check', authority)
        ctx.executor._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, max_hold_bars=3,
                                              deployment_generation=GENERATION, bar_ts=ctx.clock.next_bar()))
    assert len(asked) == 2, 'the authority check was not what stopped the add'
    add, = [intent for intent in ctx.executor.intents.all(kind='OPEN')
            if intent['payload'].get('deployment_generation') == GENERATION]
    assert ctx.proposals.get(add['payload']['proposal_id']).status == 'APPROVED'
    return add['intent_id']


def _the_strategy_leaves_by(exit_by):
    def scenario(ctx, monkeypatch):
        if exit_by == 'sell signal':
            ctx.executor._process_signal(ctx.work(action=Action.SELL, bar_ts=ctx.clock.next_bar()))
        else:
            ctx.executor._process_bar(BarWork(ctx.owner, ctx.contract.conId, ctx.clock.next_bar(minutes=3), 3))
        for _pass in range(4):
            ctx.executor.manage_positions()
        for trade in list(ctx.server.placed):
            if (trade.order.action, trade.order.orderType) == ('SELL', 'MKT') \
                    and trade.orderStatus.status != 'Filled':
                ctx.fill(trade)
        for _pass in range(2):
            ctx.executor.manage_positions()
    return scenario


STATES = {LOST_REFUSAL: _the_adds_refusal_is_lost, CLAIMED_ELSEWHERE: _the_adds_proposal_is_claimed_elsewhere,
          FAILED_CLAIMED_ELSEWHERE: _the_add_fails_before_approval_its_proposal_claimed_elsewhere}
PLAIN, PARTIAL, BESIDE_A_STOP, CROSSING, TIME_EXIT = (
    'a plain close - the operator sells the hundred that are the account\'s own',
    'a partial close - the operator sells ten',
    'an exit beside a working stop - the strategy\'s sell signal',
    'the reduction half of a crossing order - the operator sells 110 of 104',
    'a strategy\'s close - its time exit')
# name -> (the stop percentage, the exit)
EXITS = {
    PLAIN: ('0', _operator_sells(100)),
    PARTIAL: ('0', _operator_sells(10)),
    BESIDE_A_STOP: ('8', _the_strategy_leaves_by('sell signal')),
    CROSSING: ('0', _operator_sells(110)),
    TIME_EXIT: ('0', _the_strategy_leaves_by('time exit')),
}
SCENARIOS = [(state, name) for state in STATES for name in EXITS]


def trace(tmp_path, monkeypatch, state, name):
    """Run one scenario; everything it leaves behind, in plain values."""
    protective_pct, exit_ = EXITS[name]
    ctx = _native(tmp_path, monkeypatch, 'stack', protective_pct)
    try:
        wire = record_the_wire(ctx.server)
        _a_holding_of_four(ctx)
        add = STATES[state](ctx, monkeypatch)
        ctx.executor.manage_positions()
        exit_(ctx, monkeypatch)
        position = ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)
        return dict(
            wire=[list(row) for row in wire],
            stamps=[list(stamp) for stamp in _stamps(ctx, ctx.server.placed)],
            add=ctx.executor.intents.get(add)['status'],
            inventory=float(ctx.server.inventory), holding=position['quantity'] if position else None,
            cancels=list(ctx.cancel_calls))
    finally:
        ctx.stop()


OPERATOR = 'proposal|mmr:proposal:{}'
BOUGHT = placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)
STOP = placed(2, 'SELL', 'STP', 4, stop=9.2, tif='GTC', owner=EXECUTOR)


def _the_operators(quantity_orders):
    return [BOUGHT] + [placed(number, 'SELL', 'MKT', quantity, owner=OPERATOR.format(3))
                       for number, quantity in quantity_orders]


# Every order and cancel the broker received in the tree BEFORE the change (1ea61916).
WIRE_BEFORE = {
    (LOST_REFUSAL, PLAIN): _the_operators([(2, 100)]),
    (LOST_REFUSAL, PARTIAL): _the_operators([(2, 10)]),
    (LOST_REFUSAL, BESIDE_A_STOP): [BOUGHT, STOP],                              # the exit is withheld
    (LOST_REFUSAL, CROSSING): _the_operators([(2, 104), (3, 6)]),
    (LOST_REFUSAL, TIME_EXIT): [BOUGHT],                                        # the exit is withheld
    (CLAIMED_ELSEWHERE, PLAIN): _the_operators([(2, 100)]),
    (CLAIMED_ELSEWHERE, PARTIAL): _the_operators([(2, 10)]),
    (CLAIMED_ELSEWHERE, BESIDE_A_STOP): [BOUGHT, STOP, cancelled(2), placed(3, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    (CLAIMED_ELSEWHERE, CROSSING): _the_operators([(2, 104), (3, 6)]),
    (CLAIMED_ELSEWHERE, TIME_EXIT): [BOUGHT, placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    (FAILED_CLAIMED_ELSEWHERE, PLAIN): _the_operators([(2, 100)]),
    (FAILED_CLAIMED_ELSEWHERE, PARTIAL): _the_operators([(2, 10)]),
    (FAILED_CLAIMED_ELSEWHERE, BESIDE_A_STOP): [BOUGHT, STOP, cancelled(2),
                                                placed(3, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    (FAILED_CLAIMED_ELSEWHERE, CROSSING): _the_operators([(2, 104), (3, 6)]),
    (FAILED_CLAIMED_ELSEWHERE, TIME_EXIT): [BOUGHT, placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)],
}
# ...and in this tree: the same, but for the strategy's own exits.
WIRE = dict(WIRE_BEFORE)
WIRE.update({
    # sent where it was withheld (decisions 18 and 19: resolved on the executor's next pass)
    (LOST_REFUSAL, BESIDE_A_STOP): [BOUGHT, STOP, cancelled(2), placed(3, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    (LOST_REFUSAL, TIME_EXIT): [BOUGHT, placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)],
    # waits where it went out (decision 18: unresolved while its proposal was claimed elsewhere);
    # the stop stays working
    (CLAIMED_ELSEWHERE, BESIDE_A_STOP): [BOUGHT, STOP],
    (CLAIMED_ELSEWHERE, TIME_EXIT): [BOUGHT],
    # ...by the same sentence, whether the add was refused or failed before its approval
    (FAILED_CLAIMED_ELSEWHERE, BESIDE_A_STOP): [BOUGHT, STOP],
    (FAILED_CLAIMED_ELSEWHERE, TIME_EXIT): [BOUGHT],
})
# The add, before and now.
ADD_BEFORE = {LOST_REFUSAL: 'UNKNOWN', CLAIMED_ELSEWHERE: 'REJECTED', FAILED_CLAIMED_ELSEWHERE: 'REJECTED'}
ADD = {LOST_REFUSAL: 'RESOLVED', CLAIMED_ELSEWHERE: 'UNKNOWN', FAILED_CLAIMED_ELSEWHERE: 'UNKNOWN'}


@pytest.mark.parametrize('state,name', SCENARIOS)
def test_what_the_broker_receives_for_an_exit_beside_such_an_add(tmp_path, monkeypatch, state, name):
    done = trace(tmp_path, monkeypatch, state, name)

    assert done['add'] == ADD[state]
    assert done['wire'] == WIRE[(state, name)]
    # Every operator's order is at the broker in full, in both states, as before the change.
    asked = {PLAIN: 100, PARTIAL: 10, CROSSING: 110}.get(name)
    sold = sum(row[4] for row in done['wire'] if row[0] == 'PLACE' and row[2:4] == ['SELL', 'MKT'])
    if asked is not None:
        assert sold == asked and done['wire'] == WIRE_BEFORE[(state, name)]
        assert done['holding'] == 4, 'the strategy still owns its four'
    elif state == LOST_REFUSAL:
        # The strategy's exit goes out, whole: the four it holds.
        assert sold == 4 and done['holding'] is None and done['inventory'] == 100.0
    else:
        # The strategy's exit waits behind the add whose proposal was claimed elsewhere: nothing
        # is sold, nothing is cut down, and its stop - when it has one - is still working.
        assert sold == 0 and done['holding'] == 4 and done['inventory'] == 104.0
        assert done['cancels'] == [], 'the working stop was cancelled for an exit that did not go out'


def test_the_differences_from_the_tree_before_are_the_strategys_own_exits_and_no_others():
    differ = sorted(key for key in WIRE if WIRE[key] != WIRE_BEFORE[key])
    assert differ == sorted((state, name) for state in STATES for name in (BESIDE_A_STOP, TIME_EXIT))
    assert all(ADD[state] != ADD_BEFORE[state] for state in STATES) and set(ADD) == set(ADD_BEFORE) == set(STATES)
    # No exit is smaller than it was: where one is placed in both trees it is the same order.
    for key in WIRE:
        before = [row for row in WIRE_BEFORE[key] if row[0] == 'PLACE' and row[2] == 'SELL']
        now = [row for row in WIRE[key] if row[0] == 'PLACE' and row[2] == 'SELL']
        assert all(row in before for row in now) or all(row in now for row in before), key


@pytest.mark.parametrize('state', [CLAIMED_ELSEWHERE, FAILED_CLAIMED_ELSEWHERE])
def test_the_order_the_exit_waited_for_is_the_strategys_and_the_exit_then_sells_all_of_it(
        tmp_path, monkeypatch, state):
    """What the wait is for. The approval somebody else began reaches the trader and places
    a BUY of 4 under the add's id. The add was kept UNKNOWN, so that order is adopted and its
    fill is the strategy's: the stop is re-placed for the 8 it holds and its SELL sells 8.
    Filed REJECTED - as the add that FAILED before its approval was, until the second place
    an abandoned opening's proposal is withdrawn from was built like the first - the order
    was never attributed: the SELL sold 4 of 8 and the account kept 4 shares that no holding
    owned and no stop covered."""
    ctx = _native(tmp_path, monkeypatch, 'stack', '8')
    try:
        wire = record_the_wire(ctx.server)
        _a_holding_of_four(ctx)
        add = STATES[state](ctx, monkeypatch)
        number = ctx.executor.intents.get(add)['payload']['proposal_id']
        ctx.executor.manage_positions()

        assert ctx.sdk.approve(number, resume=True).is_success(), 'the approval begun elsewhere placed nothing'
        bought, = [trade for trade in ctx.server.placed
                   if trade.order.action == 'BUY' and trade.orderStatus.status != 'Filled']
        ctx.fill(bought)
        for _pass in range(3):
            ctx.executor._snapshot_cache = None
            ctx.executor.manage_positions()
        after = ctx.executor.intents.get(add)
        assert after['status'] == 'FILLED' and after['payload']['order_ids'] == [bought.order.orderId], (
            f"the add is {after['status']}: the order placed under its id was never attributed")
        assert ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 8

        _the_strategy_leaves_by('sell signal')(ctx, monkeypatch)
        stops = [row[4] for row in wire if row[0] == 'PLACE' and row[2:4] == ['SELL', 'STP']]
        sold = [row[4] for row in wire if row[0] == 'PLACE' and row[2:4] == ['SELL', 'MKT']]
        assert stops == [4, 8], 'the stop was not re-placed for the stack'
        assert sold == [8], 'the exit did not sell all the strategy had bought'
        assert ctx.executor.state.open_position(ctx.owner, ctx.contract.conId) is None
        assert float(ctx.server.inventory) == 100.0, 'shares are left at the broker that no holding owns'
    finally:
        ctx.stop()
