"""A strategy's exit beside a pyramid ADD that the trader refused while a connection's setup was owed.

Owner decision 17a: "opens refused, exits served until setup completes". The repair that lets an
EXIT refused in that window be asked again under its intent (tests/
test_exits_asked_while_a_setup_is_owed_are_not_refused_for_good.py) must not change what the
trader STATES about an OPENING refused there. The AutoExecutor resolves an opening whose reply
was lost by the trader's journal (owner decisions 18 and 19; tests/
test_open_journal_resolution_exits.py): a claim that ended REJECTED with no reserved order is
proof that nothing was sent, and the add is retired on the next pass; a RETRYABLE claim is
"unproven" for an opening of the running process, the add stays UNKNOWN - and every exit of its
holding waits behind it ('behind-entry') until an operator resolves the intent or
strategy_service restarts.

The first version of the repair kept the row RETRYABLE in exactly this state (a setup owed, the
link up, no positions read on the IB object in force - a failed first setup, and every ordinary
reconnect until its positions arrive). Measured through this stack: the claim RETRYABLE, the add
UNKNOWN, the close WAITING, nothing sold, the holding of 4 left open - where the tree with the
unit alone retires the add and sells the 4.

THE SCENARIO (``stale_state_support.native_stack``: the real AutoExecutor, SDK, RPC handlers
and Trader on one trading database; only the IB transport is a fake). A strategy holds 4 of the
account's 104. Its pyramid add of 4 is asked while the Trader's own flags say a setup is owed
and no positions were read on the connection: the opening policy refuses it ('IB subscriptions
are not set up on this connection ...'), nothing is reserved, and the reply is lost. The setup
then completes, and the five exits of the differential are sent: a plain close, a partial close,
the strategy's sell signal beside its working stop, the reduction half of a position-crossing
order, and the strategy's time exit.

WHAT THE BROKER RECEIVES is, order for order, what it receives beside an add refused at the risk
gate whose reply was lost (``WIRE`` of tests/test_open_journal_resolution_exits.py, state
``LOST_REFUSAL``) - on the tree with the unit alone and on this one.
"""
import pytest

from test_approve_exit_orders import record_the_wire
from test_executor_proposal_bookkeeping_exits import _native
from test_open_journal_resolution_exits import (
    BESIDE_A_STOP, CROSSING, EXITS, LOST_REFUSAL, PARTIAL, PLAIN, TIME_EXIT, WIRE, _a_holding_of_four,
)
from trader.trading.submission_outcome import trader_proof

SETUP_OWED = 'IB subscriptions are not set up on this connection (setup pending or being retried); new exposure is disabled'


def _the_adds_refusal_is_lost_while_a_setup_is_owed(ctx, monkeypatch) -> dict:
    """The trader handles the add to its end - refused by the opening policy because a setup
    is owed, nothing reserved - and the client hears a timeout. Then the setup completes."""
    rpc = ctx.sdk._client.rpc()
    place, replies = rpc.place_expressive_order, []

    def lost(**kwargs):
        replies.append(place(**kwargs))
        raise TimeoutError('RPC place_expressive_order timed out after 30s; outcome UNKNOWN')

    server, orders_before, facts = ctx.server, len(ctx.server.placed), {}
    with monkeypatch.context() as patch:
        # A setup is owed on the IB object in force, the link is up, and no positions were
        # read on it: the Trader's own three flags.
        patch.setattr(server, '_setup_owed', True, raising=False)
        patch.setattr(server, '_setup_complete_ib', None, raising=False)
        patch.setattr(server, '_positions_synced_ib', None, raising=False)
        assert server._ib_setup_pending() is True
        patch.setattr(rpc, 'place_expressive_order', lost)
        ctx.executor._process_signal(ctx.work(quantity=4, pyramid_max_adds=1, max_hold_bars=3,
                                              bar_ts=ctx.clock.next_bar()))
    assert server._ib_setup_pending() is False, 'the setup has completed'
    reply, = replies
    assert not reply.is_success() and reply.not_submitted is True and str(reply.error) == SETUP_OWED
    assert len(ctx.server.placed) == orders_before, 'the refused add reached the broker'
    add, = [intent for intent in ctx.executor.intents.all(kind='OPEN') if not intent['payload'].get('order_ids')]
    broker_intent = add['payload'].get('broker_intent_id') or add['intent_id']
    claim = ctx.server.server_order_journal().get(broker_intent)
    stated = ctx.sdk._client.rpc().execution_snapshot(intent_id=broker_intent)
    facts.update(add=add['intent_id'], claim=(claim['status'], claim['orders']),
                 stated={key: stated.get(key) for key in ('intent_claim', 'retry_safe', 'never_sent')})
    return facts


def trace(tmp_path, monkeypatch, name) -> dict:
    protective_pct, exit_ = EXITS[name]
    ctx = _native(tmp_path, monkeypatch, 'stack', protective_pct)
    try:
        wire = record_the_wire(ctx.server)
        _a_holding_of_four(ctx)
        facts = _the_adds_refusal_is_lost_while_a_setup_is_owed(ctx, monkeypatch)
        ctx.executor.manage_positions()
        exit_(ctx, monkeypatch)
        position = ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)
        return dict(facts, wire=[list(row) for row in wire], add=ctx.executor.intents.get(facts['add'])['status'],
                    inventory=float(ctx.server.inventory), holding=position['quantity'] if position else None)
    finally:
        ctx.stop()


@pytest.mark.parametrize('name', [PLAIN, PARTIAL, BESIDE_A_STOP, CROSSING, TIME_EXIT])
def test_the_add_is_retired_and_the_exit_goes_out_as_beside_any_add_whose_refusal_was_lost(
        tmp_path, monkeypatch, name):
    done = trace(tmp_path, monkeypatch, name)

    # What the trader states about the refused opening is what it stated with the unit alone.
    assert done['claim'] == ('REJECTED', [])
    assert done['stated'] == {'intent_claim': {'status': 'REJECTED', 'reserved_orders': 0},
                              'retry_safe': False, 'never_sent': True}
    assert trader_proof('OPEN', True, 'REJECTED', 0, False) != trader_proof('OPEN', True, 'RETRYABLE', 0, False), (
        'the two statuses are read differently for an opening: that is why the status matters')
    # So the add is retired on the executor's next pass ...
    assert done['add'] == 'RESOLVED'
    # ... and the broker receives, order for order, what it receives beside an add refused at
    # the risk gate whose reply was lost.
    assert done['wire'] == WIRE[(LOST_REFUSAL, name)]
    sold = sum(row[4] for row in done['wire'] if row[0] == 'PLACE' and row[2:4] == ['SELL', 'MKT'])
    asked = {PLAIN: 100, PARTIAL: 10, CROSSING: 110}.get(name)
    if asked is not None:
        assert sold == asked and done['holding'] == 4, 'an operator\'s order, in full; the strategy keeps its four'
    else:
        # The strategy's own exit: the four it holds are sold and the holding is closed.
        assert sold == 4 and done['holding'] is None and done['inventory'] == 100.0
