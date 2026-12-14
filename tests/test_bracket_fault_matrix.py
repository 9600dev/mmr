"""Entry and protection are one transaction: every way a leg can fail.

A protected entry is two or three broker orders sent one after the other. Any
of them can fail, in three different ways, and what MMR must do differs:

  refused        the leg is refused before anything is sent (here: the gateway
                 hands out no order id). Nothing of that leg exists anywhere.
                 Everything staged before it is cancelled and the caller is
                 told the order did not go.
  lost           the send raises instead of returning a receipt. Whether the
                 order arrived is NOT KNOWN, so nothing is cancelled - a cancel
                 of the entry of a bracket whose transmitting leg did arrive
                 would cancel a live order - and the reply says UNKNOWN.
                 Both halves of that ambiguity are run: the order did not
                 arrive ("lost") and it did ("lost-but-arrived").
  rejected       the broker returns the receipt and refuses the order
                 afterwards (asynchronously, once the group is at the
                 exchange - a price off the tick grid, margin).

The matrix is exit type x failing leg x failure kind x side, and every cell
asserts the same four things: what the reply says, what the durable intent
journal says, which orders are AT THE EXCHANGE or STAGED at the gateway
afterwards, and which cancels MMR sent.

Before this file one cell of one shape was tested (a refused take-profit, with
the chokepoint stubbed): the rollback cancels at three of the four sites could
be deleted, a leg whose outcome is unknown could be "rolled back", and a
refused take-profit could be ignored altogether, with the suite green
(register gap G09; S01 mutants M40-M42, S04 'child_unknown' and 'TP refusal
ignored').

The cells where the BROKER rejects a protective leg after its receipt are the
first half of BUG-31. Since 2026-12 the placement REPORTS it - the reply is
'UNKNOWN: ...' naming every order of the group, not success (assertion 1.
below holds; tests/test_multileg_verdict.py has the report's own table). What
the cells also ask is that the caller is not LEFT with an entry working beside
a dead leg, and only a cancel of the entry gives that: what MMR does to the
surviving orders is the owner's decision N2. They stay xfail(strict), reasoned
'decision needed: N2', and fail at the one assertion that needs the act.
"""
import pytest

from staged_broker import audit, other, staged_stack

OWNER = 'orb_audit'
QUANTITY = 23

# exit type -> (spec for a BUY, spec for a SELL that opens a short, the legs in send order)
SHAPES = {
    'BRACKET': ({'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
                 'take_profit_price': 12.5, 'stop_loss_price': 8.25},
                {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
                 'take_profit_price': 7.5, 'stop_loss_price': 11.75},
                ['entry', 'take-profit', 'stop']),
    'STOP_LOSS': ({'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25},
                  {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 11.75},
                  ['entry', 'stop']),
    'TRAILING_STOP': ({'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP',
                       'trailing_stop_percent': 5.5},
                      {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP',
                       'trailing_stop_amount': 0.75},
                      ['entry', 'trail']),
    'NONE': ({'order_type': 'LIMIT', 'limit_price': 10.0}, {'order_type': 'MARKET'}, ['entry']),
}
KINDS = ('refused', 'lost', 'lost-but-arrived', 'rejected')

_IS = {
    'entry': lambda sent: sent.parent_id == 0,
    'take-profit': lambda sent: sent.parent_id != 0 and sent.order_type == 'LMT',
    'stop': lambda sent: sent.parent_id != 0 and sent.order_type == 'STP',
    'trail': lambda sent: sent.parent_id != 0 and sent.order_type == 'TRAIL',
}

N2 = ('decision needed: N2 (BUG-31, the part that ACTS): a protective leg the broker rejects after its '
      'receipt is now REPORTED (UNKNOWN, every order named) and the entry is left working beside it - '
      'cancelling an unfilled entry whose protection is dead is the owner\'s decision, after the paper '
      'measurements it asks for')


def _cells():
    for exit_type, (_buy, _sell, legs) in SHAPES.items():
        for position, leg in enumerate(legs):
            for kind in KINDS:
                for side in ('BUY', 'SELL'):
                    marks = ()
                    if kind == 'rejected' and position > 0:
                        marks = (pytest.mark.xfail(strict=True, reason=N2),)
                    yield pytest.param(exit_type, leg, kind, side, marks=marks,
                                       id=f'{exit_type}-{leg}-{kind}-{side}')


def _inject(broker, leg, position, kind):
    if kind == 'refused':
        broker.no_order_id(nth=position + 1)
    elif kind == 'lost':
        broker.lose_receipt(_IS[leg])
    elif kind == 'lost-but-arrived':
        broker.lose_receipt(_IS[leg], reaches_broker=True)
    else:
        broker.on_exchange(_IS[leg], broker.reject())


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_type, leg, kind, side', list(_cells()))
async def test_what_a_failed_leg_leaves_behind(tmp_path, exit_type, leg, kind, side):
    buy, sell, legs = SHAPES[exit_type]
    position, last = legs.index(leg), len(legs) - 1
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    _inject(broker, leg, position, kind)
    try:
        result = await stack.api.place_expressive_order(
            audit(), side, QUANTITY, dict(buy if side == 'BUY' else sell), algo_name=OWNER,
            client_intent_id='fault')
        row = stack.journal('fault')
        sent_ids = [s.order_id for s in broker.sent]
        at_exchange = [s.order_id for s in broker.working()]
        staged = [s.order_id for s in broker.staged()]
        reserved = [o['orderId'] for o in row['orders']]
        error = str(result.error)

        # 1. A failed leg is never a success.
        assert not result.is_success(), (
            f'reported success although the {leg} failed ({kind}); at the exchange: '
            f'{[(s.order_type, s.action) for s in broker.working()]}')

        if kind == 'refused' and position == 0:
            # Nothing was reserved, nothing sent: a clean refusal that says so.
            assert sent_ids == [] and reserved == [] and broker.cancels == []
            assert row['status'] == 'REJECTED' and result.not_submitted is True
            assert 'UNKNOWN' not in error

        elif kind == 'refused':
            # The legs before it were staged; they are cancelled, newest first, and nothing of
            # this intent is left at the gateway or at the exchange.
            assert len(sent_ids) == position
            assert broker.cancels == list(reversed(sent_ids))
            assert at_exchange == [] and staged == []
            assert 'rolled back' in error
            assert row['status'] == 'UNKNOWN' and reserved == sent_ids and result.not_submitted is False

        elif kind in ('lost', 'lost-but-arrived'):
            # Whether the leg arrived is not known. Nothing is cancelled and nothing is claimed
            # to have been rolled back; the intent keeps every broker id it reserved.
            arrived = kind == 'lost-but-arrived'
            assert len(sent_ids) == position + (1 if arrived else 0)
            assert broker.cancels == []
            assert 'UNKNOWN' in error and 'rolled back' not in error
            assert row['status'] == 'UNKNOWN' and len(reserved) == position + 1
            assert reserved[:len(sent_ids)] == sent_ids and result.not_submitted is False
            if arrived and position == last:
                # the transmitting order did arrive: the whole group is live, protection included
                assert at_exchange == sent_ids and staged == []
            else:
                # the group never transmitted: everything that arrived is staged, nothing can trade
                assert at_exchange == [] and staged == sent_ids

        elif position == 0:
            # The broker refused the ENTRY: every order of the group is ended (the broker ends
            # the children of a dead parent; MMR cancels each of them as well).
            assert len(sent_ids) == len(legs)
            assert 'rejected by IB' in error
            assert broker.cancels == sent_ids
            assert at_exchange == [] and staged == []
            assert row['status'] == 'UNKNOWN' and reserved == sent_ids and result.not_submitted is False

        else:
            # The broker refused a PROTECTIVE LEG after its receipt (BUG-31; decision N2, xfail
            # above). Correct: the reply is not a success (asserted at 1., and true since the
            # report) and the caller is not left with an entry working beside a dead leg it
            # believes is protecting it (this assertion: it needs the entry cancelled).
            entry_id = sent_ids[0]
            assert entry_id not in at_exchange or set(sent_ids) <= set(at_exchange)

        # 2. At EVERY instant: an entry at the exchange has all of its legs at the exchange
        #    with it - counted against the legs the SHAPE has, not the ones that happened to
        #    be sent, so that a cell in which a leg was refused or lost still asks the question
        #    (nothing else is at the exchange in this test). This is about what MMR SENDS and in
        #    which order. The one thing it cannot be asked of is a leg the BROKER ends after the
        #    group has arrived: for a moment the entry is there without it whatever MMR does
        #    next, and what MMR must then do is asserted above (1. and the last branch).
        broker_ended_a_leg = kind == 'rejected' and position > 0
        if sent_ids and not broker_ended_a_leg:
            entry_id = sent_ids[0]
            for event, order_id, working_then, _staged_then in broker.timeline:
                if entry_id in working_then:
                    assert len(working_then - {entry_id}) == len(legs) - 1, (
                        f'after {event} of order {order_id} the entry was at the exchange with '
                        f'{len(working_then - {entry_id})} of its {len(legs) - 1} legs')

        # 3. A reply that is not UNKNOWN, or that says "rolled back", leaves nothing behind.
        if 'UNKNOWN' not in error or 'rolled back' in error:
            assert at_exchange == [] and staged == []

        # 4. The durable claim is UNKNOWN exactly when a broker id was reserved, and
        #    "nothing was sent" is said only when none was.
        assert (row['status'] == 'UNKNOWN') == bool(reserved)
        assert bool(getattr(result, 'not_submitted', False)) == (not reserved)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_type', ['BRACKET', 'STOP_LOSS', 'TRAILING_STOP'])
async def test_a_rollback_cancels_what_this_placement_staged_and_no_other_order(tmp_path, exit_type):
    """The matrix above has nothing else at the broker. Here 100 shares are already held
    under a stop and another instrument has a working stop of its own, and a protected add
    to the position fails at its transmitting leg. The rollback cancels what THIS placement
    staged; the two standing stops are not its to touch."""
    buy, _sell, legs = SHAPES[exit_type]
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
    broker = stack.broker
    try:
        held_stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25, order_ref=OWNER)
        elsewhere = await stack.api.place_standalone_order(other(), 'SELL', 50, 'STP', aux_price=15.5, order_ref=OWNER)
        assert held_stop.is_success() and elsewhere.is_success()
        standing = [held_stop.obj.order.orderId, elsewhere.obj.order.orderId]
        broker.no_order_id(nth=len(legs))                  # the transmitting leg is refused

        result = await stack.api.place_expressive_order(
            audit(), 'BUY', QUANTITY, dict(buy), algo_name=OWNER, client_intent_id='add')

        assert not result.is_success() and 'rolled back' in str(result.error)
        staged_by_it = [s.order_id for s in broker.sent[2:]]
        assert len(staged_by_it) == len(legs) - 1 and broker.cancels == list(reversed(staged_by_it))
        assert [s.order_id for s in broker.working()] == standing and broker.staged() == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_type', ['BRACKET', 'STOP_LOSS', 'TRAILING_STOP'])
async def test_a_staged_entry_whose_cancel_fails_is_still_reported_as_a_failure(tmp_path, exit_type):
    """The rollback is best effort: a cancel that raises must not turn the failure into an
    exception from the placement, nor into a success."""
    buy, _sell, legs = SHAPES[exit_type]
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    broker.no_order_id(nth=len(legs))                      # the transmitting leg is refused
    cancel = stack.trader.client.ib.cancelOrder.side_effect

    def cancel_raises(order):
        cancel(order)                                      # the request is recorded ...
        raise ConnectionError('not connected')             # ... and then the adapter raises

    stack.trader.client.ib.cancelOrder.side_effect = cancel_raises
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', QUANTITY, dict(buy), algo_name=OWNER, client_intent_id='cancel-raises')
        assert not result.is_success() and 'rolled back' in str(result.error)
        assert broker.cancels == list(reversed([s.order_id for s in broker.sent]))
        assert stack.journal('cancel-raises')['status'] == 'UNKNOWN'
    finally:
        stack.close()
