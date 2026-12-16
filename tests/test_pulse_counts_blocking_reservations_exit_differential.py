"""The differential of exits for "the pulse and status count the reservations that block".

The unit (owner's answer D of 2026-12-16) changed what a REPORT says: the
``unsettled_reservations`` of the trader's pulse and of ``status()`` is the
number of reservation rows that hold exit capacity, where it was the number
of unsettled rows. To say it, the pulse - a timer on the event loop, every 30
seconds - and every ``status()`` now ask what the reservation listing asks:
the order tracker's view, the session's trades, the working orders. Nothing an
exit is judged on may be different for it.

So here seven exits go through the real stack (tests/staged_broker.py: the RPC
handlers, ``Trader``, the chokepoint, reduction coordination, the durable
order journal, the lifecycle tracker):

  * a plain close;
  * a partial close at a limit;
  * a close beside the owner's own working stop;
  * the reducing part of an order through zero (its opening part is refused
    under all three: this stack has no risk gate, and an opening without one
    is refused);
  * a strategy's close beside its own stop;
  * a protective stop for the whole position;
  * a protective stop beside a send the broker never acknowledged (it covers
    what that send does not hold).

Each is sent in the state the unit is about - an earlier close in another
instrument has FILLED and its reservation row is still unsettled, waiting for
the next evaluation - and with a pulse and a ``status()`` before the state is
set up, before the exit and after it. Three times:

  1. ``stood``: the count as it was at the unit's base, 3b1d1b36 (the rows);
  2. ``is``: the count as it is;
  3. ``quiet``: as it is, with no pulse and no ``status()`` at all.

WHAT IS COMPARED: every order that crosses the IB adapter, as sent (type,
side, size, prices, time in force, owner, request, transmit flag); every
cancel; the reply (success, not-submitted, its words); every WRITE to the
reservation journal while the exit is placed (reserve / discard / settle /
record a settlement, with its keys) and the journal's rows and audit rows
afterwards; what is left working at the broker; and the trader's own list of
submitted trades.

THE RESULT, held by the tests: all three are THE SAME, and they are the table
below, which was measured by running this file on the base itself (3b1d1b36,
where ``stood`` is the code): it passes there unchanged. What differs is what
the unit is: the number the pulse and ``status()`` carried.
"""
import asyncio

import pytest

from staged_broker import ACCOUNT, audit, other, staged_stack
from trader.trading.trading_runtime import Trader

MARKET = {'order_type': 'MARKET'}
STRATEGY = 'orb_audit'


def _count_at_base(trader):
    """``Trader._unsettled_reservation_count`` as it stood at 3b1d1b36."""
    cached = getattr(trader, '_server_reservation_cache', None)
    if cached is None or cached[0] != getattr(trader, 'ib_account', None):
        return None
    return len(cached[1])


def _simple(action, quantity, *, limit=None, label='global', intent='the-exit'):
    return lambda stack: stack.api.place_order_simple(
        audit(), action, equity_amount=None, quantity=quantity, limit_price=limit, market_order=limit is None,
        algo_name=label, client_intent_id=intent)


async def _stop(stack, quantity, owner, intent, stop=7.5):
    reply = await stack.api.place_standalone_order(audit(), 'SELL', quantity, 'STP', aux_price=stop,
                                                   order_ref=owner, client_intent_id=intent)
    assert reply.is_success(), reply.error


async def _nothing(stack):
    pass


async def _the_owners_own_stop(stack):
    await _stop(stack, 100, '', 'own-stop')


async def _the_strategys_stop(stack):
    await _stop(stack, 100, STRATEGY, 'strategy-stop')


async def _a_send_never_acknowledged(stack):
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'LMT')
    reply = await stack.api.place_standalone_order(audit(), 'SELL', 40, 'LMT', limit_price=12.0,
                                                   client_intent_id='never-acknowledged')
    assert not reply.is_success()


# name -> (the state the exit meets, the exit)
EXITS = {
    'a plain close': (_nothing, _simple('SELL', 100)),
    'a partial close at a limit': (_nothing, _simple('SELL', 40, limit=10.5)),
    "a close beside the owner's own working stop": (_the_owners_own_stop, _simple('SELL', 100)),
    'the reducing part of an order through zero': (_nothing, _simple('SELL', 130)),
    "a strategy's close beside its own stop": (
        _the_strategys_stop,
        lambda stack: stack.api.place_expressive_order(audit(), 'SELL', 100, MARKET, algo_name=STRATEGY,
                                                       client_intent_id='the-exit')),
    'a protective stop for the whole position': (
        _nothing,
        lambda stack: stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25,
                                                       client_intent_id='the-exit')),
    'a protective stop beside a send the broker never acknowledged': (
        _a_send_never_acknowledged,
        lambda stack: stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25,
                                                       client_intent_id='the-exit')),
}

# Measured on 3b1d1b36. name -> (the orders sent for the exit: (type, side, size, limit, stop, owner),
# the order ids cancelled, the reply succeeded, the journal's writes while the exit was placed - each
# (write, (request, client id, order id))).
def _retires(*keys):
    return [('settle_reservations', (key,)) for key in keys]


AT_BASE = {
    'a plain close': (
        [('MKT', 'SELL', 100.0, None, None, 'global')], [], True,
        _retires(('earlier-close', 7, 1)) + [('reserve_order', ('the-exit', 7, 2))]),
    'a partial close at a limit': (
        [('LMT', 'SELL', 40.0, 10.5, None, 'global')], [], True,
        _retires(('earlier-close', 7, 1)) + [('reserve_order', ('the-exit', 7, 2))]),
    # The stop (order 1) is cancelled to make room, and its row is retired on the cancel's evidence.
    "a close beside the owner's own working stop": (
        [('MKT', 'SELL', 100.0, None, None, 'global')], [1], True,
        _retires(('earlier-close', 7, 2), ('own-stop', 7, 1)) + [('reserve_order', ('the-exit', 7, 3))]),
    # The reducing 100 goes out whole. The opening 30 is refused: this stack has no risk gate, and an
    # opening without one is refused (fail-closed) - the reply is PARTIAL, a success for the reduction.
    'the reducing part of an order through zero': (
        [('MKT', 'SELL', 100.0, None, None, 'global')], [], True,
        _retires(('earlier-close', 7, 1)) + [('reserve_order', ('the-exit', 7, 2))]),
    "a strategy's close beside its own stop": (
        [('MKT', 'SELL', 100.0, None, None, STRATEGY)], [1], True,
        _retires(('earlier-close', 7, 2), ('strategy-stop', 7, 1)) + [('reserve_order', ('the-exit', 7, 3))]),
    'a protective stop for the whole position': (
        [('STP', 'SELL', 100.0, None, 8.25, '')], [], True,
        _retires(('earlier-close', 7, 1)) + [('reserve_order', ('the-exit', 7, 2))]),
    # 40 of the 100 are held by the send the broker never acknowledged: the stop covers the other 60.
    'a protective stop beside a send the broker never acknowledged': (
        [('STP', 'SELL', 60.0, None, 8.25, '')], [], True,
        _retires(('earlier-close', 7, 2)) + [('reserve_order', ('the-exit', 7, 3))]),
}


class _JournalWrites:
    """Every write the trader makes to its reservation journal, in order."""
    WRITES = ('reserve_order', 'discard_order', 'settle_reservations', 'record_settlement')

    def __init__(self, journal):
        self.seen = []
        for name in self.WRITES:
            setattr(journal, name, self._recording(name, getattr(journal, name)))

    def _recording(self, name, write):
        def recorded(*args, **kwargs):
            if name == 'settle_reservations':
                key = tuple(tuple(item) for item in args[0])
            elif name == 'record_settlement':
                key = tuple(args[:3]) + (kwargs.get('actor'),)
            else:                                             # called with (request, order id, client id)
                key = (args[0], args[2], args[1])
            self.seen.append((name, key))
            return write(*args, **kwargs)
        return recorded


def _reports(trader, on):
    if on:
        trader._log_pulse()
        trader._status_cache_ts = 0.0
        trader.status()


async def _run(tmp_path, name, how):
    """One exit; ``how`` is 'stood' (the count of the base), 'is' or 'quiet' (no report at all)."""
    state, exit_ = EXITS[name]
    (tmp_path / how).mkdir()
    stack = staged_stack(tmp_path / how, held=100, other_held=50)
    trader, broker = stack.trader, stack.broker
    trader._ib_upstream_connected, trader._ib_upstream_error, trader.data = True, '', None
    reports = how != 'quiet'
    with pytest.MonkeyPatch.context() as patch:
        if how == 'stood':
            patch.setattr(Trader, '_unsettled_reservation_count', _count_at_base)
        try:
            _reports(trader, reports)
            await state(stack)
            # An earlier close in OTHER fills; its row waits, unsettled, for the next evaluation.
            earlier = await stack.api.place_order_simple(
                other(), 'SELL', equity_amount=None, quantity=50, limit_price=None, market_order=True,
                client_intent_id='earlier-close')
            assert earlier.is_success(), earlier.error
            earlier_id = broker.sent[-1].order_id
            broker.fill(earlier_id)
            for _ in range(500):
                if any(row.get('status') == 'Filled' and row.get('fillQuantityKnown') is True
                       for row in trader.order_tracker.snapshot([earlier_id])):
                    break
                await asyncio.sleep(0.01)
            else:
                raise AssertionError('the tracker never took the fill in')
            journal = trader.server_order_journal()
            writes = _JournalWrites(journal)
            before = len(broker.sent)
            _reports(trader, reports)
            said = trader._unsettled_reservation_count() if reports else None

            reply = await exit_(stack)

            _reports(trader, reports)
            return dict(
                frames=[dict(sent.__dict__) for sent in broker.sent[before:]],
                orders=[(s.order_type, s.action, s.quantity, s.limit_price, s.aux_price, s.owner)
                        for s in broker.sent[before:]],
                cancels=list(broker.cancels),
                # The words up to the first line break: a refused opening half is answered with the
                # refusal's call stack below it, which names the line of this file the run was made from.
                reply=(reply.is_success(), bool(getattr(reply, 'not_submitted', False)),
                       str(reply.error or '').split('\n')[0], list(getattr(reply, 'warnings', None) or [])),
                writes=list(writes.seen),
                rows=sorted((row['intent_id'], row['client_id'], row['order_id'], row['conid'], row['action'],
                             row['quantity'], row['settled']) for row in journal.list_reservations(ACCOUNT, True)),
                audit=[(row['intent_id'], row['actor']) for row in journal.settlements(ACCOUNT)],
                working=[(s.order_id, s.order_type, s.action, s.quantity) for s in broker.working()],
                submitted=[(t.order.orderId, t.orderStatus.status) for t in trader._submitted_trades],
                said=said)
        finally:
            stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(EXITS))
async def test_the_exit_that_reaches_the_broker_is_the_one_it_was(tmp_path, name):
    stood = await _run(tmp_path, name, 'stood')
    now = await _run(tmp_path, name, 'is')
    quiet = await _run(tmp_path, name, 'quiet')

    # What the unit is: the number. It is not part of what is compared.
    said = {how: run.pop('said') for how, run in (('stood', stood), ('is', now), ('quiet', quiet))}

    # The same under the old count, under the new one, and with no report made at all: to the letter.
    assert now == stood
    assert quiet == now

    # ... and they are what the base sent.
    orders, cancels, succeeds, writes = AT_BASE[name]
    assert now['orders'] == orders
    assert len(now['frames']) == len(orders)
    assert now['cancels'] == cancels
    assert now['reply'][0] is succeeds, now['reply']
    assert now['writes'] == writes
    assert now['audit'] == []                                 # no release was made on absence alone

    # The earlier close's row was there, unsettled, when the exit was judged (the old count says so),
    # and it was retired by the exit's own evaluation - by nothing before it.
    assert said['stood'] >= 1 and said['is'] is not None and said['quiet'] is None
    earlier_order = 1 if EXITS[name][0] is _nothing else 2    # second when the state placed an order first
    assert ('settle_reservations', (('earlier-close', 7, earlier_order),)) in now['writes']
    if not succeeds:                                          # deferred behind the unacknowledged send, as it was
        assert 'unconfirmed earlier sends' in now['reply'][2] and now['frames'] == []
