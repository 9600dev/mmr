"""An exit reaches the broker as it always did, in the states fix unit C29 reports in.

Unit C29 (BUG-220 .. BUG-224) changed what `protect` SAYS: what is still working after a
failed put-back, that an order it called rejected is still open, the true reason an exit was
not put back, the words of an unexpected error, and the reply of an accepted order whose
bookkeeping failed. None of it is meant to touch what is sent, cancelled or deferred.

This file brings the real stack (tests/staged_broker.py: RPC entry, Trader, chokepoint,
reduction coordination, the durable intent journal) into each of the five states those
repairs speak in, and then sends an exit through it - five different exits per state:

* a plain close, a partial close, a new stop beside whatever is working, a position-crossing
  order (its reduction half is the exit), and a strategy's close.

It states what reached the broker for each of the 25 cells - every order handed over after
the state was reached, field for field, every cancel requested, whether the exit's reply was
a success, and the status every order was left in. It names nothing the unit added, so the
same file runs on the tree before the unit, where it states the same (run there on
2026-12-15: 25 passed). With ``MMR_C29_EXIT_DUMP`` set to a path, every cell appends what it
observed to that file, so two trees can also be compared byte for byte.
"""
import json
import os

import pytest

from staged_broker import audit, staged_stack

STRATEGY = 'orb_audit'


def _live_and_read_as_rejected(broker):
    return broker.reject(status='ValidationError', code=321,
                         message="Error validating request.-'PlaceOrder(3)' : cause - Missing order exchange")


async def _stop(stack, quantity=100, owner=''):
    result = await stack.api.place_standalone_order(audit(), 'SELL', quantity, 'STP', aux_price=8.25, order_ref=owner)
    assert result.is_success(), result.error


async def _trail(stack, owner=''):
    return await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5, order_ref=owner)


# -- the states --------------------------------------------------------------

async def _an_order_called_rejected_is_still_open(stack, monkeypatch):
    """BUG-221: a strategy's trailing stop answered 'IB REJECTED' while it is live in the book."""
    stack.broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', _live_and_read_as_rejected(stack.broker))
    assert not (await _trail(stack, STRATEGY)).is_success()


async def _a_put_back_failed_beside_an_unconfirmed_cancel(stack, monkeypatch):
    """BUG-220: the stop could not go back beside a replacement whose cancel is outstanding."""
    await _stop(stack)
    stack.broker.on_exchange(lambda sent: sent.order_type == 'TRAIL', _live_and_read_as_rejected(stack.broker))
    stack.broker.pending_cancels(confirm=lambda trade: trade.order.orderType != 'TRAIL')
    assert not (await _trail(stack)).is_success()


async def _a_protect_stopped_before_anything_was_sent(stack, monkeypatch):
    """BUG-222: one of the caller's two exits cancelled, the other's cancel not confirmed."""
    await _stop(stack, 60)
    limit = await stack.api.place_standalone_order(audit(), 'SELL', 40, 'LMT', limit_price=12.5)
    assert limit.is_success(), limit.error
    confirmed = []
    stack.broker.pending_cancels(confirm=lambda trade: not confirmed and not confirmed.append(trade.order.orderId))
    assert not (await _trail(stack)).is_success()


async def _a_protect_raised_while_it_waited_for_the_verdict(stack, monkeypatch):
    """BUG-223: the stop cancelled, the replacement working, and the placement raised."""
    import trader.trading.order_acceptance as order_acceptance
    await _stop(stack)

    async def the_wait_breaks(trade, timeout=4.0, **kwargs):
        raise RuntimeError('the verdict could not be awaited')

    with monkeypatch.context() as patched:
        patched.setattr(order_acceptance, 'await_acceptance', the_wait_breaks)
        assert not (await _trail(stack)).is_success()


async def _an_accepted_protect_could_not_read_its_record(stack, monkeypatch):
    """BUG-224: the replacement accepted, the record of the exits it cancelled unreadable."""
    await _stop(stack)

    def unreadable():
        raise RuntimeError('the record cannot be read')

    stack.trader.executioner.pop_displaced = unreadable
    await _trail(stack)                                    # a success after the unit, a failure before
    del stack.trader.executioner.pop_displaced


STATES = {
    'an order called rejected is still open': _an_order_called_rejected_is_still_open,
    'a put-back failed beside an unconfirmed cancel': _a_put_back_failed_beside_an_unconfirmed_cancel,
    'a protect stopped before anything was sent': _a_protect_stopped_before_anything_was_sent,
    'a protect raised while it waited for the verdict': _a_protect_raised_while_it_waited_for_the_verdict,
    'an accepted protect could not read its record': _an_accepted_protect_could_not_read_its_record,
}


# -- the exits ---------------------------------------------------------------

async def _direct(stack, quantity):
    return await stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True)


EXITS = {
    'a plain close': lambda stack: _direct(stack, 100),
    'a partial close': lambda stack: _direct(stack, 40),
    'a new stop beside what is working': lambda stack: stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'STP', aux_price=7.75),
    'a position-crossing order': lambda stack: stack.api.place_expressive_order(
        audit(), 'SELL', 150, {'order_type': 'MARKET'}, algo_name='proposal', client_intent_id='crossing'),
    "a strategy's close": lambda stack: stack.api.place_expressive_order(
        audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name=STRATEGY, client_intent_id=f'{STRATEGY}:close:1'),
}

# (state, exit) -> [orders handed to the broker after the state was reached: (type, side, quantity, stop price,
#                   limit price, time in force, owner)], [cancels requested], was the exit's reply a success,
#                  [(order id, type, status) of every order at the end]
EXPECTED: dict = {'an order called rejected is still open / a plain close': [[], [], False, [[1, 'TRAIL', 'ValidationError']]],
 'an order called rejected is still open / a partial close': [[], [], False, [[1, 'TRAIL', 'ValidationError']]],
 'an order called rejected is still open / a new stop beside what is working': [[],
                                                                                [],
                                                                                False,
                                                                                [[1, 'TRAIL', 'ValidationError']]],
 'an order called rejected is still open / a position-crossing order': [[],
                                                                        [],
                                                                        False,
                                                                        [[1, 'TRAIL', 'ValidationError']]],
 "an order called rejected is still open / a strategy's close": [[['MKT',
                                                                   'SELL',
                                                                   100.0,
                                                                   None,
                                                                   None,
                                                                   'DAY',
                                                                   'orb_audit']],
                                                                 [1],
                                                                 True,
                                                                 [[1, 'TRAIL', 'Cancelled'],
                                                                  [2, 'MKT', 'Submitted']]],
 'a put-back failed beside an unconfirmed cancel / a plain close': [[],
                                                                    [2],
                                                                    False,
                                                                    [[1, 'STP', 'Cancelled'],
                                                                     [2, 'TRAIL', 'PendingCancel']]],
 'a put-back failed beside an unconfirmed cancel / a partial close': [[],
                                                                      [2],
                                                                      False,
                                                                      [[1, 'STP', 'Cancelled'],
                                                                       [2, 'TRAIL', 'PendingCancel']]],
 'a put-back failed beside an unconfirmed cancel / a new stop beside what is working': [[],
                                                                                        [2],
                                                                                        False,
                                                                                        [[1, 'STP', 'Cancelled'],
                                                                                         [2,
                                                                                          'TRAIL',
                                                                                          'PendingCancel']]],
 'a put-back failed beside an unconfirmed cancel / a position-crossing order': [[],
                                                                                [2],
                                                                                False,
                                                                                [[1, 'STP', 'Cancelled'],
                                                                                 [2, 'TRAIL', 'PendingCancel']]],
 "a put-back failed beside an unconfirmed cancel / a strategy's close": [[],
                                                                         [],
                                                                         False,
                                                                         [[1, 'STP', 'Cancelled'],
                                                                          [2, 'TRAIL', 'PendingCancel']]],
 'a protect stopped before anything was sent / a plain close': [[],
                                                                [2],
                                                                False,
                                                                [[1, 'STP', 'Cancelled'],
                                                                 [2, 'LMT', 'PendingCancel']]],
 'a protect stopped before anything was sent / a partial close': [[['MKT',
                                                                    'SELL',
                                                                    40.0,
                                                                    None,
                                                                    None,
                                                                    'DAY',
                                                                    'global']],
                                                                  [],
                                                                  True,
                                                                  [[1, 'STP', 'Cancelled'],
                                                                   [2, 'LMT', 'PendingCancel'],
                                                                   [4, 'MKT', 'Submitted']]],
 'a protect stopped before anything was sent / a new stop beside what is working': [[],
                                                                                    [2],
                                                                                    False,
                                                                                    [[1, 'STP', 'Cancelled'],
                                                                                     [2, 'LMT', 'PendingCancel']]],
 'a protect stopped before anything was sent / a position-crossing order': [[],
                                                                            [2],
                                                                            False,
                                                                            [[1, 'STP', 'Cancelled'],
                                                                             [2, 'LMT', 'PendingCancel']]],
 "a protect stopped before anything was sent / a strategy's close": [[['MKT',
                                                                       'SELL',
                                                                       60.0,
                                                                       None,
                                                                       None,
                                                                       'DAY',
                                                                       'orb_audit']],
                                                                     [],
                                                                     True,
                                                                     [[1, 'STP', 'Cancelled'],
                                                                      [2, 'LMT', 'PendingCancel'],
                                                                      [4, 'MKT', 'Submitted']]],
 'a protect raised while it waited for the verdict / a plain close': [[['MKT',
                                                                        'SELL',
                                                                        100.0,
                                                                        None,
                                                                        None,
                                                                        'DAY',
                                                                        'global']],
                                                                      [2],
                                                                      True,
                                                                      [[1, 'STP', 'Cancelled'],
                                                                       [2, 'TRAIL', 'Cancelled'],
                                                                       [3, 'MKT', 'Submitted']]],
 'a protect raised while it waited for the verdict / a partial close': [[['MKT',
                                                                          'SELL',
                                                                          40.0,
                                                                          None,
                                                                          None,
                                                                          'DAY',
                                                                          'global']],
                                                                        [2],
                                                                        True,
                                                                        [[1, 'STP', 'Cancelled'],
                                                                         [2, 'TRAIL', 'Cancelled'],
                                                                         [3, 'MKT', 'Submitted']]],
 'a protect raised while it waited for the verdict / a new stop beside what is working': [[['STP',
                                                                                            'SELL',
                                                                                            100.0,
                                                                                            7.75,
                                                                                            None,
                                                                                            'GTC',
                                                                                            '']],
                                                                                          [2],
                                                                                          True,
                                                                                          [[1, 'STP', 'Cancelled'],
                                                                                           [2,
                                                                                            'TRAIL',
                                                                                            'Cancelled'],
                                                                                           [3,
                                                                                            'STP',
                                                                                            'Submitted']]],
 'a protect raised while it waited for the verdict / a position-crossing order': [[['MKT',
                                                                                    'SELL',
                                                                                    100.0,
                                                                                    None,
                                                                                    None,
                                                                                    'DAY',
                                                                                    'proposal']],
                                                                                  [2],
                                                                                  False,
                                                                                  [[1, 'STP', 'Cancelled'],
                                                                                   [2, 'TRAIL', 'Cancelled'],
                                                                                   [3, 'MKT', 'Submitted']]],
 "a protect raised while it waited for the verdict / a strategy's close": [[],
                                                                           [],
                                                                           False,
                                                                           [[1, 'STP', 'Cancelled'],
                                                                            [2, 'TRAIL', 'Submitted']]],
 'an accepted protect could not read its record / a plain close': [[['MKT',
                                                                     'SELL',
                                                                     100.0,
                                                                     None,
                                                                     None,
                                                                     'DAY',
                                                                     'global']],
                                                                   [2],
                                                                   True,
                                                                   [[1, 'STP', 'Cancelled'],
                                                                    [2, 'TRAIL', 'Cancelled'],
                                                                    [3, 'MKT', 'Submitted']]],
 'an accepted protect could not read its record / a partial close': [[['MKT',
                                                                       'SELL',
                                                                       40.0,
                                                                       None,
                                                                       None,
                                                                       'DAY',
                                                                       'global']],
                                                                     [2],
                                                                     True,
                                                                     [[1, 'STP', 'Cancelled'],
                                                                      [2, 'TRAIL', 'Cancelled'],
                                                                      [3, 'MKT', 'Submitted']]],
 'an accepted protect could not read its record / a new stop beside what is working': [[['STP',
                                                                                         'SELL',
                                                                                         100.0,
                                                                                         7.75,
                                                                                         None,
                                                                                         'GTC',
                                                                                         '']],
                                                                                       [2],
                                                                                       True,
                                                                                       [[1, 'STP', 'Cancelled'],
                                                                                        [2, 'TRAIL', 'Cancelled'],
                                                                                        [3, 'STP', 'Submitted']]],
 'an accepted protect could not read its record / a position-crossing order': [[['MKT',
                                                                                 'SELL',
                                                                                 100.0,
                                                                                 None,
                                                                                 None,
                                                                                 'DAY',
                                                                                 'proposal']],
                                                                               [2],
                                                                               False,
                                                                               [[1, 'STP', 'Cancelled'],
                                                                                [2, 'TRAIL', 'Cancelled'],
                                                                                [3, 'MKT', 'Submitted']]],
 "an accepted protect could not read its record / a strategy's close": [[],
                                                                        [],
                                                                        False,
                                                                        [[1, 'STP', 'Cancelled'],
                                                                         [2, 'TRAIL', 'Submitted']]]}


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_name', list(EXITS))
@pytest.mark.parametrize('state', list(STATES))
async def test_what_reaches_the_broker_for_an_exit_is_what_it_was(tmp_path, monkeypatch, state, exit_name):
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    stack.trader.executioner._cancel_wait_timeout = 0.1        # the wait for a cancel (8 s in production)
    try:
        await STATES[state](stack, monkeypatch)
        sent_before, cancels_before = len(broker.sent), len(broker.cancels)

        result = await EXITS[exit_name](stack)

        observed = [
            [[s.order_type, s.action, s.quantity, s.aux_price, s.limit_price, s.tif, s.owner]
             for s in broker.sent[sent_before:]],
            list(broker.cancels[cancels_before:]),
            bool(result.is_success()),
            [[s.order_id, s.order_type, broker.status(s.order_id)] for s in broker.sent],
        ]
        dump = os.environ.get('MMR_C29_EXIT_DUMP')
        if dump:
            with open(dump, 'a') as out:
                out.write(json.dumps({'state': state, 'exit': exit_name, 'observed': observed}, sort_keys=True) + '\n')
        assert observed == EXPECTED[f'{state} / {exit_name}'], (state, exit_name, result.error)
    finally:
        stack.close()
