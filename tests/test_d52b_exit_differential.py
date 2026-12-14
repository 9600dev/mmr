"""The differential of exits for unit D52b: five exits, in the states the unit changed.

The unit (the owner's two answers of 2026-12-15) changed what MMR makes of a
new protective order in three states:

  A. it TRADES inside its acceptance wait with the execution receipt ahead of
     its first status - was "IB REJECTED", the rest of it cancelled and the
     old stop put back at its old size; is success, nothing cancelled, nothing
     put back ("A fill is acceptance");
  B. a CANCEL of the operator's ends it inside the wait - was "IB REJECTED" and
     the old stop put back after the cancel; is a failure that says it was
     cancelled, nothing put back ("your own cancel inside the wait is not read
     as a rejection");
  C. it is KEPT with no verdict and the broker ENDS it after the wait - was
     silence; is one ERROR ("is said at ERROR").

Here five different exits - a plain close, a partial close, a partial close
through the proposal path beside whatever stop is working, an order that
crosses the position (its reduction half and its opening half), and a
strategy's close - are requested in each state, on the real stack (the RPC
handlers, ``Trader``, the chokepoint, reduction coordination, the acceptance
wait and the restore on a real ib_async ``IB`` with a scripted gateway), once
with the verdict as it stood before the unit and once as it is. The exit
arrives while the protective placement holds the account's order lock, as in
``tests/test_decision_48_differential.py``, and is sent when the lock is free.

WHAT IS COMPARED: every MARKET order that reaches the broker for the exit -
the whole frame without its ids - how the chokepoint filed it (an exit or an
opening), and the exit's reply.

THE RESULT, held by the tests: in every state and for every exit the orders,
their filing and the reply are THE SAME under both. What differs is on the
protective side only, and is the unit: which order the exit's coordination
finds working beside it and cancels (the trailing stop that was kept, where it
was the old stop put back; nothing at all after the operator's own cancel).

ONE DIFFERENCE ON THE WIRE, in state B, and it is the spelling of a number:
the quantity of the same order reads "100" where it read "100.0" (and "40"
for "40.0"). An exit that displaces a working exit has its quantity
re-written as a float on the way (reduction coordination); after the
operator's own cancel no stop was put back, so the exit displaces nothing
and its quantity goes out as it was given. IB reads a decimal: the order is
the same order. Every other field of the frame is compared as written, and
the order that crosses the position is the same to the letter.

In state C behind a replacement about which the broker said NOTHING, the exit
is deferred under both ("reserved by unconfirmed earlier sends"): that is
today's behaviour for an exit beside an order IB has not acknowledged, and it
is the same reply under both.

"As it stood" is a frozen copy of ``order_acceptance.classify`` at the unit's
base (775ca930) with the watch on a kept order switched off. Under that copy
the lines the unit added to ``Trader._place_standalone_order`` are never
reached (the copy has no fourth verdict), so the stack is the base's.
"""
import pytest

from test_decision_48_differential import (LATER, SAYS, TAKEN, _direct, _expressive, _protect_again, _reprotect,
                                           _says, _sells, _WaitClock, _words)
from trader.listeners.ib_informational import is_live_order_notice
from trader.trading import order_acceptance
from trader.trading.trading_runtime import Trader

assert SAYS       # the scenarios name what the broker says by the keys of that table

_WORKING = {'Submitted', 'PreSubmitted', 'Filled'}
_DEAD = {'Cancelled', 'ApiCancelled', 'Inactive'}


def _classify_at_base(trade):
    """``order_acceptance.classify`` as it stood at 775ca930, with the two
    helpers it read written in."""
    status = str(getattr(getattr(trade, 'orderStatus', None), 'status', '') or '')
    log = getattr(trade, 'log', ()) or ()

    def reason():
        for entry in reversed(list(log or ())):
            msg = getattr(entry, 'message', '')
            code = getattr(entry, 'errorCode', None)
            if msg and not is_live_order_notice(code, msg):
                return f'{status}: {msg}'
        return status

    ever_working = any(getattr(entry, 'status', '') in _WORKING for entry in (log or ()))
    if status in _WORKING:
        return 'ACCEPTED', status
    if status in _DEAD:
        return 'REJECTED', reason()
    if status == 'ValidationError':
        hard = None
        for entry in log or ():
            if getattr(entry, 'status', '') == 'ValidationError' and not is_live_order_notice(
                    getattr(entry, 'errorCode', None), getattr(entry, 'message', None)):
                hard = entry
        if hard is not None and not ever_working:
            return 'REJECTED', reason()
        if ever_working:
            return 'ACCEPTED', status
    return 'UNCONFIRMED', status


def _as_it_stood(patch):
    patch.setattr(order_acceptance, 'classify', _classify_at_base)
    patch.setattr(Trader, '_watch_kept_protective', lambda *args, **kwargs: None)


EXITS = {
    'a plain close': _direct('SELL', 100),
    'a partial close': _direct('SELL', 40),
    'a partial close through the proposal path': _expressive('SELL', 40),
    'an order that crosses the position': _direct('SELL', 130),
    "a strategy's close": _expressive('SELL', 100, algo_name='global'),
}
# What reaches the broker for each, in every state and under both: (quantity, how the chokepoint filed it).
SENT = {
    'a plain close': [(100.0, 'an exit')],
    'a partial close': [(40.0, 'an exit')],
    'a partial close through the proposal path': [(40.0, 'an exit')],
    'an order that crosses the position': [(100.0, 'an exit'), (30.0, 'an opening')],
    "a strategy's close": [(100.0, 'an exit')],
}

# The states of `_protect_again`: what the broker says about the new order, and what happens meanwhile.
STATES = {
    'A: it trades, receipt first, behind 2109': ('2109', [(1.0, 'trades', 30, 'receipt first')]),
    'A: it trades, receipt first, behind 404': ('404', [(1.0, 'trades', 30, 'receipt first')]),
    'B: the operator cancels it, behind 2109': ('2109', [(1.0, 'cancel', 0.5)]),
    'B: the operator cancels it, not a word': (None, [(1.0, 'cancel', 0.5)]),
}


def _orders(seen):
    """Each MARKET frame with its quantity as a number: ``(frame without the
    quantity, quantity)``."""
    return [({**frame, 'order': {**frame['order'], 'totalQuantity': None}}, float(frame['order']['totalQuantity']))
            for frame in seen.frames]


async def _under_both(run):
    seen = []
    for rule in (_as_it_stood, None):
        with pytest.MonkeyPatch.context() as patch:
            if rule is not None:
                rule(patch)
            seen.append(await run(_WaitClock(patch), 'stood' if rule is not None else 'is'))
    return seen


class TestTheSameExitReachesTheBroker:
    @pytest.mark.parametrize('exit_name', sorted(EXITS))
    @pytest.mark.parametrize('state', sorted(STATES))
    @pytest.mark.asyncio
    async def test_in_the_states_of_the_two_verdicts(self, tmp_path, state, exit_name):
        says, meanwhile = STATES[state]
        before, after = await _under_both(lambda clock, name: _protect_again(
            tmp_path / name, clock, says, queued=EXITS[exit_name], meanwhile=meanwhile))

        # The exit: the same orders, filed the same way, answered the same.
        assert _orders(after) == _orders(before) and after.frames
        if state.startswith('A') or exit_name == 'an order that crosses the position':
            assert after.frames == before.frames                                      # to the letter
        else:                                                                         # the spelling of the size
            (size, _), = SENT[exit_name]
            assert [frame['order']['totalQuantity'] for frame in before.frames] == [f'{size:g}.0']
            assert [frame['order']['totalQuantity'] for frame in after.frames] == [f'{size:g}']
        assert _sells(after) == _sells(before) == SENT[exit_name]
        assert after.closed.is_success() and before.closed.is_success()
        assert _words(after.closed) == _words(before.closed)
        assert after.at('the exit answered') == before.at('the exit answered')        # and not a poll later

        # The protective side is what the unit changed.
        assert 'IB REJECTED' in before.protected.error
        assert 'sent STP SELL 100' in before.events                                   # the old stop was put back
        assert 'sent STP SELL 100' not in after.events                                # and is not
        if state.startswith('A'):
            assert after.protected.is_success()
        else:
            assert not after.protected.is_success()
            assert 'it was cancelled by a cancel request' in after.protected.error

    @pytest.mark.parametrize('exit_name', sorted(EXITS))
    @pytest.mark.parametrize('says', ['404', '2109', None], ids=['404', '2109', 'not a word'])
    @pytest.mark.asyncio
    async def test_beside_a_kept_order_the_broker_ends_after_the_wait(self, tmp_path, says, exit_name):
        # State C. The exit is requested while `protect` waits and is sent when it has answered - beside the
        # kept trailing stop, which the broker ends two seconds later. Not a frame, a reply or an order left
        # working differs: the unit added a line in the log.
        before, after = await _under_both(lambda clock, name: _reprotect(
            tmp_path / name, clock, _says(says, 'ended', LATER), TAKEN, queued=EXITS[exit_name],
            until=LATER + 1.0))
        assert after.events == before.events
        assert after.frames == before.frames
        assert after.closed.is_success() is before.closed.is_success()
        assert _words(after.closed) == _words(before.closed)
        if says is None:            # IB never acknowledged the replacement: the exit is deferred, under both
            assert not after.closed.is_success() and after.frames == []
            assert 'unconfirmed earlier sends' in _words(after.closed)
        else:
            assert after.closed.is_success() and after.frames
        assert after.protected.is_success() and before.protected.is_success()
        assert after.working == before.working
