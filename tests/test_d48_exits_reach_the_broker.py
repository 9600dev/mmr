"""Exits reach the broker as before where fix unit D48 cancels more and retires later.

Unit D48 (owner decision 20, second half) changes ONE place: the reconcile's
retirement of a holding whose instrument a complete, sufficiently old broker
position read no longer lists (``AutoExecutor._reconcile_once``). Before the
holding is recorded CLOSED_EXTERNALLY every stop the executor owns for the
pair is cancelled and each cancel waited for; while one cannot be confirmed
the holding stays OPEN.

This file is the differential for the system's first rule (an exit is never
refusable). A REAL AutoExecutor - its queue, its worker dispatch, its intent
journal and inventory store - over the model broker of
tests/executor_model_broker.py, in the six states the change can be reached
in (two of them controls in which the unit does nothing new):

  tracked stop only                     control: the stop the holding tracks
  tracked stop, its cancel pending      control: the hold that existed before
  a stop whose reply was lost           R2: an untracked stop is now cancelled
  two stops, one tracked                R2: the second stop is now cancelled
  an untracked stop, its cancel pending R3: the holding now stays OPEN
  the order snapshot incomplete         R3: the holding now stays OPEN

and in each of them eight things the executor can be asked next: a strategy's
close and the operator's close of the holding that is gone, and - for the
strategy's OTHER holding, which is still there - a plain close beside its
working stop, a partial close (clamped to what the account still holds), a
time exit and the journal-independent emergency exit; then the other
strategy's entry and exit on the instrument, and the strategy's own re-entry.
(The executor is long-only: it has no position-crossing order. The reduction
half of one is an operator's order through the Trader, which this unit does
not touch and which is not sent here.)

Every order either strategy has at the broker, with its final status, every
cancel asked for and what the account holds are compared with ``BEFORE``,
recorded by running this very file on the tree before the unit (it passes on
both: ``HAS_UNIT`` picks the column). ``GONE_AFTER`` and ``REST_AFTER`` hold
ONLY what differs on the tree with the unit, each with the sentence of the
owner's answer that accepts it:

  R2  "the executor cancels every stop it owns for the instrument when it
      retires a holding as closed externally"
  R3  "... and waits for each cancel"

WHAT DIFFERS (48 cells; the 16 of the two control states do not differ at all):
  * the stops of the holding that is gone, in the four other states and in
    every exit the same way: cancelled, where they stayed working over
    nothing (R2); in the two R3 states cancelled once the cancel is confirmed
    or the order read is complete, the holding OPEN until then;
  * nothing else in any cell of the other holding's four exits, nor of the
    two closes of the holding that is gone: the same orders, the same cancels,
    the same position;
  * the other strategy's exit on the instrument, which the tree before the
    unit never sent - it was deferred for good behind the stop left working
    in the first strategy's name - is sent and fills (R2; in the pending
    state once the cancel is confirmed, R3);
  * the strategy's re-entry gets a stop of its own instead of adopting the one
    priced off the earlier holding (R2), and is not placed at all while the
    holding is kept OPEN (R3: "Newly refused" in the brief);
  * ONE cell in which the model broker judges an order harmful that it did
    not before: the order snapshot incomplete, and the other strategy buys 40
    of the instrument before the read is complete again. The first
    strategy's holding is still OPEN then (R3), the account holds 40, so the
    holding is no longer absent: it is not retired, and stop repair places a
    stop of 40 in ITS name over the other strategy's shares. The tree before
    the unit left the earlier stop of 140 working in that name over the same
    shares instead; on both the other strategy's exit is deferred behind it.
    It is what a holding that "stays OPEN" does when shares of its instrument
    come back - the hold of a tracked stop whose cancel is not confirmed
    could always end this way - and it is pinned here as measured and
    reported to the owner, not judged.

Every number here is invented.
"""
import pytest

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness
from trader.strategy.auto_executor import AutoExecutor

OWNER = 'orb_alpha'
OTHER = 'vwap_bravo'
HOUR = 3600
STOP_AT = 92.0
#: The tree that has the unit (False on its base, where BEFORE was recorded).
HAS_UNIT = hasattr(AutoExecutor, '_owned_stops_ended')

R2 = 'the executor cancels every stop it owns for the instrument when it retires a holding as closed externally'
R3 = 'and waits for each cancel'


# -- the states --------------------------------------------------------------

def _other_holding(harness, fields):
    harness.buy(OWNER, BRAVO.conid, 60, **fields)
    stop, = harness.broker.working_stops(OWNER, BRAVO.conid)
    assert harness.holding(OWNER, BRAVO.conid)['protective_order_id'] == stop['orderId']


def _found_absent(harness):
    """Sold in TWS an hour after the fill; the management pass that finds the holding absent."""
    harness.clock.advance(HOUR)
    harness.broker.external_flatten(ALPHA.conid)
    harness.manage()


def _cancel_stays_pending(broker, order_id):
    """The broker does not confirm the cancel of THIS order until it is told to (the same world
    on both trees, whichever of them asks for the cancel and when)."""
    cancel = broker.cancel

    def pending_for_this_one(asked):
        if int(asked) == order_id:
            broker.faults['cancel'] = 'pending'
        return cancel(asked)

    broker.cancel = pending_for_this_one


def _tracked(harness, fields, cancel=None):
    _other_holding(harness, fields)
    harness.buy(OWNER, ALPHA.conid, 140)
    stop, = harness.broker.working_stops(OWNER, ALPHA.conid)
    if cancel:
        _cancel_stays_pending(harness.broker, stop['orderId'])
    _found_absent(harness)
    return lambda: harness.broker.confirm_cancel(stop['orderId'])


def _lost_reply(harness, fields, cancel=None, read=None):
    broker = harness.broker
    _other_holding(harness, fields)
    broker.faults['protective'] = 'lose_reply'
    harness.buy(OWNER, ALPHA.conid, 140)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] is None
    ends = lambda: broker.confirm_cancel(stop['orderId'])       # noqa: E731
    if cancel:
        _cancel_stays_pending(broker, stop['orderId'])
    if read:
        answer = broker.execution_snapshot

        def incomplete(intent_id='', order_ids=None):
            reply = answer(intent_id=intent_id, order_ids=order_ids)
            if not intent_id and not order_ids:
                reply.update(complete=False, orders_complete=False)
            return reply

        broker.execution_snapshot = incomplete
        ends = lambda: broker.__dict__.pop('execution_snapshot')   # noqa: E731
    _found_absent(harness)
    return ends


def _two_stops(harness, fields):
    broker = harness.broker
    _other_holding(harness, fields)
    harness.buy(OWNER, ALPHA.conid, 140)
    original, = broker.working_stops(OWNER, ALPHA.conid)
    broker.broker_cancels(original['orderId'])
    halves = [broker.stop_placed_elsewhere(OWNER, ALPHA.conid, 70, STOP_AT) for _ in range(2)]
    harness.manage()
    assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] in halves
    _found_absent(harness)
    return lambda: None


STATES = {
    'tracked stop only': _tracked,
    'tracked stop, its cancel pending': lambda harness, fields: _tracked(harness, fields, cancel='pending'),
    'a stop whose reply was lost': _lost_reply,
    'two stops, one tracked': _two_stops,
    'an untracked stop, its cancel pending': lambda harness, fields: _lost_reply(harness, fields, cancel='pending'),
    'the order snapshot incomplete': lambda harness, fields: _lost_reply(harness, fields, read='incomplete'),
}


# -- what the executor is asked next -----------------------------------------

def _close_of_the_holding_that_is_gone(harness):
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)


def _operator_close_of_the_holding_that_is_gone(harness):
    harness.clock.advance(60)
    try:
        harness.operator_close(OWNER, ALPHA.conid, 'flatten')
    except Exception:                               # nothing of the strategy's to close: the operator is told
        pass
    harness.drain()


def _plain_close_beside_a_working_stop(harness):
    harness.clock.advance(60)
    harness.sell(OWNER, BRAVO.conid)


def _partial_close(harness):
    harness.clock.advance(60)
    harness.broker.external_sell(BRAVO.conid, 25)   # sold in TWS: the account holds 35 of the 60
    harness.sell(OWNER, BRAVO.conid)


def _time_exit(harness):
    for _ in range(3):
        harness.clock.advance(60)
        harness.bar(OWNER, BRAVO.conid)


def _emergency_exit(harness):
    harness.clock.advance(60)
    harness.break_journal()                         # the SELL takes the journal-independent path
    harness.sell(OWNER, BRAVO.conid)
    harness.mend_journal()


def _the_other_strategy_enters_and_exits(harness):
    harness.clock.advance(60)
    harness.buy(OTHER, ALPHA.conid, 40)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(OTHER, ALPHA.conid)


def _the_strategy_re_enters(harness):
    harness.clock.advance(60)
    harness.buy(OWNER, ALPHA.conid, 140)


EXITS = {
    "a strategy's close (the holding that is gone)": (_close_of_the_holding_that_is_gone, {}),
    "the operator's close (the holding that is gone)": (_operator_close_of_the_holding_that_is_gone, {}),
    'a plain close beside a working stop (the other holding)': (_plain_close_beside_a_working_stop, {}),
    'a partial close (the other holding)': (_partial_close, {}),
    'a time exit (the other holding)': (_time_exit, {'max_hold_bars': 2}),
    'an emergency exit (the other holding)': (_emergency_exit, {}),
    "the other strategy's entry and exit on the instrument": (_the_other_strategy_enters_and_exits, {}),
    "the strategy's re-entry (an opening)": (_the_strategy_re_enters, {}),
}


def _book(harness) -> tuple:
    """Apart from the stops of the holding that is gone: every order the broker ever received
    (number, owner, instrument, side, what it is, type, quantity, status now), every cancel asked
    for since the state was reached, and what the account holds of the two instruments."""
    broker = harness.broker
    orders = [(oid, row['orderRef'], row['symbol'], row['action'], broker.fact(row)['kind'], row['orderType'],
               row['totalQuantity'], row['status']) for oid, row in broker.orders.items() if oid not in harness.gone]
    return (orders, [oid for oid in broker.cancel_calls[harness.cancels_before:] if oid not in harness.gone],
            (broker.position(ALPHA.conid), broker.position(BRAVO.conid)))


def _gone_stops(harness) -> list:
    """The stops of the holding that is gone: (number, quantity, status now)."""
    return [(oid, harness.broker.orders[oid]['totalQuantity'], harness.broker.orders[oid]['status'])
            for oid in harness.gone]


def observe(state, exit_) -> tuple:
    send, fields = EXITS[exit_]
    with ExecutorHarness() as harness:
        broker = harness.broker
        ends = STATES[state](harness, fields)
        harness.gone = sorted(oid for oid, row in broker.orders.items() if broker.fact(row)['kind'] == 'stop'
                              and (row['orderRef'], row['conId']) == (OWNER, ALPHA.conid))
        harness.cancels_before = len(broker.cancel_calls)
        reached = _gone_stops(harness)

        send(harness)
        harness.manage()
        while_it_lasts = _book(harness)
        ends()
        for _ in range(5):
            harness.clock.advance(5)
            harness.manage()
        return (reached, _gone_stops(harness)), while_it_lasts, _book(harness), sorted(set(broker.violations))


# Recorded on the unit's base (see the module docstring): (state, exit) -> (the stops of the holding
# that is gone - when the state is reached, and at the end; the rest of the book while the state
# lasts; the rest of the book once it has ended and five more management passes have run; what the
# model broker judged harmful).
BEFORE: dict = {
    ('tracked stop only', "a strategy's close (the holding that is gone)"):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('tracked stop only', "the operator's close (the holding that is gone)"):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('tracked stop only', 'a plain close beside a working stop (the other holding)'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('tracked stop only', 'a partial close (the other holding)'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('tracked stop only', 'a time exit (the other holding)'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('tracked stop only', 'an emergency exit (the other holding)'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         []),
    ('tracked stop only', "the other strategy's entry and exit on the instrument"):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
         []),
    ('tracked stop only', "the strategy's re-entry (an opening)"):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (505, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted')], [], (140.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (505, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted')], [], (140.0, 60.0)),
         []),
    ('tracked stop, its cancel pending', "a strategy's close (the holding that is gone)"):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('tracked stop, its cancel pending', "the operator's close (the holding that is gone)"):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('tracked stop, its cancel pending', 'a plain close beside a working stop (the other holding)'):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('tracked stop, its cancel pending', 'a partial close (the other holding)'):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('tracked stop, its cancel pending', 'a time exit (the other holding)'):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('tracked stop, its cancel pending', 'an emergency exit (the other holding)'):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         []),
    ('tracked stop, its cancel pending', "the other strategy's entry and exit on the instrument"):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
         []),
    ('tracked stop, its cancel pending', "the strategy's re-entry (an opening)"):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('a stop whose reply was lost', "a strategy's close (the holding that is gone)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('a stop whose reply was lost', "the operator's close (the holding that is gone)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('a stop whose reply was lost', 'a plain close beside a working stop (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('a stop whose reply was lost', 'a partial close (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('a stop whose reply was lost', 'a time exit (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('a stop whose reply was lost', 'an emergency exit (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         []),
    ('a stop whose reply was lost', "the other strategy's entry and exit on the instrument"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         []),
    ('a stop whose reply was lost', "the strategy's re-entry (an opening)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (140.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (140.0, 60.0)),
         []),
    ('two stops, one tracked', "a strategy's close (the holding that is gone)"):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('two stops, one tracked', "the operator's close (the holding that is gone)"):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('two stops, one tracked', 'a plain close beside a working stop (the other holding)'):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('two stops, one tracked', 'a partial close (the other holding)'):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('two stops, one tracked', 'a time exit (the other holding)'):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('two stops, one tracked', 'an emergency exit (the other holding)'):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         []),
    ('two stops, one tracked', "the other strategy's entry and exit on the instrument"):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (507, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (507, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         []),
    ('two stops, one tracked', "the strategy's re-entry (an opening)"):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (507, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted')], [], (140.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (507, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted')], [], (140.0, 60.0)),
         []),
    ('an untracked stop, its cancel pending', "a strategy's close (the holding that is gone)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('an untracked stop, its cancel pending', "the operator's close (the holding that is gone)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('an untracked stop, its cancel pending', 'a plain close beside a working stop (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('an untracked stop, its cancel pending', 'a partial close (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('an untracked stop, its cancel pending', 'a time exit (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('an untracked stop, its cancel pending', 'an emergency exit (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         []),
    ('an untracked stop, its cancel pending', "the other strategy's entry and exit on the instrument"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         []),
    ('an untracked stop, its cancel pending', "the strategy's re-entry (an opening)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (140.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (140.0, 60.0)),
         []),
    ('the order snapshot incomplete', "a strategy's close (the holding that is gone)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('the order snapshot incomplete', "the operator's close (the holding that is gone)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('the order snapshot incomplete', 'a plain close beside a working stop (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('the order snapshot incomplete', 'a partial close (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 35.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('the order snapshot incomplete', 'a time exit (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('the order snapshot incomplete', 'an emergency exit (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         []),
    ('the order snapshot incomplete', "the other strategy's entry and exit on the instrument"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         []),
    ('the order snapshot incomplete', "the strategy's re-entry (an opening)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (140.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (140.0, 60.0)),
         []),
}

# On the tree with the unit: the stops of the holding that is gone - when the state is reached, and at
# the end - in the four states where they differ (the same for every exit), and the sentence.
GONE_AFTER: dict = {
    'a stop whose reply was lost':
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]), R2),
    'two stops, one tracked':
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Cancelled')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Cancelled')]), R2),
    'an untracked stop, its cancel pending':
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]), R3),
    'the order snapshot incomplete':
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Cancelled')]), R3),
}

# ...and the seven cells in which anything ELSE at the broker differs (while the state lasts, at the
# end, what the model broker judged harmful), with the sentence. What each of them is, in words, is
# under the table.
REST_AFTER: dict = {
    ('a stop whose reply was lost', "the other strategy's entry and exit on the instrument"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
          []), R2),
    ('a stop whose reply was lost', "the strategy's re-entry (an opening)"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (505, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted')], [], (140.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (505, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted')], [], (140.0, 60.0)),
          []), R2),
    ('two stops, one tracked', "the other strategy's entry and exit on the instrument"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (507, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (508, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [507], (0.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (507, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (508, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [507], (0.0, 60.0)),
          []), R2),
    ('an untracked stop, its cancel pending', "the other strategy's entry and exit on the instrument"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
          []), R3),
    ('an untracked stop, its cancel pending', "the strategy's re-entry (an opening)"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
          []), R3),
    ('the order snapshot incomplete', "the other strategy's entry and exit on the instrument"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled')], [], (40.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted'), (506, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
          ['M1 orb_alpha/1111: stop SELL 40 beside 0 already working would sell more than the 0 this strategy owns (account holds 40)']), R3),
    ('the order snapshot incomplete', "the strategy's re-entry (an opening)"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
          []), R3),
}


def _expected(state, exit_) -> tuple:
    before = BEFORE[state, exit_]
    if not HAS_UNIT:
        return before
    gone = GONE_AFTER.get(state, (before[0],))[0]
    rest = REST_AFTER.get((state, exit_), (before[1:],))[0]
    return (gone, *rest)


@pytest.mark.parametrize('exit_', list(EXITS))
@pytest.mark.parametrize('state', list(STATES))
def test_what_reaches_the_broker_is_what_it_was_before_the_unit_or_a_stated_difference(state, exit_):
    assert observe(state, exit_) == _expected(state, exit_)


def test_every_difference_is_stated_with_its_sentence():
    assert {state: sentence for state, (_gone, sentence) in GONE_AFTER.items()} == {
        'a stop whose reply was lost': R2, 'two stops, one tracked': R2,
        'an untracked stop, its cancel pending': R3, 'the order snapshot incomplete': R3}
    for state, (gone, _sentence) in GONE_AFTER.items():
        assert all(gone != BEFORE[state, exit_][0] for exit_ in EXITS)
        assert all(status == 'Cancelled' for _oid, _quantity, status in gone[1]), (
            'at the end no stop of the holding that is gone is working')
    for (state, exit_), (rest, sentence) in REST_AFTER.items():
        assert rest != BEFORE[state, exit_][1:] and sentence == GONE_AFTER[state][1]


@pytest.mark.parametrize('state', ['tracked stop only', 'tracked stop, its cancel pending'])
def test_the_unit_changes_nothing_where_the_holding_has_only_the_stop_it_tracks(state):
    """R1 of the brief: one tracked stop, as before - in every cell."""
    assert state not in GONE_AFTER and not [cell for cell in REST_AFTER if cell[0] == state]


def test_no_exit_of_a_holding_that_is_still_there_differs_and_each_goes_out():
    """The exits of the strategy's other holding - the plain close beside its stop, the partial
    close, the time exit, the emergency exit - reach the broker exactly as before in all six
    states: a holding kept OPEN, or a stop being cancelled, on one instrument holds back nothing
    of another. Nor does a close of the holding that is gone send anything it did not."""
    same = [name for name in EXITS if 'the other holding' in name or 'the holding that is gone' in name]
    assert len(same) == 6 and not [cell for cell in REST_AFTER if cell[1] in same]
    for state in STATES:
        for exit_ in same:
            _gone, _while_it_lasts, at_the_end, violations = BEFORE[state, exit_]
            sold = [row for row in at_the_end[0] if row[3] == 'SELL' and row[4] != 'stop']
            assert violations == []
            if 'the other holding' in exit_:
                assert len(sold) == 1 and sold[0][2] == BRAVO.symbol and sold[0][7] == 'Filled', (state, exit_)
                assert at_the_end[2][1] == 0.0, 'the exit of the holding that is still there sold it'
            else:
                assert sold == [], 'there is nothing left to sell of a holding the account no longer has'


def test_an_exit_that_was_deferred_for_good_behind_the_stop_left_working_now_goes_out():
    """The direction of the differences in what is SENT: more exits reach the broker, never fewer."""
    for state in GONE_AFTER:
        cell = (state, "the other strategy's entry and exit on the instrument")
        closes = lambda book: [row for row in book[0] if row[1] == OTHER and row[4] == 'close']    # noqa: E731
        assert closes(BEFORE[cell][2]) == [], 'before the unit the other strategy\'s exit never went out'
        if state != 'the order snapshot incomplete':
            sent, = closes(REST_AFTER[cell][0][1])
            assert sent[6:] == (40.0, 'Filled')
