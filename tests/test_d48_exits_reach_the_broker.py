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
tests/executor_model_broker.py, in the seven states the change can be reached
in (four of them controls in which the unit must do nothing new):

  tracked stop only                     control: the stop the holding tracks
  tracked stop, its cancel pending      control: the hold that existed before
  a stop whose reply was lost           R2: an untracked stop is now cancelled
  two stops, one tracked                R2: the second stop is now cancelled
  an untracked stop, its cancel pending R3: the holding now stays OPEN
  tracked stop only, the order read incomplete            control: as before
  a stop whose reply was lost, the order read incomplete  control: as before

and in each of them ten things the executor can be asked next: a strategy's
close and the operator's close of the holding that is gone, and - for the
strategy's OTHER holding, which is still there - a plain close beside its
working stop, a partial close (clamped to what the account still holds), a
time exit and the journal-independent emergency exit; then the other
strategy's entry and exit on the instrument, and the strategy's own re-entry;
and two in which shares of the instrument reach the account WHILE the state
lasts and an exit is asked for once it has ended - the other strategy's entry,
then its exit; shares bought by hand, then the strategy's own SELL signal.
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

THE ORDER READ INCOMPLETE: NOTHING DIFFERS (20 cells). The first build of the
unit kept the holding OPEN while the trader's account-wide order list could
not be read. No cancel is outstanding then, so "waits for each cancel" does
not accept it, and it was not harmless (review of 2026-12-15, measured with
the two last exits): with ONE tracked stop, its cancel confirmed, the holding
stayed OPEN over nothing; the other strategy's 40 shares bought meanwhile were
taken for its own - a stop of 40 placed in its name over them - and the other
strategy's exit, which the tree before the unit sent and filled, was never
sent; 40 shares bought by hand were sold by its next SELL signal. In that
state the unit now answers what the tree before it answered: the tracked
stop's cancel decides, no other stop is listed or asked. A lost-reply stop is
therefore left working there, as before ('decision needed: 20 (the order read
is incomplete when a holding is found absent)').

WHAT DIFFERS (70 cells; the 40 of the four control states do not differ at all):
  * the stops of the holding that is gone, in the three other states and in
    every exit the same way: cancelled, where they stayed working over
    nothing (R2); in the R3 state cancelled once the cancel is confirmed, the
    holding OPEN until then;
  * nothing else in any cell of the other holding's four exits, nor of the
    two closes of the holding that is gone: the same orders, the same cancels,
    the same position;
  * the other strategy's exit on the instrument, which the tree before the
    unit never sent - it was deferred for good behind the stop left working
    in the first strategy's name - is sent and fills (R2, four cells; in the
    pending state once the cancel is confirmed, R3). No exit the tree before
    the unit sent is missing in any cell;
  * the strategy's re-entry gets a stop of its own instead of adopting the one
    priced off the earlier holding (R2), and is not placed at all while the
    holding is kept OPEN (R3: "Newly refused" in the brief);
  * TWO cells in which the model broker judges an order harmful that it did
    not before, both in the R3 state and both about shares that reach the
    account while the cancel of the untracked stop is pending. The holding is
    OPEN then (R3); once the account holds 40 again it is no longer absent and
    is not retired, so (a) with the other strategy's 40: stop repair places a
    stop of 40 in the FIRST strategy's name over them and the other
    strategy's exit is deferred behind it - on the tree before the unit it was
    deferred, for good, behind the stop of 140 left working in that name, so
    the exit is sent on neither; (b) with 40 bought by hand: the same stop,
    and the strategy's SELL signal then sells the 40 - before the unit
    nothing was sent, and the stop of 140 was left working over them. This is
    not new with the unit: it is exactly what the hold of a TRACKED stop whose
    cancel is pending does on the tree before it (the control state, the same
    two exits, the same orders - held to that below). The owner's sentence
    accepts the wait; that a holding found absent takes shares that arrive
    later for its own is pinned here as measured and reported to the owner,
    not judged.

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


def _order_read_incomplete(broker):
    """The trader's account-wide read says its ORDER list is incomplete while its position list
    is complete; a read scoped to one order or one intent is complete (as the real trader
    answers: an ambiguous row anywhere in the account, execution history still replaying after a
    reconnect). Returns what makes the account-wide read complete again."""
    answer = broker.execution_snapshot

    def incomplete(intent_id='', order_ids=None):
        reply = answer(intent_id=intent_id, order_ids=order_ids)
        if not intent_id and not order_ids:
            reply.update(complete=False, orders_complete=False)
        return reply

    broker.execution_snapshot = incomplete
    return lambda: broker.__dict__.pop('execution_snapshot')


def _tracked(harness, fields, cancel=None, read=None):
    _other_holding(harness, fields)
    harness.buy(OWNER, ALPHA.conid, 140)
    stop, = harness.broker.working_stops(OWNER, ALPHA.conid)
    ends = lambda: harness.broker.confirm_cancel(stop['orderId'])       # noqa: E731
    if cancel:
        _cancel_stays_pending(harness.broker, stop['orderId'])
    if read:
        ends = _order_read_incomplete(harness.broker)
    _found_absent(harness)
    return ends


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
        ends = _order_read_incomplete(broker)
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
    'tracked stop only, the order read incomplete': lambda harness, fields: _tracked(harness, fields, read='incomplete'),
    'a stop whose reply was lost, the order read incomplete':
        lambda harness, fields: _lost_reply(harness, fields, read='incomplete'),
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


def _the_other_strategy_enters(harness):
    harness.clock.advance(120)
    harness.buy(OTHER, ALPHA.conid, 40)


def _the_other_strategy_exits(harness):
    harness.clock.advance(60)
    harness.sell(OTHER, ALPHA.conid)


def _shares_are_bought_by_hand(harness):
    harness.clock.advance(120)
    harness.broker.hold_manual(ALPHA.conid, 40)     # the operator's, in TWS: no strategy owns them


def _the_strategy_signals_sell(harness):
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)


EXITS = {
    "a strategy's close (the holding that is gone)": (_close_of_the_holding_that_is_gone, {}),
    "the operator's close (the holding that is gone)": (_operator_close_of_the_holding_that_is_gone, {}),
    'a plain close beside a working stop (the other holding)': (_plain_close_beside_a_working_stop, {}),
    'a partial close (the other holding)': (_partial_close, {}),
    'a time exit (the other holding)': (_time_exit, {'max_hold_bars': 2}),
    'an emergency exit (the other holding)': (_emergency_exit, {}),
    "the other strategy's entry and exit on the instrument": (_the_other_strategy_enters_and_exits, {}),
    "the strategy's re-entry (an opening)": (_the_strategy_re_enters, {}),
    # ...and two in which shares of the instrument reach the account WHILE the state lasts and the
    # exit is asked for once it has ended (the third element: what is asked afterwards).
    "the other strategy enters while the state lasts, and exits once it has ended":
        (_the_other_strategy_enters, {}, _the_other_strategy_exits),
    "shares are bought by hand while the state lasts, then the strategy signals SELL":
        (_shares_are_bought_by_hand, {}, _the_strategy_signals_sell),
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
    send, fields, *afterwards = EXITS[exit_]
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
        for asked_afterwards in afterwards:
            harness.clock.advance(120)
            harness.manage()
            harness.manage()
            asked_afterwards(harness)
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
    ('tracked stop only', 'the other strategy enters while the state lasts, and exits once it has ended'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
         []),
    ('tracked stop only', 'shares are bought by hand while the state lasts, then the strategy signals SELL'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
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
    ('tracked stop, its cancel pending', 'the other strategy enters while the state lasts, and exits once it has ended'):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ['M1 orb_alpha/1111: stop SELL 40 beside 0 already working would sell more than the 0 this strategy owns (account holds 40)']),
    ('tracked stop, its cancel pending', 'shares are bought by hand while the state lasts, then the strategy signals SELL'):
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (505, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [504], (0.0, 60.0)),
         ['M1 orb_alpha/1111: close SELL 40 beside 0 already working would sell more than the 0 this strategy owns (account holds 40)', 'M1 orb_alpha/1111: stop SELL 40 beside 0 already working would sell more than the 0 this strategy owns (account holds 40)']),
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
    ('a stop whose reply was lost', 'the other strategy enters while the state lasts, and exits once it has ended'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         []),
    ('a stop whose reply was lost', 'shares are bought by hand while the state lasts, then the strategy signals SELL'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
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
    ('two stops, one tracked', 'the other strategy enters while the state lasts, and exits once it has ended'):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (507, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (507, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         []),
    ('two stops, one tracked', 'shares are bought by hand while the state lasts, then the strategy signals SELL'):
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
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
    ('an untracked stop, its cancel pending', 'the other strategy enters while the state lasts, and exits once it has ended'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         []),
    ('an untracked stop, its cancel pending', 'shares are bought by hand while the state lasts, then the strategy signals SELL'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         []),
    ('tracked stop only, the order read incomplete', "a strategy's close (the holding that is gone)"):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('tracked stop only, the order read incomplete', "the operator's close (the holding that is gone)"):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('tracked stop only, the order read incomplete', 'a plain close beside a working stop (the other holding)'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('tracked stop only, the order read incomplete', 'a partial close (the other holding)'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 35.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('tracked stop only, the order read incomplete', 'a time exit (the other holding)'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('tracked stop only, the order read incomplete', 'an emergency exit (the other holding)'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         []),
    ('tracked stop only, the order read incomplete', "the other strategy's entry and exit on the instrument"):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('tracked stop only, the order read incomplete', "the strategy's re-entry (an opening)"):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (140.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (505, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted')], [], (140.0, 60.0)),
         []),
    ('tracked stop only, the order read incomplete', 'the other strategy enters while the state lasts, and exits once it has ended'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
         []),
    ('tracked stop only, the order read incomplete', 'shares are bought by hand while the state lasts, then the strategy signals SELL'):
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', "a strategy's close (the holding that is gone)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', "the operator's close (the holding that is gone)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', 'a plain close beside a working stop (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', 'a partial close (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 35.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 35.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', 'a time exit (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [501], (0.0, 0.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', 'an emergency exit (the other holding)'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (0.0, 0.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', "the other strategy's entry and exit on the instrument"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', "the strategy's re-entry (an opening)"):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (140.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (140.0, 60.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', 'the other strategy enters while the state lasts, and exits once it has ended'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
         []),
    ('a stop whose reply was lost, the order read incomplete', 'shares are bought by hand while the state lasts, then the strategy signals SELL'):
        (([(503, 140.0, 'Submitted')], [(503, 140.0, 'Submitted')]),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
         []),
}

# On the tree with the unit: the stops of the holding that is gone - when the state is reached, and at
# the end - in the three states where they differ (the same for every exit), and the sentence.
GONE_AFTER: dict = {
    'a stop whose reply was lost':
        (([(503, 140.0, 'Cancelled')], [(503, 140.0, 'Cancelled')]), R2),
    'two stops, one tracked':
        (([(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Cancelled')], [(503, 140.0, 'Cancelled'), (504, 70.0, 'Cancelled'), (505, 70.0, 'Cancelled')]), R2),
    'an untracked stop, its cancel pending':
        (([(503, 140.0, 'PendingCancel')], [(503, 140.0, 'Cancelled')]), R3),
}

# ...and the nine cells in which anything ELSE at the broker differs (while the state lasts, at the
# end, what the model broker judged harmful), with the sentence. What each of them is, in words, is
# in the module docstring.
REST_AFTER: dict = {
    ('a stop whose reply was lost', "the other strategy's entry and exit on the instrument"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
          []), R2),
    ('a stop whose reply was lost', "the strategy's re-entry (an opening)"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (505, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted')], [], (140.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (505, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted')], [], (140.0, 60.0)),
          []), R2),
    ('a stop whose reply was lost', 'the other strategy enters while the state lasts, and exits once it has ended'):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (506, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [505], (0.0, 60.0)),
          []), R2),
    ('two stops, one tracked', "the other strategy's entry and exit on the instrument"):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (507, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (508, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [507], (0.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (507, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (508, 'vwap_bravo', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [507], (0.0, 60.0)),
          []), R2),
    ('two stops, one tracked', 'the other strategy enters while the state lasts, and exits once it has ended'):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (506, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (507, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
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
    ('an untracked stop, its cancel pending', 'the other strategy enters while the state lasts, and exits once it has ended'):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'vwap_bravo', 'WDS', 'BUY', 'open', 'MKT', 40.0, 'Filled'), (505, 'vwap_bravo', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Submitted')], [], (40.0, 60.0)),
          ['M1 orb_alpha/1111: stop SELL 40 beside 0 already working would sell more than the 0 this strategy owns (account holds 40)']), R3),
    ('an untracked stop, its cancel pending', 'shares are bought by hand while the state lasts, then the strategy signals SELL'):
        ((([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled')], [], (40.0, 60.0)),
          ([(500, 'orb_alpha', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (501, 'orb_alpha', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (502, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (504, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 40.0, 'Cancelled'), (505, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 40.0, 'Filled')], [504], (0.0, 60.0)),
          ['M1 orb_alpha/1111: close SELL 40 beside 0 already working would sell more than the 0 this strategy owns (account holds 40)', 'M1 orb_alpha/1111: stop SELL 40 beside 0 already working would sell more than the 0 this strategy owns (account holds 40)']), R3),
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
        'an untracked stop, its cancel pending': R3}
    for state, (gone, _sentence) in GONE_AFTER.items():
        assert all(gone != BEFORE[state, exit_][0] for exit_ in EXITS)
        assert all(status == 'Cancelled' for _oid, _quantity, status in gone[1]), (
            'at the end no stop of the holding that is gone is working')
    for (state, exit_), (rest, sentence) in REST_AFTER.items():
        assert rest != BEFORE[state, exit_][1:] and sentence == GONE_AFTER[state][1]


@pytest.mark.parametrize('state', ['tracked stop only', 'tracked stop, its cancel pending',
                                   'tracked stop only, the order read incomplete'])
def test_the_unit_changes_nothing_where_the_holding_has_only_the_stop_it_tracks(state):
    """R1 of the brief: one tracked stop, as before - in every cell, also when the trader's
    account-wide order list cannot be read."""
    assert state not in GONE_AFTER and not [cell for cell in REST_AFTER if cell[0] == state]


@pytest.mark.parametrize('state', ['tracked stop only, the order read incomplete',
                                   'a stop whose reply was lost, the order read incomplete'])
def test_an_order_read_that_is_incomplete_changes_nothing(state):
    """No cancel is outstanding while the order list cannot be read, so nothing is waited for:
    every cell is what it was before the unit. In particular the holding does not stay OPEN over
    nothing, and so does not take shares that arrive meanwhile for its own - with one tracked
    stop the other strategy's exit goes out and fills as it did, and shares bought by hand are
    never sold by the strategy's SELL signal."""
    assert state not in GONE_AFTER and not [cell for cell in REST_AFTER if cell[0] == state]
    enters_then_exits = BEFORE[state, 'the other strategy enters while the state lasts, and exits once it has ended']
    by_hand = BEFORE[state, 'shares are bought by hand while the state lasts, then the strategy signals SELL']
    assert enters_then_exits[3] == [] and by_hand[3] == []
    assert not [row for row in by_hand[2][0] if row[3] == 'SELL' and row[2] == ALPHA.symbol and row[4] != 'stop'], (
        'nothing of the instrument is sold: the shares are the operator\'s')
    assert by_hand[2][2][0] == 40.0
    if state.startswith('tracked stop only'):
        sent, = [row for row in enters_then_exits[2][0] if row[1] == OTHER and row[4] == 'close']
        assert sent[6:] == (40.0, 'Filled') and enters_then_exits[2][2][0] == 0.0


def test_no_exit_of_a_holding_that_is_still_there_differs_and_each_goes_out():
    """The exits of the strategy's other holding - the plain close beside its stop, the partial
    close, the time exit, the emergency exit - reach the broker exactly as before in all seven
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
    closes = lambda book: [row for row in book[0] if row[1] == OTHER and row[4] == 'close']    # noqa: E731
    for state in GONE_AFTER:
        cell = (state, "the other strategy's entry and exit on the instrument")
        assert closes(BEFORE[cell][2]) == [], 'before the unit the other strategy\'s exit never went out'
        sent, = closes(REST_AFTER[cell][0][1])
        assert sent[6:] == (40.0, 'Filled')


def test_no_exit_that_went_out_before_the_unit_is_missing_with_it():
    """Every cell, both moments: each SELL that is not a stop - a close, an emergency exit - which
    the tree before the unit had sent is at the broker on the tree with it, for the same owner,
    instrument and quantity and with the same outcome."""
    def exits(book):
        return sorted(row[1:] for row in book[0] if row[3] == 'SELL' and row[4] != 'stop')

    for (state, exit_), before in BEFORE.items():
        after = REST_AFTER.get((state, exit_), (before[1:],))[0]
        for was, now in zip(before[1:3], after[:2]):
            missing = [row for row in exits(was) if row not in exits(now)]
            assert not missing, (state, exit_, missing)


def test_what_the_wait_for_an_untracked_stops_cancel_does_to_shares_that_arrive_is_what_the_tracked_stops_did():
    """The two cells the model broker judges harmful with the unit and not before it are not a new
    behaviour: while the cancel of the stop the holding TRACKS is pending, the tree before the
    unit does the same with shares that arrive - the same orders, the same cancels, the same
    position, the same judgement. The unit extends that hold to the stops it now cancels ("and
    waits for each cancel"); what an OPEN holding does with shares that come back is reported to
    the owner, not changed here."""
    for exit_ in ("the other strategy enters while the state lasts, and exits once it has ended",
                  "shares are bought by hand while the state lasts, then the strategy signals SELL"):
        with_the_unit, sentence = REST_AFTER['an untracked stop, its cancel pending', exit_]
        assert sentence == R3 and with_the_unit[2], 'premise: the model broker judges something harmful'
        assert with_the_unit == BEFORE['tracked stop, its cancel pending', exit_][1:]
    harmful = [cell for cell, (rest, _sentence) in REST_AFTER.items() if rest[2] != BEFORE[cell][3]]
    assert sorted(cell[0] for cell in harmful) == ['an untracked stop, its cancel pending'] * 2
