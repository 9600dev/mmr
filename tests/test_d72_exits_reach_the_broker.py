"""Exits reach the broker as before where fix unit D72 lets the management pass go on.

Unit D72 (owner decision 8, last clause: "isolate each intent in the
management pass") changes what happens while ONE intent cannot be reconciled:
the pass over all intents reports it and goes on, where it used to stop - and
with it every close, every stop repair and every entry of every strategy.

This file is the differential for the system's first rule (an exit is never
refusable). A REAL AutoExecutor - its queue, its worker dispatch, its intent
journal and inventory store - over the model broker of
tests/executor_model_broker.py, three holdings of three strategies, in two
states:

  the middle holding's stop intent cannot be reconciled   the state the unit is about
  every intent reconciles                                  control: nothing may differ

and in each of them fourteen things the executor can be asked next. For the
OTHER holdings: a strategy's plain close beside its working stop, a partial
close (clamped to what the account still holds), a time exit, the operator's
close, the journal-independent emergency exit, a close left waiting before the
state began, a holding sold in TWS, a stop the broker cancelled, and another
strategy's entry followed by its exit. For the AFFECTED holding: its
strategy's SELL, the operator's close, its time exit, a close left waiting
before the state began, and an entry. (The executor is long-only: it has no
position-crossing order. The reduction half of one is an operator's order
through the Trader, which this unit does not touch and which is not sent
here.)

Every order at the broker with its final status, every cancel asked for and
what the account holds are recorded twice - while the state lasts (after what
was asked and two management passes) and once it has ended (five more passes) -
and compared with ``BEFORE``, recorded by running this very file on the tree
before the unit (it passes on both: ``HAS_UNIT`` picks the column). ``AFTER``
holds ONLY the cells that differ on the tree with the unit, each under the
sentence of the owner's answer that accepts it.

WHAT DIFFERS (4 of 28 cells, all in the state the unit is about, all for
holdings and strategies OTHER than the affected one, and all only WHILE the
state lasts - once it has ended the book is the same order for order, except
that the entry the tree before dropped was placed and closed):
  * a close left waiting before the state began (another holding): its stop is
    cancelled and the SELL sent and filled in the first pass, where the tree
    before sent it only once the state had ended ("stop repair and closes go
    on for the other holdings");
  * a holding sold in TWS (another holding): it is retired and its stop - a
    GTC SELL over nothing - cancelled while the state lasts, where the tree
    before left that stop working until the state had ended (the pass reaches
    its retirement loop again: "isolate each intent in the management pass");
  * a stop the broker cancelled (another holding): placed again in the first
    pass, where the tree before left the holding without a stop for as long
    as the state lasted ("stop repair ... go on for the other holdings");
  * another strategy's entry and its exit: the BUY is placed, protected and
    then closed by its strategy's SELL, where the tree before dropped the BUY
    ("the other entries, all dropped today while such an intent exists,
    resume").

WHAT DOES NOT (24 cells): every exit the tree before sent is sent, with the
same size, the same cancels and the same final status - the five exits of the
other holdings that a signal, a bar or the operator asks for (they never
depended on the management pass), and all five things asked for the affected
holding. Its SELL takes the journal-independent path as before (the same
emergency order), its time exit likewise, the operator's close is refused at
its own re-read as before, an entry of its key is not placed, and its close
left waiting is NOT advanced by the pass: nothing of the affected key is
cancelled or sent by management that was not before.

Every number here is invented.
"""
import inspect

import pytest

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness, Instrument
from trader.strategy.auto_executor import AutoExecutor

FIRST, MIDDLE, THIRD, FOURTH = 'orb_alpha', 'vwap_bravo', 'gap_charlie', 'trend_delta'
CHARLIE = Instrument(3333, 'RKT', 'LSE', 'GBP', 'STK', 12.5)
DELTA = Instrument(4444, 'SAB', 'IBIS', 'EUR', 'STK', 61.0)
HELD = (((FIRST, ALPHA.conid), 140), ((MIDDLE, BRAVO.conid), 60), ((THIRD, CHARLIE.conid), 80))
HOUR = 3600
#: The tree that has the unit (False on its base, where BEFORE was recorded).
HAS_UNIT = '_reconcile_failed_keys' in inspect.getsource(AutoExecutor._reconcile_intents)

CLOSES_GO_ON = 'stop repair and closes go on for the other holdings'
ISOLATED = 'isolate each intent in the management pass'
ENTRIES_RESUME = 'the other entries, all dropped today while such an intent exists, resume'

FAILS = "the middle holding's stop intent cannot be reconciled"
CONTROL = 'every intent reconciles'


# -- the states --------------------------------------------------------------

def _stop_intent_fails(harness):
    """The reconcile of MIDDLE's stop intent raises until the returned call is made."""
    executor = harness.executor
    failing, = harness.intents(strategy=MIDDLE, conid=BRAVO.conid, kind='PROTECTIVE', active=True)
    real = executor._reconcile_intent

    def reconcile(asked):
        if asked['intent_id'] == failing['intent_id']:
            raise RuntimeError('the fill cannot be applied')
        return real(asked)

    executor._reconcile_intent = reconcile
    return lambda: executor.__dict__.pop('_reconcile_intent')


STATES = {FAILS: _stop_intent_fails, CONTROL: lambda harness: (lambda: None)}


# -- what the executor is asked ----------------------------------------------

def _left_waiting(strategy, conid):
    """Before the state begins: a SELL signal whose close could not be sent (the position read
    was incomplete) and is waiting for a management pass."""
    def before(harness):
        harness.clock.advance(60)
        harness.broker.snapshot_fault = 'positions_incomplete'
        harness.sell(strategy, conid)
        harness.broker.snapshot_fault = None
        waiting, = harness.intents(strategy=strategy, conid=conid, kind='CLOSE', active=True)
        assert waiting['status'] == 'WAITING'
    return before


def _sell(strategy, conid):
    def send(harness):
        harness.clock.advance(60)
        harness.sell(strategy, conid)
    return send


def _partial_close(harness):
    harness.clock.advance(60)
    harness.broker.external_sell(ALPHA.conid, 50)       # sold in TWS: the account holds 90 of the 140
    harness.sell(FIRST, ALPHA.conid)


def _time_exit(strategy, conid):
    def send(harness):
        for _ in range(3):
            harness.clock.advance(60)
            harness.bar(strategy, conid)
    return send


def _operator_close(strategy, conid):
    def send(harness):
        harness.clock.advance(60)
        try:
            harness.operator_close(strategy, conid, 'flatten')
        except Exception:                               # refused, and the operator is told
            pass
        harness.drain()
    return send


def _emergency_exit(harness):
    harness.clock.advance(60)
    harness.break_journal()                             # the SELL takes the journal-independent path
    harness.sell(FIRST, ALPHA.conid)
    harness.mend_journal()


def _nothing(harness):
    harness.clock.advance(60)


def _sold_in_tws(harness):
    harness.clock.advance(HOUR)                         # far past the grace after an opening fill
    harness.broker.external_flatten(CHARLIE.conid)


def _broker_cancels_a_stop(harness):
    harness.clock.advance(60)
    stop, = harness.broker.working_stops(THIRD, CHARLIE.conid)
    harness.broker.broker_cancels(stop['orderId'])


def _another_strategy_enters_and_exits(harness):
    harness.clock.advance(60)
    harness.buy(FOURTH, DELTA.conid, 25)
    harness.manage()
    harness.clock.advance(60)
    harness.sell(FOURTH, DELTA.conid)


def _entry_of_the_affected_key(harness):
    harness.clock.advance(60)
    harness.buy(MIDDLE, BRAVO.conid, 60, pyramid_max_adds=1)


#: name -> (what is asked while the state lasts, fields of a holding's BUY, what happens before the state)
EXITS = {
    'a plain close beside a working stop (another holding)': (_sell(FIRST, ALPHA.conid), {}, None),
    'a partial close (another holding)': (_partial_close, {}, None),
    'a time exit (another holding)': (_time_exit(FIRST, ALPHA.conid), {FIRST: {'max_hold_bars': 2}}, None),
    "the operator's close (another holding)": (_operator_close(FIRST, ALPHA.conid), {}, None),
    'an emergency exit (another holding)': (_emergency_exit, {}, None),
    'a close left waiting before the state (another holding)': (_nothing, {}, _left_waiting(FIRST, ALPHA.conid)),
    'a holding sold in TWS (another holding)': (_sold_in_tws, {}, None),
    'a stop the broker cancelled (another holding)': (_broker_cancels_a_stop, {}, None),
    "another strategy's entry and its exit": (_another_strategy_enters_and_exits, {}, None),
    "its strategy's SELL (the affected holding)": (_sell(MIDDLE, BRAVO.conid), {}, None),
    "the operator's close (the affected holding)": (_operator_close(MIDDLE, BRAVO.conid), {}, None),
    'a time exit (the affected holding)': (_time_exit(MIDDLE, BRAVO.conid), {MIDDLE: {'max_hold_bars': 2}}, None),
    'a close left waiting before the state (the affected holding)':
        (_nothing, {}, _left_waiting(MIDDLE, BRAVO.conid)),
    'an entry of the affected key': (_entry_of_the_affected_key, {MIDDLE: {'pyramid_max_adds': 1}}, None),
}
AFFECTED = [name for name in EXITS if 'affected' in name]


def _book(harness, cancels_before) -> tuple:
    """Every order the broker ever received (number, owner, instrument, side, what it is, type,
    quantity, status now), every cancel asked for since the state began, and what the account
    holds of the four instruments."""
    broker = harness.broker
    orders = [(oid, row['orderRef'], row['symbol'], row['action'], broker.fact(row)['kind'], row['orderType'],
               row['totalQuantity'], row['status']) for oid, row in broker.orders.items()]
    return (orders, list(broker.cancel_calls[cancels_before:]),
            tuple(broker.position(item.conid) for item in (ALPHA, BRAVO, CHARLIE, DELTA)))


def observe(state, exit_) -> tuple:
    send, fields, before = EXITS[exit_]
    with ExecutorHarness() as harness:
        broker = harness.broker
        broker.instruments.update({CHARLIE.conid: CHARLIE, DELTA.conid: DELTA})
        for (strategy, conid), quantity in HELD:
            harness.buy(strategy, conid, quantity, **fields.get(strategy, {}))
            assert len(broker.working_stops(strategy, conid)) == 1
        if before is not None:
            before(harness)
        ends = STATES[state](harness)
        cancels_before = len(broker.cancel_calls)

        harness.manage()            # the state has lasted a management pass (there is one a second)
        send(harness)
        harness.manage()
        harness.manage()
        while_it_lasts = _book(harness, cancels_before)
        ends()
        for _ in range(5):
            harness.clock.advance(5)
            harness.manage()
        return while_it_lasts, _book(harness, cancels_before), sorted(set(broker.violations))


# Recorded on the unit's base (see the module docstring): (state, exit) -> (the book while the
# state lasts; the book once it has ended and five more management passes have run; what the
# model broker judged harmful).
BEFORE: dict = {
    (FAILS, 'a plain close beside a working stop (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (FAILS, 'a partial close (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 90.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 90.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (FAILS, 'a time exit (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (FAILS, "the operator's close (another holding)"):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (FAILS, 'an emergency exit (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'emergency', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'emergency', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0, 80.0, 0.0)),
         []),
    (FAILS, 'a close left waiting before the state (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (FAILS, 'a holding sold in TWS (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 0.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled')], [505], (140.0, 60.0, 0.0, 0.0)),
         []),
    (FAILS, 'a stop the broker cancelled (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled')], [], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled'), (506, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         []),
    (FAILS, "another strategy's entry and its exit"):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         []),
    (FAILS, "its strategy's SELL (the affected holding)"):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (140.0, 0.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (140.0, 0.0, 80.0, 0.0)),
         []),
    (FAILS, "the operator's close (the affected holding)"):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         []),
    (FAILS, 'a time exit (the affected holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (140.0, 0.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'emergency', 'MKT', 60.0, 'Filled')], [], (140.0, 0.0, 80.0, 0.0)),
         []),
    (FAILS, 'a close left waiting before the state (the affected holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [503], (140.0, 0.0, 80.0, 0.0)),
         []),
    (FAILS, 'an entry of the affected key'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         []),
    (CONTROL, 'a plain close beside a working stop (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (CONTROL, 'a partial close (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 90.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 90.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (CONTROL, 'a time exit (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (CONTROL, "the operator's close (another holding)"):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (CONTROL, 'an emergency exit (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'emergency', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'emergency', 'MKT', 140.0, 'Filled')], [], (0.0, 60.0, 80.0, 0.0)),
         []),
    (CONTROL, 'a close left waiting before the state (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         []),
    (CONTROL, 'a holding sold in TWS (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled')], [505], (140.0, 60.0, 0.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled')], [505], (140.0, 60.0, 0.0, 0.0)),
         []),
    (CONTROL, 'a stop the broker cancelled (another holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled'), (506, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled'), (506, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         []),
    (CONTROL, "another strategy's entry and its exit"):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'trend_delta', 'SAB', 'BUY', 'open', 'MKT', 25.0, 'Filled'), (507, 'trend_delta', 'SAB', 'SELL', 'stop', 'STP', 25.0, 'Cancelled'), (508, 'trend_delta', 'SAB', 'SELL', 'close', 'MKT', 25.0, 'Filled')], [507], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'trend_delta', 'SAB', 'BUY', 'open', 'MKT', 25.0, 'Filled'), (507, 'trend_delta', 'SAB', 'SELL', 'stop', 'STP', 25.0, 'Cancelled'), (508, 'trend_delta', 'SAB', 'SELL', 'close', 'MKT', 25.0, 'Filled')], [507], (140.0, 60.0, 80.0, 0.0)),
         []),
    (CONTROL, "its strategy's SELL (the affected holding)"):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [503], (140.0, 0.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [503], (140.0, 0.0, 80.0, 0.0)),
         []),
    (CONTROL, "the operator's close (the affected holding)"):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [503], (140.0, 0.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [503], (140.0, 0.0, 80.0, 0.0)),
         []),
    (CONTROL, 'a time exit (the affected holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [503], (140.0, 0.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [503], (140.0, 0.0, 80.0, 0.0)),
         []),
    (CONTROL, 'a close left waiting before the state (the affected holding)'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [503], (140.0, 0.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'SELL', 'close', 'MKT', 60.0, 'Filled')], [503], (140.0, 0.0, 80.0, 0.0)),
         []),
    (CONTROL, 'an entry of the affected key'):
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (507, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 120.0, 'Submitted')], [503], (140.0, 120.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Cancelled'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (507, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 120.0, 'Submitted')], [503], (140.0, 120.0, 80.0, 0.0)),
         []),
}    # noqa: E501

# The cells that differ on the tree with the unit: (state, exit) -> (the owner's sentence that
# accepts the difference, what is observed there).
AFTER: dict = {
    (FAILS, 'a close left waiting before the state (another holding)'): (CLOSES_GO_ON,
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Cancelled'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'orb_alpha', 'WDS', 'SELL', 'close', 'MKT', 140.0, 'Filled')], [501], (0.0, 60.0, 80.0, 0.0)),
         [])),
    (FAILS, 'a holding sold in TWS (another holding)'): (ISOLATED,
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled')], [505], (140.0, 60.0, 0.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled')], [505], (140.0, 60.0, 0.0, 0.0)),
         [])),
    (FAILS, 'a stop the broker cancelled (another holding)'): (CLOSES_GO_ON,
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled'), (506, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Cancelled'), (506, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted')], [], (140.0, 60.0, 80.0, 0.0)),
         [])),
    (FAILS, "another strategy's entry and its exit"): (ENTRIES_RESUME,
        (([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'trend_delta', 'SAB', 'BUY', 'open', 'MKT', 25.0, 'Filled'), (507, 'trend_delta', 'SAB', 'SELL', 'stop', 'STP', 25.0, 'Cancelled'), (508, 'trend_delta', 'SAB', 'SELL', 'close', 'MKT', 25.0, 'Filled')], [507], (140.0, 60.0, 80.0, 0.0)),
         ([(500, 'orb_alpha', 'WDS', 'BUY', 'open', 'MKT', 140.0, 'Filled'), (501, 'orb_alpha', 'WDS', 'SELL', 'stop', 'STP', 140.0, 'Submitted'), (502, 'vwap_bravo', 'KGC', 'BUY', 'open', 'MKT', 60.0, 'Filled'), (503, 'vwap_bravo', 'KGC', 'SELL', 'stop', 'STP', 60.0, 'Submitted'), (504, 'gap_charlie', 'RKT', 'BUY', 'open', 'MKT', 80.0, 'Filled'), (505, 'gap_charlie', 'RKT', 'SELL', 'stop', 'STP', 80.0, 'Submitted'), (506, 'trend_delta', 'SAB', 'BUY', 'open', 'MKT', 25.0, 'Filled'), (507, 'trend_delta', 'SAB', 'SELL', 'stop', 'STP', 25.0, 'Cancelled'), (508, 'trend_delta', 'SAB', 'SELL', 'close', 'MKT', 25.0, 'Filled')], [507], (140.0, 60.0, 80.0, 0.0)),
         [])),
}    # noqa: E501

CELLS = [(state, exit_) for state in STATES for exit_ in EXITS]


@pytest.mark.parametrize('state,exit_', CELLS, ids=[f'{state} / {exit_}' for state, exit_ in CELLS])
def test_what_reaches_the_broker(state, exit_):
    expected = BEFORE[(state, exit_)]
    if HAS_UNIT and (state, exit_) in AFTER:
        expected = AFTER[(state, exit_)][1]
    assert observe(state, exit_) == expected


def test_the_differences_are_the_four_the_owners_answer_accepts():
    assert set(BEFORE) == set(CELLS)
    assert {key: sentence for key, (sentence, _observed) in AFTER.items()} == {
        (FAILS, 'a close left waiting before the state (another holding)'): CLOSES_GO_ON,
        (FAILS, 'a holding sold in TWS (another holding)'): ISOLATED,
        (FAILS, 'a stop the broker cancelled (another holding)'): CLOSES_GO_ON,
        (FAILS, "another strategy's entry and its exit"): ENTRIES_RESUME,
    }
    for key, (_sentence, observed) in AFTER.items():
        assert observed != BEFORE[key]


def _sells(book):
    """The SELLs that are not stops: (owner, instrument, what it is, quantity, status)."""
    return [(owner, symbol, kind, quantity, status)
            for _oid, owner, symbol, action, kind, _type, quantity, status in book[0]
            if action == 'SELL' and kind != 'stop']


def test_no_exit_the_tree_before_sent_is_missing_smaller_or_later():
    """In every differing cell: each SELL the tree before had sent while the state lasted, and
    each it had sent by the end, is there with the unit, same size and same status."""
    for key, (_sentence, (lasting, ended, violations)) in AFTER.items():
        before_lasting, before_ended, before_violations = BEFORE[key]
        for sell in _sells(before_lasting):
            assert sell in _sells(lasting), (key, sell)
        for sell in _sells(before_ended):
            assert sell in _sells(ended), (key, sell)
        assert violations == before_violations == [], key


def test_nothing_differs_for_the_affected_holding_or_in_the_control():
    for state, exit_ in AFTER:
        assert state == FAILS and exit_ not in AFFECTED
    for exit_ in AFFECTED:
        lasting, _ended, _violations = BEFORE[(FAILS, exit_)]
        # ...and while the state lasts, management cancels nothing of the affected key
        # that a signal, a bar or the operator did not ask for.
        if exit_ in ('a close left waiting before the state (the affected holding)',
                     'an entry of the affected key', "the operator's close (the affected holding)"):
            assert lasting[1] == [] and _sells(lasting) == [], exit_
