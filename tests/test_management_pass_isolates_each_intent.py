"""One intent that cannot be reconciled no longer stops the management pass.

Owner decision 8 (2026-12-13), its last clause: "isolate each intent in the
management pass". The question as it was put: "one ERROR for the intent whose
fill cannot be applied, and stop repair and closes go on for the other
holdings. Its own strategy and instrument stay closed to entries; the other
entries, all dropped today while such an intent exists, resume." (BUG-08, the
rest.)

Before it, ``AutoExecutor._reconcile_intents`` read every intent in one loop
with no handler. One intent that raised aborted ``_reconcile_once`` and with
it ``manage_positions``: no close was advanced and no stop repaired for ANY
holding, and every BUY of every strategy was dropped, on every pass, for as
long as the cause lasted.

A real AutoExecutor over the model broker of tests/executor_model_broker.py.
Every number here is invented.

THE RULES (fix unit D72)
  1. In the pass over ALL intents an exception from one intent's reconcile is
     caught: one ERROR per (intent, exception text), the intent's schedule
     entry left as it was, and the loop goes on with the next intent.
  2. The (strategy, conId) of such an intent is not retired as closed
     externally in that pass, whatever the position read says.
  3. The loop that repairs protective stops treats each holding on its own.
  4. A call made for ONE key raises as before: what a failure means for that
     key is its caller's decision (a SELL of the key still takes the
     journal-independent path).
  5. The affected key stays closed to entries.

and one thing the pass must NOT do, which the first build of the rules did
(measured: the affected holding's deferred close was advanced, its stop was
cancelled, and the close then could not be sent - a holding with no stop and
no exit): nothing is advanced, finished or cancelled for the affected key by
the management pass, exactly as before the unit, when the pass stopped.
An account switch (ExecutorAccountMismatch) is not one intent's failure and
stops the pass as before.
"""
import logging

import pytest

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness, Instrument, ProcessDies
from trader.strategy.auto_executor import ExecutorAccountMismatch

FIRST, MIDDLE, THIRD, FOURTH = 'orb_alpha', 'vwap_bravo', 'gap_charlie', 'trend_delta'
CHARLIE = Instrument(3333, 'RKT', 'LSE', 'GBP', 'STK', 12.5)
DELTA = Instrument(4444, 'SAB', 'IBIS', 'EUR', 'STK', 61.0)
HELD = {(FIRST, ALPHA.conid): 140, (MIDDLE, BRAVO.conid): 60, (THIRD, CHARLIE.conid): 80}
HOUR = 3600
SAID = 'cannot be reconciled'


@pytest.fixture
def harness():
    """Three holdings of three strategies, each with its working stop."""
    with ExecutorHarness(quiet=False) as built:
        built.broker.instruments.update({CHARLIE.conid: CHARLIE, DELTA.conid: DELTA})
        for (strategy, conid), quantity in HELD.items():
            built.buy(strategy, conid, quantity, pyramid_max_adds=1)
            stop, = built.broker.working_stops(strategy, conid)
            assert built.holding(strategy, conid)['protective_order_id'] == stop['orderId']
        yield built


def cannot_be_reconciled(harness, intent, text='the fill cannot be applied', error=RuntimeError):
    """``intent``'s reconcile raises from now on. Returns the switch: ``['text']`` is what it
    raises with, ``['on'] = False`` ends it."""
    executor = harness.executor
    real = executor._reconcile_intent
    switch = {'on': True, 'text': text}

    def reconcile(asked):
        if switch['on'] and asked['intent_id'] == intent['intent_id']:
            raise error(switch['text'])
        return real(asked)

    executor._reconcile_intent = reconcile
    return switch


def _stop_intent(harness, strategy=MIDDLE, conid=BRAVO.conid):
    intent, = harness.intents(strategy=strategy, conid=conid, kind='PROTECTIVE', active=True)
    return intent


def _said(caplog, what=SAID):
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.ERROR and what in record.getMessage()]


def _close_left_waiting(harness, strategy, conid):
    """A SELL signal whose close could not be sent: the position read was incomplete."""
    harness.clock.advance(60)
    harness.broker.snapshot_fault = 'positions_incomplete'
    harness.sell(strategy, conid)
    harness.broker.snapshot_fault = None
    waiting, = harness.intents(strategy=strategy, conid=conid, kind='CLOSE', active=True)
    assert waiting['status'] == 'WAITING' and not harness.broker.placed(owner=strategy, conid=conid,
                                                                      action='SELL', kinds=('close', 'emergency'))
    return waiting


def _middle_untouched(harness, stop_id, cancels_before):
    broker = harness.broker
    return (harness.holding(MIDDLE, BRAVO.conid)['quantity'] == HELD[(MIDDLE, BRAVO.conid)]
            and [row['orderId'] for row in broker.working_stops(MIDDLE, BRAVO.conid)] == [stop_id]
            and stop_id not in broker.cancel_calls[cancels_before:]
            and not broker.placed(owner=MIDDLE, conid=BRAVO.conid, action='SELL', kinds=('close', 'emergency')))


# -- rule 1, and what is sent that was not -----------------------------------

def test_the_other_holdings_are_managed_in_the_pass_one_intent_cannot_be_reconciled_in(harness, caplog):
    broker = harness.broker
    _close_left_waiting(harness, FIRST, ALPHA.conid)
    old_stop, = broker.working_stops(THIRD, CHARLIE.conid)
    broker.broker_cancels(old_stop['orderId'])
    middle_stop, = broker.working_stops(MIDDLE, BRAVO.conid)
    failing = _stop_intent(harness)
    switch = cannot_be_reconciled(harness, failing)
    cancels_before = len(broker.cancel_calls)
    schedule_before = dict(harness.executor._volatile('_reconcile_schedule', dict)).get(failing['intent_id'])

    with caplog.at_level(logging.ERROR):
        harness.manage()
        said = _said(caplog)
        assert len(said) == 1, said
        assert failing['intent_id'] in said[0] and f'{MIDDLE}/{BRAVO.conid}' in said[0]
        assert 'RuntimeError: the fill cannot be applied' in said[0]
        assert 'stays closed to entries; other holdings continue' in said[0]

        # the first holding's close was advanced: its stop cancelled, the SELL sent and filled
        close, = broker.placed(owner=FIRST, conid=ALPHA.conid, action='SELL', kinds=('close',))
        assert (close['totalQuantity'], close['status']) == (140.0, 'Filled')
        assert broker.position(ALPHA.conid) == 0 and harness.holding(FIRST, ALPHA.conid) is None
        # the third holding's stop, which the broker had cancelled, was placed again
        new_stop, = broker.working_stops(THIRD, CHARLIE.conid)
        assert new_stop['orderId'] != old_stop['orderId'] and new_stop['totalQuantity'] == 80.0
        assert harness.holding(THIRD, CHARLIE.conid)['protective_order_id'] == new_stop['orderId']
        # the holding whose intent failed is as it was recorded
        assert _middle_untouched(harness, middle_stop['orderId'], cancels_before)
        assert harness.executor._volatile('_reconcile_schedule', dict).get(failing['intent_id']) == schedule_before

        for _ in range(10):
            harness.clock.advance(1)
            harness.manage()
        assert len(_said(caplog)) == 1, 'said once per intent and cause, not once a pass'
        switch['text'] = 'the journal row cannot be read'
        harness.manage()
        harness.manage()
        assert len(_said(caplog)) == 2 and 'the journal row cannot be read' in _said(caplog)[1]
    assert _middle_untouched(harness, middle_stop['orderId'], cancels_before)
    assert broker.violations == []


def test_one_failing_intent_does_not_cost_the_intents_after_it_their_read(harness):
    """Whichever of the three stops' intents fails - the first read, the last, the one between -
    the other two are read in the same pass over all intents, in the same order."""
    executor = harness.executor
    read: list = []
    real = executor._reconcile_intent

    def recorded(asked):
        read.append(asked['intent_id'])
        return real(asked)

    executor._reconcile_intent = recorded
    executor._reconcile_intents()
    every = list(read)
    intents = {key: _stop_intent(harness, *key) for key in HELD}
    assert sorted(every) == sorted(intent['intent_id'] for intent in intents.values())

    for failing_key, intent in intents.items():
        del read[:]
        executor._reconcile_intent = recorded
        switch = cannot_be_reconciled(harness, intent)
        executor._snapshot_cache = None
        executor._reconcile_intents()
        assert read == [intent_id for intent_id in every if intent_id != intent['intent_id']]
        assert executor._volatile('_reconcile_failed_keys', set) == {failing_key}
        switch['on'] = False
        harness.manage()
        assert executor._volatile('_reconcile_failed_keys', set) == set()
    assert harness.broker.violations == []


# -- rule 5: entries ---------------------------------------------------------

def test_other_entries_resume_and_the_affected_key_stays_closed_to_entries(harness):
    broker = harness.broker
    switch = cannot_be_reconciled(harness, _stop_intent(harness))
    harness.manage()

    harness.clock.advance(60)
    harness.buy(FOURTH, DELTA.conid, 25)
    opened, = broker.placed(owner=FOURTH, conid=DELTA.conid, action='BUY')
    assert opened['status'] == 'Filled' and harness.holding(FOURTH, DELTA.conid)['quantity'] == 25
    assert len(broker.working_stops(FOURTH, DELTA.conid)) == 1

    harness.clock.advance(60)
    harness.buy(MIDDLE, BRAVO.conid, 60, pyramid_max_adds=1)       # an add its signal allows
    assert len(broker.placed(owner=MIDDLE, conid=BRAVO.conid, action='BUY')) == 1, 'no entry for the affected key'
    assert harness.holding(MIDDLE, BRAVO.conid)['quantity'] == 60

    switch['on'] = False                                            # ...and it was the failing intent that closed it
    harness.clock.advance(60)
    harness.buy(MIDDLE, BRAVO.conid, 60, pyramid_max_adds=1)
    assert len(broker.placed(owner=MIDDLE, conid=BRAVO.conid, action='BUY')) == 2
    assert broker.violations == []


# -- rule 2: not retired on a position read ----------------------------------

def test_the_affected_key_is_not_retired_on_a_position_read_until_its_intent_reconciles(harness):
    broker = harness.broker
    middle_stop, = broker.working_stops(MIDDLE, BRAVO.conid)
    third_stop, = broker.working_stops(THIRD, CHARLIE.conid)
    switch = cannot_be_reconciled(harness, _stop_intent(harness))
    harness.clock.advance(HOUR)                 # far past the grace after an opening fill
    broker.external_flatten(BRAVO.conid)
    broker.external_flatten(CHARLIE.conid)
    cancels_before = len(broker.cancel_calls)

    for _ in range(3):
        harness.clock.advance(5)
        harness.manage()
    assert harness.holding(MIDDLE, BRAVO.conid)['quantity'] == 60, 'not retired while its intent fails'
    assert middle_stop['orderId'] not in broker.cancel_calls[cancels_before:]
    assert [row['orderId'] for row in broker.working_stops(MIDDLE, BRAVO.conid)] == [middle_stop['orderId']]
    # the other holding the same read shows absent IS retired, and its stop cancelled
    assert harness.holding(THIRD, CHARLIE.conid) is None
    assert broker.orders[third_stop['orderId']]['status'] == 'Cancelled'
    assert [(r['strategy'], r['status']) for r in harness.retirements] == [(THIRD, 'CLOSED_EXTERNALLY')]

    switch['on'] = False
    harness.manage()                            # the first pass after the intent reconciles
    assert harness.holding(MIDDLE, BRAVO.conid) is None
    assert broker.orders[middle_stop['orderId']]['status'] == 'Cancelled'
    assert (MIDDLE, 'CLOSED_EXTERNALLY') in [(r['strategy'], r['status']) for r in harness.retirements]


# -- rule 3: stop repair, holding by holding ---------------------------------

@pytest.mark.parametrize('raising', sorted(HELD))
def test_a_stop_repair_that_raises_for_one_holding_does_not_cost_the_others_theirs(harness, caplog, raising):
    broker = harness.broker
    old = {}
    for key in HELD:
        stop, = broker.working_stops(*key)
        broker.broker_cancels(stop['orderId'])
        old[key] = stop['orderId']
    repair = harness.executor._ensure_protective

    def repair_or_raise(strategy, conid):
        if (strategy, conid) == raising:
            raise RuntimeError('the stop percentage cannot be read')
        return repair(strategy, conid)

    harness.executor._ensure_protective = repair_or_raise
    with caplog.at_level(logging.ERROR):
        harness.manage()
    for key in HELD:
        stops = broker.working_stops(*key)
        if key == raising:
            assert stops == []
        else:
            stop, = stops
            assert stop['orderId'] != old[key] and stop['totalQuantity'] == float(HELD[key])
    said = _said(caplog, 'stop repair failed')
    assert len(said) == 1 and f'{raising[0]}/{raising[1]}' in said[0] and 'other holdings continue' in said[0]


# -- rule 4: a call for one key raises as before -----------------------------

def test_a_call_for_one_key_raises_and_reports_nothing(harness, caplog):
    cannot_be_reconciled(harness, _stop_intent(harness))
    with caplog.at_level(logging.ERROR):
        with pytest.raises(RuntimeError, match='the fill cannot be applied'):
            harness.executor._reconcile_intents(MIDDLE, BRAVO.conid)
        assert _said(caplog) == []
    assert harness.executor._volatile('_reconcile_failed_keys', set) == set()
    harness.executor._reconcile_intents(FIRST, ALPHA.conid)        # another key's call does not meet it


def test_a_sell_of_the_affected_key_takes_the_journal_independent_path(harness):
    broker = harness.broker
    cannot_be_reconciled(harness, _stop_intent(harness))
    harness.manage()
    harness.clock.advance(60)
    harness.sell(MIDDLE, BRAVO.conid)
    request, = broker.emergency_calls
    assert (request['con_id'], request['strategy_name'], request['quantity']) == (BRAVO.conid, MIDDLE, 60.0)
    sold, = broker.placed(owner=MIDDLE, conid=BRAVO.conid, action='SELL', kinds=('close', 'emergency'))
    assert (broker.fact(sold)['kind'], sold['totalQuantity'], sold['status']) == ('emergency', 60.0, 'Filled')
    assert broker.position(BRAVO.conid) == 0


# -- what is not one intent's failure ----------------------------------------

def test_an_account_switch_found_at_one_intent_stops_the_pass(harness):
    old_stop, = harness.broker.working_stops(THIRD, CHARLIE.conid)
    harness.broker.broker_cancels(old_stop['orderId'])
    cannot_be_reconciled(harness, _stop_intent(harness), 'the trader is on another account',
                         error=ExecutorAccountMismatch)
    with pytest.raises(ExecutorAccountMismatch):
        harness.executor._reconcile_intents()
    assert harness.executor._volatile('_reconcile_failed_keys', set) == set()
    harness.executor._reconciled = False
    with pytest.raises(ExecutorAccountMismatch):
        harness.executor._reconcile_once()


def test_the_end_of_the_process_is_not_caught(harness):
    cannot_be_reconciled(harness, _stop_intent(harness), 'killed', error=ProcessDies)
    with pytest.raises(ProcessDies):
        harness.executor._reconcile_intents()


# -- nothing new is done for the affected key by the pass --------------------

@pytest.mark.parametrize('failing_kind', ['PROTECTIVE', 'CLOSE'])
def test_the_affected_keys_waiting_close_is_not_advanced_and_its_stop_is_not_cancelled(harness, failing_kind):
    """Its close was left waiting before the intent started to fail. The pass used to stop
    before any close was advanced; advancing this one cancels the holding's stop and then
    cannot send the close (the stop's own intent is the one that fails)."""
    broker = harness.broker
    middle_stop, = broker.working_stops(MIDDLE, BRAVO.conid)
    waiting = _close_left_waiting(harness, MIDDLE, BRAVO.conid)
    failing = _stop_intent(harness) if failing_kind == 'PROTECTIVE' else waiting
    switch = cannot_be_reconciled(harness, failing)
    cancels_before = len(broker.cancel_calls)
    for _ in range(3):
        harness.clock.advance(5)
        harness.manage()
    assert _middle_untouched(harness, middle_stop['orderId'], cancels_before)
    assert broker.emergency_calls == []
    assert harness.executor.intents.get(waiting['intent_id'])['status'] == 'WAITING'

    switch['on'] = False
    harness.manage()
    harness.manage()
    close, = broker.placed(owner=MIDDLE, conid=BRAVO.conid, action='SELL', kinds=('close',))
    assert (close['totalQuantity'], close['status']) == (60.0, 'Filled')
    assert broker.orders[middle_stop['orderId']]['status'] == 'Cancelled'
    assert broker.violations == []
