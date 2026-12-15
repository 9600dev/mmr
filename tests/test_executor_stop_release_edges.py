"""The edges of the executor's release of a stop the broker has not reported.

Owner decision 1 (2026-12-13, BUG-62, the executor's half) and the owner's
answer of 2026-12-15: `mmr strategies resolve-intent ID --reason .. --attest
--stop-filled QTY` releases a PROTECTIVE intent whose every matching order row
the trader knows from its journal alone. tests/test_executor_phantom_stop.py
holds the scenarios the decision is about; this file holds the edges of the
act that an adversarial review (2026-12-15) found held by no test: each of
rules 1 to 6 was removed or bent in the executor with every test of the unit
green. Rule 7 it found broken; rule 8 was found while pinning rule 6.

1. The act is built for the stop. A CLOSE or an OPEN whose order the trader
   knows from its journal alone is refused in the words it always was,
   whatever is stated (plan, Not covered 2).
2. `--stop-filled` stated for an intent the snapshot shows no order of is
   refused: the stated fill would be booked nowhere. Without it that
   resolution is the one it always was.
3. A journal-only row that carries no order number is not released: there is
   no number the executor could stop counting.
4. A stated fill is booked only to the holding the stop belongs to: not while
   the stop's attribution is in doubt, not for a stop with no ownership epoch,
   not for a stop of an EARLIER holding of the instrument.
5. Released order ids are this strategy's holding's alone: another strategy
   holding the same instrument keeps counting a row of that number.
6. A released stop is not adopted again - also when its intent is an ADOPTED
   one (a stop another authorized workflow placed), which the adoption pass
   would otherwise set back to WORKING once its ownership proof is readable.
7. A REFUSED release changes nothing, the holding included. The stated fill
   is booked ON TOP of what the holding already carries of that stop, and in
   floats ``(10 + 0.1) - 10`` is not ``0.1``: the release compared what was
   booked with what was stated AFTER booking it, answered "the intent is left
   as it was" and had cut the holding - again at every retry (30, 29.9, 29.8,
   29.7 measured, then a stop placed for 29.699999999999996 shares).
8. The ERROR that names the two commands names each by the id it takes. The
   trader's reservation goes by the id the ORDER carries; the executor's
   intent has its own, and for an adopted stop the two differ - printed with
   the order's, `resolve-intent` answered "unknown to this executor".

The native scenarios run both real services on one trading database
(``stale_state_support.native_stack``), as the phantom-stop file does; the two
that need no trader run the real executor over the suite's ``SnapshotSDK``.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time

import pytest

import test_executor_phantom_stop as phantom
from review.test_review_strategy_contract import TS
from stale_state_support import native_stack
from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, inline_worker, open_owned
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutionError
from trader.strategy.execution_intents import timestamp_text

QUANTITY, MANUAL, REASON = phantom.QUANTITY, phantom.MANUAL, phantom.REASON
clock = phantom.clock       # the phantom file's executor environment and bar clock

STILL_SHOWS = ('the broker snapshot still shows matching orders [{rows}]; reconcile them '
               '(mmr orders / mmr reservations) instead of resolving')


def _holding(ctx):
    return ctx.executor.state.open_position(ctx.owner, ctx.contract.conId)


def _checkpoint(ctx, intent_id):
    """What of this intent's fills the holding carries (None: nothing recorded)."""
    row = ctx.executor.state.db.execute(
        'SELECT quantity FROM auto_exec_fill_progress WHERE intent_id=?', [intent_id], fetch='one')
    return None if row is None else float(row[0])


def _resolve(ctx, intent_id, *stop_filled):
    """The executor's act, as its worker runs it (see ``phantom._release``)."""
    ctx.executor.submit_management = lambda: None
    return ctx.executor._resolve_execution_intent_on_worker(intent_id, REASON, *stop_filled)


def _saved(ctx, intent_id):
    intent = ctx.executor.intents.get(intent_id)
    return intent['status'], intent['payload']


# -- 1. the act is built for the stop: a CLOSE and an OPEN are refused ------

def _journal_only(tmp_path, monkeypatch, clock, kind):
    """An intent of ``kind`` whose working order ended at the broker while the
    services were down: after the restart the trader lists that order from its
    journal alone, exactly as it lists a stop in that state."""
    first = native_stack(tmp_path, monkeypatch, held=MANUAL)
    first.executor._process_signal(first.work(quantity=QUANTITY))
    opening, = first.server.placed
    held = MANUAL
    if kind == 'CLOSE':
        first.fill(opening)
        first.executor.manage_positions()
        first.executor._process_signal(first.work(action=Action.SELL, bar_ts=clock.next_bar()))
        first.executor.manage_positions()
        working = first.server.placed[-1]
        assert (working.order.orderType, working.order.action, working.orderStatus.status) == (
            'MKT', 'SELL', 'Submitted')
        held = MANUAL + QUANTITY
    else:
        working = opening
        assert (working.order.action, working.orderStatus.status) == ('BUY', 'Submitted')
    first.stop()
    second = phantom._restart(tmp_path, monkeypatch, broker_holds=held)
    second.executor.manage_positions()
    intent, = second.executor.intents.all(strategy=second.owner, conid=second.contract.conId, kind=kind,
                                          active=True)
    row, = [row for row in second.rpc.execution_snapshot()['orders']
            if row['orderId'] == working.order.orderId]
    assert row['observedSinceReplay'] is False and row['status'] == 'Submitted', 'known from the journal alone'
    return second, intent, working


@pytest.mark.parametrize('kind', ['CLOSE', 'OPEN'])
def test_an_order_that_is_not_a_stop_is_not_released_whatever_is_stated(tmp_path, monkeypatch, clock, kind):
    """Not covered by the owner's answer (plan, Not covered 2), so it keeps
    the refusal it had: the same words with nothing stated, with 0 and with
    the whole quantity - and no hint that this command could release it."""
    second, intent, working = _journal_only(tmp_path, monkeypatch, clock, kind)
    try:
        before = _saved(second, intent['intent_id'])
        holding_before = _holding(second)
        refusals = []
        for stated in ((), (0,), (QUANTITY,)):
            with pytest.raises(AutoExecutionError) as refused:
                _resolve(second, intent['intent_id'], *stated)
            refusals.append(str(refused.value))
        after = _saved(second, intent['intent_id'])
        holding_after = _holding(second)
        placed = phantom._orders(second)
    finally:
        second.stop()
    words = (f"refusing to resolve {intent['intent_id']}: "
             + STILL_SHOWS.format(rows=f'{working.order.orderId}:Submitted'))
    assert refusals == [words] * 3
    assert after == before and holding_after == holding_before and placed == []


# -- 2. a fill stated for an intent the snapshot shows no order of ----------

def test_a_fill_stated_for_an_intent_with_no_order_row_is_refused_and_booked_nowhere(tmp_path, monkeypatch):
    """A protective submission whose outcome was never learned: the intent
    recorded no order and the trader lists none. Resolving it is the act it
    always was - unless a fill is stated, which would be dropped silently."""
    executor, _ = build_executor(tmp_path, SnapshotSDK(), monkeypatch, protective_pct='0')
    inline_worker(executor)
    monkeypatch.setattr(executor, 'submit_management', lambda: None)
    holding = open_owned(executor)
    payload = dict(bar_ts=timestamp_text(TS), quantity=140.0, stop_price=92.0,
                   ownership_epoch=holding['ownership_epoch'], intent_created_at=time.time() - 3600)
    with executor.intents.journal.transaction() as conn:
        conn.execute('INSERT INTO execution_intents VALUES (?, ?, ?, ?, ?, ?, ?)',
                     ['auto-unsent-stop', OWNER, CONID, 'PROTECTIVE', 'UNKNOWN', json.dumps(payload), time.time()])
    before = executor.intents.get('auto-unsent-stop')
    for stated in (0, 40):
        with pytest.raises(AutoExecutionError) as refused:
            executor.resolve_execution_intent('auto-unsent-stop', REASON, stated)
        assert str(refused.value) == (
            'refusing to resolve auto-unsent-stop: --stop-filled was stated, and it is read only for a '
            'protective stop that the trader still lists from its journal; the snapshot shows no order of '
            'this intent, so the stated fill would be booked nowhere. Nothing was changed; resolve it '
            'without --stop-filled if that is what is meant')
        saved = executor.intents.get('auto-unsent-stop')
        assert (saved['status'], saved['payload']) == (before['status'], before['payload'])
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140

    answer = executor.resolve_execution_intent('auto-unsent-stop', REASON)
    saved = executor.intents.get('auto-unsent-stop')
    assert answer == dict(intent_id='auto-unsent-stop', kind='PROTECTIVE', strategy=OWNER, conid=CONID,
                          status='RESOLVED', previous_status='UNKNOWN', reason=REASON)
    assert saved['status'] == 'RESOLVED' and 'operator_released_order_ids' not in saved['payload']
    assert 'operator_stated_fill' not in saved['payload']
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140


# -- 3. a journal-only row with no order number -----------------------------

@pytest.mark.parametrize('number', [0, None])
def test_a_journal_only_row_that_carries_no_order_number_is_not_released(tmp_path, monkeypatch, clock, number):
    """Released ids are what the executor stops counting BY NUMBER. A row
    with none (0, or no ``orderId`` at all) would be released as order 0 -
    and every row whose number is missing would then stop counting as a stop.
    The intent recorded no order id either, so nothing else refuses it."""
    phantom._open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = phantom._restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        assert [answer.get('settled') for answer in phantom._settle(second)] == [True]
        intent = phantom._stop_intent(second)
        second.executor.intents.update(intent, order_ids=[])
        before = _saved(second, intent['intent_id'])
        real = second.rpc.execution_snapshot

        def unnumbered(**kwargs):
            snapshot = real(**kwargs)
            for row in snapshot['orders']:
                if row.get('orderType') == 'STP':
                    if number is None:
                        row.pop('orderId', None)
                    else:
                        row['orderId'] = number
            return snapshot

        second.rpc.execution_snapshot = unnumbered
        with pytest.raises(AutoExecutionError) as refused:
            phantom._release(second, 0)
        second.rpc.execution_snapshot = real
        after = _saved(second, intent['intent_id'])
    finally:
        second.stop()
    assert str(refused.value) == (f"refusing to resolve {intent['intent_id']}: "
                                  + STILL_SHOWS.format(rows='0:Submitted'))
    assert after == before


# -- 4. the stated fill is booked only to the holding the stop belongs to ---

def _doubt_the_attribution(ctx, intent):
    ctx.executor.intents.update(intent, attribution_unresolved=True)


def _forget_the_epoch(ctx, intent):
    """A stop recorded before ownership epochs existed. (The journal refuses
    to rewrite an epoch, so the row is written as that version wrote it.)"""
    payload = {key: value for key, value in intent['payload'].items()
               if key not in ('ownership_epoch', 'ownership_started_at')}
    with ctx.executor.intents.journal.transaction() as conn:
        conn.execute('UPDATE execution_intents SET payload=? WHERE intent_id=?',
                     [json.dumps(payload), intent['intent_id']])


def _a_later_holding(ctx, intent):
    """The stop is one of an EARLIER holding: the holding of the instrument
    that is open now is another one."""
    ctx.executor.state.db.execute(
        "UPDATE auto_exec_positions SET ownership_epoch=? WHERE strategy=? AND conid=? AND status='OPEN'",
        ['a-later-holding', ctx.owner, ctx.contract.conId], fetch='none')
    ctx.executor._load_open_view()


@pytest.mark.parametrize('arrange', [_doubt_the_attribution, _forget_the_epoch, _a_later_holding])
def test_a_fill_is_not_booked_to_a_holding_the_stop_does_not_provably_belong_to(
        tmp_path, monkeypatch, clock, arrange):
    """`--stop-filled 40` for a stop whose attribution is in doubt, that has
    no ownership epoch, or that belongs to an earlier holding: no share of the
    holding that is open now can take that fill. Refused, nothing booked."""
    phantom._open_with_stop(tmp_path, monkeypatch, MANUAL)
    second = phantom._restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        second.executor.manage_positions()
        assert [answer.get('settled') for answer in phantom._settle(second)] == [True]
        intent = phantom._stop_intent(second)
        arrange(second, intent)
        before = _saved(second, intent['intent_id'])
        with pytest.raises(AutoExecutionError) as refused:
            _resolve(second, intent['intent_id'], QUANTITY)
        after = _saved(second, intent['intent_id'])
        holding, carried = _holding(second), _checkpoint(second, intent['intent_id'])
    finally:
        second.stop()
    assert f'--stop-filled {QUANTITY} is more than the 0 share(s) of the holding' in str(refused.value)
    assert 'Nothing was changed' in str(refused.value)
    assert after == before and holding['quantity'] == QUANTITY and carried is None


# -- 5. released ids are one strategy's holding's ----------------------------

def test_a_released_order_id_is_not_applied_to_another_strategys_holding_of_the_instrument(
        tmp_path, monkeypatch):
    """Strategy A's stop 77 was released. Strategy B holds the same instrument
    and a working stop of ITS OWN carries the number 77 (order ids are scoped
    to an API client and recur): B goes on counting it."""
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    with executor.intents.journal.transaction() as conn:
        conn.execute('INSERT INTO execution_intents VALUES (?, ?, ?, ?, ?, ?, ?)',
                     ['auto-released-stop', 'strategy_a', CONID, 'PROTECTIVE', 'RESOLVED',
                      json.dumps(dict(bar_ts=timestamp_text(TS), order_ids=[77], operator_resolved=True,
                                      operator_released_order_ids=[77], operator_stated_fill=0.0)),
                      time.time()])
    sdk.active_stops[77] = dict(order_ref='strategy_b', con_id=CONID, quantity=40.0, aux_price=92.0)
    row, = executor._execution_snapshot()['orders']
    assert (row['orderId'], row['orderRef'], row['status']) == (77, 'strategy_b', 'Submitted')

    assert executor._released_order_ids('strategy_a', CONID) == {77}
    assert executor._unreleased([row], 'strategy_a', CONID) == []
    assert executor._released_order_ids('strategy_b', CONID) == set()
    assert executor._released_order_ids('strategy_a', CONID + 1) == set(), "nor to A's holding of another instrument"
    assert executor._unreleased([row], 'strategy_b', CONID) == [row]
    assert executor._own_live_protectives(sdk, 'strategy_b', CONID) == [77]


# -- 6. a released stop is not adopted again ---------------------------------

ANOTHER_WORKFLOW = 'protective:placed-by-another-workflow'      # the id that workflow's ORDER carries


def _open_under_a_stop_of_another_workflow(tmp_path, monkeypatch):
    """Session one, up to the adoption: the strategy holds 40 and its stop was
    placed by another authorized workflow, under the strategy's name."""
    first = native_stack(tmp_path, monkeypatch, held=MANUAL)
    first.executor._process_signal(first.work(quantity=QUANTITY))
    opening, = first.server.placed
    first.fill(opening)
    first.executor._snapshot_cache = None
    first.executor._reconcile_intents(first.owner, first.contract.conId)
    placed = asyncio.run(first.api.place_standalone_order(
        first.contract, 'SELL', QUANTITY, 'STP', aux_price=9.2, order_ref=first.owner,
        client_intent_id=ANOTHER_WORKFLOW))
    assert placed.is_success(), placed.error
    return first, first.server.placed[-1]


def test_a_released_stop_that_was_an_adopted_one_is_not_adopted_again(tmp_path, monkeypatch, clock):
    """The holding's stop was placed by another authorized workflow under the
    strategy's name and ADOPTED by the executor while the trader could not
    read when that order was created - so its ownership proof was still owed
    (UNKNOWN, attribution unresolved). It ended while the services were down
    and was released (nothing stated as filled). When the proof becomes
    readable, the adoption pass must not take the released row up again: it
    set the RESOLVED intent back to WORKING, and a holding with a WORKING
    protective intent gets no new stop."""
    first, old_stop = _open_under_a_stop_of_another_workflow(tmp_path, monkeypatch)

    def unreadable(*args, **kwargs):
        raise OSError('creation provenance temporarily unavailable')

    monkeypatch.setattr(first.server.server_order_journal(), 'get_many', unreadable)
    first.executor.manage_positions()
    adopted, = first.executor.intents.all(kind='PROTECTIVE', active=True)
    assert adopted['status'] == 'UNKNOWN' and adopted['payload']['adopted'] is True
    assert adopted['payload']['attribution_unresolved'] is True
    first.stop()

    second = phantom._restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        with monkeypatch.context() as outage:
            outage.setattr(second.server.server_order_journal(), 'get_many', unreadable)
            second.executor.manage_positions()
            answer = phantom._both_acts(second, 0)
        # The trader can read creation provenance again: the journal row now
        # proves that the released stop was this holding's.
        for _ in range(3):
            second.executor.manage_positions()
        stops = [(intent['intent_id'] == adopted['intent_id'], intent['status'], intent['payload'].get('order_ids'))
                 for intent in second.executor.intents.all(kind='PROTECTIVE')]
        placed_now = phantom._orders(second)
        new_stop, = second.server.placed
        believed = second.executor._own_live_protectives(second.sdk, second.owner, second.contract.conId)
    finally:
        second.stop()
    assert answer['intent_id'] == adopted['intent_id']
    assert answer['released_order_ids'] == [old_stop.order.orderId]
    assert stops == [(True, 'RESOLVED', [old_stop.order.orderId]),
                     (False, 'WORKING', [new_stop.order.orderId])], stops
    assert placed_now == [('STP', 'SELL', 40.0, 'Submitted')] and believed == [new_stop.order.orderId]


# -- 7. a refused release changes nothing; an accepted one books once -------

def _restart_after_a_booked_part_fill(tmp_path, monkeypatch, *, sold_while_down):
    """Session one: the strategy's stop sold 10 of its 40 and that fill is in
    the holding (30). The services stop; the stop sells ``sold_while_down``
    more and ends; both restart."""
    first = native_stack(tmp_path, monkeypatch, held=MANUAL)
    first.executor._process_signal(first.work(quantity=QUANTITY))
    opening, = first.server.placed
    first.fill(opening)
    first.executor.manage_positions()
    _opening, stop = first.server.placed
    first.fill(stop, 10, status='Submitted')
    first.executor.manage_positions()
    assert first.executor.state.open_position(first.owner, first.contract.conId)['quantity'] == 30
    first.stop()
    second = phantom._restart(tmp_path, monkeypatch, broker_holds=MANUAL + 30 - sold_while_down)
    second.executor.manage_positions()
    assert [answer.get('settled') for answer in phantom._settle(second)] == [True]
    return second


def test_a_fill_that_is_not_a_whole_number_is_booked_once_on_top_of_a_booked_part_fill(
        tmp_path, monkeypatch, clock):
    """`--stop-filled 0.1` after a booked part fill of 10. In floats
    (10 + 0.1) - 10 is 0.09999999999999964: the release booked that, compared
    it with 0.1, answered "the intent is left as it was" - and the holding was
    29.9, then 29.8 and 29.7 at each retry of an act that never succeeded."""
    second = _restart_after_a_booked_part_fill(tmp_path, monkeypatch, sold_while_down=0.1)
    try:
        intent_id = phantom._stop_intent(second)['intent_id']
        answer = phantom._release(second, 0.1)
        after = _holding(second)['quantity']
        with pytest.raises(AutoExecutionError, match='is already RESOLVED'):
            _resolve(second, intent_id, 0.1)
        again = _holding(second)['quantity']
        status, payload = _saved(second, intent_id)
        carried = _checkpoint(second, intent_id)
    finally:
        second.stop()
    assert answer['status'] == 'RESOLVED' and answer['stated_fill'] == 0.1
    assert after == pytest.approx(29.9, abs=1e-9) and again == after, 'booked once'
    assert status == 'RESOLVED' and payload['operator_stated_fill'] == 0.1
    assert carried == pytest.approx(10.1, abs=1e-9)


def test_a_stated_fill_too_small_to_be_booked_is_refused_before_anything_is_booked(
        tmp_path, monkeypatch, clock):
    """On top of the 10 the holding carries, 1e-20 of a share is no fill at
    all (10 + 1e-20 is 10). Refused, and decided before the booking."""
    second = _restart_after_a_booked_part_fill(tmp_path, monkeypatch, sold_while_down=0)
    try:
        intent_id = phantom._stop_intent(second)['intent_id']
        before = _saved(second, intent_id)
        booked = []
        real = second.executor.state.apply_fill
        second.executor.state.apply_fill = lambda *args, **kwargs: booked.append(args) or real(*args, **kwargs)
        with pytest.raises(AutoExecutionError) as refused:
            phantom._release(second, 1e-20)
        holding, carried, after = _holding(second), _checkpoint(second, intent_id), _saved(second, intent_id)
    finally:
        second.stop()
    assert 'too small to be booked' in str(refused.value) and 'Nothing was changed' in str(refused.value)
    assert booked == [], 'decided before the booking, not after it'
    assert holding['quantity'] == 30 and carried == 10 and after == before


def test_a_booking_that_is_not_the_one_decided_is_never_reported_as_nothing_changed(
        tmp_path, monkeypatch, clock):
    """What is booked is decided before the booking. Should the store then
    book something else (the holding's row replaced under the act - it cannot
    happen with one executor per database), the act is not completed and does
    not say that the intent is as it was: it says what was booked."""
    second = _restart_after_a_booked_part_fill(tmp_path, monkeypatch, sold_while_down=15)
    try:
        intent_id = phantom._stop_intent(second)['intent_id']
        second.executor.state.apply_fill = lambda *args, **kwargs: 0.0
        with pytest.raises(AutoExecutionError) as refused:
            phantom._release(second, 15)
        status, _payload = _saved(second, intent_id)
    finally:
        second.stop()
    said = str(refused.value)
    assert '15 share(s) were stated as filled' in said and '0 were booked' in said
    assert 'NOT resolved' in said and 'left as it was' not in said and 'Nothing was changed' not in said
    assert status == 'WORKING'


# -- 8. the two commands of the ERROR, each with the id it takes ------------

def test_the_error_names_the_executors_own_intent_for_a_stop_it_adopted(tmp_path, monkeypatch, clock, caplog):
    """The stop was placed by another workflow and adopted: the order carries
    that workflow's id, the executor's intent an ``adopt-...`` id of its own.
    Each command is printed with the id it is accepted under - and is."""
    first, old_stop = _open_under_a_stop_of_another_workflow(tmp_path, monkeypatch)
    first.executor.manage_positions()
    adopted, = first.executor.intents.all(kind='PROTECTIVE', active=True)
    assert adopted['payload']['adopted'] is True and adopted['intent_id'].startswith('adopt-')
    first.stop()
    second = phantom._restart(tmp_path, monkeypatch, broker_holds=MANUAL + QUANTITY)
    try:
        with caplog.at_level(logging.ERROR):
            second.executor.manage_positions()
        said = phantom._errors(caplog)
        with pytest.raises(AutoExecutionError, match='is unknown to this executor'):
            _resolve(second, ANOTHER_WORKFLOW, 0)
        settled = asyncio.run(second.server.settle_order_reservation(
            ANOTHER_WORKFLOW, old_stop.order.clientId, old_stop.order.orderId, REASON))
        answer = _resolve(second, adopted['intent_id'], 0)
    finally:
        second.stop()
    assert len(said) == 1, said
    assert (f'`mmr reservations settle {ANOTHER_WORKFLOW} {old_stop.order.clientId} {old_stop.order.orderId} '
            f'--reason "..." --attest`') in said[0]
    assert (f"`mmr strategies resolve-intent {adopted['intent_id']} --reason \"...\" --attest "
            f'--stop-filled QTY`') in said[0]
    assert settled.get('settled') is True
    assert answer['status'] == 'RESOLVED' and answer['released_order_ids'] == [old_stop.order.orderId]
