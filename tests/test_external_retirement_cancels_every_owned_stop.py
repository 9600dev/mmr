"""Retiring a holding as closed externally, the executor cancels every stop it owns and waits for each.

Owner decision 20 (2026-12-13), second half: "the executor cancels every stop
it owns for the instrument when it retires a holding as closed externally and
waits for each cancel" (BUG-16, routes a and b, and the adoption that follows).

Before it, ``AutoExecutor._reconcile_once`` cancelled the stop the holding
TRACKS and nothing else. A stop whose placement reply was lost, or the second
of two stops, stayed working with no position behind it - a GTC SELL that
sells short when it triggers - and the next entry adopted it as its protection
at the old price.

A real AutoExecutor over the model broker of tests/executor_model_broker.py.
Every number here is invented.

THE RULES (fix unit D48)
  1. Before a holding is recorded CLOSED_EXTERNALLY by the reconcile, every stop
     the executor owns for the (strategy, instrument) is asked to cancel: the
     tracked one, every working stop of the trader's snapshot that is the
     strategy's own, every order of the pair's active PROTECTIVE intents.
  2. The holding is retired only when a complete snapshot shows none of them
     working and no PROTECTIVE intent of the pair is still active; otherwise it
     stays OPEN and the next management pass asks again.
  3. While that lasts it is said once, at WARNING, with the orders and the
     operator's way out.
  4. The close path's retirement (_advance_close) is as it was.

and what the change must NOT do: cancel a stop another client placed under the
strategy's name (owner decision 12), cancel anything inside the grace after an
opening fill (the 2026-12-09 incident), list stops from an incomplete order
snapshot, or touch the holding's resting CLOSE order (not covered by the
answer: 'decision needed: 20').

NOT BUILT, AND WHY (review of 2026-12-15): the brief's rule 3 also names "the
snapshot is incomplete" as a reason to keep the holding OPEN. The owner's
sentence is "waits for each cancel", and with the account-wide ORDER read
incomplete no cancel is outstanding: the tracked stop's cancel is confirmed
(its own read is scoped and complete) or there is none. A holding kept OPEN
over nothing is not harmless - shares of the instrument that reach the account
meanwhile are taken for its own (tests/test_d48_exits_reach_the_broker.py
holds the two measured cases) - so in that state the answer is what it was
before the decision: the tracked stop's cancel decides, no other stop is listed
or asked from that read, the holding is retired, and what could not be shown is
said once at WARNING. A stop left working there is BUG-16 as it was
('decision needed: 20 (the order read is incomplete when a holding is found
absent)').
"""
import logging

import pytest

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness

OWNER = 'orb_alpha'
HOUR = 3600
STOP_AT = 92.0          # 8% under the model's 100.00


@pytest.fixture
def harness():
    with ExecutorHarness(quiet=False) as built:
        yield built


def _statuses(harness):
    return [row[2] for row in harness.rows() if (row[0], row[1]) == (OWNER, ALPHA.conid)]


def _own_sells(harness):
    return harness.broker.working(owner=OWNER, conid=ALPHA.conid, action='SELL')


#: The WARNING of a retirement made on an order read that could not list the strategy's stops.
UNLISTED = 'is retired as closed externally, while'


def _warnings(caplog, what='NOT retired as closed externally'):
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.WARNING and what in record.getMessage()]


def _open(harness, quantity=140):
    harness.buy(OWNER, ALPHA.conid, quantity)
    held = harness.holding(OWNER, ALPHA.conid)
    assert held is not None and held['quantity'] == quantity
    return held


# -- the four ways a holding comes to own its stops --------------------------

def _tracked_only(harness):
    _open(harness)
    stop, = harness.broker.working_stops(OWNER, ALPHA.conid)
    assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] == stop['orderId']
    return [stop['orderId']], stop['orderId']


def _tracked_and_untracked(harness):
    """The tracked stop, and a second one placed in the strategy's name by the trader's own
    client (a resize, a `protect`) that no management pass has looked at yet."""
    ids, tracked = _tracked_only(harness)
    return ids + [harness.broker.stop_placed_elsewhere(OWNER, ALPHA.conid, 140, STOP_AT)], tracked


def _lost_reply(harness):
    """The stop is working; its placement reply never arrived, so the holding tracks none."""
    harness.broker.faults['protective'] = 'lose_reply'
    _open(harness)
    stop, = harness.broker.working_stops(OWNER, ALPHA.conid)
    assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] is None
    return [stop['orderId']], None


def _two_halves(harness):
    """Another authorised workflow replaced the stop with two halves; the holding tracks one."""
    broker = harness.broker
    _open(harness)
    original, = broker.working_stops(OWNER, ALPHA.conid)
    broker.broker_cancels(original['orderId'])
    halves = [broker.stop_placed_elsewhere(OWNER, ALPHA.conid, 70, STOP_AT) for _ in range(2)]
    harness.manage()
    tracked = harness.holding(OWNER, ALPHA.conid)['protective_order_id']
    assert tracked in halves
    return halves, tracked


STOPS = {'tracked only': _tracked_only, 'tracked and untracked': _tracked_and_untracked,
         'lost reply': _lost_reply, 'two': _two_halves}


def _orders_incomplete(broker):
    """The trader's account-wide read says its ORDER list is incomplete while its position
    list is complete; a read scoped to one order is complete (as the real trader answers).
    Returns what makes the account-wide read complete again."""
    answer = broker.execution_snapshot

    def incomplete(intent_id='', order_ids=None):
        reply = answer(intent_id=intent_id, order_ids=order_ids)
        if not intent_id and not order_ids:
            reply.update(complete=False, orders_complete=False)
            assert reply['positions_complete'] is True
        return reply

    broker.execution_snapshot = incomplete
    return lambda: broker.__dict__.pop('execution_snapshot')


def _sold_elsewhere(harness, after=HOUR):
    harness.broker.hold_manual(BRAVO.conid, 5)      # the account holds something else: the book is not empty
    harness.clock.advance(after)
    harness.broker.external_flatten(ALPHA.conid)


# ---------------------------------------------------------------------------
# The table: stops x cancel x snapshot.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('snapshot', ['complete', 'orders incomplete', 'positions incomplete'])
@pytest.mark.parametrize('cancel', ['confirmed', 'pending', 'refused'])
@pytest.mark.parametrize('stops', list(STOPS))
def test_a_holding_is_retired_only_once_every_stop_it_owns_is_seen_ended(harness, caplog, stops, cancel, snapshot):
    broker = harness.broker
    ids, tracked = STOPS[stops](harness)
    _sold_elsewhere(harness)
    before = {oid: broker.orders[oid]['status'] for oid in ids}
    assert set(before.values()) == {'Submitted'}, 'premise: nobody cancelled a stop when the position was sold'
    if cancel != 'confirmed':
        broker.faults['cancel'] = 'refuse' if cancel == 'refused' else 'pending'    # the first cancel asked
    heal = lambda: None                                                               # noqa: E731
    if snapshot == 'orders incomplete':
        heal = _orders_incomplete(broker)
    elif snapshot == 'positions incomplete':
        broker.snapshot_fault = 'positions_incomplete'

        def heal():
            broker.snapshot_fault = None

    with caplog.at_level('WARNING', logger='auto_executor'):
        harness.manage()

    asked = list(broker.cancel_calls)
    # The order read incomplete: the holding waits only for the cancel of the stop it TRACKS,
    # as it always did. The stops that could not be listed are left as they were before the
    # decision - working ('decision needed: 20').
    waits_as_before = snapshot == 'orders incomplete' and tracked is not None and cancel != 'confirmed'
    left_as_before = ([oid for oid in ids if oid != tracked]
                      if snapshot == 'orders incomplete' and not waits_as_before else [])
    if snapshot == 'positions incomplete':
        # No evidence that the position is gone: nothing is cancelled, nothing retired.
        assert asked == [] and _statuses(harness) == ['OPEN']
        assert {oid: broker.orders[oid]['status'] for oid in ids} == before
        assert harness.retirements == []
    elif snapshot == 'orders incomplete':
        # The tracked stop is asked, as it always was; the others cannot be LISTED, so none of
        # them is asked. No cancel is outstanding but the tracked one's: the holding is retired
        # as soon as that is confirmed (at once when it tracks none), exactly as before the
        # decision, and what the read could not show is said once.
        assert asked == ([tracked] if tracked else [])
        assert all(broker.orders[oid]['status'] == 'Submitted' for oid in ids if oid != tracked)
        if waits_as_before:
            assert broker.orders[tracked]['status'] == ('PendingCancel' if cancel == 'pending' else 'Submitted')
            assert _statuses(harness) == ['OPEN'] and harness.retirements == []
            said, = _warnings(caplog)
            assert str(tracked) in said and _warnings(caplog, UNLISTED) == []
        else:
            assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and harness.holding(OWNER, ALPHA.conid) is None
            said, = _warnings(caplog, UNLISTED)
            assert 'could not be listed' in said and 'none of them was asked to cancel' in said
            assert 'mmr orders' in said and 'mmr cancel' in said
            assert _warnings(caplog) == [], 'nothing is waited for: no cancel is outstanding'
    elif cancel == 'confirmed':
        assert sorted(asked) == sorted(ids), 'every stop the executor owns is asked to cancel, each once'
        assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and harness.holding(OWNER, ALPHA.conid) is None
        assert _own_sells(harness) == [], 'a GTC stop was left working with no position behind it'
        assert _warnings(caplog) == []
    else:
        # One cancel is not confirmed: every stop was still asked, each once, the holding is
        # NOT retired, and that is said once with the order it waits on.
        assert sorted(asked) == sorted(ids)
        faulted = asked[0]
        assert broker.orders[faulted]['status'] == ('PendingCancel' if cancel == 'pending' else 'Submitted')
        assert all(broker.orders[oid]['status'] == 'Cancelled' for oid in ids if oid != faulted)
        assert _statuses(harness) == ['OPEN'] and harness.retirements == []
        said, = _warnings(caplog)
        assert str(faulted) in said and 'mmr cancel' in said and 'resolve-intent' in said

    # ...and whatever stood in the way ends: the next passes finish it, and say nothing twice.
    heal()
    broker.faults.clear()
    for oid in ids:
        broker.confirm_cancel(oid)
    with caplog.at_level('WARNING', logger='auto_executor'):
        harness.manage()
        harness.manage()

    assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and harness.holding(OWNER, ALPHA.conid) is None
    assert sorted(row['orderId'] for row in _own_sells(harness)) == sorted(left_as_before), (
        'after a retirement on a complete order read no stop the executor owns for the pair is working')
    assert all(broker.orders[oid]['status'] == 'Cancelled' for oid in ids if oid not in left_as_before)
    assert len(_warnings(caplog)) <= 1, 'said once per holding and cause, not once per pass'
    assert len(_warnings(caplog, UNLISTED)) == (1 if snapshot == 'orders incomplete' and not waits_as_before else 0)
    assert broker.position(BRAVO.conid) == 5 and broker.violations == []


def test_an_order_read_that_turns_incomplete_after_the_cancels_does_not_keep_the_holding_open(harness, caplog):
    """Every stop was listed on a complete read, asked to cancel and each cancel confirmed; the
    read taken afterwards is incomplete. Nothing the executor asked for is outstanding, so there
    is nothing to wait for: the holding is retired, and that the second look could not be taken
    is said once."""
    broker = harness.broker
    ids, tracked = _tracked_and_untracked(harness)
    untracked, = [oid for oid in ids if oid != tracked]
    _sold_elsewhere(harness)
    cancel = broker.cancel

    def the_read_fails_after_the_last_cancel(asked):
        reply = cancel(asked)
        if int(asked) == untracked:
            _orders_incomplete(broker)
        return reply

    broker.cancel = the_read_fails_after_the_last_cancel

    with caplog.at_level('WARNING', logger='auto_executor'):
        harness.manage()
        harness.manage()

    assert broker.cancel_calls == [tracked, untracked]
    assert all(broker.orders[oid]['status'] == 'Cancelled' for oid in ids) and _own_sells(harness) == []
    assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and _warnings(caplog) == []
    said, = _warnings(caplog, UNLISTED)
    assert 'each cancel confirmed' in said and str(untracked) in said


@pytest.mark.parametrize('fails_after', ['the tracked cancel', 'the last cancel'])
def test_an_order_list_that_cannot_be_read_at_all_does_not_keep_the_holding_open(harness, caplog, fails_after):
    """The trader stops answering the account-wide read right after a cancel was confirmed (the
    confirmation itself is a read scoped to that order). An order list that cannot be read is an
    incomplete one: no cancel is outstanding, so the holding is retired in that pass, as it was
    before the decision, and not kept OPEN until the trader answers again."""
    broker = harness.broker
    ids, tracked = _tracked_and_untracked(harness)
    untracked, = [oid for oid in ids if oid != tracked]
    _sold_elsewhere(harness)
    cancel, answer = broker.cancel, broker.execution_snapshot
    after = tracked if fails_after == 'the tracked cancel' else untracked

    def then_the_trader_stops_answering(asked):
        reply = cancel(asked)
        if int(asked) == after:
            def unreadable(intent_id='', order_ids=None):
                if not intent_id and not order_ids:
                    raise ConnectionError('trader service did not answer')
                return answer(intent_id=intent_id, order_ids=order_ids)
            broker.execution_snapshot = unreadable
        return reply

    broker.cancel = then_the_trader_stops_answering

    with caplog.at_level('WARNING', logger='auto_executor'):
        harness.manage()

    assert broker.cancel_calls == ([tracked] if after == tracked else [tracked, untracked])
    assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and harness.holding(OWNER, ALPHA.conid) is None
    assert broker.orders[untracked]['status'] == ('Submitted' if after == tracked else 'Cancelled')
    assert len(_warnings(caplog, UNLISTED)) == 1 and _warnings(caplog) == []


# ---------------------------------------------------------------------------
# Rule 1's third set: a stop known only by the number its PROTECTIVE intent carries.
# ---------------------------------------------------------------------------

def test_a_stop_only_its_protective_intent_names_is_asked_to_cancel_and_the_holding_retired_once_it_ended(harness):
    """The placement reply was lost (the holding tracks no stop) and the trader's tracker cannot
    say how much of the order has filled, so its row in the account-wide list reads 'Unknown' -
    not a working status, not listed as one of the strategy's working stops. The stop is still
    at the broker. The executor's active PROTECTIVE intent carries its number: it is asked to
    cancel by that, the holding waits while the trader cannot say that it ended, and is retired
    when it can."""
    broker = harness.broker
    (stop,), tracked = _lost_reply(harness)
    assert tracked is None
    broker.lose_track_of_fills(stop)
    _sold_elsewhere(harness)

    harness.manage()

    attempt, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='PROTECTIVE', active=True)
    assert attempt['payload']['order_ids'] == [stop]
    assert broker.cancel_calls == [stop], 'the stop its PROTECTIVE intent carries by number is asked to cancel'
    assert broker.orders[stop]['brokerStatus'] == 'Cancelled'
    assert _statuses(harness) == ['OPEN'], 'the trader cannot say yet that the order ended'

    broker.orders[stop]['fillQuantityKnown'] = True     # the tracker has the order's outcome again
    harness.manage()

    assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and harness.holding(OWNER, ALPHA.conid) is None
    assert harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='PROTECTIVE', active=True) == []
    assert _own_sells(harness) == [] and broker.violations == []


# ---------------------------------------------------------------------------
# Rule 3: a stop that exists only as a journal row with no order number.
# ---------------------------------------------------------------------------

def test_a_stop_attempt_with_no_order_number_keeps_the_holding_open_until_the_operator_releases_it(harness, caplog):
    """The placement reply was lost and the trader never reports the order: the executor has a
    PROTECTIVE intent with no order number. A stop may be working that cannot be cancelled by
    number, so the holding is not retired over it; the line names the intent and the command
    that releases it, and the release is what retires the holding."""
    broker = harness.broker
    _lost_reply(harness)
    lost, = broker.working_stops(OWNER, ALPHA.conid)
    del broker.orders[lost['orderId']]              # the trader does not report it (any more)
    _sold_elsewhere(harness)

    with caplog.at_level('WARNING', logger='auto_executor'):
        for _ in range(3):
            harness.manage()

    attempt, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='PROTECTIVE', active=True)
    assert not attempt['payload'].get('order_ids')
    assert _statuses(harness) == ['OPEN'] and harness.retirements == [] and broker.cancel_calls == []
    said, = _warnings(caplog)
    assert attempt['intent_id'] in said and 'has no order number on record' in said
    assert f"mmr strategies resolve-intent {attempt['intent_id']}" in said and '--attest' in said

    harness.executor.intents.update(attempt, status='RESOLVED')     # what `resolve-intent --attest` records
    harness.manage()

    assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and harness.holding(OWNER, ALPHA.conid) is None


# ---------------------------------------------------------------------------
# What the change must not do.
# ---------------------------------------------------------------------------

def test_a_stop_another_client_placed_under_the_strategys_name_is_not_cancelled(harness, caplog):
    """Owner decision 12: an order this client did not place is never cancelled. The trader's
    snapshot states its client id; a stop under the strategy's name with another client's id is
    not the executor's - it stays, and the holding is retired without waiting for it."""
    broker = harness.broker
    ids, tracked = _tracked_only(harness)
    foreign = broker.stop_placed_elsewhere(OWNER, ALPHA.conid, 140, STOP_AT)
    broker.orders[foreign]['clientId'] = broker.CLIENT_ID + 4
    answer = broker.execution_snapshot

    def states_its_client(intent_id='', order_ids=None):
        return dict(answer(intent_id=intent_id, order_ids=order_ids), client_id=broker.CLIENT_ID)

    broker.execution_snapshot = states_its_client
    _sold_elsewhere(harness)

    with caplog.at_level('WARNING', logger='auto_executor'):
        harness.manage()
        harness.manage()

    assert broker.cancel_calls == [tracked], 'only the stop this client placed is cancelled'
    assert broker.orders[foreign]['status'] == 'Submitted'
    assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and _warnings(caplog) == []


@pytest.mark.parametrize('stops', ['tracked and untracked', 'lost reply'])
def test_nothing_is_cancelled_while_the_position_report_may_be_trailing_its_fill(harness, stops):
    """The broker reports an execution before the position it creates (2026-12-09, BHP): a
    complete read that does not list the instrument seconds after the opening fill is not
    evidence, so no stop - tracked or not - is cancelled on it and the holding is kept."""
    broker = harness.broker
    ids, _tracked = STOPS[stops](harness)
    _sold_elsewhere(harness, after=5)               # absent from a complete read, 5 s after the fill

    harness.manage()
    harness.clock.advance(40)
    harness.manage()

    assert broker.cancel_calls == [] and _statuses(harness) == ['OPEN'] and harness.retirements == []
    assert all(broker.orders[oid]['status'] == 'Submitted' for oid in ids)

    harness.clock.advance(HOUR)                     # the same read an hour on IS evidence
    harness.manage()

    assert sorted(broker.cancel_calls) == sorted(ids) and _statuses(harness) == ['CLOSED_EXTERNALLY']
    assert _own_sells(harness) == []


def test_the_holdings_resting_close_order_is_not_cancelled_by_the_retirement(harness):
    """Not covered by the owner's answer ("every stop it owns"): the holding's own resting CLOSE
    order is left as it is, exactly as before ('decision needed: 20'; the consequence is pinned
    as strict xfails in tests/test_executor_holding_scenarios.py)."""
    broker = harness.broker
    _open(harness)
    harness.clock.advance(60)
    broker.fill_next = 0                            # accepted, not executed
    harness.sell(OWNER, ALPHA.conid)
    broker.fill_next = None
    resting, = broker.working_closes(OWNER, ALPHA.conid)
    cancels = list(broker.cancel_calls)
    _sold_elsewhere(harness)

    for _ in range(3):
        harness.manage()

    assert _statuses(harness) == ['CLOSED_EXTERNALLY']
    assert broker.cancel_calls == cancels and resting['status'] == 'Submitted'


def test_the_close_paths_retirement_is_as_it_was(harness):
    """Rule 4: a SELL signal for a holding that was sold elsewhere retires it on the close path,
    which already cancelled every own stop before it asked - two stops here, both cancelled."""
    broker = harness.broker
    ids, _tracked = _two_halves(harness)
    _sold_elsewhere(harness)

    harness.sell(OWNER, ALPHA.conid)

    assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and sorted(broker.cancel_calls) == sorted(ids)
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == []
    close, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert close['status'] == 'RESOLVED' and close['payload']['never_submitted'] is True
