"""Exits while the broker lists an order the tracker cannot read: what reaches the broker.

Owner decision 17b: "a replay that skipped an order is incomplete". A replay
in which the order tracker refused an observation is no longer acknowledged
(``OrderLifecycleTracker.mark_replay_complete``), whatever the journal wrote
after it; and once two replays in a row have ended that way on one connection,
``Trader.execution_snapshot`` leaves the replay to the 30 s retry. This file is
the differential of exits for that change: the same scenarios run on the tree
before it and on the tree with it, and what each sends is written down here.

Two states.

* A - the unreadable order is listed BEFORE a readable one (the session's own
  working stop). The old tree acknowledged that replay as soon as the stop had
  been journaled: tracker healthy, the unreadable order in no row. The new
  tree does not: ``replay_required`` stays True.
* B - the unreadable order is the only one listed. Neither tree acknowledges;
  the old one replays on every snapshot, the new one after its second refused
  replay leaves it to the retry.

What must be equal on both trees, and is (scenarios 1-5, in both states): an
exit that meets no unconfirmed reservation is placed as asked - whole, once -
and nothing is cancelled that was not cancelled before.

What differs, with the sentence that accepts it:

* 5 - the snapshot the executor reads says ``journal_healthy`` False in state
  A where the old tree said True (nothing in MMR reads that key to decide an
  order), and in state B starts no replay where the old tree started one. "a
  replay that skipped an order is incomplete"; the second is rule 4 of the
  unit, which no sentence of the answer states (plan, section 7.A item 20).
* 6 - an exit behind a reservation that only its ABSENCE at the broker would
  release stays deferred in state A, and the operator's settlement is refused
  ("broker view incomplete"), where the old tree released the claim and sent.
  "a replay that skipped an order is incomplete" / question 21 (ii): "Enforce
  three written evidence rules although an exit may then wait". Once a replay
  has read every order the operator's release works and the exit goes out
  whole.
* 7 - when a LASTING state B ends because the broker corrects the order, the
  first complete replay is the retry's, up to 30 s later, where the old
  tree's was the next snapshot's. Question 21 (ii), "although an exit may
  then wait"; the bound itself is section 7.A item 20. (Where the order
  leaves the list instead, the old tree did not complete at its next
  snapshot either.)

Nothing is cancelled, shrunk or resized on either tree.

Everything below ib_async is ``tests/reconnect_harness.py``: "sent" means a
PlaceOrderRequest frame its gateway decoded. Set ``MMR_D02_EXITS_OUT`` to a
path to have every scenario's record written there as JSON (that is how the two
trees were compared).
"""
import json
import os

import pytest
from ib_async.order import Order, OrderStatus, Trade

from reconnect_harness import ACCOUNT, CLIENT_ID, LinkWorld, stock

AAPL = stock(265598, 'AAPL')                                    # long 100, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # short 40, AUD
MSFT = stock(272093, 'MSFT')                                    # not held: the order nobody can read
MARKET = {'order_type': 'MARKET'}
STATES = ['A: listed before a readable order', 'B: the only order listed']
_RECORDS: dict = {}


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch, order_path=True)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    world.gateway.acknowledge_orders = True
    world.start()
    yield world
    world.close()


def _record(name: str, record: dict) -> dict:
    """Keep a scenario's record (and write all of them where asked)."""
    _RECORDS[name] = record
    path = os.environ.get('MMR_D02_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


def _exit(world, contract, action, quantity, intent, **kwargs):
    return world.run(world.trader.place_expressive_order(contract, action, quantity, MARKET,
                                                         client_intent_id=intent, **kwargs))


def _sent(world) -> list:
    """Every order frame the gateway received: [action, quantity, type, intent]."""
    return [[frame['action'], float(frame['totalQuantity']), frame['orderType'],
             frame['orderRef'].rpartition('|mmr:')[2]]
            for session in world.gateway.sessions for frame in session.asked('placeOrder')]


def _cancels(world) -> list:
    return [order_id for session in world.gateway.sessions for order_id in session.asked('cancelOrder')]


def _answer(result) -> list:
    """The class of a reply: success, and the first word of a refusal."""
    return [result.is_success(), (result.error or '').split(':')[0].split(' ')[0] if not result.is_success() else '']


def _history_requests(world) -> int:
    return len(world.gateway.session.asked('completedOrders'))


def _the_order_nobody_can_read() -> Trade:
    """Another client's working order as the session holds it after the
    broker reported it under two different permanent ids: the tracker refuses
    to guess which order it is."""
    return Trade(MSFT, Order(orderId=17, clientId=9, permId=1717, account=ACCOUNT, action='BUY',
                             totalQuantity=5, orderType='LMT', lmtPrice=1.0, orderRef='desk'),
                 OrderStatus(orderId=17, clientId=9, permId=2727, status='Submitted'))


def _into_the_state(world, state: str, snapshots: int = 2) -> Trade:
    """The broker lists an order the tracker cannot read - first in its list -
    and the trader has replayed ``snapshots`` times since it first heard of it
    (each snapshot replays for as long as its tree lets it)."""
    world.settle()
    assert world.trader._history_replayed() and world.trader.order_tracker.health['healthy'], 'control: clean'
    if state.startswith('A'):
        stop = world.run(world.trader.place_standalone_order(
            AAPL, 'SELL', 100, 'STP', aux_price=140.0, order_ref='orb', client_intent_id='protective-stop'))
        assert stop.is_success(), stop.error
        world.settle()
    unreadable = _the_order_nobody_can_read()
    trades = world.ib.wrapper.trades
    listed = dict(trades)
    trades.clear()
    trades[(9, 17)] = unreadable
    trades.update(listed)
    assert world.ib.trades()[0] is unreadable and len(world.ib.trades()) == (2 if state.startswith('A') else 1)
    world.trader.order_tracker.on_trade(unreadable)        # as the orderStatusEvent hands it over
    assert world.trader.order_tracker.health['replay_required'] is True, 'control: the tracker owes a replay'
    for _ in range(snapshots):
        world.run(world.trader.execution_snapshot())
        world.settle()
    return unreadable


def _the_order_leaves_the_brokers_list(world, unreadable) -> None:
    world.ib.wrapper.trades.pop((9, 17))
    assert unreadable not in world.ib.trades()


def _health(world) -> list:
    health = world.trader.order_tracker.health
    return [health['healthy'], health['replay_required']]


# --------------------------------------------------------------------------------------------
# 1-5: exits that meet no unconfirmed reservation. What is sent is equal on both trees.
# --------------------------------------------------------------------------------------------
@pytest.mark.parametrize('state', STATES)
def test_1_a_plain_close_is_sent_whole(world, state):
    _into_the_state(world, state)
    covered = _exit(world, BHP, 'BUY', 40, 'cover-short')
    record = _record(f'1 plain close ({state[0]})', {
        'answers': [_answer(covered)], 'sent': _sent(world), 'cancels': _cancels(world), 'health': _health(world)})
    stop = [['SELL', 100.0, 'STP', 'protective-stop']] if state.startswith('A') else []
    assert record['answers'] == [[True, '']] and record['cancels'] == []
    assert record['sent'] == stop + [['BUY', 40.0, 'MKT', 'cover-short']]
    assert record['health'] == [False, True], 'the old tree in state A: [True, False] - the replay was acknowledged'


@pytest.mark.parametrize('state', STATES)
def test_2_a_partial_close_is_sent_at_the_size_asked(world, state):
    _into_the_state(world, state)
    trimmed = _exit(world, BHP, 'BUY', 15, 'trim-short')
    record = _record(f'2 partial close ({state[0]})', {
        'answers': [_answer(trimmed)], 'sent': _sent(world), 'cancels': _cancels(world)})
    assert record['answers'] == [[True, '']] and record['cancels'] == []
    assert record['sent'][-1] == ['BUY', 15.0, 'MKT', 'trim-short']
    assert len(record['sent']) == (2 if state.startswith('A') else 1)


def test_3_an_exit_beside_a_working_stop(world):
    """State A is the one with a working stop: the session's own, seen by the
    tracker, on the instrument that is closed. Both trees treat the close and
    the stop exactly alike."""
    _into_the_state(world, STATES[0])
    closed = _exit(world, AAPL, 'SELL', 100, 'close-beside-stop', algo_name='orb')
    world.settle()
    record = _record('3 exit beside a working stop (A)', {
        'answers': [_answer(closed)], 'sent': _sent(world), 'cancels': _cancels(world),
        'error': (closed.error or '')[:60]})
    assert record == _RECORD_3, record


# What both trees do in scenario 3 (compared through MMR_D02_EXITS_OUT).
_RECORD_3 = {'answers': [[True, '']], 'cancels': [11], 'error': '',
             'sent': [['SELL', 100.0, 'STP', 'protective-stop'], ['SELL', 100.0, 'MKT', 'close-beside-stop']]}


@pytest.mark.parametrize('state', STATES)
def test_4_the_reduction_half_of_a_position_crossing_order(world, state):
    """BUY 60 against 40 short: the reduction is an exit and is placed; the
    opening remainder is refused on both trees (this harness has no risk
    gate, and an open is refused without one)."""
    _into_the_state(world, state)
    crossed = _exit(world, BHP, 'BUY', 60, 'cross-short')
    record = _record(f'4 reduction half of a crossing order ({state[0]})', {
        'success': crossed.is_success(), 'sent': _sent(world), 'cancels': _cancels(world)})
    assert [frame[:3] for frame in record['sent']][-1] == ['BUY', 40.0, 'MKT'], 'the reduction, whole, once'
    assert len(record['sent']) == (2 if state.startswith('A') else 1) and record['cancels'] == []


@pytest.mark.parametrize('state', STATES)
def test_5_a_strategys_close(world, state):
    """As the executor sends it: a snapshot scoped to its intent, then the
    close under the strategy's name."""
    _into_the_state(world, state)
    asked = _history_requests(world)
    snapshot = world.run(world.trader.execution_snapshot(intent_id='orb:close:1'))
    replays = _history_requests(world) - asked
    closed = _exit(world, BHP, 'BUY', 40, 'orb:close:1', algo_name='orb')
    record = _record(f'5 strategy close ({state[0]})', {
        'answers': [_answer(closed)], 'sent': _sent(world), 'cancels': _cancels(world),
        'snapshot': [snapshot['complete'], snapshot['executions_complete'], snapshot['positions_complete'],
                     snapshot['orders_complete']],
        'journal_healthy': snapshot['journal_healthy'],
        'replays the snapshot started': replays})
    assert record['answers'] == [[True, '']] and record['cancels'] == []
    assert record['sent'][-1] == ['BUY', 40.0, 'MKT', 'orb:close:1']
    assert record['snapshot'] == [True, True, True, True], 'equal on both trees'
    # THE DIFFERENCES, neither of which decides an order:
    assert record['journal_healthy'] is False, 'the old tree in state A: True - it had acknowledged the replay'
    assert record['replays the snapshot started'] == 0, 'the old tree in state B: 1 - one on every snapshot'


# --------------------------------------------------------------------------------------------
# 6-7: the differences, each accepted by a sentence of decision 17b.
# --------------------------------------------------------------------------------------------
def _a_send_whose_outcome_is_unknown(world, contract, action, quantity, intent) -> int:
    """An exit whose send raised between its reservation and the wire. The
    socket stays up. Returns the order id it reserved: a claim no broker
    observation will ever settle."""
    client = world.trader.client
    real = client.subscribe_place_order

    async def no_receipt(contract, order):
        raise ConnectionError('simulated send outcome unavailable')

    client.subscribe_place_order = no_receipt
    try:
        cut = _exit(world, contract, action, quantity, intent)
    finally:
        client.subscribe_place_order = real
    assert not cut.is_success() and 'UNKNOWN' in cut.error, f'control: the send was cut ({cut.error})'
    row = world.trader.server_order_journal().get(intent)
    assert row['status'] == 'UNKNOWN' and len(row['orders']) == 1
    return row['orders'][0]['orderId']


def test_6_an_exit_behind_a_claim_only_absence_would_release_waits_for_a_replay_that_read_every_order(world):
    """THE DIFFERENCE. State A. Before: that replay was acknowledged, the
    broker's view counted as complete, the claim was released as a phantom
    after its 30 s and the exit was sent. Now nothing is released for absence
    while a replay has skipped an order - and once a replay has read every
    order the operator's release works and the exit goes out whole."""
    unreadable = _into_the_state(world, STATES[0], snapshots=1)
    sent_before = _sent(world)
    order_id = _a_send_whose_outcome_is_unknown(world, BHP, 'BUY', 40, 'exit-cut')
    assert _sent(world) == sent_before, 'control: nothing left the process'
    world.advance(45)                                       # older than the phantom rule's 30 s grace

    reserved = world.run(world.trader.unobserved_reduction_quantity(BHP, 'BUY'))
    waiting = _exit(world, BHP, 'BUY', 40, 'exit-behind-claim')
    refused = world.run(world.trader.settle_order_reservation('exit-cut', CLIENT_ID, order_id, 'nothing left'))
    record = _record('6 exit behind an absent claim (A)', {
        'reserved': reserved, 'answers': [_answer(waiting)], 'sent': _sent(world)[len(sent_before):],
        'cancels': _cancels(world), 'operator settle': [refused['settled'], refused.get('error', '')[:60]]})
    assert record['reserved'] == 40, 'the old tree: 0 - released for absence on a replay that had skipped an order'
    assert record['answers'] == [[False, 'DEFERRED']] and waiting.not_submitted is True
    assert record['sent'] == [] and record['cancels'] == [], 'the old tree: the exit was sent'
    assert record['operator settle'][0] is False and 'broker view incomplete' in refused['error']

    # never stranded: the order leaves the broker's list, a replay reads every order (the 30 s retry's),
    # the operator's release is accepted and the exit goes out whole
    _the_order_leaves_the_brokers_list(world, unreadable)
    world.advance(31)
    assert _health(world) == [True, False]
    settled = world.run(world.trader.settle_order_reservation('exit-cut', CLIENT_ID, order_id, 'nothing left'))
    assert settled['settled'] is True, settled
    after = _exit(world, BHP, 'BUY', 40, 'exit-after-settle')
    assert after.is_success(), after.error
    assert _sent(world)[len(sent_before):] == [['BUY', 40.0, 'MKT', 'exit-after-settle']]


@pytest.mark.parametrize('ends', ['the broker corrects the order', 'the order leaves the list'])
def test_7_when_a_lasting_state_ends_the_first_complete_replay_is_the_retrys(world, ends):
    """THE DIFFERENCE of rule 4. State B, two refused replays behind it.
    While it lasts a snapshot asks IB for no history (before: on every
    snapshot) and its answer is the same. When the state ends the next
    snapshot still does not replay; the retry, within 30 s, does.

    Before, that next snapshot replayed. Where the broker had corrected the
    order, its replay was complete at once - that wait, of up to 30 s, is the
    cost of the rule. Where the order had left the list it was NOT: with
    nothing in the answer to journal, the old tree went on owing a replay
    until something else was written (the other half of BUG-52), here the
    exit's own order.

    An exit sent in between is placed as on the old tree."""
    unreadable = _into_the_state(world, STATES[1])
    asked = _history_requests(world)
    lasting = world.run(world.trader.execution_snapshot())
    during = _history_requests(world) - asked

    if ends == 'the broker corrects the order':
        unreadable.orderStatus.permId = unreadable.order.permId
    else:
        _the_order_leaves_the_brokers_list(world, unreadable)
    asked = _history_requests(world)
    ended = world.run(world.trader.execution_snapshot())
    world.settle()
    at_once = _history_requests(world) - asked
    health_at_once = _health(world)
    closed = _exit(world, AAPL, 'SELL', 100, 'close-long')
    world.advance(31)
    record = _record(f'7 a lasting state ends: {ends} (B)', {
        'snapshot while it lasts': [lasting['complete'], lasting['executions_complete'], lasting['journal_healthy']],
        'replays that snapshot started': during,
        'snapshot after it ended': [ended['complete'], ended['executions_complete']],
        'replays that snapshot started after it ended': at_once, 'health after that snapshot': health_at_once,
        'answers': [_answer(closed)], 'sent': _sent(world), 'cancels': _cancels(world),
        'health 31 s later': _health(world)})
    assert record['snapshot while it lasts'] == [True, True, False], 'equal on both trees'
    assert record['snapshot after it ended'] == [True, True], 'equal on both trees'
    assert record['replays that snapshot started'] == 0, 'the old tree: 1'
    assert record['replays that snapshot started after it ended'] == 0, 'the old tree: 1'
    assert record['health after that snapshot'] == [False, True], (
        'the old tree: [True, False] where the broker corrected the order, [False, True] where it left the list')
    assert record['answers'] == [[True, '']] and record['sent'] == [['SELL', 100.0, 'MKT', 'close-long']]
    assert record['cancels'] == []
    assert record['health 31 s later'] == [True, False], 'the retry\'s replay read every order'
