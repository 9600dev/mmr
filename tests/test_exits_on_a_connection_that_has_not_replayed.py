"""Exits on a new connection that has not replayed yet: what reaches the broker.

Owner decision 17b: "replay is a fact of the CURRENT connection". Every
reconnect installs a fresh ``IB()``; from then until that connection's own
execution replay has completed, the trader no longer answers "history
replayed" on the strength of the connection before it
(``Trader._history_replayed``). This file is the differential of exits for
that change: the same scenarios run on the tree before it and on the tree with
it, and what each sends is written down here.

The window. The socket dropped; the reconnect's new connection is up - the API
answers, ib_async's start-up sync has read positions and open orders and is
waiting for its last answer - and ``setup_subscriptions`` has not run on it.
Orders can be placed in it. (While the socket is DOWN no order can leave on
either tree, and after the new connection's setup both trees have replayed on
it.)

What must be equal on both trees, and is (scenarios 1-5): an exit that meets no
unconfirmed reservation is placed as asked - whole, once, on the live
connection.

What differs, with the sentence that accepts it (scenarios 6-8):

* an exit behind a reservation that only its ABSENCE at the broker would
  release is deferred in the window, where the old tree released the claim on
  the old connection's replay and sent - "nothing is released for absence
  until that connection has replayed";
* the operator's `mmr reservations settle` is refused in the window ("broker
  view incomplete") and accepted after the replay - same sentence;
* the snapshot the executor reads before a close, a time exit or a stop repair
  replays on the new connection (and then says what it read), or says
  ``complete`` False where that replay gets no answer - "Enforce three written
  evidence rules although an exit may then wait".

Nothing is cancelled, shrunk or resized on either tree.

Everything below ib_async is ``tests/reconnect_harness.py``: "sent" means a
PlaceOrderRequest frame its gateway decoded. Set ``MMR_D01_EXITS_OUT`` to a
path to have every scenario's record written there as JSON (that is how the two
trees were compared).
"""
import json
import os

import pytest

from reconnect_harness import CLIENT_ID, LinkWorld, stock

AAPL = stock(265598, 'AAPL')                                    # long 100, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # short 40, AUD
MARKET = {'order_type': 'MARKET'}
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
    path = os.environ.get('MMR_D01_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


def _exit(world, contract, action, quantity, intent, **kwargs):
    return world.run(world.trader.place_expressive_order(contract, action, quantity, MARKET,
                                                         client_intent_id=intent, **kwargs))


def _sent(world) -> list:
    """Every order frame the gateway received: [connection, action, quantity, type, intent]."""
    return [[session.index, frame['action'], float(frame['totalQuantity']), frame['orderType'],
             frame['orderRef'].rpartition('|mmr:')[2]]
            for session in world.gateway.sessions for frame in session.asked('placeOrder')]


def _cancels(world) -> list:
    return [[session.index, order_id] for session in world.gateway.sessions
            for order_id in session.asked('cancelOrder')]


def _answer(result) -> list:
    """The class of a reply: success, and the first word of a refusal."""
    return [result.is_success(), (result.error or '').split(':')[0].split(' ')[0] if not result.is_success() else '']


def _into_the_window(world) -> None:
    """Drop the socket and stop at the instant the NEW connection's API is up
    and setup_subscriptions has not run on it."""
    world.settle()
    before = world.ib
    assert world.trader._history_replayed() is True, 'control: the connection before the drop had replayed'
    world.gateway.fail('executions', 'silent', 1)          # the last request of ib_async's start-up sync
    world.drop()
    world.until(lambda: len(world.gateway.sessions) == 2 and bool(world.gateway.session.asked('executions')))
    session = world.gateway.session
    assert world.ib is not before and world.ib.isConnected(), 'control: a new connection, API up'
    assert 'pnl' not in session.names() and len(session.asked('completedOrders')) == 1, (
        'control: setup_subscriptions has not run on it')
    assert [(p.account, p.contract.conId, float(p.position)) for p in world.trader.get_positions()] == [
        ('DU_FAKE', AAPL.conId, 100.0), ('DU_FAKE', BHP.conId, -40.0)], 'control: the new connection read the book'


def _out_of_the_window(world) -> None:
    world.reconnected()
    assert world.set_up(), 'control: the reconnect finished its setup'


# --------------------------------------------------------------------------------------------
# 1-5: exits that meet no unconfirmed reservation. Equal on both trees.
# --------------------------------------------------------------------------------------------
def test_1_a_plain_close_in_the_window_is_sent_whole_on_the_new_connection(world):
    _into_the_window(world)
    long_closed = _exit(world, AAPL, 'SELL', 100, 'close-long')
    short_covered = _exit(world, BHP, 'BUY', 40, 'cover-short')
    record = _record('1 plain close', {'answers': [_answer(long_closed), _answer(short_covered)],
                                       'sent': _sent(world), 'cancels': _cancels(world)})
    assert record == {'answers': [[True, ''], [True, '']], 'cancels': [],
                      'sent': [[1, 'SELL', 100.0, 'MKT', 'close-long'], [1, 'BUY', 40.0, 'MKT', 'cover-short']]}
    _out_of_the_window(world)
    assert _sent(world) == record['sent'], 'nothing was sent again by the setup that followed'


def test_2_a_partial_close_in_the_window_is_sent_at_the_size_asked(world):
    _into_the_window(world)
    trimmed = _exit(world, AAPL, 'SELL', 40, 'trim-long')
    record = _record('2 partial close', {'answers': [_answer(trimmed)], 'sent': _sent(world),
                                         'cancels': _cancels(world)})
    assert record == {'answers': [[True, '']], 'cancels': [], 'sent': [[1, 'SELL', 40.0, 'MKT', 'trim-long']]}


def test_3_an_exit_beside_a_working_stop_in_the_window(world):
    """The stop was placed and acknowledged on the old connection and is one
    the tracker has SEEN: no rule about absence applies to it."""
    stop = world.run(world.trader.place_standalone_order(
        AAPL, 'SELL', 100, 'STP', aux_price=140.0, order_ref='orb', client_intent_id='protective-stop'))
    assert stop.is_success(), stop.error
    _into_the_window(world)
    closed = _exit(world, AAPL, 'SELL', 100, 'close-beside-stop')
    record = _record('3 exit beside a working stop', {
        'answers': [_answer(closed)], 'sent': _sent(world), 'cancels': _cancels(world)})
    assert record == {'answers': [[False, 'DEFERRED']], 'cancels': [],
                      'sent': [[0, 'SELL', 100.0, 'STP', 'protective-stop']]}, (
        'both trees: this gateway reports no open order to the new connection, so the stop is an '
        'unconfirmed send and the close waits behind it; the stop is not cancelled')
    assert 'protective-stop/' in closed.error


def test_4_the_reduction_half_of_a_position_crossing_order_in_the_window(world):
    """SELL 150 against 100 held: the reduction is an exit and is placed; the
    opening remainder is refused (this harness has no risk gate, and an open
    is refused without one) on both trees."""
    _into_the_window(world)
    crossed = _exit(world, AAPL, 'SELL', 150, 'cross-long')
    record = _record('4 reduction half of a crossing order', {
        'answers': [_answer(crossed)], 'sent': _sent(world), 'cancels': _cancels(world)})
    assert [frame[:4] for frame in record['sent']] == [[1, 'SELL', 100.0, 'MKT']], 'the reduction, whole, once'
    assert record['cancels'] == []


def test_5_a_strategys_close_in_the_window(world):
    """As the executor sends it: a snapshot scoped to its intent, then the
    close under the strategy's name. The gateway answers the replay the
    snapshot starts on the new connection, so the snapshot is complete on
    both trees - on the old one because the OLD connection had replayed, on
    the new one because this connection now has."""
    _into_the_window(world)
    asked = len(world.gateway.session.asked('completedOrders'))
    snapshot = world.run(world.trader.execution_snapshot(intent_id='orb:close:1'))
    closed = _exit(world, AAPL, 'SELL', 100, 'orb:close:1', algo_name='orb')
    record = _record('5 strategy close', {
        'answers': [_answer(closed)], 'sent': _sent(world), 'cancels': _cancels(world),
        'snapshot': [snapshot['complete'], snapshot['executions_complete'], snapshot['positions_complete']],
        'replays the snapshot started on the new connection':
            len(world.gateway.session.asked('completedOrders')) - asked})
    assert record['sent'] == [[1, 'SELL', 100.0, 'MKT', 'orb:close:1']] and record['answers'] == [[True, '']]
    assert record['snapshot'] == [True, True, True]
    assert record['replays the snapshot started on the new connection'] == 1, (
        'complete on the strength of a replay this connection did not make')
    assert world.trader._execution_history_ib is world.ib


# --------------------------------------------------------------------------------------------
# 6-8: the differences, each accepted by a sentence of decision 17b.
# --------------------------------------------------------------------------------------------
def _a_send_the_broker_never_reports(world, contract, action, quantity, intent) -> int:
    """An exit whose frame leaves and whose socket the gateway closes as it
    arrives (the gateway stays down for a while afterwards, and reports the
    order to no later connection). Returns the order id it reserved: a claim
    NO broker observation will ever settle.

    Integration of D01 with D04 (both decision 17b). As D01 wrote it, the
    socket closed between the reservation and the send. Since D04 that send
    is answered "not sent" and holds nothing (tests/
    test_socket_closes_during_placement.py), so it no longer leaves a claim
    to stand an exit behind. The claim is staged with the event that still
    leaves one - the order left the process and no receipt of the broker's
    followed (tests/test_exits_around_a_send_that_was_not_sent.py, "the order
    leaves and the socket closes") - and the frame of that order is the one
    entry every ``sent`` below carries more than D01's had."""
    trader = world.trader
    world.gateway.connects.extend(['refuse'] * 5)       # 2 + 4 + 8 + 16 + 32 s of outage
    world.gateway.fail('executions', 'silent', 1)
    world.gateway.fail('placeOrder', 'hangup', 1)       # the frame arrives; the socket closes instead of an answer
    cut = _exit(world, contract, action, quantity, intent)
    assert cut.is_success(), 'control: the order was handed over on a live socket'
    assert _sent(world) == [[0, action, float(quantity), 'MKT', intent]], 'control: its frame left, once'
    assert not world.ib.isConnected(), 'control: the socket closed as it arrived'
    row = trader.server_order_journal().get(intent)
    assert row['status'] == 'SUBMITTED' and len(row['orders']) == 1, 'control: one order, never reported on'
    return row['orders'][0]['orderId']


def _window_after_an_outage(world) -> None:
    world.until(lambda: len(world.gateway.sessions) == 2 and bool(world.gateway.session.asked('executions')))
    assert world.ib.isConnected() and 'pnl' not in world.gateway.session.names()
    assert world.loop.time() >= 62, 'control: the claim is older than the phantom rule\'s 30 s grace'


@pytest.mark.parametrize('contract, action, quantity', [
    pytest.param(AAPL, 'SELL', 100, id='sell the long'), pytest.param(BHP, 'BUY', 40, id='cover the short')])
def test_6_an_exit_behind_a_claim_only_absence_would_release_waits_for_this_connections_replay(
        world, contract, action, quantity):
    """THE DIFFERENCE. Before: in the window the claim was released as a
    phantom on the strength of the OLD connection's replay, and the exit was
    sent. Now nothing is released for absence until this connection has
    replayed - and once it has, the claim predates that replay, so the rule
    that existed before decides as it always did after a reconnect: the exit
    waits for the operator (tests/test_exits_around_a_send_that_was_not_sent.py,
    "an order that left the process keeps its shares through the reconnect"),
    who can release it."""
    order_id = _a_send_the_broker_never_reports(world, contract, action, quantity, 'exit-cut')
    the_cut_order = [0, action, float(quantity), 'MKT', 'exit-cut']     # D04: see the helper
    _window_after_an_outage(world)

    reserved = world.run(world.trader.unobserved_reduction_quantity(contract, action))
    in_window = _exit(world, contract, action, quantity, 'exit-in-window')
    refused = world.run(world.trader.settle_order_reservation('exit-cut', CLIENT_ID, order_id, 'nothing left'))
    record = _record(f'6 exit behind an absent claim ({action})', {
        'reserved in the window': reserved, 'answers': [_answer(in_window)], 'sent': _sent(world),
        'operator settle in the window': [refused['settled'], refused.get('error', '')]})
    assert record['reserved in the window'] == quantity, 'released for absence before this connection replayed'
    assert record['answers'] == [[False, 'DEFERRED']] and in_window.not_submitted is True
    assert record['sent'] == [the_cut_order] and _cancels(world) == []
    assert record['operator settle in the window'][0] is False
    assert 'broker view incomplete' in record['operator settle in the window'][1]

    # never stranded: after this connection's replay the operator's release works, and the exit goes out whole
    _out_of_the_window(world)
    assert world.run(world.trader.unobserved_reduction_quantity(contract, action)) == quantity
    settled = world.run(world.trader.settle_order_reservation('exit-cut', CLIENT_ID, order_id, 'nothing left'))
    assert settled['settled'] is True
    after = _exit(world, contract, action, quantity, 'exit-after-settle')
    assert after.is_success()
    assert _sent(world) == [the_cut_order, [1, action, float(quantity), 'MKT', 'exit-after-settle']]


def test_7_a_snapshot_whose_replay_gets_no_answer_in_the_window_is_incomplete(world):
    """THE DIFFERENCE for the executor: its close, time exit or stop repair
    waits on an incomplete snapshot. Before, this snapshot said complete on the
    old connection's replay. A direct exit sent in the same window is placed
    as on the old tree."""
    world.settle()
    world.gateway.fail('completedOrders', 'silent', 2)      # the first replay asked of the new connection
    _into_the_window(world)
    snapshot = world.run(world.trader.execution_snapshot(intent_id='orb:close:1'))
    closed = _exit(world, AAPL, 'SELL', 100, 'operator-close')
    record = _record('7 snapshot with an unanswered replay', {
        'snapshot': [snapshot['complete'], snapshot['executions_complete'], snapshot['positions_complete'],
                     snapshot['orders_complete']],
        'answers': [_answer(closed)], 'sent': _sent(world)})
    assert record['snapshot'] == [False, False, True, True]
    assert record['answers'] == [[True, '']] and record['sent'] == [[1, 'SELL', 100.0, 'MKT', 'operator-close']]


def test_8_after_the_new_connections_setup_everything_answers_as_before(world):
    """Rule 4: a connection that has replayed answers exactly as today."""
    _into_the_window(world)
    _out_of_the_window(world)
    snapshot = world.run(world.trader.execution_snapshot())
    closed = _exit(world, AAPL, 'SELL', 100, 'close-after-setup')
    record = _record('8 after the setup', {
        'snapshot': [snapshot['complete'], snapshot['executions_complete']],
        'answers': [_answer(closed)], 'sent': _sent(world),
        'replays on the new connection': len(world.gateway.session.asked('completedOrders')) - 1})
    assert record == {'snapshot': [True, True], 'answers': [[True, '']],
                      'sent': [[1, 'SELL', 100.0, 'MKT', 'close-after-setup']],
                      'replays on the new connection': 1}

