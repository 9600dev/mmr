"""A snapshot's positions and order rows are THIS account's, and a snapshot that could not read is not complete.

``Trader.execution_snapshot`` is what the AutoExecutor believes about the
broker: which of its orders are working or filled, and what the account holds.
Two things about it were pinned by nothing: that its positions and its order
rows are scoped to the pinned account (the live login manages two - a foreign
position on the same instrument, a foreign order with the same number, an
intent journaled for the other account), and that ``complete`` /
``orders_complete`` / ``positions_complete`` turn False whenever a read failed
or the socket went. Every one of those lines could be deleted with the suite
green.

Two limits of what is said here:

* One part of the answer is NOT scoped: the raw ``executions`` list.
  docs/STRATEGY_EXECUTION_CONTRACT.md documents it as the journal's receipts,
  filtered by requested order NUMBERS only - every account, every client,
  whatever intent was asked for. What it holds is pinned as found at the end
  of the production-stack tests, beside the order rows of the same answers,
  so that nobody reads it as "this account's" or "this intent's" on the
  strength of the tests around it.
* "Not complete" is shown for what a snapshot's OWN reads and the tracker tell
  it: a failed or unanswered read, a socket that went, an account that is not
  managed, history that could not be replayed, a leg that was not observed,
  an order the journal holds twice. One way to a false ``complete`` is known
  and not closed: the history flag belongs to no connection, so a snapshot
  served on a fresh connection before setup_subscriptions has run vouches for
  the OLD connection's replay (BUG-53, pinned as a strict xfail in
  tests/test_setup_subscriptions_wiring.py).

Three layers:

* the production stack on the scripted gateway (``tests/broker_truth_harness``):
  a master account holding the same instrument, another client's order
  numbered like ours - in the other account, and in OUR account (order numbers
  are per client: asked for an order by number, the snapshot answers with this
  client's) -, an order TWS lists without a status, the socket closing right
  after an answer;
* the review harness's coordinated trader, for a TABLE: every combination of
  {open-orders read answered / timed out / failed} x {positions read ...} x
  {socket up / gone} x {account managed / not} x {history read / replayed now /
  unreadable / read and owed again: replayed now / read and owed again:
  unreadable} x {no leg asked for / leg observed / leg missing} - 540 rows,
  each compared with the rule written out below, not with the code. The last
  two history states are the ones in which a replay that fails has something
  to REVOKE: the history was read, the tracker has come to owe a replay
  since, and the attempt to read it again fails (the production stack shows
  the same with a gateway that does not answer:
  tests/test_execution_replay_session.py);
* the same harness for the one clause the real library cannot show apart
  (the socket is gone while the account list is still there).
"""
import asyncio
import itertools
from decimal import Decimal as D
from unittest.mock import AsyncMock

import pytest
from ib_async import Order, OrderStatus, Position, Stock, Trade

from broker_truth_harness import SESSION, broker_order, broker_stack, stock
from review.test_review_order_contract import _coordinated_trader, _stock

ACCOUNT, MASTER = 'DU_SCOPE', 'U_MASTER'
AAA, BBB = stock('AAA', 111), stock('BBB', 222)
STOP, COVER, FOREIGN, UNANNOUNCED, OTHER_CLIENT = 3131, 3232, 9131, 3333, 8131


def script_book(gateway):
    """Long 100 AAA and short 40.5 BBB in the pinned account; the master
    account holds 5000 AAA and has an order numbered 31, like our stop."""
    gateway.hold_position(ACCOUNT, AAA, 100, '10.5')
    gateway.hold_position(ACCOUNT, BBB, '-40.5', '20.25')
    gateway.hold_position(MASTER, AAA, 5000, 10)
    stop = broker_order(AAA, order_id=31, perm_id=STOP, account=ACCOUNT, action='SELL', quantity=100,
                        order_type='STP', owner='orb', intent='i-stop', status='PreSubmitted', auxPrice=9.5)
    cover = broker_order(BBB, order_id=32, perm_id=COVER, account=ACCOUNT, action='BUY', quantity='40.5',
                         owner='vwap', intent='i-cover', lmtPrice=19)
    foreign = broker_order(AAA, order_id=31, perm_id=FOREIGN, account=MASTER, action='SELL', quantity=5000,
                           owner='desk', client_id=9, lmtPrice=12)
    gateway.orders += [stop, cover, foreign]
    return stop, cover, foreign


# =============================================================================================
# The production stack: this account only
# =============================================================================================
@pytest.mark.asyncio
async def test_positions_are_this_account_s_with_their_sign(tmp_path):
    """The master account holds 5000 of the same instrument. Read as ours it
    would make every SELL an exit; and a short reported without its sign would
    be covered by selling."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        await stack.connect()
        assert {p.account for p in stack.ib.positions()} == {ACCOUNT, MASTER}, 'control: IB reports both accounts'

        snapshot = await stack.trader.execution_snapshot()
        assert sorted((p['account'], p['conId'], p['position'], p['avgCost']) for p in snapshot['positions']) == [
            (ACCOUNT, 111, 100.0, 10.5), (ACCOUNT, 222, -40.5, 20.25)]
        assert all(type(p['position']) is float and type(p['avgCost']) is float for p in snapshot['positions'])
        assert snapshot['account'] == ACCOUNT and snapshot['account_confirmed'] is True
        assert (snapshot['complete'], snapshot['orders_complete'], snapshot['positions_complete'],
                snapshot['executions_complete']) == (True, True, True, True)


@pytest.mark.asyncio
async def test_orders_are_this_account_s_even_when_another_account_s_order_has_the_same_number(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        await stack.connect()
        await stack.settled()
        assert (MASTER, FOREIGN) in stack.rows(), 'control: the tracker does hold the master account\'s order 31'

        everything = await stack.trader.execution_snapshot()
        assert {(row['account'], row['permId']) for row in everything['orders']} == {(ACCOUNT, STOP), (ACCOUNT, COVER)}

        by_number = await stack.trader.execution_snapshot(order_ids=[31])
        assert [(row['account'], row['clientId'], row['orderId'], row['permId']) for row in by_number['orders']] == [
            (ACCOUNT, 7, 31, STOP)]
        assert by_number['complete'] is True


@pytest.mark.asyncio
async def test_an_order_asked_for_by_number_is_this_client_s_not_another_client_s_of_the_same_account(tmp_path):
    """Order numbers are per client. A second API client trading the SAME
    account has an order numbered 31 too - a working buy on BBB, where ours is
    the sell stop on AAA. The whole snapshot shows it (it is this account's);
    asked for order 31, the snapshot answers with our stop alone. Handed the
    other client's order as its own leg, the executor would take a working BUY
    on another instrument for its stop."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        stack.gateway.orders.append(broker_order(BBB, order_id=31, perm_id=OTHER_CLIENT, account=ACCOUNT,
                                                 action='BUY', quantity=15, owner='manual', client_id=11,
                                                 lmtPrice=18))
        await stack.connect()
        await stack.settled()

        everything = await stack.trader.execution_snapshot()
        assert {(row['account'], row['clientId'], row['orderId'], row['permId']) for row in everything['orders']} == {
            (ACCOUNT, 7, 31, STOP), (ACCOUNT, 7, 32, COVER), (ACCOUNT, 11, 31, OTHER_CLIENT)}

        by_number = await stack.trader.execution_snapshot(order_ids=[31])
        assert [(row['account'], row['clientId'], row['orderId'], row['permId'], row['action'], row['conId'])
                for row in by_number['orders']] == [(ACCOUNT, 7, 31, STOP, 'SELL', 111)]
        assert by_number['complete'] is True


@pytest.mark.asyncio
async def test_an_intent_journaled_for_another_account_is_refused_not_answered(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        await stack.connect()
        journal = stack.trader.server_order_journal()
        assert journal.claim('theirs', 'fingerprint-1', MASTER) is True
        assert journal.claim('ours', 'fingerprint-2', ACCOUNT) is True

        with pytest.raises(ValueError, match='different broker account'):
            await stack.trader.execution_snapshot(intent_id='theirs')
        ours = await stack.trader.execution_snapshot(intent_id='ours')
        assert ours['account'] == ACCOUNT and ours['orders'] == []


@pytest.mark.asyncio
async def test_an_open_order_the_tracker_never_heard_of_is_in_the_snapshot(tmp_path):
    """TWS lists an order by openOrder alone (it promises no orderStatus for
    every openOrder), so no status event ever reached the tracker. The
    snapshot's own read of open orders must put it in front of the executor."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway = stack.gateway
        script_book(gateway)
        await stack.connect()
        await stack.settled()
        quiet = broker_order(AAA, order_id=33, perm_id=UNANNOUNCED, account=ACCOUNT, action='SELL', quantity=60,
                             order_type='LMT', owner='orb', intent='i-target', lmtPrice=12)
        quiet.announces_status = False
        gateway.orders.append(quiet)
        assert (ACCOUNT, UNANNOUNCED) not in stack.rows()

        snapshot = await stack.trader.execution_snapshot()
        row, = [row for row in snapshot['orders'] if row['permId'] == UNANNOUNCED]
        assert (row['status'], row['action'], row['orderType'], row['totalQuantity'], row['clientIntentId']) == (
            'Submitted', 'SELL', 'LMT', 60, 'i-target')
        assert snapshot['orders_complete'] is True


@pytest.mark.asyncio
async def test_a_snapshot_leaves_what_is_known_about_a_working_order_known(tmp_path):
    """The snapshot re-reads the open orders and hands them to the tracker as
    what they are: orders that are WORKING. How much of a working order has
    executed is known - nothing yet, or what its status shows - and so is what
    remains of it; an exit is sized, and working reductions are counted, from
    those two numbers. Handed over the way a COMPLETED order is (whose zero is
    not evidence), the stop below would read "executed quantity unknown,
    nothing known to remain" after every snapshot."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        _stop, cover, _foreign = script_book(stack.gateway)
        await stack.connect()
        stack.gateway.execute(cover, 15, '19.02', exec_id='cover-1', at=SESSION.at)
        await stack.settled()

        for _ in ('the first snapshot', 'and the one after it'):
            snapshot = await stack.trader.execution_snapshot()
            rows = {row['permId']: row for row in snapshot['orders']}
            assert [(rows[perm_id]['status'], rows[perm_id]['filled'], rows[perm_id]['fillQuantityKnown'],
                     rows[perm_id]['remaining']) for perm_id in (STOP, COVER)] == [
                ('PreSubmitted', 0, True, 100), ('Submitted', 15, True, 25.5)]
            assert snapshot['complete'] is True


# =============================================================================================
# The production stack: completeness
# =============================================================================================
@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [asyncio.TimeoutError(), ConnectionError('socket down')], ids=['timeout', 'error'])
async def test_a_failed_open_orders_read_is_not_a_complete_snapshot(tmp_path, failure):
    """The executor retires holdings and re-places stops on a complete
    snapshot. One whose open orders could not be read says nothing about
    working orders - it must not be complete, while what WAS read (positions)
    stays usable for exits."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        await stack.connect()
        stack.ib.reqOpenOrdersAsync = AsyncMock(side_effect=failure)

        snapshot = await stack.trader.execution_snapshot()
        assert (snapshot['orders_complete'], snapshot['complete']) == (False, False)
        assert (snapshot['positions_complete'], snapshot['account_confirmed'],
                snapshot['executions_complete']) == (True, True, True)
        assert len(snapshot['positions']) == 2


@pytest.mark.asyncio
async def test_a_socket_that_closes_right_after_the_open_orders_answer_is_not_a_complete_snapshot(tmp_path):
    """The read returned; the socket is gone by the time its result is used.
    What the answer said is already history."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway = stack.gateway
        script_book(gateway)
        await stack.connect()
        gateway.then('openOrders', gateway.drop)

        snapshot = await stack.trader.execution_snapshot()
        assert (snapshot['orders_complete'], snapshot['complete']) == (False, False)
        assert (snapshot['positions_complete'], snapshot['positions']) == (False, [])


@pytest.mark.asyncio
async def test_a_failed_positions_read_shows_no_positions_and_says_so(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        await stack.connect()
        stack.ib.reqPositionsAsync = AsyncMock(side_effect=asyncio.TimeoutError())

        snapshot = await stack.trader.execution_snapshot()
        assert (snapshot['positions'], snapshot['positions_complete'], snapshot['complete']) == ([], False, False)
        assert snapshot['orders_complete'] is True


# =============================================================================================
# The production stack: the raw `executions` list, pinned as found
# =============================================================================================
def receipts(snapshot) -> list:
    return sorted((receipt['account'], receipt['execId'], receipt['orderId'], receipt['permId'])
                  for receipt in snapshot['executions'])


@pytest.mark.asyncio
async def test_the_executions_list_is_every_receipt_in_the_journal_whoever_it_belongs_to(tmp_path):
    """Pinned AS FOUND, and as documented - not as a property anybody should
    lean on. docs/STRATEGY_EXECUTION_CONTRACT.md: "The raw `executions` array
    contains diagnostic journal receipts, filtered only by requested numeric
    order IDs. Without IDs it includes every receipt in the journal, which can
    contain multiple accounts and broker clients. Receipts carry account,
    permanent broker ID and numeric order ID; they omit client ID."

    Three executions are in the broker's history when MMR connects: our stop
    (order 31) sold 10, our cover (order 32) bought 5.5, and the MASTER
    account's order - another client's, also numbered 31 - sold 1000. Beside
    the order rows of the same answers, which are this account's and (asked
    for by number) this client's:

    * a snapshot of everything lists all three receipts, the master's too;
    * asked for order 31 it lists both receipts numbered 31 - ours and the
      other client's of the other account - beside ONE order row, ours;
    * asked for an intent that never had an order it answers with no order
      row and with every receipt in the journal.

    So the list says nothing about an account, a client or an intent by being
    there; a reader has to match each receipt (account and permanent id) to an
    order row it trusts. "Any execution in the answer" is not evidence that
    the intent asked for was ever submitted."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway = stack.gateway
        stop, cover, foreign = script_book(gateway)
        book = dict(gateway.positions)
        gateway.execute(stop, 10, '9.4', exec_id='our-stop-fill', at=SESSION.at, heard=False)
        gateway.execute(cover, '5.5', '19.0', exec_id='our-cover-fill', at=SESSION.at, heard=False)
        gateway.execute(foreign, 1000, '12.0', exec_id='master-fill', at=SESSION.at, heard=False)
        gateway.positions = book                    # the book script_book states is the book after those fills
        await stack.connect()
        await stack.settled()
        ours_31, ours_32, theirs_31 = ((ACCOUNT, 'our-stop-fill', 31, STOP), (ACCOUNT, 'our-cover-fill', 32, COVER),
                                       (MASTER, 'master-fill', 31, FOREIGN))

        everything = await stack.trader.execution_snapshot()
        assert receipts(everything) == sorted([ours_31, ours_32, theirs_31])
        assert {(row['account'], row['permId']) for row in everything['orders']} == {(ACCOUNT, STOP), (ACCOUNT, COVER)}

        by_number = await stack.trader.execution_snapshot(order_ids=[31])
        assert receipts(by_number) == sorted([ours_31, theirs_31])
        assert [(row['account'], row['clientId'], row['orderId'], row['permId']) for row in by_number['orders']] == [
            (ACCOUNT, 7, 31, STOP)]

        assert stack.trader.server_order_journal().claim('never-submitted', 'fingerprint', ACCOUNT) is True
        for_the_intent = await stack.trader.execution_snapshot(intent_id='never-submitted')
        assert for_the_intent['orders'] == []
        assert receipts(for_the_intent) == sorted([ours_31, ours_32, theirs_31])

        assert all(sorted(receipt) == ['account', 'cumQty', 'execId', 'orderId', 'permId', 'price', 'shares', 'time']
                   for receipt in everything['executions']), 'a receipt names no client'
        assert everything['execution_receipts_available'] is True


# =============================================================================================
# The table: every combination of what can go wrong
# =============================================================================================
OWN, OTHER = 'DU_REVIEW_FAKE', 'U_OTHER_MASTER'
SECOND = Stock('SECOND', 'SMART', 'USD', conId=200)
READ = {'answered': None, 'timed out': asyncio.TimeoutError(), 'failed': ConnectionError('socket down')}
SOCKET = {'up': True, 'gone': False}
MANAGED = {'managed': True, 'not managed': False}
# What a snapshot can know of the broker's execution history, as (it was read
# on this connection before, the tracker has come to owe a replay since, the
# replay the snapshot then has to make gets its answers). In the first three
# a failed replay finds the history unread already; in the last two it was
# read, and the failure is what has to take that back.
HISTORY = {
    'read': (True, False, None),
    'replayed now': (False, False, True),
    'unreadable': (False, False, False),
    'read, owed again, replayed now': (True, True, True),
    'read, owed again, unreadable': (True, True, False),
}
LEG = ['no leg asked for', 'leg observed', 'leg missing']
TABLE = list(itertools.product(READ, READ, SOCKET, MANAGED, HISTORY, LEG))


def table_trader(tmp_path):
    """The review harness's trader, with a foreign position on the SAME
    instrument, a short in a second one, and four tracker rows: our own leg
    (client 7, order 77), another client's order 77 of the other account, an
    order of the other account under our own client id, and an order 77 of OUR
    account placed by a third client."""
    trader = _coordinated_trader(tmp_path)
    trader.own_positions = [Position(OWN, _stock(), D(100), D(10)), Position(OWN, SECOND, D('-40.5'), D('20.25'))]
    for order_id, client_id, perm_id, account in ((77, 7, 7001, OWN), (77, 9, 9001, OTHER), (78, 7, 7002, OTHER),
                                                  (77, 11, 7003, OWN)):
        trader.order_tracker.on_trade(Trade(
            _stock(), Order(orderId=order_id, clientId=client_id, permId=perm_id, account=account, action='SELL',
                            orderType='STP', totalQuantity=D(100), orderRef='owner|mmr:leg'),
            OrderStatus(orderId=order_id, clientId=client_id, permId=perm_id, status='Submitted',
                        filled=D(0), remaining=D(100))))
    return trader


@pytest.mark.asyncio
@pytest.mark.parametrize('orders,positions,socket,managed,history,leg', TABLE,
                         ids=['|'.join(row) for row in TABLE])
async def test_a_snapshot_is_complete_only_when_nothing_at_all_went_wrong(
        tmp_path, orders, positions, socket, managed, history, leg):
    trader = table_trader(tmp_path)
    broker = trader.client.ib
    try:
        if READ[orders] is not None:
            broker.reqOpenOrdersAsync = AsyncMock(side_effect=READ[orders])
        broker.reqPositionsAsync = AsyncMock(
            side_effect=READ[positions],
            return_value=trader.own_positions + [Position(OTHER, _stock(), D(5000), D(10))])
        broker.isConnected = lambda: SOCKET[socket]
        broker.managedAccounts = lambda: [OWN, OTHER] if MANAGED[managed] else [OTHER]
        was_read, owed_again, readable_now = HISTORY[history]
        if not was_read:
            trader._execution_history_ready = False
        if owed_again:
            trader.order_tracker.begin_replay()         # as a lost observation leaves it: read, and a replay owed
        if readable_now is not None:
            broker.reqCompletedOrdersAsync = AsyncMock(
                side_effect=None if readable_now else ConnectionError('history unavailable'), return_value=[])
            broker.reqExecutionsAsync = AsyncMock(return_value=[])
            broker.trades = lambda: []
        asked = {'no leg asked for': None, 'leg observed': [77], 'leg missing': [77, 404]}[leg]

        snapshot = await trader.execution_snapshot(order_ids=asked)

        # The rule, written out. Nothing below is read from the implementation.
        orders_read, positions_read = orders == 'answered', positions == 'answered'
        up, ours = SOCKET[socket], MANAGED[managed]
        # A replay that failed leaves the history unread - whatever was read before it.
        history_read = history not in ('unreadable', 'read, owed again, unreadable')
        assert snapshot['orders_complete'] is (orders_read and up)
        assert snapshot['positions_complete'] is (positions_read and up and ours)
        assert snapshot['executions_complete'] is history_read
        assert snapshot['complete'] is (orders_read and positions_read and up and ours and history_read
                                        and leg != 'leg missing')
        assert not snapshot['account_confirmed'] or ours
        # Whatever failed, no position and no order row of another account is
        # shown - and an order asked for by number is this client's, not the
        # third client's 77. (Positions and order rows: the raw `executions`
        # list is not scoped at all - see the module docstring.)
        assert sorted((p['account'], p['conId'], p['position']) for p in snapshot['positions']) == (
            [(OWN, 100, 100.0), (OWN, 200, -40.5)] if positions_read else [])
        assert sorted((row['account'], row['clientId'], row['orderId']) for row in snapshot['orders']) == (
            [(OWN, 7, 77), (OWN, 11, 77)] if asked is None else [(OWN, 7, 77)])
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
async def test_a_leg_is_observed_by_a_row_of_the_answer_not_by_a_row_of_another_account(tmp_path):
    """"Leg missing" in the table is an order number nobody has (404). The
    harder one is a number somebody else has: the tracker holds order 78 of
    OUR client id - in the other account (one client places orders for every
    account of the login). Asked for legs 77 and 78, the snapshot shows 77
    alone, as it must, and may not call itself complete: with a leg counted
    as observed from any row the tracker holds, the executor would be told
    that both its legs were seen and shown one."""
    trader = table_trader(tmp_path)
    try:
        one_leg = await trader.execution_snapshot(order_ids=[77])
        assert one_leg['complete'] is True, 'control: leg 77 alone is observed, and nothing else is wrong'

        snapshot = await trader.execution_snapshot(order_ids=[77, 78])
        assert sorted((row['account'], row['clientId'], row['orderId']) for row in snapshot['orders']) == [
            (OWN, 7, 77)]
        assert (snapshot['orders_complete'], snapshot['positions_complete'], snapshot['executions_complete'],
                snapshot['account_confirmed']) == (True, True, True, True), 'every read was answered'
        assert snapshot['complete'] is False
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
async def test_positions_are_not_complete_when_the_socket_is_gone_although_the_account_is_still_listed(tmp_path):
    """ib_async empties its account list in the same teardown that closes the
    socket, so the production stack cannot show this clause apart; a client
    that kept the list must still not call a dead socket's positions complete."""
    trader = table_trader(tmp_path)
    broker = trader.client.ib
    try:
        broker.reqPositionsAsync = AsyncMock(return_value=trader.own_positions)
        broker.isConnected = lambda: False
        snapshot = await trader.execution_snapshot()
        assert snapshot['account_confirmed'] is True
        assert (snapshot['positions_complete'], snapshot['orders_complete'], snapshot['complete']) == (
            False, False, False)
    finally:
        trader.order_tracker.close(timeout=1)


def test_a_snapshot_is_not_complete_while_the_journal_holds_one_order_as_two_rows(tmp_path):
    """The last clause of ``complete``: no order row of the answer may be one
    the tracker cannot tell from another. Here the journal holds ONE order -
    a finished stop of this account, on this instrument - as two rows, and a
    restarted tracker flags both (how that comes about, and that nothing in
    band clears it, is pinned as NEW-WP07-D in
    tests/test_execution_replay_session.py).

    Every read is answered, the socket is up, the account is managed and the
    broker's history has been read: with the tracker as it was, the snapshot
    is complete. With the two rows it may not say so - the executor retires
    holdings and re-places stops on a complete snapshot, and here 40 sold
    shares stand under one row and none under its twin."""
    from test_execution_replay_session import _identities_ambiguous
    trader = table_trader(tmp_path)
    broker = trader.client.ib
    broker.reqPositionsAsync = AsyncMock(return_value=trader.own_positions)
    broker.reqCompletedOrdersAsync = AsyncMock(return_value=[])
    broker.reqExecutionsAsync = AsyncMock(return_value=[])
    broker.trades = lambda: []
    try:
        as_it_was = asyncio.run(trader.execution_snapshot())
        assert as_it_was['complete'] is True, 'control: nothing is wrong with this stack'

        _identities_ambiguous(trader)
        snapshot = asyncio.run(trader.execution_snapshot())
        assert sorted((row['account'], row['orderId'], row['permId'], row['filled'], row.get('identityAmbiguous'))
                      for row in snapshot['orders']) == [(OWN, 17, 0, 0, True), (OWN, 17, 1717, 40, True)]
        assert (snapshot['orders_complete'], snapshot['positions_complete'], snapshot['account_confirmed'],
                snapshot['executions_complete']) == (True, True, True, True), 'every read was answered'
        assert snapshot['complete'] is False
        assert snapshot['journal_healthy'] is False
    finally:
        trader.order_tracker.close(timeout=1)
