"""The executor's snapshot reads every client's open orders and leaves out an order that ended elsewhere (D37, rule 6).

Owner decision 12 (2026-12-13): an order this client did not place - typed into TWS or the
mobile app, or another API client's - holds its shares against an MMR exit "after a fresh
re-read of every client's open orders ... so an order that has ended stops holding shares".

WHAT WAS WRONG (BUG-34, the snapshot's half). IB sends this client no status for an order it
did not place. The lifecycle tracker hears of such an order once, from the status an
all-clients open-order answer carries, and never again: its row stays ``Submitted`` for good.
``Trader.execution_snapshot`` read this client's open orders only and served that row to the
executor for as long as the process lived - after the order had been cancelled or had filled
where it was placed, and after the Trader's own reduction coordination had stopped counting
it (rules 2 and 3). The executor predicts deferrals and keeps short stops from that snapshot,
so a close it predicted behind such an order waited for good, where the trader, asked, would
have placed it.

THE RULE (the brief's rule 6):

  * while the tracker's rows of the account hold a WORKING order this client did not place -
    and an all-clients answer of the connection would be recorded - the snapshot's open-order
    read is the all-clients form: the same request key and bound, one request, as before.
    What it lists is recorded like every other all-clients answer of the Trader;
  * a row is left out only when the order has ended elsewhere (``Trader.ended_elsewhere``: a
    complete all-clients answer of this connection listed it and the latest does not), the
    row shows a working status and it carries no intent reference;
  * everything else is served as it was: a finished row whoever placed it (IB reports a
    completed order with order id 0, this client's own included: the only evidence of a fill
    whose reply was lost), a row under an intent reference, an order this client placed, an
    order no recorded answer ever listed;
  * a read that fails, and a connection on which answers are not recorded (a request was
    given up on it: its late answer can complete a later open-order read), change nothing -
    the snapshot is then the one it was before the rule.

Held on the real ``Trader`` over a real ib_async session behind a scripted gateway (the desk
of tests/test_coordination_wire_identity.py): every frame the snapshot writes is decoded, and
the gateway answers an open-order request with this client's orders or with everybody's.
"""
import asyncio
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from test_coordination_wire_identity import (  # noqa: F401  (desk is a fixture)
    AAA, OTHER_CLIENT, OWN, REQ_ALL_OPEN_ORDERS, REQ_OPEN_ORDERS, TWS, _require, desk)
from test_exits_beside_orders_that_ended_elsewhere import _an_open_order_read_is_given_up

THEIRS = 41
API_CLIENT = dict(client_id=OTHER_CLIENT, order_id=THEIRS)
TYPED_INTO_TWS = dict(client_id=TWS, order_id=0)
PLACED_ELSEWHERE = pytest.mark.parametrize('placed', [API_CLIENT, TYPED_INTO_TWS],
                                           ids=['another-api-clients', 'typed-into-tws'])


def rows_of(snapshot, order):
    """(client id, order id, status) of every row the snapshot serves for ``order``."""
    return [(row['clientId'], row['orderId'], row['status'])
            for row in snapshot['orders'] if row.get('permId') == order.permId]


def as_working(order):
    return [(order.clientId, order.orderId, 'Submitted')]


def open_order_requests(d, since):
    """Which open-order requests were written since: 'own' and 'every client' in order."""
    return [{REQ_OPEN_ORDERS: 'own', REQ_ALL_OPEN_ORDERS: 'every client'}[message]
            for message in d.gateway.requests[since:] if message in (REQ_OPEN_ORDERS, REQ_ALL_OPEN_ORDERS)]


def trade_of(d, order):
    return next(trade for trade in d.ib.trades() if trade.order.permId == order.permId)


async def listed_at_connect(d, quantity=40, owner='orb_theirs', **placed):
    """An order this client did not place, working at the broker and listed by the
    connect-time all-clients read - which is also how the tracker hears of it."""
    theirs = d.gateway.other_order(AAA, 'SELL', quantity, owner=owner, **placed)
    await d.connect_time_read()
    _require(rows_of({'orders': d.trader._tracker_rows()}, theirs) == as_working(theirs),
             'premise: the tracker holds the row of the order, working')
    return theirs


# ---------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@PLACED_ELSEWHERE
async def test_an_order_that_ended_elsewhere_is_no_longer_served_once_a_later_answer_stops_listing_it(desk, placed):  # noqa: F811
    """The state two reviews of D40 measured: the order has ended where it was placed, a
    later complete all-clients answer (a reconcile's, an exit's re-read) no longer lists it,
    the Trader itself has stopped counting it - and the snapshot went on serving its row as
    Submitted."""
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **placed)
    served_while_it_works = rows_of(await d.trader.execution_snapshot(), theirs)

    d.gateway.ends_elsewhere(theirs)                    # cancelled or filled there; we are told nothing
    await d.connect_time_read()                         # a later all-clients read
    _require(d.trader.ended_elsewhere(trade_of(d, theirs)) is True, 'premise: the Trader knows it has ended')
    _require(rows_of({'orders': d.trader._tracker_rows()}, theirs) == as_working(theirs),
             'premise: nothing has told the tracker; its row still says Submitted')

    snapshot = await d.trader.execution_snapshot()

    assert served_while_it_works == as_working(theirs), 'a working order of another client is served'
    assert rows_of(snapshot, theirs) == [], 'the row of an order that has ended elsewhere is still served'
    assert snapshot['complete'] is True and snapshot['orders_complete'] is True


@pytest.mark.asyncio
@PLACED_ELSEWHERE
async def test_the_snapshots_own_read_is_the_all_clients_read_that_shows_the_order_has_ended(desk, placed):  # noqa: F811
    """No reconcile, no exit: nothing but the snapshot reads. While the records hold a
    working order this client did not place, its ONE open-order request is the all-clients
    form, and what it lists is recorded - so the first snapshot after the order ended is the
    read that retires the row, for the executor and for reduction coordination alike."""
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **placed)
    d.gateway.ends_elsewhere(theirs)
    _require(d.trader.ended_elsewhere(trade_of(d, theirs)) is False, 'premise: no read has shown it yet')
    since = len(d.gateway.requests)

    snapshot = await d.trader.execution_snapshot()

    assert open_order_requests(d, since) == ['every client'], 'one request, of every client\'s open orders'
    assert rows_of(snapshot, theirs) == []
    assert d.trader.ended_elsewhere(trade_of(d, theirs)) is True, 'the answer was not recorded'
    assert snapshot['complete'] is True


@pytest.mark.asyncio
async def test_with_no_working_order_of_another_client_on_record_the_read_is_this_clients_as_before(desk):  # noqa: F811
    """Rule 6 adds no request and changes none where it has nothing to judge: a book of this
    client's own orders is read with the own-orders request, once."""
    d = desk(aaa=140)
    await d.connect_time_read()
    stop = await d.protect(AAA, 140, owner='orb_aaa')
    since = len(d.gateway.requests)

    snapshot = await d.trader.execution_snapshot()

    assert open_order_requests(d, since) == ['own']
    assert [row['orderId'] for row in snapshot['orders']] == [stop.order.orderId]
    assert snapshot['complete'] is True


@pytest.mark.asyncio
@pytest.mark.parametrize('ended', ['Cancelled', 'Filled'])
@PLACED_ELSEWHERE
async def test_a_finished_row_of_an_order_not_placed_here_does_not_make_the_read_all_clients(desk, placed, ended):  # noqa: F811
    """Rule 6's own word is a WORKING order not placed by this client. A FINISHED row is the
    only kind no all-clients answer can retire - and by the identity rule there is one such
    row for nearly every order this client itself completed (IB reports a completed order
    with order id 0). Counted, practically every snapshot would read every client's orders:
    the read before every exit that the rule does not add.

    Here this client IS told, for once, how the order ended (the status reaches the tracker,
    whose row is then finished): the order is not placed by this client, it is of the pinned
    account, an all-clients answer would be recorded - and the read stays this client's."""
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **placed)
    done = Decimal(40) if ended == 'Filled' else Decimal(0)
    d.ib.wrapper.orderStatus(theirs.orderId, ended, done, Decimal(0), Decimal(0), theirs.permId, 0, Decimal(0),
                             theirs.clientId, '')
    d.gateway.ends_elsewhere(theirs)
    _require(d.trader.order_tracker.flush(timeout=1), 'premise: the tracker has taken the status')
    finished = [(theirs.clientId, theirs.orderId, ended)]
    _require(rows_of({'orders': d.trader._tracker_rows()}, theirs) == finished,
             'premise: the only row of an order not placed here is a finished one')
    _require(d.trader._no_request_given_up(d.ib) is True, 'premise: an all-clients answer would be recorded')
    since = len(d.gateway.requests)

    snapshot = await d.trader.execution_snapshot()

    assert open_order_requests(d, since) == ['own'], 'a finished row made the read the all-clients form'
    assert rows_of(snapshot, theirs) == finished, 'a finished row is always served'
    assert snapshot['complete'] is True


@pytest.mark.asyncio
@PLACED_ELSEWHERE
async def test_a_working_row_of_another_account_does_not_make_the_read_all_clients(desk, placed):  # noqa: F811
    """The login can manage more than one account, and the tracker does hold the rows of an
    account this Trader is not pinned to: an all-clients answer lists them. The snapshot is
    of the pinned account - such a row is none of its rows, the rule has nothing to judge
    for it, and the read stays this client's. The same order under the pinned account makes
    the read the all-clients form (the tests above)."""
    another_account = 'DU_NOT_THE_PINNED_ONE'
    d = desk(aaa=140)
    pinned, d.gateway.account = d.gateway.account, another_account
    theirs = d.gateway.other_order(AAA, 'SELL', 40, owner='orb_theirs', **placed)
    d.gateway.account = pinned
    await d.connect_time_read()
    _require(d.trader.order_tracker.flush(timeout=1), 'premise: the tracker has taken the answer')
    _require(d.trader.ib_account == pinned != another_account, 'premise: the Trader is pinned to the other account')
    _require([(row.get('account'), row['clientId'], row['orderId'], row['status'])
              for row in d.trader._tracker_rows() if row.get('permId') == theirs.permId]
             == [(another_account, theirs.clientId, theirs.orderId, 'Submitted')],
             'premise: the tracker holds the working row of the other account\'s order')
    _require(d.trader._no_request_given_up(d.ib) is True, 'premise: an all-clients answer would be recorded')
    since = len(d.gateway.requests)

    await d.trader.execution_snapshot()

    assert open_order_requests(d, since) == ['own'], 'a row of another account made the read the all-clients form'


@pytest.mark.asyncio
@PLACED_ELSEWHERE
async def test_a_working_order_of_another_client_is_served_at_every_snapshot(desk, placed):  # noqa: F811
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **placed)

    for _pass in range(3):
        assert rows_of(await d.trader.execution_snapshot(), theirs) == as_working(theirs)
    assert d.trader.ended_elsewhere(trade_of(d, theirs)) is False


@pytest.mark.asyncio
@pytest.mark.parametrize('a_snapshot_was_taken', [False, True], ids=['no-snapshot-since', 'a-snapshot-since'])
async def test_an_order_another_client_placed_since_the_last_read_is_seen_from_the_snapshots_read_on(
        desk, a_snapshot_was_taken):  # noqa: F811
    """The other direction of the same read, and the one difference of the rule that
    WITHHOLDS: an order another client placed since the last all-clients read is not seen
    "until one is made" (the brief's S5) - and the snapshot's read is now one, while another
    such order is on record. ib_async files every order of any all-clients answer, so from
    that snapshot on the order is served to the executor and holds its shares against an
    exit of the Trader: "They hold their shares ... an MMR exit deferred or cut down around
    them after a fresh re-read of every client's open orders" (owner decision 12).

    140 held; client 9's SELL 10 is known; client 9 then places a SELL for all 140. A close
    of 100 fits beside the 10, so the Trader makes no read of its own before it. With no
    snapshot in between it is placed in full, as before the rule (the limit S5 accepts);
    after a snapshot it is DEFERRED behind the order that reserves the whole position."""
    d = desk(aaa=140)
    known = await listed_at_connect(d, quantity=10, **API_CLIENT)
    since = d.gateway.other_order(AAA, 'SELL', 140, client_id=OTHER_CLIENT, order_id=42, owner='orb_theirs')
    _require(d.believed_working(AAA) == [(OTHER_CLIENT, THEIRS)], 'premise: the new order has not been seen')

    if a_snapshot_was_taken:
        snapshot = await d.trader.execution_snapshot()
        assert rows_of(snapshot, known) == as_working(known) and rows_of(snapshot, since) == as_working(since)
        assert d.believed_working(AAA) == [(OTHER_CLIENT, THEIRS), (OTHER_CLIENT, 42)]
    result = await d.exit(AAA, 100, 'global')

    if a_snapshot_was_taken:
        assert not result.is_success() and 'DEFERRED' in str(result.error), result.error
        assert d.gateway.placed == [] and d.gateway.cancels == []
    else:
        assert result.is_success(), result.error
        assert d.gateway.placed_quantities() == [(AAA.conId, 'SELL', Decimal(100))]


# ---------------------------------------------------------------------------
# What is always served
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('reference, finished, served', [
    ('', False, False),                         # the rule: working, no reference
    ('orb_aaa|mmr:reply-lost', False, True),    # working, under an intent reference
    ('', True, True),                           # finished
    ('orb_aaa|mmr:reply-lost', True, True),     # finished, under an intent reference: the lost reply's fill
], ids=['working-no-reference', 'working-with-reference', 'finished-no-reference', 'finished-with-reference'])
async def test_only_a_working_row_without_an_intent_reference_is_left_out(desk, reference, finished, served):  # noqa: F811
    """IB reports a completed order with order id 0 - this client's own included. By the
    identity rule that row is "not placed by this client", and no open-order answer lists a
    finished order: left out, the executor's intent would never see the fill of an order
    whose reply was lost across a restart. So the filter stops at the row's status, and at
    an intent reference."""
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, owner=reference or 'orb_theirs', **TYPED_INTO_TWS)
    d.gateway.ends_elsewhere(theirs)
    await d.connect_time_read()
    trade = trade_of(d, theirs)
    _require(d.trader.ended_elsewhere(trade) is True, 'premise: absent from the latest all-clients answer')
    if finished:
        # The completed-order replay reports it filled, with no API order id.
        trade.orderStatus.status, trade.orderStatus.filled = 'Filled', Decimal(40)
        trade.orderStatus.remaining, trade.order.filledQuantity = Decimal(0), Decimal(40)
        d.trader.order_tracker.on_trade(trade, completed=True)

    snapshot = await d.trader.execution_snapshot()

    status = 'Filled' if finished else 'Submitted'
    assert rows_of(snapshot, theirs) == ([(0, 0, status)] if served else [])
    if reference and served:
        row, = [row for row in snapshot['orders'] if row.get('permId') == theirs.permId]
        assert row['clientIntentId'] == 'reply-lost'


@pytest.mark.asyncio
async def test_an_order_this_client_placed_is_never_judged_by_an_answer(desk):  # noqa: F811
    """This client's own stop from an earlier session, listed at connect and - whatever the
    reason - absent from a later answer. IB reports the status of this client's orders to
    it; absence proves nothing, and the row is served. Another client's order beside it
    keeps the read the all-clients form."""
    d = desk(aaa=140)
    ours = d.gateway.other_order(AAA, 'SELL', 100, client_id=OWN, order_id=12, owner='orb_aaa', order_type='STP')
    theirs = await listed_at_connect(d, **API_CLIENT)
    d.gateway.ends_elsewhere(ours)                      # the answer stops listing it; no status says it ended
    since = len(d.gateway.requests)

    snapshot = await d.trader.execution_snapshot()

    assert open_order_requests(d, since) == ['every client']
    assert rows_of(snapshot, ours) == [(OWN, 12, 'Submitted')]
    assert rows_of(snapshot, theirs) == as_working(theirs)


@pytest.mark.asyncio
async def test_an_order_no_recorded_answer_ever_listed_is_served(desk):  # noqa: F811
    """Client 9 places its order after the last answer this Trader recorded, on a connection
    that records no more of them (a request was given up on it); another all-clients read
    delivers the order to ib_async and to the tracker. It is in no answer the Trader holds:
    "not in the latest answer" alone must not retire it."""
    d = desk(aaa=140)
    await d.connect_time_read()                         # recorded: nothing of another client
    await _an_open_order_read_is_given_up(d)
    theirs = d.gateway.other_order(AAA, 'SELL', 40, owner='orb_theirs', **API_CLIENT)
    await asyncio.wait_for(d.ib.reqAllOpenOrdersAsync(), 5)
    _require(rows_of({'orders': d.trader._tracker_rows()}, theirs) == as_working(theirs),
             'premise: the tracker holds the row of the order')

    snapshot = await d.trader.execution_snapshot()

    assert rows_of(snapshot, theirs) == as_working(theirs)


@pytest.mark.asyncio
@pytest.mark.parametrize('answer', ['yes', 1, None, MagicMock()], ids=['text', 'one', 'none', 'a-mock'])
async def test_only_the_bool_true_of_ended_elsewhere_leaves_a_row_out(desk, answer):  # noqa: F811
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **API_CLIENT)
    d.gateway.ends_elsewhere(theirs)
    d.trader.ended_elsewhere = lambda trade: answer

    assert rows_of(await d.trader.execution_snapshot(), theirs) == as_working(theirs)


def test_a_row_whose_identity_is_ambiguous_is_served():
    """An ambiguous row makes the snapshot incomplete; left out, the snapshot would read
    complete. Asked of the row filter itself, with a Trader that calls every order ended."""
    from trader.trading.trading_runtime import Trader
    trader = SimpleNamespace(ended_elsewhere=lambda trade: True)
    row = dict(clientId=OTHER_CLIENT, orderId=THEIRS, permId=7041, status='Submitted', clientIntentId='')

    assert Trader._ended_elsewhere_row(trader, row) is True
    assert Trader._ended_elsewhere_row(trader, dict(row, identityAmbiguous=True)) is False
    assert Trader._ended_elsewhere_row(trader, dict(row, status='Filled')) is False
    assert Trader._ended_elsewhere_row(trader, dict(row, status='Unknown')) is False
    assert Trader._ended_elsewhere_row(trader, dict(row, clientIntentId='an-intent')) is False


# ---------------------------------------------------------------------------
# What changes nothing
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@PLACED_ELSEWHERE
async def test_a_read_that_fails_changes_nothing(desk, placed):  # noqa: F811
    """The all-clients read is not answered: the snapshot says its orders are not complete,
    as it does for a failed own-orders read, the row is served and the view of other clients'
    orders is the one there was."""
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **placed)
    d.gateway.ends_elsewhere(theirs)
    view = d.trader._all_clients_view

    def unanswered():
        raise ConnectionError('socket closed')

    d.ib.reqAllOpenOrdersAsync = unanswered

    snapshot = await d.trader.execution_snapshot()

    assert rows_of(snapshot, theirs) == as_working(theirs)
    assert (snapshot['orders_complete'], snapshot['complete']) == (False, False)
    assert d.trader._all_clients_view is view


@pytest.mark.asyncio
@PLACED_ELSEWHERE
async def test_on_a_connection_that_records_no_all_clients_answer_the_snapshot_is_the_one_it_was(desk, placed):  # noqa: F811
    """A request was given up on this connection: IB's answer names no request, so a later
    "all-clients answer" may be the late answer to it and is not recorded
    (``Trader._no_request_given_up``). No answer could retire a row, so the snapshot asks
    for this client's orders as it always did and serves the row - ended or not."""
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **placed)
    await _an_open_order_read_is_given_up(d)
    d.gateway.ends_elsewhere(theirs)
    since = len(d.gateway.requests)

    snapshot = await d.trader.execution_snapshot()

    assert open_order_requests(d, since) == ['own'], 'an all-clients read whose answer cannot be recorded'
    assert rows_of(snapshot, theirs) == as_working(theirs)
    assert snapshot['complete'] is True
    assert d.trader.ended_elsewhere(trade_of(d, theirs)) is False


@pytest.mark.asyncio
async def test_what_was_recorded_before_a_request_was_given_up_still_leaves_the_row_out(desk):  # noqa: F811
    """The order ended and a clean answer showed it; only then was a request given up. What
    was recorded stays (an order a clean answer no longer listed HAD ended): the row is left
    out, by the own-orders read as well."""
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **API_CLIENT)
    d.gateway.ends_elsewhere(theirs)
    await d.connect_time_read()
    await _an_open_order_read_is_given_up(d)
    since = len(d.gateway.requests)

    snapshot = await d.trader.execution_snapshot()

    assert open_order_requests(d, since) == ['own']
    assert rows_of(snapshot, theirs) == []


@pytest.mark.asyncio
async def test_a_view_of_another_connection_leaves_no_row_out(desk):  # noqa: F811
    """Both answers were taken on the IB object of the old connection. On the new one no
    all-clients answer has listed the order: nothing is known about it there, and its row -
    the tracker outlives a reconnect - is served, as before the rule."""
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **API_CLIENT)
    d.gateway.ends_elsewhere(theirs)
    await d.connect_time_read()
    _require(rows_of(await d.trader.execution_snapshot(), theirs) == [], 'premise: left out on this connection')

    class NewSession:
        """The session after a reconnect: the same socket script, another IB object."""
        def __getattr__(self, name):
            return getattr(d.ib, name)

    d.trader.client.ib = NewSession()

    assert rows_of(await d.trader.execution_snapshot(), theirs) == as_working(theirs)


@pytest.mark.asyncio
@pytest.mark.parametrize('own', [None, True, '7', 7.0], ids=['none', 'a-bool', 'text', 'a-float'])
async def test_a_trader_that_cannot_read_its_own_client_id_reads_its_own_orders_and_leaves_no_row_out(desk, own):  # noqa: F811
    d = desk(aaa=140)
    theirs = await listed_at_connect(d, **API_CLIENT)
    d.gateway.ends_elsewhere(theirs)
    await d.connect_time_read()
    d.trader.trading_runtime_ib_client_id = own
    since = len(d.gateway.requests)

    snapshot = await d.trader.execution_snapshot()

    assert open_order_requests(d, since) == ['own']
    assert rows_of(snapshot, theirs) == as_working(theirs)


@pytest.mark.asyncio
async def test_the_tracker_is_handed_this_clients_orders_only(desk):  # noqa: F811
    """The own-orders answer the snapshot used to read listed this client's orders, and the
    tracker was handed those. Another client's order that IB reports with no order-status
    callback was never a row of the tracker; the all-clients answer does not make it one."""
    d = desk(aaa=140)
    await listed_at_connect(d, **API_CLIENT)
    quiet = d.gateway.other_order(AAA, 'SELL', 10, client_id=OTHER_CLIENT, order_id=42, owner='orb_theirs',
                                  status_callback=False)
    ours = d.gateway.other_order(AAA, 'SELL', 30, client_id=OWN, order_id=12, owner='orb_aaa', order_type='STP',
                                 status_callback=False)
    since = len(d.gateway.requests)

    snapshot = await d.trader.execution_snapshot()

    assert open_order_requests(d, since) == ['every client']
    assert rows_of(snapshot, quiet) == []
    assert rows_of(snapshot, ours) == [(OWN, 12, 'Submitted')], 'this client\'s order was not handed to the tracker'
