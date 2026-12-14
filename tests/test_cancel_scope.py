"""Which orders an operator cancel reaches: ``cancel`` and ``cancel-all``.

``mmr cancel N`` and ``mmr cancel-all`` end in ``Trader.cancel_order`` /
``Trader.cancel_all`` and from there in ``TradeExecutioner.cancel_order_id``,
which looks the id up in the session's order book and hands the ``Order`` to
``ib.cancelOrder``. IB's cancel request carries an order id and nothing else,
and it is written on OUR connection: whatever id is sent is cancelled in THIS
client's id space. So the only thing standing between "cancel 12" and a
cancel landing on an order of ours that merely shares a number with someone
else's is the client-id comparison in ``cancel_order_id`` -- and until this
file no test executed it (the shared review fake has a ``MagicMock`` book, so
every cancel there takes the refusal branch), and ``Trader.cancel_all`` was
executed by no test at all.

Everything here runs the real ``Trader.cancel_order`` / ``cancel_all``, the
real ``TradeExecutioner.cancel_order_id``, the real ``TraderServiceApi`` reply
and a real ``BookSubject`` fed the way the service feeds it (``on_next``).
Only ``ib.cancelOrder`` is replaced, by a recorder that answers as ib_async
does: the Trade for an order the session knows, ``None`` otherwise.

The book holds what an all-clients open-order read delivers at connect: this
client's orders (client id 7 here), another API client's (9), and manual TWS
orders (client id 0, order id 0). An order is a stop, a trailing stop, a
limit or a market order that has not filled: a cancel goes by the number,
whatever the order is.
"""
import logging
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Contract, Order, OrderStatus, Trade

from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.book import BookSubject
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

ACCOUNT = 'DU_CANCEL_SCOPE'
OWN, OTHER, TWS = 7, 9, 0
WORKING = ('Submitted', 'PreSubmitted', 'PendingSubmit')
ENDED = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
KINDS = ('STP', 'TRAIL', 'LMT', 'MKT')
_PRICE = {'STP': {'auxPrice': 20.5}, 'TRAIL': {'trailingPercent': 5.0}, 'LMT': {'lmtPrice': 31.25}, 'MKT': {}}

AMD = Contract(secType='STK', conId=4391, symbol='AMD', exchange='SMART', currency='USD')
BHP = Contract(secType='STK', conId=4036812, symbol='BHP', exchange='ASX', currency='AUD')


def _trade(order_id, client_id=OWN, status='Submitted', *, contract=AMD, action='SELL', quantity=10,
           owner='orb_amd', kind='STP'):
    order = Order(orderId=order_id, clientId=client_id, permId=9000 + 10 * order_id + client_id,
                  action=action, totalQuantity=quantity, orderType=kind,
                  account=ACCOUNT, orderRef=owner, tif='GTC', **_PRICE[kind])
    return Trade(contract, order, OrderStatus(orderId=order_id, clientId=client_id, status=status,
                                              remaining=quantity))


class _Session:
    """``ib.cancelOrder`` as ib_async implements it, minus the socket.

    The request is recorded; the answer is the Trade the session holds for
    that (clientId, orderId), or ``None`` for an order it has never heard of
    (ib_async logs "Unknown orderId" and returns ``None`` -- e.g. an order
    this client placed before a reconnect).
    """

    def __init__(self):
        self.sent: list = []
        self.known: dict = {}

    def cancelOrder(self, order):
        self.sent.append(order)
        return self.known.get((order.clientId, order.orderId))


def _runtime(*trades, unknown_to_the_session=()):
    """A real Trader / executioner / book around a recording broker session.

    ``trades`` reach the book in the order given, as broker events do.
    """
    trader = object.__new__(Trader)
    trader.ib_account = ACCOUNT
    trader.trading_runtime_ib_client_id = OWN
    trader.book = BookSubject()
    session = _Session()
    trader.client = SimpleNamespace(ib=session)
    trader.executioner = TradeExecutioner()
    trader.executioner.connect(trader)
    for trade in trades:
        trader.book.on_next(trade)
        if trade.order.orderId not in unknown_to_the_session:
            session.known[(trade.order.clientId, trade.order.orderId)] = trade
    return trader, session


def _identities(orders):
    return [(order.clientId, order.orderId) for order in orders]


def _are(sent, *orders):
    """The broker was handed exactly these Order OBJECTS, in this sequence."""
    return len(sent) == len(orders) and all(a is b for a, b in zip(sent, orders))


# ---------------------------------------------------------------------------
# cancel <id>
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('kind', KINDS)
def test_cancelling_an_own_working_order_sends_exactly_that_order_once(kind):
    mine, bystander = _trade(11, kind=kind), _trade(12, contract=BHP, action='BUY', owner='global', kind='LMT')
    trader, session = _runtime(mine, bystander)

    answer = trader.cancel_order(11)

    assert answer is mine
    assert _are(session.sent, mine.order), 'the cancel must carry the very Order the book holds for that id'
    reply = TraderServiceApi(trader).cancel_order(12)
    assert reply.is_success() and reply.obj is bystander
    assert _identities(session.sent) == [(OWN, 11), (OWN, 12)]


@pytest.mark.parametrize('client_id,order_id,what', [
    (OTHER, 13, "another API client's order"),
    (TWS, 0, 'a manual TWS order, which has no order id'),
    (TWS, 14, "an order of API client 0"),
])
def test_cancelling_an_order_this_client_did_not_place_sends_nothing_and_says_why(
        caplog, client_id, order_id, what):
    """IB would apply a cancel written on our connection to OUR order of that
    number, so a foreign order must never reach ``ib.cancelOrder``."""
    foreign = _trade(order_id, client_id, owner='')
    trader, session = _runtime(_trade(11), foreign)

    with caplog.at_level(logging.ERROR):
        answer = trader.cancel_order(order_id)
        reply = TraderServiceApi(trader).cancel_order(order_id)

    assert answer is None, f'{what} was reported as cancelled'
    assert session.sent == [], f'a cancel was sent for {what}'
    assert not reply.is_success(), 'the RPC reply must say the cancel was not sent'
    # Two requests in a row for the same cancel: it is explained in the log ONCE. (Until BUG-271's
    # repair this required a line per request - which for a strategy close waiting on its stop is an
    # ERROR a second. The second request is still answered, with the same words: below.)
    refusals = [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]
    assert len(refusals) == 1 and 'client_id is different' in refusals[0], (
        f'the refusal is not explained: {refusals}')
    # ... and the reply says it too (BUG-234: it was a failure with no text, "Cancel failed: None").
    whose = f'placed by API client {client_id}' if order_id else 'placed by hand in TWS'
    assert f'order {order_id} was NOT cancelled' in reply.error and whose in reply.error, reply.error
    assert 'not by MMR' in reply.error and 'nothing was sent' in reply.error, reply.error
    # While the book is keyed by the bare number, an order of ours of that number is out of reach
    # behind it (BUG-46). A manual order has no number an order of ours could share.
    assert ('cannot be reached behind it' in reply.error) == bool(order_id), reply.error


def test_cancelling_an_order_id_the_book_has_never_seen_sends_nothing():
    trader, session = _runtime(_trade(11))

    assert trader.cancel_order(999) is None
    reply = TraderServiceApi(trader).cancel_order(999)
    assert not reply.is_success()
    assert session.sent == []
    assert 'no order 999 is known to this trader session' in reply.error, reply.error       # BUG-234
    assert 'order 999 was NOT cancelled' in reply.error and 'nothing was sent' in reply.error


def test_a_cancel_the_broker_session_does_not_know_is_reported_as_failed():
    """ib_async answers ``None`` for an order the current session does not
    track. The request has been written; the reply must not claim a cancel."""
    trader, session = _runtime(_trade(11), unknown_to_the_session={11})

    reply = TraderServiceApi(trader).cancel_order(11)

    assert _identities(session.sent) == [(OWN, 11)]
    assert not reply.is_success()
    # BUG-234: the reply names the case - and does not say that nothing was sent: a request was.
    assert 'the cancel for order 11 was written' in reply.error, reply.error
    assert 'does not track the order' in reply.error and 'nothing was sent' not in reply.error


def _placed_by(numbers):
    """Who placed an order and under what number. An order of this client
    always carries one (1 and up). Another API client numbers its own from 1
    too, so the numbers collide; and an order this client did not place can
    be reported with no number at all (0): a manual TWS order always is."""
    return st.one_of(st.tuples(st.just(OWN), numbers), st.tuples(st.just(OWN), numbers),
                     st.tuples(st.sampled_from([OTHER, TWS]), st.one_of(st.just(0), numbers, numbers)))


_arrival = st.tuples(_placed_by(st.integers(min_value=1, max_value=4)), st.sampled_from(WORKING + ENDED),
                     st.sampled_from(KINDS))


@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(arrivals=st.lists(_arrival, min_size=1, max_size=10),
       requested=st.integers(min_value=0, max_value=5))
def test_a_cancel_only_ever_names_this_clients_order_of_the_requested_number(arrivals, requested):
    """For ALL books -- including numbers that collide across client ids and
    orders that have no number -- the order handed to the broker carries this
    client's id and the requested number, or nothing is handed over.

    When no order of this client carries that number, nothing is handed
    over. When the newest entry under it is this client's WORKING order, that
    order IS handed over: the guard may not be satisfied by never
    cancelling.

    Not stated here: what a cancel of an order that has already ended should
    do (BUG-50), and what happens to this client's order when ANOTHER
    client's order of the same number reached the book after it -- today it
    is refused, because the book is keyed by the bare number (BUG-46)."""
    trades = [_trade(order_id, client_id, status, kind=kind) for (client_id, order_id), status, kind in arrivals]
    trader, session = _runtime(*trades)

    answer = trader.cancel_order(requested)

    assert all(order.clientId == OWN and order.orderId == requested for order in session.sent), (
        f'cancel {requested} was sent for {_identities(session.sent)}')
    assert len(session.sent) <= 1
    under_the_number = [trade for trade in trades if trade.order.orderId == requested]
    if not any(trade.order.clientId == OWN for trade in under_the_number):
        assert session.sent == [] and answer is None, (
            f'no order of this client is numbered {requested}, yet {_identities(session.sent)} was sent')
    elif under_the_number[-1].order.clientId == OWN and under_the_number[-1].orderStatus.status in WORKING:
        newest = under_the_number[-1]
        assert _are(session.sent, newest.order)
        assert answer is newest


# ---------------------------------------------------------------------------
# cancel-all
# ---------------------------------------------------------------------------

def test_cancel_all_cancels_every_own_working_order_and_reports_them():
    stops = [_trade(1), _trade(2, status='PreSubmitted', contract=BHP, action='BUY', kind='TRAIL'),
             _trade(5, owner='global', kind='MKT'), _trade(6, owner='', kind='LMT')]
    trader, session = _runtime(*stops)

    result = TraderServiceApi(trader).cancel_all()

    assert _are(session.sent, *[trade.order for trade in stops]), (
        f'cancels sent for {_identities(session.sent)}, the book holds working orders 1, 2, 5 and 6')
    assert result.is_success(), result.error
    assert result.obj == [1, 2, 5, 6]


def test_cancel_all_reports_an_order_it_could_not_cancel():
    """One working order whose cancel the broker session cannot place: the
    answer -- the one the RPC caller receives -- is a failure naming it, and
    the other order was still cancelled."""
    trader, session = _runtime(_trade(1), _trade(2), unknown_to_the_session={2})

    result = TraderServiceApi(trader).cancel_all()

    assert _identities(session.sent) == [(OWN, 1), (OWN, 2)]
    assert not result.is_success(), 'a cancel that did not go through was reported as success'
    assert '[2]' in str(result.error), result.error


def test_cancel_all_never_sends_a_cancel_for_an_order_this_client_did_not_place():
    """The book is loaded from an all-clients read at connect, so it holds
    other clients' orders and manual TWS orders. None of them may be named on
    our connection -- 13 here is also the number of nothing we own, 0 is no
    order id at all."""
    mine = _trade(1)
    trader, session = _runtime(mine, _trade(13, OTHER, owner=''), _trade(0, TWS, owner=''),
                               _trade(2, OTHER, contract=BHP))

    trader.cancel_all()

    assert _are(session.sent, mine.order), f'cancels sent for {_identities(session.sent)}'


_book_entry = st.tuples(_placed_by(st.integers(min_value=1, max_value=6)), st.sampled_from(WORKING),
                        st.sampled_from(KINDS))


@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(entries=st.lists(_book_entry, min_size=0, max_size=8, unique_by=lambda entry: entry[0][1]))
def test_cancel_all_reaches_every_own_working_order_and_no_one_elses(entries):
    """For ALL books of working orders with distinct numbers: every order
    this client placed is sent to the broker exactly once, and nothing else
    is. When the book holds nobody else's order, the reply the RPC caller
    receives is a success listing exactly those numbers. (What the reply says
    beside another client's order is BUG-50, below; colliding numbers are the
    cancel-by-id property above.)"""
    trades = [_trade(order_id, client_id, status, kind=kind) for (client_id, order_id), status, kind in entries]
    trader, session = _runtime(*trades)

    result = TraderServiceApi(trader).cancel_all()

    own = [trade.order for trade in trades if trade.order.clientId == OWN]
    assert sorted(_identities(session.sent)) == sorted(_identities(own))
    assert all(any(sent is order for sent in session.sent) for order in own)
    if len(own) == len(trades):
        assert result.is_success() and sorted(result.obj) == sorted(order.orderId for order in own), (
            f'the book holds only this client\'s working orders, yet the reply is {result.error or result.obj}')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-50: cancel_all walks every order the book has ever held, so an order that already '
    'Filled or was Cancelled is sent a cancel and counted as cancelled'))
@pytest.mark.parametrize('ended', ENDED)
def test_cancel_all_sends_nothing_for_an_order_that_has_already_ended(ended):
    working = _trade(1)
    trader, session = _runtime(working, _trade(2, status=ended))

    result = trader.cancel_all()

    assert _are(session.sent, working.order), (
        f'cancels sent for {_identities(session.sent)}; order 2 is {ended}')
    assert result.is_success() and result.obj == [1]


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-50: one order of another client (or a manual TWS order) in the book makes cancel_all '
    'report failure although every order it may cancel was cancelled'))
@pytest.mark.parametrize('client_id,order_id', [(OTHER, 3), (TWS, 0)])
def test_cancel_all_is_not_failed_by_an_order_it_may_not_cancel(client_id, order_id):
    working = _trade(1)
    trader, session = _runtime(working, _trade(order_id, client_id, owner=''))

    result = trader.cancel_all()

    assert _are(session.sent, working.order)
    assert result.is_success(), f'cancel-all reported: {result.error}'
    assert result.obj == [1]
