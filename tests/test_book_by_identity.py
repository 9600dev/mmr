"""The book knows an order by who placed it (owner decision 12 of 2026-12-13).

IB knows an order by the API client that placed it and that client's own
order number, or - for an order with no API order number, one placed by hand
in TWS or the mobile app - by its permanent id (``order_identity``). The
book's two history dictionaries are keyed by the BARE order number: they are
the wire type of the ``get_orders`` / ``get_trades`` RPCs and stay as they
are. So client 9's order 17 and this trader's order 17 share one entry
there, and so do all manual orders (order number 0).

Until 2026-12 the open-order count behind ``max_open_orders`` was read from
those dictionaries (BUG-46): orders that share a number were ONE open order,
and the count took the orders of every account the login manages (the book
is filled from an all-clients read).

What is held here:

1. the book keeps, beside the two dictionaries, the latest record of each
   order by identity - and the dictionaries are exactly what they were;
2. the count is the orders of the given account, each once, whose latest
   status is working, uncertain or not known; an order of another client
   that has ended at the broker (``Trader.ended_elsewhere``) is not counted;
   the risk gate's input is that count for the pinned account.

(``cancel-all`` by identity is tests/test_cancel_all_by_identity.py. Rule 3
of the unit - ``cancel N`` finds only this client's order N - is not built:
see the strict marker in tests/test_order_status_tables.py.)

Everything runs the real ``BookSubject`` and ``Trader.gather_risk_inputs``.
"""
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Contract, Order, OrderStatus, Trade

from trader.messaging.clientserver import pack, unpack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.book import BookSubject
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

ACCOUNT, OTHER_ACCOUNT = 'DU_BOOK_IDENTITY', 'DU_SOMEONE_ELSE'
OWN, OTHER, TWS = 7, 9, 0
ACTIVE, UNCERTAIN, ENDED = OrderStatus.ActiveStates, OrderStatus.UncertainStates, OrderStatus.DoneStates
WORKING = sorted(ACTIVE | UNCERTAIN)
AMD = Contract(secType='STK', conId=4391, symbol='AMD', exchange='SMART', currency='USD')


def _trade(order_id, client_id=OWN, status='Submitted', *, perm_id=None, account=ACCOUNT):
    perm_id = 9000 + 10 * order_id + client_id if perm_id is None else perm_id
    order = Order(orderId=order_id, clientId=client_id, permId=perm_id, action='SELL', totalQuantity=10,
                  orderType='STP', auxPrice=20.5, account=account, tif='GTC')
    trade = Trade(AMD, order, OrderStatus(orderId=order_id, clientId=client_id, permId=perm_id, status=status))
    trade.orderStatus.status = status                       # None: a status that was never reported
    return trade


def _identity(trade):
    """The rule, written out a second time: client and number, else the permanent id."""
    order = trade.order
    return (order.clientId, order.orderId) if order.orderId > 0 else ('permId', order.permId)


# ---------------------------------------------------------------------------
# 1. The latest record of each order, beside dictionaries that did not change
# ---------------------------------------------------------------------------

def _add_update_trade_as_it_was(orders, trades, order):
    """``BookSubject.add_update_trade`` as it stood before this unit (89411c5)."""
    if type(order) is Trade:
        if order.order.orderId not in trades: trades[order.order.orderId] = []
        if order.order.orderId not in orders: orders[order.order.orderId] = []
        trades[order.order.orderId] = [order] + trades[order.order.orderId]
        orders[order.order.orderId] = [order.order] + orders[order.order.orderId]
    if type(order) is Order:
        if order.orderId not in orders: orders[order.orderId] = []
        orders[order.orderId] = [order] + orders[order.orderId]


# who placed it and under what number: this client always numbers its orders; another API client's
# numbers collide with ours; an order this client did not place can have no number at all (0).
_placed = st.one_of(st.tuples(st.just(OWN), st.integers(1, 4)),
                    st.tuples(st.sampled_from([OTHER, TWS]), st.integers(0, 4)))
_event = st.tuples(_placed, st.sampled_from(WORKING + sorted(ENDED) + [None]), st.integers(1, 3),
                   st.sampled_from([ACCOUNT, ACCOUNT, OTHER_ACCOUNT, '']), st.booleans())


def _records(events):
    """The records a list of events delivers: a Trade, or (bare) only its Order."""
    out = []
    for (client_id, order_id), status, perm, account, bare in events:
        trade = _trade(order_id, client_id, status, perm_id=perm if order_id == 0 else 100 * client_id + order_id,
                       account=account)
        out.append(trade.order if bare else trade)
    return out


@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(events=st.lists(_event, max_size=14))
def test_the_wire_dictionaries_are_exactly_what_they_were(events):
    """Over any sequence of book events - own, other-client and manual orders,
    Trades and bare Orders, in any order of arrival - ``get_orders`` /
    ``get_trades`` / ``get_book`` hold the same objects under the same bare
    numbers in the same sequence as before the book knew identities."""
    book, orders, trades = BookSubject(), {}, {}
    for record in _records(events):
        book.add_update_trade(record)
        _add_update_trade_as_it_was(orders, trades, record)

    assert list(book.get_orders()) == list(orders) and list(book.get_trades()) == list(trades)
    for number in orders:
        assert len(book.get_orders()[number]) == len(orders[number])
        assert all(a is b for a, b in zip(book.get_orders()[number], orders[number]))
    for number in trades:
        assert len(book.get_trades()[number]) == len(trades[number])
        assert all(a is b for a, b in zip(book.get_trades()[number], trades[number]))
    assert book.get_book() == (book.get_trades(), book.get_orders())
    assert all(type(number) is int for number in book.get_orders())


def test_the_wire_reply_of_get_orders_is_still_keyed_by_the_bare_number():
    book = BookSubject()
    for trade in (_trade(17), _trade(17, OTHER), _trade(0, TWS, perm_id=11), _trade(0, TWS, perm_id=12)):
        book.on_next(trade)
    service = SimpleNamespace(book=book)

    orders = ext_unpack_roundtrip(TraderServiceApi(service).get_orders())
    trades = ext_unpack_roundtrip(TraderServiceApi(service).get_trades())

    assert sorted(orders) == [0, 17] and sorted(trades) == [0, 17]
    assert [order.clientId for order in orders[17]] == [OTHER, OWN]        # newest first, as ever
    assert [order.permId for order in orders[0]] == [12, 11]


def ext_unpack_roundtrip(value):
    """``value`` as the RPC caller receives it: through the wire's own encoding."""
    return unpack(pack(value))


def test_the_book_holds_the_latest_record_of_each_order_by_who_the_order_is():
    book = BookSubject()
    ours, theirs = _trade(17), _trade(17, OTHER)
    first_manual, second_manual = _trade(0, TWS, perm_id=11), _trade(0, TWS, perm_id=12)
    for trade in (ours, theirs, first_manual, second_manual):
        book.add_update_trade(trade)
    filled = _trade(17, status='Filled')                    # a later observation of OUR 17
    book.add_update_trade(filled)

    latest = book.latest_by_identity()

    assert list(latest) == [(OWN, 17), (OTHER, 17), ('permId', 11), ('permId', 12)]      # as they first arrived
    assert latest[(OWN, 17)] == (filled.order, filled) and latest[(OWN, 17)][1] is filled
    assert latest[(OTHER, 17)][1] is theirs and latest[('permId', 11)][1] is first_manual
    assert book.order_of(OWN, 17) is filled.order and book.order_of(OTHER, 17) is theirs.order
    # the bare number shows whoever came last; the identity never does
    assert book.get_order(17) is filled.order and book.get_trade(0) is second_manual


def test_order_of_never_answers_with_an_order_another_client_placed_or_with_a_manual_one():
    book = BookSubject()
    book.add_update_trade(_trade(12, OTHER))
    book.add_update_trade(_trade(0, TWS, perm_id=11))
    book.add_update_trade(_trade(0, OWN, perm_id=13))       # carries our client id and NO order number
    assert book.order_of(OWN, 12) is None
    assert book.order_of(OWN, 0) is None and book.order_of(TWS, 0) is None
    assert book.order_of('permId', 11) is None and book.order_of(OWN, 999) is None
    bare = Order(orderId=5, clientId=OWN, action='BUY', totalQuantity=1)
    book.add_update_trade(bare)                             # an Order that never had a Trade
    assert book.order_of(OWN, 5) is bare and book.latest_by_identity()[(OWN, 5)] == (bare, None)


# ---------------------------------------------------------------------------
# 2. The count: the account's orders, each once
# ---------------------------------------------------------------------------

@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(events=st.lists(_event.filter(lambda event: not event[4]), max_size=14))
def test_the_count_is_the_orders_of_the_account_that_have_not_ended_each_once(events):
    """For any sequence of order events: the count for an account is the
    number of distinct orders - by identity - stated for it (or for no
    account) whose LATEST status is working, uncertain or not known. Without
    an account it is every account's, as it was."""
    book, latest = BookSubject(), {}
    for trade in _records(events):
        book.add_update_trade(trade)
        latest[_identity(trade)] = trade

    def counted(trade, account):
        open_ = trade.orderStatus.status is None or trade.orderStatus.status in ACTIVE | UNCERTAIN
        return open_ and (account is None or trade.order.account in ('', account))

    for account in (ACCOUNT, OTHER_ACCOUNT, None):
        assert book.get_open_order_count(account) == sum(counted(trade, account) for trade in latest.values())
    assert book.get_open_order_count() == book.get_open_order_count(None) == book.get_open_order_count('')


def test_an_order_stated_for_another_account_is_not_counted_and_one_that_states_none_is():
    book = BookSubject()
    book.add_update_trade(_trade(1))
    book.add_update_trade(_trade(2, account=OTHER_ACCOUNT))
    book.add_update_trade(_trade(3, account=''))
    assert book.get_open_order_count(ACCOUNT) == 2
    assert book.get_open_order_count(OTHER_ACCOUNT) == 2
    assert book.get_open_order_count() == 3


def test_the_count_is_filtered_by_account_and_never_by_who_placed_the_order():
    # Another API client's order and a manual order of the PINNED account hold a slot each.
    book = BookSubject()
    for trade in (_trade(1), _trade(1, OTHER), _trade(0, TWS, perm_id=11), _trade(0, TWS, perm_id=12)):
        book.add_update_trade(trade)
    assert book.get_open_order_count(ACCOUNT) == 4


@pytest.mark.parametrize('status', [None] + WORKING)
def test_an_order_whose_status_is_working_uncertain_or_not_known_is_counted(status):
    book = BookSubject()
    book.add_update_trade(_trade(0, TWS, status, perm_id=11))
    book.add_update_trade(_trade(0, TWS, status, perm_id=12))
    assert book.get_open_order_count(ACCOUNT) == 2


def test_an_order_that_has_ended_elsewhere_is_not_counted():
    book = BookSubject()
    gone, there, ours = _trade(0, TWS, perm_id=11), _trade(0, TWS, perm_id=12), _trade(1)
    for trade in (gone, there, ours):
        book.add_update_trade(trade)
    asked = []

    def ended_elsewhere(trade):
        asked.append(trade)
        return trade is gone

    assert book.get_open_order_count(ACCOUNT, ended_elsewhere) == 2
    assert book.get_open_order_count(ACCOUNT) == 3          # nobody to ask: it counts, as it always did
    assert all(type(trade) is Trade for trade in asked)
    # only True releases a slot: an answer that is not one keeps the order counted
    assert book.get_open_order_count(ACCOUNT, lambda trade: 'yes') == 3


# ---------------------------------------------------------------------------
# The Trader: what the risk gate and the pulse read
# ---------------------------------------------------------------------------

class _Session:
    """``ib.cancelOrder`` as ib_async implements it, minus the socket."""

    def __init__(self):
        self.sent: list = []
        self.unknown: set = set()

    def cancelOrder(self, order):
        self.sent.append(order)
        return None if order.orderId in self.unknown else SimpleNamespace(order=order)

    def isConnected(self):
        return True

    def accountValues(self):
        return [SimpleNamespace(account=ACCOUNT, tag='NetLiquidation', currency='USD', value='100000')]


def _runtime(*trades, own=OWN):
    trader = object.__new__(Trader)
    trader.ib_account = ACCOUNT
    trader.trading_runtime_ib_client_id = own
    trader.book = BookSubject()
    session = _Session()
    trader.client = SimpleNamespace(ib=session)
    trader.executioner = TradeExecutioner()
    trader.executioner.connect(trader)
    for trade in trades:
        trader.book.on_next(trade)
    return trader, session


def _the_latest_all_clients_answer_lists(trader, *trades, seen):
    """This connection's view of the orders this client did not place, as
    ``Trader._record_all_clients_answer`` keeps it: every order any complete
    answer listed (``seen``), and what the latest one lists."""
    trader._all_clients_view = (trader.client.ib, frozenset(_identity(trade) for trade in seen),
                                frozenset(_identity(trade) for trade in trades))


def test_the_risk_gate_reads_the_pinned_accounts_orders_each_once():
    """Two clients' orders of one number and two manual orders are four open
    orders (they were two); an order of another account of the login is none
    (it was one); a manual order the latest all-clients answer no longer
    lists is none."""
    ours, theirs = _trade(17), _trade(17, OTHER)
    manual, second, gone = (_trade(0, TWS, perm_id=perm) for perm in (11, 12, 13))
    elsewhere = _trade(18, OTHER, account=OTHER_ACCOUNT)
    trader, _ = _runtime(ours, theirs, manual, second, gone, elsewhere)
    assert trader.gather_risk_inputs().open_order_count == 5        # no all-clients view yet: `gone` counts

    _the_latest_all_clients_answer_lists(trader, theirs, manual, second, elsewhere,
                                         seen=[theirs, manual, second, gone, elsewhere])

    assert trader.gather_risk_inputs().open_order_count == 4
    assert trader.book.get_open_order_count() == 6                  # the book itself forgot nothing
