import pytest
from ib_async.contract import Contract
from ib_async.order import Order, OrderStatus, Trade


from trader.trading.book import BookSubject


def _make_order(order_id=1):
    order = Order()
    order.orderId = order_id
    order.action = "BUY"
    order.totalQuantity = 100
    return order


def _make_trade(order_id=1):
    order = _make_order(order_id)
    contract = Contract()
    contract.conId = 4391
    contract.symbol = "AMD"
    trade = Trade(contract=contract, order=order)
    return trade


class TestBookSubject:
    def test_add_trade_and_retrieve(self):
        book = BookSubject()
        trade = _make_trade(order_id=10)
        book.add_update_trade(trade)
        retrieved = book.get_trade(10)
        assert retrieved is not None
        assert retrieved.order.orderId == 10

    def test_add_order_and_retrieve(self):
        book = BookSubject()
        order = _make_order(order_id=20)
        book.add_update_trade(order)
        retrieved = book.get_order(20)
        assert retrieved is not None
        assert retrieved.orderId == 20

    def test_get_by_order_id(self):
        book = BookSubject()
        book.add_update_trade(_make_trade(order_id=1))
        book.add_update_trade(_make_trade(order_id=2))
        assert book.get_trade(1) is not None
        assert book.get_trade(2) is not None
        assert book.get_trade(999) is None

    def test_get_nonexistent_returns_none(self):
        book = BookSubject()
        assert book.get_trade(999) is None
        assert book.get_order(999) is None


def _make_trade_with_status(order_id, status):
    trade = _make_trade(order_id)
    trade.orderStatus.status = status
    return trade


class TestOpenOrderCount:
    def test_counts_only_active_orders(self):
        book = BookSubject()
        book.add_update_trade(_make_trade_with_status(1, 'Submitted'))
        book.add_update_trade(_make_trade_with_status(2, 'PreSubmitted'))
        book.add_update_trade(_make_trade_with_status(3, 'Filled'))
        book.add_update_trade(_make_trade_with_status(4, 'Cancelled'))
        # Only the two working orders count against the open-order limit; the
        # book retains all four for the audit log.
        assert book.get_open_order_count() == 2
        assert len(book.get_orders()) == 4

    def test_order_without_status_counts_as_open(self):
        book = BookSubject()
        # An Order-only entry (e.g. from reqAllOrders after reconnect) has no
        # Trade/status; count it conservatively as open.
        book.add_update_trade(_make_order(order_id=50))
        assert book.get_open_order_count() == 1


def test_an_order_with_many_events_is_one_record_in_the_book():
    """ib_async changes one Trade in place; listed once per event, the reply of
    ``get_trades`` grew with the square of the events (TRADER-4, 2026-12-22)."""
    from trader.messaging.clientserver import pack
    book = BookSubject()
    trade = Trade(contract=Contract(conId=1, symbol='AMD'), order=Order(orderId=7, clientId=5),
                  orderStatus=OrderStatus(status='Submitted'))
    for _ in range(50):
        book.on_next(trade)
    assert book.get_trades() == {7: [trade]} and book.get_orders() == {7: [trade.order]}
    once = len(pack(book.get_trades()))
    for _ in range(50):
        book.on_next(trade)
    assert len(pack(book.get_trades())) == once


def test_records_of_their_own_under_one_number_all_stay_newest_first():
    book = BookSubject()
    earlier, later = (Trade(contract=Contract(conId=1), order=Order(orderId=7, clientId=client),
                            orderStatus=OrderStatus(status='Submitted')) for client in (5, 9))
    for seen in (earlier, later, earlier, later, earlier):
        book.on_next(seen)
    assert [id(trade) for trade in book.get_trades()[7]] == [id(earlier), id(later)]
    assert [id(order) for order in book.get_orders()[7]] == [id(earlier.order), id(later.order)]
    assert book.get_trade(7) is earlier
    book.on_next(later)
    assert book.get_trade(7) is later and book.get_order(7) is later.order
