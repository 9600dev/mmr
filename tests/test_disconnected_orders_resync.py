"""An order the previous session left ``Disconnected`` stops counting once
the new session's open-order read does not list it (BUG-46, the outage half;
owner decision 11 of 2026-12-13: "old-session Disconnected orders stop
counting once the new session's read completes").

A dropped socket marks every live order ``Disconnected`` and the book counts
that status as open - rightly: nobody knows. The reconnect builds a fresh IB,
the same book subscribes to it and ``Trader.setup_subscriptions`` feeds it
every order of the all-clients open-order read. An order that ended during
the outage is not in that answer; its last record in the book stayed
``Disconnected`` and it was counted open until the service restarted, so
``max_open_orders`` filled with orders that no longer existed.

The rules held here:

1. when a COMPLETE all-clients read of the current connection has been taken
   in (``BookSubject.resync``), an order whose latest record is
   ``Disconnected`` and which the read does not list stops counting;
2. it counts again the moment the book sees it with any other status;
3. a read that fails, times out, is still unanswered, or may be another
   request's answer releases nothing;
4. nothing else about the order changes: it stays in the book and in the
   ``get_trades`` / ``get_orders`` replies with its ``Disconnected`` record.

"Lists" is by who an order is (``order_identity``): another client's order
of the same number neither keeps ours counted nor is taken for it.

The book's part is tested on a ``BookSubject`` alone and by a property over
sequences of observations, socket drops and reads beside a model; the
Trader's part through the real ``Trader.connect()`` and
``Trader.setup_subscriptions`` on a real ib_async ``IB``
(tests/trader_connect_harness.py): two orders working, the socket drops, one
ends during the outage, the reconnect's read lists the other.

Exits: the count is an opening-policy input and no exit reads it;
tests/test_exits_beside_orders_released_by_the_resync.py sends every kind of
exit beside released orders.
"""
import logging

import pytest
from hypothesis import given, settings, strategies as st
from ib_async import Order, OrderStatus, Stock, Trade

from trader.trading.book import BookSubject
from trader_connect_harness import PAPER_ACCOUNT, POSITIONS, WORKING_ORDERS, Stage

ACCOUNT = 'DU_REVIEW_FAKE'
OWN, OTHER_CLIENT = 7, 9
ACTIVE = frozenset({'PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel',
                    'ValidationError', 'ApiUpdate'})
DONE = frozenset({'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'})
DROPPED = 'Disconnected'


def _trade(order_id, status, *, client_id=OWN, perm_id=0) -> Trade:
    order = Order(orderId=order_id, clientId=client_id, permId=perm_id, action='SELL', totalQuantity=1,
                  orderType='STP', auxPrice=9.0, account=ACCOUNT, tif='GTC')
    return Trade(Stock('AUDIT', 'SMART', 'USD', conId=100 + order_id), order,
                 OrderStatus(orderId=order_id, clientId=client_id, permId=perm_id, status=status))


def _dropped_book(*order_ids) -> BookSubject:
    """A book whose orders were working when the socket dropped."""
    book = BookSubject()
    for order_id in order_ids:
        book.on_next(_trade(order_id, 'PreSubmitted'))
        book.on_next(_trade(order_id, DROPPED))
    return book


# ---------------------------------------------------------------------------
# The book
# ---------------------------------------------------------------------------

class TestRule1ACompletedReadThatDoesNotListIt:
    def test_before_any_read_a_disconnected_order_counts(self):
        assert _dropped_book(41, 42).get_open_order_count() == 2

    def test_the_order_the_read_does_not_list_stops_counting_and_the_listed_one_counts(self):
        book = _dropped_book(41, 42)
        released = book.resync([_trade(42, 'PreSubmitted')])
        assert released == [(OWN, 41)]
        assert book.get_open_order_count() == 1

    def test_a_read_that_lists_nothing_releases_every_disconnected_order(self):
        book = _dropped_book(41, 42)
        assert book.resync([]) == [(OWN, 41), (OWN, 42)]
        assert book.get_open_order_count() == 0

    def test_only_a_disconnected_order_is_released(self):
        # An order whose last word is a working status, or none at all, is
        # not judged by its absence from a read: only what a dropped socket
        # left behind is.
        book = BookSubject()
        book.on_next(_trade(41, 'Submitted'))
        book.on_next(_trade(42, 'PendingSubmit'))
        unreported = _trade(43, 'Submitted')
        unreported.orderStatus.status = None
        book.on_next(unreported)
        book.on_next(Order(orderId=44, clientId=OWN, action='BUY', totalQuantity=1))      # an Order with no Trade
        assert book.resync([]) == []
        assert book.get_open_order_count() == 4

    def test_a_listed_order_is_kept_whatever_its_record_says(self):
        # The read lists it: it is open at the broker. Held twice over - the
        # listed record usually carries a working status, but it is the
        # LISTING that keeps the order counted: a bare Order has no status,
        # and a Trade of a session whose socket has just dropped again says
        # `Disconnected` itself.
        book = _dropped_book(41, 42)
        assert book.resync([Order(orderId=41, clientId=OWN, action='SELL', totalQuantity=1),
                            _trade(42, DROPPED)]) == []
        assert book.get_open_order_count() == 2

    def test_a_second_read_does_not_release_the_same_order_twice(self):
        book = _dropped_book(41)
        assert book.resync([]) == [(OWN, 41)]
        assert book.resync([]) == []
        assert book.get_open_order_count() == 0

    def test_the_listed_orders_are_fed_to_the_book_and_to_its_observers(self):
        book, seen = _dropped_book(41), []
        book.subscribe(on_next=seen.append)
        listed = [_trade(42, 'Submitted'), _trade(43, 'PreSubmitted')]
        book.resync(iter(listed))                                  # any iterable
        assert seen == listed
        assert book.get_trade(42) is listed[0] and book.get_trade(43) is listed[1]
        assert book.get_open_order_count() == 2


class TestRule2ObservedAgain:
    @pytest.mark.parametrize('status', sorted(ACTIVE))
    def test_a_late_working_status_counts_it_again(self, status):
        book = _dropped_book(41)
        book.resync([])
        assert book.get_open_order_count() == 0
        book.on_next(_trade(41, status))
        assert book.get_open_order_count() == 1

    def test_and_it_stays_counted_through_the_next_drop(self):
        # The mark does not outlive the observation that cleared it: the
        # order is working again, the socket drops again, nobody knows.
        book = _dropped_book(41)
        book.resync([])
        book.on_next(_trade(41, 'Submitted'))
        book.on_next(_trade(41, DROPPED))
        assert book.get_open_order_count() == 1

    def test_a_later_read_that_lists_it_counts_it_again(self):
        book = _dropped_book(41, 42)
        book.resync([])
        assert book.resync([_trade(41, 'Submitted')]) == []
        assert book.get_open_order_count() == 1

    def test_a_later_read_that_lists_it_as_a_bare_order_counts_it_again(self):
        book = _dropped_book(41)
        book.resync([])
        book.resync([Order(orderId=41, clientId=OWN, action='SELL', totalQuantity=1)])
        assert book.get_open_order_count() == 1

    @pytest.mark.parametrize('status', sorted(DONE))
    def test_a_late_final_status_leaves_it_uncounted_by_its_status(self, status):
        book = _dropped_book(41)
        book.resync([])
        book.on_next(_trade(41, status))
        assert book.get_open_order_count() == 0

    def test_a_status_written_into_the_record_without_an_event_counts(self):
        # ib_async mutates a Trade in place. A released order whose record no
        # longer says `Disconnected` is counted by what it says.
        book = _dropped_book(41)
        book.resync([])
        book.get_trade(41).orderStatus.status = 'Submitted'
        assert book.get_open_order_count() == 1

    def test_another_disconnected_record_of_a_released_order_changes_nothing(self):
        book = _dropped_book(41)
        book.resync([])
        book.on_next(_trade(41, DROPPED))
        assert book.get_open_order_count() == 0


class TestRule3AReadThatFails:
    def test_a_read_that_raises_part_way_releases_nothing(self):
        book = _dropped_book(41, 42, 43)

        def answer():
            yield _trade(42, 'Submitted')
            raise TimeoutError('the open-order read was given up on')

        with pytest.raises(TimeoutError):
            book.resync(answer())
        assert book.get_open_order_count() == 3
        assert book.resync([_trade(42, 'Submitted')]) == [(OWN, 41), (OWN, 43)]      # the next complete one does


class TestRule4NothingElseChanges:
    def test_a_released_order_stays_in_the_book_with_its_disconnected_record(self):
        book, plain = _dropped_book(41, 42), BookSubject()
        for observations in reversed(list(book.get_trades().values())):
            for trade in reversed(observations):
                plain.add_update_trade(trade)                      # the same observations, no read
        before_trades = {order_id: list(trades) for order_id, trades in book.get_trades().items()}
        before_orders = {order_id: list(orders) for order_id, orders in book.get_orders().items()}
        book.resync([])
        assert book.get_trades() == before_trades and book.get_orders() == before_orders
        assert book.get_trade(41).orderStatus.status == DROPPED
        assert book.get_order(41) is before_orders[41][0]
        assert book.order_of(OWN, 41) is before_orders[41][0]
        # ... and `cancel-all` still reads it as an order that has not ended
        # (it sends its cancel; the broker answers that it does not know it).
        assert [key for key, (order, trade) in book.latest_by_identity().items()
                if trade.orderStatus.status == DROPPED] == [(OWN, 41), (OWN, 42)]
        assert [log.orderId for log in book.get_trade_log()] == [log.orderId for log in plain.get_trade_log()]

    def test_the_account_filter_and_the_other_clients_rule_still_apply_to_what_counts(self):
        book = _dropped_book(41, 42)
        book.resync([_trade(42, 'Submitted')])
        assert book.get_open_order_count(ACCOUNT) == 1
        assert book.get_open_order_count('DU_ANOTHER') == 0
        assert book.get_open_order_count(ACCOUNT, lambda trade: True) == 0
        assert book.get_open_order_count(ACCOUNT, lambda trade: False) == 1


class TestListedIsByWhoAnOrderIs:
    def test_another_clients_order_of_the_same_number_does_not_keep_ours_counted(self):
        book = _dropped_book(17)
        assert book.resync([_trade(17, 'Submitted', client_id=OTHER_CLIENT, perm_id=12)]) == [(OWN, 17)]
        assert book.get_open_order_count() == 1                    # theirs

    def test_our_listed_order_does_not_keep_another_clients_of_the_same_number(self):
        book = _dropped_book(17)
        book.on_next(_trade(17, 'Submitted', client_id=OTHER_CLIENT, perm_id=12))
        book.on_next(_trade(17, DROPPED, client_id=OTHER_CLIENT, perm_id=12))
        assert book.resync([_trade(17, 'Submitted')]) == [(OTHER_CLIENT, 17)]
        assert book.get_open_order_count() == 1                    # ours

    def test_manual_orders_are_told_apart_by_their_permanent_id(self):
        book = BookSubject()
        for perm_id in (11, 12):
            book.on_next(_trade(0, DROPPED, client_id=0, perm_id=perm_id))
        assert book.resync([_trade(0, 'Submitted', client_id=0, perm_id=12)]) == [('permId', 11)]
        assert book.get_open_order_count() == 1

    def test_an_order_nothing_names_is_never_released(self):
        # No API order id and no permanent id: "not in the list" cannot be
        # said of an order that has no name. It counts, as it always did.
        book = BookSubject()
        book.on_next(_trade(0, DROPPED, client_id=0, perm_id=0))
        assert book.resync([]) == []
        assert book.get_open_order_count() == 1


# ---------------------------------------------------------------------------
# The property: any sequence of observations, drops and reads, beside a model
# ---------------------------------------------------------------------------

# Four orders: two of this client, another client's order that shares a
# number with one of them, and a manual order.
ORDERS = {'a': dict(order_id=1), 'b': dict(order_id=2), 'c': dict(order_id=1, client_id=OTHER_CLIENT, perm_id=31),
          'm': dict(order_id=0, client_id=0, perm_id=50)}
IDENTITY = {'a': (OWN, 1), 'b': (OWN, 2), 'c': (OTHER_CLIENT, 1), 'm': ('permId', 50)}
_names = st.sampled_from(sorted(ORDERS))
_subsets = st.lists(_names, unique=True, max_size=len(ORDERS))
_steps = st.one_of(
    st.tuples(st.just('status'), _names, st.sampled_from(sorted(ACTIVE | DONE))),
    st.tuples(st.just('drop')),
    st.tuples(st.just('read'), _subsets),
    st.tuples(st.just('read raises'), _subsets),
)


@settings(max_examples=300, deadline=None)
@given(st.lists(_steps, max_size=14))
def test_an_order_is_released_only_by_a_completed_read_that_does_not_list_it(steps):
    """``book`` is driven as the service drives it (events, then ``resync``
    for a read); ``plain`` gets the same observations with no read taken in -
    the book as it was before this rule. ``status`` and ``released`` are the
    model."""
    book, plain = BookSubject(), BookSubject()
    status, released = {}, set()

    def observe(name, word):
        trade = _trade(status=word, **ORDERS[name])
        book.on_next(trade)
        plain.on_next(trade)
        status[name] = word
        if word != DROPPED:
            released.discard(name)
        return trade

    for step in steps:
        if step[0] == 'status':
            observe(step[1], step[2])
        elif step[0] == 'drop':                                    # every live order, as ib_async marks them
            for name in sorted(status):
                if status[name] in ACTIVE:
                    observe(name, DROPPED)
        elif step[0] == 'read':                                    # completed: the broker lists these as open
            listed = [_trade(status='Submitted', **ORDERS[name]) for name in step[1]]
            due = sorted(name for name in status
                         if status[name] == DROPPED and name not in step[1] and name not in released)
            said = book.resync(listed)
            for trade in listed:
                plain.on_next(trade)
            for name in step[1]:
                status[name] = 'Submitted'
                released.discard(name)
            released.update(due)
            assert sorted(said, key=str) == sorted((IDENTITY[name] for name in due), key=str)
        else:                                                      # the read fails after part of its answer
            listed = [_trade(status='Submitted', **ORDERS[name]) for name in step[1]]

            def answer(listed=listed):
                yield from listed
                raise ConnectionError('socket closed')

            with pytest.raises(ConnectionError):
                book.resync(answer())
            for trade in listed:
                plain.on_next(trade)
            for name in step[1]:
                status[name] = 'Submitted'
                released.discard(name)

        open_now = {name for name, word in status.items() if word in ACTIVE or word == DROPPED}
        assert book.get_open_order_count() == len(open_now - released)
        assert plain.get_open_order_count() == len(open_now)       # what was counted before
        # The wire dictionaries, and everything else the book answers, are
        # what the book without the rule builds.
        assert book.get_trades() == plain.get_trades() and book.get_orders() == plain.get_orders()
        assert book.latest_by_identity() == plain.latest_by_identity()


# ---------------------------------------------------------------------------
# The Trader: the real connect() and setup_subscriptions on a real IB
# ---------------------------------------------------------------------------

ENDED, SURVIVOR = WORKING_ORDERS                 # order 41 (a GTC stop) and order 42 (a resting limit)
REQUEST_BOUND_S = 0.5
RELEASED_LINE = ("1 order(s) the previous session left Disconnected are not among the broker's open orders "
                 'and are no longer counted as open: 41 (client ')


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    stage.gateway.positions = POSITIONS
    stage.gateway.orders = WORKING_ORDERS       # two orders working
    stage.shorten_request_bounds(REQUEST_BOUND_S)
    stage.shorten_runtime_sleeps()
    yield stage
    stage.close()


def _set_up(trader) -> bool:
    """The setup ran to its end on the connection the trader holds."""
    return (trader.scheduler is not None and getattr(trader, '_setup_complete_ib', None) is trader.client.ib
            and not getattr(trader, '_reconnecting', False))


def _started(stage):
    trader = stage.build()
    trader.connect()
    assert stage.settle(lambda: _set_up(trader) and trader.book.get_open_order_count() == 2)
    stage.settle(timeout=0.2)                    # the start-up reconciliation has run
    return trader


def _drop(trader) -> None:
    """The peer closes the socket: ib_async marks both orders `Disconnected`."""
    trader.client.ib.client.conn.connection_lost(None)
    assert [trader.book.get_trade(order['order_id']).orderStatus.status for order in WORKING_ORDERS] == [DROPPED] * 2
    assert trader.book.get_open_order_count() == 2                 # right so far: nobody knows


def _released_lines(caplog) -> list:
    return [record.getMessage() for record in caplog.records if 'no longer counted as open' in record.getMessage()]


def test_an_order_that_ended_during_the_outage_is_not_counted_after_the_reconnects_read(stage, caplog):
    trader = _started(stage)
    assert trader.gather_risk_inputs().open_order_count == 2
    first = trader.client.ib
    stage.gateway.orders = (SURVIVOR,)           # order 41 fills while the socket is down
    with caplog.at_level(logging.INFO):
        _drop(trader)
        assert stage.settle(lambda: trader.client.ib is not first and _set_up(trader), timeout=10.0)
    assert stage.gateway.connections == 2
    assert trader.book.get_open_order_count() == 1
    assert trader.gather_risk_inputs().open_order_count == 1       # what the gate is handed
    lines = _released_lines(caplog)
    assert len(lines) == 1 and lines[0].startswith(RELEASED_LINE), lines
    # Rule 4: the order is still in the book, with the record the drop left.
    assert trader.book.get_trade(ENDED['order_id']).orderStatus.status == DROPPED
    assert sorted(trader.book.get_trades()) == sorted(trader.book.get_orders()) == [41, 42]
    assert trader.book.get_trade(SURVIVOR['order_id']).orderStatus.status == SURVIVOR['status']
    # Rule 2: a late word from the broker about it counts it again.
    stage.gateway.report(ENDED, status='Submitted')
    assert trader.book.get_open_order_count() == 2
    stage.gateway.report(ENDED, status='Filled', filled=ENDED['quantity'])
    assert trader.book.get_open_order_count() == 1


def test_orders_that_are_still_working_after_the_outage_all_count(stage, caplog):
    trader = _started(stage)
    first = trader.client.ib
    with caplog.at_level(logging.INFO):
        _drop(trader)
        assert stage.settle(lambda: trader.client.ib is not first and _set_up(trader), timeout=10.0)
    assert trader.book.get_open_order_count() == trader.gather_risk_inputs().open_order_count == 2
    assert _released_lines(caplog) == []


def test_nothing_is_released_while_the_reconnects_read_is_unanswered_nor_when_it_is_given_up(stage, caplog):
    """Rule 3. The new connection is up and its open-order request is out:
    until the answer has come, nobody knows - and a request that is given up
    is no answer."""
    trader = _started(stage)
    first, asked = trader.client.ib, len(stage.gateway.requests)
    stage.gateway.orders = (SURVIVOR,)
    stage.gateway.silent = {'openOrders'}
    with caplog.at_level(logging.INFO):
        _drop(trader)
        assert stage.settle(lambda: stage.gateway.connections == 2 and 'openOrders' in stage.gateway.requests[asked:]
                            and trader.client.ib.isConnected(), timeout=10.0)
        assert trader.client.ib is not first
        assert trader.book.get_open_order_count() == 2             # connected again, the read not yet answered
        stage.settle(timeout=3 * REQUEST_BOUND_S)                  # the read is given up on (and asked again)
        assert stage.gateway.requests[asked:].count('openOrders') >= 2
        assert trader.book.get_open_order_count() == 2
        assert trader.gather_risk_inputs().open_order_count == 2
        assert _released_lines(caplog) == []


def test_nothing_is_released_on_a_connection_on_which_a_request_was_given_up(stage, caplog):
    """An all-clients answer is certainly that read's only while no request
    has been given up on the IB object (``Trader._no_request_given_up``: a
    late answer to an abandoned own-orders read completes the NEXT open-order
    read, and lists this client's orders alone). On such a connection the
    orders are fed as they always were and nothing is released; the next
    clean connection's read releases."""
    trader = _started(stage)
    first = trader.client.ib
    stage.gateway.orders = (SURVIVOR,)
    positions_asked = stage.gateway.requests.count('positions')
    stage.gateway.silent, stage.gateway.silent_times = {'positions'}, positions_asked + 1    # the next request only
    with caplog.at_level(logging.INFO):
        _drop(trader)
        assert stage.settle(lambda: stage.gateway.requests.count('positions') >= positions_asked + 2
                            and trader.client.ib is not first and _set_up(trader), timeout=10.0)
        second = trader.client.ib
        assert stage.gateway.connections == 2 and trader._no_request_given_up(second) is False
        assert trader.book.get_trade(SURVIVOR['order_id']).orderStatus.status == SURVIVOR['status']    # fed
        assert trader.book.get_open_order_count() == 2             # ... and nothing released
        assert _released_lines(caplog) == []

        stage.gateway.silent = set()
        trader.client.ib.client.conn.connection_lost(None)
        assert stage.settle(lambda: trader.client.ib is not second and _set_up(trader), timeout=10.0)
    assert trader._no_request_given_up(trader.client.ib) is True
    assert trader.book.get_open_order_count() == 1
    assert len(_released_lines(caplog)) == 1


def test_the_first_connection_releases_nothing(stage, caplog):
    with caplog.at_level(logging.INFO):
        trader = _started(stage)
    assert trader.book.get_open_order_count() == 2 and _released_lines(caplog) == []
    assert PAPER_ACCOUNT == trader.ib_account
