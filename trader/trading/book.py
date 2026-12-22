from ib_async import TradeLogEntry
from ib_async.contract import Contract
from ib_async.order import Order, Trade
from trader.common.helpers import flatten_list
from trader.common.ib_compat import num
from trader.common.logging_helper import setup_logging
from trader.common.reactivex import EventSubject
from trader.objects import TradeLogSimple, UNSET_DOUBLE
from trader.trading.order_identity import order_identity


logging = setup_logging(module_name='book')

from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple, Union


class BookSubject(EventSubject[Union[Trade, Order]]):
    def __init__(self):
        # The two history dictionaries, keyed by the BARE order number. They
        # are the wire type of the `get_orders` / `get_trades` RPCs and stay
        # exactly as they are - which means that two clients' orders of one
        # number, and every manual order (order id 0), share one entry there.
        self.orders: Dict[int, List[Order]] = {}
        self.trades: Dict[int, List[Trade]] = {}
        # Beside them, the latest record of each ORDER, by who the order is
        # (order_identity: client id and order id, or the permanent id of an
        # order that has no API order id - owner decision 12 of 2026-12-13).
        # The open-order count and `cancel-all` read these (BUG-46, BUG-50);
        # nothing here crosses the wire.
        self._order_by_identity: Dict[tuple, Order] = {}
        self._trade_by_identity: Dict[tuple, Trade] = {}
        # The orders a dropped socket left `Disconnected` that a completed
        # open-order read of a later connection did not list (``resync``;
        # owner decision 11 of 2026-12-13). They no longer count as open, and
        # that is ALL this set means: the orders stay in the book with their
        # `Disconnected` record, and nothing else reads it.
        self._released: Set[tuple] = set()
        super().__init__()

    @staticmethod
    def _identity_key(order: Order) -> tuple:
        """Who ``order`` is (``order_identity``). An order nothing names -
        no API order id and no permanent id, or a client id that cannot be
        read - keeps the entry it always had: one per bare order number."""
        identity = order_identity(getattr(order, 'clientId', None), getattr(order, 'orderId', None),
                                  getattr(order, 'permId', None))
        return identity if identity is not None else ('orderId', getattr(order, 'orderId', None))

    @staticmethod
    def _newest_first(held: Optional[list], seen) -> list:
        """``held`` with ``seen`` in front, once. ib_async keeps ONE record per
        order and changes it in place, so the list of an order with k events
        was k references to one record whose log has k entries: `get_trades`
        packed each of them, on the service's loop (2.4 MB and a second for an
        order with 200 events; TRADER-4, review of 2026-12-22). A record of
        its own - a reconnect, another order of that number - stays."""
        return [seen] + [record for record in held or () if record is not seen]

    # we go with order or trade here, because reconnecting with
    # the server means we're doing a reqAllOrder call, which returns
    # orders only
    def add_update_trade(self, order: Union[Trade, Order]):
        record = order.order if type(order) is Trade else order
        logging.debug('updating trade book with order %s of client %s: %s', getattr(record, 'orderId', None),
                      getattr(record, 'clientId', None),
                      getattr(getattr(order, 'orderStatus', None), 'status', 'no status'))

        if type(order) is Trade:
            number = order.order.orderId
            self.trades[number] = self._newest_first(self.trades.get(number), order)
            self.orders[number] = self._newest_first(self.orders.get(number), order.order)
            key = self._identity_key(order.order)
            self._order_by_identity[key] = order.order
            self._trade_by_identity[key] = order
            # Observed again with any status but the one a dropped socket
            # writes: the order counts by its status from here (``resync``).
            if getattr(getattr(order, 'orderStatus', None), 'status', None) != 'Disconnected':
                self._released.discard(key)

        if type(order) is Order:
            self.orders[order.orderId] = self._newest_first(self.orders.get(order.orderId), order)
            key = self._identity_key(order)
            self._order_by_identity[key] = order
            self._released.discard(key)

    def resync(self, listed: Iterable[Union[Trade, Order]]) -> list:
        """Take in a COMPLETED open-order read of the current connection.

        Every listed order is fed through ``on_next`` (what the connect-time
        read always did). Then every order whose latest Trade says
        `Disconnected` - the status ib_async 3 writes on each live order when
        the socket drops - and which the read does not list stops counting
        toward ``get_open_order_count``: the broker has just said which
        orders are open, and that one is not among them (it filled or was
        cancelled during the outage). Until 2026-12 it was counted open until
        the service restarted, and ``max_open_orders`` filled with orders that
        no longer existed (BUG-46; owner decision 11: "old-session
        Disconnected orders stop counting once the new session's read
        completes").

        Returns the identities released by THIS call.

        It changes the count and nothing else. A released order stays in the
        book and in ``get_orders`` / ``get_trades`` with its `Disconnected`
        record, ``latest_by_identity`` still returns it (``cancel-all`` reads
        that, and still sends its cancel), and it counts again the moment the
        book sees it with any other status (``add_update_trade``).

        "Lists" is by identity (``order_identity``): a listed order of
        another client that shares a number with ours neither keeps ours
        counted nor is taken for it. An order nothing names (no identity) is
        never released: without a name, "not in the list" cannot be said.

        The CALLER answers for the read being complete and being this
        connection's: a read that failed, timed out or may be another
        request's answer must not be passed here.
        """
        named = set()
        for item in listed:
            order = item.order if isinstance(item, Trade) else item if isinstance(item, Order) else None
            if order is not None:
                named.add(self._identity_key(order))
            self.on_next(item)
        released = []
        for key, trade in self._trade_by_identity.items():
            if key in named or key in self._released or key[0] == 'orderId':
                continue
            if getattr(getattr(trade, 'orderStatus', None), 'status', None) != 'Disconnected':
                continue
            self._released.add(key)
            released.append(key)
        return released

    # IB order statuses that mean the order is still working (can still fill).
    # Everything else — Filled, Cancelled, ApiCancelled, Inactive — is terminal
    # and must NOT count against the open-order risk limit.
    #
    # The set is exactly ib_async's `OrderStatus.ActiveStates |
    # OrderStatus.UncertainStates`, written out (tests/test_order_status_tables.py
    # holds it to the installed library): a status a later ib_async adds fails
    # that test instead of being classified here silently.
    #
    # `ValidationError` is ib_async's MARKER on an order that drew a warning
    # and is still live — the 2109 every MARKET / STOP order draws, the 399
    # "held until the venue opens" notice — and stays on the Trade until IB's
    # next status, which for a held order can be hours. `ApiUpdate` is the
    # other status ib_async lists as active. Until 2026-12 neither was listed
    # here, so a working order carrying the marker did not count toward
    # max_open_orders (nor in the pulse's open_orders).
    #
    # `Disconnected` is ib_async 3's status for an order that was live when
    # the socket dropped: it may still be working at the broker, so it counts
    # as open (ib_async 2.1 left such an order `Submitted`, which counted) -
    # until a completed open-order read of the next connection does not list
    # it (`resync`).
    _ACTIVE_STATUSES = frozenset({
        'PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel',
        'ValidationError', 'ApiUpdate',
        'Disconnected',
    })

    def get_orders(self) -> Dict[int, List[Order]]:
        return self.orders

    def get_open_order_count(self, account: Optional[str] = None,
                             ended_elsewhere: Optional[Callable[[Trade], bool]] = None) -> int:
        """Count only orders that are still working, each ORDER once.

        The book retains every order ever seen (it doubles as an audit log), so
        ``len(get_orders())`` grows monotonically and would eventually trip the
        risk gate's max_open_orders limit and block ALL trading for the session.
        This counts the orders - by identity (``order_identity``), not by bare
        order number - whose latest known status is active. Until 2026-12 it
        counted bare numbers: client 9's order 17 and this client's order 17
        were one entry, and so were all manual orders (order id 0) - BUG-46.
        Order-only entries with no Trade/status (e.g. from reqAllOrders after a
        reconnect) are counted conservatively as open.

        ``account``: when given, an order STATED for another account is not
        counted (the all-clients read returns the orders of every account the
        login manages); an order that states no account still counts. None or
        '' counts every account, as before.

        An order ``resync`` released - left `Disconnected` by a dropped socket
        and not listed by the next connection's completed open-order read -
        is not counted while `Disconnected` is still its latest status.

        ``ended_elsewhere``: asked of an order's latest Trade when it would
        count; True means it has ended at the broker although its status here
        never moved (``Trader.ended_elsewhere``: an order this client did not
        place, which IB sends this client no status for) and it is not
        counted. With one entry per order, each manual order ever seen would
        otherwise hold a slot until the next connection.
        """
        return sum(1 for _ in self.working_orders(account, ended_elsewhere))

    def working_orders(self, account: Optional[str] = None,
                       ended_elsewhere: Optional[Callable[[Trade], bool]] = None
                       ) -> Iterable[Tuple[Order, Optional[Trade]]]:
        """Yield the exact records counted by the gate, once per order identity."""
        for key, order in self._order_by_identity.items():
            stated = getattr(order, 'account', '')
            if account and stated and stated != account:
                continue
            trade = self._trade_by_identity.get(key)
            if trade is None:
                # No trade/status information — treat as open to be safe.
                yield order, None
                continue
            status = getattr(getattr(trade, 'orderStatus', None), 'status', None)
            if status is not None and status not in self._ACTIVE_STATUSES:
                continue
            if status == 'Disconnected' and key in self._released:
                # Left `Disconnected` by a dropped socket and not among the
                # open orders the broker listed afterwards (``resync``).
                continue
            if ended_elsewhere is not None and ended_elsewhere(trade) is True:
                continue
            yield order, trade

    def order_of(self, client_id: int, order_id: int) -> Optional[Order]:
        """The latest record of the order API client ``client_id`` numbered
        ``order_id``, or None when the book holds no such order. Another
        client's order of the same number is never the answer, and neither
        is an order without an API order id (a manual order): those are
        filed under their permanent id."""
        if isinstance(client_id, str):
            return None
        try:
            return self._order_by_identity.get((client_id, order_id))
        except TypeError:
            return None

    def latest_by_identity(self) -> Dict[tuple, Tuple[Order, Optional[Trade]]]:
        """Every order the book has seen, once: identity -> (its latest
        Order record, its latest Trade or None when it was only ever seen
        as a bare Order), in the sequence the orders first arrived."""
        return {key: (order, self._trade_by_identity.get(key))
                for key, order in self._order_by_identity.items()}

    def get_trades(self) -> Dict[int, List[Trade]]:
        return self.trades

    def get_trade(self, order_id: int) -> Optional[Trade]:
        if order_id in self.trades:
            return self.trades[order_id][0]
        return None

    def get_order(self, order_id: int) -> Optional[Order]:
        if order_id in self.orders:
            return self.orders[order_id][0]
        return None

    def get_book(self) -> Tuple[Dict[int, List[Trade]], Dict[int, List[Order]]]:
        return (self.trades, self.orders)

    def on_next(self, value: Union[Trade, Order]) -> None:
        self.add_update_trade(value)
        super().on_next(value)

    def filter_book_by_contract(self, contract: Contract, value: Trade):
        return contract.conId == value.contract.conId

    def get_trade_log(self) -> List[TradeLogSimple]:
        logging.debug('book.get_trade_log()')
        trade_logs: List[TradeLogSimple] = []

        for _, trades in self.trades.items():
            last_trade = trades[0]
            for log in last_trade.log:
                trade_logs.append(TradeLogSimple(
                    time=log.time,
                    conId=last_trade.contract.conId,
                    secType=last_trade.contract.secType,
                    symbol=last_trade.contract.symbol,
                    exchange=last_trade.contract.exchange,
                    currency=last_trade.contract.currency,
                    orderId=last_trade.order.orderId,
                    status=log.status,
                    message=log.message,
                    errorCode=log.errorCode,
                    clientId=last_trade.order.clientId,
                    action=last_trade.order.action,
                    # TradeLogSimple is MMR's float record. ib_async 3 holds an
                    # order's numbers as Decimal | None; an unset limit price
                    # keeps this record's own default (its 2.x wire value).
                    totalQuantity=num(last_trade.order.totalQuantity, 0.0),
                    lmtPrice=num(last_trade.order.lmtPrice, UNSET_DOUBLE),
                    orderRef=last_trade.order.orderRef,
                ))

        trade_logs.sort(key=lambda log: log.time, reverse=True)
        return trade_logs

