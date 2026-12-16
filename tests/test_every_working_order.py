"""The concentration check counts every working order (BUG-10, the half that is repaired).

WHAT WAS WRONG. ``Trader.aggregate_position_value`` - the exposure an OPENING
order is judged on - summed the same-side working orders of
``Trader.working_trades``. That list is keyed ``(clientId, orderId)``, and an
order placed by hand in TWS or the mobile app has no API order id: IB reports
it with ``orderId`` 0 (ib_async files it under its ``permId``). So every such
order of one client is one row there and only the last one read is counted:

    flat, two manual BUY 400 working, a BUY 100 at 10.00
        judged as (100 + 400) x 10 = 5,000      the book holds (100 + 800) x 10 = 9,000

WHAT HOLDS NOW. The check has a reader of its own, ``Trader.
every_working_order``: one row per order. It is read BESIDE the old list, not
instead of it, and the gate is handed the larger of the two exposures:

  * an order that adds to the position is judged on every working order the
    broker reports on its side;
  * no order is judged on LESS than before. Counting more same-side orders
    lowers the figure when the position read is on the other side of the
    order (they are netted against it), which is the state of the opening
    half of a position-crossing order whose reduction has already filled
    while the position still shows the holding. Replacing the reader would
    have admitted such an order where it is refused today; the first
    reading stands there.

WHAT IS NOT TOUCHED. ``working_trades`` itself, and the readers that match a
positive order id of this client, on which the two lists agree: the
reservation reader, the settlement check, the resize alias check.
``TestWhatCoordinationReads`` pins that list as it is.

SINCE OWNER DECISION 12 (2026-12-13, built as D38) reduction coordination
reads ``every_working_order`` too, in both of its reads: an order this
client did not place holds its shares against an exit, one row per order.
The concentration check keeps both of its readings, so no opening is judged
on less than before.

Everything here runs on a bare ``Trader`` over a record list: no gate, no
journal, no order. (The last class reads the same two functions on a real
``ib_async`` session behind a scripted gateway, because that is where the
shape of a manual order comes from: ``orderId`` 0, filed under its
``permId``.) ``tests/test_concentration_counts_manual_orders.py`` drives the
same statement through both order paths.
"""
import ast
import math
import pathlib
from decimal import Decimal
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st
from ib_async import Contract, Order, OrderStatus, Position, Trade

import trader.trading.trading_runtime as runtime_module
# The real ib_async session of the wire-identity tests (a scripted gateway
# behind ``ib_async.IB``); ``desk`` is its fixture.
from test_coordination_wire_identity import AAA, HarnessError, desk  # noqa: F401
from trader.trading.executioner import WorkingOrdersUnreadableError
from trader.trading.trading_runtime import Trader

REPO = pathlib.Path(__file__).resolve().parent.parent
ACCOUNT, OTHER_ACCOUNT = 'DU1', 'DU2'
OWN, OTHER_CLIENT, TWS = 7, 9, 0
AMD = Contract(secType='STK', conId=4391, symbol='AMD', exchange='SMART', currency='USD')
ELSEWHERE = Contract(secType='STK', conId=265598, symbol='AAPL', exchange='SMART', currency='USD')
NAN, INF = float('nan'), float('inf')

# ib_async's own classification (tests/test_order_status_tables.py holds it to the library).
DONE = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
NOT_DONE = ('PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel',
            'ValidationError', 'ApiUpdate', 'Disconnected')


def record(action='BUY', quantity=100, *, client_id=TWS, order_id=0, perm_id=0, status='Submitted',
           filled=0, remaining='unfilled', account=ACCOUNT, contract=AMD):
    """One working order as an open-order read delivers it. The defaults are a
    manual TWS order: client id 0, no API order id."""
    total = None if quantity is None else Decimal(str(quantity))
    if remaining == 'unfilled':
        remaining = None if total is None else total - Decimal(str(filled))
    order = Order(orderId=order_id, clientId=client_id, permId=perm_id, action=action, totalQuantity=total,
                  orderType='LMT', lmtPrice=10.0, account=account, tif='GTC')
    return Trade(contract, order, OrderStatus(orderId=order_id or 0, permId=perm_id if isinstance(perm_id, int) else 0,
                                              clientId=client_id, status=status,
                                              filled=Decimal(str(filled)), remaining=remaining))


def runtime(open_trades=(), *, captured=(), held=0.0, session=None):
    """A Trader that reads ``open_trades`` from its session, has ``captured``
    locally (the receipts of its own sends) and holds ``held`` of AMD."""
    trader = object.__new__(Trader)
    trader.ib_account = ACCOUNT
    trader._submitted_trades = list(captured)
    trader.get_positions = lambda: ([Position(ACCOUNT, AMD, held, 10.0)] if held else [])
    session_reads = SimpleNamespace(openTrades=lambda: list(open_trades))
    if session is not None:
        session_reads.trades = lambda: list(session)
    trader.client = SimpleNamespace(ib=session_reads)
    return trader


def same(rows, expected):
    """The same OBJECTS in the same order (a Trade compares by value)."""
    return [id(row) for row in rows] == [id(row) for row in expected]


def still_working(trade):
    """Shares one order can still execute, as the coordinator reads it:
    the larger of what is unfilled and what the broker last reported."""
    status = trade.orderStatus
    total = float(trade.order.totalQuantity)
    filled = 0.0 if status.filled is None else float(status.filled)
    remaining = 0.0 if status.remaining is None else float(status.remaining)
    return max(0.0, total - filled, remaining)


# ---------------------------------------------------------------------------
# The defect, with the figures it was found with
# ---------------------------------------------------------------------------

class TestTheFigure:
    def test_two_manual_orders_beside_an_opening_order_are_both_counted(self):
        """S01's book: flat, two manual BUY 400, a BUY 100 at 10.00. It was
        judged as 5,000."""
        book = [record('BUY', 400, perm_id=9001), record('BUY', 400, perm_id=9002)]
        trader = runtime(book)

        assert trader.aggregate_position_value(AMD, 'BUY', 100, 1000.0) == 9000.0
        # ... while the old list still holds the one row it held.
        assert same(trader.working_trades(AMD), [book[1]])

    def test_sixty_and_forty_count_a_hundred(self):
        book = [record('BUY', 60, perm_id=9001), record('BUY', 40, perm_id=9002)]

        assert runtime(book).aggregate_position_value(AMD, 'BUY', 10, 100.0) == 1100.0
        assert runtime(book[::-1]).aggregate_position_value(AMD, 'BUY', 10, 100.0) == 1100.0

    @pytest.mark.parametrize(('held', 'action', 'expected'), [
        (0, 'BUY', 1100.0),            # (10 + 60 + 40) x 10
        (50, 'BUY', 1600.0),           # (50 + 10 + 60 + 40) x 10: an add to a long
        (0, 'SELL', 1100.0),           # opening a short beside two manual sell orders
        (-50, 'SELL', 1600.0),         # an add to a short
        (0, 'buy', 1100.0),            # the side is compared without regard to case, as it was
    ])
    def test_on_either_side_from_flat_or_adding(self, held, action, expected):
        side = action.upper()
        book = [record(side, 60, perm_id=9001), record(side, 40, perm_id=9002)]
        assert runtime(book, held=held).aggregate_position_value(AMD, action, 10, 100.0) == expected

    @pytest.mark.parametrize('read_first', ['BUY', 'SELL'])
    def test_one_manual_order_on_each_side(self, read_first):
        """The one row of the old list is the LAST manual order read, whatever
        its side. So a single manual order on the opening order's side was not
        counted at all when one on the other side was read after it: BUY 400
        and SELL 30 working, a BUY 100 at 10.00 was judged as 1,000 - on
        itself alone."""
        buy, sell = record('BUY', 400, perm_id=9001), record('SELL', 30, perm_id=9002)
        book = [buy, sell] if read_first == 'BUY' else [sell, buy]
        trader = runtime(book)

        assert trader.aggregate_position_value(AMD, 'BUY', 100, 1000.0) == 5000.0       # 100 + 400
        assert trader.aggregate_position_value(AMD, 'SELL', 100, 1000.0) == 1300.0      # 100 + 30
        assert same(trader.working_trades(AMD), book[1:])                               # the list as it was

    def test_three_and_more(self):
        book = [record('BUY', quantity, perm_id=9000 + quantity) for quantity in (5, 10, 20, 40, 80)]
        assert runtime(book).aggregate_position_value(AMD, 'BUY', 1, 10.0) == (1 + 155) * 10.0

    def test_manual_orders_beside_numbered_ones(self):
        """The orders that were always counted still are, once each: this
        client's (captured at the send AND listed by the session), another
        client's of the same number, and the manual ones beside them."""
        mine = record('BUY', 7, client_id=OWN, order_id=41, perm_id=500)
        theirs = record('BUY', 11, client_id=OTHER_CLIENT, order_id=41, perm_id=501)
        manual = [record('BUY', 60, perm_id=9001), record('BUY', 40, perm_id=9002)]
        trader = runtime([mine, theirs, *manual], captured=[mine])

        assert trader.aggregate_position_value(AMD, 'BUY', 1, 10.0) == (1 + 7 + 11 + 60 + 40) * 10.0

    def test_one_manual_order_is_counted_once_as_it_always_was(self):
        book = [record('BUY', 400, perm_id=9001)]
        assert runtime(book).aggregate_position_value(AMD, 'BUY', 100, 1000.0) == 5000.0

    def test_orders_that_are_not_this_exposure_are_not_counted(self):
        book = [
            record('SELL', 60, perm_id=9001), record('SELL', 40, perm_id=9002),                 # the other side
            record('BUY', 60, perm_id=9003, contract=ELSEWHERE),                                # another instrument
            record('BUY', 40, perm_id=9004, contract=ELSEWHERE),
            record('BUY', 60, perm_id=9005, account=OTHER_ACCOUNT),                             # another account
            record('BUY', 40, perm_id=9006, account=OTHER_ACCOUNT),
            *[record('BUY', 50, perm_id=9100 + index, status=status) for index, status in enumerate(DONE)],
        ]
        assert runtime(book).aggregate_position_value(AMD, 'BUY', 10, 100.0) == 100.0

    @pytest.mark.parametrize('status', NOT_DONE + ('NotAStatusYet', None))
    def test_an_order_counts_until_it_is_finished(self, status):
        book = [record('BUY', 60, perm_id=9001, status=status), record('BUY', 40, perm_id=9002, status=status)]
        assert runtime(book).aggregate_position_value(AMD, 'BUY', 10, 100.0) == 1100.0

    def test_each_order_counts_what_it_can_still_execute(self):
        """The reading of ONE order is the coordinator's, as before: what is
        unfilled, or what the broker reports as remaining if that is more. A
        just-sent order that reports nothing yet counts in full."""
        book = [
            record('BUY', 60, perm_id=9001, filled=20),                                  # 40 left
            record('BUY', 40, perm_id=9002, status='PendingSubmit', remaining=Decimal(0)),   # 40: remaining reads 0
            record('BUY', 30, perm_id=9003, status='PendingSubmit', remaining=None),     # 30: nothing reported
            record('BUY', 10, perm_id=9004, remaining=Decimal(25)),                      # 25: raised at the broker
        ]
        assert runtime(book).aggregate_position_value(AMD, 'BUY', 5, 50.0) == (5 + 40 + 40 + 30 + 25) * 10.0

    def test_fractions_of_a_share_are_counted(self):
        book = [record('BUY', '0.125', perm_id=9001), record('BUY', '0.25', perm_id=9002)]
        assert runtime(book).aggregate_position_value(AMD, 'BUY', 0.5, 5.0) == (0.5 + 0.375) * 10.0


class TestWhatCannotBeRead:
    @pytest.mark.parametrize('unreadable', [0, 1])
    @pytest.mark.parametrize('how', ['no quantity', 'remaining is not a number', 'remaining is negative',
                                     'filled is the unset sentinel'])
    def test_an_order_whose_quantity_cannot_be_read_is_not_counted_as_nothing(self, unreadable, how):
        """Unknown is not zero, for the order the old list hid as for the one
        it kept.

        ``unreadable`` 1 is the order the old list kept (the last one read):
        it raised the coordinator's UNKNOWN before, and does. 0 is the hidden
        one: it was skipped, and the open judged as if that order did not
        exist. Now it is an unreadable book - the error both order paths
        catch and refuse the open on - and it says which order."""
        book = [record('BUY', 60, perm_id=9001), record('BUY', 40, perm_id=9002)]
        broken = book[unreadable]
        if how == 'no quantity':
            broken.order.totalQuantity = None
        elif how == 'remaining is not a number':
            broken.orderStatus.remaining = NAN
        elif how == 'remaining is negative':
            broken.orderStatus.remaining = Decimal(-1)
        else:
            broken.orderStatus.filled = 1.7976931348623157e308

        with pytest.raises(RuntimeError) as raised:
            runtime(book).aggregate_position_value(AMD, 'BUY', 10, 100.0)

        if unreadable == 0:
            assert type(raised.value) is WorkingOrdersUnreadableError
            assert str(raised.value) == ('UNKNOWN: working orders unreadable: the quantity of a working order on '
                                         'this side cannot be read (order id 0, permId 9001)')
            assert 'competing reduction quantity is unreadable' in str(raised.value.__cause__)
        else:
            assert type(raised.value) is RuntimeError
            assert str(raised.value) == 'UNKNOWN: competing reduction quantity is unreadable'

    def test_a_hidden_order_of_unreadable_size_among_five(self):
        """Wherever it stands among the orders the old list does not hold."""
        for unreadable in range(4):
            book = [record('BUY', 10, perm_id=9001 + index) for index in range(5)]
            book[unreadable].order.totalQuantity = None
            with pytest.raises(WorkingOrdersUnreadableError, match=rf'permId {9001 + unreadable}\)'):
                runtime(book).aggregate_position_value(AMD, 'BUY', 10, 100.0)

    def test_only_the_readings_own_unknown_is_an_unreadable_book(self, monkeypatch):
        """What is translated is the reading's "this quantity cannot be read"
        and nothing else: a defect in the reading stays the defect it is, and
        is not dressed up as a book that cannot be read."""
        book = [record('BUY', 60, perm_id=9001), record('BUY', 40, perm_id=9002)]
        reading = runtime_module._working_reduction_quantity

        def defective(trade):
            if trade is book[0]:                    # the order only the second list holds
                raise KeyError('a defect in the reading')
            return reading(trade)

        monkeypatch.setattr(runtime_module, '_working_reduction_quantity', defective)
        with pytest.raises(KeyError, match='a defect in the reading'):
            runtime(book).aggregate_position_value(AMD, 'BUY', 10, 100.0)

    def test_the_refusal_names_the_order_by_its_order_id_and_its_perm_id(self):
        """An order without an API order id that carries another client's id
        (an all-clients read can report one): what is named is the ORDER id
        and the permId, not the client."""
        book = [record('BUY', None, client_id=OTHER_CLIENT, perm_id=9001),
                record('BUY', 40, client_id=OTHER_CLIENT, perm_id=9002)]
        with pytest.raises(WorkingOrdersUnreadableError, match=r'\(order id 0, permId 9001\)$'):
            runtime(book).aggregate_position_value(AMD, 'BUY', 10, 100.0)

    def test_an_unreadable_order_on_the_other_side_is_not_asked(self):
        book = [record('SELL', None, perm_id=9001), record('SELL', None, perm_id=9002),
                record('BUY', 60, perm_id=9003), record('BUY', 40, perm_id=9004)]
        assert runtime(book).aggregate_position_value(AMD, 'BUY', 10, 100.0) == 1100.0

    @pytest.mark.parametrize('session', ['no open-trades read at all', 'not a list', 'raises'])
    def test_a_book_that_cannot_be_read_is_unreadable_not_empty(self, session):
        trader = runtime()
        if session == 'no open-trades read at all':
            trader.client.ib = SimpleNamespace()
        elif session == 'not a list':
            trader.client.ib = SimpleNamespace(openTrades=lambda: object())
        else:
            def closed():
                raise ConnectionError('socket closed')
            trader.client.ib = SimpleNamespace(openTrades=closed)

        for read in (lambda: trader.every_working_order(AMD),
                     lambda: trader.aggregate_position_value(AMD, 'BUY', 1, 10.0)):
            with pytest.raises(WorkingOrdersUnreadableError, match='UNKNOWN: working orders unreadable'):
                read()

    def test_a_second_read_that_fails_is_unreadable_too(self):
        """The book is read once for each list. A session that answers the
        first read and not the second has not been read."""
        book = [record('BUY', 60, perm_id=9001)]
        answers = iter([book])

        def open_trades():
            try:
                return next(answers)
            except StopIteration:
                raise ConnectionError('socket closed') from None

        trader = runtime()
        trader.client.ib = SimpleNamespace(openTrades=open_trades)
        with pytest.raises(WorkingOrdersUnreadableError):
            trader.aggregate_position_value(AMD, 'BUY', 1, 10.0)

    @pytest.mark.parametrize('position', ['unreadable', NAN, INF, -INF])
    def test_with_the_position_unreadable_the_answer_is_nan_and_the_book_is_not_read(self, position):
        def not_read():
            raise AssertionError('the working-order book was read for an exposure that cannot be computed')

        trader = runtime()
        trader.client.ib = SimpleNamespace(openTrades=not_read)
        if position == 'unreadable':
            def failed():
                raise ConnectionError('positions unavailable')
            trader.get_positions = failed
        else:
            trader.get_positions = lambda: [Position(ACCOUNT, AMD, position, 10.0)]

        assert math.isnan(trader.aggregate_position_value(AMD, 'BUY', 10, 100.0))

    @pytest.mark.parametrize('quantity', [0, -1, -0.0])
    def test_an_order_of_no_size_is_nan_and_the_book_is_not_read(self, quantity):
        def not_read():
            raise AssertionError('the working-order book was read for an order of no size')

        trader = runtime()
        trader.client.ib = SimpleNamespace(openTrades=not_read)
        assert math.isnan(trader.aggregate_position_value(AMD, 'BUY', quantity, 100.0))


# ---------------------------------------------------------------------------
# The larger of the two readings, and never less than before
# ---------------------------------------------------------------------------

class TestNeverLessThanBefore:
    """Where the position read is on the OTHER side of the order, counting
    more same-side orders nets more of them against it. Three states reach
    the open branch like that: the opening half of a position-crossing order
    (its reduction is working, or has already left the working set while the
    position still shows the holding) and a position that moved after the
    order was classified."""

    def test_the_opening_half_whose_reduction_has_filled_while_the_position_lags(self):
        """100 long is still what the position read says; the reduction of
        100 has filled and is gone from the book; the opening half is SELL 10;
        two manual SELL 30 are working. Counting one of them (as before):
        |100 - (10 + 30)| = 60 shares. Counting both: |100 - (10 + 60)| = 30.
        The order was refused on 60 shares and is not admitted on 30."""
        book = [record('SELL', 30, perm_id=9001), record('SELL', 30, perm_id=9002)]
        trader = runtime(book, held=100)

        assert trader.aggregate_position_value(AMD, 'SELL', 10, 100.0) == 600.0

    def test_the_opening_half_whose_reduction_is_still_working_is_judged_on_every_order(self):
        """The usual state of an opening half: the reduction (SELL 100, this
        client's order 41) is working beside two manual SELL 60 + 40, and the
        opening half is SELL 50. Before: |100 - (50 + 100 + 40)| = 90 shares.
        Now: |100 - (50 + 100 + 100)| = 150."""
        reduction = record('SELL', 100, client_id=OWN, order_id=41, perm_id=500)
        book = [record('SELL', 60, perm_id=9001), record('SELL', 40, perm_id=9002), reduction]
        trader = runtime(book, captured=[reduction], held=100)

        assert trader.aggregate_position_value(AMD, 'SELL', 50, 500.0) == 1500.0

    @pytest.mark.parametrize(('held', 'action', 'quantity', 'manual', 'before', 'every'), [
        # held, the order, the manual orders on its side, shares judged before, shares counting every order
        (100, 'SELL', 10, (30, 30), 60, 30),         # both short of the holding: the old reading is the larger
        (100, 'SELL', 10, (30, 60), 30, 0),          # the complete count nets to nothing at all
        (100, 'SELL', 10, (60, 30), 60, 0),          # (the old list keeps the LAST one read)
        (100, 'SELL', 10, (30, 100), 10, 40),        # past the holding on the complete count: that is the larger
        (100, 'SELL', 10, (100, 30), 60, 40),
        (100, 'SELL', 50, (200, 200), 150, 350),     # both past it
        (-100, 'BUY', 10, (30, 30), 60, 30),         # the same from the short side
        (-100, 'BUY', 10, (30, 100), 10, 40),
        (-100, 'BUY', 50, (200, 200), 150, 350),
    ])
    def test_the_position_on_the_other_side_of_the_order(self, held, action, quantity, manual, before, every):
        book = [record(action, size, perm_id=9001 + index) for index, size in enumerate(manual)]
        trader = runtime(book, held=held)

        handed = trader.aggregate_position_value(AMD, action, quantity, quantity * 10.0)

        assert handed == max(before, every) * 10.0
        assert handed >= before * 10.0, 'the order is judged on less than it was before'

    @pytest.mark.parametrize(('before', 'every', 'handed'), [
        (5.0, 7.0, 7.0), (7.0, 5.0, 7.0), (5.0, 5.0, 5.0), (0.0, 0.0, 0.0), (0.0, 7.0, 7.0), (7.0, 0.0, 7.0),
        (INF, 5.0, INF), (5.0, INF, INF), (INF, INF, INF),
        (NAN, 5.0, NAN), (5.0, NAN, NAN), (NAN, NAN, NAN), (NAN, INF, NAN), (INF, NAN, NAN),
        (NAN, 0.0, NAN), (0.0, NAN, NAN),
    ])
    def test_the_gate_is_handed_the_larger_reading_and_never_a_number_for_one_that_is_not(
            self, monkeypatch, before, every, handed):
        """The rule that joins the two readings, on its own: the arithmetic
        (``gate_valuation.aggregate_exposure``) is stood in for, and what it
        was asked is checked - once with what the old list counts, once with
        what every order counts, the rest identical."""
        asked = []
        answers = iter([before, every])

        def exposure(held, action, quantity, pending, order_value):
            asked.append((held, action, quantity, pending, order_value))
            return next(answers)

        monkeypatch.setattr(runtime_module, 'aggregate_exposure', exposure)
        book = [record('BUY', 60, perm_id=9001), record('BUY', 40, perm_id=9002)]

        result = runtime(book, held=25).aggregate_position_value(AMD, 'BUY', 10, 100.0)

        assert asked == [(25.0, 'BUY', 10, 40.0, 100.0), (25.0, 'BUY', 10, 100.0, 100.0)]
        assert (math.isnan(result) and math.isnan(handed)) or result == handed

    def test_a_count_too_large_for_a_number_is_not_a_small_one(self):
        """The real arithmetic at its edge: two hidden orders whose sizes
        overflow a double when added. With a price the exposure is infinite;
        with an order worth nothing it is infinity times zero, which is not a
        number. Neither is the finite figure of the old reading."""
        huge = 1.6e308
        book = [record('BUY', huge, perm_id=9001), record('BUY', huge, perm_id=9002), record('BUY', 1, perm_id=9003)]

        assert runtime(book).aggregate_position_value(AMD, 'BUY', 1, 10.0) == INF
        assert math.isnan(runtime(book).aggregate_position_value(AMD, 'BUY', 1, 0.0))


# ---------------------------------------------------------------------------
# The reader: one row per order
# ---------------------------------------------------------------------------

# (client id, order id, perm id) of two records read one after the other;
# what the old list keeps of them; what the new reader keeps.
BOTH, LAST = 'both', 'the later one'
PAIRS = [
    # an order that HAS an API order id is that client's order of that number, as before
    ((OWN, 41, 0), (OWN, 41, 0), LAST, LAST),                 # captured at the send and listed by the session
    ((OWN, 41, 500), (OWN, 41, 0), LAST, LAST),
    ((OWN, 41, 500), (OWN, 41, 501), LAST, LAST),             # the number decides, whatever the permId says
    ((OWN, 41, 0), (OTHER_CLIENT, 41, 0), BOTH, BOTH),        # two clients' order 41
    ((OWN, 41, 0), (OWN, 42, 0), BOTH, BOTH),
    ((OWN, 41, 500), (OWN, 42, 500), BOTH, BOTH),
    ((TWS, -3, 0), (TWS, -3, 0), LAST, LAST),                 # a negative id is an id
    ((TWS, -3, 0), (TWS, -4, 0), BOTH, BOTH),
    # an order WITHOUT one is told apart by IB's permanent id
    ((TWS, 0, 9001), (TWS, 0, 9002), LAST, BOTH),             # BUG-10: two manual orders
    ((TWS, 0, 9001), (TWS, 0, 9001), LAST, LAST),             # one manual order, read twice
    ((TWS, 0, 9001), (OTHER_CLIENT, 0, 9001), BOTH, LAST),    # one order under two client ids: the permId is the order's
    ((TWS, 0, -9001), (TWS, 0, -9001), LAST, LAST),           # a negative permId is one too
    ((TWS, 0, -9001), (TWS, 0, 9001), LAST, BOTH),
    ((TWS, None, 9001), (TWS, None, 9002), LAST, BOTH),       # no order id at all
    ((TWS, None, 9001), (TWS, 0, 9001), BOTH, LAST),
    # ... and by nothing when it has neither: a record of its own, never one row for two
    ((TWS, 0, 0), (TWS, 0, 0), LAST, BOTH),
    ((TWS, None, 0), (TWS, None, 0), LAST, BOTH),
    ((TWS, 0, None), (TWS, 0, None), LAST, BOTH),
    ((TWS, 0, 9001), (TWS, 0, 0), LAST, BOTH),
    ((TWS, 0, 0), (TWS, 0, 9001), LAST, BOTH),
    # what is not a whole number names no order
    ((TWS, 0, True), (TWS, 0, True), LAST, BOTH),
    ((TWS, 0, 1), (TWS, 0, True), LAST, BOTH),
    ((TWS, 0, '9001'), (TWS, 0, '9001'), LAST, BOTH),
    ((TWS, 0, 9001.0), (TWS, 0, 9001.0), LAST, BOTH),
    # an order with a number and one without are two orders, even under one permId
    ((TWS, 0, 9001), (OWN, 41, 9001), BOTH, BOTH),
    ((OWN, 41, 9001), (TWS, 0, 9001), BOTH, BOTH),
    # ... and a permId is not an order number: client 0's order 41 and a manual order whose permId is 41
    ((TWS, 41, 0), (TWS, 0, 41), BOTH, BOTH),
    ((TWS, 0, 41), (TWS, 41, 0), BOTH, BOTH),
]


def _pair(first, second):
    return [record('BUY', 60, client_id=first[0], order_id=first[1], perm_id=first[2]),
            record('BUY', 40, client_id=second[0], order_id=second[1], perm_id=second[2])]


class TestOneRowPerOrder:
    @pytest.mark.parametrize(('first', 'second', 'before', 'now'), PAIRS, ids=lambda value: str(value))
    def test_which_two_records_are_one_order(self, first, second, before, now):
        book = _pair(first, second)
        trader = runtime(book)

        assert same(trader.every_working_order(AMD), book if now is BOTH else book[1:])
        assert same(trader.working_trades(AMD), book if before is BOTH else book[1:])     # the list as it was
        # and so the figure: 10 + 100 where both are counted by either list, 10 + 40 where neither does
        counted = 100 if BOTH in (before, now) else 40
        assert trader.aggregate_position_value(AMD, 'BUY', 10, 100.0) == (10 + counted) * 10.0

    def test_the_table_holds_the_rows_the_repair_is_for(self):
        differ = [(first, second) for first, second, before, now in PAIRS if before is LAST and now is BOTH]
        assert ((TWS, 0, 9001), (TWS, 0, 9002)) in differ and len(differ) == 12 and len(PAIRS) == 28
        # The two rows the old list keeps apart and the new reader does not: one permId under
        # two client ids, or under "0" and "no id". A session never holds such a pair (ib_async
        # files an order without an id under its permId alone); if one did, the larger reading
        # is the old list's, and that is the one the gate gets (the figure above).
        assert [(first, second) for first, second, before, now in PAIRS if before is BOTH and now is LAST] == [
            ((TWS, 0, 9001), (OTHER_CLIENT, 0, 9001)), ((TWS, None, 9001), (TWS, 0, 9001))]

    def test_rows_keep_the_place_of_the_first_record_and_the_content_of_the_last(self):
        """As the old list does for a numbered order: a later record of the
        same order replaces the earlier one where the earlier one stood."""
        early = record('BUY', 60, perm_id=9001, status='PendingSubmit')
        between = record('BUY', 40, perm_id=9002)
        late = record('BUY', 60, perm_id=9001, status='Submitted')
        assert same(runtime([early, between, late]).every_working_order(AMD), [late, between])

    def test_what_is_read_is_the_captured_receipts_then_the_sessions_open_orders(self):
        mine = record('BUY', 7, client_id=OWN, order_id=41)
        unlisted = record('BUY', 9, client_id=OWN, order_id=42)         # sent, not yet in the session's list
        manual = [record('BUY', 60, perm_id=9001), record('BUY', 40, perm_id=9002)]
        trader = runtime([*manual, mine], captured=[mine, unlisted])

        assert same(trader.every_working_order(AMD), [mine, unlisted, *manual])

    def test_a_receipt_from_before_a_reconnect_is_dropped_as_the_old_list_drops_it(self):
        """A trade captured from an earlier session is frozen at the status it
        had (``Trader._live_submitted_trades``). Both lists read through that
        one filter."""
        frozen = record('BUY', 7, client_id=OWN, order_id=41, status='PreSubmitted')
        manual = [record('BUY', 60, perm_id=9001), record('BUY', 40, perm_id=9002)]
        trader = runtime(manual, captured=[frozen], session=manual)

        assert same(trader.every_working_order(AMD), manual)
        assert trader._submitted_trades == []

    @pytest.mark.parametrize('status', DONE)
    def test_a_finished_order_is_no_row(self, status):
        book = [record('BUY', 60, perm_id=9001, status=status), record('BUY', 40, perm_id=9002)]
        assert same(runtime(book).every_working_order(AMD), book[1:])

    @pytest.mark.parametrize('status', NOT_DONE + ('NotAStatusYet', None))
    def test_an_order_that_is_not_finished_is_a_row(self, status):
        book = [record('BUY', 60, perm_id=9001, status=status), record('BUY', 40, perm_id=9002)]
        assert same(runtime(book).every_working_order(AMD), book)

    def test_another_instrument_and_another_account_are_no_rows(self):
        mine = record('BUY', 60, perm_id=9001)
        book = [record('BUY', 1, perm_id=9002, contract=ELSEWHERE), mine,
                record('BUY', 2, perm_id=9003, account=OTHER_ACCOUNT), record('BUY', 3, perm_id=9004, account='')]
        trader = runtime(book)

        assert same(trader.every_working_order(AMD), [mine])
        assert same(trader.every_working_order(ELSEWHERE), book[:1])

    def test_both_sides_are_rows(self):
        book = [record('SELL', 60, perm_id=9001), record('BUY', 40, perm_id=9002)]
        assert same(runtime(book).every_working_order(AMD), book)

    def test_an_empty_book_is_an_empty_list(self):
        assert runtime().every_working_order(AMD) == []


# ---------------------------------------------------------------------------
# Over generated books
# ---------------------------------------------------------------------------

_eighths = st.integers(min_value=1, max_value=3200).map(lambda n: n / 8)       # exact in binary floating point


@st.composite
def _records(draw, order_ids=(0, 0, 0, None, 41, 42, 43), perm_ids=(0, 0, 9001, 9002, 9003, 9004)):
    total = draw(_eighths)
    filled = draw(st.sampled_from([0.0, 0.0, total / 2, total]))
    remaining = draw(st.sampled_from(['unfilled', 'unfilled', Decimal(0), None]))
    return record(
        draw(st.sampled_from(['BUY', 'SELL'])), total,
        client_id=draw(st.sampled_from([TWS, TWS, OWN, OTHER_CLIENT])),
        order_id=draw(st.sampled_from(order_ids)), perm_id=draw(st.sampled_from(perm_ids)),
        status=draw(st.sampled_from(NOT_DONE + NOT_DONE + DONE)), filled=filled, remaining=remaining,
        account=draw(st.sampled_from([ACCOUNT] * 5 + [OTHER_ACCOUNT])),
        contract=draw(st.sampled_from([AMD] * 5 + [ELSEWHERE])))


@st.composite
def _books(draw, **kwargs):
    """(the session's open orders, the locally captured receipts). A receipt
    is usually also in the session's list, as the very same object."""
    listed = draw(st.lists(_records(**kwargs), max_size=7))
    captured = [trade for trade in listed if draw(st.booleans())] + draw(st.lists(_records(**kwargs), max_size=2))
    return listed, [trade for trade in captured if trade.orderStatus.status not in DONE]


def _counts(trade):
    return (trade.contract.conId == AMD.conId and trade.order.account == ACCOUNT
            and trade.orderStatus.status not in DONE)


def _is_an_id(value):
    return type(value) is int and value != 0


def _one_order(a, b):
    """Do two records name one order? The rule, as a relation between two
    records rather than as a key."""
    if a is b:
        return True
    if a.order.orderId and b.order.orderId:
        return (a.order.clientId, a.order.orderId) == (b.order.clientId, b.order.orderId)
    if a.order.orderId or b.order.orderId:
        return False
    return _is_an_id(a.order.permId) and a.order.permId == b.order.permId


def _as_the_old_list(candidates):
    """``Trader.working_trades`` as it stood at bb94882, written out: one row
    per (clientId, orderId); a later record takes the place of the earlier."""
    rows = {}
    for trade in candidates:
        if _counts(trade):
            rows[(trade.order.clientId, trade.order.orderId)] = trade
    return list(rows.values())


class TestOverGeneratedBooks:
    @settings(max_examples=300, deadline=None)
    @given(book=_books())
    def test_the_reader_keeps_one_record_per_order_the_last_one_where_the_first_stood(self, book):
        listed, captured = book
        candidates = captured + listed
        rows = runtime(listed, captured=captured).every_working_order(AMD)

        assert all(any(row is candidate for candidate in candidates) and _counts(row) for row in rows)
        for index, row in enumerate(rows):
            assert not any(_one_order(row, other) for other in rows[index + 1:]), 'one order is two rows'
        for position, candidate in enumerate(candidates):
            if _counts(candidate):
                kept = [row for row in rows if _one_order(row, candidate)]
                assert len(kept) == 1, 'a working order the broker reports is no row'
                later = [other for other in candidates[position + 1:] if _counts(other) and _one_order(other, candidate)]
                assert kept[0] is (later[-1] if later else candidate), 'not the last record of the order'
        firsts = [next(position for position, candidate in enumerate(candidates)
                       if _counts(candidate) and _one_order(candidate, row)) for row in rows]
        assert firsts == sorted(firsts), 'not in the order the orders were first read'

    @settings(max_examples=300, deadline=None)
    @given(book=_books(), held=st.one_of(st.just(0.0), _eighths, _eighths.map(lambda n: -n)),
           action=st.sampled_from(['BUY', 'SELL']), quantity=_eighths,
           price=st.integers(min_value=0, max_value=400).map(lambda n: n / 8))
    @example(book=([record('SELL', 30, perm_id=9001), record('SELL', 30, perm_id=9002)], []),
             held=100.0, action='SELL', quantity=10.0, price=10.0)
    def test_the_figure_is_the_larger_reading_and_never_below_the_old_one(self, book, held, action, quantity, price):
        listed, captured = book
        candidates = captured + listed
        sign = 1 if action == 'BUY' else -1
        value = quantity * price

        def exposure(rows):
            pending = sum(still_working(row) for row in rows if row.order.action == action)
            return abs(held + sign * (quantity + pending)) * (value / quantity)

        before = exposure(_as_the_old_list(candidates))
        every = exposure(runtime(listed, captured=captured).every_working_order(AMD))

        handed = runtime(listed, captured=captured, held=held).aggregate_position_value(AMD, action, quantity, value)

        assert handed == max(before, every)
        assert handed >= before, 'an order is judged on less than before'

    @settings(max_examples=300, deadline=None)
    @given(book=st.lists(st.tuples(st.sampled_from(['BUY', 'SELL']), _eighths,
                                   st.sampled_from([TWS, TWS, OWN, OTHER_CLIENT]), st.booleans(),
                                   st.sampled_from(NOT_DONE)), max_size=8),
           held=st.one_of(st.just(0.0), _eighths), action=st.sampled_from(['BUY', 'SELL']), quantity=_eighths)
    def test_an_order_that_adds_to_the_position_is_judged_on_every_working_order(self, book, held, action, quantity):
        """The statement of the repair. Every record here is an order of its
        own - a number of its own under its client id, or a permId of its own
        and no number - which is what a session holds. An order that adds to
        the position (flat, or held on its side) is judged on the holding,
        itself and EVERYTHING working on its side."""
        listed = [record(side, size, client_id=client, order_id=100 + index if numbered else 0,
                         perm_id=9000 + index, status=status)
                  for index, (side, size, client, numbered, status) in enumerate(book)]
        signed = held if action == 'BUY' else -held
        working = sum(size for side, size, *_rest in book if side == action)

        handed = runtime(listed, held=signed).aggregate_position_value(AMD, action, quantity, quantity * 10.0)

        assert handed == (held + quantity + working) * 10.0


# ---------------------------------------------------------------------------
# The old list is the list it was (and who reads which)
# ---------------------------------------------------------------------------

def _scopes_that_name(attribute, calls_only=False):
    """{(file, enclosing class.function): count} of every reference to
    ``attribute`` under trader/: an attribute access, a bare name, or the
    name as a string (``getattr(trader, 'working_trades')``). A definition is
    not a reference. ``calls_only``: only ``<something>.attribute(...)``."""
    found = {}

    class Walk(ast.NodeVisitor):
        def __init__(self, path):
            self.path, self.scope = path, []

        def _scoped(self, node):
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = _scoped

        def _seen(self):
            key = (self.path, '.'.join(self.scope))
            found[key] = found.get(key, 0) + 1

        def visit_Call(self, node):
            if calls_only and getattr(node.func, 'attr', None) == attribute:
                self._seen()
            self.generic_visit(node)

        def visit_Attribute(self, node):
            if not calls_only and node.attr == attribute:
                self._seen()
            self.generic_visit(node)

        def visit_Name(self, node):
            if not calls_only and node.id == attribute:
                self._seen()

        def visit_Constant(self, node):
            if not calls_only and isinstance(node.value, str) and node.value == attribute:
                self._seen()

    for path in sorted((REPO / 'trader').rglob('*.py')):
        Walk(str(path.relative_to(REPO))).visit(ast.parse(path.read_text()))
    return found


def _under_the_branch_that_is_not_an_exit(path, function, callee):
    """Is every call of ``callee`` in ``function`` inside the ``else`` of an
    ``if is_exit:``?"""
    tree = ast.parse((REPO / path).read_text())
    target = next(node for node in ast.walk(tree)
                  if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function)
    calls, inside = [], []

    def walk(node, in_open_branch):
        if isinstance(node, ast.Call) and getattr(node.func, 'attr', None) == callee:
            calls.append(node)
            inside.append(in_open_branch)
        if isinstance(node, ast.If) and isinstance(node.test, ast.Name) and node.test.id == 'is_exit':
            for child in node.body:
                walk(child, False)
            for child in node.orelse:
                walk(child, True)
            return
        for child in ast.iter_child_nodes(node):
            walk(child, in_open_branch)

    walk(target, False)
    return len(calls), all(inside)


RUNTIME, EXECUTIONER = 'trader/trading/trading_runtime.py', 'trader/trading/executioner.py'


class TestWhatCoordinationReads:
    @settings(max_examples=300, deadline=None)
    @given(book=_books())
    def test_the_old_list_is_the_list_it_was(self, book):
        """Same objects, same order, for any book: the list the reservation
        reader, the settlement check and the resize alias check read is
        ``working_trades`` as it stood before the concentration check got a
        reader of its own. (One row for all the orders of a client without an
        API order id. Reduction coordination no longer reads it: owner
        decision 12, D38.)"""
        listed, captured = book
        trader = runtime(listed, captured=captured)

        assert same(trader.working_trades(AMD), _as_the_old_list(captured + listed))

    @settings(max_examples=200, deadline=None)
    @given(book=_books(), held=st.one_of(st.just(0.0), _eighths, _eighths.map(lambda n: -n)),
           action=st.sampled_from(['BUY', 'SELL']))
    def test_reading_the_book_for_the_concentration_check_changes_nothing_coordination_reads(self, book, held, action):
        listed, captured = book
        untouched, used = runtime(listed, captured=captured, held=held), runtime(listed, captured=captured, held=held)

        used.every_working_order(AMD)
        used.aggregate_position_value(AMD, action, 1, 10.0)

        assert same(used.working_trades(AMD), untouched.working_trades(AMD))
        assert same(used._submitted_trades, untouched._submitted_trades)
        assert used._visible_working(AMD, action) == untouched._visible_working(AMD, action)

    def test_the_new_reader_has_two_callers_the_concentration_check_and_reduction_coordination(self):
        """It is named in ``aggregate_position_value`` and - since owner
        decision 12 (D38) - in reduction coordination's two reads, and
        nowhere else that decides anything. (Integration, batch 24: one
        REPORT names it as well since fix unit C29, BUG-220 - see the row.)"""
        assert _scopes_that_name('every_working_order') == {
            (RUNTIME, 'Trader.aggregate_position_value'): 1,
            (EXECUTIONER, 'TradeExecutioner._coordinate_reduction'): 2,       # the first pass and the recount
            # Integration, batch 24 (C29; BUG-220): the sentence that ends "COULD NOT BE RESTORED"
            # names the stops that are working for the instrument at that moment instead of
            # saying UNPROTECTED whatever is working. A report: the module-level function reads
            # the book once, inside its own try, after the put-back has failed; it places,
            # cancels and waits for nothing, and a read that fails ends the sentence as before.
            (RUNTIME, '_after_a_failed_put_back'): 1,
        }

    def test_the_old_list_has_the_readers_it_had(self):
        """... but for reduction coordination's two reads, which are of
        ``every_working_order`` since owner decision 12 (D38)."""
        assert _scopes_that_name('working_trades') == {
            (RUNTIME, 'Trader.aggregate_position_value'): 1,                   # the reading that is kept
            (RUNTIME, 'Trader._visible_working'): 1,                           # the reservation reader
            (RUNTIME, 'Trader.settle_order_reservation'): 1,
            # the resize alias check: one of the refusals that write nothing, which are a function
            # of their own since fix unit D35 (asked before coordination's first cancel as well)
            (RUNTIME, 'Trader.prepare_broker_order'): 1,
        }

    def test_the_concentration_check_is_asked_in_the_two_open_branches_and_nowhere_else(self):
        """The figure is computed for an order the server has NOT classified
        as an exit, on both order paths, and for nothing else. (The gate's own
        input of the same name is a value handed over, not this method: only
        calls are counted here.)"""
        assert _scopes_that_name('aggregate_position_value', calls_only=True) == {
            (EXECUTIONER, 'TradeExecutioner.place_order'): 1,
            (RUNTIME, 'Trader._place_expressive_order'): 1,
        }
        assert _under_the_branch_that_is_not_an_exit(EXECUTIONER, 'place_order', 'aggregate_position_value') == (1, True)
        assert _under_the_branch_that_is_not_an_exit(
            RUNTIME, '_place_expressive_order', 'aggregate_position_value') == (1, True)


# ---------------------------------------------------------------------------
# On a real session
# ---------------------------------------------------------------------------

class TestOnARealSession:
    """The records above are built by hand. Here they are ib_async's: a real
    ``IB`` behind a scripted gateway (tests/test_coordination_wire_identity.py)
    answers the all-clients open-order read ``Trader.setup_subscriptions``
    makes at every connect, and the two functions read ITS registry. What
    the gateway is scripted to say about a manual order - order id 0, a
    permId of its own - is IB's documented shape, not a measurement: what a
    paper gateway reports for two manual TWS orders on one instrument is the
    observation this repair still owes."""

    @staticmethod
    def _reported(d, expected):
        reported = [trade for trade in d.ib.openTrades() if trade.contract.conId == AAA.conId]
        if sorted((trade.order.orderId, trade.order.permId) for trade in reported) != sorted(expected):
            raise HarnessError(f'premise: the session reports {expected} (order id, permId) on the instrument')
        return reported

    @pytest.mark.asyncio
    async def test_two_manual_orders_are_two_rows_and_both_are_counted(self, desk):
        d = desk(0, 50)                                             # flat in the instrument
        d.gateway.other_order(AAA, 'BUY', 60, client_id=TWS, order_id=0, perm_id=9001)
        d.gateway.other_order(AAA, 'BUY', 40, client_id=TWS, order_id=0, perm_id=9002)
        await d.connect_time_read()
        reported = self._reported(d, [(0, 9001), (0, 9002)])

        assert same(d.trader.every_working_order(AAA), reported)
        assert d.trader.aggregate_position_value(AAA, 'BUY', 10, 100.0) == 1100.0
        assert same(d.trader.working_trades(AAA), reported[1:])     # the old list, as it was

    @pytest.mark.asyncio
    async def test_this_sessions_own_order_is_one_row_beside_them(self, desk):
        """100 held and this client's own stop for them, placed through the
        real path in this session: the receipt the trader captured and the
        session's record are one object and one row. Two manual SELL orders
        beside it. An opening SELL 10 is judged on |100 - (10 + 100 + 60 + 40)|
        = 110 shares; counting one manual order it was 50."""
        d = desk(100, 50)
        stop = await d.protect(AAA, 100)
        d.gateway.other_order(AAA, 'SELL', 60, client_id=TWS, order_id=0, perm_id=9001, order_type='STP')
        d.gateway.other_order(AAA, 'SELL', 40, client_id=TWS, order_id=0, perm_id=9002)
        await d.connect_time_read()
        reported = self._reported(d, [(stop.order.orderId, stop.order.permId), (0, 9001), (0, 9002)])
        if not any(captured is stop for captured in d.trader._submitted_trades):
            raise HarnessError('premise: the trader captured the receipt of its own stop')

        assert same(d.trader.every_working_order(AAA), reported) and reported[0] is stop
        assert d.trader.aggregate_position_value(AAA, 'SELL', 10, 100.0) == 1100.0
        assert same(d.trader.working_trades(AAA), [stop, reported[2]])
