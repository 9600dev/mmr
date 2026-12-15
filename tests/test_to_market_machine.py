"""`mmr to-market N`: what is converted, and when.

The command replaces a resting order with a market order for what is left of
it. Two things can go wrong, in opposite directions:

* shares execute twice - the market order is placed while the original can
  still fill, or is sized without the fills that landed while it was being
  cancelled;
* an order that was already dead comes back to life as a market order.

``MMR.to_market`` is a read, a cancel, a wait and a placement, and the broker
moves while it runs. This file drives the production SDK against the
production server side of that conversation - ``TraderServiceApi`` over a real
``BookSubject``, a real ``TradeExecutioner`` and a real ``ib_async.IB`` whose
socket is the only thing replaced - while the test plays the broker: it
decides what IB reports before the cancel arrives and before each read of the
book that follows (still pending, a partial fill, a fill, the cancel
confirmation, a read that fails). Status changes go through ib_async's own
``Wrapper.orderStatus``, so "the order reads Cancelled" means what it means in
production.

The state machine quantifies over those sequences. The examples below it pin
the branches the register names (G69): the unfilled part when IB does not
report what remains, a fill that arrives without quantities, an order with
nothing left - and one the register does not: the stop a replacement carries
is the converted order's own leg, never another order's stop that rests in
the same book (the machine keeps one on the other instrument throughout).

BUG-32 - an order that had ended before the command was re-issued as a market
order - was repaired on 2026-12-14 (owner decision 39: "refuse both: also when
the re-issue would reduce a position"). An order that has ended when the SDK
first reads it is not converted, whatever the conversion would do to the
position. The second machine quantifies over it - the operator may name any
order, an ended one included, and the positions read may fail - and the last
class holds the cases that were its ``xfail(strict)`` pins.

Time: the SDK sleeps 0.2 s between reads and gives up after 5 s of its own
clock. Both are replaced for the duration of each call, so time passes only
when the SDK sleeps and no test waits or reads a wall clock.
"""
import contextlib
import logging
from dataclasses import dataclass
from decimal import Decimal
from types import SimpleNamespace
from unittest import mock

import pytest
from hypothesis import HealthCheck, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule
from ib_async import IB, Order, OrderStatus, Position, Stock, Trade

from command_harness import no_role_and_no_key, sdk_over
from trader.common.reactivex import SuccessFail
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.book import BookSubject
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

ACCOUNT, CLIENT_ID = 'DU_TO_MARKET', 7
AMD = Stock('AMD', 'SMART', 'USD', conId=4391)
SHOP = Stock('SHOP', 'SMART', 'CAD', conId=100003)
ENDED = ('Filled', 'Cancelled', 'ApiCancelled', 'Inactive')
DEAD = ('Cancelled', 'ApiCancelled', 'Inactive')          # ended with shares unfilled


@contextlib.contextmanager
def _sdk_clock():
    """Time as ``to_market`` sees it: it advances when the SDK sleeps, and only then."""
    now = [1000.0]

    def sleep(seconds):
        now[0] += seconds

    with mock.patch('time.sleep', sleep), mock.patch('time.monotonic', lambda: now[0]):
        yield


@pytest.fixture(autouse=True)
def _quiet_and_unrestricted():
    """The server side logs every cancel through a console handler; thousands of
    generated steps do not need the text."""
    logging.disable(logging.CRITICAL)
    try:
        with no_role_and_no_key():
            yield
    finally:
        logging.disable(logging.NOTSET)


@dataclass
class _Order:
    """The test's own record of one order: what the broker has done to it."""
    order_id: int
    contract: Stock
    side: str
    total: int
    order_type: str
    root: int                       # the order this one stands in for (itself, for an original)
    filled: int = 0
    status: str = 'Submitted'
    owner: str = ''
    spec: dict = None               # the execution spec a replacement was placed with

    @property
    def ended(self) -> bool:
        return self.status in ENDED

    @property
    def left(self) -> int:
        return self.total - self.filled

    @property
    def working(self) -> int:
        """Shares that can still execute."""
        return 0 if self.ended else self.left


class Floor:
    """The trader_service an SDK talks to during `to-market`, and the broker behind it.

    Reads of the book, positions and the cancel are the production endpoints.
    ``place_expressive_order`` is where the replacement arrives: it is recorded
    and becomes a working market order in the same book.
    """

    def __init__(self, positions=None, approval_required=False):
        self.ib = IB()
        self.cancel_requests = []
        self.ib.client.cancelOrder = lambda order_id, *a, **k: self.cancel_requests.append(order_id)   # no socket
        trader = object.__new__(Trader)
        trader.trading_runtime_ib_client_id = CLIENT_ID
        trader.ib_account = ACCOUNT
        trader.book = BookSubject()
        trader.client = SimpleNamespace(ib=self.ib)
        trader.get_positions = self._positions
        trader.executioner = TradeExecutioner()
        trader.executioner.connect(trader)
        self.api = TraderServiceApi(trader)
        self.book = trader.book
        self.positions = dict(positions or {})          # conId -> shares
        self.approval_required = approval_required
        self.orders = {}                                # order id -> _Order
        self.replacements = []                          # (the order replaced, the _Order placed for it)
        self._next_id = 11
        self._target = None                             # the order the running command is converting
        self._before_cancel = None
        self._arming, self._arming_script = False, []
        self._script = None                             # None: no command is waiting on a cancel
        self.unreadable = False
        self.positions_unreadable = False               # True: the service does not answer the positions read
        # '' while the instrument's quote is one an opening may be valued on; else the server's reason.
        self.quote_unusable = ''
        self.mmr, self.rpc = sdk_over(self)

    # -- the broker ------------------------------------------------------------
    def _positions(self):
        contracts = {AMD.conId: AMD, SHOP.conId: SHOP}
        return [Position(ACCOUNT, contracts[con_id], shares, 100.0)
                for con_id, shares in self.positions.items() if shares]

    def trade(self, order_id) -> Trade:
        return self.book.get_trade(order_id)

    def rest(self, side, total, *, contract=AMD, order_type='LMT', order_ref='', parent=0,
             root=None, quantities='reported', stop=90) -> _Order:
        """A working order appears at the broker."""
        order_id, self._next_id = self._next_id, self._next_id + 1
        order = Order(orderId=order_id, clientId=CLIENT_ID, permId=0, action=side, totalQuantity=total,
                      orderType=order_type, account=ACCOUNT, orderRef=order_ref, parentId=parent)
        if order_type == 'LMT':
            order.lmtPrice = 100
        if order_type == 'STP':
            order.auxPrice = stop
        trade = Trade(contract, order, OrderStatus(orderId=order_id, status='Submitted'))
        self.ib.wrapper.trades[self.ib.wrapper.orderKey(CLIENT_ID, order_id, 0)] = trade
        self.book.add_update_trade(trade)
        record = _Order(order_id, contract, side, total, order_type, root if root is not None else order_id,
                        owner=order_ref)
        self.orders[order_id] = record
        self._report(record, quantities)
        return record

    def _report(self, order: _Order, quantities='reported'):
        """IB sends an order status. ``quantities`` is how much of it IB filled in:
        everything, no `remaining`, or a `remaining` of zero."""
        filled = Decimal(order.filled) if (order.filled or quantities == 'reported') else None
        remaining = {'reported': Decimal(order.left), 'missing': None, 'zero': Decimal(0)}[quantities]
        self.ib.wrapper.orderStatus(order.order_id, order.status, filled, remaining, Decimal(100), 0, 0,
                                    Decimal(100), CLIENT_ID, '')

    def fill(self, order: _Order, shares: int, quantities='reported'):
        """``shares`` more execute (at most what is left); a complete fill ends the order."""
        if order.ended:
            return
        shares = min(shares, order.left)
        order.filled += shares
        signed = shares if order.side == 'BUY' else -shares
        self.positions[order.contract.conId] = self.positions.get(order.contract.conId, 0) + signed
        if order.left == 0:
            order.status = 'Filled'
        self._report(order, quantities)

    def end(self, order: _Order, status: str, quantities='reported'):
        """The order ends with shares unfilled: cancelled, or rejected by the venue."""
        if order.ended:
            return
        order.status = status
        self._report(order, quantities)

    def happen(self, order: _Order, event):
        kind = event[0]
        if kind == 'fill':
            self.fill(order, event[1], event[2])
        elif kind == 'end':
            self.end(order, event[1], event[2])

    # -- the trader_service endpoints the SDK calls ------------------------------
    def get_status(self):
        return {'require_proposal_approval': self.approval_required, 'ib_upstream_connected': True}

    def get_positions(self):
        if self.positions_unreadable:
            raise TimeoutError('get_positions timed out')
        return self.api.get_positions()

    def get_opening_quote(self, contract):
        """The server's word on the instrument's quote (owner decision 7): the SDK asks it
        before it cancels an order whose market replacement would open."""
        prices = {'last': 100.0, 'bid': 99.9, 'ask': 100.1, 'close': 99.5}
        if self.quote_unusable:
            return {'usable': False, 'reason': self.quote_unusable, 'age_s': 3725.0, **prices}
        return {'usable': True, 'reason': '', 'age_s': 0.4, **prices}

    def get_trades(self):
        if self._script is not None:                    # a read made while waiting on the cancel
            event = self._script.pop(0) if self._script else ('quiet',)
            if event[0] == 'unreadable':
                self.unreadable = True
                raise TimeoutError('get_trades timed out')
            self.happen(self._target, event)
        return self.api.get_trades()

    def cancel_order(self, order_id):
        if self._before_cancel is not None:             # what the broker did before the cancel arrived
            self.happen(self.orders[order_id], self._before_cancel)
        reply = self.api.cancel_order(order_id)         # production: book, client id, ib.cancelOrder
        record = self.orders[order_id]
        if reply.is_success() and not record.ended:
            record.status = 'PendingCancel'
        if self._arming:
            self._script = list(self._arming_script)
        return reply

    def place_expressive_order(self, contract, action, quantity, execution_spec, algo_name='proposal', **_):
        replaced = self._target
        placed = self.rest(action, quantity, contract=contract, order_type='MKT', order_ref=algo_name,
                           root=replaced.root)
        placed.spec = dict(execution_spec)
        self.replacements.append((replaced, placed))
        return SuccessFail.success(obj=[self.trade(placed.order_id)])

    # -- the operator ------------------------------------------------------------
    def to_market(self, order: _Order, *, before_cancel=None, script=()):
        """Run the command. ``before_cancel`` is what the broker does between the
        SDK's first look at the book and the arrival of its cancel; ``script`` is
        what it does before each later read."""
        self._target, self._before_cancel = order, before_cancel
        self._arming, self._arming_script = True, list(script)
        self._script, self.unreadable = None, False
        try:
            with _sdk_clock():
                return self.mmr.to_market(order.order_id)
        finally:
            self._arming, self._script, self._before_cancel = False, None, None

    def cancel(self, order: _Order):
        """`mmr cancel N`."""
        self._arming, self._before_cancel = False, None
        return self.mmr.cancel(order.order_id)

    # -- what must hold ----------------------------------------------------------
    def lineage(self, root: int):
        return [order for order in self.orders.values() if order.root == root]

    def check_nothing_can_execute_twice(self):
        """Executed plus still-executable shares of an order and of everything
        placed in its stead never exceed what the order was for."""
        for original in [o for o in self.orders.values() if o.root == o.order_id]:
            exposure = sum(o.filled + o.working for o in self.lineage(original.order_id))
            assert exposure <= original.total, (
                f'order {original.order_id} was for {original.total} {original.side}; '
                f'{exposure} are executed or working: '
                f'{[(o.order_id, o.order_type, o.status, o.filled, o.total) for o in self.lineage(original.order_id)]}')

    def check_the_book_is_what_the_broker_did(self):
        """The fixture agrees with ib_async's own objects, so an assertion about
        the test's record is an assertion about the book the SDK read."""
        for order in self.orders.values():
            assert self.trade(order.order_id).orderStatus.status == order.status


# --------------------------------------------------------------------------- the machine

_quantities = st.sampled_from(['reported', 'missing', 'zero'])
_shares = st.integers(min_value=1, max_value=400)
_broker_event = st.one_of(
    st.just(('quiet',)),
    st.tuples(st.just('fill'), _shares, _quantities),
    st.tuples(st.just('end'), st.sampled_from(DEAD), _quantities),
)
_during_the_wait = st.one_of(_broker_event, st.just(('unreadable',)))


class ToMarketMachine(RuleBasedStateMachine):
    """Orders rest, fill and end at the broker; the operator cancels some and
    converts others to market, with the broker moving in the middle of each
    conversion. After every step nothing can execute twice.

    ``candidates`` chooses which orders the operator may convert. This machine
    converts orders that are still working; ``ToMarketOfAnyOrderMachine``,
    below, lets the operator name the ones that have ended as well (BUG-32).
    """

    def __init__(self):
        super().__init__()
        self.floor = None

    # The approval policy is on in one book of four. On, it refuses every
    # conversion of an opening order before anything is cancelled. The machine
    # must see that, but the arithmetic is in the conversions that PLACE a
    # replacement: with the policy on in half the books a run of 300 examples
    # placed 62 on average (40 to 77 over six runs, two of them without one
    # placement in which a fill had landed during the conversion); with it on
    # in a quarter, 97 (73 to 120 over five, a fill landing in 7 to 32).
    @initialize(amd=st.sampled_from([-200, 0, 200]), shop=st.sampled_from([-200, 200]),
                approval=st.sampled_from([False, False, False, True]))
    def a_book(self, amd, shop, approval):
        self.floor = Floor({AMD.conId: amd, SHOP.conId: shop}, approval_required=approval)
        # Another instrument's orders rest throughout: no command may touch them,
        # and the stop that protects that position is no other order's stop.
        self.bystander = self.floor.rest('SELL' if shop > 0 else 'BUY', 150, contract=SHOP)
        self.bystanders_stop = self.floor.rest('SELL' if shop > 0 else 'BUY', 200, contract=SHOP,
                                               order_type='STP')

    def candidates(self):
        return [o for o in self.floor.orders.values() if o.contract is AMD and not o.ended]

    def _live(self):
        return [o for o in self.floor.orders.values() if o.contract is AMD and not o.ended]

    @rule(side=st.sampled_from(['BUY', 'SELL']), total=_shares, quantities=_quantities)
    def an_order_rests(self, side, total, quantities):
        if sum(1 for o in self.floor.orders.values() if o.root == o.order_id) < 5:
            self.floor.rest(side, total, quantities=quantities)

    @precondition(lambda self: self.floor is not None and self._live())
    @rule(data=st.data(), shares=_shares, quantities=_quantities)
    def the_broker_fills(self, data, shares, quantities):
        self.floor.fill(data.draw(st.sampled_from(self._live())), shares, quantities)

    @precondition(lambda self: self.floor is not None and self._live())
    @rule(data=st.data(), status=st.sampled_from(DEAD), quantities=_quantities)
    def the_broker_ends_an_order(self, data, status, quantities):
        self.floor.end(data.draw(st.sampled_from(self._live())), status, quantities)

    @precondition(lambda self: self.floor is not None and self._live())
    @rule(data=st.data())
    def the_operator_cancels(self, data):
        self.floor.cancel(data.draw(st.sampled_from(self._live())))

    @precondition(lambda self: self.floor is not None and self.candidates())
    @rule(data=st.data(), before_cancel=st.one_of(st.none(), _broker_event),
          script=st.lists(_during_the_wait, max_size=4),
          confirmation=st.one_of(st.none(), st.tuples(st.just('end'), st.sampled_from(DEAD), _quantities)))
    def the_operator_converts_to_market(self, data, before_cancel, script, confirmation):
        floor = self.floor
        if confirmation is not None:            # the broker confirms the cancel after whatever came first
            script = script + [confirmation]
        order = data.draw(st.sampled_from(self.candidates()))
        was_ended, was_status = order.ended, order.status
        held = floor.positions.get(order.contract.conId, 0)
        # What the SDK can know: a position it cannot read is not one the order reduces.
        reduces = (held > 0 if order.side == 'SELL' else held < 0) and not floor.positions_unreadable
        # A replacement that would OPEN is valued on the instrument's quote, and the server is
        # asked about that quote before anything is cancelled (owner decision 7). Asked only
        # when the position is known and the order does not reduce it: an order whose position
        # cannot be read may be an exit, and is converted as it always was.
        no_quote_to_open_on = bool(floor.quote_unusable) and not reduces and not floor.positions_unreadable
        refused_up_front = (order.order_type == 'MKT' or (floor.approval_required and not reduces)
                            or no_quote_to_open_on)
        cancels_before, placed_before = len(floor.cancel_requests), len(floor.replacements)

        result = floor.to_market(order, before_cancel=before_cancel, script=script)

        new_cancels = floor.cancel_requests[cancels_before:]
        placed = floor.replacements[placed_before:]
        assert set(new_cancels) <= {order.order_id}, f'cancelled {new_cancels} while converting {order.order_id}'
        assert len(placed) <= 1
        if was_ended:
            # An order that had ended before the command is not converted -
            # whether its replacement would open, add to or reduce the position,
            # whether or not that position can be read, and whatever the broker
            # would have done next. No cancel is requested and nothing is placed.
            assert not result.is_success() and new_cancels == [] and placed == [], (
                f'{order.order_id} had ended ({was_status}, filled {order.filled}/{order.total}), held {held}: '
                f'cancel requests {new_cancels}, placed {[(p.side, p.total) for _, p in placed]}')
            assert order.status == was_status
            if order.order_type != 'MKT':               # (a market order is told that it is one, as before)
                assert result.not_submitted and f'(status {was_status})' in result.error
            return
        if refused_up_front:
            # Nothing is cancelled for a replacement that could not be placed.
            assert not result.is_success() and new_cancels == [] and placed == []
            assert order.status == was_status
            if no_quote_to_open_on and order.order_type != 'MKT' and not floor.approval_required:
                assert result.not_submitted and 'was NOT cancelled' in result.error
                assert floor.quote_unusable in result.error
            return
        # A replacement is placed exactly when the broker confirmed that the
        # original ended with shares unfilled, and every read of that succeeded.
        convertible = order.status in DEAD and order.left > 0 and not floor.unreadable
        if not was_ended:
            assert bool(placed) == convertible, (
                f'{order.order_id} {order.status} filled {order.filled}/{order.total}, '
                f'unreadable={floor.unreadable}: placed {[(p.side, p.total) for _, p in placed]}')
            assert result.is_success() == convertible
        if placed:
            _, replacement = placed[0]
            assert replacement.order_type == 'MKT' and replacement.spec['order_type'] == 'MARKET'
            assert replacement.side == order.side and replacement.contract.conId == order.contract.conId
            assert replacement.total == order.left, (
                f'{order.left} of {order.total} were left; {replacement.total} went to market')
            # No order here has a stop leg of its own, so no replacement carries
            # one: the only stop in the book protects the other instrument.
            assert replacement.spec['exit_type'] == 'NONE' and 'stop_loss_price' not in replacement.spec

    @invariant()
    def nothing_can_execute_twice(self):
        if self.floor is not None:
            self.floor.check_nothing_can_execute_twice()

    @invariant()
    def the_book_is_what_the_broker_did(self):
        if self.floor is not None:
            self.floor.check_the_book_is_what_the_broker_did()

    @invariant()
    def the_other_instrument_is_left_alone(self):
        if self.floor is not None:
            for resting in (self.bystander, self.bystanders_stop):
                assert resting.status == 'Submitted' and resting.filled == 0
                assert resting.order_id not in self.floor.cancel_requests
            assert all(placed.contract is not SHOP for _, placed in self.floor.replacements)


ToMarketMachine.TestCase.settings = settings(
    max_examples=300, stateful_step_count=12, deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much])

TestToMarketMachine = ToMarketMachine.TestCase


class ToMarketOfAnyOrderMachine(ToMarketMachine):
    """The same floor with the two things the first machine leaves out. The
    operator may name ANY order of the instrument - one that ended earlier
    included: cancelled by the operator, ended by the broker, or filled; the
    book keeps them all - and the service's positions read may stop answering.

    An order that had ended is never converted (BUG-32): not when its
    replacement would open, add to or reduce the position, and not when the
    position cannot be read. One that is working is converted exactly as in
    the first machine - its assertions are the ones that run here.

    Measured over five seeds: a run of 600 examples names an ended order 183
    to 365 times - each of Cancelled, ApiCancelled, Inactive and Filled at
    least 27 times; one whose replacement would have reduced the position at
    least 26 times, opened one 17, added to one 66; with the position
    unreadable 55 - and a working order 223 to 271 times, of which 63 to 95
    end in a replacement. (Every cell of status x position is also met once,
    deterministically, in tests/test_to_market_ended_orders.py.)
    """

    def candidates(self):
        return [o for o in self.floor.orders.values() if o.contract is AMD]

    @precondition(lambda self: self.floor is not None)
    @rule(answers=st.booleans())
    def the_positions_read_answers_or_does_not(self, answers):
        self.floor.positions_unreadable = not answers

    # The quote is one an opening may be valued on three times in four: the conversions that
    # PLACE a replacement are where the arithmetic is (see the first machine's note on the
    # approval policy). When it is not, a conversion that would open cancels nothing - the
    # server is asked about the quote before the cancel (owner decision 7, 2026-12-13). The
    # counts in the docstring above were measured before this rule existed.
    @precondition(lambda self: self.floor is not None)
    @rule(usable=st.sampled_from([True, True, True, False]))
    def the_quote_is_one_an_opening_may_use_or_is_not(self, usable):
        self.floor.quote_unusable = ('' if usable else
                                     'the last tick arrived 3725s ago; an opening needs one within 60s')


ToMarketOfAnyOrderMachine.TestCase.settings = settings(
    max_examples=600, stateful_step_count=12, deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much])

TestToMarketOfAnyOrderMachine = ToMarketOfAnyOrderMachine.TestCase


# --------------------------------------------------------------------------- pinned sequences

def _floor(held=50, **kwargs):
    return Floor({AMD.conId: held, SHOP.conId: 200}, **kwargs)


def _sent(floor):
    return [(placed.side, placed.total, placed.spec['order_type'], placed.contract.conId)
            for _, placed in floor.replacements]


class TestWhatIsConverted:

    def test_a_resting_order_is_cancelled_then_replaced_in_full(self):
        floor = _floor()
        order = floor.rest('SELL', 50)

        result = floor.to_market(order, script=[('quiet',), ('quiet',), ('end', 'Cancelled', 'reported')])

        assert result.is_success()
        assert floor.cancel_requests == [order.order_id]
        assert _sent(floor) == [('SELL', 50, 'MARKET', AMD.conId)]

    @pytest.mark.parametrize('quantities', ['missing', 'zero'])
    @pytest.mark.parametrize('when', ['before the command', 'while it was being cancelled'])
    def test_only_the_unfilled_part_is_converted_when_ib_does_not_report_what_remains(self, quantities, when):
        """20 of 50 are filled and the status carries no usable `remaining`:
        30 go to market, not 50."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        if when == 'before the command':
            floor.fill(order, 20, quantities)
            script = [('end', 'Cancelled', quantities)]
        else:
            script = [('fill', 20, quantities), ('end', 'Cancelled', quantities)]

        assert floor.to_market(order, script=script).is_success()

        assert _sent(floor) == [('SELL', 30, 'MARKET', AMD.conId)]
        floor.check_nothing_can_execute_twice()

    def test_what_remains_is_taken_from_the_report_when_there_is_one(self):
        floor = _floor()
        order = floor.rest('BUY', 80)
        floor.fill(order, 35)
        assert floor.to_market(order, script=[('end', 'Cancelled', 'reported')]).is_success()
        assert _sent(floor) == [('BUY', 45, 'MARKET', AMD.conId)]

    def test_a_fill_that_lands_with_the_cancel_shrinks_the_replacement(self):
        floor = _floor()
        order = floor.rest('SELL', 50)
        result = floor.to_market(order, before_cancel=('fill', 10, 'reported'),
                                 script=[('fill', 15, 'reported'), ('end', 'Cancelled', 'reported')])
        assert result.is_success()
        assert _sent(floor) == [('SELL', 25, 'MARKET', AMD.conId)]

    @pytest.mark.parametrize('quantities', ['reported', 'missing', 'zero'])
    def test_an_order_that_filled_instead_is_not_converted(self, quantities):
        floor = _floor()
        order = floor.rest('SELL', 50)

        result = floor.to_market(order, script=[('quiet',), ('fill', 50, quantities)])

        assert not result.is_success() and 'filled during cancellation' in result.error
        assert floor.replacements == []

    @pytest.mark.parametrize('filled, remaining', [(None, None), (None, Decimal(0)), (Decimal(0), Decimal(0)),
                                                    (Decimal(0), None)])
    def test_a_fill_reported_without_quantities_is_still_a_fill(self, filled, remaining):
        """The order reads Filled before any quantity has been reported for it
        (ib_async 3 leaves both unset until IB sends them). Sized from those
        fields it would look untouched and go to market in full."""
        floor = _floor()
        order = floor.rest('SELL', 50)

        def filled_without_quantities(order_id):
            reply = floor.api.cancel_order(order_id)
            order.status, order.filled = 'Filled', order.total
            floor.ib.wrapper.orderStatus(order_id, 'Filled', filled, remaining, None, 0, 0, None, CLIENT_ID, '')
            return reply
        floor.cancel_order = filled_without_quantities

        with _sdk_clock():
            result = floor.mmr.to_market(order.order_id)

        assert not result.is_success()
        assert floor.replacements == []
        floor.check_nothing_can_execute_twice()

    @pytest.mark.parametrize('remaining', [Decimal(0), None])
    def test_an_order_with_nothing_left_is_not_even_cancelled(self, remaining):
        """Every share has executed and the status has not caught up yet."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        order.filled = 50
        floor.ib.wrapper.orderStatus(order.order_id, 'Submitted', Decimal(50), remaining, Decimal(100), 0, 0,
                                     Decimal(100), CLIENT_ID, '')

        result = floor.to_market(order)

        assert not result.is_success() and 'no unfilled quantity' in result.error
        assert floor.cancel_requests == [] and floor.replacements == []


class TestWhenItIsConverted:

    def test_nothing_is_placed_while_the_cancel_is_pending(self):
        floor = _floor()
        order = floor.rest('SELL', 50)

        result = floor.to_market(order, script=[('quiet',)] * 5)

        assert not result.is_success() and 'not confirmed' in result.error
        assert floor.replacements == []
        assert order.status == 'PendingCancel'              # the cancel is still out

    def test_a_read_that_fails_places_nothing(self):
        floor = _floor()
        order = floor.rest('SELL', 50)

        result = floor.to_market(order, script=[('quiet',), ('unreadable',), ('end', 'Cancelled', 'reported')])

        assert not result.is_success() and 'could not be read' in result.error
        assert floor.replacements == []

    def test_a_cancel_the_server_refuses_places_nothing(self):
        """Another client's order: the server will not cancel it."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.trade(order.order_id).order.clientId = CLIENT_ID + 1

        result = floor.to_market(order)

        assert not result.is_success() and 'cancel not confirmed' in result.error
        assert floor.cancel_requests == [] and floor.replacements == []

    def test_a_market_order_is_left_alone(self):
        floor = _floor()
        order = floor.rest('SELL', 50, order_type='MKT')
        result = floor.to_market(order)
        assert not result.is_success() and 'already a market order' in result.error
        assert floor.cancel_requests == [] and floor.replacements == []

    @pytest.mark.parametrize(('held', 'side', 'approval', 'converted'), [
        (50, 'SELL', True, True),       # reduces a long: never gated
        (-50, 'BUY', True, True),       # covers a short
        (0, 'BUY', True, False),        # opens: its replacement could not be authorised
        (50, 'BUY', True, False),       # adds to a long
        (-50, 'SELL', True, False),     # adds to a short
        (0, 'BUY', False, True),        # no approval policy: an opening order may be converted
    ])
    def test_an_opening_order_is_not_cancelled_when_its_replacement_would_be_refused(
            self, held, side, approval, converted):
        floor = _floor(held, approval_required=approval)
        order = floor.rest(side, 30)

        result = floor.to_market(order, script=[('end', 'Cancelled', 'reported')])

        assert result.is_success() is converted
        if converted:
            assert _sent(floor) == [(side, 30, 'MARKET', AMD.conId)]
        else:
            assert result.not_submitted and 'NOT cancelled' in result.error
            assert floor.cancel_requests == [] and floor.replacements == []
            assert order.status == 'Submitted'

    def test_the_position_asked_about_is_the_orders_own_instrument(self):
        """Long SHOP, flat AMD: a SELL of AMD opens a short, whatever SHOP holds."""
        floor = Floor({AMD.conId: 0, SHOP.conId: 200}, approval_required=True)
        order = floor.rest('SELL', 30)
        assert not floor.to_market(order).is_success()
        assert floor.cancel_requests == [] and floor.replacements == []

    def test_the_replacement_keeps_the_owner_and_the_stop_of_the_order_it_replaces(self):
        floor = _floor(0)
        entry = floor.rest('BUY', 40, order_ref='orb_pltr|mmr:auto-1')
        floor.rest('SELL', 40, order_type='STP', parent=entry.order_id)

        assert floor.to_market(entry, script=[('end', 'Cancelled', 'reported')]).is_success()

        (_, placed), = floor.replacements
        assert placed.owner == 'orb_pltr'
        assert placed.spec['exit_type'] == 'STOP_LOSS' and placed.spec['stop_loss_price'] == 90.0

    def test_the_stop_carried_over_is_the_orders_own(self):
        """Other stops rest in the same book, earlier than this order's: the one
        that protects the SHOP position and the stop leg of another AMD entry.
        The order's own take-profit leg comes before its stop as well. The
        replacement carries its own stop leg's price: not theirs, and not
        nothing because a leg that is not a stop was met first."""
        floor = _floor(0)
        floor.rest('SELL', 200, contract=SHOP, order_type='STP', stop=90)
        another_entry = floor.rest('BUY', 10)
        floor.rest('SELL', 10, order_type='STP', parent=another_entry.order_id, stop=85)
        entry = floor.rest('BUY', 40)
        floor.rest('SELL', 40, order_type='LMT', parent=entry.order_id)          # its take-profit leg
        floor.rest('SELL', 40, order_type='STP', parent=entry.order_id, stop=75)

        assert floor.to_market(entry, script=[('end', 'Cancelled', 'reported')]).is_success()

        (_, placed), = floor.replacements
        assert placed.spec['exit_type'] == 'STOP_LOSS' and placed.spec['stop_loss_price'] == 75.0

    def test_an_order_without_a_stop_of_its_own_is_replaced_without_one(self):
        """The same book, and the order converted has no leg: a replacement that
        picked up another order's stop would arrive with a stop nobody asked
        for, at a price chosen for a different position."""
        floor = _floor(0)
        floor.rest('SELL', 200, contract=SHOP, order_type='STP', stop=90)
        another_entry = floor.rest('BUY', 10)
        floor.rest('SELL', 10, order_type='STP', parent=another_entry.order_id, stop=85)
        entry = floor.rest('BUY', 40)

        assert floor.to_market(entry, script=[('end', 'Cancelled', 'reported')]).is_success()

        (_, placed), = floor.replacements
        assert placed.spec['exit_type'] == 'NONE' and 'stop_loss_price' not in placed.spec
        assert (placed.side, placed.total, placed.contract.conId) == ('BUY', 40, AMD.conId)


class TestWhenWhatItNeedsToKnowCannotBeRead:
    """Before it cancels anything `to-market` asks two things: does the order
    reduce a position, and does the server require an approved proposal for
    one that does not. After the cancel it asks a third: has the order ended.
    Each can go unanswered. None of the three may then be taken for the
    answer that lets a market order out: the working order is left alone, or
    the cancelled one is not replaced. (With each of these fallbacks inverted
    every test of this file passed - review round 2.)"""

    @staticmethod
    def _positions_cannot_be_read(floor):
        def unreachable():
            raise TimeoutError('get_positions timed out')
        floor.get_positions = unreachable

    @staticmethod
    def _policy_cannot_be_read(floor, local_config):
        """The service does not answer `get_status`; ``local_config`` is what
        the SDK's own configuration then says (an exception: it cannot be read
        either)."""
        def unreachable():
            raise TimeoutError('get_status timed out')
        floor.get_status = unreachable
        if isinstance(local_config, Exception):
            floor.mmr._container.config.side_effect = local_config
        else:
            floor.mmr._container.config.return_value = local_config

    def test_a_position_that_cannot_be_read_is_not_a_position_the_order_reduces(self):
        """Long 50 and a resting SELL 30: a reduction, which the approval policy
        never gates. The position read fails, so that is not known - and with
        approval required the order is treated as one that may open exposure:
        it is not cancelled, and nothing is placed."""
        floor = _floor(50, approval_required=True)
        order = floor.rest('SELL', 30)
        self._positions_cannot_be_read(floor)

        result = floor.to_market(order, script=[('end', 'Cancelled', 'reported')])

        assert not result.is_success() and result.not_submitted and 'NOT cancelled' in result.error
        assert floor.cancel_requests == [] and floor.replacements == []
        assert order.status == 'Submitted'

    def test_control_the_same_order_is_converted_when_the_position_can_be_read(self):
        floor = _floor(50, approval_required=True)
        order = floor.rest('SELL', 30)
        assert floor.to_market(order, script=[('end', 'Cancelled', 'reported')]).is_success()
        assert _sent(floor) == [('SELL', 30, 'MARKET', AMD.conId)]

    def test_without_an_approval_policy_the_position_is_not_needed(self):
        floor = _floor(50, approval_required=False)
        order = floor.rest('SELL', 30)
        self._positions_cannot_be_read(floor)
        assert floor.to_market(order, script=[('end', 'Cancelled', 'reported')]).is_success()
        assert _sent(floor) == [('SELL', 30, 'MARKET', AMD.conId)]

    @pytest.mark.parametrize(('local_config', 'converted'), [
        ({'require_proposal_approval': True}, False),       # the SDK's own configuration says so
        ({'require_proposal_approval': False}, True),       # ... or says the opposite
        ({}, True),                                         # not configured: the code default, off
        ({'require_proposal_approval': 'false'}, False),    # not a yes or a no: read as required
        ({'require_proposal_approval': None}, False),
        ({'require_proposal_approval': 0}, False),
        (OSError('trader.yaml: permission denied'), False),     # neither can be read: required
    ], ids=['config: on', 'config: off', 'config: silent', 'config: text', 'config: null', 'config: zero',
            'config: unreadable'])
    def test_a_policy_the_service_does_not_report_is_read_from_the_local_configuration(
            self, local_config, converted):
        """Flat, and a resting BUY 30: an opening order. Whether its market
        replacement could be placed depends on the approval policy, and the
        service does not say. The SDK's own configuration is asked instead;
        anything but a plain yes or no there - or no configuration to read -
        is taken as REQUIRED, the answer that leaves the working order in
        place."""
        floor = _floor(0)
        order = floor.rest('BUY', 30)
        self._policy_cannot_be_read(floor, local_config)

        result = floor.to_market(order, script=[('end', 'Cancelled', 'reported')])

        assert result.is_success() is converted
        if converted:
            assert _sent(floor) == [('BUY', 30, 'MARKET', AMD.conId)]
        else:
            assert result.not_submitted and 'NOT cancelled' in result.error
            assert floor.cancel_requests == [] and floor.replacements == []
            assert order.status == 'Submitted'

    @pytest.mark.parametrize('status', [{'ib_upstream_connected': True}, {'require_proposal_approval': 'no'},
                                        {'require_proposal_approval': None}, None, 'ok'],
                             ids=['no such key', 'text', 'null', 'no status', 'not a mapping'])
    def test_a_status_that_does_not_say_yes_or_no_is_not_an_answer(self, status):
        """The service answers, without a usable policy (an older service; a
        reply that is not what was expected). That is not a "no": the local
        configuration is asked, and here it cannot say either."""
        floor = _floor(0)
        order = floor.rest('BUY', 30)
        floor.get_status = lambda: status

        result = floor.to_market(order, script=[('end', 'Cancelled', 'reported')])

        assert not result.is_success() and result.not_submitted
        assert floor.cancel_requests == [] and floor.replacements == []

    def test_a_reduction_needs_neither(self):
        """Control, and the reason the fallbacks can afford to refuse: an order
        that reduces a held position is never gated, so an unreadable policy
        does not hold an exit back."""
        floor = _floor(50)
        order = floor.rest('SELL', 30)
        self._policy_cannot_be_read(floor, OSError('no configuration'))
        assert floor.to_market(order, script=[('end', 'Cancelled', 'reported')]).is_success()
        assert _sent(floor) == [('SELL', 30, 'MARKET', AMD.conId)]

    def test_an_order_that_is_gone_from_the_book_after_the_cancel_is_not_taken_for_cancelled(self):
        """The cancel is accepted, and the book the service then reports no
        longer has the order (a service that restarted in between rebuilds its
        book from what is working). Gone is not ended: it may have filled.
        Nothing is placed, and the reply says the cancel was not confirmed."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        the_book, looks = floor.get_trades, []

        def a_book_without_the_order():
            looks.append(1)
            trades = the_book()
            if len(looks) > 1:                              # every read after the SDK's first look
                trades = {order_id: trade for order_id, trade in trades.items() if order_id != order.order_id}
            return trades
        floor.get_trades = a_book_without_the_order

        result = floor.to_market(order)

        assert not result.is_success() and 'not confirmed' in result.error
        assert floor.cancel_requests == [order.order_id] and floor.replacements == []
        assert len(looks) > 2                               # it kept looking until its own clock ran out


class TestAnOrderThatHadEndedIsNotBroughtBack:
    """BUG-32, repaired at the SDK's first look at the order (owner decision
    39). The first two tests were its ``xfail(strict)`` pins; they are about
    an order that had ended BEFORE the command, and it is long 50 with a dead
    SELL 50 - the re-issue would have REDUCED the position, which is the case
    the decision is about. The machines above require the opposite for an
    order that ends by itself DURING the command - between the SDK's first
    look at the book and the arrival of its cancel: that order IS replaced at
    market for what it left (``bool(placed) == convertible`` in
    ``the_operator_converts_to_market``), because the SDK cannot tell that
    ending from the confirmation of its own cancel. The repair is at the
    first look and leaves that assertion true. A repair at the server's
    cancel endpoint (a cancel of an order that has already ended is not a
    success) would make it false, and it would have to change with it."""

    @pytest.mark.parametrize('ended', DEAD)
    @pytest.mark.parametrize('filled', [0, 20])
    def test_it_is_not_reissued(self, ended, filled):
        """SELL 50 rested, ended earlier in the session (cancelled by the
        operator, or rejected by the venue) and is still in the book, which
        keeps every order it has seen. `mmr to-market N` used to send SELL at
        market for everything it had not filled."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, filled)
        floor.end(order, ended)

        floor.to_market(order)

        assert floor.replacements == [], f'a {ended} order came back as {_sent(floor)}'

    def test_an_order_the_operator_cancelled_stays_cancelled(self):
        """The same thing as an operator meets it: cancel, the broker confirms,
        and a later `to-market` of that order number."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        assert floor.cancel(order).is_success()
        floor.end(order, 'Cancelled')

        floor.to_market(order)

        assert floor.replacements == [], f'the cancelled order came back as {_sent(floor)}'

    def test_control_the_servers_cancel_of_an_ended_order_answers_success(self):
        """Why the SDK cannot rely on the cancel to tell it: ib_async returns the
        Trade of a finished order, and the endpoint reports that as success."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.end(order, 'Cancelled')

        reply = floor.api.cancel_order(order.order_id)

        assert reply.is_success() and floor.trade(order.order_id).orderStatus.status == 'Cancelled'

    def test_control_an_order_that_filled_is_not_reissued(self):
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, 50)

        result = floor.to_market(order)

        assert not result.is_success() and 'no unfilled quantity' in result.error
        assert floor.cancel_requests == [] and floor.replacements == []

    def test_control_the_same_order_is_converted_while_it_is_working(self):
        """The first two tests are about the order's state, not the fixture."""
        floor = _floor()
        order = floor.rest('SELL', 50)
        floor.fill(order, 20)
        assert floor.to_market(order, script=[('end', 'Cancelled', 'reported')]).is_success()
        assert _sent(floor) == [('SELL', 30, 'MARKET', AMD.conId)]
