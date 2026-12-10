"""Did IB accept the protective order? - judged on what ib_async 3 really produces.

``order_acceptance.classify`` reads a Trade's status and log; ``await_acceptance``
polls it until the verdict is decisive. A wrong ACCEPTED reports a position
protected that is not; a wrong REJECTED re-places the stop it displaced beside
(or instead of) an order that is working. Until now the verdict was tested on
six hand-built Trades, one of them in a shape ib_async 3 does not produce (a
rejected new order as ``ValidationError`` + 321: that is ib_async 2; 3 reads
``Cancelled``), and in no test did the verdict change during the wait.

What is here:

* THE TABLE. Every error code ib_async knows about for an order (its four
  lists, the 2100-2199 notices, and codes on no list) x the four moments it
  can arrive in (before TWS accepted the order, after, with a cancel pending,
  with a modification pending), each built by the real wrapper from the
  gateway's frames. What the wrapper makes of it is pinned, and what MMR
  concludes from it is checked against an expected verdict written out here.
* THE DEFECT the table exposes (BUG-43, strict xfail): a warning that arrives
  before the order's first status leaves the order live and MMR calls it
  REJECTED.
* A property over arbitrary sequences of broker messages.
* The wait itself, on a virtual clock (no wall clock in any assertion).
* The verdict's consequence, end to end on the real stack: a rejection that
  arrives after the receipt restores the displaced stop; an acceptance that
  arrives after the receipt does not.
"""
import asyncio
from decimal import Decimal
from types import SimpleNamespace

import pytest
from hypothesis import assume, example, given, settings, strategies as st
from ib_async import Stock

from ib_boundary_harness import close_trader, real_ib, trader_on_real_ib
from review.test_review_order_contract import _stock
from trader.common.ib_compat import new_stop_order
from trader.trading import order_acceptance as oa
from trader.trading.order_acceptance import ACCEPTED, REJECTED, UNCONFIRMED

ACCOUNT = 'DU_REVIEW_FAKE'
AAA = Stock('AAA', 'SMART', 'USD', conId=1)

# ---------------------------------------------------------------------------
# ib_async's order-error lists, written out. They are NOT read from the
# library at collection time: a list an upgrade empties must fail the first
# test below, not quietly shrink the table.
# ---------------------------------------------------------------------------
WARNING_CODES = (105, 110, 131, 165, 321, 329, 399, 404, 434, 481, 492, 1100, 1101, 1102,
                 10018, 10090, 10091, 10167, 10233, 10349)
ENDS_UNLESS_MODIFIED_CODES = (104, 109, 134, 160, 163, 201, 355, 382, 383, 388, 403, 422, 439, 440, 441,
                              442, 443, 444, 10240, 10241, 10242, 10311, 10329, 10341)
REFUSED_CANCEL_CODES = (136, 137, 161, 10148)
REFUSED_REQUEST_CODES = (110, 321)
INFORMATIONAL_CODES = (2100, 2109, 2150, 2199)        # the 2100-2199 range, both ends
# On none of ib_async's lists: 202 "Order cancelled", 10327 (the OCA revision
# IB refuses), 10052 (no time in force), 135, and the neighbours of the range.
UNLISTED_CODES = (135, 202, 2099, 2200, 10052, 10327)

PHASES = ('new', 'accepted', 'cancelling', 'modified')

# code class -> phase -> (the status the wrapper leaves, is the order still live, the verdict MMR must give)
LIVE, OVER = True, False
EXPECTED = {
    # A plain warning: the order is live, whatever it was doing.
    'warning': {
        'new': ('ValidationError', LIVE, UNCONFIRMED),
        'accepted': ('ValidationError', LIVE, ACCEPTED),
        'cancelling': ('ValidationError', LIVE, ACCEPTED),
        'modified': ('ValidationError', LIVE, ACCEPTED),
    },
    # 110 / 321 refuse the request they name: a new order ends; an accepted one was only refused a change.
    'refused request': {
        'new': ('Cancelled', OVER, REJECTED),
        'accepted': ('ValidationError', LIVE, ACCEPTED),
        'cancelling': ('ValidationError', LIVE, ACCEPTED),
        'modified': ('ValidationError', LIVE, ACCEPTED),
    },
    # These end the order - unless it was modified after TWS took it, when they refuse the modification.
    'ends unless modified': {
        'new': ('Cancelled', OVER, REJECTED),
        'accepted': ('Cancelled', OVER, REJECTED),
        'cancelling': ('Cancelled', OVER, REJECTED),
        'modified': ('ValidationError', LIVE, ACCEPTED),
    },
    # A refused cancel changes nothing.
    'refused cancel': {
        'new': ('PendingSubmit', LIVE, UNCONFIRMED),
        'accepted': ('PreSubmitted', LIVE, ACCEPTED),
        'cancelling': ('PendingCancel', LIVE, UNCONFIRMED),
        'modified': ('PreSubmitted', LIVE, ACCEPTED),
    },
    # 10349 "TIF set by preset": MMR's wrapper patch keeps it off the order's status.
    'intercepted by MMR': {
        'new': ('PendingSubmit', LIVE, UNCONFIRMED),
        'accepted': ('PreSubmitted', LIVE, ACCEPTED),
        'cancelling': ('PendingCancel', LIVE, UNCONFIRMED),
        'modified': ('PreSubmitted', LIVE, ACCEPTED),
    },
    # 2100-2199: notices (2109 on every MKT / STP MMR sends).
    'informational': {
        'new': ('ValidationError', LIVE, UNCONFIRMED),
        'accepted': ('ValidationError', LIVE, ACCEPTED),
        'cancelling': ('ValidationError', LIVE, ACCEPTED),
        'modified': ('ValidationError', LIVE, ACCEPTED),
    },
    # Anything else ends the order, in every phase. For a MODIFIED order that
    # is ib_async's reading, not the broker's: IB keeps the order on its old
    # terms after 10327 and the Trade says Cancelled. MMR modifies nothing
    # today; a path that starts to must re-read open orders before believing it.
    'unlisted': {phase: ('Cancelled', OVER, REJECTED) for phase in PHASES},
}


def _class_of(code):
    if code == 10349:
        return 'intercepted by MMR'
    if code in REFUSED_REQUEST_CODES:
        return 'refused request'
    if code in WARNING_CODES:
        return 'warning'
    if code in ENDS_UNLESS_MODIFIED_CODES:
        return 'ends unless modified'
    if code in REFUSED_CANCEL_CODES:
        return 'refused cancel'
    if code in INFORMATIONAL_CODES:
        return 'informational'
    assert code in UNLISTED_CODES, code
    return 'unlisted'


ALL_CODES = tuple(sorted(set(WARNING_CODES + ENDS_UNLESS_MODIFIED_CODES + REFUSED_CANCEL_CODES
                             + REFUSED_REQUEST_CODES + INFORMATIONAL_CODES + UNLISTED_CODES)))
CELLS = [(code, phase) for code in ALL_CODES for phase in PHASES]

BUG_43 = ('BUG-43: a warning that arrives before the order\'s first status leaves the order live at the '
          'broker (ValidationError) and classify calls it REJECTED')


def _is_bug_43_cell(code, phase):
    return _class_of(code) == 'warning' and phase == 'new'


def _stop():
    return new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC')


def _in_phase(phase):
    """``(ib, gateway, trade)`` with one protective order in ``phase``, built
    by the real ``IB.placeOrder`` / ``cancelOrder`` and the gateway's frames."""
    ib, gateway = real_ib()
    trade = ib.placeOrder(AAA, _stop())
    if phase != 'new':
        gateway.accept(trade.order.orderId, 'PreSubmitted')
    if phase == 'cancelling':
        ib.cancelOrder(trade.order)
    if phase == 'modified':
        ib.placeOrder(trade.contract, trade.order)
    return ib, gateway, trade


def _after(code, phase):
    ib, gateway, trade = _in_phase(phase)
    gateway.error(trade.order.orderId, code, f'text of {code}')
    return trade


class TestTheTable:
    def test_the_lists_above_are_ib_asyncs(self):
        import ib_async.wrapper as wrapper
        assert set(WARNING_CODES) == wrapper._WARNING_CODES
        assert set(ENDS_UNLESS_MODIFIED_CODES) == wrapper._ENDS_UNMODIFIED_ORDER_CODES
        assert set(REFUSED_CANCEL_CODES) == wrapper._REFUSED_CANCEL_CODES
        assert set(REFUSED_REQUEST_CODES) == wrapper._REFUSED_REQUEST_CODES
        listed = wrapper._WARNING_CODES | wrapper._ENDS_UNMODIFIED_ORDER_CODES | wrapper._REFUSED_CANCEL_CODES
        assert not listed & set(UNLISTED_CODES) and not listed & set(INFORMATIONAL_CODES)

    def test_every_class_states_every_phase(self):
        assert all(tuple(row) == PHASES for row in EXPECTED.values())
        assert {_class_of(code) for code in ALL_CODES} == set(EXPECTED)

    @pytest.mark.parametrize('code, phase', CELLS)
    def test_what_the_wrapper_makes_of_the_message(self, code, phase):
        # ib_async's half: pinned so that an upgrade which changes what a code
        # does to an order is noticed here, by name.
        trade = _after(code, phase)
        status, live, _ = EXPECTED[_class_of(code)][phase]
        assert trade.orderStatus.status == status
        assert trade.isActive() is live and trade.isDone() is (not live)

    @pytest.mark.parametrize('code, phase', [
        pytest.param(code, phase, marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_43))
        if _is_bug_43_cell(code, phase) else (code, phase) for code, phase in CELLS])
    def test_the_verdict(self, code, phase):
        trade = _after(code, phase)
        _, live, verdict = EXPECTED[_class_of(code)][phase]
        assert oa.classify(trade)[0] == verdict
        # the two ways a verdict does harm, stated once for the whole table
        assert not (oa.classify(trade)[0] == REJECTED and live), 'a live order was called REJECTED'
        assert not (oa.classify(trade)[0] == ACCEPTED and not live), 'a finished order was called ACCEPTED'

    @pytest.mark.parametrize('status, verdict', [
        ('PendingSubmit', UNCONFIRMED), ('ApiPending', UNCONFIRMED), ('PendingCancel', UNCONFIRMED),
        ('PreSubmitted', ACCEPTED), ('Submitted', ACCEPTED), ('Filled', ACCEPTED),
        ('Cancelled', REJECTED), ('ApiCancelled', REJECTED), ('Inactive', REJECTED),
    ])
    def test_a_status_from_the_broker_alone(self, status, verdict):
        ib, gateway, trade = _in_phase('new')
        gateway.status(trade.order.orderId, status)
        assert trade.orderStatus.status == status
        assert oa.classify(trade)[0] == verdict

    def test_a_dropped_socket_is_no_verdict(self):
        ib, gateway, trade = _in_phase('accepted')
        gateway.drop_socket()
        assert trade.orderStatus.status == 'Disconnected'
        assert oa.classify(trade)[0] == UNCONFIRMED


class TestTheReasonGiven:
    """The text of a rejection is the broker's last message about the order
    that is not a 2100-2199 notice."""

    def test_the_rejection_names_the_brokers_error(self):
        trade = _after(201, 'new')
        assert oa.classify(trade) == (REJECTED, 'Cancelled: Error 201, reqId 100: text of 201')

    def test_a_held_order_that_is_later_cancelled_names_the_warning(self):
        # 399 "will not be placed at the exchange until ..." and then a cancel
        # with no text of its own: the warning is the last thing IB said.
        ib, gateway, trade = _in_phase('accepted')
        gateway.error(trade.order.orderId, 399, 'Warning: Your order will not be placed at the exchange until 09:30:00')
        gateway.status(trade.order.orderId, 'Cancelled')
        verdict, reason = oa.classify(trade)
        assert verdict == REJECTED
        assert reason == 'Cancelled: Warning 399, reqId 100: Warning: Your order will not be placed at the exchange until 09:30:00'

    def test_of_two_messages_the_one_the_broker_sent_last_is_the_reason(self):
        # Held until the open (399) and then refused outright (201): the operator is shown why the order
        # ended, not the earlier warning about when it would have been placed.
        ib, gateway, trade = _in_phase('accepted')
        order_id = trade.order.orderId
        gateway.error(order_id, 399, 'Warning: Your order will not be placed at the exchange until 09:30:00')
        gateway.error(order_id, 201, 'Order rejected - reason: the stop price is through the market')
        assert [entry.errorCode for entry in trade.log if entry.errorCode] == [399, 201]
        assert oa.classify(trade) == (
            REJECTED, 'Cancelled: Error 201, reqId 100: Order rejected - reason: the stop price is through the market')

    def test_a_notice_after_the_brokers_error_does_not_replace_it(self):
        # ... and "last" skips the 2100-range notices wherever they stand. Built by hand: ib_async logs
        # nothing more for an order that has ended.
        import datetime as dt
        from ib_async.objects import TradeLogEntry
        from ib_async.order import OrderStatus, Trade
        at = dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc)
        trade = Trade(AAA, _stop(), OrderStatus(status='Cancelled'))
        trade.log = [TradeLogEntry(at, 'ValidationError', 'held until the open', 399),
                     TradeLogEntry(at, 'ValidationError', 'outside regular hours is ignored', 2109),
                     TradeLogEntry(at, 'Cancelled', 'the stop price is through the market', 201),
                     TradeLogEntry(at, 'Cancelled', 'outside regular hours is ignored', 2109)]
        assert oa.classify(trade) == (REJECTED, 'Cancelled: the stop price is through the market')
        trade.log = trade.log[:2]
        assert oa.classify(trade) == (REJECTED, 'Cancelled: held until the open')

    @pytest.mark.parametrize('code, named', [(2099, True), (2100, False), (2109, False), (2199, False), (2200, True)])
    def test_a_notice_in_the_2100_range_is_never_the_reason(self, code, named):
        # Built by hand on purpose: ib_async itself ends an order for 2099 /
        # 2200, so only a hand-built log can put each side of the boundary
        # next to the same final status.
        import datetime as dt
        from ib_async.objects import TradeLogEntry
        from ib_async.order import OrderStatus, Trade
        trade = Trade(AAA, _stop(), OrderStatus(status='Inactive'))
        trade.log = [TradeLogEntry(dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc), 'ValidationError', f'text of {code}', code),
                     TradeLogEntry(dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc), 'Inactive', '', 0)]
        assert oa.classify(trade) == (REJECTED, f'Inactive: text of {code}' if named else 'Inactive')

    def test_an_order_with_no_message_at_all_gives_its_status(self):
        ib, gateway, trade = _in_phase('new')
        gateway.status(trade.order.orderId, 'Inactive')
        assert oa.classify(trade) == (REJECTED, 'Inactive')

    def test_something_that_is_not_a_trade_is_unconfirmed(self):
        assert oa.classify(None) == (UNCONFIRMED, '')
        assert oa.classify(SimpleNamespace(orderStatus=None, log=None)) == (UNCONFIRMED, '')
        assert oa.classify(SimpleNamespace(orderStatus=SimpleNamespace(status=None), log=())) == (UNCONFIRMED, '')

    def test_the_reason_always_opens_with_the_status_the_order_is_in(self):
        # ... also on the one path that does not end in a finished status: a
        # marker with a hard code on an order that never worked (the verdict
        # itself is BUG-43's; this is only what the operator is shown).
        import datetime as dt
        from ib_async.objects import TradeLogEntry
        from ib_async.order import OrderStatus, Trade
        trade = Trade(AAA, _stop(), OrderStatus(status='ValidationError'))
        trade.log = [TradeLogEntry(dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc), 'ValidationError', 'Missing order exchange', 321)]
        assert oa.classify(trade)[1].startswith('ValidationError')
        assert 'None' not in oa.classify(trade)[1]

    def test_a_log_entry_that_is_not_ib_asyncs_is_read_for_what_it_has(self):
        # The log is read defensively: an entry with no status, no message or
        # no code neither raises nor invents a reason.
        bare = SimpleNamespace()
        only_text = SimpleNamespace(message='the exchange is closed')            # no status, no errorCode
        only_marker = SimpleNamespace(status='ValidationError')                   # no message, no errorCode
        cancelled = lambda *log: SimpleNamespace(orderStatus=SimpleNamespace(status='Cancelled'), log=list(log))
        assert oa.classify(cancelled(bare)) == (REJECTED, 'Cancelled')
        assert oa.classify(cancelled(only_text, bare)) == (REJECTED, 'Cancelled: the exchange is closed')
        assert oa.classify(cancelled(only_marker)) == (REJECTED, 'Cancelled')
        pending = SimpleNamespace(orderStatus=SimpleNamespace(status='PendingSubmit'), log=[bare, only_text])
        assert oa.classify(pending) == (UNCONFIRMED, 'PendingSubmit')
        # a marker with no code at all is not a 2100-range notice
        marked = SimpleNamespace(orderStatus=SimpleNamespace(status='ValidationError'), log=[bare, only_marker])
        assert oa.classify(marked)[1] == 'ValidationError'
        worked = SimpleNamespace(orderStatus=SimpleNamespace(status='ValidationError'),
                                 log=[SimpleNamespace(status='Submitted'), bare, only_marker])
        assert oa.classify(worked) == (ACCEPTED, 'ValidationError')


# ---------------------------------------------------------------------------
# Any sequence of broker messages
# ---------------------------------------------------------------------------

_WORKING_WORDS = ('PreSubmitted', 'Submitted', 'Filled')
_EVENT = st.one_of(
    st.tuples(st.just('accept'), st.sampled_from(('PreSubmitted', 'Submitted'))),
    st.tuples(st.just('status'), st.sampled_from(
        ('PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel', 'Filled',
         'Cancelled', 'ApiCancelled', 'Inactive'))),
    st.tuples(st.just('error'), st.sampled_from(ALL_CODES)),
    st.tuples(st.just('cancel'), st.none()),
    st.tuples(st.just('modify'), st.none()),
)


def _play(events):
    """Apply ``events`` to one freshly placed order; after each, yield
    ``(trade, the broker has reported it working at some point)``."""
    ib, gateway = real_ib()
    trade = ib.placeOrder(AAA, _stop())
    worked = False
    for kind, argument in events:
        if kind == 'accept':
            gateway.accept(trade.order.orderId, argument)
            worked = True
        elif kind == 'status':
            gateway.status(trade.order.orderId, argument)
            worked = worked or argument in _WORKING_WORDS
        elif kind == 'error':
            gateway.error(trade.order.orderId, argument, f'text of {argument}')
        elif kind == 'cancel':
            ib.cancelOrder(trade.order)
        else:
            ib.placeOrder(trade.contract, trade.order)
        yield trade, worked


def _check(trade, worked):
    verdict = oa.classify(trade)[0]
    status = trade.orderStatus.status
    # A live order is never called rejected (the displaced stop would be
    # re-placed beside it, or it would be cancelled to make room).
    assert not (verdict == REJECTED and trade.isActive()), (status, [(e.status, e.errorCode) for e in trade.log])
    # A finished order is never called accepted (a naked position reported protected) -
    # except a filled one: it did its job.
    assert not (verdict == ACCEPTED and trade.isDone() and status != 'Filled'), status
    # ACCEPTED is never claimed for an order the broker has not reported working.
    assert not (verdict == ACCEPTED and not worked), status
    # No verdict means the order may still be working: a finished order always has one.
    assert not (verdict == UNCONFIRMED and trade.isDone()), status


class TestAnySequenceOfBrokerMessages:
    @settings(max_examples=300, deadline=None)
    @given(first=st.sampled_from(('PreSubmitted', 'Submitted')), events=st.lists(_EVENT, max_size=8))
    def test_once_the_broker_has_reported_the_order_working(self, first, events):
        for trade, worked in _play([('accept', first), *events]):
            _check(trade, worked)

    # raises=: the two pinned examples run first and fail on one line, so what Hypothesis raises is that
    # AssertionError itself (several DISTINCT failures would arrive as an exception group, and read as a failure).
    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_43)
    @settings(max_examples=300, deadline=None)
    @example(events=[('error', 399)])
    @example(events=[('error', 404), ('accept', 'PreSubmitted')])
    @given(events=st.lists(_EVENT, max_size=8))
    def test_from_the_moment_of_the_receipt(self, events):
        for trade, worked in _play(events):
            _check(trade, worked)


# ---------------------------------------------------------------------------
# The wait
# ---------------------------------------------------------------------------

class _Clock:
    """A virtual clock standing in for ``time.monotonic`` and ``asyncio.sleep``
    inside order_acceptance: sleeping advances it and fires what fell due."""

    def __init__(self):
        self.now = 1000.0
        self.sleeps = []
        self.due = []

    def monotonic(self):
        return self.now

    async def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds
        for at, action in [item for item in self.due if item[0] <= self.now]:
            self.due.remove((at, action))
            action()

    def at(self, seconds_from_now, action):
        self.due.append((self.now + seconds_from_now, action))

    def run(self, coroutine):
        originals = oa.time, oa.asyncio
        oa.time = SimpleNamespace(monotonic=self.monotonic)
        oa.asyncio = SimpleNamespace(sleep=self.sleep)
        try:
            return asyncio.run(coroutine)
        finally:
            oa.time, oa.asyncio = originals


def _pending():
    ib, gateway = real_ib()
    return gateway, ib.placeOrder(AAA, _stop())


_TIMEOUT = st.floats(min_value=0.5, max_value=10.0, allow_nan=False)
_POLL = st.sampled_from((0.01, 0.05, 0.25))


class TestTheWait:
    @settings(max_examples=100, deadline=None)
    @given(timeout=_TIMEOUT, poll=_POLL, fraction=st.floats(min_value=0.0, max_value=0.95),
           outcome=st.sampled_from(('Submitted', 'PreSubmitted', 'Cancelled', 'Inactive', 321, 201)))
    def test_a_verdict_that_arrives_during_the_wait_is_returned_within_one_poll(self, timeout, poll, fraction, outcome):
        # IB's rejection arrives tens of milliseconds AFTER placeOrder returned.
        gateway, trade = _pending()
        clock = _Clock()
        arrives = fraction * (timeout - poll)
        assume(arrives >= 0)
        if isinstance(outcome, int):
            clock.at(arrives, lambda: gateway.error(trade.order.orderId, outcome, 'refused'))
        else:
            clock.at(arrives, lambda: gateway.status(trade.order.orderId, outcome))

        verdict, _ = clock.run(oa.await_acceptance(trade, timeout=timeout, poll=poll))

        assert verdict == (ACCEPTED if outcome in ('Submitted', 'PreSubmitted') else REJECTED)
        waited = clock.now - 1000.0
        # seen at the first poll after it arrived (to the float error of adding polls up)
        assert arrives - 1e-6 <= waited < arrives + poll + 1e-6
        assert clock.sleeps and all(step == poll for step in clock.sleeps)
        assert abs(len(clock.sleeps) - max(1.0, arrives / poll)) < 1 + 1e-6

    @settings(max_examples=50, deadline=None)
    @given(timeout=_TIMEOUT, poll=_POLL)
    def test_without_a_verdict_it_gives_up_at_the_deadline_and_says_unconfirmed(self, timeout, poll):
        gateway, trade = _pending()
        clock = _Clock()
        verdict, status = clock.run(oa.await_acceptance(trade, timeout=timeout, poll=poll))
        assert (verdict, status) == (UNCONFIRMED, 'PendingSubmit')
        waited = clock.now - 1000.0
        assert timeout - 1e-6 <= waited < timeout + poll + 1e-6

    @pytest.mark.parametrize('status, verdict', [('Submitted', ACCEPTED), ('Cancelled', REJECTED)])
    def test_a_verdict_already_there_is_returned_without_waiting(self, status, verdict):
        gateway, trade = _pending()
        gateway.status(trade.order.orderId, status)
        clock = _Clock()
        assert clock.run(oa.await_acceptance(trade, timeout=4.0, poll=0.05))[0] == verdict
        assert clock.sleeps == []

    def test_the_defaults_are_four_seconds_in_fifty_millisecond_steps(self):
        gateway, trade = _pending()
        clock = _Clock()
        clock.run(oa.await_acceptance(trade))
        assert set(clock.sleeps) == {0.05}
        assert 4.0 - 1e-6 <= clock.now - 1000.0 < 4.05 + 1e-6

    def test_the_wait_ends_at_the_deadline_not_one_poll_after_it(self):
        # Exactly representable times: four polls of 0.25 s reach a 1 s deadline to the bit.
        gateway, trade = _pending()
        clock = _Clock()
        clock.run(oa.await_acceptance(trade, timeout=1.0, poll=0.25))
        assert clock.sleeps == [0.25] * 4 and clock.now == 1001.0

    def test_a_verdict_that_arrives_after_the_deadline_is_not_waited_for(self):
        gateway, trade = _pending()
        clock = _Clock()
        clock.at(5.0, lambda: gateway.status(trade.order.orderId, 'Submitted'))
        assert clock.run(oa.await_acceptance(trade, timeout=1.0, poll=0.05))[0] == UNCONFIRMED
        assert trade.orderStatus.status == 'PendingSubmit'


# ---------------------------------------------------------------------------
# What the verdict does, end to end
# ---------------------------------------------------------------------------

@pytest.fixture
def stack(tmp_path):
    made = []

    def build(**kwargs):
        trader, ib, gateway = trader_on_real_ib(tmp_path, **kwargs)
        trader.ACCEPTANCE_TIMEOUT_S = 3.0
        trader.executioner._cancel_wait_timeout = 1.0
        made.append(trader)
        return trader, ib, gateway

    yield build
    for trader in made:
        close_trader(trader)


def _gateway_that(gateway, trail):
    """Stops are taken at once; ``trail(request)`` scripts what happens to a
    TRAIL (the replacement under test); cancels are confirmed."""
    def on_place(request):
        if request.order.orderType == 'TRAIL':
            trail(request)
        else:
            gateway.accept(request.orderId, 'PreSubmitted')
    gateway.on_place = on_place
    gateway.on_cancel = lambda order_id: gateway.status(order_id, 'Cancelled')


def _later(action, delay=0.05):
    asyncio.get_running_loop().call_later(delay, action)


def _working(ib):
    return [(t.order.orderType, float(t.order.totalQuantity)) for t in ib.openTrades()]


class TestWhatTheVerdictDoes:
    """A position of 100 with a working stop; the operator replaces the stop
    with a trailing stop. Coordination cancels the stop to make room."""

    async def _stop_then_trail(self, trader):
        stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8, order_ref='proposal')
        assert stop.is_success(), stop.error
        result = await trader.place_standalone_order(_stock(), 'SELL', 100, 'TRAIL', trailing_percent=5)
        return stop, result

    @pytest.mark.asyncio
    async def test_a_rejection_that_arrives_after_the_receipt_restores_the_displaced_stop(self, stack):
        trader, ib, gateway = stack(held=100)
        _gateway_that(gateway, lambda request: _later(lambda: gateway.error(
            request.orderId, 321, "Error validating request.-'bN' : cause - Missing order exchange")))

        stop, result = await self._stop_then_trail(trader)

        assert not result.is_success()
        assert 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error
        assert 'Missing order exchange' in result.error
        assert 're-placed' in result.error and 'UNPROTECTED' not in result.error
        # the wire: the stop, the replacement, and the stop again on its old terms under a new id
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        restored = sent[2]
        assert (restored.order.auxPrice, Decimal(restored.order.totalQuantity), restored.order.tif) == (8.0, 100, 'GTC')
        assert restored.orderId not in (sent[0].orderId, sent[1].orderId)
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        # exactly one protective order is working afterwards
        assert _working(ib) == [('STP', 100.0)]

    # The restore's own verdict: the stop MMR re-places is an order like any other, and the broker may say
    # nothing about it inside the wait, or refuse it too.
    @staticmethod
    def _gateway_that_rejects_the_trail(gateway, restored):
        """The first stop is taken; the TRAIL that replaces it is rejected
        after the receipt; ``restored(request)`` scripts what the broker says
        about the stop MMR then re-places. Cancels are confirmed."""
        stops = []

        def on_place(request):
            if request.order.orderType == 'TRAIL':
                _later(lambda: gateway.error(
                    request.orderId, 321, "Error validating request.-'bN' : cause - Missing order exchange"))
                return
            stops.append(request.orderId)
            if len(stops) == 1:
                gateway.accept(request.orderId, 'PreSubmitted')
            else:
                restored(request)
        gateway.on_place = on_place
        gateway.on_cancel = lambda order_id: gateway.status(order_id, 'Cancelled')

    @pytest.mark.asyncio
    async def test_a_re_placed_stop_the_broker_has_said_nothing_about_is_reported_re_placed_not_lost(self, stack):
        # TODAY'S BEHAVIOUR: it was sent and nothing says it failed, so it counts as restored. "UNPROTECTED"
        # would be a false alarm about a stop that may be working.
        trader, ib, gateway = stack(held=100)
        trader.ACCEPTANCE_TIMEOUT_S = 1.0
        self._gateway_that_rejects_the_trail(gateway, restored=lambda request: None)

        stop, result = await self._stop_then_trail(trader)

        assert not result.is_success() and 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert f're-placed as [{sent[2].orderId}]' in result.error
        assert 'UNPROTECTED' not in result.error and 'COULD NOT BE RESTORED' not in result.error
        # one protective order at the broker's door, still waiting for its word
        assert _working(ib) == [('STP', 100.0)]
        assert [t.orderStatus.status for t in ib.openTrades()] == ['PendingSubmit']

    @pytest.mark.asyncio
    async def test_a_re_placed_stop_the_broker_refuses_as_well_is_reported_lost(self, stack):
        trader, ib, gateway = stack(held=100)
        self._gateway_that_rejects_the_trail(gateway, restored=lambda request: gateway.error(
            request.orderId, 201, 'Order rejected - reason: no trading permission'))

        stop, result = await self._stop_then_trail(trader)

        assert not result.is_success() and 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error
        assert [request.order.orderType for request in gateway.place_requests()] == ['STP', 'TRAIL', 'STP']
        assert f'[{stop.obj.order.orderId}] WAS CANCELLED AND COULD NOT BE RESTORED' in result.error
        assert 'AUDIT IS UNPROTECTED' in result.error and 're-placed' not in result.error
        assert _working(ib) == []                       # nothing protects the position, and the operator is told

    @pytest.mark.asyncio
    async def test_an_acceptance_that_arrives_after_the_receipt_reports_the_replacement_placed(self, stack):
        trader, ib, gateway = stack(held=100)
        _gateway_that(gateway, lambda request: _later(lambda: gateway.accept(request.orderId, 'PreSubmitted')))

        stop, result = await self._stop_then_trail(trader)

        assert result.is_success(), result.error
        assert any('cancelled working STP SELL 100 AUDIT' in line for line in result.warnings)
        assert [request.order.orderType for request in gateway.place_requests()] == ['STP', 'TRAIL']
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('TRAIL', 100.0)]
        assert result.obj.orderStatus.status == 'PreSubmitted'      # the wait ended on the acceptance

    @pytest.mark.asyncio
    async def test_no_word_from_the_broker_is_not_a_rejection(self, stack):
        # Nothing restores the old stop on silence: the replacement may be working.
        trader, ib, gateway = stack(held=100)
        trader.ACCEPTANCE_TIMEOUT_S = 0.2
        _gateway_that(gateway, lambda request: None)

        stop, result = await self._stop_then_trail(trader)

        assert result.is_success(), result.error
        assert [request.order.orderType for request in gateway.place_requests()] == ['STP', 'TRAIL']
        assert _working(ib) == [('TRAIL', 100.0)] and result.obj.orderStatus.status == 'PendingSubmit'

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_43)
    @pytest.mark.asyncio
    async def test_a_replacement_the_broker_is_holding_is_not_removed(self, stack):
        # 399 "will not be placed at the exchange until 09:30" arrives before
        # the order's first status; the order is accepted and held (and IB
        # says nothing more inside the wait). Today the verdict is REJECTED:
        # the restore cancels the live replacement, re-places the old stop,
        # and the operator is told IB rejected it.
        trader, ib, gateway = stack(held=100)
        trader.ACCEPTANCE_TIMEOUT_S = 0.3
        _gateway_that(gateway, lambda request: gateway.error(
            request.orderId, 399, 'Order Message:\nSELL 100 AUDIT NYSE\nWarning: Your order will '
                                  'not be placed at the exchange until 2026-12-09 09:30:00 US/Eastern'))

        stop, result = await self._stop_then_trail(trader)

        assert result.is_success(), result.error
        assert [request.order.orderType for request in gateway.place_requests()] == ['STP', 'TRAIL']
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('TRAIL', 100.0)]
