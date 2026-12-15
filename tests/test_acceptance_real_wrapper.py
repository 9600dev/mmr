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
* THE DEFECT the table exposes (BUG-43): a warning that arrives before the
  order's first status leaves the order live and MMR calls it REJECTED. For
  the two messages MMR's own table called notices about an accepted order -
  10349 behind an earlier marker, and the 399 "will not be placed at the
  exchange until" hold - it was fixed first (``TestANoticeAboutALiveOrder``,
  and the end-to-end tests at the bottom). Which of the other warning codes
  ib_async keeps live leave a NEW order alive was the owner's decision N3,
  answered 2026-12-13 (decision 48): "404, 481, 10233, 131, 10018 are
  notices; 110 and 321 stay rejections when the order never worked; 105, 329,
  434, 492 and other 399 texts keep today's verdict". The five are fixed
  (``TestTheFiveNoticesOfDecision48``); the cells of every other warning code
  stay pinned as strict xfails, by that decision.
* A property over arbitrary sequences of broker messages.
* The verdict against the one given before each of the two fixes, over
  arbitrary logs: each changed exactly one state.
* The TEXT given with a rejection (decision 56): the broker's last message
  that is not a notice about a live order - against the text given before
  that decision over the same logs, and in the reply of the real stack.
* The wait itself, on a virtual clock (no wall clock in any assertion).
* The verdict's consequence, end to end on the real stack: a rejection that
  arrives after the receipt restores the displaced stop; an acceptance that
  arrives after the receipt does not.
* The same for the FIRST protective order on a holding, which displaces
  nothing (`mmr protect` on an unprotected position, the executor's disaster
  stop): the broker's word is waited for there too, a rejection is a failure
  that gives the broker's reason and claims nothing about an earlier order,
  and silence is not a rejection.
"""
import asyncio
import itertools
from decimal import Decimal
from types import SimpleNamespace

import pytest
from hypothesis import assume, example, given, settings, strategies as st
from ib_async import Stock

from ib_boundary_harness import close_trader, real_ib, trader_on_real_ib
from review.test_review_order_contract import _stock
from trader.common.ib_compat import new_stop_order
from trader.trading import order_acceptance as oa
from trader.trading.order_acceptance import ACCEPTED, ENDED, REJECTED, UNCONFIRMED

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

# Decision 48 (N3, the owner, 2026-12-13): "The five known notices: 404, 481,
# 10233, 131, 10018 are notices; 110 and 321 stay rejections when the order
# never worked; 105, 329, 434, 492 and other 399 texts keep today's verdict".
# With IBKR's own text for each (as ib_async's wrapper quotes it).
DECIDED_NOTICE_TEXT = {
    404: 'Shares for this order are not immediately available for short sale. The order will be held while '
         'we attempt to locate the shares.',
    481: 'Order size was reduced.',
    10233: 'Defaults were inherited from CASH preset during the creation of this order.',
    131: 'The sweep-to-fill flag and display size are only valid for US stocks routed through SMART, and '
         'will be ignored.',
    10018: 'Orders use EV warning.',
}
DECIDED_NOTICES = tuple(sorted(DECIDED_NOTICE_TEXT))
# The warning codes whose cell 'new' stays as it is: the four the decision names (and 399 with any text but
# the hold's, which is what the table sends), and the seven it does not name - none of them is said about
# an order (165 is a historical-data message, 1100-1102 the gateway's connectivity, 10090 / 10091 / 10167
# market data), so "every other code" of the decision's brief: today's verdict.
KEPT_AS_TODAY = (105, 165, 329, 399, 434, 492, 1100, 1101, 1102, 10090, 10091, 10167)

BUG_43 = ('decision 48 (N3) keeps today\'s verdict here - a warning that arrives before the order\'s first '
          'status leaves the order live at the broker (ValidationError) and classify calls it REJECTED. '
          'Fixed for 10349, for 399 with the "will not be placed at the exchange until" text and, by that '
          'decision, for 404, 481, 10233, 131 and 10018. The owner left 105, 329, 434, 492 and every other '
          '399 text as they are "until someone has seen what the order does", and named no other code '
          '(165, 1100-1102, 10090, 10091, 10167 are not said about an order): this cell is the part of '
          'BUG-43 that stays, and a change to it is a new decision')


# The owner's answer of 2026-12-15: "your own cancel inside the wait is not read as a rejection". One cell of
# the table is that state - 202 is IB's confirmation of a cancel, here of the cancel the 'cancelling' phase
# asked for. The order is over and it is ENDED, not REJECTED: nothing is put back for it. Every other code
# that ends an order whose cancel was pending (201 and the rest of the list, the other unlisted codes) is
# the broker's word against the order and stays a rejection.
CANCEL_CONFIRMED = (202, 'cancelling')


def _is_bug_43_cell(code, phase):
    return _class_of(code) == 'warning' and phase == 'new' and code not in DECIDED_NOTICES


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

    def test_the_cells_still_marked_are_the_twelve_the_decision_leaves_as_they_are(self):
        # Seventeen warning codes had their cell 'new' marked. Decision 48 made five of them notices; the
        # other twelve keep the verdict they had, and nothing else in the table is marked.
        marked = [(code, phase) for code, phase in CELLS if _is_bug_43_cell(code, phase)]
        assert marked == [(code, 'new') for code in KEPT_AS_TODAY]
        assert DECIDED_NOTICES == (131, 404, 481, 10018, 10233)
        assert sorted((*DECIDED_NOTICES, *KEPT_AS_TODAY)) == sorted(
            code for code in ALL_CODES if _class_of(code) == 'warning')
        assert not set(DECIDED_NOTICES) & set(REFUSED_REQUEST_CODES)              # 110 and 321 stay rejections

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
        if (code, phase) == CANCEL_CONFIRMED:
            verdict = ENDED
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
    that is not a notice about a live order (the rule the verdict reads:
    ``ib_informational.is_live_order_notice``). Until decision 56 only the
    2100-2199 range was passed over, so the hold notice of an order that IB
    had taken, and that ended afterwards, was given as why it ended."""

    def test_the_rejection_names_the_brokers_error(self):
        trade = _after(201, 'new')
        assert oa.classify(trade) == (REJECTED, 'Cancelled: Error 201, reqId 100: text of 201')

    def test_a_held_order_that_is_later_cancelled_gives_its_status_not_the_hold_notice(self):
        # 399 "will not be placed at the exchange until ..." and then a cancel with no text of its own.
        # The hold said that IB had TAKEN the order; it does not say why the order ended, and it is not
        # given as the cause (decision 56). The reason used to read
        # 'Cancelled: Warning 399, reqId 100: Warning: Your order will not be placed at the exchange until 09:30:00'.
        ib, gateway, trade = _in_phase('accepted')
        gateway.error(trade.order.orderId, 399, 'Warning: Your order will not be placed at the exchange until 09:30:00')
        gateway.status(trade.order.orderId, 'Cancelled')
        assert [entry.errorCode for entry in trade.log if entry.errorCode] == [399]
        verdict, reason = oa.classify(trade)
        assert verdict == REJECTED
        assert reason == 'Cancelled'

    @pytest.mark.parametrize('ended', ['Cancelled', 'ApiCancelled', 'Inactive'])
    @pytest.mark.parametrize('codes', [(code,) for code in (2109, 10349, 399, 131, 404, 481, 10018, 10233)]
                             + [(404, 399), (2109, 10349, 481), (399, 2109, 10233, 131, 10018)], ids=str)
    def test_no_notice_about_a_live_order_is_given_as_the_reason(self, codes, ended):
        # Every message MMR calls a notice about a live order, as IBKR words it, alone and in a row, on
        # an order that then ends without a message of its own: the status, and nothing after it.
        ib, gateway, trade = _in_phase('accepted')
        for code in codes:
            gateway.error(trade.order.orderId, code, ALL_NOTICE_TEXT[code])
        gateway.status(trade.order.orderId, ended)
        logged = [entry for entry in trade.log if entry.errorCode]
        assert [entry.errorCode for entry in logged] == list(codes)                  # each one was logged
        assert all(ALL_NOTICE_TEXT[code] in entry.message for code, entry in zip(codes, logged))
        assert oa.classify(trade) == (REJECTED, ended)

    @pytest.mark.parametrize('notice', [2109, 10349, 399, 131, 404, 481, 10018, 10233])
    def test_the_brokers_last_word_that_is_no_notice_is_the_reason_wherever_the_notices_stand(self, notice):
        # A warning the decisions leave as it is (105: the order stays live behind the marker), a notice
        # after it, and then the end of the order. What IB said about the ORDER is 105's text; the notice
        # that came later is passed over, and so is one that came first.
        refusal = 'Warning 105, reqId 100: Order being modified does not match the original order.'
        for before, after in (((), (notice,)), ((notice,), ()), ((notice,), (notice, 2109))):
            ib, gateway, trade = _in_phase('accepted')
            _notify_order(gateway, trade.order.orderId, before)
            gateway.error(trade.order.orderId, 105, 'Order being modified does not match the original order.')
            _notify_order(gateway, trade.order.orderId, after)
            gateway.status(trade.order.orderId, 'Cancelled')
            assert [entry.errorCode for entry in trade.log if entry.errorCode] == [*before, 105, *after]
            assert oa.classify(trade) == (REJECTED, f'Cancelled: {refusal}'), (before, after)

    def test_a_message_that_is_only_quiet_in_the_log_is_still_the_reason(self):
        # The reason passes over what the VERDICT calls a notice, not what the log keeps quiet: 202 (a
        # confirmed cancel, DEBUG) and 10148 "cannot be cancelled, state: Cancelled" (INFO) say nothing
        # about an order being alive, and each is what the broker last said about this one.
        import datetime as dt
        import logging
        from ib_async.objects import TradeLogEntry
        from ib_async.order import OrderStatus, Trade
        from trader.listeners.ib_informational import ib_log_level
        at = dt.datetime(2026, 12, 14, tzinfo=dt.timezone.utc)
        quiet = {202: 'Order Canceled - reason:',
                 10148: 'OrderId 100 that needs to be cancelled cannot be cancelled, state: Cancelled.'}
        for code, text in quiet.items():
            assert ib_log_level(code, text) < logging.WARNING
            trade = Trade(AAA, _stop(), OrderStatus(status='Cancelled'))
            trade.log = [TradeLogEntry(at, 'ValidationError', NOTICE_TEXT[399], 399),
                         TradeLogEntry(at, 'Cancelled', text, code),
                         TradeLogEntry(at, 'Cancelled', NOTICE_TEXT[2109], 2109)]
            assert oa.classify(trade) == (REJECTED, f'Cancelled: {text}'), code

    @pytest.mark.parametrize('code, text, named', [
        (399, 'Order Message:\nSELL 10 AAA NYSE\nWarning: Your order will not be placed at the exchange until '
              '2026-12-09 09:30:00 US/Eastern', False),                     # the hold, as IBKR words it
        (399, 'Order Message: something IB has never been seen to say', True),
        (399, 'will not be placed at the exchange', True),                  # nearly the hold text
        (10349, 'anything', False), (2109, 'anything', False),
        (404, 'anything', False), (403, 'anything', True), (405, 'anything', True),
        (481, 'anything', False), (10233, 'anything', False), (131, 'anything', False), (10018, 'anything', False),
        (110, 'anything', True), (321, 'anything', True), (105, 'anything', True),
        (None, 'anything', True), (0, 'anything', True), ('not a number', 'anything', True),
    ], ids=str)
    def test_which_message_is_passed_over_is_the_rule_of_the_verdict_text_and_all(self, code, text, named):
        # Code AND text, as the verdict reads them: 399 is passed over with the hold text only, the five of
        # decision 48 whatever they say, their neighbours never - and a code that is not a number is no
        # notice (it used to raise in here).
        import datetime as dt
        from ib_async.objects import TradeLogEntry
        from ib_async.order import OrderStatus, Trade
        from trader.listeners.ib_informational import is_live_order_notice
        assert is_live_order_notice(code, text) is (not named)
        at = dt.datetime(2026, 12, 14, tzinfo=dt.timezone.utc)
        for ended in ('Cancelled', 'ApiCancelled', 'Inactive'):
            trade = Trade(AAA, _stop(), OrderStatus(status=ended))
            trade.log = [TradeLogEntry(at, 'ValidationError', text, code), TradeLogEntry(at, ended, '', 0)]
            assert oa.classify(trade) == (REJECTED, f'{ended}: {text}' if named else ended)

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
# A notice about a live order (BUG-43, the part that is fixed)
# ---------------------------------------------------------------------------

# The three order messages MMR's own table (ib_informational) calls notices
# about an ACCEPTED order, as the gateway words them. 2109 answers every
# MARKET / STOP / TRAIL order MMR sends (they carry the outside-regular-hours
# attribute); 10349 says the time in force came from the account preset; the
# 399 text says the order was taken outside trading hours and waits for the
# open. (The table above sends 399 with another text: that is a different
# message, and by decision 48 it keeps the verdict it had.)
NOTICE_TEXT = {
    2109: "Order Event Warning:Attribute 'Outside Regular Trading Hours' is ignored based on the order type and "
          'destination.',
    10349: 'Order TIF was set to DAY based on order preset.',
    399: 'Order Message:\nSELL 10 AAA NYSE\nWarning: Your order will not be placed at the exchange until '
         '2026-12-09 09:30:00 US/Eastern',
}
# Every order the three can arrive in: alone, in pairs, all together.
NOTICE_SEQUENCES = [codes for size in (1, 2, 3) for codes in itertools.permutations(NOTICE_TEXT, size)]
_sequence_id = lambda codes: '-then-'.join(str(code) for code in codes)
# ... and with the five of decision 48: every message MMR calls a notice about a live order, as worded.
ALL_NOTICE_TEXT = {**NOTICE_TEXT, **DECIDED_NOTICE_TEXT}


def _notify_order(gateway, order_id, codes):
    for code in codes:
        gateway.error(order_id, code, ALL_NOTICE_TEXT[code])


def _notify(gateway, trade, codes):
    _notify_order(gateway, trade.order.orderId, codes)


class TestANoticeAboutALiveOrder:
    """10349 and the 399 hold notice say that IB TOOK the order. When one of
    them stood behind ib_async's warning marker before the order's first
    status, MMR called the order rejected: the restore cancelled the live
    replacement and put the displaced stop back (BUG-43). 2109 was always read
    as a notice; 10349 is one too, and reaches the marker when it follows a
    2109 - which every stop MMR sends draws."""

    def test_the_sequences_cover_every_notice_alone_and_in_every_order(self):
        assert len(NOTICE_SEQUENCES) == 3 + 6 + 6
        assert (2109, 10349) in NOTICE_SEQUENCES and (399,) in NOTICE_SEQUENCES

    def test_10349_behind_an_earlier_marker_is_logged_with_the_marker_status(self):
        # How the second trigger arises: MMR's wrapper patch records 10349
        # with the order's CURRENT status, and after a 2109 that is the marker.
        ib, gateway, trade = _in_phase('new')
        _notify(gateway, trade, (2109, 10349))
        assert [(entry.status, entry.errorCode) for entry in trade.log] == [
            ('PendingSubmit', 0), ('ValidationError', 2109), ('ValidationError', 10349)]
        assert trade.orderStatus.status == 'ValidationError' and trade.isActive()
        assert oa.classify(trade) == (UNCONFIRMED, 'ValidationError')

    @pytest.mark.parametrize('codes', NOTICE_SEQUENCES, ids=_sequence_id)
    def test_before_the_first_status_it_is_no_verdict(self, codes):
        ib, gateway, trade = _in_phase('new')
        _notify(gateway, trade, codes)
        assert trade.isActive() and not trade.isDone() and trade in ib.openTrades()
        # 10349 alone leaves the status as it was; any other notice leaves ib_async's marker
        assert trade.orderStatus.status == ('PendingSubmit' if codes == (10349,) else 'ValidationError')
        assert oa.classify(trade) == (UNCONFIRMED, trade.orderStatus.status)

    @pytest.mark.parametrize('codes', NOTICE_SEQUENCES, ids=_sequence_id)
    @pytest.mark.parametrize('status, verdict', [
        ('PreSubmitted', ACCEPTED), ('Submitted', ACCEPTED), ('Filled', ACCEPTED),
        ('Inactive', REJECTED), ('Cancelled', REJECTED), ('ApiCancelled', REJECTED)])
    def test_then_the_brokers_status_decides(self, codes, status, verdict):
        ib, gateway, trade = _in_phase('new')
        _notify(gateway, trade, codes)
        gateway.status(trade.order.orderId, status)
        assert trade.orderStatus.status == status
        assert oa.classify(trade)[0] == verdict

    @pytest.mark.parametrize('codes', NOTICE_SEQUENCES, ids=_sequence_id)
    @pytest.mark.parametrize('refusal', [321, 110, 201, 135])
    def test_then_a_refusal_is_still_a_rejection_and_names_itself(self, codes, refusal):
        # 321 / 110 refuse a new order, 201 rejects it, 135 is on none of ib_async's lists.
        ib, gateway, trade = _in_phase('new')
        _notify(gateway, trade, codes)
        gateway.error(trade.order.orderId, refusal, f'refused with {refusal}')
        assert trade.orderStatus.status == 'Cancelled' and trade.isDone()
        assert oa.classify(trade) == (REJECTED, f'Cancelled: Error {refusal}, reqId 100: refused with {refusal}')

    @pytest.mark.parametrize('codes', NOTICE_SEQUENCES, ids=_sequence_id)
    @pytest.mark.parametrize('phase', ['accepted', 'modified'])
    def test_after_a_working_status_the_order_is_accepted(self, codes, phase):
        ib, gateway, trade = _in_phase(phase)
        _notify(gateway, trade, codes)
        assert trade.isActive()
        assert oa.classify(trade)[0] == ACCEPTED

    def test_a_marker_that_is_no_notice_is_not_cleared_by_the_notices_around_it(self):
        # One message that is not a notice is enough, wherever it stands among
        # the ones that are. Built by hand, with 321: ib_async 3 itself ends a
        # NEW order for 321, so this is the shape of ib_async 2 (and of the
        # broker fake in tests/test_protect_acceptance.py), where a rejection
        # arrived as the marker.
        import datetime as dt
        from ib_async.objects import TradeLogEntry
        from ib_async.order import OrderStatus, Trade
        at = dt.datetime(2026, 12, 8, tzinfo=dt.timezone.utc)
        hard = TradeLogEntry(at, 'ValidationError', 'Error validating request: Missing order exchange', 321)
        notices = [TradeLogEntry(at, 'ValidationError', f'Warning 2109, reqId 100: {NOTICE_TEXT[2109]}', 2109),
                   TradeLogEntry(at, 'ValidationError', f'Info 10349: {NOTICE_TEXT[10349]}', 10349),
                   TradeLogEntry(at, 'ValidationError', f'Warning 399, reqId 100: {NOTICE_TEXT[399]}', 399)]
        trade = Trade(AAA, _stop(), OrderStatus(status='ValidationError'))
        for position in range(len(notices) + 1):
            trade.log = notices[:position] + [hard] + notices[position:]
            assert oa.classify(trade)[0] == REJECTED, position
        trade.log = list(notices)
        assert oa.classify(trade) == (UNCONFIRMED, 'ValidationError')
        # ... and each notice alone, as its own log entry, is no verdict either
        for notice in notices:
            trade.log = [notice]
            assert oa.classify(trade) == (UNCONFIRMED, 'ValidationError'), notice.errorCode


# ---------------------------------------------------------------------------
# The five notices of decision 48 (BUG-43, the part the owner decided)
# ---------------------------------------------------------------------------

# Each of the five alone; each beside each notice MMR already knew, in both
# orders (every STOP / TRAIL draws 2109 first, and a 10349 that follows a
# marker is logged with the marker status); every ordered pair of the five;
# all five, in both directions.
DECIDED_SEQUENCES = (
    [(code,) for code in DECIDED_NOTICES]
    + [pair for code in DECIDED_NOTICES for known in NOTICE_TEXT for pair in ((known, code), (code, known))]
    + list(itertools.permutations(DECIDED_NOTICES, 2))
    + [DECIDED_NOTICES, DECIDED_NOTICES[::-1]])


def _marker(code, text):
    """One log entry behind ib_async's warning marker, built by hand."""
    import datetime as dt
    from ib_async.objects import TradeLogEntry
    return TradeLogEntry(dt.datetime(2026, 12, 13, tzinfo=dt.timezone.utc), 'ValidationError', text, code)


def _marked(*entries):
    """A never-worked order carrying the marker with ``entries`` behind it."""
    from ib_async.order import OrderStatus, Trade
    trade = Trade(AAA, _stop(), OrderStatus(status='ValidationError'))
    trade.log = list(entries)
    return trade


class TestTheFiveNoticesOfDecision48:
    """404 (held while shares are located), 481 (the size was reduced), 10233
    (a preset default was applied), 131 (an attribute was ignored) and 10018
    (a pricing warning) say that IB TOOK the order. ib_async keeps it live
    and marks it; MMR called a just-placed protective order carrying that
    marker rejected, put the displaced stop back, and the restore cancelled
    the live replacement. The owner decided they are notices: such an order
    has no verdict until IB reports it working or the wait ends, and is then
    kept. Nothing else moved: 110 and 321 behind the marker of an order that
    never worked are still a rejection, and so are 105, 329, 434, 492 and a
    399 with any text but the hold's."""

    def test_the_sequences_cover_each_of_the_five_alone_beside_every_known_notice_and_beside_each_other(self):
        assert len(DECIDED_SEQUENCES) == 5 + 5 * 3 * 2 + 5 * 4 + 2 == len(set(DECIDED_SEQUENCES))
        assert all(set(codes) & set(DECIDED_NOTICES) for codes in DECIDED_SEQUENCES)
        assert (2109, 404) in DECIDED_SEQUENCES and (481,) in DECIDED_SEQUENCES and (10233, 10349) in DECIDED_SEQUENCES

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    def test_what_the_wrapper_leaves_and_what_mmr_makes_of_it(self, code):
        # ib_async's half and MMR's, for one of the five alone on a new order.
        ib, gateway, trade = _in_phase('new')
        gateway.error(trade.order.orderId, code, DECIDED_NOTICE_TEXT[code])
        assert [(entry.status, entry.errorCode, entry.message) for entry in trade.log] == [
            ('PendingSubmit', 0, ''),
            ('ValidationError', code, f'Warning {code}, reqId 100: {DECIDED_NOTICE_TEXT[code]}')]
        assert trade.orderStatus.status == 'ValidationError' and trade.isActive() and trade in ib.openTrades()
        assert oa.classify(trade) == (UNCONFIRMED, 'ValidationError')

    @pytest.mark.parametrize('codes', DECIDED_SEQUENCES, ids=_sequence_id)
    def test_before_the_first_status_it_is_no_verdict(self, codes):
        ib, gateway, trade = _in_phase('new')
        _notify(gateway, trade, codes)
        assert trade.isActive() and not trade.isDone() and trade in ib.openTrades()
        assert trade.orderStatus.status == 'ValidationError'
        assert oa.classify(trade) == (UNCONFIRMED, 'ValidationError')

    @pytest.mark.parametrize('codes', DECIDED_SEQUENCES, ids=_sequence_id)
    @pytest.mark.parametrize('status, verdict', [
        ('PreSubmitted', ACCEPTED), ('Submitted', ACCEPTED), ('Filled', ACCEPTED),
        ('Inactive', REJECTED), ('Cancelled', REJECTED), ('ApiCancelled', REJECTED),
        ('PendingSubmit', UNCONFIRMED), ('ApiPending', UNCONFIRMED), ('PendingCancel', UNCONFIRMED)])
    def test_then_the_brokers_status_decides(self, codes, status, verdict):
        ib, gateway, trade = _in_phase('new')
        _notify(gateway, trade, codes)
        gateway.status(trade.order.orderId, status)
        assert trade.orderStatus.status == status
        assert oa.classify(trade)[0] == verdict

    @pytest.mark.parametrize('codes', DECIDED_SEQUENCES, ids=_sequence_id)
    @pytest.mark.parametrize('refusal', [321, 110, 201, 135])
    def test_then_a_refusal_is_still_a_rejection_and_names_itself(self, codes, refusal):
        # 321 / 110 refuse a new order, 201 rejects it, 135 is on none of ib_async's lists.
        ib, gateway, trade = _in_phase('new')
        _notify(gateway, trade, codes)
        gateway.error(trade.order.orderId, refusal, f'refused with {refusal}')
        assert trade.orderStatus.status == 'Cancelled' and trade.isDone()
        assert oa.classify(trade) == (REJECTED, f'Cancelled: Error {refusal}, reqId 100: refused with {refusal}')

    @pytest.mark.parametrize('codes', DECIDED_SEQUENCES, ids=_sequence_id)
    @pytest.mark.parametrize('phase', ['accepted', 'cancelling', 'modified'])
    def test_after_a_working_status_the_order_is_accepted_as_it_always_was(self, codes, phase):
        # K2: the same codes on an order that has already worked - before the decision and after it.
        ib, gateway, trade = _in_phase(phase)
        _notify(gateway, trade, codes)
        assert trade.isActive()
        assert oa.classify(trade) == (ACCEPTED, 'ValidationError')
        assert _classify_before_decision_48(trade) == (ACCEPTED, 'ValidationError')

    @pytest.mark.parametrize('hard', [110, 321])
    def test_110_and_321_stay_rejections_when_the_order_never_worked(self, hard):
        # K3. Through the real wrapper a NEW order ends for them (the table: Cancelled). The other shape -
        # the code behind the marker of an order that never reported a working status - is ib_async 2's,
        # the broker fake's in tests/test_protect_acceptance.py, and ib_async 3's for an order TWS has
        # numbered but not yet reported working. A rejection in every one, wherever the five stand.
        ib, gateway, trade = _in_phase('new')
        gateway.error(trade.order.orderId, hard, f'refused with {hard}')
        assert trade.orderStatus.status == 'Cancelled' and oa.classify(trade)[0] == REJECTED

        ib, gateway, trade = _in_phase('new')
        _notify(gateway, trade, DECIDED_NOTICES)
        gateway.status(trade.order.orderId, 'PendingSubmit')          # TWS has numbered it: no working status yet
        gateway.error(trade.order.orderId, hard, f'refused with {hard}')
        assert trade.orderStatus.status == 'ValidationError' and trade.log[-1].errorCode == hard
        assert oa.classify(trade) == (
            REJECTED, f'ValidationError: Warning {hard}, reqId 100: refused with {hard}')

        notices = [_marker(code, f'Warning {code}, reqId 100: {text}') for code, text in DECIDED_NOTICE_TEXT.items()]
        refusal = _marker(hard, f'Warning {hard}, reqId 100: refused with {hard}')
        for position in range(len(notices) + 1):
            assert oa.classify(_marked(*notices[:position], refusal, *notices[position:]))[0] == REJECTED, position
        assert oa.classify(_marked(refusal))[0] == REJECTED
        assert oa.classify(_marked(*notices)) == (UNCONFIRMED, 'ValidationError')

    @pytest.mark.parametrize('code, text', [
        pytest.param(105, 'Order being modified does not match the original order.', id='105'),
        pytest.param(329, 'Order modify failed. Cannot change to the new order type.', id='329'),
        pytest.param(434, 'The order size cannot be zero.', id='434'),
        pytest.param(492, 'text of 492', id='492'),
        pytest.param(399, 'Order Message: something IB has never been seen to say', id='399, another text'),
        pytest.param(399, 'Order Message:\nSELL 10 AAA NYSE\nWarning: Your order will be placed at the exchange '
                          'at 04:00:00', id='399, nearly the hold text'),
        pytest.param(399, '', id='399, no text'),
    ])
    def test_the_warning_codes_the_decision_leaves_alone_keep_their_verdict(self, code, text):
        # K4: "105, 329, 434, 492 and other 399 texts keep today's verdict". The order is live at the broker
        # and MMR calls it rejected (the table's strict xfails): the same answer as before the decision,
        # alone and beside any of the five.
        ib, gateway, trade = _in_phase('new')
        gateway.error(trade.order.orderId, code, text)
        assert trade.orderStatus.status == 'ValidationError' and trade.isActive()
        assert oa.classify(trade)[0] == REJECTED == _classify_before_decision_48(trade)[0]
        assert oa.classify(trade) == _classify_before_decision_48(trade)
        for notice in DECIDED_NOTICES:
            for first, second in (((code, text), (notice, DECIDED_NOTICE_TEXT[notice])),
                                  ((notice, DECIDED_NOTICE_TEXT[notice]), (code, text))):
                ib, gateway, trade = _in_phase('new')
                gateway.error(trade.order.orderId, *first)
                gateway.error(trade.order.orderId, *second)
                assert oa.classify(trade)[0] == REJECTED, (first[0], second[0])
                # The verdict is the one given before decision 48. The text given with it is that
                # function's too, except that decision 56 no longer lets it be the notice's: it is what
                # IB said under the code that was kept, whichever of the two came last.
                before = _classify_before_decision_48(trade)
                assert oa.classify(trade) == _since_decision_56(before, trade.orderStatus.status, trade.log)
                kept = next(entry.message for entry in trade.log if entry.errorCode == code)
                assert oa.classify(trade)[1] == f'ValidationError: {kept}'
                assert (before[1] == f'ValidationError: {kept}') is (second[0] == code)

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    def test_the_text_does_not_matter_the_code_does(self, code):
        # Unlike 399, where one wording is a hold and every other is unknown.
        for text in ('', 'x', DECIDED_NOTICE_TEXT[code], NOTICE_TEXT[399], 'Order rejected - reason: anything'):
            assert oa.classify(_marked(_marker(code, text))) == (UNCONFIRMED, 'ValidationError'), text
        # ... and the neighbouring codes are not notices under the same texts
        for neighbour in (code - 1, code + 1):
            assert oa.classify(_marked(_marker(neighbour, DECIDED_NOTICE_TEXT[code])))[0] == REJECTED, neighbour

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    def test_the_wait_goes_on_past_the_notice_and_ends_on_the_brokers_word_or_at_the_deadline(self, code):
        # Rule 2 of the decision's brief: UNCONFIRMED until IB reports the order working or the
        # acceptance wait (4 s) ends - on a virtual clock.
        def notice_at(clock, gateway, trade, seconds):
            clock.at(seconds, lambda: gateway.error(trade.order.orderId, code, DECIDED_NOTICE_TEXT[code]))

        gateway, trade = _pending()                              # nothing more: the whole wait, then no verdict
        clock = _Clock()
        notice_at(clock, gateway, trade, 0.02)
        assert clock.run(oa.await_acceptance(trade)) == (UNCONFIRMED, 'ValidationError')
        assert 4.0 - 1e-6 <= clock.now - 1000.0 < 4.05 + 1e-6 and trade.isActive()

        gateway, trade = _pending()                              # the acceptance follows: reported at once
        clock = _Clock()
        notice_at(clock, gateway, trade, 0.02)
        clock.at(1.0, lambda: gateway.status(trade.order.orderId, 'PreSubmitted'))
        assert clock.run(oa.await_acceptance(trade)) == (ACCEPTED, 'PreSubmitted')
        assert 1.0 - 1e-6 <= clock.now - 1000.0 < 1.05 + 1e-6

        gateway, trade = _pending()                              # a refusal follows: a rejection, at once
        clock = _Clock()
        notice_at(clock, gateway, trade, 0.02)
        clock.at(1.0, lambda: gateway.error(trade.order.orderId, 321, 'Missing order exchange'))
        verdict, reason = clock.run(oa.await_acceptance(trade))
        assert verdict == REJECTED and 'Missing order exchange' in reason
        assert 1.0 - 1e-6 <= clock.now - 1000.0 < 1.05 + 1e-6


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
# The same, for a broker whose every warning is one MMR calls a notice about a
# live order: the statuses, cancels and modifications above, and - in place of
# "any code" - the notices as IB words them (2109, 10349, the 399 hold, the
# five of decision 48), the five and 10349 under any other text, and the ends
# of the 2100-2199 range.
_NOTICE_EVENT = st.one_of(
    st.tuples(st.just('accept'), st.sampled_from(('PreSubmitted', 'Submitted'))),
    st.tuples(st.just('status'), st.sampled_from(
        ('PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel', 'Filled',
         'Cancelled', 'ApiCancelled', 'Inactive'))),
    st.tuples(st.just('notice'), st.sampled_from(sorted(ALL_NOTICE_TEXT))),
    st.tuples(st.just('error'), st.sampled_from((*DECIDED_NOTICES, 10349, *INFORMATIONAL_CODES))),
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
        elif kind == 'notice':
            gateway.error(trade.order.orderId, argument, ALL_NOTICE_TEXT[argument])
        elif kind == 'cancel':
            ib.cancelOrder(trade.order)
        else:
            ib.placeOrder(trade.contract, trade.order)
        yield trade, worked


def _not_modified_before_it_worked(events):
    """No 'modify' before the broker has reported the order working (the
    same ``worked`` that ``_play`` tracks)."""
    worked = False
    for kind, argument in events:
        if kind == 'modify' and not worked:
            return False
        worked = worked or kind == 'accept' or (kind == 'status' and argument in _WORKING_WORDS)
    return True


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

    # raises=: the pinned example runs first and fails on one line, so what Hypothesis raises is that
    # AssertionError itself (several DISTINCT failures would arrive as an exception group, and read as a failure).
    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_43)
    @settings(max_examples=300, deadline=None)
    @example(events=[('error', 399)])
    @given(events=st.lists(_EVENT, max_size=8))
    def test_from_the_moment_of_the_receipt(self, events):
        for trade, worked in _play(events):
            _check(trade, worked)

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    @pytest.mark.parametrize('acceptance', ['PreSubmitted', 'Submitted'])
    def test_one_of_the_five_and_then_the_acceptance(self, code, acceptance):
        # ('error', 404), ('accept', 'PreSubmitted') was a pinned failure of the property above until
        # decision 48: the notice made a live order REJECTED before its acceptance could arrive.
        verdicts = []
        for trade, worked in _play([('error', code), ('accept', acceptance)]):
            _check(trade, worked)
            verdicts.append(oa.classify(trade))
        assert verdicts == [(UNCONFIRMED, 'ValidationError'), (ACCEPTED, acceptance)]

    # Decision 48, as a property: from the receipt on, a live order whose warnings are all notices is
    # never called rejected, a finished one never accepted, and a finished one always has a verdict.
    # The order is not modified before the broker has reported it working: MMR modifies no order, and what
    # such a modification does to the verdict is stated by the test after this one.
    @settings(max_examples=400, deadline=None)
    @example(events=[('error', 404), ('accept', 'PreSubmitted')])
    @example(events=[('notice', 399), ('notice', 404)])
    @example(events=[('error', 2109), ('notice', 10349), ('notice', 481)])
    @example(events=[('notice', 10233), ('status', 'PendingSubmit'), ('notice', 131), ('cancel', None)])
    @example(events=[('notice', 10018), ('accept', 'Submitted'), ('modify', None), ('notice', 404),
                     ('status', 'Inactive')])
    @given(events=st.lists(_NOTICE_EVENT, max_size=8).filter(lambda events: _not_modified_before_it_worked(events)))
    def test_from_the_moment_of_the_receipt_when_every_warning_is_a_notice(self, events):
        for trade, worked in _play(events):
            _check(trade, worked)

    @pytest.mark.parametrize('notice', [2109, *DECIDED_NOTICES])
    def test_a_modification_logged_under_the_marker_of_an_order_that_never_worked_reads_as_a_rejection(self, notice):
        # TODAY'S BEHAVIOUR, older than decision 48 and not changed by it (found by the property above; with
        # 2109 it has stood since the verdict was written). ib_async logs a second placeOrder as a 'Modify'
        # entry under the order's CURRENT status; under the marker that entry is a marker with no code, which
        # is no notice - so the live, modified order reads REJECTED. No production path reaches it: MMR
        # modifies no order (CLAUDE.md, "Portfolio resizing"). A path that starts to must not read this verdict.
        (trade, _), (modified, _) = [(t, w) for t, w in _play([('notice', notice), ('modify', None)])]
        assert modified is trade and trade.isActive()
        assert [(entry.status, entry.message, entry.errorCode) for entry in trade.log][-1] == (
            'ValidationError', 'Modify', 0)
        assert oa.classify(trade)[0] == REJECTED == _classify_before_decision_48(trade)[0]


# ---------------------------------------------------------------------------
# The verdict against the one given before each of BUG-43's two fixes
# ---------------------------------------------------------------------------

def _range_only(code, message):
    """Which message behind the marker was harmless BEFORE BUG-43's first
    fix: a code in 2100-2199, and nothing else (``order_acceptance.
    _is_informational`` as ``classify`` then read it)."""
    return code is not None and 2100 <= int(code) < 2200


def _notice_before_decision_48(code, message):
    """``ib_informational.is_live_order_notice`` as it stood after that first
    fix and before decision 48, its tables written out: the 2100-2199 range,
    2109 and 10349, and 399 with the hold text."""
    try:
        number = int(code)
    except (TypeError, ValueError, OverflowError):
        return False
    if 2100 <= number < 2200 or number in (2109, 10349):
        return True
    return number == 399 and 'will not be placed at the exchange until' in str(message or '')


def _classify_as_it_stood(trade, harmless):
    """``order_acceptance.classify`` with ``harmless(code, message)`` saying
    which messages behind the warning marker are no verdict - the one thing
    each fix of BUG-43 changed. Kept so that what a fix changed is a
    difference between two functions, checked over every log, and not a list
    of examples."""
    working, dead = ('Submitted', 'PreSubmitted', 'Filled'), ('Cancelled', 'ApiCancelled', 'Inactive')
    status = str(getattr(getattr(trade, 'orderStatus', None), 'status', '') or '')
    log = list(getattr(trade, 'log', ()) or ())

    def informational(code):                    # what the REASON skips: neither fix touched it
        return code is not None and 2100 <= int(code) < 2200

    def reason():
        for entry in reversed(log):
            if getattr(entry, 'message', '') and not informational(getattr(entry, 'errorCode', None)):
                return f'{status}: {entry.message}'
        return status

    ever_working = any(getattr(entry, 'status', '') in working for entry in log)
    if status in working:
        return ACCEPTED, status
    if status in dead:
        return REJECTED, reason()
    if status == 'ValidationError':
        hard = any(getattr(entry, 'status', '') == 'ValidationError'
                   and not harmless(getattr(entry, 'errorCode', None), getattr(entry, 'message', None))
                   for entry in log)
        if hard and not ever_working:
            return REJECTED, reason()
        if ever_working:
            return ACCEPTED, status
    return UNCONFIRMED, status


def _classify_before_the_fix(trade):
    """``order_acceptance.classify`` as it stood before BUG-43's first fix:
    behind the warning marker only a code in 2100-2199 was harmless."""
    return _classify_as_it_stood(trade, _range_only)


def _classify_before_decision_48(trade):
    """``order_acceptance.classify`` as it stood before decision 48: 10349
    and the 399 hold were notices already, 404 / 481 / 10233 / 131 / 10018
    were not."""
    return _classify_as_it_stood(trade, _notice_before_decision_48)


def _a_notice(code, message):
    """The notices, written out: the 2100-2199 range, 2109 and 10349, the
    five of decision 48 whatever their text, and 399 with the hold text."""
    return code is not None and (2100 <= code < 2200 or code in (2109, 10349)
                                 or code in (131, 404, 481, 10018, 10233)
                                 or (code == 399 and 'will not be placed at the exchange until' in message))


def _classify_before_decision_56(trade):
    """``order_acceptance.classify`` as it stood before decision 56: the
    verdict as it is today (decision 48's notices), and a rejection's text
    the last message outside the 2100-2199 range - a notice's included."""
    return _classify_as_it_stood(trade, _a_notice)


def _quoted_before_decision_56(log):
    """The log entry whose message a rejection's reason quoted until decision
    56: the last one that has a message and whose code is not in 2100-2199
    (``_classify_as_it_stood``'s ``reason``); None when the reason was the
    status alone."""
    for entry in reversed(list(log)):
        code = getattr(entry, 'errorCode', None)
        if getattr(entry, 'message', '') and not (code is not None and 2100 <= int(code) < 2200):
            return entry
    return None


def _quoted_a_notice(before, log):
    """THE state decision 56 changed: a rejection whose reason quoted a
    notice about a live order (``_a_notice``, the notices written out)."""
    quoted = _quoted_before_decision_56(log)
    return before[0] == REJECTED and quoted is not None and _a_notice(quoted.errorCode, quoted.message)


def _since_decision_56(before, status, log):
    """What an earlier function answered, carried through decision 56 - which
    changed the TEXT of a rejection and nothing else: where that text quoted
    a notice about a live order, it is now the last message that is no
    notice, or the status alone when there is none. Every other answer - the
    verdict always, and the text wherever it did not quote a notice - is the
    earlier function's, unchanged."""
    if not _quoted_a_notice(before, log):
        return before
    for entry in reversed(list(log)):
        if getattr(entry, 'message', '') and not _a_notice(entry.errorCode, entry.message):
            return before[0], f'{status}: {entry.message}'
    return before[0], status


def _newly_no_verdict(status, log, was_harmless=_range_only):
    """THE state a fix changed: the order carries the warning marker, the
    broker never reported it working, and every message behind the marker is
    a notice - at least one of them one that was a rejection before that fix
    (``was_harmless`` is what the function it replaced let through)."""
    markers = [entry for entry in log if entry.status == 'ValidationError']
    return (status == 'ValidationError'
            and not any(entry.status in ('PreSubmitted', 'Submitted', 'Filled') for entry in log)
            and any(not was_harmless(entry.errorCode, entry.message) for entry in markers)
            and all(_a_notice(entry.errorCode, entry.message) for entry in markers))


def _ended_by_a_cancel_request(status, log):
    """THE state the owner's answer of 2026-12-15 changed ("your own cancel
    inside the wait is not read as a rejection"), written out: the order is
    over, a cancel was requested for it (a ``PendingCancel`` entry), and the
    broker said nothing about it but notices and the cancel's confirmation
    (202). It was REJECTED; it is ENDED."""
    return (status in ('Cancelled', 'ApiCancelled', 'Inactive')
            and any(entry.status == 'PendingCancel' for entry in log)
            and all(not entry.errorCode or entry.errorCode == 202 or _a_notice(entry.errorCode, entry.message)
                    for entry in log))


def _was_a_rejection_and_is_ended(before, after):
    assert before[0] == REJECTED
    assert after[0] == ENDED and after[1].startswith('it was cancelled by a cancel request ('), after


_HOLD_AS_LOGGED = f'Warning 399, reqId 100: {NOTICE_TEXT[399]}'
_EVERY_STATUS = ('PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel', 'ValidationError',
                 'ApiUpdate', 'Filled', 'Cancelled', 'ApiCancelled', 'Inactive', 'Disconnected', '')
_LOG_CODES = (0, None, 110, 201, 202, 321, 399, 404, 481, 2099, 2100, 2109, 2199, 2200, 10148, 10233, 10349,
              # decision 48: the other two of the five, a neighbour of each, and the four it leaves alone
              131, 10018, 130, 405, 482, 10017, 10234, 105, 329, 434, 492)
_LOG_TEXTS = ('', 'text', _HOLD_AS_LOGGED, NOTICE_TEXT[399], f'Info 10349: {NOTICE_TEXT[10349]}',
              'Warning 399, reqId 100: Order Message: something else', 'will not be placed at the exchange',
              f'Warning 404, reqId 100: {DECIDED_NOTICE_TEXT[404]}', DECIDED_NOTICE_TEXT[481])
# The two comparisons: (the function a fix replaced, what that function let through behind the marker).
BEFORE_THE_FIRST_FIX = (_classify_before_the_fix, _range_only)
BEFORE_DECISION_48 = (_classify_before_decision_48, _notice_before_decision_48)


def _entry(status, code, text):
    return SimpleNamespace(status=status, errorCode=code, message=text)


def _order(status, log):
    return SimpleNamespace(orderStatus=SimpleNamespace(status=status), log=list(log))


class TestTheVerdictChangedForExactlyOneState:
    """Before a fix and after it, over every log: the two verdicts (and the
    text given with them) are the same, except that a never-worked order whose
    marker stands for notices only is no longer called rejected - and except
    that, since decision 56, the text of a rejection is never a notice's
    (``_since_decision_56``: where the earlier text quoted one, it is the last
    message that is no notice, or the status alone). Held against
    BOTH earlier functions: the one before BUG-43's first fix (10349 and the
    399 hold became notices), and the one before decision 48 (404, 481, 10233,
    131 and 10018 became notices) - so "exactly these states changed" is
    checked for the five by themselves, not only for the two fixes together."""

    @staticmethod
    def _compare(status, log, earlier=BEFORE_THE_FIRST_FIX):
        classify_then, was_harmless = earlier
        before, after = classify_then(_order(status, log)), oa.classify(_order(status, log))
        if _newly_no_verdict(status, log, was_harmless):
            assert before[0] == REJECTED
            assert after == (UNCONFIRMED, 'ValidationError')
            return True
        if _ended_by_a_cancel_request(status, log):      # the answer of 2026-12-15, and no fix's state
            _was_a_rejection_and_is_ended(before, after)
            return False
        assert after[0] == before[0], (status, [(entry.status, entry.errorCode, entry.message) for entry in log])
        assert after == _since_decision_56(before, status, log), (
            status, [(entry.status, entry.errorCode, entry.message) for entry in log])
        return False

    # Every code of the log space below: the five, 399 (a notice with one text only), a 2100-range notice,
    # 10349, and five that are no notice (0, None, 321, 2200 - and 105, one the decision leaves alone).
    _CODES = (0, None, 321, 399, 404, 2109, 2200, 10349, 131, 481, 10018, 10233, 105)

    def _logs(self):
        entries = [_entry(status, code, text)
                   for status in ('PendingSubmit', 'PreSubmitted', 'ValidationError')
                   for code in self._CODES
                   for text in ('', _HOLD_AS_LOGGED)]
        return entries, [()] + [(one,) for one in entries] + list(itertools.product(entries, repeat=2))

    @staticmethod
    def _expected(entries, was_a_rejection):
        """How many logs of up to two entries are in the changed state, counted
        by hand: one of ``was_a_rejection`` alone, or beside an entry that is
        harmless next to it (not a marker, or a marker that is a notice)."""
        marker_notices = [entry for entry in entries if entry.status == 'ValidationError'
                          and _a_notice(entry.errorCode, entry.message)]
        harmless_beside = [entry for entry in entries if entry.status == 'PendingSubmit'] + marker_notices
        assert all(entry in marker_notices for entry in was_a_rejection)
        return len(was_a_rejection) + sum(1 for first, second in itertools.product(harmless_beside, repeat=2)
                                          if first in was_a_rejection or second in was_a_rejection)

    def test_over_every_log_of_up_to_two_entries(self):
        entries, logs = self._logs()
        changed = sum(self._compare(status, log) for status in _EVERY_STATUS for log in logs)
        # counted by hand below, so that the comparison cannot pass by never meeting the state
        marker_notices = [entry for entry in entries if entry.status == 'ValidationError'
                          and _a_notice(entry.errorCode, entry.message)]
        was_a_rejection = [entry for entry in marker_notices if entry.errorCode != 2109]
        # 399 held, 2109 x2, 10349 x2, and each of the five x2 (their text does not matter)
        assert (len(marker_notices), len(was_a_rejection)) == (5 + 10, 3 + 10)
        assert changed == self._expected(entries, was_a_rejection) and changed > 0

    def test_over_every_log_of_up_to_two_entries_decision_48_changed_exactly_the_five(self):
        # The same log space against the function decision 48 replaced: the verdict moved where one of the
        # five stands behind the marker of a never-worked order beside nothing but notices - and nowhere else.
        entries, logs = self._logs()
        changed = [(status, log) for status in _EVERY_STATUS for log in logs
                   if self._compare(status, log, BEFORE_DECISION_48)]
        the_five = [entry for entry in entries if entry.status == 'ValidationError'
                    and entry.errorCode in DECIDED_NOTICES]
        assert len(the_five) == 10
        assert len(changed) == self._expected(entries, the_five) and changed
        # ... and said without the counting: every changed log holds one of the five behind the marker,
        # the order's status is the marker, and no log without one of the five changed
        assert all(status == 'ValidationError' and any(entry in the_five for entry in log)
                   for status, log in changed)
        # the first fix's own states (the 399 hold, 10349 behind a marker) did not move again
        assert not self._compare('ValidationError', (_entry('ValidationError', 399, _HOLD_AS_LOGGED),),
                                 BEFORE_DECISION_48)
        assert not self._compare('ValidationError', (_entry('ValidationError', 2109, ''),
                                                     _entry('ValidationError', 10349, '')), BEFORE_DECISION_48)

    @settings(max_examples=3000, deadline=None)
    @example(status='ValidationError', log=[_entry('ValidationError', 399, _HOLD_AS_LOGGED)])
    @example(status='ValidationError', log=[_entry('ValidationError', 2109, 'x'), _entry('ValidationError', 10349, 'x')])
    @example(status='ValidationError', log=[_entry('ValidationError', 399, 'Warning 399: another text')])
    @example(status='ValidationError', log=[_entry('ValidationError', 399, _HOLD_AS_LOGGED),
                                            _entry('ValidationError', 404, 'held for locate')])
    @example(status='ValidationError', log=[_entry('PreSubmitted', 0, ''),
                                            _entry('ValidationError', 399, _HOLD_AS_LOGGED)])
    @example(status='Cancelled', log=[_entry('ValidationError', 399, _HOLD_AS_LOGGED)])
    @example(status='ValidationError', log=[_entry('ValidationError', 481, 'Order size was reduced.')])
    @example(status='ValidationError', log=[_entry('ValidationError', 2109, 'x'), _entry('ValidationError', 10233, '')])
    @example(status='ValidationError', log=[_entry('ValidationError', 131, ''), _entry('ValidationError', 321, 'no')])
    @example(status='ValidationError', log=[_entry('ValidationError', 10018, ''), _entry('ValidationError', 434, '')])
    @example(status='ValidationError', log=[_entry('Submitted', 0, ''), _entry('ValidationError', 404, '')])
    @example(status='Inactive', log=[_entry('ValidationError', 404, 'held for locate')])
    @example(status='Cancelled', log=[_entry('PendingCancel', 0, '')])
    @example(status='Cancelled', log=[_entry('PendingCancel', 0, ''), _entry('Cancelled', 201, 'no')])
    @given(status=st.sampled_from(_EVERY_STATUS),
           log=st.lists(st.builds(_entry, st.sampled_from(_EVERY_STATUS), st.sampled_from(_LOG_CODES),
                                  st.sampled_from(_LOG_TEXTS)), max_size=6))
    def test_over_arbitrary_logs(self, status, log):
        self._compare(status, log)
        self._compare(status, log, BEFORE_DECISION_48)

    def test_decision_56_changed_the_text_of_a_rejection_that_quoted_a_notice_and_nothing_else(self):
        # The same log space against the function as it stood before decision 56 (today's verdict rule,
        # the reason passing over the 2100-2199 range only): no verdict moved; the text moved only where
        # it quoted a notice; and no text given today is a notice's.
        from trader.listeners.ib_informational import is_live_order_notice
        entries, logs = self._logs()
        # the notices written out in this file ARE the rule production reads, entry by entry
        assert all(is_live_order_notice(entry.errorCode, entry.message) is bool(_a_notice(entry.errorCode, entry.message))
                   for entry in entries)
        moved, quoted_one = 0, 0
        for status in _EVERY_STATUS:
            for log in logs:
                before, after = _classify_before_decision_56(_order(status, log)), oa.classify(_order(status, log))
                seen = (status, [(entry.status, entry.errorCode, entry.message) for entry in log])
                assert after[0] == before[0], seen                                  # the verdict is not touched
                assert after == _since_decision_56(before, status, log), seen
                if after[0] == REJECTED:                                            # ... never a notice's text
                    assert after[1] == status or any(
                        after[1] == f'{status}: {entry.message}' and not _a_notice(entry.errorCode, entry.message)
                        for entry in log if entry.message), seen
                else:
                    assert after[1] == status, seen
                if not any(entry.message and _a_notice(entry.errorCode, entry.message)
                           and not _range_only(entry.errorCode, entry.message) for entry in log):
                    assert after == before, seen                # no such message in the log: today's text
                quoted_one += _quoted_a_notice(before, log)
                moved += after != before
                assert after == before or _quoted_a_notice(before, log), seen
        # counted, so that the comparison cannot pass by never meeting the state: every rejection whose text
        # quoted a notice moved (in this space no other entry carries the same text under a code that is kept
        # ... except the hold text itself, which every code carries: there the words are the same and stay)
        assert 0 < moved <= quoted_one
        same_words = sum(1 for status in _EVERY_STATUS for log in logs
                         if _quoted_a_notice(_classify_before_decision_56(_order(status, log)), log)
                         and oa.classify(_order(status, log)) == _classify_before_decision_56(_order(status, log)))
        assert moved == quoted_one - same_words and moved > 100
        # the state itself, by example: the hold, and one of the five, on an order that then ended
        for notice in (_entry('ValidationError', 399, _HOLD_AS_LOGGED), _entry('ValidationError', 404, _HOLD_AS_LOGGED)):
            assert _classify_before_decision_56(_order('Cancelled', (notice,))) == (
                REJECTED, f'Cancelled: {_HOLD_AS_LOGGED}')
            assert oa.classify(_order('Cancelled', (notice,))) == (REJECTED, 'Cancelled')

    @settings(max_examples=3000, deadline=None)
    @example(status='Cancelled', log=[_entry('ValidationError', 399, _HOLD_AS_LOGGED)])
    @example(status='Inactive', log=[_entry('ValidationError', 321, 'text'), _entry('ValidationError', 404, 'text')])
    @example(status='ValidationError', log=[_entry('ValidationError', 105, 'text'),
                                            _entry('ValidationError', 10349, f'Info 10349: {NOTICE_TEXT[10349]}')])
    @example(status='ApiCancelled', log=[_entry('ValidationError', 481, DECIDED_NOTICE_TEXT[481]),
                                         _entry('Cancelled', 202, 'text'), _entry('Cancelled', 2109, 'text')])
    @example(status='Cancelled', log=[_entry('Cancelled', 10148, 'text'), _entry('ValidationError', 131, 'text')])
    @given(status=st.sampled_from(_EVERY_STATUS),
           log=st.lists(st.builds(_entry, st.sampled_from(_EVERY_STATUS), st.sampled_from(_LOG_CODES),
                                  st.sampled_from(_LOG_TEXTS)), max_size=6))
    def test_over_arbitrary_logs_decision_56_changed_only_the_text_that_quoted_a_notice(self, status, log):
        before, after = _classify_before_decision_56(_order(status, log)), oa.classify(_order(status, log))
        if _ended_by_a_cancel_request(status, log):      # the answer of 2026-12-15: its own state, not this one
            _was_a_rejection_and_is_ended(before, after)
            return
        assert after[0] == before[0]
        assert after == _since_decision_56(before, status, log)
        assert after == before or _quoted_a_notice(before, log)
        if after[0] == REJECTED and after[1] != status:
            assert any(after[1] == f'{status}: {entry.message}' and not _a_notice(entry.errorCode, entry.message)
                       for entry in log if entry.message)

    def test_the_third_copy_gives_the_text_the_function_before_decision_56_was_pinned_to(self):
        # ... and the function decision 56 replaced: today's verdicts, and the text the one revised test
        # (TestTheReasonGiven, the held order that is later cancelled) required until then.
        then = _classify_before_decision_56
        assert then(_order('Cancelled', [_entry('ValidationError', 399, _HOLD_AS_LOGGED)])) == (
            REJECTED, f'Cancelled: {_HOLD_AS_LOGGED}')
        assert then(_order('ValidationError', [_entry('ValidationError', 404, 'held')])) == (
            UNCONFIRMED, 'ValidationError')
        assert then(_order('ValidationError', [_entry('ValidationError', 321, 'm'),
                                               _entry('ValidationError', 404, 'held')])) == (
            REJECTED, 'ValidationError: held')
        assert then(_order('Cancelled', [_entry('Cancelled', 201, 'no'), _entry('Cancelled', 2109, 'x')])) == (
            REJECTED, 'Cancelled: no')
        # against the real wrapper: an order held by the notice and then cancelled, as ib_async logs it
        ib, gateway, trade = _in_phase('accepted')
        gateway.error(trade.order.orderId, 399, 'Warning: Your order will not be placed at the exchange until 09:30:00')
        gateway.status(trade.order.orderId, 'Cancelled')
        assert then(trade) == (REJECTED, 'Cancelled: Warning 399, reqId 100: Warning: Your order will not be '
                                         'placed at the exchange until 09:30:00')

    def test_the_copy_above_gives_the_verdicts_the_old_function_was_pinned_to(self):
        # The copy is only worth comparing with if it IS the old function: the
        # shapes the suite pinned before the fix, and the defect itself.
        assert _classify_before_the_fix(_order('ValidationError', [_entry('ValidationError', 321, 'm')])) == (
            REJECTED, 'ValidationError: m')
        assert _classify_before_the_fix(_order('ValidationError', [_entry('ValidationError', 2109, 'm')])) == (
            UNCONFIRMED, 'ValidationError')
        assert _classify_before_the_fix(_order('ValidationError', [
            _entry('PreSubmitted', 0, ''), _entry('ValidationError', 321, 'm')])) == (ACCEPTED, 'ValidationError')
        assert _classify_before_the_fix(_order('Cancelled', [_entry('Cancelled', 201, 'no')])) == (
            REJECTED, 'Cancelled: no')
        assert _classify_before_the_fix(_order('PendingSubmit', [])) == (UNCONFIRMED, 'PendingSubmit')
        # the defect: a held order, and 10349 behind a 2109, were rejections
        assert _classify_before_the_fix(_order('ValidationError', [
            _entry('ValidationError', 399, _HOLD_AS_LOGGED)]))[0] == REJECTED
        assert _classify_before_the_fix(_order('ValidationError', [
            _entry('ValidationError', 2109, 'x'), _entry('ValidationError', 10349, 'x')]))[0] == REJECTED

    def test_the_second_copy_gives_the_verdicts_the_function_before_decision_48_was_pinned_to(self):
        # ... and the function decision 48 replaced: the first fix's two states had no verdict already,
        # the table's seventeen warning cells were rejections (its strict xfails), 321 was a rejection.
        then = _classify_before_decision_48
        assert then(_order('ValidationError', [_entry('ValidationError', 399, _HOLD_AS_LOGGED)])) == (
            UNCONFIRMED, 'ValidationError')
        assert then(_order('ValidationError', [
            _entry('ValidationError', 2109, 'x'), _entry('ValidationError', 10349, 'x')])) == (
            UNCONFIRMED, 'ValidationError')
        assert then(_order('ValidationError', [_entry('ValidationError', 321, 'm')])) == (
            REJECTED, 'ValidationError: m')
        assert then(_order('ValidationError', [
            _entry('PreSubmitted', 0, ''), _entry('ValidationError', 404, 'm')])) == (ACCEPTED, 'ValidationError')
        assert then(_order('Cancelled', [_entry('ValidationError', 404, 'held')])) == (REJECTED, 'Cancelled: held')
        for code in (*DECIDED_NOTICES, *KEPT_AS_TODAY):
            assert then(_order('ValidationError', [_entry('ValidationError', code, f'text of {code}')])) == (
                REJECTED, f'ValidationError: text of {code}'), code
        # against the real wrapper: every cell of the table, as the function before the decision judged it -
        # the marked cells and the five were rejections of a live order, everything else was as expected
        for code, phase in CELLS:
            trade = _after(code, phase)
            _, live, verdict = EXPECTED[_class_of(code)][phase]
            was_wrong = _class_of(code) == 'warning' and phase == 'new'
            assert then(trade)[0] == (REJECTED if was_wrong else verdict), (code, phase)
            # and today: only the five moved - and, since the owner's answer of 2026-12-15, the one cell
            # that is the confirmation of a cancel that was asked for
            assert (oa.classify(trade) != then(trade)) is (
                (was_wrong and code in DECIDED_NOTICES) or (code, phase) == CANCEL_CONFIRMED), (code, phase)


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

    @pytest.mark.asyncio
    async def test_a_replacement_the_broker_is_holding_is_not_removed(self, stack):
        # 399 "will not be placed at the exchange until 09:30" arrives before
        # the order's first status; the order is accepted and held (and IB
        # says nothing more inside the wait). Until BUG-43 was fixed the
        # verdict was REJECTED: the restore cancelled the live replacement,
        # re-placed the old stop, and the operator was told IB rejected it.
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

    @pytest.mark.asyncio
    async def test_a_replacement_that_draws_2109_and_then_10349_is_not_removed(self, stack):
        # The same defect by its other route: every STOP / TRAIL draws 2109,
        # and a 10349 that follows it is recorded with the marker status. It
        # read as a rejection of an order IB had only adjusted.
        trader, ib, gateway = stack(held=100)
        trader.ACCEPTANCE_TIMEOUT_S = 0.3

        def adjusted(request):
            gateway.error(request.orderId, 2109, NOTICE_TEXT[2109])
            gateway.error(request.orderId, 10349, NOTICE_TEXT[10349])
        _gateway_that(gateway, adjusted)

        stop, result = await self._stop_then_trail(trader)

        assert result.is_success(), result.error
        assert [(entry.status, entry.errorCode) for entry in result.obj.log if entry.errorCode] == [
            ('ValidationError', 2109), ('ValidationError', 10349)]
        assert [request.order.orderType for request in gateway.place_requests()] == ['STP', 'TRAIL']
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('TRAIL', 100.0)]

    @pytest.mark.asyncio
    async def test_a_held_replacement_the_broker_then_takes_is_reported_placed_at_once(self, stack):
        # The notice is no verdict; the status that follows it is, and ends the wait.
        trader, ib, gateway = stack(held=100)

        def held_then_taken(request):
            gateway.error(request.orderId, 399, NOTICE_TEXT[399])
            _later(lambda: gateway.accept(request.orderId, 'PreSubmitted'))
        _gateway_that(gateway, held_then_taken)

        stop, result = await self._stop_then_trail(trader)

        assert result.is_success(), result.error
        assert result.obj.orderStatus.status == 'PreSubmitted'
        assert [request.order.orderType for request in gateway.place_requests()] == ['STP', 'TRAIL']
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('TRAIL', 100.0)]

    @pytest.mark.parametrize('ending', ['refused with 321', 'cancelled by the broker'])
    @pytest.mark.asyncio
    async def test_a_held_replacement_the_broker_then_ends_still_restores_the_displaced_stop(self, stack, ending):
        # A real refusal after the notice is still a rejection: the position
        # gets its old stop back, exactly as when no notice came first.
        trader, ib, gateway = stack(held=100)

        def held_then_ended(request):
            gateway.error(request.orderId, 399, NOTICE_TEXT[399])
            if ending == 'refused with 321':
                _later(lambda: gateway.error(
                    request.orderId, 321, "Error validating request.-'bN' : cause - Missing order exchange"))
            else:
                _later(lambda: gateway.status(request.orderId, 'Cancelled'))
        _gateway_that(gateway, held_then_ended)

        stop, result = await self._stop_then_trail(trader)

        assert not result.is_success()
        assert 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error
        assert 're-placed' in result.error and 'UNPROTECTED' not in result.error
        if ending == 'refused with 321':
            assert 'Missing order exchange' in result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert (sent[2].order.auxPrice, Decimal(sent[2].order.totalQuantity), sent[2].order.tif) == (8.0, 100, 'GTC')
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('STP', 100.0)]

    @pytest.mark.parametrize('notices', [(399,), (2109, 10349)], ids=_sequence_id)
    @pytest.mark.asyncio
    async def test_a_re_placed_stop_the_broker_is_holding_is_reported_re_placed_not_lost(self, stack, notices):
        # The restore reads the verdict of the stop it re-places with the same
        # function. A notice before that stop's first status used to make the
        # reply say the old protection "COULD NOT BE RESTORED ... UNPROTECTED"
        # while the re-placed stop was live at the broker.
        trader, ib, gateway = stack(held=100)
        trader.ACCEPTANCE_TIMEOUT_S = 1.0
        self._gateway_that_rejects_the_trail(
            gateway, restored=lambda request: _notify_order(gateway, request.orderId, notices))

        stop, result = await self._stop_then_trail(trader)

        assert not result.is_success() and 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert f're-placed as [{sent[2].orderId}]' in result.error
        assert 'UNPROTECTED' not in result.error and 'COULD NOT BE RESTORED' not in result.error
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        # one protective order at the broker, carrying the notice's marker until IB's next status
        assert _working(ib) == [('STP', 100.0)]
        assert [t.orderStatus.status for t in ib.openTrades()] == ['ValidationError']


# ---------------------------------------------------------------------------
# The first protective order on a holding: nothing is displaced
# ---------------------------------------------------------------------------

class _ClockInTheStack(_Clock):
    """``_Clock`` for a wait that runs inside the real stack. Before time
    moves the event loop is given a turn: the scripted gateway hears a frame
    on the loop's next turn (as the real one answers some milliseconds
    later), so what it was sent before the wait began has been scripted by
    the time the first poll ends."""

    async def sleep(self, seconds):
        await asyncio.sleep(0)
        await super().sleep(seconds)

    @property
    def waited(self):
        return self.now - 1000.0

    def the_broker_answers_anyway(self):
        """Whatever the gateway was going to say and has not said yet, said
        now: IB answers an order whether or not anybody is waiting for it."""
        for _at, action in sorted(self.due, key=lambda item: item[0]):
            action()
        self.due.clear()


@pytest.fixture
def clock(monkeypatch):
    """The acceptance wait of the real stack on a virtual clock: order_acceptance's
    own ``time`` and ``asyncio.sleep``, and nothing else of the stack."""
    clock = _ClockInTheStack()
    monkeypatch.setattr(oa, 'time', SimpleNamespace(monotonic=clock.monotonic))
    monkeypatch.setattr(oa, 'asyncio', SimpleNamespace(sleep=clock.sleep))
    return clock


# (side, the position, order type, its terms): a stop, a trailing stop and a
# take-profit under a long of 137; a stop and a trailing amount over a short of 83.
_FIRST_ORDERS = [
    pytest.param('SELL', 137, 'STP', dict(aux_price=8.37), id='STP under a long'),
    pytest.param('SELL', 137, 'TRAIL', dict(trailing_percent=4.25), id='TRAIL under a long'),
    pytest.param('SELL', 137, 'LMT', dict(limit_price=12.63), id='LMT above a long'),
    pytest.param('BUY', -83, 'STP', dict(aux_price=11.63), id='STP over a short'),
    pytest.param('BUY', -83, 'TRAIL', dict(aux_price=1.85), id='TRAIL over a short'),
    # ... and the two things a caller can say about the order besides its terms: whose it is (the
    # executor names its strategy on its stop; `mmr protect` names nobody) and how long it stands
    # (`mmr protect --tif DAY`; the rows above are good till cancelled).
    pytest.param('SELL', 137, 'STP', dict(aux_price=8.37, order_ref='orb_x'), id="the executor's STP under a long"),
    pytest.param('SELL', 137, 'STP', dict(aux_price=8.37, tif='DAY'), id='a DAY STP under a long'),
]
_REJECTIONS = [(321, "Error validating request.-'bN' : cause - Missing order exchange"),
               (201, 'Order rejected - reason: no trading permission')]
_NOTHING_ABOUT_AN_EARLIER_ORDER = ('re-placed', 'UNPROTECTED', 'CANCELLED', 'RESTORED', 'Previous', 'PREVIOUS')


class TestWhatTheVerdictDoesWhenNothingWasDisplaced:
    """`mmr protect` on an unprotected holding, the executor's disaster stop:
    the FIRST protective order on a position. Coordination cancels nothing,
    so there is nothing to put back and nothing to say about an earlier
    order - the verdict is the whole of what the caller learns. Every case
    of the class above replaces a working stop, and with the wait, or the
    REJECTED branch, made conditional on something having been displaced
    they all still passed.

    The wait runs on a virtual clock (``clock``): the broker speaks a stated
    time after the receipt, however busy the machine is."""

    @staticmethod
    async def _place(trader, side, held, order_type, terms):
        return await trader.place_standalone_order(_stock(), side, abs(held), order_type, **terms)

    @pytest.mark.parametrize('code, text', _REJECTIONS, ids=[str(code) for code, _ in _REJECTIONS])
    @pytest.mark.parametrize('side, held, order_type, terms', _FIRST_ORDERS)
    @pytest.mark.asyncio
    async def test_a_rejection_that_arrives_after_the_receipt_is_a_failure_that_gives_the_brokers_reason(
            self, stack, clock, side, held, order_type, terms, code, text):
        trader, ib, gateway = stack(held=held)
        gateway.on_place = lambda request: clock.at(0.05, lambda: gateway.error(request.orderId, code, text))

        result = await self._place(trader, side, held, order_type, terms)
        await asyncio.sleep(0)
        clock.the_broker_answers_anyway()

        # at the broker: the one order that was sent is over, and nothing protects the position
        (sent,) = gateway.place_requests()
        assert [t.orderStatus.status for t in ib.trades()] == ['Cancelled'] and _working(ib) == []
        # the caller is told so - not that the position is protected
        assert not result.is_success(), 'IB rejected the order and the caller was told it is placed'
        assert (f'IB REJECTED protective {order_type} {side} {abs(held)} AUDIT (order {sent.orderId}): '
                in result.error)
        assert result.error.endswith(f'Error {code}, reqId {sent.orderId}: {text}.')     # ... and nothing after it
        assert not [word for word in _NOTHING_ABOUT_AN_EARLIER_ORDER if word in result.error]
        assert result.not_submitted is False                    # an order WAS sent: this is not "nothing happened"
        # nothing was cancelled and nothing was sent in its place: there was nothing to restore
        assert gateway.cancel_requests() == []
        # and it was heard at the first poll after it arrived
        assert 0.05 - 1e-6 <= clock.waited < 0.1 + 1e-6

    @pytest.mark.parametrize('side, held, order_type, terms', _FIRST_ORDERS)
    @pytest.mark.asyncio
    async def test_an_order_the_broker_ends_without_an_error_message_is_a_failure_too(
            self, stack, clock, side, held, order_type, terms):
        # Not every refusal is an error message: IB also ends an order by reporting it Inactive, with
        # no code and no text. There is no reason to give then - and still nothing protects the position.
        trader, ib, gateway = stack(held=held)
        gateway.on_place = lambda request: clock.at(0.05, lambda: gateway.status(request.orderId, 'Inactive'))

        result = await self._place(trader, side, held, order_type, terms)
        await asyncio.sleep(0)
        clock.the_broker_answers_anyway()

        (sent,) = gateway.place_requests()
        assert [t.orderStatus.status for t in ib.trades()] == ['Inactive'] and _working(ib) == []
        assert not result.is_success(), 'IB ended the order and the caller was told it is placed'
        assert result.error.endswith(f'IB REJECTED protective {order_type} {side} {abs(held)} AUDIT '
                                     f'(order {sent.orderId}): Inactive.')
        assert not [word for word in _NOTHING_ABOUT_AN_EARLIER_ORDER if word in result.error]
        assert result.not_submitted is False and gateway.cancel_requests() == []
        assert 0.05 - 1e-6 <= clock.waited < 0.1 + 1e-6

    @pytest.mark.parametrize('side, held, order_type, terms', _FIRST_ORDERS)
    @pytest.mark.asyncio
    async def test_the_rejection_is_logged_as_an_error_in_the_words_the_caller_is_given(
            self, stack, clock, caplog, side, held, order_type, terms):
        # errors.log is where an operator learns of it when the caller is a strategy: one ERROR line from
        # the trading runtime, the failure itself - also when no earlier protection was lost with it.
        import logging
        trader, ib, gateway = stack(held=held)
        code, text = _REJECTIONS[1]
        gateway.on_place = lambda request: clock.at(0.05, lambda: gateway.error(request.orderId, code, text))

        with caplog.at_level(logging.ERROR):
            result = await self._place(trader, side, held, order_type, terms)

        assert not result.is_success()
        said = [record.getMessage() for record in caplog.records
                if record.name == 'trading_runtime' and record.levelno == logging.ERROR]
        assert len(said) == 1 and said[0].startswith(f'IB REJECTED protective {order_type} {side} {abs(held)} AUDIT ')
        assert said[0].endswith(f'{text}.') and result.error.endswith(said[0])

    @pytest.mark.parametrize('then', ['accepted', 'rejected'])
    @pytest.mark.parametrize('side, held, order_type, terms', _FIRST_ORDERS)
    @pytest.mark.asyncio
    async def test_the_notice_ib_sends_first_is_not_the_verdict(self, stack, clock, side, held, order_type, terms, then):
        # Every stop MMR sends draws IB's 2109 ("the outside-regular-hours attribute is ignored") before
        # anything else, and ib_async marks the order ValidationError for it. That is not the broker's
        # word about the order: the wait goes on to the acceptance, or to the rejection.
        trader, ib, gateway = stack(held=held)
        code, text = _REJECTIONS[1]

        def on_place(request):
            clock.at(0.05, lambda: gateway.error(
                request.orderId, 2109, 'Warning: Outside Regular Trading Hours order attribute is ignored'))
            clock.at(0.15, (lambda: gateway.accept(request.orderId, 'PreSubmitted')) if then == 'accepted'
                     else (lambda: gateway.error(request.orderId, code, text)))
        gateway.on_place = on_place

        result = await self._place(trader, side, held, order_type, terms)
        seen_at_return = result.obj.orderStatus.status if result.obj is not None else None
        await asyncio.sleep(0)
        clock.the_broker_answers_anyway()

        assert 0.15 - 1e-6 <= clock.waited < 0.2 + 1e-6          # past the notice, to the broker's word
        if then == 'accepted':
            assert result.is_success(), result.error
            assert seen_at_return == 'PreSubmitted' and _working(ib) == [(order_type, float(abs(held)))]
        else:
            assert not result.is_success(), 'IB rejected the order and the caller was told it is placed'
            assert f'IB REJECTED protective {order_type} {side} {abs(held)} AUDIT' in result.error
            assert result.error.endswith(f'{text}.') and '2109' not in result.error
            assert _working(ib) == []
        assert len(gateway.place_requests()) == 1 and gateway.cancel_requests() == []

    @pytest.mark.parametrize('status', ['PreSubmitted', 'Submitted'])
    @pytest.mark.parametrize('side, held, order_type, terms', _FIRST_ORDERS)
    @pytest.mark.asyncio
    async def test_an_acceptance_that_arrives_after_the_receipt_is_what_the_caller_is_given(
            self, stack, clock, side, held, order_type, terms, status):
        trader, ib, gateway = stack(held=held)
        gateway.on_place = lambda request: clock.at(0.05, lambda: gateway.accept(request.orderId, status))

        result = await self._place(trader, side, held, order_type, terms)

        assert result.is_success(), result.error
        # the order handed back is one the broker has taken, not one still at its door ...
        assert result.obj.orderStatus.status == status
        assert 0.05 - 1e-6 <= clock.waited < 0.1 + 1e-6         # ... because the wait ended on the broker's word
        assert result.warnings == []                            # nothing was replaced, and nothing says so
        assert len(gateway.place_requests()) == 1 and gateway.cancel_requests() == []
        assert _working(ib) == [(order_type, float(abs(held)))]

    @pytest.mark.parametrize('side, held, order_type, terms', _FIRST_ORDERS)
    @pytest.mark.asyncio
    async def test_the_brokers_word_is_waited_for_as_long_as_the_trader_is_set_to_wait(
            self, stack, clock, side, held, order_type, terms):
        # Not for a poll or two: a rejection that takes 2.4 s of a 2.5 s wait is still the answer.
        trader, ib, gateway = stack(held=held)
        trader.ACCEPTANCE_TIMEOUT_S = 2.5
        code, text = _REJECTIONS[1]
        gateway.on_place = lambda request: clock.at(2.4, lambda: gateway.error(request.orderId, code, text))

        result = await self._place(trader, side, held, order_type, terms)
        await asyncio.sleep(0)
        clock.the_broker_answers_anyway()

        assert not result.is_success(), 'IB rejected the order inside the wait and the caller was told it is placed'
        assert f'IB REJECTED protective {order_type} {side} {abs(held)} AUDIT' in result.error and text in result.error
        assert 2.4 - 1e-6 <= clock.waited < 2.5 + 1e-6

    @pytest.mark.parametrize('configured, waits', [(2.5, 2.5), (None, 4.0)], ids=['set to 2.5 s', 'not set: 4 s'])
    @pytest.mark.parametrize('side, held, order_type, terms', _FIRST_ORDERS)
    @pytest.mark.asyncio
    async def test_no_word_from_the_broker_is_not_a_rejection_and_the_wait_ends_at_its_deadline(
            self, stack, clock, side, held, order_type, terms, configured, waits):
        # TODAY'S BEHAVIOUR, as for a replacement: the order was sent and nothing says it failed, so it is
        # reported placed - with the status it really has. What the broker says later is not waited for.
        trader, ib, gateway = stack(held=held)
        if configured is None:
            del trader.ACCEPTANCE_TIMEOUT_S                     # the fixture's own setting: back to the default
        else:
            trader.ACCEPTANCE_TIMEOUT_S = configured
        gateway.on_place = lambda request: clock.at(waits + 0.5, lambda: gateway.error(request.orderId, 201, 'too late'))

        result = await self._place(trader, side, held, order_type, terms)

        assert result.is_success(), result.error
        assert result.obj.orderStatus.status == 'PendingSubmit' and result.warnings == []
        assert waits - 1e-6 <= clock.waited < waits + 0.05 + 1e-6
        assert len(gateway.place_requests()) == 1 and gateway.cancel_requests() == []
        assert _working(ib) == [(order_type, float(abs(held)))]

    # An ordinary test since fix unit U09 (BUG-43): the hold notice is a notice about a live order and
    # no longer a rejection, also when it arrives before the order's first status. The strict xfail that
    # stood here gave the module's BUG_43 as its reason, and since that unit BUG_43 names the part of the
    # defect that is NOT fixed (decision N3): true of the table's cells and of the property that keep
    # it, not of this case.
    @pytest.mark.asyncio
    async def test_a_first_stop_the_broker_is_holding_is_not_reported_rejected(self, stack, clock):
        # BUG-43 where nothing was displaced: 399 "will not be placed at the exchange until 09:30" arrives
        # before the order's first status, the order is accepted and held, and IB says nothing more inside
        # the wait. Until BUG-43 was fixed for this notice the caller was told "IB REJECTED" about a stop
        # that is live at the broker - and a caller that believes that sends another.
        trader, ib, gateway = stack(held=137)
        trader.ACCEPTANCE_TIMEOUT_S = 0.3
        gateway.on_place = lambda request: clock.at(0.05, lambda: gateway.error(
            request.orderId, 399, 'Order Message:\nSELL 137 AUDIT NYSE\nWarning: Your order will '
                                  'not be placed at the exchange until 2026-12-09 09:30:00 US/Eastern'))

        result = await self._place(trader, 'SELL', 137, 'STP', dict(aux_price=8.37))

        assert _working(ib) == [('STP', 137.0)]                 # the broker has it (this part held before the fix)
        assert result.is_success(), result.error
        # Written as an expected failure, the test stopped at the statement the defect broke. As an ordinary
        # test it says of this order what the class says of every other first order that is reported
        # placed: it is handed back with the status it really has (the marker ib_async sets for the
        # notice, until IB's next status); nothing was replaced and nothing says so; a notice is not the
        # broker's word, so the wait ran to its deadline; one order went out, and no cancel behind it.
        assert result.obj is not None and result.obj.orderStatus.status == 'ValidationError'
        assert result.warnings == []
        assert 0.3 - 1e-6 <= clock.waited < 0.3 + 0.05 + 1e-6
        assert len(gateway.place_requests()) == 1 and gateway.cancel_requests() == []

    @pytest.mark.parametrize('code, text', _REJECTIONS, ids=[str(code) for code, _ in _REJECTIONS])
    @pytest.mark.asyncio
    async def test_through_the_rpc_entry_for_a_position_record_the_rejection_is_the_answer(self, stack, clock, code, text):
        # As the executor and `mmr protect` reach it: the RPC entry, with the contract of a position
        # record (no exchange, its listing in primaryExchange).
        from trader.messaging.trader_service_api import TraderServiceApi
        trader, ib, gateway = stack(held=137)
        gateway.on_place = lambda request: clock.at(0.05, lambda: gateway.error(request.orderId, code, text))

        result = await TraderServiceApi(trader).place_standalone_order(
            contract=Stock('AUDIT', '', 'USD', conId=100, primaryExchange='NYSE'), action='SELL', quantity=59,
            order_type='STP', aux_price=8.37, order_ref='orb_x')
        await asyncio.sleep(0)
        clock.the_broker_answers_anyway()

        (sent,) = gateway.place_requests()
        assert (sent.contract.exchange, sent.order.orderType, Decimal(sent.order.totalQuantity)) == ('SMART', 'STP', 59)
        assert not result.is_success(), 'IB rejected the order and the caller was told it is placed'
        assert f'IB REJECTED protective STP SELL 59 AUDIT (order {sent.orderId}): ' in result.error
        assert result.error.endswith(f'{text}.')
        assert _working(ib) == [] and gateway.cancel_requests() == []


# ---------------------------------------------------------------------------
# What the verdict does for the five notices of decision 48, end to end
# ---------------------------------------------------------------------------

async def _stop_then_trail(trader):
    """A working stop for the whole position, then the trailing stop that
    replaces it (coordination cancels the stop to make room)."""
    stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8, order_ref='proposal')
    assert stop.is_success(), stop.error
    result = await trader.place_standalone_order(_stock(), 'SELL', 100, 'TRAIL', trailing_percent=5)
    return stop, result


def _sent(gateway):
    return [request.order.orderType for request in gateway.place_requests()]


# The warning codes decision 48 leaves as they are, as the gateway words them.
KEPT_TEXT = {
    105: 'Order being modified does not match the original order.',
    329: 'Order modify failed. Cannot change to the new order type.',
    434: 'The order size cannot be zero.',
    492: 'text of 492',
    399: 'Order Message: something IB has never been seen to say',
}


class TestWhatTheVerdictDoesForTheFive:
    """A position of 100 with a working stop; the operator replaces the stop
    with a trailing stop, and IB answers the replacement with one of the five
    notices before its first status. Until decision 48 that read as a
    rejection: the reply said "IB REJECTED", the old stop was put back, and
    putting it back cancelled the live replacement. Now the replacement is
    kept; a real refusal - 110, 321, the broker ending the order - still puts
    the old stop back, and the warnings the decision left alone do what they
    did."""

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    @pytest.mark.asyncio
    async def test_a_replacement_that_draws_the_notice_and_is_then_taken_is_the_one_order_working(self, stack, code):
        trader, ib, gateway = stack(held=100)

        def noticed_then_taken(request):
            gateway.error(request.orderId, code, DECIDED_NOTICE_TEXT[code])
            _later(lambda: gateway.accept(request.orderId, 'PreSubmitted'))
        _gateway_that(gateway, noticed_then_taken)

        stop, result = await _stop_then_trail(trader)

        assert result.is_success(), result.error
        assert result.obj.orderStatus.status == 'PreSubmitted'              # the wait ended on the acceptance
        assert any('cancelled working STP SELL 100 AUDIT' in line for line in result.warnings)
        assert _sent(gateway) == ['STP', 'TRAIL']                           # nothing was put back
        assert gateway.cancel_requests() == [stop.obj.order.orderId]        # the displaced stop, and only it
        assert _working(ib) == [('TRAIL', 100.0)]                           # one order working: the new one

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    @pytest.mark.asyncio
    async def test_a_replacement_that_draws_the_notice_and_nothing_more_is_kept(self, stack, code):
        # IB says nothing more inside the wait (a held order says nothing for hours): unconfirmed at the
        # deadline, and kept.
        trader, ib, gateway = stack(held=100)
        trader.ACCEPTANCE_TIMEOUT_S = 0.3
        _gateway_that(gateway, lambda request: gateway.error(request.orderId, code, DECIDED_NOTICE_TEXT[code]))

        stop, result = await _stop_then_trail(trader)

        assert result.is_success(), result.error
        assert [(entry.status, entry.errorCode) for entry in result.obj.log if entry.errorCode] == [
            ('ValidationError', code)]
        assert _sent(gateway) == ['STP', 'TRAIL']
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('TRAIL', 100.0)]
        assert [t.orderStatus.status for t in ib.openTrades()] == ['ValidationError']

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    @pytest.mark.asyncio
    async def test_the_notice_after_a_2109_as_every_stop_draws_it_is_kept_too(self, stack, code):
        trader, ib, gateway = stack(held=100)
        trader.ACCEPTANCE_TIMEOUT_S = 0.3

        def outside_hours_then_noticed(request):
            gateway.error(request.orderId, 2109, NOTICE_TEXT[2109])
            gateway.error(request.orderId, code, DECIDED_NOTICE_TEXT[code])
        _gateway_that(gateway, outside_hours_then_noticed)

        stop, result = await _stop_then_trail(trader)

        assert result.is_success(), result.error
        assert _sent(gateway) == ['STP', 'TRAIL'] and gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('TRAIL', 100.0)]

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    @pytest.mark.asyncio
    async def test_a_first_stop_that_draws_the_notice_is_reported_placed(self, stack, code):
        # Nothing to displace: the order was live at the broker either way. The reply said "IB REJECTED"
        # about a stop that was working, and the executor filed its own stop UNKNOWN on that reply.
        trader, ib, gateway = stack(held=100)
        trader.ACCEPTANCE_TIMEOUT_S = 0.3
        gateway.on_place = lambda request: gateway.error(request.orderId, code, DECIDED_NOTICE_TEXT[code])

        result = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8, order_ref='orb_x')

        assert result.is_success(), result.error
        assert not result.warnings
        assert _sent(gateway) == ['STP'] and gateway.cancel_requests() == []
        assert _working(ib) == [('STP', 100.0)]

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    @pytest.mark.asyncio
    async def test_the_notice_on_a_replacement_the_broker_had_taken_is_accepted_as_before(self, stack, code):
        # K2: the same message after a working status - accepted before the decision and after it.
        trader, ib, gateway = stack(held=100)

        def taken_then_noticed(request):
            gateway.accept(request.orderId, 'PreSubmitted')
            gateway.error(request.orderId, code, DECIDED_NOTICE_TEXT[code])
        _gateway_that(gateway, taken_then_noticed)

        stop, result = await _stop_then_trail(trader)

        assert result.is_success(), result.error
        assert _sent(gateway) == ['STP', 'TRAIL'] and gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('TRAIL', 100.0)]

    @pytest.mark.parametrize('code', DECIDED_NOTICES)
    @pytest.mark.parametrize('ending', ['refused with 321', 'refused with 110', 'cancelled by the broker'])
    @pytest.mark.asyncio
    async def test_a_noticed_replacement_the_broker_then_ends_still_restores_the_displaced_stop(
            self, stack, code, ending):
        # The notice is no verdict; a real refusal after it is, and the position gets its old stop back
        # exactly as when no notice came first.
        trader, ib, gateway = stack(held=100)

        def noticed_then_ended(request):
            gateway.error(request.orderId, code, DECIDED_NOTICE_TEXT[code])
            if ending == 'refused with 321':
                _later(lambda: gateway.error(
                    request.orderId, 321, "Error validating request.-'bN' : cause - Missing order exchange"))
            elif ending == 'refused with 110':
                _later(lambda: gateway.error(request.orderId, 110, 'The price does not conform to the minimum '
                                                                   'price variation for this contract.'))
            else:
                _later(lambda: gateway.status(request.orderId, 'Cancelled'))
        _gateway_that(gateway, noticed_then_ended)

        stop, result = await _stop_then_trail(trader)

        assert not result.is_success()
        assert 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error
        assert 're-placed' in result.error and 'UNPROTECTED' not in result.error
        if ending == 'refused with 321':
            assert 'Missing order exchange' in result.error
        if ending == 'refused with 110':
            assert 'minimum price variation' in result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert (sent[2].order.auxPrice, Decimal(sent[2].order.totalQuantity), sent[2].order.tif) == (8.0, 100, 'GTC')
        assert gateway.cancel_requests() == [stop.obj.order.orderId]       # the broker ended the TRAIL itself
        assert _working(ib) == [('STP', 100.0)]

    @pytest.mark.parametrize('refusal, text', [
        (110, 'The price does not conform to the minimum price variation for this contract.'),
        (321, "Error validating request.-'bN' : cause - Missing order exchange")])
    @pytest.mark.asyncio
    async def test_a_replacement_refused_with_110_or_321_restores_the_displaced_stop_as_it_always_did(
            self, stack, refusal, text):
        # K3, "110 and 321 stay rejections when the order never worked": the refusal arrives where the five
        # arrive, before the order's first status, and ib_async ends the new order for it.
        trader, ib, gateway = stack(held=100)
        _gateway_that(gateway, lambda request: gateway.error(request.orderId, refusal, text))

        stop, result = await _stop_then_trail(trader)

        assert not result.is_success()
        assert 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error and text in result.error
        assert 're-placed' in result.error and 'UNPROTECTED' not in result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert (sent[2].order.auxPrice, Decimal(sent[2].order.totalQuantity), sent[2].order.tif) == (8.0, 100, 'GTC')
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('STP', 100.0)]

    @pytest.mark.parametrize('refusal', [110, 321])
    @pytest.mark.asyncio
    async def test_110_or_321_on_a_replacement_tws_has_numbered_but_not_reported_working_is_a_rejection(
            self, stack, refusal):
        # K3, the other shape: TWS has given the order its number (a status that is not a working one), so
        # ib_async keeps it live and marks it; the order never worked, and MMR calls it rejected. The restore's
        # own coordination then cancels the marked order to make room for the stop it puts back. Today's
        # behaviour, kept by the decision - with one of the five in front of the refusal as well.
        trader, ib, gateway = stack(held=100)

        def numbered_then_refused(request):
            gateway.error(request.orderId, 404, DECIDED_NOTICE_TEXT[404])
            gateway.status(request.orderId, 'PendingSubmit')
            gateway.error(request.orderId, refusal, f'refused with {refusal}')
        _gateway_that(gateway, numbered_then_refused)

        stop, result = await _stop_then_trail(trader)

        assert not result.is_success()
        assert 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error
        assert f'ValidationError: Warning {refusal}' in result.error and f'refused with {refusal}' in result.error
        assert 're-placed' in result.error and 'UNPROTECTED' not in result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert gateway.cancel_requests() == [stop.obj.order.orderId, sent[1].orderId]
        assert _working(ib) == [('STP', 100.0)]

    @pytest.mark.parametrize('code', sorted(KEPT_TEXT))
    @pytest.mark.asyncio
    async def test_a_warning_the_decision_left_alone_is_still_called_a_rejection(self, stack, code):
        # K4, "105, 329, 434, 492 and other 399 texts keep today's verdict": the replacement is live at the
        # broker, MMR calls it rejected, puts the old stop back, and putting it back cancels the replacement.
        # Pinned as it is until someone has seen what the order does; the table's strict xfails say the same.
        trader, ib, gateway = stack(held=100)
        _gateway_that(gateway, lambda request: gateway.error(request.orderId, code, KEPT_TEXT[code]))

        stop, result = await _stop_then_trail(trader)

        assert not result.is_success()
        assert 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error and KEPT_TEXT[code] in result.error
        assert 're-placed' in result.error and 'UNPROTECTED' not in result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert (sent[2].order.auxPrice, Decimal(sent[2].order.totalQuantity), sent[2].order.tif) == (8.0, 100, 'GTC')
        assert gateway.cancel_requests() == [stop.obj.order.orderId, sent[1].orderId]
        assert _working(ib) == [('STP', 100.0)]

    @pytest.mark.parametrize('notices', [(code,) for code in DECIDED_NOTICES] + [(2109, 404), (2109, 481)],
                             ids=_sequence_id)
    @pytest.mark.asyncio
    async def test_a_re_placed_stop_that_draws_the_notice_is_reported_re_placed_not_lost(self, stack, notices):
        # The restored exit: the replacement is refused for real (321), and the stop MMR puts back draws one
        # of the five. The reply used to say the old protection "COULD NOT BE RESTORED ... UNPROTECTED"
        # while the re-placed stop was live at the broker.
        trader, ib, gateway = stack(held=100)
        trader.ACCEPTANCE_TIMEOUT_S = 1.0
        TestWhatTheVerdictDoes._gateway_that_rejects_the_trail(
            gateway, restored=lambda request: _notify_order(gateway, request.orderId, notices))

        stop, result = await _stop_then_trail(trader)

        assert not result.is_success() and 'IB REJECTED protective TRAIL SELL 100 AUDIT' in result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert f're-placed as [{sent[2].orderId}]' in result.error
        assert 'UNPROTECTED' not in result.error and 'COULD NOT BE RESTORED' not in result.error
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('STP', 100.0)]
        assert [t.orderStatus.status for t in ib.openTrades()] == ['ValidationError']


# ---------------------------------------------------------------------------
# Decision 56: the reason of a rejection never quotes a notice - end to end
# ---------------------------------------------------------------------------

class TestTheReplyForAnOrderThatEndedAfterANotice:
    """A position of 100 with a working stop; its replacement draws a notice
    about a live order (IB took it) and the broker then ends it inside the
    wait. That is a rejection, as it was: the displaced stop is put back.
    What changed is the sentence: the reply gave the NOTICE as the reason
    ("IB REJECTED ...: Cancelled: Warning 399, ... will not be placed at the
    exchange until ..."), and now gives the status."""

    @pytest.mark.parametrize('notices', [(399,), (404,), (2109, 10349), (481, 399)], ids=_sequence_id)
    @pytest.mark.asyncio
    async def test_the_reply_names_how_the_order_ended_not_the_notice_and_the_stop_is_put_back(self, stack, notices):
        from trader.trading.submission_outcome import classify_submission
        trader, ib, gateway = stack(held=100)

        def held_then_ended(request):
            _notify_order(gateway, request.orderId, notices)
            _later(lambda: gateway.status(request.orderId, 'Cancelled'))
        _gateway_that(gateway, held_then_ended)

        stop, result = await _stop_then_trail(trader)

        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        assert not result.is_success()
        assert result.error.endswith(
            f': IB REJECTED protective TRAIL SELL 100 AUDIT (order {sent[1].orderId}): Cancelled. '
            f'Previous protective order(s) re-placed as [{sent[2].orderId}].')
        assert not any(ALL_NOTICE_TEXT[code] in result.error for code in notices)
        assert 'Warning' not in result.error and 'reqId' not in result.error
        # the notice was said, and logged against the order: it is only not given as why the order ended
        ended = next(trade for trade in ib.trades() if trade.order.orderId == sent[1].orderId)
        assert [entry.errorCode for entry in ended.log if entry.errorCode] == list(notices)
        # what the verdict DOES is what it did: the stop is back on its old terms, and one order works
        assert (sent[2].order.auxPrice, Decimal(sent[2].order.totalQuantity), sent[2].order.tif) == (8.0, 100, 'GTC')
        assert 'UNPROTECTED' not in result.error
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert _working(ib) == [('STP', 100.0)]
        # ... and the executor, which files a failed protective reply by its wording, files this one as it
        # filed the reply that had the notice in it (an order was sent, so the trader's sentence opens
        # with UNKNOWN: either way)
        quoted = [entry.message for entry in ended.log if entry.errorCode][-1]
        with_the_notice = result.error.replace('): Cancelled. ', f'): Cancelled: {quoted}. ')
        assert with_the_notice != result.error and quoted in with_the_notice
        assert (classify_submission('PROTECTIVE', True, False, str(result.error), False, False)
                == classify_submission('PROTECTIVE', True, False, with_the_notice, False, False) == 'UNKNOWN')

    @pytest.mark.parametrize('ended', ['Cancelled', 'ApiCancelled', 'Inactive', 'ValidationError'])
    def test_the_reply_is_filed_the_same_with_either_reason(self, ended):
        # The executor files a failed protective reply by its WORDING (submission_outcome: a refusal in
        # plain words, unless the text also names a transport failure or says UNKNOWN). The sentence says
        # REJECTED before the reason starts, and no notice as IBKR words it names a transport failure - so
        # the reply with the notice in it and the reply without are filed alike, for every notice and every
        # ending: the bare sentence as a refusal, the sentence the trader sends for an order that was
        # placed (it opens with UNKNOWN:) as unknown.
        from trader.trading.submission_outcome import classify_submission
        for code, text in ALL_NOTICE_TEXT.items():
            as_logged = f'Warning {code}, reqId 100: {text}'
            then = f'IB REJECTED protective STP SELL 10 AAA (order 100): {ended}: {as_logged}.'
            now = f'IB REJECTED protective STP SELL 10 AAA (order 100): {ended}.'
            for opening, filed in (('', 'REJECTED'), ('UNKNOWN: intent protective:0f: ', 'UNKNOWN')):
                assert classify_submission('PROTECTIVE', True, False, opening + then, False, False) == filed, code
                assert classify_submission('PROTECTIVE', True, False, opening + now, False, False) == filed, code
