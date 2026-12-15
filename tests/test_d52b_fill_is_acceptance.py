"""A fill is acceptance - the owner's answer of 2026-12-15 (unit D52b, part 1).

The question put to the owner: "A new order - say a `protect` stop replacing
an older one - starts to fill before the broker has reported it as working.
MMR reads that early fill as a rejection: it says 'IB REJECTED' about an
order that traded, cancels the rest of it and puts the replaced stop back at
full size - a sell stop for 100 over 70 held, or over a flat position, where
it opens a short if triggered. Should a fill count as proof that the broker
accepted the order?"

The answer: "A fill is acceptance" - an order that has traded is never called
rejected: nothing of it is cancelled and the replaced stop is not put back.

How the early fill came to read as a rejection: ib_async logs an execution
receipt under the status the order carries at that moment. An order that drew
a notice (2109 on every stop MMR sends; the five of decision 48) carries the
``ValidationError`` marker until its first status, so the receipt was logged
as a marker entry with no code - "Fill 30@10" - and a marker entry that is no
notice was a hard one, whatever it said.

What holds now (``order_acceptance.classify``; "traded" is an execution
receipt with shares above zero, or a fill the broker's status reports):

1. A traded order that is not over is ACCEPTED - also under the marker, also
   before its first status. (A cancel that is pending stays no verdict.)
2. A traded order that is over is ENDED: never REJECTED, never ACCEPTED.
3. `protect` answers ENDED with a failure that names the order and the exits
   it had displaced; it cancels nothing and puts nothing back.

The stack tests run the real RPC handlers, ``Trader``, the chokepoint,
reduction coordination, the acceptance wait and the restore on a real
ib_async ``IB`` with a scripted gateway, on the virtual clock of
``tests/test_decision_48_differential.py`` (whose rows for a receipt that
arrives first were revised with this change).
"""
import datetime as dt
import logging
import math
import sys
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from ib_async import Stock
from ib_async.objects import Execution

from ib_boundary_harness import real_ib
from test_decision_48_differential import (A_POLL_OR_TWO, LATER, NOT_A_WORD, SAYS, TAKE_PROFIT, TAKEN, TRAILING_STOP,
                                           WAIT, _protect_again, _reprotect, _says, _sells, _WaitClock, _words)
from trader.common.ib_compat import new_stop_order
from trader.trading import order_acceptance as oa
from trader.trading.order_acceptance import ACCEPTED, ENDED, REJECTED, UNCONFIRMED
from trader.trading.trading_runtime import Trader

ACCOUNT = 'DU_REVIEW_FAKE'
AAA = Stock('AAA', 'SMART', 'USD', conId=1)
NOTICES = ('2109', '404', '481', '10233', '131', '10018', '399, the hold')


def _placed(says=None):
    """``(ib, gateway, trade)``: one protective stop for 100 placed through
    the real ``IB.placeOrder``; the broker has said ``says`` about it (a name
    in ``SAYS``; ``None``: not a word)."""
    ib, gateway = real_ib()
    trade = ib.placeOrder(AAA, new_stop_order('SELL', 100, 9.0, account=ACCOUNT, tif='GTC'))
    if says is not None:
        gateway.error(trade.order.orderId, *SAYS[says])
    return ib, gateway, trade


def _receipt(ib, gateway, trade, shares, total=None):
    """The execution receipt for ``shares`` of ``trade``, as ib_async's own
    decoder hands it to the wrapper - and no orderStatus."""
    ib.wrapper.execDetails(-1, trade.contract, Execution(
        execId=f'0000e.{trade.order.orderId}.{len(trade.fills) + 1:02d}',
        time=dt.datetime(2026, 12, 8, 14, 31, tzinfo=dt.timezone.utc), acctNumber=trade.order.account,
        exchange='SCRIPTED', side='SLD', shares=Decimal(str(shares)), price=Decimal('10'),
        permId=trade.orderStatus.permId or trade.order.permId, clientId=gateway.client_id,
        orderId=trade.order.orderId, cumQty=Decimal(str(total if total is not None else shares)),
        avgPrice=Decimal('10'), orderRef=trade.order.orderRef))


class TestAFillIsAcceptance:
    @pytest.mark.parametrize('says', NOTICES)
    @pytest.mark.parametrize('shares', [30, 100], ids=['30 of it', 'all of it'])
    def test_a_receipt_under_the_marker_before_any_status_is_acceptance(self, says, shares):
        # THE DEFECT. The receipt arrives before the order's first status: ib_async logs it under the marker
        # the notice left. It read (REJECTED, 'ValidationError: Fill 30@10').
        ib, gateway, trade = _placed(says)
        assert oa.classify(trade) == (UNCONFIRMED, 'ValidationError')
        _receipt(ib, gateway, trade, shares)
        assert [(entry.status, entry.message, entry.errorCode) for entry in trade.log][-1] == (
            'ValidationError', f'Fill {shares}@10', 0)                # how ib_async records it
        assert trade.orderStatus.status == 'ValidationError' and trade.isActive()
        assert oa.classify(trade) == (ACCEPTED, 'ValidationError')

    def test_a_receipt_before_any_word_from_the_broker_is_acceptance(self):
        # No notice and no status: the order is PendingSubmit when its receipt arrives. It had no verdict
        # (the wait ran its whole length and the order was then kept); the receipt is the verdict.
        ib, gateway, trade = _placed()
        _receipt(ib, gateway, trade, 30)
        assert trade.orderStatus.status == 'PendingSubmit'
        assert oa.classify(trade) == (ACCEPTED, 'PendingSubmit')

    def test_a_fill_the_status_reports_is_acceptance_without_its_receipt(self):
        # The other order of IB's two messages, on a status that is not a working one: the fill is in the
        # status report and the receipt has not arrived.
        ib, gateway, trade = _placed('2109')
        gateway.status(trade.order.orderId, 'ApiPending', filled=30)
        assert trade.fills == [] and float(trade.orderStatus.filled) == 30.0
        assert oa.classify(trade) == (ACCEPTED, 'ApiPending')

    @pytest.mark.parametrize('dead', ['Cancelled', 'ApiCancelled', 'Inactive'])
    @pytest.mark.parametrize('says', [None, '2109', '404'])
    def test_a_traded_order_that_is_over_is_ended_never_rejected_and_never_accepted(self, says, dead):
        # It protects nothing (not ACCEPTED: a naked remainder must not be reported protected) and the
        # broker did not refuse it (not REJECTED: the stop it displaced was sized for the position before it
        # traded). It read REJECTED.
        ib, gateway, trade = _placed(says)
        _receipt(ib, gateway, trade, 30)
        gateway.status(trade.order.orderId, dead, filled=30)
        assert trade.isDone()
        verdict, detail = oa.classify(trade)
        assert verdict == ENDED
        assert detail.startswith(f'30 of it traded and it then ended ({dead}')

    def test_an_order_that_is_over_with_a_fill_only_its_last_status_reports_is_ended(self):
        ib, gateway, trade = _placed('2109')
        gateway.status(trade.order.orderId, 'Cancelled', filled=30)          # as IB reports a cancelled order
        assert trade.fills == []
        assert oa.classify(trade)[0] == ENDED

    def test_a_traded_order_whose_cancel_is_pending_has_no_verdict_yet(self):
        # As before: a cancel that is requested and not confirmed is no verdict, traded or not. (Called
        # ACCEPTED here, `protect` would answer success about an order that is on its way out.)
        ib, gateway, trade = _placed('2109')
        ib.cancelOrder(trade.order)
        _receipt(ib, gateway, trade, 30)
        assert trade.orderStatus.status == 'PendingCancel'
        assert oa.classify(trade) == (UNCONFIRMED, 'PendingCancel')

    def test_an_order_that_has_not_traded_reads_as_it_did(self):
        # The rule is about a fill and nothing else.
        ib, gateway, trade = _placed('2109')
        assert oa.classify(trade) == (UNCONFIRMED, 'ValidationError')
        ib, gateway, trade = _placed('434')                                  # a hard marker, never worked
        assert oa.classify(trade)[0] == REJECTED
        ib, gateway, trade = _placed('2109')
        gateway.status(trade.order.orderId, 'Cancelled')                     # ended by the broker, nothing traded
        assert oa.classify(trade) == (REJECTED, 'Cancelled')
        ib, gateway, trade = _placed('2109')
        gateway.status(trade.order.orderId, 'Inactive')
        assert oa.classify(trade) == (REJECTED, 'Inactive')

    def test_a_working_status_reads_as_it_did_whatever_has_traded(self):
        ib, gateway, trade = _placed('2109')
        gateway.status(trade.order.orderId, 'Submitted', filled=30)
        _receipt(ib, gateway, trade, 30)
        assert oa.classify(trade) == (ACCEPTED, 'Submitted')
        gateway.status(trade.order.orderId, 'Filled', filled=100)
        assert oa.classify(trade) == (ACCEPTED, 'Filled')


def _trade(status='ValidationError', filled=None, shares=()):
    """A hand-built order under the marker of a notice (2109), never working."""
    log = [SimpleNamespace(status='PendingSubmit', message='', errorCode=0),
           SimpleNamespace(status='ValidationError', message='Warning 2109, reqId 1: ignored', errorCode=2109)]
    return SimpleNamespace(orderStatus=SimpleNamespace(status=status, filled=filled), log=log,
                           fills=[SimpleNamespace(execution=SimpleNamespace(shares=each)) for each in shares])


NO_FILL = [None, 0, 0.0, Decimal('0'), -1, Decimal('-30'), float('nan'), float('inf'), -float('inf'),
           Decimal('NaN'), Decimal('Infinity'), sys.float_info.max, Decimal(str(sys.float_info.max)), True, '30',
           b'30', [30], MagicMock()]


class TestWhatCountsAsAFill:
    @pytest.mark.parametrize('value', NO_FILL, ids=repr)
    def test_a_number_that_cannot_be_believed_is_no_fill(self, value):
        # None is ib_async 3's "not reported"; NaN, an infinity and IBKR's unset sentinel are what a corrupt
        # report looks like; a bool, a string and a mock are not quantities. None of them is evidence that
        # the order traded, so the verdict is the one the order had: no verdict under a notice ...
        for trade in (_trade(filled=value), _trade(shares=[value])):
            assert oa.traded_quantity(trade) == 0.0
            assert oa.classify(trade) == (UNCONFIRMED, 'ValidationError')
        # ... and a rejection when the broker has ended it.
        assert oa.classify(_trade(status='Cancelled', filled=value))[0] == REJECTED

    @pytest.mark.parametrize('value', [30, 30.0, Decimal('30'), 0.5, Decimal('0.0001'), 1e12])
    def test_a_finite_quantity_above_zero_is_one(self, value):
        assert oa.traded_quantity(_trade(filled=value)) == float(value)
        assert oa.traded_quantity(_trade(shares=[value])) == float(value)
        assert oa.classify(_trade(filled=value)) == (ACCEPTED, 'ValidationError')
        assert oa.classify(_trade(shares=[value])) == (ACCEPTED, 'ValidationError')
        assert oa.classify(_trade(status='Cancelled', shares=[value]))[0] == ENDED

    def test_receipts_add_up_and_the_larger_of_the_two_reports_is_the_quantity(self):
        assert oa.traded_quantity(_trade(shares=[10, Decimal('20')])) == 30.0
        assert oa.traded_quantity(_trade(filled=50, shares=[10, 20])) == 50.0     # a receipt still on the way
        assert oa.traded_quantity(_trade(filled=10, shares=[10, 20])) == 30.0     # a status not yet updated
        assert oa.traded_quantity(_trade(shares=[float('nan'), 20])) == 20.0

    def test_an_order_with_no_fills_or_status_at_all_has_not_traded(self):
        assert oa.traded_quantity(SimpleNamespace()) == 0.0
        assert oa.traded_quantity(SimpleNamespace(fills=None, orderStatus=None)) == 0.0
        assert oa.traded_quantity(SimpleNamespace(fills=7)) == 0.0                # not a list of receipts
        assert oa.traded_quantity(MagicMock()) == 0.0
        assert not math.isnan(oa.traded_quantity(_trade(filled=float('nan'))))

    def test_ever_worked_is_a_working_status_or_a_fill(self):
        assert not oa.ever_worked(_trade())
        assert oa.ever_worked(_trade(filled=30))
        assert oa.ever_worked(_trade(shares=[30]))
        worked = _trade()
        worked.log.append(SimpleNamespace(status='PreSubmitted', message='', errorCode=0))
        assert oa.ever_worked(worked)


async def _again(tmp_path, says, **options):
    with pytest.MonkeyPatch.context() as patch:
        return await _protect_again(tmp_path, _WaitClock(patch), says, **options)


class TestProtectOnTheRealStack:
    """`protect` replaces a working stop for 100 with one new order for 100;
    the broker says a notice about the new order and it then trades with its
    receipt ahead of any status."""

    @pytest.mark.parametrize('says', ['2109', '404'])
    @pytest.mark.parametrize('shares', [30, 100], ids=['30 of it', 'all of it'])
    @pytest.mark.asyncio
    async def test_the_measured_case_nothing_is_cancelled_and_the_old_stop_is_not_put_back(
            self, tmp_path, says, shares):
        # Measured before the change, on this script: `protect` answered "IB REJECTED protective TRAIL SELL
        # 100 AUDIT (order 101): ValidationError: Fill 30@10. Previous protective order(s) re-placed as
        # [102].", having cancelled order 101 and sent STP SELL 100 - working over the 70 that were left
        # (and, all 100 of a take-profit having traded, over a flat position).
        seen = await _again(tmp_path, says, new=TRAILING_STOP if shares < 100 else TAKE_PROFIT, close_out=True,
                            meanwhile=[(1.0, 'trades', shares, 'receipt first')])
        assert seen.events[:2] == [f'{shares} of the new order trade', 'protect answered ok=True']
        assert 1.0 <= seen.at('protect answered') < 1.0 + A_POLL_OR_TWO       # at the receipt
        assert seen.protected.is_success() and _words(seen.protected) == ''
        assert seen.protected.obj.order.orderId == 101
        assert seen.when_answered == [(101, 'TRAIL' if shares < 100 else 'LMT', 100.0, 'ValidationError')]
        assert not any(event.startswith('sent STP') for event in seen.events)  # nothing is put back
        # and what is held afterwards is closed whole, as an exit
        assert _sells(seen) == ([(70.0, 'an exit')] if shares < 100 else [])
        assert seen.held == ([70.0] if shares < 100 else [])

    @pytest.mark.parametrize('says', ['2109', '404', None], ids=['2109', '404', 'not a word'])
    @pytest.mark.asyncio
    async def test_traded_and_then_ended_inside_the_wait_is_a_failure_that_puts_nothing_back(self, tmp_path, says):
        # The order's cancel is requested one second into the wait and is still pending when 30 of it trade
        # (receipt first); the broker confirms the cancel, reporting the 30, half a second later. It read
        # "IB REJECTED ... Cancelled: Fill 30@10 ... re-placed as [102]": STP SELL 100 over 70 held.
        seen = await _again(tmp_path, says, close_out=True,
                            meanwhile=[(1.0, 'cancel', 1.5), (2.0, 'trades', 30, 'receipt first')])
        assert seen.events[:5] == ['the operator cancels the new order', 'cancel', '30 of the new order trade',
                                   'the broker confirms the cancel', 'protect answered ok=False']
        assert 2.5 <= seen.at('protect answered') < 2.5 + A_POLL_OR_TWO < WAIT
        words = _words(seen.protected)
        assert words.endswith(
            'protective TRAIL SELL 100 AUDIT (order 101) is NOT working: 30 of it traded and it then ended '
            '(Cancelled: Fill 30@10). Working exit order(s) [100] were CANCELLED to make room for this '
            'placement and were NOT re-placed: check `mmr orders` and re-protect AUDIT if it is still held.')
        assert 'REJECTED' not in words and 're-placed as' not in words
        assert seen.when_answered == []                                       # no stop came back
        assert not any(event.startswith('sent STP') for event in seen.events)
        assert seen.events.count('cancel') == 1                               # the operator's, and no other
        assert _sells(seen) == [(70.0, 'an exit')] and seen.held == [70.0]    # the close of what is held: whole


class TestYourOwnCancelIsNotARejection:
    """Part 2 of the unit, the owner's answer to the second question of
    2026-12-15: "... your own cancel inside the wait is not read as a
    rejection". `cancel` and `cancel-all` take no order lock, so one can land
    while a protective placement waits for IB's verdict. The cancelled order
    read as REJECTED and the stop it had displaced was put back after the
    operator's own cancel (on the real stack: ``tests/test_decision_48_
    differential.py``, ``TestACancelThatArrivesDuringTheWait``).

    4. An order that is over, has not traded, and for which a cancel was
       requested is ENDED - unless the broker said something against it.
    5. A broker message that is neither a notice nor the cancel's
       confirmation keeps the rejection, whatever was asked afterwards."""

    @pytest.mark.parametrize('says', [None, *NOTICES])
    @pytest.mark.parametrize('confirmed_with', [None, 202], ids=['a status alone', 'IB 202'])
    def test_a_cancel_this_client_asked_for_ends_the_order(self, says, confirmed_with):
        ib, gateway, trade = _placed(says)
        ib.cancelOrder(trade.order)                      # what `cancel` / `cancel-all` do
        assert trade.orderStatus.status == 'PendingCancel'
        assert oa.classify(trade) == (UNCONFIRMED, 'PendingCancel')          # requested is not confirmed
        if confirmed_with:
            gateway.error(trade.order.orderId, 202, 'Order Canceled - reason:')
        else:
            gateway.status(trade.order.orderId, 'Cancelled')
        assert trade.orderStatus.status == 'Cancelled' and trade.isDone()
        verdict, detail = oa.classify(trade)
        assert verdict == ENDED
        assert detail.startswith('it was cancelled by a cancel request (Cancelled')

    @pytest.mark.parametrize('dead', ['Cancelled', 'ApiCancelled', 'Inactive'])
    def test_an_order_the_broker_ends_with_no_cancel_asked_for_is_rejected_as_it_was(self, dead):
        ib, gateway, trade = _placed('2109')
        gateway.status(trade.order.orderId, dead)
        assert oa.classify(trade) == (REJECTED, dead)

    @pytest.mark.parametrize('code', [201, 135, 10052, 10327, 2200])
    def test_the_brokers_word_against_the_order_is_a_rejection_whatever_was_asked_as_well(self, code):
        # The cancel is pending when the broker ends the order with a message of its own.
        ib, gateway, trade = _placed('2109')
        ib.cancelOrder(trade.order)
        gateway.error(trade.order.orderId, code, f'text of {code}')
        assert trade.orderStatus.status == 'Cancelled'
        assert oa.classify(trade) == (REJECTED, f'Cancelled: Error {code}, reqId {trade.order.orderId}: text of {code}')

    def test_a_hard_marker_before_the_cancel_stays_a_rejection(self):
        # 434 on an order that never worked is a rejection at once; a cancel-all that lands before the wait
        # has read it, and is then confirmed, does not turn it into the operator's cancel.
        ib, gateway, trade = _placed('434')
        assert oa.classify(trade)[0] == REJECTED
        ib.cancelOrder(trade.order)
        assert oa.classify(trade) == (UNCONFIRMED, 'PendingCancel')          # as before
        gateway.status(trade.order.orderId, 'Cancelled')
        assert oa.classify(trade)[0] == REJECTED

    def test_a_cancel_reported_by_the_broker_as_pending_counts_as_asked_for(self):
        # A cancel asked for elsewhere (another terminal of the account): IB reports PendingCancel, then
        # Cancelled. That status is never part of a refusal.
        ib, gateway, trade = _placed('2109')
        gateway.status(trade.order.orderId, 'PendingCancel')
        gateway.status(trade.order.orderId, 'Cancelled')
        assert oa.classify(trade)[0] == ENDED


def _no_stop_lines(caplog):
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.ERROR and 'HAS NO STOP' in record.getMessage()]


def _kept(says='2109', displaced=(100,)):
    """A protective stop the acceptance wait left with no verdict, watched as
    ``Trader._place_standalone_order`` watches the order it keeps."""
    ib, gateway, trade = _placed(says)
    assert oa.classify(trade)[0] == UNCONFIRMED
    Trader._watch_kept_protective(SimpleNamespace(), trade, 'AAA', list(displaced))
    return ib, gateway, trade


class TestAKeptStopThatNeverWorkedAndIsThenEnded:
    """The owner's answer to the second question of 2026-12-15: "... a kept
    stop that never worked and is then ended brings the old stop back or is
    said at ERROR". Built: the ERROR. (Bringing the old stop back when the
    wait is over is not built - see ``Trader._watch_kept_protective``.)

    6. A protective order kept with no verdict that the broker then ends
       without its ever having worked or traded, and with no cancel asked
       for: ONE ERROR that names the instrument, the order, the exits it had
       displaced and that the instrument has no stop from that request.
       Nothing is placed or cancelled.
    7. No ERROR, and the watch is over, when the order works or trades, or
       ends after a cancel was requested.

    "Ended" is over at the broker: Cancelled, ApiCancelled or Inactive. An
    order that is still live under the marker of a warning that is no notice
    (434, a 399 text that is not the hold) has not been ended, whatever
    ``classify`` calls it: nothing is said and the watch goes on."""

    @pytest.mark.parametrize('says', [None, '2109', '404', '399, the hold'])
    @pytest.mark.parametrize('dead', ['Cancelled', 'Inactive'])
    def test_ended_by_the_broker_it_is_said_once(self, caplog, says, dead):
        ib, gateway, trade = _kept(says)
        sent = len(gateway.sent)
        with caplog.at_level(logging.ERROR):
            gateway.status(trade.order.orderId, dead)
            assert _no_stop_lines(caplog) == [
                f'AAA: protective STP SELL 100 (order {trade.order.orderId}) was kept at the end of its acceptance '
                f'wait without a working status, and the broker has now ended it ({dead}). It never worked and '
                'protects nothing; the exit order(s) [100] cancelled to make room for it were not put back: AAA '
                'HAS NO STOP from that request - check `mmr orders` and re-protect AAA if it is still held.']
            gateway.status(trade.order.orderId, 'Cancelled' if dead == 'Inactive' else 'Inactive')   # said once
            assert len(_no_stop_lines(caplog)) == 1
        assert len(gateway.sent) == sent                                     # nothing was placed or cancelled

    def test_the_brokers_reason_is_given_and_an_order_that_displaced_nothing_names_none(self, caplog):
        ib, gateway, trade = _kept('404', displaced=())
        with caplog.at_level(logging.ERROR):
            gateway.error(trade.order.orderId, 201, 'Order rejected - reason: no shares to borrow')
        (line,) = _no_stop_lines(caplog)
        assert f'has now ended it (Cancelled: Error 201, reqId {trade.order.orderId}: Order rejected - reason: no ' \
               'shares to borrow). It never worked and protects nothing: AAA HAS NO STOP' in line

    @pytest.mark.parametrize('first', ['PreSubmitted', 'Submitted'])
    def test_an_order_that_worked_first_is_a_working_order_like_any_other(self, caplog, first):
        ib, gateway, trade = _kept()
        with caplog.at_level(logging.ERROR):
            gateway.accept(trade.order.orderId, first)
            gateway.status(trade.order.orderId, 'Cancelled')
        assert _no_stop_lines(caplog) == []

    def test_an_order_that_traded_first_is_not_one_that_never_worked(self, caplog):
        ib, gateway, trade = _kept()
        with caplog.at_level(logging.ERROR):
            _receipt(ib, gateway, trade, 30)
            gateway.status(trade.order.orderId, 'Cancelled', filled=30)
        assert _no_stop_lines(caplog) == []

    def test_an_ending_that_was_asked_for_is_not_said(self, caplog):
        # The operator's `cancel N` confirmed after the wait, the executor's cancel of its own stop before a
        # close, coordination making room: each asked for the order to end.
        ib, gateway, trade = _kept()
        with caplog.at_level(logging.ERROR):
            ib.cancelOrder(trade.order)
            gateway.status(trade.order.orderId, 'Cancelled')
        assert _no_stop_lines(caplog) == []

    def test_nothing_is_said_while_the_order_has_no_verdict(self, caplog):
        ib, gateway, trade = _kept()
        with caplog.at_level(logging.ERROR):
            gateway.error(trade.order.orderId, *SAYS['404'])
            gateway.status(trade.order.orderId, 'PendingSubmit')
            gateway.drop_socket()                                            # 'Disconnected': no verdict either
        assert trade.orderStatus.status == 'Disconnected'
        assert _no_stop_lines(caplog) == []

    def test_the_watch_goes_on_through_every_event_that_carries_no_verdict(self, caplog):
        # One more notice and a PendingSubmit status after the wait: neither is a verdict, and neither ends
        # the watch - the ending that follows is still said. (A watch that stopped at the first status event
        # with no verdict would say nothing here.)
        ib, gateway, trade = _kept()
        with caplog.at_level(logging.ERROR):
            gateway.error(trade.order.orderId, *SAYS['404'])
            gateway.status(trade.order.orderId, 'PendingSubmit')
            assert oa.classify(trade)[0] == UNCONFIRMED and _no_stop_lines(caplog) == []
            gateway.status(trade.order.orderId, 'Cancelled')
        (line,) = _no_stop_lines(caplog)
        assert 'the broker has now ended it (Cancelled)' in line

    def test_an_order_whose_log_says_it_worked_is_never_said_to_have_never_worked(self, caplog):
        # The order worked and fell back to PendingSubmit between two polls of the wait, so it was kept with
        # no verdict; the broker then ends it. `classify` calls that a rejection; the line would say "It
        # never worked" about an order the broker had reported working. Nothing is said, as for any order
        # that worked.
        ib, gateway, trade = _placed('2109')
        gateway.accept(trade.order.orderId, 'Submitted')
        gateway.status(trade.order.orderId, 'PendingSubmit')
        assert oa.classify(trade) == (UNCONFIRMED, 'PendingSubmit') and oa.ever_worked(trade)
        Trader._watch_kept_protective(SimpleNamespace(), trade, 'AAA', [100])
        with caplog.at_level(logging.ERROR):
            gateway.status(trade.order.orderId, 'Cancelled')
        assert oa.classify(trade) == (REJECTED, 'Cancelled')
        assert _no_stop_lines(caplog) == []

    @pytest.mark.parametrize('late', ['434', '399, another text'])
    def test_a_warning_that_is_no_notice_about_a_kept_order_that_is_still_live_is_not_an_ending(self, caplog, late):
        # `classify` reads a marker that is no notice on an order that never worked as REJECTED while the
        # order is still LIVE (decision 48 left that reading alone). The broker has not ended the order: the
        # line would say "the broker has now ended it" about an order that can still be taken.
        ib, gateway, trade = _kept()
        with caplog.at_level(logging.ERROR):
            gateway.error(trade.order.orderId, *SAYS[late])
            assert trade.orderStatus.status == 'ValidationError' and trade.isActive()
            assert oa.classify(trade)[0] == REJECTED and not oa.is_over(trade)
            assert _no_stop_lines(caplog) == []
            # ... and the watch is not over: when the broker does end the order, that is said, with its reason.
            gateway.status(trade.order.orderId, 'Cancelled')
            assert oa.is_over(trade)
            (line,) = _no_stop_lines(caplog)
            assert f'the broker has now ended it (Cancelled: Warning {SAYS[late][0]}, ' in line
            gateway.status(trade.order.orderId, 'Inactive')
            assert len(_no_stop_lines(caplog)) == 1                          # once

    @pytest.mark.parametrize('late', ['434', '399, another text'])
    def test_a_kept_order_that_draws_such_a_warning_and_is_then_taken_is_a_working_order(self, caplog, late):
        ib, gateway, trade = _kept()
        with caplog.at_level(logging.ERROR):
            gateway.error(trade.order.orderId, *SAYS[late])
            gateway.accept(trade.order.orderId, 'PreSubmitted')
            gateway.status(trade.order.orderId, 'Cancelled')                 # a working order like any other
        assert _no_stop_lines(caplog) == []

    @pytest.mark.parametrize('late', ['434', '399, another text'])
    @pytest.mark.asyncio
    async def test_on_the_real_stack_a_kept_stop_that_draws_a_warning_after_the_wait_and_is_then_taken(
            self, tmp_path, caplog, late):
        # `protect` replaces STP SELL 100 with TRAIL SELL 100; the trailing stop draws 2109 and is kept when
        # the wait ends at 4 s; IB says 434 (or a 399 text that is not the hold) at 5 s and takes the order
        # half a second later. It said, at ERROR, that the broker had ended a stop that is working - and the
        # watch was over, so a real ending afterwards would not have been said.
        with caplog.at_level(logging.ERROR), pytest.MonkeyPatch.context() as patch:
            clock = _WaitClock(patch)

            def later(api, gateway):                        # called one second into the wait
                order_id = [r.orderId for r in gateway.place_requests() if r.order.orderType == 'TRAIL'][-1]
                clock.at(clock.now + 4.0, lambda: gateway.error(order_id, *SAYS[late]))       # 1 s after the wait
                clock.at(clock.now + 4.5, lambda: gateway.accept(order_id, 'PreSubmitted'))   # and IB takes it
                return None

            seen = await _reprotect(tmp_path, clock, _says('2109'), TAKEN, operator=later, until=LATER + 1.0)
        assert seen.protected.is_success()
        assert [kind for _, kind, _, _ in seen.working] == ['TRAIL']          # the trailing stop IS working
        assert _no_stop_lines(caplog) == []

    @pytest.mark.parametrize('replacement', [_says('404', 'ended', LATER), _says('2109', 'ended', LATER),
                                             _says(None, 'ended', LATER)], ids=['404', '2109', 'not a word'])
    @pytest.mark.asyncio
    async def test_on_the_real_stack_a_kept_replacement_the_broker_ends_after_the_wait(
            self, tmp_path, caplog, replacement):
        # `protect` replaces STP SELL 100 with TRAIL SELL 100; IB says a notice (or nothing) and, two seconds
        # after the wait has ended and `protect` has answered success, ends the trailing stop. Until now:
        # not a frame and not a word, with 100 shares and no stop.
        with caplog.at_level(logging.ERROR), pytest.MonkeyPatch.context() as patch:
            seen = await _reprotect(tmp_path, _WaitClock(patch), replacement, TAKEN, until=LATER + 1.0)
        assert seen.events == ['protect answered ok=True'] and seen.working == []      # no frame follows
        (line,) = _no_stop_lines(caplog)
        assert line.startswith('AUDIT: protective TRAIL SELL 100 (order 101) was kept')
        assert 'the exit order(s) [100] cancelled to make room for it were not put back: AUDIT HAS NO STOP' in line

    @pytest.mark.asyncio
    async def test_on_the_real_stack_an_exit_put_back_and_kept_that_the_broker_ends_after_the_wait(
            self, tmp_path, caplog):
        # The replacement is refused (321), the old stop is put back, draws a notice and is reported
        # re-placed when its own wait ends; the broker ends it two seconds later.
        with caplog.at_level(logging.ERROR), pytest.MonkeyPatch.context() as patch:
            seen = await _reprotect(tmp_path, _WaitClock(patch), _says('321'), _says('404', 'ended', LATER),
                                    until=LATER + 1.0)
        assert 'Previous protective order(s) re-placed as [102]' in seen.protected.error and seen.working == []
        (line,) = _no_stop_lines(caplog)
        assert line.startswith('AUDIT: protective STP SELL 100 (order 102) was kept')
        assert 'protects nothing: AUDIT HAS NO STOP' in line

    @pytest.mark.parametrize('replacement', [TAKEN, _says('404', 'taken', LATER), NOT_A_WORD],
                             ids=['taken at once', 'taken after the wait', 'never a word'])
    @pytest.mark.asyncio
    async def test_on_the_real_stack_nothing_is_said_about_a_stop_that_is_not_ended(
            self, tmp_path, caplog, replacement):
        with caplog.at_level(logging.ERROR), pytest.MonkeyPatch.context() as patch:
            seen = await _reprotect(tmp_path, _WaitClock(patch), replacement, TAKEN, until=LATER + 1.0)
        assert seen.protected.is_success() and [kind for _, kind, _, _ in seen.working] == ['TRAIL']
        assert _no_stop_lines(caplog) == []

    @pytest.mark.asyncio
    async def test_on_the_real_stack_a_cancel_of_the_operators_confirmed_after_the_wait_is_not_said(
            self, tmp_path, caplog):
        with caplog.at_level(logging.ERROR), pytest.MonkeyPatch.context() as patch:
            seen = await _protect_again(tmp_path, _WaitClock(patch), '404', meanwhile=[(1.0, 'cancel', 3.5)])
        assert seen.protected.is_success() and seen.shown == 'PendingCancel' and seen.working == []
        assert _no_stop_lines(caplog) == []
