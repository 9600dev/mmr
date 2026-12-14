"""An emergency SELL cancels its holding's protective stop once it is seen filled.

THE STATE (review r24 of unit D25; the owner's question Q07). A strategy signals
SELL while the executor cannot write its own journal. The executor sends an
emergency market SELL for the holding - 40 shares - and, unlike a close, does
not cancel the holding's protective stop first: a stop cancelled for a SELL
that then cannot be sent leaves the holding with neither a stop nor an exit,
and no journal to resume from. Both orders are working: 80 shares of SELLs for
40 held. Nothing cancelled the stop afterwards either. It was still working
after the SELL had filled and the journal was back, with no holding behind it:
triggered later it sells other shares of that instrument in the account, or
opens a short.

THE OWNER'S ANSWER (2026-12-15), "Cancel after the fill": "The emergency SELL
goes out at once, as today; once it is seen filled the executor cancels that
holding's stop and waits for the cancel. Cost: a short window in which both
orders are working."

WHAT THE TESTS HOLD
1. The SELL goes out exactly as it did - same order, same size, beside the
   working stop - and nothing is cancelled while it has not been seen filled.
2. Seen FILLED with its holding sold out: the holding's stop is cancelled, by
   the order number on record for that holding, and the cancel is awaited; not
   confirmed, it is asked again at the next management pass.
3. Ended after a part fill, the holding still open: the stop is not cancelled
   on account of the SELL and one ERROR says so. (The rest of the holding is
   closed as it was before: by the retained exit request, which cancels the
   stop itself before it sells.)
4. A stop that has itself filled meanwhile has nothing to cancel, and one
   ERROR says that both orders sold.
5. Only that holding's own stop: the operator's stop over his own shares of
   the same instrument is not touched.
6. An emergency SELL that had ended before the executor recorded what it saw
   (``stop_after_fill``) is not revisited.

``TestExitsReachTheBrokerAsBefore`` is the differential of exits: the same
exits, in the states this change acts in, with what crosses the IB adapter
written out, and its docstring lists every difference from the tree without the
change: the cancel itself (``THE_STOPS_CANCEL``) and the two things that follow
from a stop no longer being left behind.

WHAT IS REAL: as in tests/test_own_sell_at_the_broker.py, whose ``Stack`` this
file uses - both services on one trading database, the executor with its
durable intent journal, the SDK, the RPC handler, the ``Trader`` with both
order paths, the placement chokepoint and reduction coordination; the stand-in
is the far side of the IB adapter. EVERY ROW is one thing that crossed it:

    ('place', order id, side, quantity, type, stop price, time in force, owner)
    ('cancel', order id)
"""
import asyncio
import logging

import pytest

from test_own_sell_at_the_broker import EXIT, MANUAL, NAME, QUANTITY, STOP, THE_EXIT, Stack
from trader.objects import Action

# The emergency SELL: order 3, beside the holding's stop (order 2), which nothing has cancelled.
THE_EMERGENCY_SELL = [('place', 3, 'SELL', 40.0, 'MKT', None, 'DAY', NAME)]
# What this change adds, and all it adds: the cancel of that holding's stop once the SELL is seen filled.
THE_STOPS_CANCEL = [('cancel', 2)]


@pytest.fixture
def stack(tmp_path, monkeypatch):
    built = []

    def build(**kwargs):
        built.append(Stack(tmp_path, monkeypatch, **kwargs))
        return built[-1]

    yield build
    for one in built:
        for outage in one.outages:
            outage.over()
        one.ctx.stop()


def sell_with_the_journal_down(s):
    """A RUNNING strategy's SELL arrives while the executor cannot write its
    journal: the emergency SELL is at the broker, beside the stop."""
    failing = s.the_journal_cannot_be_written()
    s.deliver(Action.SELL)
    assert failing.met > 0
    assert s.since() == THE_EMERGENCY_SELL and s.working() == [STOP, EXIT]
    return failing


def trade(s, order_id):
    found, = [one for one in s.server.placed if one.order.orderId == order_id]
    return found


def intents(s, kind):
    return s.executor.intents.all(strategy=NAME, conid=s.conid, kind=kind)


def said(caplog, level, *words):
    return [record.getMessage() for record in caplog.records
            if record.levelno == level and all(word in record.getMessage() for word in words)]


# ---------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------

class TestTheSellGoesOutAsItDid:
    def test_beside_the_working_stop_and_nothing_is_cancelled_while_it_has_not_filled(self, stack):
        s = stack()
        s.hold()
        failing = sell_with_the_journal_down(s)

        s.manage(3)
        assert s.since() == THE_EMERGENCY_SELL and s.working() == [STOP, EXIT]

        failing.over()
        s.manage(3)
        assert s.since() == THE_EMERGENCY_SELL and s.working() == [STOP, EXIT], (
            'the stop was cancelled for an emergency SELL that has not filled')
        assert s.holding() == QUANTITY and s.worker_errors == []


class TestSeenFilledItCancelsTheHoldingsStop:
    @pytest.mark.parametrize('journal', ['still down', 'back'])
    def test_the_stop_is_cancelled_once_and_nothing_else_is_sent(self, stack, caplog, journal):
        s = stack()
        s.hold()
        failing = sell_with_the_journal_down(s)
        s.manage(2)
        if journal == 'back':
            failing.over()
            s.manage(2)
        assert s.since() == THE_EMERGENCY_SELL and s.working() == [STOP, EXIT]

        with caplog.at_level(logging.INFO):
            s.fill(3)                                  # the broker fills the emergency SELL; one management pass

        assert s.since() == THE_EMERGENCY_SELL + THE_STOPS_CANCEL, 'the stop of a holding that was sold out'
        assert s.working() == [] and s.holding() is None and s.server.inventory == MANUAL
        assert said(caplog, logging.INFO, 'emergency SELL', 'sold the holding out', 'order(s) 2) is cancelled')

        failing.over()
        s.manage(3)
        assert s.since() == THE_EMERGENCY_SELL + THE_STOPS_CANCEL, 'asked once: it was confirmed'
        stop, = intents(s, 'PROTECTIVE')
        close, = intents(s, 'CLOSE')
        assert (stop['status'], stop['payload']['order_ids']) == ('CANCELLED', [2])
        assert (close['status'], close['payload']['stop_after_fill']) == ('FILLED', 'done')
        assert s.worker_errors == []

    def test_a_cancel_that_is_not_confirmed_is_asked_again_at_the_next_pass(self, stack, caplog):
        s = stack()
        s.hold()
        sell_with_the_journal_down(s)
        ib = s.server.client.ib
        recording = ib.cancelOrder.side_effect
        slow = []

        def pending(order):                            # the broker takes the first cancel and does not confirm it
            s.sent.append(('cancel', order.orderId))
            slow.append(order.orderId)
            stop = trade(s, order.orderId)
            stop.orderStatus.status = 'PendingCancel'
            s.server.order_tracker.on_trade(stop)
            ib.cancelOrder.side_effect = recording
            return stop

        ib.cancelOrder.side_effect = pending

        with caplog.at_level(logging.WARNING):
            s.fill(3)
        assert slow == [2]
        assert s.since() == THE_EMERGENCY_SELL + THE_STOPS_CANCEL and s.working() == [STOP]
        assert len(said(caplog, logging.WARNING, 'the cancel of its protective stop 2 is not confirmed yet')) == 1
        assert intents(s, 'CLOSE')[0]['payload']['stop_after_fill'] == 'due'

        s.manage()
        assert s.since() == THE_EMERGENCY_SELL + THE_STOPS_CANCEL * 2 and s.working() == []
        assert intents(s, 'CLOSE')[0]['payload']['stop_after_fill'] == 'done'
        s.manage(2)
        assert s.since() == THE_EMERGENCY_SELL + THE_STOPS_CANCEL * 2 and s.worker_errors == []


class TestNotSeenFilledTheStopStays:
    def test_a_part_fill_leaves_the_stop_to_the_close_of_the_rest_and_says_so_once(self, stack, caplog):
        s = stack()
        s.hold()
        failing = sell_with_the_journal_down(s)
        failing.over()
        s.manage()

        with caplog.at_level(logging.ERROR):
            s.ctx.fill(trade(s, 3), 15, status='Cancelled')     # 15 of the 40 sold, the rest cancelled
            s.manage(3)

        # As it was before this change: the retained exit request closes the other 25, and that close
        # cancels the stop itself before it sells. Nothing was cancelled on account of the emergency SELL.
        assert s.since() == THE_EMERGENCY_SELL + [('cancel', 2), ('place', 4, 'SELL', 25.0, 'MKT', None, 'DAY', NAME)]
        assert s.working() == [(4, 'MKT', 'SELL', 25.0)] and s.holding() == 25
        errors = said(caplog, logging.ERROR, 'emergency SELL')
        assert len(errors) == 1, errors
        assert 'ended CANCELLED having sold 15' in errors[0] and 'still has 25' in errors[0]
        assert 'NOT cancelled on account of that SELL' in errors[0]
        emergency, = [close for close in intents(s, 'CLOSE') if close['payload'].get('emergency')]
        assert emergency['payload']['stop_after_fill'] == 'left'
        assert s.worker_errors == []

    def test_a_sell_that_ends_unfilled_cancels_nothing_on_its_own_account(self, stack, caplog):
        s = stack()
        s.hold()
        failing = sell_with_the_journal_down(s)
        failing.over()
        s.manage()

        with caplog.at_level(logging.ERROR):
            s.ctx.fill(trade(s, 3), 0, status='Cancelled')      # the broker cancels it, nothing sold
            s.manage(3)

        # The retained exit request sends the close again, as it did: the stop is cancelled by THAT close.
        assert s.since() == THE_EMERGENCY_SELL + [('cancel', 2), ('place', 4, 'SELL', 40.0, 'MKT', None, 'DAY', NAME)]
        assert s.working() == [(4, 'MKT', 'SELL', 40.0)] and s.holding() == QUANTITY
        emergency, = [close for close in intents(s, 'CLOSE') if close['payload'].get('emergency')]
        assert 'stop_after_fill' not in emergency['payload'] and said(caplog, logging.ERROR, 'emergency SELL') == []


class TestAStopThatFilledMeanwhile:
    def test_has_nothing_to_cancel_and_one_error_says_that_both_sold(self, stack, caplog):
        s = stack()
        s.hold()
        failing = sell_with_the_journal_down(s)
        failing.over()
        s.manage()

        with caplog.at_level(logging.ERROR):
            s.fill(2)                                  # the stop triggers and fills: the holding is sold
            assert s.holding() is None
            s.fill(3)                                  # ...and the emergency SELL fills as well
            s.manage(3)

        assert s.since() == THE_EMERGENCY_SELL, 'a cancel was sent for a stop that had filled'
        assert s.working() == [] and s.server.inventory == MANUAL - QUANTITY, "40 of the operator's were sold"
        errors = said(caplog, logging.ERROR, 'emergency SELL')
        assert len(errors) == 1, errors
        assert 'sold 40' in errors[0] and 'order(s) 2) has itself FILLED, selling 40' in errors[0]
        assert 'nothing to cancel' in errors[0]
        emergency, = intents(s, 'CLOSE')
        assert emergency['payload']['stop_after_fill'] == 'done' and s.worker_errors == []


class TestOnlyThatHoldingsOwnStop:
    def test_the_operators_stop_over_his_own_shares_is_not_touched(self, stack):
        s = stack()
        s.hold()
        placed = asyncio.run(s.api.place_standalone_order(s.contract, 'SELL', 60, 'STP', aux_price=8.0))
        assert placed.is_success(), placed.error
        own = (3, 'STP', 'SELL', 60.0)
        assert s.working() == [STOP, own]
        s.mark = len(s.sent)

        failing = s.the_journal_cannot_be_written()
        s.deliver(Action.SELL)
        sell = [('place', 4, 'SELL', 40.0, 'MKT', None, 'DAY', NAME)]
        assert s.since() == sell and s.working() == [STOP, own, (4, 'MKT', 'SELL', 40.0)]

        s.fill(4)
        failing.over()
        s.manage(3)

        assert s.since() == sell + THE_STOPS_CANCEL
        assert s.working() == [own], "the operator's stop is his"
        assert s.worker_errors == []


class TestAnEmergencySellThatEndedBeforeItWasRecorded:
    def test_is_not_revisited(self, stack, monkeypatch):
        """The journal of a stack that ran before this change holds emergency
        closes that are FILLED and carry no ``stop_after_fill``. Their stops
        are not cancelled by a rule that did not exist when they filled."""
        s = stack()
        s.hold()
        failing = sell_with_the_journal_down(s)
        failing.over()
        with monkeypatch.context() as before:
            before.setattr(type(s.executor), '_stop_after_emergency_fill', lambda self, intent: None)
            s.fill(3)
        emergency, = intents(s, 'CLOSE')
        assert emergency['status'] == 'FILLED'
        s.executor.intents.update(emergency, stop_after_fill=None)      # as the earlier code left it: no mark

        s.manage(3)

        assert s.since() == THE_EMERGENCY_SELL and s.working() == [STOP]
        assert s.worker_errors == []


# ---------------------------------------------------------------------------
# The differential of exits
# ---------------------------------------------------------------------------

class TestExitsReachTheBrokerAsBefore:
    """Each exit, in a state this change acts in or beside one, and what
    crossed the IB adapter.

    MEASURED against the tree without the change (775ca930, 2026-12-15, this
    file run there with ``THE_STOPS_CANCEL = []``). Every exit is sent on both
    trees, and none is smaller, later or refused on this one. What differs:

    1. ``THE_STOPS_CANCEL`` itself, and with it the stop (order 2) missing from
       what is working after the emergency SELL has filled - the answer.
    2. The reduction of the operator's position-crossing SELL is 100 here and
       was 60 there: the stop of the holding that had been sold out went on
       reserving 40 of the operator's own 100 shares.
    3. The strategy's next holding gets a stop of its own here (order 5).
       There the stop left over from the holding before it (order 2) was taken
       for the new holding's, nothing was placed, and the close of the new
       holding cancelled order 2. The close itself is the same order.
    """

    def test_a_plain_close_the_strategys_sell_with_the_journal_up(self, stack):
        s = stack()
        s.hold()
        s.deliver(Action.SELL)
        s.manage(2)
        assert s.since() == THE_EXIT and s.working() == [EXIT]
        s.fill(3)
        s.manage(2)
        assert s.since() == THE_EXIT and s.working() == [] and s.holding() is None

    def test_a_partial_close_the_sell_while_the_entry_is_part_filled(self, stack):
        s = stack()
        s.hold('entry still working')
        s.deliver(Action.SELL)
        s.manage(2)
        assert s.since() == [('cancel', 1), ('cancel', 2), ('place', 3, 'SELL', 15.0, 'MKT', None, 'DAY', NAME)]
        assert s.working() == [(3, 'MKT', 'SELL', 15.0)]

    def test_an_exit_beside_a_working_stop_the_operators_sell_while_both_orders_work(self, stack):
        s = stack()
        s.hold()
        sell_with_the_journal_down(s)

        sold = s.direct('SELL', 40)                    # the operator's own shares, in the window

        assert sold.is_success(), sold.error
        mine = ('place', 4, 'SELL', 40.0, 'MKT', None, 'DAY', 'global')
        assert s.since() == THE_EMERGENCY_SELL + [mine]
        assert s.working() == [STOP, EXIT, (4, 'MKT', 'SELL', 40.0)]

        s.fill(3)                                      # the emergency SELL fills: its holding's stop goes
        assert s.since() == THE_EMERGENCY_SELL + [mine] + THE_STOPS_CANCEL
        assert s.working() == [(4, 'MKT', 'SELL', 40.0)], "the operator's exit works on"

    def test_the_reduction_of_a_position_crossing_order_after_the_stop_was_cancelled(self, stack):
        s = stack()
        s.hold()
        failing = sell_with_the_journal_down(s)
        s.fill(3)
        failing.over()
        s.manage()
        assert s.since() == THE_EMERGENCY_SELL + THE_STOPS_CANCEL and s.server.inventory == MANUAL

        crossing = s.direct('SELL', MANUAL + 50)       # 100 held: 100 reduce, 50 would open a short

        # (Without the change: SELL 60 - the left-over stop reserved 40 of his 100 - beside that stop.)
        reduction = ('place', 4, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')
        assert s.since() == THE_EMERGENCY_SELL + THE_STOPS_CANCEL + [reduction], crossing.error
        assert s.working() == [(4, 'MKT', 'SELL', 100.0)]
        assert 'reduction SUBMITTED' in str(crossing.error) and 'opening REJECTED' in str(crossing.error)

    def test_the_strategys_time_exit_while_the_emergency_sell_is_working(self, stack):
        s = stack()
        s.hold(max_hold_bars=1)
        failing = sell_with_the_journal_down(s)
        failing.over()
        s.manage()

        s.clock.next_bar()
        s.time_exit(bars_held=1)                       # due while the emergency SELL has not filled

        # One submitter for one holding: the time exit waits on the emergency SELL, as it did.
        assert s.since() == THE_EMERGENCY_SELL and s.working() == [STOP, EXIT]

        s.fill(3)
        s.manage(2)
        assert s.since() == THE_EMERGENCY_SELL + THE_STOPS_CANCEL
        assert s.working() == [] and s.holding() is None and s.worker_errors == []

    def test_the_operators_close_of_the_holding_while_the_emergency_sell_is_working(self, stack):
        s = stack()
        s.hold()
        failing = sell_with_the_journal_down(s)
        failing.over()
        s.manage()

        report = s.executor.operator_close(NAME, s.conid, 'the operator')

        assert (report['status'], report['order_ids']) == ('SUBMITTED', [3]), 'it finds the emergency SELL working'
        assert s.since() == THE_EMERGENCY_SELL and s.working() == [STOP, EXIT]

    def test_the_next_holdings_close_after_the_stop_was_cancelled(self, stack):
        s = stack()
        s.hold()
        failing = sell_with_the_journal_down(s)
        s.fill(3)
        failing.over()
        s.manage()
        before = THE_EMERGENCY_SELL + THE_STOPS_CANCEL
        assert s.since() == before

        s.clock.next_bar()
        s.deliver(Action.BUY, quantity=QUANTITY)       # the strategy buys again
        s.fill(4)
        # (Without the change no stop was placed for it: order 2, left over, was taken for its stop,
        # and the close below was [('cancel', 2), ('place', 5, 'SELL', 40.0, 'MKT', ...)].)
        bought = [('place', 4, 'BUY', 40.0, 'MKT', None, 'DAY', NAME),
                  ('place', 5, 'SELL', 40.0, 'STP', 9.2, 'GTC', NAME)]
        assert s.since() == before + bought and s.working() == [(5, 'STP', 'SELL', 40.0)]

        s.clock.next_bar()
        s.deliver(Action.SELL)                         # ...and sells: a plain close of the new holding
        s.manage(2)
        assert s.since() == before + bought + [('cancel', 5), ('place', 6, 'SELL', 40.0, 'MKT', None, 'DAY', NAME)]
        assert s.working() == [(6, 'MKT', 'SELL', 40.0)] and s.worker_errors == []
