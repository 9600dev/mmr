"""The exits that owner decision 36 must leave alone: the differential, kept.

Since owner decision 36 a strategy's own SELL of its holding is executed
whether or not the strategy is RUNNING (tests/test_own_sell_at_the_broker.py,
tests/test_own_sell_when_not_running.py). The change sits between a strategy's
signal and an order, and the first rule of this system is that an exit is
never refused, delayed, resized or sent differently because of a change that
was about something else.

This file is the half of the differential that must be THE SAME on the tree
before the change and on the tree with it: every other exit of the holding and
of the account, sent in the very states the change is about - the strategy
RUNNING (the control), stopped by the operator, still waiting for its history,
and its deployment retired - with what crosses the IB adapter written down.
Run on both trees (2026-12-15, the base of the change and its tip): every test
here passes on both. The half that differs is in the two files named above.

The exits:

* the operator's plain close of his own 100 shares beside the strategy's
  working stop;
* a partial close of 40 at a limit;
* a close beside the operator's own working stop, which it displaces;
* the reduction half of a position-crossing SELL (the opening half refused);
* the strategy's holding closed by its time exit;
* ...by the operator, through the strategy's executor;
* the strategy's SELL while the entry order is still working;
* the strategy's SELL with nothing held, and with the kill switch set.

Everything is real except the far side of the IB adapter; the stack is the one
tests/test_own_sell_at_the_broker.py builds, and a row is what that file calls
a row: ('place', order id, side, quantity, type, stop price, time in force,
owner) or ('cancel', order id).
"""
import asyncio

import pytest

from test_own_sell_at_the_broker import EXIT, NAME, QUANTITY, STOP, THE_EXIT, stack  # noqa: F401
from trader.objects import Action

# RUNNING is the control; the others are the states the change is about.
STATES = ['RUNNING', 'DISABLED', 'WAITING_HISTORICAL_DATA', 'RETIRED']


def _held(stack, state, holding='attributed', **signal):  # noqa: F811
    """The strategy's holding (40 filled, its stop - order 2 - working at 9.20)
    beside the operator's 100 shares, and then the strategy in ``state``."""
    s = stack()
    s.hold(holding, **signal)
    if state != 'RUNNING':
        s.put_in(state)
    return s


@pytest.mark.parametrize('state', STATES)
class TestTheOperatorsOwnExits:
    """Direct orders for the 100 shares that are not the strategy's. None of
    them meets the decision; all of them meet the chokepoint its close does."""

    def test_a_plain_close_beside_the_strategys_working_stop(self, stack, state):  # noqa: F811
        s = _held(stack, state)
        assert s.direct('SELL', 100).is_success()
        assert s.since() == [('place', 3, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')]
        assert s.working() == [STOP, (3, 'MKT', 'SELL', 100.0)]

    def test_a_partial_close_at_a_limit(self, stack, state):  # noqa: F811
        s = _held(stack, state)
        assert s.direct('SELL', 40, limit=9.5).is_success()
        assert s.since() == [('place', 3, 'SELL', 40.0, 'LMT', None, 'DAY', 'global')]
        assert float(s.server.placed[-1].order.lmtPrice) == 9.5
        assert s.working() == [STOP, (3, 'LMT', 'SELL', 40.0)]

    def test_a_close_that_displaces_the_operators_own_working_stop(self, stack, state):  # noqa: F811
        s = _held(stack, state)
        assert asyncio.run(s.api.place_standalone_order(s.contract, 'SELL', 100, 'STP', aux_price=8.0)).is_success()
        assert s.direct('SELL', 100).is_success()
        assert s.since() == [('place', 3, 'SELL', 100.0, 'STP', 8.0, 'GTC', ''),
                             ('cancel', 3),
                             ('place', 4, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')]
        assert s.working() == [STOP, (4, 'MKT', 'SELL', 100.0)], "the strategy's stop is left working"

    def test_the_reduction_half_of_a_position_crossing_sell(self, stack, state):  # noqa: F811
        """SELL 150 against 140 in the account, 40 of them under the
        strategy's stop: the 100 that reduce are placed, the rest - which
        would open a short - is refused, and the strategy's stop stays."""
        s = _held(stack, state)
        result = s.direct('SELL', 150)
        assert str(result.error).startswith('PARTIAL: reduction SUBMITTED; opening REJECTED')
        assert s.since() == [('place', 3, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')]
        assert s.working() == [STOP, (3, 'MKT', 'SELL', 100.0)]


@pytest.mark.parametrize('state', STATES)
class TestTheOtherExitsOfTheStrategysHolding:
    def test_its_time_exit(self, stack, state):  # noqa: F811
        """Position management stays live whatever the strategy's state: a
        holding bought with a one-bar limit is closed on its next bar."""
        s = _held(stack, state, max_hold_bars=1)
        s.time_exit(bars_held=1)
        assert s.since() == THE_EXIT and s.working() == [EXIT]

    def test_the_operators_close_of_it_through_the_executor(self, stack, state):  # noqa: F811
        s = _held(stack, state)
        report = s.executor.operator_close(NAME, s.conid, 'the operator')
        assert (report['status'], report['order_ids']) == ('SUBMITTED', [3])
        assert s.since() == THE_EXIT and s.working() == [EXIT]

    def test_its_sell_while_the_entry_order_is_still_working(self, stack, state):  # noqa: F811
        """That SELL goes straight to the close and never meets the decision."""
        s = _held(stack, state, 'entry still working')
        s.deliver(Action.SELL)
        assert s.since() == [('cancel', 1), ('cancel', 2), ('place', 3, 'SELL', 15.0, 'MKT', None, 'DAY', NAME)]
        assert s.working() == [(3, 'MKT', 'SELL', 15.0)]

    def test_its_sell_with_the_kill_switch_set(self, stack, state):  # noqa: F811
        s = _held(stack, state)
        s.monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')
        s.deliver(Action.SELL)
        s.manage(2)
        assert s.since() == [] and s.working() == [STOP] and s.holding() == QUANTITY

    def test_its_sell_with_nothing_held(self, stack, state):  # noqa: F811
        s = stack()
        if state != 'RUNNING':
            s.put_in(state)
        s.deliver(Action.SELL)
        assert s.sent == [] and s.working() == [] and s.holding() is None


class TestTheSellOfARunningStrategy:
    """The control of the whole change: untouched."""

    def test_it_closes_its_holding(self, stack):  # noqa: F811
        s = _held(stack, 'RUNNING')
        s.deliver(Action.SELL)
        assert s.since() == THE_EXIT and s.working() == [EXIT]
        s.fill(3)
        assert s.holding() is None and s.working() == []
