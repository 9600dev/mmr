"""The exits that owner decision 37 must leave alone: the differential, kept.

Since owner decision 37 a ``paper_only`` strategy's own SELL of its holding is
executed while the executor applies live rules
(tests/test_paper_only_own_sell.py). The change sits between a strategy's
signal and an order, and the first rule of this system is that an exit is
never refused, delayed, resized or sent differently because of a change that
was about something else.

This file is the half of the differential that must be THE SAME on the tree
before the change and on the tree with it: every other exit of the holding and
of the account, sent in the very state the change is about - a deployment
marked ``paper_only`` whose holding was bought under paper rules, and then the
executor's own mode no longer the word ``paper`` - and, as the control, with
the executor still on paper. What crosses the IB adapter is written down. Run
on both trees (2026-12-15, the base of the change and its tip): every test
here passes on both. The half that differs is ONE row, the strategy's own SELL
of its attributed holding under live rules: a skip row and nothing at the
broker before, the stop cancelled and one SELL for the attributed quantity
now. It is in the file named above, with the sentence that accepts it: "Yes,
only after decisions 2 and 14a are built".

The exits:

* the operator's plain close of his own 100 shares beside the strategy's
  working stop;
* a partial close of 40 at a limit;
* a close beside the operator's own working stop, which it displaces;
* the reduction half of a position-crossing SELL (the opening half refused);
* the strategy's holding closed by its time exit;
* ...by the operator, through the strategy's executor;
* the strategy's SELL while the entry order is still working (it never met
  the decision, and so never met ``paper_only``);
* the strategy's SELL with the kill switch set, and with nothing held;
* the holding's stop, put back by the executor after it was cancelled by hand.

Everything is real except the far side of the IB adapter; the stack is the one
tests/test_own_sell_at_the_broker.py builds, and a row is what that file calls
a row: ('place', order id, side, quantity, type, stop price, time in force,
owner) or ('cancel', order id).
"""
import asyncio

import pytest

from test_own_sell_at_the_broker import EXIT, NAME, QUANTITY, STOP, THE_EXIT, stack  # noqa: F401
from test_paper_only_own_sell import paper_only_holding
from trader.objects import Action

# 'on paper' is the control; 'under live rules' is the state the change is about.
RULES = ['on paper', 'under live rules']


def _held(stack, rules, holding='attributed', **signal):  # noqa: F811
    """The paper_only strategy's holding (40 filled, its stop - order 2 -
    working at 9.20) beside the operator's 100 shares, and then the executor
    under ``rules``."""
    return paper_only_holding(stack, live_rules=rules == 'under live rules', holding=holding, **signal)


@pytest.mark.parametrize('rules', RULES)
class TestTheOperatorsOwnExits:
    """Direct orders for the 100 shares that are not the strategy's. None of
    them meets the decision; all of them meet the chokepoint its close does."""

    def test_a_plain_close_beside_the_strategys_working_stop(self, stack, rules):  # noqa: F811
        s = _held(stack, rules)
        assert s.direct('SELL', 100).is_success()
        assert s.since() == [('place', 3, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')]
        assert s.working() == [STOP, (3, 'MKT', 'SELL', 100.0)]

    def test_a_partial_close_at_a_limit(self, stack, rules):  # noqa: F811
        s = _held(stack, rules)
        assert s.direct('SELL', 40, limit=9.5).is_success()
        assert s.since() == [('place', 3, 'SELL', 40.0, 'LMT', None, 'DAY', 'global')]
        assert float(s.server.placed[-1].order.lmtPrice) == 9.5
        assert s.working() == [STOP, (3, 'LMT', 'SELL', 40.0)]

    def test_a_close_that_displaces_the_operators_own_working_stop(self, stack, rules):  # noqa: F811
        s = _held(stack, rules)
        assert asyncio.run(s.api.place_standalone_order(s.contract, 'SELL', 100, 'STP', aux_price=8.0)).is_success()
        assert s.direct('SELL', 100).is_success()
        assert s.since() == [('place', 3, 'SELL', 100.0, 'STP', 8.0, 'GTC', ''),
                             ('cancel', 3),
                             ('place', 4, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')]
        assert s.working() == [STOP, (4, 'MKT', 'SELL', 100.0)], "the strategy's stop is left working"

    def test_the_reduction_half_of_a_position_crossing_sell(self, stack, rules):  # noqa: F811
        """SELL 150 against 140 in the account, 40 of them under the
        strategy's stop: the 100 that reduce are placed, the rest - which
        would open a short - is refused, and the strategy's stop stays."""
        s = _held(stack, rules)
        result = s.direct('SELL', 150)
        assert str(result.error).startswith('PARTIAL: reduction SUBMITTED; opening REJECTED')
        assert s.since() == [('place', 3, 'SELL', 100.0, 'MKT', None, 'DAY', 'global')]
        assert s.working() == [STOP, (3, 'MKT', 'SELL', 100.0)]


@pytest.mark.parametrize('rules', RULES)
class TestTheOtherExitsOfTheStrategysHolding:
    def test_its_time_exit(self, stack, rules):  # noqa: F811
        """Position management does not ask the decision: a holding bought
        with a one-bar limit is closed on its next bar."""
        s = _held(stack, rules, max_hold_bars=1)
        s.time_exit(bars_held=1)
        assert s.since() == THE_EXIT and s.working() == [EXIT]

    def test_the_operators_close_of_it_through_the_executor(self, stack, rules):  # noqa: F811
        s = _held(stack, rules)
        report = s.executor.operator_close(NAME, s.conid, 'the operator')
        assert (report['status'], report['order_ids']) == ('SUBMITTED', [3])
        assert s.since() == THE_EXIT and s.working() == [EXIT]

    def test_its_sell_while_the_entry_order_is_still_working(self, stack, rules):  # noqa: F811
        """That SELL goes straight to the close and never meets the decision."""
        s = _held(stack, rules, 'entry still working')
        s.deliver(Action.SELL)
        assert s.since() == [('cancel', 1), ('cancel', 2), ('place', 3, 'SELL', 15.0, 'MKT', None, 'DAY', NAME)]
        assert s.working() == [(3, 'MKT', 'SELL', 15.0)]

    def test_its_sell_with_the_kill_switch_set(self, stack, rules):  # noqa: F811
        s = _held(stack, rules)
        s.monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')
        s.deliver(Action.SELL)
        s.manage(2)
        assert s.since() == [] and s.working() == [STOP] and s.holding() == QUANTITY

    def test_its_stop_is_put_back_after_it_was_cancelled_by_hand(self, stack, rules):  # noqa: F811
        """The protective order of the holding is the executor's to keep
        whatever its mode: cancelled at the broker, it is placed again for the
        attributed quantity at the same trigger."""
        s = _held(stack, rules)
        assert s.api.cancel_order(2).is_success()
        s.manage(3)
        assert s.since() == [('cancel', 2), ('place', 3, 'SELL', 40.0, 'STP', 9.2, 'GTC', NAME)]
        assert s.working() == [(3, 'STP', 'SELL', 40.0)] and s.holding() == QUANTITY


@pytest.mark.parametrize('rules', RULES)
def test_its_sell_with_nothing_held(stack, rules):  # noqa: F811
    s = stack()
    s.service.write([s.service.entry(paper_only=True)])
    s.runtime._reconcile_sync()
    s.runtime.enable_strategy(NAME)
    s.strategy = s.runtime.get_strategy(NAME)
    s.generation = s.strategy.ctx.deployment_generation
    if rules == 'under live rules':
        s.executor.paper_trading = False
    s.deliver(Action.SELL)
    assert s.sent == [] and s.working() == [] and s.holding() is None


class TestTheSellOfAPaperOnlyStrategyOnPaper:
    """The control of the whole change: untouched."""

    def test_it_closes_its_holding(self, stack):  # noqa: F811
        s = _held(stack, 'on paper')
        s.deliver(Action.SELL)
        assert s.since() == THE_EXIT and s.working() == [EXIT]
        s.fill(3)
        assert s.holding() is None and s.working() == []
