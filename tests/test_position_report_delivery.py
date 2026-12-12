"""The BUG-79 statements can expire: a reaction on the event loop is seen.

``tests/invariants/test_external_position_change_machine.py`` states, as four
strict xfails, that working exits follow a position that shrinks with no order
of ours (BUG-79; who re-checks them, and when, is the owner's decision 18). A
strict xfail is a promise: on the day the defect is gone the mark fails, and
somebody removes it.

For the likeliest shape of the fix that promise was not kept. The Trader's
position handler is a plain function that production calls INSIDE the event
loop (it is the observer of the positions stream, fed by ib_async's
positionEvent). A re-check of the working exits belongs under the account's
order lock, so it cannot be done in the handler: it has to be scheduled from
it on the running loop. The statements used to hand the report to the handler
from plain code, with no loop running, and turn the loop five times
afterwards. A fix of that shape found no loop to schedule on; with it in
place 140 shares were still "working" after the report, and all four
statements stayed expected failures.

The statements cannot show that they are able to pass while the defect is
there. So here they are CALLED, exactly as they stand, over Traders that have
been given a reaction of that shape - put around the production handler of
each Trader the statements build; nothing under ``trader/`` is touched:

  * each of the four passes, however the reaction gets onto the loop and
    however long it takes there (a task at once, a callback that starts the
    task, a task that waits its turn, reads in a worker thread and takes
    50 ms, which five turns of the loop do not last);
  * a reaction that is NOT a fix - it withdraws every working exit whenever a
    position is reported - is caught by the machine of that file which passes
    today (its rule: a report that changes nothing changes nothing);
  * a handler that raises on the loop fails the statement that delivered to
    it; the loop does not swallow it;
  * a reaction that never finishes is an error, not a result read half-way.

These are tests of the statements' machinery, not of the system, which is why
they are not in ``tests/invariants``. They say nothing about what the fix
should be. When BUG-79 is fixed and the four marks are removed, the first
group repeats what the statements then say themselves and can go.
"""
import asyncio
import sys
from pathlib import Path

import pytest
from hypothesis import Phase, settings
from hypothesis.stateful import run_state_machine_as_test

sys.path.insert(0, str(Path(__file__).parent / 'invariants'))       # the statements live in the spec directory
import test_external_position_change_machine as statements  # noqa: E402

THE_MACHINE = statements.test_exits_never_exceed_the_position_whoever_changed_it
THE_NAMED_CASES = [
    statements.test_a_stop_for_140_shares_does_not_stay_working_after_100_are_called_away,
    statements.test_a_buy_stop_over_three_written_puts_does_not_stay_working_after_two_are_assigned,
    statements.test_no_stop_stays_working_over_an_option_that_expired,
]

# How a reaction gets its re-check onto the loop, and how long that takes there.
AT_ONCE, SOON, SLOW = 'a task at once', 'a callback that starts the task', 'a task that takes 50 ms'


class _Seen:
    """What the reactions installed for one test met."""

    def __init__(self):
        self.over = []              # (working, held) of every report that arrived with more working than held


def _exits_over(trader, contract, held):
    """The working exits of ``contract`` if they sum to more than the signed
    position ``held``; otherwise none."""
    over = []
    for side in ('SELL', 'BUY'):
        if (side == 'SELL' and held < 0) or (side == 'BUY' and held > 0):
            continue                                    # an order on the position's own side is not an exit
        working = statements._working_exits(trader, contract, side)
        if sum(float(trade.orderStatus.remaining) for trade in working) > abs(held) + 1e-9:
            over.extend(working)
    return over


def _reacts_on_the_loop(trader, seen, how=AT_ONCE, withdraws_whatever_is_reported=False):
    """Give this ONE Trader a reaction to a position report. The production
    handler receives the report as before. Then, if a loop is running, a
    re-check is scheduled on it: it waits its turn behind a lock, reads the
    broker's positions again in a worker thread (where the order path does its
    blocking reads), and withdraws the working exits of the contract when they
    sum to more than is held."""
    production_handler = trader._Trader__update_positions
    one_at_a_time = asyncio.Lock()

    async def recheck(report):
        async with one_at_a_time:
            if how == SLOW:
                await asyncio.sleep(0.05)
            positions = await asyncio.to_thread(trader.get_positions)
            held = sum(float(position.position) for position in positions
                       if position.contract.conId == report.contract.conId)
            exits = (list(trader.working_trades(report.contract)) if withdraws_whatever_is_reported
                     else _exits_over(trader, report.contract, held))
            for trade in exits:
                trader.client.ib.cancelOrder(trade.order)

    def handler(report):
        over = _exits_over(trader, report.contract, float(report.position))
        if over:
            seen.over.append((sum(float(trade.orderStatus.remaining) for trade in over), float(report.position)))
        production_handler(report)
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return                                      # no loop here: there is nothing to schedule a re-check on
        if how == SOON:
            loop.call_soon(lambda: loop.create_task(recheck(report)))
        else:
            loop.create_task(recheck(report))

    trader._Trader__update_positions = handler


@pytest.fixture
def traders_react(monkeypatch):
    """``traders_react(...)``: from here on every Trader the statements build
    reacts to position reports. Returns what the reactions meet."""
    def install(**shape):
        seen = _Seen()
        build = statements.coordinated_trader

        def a_trader_that_reacts(*args, **kwargs):
            trader = build(*args, **kwargs)
            _reacts_on_the_loop(trader, seen, **shape)
            return trader

        monkeypatch.setattr(statements, 'coordinated_trader', a_trader_that_reacts)
        return seen
    return install


# --------------------------------------------------------------------------
# With a reaction on the loop, the four statements pass
# --------------------------------------------------------------------------

def test_the_machine_statement_passes_over_traders_that_react_on_the_event_loop(traders_react):
    seen = traders_react()
    THE_MACHINE()
    # The case: reports did arrive with more working than was held (read before anything reacts, so it
    # stays true when the Trader re-checks by itself). Today only the reaction can have withdrawn them.
    assert seen.over


@pytest.mark.parametrize('how', [AT_ONCE, SOON, SLOW])
@pytest.mark.parametrize('statement', THE_NAMED_CASES, ids=[statement.__name__ for statement in THE_NAMED_CASES])
def test_each_named_statement_passes_over_a_trader_that_reacts_on_the_event_loop(statement, how, traders_react,
                                                                                 tmp_path):
    seen = traders_react(how=how)
    statement(tmp_path)
    assert len(seen.over) == 1          # the case: its one report arrived with more working than was held


# --------------------------------------------------------------------------
# What is not a fix is not taken for one
# --------------------------------------------------------------------------

def test_a_reaction_that_withdraws_on_every_report_is_caught_by_the_machine_that_passes_today(traders_react):
    """The spec file says: "Whatever re-checks exits must not withdraw
    protection every time IB re-sends a position". That rule's reports are
    delivered on the loop too. The machine is the one of
    ``test_exits_never_exceed_the_position_while_only_our_own_orders_move_it``,
    run without shrinking - every failing life fails for this one reason."""
    traders_react(withdraws_whatever_is_reported=True)
    with pytest.raises(AssertionError, match='a position report that changed nothing withdrew'):
        run_state_machine_as_test(statements.OurOrdersOnly,
                                  settings=settings(statements._MACHINE, phases=(Phase.generate,)))


def test_a_handler_that_raises_on_the_loop_fails_the_statement_that_delivered_to_it(monkeypatch, tmp_path):
    """Inside a loop callback an exception goes to the loop's handler, which
    logs it and carries on. Delivered that way a broken position handler
    would read as "nothing reacted" - an expected failure for the wrong
    reason, or a pass."""
    build = statements.coordinated_trader

    def a_trader_with_a_broken_handler(*args, **kwargs):
        trader = build(*args, **kwargs)

        def handler(report):
            asyncio.get_running_loop()                  # (itself a RuntimeError when no loop is running)
            raise LookupError('the position handler is broken')

        trader._Trader__update_positions = handler
        return trader

    monkeypatch.setattr(statements, 'coordinated_trader', a_trader_with_a_broken_handler)
    with pytest.raises(LookupError, match='the position handler is broken'):
        THE_NAMED_CASES[0](tmp_path)


def test_a_reaction_that_never_finishes_is_an_error_not_a_result(monkeypatch, tmp_path):
    """The loop is run for a reaction until it is over, up to a budget. A
    re-check that is still running when the budget is spent has not decided
    anything yet: what is working at that moment is not what the statement is
    about, so the statement does not read it."""
    build = statements.coordinated_trader
    never = asyncio.Event()
    rechecks = []

    def a_trader_whose_recheck_hangs(*args, **kwargs):
        trader = build(*args, **kwargs)
        production_handler = trader._Trader__update_positions

        def handler(report):
            production_handler(report)
            rechecks.append(asyncio.get_running_loop().create_task(never.wait()))

        trader._Trader__update_positions = handler
        return trader

    monkeypatch.setattr(statements, 'coordinated_trader', a_trader_whose_recheck_hangs)
    monkeypatch.setattr(statements, '_REACTION_BUDGET_S', 0.2)
    try:
        with pytest.raises(TimeoutError, match='what a position report started was still running after 0.2 s'):
            THE_NAMED_CASES[0](tmp_path)
        assert len(rechecks) == 1 and not rechecks[0].done()
    finally:
        never.set()                                     # let it end: the loop is shared with every other test
        if rechecks:
            statements.run(asyncio.wait(rechecks))
