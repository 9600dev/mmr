"""Stop repair that waits for a complete read from the trader SAYS so (BUG-168, the wait of stop repair).

``AutoExecutor._ensure_protective`` returns without a word while the trader's account-wide
order snapshot is incomplete, and plans no stop while its position read is. On an ordinary
day either lasts a moment. When the trader cannot complete its read at all, it lasts for
good and for every holding: no stop is placed or re-sized, and - until this unit -
strategy_service wrote nothing about it.

Now: once stop repair has had no complete read for
``AutoExecutor.STOP_REPAIR_WAIT_REPORT_S`` (a minute), ONE WARNING per holding says so,
names which read is incomplete and what the trader stated about it. A complete read ends
the wait; a later wait is said again; a wait shorter than the minute says nothing.

Held here against a REAL AutoExecutor over the model broker of
tests/executor_model_broker.py, and the rule itself against a bare executor. In every
case the orders at the broker are the ones that were there: the report sends, cancels,
files and retires nothing, and stop repair returns exactly where it did.

That the report changes nothing an exit does is tests/test_c41_exits_reach_the_broker.py.
"""
import copy
import logging

import pytest

from executor_model_broker import ALPHA, BRAVO
from test_executor_stop_coverage_report import said, the_position_read_turns_incomplete_behind_the_entry
from test_executor_unpriceable_stop import OTHER, OWNER, executor_under, listening, open_holding
from trader.strategy.auto_executor import AutoExecutor

MINUTE = AutoExecutor.STOP_REPAIR_WAIT_REPORT_S

ORDERS = ('order snapshot', 'orders_complete=False, executions_complete=False, positions_complete=False')
POSITIONS = ('position read', 'positions_complete=False')


def wait_line(strategy, conid, epoch, what=ORDERS):
    """The line, written out: whose stop repair, for how long, which read, what the trader stated."""
    read, stated = what
    return (f'auto-executor: stop repair for {strategy} conId {conid} has had no complete read from the trader '
            f"for more than {MINUTE:g}s: the trader's {read} is incomplete ({stated}); no protective stop is "
            f'placed or re-sized for holding {epoch} until a read is complete')


def waits(heard):
    return [line for level, line in said(heard) if 'stop repair for' in line]


def passes(harness, seconds, every=10):
    """Management passes ``every`` seconds apart, for ``seconds``."""
    for _ in range(int(seconds // every)):
        harness.clock.advance(every)
        harness.manage()


@pytest.mark.parametrize('fault, what', [('incomplete', ORDERS), ('positions_incomplete', POSITIONS)],
                         ids=['the order snapshot', 'the position read'])
def test_a_read_that_stays_incomplete_is_said_once_per_holding_after_a_minute_and_nothing_is_touched(fault, what):
    """As found: any number of passes, not one line at WARNING or above, the stops as they
    were. Now: nothing inside the minute, then one WARNING for each holding, and no more."""
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        holdings = [(OWNER, ALPHA, 140), (OTHER, ALPHA, 30), (OWNER, BRAVO, 20)]
        epochs = {(strategy, instrument.conid): open_holding(harness, strategy, instrument, quantity)['ownership_epoch']
                  for strategy, instrument, quantity in holdings}
        assert len(broker.protective_calls) == 3 and said(heard) == []
        orders, cancels = copy.deepcopy(broker.orders), list(broker.cancel_calls)

        broker.snapshot_fault = fault
        harness.manage()
        passes(harness, MINUTE - 10)
        assert said(heard) == [], 'said inside the minute'

        passes(harness, 20)
        told = sorted(wait_line(strategy, conid, epoch, what) for (strategy, conid), epoch in epochs.items())
        assert sorted(waits(heard)) == told
        assert all(level == logging.WARNING for level, _line in said(heard)) and len(said(heard)) == 3
        passes(harness, 5 * MINUTE)
        assert sorted(waits(heard)) == told and len(said(heard)) == 3, 'said again at a later pass'

        # Nothing is cancelled, placed or re-sized: every order is as it was.
        assert broker.orders == orders and broker.cancel_calls == cancels and len(broker.protective_calls) == 3
        assert harness.retirements == [] and broker.violations == []

        # The read completes: stop repair goes on as it always did, and nothing more is said.
        broker.snapshot_fault = None
        passes(harness, 2 * MINUTE)
        assert broker.orders == orders and len(said(heard)) == 3


def test_a_wait_shorter_than_the_minute_says_nothing_and_a_complete_read_ends_it():
    """Two waits of fifty seconds with one complete read between them: neither is a minute."""
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        open_holding(harness)
        for _ in range(2):
            broker.snapshot_fault = 'incomplete'
            harness.manage()
            passes(harness, MINUTE - 10)
            broker.snapshot_fault = None
            harness.clock.advance(1)
            harness.manage()
        assert said(heard) == [] and broker.cancel_calls == [] and len(broker.protective_calls) == 1


def test_a_later_wait_is_said_again():
    with executor_under('8') as (harness, heard):
        broker = harness.broker
        epoch = open_holding(harness)['ownership_epoch']
        for _ in range(2):
            broker.snapshot_fault = 'incomplete'
            harness.manage()
            passes(harness, MINUTE + 10)
            passes(harness, MINUTE)
            broker.snapshot_fault = None
            harness.clock.advance(1)
            harness.manage()
        assert waits(heard) == [wait_line(OWNER, ALPHA.conid, epoch)] * 2 and len(said(heard)) == 2


def test_a_holding_that_waits_for_its_first_stop_is_told_and_gets_the_stop_when_the_read_completes():
    """The wait that costs most: bought while the read is incomplete, the holding has NO stop
    until the read completes.

    Integration (batch 19), for fix unit D68 (owner decision 59): an entry is not sent on a
    position read that says it is incomplete, so the read turns incomplete behind the entry -
    where its proposal is made, before its fill and before the stop is planned - and no
    longer before the buy. A re-staging; every assertion is as it was."""
    with executor_under('8') as (harness, heard):
        broker, conid = harness.broker, ALPHA.conid
        the_position_read_turns_incomplete_behind_the_entry(broker)
        harness.buy(OWNER, conid, 140)
        harness.manage()
        passes(harness, MINUTE + 10)
        held = harness.holding(OWNER, conid)
        assert held['quantity'] == 140 and broker.working_stops(OWNER, conid) == []
        assert waits(heard) == [wait_line(OWNER, conid, held['ownership_epoch'], POSITIONS)]

        broker.snapshot_fault = None
        harness.clock.advance(1)
        harness.manage()

        stop, = broker.working_stops(OWNER, conid)
        assert (stop['totalQuantity'], stop['auxPrice']) == (140, 92.0)
        assert len(waits(heard)) == 1 and broker.violations == []


def test_the_wait_is_counted_from_the_read_made_after_the_old_stop_was_cancelled():
    """The second read of a pass: the stop is being re-sized (140 -> 280), the old stop has
    been cancelled, and the read made before the new one is planned is incomplete. The
    holding has no stop from that moment, and the minute is counted from it - not from the
    next pass."""
    with executor_under('8') as (harness, heard):
        broker, conid = harness.broker, ALPHA.conid
        open_holding(harness, pyramid_max_adds=1)
        first, = broker.working_stops(OWNER, conid)
        blocking = harness.executor._closes_blocking_protection

        def the_read_after_the_cancel_is_incomplete(strategy, conid):
            # Asked at the top of a pass and again just before the read that follows the cancel.
            if broker.cancel_calls:
                harness.executor._snapshot_cache = None
                broker.snapshot_fault = 'incomplete'
            return blocking(strategy, conid)

        harness.executor._closes_blocking_protection = the_read_after_the_cancel_is_incomplete
        harness.clock.advance(5)
        harness.buy(OWNER, conid, 140, pyramid_max_adds=1)     # the add: stop repair cancels 501 for a stop of 280
        epoch = harness.holding(OWNER, conid)['ownership_epoch']
        assert broker.cancel_calls == [first['orderId']] and broker.working_stops(OWNER, conid) == []
        assert broker.snapshot_fault == 'incomplete' and said(heard) == []

        harness.clock.advance(MINUTE + 1)
        harness.manage()                                        # the first pass after it, a minute later
        assert waits(heard) == [wait_line(OWNER, conid, epoch)]
        assert broker.working_stops(OWNER, conid) == [] and len(broker.protective_calls) == 1

        harness.executor._closes_blocking_protection = blocking
        broker.snapshot_fault = None
        harness.clock.advance(1)
        harness.manage()
        whole, = broker.working_stops(OWNER, conid)
        assert (whole['totalQuantity'], whole['auxPrice']) == (280, 92.0) and len(waits(heard)) == 1


# ---------------------------------------------------------------------------
# The rule itself, asked of a bare executor.
# ---------------------------------------------------------------------------

HOLDING = {'quantity': 140.0, 'ownership_epoch': 'one-holding'}
COMPLETE = {'complete': True, 'positions_complete': True, 'orders': [], 'positions': []}


class Clock:
    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now


@pytest.fixture
def bare(monkeypatch):
    from trader.strategy import auto_executor as module
    clock = Clock()
    monkeypatch.setattr(module, 'time', clock)
    executor = AutoExecutor.__new__(AutoExecutor)
    with listening() as heard:
        yield executor, heard, clock


@pytest.mark.parametrize('read, what', [
    ({'complete': False}, ('order snapshot', 'the trader names no part')),
    ({'orders': []}, ('order snapshot', 'the trader names no part')),
    ({'complete': False, 'orders_complete': True, 'executions_complete': False, 'positions_complete': True},
     ('order snapshot', 'executions_complete=False')),
    ({'complete': True, 'positions_complete': False, 'account_confirmed': False},
     ('position read', 'positions_complete=False, account_confirmed=False')),
], ids=['incomplete', 'does not say it is complete', 'the executions are missing', 'the account is not confirmed'])
def test_which_read_is_incomplete_and_what_the_trader_stated(bare, read, what):
    executor, heard, clock = bare
    executor._note_stop_repair_read(OWNER, ALPHA.conid, HOLDING, read)
    clock.now += MINUTE - 0.5
    executor._note_stop_repair_read(OWNER, ALPHA.conid, HOLDING, read)
    assert heard.loud() == []
    clock.now += 0.5
    for _ in range(3):
        executor._note_stop_repair_read(OWNER, ALPHA.conid, HOLDING, read)
        clock.now += MINUTE
    assert heard.loud() == [wait_line(OWNER, ALPHA.conid, 'one-holding', what)]


@pytest.mark.parametrize('read', [COMPLETE, {'complete': True, 'orders': []}],
                         ids=['complete', 'an adapter that states no position read'])
def test_a_complete_read_is_never_a_wait(bare, read):
    executor, heard, clock = bare
    for _ in range(4):
        executor._note_stop_repair_read(OWNER, ALPHA.conid, HOLDING, read)
        clock.now += MINUTE
    assert heard.loud() == []


def test_each_holding_has_its_own_wait(bare):
    executor, heard, clock = bare
    executor._note_stop_repair_read(OWNER, ALPHA.conid, HOLDING, {'complete': False})
    clock.now += MINUTE
    executor._note_stop_repair_read(OTHER, ALPHA.conid, HOLDING, {'complete': False})   # its first incomplete read
    executor._note_stop_repair_read(OWNER, BRAVO.conid, HOLDING, COMPLETE)
    executor._note_stop_repair_read(OWNER, ALPHA.conid, HOLDING, {'complete': False})
    assert heard.loud() == [wait_line(OWNER, ALPHA.conid, 'one-holding', ('order snapshot', 'the trader names no part'))]


@pytest.mark.parametrize('read', [None, 7, {'complete': False, 'positions_complete': object()}])
def test_whatever_goes_wrong_in_the_report_raises_nothing(bare, monkeypatch, read):
    """The report runs inside stop repair: it must not end the pass."""
    executor, heard, clock = bare
    monkeypatch.setattr(clock, 'monotonic', lambda: 1 / 0)
    executor._note_stop_repair_read(OWNER, ALPHA.conid, HOLDING, read)
    executor._note_stop_repair_read(OWNER, ALPHA.conid, None, {'complete': False})
    assert heard.loud() == []
