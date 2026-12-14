"""The gate's order-history reads leave the event loop, under a deadline (owner decision 16a, D43, BUG-68).

``RiskGate.evaluate`` reads the event store twice for an opening order - the
last hour's submissions (the order rate) and, when a turnover cap is on and
applies, the day's submissions and fills. On trader_service's event loop,
inside the account order lock, those reads stopped the whole service for as
long as another process held the trading database (the store retries for
55-110 s): no exit placed, no fill processed, no pulse written.

The owner's answer: "history reads under a 2 s deadline (an open refused if
missed)". What is built, as four rules, each held below:

1. On both order paths the two reads run in ONE dedicated worker thread, each
   under ``RiskGate.HISTORY_READ_DEADLINE_S`` (2 s). They stay lazy.
2. A read that fails, or is not back in time, does not approve: the gate
   answers not approved with the check that needed it (``order_rate`` or
   ``daily_turnover``) as ``unevaluable:order-history``.
3. An approval rests on a history read for THIS order: nothing a previous
   order read is reused, however long an outage lasts.
4. An exit never reaches the gate, so it waits for none of this.

What is NOT here: ``RiskGate.evaluate`` asked to read the store ITSELF (with
no ``history`` handed to it, which no order path does any more) still lets a
failed read through as an exception -
``tests/test_gate_decision_characterization.py`` requires it to,
and the strict xfail in ``tests/invariants/test_unreadable_order_history.py``
(``test_the_gate_answers_with_an_unevaluable_check``) waits for that. The
statements of that file and of ``tests/test_no_storage_on_event_loop.py``
about what must never be SENT stand in front of this change and were not
touched; the exits are ``tests/test_exits_while_the_order_history_cannot_be_read.py``.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import itertools
import sqlite3
import threading

import duckdb
import pytest

from order_lock_harness import LONG, SHORT, UNHELD, book_trader, close_trader, named, run_on_virtual_clock
from trader.data.event_store import EventType, TradingEvent
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.trading.gate_decision import (HISTORY_UNREADABLE, ORDER_HISTORY_UNREADABLE, GateInputs, TurnoverHistory,
                                          gate_decision, history_was_read)
from trader.trading.risk_gate import OrderHistory, RiskGate, RiskLimits
from trader.trading.strategy import Signal

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}
PATHS = ['direct path', 'approve path']
UNREADABLE = ORDER_HISTORY_UNREADABLE

CAP = RiskLimits(max_daily_open_notional=5_000_000.0)
NO_CAP = RiskLimits()


def test_the_deadline_is_the_two_seconds_of_the_owners_answer():
    assert RiskGate.HISTORY_READ_DEADLINE_S == 2.0
    assert UNREADABLE == 'unevaluable:order-history'


# =========================================================================== the kernel
#
# A history has four states: not asked for yet (None), asked for and unreadable, read and within the
# limit, read and past it. The table is every state of the two histories the decision is handed.

def _inputs(count, turnover, sec_type='STK'):
    return GateInputs(open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True, portfolio_value=250_000.0,
                      portfolio_value_evaluable=True, position_value=4_000.0, position_value_evaluable=True,
                      sec_type=sec_type, aggregate_position_value=None, recent_order_count=count, turnover=turnover)


_SPENT = TurnoverHistory(source_name='orb', spent=10_000.0, spent_by_source=10_000.0, unvaluable=0)
_UNVALUED = TurnoverHistory(source_name='', spent=10_000.0, spent_by_source=0.0, unvaluable=1)
_SPENT_UP = TurnoverHistory(source_name='orb', spent=4_999_000.0, spent_by_source=0.0, unvaluable=0)

#: (limits, count, turnover, security type) -> (approved, the order-rate record, the turnover record)
_TABLE = [
    # the order rate, with no turnover cap: the day's history is never looked at
    (NO_CAP, None, None, 'STK', False, 'unevaluable:order-history-not-read', None),
    (NO_CAP, HISTORY_UNREADABLE, None, 'STK', False, UNREADABLE, None),
    (NO_CAP, 0, None, 'STK', True, 'pass', None),
    (NO_CAP, 19, None, 'STK', True, 'pass', None),
    (NO_CAP, 20, None, 'STK', False, 'fail', None),
    (NO_CAP, 0, HISTORY_UNREADABLE, 'STK', True, 'pass', None),             # no cap: nothing rests on the day
    # an unreadable hour stops the decision: the day is not judged at all
    (CAP, HISTORY_UNREADABLE, _SPENT, 'STK', False, UNREADABLE, None),
    (CAP, HISTORY_UNREADABLE, HISTORY_UNREADABLE, 'STK', False, UNREADABLE, None),
    (CAP, None, HISTORY_UNREADABLE, 'STK', False, 'unevaluable:order-history-not-read', None),
    # a cap is on and applies: the day in each of its states
    (CAP, 0, None, 'STK', False, 'pass', 'unevaluable:turnover-history-not-read'),
    (CAP, 0, HISTORY_UNREADABLE, 'STK', False, 'pass', UNREADABLE),
    (CAP, 0, _SPENT, 'STK', True, 'pass', 'pass'),
    (CAP, 0, _UNVALUED, 'STK', False, 'pass', 'unevaluable:turnover-history'),
    (CAP, 0, _SPENT_UP, 'STK', False, 'pass', 'fail'),
    # a currency conversion is exempt from the cap, and so from the day's history - not from the hour's
    (CAP, 0, HISTORY_UNREADABLE, 'CASH', True, 'pass', None),
    (CAP, HISTORY_UNREADABLE, None, 'CASH', False, UNREADABLE, None),
]


@pytest.mark.parametrize('limits, count, turnover, sec_type, approved, rate, day', _TABLE)
def test_the_decision_for_every_state_of_the_two_histories(limits, count, turnover, sec_type, approved, rate, day):
    result = gate_decision(limits, _inputs(count, turnover, sec_type))
    assert (result.approved, result.checks.get('order_rate'), result.checks.get('daily_turnover')) == (
        approved, rate, day)
    assert bool(result.reason) is not approved
    if UNREADABLE in (rate, day):
        assert 'could not be read' in result.reason and 'fail-closed' in result.reason


def test_an_unread_history_never_approves():
    """Over every combination of the states above, with a cap and without, for a
    stock and for a currency conversion: an approval is one whose histories were
    read - and an hour that could not be read approves nothing at all."""
    counts = [None, HISTORY_UNREADABLE, 0, 19, 20]
    days = [None, HISTORY_UNREADABLE, _SPENT, _UNVALUED, _SPENT_UP]
    approvals = 0
    for limits, count, day, sec_type in itertools.product([NO_CAP, CAP], counts, days, ['STK', 'CASH']):
        inputs = _inputs(count, day, sec_type)
        result = gate_decision(limits, inputs)
        if result.approved:
            approvals += 1
            assert history_was_read(limits, inputs), (limits, count, day, sec_type)
            assert count not in (None, HISTORY_UNREADABLE)
        if count is HISTORY_UNREADABLE:
            assert not result.approved and result.checks['order_rate'] == UNREADABLE
        if day is HISTORY_UNREADABLE and limits is CAP and sec_type == 'STK':
            assert not result.approved
    assert approvals, 'the grid produced no approval: nothing was shown'


# =========================================================================== the gate, on an event loop

_FAILURES = {
    'duckdb lock held by another process': lambda: duckdb.IOException(
        'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)'),
    'duckdb error': lambda: duckdb.Error('Catalog Error: Table with name events does not exist!'),
    'sqlite busy': lambda: sqlite3.OperationalError('database is locked'),
    'deadline': lambda: TimeoutError('order history was not read within its deadline'),
    'disk': lambda: OSError(5, 'Input/output error'),
    'store closed': lambda: RuntimeError('event store is unavailable'),
    'corrupt row': lambda: ValueError('could not decode an event row'),
    'missing column': lambda: KeyError('metadata'),
}


class _Store:
    """The event store as the gate reads it. Reads numbered ``fails_from`` and
    later fail; every read notes the thread it was made on."""

    def __init__(self, events=(), fails_from=0, failure=None):
        self.events = list(events)
        self.fails_from, self.failure = fails_from, failure
        self.reads = 0
        self.threads = []

    def append(self, event):
        self.events.append(event)

    def query_since(self, since, event_type=None):
        self.reads += 1
        self.threads.append(threading.current_thread())
        if self.fails_from and self.reads >= self.fails_from:
            raise self.failure()
        return [e for e in self.events
                if e.timestamp >= since and (event_type is None or e.event_type == event_type)]


def _signal(source='orb'):
    return Signal(source_name=source, action=Action.BUY, probability=1.0, risk=0.0)


def _submitted(order_id, source='orb', notional=4_050.0):
    return TradingEvent(EventType.ORDER_SUBMITTED, dt.datetime.now() - dt.timedelta(minutes=5), source,
                        conid=300, action='BUY', quantity=40, price=101.25, order_id=order_id,
                        metadata={'notional': notional, 'notional_evaluable': True})


_ORDER = dict(open_order_count=2, daily_pnl=-150.0, portfolio_value=250_000.0, position_value=4_004.0)


def _verdict(result):
    return result.approved, result.reason, dict(result.checks)


@pytest.mark.asyncio
@pytest.mark.parametrize('how', sorted(_FAILURES))
@pytest.mark.parametrize('nth, check', [(1, 'order_rate'), (2, 'daily_turnover'), (3, 'daily_turnover')],
                         ids=['the order rate', 'the submissions of the day', 'the fills of the day'])
async def test_a_read_that_fails_is_answered_with_the_unevaluable_check_of_the_limit_that_needed_it(nth, check, how):
    """Rule 2, for a read that fails - whichever of the three it is, however
    it fails. The gate answers; nothing is raised at the order path."""
    store = _Store([_submitted(7)], fails_from=nth, failure=_FAILURES[how])
    result = await RiskGate(CAP, store).evaluate_off_loop(_signal(), **_ORDER)
    assert store.reads == nth, 'the read that fails was never made: nothing is shown'
    assert not result.approved
    assert result.checks[check] == UNREADABLE, result.checks
    assert list(result.checks)[-1] == check, 'the decision went on past the check whose history was unreadable'
    assert 'could not be read' in result.reason


@pytest.mark.asyncio
@pytest.mark.parametrize('limits', [NO_CAP, CAP, RiskLimits(max_signals_per_hour=1),
                                    RiskLimits(max_daily_open_notional=5_000.0)],
                         ids=['no cap', 'a cap', 'one an hour', 'a cap that is spent'])
@pytest.mark.parametrize('order', [_ORDER, {**_ORDER, 'sec_type': 'CASH'}, {**_ORDER, 'open_order_count': 99},
                                   {**_ORDER, 'daily_pnl_evaluable': False}, {**_ORDER, 'position_value': 90_000.0}],
                         ids=['a stock', 'a currency conversion', 'too many open orders', 'no daily PnL',
                              'too large'])
async def test_on_a_history_that_can_be_read_the_verdict_and_the_reads_are_those_of_evaluate(limits, order):
    """The same decision on the same inputs: verdict, reason, record - and
    the same reads, in the same number (the laziness of rule 1)."""
    events = [_submitted(7)]
    on_the_loop, off_it = _Store(events), _Store(events)
    expected = RiskGate(limits, on_the_loop).evaluate(_signal(), **order)
    result = await RiskGate(limits, off_it).evaluate_off_loop(_signal(), **order)
    assert _verdict(result) == _verdict(expected)
    assert off_it.reads == on_the_loop.reads


@pytest.mark.asyncio
async def test_the_reads_stay_lazy():
    """Rule 1: the hour is read only once the account checks pass, the day
    only when a cap is on and applies."""
    async def reads(limits, **order):
        store = _Store([_submitted(7)])
        await RiskGate(limits, store).evaluate_off_loop(_signal(), **{**_ORDER, **order})
        return store.reads

    assert await reads(CAP, open_order_count=99) == 0
    assert await reads(CAP, daily_pnl_evaluable=False) == 0
    assert await reads(CAP, position_value=90_000.0) == 0
    assert await reads(NO_CAP) == 1
    assert await reads(RiskLimits(max_signals_per_hour=1, max_daily_open_notional=5_000_000.0)) == 1
    assert await reads(CAP, sec_type='CASH') == 1
    assert await reads(CAP) == 3


@pytest.mark.asyncio
async def test_every_read_is_made_in_the_gates_one_worker_thread_and_never_on_the_loop():
    """Rule 1: one dedicated thread - for both reads of an order and for
    every order of the gate's life."""
    store = _Store([_submitted(7)])
    gate = RiskGate(CAP, store)
    for _ in range(5):
        assert (await gate.evaluate_off_loop(_signal(), **_ORDER)).approved
    assert store.reads == 15
    assert threading.current_thread() not in store.threads, 'a history read ran on the event-loop thread'
    assert len(set(store.threads)) == 1, f'the reads were made in {len(set(store.threads))} threads'
    assert store.threads[0].name.startswith('risk-gate-history')


@pytest.mark.asyncio
@pytest.mark.parametrize('limits, per_order', [(NO_CAP, 1), (CAP, 3)], ids=['the order rate', 'the turnover cap'])
async def test_no_order_is_approved_on_what_was_read_for_an_order_before_it(limits, per_order):
    """Rule 3. A gate that has approved - and so has read - is asked twenty
    more times while its store cannot be read: not one approval, and a read
    was attempted for each of the twenty."""
    store = _Store([_submitted(7)])
    gate = RiskGate(limits, store)
    assert (await gate.evaluate_off_loop(_signal(), **_ORDER)).approved
    assert store.reads == per_order
    store.fails_from, store.failure = store.reads + 1, _FAILURES['duckdb lock held by another process']
    for number in range(1, 21):
        result = await gate.evaluate_off_loop(_signal(), **_ORDER)
        assert not result.approved, f'order {number} of the outage was approved: {result.checks}'
        assert result.checks['order_rate'] == UNREADABLE
        assert store.reads == per_order + number, f'no read was made for order {number} of the outage'
    # ... and it is the history, not the gate, that was out: the store answers again and so does the gate
    store.fails_from = 0
    assert (await gate.evaluate_off_loop(_signal(), **_ORDER)).approved


@pytest.mark.asyncio
async def test_a_submission_made_since_the_last_order_counts_against_this_one():
    """Rule 3 from the other side: with one an hour allowed, the order after a
    recorded submission is refused on the count read for IT."""
    store = _Store([])
    gate = RiskGate(RiskLimits(max_signals_per_hour=1), store)
    assert (await gate.evaluate_off_loop(_signal(), **_ORDER)).approved
    store.append(_submitted(8))
    result = await gate.evaluate_off_loop(_signal(), **_ORDER)
    assert not result.approved and result.checks['order_rate'] == 'fail'


def test_evaluate_handed_a_history_does_not_touch_the_store_and_refuses_what_it_was_not_handed():
    """``evaluate(history=...)`` is how the off-loop reads reach the decision:
    the store is not read on the calling thread, a history that is missing
    was not read, and one that is unreadable says so."""
    store = _Store([_submitted(7)])
    gate = RiskGate(CAP, store)
    read = OrderHistory(recent_order_count=1, turnover=_SPENT)
    assert gate.evaluate(_signal(), **_ORDER, history=read).approved
    nothing = gate.evaluate(_signal(), **_ORDER, history=OrderHistory())
    assert not nothing.approved and nothing.checks['order_rate'] == 'unevaluable:order-history-not-read'
    half = gate.evaluate(_signal(), **_ORDER, history=OrderHistory(recent_order_count=1))
    assert not half.approved and half.checks['daily_turnover'] == 'unevaluable:turnover-history-not-read'
    out = gate.evaluate(_signal(), **_ORDER, history=OrderHistory(recent_order_count=HISTORY_UNREADABLE))
    assert not out.approved and out.checks['order_rate'] == UNREADABLE
    assert store.reads == 0


# =========================================================================== through the real Trader, on a virtual clock

#: which read of the gate's a query is, by what it asks the store for
_KINDS = {
    'the order rate': lambda since, event_type: event_type == 'ORDER_SUBMITTED' and since.time() != dt.time.min,
    'the submissions of the day': lambda since, event_type: (
        event_type == 'ORDER_SUBMITTED' and since.time() == dt.time.min),
    'the fills of the day': lambda since, event_type: event_type == 'ORDER_FILLED',
}


class _Held:
    """The gate's order history while another process holds the database: every
    read of the ``kinds`` takes ``takes`` seconds on the loop's clock - on
    whichever thread it is made - and then answers."""

    def __init__(self, inner, loop, takes, kinds=tuple(_KINDS)):
        self.inner, self.loop, self.takes, self.kinds = inner, loop, takes, kinds
        self.lasts = True
        self.reads = 0
        self.threads = set()

    def append(self, event):
        self.inner.append(event)

    def query_since(self, since, event_type=None):
        self.reads += 1
        self.threads.add(threading.current_thread())
        kind = getattr(event_type, 'value', event_type)
        if self.lasts and any(_KINDS[name](since, kind) for name in self.kinds):
            self.loop.takes(self.takes)
        return self.inner.query_since(since, event_type)


def _order(trader, path, contract, action, quantity):
    if path == 'direct path':
        return TraderServiceApi(trader).place_order_simple(contract, action, None, quantity, None, market_order=True)
    return trader.place_expressive_order(contract, action, quantity, {'order_type': 'MARKET'})


def _held_trader(tmp_path, loop, takes, kinds=tuple(_KINDS)):
    trader = book_trader(BOOK, journal_dir=tmp_path)
    trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0      # all three reads are made
    trader.risk_gate.limits.max_signals_per_hour = 1_000
    held = _Held(trader.risk_gate.event_store, loop, takes, kinds)
    trader.risk_gate.event_store = held
    return trader, held


def _opened(trader):
    return [(action, quantity, when) for action, quantity, conid, when in trader.sent if conid == UNHELD.conId]


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('kind', list(_KINDS))
def test_a_read_that_takes_one_point_nine_seconds_approves_on_what_it_read(tmp_path, path, kind):
    async def main(loop):
        trader, held = _held_trader(tmp_path, loop, 1.9, kinds=(kind,))
        try:
            placed = await named('open', _order(trader, path, UNHELD, 'BUY', 40))
            assert placed.is_success(), placed.error
            assert _opened(trader) == [('BUY', 40.0, 1.9)]
            assert held.reads == 3
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', PATHS)
def test_each_of_the_two_reads_has_its_own_two_seconds(tmp_path, path):
    """The hour's submissions and the day's turnover are two reads: 1.9 s for
    the first and 1.9 s for the second is an order placed at 3.8 s."""
    async def main(loop):
        trader, _held = _held_trader(tmp_path, loop, 1.9, kinds=('the order rate', 'the fills of the day'))
        try:
            placed = await named('open', _order(trader, path, UNHELD, 'BUY', 40))
            assert placed.is_success(), placed.error
            assert _opened(trader) == [('BUY', 40.0, 3.8)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('kind', list(_KINDS))
@pytest.mark.parametrize('takes', [2.1, 3600.0], ids=['2.1 s', 'an hour'])
def test_a_read_that_is_not_back_in_two_seconds_refuses_the_open_at_two_seconds(tmp_path, path, kind, takes):
    """Rule 2, for a read that is late: the open is refused when the deadline
    expires - not when the read returns - nothing was sent, and the reply
    says so."""
    async def main(loop):
        trader, held = _held_trader(tmp_path, loop, takes, kinds=(kind,))
        try:
            refused = await named('open', _order(trader, path, UNHELD, 'BUY', 40))
            assert loop.time() == 2.0, f'the open was answered at {loop.time():g} s'
            assert not refused.is_success()
            assert 'could not be read' in refused.error, refused.error
            assert refused.not_submitted is True
            assert trader.lock.held_for('open') == 2.0
            await asyncio.sleep(takes)                  # ... and the read that was given up on returns
            assert _opened(trader) == [], 'the open was sent when its late history arrived'
            assert held.reads >= 1
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', PATHS)
def test_twenty_opens_of_one_outage_are_each_refused_and_an_exit_between_them_is_placed_at_once(tmp_path, path):
    """Rules 3 and 4 over an outage: the database is held and every read
    takes an hour. Twenty opening orders, one after the other, with a close
    of part of the long after the second and a cover of the short after the
    tenth. Not one open is sent; each is answered two seconds after it was
    asked for; each exit is at the broker in the instant it was asked for;
    and the gate has one thread in the store, not twenty."""
    async def main(loop):
        trader, held = _held_trader(tmp_path, loop, 3600.0)
        exits = {2: (LONG, 'SELL', 60), 10: (SHORT, 'BUY', 40)}
        asked_exit = {}
        try:
            for number in range(1, 21):
                asked = loop.time()
                refused = await named(f'open {number}', _order(trader, path, UNHELD, 'BUY', number))
                assert not refused.is_success(), f'open {number} of the outage was placed'
                assert loop.time() - asked == 2.0, f'open {number} was answered after {loop.time() - asked:g} s'
                if number in exits:
                    contract, action, quantity = exits[number]
                    asked_exit[contract.conId] = loop.time()
                    placed = await named(f'exit {number}', _order(trader, path, contract, action, quantity))
                    assert placed.is_success(), placed.error
            assert _opened(trader) == []
            assert [(a, q, c, when) for a, q, c, when in trader.sent] == [
                ('SELL', 60.0, LONG.conId, asked_exit[LONG.conId]), ('BUY', 40.0, SHORT.conId, asked_exit[SHORT.conId])]
            assert len(held.threads) == 1, f'{len(held.threads)} threads were sent into the held store'
            assert held.reads == 1, 'a read was handed to the worker while it was still in the one before'
            assert not any(thread is threading.main_thread() for thread in held.threads)
            # the hold ends, the read that was left in the worker returns: the next open is read for and placed
            held.lasts = False
            await asyncio.sleep(3600.0)
            placed = await named('open after the hold', _order(trader, path, UNHELD, 'BUY', 7))
            assert placed.is_success(), placed.error
            assert [(action, quantity) for action, quantity, _when in _opened(trader)] == [('BUY', 7.0)]
            assert held.reads == 4
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', PATHS)
def test_an_open_asked_for_while_the_worker_is_still_in_a_late_read_is_served_when_that_read_returns_in_time(
        tmp_path, path):
    """The worker takes one read at a time, and the next order's read waits
    for it inside its OWN deadline. Every read takes 2.5 s: the first open is
    refused at 2.0 s; the second, asked for then, waits half a second for the
    worker and is refused at 4.0 s with its own read still out (2.5 s later
    than 2.5 s). With reads of 0.9 s after the first, the same second open
    is served."""
    async def main(loop):
        trader, held = _held_trader(tmp_path, loop, 2.5, kinds=('the order rate',))
        try:
            first = await named('first', _order(trader, path, UNHELD, 'BUY', 5))
            assert not first.is_success() and loop.time() == 2.0
            second = await named('second', _order(trader, path, UNHELD, 'BUY', 6))
            assert not second.is_success() and loop.time() == 4.0
            assert held.reads == 2, 'the second order\'s read was never handed to the worker'
            await asyncio.sleep(10.0)
            held.takes = 2.5
            third = await named('third', _order(trader, path, UNHELD, 'BUY', 7))        # refused at +2.0
            assert not third.is_success()
            held.takes = 0.9
            asked = loop.time()
            fourth = await named('fourth', _order(trader, path, UNHELD, 'BUY', 8))
            # waited 0.5 s for the worker (the third's read), then its own read of 0.9 s
            assert fourth.is_success(), fourth.error
            assert [(action, quantity, when - asked) for action, quantity, when in _opened(trader)] == [
                ('BUY', 8.0, pytest.approx(1.4))]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', PATHS)
def test_an_exit_queued_behind_an_open_whose_history_is_held_is_at_the_broker_when_the_open_gives_up(tmp_path, path):
    """Rule 4, and what the deadline buys an exit: asked for while an opening
    order holds the order lock waiting for its history, it is at the broker
    two seconds later - not when the database is let go of, an hour later.
    (What the refusal of the open on the direct path writes while the
    database is held is the section at the end of this file.)"""
    async def main(loop):
        trader, _held = _held_trader(tmp_path, loop, 3600.0)
        try:
            opening = named('open', _order(trader, path, UNHELD, 'BUY', 40))
            await asyncio.sleep(0)                  # the open is first in the queue for the order lock
            closing = named('exit', _order(trader, path, SHORT, 'BUY', 40))
            closed = await closing
            assert closed.is_success(), closed.error
            assert not (await opening).is_success()
            assert trader.sent == [('BUY', 40.0, SHORT.conId, 2.0)]
            assert trader.lock.waited_for('exit') == 2.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', PATHS)
def test_an_exit_makes_no_history_read_and_starts_no_worker(tmp_path, path):
    """Rule 4: the exit path does not call the gate. A close of part of the
    long and a cover of the short, while every history read would take an
    hour: placed at once, no read, no worker."""
    async def main(loop):
        trader, held = _held_trader(tmp_path, loop, 3600.0)
        try:
            for contract, action, quantity in [(LONG, 'SELL', 60), (SHORT, 'BUY', 40)]:
                placed = await named(f'{action} {quantity}', _order(trader, path, contract, action, quantity))
                assert placed.is_success(), placed.error
            assert loop.time() == 0.0
            assert held.reads == 0 and held.threads == set()
            assert trader.risk_gate._history_worker_free is None
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# =========================================================================== the refusal's audit row, direct path
#
# The direct path (`mmr buy`) writes a RISK_GATE_REJECTED row for a refused opening before it answers:
# DuckDB in a worker thread, awaited with no deadline, inside the account order lock. For a refusal
# on an order history that could not be read it writes NONE. The read that was given up on is still
# in the store's retry, inside the connection's one in-process lock (DuckDBConnection.execute_atomic
# holds it around the whole retry): the row would wait for that read to be out of it and then retry
# for a budget of its own, and an exit queued behind the opening would wait TWO retry budgets where,
# before the reads had a deadline, it waited one (the read failed on the loop and its storage error
# left place_order before the row). Measured on a real file held by a second process, budget scaled
# to 1.2 s: the exit at the broker after 1.67 s before the unit, 3.00 s with the row, 0.43-0.64 s
# without it.

RETRY_BUDGET_S = 80.0          # the store retries for 55 to 110 s, then fails


class _OneLock:
    """The trading database held by another process for longer than the store
    retries, as ``DuckDBConnection`` serves it: every call - a read of the
    gate's, the append of a row - has the connection's one lock to itself,
    retries inside it for the whole budget and fails; a call made meanwhile
    waits for it first. While ``held`` is False every call answers at once."""

    def __init__(self, inner, loop):
        self.inner, self.loop = inner, loop
        self.held = True
        self.reads = 0
        self.rows_asked = []            # the event type of every row handed over, written or not
        self._free_at = 0.0
        self._book = threading.Lock()

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def _call(self):
        if not self.held:
            return
        with self._book:
            now = self.loop.time()
            out_at = max(now, self._free_at) + RETRY_BUDGET_S
            self._free_at = out_at
        self.loop.takes(out_at - now)
        raise duckdb.IOException(
            'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)')

    def append(self, event):
        self.rows_asked.append(event.event_type)
        self._call()
        self.inner.append(event)

    def query_since(self, since, event_type=None):
        self.reads += 1
        self._call()
        return self.inner.query_since(since, event_type)


def _one_lock_trader(tmp_path, loop):
    trader = book_trader(BOOK, journal_dir=tmp_path)
    store = _OneLock(trader.event_store, loop)
    trader.event_store = store                  # where the direct path writes a refusal's row ...
    trader.risk_gate.event_store = store        # ... and where the gate reads: the same lock
    return trader, store


@pytest.mark.parametrize('exit_path', PATHS)
def test_an_exit_behind_a_direct_open_is_at_the_broker_at_the_deadline_while_the_given_up_read_still_holds_the_store(
        tmp_path, exit_path):
    """`mmr buy` and, in the same instant, a cover of the short on either
    path, with the database held past the store's retry budget. The open is
    refused at 2.0 s and lets go of the order lock THEN: it does not go on to
    write a row into the store its read is still stuck in. The exit is at the
    broker at 2.0 s - with the row it was 160 s, twice what it was before the
    reads had a deadline."""
    async def main(loop):
        trader, store = _one_lock_trader(tmp_path, loop)
        try:
            opening = named('open', _order(trader, 'direct path', UNHELD, 'BUY', 40))
            await asyncio.sleep(0)                  # the open is first in the queue for the order lock
            closed = await named('exit', _order(trader, exit_path, SHORT, 'BUY', 40))
            assert closed.is_success(), closed.error
            assert trader.sent == [('BUY', 40.0, SHORT.conId, 2.0)]
            assert trader.lock.waited_for('exit') == 2.0
            refused = await opening
            assert not refused.is_success() and refused.not_submitted is True
            assert 'could not be read' in refused.error, refused.error
            assert trader.lock.held_for('open') == 2.0
            assert EventType.RISK_GATE_REJECTED not in store.rows_asked, (
                'the refusal went on to write its audit row into the store its history read is still stuck in')
            assert store.reads == 1
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_direct_open_refused_on_a_history_that_WAS_read_still_writes_its_row(tmp_path):
    """Only the refusal for an unreadable history writes no row. An open the
    gate refuses on what it read - here the order rate, at its limit - leaves
    its RISK_GATE_REJECTED row as before."""
    async def main(loop):
        trader, store = _one_lock_trader(tmp_path, loop)
        store.held = False
        trader.risk_gate.limits.max_signals_per_hour = 1
        try:
            first = await named('first', _order(trader, 'direct path', UNHELD, 'BUY', 5))
            assert first.is_success(), first.error
            second = await named('second', _order(trader, 'direct path', UNHELD, 'BUY', 6))
            assert not second.is_success()
            assert 'could not be read' not in second.error, second.error
            assert store.rows_asked.count(EventType.RISK_GATE_REJECTED) == 1
            row, = [event for event in store.inner.events if event.event_type == EventType.RISK_GATE_REJECTED]
            assert (row.conid, row.action, row.quantity) == (UNHELD.conId, 'BUY', 6.0)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_direct_open_whose_read_fails_at_once_is_refused_without_a_row_as_the_storage_error_left_without_one(
        tmp_path):
    """The database is not held; the gate's read fails at once (a store that
    cannot be read for another reason). Refused, nothing sent, and no row -
    which is what this state always wrote: the storage error used to leave
    before the row."""
    async def main(loop):
        trader, store = _one_lock_trader(tmp_path, loop)
        store.held = False

        def fails(since, event_type=None):
            store.reads += 1
            raise duckdb.IOException('IO Error: the order history cannot be read')

        store.query_since = fails
        try:
            refused = await named('open', _order(trader, 'direct path', UNHELD, 'BUY', 40))
            assert not refused.is_success() and refused.not_submitted is True
            assert 'could not be read' in refused.error, refused.error
            assert loop.time() == 0.0
            assert _opened(trader) == []
            assert EventType.RISK_GATE_REJECTED not in store.rows_asked
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
