"""The audit row of a refusal, and the order lock it is written under (G93).

When the direct order path refuses an opening order - the trading filter, the
risk gate, an unreadable concentration input, the approver tier - it writes a
``RISK_GATE_REJECTED`` event before it answers (``executioner.py:697, 746, 768,
811``), and when a close turns out to be stale at the chokepoint it writes the
same event before the close is SENT (``:521``). The write is DuckDB in a worker
thread, awaited with no deadline, inside the account order lock.

Two things about that row were unpinned:

* that it exists. No test named the event type and nothing in ``trader/`` reads
  it: never writing it passed 2,809 tests.
* what it costs. A row that takes 1.5 s longer passed them too, and a store
  held by another process holds every order of the account behind a refusal
  for the store's whole retry budget (55-110 s).

Plain tests: each of the five sites leaves exactly one row describing the order;
a refusal hands exactly one job to a worker thread; a refusal whose row cannot be
written still places nothing; a stale close whose row cannot be written is still
sent. Strict xfail (the owner's decision 20): a refusal, and the exit queued
behind it, are answered while the row is still being written.

What the plain tests say about the row's COST is structural, not a duration: the
jobs a refusal hands to worker threads are listed (and every await under the lock
is in the census of ``tests/test_placement_await_budget.py``), so a second job or
a new wait is noticed. An append that is merely SLOW inside the one job is not:
real time spent in a worker thread does not move the virtual clock, and no plain
test here times it. That statement is the strict xfails at the end, whose store
says how long it is held.
"""
import asyncio

import duckdb
import pytest

from order_lock_harness import (CALLS, FOREIGN, LONG, SHORT, UNHELD, book_trader, close_trader, named,
                                placements_over, run_on_virtual_clock)
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.trading_filter import TradingFilter

# long 100, short 40, three calls (multiplier 100); nothing in the US listing or the AUD one
BOOK = {LONG: 100, SHORT: -40, CALLS: 3, UNHELD: 0, FOREIGN: 0}
STORE_HELD_S = 60.0          # inside the store's own 55-110 s retry budget


def _refused_rows(trader):
    return [event for event in trader.event_store.events if event.event_type == EventType.RISK_GATE_REJECTED]


def _open(trader, contract=UNHELD, quantity=40):
    """`mmr buy OPEN --quantity 40 --market`: every share is new exposure."""
    return TraderServiceApi(trader).place_order_simple(contract, 'BUY', None, quantity, None, market_order=True)


#: (contract, quantity, what the order is worth in the account's currency at the last trade)
OPENS = [
    pytest.param(UNHELD, 40, 40 * 101.25, id='a US listing'),
    pytest.param(FOREIGN, 40, 40 * 46.15 * 0.65, id='an AUD listing at 0.65'),
    pytest.param(CALLS, 10, 10 * 1.25 * 100, id='ten more calls, multiplier 100'),
]


def _close(trader):
    return TraderServiceApi(trader).place_order_simple(LONG, 'SELL', None, 100, None, market_order=True)


async def _written(placement):
    """The placement's reply, once everything it started has ended.

    Whether the reply waits for the audit row is the owner's decision 20 (the
    strict xfails at the end): the statements about the ROW - that it exists,
    what it says, that it is the one job handed to a thread - are read when the
    row has been written, so they hold whether or not the reply waited for it."""
    reply = await named('order', placement)
    await placements_over()
    return reply


# The four ways the direct path refuses an open after it has built the order.
def _filter_denies(trader):
    trader.risk_gate.trading_filter = TradingFilter(denylist=[UNHELD.symbol, FOREIGN.symbol, CALLS.symbol])


def _working_orders_unreadable(trader):
    def unreadable():
        raise ConnectionError('open orders unavailable')
    trader.client.ib.openTrades = unreadable


def _gate_refuses(trader):
    trader.risk_gate.limits.max_open_orders = 0


def _tier_refuses(trader):
    # every order of OPENS is worth more: 4,052 / 1,201.20 / 1,300 at the ask
    trader.approver_required_above_usd = 1_000.0
    trader.approver_key = 'held-by-the-approver'


REFUSALS = [
    pytest.param(_filter_denies, 'trading filter rejected', id='the trading filter'),
    pytest.param(_working_orders_unreadable, 'concentration unevaluable', id='unreadable working orders'),
    pytest.param(_gate_refuses, 'max open orders exceeded', id='the risk gate'),
    pytest.param(_tier_refuses, 'exceeds the approver', id='the approver tier'),
]


def _position_moves_before_the_chokepoint(trader):
    """The long is gone (its stop filled) between the classification of the
    close as an exit and its arrival at the placement chokepoint."""
    chokepoint = trader.executioner.subscribe_place_order_direct

    async def moved(approved):
        trader.book_positions[LONG] = 0
        return await chokepoint(approved)

    trader.executioner.subscribe_place_order_direct = moved


# --------------------------------------------------------------------------- the row exists

@pytest.mark.parametrize('refuse, reason', REFUSALS)
@pytest.mark.parametrize('contract, quantity, worth', OPENS)
def test_a_refused_open_leaves_exactly_one_audit_row_that_describes_it(contract, quantity, worth, refuse, reason):
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            refuse(trader)
            refused = await _written(_open(trader, contract, quantity))
            assert not refused.is_success() and reason in str(refused.error)
            assert trader.sent == []
            row, = _refused_rows(trader)
            assert (row.action, row.quantity, row.conid, row.symbol) == (
                'BUY', float(quantity), contract.conId, contract.symbol)
            assert row.strategy_name == 'global'                      # the direct path's owner name
            assert row.metadata['account'] == trader.ib_account
            assert row.metadata.get('exit_class') is None             # it was an opening order
            # valued in the account's currency, through the multiplier and the FX rate
            assert row.metadata['notional_evaluable'] is True and row.metadata['notional_currency'] == 'BASE'
            assert row.metadata['notional'] == pytest.approx(worth)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_close_that_went_stale_leaves_one_audit_row_and_is_still_sent():
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _position_moves_before_the_chokepoint(trader)
            placed = await _written(_close(trader))
            assert placed.is_success(), placed.error
            assert [(a, q, c) for a, q, c, _when in trader.sent] == [('SELL', 100.0, LONG.conId)]
            row, = _refused_rows(trader)
            assert (row.action, row.quantity, row.conid) == ('SELL', 100.0, LONG.conId)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_an_order_that_is_placed_leaves_no_refusal_row():
    """The control for the two tests above."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            for call in (_open, _close):
                assert (await _written(call(trader))).is_success()
            assert _refused_rows(trader) == []
            assert len(trader.sent) == 2
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- what the row costs

@pytest.mark.parametrize('refuse, reason', REFUSALS)
def test_a_refusal_hands_one_job_to_a_worker_thread_and_it_is_the_row(refuse, reason):
    """Every job handed to a thread under the lock is a wait every other order
    queues behind. A refusal has one, and it is the append of its row.

    A list, like the census: a change that hands a refusal a second job on
    purpose (the gate's history read moved off the event loop - the fix of
    BUG-68 - is one) states the new job's bound there and adds it here."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            refuse(trader)
            await _written(_open(trader))
            assert loop.thread_jobs == ['_MemoryEvents.append'], (
                f'the jobs a refusal hands to worker threads under the order lock are now {loop.thread_jobs}: '
                'each is a wait every other order of the account queues behind. If the new one is meant, state '
                'its bound in CENSUS (tests/test_placement_await_budget.py) and list it here')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('refuse, reason', REFUSALS)
def test_a_refusal_whose_row_cannot_be_written_still_places_nothing(tmp_path, refuse, reason):
    """With the durable intent journal, as in production: the storage error
    replaces the gate's reason in the reply, and the order is still not sent."""
    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        try:
            refuse(trader)

            def held(event):
                raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held')

            trader.event_store.append = held
            refused = await _open(trader)
            assert not refused.is_success()
            assert trader.sent == []
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_stale_close_whose_row_cannot_be_written_is_still_sent():
    """The row is observability; the reduction is not allowed to depend on it."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _position_moves_before_the_chokepoint(trader)
            append = trader.event_store.append

            def held(event):
                if event.event_type == EventType.RISK_GATE_REJECTED:
                    raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb"')
                append(event)

            trader.event_store.append = held
            placed = await _close(trader)
            assert placed.is_success(), placed.error
            assert [(a, q, c) for a, q, c, _when in trader.sent] == [('SELL', 100.0, LONG.conId)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- owner decision 20

def _store_held(trader, loop):
    """The trading database is held by another process: the refusal's append
    waits ``STORE_HELD_S`` in its worker thread."""
    append = trader.event_store.append

    def slow(event):
        if event.event_type == EventType.RISK_GATE_REJECTED:
            loop.takes(STORE_HELD_S)
        append(event)

    trader.event_store.append = slow


_AUDIT_UNDER_THE_LOCK = (
    'decision needed: 20 - a refusal\'s RISK_GATE_REJECTED row is awaited with no deadline inside the '
    'account order lock (executioner.py:226-231 from :521, :697, :746, :768, :811): with the store held, '
    'the refusal and every order queued behind it wait for the store. Measured: a 1.0 s append -> the '
    'refused open answered at 1.02-1.10 s and the exit behind it at 1.03-1.10 s')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_AUDIT_UNDER_THE_LOCK)
@pytest.mark.parametrize('refuse, reason', REFUSALS)
def test_a_refusal_is_answered_while_its_audit_row_is_still_being_written(refuse, reason):
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            refuse(trader)
            _store_held(trader, loop)
            refused = await named('open', _open(trader))
            assert not refused.is_success() and trader.sent == []
            assert loop.time() == 0.0, f'the refusal waited {loop.time():g} s for its audit row'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_AUDIT_UNDER_THE_LOCK)
@pytest.mark.parametrize('refuse, reason', [
    # not the unreadable working orders: those defer the exit itself, for its own reason
    param for param in REFUSALS if param.values[0] is not _working_orders_unreadable])
def test_an_exit_queued_behind_a_refusal_does_not_wait_for_the_refusals_audit_row(refuse, reason):
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            refuse(trader)
            _store_held(trader, loop)
            opening = named('open', _open(trader))
            await asyncio.sleep(0)
            closing = named('exit', trader.place_expressive_order(SHORT, 'BUY', 40, {'order_type': 'MARKET'}))
            _refused, closed = await asyncio.gather(opening, closing)
            assert closed.is_success(), closed.error
            assert trader.sent == [('BUY', 40.0, SHORT.conId, 0.0)], (
                f'the cover reached the broker {trader.sent[0][3]:g} s late')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_AUDIT_UNDER_THE_LOCK)
def test_a_stale_close_is_sent_while_its_audit_row_is_still_being_written():
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            _position_moves_before_the_chokepoint(trader)
            _store_held(trader, loop)
            placed = await named('close', _close(trader))
            assert placed.is_success(), placed.error
            assert trader.sent == [('SELL', 100.0, LONG.conId, 0.0)], (
                f'the close reached the broker {trader.sent[0][3]:g} s late')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
