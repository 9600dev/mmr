"""An order's quote is read before it takes the account order lock (D41, BUG-66).

The owner's decision 16a of 2026-12-13: "reductions wait for no quote ...; an
opening's quote read before the lock". Until then every direct order awaited
a market-data snapshot under the account order lock, and an opening on either
path awaited the quote it is valued from there too - so every other order of
the account, exits included, queued behind a wait of up to 17 s.

What is stated here, each rule through the real Trader on a virtual clock
(``tests/order_lock_harness.py``: the RPC handler, the Trader, the
executioner, the gate and the lock are the real ones; market data is a fake
that answers after a stated wait):

1. An order that states its quantity and only reduces requests no quote at
   all - before the lock or under it.
2. An order with an opening part at the look taken before the lock, and an
   order sized from an amount, has its quote requested before the lock and
   handed on: one request, the lock held for none of it.
3. An opening part that exists only under the lock (the position moved while
   the order queued) reads its quote THERE, after its reducing part has been
   placed - a whole order as much as the remainder of a crossing one.
4. A quote that was handed on is judged for age when it is used:
   ``PRELOCK_QUOTE_MAX_AGE_S`` (60 s) since the read. Older, it values
   nothing: the opening part is refused, it is NOT read again under the lock,
   and a reducing part is unaffected.
4a. The read is made by the outermost call only: an order through zero makes
   one request in all.
5. A read that fails is remembered as "no quote", never raised where it was
   made; a quote read for one instrument is never another instrument's.

The tests that held the old waits and were revised with the decision are
``tests/test_exit_quote_wait.py`` and ``tests/test_placement_await_budget.py``.
"""
import asyncio

import pytest

from order_lock_harness import (CALLS, FOREIGN, LONG, SHORT, UNHELD, Quotes, book_trader, close_trader, full_quote,
                                named, run_on_virtual_clock, use_virtual_monotonic)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import trading_runtime as runtime_module
from trader.trading.trading_runtime import PRELOCK_QUOTE_MAX_AGE_S, _QUOTE_HANDED_ON, _QuoteHandedOn

# long 100, short 40, three calls (multiplier 100); nothing in the US listing or the AUD one
BOOK = {LONG: 100, SHORT: -40, CALLS: 3, UNHELD: 0, FOREIGN: 0}

#: a quote with a book and no last trade takes 6.1 s: slow, and enough to value a sale at its bid
SLOW_S = Quotes.BOOK_AND_NO_LAST_S


def _quotes(kind=None, *slow_for) -> Quotes:
    quotes = Quotes()
    for contract in BOOK:
        quotes.full(contract)
    for contract in slow_for:
        getattr(quotes, kind)(contract)
    return quotes


def _direct(trader, contract, action, quantity, limit=None, **more):
    """`mmr buy` / `sell` / `close` with a quantity, as the RPC handler receives it."""
    return TraderServiceApi(trader).place_order_simple(
        contract, action, None, quantity, limit, market_order=limit is None, **more)


def _amount(trader, contract, action, amount):
    """`mmr buy --amount` / `sell --amount` at the market."""
    return TraderServiceApi(trader).place_order_simple(contract, action, amount, None, None, market_order=True)


def _approve(trader, contract, action, quantity, **more):
    return trader.place_expressive_order(contract, action, quantity, {'order_type': 'MARKET'}, **more)


_PATHS = pytest.mark.parametrize('place', [_direct, _approve], ids=['direct path', 'approve path'])


async def _another_order_holds_the_lock(trader, seconds, then=None):
    """Another order of the account, under the account order lock for ``seconds``.
    ``then`` runs just before it lets go: the position moves while the order behind it queues."""
    async with trader.serialized_orders():
        await asyncio.sleep(seconds)
        if then is not None:
            then()


def _orders(trader):
    return [(action, quantity, conid) for action, quantity, conid, _when in trader.sent]


def _when(trader):
    return [when for *_order, when in trader.sent]


# --------------------------------------------------------------------------- 1. a reduction requests no quote

#: (contract, action, quantity): a reduction of the long, the whole long, a cover, a sale of contracts
REDUCTIONS = [
    pytest.param(LONG, 'SELL', 60, id='sell 60 of 100 long'),
    pytest.param(LONG, 'SELL', 100, id='close the long'),
    pytest.param(SHORT, 'BUY', 40, id='cover all 40 short'),
    pytest.param(CALLS, 'SELL', 2, id='sell 2 of 3 calls'),
]

MARKET_DATA = ['full', 'last_and_no_book', 'book_and_no_last', 'silent', 'refused_at_once', 'late_first_tick']


@pytest.mark.parametrize('kind', MARKET_DATA)
@pytest.mark.parametrize('limit', [None, 9.5], ids=['market', 'limit'])
@pytest.mark.parametrize('required', [False, True], ids=['', 'proposals required'])
@pytest.mark.parametrize('contract, action, quantity', REDUCTIONS)
def test_a_quantity_specified_reduction_requests_no_quote_at_all(contract, action, quantity, required, limit, kind):
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(kind, contract))
        trader.require_proposal_approval = required
        try:
            result = await named('exit', _direct(trader, contract, action, quantity, limit))
            assert result.is_success(), result.error
            assert trader.quotes.asked == [], f'a pure reduction asked market data: {trader.quotes.asked}'
            assert trader.sent == [(action, float(quantity), contract.conId, 0.0)]
            assert trader.lock.held_for('exit') == 0.0 and loop.time() == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('kind', MARKET_DATA)
def test_a_close_that_may_only_reduce_requests_no_quote_even_when_it_is_larger_than_the_position(kind):
    """`mmr close` sends ``reduce_only``: no part of it may open, so no part of it is valued.
    130 asked for against 100 held: the 100 go out at once, the 30 are not sent, nothing is asked."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(kind, LONG))
        try:
            await named('close', _direct(trader, LONG, 'SELL', 130, reduce_only=True))
            assert trader.quotes.asked == []
            assert trader.sent == [('SELL', 100.0, LONG.conId, 0.0)]
            assert trader.lock.held_for('close') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- 2 / 4a. read before the lock, once

@_PATHS
def test_an_order_through_zero_makes_one_request_before_the_lock_and_holds_the_lock_for_none_of_it(place):
    """SELL 130 against 100 long, on a quote that takes 6.1 s: ONE request, made when the
    order is asked for. Both halves go out when it is over - the reduction first - and the
    lock is held for 0 s. Neither half asks again (the approve path places each half through
    the wrapper that made the read)."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes('book_and_no_last', LONG))
        try:
            await named('order', place(trader, LONG, 'SELL', 130))
            assert trader.quotes.asked == [(LONG.conId, 0.0)], trader.quotes.asked
            assert trader.sent == [('SELL', 100.0, LONG.conId, SLOW_S), ('SELL', 30.0, LONG.conId, SLOW_S)]
            assert trader.lock.held_for('order') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@_PATHS
def test_an_exit_queued_behind_an_order_through_zero_does_not_wait_for_its_quote(place):
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes('silent', LONG))
        try:
            crossing = named('order', place(trader, LONG, 'SELL', 130))
            await asyncio.sleep(0.2)
            cover = named('exit', _direct(trader, SHORT, 'BUY', 40))
            await asyncio.gather(crossing, cover)
            assert ('BUY', 40.0, SHORT.conId, 0.2) in trader.sent
            assert trader.lock.waited_for('exit') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_with_proposals_required_an_amount_is_sized_from_the_handlers_one_snapshot_and_nothing_asks_again():
    """With proposals required the RPC handler itself reads a snapshot, before the lock, to
    turn the amount into shares, and forwards an order that states its quantity and may not
    open. Nothing under the lock uses a quote for that order: one request, not two (until
    D41 the direct path asked again, under the lock)."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes('book_and_no_last', LONG))
        trader.require_proposal_approval = True
        try:
            result = await named('order', _amount(trader, LONG, 'SELL', 500.0))
            assert result.is_success(), result.error
            assert trader.quotes.asked == [(LONG.conId, 0.0)], trader.quotes.asked
            assert trader.sent == [('SELL', 50.0, LONG.conId, SLOW_S)]       # 500 at the bid of 9.98
            assert trader.lock.held_for('order') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- 3. an opening part that arises under the lock

@_PATHS
def test_an_opening_part_that_arises_under_the_lock_reads_its_quote_there_after_the_reduction_is_placed(place):
    """SELL 100 against 100 long only reduces when it is asked for: no quote is read. While
    it queues the position halves. At its turn 50 reduce and 50 open: the 50 are placed at
    once, THEN the quote is asked for - under the lock, the one state in which that wait is
    still made there - and the opening 50 are valued, gated and placed when it has come."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes('book_and_no_last', LONG))
        try:
            ahead = named('ahead', _another_order_holds_the_lock(
                trader, 5.0, then=lambda: trader.book_positions.__setitem__(LONG, 50)))
            await asyncio.sleep(0.1)
            await asyncio.gather(ahead, named('order', place(trader, LONG, 'SELL', 100)))
            assert trader.quotes.asked == [(LONG.conId, 5.0)], trader.quotes.asked
            assert trader.sent == [('SELL', 50.0, LONG.conId, 5.0), ('SELL', 50.0, LONG.conId, 5.0 + SLOW_S)]
            assert trader.lock.held_for('order') == SLOW_S
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_with_proposals_required_that_opening_part_is_refused_and_no_quote_is_read_for_it():
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes('book_and_no_last', LONG))
        trader.require_proposal_approval = True
        try:
            ahead = named('ahead', _another_order_holds_the_lock(
                trader, 5.0, then=lambda: trader.book_positions.__setitem__(LONG, 50)))
            await asyncio.sleep(0.1)
            _held, reply = await asyncio.gather(ahead, named('order', _direct(trader, LONG, 'SELL', 100)))
            assert trader.quotes.asked == []
            assert trader.sent == [('SELL', 50.0, LONG.conId, 5.0)]
            assert reply.execution_outcome['opening']['status'] == 'REJECTED'
            assert trader.lock.held_for('order') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('kind, placed_after', [('book_and_no_last', SLOW_S), ('silent', None)])
def test_a_whole_order_that_opens_only_under_the_lock_is_valued_there_and_gated(kind, placed_after):
    """`sell --quantity 100` against 100 long, proposals not required. While it queues the
    position goes (its stop filled). At its turn the whole order opens a short: it is valued
    from a quote read under the lock and goes through the opening gates - placed when the
    quote values it, refused when no quote comes. It is NOT handed to the gate with no value
    because nobody had read a quote for it."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(kind, LONG))
        try:
            ahead = named('ahead', _another_order_holds_the_lock(
                trader, 5.0, then=lambda: trader.book_positions.__setitem__(LONG, 0)))
            await asyncio.sleep(0.1)
            _held, reply = await asyncio.gather(ahead, named('order', _direct(trader, LONG, 'SELL', 100)))
            assert trader.quotes.asked == [(LONG.conId, 5.0)], trader.quotes.asked
            if placed_after is None:
                assert not reply.is_success() and trader.sent == []
            else:
                assert reply.is_success(), reply.error
                assert trader.sent == [('SELL', 100.0, LONG.conId, 5.0 + placed_after)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- 4. the age of a quote that was handed on

def _queued_for(monkeypatch, seconds, order, *, quotes=None):
    """Run ``order(trader)`` behind another order that holds the lock until the quote read
    for it is exactly ``seconds`` old. Returns (trader's sent, asked, reply)."""
    seen = {}

    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, runtime_module)
        trader = book_trader(BOOK, quotes=quotes)
        try:
            ahead = named('ahead', _another_order_holds_the_lock(trader, 0.1 + seconds))
            await asyncio.sleep(0.1)                 # the order is asked for, and its quote read, at 0.1 s
            _held, reply = await asyncio.gather(ahead, named('order', order(trader)))
            seen.update(sent=_orders(trader), when=_when(trader), asked=list(trader.quotes.asked), reply=reply)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
    return seen


def test_the_bound_is_sixty_seconds():
    assert PRELOCK_QUOTE_MAX_AGE_S == 60.0


@_PATHS
@pytest.mark.parametrize('age, placed', [(59.0, True), (60.0, True), (61.0, False)])
def test_an_opening_whose_quote_aged_in_the_queue_is_refused_and_its_quote_is_not_read_again(
        monkeypatch, place, age, placed):
    """BUY 40 of a listing nobody holds: its quote is read when it is asked for, and it then
    queues. Up to 60 s later it is valued from that quote and placed; after that the quote
    is no quote, the opening is refused - and market data is NOT asked a second time under
    the lock."""
    seen = _queued_for(monkeypatch, age, lambda trader: place(trader, UNHELD, 'BUY', 40))
    assert seen['asked'] == [(UNHELD.conId, 0.1)], f'asked again under the lock: {seen["asked"]}'
    assert seen['sent'] == ([('BUY', 40.0, UNHELD.conId)] if placed else [])
    assert seen['reply'].is_success() is placed


@_PATHS
def test_the_reducing_part_of_an_order_through_zero_is_placed_however_old_the_quote(monkeypatch, place):
    """SELL 130 against 100 long, queued 61 s: the 100 that reduce are placed; the 30 that
    open are refused for want of a usable quote; nothing is asked again."""
    seen = _queued_for(monkeypatch, 61.0, lambda trader: place(trader, LONG, 'SELL', 130))
    assert seen['asked'] == [(LONG.conId, 0.1)]
    assert seen['sent'] == [('SELL', 100.0, LONG.conId)]
    assert seen['when'] == [61.1]


@pytest.mark.parametrize('contract, action, amount, sent', [
    # 500 at the bid of 9.98 is 50 of the 100 held: a reduction, sized from the quote read for it
    pytest.param(LONG, 'SELL', 500.0, [('SELL', 50.0, LONG.conId)], id='an amount that reduces is placed'),
    # 5,000 at the ask of 101.30 is 49 shares of a listing nobody holds: an opening, not valued
    pytest.param(UNHELD, 'BUY', 5_000.0, [], id='an amount that opens is refused'),
])
def test_an_amount_whose_quote_aged_in_the_queue_is_still_sized_from_it_and_only_an_opening_is_refused(
        monkeypatch, contract, action, amount, sent):
    """The age bound is about VALUING an opening part. An amount-sized reduction that waited
    61 s for the lock is not refused for it: it is sized from the quote that was read for it.
    Nothing is asked again either way."""
    seen = _queued_for(monkeypatch, 61.0, lambda trader: _amount(trader, contract, action, amount))
    assert seen['asked'] == [(contract.conId, 0.1)]
    assert seen['sent'] == sent


# --------------------------------------------------------------------------- 5. a failed read, another instrument

@pytest.mark.parametrize('kind, over_at', [('refused_at_once', 0.0), ('silent', Quotes.SILENT_S)])
def test_a_read_that_fails_before_the_lock_is_remembered_as_no_quote_and_not_raised(kind, over_at):
    """SELL 130 against 100 long with market data dark. The read made before the lock fails;
    it is not raised there (the 100 that reduce need no quote), and it is not made again:
    the reduction is placed when the one request is over, the opening 30 are refused."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(kind, LONG))
        try:
            reply = await named('order', _direct(trader, LONG, 'SELL', 130))
            assert trader.quotes.asked == [(LONG.conId, 0.0)]
            assert trader.sent == [('SELL', 100.0, LONG.conId, over_at)]
            assert reply.execution_outcome['opening']['status'] == 'REJECTED'
            assert trader.lock.held_for('order') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_quote_read_for_one_instrument_is_never_another_instruments():
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            theirs = full_quote(UNHELD)
            handed = _QUOTE_HANDED_ON.set(_QuoteHandedOn(UNHELD.conId, theirs, None, runtime_module.time.monotonic()))
            try:
                assert await trader._quote_for_order(UNHELD) is theirs
                assert trader.quotes.asked == []
                mine = await trader._quote_for_order(LONG)          # nothing was handed on for THIS conId
                assert mine is not theirs and mine.contract is LONG
                assert trader.quotes.asked == [(LONG.conId, 0.0)]
            finally:
                _QUOTE_HANDED_ON.reset(handed)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@_PATHS
def test_what_was_read_for_one_order_is_gone_when_the_order_is_over(place):
    """Two opening orders, one after the other in ONE task: each has its own read, of its own
    instrument, and nothing is left behind for whatever that task does next."""
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            for contract in (UNHELD, FOREIGN, UNHELD):
                result = await place(trader, contract, 'BUY', 40)
                assert result.is_success(), result.error
                assert _QUOTE_HANDED_ON.get() is None
            assert [conid for conid, _when in trader.quotes.asked] == [UNHELD.conId, FOREIGN.conId, UNHELD.conId]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
