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
2a. NOT an order through zero on the approve path. There the reducing part
   has always gone to the broker the moment the order had the lock, before
   anything was read for the opening part; a read before the lock would hold
   it back for as long as market data takes. It is placed at 0 s, as before,
   and the opening part reads its quote under the lock after it, as before.
   (On the direct path the quote was always read before the reducing part
   was placed; there it is read before the lock.) Nor an order that carries
   no authority to open: no part of it is opened, so nothing is read for it.
2b. Nor an order whose specification the server refuses an opening for
   before it reads any quote (a leg on the wrong side of the entry, IBKR's
   "no value" number as a leg): it asks for no quote today, so none is read
   before the lock, and the position is not read for it there either.
3. An opening part that exists only under the lock (the position moved while
   the order queued) reads its quote THERE, after its reducing part has been
   placed - a whole order as much as the remainder of a crossing one.
4. A quote that was handed on is judged for age when it is used:
   ``PRELOCK_QUOTE_MAX_AGE_S`` (60 s) since the read. Older, it values
   nothing: the opening part is refused, it is NOT read again under the lock,
   and a reducing part is unaffected.
4a. The read is made by the outermost call only: a direct order through zero
   makes one request in all.
4b. Where the instrument has a stream by the order's turn, and that has told
   every price of the order's own quote LATER, live and not halted, and IB has
   told nothing for that quote since, the order is sized and valued from it
   (the owner, 2026-12-24). Rule 4 stands beside it.
5. A read that fails is remembered as "no quote", never raised where it was
   made; a quote read for one instrument is never another instrument's.

The tests that held the old waits and were revised with the decision are
``tests/test_exit_quote_wait.py`` and ``tests/test_placement_await_budget.py``.
"""
import asyncio
import datetime as dt

import pytest

from order_lock_harness import (CALLS, FOREIGN, LONG, SHORT, UNHELD, Quotes, book_trader, close_trader, full_quote,
                                named, placements_over, quote, run_on_virtual_clock, use_virtual_monotonic)
from quote_support import live_now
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


@pytest.mark.parametrize('kind', MARKET_DATA)
def test_an_approved_close_that_may_not_open_requests_no_quote_even_when_it_is_larger_than_the_position(kind):
    """The emergency close, an executor's and a strategy's close: ``allow_open=False``. 130
    asked for against 100 held: the 100 go out at once, the 30 are not sent, nothing is asked -
    whatever market data is doing."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(kind, LONG))
        try:
            await named('close', _approve(trader, LONG, 'SELL', 130, allow_open=False))
            assert trader.quotes.asked == [], f'a close that may not open asked market data: {trader.quotes.asked}'
            assert trader.sent == [('SELL', 100.0, LONG.conId, 0.0)]
            assert trader.lock.held_for('close') == 0.0 and loop.time() == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('kind', MARKET_DATA)
def test_an_order_that_may_not_open_is_never_given_a_read_before_the_lock_whatever_the_look_says(kind):
    """``allow_open=False`` and the look before the lock finds NO position: by the split the
    whole order would open. Nothing is read for it all the same - it may not open, so it is
    not valued. Two things hang on that:

    * an order that is refused for want of authority is refused at once, not after the read;
    * a close of a holding the server lists only while the order waits for the lock is placed
      at its turn (5.0 s), not when a read made for "an opening" is over (6.1 s and more).
    """
    async def main(loop):
        book = dict(BOOK)
        book[LONG] = 0                              # not listed yet when the close is asked for
        trader = book_trader(book, quotes=_quotes(kind, LONG, UNHELD))
        try:
            refused = await named('open', _approve(trader, UNHELD, 'BUY', 40, allow_open=False))
            assert not refused.is_success() and loop.time() == 0.0
            ahead = named('ahead', _another_order_holds_the_lock(
                trader, 5.0, then=lambda: trader.book_positions.__setitem__(LONG, 100)))
            await asyncio.sleep(0.1)
            await asyncio.gather(ahead, named('close', _approve(trader, LONG, 'SELL', 100, allow_open=False)))
            assert trader.quotes.asked == [], f'an order that may not open asked market data: {trader.quotes.asked}'
            assert trader.sent == [('SELL', 100.0, LONG.conId, 5.0)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- 2 / 4a. read before the lock, once

def test_a_direct_order_through_zero_makes_one_request_before_the_lock_and_holds_the_lock_for_none_of_it():
    """`mmr sell --quantity 130` against 100 long, on a quote that takes 6.1 s: ONE request,
    made when the order is asked for. Both halves go out when it is over - the reduction
    first - and the lock is held for 0 s. Neither half asks again. (Before the unit this
    path read the same quote under the lock, before the reduction was placed: the reduction
    goes out when it did, 6.1 s after the order was asked for.)"""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes('book_and_no_last', LONG))
        try:
            await named('order', _direct(trader, LONG, 'SELL', 130))
            assert trader.quotes.asked == [(LONG.conId, 0.0)], trader.quotes.asked
            assert trader.sent == [('SELL', 100.0, LONG.conId, SLOW_S), ('SELL', 30.0, LONG.conId, SLOW_S)]
            assert trader.lock.held_for('order') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


#: (market data, how long one request takes, is the opening part valued from what comes?)
#: the approve path values a market order at the side it trades against, else the last trade,
#: else the previous close
WAITS = [
    pytest.param('last_and_no_book', Quotes.LAST_AND_NO_BOOK_S, True, id='a last trade and no book: 4.1 s'),
    pytest.param('book_and_no_last', Quotes.BOOK_AND_NO_LAST_S, True, id='a book and no last trade: 6.1 s'),
    pytest.param('silent', Quotes.SILENT_S, False, id='silent: 15 s'),
    pytest.param('late_first_tick', Quotes.LATE_FIRST_TICK_S, True, id='a late first tick: 17 s'),
]

#: (contract, action, quantity, specification, approver tier on, reducing part, opening part)
APPROVED_THROUGH_ZERO = [
    pytest.param(LONG, 'SELL', 130, {'order_type': 'MARKET'}, False, 100.0, 30.0,
                 id='SELL 130 at the market against +100'),
    pytest.param(SHORT, 'BUY', 60, {'order_type': 'MARKET'}, False, 40.0, 20.0,
                 id='BUY 60 at the market against -40'),
    # a SELL that opens a short is valued off the live price, whatever limit it carries
    pytest.param(LONG, 'SELL', 130, {'order_type': 'LIMIT', 'limit_price': 9.5}, False, 100.0, 30.0,
                 id='SELL 130 at a limit against +100'),
    # a BUY limit that opens asks for a quote only because the approver tier values it
    pytest.param(SHORT, 'BUY', 60, {'order_type': 'LIMIT', 'limit_price': 12.6}, True, 40.0, 20.0,
                 id='BUY 60 at a limit against -40, approver tier on'),
]


@pytest.mark.parametrize('kind, wait, valued', WAITS)
@pytest.mark.parametrize('contract, action, quantity, spec, tier, reduces, opens', APPROVED_THROUGH_ZERO)
def test_the_reducing_part_of_an_approved_order_through_zero_is_placed_at_once_and_waits_for_no_quote(
        contract, action, quantity, spec, tier, reduces, opens, kind, wait, valued):
    """On the approve path the reducing part of an order through zero goes to the broker the
    moment the order has the lock: at 0 s, whatever market data is doing. The quote its
    opening part is valued from is asked for AFTER it - under the lock, where it always was
    read - and the opening part follows when that is over, or is refused when nothing comes.

    Measured before this was stated, with the read made before the lock for the whole
    order: the reducing part went out at 4.1 / 6.1 / 15.0 / 17.0 s instead of 0 s."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(kind, contract))
        if tier:
            trader.approver_required_above_usd = 1_000_000.0     # on, and far above this order: no key is needed
        try:
            await named('order', trader.place_expressive_order(contract, action, quantity, dict(spec)))
            assert trader.sent[0] == (action, reduces, contract.conId, 0.0), (
                f'the reducing part waited for a quote: {trader.sent}')
            asked = trader.quotes.asked
            assert asked and asked[0] == (contract.conId, 0.0), asked
            # every read was made under the lock, after the reduction was placed
            assert trader.lock.held_for('order') == pytest.approx(wait * len(asked)) == pytest.approx(loop.time())
            assert trader.sent[1:] == ([(action, opens, contract.conId, loop.time())] if valued else [])
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_an_exit_queued_behind_a_direct_order_through_zero_does_not_wait_for_its_quote():
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes('silent', LONG))
        try:
            crossing = named('order', _direct(trader, LONG, 'SELL', 130))
            await asyncio.sleep(0.2)
            cover = named('exit', _direct(trader, SHORT, 'BUY', 40))
            await asyncio.gather(crossing, cover)
            assert ('BUY', 40.0, SHORT.conId, 0.2) in trader.sent
            assert trader.lock.waited_for('exit') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_an_exit_queued_behind_an_approved_order_through_zero_waits_for_its_remainders_quote_as_before():
    """The other side of placing that reduction at once: the opening part's quote is read
    under the lock, so an exit queued behind THAT ONE order waits for it - as it did before
    the unit, no longer and no shorter (15 s on a silent stream)."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes('silent', LONG))
        try:
            crossing = named('order', _approve(trader, LONG, 'SELL', 130))
            await asyncio.sleep(0.2)
            cover = named('exit', _direct(trader, SHORT, 'BUY', 40))
            await asyncio.gather(crossing, cover)
            assert trader.sent == [('SELL', 100.0, LONG.conId, 0.0), ('BUY', 40.0, SHORT.conId, Quotes.SILENT_S)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- 2b. a specification no opening may carry

#: (action, specification): each asks for a live price as an opening (a MARKET entry, a SELL
#: that opens a short), and each is refused under the lock for its legs BEFORE any quote is read
LEGS_NO_OPENING_MAY_CARRY = [
    pytest.param('BUY', {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 1.797e308},
                 id="a market buy whose stop is IBKR's no-value number"),
    pytest.param('SELL', {'order_type': 'LIMIT', 'limit_price': 97.0, 'exit_type': 'STOP_LOSS',
                          'stop_loss_price': 93.0},
                 id='a short at a limit with its stop below the entry'),
    pytest.param('SELL', {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': 108.0,
                          'stop_loss_price': 94.0},
                 id='a short at the market with an inverted bracket'),
    pytest.param('SELL', {'order_type': 'LIMIT', 'limit_price': 97.0, 'exit_type': 'TRAILING_STOP',
                          'trailing_stop_percent': 250.0},
                 id='a short at a limit with a trail that never triggers'),
]


@pytest.mark.parametrize('kind', ['full', 'silent'])
@pytest.mark.parametrize('action, spec', LEGS_NO_OPENING_MAY_CARRY)
def test_an_opening_that_is_refused_for_its_legs_requests_no_quote_before_the_lock_or_under_it(action, spec, kind):
    """The read before the lock is made only for an opening part that asks for a quote TODAY.
    An opening whose legs the server refuses asks for none: the refusal is made under the lock
    before anything is valued. So nothing is requested for it before the lock either, and it is
    refused when it is asked for - at 0 s, not after the 15 s of a silent stream.

    (With the look judging the entry and not its legs, each of these made one request.)"""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(kind, UNHELD))
        try:
            refused = await named('open', trader.place_expressive_order(UNHELD, action, 40, dict(spec)))
            assert not refused.is_success() and 'Invalid execution spec' in str(refused.error), refused.error
            assert trader.quotes.asked == [], f'an order that is refused for its legs asked market data: {trader.quotes.asked}'
            assert trader.sent == [] and loop.time() == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


#: (contract, action, quantity, what goes out): an opening, an order through zero and a close
ORDERS_WITH_SUCH_LEGS = [
    pytest.param(UNHELD, 'BUY', 40, [], id='a whole opening: refused'),
    pytest.param(LONG, 'SELL', 130, [('SELL', 100.0, LONG.conId, 0.0)], id='through zero: its reduction alone'),
    pytest.param(LONG, 'SELL', 100, [('SELL', 100.0, LONG.conId, 0.0)], id='a close: placed, its legs dropped'),
]


@pytest.mark.parametrize('contract, action, quantity, goes_out', ORDERS_WITH_SUCH_LEGS)
def test_an_order_with_legs_no_opening_may_carry_is_not_looked_at_before_the_lock(
        contract, action, quantity, goes_out):
    """Whatever the position is, such an order asks for no quote: an opening part of it is
    refused, a reducing part is valued from nothing. So the look does not read the position
    for it - every read of the position made for the order is made under the lock, by the
    placement itself, as before the unit. (A look that read the position first was one more
    read in front of the read that splits the order.)"""
    wrong_side = 108.0 if action == 'BUY' else 5.5          # a stop above a buy limit, below a sell limit
    spec = {'order_type': 'LIMIT', 'limit_price': 9.75, 'exit_type': 'STOP_LOSS', 'stop_loss_price': wrong_side}

    async def main(loop):
        trader = book_trader(BOOK)
        answers, under_the_lock = trader.get_positions, []

        def read():
            under_the_lock.append(trader.lock.locked())
            return answers()

        trader.get_positions = read
        try:
            await named('order', trader.place_expressive_order(contract, action, quantity, dict(spec)))
            assert under_the_lock and all(under_the_lock), (
                f'the position was read before the order had the lock: {under_the_lock}')
            assert trader.sent == goes_out and trader.quotes.asked == []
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

def _queued_for(monkeypatch, seconds, order, *, quotes=None, stream=None, from_the_start=None):
    """Run ``order(trader)`` behind another order that holds the lock until the quote read
    for it is exactly ``seconds`` old. Returns (trader's sent, asked, reply).
    ``stream``: what the instrument's stream says by then, where it has one, which began meanwhile or was there before, and said this ``from_the_start``."""
    seen = {}

    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, runtime_module)
        trader = book_trader(BOOK, quotes=quotes)
        try:
            trader.market_data = 3                   # what a service has that states nothing
            trader.client.stream_of = lambda contract: from_the_start() if from_the_start is not None else None

            def then():
                trader.client.stream_of = lambda contract: stream() if stream is not None else None
            ahead = named('ahead', _another_order_holds_the_lock(trader, 0.1 + seconds, then))
            await asyncio.sleep(0.1)                 # the order is asked for, and its quote read, at 0.1 s
            _held, reply = await asyncio.gather(ahead, named('order', order(trader)))
            # A reply is not the end of a placement: a DIRECT order that queued past the 23 s
            # placement deadline was answered UNKNOWN then (D42, the owner's decision 16a) and
            # is placed when its turn comes. What reached the broker is read once it is over.
            await placements_over()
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
    if place is _direct:
        # queued 59 s and more, the direct order's caller was answered at the 23 s deadline
        # (D42): UNKNOWN, whatever then became of the order - which is the line above
        assert not seen['reply'].is_success() and str(seen['reply'].error).startswith('UNKNOWN:')
    else:
        assert seen['reply'].is_success() is placed


def test_the_reducing_part_of_a_direct_order_through_zero_is_placed_however_old_the_quote(monkeypatch):
    """SELL 130 against 100 long, queued 61 s: the 100 that reduce are placed; the 30 that
    open are refused for want of a usable quote; nothing is asked again."""
    seen = _queued_for(monkeypatch, 61.0, lambda trader: _direct(trader, LONG, 'SELL', 130))
    assert seen['asked'] == [(LONG.conId, 0.1)]
    assert seen['sent'] == [('SELL', 100.0, LONG.conId)]
    assert seen['when'] == [61.1]


def test_an_approved_order_through_zero_that_queued_reads_its_openings_quote_at_its_turn_as_before(monkeypatch):
    """The same order on the approve path: nothing was read for it before the lock, so no
    quote aged in the queue. At its turn the 100 that reduce are placed, the quote is read
    there, and the 30 that open are valued from it and placed - what happened before the
    unit."""
    seen = _queued_for(monkeypatch, 61.0, lambda trader: _approve(trader, LONG, 'SELL', 130))
    assert seen['asked'] == [(LONG.conId, 61.1)]
    assert seen['sent'] == [('SELL', 100.0, LONG.conId), ('SELL', 30.0, LONG.conId)]
    assert seen['when'] == [61.1, 61.1]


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


# --------------------------------------------------------------------------- 4b. a newer price that a stream has told

def _streamed(contract, *, bid, ask, last, live=True, halted=float('nan'), later=5.0):
    """What the stream of ``contract`` says when the order's turn has come: received ``later`` seconds after the order's own quote."""
    def stream():
        tick = live_now(quote(contract, bid=bid, ask=ask, last=last, close=last))
        tick.halted, tick.marketDataType, tick.time = halted, 1 if live else 3, tick.time + dt.timedelta(seconds=later)
        return tick
    return stream


NAN = float('nan')


@pytest.mark.parametrize('contract, action, amount, stream, sent', [
    # read before the lock: 101.20 / 101.30, so 5,000 is 49 shares; by its turn the ask is 125.10: 39
    pytest.param(UNHELD, 'BUY', 5_000.0, dict(bid=125.0, ask=125.1, last=125.05), 39.0, id='an opening'),
    # 500 at the bid of 9.98 is 50 of the 100 held; at 12.40 it is 40
    pytest.param(LONG, 'SELL', 500.0, dict(bid=12.4, ask=12.5, last=12.45), 40.0, id='a reduction'),
    pytest.param(UNHELD, 'BUY', 5_000.0, dict(bid=125.0, ask=125.1, last=125.05, later=-1.0), 49.0, id='an earlier one'),
    pytest.param(UNHELD, 'BUY', 5_000.0, dict(bid=125.0, ask=125.1, last=125.05, live=False), 49.0, id='delayed'),
    pytest.param(UNHELD, 'BUY', 5_000.0, dict(bid=125.0, ask=125.1, last=125.05, halted=1.0), 49.0, id='halted'),
    pytest.param(UNHELD, 'BUY', 5_000.0, dict(bid=NAN, ask=125.1, last=125.05), 49.0, id='without a bid, which the order has'),
    pytest.param(UNHELD, 'BUY', 5_000.0, dict(bid=125.0, ask=-1.0, last=125.05), 49.0, id='no ask, as IB says it'),
])
def test_an_amount_is_sized_from_the_newer_price_that_a_stream_has_told(monkeypatch, contract, action, amount, stream, sent):
    """The owner, 2026-12-24: an order that waited in line uses the newer streamed price. Its own quote is used where the stream
    has none that is newer, whole, live and not halted. Nothing is asked again."""
    if stream.get('later', 0) > 0 or 'later' not in stream:
        stream = {**stream, 'later': 1.0}
    seen = _queued_for(monkeypatch, 20.0, lambda trader: _amount(trader, contract, action, amount), stream=_streamed(contract, **stream))
    assert seen['asked'] == [(contract.conId, 0.1)] and seen['sent'] == [(action, sent, contract.conId)]


def test_a_stream_that_was_there_before_is_not_known_to_have_told_later(monkeypatch):
    """Its bid of 6 had come before the quote's 5, and then a packet with nothing but a volume: the sale of 1,800 shares became one of 1,500 (the 33rd review)."""
    said = _streamed(LONG, bid=12.4, ask=12.5, last=12.45, later=1.0)
    seen = _queued_for(monkeypatch, 20.0, lambda trader: _amount(trader, LONG, 'SELL', 500.0), from_the_start=said, stream=said)
    assert seen['sent'] == [('SELL', 50.0, LONG.conId)]


def _halted(contract, status):
    """A quote that says of trading: ``status``."""
    quotes, tick = _quotes(), full_quote(contract)
    tick.halted = status
    quotes.answers(contract, 0.0, tick)
    return quotes


@_PATHS
@pytest.mark.parametrize('own, stream, placed', [
    (1.0, NAN, False), (1.0, -1.0, False), (1.0, 1.0, False), (1.0, 0.0, False), (0.0, NAN, True), (NAN, NAN, True), (0.0, 1.0, True)])
def test_a_halt_that_the_quote_reported_stands_whatever_the_stream_says(monkeypatch, place, own, stream, placed):
    """The stream had not been told yet, or had said `no halt` before that: the opening went out (the 35th and 36th review)."""
    seen = _queued_for(monkeypatch, 5.0, lambda trader: place(trader, UNHELD, 'BUY', 40), quotes=_halted(UNHELD, own),
                       stream=_streamed(UNHELD, bid=101.4, ask=101.5, last=101.45, later=1.0, halted=stream))
    assert seen['sent'] == ([('BUY', 40.0, UNHELD.conId)] if placed else [])


@pytest.mark.parametrize('next_', [dict(bid=NAN), dict(bid=-1.0), dict(bid=4.0, marketDataType=3)], ids=['withdrawn', 'withdrawn, as IB says it', 'a delayed one'])
def test_what_the_stream_says_after_it_was_looked_at_is_not_what_the_order_is_sized_on(monkeypatch, next_):
    """While the journal took the order's claim the stream lost its bid, and the exit was refused; or took a delayed one, and the sale had half as many shares again
    (the 35th review)."""
    tick = _streamed(LONG, bid=12.4, ask=12.5, last=12.45, later=1.0)()
    real = runtime_module.Trader._take_the_newer_streamed_price

    def looked_at(self, contract):
        real(self, contract)
        for name, value in next_.items():
            setattr(tick, name, value)
    monkeypatch.setattr(runtime_module.Trader, '_take_the_newer_streamed_price', looked_at)
    seen = _queued_for(monkeypatch, 5.0, lambda trader: _amount(trader, LONG, 'SELL', 500.0), stream=lambda: tick)
    assert seen['sent'] == [('SELL', 40.0, LONG.conId)]


@pytest.mark.parametrize('when', ['before its turn', 'after the stream was looked at'])
def test_what_ib_tells_for_the_quote_after_it_was_read_is_what_the_order_is_sized_on(monkeypatch, when):
    """Its bid came late, after the stream's, and then the stream told a volume: a sale of the holding became one through zero (the 38th review)."""
    quotes, own = _quotes(), full_quote(LONG)
    quotes.answers(LONG, 0.0, own)
    real = runtime_module.Trader._take_the_newer_streamed_price

    def looked_at(self, contract):
        if when != 'before its turn':
            real(self, contract)
        own.bid, own.time = 5.0, own.time + dt.timedelta(seconds=0.5)
        if when == 'before its turn':
            real(self, contract)
    monkeypatch.setattr(runtime_module.Trader, '_take_the_newer_streamed_price', looked_at)
    seen = _queued_for(monkeypatch, 5.0, lambda trader: _amount(trader, LONG, 'SELL', 300.0), quotes=quotes,
                       stream=_streamed(LONG, bid=4.0, ask=4.1, last=4.05, later=1.0))
    assert seen['sent'] == [('SELL', 60.0, LONG.conId)]


@pytest.mark.parametrize('says, opens', [({}, True), ({'halted': 1.0}, False), ({'marketDataType': 3}, False), ({'halted': 0.0}, True)],
                         ids=['nothing', 'a halt', 'that it is delayed', 'no halt'])
@pytest.mark.parametrize('contract, action, quantity, reduces, rest', [(LONG, 'SELL', 130, 100.0, 30.0), (SHORT, 'BUY', 70, 40.0, 30.0)], ids=['a sale', 'a purchase'])
@pytest.mark.parametrize('streams', [True, False])
def test_what_ib_says_for_the_quote_between_the_two_parts_of_an_order_through_zero_decides_the_opening_one(
        monkeypatch, streams, contract, action, quantity, reduces, rest, says, opens):
    """The halt came when the reduction went out, and the opening part was judged on what the stream had said before (the 39th review)."""
    quotes, own = _quotes(), full_quote(contract)
    own.halted = NAN
    quotes.answers(contract, 0.0, own)

    def order(trader):
        place = trader.client.subscribe_place_order.side_effect

        async def placed(*args):
            for name, value in says.items():
                setattr(own, name, value)
            if 'halted' in says:                         # that is a tick, and a type is none
                own.time += dt.timedelta(seconds=0.5)
            return await place(*args)
        trader.client.subscribe_place_order.side_effect = placed
        return _direct(trader, contract, action, quantity)

    def stream():
        tick = live_now(full_quote(contract))
        tick.halted, tick.time = NAN, own.time + dt.timedelta(seconds=1)
        return tick
    seen = _queued_for(monkeypatch, 5.0, order, quotes=quotes, stream=stream if streams else None)
    assert seen['sent'] == [(action, reduces, contract.conId)] + ([(action, rest, contract.conId)] if opens else [])


@pytest.mark.parametrize('kind, sent', [(1, 40.0), (3, 40.0), (2, 50.0), (4, 50.0)])
def test_no_stream_is_taken_on_a_connection_that_was_set_to_frozen_prices(monkeypatch, kind, sent):
    """They have the numbers of live ones, and IB's word for them can be `live` again in the same packet (the 38th review)."""
    def order(trader):
        trader.market_data = kind
        return _amount(trader, LONG, 'SELL', 500.0)
    assert _queued_for(monkeypatch, 5.0, order, stream=_streamed(LONG, bid=12.4, ask=12.5, last=12.45, later=1.0))['sent'] == [('SELL', sent, LONG.conId)]


def _with_close(contract, close, *, bid=NAN, ask=NAN, last=NAN, later=1.0):
    def stream():
        tick = _streamed(contract, bid=bid, ask=ask, last=last, later=later)()
        tick.close = close
        return tick
    return stream


@_PATHS
@pytest.mark.parametrize('from_the_start, by_its_turn', [
    (_with_close(UNHELD, 80_000.0), _with_close(UNHELD, 80_000.0)), (None, _with_close(UNHELD, 80_000.0)), (None, _with_close(UNHELD, NAN, bid=101.4, ask=101.5, last=101.45))])
def test_the_close_that_an_opening_is_valued_at_is_not_taken_from_the_stream(monkeypatch, place, from_the_start, by_its_turn):
    """The order's own quote had nothing but a close, and the stream an older one, or none: an opening that is too large by the first went out (the 37th review)."""
    quotes = _quotes()
    quotes.answers(UNHELD, 0.0, quote(UNHELD, close=100.8))
    with_it = _queued_for(monkeypatch, 5.0, lambda trader: place(trader, UNHELD, 'BUY', 40), quotes=quotes, stream=by_its_turn, from_the_start=from_the_start)
    alone = _queued_for(monkeypatch, 5.0, lambda trader: place(trader, UNHELD, 'BUY', 40), quotes=quotes)
    assert with_it['sent'] == alone['sent']


@pytest.mark.parametrize('had, sent', [(dict(bid=NAN, ask=NAN, last=NAN), 40.0), (dict(bid=-1.0, ask=-1.0, last=NAN), 40.0), (dict(bid=NAN, ask=NAN, last=9.9), 50.0)])
def test_one_that_had_told_no_price_yet_has(monkeypatch, had, sent):
    """It had been asked for before the quote was there, and its first price came after that (the 34th review)."""
    seen = _queued_for(monkeypatch, 20.0, lambda trader: _amount(trader, LONG, 'SELL', 500.0), from_the_start=_streamed(LONG, **had),
                       stream=_streamed(LONG, bid=12.4, ask=12.5, last=12.45, later=1.0))
    assert seen['sent'] == [('SELL', sent, LONG.conId)]


@_PATHS
def test_an_opening_that_waited_too_long_is_refused_whatever_the_stream_says(monkeypatch, place):
    """How long an order may have been in line is another decision, and stands."""
    seen = _queued_for(monkeypatch, 61.0, lambda trader: place(trader, UNHELD, 'BUY', 40),
                       stream=_streamed(UNHELD, bid=125.0, ask=125.1, last=125.05, later=1.0))
    assert seen['asked'] == [(UNHELD.conId, 0.1)] and seen['sent'] == []


@_PATHS
def test_an_opening_is_valued_from_the_newer_price(monkeypatch, place):
    """BUY 40 at 101.30 is worth 4,052, and at the stream's 2,000.10 more than a position may be."""
    cheap, dear = ({'bid': price - 0.1, 'ask': price, 'last': price, 'later': 1.0} for price in (101.4, 90_000.0))
    for stream, sent in ((cheap, [('BUY', 40.0, UNHELD.conId)]), (dear, [])):
        assert _queued_for(monkeypatch, 5.0, lambda trader: place(trader, UNHELD, 'BUY', 40), stream=_streamed(UNHELD, **stream))['sent'] == sent


@_PATHS
def test_a_lookup_of_the_stream_that_fails_leaves_the_order_its_quote(monkeypatch, place):
    def broken():
        raise RuntimeError('no stream can be looked up')
    assert _queued_for(monkeypatch, 5.0, lambda trader: place(trader, UNHELD, 'BUY', 40), stream=broken)['sent'] == [('BUY', 40.0, UNHELD.conId)]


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
