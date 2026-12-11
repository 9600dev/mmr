"""A pure exit and the quote it does not use (G93, BUG-66).

``mmr close`` and ``mmr sell --quantity`` go through ``Trader._place_order_simple``,
which asks market data for a snapshot before it does anything else - before it
knows that the order opens nothing and so needs no price - and it asks while
holding the account order lock. What the wait costs was measured with the real
``IBAIORx.get_snapshot`` at a46ee8a:

    a stream with a last trade and no book ...... 4.1 s
    an instrument that is quoted and never trades  6.1 s   (a currency pair)
    a silent stream ............................. 15.0 s   (then the exit goes out without a quote)
    a second close queued behind the first ...... 30.0 s   (the SDK's own RPC timeout)

and every other order of the account - an exit in another instrument, an
executor's time exit, a protective stop - waits behind it, because the lock is
account-wide. This is the window of the register's BUG-03 (a close that races
a fill): seconds, not milliseconds.

Here the quote source is a fake that takes exactly those times on a virtual
clock (``tests/order_lock_harness.py``); the Trader, the RPC handler, the
executioner, the gate and the lock are the real ones. The statements a fix has
to keep are plain tests. The statements that fail today are strict xfails
naming BUG-66; the one that needs a decision about OPENING orders (which do
need a quote, and hold the same lock while they wait for it) names the owner's
decision 20.
"""
import asyncio

import pytest

from order_lock_harness import (CALLS, FOREIGN, LONG, SHORT, UNHELD, Quotes, book_trader, close_trader, full_quote,
                                named, quote, run_on_virtual_clock)
from trader.messaging.trader_service_api import TraderServiceApi

# long 100, short 40, three calls (multiplier 100); nothing in the US listing or the AUD one
BOOK = {LONG: 100, SHORT: -40, CALLS: 3, UNHELD: 0, FOREIGN: 0}

#: (scripting method of Quotes, what the wait costs today)
SLOW_MARKET_DATA = [
    pytest.param('last_and_no_book', 4.1, id='a last and no book: 4.1 s today'),
    pytest.param('book_and_no_last', 6.1, id='quoted and never traded: 6.1 s today'),
    pytest.param('silent', 15.0, id='silent: 15.0 s today'),
]

#: (contract, action, quantity): a reduction of the long, a cover of the short, a sale of contracts.
EXITS = [
    pytest.param(LONG, 'SELL', 60, id='sell 60 of 100 long'),
    pytest.param(SHORT, 'BUY', 40, id='cover all 40 short'),
    pytest.param(CALLS, 'SELL', 2, id='sell 2 of 3 calls'),
]


def _direct(trader, contract, action, quantity, limit=None):
    """`mmr close` / `mmr sell --quantity` as the RPC handler receives it."""
    return TraderServiceApi(trader).place_order_simple(
        contract, action, None, quantity, limit, market_order=limit is None)


def _quotes(slow_for, kind) -> Quotes:
    quotes = Quotes()
    for contract in BOOK:
        quotes.full(contract)
    getattr(quotes, kind)(slow_for)
    return quotes


# --------------------------------------------------------------------------- what holds today, and must keep holding

@pytest.mark.parametrize('contract, action, quantity', EXITS)
@pytest.mark.parametrize('limit', [None, 9.5], ids=['market', 'limit'])
def test_with_a_quote_to_hand_a_direct_exit_spends_no_time_under_the_lock(contract, action, quantity, limit):
    async def main(loop):
        trader = book_trader(BOOK)
        try:
            result = await named('exit', _direct(trader, contract, action, quantity, limit))
            assert result.is_success(), result.error
            assert trader.sent == [(action, float(quantity), contract.conId, 0.0)]
            assert trader.lock.held_for('exit') == 0.0
            assert loop.time() == 0.0, 'something on this path waited although nothing was slow'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_when_market_data_refuses_at_once_the_exit_goes_out_at_once(contract, action, quantity):
    """10197 (a competing session), a venue with no subscription: the snapshot
    fails immediately, and the quantity-specified exit must not wait for
    anything in its place."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(contract, 'refused_at_once'))
        try:
            result = await named('exit', _direct(trader, contract, action, quantity))
            assert result.is_success(), result.error
            assert trader.sent == [(action, float(quantity), contract.conId, 0.0)]
            assert trader.lock.held_for('exit') == 0.0
            assert loop.time() == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_a_quote_that_never_comes_does_not_stop_the_exit(contract, action, quantity):
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(contract, 'silent'))
        try:
            result = await named('exit', _direct(trader, contract, action, quantity))
            assert result.is_success(), result.error
            assert [(a, q, c) for a, q, c, _when in trader.sent] == [(action, float(quantity), contract.conId)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_an_exit_on_the_approve_path_asks_for_no_quote_at_all(contract, action, quantity):
    """The other order path has never had this wait: what the direct path should match."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(contract, 'silent'))
        try:
            result = await named('exit', trader.place_expressive_order(
                contract, action, quantity, {'order_type': 'MARKET'}))
            assert result.is_success(), result.error
            assert trader.quotes.asked == []
            assert trader.sent == [(action, float(quantity), contract.conId, 0.0)]
            assert trader.lock.held_for('exit') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('contract, action, amount, shares', [
    # 500 of the account's currency at the bid of 9.98: 50 whole shares, never 51
    pytest.param(LONG, 'SELL', 500.0, 50.0, id='sell 500 worth of the long'),
    # 3,000 of the account's currency is A$4,615.38 at 0.65; at the ask of 46.20 that is 99 shares, never 100
    pytest.param(FOREIGN, 'BUY', 3_000.0, 99.0, id='buy 3,000 worth of the AUD listing'),
])
def test_an_order_sized_from_an_amount_does_use_its_quote_and_is_refused_without_one(
        contract, action, amount, shares):
    """The wait that IS needed: without a price an amount cannot become shares.
    A fix for the exit must not take it away."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(contract, 'silent'))
        try:
            api = TraderServiceApi(trader)
            refused = await api.place_order_simple(contract, action, amount, None, None, market_order=True)
            assert not refused.is_success() and trader.sent == []
            assert 'no market data' in str(refused.error)
            trader.quotes.full(contract)
            sized = await api.place_order_simple(contract, action, amount, None, None, market_order=True)
            assert sized.is_success(), sized.error
            assert [(a, q, c) for a, q, c, _when in trader.sent] == [(action, shares, contract.conId)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', ['direct path', 'approve path'])
@pytest.mark.parametrize('contract, quantity', [
    pytest.param(UNHELD, 40, id='a US listing'),
    pytest.param(FOREIGN, 40, id='an AUD listing'),
    pytest.param(CALLS, 2, id='two more calls'),
])
def test_an_opening_market_order_does_need_a_price_and_is_refused_without_one(contract, quantity, path):
    """An open is valued for the concentration check; with no price it is not
    evaluable and is refused. That quote is not the defect."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(contract, 'silent'))
        try:
            if path == 'direct path':
                refused = await _direct(trader, contract, 'BUY', quantity)
            else:
                refused = await trader.place_expressive_order(contract, 'BUY', quantity, {'order_type': 'MARKET'})
            assert not refused.is_success()
            assert trader.sent == []
            assert contract.conId in [conid for conid, _when in trader.quotes.asked]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- one request, and no longer than its wait
#
# The strict xfails below say what a pure exit SHOULD spend under the lock for
# market data: nothing. They cannot tell 15 s from 45 - a direct order that
# asks again when its quote does not come fails them exactly as today's code
# does, and passes every test above (the silent case there asserts only that
# the exit is placed). What holds today, and has to hold through any fix: an
# exit asks market data at most ONCE, and is at the broker no later than that
# one request takes - whatever market data does, a first tick that comes when
# the request has all but given up included. True now (it waits out the one
# request it makes); true once BUG-66 is fixed (it makes none).

#: (scripting method of Quotes, the wait of ONE request for a quote)
ONE_REQUEST = [
    pytest.param('full', 0.0, id='a full quote at once'),
    pytest.param('refused_at_once', 0.0, id='refused at once'),
    pytest.param('last_and_no_book', Quotes.LAST_AND_NO_BOOK_S, id='a last and no book: 4.1 s'),
    pytest.param('book_and_no_last', Quotes.BOOK_AND_NO_LAST_S, id='quoted and never traded: 6.1 s'),
    pytest.param('silent', Quotes.SILENT_S, id='silent: 15.0 s'),
    pytest.param('late_first_tick', Quotes.LATE_FIRST_TICK_S, id='a first tick at the last moment: 17.0 s'),
]


@pytest.mark.parametrize('kind, one_request', ONE_REQUEST)
@pytest.mark.parametrize('limit', [None, 9.5], ids=['market', 'limit'])
@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_a_direct_exit_asks_market_data_at_most_once_and_is_at_the_broker_within_that_one_requests_wait(
        contract, action, quantity, limit, kind, one_request):
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(contract, kind))
        try:
            result = await named('exit', _direct(trader, contract, action, quantity, limit))
            assert result.is_success(), result.error
            asked = [when for conid, when in trader.quotes.asked if conid == contract.conId]
            assert len(asked) <= 1 and len(trader.quotes.asked) == len(asked), (
                f'one exit asked market data {len(trader.quotes.asked)} times: {trader.quotes.asked}')
            (sent_action, sent_quantity, sent_conid, when), = trader.sent
            assert (sent_action, sent_quantity, sent_conid) == (action, float(quantity), contract.conId)
            assert when <= one_request, (
                f'the exit reached the broker at {when:g} s; ONE request for its quote takes {one_request:g} s')
            assert trader.lock.held_for('exit') <= one_request, (
                f'the exit held the account order lock for {trader.lock.held_for("exit"):g} s; ONE request for '
                f'its quote takes {one_request:g} s')
            assert loop.time() <= one_request, 'something on this path waited after the exit had gone'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('kind, one_request', ONE_REQUEST)
def test_an_order_through_zero_asks_market_data_at_most_once_and_its_reduction_goes_within_that_one_wait(
        kind, one_request):
    """The direct path asks once for the whole order: the reducing half of a
    sale through the long is at the broker when that one request is over, and
    its opening half - which is valued from the same answer, or refused for
    want of it - makes no request of its own."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(LONG, kind))
        try:
            await named('order', _direct(trader, LONG, 'SELL', 130))
            assert len(trader.quotes.asked) <= 1, (
                f'one order asked market data {len(trader.quotes.asked)} times: {trader.quotes.asked}')
            reduction, = [when for sold, quantity, conid, when in trader.sent if quantity == 100.0]
            assert reduction <= one_request, (
                f'the reducing half reached the broker at {reduction:g} s; ONE request takes {one_request:g} s')
            assert trader.lock.held_for('order') <= one_request
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- BUG-66

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-66: a quantity-specified exit on the direct path awaits a market-data snapshot it never '
    'reads, under the account order lock: 4.1 s with a last and no book, 6.1 s for a quote-only '
    'instrument, 15.0 s on a silent stream (trading_runtime.py:4216)'))
@pytest.mark.parametrize('kind, held_today', SLOW_MARKET_DATA)
@pytest.mark.parametrize('contract, action, quantity', EXITS)
def test_a_pure_exit_reaches_the_broker_without_waiting_for_market_data(
        contract, action, quantity, kind, held_today):
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(contract, kind))
        try:
            result = await named('exit', _direct(trader, contract, action, quantity))
            assert result.is_success(), result.error
            assert trader.sent == [(action, float(quantity), contract.conId, 0.0)], (
                f'the exit reached the broker {trader.sent[0][3]:g} s late')
            assert trader.lock.held_for('exit') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-66: the account order lock is held for the whole quote wait of a direct exit, so an exit in '
    'ANOTHER instrument sent 0.2 s later reaches the broker when the first does: 4.1 / 6.1 / 15.0 s'))
@pytest.mark.parametrize('kind, held_today', SLOW_MARKET_DATA)
@pytest.mark.parametrize('second_path', ['direct path', 'approve path'])
def test_an_exit_in_another_instrument_is_not_delayed_by_a_direct_exits_quote_wait(
        kind, held_today, second_path):
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(LONG, kind))
        try:
            first = named('first', _direct(trader, LONG, 'SELL', 60))
            await asyncio.sleep(0.2)
            if second_path == 'direct path':
                second = named('second', _direct(trader, SHORT, 'BUY', 40))
            else:
                second = named('second', trader.place_expressive_order(
                    SHORT, 'BUY', 40, {'order_type': 'MARKET'}))
            results = await asyncio.gather(first, second)
            assert all(result.is_success() for result in results)
            cover, = [order for order in trader.sent if order[2] == SHORT.conId]
            assert cover == ('BUY', 40.0, SHORT.conId, 0.2), (
                f'the cover waited {cover[3] - 0.2:g} s for another instrument\'s quote')
            assert trader.lock.waited_for('second') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-66: two direct closes queued on a silent stream answer at 15.0 s and 30.0 s - the second at '
    'the SDK\'s own 30 s RPC timeout, so its caller sees a transport timeout for an order that is then '
    'placed'))
def test_the_second_of_two_queued_closes_is_not_placed_30_seconds_late():
    async def main(loop):
        quotes = _quotes(LONG, 'silent')
        quotes.silent(SHORT)
        trader = book_trader(BOOK, quotes=quotes)
        try:
            first = named('first', _direct(trader, LONG, 'SELL', 100))
            await asyncio.sleep(0.1)
            second = named('second', _direct(trader, SHORT, 'BUY', 40))
            results = await asyncio.gather(first, second)
            assert all(result.is_success() for result in results)
            assert [when for *_order, when in trader.sent] == [0.0, 0.1]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-66: the time a pure exit spends under the account order lock should not depend on market data - '
    'not on how long the answer takes, whether it is whole, or whether it comes at all. Today it is the '
    'wait itself: 4.1 / 6.1 / 15.0 s for the three behaviours the snapshot path has'))
def test_whatever_market_data_does_a_pure_exit_spends_no_time_under_the_lock():
    """Every combination of: how long the answer takes, what it is, which exit, market or limit."""
    waits = (0.25, 4.1, 59.5)
    answers = {
        'a full quote': lambda contract: full_quote(contract),
        'a last and no book': lambda contract: quote(contract, last=10.01, close=9.9),
        'a book and no last': lambda contract: quote(contract, bid=9.98, ask=10.02, close=9.9),
        'nothing, then a timeout': lambda contract: TimeoutError('No market data received'),
        'an error': lambda contract: RuntimeError('errorCode: 10197'),
    }
    exits = ((LONG, 'SELL', 60), (LONG, 'SELL', 100), (SHORT, 'BUY', 15), (SHORT, 'BUY', 40), (CALLS, 'SELL', 2))
    late = []

    async def main(loop):
        for wait in waits:
            for name, answer in answers.items():
                for contract, action, quantity in exits:
                    for limit in (None, 9.5):
                        quotes = _quotes(contract, 'full')
                        quotes.answers(contract, wait, answer(contract))
                        trader = book_trader(BOOK, quotes=quotes)
                        try:
                            started = loop.time()
                            result = await named('exit', _direct(trader, contract, action, quantity, limit))
                            assert result.is_success(), result.error
                            waited = trader.sent[0][3] - started
                            if waited or trader.lock.held_for('exit'):
                                late.append(f'{action} {quantity} {contract.symbol} '
                                            f'{"MKT" if limit is None else "LMT"}: {name} after {wait:g} s -> '
                                            f'at the broker {waited:g} s late')
                        finally:
                            close_trader(trader)

    run_on_virtual_clock(main)
    assert not late, f'{len(late)} of {len(waits) * len(answers) * len(exits) * 2} exits waited:\n' + '\n'.join(late)


# --------------------------------------------------------------------------- owner decision 20

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'decision needed: 20 - an OPENING order needs its valuation quote and waits for it under the '
    'account order lock (trading_runtime.py:3534, executioner.py:805): an exit sent 0.2 s after an '
    'open on a silent stream goes out at 15.0 s. No bound is stated for how long another order\'s '
    'quote wait may delay an exit'))
@pytest.mark.parametrize('open_path', ['direct path', 'approve path'])
def test_an_exit_is_not_delayed_by_the_quote_wait_of_an_open_ahead_of_it(open_path):
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(UNHELD, 'silent'))
        try:
            if open_path == 'direct path':
                opening = named('open', _direct(trader, UNHELD, 'BUY', 40))
            else:
                opening = named('open', trader.place_expressive_order(UNHELD, 'BUY', 40, {'order_type': 'MARKET'}))
            await asyncio.sleep(0.2)
            closing = named('exit', trader.place_expressive_order(LONG, 'SELL', 100, {'order_type': 'MARKET'}))
            _refused, closed = await asyncio.gather(opening, closing)
            assert closed.is_success(), closed.error
            assert trader.sent == [('SELL', 100.0, LONG.conId, 0.2)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
