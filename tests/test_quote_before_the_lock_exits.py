"""The exits of "an order's quote is read before the lock": what reaches the broker, before and after.

The owner's decision 16a of 2026-12-13 ("reductions wait for no quote ...; an
opening's quote read before the lock"; D41, BUG-66) changes WHERE an order
waits for market data on the path every direct order and every opening takes.
It must change nothing about what an exit sends. So one set of exits was sent
through the real stack on the tree before the change (387875e1) and on the
tree with it, in every state the change touches, and what the recording
broker received was compared. This file is that set, with the orders written
down, so that the comparison can be repeated and goes on running: it runs on
both trees (``BEFORE`` says which one it is on).

The stack is ``tests/order_lock_harness.py``: the RPC handler, the Trader, the
executioner, the gate, reduction coordination, the durable intent journal and
the account order lock are the real ones; the broker and market data are
fakes, on a virtual clock. Every scenario is run in ten states:

  market data for its instrument   a full quote at once / a book and no last
                                   trade after 6.1 s / a last trade and no book
                                   after 4.1 s / silent (an error after 15 s) /
                                   refused at once (10197);
  the queue                        the order is placed at once / it queues
                                   behind another order of the account until a
                                   quote read when it was asked for is 61 s
                                   old, which is longer than a quote read
                                   before the lock is used for.

Every row is one order as it crossed the IB adapter:

    (symbol, side, quantity, type, limit, stop price, time in force, owner)

``cancels`` are the order ids the placements cancelled on the way, and
``when`` is the moment, on the virtual clock, each of those orders reached
the broker.

THE RESULT OF THE COMPARISON (2026-12-15), 12 scenarios x 10 states.

  * Every EXIT - a plain close, a partial close with a limit, a cover, a close
    beside the operator's own working stop (and the cancel of that stop), a
    strategy's close on the approve path, a close that may only reduce, an
    amount-sized reduction, a protective stop, the reducing part of an order
    through zero on either path, the reducing part of a close whose position
    halved while it queued - put exactly the same orders and the same cancels
    at the broker on both trees, in all ten states.
  * WHEN. No exit reaches the broker LATER than it did (``_when`` states the
    moment of every order on both trees; the last test of this file compares
    them row by row). With ``w`` the time one request for the instrument's
    quote takes and ``turn`` the moment the order has the lock:
      - an exit on the direct path that states its quantity: ``turn`` (it was
        ``turn + w``: the quote wait under the lock is gone);
      - the reducing part of a direct order through zero, and an amount-sized
        reduction: when the read made before the lock is over and the order
        has the lock (it was ``turn + w``): the same moment for an order placed
        at once, ``w`` earlier for one that queued;
      - the reducing part of an order through zero on the APPROVE path:
        ``turn``, as it was. Nothing is read before the lock for that order:
        its opening part reads its quote under the lock after the reduction
        has been placed, as it did, and goes out at ``turn + w``, as it did;
      - a strategy's close and a protective stop: ``turn``, as they were.
    The first version of this file compared orders and cancels only and read
    "identical" while the read before the lock held the approve path's
    reduction back by ``w`` (4.1 s to 17 s); the moments are compared since.
  * The OPENING part of an order differs in ONE state, and it is the refusal
    the unit's brief states ("Newly refused: an opening part whose handed-on
    quote is older than 60 s when the order's turn comes"): queued 61 s, with a
    quote that market data did give. Before, the opening part read its quote at
    its turn, under the lock, and was placed; now the quote read for it 61 s
    earlier values nothing and it is refused - the opening 30 of a DIRECT order
    through zero and a buy onto a long beside its working stop. The reducing
    part of the same order is placed, and the working stop stays.
    ``NEWLY_REFUSED`` lists those states with the rows of the tree before.

No exit that was sent before is refused, delayed, shrunk or resized, and no
protective order that stays working before is cancelled.
"""
import asyncio

import pytest

from order_lock_harness import (LONG, SHORT, UNHELD, Quotes, book_trader, close_trader, named, placements_over,
                                run_on_virtual_clock, use_virtual_monotonic)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import trading_runtime as runtime_module
from trader.trading.trading_runtime import Trader

#: Which tree this file is running on: the one before the unit has no single reader of quotes.
BEFORE = not hasattr(Trader, '_quote_for_order')

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}
MARKET_DATA = ['full', 'book_and_no_last', 'last_and_no_book', 'silent', 'refused_at_once']
QUEUED_S = 61.0
SCENARIOS = {}


def scenario(name, *, instrument=LONG, first=None, while_queued=None):
    """``first(trader)`` is what stands before the order is asked for (a working stop);
    ``while_queued(trader)`` is what happens to the book while the order waits for the lock."""
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = (function, instrument, first, while_queued)
        return function
    return register


async def _a_working_stop(trader):
    stop = await trader.place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)
    assert stop.is_success(), stop.error


def _direct(trader, contract, action, quantity=None, *, amount=None, limit=None, **more):
    return TraderServiceApi(trader).place_order_simple(
        contract, action, amount, quantity, limit, market_order=limit is None, **more)


def _approve(trader, contract, action, quantity, **more):
    return trader.place_expressive_order(contract, action, quantity, {'order_type': 'MARKET'}, **more)


# --------------------------------------------------------------------------- the exits

@scenario('a plain close')
async def _(trader):
    return [await _direct(trader, LONG, 'SELL', 100)]


@scenario('a partial close at a limit')
async def _(trader):
    return [await _direct(trader, LONG, 'SELL', 60, limit=9.5)]


@scenario('a cover of the short', instrument=SHORT)
async def _(trader):
    return [await _direct(trader, SHORT, 'BUY', 40)]


@scenario('a close beside the operator\'s own working stop', first=_a_working_stop)
async def _(trader):
    return [await _direct(trader, LONG, 'SELL', 100)]


@scenario('an order through zero, direct path')
async def _(trader):
    return [await _direct(trader, LONG, 'SELL', 130)]


@scenario('an order through zero, approve path')
async def _(trader):
    return [await _approve(trader, LONG, 'SELL', 130)]


@scenario('a strategy\'s close')
async def _(trader):
    return [await _approve(trader, LONG, 'SELL', 100, algo_name='orb_audit')]


@scenario('a close that may only reduce, larger than the position')
async def _(trader):
    return [await _direct(trader, LONG, 'SELL', 130, reduce_only=True)]


@scenario('an amount-sized reduction')
async def _(trader):
    return [await _direct(trader, LONG, 'SELL', amount=500.0)]


@scenario('a protective stop for the short', instrument=SHORT)
async def _(trader):
    return [await trader.place_standalone_order(SHORT, 'BUY', 40, 'STP', aux_price=14.0)]


@scenario('a buy onto the long beside its working stop', first=_a_working_stop)
async def _(trader):
    return [await _direct(trader, LONG, 'BUY', 20)]


@scenario('a close whose position halved while it queued',
          while_queued=lambda trader: trader.book_positions.__setitem__(LONG, 50))
async def _(trader):
    return [await _direct(trader, LONG, 'SELL', 100)]


# --------------------------------------------------------------------------- what the broker received

def _run(monkeypatch, tmp_path, name, kind, queued):
    function, instrument, first, while_queued = SCENARIOS[name]
    seen = {}

    async def main(loop):
        use_virtual_monotonic(monkeypatch, loop, runtime_module)
        quotes = Quotes()
        for contract in BOOK:
            quotes.full(contract)
        getattr(quotes, kind)(instrument)
        # how long ONE request for this instrument's quote takes, whoever makes it
        one_request = quotes._script[instrument.conId][0]
        trader = book_trader(BOOK, quotes=quotes, journal_dir=tmp_path)
        try:
            if first is not None:
                await first(trader)
            if queued:
                async def another_order():
                    # ... until a quote read when the order was asked for is 61 s old
                    async with trader.serialized_orders():
                        await asyncio.sleep(0.1 + one_request + QUEUED_S)
                        if while_queued is not None:
                            while_queued(trader)

                ahead = named('ahead', another_order())
                await asyncio.sleep(0.1)
                _held, replies = await asyncio.gather(ahead, named('scenario', function(trader)))
            else:
                replies = await named('scenario', function(trader))
            # A reply is not the end of a placement: a DIRECT order that queued past the 23 s
            # placement deadline was answered UNKNOWN then (D42, the owner's decision 16a) and
            # is placed when its turn comes. What reached the broker is read once it is over.
            await placements_over()
            seen['sent'] = [
                (trade.contract.symbol, str(trade.order.action), float(trade.order.totalQuantity),
                 str(trade.order.orderType), _price(trade.order.lmtPrice), _price(trade.order.auxPrice),
                 str(trade.order.tif), str(trade.order.orderRef or '').split('|')[0])
                for trade in trader.placed]
            seen['cancels'] = [call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list]
            seen['when'] = [when for *_order, when in trader.sent]
            seen['one_request'] = one_request
            seen['placed'] = [bool(reply.is_success()) for reply in replies]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
    return seen


def _price(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if 0 < number < 1e300 else None


CLOSE = ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 'DAY', 'global')
STOP = ('AUDIT', 'SELL', 100.0, 'STP', None, 8.0, 'GTC', '')
OPENING_30 = ('AUDIT', 'SELL', 30.0, 'MKT', None, None, 'DAY')

#: scenario -> (orders at the broker, cancels) in EVERY state, on both trees - unless listed below.
AT_THE_BROKER = {
    'a plain close': ([CLOSE], []),
    'a partial close at a limit': ([('AUDIT', 'SELL', 60.0, 'LMT', 9.5, None, 'DAY', 'global')], []),
    'a cover of the short': ([('SHRT', 'BUY', 40.0, 'MKT', None, None, 'DAY', 'global')], []),
    'a close beside the operator\'s own working stop': ([STOP, CLOSE], [1]),
    'an order through zero, direct path': ([CLOSE, OPENING_30 + ('global',)], []),
    'an order through zero, approve path': (
        [CLOSE[:7] + ('proposal',), OPENING_30 + ('proposal',)], []),
    'a strategy\'s close': ([CLOSE[:7] + ('orb_audit',)], []),
    'a close that may only reduce, larger than the position': ([CLOSE], []),
    'an amount-sized reduction': ([('AUDIT', 'SELL', 50.0, 'MKT', None, None, 'DAY', 'global')], []),
    'a protective stop for the short': ([('SHRT', 'BUY', 40.0, 'STP', None, 14.0, 'GTC', '')], []),
    'a buy onto the long beside its working stop': (
        [STOP, ('AUDIT', 'BUY', 20.0, 'MKT', None, None, 'DAY', 'global')], []),
    'a close whose position halved while it queued': (
        [('AUDIT', 'SELL', 50.0, 'MKT', None, None, 'DAY', 'global')] * 2, []),
}

#: The opening part of these needs a price to be valued at; the rows are the ones that are left
#: when market data gives none it can use. THE SAME ON BOTH TREES: with no usable quote an
#: opening was always refused, and an amount could never be sized.
#: (the direct path values a market order at the side of the book it trades against; the approve
#: path at that side, else the last trade, else the previous close)
NO_USABLE_QUOTE = {
    'an order through zero, direct path': (('last_and_no_book', 'silent', 'refused_at_once'), [CLOSE]),
    'an order through zero, approve path': (('silent', 'refused_at_once'), [CLOSE[:7] + ('proposal',)]),
    'an amount-sized reduction': (('last_and_no_book', 'silent', 'refused_at_once'), []),
    'a buy onto the long beside its working stop': (('last_and_no_book', 'silent', 'refused_at_once'), [STOP]),
    'a close whose position halved while it queued': (
        ('last_and_no_book', 'silent', 'refused_at_once'), [('AUDIT', 'SELL', 50.0, 'MKT', None, None, 'DAY', 'global')]),
}

#: THE ONE DIFFERENCE BETWEEN THE TREES, and it is an OPENING part: queued 61 s with a quote that
#: market data did give, the opening part was valued from a quote read at its turn and placed; it
#: is now refused, because the quote read for it before the lock is older than 60 s and is not
#: read again under the lock. scenario -> the rows on the tree with the unit (the tree before has
#: AT_THE_BROKER's). The reducing part is in both; the working stop is cancelled in neither.
NEWLY_REFUSED = {
    'an order through zero, direct path': [CLOSE],
    'a buy onto the long beside its working stop': [STOP],
}

#: scenario -> the row that is an OPENING part (every other row is an exit, or the stop that
#: stood before the order was asked for).
OPENING_ROW = {
    'an order through zero, direct path': 1,
    'an order through zero, approve path': 1,
    'a buy onto the long beside its working stop': 1,
    'a close whose position halved while it queued': 1,
}

_ONE_REQUEST = {'full': 0.0, 'book_and_no_last': Quotes.BOOK_AND_NO_LAST_S, 'last_and_no_book': Quotes.LAST_AND_NO_BOOK_S,
                'silent': Quotes.SILENT_S, 'refused_at_once': 0.0}

_DIRECT_REDUCTIONS = ('a plain close', 'a partial close at a limit', 'a cover of the short',
                      'a close that may only reduce, larger than the position')


def _when(name, kind, queued, before):
    """The moment each order of the scenario reaches the broker, on the tree before the unit
    (``before``) and on the tree with it - for as many rows as that tree sends.

    ``w``: how long one request for the instrument's quote takes. ``turn``: when the order
    has the lock - at once, or when the order ahead of it lets go (0.1 + w + 61 s).
    ``read``: when a read made before the lock is over AND the order has the lock."""
    w = _ONE_REQUEST[kind]
    turn = 0.1 + w + QUEUED_S if queued else 0.0
    read = turn if queued else w
    if name in _DIRECT_REDUCTIONS:
        # the direct path awaited a snapshot under the lock for every order; a reduction asks for none
        times = [turn + w] if before else [turn]
    elif name == 'a close beside the operator\'s own working stop':
        times = [0.0, turn + w] if before else [0.0, turn]
    elif name == 'an order through zero, direct path':
        # this path always read the quote before it placed the reduction: under the lock, now before it
        times = [turn + w, turn + w] if before else [read, read]
    elif name == 'an order through zero, approve path':
        # the reduction the moment the order has the lock; the opening part's quote under the lock, after it
        times = [turn, turn + w]
    elif name in ('a strategy\'s close', 'a protective stop for the short'):
        times = [turn]
    elif name == 'an amount-sized reduction':
        times = [turn + w] if before else [read]
    elif name == 'a buy onto the long beside its working stop':
        times = [0.0, turn + w] if before else [0.0, read]
    elif name == 'a close whose position halved while it queued':
        # at once nothing moved and it is a plain close; queued, its opening part exists only under the lock
        times = ([turn + w, turn + w] if before else [turn, turn + w]) if queued else ([w] if before else [0.0])
    else:
        raise AssertionError(name)
    return times[:len(_rows(name, kind, queued, before))]


def _rows(name, kind, queued, before):
    sent, _cancels = AT_THE_BROKER[name]
    if name == 'a close whose position halved while it queued' and not queued:
        return [CLOSE]                                  # nothing moved: it is a plain close
    kinds, without = NO_USABLE_QUOTE.get(name, ((), None))
    if kind in kinds:
        return without
    if queued and not before and name in NEWLY_REFUSED:
        return NEWLY_REFUSED[name]
    return sent


def _expected(name, kind, queued):
    return _rows(name, kind, queued, BEFORE), AT_THE_BROKER[name][1]


@pytest.mark.parametrize('queued', [False, True], ids=['at once', 'queued 61 s'])
@pytest.mark.parametrize('kind', MARKET_DATA)
@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_what_reaches_the_broker_is_what_reached_it_before(monkeypatch, tmp_path, name, kind, queued):
    seen = _run(monkeypatch, tmp_path, name, kind, queued)
    sent, cancels = _expected(name, kind, queued)
    assert seen['sent'] == sent
    assert seen['cancels'] == cancels
    assert seen['one_request'] == _ONE_REQUEST[kind]
    assert seen['when'] == pytest.approx(_when(name, kind, queued, BEFORE)), (
        f'when the orders reached the broker: {seen["when"]}')


def test_every_scenario_that_differs_between_the_trees_differs_only_by_an_opening_part():
    """The table itself: what is newly refused is a strict prefix of what was sent, and what
    was dropped is not the first order of its scenario (the exit, or the stop that stays)."""
    for name, now in NEWLY_REFUSED.items():
        before, _cancels = AT_THE_BROKER[name]
        assert now == before[:len(now)] and len(now) == len(before) - 1 >= 1


@pytest.mark.parametrize('queued', [False, True], ids=['at once', 'queued 61 s'])
@pytest.mark.parametrize('kind', MARKET_DATA)
@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_no_exit_reaches_the_broker_later_than_it_did(name, kind, queued):
    """The two columns of ``_when`` - each held to its own tree by the test above, which runs
    on both - compared row by row: every row that is not an opening part is at the broker on
    the tree with the unit, and no later than on the tree before it."""
    rows_before, rows_now = _rows(name, kind, queued, True), _rows(name, kind, queued, False)
    before, now = _when(name, kind, queued, True), _when(name, kind, queued, False)
    opening = OPENING_ROW.get(name)
    exits = [index for index in range(len(rows_before)) if index != opening]
    if not rows_before:
        # an amount that no quote sizes: nothing was sent before, and nothing is now
        assert name == 'an amount-sized reduction' and rows_now == []
        return
    assert exits, name
    for index in exits:
        assert index < len(rows_now) and rows_now[index] == rows_before[index], (
            f'{name}: an exit that was sent is not sent: {rows_before[index]}')
        assert now[index] <= before[index] + 1e-9, (
            f'{name}, {kind}: {rows_now[index]} reaches the broker at {now[index]} s; it was {before[index]} s')
