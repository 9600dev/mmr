"""An order sized from an amount that has no price to be sized at (BUG-134).

`mmr buy X --amount N` / `mmr sell X --amount N` become shares on the side of
the quote the order pays: the ask for a BUY, the bid for a SELL, whatever limit
the order carries. With no such price nothing is sent - before the repair and
after it. What changed is what the operator is told:

* a quote that came without that side (a last trade and no book, IB's -1, a
  one-sided book) was refused in the sizing kernel's words, "price must be a
  finite number > 0, got nan"; it now reads "Cannot size <symbol> from an
  amount: the quote has no <ask|bid> price" - through both doors that size an
  amount (the direct path, and the RPC handler's own sizing under
  require_proposal_approval, behind its prefix);
* an amount at a LIMIT whose snapshot request failed went on with an empty
  quote, after a WARNING that a "quantity-specified" order was being placed,
  and met the same kernel refusal; it is now refused where the amount at the
  market always was - "Cannot size <symbol> from an amount: no market data
  (<why>)" - and no log line says an order is being placed.

Nothing that was sent before is refused, and nothing that was refused is
sent: the second half of this file sends exits - a close, a partial close, an
exit beside a working stop, an order through zero, a strategy's close, by
quantity and by amount - in every state of market data the repair speaks in,
and states what reaches the broker. It holds on the tree before the repair as
it does after it (the statements about TEXT, in the first half, do not).

The Trader, the RPC handler, the executioner, the gate, the journal and the
lock are the real ones (``tests/order_lock_harness.py``); market data and the
broker are fakes on a virtual clock.
"""
import logging
import math

import pytest

from order_lock_harness import (CALLS, FOREIGN, LONG, SHORT, UNHELD, Quotes, book_trader, close_trader, named,
                                quote, run_on_virtual_clock)
from trader.messaging.trader_service_api import TraderServiceApi

NAN = float('nan')
# long 100, short 40, three calls (multiplier 100); nothing in the US listing or the AUD one
BOOK = {LONG: 100, SHORT: -40, CALLS: 3, UNHELD: 0, FOREIGN: 0}


def _quotes(script) -> Quotes:
    """Every instrument fully quoted, then ``script(quotes)``."""
    quotes = Quotes()
    for contract in BOOK:
        quotes.full(contract)
    script(quotes)
    return quotes


def _kind(kind, contract):
    return lambda quotes: getattr(quotes, kind)(contract)


def _by_amount(trader, contract, action, amount, limit=None, quantity=None):
    """`mmr buy --amount` / `mmr sell --amount` as the RPC handler receives it."""
    return TraderServiceApi(trader).place_order_simple(
        contract, action, amount, quantity, limit, market_order=limit is None)


def _by_quantity(trader, contract, action, quantity, limit=None):
    return TraderServiceApi(trader).place_order_simple(
        contract, action, None, quantity, limit, market_order=limit is None)


def _said_placing(caplog) -> list:
    return [record.getMessage() for record in caplog.records if 'quantity-specified' in record.getMessage()]


# --------------------------------------------------------------------------- the quote came, and has no such side

#: (contract, action, amount, limit, the side an amount is sized at)
AMOUNTS = [
    pytest.param(LONG, 'SELL', 500.0, None, 'bid', id='sell 500 worth of the long'),
    pytest.param(LONG, 'SELL', 500.0, 9.5, 'bid', id='sell 500 worth of the long at a limit'),
    pytest.param(SHORT, 'BUY', 250.0, None, 'ask', id='cover 250 worth of the short'),
    pytest.param(CALLS, 'SELL', 250.0, None, 'bid', id='sell 250 worth of the calls'),
    pytest.param(UNHELD, 'BUY', 5_000.0, None, 'ask', id='buy 5,000 worth of the US listing'),
    pytest.param(UNHELD, 'BUY', 5_000.0, 101.0, 'ask', id='buy 5,000 worth of the US listing at a limit'),
    pytest.param(FOREIGN, 'BUY', 3_000.0, None, 'ask', id='buy 3,000 worth of the AUD listing'),
]
#: what IB (and ib_async) put where a price is not: unset, "none", nothing, and two values no market has
NOT_A_PRICE = [pytest.param(value, id=repr(value)) for value in (NAN, None, -1.0, 0.0, math.inf)]


@pytest.mark.parametrize('approval', [False, True], ids=['direct', 'approval required'])
@pytest.mark.parametrize('missing', NOT_A_PRICE)
@pytest.mark.parametrize('contract, action, amount, limit, side', AMOUNTS)
def test_the_refusal_names_the_instrument_and_the_side_of_the_quote_that_is_missing(
        tmp_path, contract, action, amount, limit, side, missing, approval):
    """The other side of the book, a last trade and a close are all there: it
    is the side the amount is sized at, and only that, which is missing."""
    async def main(loop):
        priced = dict(bid=10.0, ask=10.0, last=10.0, close=10.0)
        priced[side] = missing
        trader = book_trader(BOOK, quotes=_quotes(lambda q: q.answers(contract, 0.0, quote(contract, **priced))),
                             journal_dir=tmp_path)
        trader.require_proposal_approval = approval
        try:
            refused = await named('order', _by_amount(trader, contract, action, amount, limit))
            assert not refused.is_success() and trader.sent == [], trader.sent
            told = f'Cannot size {contract.symbol} from an amount: the quote has no {side} price'
            assert str(refused.error).endswith(told), refused.error
            if approval:
                assert str(refused.error) == f'Cannot resolve order quantity: {told}'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('contract, action, amount, limit, side, shares', [
    # 500 at a bid of 9.98 is 50 shares; 250 at an ask of 12.52 is 19; 250 at a bid of 1.20 x 100 is 2 contracts
    pytest.param(LONG, 'SELL', 500.0, None, 'bid', 50.0, id='sell 500 worth of the long'),
    pytest.param(LONG, 'SELL', 500.0, 9.5, 'bid', 50.0, id='sell 500 worth of the long at a limit'),
    pytest.param(SHORT, 'BUY', 250.0, 12.6, 'ask', 19.0, id='cover 250 worth of the short at a limit'),
    pytest.param(CALLS, 'SELL', 250.0, 1.1, 'bid', 2.0, id='sell 250 worth of the calls at a limit'),
])
def test_the_one_side_an_amount_is_sized_at_is_enough(tmp_path, contract, action, amount, limit, side, shares):
    """A one-sided book with the side the order pays: sized and sent, as it
    always was. The named refusal asks about that one side - a rule that
    wanted a whole book would turn away exits that go out today."""
    async def main(loop):
        from order_lock_harness import _PRICES
        bid, ask, _last, _close = _PRICES[contract.conId]
        only = quote(contract, **{side: bid if side == 'bid' else ask})
        trader = book_trader(BOOK, quotes=_quotes(lambda q: q.answers(contract, 0.0, only)), journal_dir=tmp_path)
        try:
            placed = await named('order', _by_amount(trader, contract, action, amount, limit))
            assert placed.is_success(), placed.error
            assert [order[:3] for order in trader.sent] == [(action, shares, contract.conId)]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- the quote did not come: an amount at a limit

@pytest.mark.parametrize('kind, why', [
    pytest.param('refused_at_once', 'errorCode: 10197', id='refused at once (10197)'),
    pytest.param('silent', 'No market data received for', id='silent for 15 s'),
])
@pytest.mark.parametrize('contract, action, amount, limit', [
    pytest.param(LONG, 'SELL', 500.0, 9.5, id='sell 500 worth of the long at a limit'),
    pytest.param(SHORT, 'BUY', 250.0, 12.6, id='cover 250 worth of the short at a limit'),
    pytest.param(UNHELD, 'BUY', 5_000.0, 101.0, id='buy 5,000 worth of the US listing at a limit'),
])
def test_an_amount_at_a_limit_whose_snapshot_fails_is_refused_there_and_no_log_says_it_is_being_placed(
        tmp_path, caplog, contract, action, amount, limit, kind, why):
    """It is sized on the quote like an amount at the market, so it needs the
    quote like an amount at the market - and is told so in the same words."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(_kind(kind, contract)), journal_dir=tmp_path)
        try:
            with caplog.at_level(logging.WARNING):
                refused = await named('order', _by_amount(trader, contract, action, amount, limit))
            assert not refused.is_success() and trader.sent == [], trader.sent
            assert f'Cannot size {contract.symbol} from an amount: no market data (' in str(refused.error)
            assert why in str(refused.error), refused.error
            assert _said_placing(caplog) == [], 'a log line says an order is being placed, and none is'
            # one request, and nothing waited after it: where the refusal is made costs no time.
            # The request is made before the order takes the account order lock (the owner's
            # decision 16a, D41): the order is answered when it is over, and the lock - which
            # this request held for all of its 15 s until then - is held for none of it.
            assert trader.quotes.asked == [(contract.conId, 0.0)]
            assert loop.time() == (Quotes.SILENT_S if kind == 'silent' else 0.0)
            assert trader.lock.held_for('order') == 0.0
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('limit', [None, 9.5], ids=['market', 'limit'])
@pytest.mark.parametrize('amount', [None, 500.0], ids=['a quantity', 'a quantity and an amount'])
def test_an_exit_that_states_its_quantity_needs_no_quote_whatever_else_it_states(tmp_path, caplog, limit, amount):
    """The rule turns on the order having no quantity, not on its carrying an
    amount: a quantity-stated exit goes out with market data dark.

    Revised with the owner's decision 16a (D41): no quote is asked for an
    order that states its quantity and only reduces, so there is no failed
    snapshot to speak of and the WARNING that it is "placed without one" is
    not said. (Until then one request was made, under the lock, and that line
    was logged once.)"""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(_kind('refused_at_once', LONG)), journal_dir=tmp_path)
        try:
            with caplog.at_level(logging.WARNING):
                placed = await named('exit', _by_amount(trader, LONG, 'SELL', amount, limit, quantity=60))
            assert placed.is_success(), placed.error
            assert trader.sent == [('SELL', 60.0, LONG.conId, 0.0)]
            assert _said_placing(caplog) == [] and trader.quotes.asked == []
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('amount', [None, 0.0], ids=['no amount', 'an amount of 0'])
def test_an_order_that_states_neither_a_quantity_nor_an_amount_is_not_told_about_an_amount(tmp_path, amount):
    """At a limit with market data dark it keeps the refusal it had: there is
    no amount that could not be sized."""
    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(_kind('refused_at_once', LONG)), journal_dir=tmp_path)
        try:
            refused = await named('order', _by_amount(trader, LONG, 'SELL', amount, 9.5))
            assert not refused.is_success() and trader.sent == []
            assert 'equity_amount or quantity need to be specified' in str(refused.error), refused.error
            assert 'from an amount' not in str(refused.error)
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- exits, and what reaches the broker
#
# Every exit below is sent in every state of market data the repair speaks in.
# The table says what reaches the broker - which orders, and when on the
# loop's clock - and it is the same table on the tree before the repair: this
# section passes there unchanged (checked on a scratch worktree of the base
# when the repair was made). A difference here is an exit refused, delayed or
# resized, not a wording.

async def _strategy_close(trader):
    return await trader.place_expressive_order(LONG, 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_audit')


#: name -> (how it is sent, the instrument whose market data is in the state, what it becomes on a full quote)
EXITS = {
    'a close of the long, by quantity': (
        lambda t: _by_quantity(t, LONG, 'SELL', 100), LONG, [('SELL', 100.0, 100)]),
    'a partial close at a limit, by quantity': (
        lambda t: _by_quantity(t, LONG, 'SELL', 60, 9.5), LONG, [('SELL', 60.0, 100)]),
    'a partial close, by amount': (
        lambda t: _by_amount(t, LONG, 'SELL', 500.0), LONG, [('SELL', 50.0, 100)]),
    'a partial close at a limit, by amount': (
        lambda t: _by_amount(t, LONG, 'SELL', 500.0, 9.5), LONG, [('SELL', 50.0, 100)]),
    'a partial cover at a limit, by amount': (
        lambda t: _by_amount(t, SHORT, 'BUY', 250.0, 12.6), SHORT, [('BUY', 19.0, 200)]),
    'a sale of calls, by amount': (
        lambda t: _by_amount(t, CALLS, 'SELL', 250.0), CALLS, [('SELL', 2.0, 500)]),
    'a close beside a working stop, by quantity': (
        lambda t: _by_quantity(t, LONG, 'SELL', 100), LONG, [('SELL', 100.0, 100), ('SELL', 100.0, 100)]),
    'a partial close beside a working stop, by amount': (
        lambda t: _by_amount(t, LONG, 'SELL', 500.0), LONG, [('SELL', 100.0, 100), ('SELL', 50.0, 100)]),
    'a sale through zero, by quantity': (
        lambda t: _by_quantity(t, LONG, 'SELL', 130), LONG, [('SELL', 100.0, 100), ('SELL', 30.0, 100)]),
    'a sale through zero, by amount': (
        lambda t: _by_amount(t, LONG, 'SELL', 1_500.0), LONG, [('SELL', 100.0, 100), ('SELL', 50.0, 100)]),
    "a strategy's close": (
        _strategy_close, LONG, [('SELL', 100.0, 100)]),
}
BY_AMOUNT = {name for name in EXITS if name.endswith('by amount')}
#: these two are sent beside a protective stop over the whole long that is already working (the first order listed)
BESIDE_A_STOP = {name for name in EXITS if 'beside a working stop' in name}
#: the state of market data -> (how long ONE request for a quote takes, is there a side to size an amount at)
MARKET_DATA = {
    'full': (0.0, True),
    'book_and_no_last': (Quotes.BOOK_AND_NO_LAST_S, True),
    'last_and_no_book': (Quotes.LAST_AND_NO_BOOK_S, False),
    'late_first_tick': (Quotes.LATE_FIRST_TICK_S, False),
    'refused_at_once': (0.0, False),
    'silent': (Quotes.SILENT_S, False),
}


def _observed(tmp_path, name, kind):
    """What the fake broker received for the exit ``name`` with its instrument's
    market data in the state ``kind``: the reply, the orders in the order they
    arrived, the requests for a quote, how long the lock was held, the time it
    all took, and how many cancels were asked for."""
    send, contract, _sized = EXITS[name]

    async def main(loop):
        trader = book_trader(BOOK, quotes=_quotes(_kind(kind, contract)), journal_dir=tmp_path)
        try:
            if name in BESIDE_A_STOP:
                stop = await trader.place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)
                assert stop.is_success(), stop.error
            cancels_before = trader.client.ib.cancelOrder.call_count
            reply = await named('exit', send(trader))
            return dict(success=reply.is_success(), error=str(reply.error or ''),
                        sent=[tuple(order) for order in trader.sent], asked=list(trader.quotes.asked),
                        held=trader.lock.held_for('exit'), took=loop.time(),
                        cancels=trader.client.ib.cancelOrder.call_count - cancels_before,
                        working=sorted((t.order.orderType, float(t.order.totalQuantity), t.orderStatus.status)
                                       for t in trader.client.ib.openTrades()))
        finally:
            close_trader(trader)

    return run_on_virtual_clock(main)


@pytest.mark.parametrize('kind', sorted(MARKET_DATA))
@pytest.mark.parametrize('name', sorted(EXITS))
def test_what_reaches_the_broker_for_an_exit_in_each_state_of_market_data(tmp_path, name, kind):
    _send, _contract, sized = EXITS[name]
    one_request, a_side_to_size_at = MARKET_DATA[kind]
    seen = _observed(tmp_path, name, kind)
    orders = [order[:3] for order in seen['sent']]
    stop = [('SELL', 100.0, 100)] if name in BESIDE_A_STOP else []

    if name not in BY_AMOUNT:
        # An exit that states its quantity goes out whatever market data does. (Through zero, the
        # reducing 100 goes; the 30 that would open a short need a price and go only with one.)
        expected = sized if (a_side_to_size_at or 'through zero' not in name) else sized[:1]
        assert orders == expected, f'{name} with market data {kind}: {seen}'
    elif a_side_to_size_at:
        assert seen['success'] and orders == sized, f'{name} with market data {kind}: {seen}'
    else:
        # An amount with no price to be sized at: nothing is sent, and nothing is cancelled for it -
        # the stop that was working is working.
        assert not seen['success'] and orders == stop, f'{name} with market data {kind}: {seen}'
        assert seen['cancels'] == 0
        assert seen['working'] == ([('STP', 100.0, 'Submitted')] if stop else []), seen['working']
    # ... and when: every order of the exit is at the broker when its ONE request for a quote is over
    # (the strategy's close asks for none), and the lock is held no longer than that.
    assert all(when <= one_request for *_order, when in seen['sent']), seen['sent']
    assert len(seen['asked']) <= 1 and seen['held'] <= one_request and seen['took'] <= one_request, seen
