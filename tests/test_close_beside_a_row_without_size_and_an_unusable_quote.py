"""A close whose position row states NO SIZE when it is asked, beside a quote no opening may use.

Found 2026-12-16 in the independent review of the places where two fix units were merged by
hand (C13 / BUG-180 with D41 / BUG-66 and D60 / BUG-64 in ``Trader._place_order_simple`` and
``Trader._place_expressive_order``), and held here as found until the owner answered it the
same day (answer A: "Wait 2 s, then as today"; the bound is 3 s since his decision of
2026-12-19).

WHAT WAS FOUND. The opening-only branch of both order paths also holds a physical close: the
exit classifier fails closed, and a position row that states no size - what MMR's cache serves
before a connection's first positions sync - counts 0.0 there, so the sale of that holding is
"not an exit". Two rules of that branch ask whether the server has READ the order as opening,
and answer differently for that row:

* the class of an opening's refusal (C13): a row with no size is NOT a read
  (``Trader._read_as_opening``; owner decision 72, "what a position read that FAILS already
  gives");
* the quote an opening is valued on (D60; owner decision 7 and the answer Q05 of
  2026-12-15): an order whose position read FAILED is not judged ("it may be a close"), but
  a row with no size is noted as a read of 0.0 (``Trader._position_was_read_for``), so that
  close IS judged.

So, with 100 held, the row without a size when SELL 100 was classified and the quote halted or
seven hours old: nothing was sent, the reply was 'no quote this opening can be sized or valued
on', and the request was filed REJECTED - final for that request id. Before the quote rule the
same SELL 100 was placed. Two repairs of the two rules were measured and neither landed: each
re-allowed real openings on an unusable quote beside such a row (29 measured cells; 13 with a
late judgement).

WHAT THE OWNER DECIDED, AND WHAT IS HELD HERE NOW. Neither rule is changed. An order whose
classifier read met a row with no size WAITS - before the account order lock, at most
``Trader.POSITION_PICTURE_WAIT_S`` (3.0 s) - for the row to state its size, and is then judged
afresh exactly as before (``tests/test_order_waits_for_the_position_picture.py`` has the rule):

1. the size comes a moment later (0.3 s): the close is an EXIT when it is judged, and goes
   out whatever the quote says of itself - the twelve cells that were this file's strict
   expected failures, now ordinary tests;
2. the size comes only after the bound (staged, as this file always staged it, at the
   placement's first wait under the lock - the margin preview): everything is as it was found,
   to the letter, 3.0 s later. Nothing is sent or cancelled, the refusal is the quote's, the
   request is filed REJECTED;
3. the size never comes: nothing is sent, as on every tree;
4. the control: an order the server has READ as opening is refused for its quote, at once.

The real Trader, executioner, gate, coordinator and durable intent journal run throughout
(``tests/staged_broker.py``), on a virtual clock (``tests/order_lock_harness.py``); only the
broker and market data are fakes.
"""
from __future__ import annotations

import datetime as dt
import math
import time
from types import SimpleNamespace

import pytest
from ib_async import Position

import staged_broker
from order_lock_harness import run_on_virtual_clock
from staged_broker import staged_stack
from trader.trading.trading_runtime import Trader

INTENT = 'the-exit'
MARKET = {'order_type': 'MARKET'}
BOUND = Trader.POSITION_PICTURE_WAIT_S
A_MOMENT = 0.3
AT_THE_MARGIN_PREVIEW = 'the margin preview'


def _halted(quote):
    quote.time = dt.datetime.fromtimestamp(time.time(), dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 1, 1.0, math.nan


def _seven_hours_old(quote):
    quote.time = dt.datetime.fromtimestamp(time.time() - 7 * 3_600, dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 1, math.nan, math.nan


UNUSABLE = {'halted': _halted, 'seven hours old': _seven_hours_old}


def _quotes_are(stack, state):
    broker = stack.broker

    def read(contract, *args, **kwargs):
        quote = SimpleNamespace(**vars(broker.quotes[int(contract.conId)]))
        state(quote)
        return quote

    stack.trader.client.get_snapshot.side_effect = read


def _rows_state_no_size(stack, loop, until):
    """Every position read answers the instrument's row with NO size until ``until``: a number
    of seconds of the loop's clock from now (a moment later: the cache has been replaced by the
    live rows), ``AT_THE_MARGIN_PREVIEW`` (the placement's first wait after classification,
    under the order lock - after the order's wait for the picture has given up), or None:
    never."""
    trader = stack.trader
    real_read, real_margin = trader.get_positions, trader.margin_checks
    state = {'sized': False}

    def read():
        rows = real_read()
        if state['sized']:
            return rows
        return [Position(row.account, row.contract, None, row.avgCost) for row in rows]

    async def margin_checks(*args, **kwargs):
        if until == AT_THE_MARGIN_PREVIEW:
            state['sized'] = True
        return await real_margin(*args, **kwargs)

    trader.get_positions = read
    trader.margin_checks = margin_checks
    if isinstance(until, float):
        loop.call_later(until, lambda: state.__setitem__('sized', True))


def _direct(stack, action, quantity, limit):
    return stack.api.place_order_simple(
        staged_broker.audit(), action, None, quantity, limit, market_order=limit is None, algo_name='manual',
        client_intent_id=INTENT)


def _approve(stack, action, quantity, limit, owner):
    spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else MARKET
    return stack.api.place_expressive_order(
        staged_broker.audit(), action, quantity, dict(spec), algo_name=owner, client_intent_id=INTENT)


ASKED = {
    'the direct door': lambda stack, action, quantity, limit: _direct(stack, action, quantity, limit),
    "the approve path, the operator's": lambda stack, action, quantity, limit: _approve(
        stack, action, quantity, limit, 'manual'),
    "the approve path, a strategy's close": lambda stack, action, quantity, limit: _approve(
        stack, action, quantity, limit, 'orb_audit'),
}


def _rows(records):
    return [(record.action, record.quantity, record.order_type) for record in records]


def _asked(tmp_path, path, limit, quote, *, held=100, size_until=None, rows_without_size=True):
    """SELL 100 through ``path`` in the staged state: (reply, sent, cancels, the request's
    journal row, the seconds of the loop's clock the call took)."""
    async def main(loop):
        stack = staged_stack(tmp_path, held=held, other_held=30, gate=True)
        try:
            # A connection in force, its set-up complete: what Trader.connect() leaves behind,
            # and what every state an order waits in is a state of.
            trader = stack.trader
            trader._setup_owed = True
            trader._setup_complete_ib = trader._positions_synced_ib = trader.client.ib
            _quotes_are(stack, UNUSABLE[quote])
            if rows_without_size:
                _rows_state_no_size(stack, loop, size_until)

            reply = await ASKED[path](stack, 'SELL', 100, limit)

            return reply, _rows(stack.broker.sent), list(stack.broker.cancels), stack.journal(INTENT), loop.time()
        finally:
            stack.close()

    return run_on_virtual_clock(main)


@pytest.mark.parametrize('quote', list(UNUSABLE))
@pytest.mark.parametrize('limit', [None, 9.5])
@pytest.mark.parametrize('path', list(ASKED))
def test_a_close_whose_row_states_its_size_a_moment_later_goes_out_on_a_quote_no_opening_may_use(
        tmp_path, path, limit, quote):
    """What the tree before the quote rule did, and what the first rule asks for: the order is
    the close of the holding, and it is placed whatever the quote says of itself. It waits the
    moment for the size - before the order lock - and is an exit when it is judged."""
    reply, sent, cancels, filed, took = _asked(tmp_path, path, limit, quote, size_until=A_MOMENT)

    assert reply.is_success(), reply.error
    assert sent == [('SELL', 100, 'LMT' if limit else 'MKT')]
    assert cancels == []
    assert filed['status'] == 'SUBMITTED'
    assert took == pytest.approx(A_MOMENT)


@pytest.mark.parametrize('quote', list(UNUSABLE))
@pytest.mark.parametrize('limit', [None, 9.5])
@pytest.mark.parametrize('path', list(ASKED))
def test_a_close_whose_row_states_its_size_only_after_the_bound_is_refused_on_its_quote_as_before(
        tmp_path, path, limit, quote):
    """AS IT WAS FOUND, to the letter, after exactly the bound: the row states no size while
    the order waits its 3.0 s and when it is classified, and its size from the placement's
    first wait under the lock. Nothing reaches the broker, nothing is cancelled, the refusal is
    the quote's, and the request is filed REJECTED with no order."""
    reply, sent, cancels, filed, took = _asked(tmp_path, path, limit, quote, size_until=AT_THE_MARGIN_PREVIEW)

    assert not reply.is_success()
    assert 'no quote this opening can be sized or valued on' in str(reply.error), reply.error
    assert sent == [] and cancels == []
    assert filed['status'] == 'REJECTED'
    assert took == BOUND


@pytest.mark.parametrize('quote', list(UNUSABLE))
@pytest.mark.parametrize('path', list(ASKED))
def test_the_same_close_while_the_row_still_states_no_size_sends_nothing(tmp_path, path, quote):
    """On every tree (owner decision 72: a row with no size is unknown for opens): while no
    read states the size, the order is refused and nothing is sent or cancelled - after the
    bound, here. Only the WORDS differ between the trees - the quote's today, the concentration
    check's before the quote rule - and they are not held here."""
    reply, sent, cancels, _filed, took = _asked(tmp_path, path, None, quote, size_until=None)

    assert not reply.is_success()
    assert sent == [] and cancels == []
    assert took == BOUND


@pytest.mark.parametrize('quote', list(UNUSABLE))
@pytest.mark.parametrize('path', list(ASKED))
def test_an_order_the_server_has_read_as_opening_is_refused_for_its_quote(tmp_path, path, quote):
    """The control: nothing held and every row read - SELL 100 opens a short, and the quote
    it would be valued on is not one an opening may use. Refused for the quote, at once;
    nothing sent."""
    reply, sent, cancels, _filed, took = _asked(tmp_path, path, None, quote, held=0, rows_without_size=False)

    assert not reply.is_success()
    assert 'no quote this opening can be sized or valued on' in str(reply.error), reply.error
    assert sent == [] and cancels == []
    assert took == 0.0
