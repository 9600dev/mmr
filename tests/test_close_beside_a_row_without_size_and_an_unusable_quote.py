"""OPEN, FOR THE OWNER: a close whose position row states NO SIZE when the order is classified
is judged on its quote as an opening - and refused on a quote no opening may use.

Found 2026-12-16 in the independent review of the places where two fix units were merged by
hand (C13 / BUG-180 with D41 / BUG-66 and D60 / BUG-64 in ``Trader._place_order_simple`` and
``Trader._place_expressive_order``). Nothing in this file is a decision; it states what the
system does today and what it did before, so that neither can change unnoticed.

The opening-only branch of both order paths also holds a physical close: the exit classifier
fails closed, and a position row that states no size - what MMR's cache serves before a
connection's first positions sync - counts 0.0 there, so the sale of that holding is "not an
exit". Two rules of that branch ask whether the server has READ the order as opening, and
answer differently for that row:

* the class of an opening's refusal (C13): a row with no size is NOT a read
  (``Trader._read_as_opening``; owner decision 72, "what a position read that FAILS already
  gives");
* the quote an opening is valued on (D60; owner decision 7 and the answer Q05 of
  2026-12-15): an order whose position read FAILED is not judged ("it may be a close"), but
  a row with no size is noted as a read of 0.0 (``Trader._position_was_read_for``), so that
  close IS judged.

TODAY (held green below): 100 held, the row without a size when SELL 100 is classified and
with it from the placement's first wait (the margin preview), the quote halted or seven
hours old: nothing is sent, the reply is 'no quote this opening can be sized or valued on',
and the request is filed REJECTED - final for that request id; a new request, made once the
row states its size, is an exit and goes out. BEFORE the quote rule (measured on the tree
before D60 and on the tree before D41) the same SELL 100 was placed in every one of these
cells. While the row states no size through the whole request nothing is sent on any tree.

WHY IT IS NOT REPAIRED HERE. Two repairs were written and measured, and each re-allows
openings that today's tree refuses, which is the owner's to weigh against the first rule:

* the note says "not read" for such a row (one line in ``Trader._signed_position``): the
  close goes out; and 29 measured cells of REAL openings beside such a row are sent on an
  unusable quote again, as before D60 - a market BUY valued at a stale price by the
  concentration check and the turnover cap, an amount sized at twice its value, an approved
  amount matched at a stale price, a direct order that says market and states a limit
  (decision 6), and for a currency pair (no concentration check) a keyless BUY valued below
  the approver tier on a seven-hour-old quote;
* the same with a LATE judgement once a read states the size: 13 of the 29 remain, at the
  cost of a judgement made after a wait and one more position read on that path.

The strict expected failure below is the close going out. It is removed by the repair the
owner chooses, together with the cells that state what that repair costs.

The real Trader, executioner, gate, coordinator and durable intent journal run throughout
(``tests/staged_broker.py``); only the broker and market data are fakes.
"""
from __future__ import annotations

import datetime as dt
import math
import time
from types import SimpleNamespace

import pytest
from ib_async import Position

import staged_broker
from staged_broker import staged_stack

INTENT = 'the-exit'
MARKET = {'order_type': 'MARKET'}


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


def _rows_state_no_size_until_the_margin_preview(stack, afterwards='held'):
    """Every position read answers the instrument's row with NO size until the placement's
    first wait after classification; then ``afterwards``: the row with its size ('held'), or
    still none ('no size')."""
    trader = stack.trader
    real_read, real_margin = trader.get_positions, trader.margin_checks
    state = {'what': 'no size'}

    def read():
        rows = real_read()
        if state['what'] == 'held':
            return rows
        return [Position(row.account, row.contract, None, row.avgCost) for row in rows]

    async def margin_checks(*args, **kwargs):
        state['what'] = afterwards
        return await real_margin(*args, **kwargs)

    trader.get_positions = read
    trader.margin_checks = margin_checks
    return lambda: state.__setitem__('what', 'held')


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


@pytest.mark.asyncio
@pytest.mark.parametrize('quote', list(UNUSABLE))
@pytest.mark.parametrize('limit', [None, 9.5])
@pytest.mark.parametrize('path', list(ASKED))
async def test_today_a_close_whose_row_states_its_size_during_the_waits_is_refused_on_a_quote_no_opening_may_use(
        tmp_path, path, limit, quote):
    """TODAY, to the letter: nothing reaches the broker, nothing is cancelled, the refusal is
    the quote's, and the request is filed REJECTED with no order."""
    stack = staged_stack(tmp_path, held=100, other_held=30, gate=True)
    try:
        _quotes_are(stack, UNUSABLE[quote])
        _rows_state_no_size_until_the_margin_preview(stack)

        reply = await ASKED[path](stack, 'SELL', 100, limit)

        assert not reply.is_success()
        assert 'no quote this opening can be sized or valued on' in str(reply.error), reply.error
        assert stack.broker.sent == [] and stack.broker.cancels == []
        assert stack.journal(INTENT)['status'] == 'REJECTED'
    finally:
        stack.close()


@pytest.mark.xfail(strict=True, reason=(
    'OPEN, for the owner (found 2026-12-16, review of the hand-made merges; D60 / BUG-64 beside C13 / BUG-180): '
    'a close whose position row states no size when it is classified, and its size from the first wait, is '
    'refused on a quote no opening may use. Before D60 this SELL 100 was placed. Both measured repairs re-allow '
    'openings on an unusable quote beside such a row (see the head of this file): the choice is the owner\'s.'))
@pytest.mark.asyncio
@pytest.mark.parametrize('quote', list(UNUSABLE))
@pytest.mark.parametrize('limit', [None, 9.5])
@pytest.mark.parametrize('path', list(ASKED))
async def test_finding_a_close_whose_row_states_its_size_during_the_waits_goes_out_on_a_quote_no_opening_may_use(
        tmp_path, path, limit, quote):
    """What the tree before the quote rule did, and what the first rule asks for: the order
    is the close of the holding, and it is placed whatever the quote says of itself."""
    stack = staged_stack(tmp_path, held=100, other_held=30, gate=True)
    try:
        _quotes_are(stack, UNUSABLE[quote])
        _rows_state_no_size_until_the_margin_preview(stack)

        reply = await ASKED[path](stack, 'SELL', 100, limit)

        assert reply.is_success(), reply.error
        assert _rows(stack.broker.sent) == [('SELL', 100.0, 'LMT' if limit else 'MKT')]
        assert stack.broker.cancels == []
        assert stack.journal(INTENT)['status'] == 'SUBMITTED'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('quote', list(UNUSABLE))
@pytest.mark.parametrize('path', list(ASKED))
async def test_the_same_close_while_the_row_still_states_no_size_sends_nothing(tmp_path, path, quote):
    """On every tree (owner decision 72: a row with no size is unknown for opens): while no
    read states the size, the order is refused and nothing is sent or cancelled. Only the
    WORDS differ between the trees - the quote's today, the concentration check's before the
    quote rule - and they are not held here."""
    stack = staged_stack(tmp_path, held=100, other_held=30, gate=True)
    try:
        _quotes_are(stack, UNUSABLE[quote])
        _rows_state_no_size_until_the_margin_preview(stack, afterwards='no size')

        reply = await ASKED[path](stack, 'SELL', 100, None)

        assert not reply.is_success()
        assert stack.broker.sent == [] and stack.broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('quote', list(UNUSABLE))
@pytest.mark.parametrize('path', list(ASKED))
async def test_an_order_the_server_has_read_as_opening_is_refused_for_its_quote(tmp_path, path, quote):
    """The control: nothing held and every row read - SELL 100 opens a short, and the quote
    it would be valued on is not one an opening may use. Refused for the quote; nothing sent."""
    stack = staged_stack(tmp_path, held=0, other_held=30, gate=True)
    try:
        _quotes_are(stack, UNUSABLE[quote])

        reply = await ASKED[path](stack, 'SELL', 100, None)

        assert not reply.is_success()
        assert 'no quote this opening can be sized or valued on' in str(reply.error), reply.error
        assert stack.broker.sent == [] and stack.broker.cancels == []
    finally:
        stack.close()
