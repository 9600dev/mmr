"""An order that is "opening" only because its position could not be READ is not judged on
its quote: it goes on as it did before "the server places no opening part that was sized or
valued on an unusable quote" (D60; owner decision 7 of 2026-12-13).

The classifier fails closed: an order whose position read fails is gated like an opening
(``split_for_order`` answers "the whole quantity opens", ``order_reduces_exposure`` answers
False). Such an order may be a CLOSE. Before the unit it was valued on whatever quote there
was, went on to the gates, and - once the position could be read again, a moment later, at
the next classifier on its way - reached the broker as the exit it is. The owner's answer is
about openings ("openings only"); what happens to an order nobody has read as one is a state
the answer does not cover (N8 of the unit's brief), and a state the answer does not cover
keeps the behaviour it had.

So the judgement of the quote is made only for an order whose position WAS read: each place
that judges asks, in the same synchronous stretch as its classification, what that
classification's own read of the position said (``Trader._position_was_read_for``; no read
is added - one more read would change which read of a placement is the gate's). Where that
read failed, nothing is judged and the order is valued and gated exactly as before.

Every row here is a close of a holding of 740 AUDIT sent through the real stack (the RPC
handlers, the Trader, the executioner, the gates, the durable intent journal; the broker is a
recording fake) while the position cannot be read at classification, on a quote no opening
may be sized or valued on. The expected rows are what the tree before the unit sent
(``e5c4d787``; the file runs on either tree).
"""

from __future__ import annotations

import datetime as dt
import math
import time
from types import SimpleNamespace

import pytest

import staged_broker
from staged_broker import staged_stack
from trader.trading.trading_runtime import Trader

HELD = 740
#: the tree has the unit (it adds this reader)
WITH_THE_UNIT = hasattr(Trader, '_opening_quote')
TIER = 9_100.0                # over 740 at the staged prices: a keyless order of that size needs no key


# --------------------------------------------------------------------------- the quote
def _seven_hours_old(quote):
    quote.time = dt.datetime.fromtimestamp(time.time() - 7 * 3_600, dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 1, math.nan, math.nan


def _frozen(quote):
    quote.time = dt.datetime.fromtimestamp(time.time(), dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 2, math.nan, math.nan


def _halted(quote):
    quote.time = dt.datetime.fromtimestamp(time.time(), dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 1, 1.0, math.nan


def _says_nothing_about_itself(quote):
    """Prices and nothing else: no receive time, no market-data type, no halt field."""


QUOTE_STATES = {
    'seven hours old': _seven_hours_old,
    'frozen': _frozen,
    'halted': _halted,
    'says nothing about itself': _says_nothing_about_itself,
}


def _quotes_are(stack, state):
    broker = stack.broker

    def read(contract, *args, **kwargs):
        staged = broker.quotes.get(int(getattr(contract, 'conId', 0) or 0))
        if staged is None:
            raise ConnectionError(f'no market data for {getattr(contract, "symbol", "?")}')
        quote = SimpleNamespace(**vars(staged))
        state(quote)
        return quote

    stack.trader.client.get_snapshot.side_effect = read


# --------------------------------------------------------------------------- the position read
class _Positions:
    """The position read of the stack, which fails while ``dark`` is set."""

    def __init__(self, stack):
        self.dark = False
        self.reads = 0
        self._real = stack.trader.get_positions
        stack.trader.get_positions = self._read

    def _read(self):
        self.reads += 1
        if self.dark is True or (isinstance(self.dark, int) and not isinstance(self.dark, bool)
                                 and self.reads <= self.dark):
            raise RuntimeError('positions unreadable')
        return self._real()


def _readable_from(target, name, positions, *, dark_inside=False):
    """From the moment ``target.name`` is entered the position can be read again (or, with
    ``dark_inside``, cannot be read for as long as that call lasts)."""
    real = getattr(target, name)

    async def entered(*args, **kwargs):
        positions.dark = dark_inside
        try:
            return await real(*args, **kwargs)
        finally:
            positions.dark = False

    setattr(target, name, entered)


def _direct(stack, quantity, *, limit=None, amount=None):
    return stack.api.place_order_simple(
        staged_broker.audit(), 'SELL', amount, quantity, limit, market_order=limit is None,
        client_intent_id='the-close')


def _approve(stack, spec, *, owner='manual'):
    return stack.api.place_expressive_order(
        staged_broker.audit(), 'SELL', float(HELD), dict(spec), algo_name=owner, client_intent_id='the-close')


# name -> (how the position read fails, the close, what reaches the broker)
def _unread_until_the_executioner(stack, positions):
    """Direct path: unreadable at the look before the lock and at the split under it;
    readable when the executioner classifies the order."""
    positions.dark = True
    _readable_from(stack.trader.executioner, 'place_order', positions)


def _unread_twice(stack, positions):
    """Direct path, by count: the first two reads of the placement fail - the look before
    the lock and the split under it - and the third, the executioner's own classification,
    answers. (The count is the tree's before the unit: the unit adds no read.)"""
    positions.dark = 2


def _unread_until_the_margin_preview(stack, positions):
    """Approve path: unreadable at the look, the split and the classification; readable from
    the first thing the opening branch waits for."""
    positions.dark = True
    _readable_from(stack.trader, 'margin_checks', positions)


def _unread_at_the_tier_as_well(stack, positions):
    """... and unreadable again for as long as the approver tier is asked."""
    _unread_until_the_margin_preview(stack, positions)
    _readable_from(stack.trader, 'enforce_approver_tier', positions, dark_inside=True)
    stack.trader.approver_required_above_usd, stack.trader.approver_key = TIER, 'a-key-nobody-sends'


def _unread_at_the_tier_of_the_direct_path(stack, positions):
    """Direct path: unreadable until the executioner, readable while it classifies the order
    (an exit), unreadable again for as long as the approver tier is asked."""
    _unread_until_the_executioner(stack, positions)
    _readable_from(stack.trader, 'enforce_approver_tier', positions, dark_inside=True)
    stack.trader.approver_required_above_usd, stack.trader.approver_key = TIER, 'a-key-nobody-sends'


CLOSES = {
    'direct, a close at the market': (
        _unread_until_the_executioner, lambda stack: _direct(stack, HELD), ('SELL', 740.0, 'MKT')),
    'direct, a close at the market, the first two reads failing': (
        _unread_twice, lambda stack: _direct(stack, HELD), ('SELL', 740.0, 'MKT')),
    'direct, a close given as an amount': (
        _unread_until_the_executioner, lambda stack: _direct(stack, None, amount=2_300.0), ('SELL', 230.0, 'MKT')),
    'direct, a close at a limit, the tier on': (
        _unread_at_the_tier_of_the_direct_path, lambda stack: _direct(stack, HELD, limit=9.6),
        ('SELL', 740.0, 'LMT')),
    'approve path, a close at the market': (
        _unread_until_the_margin_preview, lambda stack: _approve(stack, {'order_type': 'MARKET'}),
        ('SELL', 740.0, 'MKT')),
    "approve path, a strategy's close at a limit": (
        _unread_until_the_margin_preview,
        lambda stack: _approve(stack, {'order_type': 'LIMIT', 'limit_price': 9.6}, owner='orb_audit'),
        ('SELL', 740.0, 'LMT')),
    'approve path, a close at a limit, the tier on': (
        _unread_at_the_tier_as_well, lambda stack: _approve(stack, {'order_type': 'LIMIT', 'limit_price': 9.6}),
        ('SELL', 740.0, 'LMT')),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(QUOTE_STATES))
@pytest.mark.parametrize('name', list(CLOSES))
async def test_a_close_whose_position_could_not_be_read_goes_out_as_it_did_before(tmp_path, name, state):
    unread, close, expected = CLOSES[name]
    stack = staged_stack(tmp_path, held=HELD, other_held=30, gate=True)
    try:
        _quotes_are(stack, QUOTE_STATES[state])
        positions = _Positions(stack)
        unread(stack, positions)

        reply = await close(stack)

        sent = [(record.action, record.quantity, record.order_type) for record in stack.broker.sent]
        assert sent == [expected], (sent, reply.error)
        assert reply.is_success(), reply.error
    finally:
        stack.close()


# --------------------------------------------------------------------------- the controls
@pytest.mark.skipif(not WITH_THE_UNIT, reason='the tree before the unit judges no quote')
@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'approve path'])
async def test_an_order_the_server_has_read_as_opening_is_still_judged(tmp_path, path):
    """The control: nothing is held, the position IS read, and the same sale - which opens a
    short - is not placed on that quote."""
    stack = staged_stack(tmp_path, held=0, other_held=30, gate=True)
    try:
        _quotes_are(stack, _seven_hours_old)
        _Positions(stack)
        reply = await (_direct(stack, HELD) if path == 'direct' else _approve(stack, {'order_type': 'MARKET'}))
        assert stack.broker.sent == []
        assert 'no quote this opening can be sized or valued on - the last tick arrived' in str(reply.error)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'approve path'])
async def test_a_position_that_stays_unreadable_sends_nothing_as_before(tmp_path, path):
    """The other control: a read that never comes back refuses the order, as it always did -
    in the gate's words, not for the quote."""
    stack = staged_stack(tmp_path, held=HELD, other_held=30, gate=True)
    try:
        _quotes_are(stack, _seven_hours_old)
        _Positions(stack).dark = True
        reply = await (_direct(stack, HELD) if path == 'direct' else _approve(stack, {'order_type': 'MARKET'}))
        assert stack.broker.sent == [] and not reply.is_success()
        assert 'no quote this opening can be sized or valued on' not in str(reply.error), reply.error
    finally:
        stack.close()


# --------------------------------------------------------------------------- the budget match's quote
@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(QUOTE_STATES))
async def test_a_cover_approved_as_an_amount_whose_position_could_not_be_read_goes_out_as_it_did_before(
        tmp_path, state):
    """With proposal approval required, the size of a cover approved as an AMOUNT is compared
    with the amount at the server's quote. What that comparison found about the quote refuses
    an OPENING part; a cover of a short whose position could not be read at classification is
    not one the server has read as opening, and a BUY at a limit takes no value from a quote
    of its own - so this row is about that finding alone."""
    from trader.data.proposal_store import ProposalStore
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    stack = staged_stack(tmp_path, held=-HELD, other_held=30, gate=True)
    try:
        stack.trader.require_proposal_approval = True
        _quotes_are(stack, QUOTE_STATES[state])
        audit = staged_broker.audit()
        execution = ExecutionSpec(order_type='LIMIT', limit_price=10.3)
        store = ProposalStore(stack.trader.duckdb_path)
        proposal_id = store.add(TradeProposal(symbol=audit.symbol, action='BUY', amount=HELD * 10.0,
                                              execution=execution, metadata={'con_id': audit.conId}))
        assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        positions = _Positions(stack)
        _unread_until_the_margin_preview(stack, positions)

        reply = await stack.api.place_expressive_order(
            audit, 'BUY', float(HELD), execution.to_dict(), algo_name='proposal',
            client_intent_id=f'proposal:{proposal_id}', proposal_id=proposal_id)

        sent = [(record.action, record.quantity, record.order_type) for record in stack.broker.sent]
        assert sent == [('BUY', 740.0, 'LMT')], (sent, reply.error)
        assert reply.is_success(), reply.error
    finally:
        stack.close()
