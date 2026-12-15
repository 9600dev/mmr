"""Eight exits on a quote no opening may be sized or valued on: what reaches the broker, on
the tree before "the server places no opening part that was sized or valued on an unusable
quote" (D60; owner decision 7 of 2026-12-13, BUG-64) and on the tree with it.

The state the change is about is a quote that WAS read and is not usable for an opening: its
last tick is hours old, IBKR reports it as delayed data, a halt is reported, or it says
nothing about itself at all. In that state the unit refuses an OPENING part that takes its
size or its value from the quote. It must add no refusal, no wait, no cancel and no request
for market data to anything that reduces a position: "openings only".

Eight exits of a holding of 740 AUDIT through the real stack (the RPC handlers, the Trader,
the executioner, reduction coordination, the durable intent journal; the broker is a
recording fake), each in each of the four quote states:

  a plain close; a partial close at a limit; a close given as an amount; a close beside the
  same owner's working stop; a strategy's close; an emergency close; and the two orders
  through zero - on the direct path and on the approve path - whose first 740 are the exit.
  The approve path's is also the owner's case of 2026-12-15: a close approved for more than
  is left (870 against 740) on a quote that is not usable.

Every row is what the placement answered and what the broker saw of it:

    (placed, orders sent, order ids cancelled, working afterwards, market-data requests)

THE RESULT (2026-12-15), the same in all four quote states:

* six exits are identical on both trees, market-data requests included;
* of an order through zero the reducing 740 go out first on both trees, as the same order.
  The 130 that open a short behind them were placed before the unit and are not placed with
  it - the one difference, and the one the owner's answers state ("openings only"; and of
  the approved close that is larger than what is left: "the 60 are sold at once; the 40 are
  refused and the reply names the stale quote"). The reply names the quote's reason and does
  not say that nothing was placed.

This file states both trees' rows (``BEFORE`` / ``WITH``) and picks by whether the tree has
the unit, so that the comparison can be repeated on either.

THE REPEAT OF AN APPROVED ORDER (second half of the file). With proposal approval required,
the size of an order approved as an AMOUNT is compared with the amount at the server's own
quote, and the verdict is the authority to open that the placement is handed - which is part
of what the durable intent is fingerprinted over. So what the quote says of itself must not
change that verdict: an approved close that was DEFERRED behind another owner's stop and is
sent again under its intent id (what a second ``approve`` does) has to be the same request
at both attempts, whatever the quote was at each. Three approved orders, each deferred once
and repeated, with the quote usable at one attempt and not at the other, in both orders: a
close inside the holding, a sale through zero (the owner's case of 2026-12-15, approved as
an amount) and a cover through zero at a limit. On both trees the repeat places the same
REDUCING order; the only difference is the opening part behind it, absent with the unit
when the quote of the repeat is not usable, and named in the reply.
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
THROUGH_ZERO = HELD + 130
#: the tree has the unit (it adds this reader)
WITH_THE_UNIT = hasattr(Trader, '_opening_quote')


# --------------------------------------------------------------------------- the quote
def _seven_hours_old(quote):
    quote.time = dt.datetime.fromtimestamp(time.time() - 7 * 3_600, dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 1, math.nan, math.nan


def _delayed(quote):
    quote.time = dt.datetime.fromtimestamp(time.time(), dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 3, math.nan, math.nan


def _halted(quote):
    quote.time = dt.datetime.fromtimestamp(time.time(), dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 1, 1.0, math.nan


def _says_nothing_about_itself(quote):
    """Prices and nothing else: no receive time, no market-data type, no halt field."""


QUOTE_STATES = {
    'seven hours old': (_seven_hours_old, 'the last tick arrived'),
    'delayed': (_delayed, 'delayed data, not live'),
    'halted': (_halted, 'the instrument is halted'),
    'says nothing about itself': (_says_nothing_about_itself, 'does not say when it was received'),
}


def _quotes_are(stack, state):
    """Every quote the stack reads from here on is the staged one, in ``state``."""
    broker = stack.broker

    def read(contract, *args, **kwargs):
        staged = broker.quotes.get(int(getattr(contract, 'conId', 0) or 0))
        if staged is None:
            raise ConnectionError(f'no market data for {getattr(contract, "symbol", "?")}')
        quote = SimpleNamespace(**vars(staged))
        state(quote)
        return quote

    stack.trader.client.get_snapshot.side_effect = read


# --------------------------------------------------------------------------- the exits
def _direct(stack, quantity, *, limit=None, amount=None):
    return stack.api.place_order_simple(
        staged_broker.audit(), 'SELL', amount, quantity, limit, market_order=limit is None,
        client_intent_id='the-exit')


def _approve(stack, quantity, spec, *, owner='manual'):
    return stack.api.place_expressive_order(
        staged_broker.audit(), 'SELL', quantity, dict(spec), algo_name=owner, client_intent_id='the-exit')


async def _own_stop(stack):
    stop = await stack.api.place_standalone_order(
        staged_broker.audit(), 'SELL', HELD, 'STP', aux_price=7.35, order_ref='manual')
    assert stop.is_success(), stop.error


MARKET = {'order_type': 'MARKET'}

# name -> (what stands before the exit, the exit)
EXITS = {
    'a plain close': (None, lambda stack: _direct(stack, HELD)),
    'a partial close at a limit': (None, lambda stack: _direct(stack, 230, limit=9.6)),
    'a close given as an amount': (None, lambda stack: _direct(stack, None, amount=2_300.0)),
    'a close beside its own working stop': (_own_stop, lambda stack: _approve(stack, HELD, MARKET)),
    "a strategy's close": (None, lambda stack: _approve(
        stack, HELD, {'order_type': 'LIMIT', 'limit_price': 9.6}, owner='orb_audit')),
    'an emergency close': (None, lambda stack: stack.api.emergency_close_position(
        staged_broker.audit().conId, float(HELD), 'orb_audit', 'the-exit')),
    'an order through zero, direct path': (None, lambda stack: _direct(stack, THROUGH_ZERO)),
    'an order through zero, approve path': (None, lambda stack: _approve(stack, THROUGH_ZERO, MARKET)),
}

CLOSE = ('SELL', 740.0, 'MKT', 0)
EXCESS = ('SELL', 130.0, 'MKT', 0)

# name -> the row on BOTH trees
SAME = {
    'a plain close': (True, [CLOSE], [], [CLOSE], 0),
    'a partial close at a limit': (True, [('SELL', 230.0, 'LMT', 0)], [], [('SELL', 230.0, 'LMT', 0)], 0),
    # sized on the quote that was read, whatever it says of itself: 2,300 at the bid of 9.98
    'a close given as an amount': (True, [('SELL', 230.0, 'MKT', 0)], [], [('SELL', 230.0, 'MKT', 0)], 1),
    'a close beside its own working stop': (True, [CLOSE], [1], [CLOSE], 0),
    "a strategy's close": (True, [('SELL', 740.0, 'LMT', 0)], [], [('SELL', 740.0, 'LMT', 0)], 0),
    'an emergency close': (True, [CLOSE], [], [CLOSE], 0),
}
# the two orders through zero: the reducing 740 first, on both trees ...
BEFORE = {
    # ... and before the unit the 130 that open a short, valued on that quote
    'an order through zero, direct path': (True, [CLOSE, EXCESS], [], [CLOSE, EXCESS], 1),
    'an order through zero, approve path': (True, [CLOSE, EXCESS], [], [CLOSE, EXCESS], 1),
}
WITH = {
    # ... and with it nothing behind them. The direct path answers the reduction's receipt
    # (a success whose outcome names the refused part); the approve path a PARTIAL failure.
    'an order through zero, direct path': (True, [CLOSE], [], [CLOSE], 1),
    'an order through zero, approve path': (False, [CLOSE], [], [CLOSE], 1),
}
EXPECTED = {**SAME, **(WITH if WITH_THE_UNIT else BEFORE)}


def _rows(records) -> list:
    return [(record.action, record.quantity, record.order_type, record.parent_id) for record in records]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(QUOTE_STATES))
@pytest.mark.parametrize('name', list(EXITS))
async def test_an_exit_goes_out_as_it_did_before_on_a_quote_no_opening_may_use(tmp_path, name, state):
    first, exit_ = EXITS[name]
    judged, said = QUOTE_STATES[state]
    stack = staged_stack(tmp_path, held=HELD, other_held=30, gate=True)
    try:
        _quotes_are(stack, judged)
        if first is not None:
            await first(stack)
        before = len(stack.broker.sent)
        asked_before = stack.trader.client.get_snapshot.await_count

        reply = await exit_(stack)

        row = (bool(reply.is_success()), _rows(stack.broker.sent[before:]), list(stack.broker.cancels),
               _rows(stack.broker.working(staged_broker.audit())),
               stack.trader.client.get_snapshot.await_count - asked_before)
        assert row == EXPECTED[name], (row, reply.error)
        # the reducing part is the FIRST order at the broker, whatever follows it
        assert row[1][0][0] == 'SELL' and row[1][0][1] <= HELD
        if WITH_THE_UNIT and name in WITH:
            # the refused part is named, with the clause of the rule that failed
            outcome = getattr(reply, 'execution_outcome', None) or reply.obj
            opening = outcome['opening']
            assert (opening['status'], opening['quantity']) == ('REJECTED', 130.0), opening
            assert said in opening['error'], opening
            assert 'Nothing was placed' not in opening['error'] + str(reply.error), 'the reduction WAS placed'
    finally:
        stack.close()


def test_the_only_difference_between_the_trees_is_the_opening_part_that_is_absent():
    """The comparison, stated: every row of the two tables agrees in its reducing part, its
    cancels and its market-data requests; the tree with the unit lacks the 130 that open a
    short and nothing else."""
    assert set(BEFORE) == set(WITH)
    for name in BEFORE:
        _, sent_before, cancels_before, working_before, asked_before = BEFORE[name]
        _, sent_with, cancels_with, working_with, asked_with = WITH[name]
        assert sent_with == sent_before[:1] == [CLOSE] and sent_before[1:] == [EXCESS]
        assert working_with == working_before[:1]
        assert (cancels_with, asked_with) == (cancels_before, asked_before)


# =========================================================================== the repeat of an approved order
def _usable(quote):
    quote.time = dt.datetime.fromtimestamp(time.time(), dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 1, math.nan, math.nan


def _approved_as_an_amount(stack, side, quantity, spec):
    """An APPROVED proposal to trade ``quantity`` shares' worth, stated as an amount at the
    staged last trade of 10.00, and the request ``approve`` sends for it."""
    from trader.data.proposal_store import ProposalStore
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    audit = staged_broker.audit()
    execution = ExecutionSpec(**spec)
    store = ProposalStore(stack.trader.duckdb_path)
    proposal_id = store.add(TradeProposal(symbol=audit.symbol, action=side, amount=quantity * 10.0,
                                          execution=execution, metadata={'con_id': audit.conId}))
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')

    def send():
        return stack.api.place_expressive_order(
            audit, side, float(quantity), execution.to_dict(), algo_name='proposal',
            client_intent_id=f'proposal:{proposal_id}', proposal_id=proposal_id)

    return f'proposal:{proposal_id}', send


LIMIT = {'order_type': 'LIMIT', 'limit_price': 10.3}

# name -> (held, side, quantity, spec, the reducing order, the opening order behind it or None)
APPROVED = {
    'a close inside the holding': (HELD, 'SELL', 230, MARKET, ('SELL', 230.0, 'MKT', 0), None),
    'a sale through zero': (HELD, 'SELL', 900, MARKET, CLOSE, ('SELL', 160.0, 'MKT', 0)),
    'a cover through zero at a limit': (-HELD, 'BUY', 900, LIMIT, ('BUY', 740.0, 'LMT', 0), ('BUY', 160.0, 'LMT', 0)),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('usable_at', ['the first attempt', 'the repeat'])
@pytest.mark.parametrize('state', list(QUOTE_STATES))
@pytest.mark.parametrize('name', list(APPROVED))
async def test_the_repeat_of_a_deferred_approved_order_places_its_reducing_part_whatever_the_quote_was(
        tmp_path, name, state, usable_at):
    held, side, quantity, spec, reducing, opening = APPROVED[name]
    judged, said = QUOTE_STATES[state]
    first_quote, repeat_quote = (_usable, judged) if usable_at == 'the first attempt' else (judged, _usable)
    stack = staged_stack(tmp_path, held=held, other_held=30, gate=True)
    try:
        stack.trader.require_proposal_approval = True
        # another owner's stop covers the whole holding: the approved order is deferred behind it
        stop = await stack.api.place_standalone_order(
            staged_broker.audit(), side, abs(held), 'STP', aux_price=7.35 if side == 'SELL' else 13.2,
            order_ref='orb_audit')
        assert stop.is_success(), stop.error
        intent, send = _approved_as_an_amount(stack, side, quantity, spec)

        _quotes_are(stack, first_quote)
        first = await send()
        assert not first.is_success() and 'DEFERRED' in str(first.error), first.error
        assert stack.journal(intent)['status'] == 'RETRYABLE'
        assert len(stack.broker.sent) == 1, 'the first attempt sent nothing'

        for trade in list(stack.broker.open_trades()):         # the other owner's stop goes
            stack.trader.client.ib.cancelOrder(trade.order)
        _quotes_are(stack, repeat_quote)
        again = await send()

        sent = _rows(stack.broker.sent[1:])
        assert 'intent ID reused' not in str(again.error), again.error
        # the reducing part goes out on the repeat, first and whole, on both trees
        assert sent[:1] == [reducing], (sent, again.error)
        refused = WITH_THE_UNIT and opening is not None and usable_at == 'the first attempt'
        assert sent[1:] == ([] if opening is None or refused else [opening]), (sent, again.error)
        assert stack.journal(intent)['status'] == ('PARTIAL' if refused else 'SUBMITTED')
        assert again.is_success() is not refused, again.error
        if refused:
            # the opening part is named with the clause of the rule that failed
            part = again.obj['opening']
            assert (part['status'], part['quantity']) == ('REJECTED', 160.0), part
            assert 'no quote this opening can be sized or valued on' in part['error'] and said in part['error'], part
            assert 'Nothing was placed' not in part['error'] + str(again.error), 'the reduction WAS placed'
            if spec is LIMIT:
                # a BUY limit takes no value from a quote of its own: it is the budget match's quote
                assert 'the approved amount cannot be compared with a current price' in part['error'], part
    finally:
        stack.close()
