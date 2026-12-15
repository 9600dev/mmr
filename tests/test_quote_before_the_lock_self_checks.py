"""The look an order is given before the order lock is not a second report of a failed
self-check (D41 brought back onto a trunk that has C98).

Two units meet in one state. D41 (BUG-66) looks at an order BEFORE it takes the account
order lock - it asks the split resolver, ``Trader.split_for_order``, whether any part of
the order opens, to know whether a quote has to be read there. C98 (BUG-250) says and
counts a self-check that fails while an order is being placed, and the resolver reports
its own failed contract where it raises. With both, one failed split was said twice for
one order - ``(the split resolver)`` for the look, ``(the split resolver, intent X)`` for
the order request that asks again under the lock - and `mmr status` read "2 self-check
failure(s)" for one placement. (D41 was merged in batch 12 and taken out again for it:
five tests of ``tests/test_failed_self_checks.py`` failed.)

The rule, C98's, stands: one failed self-check is one line and one count per placement.
The look asks the resolver in a way that is not reported; the order request's own
question, under the lock and with its intent, is the one that is said and counted.

Stated here, through the real stack (the RPC handler, the Trader, the executioner, the
durable intent journal; the broker is a recording fake), with the split's contract made
to fail the way a bad edit would make it fail:

  1. one order, one ERROR, one count - and the line is the order request's (it names the
     intent);
  2. the look is still taken, and does with a split it could not take what it did before:
     nothing is read before the lock, and the direct path says in one WARNING that it
     could not look;
  3. only the look is quiet, and only while it is asked: the resolver asked by anybody
     else, the next moment, reports its failed contract.
"""

from __future__ import annotations

import logging

import deal
import pytest

import staged_broker
from staged_broker import staged_stack
from trader.trading import order_split
from trader.trading import trading_runtime

SAID = 'SELF-CHECK FAILED'
CHECK = 'trader.trading.order_split.split_order'
RULE = 'the split lost or invented shares'
PATHS = ('direct', 'expressive')


def _break_the_split(monkeypatch) -> None:
    """The split's body answers with one share too many; its contract stays as it is."""
    monkeypatch.setattr(getattr(order_split.split_order, '__deal_contract'), 'func',
                        lambda action, held, quantity: order_split.SplitPlan(quantity + 1.0, 0.0))


async def _exit(stack, path, *, quantity=120, intent='the-exit'):
    """A sale of part of the holding at the market, on the path named."""
    contract = staged_broker.audit()
    if path == 'expressive':
        return await stack.api.place_expressive_order(
            contract, 'SELL', quantity, {'order_type': 'MARKET'}, algo_name='manual', client_intent_id=intent)
    return await stack.api.place_order_simple(
        contract, 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
        algo_name='manual', client_intent_id=intent)


def _said(caplog) -> list:
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.ERROR and SAID in record.getMessage()]


def _stated(stack):
    """What ``status()`` would carry: the trader's own record of failed self-checks."""
    return trading_runtime._failed_self_checks_stated(stack.trader)


def _questions(stack) -> list:
    """Record every question put to the split resolver: was the account order lock held by
    anybody when it was asked, and for which intent."""
    trader, asked = stack.trader, []
    real = trader.split_for_order

    def recorded(contract, action, quantity):
        asked.append((getattr(trader, '_order_lock_owner', None) is not None, trading_runtime._CURRENT_INTENT.get()))
        return real(contract, action, quantity)

    trader.split_for_order = recorded
    return asked


# ---------------------------------------------------------------------------
# 1. One order, one line, one count - and it is the order request's
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_split_that_fails_at_the_look_and_under_the_lock_is_one_failure_of_one_order(
        tmp_path, monkeypatch, caplog, path):
    stack = staged_stack(tmp_path, held=900, other_held=30, gate=True)
    try:
        caplog.set_level(logging.INFO)
        _break_the_split(monkeypatch)
        asked = _questions(stack)

        reply = await _exit(stack, path)

        # The resolver was asked before the lock (the look) and again under it.
        assert asked[0] == (False, None), asked
        assert (True, 'the-exit') in asked[1:], asked
        # The order is answered as C98 states it: a failure that sent nothing.
        assert not reply.is_success() and reply.not_submitted is True
        assert reply.error.startswith(f'REJECTED: intent the-exit: {RULE}')
        assert stack.broker.sent == [] and stack.broker.cancels == []

        said = _said(caplog)
        assert len(said) == 1, said
        assert CHECK in said[0] and RULE in said[0]
        # ... and the one line is the order request's question, not the look's.
        assert '(the split resolver, intent the-exit)' in said[0]
        assert 'Failure 1 of this check, 1 of any' in said[0]
        block = _stated(stack)
        assert block['count'] == 1 and len(block['checks']) == 1
        assert (block['checks'][0]['count'], block['checks'][0]['last_intent']) == (1, 'the-exit')
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 2. The look is taken as before, and does with a failure what it did
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_look_that_meets_a_failed_split_reads_no_quote_and_says_so_as_it_did(
        tmp_path, monkeypatch, caplog, path):
    """A look that cannot be taken answers "no quote before the lock" (D41, unchanged): the
    adapter is not asked, and the direct path's WARNING that it could not look is there,
    once, with the contract's own sentence."""
    stack = staged_stack(tmp_path, held=900, other_held=30, gate=True)
    try:
        caplog.set_level(logging.INFO)
        _break_the_split(monkeypatch)
        snapshots = stack.trader.client.get_snapshot
        before = snapshots.call_count

        await _exit(stack, path)

        assert snapshots.call_count == before, 'a quote was read for an order whose look could not be taken'
        could_not_look = [record.getMessage() for record in caplog.records
                          if record.levelno == logging.WARNING
                          and record.getMessage().startswith('could not look at ')]
        if path == 'direct':
            assert len(could_not_look) == 1, could_not_look
            assert 'before the order lock (PostContractError: ' in could_not_look[0] and RULE in could_not_look[0]
            assert could_not_look[0].endswith('its quote, if it needs one, is read under the lock')
        else:
            assert could_not_look == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_order_whose_split_holds_is_looked_at_and_placed_and_nothing_is_said(tmp_path, caplog, path):
    """The control: with the real split the same exit is looked at before the lock, asked
    again under it and sent, and no self-check is reported."""
    stack = staged_stack(tmp_path, held=900, other_held=30, gate=True)
    try:
        caplog.set_level(logging.INFO)
        asked = _questions(stack)
        reply = await _exit(stack, path)
        assert reply.is_success(), reply.error
        assert asked[0] == (False, None) and (True, 'the-exit') in asked[1:], asked
        assert [(sent.action, sent.quantity, sent.order_type) for sent in stack.broker.sent] == [
            ('SELL', 120.0, 'MKT')]
        assert _said(caplog) == [] and _stated(stack) is None
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 3. Only the look is quiet, and only while it is asked
# ---------------------------------------------------------------------------

def test_the_look_hands_on_the_resolvers_answer_and_its_exception_and_is_quiet_only_meanwhile(
        tmp_path, monkeypatch, caplog):
    stack = staged_stack(tmp_path, held=900, other_held=30, gate=True)
    try:
        caplog.set_level(logging.INFO)
        trader, contract = stack.trader, staged_broker.audit()
        look = trading_runtime._split_at_the_look
        quiet = trading_runtime._LOOK_BEFORE_THE_LOCK

        # The resolver's own answers, as they are.
        assert look(trader, contract, 'SELL', 120) == order_split.SplitPlan(120.0, 0.0)
        assert look(trader, contract, 'SELL', 1000) == order_split.SplitPlan(900.0, 100.0)
        assert quiet.get() is False

        _break_the_split(monkeypatch)
        # The failed contract leaves the look as the exception it is - and is not reported.
        with pytest.raises(deal.PostContractError) as raised:
            look(trader, contract, 'SELL', 120)
        assert raised.value.origin is order_split.split_order
        assert quiet.get() is False
        assert _said(caplog) == [] and _stated(stack) is None

        # Asked by anybody else the next moment (the RPC handler with proposals required,
        # the order request), the resolver reports it: once per question that failed.
        with pytest.raises(deal.PostContractError):
            trader.split_for_order(contract, 'SELL', 120)
        assert len(_said(caplog)) == 1 and '(the split resolver)' in _said(caplog)[0]
        assert _stated(stack)['count'] == 1
    finally:
        stack.close()


def test_a_look_that_ends_in_any_exception_leaves_nothing_quiet_behind(tmp_path, monkeypatch, caplog):
    """The position read raising (no failed contract) inside the look: the exception is the
    caller's, and a failed split met afterwards is reported."""
    stack = staged_stack(tmp_path, held=900, other_held=30, gate=True)
    try:
        caplog.set_level(logging.INFO)
        trader, contract = stack.trader, staged_broker.audit()

        class ReadFailed(RuntimeError):
            pass

        def unreadable(conid):
            raise ReadFailed('the position read raised')

        with monkeypatch.context() as patch:
            patch.setattr(trader, '_signed_position', unreadable)
            with pytest.raises(ReadFailed):
                trading_runtime._split_at_the_look(trader, contract, 'SELL', 120)
        assert trading_runtime._LOOK_BEFORE_THE_LOCK.get() is False

        _break_the_split(monkeypatch)
        with pytest.raises(deal.PostContractError):
            trader.split_for_order(contract, 'SELL', 120)
        assert len(_said(caplog)) == 1
    finally:
        stack.close()
