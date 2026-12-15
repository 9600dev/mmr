"""The server places no opening part that was sized or valued on a quote that is not usable
(owner decision 7 of 2026-12-13, BUG-64; unit D60).

"Usable" is the rule of ``trader/trading/quote_usability.py``, held over a Ticker by
``Trader._opening_quote_gap``: the last tick arrived within ``opening_quote_max_age_s`` and
after any recorded loss of market data, IBKR reports the quote as live data, no halt is
reported. The statements that every opening shape is refused on such a quote, on every order
path, are the spec's (tests/invariants/test_price_has_an_age.py), over the real quote path.
This file holds what those do not: the rules AROUND the refusal, one test each, through the
real stack of tests/staged_broker.py (the RPC handlers, the Trader, the executioner, the
gates, the journal; the broker is a recording fake).

  1. the one opening that is NOT judged - a currency pair given as a quantity while the
     approver tier is off - is placed on a quote that is not usable exactly as it is placed
     with no quote at all; sized from an amount, or with the tier on, it is judged;
  3. a BUY limit that states its quantity takes neither size nor value from a quote and is
     placed whatever the quote says, while the approver tier is off;
  4. the refusal asks for no market data that was not asked for before: one read an order;
  5. a quote that could not be READ keeps the answers it had - only a quote that was read is
     judged;
  6. the refusal names the clause that failed and, for the age, the setting; its words
     carry none of the words a caller files a reply by;
  -  the bound is the setting, and the clock is ``Trader._quote_clock``;
  -  the quote judged is the order's instrument's, not a neighbour's;
  -  the budget match and the approver tier say why they could not value the order;
  -  an opening part that arises UNDER the order lock on the direct path - the order only
     reduced at the look before it and the position moved while it queued - is judged on
     the quote read there.

(Rule 2 - a part that only reduces is never judged, an amount included - and what an order
through zero puts at the broker are tests/test_opening_quote_is_judged_exits.py.)
"""

from __future__ import annotations

import datetime as dt
import math
import time
from types import SimpleNamespace

import pytest
from ib_async import Contract

import staged_broker
from staged_broker import staged_stack
from trader.data.proposal_store import ProposalStore
from trader.trading import quote_usability
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.quote_usability import QuoteFacts
from trader.trading.trading_runtime import opening_quote_refusal

REFUSED = 'no quote this opening can be sized or valued on'
SHARES = 410
TIER = 6_300.0                # over 410 at the staged ask, so a keyless order of that size needs no key
KEY = 'a-key-nobody-sends'


def euro() -> Contract:
    """A currency pair nobody holds."""
    return Contract(secType='CASH', conId=31_415, symbol='EUR', currency='USD', exchange='IDEALPRO')


# --------------------------------------------------------------------------- the quote
def _usable(quote, now):
    quote.time = dt.datetime.fromtimestamp(now, dt.timezone.utc)
    quote.marketDataType, quote.halted, quote.delayedHalted = 1, math.nan, math.nan


def _old(quote, now):
    _usable(quote, now - 5 * 3_600)


def _delayed(quote, now):
    _usable(quote, now)
    quote.marketDataType = 3


def _frozen(quote, now):
    _usable(quote, now)
    quote.marketDataType = 2


def _halted(quote, now):
    _usable(quote, now)
    quote.halted = 2.0


def _undated(quote, now):
    _usable(quote, now)
    quote.time = None


def _untyped(quote, now):
    _usable(quote, now)
    quote.marketDataType = None


NOT_USABLE = {
    'old': (_old, 'the last tick arrived'),
    'delayed': (_delayed, 'delayed data, not live'),
    'frozen': (_frozen, 'frozen data, not live'),
    'halted': (_halted, 'the instrument is halted (IBKR halt status 2)'),
    'no time': (_undated, 'does not say when it was received'),
    'no type': (_untyped, 'has reported no market-data type'),
}


def _quotes_are(stack, state, *, only=None, others=_usable):
    """Every quote read from here on is the staged one in ``state`` (for the conId ``only``
    when one is named, and in ``others`` for every other instrument)."""
    broker = stack.broker

    def read(contract, *args, **kwargs):
        con_id = int(getattr(contract, 'conId', 0) or 0)
        staged = broker.quotes.get(con_id)
        if staged is None:
            raise ConnectionError(f'no market data for {getattr(contract, "symbol", "?")}')
        quote = SimpleNamespace(**vars(staged))
        (state if only is None or con_id == only else others)(quote, time.time())
        return quote

    stack.trader.client.get_snapshot.side_effect = read


def _no_quote_at_all(stack):
    def read(contract, *args, **kwargs):
        raise ConnectionError('market data is dark')

    stack.trader.client.get_snapshot.side_effect = read


# --------------------------------------------------------------------------- the orders
async def _send(stack, path, contract, action, *, quantity=None, amount=None, limit=None, key=''):
    """Place the order; what reached the broker, the refusal ('' when it was placed) and the
    number of market-data requests it made."""
    before, asked = len(stack.broker.sent), stack.trader.client.get_snapshot.await_count
    if path == 'direct':
        reply = await stack.api.place_order_simple(
            contract, action, amount, quantity, limit, market_order=limit is None, approver_key=key)
    else:
        spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
        reply = await stack.api.place_expressive_order(contract, action, quantity, spec, approver_key=key)
    sent = [(record.action, record.quantity, record.order_type) for record in stack.broker.sent[before:]]
    return sent, ('' if reply.is_success() else str(reply.error)), (
        stack.trader.client.get_snapshot.await_count - asked)


def _stack(tmp_path, **kwargs):
    stack = staged_stack(tmp_path, gate=True, **kwargs)
    stack.broker.quote(euro(), bid=1.0712, ask=1.0714, last=1.0713)
    return stack


def _tier_on(stack):
    stack.trader.approver_required_above_usd, stack.trader.approver_key = TIER, KEY


# =========================================================================== rule 1: the exemption
@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'expressive'])
@pytest.mark.parametrize('state', list(NOT_USABLE) + ['no quote at all'])
async def test_a_currency_pair_by_quantity_is_placed_on_any_quote_as_it_is_with_none_while_the_tier_is_off(
        tmp_path, path, state):
    """No gate values it (concentration and the turnover caps do not apply to a pair), and
    with no quote at all it is placed today: "no quote" and "a quote that is not usable"
    have one answer."""
    stack = _stack(tmp_path)
    try:
        if state == 'no quote at all':
            _no_quote_at_all(stack)
        else:
            _quotes_are(stack, NOT_USABLE[state][0])
        sent, refusal, _ = await _send(stack, path, euro(), 'BUY', quantity=2_500)
        assert sent == [('BUY', 2500.0, 'MKT')], refusal
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'expressive'])
@pytest.mark.parametrize('state', list(NOT_USABLE))
async def test_a_currency_pair_is_judged_like_any_opening_once_the_tier_values_it(tmp_path, path, state):
    stack = _stack(tmp_path)
    try:
        _tier_on(stack)
        _quotes_are(stack, NOT_USABLE[state][0])
        sent, refusal, _ = await _send(stack, path, euro(), 'BUY', quantity=2_500)
        assert sent == [] and NOT_USABLE[state][1] in refusal, refusal
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(NOT_USABLE))
async def test_a_currency_pair_sized_from_an_amount_is_judged_where_it_is_sized(tmp_path, state):
    stack = _stack(tmp_path)
    try:
        _quotes_are(stack, NOT_USABLE[state][0])
        sent, refusal, _ = await _send(stack, 'direct', euro(), 'BUY', amount=2_600.0)
        assert sent == [] and REFUSED in refusal and NOT_USABLE[state][1] in refusal, refusal
        _quotes_are(stack, _usable)
        sent, refusal, _ = await _send(stack, 'direct', euro(), 'BUY', amount=2_600.0)
        assert [row[:1] + row[2:] for row in sent] == [('BUY', 'MKT')], refusal      # the control: it is a quote
    finally:
        stack.close()


# =========================================================================== rule 3
@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'expressive'])
@pytest.mark.parametrize('state', list(NOT_USABLE))
async def test_a_buy_limit_that_states_its_quantity_takes_nothing_from_the_quote_and_is_placed(
        tmp_path, path, state):
    stack = _stack(tmp_path)
    try:
        _quotes_are(stack, NOT_USABLE[state][0])
        sent, refusal, _ = await _send(stack, path, staged_broker.audit(), 'BUY', quantity=SHARES, limit=9.4)
        assert sent == [('BUY', float(SHARES), 'LMT')], refusal
    finally:
        stack.close()


# =========================================================================== rules 4 and 6
#: (path, the order's arguments) for every opening that takes its size or its value from a quote
JUDGED = {
    'direct, a market order': ('direct', dict(action='BUY', quantity=SHARES)),
    'direct, an amount at the market': ('direct', dict(action='BUY', amount=4_050.0)),
    'direct, an amount at a limit': ('direct', dict(action='BUY', amount=4_050.0, limit=10.4)),
    'direct, a sell limit that opens a short': ('direct', dict(action='SELL', quantity=SHARES, limit=9.1)),
    'approve path, a market order': ('expressive', dict(action='BUY', quantity=SHARES)),
    'approve path, a sell limit that opens a short': ('expressive', dict(action='SELL', quantity=SHARES, limit=9.1)),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(NOT_USABLE))
@pytest.mark.parametrize('name', list(JUDGED))
async def test_the_refusal_names_the_clause_that_failed_and_asks_for_no_more_market_data(tmp_path, name, state):
    path, order = JUDGED[name]
    stack = _stack(tmp_path)
    try:
        _quotes_are(stack, _usable)
        sent, refusal, asked_on_a_usable_quote = await _send(stack, path, staged_broker.other(), **order)
        assert len(sent) == 1, f'the control: on a usable quote this opening is placed ({refusal})'

        _quotes_are(stack, NOT_USABLE[state][0])
        sent, refusal, asked = await _send(stack, path, staged_broker.audit(), **order)
        assert sent == []
        assert f'AUDIT: {REFUSED} - ' in refusal and NOT_USABLE[state][1] in refusal, refusal
        assert 'Nothing was placed.' in refusal
        if state == 'old':
            assert 'an opening needs one within 60s (opening_quote_max_age_s)' in refusal
        assert asked == asked_on_a_usable_quote == 1, 'one read of market data an order, refused or placed'
    finally:
        stack.close()


#: the words a caller files a failed reply by (R9 of the remediation plan)
FILED_BY = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject',
            'refus', 'risk gate', 'margin', 'leverage')


def test_the_refusal_carries_none_of_the_words_a_reply_is_filed_by():
    now = 1_797_300_000.0
    facts = [QuoteFacts(None, 1, None), QuoteFacts(now + 90, 1, None), QuoteFacts(now - 4_000, 1, None),
             QuoteFacts(now - 5, 1, None), QuoteFacts(now, None, None), QuoteFacts(now, 2, None),
             QuoteFacts(now, 3, None), QuoteFacts(now, 4, None), QuoteFacts(now, 7, None),
             QuoteFacts(now, 1, 1.0), QuoteFacts(now, 1, math.inf)]
    gaps = [quote_usability.opening_quote_gap(each, now, 60.0, lost_at=now - 1) for each in facts]
    assert all(gaps) and len(set(gaps)) == len(gaps), 'the fixture: every clause of the rule, each once'
    for gap in gaps:
        for placed_nothing in (True, False):
            said = opening_quote_refusal('AUDIT', gap, placed_nothing=placed_nothing)
            assert not [word for word in FILED_BY if word.lower() in said.lower()], said
            assert said.endswith('Nothing was placed.') is placed_nothing


# =========================================================================== rule 5
@pytest.mark.asyncio
async def test_a_quote_that_could_not_be_read_keeps_the_answers_it_had(tmp_path):
    """Only a quote that was READ is judged. With no quote at all an amount has nothing to
    be sized on, a market order is not evaluable (the gate's refusal) and the tier cannot
    value the order - each in the words it had before the rule existed."""
    stack = _stack(tmp_path)
    try:
        _no_quote_at_all(stack)
        audit = staged_broker.audit()
        sent, refusal, _ = await _send(stack, 'direct', audit, 'BUY', amount=4_050.0)
        assert sent == [] and 'Cannot size AUDIT from an amount: no market data' in refusal, refusal
        for path in ('direct', 'expressive'):
            sent, refusal, _ = await _send(stack, path, audit, 'BUY', quantity=SHARES)
            assert sent == [] and REFUSED not in refusal and 'not usable' not in refusal, (path, refusal)
            assert 'no price available to value the position' in refusal, (path, refusal)
        _tier_on(stack)
        for path in ('direct', 'expressive'):
            sent, refusal, _ = await _send(stack, path, audit, 'BUY', quantity=SHARES, limit=9.4)
            assert sent == [] and f'(no usable price) — refusing the open (fail-closed on exposure). Threshold ${TIER:,.2f}.' in refusal
            assert 'The quote that was read' not in refusal, (path, refusal)
    finally:
        stack.close()


# =========================================================================== the bound and the clock
@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'expressive'])
async def test_the_bound_is_the_setting_and_the_clock_is_the_quote_clock(tmp_path, path):
    stack = _stack(tmp_path)
    try:
        trader, audit = stack.trader, staged_broker.audit()
        received = time.time()
        _quotes_are(stack, lambda quote, now: _usable(quote, received))

        trader._opening_quote_max_age_s = 60.0
        trader._quote_clock = lambda: received + 61.0
        sent, refusal, _ = await _send(stack, path, audit, 'BUY', quantity=40)
        assert sent == [] and 'arrived 61s ago; an opening needs one within 60s' in refusal, refusal
        trader._quote_clock = lambda: received + 59.0
        sent, refusal, _ = await _send(stack, path, audit, 'BUY', quantity=40)
        assert sent == [('BUY', 40.0, 'MKT')], refusal

        trader._opening_quote_max_age_s = 3_600.0
        trader._quote_clock = lambda: received + 59 * 60.0
        sent, refusal, _ = await _send(stack, path, audit, 'BUY', quantity=40)
        assert sent == [('BUY', 40.0, 'MKT')], refusal
        trader._quote_clock = lambda: received + 61 * 60.0
        sent, refusal, _ = await _send(stack, path, audit, 'BUY', quantity=40)
        assert sent == [] and 'an opening needs one within 3600s' in refusal, refusal
    finally:
        stack.close()


# =========================================================================== whose quote
@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'expressive'])
async def test_the_quote_judged_is_the_orders_instruments_not_a_neighbours(tmp_path, path):
    stack = _stack(tmp_path)
    try:
        audit, other = staged_broker.audit(), staged_broker.other()
        _quotes_are(stack, _old, only=audit.conId)             # ours old, the neighbour's fresh
        sent, refusal, _ = await _send(stack, path, audit, 'BUY', quantity=SHARES)
        assert sent == [] and 'the last tick arrived' in refusal, refusal
        _quotes_are(stack, _old, only=other.conId)             # ours fresh, the neighbour's old
        sent, refusal, _ = await _send(stack, path, audit, 'BUY', quantity=SHARES)
        assert sent == [('BUY', float(SHARES), 'MKT')], refusal
    finally:
        stack.close()


# =========================================================================== the tier and the budget match say why
@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'expressive'])
async def test_the_approver_tier_says_why_it_could_not_value_the_order(tmp_path, path):
    stack = _stack(tmp_path)
    try:
        _tier_on(stack)
        audit = staged_broker.audit()
        _quotes_are(stack, _halted)
        sent, refusal, asked = await _send(stack, path, audit, 'BUY', quantity=SHARES, limit=9.4)
        assert sent == []
        assert ('could not be valued (no usable price)' in refusal
                and f'Threshold ${TIER:,.2f}. The quote that was read is not usable for an opening: '
                    'the instrument is halted (IBKR halt status 2).' in refusal), refusal
        assert asked == 1
        _quotes_are(stack, _usable)                            # the control: keyless, under the threshold
        sent, refusal, _ = await _send(stack, path, audit, 'BUY', quantity=SHARES, limit=9.4)
        assert sent == [('BUY', float(SHARES), 'LMT')], refusal
    finally:
        stack.close()


async def _approved_amount(stack, quantity):
    """BUY ``quantity`` at a limit for a proposal approved to spend an AMOUNT, with proposal
    approval required: the server compares the quantity with the amount at its own quote."""
    execution = ExecutionSpec(order_type='LIMIT', limit_price=10.3)
    audit = staged_broker.audit()
    store = ProposalStore(stack.trader.duckdb_path)
    proposal_id = store.add(TradeProposal(symbol=audit.symbol, action='BUY', amount=4_200.0, execution=execution,
                                          metadata={'con_id': audit.conId}))
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    before = len(stack.broker.sent)
    reply = await stack.api.place_expressive_order(
        audit, 'BUY', float(quantity), execution.to_dict(),
        client_intent_id=f'proposal:{proposal_id}', proposal_id=proposal_id)
    sent = [(record.action, record.quantity, record.order_type) for record in stack.broker.sent[before:]]
    return sent, '' if reply.is_success() else str(reply.error)


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(NOT_USABLE))
async def test_the_budget_match_says_that_the_amount_cannot_be_compared_with_a_current_price(tmp_path, state):
    stack = _stack(tmp_path)
    try:
        stack.trader.require_proposal_approval = True
        _quotes_are(stack, _usable)
        sent, refusal = await _approved_amount(stack, 400)     # the control: 400 at the last trade is the amount
        assert sent == [('BUY', 400.0, 'LMT')], refusal
        _quotes_are(stack, NOT_USABLE[state][0])
        sent, refusal = await _approved_amount(stack, 400)
        assert sent == []
        assert ('the approved amount cannot be compared with a current price: ' in refusal
                and NOT_USABLE[state][1] in refusal), refusal
        assert 'does not match the exact submitted contract' not in refusal
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_budget_match_keeps_its_words_when_the_quote_is_usable_and_the_size_is_not_the_approved_one(
        tmp_path):
    stack = _stack(tmp_path)
    try:
        stack.trader.require_proposal_approval = True
        _quotes_are(stack, _usable)
        sent, refusal = await _approved_amount(stack, 800)     # twice what the amount buys
        assert sent == [] and 'does not match the exact submitted contract, quantity and execution' in refusal
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_what_the_budget_match_found_about_a_quote_is_one_placements_and_goes_with_it(tmp_path):
    """The finding travels from the valuation to the placement of THAT order beside the
    call (the authority to open is part of the durable intent's fingerprint and must not
    depend on the quote). It is taken by that placement and is gone with it: the next order
    of the instrument, with no approved amount behind it, is not refused for it."""
    stack = _stack(tmp_path)
    try:
        stack.trader.require_proposal_approval = True
        _quotes_are(stack, _halted)
        sent, refusal = await _approved_amount(stack, 400)
        assert sent == [] and f'AUDIT: {REFUSED} - the approved amount cannot be compared' in refusal, refusal
        assert refusal.rstrip().endswith('Nothing was placed.'), refusal

        stack.trader.require_proposal_approval = False          # the quote is still halted
        sent, refusal, _ = await _send(stack, 'expressive', staged_broker.audit(), 'BUY', quantity=SHARES, limit=9.4)
        assert sent == [('BUY', float(SHARES), 'LMT')], refusal
    finally:
        stack.close()


# =========================================================================== a part that arises under the lock
def _the_position_moves_while_the_order_queues(stack, to):
    """The look before the order lock (the first position read of the placement) sees the
    staged holding; every read after it - the split under the lock first - sees ``to``."""
    real, reads = stack.trader.get_positions, []

    def read():
        reads.append(1)
        if len(reads) == 2:
            stack.broker.hold(staged_broker.audit(), to)
        return real()

    stack.trader.get_positions = read


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', [None, 9.6], ids=['at the market', 'at a limit'])
@pytest.mark.parametrize('state', ['halted', 'old', 'usable'])
@pytest.mark.parametrize('left', [740, 0])
async def test_an_opening_part_that_arises_under_the_lock_is_judged_on_the_quote_read_there(
        tmp_path, left, state, limit):
    """`sell --quantity 870` against 900 held only reduces at the look before the lock, so no
    quote is read for it there. While it queues the position goes to 740 (the last 130 now
    open a short) or to nothing (the whole order does). That part is valued on a quote read
    UNDER the lock - and that quote is the one judged: the reducing 740 go out, the part that
    opens does not, and the reply names the clause. On a usable quote all of it is placed."""
    stack = _stack(tmp_path, held=900)
    try:
        usable = state == 'usable'
        _quotes_are(stack, _usable if usable else NOT_USABLE[state][0])
        _the_position_moves_while_the_order_queues(stack, left)
        kind = 'MKT' if limit is None else 'LMT'

        reply = await stack.api.place_order_simple(
            staged_broker.audit(), 'SELL', None, 870, limit, market_order=limit is None)

        sent = [(record.action, record.quantity, record.order_type) for record in stack.broker.sent]
        assert stack.trader.client.get_snapshot.await_count == 1, 'the one read, made under the lock'
        if left:
            # an order through zero: the reducing part first, whatever the quote says
            assert sent[:1] == [('SELL', 740.0, kind)] and reply.is_success(), (sent, reply.error)
            opening = reply.execution_outcome['opening']
            if usable:
                assert sent[1:] == [('SELL', 130.0, kind)] and opening['status'] == 'SUBMITTED', (sent, opening)
            else:
                assert sent[1:] == []
                assert (opening['status'], opening['quantity']) == ('REJECTED', 130.0), opening
                assert f'AUDIT: {REFUSED} - ' in opening['error'] and NOT_USABLE[state][1] in opening['error']
                assert 'Nothing was placed' not in opening['error'], 'the reduction WAS placed'
        elif usable:
            assert sent == [('SELL', 870.0, kind)] and reply.is_success(), (sent, reply.error)
        else:
            assert sent == [] and not reply.is_success()
            refusal = str(reply.error)
            assert f'AUDIT: {REFUSED} - ' in refusal and NOT_USABLE[state][1] in refusal, refusal
            assert 'Nothing was placed.' in refusal
    finally:
        stack.close()
