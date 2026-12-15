"""`mmr to-market N` of a resting order on a CURRENCY PAIR is not asked the opening's
question about the quote (D61 rule 3, as reviewed 2026-12-15; owner decision 7 of
2026-12-13).

Rule 3 is about an order "whose market replacement would open AND WOULD BE VALUED ON A
QUOTE": on a quote the server does not call usable it would refuse that replacement
after the cancel, so the server is asked first and nothing is cancelled. The replacement
of `to-market` is always given as a QUANTITY, and a currency pair given as a quantity is
the one opening the server does NOT value on a quote while the approver tier is off
(``Trader._currency_pair_by_quantity_is_not_judged``: no gate values a pair, and the same
order with no quote at all is placed). Asked the question, such a conversion was
withheld with a reason that was false for it - "has no quote it can be valued on" - while
the server would have placed the replacement, and `mmr buy EUR --sectype CASH --market
--quantity N` went out in the very same state.

So a pair is not asked, and its conversion is what it was before the question existed.
THE COMPARISON: this file was run on the tree before the unit (a3e90556) and on this
one. Every test about a pair passes on both: what reached the broker, the cancel
requests, what is left working and what the caller is told are the same, and the
expected values below are the ones recorded there. The one test that fails on the tree
before the unit is the control - a STOCK, which the unit does ask about.

Through the real stack: the SDK over the real RPC handlers, book, Trader, risk gate and
journal, with tests/staged_broker.py as the far side of the IB adapter
(tests/test_to_market_at_the_broker.py's ``Desk``). The pair, its prices and its size are
invented for this file.

NOT CHANGED, AND NOT CLOSED HERE: with the approver tier ON the server does value a pair
given as a quantity, so the conversion of a resting pair order that opens is cancelled
and its replacement then refused - by the tier itself on any quote when it is over the
threshold, and by the quote when that is not usable. That is what the tree before the
unit does; this process cannot read the tier, and the last test states it.
"""
from __future__ import annotations

import datetime as dt
import logging

import pytest
from ib_async import Forex

from command_harness import no_role_and_no_key
from gate_harness import GateClock
from test_opening_quote_is_judged_exits import _quotes_are, _seven_hours_old
from test_to_market_at_the_broker import CONVERTED, FAILED, Desk, lmt, mkt
from test_to_market_machine import Floor

#: an invented pair: 30,000 of the base currency, resting at 0.8125, quoted around 0.84
PAIR = Forex('NZDCHF', conId=987_650)
UNITS, RESTING_AT = 30_000, 0.8125
OLD = 'the last tick arrived 3725s ago; an opening needs one within 60s (opening_quote_max_age_s)'


def _fresh(quote) -> None:
    """The quote as the staged broker hands it out: received at this read, live."""


def _the_read_raises(desk) -> None:
    """The server has no quote of the pair at all: every read of it raises (market data
    dark)."""
    del desk.broker.quotes[PAIR.conId]


QUOTE_STATES = {
    'a fresh quote': (None, _fresh),
    'a quote seven hours old': (None, _seven_hours_old),
    'no quote at all: the read raises': (_the_read_raises, _seven_hours_old),
}


def _desk(tmp_path, monkeypatch) -> tuple:
    """A flat account, the real gate, the approver tier and the approval requirement off,
    and a BUY limit of the pair resting at the broker (placed through the real stack)."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    desk = Desk(tmp_path, gate=True)
    desk.broker.quote(PAIR, bid=0.8399, ask=0.8401, last=0.8400)
    desk.sdk._contract_by_conid[PAIR.conId] = PAIR
    placed = desk.service.place_order_simple(PAIR, 'BUY', None, UNITS, RESTING_AT)
    assert placed.is_success(), placed.error
    order_id = desk.broker.sent[0].order_id
    assert desk.broker.status(order_id) == 'Submitted'
    return desk, order_id


def _must_not_be_asked(contract):
    raise AssertionError('get_opening_quote was asked for a currency pair')


# --------------------------------------------------------------------------- the real stack
@pytest.mark.parametrize('state', list(QUOTE_STATES))
def test_a_resting_order_on_a_currency_pair_is_converted_as_before_whatever_the_quote_says(
        state, tmp_path, monkeypatch):
    """The tier off (the default): the server places a pair given as a quantity without
    valuing it on a quote, so the conversion goes through - on a fresh quote, on one seven
    hours old and with no quote at all - and the question is not asked."""
    before, quote_state = QUOTE_STATES[state]
    desk, order_id = _desk(tmp_path, monkeypatch)
    try:
        if before is not None:
            before(desk)
        _quotes_are(desk.stack, quote_state)
        desk.service.get_opening_quote = _must_not_be_asked

        reply = desk.to_market(order_id)

        assert desk.told == [CONVERTED], reply.error
        assert desk.broker.cancels == [order_id]
        assert desk.sent() == [lmt(PAIR, 'BUY', UNITS, RESTING_AT), mkt(PAIR, 'BUY', UNITS)]
        assert desk.working() == [(PAIR.conId, 'BUY', float(UNITS), 'MKT')]
    finally:
        desk.stack.close()


def test_the_same_conversion_of_a_stock_is_still_asked_and_is_not_cancelled(tmp_path, monkeypatch):
    """The control: what is not asked is a PAIR. A resting BUY limit of a stock that would
    open, on the same seven-hour-old quote, is asked and stays where it rests."""
    from staged_broker import other
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    desk = Desk(tmp_path, gate=True)
    try:
        order_id = desk.rest(other(), 'BUY', 40, 19.5)
        _quotes_are(desk.stack, _seven_hours_old)

        reply = desk.to_market(order_id)

        assert not reply.is_success() and reply.not_submitted is True
        assert 'was NOT cancelled' in reply.error and 'the last tick arrived' in reply.error
        assert desk.broker.cancels == [] and desk.working() == [(other().conId, 'BUY', 40.0, 'LMT')]
    finally:
        desk.stack.close()


# --------------------------------------------------------------------------- the SDK alone
@pytest.fixture
def _unrestricted():
    logging.disable(logging.CRITICAL)
    try:
        with no_role_and_no_key():
            yield
    finally:
        logging.disable(logging.NOTSET)


@pytest.mark.parametrize('side', ['BUY', 'SELL'])
def test_the_sdk_makes_neither_of_the_two_reads_of_the_question_for_a_pair(side, _unrestricted):
    """Against the floor of tests/test_to_market_machine.py, whose server says the quote is
    not usable: for a pair the SDK makes neither the question nor the second positions
    read that precedes it (the one read left is "does it reduce?", as before the unit),
    and converts."""
    floor = Floor({})
    floor.quote_unusable = OLD
    order = floor.rest(side, UNITS, contract=PAIR)

    result = floor.to_market(order, script=[('end', 'Cancelled', 'reported')])

    assert result.is_success(), result.error
    methods = [call.method for call in floor.rpc.calls]
    assert 'get_opening_quote' not in methods and methods.count('get_positions') == 1
    assert floor.cancel_requests == [order.order_id]
    assert [(placed.side, placed.total, placed.spec['order_type']) for _, placed in floor.replacements] == [
        (side, UNITS, 'MARKET')]


def test_the_approval_requirement_still_refuses_a_pair_that_opens_before_anything_is_cancelled(_unrestricted):
    """The refusal that was there before the question is not part of what a pair skips."""
    floor = Floor({}, approval_required=True)
    order = floor.rest('BUY', UNITS, contract=PAIR)

    result = floor.to_market(order, script=[('end', 'Cancelled', 'reported')])

    assert not result.is_success() and result.not_submitted is True
    assert 'require_proposal_approval is on' in result.error
    assert floor.cancel_requests == [] and floor.replacements == []


# --------------------------------------------------------------------------- stated, not changed
@pytest.mark.parametrize('state, words', [
    ('a quote seven hours old', 'no quote this opening can be sized or valued on'),
    ('no quote at all: the read raises', 'could not be valued'),
])
def test_not_closed_here_with_the_approver_tier_on_a_pair_is_cancelled_and_its_replacement_refused(
        state, words, tmp_path, monkeypatch):
    """With the tier ON (a threshold this order is far below) the server values the pair
    on its quote, and refuses the replacement on one that is not usable - AFTER the
    cancel: the resting order is gone. It is what the tree before the unit does, the SDK
    cannot read the tier, and the unit leaves it exactly as it was: stated for the owner,
    not closed."""
    before, quote_state = QUOTE_STATES[state]
    desk, order_id = _desk(tmp_path, monkeypatch)
    try:
        desk.trader.approver_required_above_usd = 5_000_000.0
        if before is not None:
            before(desk)
        _quotes_are(desk.stack, quote_state)

        reply = desk.to_market(order_id)

        assert desk.told == [FAILED] and words in str(reply.error), reply.error
        assert desk.broker.cancels == [order_id]
        assert desk.sent() == [lmt(PAIR, 'BUY', UNITS, RESTING_AT)] and desk.working() == []
    finally:
        desk.stack.close()
