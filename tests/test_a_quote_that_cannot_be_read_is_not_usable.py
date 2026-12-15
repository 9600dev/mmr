"""A quote that could not be READ is not a quote an opening may be sized or valued on
(D61; owner decision 7 of 2026-12-13: "... unknown age refuses; openings only").

``Trader.opening_quote`` - the server's answer to ``get_opening_quote`` - reads the
instrument's quote once. When that read RAISES (market data dark: IB 10197, a venue with
no subscription, a farm that is down) or hands back nothing, the answer is ``usable:
False`` with "no market data (<what failed>)" and no price. It is the state the two
callers need the answer most in:

* ``mmr to-market N`` of a resting limit that would OPEN: the server refuses a market
  order that opens and that it cannot value ("no price available to value the
  position"). Asked after the cancel, that refusal leaves nothing: the limit is gone and
  no replacement exists. Measured on the tree before the unit (a3e90556), through the
  stack below: cancel requests [1], nothing left working. With the answer "not usable"
  the cancel is never requested and the limit goes on resting.
* ``approve`` of an AMOUNT that opens: nothing can be sized; the proposal ends FAILED,
  "nothing was sent", and the reply says what failed.

Until this file the branch was held by nothing: answered ``usable: True``, every test of
the unit still passed (the fake servers RAISE a failed read at the RPC call, in front of
the production reader, and ``opening_quote_unreadable`` was used by no test).

Both callers are driven through the real reader here: the SDK over the real RPC handlers
(``TraderServiceApi.get_opening_quote`` -> ``Trader.opening_quote`` -> the adapter's
read, which raises), the real book, Trader, gate and journal, and the staged broker
(``Desk``, tests/test_to_market_at_the_broker.py); approve through
tests/test_approve_sizes_an_amount_on_the_servers_quote.py's stack. And an EXIT in the
same state goes out as it did before the unit: it is not asked.
"""
from __future__ import annotations

import datetime as dt

import pytest

from gate_harness import GateClock
from opening_quote_support import opening_quote_answer, opening_quote_unreadable
from staged_broker import audit, other
from test_approve_sizes_an_amount_on_the_servers_quote import APPROVALS, FRESH, OWN, _run
from test_to_market_at_the_broker import CONVERTED, NOT_CANCELLED, Desk, lmt, mkt

NO_PRICES = {'age_s': None, 'last': None, 'bid': None, 'ask': None, 'close': None}


# --------------------------------------------------------------------------- the reader
@pytest.mark.parametrize('failure, words', [
    (ConnectionError('the market data farm is not answering'),
     'no market data (ConnectionError: the market data farm is not answering)'),
    (TimeoutError('no tick within 4s'), 'no market data (TimeoutError: no tick within 4s)'),
    (ValueError('Requested market data is not subscribed'),
     'no market data (ValueError: Requested market data is not subscribed)'),
])
def test_a_read_that_raises_is_answered_not_usable_with_what_failed_and_no_price(failure, words):
    assert opening_quote_unreadable(failure) == {'usable': False, 'reason': words, **NO_PRICES}


def test_a_read_that_hands_back_nothing_is_answered_not_usable():
    assert opening_quote_answer(None) == {
        'usable': False, 'reason': 'no market data (no quote was returned)', **NO_PRICES}


# --------------------------------------------------------------------------- to-market
def _desk(tmp_path, monkeypatch, **stack_kwargs) -> Desk:
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one trading day, whatever the wall clock
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    return Desk(tmp_path, gate=True, **stack_kwargs)


def _market_data_goes_dark(desk, contract) -> None:
    """From here on the adapter's read of this instrument's quote raises."""
    del desk.broker.quotes[contract.conId]


@pytest.mark.parametrize('instrument, side, quantity, limit', [
    (other, 'BUY', 45, 19.25),
    (audit, 'SELL', 35, 10.75),
], ids=['a-buy-that-opens-a-long', 'a-sell-that-opens-a-short'])
def test_a_resting_limit_that_would_open_is_not_cancelled_while_its_quote_cannot_be_read(
        instrument, side, quantity, limit, tmp_path, monkeypatch):
    """Flat. The limit rests; market data goes dark; `to-market`. No cancel request reaches
    the broker, the limit is still working, and the reply says nothing was sent and what
    failed."""
    contract = instrument()
    desk = _desk(tmp_path, monkeypatch)
    try:
        order_id = desk.rest(contract, side, quantity, limit)
        _market_data_goes_dark(desk, contract)

        reply = desk.to_market(order_id)

        assert desk.told == [NOT_CANCELLED] and reply.not_submitted is True, reply.error
        assert desk.broker.cancels == [], 'the limit was cancelled for a replacement the server refuses'
        assert desk.sent() == [lmt(contract, side, quantity, limit)]
        assert desk.working() == [(contract.conId, side, float(quantity), 'LMT')]
        assert reply.error == (
            f'Order #{order_id} was NOT cancelled: its market replacement would open and {contract.symbol} '
            f'has no quote it can be valued on - no market data (ConnectionError: no market data for '
            f'{contract.symbol}).')
    finally:
        desk.stack.close()


def test_without_the_question_that_limit_is_cancelled_and_nothing_replaces_it(tmp_path, monkeypatch):
    """Why the answer has to be "not usable": the same state with the question answered
    "usable" (a server that says so, whatever it read). The limit is cancelled, the server
    cannot value the market order that would open and refuses it, and nothing is left -
    what the tree before the unit did."""
    desk = _desk(tmp_path, monkeypatch)
    try:
        order_id = desk.rest(other(), 'BUY', 45, 19.25)
        _market_data_goes_dark(desk, other())
        desk.service.get_opening_quote = lambda contract: {'usable': True, 'reason': '', **NO_PRICES}

        reply = desk.to_market(order_id)

        assert not reply.is_success()
        assert desk.broker.cancels == [order_id] and desk.working() == []
    finally:
        desk.stack.close()


@pytest.mark.parametrize('held, instrument, side, quantity, limit', [
    (dict(held=100), audit, 'SELL', 100, 10.75),
    (dict(other_held=-45), other, 'BUY', 45, 19.25),
], ids=['a-sell-limit-on-a-long', 'a-cover-of-a-short'])
def test_a_resting_exit_is_converted_as_before_while_its_quote_cannot_be_read(
        held, instrument, side, quantity, limit, tmp_path, monkeypatch):
    """The exit in the same state: it reduces, so it is not asked (a server that raises on
    the question), it is cancelled and its market replacement is working. The same on the
    tree before the unit."""
    contract = instrument()
    desk = _desk(tmp_path, monkeypatch, **held)
    try:
        order_id = desk.rest(contract, side, quantity, limit)
        _market_data_goes_dark(desk, contract)

        def not_for_an_exit(contract):
            raise AssertionError('get_opening_quote was asked for an order that reduces a position')
        desk.service.get_opening_quote = not_for_an_exit

        reply = desk.to_market(order_id)

        assert desk.told == [CONVERTED], reply.error
        assert desk.broker.cancels == [order_id]
        assert desk.sent() == [lmt(contract, side, quantity, limit), mkt(contract, side, quantity)]
        assert desk.working() == [(contract.conId, side, float(quantity), 'MKT')]
    finally:
        desk.stack.close()


# --------------------------------------------------------------------------- approve
def _the_servers_read_of_the_quote_raises(trader) -> None:
    async def dark(contract, *args, **kwargs):
        raise ConnectionError('market data is not subscribed for this session')
    trader.client.get_snapshot = dark


@pytest.mark.parametrize('side, order_type', APPROVALS, ids=lambda value: value)
def test_an_amount_that_opens_is_failed_and_nothing_is_sent_while_the_quote_cannot_be_read(side, order_type):
    """Flat: every approval opens. The server's own read of the quote raises; its answer is
    "not usable", so approve sends nothing, ends the proposal FAILED, flags "nothing was
    sent" and passes on what failed."""
    placed, answer, status, asked = _run(side, order_type, FRESH, arrange=_the_servers_read_of_the_quote_raises)

    assert placed == []
    assert not answer.is_success() and answer.not_submitted is True
    assert status == 'FAILED', f'the proposal was left {status}'
    assert (f'{OWN.symbol} has no quote an opening can be sized on - no market data '
            f'(ConnectionError: market data is not subscribed for this session). '
            f'Re-propose when it trades.') in answer.error
    assert asked == {'get_snapshot': 0, 'get_opening_quote': 1}
