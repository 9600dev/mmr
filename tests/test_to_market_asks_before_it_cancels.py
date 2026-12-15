"""`mmr to-market N` of an order whose market replacement would OPEN asks the server
about the instrument's quote BEFORE it cancels (D61 rule 3; owner decision 7 of
2026-12-13, "openings only").

A market order that opens is valued on the quote, and the server places no opening that
would be valued on a quote that is not usable (seconds old at most, live data, no halt,
not older than a recorded loss of market data). `to-market` is a cancel and then a
placement: without a look before the cancel, the resting limit is cancelled, its
replacement is refused, and the order is simply gone - the hazard of 2026-12-08 in a new
place. So the question the server will ask of the replacement is asked of the server
first (``get_opening_quote``), and on "not usable" nothing is cancelled and the reply
says why.

Asked ONLY for a replacement that would open, as far as the client can know it: the
position was read, and the order does not reduce it. An order that reduces a position is
not asked; neither is one whose position could not be read - it may be an exit, and it is
converted as it always was (the server judges what it then classifies as opening).

The floor is tests/test_to_market_machine.py's: the production SDK against the
production server side of the conversation, the test playing the broker. What the
question changes at the broker, through the whole real stack, and that no exit is
affected, is in tests/test_approve_and_to_market_on_an_unusable_quote_exits.py.
"""
from __future__ import annotations

import logging

import pytest

from command_harness import no_role_and_no_key
from test_to_market_machine import AMD, SHOP, Floor

OLD = 'the last tick arrived 3725s ago; an opening needs one within 60s (opening_quote_max_age_s)'
CONFIRMED = [('end', 'Cancelled', 'reported')]


@pytest.fixture(autouse=True)
def _quiet_and_unrestricted():
    logging.disable(logging.CRITICAL)
    try:
        with no_role_and_no_key():
            yield
    finally:
        logging.disable(logging.NOTSET)


def _floor(held, *, quote_unusable=OLD, **kwargs) -> Floor:
    floor = Floor({AMD.conId: held, SHOP.conId: 200}, **kwargs)
    floor.quote_unusable = quote_unusable
    return floor


def _methods(floor) -> list:
    return [call.method for call in floor.rpc.calls]


def _sent(floor) -> list:
    return [(placed.side, placed.total, placed.spec['order_type']) for _, placed in floor.replacements]


# --------------------------------------------------------------------------- the refusal
@pytest.mark.parametrize('held, side', [(0, 'BUY'), (0, 'SELL'), (200, 'BUY'), (-200, 'SELL')],
                         ids=['flat-buy', 'flat-sell', 'adds-to-a-long', 'adds-to-a-short'])
def test_an_order_whose_replacement_would_open_is_not_cancelled_on_a_quote_that_is_not_usable(held, side):
    floor = _floor(held)
    order = floor.rest(side, 70)

    result = floor.to_market(order, script=CONFIRMED)

    assert not result.is_success() and result.not_submitted is True
    assert floor.cancel_requests == [] and floor.replacements == []
    assert floor.rpc.changes() == [], 'no call that can place, change or cancel anything may be made'
    assert order.status == 'Submitted' and floor.trade(order.order_id).orderStatus.status == 'Submitted'
    assert result.error == (f'Order #{order.order_id} was NOT cancelled: its market replacement would open and '
                            f'AMD has no quote it can be valued on - {OLD}.')
    assert 'UNKNOWN' not in result.error and 'DEFERRED' not in result.error


def test_the_question_is_asked_before_anything_is_cancelled_and_once():
    """The wrong repair: cancel, then ask. Here the answer is "usable", so the cancel does
    follow - after the question."""
    floor = _floor(0, quote_unusable='')
    order = floor.rest('BUY', 70)

    assert floor.to_market(order, script=CONFIRMED).is_success()

    methods = _methods(floor)
    assert methods.count('get_opening_quote') == 1
    assert methods.index('get_opening_quote') < methods.index('cancel_order')
    assert floor.cancel_requests == [order.order_id] and _sent(floor) == [('BUY', 70, 'MARKET')]


def test_it_is_asked_about_the_instrument_of_the_order():
    floor = _floor(0)
    order = floor.rest('BUY', 70)
    floor.to_market(order, script=CONFIRMED)
    asked = floor.rpc.only('get_opening_quote').arguments['contract']
    assert asked.conId == AMD.conId


def test_a_service_that_cannot_be_asked_cancels_nothing():
    """A trader_service without the question, or one that does not answer it: the cancel
    is not sent on a guess, and the reply says nothing was."""
    floor = _floor(0, quote_unusable='')

    def no_answer(contract):
        raise TimeoutError('get_opening_quote timed out')
    floor.get_opening_quote = no_answer
    order = floor.rest('BUY', 70)

    result = floor.to_market(order, script=CONFIRMED)

    assert not result.is_success() and result.not_submitted is True
    assert floor.cancel_requests == [] and floor.replacements == []
    assert 'was NOT cancelled' in result.error and 'could not be asked' in result.error


@pytest.mark.parametrize('answer', [None, 'yes', {}, {'usable': 1, 'reason': ''}, {'usable': 'True'}])
def test_only_the_boolean_true_is_usable(answer):
    floor = _floor(0, quote_unusable='')
    floor.get_opening_quote = lambda contract: answer
    order = floor.rest('BUY', 70)

    result = floor.to_market(order, script=CONFIRMED)

    assert not result.is_success() and floor.cancel_requests == [] and floor.replacements == []


def test_the_approval_policy_still_answers_first_and_in_its_own_words():
    floor = _floor(0, approval_required=True)
    order = floor.rest('BUY', 70)

    result = floor.to_market(order, script=CONFIRMED)

    assert not result.is_success() and 'require_proposal_approval is on' in result.error
    assert 'get_opening_quote' not in _methods(floor)


# --------------------------------------------------------------------------- what is not asked
@pytest.mark.parametrize('held, side', [(200, 'SELL'), (-200, 'BUY')], ids=['sell-on-a-long', 'cover-of-a-short'])
@pytest.mark.parametrize('approval', [False, True])
def test_an_order_that_reduces_a_position_is_converted_as_before_and_is_not_asked(held, side, approval):
    floor = _floor(held, approval_required=approval)

    def not_for_an_exit(contract):
        raise AssertionError('get_opening_quote was asked for an order that reduces a position')
    floor.get_opening_quote = not_for_an_exit
    order = floor.rest(side, 70)

    result = floor.to_market(order, script=CONFIRMED)

    assert result.is_success(), result.error
    assert floor.cancel_requests == [order.order_id] and _sent(floor) == [(side, 70, 'MARKET')]
    assert 'get_opening_quote' not in _methods(floor)


@pytest.mark.parametrize('held, side', [(200, 'SELL'), (-200, 'BUY'), (0, 'BUY')])
def test_an_order_whose_position_cannot_be_read_is_converted_as_before_and_is_not_asked(held, side):
    """The client's positions read does not answer: "does it reduce?" is False, and the
    order may be an exit. It is not held back on a guess about the quote."""
    floor = _floor(held)
    floor.positions_unreadable = True
    order = floor.rest(side, 70)

    result = floor.to_market(order, script=CONFIRMED)

    assert result.is_success(), result.error
    assert floor.cancel_requests == [order.order_id] and _sent(floor) == [(side, 70, 'MARKET')]
    assert 'get_opening_quote' not in _methods(floor)


def test_a_position_row_with_no_size_is_a_position_that_is_not_known():
    from ib_async import Position
    floor = _floor(200)
    floor.get_positions = lambda: [Position('DU_TO_MARKET', AMD, None, None)]
    order = floor.rest('SELL', 70)

    result = floor.to_market(order, script=CONFIRMED)

    assert result.is_success(), result.error
    assert floor.cancel_requests == [order.order_id] and _sent(floor) == [('SELL', 70, 'MARKET')]
    assert 'get_opening_quote' not in _methods(floor)


def test_on_a_usable_quote_an_opening_order_is_converted_as_before():
    floor = _floor(0, quote_unusable='')
    order = floor.rest('SELL', 70)

    result = floor.to_market(order, script=[('quiet',), ('end', 'Cancelled', 'reported')])

    assert result.is_success()
    assert floor.cancel_requests == [order.order_id] and _sent(floor) == [('SELL', 70, 'MARKET')]
