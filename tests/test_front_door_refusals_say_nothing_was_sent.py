"""A refusal made before the trader is asked states that nothing was sent (BUG-182).

The two order request handlers - ``TraderServiceApi.place_order_simple`` (`mmr buy` /
`sell` / `close`) and ``TraderServiceApi.place_expressive_order`` (`approve`, a strategy's
executor) - and ``emergency_close_position`` refuse some requests themselves, before the
Trader is called: an action that is neither BUY nor SELL, an amount that cannot be sized,
a direct order that would open where proposals are required, an opening no approved
proposal authorises, an emergency close with no exact identity or no inventory. At that
point no intent has been claimed, no working exit cancelled and no order reserved, so
"nothing was sent" is true whenever one of them is made - and none of them said it: the
replies were plain failures, and a caller was left to read the words.

They now carry ``not_submitted``, in the words they always had. For each refusal this file
holds:

* the reply - the same sentence, the mark, the intent journal without a row for the
  request, nothing at the broker and nothing cancelled;
* that the strategy executor files the reply as it did (its own classifier, asked with
  and without the mark: REFUSED both ways - the mark changes no decision);
* that ``approve`` ends the proposal FAILED and answers "never sent", as it did.

Real stack: the review harness (tests/test_proposal_match_wiring.py) - the real handler,
Trader on the durable journal, splitter, risk gate, executioner; a broker that takes every
order.
"""
import pytest
from ib_async import Position

from review.test_review_order_contract import _stock
from test_proposal_match_wiring import (
    MISMATCH, _approval_trader, _audit, _close, _nothing_reached_the_broker, _proposal, _store, _wire)
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.submission_outcome import CLOSE, OPEN, PROTECTIVE, REJECTED, classify_submission

DIRECT = ('Direct order rejected: require_proposal_approval is true. New trades must go through '
          'propose → approve (see `mmr propose` and `mmr approve`). Orders that reduce an existing '
          'position (closes, resize trims) are exempt automatically. If this order was meant to reduce a '
          'position: the trader read none that it reduces - the broker reports none for this account, '
          'or IB has not reported it yet (in the moments after a fill); in that case repeat the request '
          'as a new one.')
INTENT = 'front-door-1'


def _direct(trader, action, quantity, amount=None, limit=10.5):
    return TraderServiceApi(trader).place_order_simple(
        _audit(), action, equity_amount=amount, quantity=quantity, limit_price=limit,
        market_order=False, client_intent_id=INTENT)


async def _invalid_action(trader):
    return await _direct(trader, 'BYU', 10.0)


async def _a_direct_order_that_would_open(trader):
    return await _direct(trader, 'BUY', 10.0)


async def _an_amount_with_no_exchange_rate(trader):
    trader.convert_notional = lambda value, currency: None
    return await _direct(trader, 'BUY', None, amount=1000.0)


async def _an_amount_that_cannot_be_sized(trader):
    def unsizable(*arguments, **named):
        raise ValueError('the amount buys less than one share')

    trader.executioner.helper_create_order = unsizable
    return await _direct(trader, 'BUY', None, amount=1000.0)


async def _an_opening_with_no_proposal(trader):
    return await TraderServiceApi(trader).place_expressive_order(
        _audit(), 'BUY', 7.0, {'order_type': 'MARKET'}, client_intent_id=INTENT)


async def _an_opening_that_differs_from_its_proposal(trader):
    proposal = _proposal()
    pid = _store(trader, proposal)
    return await TraderServiceApi(trader).place_expressive_order(
        **_wire(pid, proposal, quantity=8.0, client_intent_id=INTENT))


async def _an_emergency_close_with_no_exact_identity(trader):
    return await TraderServiceApi(trader).emergency_close_position(0, 10.0, 'orb_audit', INTENT)


async def _an_emergency_close_with_nothing_held(trader):
    return await TraderServiceApi(trader).emergency_close_position(100, 10.0, 'orb_audit', INTENT)


# refusal -> (how it is asked for, the whole sentence)
FRONT_DOOR = {
    'direct: an action that is neither BUY nor SELL': (
        _invalid_action, 'invalid action \'BYU\': expected "BUY" or "SELL"'),
    'direct: an order that would open where proposals are required': (
        _a_direct_order_that_would_open, DIRECT),
    'direct: an amount and no exchange rate': (
        _an_amount_with_no_exchange_rate, 'Cannot size base-currency amount: FX rate unavailable'),
    'direct: an amount that cannot be sized': (
        _an_amount_that_cannot_be_sized, 'Cannot resolve order quantity: the amount buys less than one share'),
    'approve: an opening with no proposal': (
        _an_opening_with_no_proposal, 'Opening authorization refused: an approved proposal ID is required'),
    'approve: an opening that differs from its proposal': (
        _an_opening_that_differs_from_its_proposal, MISMATCH),
    'emergency close: no exact identity': (
        _an_emergency_close_with_no_exact_identity,
        'emergency close requires exact conId and finite positive quantity'),
    'emergency close: nothing held': (
        _an_emergency_close_with_nothing_held, 'emergency close has no confirmed broker inventory'),
}


@pytest.fixture
def trader(tmp_path):
    harness = _approval_trader(tmp_path)
    yield harness
    _close(harness)


@pytest.mark.asyncio
@pytest.mark.parametrize('refusal', sorted(FRONT_DOOR))
async def test_a_front_door_refusal_states_that_nothing_was_sent_in_the_words_it_had(trader, refusal):
    ask, sentence = FRONT_DOOR[refusal]
    result = await ask(trader)

    assert not result.is_success()
    assert str(result.error) == sentence, 'the words are read by callers and pinned elsewhere: unchanged'
    assert result.not_submitted is True
    # ... and it is true: the request was never recorded, nothing reached the broker,
    # nothing was cancelled.
    assert trader.server_order_journal().get(INTENT) is None
    assert _nothing_reached_the_broker(trader)
    assert trader.client.ib.cancelOrder.call_count == 0


@pytest.mark.parametrize('refusal', sorted(FRONT_DOOR))
@pytest.mark.parametrize('kind', [OPEN, CLOSE, PROTECTIVE])
def test_the_executor_files_a_front_door_refusal_as_it_did_before_the_mark(refusal, kind):
    """The strategy executor files a failed reply with ``classify_submission`` and the
    reply's ``not_submitted``. Every sentence above is a refusal to it by its words alone;
    the mark agrees and decides nothing."""
    sentence = FRONT_DOOR[refusal][1]
    if refusal.startswith('emergency close') or 'cannot be sized' in refusal or 'exchange rate' in refusal \
            or 'neither BUY nor SELL' in refusal:
        # Not sentences the executor's submission filing ever receives (the emergency close's
        # reply is read for success only; the others are the direct door's): with the mark
        # they are a refusal, which is what they are.
        assert classify_submission(kind, True, False, sentence, True, False) == REJECTED
        return
    without = classify_submission(kind, True, False, sentence, False, False)
    marked = classify_submission(kind, True, False, sentence, True, False)
    assert without == marked == REJECTED


@pytest.mark.asyncio
async def test_approve_ends_a_proposal_refused_at_the_front_door_failed_as_it_did(tmp_path):
    """``sdk.approve`` files a server failure without 'UNKNOWN:' as FAILED and answers
    "never sent" itself. Driven here through its own branch: the handler's reply for a
    request that differs from the approved row, handed to the rule approve applies."""
    trader = _approval_trader(tmp_path)
    try:
        proposal = _proposal()
        pid = _store(trader, proposal)
        result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal, quantity=8.0))
        assert not result.is_success() and result.not_submitted is True
        # What approve reads of it (trader/sdk.py, the failure branch): no 'UNKNOWN:' and
        # no reduction receipt -> FAILED, "never sent".
        assert 'UNKNOWN:' not in str(result.error) and result.obj is None
        store = ProposalStore(trader.duckdb_path)
        assert store.try_transition(pid, 'APPROVED', 'FAILED')
        assert store.get(pid).status == 'FAILED'
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_an_exit_is_not_refused_at_the_front_door_and_carries_no_mark(tmp_path):
    """The control: where proposals are required, a close, the reduction of a crossing
    order and a strategy's close still go to the Trader and are placed - a placed order's
    reply states nothing of the kind."""
    trader = _approval_trader(tmp_path, held=100)
    trader.get_positions = lambda: [Position(trader.ib_account, _stock(), 100.0, 10)]
    try:
        api = TraderServiceApi(trader)
        close = await api.place_order_simple(_stock(), 'SELL', None, 40.0, None, market_order=True)
        strategy = await api.place_expressive_order(
            _stock(), 'SELL', 60.0, {'order_type': 'MARKET'}, algo_name='orb_audit')
        assert close.is_success() and strategy.is_success(), (close.error, strategy.error)
        assert close.not_submitted is False and strategy.not_submitted is False
        assert [(t.order.action, float(t.order.totalQuantity), t.order.orderType) for t in trader.placed] == [
            ('SELL', 40.0, 'MKT'), ('SELL', 60.0, 'MKT')]
    finally:
        _close(trader)


# --------------------------------------------------------------------------- the caller who meant a reduction
#
# BUG-177, the part that needs no decision. The direct door's refusal is also what a close
# gets in the moment after its position was bought, before IB has reported it: the server
# cannot tell "nothing is held" from "not reported yet". The refusal says both, once.

_FILED_BY = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject',
             'refus', 'risk gate', 'margin', 'leverage')
_AS_IT_WAS = ('Direct order rejected: require_proposal_approval is true. New trades must go through '
              'propose → approve (see `mmr propose` and `mmr approve`). Orders that reduce an existing '
              'position (closes, resize trims) are exempt automatically.')


@pytest.mark.asyncio
async def test_the_direct_refusal_names_both_things_the_server_cannot_tell_apart(trader):
    result = await _direct(trader, 'SELL', 10.0)            # a "close" of shares the server does not see
    said = str(result.error)
    assert said.startswith(_AS_IT_WAS), 'the words callers read stand, and come first'
    added = said[len(_AS_IT_WAS):]
    assert 'the broker reports none for this account' in added
    assert 'IB has not reported it yet' in added and 'repeat the request as a new one' in added
    # One sentence, and none of the words a caller files a reply by.
    assert added.count('. ') == 0 and added.endswith('.')
    lowered = added.lower()
    assert not [word for word in _FILED_BY if word.lower() in lowered]
    # Filed as before by the executor's classifier, with the mark and without it ...
    for kind in (OPEN, CLOSE, PROTECTIVE):
        assert classify_submission(kind, True, False, said, False, False) == REJECTED
        assert classify_submission(kind, True, False, said, True, False) == REJECTED
    # ... and `mmr close` still recognises it as "no share reduces" (trader/sdk.py).
    from trader.sdk import MMR
    assert any(sentence in said for sentence in MMR._NO_SHARE_REDUCES)
    # Nothing was filed for it: the same request can be asked again, and is judged again.
    assert trader.server_order_journal().get(INTENT) is None
    trader.get_positions = lambda: [Position(trader.ib_account, _stock(), 10.0, 10)]
    again = await TraderServiceApi(trader).place_order_simple(
        _stock(), 'SELL', None, 10.0, None, market_order=True, client_intent_id=INTENT)
    assert again.is_success(), again.error
    assert [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed] == [('SELL', 10.0)]
