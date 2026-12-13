"""One reading of the reply to a direct order: buy, sell, buy_option, sell_option. (BUG-73)

All four end in the same RPC, ``place_order_simple``, and the server has one
vocabulary for its answer. Two of its answers are not what they look like:

  * an order that CROSSES the position is placed as two halves, and when the
    opening half was refused - or its fate is unknown - the reply is still a
    SUCCESS object (the reduction half was placed) that says so only in
    ``execution_outcome`` and in an ``error`` beginning ``PARTIAL:``;
  * a reply that never arrives is an exception out of the RPC client, raised
    after the request may have reached a server that places what it received
    whether or not the client is still listening.

``MMR.buy`` / ``MMR.sell`` read both: the first is a failure that names the
reduction's order ids and what the reduction displaced, the second a failed
result that says UNKNOWN. ``MMR.buy_option`` / ``MMR.sell_option`` returned the
reply unread and let the exception out: selling 5 contracts against 3 held was
answered `success`, and `mmr options sell` printed it. They now go through the
same reading (``MMR._direct_order_outcome``) and answer a lost reply UNKNOWN.

What is stated here, at the SDK - the real ``MMR`` over a recording RPC client;
the server's side of it is tests/test_option_reply_envelope.py and
tests/test_option_orders_at_the_broker.py, over the real handler and Trader:

  1. THE TABLE. Every kind of answer x each of the four methods: the caller
     is told `success` only when the order went out whole - placed in full, or
     crossing with its opening half SUBMITTED - and a failure carries what the
     server said: the reduction's order ids, the exits it displaced, "nothing
     was sent" exactly when the server marked it.
  2. Whatever became of the opening half, in whatever word: only SUBMITTED is
     a success.
  3. The reading itself, for ANY reply: it turns a crossing order whose
     opening half is not SUBMITTED into a failure and hands every other reply
     back as the very object it was given.
  4. A stock order and an option order answered alike are told alike.
  5. THE WIRE. An option order is the RPC call it always was: one call, no
     positional argument, the eight keyword arguments and no other - no client
     intent id, no approver key (not even one the shell carries), no overnight
     permission - whatever the order and whatever comes back.
  6. A reply that never arrives, in every way the real RPC client ends a call
     without an answer: UNKNOWN, the order named, one attempt, never "nothing
     was sent". What fails BEFORE the order is handed over is not UNKNOWN.
  7. What `mmr options buy|sell` prints for each.
"""
import copy
import datetime as dt
import json

import pytest
from hypothesis import given, settings, strategies as st
from ib_async import Contract, Order, OrderStatus, Trade

from agent_surface_harness import (UNANSWERED, RecordingRpc, far_side, no_role_from_the_shell,  # noqa: F401
                                   nothing_leaves_the_process, run_mmr, sdk_over)
from non_stock_harness import definition
from trader.common.reactivex import SuccessFail
from trader.messaging.clientserver import pack, unpack
from trader.sdk import MMR

METHODS = ('buy', 'sell', 'buy_option', 'sell_option')
SIDE = {'buy': 'BUY', 'sell': 'SELL', 'buy_option': 'BUY', 'sell_option': 'SELL'}

STOCK = Contract(secType='STK', conId=4036812, symbol='BHP', exchange='SMART', primaryExchange='ASX', currency='AUD')
CALL = dict(conId=4242, symbol='AAPL', secType='OPT', exchange='SMART', currency='USD', multiplier='100')
# The eight keyword arguments an option order has always been sent with.
OPTION_ORDER = ('contract', 'action', 'equity_amount', 'quantity', 'limit_price', 'market_order',
                'stop_loss_percentage', 'debug')

DISPLACED = 'cancelled working STP SELL 3 @ 2.15 (order 41): exits may not exceed the position'
SERVER_INTENT = 'simple:5f0c2a7191be07d45f0c2a7191be07d4'       # the id the server journals an order under
GATE = 'risk gate rejected: position concentration too high'
NOT_APPROVED = 'opening exposure requires an approved proposal'
NO_RECEIPT = 'UNKNOWN: broker submission did not return a receipt: socket dropped during the send'


# --------------------------------------------------------------------------- the server's answers

def _trade(action, order_id=1090, quantity=3):
    return Trade(Contract(conId=4242), Order(orderId=order_id, action=action, totalQuantity=quantity,
                                             orderType='LMT', lmtPrice=1.0),
                 OrderStatus(orderId=order_id, status='Submitted'))


def _placed(action):
    reply = SuccessFail.success(obj=_trade(action, quantity=5))
    reply.warnings = [DISPLACED]
    reply.client_intent_id = SERVER_INTENT
    return reply


def _crossing(action, opening, words='', displaced=(DISPLACED,), reduction_ids=(1090,)):
    """The reply to an order of 5 against 3 held, as the RPC handler builds it
    (trader_service_api.place_order_simple): a SUCCESS around the reduction's
    trade, the exits the reduction displaced, the server's intent id, both
    halves in ``execution_outcome`` - and, unless the opening half was
    SUBMITTED, the sentence that says so in ``error``."""
    reply = SuccessFail.success(obj=_trade(action, order_id=reduction_ids[0] if reduction_ids else 0))
    reply.warnings = list(displaced)
    reply.client_intent_id = SERVER_INTENT
    half = {'status': opening, 'quantity': 2.0}
    if opening == 'SUBMITTED':
        half['order_ids'] = [1091]
    else:
        half['error'] = words
        reply.error = f'PARTIAL: reduction SUBMITTED; opening {opening}: {words}'
    reply.execution_outcome = {
        'reduction': {'status': 'SUBMITTED', 'quantity': 3.0, 'order_ids': list(reduction_ids)}, 'opening': half}
    return reply


def _refused(action):
    reply = SuccessFail.fail(error=GATE)
    reply.client_intent_id = SERVER_INTENT
    return reply


def _nothing_sent(action):
    reply = SuccessFail.never_sent(error=f'REJECTED: intent {SERVER_INTENT}: {GATE}')
    reply.client_intent_id = SERVER_INTENT
    return reply


LOST = TimeoutError('RPC place_order_simple timed out after 30s; outcome UNKNOWN')

# name -> (the server's answer to an order on this side, or the exception the call raises; went out whole?)
ANSWERS = {
    'placed in full': (_placed, True),
    'crossing: both halves placed': (lambda action: _crossing(action, 'SUBMITTED'), True),
    'crossing: the opening half REJECTED': (lambda action: _crossing(action, 'REJECTED', NOT_APPROVED), False),
    'crossing: the opening half UNKNOWN': (lambda action: _crossing(action, 'UNKNOWN', NO_RECEIPT), False),
    'refused': (_refused, False),
    'refused, nothing was sent': (_nothing_sent, False),
    'the call raised TimeoutError': (LOST, False),
}
CROSSING_NOT_WHOLE = {'crossing: the opening half REJECTED': 'REJECTED', 'crossing: the opening half UNKNOWN': 'UNKNOWN'}


def _over_the_wire(reply):
    """The reply as the client decodes it: through the real encoding and the
    restricted unpickler, so nothing is read here that would not arrive."""
    return unpack(pack(reply))


def _desk(answer, action):
    """A recording trader_service that answers every order with ``answer``
    (built afresh, and decoded from the wire) or raises it."""
    def place(*args, **kwargs):
        if isinstance(answer, BaseException):
            raise answer
        return _over_the_wire(answer(action))
    return RecordingRpc(place_order_simple=place, resolve_contract=[definition(**CALL)])


def _send(method, rpc, quantity=5, limit=1.0, market=False):
    """One order of 5 at a limit of 1.00 through ``method``."""
    sdk = sdk_over(rpc)
    if method in ('buy', 'sell'):
        sdk._contract_map = {'BHP': STOCK}
        return getattr(sdk, method)('BHP', quantity=quantity, limit_price=limit, market=market)
    return getattr(sdk, method)('AAPL', '2026-03-20', 250.0, 'C', quantity, limit_price=limit, market=market)


# --------------------------------------------------------------------------- 1. the table

@pytest.mark.parametrize('method', METHODS)
@pytest.mark.parametrize('answer', ANSWERS)
def test_an_order_is_told_as_a_success_only_when_it_went_out_whole(answer, method):
    reply, whole = ANSWERS[answer]
    rpc = _desk(reply, SIDE[method])

    told = _send(method, rpc)

    (sent,) = rpc.made('place_order_simple')                      # one attempt, whatever came back
    assert sent.kwargs['action'] == SIDE[method] and sent.kwargs['quantity'] == 5
    assert told.is_success() is whole, f'{method}: the server answered {answer!r}'

    if answer in CROSSING_NOT_WHOLE:
        status = CROSSING_NOT_WHOLE[answer]
        assert str(told.error).startswith(f'PARTIAL: reduction SUBMITTED; opening {status}: ')
        assert told.obj['reduction'] == {'status': 'SUBMITTED', 'quantity': 3.0, 'order_ids': [1090]}
        assert told.obj['opening']['status'] == status and told.obj['opening']['quantity'] == 2.0
        assert told.warnings == [DISPLACED], 'the stop the reduction displaced is missing from the failure'
        assert told.not_submitted is False, 'the reduction IS at the broker: never "nothing was sent"'
        # the handle both halves are found by: the id the client sent with a stock order, the server's own
        # for an option order (the client sends none)
        assert told.client_intent_id == sent.kwargs.get('client_intent_id', SERVER_INTENT)
        assert told.client_intent_id.startswith('direct:' if method in ('buy', 'sell') else 'simple:')
    elif answer == 'refused':
        assert told.error == GATE and told.not_submitted is False
    elif answer == 'refused, nothing was sent':
        assert GATE in told.error and told.not_submitted is True
    elif answer == 'the call raised TimeoutError':
        assert str(told.error).startswith('UNKNOWN') and str(LOST) in told.error
        assert told.exception is LOST and told.not_submitted is False
    else:                                                         # it went out whole: the server's order, and what it displaced
        assert told.error is None
        assert told.obj.order.orderId == 1090 and told.warnings == [DISPLACED]


@pytest.mark.parametrize('method', METHODS)
def test_the_table_has_a_row_that_is_a_success_and_one_that_is_not_for_each_kind_of_order(method):
    """The table above cannot pass by answering one thing: per method it holds
    two successes and five failures, a crossing order among each."""
    verdicts = {answer: _send(method, _desk(reply, SIDE[method])).is_success() for answer, (reply, _) in ANSWERS.items()}
    assert sorted(answer for answer, success in verdicts.items() if success) == [
        'crossing: both halves placed', 'placed in full']
    assert len(verdicts) == 7


# --------------------------------------------------------------------------- 2. any word for the opening half

_WORDS = st.text(alphabet=st.characters(min_codepoint=32, max_codepoint=126), max_size=40)
_STATUSES = st.one_of(
    st.sampled_from(['SUBMITTED', 'REJECTED', 'UNKNOWN', 'DEFERRED', 'REFUSED', 'RETRYABLE', 'PARTIAL', 'CANCELLED',
                     '', 'submitted', 'Submitted', ' SUBMITTED', 'SUBMITTED ', 'NOT SUBMITTED', 'UNSUBMITTED']),
    st.text(alphabet=st.characters(min_codepoint=32, max_codepoint=126), max_size=12))
_DISPLACED = st.lists(st.sampled_from([DISPLACED, 'cancelled working TRAIL SELL 2 at 10% (order 57): exits may not '
                                                  'exceed the position']), max_size=2, unique=True)
_ORDER_IDS = st.lists(st.integers(min_value=1, max_value=2**31 - 1), min_size=1, max_size=2, unique=True)


@settings(max_examples=300, deadline=None)
@given(method=st.sampled_from(METHODS), status=_STATUSES, words=_WORDS, displaced=_DISPLACED, order_ids=_ORDER_IDS)
def test_whatever_became_of_the_opening_half_only_submitted_is_a_success(method, status, words, displaced, order_ids):
    """HARM. The operator who sold 5 against 3 held and reads `success`
    believes a short of 2 is open - or does not look for the 2 at all. The
    server has several words for an opening half that did not go out and may
    get more; none of them but SUBMITTED may read as the whole order placed."""
    action = SIDE[method]
    rpc = _desk(lambda side: _crossing(side, status, words, displaced, order_ids), action)

    told = _send(method, rpc)

    assert len(rpc.made('place_order_simple')) == 1
    assert told.is_success() is (status == 'SUBMITTED')
    if status != 'SUBMITTED':
        assert told.error == f'PARTIAL: reduction SUBMITTED; opening {status}: {words}'
        assert told.obj['reduction']['order_ids'] == order_ids, 'the reduction that IS working is not named'
        assert told.obj['opening'] == {'status': status, 'quantity': 2.0, 'error': words}
        assert told.warnings == displaced
        assert told.not_submitted is False
    else:
        assert told.obj.order.orderId == order_ids[0] and told.warnings == displaced


# --------------------------------------------------------------------------- 3. the reading itself

HELD_FOR_THE_OPEN = 'the regular session is closed: IB holds a market order until the next open'


def _any_reply(success, outcome, status, words, displaced, not_submitted, notes=None):
    """A reply of any shape the order RPC can produce. ``outcome``: 'none' (not
    a crossing order), 'halves' (both halves reported) or 'other' (the
    attribute holds something that is not a report of two halves). ``notes``:
    what ``MMR._place_order`` writes on the reply to a market order before it
    is read (None: the reply has no such attribute)."""
    reply = SuccessFail.success(obj=_trade('SELL')) if success else SuccessFail.fail(error=words)
    if success and outcome == 'halves' and status != 'SUBMITTED':
        reply.error = f'PARTIAL: reduction SUBMITTED; opening {status}: {words}'
    if not success and not_submitted:
        reply.not_submitted = True
    reply.warnings = list(displaced)
    if outcome == 'halves':
        reply.execution_outcome = {'reduction': {'status': 'SUBMITTED', 'quantity': 3.0, 'order_ids': [1090]},
                                   'opening': {'status': status, 'quantity': 2.0, 'error': words}}
    elif outcome == 'other':
        reply.execution_outcome = None
    if notes is not None:
        reply.notes = list(notes)
    return reply


def _everything_on(reply) -> dict:
    """Every attribute of a reply, with its lists and dicts copied: a reply
    that is passed on "as it came" has all of them as they were - none
    emptied, replaced, added or taken away."""
    return {name: copy.deepcopy(value) if isinstance(value, (list, dict)) else value
            for name, value in vars(reply).items()}


@settings(max_examples=400, deadline=None)
@given(success=st.booleans(), outcome=st.sampled_from(['none', 'halves', 'other']), status=_STATUSES, words=_WORDS,
       displaced=_DISPLACED, not_submitted=st.booleans(),
       intent=st.one_of(st.none(), st.just(''), st.just(SERVER_INTENT), st.text(max_size=20)),
       notes=st.sampled_from([None, [], [HELD_FOR_THE_OPEN]]))
def test_the_reading_turns_a_half_placed_crossing_into_a_failure_and_passes_every_other_reply_on(
        success, outcome, status, words, displaced, not_submitted, intent, notes):
    reply = _any_reply(success, outcome, status, words, displaced, not_submitted, notes)
    described = (reply.is_success(), reply.error, bool(reply.not_submitted), list(reply.warnings))
    as_it_came = _everything_on(reply)

    told = MMR._direct_order_outcome(reply, intent)

    if outcome == 'halves' and status != 'SUBMITTED':
        assert told is not reply and not told.is_success()
        assert told.error == described[1], 'the failure says what the server said'
        assert told.obj == {'reduction': {'status': 'SUBMITTED', 'quantity': 3.0, 'order_ids': [1090]},
                            'opening': {'status': status, 'quantity': 2.0, 'error': words}}
        assert told.warnings == displaced
        assert told.client_intent_id == intent
        assert told.not_submitted is False, 'a reduction was placed: this is never "nothing was sent"'
    else:
        assert told is reply, 'any other reply is the caller\'s as it came'
        assert (told.is_success(), told.error, bool(told.not_submitted), list(told.warnings)) == described
        # ... with everything on it: the same object emptied of its notes (what a market order's
        # caller reads about a held order) or of anything else is not the reply as it came
        assert _everything_on(told) == as_it_came


def test_the_reading_names_no_intent_unless_it_is_given_one():
    told = MMR._direct_order_outcome(_crossing('SELL', 'REJECTED', NOT_APPROVED))
    assert not told.is_success() and told.client_intent_id is None


# --------------------------------------------------------------------------- 4. stock and option orders alike

def _what_was_told(told):
    placed = told.obj if isinstance(told.obj, dict) else getattr(getattr(told.obj, 'order', None), 'orderId', None)
    return (told.is_success(), told.error, placed, list(told.warnings), bool(told.not_submitted))


@pytest.mark.parametrize('stock, its_option', [('buy', 'buy_option'), ('sell', 'sell_option')])
@pytest.mark.parametrize('answer', [name for name, (reply, _) in ANSWERS.items() if not isinstance(reply, BaseException)])
def test_an_option_order_is_told_what_a_stock_order_is_told_for_the_same_answer(answer, stock, its_option):
    """`mmr sell <option> --sectype OPT` and `mmr options sell` reach the same
    order entry; before the repair the first said `failed` and the second
    `success` for the very same reply."""
    reply, _ = ANSWERS[answer]
    as_a_stock = _send(stock, _desk(reply, SIDE[stock]))
    as_an_option = _send(its_option, _desk(reply, SIDE[its_option]))
    assert _what_was_told(as_an_option) == _what_was_told(as_a_stock)


@settings(max_examples=200, deadline=None)
@given(pair=st.sampled_from([('buy', 'buy_option'), ('sell', 'sell_option')]), success=st.booleans(),
       outcome=st.sampled_from(['none', 'halves']), status=_STATUSES, words=_WORDS, displaced=_DISPLACED,
       not_submitted=st.booleans())
def test_any_answer_is_told_alike_to_a_stock_order_and_an_option_order(
        pair, success, outcome, status, words, displaced, not_submitted):
    stock, its_option = pair
    answer = lambda action: _any_reply(success, outcome, status, words, displaced, not_submitted)  # noqa: E731
    as_a_stock = _send(stock, _desk(answer, SIDE[stock]))
    as_an_option = _send(its_option, _desk(answer, SIDE[its_option]))
    assert _what_was_told(as_an_option) == _what_was_told(as_a_stock)


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
@pytest.mark.parametrize('answer', sorted(CROSSING_NOT_WHOLE))
def test_a_half_placed_option_order_keeps_the_intent_the_server_journaled_it_under(answer, method):
    """The client sends no intent id with an option order; the server makes
    one and journals both halves under it. It is the handle the opening half
    is found by - an UNKNOWN one above all - so the failure built from the
    reply still carries it."""
    reply, _ = ANSWERS[answer]
    told = _send(method, _desk(reply, SIDE[method]))
    assert not told.is_success() and told.client_intent_id == SERVER_INTENT


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
@pytest.mark.parametrize('answer', ['placed in full', 'crossing: both halves placed', 'refused',
                                    'refused, nothing was sent'])
def test_an_option_reply_that_is_not_a_half_placed_crossing_is_the_servers_own(answer, method):
    """Not a copy with the same verdict: the object the client decoded, with
    everything on it - the trade, the intent id, the report of both halves."""
    reply, _ = ANSWERS[answer]
    decoded = []

    def place(**order):
        decoded.append(_over_the_wire(reply(SIDE[method])))
        return decoded[-1]

    told = _send(method, RecordingRpc(place_order_simple=place, resolve_contract=[definition(**CALL)]))
    assert told is decoded[0] and told.client_intent_id == SERVER_INTENT


# --------------------------------------------------------------------------- 5. the wire

_symbols = st.sampled_from(['AAPL', 'SPY', 'BRK B', 'ES', 'X'])
_expiries = st.dates(min_value=dt.date(2026, 1, 1), max_value=dt.date(2035, 12, 31))
_strikes = st.integers(min_value=1, max_value=2_000_000).map(lambda cents: cents / 100)
_rights = st.sampled_from(['C', 'P', 'c', 'p'])
_quantities = st.one_of(st.integers(min_value=1, max_value=5_000),
                        st.floats(min_value=0.01, max_value=5_000, allow_nan=False, allow_infinity=False))
_prices = st.one_of(st.tuples(st.none(), st.just(True)),
                    st.tuples(st.integers(min_value=1, max_value=500_000).map(lambda cents: cents / 100), st.just(False)),
                    st.tuples(st.integers(min_value=1, max_value=500_000).map(lambda cents: cents / 100), st.just(True)))
_con_ids = st.integers(min_value=1, max_value=2**31 - 1)


@settings(max_examples=300, deadline=None)
@given(method=st.sampled_from(['buy_option', 'sell_option']), symbol=_symbols, expiry=_expiries, strike=_strikes,
       right=_rights, quantity=_quantities, price=_prices, con_id=_con_ids, answer=st.sampled_from(sorted(ANSWERS)))
def test_an_option_order_is_the_rpc_call_it_always_was(method, symbol, expiry, strike, right, quantity, price,
                                                        con_id, answer):
    """HARM. The repair is to what the caller is TOLD. An option order that
    reduces a position must reach the server exactly as it did - a changed
    argument, a new one, a second call or a read squeezed in before the order
    is a change to an exit. For ANY option order and EVERY answer, the raised
    one included: one resolution, then one order, sent with no positional
    argument and exactly the eight keyword arguments, in the order they were
    always written (the request's bytes follow it) - each the caller's own
    object, not a copy converted on the way.

    This is about what is SENT, and it is as true of the tree before the
    repair as of this one. There a lost reply left the call as the exception,
    which is why one that is raised is let pass here."""
    limit, market = price
    reply, _ = ANSWERS[answer]
    place = _desk(reply, SIDE[method]).answers['place_order_simple']
    rpc = RecordingRpc(place_order_simple=place, resolve_contract=[definition(**{**CALL, 'conId': con_id,
                                                                                 'symbol': symbol})])
    sdk = sdk_over(rpc)

    try:
        getattr(sdk, method)(symbol, expiry.isoformat(), strike, right, quantity, limit_price=limit, market=market)
    except Exception as raised:
        assert raised is reply

    assert rpc.names == ['resolve_contract', 'place_order_simple'], 'nothing else is asked of trader_service'
    (order,) = rpc.made('place_order_simple')
    assert order.args == ()
    assert tuple(order.kwargs) == OPTION_ORDER
    assert order.options == {'return_type': SuccessFail[Trade]}, 'no budget of its own, no other option'
    sent = order.kwargs
    assert sent['action'] == SIDE[method]
    assert sent['quantity'] is quantity and sent['limit_price'] is limit and sent['market_order'] is market
    assert sent['equity_amount'] is None
    assert sent['stop_loss_percentage'] == 0.0 and type(sent['stop_loss_percentage']) is float
    assert sent['debug'] is False
    contract = sent['contract']
    assert (contract.conId, contract.symbol, contract.secType) == (con_id, symbol, 'OPT')
    assert (contract.lastTradeDateOrContractMonth, contract.strike, contract.right) == (
        expiry.strftime('%Y%m%d'), strike, right.upper())


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
def test_an_option_order_carries_no_key_from_the_shell(method, monkeypatch):
    """A stock order picks the approver key up from MMR_APPROVER_KEY; an option
    order never carried one, and reading its reply did not change that."""
    monkeypatch.setenv('MMR_APPROVER_KEY', 'held-by-the-approver-only')
    rpc = _desk(_placed, SIDE[method])
    _send(method, rpc)
    (order,) = rpc.made('place_order_simple')
    assert tuple(order.kwargs) == OPTION_ORDER
    assert 'held-by-the-approver-only' not in repr(order)


def test_the_stock_order_beside_it_does_carry_the_three_the_option_order_does_not(monkeypatch):
    """The control for the two tests above: the recorder does see an intent
    id, an approver key and the overnight permission when they are sent."""
    monkeypatch.setenv('MMR_APPROVER_KEY', 'held-by-the-approver-only')
    rpc = _desk(_placed, 'SELL')
    _send('sell', rpc)
    (order,) = rpc.made('place_order_simple')
    assert set(order.kwargs) - set(OPTION_ORDER) == {'approver_key', 'client_intent_id', 'allow_overnight'}
    assert order.kwargs['approver_key'] == 'held-by-the-approver-only'


# --------------------------------------------------------------------------- 6. a reply that never arrives

def _says_nothing_was_sent(text: str) -> bool:
    lowered = text.lower()
    return any(phrase in lowered for phrase in ('not placed', 'not sent', 'nothing was sent', 'safe to retry',
                                                'was not submitted', 'never sent'))


def _unknown(action, quantity, error):
    return (f'UNKNOWN: option order {action} {quantity} AAPL 20260320 250.0C (conId 4242): {error}; '
            f'it MAY have been placed - check `mmr orders` before retrying')


# The four the stock path's test began with, and every way the REAL client ends a call without an answer.
_HAND_WRITTEN = [TimeoutError('RPC place_order_simple timed out after 30s'),
                 ConnectionError('trader_service closed the connection'),
                 RuntimeError('reply could not be decoded'), OSError(54, 'Connection reset by peer')]
EVERY_WAY_THE_RPC_RAISES = [pytest.param(error, id=type(error).__name__) for error in _HAND_WRITTEN] + [
    pytest.param(ending.of('place_order_simple'), id=ending.how) for ending in UNANSWERED]


@pytest.mark.parametrize('error', EVERY_WAY_THE_RPC_RAISES)
@pytest.mark.parametrize('price', [dict(limit=1.0), dict(limit=None, market=True)], ids=['at a limit', 'at market'])
@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
def test_an_option_order_whose_rpc_raises_is_unknown_and_names_the_order(method, price, error):
    rpc = _desk(error, SIDE[method])

    told = _send(method, rpc, quantity=7, **price)

    assert len(rpc.made('place_order_simple')) == 1               # one attempt: the SDK does not send it again
    assert not told.is_success()
    assert told.error == _unknown(SIDE[method], 7, error)
    assert not _says_nothing_was_sent(told.error)
    assert told.exception is error
    assert told.not_submitted is False                            # "provably sent nothing" is exactly what it is not
    # no intent id is named: the client has none for an option order, and says so by naming the order instead
    assert 'intent' not in told.error.replace(str(error), '') and not getattr(told, 'client_intent_id', None)


_TYPE_NAME = st.one_of(
    st.sampled_from(['IOException', 'TransactionException', 'TraderException', 'ZMQError', 'BrokenPipeError',
                     'ConnectionResetError', 'CancelledError', 'Exception', 'ValueError', 'KeyError']),
    st.from_regex(r'[A-Z][A-Za-z]{2,20}(Error|Exception)', fullmatch=True))
_RAISED = st.one_of(
    st.builds(lambda failure, message: failure(message),
              st.sampled_from([TimeoutError, ConnectionError, RuntimeError, ValueError, KeyError, OSError]),
              st.text(max_size=60)),
    st.sampled_from(UNANSWERED).map(lambda ending: ending.of('place_order_simple')),
    st.builds(far_side, _TYPE_NAME, st.text(max_size=60)).map(lambda ending: ending.of('place_order_simple')))


@settings(max_examples=300, deadline=None)
@given(method=st.sampled_from(['buy_option', 'sell_option']), quantity=_quantities, price=_prices, error=_RAISED)
def test_whatever_the_option_order_and_whatever_was_raised_the_verdict_is_unknown(method, quantity, price, error):
    """For every option order and every exception the transport can raise -
    each way the real client ends a call, a far-side failure under any type
    name with any words, text that itself says the order was refused: UNKNOWN,
    one attempt, the exception itself, and never "provably not sent"."""
    limit, market = price
    rpc = _desk(error, SIDE[method])
    told = _send(method, rpc, quantity=quantity, limit=limit, market=market)
    assert len(rpc.made('place_order_simple')) == 1
    assert not told.is_success()
    assert told.error.startswith(f'UNKNOWN: option order {SIDE[method]} {quantity} AAPL 20260320 250.0C (conId 4242): ')
    assert told.error.endswith('; it MAY have been placed - check `mmr orders` before retrying')
    assert told.exception is error and told.not_submitted is False


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
@pytest.mark.parametrize('error', [TimeoutError('RPC resolve_contract timed out after 30s; outcome UNKNOWN'),
                                   ConnectionError('Not connected. Call .connect() first.')],
                         ids=['timeout', 'not connected'])
def test_a_failure_before_the_order_is_handed_over_is_not_unknown(method, error):
    """UNKNOWN means the order MAY be at the broker. When the question that
    comes before it - which contract is this option? - is the call that
    fails, no order was handed to anybody: the failure is the caller's as it
    was raised, and nothing follows it."""
    def no_answer(contract):
        raise error
    rpc = RecordingRpc(resolve_contract=no_answer)
    with pytest.raises(type(error)) as raised:
        _send(method, rpc)
    assert raised.value is error
    assert rpc.names == ['resolve_contract']


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
def test_an_option_order_with_no_price_instruction_is_still_refused_before_anything_is_asked(method):
    rpc = _desk(_placed, SIDE[method])
    with pytest.raises(ValueError, match='market=True or provide a limit_price'):
        _send(method, rpc, limit=None, market=False)
    assert rpc.calls == []


# --------------------------------------------------------------------------- 7. what the operator reads

OPTION_TYPED = ['AAPL', '-e', '2026-03-20', '-s', '250', '-r', 'C', '-q', '5', '--limit', '1.0']


def _run_options(side, answer, *, as_json):
    reply, _ = ANSWERS[answer]
    rpc = _desk(reply, side.upper())
    result = run_mmr([*(['--json'] if as_json else []), 'options', side, *OPTION_TYPED], sdk_over(rpc))
    assert len(rpc.made('place_order_simple')) == 1               # the command does not try again either
    return result


@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('answer', ANSWERS)
def test_the_options_command_exits_non_zero_unless_the_order_went_out_whole(answer, side):
    _, whole = ANSWERS[answer]
    for as_json in (True, False):
        result = _run_options(side, answer, as_json=as_json)
        assert result.returncode == (0 if whole else 1), result.text
        if as_json:
            assert json.loads(result.stdout)['success'] is whole
        else:
            assert f'{side.upper()} AAPL 2026-03-20 250.0C: {"success" if whole else "failed"}' in result.flat
            assert ('success' in result.flat) is whole


@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('answer', sorted(CROSSING_NOT_WHOLE))
def test_a_half_placed_option_order_is_printed_with_the_reduction_that_is_working_and_what_it_replaced(answer, side):
    status = CROSSING_NOT_WHOLE[answer]
    document = json.loads(_run_options(side, answer, as_json=True).stdout)
    assert document['success'] is False and document['action'] == side.upper()
    assert document['symbol'] == 'AAPL 2026-03-20 250.0C'
    assert document['error'].startswith(f'PARTIAL: reduction SUBMITTED; opening {status}: ')
    assert document['reduction_order_ids'] == [1090]
    assert document['replaced'] == [DISPLACED]

    text = _run_options(side, answer, as_json=False).flat
    assert f'PARTIAL: reduction SUBMITTED; opening {status}: ' in text
    assert 'reduction order(s) working: [1090]' in text
    assert f'replaced: {DISPLACED}' in text


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_lost_reply_to_the_options_command_is_printed_as_unknown(side):
    document = json.loads(_run_options(side, 'the call raised TimeoutError', as_json=True).stdout)
    assert (document['success'], document['action'], document['symbol']) == (
        False, side.upper(), 'AAPL 2026-03-20 250.0C')
    assert document['error'] == _unknown(side.upper(), 5.0, LOST)

    text = _run_options(side, 'the call raised TimeoutError', as_json=False).flat
    assert f'{side.upper()} AAPL 2026-03-20 250.0C: failed' in text
    assert _unknown(side.upper(), 5.0, LOST) in text
    assert not _says_nothing_was_sent(text)
