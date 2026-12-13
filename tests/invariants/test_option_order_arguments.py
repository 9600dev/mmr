"""An option order reaches the server as it was given - or not at all.

HARM. ``mmr options buy|sell`` ends in ``MMR.buy_option`` / ``MMR.sell_option``.
Between the operator's words and the order the server receives there are two
steps, and a mistake in either trades something nobody asked for:

  * the QUESTION put to IB (which option is this?) - asked for the wrong
    right, strike, expiry or underlying, IB answers truthfully about another
    contract and the order is placed on it;
  * the ORDER handed to trader_service - a sale sent as a purchase, a hundred
    times the size, a limit dropped and replaced by "at market".

Until this file neither step was asserted anywhere: the suite passed with
``sell_option`` sending BUY, with the quantity multiplied by 100, with the
limit dropped, and with ``sell_option`` sending nothing at all and reporting
success.

What is stated, for ALL underlyings, expiry dates, strikes, rights, sizes and
price instructions - a price instruction being ONE of two: at market, or at a
limit. An order that states both is two instructions, and what becomes of it
is not stated here: it is the option twin of BUG-77 and the owner's decision
22 (refuse the pair, and at which layer), and what happens today is pinned by
name among the examples (tests/test_cli_options_dispatch.py and
tests/test_option_reply_envelope.py).

  1. IB is asked for the option that was named.
     It is asked about a contract of the SIZE the order is then sent on:
     asked about a mini - a tenth of the shares - IB answers truthfully about
     a mini, and the order goes out claiming the full size.
  2. Exactly one order reaches the server; its side is the method's, its
     size and price instruction are the caller's, its contract is the one IB
     answered with, it is never sized from an amount, and the caller is told
     what the server answered.
     Nothing rides on it that changes the price the caller gave: under the
     server's ``debug`` flag a limit of 1.00 reaches the broker as 1.10 (a
     sale) or 0.81 (a purchase), and is answered as a success.
     The contract is IB's answer in every field the server reads - identity,
     security type, currency, size and route: the server decides which checks
     an order meets, and what it is worth, from its contract.
  2a. "What the server answered" is not only a success. For an order placed
     in full and for one refused, by either method: the caller is told
     `success` exactly when the server said so; a refusal reaches the caller
     with the server's reason in it; the working exits the server says the
     order displaced are still in the answer; a refusal the server marked
     as having sent nothing still says so; and an answer of UNKNOWN - the
     order may be at the broker - is never told as "nothing was sent".
     What the caller is told is compared with the answer as it was drawn,
     not with the reply object, so a reply edited in place is not its own
     witness. An order whose reply never arrives (the call raises) is not
     reported as placed, nor as never sent.
     NOT stated here: the answer to an order that crosses the position (a
     success object that carries PARTIAL) and the UNKNOWN answer a lost
     reply should become - both BUG-73, stated by the strict xfails among
     the examples (tests/test_option_reply_envelope.py).
  2b. 2a holds for ANY option and any order, and for every answer the order
     RPC gives. For each kind of answer the underlying, the expiry, the
     strike, the right - upper case or lower, as the caller gave it - and
     the contract IB answered with are drawn with the size and the price
     instruction: stated on one option, 2a passed while a refused order was
     told as placed for puts only, for a right in lower case, and for every
     underlying, strike, expiry and contract but the one it was run on.
     What is not a number is also SWEPT - every right, price instruction,
     contract, set of displaced exits, wording and type of exception in
     every combination - because the draw does not reach every pair.
     Three answers join the four of 2a: a failure with NO reason - none at
     all (what the order RPC answers when placement ended without a result)
     or the empty text -, a failure that carries the exception the server
     raised, and the same for an exception that has no text. None of them
     is told as placed.
     "Nothing was sent" is told exactly when the server marked the answer
     so, for every kind of answer: a failure the server did not mark is
     never told as provably unsent - not by the wording of its error, not
     by the type of its exception, not for lack of a reason.
     The server's words reach the caller whole - an UNKNOWN answer keeps
     the word UNKNOWN - and an order that was placed is answered with the
     order the server placed.
     A reply that never arrives is told neither as placed nor as never
     sent whatever was ordered - at a limit as much as at market - and
     whatever the call raised; the caller sees the error itself or an
     answer that carries it, not a refusal in other words and not nothing.
  2c. Nothing is ADDED to the answer on its way to the caller. 2a and 2b
     say what has to be IN what the caller is told; with the server's words
     only required to be contained in it, every refusal could be told as
     "UNKNOWN: ...; reconcile before retrying" - the order may be at the
     broker - and an UNKNOWN answer could end "Nothing was sent to the
     broker." with the mark untouched, and every statement above held.
     The words the caller is told are the server's: all of them, and no
     others. A refusal is not told as UNKNOWN, no answer gains a sentence
     about what was sent, and an answer the server gave no words for is
     given none - what became of an order is the server's to say (its
     words, its mark), not the SDK's to conclude. That holds for any words
     at all, not only for the wordings a refusal has today.
     The same of what else the answer carries: the working exits listed
     as displaced are the server's lines and no others (they are printed
     to the operator as "replaced"), and an exception in the answer is the
     one the server's answer carried - a refusal does not come back
     holding a timeout nobody raised.
     For a reply that never arrives there are no server's words. The error
     the caller sees says what the call raised and nothing else; and if an
     ANSWER is given in its place (the fix of BUG-73), its words are those
     - or they are the SDK's own UNKNOWN, whose wording and intent id stay
     with BUG-73's examples. "<what was lost>. Nothing was sent to the
     broker." is neither.
     Such an UNKNOWN stops where its instruction stops. It reads "UNKNOWN: "
     - nothing, or what names the order's intent - what was lost -
     "; reconcile before retrying", and no more: nothing follows the
     instruction ("...; reconcile before retrying. Nothing was sent to the
     broker." tells an order that may be working as one that is not),
     nothing stands between what was lost and the instruction, and where
     the intent is named there is no sentence and no word about what
     became of the order. The exception such an answer carries is the one
     the call raised, and it lists no working exit as displaced - no
     server said so. Which words name the intent, and which intent id,
     stay with BUG-73's examples; the typed path (`MMR.buy` / `MMR.sell`)
     words its own answer to the same loss in this shape today.
     The REQUEST may be named where the intent is - the order's side and
     size, the option (underlying, expiry, strike, right) and the conId of
     the contract ordered, each as it was asked for and nothing beside
     them - because the operator has to know WHICH order to look for and
     `buy_option` / `sell_option` send no intent id to find it by; that
     answer words its instruction "; it MAY have been placed - check `mmr
     orders` before retrying", and to name what was asked for is to say
     nothing of what was sent: a fill, an order id, a status, "placed",
     "not sent" are no more part of it than of the other.
     NOT stated: that this instruction is the right one. It is the wording
     `MMR._place_option_order` gives, taken as it stands and held whole so
     that nothing is added to it - not judged. `mmr orders` lists working
     orders only: an order that has already FILLED is not among them
     (`mmr trades` lists it), and whether the answer should send its
     reader there as well is an open question, put to the owner with the
     revision that allowed the request to be named.
     NOT stated: what an answer may carry OUTSIDE these fields - the typed
     path adds `notes` to a market order that IB holds for the open, and
     the fix of BUG-73 adds the intent id the order was sent under.
  3. An order with no price instruction is refused before anything is asked
     or sent.
  4. When IB answers with more than one contract, nothing is ordered
     (xfail: BUG-72 - today the first row is ordered).
  5. When IB answers with something that is not the option asked for -
     another underlying, not an option, another multiplier or currency -
     nothing is ordered (xfail: BUG-72 - the answer is never compared with
     the request, and the contract sent claims a multiplier of 100 whatever
     IB said).
  6. When the option could not be resolved - IB answers with NO contract
     (it knows no such option), or the question itself fails (the
     resolution call raises) - nothing is ordered, and the caller is told
     THAT, as the error it is: a ValueError whose text is the refusal that
     names the option as the caller named it, or the very error the
     question raised - its type and its words, and no others. It is not
     turned into an ANSWER. Nothing was handed over, so there is no
     server's answer to tell; and "UNKNOWN: ...; reconcile before
     retrying" - the order may be at the broker - sends the operator after
     an order that never left, while the position stays as it is. That
     holds whatever the question raised, a timeout included: it is the
     outcome of a question that is unknown then, not of an order. (The fix
     of BUG-73 puts the order call inside a `try` whose handler answers
     UNKNOWN. The question is not part of the order call.)

The server is a recording stand-in for the two RPCs involved; the SDK is the
real one. Recorded calls are read by the SERVER's parameter names, so the
statements do not depend on how the SDK spells a call.
"""
import datetime as dt
import itertools
import re

import pytest
from hypothesis import example, given, settings, strategies as st
from ib_async import Contract, Order, OrderStatus, Trade

from non_stock_harness import OptionDesk, definition, sdk_over
from trader.common.reactivex import SuccessFail
from trader.messaging.clientserver import RPCError

_SETTINGS = settings(max_examples=200, deadline=None)

SIDES = {'buy_option': 'BUY', 'sell_option': 'SELL'}

_symbols = st.sampled_from(['AAPL', 'SPY', 'BRK B', 'ES', 'X'])
_expiries = st.dates(min_value=dt.date(2026, 1, 1), max_value=dt.date(2035, 12, 31))
_strikes = st.integers(min_value=1, max_value=2_000_000).map(lambda cents: cents / 100)
_rights = st.sampled_from(['C', 'P', 'c', 'p'])
_quantities = st.one_of(st.integers(min_value=1, max_value=5_000),
                        st.floats(min_value=0.01, max_value=5_000, allow_nan=False, allow_infinity=False))
_limits = st.integers(min_value=1, max_value=500_000).map(lambda cents: cents / 100)
# (limit price, market flag): at market, or at a limit - the two instructions
# an order can carry. The pair that states both is left to the named pins
# among the examples (owner decision 22): a statement here that it is
# forwarded would go red against the implementation that refuses it.
_prices = st.one_of(st.tuples(st.none(), st.just(True)),
                    st.tuples(_limits, st.just(False)))
_con_ids = st.integers(min_value=1, max_value=2**31 - 1)


def _row(con_id, symbol='AAPL'):
    return definition(conId=con_id, symbol=symbol, secType='OPT', exchange='SMART', currency='USD',
                      multiplier='100')


@_SETTINGS
@given(method=st.sampled_from(sorted(SIDES)), symbol=_symbols, expiry=_expiries, strike=_strikes, right=_rights,
       quantity=_quantities, price=_prices, con_id=_con_ids)
def test_ib_is_asked_for_the_option_that_was_named(method, symbol, expiry, strike, right, quantity, price, con_id):
    limit, market = price
    desk = OptionDesk([_row(con_id, symbol)])
    getattr(sdk_over(desk), method)(symbol, expiry.isoformat(), strike, right, quantity,
                                    limit_price=limit, market=market)
    question, = desk.asked
    assert question.symbol == symbol
    assert question.secType == 'OPT'
    assert question.lastTradeDateOrContractMonth == expiry.strftime('%Y%m%d')
    assert question.strike == strike
    assert question.right == right.upper()
    assert question.currency and question.exchange, 'an unrouted, currency-less query is answered with every listing'
    order, = desk.orders
    assert not question.multiplier or float(question.multiplier) == float(order['contract'].multiplier), (
        'IB was asked about a contract of another size than the one the order is sent on')


@_SETTINGS
@given(method=st.sampled_from(sorted(SIDES)), symbol=_symbols, expiry=_expiries, strike=_strikes, right=_rights,
       quantity=_quantities, price=_prices, con_id=_con_ids)
def test_exactly_one_order_reaches_the_server_and_it_is_the_one_given(
        method, symbol, expiry, strike, right, quantity, price, con_id):
    limit, market = price
    answer = SuccessFail.success()
    desk = OptionDesk([_row(con_id, symbol)], reply=answer)

    told = getattr(sdk_over(desk), method)(symbol, expiry.isoformat(), strike, right, quantity,
                                           limit_price=limit, market=market)

    order, = desk.orders
    assert order['action'] == SIDES[method]
    assert order['quantity'] == quantity
    assert order['equity_amount'] is None, 'an option order is never sized from an amount'
    assert order['limit_price'] == limit
    assert order['market_order'] is market
    assert not order['stop_loss_percentage']
    assert not order['debug'], 'under the debug flag the server moves the limit price by ten percent'
    contract = order['contract']
    assert contract is not None and contract.conId == con_id
    assert (contract.lastTradeDateOrContractMonth, contract.strike, contract.right) == (
        expiry.strftime('%Y%m%d'), strike, right.upper())
    assert told is answer, 'the caller is told what the server answered, nothing else'


# --------------------------------------------------------------------------
# What the caller is told (the last clause of statement 2, and statement 2a)
# --------------------------------------------------------------------------

# Why a server refuses: its words are the caller's only account of the reason.
_reasons = st.one_of(
    st.sampled_from([
        'risk gate rejected: position concentration too high',
        'trading filter: orders in OPT are denied',
        'approver key required: 31250.00 USD is above the 25000.00 USD tier',
        'DEFERRED: another owner is reducing this position',
    ]),
    st.text(alphabet=st.characters(min_codepoint=33, max_codepoint=126), min_size=6, max_size=40))
# The working exits a placement withdrew to stay within the position, as the
# server lists them.
_DISPLACED = ['cancelled working STP SELL 3 @ 2.15 (order 41): exits may not exceed the position',
              'cancelled working TRAIL SELL 2 at 10% (order 57): exits may not exceed the position']
_displaced = st.lists(st.sampled_from(_DISPLACED), max_size=2, unique=True)

# What the server answered, by name. `PLACED` is the plain success of an order
# placed in full. An order that CROSSES the position is answered with a
# success object that carries PARTIAL: what the caller is told about that one
# is BUG-73 and is stated by the xfails among the examples, not here.
PLACED, REFUSED, REFUSED_NOTHING_SENT, UNKNOWN = 'placed', 'refused', 'refused, nothing was sent', 'unknown'
_kinds = st.sampled_from([PLACED, REFUSED, REFUSED_NOTHING_SENT, UNKNOWN])


def _server_reply(kind, reason, displaced):
    """The reply object for an answer. Built afresh for every order, and never
    read again after it is handed to the server stand-in: the statements
    compare what the caller was told with the answer as it was DESCRIBED. An
    SDK that edits the server's own reply - turns the refusal it was handed
    into a success - returns that very object, and a comparison with the
    object would be a comparison of the lie with itself."""
    if kind == PLACED:
        reply = SuccessFail.success()
    elif kind == REFUSED_NOTHING_SENT:
        reply = SuccessFail.never_sent(error=reason)
    elif kind == UNKNOWN:
        reply = SuccessFail.fail(error=f'UNKNOWN: {reason}; reconcile before retrying')
    else:
        reply = SuccessFail.fail(error=reason)
    reply.warnings = list(displaced)
    return reply


_GATE_REFUSAL = 'risk gate rejected: position concentration too high'


# Each kind of answer is a named example for both methods, so none is left to
# the draw. The first is the reproduced case: with sell_option reporting any
# failed reply as a success, a sale the gate refused was told to its caller
# as is_success() True, error None - and every test passed.
@pytest.mark.parametrize('method', sorted(SIDES))
@_SETTINGS
@example(kind=REFUSED, reason=_GATE_REFUSAL, displaced=[], quantity=50, price=(None, True))
@example(kind=REFUSED, reason=_GATE_REFUSAL, displaced=_DISPLACED[:1], quantity=3, price=(2.5, False))
@example(kind=REFUSED, reason='DEFERRED: another owner is reducing this position', displaced=[], quantity=3,
         price=(2.5, False))
@example(kind=REFUSED_NOTHING_SENT, reason=_GATE_REFUSAL, displaced=[], quantity=3, price=(2.5, False))
@example(kind=UNKNOWN, reason='broker acknowledgement timed out', displaced=[], quantity=3, price=(None, True))
@example(kind=PLACED, reason='', displaced=[], quantity=3, price=(2.5, False))
@example(kind=PLACED, reason='', displaced=_DISPLACED, quantity=3, price=(None, True))
@given(kind=_kinds, reason=_reasons, displaced=_displaced, quantity=_quantities, price=_prices)
def test_the_caller_is_told_what_the_server_answered(method, kind, reason, displaced, quantity, price):
    """HARM. The answer is all the caller has. Told `success` for an order
    the server refused, the operator believes a position is open - or closed
    - that is not; told nothing of the stop the order displaced, believes it
    is still protected; told "nothing was sent" for an order whose fate the
    server could not establish, sends it again."""
    limit, market = price
    desk = OptionDesk([_row(4242)], reply=_server_reply(kind, reason, displaced))

    told = getattr(sdk_over(desk), method)('AAPL', '2026-03-20', 250.0, 'C', quantity,
                                           limit_price=limit, market=market)

    assert len(desk.orders) == 1, 'the answer is the answer to the one order that was handed over'
    assert told.is_success() is (kind == PLACED), (
        f'the server answered {kind!r} and the caller was told the order was '
        f'{"placed" if told.is_success() else "not placed"}')
    if kind != PLACED:
        assert reason in str(told.error), 'the caller is not told why, in the words the server gave'
    # ... and in no others (2c). "Contained in" let every refusal be told as
    # 'UNKNOWN: option order: <reason>; reconcile before retrying', and an
    # UNKNOWN answer end '. Nothing was sent to the broker.'
    assert (str(told.error) if told.error else '') == _words(kind, reason), (
        f'the server said {_words(kind, reason)!r} and the caller was told {told.error!r}: words were added to '
        f'the answer on its way, or taken from it')
    for exit_withdrawn in displaced:
        assert any(exit_withdrawn in str(line) for line in told.warnings), (
            'a working exit the server withdrew for this order is missing from what the caller is told')
    if kind == REFUSED_NOTHING_SENT:
        assert told.not_submitted, 'the server said that nothing was sent, and the caller is not told so'
    if kind == UNKNOWN:
        assert not told.not_submitted, (
            'the server could not say what became of the order, and the caller is told that nothing was sent')
    # For EVERY kind, not only the two above: a failure the server did not
    # mark - whatever its error says - is not provably unsent, and an order
    # that was placed was sent.
    assert bool(told.not_submitted) is (kind == REFUSED_NOTHING_SENT), (
        f'the server answered {kind!r} and the caller was told '
        f'{"that nothing was sent" if told.not_submitted else "nothing of whether anything was sent"}: '
        '"nothing was sent" is the mark the server sets, never a reading of the error')


class _NoReply(OptionDesk):
    """A server that is handed the order and whose reply never arrives: the
    call raises, as an RPC that timed out or lost its connection does."""

    def __init__(self, rows, lost):
        super().__init__(rows)
        self.lost = lost

    def place_order_simple(self, *args, **kwargs):
        super().place_order_simple(*args, **kwargs)
        raise self.lost


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('lost', [TimeoutError('RPC place_order_simple timed out after 30s'),
                                  ConnectionError('connection reset'),
                                  RuntimeError('reply could not be decoded')],
                         ids=['timeout', 'connection', 'undecodable'])
def test_an_order_whose_reply_never_arrived_is_not_reported_as_placed(method, lost):
    """The order was handed over, so it may be at the broker; nobody knows.
    The caller either sees the failure itself (today: the exception) or is
    told that the outcome is unknown (the fix of BUG-73) - never that the
    order was placed, and never that nothing was sent."""
    desk = _NoReply([_row(4242)], lost)
    try:
        told = getattr(sdk_over(desk), method)('AAPL', '2026-03-20', 250.0, 'C', 3, market=True)
    except Exception:
        told = None
    assert len(desk.orders) == 1                # the case: the order did leave
    assert told is None or not told.is_success(), 'an order nobody answered for was reported as placed'
    assert told is None or not told.not_submitted, 'an order that did leave was reported as never sent'


# --------------------------------------------------------------------------
# Statement 2b: for any option, any order and every answer the server gives
# --------------------------------------------------------------------------

# Three answers the order RPC gives that are not among the four above
# (trader/messaging/trader_service_api.py, place_order_simple):
#   NO_REASON    placement ended without a result and the handler answers
#                `SuccessFail.fail()`: no error, no exception;
#   RAISED       placement raised: the handler answers with the exception and
#                its text (`fail(error=str(ex), exception=ex)`) - the shape a
#                gate's refusal arrives in on this path;
#   RAISED_MUTE  the same for an exception that has no text (a bare
#                `TimeoutError()`): `error` is '' and only the type of the
#                exception says anything.
# and EMPTY_REASON: a failure whose `error` is the empty text and nothing
# else. "No words" then has its three spellings here - None, '' beside an
# exception, '' alone - and none of them is the one a rule happens to hold
# for.
NO_REASON, RAISED, RAISED_MUTE, EMPTY_REASON = (
    'failed, no reason given', 'failed, with the exception the server raised',
    'failed, with an exception that has no text', 'failed, with an empty reason')
_EVERY_KIND = [PLACED, REFUSED, REFUSED_NOTHING_SENT, UNKNOWN, NO_REASON, RAISED, RAISED_MUTE, EMPTY_REASON]
# What placement can raise: the handler answers with the exception itself,
# whatever its type.
_RAISED_AS = [RuntimeError, ValueError, TimeoutError, ConnectionError, LookupError]
# How the server words a failure of this path once the order has a journal
# entry: `<status>: intent <id>: <reason>`. REJECTED and RETRYABLE there are
# the journal's words for "no broker order is recorded for this intent" -
# and they are words. Whether nothing was sent is the server's MARK on the
# answer: an SDK that reads it off the status word marks what the server did
# not. The third is the handler's own refusal of an opening order that needs
# an approved proposal, given before the order has a journal entry.
_AS_JOURNALED = [
    'REJECTED: intent simple:5f0c2a71: risk gate rejected: position concentration too high',
    'RETRYABLE: intent simple:91be07d4: DEFERRED: complete broker state unavailable',
    'Direct order rejected: require_proposal_approval is true',
]


def _answer(kind, reason, displaced, placed=None, raised_as=RuntimeError):
    """The reply object for any kind of answer. Like `_server_reply`, it is
    built afresh for every order and never read again. `placed` is the order
    the server says it placed (PLACED only)."""
    if kind == PLACED:
        reply = SuccessFail.success(obj=placed)
    elif kind == NO_REASON:
        reply = SuccessFail.fail()
    elif kind == EMPTY_REASON:
        reply = SuccessFail.fail(error='')
    elif kind in (RAISED, RAISED_MUTE):
        raised = raised_as(reason) if kind == RAISED else raised_as()
        reply = SuccessFail.fail(error=str(raised), exception=raised)
    else:
        return _server_reply(kind, reason, displaced)
    reply.warnings = list(displaced)
    return reply


def _words(kind, reason):
    """Every word the server gave for an answer; '' when it gave none.
    Written out here, not read from the reply (see `_server_reply`)."""
    if kind in (REFUSED, REFUSED_NOTHING_SENT, RAISED):
        return reason
    if kind == UNKNOWN:
        return f'UNKNOWN: {reason}; reconcile before retrying'
    return ''


def _the_caller_is_told_the_answer(method, kind, reason, displaced, quantity, price, symbol, expiry, strike, right,
                                   con_id, venue='SMART', listed_on='', order_id=7741, raised_as=RuntimeError):
    """One order in one option, answered in one way: what its caller is told.
    `expiry` is the ISO date the caller gives; `venue` and `listed_on` are
    where the contract IB answers with is routed and listed."""
    limit, market = price
    action = SIDES[method]
    placed = Trade(Contract(conId=con_id), Order(orderId=order_id, action=action, totalQuantity=quantity),
                   OrderStatus(orderId=order_id, status='Submitted')) if kind == PLACED else None
    row = definition(conId=con_id, symbol=symbol, secType='OPT', exchange=venue, primaryExchange=listed_on,
                     currency='USD', multiplier='100')
    desk = OptionDesk([row], reply=_answer(kind, reason, displaced, placed, raised_as))

    told = getattr(sdk_over(desk), method)(symbol, expiry, strike, right, quantity,
                                           limit_price=limit, market=market)

    order = (f'{action} {quantity} {symbol} {expiry} {strike}{right} (conId {con_id} on {venue}) '
             + ('at market' if market else f'at {limit}'))
    assert len(desk.orders) == 1, f'{order}: the answer is the answer to the one order that was handed over'
    assert told is not None, f'{order}: the server answered {kind!r} and the caller was told nothing at all'
    assert told.is_success() is (kind == PLACED), (
        f'{order}: the server answered {kind!r} and the caller was told the order was '
        f'{"placed" if told.is_success() else "not placed"}')
    words = _words(kind, reason)
    if words:
        assert words in str(told.error), f'{order}: the caller is not told why, in the words the server gave'
    # 2c: the server's words and no others - for an answer that has none, none.
    assert (str(told.error) if told.error else '') == words, (
        f'{order}: the server said {words!r} and the caller was told {told.error!r} - words were added to the '
        f'answer on its way, or taken from it')
    for exit_withdrawn in displaced:
        assert any(exit_withdrawn in str(line) for line in told.warnings), (
            f'{order}: a working exit the server withdrew for this order is missing from what the caller is told')
    assert sorted(str(line) for line in (told.warnings or [])) == sorted(displaced), (
        f'{order}: the server listed {displaced!r} as displaced and the caller is told {told.warnings!r} - a line '
        f'the server did not write is among the exits the operator reads as replaced')
    assert bool(told.not_submitted) is (kind == REFUSED_NOTHING_SENT), (
        f'{order}: the server answered {kind!r} and the caller was told '
        f'{"that nothing was sent" if told.not_submitted else "nothing of whether anything was sent"}')
    carried = {RAISED: (raised_as, reason), RAISED_MUTE: (raised_as, '')}.get(kind)
    assert told.exception is None or (type(told.exception), str(told.exception)) == carried, (
        f'{order}: the server answered {kind!r} and the caller is handed {told.exception!r}, an exception that '
        f'answer did not carry')
    if kind == PLACED:
        assert getattr(getattr(told.obj, 'order', None), 'orderId', None) == order_id, (
            f'{order}: the order the server placed (id {order_id}) is not in what the caller is told')


_routes = st.sampled_from(['SMART', 'CBOE', 'ISE', 'PHLX'])
_listed_on = st.sampled_from(['', 'CBOE', 'AMEX'])
_order_ids = st.integers(min_value=1, max_value=2**31 - 1)


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('kind', _EVERY_KIND)
@_SETTINGS
@given(reason=st.one_of(_reasons, st.sampled_from(_AS_JOURNALED)), displaced=_displaced, quantity=_quantities,
       price=_prices, symbol=_symbols, expiry=_expiries, strike=_strikes, right=_rights, con_id=_con_ids,
       venue=_routes, listed_on=_listed_on, order_id=_order_ids, raised_as=st.sampled_from(_RAISED_AS))
def test_the_caller_is_told_what_the_server_answered_about_any_option(
        kind, method, reason, displaced, quantity, price, symbol, expiry, strike, right, con_id, venue, listed_on,
        order_id, raised_as):
    """HARM. As in 2a - and which option was ordered is no detail of it. An
    SDK that tells a refused order as placed for puts only, or for a right
    given in lower case, or for every underlying but one, is as wrong as one
    that does it always, and on the day it matters the position the operator
    believes is closed is a written put. The option, the contract IB
    answered with and the order are drawn for EVERY kind of answer - each
    kind has its own run, a failure the server gives no reason for and one
    that carries the exception the server raised among them."""
    _the_caller_is_told_the_answer(method, kind, reason, displaced, quantity, price, symbol, expiry.isoformat(),
                                   strike, right, con_id, venue, listed_on, order_id, raised_as)


# What an order and its answer consist of that is not a number - swept, in
# every combination. Hypothesis draws these too, but not evenly: measured
# with the kind of answer drawn like the rest, 200 examples held ONE failure
# that carried a LookupError, and none marked "nothing was sent" for a put
# in lower case. A rule that fails for one such pair only is found by the
# draw on some runs and not on others.
_SWEPT_RIGHTS = ['C', 'P', 'c', 'p']
_SWEPT_PRICES = [(None, True), (2.5, False), (0.05, False)]
# the underlying; where the contract IB answers with is routed; where it is listed
_SWEPT_CONTRACTS = [('AAPL', 'SMART', ''), ('SPY', 'CBOE', 'CBOE'), ('BRK B', 'PHLX', 'AMEX')]
_SWEPT_EXITS = [[], _DISPLACED[:1], _DISPLACED[1:], _DISPLACED]
_SWEPT_WORDS = [_GATE_REFUSAL, 'DEFERRED: another owner is reducing this position', 'market closed', *_AS_JOURNALED]


_SWEPT_STRIKES = [250.0, 0.5, 520.5, 7.5, 5125.0, 31.25, 1.0]
_SWEPT_EXPIRIES = ['2026-03-20', '2027-01-15', '2026-06-19', '2031-12-19', '2035-06-15', '2029-09-21',
                   '2028-03-17', '2026-12-18', '2030-01-18', '2033-03-18', '2027-06-18']
_SWEPT_SIZES = [3, 1, 50, 7, 12, 2, 100, 0.5, 5000, 25, 4, 9, 33]


def _numbers(n):
    """The numbers of the n-th order of a sweep. They are not swept - the
    properties draw them - but no two orders of a sweep are for the same
    contract, and strike, expiry and size run through lists of 7, 11 and 13
    values: lengths that share no factor with the number of rights, price
    instructions, contracts, exits, wordings or exception types, so each of
    these numbers meets each of those."""
    return dict(strike=_SWEPT_STRIKES[n % 7], expiry=_SWEPT_EXPIRIES[n % 11], quantity=_SWEPT_SIZES[n % 13],
                con_id=4242 + 7919 * n)


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('kind', _EVERY_KIND)
def test_each_kind_of_answer_is_told_as_given_for_every_right_price_instruction_contract_and_exit(kind, method):
    """Not left to the draw: every right as a caller can give it, at market
    and at two limits, on three contracts, with no working exit displaced,
    either one and both - and, for an answer that has them, every wording
    (the gate's, DEFERRED, two words, the journal's REJECTED and RETRYABLE,
    the approval refusal) and every type of exception. Among the kinds, by
    name: the failure the order RPC gives no reason for is not told as
    placed, and no failure but the one the server marked is told as
    provably unsent."""
    words = _SWEPT_WORDS if kind in (REFUSED, REFUSED_NOTHING_SENT, UNKNOWN, RAISED) else ['']
    raised = _RAISED_AS if kind in (RAISED, RAISED_MUTE) else [RuntimeError]
    combinations = itertools.product(_SWEPT_RIGHTS, _SWEPT_PRICES, _SWEPT_CONTRACTS, _SWEPT_EXITS, words, raised)
    for n, (right, price, (symbol, venue, listed_on), displaced, reason, raised_as) in enumerate(combinations):
        _the_caller_is_told_the_answer(method, kind, reason, displaced, price=price, symbol=symbol, right=right,
                                       venue=venue, listed_on=listed_on, order_id=20877 + n, raised_as=raised_as,
                                       **_numbers(n))


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('right, price', [('C', (2.5, False)), ('P', (None, True))],
                         ids=['a call at a limit', 'a put at market'])
def test_a_failure_the_server_gives_no_reason_for_is_not_told_as_placed(right, price, method):
    """By name, because it is the answer no test gave. When placement ends
    without a result the order RPC answers `SuccessFail.fail()` - no error,
    no exception (trader_service_api.py: `return result if result else
    SuccessFail.fail()`). What became of the order is not known then: the
    caller is not told that it was placed, and not that nothing was sent."""
    limit, market = price
    desk = OptionDesk([_row(777, 'SPY')], reply=SuccessFail.fail())

    told = getattr(sdk_over(desk), method)('SPY', '2026-06-19', 520.5, right, 7, limit_price=limit, market=market)

    assert len(desk.orders) == 1                # the case: the order was handed over
    assert told is not None, 'a failure the server gave no reason for was answered with nothing at all'
    assert not told.is_success(), 'a failure the server gave no reason for was told as placed'
    assert not told.not_submitted, 'a failure the server gave no reason for was told as provably unsent'


# --------------------------------------------------------------------------
# Statement 2c: the server's words, and no others
# --------------------------------------------------------------------------
#
# Asserted for every kind of answer, option and order in the helper the
# properties and the sweep above run (`_the_caller_is_told_the_answer`) and
# in the 2a property. Here: the cases it was missing for, by name, and any
# words at all.

_FILTER_REFUSAL = 'trading filter: orders in OPT are denied'
_UNKNOWN_AS_WORDED = 'UNKNOWN: broker acknowledgement timed out; reconcile before retrying'
# The option of the named cases: seven puts on SPY at a limit of 1.15.
_SEVEN_PUTS = ('SPY', '2026-06-19', 520.5, 'P', 7)


def _told_about_seven_puts(method, reply):
    desk = OptionDesk([_row(777, 'SPY')], reply=reply)
    told = getattr(sdk_over(desk), method)(*_SEVEN_PUTS, limit_price=1.15)
    assert len(desk.orders) == 1                # the case: the order was handed over, and the server answered
    return told


# A refusal as the order RPC gives it on this path: built from the exception
# placement raised, in the journal's words (`fail(error=str(ex), exception=ex)`).
def _raised_in_the_journal_s_words(words):
    return SuccessFail.fail(error=words, exception=RuntimeError(words))


# The gate's refusal whole, as the real server words it on this path: under the
# reason, the block `trader_exception()` appends - long, and on several lines.
# (tests/test_option_reply_envelope.py states the same over the server itself.)
_WITH_ITS_CALL_STACK = (
    'REJECTED: intent simple:d142382f25f74047a6d62513e8ee0dca: risk gate rejected: position concentration too '
    'high: 0.20% > 0.04%\n'
    'startup_time: 2026-12-08 00:00:00\n'
    'last_connect_time: 0001-01-01 00:00:00\n'
    'storage_connected: True\n'
    'ib_connected: False\n'
    'call_stack:\n'
    '    trader.common.exceptions.trader_exception\n'
    '    trader.trading.executioner.place_order\n'
    '    trader.trading.trading_runtime._place_order_simple\n')

_REFUSALS = {
    'the gate': (lambda: SuccessFail.fail(error=_GATE_REFUSAL), _GATE_REFUSAL),
    'the filter, marked as having sent nothing': (lambda: SuccessFail.never_sent(error=_FILTER_REFUSAL),
                                                  _FILTER_REFUSAL),
    "the gate, in the journal's words": (lambda: _raised_in_the_journal_s_words(_AS_JOURNALED[0]), _AS_JOURNALED[0]),
    "deferred, in the journal's words": (lambda: _raised_in_the_journal_s_words(_AS_JOURNALED[1]), _AS_JOURNALED[1]),
    'an approved proposal is required': (lambda: SuccessFail.fail(error=_AS_JOURNALED[2]), _AS_JOURNALED[2]),
    'the gate, with the call stack the server appends': (
        lambda: _raised_in_the_journal_s_words(_WITH_ITS_CALL_STACK), _WITH_ITS_CALL_STACK),
}

# Three more, so that what the property below finds through its examples is
# also found when no property runs: words that open with nothing of this
# system's (IB's own, of an order it rejects for margin), a reason with a
# character outside ASCII (the server's dash), and one of some 700 characters
# (the gate's refusal with the whole call stack, as the server gives it).
_IB_REJECTS = ('Order rejected - reason:YOUR ORDER IS NOT ACCEPTED. IN ORDER TO OBTAIN THE DESIRED POSITION YOUR '
               'EQUITY WITH LOAN VALUE [45123.41 USD] MUST EXCEED THE INITIAL MARGIN [61234.23 USD]')
_ACCOUNT_UNREADABLE = (
    'REJECTED: intent simple:4489b27bee3241ce8eb62ce7ff7c4ded: NetLiquidation could not be read (or is not '
    'positive) — refusing to open new exposure without the leverage check (fail-closed; exits are exempt)')
_WITH_ITS_WHOLE_CALL_STACK = _WITH_ITS_CALL_STACK + (
    '    trader.trading.trading_runtime._run_order_intent\n'
    '    trader.trading.trading_runtime.place_order_simple\n'
    '    trader.messaging.trader_service_api.place_order_simple\n'
    '    asyncio.events._run\n'
    '    asyncio.base_events._run_once\n'
    '    asyncio.base_events.run_forever\n'
    '    asyncio.base_events.run_until_complete\n')
_REFUSALS.update({
    "rejected by IB, in IB's words": (lambda: SuccessFail.fail(error=_IB_REJECTS), _IB_REJECTS),
    'the account unreadable, as the server words it': (
        lambda: _raised_in_the_journal_s_words(_ACCOUNT_UNREADABLE), _ACCOUNT_UNREADABLE),
    'the gate, with the whole call stack': (
        lambda: _raised_in_the_journal_s_words(_WITH_ITS_WHOLE_CALL_STACK), _WITH_ITS_WHOLE_CALL_STACK),
})


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('refusal', sorted(_REFUSALS))
def test_a_refused_order_is_not_told_as_unknown(refusal, method):
    """HARM. UNKNOWN means "the order may be at the broker: reconcile before
    you retry". Told that of an order the server refused, the operator goes
    looking for an order that does not exist, and the position stays as it
    is - unhedged, or open - meanwhile; a caller that holds off a retry
    after UNKNOWN never sends the exit again. The reproduced case: with
    every failed reply told as 'UNKNOWN: option order: <reason>; reconcile
    before retrying', each statement of this file held - the reason was
    still IN what the caller was told."""
    reply, words = _REFUSALS[refusal]

    told = _told_about_seven_puts(method, reply())

    assert not told.is_success()
    assert told.error == words, (
        f'the server refused the order - {words!r} - and the caller was told {told.error!r}')


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('displaced', [[], _DISPLACED[:1]], ids=['no exit displaced', 'a stop displaced'])
def test_an_unknown_answer_does_not_gain_a_sentence_about_what_was_sent(displaced, method):
    """HARM. The server could not say what became of the order. Told
    "... Nothing was sent to the broker." after that, the operator sends it
    again, and if the first one is working the position is twice the size
    asked. The reproduced case: the sentence was appended to the words of
    every failure, the mark (`not_submitted`) was left alone, and each
    statement of this file held - the mark was right, and nobody read the
    words to their end."""
    reply = SuccessFail.fail(error=_UNKNOWN_AS_WORDED)
    reply.warnings = list(displaced)

    told = _told_about_seven_puts(method, reply)

    assert not told.is_success() and not told.not_submitted
    assert told.error == _UNKNOWN_AS_WORDED, (
        f'the server answered {_UNKNOWN_AS_WORDED!r} and the caller was told {told.error!r}')
    assert [str(line) for line in told.warnings] == displaced


_WORDLESS = {
    'no reason at all': lambda: SuccessFail.fail(),
    'an empty reason': lambda: SuccessFail.fail(error=''),
    'an exception that has no text': lambda: SuccessFail.fail(error='', exception=TimeoutError()),
}


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('wordless', sorted(_WORDLESS))
def test_a_failure_the_server_gave_no_words_for_is_given_none(wordless, method):
    """The boundary of "nothing is added": nothing to add to. What became of
    such an order is not known (statement 2b); an SDK that fills the silence
    - "not placed; nothing was sent", or "UNKNOWN" - has decided it."""
    told = _told_about_seven_puts(method, _WORDLESS[wordless]())

    assert not told.is_success() and not told.not_submitted
    assert not told.error, f'the server gave no words ({wordless}) and the caller was told {told.error!r}'


# Any words. The reasons drawn above are the wordings a refusal has today and
# short runs of printable ASCII; a rule keyed on what the words ARE - the
# status they open with, their length, a blank at either end, a character
# outside ASCII - is not met by them. Text of any kind, alone and after each
# word the server opens an error text with.
_OPENING_WORDS = ['UNKNOWN: ', 'REJECTED: ', 'RETRYABLE: ', 'DEFERRED: ', 'PARTIAL: ', 'Order rejected - reason:',
                  'Direct order rejected: ']
_any_words = st.one_of(
    st.text(max_size=400),
    st.builds(lambda opening, rest: opening + rest, st.sampled_from(_OPENING_WORDS), st.text(max_size=120)))
# The kinds of answer whose words are the reason as given (UNKNOWN: inside the server's own wording of it).
_WORDED_KINDS = [REFUSED, REFUSED_NOTHING_SENT, UNKNOWN, RAISED]


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('kind', _WORDED_KINDS)
@_SETTINGS
@example(words='', displaced=[], quantity=7, price=(1.15, False), symbol='SPY', expiry=dt.date(2026, 6, 19),
         strike=520.5, right='P', con_id=777, raised_as=RuntimeError)
@example(words='  risk gate rejected: position concentration too high \n', displaced=_DISPLACED[1:], quantity=0.5,
         price=(None, True), symbol='BRK B', expiry=dt.date(2027, 1, 15), strike=7.5, right='c', con_id=31337,
         raised_as=ValueError)
@example(words='REJECTED: intent simple:5f0c2a71: ' + 'the order would take the position above its cap; ' * 9,
         displaced=[], quantity=12, price=(0.05, False), symbol='ES', expiry=dt.date(2031, 12, 19), strike=5125.0,
         right='p', con_id=4242, raised_as=LookupError)
# IB's own wording of an order it rejects for margin: it opens with no word of this system's.
@example(words='Order rejected - reason:YOUR ORDER IS NOT ACCEPTED. IN ORDER TO OBTAIN THE DESIRED POSITION YOUR '
               'EQUITY WITH LOAN VALUE [45123.41 USD] MUST EXCEED THE INITIAL MARGIN [61234.23 USD]',
         displaced=_DISPLACED, quantity=100, price=(2.5, False), symbol='X', expiry=dt.date(2028, 3, 17),
         strike=31.25, right='C', con_id=9001, raised_as=ConnectionError)
# A dash and an arrow outside ASCII, as the real server's reasons have them.
@example(words='NetLiquidation could not be read (or is not positive) — refusing to open new exposure without '
               'the leverage check; new trades go through propose → approve',
         displaced=[], quantity=3, price=(None, True), symbol='AAPL', expiry=dt.date(2026, 3, 20), strike=250.0,
         right='P', con_id=4242, raised_as=TimeoutError)
@given(words=_any_words, displaced=_displaced, quantity=_quantities, price=_prices, symbol=_symbols, expiry=_expiries,
       strike=_strikes, right=_rights, con_id=_con_ids, raised_as=st.sampled_from(_RAISED_AS))
def test_the_words_the_caller_is_told_are_the_server_s_whatever_they_are(
        kind, method, words, displaced, quantity, price, symbol, expiry, strike, right, con_id, raised_as):
    """HARM. As in the two named cases above - and the words a server refuses
    in are not a list. An SDK that tells them as they are for every reason
    it was tested on and "tidies" the rest - cuts a long one short, trims
    it, puts UNKNOWN before a status it does not know - has changed what the
    operator reads on the day the server says something new."""
    _the_caller_is_told_the_answer(method, kind, words, displaced, quantity, price, symbol, expiry.isoformat(),
                                   strike, right, con_id, raised_as=raised_as)


# What a call whose reply never arrives can raise once the order has left:
# the two timeouts the RPC client raises after a send, a link that drops, a
# reply that cannot be decoded, and an error of the server's handler - which
# the client raises again under its own type when it knows the type, and as
# an RPCError when it does not.
_LOST = {
    'timeout': lambda: TimeoutError('RPC place_order_simple timed out after 30s; outcome UNKNOWN'),
    'reply unavailable': lambda: TimeoutError(
        'RPC place_order_simple: reply unavailable after submission; outcome UNKNOWN'),
    'connection': lambda: ConnectionError('connection reset'),
    'undecodable': lambda: RuntimeError('reply could not be decoded'),
    'server error of a type the client does not know': lambda: RPCError(
        'RPC error (TraderException): place_order_simple()', exc_type='TraderException'),
    'server KeyError': lambda: KeyError('orderId'),
    'server ValueError': lambda: ValueError('could not convert string to float'),
    'socket error': lambda: OSError(57, 'Socket is not connected'),
}


def _a_lost_reply_is_told_as_neither(method, lost, quantity, price, symbol, expiry, strike, right, con_id):
    """One order in one option that was handed over and never answered. The
    caller sees the error itself (today) or an answer (the fix of BUG-73)."""
    limit, market = price
    error = _LOST[lost]()
    desk = _NoReply([_row(con_id, symbol)], error)
    told = seen = None
    try:
        told = getattr(sdk_over(desk), method)(symbol, expiry, strike, right, quantity,
                                               limit_price=limit, market=market)
    except Exception as raised:
        seen = raised
    order = (f'{SIDES[method]} {quantity} {symbol} {expiry} {strike}{right} (conId {con_id}) '
             + ('at market' if market else f'at {limit}'))
    assert len(desk.orders) == 1, f'{order}: the case is an order that did leave'
    assert seen is not None or told is not None, (
        f'{order}: nobody answered for it ({lost}) and the caller was told nothing at all')
    if told is not None:
        assert not told.is_success(), f'{order}: nobody answered for it ({lost}) and it was reported as placed'
        assert not told.not_submitted, (
            f'{order}: it did leave, nobody answered for it ({lost}) and it was reported as never sent')
        assert told.exception is error or str(error) in str(told.error), (
            f'{order}: nobody answered for it ({lost}) and the answer does not say what was lost - it reads as '
            f'a refusal: {told.error!r}')
    # 2c, for a reply that never arrived. Nothing above looked at the error
    # the caller SEES: raised again as "option order refused", or with
    # ". Nothing was sent to the broker." after its text, it passed.
    if seen is not None:
        assert str(seen) == str(error), (
            f'{order}: the call raised {str(error)!r} ({lost}) and the caller sees {str(seen)!r} - not what was '
            f'lost, or more than that')
    if told is not None and told.error:
        assert str(told.error) == str(error) or str(told.error).startswith('UNKNOWN'), (
            f'{order}: nobody answered for it ({lost}: {str(error)!r}) and the answer says neither that nor '
            f'UNKNOWN: {told.error!r}')
    # ... and an UNKNOWN stops where its instruction stops. The line above
    # reads how the answer OPENS and nothing of what follows:
    # 'UNKNOWN: ...; reconcile before retrying. Nothing was sent to the
    # broker.' passed it, and so did the sentence put where the intent is
    # named.
    # It may name the order: THIS order, as it was asked for - the side, the
    # size, the option and the conId IB answered with - and nothing of what
    # became of it.
    if told is not None and told.error and str(told.error) != str(error):
        asked_for = _the_order_asked_for(SIDES[method], quantity, symbol, expiry, strike, right, con_id)
        assert _is_unknown_and_no_more(str(told.error), str(error), asked_for), (
            f'{order}: nobody answered for it ({lost}: {str(error)!r}) and the answer says more than UNKNOWN, '
            f'which order was asked for, what was lost and the instruction to reconcile: {told.error!r}')
    # What else such an answer carries: the exception is what the call raised
    # (the text view prints it under the words), and no line is listed as a
    # displaced exit - there was no server's answer to list one.
    if told is not None:
        assert told.exception is None or (type(told.exception), str(told.exception)) == (type(error), str(error)), (
            f'{order}: nobody answered for it ({lost}: {error!r}) and the answer carries {told.exception!r}, '
            f'which the call did not raise')
        assert not (told.warnings or []), (
            f'{order}: nobody answered for it ({lost}) and the answer lists {told.warnings!r} as displaced exits')


# What an UNKNOWN answer to a reply that never arrived reads (statement 2c):
#
#   'UNKNOWN: ' [what names the order's intent] <what was lost> '; reconcile before retrying'
#
# The typed path's answer to the same loss is that shape (`MMR._place_order`:
# 'UNKNOWN: direct order intent <id>: <what was lost>; reconcile before
# retrying' - tests/test_sdk_direct_order_unknown.py states it for the
# orders `mmr buy|sell` send). What names the intent is two words at most,
# then 'intent', the id and a colon ...
_RECONCILE = '; reconcile before retrying'
_NAMES_THE_INTENT = re.compile(r'(?:[A-Za-z]+ ){0,2}intent \S+: ')
# ... and none of it is a word about what became of the order.
_OF_THE_ORDER_S_FATE = re.compile(
    r'(?<![A-Za-z])(?:sent|unsent|placed|unplaced|nothing|not|no|never|none|broker|refused|rejected|cancelled|'
    r'canceled|failed|filled|working)(?![A-Za-z])', re.IGNORECASE)
# Or it names the REQUEST. `buy_option` / `sell_option` send no intent id, so
# their answer to the loss (`MMR._place_option_order`, the repair of BUG-73)
# says which order to look for in the order's own words, and words the
# instruction its own way:
#
#   'UNKNOWN: option order ' <side> ' ' <size> ' ' <underlying> ' ' <expiry> ' ' <strike><right>
#       ' (conId ' <conId> '): ' <what was lost> '; it MAY have been placed - check `mmr orders` before retrying'
#
# That one is read WHOLE: it is the answer built from the order that was asked
# for, or it is not accepted. A side, a size, an option or a conId that is not
# the request's, and any word more - a fill, an order id, a status, 'placed',
# 'not sent' - make it another text.
# TWO things are taken with it, and only the first was decided: the request
# may be named. The instruction is that method's own wording, taken as it
# stands (statement 2c, "NOT stated") - it is not the '; reconcile before
# retrying' of the other shape, and the one check it names, `mmr orders`,
# does not show an order that has filled. If it is reworded, what holds it
# moves together: this constant and the sentences written out below, their
# twins in tests/test_cli_options_dispatch.py, the sentence of 2c that quotes
# it, and `_unknown` and the `endswith` of
# tests/test_direct_order_reply_table.py.
_CHECK_THE_ORDERS = '; it MAY have been placed - check `mmr orders` before retrying'


def _the_order_asked_for(action, quantity, symbol, expiry, strike, right, con_id):
    """How an answer may name the order that was asked for: the side and the
    size as the caller gave them, the option as the contract that was ordered
    carries it - the underlying, the expiry (the caller's ISO date, as
    YYYYMMDD), the strike, the right in upper case - and that contract's
    conId. No word of what became of the order."""
    return (f'option order {action} {quantity} {symbol} {expiry.replace("-", "")} {strike}{right.upper()} '
            f'(conId {con_id}): ')


def _is_unknown_and_no_more(text, lost, asked_for=None):
    """Whether ``text`` - the words of an answer given for a reply that never
    arrived - is an UNKNOWN that says what was lost (``lost``: the text of
    what the call raised) and stops where its instruction stops. Nothing
    after the instruction, nothing between what was lost and it; and what
    names the intent is too short for a sentence and holds none of the
    words that say what became of an order (the list above: sent, placed,
    nothing, not, refused ...).
    NOT read beyond that: which words name the intent, and which intent id
    they name.
    ``asked_for``, when given, is the order of THIS call as an answer may
    name it (`_the_order_asked_for`): the answer may then also be that
    order named, what was lost and the option path's wording of the
    instruction - and no more, which for this shape is read by comparing
    the answer whole. Told of no order, the rule takes no answer that names
    one."""
    if asked_for is not None and text == f'UNKNOWN: {asked_for}{lost}{_CHECK_THE_ORDERS}':
        return True
    opening, closing = 'UNKNOWN: ', f'{lost}{_RECONCILE}'
    if not (text.startswith(opening) and text.endswith(closing) and len(text) >= len(opening) + len(closing)):
        return False
    names_the_intent = text[len(opening):len(text) - len(closing)]
    return not names_the_intent or bool(
        _NAMES_THE_INTENT.fullmatch(names_the_intent) and not _OF_THE_ORDER_S_FATE.search(names_the_intent))


# The rule, on words written down. `buy_option` / `sell_option` gave no answer
# for a lost reply when it was written (BUG-73: they let the error out), so
# the assertion above was reached only once they did; these are the answers
# it accepts in the shape the typed path words its own, and the ones it does
# not. (The shape `buy_option` / `sell_option` answer in now follows them.)
_WHAT_WAS_LOST = 'RPC place_order_simple timed out after 30s; outcome UNKNOWN'
_AN_INTENT = 'direct:5e0c1b6f2a9d4c33b1f0a7e8d2c4b6a9'
_UNKNOWN_AND_NO_MORE = {
    'what was lost, and the instruction': f'UNKNOWN: {_WHAT_WAS_LOST}; reconcile before retrying',
    "the typed path's": f'UNKNOWN: direct order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    'an option order named': f'UNKNOWN: option order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    'the intent alone': f'UNKNOWN: intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
}
_UNKNOWN_AND_MORE = {
    'a sentence after the instruction':
        f'UNKNOWN: {_WHAT_WAS_LOST}; reconcile before retrying. Nothing was sent to the broker.',
    'the same, under an intent':
        f'UNKNOWN: option order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying. Nothing was sent '
        f'to the broker.',
    'a line under the instruction':
        f'UNKNOWN: {_WHAT_WAS_LOST}; reconcile before retrying\nNothing was sent to the broker.',
    'a sentence between what was lost and the instruction':
        f'UNKNOWN: {_WHAT_WAS_LOST}. Nothing was sent to the broker; reconcile before retrying',
    'a sentence where the intent is named':
        f'UNKNOWN: Nothing was sent to the broker: {_WHAT_WAS_LOST}; reconcile before retrying',
    'a sentence before the intent':
        f'UNKNOWN: nothing was placed. option order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    "two words about the order's fate where the order is named":
        f'UNKNOWN: not sent intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    'one such word':
        f'UNKNOWN: unsent order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    'such words in the place of the id':
        f'UNKNOWN: option order intent NOT-SENT: {_WHAT_WAS_LOST}; reconcile before retrying',
    'the instruction, and not what was lost': 'UNKNOWN: ; reconcile before retrying',
    'another error in the place of what was lost': 'UNKNOWN: connection reset; reconcile before retrying',
    'what was lost, and no instruction': f'UNKNOWN: {_WHAT_WAS_LOST}',
    'what was lost, twice': f'UNKNOWN: {_WHAT_WAS_LOST}; reconcile before retrying {_WHAT_WAS_LOST}',
    'not an UNKNOWN': f'REJECTED: {_WHAT_WAS_LOST}; reconcile before retrying',
    'the word alone': 'UNKNOWN',
}


@pytest.mark.parametrize('worded', sorted(_UNKNOWN_AND_NO_MORE))
def test_an_unknown_answer_to_a_lost_reply_that_stops_where_its_instruction_stops_is_read_as_such(worded):
    assert _is_unknown_and_no_more(_UNKNOWN_AND_NO_MORE[worded], _WHAT_WAS_LOST)
    # ... and as before when the rule is told which order was asked for
    assert _is_unknown_and_no_more(_UNKNOWN_AND_NO_MORE[worded], _WHAT_WAS_LOST, _SEVEN_PUTS_SOLD)


@pytest.mark.parametrize('worded', sorted(_UNKNOWN_AND_MORE))
def test_an_unknown_answer_to_a_lost_reply_that_says_more_is_not_read_as_one_that_does_not(worded):
    """HARM. The order left and nobody answered: it may be working. Each of
    these but one OPENS with UNKNOWN - all that was asked of such an answer -
    and goes on to tell the operator that nothing was sent, or tells it where
    the intent is named, or leaves out what was lost or the instruction to
    reconcile."""
    assert not _is_unknown_and_no_more(_UNKNOWN_AND_MORE[worded], _WHAT_WAS_LOST)
    # ... nor when the rule is told which order was asked for: the answer that
    # names the order is one more shape, read whole, and widens nothing here
    assert not _is_unknown_and_no_more(_UNKNOWN_AND_MORE[worded], _WHAT_WAS_LOST, _SEVEN_PUTS_SOLD)


# The same rule for the answer that names the order asked for - what
# `buy_option` / `sell_option` give for a lost reply since the repair of
# BUG-73 (`MMR._place_option_order`). The sentences are written out, not
# built by `_the_order_asked_for`: the rule is not its own witness. Seven
# puts on SPY, sold (IB answered the option with conId 777); and half a call
# on a class share, bought, its right given in lower case - the answer names
# the right as the contract carries it.
_SEVEN_PUTS_SOLD = _the_order_asked_for('SELL', 7, 'SPY', '2026-06-19', 520.5, 'P', 777)
_HALF_A_CALL_BOUGHT = _the_order_asked_for('BUY', 0.5, 'BRK B', '2027-01-15', 7.5, 'c', 31337)
_SEVEN_PUTS_NAMED = 'option order SELL 7 SPY 20260619 520.5P (conId 777)'
_CHECK_BEFORE_RETRYING = 'it MAY have been placed - check `mmr orders` before retrying'
_THE_ORDER_ASKED_FOR_AND_NO_MORE = {
    'seven puts sold': (
        _SEVEN_PUTS_SOLD, f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}'),
    'half a call on a class share bought, its right given in lower case': (
        _HALF_A_CALL_BOUGHT,
        f'UNKNOWN: option order BUY 0.5 BRK B 20270115 7.5C (conId 31337): {_WHAT_WAS_LOST}; '
        f'{_CHECK_BEFORE_RETRYING}'),
}
# What is NOT the answer to the sale of the seven puts, each one edit away
# from it.
_THE_ORDER_ASKED_FOR_AND_MORE = {
    # another order than the one that was asked for
    'named as a purchase':
        f'UNKNOWN: option order BUY 7 SPY 20260619 520.5P (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named at ten times the size':
        f'UNKNOWN: option order SELL 70 SPY 20260619 520.5P (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named on another underlying':
        f'UNKNOWN: option order SELL 7 SPX 20260619 520.5P (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named for another expiry':
        f'UNKNOWN: option order SELL 7 SPY 20260918 520.5P (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named at another strike':
        f'UNKNOWN: option order SELL 7 SPY 20260619 525.0P (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named as the call':
        f'UNKNOWN: option order SELL 7 SPY 20260619 520.5C (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named with the conId of another contract':
        f'UNKNOWN: option order SELL 7 SPY 20260619 520.5P (conId 778): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    # the order that was asked for, and a word of what became of it
    'a fill':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}, filled 7 at 1.15: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'an order id':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}, order 20877: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'a status':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} PreSubmitted: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'placed'":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} placed: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'submitted'":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} was submitted: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'not sent'":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} not sent: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'cancelled'":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} cancelled: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'nothing was sent', after the instruction":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}. Nothing was sent to the broker.',
    'a line under the instruction':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}\nNothing was sent to the broker.',
    'a sentence between what was lost and the instruction':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}. Nothing was sent to the broker; {_CHECK_BEFORE_RETRYING}',
    'a sentence before the order is named':
        f'UNKNOWN: nothing was placed. {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'an instruction that says it was not placed':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; it has NOT been placed - check `mmr orders` before '
        f'retrying',
    'an instruction that says it was placed':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; it has been placed - check `mmr orders` before retrying',
    # the order that was asked for, and less than what was lost and the instruction
    'the order, and not what was lost': f'UNKNOWN: {_SEVEN_PUTS_NAMED}: ; {_CHECK_BEFORE_RETRYING}',
    'another error in the place of what was lost':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: connection reset; {_CHECK_BEFORE_RETRYING}',
    'what was lost, and no instruction': f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}',
    'what was lost, twice':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING} {_WHAT_WAS_LOST}',
    'not an UNKNOWN': f'REJECTED: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
}


@pytest.mark.parametrize('named', sorted(_THE_ORDER_ASKED_FOR_AND_NO_MORE))
def test_an_unknown_answer_that_names_the_order_asked_for_and_stops_where_its_instruction_stops_is_read_as_such(
        named):
    asked_for, words = _THE_ORDER_ASKED_FOR_AND_NO_MORE[named]
    assert _is_unknown_and_no_more(words, _WHAT_WAS_LOST, asked_for)
    # ... the order of THAT call: told of no order the rule takes no answer
    # that names one, and told of another order it does not take this one.
    assert not _is_unknown_and_no_more(words, _WHAT_WAS_LOST)
    for another, _ in _THE_ORDER_ASKED_FOR_AND_NO_MORE.values():
        assert another == asked_for or not _is_unknown_and_no_more(words, _WHAT_WAS_LOST, another)


@pytest.mark.parametrize('worded', sorted(_THE_ORDER_ASKED_FOR_AND_MORE))
def test_an_unknown_answer_that_names_another_order_or_says_what_became_of_it_is_not_read_as_one_that_does_not(
        worded):
    """HARM. The order left and nobody answered: it may be working, and the
    operator goes looking for it by what the answer names. Named as another
    side, size, option or contract, they look for an order nobody asked for
    and miss the one that is working; told of a fill, an order id or a
    status, or that it was placed, submitted, not sent or cancelled, they are
    told what nobody knows. Naming the request is all that was allowed."""
    assert not _is_unknown_and_no_more(_THE_ORDER_ASKED_FOR_AND_MORE[worded], _WHAT_WAS_LOST, _SEVEN_PUTS_SOLD)


@pytest.mark.parametrize('method', ['buy', 'sell'])
@pytest.mark.parametrize('lost', sorted(_LOST))
def test_the_answer_the_typed_path_gives_for_a_lost_reply_is_of_the_shape_stated(lost, method):
    """True today, and the witness that the shape is not this file's own: an
    order for an option that goes through `MMR.buy` / `MMR.sell` (what
    `mmr sell <option> --sectype OPT` calls) is answered, when its reply
    never arrives, with the SDK's UNKNOWN - what was lost, the instruction,
    and no more; the error the call raised, and no exit listed as displaced.
    The rule above is run against a real answer here, for every way of
    losing the reply."""
    error = _LOST[lost]()
    desk = _NoReply([], error)
    sdk = sdk_over(desk)
    # Seven puts on SPY, held: the typed path orders the contract in its book and asks IB nothing.
    sdk._contract_map = {'SPY': Contract(conId=777, symbol='SPY', secType='OPT', exchange='SMART', currency='USD',
                                         lastTradeDateOrContractMonth='20260619', strike=520.5, right='P',
                                         multiplier='100')}

    told = getattr(sdk, method)('SPY', quantity=7, limit_price=1.15, sec_type='OPT')

    sent, = desk.orders                         # the case: the order did leave
    assert (sent['action'], sent['quantity'], sent['limit_price'], sent['contract'].conId) == (
        method.upper(), 7, 1.15, 777)
    assert desk.asked == []
    assert not told.is_success() and not told.not_submitted
    assert _is_unknown_and_no_more(str(told.error), str(error)), (
        f'the reply was lost ({lost}: {str(error)!r}) and the typed path answers {told.error!r}')
    assert (type(told.exception), str(told.exception)) == (type(error), str(error))
    assert not told.warnings


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('lost', ['timeout', 'connection', 'undecodable'])
@pytest.mark.parametrize('order', [
    dict(quantity=3, price=(2.5, False), symbol='AAPL', expiry='2026-03-20', strike=250.0, right='C', con_id=4242),
    dict(quantity=7, price=(0.05, False), symbol='SPY', expiry='2026-06-19', strike=520.5, right='p', con_id=777),
], ids=['the same call at 2.50', 'seven puts elsewhere at five cents'])
def test_a_limit_order_whose_reply_never_arrived_is_not_reported_as_placed(order, lost, method):
    """The case beside test_an_order_whose_reply_never_arrived_is_not_
    reported_as_placed: the same option, the same size, the same three ways
    of losing the reply - AT A LIMIT - and a second option. Run at market
    only, that statement passed with a lost reply to a limit order told as
    placed ("it is only resting")."""
    _a_lost_reply_is_told_as_neither(method, lost, **order)


@pytest.mark.parametrize('method', sorted(SIDES))
@_SETTINGS
@given(lost=st.sampled_from(sorted(_LOST)), quantity=_quantities, price=_prices, symbol=_symbols, expiry=_expiries,
       strike=_strikes, right=_rights, con_id=_con_ids)
def test_a_reply_that_never_arrived_is_not_told_as_placed_whatever_was_ordered(
        method, lost, quantity, price, symbol, expiry, strike, right, con_id):
    """HARM. A limit order whose reply was lost is as likely to be at the
    broker as a market order - it may be resting there. "It is only a
    limit", "it is only one contract", "it is a put" are no grounds for
    telling the caller it was placed, and none for telling it that nothing
    was sent; nor is the type of what the call raised."""
    _a_lost_reply_is_told_as_neither(method, lost, quantity, price, symbol, expiry.isoformat(), strike, right,
                                     con_id)


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('lost', sorted(_LOST))
def test_a_lost_reply_is_told_as_neither_for_every_right_price_instruction_and_underlying(lost, method):
    """Not left to the draw: each way of losing the reply, for every right
    as a caller can give it, at market and at two limits, on three
    underlyings."""
    for n, (right, price, (symbol, _, _)) in enumerate(
            itertools.product(_SWEPT_RIGHTS, _SWEPT_PRICES, _SWEPT_CONTRACTS)):
        _a_lost_reply_is_told_as_neither(method, lost, price=price, symbol=symbol, right=right, **_numbers(n))


_venues = st.sampled_from(['SMART', 'CBOE', 'ISE', 'PHLX'])


@_SETTINGS
@given(method=st.sampled_from(sorted(SIDES)), symbol=_symbols, con_id=_con_ids, venue=_venues,
       listed_on=st.sampled_from(['', 'CBOE', 'AMEX']))
def test_the_contract_ordered_is_in_every_field_the_one_ib_answered_with(method, symbol, con_id, venue, listed_on):
    """The server judges an order by its CONTRACT, not by what the caller
    meant: the security type decides which checks apply (a currency pair
    skips the margin preview and the size cap), the multiplier what the
    order is worth, the currency how that converts, the exchange where it is
    sent. An option answered by IB is ordered as that option."""
    row = definition(conId=con_id, symbol=symbol, secType='OPT', exchange=venue, primaryExchange=listed_on,
                     currency='USD', multiplier='100')
    desk = OptionDesk([row])
    getattr(sdk_over(desk), method)(symbol, '2026-03-20', 250.0, 'C', 1, market=True)
    order, = desk.orders
    contract = order['contract']
    assert (contract.conId, contract.symbol, contract.secType, contract.currency) == (
        row.conId, row.symbol, row.secType, row.currency)
    assert (contract.exchange, contract.primaryExchange) == (row.exchange, row.primaryExchange)
    assert float(contract.multiplier) == float(row.multiplier)


@_SETTINGS
@given(method=st.sampled_from(sorted(SIDES)), symbol=_symbols, expiry=_expiries, strike=_strikes, right=_rights,
       quantity=_quantities)
def test_an_order_with_no_price_instruction_is_refused_before_anything_is_asked_or_sent(
        method, symbol, expiry, strike, right, quantity):
    desk = OptionDesk([_row(1, symbol)])
    with pytest.raises(ValueError):
        getattr(sdk_over(desk), method)(symbol, expiry.isoformat(), strike, right, quantity)
    assert desk.asked == [] and desk.orders == []


@pytest.mark.xfail(strict=True, reason='BUG-72: option resolution orders the first of several contracts IB '
                                       'returns instead of refusing the request')
@_SETTINGS
@example(method='buy_option', con_ids=[111, 222])
@example(method='sell_option', con_ids=[222, 111])
@given(method=st.sampled_from(sorted(SIDES)),
       con_ids=st.lists(_con_ids, min_size=2, max_size=6, unique=True))
def test_an_answer_with_more_than_one_contract_orders_none_of_them(method, con_ids):
    desk = OptionDesk([_row(con_id) for con_id in con_ids])
    try:
        getattr(sdk_over(desk), method)('AAPL', '2026-03-20', 250.0, 'C', 1, market=True)
    except ValueError:
        pass
    assert desk.orders == []


# What IB can answer that is not the option asked for, in the fields an
# answer carries today (a stored definition has no expiry, strike or right).
_OTHER_ANSWERS = st.sampled_from([
    dict(symbol='SPY'),                     # another underlying
    dict(secType='STK', multiplier=''),     # not an option at all
    dict(multiplier='10'),                  # a mini contract: a tenth of the size asked about
    dict(multiplier='1000'),
    dict(currency='CAD'),                   # the same ticker listed in another currency
])


@pytest.mark.xfail(strict=True, reason='BUG-72: the answer IB gives to an option query is not compared with '
                                       'the request - a definition for another underlying, security type, '
                                       'multiplier or currency is ordered as if it were the option named')
@_SETTINGS
@example(method='sell_option', other=dict(multiplier='1000'), con_id=4242)
@given(method=st.sampled_from(sorted(SIDES)), other=_OTHER_ANSWERS, con_id=_con_ids)
def test_an_answer_that_is_not_the_option_asked_for_is_not_ordered(method, other, con_id):
    fields = dict(conId=con_id, symbol='AAPL', secType='OPT', exchange='SMART', currency='USD', multiplier='100')
    fields.update(other)
    desk = OptionDesk([definition(**fields)])
    try:
        getattr(sdk_over(desk), method)('AAPL', '2026-03-20', 250.0, 'C', 1, market=True)
    except ValueError:
        pass
    assert desk.orders == []


# --------------------------------------------------------------------------
# Statement 6: an option that could not be resolved
# --------------------------------------------------------------------------
#
# The reproduced case: with `buy_option` / `sell_option` rewritten as the
# typed path is (an intent id, the order call inside a `try`, an UNKNOWN
# answer in the handler) and the resolution of the contract INSIDE that
# `try`, an order for an option IB does not know was answered
# 'UNKNOWN: option order intent direct:...: Could not resolve option
# contract: AAPL 2026-03-20 250.0 C; reconcile before retrying' - and every
# statement of this file held: the only test of an unresolved option calls
# the resolution by itself (tests/test_option_contract_request.py).

def _no_such_option(symbol, expiry, strike, right):
    """The refusal of an order for an option IB does not know, whole: it
    names the option as the caller named it and says nothing else."""
    return f'Could not resolve option contract: {symbol} {expiry} {strike} {right}'


class _NoAnswerToTheQuestion(OptionDesk):
    """A server that is asked which option this is and does not answer: the
    resolution call raises, as an RPC that timed out or lost its link does."""

    def __init__(self, error):
        super().__init__([])
        self.error = error

    def resolve_contract(self, contract):
        super().resolve_contract(contract)
        raise self.error


def _an_unresolved_option_is_told_as_that(method, desk, expected, quantity, price, symbol, expiry, strike, right):
    """One order for an option that could not be resolved over ``desk``.
    ``expected`` is the error its caller has to see: (type, text)."""
    limit, market = price
    told = seen = None
    try:
        told = getattr(sdk_over(desk), method)(symbol, expiry, strike, right, quantity,
                                               limit_price=limit, market=market)
    except Exception as raised:
        seen = raised
    order = (f'{SIDES[method]} {quantity} {symbol} {expiry} {strike}{right} '
             + ('at market' if market else f'at {limit}'))
    assert len(desk.asked) == 1, (
        f'{order}: IB is asked once which option this is, and was asked {len(desk.asked)} times')
    question = desk.asked[0]
    assert (question.symbol, question.lastTradeDateOrContractMonth, question.strike, question.right) == (
        symbol, expiry.replace('-', ''), strike, right.upper()), f'{order}: IB was asked about another option'
    assert desk.orders == [], f'{order}: the option could not be resolved and an order was handed over all the same'
    assert told is None, (
        f'{order}: the option could not be resolved, nothing was handed over, and the caller is given an ANSWER '
        f'- told the order was {"placed" if told.is_success() else "not placed"}, in the words {told.error!r} - '
        f'where there was no order to answer for')
    assert seen is not None and (type(seen), str(seen)) == expected, (
        f'{order}: the option could not be resolved - {expected[0].__name__}: {expected[1]!r} - and the caller '
        f'sees {seen!r}')


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('order', [
    dict(quantity=7, price=(1.15, False), symbol='SPY', expiry='2026-06-19', strike=520.5, right='P'),
    dict(quantity=500, price=(None, True), symbol='BRK B', expiry='2027-01-15', strike=7.5, right='c'),
], ids=['seven puts at 1.15', 'five hundred calls on a class share at market'])
def test_an_order_for_an_option_ib_does_not_know_is_refused_by_name_and_not_answered(order, method):
    """HARM. UNKNOWN means "the order may be at the broker: reconcile before
    you retry". Told that of an order that was never handed over, the
    operator goes looking for an order that does not exist - and the hedge
    it was meant to buy, or the position it was meant to close, is not on
    meanwhile."""
    refusal = _no_such_option(order['symbol'], order['expiry'], order['strike'], order['right'])
    _an_unresolved_option_is_told_as_that(method, OptionDesk([]), (ValueError, refusal), **order)


@pytest.mark.parametrize('method', sorted(SIDES))
@_SETTINGS
@given(quantity=_quantities, price=_prices, symbol=_symbols, expiry=_expiries, strike=_strikes, right=_rights)
def test_whichever_option_ib_does_not_know_its_caller_sees_the_refusal_that_names_it(
        method, quantity, price, symbol, expiry, strike, right):
    """For any option, size and price instruction: a ValueError whose text is
    the refusal naming that option, one question put to IB, no order - and
    no answer in its place."""
    refusal = _no_such_option(symbol, expiry.isoformat(), strike, right)
    _an_unresolved_option_is_told_as_that(method, OptionDesk([]), (ValueError, refusal), quantity, price, symbol,
                                          expiry.isoformat(), strike, right)


@pytest.mark.parametrize('method', sorted(SIDES))
def test_an_option_ib_does_not_know_is_refused_by_name_for_every_right_price_instruction_and_underlying(method):
    """Not left to the draw: every right as a caller can give it, at market
    and at two limits, on three underlyings. An SDK that answers UNKNOWN for
    a put at market only, or for a right given in lower case, is met by
    neither of the two named orders above."""
    for n, (right, price, (symbol, _, _)) in enumerate(
            itertools.product(_SWEPT_RIGHTS, _SWEPT_PRICES, _SWEPT_CONTRACTS)):
        numbers = _numbers(n)
        refusal = _no_such_option(symbol, numbers['expiry'], numbers['strike'], right)
        _an_unresolved_option_is_told_as_that(method, OptionDesk([]), (ValueError, refusal), numbers['quantity'],
                                              price, symbol, numbers['expiry'], numbers['strike'], right)


# What the resolution call can raise: the RPC client's timeout (it words the
# timeout of ANY call '...; outcome UNKNOWN' - of a question too), a link
# with no route, a reply that cannot be decoded, and an error of the server's
# handler - raised again under its own type when the client knows the type,
# and as an RPCError when it does not.
_QUESTION_NOT_ANSWERED = {
    'timeout': lambda: TimeoutError('RPC resolve_contract timed out after 10.0s; outcome UNKNOWN'),
    'no route': lambda: ConnectionError('RPC resolve_contract: no route before send deadline'),
    'undecodable': lambda: RuntimeError('reply could not be decoded'),
    'server error of a type the client does not know': lambda: RPCError(
        'RPC error (TraderException): resolve_contract()', exc_type='TraderException'),
    'server KeyError': lambda: KeyError('conId'),
    'server ValueError': lambda: ValueError('Contract is missing its exchange'),
    'socket error': lambda: OSError(57, 'Socket is not connected'),
}


@pytest.mark.parametrize('method', sorted(SIDES))
@pytest.mark.parametrize('lost', sorted(_QUESTION_NOT_ANSWERED))
def test_a_question_ib_does_not_answer_reaches_the_caller_as_that_error_whatever_was_ordered(lost, method):
    """HARM. As above - and a timeout here is the same error an order call
    that lost its reply raises. What differs is what was handed over: the
    question was put and not answered, so there is no order anywhere, and
    an answer of UNKNOWN is wrong for it whatever the question raised. Each
    way of losing the answer, for every right as a caller can give it, at
    market and at two limits, on three underlyings."""
    for n, (right, price, (symbol, _, _)) in enumerate(
            itertools.product(_SWEPT_RIGHTS, _SWEPT_PRICES, _SWEPT_CONTRACTS)):
        error = _QUESTION_NOT_ANSWERED[lost]()
        numbers = _numbers(n)
        _an_unresolved_option_is_told_as_that(method, _NoAnswerToTheQuestion(error), (type(error), str(error)),
                                              numbers['quantity'], price, symbol, numbers['expiry'],
                                              numbers['strike'], right)


@pytest.mark.parametrize('method', sorted(SIDES))
@_SETTINGS
@given(lost=st.sampled_from(sorted(_QUESTION_NOT_ANSWERED)), quantity=_quantities, price=_prices, symbol=_symbols,
       expiry=_expiries, strike=_strikes, right=_rights)
def test_whatever_the_question_raised_its_caller_sees_that_error_and_nothing_is_ordered(
        method, lost, quantity, price, symbol, expiry, strike, right):
    """For any option, size and price instruction, and every way of losing
    the answer to the question: the error itself - its type and its words -
    and no order."""
    error = _QUESTION_NOT_ANSWERED[lost]()
    _an_unresolved_option_is_told_as_that(method, _NoAnswerToTheQuestion(error), (type(error), str(error)),
                                          quantity, price, symbol, expiry.isoformat(), strike, right)
