"""A direct order that contradicts itself: which contradictions a request
carries, the words an opening is refused with for them, and the words a
placed order's reply says which reading it got.

WHY THIS MODULE EXISTS
    ``mmr buy`` / ``mmr sell`` (and the option orders) hand the server a
    request in the caller's words: market or not, a limit price or none, a
    quantity or none, an amount or none. Two such requests say two things at
    once, and the order builder (``TradeExecutioner.helper_create_order``)
    silently picks one:

      * ``market-and-limit`` - the request says MARKET and states a limit
        price. The builder makes a market order and the limit is not used
        (BUG-01: ``buy X --market --limit 90`` went out at the market).
      * ``zero-quantity-with-amount`` - the request states a quantity that is
        zero AND an amount. The builder sizes the order from the amount, and
        because a quantity was stated the amount is NOT converted from the
        account's base currency: it is read in the instrument's currency
        (BUG-02).

    The owner's decision 6 of 2026-12-13: "Refuse openings only: refused at
    every layer when the order would open exposure; an order that only
    reduces keeps today's reading and the reply says which; ``propose`` keeps
    limit-wins". So the server (``Trader._place_order_simple``, after it has
    split the order against the position it read) refuses the part that opens
    with ``refusal_text``, and places the part that reduces exactly as before
    with ``reading_notes`` on the reply.

    A positive quantity sent WITH an amount (the quantity wins) is not one of
    the two and is not named here.

THE TWO TESTS ARE THE BUILDER'S OWN
    ``contradictions`` asks exactly what ``helper_create_order`` asks -
    ``if market_order:`` and ``if not quantity and equity_amount:`` - so a
    note names the reading the builder really applied: ``0``, ``0.0``,
    ``False`` and ``''`` are all "a quantity of zero" (each is sized from the
    amount), and NaN is not (it is used as the quantity it is, and refused
    for that elsewhere).

NO WORD A CALLER FILES A REPLY BY
    Replies are still classified by their words in places (``UNKNOWN:`` and
    ``DEFERRED:`` make a refused intent RETRYABLE; ``reject``, ``timeout``,
    ``margin`` ... are read by callers). None of the texts built here holds
    one - a postcondition of both text functions - so an opening refused for
    a contradiction is journalled REJECTED, with nothing sent.

Contracts are ``deal.ensure`` with ``deal.safe``. ``deal.has()`` /
``deal.pure`` are deliberately absent: at runtime they replace
``sys.stdout``, ``sys.stderr`` and ``socket.socket`` process-wide for the
duration of the call, and these functions run on the order path of a
multi-threaded service.
"""

from typing import Optional, Tuple

import deal

MARKET_AND_LIMIT = 'market-and-limit'
ZERO_QUANTITY_WITH_AMOUNT = 'zero-quantity-with-amount'

# In the order they are named, always.
KNOWN = (MARKET_AND_LIMIT, ZERO_QUANTITY_WITH_AMOUNT)

# The words a caller files a reply by (lower case; texts are compared lower
# case, so 'UNKNOWN:' / 'DEFERRED:' / 'PARTIAL:' are covered by their stems).
CLASSIFYING_WORDS = (
    'unknown', 'deferred:', 'partial:', 'timeout', 'timed out', 'connection', 'reject', 'refus',
    'risk gate', 'margin', 'leverage',
)

# A currency is printed only when it is a short word of letters (every ISO
# code is three). The longest such word is shorter than the shortest
# classifying word, so a caller-supplied currency can never put one in a note.
_CURRENCY_MAX_LETTERS = 4


def free_of_classifying_words(text: str) -> bool:
    """True when ``text`` holds none of the words a reply is filed by."""
    lowered = text.lower()
    return not any(word in lowered for word in CLASSIFYING_WORDS)


def _only_known_in_order(found: Tuple[str, ...]) -> bool:
    """Contract clause: every name is one of the two, at most once, in order."""
    return found in ((), (MARKET_AND_LIMIT,), (ZERO_QUANTITY_WITH_AMOUNT,), KNOWN)


def _words_only_for_a_contradiction(found: Tuple[str, ...], text: str) -> bool:
    """Contract clause: the text is empty exactly when nothing was found."""
    return (text == '') == (not found)


def _says_each(found: Tuple[str, ...], text: str) -> bool:
    """Contract clause: a market-and-limit request is told that it says both,
    a zero-quantity-with-amount request that it states both."""
    if MARKET_AND_LIMIT in found and 'says market and states a limit price' not in text:
        return False
    if ZERO_QUANTITY_WITH_AMOUNT in found and 'states a quantity of 0 and an amount' not in text:
        return False
    return True


def _one_note_each(found: Tuple[str, ...], notes: Tuple[str, ...]) -> bool:
    """Contract clause: one note for each contradiction named, none without one."""
    return len(notes) == len(found)


def _number(value: Optional[float]) -> str:
    """A number as the caller stated it, for a sentence. A value that is no
    number (the wire carries what it was sent) is printed only when its text
    holds no classifying word; otherwise it is not quoted."""
    if isinstance(value, (bool, int, float)):
        return str(value)
    text = str(value)
    return text if free_of_classifying_words(text) and len(text) <= 32 else 'the one stated'


@deal.ensure(
    lambda _: (MARKET_AND_LIMIT in _.result) == (bool(_.market_order) and _.limit_price is not None),
    message='market-and-limit is named exactly when the request says market and states a limit price')
@deal.ensure(
    lambda _: (ZERO_QUANTITY_WITH_AMOUNT in _.result)
    == (_.quantity is not None and not _.quantity and bool(_.equity_amount)),
    message='zero-quantity-with-amount is named exactly when a stated quantity is zero and an amount is stated')
@deal.ensure(lambda _: _only_known_in_order(_.result),
             message='only the two contradictions are named, each once, in their order')
@deal.safe
def contradictions(
    market_order: bool, limit_price: Optional[float], quantity: Optional[float],
    equity_amount: Optional[float],
) -> Tuple[str, ...]:
    """Which of the two contradictions a direct order request carries.

    ``'market-and-limit'`` iff ``bool(market_order) and limit_price is not
    None``; ``'zero-quantity-with-amount'`` iff ``quantity is not None and
    not quantity and bool(equity_amount)``. Empty for every other request -
    a positive quantity with an amount included.
    """
    found: Tuple[str, ...] = ()
    if bool(market_order) and limit_price is not None:
        found = found + (MARKET_AND_LIMIT,)
    if quantity is not None and not quantity and bool(equity_amount):
        found = found + (ZERO_QUANTITY_WITH_AMOUNT,)
    return found


@deal.pre(lambda _: _only_known_in_order(_.found),
          message='found is the answer of contradictions(): the two names, each at most once, in order')
@deal.ensure(lambda _: _words_only_for_a_contradiction(_.found, _.result),
             message='no contradiction has no words, and a contradiction always has some')
@deal.ensure(lambda _: free_of_classifying_words(_.result),
             message='the words an opening is not sent with hold a word a caller files replies by')
@deal.ensure(lambda _: _says_each(_.found, _.result),
             message='each contradiction named is told what it says or states twice')
@deal.safe
def refusal_text(
    found: Tuple[str, ...], limit_price: Optional[float], equity_amount: Optional[float],
) -> str:
    """Why the OPENING part of a contradictory direct order was not sent.

    One sentence per contradiction in ``found`` (the answer of
    ``contradictions``); empty when there is none.
    """
    sentences: Tuple[str, ...] = ()
    if MARKET_AND_LIMIT in found:
        sentences = sentences + (
            f'this order says market and states a limit price of {_number(limit_price)}: an order that '
            'opens exposure must say one or the other - nothing was sent for the opening part',)
    if ZERO_QUANTITY_WITH_AMOUNT in found:
        sentences = sentences + (
            f'this order states a quantity of 0 and an amount of {_number(equity_amount)}: an order that '
            'opens exposure must state one - nothing was sent for the opening part',)
    return '; '.join(sentences)


@deal.pre(lambda _: _only_known_in_order(_.found),
          message='found is the answer of contradictions(): the two names, each at most once, in order')
@deal.ensure(lambda _: _one_note_each(_.found, _.result),
             message='one note for each contradiction named, and none without one')
@deal.ensure(lambda _: all(free_of_classifying_words(note) for note in _.result),
             message='a note holds a word a caller files replies by')
@deal.safe
def reading_notes(
    found: Tuple[str, ...], limit_price: Optional[float], equity_amount: Optional[float],
    currency: str, sized_quantity: Optional[float],
) -> Tuple[str, ...]:
    """Which reading a contradictory direct order that was PLACED - in whole
    or in part - got: one note per contradiction in ``found``, none when
    there is none.

    ``currency`` is the instrument's currency (the amount of a
    zero-quantity request is read in it, unconverted) and ``sized_quantity``
    the quantity the builder made of the amount.
    """
    notes: Tuple[str, ...] = ()
    if MARKET_AND_LIMIT in found:
        notes = notes + (
            f'placed as a MARKET order; the limit price {_number(limit_price)} was not used',)
    if ZERO_QUANTITY_WITH_AMOUNT in found:
        named = (isinstance(currency, str) and currency.isalpha()
                 and len(currency) <= _CURRENCY_MAX_LETTERS)
        where = f'in {currency}, the instrument\'s currency' if named else 'in the instrument\'s currency'
        notes = notes + (
            f'sized from the amount {_number(equity_amount)} {where}: {_number(sized_quantity)} shares',)
    return notes
