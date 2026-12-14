"""Pure valuation rules for the gates: what an opening order is worth.

WHY THIS MODULE EXISTS
    The concentration check compares ``value / NetLiquidation`` with a cap and
    the approver tier compares a notional with a threshold. Neither is any
    better than the number it is handed, and those numbers were assembled
    inline in ``trading_runtime.py``, between broker reads, outside every
    verification layer. Every test of them used a stock at one price with a
    multiplier of 1 in a USD account, so the arithmetic could be wrong in any
    direction that a unit hides - a short valued as if it were a long, an
    unreadable position read as flat - and the suite stayed green.

    The rules are extracted here unchanged: same expressions, same order, so
    the callers behave exactly as before. What changes is that each is now a
    pure function with a ``deal`` contract, checked symbolically by CrossHair
    and measured by mutation testing.

WHAT STAYS WITH THE CALLER
    Everything that is I/O or broker state: the snapshot, the position read,
    the working-order book, and the currency conversion
    (``Trader.convert_notional`` reads the account's FX rows; its "no rate is
    not a rate of one" rule is its own). These functions take the numbers.

Contracts are postconditions only. ``deal.has()`` / ``deal.pure`` are
deliberately absent: at runtime they replace ``sys.stdout``, ``sys.stderr``
and ``socket.socket`` process-wide for the duration of the call, and these
run on the order path of a multi-threaded service. Without ``deal.safe`` an
argument that is not a number also raises the same ``TypeError`` the inline
arithmetic raised, rather than a contract error.

``opening_position`` (2026-12, owner decision 72) alone is ``deal.safe``. It
is a new rule, not an extraction, and it raises nothing over what a position
row can state: any float, any size ib_async's decoder delivers (a finite
``Decimal``, or nothing). A hand-built size that ``float()`` cannot convert
is a contract error there; no order path gets that far with one, because the
exit classifier's reader is asked first on both and raises the conversion's
own error.
"""

import functools
import math

from typing import Any, Optional, Sequence, Tuple

import deal

from trader.trading.order_math import order_notional


def _usable_price(value: Any) -> Optional[float]:
    """``value`` as a price - a finite number strictly above zero - or None.

    Everything that is not one is "no price": ``None`` (ib_async 3's unset),
    NaN (MMR's unset ticker field), IB's ``-1`` / ``0`` for "no quote",
    infinity, text.
    """
    try:
        price = float(value)
    except (TypeError, ValueError):
        return None
    return price if math.isfinite(price) and price > 0 else None


# ---------------------------------------------------------------------------
# The value of an opening order, for the concentration check
# ---------------------------------------------------------------------------

def _limit_bound(order_type: str, limit_price: Any) -> Optional[float]:
    """The order's own limit as a number, when its order type carries one.

    A MARKET order has none, whatever ``limit_price`` rides along in its spec.
    """
    if order_type != 'MARKET' and limit_price:
        try:
            return float(limit_price)
        except (TypeError, ValueError):
            return None
    return None


def opening_needs_live_price(action: str, order_type: str, limit_price: Any) -> bool:
    """Does valuing this opening order need a live price?

    Everything does except a BUY with a limit, whose limit bounds what it can
    cost. The caller asks this BEFORE requesting a snapshot, so a BUY limit is
    valued without one: no wait of seconds under the account order lock, and
    dark market data does not stop it.
    """
    return not (_limit_bound(order_type, limit_price) is not None and action == 'BUY')


def _opening_not_below_what_it_can_fill_at(
    action: str, order_type: str, limit_price: Any, live_price: Any,
    quantity: float, multiplier: float, result: Tuple[float, bool],
) -> bool:
    """Contract clause: an evaluable opening value is never below quantity x
    the price the order can fill at x the multiplier - its limit for a BUY
    limit, the live price for everything else. Silent about inputs it cannot
    express (a multiplier that is not a non-negative number, a value that is
    not a number: the caller's currency conversion refuses those).

    Also silent when the live price or the multiplier is a number whose
    arithmetic is not Python's own (a numpy 32-bit float, a fixed-width
    integer, an exact rational). The function multiplies by those two as they
    are handed in and this clause restates the bound in doubles, so for such
    a number they are two different calculations and can differ in the last
    place. The order path hands in floats (``_marketable_price`` and
    ``TradeExecutioner._multiplier`` both return one)."""
    try:
        value, evaluable = result
        if not evaluable or math.isnan(value):
            return True
        if not (isinstance(multiplier, (int, float))
                and (live_price is None or isinstance(live_price, (int, float)))):
            return True
        size, scale = abs(float(quantity)), float(multiplier)
        if not (math.isfinite(size) and math.isfinite(scale) and scale >= 0):
            return True
        if _is_a_buy_limit(action, order_type, limit_price):
            limit = _usable_price(limit_price)
            return limit is None or value >= size * limit * scale
        live = _usable_price(live_price)
        return live is None or value >= size * live * scale
    except (TypeError, ValueError, OverflowError):
        return True


def _is_a_buy_limit(action: str, order_type: str, limit_price: Any) -> bool:
    """The contracts' own statement of "a BUY whose limit bounds its cost",
    written out here rather than taken from the helpers the function uses, so
    that a change to those cannot move the contract with it."""
    return action == 'BUY' and order_type != 'MARKET' and bool(limit_price)


@deal.ensure(
    lambda _: _.result[1] or _.result[0] == 0.0,
    message='a non-evaluable opening value must be reported as 0.0, never guessed')
@deal.ensure(
    lambda _: (_.live_price is not None or not _.result[1]
               or _is_a_buy_limit(_.action, _.order_type, _.limit_price)),
    message='an order that can fill above its limit was valued without a live price')
@deal.ensure(
    lambda _: _opening_not_below_what_it_can_fill_at(
        _.action, _.order_type, _.limit_price, _.live_price, _.quantity, _.multiplier, _.result),
    message='an opening order was valued below what it can fill at')
def opening_valuation(
    action: str, order_type: str, limit_price: Optional[float], live_price: Optional[float],
    quantity: float, multiplier: float,
) -> Tuple[float, bool]:
    """The value of an OPENING order in the instrument's currency, as
    ``(value, evaluable)``, for the concentration check.

    * A BUY limit fills at or BELOW its price: the limit bounds it, and it is
      valued at ``quantity x limit x multiplier`` wherever the market is.
    * Anything else - a MARKET order, a SELL that opens a short - can fill at
      or ABOVE the live price. A sell limit is a floor and says nothing about
      the size of the position (``SELL 400 --limit 1`` on a $50 stock was
      valued at $400 and filled as a $20,000 short), so it is valued at
      ``max(live, limit)``; with no live price it is NOT evaluable and the
      open is refused.

    ``live_price`` is the live marketable price or ``None``; it is not looked
    at for a BUY limit (``opening_needs_live_price``).

    The value is the raw product: a multiplier that is NaN (a derivative whose
    multiplier is unknown), zero or negative comes back as it multiplies out,
    flagged evaluable. The caller converts it to the base currency with
    ``Trader.convert_notional``, which refuses a value that is not a
    non-negative number; that step is what makes such an order unevaluable.
    """
    limit_value = _limit_bound(order_type, limit_price)
    if limit_value is not None and action == 'BUY':
        # A buy limit fills at or BELOW its price: the limit bounds it.
        return (abs(float(quantity) * limit_value) * multiplier, True)
    if live_price is not None:
        price = max(live_price, limit_value) if limit_value is not None else live_price
        return (abs(float(quantity)) * price * multiplier, True)
    return (0.0, False)


# ---------------------------------------------------------------------------
# The same value on the DIRECT path (`mmr buy` / `mmr sell`)
# ---------------------------------------------------------------------------

def _first_usable_price(*candidates: Any) -> Optional[float]:
    """The first of ``candidates`` that is a price, or None when none is."""
    for candidate in candidates:
        price = _usable_price(candidate)
        if price is not None:
            return price
    return None


def _direct_not_below_the_rule(
    action: str, order_type: str, built_limit: Any, marketable: Any, last: Any, close: Any,
    quantity: float, multiplier: float, result: Tuple[float, bool],
) -> bool:
    """Contract clause: an evaluable direct value is never below what
    ``opening_valuation`` gives the order that was built on the same quote -
    and is not evaluable at all where that rule is not.

    The live price is walked here, on its own: the side the order trades
    against, then the last trade, then the close (the candidates of
    ``Trader._marketable_price``), so that a change to the walk the function
    uses cannot move this clause with it. Silent about inputs the rule itself
    cannot take (it raises the same error in the function, which then has no
    result to judge)."""
    try:
        value, evaluable = result
        if not evaluable:
            return True
        live = _usable_price(marketable)
        if live is None:
            live = _usable_price(last)
        if live is None:
            live = _usable_price(close)
        rule, rule_evaluable = opening_valuation(
            action, order_type, built_limit, live, quantity, multiplier)
        # NaN on either side compares False: a rule value that is not a number
        # is not a value the direct path may call evaluable.
        return bool(rule_evaluable and value >= rule)
    except (TypeError, ValueError, OverflowError):
        return True


def _direct_not_below_today(
    limit_price: Any, marketable: Any, quantity: float, multiplier: float,
    result: Tuple[float, bool],
) -> bool:
    """Contract clause: an evaluable direct value is never below the figure
    this path handed the gate before 2026-12 - quantity x (the caller's limit
    if it is a price, else the side the order trades against) x multiplier -
    and is not evaluable where that figure does not exist. This is what makes
    the function permit nothing the direct path refused."""
    try:
        value, evaluable = result
        if not evaluable:
            return True
        price = _usable_price(limit_price)
        if price is None:
            price = _usable_price(marketable)
        if price is None:
            return False
        return bool(value >= abs(float(quantity)) * price * multiplier)
    except (TypeError, ValueError, OverflowError):
        return True


@deal.ensure(
    lambda _: (math.isfinite(_.result[0]) if _.result[1] else _.result[0] == 0.0),
    message='an evaluable direct value is a finite number; a non-evaluable one is 0.0, never a guess')
@deal.ensure(
    lambda _: _direct_not_below_the_rule(
        _.action, _.order_type, _.built_limit, _.marketable, _.last, _.close,
        _.quantity, _.multiplier, _.result),
    message='the direct path valued an opening order below the documented rule, '
            'or valued one the rule cannot value')
@deal.ensure(
    lambda _: _direct_not_below_today(
        _.limit_price, _.marketable, _.quantity, _.multiplier, _.result),
    message='the direct path valued an opening order below the figure it used before, '
            'or valued one it could not value before')
def direct_opening_valuation(
    action: str, order_type: str, limit_price: Optional[float], built_limit: Optional[float],
    marketable: Optional[float], last: Optional[float], close: Optional[float],
    quantity: float, multiplier: float,
) -> Tuple[float, bool]:
    """The value the DIRECT order path hands the concentration check for an
    order with an opening part, in the instrument's currency, as
    ``(value, evaluable)``: the LARGER of two figures, and evaluable only when
    both are and both are finite.

    * ``today``: what this path computed inline until 2026-12 -
      ``quantity x (limit_price if it is a price, else marketable) x
      multiplier``, the limit first whatever the order's type or side.
      ``limit_price`` is the limit the CALLER named.
    * ``rule``: ``opening_valuation`` - the expressive path's rule - for the
      order that was BUILT: its type, ``built_limit`` (the limit on that
      order; with ``debug`` a SELL limit is built ten per cent above the
      caller's), and as live price the first of ``marketable`` (the ask for a
      BUY, the bid for a SELL), ``last``, ``close`` that is a price.

    WHY THE LARGER. Valued at ``today`` alone, a short opened with
    ``--limit 0.01`` on a 10.00 stock was a one-cent-a-share position, and a
    MARKET order with a low limit riding along was valued at that limit
    (BUG-01): the cap held on the path with a review step and not on the one
    a human types into. ``max(today, rule)`` is the least strict value that is
    never below either figure. Every order it newly refuses is one the
    documented rule refuses; it places nothing this path refused before.

    WHAT IS LEFT, and why this is a function of its own. Where ``today`` is
    the stricter figure the direct path stays stricter than the expressive
    one: a MARKET order carrying a limit ABOVE the market is still valued at
    that limit, and a plain MARKET order whose side of the book is unset is
    still not evaluable although a last trade or a close could value it.
    Valuing those as the expressive path does would PLACE orders that are
    refused today, which is the owner's decision (what a contradictory
    ``--market --limit`` pair means, and what a quote is). When that is
    decided this function goes and its caller asks ``opening_valuation``.

    As in ``opening_valuation`` the products are raw: a multiplier that is NaN
    (a derivative whose multiplier is unknown) makes both figures NaN, which
    is not finite, so such an order is not evaluable here either.
    """
    today_price = _usable_price(limit_price)
    if today_price is None:
        today_price = _usable_price(marketable)
    if today_price is None:
        return (0.0, False)
    today = abs(float(quantity)) * today_price * multiplier
    rule, evaluable = opening_valuation(
        action, order_type, built_limit, _first_usable_price(marketable, last, close),
        quantity, multiplier)
    if not evaluable or not (math.isfinite(today) and math.isfinite(rule)):
        return (0.0, False)
    return (max(today, rule), True)


# ---------------------------------------------------------------------------
# The approver tier's notional
# ---------------------------------------------------------------------------

def _marketable_side(bid: Any, ask: Any, action: str) -> Any:
    """What the order trades against: a BUY pays the ask, anything else
    receives the bid. Used by the contract clauses only - the function selects
    the side itself (in ``tier_live_price``), so the two are independent
    statements of one rule."""
    return ask if str(action).strip().upper() == 'BUY' else bid


def _tier_used_a_live_price(
    bid: Any, ask: Any, last: Any, close: Any, action: str, result: Tuple[float, bool],
) -> bool:
    """Contract clause: an evaluable tier notional rests on a live price.

    A field that cannot be coerced at all (an integer too large for a double)
    is not a price, and is not an error HERE: the function's walk is lazy and,
    with ``anchor='last'``, may have stopped at the last trade without ever
    looking at the side this clause tries first. Letting the coercion raise
    out of the clause was a new exception where the function - and the inline
    code before it - returned a number."""
    if not result[1]:
        return True
    for candidate in (_marketable_side(bid, ask, action), last, close):
        try:
            if _usable_price(candidate) is not None:
                return True
        except Exception:
            continue
    return False


def _tier_not_below_the_market(
    bid: Any, ask: Any, action: str, quantity: float, multiplier: float, anchor: str,
    result: Tuple[float, bool],
) -> bool:
    """Contract clause: at the default anchor, an evaluable notional is never
    below quantity x the live marketable price x the multiplier - a client
    limit can push it up and never down. Silent when that side has no price
    (the last trade or the close stands in) and for the ``last`` anchor."""
    try:
        if not result[1] or anchor == 'last':
            return True
        side = _usable_price(_marketable_side(bid, ask, action))
        if side is None:
            return True
        return result[0] >= abs(float(quantity)) * side * float(multiplier)
    except (TypeError, ValueError, OverflowError):
        return True


def tier_live_price(
    bid: Any, ask: Any, last: Any, close: Any, action: str, anchor: str = 'marketable',
) -> Optional[float]:
    """The live price the tier anchors an order on, or ``None`` when the quote
    has none: the side the order trades against (the ask for a BUY, the bid
    for anything else), then the last trade, then the close - the first that
    is a price. ``anchor='last'`` tries the last trade first.

    The walk is lazy, as it was inline: a field after the first usable one is
    never looked at, and a field BEFORE it that cannot be coerced at all (an
    integer too large for a double) raises out of here. That is why this is a
    function of its own. ``Trader._tier_notional`` walks the quote with it
    once inside the guard around its snapshot read, so that such a quote is
    "no live price" and is logged, exactly as when the loop stood there;
    ``tier_valuation`` is then handed a quote that it can walk without
    failing.
    """
    act = str(action).strip().upper()
    marketable = ask if act == 'BUY' else bid
    candidates = (last, marketable) if anchor == 'last' else (marketable, last)
    for candidate in (*candidates, close):
        price = _usable_price(candidate)
        if price is not None:
            return price
    return None


@deal.ensure(
    lambda _: _.result[0] >= 0.0 and (_.result[1] or _.result[0] == 0.0),
    message='a tier notional is never negative, and a non-evaluable one is 0.0, never a guess')
@deal.ensure(
    lambda _: _tier_used_a_live_price(_.bid, _.ask, _.last, _.close, _.action, _.result),
    message='the tier valued an order with no live price: a bare client limit was trusted')
@deal.ensure(
    lambda _: _tier_not_below_the_market(
        _.bid, _.ask, _.action, _.quantity, _.multiplier, _.anchor, _.result),
    message='the tier valued an order below the live marketable price')
def tier_valuation(
    bid: Optional[float], ask: Optional[float], last: Optional[float], close: Optional[float],
    action: str, order_type: str, limit_price: Optional[float],
    quantity: float, multiplier: float,
    anchor: str = 'marketable', limit_pushes_up: bool = True,
) -> Tuple[float, bool]:
    """The NON-FORGEABLE notional of an order, in the instrument's currency,
    as ``(notional, evaluable)``.

    The price is anchored on the LIVE quote: the marketable side (ask for a
    BUY, bid for a SELL), then the last trade, then the close - the first that
    is a price. A client limit is considered only for a non-MARKET order and
    only when it is a price; the valuation is ``max(live, limit)``, so a
    proposer can push it UP and never DOWN. With no live price the notional is
    NOT evaluable (``(0.0, False)``) whatever limit came with the order: a
    bare client limit is never trusted.

    ``anchor='last'`` tries the last trade before the marketable side, and
    ``limit_pushes_up=False`` ignores the client limit. That is how
    ``sdk.approve`` sizes an amount-budgeted proposal, so the budget match
    re-derives the same figure instead of a systematically higher one.

    The arithmetic is ``order_notional``: a quantity that is not a positive
    number, or a multiplier that is not one (a derivative whose multiplier is
    unknown arrives as NaN), is not evaluable either.
    """
    snapshot_price = tier_live_price(bid, ask, last, close, action, anchor)

    limit_val: Optional[float] = None
    if limit_pushes_up and str(order_type).strip().upper() != 'MARKET':
        limit_val = _usable_price(limit_price)

    if snapshot_price is None:
        # NOT evaluable - never trust a bare client limit downward.
        return (0.0, False)
    price = max(snapshot_price, limit_val) if limit_val is not None else snapshot_price
    notional, evaluable = order_notional((price,), quantity, multiplier)
    return (notional, evaluable)


# ---------------------------------------------------------------------------
# The position an opening order is valued against
# ---------------------------------------------------------------------------

def _added_in_order(sizes: Sequence[Any]) -> float:
    """Contract clause's own statement of "the sizes, added as the exit
    classifier adds them": from 0.0, left to right, each one as
    ``float(size or 0.0)`` (``Trader._signed_position``).

    A fold and not ``sum()``: since Python 3.12 ``sum()`` compensates for
    rounding, which is another arithmetic (1e16, 1.0, -1e16 is 0.0 added in
    order and 1.0 summed), and the two readers of one position must not differ
    in the last place."""
    return functools.reduce(lambda total, size: total + float(size or 0.0), sizes, 0.0)


def _same_number(a: float, b: float) -> bool:
    """Equal, where a number that is not one (NaN) equals itself: a row whose
    size is NaN is read as NaN by both readers, and that is agreement."""
    return a == b or (a != a and b != b)


@deal.safe
@deal.ensure(
    lambda _: (_.result is None) == any(size is None for size in _.sizes),
    message='the position an opening is valued against is unknown exactly when one of its rows states no size')
@deal.ensure(
    lambda _: (_.result is None or any(size is None for size in _.sizes)
               or _same_number(_.result, _added_in_order(_.sizes))),
    message='a position whose every row states a size is those sizes added as the exit classifier adds them')
def opening_position(sizes: Sequence[Optional[float]]) -> Optional[float]:
    """The signed position an OPENING order is valued against, from the sizes
    of the position rows of its instrument - or ``None``: unknown.

    ``sizes`` holds the ``position`` of every row the position read lists for
    the instrument in the pinned account, as the row states it (ib_async hands
    a ``Decimal``; ``None`` is a row with NO size - the last position message
    for the instrument carried none).

    * A row with no size makes the position UNKNOWN (owner decision 72,
      2026-12-13: "a row with no size is unknown for opens"). The exit
      classifier's reader counts such a row as 0.0, which is right for what
      it decides - no order becomes an exit by it - and wrong for a
      valuation: an add to a holding of unknown size was judged for
      concentration as if nothing were held (BUG-155: with 1,000 shares
      held, a BUY of 100 worth 1,000 was judged on 11,000 when the row
      stated its size and on 1,000 when it did not). Unknown is ``None``,
      which ``aggregate_exposure`` turns into NaN and the gate refuses as
      unevaluable - what a position read that FAILS already gives.
    * Otherwise the answer is the classifier's own figure: the sizes added
      from 0.0 in the order given, each as ``float(size or 0.0)``. A size
      that is NaN, an infinity or IBKR's unset sentinel is therefore read
      here exactly as the classifier reads it (the sentinel as a number:
      that row stays as it is by the same decision), and no rows at all are
      a position of 0.0 - flat.

    Opening side only. Nothing that classifies an order, sizes a reduction or
    coordinates one reads this; ``Trader.aggregate_position_value`` does, and
    it is called for an order - or the half of one - that the server has
    already classified as opening exposure.
    """
    if any(size is None for size in sizes):
        return None
    total = 0.0
    for size in sizes:
        total += float(size or 0.0)
    return total


# ---------------------------------------------------------------------------
# The exposure an opening order leaves
# ---------------------------------------------------------------------------

def exposure_readable(held: Optional[float], quantity: float) -> bool:
    """Can the exposure an order leaves be computed at all?

    Not when the position could not be read (``None``), is not a number, or
    the order has no positive size. The caller asks this BEFORE it reads the
    working-order book, so an unreadable position is reported as such and the
    book is not consulted for a number that cannot be produced anyway.
    """
    return not (held is None or not math.isfinite(held) or quantity <= 0)


def _never_below_the_order_itself(
    held: Optional[float], action: str, quantity: float, pending: float,
    order_value: float, result: float,
) -> bool:
    """Contract clause: an order that ADDS to the position is never judged on
    fewer shares than its own. Silent about inputs it cannot express - which
    includes any number whose arithmetic is not Python's own (a numpy 32-bit
    float, a fixed-width integer, an exact rational): the function computes
    with its arguments as they are handed in, this clause restates the floor
    in doubles, and for such a number the two can differ in the last place.
    The order path hands in floats."""
    try:
        if held is None or not all(isinstance(x, (int, float))
                                   for x in (held, quantity, pending, order_value)):
            return True
        if not all(math.isfinite(x) for x in (held, quantity, pending, order_value)):
            return True
        if quantity <= 0 or pending < 0 or order_value < 0:
            return True
        buying = str(action).upper() == 'BUY'
        if not ((buying and held >= 0) or (not buying and held <= 0)):
            return True                     # the order reduces: no claim
        # NaN (an infinite share count times a zero price) is not a pass: the
        # gate refuses a non-finite exposure.
        return math.isnan(result) or result >= quantity * (order_value / quantity)
    except (TypeError, ValueError, OverflowError, ZeroDivisionError):
        return True


@deal.ensure(
    lambda _: ((_.held is not None and math.isfinite(_.held) and _.quantity > 0)
               or math.isnan(_.result)),
    message='an unreadable position or a non-positive order size must give NaN, '
            'never a number the gate could pass')
@deal.ensure(
    lambda _: _never_below_the_order_itself(
        _.held, _.action, _.quantity, _.pending, _.order_value, _.result),
    message='an order that adds to the position was judged on fewer shares than its own')
def aggregate_exposure(
    held: Optional[float], action: str, quantity: float, pending: float, order_value: float,
) -> float:
    """The value of the position an opening order LEAVES, for the cap.

    ``held`` is the signed position already at the broker (``None`` =
    unreadable), ``pending`` the same-side opening quantity already working,
    ``order_value`` the value of this order's ``quantity`` shares. The result
    is ``|held +/- (quantity + pending)|`` shares at this order's per-share
    value: a BUY adds, anything else subtracts.

    NaN - which the gate refuses as unevaluable - when the position is
    unreadable or not a number, or the order has no positive size. Unreadable
    is not flat: read as zero, an add to a full position would be judged on
    the add alone.
    """
    if held is None or not exposure_readable(held, quantity):
        return float('nan')
    sign = 1 if str(action).upper() == 'BUY' else -1
    return abs(held + sign * (quantity + pending)) * (order_value / quantity)


# ---------------------------------------------------------------------------
# The opening part of a position-crossing order
# ---------------------------------------------------------------------------

def _the_part_from_flat(quantity: float, order_value: float) -> float:
    """What ``quantity`` shares worth ``order_value`` leave from a flat
    position with nothing else working: ``aggregate_exposure``'s own figure
    for that state, so that the floor below and an order for the same shares
    placed from flat are judged on the same number to the last place. NaN
    when the part has no positive size or no value that is a number."""
    return aggregate_exposure(0.0, 'BUY', quantity, 0.0, order_value)


@deal.safe
@deal.ensure(
    lambda _: not math.isnan(_.counted) or math.isnan(_.result),
    message='a figure that is not a number was replaced by one the gate could pass')
@deal.ensure(
    lambda _: math.isnan(_.result) or _.result >= _.counted,
    message='the floor lowered the figure the gate was handed before it')
@deal.ensure(
    lambda _: math.isnan(_.result) or _.result >= _the_part_from_flat(_.quantity, _.order_value),
    message='the opening part of a position-crossing order was judged on less than itself')
@deal.ensure(
    lambda _: (math.isnan(_.result) or _.result == _.counted
               or _.result == _the_part_from_flat(_.quantity, _.order_value)),
    message='the figure is the one counted or the part itself, never a third')
def opening_part_exposure(counted: float, quantity: float, order_value: float) -> float:
    """The figure the position cap is asked about for the OPENING PART of a
    position-crossing order: ``counted``, and never less than the part itself.

    ``counted`` is what ``aggregate_exposure`` makes of the position read and
    the working orders on the part's side; ``quantity`` and ``order_value``
    are the part's own shares and their value.

    Why the part needs a floor and no other order does. An order larger than
    the position it closes is sent as two: the closing part first, then this
    one, which the server gates as new exposure. ``counted`` nets the part
    against the position as it is READ at that moment, and IB reports an
    execution before the position it makes (0.38 s on 2026-12-09). When the
    closing part has filled and the read still shows the holding, the part
    is netted against shares that are gone: 100 read, the closing 100 filled,
    SELL 150 to open - ``|100 - 150| = 50`` shares, 499.00 for a short worth
    1,497, placed under a cap of 500 (BUG-426). The same part is refused
    while the closing part is still working, once the read has caught up,
    and as an order of its own from flat. What the closing part leaves is
    not known here; that the part's own shares are new exposure is - the
    server split them off as exactly that.

    The LARGER of the two, so nothing an order was refused on before is
    lowered: a part that is netted to more than itself (a read that still
    shows far more than the part, working orders that reach past the
    holding) is judged on that, as it was. Not a number - an unreadable
    position, a part with no size or no value - stays not a number, which
    the gate refuses.
    """
    alone = _the_part_from_flat(quantity, order_value)
    if math.isnan(counted) or math.isnan(alone):
        return float('nan')
    return max(counted, alone)
