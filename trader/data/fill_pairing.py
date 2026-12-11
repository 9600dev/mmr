"""The arithmetic of the per-strategy PnL ledger: which fill rows count, and how
the BUY and SELL fills of one (strategy, instrument) become closed trades and
an open lot.

``mmr strategies pnl`` is the live-versus-backtest ledger. It is read by people
deciding whether a strategy earns what its backtest said, so a wrong number
here is believed. Nothing on the order path reads it.

Everything in this module is pure: no I/O, no clock, no state between calls.
``EventStore.realized_pnl_by_strategy`` reads the rows and hands them over.

WHAT THE CONTRACTS SAY
    The books balance. For every (strategy, instrument):

      * shares - every share bought is in exactly one closed trade or in the
        open lot, and no trade closes a share that was not sold;
      * money  - what the trades realised, less the cost still sitting in the
        open lot, is what the exits brought in less what the entries cost;
        and when every share sold was matched, what the exits brought in is
        the proceeds of the SELL rows.

    Together they are the identity

        realized + open x (mark - basis)  ==  proceeds + mark x open - cost

    for any mark: no share and no dollar appears or disappears between the
    fills and the report. It is checked on every call (``_books_balance``),
    and each arithmetic step carries the piece of it that makes the whole hold
    by induction: adding to a lot adds exactly the shares bought and their
    cost (``extended_lot``); closing against a lot closes every share the
    fill sold, up to the lot, leaves the lot exactly the rest, and realises
    the proceeds less the cost removed (``closed_against_lot``); and merging
    the partial fills of one exit keeps its shares, its notional and its PnL
    (``merged_exit``, ``summed_pnl``).

    How the broker sliced a fill into partial fills changes nothing. The
    right-hand side of the identity is made of totals, so the left-hand side
    is the same however the fills were cut; how it divides between realized
    and still-open is pinned where it is decided, at the two lot steps, each
    of which says that a fill delivered in two halves leaves the lot and the
    PnL one fill leaves.

    A price without evidence is never a number: an unknown entry or exit price
    makes the figures that depend on it ``None`` and never moves a quantity,
    and a book whose prices are all known has no unknown figure.

WHAT THEY DO NOT SAY
    Floats round, and a lot with at most ``FLAT_SHARES`` left is flat, so the
    share and money statements hold to a stated tolerance, and only for
    numbers of the size a ledger holds (``_BOOK_MIN`` .. ``_BOOK_MAX``).
    Outside that range - a quantity of 1e300, a price next to the float
    maximum - the functions answer as they always did and the contracts are
    silent.

    Shares sold beyond the attributed lot are capped and not counted, and a
    row that is not a fill (no side, a non-positive quantity) is skipped
    without a count. Both are today's behaviour; they are written here so that
    nobody reads the contracts as covering them. In a book with such a sell
    the SELL rows no longer say what the exits must add up to, so there the
    exits are held to the PnL and the cost only.

    To the books, shares sold and not closed are always such shares. A sell
    that closed fewer shares than it sold while the lot still held some
    therefore balances: no share and no dollar is missing, the shares it did
    not close look sold beyond the lot. That a fill closes every share it
    can is the statement of the step (``closed_against_lot``), not of the
    books.

    The books are drawn up with the same two row readers the pairing uses
    (``fill_quantity_or_none``, ``fill_price_or_none``). What a reader may
    answer is stated by the reader's own contract, not by the books.

    The count of unmatched sells is held to a range only: it is not negative
    and there are not more of them than SELL rows. Inside that range a wrong
    count passes - zero, for a ledger of nothing but sells with no lot -
    because saying which SELL rows found no lot means replaying the pairing.
    That each such row is counted, once, is held by the spec
    (tests/invariants/test_fill_pairing.py), not here.

    The books are totals per (strategy, instrument). A report can add up and
    still be divided wrongly. None of these is constrained by the books; each
    is held by the spec and by tests/test_fill_pairing_contracts.py:

      * which SELL rows are merged into one closed trade, and so the number
        of trades and each trade's ``fills`` (a BUY ends an exit's merge; rows
        with no order key are never merged; the rest of an order that arrives
        after the lot is flat closed no share and is no fill of the trade);
      * the entry price shown on a trade;
      * the instant a trade is stamped with (``closed_at``: the last fill
        that closed a share of it), which decides the day its PnL is reported
        under.

    What a clean CrossHair run says differs from function to function. It
    was measured by seeding one defect at a time and running the gate's
    command at the gate's budget (20 s per condition): 37 defects in the two
    row readers and the four steps, each of which makes the function's own
    contract fail on an ordinary call. scripts/crosshair_check.py lists them.

      * The row readers and ``summed_pnl``: all ten found.
      * ``extended_lot``: seven of eight found - through the shares, through
        the unknown price and through the cost, down to a basis one part in
        a million too high. Not found: a basis that is the higher of the two
        prices (found at 60 s).
      * ``merged_exit``: six of seven found, in the same three ways. Not
        found, at 60 s either: an exit priced at its larger partial fill.
      * ``closed_against_lot``: every defect in the SHARES found (no cap,
        half of a partial sell closed, the lot left as it was), a flipped
        sign, and an unknown price given a PnL of zero. No defect in the
        AMOUNT found, of five, at 20 s or at 60 s: one and a half times the
        PnL, half of it, the PnL of the whole oversized fill, zero, one part
        in a million too high. A cent a share skimmed off was found, but
        through the sign of a sale at the basis, at prices of zero - not
        through the statement that the PnL is the proceeds less the cost.

    So a clean run on ``closed_against_lot`` holds the shares and the sign of
    realized PnL and says nothing about how much is realised. The amount is
    held by the contract when it runs, by the spec and by the mutation score.

    CrossHair barely enters the loop in ``_paired``, which runs over a
    symbolic list of rows: of six defects seeded there it found one at the
    gate's budget (unmatched sells counted twice) and reported the function
    clean for the other five - among them a new lot holding twice the shares
    bought, which a single BUY row turns into a contract error at runtime.
    For the loop the evidence is the check that runs on every call and the
    Hypothesis properties; a clean CrossHair run on ``_paired`` is not.

WHAT THEY COST
    The contracts run on every call: about 13 microseconds per fill row
    against half a microsecond without them (a 20,000-row ledger pairs in
    roughly 260 ms instead of 9 ms). That is nothing for a report a person
    reads and too much for anything computed per tick or per order: this
    module does not belong on a hot path.

    Nor in a process that places orders. ``deal`` has one switch for the whole
    process, and turns it off while any contract is being evaluated: for as
    long as the books of a ledger are checked, the contracts of every other
    function - in every thread - do not run. In the CLI, where this is
    called, there is nothing else to switch off.

    The contract of ``fill_price_or_none`` reads the price a second time
    (``float(price)``). A value whose ``__float__`` answers differently on
    each call is refused where the uncontracted reader answered. Nothing the
    event store hands over is such a value (a DuckDB DOUBLE, a float, None).
"""
from __future__ import annotations

import math
import sys
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

import deal

# What a stored fill row can hold in its quantity and price columns: a number,
# text, a boolean (never a quantity or a price), or nothing.
RowNumber = Union[float, int, str, bool, None]

# (strategy, conid, action, quantity, price, timestamp, order_key), as the event
# store hands a fill row over: the price has already been through
# ``fill_price_or_none``. Callers may leave the order key off; the timestamp is
# carried, never compared.
FillRow = Tuple[str, Optional[int], Optional[str], Optional[float], Optional[float], Any, Optional[str]]

Lot = Tuple[float, Optional[float]]                               # shares, basis
Closing = Tuple[float, Optional[float], float]                    # shares closed, PnL, shares left
Exit = Tuple[float, Optional[float]]                              # shares, exit price
Pairing = Tuple[List[Dict[str, Any]], List[Dict[str, Any]], int]  # closed trades, open lots, unmatched sells

# A lot with at most this many shares left is flat.
FLAT_SHARES = 1e-9

# The range of quantities and prices over which the share and money statements
# are made, and their relative tolerance per fill. Six rounded operations lose
# at most 7e-16 of a product, so 1e-12 leaves three orders of magnitude of
# room and still refuses any error an accountant would call one.
_BOOK_MIN = 1e-9
_BOOK_MAX = 1e15
_REL = 1e-12


def _of_book_size(*values: float) -> bool:
    """Every value is a number of the size a ledger holds."""
    for value in values:
        if not _BOOK_MIN <= value <= _BOOK_MAX:
            return False
    return True


def _within(error: float, allowance: float) -> bool:
    """The error is no larger than its allowance. An exact answer is within
    any allowance, zero included; an error that is not a number is within
    none."""
    return abs(error) <= allowance


# ---------------------------------------------------------------------------
# Which rows are fills, and at what price
# ---------------------------------------------------------------------------

@deal.ensure(
    lambda _: _.result is None or 0.0 < _.result < sys.float_info.max,
    message='a fill price is positive, finite and below the unset sentinel, or it is unknown')
@deal.ensure(
    lambda _: _.result is None or (_.price_evaluable is True and not isinstance(_.price, bool)),
    message='a price marked unproven, or a boolean, is never a price')
@deal.ensure(
    lambda _: _.result is None or _.result == float(_.price),
    message='the price reported is the price given, never another number')
def fill_price_or_none(price: RowNumber, *, price_evaluable: bool = True) -> Optional[float]:
    """Return a proven positive fill price, excluding IB's unset sentinel.

    Legacy zero prices and replay fills with no price evidence remain
    unknown. Their quantities must still be matched by the ledger.
    """
    if price_evaluable is not True or isinstance(price, bool):
        return None
    try:
        # None is refused by float(), and that refusal is the answer.
        value = float(price)  # ty: ignore[invalid-argument-type]
    except (TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) and 0 < value < sys.float_info.max else None


@deal.ensure(
    lambda _: _.result is None or (math.isfinite(_.result) and _.result > 0.0),
    message='a fill quantity is positive and finite, or the row is not a fill')
@deal.ensure(
    lambda _: _.result is None or not isinstance(_.quantity, bool),
    message='a boolean is never a quantity')
def fill_quantity_or_none(quantity: RowNumber) -> Optional[float]:
    """The shares a fill row moved, or None when the row is not a fill.

    Zero, negative, non-finite, boolean and unreadable quantities move
    nothing. The pairing skips such a row, without a count.
    """
    try:
        qty = float(quantity or 0.0)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(qty) or qty <= 0 or isinstance(quantity, bool):
        return None
    return qty


def fill_order_key(metadata: Any, order_id: Any) -> Optional[str]:
    """The broker order an ORDER_FILLED row belongs to, or None if unknown.

    The order tracker derives fill rows as cumulative deltas per
    ``broker_identity``, so rows sharing one are by construction partial fills
    of one order. The numeric order id is the fallback for rows without it;
    IB has re-issued ids after a gateway recreate, which is why it is second.
    Zero is "not recorded", never an order.
    """
    identity = metadata.get('broker_identity') if isinstance(metadata, dict) else None
    if isinstance(identity, str) and identity:
        return f'broker:{identity}'
    if isinstance(order_id, int) and not isinstance(order_id, bool) and order_id > 0:
        return f'order:{order_id}'
    return None


# ---------------------------------------------------------------------------
# The steps. Each carries its piece of the accounting identity.
# ---------------------------------------------------------------------------

def _lot_keeps_its_cost(held_qty: float, held_px: Optional[float], qty: float,
                        px: Optional[float], result: Lot) -> bool:
    """The lot grew by exactly the shares bought and by exactly their cost."""
    new_qty, basis = result
    if new_qty != held_qty + qty:
        return False
    if held_px is None or px is None:
        return basis is None
    if basis is None:
        return False
    if not _of_book_size(held_qty, held_px, qty, px):
        return True
    cost = held_qty * held_px + qty * px
    return _within(basis * new_qty - cost, _REL * cost)


def _lot_is_the_same_bought_in_halves(held_qty: float, held_px: Optional[float], qty: float,
                                      px: Optional[float], result: Lot) -> bool:
    """Buying in two halves at one price leaves the lot one fill leaves."""
    new_qty, basis = result
    if held_px is None or px is None or basis is None:
        return True
    if not _of_book_size(held_qty, held_px, qty, px):
        return True
    half = qty / 2.0
    halved_qty, halved_basis = extended_lot(*extended_lot(held_qty, held_px, half, px), half, px)
    return (halved_basis is not None
            and _within(halved_qty - new_qty, _REL * new_qty)
            and _within(halved_basis - basis, _REL * basis))


@deal.safe
@deal.pre(lambda held_qty, held_px, qty, px: held_qty > 0 and 0 < qty < math.inf,
          message='a lot holds shares and a fill moves a finite number of them')
@deal.ensure(lambda _: _lot_is_the_same_bought_in_halves(_.held_qty, _.held_px, _.qty, _.px, _.result),
             message='a buy filled in two halves must leave the lot one fill leaves')
@deal.ensure(lambda _: _lot_keeps_its_cost(_.held_qty, _.held_px, _.qty, _.px, _.result),
             message='adding to a lot must add exactly the shares bought and their cost')
def extended_lot(held_qty: float, held_px: Optional[float], qty: float,
                 px: Optional[float]) -> Lot:
    """A lot of ``held_qty`` at basis ``held_px`` after buying ``qty`` at ``px``.

    The basis is volume-weighted. An unknown price on either side makes it
    unknown: a guessed basis would turn into a guessed PnL at the next exit.
    """
    new_qty = held_qty + qty
    basis = (held_qty / new_qty * held_px + qty / new_qty * px
             if held_px is not None and px is not None else None)
    return new_qty, basis


def _close_stays_within_the_lot(held_qty: float, held_px: Optional[float], qty: float,
                                px: Optional[float], result: Closing) -> bool:
    """The fill closes every share it sold, up to what the lot holds and no
    more, and the lot is left with exactly the rest; a sale above the basis
    never loses, one below it never gains, one at it does neither; PnL is the
    proceeds less the cost removed."""
    close_qty, pnl, remaining = result
    if close_qty != min(qty, held_qty) or remaining != held_qty - close_qty:
        return False
    if held_px is None or px is None:
        return pnl is None
    if pnl is not None:
        if not math.isfinite(pnl):
            return False
        if (px >= held_px and pnl < 0) or (px <= held_px and pnl > 0):
            return False
    if not _of_book_size(held_qty, held_px, qty, px):
        return True
    return (pnl is not None
            and _within(pnl + close_qty * held_px - close_qty * px, _REL * close_qty * (held_px + px)))


def _close_is_the_same_sold_in_halves(held_qty: float, held_px: Optional[float], qty: float,
                                      px: Optional[float], result: Closing) -> bool:
    """Selling in two halves at one price closes the shares, realises the PnL
    and leaves the lot one fill does."""
    close_qty, pnl, remaining = result
    if held_px is None or px is None or pnl is None:
        return True
    if not _of_book_size(held_qty, held_px, qty, px):
        return True
    half = qty / 2.0
    first_qty, first_pnl, left = closed_against_lot(held_qty, held_px, half, px)
    second_qty, second_pnl = 0.0, 0.0
    if left > 0:
        second_qty, second_pnl, left = closed_against_lot(left, held_px, half, px)
    return (first_pnl is not None and second_pnl is not None
            and _within(first_qty + second_qty - close_qty, _REL * close_qty)
            and _within(first_pnl + second_pnl - pnl, _REL * close_qty * (held_px + px))
            and _within(left - remaining, _REL * held_qty))


@deal.safe
@deal.pre(lambda held_qty, held_px, qty, px: held_qty > 0 and 0 < qty < math.inf,
          message='a lot holds shares and a fill moves a finite number of them')
@deal.ensure(lambda _: _close_is_the_same_sold_in_halves(_.held_qty, _.held_px, _.qty, _.px, _.result),
             message='a sell filled in two halves must close and realise what one fill does')
@deal.ensure(lambda _: _close_stays_within_the_lot(_.held_qty, _.held_px, _.qty, _.px, _.result),
             message='a close must stay within the lot and realise the proceeds less the cost removed')
def closed_against_lot(held_qty: float, held_px: Optional[float], qty: float,
                       px: Optional[float]) -> Closing:
    """Sell ``qty`` at ``px`` against a lot of ``held_qty`` at basis ``held_px``.

    Returns the shares closed (capped at the lot), the PnL realised and the
    shares left. An unknown price on either side, or a PnL that is not a
    finite number, is unknown - the shares are closed all the same.
    """
    close_qty = min(qty, held_qty)
    pnl = (px - held_px) * close_qty if px is not None and held_px is not None else None
    if pnl is not None and not math.isfinite(pnl):
        pnl = None
    return close_qty, pnl, held_qty - close_qty


def _exit_keeps_its_notional(trade_qty: float, trade_exit_px: Optional[float], close_qty: float,
                             px: Optional[float], result: Exit) -> bool:
    """One more partial fill adds exactly its shares and its notional to the
    exit; an unknown price on either side makes the exit price unknown."""
    merged_qty, exit_price = result
    if merged_qty != trade_qty + close_qty:
        return False
    if trade_exit_px is None or px is None:
        return exit_price is None
    if exit_price is None:
        return False
    if not _of_book_size(trade_qty, trade_exit_px, close_qty, px):
        return True
    notional = trade_exit_px * trade_qty + px * close_qty
    return _within(exit_price * merged_qty - notional, _REL * notional)


@deal.safe
@deal.pre(lambda trade_qty, trade_exit_px, close_qty, px: trade_qty > 0 and 0 < close_qty < math.inf,
          message='an exit has closed shares and a partial fill closes a finite number of them')
@deal.ensure(lambda _: _exit_keeps_its_notional(_.trade_qty, _.trade_exit_px, _.close_qty, _.px, _.result),
             message='merging a partial fill must add exactly its shares and its notional')
def merged_exit(trade_qty: float, trade_exit_px: Optional[float], close_qty: float,
                px: Optional[float]) -> Exit:
    """An exit of ``trade_qty`` shares at ``trade_exit_px`` after one more
    partial fill of its order, ``close_qty`` at ``px``.

    The exit price is volume-weighted. If any partial is unpriced the exit
    price is unknown.
    """
    merged_qty = trade_qty + close_qty
    exit_price = ((trade_exit_px * trade_qty + px * close_qty) / merged_qty
                  if trade_exit_px is not None and px is not None else None)
    return merged_qty, exit_price


def _pnl_is_summed_or_unknown(trade_pnl: Optional[float], pnl: Optional[float],
                              result: Optional[float]) -> bool:
    """The PnL of an exit is the sum of the PnL of its partial fills, and
    unknown exactly when the PnL of one of them is."""
    if trade_pnl is None or pnl is None:
        return result is None
    return result == trade_pnl + pnl


@deal.safe
@deal.pre(lambda trade_pnl, pnl: trade_pnl is None or trade_pnl == trade_pnl,
          message='the PnL of an exit is a number or it is unknown')
@deal.pre(lambda trade_pnl, pnl: pnl is None or math.isfinite(pnl),
          message='the PnL of a partial fill is finite or it is unknown')
@deal.ensure(lambda _: _pnl_is_summed_or_unknown(_.trade_pnl, _.pnl, _.result),
             message='merging a partial fill must add exactly its PnL, or leave the PnL unknown')
def summed_pnl(trade_pnl: Optional[float], pnl: Optional[float]) -> Optional[float]:
    """The PnL of an exit after one more partial fill; unknown as soon as the
    PnL of one partial is."""
    return trade_pnl + pnl if trade_pnl is not None and pnl is not None else None


# ---------------------------------------------------------------------------
# The books
# ---------------------------------------------------------------------------

class _Book:
    """What the fill rows and the report each say about one (strategy, conid)."""
    __slots__ = ('fills', 'sells', 'sized', 'priced', 'bought', 'cost', 'buy_px', 'sold',
                 'proceeds', 'sell_px', 'closed', 'realized', 'exits', 'open', 'basis')

    def __init__(self) -> None:
        # From the fill rows.
        self.fills = 0                             # rows that are fills
        self.sells = 0                             # of which SELL
        self.sized = True                          # every quantity is of book size
        self.priced = True                         # every price is known and of book size
        self.bought = 0.0
        self.cost = 0.0                            # of the BUY rows
        self.buy_px = 0.0                          # the highest BUY price
        self.sold = 0.0
        self.proceeds = 0.0                        # of the SELL rows
        self.sell_px = 0.0                         # the highest SELL price
        # From the report.
        self.closed = 0.0                          # shares in closed trades
        self.realized: Optional[float] = 0.0       # None: a trade without PnL
        self.exits: Optional[float] = 0.0          # None: a trade without an exit price
        self.open = 0.0                            # shares in the open lot
        self.basis: Optional[float] = 0.0          # None: an open lot without a basis


def _books(rows: Sequence[FillRow], result: Pairing) -> Optional[Dict[Any, _Book]]:
    """Both sides of every book - or None when the report cannot be one: a
    trade or a lot in something nothing was bought in, a trade without shares,
    two lots for one instrument, more unmatched sells than SELL rows."""
    closed, open_lots, unmatched_sells = result
    books: Dict[Any, _Book] = {}
    sells = 0
    for row in rows:
        qty = fill_quantity_or_none(row[3])
        action = row[2]
        if qty is None or not action:
            continue
        side = action.upper()
        if side != 'BUY' and side != 'SELL':
            continue
        book = books.setdefault((row[0], row[1]), _Book())
        book.fills += 1
        book.sized = book.sized and _of_book_size(qty)
        px = fill_price_or_none(row[4])
        if px is None or not _of_book_size(px):
            book.priced = False
            px = 0.0
        if side == 'BUY':
            book.bought += qty
            book.cost += qty * px
            book.buy_px = max(book.buy_px, px)
        else:
            sells += 1
            book.sells += 1
            book.sold += qty
            book.proceeds += qty * px
            book.sell_px = max(book.sell_px, px)
    if not 0 <= unmatched_sells <= sells:
        return None
    for trade in closed:
        book = books.get((trade['strategy'], trade['conid']))
        if book is None or book.bought == 0 or not trade['quantity'] > 0 or trade['fills'] < 1:
            return None
        book.closed += trade['quantity']
        pnl, exit_price = trade['pnl'], trade['exit_price']
        book.realized = (book.realized + pnl
                         if book.realized is not None and pnl is not None else None)
        book.exits = (book.exits + exit_price * trade['quantity']
                      if book.exits is not None and exit_price is not None else None)
    for lot in open_lots:
        book = books.get((lot['strategy'], lot['conid']))
        if book is None or book.bought == 0 or book.open != 0 or not lot['quantity'] > 0:
            return None
        book.open = lot['quantity']
        book.basis = lot['entry_price']
    return books


def _book_balances(book: _Book) -> bool:
    """One (strategy, conid): the shares and the money that went in came out."""
    if not book.sized:
        return True
    slack = _REL * book.fills
    dust = FLAT_SHARES * book.sells
    # Shares: every share bought is closed or open, and none is closed unsold.
    if not _within(book.bought - book.closed - book.open, dust + slack * book.bought):
        return False
    if book.closed - book.sold > slack * book.sold:
        return False
    if not book.priced:
        return True
    # Every price is known, so every figure is.
    if book.realized is None or book.exits is None or book.basis is None:
        return False
    # Money in the lot: realized less the cost still open is exits less entries.
    owed = book.realized - book.open * book.basis
    paid = book.exits - book.cost
    if not _within(owed - paid, dust * book.buy_px + slack * (book.cost + book.exits)):
        return False
    # Money at the exit: every share sold was matched, so the exits are the proceeds.
    if book.sold - book.closed > dust:
        return True
    return _within(book.exits - book.proceeds, (dust + slack * book.sold) * book.sell_px)


def _books_balance(rows: Sequence[FillRow], result: Pairing) -> bool:
    """No share and no dollar appears or disappears between the fills and the
    report, in any (strategy, conid) whose numbers are of book size."""
    books = _books(rows, result)
    return books is not None and all(_book_balances(book) for book in books.values())


@deal.ensure(lambda _: _books_balance(_.rows, _.result),
             message='the ledger does not balance: a share or a dollar appeared or '
                     'disappeared between the fills and the report')
def _paired(rows: Sequence[FillRow]) -> Pairing:
    """``pair_fills_long_only`` over rows that can be read twice."""
    lots: Dict[tuple, list] = {}
    closed: List[dict] = []
    # (strategy, conid) -> (order_key, closed trade) while that lot's most
    # recent fill was a SELL; a BUY clears it.
    last_exit: Dict[tuple, tuple] = {}
    unmatched_sells = 0
    for row in rows:
        strategy, conid, action, quantity, price, ts = row[:6]
        order_key = row[6] if len(row) > 6 else None
        qty = fill_quantity_or_none(quantity)
        if qty is None:
            continue
        px = fill_price_or_none(price)
        key = (strategy, conid)
        side = (action or '').upper()
        if side == 'BUY':
            last_exit.pop(key, None)
            if key in lots:
                held_qty, held_px = lots[key]
                lots[key] = list(extended_lot(held_qty, held_px, qty, px))
            else:
                lots[key] = [qty, px]
        elif side == 'SELL':
            previous = last_exit.get(key)
            same_order = (order_key is not None and previous is not None
                          and previous[0] == order_key)
            # A lot never holds zero or fewer shares (it is opened by a
            # positive quantity and deleted when flat); the second test is
            # kept from the original as a belt.
            if key not in lots or lots[key][0] <= 0:
                if not same_order:
                    unmatched_sells += 1
                continue
            held_qty, held_px = lots[key]
            close_qty, pnl, remaining = closed_against_lot(held_qty, held_px, qty, px)
            if same_order and previous is not None:
                trade = previous[1]
                merged_qty, exit_price = merged_exit(
                    trade['quantity'], trade['exit_price'], close_qty, px)
                trade['exit_price'] = exit_price
                trade['pnl'] = summed_pnl(trade['pnl'], pnl)
                trade['quantity'] = merged_qty
                trade['closed_at'] = ts
                trade['fills'] += 1
            else:
                trade = {
                    'strategy': strategy, 'conid': conid, 'quantity': close_qty,
                    'entry_price': held_px, 'exit_price': px,
                    'pnl': pnl, 'closed_at': ts, 'fills': 1,
                }
                closed.append(trade)
            last_exit[key] = (order_key, trade)
            if remaining <= FLAT_SHARES:
                del lots[key]
            else:
                lots[key][0] = remaining
    open_lots = [
        {'strategy': k[0], 'conid': k[1], 'quantity': v[0], 'entry_price': v[1]}
        for k, v in lots.items()
    ]
    return closed, open_lots, unmatched_sells


def pair_fills_long_only(fills) -> tuple:
    """Pair BUY/SELL fills into round trips under the long-only invariant.

    ``fills``: iterable of (strategy_name, conid, action, quantity, price,
    timestamp[, order_key]) in CHRONOLOGICAL order. A BUY opens/extends the
    (strategy, conid) lot at a volume-weighted entry; a SELL realizes
    ``(exit - entry) x min(sell_qty, lot_qty)``. A SELL with no lot (manual
    interleaving, fills predating attribution) is counted, never guessed at.
    Missing or invalid prices produce ``None`` basis/PnL, but their known
    quantities still consume inventory. An unknown weighted-average basis
    remains unknown until the lot is flat; an unknown exit price does not
    alter the basis of the remaining shares.

    A closed trade is one SELL ORDER against a lot, not one fill row.
    ``order_key`` (see ``fill_order_key``) names the order a row belongs to:
    consecutive SELL rows of one (strategy, conid) that share it are partial
    fills of one exit and are merged into ONE closed trade — quantity and PnL
    summed, exit price volume-weighted, ``closed_at`` the last fill, ``fills``
    the number of rows. If any of them is unpriced the trade's PnL is unknown.
    A BUY in between ends the merge (the cost basis changed). Rows with no
    ``order_key`` cannot be grouped and stay one trade each. The cap on an
    oversized SELL applies to the order as well: once its earlier fills have
    flattened the lot, the rest of the same order is the capped excess and is
    not an unmatched sell.

    Returns ``(closed_trades, open_lots, unmatched_sells)``. Pure function —
    tests drive it with fabricated rows.
    """
    return _paired(tuple(fills))
