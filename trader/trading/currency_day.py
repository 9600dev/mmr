"""The account's result of the day when a currency was traded: what the daily-loss check judges.

THE DEFECT. The check reads IBKR's daily P&L of the account, and that figure is wrong about currency trades in three
ways. Measured on the paper gateway on 2026-12-27 (base currency CAD; one read-only connection beside the trader):

    trade                       daily      realized + unrealized   worth of the account    amount of the trade
    SELL 700 AUD.USD            +649.38    unchanged               -3.46                   652.17
    BUY 700 (closes it)         -3.03      unchanged               -3
    BUY 300 EUR.USD             -462.88    unchanged               -0.73                   460.00
    eight minutes after the first of them, by itself: all of it, and the fees, gone from the figure
    1 future bought and sold    -1.89      -1.89                   -1.89 (its two fees)

  1. A PURCHASE that is the first trade in its pair is in the figure as a loss of its whole amount. Of 49,000 AUD it
     refused every opening of the account for more than half an hour, with a limit of 1,000.
  2. A SALE is in it as a gain of its whole amount. For as long, the account could have lost that much more than the
     limit before anything was refused.
  3. What a currency trade WINS OR LOSES, its fees included, is in the figure at no time once the amount is gone.

THE RULE. ``daily - realized - unrealized`` (here: the OFFSET) does not move with the market, nor with a trade in a
share or a future: it was 110.73 before those trades and 110.72 after them. It moves for the amount of a currency trade,
and when IBKR begins a new day. So:

  * the offset moves within seconds of an own currency trade, and by no more than its amount: the move is an ENTRY of the
    figure, and is taken out of it;
  * what is in it is kept at the rate of the day: 23,300 moved by 2.70 in three minutes (2026-12-28). It is the entries that
    such a move belongs to, and not the place where the offset was before them;
  * the offset is back where it was, or moves back by one entry: that is gone, by IBKR's own doing. A purchase and a sale of the
    same amount bring it back too: a move that a trade or the rate can have made is theirs. The entries always add up to what the
    offset is away from that place, so one that is taken for another leaves the figure right;
  * from the first currency trade on, the day is also measured by what the account is WORTH (its NetLiquidation): the
    figure as it was before that trade, and what the worth has changed by since. The WORSE of the two is judged. That is
    where the third fault is made good, and why taking a purchase out can hide no loss: the worth knows of it.

After a lost connection the first message can hold half of the account: on 2026-12-27 at 23:59 it said +351 unrealized, and
-146 a second later. An offset that is another one than before is believed then when it is told twice, or when it
is the one from before the trades: a restart of the gateway takes all amounts out at once (2026-12-28), and the second message
can be three minutes away. And when a share in a
foreign currency is bought, the money is gone for a second before the share is there: 5 SAP at 190.62 EUR moved the offset by
-1,467.03 in one message and back in the next (2026-12-28; their sale did not). So a move that nobody can explain, or that
only looks like the end of one entry, is believed when it is still there after ten seconds, and until then nothing that is
known is given up for it: a loss counts by what the account is worth in those seconds.

An account in which this process has seen no currency trade is judged by IBKR's figure, to the last digit.

WHICH WAY IT ERRS. A purchase is taken out only where the account's worth is known before and after. When the offset
moves by what nobody can explain (a new day, as a rule) the purchases are given up at once and IBKR's figure is judged
with them in it: openings are refused as before this rule. A sale is given up only when the move is nearer to its end
than to nothing. Money that is paid out reads as a loss until IBKR's next day; money that is paid in changes nothing.

A process that is started again goes on with what the one before it wrote down (``trader/data/currency_day_file.py``), as after a
lost connection.

LEFT. A trade made elsewhere (TWS, another API client), and one that was filled while this service was not running, is not
seen: IBKR's figure is judged as it stands, as before. A purchase and a sale in one second whose amounts are the same to one unit leave no entry, and
the rate that moves them later begins the day anew. A share whose money is, to one unit, what stands looks like its end. Where a share in a foreign currency is bought within the same seconds as a
currency, its money can be taken for part of that trade: a purchase is given up then, and openings are refused until IBKR takes
its amount out. What a pair has WON makes up for nothing (IBKR's figure does not have it, and the
worse of the two counts), and money that is paid in hides as much of a loss on a pair. NetLiquidation is told at once with
a fill, and every three minutes: a loss on a pair is seen that late, one on anything else at once.

The functions that the trader runs carry no runtime contract: they run on the broker's events and where an order is
judged, and a failed check must cost neither. The contracts are on the forms at the end (``checked_*``), for CrossHair
and the tests.
"""
from __future__ import annotations

from typing import NamedTuple, Optional, Tuple

import deal

from trader.trading.position_picture import readable

#: The figure is told within two seconds of the fill (measured); a move that comes later is nobody's.
AWAIT_S = 10.0
#: A move that is no trade's and no rate's, and does not lead back to where it began, is believed when it is told for as long as this.
HOLDS_S = 10.0
#: The day is measured by the account's worth from one instant for no longer than this.
A_DAY_S = 24 * 3600.0
#: IBKR kept an entry for eight minutes, for forty, and for more than an hour. It is believed for as long as the worth of the
#: account is there to be held against it.
STANDS_S = A_DAY_S
#: In parts of an amount: what a fee and another rate of exchange make of it (measured: 0.004, 0.006).
SAME = 0.05
#: In parts of what was traded: how far the rate of exchange moves what stands, from one message to the next (measured: 0.00012).
#: As much as the first is taken for it at once, and up to the second when it lasts.
AT_ONCE = 0.001
RATE = 0.01
#: In the currency of the account. The offset is a difference of three rounded figures: less than this is no move. (The end
#: of all entries left it where it was before them, to 0.01.)
SLIGHT = 1.0


class Trade(NamedTuple):
    """A currency trade whose amount may turn up in the figure."""
    amount: float                        # as it would: a purchase below zero, a sale above it; base currency
    at: float


class Entry(NamedTuple):
    """What trades put into the figure."""
    amount: float
    at: float
    of: float                            # how much was traded, up and down: a purchase and a sale in one second can be a small entry


class Since(NamedTuple):
    """From where the day is measured by the account's worth."""
    figure: float                        # of the day, without the entries, then
    worth: float
    at: float


class Heard(NamedTuple):
    """An offset that is not believed yet, and since when it is told."""
    offset: float
    at: float


class Day(NamedTuple):
    figure: Optional[float] = None       # what IBKR told last, and ...
    realized: Optional[float] = None
    offset: Optional[float] = None
    worth: Optional[float] = None        # ... what the account was worth then
    level: Optional[Since] = None        # the two together, when the worth was last told: it can be three minutes old
    base: Optional[float] = None         # the offset without any entry
    awaited: Tuple[Trade, ...] = ()
    standing: Tuple[Entry, ...] = ()
    since: Optional[Since] = None
    broken: bool = False                 # the connection was lost, and what it tells since is not believed yet ...
    heard: Optional[Heard] = None        # ... but for this offset, when it is told once more


NONE = Day()


def _within(at: float, now: float, span: float) -> bool:
    return at <= now < at + span


def total(entries: Tuple[Entry, ...]) -> float:
    return sum((entry.amount for entry in entries), 0.0)


def size(amounts: Tuple[float, ...]) -> float:
    return sum((abs(amount) for amount in amounts), 0.0)


def same(moved: float, amount: float) -> bool:
    return amount != 0.0 and abs(moved - amount) <= SAME * abs(amount)


def _of_a_trade(moved: float, awaited: Tuple[Trade, ...]) -> bool:
    """The move is one that these trades can have made: one of them, some, or their fees alone. Which one is not asked: a trade
    that closes a pair is not in the figure, and what is told in one second can be the sum of several, up and down."""
    down = size(tuple(trade.amount for trade in awaited if trade.amount < 0.0))
    up = size(tuple(trade.amount for trade in awaited if trade.amount > 0.0))
    return -(1 + SAME) * down - SAME * up <= moved <= (1 + SAME) * up + SAME * down


def _that_ended(standing: Tuple[Entry, ...], moved: float) -> int:
    """The place of the one entry whose end this move is, or -1."""
    for place, entry in enumerate(standing):
        if same(moved, -entry.amount):
            return place
    return -1


def traded(entries: Tuple[Entry, ...]) -> float:
    return sum((entry.of for entry in entries), 0.0)


def _revalued(standing: Tuple[Entry, ...], inside: float) -> Tuple[Entry, ...]:
    """The entries as they add up to ``inside``: each bears the difference by how much was traded. One that no rate of exchange
    can have made is left for the caller."""
    span, short = traded(standing), inside - total(standing)
    if abs(short) > RATE * span or span == 0.0:
        return standing
    return tuple(entry._replace(amount=entry.amount + short * entry.of / span) for entry in standing)


def _left_by_an_unexplained_move(standing: Tuple[Entry, ...], moved: float) -> Tuple[Entry, ...]:
    """Purchases are given up: with them in it the figure is the worse one. Sales are, where the move is nearer to their end."""
    sales = tuple(entry for entry in standing if entry.amount > 0.0)
    return () if abs(moved + total(sales)) < abs(moved) else sales


def _known(value: Optional[float]) -> Optional[float]:
    return value if value is not None and readable(value) else None


def _measured(figure: float, worth: Optional[float], now: float) -> Optional[Since]:
    return None if worth is None else Since(figure, worth, now)


def _begun(level: Optional[Since], now: float) -> Optional[Since]:
    return None if level is None else level._replace(at=now)


def after_trade(day: Day, amount: float, now: float) -> Day:
    """An own currency trade was filled; ``amount`` as it would enter the figure."""
    if not readable(amount) or amount == 0.0:
        return day
    awaited = (*(trade for trade in day.awaited if _within(trade.at, now, AWAIT_S)), Trade(amount, now))
    return day._replace(awaited=awaited, since=day.since or (None if day.worth is None else _begun(day.level, now)))


def after_figures(day: Day, figure: float, realized: Optional[float], unrealized: Optional[float], worth: Optional[float], now: float) -> Day:
    """IBKR told its three figures, and the account is worth ``worth``."""
    realized, unrealized, worth = _known(realized), _known(unrealized), _known(worth)
    awaited = tuple(trade for trade in day.awaited if _within(trade.at, now, AWAIT_S))
    standing = tuple(entry for entry in day.standing if _within(entry.at, now, STANDS_S))
    since, offset = day.since, day.offset
    base = None if day.base is None else day.base + total(day.standing) - total(standing)
    new_day = realized == 0.0 and day.realized is not None and abs(day.realized) >= SLIGHT
    if realized is not None and unrealized is not None:
        offset = figure - realized - unrealized
        moved = 0.0 if day.offset is None else offset - day.offset
        if base is None:
            base = offset
        elif abs(moved) >= SLIGHT:
            place, large = _that_ended(standing, moved), abs(moved) > RATE * traded(standing)
            of_a_trade, back = _of_a_trade(moved, awaited), abs(offset - base) < SLIGHT
            sure = of_a_trade or back or abs(moved) <= AT_ONCE * traded(standing)
            again = day.heard is not None and abs(offset - day.heard.offset) < SLIGHT
            heard = day.heard if day.heard is not None and again else Heard(offset, now)
            back_again = back and (realized != 0.0 or unrealized != 0.0)     # and not a message that says nothing yet
            if day.broken and not again and not back_again or not sure and _within(heard.at, now, HOLDS_S):
                return day._replace(figure=figure, base=base, awaited=awaited, standing=standing, heard=heard)
            if of_a_trade:
                standing = (*standing, Entry(moved, now, size(tuple(trade.amount for trade in awaited))))
            elif back and large:
                standing = ()
            elif place >= 0:
                # A small one may as well be the rate on a purchase and a sale that all but cancel out: what was traded is kept.
                standing = (*standing[:place], *(() if large else (standing[place]._replace(amount=0.0),)), *standing[place + 1:])
            elif large:
                standing, new_day = _left_by_an_unexplained_move(standing, moved), True
        standing = _revalued(standing, offset - base)
        base = offset - total(standing)                  # nothing stands: wherever the offset is
    left = figure - total(standing)
    level = day.level if worth is not None and worth == day.worth and not new_day else _measured(left, worth, now)
    if since is not None and (new_day or not _within(since.at, now, A_DAY_S)):
        since = _begun(level, now)
    return Day(figure, realized if realized is not None else day.realized, offset, worth, level, base, awaited, standing, since)


def after_break(day: Day) -> Day:
    """The connection was lost."""
    return day._replace(broken=True, heard=None)


def told_anew(kept: Day, day: Day) -> bool:
    """``day`` has something of the currency trades that ``kept`` has not, by more than the last hundredths."""
    if day.since is None and not day.awaited and not day.standing:
        return False
    if (kept.awaited, kept.since, len(kept.standing), kept.base is None, not kept.realized) != (day.awaited, day.since, len(day.standing), day.base is None, not day.realized):
        return True
    amounts = ((kept.base or 0.0, day.base or 0.0), *((one.amount, other.amount) for one, other in zip(kept.standing, day.standing)))
    return any(abs(one - other) >= SLIGHT / 2 for one, other in amounts)


def recalled(realized: Optional[float], base: Optional[float], awaited: Tuple[Trade, ...], standing: Tuple[Entry, ...], since: Optional[Since]) -> Day:
    """The day as the process before this one knew it: what IBKR tells now is believed as after a lost connection."""
    return after_break(Day(realized=realized, offset=None if base is None else base + total(standing), base=base, awaited=awaited, standing=standing, since=since))


def judged(day: Day, figure: float, worth: Optional[float]) -> float:
    """The result of the day for the daily-loss check: ``figure`` is what IBKR told, ``worth`` what the account is worth now."""
    if day.since is None:
        return min(figure, figure - total(day.standing)) if day.standing else figure
    known = _known(worth)
    if known is None:
        return min(figure, figure - total(day.standing))
    return min(figure - total(day.standing), day.since.figure + known - day.since.worth)


# ── the contracted forms (CrossHair, and the tests; nothing under trader/ calls them) ──

def _money(value: Optional[float]) -> bool:
    return value is None or readable(value) and abs(value) < 1e12


def _clock(at: float, now: float) -> bool:
    return -1e12 < at <= now and 0.0 <= now < 1e12           # before zero: from before the machine was started


def well_formed(day: Day, now: float) -> bool:
    return (_money(day.figure) and _money(day.realized) and _money(day.offset) and _money(day.worth) and _money(day.base) and (day.heard is None or _money(day.heard.offset) and _clock(day.heard.at, now))
            and all(_money(trade.amount) and trade.amount != 0.0 and _clock(trade.at, now) for trade in day.awaited)
            and all(_money(entry.amount) and _money(entry.of) and entry.of >= 0.0 and _clock(entry.at, now) for entry in day.standing)
            and all(each is None or _money(each.figure) and _money(each.worth) and _clock(each.at, now) for each in (day.since, day.level)))


@deal.pre(lambda day, figure, realized, unrealized, worth, now: well_formed(day, now) and figure is not None and _money(figure))
@deal.ensure(lambda _: _.result.figure == _.figure)
# No own currency trade: no entry, and nothing is measured but by IBKR.
@deal.ensure(lambda _: bool(_.day.awaited) or len(_.result.standing) <= len(_.day.standing))
@deal.ensure(lambda _: _.day.since is not None or _.result.since is None)
@deal.ensure(lambda _: all(_within(entry.at, _.now, STANDS_S) for entry in _.result.standing))
@deal.ensure(lambda _: all(_within(trade.at, _.now, AWAIT_S) for trade in _.result.awaited))
@deal.safe
def checked_after_figures(day: Day, figure: float, realized: Optional[float], unrealized: Optional[float], worth: Optional[float], now: float) -> Day:
    return after_figures(day, figure, realized, unrealized, worth, now)


@deal.pre(lambda day, amount, now: well_formed(day, now) and _money(amount) and _clock(now, now))
@deal.ensure(lambda _: _.result.standing == _.day.standing and _.result.figure == _.day.figure and _.result.base == _.day.base)
@deal.ensure(lambda _: len(_.result.awaited) <= len(_.day.awaited) + 1)
@deal.ensure(lambda _: _.day.since is None or _.result.since == _.day.since)
@deal.safe
def checked_after_trade(day: Day, amount: float, now: float) -> Day:
    return after_trade(day, amount, now)


@deal.pre(lambda day, figure, worth: well_formed(day, 1e11) and figure is not None and _money(figure))
# IBKR's figure, to the last digit, where no currency was traded.
@deal.ensure(lambda _: bool(_.day.standing) or _.day.since is not None or _.result == _.figure)
# Never better than IBKR's figure by more than the purchases that are in it, and never at all where the worth is not known.
@deal.ensure(lambda _: _.result <= _.figure - total(_.day.standing))
@deal.ensure(lambda _: _.day.since is not None and _known(_.worth) is not None or _.result <= _.figure)
# Never better than what the account is worth bears out.
@deal.ensure(lambda _: _.day.since is None or _known(_.worth) is None or _.result <= _.day.since.figure + _.worth - _.day.since.worth)
@deal.safe
def checked_judged(day: Day, figure: float, worth: Optional[float]) -> float:
    return judged(day, figure, worth)
