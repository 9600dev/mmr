from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional

import datetime as dt
import math

import deal


class ProposalStatus(str, Enum):
    PENDING = 'PENDING'
    APPROVED = 'APPROVED'
    EXECUTED = 'EXECUTED'
    REJECTED = 'REJECTED'
    EXPIRED = 'EXPIRED'
    FAILED = 'FAILED'


class OrderType(str, Enum):
    MARKET = 'MARKET'
    LIMIT = 'LIMIT'


class ExitType(str, Enum):
    NONE = 'NONE'
    BRACKET = 'BRACKET'
    STOP_LOSS = 'STOP_LOSS'
    TRAILING_STOP = 'TRAILING_STOP'


def _price(value: Any) -> Optional[float]:
    """``value`` as a float when it is a finite positive number, else ``None``."""
    try:
        if (isinstance(value, (float, int)) and not isinstance(value, bool)
                and math.isfinite(value) and value > 0):
            return float(value)
    except (TypeError, ValueError):
        pass
    return None


# CONTRACTS (2026-12-10). ``exit_geometry_errors`` and ``protective_trigger_error``
# are pure and decide whether an exit leg or a protective trigger is on the
# wrong side of a price. Each carries ``deal`` postconditions stating what is
# true of its answer TODAY; they run on every call, and
# scripts/crosshair_check.py lists both. They are postconditions only
# (``deal.ensure``), deliberately:
#
#   * no ``deal.has()`` / ``deal.pure``. Those patch ``sys.stdout``,
#     ``sys.stderr`` and ``socket.socket`` process-wide for the duration of the
#     call, which another thread can observe (and two threads can leave in
#     place); these functions run inside trader_service.
#   * no ``deal.safe`` / ``deal.raises``. An input that makes a body raise
#     today (a non-string action) must raise the same exception tomorrow.
#
# Every lambda evaluates ``_price`` only on a value the body itself has already
# passed through ``_price`` on that path, so a contract can never raise where
# the function did not.
#
# The vocabulary of the exit-geometry contract. These are module-level lambdas
# rather than functions on purpose: the mutation pass mutates function bodies
# and never a contract, and these are the contract. ``_`` is deal's view of one
# call: the arguments by name (defaults applied) and ``result``.
_judged = lambda _: (_.action or '').upper() in ('BUY', 'SELL') and _.exit_type not in (None, '', 'NONE')  # noqa: E731
_long = lambda _: (_.action or '').upper() == 'BUY'  # noqa: E731
# the price a leg is judged against: the limit of a LIMIT entry, else a current quote, else unknown
_entry = lambda _: (_price(_.limit_price) if _.order_type == 'LIMIT' else None) or _price(_.reference_price)  # noqa: E731
_stop = lambda _: _price(_.stop_loss_price) if _.exit_type in ('BRACKET', 'STOP_LOSS') else None  # noqa: E731
_target = lambda _: _price(_.take_profit_price) if _.exit_type == 'BRACKET' else None  # noqa: E731
_trail_percent = lambda _: _price(_.trailing_stop_percent) if _.exit_type == 'TRAILING_STOP' else None  # noqa: E731
_trail_amount = lambda _: _price(_.trailing_stop_amount) if _.exit_type == 'TRAILING_STOP' else None  # noqa: E731
# ``leg`` is at or past ``level`` in the given direction; never true of an unknown
_reaches = lambda leg, level, upward: (  # noqa: E731
    leg is not None and level is not None and (leg >= level if upward else leg <= level))
# the five ways a leg is on the wrong side (boundaries included)
_stop_through_entry = lambda _: _reaches(_stop(_), _entry(_), _long(_))  # noqa: E731
_target_through_entry = lambda _: _reaches(_target(_), _entry(_), not _long(_))  # noqa: E731
_bracket_inverted = lambda _: _reaches(_stop(_), _target(_), _long(_))  # noqa: E731
_trail_never_triggers = lambda _: _reaches(_trail_percent(_), 100.0, True)  # noqa: E731
_trail_through_zero = lambda _: _long(_) and _reaches(_trail_amount(_), _entry(_), True)  # noqa: E731


@deal.ensure(
    lambda _: all(isinstance(reason, str) and len(reason) > 0 for reason in _.result),
    message='every refusal says why')
@deal.ensure(
    lambda _: len(_.result) == 0 or _judged(_),
    message='refused an order that has no exit legs to judge, or whose side is not BUY or SELL')
# Acceptance IMPLIES each of these. A body loosened into accepting a leg on the
# wrong side violates one of them at runtime.
@deal.ensure(
    lambda _: len(_.result) > 0 or not _judged(_) or not _stop_through_entry(_),
    message='accepted a stop at or beyond the entry: it triggers the moment the entry fills')
@deal.ensure(
    lambda _: len(_.result) > 0 or not _judged(_) or not _target_through_entry(_),
    message='accepted a take-profit at or inside the entry: it exits at once at no profit')
@deal.ensure(
    lambda _: len(_.result) > 0 or not _judged(_) or not _bracket_inverted(_),
    message='accepted a bracket whose stop is at or beyond its take-profit')
@deal.ensure(
    lambda _: len(_.result) > 0 or not _judged(_) or not _trail_never_triggers(_),
    message='accepted a trailing percent of 100 or more: it can never trigger')
@deal.ensure(
    lambda _: len(_.result) > 0 or not _judged(_) or not _trail_through_zero(_),
    message='accepted a trailing amount at or above the entry: the stop sits at or below zero')
# ... and a refusal IMPLIES one of them: unknown is never treated as wrong.
@deal.ensure(
    lambda _: len(_.result) == 0 or not _judged(_) or (
        _stop_through_entry(_) or _target_through_entry(_) or _bracket_inverted(_)
        or _trail_never_triggers(_) or _trail_through_zero(_)),
    message='refused exit legs none of which is on the wrong side')
def exit_geometry_errors(
    action: str,
    order_type: str,
    limit_price: Optional[float],
    exit_type: str,
    take_profit_price: Optional[float] = None,
    stop_loss_price: Optional[float] = None,
    trailing_stop_percent: Optional[float] = None,
    trailing_stop_amount: Optional[float] = None,
    reference_price: Optional[float] = None,
) -> List[str]:
    """Exit legs that sit on the WRONG SIDE of the entry. Pure; no I/O.

    A protective stop at or beyond the entry price is not protection: it
    triggers the moment the entry fills and sells (or covers) at market. A
    take-profit at or inside the entry is the same thing in limit form. Both
    were accepted until 2026-11-14 (`propose F BUY --limit 5 --stop-loss 50`,
    `--bracket 3 20` on a BUY @ 5 — found live on paper): the spec only
    checked that each price was finite and positive, never how the prices
    relate to each other or to the direction of the trade.

    The entry reference is the limit price for a LIMIT entry (a buy limit
    fills at or BELOW it, a sell limit at or ABOVE it, so a stop on the wrong
    side of the limit is on the wrong side of every possible fill). A MARKET
    entry has no price of its own; ``reference_price`` (a current quote) is
    used when the caller has one, and when it has none only the bracket's
    internal ordering can be checked. Unknown is never treated as wrong.
    """
    side = (action or '').upper()
    if side not in ('BUY', 'SELL') or exit_type in (None, '', 'NONE'):
        return []
    long_entry = side == 'BUY'
    errors: List[str] = []

    entry: Optional[float] = None
    entry_label = ''
    limit = _price(limit_price) if order_type == 'LIMIT' else None
    reference = _price(reference_price)
    if limit is not None:
        entry, entry_label = limit, f'limit entry {limit:g}'
    elif reference is not None:
        entry, entry_label = reference, f'current price {reference:g}'

    stop = _price(stop_loss_price)
    target = _price(take_profit_price)
    uses_stop = exit_type in ('BRACKET', 'STOP_LOSS')
    uses_target = exit_type == 'BRACKET'

    if uses_stop and stop is not None and entry is not None:
        if long_entry and stop >= entry:
            errors.append(
                f'stop_loss_price {stop:g} is at or above the {entry_label} for a BUY — '
                f'it would trigger as soon as the entry fills')
        if not long_entry and stop <= entry:
            errors.append(
                f'stop_loss_price {stop:g} is at or below the {entry_label} for a SELL — '
                f'it would trigger as soon as the entry fills')
    if uses_target and target is not None and entry is not None:
        if long_entry and target <= entry:
            errors.append(
                f'take_profit_price {target:g} is at or below the {entry_label} for a BUY — '
                f'it would exit immediately at no profit')
        if not long_entry and target >= entry:
            errors.append(
                f'take_profit_price {target:g} is at or above the {entry_label} for a SELL — '
                f'it would exit immediately at no profit')
    if uses_stop and uses_target and stop is not None and target is not None and not errors:
        if long_entry and stop >= target:
            errors.append(
                f'bracket is inverted for a BUY: stop_loss_price {stop:g} must be below '
                f'take_profit_price {target:g}')
        if not long_entry and stop <= target:
            errors.append(
                f'bracket is inverted for a SELL: stop_loss_price {stop:g} must be above '
                f'take_profit_price {target:g}')

    if exit_type == 'TRAILING_STOP':
        trail_pct = _price(trailing_stop_percent)
        trail_amt = _price(trailing_stop_amount)
        if trail_pct is not None and trail_pct >= 100:
            errors.append(
                f'trailing_stop_percent {trail_pct:g} must be below 100 — '
                f'a trail that wide can never trigger')
        if long_entry and entry is not None and trail_amt is not None and trail_amt >= entry:
            errors.append(
                f'trailing_stop_amount {trail_amt:g} is not below the {entry_label} — '
                f'the stop would sit at or below zero and never trigger')
    return errors


# The vocabulary of the entry-reference contract (module-level lambdas, as above).
_quote_last = lambda _: _price(_.last)  # noqa: E731
_two_sided = lambda _: _price(_.bid) is not None and _price(_.ask) is not None  # noqa: E731
# the two sides of a two-sided quote, added (asked only of a quote that has both)
_sides_sum = lambda _: (_price(_.bid) or 0.0) + (_price(_.ask) or 0.0)  # noqa: E731


@deal.ensure(
    lambda _: _.result is None or (
        isinstance(_.result, float) and math.isfinite(_.result) and _.result > 0),
    message='a reference is a finite price above zero, or there is none')
@deal.ensure(
    lambda _: _quote_last(_) is None or _.result == _quote_last(_),
    message='the last trade is a price and something else was taken for the reference')
@deal.ensure(
    lambda _: _quote_last(_) is not None or _two_sided(_) or _.result is None,
    message='judged against one side of a quote: with no last trade, one side alone is not a price')
@deal.ensure(
    lambda _: _quote_last(_) is not None or not _two_sided(_) or _.result is None or (
        _.result == _sides_sum(_) / 2.0),
    message='with no last trade the reference of a two-sided quote is its midpoint')
@deal.ensure(
    lambda _: _quote_last(_) is not None or not _two_sided(_) or _.result is not None or (
        not math.isfinite(_sides_sum(_))),
    message='a two-sided quote has a midpoint and none was given')
def market_entry_reference(
    last: Optional[float],
    bid: Optional[float],
    ask: Optional[float],
) -> Optional[float]:
    """The price a MARKET entry's exit legs are judged against, or ``None``:
    the last trade when it is a finite price above zero, else the midpoint of
    a two-sided quote, else nothing. Pure; no I/O.

    ONE function for both doors: ``MMR.propose`` (nothing is stored) and
    ``Trader._place_expressive_order`` (nothing is sent) hand it the three
    fields of their own snapshot, so that at one quote the server refuses
    exactly what propose refuses. Until 2026-12 only propose had a reference;
    the server judged a MARKET entry's legs against nothing (BUG-44).

    What is NOT a reference, on purpose: one side of the quote alone, the
    previous session's close, and IB's -1 / NaN for "no value" (``_price``).
    ``None`` means no judgement - unknown is never treated as wrong.

    Two things this reference does not know, stated so that they are not
    taken for defects of a caller: it has no age (a last trade that is stale
    can refuse a sound stop; the caller re-proposes or uses a LIMIT entry),
    and it is not the price the order pays (a BUY's take-profit between the
    last trade and the ask is accepted).

    What the first of the two costs at the server, where the order may in
    truth be a CLOSE (BUG-248). The broker reports an execution before the
    position it creates; until it does, shares just bought read 0 and a
    SELL of them is classified as opening, so its legs are judged. With a
    stale last trade, a stop that is sound against the bid and the ask can
    then be on the wrong side of the reference: 100 just bought, quoted
    13.4 / 13.6, last trade 15 - SELL 100 at market with a stop at 14 is
    answered "stop_loss_price 14 is at or below the current price 15 for a
    SELL" and nothing is sent, where until 2026-12 the sell and a resting
    buy stop at 14 were placed. (The "current price" of that reply is the
    last trade.) That order is NOT "a close plus a child that reverses it at
    once", which is what the change that brought the server's check said of
    every order it newly refuses: the stop would have rested above the
    market. The server cannot know it is a close, and the rule is left as
    it is - it is the one propose applies. The way out is the same order
    without its stop leg, or ``mmr close``; once the position is reported
    the order is an exit and is never judged.
    """
    traded = _price(last)
    if traded is not None:
        return traded
    bid_price, ask_price = _price(bid), _price(ask)
    if bid_price is None or ask_price is None:
        return None
    midpoint = (bid_price + ask_price) / 2.0
    # two sides near the largest float add up to infinity: that is no price
    return midpoint if math.isfinite(midpoint) else None


# The vocabulary of the protective-trigger contract (module-level lambdas, as above).
_trigger_side = lambda _: (_.action or '').upper()  # noqa: E731
_trigger_kind = lambda _: (_.order_type or '').upper()  # noqa: E731
# A stop is wrong when the market has already reached it (a SELL stop at or above the market,
# a BUY stop at or below); a take-profit is the mirror image.
_trigger_already_reached = lambda _: _reaches(  # noqa: E731
    _price(_.trigger), _price(_.market_price), (_trigger_side(_) == 'SELL') == (_trigger_kind(_) == 'STP'))


@deal.ensure(
    lambda _: _.result is None or (isinstance(_.result, str) and len(_.result) > 0),
    message='a refusal says why')
# Acceptance (None) IMPLIES each of these.
@deal.ensure(
    lambda _: _.result is not None or _trigger_side(_) in ('BUY', 'SELL'),
    message='accepted a protective order whose side is neither BUY nor SELL')
@deal.ensure(
    lambda _: _.result is not None or _trigger_kind(_) in ('STP', 'LMT', 'TRAIL'),
    message='accepted a protective order type that is not STP, LMT or TRAIL')
@deal.ensure(
    lambda _: _.result is not None or _price(_.trigger) is not None,
    message='accepted a trigger that is not a finite positive number')
@deal.ensure(
    lambda _: _.result is not None or _trigger_kind(_) != 'TRAIL' or not _reaches(_price(_.trigger), 100.0, True),
    message='accepted a trailing percent of 100 or more: it can never trigger')
@deal.ensure(
    lambda _: (_.result is not None or _trigger_kind(_) not in ('STP', 'LMT')
               or _price(_.market_price) is not None),
    message='accepted a stop or take-profit without a market price to judge it against')
@deal.ensure(
    lambda _: (_.result is not None or _trigger_kind(_) not in ('STP', 'LMT')
               or not _trigger_already_reached(_)),
    message='accepted a trigger the market has already reached: it executes at once')
# ... and a refusal IMPLIES one of them: a trigger on the right side is never refused.
@deal.ensure(
    lambda _: (_.result is None
               or _trigger_side(_) not in ('BUY', 'SELL')
               or _price(_.trigger) is None
               or (_trigger_kind(_) == 'TRAIL' and _reaches(_price(_.trigger), 100.0, True))
               or _trigger_kind(_) not in ('STP', 'LMT', 'TRAIL')
               or (_trigger_kind(_) in ('STP', 'LMT')
                   and (_price(_.market_price) is None or _trigger_already_reached(_)))),
    message='refused a protective order that is on the right side of a known market')
def protective_trigger_error(
    action: str,
    order_type: str,
    trigger: Optional[float],
    market_price: Optional[float],
) -> Optional[str]:
    """Why a STANDALONE protective order would execute at once, or ``None``.

    ``mmr protect IOVA --stop 50`` on a stock trading at 7.72 was accepted on
    2026-11-14 (paper): a SELL stop above the market is marketable the instant
    it is live, so the "protection" liquidates the position at the next print.
    The disaster stop the executor places is pinned against exactly this in
    ``protective_stop.py`` (never at or above entry); the manual path had no
    equivalent.

    ``order_type`` is 'STP', 'LMT' (take-profit) or 'TRAIL' (``trigger`` is the
    trailing percent). An unknown ``market_price`` returns a refusal too: the
    side cannot be judged, and guessing either way is how the position is
    lost or left believing it is protected. The caller offers the override.
    """
    side = (action or '').upper()
    kind = (order_type or '').upper()
    if side not in ('BUY', 'SELL'):
        return f'action must be BUY or SELL, got {action!r}'
    value = _price(trigger)
    if value is None:
        return f'{kind} value must be a finite positive number, got {trigger!r}'
    if kind == 'TRAIL':
        if value >= 100:
            return f'trailing percent {value:g} must be below 100 — a trail that wide can never trigger'
        return None
    if kind not in ('STP', 'LMT'):
        return f'unsupported protective order type {order_type!r}'
    market = _price(market_price)
    if market is None:
        return (f'no current market price to check the {kind} against — cannot tell whether '
                f'{value:g} would execute immediately')
    protects_long = side == 'SELL'
    if kind == 'STP':
        if protects_long and value >= market:
            return (f'SELL stop {value:g} is at or above the market ({market:g}) — it would '
                    f'trigger immediately and sell at market; a protective stop for a long '
                    f'sits BELOW the price')
        if not protects_long and value <= market:
            return (f'BUY stop {value:g} is at or below the market ({market:g}) — it would '
                    f'trigger immediately and buy at market; a protective stop for a short '
                    f'sits ABOVE the price')
        return None
    if protects_long and value <= market:
        return (f'SELL take-profit {value:g} is at or below the market ({market:g}) — it would '
                f'fill immediately; a take-profit for a long sits ABOVE the price')
    if not protects_long and value >= market:
        return (f'BUY take-profit {value:g} is at or above the market ({market:g}) — it would '
                f'fill immediately; a take-profit for a short sits BELOW the price')
    return None


# A leg value of this magnitude or more is "could not be read", never a price
# or a distance. IBKR's "no value" number (ib_async's UNSET_DOUBLE,
# sys.float_info.max = 1.797e308) is finite and positive, so "must be finite
# and positive" let it through, and the order builder then turns it into "no
# value": a stop or a target with no price, a trailing stop with no distance
# (BUG-246). The bound is the one the tree already reads that way
# (ib_compat.ACCOUNT_MONEY_BOUND, rebalance.plan.NOT_A_PRICE_FROM).
LEG_VALUE_UNREADABLE_FROM = 1e300

# The leg fields each exit type USES, and what each one is. A field the stated
# exit type does not use is never placed and is not judged.
_LEG_FIELDS_USED = {
    'BRACKET': (('take_profit_price', 'price'), ('stop_loss_price', 'price')),
    'STOP_LOSS': (('stop_loss_price', 'price'),),
    'TRAILING_STOP': (('trailing_stop_percent', 'distance'), ('trailing_stop_amount', 'distance')),
}


@dataclass
class ExecutionSpec:
    """Declarative order specification — serialized as dict over RPC,
    translated to IB Order(s) server-side."""

    # Entry
    order_type: str = 'MARKET'
    limit_price: Optional[float] = None

    # Exit strategy
    exit_type: str = 'NONE'
    take_profit_price: Optional[float] = None
    stop_loss_price: Optional[float] = None
    trailing_stop_percent: Optional[float] = None
    trailing_stop_amount: Optional[float] = None

    # Order parameters
    tif: str = 'DAY'
    outside_rth: bool = True
    good_till_date: Optional[str] = None
    # An OPENING limit order placed while the US regular and extended sessions
    # are closed trades in the overnight session at once (23x5, since
    # 2026-12-06). It is refused unless this says so; see
    # market_session.overnight_open_refusal.
    allow_overnight: bool = False

    def to_dict(self) -> dict:
        return {k: v for k, v in asdict(self).items() if v is not None}

    @classmethod
    def from_dict(cls, d: dict, *, ignore_unknown: bool = False) -> 'ExecutionSpec':
        """Strict at the RPC boundary; ``ignore_unknown=True`` for stored rows.

        A proposal persisted by a newer build can carry a field this build
        does not know. Refusing to load it made every proposal listing fail
        after a rollback; the store drops such fields (and says so) instead.
        """
        if not isinstance(d, dict):
            raise ValueError('execution spec must be a mapping')
        unknown = set(d) - set(cls.__dataclass_fields__)
        if unknown and not ignore_unknown:
            raise ValueError(f'unknown execution fields: {sorted(unknown)}')
        return cls(**{key: value for key, value in d.items() if key not in unknown})

    def validate(self, action: Optional[str] = None,
                 reference_price: Optional[float] = None) -> List[str]:
        """Return a list of validation errors (empty if valid).

        With ``action`` the exit legs are also checked against the direction
        of the trade (see ``exit_geometry_errors``); without it only the
        action-independent rules apply, as before.

        With ``action`` - that is, for an entry its caller has found to OPEN
        exposure - a leg value of ``LEG_VALUE_UNREADABLE_FROM`` or more is
        refused as well (``unusable_leg_values``). Not without it, on
        purpose: the first, side-less validation also runs for a closing
        entry, whose legs are dropped and which must stay placeable whatever
        they say.
        """
        errors = []
        if self.order_type not in {member.value for member in OrderType}:
            errors.append(f'unsupported order_type {self.order_type!r}')
        if self.exit_type not in {member.value for member in ExitType}:
            errors.append(f'unsupported exit_type {self.exit_type!r}')
        if self.tif not in {'DAY', 'GTC', 'IOC', 'FOK', 'GTD', 'OPG'}:
            errors.append(f'unsupported time in force {self.tif!r}')
        if self.tif == 'GTD' and not self.good_till_date:
            errors.append('GTD requires good_till_date')
        if not isinstance(self.outside_rth, bool):
            errors.append('outside_rth must be a boolean')
        if not isinstance(self.allow_overnight, bool):
            errors.append('allow_overnight must be a boolean')
        for name in ('limit_price', 'take_profit_price', 'stop_loss_price',
                     'trailing_stop_percent', 'trailing_stop_amount'):
            value = getattr(self, name)
            if value is not None:
                try:
                    valid = (isinstance(value, (float, int)) and not isinstance(value, bool)
                             and math.isfinite(value) and value > 0)
                except (TypeError, ValueError):
                    valid = False
                if not valid:
                    errors.append(f'{name} must be finite and positive')
        if self.trailing_stop_percent is not None and self.trailing_stop_amount is not None:
            errors.append('specify only one trailing stop distance')
        if self.order_type == 'LIMIT' and self.limit_price is None:
            errors.append('LIMIT order requires limit_price')
        if self.exit_type == 'BRACKET':
            if self.take_profit_price is None:
                errors.append('BRACKET exit requires take_profit_price')
            if self.stop_loss_price is None:
                errors.append('BRACKET exit requires stop_loss_price')
        if self.exit_type == 'STOP_LOSS' and self.stop_loss_price is None:
            errors.append('STOP_LOSS exit requires stop_loss_price')
        if self.exit_type == 'TRAILING_STOP':
            if self.trailing_stop_percent is None and self.trailing_stop_amount is None:
                errors.append('TRAILING_STOP exit requires trailing_stop_percent or trailing_stop_amount')
            if self.order_type == 'MARKET':
                errors.append('TRAILING_STOP exit cannot be attached to a MARKET order (IB requires LIMIT or STOP-LIMIT parent)')
        if action is not None and not errors:
            # Beside the wrong-side check, not inside it: that function's
            # contract is that it refuses only a leg on the wrong side.
            errors.extend(self.unusable_leg_values())
            errors.extend(exit_geometry_errors(
                action, self.order_type, self.limit_price, self.exit_type,
                take_profit_price=self.take_profit_price,
                stop_loss_price=self.stop_loss_price,
                trailing_stop_percent=self.trailing_stop_percent,
                trailing_stop_amount=self.trailing_stop_amount,
                reference_price=reference_price))
        return errors

    def unusable_leg_values(self) -> List[str]:
        """Legs of the stated exit type whose value is not a usable number:
        ``LEG_VALUE_UNREADABLE_FROM`` or more - IBKR's "no value" number.

        Only the fields the stated exit type uses are judged (a stray
        trailing amount on an order with no exit legs is never placed), and
        only a value that is a number: what is not one is the business of the
        rules above. Asked of an OPENING entry only - see ``validate``.
        """
        errors: List[str] = []
        for name, kind in _LEG_FIELDS_USED.get(self.exit_type, ()):
            value = getattr(self, name)
            if (isinstance(value, (float, int)) and not isinstance(value, bool)
                    and value >= LEG_VALUE_UNREADABLE_FROM):
                errors.append(
                    f"{name} {value:g} is not a {kind}: a magnitude of {LEG_VALUE_UNREADABLE_FROM:g} "
                    f"or more is no number a broker can act on (IBKR's 'no value' number is 1.797e308)")
        return errors


@dataclass
class TradeProposal:
    """A proposed trade with execution specification and reasoning."""

    symbol: str
    action: str                          # 'BUY' or 'SELL'
    quantity: Optional[float] = None
    amount: Optional[float] = None
    execution: ExecutionSpec = field(default_factory=ExecutionSpec)
    reasoning: str = ''
    confidence: float = 0.0
    thesis: str = ''
    source: str = 'manual'
    metadata: Dict[str, Any] = field(default_factory=dict)

    # Lifecycle (set by ProposalStore)
    id: Optional[int] = None
    status: str = 'PENDING'
    created_at: Optional[dt.datetime] = None
    updated_at: Optional[dt.datetime] = None
    order_ids: List[int] = field(default_factory=list)
    rejection_reason: str = ''
    sec_type: str = 'STK'
    exchange: str = ''     # Exchange hint (e.g. 'ASX', 'TSE', 'SEHK')
    currency: str = ''     # Currency hint (e.g. 'AUD', 'JPY', 'HKD')
    group: str = ''        # Position group name (e.g. 'mining', 'tech')
