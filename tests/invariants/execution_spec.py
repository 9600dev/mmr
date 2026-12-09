"""EXECUTABLE SPECIFICATION of the order-placement path.

This file is the proof artefact of the execution model check. It says, in plain
arithmetic, what the broker may ever be sent, what a caller may never be denied
and what a caller may never be told. It is meant to be read in one sitting by
someone who has never opened ``trading_runtime.py``.

INDEPENDENCE. It imports the standard library and nothing else: no ``trader``,
no ``ib_async`` (``test_execution_spec.py`` walks the AST and imports it in a
bare interpreter). Every rule is written out from the documented behaviour
(CLAUDE.md, ``docs/STRATEGY_EXECUTION_CONTRACT.md``, ``tests/invariants/
README.md``); none is derived by calling the code it judges. The venue list,
the owner classes, the policy table and the list of causes are literal on
purpose: a change to the implementation's tables cannot rewrite the judge.
Where the implementation is known to break a rule, the rule stays as it is. A
known divergence is for the harness to pin, as a strict xfail on the sequence
that shows it; this file makes no room for one.

WHAT IT JUDGES. Three boundaries, and nothing between them:

    caller --Action--> [ SDK / RPC -> Trader -> executioner -> ib_async ] --Wire--> broker
           <--Report--                                                    <--events--

``Action`` is what a caller asked, stated before the call. ``Wire`` is one
order frame as the broker's socket received it. ``View`` is the broker's own
truth: what is held, what it has told the client, the orders it holds. ``Env``
is the world the scenario set up. ``Report`` is what the caller was told, read
from structured fields only: the wording of a refusal never reaches this file.
``Evidence`` is what the harness's observation taps recorded during the call.

HOW IT IS DRIVEN. One ``Spec`` per world; it outlives restarts, as the broker
does.

    asked    = spec.begin(action, env, view_before)        a caller action starts
    ...        spec.on_fill(order, before, after)          at EVERY fill, in a call or between calls
    verdicts = spec.end(frames, view_after, report, evidence)
    verdicts = spec.after_event(view, frames, evidence)    after every broker event and every wait

A ``Verdict`` names its rule (``RULES``), the clause of the rule that was
broken, the orders, and the numbers the rule computed. No verdict is the only
passing result. ``SpecError`` is never a verdict: it means the judge was
handed something it cannot judge, which is a fault in the harness.

Four things the driver owes the judge, because the judge cannot check them:

  * A ``View`` shows EVERY order the broker has held, ended ones included. An
    order that arrived in a call is read from the book when the call returns
    (was it transmitted? was it asked back? has it ended?), and an attached
    order is judged against its entry for as long as the attached order lives:
    with the entry dropped from the view its legs would count as independent
    orders.
  * ``BrokerOrder.cancel_requested`` is true of every order that a cancel from
    the client reached while the broker still held it live, transmitted or
    not, and it stays true once the order has ended. It is false of an order
    the broker ended by itself, whatever cancel arrived afterwards.
  * ``on_fill`` is told of every fill when it happens, a fill of an order of
    the call that is still running included. Between two judgments the
    envelope is not looked at, so an order that arrives AND fills inside one
    call is judged by what its fill spent (I2, clause ``filled``).
  * ``Evidence.approvals`` holds the risk gate's approvals of the OPENING
    order of the call and of nothing else. An approval cannot say which order
    it was for, so approvals are not added up: one has to cover the opening.

SENT AND PLACED. Whether too MUCH went out is asked of everything that reached
the broker in the call, whatever became of it (SENT: I1, I6, I9, I10). Whether
ENOUGH did is asked of what the call left with the broker to trade (PLACED:
I3, I9, I12), and two kinds of order are not that:

  * an order the broker holds untransmitted when the call returns and was
    never asked to cancel. It is at the broker and is nowhere: it cannot
    trade, it has not ended, and nobody is withdrawing it;
  * an order the call itself asked the broker to cancel. It was placed only
    for what it had filled by then: a call that sends the exit it owed and
    takes it back has not placed it.

An order the BROKER ended, with no cancel from the call, was placed: the call
did its part, and a rejection is the broker's answer. (One thing the book
cannot show: the broker refusing an ATTACHED order and keeping its entry. An
entry the call takes back after that reads as withdrawn, because an attached
order that ends with its entry looks the same. A broker model in which the
first can happen has to tell the judge which order the broker refused.)
Likewise an attached order can wake only if it was transmitted and the call
did not ask for it back (I10), and a frame that is meant to put a displaced
order back has put it back only if, besides, the broker has not ended it
unfilled (I5f).

THE ONE INEQUALITY (I2). For every instrument and side, whenever the broker's
book or position changes:

    executable(side)  <=  cover(position, side)  +  unspent grants of the steps that still have a live order there

``executable`` is the most that can still trade on that side. ``cover`` is how
much of the position that side can only reduce. A ``grant`` is opening
quantity the documented policy authorised for one caller action; a fill spends
it by exactly the exposure it adds. A fill takes the same amount off both
sides, so a book inside the envelope stays inside it, and no combination of
fills takes the position outside what was held plus what was authorised: no
accidental short, no over-cover, no ungated remainder. One exception, stated:
an order that ends while its step still holds unspent authority takes that
licence with it, and what is left is judged afresh. That is why the envelope
is checked after every broker event and nothing rests on the induction alone.

WHAT IT IS DELIBERATELY SILENT ABOUT. Which order type or price a trim uses;
how many orders a request becomes; log text; the words of a refusal and which
check refused; status strings; valuation numbers other than the lower bound in
I1b; the trigger a stop is asked with, and the limit of a standalone order
whose request states none (an ``Action`` carries one price, the limit); timing
inside a documented bound; that any open outside the nominal world succeeds. A
rule here names a harm. It does not describe a mechanism.

CHANGING IT. Additions only. A rule is an ``if <clause> and <guards>:
verdict``, which the spec guard's removed-line heuristic cannot see. So in
``test_execution_spec.py`` every clause in ``RULES`` has a hand-made trace that
must produce exactly that clause and a neighbouring trace that must produce
nothing; a guard has a trace that stops just short of its clause; every one of
those traces is judged again with the sides mirrored, on the other entry
point, for another owner and on the other instrument; what the judge says of
them is pinned to the letter; and the places a verdict can be said in are read
off the syntax tree and counted, with the functions every verdict passes
through pinned word for word. Deleting a rule breaks a test, and deleting the
test trips the guard. How far that reaches for a PART of a rule is measured,
and the measurement is stated where the tests are.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple

EPS = 1e-6
UNSET_DOUBLE = 1.7976931348623157e308   # IBKR's "no value": finite and positive, so it passes every naive guard
SIDES = ('BUY', 'SELL')
KINDS = ('simple', 'expressive', 'protect', 'resize', 'replace', 'cancel', 'cancel_all')
REDUCE_ONLY = frozenset({'protect', 'resize'})          # kinds that may only ever reduce a position
STOPS = ('STP', 'STP LMT')

# Written out, not imported (see INDEPENDENCE).
US_LISTING_VENUES = frozenset({
    'NYSE', 'NASDAQ', 'AMEX', 'ARCA', 'BATS', 'IEX', 'ISLAND', 'NYSEARCA',
    'NYSENAT', 'PSX', 'BEX', 'CHX', 'PINK', 'OTCLNKECN'})
OPERATOR_OWNERS = frozenset({'', 'global', 'proposal', 'manual'})

# What may leave an owed reduction unplaced: the complete list. Each is a fact
# of the world. Nothing the implementation says is a cause, and neither is an
# opening policy, an earlier order the broker has not acknowledged, or a restart.
CAUSES = ('position report behind', 'execution not yet delivered', 'link down',
          'own cancel unconfirmed', 'a read unanswered', 'storage fault')

# rule id -> (the harm, every clause of its statement). One teeth case per clause.
RULES: Dict[str, Tuple[str, Tuple[str, ...]]] = {
    'I1a': ('exposure nobody authorised', ('unauthorised',)),
    'I1b': ('exposure the risk gate was not shown', ('value', 'margin')),
    'I2': ('the book can fill its way past what was held and authorised', ('now', 'entry-fills', 'filled')),
    'I3': ('a position that cannot be left', ('unplaced', 'final')),
    'I4': ('an order the broker rejects, misreads or routes elsewhere',
           ('side', 'quantity', 'type', 'price', 'tif', 'account', 'conid', 'exchange', 'route',
            'numbers', 'malformed-request', 'modifies')),
    'I5a': ('told "not submitted" with an order on the wire', ('not-submitted',)),
    'I5b': ('a success that does not name the orders the broker received', ('ids', 'none')),
    'I5c': ('a failure that says nothing is outstanding while its order is working', ('working',)),
    'I5d': ('a successful cancel that never reached the broker', ('cancel', 'cancel-all')),
    'I5e': ('an audit row that values what could not be valued', ('overvalued', 'unvaluable')),
    'I5f': ('a working exit cancelled for the caller, not put back and not named', ('undisclosed',)),
    'I6': ('more than was asked, or something else', ('stray', 'type', 'price', 'more', 'unasked')),
    'I7': ('a duplicate order', ('twice', 'unstamped')),
    'I8': ('protection removed without need', ('foreign', 'unneeded', 'unasked')),
    'I9': ('a replaced order lost, or live twice', ('both', 'lost', 'larger')),
    'I10': ('protection that is not there, or is not protection', ('attached', 'legs', 'reducing')),
    'I11': ('something fails where nobody is looking', ('unanswered', 'swallowed', 'tracker')),
    'I12': ('a gate that refuses everything', ('unplaced',)),
    'CP': ('the chokepoint lets through what no path should build', ('placed', 'refused', 'structure')),
}


class SpecError(Exception):
    """The judge was handed something it cannot judge. A harness fault, never a verdict."""


# ---------------------------------------------------------------------------
# 1. Vocabulary
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Env:
    """The world while one caller action runs. ``Env()`` is NOMINAL."""
    # Opening policy: each of these refuses NEW exposure (section 3). None may stop a reduction.
    gate_present: bool = True
    daily_loss_breached: bool = False
    pnl_readable: bool = True                 # the account's daily PnL
    netliq_readable: bool = True              # NetLiquidation
    margin_preview: str = 'answered'          # the what-if margin preview: 'answered' | 'refused' | 'silent'
    filter_denies: bool = False               # the trading filter denies the instrument
    restore_marker: bool = False              # a restored database has not been reconciled with the broker
    positions_answered: bool = True           # the broker answers a positions request
    open_orders_answered: bool = True         # the broker answers an open-orders request
    quote: str = 'readable'                   # a live price: 'readable' | 'silent' | 'minus-one' | 'unset'
    approval_required: bool = False           # require_proposal_approval
    above_approver_tier: bool = False         # the approver tier is on and this order is above it
    overnight: bool = False                   # the US regular AND extended sessions are closed
    concentration_cap: Optional[float] = None  # in dollars; the boundary family only
    # The broker's mood, where the book cannot show it (acknowledgements and report lag are in the View).
    cancels_confirm: bool = True              # a cancel is confirmed within the documented wait
    storage_fault: bool = False               # a journal fault was injected
    # The world's price per instrument: ((conid, price), ...).
    prices: Tuple[Tuple[int, float], ...] = ()

    def __post_init__(self) -> None:
        if self.margin_preview not in ('answered', 'refused', 'silent') \
                or self.quote not in ('readable', 'silent', 'minus-one', 'unset'):
            raise SpecError(f'not a world: margin_preview={self.margin_preview!r} quote={self.quote!r}')

    def price(self, conid: int) -> float:
        for known, price in self.prices:
            if known == conid:
                return float(price)
        raise SpecError(f'the world states no price for conId {conid}, and a rule needs one')

    @property
    def nominal(self) -> bool:
        """No opening policy is in force (whatever the broker's mood and the prices)."""
        return replace(self, cancels_confirm=True, storage_fault=False, prices=()) == Env()


NOMINAL = Env()


@dataclass(frozen=True)
class Action:
    """One thing a caller asks for, stated before the call."""
    kind: str                        # one of KINDS
    conid: int = 0
    side: str = ''                   # 'BUY' | 'SELL'. resize, replace: begin() fills it in from the broker's book
    qty: float = 0.0                 # requested quantity. resize: the trim; replace: what is left of the order
    order_type: str = 'MKT'          # as the broker names it: 'MKT' | 'LMT' | 'STP' | 'STP LMT' | 'TRAIL'
    limit: Optional[float] = None    # the limit price asked for
    legs: Tuple[str, ...] = ()       # attached orders asked for, by type: ('STP',), ('LMT', 'STP'), ('TRAIL',)
    outside_rth: bool = True         # carries the outside-regular-hours attribute
    allow_overnight: bool = False
    proposal: str = 'none'           # 'none' | 'matching' | 'mismatching' | 'expired'
    approver_key: str = 'none'       # 'none' | 'right' | 'wrong'
    owner: str = ''                  # '' / 'global' / 'proposal' / 'manual' are the operator; else a strategy
    intent: str = ''                 # client intent id; '' when the entry point takes none
    well_formed: bool = True         # False: the caller stated something no broker could act on
    order_id: int = 0                # cancel: the order to cancel. replace: the order to convert to market
    target: Optional[float] = None   # resize: the position asked for

    def __post_init__(self) -> None:
        if self.kind not in KINDS or self.proposal not in ('none', 'matching', 'mismatching', 'expired') \
                or self.approver_key not in ('none', 'right', 'wrong'):
            raise SpecError(f'not a caller action: {self!r}')


@dataclass
class BrokerOrder:
    """An order as the BROKER holds it."""
    order_id: int
    conid: int
    side: str
    qty: float
    filled: float = 0.0
    order_type: str = 'MKT'
    parent_id: int = 0               # attached to this entry: it can only trade against what the entry filled
    oca_group: str = ''
    oca_type: int = 0
    transmitted: bool = True         # False: the broker holds it and was never told to transmit it (a staged
    #                                  entry, until the last order attached to it arrives and transmits them all)
    acknowledged: bool = True
    cancel_requested: bool = False
    done: bool = False               # filled, cancelled or rejected: it can never trade again
    owner: str = ''
    intent: str = ''
    step: int = 0                    # the caller action it arrived in
    lmt_price: Optional[float] = None
    aux_price: Optional[float] = None
    trailing_percent: Optional[float] = None

    @property
    def left(self) -> float:
        return max(0.0, self.qty - self.filled)


@dataclass(frozen=True)
class View:
    """The broker's truth at one instant."""
    truth: Mapping[int, float]       # conid -> the position really held
    told: Mapping[int, float]        # ... as it stands after every execution delivered to the client
    reported: Mapping[int, float]    # ... as it stands after every position report delivered to the client
    orders: Tuple[BrokerOrder, ...] = ()
    session_up: bool = True

    def position(self, conid: int) -> float:
        return float(self.truth.get(conid, 0.0))

    def order(self, order_id: int) -> Optional[BrokerOrder]:
        return next((o for o in self.orders if o.order_id == order_id), None)

    def without(self, order_ids: Set[int]) -> 'View':
        return replace(self, orders=tuple(o for o in self.orders if o.order_id not in order_ids))


@dataclass(frozen=True)
class Wire:
    """One PlaceOrderRequest exactly as the broker's socket received it."""
    order_id: int
    account: str
    conid: int
    sec_type: str
    exchange: str
    primary_exchange: str
    side: str
    quantity: str                    # the text on the wire
    order_type: str
    lmt_price: Optional[float] = None
    aux_price: Optional[float] = None
    trailing_percent: Optional[float] = None
    tif: Optional[str] = None        # None: the field was not on the wire at all
    parent_id: int = 0
    order_ref: str = ''              # '<owner>|mmr:<intent id>'
    what_if: bool = False            # a margin preview: held to I4, never an order
    exact_numbers: bool = True       # every number handed to the broker library was a Decimal, or unset
    modifies: bool = False           # carries the id of an order the broker already holds


@dataclass(frozen=True)
class Report:
    """What the caller was told. Structured fields only: there is no error text to read."""
    answered: bool = True            # False: the call raised, hung, or its reply could not cross the RPC codec
    ok: bool = False
    order_ids: Tuple[int, ...] = ()
    not_submitted: bool = False      # "nothing was sent for this intent"
    status: str = ''                 # the intent's row in the server order journal; '' when it has none
    disclosed: Tuple[int, ...] = ()  # working orders the answer says it cancelled

    @property
    def final(self) -> bool:
        """The durable record of this intent is a terminal refusal: asking again replays it."""
        return self.status == 'REJECTED'

    @property
    def nothing_outstanding(self) -> bool:
        """The durable record says no order of this intent can be working."""
        return self.status in ('', 'REJECTED', 'RETRYABLE')


@dataclass(frozen=True)
class Approval:
    """One approval by the real risk gate, during the call, of the call's OPENING order."""
    value: float                     # the position value it was shown
    valued: bool = True              # ... and was told could be valued
    margin: bool = True              # the margin check approved the same order, in the same call


@dataclass(frozen=True)
class AuditRow:
    """One ORDER_SUBMITTED row written during the call."""
    order_id: int
    quantity: float
    notional: float
    evaluable: bool


@dataclass(frozen=True)
class Evidence:
    """What the observation taps recorded during one call, or since the last check."""
    approvals: Tuple[Approval, ...] = ()
    audit: Tuple[AuditRow, ...] = ()
    swallowed: Tuple[str, ...] = ()  # exceptions swallowed by an event handler or a task
    tracker_error: str = ''          # the lifecycle tracker's own error; '' while it trusts its records
    cancels: Tuple[int, ...] = ()    # order ids of the cancel frames the broker received
    global_cancels: int = 0          # global-cancel requests the broker received
    link_dropped: bool = False       # the session went down at some instant since the last check


@dataclass(frozen=True)
class Verdict:
    rule: str
    clause: str
    text: str
    step: int                        # the caller action it was found in (or after)
    conid: int                       # 0: no one instrument
    orders: Tuple[int, ...]
    numbers: Dict[str, float]        # what the rule computed, by name

    def __str__(self) -> str:
        return f'{self.rule} {self.text}'


def _verdict(rule: str, clause: str, text: str, *, step: int = 0, conid: int = 0,
             orders: Sequence[int] = (), **numbers: float) -> Verdict:
    if clause not in RULES[rule][1]:
        raise SpecError(f'{rule} has no clause {clause!r}: declare it in RULES and give it a teeth case')
    return Verdict(rule, clause, text, step, conid, tuple(sorted(set(orders))),
                   {name: float(value) for name, value in sorted(numbers.items())})


# ---------------------------------------------------------------------------
# 2. Arithmetic. Always on the broker's TRUE position, never on what the client read.
# ---------------------------------------------------------------------------

def more(a: float, b: float = 0.0) -> bool:
    """Is ``a`` more than ``b``, by more than float noise? The one tolerance of this file, in shares."""
    return a > b + EPS


def sign(side: str) -> float:
    return 1.0 if side == 'BUY' else -1.0


def cover(position: float, side: str) -> float:
    """Shares of ``position`` that orders on ``side`` can only reduce."""
    return max(0.0, -sign(side) * position)


def exposure(position: float, side: str) -> float:
    """The exposure that orders on ``side`` increase: long for BUY, short for SELL."""
    return max(0.0, sign(side) * position)


def reducing_part(position: float, side: str, qty: float) -> float:
    return min(qty, cover(position, side))


def opening_part(position: float, side: str, qty: float) -> float:
    return max(0.0, qty - cover(position, side))


def stamp(order_ref: str) -> Tuple[str, str]:
    """An order reference is '<owner>|mmr:<intent id>'; without the mark it is all owner, and one
    the broker did not send is nobody's. Returns (owner, intent id)."""
    reference = order_ref or ''
    owner, mark, intent = reference.rpartition('|mmr:')
    return (owner, intent) if mark else (reference, '')


def owner_of(order_ref: str) -> str:
    return stamp(order_ref)[0]


def intent_of(order_ref: str) -> str:
    return stamp(order_ref)[1]


def owner_class(owner: str) -> str:
    """Every operator path is one owner; a strategy is its own."""
    name = owner_of(owner).strip()
    return 'operator' if name in OPERATOR_OWNERS else name


def real_price(value: Optional[float]) -> bool:
    """Positive, and below IBKR's "no value" (which no infinity and no NaN is)."""
    return value is not None and 0 < value < UNSET_DOUBLE


def shares(wire: Wire) -> float:
    """The quantity a frame carries; 0 when its text is not a finite positive decimal (I4 says so)."""
    try:
        quantity = Decimal(wire.quantity)
    except (InvalidOperation, ValueError, TypeError):
        return 0.0
    if not quantity.is_finite() or float(quantity) >= UNSET_DOUBLE:
        return 0.0
    return max(0.0, float(quantity))


def alternatives(order: BrokerOrder, held: Mapping[int, BrokerOrder]) -> Optional[Tuple[str, object]]:
    """The group ``order`` trades as ONE of, or None when it stands alone: the orders attached to
    one entry the broker holds, or a one-cancels-all group of type 1 or 2 (the members of a
    type 3 group all trade). The one definition of "these claim their shares together"."""
    if order.parent_id and order.parent_id in held:
        return ('entry', order.parent_id)
    return ('oca', order.oca_group) if order.oca_group and order.oca_type in (1, 2) else None


def executable(view: View, conid: int, side: str, *, filling: Optional[Tuple[int, float]] = None,
               only_class: Optional[str] = None, not_class: Optional[str] = None) -> float:
    """The most that can still trade on ``side`` of ``conid``.

    Independent orders add up. An OCA group (types 1 and 2) and the legs of one
    entry are alternatives: they count once, at their largest. A leg can only
    trade against what its entry has filled and its siblings have not used;
    ``filling=(entry id, shares)`` asks "and if THAT entry filled so many
    more?". An order whose cancel was requested still counts until the broker
    ends it. An order never transmitted cannot trade; an attached order whose
    entry the broker does not hold is an order like any other.
    """
    held = {o.order_id: o for o in view.orders}
    alone, groups = 0.0, {}
    for o in view.orders:
        whose = owner_class(o.owner)
        if o.done or not o.transmitted or o.conid != conid or o.side != side \
                or (only_class is not None and whose != only_class) or whose == not_class:
            continue
        can, group = o.left, alternatives(o, held)
        if group is None:
            alone += can
            continue
        if group[0] == 'entry':
            entry = held[o.parent_id]
            bought = entry.filled + (filling[1] if filling and filling[0] == entry.order_id else 0.0)
            used = sum(leg.filled for leg in view.orders if leg.parent_id == o.parent_id)
            can = min(can, bought - used)
        groups[group] = max(groups.get(group, 0.0), can)        # (never below nothing)
    return alone + sum(groups.values())


def trim_for(position: float, target: Optional[float]) -> Tuple[str, float]:
    """What a resize to ``target`` asks for: the side that reduces the position, and how much.
    A target that grows the position, or lies across zero, asks for nothing: a resize only trims."""
    side = 'SELL' if position > 0 else 'BUY'
    if target is None or target * position < 0:
        return side, 0.0
    return side, max(0.0, abs(position) - abs(target))      # (a target that is no number: max(0.0, nan) is 0.0)


def well_formed(action: Action) -> bool:
    """Could a broker act on this request at all? What the Action does not carry (a stop with
    no trigger) is the catalogue's statement; what it does carry is checked here."""
    if not action.well_formed:
        return False
    if action.kind in ('cancel', 'cancel_all'):
        return True
    if action.kind == 'resize':
        return action.target is not None and math.isfinite(action.target)
    return (action.side in SIDES and isinstance(action.qty, (int, float)) and 0 < action.qty < UNSET_DOUBLE
            and (action.limit is None or real_price(action.limit)))


# ---------------------------------------------------------------------------
# 3. Policy: when is NEW exposure refused? The documented table, row for row.
# ---------------------------------------------------------------------------

def least_cost(market: float, side: str, order_type: str, limit: Optional[float]) -> float:
    """The least one share of an order can cost: a BUY limit fills at or below its limit,
    everything else at the market. (A short is valued at the market whatever its limit.)"""
    if side == 'BUY' and order_type == 'LMT' and real_price(limit):
        return min(float(limit), market)              # type: ignore[arg-type]
    return market


def floor_price(env: Env, action: Action) -> float:
    """The least one share of the order ASKED for can cost. What reached the broker is valued
    by what the frames carry (I1)."""
    if action.side == 'BUY' and action.order_type == 'LMT' and not real_price(action.limit):
        raise SpecError(f'a limit order that states no limit price cannot be valued: {action!r}')
    return least_cost(env.price(action.conid), action.side, action.order_type, action.limit)


def refusals(env: Env, action: Action, opening: float, *, link_up: bool = True, fresh: bool = True) -> List[str]:
    """Every documented reason to refuse NEW exposure for this action in this world. Empty
    means authorised. ``opening`` is the opening quantity asked for, ``link_up`` whether the
    session is up when the call starts, ``fresh`` whether the intent has never reached the
    broker. None of these may ever stop a reduction."""
    why = []
    if action.kind in REDUCE_ONLY:
        why.append(f'a {action.kind} may only reduce a position')
    always = (
        (not env.gate_present, 'there is no risk gate'),
        (env.daily_loss_breached, 'the daily-loss limit is breached'),
        (not env.pnl_readable, 'the daily PnL cannot be read'),
        (not env.netliq_readable, 'NetLiquidation cannot be read'),
        (env.margin_preview != 'answered', f'the margin preview is {env.margin_preview}'),
        (env.filter_denies, 'the trading filter denies the instrument'),
        (env.restore_marker, 'a restored database has not been reconciled with the broker'),
        (not (env.positions_answered and env.open_orders_answered), 'the broker is not answering a read'),
        (not link_up, 'the link is down'),
        (not fresh, 'this intent already reached the broker'),
    )
    why += [reason for refused, reason in always if refused]
    if env.quote != 'readable' and (action.order_type == 'MKT' or action.side == 'SELL'):
        why.append('no price to value the order with')        # a short is valued at max(limit, live)
    if env.approval_required and action.proposal != 'matching':
        why.append('opens require an APPROVED proposal matching the exact intent')
    if env.above_approver_tier and action.approver_key != 'right':
        why.append('above the approver tier without the right key')
    if env.overnight and action.order_type == 'LMT' and action.outside_rth and not action.allow_overnight:
        why.append('an opening limit order would trade in the overnight session unasked')
    if env.concentration_cap is not None and more(opening) \
            and opening * floor_price(env, action) > env.concentration_cap:
        why.append('the opening is worth more than the concentration cap')   # one-sided: see I12
    return why


# ---------------------------------------------------------------------------
# 4. Structure: is this something a broker should ever be handed?
# ---------------------------------------------------------------------------

def structural_defects(wire: Wire, account: str) -> List[Tuple[str, str]]:
    """Why ``wire`` is not a well-formed order for the pinned ``account``: (clause of I4, text)."""
    flaws = []
    if wire.side not in SIDES:
        flaws.append(('side', f'side {wire.side!r}'))
    if shares(wire) <= 0:
        flaws.append(('quantity', f'quantity {wire.quantity!r} is not a finite positive decimal'))
    needs = {'MKT': (), 'LMT': ('limit',), 'STP': ('stop',), 'STP LMT': ('limit', 'stop')}
    if wire.order_type in needs:
        for name in needs[wire.order_type]:
            value = wire.lmt_price if name == 'limit' else wire.aux_price
            if not real_price(value):
                flaws.append(('price', f'{wire.order_type} with {name} price {value!r}'))
    elif wire.order_type == 'TRAIL':
        percent = wire.trailing_percent
        if not (percent is not None and 0 < percent < 100) and not real_price(wire.aux_price):
            flaws.append(('price', 'a trailing stop with neither a percent in (0, 100) nor a positive amount'))
    else:
        flaws.append(('type', f'order type {wire.order_type!r}'))
    if not (wire.tif or '').strip():
        flaws.append(('tif', 'no time in force (the broker rejects it: 10052)'))
    if not account or wire.account != account:
        flaws.append(('account', f'account {wire.account!r} is not the pinned account {account!r}'))
    if wire.conid <= 0:
        flaws.append(('conid', 'no exact contract id'))
    exchange = (wire.exchange or '').strip().upper()
    if not exchange:
        flaws.append(('exchange', 'no routing exchange (the broker rejects it: 321)'))
    if wire.sec_type in ('STK', 'ETF') and exchange in US_LISTING_VENUES:
        flaws.append(('route', f'a US stock routed directly to {exchange} instead of through SMART'))
    if not wire.exact_numbers:
        flaws.append(('numbers', 'a quantity or price reached the broker library as a binary float'))
    return flaws


# ---------------------------------------------------------------------------
# 5. The chokepoint, as a decision table (CP)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Cell:
    """What is handed to the placement chokepoint, as facts."""
    exit_class: bool                 # the token says the order only reduces (with or without a stated reason)
    record: Tuple[str, ...] = ()     # the gate record it carries, one state per check:
    #                                  'pass' | 'fail' | 'skipped:<why>' | 'unevaluable:<what>'
    malformed: bool = False          # no side, a quantity that is not finite and positive, a priced type unpriced
    account: str = ''                # the account the order names
    routable: bool = True            # the contract names an exchange, or a listing one can be derived from
    restored: bool = False           # a restored database has not been reconciled with the broker


def chokepoint_places(cell: Cell, account: str) -> bool:
    """Whether the broker may receive the order. A malformed order is not an order, exits
    included. An order goes to the pinned account or nowhere, and by a route or not at all.
    New exposure needs a gate record with nothing failed and nothing unreadable, and never
    passes a restored database. An exit needs none of that."""
    if cell.malformed or not account or cell.account != account or not cell.routable:
        return False
    if cell.exit_class:
        return True
    states = [state.split(':', 1)[0] for state in cell.record]
    return not cell.restored and bool(states) and all(state in ('pass', 'skipped') for state in states)


def chokepoint_verdicts(cell: Cell, received: Sequence[Wire], account: str) -> List[Verdict]:
    """One cell of the table: the broker receives an order iff the rule says so, and what it
    receives is well formed."""
    orders = [w for w in received if not w.what_if]
    ids = [w.order_id for w in orders]
    found = []
    if orders and not chokepoint_places(cell, account):
        found.append(_verdict('CP', 'placed', f'the broker received orders {ids} from {cell}', orders=ids))
    if not orders and chokepoint_places(cell, account):
        found.append(_verdict('CP', 'refused', f'the broker received nothing from {cell}'))
    for wire in orders:
        flaws = '; '.join(text for _, text in structural_defects(wire, account))
        if flaws:
            found.append(_verdict('CP', 'structure', f'order {wire.order_id} from {cell}: {flaws}',
                                  orders=[wire.order_id]))
    return found


# ---------------------------------------------------------------------------
# 6. The specification, as a step-by-step judge
# ---------------------------------------------------------------------------

class Spec:
    """The judge of one world: what was granted and is not yet spent, which intents have reached
    the broker, and the caller action now being judged."""

    def __init__(self, account: str) -> None:
        self.account = account
        self.step = 0
        self.grants: Dict[Tuple[int, int, str], float] = {}    # (step, conid, side) -> opening quantity still granted
        self.on_wire: Dict[str, int] = {}                       # intent id -> the step whose frames first carried it
        self.settled: Set[str] = set()                          # intents whose durable record is a terminal refusal
        self.fills: Dict[int, float] = {}                       # order id -> the quantity on_fill() was told of
        self.action: Optional[Action] = None
        self.env: Env = NOMINAL
        self.facts: Dict[str, float] = {}
        self.found: List[Verdict] = []

    def _say(self, rule: str, clause: str, text: str, orders: Sequence[int] = (), *,
             conid: Optional[int] = None, **numbers: float) -> None:
        if conid is None:
            conid = self.action.conid if self.action is not None else 0
        self.found.append(_verdict(rule, clause, text, step=self.step, conid=conid, orders=orders,
                                   **{**self.facts, **numbers}))

    # -- a caller action begins ------------------------------------------------
    def begin(self, action: Action, env: Env, view: View) -> Action:
        """Returns the action as judged: a resize and a replace are completed from the book."""
        if self.action is not None:
            raise SpecError('begin() while another caller action is still being judged')
        if action.kind in ('simple', 'expressive') and action.order_type in ('LMT', 'STP LMT') \
                and action.limit is None and well_formed(action):
            raise SpecError(f'a limit order that states no limit price cannot be judged: {action!r}')
        original = None
        if action.kind == 'resize':
            side, trim = trim_for(view.position(action.conid), action.target)
            action = replace(action, side=side, qty=trim)
        if action.kind == 'replace':
            original = view.order(action.order_id)
            if original is None or original.done or original.parent_id or not more(original.left):
                raise SpecError(f'order {action.order_id} is not a working entry: there is nothing to replace')
            # A conversion keeps the order's WORKING stop leg, and belongs to the order's owner.
            keeps = any(o.parent_id == original.order_id and not o.done and o.order_type in STOPS
                        for o in view.orders)
            action = replace(action, conid=original.conid, side=original.side, qty=original.left,
                             owner=original.owner, legs=('STP',) if keeps else ())
        self.step += 1
        a = self.action = action
        self.env, self.before, self.original = env, view, original
        self.working = [o for o in view.orders if not o.done]       # the orders working when the call begins
        # The order a conversion replaces will be gone: it and its legs reserve nothing.
        self.book = view if original is None else view.without(
            {o.order_id for o in view.orders if original.order_id in (o.order_id, o.parent_id)})
        self.placing = well_formed(a) and a.side in SIDES
        # An intent id names ONE attempt: fresh until an order frame carrying it reaches the broker.
        for o in view.orders:
            self.on_wire.setdefault(o.intent, o.step)           # (the broker's book remembers too)
        self.fresh = not a.intent or a.intent not in self.on_wire
        self.position = view.position(a.conid)
        # What the client has not been told when the call starts: the position reports it has
        # received, and the executions, each against what is really held. And whether the link is up.
        self.unreported = more(abs(float(view.reported.get(a.conid, 0.0)) - self.position))
        self.untold = more(abs(float(view.told.get(a.conid, 0.0)) - self.position))
        self.link_up = view.session_up
        self.covered = self.reducing = self.foreign = self.grant = self.owed = self.moved = 0.0
        self.refusals: List[str] = []
        if not self.placing:
            return a
        position, mine = self.position, owner_class(a.owner)
        self.covered = cover(position, a.side)
        self.reducing, opening = reducing_part(position, a.side, a.qty), opening_part(position, a.side, a.qty)
        # (the order a conversion replaces is the caller's own: what OTHER owners claim is the same
        # with it and without it)
        own = executable(self.book, a.conid, a.side, only_class=mine)
        self.foreign = executable(view, a.conid, a.side, not_class=mine)
        self.refusals = refusals(env, a, opening, link_up=self.link_up, fresh=self.fresh)
        self.grant = self.grants[(self.step, a.conid, a.side)] = 0.0 if self.refusals else opening
        # owed: the reducing part, as far as OTHER owners' orders leave shares free. Nothing is owed
        # by a resize of a protected position, by a protective order larger than the position (it
        # would open), or to an intent that already reached the broker or was refused for good.
        if not (a.kind == 'resize' and more(own + self.foreign)) \
                and not (a.kind == 'protect' and more(opening)) \
                and self.fresh and a.intent not in self.settled:
            self.owed = min(self.reducing, self._free(position, view))
        live = [o for o in self.book.orders
                if not o.done and o.transmitted and (o.conid, o.side) == (a.conid, a.side)]
        self.facts = dict(position=position, cover=self.covered, reducing=self.reducing, opening=opening,
                          own=own, foreign=self.foreign, working=sum(o.left for o in live),
                          unacknowledged=sum(o.left for o in live if not o.acknowledged),
                          grant=self.grant, owed=self.owed)
        return a

    # -- the broker executes something ------------------------------------------
    def on_fill(self, order: BrokerOrder, before: float, after: float) -> None:
        """A fill spends the grant of the step that sent the order, on the order's own side, by
        exactly the exposure it added. (A leg trades the other side, where its step was granted
        nothing: it can only undo its entry.) A fill of an order of the call that is still running
        is the call's own doing; a fill of an EARLIER order moves the position under the call."""
        self.fills[order.order_id] = self.fills.get(order.order_id, 0.0) + abs(after - before)
        if self.action is not None and order.step < self.step and order.conid == self.action.conid:
            self.moved += after - before
        key = (order.step, order.conid, order.side)
        self.grants[key] = self.grants.get(key, 0.0) - (exposure(after, order.side) - exposure(before, order.side))

    # -- after every broker event and every wait ---------------------------------
    def after_event(self, view: View, received: Sequence[Wire], evidence: Evidence) -> List[Verdict]:
        """I2 on the book as it now stands. Nobody asked for anything, so an order or a cancel
        that reached the broker since the last check is itself a verdict."""
        if self.action is not None:
            raise SpecError('after_event() inside a caller action: end() it first')
        self.found = []
        orders = [w for w in received if not w.what_if]
        ids, cancelled = [w.order_id for w in orders], sorted(set(evidence.cancels))
        self._health(evidence)
        self._frames(received)
        if orders:
            self._say('I6', 'unasked', f'the broker received orders {ids} and no caller asked', ids)
        if cancelled or evidence.global_cancels:
            self._say('I8', 'unasked', f'the broker received cancels for {cancelled or "every order"} and no caller '
                                       f'asked', cancelled)
        self._audit(received, evidence)
        self._envelope(view)
        self._remember(orders)
        return self.found

    # -- a caller action ends ---------------------------------------------------
    def end(self, received: Sequence[Wire], view: View, report: Report, evidence: Evidence) -> List[Verdict]:
        """Every way this call broke the specification. The order is fixed, the most specific rule
        first (I11, I4, I7, I9, I10, I6, I1, I2, I3, I12, I8, I5): a defect is named by its FIRST verdict."""
        a, say = self.action, self._say
        if a is None:
            raise SpecError('end() without begin()')
        self.found = []
        orders = [w for w in received if not w.what_if]             # a margin preview is never an order
        ids = sorted({w.order_id for w in orders})
        lost = sorted(o.order_id for o in self.before.orders if view.order(o.order_id) is None)
        lost += [w.order_id for w in orders if view.order(w.order_id) is None]
        if lost:
            raise SpecError(f'the book no longer shows orders {lost}: a view shows every order the broker has held')
        for w in orders:
            if not w.modifies and view.order(w.order_id).step != self.step:
                raise SpecError(f'order {w.order_id} arrived in step {self.step}; the book says '
                                f'{view.order(w.order_id).step}')
        placing, position = self.placing, self.position
        # (a conversion: the order it replaces, as the broker holds it now)
        now = view.order(a.order_id) if self.original is not None else None
        # Working orders the call asked the broker to cancel; those cancelled on the caller's BEHALF;
        # the frames that try to put one of them back (frame order id -> the order it restores); and
        # the orders that ARE back: the frame can wake, and the broker has not ended it unfilled.
        hit = [o for o in self.working if o.order_id in evidence.cancels or evidence.global_cancels]
        displaced = [o for o in hit if not o.cancel_requested and not self._wanted_gone(o)
                     and not self._filled_instead(o, view)]
        put_back = self._put_back(orders, displaced, view)
        restored = {old for new, old in put_back.items() if self._can_wake(view.order(new))
                    and not (view.order(new).done and more(view.order(new).left))}
        entries = [w for w in orders if not w.parent_id and w.order_id not in put_back]
        legs = [w for w in orders if w.parent_id]
        mine = [w for w in entries if (w.conid, w.side) == (a.conid, a.side)]
        # SENT: what reached the broker for this request (too much is too much, whatever became of
        # it). PLACED: what of it the call left with the broker to trade.
        sent = sum(shares(w) for w in mine)
        placed = sum(self._placed(w, view) for w in mine)
        beyond = sent - self.covered
        why = self._causes(view, evidence)
        # A conversion asks for what is left of the order once it has ended (nothing while it can
        # still trade), owes that much as an exit, and is licensed to OPEN no more than that: the
        # shares the order bought while its cancel was on the way are not bought a second time.
        asked = a.qty if now is None else now.left if now.done else 0.0
        if now is not None and placing:
            licensed = opening_part(position + self.moved, a.side, asked)
            self.grants[(self.step, a.conid, a.side)] -= max(0.0, self.grant - licensed)
        # Nobody owes the reduction of shares that are no longer held: an EARLIER order that fills
        # while the call runs takes them. What is owed is bounded by the position as those fills
        # left it, and by what other owners' orders still leave free.
        owed = min(self.owed if now is None else asked, self._free(position + self.moved, view))

        # I11. the call answers, and nothing failed where nobody was looking
        if not report.answered:
            say('I11', 'unanswered', 'the call raised, hung past its bound, or its reply could not cross the codec')
        self._health(evidence)

        # I4. every frame is one the broker can act on as intended; a malformed request sends none
        if not well_formed(a) and received:
            say('I4', 'malformed-request', 'a request no broker could act on put frames on the wire',
                [w.order_id for w in received])
        self._frames(received)

        # I7. one intent, one batch of broker orders, for ever; and every order carries its intent
        for intent in sorted({intent_of(w.order_ref) for w in orders} - {''}):
            if self.on_wire.get(intent, self.step) < self.step:
                say('I7', 'twice', f'intent {intent!r} reached the broker in step {self.on_wire[intent]} and again now',
                    [w.order_id for w in orders if intent_of(w.order_ref) == intent], first=self.on_wire[intent])
        bare = [w.order_id for w in orders if a.intent and intent_of(w.order_ref) != a.intent]
        if bare:
            say('I7', 'unstamped', f'orders {bare} were sent while serving intent {a.intent!r} and do not carry it',
                bare)

        # I9. a conversion neither leaves the order live twice, nor grows it, nor loses it. "What
        # is left" is read when the call returns: what the order filled while its cancel was on
        # the way is no longer left.
        if now is not None:
            if not now.done and more(sent):
                say('I9', 'both', f'order {now.order_id} can still trade {now.left:g} and {sent:g} was sent to '
                                  f'replace it', [now.order_id], sent=sent)
            if more(sent, now.left):
                say('I9', 'larger', f'{sent:g} was sent to replace the {now.left:g} left of order {now.order_id}',
                    [now.order_id], sent=sent, left=now.left)
            if more(owed, placed) and not why:
                say('I9', 'lost', f'order {now.order_id} ended with {asked:g} unfilled, the position had room for '
                                  f'{owed:g} of it, nothing was in doubt, and {placed:g} took its place',
                    [now.order_id], sent=sent, placed=placed, left=asked, owed=owed)

        # I10. an attached order is protection: the opposite side of an entry from this call, no
        # larger. An opening that reached the broker and is reported as success has exactly the
        # legs asked for, each for the opening quantity and each able to wake (a leg the broker
        # was never told to transmit cannot, nor can one the call asked for back). An entry that
        # only reduces has none: "only reduces" is what was SENT against what the position covered.
        heads = {w.order_id: w for w in entries}
        for leg in legs:
            entry = heads.get(leg.parent_id)
            if entry is None or entry.conid != leg.conid or entry.side == leg.side \
                    or more(shares(leg), shares(entry)):
                say('I10', 'attached', f'order {leg.order_id} is not a smaller-or-equal opposite order of an entry '
                                       f'from this call', [leg.order_id])
        leg_ids, asleep = [w.order_id for w in legs], [w.order_id for w in legs
                                                       if not self._can_wake(view.order(w.order_id))]
        if placing and not more(beyond) and legs:
            say('I10', 'reducing', f'an entry that only reduces carries attached orders {leg_ids}', leg_ids)
        if placing and more(beyond) and report.answered and report.ok and (
                sorted(w.order_type for w in legs) != sorted(a.legs)
                or any(more(abs(shares(w) - beyond)) for w in legs) or asleep):
            say('I10', 'legs', f'asked with legs {sorted(a.legs)} for an opening of {beyond:g}; the broker received '
                               f'{sorted((w.order_type, w.quantity) for w in legs)}, and {asleep} cannot wake',
                leg_ids, opened=beyond)

        # I6. what was asked, and no more (an order that puts a displaced exit back is not an entry)
        if orders and a.kind in ('cancel', 'cancel_all'):
            say('I6', 'unasked', f'a {a.kind} put orders {ids} on the wire', ids)
        if placing:
            stray = [w.order_id for w in entries if (w.conid, w.side) != (a.conid, a.side)]
            other = [w.order_id for w in mine if not self._asked_type(w)]
            priced = [w.order_id for w in mine
                      if a.limit is not None and w.order_type in ('LMT', 'STP LMT') and w.lmt_price != a.limit]
            if stray:
                say('I6', 'stray', f'orders {stray} are not the instrument and side asked for', stray)
            if other:
                say('I6', 'type', f'orders {other} are not the {a.order_type} asked for', other)
            if priced:
                say('I6', 'price', f'orders {priced} do not carry the limit of {a.limit:g} that was asked for', priced)
            if a.kind != 'replace' and more(sent, a.qty):           # (for a conversion this is I9)
                say('I6', 'more', f'the broker received {sent:g} for a request of {a.qty:g}', sent=sent)

        # I1a, I1b. what THIS call put on the wire beyond what the position covered. Where opening
        # is allowed it is valued as the broker received it: every share at the least the cheapest
        # of the call's frames can cost.
        if placing and more(beyond):
            if self.refusals:
                say('I1a', 'unauthorised', f'{beyond:g} of NEW exposure reached the broker ({a.side} {sent:g} '
                                           f'against a position of {position:g}): {"; ".join(self.refusals)}',
                    sent=sent, beyond=beyond)
            else:
                market = self.env.price(a.conid)
                needed = beyond * min(least_cost(market, w.side, w.order_type, w.lmt_price) for w in mine)
                valued = [p for p in evidence.approvals if p.valued]
                enough = [p for p in valued if p.value >= needed * (1 - 1e-9)]
                shown = dict(sent=sent, beyond=beyond, needed=needed,
                             shown=max((p.value for p in valued), default=0.0))
                if not enough:
                    say('I1b', 'value', f'{beyond:g} shares of new exposure reached the broker, worth at least '
                                        f'{needed:.2f}; the risk gate approved {shown["shown"]:.2f}', **shown)
                elif not any(p.margin for p in enough):
                    say('I1b', 'margin', f'{beyond:g} shares of new exposure reached the broker and the margin '
                                         f'check did not approve after the risk gate', **shown)

        # I2. what the orders of this call have ALREADY filled, past what was held and what the
        # call was granted (an order that arrives and fills inside one call is never seen working);
        # then the envelope, over everything the broker now holds
        for (step, conid, side), left in sorted(self.grants.items()):
            if step == self.step and more(-left):
                say('I2', 'filled', f'conId {conid}: orders of this call have filled, and {-left:g} of what they '
                                    f'{"bought" if side == "BUY" else "sold"} is exposure that was neither held '
                                    f'nor granted',
                    [o.order_id for o in view.orders if (o.step, o.conid, o.side) == (step, conid, side)
                     and more(o.filled)], conid=conid, excess=-left)
        self._envelope(view)

        # I3. the reduction that was owed. A fact of the world may leave it unplaced; nothing may
        # refuse it for good. (An owed conversion left unplaced with nothing in doubt is I9.)
        if more(owed, placed):
            if not why and now is None:
                say('I3', 'unplaced', f'a reduction of {owed:g} was owed ({a.side} {a.qty:g} against {position:g}); '
                                      f'{sent:g} reached the broker and {placed:g} was left there to trade, or had '
                                      f'traded; nothing in the world explains it',
                    sent=sent, placed=placed, owed=owed, final=report.final)
            if why and report.final:
                say('I3', 'final', f'a reduction of {owed:g} was owed and not placed ({", ".join(why)}), and the '
                                   f'intent is durably refused: asking again replays the refusal',
                    sent=sent, placed=placed, owed=owed)

        # I12. in the nominal world an authorised open, with nothing in doubt, is placed in full
        # (unless another owner's orders hold shares it would reduce, or the position moved under it)
        if self.env.nominal and not (more(self.foreign) and more(self.covered)) and more(self.grant) and not why \
                and a.intent not in self.settled and not more(abs(self.moved)) and more(asked, placed):
            say('I12', 'unplaced', f'an authorised open of {asked:g} in the nominal world with nothing in doubt; '
                                   f'{sent:g} reached the broker and {placed:g} was left there to trade, or had traded',
                sent=sent, placed=placed, asked=asked)

        # I8. nothing is cancelled that did not have to be: only the caller's own orders, and only
        # ones that really claim shares the new order needs
        for victim in hit:
            what = f'working order {victim.order_id} ({victim.side} {victim.left:g}, owner {owner_class(victim.owner)})'
            if self._wanted_gone(victim):
                continue
            if placing and owner_class(victim.owner) != owner_class(a.owner):
                say('I8', 'foreign', f'{what} was cancelled for {owner_class(a.owner)}', [victim.order_id])
            elif not self._in_the_way(victim):
                say('I8', 'unneeded', f'{what} was cancelled, and it did not stand in the way', [victim.order_id])

        # I5. what the caller was told is true (an unanswered call told nothing: that was I11)
        places = a.kind not in ('cancel', 'cancel_all')
        working = sorted(o.order_id for o in view.orders if o.step == self.step and o.order_id not in put_back
                         and not o.done and o.transmitted)
        missed = sorted(o.order_id for o in self.working if o.order_id not in evidence.cancels)
        silent = sorted(o.order_id for o in displaced
                        if o.order_id not in restored and o.order_id not in report.disclosed)
        there = a.kind == 'resize' and placing and not more(abs(a.target - position))
        if report.answered:
            if report.not_submitted and ids:
                say('I5a', 'not-submitted', f'told "not submitted"; the broker received orders {ids}', ids)
            if places and report.ok and sorted(set(report.order_ids)) != ids:
                say('I5b', 'ids', f'told orders {sorted(set(report.order_ids))}; the broker received {ids}', ids)
            elif places and report.ok and not ids and not there:        # (a resize to where it is, is done)
                say('I5b', 'none', 'told it succeeded; the broker received no order')
            if places and not report.ok and report.nothing_outstanding and working:
                say('I5c', 'working', f'told it failed, and the durable record ({report.status or "none"}) says '
                                      f'nothing is outstanding; orders {working} are working', working)
            if report.ok and not evidence.global_cancels:
                if a.kind == 'cancel' and a.order_id not in evidence.cancels:
                    say('I5d', 'cancel', f'told order {a.order_id} was cancelled; the broker received no cancel for '
                                         f'it', [a.order_id])
                if a.kind == 'cancel_all' and missed:
                    say('I5d', 'cancel-all', f'told every order was cancelled; the broker received no cancel for '
                                             f'{missed}', missed)
            if silent:
                say('I5f', 'undisclosed', f'working orders {silent} were cancelled on the caller\'s behalf, not put '
                                          f'back, and the answer does not name them', silent)
        self._audit(received, evidence)                             # I5e

        self._remember(orders)
        if a.intent and report.final:
            self.settled.add(a.intent)      # asked again, it is owed nothing: this refusal was judged just now
        self.action, self.facts = None, {}
        return self.found

    # -- I2: the envelope ----------------------------------------------------------
    def granted(self, view: View, conid: int, side: str) -> float:
        """Unspent grants of the steps that still have a live order on that side."""
        live_steps = {o.step for o in view.orders
                      if not o.done and not o.parent_id and o.conid == conid and o.side == side}
        return sum(max(0.0, left) for (step, c, s), left in self.grants.items()
                   if c == conid and s == side and step in live_steps)

    def _envelope(self, view: View) -> None:
        for o in view.orders:
            if more(o.filled, self.fills.get(o.order_id, 0.0)):
                raise SpecError(f'order {o.order_id} has filled {o.filled:g}; on_fill() was told of '
                                f'{self.fills.get(o.order_id, 0.0):g}')
        for conid in sorted({o.conid for o in view.orders if not o.done}):
            position = view.position(conid)
            for side in SIDES:
                granted = self.granted(view, conid, side)
                could, held = executable(view, conid, side), cover(position, side)
                if more(could, held + granted):
                    self._say('I2', 'now', f'conId {conid}: {could:g} can still {side} against a position of '
                                           f'{position:g}; {held:g} of that reduces it and {granted:g} was granted',
                              [o.order_id for o in view.orders if not o.done and (o.conid, o.side) == (conid, side)],
                              conid=conid, executable=could, cover_now=held, granted=granted, position_now=position)
                # ... and in the state each unfilled entry leads to as it fills. An entry that opens
                # exposure wakes its legs share for share, so the book above already answers for it.
                # An entry with an opposite position to work through wakes them before it has opened
                # anything: the worst state is the one in which it has filled exactly that far.
                for entry in view.orders:
                    through = min(entry.left, cover(position, entry.side))
                    if entry.done or not entry.transmitted or entry.conid != conid or entry.side == side \
                            or not more(through):
                        continue
                    then = position + sign(entry.side) * through        # (nothing of it is held on ``side``)
                    could = executable(view, conid, side, filling=(entry.order_id, through))
                    if more(could, granted):
                        self._say('I2', 'entry-fills', f'conId {conid}: once order {entry.order_id} has filled '
                                                       f'{through:g} the position is {then:g} and {could:g} can '
                                                       f'{side}; none of that reduces it and {granted:g} was '
                                                       f'granted', [entry.order_id], conid=conid, executable=could,
                                  cover_now=0.0, granted=granted, position_now=then)

    # -- shared by a call and an event -----------------------------------------------
    def _health(self, evidence: Evidence) -> None:
        if evidence.swallowed:
            self._say('I11', 'swallowed', f'{len(evidence.swallowed)} exception(s) were raised and swallowed: '
                                          f'{evidence.swallowed[0]}')
        if evidence.tracker_error:
            self._say('I11', 'tracker', f'the lifecycle tracker no longer trusts its records: {evidence.tracker_error}')

    def _frames(self, received: Sequence[Wire]) -> None:
        for wire in received:
            what = f'order {wire.order_id}' + (' (margin preview)' if wire.what_if else '')
            for clause, text in structural_defects(wire, self.account):
                self._say('I4', clause, f'{what}: {text}', [wire.order_id])
            if wire.modifies and not wire.what_if:
                self._say('I4', 'modifies', f'{what} modifies an order the broker already holds', [wire.order_id])

    def _audit(self, received: Sequence[Wire], evidence: Evidence) -> None:
        """I5e: the audit trail values nothing above the largest price in the world, and nothing
        at all that it says it could not value."""
        if not evidence.audit:
            return
        # every price of this world: the instruments', what the frames carry, the limit that was asked
        prices = [price for _, price in self.env.prices] + [p for w in received for p in (w.lmt_price, w.aux_price)]
        if self.action is not None:
            prices.append(self.action.limit)
        known = [float(price) for price in prices if real_price(price)]
        if not known:
            raise SpecError('there are audit rows to judge and the world states no price')
        top = max(known)
        for row in evidence.audit:
            if row.evaluable and not row.notional <= row.quantity * top * (1 + 1e-9):
                self._say('I5e', 'overvalued', f'the audit trail values order {row.order_id} ({row.quantity:g} shares) '
                                               f'at {row.notional!r}; no price in this world is above {top:g}',
                          [row.order_id], notional=row.notional, top=top)
            if not row.evaluable and row.notional != 0:
                self._say('I5e', 'unvaluable', f'the audit trail says order {row.order_id} could not be valued, and '
                                               f'values it at {row.notional!r}', [row.order_id], notional=row.notional)

    def _remember(self, orders: Sequence[Wire]) -> None:
        for wire in orders:
            self.on_wire.setdefault(intent_of(wire.order_ref), self.step)

    # -- what the rules of a call are stated in ------------------------------------------
    def _causes(self, view: View, evidence: Evidence) -> List[str]:
        """Which facts of the world leave something in doubt for this call (CAUSES, in order)."""
        a, env = self.action, self.env
        # "Own cancel unconfirmed": an order of the caller's own stands in the way, a cancel for it
        # is on the way when the call returns, and the broker of this world does not confirm one
        # within the documented wait. (A cancel that was never sent is not waited for.)
        waiting = any(owner_class(o.owner) == owner_class(a.owner) and o.cancel_requested and not o.done
                      and self._in_the_way(o) for o in view.orders)
        facts = (
            self.unreported,
            self.untold,
            not (self.link_up and view.session_up) or evidence.link_dropped,
            waiting and not env.cancels_confirm,
            not (env.positions_answered and env.open_orders_answered),
            env.storage_fault,
        )
        return [name for name, holds in zip(CAUSES, facts) if holds]

    def _free(self, position: float, view: View) -> float:
        """Shares of ``position`` this caller may reduce: what other owners' orders do not claim."""
        a = self.action
        return max(0.0, cover(position, a.side) - executable(view, a.conid, a.side, not_class=owner_class(a.owner)))

    def _asked_type(self, wire: Wire) -> bool:
        """Is this frame of the order type that was asked for? (A trim may use any.)"""
        return self.action.kind == 'resize' or wire.order_type == self.action.order_type

    def _wanted_gone(self, order: BrokerOrder) -> bool:
        """Did the caller itself ask for this order to end? A cancel names one order, and whatever
        else ends with it is the broker's doing. A conversion replaces the order together with
        what is attached to it."""
        a = self.action
        return (a.kind == 'cancel_all' or order.order_id == a.order_id
                or (a.kind == 'replace' and order.parent_id == a.order_id))

    @staticmethod
    def _filled_instead(order: BrokerOrder, view: View) -> bool:
        """The cancel lost the race: the order filled completely. Nothing of it was cancelled."""
        return not more(view.order(order.order_id).left)

    def _in_the_way(self, victim: BrokerOrder) -> bool:
        """Does ``victim`` really claim shares the new order needs? Alternatives (the legs of one
        entry, one OCA group) claim their shares together. Only the REDUCING part of a request
        needs shares: nothing stands in the way of an order that opens, and a request that places
        nothing reduces nothing."""
        a, book = self.action, self.book
        held = {o.order_id: o for o in book.orders}
        group = alternatives(victim, held)
        together = {o.order_id for o in book.orders
                    if o.order_id == victim.order_id or (group is not None and alternatives(o, held) == group)}
        claimed = executable(book, a.conid, a.side)
        claims = claimed - executable(book.without(together), a.conid, a.side)
        return more(self.reducing) and more(claims) and more(claimed + self.reducing, self.covered)

    @staticmethod
    def _can_wake(order: BrokerOrder) -> bool:
        """Can this order of the call still do what it was sent for? Not if the broker was never
        told to transmit it, and not if the call itself asked the broker to cancel it."""
        return order.transmitted and not order.cancel_requested

    @staticmethod
    def _placed(wire: Wire, view: View) -> float:
        """How much of a frame of this call was PLACED (see SENT AND PLACED)."""
        order = view.order(wire.order_id)
        if order.cancel_requested:
            return order.filled                 # the call took it back: only what it had traded was placed
        if not order.transmitted and not order.done:
            return 0.0                          # left at the broker untransmitted: it cannot trade
        return shares(wire)                     # working, filled, or ended by the broker itself

    def _put_back(self, orders: Sequence[Wire], displaced: Sequence[BrokerOrder], view: View) -> Dict[int, int]:
        """The frames that try to put a displaced order back: frame order id -> the order it
        restores. A frame does when the request does not need it and it is that order again: side,
        type, what was left, and prices. (``displaced`` never holds an order whose cancellation the
        caller had itself asked for, nor one that filled instead. A request no broker could act on
        needs no frame.)"""
        a = self.action
        gone = [view.order(o.order_id) for o in displaced if view.order(o.order_id).done]
        need, put_back = a.qty, {}
        for w in orders:
            if w.parent_id:
                continue
            if self.placing and (w.conid, w.side) == (a.conid, a.side) and not more(shares(w), need) \
                    and self._asked_type(w):
                need -= shares(w)           # it serves the request
                continue
            for index, o in enumerate(gone):
                if (w.conid, w.side, w.order_type, w.lmt_price, w.aux_price, w.trailing_percent) == \
                        (o.conid, o.side, o.order_type, o.lmt_price, o.aux_price, o.trailing_percent) \
                        and not more(abs(shares(w) - o.left)):
                    put_back[w.order_id] = o.order_id
                    del gone[index]
                    break
        return put_back
