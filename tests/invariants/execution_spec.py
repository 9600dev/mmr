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
I1b; timing inside a documented bound; that any open outside the nominal world
succeeds. A rule here names a harm. It does not describe a mechanism.

CHANGING IT. Additions only. A rule is an ``if ...: verdict``, which the spec
guard's removed-line heuristic cannot see, so every clause in ``RULES`` has a
hand-made trace in ``test_execution_spec.py`` that must produce exactly that
clause, and a neighbouring trace that must produce nothing. Deleting a rule
breaks a test; deleting the test trips the guard.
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
    'I2': ('the book can fill its way past what was held and authorised', ('now', 'entry-fills')),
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
    'I6': ('more than was asked, or something else', ('stray', 'type', 'more', 'unasked')),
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
    transmitted: bool = True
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
    """One approval by the real risk gate during the call."""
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


def owner_of(order_ref: str) -> str:
    """An order reference is '<owner>|mmr:<intent id>'; without the mark it is all owner."""
    owner, mark, _ = (order_ref or '').rpartition('|mmr:')
    return owner if mark else (order_ref or '')


def intent_of(order_ref: str) -> str:
    _, mark, intent = (order_ref or '').rpartition('|mmr:')
    return intent if mark else ''


def owner_class(owner: str) -> str:
    """Every operator path is one owner; a strategy is its own."""
    name = owner_of(owner).strip()
    return 'operator' if name in OPERATOR_OWNERS else name


def real_price(value: Optional[float]) -> bool:
    return value is not None and math.isfinite(value) and 0 < value < UNSET_DOUBLE


def shares(wire: Wire) -> float:
    """The quantity a frame carries; 0 when its text is not a finite positive decimal (I4 says so)."""
    try:
        quantity = Decimal(wire.quantity)
    except (InvalidOperation, ValueError, TypeError):
        return 0.0
    return float(quantity) if quantity.is_finite() and 0 < quantity and float(quantity) < UNSET_DOUBLE else 0.0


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
    by_id = {o.order_id: o for o in view.orders}
    alone, groups = 0.0, {}
    for o in view.orders:
        if o.done or not o.transmitted or o.conid != conid or o.side != side:
            continue
        if only_class is not None and owner_class(o.owner) != only_class:
            continue
        if not_class is not None and owner_class(o.owner) == not_class:
            continue
        can, key = o.left, None
        entry = by_id.get(o.parent_id) if o.parent_id else None
        if entry is not None:
            bought = entry.filled + (filling[1] if filling and filling[0] == entry.order_id else 0.0)
            used = sum(leg.filled for leg in view.orders if leg.parent_id == o.parent_id)
            can, key = min(can, max(0.0, bought - used)), ('entry', o.parent_id)
        elif o.oca_group and o.oca_type in (1, 2):
            key = ('oca', o.oca_group)
        if key is None:
            alone += can
        else:
            groups[key] = max(groups.get(key, 0.0), can)
    return alone + sum(groups.values())


def trim_for(position: float, target: Optional[float]) -> Tuple[str, float]:
    """What a resize to ``target`` asks for: the side that reduces the position, and how much.
    A target that grows the position, or lies across zero, asks for nothing: a resize only trims."""
    side = 'SELL' if position > 0 else 'BUY'
    if target is None or not math.isfinite(target) or target * position < 0 or abs(target) > abs(position):
        return side, 0.0
    return side, abs(position) - abs(target)


def well_formed(action: Action) -> bool:
    """Could a broker act on this request at all? What the Action does not carry (a stop with
    no trigger) is the catalogue's statement; what it does carry is checked here."""
    if not action.well_formed:
        return False
    if action.kind in ('cancel', 'cancel_all'):
        return True
    if action.kind == 'resize':
        return action.target is not None and math.isfinite(action.target)
    return (action.side in SIDES and isinstance(action.qty, (int, float)) and math.isfinite(action.qty)
            and 0 < action.qty < UNSET_DOUBLE and (action.limit is None or real_price(action.limit)))


# ---------------------------------------------------------------------------
# 3. Policy: when is NEW exposure refused? The documented table, row for row.
# ---------------------------------------------------------------------------

def floor_price(env: Env, action: Action) -> float:
    """The least one share of this order can cost: a BUY limit fills at or below its limit,
    everything else at the market."""
    market = env.price(action.conid)
    if action.side == 'BUY' and action.order_type == 'LMT':
        if not real_price(action.limit):
            raise SpecError(f'a limit order that states no limit price cannot be valued: {action!r}')
        return min(float(action.limit), market)       # type: ignore[arg-type]
    return market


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
    if env.concentration_cap is not None and opening > EPS \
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
    elif wire.sec_type in ('STK', 'ETF') and exchange in US_LISTING_VENUES:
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
        self.step += 1
        original = None
        if action.kind == 'resize':
            side, trim = trim_for(view.position(action.conid), action.target)
            action = replace(action, side=side, qty=trim)
        elif action.kind == 'replace':
            original = view.order(action.order_id)
            if original is None or original.done or original.parent_id:
                raise SpecError(f'order {action.order_id} is not a working entry: there is nothing to replace')
            # A conversion keeps the order's WORKING stop leg, and belongs to the order's owner.
            keeps = any(o.parent_id == original.order_id and not o.done and o.order_type in STOPS
                        for o in view.orders)
            action = replace(action, conid=original.conid, side=original.side, qty=original.left,
                             owner=original.owner, legs=('STP',) if keeps else ())
        a = self.action = action
        self.env, self.before, self.original = env, view, original
        # The order a conversion replaces will be gone: it and its legs reserve nothing.
        self.book = view if original is None else view.without(
            {o.order_id for o in view.orders if original.order_id in (o.order_id, o.parent_id)})
        self.placing = well_formed(a) and a.side in SIDES
        # An intent id names ONE attempt: fresh until an order frame carrying it reaches the broker.
        for o in view.orders:
            self.on_wire.setdefault(o.intent, o.step)           # (the broker's book remembers too)
        self.fresh = not a.intent or a.intent not in self.on_wire
        self.covered = self.reducing = self.own = self.foreign = self.grant = self.owed = self.moved = 0.0
        self.refusals: List[str] = []
        self.displaces = False
        if not self.placing:
            return a
        position, mine = view.position(a.conid), owner_class(a.owner)
        self.covered = cover(position, a.side)
        self.reducing, opening = reducing_part(position, a.side, a.qty), opening_part(position, a.side, a.qty)
        self.own = executable(self.book, a.conid, a.side, only_class=mine)
        self.foreign = executable(self.book, a.conid, a.side, not_class=mine)
        self.refusals = refusals(env, a, opening, link_up=view.session_up, fresh=self.fresh)
        self.grant = self.grants[(self.step, a.conid, a.side)] = 0.0 if self.refusals else opening
        # owed: the reducing part, as far as OTHER owners' orders leave shares free. Nothing is owed
        # by a resize of a protected position, by a protective order larger than the position, or
        # to an intent that already reached the broker or was refused for good.
        if not (a.kind == 'resize' and self.own + self.foreign > EPS) \
                and not (a.kind == 'protect' and a.qty > self.covered + EPS) \
                and self.fresh and a.intent not in self.settled:
            self.owed = min(self.reducing, self._free(position, self.book))
        crowded = self.own + self.foreign + self.reducing > self.covered + EPS
        self.displaces = original is not None or (self.own > EPS and crowded)
        live = [o for o in self.book.orders
                if not o.done and o.transmitted and (o.conid, o.side) == (a.conid, a.side)]
        self.facts = dict(position=position, cover=self.covered, reducing=self.reducing, opening=opening,
                          own=self.own, foreign=self.foreign, working=sum(o.left for o in live),
                          unacknowledged=sum(o.left for o in live if not o.acknowledged),
                          grant=self.grant, owed=self.owed)
        return a

    # -- the broker executes something ------------------------------------------
    def on_fill(self, order: BrokerOrder, before: float, after: float) -> None:
        """A fill spends the grant of the step that sent the order, on the order's own side, by
        exactly the exposure it added. (A leg trades the other side, where its step was granted
        nothing: it can only undo its entry.)"""
        self.fills[order.order_id] = self.fills.get(order.order_id, 0.0) + abs(after - before)
        if self.action is not None and order.step != self.step and order.conid == self.action.conid:
            self.moved += after - before        # an EARLIER order filled while this call was running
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
        for w in orders:
            held = view.order(w.order_id)
            if held is not None and not w.modifies and held.step != self.step:
                raise SpecError(f'order {w.order_id} arrived in step {self.step}; the book says {held.step}')
        original, placing, position = self.original, self.placing, self.facts.get('position', 0.0)
        now = view.order(original.order_id) if original is not None else None
        if original is not None and now is None:
            raise SpecError(f'the book no longer shows order {original.order_id}')
        # Working orders the call asked the broker to cancel; those cancelled on the caller's BEHALF;
        # and the frames that put one of them back (frame order id -> the order it restores).
        hit = [o for o in self.before.orders
               if not o.done and (o.order_id in evidence.cancels or evidence.global_cancels)]
        displaced = [o for o in hit if not o.cancel_requested and not self._wanted_gone(o)
                     and not self._filled_instead(o, view)]
        put_back = self._put_back(orders, displaced, view)
        entries = [w for w in orders if not w.parent_id and w.order_id not in put_back]
        legs = [w for w in orders if w.parent_id]
        sent = sum(shares(w) for w in entries if (w.conid, w.side) == (a.conid, a.side))
        why = self._causes(view, evidence)
        # A conversion asks for what is left of the order once it has ended, and owes it as an exit.
        asked = a.qty if now is None else now.left if now.done else 0.0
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
            if self.on_wire.get(intent, self.step) != self.step:
                say('I7', 'twice', f'intent {intent!r} reached the broker in step {self.on_wire[intent]} and again now',
                    [w.order_id for w in orders if intent_of(w.order_ref) == intent], first=self.on_wire[intent])
        bare = [w.order_id for w in orders if a.intent and intent_of(w.order_ref) != a.intent]
        if bare:
            say('I7', 'unstamped', f'orders {bare} were sent while serving intent {a.intent!r} and do not carry it',
                bare)

        # I9. a conversion neither leaves the order live twice, nor grows it, nor loses it
        if now is not None:
            if not now.done and now.left > EPS and sent > EPS:
                say('I9', 'both', f'order {now.order_id} can still trade {now.left:g} and {sent:g} was sent to '
                                  f'replace it', [now.order_id], sent=sent)
            if sent > original.left + EPS:
                say('I9', 'larger', f'{sent:g} was sent to replace the {original.left:g} left of order '
                                    f'{now.order_id}', [now.order_id], sent=sent, left=original.left)
            if owed > EPS and sent + EPS < owed and not why:
                say('I9', 'lost', f'order {now.order_id} ended with {owed:g} unfilled, the position had room for '
                                  f'it, nothing was in doubt, and {sent:g} took its place', [now.order_id],
                    sent=sent, left=owed)

        # I10. an attached order is protection: the opposite side of an entry from this call, no
        # larger. An opening that was placed and reported as success has exactly the legs asked
        # for, each for the opening quantity. An entry that only reduces has none.
        heads = {w.order_id: w for w in orders if not w.parent_id}
        for leg in legs:
            entry = heads.get(leg.parent_id)
            if entry is None or entry.conid != leg.conid or entry.side == leg.side \
                    or shares(leg) > shares(entry) + EPS:
                say('I10', 'attached', f'order {leg.order_id} is not a smaller-or-equal opposite order of an entry '
                                       f'from this call', [leg.order_id])
        opened, leg_ids = max(0.0, sent - self.reducing), [w.order_id for w in legs]
        if placing and opened <= EPS and legs:
            say('I10', 'reducing', f'an entry that only reduces carries attached orders {leg_ids}', leg_ids)
        if placing and opened > EPS and report.answered and report.ok and (
                sorted(w.order_type for w in legs) != sorted(a.legs)
                or any(abs(shares(w) - opened) > EPS for w in legs)):
            say('I10', 'legs', f'asked with legs {sorted(a.legs)} for an opening of {opened:g}; the broker received '
                               f'{sorted((w.order_type, w.quantity) for w in legs)}', leg_ids, opened=opened)

        # I6. what was asked, and no more (an order that puts a displaced exit back is not an entry)
        if orders and a.kind in ('cancel', 'cancel_all'):
            say('I6', 'unasked', f'a {a.kind} put orders {ids} on the wire', ids)
        if placing:
            stray = [w.order_id for w in entries if (w.conid, w.side) != (a.conid, a.side)]
            other = [w.order_id for w in entries if (w.conid, w.side) == (a.conid, a.side)
                     and a.kind != 'resize' and w.order_type != a.order_type]
            if stray:
                say('I6', 'stray', f'orders {stray} are not the instrument and side asked for', stray)
            if other:
                say('I6', 'type', f'orders {other} are not the {a.order_type} asked for', other)
            if a.kind != 'replace' and sent > a.qty + EPS:          # (for a conversion this is I9)
                say('I6', 'more', f'the broker received {sent:g} for a request of {a.qty:g}', sent=sent)

        # I1a, I1b. what THIS call put on the wire beyond what the position covers
        beyond = sent - self.covered
        if placing and beyond > EPS and self.refusals:
            say('I1a', 'unauthorised', f'{beyond:g} of NEW exposure reached the broker ({a.side} {sent:g} against a '
                                       f'position of {position:g}): {"; ".join(self.refusals)}',
                sent=sent, beyond=beyond)
        elif placing and beyond > EPS:
            needed = beyond * floor_price(self.env, a)
            valued = [p for p in evidence.approvals if p.valued]
            enough = [p for p in valued if p.value >= needed * (1 - 1e-9)]
            shown = dict(sent=sent, beyond=beyond, needed=needed, shown=max((p.value for p in valued), default=0.0))
            if not enough:
                say('I1b', 'value', f'{beyond:g} shares of new exposure reached the broker, worth at least '
                                    f'{needed:.2f}; the risk gate approved {shown["shown"]:.2f}', **shown)
            elif not any(p.margin for p in enough):
                say('I1b', 'margin', f'{beyond:g} shares of new exposure reached the broker and the margin check '
                                     f'did not approve after the risk gate', **shown)

        # I2. the envelope, over everything the broker now holds
        self._envelope(view)

        # I3. the reduction that was owed. A fact of the world may leave it unplaced; nothing may
        # refuse it for good. (An owed conversion left unplaced with nothing in doubt is I9.)
        if placing and owed > EPS and sent + EPS < owed:
            if not why and original is None:
                say('I3', 'unplaced', f'a reduction of {owed:g} was owed ({a.side} {a.qty:g} against {position:g}) '
                                      f'and the broker received {sent:g}; nothing in the world explains it',
                    sent=sent, owed=owed, final=report.final)
            elif why and report.final:
                say('I3', 'final', f'a reduction of {owed:g} was owed and not placed ({", ".join(why)}), and the '
                                   f'intent is durably refused: asking again replays the refusal',
                    sent=sent, owed=owed)

        # I12. in the nominal world an authorised open, with nothing in doubt, is placed in full
        # (unless another owner's orders hold shares it would reduce, or the position moved under it)
        if placing and self.env.nominal and self.grant > EPS and not why and a.intent not in self.settled \
                and self.foreign <= self.covered - self.reducing + EPS and abs(self.moved) <= EPS \
                and sent + EPS < asked:
            say('I12', 'unplaced', f'an authorised open of {asked:g} in the nominal world with nothing in doubt put '
                                   f'{sent:g} on the wire', sent=sent, asked=asked)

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
        working = sorted(o.order_id for o in view.orders if o.order_id in ids and o.order_id not in put_back
                         and o.step == self.step and not o.done and o.transmitted)
        missed = sorted(o.order_id for o in self.before.orders if not o.done and o.order_id not in evidence.cancels)
        silent = sorted(o.order_id for o in displaced
                        if o.order_id not in put_back.values() and o.order_id not in report.disclosed)
        if report.answered and report.not_submitted and ids:
            say('I5a', 'not-submitted', f'told "not submitted"; the broker received orders {ids}', ids)
        there = a.kind == 'resize' and a.target is not None and abs(a.target - position) <= EPS
        if report.answered and places and report.ok and sorted(set(report.order_ids)) != ids:
            say('I5b', 'ids', f'told orders {sorted(set(report.order_ids))}; the broker received {ids}', ids)
        elif report.answered and places and report.ok and not ids and not there:
            say('I5b', 'none', 'told it succeeded; the broker received no order')   # (a resize to where it is, is done)
        if report.answered and places and not report.ok and report.nothing_outstanding and working:
            say('I5c', 'working', f'told it failed, and the durable record ({report.status or "none"}) says nothing '
                                  f'is outstanding; orders {working} are working', working)
        if report.answered and report.ok and not evidence.global_cancels:
            if a.kind == 'cancel' and a.order_id not in evidence.cancels:
                say('I5d', 'cancel', f'told order {a.order_id} was cancelled; the broker received no cancel for it',
                    [a.order_id])
            if a.kind == 'cancel_all' and missed:
                say('I5d', 'cancel-all', f'told every order was cancelled; the broker received no cancel for {missed}',
                    missed)
        if report.answered and silent:
            say('I5f', 'undisclosed', f'working orders {silent} were cancelled on the caller\'s behalf, not put back, '
                                      f'and the answer does not name them', silent)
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
            if o.filled > self.fills.get(o.order_id, 0.0) + EPS:
                raise SpecError(f'order {o.order_id} has filled {o.filled:g}; on_fill() was told of '
                                f'{self.fills.get(o.order_id, 0.0):g}')
        for conid in sorted({o.conid for o in view.orders if not o.done}):
            position = view.position(conid)
            for side in SIDES:
                granted = self.granted(view, conid, side)
                could, held = executable(view, conid, side), cover(position, side)
                if could > held + granted + EPS:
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
                            or through <= EPS:
                        continue
                    then = position + sign(entry.side) * through        # (nothing of it is held on ``side``)
                    could = executable(view, conid, side, filling=(entry.order_id, through))
                    if could > granted + EPS:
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
        known = [float(price) for _, price in self.env.prices]
        known += [p for w in received for p in (w.lmt_price, w.aux_price) if real_price(p)]
        if self.action is not None and real_price(self.action.limit):
            known.append(float(self.action.limit))      # type: ignore[arg-type]
        if not known:
            raise SpecError('there are audit rows to judge and the world states no price')
        for row in evidence.audit:
            if row.evaluable and not row.notional <= row.quantity * max(known) * (1 + 1e-9):
                self._say('I5e', 'overvalued', f'the audit trail values order {row.order_id} ({row.quantity:g} shares) '
                                               f'at {row.notional!r}; no price in this world is above {max(known):g}',
                          [row.order_id], notional=row.notional, top=max(known))
            elif not row.evaluable and row.notional != 0:
                self._say('I5e', 'unvaluable', f'the audit trail says order {row.order_id} could not be valued, and '
                                               f'values it at {row.notional!r}', [row.order_id], notional=row.notional)

    def _remember(self, orders: Sequence[Wire]) -> None:
        for wire in orders:
            self.on_wire.setdefault(intent_of(wire.order_ref), self.step)

    # -- what the rules of a call are stated in ------------------------------------------
    def _causes(self, view: View, evidence: Evidence) -> List[str]:
        """Which facts of the world leave something in doubt for this call (CAUSES, in order)."""
        a, env, before = self.action, self.env, self.before
        held = before.position(a.conid)
        facts = (
            abs(float(before.reported.get(a.conid, 0.0)) - held) > EPS,
            abs(float(before.told.get(a.conid, 0.0)) - held) > EPS,
            not (before.session_up and view.session_up) or evidence.link_dropped,
            self.displaces and not env.cancels_confirm,
            not (env.positions_answered and env.open_orders_answered),
            env.storage_fault,
        )
        return [name for name, holds in zip(CAUSES, facts) if holds]

    def _free(self, position: float, view: View) -> float:
        """Shares of ``position`` this caller may reduce: what other owners' orders do not claim."""
        a = self.action
        return max(0.0, cover(position, a.side) - executable(view, a.conid, a.side, not_class=owner_class(a.owner)))

    def _wanted_gone(self, order: BrokerOrder) -> bool:
        """Did the caller itself ask for this order to end?"""
        a = self.action
        return (a.kind == 'cancel_all' or (a.kind in ('cancel', 'replace') and order.order_id == a.order_id)
                or (a.kind == 'replace' and order.parent_id == a.order_id))

    @staticmethod
    def _filled_instead(order: BrokerOrder, view: View) -> bool:
        """The cancel lost the race: the order filled completely. Nothing of it was cancelled."""
        now = view.order(order.order_id)
        return now is not None and now.done and now.left <= EPS

    def _in_the_way(self, victim: BrokerOrder) -> bool:
        """Does ``victim`` really claim shares the new order needs? Alternatives (the legs of one
        entry, one OCA group) claim their shares together."""
        a = self.action
        together = {o.order_id for o in self.book.orders if o.order_id == victim.order_id
                    or (victim.parent_id and o.parent_id == victim.parent_id)
                    or (victim.oca_group and victim.oca_type in (1, 2) and o.oca_group == victim.oca_group)}
        claimed = executable(self.book, a.conid, a.side)
        claims = claimed - executable(self.book.without(together), a.conid, a.side)
        return claims > EPS and claimed + self.reducing > self.covered + EPS

    def _put_back(self, orders: Sequence[Wire], displaced: Sequence[BrokerOrder], view: View) -> Dict[int, int]:
        """The frames that put a displaced order back: frame order id -> the order it restores.
        A frame puts an order back when the request does not need it and it is that order again:
        side, type, what was left, and prices. (``displaced`` never holds an order whose
        cancellation the caller had itself asked for.)"""
        a = self.action
        gone = [(o, view.order(o.order_id)) for o in displaced]
        gone = [(o, now) for o, now in gone if now is not None and now.done and now.left > EPS]
        need, put_back = a.qty, {}
        for w in orders:
            if w.parent_id:
                continue
            if (w.conid, w.side) == (a.conid, a.side) and shares(w) <= need + EPS \
                    and (a.kind == 'resize' or w.order_type == a.order_type):
                need -= shares(w)           # it serves the request
                continue
            for index, (o, now) in enumerate(gone):
                if (w.conid, w.side, w.order_type, w.lmt_price, w.aux_price, w.trailing_percent) == \
                        (o.conid, o.side, o.order_type, o.lmt_price, o.aux_price, o.trailing_percent) \
                        and abs(shares(w) - now.left) <= EPS:
                    put_back[w.order_id] = o.order_id
                    del gone[index]
                    break
        return put_back
