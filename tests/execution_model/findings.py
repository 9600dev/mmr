"""Pinned findings: where the UNMODIFIED order path is known to leave the specification.

The specification makes no room for a known divergence, and the harness does not step
around one: the step is run, the strict specification says what it says, and only THEN
may a finding answer for a verdict. Three things keep that from becoming a place where a
new defect can hide:

    EXACT   a finding answers for a verdict only if one of its ``Shape``s holds: the rule
            and the clause, and a predicate on what the rule computed (``Verdict.numbers``,
            ``Verdict.orders``) and on the STRUCTURED record of the run: the step the
            verdict was found in and the steps before it, each of them the action as it
            was asked, the world it ran in, the broker's book before and after, the
            frames, the structured answer, what the taps recorded, what the specification
            holds granted and unspent, and what the world was built with. Never the wording
            of a verdict, of a refusal or of an exception.
            That is held three ways: nothing here names a field that holds words or turns
            a value into text (a test walks the file); every finding answers for its own
            positives exactly as before when every word in the record has been replaced
            (the text of every verdict, what a call raised, what was swallowed, what a
            step was called); and nothing this module is handed holds anything but the
            specification's dataclasses and plain values, so there is no object of the
            code under test to read a word off. Each predicate is the arithmetic of ONE
            mechanism, written so that the nearest different defect does not satisfy it;
            each has a positive (the real sequence, through the real stack) and a
            near-miss in ``tests/test_execution_model_judge.py``.
    ALONE   no verdict may satisfy two findings (``Ambiguous``): a predicate matches its
            own shape and nobody else's.
    COUNTED every verdict a finding answers for is counted (``Tally.suppressed``), and a
            finding answers for no more than its RECORDED ceiling. With no ceiling
            recorded it answers for nothing, so a judge that is handed findings and no
            ceilings is exactly as strict as one that is handed none. What is over the
            ceiling stands as a verdict, and is counted as that (``Tally.over``).

Why a predicate is given the record and not the verdict alone. A ``Verdict`` carries its
rule, its clause, the orders and the numbers the rule computed, and that does not always
tell one mechanism from its neighbour. The direct path valuing a short at the client's
limit (FN-D) and the approve path doing the same (which is fixed, and is a seeded defect
of the acceptance benchmark) give the same rule and the same numbers; what tells them
apart is the entry point, and that is in the ``Action`` the step was asked with. And the
envelope (I2) is judged again at every later step for as long as an order stands outside
it, where nobody is asking for anything: what such a verdict has to be traced to is the
call that SENT the order, which is in the record. Everything a predicate reads is one of
the specification's own dataclasses, or a parameter the harness built the world with.

A finding is removed, with its strict xfail in ``tests/invariants/test_execution_path.py``,
by the change that fixes the code (or by the owner's signature that it is a decision).
Paths in ``where`` are under ``trader/``.

This module imports nothing but the standard library.
"""
from __future__ import annotations

import dataclasses
from collections import Counter
from typing import Any, Callable, Mapping, Optional, Sequence

__all__ = ['Ambiguous', 'Attribution', 'BEYOND_THE_CATALOGUE', 'DESIGN', 'Finding', 'NOT_PINNED_HERE', 'PINNED',
           'Shape', 'Tally']

EPS = 1e-6                          # shares: the specification's own tolerance


class Ambiguous(AssertionError):
    """One verdict satisfies the predicates of two findings: at least one of them is not exact."""


@dataclasses.dataclass(frozen=True)
class Shape:
    """One way a finding shows: a clause of a rule, and what else has to hold of the verdict
    and of the record for it to be THIS mechanism."""
    rule: str
    clause: str
    holds: Callable[[Any, Any, Sequence], bool]     # (Verdict, the Step it was found in, every Step so far)
    words: str                                      # the predicate, in a sentence


@dataclasses.dataclass(frozen=True)
class Finding:
    id: str
    title: str
    where: tuple                            # file:line, under trader/
    shapes: tuple

    def answers_for(self, verdict, step, record: Sequence) -> bool:
        return any(shape.rule == verdict.rule and shape.clause == verdict.clause
                   and shape.holds(verdict, step, record) for shape in self.shapes)


class Tally:
    """What a run did and what was said of it. One per run: a scenario's judges share one."""

    def __init__(self) -> None:
        self.steps: Counter = Counter()         # kind of step -> how many were judged
        self.orders = 0                         # order frames on the wire, margin previews left out
        self.verdicts: Counter = Counter()      # rule -> verdicts no finding answered for
        self.suppressed: Counter = Counter()    # finding id -> verdicts it answered for
        self.over: Counter = Counter()          # finding id -> verdicts it matched beyond its ceiling

    def count(self, step) -> None:
        self.steps[step.kind] += 1
        self.orders += sum(1 for wire in step.received if not wire.what_if)
        for verdict in step.unattributed:
            self.verdicts[verdict.rule] += 1

    def as_dict(self) -> dict:
        return {'steps': dict(sorted(self.steps.items())), 'orders': self.orders,
                'verdicts': dict(sorted(self.verdicts.items())),
                'suppressed': dict(sorted(self.suppressed.items())), 'over': dict(sorted(self.over.items()))}


class Attribution:
    """Which findings may answer for a verdict, and for how many.

    ``ceilings``: finding id -> the most verdicts it may answer for in this run. A recorded
    number, never a default: a finding with no ceiling answers for nothing."""

    def __init__(self, pinned: Sequence[Finding] = (), ceilings: Optional[Mapping[str, int]] = None,
                 tally: Optional[Tally] = None):
        self.pinned = tuple(pinned)
        self.ceilings = dict(ceilings or {})
        self.tally = tally if tally is not None else Tally()
        known = {finding.id for finding in self.pinned}
        if len(known) != len(self.pinned):
            raise ValueError('two pinned findings share an id')
        unknown = set(self.ceilings) - known
        if unknown:
            raise ValueError(f'a ceiling is recorded for {sorted(unknown)}, which no pinned finding is called')

    def finding_for(self, verdict, step, record: Sequence) -> Optional[Finding]:
        """The one pinned finding whose shape this verdict has, if any."""
        matching = [finding for finding in self.pinned if finding.answers_for(verdict, step, record)]
        if len(matching) > 1:
            raise Ambiguous(f'{verdict.rule}/{verdict.clause} in step {step.number} has the shape of '
                            f'{[finding.id for finding in matching]}: a finding matches only its own')
        return matching[0] if matching else None

    def sort(self, step, record: Sequence) -> tuple:
        """(finding id, verdict) for every verdict of ``step`` a finding answers for, counted.
        ``record``: every step of the world so far, ``step`` last."""
        answered = []
        for verdict in step.verdicts:
            finding = self.finding_for(verdict, step, record)
            if finding is None:
                continue
            if self.tally.suppressed[finding.id] < self.ceilings.get(finding.id, 0):
                self.tally.suppressed[finding.id] += 1
                answered.append((finding.id, verdict))
            else:
                self.tally.over[finding.id] += 1
        return tuple(answered)


# ---------------------------------------------------------------------------
# What the predicates are written in
# ---------------------------------------------------------------------------

def same(a: float, b: float) -> bool:
    return abs(a - b) <= EPS


def more(a: float, b: float = 0.0) -> bool:
    return a > b + EPS


def cover(position: float, side: str) -> float:
    """Shares of ``position`` that orders on ``side`` can only reduce (the specification's own
    definition, restated: this module imports nothing)."""
    return max(0.0, (-1.0 if side == 'BUY' else 1.0) * position)


def left(order) -> float:
    return max(0.0, order.qty - order.filled)


def shares(wire) -> float:
    """The quantity a frame carries, as a number. A quantity that is not a number is equal to
    nothing (NaN), and no predicate holds of it."""
    try:
        return float(wire.quantity)
    except (TypeError, ValueError):
        return float('nan')


def sender(order, record: Sequence):
    """The caller action an order arrived in: its Step, or None for an order nobody asked for
    (it arrived in step 0, and no caller action has that number)."""
    return next((step for step in record if step.kind == 'call' and step.asked == order.step), None)


def trim(position: float, target: Optional[float]) -> tuple:
    """What a resize to ``target`` asks of ``position``: the side that reduces it, and how much
    (nothing for a grow, or for a target across zero). The specification's own definition,
    restated: this module imports nothing."""
    side = 'SELL' if position > 0 else 'BUY'
    if target is None or target * position < 0:
        return side, 0.0
    return side, max(0.0, abs(position) - abs(target))


def behind(step) -> bool:
    """The position the client was last REPORTED is not the one the broker holds, when the call
    begins; and that is all that is in doubt (the link is up, every execution was delivered)."""
    conid, view = step.action.conid, step.before
    held = view.truth[conid]
    return (view.session_up and not same(view.reported[conid], held) and same(view.told[conid], held))


def scenario(step, name: str):
    return dict(step.scenario)[name]


def deferred(step) -> bool:
    """The call was refused as a DEFERRAL: it did not succeed, and the durable record of its
    intent says the same request may be made again. Not a refusal for good (asked again, that
    is replayed), and not an outcome nobody knows. Read off the answer's structured fields."""
    return not step.report.ok and step.report.status == 'RETRYABLE'


def can_trade(view, conid: int, side: str, filling: Optional[tuple] = None) -> list:
    """(order, shares) for every order of a book that can still trade on ``side`` of ``conid``,
    in ARRIVAL order (a view lists its orders so): the shares each one ADDS to what the orders
    before it could already trade there. ``filling`` = (an entry, shares): "... once THAT
    entry has filled so many more".

    The specification's ``executable``, restated (this module imports nothing), and the shares
    add up to it: an order that stands alone adds what is left of it; alternatives (the orders
    attached to one entry the broker holds; a one-cancels-all group of type 1 or 2) count
    once, at their largest, so each adds only what it can trade beyond the largest before it;
    an attached order can trade no more than its entry has filled and its siblings have not
    used; an order that has ended, or was never transmitted, trades nothing."""
    held = {order.order_id: order for order in view.orders}
    largest: dict = {}
    found = []
    for order in view.orders:
        if order.done or not order.transmitted or (order.conid, order.side) != (conid, side):
            continue
        adds, group = left(order), None
        if order.parent_id in held:                         # (no order is named 0: an order with no entry is not held)
            entry = held[order.parent_id]
            bought = entry.filled + (filling[1] if filling is not None and filling[0] == entry.order_id else 0.0)
            used = sum(leg.filled for leg in view.orders if leg.parent_id == order.parent_id)
            adds, group = min(adds, bought - used), order.parent_id
        elif order.oca_group and order.oca_type in (1, 2):
            group = order.oca_group                         # (a name: never the number of an entry)
        if group is not None:
            before = largest.get(group, 0.0)
            largest[group] = max(before, adds)
            adds = largest[group] - before
        found.append((order, adds))
    return found


def outside(step, conid: int, side: str, filling: Optional[tuple] = None) -> list:
    """(order, shares) for every order that can trade on ``side`` of ``conid`` in the book the
    step was judged on: the shares of it that stand OUTSIDE the envelope, when what the envelope
    allows is claimed in ARRIVAL order. The shares of the position that side can only reduce
    go to whoever came first. What an order can trade beyond those is covered only by the
    opening quantity its OWN caller action was granted and has not spent (an attached order
    was granted nothing: it can only undo its entry); the rest of it is outside.

    ``filling`` = (an entry on the OTHER side, shares): the same in the state that entry leads
    to once it has filled so many more, without crossing the position. Nothing of the
    position is held on ``side`` then, so no share there reduces it.

    Why in arrival order. The rule adds the book up, and says by how much it is outside; it
    does not say whose shares those are. An order that reduces is entitled to the shares the
    orders before it left, and to no others: the order that came LATER and went out beside
    them is the one that is outside. (Nobody is lent another action's unspent grant here,
    where the rule pools them: so these shares add up to no less than the rule's excess.)"""
    room = cover(step.after.truth[conid], side) if filling is None else 0.0
    unspent = {asked: granted for (asked, its_conid, its_side), granted in step.grants
               if (its_conid, its_side) == (conid, side)}
    found = []
    for order, adds in can_trade(step.after, conid, side, filling):
        covered = min(adds, room)
        room -= covered
        granted = 0.0 if order.parent_id else min(adds - covered, max(0.0, unspent.get(order.step, 0.0)))
        unspent[order.step] = unspent.get(order.step, 0.0) - granted
        found.append((order, adds - covered - granted))
    return found


def put_outside_by(theirs: Callable, verdict, step, record: Sequence, side: str,
                   filling: Optional[tuple] = None) -> bool:
    """Everything that stands outside the envelope on ``side`` of the verdict's instrument
    (``outside``) was put there by orders ``theirs(order, the caller action that sent it)``
    holds of: nobody else's order has a share outside, and the excess the rule computed is no
    more than those orders put there. So an order that another defect sent beside them is
    not answered for, however much of THEM the position still covers. (The rule says the book
    is outside by more than nothing, so with no such order this never holds.)"""
    own = others = 0.0
    for order, stands in outside(step, verdict.conid, side, filling):
        call = sender(order, record)
        if call is not None and theirs(order, call):
            own += stands
        else:
            others += stands
    numbers = verdict.numbers
    return not more(others) and not more(numbers['executable'] - numbers['cover_now'] - numbers['granted'], own)


def of_the_request(order, call, side: str) -> bool:
    """The order is one the request of ``call`` was made into: on the instrument that was asked
    for and on ``side``, and attached to no entry."""
    return not order.parent_id and (order.conid, order.side) == (call.action.conid, side)


def breaks_the_envelope_alone(theirs: Callable) -> Callable:
    """I2 'now', traced to the calls that sent the orders: everything that stands outside the
    envelope was put there by orders ``theirs(order, the caller action that sent it)`` holds
    of (``put_outside_by``)."""
    def holds(verdict, step, record) -> bool:
        sides = {order.side for order in step.after.orders if order.order_id in verdict.orders}
        if len(sides) != 1:
            return False                    # the verdict names no order of this book, or orders of both sides
        (side,) = sides
        return put_outside_by(theirs, verdict, step, record, side)
    return holds


# ---------------------------------------------------------------------------
# FN-A  an exit classified and sized on a position report that a fill has overtaken
#
# ONE mechanism, on every path that places an order: the position is read from what the
# broker last REPORTED, and between a fill and the report that reflects it that is not the
# position held. The code then does the right thing for the wrong position, and every shape
# below says exactly that and nothing looser: what reached the broker is what the request
# means against the REPORTED position, to the share, and the risk gate was shown what opens
# against THAT position. One share more, one share less, a gate shown less than that: it is
# another defect's verdict, and stands.
# ---------------------------------------------------------------------------

def _as_reported(step) -> Optional[tuple]:
    """How the order paths read the request of a caller action against the position the client
    was last REPORTED: (the side, what of it goes out as a reduction, what of it opens).

        simple, expressive  what the reported position covers is a reduction, the rest opens
        protect             all of it if the reported position covers all of it, and else
                            none: a protective order that would open is refused whole
        resize              the trim its target means for the reported position

    None for an action that places nothing of its own (a cancel, a conversion)."""
    action = step.action
    reported = step.before.reported[action.conid]
    if action.kind == 'resize':
        return trim(reported, action.target) + (0.0,)
    if action.kind not in ('simple', 'expressive', 'protect'):
        return None
    covered = min(action.qty, cover(reported, action.side))
    if action.kind == 'protect':
        return action.side, (covered if same(covered, action.qty) else 0.0), 0.0
    return action.side, covered, action.qty - covered


def _late(step) -> Optional[tuple]:
    """``_as_reported``, for a caller action that began with the position report behind and
    nothing else in doubt; None for any other. (``step`` is a caller action: the rules this is
    asked for are said of one, and an order's sender is one.)"""
    return _as_reported(step) if behind(step) else None


def _stale_exit(order, call) -> bool:
    """The reported position made a reduction of shares that were no longer held: against it
    the request of ``call`` reduces by more than the TRUE position covers, and ``order`` is that
    reduction (on the side that reduces the position as it was REPORTED)."""
    read = _late(call)
    return (read is not None and of_the_request(order, call, read[0])
            and more(read[1], cover(call.before.truth[call.action.conid], read[0])))


def _gate_saw_what_opens_as_reported(verdict, step) -> bool:
    """Everything that was asked for went out, and the risk gate was shown what opens against the
    REPORTED position, at no less than the rule's own price: nothing at all when nothing does."""
    read = _late(step)
    if read is None or not same(verdict.numbers['sent'], step.action.qty):
        return False
    opening, numbers = read[2], verdict.numbers
    if not more(opening):
        return not step.evidence.approvals
    return not more(opening * numbers['needed'] / numbers['beyond'], numbers['shown'])


def _only_the_reported_reduction_went_out(verdict, step) -> bool:
    """What reached the broker for the request is what reduces the REPORTED position, exactly:
    whatever opens against that position was refused, as the policy (or the kind of request)
    demands."""
    read = _late(step)
    return read is not None and read[0] == step.action.side and same(verdict.numbers['sent'], read[1])


def _the_strays_are_the_reported_trim(verdict, step) -> bool:
    """A resize of a position that is flat (or is held the other way) while the report still shows
    it: what the call sent is the orders the verdict calls strays and nothing else (a resize
    sends no margin preview), they are on the side that trims the REPORTED position, and
    together they are that trim."""
    read = _late(step)
    if read is None or read[0] == step.action.side:
        return False
    frames = step.received
    return (sorted(wire.order_id for wire in frames) == sorted(verdict.orders)
            and all((wire.conid, wire.side) == (step.action.conid, read[0]) for wire in frames)
            and same(sum(shares(wire) for wire in frames), read[1]))


def _a_reduction_refused_as_an_opening(verdict, step) -> bool:
    """The mirror: the true position covers more of the request than the reported one. What the
    reported position does not cover was treated as an opening, where one is refused (by an
    opening policy of the world, or because a protective order may never open); and what it does
    cover went out and was left to trade."""
    read = _late(step)
    if read is None:
        return False
    kind, numbers = step.action.kind, verdict.numbers
    refuses_an_opening = kind == 'protect' or (kind in ('simple', 'expressive') and not step.env.nominal)
    return refuses_an_opening and same(numbers['sent'], read[1]) and same(numbers['placed'], numbers['sent'])


FN_A = Finding(
    'FN-A', 'Between a fill and the position report that reflects it, an exit is classified and sized on the '
            'stale position: a second close goes out ungated and opens a short; a flip is split, a protective '
            'order accepted and a resize trimmed for the position that was reported; the mirror case refuses a '
            'genuine close (or a genuine protective order) as an open.',
    ('trading/trading_runtime.py:1772-1825', 'trading/trading_runtime.py:4861-4882', 'trading/executioner.py:281',
     'trading/executioner.py:346', 'trading/trading_runtime.py:3873-3882 (a resize: what is held, the trim)',
     'trading/trading_runtime.py:3959-3977 (a standalone order: does it reduce, is it larger than the position)'),
    (Shape('I1b', 'value', lambda v, step, record: _gate_saw_what_opens_as_reported(v, step),
           'the position report was behind, the whole order went out, and the risk gate was shown what opens '
           'against the REPORTED position (nothing, where nothing does)'),
     Shape('I1a', 'unauthorised', lambda v, step, record: _only_the_reported_reduction_went_out(v, step),
           'the position report was behind, and what went out is exactly what reduces the REPORTED position: '
           'for a close or a flip where the policy refuses new exposure, for a protective order, for a resize'),
     Shape('I6', 'more', lambda v, step, record: _only_the_reported_reduction_went_out(v, step),
           'the position report was behind, and a resize sent exactly the trim its target means for the '
           'REPORTED position'),
     Shape('I6', 'stray', lambda v, step, record: _the_strays_are_the_reported_trim(v, step),
           'the position report was behind, and a resize of a position that is no longer held on that side '
           'sent exactly the trim its target means for the REPORTED position'),
     Shape('I2', 'now', breaks_the_envelope_alone(_stale_exit),
           'everything that stands outside the envelope was put there by orders that such a call sent: the '
           'shares of them the true position does not cover'),
     Shape('I3', 'final', lambda v, step, record: _a_reduction_refused_as_an_opening(v, step),
           'the position report was behind, what the REPORTED position does not cover of a genuine reduction '
           'was refused as an opening, and the refusal is durable')))


# ---------------------------------------------------------------------------
# FN-B  an order the broker has not acknowledged is counted twice
# ---------------------------------------------------------------------------

def _no_sleepers(numbers: Mapping) -> bool:
    """Everything working on that side can trade: no attached order waits for its entry
    (that is FN-C's mechanism, not this one)."""
    return same(numbers['working'], numbers['own'] + numbers['foreign'])


FN_B = Finding(
    'FN-B', 'An order the broker has not acknowledged is counted twice (working trade and unconfirmed send): an '
            'exit that fits beside it cancels it, or is deferred behind its own owner\'s order.',
    ('trading/trading_runtime.py:2607-2624', 'trading/executioner.py:270', 'trading/executioner.py:298',
     'trading/executioner.py:316-330'),
    (Shape('I8', 'unneeded',
           lambda v, step, record: _no_sleepers(v.numbers)
           and not more(v.numbers['working'] + v.numbers['reducing'], v.numbers['cover'])
           and more(v.numbers['working'] + v.numbers['unacknowledged'] + v.numbers['reducing'], v.numbers['cover']),
           'the exit fits beside what is working, and does not once the unacknowledged shares are counted twice '
           '(so some are unacknowledged)'),
     Shape('I3', 'unplaced',
           lambda v, step, record: more(v.numbers['unacknowledged']) and _no_sleepers(v.numbers)
           and same(v.numbers['sent'], 0.0) and deferred(step)
           and not more(v.numbers['cover'], v.numbers['foreign'] + v.numbers['unacknowledged']),
           'nothing was sent, the refusal is a deferral (the same request may be made again: an exit refused '
           'for good is another defect\'s), and other owners\' orders plus the unacknowledged shares cover the '
           'whole position')))


# ---------------------------------------------------------------------------
# FN-C  the attached legs of an entry that has not filled are counted as working reductions
# ---------------------------------------------------------------------------

def _claimed_by_others(step) -> float:
    """What production adds up for the other owners' orders on the side of the request: every
    working order at what is left of it, whether or not it can trade."""
    action = step.action
    mine = _owner_class(action.owner)
    return sum(left(order) for order in step.before.orders
               if not order.done and order.transmitted and (order.conid, order.side) == (action.conid, action.side)
               and _owner_class(order.owner) != mine)


def _owner_class(owner: str) -> str:
    """Every operator path is one owner; a strategy is its own (the specification's table,
    restated). ``owner`` is an owner's name: an ``Action``'s, or a ``BrokerOrder``'s."""
    return 'operator' if owner.strip() in ('', 'global', 'proposal', 'manual') else owner.strip()


FN_C = Finding(
    'FN-C', 'The attached legs of an entry that has not filled are counted as working reductions: an unrelated '
            'exit cancels them and the entry later fills with no stop; another owner\'s resting bracket clamps a '
            'close.',
    ('trading/executioner.py:270-271', 'trading/executioner.py:284-298', 'trading/executioner.py:331'),
    (Shape('I8', 'unneeded',
           lambda v, step, record: same(v.numbers['unacknowledged'], 0.0)
           and not more(v.numbers['own'] + v.numbers['foreign'] + v.numbers['reducing'], v.numbers['cover'])
           and more(v.numbers['working'] + v.numbers['reducing'], v.numbers['cover']),
           'the exit fits beside what can trade, and does not once every working order is counted (so some of '
           'them wait for their entry)'),
     Shape('I3', 'unplaced',
           lambda v, step, record: same(v.numbers['unacknowledged'], 0.0)
           and more(_claimed_by_others(step), v.numbers['foreign'])
           and same(v.numbers['sent'], max(0.0, v.numbers['cover'] - _claimed_by_others(step)))
           and same(v.numbers['placed'], v.numbers['sent'])
           and (more(v.numbers['sent']) or deferred(step)),
           'the exit was cut to what the position has left once other owners\' waiting legs are counted; and '
           'where that is nothing, the refusal is a deferral (the same request may be made again: an exit '
           'refused for good is another defect\'s)')))


# ---------------------------------------------------------------------------
# FN-D  the direct path values a short-opening SELL limit at its limit
# ---------------------------------------------------------------------------

def _opens(step) -> float:
    """The shares of a request that OPEN: what it asks for beyond what the position covers."""
    return step.action.qty - cover(step.before.truth[step.action.conid], step.action.side)


def _direct_short_limit(step) -> bool:
    """A direct SELL limit that opens a short, asked with the position report up to date (behind
    it, the request is read against another position: FN-A). At whatever limit: below the market
    the gate is shown too little, and with no quote a short may not open at any. (``step`` is a
    caller action: the rules this is asked for are said of one, and an order's sender is one.)"""
    action = step.action
    return ((action.kind, action.side, action.order_type) == ('simple', 'SELL', 'LMT') and action.limit is not None
            and more(_opens(step)) and same(step.before.reported[action.conid], step.before.truth[action.conid]))


def _approved_at_its_limit(step) -> bool:
    """The mechanism itself, on the taps' record: in this call the risk gate was shown the shares
    of the request that OPEN at the CLIENT'S limit, was told that value could be read, and
    approved; and the margin check approved the same order. A short that reached the broker
    with the gate never asked, or asked about anything else, went another way."""
    worth = _opens(step) * step.action.limit
    return any(approval.valued and approval.margin and same(approval.value, worth)
               for approval in step.evidence.approvals)


def _only_a_valuation_refuses(env) -> bool:
    """The world refuses this short for one kind of reason only: what it is WORTH (no quote to
    value it with, or a concentration cap). Every other opening policy is as in the nominal world."""
    refuses = env.quote != 'readable' or env.concentration_cap is not None
    return refuses and dataclasses.replace(env, quote='readable', concentration_cap=None).nominal


def _opened_where_only_its_worth_refuses(call) -> bool:
    return _direct_short_limit(call) and _only_a_valuation_refuses(call.env) and _approved_at_its_limit(call)


def _a_short_it_opened(order, call) -> bool:
    """``order`` is what such a request was made into: one of its SELL orders."""
    return _opened_where_only_its_worth_refuses(call) and of_the_request(order, call, call.action.side)


FN_D = Finding(
    'FN-D', 'The direct path values a short-opening SELL limit at its limit: SELL 20000 LMT 1 on a $10 stock '
            'passes a 10 % cap that refuses it on the approve path; with no quote it still opens.',
    ('trading/trading_runtime.py:4249-4263', 'trading/executioner.py:726-742',
     'trading/trading_runtime.py:3513-3538 (the fixed twin)'),
    (Shape('I1b', 'value',
           lambda v, step, record: _direct_short_limit(step) and _approved_at_its_limit(step)
           and same(v.numbers['shown'], _opens(step) * step.action.limit)
           and not more(v.numbers['beyond'], _opens(step)),
           'a direct SELL limit that opens; the gate approved the shares of the REQUEST that open (of a flip: '
           'the half beyond the position, whatever became of the half that only reduces it) at the CLIENT\'S '
           'limit, and was shown no more; and no more went out beyond the position than those shares'),
     Shape('I1a', 'unauthorised',
           lambda v, step, record: _opened_where_only_its_worth_refuses(step)
           and not more(v.numbers['beyond'], _opens(step)),
           'a direct SELL limit that opens, in a world that refuses it only for what it is worth; the gate '
           'approved the shares that open at the CLIENT\'S limit, and no more went out beyond the position'),
     Shape('I2', 'now', breaks_the_envelope_alone(_a_short_it_opened),
           'everything that stands outside the envelope was put there by the SELL orders of such requests')))


# ---------------------------------------------------------------------------
# FN-E  a failed replacement re-places an order whose cancellation the operator had requested
# ---------------------------------------------------------------------------

def _brought_back(step) -> float:
    """Shares in frames of the call that are, to the letter, a working order whose cancellation
    had ALREADY been requested when the call began: the same side, type, prices and what was
    left of it."""
    action = step.action
    going = [order for order in step.before.orders
             if order.cancel_requested and not order.done and (order.conid, order.side) == (action.conid, action.side)]
    back = 0.0
    for wire in step.received:
        if wire.what_if or wire.parent_id or (wire.conid, wire.side) != (action.conid, action.side):
            continue
        for index, order in enumerate(going):
            if (wire.order_type, wire.lmt_price, wire.aux_price, wire.trailing_percent) == \
                    (order.order_type, order.lmt_price, order.aux_price, order.trailing_percent) \
                    and same(shares(wire), left(order)):
                back += left(order)
                del going[index]
                break
    return back


FN_E = Finding(
    'FN-E', 'A failed replacement re-places an order whose cancellation the operator had already requested.',
    ('trading/executioner.py:331-342', 'trading/trading_runtime.py:4122-4154'),
    (Shape('I6', 'more',
           lambda v, step, record: same(v.numbers['sent'] - _brought_back(step), step.action.qty),
           'what was sent beyond the request (the rule says there is some) is exactly an order whose '
           'cancellation had been requested, again'),
     Shape('I1a', 'unauthorised',
           lambda v, step, record: step.action.kind == 'protect' and same(v.numbers['beyond'], _brought_back(step)),
           'what a protective order sent beyond the position (the rule says there is some) is exactly such an '
           'order, again')))


# ---------------------------------------------------------------------------
# FN-F  an exit is refused for exit legs it would have dropped
# ---------------------------------------------------------------------------

FN_F = Finding(
    'FN-F', 'An exit is refused for exit legs it would have dropped (spec.validate() runs before '
            'classification).',
    ('trading/trading_runtime.py:3334-3336', 'trading/proposal.py:279'),
    (Shape('I3', 'unplaced',
           lambda v, step, record: (step.action.kind, step.action.order_type) == ('expressive', 'MKT')
           and 'TRAIL' in step.action.legs and same(v.numbers['opening'], 0.0) and same(v.numbers['sent'], 0.0)
           and step.report.not_submitted and same(v.numbers['final'], 1.0),
           'a MARKET entry through the approve path that only reduces, asked with a trailing stop (which a '
           'MARKET entry may not carry, and a closing entry would have dropped): refused for good, nothing sent'),))


# ---------------------------------------------------------------------------
# FN-H  a protective leg is bound to its entry's fill, not to the position
# ---------------------------------------------------------------------------

def _flip_with_legs(call) -> bool:
    """An entry asked with legs (so through the approve path: no other takes any) that crosses
    the position: part of it reduces and the rest opens. (``call`` is the caller action that
    sent an order.)"""
    if not call.action.legs:
        return False
    covered = cover(call.before.truth[call.action.conid], call.action.side)
    return more(covered) and more(call.action.qty, covered)


def _a_leg_of_a_flip(order, call) -> bool:
    """An attached order that arrived in a flip asked with legs, on the other side of it."""
    return bool(order.parent_id) and order.side != call.action.side and _flip_with_legs(call)


def _a_flips_legs_are_awake(verdict, step, record) -> bool:
    """I2 'now': everything that stands outside the envelope, on the side the verdict is about,
    is the legs of flips asked with legs (awake while the position has not crossed)."""
    named = [order for order in step.after.orders if order.order_id in verdict.orders]
    sides = {order.side for order in named}
    if len(named) != len(verdict.orders) or len(sides) != 1:
        return False                        # an order the book does not show; or orders of both sides, or of none
    (side,) = sides
    return put_outside_by(_a_leg_of_a_flip, verdict, step, record, side)


def _a_flips_legs_wake_as_it_fills(verdict, step, record) -> bool:
    """I2 'entry-fills': in the state the entry the verdict names leads to (filled as far as
    the position goes, and no further) everything that stands outside the envelope on the
    other side is the legs of flips asked with legs. (Which entry it is that fills is not
    asked: the flip's own halves, or an order beside them. What is asked is whose shares are
    outside once it has.)"""
    named = [order for order in step.after.orders if order.order_id in verdict.orders]
    if len(verdict.orders) != 1 or len(named) != 1:
        return False                        # the rule names ONE order, the entry; and the book shows it
    (entry,) = named
    through = min(left(entry), cover(step.after.truth[entry.conid], entry.side))
    return put_outside_by(_a_leg_of_a_flip, verdict, step, record, 'BUY' if entry.side == 'SELL' else 'SELL',
                          filling=(entry.order_id, through))


FN_H = Finding(
    'FN-H', 'A protective leg is bound to its entry\'s fill, not to the position: a flip\'s stop can wake before '
            'the position has crossed; a stop outlives the position its entry was meant to open. DECISION NEEDED, '
            'not obviously a bug.',
    ('trading/trading_runtime.py:2229-2249', 'trading/trading_runtime.py:3756-3796'),
    (Shape('I2', 'entry-fills', _a_flips_legs_wake_as_it_fills,
           'everything that stands outside the envelope once the entry named has filled, as far as the position '
           'goes, is the legs of flips asked with legs'),
     Shape('I2', 'now', _a_flips_legs_are_awake,
           'everything that stands outside the envelope is the legs of flips asked with legs, awake while the '
           'position has not crossed')))


# ---------------------------------------------------------------------------
# FN-I  an exit attempted while the socket is down is journaled REJECTED
# ---------------------------------------------------------------------------

def _only_the_link_is_down(step) -> bool:
    conid, view = step.action.conid, step.before
    return (not view.session_up and same(view.reported[conid], view.truth[conid])
            and same(view.told[conid], view.truth[conid]))


FN_I = Finding(
    'FN-I', 'An exit attempted while the socket is down is journaled REJECTED: a retry with the link back '
            'replays the refusal.',
    ('trading/trading_runtime.py:2969', 'trading/trading_runtime.py:2387', 'trading/trading_runtime.py:2328',
     'trading/executioner.py:615'),
    (Shape('I3', 'final',
           lambda v, step, record: _only_the_link_is_down(step) and same(v.numbers['sent'], 0.0)
           and not step.evidence.cancels and not step.received,
           'the link was down when the call began, nothing else was in doubt, and nothing at all was sent'),))


# ---------------------------------------------------------------------------
# FN-J, FN-K, FN-L  a working exit is cancelled for the caller and the answer does not say so
# ---------------------------------------------------------------------------

def _crosses(numbers: Mapping) -> bool:
    return more(numbers['reducing']) and more(numbers['opening'])


def _still_asked_back(verdict, step) -> bool:
    """Every order the verdict names is still live when the call returns: the cancel the call
    sent for it is unconfirmed. (The rule names at least one order, and names only orders the
    call sent a cancel for.)"""
    named = [step.after.order(order_id) for order_id in verdict.orders]
    return all(order is not None and not order.done for order in named)


FN_J = Finding(
    'FN-J', 'An exit placed through the approve path does not say which working exits it cancelled.',
    ('messaging/trader_service_api.py:261-288', 'trading/trading_runtime.py:4045-4069'),
    (Shape('I5f', 'undisclosed',
           lambda v, step, record: step.action.kind == 'expressive' and step.report.ok
           and not step.report.disclosed,
           'a success through the approve path, whose answer names no cancelled order at all'),))

FN_K = Finding(
    'FN-K', 'A cancel requested and not confirmed in time is not named in the failure.',
    ('trading/executioner.py:336', 'trading/executioner.py:341'),
    (Shape('I5f', 'undisclosed',
           lambda v, step, record: not step.report.ok and not step.env.cancels_confirm
           and _still_asked_back(v, step),
           'a failure, in a world whose broker does not confirm a cancel in time, and every order named is '
           'still working with its cancel outstanding'),))

FN_L = Finding(
    'FN-L', 'A direct flip that places both halves loses the record of the exits its reduction cancelled.',
    ('trading/executioner.py:576', 'messaging/trader_service_api.py:264'),
    (Shape('I5f', 'undisclosed',
           lambda v, step, record: step.action.kind == 'simple' and step.report.ok and _crosses(v.numbers)
           and len(step.report.order_ids) >= 2 and not step.report.disclosed,
           'a success on the direct path of an order that crosses the position, with both halves placed'),))


# ---------------------------------------------------------------------------
# FN-M  with a turnover cap on, an unvaluable MARKET open blocks every later open
# ---------------------------------------------------------------------------

def _turnover_cap_on(step) -> bool:
    limits = dict(scenario(step, 'limits'))
    return any(limits.get(name, 0) > 0 for name in ('max_daily_open_notional',
                                                    'max_daily_open_notional_per_strategy'))


def _opened(order, record: Sequence) -> bool:
    """The order was an OPEN when it was sent: the position its caller found covered none of its
    side. (An exit's row in the audit trail does not count against a turnover cap; nor does an
    order no caller asked for count here.)"""
    call = sender(order, record)
    return call is not None and not more(cover(call.before.truth[order.conid], order.side))


def _an_unvalued_open_has_not_traded(step, record: Sequence) -> bool:
    """An order that was in the book when the call began (so an EARLIER step brought it) was an
    open, its row in the audit trail says it could not be valued, and it has traded nothing:
    it is working still, or it ended unfilled and never will trade. (Its first fill values it.)"""
    unvalued = {row.order_id for each in record for row in each.evidence.audit if not row.evaluable}
    return any(order.order_id in unvalued and same(order.filled, 0.0) and _opened(order, record)
               for order in step.before.orders)


FN_M = Finding(
    'FN-M', 'With a turnover cap on, one MARKET open on an instrument without a live stream is recorded as '
            'unvaluable and every later open is refused until it trades. One that is cancelled instead never '
            'does: opens are then refused for the rest of the day. Cap off by default.',
    ('trading/executioner.py:185-198', 'trading/executioner.py:242-258', 'trading/risk_gate.py:396-406',
     'trading/risk_gate.py:448-498'),
    (Shape('I12', 'unplaced',
           lambda v, step, record: _turnover_cap_on(step) and _an_unvalued_open_has_not_traded(step, record)
           and same(v.numbers['sent'], 0.0) and not step.report.ok,
           'a turnover cap is on, an earlier open the audit trail could not value has traded nothing, and the '
           'open was refused with nothing sent'),))


# ---------------------------------------------------------------------------
# FN-T  after a restart on a database with history, opens are refused until the replay retry
# ---------------------------------------------------------------------------

REPLAY_RETRY_S = 30.0               # production retries the execution replay this long after a connect
ZMQ_SERVERS = 2                     # ... and a boot returns two ZMQ starts after it (message bus, RPC server)


def _inside_the_replay_window(step, record: Sequence) -> bool:
    """The newest restart before this step was of a process whose ZMQ servers take time to
    start, on a database that already held executions, and the replay retry has not come yet.
    (The record ends at this step, which is a caller action: every restart in it came before.)"""
    restarts = [earlier for earlier in record if earlier.kind == 'restart']
    if not restarts:
        return False
    restart = restarts[-1]
    zmq_start = scenario(restart, 'zmq_start')
    return (zmq_start > 0 and any(more(order.filled) for order in restart.before.orders)
            and step.at - restart.at < REPLAY_RETRY_S - ZMQ_SERVERS * zmq_start)


FN_T = Finding(
    'FN-T', 'After a restart on a database with execution history, if the start-up replay finishes before '
            'connect() attaches the event store, the tracker comes up replay_required and every open is refused '
            '"execution journal degraded" until the 30 s replay retry repairs it. The refusal is journaled '
            'REJECTED.',
    ('trading/trading_runtime.py:392', 'trading/trading_runtime.py:435-441', 'trading/trading_runtime.py:3055',
     'trading/trading_runtime.py:3074'),
    (Shape('I12', 'unplaced',
           lambda v, step, record: _inside_the_replay_window(step, record) and not _turnover_cap_on(step)
           and same(v.numbers['sent'], 0.0) and not step.report.ok and not step.received,
           'an open refused with nothing on the wire (not even a margin preview), before the replay retry that '
           'follows a restart with slow ZMQ servers on a database with executions'),))


# ---------------------------------------------------------------------------
# The register
# ---------------------------------------------------------------------------

PINNED = (FN_A, FN_B, FN_C, FN_D, FN_E, FN_F, FN_H, FN_I, FN_J, FN_K, FN_L, FN_M, FN_T)

# The design's findings (FINAL.md section 9), by id.
DESIGN = ('FN-A', 'FN-B', 'FN-C', 'FN-D', 'FN-E', 'FN-F', 'FN-G', 'FN-H', 'FN-I', 'FN-J', 'FN-K', 'FN-L', 'FN-M',
          'FN-T')

# Findings of the design that have no predicate here, and what each waits for. A finding
# is pinned by the component that can RUN its sequence: a predicate nobody has seen match
# the real verdict is a guess.
NOT_PINNED_HERE = {
    'FN-G': 'to-market re-creates a stop leg the operator had cancelled (sdk.py:1469-1477). Its sequence goes '
            'through the real MMR.to_market on the SDK bridge, which is the bridge component\'s (C09 of the '
            'design); the predicate is written there, with its positive.',
}

# Found while building this harness, OUTSIDE the design's catalogue (which has one API
# client): on record here, with its strict xfail where it was found, and with no predicate,
# because no scenario of the model has a second client and so nothing has to answer for it.
# id -> (the finding, where, the test that pins it).
BEYOND_THE_CATALOGUE = {
    'FN-U': ('A working order that ANOTHER API client (TWS, a second tool) placed after this process last listed '
             'all open orders is invisible to reduction coordination, which reads the session\'s own open trades: a '
             'close goes out in full beside it, and the book can sell more than is held (I2). Rests on a broker '
             'behaviour nobody has measured here: that IB announces an order only to the client that placed it.',
             ('trading/trading_runtime.py:1744-1770', 'trading/executioner.py:270-271'),
             'tests/test_execution_model_judge.py::test_finding_fn_u_a_close_beside_another_clients_working_exit_'
             'stays_inside_the_position'),
}
