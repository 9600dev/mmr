"""How much an emergency reduction may sell - pure, so it can be verified.

When the executor's own journal cannot carry an exit (a storage fault, a read
that fails mid-close) the exit still goes out, through the trader's
journal-independent reduce-only endpoint. Nothing durable can be consulted at
that moment, so its size is worked out from what is in memory:

1. ``emergency_inventory`` - what the holding owns RIGHT NOW: the last
   published quantity, plus opening fills and minus reducing fills the broker
   shows beyond the published checkpoints. It refuses - sizes nothing - when
   any of that cannot be trusted: a reducing order whose ownership is unproven,
   an order with no broker evidence yet, an ambiguous broker identity, an
   unreadable fill, an opening fill the captured exit authority never covered,
   or fills that may have taken the holding through flat.
2. ``emergency_reduction_quantity`` - that inventory clamped to the live broker
   position. More than the broker holds opens a short; more than is owned
   sells shares held by hand in the same instrument.

WHY THIS MODULE EXISTS
    The arithmetic was sixty lines inside ``AutoExecutor._retry_emergency_exits``
    (758 mutants, 133 surviving). Every test of the clamp had the broker flat
    or absent, so a clamp applied only THEN - asking for 140 shares against 60
    at the broker - passed all of them. The branch that lets an emergency exit
    past a durable close the trader merely deferred was executed by no test.

The two steps stay separate because the executor reads the broker position
only after step 1 has not refused; nothing here does I/O.

WHAT IS READ, AND WHEN
    ``emergency_inventory`` reads its observations in order, and of each one
    only the facts that decide something, in the order the inline loop it
    replaced read them: nothing more about a close request that was never
    submitted or an older holding's receipt, no fill before the broker identity
    is known to be unambiguous, no entry bar unless a later entry could make
    the request obsolete, and nothing at all past a refusal. For plain
    ``IntentObservation`` values that order is invisible. The executor goes
    through ``emergency_inventory_as_reached`` instead, which hands the sizing
    ``OnDemand`` observations in an ``AsReached`` book: memory is read when -
    and only when - the sizing asks. It matters when memory is not what it
    should be. Gathered up front, a payload the sizing has no reason to look at
    (a never-submitted close whose ``order_ids`` is null) stopped an emergency
    exit that could be sized, and a default standing in for a fact that could
    not be read (an opening with no entry bar) sized one that had always been
    refused - both measured against the inline loop on 2026-12-10, on books no
    writer produces today.

The contracts are ``deal.ensure`` / ``deal.raises`` only, on purpose:
``deal.has()`` / ``deal.pure`` swap ``sys.stdout``, ``sys.stderr`` and
``socket.socket`` process-wide for the duration of every call, and these
functions run on the executor's worker thread beside the strategy runtime's
event loop.
"""

import functools
import math
from typing import Any, Callable, Dict, Iterable, Iterator, List, NamedTuple, Optional, Tuple

import deal

from trader.trading.order_math import reducible_quantity

# Why nothing may be sized. The executor raises these as AutoExecutionError,
# word for word what it always logged.
UNPROVEN_REDUCTION = 'reducing order ownership requires reconciliation'
UNRESOLVED_EXECUTION = 'unresolved broker execution; emergency exit remains pending'
AMBIGUOUS_IDENTITY = 'ambiguous broker identity; ownership requires reconciliation'
UNREADABLE_FILLS = 'unreadable emergency fill quantities'
OUTSIDE_AUTHORITY = 'opening fill outside captured explicit exit authority'
CROSSED_FLAT = 'ownership may have crossed flat; refresh its epoch before emergency reduction'
REFUSALS = (UNPROVEN_REDUCTION, UNRESOLVED_EXECUTION, AMBIGUOUS_IDENTITY, UNREADABLE_FILLS,
            OUTSIDE_AUTHORITY, CROSSED_FLAT)


class IntentObservation(NamedTuple):
    """What memory holds about ONE intent of the holding's (strategy, instrument).

    ``opening``               an OPEN intent; every other kind reduces the holding.
    ``unsubmitted_close``     a close request with no physical submission behind it.
    ``ownership_proven``      (reducing) bound to an ownership epoch and not marked unresolved.
    ``current_holding``       (reducing) that epoch is the holding being reduced.
    ``terminal``              the intent's own status is final.
    ``unsent_waiting_close``  a close that is WAITING with no proposal and no order ids:
                              the trader deferred it, nothing of it is at the broker.
    ``fills``                 the ``filled`` cell of every broker row matched to the intent,
                              as reported (empty when no row matched).
    ``ambiguous``             one of those rows carries an ambiguous broker identity.
    ``checkpoint``            how much of the intent's fills the published quantity already includes.
    ``covered``               (opening) the captured explicit exit authority accepts this opening.
    ``entry``                 (opening) its entry bar, as canonical text. Compared only for an
                              opening with unseen fills that a request bound to an entry does
                              not cover; None is no entry, and comparing it is an error.
    """
    opening: bool
    unsubmitted_close: bool
    ownership_proven: bool
    current_holding: bool
    terminal: bool
    unsent_waiting_close: bool
    fills: Tuple[float, ...]
    ambiguous: bool
    checkpoint: float
    covered: bool
    entry: Optional[str]


class OnDemand:
    """An ``IntentObservation`` whose facts are read when the sizing asks for them.

    ``OnDemand(opening=..., fills=..., ...)`` takes one function of no
    arguments per fact. Asking for a fact calls its function - once; the answer
    is kept - and a fact nobody asks for is never read. A function that raises
    is the fact that could not be read: the exception reaches whoever asked,
    and asking again reads again.

    It is not a tuple: only reading a fact by name works. ``read()`` shows the
    facts read so far.
    """
    __slots__ = ('_sources', '_known')

    def __init__(self, **sources: Callable[[], Any]) -> None:
        self._sources = sources
        self._known: Dict[str, Any] = {}

    def __getattr__(self, fact: str) -> Any:
        # Reached only for names that are not attributes: the facts.
        if fact.startswith('_') or fact not in self._sources:
            raise AttributeError(fact)
        if fact not in self._known:
            self._known[fact] = self._sources[fact]()
        return self._known[fact]

    def read(self) -> Dict[str, Any]:
        """The facts read so far, by name (a copy)."""
        return dict(self._known)


class AsReached:
    """A book of observations taken from ``source`` only as far as it is read.

    Iterating yields what was already taken and then takes on; iterating again
    replays (the contract on ``emergency_inventory`` re-reads the book it has
    just sized). Nothing is taken from ``source`` until the sizing reaches it,
    so an intent past a refusal is never looked at. ``reached()`` shows the
    observations taken so far.
    """
    __slots__ = ('_source', '_reached')

    def __init__(self, source: Iterable[Any]) -> None:
        self._source = iter(source)
        self._reached: List[Any] = []

    def __iter__(self) -> Iterator[Any]:
        position = 0
        while True:
            if position == len(self._reached):
                try:
                    self._reached.append(next(self._source))
                except StopIteration:
                    return
            yield self._reached[position]
            position += 1

    def reached(self) -> Tuple[Any, ...]:
        """The observations taken so far, in order."""
        return tuple(self._reached)


class EmergencySizing(NamedTuple):
    """``quantity`` is what the holding owns now; it is 0.0 whenever ``refusal``
    says why nothing may be sized or ``superseded`` says the request is obsolete
    (a later entry owns the holding period)."""
    quantity: float
    refusal: Optional[str]
    superseded: bool


# A `filled` cell that is not a number at all, and an opening's entry bar that
# is None where it has to be compared: both raised out of the inline loop too.
@deal.raises(TypeError, ValueError, OverflowError)
@deal.ensure(
    lambda _: _.result.refusal is None or _.result.refusal in REFUSALS)
@deal.ensure(
    lambda _: bool((_.result.refusal is None and not _.result.superseded) or _.result.quantity == 0.0),
    message='a refused or superseded request sizes nothing')
@deal.ensure(
    lambda _: not (_.result.refusal is not None and _.result.superseded),
    message='a request is refused or superseded, never both')
@deal.ensure(
    # Published plus every opening fill beyond its checkpoint, added in the
    # order the sizing adds them (so the comparison is exact in floating point).
    # Guarded by type: a holding that is not a number at all comes back as it
    # went in when no receipt touches it, and this clause must not be what
    # raises (the executor converts with float() before it calls). NaN is
    # recognised as the one number that differs from itself, not with
    # math.isnan: that converts to float first and raises OverflowError for an
    # int too large for one - a holding the body hands back as it came.
    lambda _: bool(
        _.result.refusal is not None or _.result.superseded
        or not isinstance(_.result.quantity, (int, float)) or _.result.quantity != _.result.quantity
        or _.result.quantity <= functools.reduce(
            lambda bound, seen: (bound + max(0.0, sum([float(value) for value in seen.fills]) - seen.checkpoint)
                                 if seen.opening and seen.fills else bound),
            _.observations, _.owned_quantity)),
    message='the holding never owns more than was published plus the opening fills seen since')
@deal.ensure(
    lambda _: bool(
        _.result.refusal is not None or _.result.superseded
        or all(seen.opening or seen.unsubmitted_close or seen.ownership_proven for seen in _.observations)),
    message='nothing is sized while a reducing order\'s ownership is unproven')
def emergency_inventory(
    owned_quantity: float,
    observations: Tuple[IntentObservation, ...],
    scoped: bool,
    expected_entry: Optional[str],
) -> EmergencySizing:
    """What the holding owns now, from the published quantity and unseen fills.

    ``owned_quantity``  the last published attributed quantity.
    ``observations``    one per intent of the (strategy, instrument), in journal order:
                        ``IntentObservation`` values, or anything that answers to the
                        same names and can be iterated twice (``OnDemand`` in ``AsReached``).
    ``scoped``          the exit request captured an explicit authority (a strategy SELL).
    ``expected_entry``  the entry bar the request is bound to (a timer), or None.

    Each intent contributes the fills beyond its checkpoint: an opening adds
    them, a reducing order of the CURRENT holding subtracts them. Reducing
    orders of an older holding and close requests that were never submitted
    contribute nothing.

    The order of the reads below is part of the behaviour (see the module
    header): a fact is read only where it decides something, and none after a
    refusal or a supersession. The clauses above read nothing the body did not.
    """
    quantity = owned_quantity
    opening_delta = 0.0
    reducing_delta = 0.0
    for observation in observations:
        if not observation.opening:
            if observation.unsubmitted_close:
                continue
            if not observation.ownership_proven:
                return EmergencySizing(0.0, UNPROVEN_REDUCTION, False)
            if not observation.current_holding:
                continue  # an old holding's receipt is not a current inventory delta
        if not observation.fills and not observation.terminal:
            if observation.unsent_waiting_close:
                continue  # close claim exists, but no submission has begun
            return EmergencySizing(0.0, UNRESOLVED_EXECUTION, False)
        if not observation.fills:
            continue
        if observation.ambiguous:
            return EmergencySizing(0.0, AMBIGUOUS_IDENTITY, False)
        fills = [float(value) for value in observation.fills]
        if not all(math.isfinite(value) and value >= 0 for value in fills):
            return EmergencySizing(0.0, UNREADABLE_FILLS, False)
        delta = max(0.0, sum(fills) - observation.checkpoint)
        # Read for every receipt that counts, with or without unseen fills: an
        # authority that cannot be read stops the sizing, it is not skipped.
        covered = observation.covered
        if delta > 0 and observation.opening and scoped and not covered:
            return EmergencySizing(0.0, OUTSIDE_AUTHORITY, False)
        if delta > 0 and observation.opening and not covered and expected_entry is not None:
            # An opening's entry is text. One that is None is not "no later
            # entry": the comparison below raises TypeError, as it did inline,
            # and nothing is sized. (A guard that skipped the comparison
            # instead sized a reduction the inline loop had refused.)
            entry: Any = observation.entry
            if entry > expected_entry:
                # Storage may still expose the old entry while a fresh broker
                # receipt proves a later BUY now owns the holding period. Do
                # not execute its old timer.
                return EmergencySizing(0.0, None, True)
        if observation.opening:
            opening_delta += delta
        else:
            reducing_delta += delta
        quantity += delta if observation.opening else -delta
    if opening_delta > 0 and reducing_delta >= owned_quantity:
        return EmergencySizing(0.0, CROSSED_FLAT, False)
    return EmergencySizing(quantity, None, False)


def emergency_inventory_as_reached(
    owned_quantity: float,
    source: Iterable[OnDemand],
    scoped: bool,
    expected_entry: Optional[str],
) -> EmergencySizing:
    """``emergency_inventory`` over observations that are read as it asks.

    ``source`` yields one ``OnDemand`` per intent, in journal order, and is
    advanced only as far as the sizing goes (it may be a generator).

    A fact that cannot be read surfaces as the exception its read raised. The
    ``deal.raises`` declaration on ``emergency_inventory`` is about its own
    arithmetic over plain values and would re-label anything else as a contract
    error; a read can fail with anything, and the inline loop let that reach
    the executor's handler as itself.
    """
    # Typed Any: the book answers to the names of an IntentObservation and can
    # be iterated twice, which is all the sizing and its contract ask of it.
    book: Any = AsReached(source)
    try:
        return emergency_inventory(owned_quantity, book, scoped, expected_entry)
    except deal.RaisesContractError as undeclared:
        unreadable: BaseException = undeclared.__cause__ or undeclared
    raise unreadable


@deal.ensure(
    # Guarded by type: a broker quantity that is not a number at all answers
    # 0.0 (the clamp's own rule), and this clause must not be what raises.
    lambda _: bool(not (isinstance(_.owned_now, (int, float)) and isinstance(_.broker_quantity, (int, float))
                        and math.isfinite(_.owned_now) and _.owned_now > 0
                        and math.isfinite(_.broker_quantity) and _.broker_quantity > 0)
                   or _.result == min(float(_.owned_now), float(_.broker_quantity))),
    message='a readable holding against a readable position is reduced by the smaller of the two')
@deal.ensure(
    lambda _: _.result >= 0.0,
    message='an emergency reduction is never negative')
@deal.ensure(
    lambda _: bool(_.result == 0.0 or (math.isfinite(_.broker_quantity) and 0 < _.result <= _.broker_quantity)),
    message='the emergency reduction would OVERSELL the live broker position')
@deal.ensure(
    lambda _: bool(_.result == 0.0 or (math.isfinite(_.owned_now) and _.result <= _.owned_now)),
    message='the emergency reduction exceeds what the holding owns')
def emergency_reduction_quantity(owned_now: float, broker_quantity: float) -> float:
    """How much of ``owned_now`` may be sold against a broker position of
    ``broker_quantity``. 0.0 means "none, or not knowable": nothing is sent.

    The clamp is ``order_math.reducible_quantity`` - a negative, NaN or
    infinite number on either side is 0.0, never a guess.
    """
    return reducible_quantity(max(0.0, owned_now), broker_quantity)
