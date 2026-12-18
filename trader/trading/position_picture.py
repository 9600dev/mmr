"""Is the broker's position report for an instrument BEHIND this service's own fills?

An order waits, before the account order lock, for the position picture it is
judged on (``Trader._position_picture_behind``; the owner's answer A of
2026-12-16, "Wait 2 s, then as today" - the bound, which this module is
handed and does not hold, was raised to 3 s on 2026-12-19 after the paper
measurement of that day, below). One of the states it waits in is: an
order of this service's own has filled, and the position the broker reports
does not reflect that fill yet. This module is the arithmetic of that state
and nothing else (the owner's answer 2 of 2026-12-18, "Compare with expected
size"): remember what the broker last TOLD for the instrument, add what the
own orders have FILLED, and

    the report is BEHIND exactly while the size told is not the size the own
    fills seen explain AND the latest own fill was seen less than the bound
    ago.

WHY NOT "the first position message after the fill ends it". Measured on the
paper gateway (six one-share fills, 2026-12-14 to 2026-12-16; times relative
to the fill's own Filled status):

  * a fill that OPENS a position from flat: a position message with the OLD
    size at +0.016 s, and the size that reflects the fill at +1.42 / +1.50 s.
    The first message says nothing new and must not end the state;
  * a fill that CLOSES a position to flat, an ADD beside a holding and a
    PARTIAL SALE: the message with the NEW size arrived 0.005 to 0.022 s
    BEFORE the fill's own status, and the later messages repeat it. There is
    nothing to wait for, and nothing must start a wait.

Measured again in the US regular session (the paper gateway, 2026-12-19,
about forty fills): the report was late for one kind of fill and no other -
the FIRST fill in a name the account's position list has no row for,
thirteen of thirteen, the size that reflects the fill 0.907 to 1.947 s after
it (four of them within 100 ms of 2 s, the bound of that day: hence 3 s).
Every other fill - also an opening in a name that has a row of size zero -
was reported 0.004 to 0.009 s BEFORE its own status.

WHY NOT "a message that takes the size past what the fills explain ends it"
(this module's first rule, found wrong in review). An entry BUY 100 from flat
and, half a second later, its own stop leg SELL 40: the report of the first
fill - "100" - arrives while 60 are held. It moves the size past what the two
fills explain together, and it is still one fill BEHIND. Which side a gap is
on says nothing once own fills went both ways; what tells is whether an own
fill is young.

THE STATE, per instrument (``Picture``, immutable):

  told      the size the broker last told (None: no readable size is known -
            then nothing is expected and nothing is awaited);
  gap       (what the own fills seen say the size should be) - told. 0.0: in
            step;
  fill_at   when (the caller's clock, seconds) the latest own fill was
            counted, None: none was. It is kept while in step: a message that
            then moves the size away from what the fills explain is judged
            against it;
  moved_at  when the gap was last made or moved (the look-back runs from it).

THE TRANSITIONS, each a pure function of the state and one event:

  ``after_own_fill``          gap += the fill's signed quantity (BUY +,
                              SELL -); the latest own fill is this one;
  ``after_position_message``  gap -= (the size told now - the size told
                              before); a message that repeats the size
                              changes nothing; a message is no fill;
  ``after_positions_read``    a completed read of the account's positions:
                              the size it lists (0.0 for an instrument it
                              does not list), in step, no fill remembered;
  ``settled``                 what is too old is forgotten: a gap, once the
                              bound after the latest own fill is up AND the
                              look-back after its last move is up. Both
                              transitions above apply it first.

and THE QUESTION an order asks: ``behind_until`` - the instant the wait for
the report ends at the latest (the latest own fill + the bound), or None: not
behind.

A gap with NO own fill inside the bound is the report running AHEAD of a
fill's own event (or something this service did not do): not behind. It is
kept for the look-back, so that the fill's event, when it comes, finds its
report already there and cancels it.

So nothing lasts. What the own fills cannot explain - a trade typed into TWS
or made by another API client on the instrument within the bound of an own
fill, a lost message, the report of the NEXT own fill in the milliseconds
before that fill's own event - leaves the size told different from what the
fills explain, and costs an order asked within the bound of the latest own
fill a wait until the size is explained or that bound is up: never beyond the
fill's own bound. A fill older than the bound starts no wait at all. The cost
of forgetting: a report that comes LATER than the bound is taken, for the
look-back, for the early report of a fill that follows it - an own fill of
the same size inside that quarter second then reads as reported, and the
order is judged on the picture there is, as before this rule.

THE LOOK-BACK (``LOOK_BACK_S``, 0.25 s). A position message that moves the
size with no own fill inside the bound is remembered for this long as "the
report of a fill whose own event is on its way". The report ran ahead by at
most 0.022 s on the gateway as measured; the look-back is about ten times
that. Too SHORT and the early report is forgotten before the fill's event:
the fill then reads as unreported and an order asked within the bound waits
until the bound after the fill is up - needlessly, inside the cost the owner
accepted. Too LONG and a change this service did not make, of exactly the
size of an own fill that follows within the look-back, is taken for that
fill's report: no wait, and the order is judged on the picture there is, as
before this rule.

SIZES ARE COMPARED WITH A TOLERANCE (``in_step``), never by float equality:
0.1 + 0.2 - 0.3 is in step. A gap inside the tolerance is made an exact 0.0
at every step, so rounding does not accumulate. A size that cannot be read -
None, NaN, an infinity, IBKR's "no value" numbers - is no size: the picture
then holds no expectation and remembers no fill (``told`` None, gap 0.0,
``fill_at`` None) until a readable one is told.

THE SELF-CHECKS OF THIS MODULE, AND WHERE THEY MAY BE MET. The plain
functions carry NO runtime contract: the Trader runs them on the broker's own
events (a fill seen, a position message, a completed read), where a contract
that failed would cost the lifecycle tracker or the positions observer its
event. Their rules are stated as contracts on forms of their own
(``checked_*``, the end of this module) - the arithmetic itself, not only its
bounds: a body that never waits, that ends the state at any new size, or that
counts a fill with the wrong sign fails a clause. One of those forms is asked
at runtime, in ONE place and in the one form the owner allows a self-check
where an exit can pass (answer C of 2026-12-16, "guarded and counted"):
``checked_behind_until``, by ``Trader._report_behind_until``, through
``Trader._asked_guarded`` - a contract that fails there is caught, said and
counted, and the order goes on as "not behind": judged on the picture there
is, as before this rule. The other two are asked by CrossHair and by the
tests and by nothing under ``trader/``. Contracts are ``deal.pre`` /
``deal.ensure`` with ``deal.safe``; ``deal.has()`` / ``deal.pure`` are
deliberately absent (at runtime they replace ``sys.stdout``, ``sys.stderr``
and ``socket.socket`` process-wide for the duration of the call, and this
runs inside a multi-threaded service).
"""
from __future__ import annotations

import math
from typing import NamedTuple, Optional

import deal

#: How long a position message that moved the size with no own fill inside
#: the bound is taken for the report of a fill whose own event is still to
#: come.
LOOK_BACK_S = 0.25
#: Two sizes are the same when they differ by no more than this ...
ABSOLUTE_TOLERANCE = 1e-9
#: ... or by no more than this part of the larger magnitude involved.
RELATIVE_TOLERANCE = 1e-12
#: IBKR's "no value" numbers are at or above this magnitude.
NO_VALUE = 1e300


class Picture(NamedTuple):
    """What is known of one instrument's position report (see the module)."""
    told: Optional[float]
    gap: float
    fill_at: Optional[float]
    moved_at: float


#: Nothing has been told of the instrument: nothing is expected.
UNKNOWN = Picture(None, 0.0, None, 0.0)
#: The instrument is flat by a completed read that does not list it.
FLAT = Picture(0.0, 0.0, None, 0.0)


def readable(value: Optional[float]) -> bool:
    """A size, or a signed fill, that can be reckoned with: a number that is
    finite and below IBKR's "no value" magnitude. Never raises."""
    return (isinstance(value, (int, float)) and not isinstance(value, bool)
            and math.isfinite(value) and abs(value) < NO_VALUE)


def in_step(difference: float, scale: float) -> bool:
    """Is ``difference`` nothing, for sizes of magnitude ``scale``?"""
    return abs(difference) <= max(ABSOLUTE_TOLERANCE, RELATIVE_TOLERANCE * scale)


def _within(at: float, now: float, span: float) -> bool:
    """``now`` lies in [at, at + span). False for a clock that cannot be read
    (NaN compares False): what cannot be told is not kept."""
    return at <= now < at + span


def fill_is_young(picture: Picture, now: float, bound: float) -> bool:
    """An own fill was counted for the instrument less than ``bound`` ago."""
    fill_at = picture.fill_at
    return fill_at is not None and _within(fill_at, now, bound)


def settled(picture: Picture, now: float, bound: float, look_back: float) -> Picture:
    """``picture`` with what is too old forgotten: its gap, once ``bound``
    after the latest own fill is up and ``look_back`` after the gap's last
    move is up. The size told and the two instants stay."""
    if (picture.gap == 0.0 or fill_is_young(picture, now, bound)
            or _within(picture.moved_at, now, look_back)):
        return picture
    return Picture(picture.told, 0.0, picture.fill_at, picture.moved_at)


def after_own_fill(picture: Picture, signed: float, now: float, bound: float, look_back: float) -> Picture:
    """An own order was seen to fill ``signed`` more (BUY +, SELL -) at
    ``now``.

    With no size told there is nothing to expect from, and nothing changes.
    Otherwise the gap grows by the fill, and the latest own fill is this one.
    In step: the report of this fill had run ahead of it, or it undid an
    earlier own fill that no report had told yet - either way the size told
    is the size the fills explain. Not in step: the report is BEHIND, until
    the bound after this fill."""
    current = settled(picture, now, bound, look_back)
    told = current.told
    if told is None or not readable(signed) or signed == 0.0 or not math.isfinite(now):
        return current
    gap = current.gap + signed
    if in_step(gap, max(abs(current.gap), abs(signed), abs(told))):
        gap = 0.0
    return Picture(told, gap, now, now)


def after_position_message(picture: Picture, size: Optional[float], now: float, bound: float,
                           look_back: float) -> Picture:
    """The broker told ``size`` for the instrument at ``now``.

    A size that cannot be read leaves no expectation and no fill remembered.
    A first readable size is what is told, in step. A size that REPEATS what
    was told changes nothing at all. Otherwise the gap shrinks by the change:
    to nothing where this was the report the fills were waiting for;
    otherwise the size told is not what the own fills explain - BEHIND while
    the latest own fill is inside the bound (a report that carries an earlier
    fill and not a later one, on either side; a trade made elsewhere), AHEAD
    of a fill's own event where no own fill is that young. A message is no
    fill: it never changes when the latest own fill was, so it never moves
    the end of a wait."""
    if not readable(size) or size is None:
        return Picture(None, 0.0, None, picture.moved_at)
    current = settled(picture, now, bound, look_back)
    told = current.told
    if told is None:
        return Picture(size, 0.0, current.fill_at, current.moved_at)
    change = size - told
    if in_step(change, max(abs(size), abs(told))):
        return picture
    gap = current.gap - change
    if in_step(gap, max(abs(current.gap), abs(size), abs(told))) or not math.isfinite(now):
        return Picture(size, 0.0, current.fill_at, current.moved_at)
    return Picture(size, gap, current.fill_at, now)


def after_positions_read(size: Optional[float]) -> Picture:
    """A read of the account's positions has completed: the instrument is at
    the size the read lists for it (the caller hands 0.0 for an instrument
    the read does not list), and every fill seen before is reflected - none
    is remembered. A size that cannot be read leaves no expectation."""
    if not readable(size) or size is None:
        return UNKNOWN
    return Picture(size, 0.0, None, 0.0)


def out_of_step(picture: Picture) -> bool:
    """The size told is not the size the own fills seen explain - whatever
    the age of the gap and whoever made it."""
    return picture.told is not None and picture.gap != 0.0


def behind_until(picture: Picture, now: float, bound: float) -> Optional[float]:
    """The instant until which, at the latest, the position report for the
    instrument is BEHIND the own fills seen - the latest own fill + ``bound``
    - or None: it is not behind (in step; no own fill inside the bound; no
    size told)."""
    fill_at = picture.fill_at
    if fill_at is None or not out_of_step(picture) or not _within(fill_at, now, bound):
        return None
    return fill_at + bound


# ---------------------------------------------------------------------------
# The contracted forms (the head of this module says which is asked where).
# ---------------------------------------------------------------------------

def well_formed(picture: Picture) -> bool:
    """A picture the transitions build: a readable size or none; a finite
    gap; with no size told, no gap and no fill remembered; finite clocks."""
    fill_at = picture.fill_at
    return (isinstance(picture, Picture)
            and (picture.told is None or readable(picture.told))
            and readable(picture.gap)
            and (fill_at is None or (isinstance(fill_at, (int, float)) and not isinstance(fill_at, bool)
                                     and math.isfinite(fill_at)))
            and isinstance(picture.moved_at, (int, float)) and math.isfinite(picture.moved_at)
            and (picture.told is not None or (picture.gap == 0.0 and fill_at is None)))


def _clocks(picture: Picture, now: float, bound: float, look_back: float) -> bool:
    """The clock has not gone backwards, and the two spans are spans - the
    bound one that this clock can tell from nothing (a bound that vanishes
    when it is added to ``now`` in floating point is no time to wait)."""
    fill_at = picture.fill_at
    return (math.isfinite(now) and abs(now) < 1e12 and abs(picture.moved_at) < 1e12 and now >= picture.moved_at
            and (fill_at is None or (abs(fill_at) < 1e12 and now >= fill_at))
            and math.isfinite(bound) and 0.0 < bound <= 1e6 and now < now + bound
            and math.isfinite(look_back) and 0.0 <= look_back <= bound)


def _sizes(picture: Picture) -> bool:
    """A picture in magnitudes a position can have."""
    return well_formed(picture) and (picture.told is None or abs(picture.told) < 1e12) and abs(picture.gap) < 1e12


def _a_fill_can_be_counted(picture: Picture, signed: float, now: float, bound: float, look_back: float) -> bool:
    """Precondition of ``checked_after_own_fill``."""
    return (_sizes(picture) and readable(signed) and signed != 0.0 and abs(signed) < 1e12
            and _clocks(picture, now, bound, look_back))


def _a_message_can_be_noted(picture: Picture, size: Optional[float], now: float, bound: float,
                            look_back: float) -> bool:
    """Precondition of ``checked_after_position_message``."""
    return (_sizes(picture) and (size is None or isinstance(size, (int, float)))
            and (size is None or not readable(size) or abs(size) < 1e12)
            and _clocks(picture, now, bound, look_back))


def _can_be_asked(picture: Picture, now: float, bound: float) -> bool:
    """Precondition of ``checked_behind_until``."""
    fill_at = picture.fill_at
    return (well_formed(picture) and math.isfinite(now) and abs(now) < 1e12
            and (fill_at is None or abs(fill_at) < 1e12)
            and math.isfinite(bound) and 0.0 < bound <= 1e6)


def _the_size_told_stands(picture: Picture, result: Picture) -> bool:
    """Contract clause: a fill never changes the size told, and with no size
    told nothing is expected and no fill is remembered."""
    return result.told == picture.told and (picture.told is not None
                                            or (result.gap == 0.0 and result.fill_at is None))


def _the_gap_grows_by_the_fill(picture: Picture, signed: float, now: float, bound: float, look_back: float,
                               result: Picture) -> bool:
    """Contract clause: with a size told, the gap after an own fill is the
    gap that stood (what is too old forgotten) plus the fill's signed
    quantity - exactly 0.0 where that is in step."""
    before = settled(picture, now, bound, look_back)
    told = before.told
    if told is None:
        return True
    gap = before.gap + signed
    if in_step(gap, max(abs(before.gap), abs(signed), abs(told))):
        return result.gap == 0.0
    return result.gap == gap


def _a_fill_is_the_latest_and_waited_for(picture: Picture, now: float, bound: float, result: Picture) -> bool:
    """Contract clause: with a size told, the latest own fill is this one;
    the report is behind until the bound after it wherever the gap is not
    nothing, and not behind where it is."""
    if picture.told is None:
        return behind_until(result, now, bound) is None
    if result.fill_at != now:
        return False
    until = behind_until(result, now, bound)
    return until is None if result.gap == 0.0 else until == now + bound


def _tells_the_size(size: Optional[float], result: Picture) -> bool:
    """Contract clause: the picture holds the size the message told (a
    repeated size: the one already held, which is the same), or none where
    the size cannot be read - and then nothing is expected and no fill is
    remembered."""
    if not readable(size) or size is None:
        return result.told is None and result.gap == 0.0 and result.fill_at is None
    told = result.told
    return told is not None and in_step(told - size, max(abs(told), abs(size)))


def _a_repeated_size_changes_nothing(picture: Picture, size: Optional[float], result: Picture) -> bool:
    """Contract clause: a message that carries exactly the size already told
    leaves the picture as it was."""
    if readable(size) and picture.told is not None and size == picture.told:
        return result == picture
    return True


def _the_gap_shrinks_by_the_change(picture: Picture, size: Optional[float], now: float, bound: float,
                                   look_back: float, result: Picture) -> bool:
    """Contract clause: where a size was told before and another is told
    now, the gap after the message is the gap that stood (what is too old
    forgotten) less the change of the size told - exactly 0.0 where that is
    in step. A first size told is in step."""
    if not readable(size) or size is None:
        return True
    before = settled(picture, now, bound, look_back)
    told = before.told
    if told is None:
        return result.gap == 0.0
    change = size - told
    if in_step(change, max(abs(size), abs(told))):
        return True                     # a repeated size: the clause of its own
    gap = before.gap - change
    if in_step(gap, max(abs(before.gap), abs(size), abs(told))):
        return result.gap == 0.0
    return result.gap == gap


def _a_message_is_no_fill(picture: Picture, size: Optional[float], now: float, bound: float,
                          result: Picture) -> bool:
    """Contract clause: a position message never changes when the latest own
    fill was (a size that cannot be read: none is remembered). So after it
    the report is behind exactly where its gap is not nothing and that fill
    is inside the bound - until the bound after THAT fill, never later."""
    if not readable(size) or size is None:
        return result.fill_at is None and behind_until(result, now, bound) is None
    if result.fill_at != picture.fill_at:
        return False
    fill_at = picture.fill_at
    until = behind_until(result, now, bound)
    if result.gap != 0.0 and fill_at is not None and _within(fill_at, now, bound):
        return until == fill_at + bound
    return until is None


def _behind_exactly_while_out_of_step_and_a_fill_is_young(picture: Picture, now: float, bound: float,
                                                          result: Optional[float]) -> bool:
    """Contract clause: the answer is an instant if and only if a size is
    told, it is not the size the own fills explain, and the latest own fill
    was counted less than the bound ago - and the instant is the bound after
    that fill."""
    fill_at = picture.fill_at
    behind = (picture.told is not None and picture.gap != 0.0 and fill_at is not None
              and fill_at <= now < fill_at + bound)
    if not behind or fill_at is None:
        return result is None
    return result == fill_at + bound


def _never_later_than_the_bound(picture: Picture, now: float, bound: float, result: Optional[float]) -> bool:
    """Contract clause: the report is never behind at or after the bound
    after the latest own fill - and never with no own fill counted."""
    fill_at = picture.fill_at
    return result is None or (fill_at is not None and now < fill_at + bound)


@deal.pre(lambda picture, signed, now, bound, look_back: _a_fill_can_be_counted(picture, signed, now, bound, look_back),
          message='a fill is a signed quantity, counted on a picture the transitions built, on a clock '
                  'that has not gone backwards')
@deal.ensure(lambda _: _a_fill_is_the_latest_and_waited_for(_.picture, _.now, _.bound, _.result),
             message='after an own fill it is the latest; the report is behind until the bound after it '
                     'wherever the gap is not nothing')
@deal.ensure(lambda _: _the_gap_grows_by_the_fill(_.picture, _.signed, _.now, _.bound, _.look_back, _.result),
             message='the gap grows by the signed quantity of the fill')
@deal.ensure(lambda _: _the_size_told_stands(_.picture, _.result),
             message='a fill never changes the size told, and with no size told nothing is expected')
@deal.ensure(lambda _: well_formed(_.result), message='a transition builds a picture')
@deal.safe
def checked_after_own_fill(picture: Picture, signed: float, now: float, bound: float,
                           look_back: float) -> Picture:
    """``after_own_fill`` with its rule stated as a contract. Asked by
    CrossHair and the tests; the Trader runs the plain form on the broker's
    events (the head of this module)."""
    return after_own_fill(picture, signed, now, bound, look_back)


@deal.pre(lambda picture, size, now, bound, look_back: _a_message_can_be_noted(picture, size, now, bound, look_back),
          message='a position message tells a size or none, on a picture the transitions built, on a '
                  'clock that has not gone backwards')
@deal.ensure(lambda _: _a_repeated_size_changes_nothing(_.picture, _.size, _.result),
             message='a message that repeats the size told changes nothing')
@deal.ensure(lambda _: _a_message_is_no_fill(_.picture, _.size, _.now, _.bound, _.result),
             message='a position message is no fill: the report is behind at most until the bound after '
                     'the latest own fill, and exactly where its gap is not nothing inside that bound')
@deal.ensure(lambda _: _the_gap_shrinks_by_the_change(_.picture, _.size, _.now, _.bound, _.look_back, _.result),
             message='the gap shrinks by the change of the size told')
@deal.ensure(lambda _: _tells_the_size(_.size, _.result),
             message='the picture holds the size the message told, or none where it cannot be read')
@deal.ensure(lambda _: well_formed(_.result), message='a transition builds a picture')
@deal.safe
def checked_after_position_message(picture: Picture, size: Optional[float], now: float, bound: float,
                                   look_back: float) -> Picture:
    """``after_position_message`` with its rule stated as a contract. Asked
    by CrossHair and the tests; the Trader runs the plain form on the
    broker's events (the head of this module)."""
    return after_position_message(picture, size, now, bound, look_back)


@deal.pre(lambda picture, now, bound: _can_be_asked(picture, now, bound),
          message='the question is asked of a picture the transitions built, on a readable clock')
@deal.ensure(lambda _: _behind_exactly_while_out_of_step_and_a_fill_is_young(_.picture, _.now, _.bound, _.result),
             message='the report is behind exactly while the size told is not the size the own fills '
                     'explain and the latest own fill is inside the bound - until the bound after that fill')
@deal.ensure(lambda _: _never_later_than_the_bound(_.picture, _.now, _.bound, _.result),
             message='the report is never behind later than the bound after the latest own fill')
@deal.safe
def checked_behind_until(picture: Picture, now: float, bound: float) -> Optional[float]:
    """``behind_until`` with its rule stated as a contract: the question an
    ORDER asks before the account order lock. Asked in one guarded place,
    ``Trader._report_behind_until``: a contract that fails here never stops
    an order (the head of this module)."""
    return behind_until(picture, now, bound)
