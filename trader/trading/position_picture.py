"""Is the broker's position report for an instrument BEHIND this service's own fills?

An order waits, before the account order lock, for the position picture it is
judged on (``Trader._position_picture_behind``; the owner's answer A of
2026-12-16, "Wait 2 s, then as today"). One of the states it waits in is: an
order of this service's own has filled, and the position the broker reports
does not reflect that fill yet. This module is the arithmetic of that state
and nothing else (the owner's answer 2 of 2026-12-18, "Compare with expected
size"): remember what the broker last TOLD for the instrument, add what the
own orders have FILLED, and the report is behind exactly while the broker
tells something else - for at most the bound after the latest fill.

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

THE STATE, per instrument (``Picture``, immutable):

  told      the size the broker last told (None: no readable size is known -
            then nothing is expected and nothing is awaited);
  gap       (what the own fills seen say the size should be) - told. 0.0: in
            step;
  by_fill   who made the gap. True: an own fill did - the report is BEHIND.
            False: a position message did - the report ran AHEAD of the
            fill's own event (or something this service did not do traded);
  at        when (the caller's clock, seconds): the latest own fill while
            behind; the message that made the gap while ahead.

THE TRANSITIONS, each a pure function of the state and one event:

  ``after_own_fill``          gap += the fill's signed quantity (BUY +,
                              SELL -);
  ``after_position_message``  gap -= (the size told now - the size told
                              before); a message that repeats the size
                              changes nothing;
  ``after_positions_read``    a completed read of the account's positions:
                              the size it lists (0.0 for an instrument it
                              does not list), in step;
  ``settled``                 what is too old is forgotten: a BEHIND gap once
                              the bound after its latest fill is up, an AHEAD
                              gap once the look-back is up. Both transitions
                              above apply it first.

and THE QUESTION an order asks: ``behind_until`` - the instant the wait for
the report ends at the latest (the latest fill + the bound), or None: not
behind.

So nothing lasts. What the own fills cannot explain - a trade typed into TWS
or made by another API client on the instrument in the same moment, a lost
message - leaves a gap that never closes, and costs an order asked within the
bound of the last own fill a wait until that bound is up: once, never beyond
the fill's own bound. A fill older than the bound starts no wait at all.

THE LOOK-BACK (``LOOK_BACK_S``, 0.25 s). A position message that moves the
size with no own fill seen is remembered for this long as "the report of a
fill whose own event is on its way". The report ran ahead by at most 0.022 s
on the gateway as measured; the look-back is about ten times that. Too SHORT
and the early report is forgotten before the fill's event: the fill then
reads as unreported and an order asked within the bound waits until the bound
after the fill is up - needlessly, inside the cost the owner accepted. Too
LONG and a change this service did not make, of exactly the size of an own
fill that follows within the look-back, is taken for that fill's report: no
wait, and the order is judged on the picture there is, as before this rule.

SIZES ARE COMPARED WITH A TOLERANCE (``in_step``), never by float equality:
0.1 + 0.2 - 0.3 is in step. A gap inside the tolerance is made an exact 0.0
at every step, so rounding does not accumulate. A size that cannot be read -
None, NaN, an infinity, IBKR's "no value" numbers - is no size: the picture
then holds no expectation (``told`` None, gap 0.0) until a readable one is
told.

THE SELF-CHECKS OF THIS MODULE, AND WHERE THEY MAY BE MET. The plain
functions carry NO runtime contract: the Trader runs them on the broker's own
events (a fill seen, a position message, a completed read), where a contract
that failed would cost the lifecycle tracker or the positions observer its
event. Their rules are stated as contracts on forms of their own
(``checked_*``, the end of this module). One of those is asked at runtime, in
ONE place and in the one form the owner allows a self-check where an exit can
pass (answer C of 2026-12-16, "guarded and counted"):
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

#: How long a position message that moved the size with no own fill seen is
#: taken for the report of a fill whose own event is still to come.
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
    by_fill: bool
    at: float


#: Nothing has been told of the instrument: nothing is expected.
UNKNOWN = Picture(None, 0.0, False, 0.0)
#: The instrument is flat by a completed read that does not list it.
FLAT = Picture(0.0, 0.0, False, 0.0)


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


def settled(picture: Picture, now: float, bound: float, look_back: float) -> Picture:
    """``picture`` with what is too old forgotten: a gap an own fill made,
    once ``bound`` after the latest fill is up; a gap a position message
    made, once ``look_back`` after that message is up. The size told stays."""
    if picture.gap == 0.0 or _within(picture.at, now, bound if picture.by_fill else look_back):
        return picture
    return Picture(picture.told, 0.0, False, picture.at)


def after_own_fill(picture: Picture, signed: float, now: float, bound: float, look_back: float) -> Picture:
    """An own order was seen to fill ``signed`` more (BUY +, SELL -) at
    ``now``.

    With no size told there is nothing to expect from, and nothing changes.
    Otherwise the gap grows by the fill. In step again: the report of this
    fill had run ahead of it. From in step, or from a report already behind:
    the report is BEHIND, counted from now. From a report that had run ahead:
    still ahead where the fill explains only part of what the message
    carried; otherwise behind, counted from now."""
    current = settled(picture, now, bound, look_back)
    told = current.told
    if told is None or not readable(signed) or signed == 0.0 or not math.isfinite(now):
        return current
    gap = current.gap + signed
    if in_step(gap, max(abs(current.gap), abs(signed), abs(told))):
        return Picture(told, 0.0, False, now)
    if current.gap == 0.0 or current.by_fill:
        return Picture(told, gap, True, now)
    if (gap > 0.0) == (current.gap > 0.0) and abs(gap) < abs(current.gap):
        return Picture(told, gap, False, current.at)
    return Picture(told, gap, True, now)


def after_position_message(picture: Picture, size: Optional[float], now: float, bound: float,
                           look_back: float) -> Picture:
    """The broker told ``size`` for the instrument at ``now``.

    A size that cannot be read leaves no expectation. A first readable size
    is what is told, in step. A size that REPEATS what was told changes
    nothing at all. Otherwise the gap shrinks by the change. In step: this
    was the report the fills were waiting for. From in step, or from a report
    already ahead: the report ran AHEAD, counted from now. From a report that
    was behind: still behind, and counted from the same fill, while the gap
    keeps its side (a report one fill behind; a move the fills do not
    explain); ahead once it has crossed to the other side. A message never
    starts a wait and never moves the end of one."""
    if not readable(size) or size is None:
        return Picture(None, 0.0, False, picture.at)
    current = settled(picture, now, bound, look_back)
    told = current.told
    if told is None:
        return Picture(size, 0.0, False, picture.at)
    change = size - told
    if in_step(change, max(abs(size), abs(told))):
        return picture
    gap = current.gap - change
    if in_step(gap, max(abs(current.gap), abs(size), abs(told))):
        return Picture(size, 0.0, False, picture.at)
    if not math.isfinite(now):
        return Picture(size, 0.0, False, picture.at)
    if current.gap == 0.0 or not current.by_fill:
        return Picture(size, gap, False, now)
    if (gap > 0.0) == (current.gap > 0.0):
        return Picture(size, gap, True, current.at)
    return Picture(size, gap, False, now)


def after_positions_read(size: Optional[float]) -> Picture:
    """A read of the account's positions has completed: the instrument is at
    the size the read lists for it (the caller hands 0.0 for an instrument
    the read does not list), and every fill seen before is reflected. A size
    that cannot be read leaves no expectation."""
    if not readable(size) or size is None:
        return UNKNOWN
    return Picture(size, 0.0, False, 0.0)


def unreported(picture: Picture) -> bool:
    """An own fill made a gap that no report has closed - whatever its age."""
    return picture.told is not None and picture.by_fill and picture.gap != 0.0


def behind_until(picture: Picture, now: float, bound: float) -> Optional[float]:
    """The instant until which, at the latest, the position report for the
    instrument is BEHIND an own fill - the latest fill seen + ``bound`` - or
    None: it is not behind (in step; a report that ran ahead; no size told;
    the bound after the latest fill is up)."""
    if not unreported(picture) or not _within(picture.at, now, bound):
        return None
    return picture.at + bound


# ---------------------------------------------------------------------------
# The contracted forms (the head of this module says which is asked where).
# ---------------------------------------------------------------------------

def well_formed(picture: Picture) -> bool:
    """A picture the transitions build: a readable size or none; a finite
    gap, and none without a size; "by a fill" only of a gap; a finite clock."""
    return (isinstance(picture, Picture)
            and (picture.told is None or readable(picture.told))
            and readable(picture.gap) and isinstance(picture.by_fill, bool)
            and isinstance(picture.at, (int, float)) and math.isfinite(picture.at)
            and (picture.told is not None or picture.gap == 0.0)
            and (picture.gap != 0.0 or picture.by_fill is False))


def _clocks(now: float, at: float, bound: float, look_back: float) -> bool:
    """The clock has not gone backwards, and the two spans are spans."""
    return (math.isfinite(now) and abs(now) < 1e12 and abs(at) < 1e12 and now >= at
            and math.isfinite(bound) and 0.0 < bound <= 1e6
            and math.isfinite(look_back) and 0.0 <= look_back <= bound)


def _a_fill_waits_from_now_or_not_at_all(now: float, bound: float, result: Picture) -> bool:
    """Contract clause: after an own fill the report is behind until the
    bound after THIS fill, or it is not behind."""
    until = behind_until(result, now, bound)
    return until is None or (result.at == now and until == now + bound)


def _a_message_starts_no_wait(picture: Picture, now: float, bound: float, look_back: float,
                              result: Picture) -> bool:
    """Contract clause: after a position message the report is behind only
    where it was behind before, and until the same instant."""
    until = behind_until(result, now, bound)
    return until is None or until == behind_until(settled(picture, now, bound, look_back), now, bound)


def _tells_the_size(size: Optional[float], result: Picture) -> bool:
    """Contract clause: the picture holds the size the message told (a
    repeated size: the one already held, which is the same), or none where
    the size cannot be read."""
    if not readable(size) or size is None:
        return result.told is None and result.gap == 0.0
    told = result.told
    return told is not None and in_step(told - size, max(abs(told), abs(size)))


def _sizes(picture: Picture) -> bool:
    """A picture in magnitudes a position can have."""
    return well_formed(picture) and (picture.told is None or abs(picture.told) < 1e12) and abs(picture.gap) < 1e12


def _a_fill_can_be_counted(picture: Picture, signed: float, now: float, bound: float, look_back: float) -> bool:
    """Precondition of ``checked_after_own_fill``."""
    return (_sizes(picture) and readable(signed) and signed != 0.0 and abs(signed) < 1e12
            and _clocks(now, picture.at, bound, look_back))


def _a_message_can_be_noted(picture: Picture, size: Optional[float], now: float, bound: float,
                            look_back: float) -> bool:
    """Precondition of ``checked_after_position_message``."""
    return (_sizes(picture) and (size is None or isinstance(size, (int, float)))
            and (size is None or not readable(size) or abs(size) < 1e12)
            and _clocks(now, picture.at, bound, look_back))


def _can_be_asked(picture: Picture, now: float, bound: float) -> bool:
    """Precondition of ``checked_behind_until``."""
    return (well_formed(picture) and math.isfinite(now) and abs(now) < 1e12 and abs(picture.at) < 1e12
            and math.isfinite(bound) and 0.0 < bound <= 1e6)


def _the_size_told_stands(picture: Picture, result: Picture) -> bool:
    """Contract clause: a fill never changes the size told, and with no size
    told nothing is expected."""
    return result.told == picture.told and (picture.told is not None or result.gap == 0.0)


def _a_repeated_size_changes_nothing(picture: Picture, size: Optional[float], result: Picture) -> bool:
    """Contract clause: a message that carries exactly the size already told
    leaves the picture as it was."""
    if readable(size) and picture.told is not None and size == picture.told:
        return result == picture
    return True


def _behind_only_for_a_fills_gap(picture: Picture, now: float, bound: float, result: Optional[float]) -> bool:
    """Contract clause: the report is behind only for a gap an own fill
    made, from that fill until the bound after it."""
    if result is None:
        return True
    return (picture.told is not None and picture.by_fill and picture.gap != 0.0
            and picture.at <= now < result and result == picture.at + bound)


def _never_later_than_the_bound(picture: Picture, now: float, bound: float, result: Optional[float]) -> bool:
    """Contract clause: the report is never behind at or after the bound
    after the latest own fill."""
    return result is None or now < picture.at + bound


@deal.pre(lambda picture, signed, now, bound, look_back: _a_fill_can_be_counted(picture, signed, now, bound, look_back),
          message='a fill is a signed quantity, counted on a picture the transitions built, on a clock '
                  'that has not gone backwards')
@deal.ensure(lambda _: _a_fill_waits_from_now_or_not_at_all(_.now, _.bound, _.result),
             message='after an own fill the report is behind until the bound after this fill, or not behind')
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
@deal.ensure(lambda _: _a_message_starts_no_wait(_.picture, _.now, _.bound, _.look_back, _.result),
             message='a position message never starts a wait and never moves the end of one')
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
@deal.ensure(lambda _: _behind_only_for_a_fills_gap(_.picture, _.now, _.bound, _.result),
             message='the report is behind only for a gap an own fill made, and until the bound after that fill')
@deal.ensure(lambda _: _never_later_than_the_bound(_.picture, _.now, _.bound, _.result),
             message='the report is never behind later than the bound after the latest own fill')
@deal.safe
def checked_behind_until(picture: Picture, now: float, bound: float) -> Optional[float]:
    """``behind_until`` with its rule stated as a contract: the question an
    ORDER asks before the account order lock. Asked in one guarded place,
    ``Trader._report_behind_until``: a contract that fails here never stops
    an order (the head of this module)."""
    return behind_until(picture, now, bound)
