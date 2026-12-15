"""The wire form of a strategy's ``Signal`` between its child process and the parent.

A strategy's code runs in a spawned child (``trader/strategy/callback_worker.py``).
What ``on_prices`` returns there is the only thing the parent acts on, so this is
the boundary where an order's economics and its exit rule enter the trading
process: ``signal_to_wire`` runs in the child and flattens a ``Signal`` to plain
JSON values; ``signal_from_wire`` runs in the parent on what ``json.loads`` gave
it, and either returns a ``Signal`` the hand-off can use or refuses by raising.
The supervisor treats ANY exception from it as a failed worker: the strategy
stops and its opening authority is revoked.

What the parent refuses:

* a payload that is not a mapping with exactly the fields of ``Signal``;
* an ``action`` that is not the name of an ``Action``;
* a ``date_time`` or ``close_by_time`` that is not an ISO string;
* a ``source_name`` that is not a string, ``metadata`` that is not a mapping;
* a ``probability``, ``risk`` or ``quantity`` that is not a real, finite number
  (a bool is not a number here; a NaN or an infinity never crosses).

What it does NOT check, because it is not checked today: ``max_hold_bars`` and
``conid`` are passed through whatever they are, and ``close_by_time`` may carry
a timezone.

Pure: no I/O, no clock, no state. This module is imported by tools that execute
it symbolically and refuse a module whose import writes a file, and by the child
process before it knows where its configuration lives. So ``Signal`` - whose
module pulls in the data stores - is imported where it is used, never at module
level.

The numeric admission exists in two forms, on purpose. The PLAIN functions
(``_is_finite_number``, ``_first_non_finite``) are what ``signal_from_wire``
runs, on a supervisor thread per strategy. The CONTRACTED functions of the same
names without the underscore call them and carry the ``deal`` contracts. Those
are what CrossHair executes symbolically - it finds the counterexample when a
NaN, an infinity or a bool is let through, or when one of the three numbers is
skipped - and what the tests call. They are not on the path of a live signal:
``deal.raises`` compares exception types exactly, so there a number whose
conversion fails with anything but ``OverflowError`` would be refused with a
``deal.RaisesContractError`` in place of its own exception (JSON cannot carry
such a number, but the function takes whatever it is handed), and every
contract evaluation switches ``deal``'s process-wide state off and on again
while other threads of the service evaluate theirs.

The two whole-payload functions carry no contract, on purpose: a symbolic
checker cannot construct a payload that passes the shape check, so it would
report "clean" for a decoder that validated nothing (tried, with two wrong
decoders). They are pinned by the properties in
``tests/invariants/test_signal_codec.py`` and by mutation testing instead.

The contracts use ``deal.ensure`` and ``deal.raises`` only. ``deal.has`` /
``deal.pure`` are deliberately absent: at run time they replace the process-wide
``socket.socket``, ``sys.stdout`` and ``sys.stderr`` for the duration of the
call.
"""
from __future__ import annotations

import datetime as dt
import math
from dataclasses import fields
from typing import TYPE_CHECKING, Any, Dict, Optional

import deal

from trader.objects import Action

if TYPE_CHECKING:
    from trader.trading.strategy import Signal

#: The three numbers of a signal the executor does arithmetic with, in the
#: order they are checked (and named when one is refused).
NUMERIC_FIELDS = ('probability', 'risk', 'quantity')


def _real_and_finite(value: object) -> bool:
    """The contracts' own statement of "a number the executor can use", written
    without ``math.isfinite`` so that it is a second opinion and not a copy:
    an int or a float, not a bool, and ``x - x == 0`` (false for NaN and for
    either infinity, true for every other real)."""
    return bool(not isinstance(value, bool) and isinstance(value, (int, float)) and value - value == 0)


def _first_unusable(probability: object, risk: object, quantity: object) -> Optional[str]:
    return next((key for key, value in zip(NUMERIC_FIELDS, (probability, risk, quantity))
                 if not _real_and_finite(value)), None)


# ---------------------------------------------------------------------------
# The plain forms: what the parent runs on a decoded response.
# ---------------------------------------------------------------------------

def _is_finite_number(value: object) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(value)


def _first_non_finite(probability: object, risk: object, quantity: object) -> Optional[str]:
    for key, value in zip(NUMERIC_FIELDS, (probability, risk, quantity)):
        if not _is_finite_number(value):
            return key
    return None


# ---------------------------------------------------------------------------
# The contracted forms: the same decisions, with what they must answer.
# ---------------------------------------------------------------------------

@deal.raises(OverflowError)
@deal.ensure(lambda value, result: result == _real_and_finite(value),
             message='True exactly for an int or float that is not a bool, not NaN and not infinite')
def is_finite_number(value: object) -> bool:
    """Whether ``value`` is a real number the executor can use: an ``int`` or a
    ``float`` that is neither NaN nor infinite.

    ``True`` and ``False`` are refused although ``bool`` is an ``int``: a
    strategy that returns ``probability=True`` has not stated a confidence. A
    whole number too large to be a float cannot be judged and raises
    ``OverflowError``, which refuses it all the same.
    """
    return _is_finite_number(value)


@deal.raises(OverflowError)
@deal.ensure(lambda probability, risk, quantity, result:
             (result is None) == (_real_and_finite(probability) and _real_and_finite(risk)
                                  and _real_and_finite(quantity)),
             message='a signal is admitted only when all three of its numbers are real and finite')
@deal.ensure(lambda probability, risk, quantity, result:
             result is None or result == _first_unusable(probability, risk, quantity),
             message='the number named in a refusal is the first one that cannot be used')
def first_non_finite(probability: object, risk: object, quantity: object) -> Optional[str]:
    """The name of the first of a signal's three numbers that is not a real,
    finite number - in the order probability, risk, quantity - or ``None`` when
    all three are."""
    return _first_non_finite(probability, risk, quantity)


def signal_to_wire(signal: Any) -> Optional[Dict[str, Any]]:
    """Child side: the JSON-ready fields of what ``on_prices`` returned.

    ``None`` (no signal) stays ``None``. Anything that is not a ``Signal`` is a
    ``TypeError``: the child reports it and the worker fails. The exit rule
    travels with the signal - ``max_hold_bars`` as it is, ``close_by_time`` as
    an ISO time of day.
    """
    from trader.trading.strategy import Signal
    if signal is None:
        return None
    if not isinstance(signal, Signal):
        raise TypeError(f'on_prices must return Signal or None, got {type(signal).__name__}')
    values = {field.name: getattr(signal, field.name) for field in fields(Signal)}
    values['action'] = signal.action.name
    values['date_time'] = signal.date_time.isoformat()
    values['close_by_time'] = signal.close_by_time.isoformat() if signal.close_by_time else None
    return values


#: The longest a strategy-supplied value is shown in a note about it.
NOTE_VALUE_LIMIT = 120


def close_by_time_note(close_by_time: Any, session_bar: Any) -> Optional[Dict[str, str]]:
    """What an entry's ``close_by_time`` loses on its way to the holding's
    record, or ``None`` when it loses nothing that is not reported elsewhere.

    The wire form above and the executor's record of an entry both write the
    rule with ``value.isoformat() if value else None``. Nothing is refused by
    that; a value that is no time, or a time whose zone that text does not
    carry, is changed by it without a word. This says the word, and decides
    nothing: the caller logs the note and goes on exactly as before. It is
    asked where the value is still whole - in the strategy's own process
    before the signal is flattened, and in the executor for a strategy run
    in-process - with the bar the signal was computed on, on the session clock
    (``session_bar``: the clock the kept time of day will be compared on).

    A note is ``{'level', 'value', 'text'}``, all text: ``level`` is ``ERROR``
    or ``WARNING``, ``value`` is what the note is about (callers say a note
    once per strategy, instrument, level and value), ``text`` is the sentence.

    * A value that is not a time and is empty or zero (``''``, ``0``,
      ``False``) is read as "no time rule": ERROR.
    * A time of day whose zone ``isoformat()`` drops (a NAMED zone: its offset
      depends on the date, and a time of day has none) is read on the session
      clock: ERROR when that is another instant on the bar's day than the one
      the strategy named, or when the two cannot be compared; WARNING when it
      is the same instant.

    Not said here: ``None`` and a time without a zone (nothing is lost;
    midnight is a time); a time that states a fixed UTC offset (its text keeps
    the offset, and the holding's record says so when it drops the rule); any
    other value (``isoformat`` fails on it, or the reader of its text does).

    Never raises: a value whose truth, text or zone cannot be read gets no
    note, and the conversion that follows fails on it as it always did.
    """
    try:
        if close_by_time is None:
            return None
        if not isinstance(close_by_time, dt.time):
            if close_by_time:
                return None
            shown = repr(close_by_time)[:NOTE_VALUE_LIMIT]
            return {'level': 'ERROR', 'value': shown,
                    'text': f'close_by_time={shown} is not a time of day: the holding has no time exit'}
        zone = close_by_time.tzinfo
        if zone is None or close_by_time.utcoffset() is not None:
            return None
        wall = close_by_time.replace(tzinfo=None)
        carried = str(zone)[:NOTE_VALUE_LIMIT]
        session_zone = getattr(session_bar, 'tzinfo', None)
        said = f'close_by_time={wall.isoformat()} carried the time zone {carried}, which is dropped: the time exit is '
        if session_zone is None:
            said += 'read on the clock of its bars, which states no zone'
        else:
            said += f'read on the session clock ({str(session_zone)[:NOTE_VALUE_LIMIT]})'
        later = _read_later_by(wall, zone, session_zone, session_bar)
        if later is None:
            level, said = 'ERROR', said + '; whether that is the instant the strategy named could not be established'
        elif later == dt.timedelta(0):
            level, said = 'WARNING', said + f', the same instant on {session_bar.date().isoformat()}'
        else:
            minutes = abs(later) // dt.timedelta(minutes=1)
            level = 'ERROR'
            said += (f', {minutes // 60}h{minutes % 60:02d} {"later" if later > dt.timedelta(0) else "earlier"} '
                     f'than the instant the strategy named on {session_bar.date().isoformat()}')
        return {'level': level, 'value': f'{wall.isoformat()} {carried}', 'text': said}
    except Exception:
        return None


def _read_later_by(wall: dt.time, named_zone: Any, session_zone: Any, session_bar: Any) -> Optional[dt.timedelta]:
    """How much LATER the time of day ``wall`` falls on the session clock than
    in the zone the strategy named, on the day of ``session_bar``; negative
    when it falls earlier, ``None`` when either zone cannot say (no session
    zone, no date, a wall time a zone skips or repeats and refuses to place)."""
    try:
        moment = dt.datetime.combine(session_bar.date(), wall)
        named, read = named_zone.utcoffset(moment), session_zone.utcoffset(moment)
        if not isinstance(named, dt.timedelta) or not isinstance(read, dt.timedelta):
            return None
        return named - read
    except Exception:
        return None


def signal_from_wire(values: Any) -> Optional[Signal]:
    """Parent side: the ``Signal`` for a decoded response, or a refusal.

    ``values`` is what ``json.loads`` produced for the response's ``signal``.
    ``None`` is "no signal". Every refusal is an exception - ``ValueError`` for
    the shape, the types and the three numbers, ``KeyError`` for an unknown
    action, ``TypeError`` / ``ValueError`` for a date or time that is not ISO
    text, ``OverflowError`` for a whole number too large to judge - and they
    are checked in that order, so the first thing wrong is the one reported.
    """
    from trader.trading.strategy import Signal
    if values is None:
        return None
    if not isinstance(values, dict) or set(values) != {field.name for field in fields(Signal)}:
        raise ValueError('malformed strategy signal response')
    values = dict(values)
    values['action'] = Action[values['action']]
    values['date_time'] = dt.datetime.fromisoformat(values['date_time'])
    if values['close_by_time'] is not None:
        values['close_by_time'] = dt.time.fromisoformat(values['close_by_time'])
    if not isinstance(values['source_name'], str) or not isinstance(values['metadata'], dict):
        raise ValueError('signal source_name and metadata must be a string and a mapping')
    refused = _first_non_finite(values['probability'], values['risk'], values['quantity'])
    if refused is not None:
        raise ValueError(f'signal {refused} must be finite numeric data')
    return Signal(**values)
