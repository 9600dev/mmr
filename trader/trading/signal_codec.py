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
"""
from __future__ import annotations

import datetime as dt
import math
from dataclasses import fields
from typing import TYPE_CHECKING, Any, Dict, Optional

from trader.objects import Action

if TYPE_CHECKING:
    from trader.trading.strategy import Signal

#: The three numbers of a signal the executor does arithmetic with, in the
#: order they are checked (and named when one is refused).
NUMERIC_FIELDS = ('probability', 'risk', 'quantity')


def is_finite_number(value: object) -> bool:
    """Whether ``value`` is a real number the executor can use: an ``int`` or a
    ``float`` that is neither NaN nor infinite.

    ``True`` and ``False`` are refused although ``bool`` is an ``int``: a
    strategy that returns ``probability=True`` has not stated a confidence. A
    whole number too large to be a float cannot be judged and raises
    ``OverflowError``, which refuses it all the same.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(value)


def first_non_finite(probability: object, risk: object, quantity: object) -> Optional[str]:
    """The name of the first of a signal's three numbers that is not a real,
    finite number - in the order probability, risk, quantity - or ``None`` when
    all three are."""
    for key, value in zip(NUMERIC_FIELDS, (probability, risk, quantity)):
        if not is_finite_number(value):
            return key
    return None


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
    refused = first_non_finite(values['probability'], values['risk'], values['quantity'])
    if refused is not None:
        raise ValueError(f'signal {refused} must be finite numeric data')
    return Signal(**values)
