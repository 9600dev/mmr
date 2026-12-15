"""What the executor is handed with a strategy's signal.

A strategy returns a ``Signal``; the auto-executor decides on a ``SignalWork``.
``build_signal_work`` is the one place the first becomes the second: it flattens
the signal, the deployment's context and the strategy's state into the
primitives the executor's gates read. Every gate downstream believes what it is
told here - RUNNING, ``paper_only``, the arm, the manifest envelope, the fixed
notional, the exit rule, the instrument - so a field that is dropped or
replaced by a constant between the strategy and the executor disconnects a gate
without any gate being wrong.

Pure: no I/O, no clock, no runtime state. ``StrategyRuntime._submit_auto_execution``
reads the four things it needs from the strategy object and calls it.

What is NOT decided here, deliberately, because it is not decided today:
nothing checks that ``probability``, ``risk`` or ``quantity`` are finite, or
that ``max_hold_bars`` and ``close_by_time`` are well typed. A signal that
crossed the callback-worker pipe was checked there for the first three
(``trader.trading.signal_codec``); a signal from an in-process strategy was not.

This module is imported by tools that execute it symbolically, which refuse a
module whose import writes a file. So nothing from the order path is imported
at module level: ``SignalWork``, ``StrategyState`` and ``session_bar_ts`` are
imported where they are used.

Each of the four scalar decisions exists in two forms, on purpose.

The PLAIN function (``_bar_interval_seconds``, ``_stated_number``,
``_stated_count``, ``_declared_conids``) is what ``build_signal_work`` runs. A
live hand-off is given whatever a strategy object and its deployment hold -
not only values of the types those fields are declared with - and it fails
exactly as the expression fails: the ``RuntimeError`` of a value that has no
truth value arrives as that ``RuntimeError``. Nothing is checked around it at
run time, because a check that fired there would raise inside the hand-off,
and the runtime drops a signal whose hand-off raises - a SELL included.

The CONTRACTED function (the same name without the underscore) calls the plain
one and carries the ``deal`` contract: what the decision returns for the
values its field is declared to hold - the VALUE, not only its type and what
"nothing stated" becomes. A number that was stated arrives as that number, a
count as that count (a fraction dropped toward zero), an envelope with the same
conIds in the same order, an interval as the bar size's own seconds or 0.0.
That form is what the tests call, and what CrossHair executes symbolically for
three of the four: it finds the counterexample for one more than the stated
count, a doubled whole number, a lost sign, ``None -> 1.0``, ``[] -> None``, a
dropped, added or reordered conId and a shared list. It is never on the path
of a live signal: ``deal.raises`` compares exception types exactly, so there
it would turn every failure of ``bool()`` / ``float()`` / ``int()`` that is not
one of the three it lists - a ``RuntimeError``, a ``KeyError``, any subclass of
``ValueError`` - into a ``deal.RaisesContractError``.

The fourth, ``bar_interval_seconds``, CrossHair cannot examine, and it is not
one of its targets: under the checker ``BarSize.to_pandas_freq`` raises a
``SystemError`` (its dict display of 21 enum-keyed entries; the checker's own
limit), the conversion's ``except`` turns that into 0.0, and every path then
satisfies any contract that allows "unknown" - "confirmed over all paths"
whatever the body computes. Its domain is finite instead: the tests evaluate
the contract for every bar size there is, and hold wrong bodies to it.

``build_signal_work`` itself carries no contract, on purpose: a symbolic
checker cannot build a strategy context, so a contract there would be reported
"clean" without the mapping having been examined. Its field-for-field
statement is the property in ``tests/invariants/test_signal_handoff_fields.py``,
and mutation testing.

The contracts use ``deal.ensure`` / ``deal.raises`` / ``deal.safe`` only.
``deal.has`` / ``deal.pure`` are deliberately absent: at run time they replace
the process-wide ``socket.socket``, ``sys.stdout`` and ``sys.stderr`` for the
duration of the call.
"""
from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any, List, Optional, Union

import deal
import pandas as pd

from trader.objects import BarSize

if TYPE_CHECKING:
    from trader.strategy.auto_executor import SignalWork

#: The session clock a live bar is put on when the deployment names none.
DEFAULT_SESSION_TZ = 'America/New_York'


# ---------------------------------------------------------------------------
# The plain forms: what the hand-off runs, on whatever it is given.
# ---------------------------------------------------------------------------

def _bar_interval_seconds(bar_size: Any) -> float:
    try:
        # A bar size to_pandas_freq does not know (None included) is refused
        # there, and that refusal is the 0.0 below.
        return float(pd.Timedelta(BarSize.to_pandas_freq(bar_size)).total_seconds())
    except Exception:
        return 0.0


def _stated_number(value: Any) -> float:
    return float(value or 0.0)


def _stated_count(value: Any) -> int:
    return int(value or 0)


def _declared_conids(value: Any) -> Optional[List[int]]:
    return list(value) if value is not None else None


# ---------------------------------------------------------------------------
# The contracted forms: the same decisions, stated for the declared types.
# ---------------------------------------------------------------------------

#: Seconds in one bar of each size, written out by hand. Nothing COMPUTES an
#: interval from this table (pandas is asked, in ``_bar_interval_seconds``): it
#: is the contract's own statement of the answer - a second opinion, not a
#: copy. A month has no fixed length and is not in it.
_SECONDS_IN_ONE_BAR = {
    BarSize.Secs1: 1.0, BarSize.Secs5: 5.0, BarSize.Secs10: 10.0, BarSize.Secs15: 15.0, BarSize.Secs30: 30.0,
    BarSize.Mins1: 60.0, BarSize.Mins2: 120.0, BarSize.Mins3: 180.0, BarSize.Mins5: 300.0,
    BarSize.Mins10: 600.0, BarSize.Mins15: 900.0, BarSize.Mins20: 1200.0, BarSize.Mins30: 1800.0,
    BarSize.Hours1: 3600.0, BarSize.Hours2: 7200.0, BarSize.Hours3: 10800.0, BarSize.Hours4: 14400.0,
    BarSize.Hours8: 28800.0, BarSize.Days1: 86400.0, BarSize.Weeks1: 604800.0,
}


def _is_the_interval_of(bar_size: Any, seconds: float) -> bool:
    """The contract's statement of a KNOWN interval: the bar size's own number
    of seconds. A month - which has none - is anything under one second, so it
    can never pass for an intraday interval. Nothing else has an interval.

    A bar size is found the way ``BarSize.to_pandas_freq`` finds it, by
    equality: ``BarSize`` is an ``IntEnum``, so the plain number 5 IS
    ``BarSize.Mins1`` to that lookup, and is to this one.
    """
    if bar_size in _SECONDS_IN_ONE_BAR:
        return seconds == _SECONDS_IN_ONE_BAR[bar_size]
    return bar_size == BarSize.Months1 and seconds < 1.0


# ``deal`` evaluates the ``ensure`` nearest the ``def`` first and stops at the
# first one that does not hold. Each stack below is therefore written with the
# statement about the VALUE on top and the one about the type at the bottom, and
# is read from the bottom up: the type, then what "nothing stated" becomes, then
# the value. A statement may rely on the ones beneath it.

@deal.safe
@deal.ensure(lambda bar_size, result: result == 0.0 or _is_the_interval_of(bar_size, result),
             message="an interval that is not unknown is the bar size's own number of seconds, never another's")
@deal.ensure(lambda bar_size, result: result >= 0.0 and math.isfinite(result),
             message='a bar interval is a finite number of seconds, or 0.0 for unknown - never negative, never NaN')
def bar_interval_seconds(bar_size: Optional[BarSize]) -> float:
    """Seconds in one bar of ``bar_size``; 0.0 when that cannot be established.

    This is the denominator of the executor's stale-bar gate and the interval
    its regular-session rule adds to the bar. 0.0 means UNKNOWN, and the
    executor refuses an open whose freshness it cannot establish - so a bar
    size that cannot be converted fails closed for opens, never to a guess.
    """
    return _bar_interval_seconds(bar_size)


@deal.raises(ValueError, TypeError, OverflowError)
@deal.ensure(lambda value, result: not isinstance(value, int) or (
                 math.isfinite(result) and abs(int(result) - value) * 2 ** 53 <= abs(value)),
             message='a whole number that was stated arrives as that number, as exactly as a float can hold it')
@deal.ensure(lambda value, result: not isinstance(value, float) or result == value or (
                 value != value and result != result),
             message='a float that was stated arrives as stated; a NaN stays a NaN')
@deal.ensure(lambda value, result: bool(value) or result == 0.0,
             message='a number nobody stated is 0.0, never a default that sizes an order')
@deal.ensure(lambda value, result: isinstance(result, float))
def stated_number(value: Union[int, float, None]) -> float:
    """A number as the strategy or its deployment stated it; 0.0 when it stated
    none (``None``, or zero itself).

    A NaN stays a NaN: nothing here makes an unreadable number readable. What
    ``float()`` refuses is refused with its own exception (text, a sequence, a
    whole number too large to be a float). A whole number a float cannot hold
    exactly (beyond 2**53) arrives as the float nearest to it.
    """
    return _stated_number(value)


@deal.raises(ValueError, TypeError, OverflowError)
@deal.ensure(lambda value, result: not isinstance(value, float) or (
                 abs(result) <= abs(value) < abs(result) + 1 and (result == 0 or (result > 0) == (value > 0))),
             message='a fractional count loses its fraction, toward zero - it is never rounded up to one more')
@deal.ensure(lambda value, result: not isinstance(value, int) or result == value,
             message='a whole count that was stated is that count - not one more, not one fewer')
@deal.ensure(lambda value, result: bool(value) or result == 0,
             message='a count nobody stated is 0')
@deal.ensure(lambda value, result: isinstance(result, int))
def stated_count(value: Union[int, float, None]) -> int:
    """A whole count as the deployment stated it; 0 when it stated none. A
    fractional count loses its fraction, toward zero. A NaN or an infinity is
    not a count and is refused by ``int()``."""
    return _stated_count(value)


@deal.ensure(lambda value, result: result is None or value is None or (
                 len(result) == len(value) and all(mine == theirs for mine, theirs in zip(result, value))),
             message='the same conIds in the same order: none dropped, none added, none replaced')
@deal.ensure(lambda value, result: result is None or (isinstance(result, list) and result is not value),
             message="the executor holds its own list, never the context's")
@deal.ensure(lambda value, result: (result is None) == (value is None),
             message="None is 'no envelope declared'; an empty list is 'nothing is tradeable'")
def declared_conids(value: Optional[List[int]]) -> Optional[List[int]]:
    """The executor's own copy of a manifest's allowed conIds.

    ``None`` means no envelope was declared and is kept as ``None``. An EMPTY
    list is a declaration - nothing is tradeable - and is kept as an empty list.
    """
    return _declared_conids(value)


# ---------------------------------------------------------------------------
# The mapping.
# ---------------------------------------------------------------------------


def build_signal_work(signal: Any, ctx: Any, state: Any, conid: Any, bar_ts: Any, *,
                      name: Optional[str], bar_size: Optional[BarSize], retired: bool = False) -> SignalWork:
    """The ``SignalWork`` for ``signal``, as computed on bar ``bar_ts`` of
    instrument ``conid`` by the deployment whose context is ``ctx`` and whose
    strategy is in ``state``.

    ``name`` and ``bar_size`` are the deployment's (a strategy with no context
    has no name and reports one-minute bars). ``conid`` is the instrument the
    bar was DISPATCHED for: the signal is addressed to it whatever
    ``signal.conid`` says, and attributed to ``name`` whatever
    ``signal.source_name`` says.

    A deployment with no context can arm nothing: ``auto_execute`` False, no
    generation, no manifest, no fixed notional.

    ``retired`` is the runtime's statement that this deployment has been
    retired (replaced, removed or refused since it computed the signal). It is
    handed on as it is; only the runtime knows.
    """
    from trader.strategy.auto_executor import SignalWork
    from trader.strategy.parameters import session_bar_ts
    from trader.trading.strategy import StrategyState

    return SignalWork(
        strategy_name=name or 'unknown',
        conid=conid,
        action=signal.action,
        # Live bars are UTC; time-of-day exit rules are written on the session clock.
        bar_ts=session_bar_ts(bar_ts, ctx.params if ctx else None,
                              default_tz=DEFAULT_SESSION_TZ, naive_is_utc=True),
        probability=_stated_number(getattr(signal, 'probability', 0.0)),
        risk=_stated_number(getattr(signal, 'risk', 0.0)),
        quantity=_stated_number(getattr(signal, 'quantity', 0.0)),
        auto_execute=bool(ctx.auto_execute) if ctx else False,
        paper_only=bool(ctx.paper_only) if ctx else False,
        state_running=state == StrategyState.RUNNING,
        close_by_time=getattr(signal, 'close_by_time', None),
        max_hold_bars=getattr(signal, 'max_hold_bars', None),
        # Unknown / unparseable intervals remain 0 so the executor refuses an
        # open whose freshness cannot be established.
        bar_size_seconds=_bar_interval_seconds(bar_size),
        pyramid_max_adds=_stated_count(getattr(ctx, 'pyramid_max_adds', 0)) if ctx else 0,
        trade_amount=_stated_number(getattr(ctx, 'trade_amount', 0.0)) if ctx else 0.0,
        # Manifest primitives - carried exactly like pyramid_max_adds. None on
        # every field (no manifest declared) leaves the executor's gate a
        # no-op, so behaviour is unchanged for un-manifested strategies.
        manifest_allowed_conids=_declared_conids(getattr(ctx, 'manifest_allowed_conids', None)) if ctx else None,
        manifest_direction=getattr(ctx, 'manifest_direction', None) if ctx else None,
        manifest_max_opens_per_day=getattr(ctx, 'manifest_max_opens_per_day', None) if ctx else None,
        manifest_max_opens_per_hour=getattr(ctx, 'manifest_max_opens_per_hour', None) if ctx else None,
        deployment_generation=getattr(ctx, 'deployment_generation', '') if ctx else '',
        deployment_retired=retired is True,
    )
