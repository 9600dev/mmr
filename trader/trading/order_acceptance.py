"""Did the broker actually ACCEPT an order we just placed?

A placement receipt (ib_async's Trade) is not acceptance. IB validates new
orders asynchronously: a rejection such as 321 "Missing order exchange"
arrives tens of milliseconds AFTER placeOrder returned, and ib_async records
it by setting the status to ``ValidationError`` — a state it lists among the
ACTIVE states, because the same status is also used for harmless
informational codes (2109 "Outside Regular Trading Hours is ignored", any
2100-2199) on orders that go on to work normally.

Field incident 2026-11-05: ``mmr protect F --trail 5`` cancelled the existing
protective stop, the replacement was rejected with 321, and the CLI reported
success — the position was silently unprotected. This module is the verdict
the protective path now waits for before it reports anything.

Which markers are harmless is read from the table that owns IB's codes
(``ib_informational.is_live_order_notice``): the 2100-2199 range, 10349
"Order TIF was set to DAY based on order preset" and the 399 "will not be
placed at the exchange until ..." hold. An order whose only markers are these
has no verdict yet. Until 2026-12 only the 2100-2199 range was read that way,
so a hold notice that arrived before the order's first status - or a 10349
that followed a 2109 there, which is logged with the marker status - was a
REJECTION: the live replacement was cancelled, the stop it had displaced was
put back, and the operator was told IB had rejected an order IB was holding.
Any other marker on an order that never worked still reads as a rejection.

A FILL IS ACCEPTANCE (the owner's answer of 2026-12-15). An order of which
any quantity has executed is never called rejected. ib_async logs an
execution receipt under the status the order carries at that moment, so a
receipt that arrived before the order's first working status was logged
under the notice's marker with no code - "Fill 30@10" - and read as a hard
marker: `protect` answered "IB REJECTED ... ValidationError: Fill 30@10"
about an order that had TRADED, the restore cancelled its remainder and put
the stop it had replaced back at its old size - a sell stop for 100 over the
70 still held, or over a flat position when the fill was complete. Now such
an order is ACCEPTED while it lives, and ENDED - a fourth verdict - when it
is over: nothing of it is cancelled and nothing is put back on either.

YOUR OWN CANCEL IS NOT A REJECTION (the owner's answer of the same day).
`cancel` and `cancel-all` take no order lock, so one can land while a
protective placement waits here. The cancelled order read as rejected by the
broker, and the stop it had displaced was put back AFTER the operator's own
cancel. An order that is over because a cancel was REQUESTED for it is ENDED
too. The evidence is a ``PendingCancel`` entry in the order's log: ib_async
writes one when THIS client asks for a cancel, and IB reports that status for
a cancel asked for elsewhere - never for a refusal. A broker message about
the order that is neither a notice nor the cancel's own confirmation (202)
keeps the verdict it had: an order the broker refused is rejected, whatever
was asked of it as well.
"""

import asyncio
import math
import time
from decimal import Decimal
from typing import Any, Iterable, Tuple

from trader.listeners.ib_informational import is_live_order_notice

ACCEPTED = 'ACCEPTED'
REJECTED = 'REJECTED'
UNCONFIRMED = 'UNCONFIRMED'
# The order is over and the broker did not refuse it: it traded before it
# ended, or a cancel request ended it. It protects nothing - and it is no
# licence to put back what it had displaced.
ENDED = 'ENDED'

_WORKING = {'Submitted', 'PreSubmitted', 'Filled'}
_DEAD = {'Cancelled', 'ApiCancelled', 'Inactive'}
# IBKR's "no value" for a double (ib_async 2 wrote it into unset fields).
_UNSET_DOUBLE = 1.7976931348623157e308
# IB's confirmation of a cancel ("Order Canceled - reason:").
_CANCEL_CONFIRMED = 202


def _hard_validation_entry(log: Iterable[Any]):
    """Last ValidationError log entry that is NOT a notice about a live order
    (``ib_informational.is_live_order_notice``: the 2100-2199 range, 10349,
    the 399 "held until the venue opens" text). Any other marker is hard."""
    found = None
    for entry in log or ():
        if getattr(entry, 'status', '') == 'ValidationError' and not is_live_order_notice(
                getattr(entry, 'errorCode', None), getattr(entry, 'message', None)):
            found = entry
    return found


def _ever_working(log: Iterable[Any]) -> bool:
    return any(getattr(e, 'status', '') in _WORKING for e in (log or ()))


def _executed(value: Any) -> float:
    """``value`` as a quantity that executed: a finite number above zero, as
    a float. 0.0 for anything else - None (ib_async 3's unset), a NaN, an
    infinity, IBKR's unset sentinel, something that is not a number: none of
    them is evidence that the order traded."""
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        return 0.0
    try:
        number = float(value)
    except (TypeError, ValueError, ArithmeticError):
        return 0.0
    return number if math.isfinite(number) and 0.0 < number < _UNSET_DOUBLE else 0.0


def traded_quantity(trade: Any) -> float:
    """How much of the order has executed, 0.0 when nothing has: the larger
    of what its execution receipts add up to (``trade.fills``) and what the
    broker's last status reports (``orderStatus.filled``). Either alone is
    enough - a receipt can arrive before any status, and a status can report
    a fill whose receipt is still on the way."""
    receipts = 0.0
    try:
        for fill in getattr(trade, 'fills', None) or ():
            receipts += _executed(getattr(getattr(fill, 'execution', None), 'shares', None))
    except TypeError:
        receipts = 0.0
    return max(receipts, _executed(getattr(getattr(trade, 'orderStatus', None), 'filled', None)))


def ever_worked(trade: Any) -> bool:
    """Has the broker ever reported the order working, or has any of it
    traded?"""
    return _ever_working(getattr(trade, 'log', ()) or ()) or traded_quantity(trade) > 0.0


def is_over(trade: Any) -> bool:
    """Is the order over at the broker (Cancelled / ApiCancelled / Inactive)?
    ``classify`` also answers REJECTED for an order that is still LIVE under
    the marker of a warning that is no notice: a reader that must not call a
    live order ended asks this as well."""
    return str(getattr(getattr(trade, 'orderStatus', None), 'status', '') or '') in _DEAD


def _cancel_requested(log: Iterable[Any]) -> bool:
    """Was a cancel asked for? ``PendingCancel`` is the status of an order
    whose cancel has been requested and not yet confirmed: ib_async logs it
    when this client asks, IB reports it when the cancel was asked for
    elsewhere. A refusal never passes through it."""
    return any(getattr(entry, 'status', '') == 'PendingCancel' for entry in (log or ()))


def _broker_objected(log: Iterable[Any]) -> bool:
    """Has the broker said anything about the order that is neither a notice
    about a live order nor the confirmation of a cancel?"""
    for entry in log or ():
        code = getattr(entry, 'errorCode', None)
        if code and code != _CANCEL_CONFIRMED and not is_live_order_notice(code, getattr(entry, 'message', None)):
            return True
    return False


def classify(trade: Any) -> Tuple[str, str]:
    """Instantaneous verdict for a freshly placed order.

    ACCEPTED   the broker reports it working (or filled), or some of it has
               traded and it is not over: a fill is acceptance
    REJECTED   the broker refused it (dead state, or a hard validation error
               on an order that never reached a working state)
    ENDED      it is over and the broker did not refuse it: it traded before
               it ended, or a cancel that was requested ended it and the
               broker said nothing against the order
    UNCONFIRMED none of these yet (PendingSubmit, a cancel requested and not
               confirmed, or a warning marker behind which every message is
               a notice about a live order: 2100-2199, 10349, the 399 hold
               until the venue opens)
    """
    status = str(getattr(getattr(trade, 'orderStatus', None), 'status', '') or '')
    log = getattr(trade, 'log', ()) or ()
    if status in _WORKING:
        return ACCEPTED, status
    traded = traded_quantity(trade)
    if status in _DEAD:
        if traded > 0.0:
            return ENDED, f'{traded:g} of it traded and it then ended ({_reason(log, status)})'
        if _cancel_requested(log) and not _broker_objected(log):
            return ENDED, f'it was cancelled by a cancel request ({_reason(log, status)})'
        return REJECTED, _reason(log, status)
    if traded > 0.0 and status != 'PendingCancel':
        return ACCEPTED, status
    if status == 'ValidationError':
        hard = _hard_validation_entry(log)
        if hard is not None and not _ever_working(log):
            return REJECTED, _reason(log, status)
        if _ever_working(log):
            return ACCEPTED, status
    return UNCONFIRMED, status


def _reason(log: Iterable[Any], status: str) -> str:
    """What the operator is shown for a rejection: the status, and the LAST
    broker message about the order that is not a notice about a live order
    (``ib_informational.is_live_order_notice`` - the rule the verdict reads).
    A notice says the order was held or adjusted, never why it ended: an
    order held by the 399 "will not be placed at the exchange until ..."
    notice and cancelled afterwards used to give that hold text as the cause
    of its rejection (only the 2100-2199 range was skipped here). The status
    alone when every message is a notice or there is none. The verdict does
    not read this."""
    for entry in reversed(list(log or ())):
        msg = getattr(entry, 'message', '')
        code = getattr(entry, 'errorCode', None)
        if msg and not is_live_order_notice(code, msg):
            return f'{status}: {msg}'
    return status


async def await_acceptance(trade: Any, timeout: float = 4.0,
                           poll: float = 0.05) -> Tuple[str, str]:
    """Wait up to ``timeout`` seconds for a decisive verdict (see ``classify``)."""
    deadline = time.monotonic() + timeout
    verdict = classify(trade)
    while verdict[0] == UNCONFIRMED and time.monotonic() < deadline:
        await asyncio.sleep(poll)
        verdict = classify(trade)
    return verdict
