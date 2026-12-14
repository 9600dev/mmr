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
"""

import asyncio
import time
from typing import Any, Iterable, Tuple

from trader.listeners.ib_informational import is_live_order_notice

ACCEPTED = 'ACCEPTED'
REJECTED = 'REJECTED'
UNCONFIRMED = 'UNCONFIRMED'

_WORKING = {'Submitted', 'PreSubmitted', 'Filled'}
_DEAD = {'Cancelled', 'ApiCancelled', 'Inactive'}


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


def classify(trade: Any) -> Tuple[str, str]:
    """Instantaneous verdict for a freshly placed order.

    ACCEPTED   the broker reports it working (or filled)
    REJECTED   the broker refused it (dead state, or a hard validation error
               on an order that never reached a working state)
    UNCONFIRMED neither yet (PendingSubmit, or a warning marker behind which
               every message is a notice about a live order: 2100-2199,
               10349, the 399 hold until the venue opens)
    """
    status = str(getattr(getattr(trade, 'orderStatus', None), 'status', '') or '')
    log = getattr(trade, 'log', ()) or ()
    if status in _WORKING:
        return ACCEPTED, status
    if status in _DEAD:
        return REJECTED, _reason(log, status)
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
