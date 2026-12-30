"""IB message classification — the ONE place MMR decides how serious an IB code is.

Two related jobs live here:

1. ``ib_log_level(code, message)``: the log level MMR uses for an IB
   ``errorEvent`` message (``IBAIORx`` and ``IBHistoryWorker`` both route
   through it). IB delivers status chatter, warnings and real failures over
   the same ``error()`` callback; logging them all at ERROR (as before
   2026-11-05) buried the real failures and made every ``grep ::ERROR::``
   health scan noisy. The tables below are the whole policy.
2. ``install(ib)``: reclassify informational ORDER messages inside ib_async's
   wrapper so they don't cancel a live order (below).
3. ``quiet_handled_errors(ib)``: stop ib_async logging its own
   ``Error <code>, reqId ...`` line on an IB instance whose ``errorEvent`` MMR
   handles and logs (MMR's line carries the classification, so the raw line
   was a duplicate of every IB error).
4. ``is_live_order_notice(code, message)``: which order messages say that an
   ACCEPTED order was adjusted or is being held - read by
   ``order_acceptance.classify``, so that such a notice arriving before an
   order's first status is not taken for a rejection. It is narrower than
   "logged below ERROR" on purpose (see its docstring).

Teach ib_async which IB order messages are informational, not fatal.

ib_async's ``Wrapper.error`` treats every order-scoped code that is not in its
warning list as a rejection: it sets the local trade to ``Cancelled`` and fires
``cancelledEvent`` — while IB keeps working the order. Field incident
2026-11-05 (ib_async 2.1): ``mmr sell F --market`` got 10349 "Order TIF was set
to DAY based on order preset", ib_async marked the order Cancelled, the CLI
reported ``status: Cancelled``, and the order filled.

For the codes below we record the message in ``trade.log`` and emit
``errorEvent`` (so MMR's own error handling still sees it), but leave the
order's status to IB's subsequent orderStatus messages.

ib_async 3 lists 10349 as a warning itself, so the order would stay live
without this. Its warning path still rewrites the status to ``ValidationError``
until IB's next orderStatus; the handling here leaves the status the broker
gave, which is what every reader of an order's status was written against.
"""

from typing import Any, Optional

import logging
import re

from ib_async.objects import TradeLogEntry

# IB order messages that describe an adjustment IB made, not a rejection.
INFORMATIONAL_ORDER_CODES = frozenset({
    10349,  # Order TIF was set to DAY based on order preset
})

# Notices about an order IB ACCEPTED: by IBKR's own text the order is held or
# was adjusted, not refused. ib_async keeps the order live for each of them
# and marks it ``ValidationError`` until IB's next status; MMR read that
# marker on a just-placed protective order as a rejection, cancelled the live
# replacement and put the displaced stop back. The owner's decision of
# 2026-12-13 (48): these five are notices, whatever their text.
# ``is_live_order_notice`` reads this table, and so does ``ib_log_level``:
# they are logged at WARNING. A notice about a live order is not a failure,
# and for 404 (held) and 481 (size reduced) that line is the only trace MMR
# leaves that the order is not working yet, or is smaller than it was asked
# for - nothing compares the size that works with the size requested.
LIVE_ORDER_NOTICE_CODES = frozenset({
    404,    # Shares for this order are not immediately available for short sale. The order
            # will be held while we attempt to locate the shares.  (a hold)
    481,    # Order size was reduced.  (IB kept the order, smaller than it was asked for)
    10233,  # Defaults were inherited from CASH preset during the creation of this order.
            # (a preset default was applied)
    131,    # The sweep-to-fill flag and display size are only valid for US stocks routed
            # through SMART, and will be ignored.  (an attribute was ignored)
    10018,  # Orders use EV warning.  (a pricing warning)
})

# ---------------------------------------------------------------------------
# Log-level policy for IB errorEvent messages.
# ---------------------------------------------------------------------------

# "Connection is OK / inactive but available on demand" — routine chatter on
# every connect and farm reconnect. DEBUG. IBAIORx also does NOT forward these
# to its error_subject (they never signalled anything to a caller).
FARM_OK_CODES = frozenset({
    2104,  # Market data farm connection is OK
    2106,  # HMDS data farm connection is OK
    2107,  # HMDS data farm connection is inactive but should be available upon demand
    2158,  # Sec-def data farm connection is OK
})

# Per-farm status transitions (broken / connecting / inactive). Status, not
# errors: other farms stay up and trading continues (AUDIT G2). INFO, logged as
# "ibrx farm status:" — scripts/monitor_health.sh greps that phrase.
FARM_STATUS_CODES = frozenset({
    2103,  # Market data farm connection is broken
    2105,  # HMDS data farm connection is broken
    2108,  # Market data farm connection is inactive but should be available upon demand
    2119,  # Market data farm is connecting
    2157,  # Sec-def data farm connection is broken
})

# Informational: IB adjusted or acknowledged something; nothing to act on.
INFO_CODES = frozenset({
    2109,  # Outside Regular Trading Hours attribute ignored for this order type/destination
}) | INFORMATIONAL_ORDER_CODES

# Expected confirmations. DEBUG.
DEBUG_CODES = frozenset({
    202,   # Order cancelled — IB reports a requested cancel as an "error"
})

# User-actionable but expected: the request fails for a reason the operator can
# fix (buy the subscription). Not an MMR fault. WARNING.
WARNING_CODES = frozenset({
    10089,  # Requested market data requires additional subscription for API
    310,    # Can't find the subscribed market depth
})

# "Requested market data is not subscribed. Displaying delayed market data." To a request that accepts delayed data it says that they come;
# for any other it is what it always was (owner decision 23; tests/test_snapshot_error_branch.py). In no table: those also judge orders.
DELAYED_DATA_COMES = 10167

# Good news that IB sends through the error callback: the gateway's IBKR
# connection is BACK and nothing was lost (1102 "Connectivity between IBKR and
# Trader Workstation has been restored - data maintained"). It was logged at
# ERROR, the default, so every blip that healed left two more lines in
# errors_<ts>.log than it had cause for - the loss (1100, ERROR, rightly) and
# then its own repair (seen 2026-12-21: a 30 s loss on the paper gateway).
# WARNING: still in the service log beside the 1100 it answers, and still
# matched by the health monitor, which reads the code. 1101 (restored, data
# LOST) is not here: that one forces the reconnect path and stays ERROR. A
# table of its own, because WARNING_CODES says "the operator can fix this".
RESTORED_CODES = frozenset({
    1102,   # Connectivity between IBKR and Trader Workstation has been restored - data maintained
})

# Code + message-substring cases: the same code also carries real failures.
_INFO_MESSAGES = (
    # 162 is IB's catch-all "Historical Market Data Service error"; only the
    # cancel acknowledgement after a successful scan is benign — "Market
    # Scanner is not configured for one of the chosen locations" and HMDS
    # failures stay ERROR.
    (162, 'API scanner subscription cancelled'),
    # 365 follows a cancelScannerSubscription for a scan IB already ended.
    (365, 'No scanner subscription found'),
    # 10148 answers a cancel for an order that is ALREADY cancelled. The legs
    # of a bracket are one OCA group: cancelling the take-profit cancels the
    # stop at IB, and the cancel MMR then sends for the stop gets this. The
    # order is in the state that was asked for (found 2026-11-16: one ERROR
    # line, and an errors_<ts>.log entry, for every bracket that was closed).
    # Any other state - above all "state: Filled", a cancel that lost the
    # race with a fill - stays ERROR.
    (10148, 'cannot be cancelled, state: Cancelled'),
    # The same second cancel, a moment earlier: IB is still ending the other
    # leg, so a cancel of it is already on its way. Its answer comes after this
    # line (202, or the fill that won). Seen each time a stop and a target were
    # replaced or closed together (three on the paper account, 2026-12-29).
    (10148, 'cannot be cancelled, state: PendingCancel'),
)

# IB's notice that an order sent outside trading hours is HELD until the venue
# opens: code 399 (its generic "order message") with this text.
HELD_UNTIL_THE_VENUE_OPENS = (399, 'will not be placed at the exchange until')
# IB's notice that an order in a currency pair is smaller than IDEALPRO takes
# (25,000 of most currencies) and is sent as an odd lot: code 399 with this text.
SENT_AS_AN_ODD_LOT = (399, 'IdealPro minimum and will be routed as an odd lot order')

# Same idea at WARNING: worth seeing, not a failure.
_WARNING_MESSAGES = (
    # 399 is IB's generic "order message". This text is its notice that an
    # order sent outside trading hours is HELD until the venue opens — it was
    # accepted and is not yet working. Every out-of-hours placement produced an
    # ERROR line (and an errors_<ts>.log entry the health monitor escalates);
    # found 2026-11-14 placing a bracket on a Saturday. Other 399 texts stay
    # ERROR. It stays visible because a held EXIT is not protection.
    HELD_UNTIL_THE_VENUE_OPENS,
    # Seen what the order does (paper, 2026-12-27): twelve orders of 300 to
    # 20,000 drew it and every one was taken - the market and limit orders
    # filled within a second, two stops and two targets worked until they
    # were cancelled. As no notice it made a stop for a small currency
    # position, which works, read as rejected where it was asked about before
    # the broker had it working.
    SENT_AS_AN_ODD_LOT,
)


def is_live_order_notice(code: Any, message: Any = '') -> bool:
    """Does this IB message state an adjustment to, or a hold on, an order IB
    ACCEPTED - as opposed to anything that could be a refusal of it?

    True for exactly the order messages this module already documents that
    way, and for nothing else:

    * the 2100-2199 warning range (2109 on every MARKET / STOP order);
    * ``INFO_CODES``: 2109, and 10349 "Order TIF was set to DAY based on
      order preset";
    * ``LIVE_ORDER_NOTICE_CODES``: 404, 481, 10233, 131 and 10018, whatever
      the text - a hold while shares are located, a reduced size, a preset
      default, an ignored attribute, a pricing warning;
    * a ``_WARNING_MESSAGES`` pair whose text is in the message - today 399
      with "will not be placed at the exchange until": the order was accepted
      and is held until the venue opens; and 399 with "IdealPro minimum and
      will be routed as an odd lot order": it was accepted and is small.

    It is deliberately NOT ``ib_log_level(...) < ERROR``. 202 (a confirmed
    cancel, DEBUG) and 10148 "cannot be cancelled, state: Cancelled" or
    "state: PendingCancel" (INFO) are quiet in the log and say nothing about an order being alive.

    Every other code, a 399 with any other text, and a code that is not a
    number are NOT known to be notices: the answer is False and the caller
    keeps the conclusion it would have reached without this function
    (``order_acceptance.classify``: rejected, if the order never worked).
    Which of the warning codes ib_async keeps live leave a NEW order alive
    was decided by the owner on 2026-12-13 (decision 48), and this function
    is that decision: 404, 481, 10233, 131 and 10018 are notices; 110 and 321
    stay rejections when the order never worked (they are on no table here);
    105, 329, 434, 492 and a 399 with any other text keep the verdict they
    had - a rejection of an order that never worked - until someone has seen
    what the order does. A code joins a table here by a decision about what
    the ORDER does, never by a change to how its message is logged.
    """
    try:
        number = int(code)
    except (TypeError, ValueError, OverflowError):
        return False
    if 2100 <= number < 2200 or number in INFO_CODES or number in LIVE_ORDER_NOTICE_CODES:
        return True
    text = str(message or '')
    return any(number == notice and needle in text for notice, needle in _WARNING_MESSAGES)


def ib_log_level(code: int, message: str = '') -> int:
    """Return the ``logging`` level MMR uses for an IB errorEvent message.

    Args:
        code: IB error/message code.
        message: IB message text (needed for codes whose meaning depends on it).

    Returns:
        ``logging.DEBUG`` / ``INFO`` / ``WARNING`` / ``ERROR``. Anything not
        classified here is a real failure: ERROR — except the rest of IB's
        documented 2100-2199 warning range, which is WARNING (ib_async treats
        that range as warnings too), the five notices about an order IB
        accepted (``LIVE_ORDER_NOTICE_CODES``: a notice about a live order is
        not logged as a failure, and is not quiet either) and 399's "held
        until the venue opens" and "routed as an odd lot" notices
        (``_WARNING_MESSAGES``).
    """
    if code in FARM_OK_CODES or code in DEBUG_CODES:
        return logging.DEBUG
    if code in FARM_STATUS_CODES or code in INFO_CODES:
        return logging.INFO
    for info_code, needle in _INFO_MESSAGES:
        if code == info_code and needle in (message or ''):
            return logging.INFO
    if (code in WARNING_CODES or code in LIVE_ORDER_NOTICE_CODES or code in RESTORED_CODES
            or 2100 <= code < 2200):
        return logging.WARNING
    for warning_code, needle in _WARNING_MESSAGES:
        if code == warning_code and needle in (message or ''):
            return logging.WARNING
    return logging.ERROR


# ---------------------------------------------------------------------------
# What status to REPORT for an order ib_async has flagged with a warning.
# ---------------------------------------------------------------------------

# ib_async records an IB *warning* about an order by setting the trade's local
# status to this value until the next orderStatus callback ("the order is
# STILL LIVE at the broker", ib_async.wrapper.error).
ORDER_WARNING_STATUS = 'ValidationError'


# How ``IBAIORxError`` writes itself, which is how a refusal reaches a caller.
_REFUSAL = re.compile(r'reqId: -?\d+, errorCode: (\d+), errorString: (.*?)(?:, contract: (.*))?$', re.S)
NO_MARKET_DATA_SUBSCRIPTION = 354
# "Requested market data is not subscribed. Delayed market data is not enabled.": the same refusal. Which of the two comes is chance:
# one question, asked twice within a minute, was answered with 10168 and with 354 (NDX, paper, 2026-12-29).
NOR_DELAYED_ENABLED = 10168


def refusal_in_words(error: Any) -> Optional[str]:
    """IB's refusal of a request as one sentence, or None when ``error`` is not
    one. As raised it is a request id, a code and the whole contract; 354 says
    where to click in an account menu and leaves out which venue it is about."""
    read = _REFUSAL.search(str(error))
    if read is None:
        return None
    code, said, contract = int(read.group(1)), read.group(2).strip(), read.group(3) or ''
    if code in (NO_MARKET_DATA_SUBSCRIPTION, NOR_DELAYED_ENABLED, DELAYED_DATA_COMES):
        venue = re.search(r"primaryExchange='([^']+)'", contract) or re.search(r"exchange='([^']+)'", contract)
        return ('this IB account has no market data subscription for '
                + (venue.group(1) if venue else 'this instrument') + f' (IB error {code})'
                + ('; prices of 15 minutes ago it does have: --delayed' if code == DELAYED_DATA_COMES or 'Delayed market data is available' in said else
                   '; it may have prices of 15 minutes ago: --delayed' if code == NOR_DELAYED_ENABLED else ''))
    return f'IB refused the request (error {code}): {said}'


def _explains_the_marker(entry: Any) -> bool:
    """Is the message of this trade-log entry a notice about an order IB
    accepted, of the kind a reply shows the broker's status for? The rule of
    ``is_live_order_notice``, whole: since 2026-12-21 the five codes of
    decision 48 (``LIVE_ORDER_NOTICE_CODES``) explain the marker as the other
    notices do (see ``order_status_and_warnings``). A code that is not a
    number is not one."""
    code = getattr(entry, 'errorCode', 0) or 0
    try:
        number = int(code)
    except (TypeError, ValueError, OverflowError):
        return False
    return is_live_order_notice(number, str(getattr(entry, 'message', '') or ''))


def standing_order_notices(trade: Any) -> list:
    """What IB is saying about this order NOW, beyond the everyday: the
    messages behind the order's latest warning marker, without the
    informational ones every order of its kind draws (the 2100-2199 range -
    2109 - and ``INFO_CODES``), for as long as the order is still in the
    state those messages are about. ``[]`` otherwise.

    For a LISTING of working orders (`mmr orders`), which shows an order long
    after the reply to its placement: a row that keeps the marker (321, an
    unknown code, the five notices of decision 48 - 404 "held while shares
    are located" was listed as a bare ``ValidationError``) says IB's words,
    and so does one whose marker is explained away by the 399 hold notice,
    whose text carries the time the order is held until.

    "Still in that state": IB sends a notice and then the status it describes
    (seen on the paper gateway 2026-12-21 for a short held for a locate:
    ``PendingSubmit``, 2109, 404, ``PreSubmitted`` within 300 ms - and the
    marker again minutes later). The notices of the latest marker stand while
    the order carries that marker, and while it stays in the status the
    broker reported straight after it. Once the order moves on - another
    status, or a fill - they are about a state it has left ("held while
    shares are located" on an order since placed at the exchange) and are not
    repeated. Each message once, in the order received, on one line. A report
    only: nothing that places or judges an order asks, and nothing here
    raises."""
    try:
        notices: list = []
        in_marker = False
        described = None            # the status the broker reported right after the latest marker
        for entry in list(getattr(trade, 'log', None) or []):
            status = getattr(entry, 'status', None)
            message = ' '.join(str(getattr(entry, 'message', '') or '').split())
            if status == ORDER_WARNING_STATUS:
                if not in_marker:
                    notices, described, in_marker = [], None, True   # a new marker: the earlier one's words are over
                try:
                    number = int(getattr(entry, 'errorCode', 0) or 0)
                except (TypeError, ValueError, OverflowError):
                    number = 0
                if 2100 <= number < 2200 or number in INFO_CODES:
                    continue
                if message and message not in notices:
                    notices.append(message)
            elif in_marker:
                described, in_marker = status, False
            elif notices and (status != described or message):
                notices = []                                         # the order has moved on
        return notices
    except Exception:
        return []


def order_drew_the_hold_notice(trade: Any) -> bool:
    """Did IB say about this order that it is HELD until the venue opens (399
    "will not be placed at the exchange until ...")? Read from the trade's
    log; any other 399 text, and the same text under another code, is not it.
    For the sentence a reply adds beside the status (`mmr protect`, a limit
    order): a report only - nothing that places or judges an order asks."""
    for entry in list(getattr(trade, 'log', None) or []):
        code = getattr(entry, 'errorCode', 0) or 0
        try:
            number = int(code)
        except (TypeError, ValueError, OverflowError):
            continue
        message = str(getattr(entry, 'message', '') or '')
        if number == HELD_UNTIL_THE_VENUE_OPENS[0] and HELD_UNTIL_THE_VENUE_OPENS[1] in message:
            return True
    return False


def order_status_and_warnings(trade: Any) -> tuple:
    """``(status to report, [IB messages about the order])`` for a Trade.

    Every MARKET or STOP order this system sends carries the "outside regular
    trading hours" attribute, IB answers with warning 2109 ("attribute ...
    is ignored based on the order type") and ib_async flips the trade's status
    to ``ValidationError`` for the moment in which the CLI reads it. So `buy`,
    `sell` and `close` answered ``"status": "ValidationError"`` beside
    ``"success": true`` for orders IB had accepted and went on to fill (found
    live 2026-11-16) - a word that reads as a failure, to an operator and to an
    agent alike.

    When every message behind the marker is a notice about an order IB
    ACCEPTED, the status reported is the last one the broker actually gave
    before it, or ``PendingSubmit`` if there was none. When ANY message is
    something else - 321 "missing order exchange" arrived this way and the
    order was dead - the marker is reported as it is: unknown is never treated
    as fine. The messages are returned in both cases.

    Which message is such a notice is asked of the rule the verdict on a
    just-placed order reads (``is_live_order_notice``): the 2100-2199 range
    (2109), 10349, and 399 with the "will not be placed at the exchange
    until" text, and the five codes of ``LIVE_ORDER_NOTICE_CODES`` (below).
    Until 2026-12-15 the question was "is it logged at INFO or
    below", and the hold notice is logged at WARNING on purpose (a held exit
    is not protection): `mmr close BHP` on a Saturday answered success with
    ``broker_status: ValidationError`` for an order IB had accepted and was
    holding for the open (BUG-441) - to a reader, a failed order to send
    again. A message that is merely quiet in the log (202, a confirmed cancel;
    10148 "cannot be cancelled, state: Cancelled") says nothing about an
    order being alive and no longer explains the marker away; ib_async files
    neither behind it.

    The five of decision 48 (``LIVE_ORDER_NOTICE_CODES``: 404 held while
    shares are located, 481 size reduced, 10233, 131, 10018) are such notices
    too, since 2026-12-21. Until then they kept the marker: that decision was
    about the VERDICT on a new order and how the message is logged, and what
    a reply SHOWS was left open. The order is alive in all five, the marker is
    ib_async's word and no broker status, and it reads as a failure - a short
    held for a locate (404) was listed ``ValidationError``, which invites the
    reader to send it again. What a plain working status would hide - that a
    held order is not at the exchange yet (404), that IB made an order smaller
    (481) - is said in words instead: the message is returned here, as always,
    and the command line adds a sentence for those two
    (``mmr_cli.held_order_notes``).
    """
    status = getattr(getattr(trade, 'orderStatus', None), 'status', None)
    entries = list(getattr(trade, 'log', None) or [])
    flagged = [entry for entry in entries if getattr(entry, 'status', None) == ORDER_WARNING_STATUS]
    messages = [str(getattr(entry, 'message', '') or '') for entry in flagged]
    messages = [message for message in messages if message]
    if status != ORDER_WARNING_STATUS:
        return status, messages
    benign = bool(flagged) and all(_explains_the_marker(entry) for entry in flagged)
    if not benign:
        return status, messages
    earlier = [getattr(entry, 'status', None) for entry in entries]
    earlier = [value for value in earlier if value and value != ORDER_WARNING_STATUS]
    return (earlier[-1] if earlier else 'PendingSubmit'), messages


# ---------------------------------------------------------------------------
# De-duplicate ib_async's own error line on MMR-handled IB instances.
# ---------------------------------------------------------------------------

# The exact shape of the line ib_async.wrapper.error() logs for every message:
# f"{'Warning' if isWarning else 'Error'} {errorCode}, reqId {reqId}: ..."
_WRAPPER_ERROR_LINE = re.compile(r'^(?:Error|Warning) -?\d+, reqId -?\d+: ')


class _HandledErrorLogger:
    """Proxy for ``wrapper._logger`` that drops only the per-message
    ``Error/Warning <code>, reqId <id>: ...`` line (MMR logs that message
    itself, classified) and passes every other record through unchanged."""

    def __init__(self, inner: logging.Logger):
        self._inner = inner

    def __getattr__(self, name):
        return getattr(self._inner, name)

    @staticmethod
    def _is_error_line(msg) -> bool:
        return isinstance(msg, str) and _WRAPPER_ERROR_LINE.match(msg) is not None

    def error(self, msg, *args, **kwargs):
        if not self._is_error_line(msg):
            self._inner.error(msg, *args, **kwargs)

    def warning(self, msg, *args, **kwargs):
        if not self._is_error_line(msg):
            self._inner.warning(msg, *args, **kwargs)

    def info(self, msg, *args, **kwargs):
        if not self._is_error_line(msg):
            self._inner.info(msg, *args, **kwargs)


def quiet_handled_errors(ib: Any) -> None:
    """Suppress ib_async's raw error line on ``ib`` (idempotent).

    Only call this on an IB instance whose ``errorEvent`` is handled by an MMR
    handler that logs every message (``IBAIORx.__handle_error``,
    ``IBHistoryWorker.__handle_error``) — otherwise the message would go
    unlogged.
    """
    wrapper = getattr(ib, 'wrapper', None)
    if wrapper is None:
        return
    current = getattr(wrapper, '_logger', None)
    if current is None or isinstance(current, _HandledErrorLogger):
        return
    wrapper._logger = _HandledErrorLogger(current)


def install(ib: Any) -> None:
    """Wrap ``ib.wrapper.error`` once (idempotent)."""
    wrapper = getattr(ib, 'wrapper', None)
    if wrapper is None or getattr(wrapper, '_mmr_informational_installed', False):
        return
    original = wrapper.error

    def error(reqId, errorCode, errorString, advancedOrderRejectJson='', *args, **kwargs):
        if errorCode in INFORMATIONAL_ORDER_CODES and reqId != -1:
            trade = wrapper.trades.get((wrapper.clientId, reqId))
            if trade is not None and not trade.isDone():
                trade.log.append(TradeLogEntry(
                    wrapper.lastTime, trade.orderStatus.status,
                    f'Info {errorCode}: {errorString}', errorCode))
                # An order id names no data request, so this is None in
                # practice; it is asked the way ib_async itself asks (the
                # per-request contract table of 2.x is gone in 3.x).
                lookup = getattr(wrapper, 'contractForReqId', None)
                contract = lookup(reqId) if callable(lookup) else None
                ib.errorEvent.emit(reqId, errorCode, errorString, contract)
                return None
        return original(reqId, errorCode, errorString, advancedOrderRejectJson, *args, **kwargs)

    wrapper.error = error
    wrapper._mmr_informational_installed = True
