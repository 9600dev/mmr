from enum import Enum
from ib_async import (
    Contract,
    Order,
    Ticker,
    Trade
)
from reactivex import Observable, Observer
from reactivex.abc import DisposableBase
from reactivex.disposable import Disposable
from reactivex.subject import Subject
from trader.common.exceptions import trader_exception, TraderException
from trader.common.ib_compat import (
    DEFAULT_TIF, OrderNotSent, blank_exchange_route, ensure_tif, is_inventory_listing_route, new_limit_order,
    new_market_order,
    new_ticker, num, num_or_none, reported, set_order_number,
)
from trader.common.logging_helper import get_callstack, log_method, setup_logging
from trader.common.reactivex import REFUSAL_PLAIN
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.universe import Universe, UniverseAccessor
from trader.objects import Action, Basket, ContractOrderPair, ExecutorCondition
from trader.trading import price_unit_registry
from trader.trading.approved_order import ApprovedOrder, ExitReason, mint_approved_order
from trader.trading.gate_decision import ORDER_HISTORY_UNREADABLE
from trader.trading.gate_evidence import record_refusal
from trader.trading.order_identity import has_api_order_id, placed_by
from trader.trading.order_identity import order_identity
from trader.trading.order_math import order_notional, whole_shares_for_notional
from trader.trading.order_structure import rejection_for_order
from trader.trading.order_reference import order_owner, split_order_reference
from trader.trading.order_validator import OrderValidator
from trader.trading.price_units import money_multiplier
from trader.trading.reduction_capacity import reserved_capacity, working_quantity
from trader.trading.risk_gate import RiskGate, RiskGateResult, note_opening_without_filter
from typing import cast, List, Optional, TYPE_CHECKING

import datetime as dt
import asyncio
import inspect
import time
import math
import reactivex as rx
import reactivex.operators as ops
import sys
import uuid


logging = setup_logging(module_name='trading_runtime')

if TYPE_CHECKING:
    from trader.trading.trading_runtime import Trader



def _price_or_none(value):
    """An ib_async numeric order field as a real price, or None if unset.

    ib_async writes ``UNSET_DOUBLE`` (``sys.float_info.max``) into fields an
    order does not use, so a MARKET order's ``lmtPrice`` is not 0 but
    1.7976931348623157e+308. Treating that as a price is how a market order
    acquires a $1.8e308 notional.
    """
    try:
        price = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(price) or price <= 0 or price >= sys.float_info.max:
        return None
    return price



#: What a direct order is answered when it may not open and no share of it
#: reduces the position - word for word the sentence Trader._place_order_simple
#: gives at ITS look at the position (pinned equal by
#: tests/test_direct_gate_opening_authority.py). It carries none of the words a
#: caller files a reply by: read by the intent wrapper it is a plain REJECTED.
OPENING_AUTHORITY_WITHHELD = (
    'Opening exposure requires an approved proposal '
    '(this request carries no authority to open): '
    'no share of this order reduces the position held now')


#: What a refusal adds to its own reason when its audit row could not be
#: written. One sentence, with none of the words a caller files a reply by
#: (the database's own text goes to the log, never into the reply).
REFUSAL_NOT_RECORDED = '; the audit record of this decision could not be written'


def _refusal_not_recorded(trader: 'Trader', ex: Exception, contract: Contract, order: Order) -> str:
    """The audit row of an order that is being REFUSED could not be written.

    What the stale-claim site of subscribe_place_order_direct has always done
    with the same failure: an ERROR line, the journal marked degraded - and
    the refusal goes on. Until 2026-12 the four refusal sites of place_order
    awaited the row with no guard, so the storage error left before the
    refusal was built: the caller of a refused `mmr buy` / `mmr sell` read
    only 'IO Error: Could not set lock on file ...' and so did the intent
    journal (BUG-281). Answers the sentence the refusal appends to its own
    reason. The order is not sent either way."""
    trader._journal_degraded = str(ex)
    logging.error(
        'the audit row of a refused opening order (%s %s %s) could not be written; the order is '
        'still not sent and is answered with its own reason: %s',
        getattr(order, 'action', '?'), getattr(order, 'totalQuantity', '?'),
        getattr(contract, 'symbol', '?'), ex)
    return REFUSAL_NOT_RECORDED


#: The kinds of error ``Trader.convert_notional`` has always read as "no
#: rate", wherever in the conversion they were raised. With one of them an
#: order is judged exactly as it is with a rate row that is missing.
READ_AS_NO_RATE = (KeyError, TypeError, ValueError, AttributeError)

#: What an OPENING order is answered with when the account's exchange-rate
#: table could not be read at all. One fixed sentence with none of the words a
#: caller files a reply by; what the reader raised goes to the log, never
#: into the reply (its text is the feed's, and may hold any of those words).
EXCHANGE_RATES_UNREADABLE = (
    "the account's exchange rates could not be read, so this opening order cannot be valued in the "
    "account's currency; the order was not sent")


def exchange_rates_unreadable(trader: 'Trader') -> Optional[Exception]:
    """What ``trader.fx_rates_to_base`` raised, when the account's
    exchange-rate table cannot be read; None when it can, or when the failure
    is one the conversion has always read as "no rate".

    Asked for an OPENING order only, by both order paths, at the place where
    each converts the order's value (BUG-402). ``Trader.convert_notional``
    answers "no rate" for a table that cannot be read, so that an exit's
    audit record is written rather than lost. For an opening that is not
    enough: until the conversion did so, the reader's exception was what
    stopped the order - for a stock, which the concentration check refuses
    without a value anyway, and for a currency pair, which that check does
    not judge and which "no rate" alone would therefore have PLACED. This is
    the refusal the exception was, said as one.

    ``READ_AS_NO_RATE`` stays outside it on purpose: those four kinds never
    stopped an order, and whether a currency opening may go out with no rate
    is the owner's question (decision 123), not this function's.

    Never asked for an exit, and never raises.
    """
    try:
        trader.fx_rates_to_base()
    except READ_AS_NO_RATE:
        return None
    except Exception as ex:
        return ex
    return None


def value_of_an_opening(trader: 'Trader', value: float, contract: Contract) -> Optional[float]:
    """``value`` of an OPENING order in the account's currency: at the rate the account states, else at IB's last price
    of the currency's pair with the dollar, for an order that only opens (the owner, 2026-12-25;
    ``Trader.convert_at_a_pair_price``). None: no rate, which the gate refuses a stock for."""
    converted = trader.convert_notional(value, getattr(contract, 'currency', ''))
    return trader.convert_at_a_pair_price(value, contract) if converted is None else converted


def position_for_the_log(trader: 'Trader', contract: Contract) -> str:
    """The signed position of ``contract`` in the pinned account, as a log line
    states it. For a log line only: nothing is decided by it, and it never
    raises (a read that fails is said, as the classifier's own read says it)."""
    try:
        held = trader._signed_position(int(getattr(contract, 'conId', 0) or 0))
    except Exception as ex:
        return f'the position could not be read: {ex}'
    return 'the position could not be read' if held is None else f'position {held}'


class CancelRequestForAnotherClientsOrder(tuple):
    """An entry of the displaced record that is NOT an exit this client
    cancelled: ``(contract, order, remaining_qty)`` of a working order that
    ANOTHER API client placed under the caller's owner name (a blank
    ``orderRef`` counts as the operator's), for which reduction coordination
    wrote a cancel request and then believed the order ended.

    The request carries a bare order number on this client's connection, and
    order numbers are per client: it cannot reach that client's order
    (BUG-11). The order "ended" for the coordinator because it was only
    staged (ib_async marks a PendingSubmit order that was never transmitted
    ``Cancelled`` locally when asked to cancel it), or because the session
    learned inside the wait that its owner had ended it.

    Recorded as a plain entry, such an order was an exit MMR had cancelled:
    a `protect` whose replacement IB rejected re-placed a live copy of it as
    MMR's own, and one that was accepted reported it "cancelled" while it was
    still at the broker (BUG-217). The type is what tells the two apart for
    every reader of the record: ``describe_displaced`` says what was done,
    ``Trader._account_for_displaced`` says whose order it is, and
    ``Trader._restore_displaced`` never re-places it.

    It unpacks like any other entry, so a reader that only names order ids
    (the log line for a record nobody read) needs no change.
    """
    __slots__ = ()


class CancelNotConfirmed(tuple):
    """An entry of the displaced record that is NOT an exit known to be
    cancelled: ``(contract, order, quantity)`` of a working order for which
    reduction coordination REQUESTED a cancel and did not see it end before
    its wait ran out.

    The placement that asked for the cancel fails ('UNKNOWN: competing
    reduction cancellation not confirmed') and sends nothing, but the cancel
    stays requested: when IB completes it later the position has neither the
    old exit nor the new one. The failure used to name no order - the order
    joined the record only once its cancel was confirmed - so nothing said
    that a stop had been touched (BUG-207).

    Kept in the record of the placement that asked, with the record's
    lifetime, so that the failure can name it. It is never put back (it may
    still be working: a second copy would be a second exit for the same
    shares) and never reported as cancelled.
    """
    __slots__ = ()


class CancelAskedBeforeDisplaced(tuple):
    """An entry of the displaced record that IS an exit this client cancelled
    - ``(contract, order, remaining_qty)``, like a plain entry, and handled
    like one by every reader - and for which a cancel had ALREADY been
    requested, and not confirmed, when reduction coordination displaced it.

    A cancel is a request until the broker answers (about 0.3 s), and an
    order whose cancel is outstanding still holds its shares. So a close sent
    in that moment displaces the stop the operator has just asked to cancel;
    when the broker then rejects the close, the put-back of owner decision 4
    places that stop again, and the reply read "Previous protective order(s)
    re-placed as [N]" with no word that its cancellation had been asked for
    (the owner's answer B of 2026-12-16: "Restore it and say so").

    The type is that word, kept with the record: ``Trader._restore_displaced``
    reads it and ``Trader._account_for_displaced`` says it. NOTHING is decided
    by it - the entry is put back, sized, lost or named exactly as a plain
    one (``split_displaced`` files it with the cancelled exits).

    The evidence is ``cancel_outstanding``, asked of the session's record of
    the order in the instant before coordination writes its own cancel
    request. An order for which that cannot be said is a plain entry, and
    nothing is said of it.
    """
    __slots__ = ()


def cancel_outstanding(trade) -> bool:
    """Does the session's record of this order say, NOW, that a cancel for it
    has been requested and not yet confirmed (status ``PendingCancel``)?

    ib_async writes that status when THIS client asks for a cancel, and IB
    reports it for a cancel asked for elsewhere; the broker's next STATUS of
    the order replaces it (a cancel IB refused leaves it until then). Read,
    never inferred: an order whose record says anything else - also one
    whose cancel was asked for before a reconnect built a new record of it -
    answers False, and so does a record that cannot be read. Never raises:
    the caller is reduction coordination, on the path of an exit.
    """
    try:
        status = trade.orderStatus.status
        return isinstance(status, str) and status == 'PendingCancel'
    except Exception:
        return False


def noting_a_cancel_asked_before(entry: tuple, asked_before: bool) -> tuple:
    """``entry`` as the displaced record keeps it: the entry itself, or - for
    the plain entry of an exit this client cancelled, when a cancel for it
    was already outstanding (``asked_before`` is the bool True) - the same
    three values as a ``CancelAskedBeforeDisplaced``.

    An entry that is already of a kind of its own (another API client's
    order: never put back, never called cancelled) stays that kind: what is
    said of it does not change. Nothing but the entry's TYPE is touched.
    """
    if asked_before is True and type(entry) is tuple:
        return CancelAskedBeforeDisplaced(entry)
    return entry


def other_clients_id(order, own_client_id) -> Optional[int]:
    """The API client id ``order`` carries when it is NOT ``own_client_id``;
    None for an order this client placed.

    Also None when either id cannot be read (not an int): nothing can then
    be told apart, and the caller keeps the rule there was before clients
    were told apart at all. ib_async stamps every order it places with the
    session's client id, and an order reported by an open-order read carries
    the id of the client that placed it (0 for TWS itself).
    """
    theirs = getattr(order, 'clientId', None)
    for client_id in (own_client_id, theirs):
        if isinstance(client_id, bool) or not isinstance(client_id, int):
            return None
    return theirs if theirs != own_client_id else None


def split_displaced(displaced: list, own_client_id) -> tuple:
    """``(cancelled, elsewhere, outstanding)``: the entries of a displaced
    record that are exits this client cancelled, the ones that are orders
    ANOTHER API client placed (BUG-217), and the ones whose cancel was
    requested and not confirmed (``CancelNotConfirmed``, BUG-207). Only the
    first kind may ever be put back or called cancelled.

    An entry is another client's when the coordinator recorded it as one
    (``CancelRequestForAnotherClientsOrder``), or - whatever the record
    says, as a second line of defence - when its order carries a client id
    that can be read and is not ``own_client_id``. An id that cannot be read
    keeps the entry where it always was. An entry that cannot be unpacked is
    left with the cancelled ones, for the caller to handle as it always did.
    """
    cancelled, elsewhere, outstanding = [], [], []
    for item in displaced or []:
        if isinstance(item, CancelNotConfirmed):
            outstanding.append(item)
            continue
        try:
            _contract, order, _remaining = item
        except (TypeError, ValueError):
            cancelled.append(item)
            continue
        if isinstance(item, CancelRequestForAnotherClientsOrder) or other_clients_id(order, own_client_id) is not None:
            elsewhere.append(item)
        else:
            cancelled.append(item)
    return cancelled, elsewhere, outstanding


def _prices_of(order) -> str:
    """' stop 138.25', ' limit 12', ' trail 2%': the prices that an order of
    its type HAS. IB reports a limit of its own on a plain stop and on a
    trailing one (a stop at 12.8 was told as "stop 12.8 limit 12.83"), and
    the ``auxPrice`` of a trailing order is its distance and no stop."""
    def stated(name: str) -> float:
        value = num(getattr(order, name, None), 0.0)
        return value if value and value < 1e300 else 0.0
    kind = str(getattr(order, 'orderType', ''))
    if kind.startswith('TRAIL'):
        percent, distance = stated('trailingPercent'), stated('auxPrice')
        first = f' trail {percent:g}%' if percent else f' trail {distance:g}' if distance else ''
    else:
        first = f' stop {stated("auxPrice"):g}' if stated('auxPrice') else ''
    return first + (f' limit {stated("lmtPrice"):g}' if stated('lmtPrice') and ('LMT' in kind or 'LIMIT' in kind) else '')


def _order_words(contract, order, quantity) -> str:
    """'STP SELL 100 AAPL stop 138.25' - the words a line about an order
    whose cancel is outstanding names it by."""
    return (f"{getattr(order, 'orderType', '?')} {getattr(order, 'action', '?')} "
            f"{float(quantity or 0):g} {getattr(contract, 'symbol', '?')}{_prices_of(order)}")


def outstanding_cancel_sentence(outstanding: list, symbol: str, own_client_id=None) -> str:
    """The sentence a FAILED placement adds about every order whose cancel
    it requested and did not see end (BUG-207); '' when there is none.

    It says that a cancel WAS sent - the reply's "nothing was sent" is about
    orders - that the order may still be working or may be gone, that the
    order it was to make room for was not placed, and what to do. For an
    order ANOTHER API client placed it says what is true of that one: the
    request names a number on this client's connection and cannot reach it.

    It brings none of the words a reply is filed by (UNKNOWN, DEFERRED,
    PARTIAL, 'unknown', 'timeout', 'timed out', 'connection', 'reject',
    'refus', 'risk gate', 'margin', 'leverage'): the failure it is appended
    to keeps the words it is filed by, and gains none.
    """
    text = ''
    ours = False
    for item in outstanding or []:
        try:
            contract, order, quantity = item
        except (TypeError, ValueError):
            continue
        theirs = other_clients_id(order, own_client_id)
        if theirs is not None:
            text += (f" A cancel request was sent for order number {getattr(order, 'orderId', '?')}; it cannot "
                     f"reach API client {theirs}'s order ({_order_words(contract, order, quantity)}).")
            continue
        ours = True
        text += (f" A cancel WAS requested for working {_order_words(contract, order, quantity)} "
                 f"(order {getattr(order, 'orderId', '?')}) and its end has not been seen: that order may "
                 f"still be working or may already be gone.")
    if not text:
        return ''
    text += ' The order it was to make room for was not placed.'
    if ours:
        text += (f' Check `mmr orders`, then repeat the command, or `mmr protect` {symbol} if it is left '
                 f'without its exit.')
    return text


def restored_after_cancel_asked_sentence(cancel_asked) -> str:
    """What a FAILED placement adds, after "Previous protective order(s)
    re-placed as [..].", about every order its put-back placed in the stead
    of one whose cancellation had ALREADY been asked for, and not confirmed,
    when the placement displaced it (``CancelAskedBeforeDisplaced``); ''
    when there is none.

    ``cancel_asked``: ``{the id the exit was re-placed under: the id it had
    before}``. One sentence per order: which order it replaces, that the
    cancellation of that one had been asked for, and the command that
    cancels the new one. The exit is back because the position is still
    held and the order that was to close it is not working (the owner's
    answer B of 2026-12-16: "Restore it and say so ... so that it can be
    cancelled again"). Words only.

    It brings none of the words a reply is filed by (UNKNOWN, DEFERRED,
    PARTIAL, RETRYABLE, 'unknown', 'timeout', 'timed out', 'connection',
    'reject', 'refus', 'risk gate', 'margin', 'leverage', 'not re-placed'):
    the failure it is appended to keeps the words it is filed by, and gains
    none. Never raises: what cannot be read is not said.
    """
    text = ''
    try:
        for new_id, old_id in (cancel_asked.items() if isinstance(cancel_asked, dict) else ()):
            text += (f' Order {new_id} replaces order {old_id}, whose cancellation had been asked for and not '
                     f'yet confirmed when this placement displaced it: cancel order {new_id} if that exit is '
                     f'still not wanted (`mmr cancel {new_id}`).')
    except Exception as ex:
        logging.error('could not say which re-placed orders replace one whose cancellation had been asked '
                      'for (the reply goes out without that sentence): %s: %s', type(ex).__name__, ex)
        return ''
    return text


def describe_displaced(displaced: list) -> list:
    """Human/LLM-readable lines for orders a reduction coordination cancelled.

    ``displaced`` is ``pop_displaced()``'s ``[(contract, order, remaining_qty), ...]``.
    Reducing orders never exceed the position, so placing a new exit (close,
    stop, trim) CANCELS working exits that would over-reduce. That is the
    safe choice, but the caller must be told: a `protect` after a `close`
    cancels the pending close.

    An entry for an order ANOTHER API client placed
    (``CancelRequestForAnotherClientsOrder``) is not reported as cancelled:
    it was not, and may still be at the broker. Its line says what was done.
    Nor is one whose cancel was requested and not confirmed
    (``CancelNotConfirmed``): its line says that.
    """
    lines = []
    for item in displaced or []:
        try:
            contract, order, remaining = item
        except (TypeError, ValueError):
            continue
        px = _prices_of(order)
        if isinstance(item, CancelNotConfirmed):
            lines.append(
                f"a cancel was requested for working {_order_words(contract, order, remaining)} "
                f"(order {getattr(order, 'orderId', '?')}) and its end has not been seen — "
                f"that order may still be working or may already be gone")
            continue
        if isinstance(item, CancelRequestForAnotherClientsOrder):
            lines.append(
                f"a cancel request was sent for order number {getattr(order, 'orderId', '?')}; it cannot reach "
                f"API client {getattr(order, 'clientId', '?')}'s order ({getattr(order, 'orderType', '?')} "
                f"{getattr(order, 'action', '?')} {float(remaining or 0):g} {getattr(contract, 'symbol', '?')}{px}), "
                f"which is not this client's and was not cancelled by it")
            continue
        lines.append(f"cancelled working {getattr(order, 'orderType', '?')} {getattr(order, 'action', '?')} "
                     f"{float(remaining or 0):g} {getattr(contract, 'symbol', '?')}{px} "
                     f"(order {getattr(order, 'orderId', '?')}) — reducing orders may not exceed the position")
    return lines


def cut_line(cut: dict) -> str:
    """The one line a reply carries about an exit that was SENT SMALLER than
    it was asked for (``cut`` is one record of ``pop_cuts()``).

    It names the size asked, the size sent, and what holds the difference:
    every working order on that side (its number, type, size and owner, and
    the API client that placed it when that is not this one) and what earlier
    sends that IB has not confirmed still hold.

    It brings none of the words a reply is filed by (UNKNOWN, DEFERRED,
    PARTIAL, 'unknown', 'timeout', 'timed out', 'connection', 'reject',
    'refus', 'risk gate', 'margin', 'leverage'): the reply it rides on is a
    placement that went out, and is filed as it was (BUG-206).
    """
    holders = []
    for holder in cut.get('held_by') or []:
        client = holder.get('client_id')
        holders.append(
            f"working order {holder.get('order_id', '?')} ({holder.get('order_type', '?')} "
            f"{cut.get('action', '?')} {float(holder.get('quantity') or 0):g}, owner {holder.get('owner') or 'operator'}"
            + (f', placed by API client {client}' if client is not None else '') + ')')
    pending = float(cut.get('unconfirmed') or 0)
    if pending:
        sends = ', '.join(
            f"{send.get('intent_id', '?')}/{send.get('client_id', '?')}/{send.get('order_id', '?')} "
            f"({float(send.get('quantity') or 0):g})" for send in cut.get('unconfirmed_sends') or [])
        holders.append(f'{pending:g} by earlier send(s) that IB has not confirmed' + (f' [{sends}]' if sends else ''))
    held_by = '; '.join(holders) if holders else 'other working orders on that side'
    return (f"{cut.get('action', '?')} {cut.get('symbol', '?')}: only {float(cut.get('quantity_sent') or 0):g} of the "
            f"{float(cut.get('quantity') or 0):g} asked for were sent - of the {float(cut.get('held') or 0):g} held, "
            f"{float(cut.get('reserved') or 0):g} are already held by: {held_by}. Reducing orders may not exceed "
            f"the position; this order does not cover what those hold")


def take_cuts(executioner) -> list:
    """The record of the exits the current placement sent SMALLER than it
    was asked (``TradeExecutioner._record_cut``), read and cleared: a list of
    plain records, each with its own sentence, or [].

    For the placement that made the cut, under the lock hold that produced
    it. A reply that PLACED the order carries the list as its field ``cut``,
    beside ``warnings`` and not in it: ``warnings`` is where the exits a
    placement CANCELLED are named, and the command line prints them as
    "replaced" (BUG-206).

    Never raises, and never returns anything but a list of dicts: the record
    is extra information on an answer and must not replace it. An executioner
    that keeps no such record (a stand-in, None) names nothing.
    """
    try:
        pop = getattr(executioner, 'pop_cuts', None)
        if not callable(pop):
            return []
        cuts = pop()
        return [cut for cut in cuts if isinstance(cut, dict)] if isinstance(cuts, list) else []
    except Exception as ex:
        logging.error('could not read the record of an exit that was sent smaller than asked (the answer '
                      'goes out without it; the WARNING of the cut has the two sizes): %s', ex)
        return []


class WorkingOrdersUnreadableError(RuntimeError):
    """The broker's working-order set could not be read.

    Raised by ``Trader.working_trades`` instead of pretending the set is
    empty. An empty set is the one answer that lets a second executable
    close be sent against the same shares and lets a concentration check
    under-count; "unreadable" is a different fact and callers must treat it
    as unevaluable: an open is refused, a reduction is deferred.
    """


#: What an OPENING order in a currency pair is answered with when the position
#: read made to value it failed. The first half is the sentence a stock gets in
#: that state from the concentration check; the second is the reason. None of
#: the words a caller files a reply by (it is a refusal: nothing was sent).
POSITION_UNREAD = ('aggregate position could not be valued: the position could not be read; '
                   'the order was not sent')


class OpeningPositionUnreadError(RuntimeError):
    """The position an opening order in a CURRENCY PAIR is valued against
    could not be read: the read itself failed.

    Raised by ``Trader.aggregate_position_value``, for a ``CASH`` contract
    only, instead of the not-a-number it answers for every other instrument.
    That figure refuses a stock (the concentration check has nothing to
    judge: 'aggregate position could not be valued'), and a pair, which that
    check does not apply to, was PLACED on it - while the server, unable to
    read the position, could not tell whether the order was a close or an
    opening. Both order paths catch this and refuse the order where they
    refuse the stock's (owner's answer of 2026-12-15: "Refuse, as for
    stocks"). Sent again once the read works, the order goes out.

    Never raised for an order the server classified as an exit: only the
    opening branch of an order path asks for the valuation.
    """


class OrderNotSentRefusal(RuntimeError):
    """The placement chokepoint's answer for an order that provably was not
    sent: ib_async refused the hand-over on a socket that was not connected
    (``ib_compat.OrderNotSent``) and the order's reservation has been released.

    It has a type of its own because its text carries none of the words a
    failure of the chokepoint is filed by, and three readers on the server
    file one by the word UNKNOWN. They tell this refusal apart by its type,
    never by its wording:

    * ``Trader._place_standalone_order`` re-places the exits coordination
      cancelled unless the failure reads UNKNOWN. This one does not read
      UNKNOWN, and nothing may be placed on a link that has just refused a
      send: it reports them, as it does for an UNKNOWN.
    * ``Trader._place_expressive_order`` answers "rejected; entry rolled
      back" for a protective leg whose failure does not read UNKNOWN. For a
      leg cut AFTER its entry was handed over that would be false: the entry
      may be at the gateway, and no cancel can be sent for it.
    * the two flip paths label an opening half UNKNOWN by that word, and
      REJECTED otherwise - which is what a half that was never sent is.
    """


# The text of OrderNotSentRefusal. Fixed, and free of every word a caller
# files a reply by (UNKNOWN, DEFERRED, PARTIAL, 'reject', 'refus', 'timeout',
# 'timed out', 'connection', 'risk gate', 'margin', 'leverage'): what this
# attempt was is said by the trader's journal - REJECTED with no order - and
# by the reply's not_submitted, not by its wording.
ORDER_NOT_SENT = ('order not sent: the IB socket was not connected when the order was handed to it; '
                  'nothing left this process and its reservation was released')


def cancel_not_made_reason(order_id: int, order: Optional[Order], own_client_id: int) -> str:
    """Why ``cancel_order_id`` writes no cancel for ``order_id``, or '' when it
    writes one.

    ``order`` is what the book holds under that number (its newest entry), or
    None. A cancel is written for an order THIS API client placed and for no
    other: IB applies a cancel written on our connection to OUR order of that
    number, whoever's order the book shows under it.

    This is the decision itself, not a description beside it:
    ``cancel_order_id`` asks here whether to write the request, and the reply
    of ``TraderServiceApi.cancel_order`` carries the same words (BUG-234 - the
    reason used to exist only as an ERROR in the trader's log, and the caller
    read "Cancel failed: None").

    The words are free of everything a caller files a reply by (UNKNOWN,
    DEFERRED, PARTIAL, 'reject', 'refus', 'timeout', 'timed out',
    'connection', 'risk gate', 'margin', 'leverage').
    """
    if not order:
        return (f'order {order_id} was NOT cancelled: no order {order_id} is known to this trader '
                f'session; nothing was sent')
    placed_by = order.clientId
    if placed_by == own_client_id:
        return ''
    if not placed_by and not order.orderId:
        # A manual TWS order is reported with client id 0 and no API order number.
        return (f'order {order_id} was NOT cancelled: it was placed by hand in TWS, not by MMR '
                f'(API client {own_client_id}), and MMR never cancels an order it did not place; '
                f'nothing was sent')
    return (f'order {order_id} was NOT cancelled: it was placed by API client {placed_by}, not by MMR '
            f'(API client {own_client_id}), and MMR never cancels an order it did not place; nothing was '
            f'sent. The order book is keyed by the bare order number, so an MMR order numbered '
            f'{order_id} cannot be reached behind it')


def order_left_working_line(order: Order) -> str:
    """One order ``cancel-all`` leaves working because this API client did not
    place it, named the way the broker knows it (``order_identity``): another
    client's order by its number and that client, an order with no API order
    id - one placed by hand in TWS or the mobile app - by its permanent id.
    These lines are the ``warnings`` of ``Trader.cancel_all``'s success."""
    client_id, order_id = getattr(order, 'clientId', None), getattr(order, 'orderId', None)
    identity = order_identity(client_id, order_id, getattr(order, 'permId', None))
    if identity is None:
        return f'an order nothing identifies (order id {order_id}, client id {client_id})'
    if identity[0] == 'permId':
        return f'manual order permId {identity[1]}'
    return f'order {identity[1]} placed by API client {identity[0]}'


def cancel_not_tracked_reason(order_id: int) -> str:
    """The reply for a cancel that WAS written and that ib_async answered with
    no Trade: the current broker session does not track the order (one placed
    before a reconnect, say). Nothing here says the order is being cancelled,
    and nothing says that nothing was sent - a request was."""
    return (f'the cancel for order {order_id} was written to IB, but this trader session does not track '
            f'the order, so whether it is being cancelled is not known here; `mmr orders` shows what the '
            f'broker reports')


def cancel_not_connected_reason(order_id: int) -> str:
    """The text of the ``ConnectionError`` for a cancel that could not be
    written because trader_service has no IB socket (BUG-431, the words)."""
    return f'order {order_id} was NOT cancelled: trader_service is not connected to IB; nothing was sent'


def _client_reports_not_connected(ib: object) -> bool:
    """Does the ib_async client say, in so many words, that it is not
    connected? Whatever cannot be read is no proof: False."""
    try:
        return getattr(ib, 'client').isConnected() is False
    except Exception:
        return False


# What an operator does about an unconfirmed earlier send. Named in the
# DEFERRED reason so the log line that describes the stuck state also names
# the way out of it (the tooling is `mmr reservations`, wired to the
# list_order_reservations / settle_order_reservation RPCs).
_RESERVATION_TOOLING_HINT = (
    'inspect them with `mmr reservations`; once the broker confirms a send never '
    'reached IB, release it with `mmr reservations settle <intent_id> <client_id> '
    '<order_id> --reason "..." --attest` (refused while the broker has reported the identity '
    'on the current connection)')


#: What the answer for an exit says when the all-clients open-order re-read
#: made before it was deferred or cut down did not complete (owner decision
#: 12: "If the re-read fails, today's view is used and the reply says so").
#: It makes no statement about the outcome, so it carries none of the words a
#: reply is filed by (UNKNOWN, DEFERRED, PARTIAL, 'unknown', 'timeout', 'timed
#: out', 'connection', 'reject', 'refus', 'risk gate', 'margin', 'leverage').
OPEN_ORDER_REREAD_NOTE = 'the open-order re-read did not complete; orders that have ended may still be counted'


def _working_reduction_quantity(trade: Trade) -> float:
    # ib_async 3: an order's quantity is Decimal | None, and an OrderStatus
    # holds None for filled / remaining until TWS reports a status (2.x: 0.0).
    # A just-placed PendingSubmit order is exactly that case, and it must
    # still reserve its full quantity here — reading its None as unreadable
    # raised UNKNOWN for every reduction coordinated beside a fresh order.
    # The order's own quantity has no such default: unset is unreadable.
    try:
        total, filled, remaining = (num(trade.order.totalQuantity),
                                    reported(trade.orderStatus.filled),
                                    reported(trade.orderStatus.remaining))
    except (ValueError, TypeError) as ex:
        raise RuntimeError('UNKNOWN: competing reduction quantity is unreadable') from ex
    # Whether the three numbers can be believed, and how many shares they
    # still reserve, is reduction_capacity.working_quantity: pure, contracted,
    # symbolically checked and mutation-tested.
    return working_quantity(total, filled, remaining)


class TradeExecutioner():
    # Documented waits on the placement path, in seconds. A caller that bounds
    # a whole placement (the RPC wrapper) derives its deadline from these so
    # a legitimately slow-but-successful send is not reported as timed out.
    CANCEL_WAIT_TIMEOUT_S = 8.0   # own competing reduction confirmed terminal
    RECEIPT_TIMEOUT_S = 8.0       # broker submission receipt
    AUDIT_TIMEOUT_S = 5.0         # durable ORDER_SUBMITTED before the send
    # The all-clients open-order re-read an exit makes before it is deferred or
    # cut down behind an order this client did not place (owner decision 12).
    OPEN_ORDER_REREAD_TIMEOUT_S = 4.0

    @classmethod
    def placement_deadline_s(cls) -> float:
        """Upper bound for one placement through the chokepoint, plus slack."""
        return (cls.CANCEL_WAIT_TIMEOUT_S + cls.RECEIPT_TIMEOUT_S + cls.AUDIT_TIMEOUT_S
                + cls.OPEN_ORDER_REREAD_TIMEOUT_S + 2.0)

    def __init__(
        self,
    ):
        self.trader: 'Trader'
        self.connected: bool = False
        self.validator: OrderValidator = OrderValidator()

    def connect(self, trader: 'Trader'):
        self.trader = trader
        self.connected = True

    async def _log_event(self, event_type: EventType, contract: Contract, order: Order,
                   strategy_name: Optional[str] = None, is_exit: bool = False) -> None:
        if hasattr(self.trader, 'event_store'):
            # Stamp the real originator: the order's orderRef (approve derives
            # it from proposal.metadata['strategy']; the direct path stamps its
            # algo_name). That is exactly the source the risk gate's pseudo-
            # signal names, so the open-rate check counts the right bucket
            # instead of a dead 'manual'/'proposal' constant. order_owner is
            # the one statement of that name: this writer and both gate sites
            # (place_order below, Trader._place_expressive_order) call it.
            if strategy_name is None:
                strategy_name = order_owner(getattr(order, 'orderRef', ''))
            # Exit-class submissions (closes, protective stops, bracket legs)
            # are stamped so the rate limit — which counts only exposure-
            # increasing opens — can exclude them.
            metadata = {'exit_class': True} if is_exit else {}
            # Value the order for the audit trail. The `price` column cannot
            # carry this: it records order.lmtPrice, which for a MARKET or STOP
            # order is ib_async's UNSET_DOUBLE. Every market submission in the
            # live event store sits at 1.797e308. Harmless for the order-RATE
            # limit (it counts rows) and useless for anything summing VALUE,
            # which is what a cumulative notional cap has to do.
            #
            # Prices already to hand only: no snapshot is awaited here. This is
            # the placement chokepoint, and a network call on it would add
            # latency and a new failure mode to every order. A cached ticker is
            # a dict lookup. When nothing is usable we record that fact rather
            # than a zero that reads like a real valuation.
            # ib_async leaves an unused numeric field at UNSET_DOUBLE
            # (sys.float_info.max), so a MARKET order's lmtPrice and a STOP
            # order's lmtPrice both arrive as 1.797e308. Stripped here, where we
            # know the convention is ib_async's; order_notional refuses it too,
            # because the value is finite and positive and so defeats every
            # ordinary sanity guard.
            notional, notional_evaluable = order_notional(
                (_price_or_none(getattr(order, 'lmtPrice', None)),
                 _price_or_none(getattr(order, 'auxPrice', None)))
                + self._cached_prices(contract),
                float(order.totalQuantity or 0),
                self._multiplier(contract),
            )
            priced = notional_evaluable         # False: no price to value it on. True and not converted: no rate.
            converted = None
            if priced:
                converted = (self.trader.convert_notional(notional, getattr(contract, 'currency', '')) if is_exit
                             else value_of_an_opening(self.trader, notional, contract))
            notional_evaluable, notional = converted is not None, (converted if converted is not None else 0.0)
            metadata['account'] = self.trader.ib_account
            metadata['notional_currency'] = 'BASE'
            metadata['notional'] = notional
            metadata['notional_evaluable'] = notional_evaluable
            if event_type == EventType.ORDER_SUBMITTED:
                _, intent_id = split_order_reference(getattr(order, 'orderRef', ''))
                metadata['submission_identity'] = ':'.join([
                    'submission', self.trader.ib_account,
                    str(getattr(self.trader, 'trading_runtime_ib_client_id', 0)),
                    intent_id or uuid.uuid4().hex, str(order.orderId)])
                metadata['submission_phase'] = 'BEFORE_BROKER_SEND'
            if not notional_evaluable:
                logging.warning(
                    'could not value %s %s %s for the audit trail (%s) — recorded as not evaluable',
                    order.action, order.totalQuantity, contract.symbol, 'no limit, stop or cached price' if not priced
                    else 'no exchange rate from %s to the account currency' % (getattr(contract, 'currency', '') or '?'))
            event = TradingEvent(
                event_type=event_type,
                timestamp=dt.datetime.now(),
                strategy_name=strategy_name,
                conid=contract.conId or 0,
                symbol=contract.symbol or '',
                action=str(order.action),
                quantity=float(order.totalQuantity or 0),
                price=float(order.lmtPrice or 0),
                order_id=order.orderId or 0,
                metadata=metadata,
            )
            # Capture broker fields on their owner loop, then await the durable
            # write off-loop. The account order lock remains held, so the next
            # order cannot race ahead of the rate/turnover accounting.
            tracker = getattr(self.trader, 'order_tracker', None)
            record = getattr(tracker, 'record_submission', None)
            if event_type == EventType.ORDER_SUBMITTED and callable(record):
                await asyncio.to_thread(record, event, getattr(self, '_audit_timeout', self.AUDIT_TIMEOUT_S))
            else:
                await asyncio.to_thread(self.trader.event_store.append, event)

    @staticmethod
    def _multiplier(contract: Contract) -> float:
        """What a price of 1 makes one unit of the contract worth: the
        multiplier as the contract states it, over the price magnifier IB
        stated for it in this process (``price_units``: 100 for shares quoted
        in pence and for grain futures; not asked, it changes nothing).

        A BLANK multiplier is 1 for anything but a derivative, whose size is
        then not known (NaN). A STATED one counts only when it is a positive
        finite number: 0, a negative figure, an infinity, NaN and text that is
        not a number are NaN - "not known" - never the number they spell. A
        stock contract sent with multiplier '0' was valued at nothing
        (concentration ``skipped:zero-notional``) and an opening of half the
        account was placed under a 10% cap (BUG-27); as NaN the same opening
        is not evaluable and the gate refuses it. Only an opening is valued
        for a gate; an exit's audit row already recorded "not evaluable" for
        such a multiplier (``order_notional`` refuses it).
        """
        try:
            if not contract.multiplier:
                value = float('nan') if getattr(contract, 'secType', '') in {'OPT', 'FUT', 'FOP'} else 1.0
            else:
                value = float(contract.multiplier)
        except (TypeError, ValueError):
            return float('nan')
        if not (math.isfinite(value) and value > 0):
            return float('nan')
        return money_multiplier(value, price_unit_registry.stated_magnifier(getattr(contract, 'conId', None)))

    def _cached_prices(self, contract: Contract) -> tuple:
        """Live prices for ``contract`` from ib_async's ticker cache, best
        first. Never blocks and never raises — a valuation for the audit trail
        must not be able to fail a placement."""
        try:
            conid = int(getattr(contract, 'conId', 0) or 0)
            for ticker in self.trader.client.ib.tickers():
                tc = getattr(ticker, 'contract', None)
                if tc is None or int(getattr(tc, 'conId', 0) or 0) != conid:
                    continue
                return (getattr(ticker, 'last', None),
                        getattr(ticker, 'close', None),
                        getattr(ticker, 'ask', None),
                        getattr(ticker, 'bid', None))
        except Exception as ex:
            logging.debug('no cached price for %s: %s', getattr(contract, 'symbol', '?'), ex)
        return ()

    async def _coordinate_reduction(self, contract: Contract, order: Order,
                                   protective: bool = False) -> None:
        """Replace conflicting reductions only after cancellation is terminal.

        PendingCancel still owns its executable capacity. An uncertain cancel
        leaves the new reduction pending/unknown; it never submits a second
        independently executable close. Confirmed fills force a fresh clamp.
        """
        # An order this client did not place - a manual TWS or mobile order,
        # another API client's - counts only while IB's latest all-clients
        # open-order answer lists it (owner decision 12; Trader.ended_elsewhere).
        # IB sends this client no status for such an order, so the session's
        # record of one that has ended stays "working" for the life of the
        # connection (BUG-34). An order this client placed is never judged by
        # that answer, and an answer that is not the bool True is "not ended":
        # a trader that cannot say (a stand-in, an older one) counts every
        # order, as before.
        ended_elsewhere = getattr(self.trader, 'ended_elsewhere', None)
        own_client_id = getattr(self.trader, 'trading_runtime_ib_client_id', None)

        def counted(trade) -> bool:
            return not (callable(ended_elsewhere) and ended_elsewhere(trade) is True)

        def placed_elsewhere(trade) -> bool:
            # The orders ``ended_elsewhere`` can judge. A client id of this
            # trader that cannot be read tells nothing apart: every order is
            # then treated as it always was, and no re-read is made for it.
            return (isinstance(own_client_id, int) and not isinstance(own_client_id, bool)
                    and not placed_by(getattr(trade.order, 'clientId', None), trade.order.orderId, own_client_id))

        def ours(trade) -> bool:
            # An order this client placed: it has an API order id and carries
            # this trader's client id (owner decision 12: "identity by
            # client+order id or permId"). An order typed into TWS or the
            # mobile app has no API order id and is nobody's API order, this
            # client's included; an identity that cannot be read - the
            # order's, or this trader's own client id - is not shown to be
            # ours, and MMR cancels only what it can show it placed.
            return placed_by(getattr(trade.order, 'clientId', None), trade.order.orderId, own_client_id)

        def the_order_itself(trade) -> bool:
            # The one row a pass leaves out: the order being placed, when it
            # arrived with an id - this client's order of that number. The
            # filter used to be ``orderId != order.orderId``: while the new
            # order's id is still 0 that dropped every order that has no API
            # order id (a manual TWS / mobile order), and an exit was placed
            # in full beside it (BUG-10).
            return has_api_order_id(order.orderId) and trade.order.orderId == order.orderId and ours(trade)

        # The first read of a pass. Written once; made again when the pass
        # starts again after a re-read (below). One row per ORDER
        # (Trader.every_working_order): ``working_trades`` keys its rows
        # (clientId, orderId), so every order without an API order id was the
        # same row there and only the last one read was counted (BUG-10).
        competing = lambda: [t for t in self.trader.every_working_order(contract)  # noqa: E731
                             if t.order.action == order.action and not the_order_itself(t) and counted(t)]

        def unreadable(ex) -> RuntimeError:
            # Nothing has been sent, so this is a clean deferral, not an
            # UNKNOWN: the broker's working set is what decides whether this
            # close would be a second executable reduction of the same shares.
            return RuntimeError(
                f'DEFERRED: {order.action} {num(order.totalQuantity):g} not placed: '
                f'{str(ex).removeprefix("UNKNOWN: ")}; retry once the broker order book is readable')

        def capacity(trades):
            # Blocking OCA alternatives reserve their maximum, not their sum.
            # Type 3 lacks overfill protection and must remain additive.
            # That arithmetic is reduction_capacity.reserved_capacity: pure,
            # contracted, symbolically checked and mutation-tested. This reads
            # the three fields it needs off each trade, in the same order as
            # before (ocaType only for an order that names a group).
            return reserved_capacity([
                (_working_reduction_quantity(trade), trade.order.ocaGroup,
                 trade.order.ocaType if trade.order.ocaGroup else 0)
                for trade in trades])

        # What a reading (below) found beside the position: the shares held
        # ONLY because the record of their automatic release could not be
        # written (see _held_for_want_of_a_record; none everywhere else, and
        # then nothing below differs from what it was), how many of them the
        # evaluation counted, and what the order has to fit beside. They
        # belong to the reading: a pass that starts again reads them again.
        unrecorded: list = []
        held_back = 0.0
        reserved = 0.0

        def position_it_does_not_fit(working, unobserved) -> Optional[float]:
            """The signed position when the order does NOT fit beside what is
            working and unconfirmed on this reading; None when nothing
            competes or it fits - the order then goes out as requested."""
            nonlocal unrecorded, held_back, reserved
            if not working and not unobserved:
                return None
            unrecorded = self._held_for_want_of_a_record()
            # Never more than the evaluation itself counted (claims that share
            # one physical order are counted once there).
            held_back = min(sum(item['quantity'] for item in unrecorded), unobserved)
            held = self.trader._signed_position(int(contract.conId or 0))
            if held is None or not math.isfinite(held):
                if unrecorded and not working and unobserved - held_back <= 0:
                    # With those shares released this order went out without the
                    # position being read. It cannot be shown to fit beside them.
                    raise RuntimeError(self._waits_whole(order, unrecorded, 'the position cannot be read'))
                raise RuntimeError('UNKNOWN: cannot coordinate reductions without broker inventory')
            reserved = capacity(working) + unobserved
            if order.ocaGroup and order.ocaType in (1, 2):
                matching = [t for t in working if t.order.ocaGroup == order.ocaGroup
                            and t.order.ocaType == order.ocaType]
                if matching:
                    reserved -= min(num(order.totalQuantity), capacity(matching))
            if reserved + num(order.totalQuantity) <= abs(held):
                return None
            return held

        try:
            unobserved = await self.trader.unobserved_reduction_quantity(contract, order.action)
            working = competing()
        except WorkingOrdersUnreadableError as ex:
            raise unreadable(ex) from ex
        held = position_it_does_not_fit(working, unobserved)
        if held is None:
            return
        # The exit does not fit. Before it is deferred or cut down behind an
        # order this client did not place - and before anything is cancelled -
        # every client's open orders are read once more (owner decision 12:
        # "after a fresh re-read of every client's open orders ... so an order
        # that has ended stops holding shares"). IB sends this client no
        # status for such an order; a later all-clients answer that no longer
        # lists it is the only evidence that it ended. No read is made in any
        # other pass: nothing placed elsewhere competes, or the exit fits.
        #
        # A read that fails, does not complete in its bound or is not recorded
        # retires nothing - the view of what has ended is the one there was,
        # and the answer says so ("If the re-read fails, today's view is used
        # and the reply says so").
        #
        # Whatever the read answered, NOTHING read before it is believed after
        # it. The wait can last the whole bound, under the order lock, and
        # the book moves meanwhile: our own stop fills in part, the position
        # shrinks, and ib_async files every order an answer lists whether or
        # not that answer was recorded. So the competing orders, their
        # remaining quantities and the position are read again here, and
        # whether the exit fits, is deferred, or may displace this owner's own
        # working exits is decided on THAT reading. Decided on the one from
        # before the wait, our working stop was cancelled for an exit that
        # then had nothing left to send (review of D37, 2026-12-15: 100 held,
        # our stop 60, client 9's SELL 90; the stop filled 20 while the read
        # was out - stop cancelled, nothing sent, 80 held with no order of
        # ours left; and, on a connection that no longer records answers,
        # client 9's SELL 60 placed since: the same).
        #
        # When the set of competing orders changed, the pass starts again
        # from its first read, once: the unconfirmed sends are asked for
        # again as well. When the same orders compete, that first question is
        # not repeated: its answer is the one in hand.
        reread_note = ''
        if any(placed_elsewhere(trade) for trade in working):
            if not await self._reread_other_clients_orders():
                reread_note = f'; {OPEN_ORDER_REREAD_NOTE}'
            try:
                if [id(trade) for trade in competing()] != [id(trade) for trade in working]:
                    unobserved = await self.trader.unobserved_reduction_quantity(contract, order.action)
                working = competing()
            except WorkingOrdersUnreadableError as ex:
                raise unreadable(ex) from ex
            held = position_it_does_not_fit(working, unobserved)
            if held is None:
                return

        def displaced_on(working, unobserved, held) -> list:
            """The caller's own working reductions this order displaces on ONE
            reading (the competing orders, the unconfirmed sends, the signed
            position it does not fit in) - the orders about to be cancelled
            for it; [] when there are none. Raises every refusal the pass
            makes before a cancel: the wait behind shares held for want of
            their release record, the deferral behind orders owned elsewhere,
            and the side of the position. Written once and asked twice when a
            wait lies between the reading and the first cancel (below)."""
            # Only the caller's own working reductions may be displaced, whatever
            # the exit reason. Cancelling another owner's order (typically a
            # strategy's disaster stop under a manual close) and then refusing
            # this exit — cancel unconfirmed, inventory unreadable, an unconfirmed
            # earlier send still reserving capacity — left the position naked.
            # Nothing has been sent at this point, so a shortfall against orders
            # owned elsewhere is a clean DEFERRED refusal, never an UNKNOWN.
            #
            # The caller's OWN: its owner class AND placed by this client. Every
            # other order - another owner's, another API client's under whatever
            # name, one typed into TWS or the mobile app - is owned elsewhere: it
            # holds its shares and is never cancelled here (owner decision 12:
            # "They hold their shares: never cancelled by MMR; an MMR exit
            # deferred or cut down around them"). Picked by owner class alone, a
            # cancel was written for another client's order; the request carries
            # the bare order number under OUR client id, so with a collision it
            # landed on this client's order of that number (BUG-11).
            owner = self._owner_class(order.orderRef)
            own = [t for t in working if self._owner_class(t.order.orderRef) == owner and ours(t)]
            foreign = [t for t in working if not (self._owner_class(t.order.orderRef) == owner and ours(t))]
            untouchable = capacity(foreign) + unobserved
            if unrecorded:
                # Owner's answer of 2026-12-15 ("wait whole, cancel nothing"): an
                # exit that meets shares held for want of their release record
                # goes out only as it would with them released - the same
                # displacement of its owner's own reductions, its full size - and
                # only when that leaves those shares untouched. Otherwise it waits
                # at full size: it is not cut down, and nothing is cancelled for
                # it. Decided here, before any cancel.
                requested = num(order.totalQuantity)
                displaces_anyway = reserved - held_back + requested > abs(held)
                if not displaces_anyway or abs(held) - untouchable < requested:
                    # The words only: "reserved by other orders" may count an
                    # order this client did not place, and when the re-read
                    # made for it above did not complete this answer says so,
                    # as the two DEFERRED answers below do (owner decision 12:
                    # "the reply says so"). ``reread_note`` is '' in every
                    # pass whose re-read completed or was not made.
                    raise RuntimeError(self._waits_whole(
                        order, unrecorded, f'{abs(held):g} held, {reserved - held_back:g} reserved by other orders')
                        + reread_note)
            if abs(held) - untouchable <= 0:
                waiting = self._own_unacknowledged(own, unobserved) if not foreign and unobserved else []
                if waiting:
                    # Words only (decision 158, BUG-209); the sums above are not
                    # touched. Every share is held by sends that are this
                    # owner's OWN working orders, counted a second time until
                    # IB's first status for them arrives. The deferral used to
                    # read "owned elsewhere []" and point at `mmr reservations
                    # settle` for a reservation that is simply waiting for its
                    # acknowledgement.
                    named = ', '.join(
                        f'{item["order_id"]} ({item["quantity"]:g}, intent {item["intent_id"]})' for item in waiting)
                    raise RuntimeError(
                        f'DEFERRED: {order.action} {num(order.totalQuantity):g} not placed: all {abs(held):g} held '
                        f"are reserved by this owner's own working order(s) [{named}], which IB has not "
                        f'acknowledged yet ({unobserved:g} by unconfirmed earlier sends: these orders, counted until '
                        "IB's first status for them); nothing has to be released for them - repeat the request "
                        f'once IB has acknowledged them (`mmr reservations` lists them while they wait){reread_note}')
                competing_orders = ', '.join(self._names_competing_order(t, own_client_id) for t in foreign)
                # Said when any of them is not this client's: the caller cannot
                # make room by asking MMR again, under whatever owner name.
                elsewhere = ('; MMR never cancels an order it did not place: cancel it where it was placed'
                             if any(not ours(t) for t in foreign) else '')
                claims = f' and {unobserved:g} by unconfirmed earlier sends' if unobserved else ''
                if unobserved:
                    # Name the reservations and the way out. Without this the
                    # operator sees a deferral that cites no order they can find
                    # on the broker and no command that would release it.
                    claims += self._unobserved_reservation_hint()
                raise RuntimeError(
                    f'DEFERRED: {order.action} {num(order.totalQuantity):g} not placed: all {abs(held):g} held '
                    f'are reserved by working reductions owned elsewhere [{competing_orders}]{claims}; '
                    f'that owner must retire them (or cancel them explicitly) before this close'
                    f'{elsewhere}{reread_note}')
            # Owner decision 4: "no exit cancelled before every refusal
            # knowable in advance has passed". The side of the position: the
            # recount after the cancel refuses an order on the side this
            # position does not reduce; the position of this reading already
            # says it, so the same refusal is made here, in the same words,
            # and only when there is a cancel to make. Not earlier: an order
            # on that side that FITS beside what is reserved has returned
            # already and is sent as requested, as it always was (owner
            # decision 3).
            if own and not ((order.action == 'SELL' and held > 0) or (order.action == 'BUY' and held < 0)):
                raise RuntimeError('UNKNOWN: reduction already filled or reserved; reconcile intent')
            # A target waits beside the stop of its own group (`protect --stop
            # --take-profit`). It is no exit that has to go out now, and that
            # stop is what protects the position: it is not cancelled to make
            # room for the target. Any other order of a group displaces as before.
            its_stops = [t for t in own if order.orderType == 'LMT' and order.ocaGroup and t.order.ocaGroup == order.ocaGroup
                         and str(t.order.orderType).startswith(('STP', 'TRAIL'))]
            if its_stops:
                raise RuntimeError(
                    f'DEFERRED: {order.action} {num(order.totalQuantity):g} not placed: it does not fit beside what else is working, '
                    f'and the stop it belongs to ({", ".join(str(t.order.orderId) for t in its_stops)}) is not cancelled for it{reread_note}')
            return own

        own = displaced_on(working, unobserved, held)
        if own:
            # Owner decision 4, the other refusals knowable in advance. The
            # caller's own working orders are about to be cancelled for this
            # order, and what its reservation refuses without writing
            # anything - no order id to be had, a foreign broker reference,
            # an owner label that cannot carry the request's id
            # (Trader.prepare_broker_order) - used to be met only after that:
            # the exits were gone and the order that replaced them was never
            # sent (BUG-05, BUG-30). It is asked here, before the first
            # cancel, and only in a pass that has a cancel to make. It raises
            # what the reservation raised, and the reservation asks it again
            # when the order gets there.
            # getattr: stand-in traders of older tests have no such method;
            # the Trader always does.
            prepare = getattr(self.trader, 'prepare_broker_order', None)
            prepared = prepare(order, is_exit=True, contract=contract) if callable(prepare) else None
            if inspect.isawaitable(prepared):
                await prepared
                # That question can WAIT: the first order numbered on an IB
                # connection - after every reconnect and gateway restart -
                # reads the journal's highest order id in a thread, and so
                # does every order while that read fails. As after the
                # re-read above, NOTHING read before a wait is believed
                # after it: the competing orders, their remaining quantities
                # and the position are read again here, and whether this
                # order fits, is deferred, or displaces its owner's own
                # working orders is decided on THAT reading - with the
                # unconfirmed sends asked for again when the set of competing
                # orders changed, and the answer in hand when it did not.
                # Nothing below this reading is awaited before the first
                # cancel. Decided on the reading from before the wait, a stop
                # that traded during it was cancelled for an exit that then
                # had nothing left to send (review of D35, 2026-12-15: 100
                # held, our stop 60, a manual TWS SELL 90; the stop sold 20
                # while the journal was read - its remaining 40 cancelled,
                # nothing sent, 80 held with no order of ours left). When the
                # question did not wait, this reading is the one from before
                # it, made again in the same turn of the event loop.
                try:
                    if [id(trade) for trade in competing()] != [id(trade) for trade in working]:
                        unobserved = await self.trader.unobserved_reduction_quantity(contract, order.action)
                    working = competing()
                except WorkingOrdersUnreadableError as ex:
                    raise unreadable(ex) from ex
                held = position_it_does_not_fit(working, unobserved)
                if held is None:
                    return
                own = displaced_on(working, unobserved, held)
        for trade in own:
            # Whether a cancel for this order was ALREADY outstanding - read
            # before the request below, which makes it so for every order.
            # A word for the reply of a put-back, and nothing else: the
            # order is cancelled, waited for and recorded as it always was.
            asked_before = cancel_outstanding(trade)
            self.trader.client.ib.cancelOrder(trade.order)
            deadline = time.monotonic() + getattr(self, '_cancel_wait_timeout', self.CANCEL_WAIT_TIMEOUT_S)
            while trade.orderStatus.status not in {'Cancelled', 'ApiCancelled', 'Filled', 'Inactive'}:
                if time.monotonic() >= deadline:
                    # The cancel stays requested. Leave the order on record
                    # for the placement that asked, so that its failure can
                    # name it (BUG-207). The words of the refusal are the
                    # ones it is filed by and do not change.
                    self._record_unconfirmed_cancel(trade)
                    raise RuntimeError('UNKNOWN: competing reduction cancellation not confirmed')
                await asyncio.sleep(0.05)
            if trade.orderStatus.status != 'Filled':
                # Remember what protection we displaced, so a replacement the
                # broker then rejects can put it back (see pop_displaced).
                entry = (trade.contract, trade.order, reported(trade.orderStatus.remaining))
                if other_clients_id(trade.order, getattr(self.trader, 'trading_runtime_ib_client_id', None)) is not None:
                    # Picked by owner name, placed by another API client: the
                    # cancel request above cannot reach it, and it is not
                    # protection of ours. Recorded as what it is, so that it
                    # is never put back as a copy under our name and never
                    # reported as cancelled (BUG-217). A client id that
                    # cannot be read keeps the rule there was.
                    entry = CancelRequestForAnotherClientsOrder(entry)
                # The same entry and, for an exit of this client's, the fact
                # that its cancellation had been asked for before this order
                # displaced it: a put-back that restores it says so (the
                # owner's answer B of 2026-12-16).
                self.__dict__.setdefault('_displaced', []).append(noting_a_cancel_asked_before(entry, asked_before))
        # Own reductions have been cancelled above, so from here an unreadable
        # broker view is UNKNOWN (the book has been touched), not DEFERRED.
        unobserved = await self.trader.unobserved_reduction_quantity(contract, order.action)
        # The wait for shares held for want of their release record was
        # decided above, before any cancel, and "cancel nothing" cannot be
        # had any more: the caller's own reductions may be gone for this
        # order. From here it is sized as it was before that rule existed -
        # such shares are left out of the sum it is cut to, exactly as an
        # evaluation that released them left them out. The claim itself is
        # not released by this: it reserves on every later evaluation. Cut
        # to what such shares leave, a close of 100 went out as 60 and a
        # stop over 100 as a stop over 60 after the stop of 60 had been
        # cancelled (a claim that passed its grace during the cancel), and a
        # close of 50 as 40 (20 of the displaced stop filled meanwhile).
        left_out = unobserved
        unobserved = self._beside_unrecorded(unobserved)
        left_out -= unobserved
        held = self.trader._signed_position(int(contract.conId or 0))
        if held is None or not math.isfinite(held):
            raise RuntimeError('UNKNOWN: broker inventory unreadable after cancellation')
        holding = [t for t in self.trader.every_working_order(contract)
                   if t.order.action == order.action and counted(t)]
        remaining = unobserved + capacity(holding)
        available = max(0.0, abs(held) - remaining)
        correct_direction = (order.action == 'SELL' and held > 0) or (order.action == 'BUY' and held < 0)
        if not correct_direction or available <= 0:
            raise RuntimeError('UNKNOWN: reduction already filled or reserved; reconcile intent')
        requested = num(order.totalQuantity)
        if available < requested:
            # The cut itself is the rule there was. What is new is that it is
            # put on record for the placement that made it, naming the orders
            # that hold the difference, so that the reply can say so: the
            # exit used to be answered as a plain success, with this line -
            # two numbers and no order - as its only trace (BUG-206). The
            # line itself is left as it is: its exact words are held by
            # landed tests of two later units (the re-read's note at its end;
            # the cut beside an order typed into TWS).
            self._record_cut(contract, order, requested, available, held, remaining, holding, unobserved)
            logging.warning(
                'reduction %s %g clamped to %g: %g reserved by other working reductions or unconfirmed sends%s',
                order.action, requested, available, remaining, reread_note)
        if left_out > 0 and min(requested, available) > available - left_out:
            # Said where it made a difference: cut to what those shares
            # leave, this order would have gone out smaller, or not at all.
            logging.warning(
                'reduction %s %g is not cut down for the %g reserved by earlier send(s) the broker never '
                'reported whose release has no record yet (%s): whether it waits for them was decided before '
                "its owner's working reductions were cancelled for it. They stay reserved for every later order",
                order.action, min(requested, available), left_out,
                ', '.join(f'{item["intent_id"]}/{item["client_id"]}/{item["order_id"]}'
                          for item in self._held_for_want_of_a_record()))
        # Through the Order's own coercion: a float assigned to the attribute
        # directly would be sent as str(float).
        set_order_number(order, 'totalQuantity', min(requested, available))

    @staticmethod
    def _names_competing_order(trade: Trade, own_client_id) -> str:
        """How a DEFERRED answer names a working order that holds the shares.

        An order with an API order id is named as it always was,
        ``<orderId> (owner <name>)`` - the executor finds the number by that
        form - followed by `` placed by API client <n>`` when another API
        client placed it. An order with none (typed into TWS or the mobile
        app) has no number to name: it is known by IB's permanent id, in a
        form that pattern does not match, so that a permId is never taken
        for an order number.
        """
        order = trade.order
        name = split_order_reference(order.orderRef)[0] or 'operator'
        if not has_api_order_id(order.orderId):
            return f'manual order (permId {getattr(order, "permId", 0)}; owner {name})'
        client_id = getattr(order, 'clientId', None)
        another = (isinstance(own_client_id, int) and not isinstance(own_client_id, bool)
                   and isinstance(client_id, int) and not isinstance(client_id, bool)
                   and client_id != own_client_id)
        return f'{order.orderId} (owner {name})' + (f' placed by API client {client_id}' if another else '')

    async def _reread_other_clients_orders(self) -> bool:
        """One all-clients open-order read, bounded here by
        ``OPEN_ORDER_REREAD_TIMEOUT_S``: True when a complete answer was
        taken (the trader's view of the orders this client did not place is
        that answer), False when the read failed, did not complete in its
        bound, was not recorded as an all-clients answer, or cannot be made
        (a trader without the reader). Never raises for a read that failed:
        the pass that asked goes on with the view it had."""
        reread = getattr(self.trader, 'reread_all_open_orders', None)
        if not callable(reread):
            return False
        before = getattr(self.trader, '_all_clients_view', None)
        try:
            await asyncio.wait_for(reread(self.OPEN_ORDER_REREAD_TIMEOUT_S), timeout=self.OPEN_ORDER_REREAD_TIMEOUT_S)
        except Exception as ex:
            logging.warning(
                'the all-clients open-order re-read made before an exit is deferred or cut down did not '
                'complete (%s: %s); the exit is judged on the view there was', type(ex).__name__, ex)
            return False
        after = getattr(self.trader, '_all_clients_view', None)
        return after is not None and after is not before

    def _record_cut(self, contract: Contract, order: Order, requested: float, sent: float,
                    held: float, reserved: float, holding: list, unobserved: float) -> Optional[dict]:
        """Put on record that this placement's exit goes out SMALLER than it
        was asked for: the size asked, the size sent, and what holds the
        difference - every working order on that side (number, type, size,
        owner, and the placing API client when it is not this one) and the
        earlier sends IB has not confirmed.

        The record is plain values only (it crosses the wire on the reply)
        and carries its own sentence (``line``). It is kept like the record
        of cancelled exits: for the placement that made it, which reads it
        (``pop_cuts``) before it releases the order lock.

        REPORT ONLY, and it never raises: the order is cut and sent exactly
        as it was whatever happens here. Returns the record, or None when it
        could not be made (said at ERROR; the reply then names no cut)."""
        try:
            own_client_id = getattr(self.trader, 'trading_runtime_ib_client_id', None)
            held_by = [{
                'order_id': trade.order.orderId,
                'order_type': str(trade.order.orderType),
                'owner': split_order_reference(trade.order.orderRef)[0] or 'operator',
                'client_id': other_clients_id(trade.order, own_client_id),
                'quantity': float(_working_reduction_quantity(trade)),
            } for trade in holding]
            sends = []
            detail = getattr(self.trader, '_unobserved_reservation_detail', None)
            if unobserved and isinstance(detail, list):
                sends = [{'intent_id': str(item.get('intent_id')), 'client_id': item.get('client_id'),
                          'order_id': item.get('order_id'), 'quantity': float(item.get('quantity') or 0)}
                         for item in detail if isinstance(item, dict)]
            cut = {
                'symbol': str(getattr(contract, 'symbol', '?')),
                'con_id': int(getattr(contract, 'conId', 0) or 0),
                'action': str(order.action),
                'order_type': str(order.orderType),
                'quantity': float(requested),
                'quantity_sent': float(sent),
                'held': abs(float(held)),
                'reserved': float(reserved),
                'held_by': held_by,
                'unconfirmed': float(unobserved or 0),
                'unconfirmed_sends': sends,
            }
            cut['line'] = cut_line(cut)
            self.__dict__.setdefault('_cuts', []).append(cut)
            return cut
        except Exception as ex:
            logging.error('could not record that %s %s goes out for less than was asked (the order is sent as '
                          'cut all the same): %s', getattr(order, 'action', '?'), getattr(contract, 'symbol', '?'), ex)
            return None

    def pop_cuts(self) -> list:
        """The exits of the current serialized placement that went out SMALLER
        than asked (``_record_cut``), and clears the record.

        Kept like the record of cancelled exits (``pop_displaced``): the
        placement that produced it reads it before it releases the order
        lock, and a record nobody read is thrown away when the next workflow
        takes the lock (``Trader._discard_unread_cuts``), so that no later
        request is ever told about another request's cut. A record is made
        when the order is cut, BEFORE it is sent: only a reply that placed
        the order may report it.
        """
        cuts = self.__dict__.get('_cuts', [])
        self._cuts = []
        return cuts

    def _record_unconfirmed_cancel(self, trade: Trade) -> None:
        """Put the order whose cancel was requested and not confirmed on the
        displaced record, as a ``CancelNotConfirmed`` entry. Never raises:
        the record is extra information for a failure, and the refusal that
        follows this call must be raised whatever happens here."""
        try:
            try:
                quantity = reported(trade.orderStatus.remaining)
            except (TypeError, ValueError):
                quantity = 0.0
            if not (math.isfinite(quantity) and quantity > 0):
                # No status yet (None reads 0), or one that cannot be
                # believed: name the order by the size it was placed with.
                quantity = num(trade.order.totalQuantity, 0.0)
            self.__dict__.setdefault('_displaced', []).append(
                CancelNotConfirmed((trade.contract, trade.order, quantity)))
        except Exception as ex:
            logging.error('could not record the order whose cancel was not confirmed (order %s): %s',
                          getattr(getattr(trade, 'order', None), 'orderId', '?'), ex)

    def pop_displaced(self) -> list:
        """Orders cancelled by reduction coordination for the current
        serialized placement - over every pass it made through the chokepoint
        (a position-crossing order is two; a restore one per re-placed order).

        Returns ``[(contract, order, remaining_qty), ...]`` and clears the
        record. An entry that is NOT an exit this client cancelled has a type
        of its own and unpacks the same way: ``CancelNotConfirmed`` (a cancel
        requested, its end not seen) and ``CancelRequestForAnotherClientsOrder``
        (another API client's order); ``split_displaced`` tells the three
        apart, and only the plain ones may be put back or called cancelled.
        Orders are serialized (``Trader.serialized_orders``) and the
        placement that produced the record reads it before it releases that
        lock, so what is returned belongs to the placement the caller is
        making. Nothing else clears the record: one that is left unread is
        discarded, loudly, at the start of the next workflow.
        """
        displaced = self.__dict__.get('_displaced', [])
        self._displaced = []
        return displaced

    def displaced_so_far(self) -> list:
        """A COPY of the record ``pop_displaced`` would hand over now. The
        record itself stays exactly as it is - nothing is cleared, and the
        placement that produced it still reads it (``pop_displaced``) before
        it releases the order lock.

        For the one caller that has to know whether its placement cancelled
        anything BEFORE it decides to wait: the direct door waits for the
        broker's verdict only on an order that cancelled one of the caller's
        exits (``Trader._rejected_after_displacing``, owner decision 4)."""
        return list(self.__dict__.get('_displaced', []))

    def _held_for_want_of_a_record(self) -> list:
        """The claims of the last unobserved-capacity evaluation that reserve
        ONLY because the record of their automatic release could not be
        written (``release_unrecorded`` in the trader's detail: a send the
        broker never reported, past its grace, whose audit row the order
        journal did not take). [] when there are none, and for a trader that
        keeps no such detail (a stand-in): the coordination is then what it
        always was."""
        try:
            detail = getattr(self.trader, '_unobserved_reservation_detail', None)
            if not isinstance(detail, list):
                return []
            marked = [item for item in detail if isinstance(item, dict)
                      and isinstance(item.get('release_unrecorded'), str) and item['release_unrecorded']
                      and isinstance(item.get('quantity'), float)
                      and math.isfinite(item['quantity']) and item['quantity'] > 0]
            return marked
        except Exception:
            return []

    def _beside_unrecorded(self, unobserved: float) -> float:
        """``unobserved`` - what the last unobserved-capacity evaluation
        answered - without the claims that reserve only because the record of
        their automatic release could not be written: the trader's own sum
        from before it counted them in (so it is the figure an evaluation
        that released them returns, not a subtraction). ``unobserved`` itself
        when there are none, and when that figure cannot be read as a number
        between 0 and ``unobserved``. For the sizing AFTER the caller's own
        reductions were cancelled only: before any cancel such shares make an
        order that does not fit beside them wait whole."""
        if not self._held_for_want_of_a_record():
            return unobserved
        beside = getattr(self.trader, '_unobserved_beside_unrecorded', None)
        if not isinstance(beside, float) or not math.isfinite(beside) or not 0 <= beside <= unobserved:
            return unobserved
        return beside

    @staticmethod
    def _waits_whole(order: Order, unrecorded: list, why: str) -> str:
        """The DEFERRED reason of an exit that meets shares held for want of
        their release record: the claims, why each has no record, that the
        order was neither cut down nor made room for, and the two ways out."""
        named = ', '.join(
            f'{item["intent_id"]}/{item["client_id"]}/{item["order_id"]} ({item["quantity"]:g}; '
            f'{item["release_unrecorded"]})' for item in unrecorded)
        total = sum(item['quantity'] for item in unrecorded)
        return (
            f'DEFERRED: {order.action} {num(order.totalQuantity):g} not placed: {total:g} are reserved by '
            f'earlier send(s) the broker never reported [{named}]. Only their absence would release them, that '
            'release needs its audit record, and the order journal did not take it (the reason after each '
            f'quantity). This order does not fit beside them ({why}), so it waits at its full size: it was not '
            'cut down and no working order was cancelled for it. It goes out when the journal can record the '
            'release - repeat the request - or release them now with `mmr reservations settle <intent_id> '
            '<client_id> <order_id> --reason "..." --attest`')

    def _own_unacknowledged(self, own: list, unobserved: float) -> list:
        """The unconfirmed sends behind the last unobserved-capacity
        evaluation, when EVERY one of them is a working order of the caller's
        own (same owner class, placed by this client) that IB has not
        acknowledged yet, and together they account for ``unobserved``;
        otherwise []. Used for the words of a deferral only: it decides no
        order. Reads nothing it cannot read (a stub trader without the
        detail, or without a client id, gets [] and the words there were)."""
        try:
            detail = getattr(self.trader, '_unobserved_reservation_detail', None)
            own_id = getattr(self.trader, 'trading_runtime_ib_client_id', None)
            if not isinstance(detail, list) or not detail or isinstance(own_id, bool) or not isinstance(own_id, int):
                return []
            ids = {trade.order.orderId for trade in own if getattr(trade.order, 'clientId', None) == own_id}
            for item in detail:
                if (not isinstance(item, dict) or item.get('client_id') != own_id
                        or item.get('order_id') not in ids):
                    return []
            if abs(sum(float(item['quantity']) for item in detail) - float(unobserved)) > 1e-9:
                return []
            return list(detail)
        except Exception:
            return []

    def _unobserved_reservation_hint(self) -> str:
        """The identities behind the last unobserved-capacity evaluation, plus
        the operator tooling that releases them. Formats nothing it cannot
        read (a stub trader without the detail attribute gets the bare hint)."""
        detail = getattr(self.trader, '_unobserved_reservation_detail', None)
        identities = ''
        if isinstance(detail, list) and detail:
            identities = ' ' + ', '.join(
                f'{item["intent_id"]}/{item["client_id"]}/{item["order_id"]} ({item["quantity"]:g}'
                # A claim held by a journal row the broker has not reported on
                # this connection: the operator's release applies to it.
                f'{", known from the journal only" if item.get("journal_only") is True else ""})'
                for item in detail if isinstance(item, dict)) + ';'
        return f' (unconfirmed sends:{identities} {_RESERVATION_TOOLING_HINT})'

    # Manual paths stamp different algo names (``global`` for mmr buy/sell,
    # ``proposal`` for approve); they are all the operator and may displace
    # one another's working orders. A strategy name is its own class.
    _OPERATOR_OWNERS = frozenset({'', 'global', 'proposal', 'manual'})

    @classmethod
    def _owner_class(cls, order_ref) -> str:
        owner = split_order_reference(order_ref)[0]
        return 'operator' if owner in cls._OPERATOR_OWNERS else owner

    async def subscribe_place_order_direct(
        self,
        approved: ApprovedOrder,
    ) -> Observable[Trade]:
        # The single IB placement chokepoint. It accepts ONLY an ApprovedOrder
        # capability token — a code path that never reached the gate cannot
        # construct this argument (the token is mint-only; see approved_order).
        # Account-pinning below is unchanged.
        contract = approved.contract
        order = approved.order
        is_exit = approved.is_exit

        # Structural sanity, applied to EVERY order including exits.
        #
        # This check already existed (OrderValidator), but only on the
        # ExecutorCondition.SANITY_CHECK path — i.e. only on `mmr buy`/`mmr sell`,
        # the path with a human watching. Everything automated (approve, the
        # AutoExecutor, every bracket leg, the protective stop) arrives here
        # instead and was never structurally checked: place_expressive_order
        # takes `quantity: float` straight from the client, and
        # ExecutionSpec.validate() rejects a missing limit price but not a zero
        # one. Enforcing it at the chokepoint covers every path by construction.
        #
        # It applies to exits despite "an exit is never refused" because a
        # malformed order is not a working exit — a SELL of NaN shares reduces
        # nothing. IB would reject it from the far side of the wire; refusing it
        # here names the reason instead.
        # Routing: an IB portfolio/position contract carries primaryExchange
        # but a BLANK exchange. Sent as-is, IB rejects it (321 "Missing order
        # exchange") AFTER the receipt — and for an exit, after any competing
        # protective order was already cancelled to make room (2026-11-05:
        # `mmr protect` left a position naked this way). Route such stock /
        # option contracts SMART; refuse anything else unroutable here, before
        # coordination can touch the book.
        if not str(getattr(contract, 'exchange', '') or '').strip():
            primary = str(getattr(contract, 'primaryExchange', '') or '').strip().upper()
            if getattr(contract, 'secType', '') in ('STK', 'OPT') and primary:
                # US listings route SMART. Elsewhere SMART is a per-listing
                # capability (some SEHK names reject it), but the primary
                # listing exchange is always a valid direct route. One rule,
                # shared with Trader.routable_contract (decision 77).
                route = blank_exchange_route(primary, getattr(contract, 'currency', ''))
                logging.info('routing %s (conId %s) via %s: contract had no exchange (primaryExchange %s)',
                             getattr(contract, 'symbol', '?'), getattr(contract, 'conId', '?'),
                             route, primary)
                contract.exchange = route
            else:
                return rx.throw(ValueError(
                    f'placement refused: contract {getattr(contract, "symbol", "?")} '
                    f'(conId {getattr(contract, "conId", "?")}, {getattr(contract, "secType", "?")}) '
                    f'has no routing exchange — resolve it with --exchange'))

        elif is_inventory_listing_route(contract):
            # The other inventory shape: a US stock with its listing exchange
            # in `exchange` and no primaryExchange (every position contract,
            # and every portfolio contract under ib_async 3). IB would accept
            # it and route the order to that exchange directly. Every entry
            # point normalises this already; the chokepoint does it too so no
            # path can send a stock order around SMART by handing over a
            # broker record.
            listing = str(contract.exchange).strip()
            logging.info('routing %s (conId %s) via SMART: contract named its listing exchange %s '
                         'as the route (a broker inventory record or a home-listing universe row)',
                         getattr(contract, 'symbol', '?'), getattr(contract, 'conId', '?'), listing)
            contract.primaryExchange = listing
            contract.exchange = 'SMART'

        # An order with no time in force is REJECTED by TWS over the protobuf
        # protocol (10052); ib_async 2 sent the empty field and TWS applied
        # the account preset. Every construction site states one; this is the
        # chokepoint's guarantee that no path can send an order without it.
        if ensure_tif(order):
            logging.warning('order %s %s %s reached the chokepoint with no time in force; using %s',
                            getattr(order, 'orderType', '?'), getattr(order, 'action', '?'),
                            getattr(contract, 'symbol', '?'), DEFAULT_TIF)

        structural_reason = rejection_for_order(order)
        if structural_reason is not None:
            logging.error(
                'placement refused: structurally malformed order (%s) — %r',
                structural_reason, approved)
            return rx.throw(ValueError(
                f'placement refused: structurally malformed order — {structural_reason}'))

        # Spend-time authorization check. The token's TYPE only proves someone
        # called mint(); mint deliberately does not validate (a human-owned
        # invariant pins that a token may be constructed with an empty record).
        # So the evidence is demanded HERE, where the token is spent and where
        # it actually matters — which also covers every future mint site
        # automatically, including ones nobody remembered to audit.
        #
        # An exposure-INCREASING order must carry the tri-state gate record that
        # approved it: non-empty, with no check left in the 'fail' state. Exits
        # are exempt by design — they are never gate-refusable, so they
        # legitimately arrive with an empty record.
        # An exit exemption must say WHICH rule justifies it. The claim cannot be
        # verified wholesale — PROTECTIVE_CHILD legs are exit-class by
        # construction and their position does not exist yet — but the
        # POSITION_CLASSIFIED category is checkable, so it is checked.
        #
        # This corroboration is observability-only: a mismatch or failed
        # re-read does not decide placement here. Non-child exits still pass
        # the independent reduction-capacity checks below before reservation;
        # those checks can defer the send.
        if is_exit:
            reason = approved.exit_reason
            if reason is None:
                logging.error(
                    'UNATTRIBUTED exit exemption reached the chokepoint — no ExitReason '
                    'on %r. Gates were skipped without a stated justification.', approved)
            elif reason is ExitReason.POSITION_CLASSIFIED:
                try:
                    still_exit = self.trader.order_reduces_exposure(
                        contract, str(order.action), float(order.totalQuantity or 0))
                except Exception as ex:      # a failed re-read must not block an exit
                    logging.warning('could not corroborate exit claim for %r: %s', approved, ex)
                else:
                    if not still_exit:
                        logging.error(
                            'STALE exit claim: %r was minted POSITION_CLASSIFIED but the '
                            'live position no longer makes it a reduction — continuing to '
                            'reduction-capacity checks. Position likely moved between '
                            'classification and placement.', approved)
                        try:
                            await self._log_event(EventType.RISK_GATE_REJECTED, contract, order)
                        except Exception as ex:
                            self.trader._journal_degraded = str(ex)
                            logging.error('exit observability write failed; reduction remains available: %s', ex)

        if not is_exit:
            restored = self.trader.opening_restore_error()
            if isinstance(restored, str) and restored:
                return rx.throw(ValueError(restored))
            # A trader.yaml that is not understood authorizes no exposure
            # either (owner decision 15). Asked here for a non-exit token only:
            # an exit is never asked.
            # getattr: stand-in traders of older tests have no such method;
            # the Trader always does.
            asked = getattr(self.trader, 'opening_config_error', None)
            misread = asked() if callable(asked) else None
            if isinstance(misread, str) and misread:
                return rx.throw(ValueError(misread))
            # Nor does a session whose login does not manage the configured
            # account (owner decision 66). For a non-exit token only: an exit
            # is never asked. (getattr: as above.)
            asked = getattr(self.trader, 'opening_login_error', None)
            other_login = asked() if callable(asked) else None
            if isinstance(other_login, str) and other_login:
                return rx.throw(ValueError(other_login))
            # 'fail' is a check that ran and refused. 'unevaluable:' is a check
            # whose INPUT could not be read, which is equally disqualifying for
            # an opening order: the gate has no more idea than we do whether
            # this order is safe. Neither should ever reach here, because both
            # refuse upstream; treating them alike is defence in depth, and it
            # gives the vocabulary teeth rather than leaving it a naming
            # convention. 'skipped:' means the check did not APPLY (forex is
            # not position concentration) and is not disqualifying.
            # The rule itself is gate_evidence.record_refusal: pure, contracted,
            # symbolically checked and mutation-tested.
            why = record_refusal(approved.checks)
            if why is not None:
                logging.error(
                    'placement refused: exposure-increasing order with %s — %r', why, approved)
                return rx.throw(ValueError(
                    f'placement refused: exposure-increasing order reached the IB '
                    f'chokepoint with {why}. Only the APPROVE branch of the risk '
                    f'gate may place an opening order.'))

        def trader_exception_helper(ex):
            return rx.throw(
                exception=trader_exception(self.trader, exception_type=TraderException, message='place_order()', inner=ex)
            )

        # Validate the order is pinned to the exact configured ib_account.
        # A blank order.account routes to IB's *default* account — with a
        # multi-account login (e.g. a master + sub-accounts sharing one login)
        # that could silently be the wrong account. Fail loud on a blank
        # configured account, a blank order account, or any mismatch — never
        # let a non-specific account reach IB.
        configured = self.trader.ib_account
        if not configured:
            return trader_exception_helper(ValueError(
                'Refusing to place order: no ib_account is configured on the trader'))
        if not order.account:
            return trader_exception_helper(ValueError(
                'Refusing to place order: order.account is blank '
                '(a blank account routes to IB\'s default account)'))
        if order.account != configured:
            return trader_exception_helper(ValueError(
                f'Refusing to place order: order.account {order.account!r} '
                f'!= configured ib_account {configured!r}'))

        submission_started = False
        # The record of displaced exits is NOT reset here. It was, on every
        # pass, so the opening half of a position-crossing order erased what
        # its reduction half had just cancelled and the reply named nothing
        # (BUG-55). One serialized placement can pass through here more than
        # once - the two halves of a flip, the re-placements of a restore -
        # and the record accumulates over all of them. It ends when the
        # placement reads it (pop_displaced), and a record nobody read is
        # thrown away when the next workflow takes the order lock
        # (Trader._discard_unread_displaced).
        try:
            if is_exit and approved.exit_reason != ExitReason.PROTECTIVE_CHILD:
                await self._coordinate_reduction(
                    contract, order,
                    protective=approved.exit_reason == ExitReason.VALIDATED_STANDALONE)
            reservation = self.trader.reserve_broker_order(order, is_exit=is_exit, contract=contract)
            if inspect.isawaitable(reservation):
                await reservation
            try:
                # Charge the attempted submission durably before the first
                # possible broker side effect. An unconfirmed attempt may
                # consume budget, but a crash cannot give that budget back.
                await self._log_event(EventType.ORDER_SUBMITTED, contract, order, is_exit=is_exit)
            except Exception as ex:
                self.trader._journal_degraded = str(ex)
                if not is_exit:
                    released = self.trader.unreserve_broker_order(order)
                    if inspect.isawaitable(released):
                        await released
                    return rx.throw(ValueError(f'submission audit unavailable; order was not sent: {ex}'))
                logging.error('DURABILITY DEGRADED: exit audit unavailable; reduction remains available: %s', ex)
            submission_started = True
            observable = await self.trader.client.subscribe_place_order(contract, order)
            # Capture the placement receipt while the account decision lock is
            # still held. Returning an unsubscribed cold stream used to leave a
            # window in which a second close saw no reserved broker quantity.
            trade = await asyncio.wait_for(observable.pipe(ops.take(1)), timeout=self.RECEIPT_TIMEOUT_S)
            if not hasattr(self.trader, '_submitted_trades'):
                self.trader._submitted_trades = []
            self.trader._submitted_trades.append(trade)
        except Exception as ex:
            # What is caught here is handed on in WORDS below (the placement
            # exception, or text a caller builds its reply from), so a failed
            # self-check - a contract of the reduction arithmetic, say - is
            # no longer recognisable where the order request ends. It is said
            # here, once (Trader._note_failed_self_check: a report; nothing
            # below reads it, and a trader that cannot say it is not asked).
            said = getattr(self.trader, '_note_failed_self_check', None)
            if callable(said):
                said(ex, 'the placement chokepoint')
            if submission_started and isinstance(ex, OrderNotSent):
                # A PROOF that nothing left this process for this order: the
                # hand-over itself raised, on a socket ib_async reports not
                # connected, with no Trade on record (ib_compat.
                # place_order_checked; the type is raised nowhere else, and a
                # plain ConnectionError - a lost receipt, a fake's - is not
                # it). So this is the one place where a reservation is given
                # back after the submission began. Without that an order that
                # was never sent kept its shares spoken for until an operator
                # settled it: the next exit of the same shares was DEFERRED
                # behind it after every reconnect that cut a send, and the
                # executor neither retried its close nor re-placed its stop.
                #
                # The release decides the answer. Only once the reservation
                # is gone is the refusal "not sent" - a text with none of the
                # words a reply is filed by, under a type the server's own
                # readers recognise - and the intent then holds no order, so
                # the journal files it REJECTED and the reply says that
                # nothing was sent. A reservation that cannot be released
                # (the journal write failed) stays, and the answer is then
                # the unconfirmed send it always was: UNKNOWN, below.
                try:
                    await self.trader.unreserve_broker_order(order)
                except Exception as kept:
                    logging.error(
                        'order %s %s %s (order id %s) was not sent - the IB socket was not connected - but '
                        'its reservation could not be released (%s: %s): it stays reserved and the '
                        'placement is answered as an unconfirmed send',
                        getattr(order, 'action', '?'), getattr(order, 'totalQuantity', '?'),
                        getattr(contract, 'symbol', '?'), getattr(order, 'orderId', '?'),
                        type(kept).__name__, kept)
                else:
                    logging.warning(
                        'order %s %s %s (order id %s) was not sent: the IB socket was not connected when '
                        'it was handed over. Nothing left this process; its reservation was released',
                        getattr(order, 'action', '?'), getattr(order, 'totalQuantity', '?'),
                        getattr(contract, 'symbol', '?'), getattr(order, 'orderId', '?'))
                    return rx.throw(OrderNotSentRefusal(ORDER_NOT_SENT))
            if 'UNKNOWN:' in str(ex) or 'DEFERRED:' in str(ex):
                # Coordination verdicts carry their own actionable text (what
                # reserves the shares, who owns it); wrapping them in the
                # generic placement exception hid it from the caller.
                return rx.throw(ex)
            if submission_started:
                return rx.throw(RuntimeError(f'UNKNOWN: broker submission did not return a receipt: {ex}'))
            return trader_exception_helper(ex)

        return rx.of(trade)

    async def place_order(
        self,
        contract_order: ContractOrderPair,
        condition: ExecutorCondition,
        skip_risk_gate: bool = False,
        position_value_hint: Optional[float] = None,
        approver_key: str = '',
        force_open: bool = False,
        allow_open: bool = True,
    ) -> Observable[Trade]:
        # ``force_open`` is set ONLY by the flip-splitting branch in
        # place_order_simple, for the OPENING half of a position-crossing
        # order. That half must be gated as new exposure even though the live
        # position read may still show the pre-reduction size, which would
        # otherwise re-classify it as an exit and wave it through.
        #
        # ``allow_open`` is the CALLER's authority to open exposure (default:
        # it may). A caller that may only reduce - the direct path while
        # proposals are required, or under the journal-outage override - has
        # looked at the position itself; this method looks again, last before
        # the broker, and until 2026-12 had never been told (BUG-348). With
        # the authority withheld, an order that is no exit by the look below
        # is refused there, before any gate, audit row, reservation or cancel.
        # An order that IS an exit by that look is untouched, whatever its
        # size against the position (owner decision 3).
        contract = contract_order.contract
        order = contract_order.order

        # The tri-state gate record carried into the minted token for
        # observability. Exit-class and non-gated paths leave it empty.
        gate_checks: dict = {}

        # skip_risk_gate stays in the signature for wire compatibility but is
        # no longer trusted: whether gates apply is decided server-side by the
        # exit-class predicate (does this order reduce the live position?),
        # not by a client-supplied flag.
        if skip_risk_gate:
            logging.warning(
                'place_order: skip_risk_gate=True is deprecated and IGNORED — '
                'exit-class orders are detected server-side from the live broker position')

        # Cleared, so that what is taken two lines down is this
        # classification's own read or nothing (Trader._classified_as_opening).
        self.trader._classified_as_opening = False
        is_exit = False if force_open else self.trader.order_reduces_exposure(
            contract, str(order.action), float(order.totalQuantity or 0))
        # Whether the server has READ this order as opening: the part the
        # caller split off as opening, or an order whose position the
        # classifier just read as finite and not reduced by it. Taken here,
        # from the classifier's own read, and never asked again after a wait:
        # the gate's refusal below states its class by it. "Not an exit" is
        # also the answer for an order whose position could not be read, and
        # that order may be a physical close.
        read_as_opening = force_open or self.trader._classified_as_opening is True

        if not allow_open and not is_exit:
            # The cost of this rule, by name: order_reduces_exposure answers
            # False when the position read itself FAILS, so a real close whose
            # caller read the position and whose read here then raised is
            # refused, where it used to go on to the opening gates (which
            # read the position again, and sent it if that read answered).
            # Nothing runs between the caller's look and this one today; a
            # change that puts a wait between them has to bring this back to
            # the owner (tests/test_direct_gate_opening_authority.py pins it).
            logging.warning(
                'order not sent: %s %s %s (conId %s) carries no authority to open and no share '
                'of it reduces the position held now (read again for this line: %s)%s',
                order.action, order.totalQuantity, getattr(contract, 'symbol', '?'),
                getattr(contract, 'conId', '?'), position_for_the_log(self.trader, contract),
                '; it was handed over as an opening part' if force_open else '')
            return rx.throw(ValueError(OPENING_AUTHORITY_WITHHELD))

        # Hard attribute access — Trader.__init__ declares risk_gate = None,
        # so a missing gate is a real None, and non-exit-class orders fail
        # CLOSED against it rather than sailing through a getattr default.
        gate = self.trader.risk_gate

        if is_exit:
            # Exit-class: never refusable by gates. Observability only.
            if gate is not None:
                try:
                    instrument_result = gate.check_instrument(
                        symbol=contract.symbol,
                        exchange=contract.exchange or '',
                        sec_type=contract.secType or '',
                        primary_exchange=getattr(contract, 'primaryExchange', '') or '',
                    )
                    if not instrument_result.approved:
                        logging.warning(
                            'exit-class order %s %s %s would have been blocked by trading '
                            'filter (%s) — exits are never gated',
                            order.action, order.totalQuantity, contract.symbol,
                            instrument_result.reason)
                except Exception as ex:
                    logging.warning('exit-class filter observability check errored: %s', ex)
        else:
            if gate is None:
                logging.error(
                    'risk gate unavailable — refusing exposure-increasing order %s %s %s '
                    '(fail-closed)', order.action, order.totalQuantity, contract.symbol)
                return rx.throw(
                    trader_exception(
                        trader=self.trader,
                        exception_type=TraderException,
                        message='risk gate unavailable — refusing exposure-increasing order '
                                '(fail-closed; exit-class orders are exempt)'
                    )
                )

            # Trading filter (denylist/allowlist)
            instrument_result = gate.check_instrument(
                symbol=contract.symbol,
                exchange=contract.exchange or '',
                sec_type=contract.secType or '',
                primary_exchange=getattr(contract, 'primaryExchange', '') or '',
            )
            if not instrument_result.approved:
                unrecorded = ''
                try:
                    await self._log_event(EventType.RISK_GATE_REJECTED, contract, order)
                except Exception as ex:
                    unrecorded = _refusal_not_recorded(self.trader, ex, contract, order)
                logging.warning(f'trading filter rejected order: {instrument_result.reason}')
                return rx.throw(
                    trader_exception(
                        trader=self.trader,
                        exception_type=TraderException,
                        message=f'trading filter rejected: {instrument_result.reason}{unrecorded}'
                    )
                )
            # A report, never a decision: a gate with no filter object
            # approved that without the deny / allow lists (it is counted).
            note_opening_without_filter(gate)

            structural_reason = rejection_for_order(order)
            if structural_reason is not None:
                return rx.throw(ValueError(structural_reason))
            margin_result = await self.trader.margin_checks(contract, order)
            if not margin_result.approved:
                return rx.throw(ValueError(margin_result.reason))

            from trader.trading.strategy import Signal
            # A label that is not text names no owner to count this opening
            # under, and it is refused HERE, before anything is reserved - as
            # it always was on this path: until order_owner the bucket was
            # spelled `(orderRef or '').strip()`, which raised at this line for
            # a number, a list or a boolean. order_owner answers str() of such
            # a label (the audit writer, which also runs for exits, must not
            # fail on one), so without this check the order went on to
            # Trader.reserve_broker_order, which journals the reservation and
            # only then fails on the label: the reply became UNKNOWN and the
            # reservation it left behind DEFERRED a later exit on the same
            # instrument and side until it was settled (measured: flat, BUY 5
            # under the label 7, then short 5 and a cover of 5 - placed before,
            # deferred with the check missing). Opens only: this is the
            # non-exit branch, and an exit never needs an owner to be counted
            # under. (A blank label of any type is 'manual', as before. bytes
            # have a .strip(): they passed the old spelling and failed at the
            # reservation; they are text no more than a number is and stop
            # here too.)
            order_ref = getattr(order, 'orderRef', '')
            if order_ref and not isinstance(order_ref, str):
                logging.warning(
                    'order label of %s %s %s is not text (%s): an opening order is counted under '
                    'the owner its label names; not sent',
                    order.action, order.totalQuantity, contract.symbol, type(order_ref).__name__)
                return rx.throw(ValueError(
                    f'order label is not text ({type(order_ref).__name__}): an opening order is '
                    'counted under the owner its label names, so the label must be a string; '
                    'the order was not sent'))
            # Create a pseudo-signal for risk evaluation. Its source_name must
            # match what the ORDER_SUBMITTED event is stamped with (the owner
            # part of the order's orderRef: order_owner, the rule _log_event
            # stamps by) so the open-rate check queries the right bucket. That
            # includes a label that carries its own '|mmr:<intent id>': the row
            # is stamped with what stands before it, so that is the bucket
            # (asked for whole, as this site did before order_owner, such a
            # label named a bucket no row carries and was never rate-limited).
            #
            # And a label too long for the broker reference: under a durable
            # intent Trader.reserve_broker_order cuts it to fit, the row is
            # stamped with the owner of the CUT name, and asked for whole the
            # label was never found again (212 bytes of label, four opens
            # accepted at a limit of two; BUG-26, owner decision 27). The
            # trader knows the request this order is sent under, so it is
            # asked: Trader.stamped_owner cuts as the reservation will. A
            # label the reference carries whole, and any label with no
            # intent, is counted as it was.
            #
            # The trader is reached here as it is for the reservation: through
            # self.trader, whatever stands there. Trader.stamped_owner always
            # answers a name; a stand-in that answers anything else has not
            # said under which name the row will be stamped, and a bucket is
            # a name - so the opening is counted under order_owner(label),
            # the name this site asked for until now.
            owner = self.trader.stamped_owner(order_ref)
            if not isinstance(owner, str):
                owner = order_owner(order_ref)
            signal = Signal(
                source_name=owner,
                action=Action.BUY if str(order.action) == 'BUY' else Action.SELL,
                probability=1.0,
                risk=0.0,
            )
            # No hint from the caller but the order carries its own price —
            # a BUY limit order is always valuable for the concentration check:
            # it fills at or below its limit, so the limit bounds what it can
            # cost. For a BUY only. A SELL limit is a floor and says nothing
            # about the size of the short it opens (SELL 400 --limit 1 on a
            # 50.00 stock is a 20,000 position, not a 400 one), so an opening
            # SELL that arrives here without a value has none: "not evaluable",
            # and the gate refuses it. Backfilled at its limit it was the way
            # round the caller's own answer (BUG-01) - Trader._place_order_simple
            # hands over None exactly when the order cannot be valued.
            if position_value_hint is None and str(order.action).strip().upper() == 'BUY':
                try:
                    lmt = float(order.lmtPrice or 0)
                    multiplier = self._multiplier(contract)
                    if lmt > 0:
                        position_value_hint = abs(float(order.totalQuantity or 0)) * lmt * multiplier
                except (TypeError, ValueError):
                    pass

            inputs = self.trader.gather_risk_inputs()
            # An exchange-rate table that cannot be read: the conversion
            # below, and the audit writer's, answer "no rate" for it, and
            # until they did the reader's exception ended this opening here
            # or at its audit row. "No rate" refuses a stock (concentration
            # has no value to judge) but not a currency pair, which that
            # check does not apply to - so the refusal is made here, for
            # every instrument, in words (BUG-402). It is asked whether or
            # not this order has a value to convert: a currency market order
            # with no price to hand anywhere asked nobody for a conversion,
            # and was the one opening that went out on such a table. Opens
            # only: this is the non-exit branch. Nothing has been reserved
            # or sent, and no audit row is written for it (which refusals
            # leave one is the owner's - decision 104).
            rates_error = exchange_rates_unreadable(self.trader)
            if rates_error is not None:
                logging.warning(
                    'opening order not sent: %s %s %s (conId %s): the exchange rates of the account '
                    'could not be read (%s: %s)',
                    order.action, order.totalQuantity, getattr(contract, 'symbol', '?'),
                    getattr(contract, 'conId', '?'), type(rates_error).__name__, rates_error)
                return rx.throw(ValueError(EXCHANGE_RATES_UNREADABLE))
            if position_value_hint is not None:
                position_value_hint = value_of_an_opening(self.trader, position_value_hint, contract)
            try:
                # Said only for the opening part of a position-crossing
                # order (BUG-426); for any other order the call is the one
                # it was.
                aggregate_value = self.trader.aggregate_position_value(
                    contract, str(order.action), num(order.totalQuantity),
                    position_value_hint or 0.0,
                    **({'opening_part': True} if force_open else {}))
            except WorkingOrdersUnreadableError as ex:
                # The concentration check needs the working openings on this
                # instrument. Unreadable is not zero: refuse the open.
                unrecorded = ''
                try:
                    await self._log_event(EventType.RISK_GATE_REJECTED, contract, order)
                except Exception as storage_error:
                    unrecorded = _refusal_not_recorded(self.trader, storage_error, contract, order)
                logging.error('refusing open (fail-closed): %s', ex)
                return rx.throw(
                    trader_exception(
                        trader=self.trader,
                        exception_type=TraderException,
                        message=f'risk gate rejected: concentration unevaluable — {ex}{unrecorded}'
                    )
                )
            except OpeningPositionUnreadError as ex:
                # A currency pair whose position read failed. A stock is
                # refused by the gate just below in this state (the exposure
                # is not a number); a pair is exempt from that check and was
                # placed. It is refused here, in the stock's sentence with
                # the reason, and recorded as the gate's refusal is. Opens
                # only: this is the non-exit branch. Nothing has been
                # reserved or sent.
                unrecorded = ''
                try:
                    await self._log_event(EventType.RISK_GATE_REJECTED, contract, order)
                except Exception as storage_error:
                    unrecorded = _refusal_not_recorded(self.trader, storage_error, contract, order)
                logging.error(
                    'refusing open (fail-closed): %s %s %s (conId %s): %s',
                    order.action, order.totalQuantity, getattr(contract, 'symbol', '?'),
                    getattr(contract, 'conId', '?'), ex)
                return rx.throw(
                    trader_exception(
                        trader=self.trader,
                        exception_type=TraderException,
                        message=f'risk gate rejected: {ex}{unrecorded}'
                    )
                )
            # The gate reads the order history from the trading database. On
            # this thread - the event loop, inside the account order lock -
            # that read stopped the whole service for as long as another
            # process held the file (BUG-68). RiskGate makes it in a worker
            # thread under a deadline and refuses the opening when it is not
            # back (owner decision 16a): evaluate_off_loop, the same question
            # with the same inputs. A gate whose class has no such method
            # reads no history off the loop and is asked as before.
            if hasattr(type(gate), 'evaluate_off_loop'):
                result = await gate.evaluate_off_loop(
                    signal=signal,
                    open_order_count=inputs.open_order_count,
                    daily_pnl=inputs.daily_pnl,
                    portfolio_value=inputs.portfolio_value,
                    position_value=position_value_hint or 0.0,
                    daily_pnl_evaluable=inputs.daily_pnl_evaluable,
                    portfolio_value_evaluable=inputs.portfolio_value_evaluable,
                    position_value_evaluable=position_value_hint is not None,
                    sec_type=contract.secType or '',
                    aggregate_position_value=aggregate_value,
                )
            else:
                result = gate.evaluate(
                    signal=signal,
                    open_order_count=inputs.open_order_count,
                    daily_pnl=inputs.daily_pnl,
                    portfolio_value=inputs.portfolio_value,
                    position_value=position_value_hint or 0.0,
                    daily_pnl_evaluable=inputs.daily_pnl_evaluable,
                    portfolio_value_evaluable=inputs.portfolio_value_evaluable,
                    position_value_evaluable=position_value_hint is not None,
                    sec_type=contract.secType or '',
                    aggregate_position_value=aggregate_value,
                )
            if not result.approved:
                unrecorded = ''
                # A refusal for an order history that could not be read writes
                # NO audit row. The row is a write to the database whose read
                # has just failed or been given up on, awaited here with no
                # deadline, inside the account order lock - and the read that
                # was given up on is still in the store's retry, holding the
                # connection's in-process lock. The row would first wait for
                # that read to be out of its retry and then retry for a budget
                # of its own: an exit queued behind this opening would wait
                # two retry budgets (up to 220 s) where it waited one before
                # the reads had a deadline. Nothing recorded is lost by this:
                # when the read failed on this thread its storage error left
                # this method before this line, so that state never wrote a
                # row. The refusal is in the reply, in the WARNING below and
                # in the gate's own WARNING for the read.
                if ORDER_HISTORY_UNREADABLE not in (getattr(result, 'checks', None) or {}).values():
                    try:
                        await self._log_event(EventType.RISK_GATE_REJECTED, contract, order)
                    except Exception as ex:
                        unrecorded = _refusal_not_recorded(self.trader, ex, contract, order)
                logging.warning(f'risk gate rejected order: {result.reason}')
                # The gate's reason can name the order's owner (the turnover
                # cap: "daily turnover cap for <owner>: ..."), which the
                # caller supplies, and holds no marker of its own. Its class
                # is stated on the refusal, as on the approve path, so that
                # an owner called UNKNOWN is refused as finally as any other
                # (BUG-180; read by Trader._run_order_intent) - and, as
                # there, only where the server READ the order as opening when
                # it classified it. This branch also holds a physical close
                # whose position was not read at classification; the margin
                # preview's wait lies between that read and this line, and on
                # a read that answers again the cap refuses the close in the
                # owner's name. No class is stated for it: its words are read
                # as they always were, and a refusal filed "may be asked
                # again" goes out under the same id once the position is
                # readable. Decided on the classifier's read
                # (read_as_opening), never on one made here: the read made
                # here can only WITHDRAW the statement (shares the broker had
                # not reported at classification and reports during the wait
                # make the order the close it always was).
                gate_refusal = trader_exception(
                    trader=self.trader,
                    exception_type=TraderException,
                    message=f'risk gate rejected: {result.reason}{unrecorded}'
                )
                if force_open or (read_as_opening and self.trader._read_as_opening(
                        contract, str(order.action), float(order.totalQuantity or 0)) is True):
                    setattr(gate_refusal, 'refusal_class', REFUSAL_PLAIN)
                return rx.throw(gate_refusal)
            gate_checks = {**result.checks, **margin_result.checks}

        if condition == condition.SANITY_CHECK:
            logging.debug('sanity_check_order for {}'.format(contract_order))
            # The check is purely structural (order_structure); the ticker
            # argument is unused. A live snapshot was fetched here anyway —
            # a second wait of up to 17 s under the order lock, and a second
            # way for an exit to fail when market data is unavailable.
            snapshot = new_ticker(contract_order.contract)
            if not self.validator.sanity_check_order(contract_order, self.trader.book, snapshot):
                return rx.throw(
                    trader_exception(
                        trader=self.trader,
                        exception_type=TraderException,
                        message='sanity_check_order failed for {}'.format(contract_order)
                    )
                )

        # Server-side notional-tier approver gate (Phase 2), unified with the
        # approve() path. Called unconditionally: it no-ops when the feature is
        # off and for ALL exit-class orders, so it is safe on every direct order —
        # but it DOES gate an above-threshold pure open that arrived through the
        # direct buy/sell path without a valid key. It also gates a split flip's
        # opening remainder: `force_open` is passed through, because that half's
        # position read still shows the pre-reduction size and would otherwise
        # claim the exit exemption. (Until 2026-07-27 it did exactly that, and
        # this comment described it as a documented residual; splitting plus
        # force_open closes it.)
        tier_error = await self.trader.enforce_approver_tier(
            contract, str(order.action), float(order.totalQuantity or 0),
            str(getattr(order, 'orderType', '') or ''),
            num_or_none(getattr(order, 'lmtPrice', None)), approver_key,
            force_open=force_open)
        if tier_error:
            unrecorded = ''
            try:
                await self._log_event(EventType.RISK_GATE_REJECTED, contract, order)
            except Exception as ex:
                unrecorded = _refusal_not_recorded(self.trader, ex, contract, order)
            logging.warning('approver tier rejected order: %s', tier_error)
            return rx.throw(
                trader_exception(
                    trader=self.trader,
                    exception_type=TraderException,
                    message=f'{tier_error}{unrecorded}',
                )
            )

        logging.debug('placing order {}'.format(contract_order.order))
        # Gate passed (or exit-class exempt): mint the capability token and
        # hand it to the sink. This is the ONLY mint on the direct path.
        approved = mint_approved_order(
            contract_order.contract, contract_order.order,
            is_exit=is_exit, checks=gate_checks,
            exit_reason=ExitReason.POSITION_CLASSIFIED)
        return await self.subscribe_place_order_direct(approved)

    def place_basket(
        self,
        basket: Basket
    ):
        pass

    def cancel_order_id(self, order_id: int) -> Optional[Trade]:
        # get the Order
        order = self.trader.book.get_order(order_id)
        if order and not cancel_not_made_reason(order_id, order, self.trader.trading_runtime_ib_client_id):
            logging.info('cancelling order {}'.format(order))
            try:
                trade = self.trader.client.ib.cancelOrder(order)
            except ConnectionError as ex:
                # Words only (BUG-431): ib_async's own "Not connected" names
                # neither the order nor whether anything was written. The same
                # kind of error is raised, so every caller that catches it
                # behaves as before. Said only where it is proved - the plain
                # type ib_async raises BEFORE it queues the frame, with the
                # client reporting not connected; anything else leaves as it
                # was raised.
                if type(ex) is ConnectionError and _client_reports_not_connected(self.trader.client.ib):
                    raise ConnectionError(cancel_not_connected_reason(order_id)) from ex
                raise
            self.__dict__.get('_cancel_not_made_said', {}).pop(order_id, None)
            return trade
        else:
            self._say_cancel_not_made(order_id, order)
            return None

    # One and the same cancel that is not made is an ERROR once, and again
    # at this interval while it goes on being asked (BUG-271, the trader's
    # half). The strategy executor asks for the cancel of a holding's stop on
    # every management pass - once a second - for as long as its close waits
    # on it, and each request used to be an ERROR line of its own: 3,600 an
    # hour for one fact. The requests are untouched: every one is looked up,
    # decided and answered as before; only the line is rationed.
    CANCEL_NOT_MADE_SAID_EVERY_S = 300.0
    _cancel_log_clock = staticmethod(time.monotonic)

    def _say_cancel_not_made(self, order_id: int, order: Optional[Order]) -> None:
        own = self.trader.trading_runtime_ib_client_id
        line = 'either order does not exist, or originating client_id is different: {} {}'.format(order, own)
        reason = cancel_not_made_reason(order_id, order, own)
        said: dict = self.__dict__.setdefault('_cancel_not_made_said', {})
        now = self._cancel_log_clock()
        last = said.get(order_id)
        same = last is not None and last[0] == reason
        if same and 0 <= now - last[1] < self.CANCEL_NOT_MADE_SAID_EVERY_S:
            last[2] += 1
            logging.debug('{} (asked again; said at ERROR every {:g}s while it lasts)'.format(
                line, self.CANCEL_NOT_MADE_SAID_EVERY_S))
            return
        if same:
            line += (' - the same cancel was asked {} more time(s) since this was last said; it is said '
                     'again every {:g}s while it lasts'.format(last[2], self.CANCEL_NOT_MADE_SAID_EVERY_S))
        if len(said) >= 256:
            said.clear()            # bounded: at worst a line is said once more than it had to be
        said[order_id] = [reason, now, 0]
        logging.error(line)

    def cancel_not_made(self, order_id: int) -> str:
        """Why the ``cancel_order_id(order_id)`` that has just answered None
        made no cancel - the text ``TraderServiceApi.cancel_order`` replies
        with. Read from the same book entry, by the same rule, in the same
        (synchronous) handler call: no order of that number, an order this
        client did not place - or, when the rule would have written the
        request, the one way left to a None: ib_async answered the written
        request with no Trade."""
        order = self.trader.book.get_order(order_id)
        return (cancel_not_made_reason(order_id, order, self.trader.trading_runtime_ib_client_id)
                or cancel_not_tracked_reason(order_id))

    def cancel_basket(
        self,
        basket: Basket
    ):
        pass

    def helper_create_order(
        self,
        contract: Contract,
        action: Action,
        latest_tick: Ticker,
        equity_amount: Optional[float],
        quantity: Optional[float],
        limit_price: Optional[float],
        market_order: bool,
        stop_loss_percentage: float,
        algo_name: str,
    ) -> ContractOrderPair:
        if limit_price and limit_price <= 0.0:
            raise ValueError('limit_price specified but invalid: {}'.format(limit_price))
        if stop_loss_percentage >= 1.0 or stop_loss_percentage < 0.0:
            raise ValueError('stop_loss_percentage invalid: {}'.format(stop_loss_percentage))
        if not equity_amount and not quantity:
            raise ValueError('equity_amount or quantity need to be specified')

        order_price = 0.0

        if not quantity and equity_amount:
            # Size a BUY by what we'd pay (ask) and a SELL by what we'd
            # receive (bid). Floors and refuses (ValueError) when the amount
            # doesn't cover one whole share — never bumps to 1, which turned
            # a small sized notional into an oversized full share.
            multiplier = self._multiplier(contract)
            # num(): a Ticker field is `float | None` in ib_async 3. An unset
            # side reads NaN, which the sizing contract refuses.
            ref_price = num(latest_tick.ask if action == Action.BUY else latest_tick.bid)
            if not (math.isfinite(ref_price) and ref_price > 0):
                # The sizing contract's own test of a price, asked here so
                # that the refusal says which instrument could not be sized
                # and which side of its quote is missing. Left to the
                # contract it read "price must be a finite number > 0, got
                # nan" (BUG-134). Nothing is refused here that the contract
                # would have sized: this is the predicate it raises on. Both
                # doors that size an amount pass this line - the direct path
                # and the RPC handler's own sizing under
                # require_proposal_approval.
                raise ValueError(
                    f'Cannot size {contract.symbol} from an amount: the quote has no '
                    f'{"ask" if action == Action.BUY else "bid"} price')
            quantity = float(whole_shares_for_notional(equity_amount, ref_price, multiplier))
            assert quantity * ref_price * multiplier <= equity_amount * 1.05, (
                f'sized quantity {quantity} x {ref_price} x {multiplier} exceeds '
                f'equity_amount {equity_amount}'
            )
            logging.debug('helper_create_order assessed quantity: {} on {} price: {}'.format(
                quantity, 'ask' if action == Action.BUY else 'bid', ref_price
            ))

        if limit_price:
            order_price = float(limit_price)
        elif market_order:
            order_price = num(latest_tick.ask)

        # A limit order is built at the limit it was given. This builder used
        # to take a `debug` flag that moved it (a SELL to 1.1 of its limit, a
        # BUY - shaded twice - to 0.81 of it, both rounded to cents, so a
        # limit under about half a cent had no price left). The flag is
        # retired (the owner's decision 57 of 2026-12-13): the direct order
        # path still accepts it on the wire and ignores it with a warning,
        # and nothing reaches this function that could move a price.

        # This single-order helper cannot express "enter now + attach a
        # protective stop" — it builds ONE order. The old code, when asked for a
        # market order WITH a stop loss, made a bare StopOrder the *entry*: the
        # stop-loss level became the trigger to open the position (a stop-entry),
        # so the position had no protection and, for a BUY, a stop below market
        # fires immediately. That is a wrong-direction trade. Refuse loudly and
        # point at the path that does protection correctly (propose / bracket).
        if stop_loss_percentage > 0.0:
            raise ValueError(
                'stop-loss protection is not supported on the simple order path — '
                'it would be placed as the entry trigger (wrong). Use `mmr propose ... '
                '--stop-loss <price>` / place_expressive_order (bracket) for a '
                'protected order.'
            )

        order: Order = Order()

        # outsideRth=True, matching every OTHER order path in the system
        # (ExecutionSpec.outside_rth and place_standalone_order both default
        # True). What it does depends on the order type - measured on the
        # paper gateway (10.53.1b), 2026-12-08 21:15 New York:
        #   * LIMIT: trades in pre-market, post-market AND the overnight
        #     session; a marketable limit filled at once. Without the attribute
        #     a limit sent out of hours waits for the regular session (found
        #     live 2026-07-27: a direct `mmr sell --limit` sat PendingSubmit).
        #   * MARKET: IB IGNORES the attribute (warning 2109) and holds the
        #     order - "will not be placed at the exchange until 2026-12-09
        #     09:30:00 US/Eastern" (399). So `mmr close` / `sell --market` out
        #     of hours is NOT an immediate exit, whatever this comment used to
        #     say; the SDK tells the operator (MMR._market_order_notes) and the
        #     way out now is a limit order.
        #   * STOP / TRAIL: ignored likewise; a stop does not trigger outside
        #     the regular session.
        # An OPENING limit sent while the US extended session is closed is
        # refused upstream unless it asks for the overnight session
        # (market_session.overnight_open_refusal).
        if market_order:
            order = new_market_order(
                action=str(action),
                totalQuantity=cast(float, quantity),
                orderRef=algo_name,
                account=self.trader.ib_account,
                outsideRth=True,
                # Stated, not left to TWS: an order with no time in force is
                # rejected over the protobuf protocol (ib_compat.DEFAULT_TIF).
                tif=DEFAULT_TIF,
            )
        else:
            order = new_limit_order(
                action=str(action),
                totalQuantity=cast(float, quantity),
                lmtPrice=order_price,
                orderRef=algo_name,
                account=self.trader.ib_account,
                outsideRth=True,
                tif=DEFAULT_TIF,
            )
        return ContractOrderPair(contract=contract, order=order)
