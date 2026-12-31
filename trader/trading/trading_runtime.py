from ib_async.contract import Contract
from ib_async.objects import PnL, PnLSingle, PortfolioItem, Position
from ib_async.order import Order, Trade
from ib_async.ticker import Ticker
from reactivex import pipe
from reactivex.abc import DisposableBase, ObserverBase
from reactivex.disposable import Disposable
from reactivex.observable import Observable
from reactivex.observer import AutoDetachObserver, Observer
from reactivex.scheduler.eventloop.asynciothreadsafescheduler import AsyncIOThreadSafeScheduler
from reactivex.subject import Subject
from trader.common.contract_sink import ContractSink
from trader.common.dataclass_cache import DataClassCache, DataClassEvent, UpdateEvent
from trader.common.exceptions import trader_exception, TraderConnectionException, TraderException
from trader.common.helpers import ListHelper
from trader.common.ib_compat import (
    DEFAULT_TIF, UNSET_DOUBLE, account_money, blank_exchange_route, forget_unanswered, is_inventory_listing_route,
    listing_lookup, new_limit_order, new_market_order, new_order, new_stop_order, new_ticker, num, num_or_none,
    quote_facts, reported,
    set_order_number, whole_market_route,
)
from trader.common.logging_helper import get_callstack, log_method, setup_logging, TRACE
from trader.common.orders_first import asked_for, ORDER
from trader.common.reactivex import AnonymousObserver, REFUSAL_CLASSES, REFUSAL_PLAIN, SuccessFail

from trader.data.data_access import PortfolioSummary, SecurityDefinition, TickStorage
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.market_data import SecurityDataStream
from trader.data.currency_day_file import CurrencyDayFile
from trader.data.order_fees import OrderFees
from trader.data.universe import Universe, UniverseAccessor
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.base_amount import NO_RATE, local_amount
from trader.trading import currency_day
from trader.trading.config_findings import (
    MARKET_DATA_TYPE, NOT_A_MARKET_DATA_TYPE, NOT_A_QUOTE_AGE, QUOTE_AGE, TIER_REFUSAL, Finding, held_findings, refusal_text, usable_threshold,
)
from trader.trading.direct_order_request import contradictions, reading_notes
from trader.trading.direct_order_request import refusal_text as contradiction_refusal
from trader.trading.exit_class import reduces_exposure
from trader.trading.gate_decision import is_forex
from trader.trading.gate_valuation import (
    aggregate_exposure, direct_opening_valuation, exposure_readable, opening_needs_live_price,
    opening_part_exposure, opening_position, opening_valuation, tier_live_price, tier_valuation,
)
from trader.trading import gateway_marker, gateway_recovery, ib_farms
from trader.trading import reservation_release
from trader.trading import quote_usability
from trader.trading.ib_farms import FarmStatus
from trader.trading.order_identity import order_identity, placed_by
from trader.trading.order_status import ACTIVE as _WORKING_ROW_STATUSES
from trader.trading.reduction_capacity import WorkingOrder, exits_exceeding_position, restorable_quantity
from trader.trading import order_reference
from trader.trading import pair_holding
from trader.trading import position_picture
from trader.trading.order_reference import checked_stamped_owner, split_order_reference, stamped_owner
from trader.trading.order_split import SplitPlan, split_order
from trader.trading.order_structure import rejection_for_order
from trader.trading import resize_plan as resize_rule
from trader.trading.risk_gate import (
    GATE_STATUS_KEYS, RiskGate, RiskGateResult, RiskInputs, RiskLimits, gate_status, note_opening_without_filter,
)
from trader.trading.submission_outcome import claim_never_sent
from trader.listeners.ibreactive import contract_details_within, IBAIORx, IBAIORxError, single_flight
from trader.listeners.price_schedules import PriceSchedules
from trader.messaging.clientserver import MessageBusServer, MultithreadedTopicPubSub, RPCClient, RPCServer
from trader.objects import Action, ContractOrderPair, ExecutorCondition
from trader.trading import price_unit_registry
from trader.trading.pair_prices import PairPrices
from trader.trading.pair_rate import dollar_pair, DOLLAR, NO_CURRENCY_OF_THE_ACCOUNT
from trader.trading.book import BookSubject
from trader.trading.executioner import (
    OrderNotSentRefusal, TradeExecutioner, WorkingOrdersUnreadableError, _working_reduction_quantity,
    position_for_the_log,
)
from trader.trading.executioner import EXCHANGE_RATES_UNREADABLE, exchange_rates_unreadable
from trader.trading.executioner import _order_words, order_left_working_line
from trader.trading.executioner import POSITION_UNREAD, OpeningPositionUnreadError
from trader.trading.executioner import take_cuts, value_of_an_opening
from trader.trading.portfolio import as_last_told, Portfolio
from trader.trading.strategy import Strategy, StrategyConfig, StrategyState
from decimal import Decimal
from typing import Any, Callable, cast, Dict, Iterator, List, NamedTuple, Optional, Tuple, Union

import asyncio
import copy
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
import backoff
import datetime as dt
import deal
import hmac
import hashlib
import inspect
import json
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field, replace
from functools import partial
import math
import re
import os
import reactivex as rx
import reactivex.operators as ops
import threading
import time
from types import SimpleNamespace
import trader.messaging.strategy_service_api as strategy_bus
import trader.messaging.trader_service_api as bus
import uuid


logging = setup_logging(module_name='trading_runtime')

# Identifies this trader_service PROCESS. Live market-data subscriptions exist
# only in its memory, so a restart silently drops every one of them — and
# subscribers cannot tell, because a reconnected RPC socket looks identical to
# one that never dropped. Exposed via status(); strategy_service re-subscribes
# when it changes. Found live 2026-07-27: restarting trader_service alone left
# every strategy blind for 30 minutes with both services reporting healthy.
_BOOT_ID = uuid.uuid4().hex

# "The replay's IB object was never assigned on this object" - distinct from
# None, which Trader.__init__ assigns (Trader._history_replayed).
_HISTORY_IB_NEVER_ASSIGNED = object()

# Order-path parameters that carry a credential rather than describe the
# order. They are excluded from the durable intent fingerprint.
_SECRET_ARGUMENT_NAMES = frozenset({'approver_key'})
_SECRET_ARGUMENT_SUFFIXES = ('_key', '_secret', '_password', '_token')


def _is_secret_argument(name: str) -> bool:
    return name in _SECRET_ARGUMENT_NAMES or name.endswith(_SECRET_ARGUMENT_SUFFIXES)


_CURRENT_INTENT: ContextVar[Optional[str]] = ContextVar('mmr_order_intent', default=None)
_CURRENT_JOURNAL: ContextVar[Any] = ContextVar('mmr_order_journal', default=None)
# Which reading a direct order that contradicts itself got (it says market and
# states a limit; a quantity of 0 with an amount - the owner's decision 6 of
# 2026-12-13): Trader.place_order_simple puts an empty list here before the
# placement, _place_order_simple appends the notes, and the list goes on the
# reply of an order that was placed. Beside _CURRENT_INTENT, and like it NOT an
# argument of the call a durable intent is fingerprinted over.
_REQUEST_NOTES: ContextVar[Optional[List[str]]] = ContextVar('mmr_order_request_notes', default=None)

# How old a quote that was read for an order BEFORE it took the account order
# lock may be when the order, at its turn, values an opening part from it
# (the owner's decision 16a of 2026-12-13: "an opening's quote read before the
# lock"). The clock is the time since that read was made, on time.monotonic().
# It is this rule's own bound and nobody else's: how old the market-data
# stream's last tick may be is another rule with another clock.
PRELOCK_QUOTE_MAX_AGE_S = 60.0


class NoQuoteHandedOn(Exception):
    """The quote read for an order before it took the account order lock is
    no quote: the read failed, or it is older than ``PRELOCK_QUOTE_MAX_AGE_S``.
    It is never read again under the lock."""


def _what_ib_has_told(tick: Any) -> Tuple[Any, ...]:
    """Another one, as soon as IB says anything more for this quote: a tick moves its time, and a type comes without one."""
    return tuple(getattr(tick, name, None) for name in ('time', 'marketDataType', 'halted'))


class _StreamedQuote:
    """What a stream had told when an order's turn came, for the order to be sized and valued from in the place of its own
    quote; and that one again for whoever looks at this, as soon as IB says anything more for it: a halt, a price. Which of
    the two is newer is not known from then on, and an order that takes no stream sees what is said to its own."""

    def __init__(self, own: Any, as_read: Any, stream: Any) -> None:
        self._own, self._as_read, self._told = own, as_read, copy.copy(stream)     # as it is now: a side withdrawn later, or a delayed price, is not what was looked at

    def __getattr__(self, name: str) -> Any:                 # not asked for the three above
        if name.startswith('_'):
            raise AttributeError(name)
        return getattr(self._told if _what_ib_has_told(self._own) == self._as_read else self._own, name)


@dataclass(frozen=True)
class _QuoteHandedOn:
    """What the read made for one order before the account order lock gave.

    ``tick`` is None when the read failed, and ``error`` is then why. A
    failure is REMEMBERED, not raised where it happened: whether the order
    needed the quote at all is only known under the lock.
    """
    conid: int
    tick: Any
    error: Optional[BaseException]
    read_at: float                 # time.monotonic() when the read returned
    streamed: bool = False         # whether the instrument had a stream then that had told a price
    as_read: Any = None            # ``_what_ib_has_told`` for ``tick`` then: of a part of a quote IB may tell the rest later

    def age(self) -> float:
        return time.monotonic() - self.read_at

    def too_old(self) -> bool:
        return self.age() > PRELOCK_QUOTE_MAX_AGE_S


# The quote of the order this task is placing, read before the lock. Beside
# _CURRENT_INTENT, and like it NOT an argument of the call a durable intent is
# fingerprinted over: no fingerprint knows it exists.
_QUOTE_HANDED_ON: ContextVar[Optional[_QuoteHandedOn]] = ContextVar('mmr_order_quote', default=None)


@dataclass
class _AtAPairPrice:
    """An order that was found to open and to do nothing else before it took the lock (``Trader._priced_by_its_pair``)."""
    conid: int
    side: str
    said: bool = False          # that it is valued at the price of a pair: once an order


# The order this task is placing, when it may be valued at IB's last price of its currency's pair, where the account
# states no rate. None for every other order, a half of one through zero included, whatever has been told of the
# currency for an order before it. No fingerprint knows this one either.
_AT_A_PAIR_PRICE: ContextVar[Optional[_AtAPairPrice]] = ContextVar('mmr_order_at_a_pair_price', default=None)


def _conid_or_none(contract: Any) -> Optional[int]:
    """The contract's conId as a whole number, or None when it cannot be read as one."""
    try:
        return int(getattr(contract, 'conId', 0) or 0)
    except (TypeError, ValueError, OverflowError):
        return None


def _handed_on_for(contract: Any) -> Optional[_QuoteHandedOn]:
    """What was read before the lock FOR THIS INSTRUMENT, or None when nothing
    was: a quote of another conId is not this order's quote."""
    handed = _QUOTE_HANDED_ON.get()
    if handed is None or handed.conid != _conid_or_none(contract):
        return None
    return handed


# What the LAST Trader._signed_position of this task answered: (conId, the
# signed position - or None: the read failed). The exit classifier fails
# closed, so "opening" is also what it calls an order whose position it could
# not read; a place that treats openings and such orders differently reads
# this in the same synchronous stretch as its classification, and so learns
# what the classifier's OWN read said without making another (a second read
# can disagree with the first, and one more read changes which read of a
# placement is the gate's). See Trader._position_was_read_for.
_POSITION_AS_READ: ContextVar[Optional[Tuple[int, Optional[float]]]] = ContextVar(
    'mmr_order_position_read', default=None)


# True while the pulse / status() COUNT the reservations that hold exit
# capacity (Trader._unsettled_reservation_count). The count asks the questions
# the reservation listing asks, and one of them - which locally captured
# trades can still be believed (Trader._live_submitted_trades) - also tidies
# the list it reads and says what it dropped. A report on a timer must leave
# what the order path holds exactly as the order path left it: under this flag
# the answer is the same and nothing is written or logged. A context variable,
# so that only the synchronous stretch of the count sees it - never an order
# being placed on another task or thread at the same moment.
_REPORT_ONLY_READ: ContextVar[bool] = ContextVar('mmr_report_only_read', default=False)


# True while the split resolver is asked for the LOOK an order is given before
# it takes the account order lock (``_split_at_the_look``). The look is not
# the placement's question: the placement asks the resolver again under the
# lock, and THAT question is the one whose failed self-check is said and
# counted (one failed check is one line and one count per placement). A split
# contract that fails at the look is therefore not said there.
_LOOK_BEFORE_THE_LOCK: ContextVar[bool] = ContextVar('mmr_order_look', default=False)


# The position picture an order is judged on (the owner's answer A of
# 2026-12-16: "Wait 2 s, then as today"; the bound was raised to 3 s on
# 2026-12-19, after the paper measurement). Where the trader KNOWS that the
# picture is incomplete or behind, an order waits - before it takes the account
# order lock, never under it - for at most Trader.POSITION_PICTURE_WAIT_S in total,
# and is then judged afresh exactly as it always was (Trader._position_picture_behind says where that is).
#
#   _PICTURE_WAIT_ENDS   the instant (the event loop's clock) at which the ONE
#                        wait of the order now being asked ends; None: it has
#                        not begun. The bound is per ORDER, not per place that
#                        waits: an RPC handler that waits before its own look
#                        at the position and the Trader's entry behind it
#                        share it. A handler opens it fresh
#                        (position_picture_wait_begins); the Trader's entry,
#                        the last place of an order that can wait, clears it.
#   _ROW_WITHOUT_SIZE    the conId for which the LAST Trader._signed_position
#                        of this task met a row that states no size, else
#                        None. A note of a read the path already makes: no
#                        read is added to learn it.
#   _PICTURE_QUESTION_FAILED
#                        True once the self-check of the question "is the
#                        position report behind an own fill?" has FAILED for
#                        the order now being asked
#                        (Trader._report_behind_until). The question is asked
#                        at every look of the order - the handler's, the
#                        Trader's entry, every look inside a wait - and a
#                        failed self-check is one line and one count per
#                        order, not per look: from the failure on, this order
#                        reads "not behind" without asking again. Opened and
#                        cleared where _PICTURE_WAIT_ENDS is.
#
# Like _QUOTE_HANDED_ON, none of them is an argument of the call a durable
# intent is fingerprinted over: no fingerprint knows they exist. (Whether the
# broker's position report is BEHIND a fill of an own order is reckoned per
# instrument in trader/trading/position_picture.py, from the fills and the
# position messages as they arrive: Trader._own_order_reported,
# Trader._note_position_report.)
_PICTURE_WAIT_ENDS: ContextVar[Optional[float]] = ContextVar('mmr_order_picture_wait', default=None)
_ROW_WITHOUT_SIZE: ContextVar[Optional[int]] = ContextVar('mmr_order_row_without_size', default=None)
_PICTURE_QUESTION_FAILED: ContextVar[bool] = ContextVar('mmr_order_picture_question_failed', default=False)


def position_picture_wait_begins() -> None:
    """Said by an RPC handler at its entry, for the order it is about to
    hand to the trader: this order's one wait for the position picture has
    not begun, no position read has been made for it, and no self-check of
    its question has failed. Three assignments; nothing is read, awaited or
    decided."""
    _PICTURE_WAIT_ENDS.set(None)
    _ROW_WITHOUT_SIZE.set(None)
    _PICTURE_QUESTION_FAILED.set(False)


def _position_picture_wait_is_over() -> None:
    """Said by the Trader's entry, the last place of an order that can wait:
    this order waits nowhere after this, and what its looks remembered is
    not the next order's. Two assignments."""
    _PICTURE_WAIT_ENDS.set(None)
    _PICTURE_QUESTION_FAILED.set(False)


# True while an expressive placement is served for an OPERATOR command (the
# operator's `approve`): when the broker REJECTS its closing entry, the
# working exits that entry cancelled are put back, each no larger than the
# position held at that moment (owner decision 4 of 2026-12-13: "after an IB
# rejection on an operator command the cancelled exits are put back no larger
# than the live position ... executor and emergency closes only report").
# Set by the RPC boundary around the call it makes for such an order
# (``put_back_on_rejection``) and so inherited by the halves of a
# position-crossing order; False everywhere else - the executor's approve,
# the emergency close, every other path - so they report what they cancelled,
# as before. Not an argument of any call: what the boundary hands to
# ``Trader.place_expressive_order`` is what it was, and no intent fingerprint
# changes.
_PUT_BACK_ON_REJECTION: ContextVar[bool] = ContextVar('mmr_order_put_back_on_rejection', default=False)


@contextmanager
def put_back_on_rejection(owner_name: Any) -> Iterator[None]:
    """For the placement made inside it: whether a broker REJECTION of its
    closing entry puts the working exits it cancelled back (owner decision
    4). The door is told by the order's OWNER name as the request gave it -
    the operator class ('', global, proposal, manual) is the operator's
    `approve`; a strategy's name is the executor's - and never by a word of
    a reply. An owner name that cannot be read states nothing: the order is
    then handled exactly as before and only reports."""
    try:
        operator_command = TradeExecutioner._owner_class(owner_name) == 'operator'
    except Exception:
        operator_command = False
    stated = _PUT_BACK_ON_REJECTION.set(operator_command)
    try:
        yield
    finally:
        _PUT_BACK_ON_REJECTION.reset(stated)


class _PutBack(tuple):
    """What ``Trader._restore_displaced`` answers: ``(restored, lost)``, the
    pair it always was to a caller that unpacks two lists, with two more
    lists for the reader that words the reply (``_account_for_displaced``).

    ``not_held``: the ids of exits that were NOT re-placed because the
    position is gone - flat, or on the side the order would add to.
    ``unread``: the ids of exits that were NOT re-placed because the position
    could not be read, on the door that put nothing back before (the
    operator's approve).
    ``cancel_asked``: for every RESTORED exit whose cancellation had already
    been asked for, and not confirmed, when the placement displaced it
    (``executioner.CancelAskedBeforeDisplaced``): the id it was re-placed
    under -> the id it had before. For the words of the reply only (the
    owner's answer B of 2026-12-16)."""
    not_held: list
    unread: list
    cancel_asked: dict

    def __new__(cls, restored: list, lost: list, not_held: list, unread: list,
                cancel_asked: Optional[dict] = None):
        put_back = super().__new__(cls, (restored, lost))
        put_back.not_held = not_held
        put_back.unread = unread
        put_back.cancel_asked = dict(cancel_asked or {})
        return put_back


def _after_a_failed_put_back(trader: Any, displaced: list, symbol: str) -> str:
    """How the sentence about exits that COULD NOT BE RESTORED ends: by
    what is working for the instrument at this moment (BUG-220).

    It used to end "— <symbol> IS UNPROTECTED." whatever was working,
    written from the list of lost ids alone. Two states made that false:

      * a take-profit that could not be put back beside its stop (the
        two legs of a filled bracket are 200 shares of exits on 100
        held): the stop IS working again;
      * a replacement the broker in fact took, read as a rejection (a
        warning that is no notice): putting the old stop back asks for
        the replacement's cancel, and when that cancel is not confirmed
        the old stop is "lost" - while the replacement may still be
        working.

    So the stops on the side of the exits that were cancelled are read
    once more, every working order of the instrument (the replacement
    that was judged rejected included):

      * a stop (STP / TRAIL ...) the broker reports working is named;
      * else a stop whose cancel was requested and has not been seen to
        end is named, and whether the instrument has a stop is called
        NOT CONFIRMED;
      * else - no stop working - the sentence ends as it always did.

    A read that cannot be made (no reader, an order book that cannot be
    read, an entry without an instrument) ends the sentence as it always
    did as well: UNPROTECTED is the alarm, and it is withdrawn only on
    evidence. Nothing is placed, cancelled or waited for, and the words
    bring in none a reply is filed by.
    """
    unprotected = f' — {symbol} IS UNPROTECTED.'
    try:
        reader = getattr(trader, 'every_working_order', None)
        if not callable(reader):
            return unprotected
        ended_elsewhere = getattr(trader, 'ended_elsewhere', None)
        sides: dict = {}
        for d_contract, d_order, _remaining in displaced:
            sides.setdefault((int(d_contract.conId), str(d_order.action).upper()), d_contract)
        working, cancel_asked = [], []
        for (_conid, action), d_contract in sides.items():
            for trade in reader(d_contract):
                order = trade.order
                if (str(order.action).upper() != action
                        or not str(order.orderType).upper().startswith(('STP', 'TRAIL'))
                        or (callable(ended_elsewhere) and ended_elsewhere(trade) is True)):
                    continue
                named = (f'order {order.orderId} '
                         f'({_order_words(trade.contract, order, num(order.totalQuantity, 0.0))})')
                status = trade.orderStatus.status
                if status in ('Submitted', 'PreSubmitted'):
                    working.append(named)
                elif status == 'PendingCancel':
                    cancel_asked.append(named)
        if working:
            return f'. Working for {symbol} now: {", ".join(working)}.'
        if cancel_asked:
            return (f'. A cancel was requested for {", ".join(cancel_asked)} and its end has not been seen: '
                    f'it may still be working or may already be gone, so whether {symbol} has a working stop '
                    f'is NOT CONFIRMED - check `mmr orders`.')
    except Exception as ex:
        logging.error('could not read what is working for %s after a failed put-back (the reply says '
                      'UNPROTECTED, as it did before this read existed): %s', symbol, ex)
    return unprotected


def _called_rejected_and_still_open(trade: Any, symbol: str) -> str:
    """The sentence an 'IB REJECTED' reply of the protective path adds when
    the order it calls rejected has NOT ended as far as this service knows;
    '' when it has (BUG-221).

    The verdict "rejected" is also given to an order that is live under the
    marker of a warning that is no notice (``order_acceptance.classify``).
    Nothing cancels that order, and until its status is one that ends an
    order it goes on counting as a working exit: seen after a strategy's
    rejected trailing stop for 100, the operator's close of the same 100
    shares was answered 'DEFERRED ... reserved by working reductions owned
    elsewhere' - behind an order whose owner had been told IB rejected it,
    in a reply that did not say the order still stood. Under the installed
    order library a marker status usually means the broker is still working
    the order.

    The sentence says so and sends the reader to `mmr orders`. It does NOT
    say to cancel the order: it may be a live protective stop, possibly the
    only one. REPORT ONLY - no cancel is sent and nothing stops counting;
    whether MMR should do either is the owner's. It brings in none of the
    words a reply is filed by.
    """
    try:
        status = str(trade.orderStatus.status)
        if status in Trader._TERMINAL_STATUSES:
            return ''
        asked = ('; a cancel was requested for it and its end has not been seen'
                 if status == 'PendingCancel' else '')
        return (f' Order {trade.order.orderId} has not ended as far as this service knows (status {status}'
                f'{asked}): it still reserves its shares here and may be working at IB - look at `mmr orders` '
                f'before placing another exit for {symbol}.')
    except Exception as ex:
        logging.error('could not read whether the order called rejected has ended (%s): the reply goes out '
                      'without that sentence: %s', symbol, ex)
        return ''


def _split_at_the_look(trader: Any, contract: Any, action: str, quantity: Any) -> SplitPlan:
    """``trader.split_for_order(contract, action, quantity)``, asked for the
    look before the order lock: the same resolver, the same answer and the
    same exceptions - only a failed contract of the split is not REPORTED
    from here (see ``_LOOK_BEFORE_THE_LOCK``). What the caller does with a
    look that could not be taken is the caller's, as before."""
    look = _LOOK_BEFORE_THE_LOCK.set(True)
    try:
        return trader.split_for_order(contract, action, quantity)
    finally:
        _LOOK_BEFORE_THE_LOCK.reset(look)


class _Valued(Tuple[float, bool]):
    """``Trader._tier_notional``'s answer for a quote that WAS read and is not
    one an opening may be valued on (owner decision 7): the tuple
    ``(notional, evaluable)`` it always was - the valuation on that quote as
    it stands, equal to the plain tuple and unpacked like it - that also
    carries ``why``, the sentence of the rule's clause that failed.

    The VALUE is not changed by the quote's state, on purpose. One of the
    two callers - the RPC handler's budget match of an approved amount -
    turns it into ``allow_open``, which is part of what a durable intent is
    fingerprinted over: were "not usable" answered as "not evaluable" there,
    the repeat of an approved order under its intent id would be "another
    payload" whenever the quote was usable at one attempt and not at the
    other, and its REDUCING part would be refused with it. So the finding
    rides beside the value, and is applied where an opening part is refused:
    by the approver tier at once (``enforce_approver_tier``), and for the
    budget match by the placement that follows it (``_QUOTE_GAP_FOUND``).

    It rides on the answer so that ``_tier_notional`` keeps its signature
    and its two values: its callers, and everything that stands in for it,
    are as they were. A plain tuple carries no finding."""
    why: str = ''


# What the budget match of an approved amount found about the quote it
# compared the amount on (owner decision 7), from the valuation to the
# placement of that order, in two steps:
#
#   _QUOTE_GAP_FOUND      (conId, the sentence) - or None: nothing found -
#                         left by the LAST Trader._tier_notional this task
#                         made on its own account. The RPC handler values the
#                         order and, in the same synchronous stretch, asks
#                         for the placement.
#   _QUOTE_GAP_HANDED_ON  what the outermost Trader.place_expressive_order
#                         TOOK from there at its first line - a finding is
#                         one placement's, and is cleared as it is taken -
#                         for as long as that placement lasts.
#
# Beside _QUOTE_HANDED_ON, and like it NOT an argument of the call a durable
# intent is fingerprinted over: no fingerprint knows it exists. The handler
# names nothing for it: it asks for the valuation and for the placement, as
# it always did. Read by Trader._place_expressive_order where an OPENING part
# is valued, and nowhere else; the approver tier's own valuation, made inside
# a placement, leaves nothing behind (Trader._tier_notional_why).
_QuoteGap = Optional[Tuple[Optional[int], str]]
_QUOTE_GAP_FOUND: ContextVar[_QuoteGap] = ContextVar('mmr_order_quote_gap_found', default=None)
_QUOTE_GAP_HANDED_ON: ContextVar[_QuoteGap] = ContextVar('mmr_order_quote_gap', default=None)


@contextmanager
def _quote_gap_taken_for_the_placement(take: bool) -> Iterator[None]:
    """Entered by ``Trader.place_expressive_order``. ``take`` is True for the
    OUTERMOST call: what the valuation before it found is taken - and
    cleared, whatever it is - and stands for as long as the placement lasts.
    A call made under the lock this task already holds (one half of an order
    through zero) takes nothing and inherits what its outer call took."""
    if not take:
        yield
        return
    found = _QUOTE_GAP_FOUND.get()
    _QUOTE_GAP_FOUND.set(None)
    token = _QUOTE_GAP_HANDED_ON.set(found)
    try:
        yield
    finally:
        _QUOTE_GAP_HANDED_ON.reset(token)


def _quote_gap_handed_on_for(contract: Any) -> Optional[str]:
    """What the budget match found about the quote OF THIS INSTRUMENT, or
    None when nothing was handed on for it."""
    handed = _QUOTE_GAP_HANDED_ON.get()
    if handed is None or handed[0] != _conid_or_none(contract):
        return None
    return handed[1]


# Why the placement this task is making may OPEN nothing although its caller
# verified it against an approved proposal: the request names that proposal
# by something that is not exactly an int (the owner's decision 69 of
# 2026-12-13, BUG-123). Given to the outermost Trader.place_expressive_order
# (``opening_withheld``), it stands for as long as that placement lasts and
# is read at ONE place: where Trader._place_expressive_order has classified
# the order, or the part of it the split made, and has READ it as opening.
# That part is refused there, under the order lock, on the read the placement
# is made from. A part the server reads as reducing the position never meets
# it, and neither does an order that is "not an exit" only because its
# position could not be read - a read that failed, a size that is no number,
# a row of the instrument that states no size (Trader._read_as_opening).
#
# Beside _QUOTE_GAP_HANDED_ON, and for its reason NOT an argument of the call
# a durable intent is fingerprinted over, and not ``allow_open`` withheld:
# the request is forwarded, claimed, hashed and - for every part that is an
# exit - placed exactly as it was before the rule. Judged before the lock, on
# the RPC handler's own look at the position, the rule refused a close the
# handler did not read as one (the position reported after its look, its
# position read failing) that the look under the lock places as the exit it
# is.
_OPENING_WITHHELD: ContextVar[Optional[str]] = ContextVar('mmr_order_opening_withheld', default=None)


@contextmanager
def _opening_withheld_for_the_placement(take: bool, why: str) -> Iterator[None]:
    """Entered by ``Trader.place_expressive_order``. ``take`` is True for the
    OUTERMOST call: what its caller stated stands - or nothing does - for as
    long as the placement lasts. A call made under the lock this task already
    holds (one half of an order through zero) states nothing and inherits
    what its outer call was given."""
    if not take:
        yield
        return
    token = _OPENING_WITHHELD.set(why or None)
    try:
        yield
    finally:
        _OPENING_WITHHELD.reset(token)


def opening_quote_refusal(symbol: Any, gap: str, *, placed_nothing: bool = True) -> str:
    """The words an OPENING is refused in when the quote it would be sized or
    valued on is not usable (owner decision 7). ``placed_nothing`` is False
    for the opening part of an order through zero: its reducing part WAS
    placed, so the sentence that says nothing was is left off there.

    None of the words a caller files a reply by."""
    said = f'{symbol}: no quote this opening can be sized or valued on - {gap}'
    return f'{said}. Nothing was placed.' if placed_nothing else said

# notes
# https://groups.io/g/insync/topic/using_reqallopenorders/27261173?p=,,,20,0,0,0::recentpostdate%2Fsticky,,,20,2,0,27261173
# talks about trades/orders being tied to clientId, which means we'll need to always have a consistent clientid


class AccountNotPinnedError(Exception):
    """The trader is not pinned to a valid, mode-matched IB account.

    Raised at connect time to refuse trading when ``ib_account`` is blank,
    not among IB's ``managedAccounts()``, or mismatched with the trading
    mode — any of which could let orders route to the wrong account on a
    multi-account login. A hard, fatal refusal (not retried).
    """


@dataclass
class _AccountPnLSubscription:
    """One IB request and the value actually received for that request."""

    ib: Any
    account: str
    pnl: Optional[PnL] = None
    callback: Optional[Callable[[PnL], None]] = None
    value: Optional[float] = None
    request_started: bool = False
    pending: list[tuple[PnL, Optional[float]]] = field(default_factory=list)


class _LinkState(NamedTuple):
    """What the last live requests to IB came back with (Trader.link_state)."""
    answering: Optional[bool]       # None: none has completed yet
    since: float                    # monotonic time of the first unanswered request in a row
    failures: int                   # unanswered requests in a row
    error: str
    ib: Any = None                  # the IB connection those requests were made on (every
                                    # reconnect makes a new object); None: not kept by a probe


def _named(ex: BaseException) -> str:
    """An exception as a log reader needs it. ``asyncio.TimeoutError`` has no
    text, so "snapshot incomplete: %s" printed nothing after the colon for the
    one failure it is most often (found 2026-11-16: 31 such lines during a
    network partition, none saying what had happened)."""
    text = str(ex).strip()
    name = type(ex).__name__
    return f'{name}: {text}' if text else f'{name} (no reply within the request deadline)'


def _is_transient_refusal(error: Any, refusal_class: Any = None) -> bool:
    """A refusal that sent nothing and describes a condition that can CHANGE.

    ``UNKNOWN:`` (could not evaluate) and ``DEFERRED:`` (a competing order or
    unconfirmed reservation holds the shares right now). With no broker order
    reserved, such an intent is journaled RETRYABLE so the SAME intent id can
    be claimed again and the request re-evaluated. ``DEFERRED:`` used to fall
    through to REJECTED, and a REJECTED intent replays its stored error on
    every retry: the executor keeps one close request and one intent id, so a
    deferred exit kept receiving the original refusal after the blocker was
    gone — cancelling its own stop before each attempt (review 2026-11-14).

    ``refusal_class`` is the class the code that WORDED the refusal stated
    for it (``SuccessFail.refusal_class``); for a RAISED refusal it is the
    attribute of that name on the exception, read here from ``error`` itself.
    A stated class decides, whatever the words: a sentence
    that holds text the caller supplied - "<symbol>: an opening limit order
    placed now ...", "daily turnover cap for <owner>: ..." - read the marker
    out of a contract called UNKNOWN or an owner called DEFERRED, and the
    same refused opening was filed "may be asked again" for that name and
    final for any other (BUG-180). A refusal that states no class (None, or
    a value that is not one) is read by its words, exactly as before: every
    DEFERRED: / UNKNOWN: refusal an EXIT receives is one of those.
    """
    if refusal_class is None:
        refusal_class = getattr(error, 'refusal_class', None)
    if refusal_class in REFUSAL_CLASSES:
        return refusal_class != REFUSAL_PLAIN
    text = str(error or '')
    return 'UNKNOWN:' in text or 'DEFERRED:' in text


def _opening_part_label(reserved_before: Optional[frozenset], reserved_after: Optional[frozenset],
                        error: Any) -> str:
    """'UNKNOWN' or 'REJECTED': what became of the opening part of a
    position-crossing order that did not answer with a placed order.

    EVIDENCE comes first: the order numbers reserved under the request
    before the opening part was asked for and after it. None reserved for
    it: nothing of it was sent, so it is REJECTED whatever its refusal says
    (the whole order is then journaled "partly placed"). The label used to be
    read off the word UNKNOWN anywhere in the refusal alone, so an opening
    part refused for "concentration unevaluable - UNKNOWN: working orders
    unreadable", or for a contract whose symbol is that word, turned a
    placed closing part and a cleanly refused opening part into an order of
    unknown outcome (BUG-180).

    An order WAS reserved for it and not released: the word decides, exactly
    as before - UNKNOWN for a lost receipt or an entry working beside a
    protective leg that ended, REJECTED for a refusal in plain words (the
    broker rejected the entry; a leg failed and the entry was rolled back).
    What a reserved opening part that ended in plain words should be CALLED
    is the owner's (decision N2; tests/test_multileg_verdict.py holds
    today's label), and this function does not decide it.

    ``None`` on either side: no request id is in force (a Trader with no
    order journal), so nothing is reserved anywhere and there is no evidence
    to read. The word decides, as it did.
    """
    worded_unknown = 'UNKNOWN' in str(error)
    if reserved_before is None or reserved_after is None:
        return 'UNKNOWN' if worded_unknown else 'REJECTED'
    reserved_for_it = bool(reserved_after - reserved_before)
    return 'UNKNOWN' if worded_unknown and reserved_for_it else 'REJECTED'


def _broker_quantity(value: Any, unreported: float) -> Optional[float]:
    """A quantity as a broker report carries it: ``unreported`` for ``None``
    (ib_async 3 leaves a status quantity ``None`` until TWS reports one), and
    ``None`` for anything that cannot be read as a quantity - not a number,
    NaN, an infinity, IBKR's unset sentinel, a negative. Never raises."""
    try:
        number = reported(value, unreported)
    except (TypeError, ValueError, ArithmeticError):
        return None
    return number if 0.0 <= number < UNSET_DOUBLE else None


def _reported_fill(trade: Any) -> Optional[float]:
    """How much of this Trade the broker has reported filled: the larger of
    its status's ``filled`` and the shares of its execution reports.

    ``0.0`` is "nothing reported filled"; ``None`` is "a report is there and
    cannot be read as a quantity" - which is not zero, and every reader here
    treats it as a fill it cannot size. Never raises."""
    status_filled = _broker_quantity(getattr(getattr(trade, 'orderStatus', None), 'filled', None), 0.0)
    if status_filled is None:
        return None
    fills = getattr(trade, 'fills', None)
    executed = 0.0
    for fill in fills if isinstance(fills, (list, tuple)) else ():
        shares = _broker_quantity(getattr(getattr(fill, 'execution', None), 'shares', None), 0.0)
        if shares is None:
            return None
        executed += shares
    return max(status_filled, executed)


def _ended_entry_fill_note(trades: list) -> str:
    """What to add to 'Order rejected by IB (entry status=...)' when the entry
    the broker ended had filled something first (BUG-31).

    The verdict "rejected" is read from the entry's LAST status word, so an
    entry that filled 9 of 23 and had its remainder cancelled is answered as
    rejected - and, when it has protective legs, the cancel loop has just
    sent a cancel for each of them. Both are today's behaviour and stay
    (what MMR should DO then is the owner's decision N2); what was missing is
    that the reply said neither. ``''`` when nothing is reported filled, so
    the reply of a plain rejection is byte for byte what it was.

    The words are an addition to an existing failure and choose their
    vocabulary accordingly: nothing here is a word a caller files a reply by
    (no UNKNOWN - ``_place_flip_split`` labels an opening half by it - and
    none of the executor's transport words). Direction-neutral: the entry can
    be a SELL. Never raises.
    """
    entry = trades[0]
    filled = _reported_fill(entry)
    if filled == 0.0:
        return ''
    ordered = _broker_quantity(getattr(getattr(entry, 'order', None), 'totalQuantity', None), math.nan)
    of_what = f'{ordered:g}' if ordered is not None else 'the quantity ordered'
    if filled is None:
        note = (f' after a fill whose size could not be read (of {of_what}) - what filled stands, '
                'only the remainder ended')
    else:
        note = f' after {filled:g} of {of_what} had filled - that fill stands, only the remainder ended'
    leg_ids = [getattr(getattr(leg, 'order', None), 'orderId', '?') for leg in trades[1:]]
    if leg_ids:
        note += (f'; a cancel was sent for its protective order(s) {leg_ids}, so what filled may have no '
                 'protective order working: see `mmr orders` and `mmr portfolio`, then protect or close it')
    return note


def _dead_leg_report(tracker: Any, trades: list) -> str:
    """The failure text for a multi-leg placement whose protective leg the
    broker has ALREADY ended unfilled, or ``''`` (BUG-31).

    Only the entry's verdict used to be read: BUY 23 with a stop the broker
    refused after its receipt (a price off the tick grid) answered success,
    was journaled SUBMITTED and its proposal marked EXECUTED, with the entry
    working and nothing protecting it.

    A REPORT, and best effort. It reads what the lifecycle tracker has
    recorded at this instant - no wait, no time under the account order
    lock - by the very rule the entry's own verdict is read by
    (``OrderLifecycleTracker._decisive``: Cancelled / ApiCancelled /
    Inactive). A leg the broker ends a moment later is not seen and the
    placement still answers success. It cancels nothing, sends nothing and
    refuses nothing: what MMR should do with the surviving orders is the
    owner's decision N2.

    Said only when a leg is dead with NO fill and no leg of the group has a
    fill: a take-profit that filled ends its sibling, and that is the
    bracket working. A fill that cannot be read counts as a fill (nothing is
    reported), so doubt leaves the reply as it was.

    The text starts with ``UNKNOWN:`` on purpose: for a position-crossing
    order ``_place_flip_split`` labels the opening half by that word, and an
    entry that is at the broker must never be labelled REJECTED. It names
    every order of the group with its status - the entry, the dead legs and
    the legs still working (a bracket with a dead take-profit still has its
    stop) - because the caller is left with no order ids.

    Never raises: a report that cannot be made leaves the reply as it was.
    """
    if len(trades) < 2:
        return ''
    try:
        from trader.trading.order_lifecycle import OrderLifecycleTracker

        def order_id_of(trade: Any) -> int:
            return int(getattr(trade.order, 'orderId', 0) or 0)

        def described(trade: Any, status: Any) -> str:
            return (f'{trade.order.orderType} {trade.order.action} (order {order_id_of(trade)}) '
                    f'status {status or "not reported yet"}')

        entry = trades[0]
        seen = []
        for leg in trades[1:]:
            status = tracker.latest_status(order_id_of(leg), trade=leg)
            decisive = OrderLifecycleTracker._decisive(status) if isinstance(status, str) else None
            seen.append((leg, status, decisive, _reported_fill(leg)))
        if any(decisive == 'filled' or filled != 0.0 for _leg, _status, decisive, filled in seen):
            return ''
        dead = [order_id_of(leg) for leg, _status, decisive, _filled in seen if decisive == 'rejected']
        if not dead:
            return ''
        entry_status = tracker.latest_status(order_id_of(entry), trade=entry) or 'not reported yet'
        group = [f'entry {described(entry, entry_status)}'] + [
            described(leg, status) + (', ended unfilled' if decisive == 'rejected' else '')
            for leg, status, decisive, _filled in seen]
        return (f'UNKNOWN: protective order(s) {dead} of this placement were ended by IB unfilled; '
                f'entry order {order_id_of(entry)} (status {entry_status}) was NOT cancelled and is not '
                f'protected by them. Every order of this placement: {"; ".join(group)}. Nothing was '
                'cancelled or sent again here: see `mmr orders` and `mmr portfolio`, then protect, close '
                'or cancel what is there')
    except Exception as ex:
        logging.error('place_expressive_order: could not read whether the broker has ended a protective '
                      'leg of this placement (its result stands as it is): %s', ex)
        return ''


def _policy_files_in_force(trader: Any) -> Optional[dict]:
    """For ``Trader.status()``: the full path of every policy file this
    service has in force, and whether they are in one directory -
    ``{'trader_config', 'trading_filter', 'position_sizing', 'one_directory'}``
    (trader.container.policy_files). None when they cannot be listed.

    The trader configuration is the file the limits are loaded from
    (connect(): TRADER_CONFIG when exported, else what the Container handed
    on, else the default file); the trading filter is the file the attached
    filter object reads, when it says. Found once per Trader: none of it
    changes while the process runs."""
    known = getattr(trader, '_policy_files', None)
    if isinstance(known, dict):
        return dict(known)
    try:
        from trader.container import default_config_path, policy_directories, policy_files
        files: dict = policy_files(
            os.getenv('TRADER_CONFIG') or getattr(trader, 'trader_config', '') or default_config_path())
        attached = getattr(getattr(getattr(trader, 'risk_gate', None), 'trading_filter', None), '_path', None)
        if isinstance(attached, (str, os.PathLike)):
            files['trading_filter'] = os.path.abspath(os.fspath(attached))
        files['one_directory'] = len(policy_directories(files)) <= 1
    except Exception as ex:     # noqa: BLE001 - status() is polled by every client; this is information
        logging.debug('status: the policy files in force could not be listed: %s', ex)
        return None
    if getattr(trader, 'risk_gate', None) is not None:      # connected: the filter object is the one in force
        trader._policy_files = files
    return dict(files)


def failed_self_check(failure: Any) -> Optional[BaseException]:
    """The failed self-check behind ``failure``: the ``deal.ContractError`` it
    is, or was raised from, or carries as the ``inner`` of a TraderException -
    None when there is none (and for anything that is not an exception).

    A self-check is a runtime contract on one of the small decisions an order
    passes through (order_split, reduction_capacity, order_structure ...). One
    that fails refuses the placement, an exit included; whether an exit should
    go out all the same is the owner's (decision 94). This only FINDS the
    failure so that it can be said; it decides nothing."""
    pending, looked_at = [failure], 0
    while pending and looked_at < 64:
        link = pending.pop(0)
        looked_at += 1
        if not isinstance(link, BaseException):
            continue
        if isinstance(link, deal.ContractError):
            return link
        pending.extend((link.__cause__, link.__context__, getattr(link, 'inner', None)))
    return None


def _self_check_named(violation: BaseException) -> Tuple[str, str, str]:
    """``(check, rule, kind)`` of a failed contract: the contracted function
    by its full name, the sentence of the clause that failed, and which side
    of the function it is about."""
    origin = getattr(violation, 'origin', None)
    name = getattr(origin, '__qualname__', None) or getattr(origin, '__name__', None)
    check = f'{getattr(origin, "__module__", None) or "?"}.{name}' if name else 'a contract that names no function'
    rule = str(getattr(violation, 'message', None) or '').strip() or 'a clause with no sentence of its own'
    kind = ('what the function was given' if isinstance(violation, deal.PreContractError) else
            "the function's own result" if isinstance(violation, deal.PostContractError) else
            type(violation).__name__)
    return check, rule, kind


def _failed_self_checks_stated(trader: Any) -> Optional[dict]:
    """For ``Trader.status()``: the self-checks that failed while an order was
    being placed since this start - ``{'count', 'checks': [{'check', 'rule',
    'kind', 'count', 'last_at', 'last_where', 'last_intent'}]}``, the most
    recent first. None when none has. An entry of a GUARDED check - one whose
    failure did not stop its order (``Trader._asked_guarded``) - carries
    ``'went_on': True`` as well; no other entry has the key."""
    recorded = getattr(trader, '_failed_self_checks', None)
    if not recorded:
        return None
    checks = sorted((dict(entry) for entry in recorded.values()), key=lambda entry: entry['last_at'], reverse=True)
    return {'count': sum(entry['count'] for entry in checks), 'checks': checks}


class Trader():
    def __init__(self,
                 ib_server_address: str,
                 ib_server_port: int,
                 trading_runtime_ib_client_id: int,
                 ib_account: str,
                 duckdb_path: str,
                 universe_library: str,
                 zmq_pubsub_server_address: str,
                 zmq_pubsub_server_port: int,
                 zmq_rpc_server_address: str,
                 zmq_rpc_server_port: int,
                 zmq_strategy_rpc_server_address: str,
                 zmq_strategy_rpc_server_port: int,
                 zmq_messagebus_server_address: str,
                 zmq_messagebus_server_port: int,
                 history_duckdb_path: str = '',
                 paper_trading: bool = False,
                 simulation: bool = False,
                 require_proposal_approval: bool = False,
                 approver_required_above_usd: float = 0.0,
                 approver_key: str = '',
                 proposal_ttl_hours: float = 24.0,
                 gateway_lost_after_s: float = 600.0,
                 opening_quote_max_age_s: float = quote_usability.DEFAULT_MAX_AGE_S,
                 ib_market_data_type: int = 3,
                 config_findings: tuple = (),
                 trader_config: str = ''):
        # The trader.yaml this service's Container read, as the Container hands
        # it on (Container.__init__ puts its path into the configuration).
        # connect() loads the risk limits from it, so that the account and the
        # limits of a service come from ONE file - when TRADER_CONFIG is not
        # set. When it is set the Container read THAT file, and connect() does
        # not use this attribute: the environment name of this parameter is
        # TRADER_CONFIG, so resolve() fills it from the same variable, but with
        # a leading `~` expanded, which is not how the Container opened it (see
        # connect()). '' - a Trader built without a Container - leaves
        # RiskLimits.load to its own rule (TRADER_CONFIG, else the default
        # path), which is what every Trader had before.
        self.trader_config: str = trader_config
        self.ib_server_address = ib_server_address
        self.ib_server_port = ib_server_port
        self.trading_runtime_ib_client_id = trading_runtime_ib_client_id
        self.ib_account = ib_account
        self.duckdb_path = duckdb_path
        self.history_duckdb_path = history_duckdb_path or duckdb_path
        self.universe_library = universe_library
        self._submitted_trades: list[Trade] = []
        self._order_lock: Optional[asyncio.Lock] = None
        self._order_lock_owner: Any = None
        self.simulation: bool = simulation
        self.paper_trading = paper_trading
        # When True, `place_order_simple` (the direct buy/sell RPC path) is
        # rejected unless the order is exit-class (it reduces the live broker
        # position — see order_reduces_exposure). All actionable new trades
        # must come in through `place_expressive_order`, which the approve()
        # CLI / helper use after a proposal is reviewed. Defensive gate
        # against LLM loops drifting off-plan and firing direct orders.
        self.require_proposal_approval: bool = require_proposal_approval
        # Server-side notional tier (Phase 2 proposer/approver split). When
        # approver_required_above_usd > 0, an exposure-INCREASING order whose
        # SERVER-RECOMPUTED notional exceeds the threshold requires a matching
        # approver_key (constant-time compared). 0 => feature OFF (default,
        # byte-identical to prior behaviour). The auto-executor is kept BELOW
        # the threshold by position sizing, so it carries no key and is
        # unaffected. Exit-class orders NEVER hit this gate — a close must
        # never need a key. The secret's canonical source is the process env
        # (MMR_APPROVER_KEY) which wins over YAML — YAML / .config / compose
        # env leak to a same-container proposer, so the operator delivers the
        # key out of band (a typed --approver-key or a services-only
        # secrets.env), never on a surface the proposer can read.
        self.approver_required_above_usd: float = approver_required_above_usd
        _env_key = os.environ.get('MMR_APPROVER_KEY')
        self.approver_key: str = _env_key if _env_key is not None else (approver_key or '')
        # What the trader.yaml this service started with states that nothing
        # understands (owner decision 15; trader/trading/config_findings.py):
        # the findings the Container made on the file, and the findings on the
        # two policy values this Trader HOLDS - which is what catches a value
        # that arrived through the environment (APPROVER_REQUIRED_ABOVE_USD=nan).
        # The service starts; while one stands every OPENING is refused
        # (opening_config_error), an exit is never asked. They are those of the
        # start: they end when the service is restarted on a corrected file,
        # not when the file is edited - the values in force are still the ones
        # read here.
        _stated = tuple(config_findings or ())
        self._config_findings: tuple = _stated + tuple(
            finding for finding in held_findings(require_proposal_approval, approver_required_above_usd)
            if finding not in _stated)
        # How long before an order the last tick of its quote may have arrived
        # for the quote to size or value an OPENING (owner decision 7;
        # trader/trading/quote_usability.py). Nothing on an order path asks
        # yet. A value that is no bound does NOT end the start - a refusal to
        # start takes the service's exits with it, and this key governs
        # openings only: it is one more finding (decision 15), and
        # _opening_quote_gap answers the sentence below for every quote.
        self._opening_quote_max_age_s: Optional[float] = None
        self._opening_quote_setting_error: Optional[str] = None
        try:
            self._opening_quote_max_age_s = quote_usability.max_age_seconds(opening_quote_max_age_s)
        except Exception:   # noqa: BLE001 - whatever the value is, it is not a bound
            self._opening_quote_setting_error = (
                f'{quote_usability.SETTING} is not usable ({opening_quote_max_age_s!r})')
            self._config_findings += (Finding(NOT_A_QUOTE_AGE, QUOTE_AGE),)
        # The market-data type the CONNECTION is set to at every connect and
        # reconnect (setup_subscriptions; owner decision 33: "connect-time type
        # a named setting"): 1 live, 2 frozen, 3 live or - where the account
        # has no live subscription - delayed (the default: what was always
        # sent), 4 delayed frozen. It governs the requests made after it that
        # state no type of their own: a live stream requested before any
        # quote or delayed request has switched the connection to 1.
        # Anything but one of those four whole numbers does NOT end the start
        # (a refusal to start takes the service's exits with it): the
        # connection is set to 3 and the value is one more finding
        # (decision 15).
        self.market_data: int = 3
        self._market_data_type_setting_error: Optional[str] = None
        if type(ib_market_data_type) is int and ib_market_data_type in (1, 2, 3, 4):
            self.market_data = ib_market_data_type
        else:
            self._market_data_type_setting_error = (
                f'{MARKET_DATA_TYPE} is not usable ({ib_market_data_type!r}); the connection is set to 3')
            self._config_findings += (Finding(NOT_A_MARKET_DATA_TYPE, MARKET_DATA_TYPE),)
        if self._config_findings:
            _said = '; '.join(finding.sentence for finding in self._config_findings)
            if self._opening_quote_setting_error is not None:
                _said += f' [{self._opening_quote_setting_error}]'
            if self._market_data_type_setting_error is not None:
                _said += f' [{self._market_data_type_setting_error}]'
            logging.error(
                'trader.yaml is not understood (%d finding(s)): %s. trader_service starts and serves every '
                'exit, and it sends NO opening order until it is restarted on a corrected file',
                len(self._config_findings), _said)
        # PENDING-proposal time-to-live (trader.data.proposal_expiry). The
        # authorization in place_expressive_order refuses to OPEN on a proposal
        # older than this, and the pulse sweeps stale PENDING rows to EXPIRED.
        # A malformed value raises here: a typo must not silently disable it.
        from trader.data.proposal_expiry import proposal_ttl
        self.proposal_ttl = proposal_ttl(proposal_ttl_hours)
        self._proposal_sweep_counter = 0
        self.zmq_pubsub_server_address = zmq_pubsub_server_address
        self.zmq_pubsub_server_port = zmq_pubsub_server_port
        self.zmq_rpc_server_address = zmq_rpc_server_address
        self.zmq_rpc_server_port = zmq_rpc_server_port
        self.zmq_strategy_rpc_server_address = zmq_strategy_rpc_server_address
        self.zmq_strategy_rpc_server_port = zmq_strategy_rpc_server_port
        self.zmq_messagebus_server_address = zmq_messagebus_server_address
        self.zmq_messagebus_server_port = zmq_messagebus_server_port

        # todo you can have up to 24 connections to IB Gateway
        # so we need to take this from single client, to multiple client
        self.client: IBAIORx
        self.data: TickStorage
        self.universe_accessor: UniverseAccessor

        # the live ticker data streams we have
        self.contract_subscriptions: Dict[Contract, ContractSink] = {}
        # the minute-by-minute MarketData stream's we're subscribed to
        self.market_data_subscriptions: Dict[SecurityDefinition, SecurityDataStream] = {}

        # current order book (outstanding orders, trades etc)
        self.book: BookSubject = BookSubject()
        # portfolio (current and past positions)
        self.portfolio: Portfolio = Portfolio()
        # In-memory set of conIds already present in the 'portfolio' universe.
        # Populated lazily on the first update_portfolio_universe() call
        # per session. Lets a burst of N positionEvent emissions (49 on
        # initial connect) short-circuit without 49× DuckDB reads when
        # nothing's actually changing. Huge win: the old path did one
        # `universe_accessor.get + dill.dumps + DuckDB write` per event
        # on the main loop.
        self._known_portfolio_conids: set = set()
        # pnl for current portfolio
        self.pnl: DataClassCache = DataClassCache[PnLSingle](lambda pnl: str((pnl.account, pnl.conId)))
        self.pnl_subscriptions: Dict[Tuple[str, int], DisposableBase] = {}
        self._pnl_subscriptions_lock: threading.Lock = threading.Lock()
        # PnLSingle remains a display feed. Risk needs the exact account total,
        # including positions closed by other clients before this process ran.
        self._account_pnl_lock = threading.RLock()
        self._account_pnl_subscription: Optional[_AccountPnLSubscription] = None
        self._currency_day: currency_day.Day = currency_day.NONE     # beside it, under its lock
        # The main event loop, captured on connect(). Used when IB callbacks
        # fire on threads other than the loop thread.
        self._main_loop: Optional[asyncio.AbstractEventLoop] = None
        # Risk gate — constructed in connect() before the RPC server serves.
        # Declared None here so gate consumers use hard attribute access and a
        # missing gate fails CLOSED (non-exit-class orders refused), never open.
        self.risk_gate: Optional[RiskGate] = None
        # takes care of execution of orders
        self.executioner: TradeExecutioner
        self.zmq_rpc_server: RPCServer[bus.TraderServiceApi]
        self.zmq_pubsub_server: MultithreadedTopicPubSub
        self.zmq_pubsub_contracts: Dict[int, Observable[IBAIORxError]] = {}
        self.zmq_pubsub_contract_filters: Dict[int, bool] = {}
        self.zmq_pubsub_contract_subscription: DisposableBase = Disposable()
        # conId -> (Contract, delayed). Remembered so live ticker subscriptions
        # can be re-established after an IB reconnect (the old market-data lines
        # die with the previous session). Survives reconnects; reset on a fresh
        # connect(). Without this the strategy tick feed silently dies on reconnect.
        self.zmq_pubsub_published_contracts: Dict[int, Tuple[Contract, bool]] = {}
        # conId -> viewer -> when its lease ends: the streams above that only
        # viewers asked for (view_contract). Not here = somebody needs it.
        self._stream_viewers: Dict[int, Dict[str, float]] = {}
        # Ticks the bounded publisher queue refused. Counted, never raised into
        # the shared Rx ticker stream: an exception there is terminal for every
        # subscriber and silenced the whole broadcast until restart.
        self.zmq_pubsub_dropped_ticks: int = 0
        self._pubsub_drop_logged_at: float = 0.0
        self._pubsub_drops_at_last_log: int = 0
        # Monotonic times the shared ticker subscription was rebuilt after an
        # error; bounds a tight rebuild loop on a broken source.
        self._publish_reestablish_times: List[float] = []
        # Coalesces the connected_event double-fire (eventkit emit + explicit call
        # on reconnect) so re-subscription doesn't run twice concurrently.
        self._in_connected_event: bool = False
        # Single sink for IB order-status truth (fill/cancel/reject events +
        # acceptance queries). Built here so it exists before the first
        # connected_event/setup_subscriptions runs; its event store is wired in
        # connect() and it's attached to orderStatusEvent in setup_subscriptions.
        from trader.trading.order_lifecycle import OrderLifecycleTracker
        self.order_tracker = OrderLifecycleTracker(None)
        self._execution_history_ready = False
        # The IB object whose replay set the flag above. Every reconnect
        # installs a fresh IB(), and a replay is a fact of the connection that
        # made it (_history_replayed).
        self._execution_history_ib: Optional[object] = None
        self._execution_replay_lock = asyncio.Lock()
        # Wall-clock instant the CURRENT session's broker replay completed;
        # None until it has. Reservations claimed after this instant, under
        # this client id, would have produced an order-status callback had
        # their send reached IB (see unobserved_reduction_quantity).
        self._execution_replay_completed_epoch: Optional[float] = None
        self._execution_replay_failed: bool = False
        # Identities behind the most recent unobserved-capacity evaluation,
        # so a DEFERRED reason can name what is reserving the shares.
        self._unobserved_reservation_detail: List[dict] = []
        # What that evaluation answered before the claims flagged
        # ``release_unrecorded`` in the detail were counted in.
        self._unobserved_beside_unrecorded: float = 0.0
        # account -> physical key -> the detail item of a claim that an
        # evaluation kept reserved because the record of its release could
        # not be written. The detail above is the LAST evaluation's and names
        # only that evaluation's instrument and side; this is what the
        # reservation listing and the pulse's count read, so that such a claim
        # goes on reading "blocking" while it goes on deferring exits. A
        # report's memory: nothing on the order path reads it, and an entry
        # ends when the claim is no longer among the account's unsettled rows
        # (_judged_reservations).
        self._releases_held_unrecorded: Dict[str, Dict[tuple, dict]] = {}
        # intent id -> the broker order ids this PROCESS reserved under it
        # (durably or in memory) and has not released before a send. It is
        # what still answers "an order of this intent is already out" while
        # the order journal cannot be asked (_run_order_intent); it is never
        # cleared, and it is gone at a restart.
        self._intents_with_reserved_orders: dict[str, set[int]] = {}
        # intent id -> the checksum of the request, for a refusal that
        # reserved no broker order and was made while a connection's setup
        # was owed (_setup_refusal_is_not_final). It lets the same request be
        # claimed again under its id when it is an exit (_run_order_intent);
        # an entry ends with that claim, and all of them at a restart.
        self._setup_owed_refusals: dict[str, str] = {}
        # Operator settlements taken while the order journal could not record
        # them, by physical key: what the journal will be told (``record``),
        # the claim as it was read (``row``) and whether a write of it is in
        # flight. They hold for this process only (see _load_reservations).
        self._pending_operator_settlements: Dict[tuple, dict] = {}

        self.zmq_strategy_client: RPCClient[strategy_bus.StrategyServiceApi]
        self.zmq_messagebus: MessageBusServer

        self.startup_time: dt.datetime = dt.datetime.now()
        self.last_connect_time: dt.datetime
        self.load_test: bool = False
        self.tws_client_ids: List[int] = [self.trading_runtime_ib_client_id, self.trading_runtime_ib_client_id + 1]
        self.scheduler: Optional[AsyncIOThreadSafeScheduler] = None

        # IB upstream connectivity tracking
        # These error codes indicate Gateway is connected locally but lost upstream IBKR connection
        self._ib_upstream_connected: bool = True
        self._ib_upstream_error: str = ''
        self._ib_upstream_ib: Any = None
        # Farms the gateway reports broken (trader/trading/ib_farms.py): the
        # only signal there is while the gateway itself cannot reach IBKR.
        self._ib_farms = FarmStatus()
        # The IB object the farm tracker's contents came from: a connection's
        # farm report belongs to that connection (see _farm_epoch).
        self._ib_farms_ib: Any = None
        self._ib_ping_completed: tuple[Any, float] | None = None
        # Read once, here, so a malformed value refuses to start the service
        # instead of surfacing in a pulse hours later.
        self._link_reconnect_after: int = self.link_reconnect_probes()
        # Gateway recovery (trader/trading/gateway_recovery.py): the gateway
        # logged out of IBKR with its API port up (2026-12-10). Read once,
        # here, so a malformed value refuses to start the service; 0 = nothing
        # is assessed or written.
        _need = gateway_marker.lost_after_seconds(gateway_lost_after_s, live=not paper_trading)
        self._gateway_watch: Optional[gateway_marker.UpstreamWatch] = (
            gateway_marker.UpstreamWatch(_BOOT_ID, 'paper' if paper_trading else 'live', _need) if _need else None)
        if not _need:
            # Otherwise only `mmr verify` shows that this half is off.
            logging.warning(
                'gateway recovery: gateway_lost_after_s is 0 - this trader_service states nothing for the '
                'gateway watchdog, so a gateway logged out of IBKR with its API port up will NOT be restarted')
        self._gateway_marker: Optional[gateway_marker.MarkerWriter] = None
        self._gateway_observation: Optional[gateway_marker.Observation] = None
        self._gateway_seen: Dict[str, Any] = {}
        self._gateway_restart_seen: Optional[gateway_marker.RestartRecord] = None
        self._gateway_restart_read: bool = False
        # What the standing ERROR "the gateway has been logged out of IBKR ..."
        # has said the watchdog will do (None: no such line stands).
        self._gateway_prospects_said: Optional[set] = None
        self._gateway_status_problem: Optional[str] = None

        self.disposables: List[DisposableBase] = []

    def trading_identity(self) -> dict:
        """The account and mode this trader places orders under, for a process
        that is about to send it an opening (owner decision 14a, BUG-86).

        ``account``: the account it is pinned to. ``paper_account``: whether
        that is a paper account, by the rule ``_assert_account_pinned``
        enforces (it starts with "D"). ``mode``: ``paper`` or ``live``, from
        this trader's own flag. ``boot_id``: this process, so a reader can tell
        a restarted trader from the one it asked before. No I/O.
        """
        account = self.ib_account if isinstance(self.ib_account, str) else ''
        return {
            'account': account,
            'paper_account': account.startswith('D'),
            'mode': 'paper' if self.paper_trading else 'live',
            'boot_id': _BOOT_ID,
        }

    def _assert_account_pinned(self, managed: list) -> str:
        """Verify the trader is pinned to exactly one configured account that
        IB actually manages, matching the trading mode. Returns the active
        account or raises ``AccountNotPinnedError``.

        This is the startup half of the account-safety story (the per-order
        half is the guard in ``TradeExecutioner.subscribe_place_order_direct``).
        The IB login can manage multiple accounts (e.g. a client sub-account
        plus a master/aggregate). If ``ib_account`` were blank, every order
        would be built with ``account=''`` and IB would route it to the
        *default* account — potentially the wrong one. So we refuse to start
        unless ``ib_account`` is non-empty AND present in ``managedAccounts()``.
        Paper accounts start with "D" (DU.../DF...); live accounts don't.
        """
        mode = 'paper' if self.paper_trading else 'live'
        if not self.ib_account:
            raise AccountNotPinnedError(
                f'SAFETY: no ib_account configured (trading_mode={mode}, managed={managed}). '
                'Set ib_paper_account / ib_live_account in trader.yaml or the IB_ACCOUNT env var. '
                'Refusing to continue.'
            )
        if not managed:
            raise AccountNotPinnedError(
                f'SAFETY: IB returned no managed accounts; cannot verify ib_account '
                f'"{self.ib_account}". Refusing to continue.'
            )
        if self.ib_account not in managed:
            raise AccountNotPinnedError(
                f'SAFETY: configured ib_account "{self.ib_account}" is not among IB managed '
                f'accounts {managed}. Refusing to continue.'
            )
        is_paper_account = self.ib_account.startswith('D')
        if self.paper_trading and not is_paper_account:
            raise AccountNotPinnedError(
                f'SAFETY: trading_mode is "paper" but ib_account "{self.ib_account}" looks live. '
                f'Managed accounts: {managed}. Refusing to continue.'
            )
        if not self.paper_trading and is_paper_account:
            raise AccountNotPinnedError(
                f'SAFETY: trading_mode is "live" but ib_account "{self.ib_account}" looks like a '
                f'paper account. Managed accounts: {managed}. Check your config.'
            )
        return self.ib_account

    @backoff.on_exception(backoff.expo, (ConnectionRefusedError, TimeoutError), max_tries=10, max_time=120)
    def connect(self):
        logging.debug('trading_runtime.connect() connecting to services: %s:%s' % (self.ib_server_address, self.ib_server_port))
        try:
            self.client = IBAIORx(
                ib_server_address=self.ib_server_address,
                ib_server_port=self.ib_server_port,
                ib_client_id=self.trading_runtime_ib_client_id,
                ib_account=self.ib_account,
            )
            self.data = TickStorage(self.history_duckdb_path)
            self.universe_accessor = UniverseAccessor(self.duckdb_path, self.universe_library)
            self.clear_portfolio_universe()
            self.contract_subscriptions = {}
            self.market_data_subscriptions = {}
            self.client.ib.connectedEvent += self.connected_event
            self.client.ib.disconnectedEvent += self.disconnected_event
            if self._gateway_watch is not None and self._gateway_marker is None:    # connect() is retried by backoff
                self._gateway_marker = gateway_marker.MarkerWriter(gateway_marker.marker_directory(), logging)
                self._gateway_marker.on_seen = self._gateway_files_seen
                # Replaces a previous process's last word ('down': no socket
                # yet). No loop is running here, so it is written where it stands.
                self._publish_gateway_state()
            # A connection is about to exist, so its subscription setup is owed:
            # until a setup has run to its end on the CURRENT IB object every
            # opening is refused (margin_checks). And from here on a setup that
            # does not complete outside the reconnect loop is this service's to
            # run again (connected_event): the first one runs as a task of IB's
            # connectedEvent that nobody awaits. Both are recorded before the
            # connect, inside which that task starts, and both are read with
            # getattr everywhere: a Trader that never connected owes neither.
            self._setup_owed = True
            self._setup_retry_owned = True
            self.client.connect()

            # Track IB upstream connectivity via error codes
            self._watch_ib_status()

            # Hard safety gate: refuse to run unless we're pinned to exactly
            # one configured account that IB actually manages (and it matches
            # the trading mode). See _assert_account_pinned for the rationale.
            managed = self.client.ib.managedAccounts()
            try:
                active_account = self._assert_account_pinned(managed)
            except AccountNotPinnedError:
                self.client.ib.disconnect()
                raise
            logging.info('trading mode verified: %s, account: %s', 'paper' if self.paper_trading else 'live', active_account)

            self.last_connect_time = dt.datetime.now()
            self.zmq_rpc_server = RPCServer[bus.TraderServiceApi](
                instance=bus.TraderServiceApi(self),
                zmq_rpc_server_address=self.zmq_rpc_server_address,
                zmq_rpc_server_port=self.zmq_rpc_server_port
            )
            self.zmq_pubsub_server = MultithreadedTopicPubSub(
                zmq_pubsub_server_address=self.zmq_pubsub_server_address,
                zmq_pubsub_server_port=self.zmq_pubsub_server_port
            )
            self.zmq_pubsub_server.start()

            self.zmq_messagebus = MessageBusServer(self.zmq_messagebus_server_address, self.zmq_messagebus_server_port)
            self.run(self.zmq_messagebus.start())

            self.zmq_pubsub_contracts = {}
            self.zmq_pubsub_contract_filters = {}
            self.zmq_pubsub_contract_subscription = Disposable()

            # connect to the strategy server
            self.zmq_strategy_client = RPCClient[strategy_bus.StrategyServiceApi](
                self.zmq_strategy_rpc_server_address,
                self.zmq_strategy_rpc_server_port,
                timeout=6,
            )

            # initialize event store and risk gate
            self.event_store = EventStore(self.duckdb_path)
            # The limits are those of the trader.yaml this service was started
            # with - the file its Container read - and which file that is, is
            # decided here as the Container decided it:
            #   * TRADER_CONFIG, when it is set. The Container opened that
            #     variable's value as it is written, and so does the loader
            #     when it is asked with no path. So it is asked with none - the
            #     call this line always made: with TRADER_CONFIG set, nothing
            #     about the limits has changed. It is NOT asked with
            #     self.trader_config there: resolve() fills that from the same
            #     variable but expands a leading `~`, and TRADER_CONFIG=~/x that
            #     no shell expanded is a file below a directory called `~` to
            #     the Container and a path under the home directory to
            #     resolve() - the account of one file, the limits of another.
            #   * otherwise the path the Container was handed - `--config`,
            #     else the default one - which it hands on as trader_config,
            #     by a name resolve() leaves alone (`./~...` for one that
            #     begins with `~`). Asked with no path, the loader would take
            #     the DEFAULT file: a service started with `--config X` and no
            #     TRADER_CONFIG took its account from X and its limits from
            #     another file.
            # getattr: fixtures build Traders with object.__new__. Such a
            # Trader, and one built without a Container (''), leave the loader
            # to its own rule.
            exported = os.getenv('TRADER_CONFIG')
            self.risk_gate = RiskGate(
                RiskLimits.load(None if exported else (getattr(self, 'trader_config', '') or None)),
                self.event_store)
            logging.info('risk limits: the risk_limits of %s (code defaults for what it does not state)',
                         exported or getattr(self, 'trader_config', '') or 'the default trader.yaml (~/.config/mmr)')

            # The order-lifecycle tracker itself is built in __init__ (so it
            # exists before the first connected_event runs); wire its event store
            # now that it's available.
            self.order_tracker.set_event_store(self.event_store)

            # load trading filters (allowlist/denylist)
            # Re-reads the YAML when it changes: `mmr filter deny X` must reach
            # the order path of a RUNNING service, not only the next restart.
            from trader.trading.trading_filter import ReloadingTradingFilter
            self.risk_gate.trading_filter = ReloadingTradingFilter()

            # Server-side notional-tier startup diagnostics (Phase 2). Announce
            # the active threshold and flag the operational footgun where the
            # position sizer's own cap could size an auto-executor trade ABOVE
            # the threshold (which would then be refused for lack of a key).
            # Only for a threshold that IS one. A value that is no amount is a
            # configuration finding (said at ERROR when this Trader was built,
            # every opening refused): comparing it here raised for text, which
            # ended the start and took the service's exits with it.
            _tier_threshold = usable_threshold(self.approver_required_above_usd)
            if _tier_threshold is None:
                logging.error(
                    "approver notional tier: 'approver_required_above_usd' is not an amount (%r); no opening "
                    'is sent until trader_service is restarted on a usable value (exits are served)',
                    self.approver_required_above_usd)
            elif _tier_threshold > 0:
                logging.info(
                    'approver notional tier ACTIVE: opens above $%.2f require an '
                    'approver key (key source: %s; exits always exempt)',
                    self.approver_required_above_usd,
                    'env MMR_APPROVER_KEY' if os.environ.get('MMR_APPROVER_KEY') is not None
                    else ('yaml' if self.approver_key else 'UNSET — all above-threshold opens will be refused'))
                # The tier now gates ALL exposure-increasing server paths
                # (approve AND direct buy/sell). Flag the split when the
                # proposer/approver separation isn't also enforced: a single
                # context can then both size the open and supply the key, which
                # the notional tier alone can't prevent.
                if not self.require_proposal_approval:
                    logging.warning(
                        'approver notional tier is ACTIVE but require_proposal_approval '
                        'is OFF — the direct buy/sell order path is tier-gated, yet the '
                        'proposer/approver split is NOT enforced. A large open is refused '
                        'without a key on every path, but nothing stops one context from '
                        'both proposing and supplying the key. Set require_proposal_approval: '
                        'true to enforce the split.')
                try:
                    from trader.trading.position_sizing import PositionSizingConfig
                    _sizing_max = PositionSizingConfig.load().max_position_usd
                    if _sizing_max > self.approver_required_above_usd:
                        logging.warning(
                            'position sizing max_position_usd ($%.2f) EXCEEDS the approver '
                            'threshold ($%.2f) — an auto-executor trade sized above the '
                            'threshold would be refused (no key). Set the threshold ABOVE '
                            'the auto-executor max sized notional.',
                            _sizing_max, self.approver_required_above_usd)
                except Exception as ex:
                    logging.warning('could not load position sizing config for approver-tier check: %s', ex)

            # fire up the executioner
            self.executioner = TradeExecutioner()
            self.executioner.connect(self)

            self.run(self.zmq_strategy_client.connect())
            self.run(self.zmq_rpc_server.serve())

        except KeyboardInterrupt:
            logging.info('connect() interrupted, shutting down')
            raise
        except (ConnectionRefusedError, TimeoutError):
            # Propagate un-wrapped so the @backoff.on_exception decorator on
            # connect() actually retries them. The old blanket `except Exception`
            # rewrapped these as TraderConnectionException, which backoff doesn't
            # match — so the retry decorator was dead code.
            raise
        except AccountNotPinnedError:
            # Fatal safety refusal — must never be retried or wrapped.
            raise
        except Exception as ex:
            raise trader_exception(self, TraderConnectionException, message='trading_runtime connect() exception', inner=ex)

    @log_method
    async def shutdown(self):
        # Every closing step runs, in this order, whatever an earlier one did:
        # the IB socket first, then the subscriptions and the messaging
        # endpoints, the request server, the order record, the IB client. A
        # step that raises is logged at ERROR by name and the FIRST failure is
        # raised again at the end (trader_service reports it). Until
        # 2026-12-15 the steps were a plain list: one that raised - or an
        # object the start had not built yet - skipped everything after it, so
        # the order record was neither written out nor closed and requests
        # were still answered until the process exited. An object that does
        # not exist is skipped (the IB client of a Trader that never
        # connected; the request server of a start still inside its connect).
        #
        # Said before the socket is closed: a reconnect loop that is already
        # running (disconnected_event) reads this before each attempt, after
        # each wait and when a connect returns, and ends. Detaching the two
        # handlers below only keeps THIS disconnect from starting a loop; one
        # that an outage had started went on, connected again after shutdown
        # had returned - a new session under the service's client id - and
        # ran its setup on what the stop had disposed. Never cleared: a Trader
        # that has been shut down is not connected again.
        self._shutdown_requested = True
        failures: List[Exception] = []

        def failed(step: str, ex: Exception) -> None:
            logging.error('shutdown: closing %s failed (%s: %s); the closing steps after it still run',
                          step, type(ex).__name__, ex)
            failures.append(ex)

        def close_now(step: str, close: Callable[[], Any]) -> None:
            try:
                close()
            except Exception as ex:
                failed(step, ex)

        async def close_off_loop(step: str, close: Callable[[], Any]) -> None:
            try:
                await asyncio.to_thread(close)
            except Exception as ex:
                failed(step, ex)

        close_now('the account PnL subscription', self._invalidate_account_pnl)
        client = getattr(self, 'client', None)
        ib = getattr(client, 'ib', None)
        if ib is not None:
            def detach() -> None:
                ib.connectedEvent -= self.connected_event
                ib.disconnectedEvent -= self.disconnected_event

            close_now('the IB event handlers', detach)
            close_now('the IB socket', lambda: ib.disconnect())
        _writer = getattr(self, '_gateway_marker', None)
        if _writer is not None:
            close_now('the gateway statement', self._publish_gateway_state)     # 'down': the socket is closed
            await close_off_loop('the gateway statement', lambda: _writer.drain(2.0))

        for contract, sink in list(self.contract_subscriptions.items()):
            close_now('a ticker sink', lambda sink=sink: sink.dispose())

        close_now('the ticker publication', lambda: self.zmq_pubsub_contract_subscription.dispose())

        # for security_definition, security_datastream in self.market_data_subscriptions.items():
        #   security_datastream.dispose()

        for disposable in list(self.disposables):
            close_now('a subscription', lambda disposable=disposable: disposable.dispose())

        close_now('the order book', lambda: self.book.dispose())
        for step, name, method in (('the publisher', 'zmq_pubsub_server', 'stop'),
                                   ('the message bus', 'zmq_messagebus', 'stop'),
                                   ('the strategy client', 'zmq_strategy_client', 'close')):
            resource = getattr(self, name, None)
            close = getattr(resource, method, None)
            if callable(close):
                await close_off_loop(step, close)
        # ROUTER socket/task ownership belongs to this asyncio thread.
        rpc_server = getattr(self, 'zmq_rpc_server', None)
        if rpc_server is not None:
            close_now('the RPC server', lambda: rpc_server.close())
        if getattr(self, 'order_tracker', None) is not None:
            try:
                # With close()'s own default budget, spelled as it always was
                # (tests/test_service_entrypoints.py pins the call).
                await asyncio.to_thread(self.order_tracker.close)
                await asyncio.to_thread(self._say_what_the_order_record_left, self.order_tracker)
            except Exception as ex:
                failed('the order record', ex)
        if client is not None:
            try:
                await client.shutdown()
            except Exception as ex:
                failed('the IB client', ex)
        if failures:
            raise failures[0]

    @staticmethod
    def _say_what_the_order_record_left(tracker: Any) -> None:
        """One line when the order record was closed with something unwritten.

        The tracker's close() waits (5 s) for the broker events it has been
        handed to reach the journal and for their audit copies to reach the
        event store, and ignores the answer: a flush that gave up said
        nothing. What is left is read here, after the close, when both
        writer threads have been told to stop. Report only - it never fails
        the stop, and a tracker that cannot be asked is passed over."""
        try:
            health = getattr(tracker, 'health', None)
            unwritten = int(health.get('pending', 0) or 0) if isinstance(health, dict) else 0
            if unwritten > 0:
                logging.error(
                    'shutdown: the order record was closed with %d broker order event(s) not yet in the '
                    'journal: they are lost with this process, and the next start reads those orders as '
                    'the journal last had them', unwritten)
                return
            pending_outbox = getattr(tracker, '_pending_outbox', None)
            if callable(pending_outbox) and pending_outbox():
                logging.warning(
                    'shutdown: the order record was closed with audit copies not yet delivered to the event '
                    'store; every order event is in the journal, and the next start delivers the copies')
        except Exception as ex:
            logging.warning('shutdown: what the order record left unwritten could not be read (%s: %s)',
                            type(ex).__name__, ex)

    @log_method
    def reconnect(self):
        # this will force a reconnect through the disconnected event
        self._invalidate_account_pnl()
        self.client.ib.disconnect()

    def _schedule_reconnect(self) -> None:
        """Force the reconnect path from inside an IB callback.

        Not inline: closing the socket while ib_async is still dispatching the
        event that asked for it re-enters its own handlers. An attempt already
        in progress will resubscribe on its own.
        """
        if getattr(self, '_reconnecting', False):
            return
        try:
            asyncio.get_running_loop().call_soon(self.reconnect)
            return
        except RuntimeError:
            pass
        # Called off the loop (an IB callback thread): hand it to the main loop.
        # With no loop at all there is nothing to reconnect ON; say so.
        main_loop = getattr(self, '_main_loop', None)
        if main_loop is not None and main_loop.is_running():
            main_loop.call_soon_threadsafe(self.reconnect)
        else:
            logging.warning('reconnect requested but no event loop is running; not reconnecting')

    def _ib_setup_pending(self) -> bool:
        """A subscription setup is owed and has not run to its end on the
        CURRENT IB object - at the first connect, and again after every
        reconnect (each one makes a new IB object). The shared opening policy
        refuses on it; no exit path reads it. A Trader on which neither
        connect() nor connected_event ever ran owes no setup."""
        if not getattr(self, '_setup_owed', False):
            return False
        complete = getattr(self, '_setup_complete_ib', None)
        return complete is None or complete is not self.client.ib

    def _request_is_an_exit_by_direction(self, arguments: Any) -> bool:
        """Does the request - the bound arguments of an order entry point -
        ask for an order the server classifies as an exit, judged by its
        DIRECTION against the position held now? ``order_reduces_exposure``
        is asked, the classifier itself. A request sized by an amount states
        no quantity (``mmr sell X --amount N``); the classifier is
        direction-aware and not size-clamped, and answers False for a
        quantity that is not positive, so such a request is asked with a
        nominal one. Local reads only; never raises."""
        try:
            contract, quantity = arguments.get('contract'), arguments.get('quantity', 0)
            if not quantity and arguments.get('equity_amount'):
                quantity = 1.0
            return contract is not None and self.order_reduces_exposure(
                contract, str(arguments.get('action', '')), quantity) is True
        except Exception as ex:
            logging.warning('whether a request refused while a connection setup is owed is an exit could not '
                            'be read (%s); it is treated as an opening', _named(ex))
            return False

    def _setup_refusal_is_not_final(self, arguments: Any) -> bool:
        """Is a refusal made NOW, with no broker order reserved, one that must
        not stand for good under its intent - because a connection's setup is
        owed (owner decision 17a: "opens refused, exits served until setup
        completes")? ``_run_order_intent`` asks, for a refusal it has filed
        REJECTED; True makes this process REMEMBER the intent. The row's
        status, and so everything a caller is told about the intent, is not
        touched: the memory only lets the same intent id be claimed again
        when the request is an exit at the time it is repeated.

        Two states, and no other:

        * the setup is owed on a connection that is UP and on which the
          account's positions have not been read. The process cannot tell an
          exit from an opening there: it takes the account for flat, a close
          for an opening, and the shared opening policy refuses it
          (margin_checks). That refusal was replayed under the intent after
          the setup had read the positions - a close refused for good as an
          opening, which the tree before the setup was retried had placed.
        * the link is DOWN because this service closed it to run a failed
          setup again (connected_event), and the request is an exit by its
          direction (``_request_is_an_exit_by_direction``) - or no positions
          were read on the IB object in force (the first state, with the link
          down). Before the retry existed the socket stayed up there and the
          exit was placed.

        A link that is down for any other reason, a connection whose setup
        has completed, and an opening refused with the positions read are not
        remembered. Local reads only; never raises."""
        try:
            if not self._ib_setup_pending():
                return False
            ib = self.client.ib
            connected = ib.isConnected() is True
            if not connected and getattr(self, '_setup_rerun_forced', False) is not True:
                return False
            if getattr(self, '_positions_synced_ib', None) is not ib:
                return True
            return not connected and self._request_is_an_exit_by_direction(arguments)
        except Exception as ex:
            logging.warning('whether a refusal made while a connection setup is owed may be asked again could '
                            'not be read (%s); it is filed as it was', _named(ex))
            return False

    def __update_positions(self, positions: Union[List[Position], Position]):
        logging.debug('__update_positions')
        if type(positions) is Position:
            self.portfolio.add_position(positions)
        elif type(positions) is list:
            for position in positions:
                self.portfolio.add_position(position)
        # ... and the SIZE the broker has now told for each of these
        # instruments, beside what the own fills say it should be (see
        # _position_picture_behind). A note and a wake; it never raises.
        self._note_position_report(positions)

    def __update_portfolio(self, portfolio_item: PortfolioItem):
        # TRACE, not DEBUG: this fires on every portfolio mark (thousands per
        # session) and at DEBUG it dominated trader_service_<ts>.log.
        logging.log(TRACE, '__update_portfolio')
        self.portfolio.add_portfolio_item(portfolio_item=portfolio_item)
        # Which live result of it was there already: another one, later on, is newer than this row (_get_portfolio_summary_sync).
        key = str((portfolio_item.account, portfolio_item.contract.conId))
        self.__dict__.setdefault('_live_when_the_row_came', {})[key] = getattr(getattr(self, 'pnl', None), 'cache_last_updated', {}).get(key)
        # Schedule the async universe update onto the trader's main loop even
        # when this callback fires on an IB/eventkit thread. The old code fell
        # back to a *synchronous* disk-IO path in that case, which blocked
        # every other IB event on the callback thread.
        coro = self.update_portfolio_universe(portfolio_item)
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(coro)
            return
        except RuntimeError:
            pass

        main_loop = self._main_loop
        if main_loop is not None and main_loop.is_running():
            asyncio.run_coroutine_threadsafe(coro, main_loop)
        else:
            # Truly no loop available (shutdown path, tests). Fall back to the
            # sync version but close the coroutine to avoid "never awaited".
            coro.close()
            self._update_portfolio_universe_sync(portfolio_item)

    def __dataclass_server_put(self, message: DataClassEvent):
        # logging.debug('__dataclass_server_put: {}'.format(message))
        self.zmq_pubsub_server.put(('dataclass', message))

    async def _update_position_pnl(self, item: PortfolioItem, on_error):
        """Own a single P&L subscription for the life of a non-flat holding.

        Never interpret an unreadable size as a close. Serialize updates on
        the service loop so a close followed by a reopen cancels only the
        original line. Account-level P&L is independent of these lines.
        """
        contract = item.contract
        size = num_or_none(item.position)
        if (not contract or not contract.conId or size is None or not math.isfinite(size)
                or (self.ib_account and item.account != self.ib_account)):
            return
        key = (item.account, contract.conId)
        if not hasattr(self, '_pnl_update_lock'):
            self._pnl_update_lock = asyncio.Lock()
        async with self._pnl_update_lock:
            previous = self.pnl_subscriptions.get(key)
            try:
                if size == 0:
                    if previous is not None:
                        await self.client.cancel_single_pnl(contract)
                        previous.dispose()
                        with self._pnl_subscriptions_lock:
                            self.pnl_subscriptions.pop(key, None)
                        if previous in self.disposables:
                            self.disposables.remove(previous)
                elif previous is None:
                    stream = await self.client.subscribe_single_pnl(contract)
                    handle = stream.subscribe(self.pnl.create_observer(error_func=on_error))
                    self.disposables.append(handle)
                    with self._pnl_subscriptions_lock:
                        self.pnl_subscriptions[key] = handle
            except Exception as ex:
                logging.warning('Failed to update PnL for %s: %s', contract, ex)

    @log_method
    async def setup_subscriptions(self):
        if not self.is_ib_connected():
            raise ConnectionError('not connected to interactive brokers')
        # Start this independently of portfolio events: a flat account can
        # still have a daily loss. reqPnL sends without waiting for a callback.
        self._ensure_account_pnl_subscription()

        def handle_subscription_exception(ex):
            exception = trader_exception(self, TraderException, message='setup_subscriptions()', inner=ex)
            raise exception

        def handle_completed():
            logging.debug('handle_completed()')

        # have the book subscribe to all relevant trade events
        await self.book.subscribe_to_eventkit_event(
            [
                self.client.ib.orderStatusEvent,
                self.client.ib.orderModifyEvent,
                self.client.ib.newOrderEvent,
                self.client.ib.cancelOrderEvent,
                self.client.ib.openOrderEvent,
            ]
        )

        # Feed the order-lifecycle tracker directly from the CURRENT ib's
        # orderStatusEvent. Use connect(keep_ref=True) — eventkit defaults to a
        # WEAK reference, which silently drops a freshly-bound method handler; a
        # strong ref guarantees delivery. disconnect-then-connect keeps exactly
        # one registration across reconnects (the ib instance is fresh each time).
        if getattr(self, 'order_tracker', None) is not None:
            _ev = self.client.ib.orderStatusEvent
            try:
                _ev.disconnect(self.order_tracker.on_trade)
            except Exception:
                pass
            _ev.connect(self.order_tracker.on_trade, keep_ref=True)
            logging.info('order-lifecycle tracker attached to orderStatusEvent')
            exec_event = self.client.ib.execDetailsEvent
            try:
                exec_event.disconnect(self.order_tracker.on_execution)
            except Exception:
                pass
            exec_event.connect(self.order_tracker.on_execution, keep_ref=True)
            # ... and, beside the tracker, the Trader's own note of the same
            # two messages: how much MORE of one of this client's orders was
            # seen to have traded, which the size the broker reports for the
            # instrument has then to reflect (see _position_picture_behind).
            # Registered exactly once per IB object, like the tracker's.
            #
            # "More" is more than this PROCESS knows of the order, so what it
            # knows is taken first, from what the connection already lists
            # (_own_orders_listed): an order that had partly filled before
            # this process started, or during an outage, is history - its
            # next status, the confirmation of its cancel included, reports
            # no fill seen now. An order this process sends starts at nothing
            # filled (newOrderEvent: ib_async emits it from placeOrder for a
            # new order, and for no order a connection loads).
            self._own_orders_listed()
            for event, note in ((_ev, self._own_order_reported), (exec_event, self._own_order_reported),
                                (self.client.ib.newOrderEvent, self._own_order_sent),
                                (exec_event, self._currency_trade_filled)):
                try:
                    event.disconnect(note)
                except Exception:
                    pass
                event.connect(note, keep_ref=True)
            self._execution_history_ready = False
            self._execution_history_ib = None
            await self._replay_broker_executions()


        positions_observer = Observer(
            on_next=self.__update_positions,
            on_error=handle_subscription_exception,
            on_completed=handle_completed
        )

        positions_disposable = (await self.client.subscribe_positions()).subscribe(positions_observer)
        # subscribe_positions awaited a complete reqPositions round trip on THIS
        # connection, so from here an empty ib.positions() means "flat", not
        # "not loaded yet". See get_positions.
        self._positions_synced_ib = self.client.ib
        # ... and a complete read reflects every fill seen before it: it
        # settles every instrument, listed or not (an instrument that is
        # flat now has no row). An order waiting for this read, or for the
        # report after a fill, is woken (_position_picture_behind).
        self._note_positions_read()
        self.disposables.append(positions_disposable)

        portfolio_disposable = (await self.client.subscribe_portfolio()).subscribe(AnonymousObserver(
            on_next=self.__update_portfolio,
            on_error=handle_subscription_exception,
        ))
        self.disposables.append(portfolio_disposable)

        # subscribe to all portfolio changes, then make sure we're subscribing to the pnl for each
        def __subscribe_pnl(portfolio_item: PortfolioItem):
            task = self._update_position_pnl(portfolio_item, handle_subscription_exception)
            try:
                loop = asyncio.get_running_loop()
                loop.create_task(task)
                return
            except RuntimeError:
                pass

            # Off-loop-thread callback: hand off to the main loop if captured,
            # otherwise fall back to the legacy sync-run path.
            main_loop = self._main_loop
            if main_loop is not None and main_loop.is_running():
                asyncio.run_coroutine_threadsafe(task, main_loop)
            else:
                self.run(task)

        disposable = (await self.client.subscribe_portfolio()).subscribe(
            AnonymousObserver(
                on_next=__subscribe_pnl,
                on_error=handle_subscription_exception,
            )
        )
        self.disposables.append(disposable)

        pnl_router_disposable = self.pnl.subscribe(on_next=self.__dataclass_server_put, on_error=handle_subscription_exception)
        self.disposables.append(pnl_router_disposable)

        # push book updates
        def __update_book(trade_order: Union[Trade, Order]):
            event = UpdateEvent(trade_order)
            self.__dataclass_server_put(event)

        book_update_disposable = self.book.subscribe(
            Observer(
                on_next=__update_book,
                on_error=handle_subscription_exception,
            )
        )
        self.disposables.append(book_update_disposable)

        # make sure we're getting either live, or delayed data
        self.client.ib.reqMarketDataType(self.market_data)

        # Through the Trader's one all-clients read, so that what this answer
        # lists is what "an order another client placed is still working"
        # means on this connection (owner decision 12; ended_elsewhere).
        ib = self.client.ib
        orders = await self.reread_all_open_orders(30.0)
        # The book takes the answer in. When the answer is a COMPLETE read of
        # this connection, an order the previous session left `Disconnected`
        # that it does not list stops counting as open (owner decision 11:
        # "old-session Disconnected orders stop counting once the new
        # session's read completes"). Complete is what it is for the
        # all-clients view (_record_all_clients_answer): the socket the answer
        # arrived on is still this connection's and connected, and the answer
        # is certainly this request's. Anything else releases nothing - the
        # orders are fed as they always were (a read that raised never gets
        # here).
        if ib is self.client.ib and ib.isConnected() is True and self._no_request_given_up(ib):
            released = self.book.resync(orders)
            if released:
                logging.info(
                    '%d order(s) the previous session left Disconnected are not among the broker\'s open '
                    'orders and are no longer counted as open: %s', len(released),
                    ', '.join(f'permId {key[1]}' if key[0] == 'permId' else f'{key[1]} (client {key[0]})'
                              for key in released))
        else:
            for o in orders:
                self.book.on_next(o)

        # ensure that pnl is getting pumped out of zmq
        if self.scheduler is None:
            self.scheduler = AsyncIOThreadSafeScheduler(asyncio.get_running_loop())
        scheduled_disposable = self.scheduler.schedule_periodic(10, lambda x: self.pnl.post_all())
        self.disposables.append(scheduled_disposable)

        # heartbeat: one INFO line per 30s proving the service is alive and
        # what it believes about the IB socket. All fields are local reads —
        # never blocks the loop.
        pulse_disposable = self.scheduler.schedule_periodic(30, lambda x: self._log_pulse())
        self.disposables.append(pulse_disposable)
        # A startup replay that timed out leaves replay_required=True, which
        # refuses every open. Keep retrying on the same scheduler.
        self._start_execution_replay_retry()
        # Last, and nowhere earlier: the setup ran to its end on this IB
        # object. Until then every opening is refused (_ib_setup_pending).
        self._setup_complete_ib = self.client.ib
        self._setup_rerun_forced = False    # a setup completed: no forced re-run is under way

    def _watch_ib_status(self) -> None:
        """Follow what IB says about its own connectivity: the error stream
        (1100 / 1101 / 1102, broken farms) and the "farm is OK" messages,
        which IBAIORx keeps out of that stream and hands to listeners."""
        self.client.error_subject.subscribe(AnonymousObserver(
            on_next=self._on_ib_error,
            on_error=lambda e: None,
        ))
        listeners = self.client.farm_ok_listeners
        if self._on_farm_ok not in listeners:
            listeners.append(self._on_farm_ok)

    def _on_farm_ok(self, code: int, message: str) -> None:
        """A farm's broken spell is over (2104 / 2106 / 2107 / 2158)."""
        self._farm_epoch().note(int(code), str(message or ''), time.monotonic())
        self._note_an_outage(int(code), str(message or ''))
        watch = getattr(self, '_gateway_watch', None)
        if watch is not None and int(code) in (2104, 2106, 2158):     # OK - "inactive" is not a sign of life
            watch.farm_ok(getattr(getattr(self, 'client', None), 'ib', None), time.monotonic())
            seen = getattr(self, '_gateway_observation', None)
            if seen is not None and seen.statement.state == gateway_recovery.LOST:
                self._publish_gateway_state()     # the count starts again: say so now, not at the next pulse

    def _note_an_outage(self, code: int, message: str) -> None:
        """After an outage the streams are asked for anew (``ib_farms.StreamsOwed``): they had trades and no quotes. Never raises."""
        try:
            ib = self.client.ib
            if self.__dict__.get('_streams_owed', (None, None))[0] is not ib:
                self._streams_owed = (ib, ib_farms.StreamsOwed())
            if not self._streams_owed[1].note(code, message):
                return
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:                # what IB says is told on its loop; a caller without one has no streams
                return
            if (waits := self.__dict__.pop('_streams_wait', None)) is not None:
                waits.cancel()
            self._streams_wait = loop.call_later(ib_farms.StreamsOwed.QUIET_S, self._ask_for_the_streams_anew, ib)
        except Exception as ex:
            logging.warning('whether the market data streams have to be asked for anew could not be told (IB message %s): %s', code, _named(ex))

    def _ask_for_the_streams_anew(self, ib: Any) -> None:
        try:
            if self.client.ib is not ib or ib.isConnected() is not True or self._ib_upstream_connected is not True:
                return                          # a connection of its own has streams of its own; and what is cut again says so when it is back
            self._streams_owed[1].asked()
            count = self.client.renew_streams()
            self._quotes_gone_here(ib).all_asked()
            logging.info('asked IB anew for %d market data streams after an outage: those that it had left open tell of trades, and no longer of bid and ask', count)
        except Exception as ex:
            logging.error('the market data streams could not be asked for anew after an outage (%s): the bid and ask of what is held can be those of '
                          'before it, until trader_service is restarted', _named(ex))

    def _quotes_gone_here(self, ib: Any) -> ib_farms.QuotesGone:
        if self.__dict__.get('_quotes_gone', (None, None))[0] is not ib:
            self._quotes_gone = (ib, ib_farms.QuotesGone())
        return self._quotes_gone[1]

    def _look_for_lost_quotes(self) -> None:
        """At every pulse: a stream that tells of trades and not of bid and ask is asked for anew (``ib_farms.QuotesGone``). Never raises."""
        try:
            ib = self.client.ib
            if ib.isConnected() is not True or self._ib_upstream_connected is not True:
                return
            due = self._quotes_gone_here(ib).look(time.monotonic(), self.client.what_streams_tell())
            if due:
                names, turn = self.client.renew_some_streams(due), max(due.values())
                (logging.warning if turn == 4 else logging.info)(
                    'asked IB anew for the stream of %s: new trades, and no new bid and ask (time %d in a row)', ', '.join(names), turn)
        except Exception as ex:
            logging.warning('whether the streams still tell of bid and ask could not be seen: %s', _named(ex))

    def _on_ib_error(self, error: IBAIORxError):
        """Track IB upstream connectivity from error codes.

        IB distinguishes two severities we care about:

        1. **1100 / 1101 / 1102**: full gateway↔IBKR connectivity. 1100 means
           trading is actually disabled. This is the only IB error code
           that clears ``ib_upstream_connected``; local socket loss also
           makes the upstream session unavailable.

        2. **2103 / 2105 / 2157** (and the codes that end them): per-data-farm status messages. IB
           Gateway has multiple farms (``usfarm``, ``euhmds``,
           ``cashfarm``, ``usfuture``, ...) and sends these warnings
           any time one farm briefly hiccups. Other farms stay up,
           trading keeps working, the Gateway UI stays green. Treating
           these as a hard disconnect produced false-positive "Gateway
           broken" warnings in the CLI while the user could see real-
           time P&L updating normally.

        Per-farm state is tracked by name (``ib_farms.FarmStatus``) and
        shown in ``status()`` and the pulse, without reporting a full
        disconnect."""
        code = error.errorCode
        msg = error.errorString
        # First: what an older connection was told is not this one's.
        farms = self._farm_epoch()
        watch = getattr(self, '_gateway_watch', None)
        self._note_an_outage(code, str(msg or ''))

        if code == 1100:
            if watch is not None:
                # Only the first 1100 of a spell sets the clock (up to six arrive).
                watch.lost(getattr(getattr(self, 'client', None), 'ib', None), time.monotonic(), time.time())
            # Real disconnect — account inputs are invalid until a new receipt
            # after 1101 (data lost) or 1102 (data maintained) restores service.
            self._ib_upstream_connected = False
            self._ib_upstream_error = msg
            self._ib_upstream_ib = getattr(getattr(self, 'client', None), 'ib', None)
            self._invalidate_account_pnl()
            logging.warning('IB upstream connection lost (code 1100): %s', msg)
        elif code in (1101, 1102):
            if watch is not None:
                watch.restored()            # first: nothing below may leave it asserting
            try:
                self._invalidate_account_pnl()
                self._ib_upstream_ib = getattr(getattr(self, 'client', None), 'ib', None)
                self._ib_upstream_connected = True
                self._ib_upstream_error = ''
                self._ensure_account_pnl_subscription()
                logging.info('IB upstream connection restored (code %d): %s', code, msg)
                if code == 1101:
                    # 1101 is NOT 1102. "Restored — data LOST" means every market
                    # and account data subscription was dropped and must be
                    # resubmitted; the API socket never closed, so nothing here
                    # would re-request them (tickers are re-published only from
                    # connected_event, and the 10197 retry loop only runs on
                    # 10197). Treated like 1102 the service came back with every
                    # flag green and ticks, positions and PnL frozen until someone
                    # restarted it. Bounce the socket: the reconnect path
                    # resubscribes everything.
                    logging.error(
                        'IB restored upstream connectivity with DATA LOST (1101) — forcing a '
                        'reconnect so market data, positions and PnL are resubscribed')
                    self._schedule_reconnect()
            finally:
                # Withdrawn at once, not at the next pulse - also when one of
                # the account calls above raised: a "lost" left on disk for the
                # rest of a pulse is a statement the watchdog may still act on.
                self._publish_gateway_state()
        elif farms.note(code, msg, time.monotonic()):
            # A farm's state, by name. Informational: one farm hiccuping is
            # routine and ``_ib_upstream_connected`` is left alone. The names
            # are in status() and the pulse, and every class of farm broken at
            # once is said at ERROR by the pulse (see ib_farms).
            if code in ib_farms.BROKEN:
                logging.info('IB farm warning (code %d, informational): %s', code, msg)
            else:
                logging.info('IB farm restored (code %d): %s', code, msg)

    @log_method
    async def connected_event(self):
        self._setup_owed = True             # this connection's setup; see _ib_setup_pending
        ib = self.client.ib
        if ib.isConnected() is True and getattr(self, '_ib_upstream_ib', None) is not ib:
            # An old IB object's loss flag is not a status report for this
            # connection. A 1100 already received from THIS instance remains
            # authoritative. Account risk still needs its new PnL callback.
            self._invalidate_account_pnl()
            self._ib_upstream_ib = ib
            self._ib_upstream_connected = True
            self._ib_upstream_error = ''
            # A new connection is told its farms' states again - during its
            # handshake, before this runs (the farm messages preceded
            # connectedEvent on all 49 connections in three weeks of logs).
            # What THIS connection has already said is kept; only an older
            # connection's list is dropped. Until 2026-12-11 the reset here was
            # unconditional and wiped the report it had just been given.
            # (Whose report the tracker holds is decided in one place,
            # _farm_epoch, at the first message of a connection.)
            if getattr(self, '_ib_farms_ib', None) is not ib:
                self._farms().reset()
        self._publish_gateway_state()       # a 1100 belongs to the IB object that delivered it
        # Whose login this connection is (owner decision 66) - after a
        # RECONNECT. At start nothing changes: the login is read once, by the
        # account pin of connect(), which refuses one that does not manage the
        # account; that connection is noted at its first pulse.
        if getattr(self, '_reconnecting', False):
            self._note_login(ib)
        # ib_async numbers every request and every order from ONE counter, and
        # it looks an error up by that number alone: a notice addressed to a
        # stream (IB's per-stream 10197, a refused market-data request) is
        # applied to the order that shares its number - Cancelled in this
        # process, its cancel event fired, while it is still working at IB.
        # The floor above the journal's order numbers used to be taken only
        # when the next ORDER was numbered, so until then the streams below
        # (the account's PnL, each position's, the tickers) took their numbers
        # from the gateway's own counter, which a recreated gateway restarts
        # and which knows nothing of a number reserved just before a reconnect
        # (measured: order 11 reserved, the reconnect, the first ticker stream
        # numbered 11, the order sent as 11, and one 10197 for that stream
        # left the order Cancelled). So it is taken here, before the first of
        # them; the call where an order is numbered stays, as the second line,
        # and this one does not stand in for it: the first order numbered on
        # the connection reads the journal for itself, as it always did.
        # Inside its own guard, and bounded: a journal that cannot be read, or
        # not at once, leaves the gateway's counter in force for this set-up.
        # Not awaited: everything from here to the duplicate check below runs
        # in one piece, as it did, so which call owns a set-up and when the
        # first set-up of a start begins are what they were.
        try:
            self._floor_order_ids_at_setup()
        except Exception as ex:
            logging.warning('order ids were not floored at connection set-up (%s); the set-up goes on with the '
                            "gateway's counter, and the journal is read again when the next order is numbered",
                            ('%s: %s' % (type(ex).__name__, ex)).rstrip(': '))
        # Replacement IB objects can arrive while a prior setup is unwinding.
        # Bind the account feed before coalescing or awaiting other setup work.
        self._ensure_account_pnl_subscription()
        # Coalesce the reconnect double-fire: connect_async() emits the IB
        # connectedEvent (→ this handler) AND the reconnect loop calls this
        # explicitly. Running both would dispose/rebuild subscriptions twice and
        # could double-subscribe the ticker feed. First one wins; skip the rest.
        if self._in_connected_event:
            logging.debug('connected_event already running — skipping duplicate invocation')
            return
        self._in_connected_event = True
        # Whose work this setup is - for the reconnect loop, when ITS call is
        # the duplicate that was skipped above (_reconnect_shortfall): it waits
        # for this invocation and reads how it ended. Dropped with the marker.
        self._setup_task = asyncio.current_task()
        try:
            # Capture the main event loop now that we're running inside it. Used
            # to schedule async work from IB callback threads without spinning up
            # a throwaway loop.
            try:
                self._main_loop = asyncio.get_running_loop()
            except RuntimeError:
                pass

            # Dispose old subscriptions before re-subscribing (happens on reconnect)
            for disposable in self.disposables:
                try:
                    disposable.dispose()
                except Exception:
                    pass
            self.disposables.clear()
            with self._pnl_subscriptions_lock:
                self.pnl_subscriptions.clear()

            try:
                await self.setup_subscriptions()

                # Re-establish live ticker (pubsub) subscriptions. Their IB
                # market-data lines died with the previous session, so on a reconnect
                # we must resubscribe or the strategy tick feed goes silently dead.
                # No-op on the first connect (nothing published yet).
                self._republish_ticker_subscriptions()
            except Exception as ex:
                # Inside the reconnect loop the failure is the loop's: it logs
                # it and runs the setup again on its backoff. (So is it for a
                # Trader that connect() did not start - one a caller wired by
                # hand awaits this itself and is told, as it always was.)
                if getattr(self, '_reconnecting', False) or not getattr(self, '_setup_retry_owned', False):
                    raise
                if getattr(self, '_shutdown_requested', False):
                    # The service's own stop closed the socket under the read
                    # (shutdown() says so before it closes it). "Retry, never
                    # exit" is about a service that is meant to keep running:
                    # one that was told to stop reconnects nothing - a forced
                    # reconnect would in fact start nothing, shutdown() having
                    # taken the disconnect handler off, so the ERROR below
                    # would only say that one is under way. Said once, by
                    # name, and ended here: nothing is left for asyncio to
                    # report when the process exits.
                    logging.warning(
                        'start-up read interrupted by shutdown: %s. The setup is not run again: '
                        'trader_service is shutting down.',
                        ('%s: %s' % (type(ex).__name__, ex)).rstrip(': '))
                    return
                # Anywhere else - the first connect, where this coroutine is a
                # task of ib_async's connectedEvent that nobody awaits - nothing
                # would run it again: the service stayed up half-wired, with no
                # pulse, no position sync and no order book, until the next
                # socket drop. Never an exit (that would take strategy_service
                # and its executor down with it): the reconnect path runs the
                # setup again, and until one completes openings are refused.
                logging.error(
                    'IB subscription setup did not complete on this connection (%s): reconnecting to run it '
                    'again. New exposure is refused until a setup completes; exits are still served.',
                    ('%s: %s' % (type(ex).__name__, ex)).rstrip(': '))
                # From here until a setup completes, a link that is down is
                # down by this service's own doing: an exit refused meanwhile
                # is not kept refused for good (_setup_refusal_is_not_final).
                self._setup_rerun_forced = True
                self._schedule_reconnect()
                return

            # One-shot startup broker-truth reconciliation: after a restart,
            # cross-check proposals + positions against live IB and log any
            # divergence (report-only). Delayed so IB open-orders/positions have
            # populated; runs off the connected_event path so it can't block it.
            if not getattr(self, '_startup_reconciled', False):
                self._startup_reconciled = True

                async def _delayed_reconcile():
                    try:
                        await asyncio.sleep(8)
                        await self.reconcile_with_broker()
                    except Exception as ex:
                        logging.warning('startup reconciliation failed: %s', ex)
                    await self._read_reservations_after_the_start()

                try:
                    asyncio.get_event_loop().create_task(_delayed_reconcile())
                except RuntimeError:
                    pass
        finally:
            self._in_connected_event = False
            self._setup_task = None

    def _note_login(self, ib: Any, at_pulse: bool = False) -> None:
        """Does the login of THIS connection manage the configured account
        (owner decision 66)? At start a login that does not is refused
        outright (``_assert_account_pinned``, unchanged). After a reconnect
        nothing looked again: a gateway that came back on another login left
        the trader connected, subscribed and green, reading its account as
        flat, and silent.

        Judged ONCE per IB object (``_login_noted_ib``; ``connected_event``
        runs twice per reconnect and the pulse every 30 s), in two places:

        * ``connected_event`` of a reconnect (not of the start, where the pin
          has read the list): a list that holds the account is the judgement
          "managed" (measured on the paper gateway, 2026-12-15: populated at
          that instant on five of five clean connections). A list that is
          EMPTY or lacks the account at that instant is not taken for a wrong
          login - what the list holds then after a gateway container restart
          and on the forced 1101 path was not measured - and is left for
        * the pulse (``at_pulse``): the first one at which the list is not
          empty judges it. An empty list is never a wrong login: it is asked
          again at the next pulse.

        One ERROR per connection whose login does not manage the account,
        naming it and the accounts the login does manage; one WARNING when a
        later connection's login manages it again. While the finding stands
        for the connected IB object every OPENING is refused
        (``opening_login_error``); no exit is asked, nothing is cancelled, and
        the service keeps running and reconnecting as it did. Local reads
        only; never raises."""
        try:
            if ib is None or getattr(self, '_login_noted_ib', None) is ib or ib.isConnected() is not True:
                return
            account = getattr(self, 'ib_account', None)
            if not isinstance(account, str) or not account:
                return
            managed = [str(name) for name in (ib.managedAccounts() or [])]
            listed = account in managed
            if not listed and (not managed or not at_pulse):
                return                      # judged at a pulse, once the list is there
            self._login_noted_ib = ib
            before = getattr(self, '_login_unmanaged', None)
            if listed:
                self._login_unmanaged = None
                if before is not None:
                    logging.warning(
                        'the IB login of this connection manages account %s again (the login of the connection '
                        'before it managed %s and not it): openings are no longer refused for that',
                        account, ', '.join(before[1]))
                return
            self._login_unmanaged = (ib, tuple(managed))
            logging.error(
                'the IB login of this connection does not manage the configured account %s (it manages %s). '
                'trader_service keeps running: every OPENING is refused until a connection whose login manages '
                '%s; exits are served, and stops working at IBKR are untouched. No position of %s can be read '
                'on this login, so the account reads as flat. Check which user the gateway is logged in as.',
                account, ', '.join(managed), account, account)
        except Exception as ex:
            logging.warning('whether the login of this connection manages the configured account could not be '
                            'judged (%s); nothing is refused for it', _named(ex))

    def _login_not_managing(self) -> Optional[List[str]]:
        """The accounts the CONNECTED login manages, when the finding that it
        does not manage the configured one stands (``_note_login``) - else
        None. Read live: None while the socket is down (an outage is not the
        login's doing), on any IB object but the one the finding was made on,
        and for a list that is empty or holds the account now. Local reads
        only; never raises - what cannot be read refuses nothing."""
        try:
            standing = getattr(self, '_login_unmanaged', None)
            ib = self.client.ib
            if standing is None or standing[0] is not ib or ib.isConnected() is not True:
                return None
            managed = [str(name) for name in (ib.managedAccounts() or [])]
            if not managed or self.ib_account in managed:
                return None
            return managed
        except Exception:               # noqa: BLE001 - see the docstring
            return None

    def opening_login_error(self) -> Optional[str]:
        """The sentence an OPENING is refused with while the login of the
        connected session does not manage the configured account (owner
        decision 66: "opens refused while the login does not manage the
        account; exits not held back"), else None. Asked beside
        ``opening_restore_error`` - in the shared opening policy and at the
        placement chokepoint for a non-exit token - and never for an exit.
        The words are fixed: none of them is one a caller files a reply by."""
        managed = self._login_not_managing()
        if managed is None:
            return None
        return (f'the IB login of this session does not manage account {self.ib_account} (it manages '
                f'{", ".join(managed)}); new exposure is disabled until a session whose login manages it')

    def _republish_ticker_subscriptions(self):
        """Replay remembered publish_contract() calls after a reconnect."""
        remembered = dict(self.zmq_pubsub_published_contracts)
        if not remembered:
            return
        logging.info('re-establishing %d live ticker subscription(s) after reconnect',
                     len(remembered))
        # Tear down the stale shared subscription + per-contract state; the old
        # session's market-data lines are gone.
        try:
            self.zmq_pubsub_contract_subscription.dispose()
        except Exception:
            pass
        self.zmq_pubsub_contract_subscription = Disposable()
        self.zmq_pubsub_contracts = {}
        self.zmq_pubsub_contract_filters = {}
        viewed = dict(self.__dict__.get('_stream_viewers', {}))
        for con_id, (contract, delayed) in remembered.items():
            try:
                self.publish_contract(contract, delayed=delayed)
            except Exception as ex:
                logging.error('failed to re-publish ticker subscription for conId %s: %s',
                              con_id, ex)
        # A replay is nobody's new request: what was only viewed still is.
        self._stream_viewers = viewed

    @log_method
    async def disconnected_event(self):
        self._invalidate_account_pnl()
        # A delayed event from the replaced IB object must not clear an
        # already connected replacement. Keep any explicit 1100 cause.
        if self.client.ib.isConnected() is not True:
            if self._ib_upstream_connected or not self._ib_upstream_error:
                self._ib_upstream_error = 'IB Gateway socket disconnected'
            self._ib_upstream_connected = False
        self._publish_gateway_state()       # 'down', at once
        # Guard against multiple concurrent reconnection attempts
        if hasattr(self, '_reconnecting') and self._reconnecting:
            logging.debug('reconnection already in progress, skipping')
            return

        self._reconnecting = True
        try:
            attempt = 0
            while True:
                # Before each attempt (also the first: an event that was
                # queued when the stop began) - see shutdown().
                if self._reconnect_ended_by_shutdown('before attempt %d' % (attempt + 1)):
                    return
                attempt += 1
                delay = min(2 ** min(attempt, 7), 120)  # exponential backoff, cap at 2 minutes

                logging.warning(
                    'IB Gateway disconnected — reconnection attempt %d in %ds',
                    attempt, delay
                )

                t_before = asyncio.get_event_loop().time()
                await asyncio.sleep(delay)
                t_after = asyncio.get_event_loop().time()

                # Detect system sleep: if the actual elapsed time is much longer
                # than the requested delay, the system likely slept. Reset backoff
                # so we get a fresh set of fast retries after wake.
                elapsed = t_after - t_before
                if elapsed > delay * 3 and delay > 4:
                    logging.info(
                        'detected system sleep (requested %ds, elapsed %.0fs) — resetting backoff',
                        delay, elapsed,
                    )
                    attempt = 1

                # After each wait: the stop may have begun during it.
                if self._reconnect_ended_by_shutdown('after the wait before attempt %d' % attempt):
                    return

                try:
                    await self.client.connect_async()
                    if self._reconnect_ended_by_shutdown('while attempt %d was connecting' % attempt):
                        # shutdown()'s disconnect found a socket that was not
                        # connected yet and closed nothing (ib_async ignores a
                        # disconnect during a connect). The session this
                        # attempt has just opened is closed here; no handler
                        # is attached and no setup runs.
                        self.client.ib.disconnect()
                        return
                    # Re-attach event handlers to the fresh IB instance
                    if self.connected_event not in self.client.ib.connectedEvent:
                        self.client.ib.connectedEvent += self.connected_event
                    if self.disconnected_event not in self.client.ib.disconnectedEvent:
                        self.client.ib.disconnectedEvent += self.disconnected_event
                    logging.info('reconnected to IB Gateway on attempt %d', attempt)
                    await self.connected_event()
                    # The loop ends connected and set up, or keeps trying. A
                    # disconnect that arrives while this marker is set is
                    # ignored (above), the silent-link reconnect does nothing
                    # on a closed socket and the gateway's watchdog does not
                    # act on 'down': returning here without looking left
                    # nothing that would ever connect again.
                    shortfall = await self._reconnect_shortfall()
                    if not shortfall:
                        return
                    if self._reconnect_ended_by_shutdown('after the setup of attempt %d' % attempt):
                        return
                    logging.error('reconnection attempt %d did not end connected and set up (%s): trying again',
                                  attempt, shortfall)
                except Exception as ex:
                    logging.error('reconnection attempt %d failed: %s: %s',
                                  attempt, type(ex).__name__, ex)
        finally:
            self._reconnecting = False

    async def _reconnect_shortfall(self) -> str:
        """What a reconnect attempt still lacks when its call of
        connected_event has returned; '' when the trader is connected and
        set up on the connection it holds.

        Until 2026-12-15 the loop returned as soon as that call returned.
        That was enough only by two accidents of ordering. (1) The last thing
        setup waits on is an IB request, which ib_async fails when the socket
        drops - so a drop during setup always raised. One wait after it that
        is not an IB request, and a drop inside it, ended the loop
        disconnected. (2) The loop's own call always starts before the copy
        that IB's connectedEvent fires (a task that is only scheduled), so the
        call the loop waits on is the one that does the work. Were that order
        reversed, the loop's call would be the duplicate, return at once, and
        the loop would end while the setup was still running in a task
        nothing awaits.

        So: a setup another invocation is running is waited for - never torn
        down - and how it ended is read here: its failure is this attempt's,
        raised to the loop as the loop's own call would have raised it (and
        so not left for asyncio to report). Then the socket must be connected
        and the setup complete on it (_ib_setup_pending). A marker that is
        set with no invocation behind it - a Trader wired by hand that set it
        to keep the setup out; connected_event sets both together - leaves
        nothing to wait for and no setup to judge: the socket alone is read,
        and the loop ends as it always did."""
        if getattr(self, '_in_connected_event', False):
            running = getattr(self, '_setup_task', None)
            if running is not None and running is not asyncio.current_task():
                await asyncio.wait([running])
                failure = None if running.cancelled() else running.exception()
                if failure is not None:
                    raise failure
        if self.client.ib.isConnected() is not True:
            return 'the socket closed while the setup was running'
        if not getattr(self, '_in_connected_event', False) and self._ib_setup_pending():
            return 'no setup completed on this connection'
        return ''

    def _reconnect_ended_by_shutdown(self, where: str) -> bool:
        """True, and said once, when shutdown() has begun: the reconnect loop
        makes no further attempt. Read with getattr - fixtures build Traders
        with object.__new__, and a Trader that was never shut down has no
        such attribute."""
        if not getattr(self, '_shutdown_requested', False):
            return False
        logging.info('IB Gateway reconnection ended (%s): trader_service is shutting down', where)
        return True

    async def _ask_strategy_service(self, call, *args, **kwargs):
        """One call to strategy_service, in a thread that only these calls use.

        Each waits for its answer, up to 120 s when there is none. In the
        event loop's default pool (``asyncio.to_thread``: 18 threads in the
        container) enough of them left no thread to decode an RPC request or
        to write the order journal. One thread for each request the server
        serves at a time: none of them waits for a thread, so an operator's
        close is handed over at once, as it was."""
        pool = self.__dict__.get('_strategy_calls')
        if pool is None:
            pool = self._strategy_calls = ThreadPoolExecutor(
                max_workers=RPCServer.REQUEST_SLOTS, thread_name_prefix='strategy-call')
        return await asyncio.get_running_loop().run_in_executor(
            pool, partial(copy_context().run, call, *args, **kwargs))

    @log_method
    async def enable_strategy(self, name: str) -> SuccessFail[StrategyState]:
        try:
            # Initialization may use the strategy worker's 60-second budget.
            # Keep broker callbacks responsive while strategy reconciliation
            # makes its own nested RPC calls back into this service.
            return await self._ask_strategy_service(self.zmq_strategy_client.rpc(timeout=120).enable_strategy, name)
        except Exception as ex:
            logging.error('enable_strategy: {}'.format(ex))
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @log_method
    async def disable_strategy(self, name: str) -> SuccessFail[StrategyState]:
        try:
            return await self._ask_strategy_service(self.zmq_strategy_client.rpc(timeout=20).disable_strategy, name)
        except Exception as ex:
            logging.error('disable_strategy: {}'.format(ex))
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @log_method
    async def get_strategies(self) -> SuccessFail[List[StrategyConfig]]:
        try:
            rpc_call = await self._ask_strategy_service(self.zmq_strategy_client.rpc().get_strategies)
            return SuccessFail.success(rpc_call)
        except Exception as ex:
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @log_method
    async def reload_strategies(self, recheck_arming: bool = False) -> SuccessFail[List[StrategyConfig]]:
        """Forward a reload to strategy_service. ``recheck_arming`` (owner
        decision 49) is forwarded only when it is True, so every other reload
        reaches strategy_service as the call it always was."""
        try:
            if recheck_arming is True:
                return await self._ask_strategy_service(
                    self.zmq_strategy_client.rpc(timeout=120).reload_strategies, recheck_arming=True)
            return await self._ask_strategy_service(self.zmq_strategy_client.rpc(timeout=120).reload_strategies)
        except Exception as ex:
            logging.error('reload_strategies: {}'.format(ex))
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @log_method
    async def adopt_legacy_holding(self, strategy: str, conid: int,
                                   avg_cost: Optional[float] = None) -> SuccessFail[dict]:
        """Forward an operator's ownership attestation to the strategy service.

        The executor corroborates the attributed quantity against a fresh
        broker position read (which calls back into this service), so this
        stays off the broker callback thread like the other strategy controls.
        """
        try:
            return await self._ask_strategy_service(
                self.zmq_strategy_client.rpc(timeout=60).adopt_legacy_holding, strategy, int(conid), avg_cost)
        except Exception as ex:
            logging.error('adopt_legacy_holding: {}'.format(ex))
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @log_method
    async def list_execution_intents(self, strategy: Optional[str] = None, conid: Optional[int] = None,
                                     active_only: bool = True) -> list[dict]:
        """Forward the executor intent listing to strategy_service (like adopt).

        The list return type has no failure channel, so an unreachable
        strategy_service raises ``ConnectionError`` — the RPC layer preserves
        stdlib exception types to the caller.
        """
        try:
            rows = await self._ask_strategy_service(
                self.zmq_strategy_client.rpc(timeout=60).list_execution_intents,
                strategy, None if conid is None else int(conid), bool(active_only))
            return list(rows or [])
        except Exception as ex:
            logging.error('list_execution_intents: {}'.format(ex))
            raise ConnectionError(f'strategy_service unreachable: {str(ex) or type(ex).__name__}') from ex

    @log_method
    async def list_strategy_holdings(self, conid: Optional[int] = None) -> list[dict]:
        """Forward the executor's holdings listing to strategy_service. A list
        has no failure channel: an unreachable strategy_service raises
        ``ConnectionError``, which is NOT "no strategy holds it"."""
        try:
            rows = await self._ask_strategy_service(
                self.zmq_strategy_client.rpc(timeout=20).list_strategy_holdings,
                None if conid is None else int(conid))
            return list(rows or [])
        except Exception as ex:
            logging.error('list_strategy_holdings: {}'.format(ex))
            raise ConnectionError(f'strategy_service unreachable: {str(ex) or type(ex).__name__}') from ex

    @log_method
    async def close_strategy_holding(self, strategy: str, conid: int, reason: str = '') -> SuccessFail[dict]:
        """Forward an operator's close of a strategy holding to its executor.
        The executor calls back into this service (cancel, propose, approve),
        so this stays off the broker callback thread like adopt."""
        try:
            return await self._ask_strategy_service(
                self.zmq_strategy_client.rpc(timeout=60).close_strategy_holding,
                str(strategy), int(conid), str(reason or ''))
        except Exception as ex:
            logging.error('close_strategy_holding: {}'.format(ex))
            return SuccessFail.fail(
                error=(f'UNKNOWN: the close of {strategy}/{conid} was handed to strategy_service and its '
                       f'answer was lost ({str(ex) or type(ex).__name__}); check `mmr strategies intents '
                       f'--strategy {strategy}` before closing again'),
                exception=ex)

    @log_method
    async def resolve_execution_intent(self, intent_id: str, reason: str,
                                       stop_filled: Optional[float] = None) -> SuccessFail[dict]:
        """Forward an operator's intent resolution to strategy_service (like adopt).

        ``stop_filled`` is sent only when it was stated, so a strategy_service
        that does not know the argument is asked exactly as before."""
        try:
            stated = () if stop_filled is None else (stop_filled,)
            return await self._ask_strategy_service(
                self.zmq_strategy_client.rpc(timeout=60).resolve_execution_intent, str(intent_id), str(reason),
                *stated)
        except Exception as ex:
            logging.error('resolve_execution_intent: {}'.format(ex))
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @log_method
    def clear_portfolio_universe(self):
        universe = self.universe_accessor.get('portfolio')
        universe.security_definitions.clear()
        self.universe_accessor.update(universe)

    @log_method
    async def resolve_contract(self, contract: Contract) -> List[SecurityDefinition]:
        """Resolve a partial Contract (e.g. with strike/expiry/right) to full SecurityDefinitions via IB."""
        contract_details = await contract_details_within(self.client.ib, contract)
        if contract_details:
            return [SecurityDefinition.from_contract_details(cd) for cd in contract_details]
        return []

    #: a symbol the catalogue does not hold is a WARNING at most this often
    _MISSING_SYMBOL_LOG_INTERVAL_S = 3600.0

    async def resolve_symbol(
        self,
        symbol: Union[str, int],
        exchange: str = '',
        universe: str = '',
        sec_type: str = '',
    ) -> List[SecurityDefinition]:
        # TRACE: strategy_service asks for every instrument every 30 s.
        logging.log(TRACE, 'Trader.resolve_symbol(symbol = %r, exchange = %r, universe = %r, sec_type = %r)',
                    symbol, exchange, universe, sec_type)

        def __blocking_resolve_symbol_to_security_definitions(
            symbol: Union[str, int],
            exchange: str = '',
            universe: str = '',
            sec_type: str = '',
            first_only: bool = False,
        ) -> list[SecurityDefinition]:
            return self.universe_accessor.resolve_symbol(
                symbol=symbol,
                exchange=exchange,
                universe=universe,
                sec_type=sec_type,
                first_only=first_only
            )

        # if we're asking about conid's, we only want the first one
        first_only = False
        if type(symbol) is int:
            first_only = True

        # this could take a while
        result = await asyncio.to_thread(
            __blocking_resolve_symbol_to_security_definitions,
            symbol,
            exchange,
            universe,
            sec_type,
            first_only,
        )

        # What was asked for and is not there, and when that was last a WARNING.
        # strategy_service asks for each declared conId every 30 s: four sample
        # strategies on a fresh install wrote the same four lines at every pass,
        # 70% of the service's log.
        missing: Dict[tuple, float] = self.__dict__.setdefault('_symbols_said_missing', {})
        asked = (type(symbol), symbol, exchange, universe, sec_type)
        if len(result) > 0:
            missing.pop(asked, None)        # gone again later is a new finding
            return result
        now = time.monotonic()
        said_at = missing.get(asked)
        if said_at is not None and now - said_at < self._MISSING_SYMBOL_LOG_INTERVAL_S:
            logging.log(TRACE, 'still not in the local universe DB: %r', symbol)
            return []
        if len(missing) >= 1024:
            missing.clear()
        missing[asked] = now

        # No IB fallback. resolve_symbol is a local DB lookup only.
        # Guessing with a partially-specified Contract can resolve to the
        # wrong instrument (e.g. SOXL → AEQLIT/CAD, 4391 → TSEJ).
        # Use resolve_contract() for explicit IB discovery with a
        # fully-specified Contract.
        if type(symbol) is int:
            logging.warning('conId %d not found in local universe DB', symbol)
        else:
            logging.warning("Symbol '%s' not found in local universe DB — "
                            "add it with `universe add` or use `resolve` CLI command", symbol)
        return []

    @log_method
    async def resolve_universe(
        self,
        symbol: Union[str, int],
        exchange: str = '',
        universe: str = '',
        sec_type: str = '',
    ) -> List[Tuple[str, SecurityDefinition]]:
        def __blocking_resolve_universe(
            symbol: Union[str, int],
            exchange: str = '',
            universe: str = '',
            sec_type: str = '',
        ) -> list[Tuple[str, SecurityDefinition]]:
            return self.universe_accessor.resolve_universe_name(
                symbol=symbol,
                exchange=exchange,
                universe=universe,
                sec_type=sec_type
            )

        # this could take a while
        return await asyncio.to_thread(__blocking_resolve_universe, symbol, exchange, universe, sec_type)

    #: How long a viewer's stream outlives its last sign of life. The SDK renews
    #: at a third of it; a viewer that was killed is noticed at the pulse after.
    STREAM_VIEW_LEASE_S = 90.0
    #: Streams there may be when one that is only looked at is opened. IB gives
    #: about 100 at once, and a strategy's bars and a holding's exits ride them.
    STREAMS_VIEWED_UP_TO = 80
    #: ... and when one that is needed takes the place of one that is only looked at.
    STREAMS_IN_ALL = 95

    def view_contract(self, contract: Contract, delayed: bool, viewer: str) -> float:
        """Publish the instrument's ticks for somebody who is only LOOKING
        (`mmr listen`), for as long as ``viewer`` keeps asking. Returns the
        seconds within which to ask again.

        ``publish_contract`` is for whoever needs the stream: it is never
        ended, because a strategy's bars and a holding's time exits ride it.
        `mmr listen` used it too, so every symbol ever listened to held one of
        IB's hundred or so market-data lines until the service restarted.

        A stream somebody needs is never a viewer's to end: one that was
        already asked for by ``publish_contract`` is only watched here, and
        ``publish_contract`` for an instrument that is being viewed takes it
        over for good (it drops the viewers). Only what viewers alone asked
        for is on ``_stream_viewers``, and only that is ended."""
        contract = whole_market_route(contract)
        con_id = contract.conId
        viewed: Dict[int, Dict[str, float]] = self.__dict__.setdefault('_stream_viewers', {})
        leases = viewed.get(con_id)
        if leases is None and con_id in self.zmq_pubsub_published_contracts:
            if con_id not in self.zmq_pubsub_contract_filters:
                needed, needed_delayed = self.zmq_pubsub_published_contracts[con_id]
                self.publish_contract(needed, needed_delayed)       # asked for, and not streaming: try again
            return self.STREAM_VIEW_LEASE_S
        if leases is None and len(self.zmq_pubsub_published_contracts) >= self.STREAMS_VIEWED_UP_TO:
            raise ValueError(f'{len(self.zmq_pubsub_published_contracts)} instruments are streamed already. IB gives about 100 at once, '
                             f'and the last ones are for strategies and holdings: end a `mmr listen` or remove a trigger first')
        if leases is None or con_id not in self.zmq_pubsub_contract_filters:
            try:
                self.publish_contract(contract, delayed)
            except Exception:
                # publish_contract remembers what it is asked for before it
                # asks, for the next connection. A first look is not worth
                # that; one that was streaming is asked for again.
                if leases is None:
                    self.zmq_pubsub_published_contracts.pop(con_id, None)
                else:
                    viewed[con_id] = leases
                raise
            leases = {} if leases is None else leases
        leases[viewer] = time.monotonic() + self.STREAM_VIEW_LEASE_S
        viewed[con_id] = leases
        return self.STREAM_VIEW_LEASE_S

    def _make_room_for_a_stream(self) -> None:
        """When nearly all of IB's lines are taken, the stream that was opened first for somebody who only looks ends.
        Its viewer is refused when it asks again (``STREAMS_VIEWED_UP_TO``), and says so."""
        viewed = self.__dict__.setdefault('_stream_viewers', {})
        for con_id in list(viewed):
            if len(self.zmq_pubsub_published_contracts) < self.STREAMS_IN_ALL:
                return
            leases, viewed[con_id] = viewed[con_id], {}
            try:
                self._end_unviewed_stream(con_id)
            except Exception as ex:                          # whoever needs a stream is not refused for it
                logging.warning('conId %s is only looked at and could not be ended: %s', con_id, ex)
            if con_id in viewed:                             # a quote request waits for it: it stays, and so do its viewers
                viewed[con_id] = leases
            else:
                logging.warning('conId %s is no longer streamed for `mmr listen` or a trigger: its place is needed', con_id)

    def release_view(self, con_id: int, viewer: str) -> None:
        """``viewer`` has stopped looking. The last one ends the stream, unless
        somebody else needs it by now."""
        leases = self.__dict__.setdefault('_stream_viewers', {}).get(con_id)
        if leases is not None:
            leases.pop(viewer, None)
            self._end_unviewed_stream(con_id)

    def _end_unviewed_stream(self, con_id: int) -> None:
        """End a stream that viewers alone asked for and none looks at. One a
        quote request is waiting on stays until the next pulse."""
        viewed = self.__dict__.setdefault('_stream_viewers', {})
        if viewed.get(con_id) != {}:
            return
        published = self.zmq_pubsub_published_contracts.get(con_id)
        if published is not None and not self.client.end_stream(published[0]):
            return
        del viewed[con_id]
        self.zmq_pubsub_published_contracts.pop(con_id, None)
        self.zmq_pubsub_contracts.pop(con_id, None)
        self.zmq_pubsub_contract_filters.pop(con_id, None)
        logging.info('conId %s is no longer streamed: nobody listens to it and nothing else asked for it', con_id)

    def _expire_stream_views(self) -> None:
        """At every pulse: viewers that went away without saying so (a closed
        terminal, a killed process), and streams that could not be ended yet.
        Never raises: an exception escaping the pulse ends the pulse for good."""
        try:
            now = time.monotonic()
            for con_id, leases in list(self.__dict__.get('_stream_viewers', {}).items()):
                for viewer in [viewer for viewer, until in leases.items() if until < now]:
                    del leases[viewer]
                self._end_unviewed_stream(con_id)
        except Exception as ex:
            logging.warning('streams nobody listens to could not be ended: %s: %s', type(ex).__name__, ex)

    @log_method
    def publish_contract(self, contract: Contract, delayed: bool) -> Observable[IBAIORxError]:
        # Needed from here on, whoever else is looking (view_contract).
        self.__dict__.setdefault('_stream_viewers', {}).pop(contract.conId, None)
        contract = whole_market_route(contract)  # below: remembered to be replayed after a reconnect
        if contract.conId not in self.zmq_pubsub_published_contracts:
            self._make_room_for_a_stream()
        self.zmq_pubsub_published_contracts[contract.conId] = (contract, delayed)
        if contract.conId in self.zmq_pubsub_contract_filters:
            return self.zmq_pubsub_contracts[contract.conId]

        # These three callbacks observe the SHARED ticker stream
        # (client.contracts_subject, one subscription for every published
        # contract). With reactivex an exception escaping on_next is turned
        # into a terminal on_error on that chain, after which no ticker for
        # ANY contract is published again. So on_next must never raise, and
        # on_error must rebuild the whole chain rather than forget one conId.
        #
        # Strategies and triggers take what comes here for the price of the
        # instrument. A quote that was asked for once has a Ticker of its own
        # and ends eleven seconds later, delayed ones too: it is no part of it.
        of_a_stream = getattr(self.client, 'of_a_stream', None)

        def on_next(ticker: Ticker):
            try:
                if of_a_stream is None or of_a_stream(ticker) is not False:
                    self.zmq_pubsub_server.put(('ticker', ticker))
            except Exception as ex:
                self._note_dropped_tick(ex)

        def on_completed():
            logging.info('ticker publish stream completed; clearing %d published contract filter(s)',
                         len(self.zmq_pubsub_contract_filters))
            self._clear_ticker_publish_state()

        def on_error(ex):
            self._reestablish_ticker_publishing(ex)

        if len(self.zmq_pubsub_contract_filters) == 0:
            # setup the observable for the first time
            try:
                auto_detach = AutoDetachObserver(on_next=on_next, on_completed=on_completed, on_error=on_error)
                # "No filter" is not "no subscription": a publish whose request
                # IB refused left its own behind (no filter was recorded for
                # it, so this branch runs again). End it before the next one is
                # made - a second observer puts every tick on the publisher
                # twice and spends a second rebuild on every stream error
                # (BUG-103). It is NOT ended when the request fails: once the
                # rebuild budget is spent it is all that publishes the streams
                # still live at IB, and a holding's exits ride that feed.
                try:
                    self.zmq_pubsub_contract_subscription.dispose()
                except Exception:
                    pass
                subscription = self.client.contracts_subject.subscribe(auto_detach)  # , scheduler=NewThreadScheduler())
                self.zmq_pubsub_contract_subscription = subscription
            except Exception as ex:
                # todo not sure how to deal with this error condition yet
                raise trader_exception(self, TraderException, message='publish_contract()', inner=ex)

        error_observable = self.client.subscribe_contract_direct(contract, delayed=delayed)
        self.zmq_pubsub_contract_filters[contract.conId] = True
        self.zmq_pubsub_contracts[contract.conId] = error_observable
        return error_observable

    # A full publisher queue is logged at most this often; the count says how
    # many ticks went missing in between.
    _PUBSUB_DROP_LOG_INTERVAL_S = 10.0
    # More rebuilds than this inside the window means the source itself is
    # broken; stop rebuilding and wait for the reconnect path to do it.
    _PUBLISH_REESTABLISH_WINDOW_S = 60.0
    _PUBLISH_REESTABLISH_LIMIT = 5

    def _note_dropped_tick(self, ex: Exception) -> None:
        """Count a tick the publisher refused (queue full, publisher stopped)
        and log it at a bounded rate. Never raises: it runs inside the shared
        Rx ticker chain, where an exception is terminal for every contract."""
        self.zmq_pubsub_dropped_ticks = getattr(self, 'zmq_pubsub_dropped_ticks', 0) + 1
        now = time.monotonic()
        if now - getattr(self, '_pubsub_drop_logged_at', 0.0) >= self._PUBSUB_DROP_LOG_INTERVAL_S:
            since_last = self.zmq_pubsub_dropped_ticks - getattr(self, '_pubsub_drops_at_last_log', 0)
            logging.error('ticker publish dropped %d tick(s) since last report (%d total): %s: %s',
                          since_last, self.zmq_pubsub_dropped_ticks, type(ex).__name__, ex)
            self._pubsub_drop_logged_at = now
            self._pubsub_drops_at_last_log = self.zmq_pubsub_dropped_ticks

    def _clear_ticker_publish_state(self) -> None:
        """Drop the shared subscription and every per-contract filter. The
        remembered publish requests survive, so a rebuild knows what to ask for."""
        try:
            self.zmq_pubsub_contract_subscription.dispose()
        except Exception:
            pass
        self.zmq_pubsub_contract_subscription = Disposable()
        self.zmq_pubsub_contracts = {}
        self.zmq_pubsub_contract_filters = {}

    def _reestablish_ticker_publishing(self, ex: Exception) -> None:
        """on_error for the shared ticker chain: the chain is dead for ALL
        contracts, so clear everything and rebuild from the remembered
        requests. Bounded so a source that errors on every subscribe cannot
        spin; past the bound the state is left cleared for connected_event."""
        logging.error('ticker publish stream errored (%d published contract(s)); rebuilding: %s: %s',
                      len(self.zmq_pubsub_contract_filters), type(ex).__name__, ex)
        self._clear_ticker_publish_state()
        now = time.monotonic()
        self._publish_reestablish_times = [
            t for t in getattr(self, '_publish_reestablish_times', [])
            if now - t < self._PUBLISH_REESTABLISH_WINDOW_S]
        if len(self._publish_reestablish_times) >= self._PUBLISH_REESTABLISH_LIMIT:
            logging.error('ticker publish stream failed %d times in %.0fs; not rebuilding until the next '
                          'IB (re)connect. Live ticker broadcast is DOWN.',
                          len(self._publish_reestablish_times), self._PUBLISH_REESTABLISH_WINDOW_S)
            return
        self._publish_reestablish_times.append(now)
        try:
            self._republish_ticker_subscriptions()
        except Exception as rebuild_error:
            logging.error('ticker publish rebuild failed: %s: %s', type(rebuild_error).__name__, rebuild_error)

    async def update_portfolio_universe(self, portfolio_item: PortfolioItem):
        """Add new positions to the 'portfolio' universe so history downloads
        + strategy subscriptions auto-cover them.

        Called once per ``updatePortfolioEvent`` — which on a 49-position
        account produces a 49× burst at connect. We coalesce this via
        ``_known_portfolio_conids`` so repeated events for already-known
        conIds skip all DB work immediately. All ``universe_accessor``
        reads/writes run in a worker thread via ``asyncio.to_thread`` so
        the main event loop stays free for ticker dispatch / ZMQ traffic.
        """
        # A zero mark can be the first portfolio event after reconnect.
        # Do not add a closed instrument to the subscription universe.
        size = num_or_none(portfolio_item.position)
        if not size or not math.isfinite(size):
            return
        conid = portfolio_item.contract.conId

        # Fast path: conId already known from this session. Main-loop-
        # blocking reasons this is worth inlining:
        #   - The old path did 49 sync DuckDB reads + dill.loads + writes
        #     on the loop when 48 of them turned out to be no-ops.
        #   - `updatePortfolioEvent` fires on every position *update* too
        #     (price-mark refreshes), so this cache prevents a long-running
        #     session from paying the DB cost on every mark.
        if conid in self._known_portfolio_conids:
            return

        # Serialize read -> append -> write. Without this, concurrent tasks for
        # DIFFERENT new conIds each read the same universe, appended their own
        # entry and wrote it back: last writer wins, the others' entries were
        # lost and re-added on the next event (one conId was added 14x in a
        # single session).
        lock = getattr(self, '_portfolio_universe_lock', None)
        if lock is None:
            lock = self._portfolio_universe_lock = asyncio.Lock()
        async with lock:
            if conid in self._known_portfolio_conids:
                return   # added by the task that held the lock before us
            # First time we've seen this conId — reconcile with the persisted
            # universe. Thread the read so dill.loads on a multi-position
            # universe doesn't stall the loop.
            universe = await asyncio.to_thread(
                self.universe_accessor.get, 'portfolio',
            )

            # Seed / re-seed the in-memory set from the freshly read universe.
            # Any concurrent update_portfolio_universe calls that raced past
            # the fast-path check will all see the same set after this point.
            # Union, never replace: replacing with a read taken before another
            # task's write used to forget conIds that task had just added.
            self._known_portfolio_conids |= {
                d.conId for d in universe.security_definitions
            }
            if conid in self._known_portfolio_conids:
                # Another task added it while we were reading, or it's been
                # persisted across sessions. Either way, nothing to do.
                return

            # Genuinely new — go fetch contract details and persist. Asked
            # by conId alone: the portfolio contract names its listing
            # exchange as the route under ib_async 3, and a details request on
            # that shape returns the direct listing, not the SMART definition
            # every reader of this universe expects (see listing_lookup).
            contract = listing_lookup(portfolio_item.contract)
            try:
                contract_details = await self.client.get_contract_details_async(contract)
            except Exception as ex:
                logging.warning(f'Failed to get contract details for {contract}: {ex}')
                return
            if not contract_details:
                return
            universe.security_definitions.append(
                SecurityDefinition.from_contract_details(contract_details[0])
            )
            self._known_portfolio_conids.add(conid)
            # Full PortfolioItem repr only at TRACE (it is ~600 bytes and this
            # path re-fires during the connect burst).
            logging.log(TRACE, 'updating portfolio universe with %s', portfolio_item)

            # Thread the write — dill.dumps on the universe + DuckDB INSERT
            # can be tens of ms; no reason to run on the loop.
            await asyncio.to_thread(self.universe_accessor.update, universe)

    def _update_portfolio_universe_sync(self, portfolio_item: PortfolioItem):
        """Sync fallback when no event loop is running."""
        universe = self.universe_accessor.get('portfolio')
        if not ListHelper.isin(
            universe.security_definitions,
            lambda definition: definition.conId == portfolio_item.contract.conId
        ):
            contract = listing_lookup(portfolio_item.contract)   # see the async path
            contract_details = self.client.get_contract_details(contract)
            if contract_details and len(contract_details) >= 1:
                universe.security_definitions.append(
                    SecurityDefinition.from_contract_details(contract_details[0])
                )

            logging.log(TRACE, 'updating portfolio universe with %s', portfolio_item)
            self.universe_accessor.update(universe)

    # Trader.place_order used to sit here: a direct call into
    # executioner.place_order outside serialized_orders() and outside any
    # durable intent, with no callers. Every placement now enters through
    # place_order_simple / place_expressive_order / place_standalone_order /
    # resize_position, all of which run under _run_order_intent.

    @log_method
    async def _margin_impact_or_refusal(self, contract: Contract, probe_order: Order):
        """whatIf margin impact, or a fail-closed SuccessFail refusal.

        Returns the margin dict on success; a SuccessFail.fail on any failure
        (exception or empty result) so the open branch refuses with a reason.
        CASH contracts never reach this — they carry the documented
        skipped:forex-cash exemption at the call site.
        """
        try:
            margin_impact = await self.check_order_margin(contract, probe_order)
        except Exception as ex:
            logging.warning('whatIfOrder failed — refusing open (fail-closed): %s', ex)
            return SuccessFail.fail(
                error=f'margin impact could not be computed (whatIfOrder '
                      f'failed: {ex}) — refusing to open new exposure without '
                      f'the leverage check (fail-closed; exits are exempt)')
        if not margin_impact:
            return SuccessFail.fail(
                error='margin impact came back empty — refusing to open new '
                      'exposure without the leverage check (fail-closed; '
                      'exits are exempt)')
        return margin_impact

    # Upper bound on one whatIfOrder round trip. See check_order_margin.
    WHATIF_TIMEOUT_S = 10.0

    async def check_order_margin(self, contract: Contract, order: Order) -> dict:
        """Run whatIfOrder to get margin impact without placing.

        Bounded: ib_async resolves a whatIf only on an order state that carries
        margins or on a non-warning error. A warning-class reply (321
        validation, 399, a 2100-range notice) resolves neither, so the await
        never returned — and it runs while holding the account-wide order
        lock, so one such open wedged every later placement behind it,
        strategy exits and protective stops included, with the pulse still
        green. A timeout raises; the caller refuses the open (fail-closed) and
        releases the lock.
        """
        try:
            order_state = await asyncio.wait_for(
                self.client.ib.whatIfOrderAsync(contract, order),
                timeout=self.WHATIF_TIMEOUT_S)
        except asyncio.TimeoutError as ex:
            raise TimeoutError(
                f'whatIfOrder gave no margin reply within {self.WHATIF_TIMEOUT_S:g}s') from ex
        # ib_async can hand back a LIST of order states — observed live
        # 2026-07-27 on a CASH/IDEALPRO whatIf, where `.numeric` on the list
        # raised AttributeError. Before the fail-closed flip that crash was
        # silently swallowed and the margin check simply never ran for forex;
        # after it, the crash refused the open, which is how it was found.
        # Normalize to the first state; an empty list is a failed whatIf and
        # raises so the caller's fail-closed refusal says why.
        if isinstance(order_state, (list, tuple)):
            if not order_state:
                raise ValueError('whatIfOrder returned no order state')
            # ty narrows a list/tuple element to `object`; the runtime type is
            # ib_async OrderState (duck-typed .numeric/.warningText below).
            order_state = cast(Any, order_state[0])
        # ib_async 3 answers a preview the broker REFUSED (201 "margin
        # calculation is not supported for this contract", 321 validation, ...)
        # with an OrderState that carries the refusal and no margin facts.
        # Raise it by name: the caller refuses the open either way (missing
        # margins fail closed), but "the broker refused the preview: <why>" is
        # the reason the operator can act on.
        if getattr(order_state, 'whatIfRefused', False) is True:
            raise ValueError(
                f'whatIfOrder was refused by the broker: '
                f'{getattr(order_state, "whatIfErrorCode", "?")} '
                f'{getattr(order_state, "whatIfErrorString", "")}'.strip())
        numeric = order_state.numeric(2)
        return {
            'initMarginBefore': numeric.initMarginBefore,
            'maintMarginBefore': numeric.maintMarginBefore,
            'equityWithLoanBefore': numeric.equityWithLoanBefore,
            'initMarginChange': numeric.initMarginChange,
            'maintMarginChange': numeric.maintMarginChange,
            'equityWithLoanChange': numeric.equityWithLoanChange,
            'initMarginAfter': numeric.initMarginAfter,
            'maintMarginAfter': numeric.maintMarginAfter,
            'equityWithLoanAfter': numeric.equityWithLoanAfter,
            # ib_async 3 names the field for what IBKR sends: commission plus
            # exchange and regulatory fees. The key stays `commission` for
            # every reader of this dict.
            'commission': numeric.commissionAndFees,
            'commissionCurrency': str(getattr(order_state, 'commissionCurrency', '') or ''),
            'warningText': order_state.warningText,
        }

    # ── what orders cost (trader/data/order_fees.py): read and kept, and no order waits for any of it ──

    def _fees(self) -> OrderFees:
        fees = self.__dict__.get('_order_fees')
        if fees is None:
            fees = self.__dict__['_order_fees'] = OrderFees(self.duckdb_path)
        return fees

    def _keep_order_fees(self) -> None:
        """On every pulse: what IBKR has said since the last one of what it charged. Never raises."""
        try:
            self._fees().sweep(self.client.ib.fills())
        except Exception as ex:
            logging.debug('what was charged could not be looked through: %s: %s', type(ex).__name__, ex)

    async def fees_of_orders(self, order_ids: List[int]) -> dict:
        """What IBKR charged for these orders of this client: ``{order id: {quantity, fees: {currency: amount}, con_id}}``. An order
        that is not in it was not filled, or IBKR has not said yet; ``quantity`` is how much of it the fees are for."""
        fees = self._fees()
        now = fees.sweep(self.client.ib.fills())
        return await asyncio.to_thread(fees.of, list(order_ids), str(self.ib_account), int(self.trading_runtime_ib_client_id), now)

    @asynccontextmanager
    async def serialized_orders(self):
        """Serialize exposure decisions through submission, reentrant for split legs.

        The OUTERMOST acquisition is where one workflow ends and the next
        begins, so it is also where a record of displaced exits that the
        previous workflow never read is thrown away (see
        ``_discard_unread_displaced``): what a placement cancelled is that
        placement's to report, and no later request may act on it.
        """
        task = asyncio.current_task()
        if getattr(self, '_order_lock_owner', None) is task:
            yield
            return
        if getattr(self, '_order_lock', None) is None:
            self._order_lock = asyncio.Lock()
        assert self._order_lock is not None
        async with self._order_lock:
            self._order_lock_owner = task
            try:
                # Inside the try: whatever happens here, the owner is reset.
                self._discard_unread_displaced()
                self._discard_unread_cuts()
                yield
            finally:
                self._order_lock_owner = None

    def _discard_unread_cuts(self) -> None:
        """Drop the record of a cut-down exit (``executioner.take_cuts``) that
        an EARLIER workflow left unread, so that the request now taking the
        order lock is never told about another request's cut (BUG-206).
        Nothing is logged at the level of a fault: the cut was said at
        WARNING when it was made, and a path that does not report cuts (the
        resize trim, a put-back) leaves its record here by design. Never
        raises (it runs at the start of every placement, exits included)."""
        left = take_cuts(getattr(self, 'executioner', None))
        if left:
            logging.debug('discarded %d unread record(s) of a cut-down exit left by an earlier placement', len(left))

    def _discard_unread_displaced(self) -> None:
        """Drop, loudly, a displaced-exit record an EARLIER workflow left unread.

        Reduction coordination records the caller's own working exits it
        cancelled to make room for a new one, and the placement that caused
        the cancel reads the record before it releases the order lock: to name
        the orders in its reply, or to put them back. A record that is still
        there when the next workflow takes the lock belongs to no request any
        more. Applied to that next request it re-placed an old stop - or an
        old MARKET close - for another instrument, on a position that could
        be flat, and told a caller that had cancelled nothing that its exits
        were gone (BUG-05).

        So it is logged once at ERROR, naming every order, and nothing else is
        done with it: NOT re-placed, NOT reported to the new request. The
        orders it names were cancelled and may have left a position without
        the exit it had; the line is the only trace, which is why it is an
        ERROR.

        Never raises. It runs at the start of every placement, exits included:
        a failure to read or describe a stale record must not cost the order
        that is waiting behind it.
        """
        try:
            executioner = getattr(self, 'executioner', None)
            if executioner is None or not hasattr(executioner, 'pop_displaced'):
                return
            left = executioner.pop_displaced()
            if not isinstance(left, list) or not left:
                return
            from trader.trading.executioner import describe_displaced
            lines = describe_displaced(left)
            logging.error(
                'working exit order(s) cancelled by an EARLIER placement were never accounted for by it; '
                'the record is discarded here and nothing is re-placed for it - check `mmr orders` and '
                're-protect what is still held: %s',
                '; '.join(lines) if lines else f'{len(left)} unreadable record(s)')
        except Exception as ex:
            logging.error('could not discard an unread displaced-exit record (the placement goes on): %s', ex)

    def _journal_recovered(self) -> None:
        """A durable journal operation succeeded; clear the outage flag.

        ``_journal_degraded`` is set wherever a journal call fails, including
        read-only lookups, and used to be cleared nowhere, so one transient
        ``database is locked`` disabled new exposure until the process was
        restarted. Every open still fails closed at the actual reservation and
        submission-audit writes, so clearing on a successful transaction cannot
        admit an open that the journal would refuse.
        """
        previous = getattr(self, '_journal_degraded', '')
        if previous:
            logging.info('execution journal recovered after: %s', previous)
        self._journal_degraded = ''

    async def _probe_journal_if_degraded(self) -> None:
        """Re-test a flagged journal with a real transaction before refusing an open."""
        if not getattr(self, '_journal_degraded', ''):
            return
        try:
            journal = await asyncio.to_thread(self.server_order_journal)
            await asyncio.to_thread(journal.reservations, self.ib_account)
        except Exception as ex:
            self._journal_degraded = str(ex)
            return
        self._journal_recovered()

    # Words by which a reply is filed somewhere (the strategy executor's
    # submission_outcome vocabularies, the verdict prefixes, the gate names a
    # client looks for). What is ADDED to the execution-journal refusal below
    # carries none of them, so the refusal is filed exactly as it was.
    _REPLY_FILING_WORDS = ('unknown', 'deferred:', 'partial:', 'timeout', 'timed out', 'connection',
                           'reject', 'refus', 'risk gate', 'margin', 'leverage')
    _EXECUTION_JOURNAL_REFUSAL = 'execution journal degraded; new exposure is disabled'

    def _execution_journal_refusal(self, health) -> str:
        """The words an opening is refused with while the execution journal is
        not healthy: the ones it always had and, in brackets, why - the order
        tracker's own error text, or that the replay of the broker's executions
        is not confirmed yet. Report only: WHAT is refused is decided by the
        caller, on the same health it hands in.

        A reason that holds a word replies are filed by (a storage error can
        say 'connection') is left out: the refusal then reads as it always
        did, and `status()` / the log carry the reason."""
        refusal = self._EXECUTION_JOURNAL_REFUSAL
        if not isinstance(health, dict):
            return refusal
        why = health.get('error')
        if not why and health.get('replay_required') is True:
            why = ("the replay of the broker's execution history is not confirmed yet; it is retried "
                   f'within {self._EXECUTION_REPLAY_RETRY_S} s')
        if not isinstance(why, str) or not why:
            return refusal
        if any(word in why.lower() for word in self._REPLY_FILING_WORDS):
            return refusal
        return f'{refusal} ({why})'

    def _execution_journal_status(self) -> Optional[dict]:
        """The execution journal's health for ``status()``: what the order
        tracker says of itself (no I/O). ``replay_cannot_clear`` is True in the
        one state no replay ends - an order stored as more than one row when
        the service started. None when there is no tracker to ask."""
        tracker = getattr(self, 'order_tracker', None)
        health = getattr(tracker, 'health', None)
        if not isinstance(health, dict):
            return None
        return {'healthy': health.get('healthy') is True,
                'replay_required': health.get('replay_required') is True,
                'replay_cannot_clear': bool(self._replay_cannot_clear(tracker)),
                'error': str(health.get('error') or '')}

    @staticmethod
    def _replay_cannot_clear(tracker) -> str:
        """The tracker's reason why no replay will be acknowledged ('' when a
        replay can clear what is in the way, or the tracker cannot say)."""
        standing = getattr(tracker, 'replay_cannot_clear', None)
        if not callable(standing):
            return ''
        try:
            said = standing()
        except Exception:
            return ''
        return said if isinstance(said, str) else ''

    async def margin_checks(self, contract: Contract, order: Order) -> RiskGateResult:
        """Shared opening-order margin policy for every execution path."""
        restored = self.opening_restore_error()
        if restored:
            return RiskGateResult(False, reason=restored,
                                  checks={'broker_reconciliation': 'unevaluable:restored-state'})
        misread = self.opening_config_error()
        if misread:
            return RiskGateResult(False, reason=misread,
                                  checks={'configuration': 'unevaluable:trader.yaml'})
        other_login = self.opening_login_error()
        if other_login:
            return RiskGateResult(False, reason=other_login,
                                  checks={'broker_login': 'unevaluable:account-not-managed'})
        if self._ib_setup_pending():
            return RiskGateResult(False, reason='IB subscriptions are not set up on this connection (setup pending '
                                                'or being retried); new exposure is disabled',
                                  checks={'broker_setup': 'unevaluable:setup-incomplete'})
        tracker = getattr(self, 'order_tracker', None)
        await self._probe_journal_if_degraded()
        health = tracker.health if tracker is not None else None
        if getattr(self, '_journal_degraded', '') or (health is not None and not health['healthy']):
            return RiskGateResult(False, reason=self._execution_journal_refusal(health),
                                  checks={'execution_journal': 'unevaluable:durable-storage'})
        if (contract.secType or '').upper() == 'CASH':
            return RiskGateResult(True, checks={
                'leverage': 'skipped:forex-cash', 'margin_cushion': 'skipped:forex-cash'})
        impact = await self._margin_impact_or_refusal(contract, order)
        if isinstance(impact, SuccessFail):
            return RiskGateResult(False, reason=impact.error or 'margin unavailable',
                                  checks={'leverage': 'unevaluable:margin-data'})
        inputs = self.gather_risk_inputs()
        if self.risk_gate is None:
            return RiskGateResult(False, reason='risk gate unavailable')
        return self.risk_gate.check_leverage(
            impact, inputs.portfolio_value if inputs.portfolio_value_evaluable else 0.0)

    def _restore_marker_directory(self) -> Optional[str]:
        database_path = getattr(self, 'duckdb_path', None)
        if not isinstance(database_path, (str, os.PathLike)):
            return None
        return os.path.dirname(os.fspath(database_path))

    def opening_restore_error(self) -> Optional[str]:
        """A restored journal cannot authorize exposure until explicitly reconciled."""
        directory = self._restore_marker_directory()
        if directory is None:
            return None
        marker = os.path.join(directory, 'BROKER_RECONCILIATION_REQUIRED.json')
        try:
            os.stat(marker)
        except FileNotFoundError:
            return None
        except OSError as ex:
            return f'broker reconciliation marker cannot be read: {ex}'
        return ('broker reconciliation is required after database restore; new exposure is disabled '
                '(review `mmr restore-ack --status`, `mmr orders` and `mmr trades`, '
                'then `mmr restore-ack --reason "..." --attest`)')

    def opening_config_error(self) -> Optional[str]:
        """A trader.yaml that is not understood authorizes no exposure (owner
        decision 15): the sentence an OPENING is refused with while a finding
        of this service's start stands, else None. Asked beside
        ``opening_restore_error`` - in the shared opening policy and at the
        placement chokepoint for a non-exit token - and never for an exit."""
        return refusal_text(tuple(getattr(self, '_config_findings', ()) or ()))

    def _quote_clock(self) -> float:
        """The clock a quote's age is read against: the process clock, epoch
        seconds - the one ib_async stamps a Ticker with and IBAIORx records a
        loss of market data with. A seam of its own, NOT ``_order_instant``:
        that one says which SESSION an order is judged in (tests pin it to a
        Tuesday afternoon), this one how long ago a packet arrived."""
        return time.time()

    def _opening_quote_gap(self, ticker: Any) -> Optional[str]:
        """Why ``ticker`` is not a quote an OPENING may be sized or valued on,
        or None when it is one (owner decision 7:
        ``quote_usability.opening_quote_gap`` over what the Ticker states, this
        service's bound and the last recorded loss of market data).

        Asked where an OPENING part takes its size or its value from a quote
        that was read - ``_place_order_simple`` (an amount, a market order, a
        sell that opens a short), ``_opening_quote`` (the approve path's
        valuation) and ``_tier_notional`` (the approver tier, the budget
        match) - on the Ticker that consumer has read, when it uses it. Never
        asked for a part that reduces a position, and never for a quote that
        could not be read at all (that keeps its own answer: nothing to size
        on, not evaluable). TOTAL: whatever goes wrong inside is answered as
        a sentence - a quote that cannot be judged is not a usable one."""
        try:
            unusable = getattr(self, '_opening_quote_setting_error', None)
            if unusable is not None:
                return unusable
            bound = getattr(self, '_opening_quote_max_age_s', None)
            return quote_usability.opening_quote_gap(
                quote_facts(ticker), self._quote_clock(),
                quote_usability.DEFAULT_MAX_AGE_S if bound is None else bound,
                getattr(self.client, '_md_lost_at', None))
        except Exception as ex:     # noqa: BLE001 - total by contract: see the docstring
            return f'the quote could not be judged ({type(ex).__name__}: {ex})'

    def _currency_pair_by_quantity_is_not_judged(self, contract: Any) -> bool:
        """The one opening whose quote is not judged (owner decision 7 is
        about a quote that "sizes or values an opening"): a currency pair
        given as a QUANTITY while the approver tier is off. No gate values
        it - concentration and the turnover caps do not apply to a pair - and
        the same order with no quote at all is placed today; "no quote" and
        "a quote that is not usable" have one answer. A pair sized from an
        AMOUNT is judged where it is sized, and with the tier on every
        opening is judged where the tier values it; neither asks here.

        The tier is "off" exactly where ``enforce_approver_tier`` reads it as
        off. Anything that cannot be read is not the exemption."""
        try:
            if not is_forex(getattr(contract, 'secType', '') or ''):
                return False
            held = getattr(self, 'approver_required_above_usd', 0.0)
            threshold = usable_threshold(held)
            if threshold is not None:
                return threshold == 0
            return not isinstance(held, bool) and (
                (isinstance(held, int) and held < 0)
                or (isinstance(held, float) and math.isfinite(held) and held < 0))
        except Exception:           # noqa: BLE001 - see the docstring
            return False

    def _position_was_read_for(self, contract: Any) -> bool:
        """Whether the classifier READ the position of this instrument: False
        when the last ``_signed_position`` made for it in this task failed,
        or answered a size that is no number.

        The classifier fails closed - an order whose position read fails is
        "opening" (``split_for_order``, ``order_reduces_exposure``) - and
        such an order may be a close: before the quote of an opening was
        judged it was valued on whatever quote there was, went on, and
        reached the broker as the exit it is once the position could be read
        again, at the next classifier on its way. The rule about the quote is
        for openings only (owner decision 7), and what happens to an order
        nobody has read as one is not decided: it keeps what it had. So each
        place that judges a quote asks this FIRST, in the same synchronous
        stretch as its classification and never after an await - what is
        answered is then what that classification's own read said - and
        judges only on True.

        No read is made here. True when no read of this instrument is on
        record at all (a contract that names no instrument is classified
        without one, and can be no exit at any later classifier either).
        Never raises."""
        try:
            last = _POSITION_AS_READ.get()
            if last is None or last[0] != int(getattr(contract, 'conId', 0) or 0):
                return True
            return last[1] is not None and math.isfinite(last[1])
        except Exception:           # noqa: BLE001 - nothing on record that says the read failed
            return True

    def restore_marker_status(self) -> dict:
        """What the restore marker says and whether it is refusing opens."""
        from trader.data.db_backup import read_restore_marker
        directory = self._restore_marker_directory()
        if directory is None:
            status: dict = {'present': False, 'path': None, 'marker': None, 'error': None}
        else:
            status = read_restore_marker(directory)
        reason = self.opening_restore_error()
        status['opening_blocked'] = bool(reason)
        status['reason'] = reason
        return status

    async def acknowledge_restore_marker(self, reason: str) -> dict:
        """Operator acknowledgment of the restore marker: the deliberate human
        act after which the stack may open exposure again.

        Requires a non-empty reason and a FRESH, COMPLETE broker snapshot —
        the acknowledgment says "I reviewed reconciliation against broker
        truth", and a snapshot that is incomplete (IB down, replay pending,
        account unconfirmed) is not something that could have been reviewed.
        The snapshot's identity is recorded as evidence beside the reason.
        Never invoked automatically.
        """
        from trader.data.db_backup import acknowledge_restore_marker, read_restore_marker
        if not isinstance(reason, str) or not reason.strip():
            return {'acknowledged': False, 'error': 'a non-empty reason is required'}
        directory = self._restore_marker_directory()
        if directory is None:
            return {'acknowledged': False, 'error': 'no database directory configured; nothing to acknowledge'}
        if not read_restore_marker(directory)['present']:
            return {'acknowledged': False, 'error': 'no restore marker present; opens are not blocked by a restore'}
        try:
            snapshot = await self.execution_snapshot()
        except Exception as ex:
            return {'acknowledged': False, 'error': f'refused: broker snapshot unavailable: {type(ex).__name__}: {ex}'}
        summary = {field: snapshot.get(field) for field in (
            'complete', 'positions_complete', 'orders_complete', 'executions_complete',
            'account_confirmed', 'journal_healthy', 'observed_at')}
        if not (snapshot.get('complete') and snapshot.get('positions_complete')):
            return {'acknowledged': False,
                    'error': 'refused: broker snapshot is not complete; reconciliation cannot have been '
                             'reviewed against it (see snapshot fields)',
                    'snapshot': summary}
        evidence = dict(summary, account=self.ib_account, boot_id=_BOOT_ID,
                        positions=len(snapshot.get('positions') or []),
                        orders=len(snapshot.get('orders') or []))
        # Serialized with placements so an open cannot evaluate the marker in
        # the middle of its removal.
        async with self.serialized_orders():
            try:
                record = await asyncio.to_thread(acknowledge_restore_marker, directory, reason, 'operator', evidence)
            except FileNotFoundError:
                return {'acknowledged': False, 'error': 'no restore marker present; opens are not blocked by a restore'}
            except Exception as ex:
                return {'acknowledged': False, 'error': f'acknowledgment not persisted: {type(ex).__name__}: {ex}'}
        logging.warning('RESTORE MARKER ACKNOWLEDGED by operator: %s (record %s); new exposure is enabled again',
                        reason.strip(), record['path'])
        await self._mirror_audit_event(
            'RESTORE_MARKER_ACKNOWLEDGED', strategy_name='operator',
            metadata={'reason': record['reason'], 'path': record['path'], 'evidence': evidence,
                      'acknowledged_at': record['acknowledged_at']})
        return {'acknowledged': True, **record}

    def fx_rates_to_base(self) -> dict[str, float]:
        """Finite, account-scoped conversion rates, with an explicit base row.

        reqAccountUpdates delivers per-currency FX as ``$LEDGER-ExchangeRate``
        rows (ib_async's rendering of IB's ``$LEDGER:ALL`` summary); only some
        account types expose the plain ``ExchangeRate`` tag. Both are read and
        the ledger form wins, exactly as ``get_account_cash_by_currency`` does.
        Matching the plain tag alone returned ``{base: 1.0}`` on a ledger
        account, which made every non-base position value non-evaluable and
        refused every non-base open fail-closed.

        A rate row that carries no number is no rate, and is dropped like a
        zero or a negative one: text, NaN, an infinity, 1e300 and beyond, and
        IBKR's unset sentinels as ``ib_compat.account_money`` reads them
        (``float()`` read ``2147483647`` here as a rate of 2.1 billion). The
        currency then has the rate of its other tag form if the account
        carries one, and otherwise none: ``convert_notional`` answers None,
        "could not be valued".
        """
        ledger: dict[str, float] = {}
        plain: dict[str, float] = {}
        base_currency = None
        for value in self.client.ib.accountValues():
            if value.account != self.ib_account or not value.currency or value.currency == 'BASE':
                continue
            if value.tag == 'NetLiquidation':
                # The account's own NetLiquidation row is denominated in the
                # base currency; its rate is 1.0 by definition.
                base_currency = value.currency
                continue
            if value.tag not in ('$LEDGER-ExchangeRate', 'ExchangeRate'):
                continue
            rate = account_money(value.value)
            if rate is not None and rate > 0:
                (ledger if value.tag.startswith('$LEDGER-') else plain)[value.currency] = rate
        rates = {**plain, **ledger}
        if base_currency:
            rates[base_currency] = 1.0
        return rates

    def convert_notional(self, value: float, currency: str, target: str = 'BASE') -> Optional[float]:
        """Convert financial units explicitly; missing FX never means rate one.

        A rate table that cannot be READ is "no rate" as well, whatever the
        reader raised, and is said once at WARNING with what it raised
        (BUG-402). Four kinds of error were read so before
        (``executioner.READ_AS_NO_RATE``, the ones caught below) and any
        other left this method: the audit writer calls it for every
        order, so an EXIT went out with its ORDER_SUBMITTED row unwritten and
        the journal marked degraded for a fault of the account feed. The row
        is written now, as "not evaluable".

        That answer must not let an OPENING order through that the exception
        used to stop: both order paths ask ``exchange_rates_unreadable`` for
        an opening before they convert, and refuse it by name.
        """
        if not currency or not math.isfinite(value) or value < 0:
            return None
        if currency == target:
            return value
        try:
            rates = self.fx_rates_to_base()
        except Exception as ex:
            logging.warning(
                'exchange rates could not be read (%s: %s): an amount in %s has no value in %s and is '
                'treated as not evaluable',
                type(ex).__name__, ex, currency, 'the base currency' if target == 'BASE' else target)
            return None
        try:
            source_rate = rates[currency]
            target_rate = 1.0 if target == 'BASE' else rates[target]
            converted = value * source_rate / target_rate
            return converted if math.isfinite(converted) else None
        except (KeyError, TypeError, ValueError, AttributeError):
            return None

    # ------------------------------------------------------------------
    # The rate of a currency the account states none for (the owner, 2026-12-25): for openings alone. An exit never
    # comes past these, waits for none of them, and is sized, valued and recorded by ``convert_notional`` as it was.
    # ------------------------------------------------------------------

    def _pair_prices(self) -> PairPrices:
        prices: Optional[PairPrices] = self.__dict__.get('_pair_prices_told')
        if prices is None:
            prices = self._pair_prices_told = PairPrices(lambda pair, within: self.client.last_daily_price(pair, within), lambda: self._quote_clock())
        return prices

    def _account_currency(self) -> str:
        """The currency the account is kept in: that of its NetLiquidation, as ``fx_rates_to_base`` reads it. '' when it is not known."""
        return next((str(row.currency) for row in self.client.ib.accountValues()
                     if row.account == self.ib_account and row.tag == 'NetLiquidation' and row.currency and row.currency != 'BASE'), '')

    def _by_the_price_of_a_pair(self, value: float, currency: str, target: str = 'BASE') -> Optional[float]:
        """An amount at IB's last price of its currency against the dollar (``trader.trading.pair_rate``), as far as that
        has been told, and at the account's own rates where it states them. Nothing is asked for here."""
        try:
            if not currency or not math.isfinite(value) or value < 0:
                return None
            rates = self._pair_prices().beside(self.fx_rates_to_base(), self._account_currency(), currency)
            converted = value * rates[currency] / (1.0 if target == 'BASE' else rates[target])
            return converted if math.isfinite(converted) else None
        except Exception as ex:                 # noqa: BLE001 - no rate, which the caller refuses the opening for
            logging.debug('no value of an amount in %s by the price of its pair: %s: %s', currency, type(ex).__name__, ex)
            return None

    def convert_at_a_pair_price(self, value: float, contract: Contract, target: str = 'BASE') -> Optional[float]:
        """``convert_notional`` for an OPENING that it had no rate for. Answers for the one instrument and side that this
        task's order was found to open before it took the lock (``_priced_by_its_pair``), while the broker's list
        still says that it opens, and for nothing else: a holding that came in the meantime ends it, and so does an
        order that goes through zero, whatever has been told of the currency before. What it is valued at is said here,
        where it is used, once an order."""
        mark = _AT_A_PAIR_PRICE.get()
        if mark is None or mark.conid != _conid_or_none(contract) or not self._only_opens_by_ibs_list(mark.conid, mark.side):
            return None
        converted = self._by_the_price_of_a_pair(value, contract.currency, target)
        if converted is not None and not mark.said:
            mark.said = True
            self._say_the_price_of_a_pair(contract)
        return converted

    def _say_the_price_of_a_pair(self, contract: Contract) -> None:
        """One line of the log. It reads the account once more, and no order is refused because that failed."""
        try:
            named = self._pair_prices().named(self.fx_rates_to_base(), self._account_currency(), contract.currency)
        except Exception as ex:                 # noqa: BLE001 - see the docstring
            named = f'the price of its pair ({type(ex).__name__} while it was read for this line)'
        logging.info('the account states no exchange rate for %s: an opening in %s (conId %s) is valued at %s', contract.currency, contract.symbol, contract.conId, named)

    def _only_opens_by_ibs_list(self, conid: int, side: str) -> bool:
        """Is an order on this side of the instrument an opening and nothing else, however large, by the position list of
        the connection ITSELF? The connection is up, has read the account's positions, no fill of this service's own is
        still missing in them (``position_picture``: the first share of a name is reported 1 to 2 s after its fill), and
        every row of the instrument states its size: none, or one on the side of the order. The cache that
        ``get_positions`` falls back on when that list cannot be read is not asked: it can be behind, or empty. In any
        doubt False. Never raises, reads what is in memory and waits for nothing."""
        try:
            ib = self.client.ib
            if side not in ('BUY', 'SELL') or getattr(self, '_positions_synced_ib', None) is not ib or ib.isConnected() is not True:
                return False
            if position_picture.behind_until(self._picture_of(conid), self._picture_clock(), self.POSITION_PICTURE_WAIT_S) is not None:
                return False
            sizes = [num_or_none(row.position) for row in ib.positions(account=self.ib_account)
                     if row.account == self.ib_account and int(getattr(row.contract, 'conId', 0) or 0) == conid]
            return all(size is not None and math.isfinite(size) and (size == 0 or (size > 0) is (side == 'BUY')) for size in sizes)
        except Exception as ex:                 # noqa: BLE001 - the order is then valued as it always was
            logging.debug('whether an order on conId %s only opens could not be told: %s: %s', conid, type(ex).__name__, ex)
            return False

    def _needs_the_price_of_a_pair(self, contract: Contract, action: Any) -> bool:
        """Is this an opening and nothing else (``_only_opens_by_ibs_list``), in a currency the account states no rate for?
        In any doubt False: the order may be a close, and a close waits for no price of a currency. False for a currency
        pair, which is not judged by its value. Never raises."""
        try:
            if is_forex(getattr(contract, 'secType', '') or '') or not self._only_opens_by_ibs_list(int(contract.conId or 0), str(action).strip().upper()):
                return False
            return contract.currency not in self.fx_rates_to_base()
        except Exception as ex:                 # noqa: BLE001 - as above
            logging.debug('whether an order needs the price of a currency pair could not be told: %s: %s', type(ex).__name__, ex)
            return False

    async def _learn_the_price_of_a_pair(self, contract: Contract, action: Any, may_open: bool = True) -> None:
        """The FIRST thing that is done for an order, before every look at the position and before its quote: one that only
        opens, in a currency the account states no rate for, asks IB for the price of the pair (4 s at most, and only when
        the last answer is old). What happens meanwhile is found by the looks that every order takes after it, and an own
        fill of that time is waited for with this order's one wait. Any other order passes at once. Never raises."""
        if not (may_open and self._needs_the_price_of_a_pair(contract, action)):
            return
        try:
            told = await self.rate_for_an_opening(contract.currency)
            if told['rate'] is None:
                logging.warning('there is no exchange rate for an opening in %s (conId %s): %s', contract.symbol, contract.conId, told['why'])
        except Exception as ex:                 # noqa: BLE001 - the opening then has no value, and is refused for that as it always was
            logging.warning('the price of %s could not be asked for: %s: %s', contract.currency, type(ex).__name__, ex)

    @asynccontextmanager
    async def _priced_by_its_pair(self, contract: Contract, action: Any, may_open: bool = True, ahead: bool = False):
        """Inside, an order that only opens by the last look before the account order lock may be valued at the price of the
        pair, as far as it has been told, while it still only opens (``convert_at_a_pair_price``). Any other order is
        valued as it always was. Nothing is asked or waited for here. ``ahead``: a handler's look, before the order's own."""
        mark = (_AT_A_PAIR_PRICE.set(_AtAPairPrice(int(contract.conId), str(action).strip().upper(), said=ahead))
                if may_open and self._needs_the_price_of_a_pair(contract, action) else None)
        try:
            yield
        finally:
            if mark is not None:
                _AT_A_PAIR_PRICE.reset(mark)

    def _rate_of_an_amount(self, contract: Contract) -> Optional[float]:
        """What an order given as an amount is turned into shares at: the account's rate, and for one that only opens the
        price of the pair where the account states none. One that reduces has the account's or none."""
        rate = self.convert_notional(1.0, contract.currency)
        return self.convert_at_a_pair_price(1.0, contract) if rate is None else rate

    async def rate_for_an_opening(self, currency: str, contract: Optional[Contract] = None, action: Any = '') -> dict:
        """What one unit of ``currency`` is worth in the account's, for whoever turns an amount into shares for an
        OPENING, or says why one was refused: ``{'rate', 'of_the_account', 'price', 'why'}``. ``price`` names the prices of
        pairs that it is made of where the account states no rate; ``why`` what is missing where there is no rate at all.
        With a contract and an action it answers for that order alone, and has no price for one that is not known to
        only open, before the wait or after it: a caller's own look at the positions can be of a moment without any."""
        currency, none = str(currency or '').strip().upper(), {'rate': None, 'of_the_account': False, 'price': None}

        def not_known_to_open() -> bool:
            return contract is not None and currency not in self.fx_rates_to_base() and not self._needs_the_price_of_a_pair(contract, action)
        if not_known_to_open():
            return {**none, 'why': f'the account states no rate for {currency}, and the price of the pair is for an order that is known to open and to reduce nothing'}
        rates, base = self.fx_rates_to_base(), self._account_currency()
        await self._pair_prices().ask(self._pair_prices().to_ask(rates, base, currency))
        rates, base = self.fx_rates_to_base(), self._account_currency()      # as they are now: IB can have stated one meanwhile
        if currency in rates:
            return {'rate': rates[currency], 'of_the_account': True, 'price': None, 'why': ''}
        if not_known_to_open():
            return {**none, 'why': f'the account states no rate for {currency}, and it is not known any more that the order only opens'}
        if not base:
            return {**none, 'why': NO_CURRENCY_OF_THE_ACCOUNT}
        rate = self._by_the_price_of_a_pair(1.0, currency)
        if rate is not None:
            return {'rate': rate, 'of_the_account': False, 'price': self._pair_prices().named(rates, base, currency), 'why': ''}
        missing = ['.'.join(dollar_pair(each) or ()) for each in PairPrices.legs(rates, base, currency) if not self._pair_prices().is_recent(each)]
        why = (f'the account holds no {currency}, and IB gave no price of {" or ".join(missing)} from the last days' if missing and (currency == DOLLAR or dollar_pair(currency))
               else f'{currency or "no name"} is no currency IB lists a pair of')
        return {**none, 'why': why}

    def aggregate_position_value(self, contract: Contract, action: str,
                                 quantity: float, order_value: float,
                                 opening_part: bool = False) -> float:
        """Post-order exposure including same-direction working openings.

        The arithmetic - and "unreadable is NaN, not flat" - is the pure,
        contracted ``gate_valuation.aggregate_exposure``; this method reads
        the position and the working-order book for it.

        The book is read twice and the gate is handed the LARGER exposure.

        ``working_trades`` is the list reduction coordination reads. It holds
        ONE row for all the orders of a client that carry no API order id,
        and an order placed by hand in TWS or the mobile app carries none: of
        N such orders on one instrument, N - 1 were not counted here. Flat,
        two manual BUY 400 working, a BUY 100 at 10.00 was judged as 5,000
        where the book holds 9,000 (BUG-10). ``every_working_order`` holds one
        row per order, and its count is the one that says what the position
        can become.

        Why the first reading is kept beside it. Counting more same-side
        orders raises the figure whenever the order ADDS to the position read
        here - every opening order while that read is current. It LOWERS the
        figure when the position read here is on the other side of the order:
        the opening half of a position-crossing order whose reduction has
        already left the working set while the position still shows it, or a
        position that moved after the order was classified. The orders are
        then netted against shares, and the more of them are counted, the less
        is left (100 long read, SELL 10 to open, manual SELL 30 + 30: 60
        shares counting one of them, 30 counting both). Whatever the first
        reading says in that state, an order it refuses stays refused: the
        gate never gets less than it got before the second reading existed.

        An order whose quantity cannot be read is never counted as nothing.
        One the first list holds raises the coordinator's UNKNOWN, as it
        always did; one that only the second list holds is raised as
        ``WorkingOrdersUnreadableError``, the unreadable book both order
        paths refuse an open on.

        The position is read by ``_opening_position_read``, not by the exit
        classifier's ``_signed_position``: a position row of the instrument
        that states no size makes the position unknown here - NaN, which the
        gate refuses - where the classifier's reader counts it as nothing
        held (owner decision 72; BUG-155). Every other row is read as the
        classifier reads it.

        That decision changed the NUMBER and nothing about the book. Beside
        a size-less row the working orders are read exactly when they were
        read while such a row counted as nothing held, so a book that cannot
        be read is still raised there. For an order whose concentration is
        not looked at (a currency pair) that is the only refusal there is in
        that state. The answer is NaN either way.

        A currency pair whose position READ FAILED gets no answer at all:
        ``OpeningPositionUnreadError``, which both order paths refuse the
        order on. NaN refuses a stock there and never refused a pair, whose
        concentration is not looked at (owner's answer of 2026-12-15:
        "Refuse, as for stocks"). For every other instrument, and for a pair
        in every other state, nothing is raised that was not.

        ``opening_part`` is said by the two order paths for the part of a
        position-crossing order that the server itself split off as opening
        (``force_open``), and for nothing else. Such a part is never judged
        on less than itself: its closing part went out a moment ago, and
        when that has filled while the position read here still shows the
        holding, the part is netted against shares that are gone - 100 read,
        SELL 150 to open, 50 shares for the gate (BUG-426). The figure is
        then the larger of the one above and the part alone from flat
        (``gate_valuation.opening_part_exposure``). It is never lowered, and
        for any other order it is the figure it was.
        """
        held, as_classified = self._opening_position_read(int(contract.conId or 0))
        if as_classified is None and is_forex(getattr(contract, 'secType', '') or ''):
            # The read FAILED (the second answer is None in that state and in
            # no other), and the order is in a currency pair. The answer
            # below would be NaN, which the gate refuses for every instrument
            # whose concentration it looks at - and it does not look at a
            # pair's, so that order went out, a close as much as an opening:
            # the server could not tell which it was. It is refused where the
            # stock's is, by both order paths (owner's answer of 2026-12-15).
            # A size-less row, and a row that is not a number, are not this
            # state: they answer as they did.
            raise OpeningPositionUnreadError(POSITION_UNREAD)
        pending = 0.0
        every = 0.0
        # The book is only read when the position was READ (and the order has
        # a size): with the read failed the answer is NaN whatever is working.
        # ``as_classified``, not ``held``: a size-less row makes ``held``
        # unknown, and the book was read beside one before it did.
        if exposure_readable(as_classified, quantity):
            for trade in self.working_trades(contract):
                order = trade.order
                if str(order.action).upper() == str(action).upper():
                    # Not orderStatus.remaining alone: a native PendingSubmit
                    # reports remaining=0 until IB acknowledges it, which read a
                    # just-submitted same-direction open as no exposure at all.
                    # Same treatment as the reduction coordinator.
                    pending += _working_reduction_quantity(trade)
            for trade in self.every_working_order(contract):
                if str(trade.order.action).upper() == str(action).upper():
                    try:
                        # The same reading of each order as above.
                        every += _working_reduction_quantity(trade)
                    except RuntimeError as ex:
                        # An order whose quantity cannot be read is never
                        # counted as nothing. Only an order the first list does
                        # not hold can end here (the loop above has just read
                        # the others), and it is reported as what it is for
                        # this check: a book that cannot be read, which both
                        # order paths catch and refuse the open on. Let through
                        # as the coordinator's RuntimeError it would leave the
                        # expressive path's flip split by the back door, after
                        # the reduction had been placed, and the reply and the
                        # journal would say UNKNOWN and nothing of the
                        # reduction.
                        raise WorkingOrdersUnreadableError(
                            'UNKNOWN: working orders unreadable: the quantity of a working order on '
                            f'this side cannot be read (order id {trade.order.orderId}, '
                            f'permId {getattr(trade.order, "permId", None)})') from ex
        as_before = aggregate_exposure(held, action, quantity, pending, order_value)
        every_order = aggregate_exposure(held, action, quantity, every, order_value)
        if math.isnan(as_before) or math.isnan(every_order):
            # Not a number is "unevaluable", which the gate refuses. It is
            # never replaced by a number (max() of a NaN and a number is
            # whichever came first).
            return float('nan')
        if opening_part:
            return opening_part_exposure(max(as_before, every_order), quantity, order_value)
        return max(as_before, every_order)

    def every_working_order(self, contract: Contract) -> list:
        """Every working order on ``contract`` in the pinned account, one row
        per order: the book as the concentration check has to count it.

        ``working_trades`` (below) keys its rows ``(clientId, orderId)``. An
        order placed by hand in TWS or the mobile app has no API order id -
        IB reports it with ``orderId`` 0, and ib_async files it under its
        ``permId`` - so every such order of one client is the SAME row there
        and only the last one read survives. That list is what reduction
        coordination reads, and what an exit does about orders this client
        did not place is the owner's decision; it is left exactly as it is.
        This reader exists so that ``aggregate_position_value`` does not
        inherit the collapse.

        A row is an order:

          * ``(clientId, orderId)`` for an order that has an API order id -
            the key ``working_trades`` uses, so a locally captured trade and
            the session's record of the same order are still one row;
          * ``('permId', permId)`` for one that has none: IB's permanent id
            of the order, whoever placed it;
          * the ``Trade`` object itself when it has neither. Nothing is known
            that could make two such records one order, and a record dropped
            here is an order the check does not count.

        The candidates, the instrument / account / finished-status filter and
        the ``WorkingOrdersUnreadableError`` are those of ``working_trades``.
        """
        candidates = list(self._live_submitted_trades())
        try:
            candidates.extend(self.client.ib.openTrades())
        except Exception as ex:
            raise WorkingOrdersUnreadableError(
                f'UNKNOWN: working orders unreadable: {type(ex).__name__}: {ex}') from ex
        rows: dict = {}
        for trade in candidates:
            order = trade.order
            if (getattr(trade.contract, 'conId', None) != contract.conId
                    or getattr(order, 'account', '') != self.ib_account
                    or trade.orderStatus.status in self._TERMINAL_STATUSES):
                continue
            # Who the order is: the one pure rule (order_identity). What it
            # does not name keeps the key it always had - an order id that is
            # not a positive whole number is still that client's order of
            # that "number", and a record with neither id is a row of its own.
            key: Optional[tuple] = order_identity(
                getattr(order, 'clientId', 0), order.orderId, getattr(order, 'permId', 0))
            if key is None:
                key = (getattr(order, 'clientId', 0), order.orderId) if order.orderId else ('trade', id(trade))
            rows[key] = trade
        return list(rows.values())

    async def reread_all_open_orders(self, timeout: float) -> list:
        """One all-clients open-order read (``reqAllOpenOrders``), bounded,
        and the Trader's ONE way of making it: what a complete answer lists
        is recorded as this connection's view of the orders this client did
        not place (``ended_elsewhere``).

        IB sends this client no status for an order it did not place - a
        manual TWS or mobile order, another API client's. ib_async files
        every order of any all-clients answer in its trade list and never
        retires one: an order that has ended at the broker stays "working"
        there for the life of the connection (BUG-34). The only evidence
        that it ended is a later all-clients answer that no longer lists it.

        ``timeout`` bounds the request (``single_flight`` withdraws one it
        gives up on) AND the wait for its turn: ``single_flight`` runs one
        fixed-key request at a time and bounds only the request.

        Returns the trades of the answer, and raises what the request raises
        (a timeout included): the caller decides what a failed read means. A
        read that fails records nothing - the view stays the one there was -
        and neither does an answer that may be another request's
        (``_no_request_given_up``).
        This does NOT feed the book (the connect-time read does that itself:
        feeding again would prepend every order to the book's history).
        """
        ib = self.client.ib
        trades = await asyncio.wait_for(
            single_flight(ib, 'openOrders', ib.reqAllOpenOrdersAsync, timeout), timeout)
        self._record_all_clients_answer(ib, trades)
        return trades

    def _record_all_clients_answer(self, ib, trades) -> None:
        """Keep what a COMPLETE all-clients open-order answer of ``ib``
        listed: ``(ib, SEEN, LATEST)`` - every identity any complete answer
        of this IB object has listed, and what this one listed.

        Complete means: the answer arrived, the socket it arrived on is
        connected, AND the answer is this request's
        (``_no_request_given_up``). Anything else - a socket that is not
        connected (the bool True is the only "connected"), no session at all
        (a stand-in client), an answer that is not a list of orders, an IB
        object on which a request has been given up - records nothing: the
        view stays the one there was. An answer taken on another IB object
        starts the sets again: SEEN never crosses a reconnect. Never raises:
        the record is evidence for a later exit, and the read that produced
        it must not fail for it.
        """
        try:
            if ib is None or ib.isConnected() is not True or not isinstance(trades, (list, tuple)):
                return
            if not self._no_request_given_up(ib):
                return
            latest = set()
            for trade in trades:
                order = trade.order
                identity = order_identity(getattr(order, 'clientId', None), getattr(order, 'orderId', None),
                                          getattr(order, 'permId', None))
                if identity is not None:
                    latest.add(identity)
            previous = getattr(self, '_all_clients_view', None)
            seen = previous[1] if previous is not None and previous[0] is ib else frozenset()
            self._all_clients_view = (ib, seen | latest, frozenset(latest))
        except Exception as ex:
            logging.warning('the all-clients open-order answer could not be recorded (%s: %s); the view of '
                            "other clients' orders stays the one there was", type(ex).__name__, ex)

    def _no_request_given_up(self, ib) -> bool:
        """True when every request made on ``ib`` so far has been waited for
        until its answer: ib_async's own counters of that IB object
        (``IB.runtimeState().counters``, totals since the IB was created)
        show none abandoned and none withdrawn. Only then is the answer an
        all-clients read was given certainly that read's.

        Why. ``reqOpenOrders`` (this client's orders; ``execution_snapshot``
        and two more reads make it) and ``reqAllOpenOrders`` share ONE
        request key, and IB's answer names no request. ``single_flight``
        withdraws a request it gives up on, so its answer, when it is only
        late, completes the NEXT request on the key. When that is an
        all-clients read, its "answer" lists this client's orders alone:
        recorded as LATEST, every other client's WORKING order would be
        "ended elsewhere" and an exit would be sent in full beside it.
        Measured on the real ib_async session (review of D37, 2026-12-15):
        client 9's SELL 100 #41 working throughout, an own-orders read given
        up after 0.2 s, its late answer delivered inside the next reconcile's
        all-clients read - a close of 100 and a stop for 100 both went out
        beside the live order.

        The rule is wider than the danger on purpose. A request this process
        gave up on is not remembered per key anywhere the Trader can read
        (``single_flight`` and ``ib_compat.forget_unanswered`` keep no
        record, and ib_async's registry forgets a withdrawn request), so
        ANY request given up on this IB object - a history request that
        timed out included - ends the recording for the life of the
        connection. What was recorded before stays (an order a clean answer
        no longer listed HAD ended). Nothing recorded from then on means the
        behaviour before this view existed: an order of another client that
        ends later keeps counting until the next connection. It can only
        withhold a release, never make one.

        Counters that cannot be read (a stand-in session, an ib_async
        without them), or that are not whole numbers, are "given up".
        """
        try:
            counters = ib.runtimeState().counters
            given_up = (counters.requestsAbandoned, counters.requestsWithdrawn)
        except Exception:
            return False
        if any(type(count) is not int for count in given_up):
            return False
        if given_up == (0, 0):
            return True
        if getattr(self, '_all_clients_answers_not_recorded_on', None) is not ib:
            self._all_clients_answers_not_recorded_on = ib
            logging.warning(
                'all-clients open-order answers are no longer recorded on this IB connection: %d request(s) '
                'were given up on it before their answer came (%d abandoned, %d withdrawn), and a late answer '
                'to one of them can complete a later open-order read. An order of another client that ends '
                'from here on keeps counting against an exit until the next connection.',
                sum(given_up), given_up[0], given_up[1])
        return False

    def ended_elsewhere(self, trade) -> bool:
        """True when ``trade`` is an order this client did NOT place that
        has ended at the broker, as far as this connection can know: a
        complete all-clients open-order answer of the CURRENT IB object
        listed it once, and the latest one does not (owner decision 12:
        "after a fresh re-read of every client's open orders ... so an
        order that has ended stops holding shares").

        False - the order counts, as it always did - for:

          * an order this client placed (its client id and an API order
            id): never judged by absence from an answer. IB reports its
            status to this client itself;
          * an order no all-clients answer of this connection ever listed.
            ib_async files every order of ANY all-clients answer, so an
            order can be in its list that no answer this Trader recorded
            holds; "not in the latest answer" alone would retire it;
          * a view taken on another IB object (before a reconnect), or none;
          * an order without an identity, a client id of this trader that
            cannot be read, and anything that cannot be read at all.

        It can only release: an order stops counting. What it releases on
        is one IB answer.
        """
        try:
            view = getattr(self, '_all_clients_view', None)
            if view is None or view[0] is not self.client.ib:
                return False
            order = trade.order
            client_id, order_id = getattr(order, 'clientId', None), getattr(order, 'orderId', None)
            own = getattr(self, 'trading_runtime_ib_client_id', None)
            if isinstance(own, bool) or not isinstance(own, int) or placed_by(client_id, order_id, own):
                return False
            identity = order_identity(client_id, order_id, getattr(order, 'permId', None))
            return identity is not None and identity in view[1] and identity not in view[2]
        except Exception:
            return False

    def _snapshot_reads_every_client(self) -> bool:
        """Is ``execution_snapshot``'s open-order read to be the all-clients
        form (D37 rule 6)? Yes when both hold:

          * the lifecycle tracker's rows of the pinned account hold an order
            that shows a working status and that this client did not place -
            the only kind of row an all-clients answer can retire. With none
            on record the read is the own-orders read it always was;
          * an all-clients answer of this connection would be recorded
            (``_no_request_given_up``). On a connection on which a request
            has been given up, or whose counters cannot be read, such an
            answer may be another request's and records nothing: it could
            retire no row, so the read stays the one it always was.

        No - the own-orders read - also when this trader's client id is not
        a whole number (no order can then be told apart) and when the rows
        cannot be read at all. Never raises: the snapshot's read must not
        fail for the question of which form to ask.
        """
        try:
            own = getattr(self, 'trading_runtime_ib_client_id', None)
            if isinstance(own, bool) or not isinstance(own, int):
                return False
            if not any(row.get('account') == self.ib_account and row.get('status') in _WORKING_ROW_STATUSES
                       and not placed_by(row.get('clientId'), row.get('orderId'), own)
                       for row in self._tracker_rows()):
                return False
            return self._no_request_given_up(self.client.ib) is True
        except Exception:
            return False

    def _ended_elsewhere_row(self, row: dict) -> bool:
        """Is this tracker row the WORKING row of an order this client did
        not place that has ended at the broker (``ended_elsewhere``)?
        ``execution_snapshot`` does not serve such a row (owner decision 12:
        "so an order that has ended stops holding shares"; D37 rule 6): the
        executor predicts deferrals and keeps short stops from the snapshot,
        and IB never tells this client that the order is gone.

        Only a row that shows a working status and carries no intent
        reference (``clientIntentId`` - as served: a row of the asked
        intent's own journal legs has just been given it). Everything else
        is served as it always was:

          * a finished row, whoever placed it. IB reports a completed order
            with order id 0, this client's own included; by ``placed_by``
            that row is "not ours" and no open-order answer lists it, and
            it is the only evidence of a fill whose reply was lost;
          * a row under an intent reference: evidence for that intent;
          * a row whose identity is ambiguous: it makes the snapshot
            incomplete, and leaving it out would make it complete;
          * an order this client placed, one no complete all-clients answer
            of the current connection ever listed, a view of another
            connection, and anything that cannot be read
            (``ended_elsewhere`` answers False for each).

        Only the bool True of ``ended_elsewhere`` says "ended".
        """
        try:
            if (row.get('status') not in _WORKING_ROW_STATUSES or row.get('clientIntentId')
                    or row.get('identityAmbiguous', False)):
                return False
            order = SimpleNamespace(clientId=row.get('clientId'), orderId=row.get('orderId'),
                                    permId=row.get('permId'))
            return self.ended_elsewhere(SimpleNamespace(order=order)) is True
        except Exception:
            return False

    def _live_submitted_trades(self) -> list:
        """Locally submitted trades that can still be believed.

        A ``Trade`` only receives status updates from the IB session that
        created it. Every reconnect builds a fresh ``IB()`` (nightly, on the
        gateway's auto-restart), after which a trade captured here is frozen
        at whatever status it had — ``PreSubmitted`` for a resting stop —
        forever. ``working_trades`` then kept reporting it as working once the
        real order was gone: an exit's coordinator cancelled the live stop,
        still found the frozen copy reserving the shares, refused the close
        (``UNKNOWN: reduction already filled or reserved``), and every retry
        tried to cancel an object the broker no longer knows. The position was
        left naked and unclosable through MMR until trader_service restarted
        (found by review 2026-11-14, reproduced against the real coordinator).

        So a submitted trade is kept only while it is the very object the
        CURRENT session tracks. When the session's trade list cannot be read
        the entries are kept (unknown is not evidence of staleness); terminal
        ones are always dropped.
        """
        terminal = {'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'}
        kept = [t for t in getattr(self, '_submitted_trades', [])
                if t.orderStatus.status not in terminal]
        try:
            session_trades = self.client.ib.trades()
        except Exception:
            session_trades = None
        if isinstance(session_trades, (list, tuple)):
            live = {id(t) for t in session_trades}
            stale = [t for t in kept if id(t) not in live]
            if stale:
                if not _REPORT_ONLY_READ.get():
                    logging.warning(
                        'dropping %d locally submitted trade(s) the current IB session does not '
                        'track (orders %s) — captured before a reconnect, their status is frozen',
                        len(stale), sorted({getattr(t.order, 'orderId', None) for t in stale},
                                           key=lambda value: (value is None, value)))
                kept = [t for t in kept if id(t) in live]
        if _REPORT_ONLY_READ.get():
            # The pulse's count of blocking reservations: the same answer, and
            # the list stays as the order path left it (it drops what it
            # drops, and says so, at its own next read).
            return kept
        self._submitted_trades = kept
        return kept

    def working_trades(self, contract: Contract) -> list:
        """Broker-known working orders plus locally submitted orders awaiting updates.

        Raises ``WorkingOrdersUnreadableError`` when the broker set cannot be
        read. It used to swallow that and continue with the locally submitted
        list alone, i.e. report the broker's working orders as EMPTY — the one
        answer that lets a second executable close be sent against the same
        shares and lets the concentration check under-count. Callers treat the
        raise as unevaluable: opens refuse, reductions defer.
        """
        candidates = list(self._live_submitted_trades())
        try:
            open_trades = self.client.ib.openTrades()
            candidates.extend(open_trades)
        except Exception as ex:
            raise WorkingOrdersUnreadableError(
                f'UNKNOWN: working orders unreadable: {type(ex).__name__}: {ex}') from ex
        unique = {}
        for trade in candidates:
            order = trade.order
            if (getattr(trade.contract, 'conId', None) != contract.conId
                    or getattr(order, 'account', '') != self.ib_account
                    or trade.orderStatus.status in {'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'}):
                continue
            key = (getattr(order, 'clientId', 0), order.orderId)
            unique[key] = trade
        return list(unique.values())

    def _signed_position(self, conid: int) -> Optional[float]:
        """Live broker position (signed) for ``conid`` in the pinned account.

        Returns 0.0 for a conId we hold no position in, and None when the
        position read itself failed — callers must treat None as "unknown",
        which the exit-class predicate maps to "not an exit" (fail-closed:
        an order we can't prove reduces exposure gets gated like an open).
        """
        try:
            positions = self.get_positions()
        except Exception as ex:
            logging.warning('could not read broker positions for exit-class check: %s', ex)
            _POSITION_AS_READ.set((conid, None))
            _ROW_WITHOUT_SIZE.set(None)
            return None
        total = 0.0
        without_size = False
        for p in positions or []:
            c = getattr(p, 'contract', None)
            # get_positions owns account filtering at the broker/cache boundary.
            if c is not None and int(getattr(c, 'conId', 0) or 0) == conid:
                without_size = without_size or getattr(p, 'position', 0.0) is None
                total += float(getattr(p, 'position', 0.0) or 0.0)
        if conid in self._pairs():
            total = self._held_of_a_pair(conid, total)
        # What this read said, for a caller that asks in the same synchronous
        # stretch (_position_was_read_for). A note and nothing else.
        _POSITION_AS_READ.set((conid, total))
        # ... and whether a row of the instrument stated NO size - counted 0.0
        # above, as always. A second note of the same read, for the look an
        # order is given before the order lock (_position_picture_behind).
        _ROW_WITHOUT_SIZE.set(conid if without_size else None)
        return total

    # ── a currency pair is held as this service's own fills say (trader/trading/pair_holding.py): IBKR's list of positions leaves
    # out the first trade in it. Everything else is held as IBKR says.

    def _pairs(self) -> set:
        """The conIds that are known to be currency pairs: an order named one, or IBKR's list has one."""
        return self.__dict__.setdefault('_pairs_seen', set())

    def _note_a_pair(self, contract: Any) -> None:
        if str(getattr(contract, 'secType', '') or '').upper() == 'CASH' and (conid := _conid_or_none(contract)):
            self._pairs().add(conid)

    def _held_of_a_pair(self, conid: int, told: float) -> float:
        """What is held of the pair, where IBKR's list says ``told``. Never raises: what cannot be told is IBKR's word."""
        try:
            return pair_holding.held(told, self._own_orders_of(conid))
        except Exception as ex:
            logging.warning("what is held of the currency pair conId %s could not be told from this service's own orders (%s); IBKR's list is "
                            'taken, which leaves out the first trade in it', conid, _named(ex))
            return told

    def _pairs_as_filled(self, positions: List[Position]) -> List[Position]:
        """IBKR's rows, those of currency pairs with the size that is held; one of which nothing is held is left out."""
        said = []
        for row in positions:
            if str(getattr(row.contract, 'secType', '') or '').upper() == 'CASH' and row.position is not None:
                self._note_a_pair(row.contract)
                told = float(row.position)
                size = self._held_of_a_pair(int(row.contract.conId or 0), told)
                if size == 0.0:
                    continue
                row = row if size == told else replace(row, position=size)
            said.append(row)
        return said

    def _opening_position(self, conid: int) -> Optional[float]:
        """The signed position an OPENING order on ``conid`` is valued
        against, in the pinned account - or None: unknown.

        The read and the row filter are ``_signed_position``'s; the answer
        differs from it in ONE state. A row of the instrument that states no
        size is 0.0 to the exit classifier (no order becomes an exit by it)
        and unknown here: the pure, contracted ``gate_valuation.
        opening_position`` answers None when any of the instrument's rows has
        no size, and their sum - the classifier's own arithmetic - otherwise.
        None also when the read itself fails, as there.

        Such a row is what MMR's cache keeps when the last position message
        for the instrument carried no size; ``get_positions`` serves the
        cache before a connection's first positions sync and when the live
        read raises. Until 2026-12 an add to that holding was then judged
        for concentration on the add alone (BUG-155; owner decision 72: "a
        row with no size is unknown for opens").

        ONLY ``aggregate_position_value`` takes this answer (with a second
        one from the same read: ``_opening_position_read``), for an order -
        or the half of one - the server has already classified as opening
        exposure. ``order_reduces_exposure``, ``split_for_order`` and
        reduction coordination keep ``_signed_position``: answering None
        there would raise the coordinator's UNKNOWN for an order already
        classified as an exit, and the decision is for the opening side only.
        """
        return self._opening_position_read(conid)[0]

    def _opening_position_read(self, conid: int) -> Tuple[Optional[float], Optional[float]]:
        """One position read, two answers for ``aggregate_position_value``:
        ``(the position an opening is valued against, the same rows as the
        exit classifier adds them)``.

        The first is ``_opening_position``'s answer: None when a row of the
        instrument states no size, or when the read fails.

        The second is None ONLY when the read fails. It is what
        ``_signed_position`` makes of the rows this read returned - a
        size-less row counted as 0.0 - and it decides one thing: whether the
        working-order book is read. That figure decided it before the opening
        side had a reader of its own, and a book that could not be read
        beside a size-less row refused the order. Decided on the first
        answer, the book is not read there, and an order whose concentration
        is not looked at - a currency pair - is SENT where it was refused
        (measured on both order paths: size-less row, ``openTrades`` raising,
        BUY 20,000 EUR.USD at market). Where every row states a size the two
        answers are one number.

        One read for both, never two: a second read can disagree with the
        first, and a failed read must stay exactly the state it was (no
        book read, NaN).
        """
        try:
            positions = self.get_positions()
        except Exception as ex:
            logging.warning('could not read broker positions to value an opening order: %s', ex)
            return None, None
        sizes: list = []
        for p in positions or []:
            c = getattr(p, 'contract', None)
            # get_positions owns account filtering at the broker/cache boundary.
            if c is not None and int(getattr(c, 'conId', 0) or 0) == conid:
                sizes.append(getattr(p, 'position', 0.0))
        held = opening_position(sizes)
        if held is not None:
            return held, held
        as_classified = 0.0
        for size in sizes:
            as_classified += float(size or 0.0)        # _signed_position's own line
        return None, as_classified

    # What the exit classifier's last READ said of the order it was asked
    # about: True only when the read answered a finite position that the
    # order does not reduce - an order the server has READ as opening. Written
    # by order_reduces_exposure and taken, in the same synchronous stretch, by
    # the two placements that classify an order and may state the class of
    # the gate's refusal after their waits (_place_expressive_order,
    # TradeExecutioner.place_order). The classifier clears it before it
    # reads, and each of the two clears it before it asks, so that a
    # classification that made no read - or that this method did not make -
    # leaves "not read". A record of the classifier's own read and nothing
    # else: no order is refused, sent or classified by it, and no read of the
    # position is made for it.
    _classified_as_opening: bool = False

    def order_reduces_exposure(self, contract: Contract, action: str, quantity: float) -> bool:
        """The single server-side EXIT-CLASS predicate: True iff placing
        ``action quantity`` on ``contract`` reduces the live broker position
        for its conId — a SELL against ANY net-long position, or a BUY against
        ANY net-short. It is direction-aware, not size-clamped: you cannot
        INCREASE a long by selling, so an oversized SELL of a held long (a
        flip) is still exit-class and must never be refused as an open —
        refusing an exit is worse than any limit. Callers that must not
        OVERSELL (protective orders) clamp qty separately.

        Only a SELL with no long (opening a short) or a BUY with no short is a
        true open. No matching position or an unreadable portfolio returns
        False (gated like an open, fail-closed). A symbol never substitutes for
        an exact conId: stocks, options and futures can share the same ticker.

        A number that cannot be HELD is unreadable too: ``int()`` of an
        infinite conId and ``float()`` of a whole number too large for a
        double (10**400) raise OverflowError, not ValueError. Either is
        "not an exit", like text (BUG-249: the predicate raised instead).
        """
        # Until the read below has answered, nothing was read as opening.
        self._classified_as_opening = False
        self._note_a_pair(contract)
        try:
            conid = int(getattr(contract, 'conId', 0) or 0)
            qty = float(quantity or 0.0)
        except (TypeError, ValueError, OverflowError):
            return False
        if qty <= 0 or not math.isfinite(qty):
            return False
        act = str(action).strip().upper()
        if act not in ('BUY', 'SELL'):
            return False
        held = self._signed_position(conid) if conid > 0 else None
        if held is None:
            return False
        # The DECISION itself lives in the pure, deal-contracted, mutation- and
        # CrossHair-checked kernel (trader.trading.exit_class). This method's
        # remaining job is resolving `held` from the live portfolio; the
        # direction rule is verified there, where the toolchain can see it.
        reduces = reduces_exposure(act, held, qty)
        # What this read said, for the placement that asked (see
        # _classified_as_opening): a size that is not a number is not a read.
        self._classified_as_opening = not reduces and math.isfinite(held)
        return reduces

    def _read_as_opening(self, contract: Contract, action: str, quantity: float) -> bool:
        """True only when the server has READ the position and the read says
        that ``action quantity`` on ``contract`` reduces nothing.

        ``order_reduces_exposure`` answers False both for an order that opens
        and for one whose position could not be read (fail-closed: gated like
        an open). The second may be a physical close. This is the question
        for the one place that must tell them apart: whether a refusal made
        in the opening-only branch may state its CLASS (final for its request
        id, BUG-180). A close whose position read failed is refused there in
        words, and for words that hold a marker - a contract called UNKNOWN
        or DEFERRED - its request has always been filed "may be asked again"
        and went out under the same id once the position was readable. With
        the class stated for it, it was filed final and its refusal replayed
        for ever (review of fix unit C13). So: no read, no class - the words
        are read as they always were.

        Not a read: a position read that fails, a size that is not a number
        (NaN, an infinity), a conId, an action or a quantity that cannot be
        judged - and a row of the instrument that states NO size. The exit
        classifier counts such a row as 0.0 (no order becomes an exit by
        it), so a close of that holding is in this branch too; to an opening
        the position is unknown, "what a position read that FAILS already
        gives" (owner decision 72), and it is the row the cache serves
        before a connection's first positions sync. Read as "nothing held",
        its after-hours refusal was stated final where the tree before the
        unit sent the close under the same id once the row stated its size
        (second review of fix unit C13).

        A second read of the position, made by the caller in the same
        synchronous stretch as its classification; it decides nothing about
        whether the order is refused or sent. ONE read, and the rows are
        gone through here: the read, the row filter and the sum are
        ``_signed_position``'s, line for line, and a row with no size ends
        it. The opening side's own reader (``_opening_position``) gives the
        same answer and is not called: it stays the concentration check's
        alone (tests/test_opening_position_order_paths.py holds that).
        """
        try:
            conid = int(getattr(contract, 'conId', 0) or 0)
            qty = float(quantity or 0.0)
        except (TypeError, ValueError, OverflowError):
            return False
        act = str(action).strip().upper()
        if conid <= 0 or act not in ('BUY', 'SELL') or not math.isfinite(qty) or qty <= 0:
            return False
        try:
            positions = self.get_positions()
        except Exception as ex:
            logging.warning('could not read broker positions for exit-class check: %s', ex)
            return False
        held = 0.0
        for p in positions or []:
            c = getattr(p, 'contract', None)
            # get_positions owns account filtering at the broker/cache boundary.
            if c is not None and int(getattr(c, 'conId', 0) or 0) == conid:
                size = getattr(p, 'position', 0.0)
                if size is None:
                    return False                    # a row with no size: not a read
                held += float(size or 0.0)
        if not math.isfinite(held):
            return False
        return not reduces_exposure(act, held, qty)

    def split_for_order(
        self, contract: Contract, action: str, quantity: float
    ) -> SplitPlan:
        """Divide ``action quantity`` on ``contract`` into the half that
        REDUCES the live broker position and the half that OPENS new exposure.

        This is the ONE place the system answers that question. The proposal
        gate, the approver notional tier and both order paths all call it, so
        they cannot drift apart and re-open the flip residual from opposite
        sides. That is not hypothetical: the residual survived its own fix
        once, because the RPC-layer proposal gate asked a DIFFERENT question
        (the unsplit exit-class boolean) and exempted the whole order before
        the splitter downstream ever saw it. Found live 2026-07-27.

        Position resolution mirrors ``order_reduces_exposure`` exactly: the
        exact conId in the pinned broker account.

        FAIL-CLOSED — the WHOLE quantity is opening, so it faces every gate —
        when the position is unreadable, when the conId is blank, or when the
        action is not BUY/SELL. The arithmetic itself
        lives in the pure, contracted, mutation- and CrossHair-checked kernel
        (``trader.trading.order_split``); this method only resolves ``held``.

        A number that cannot be held (an infinite conId, a quantity too large
        for a double: OverflowError) is unreadable like any other: a conId
        makes the whole quantity an opening, a quantity makes the plan empty
        (BUG-249: the splitter raised instead).
        """
        self._note_a_pair(contract)
        try:
            conid = int(getattr(contract, 'conId', 0) or 0)
            qty = float(quantity or 0.0)
        except (TypeError, ValueError, OverflowError):
            try:
                return SplitPlan(0.0, abs(float(quantity or 0.0)))
            except (TypeError, ValueError, OverflowError):
                return SplitPlan(0.0, 0.0)
        if qty <= 0 or not math.isfinite(qty):
            return SplitPlan(0.0, 0.0)
        act = str(action).strip().upper()
        if act not in ('BUY', 'SELL'):
            return SplitPlan(0.0, qty)  # fail-closed: unknown action → opening
        held = self._signed_position(conid) if conid > 0 else None
        if held is None:
            return SplitPlan(0.0, qty)  # fail-closed: unreadable → opening
        try:
            return split_order(act, held, qty)
        except deal.ContractError as ex:
            # The split's own contract failed. It is SAID here, where it is
            # raised, and handed on as it is (a bare re-raise: the same
            # exception, to the same caller). The order request reports what
            # raises into it (_run_order_intent), but with
            # require_proposal_approval on the RPC handlers ask this resolver
            # BEFORE the order request begins - the direct path catches the
            # failure and answers its front-door refusal, the approve path
            # lets it out of the handler - and neither was reported. A report
            # and nothing else (_note_failed_self_check never raises, and says
            # one failed contract once however often it is met again); a
            # caller that is not a whole Trader is not asked.
            #
            # Not said for the look an order is given BEFORE the order lock
            # (_split_at_the_look): the order request that follows asks this
            # resolver again, under the lock and with its intent, and that
            # failure is the one said and counted. Said at the look as well,
            # one failed split was two lines and a count of two for one order.
            said = getattr(self, '_note_failed_self_check', None)
            if callable(said) and not _LOOK_BEFORE_THE_LOCK.get():
                said(ex, 'the split resolver')
            raise

    def _opening_exposure_quantity(
        self, contract: Contract, action: str, quantity: float
    ) -> float:
        """The portion of ``action quantity`` that opens NET-NEW exposure —
        the only quantity the approver notional tier gates.

        Thin accessor over ``split_for_order`` so the tier and the splitter
        can never disagree about how much of an order is new exposure.
        """
        return self.split_for_order(contract, action, quantity).open_qty

    async def _quote_for_order(self, contract: Contract) -> Any:
        """The quote an order on ``contract`` is sized or valued from: the ONE
        reader of market data on the placement path (the owner's decision 16a
        of 2026-12-13).

        * A quote was read for this instrument before the order took the
          account order lock and is at most ``PRELOCK_QUOTE_MAX_AGE_S`` old:
          that quote, or the stream's where it has told a later one
          (``_take_the_newer_streamed_price``). Nothing is requested.
        * That read failed, or its quote is older than the bound: there is no
          quote for this order - ``NoQuoteHandedOn``. It is NOT read again
          here: a wait for market data under the lock is what the read before
          it exists to remove, and every caller treats the exception as it
          treats a snapshot that failed (an opening part is not evaluable and
          is refused; a reducing part reads no quote at all).
        * Nothing was handed on - the opening part arose under the lock, after
          the look that was taken before it (the position moved while the
          order queued); or it is the opening part of an order through zero
          on the expressive path, whose reducing part was placed first and
          was not held back for a quote; or the caller came past no such
          look: the adapter is asked HERE, as every order's quote was until
          2026-12, and its wait (bounded inside the adapter only) is spent
          under the lock.
        """
        handed = _handed_on_for(contract)
        if handed is None:
            with asked_for(ORDER):
                return await self.client.get_snapshot(contract)
        if handed.tick is None:
            raise NoQuoteHandedOn(str(handed.error) if handed.error is not None else 'no quote was read')
        if handed.too_old():
            raise NoQuoteHandedOn(
                f'the quote read for this order before it took the account order lock is '
                f'{handed.age():.0f}s old (at most {PRELOCK_QUOTE_MAX_AGE_S:.0f}s is used) and is not '
                'read again under the lock')
        return handed.tick

    #: How long an order that needs it waits for IB to say in what unit an instrument is quoted.
    PRICE_UNIT_WAIT_S = 2.0

    async def _learn_the_price_unit(self, contract: Contract) -> None:
        """Ask IB in what unit the instrument is quoted, where that is in
        question and it has not been told (``price_unit_registry.not_known``:
        a future, a share in GBP, ZAR or ILS), and keep the answer. Asked
        once per instrument and process.

        For an order that opens, and for one sized from an amount: its value
        and its size depend on it. An exit that states its quantity never
        comes here. No answer within ``PRICE_UNIT_WAIT_S`` is a WARNING and
        no failure: the order is then valued as if the price were in whole
        currency, which is too high, never too low."""
        if not price_unit_registry.not_known(contract):
            return
        try:
            with asked_for(ORDER):
                await contract_details_within(self.client.ib, Contract(conId=contract.conId), self.PRICE_UNIT_WAIT_S)
            if not price_unit_registry.not_known(contract):
                return
            why = 'its answer does not say it'
        except Exception as ex:
            why = f'{type(ex).__name__}: {ex}'
        logging.warning(
            'IB was asked in what unit %s (conId %s) is quoted, and %s. Read as whole %s: if it is quoted in '
            'hundredths, its orders are valued 100 times too high and an amount buys 100 times too few',
            getattr(contract, 'symbol', '?'), contract.conId, why, getattr(contract, 'currency', '') or 'currency')

    def _only_opens_at_the_look(self, contract: Contract, action: Any, quantity: Any, force_open: bool) -> bool:
        """Does this order open, and reduce nothing - by the look taken before
        the lock? One that cannot be looked at is taken for one that reduces."""
        if force_open:
            return True
        try:
            plan = _split_at_the_look(self, contract, str(action).strip().upper(), quantity)
            return plan.open_qty > 0 and plan.reduce_qty <= 0
        except Exception:
            return False

    @asynccontextmanager
    async def _quote_read_before_the_lock(self, contract: Contract, wanted: bool):
        """Read the quote of the order that is about to be placed, BEFORE it
        takes the account order lock, and hand it on to the placement (see
        ``_quote_for_order``). Entered first in the ``async with`` that takes
        the lock, so the adapter's wait - up to 17 s when market data is dark
        - delays this order and no other order of the account.

        ``wanted`` is the caller's look at the order: False for an order no
        part of which uses a quote, and then nothing is requested at all.

        The read is made by the OUTERMOST call only. A call made while this
        task already holds the lock is one half of a position-crossing order:
        it inherits what was handed on, if anything was, and makes no read
        HERE. So does any call made where a quote of this instrument has
        already been handed on.

        A read that fails is remembered as "no quote" and is not raised: the
        order may turn out, under the lock, to need none.
        """
        conid = _conid_or_none(contract)
        nested = getattr(self, '_order_lock_owner', None) is asyncio.current_task()
        if not wanted or nested or conid is None or _handed_on_for(contract) is not None:
            yield
            return
        tick: Any = None
        error: Optional[BaseException] = None
        # Beside the quote, not after it: what unit the quote is in.
        unit = (asyncio.ensure_future(self._learn_the_price_unit(contract))
                if price_unit_registry.not_known(contract) else None)
        try:
            with asked_for(ORDER):              # it does not stand behind the quotes of a scan
                tick = await self.client.get_snapshot(contract)
        except Exception as ex:
            error = ex
        if unit is not None:
            await unit
        if tick is None and error is None:
            error = LookupError('market data answered with no quote')
        streamed = any(self._has_price(self._stream_of(contract), side) for side in ('bid', 'ask', 'last', 'close'))
        token = _QUOTE_HANDED_ON.set(_QuoteHandedOn(conid, tick, error, time.monotonic(), streamed, _what_ib_has_told(tick)))
        try:
            yield
        finally:
            _QUOTE_HANDED_ON.reset(token)

    def _stream_of(self, contract: Contract) -> Any:
        """The Ticker of the instrument's stream; None when it has none, or when that cannot be told, or when the
        connection was set to frozen prices: those come as live ones do."""
        try:
            return self.client.stream_of(contract) if self.market_data in (1, 3) else None
        except Exception:                   # noqa: BLE001 - see the docstring
            return None

    @staticmethod
    def _has_price(tick: Any, side: str) -> bool:
        try:
            return 0 < num(getattr(tick, side, None), 0.0) < math.inf
        except Exception:                   # noqa: BLE001 - what is no number is no price
            return False

    def _take_the_newer_streamed_price(self, contract: Contract) -> None:
        """The first thing an order does once it has the account order lock: where the instrument
        has a stream that had told nothing when the quote before the lock was read, and has told every price
        since which the quote has, and is a quote an opening may be valued on, the order is sized and
        valued from the stream (the owner, 2026-12-24: the newer price). All that such a stream has
        told is newer. Of one that was there before that cannot be said - the time of a Ticker is
        that of its last packet, a volume alone - and it need not: a quote that is read beside a
        stream IS the stream's Ticker, and is as new as that is.

        Nothing is asked and nothing is waited for. How long the order's own quote may have been in
        the queue is judged as before (``PRELOCK_QUOTE_MAX_AGE_S``, from the read that was made for
        it): an opening that waited longer is refused, whatever the stream says. A read that failed
        stays one. Whatever cannot be told leaves the order the quote that it has, and so does
        anything that IB has said for that one since it was read, also after this (``_StreamedQuote``)."""
        handed = _handed_on_for(contract)
        if handed is None or handed.tick is None or _what_ib_has_told(handed.tick) != handed.as_read:
            return
        stream = None if handed.streamed else self._stream_of(contract)
        if stream is None:
            return
        try:
            if stream is handed.tick or self._opening_quote_gap(stream) is not None:
                return
            told, read = quote_facts(stream), quote_facts(handed.tick)
            if told.received_at is None or read.received_at is None or told.received_at <= read.received_at:
                return
            if read.halted is not None and read.halted > 0:
                return                          # it is not known which of the two is the later word of that
            has = [side for side in ('bid', 'ask', 'last', 'close') if self._has_price(handed.tick, side)]
            if has not in ([], ['close']) and all(self._has_price(stream, side) for side in has):       # an opening can be valued at the close alone
                # The read before the lock takes it back when the order is over.
                _QUOTE_HANDED_ON.set(replace(handed, tick=_StreamedQuote(handed.tick, handed.as_read, stream)))
        except Exception as ex:             # noqa: BLE001 - see the docstring
            logging.debug('no newer streamed price for %s: %s', getattr(contract, 'symbol', '?'), ex)

    def _direct_order_uses_a_quote(
        self, contract: Contract, action: Any, quantity: Any, allow_open: bool,
    ) -> bool:
        """The look a DIRECT order is given before the lock: does any part of
        it use a quote?

        * An order that states no quantity is sized from an amount (or states
          neither and is refused under the lock): it does, whatever it turns
          out to be - the order builder's own test, ``not quantity``.
        * An order that states its quantity and carries no authority to open
          can only reduce: it does not, whatever the position is (every
          ``mmr close``).
        * Any other order does when it has an opening part by the split the
          server makes again under the lock.

        A look that cannot be taken answers False: nothing is read before the
        lock, and an opening part found under it reads its quote there, as
        every order did until 2026-12.
        """
        if not quantity:
            return True
        if not allow_open:
            return False
        try:
            return _split_at_the_look(self, contract, str(action), quantity).open_qty > 0
        except Exception as ex:
            logging.warning('could not look at %s %s %s before the order lock (%s: %s); its quote, if it '
                            'needs one, is read under the lock',
                            action, quantity, getattr(contract, 'symbol', '?'), type(ex).__name__, ex)
            return False

    def _expressive_order_uses_a_quote(
        self, contract: Contract, action: Any, quantity: Any, execution_spec: Any,
        force_open: bool, allow_open: bool,
    ) -> bool:
        """The look an EXPRESSIVE order is given before the lock: does its
        opening part ask for a quote?

        Only an order that is an opening as a WHOLE (the split the server
        makes again under the lock) and may be opened, and of those only the
        ones that ask today: an order valued off the live price (a MARKET
        order, a SELL that opens a short - ``opening_needs_live_price``) and
        any opening while the approver tier is on. A BUY limit that opens asks
        for none, before the lock or under it. An order that is refused under
        the lock before any quote is read (an action that is not one, a
        specification that is not one, legs no opening on this side may
        carry) asks for none either, and the position is not read for it
        here; nor does a look that cannot be taken - an opening part found
        under the lock reads its quote there.

        An order THROUGH ZERO asks for none before the lock either: it has a
        reducing part, and on this path that part goes to the broker the
        moment the order has the lock, before anything is read for the
        opening part (``_place_flip_split``). A read made before the lock for
        the opening part would hold the reducing part back for as long as
        market data takes - 4.1 s on a stream with a last trade and no book,
        15 s on a silent one, measured - and a reduction waits for no quote.
        So nothing is handed on for such an order, and its opening part, when
        its turn comes after the reduction has been placed, reads its quote
        under the lock, as every opening did until 2026-12.

        An order that carries no authority to open (``allow_open`` False: the
        emergency close, an executor's close) asks for none whatever its
        size: no part of it is opened, so no part of it is valued.
        """
        try:
            act = str(action).strip().upper()
            if act not in ('BUY', 'SELL') or not allow_open:
                return False
            from trader.trading.proposal import ExecutionSpec
            spec = ExecutionSpec.from_dict(execution_spec)
            # What the server refuses an OPENING for before it reads any quote
            # (the specification itself; its legs for an entry on this side:
            # the wrong side of the entry, IBKR's "no value" number). Asked
            # before the position is read, because the answer is the same
            # whatever the position is: an opening part of such an order is
            # refused, a reducing part is valued from nothing.
            if spec.validate(action=act):
                return False
            if not force_open:
                plan = _split_at_the_look(self, contract, act, quantity)
                if plan.open_qty <= 0 or plan.reduce_qty > 0:
                    return False
            if opening_needs_live_price(act, spec.order_type, spec.limit_price):
                return True
            threshold = usable_threshold(getattr(self, 'approver_required_above_usd', 0.0))
            return threshold is not None and threshold > 0
        except Exception:
            return False

    # ------------------------------------------------------------------
    # The position picture an order is judged on (the owner's answer A of 2026-12-16: "Wait 2 s, then as today";
    # the bound is 3 s since his decision of 2026-12-19, below). See _PICTURE_WAIT_ENDS.
    # ------------------------------------------------------------------

    #: How long an order waits - before the account order lock, in total, for every reason together - for the
    #: broker's position picture. 3 s: on paper (2026-12-19) a first fill in a new name was reported 0.9 to 1.95 s late.
    POSITION_PICTURE_WAIT_S = 3.0
    #: Inside a wait: the picture is looked at again at least this often (the
    #: event loop's clock), also when nothing woke the wait.
    POSITION_PICTURE_POLL_S = 0.1

    _PICTURE_WAITED_FOR = {
        'fill': "the broker's position report after a fill of this service's own order",
        'row': 'a size for the position row of the instrument',
        'unread': "this connection's first read of the account's positions",
    }

    def _own_order_reported(self, trade: Any, fill: Any = None) -> None:
        """The broker said something about an order (orderStatusEvent:
        ``trade``; execDetailsEvent: ``trade, fill``). When it says that MORE
        of one of THIS client's own orders in the pinned account has traded
        than this process knew of (``_own_orders_known``), a fill was seen
        NOW: its signed quantity (BUY +, SELL -) is added to what the size
        the broker reports for the instrument has to reflect
        (``position_picture.after_own_fill``).

        Counted once, whatever tells it: the figure is the order's
        CUMULATIVE filled quantity - the larger of the status's and the
        execution's - against the one this process knows, so a fill told by
        its execution and again by its status, a status that repeats and a
        figure that goes backwards add nothing; partial fills add what each
        brought; several own orders on one instrument add up. A quantity or
        a side that cannot be read adds nothing and changes nothing known.

        Registered beside the lifecycle tracker's handlers, on the same two
        events, and separate from them: the tracker journals what the broker
        said; this is one small record per instrument, in memory, read
        before an order takes the order lock (``_report_behind_until``). It
        runs the kernel's PLAIN forms, inside its own guard: this is no
        order, and nothing here may cost the tracker its event or raise into
        ib_async. An order that is not this client's (another client id, no
        API order id), another account's, or a message that reports no new
        shares (an acknowledgement, a repeated status, a replay of what was
        seen, the first word of an order - its history) counts nothing.
        Never raises."""
        try:
            order = trade.order
            if not self._is_own_order(order):
                return
            conid = _conid_or_none(getattr(trade, 'contract', None))
            if not conid:
                return
            filled = reported(getattr(getattr(trade, 'orderStatus', None), 'filled', None))
            execution = getattr(fill, 'execution', None)
            if execution is not None:
                cumulative = num(getattr(execution, 'cumQty', None), 0.0)
                filled = cumulative if not math.isfinite(filled) else max(filled, cumulative)
            if not position_picture.readable(filled) or filled < 0:
                return
            seen = self._own_orders_known()
            known = seen.get(order.orderId)
            if known is None:
                # The first word this process hears of an own order it neither
                # sent (_own_order_sent) nor found listed (_own_orders_listed):
                # what it says has filled is HISTORY, not a fill seen now.
                seen[order.orderId] = filled
                return
            if filled <= known:
                return
            side = {'BUY': 1.0, 'SELL': -1.0}.get(str(getattr(order, 'action', '')).upper())
            if side is None:
                return                  # which way it moved the position cannot be told
            seen[order.orderId] = filled
            now = self._picture_clock()
            pictures = self._position_pictures()
            picture = position_picture.after_own_fill(
                self._picture_of(conid), side * (filled - known), now,
                self.POSITION_PICTURE_WAIT_S, position_picture.LOOK_BACK_S)
            pictures[conid] = picture
            # An order that waits for this instrument looks again - and once
            # more when the bound after this fill is up: its wait ends exactly
            # then, not at its next look, and the orders that wait go on in
            # the order they were asked (one wake for the whole line). The
            # timer is set at EVERY counted fill, also one that left the
            # report in step: a position message inside this fill's bound can
            # still put the report behind (the report of an earlier fill
            # alone), and that wait ends at the bound after THIS fill.
            self._position_picture_changed()
            if picture.fill_at == now:
                self._wake_the_line_at(now + self.POSITION_PICTURE_WAIT_S)
        except Exception as ex:     # noqa: BLE001 - a note must never cost the tracker its event
            logging.warning('a fill of an own order could not be counted (%s); the order that follows it is '
                            'judged on the position picture there is, as before', _named(ex))

    def _picture_clock(self) -> float:
        """The clock the position picture is reckoned on: the running event
        loop's (the clock the wait itself runs on), else the monotonic clock
        - which is what the loop's clock is."""
        try:
            return asyncio.get_running_loop().time()
        except RuntimeError:
            return time.monotonic()

    def _wake_the_line_at(self, instant: float) -> None:
        """Wake the orders that wait for the position picture at ``instant``
        of the running loop's clock (the bound after an own fill is up). One
        timer for the whole line; with no loop running - a fill counted off
        the loop - each wait looks again by itself (POSITION_PICTURE_POLL_S)."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        def due() -> None:
            if loop.time() < instant:       # a timer may fire a tick of the clock early
                loop.call_at(instant, due)
            else:
                self._position_picture_changed()

        loop.call_at(instant, due)

    def _position_pictures(self) -> Dict[int, position_picture.Picture]:
        """conId -> what is known of the instrument's position report ON THE
        IB OBJECT IN FORCE (``position_picture.Picture``). A new IB object
        starts clean: nothing told, nothing owed, its positions not read."""
        ib = self.client.ib
        if self.__dict__.get('_position_pictures_ib') is not ib:
            self.__dict__['_position_pictures_ib'] = ib
            self.__dict__['_position_pictures_held'] = {}
            self.__dict__['_positions_read_noted'] = False
        return self.__dict__['_position_pictures_held']

    def _picture_of(self, conid: int) -> position_picture.Picture:
        """The picture of one instrument: what the connection in force has
        been told of it; flat for an instrument its completed positions read
        did not list and no message has named since; unknown - nothing is
        expected - before that read."""
        known = self._position_pictures().get(conid)
        if known is not None:
            return known
        return position_picture.FLAT if self.__dict__.get('_positions_read_noted') else position_picture.UNKNOWN

    def _is_own_order(self, order: Any) -> bool:
        """An order of THIS client (its client id, an API order id) in the
        pinned account - the orders whose fills ``_own_order_reported``
        counts. Attribute reads; raises what they raise."""
        return (getattr(order, 'account', '') == getattr(self, 'ib_account', None)
                and placed_by(getattr(order, 'clientId', None), getattr(order, 'orderId', None),
                              getattr(self, 'trading_runtime_ib_client_id', None)))

    def _own_orders_known(self) -> Dict[Any, float]:
        """Order id -> the filled quantity this process KNOWS of an own order,
        ON THE IB OBJECT IN FORCE. A new IB object (every reconnect builds
        one) starts with nothing known: what it lists, and the first report
        it delivers of an order, is that order's history on it - a fill that
        happened while the socket was down included, which the new
        connection's own positions read reflects. The baseline of an order
        is taken in three places and nowhere else: ``_own_order_sent`` (an
        order this process sends: nothing filled), ``_own_orders_listed``
        (what the connection lists at set-up) and the first report of any
        other own order (``_own_order_reported``)."""
        ib = self.client.ib
        if self.__dict__.get('_own_filled_seen_ib') is not ib:
            self.__dict__['_own_filled_seen_ib'] = ib
            self.__dict__['_own_filled_seen'] = {}
        return self.__dict__['_own_filled_seen']

    def _own_order_sent(self, trade: Any, *_: Any) -> None:
        """This process has just handed a NEW order to the broker
        (ib_async's newOrderEvent, emitted by ``placeOrder``): nothing of it
        has filled, whatever the first word about it says. Without this the
        first report of a market order that fills at once - its execution,
        or a status that already reads Filled - would be taken for history
        (``_own_order_reported``). One dictionary entry; never raises."""
        try:
            order = trade.order
            if self._is_own_order(order):
                self._own_orders_known().setdefault(order.orderId, 0.0)
        except Exception as ex:     # noqa: BLE001 - a note must never cost the book its event
            logging.warning('an own order that was sent could not be noted (%s); a fill its first report '
                            'carries is not waited for', _named(ex))

    def _own_orders_listed(self) -> None:
        """What the connection in force ALREADY lists of this client's own
        orders is what this process knows of them: for each, the quantity the
        list says has filled (never less than a figure this process has seen
        itself). Asked once per set-up, where the handlers are registered. An
        order that had partly filled before this process started - or while
        the socket was down - is then history: its next status, the
        confirmation of its cancel included, reports nothing new and no order
        waits for a position report that is not coming. A working stop of an
        earlier process is listed with nothing filled, so its fill, when it
        comes, IS a fill seen now.

        "What the list says has filled" is the LARGEST figure the connection
        holds of the order (``_filled_as_listed``): its status's, the
        cumulative quantity of the executions the connection holds for it,
        and the order row's own. An order can be listed without a status
        figure - an open-order row whose status row has not come, a
        completed-order row - and read by its status alone it was "nothing
        filled": what it had filled before the start was then counted as a
        fill seen now at its next status (found in review). A read of
        ib_async's own list (local, no request); never raises."""
        try:
            rows = self.client.ib.trades()
            if not isinstance(rows, (list, tuple)):
                return
            seen = self._own_orders_known()
            for trade in rows:
                order = getattr(trade, 'order', None)
                if order is None or not self._is_own_order(order):
                    continue
                filled = self._filled_as_listed(trade)
                if filled is not None:
                    seen[order.orderId] = max(seen.get(order.orderId, 0.0), filled)
        except Exception as ex:     # noqa: BLE001 - see _own_order_sent
            logging.warning('the orders this connection lists could not be noted (%s); the first report of '
                            'each is taken for history, not for a fill', _named(ex))

    @staticmethod
    def _filled_as_listed(trade: Any) -> Optional[float]:
        """The quantity an order the connection lists has filled: the largest
        of what its status states, the cumulative quantity of each execution
        the connection holds for it (ib_async attaches the executions its
        start-up loaded to the order) and the figure of the order row itself
        (a completed order states it there and has no status figure). A
        figure that is absent says nothing, and with none stated nothing has
        filled: 0.0. None - the order is left to its first report, which is
        then its history - where the status states a figure that cannot be
        read. Attribute reads; raises what they raise."""
        stated = reported(getattr(getattr(trade, 'orderStatus', None), 'filled', None))
        if not position_picture.readable(stated) or stated < 0:
            return None
        figures = [stated, num(getattr(getattr(trade, 'order', None), 'filledQuantity', None), 0.0)]
        for fill in getattr(trade, 'fills', None) or ():
            figures.append(num(getattr(getattr(fill, 'execution', None), 'cumQty', None), 0.0))
        return max(figure for figure in figures if position_picture.readable(figure) and figure >= 0)

    def _note_position_report(self, positions: Any) -> None:
        """The broker told these position rows NOW: for each instrument of
        the pinned account, the size it carries is set against what the own
        fills seen say it should be (``position_picture.after_position_
        message``: a size that repeats what was told changes nothing; the
        size the fills explain puts the instrument in step), and the orders
        that wait for a report are woken. Called by the positions observer,
        with the kernel's plain forms, inside its own guard. A note and a
        wake; never raises."""
        try:
            pictures = self._position_pictures()
            account = getattr(self, 'ib_account', None)
            now = self._picture_clock()
            for row in positions if isinstance(positions, list) else [positions]:
                conid = _conid_or_none(getattr(row, 'contract', None))
                if conid and getattr(row, 'account', None) == account:
                    pictures[conid] = position_picture.after_position_message(
                        self._picture_of(conid), num_or_none(getattr(row, 'position', None)), now,
                        self.POSITION_PICTURE_WAIT_S, position_picture.LOOK_BACK_S)
            self._position_picture_changed()
        except Exception as ex:     # noqa: BLE001 - a note must never cost the position update
            logging.warning('a position report could not be noted (%s); an order that follows a fill may '
                            'wait out its bound for it', _named(ex))

    def _note_positions_read(self) -> None:
        """This connection has completed a read of the account's positions:
        every instrument is at the size the connection's own list holds for
        it - flat when it lists none - and every fill seen before is
        reflected (``position_picture.after_positions_read``). Where that
        list cannot be read, the sizes the connection's messages told stand,
        with nothing owed. Never raises."""
        try:
            pictures = self._position_pictures()
            account = getattr(self, 'ib_account', None)
            ib = self.client.ib
            try:
                rows = ib.positions(account=account) if account else ib.positions()
            except Exception:           # noqa: BLE001 - a list that cannot be read is no list
                rows = None
            if isinstance(rows, (list, tuple)):
                pictures.clear()
                for row in rows:
                    conid = _conid_or_none(getattr(row, 'contract', None))
                    if conid and getattr(row, 'account', None) == account:
                        pictures[conid] = position_picture.after_positions_read(
                            num_or_none(getattr(row, 'position', None)))
            else:
                for conid, picture in list(pictures.items()):
                    pictures[conid] = position_picture.after_positions_read(picture.told)
            self.__dict__['_positions_read_noted'] = True
            self._position_picture_changed()
        except Exception as ex:     # noqa: BLE001 - see _note_position_report
            logging.warning('a completed positions read could not be noted (%s)', _named(ex))

    def _position_picture_changed(self) -> None:
        """Wake every order that waits for the position picture: it looks
        again. From any thread; a wait nobody woke looks again by itself
        (POSITION_PICTURE_POLL_S)."""
        waiters = self.__dict__.get('_position_picture_waiters')
        if not waiters:
            return
        try:
            running: Any = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        def wake(waiter: Any) -> None:
            if not waiter.done():
                waiter.set_result(None)

        # In the order the waits BEGAN (one place per order, kept for the
        # whole wait): the order asked first looks first, and so reaches the
        # order lock first.
        for place in list(waiters):
            waiter = place[0]
            if waiter is None:
                continue
            loop = waiter.get_loop()
            if loop is running:
                wake(waiter)
            else:
                loop.call_soon_threadsafe(wake, waiter)

    def _connection_in_force(self) -> bool:
        """Has this Trader made a connection to the broker, and is its socket
        up? Every state of ``_position_picture_behind`` is a state of such a
        connection: what an order waits for arrives on it - a position
        report, the rows of the positions read - and on no other. A Trader
        that never connected (``connect()`` / ``connected_event`` never ran:
        no set-up was ever owed) receives no report and waits for none; nor
        does one whose socket is down."""
        return getattr(self, '_setup_owed', False) is True and self.client.ib.isConnected() is True

    def _report_behind_until(self, conid: int) -> Optional[float]:
        """The instant (the event loop's clock) until which, at the latest,
        the broker's position report for ``conid`` is BEHIND a fill of this
        client's own order - or None: it is not behind.

        Behind: the size the broker last told for the instrument is not the
        size the own fills seen explain, and the latest own fill was seen
        less than ``POSITION_PICTURE_WAIT_S`` ago (``position_picture``: the
        size told, the gap, when the latest own fill was counted).
        None also while this connection has not completed its positions
        read: reports are subscribed with that read, and the read itself
        reflects every fill seen before it.

        The one question of that kernel an ORDER asks, and so it is asked
        with its contract, guarded and counted (the owner's answer C of
        2026-12-16): a contract that fails is reported as a failed self-check
        and the answer is None - the order does not wait and is judged on the
        picture there is, as before this rule. ONCE PER ORDER: an order looks
        several times (the handler's look, the Trader's entry, every look
        inside a wait for another state), and after a failed self-check it
        asks no more and reads "not behind" at each (_PICTURE_QUESTION_
        FAILED) - one line and one count, not one per look. In step - which
        is every instrument that has not just filled - nothing is asked at
        all. Dictionary and attribute reads and one clock reading: no broker
        read, no position read."""
        if getattr(self, '_positions_synced_ib', None) is not self.client.ib or conid in self._pairs():
            return None                 # a pair is held as the fills say, and its report would be waited for in vain
        picture = self._picture_of(conid)
        if picture.gap == 0.0 or _PICTURE_QUESTION_FAILED.get():
            return None
        now = self._picture_clock()

        def not_asked_again() -> None:
            # The checked form failed, and _asked_guarded has said and
            # counted it: this order goes on as "not behind", at every look.
            _PICTURE_QUESTION_FAILED.set(True)

        return self._asked_guarded(
            'whether the position report after a fill of an own order is behind',
            lambda: position_picture.checked_behind_until(picture, now, self.POSITION_PICTURE_WAIT_S),
            not_asked_again)

    def _a_row_states_no_size(self, conid: int) -> bool:
        """Does a position row of ``conid`` state no size NOW? One position
        read (local), made only inside a wait. A read that fails is another
        state - and today's: False."""
        try:
            positions = self.get_positions()
        except Exception:           # noqa: BLE001 - unreadable is not "no size"
            return False
        for p in positions or []:
            c = getattr(p, 'contract', None)
            if (c is not None and int(getattr(c, 'conId', 0) or 0) == conid
                    and getattr(p, 'position', 0.0) is None):
                return True
        return False

    def _connection_lists_a_holding(self, conid: int) -> bool:
        """Does the position list of the IB object in force - the list
        ib_async's own connect loads before connectedEvent, and what
        ``get_positions`` answers before it falls back to the cache - hold a
        row of ``conid`` in the pinned account that states a size other than
        zero? A local list; asked only while a set-up is owed and its
        positions read has not completed (``_positions_unread_while_setup_
        owed``). What cannot be read is "not listed": the order waits, at
        most its bound."""
        try:
            ib = self.client.ib
            account = getattr(self, 'ib_account', None)
            rows = ib.positions(account=account) if account else ib.positions()
            if not isinstance(rows, (list, tuple)):
                return False
            for row in rows:
                contract = getattr(row, 'contract', None)
                if (contract is None or getattr(row, 'account', None) != account
                        or int(getattr(contract, 'conId', 0) or 0) != conid):
                    continue
                size = num_or_none(getattr(row, 'position', None))
                if size is not None and math.isfinite(size) and size != 0.0:
                    return True
        except Exception:           # noqa: BLE001 - see the docstring
            pass
        return False

    def _positions_unread_while_setup_owed(self, conid: int) -> bool:
        """A set-up is owed on the connection in force, the account's
        positions have not been read on it - and the connection itself has
        not listed a holding of ``conid``.

        The last clause is what the order is judged on meanwhile. ib_async's
        own connect loads the account's positions before the set-up begins,
        and the classifier reads that list: where it holds the instrument
        with its size, an exit is classified as an exit and placed while the
        set-up is still owed (owner decision 17a) - it was placed at once
        before this rule and waits for nothing now. The picture is missing
        only where the connection lists no holding of the instrument: the
        account then reads flat for it, or is answered from the rows the
        cache remembers from an earlier connection (a position closed while
        disconnected is still among them), and an order waits for the read
        that settles it."""
        return (self._ib_setup_pending()
                and getattr(self, '_positions_synced_ib', None) is not self.client.ib
                and not self._connection_lists_a_holding(conid))

    def _position_picture_gap(self, conid: int, read_rows: bool) -> str:
        """Which state of ``_position_picture_behind`` holds for ``conid``
        now (a key of ``_PICTURE_WAITED_FOR``) - or '': none.

        With ``read_rows`` False nothing is read: 'row' is then what the
        last classifier read of this task noted (_ROW_WITHOUT_SIZE)."""
        if not self._connection_in_force():
            return ''
        if self._report_behind_until(conid) is not None:
            return 'fill'
        if self._positions_unread_while_setup_owed(conid):
            return 'unread'         # asked before the rows: while they are unread, none is read
        if self._a_row_states_no_size(conid) if read_rows else _ROW_WITHOUT_SIZE.get() == conid:
            return 'row'
        return ''

    def _position_picture_behind(self, contract: Any) -> bool:
        """Does the trader KNOW that the position picture an order on this
        instrument would be judged on is incomplete or behind? True in the
        states listed here and in no other (the owner's answer A of
        2026-12-16), each of them a state of a connection in force (this
        Trader has connected and its socket is up):

        * OWN FILL, REPORT BEHIND (the owner's answer 2 of 2026-12-18,
          "Compare with expected size"): the size the broker last told for
          the instrument is not the size that this service's own fills seen
          on it explain, and the latest of those fills was seen less than
          ``POSITION_PICTURE_WAIT_S`` ago (``_report_behind_until``,
          ``position_picture``). A position message that repeats the old
          size does not end the state (on the paper gateway one follows the
          first fill in a name with no position row within 16 ms, and the size
          that reflects the fill came 0.9 to 1.95 s after it); the one that carries the
          size the fills explain does; one that carries only some of the
          fills does not - whichever way the fills went (the report of an
          entry alone, after the entry and its own stop leg have both
          filled, is one fill behind). Where that message arrived BEFORE the
          fill's own event (measured after a fill to flat, an add and a
          partial sale) and no other own fill is that young, the state never
          begins. What the own fills cannot explain - a trade made elsewhere
          on the instrument within the bound of an own fill, whether told
          with the fill's report or by a message of its own - ends with the
          bound after the latest own fill: a fill older than that makes no
          order wait;
        * A ROW WITH NO SIZE: the classifier's last read of this task met a
          position row of the instrument that states no size (what the cache
          serves before a connection's first positions sync, and when the
          live read fails);
        * POSITIONS UNREAD: a set-up is owed on the connection, the
          account's positions have not been read on it, and the connection
          itself lists no holding of the instrument (where it does, the
          order is judged on that row, as it was before this rule).

        ``contract`` is a contract or a conId. Local and synchronous: no
        await, no broker request and no position read - but for one look at
        the connection's own position list while a set-up is owed and its
        positions read has not completed. An order asked at any other time
        pays a few dictionary and attribute reads (and, for an instrument
        with a fill of its own not yet reflected, one clock reading and the
        kernel's question with its contract). Never raises;
        what cannot be told is "not behind", which is the behaviour before
        this rule existed."""
        try:
            conid = contract if type(contract) is int else _conid_or_none(contract)
            if not conid or conid <= 0:
                return False
            return self._position_picture_gap(conid, False) != ''
        except Exception as ex:     # noqa: BLE001 - see the docstring
            logging.warning('whether the position picture of an order is behind could not be told (%s); the '
                            'order is judged on the picture there is, as before', _named(ex))
            return False

    async def _wait_for_the_position_picture(self, contract: Any) -> None:
        """Wait - BEFORE the account order lock, never under it - until none
        of the states of ``_position_picture_behind`` holds for the
        instrument, and at most until this order's bound is spent
        (``POSITION_PICTURE_WAIT_S`` in total, for every place of the order
        that waits: ``_PICTURE_WAIT_ENDS``). The caller then judges the order
        afresh, exactly as it always did.

        It ends early when the socket it began on drops or its IB object is
        replaced: no report will come on that link, and the order goes on as
        it does on a dropped link. Woken by a position report, a completed
        positions read, a fill, and the instant the bound after an own fill
        is up (``_wake_the_line_at``): a wait for a report ends exactly at
        the earlier of the order's own bound and that instant. It looks
        again by itself every ``POSITION_PICTURE_POLL_S``. Nothing is marked
        when a report has not come: the state after a fill ends by the clock
        (``_report_behind_until``), so a later order waits for that fill at
        most until the same instant, and after it not at all.

        Nothing is refused, deferred, filed or said to the caller here, and
        nothing is held: an order cancelled inside the wait leaves no trace
        (its waiter is removed). Never raises but for a cancellation: a wait
        that fails is a wait that was not made."""
        waited_for, ended, began, ends = '', 'it is there', 0.0, math.inf
        place: Optional[List[Any]] = None
        loop = asyncio.get_running_loop()
        try:
            conid = contract if type(contract) is int else _conid_or_none(contract)
            if not conid or conid <= 0:
                return
            began = loop.time()
            begun = _PICTURE_WAIT_ENDS.get()
            if begun is None:
                begun = began + self.POSITION_PICTURE_WAIT_S
                _PICTURE_WAIT_ENDS.set(begun)
            ends = begun
            ib = self.client.ib
            # The rows are read inside the wait only where a row without a
            # size is, or may come to be, the state: it was noted by the
            # look, or the positions of this connection are still unread.
            read_rows = _ROW_WITHOUT_SIZE.get() == conid
            waiters = self.__dict__.setdefault('_position_picture_waiters', [])
            waited_for = gap = self._position_picture_gap(conid, read_rows)
            not_come = f'it had not come when the {self.POSITION_PICTURE_WAIT_S:g}s were up'
            while gap:
                if loop.time() >= ends:
                    ended = not_come
                    break
                waiter = loop.create_future()
                if place is None:
                    place = [waiter]
                    waiters.append(place)       # once: this order's place in the line
                else:
                    place[0] = waiter
                # The next instant of the poll: on a grid counted from the
                # start of the wait, not from the last waking (no drift), and
                # never later than the end of the order's one wait.
                poll = int((loop.time() - began) / self.POSITION_PICTURE_POLL_S + 1e-9) + 1
                try:
                    async with asyncio.timeout_at(min(ends, began + poll * self.POSITION_PICTURE_POLL_S)):
                        await waiter
                except TimeoutError:
                    pass
                finally:
                    place[0] = None
                if self.client.ib is not ib or ib.isConnected() is not True:
                    ended = 'the connection it was awaited on is gone'
                    break
                read_rows = read_rows or gap == 'unread'
                was, gap = gap, self._position_picture_gap(conid, read_rows)
                # The bound after the latest own fill is up and the size told
                # is still not the size the fills explain: the wait is over,
                # and the picture did not come.
                ended = not_come if (was == 'fill' and not gap and position_picture.out_of_step(
                    self._picture_of(conid))) else 'it is there'
                if not gap and waiters and waiters[0] is not place:
                    # The picture is there, and orders that began to wait
                    # BEFORE this one are still in the line (this one looked
                    # first only because its own look-again came first): they
                    # look now, and go first.
                    self._position_picture_changed()
                    await asyncio.sleep(0)
        except asyncio.CancelledError:
            ended = 'the request was cancelled inside the wait'
            raise
        except Exception as ex:     # noqa: BLE001 - see the docstring
            ended = f'the wait failed ({_named(ex)})'
        finally:
            line = self.__dict__.get('_position_picture_waiters')
            if place is not None and line and place in line:
                line.remove(place)
            # One line per wait that was made. An order whose bound was
            # already spent where it came by (at the service's door) has said
            # its line there.
            if waited_for and not (began >= ends and ended != 'it is there'):
                (logging.info if ended == 'it is there' else logging.warning)(
                    'an order on conId %s waited %.2fs before the account order lock for %s: %s. It is judged '
                    'now, as every order is', getattr(contract, 'conId', contract), loop.time() - began,
                    self._PICTURE_WAITED_FOR.get(waited_for, waited_for), ended)

    async def _marketable_price(
        self, contract: Contract, action: str, *, quote: Optional[list] = None,
    ) -> Optional[float]:
        """A live price to value an order at — ask for a BUY, bid for a SELL,
        then last, then close — or None when there is no usable quote.

        ``quote``, when a caller hands one in, receives the snapshot this
        price was read from (nothing when there was none), so that
        ``_opening_quote_and_reference`` reads a second answer off the ONE
        quote read here. The quote is ``_quote_for_order``'s: the one read
        for this order before it took the account order lock, and a request
        made here only when nothing was handed on.

        The first answer of ``_opening_quote``: a quote that was read and is
        not one an opening may be valued on is "no usable quote" here.
        """
        return (await self._opening_quote(contract, action, quote=quote))[0]

    async def _opening_quote(
        self, contract: Contract, action: str, judge: bool = True, *, quote: Optional[list] = None,
    ) -> Tuple[Optional[float], Optional[str]]:
        """The price an OPENING is valued at, and why there is none when the
        quote that was read is not usable: ``(price, gap)``.

        ONE snapshot read (``_quote_for_order``), as ``_marketable_price``
        always made, and three answers:

        * the quote could not be read at all: ``(None, None)`` and today's
          WARNING - not evaluable, the gate's refusal, as before;
        * it was read and is not a quote an opening may be valued on (owner
          decision 7; ``_opening_quote_gap``): ``(None, gap)``;
        * else today's walk - the side the order trades against, the last
          trade, the previous close - and ``(price, None)``; ``(None, None)``
          when none of them is a price.

        ``judge`` says whether a quote that is not usable refuses. It is
        False for one caller's one state: an order that is "opening" only
        because its position could not be READ at classification
        (``_position_was_read_for``) - it may be a close, the owner's answer is
        about openings, and it is valued on the quote as it is, as it was
        before the rule existed. It is one argument so that this is one
        argument, not a second reader.
        The one opening the rule does not judge is recognised here
        (``_currency_pair_by_quantity_is_not_judged``: this path's orders all
        state their quantity). Only an order, or the part of one, the server
        has classified as OPENING asks here.
        """
        try:
            tick = await self._quote_for_order(contract)
        except Exception as ex:
            logging.warning('risk gate: no snapshot price to value %s %s: %s',
                            action, getattr(contract, 'symbol', '?'), ex)
            return None, None
        if quote is not None:
            quote.append(tick)
        # (An answer that is no quote object at all - None - was not read:
        # it is not judged, and ends in the walk below as it always did.)
        if judge and tick is not None and not self._currency_pair_by_quantity_is_not_judged(contract):
            gap = self._opening_quote_gap(tick)
            if gap is not None:
                return None, gap
        for candidate in (
            tick.ask if action == 'BUY' else tick.bid,
            getattr(tick, 'last', None),
            getattr(tick, 'close', None),
        ):
            try:
                # Defensive coercion of a possibly-None/Any tick field; the except handles non-numeric candidates.
                price = float(candidate)  # ty: ignore[invalid-argument-type]
            except (TypeError, ValueError):
                continue
            if math.isfinite(price) and price > 0:
                return price, None
        return None, None

    async def price_steps(self, contract: Contract) -> dict:
        """IBKR's price steps of ``contract`` on its route (``trader/listeners/price_schedules.py``). A read for the
        proposal of an opening that states prices; no order asks it. Never raises."""
        with asked_for(ORDER):
            return await self.__dict__.setdefault('_price_schedules', PriceSchedules()).of(self.client.ib, contract)

    async def opening_quote(self, contract: Contract) -> dict:
        """The quote of ``contract`` and whether an OPENING may be sized or
        valued on it, for a caller that sizes an amount on its own side of
        the RPC (``MMR.approve``) or asks before it cancels an order whose
        replacement would open (``MMR.to_market``): owner decision 7 judged
        HERE - this service's clock, its recorded loss of market data, its
        setting - and never by the caller.

        ``{'usable', 'reason', 'age_s', 'last', 'bid', 'ask', 'close'}``:
        plain floats (None for a field that is unset), the sentence of
        ``_opening_quote_gap`` when the quote is not usable, '' when it is.
        ONE snapshot read, through the reader every order's quote comes from
        (``_quote_for_order``). A read that fails is "not usable" with its
        text - nothing can be sized on a quote that was not read.

        A READ: it takes no order lock, writes no journal and places nothing.
        Only an opening asks it. An entry that reduces a position is sized by
        its caller on the quote as it is and never comes here.
        """
        nothing: dict = {'usable': False, 'reason': '', 'age_s': None,
                         'last': None, 'bid': None, 'ask': None, 'close': None}
        try:
            tick = await self._quote_for_order(contract)
        except Exception as ex:
            return {**nothing, 'reason': f'no market data ({type(ex).__name__}: {ex})'}
        if tick is None:
            return {**nothing, 'reason': 'no market data (no quote was returned)'}
        gap = self._opening_quote_gap(tick)
        age: Optional[float] = None
        try:
            received = quote_facts(tick).received_at
            if received is not None and math.isfinite(received):
                age = float(self._quote_clock() - received)
        except Exception:       # noqa: BLE001 - the age is a report; the verdict is `gap`
            age = None
        return {
            'usable': gap is None,
            'reason': '' if gap is None else str(gap),
            'age_s': age,
            'last': num_or_none(getattr(tick, 'last', None)),
            'bid': num_or_none(getattr(tick, 'bid', None)),
            'ask': num_or_none(getattr(tick, 'ask', None)),
            'close': num_or_none(getattr(tick, 'close', None)),
        }

    async def _marketable_price_and_reference(
        self, contract: Contract, action: str,
    ) -> Tuple[Optional[float], Optional[float]]:
        """The first two answers of ``_opening_quote_and_reference``."""
        live, reference, _gap = await self._opening_quote_and_reference(contract, action)
        return live, reference

    async def _opening_quote_and_reference(
        self, contract: Contract, action: str, judge: bool = True,
    ) -> Tuple[Optional[float], Optional[float], Optional[str]]:
        """``_opening_quote`` and, from the SAME snapshot, the price a
        MARKET entry's exit legs are judged against: ``(marketable price,
        reference, gap)``, each of them None. ``gap`` is ``_opening_quote``'s
        second answer: why the quote that was read is not one an opening may
        be valued on. ``judge`` is ``_opening_quote``'s: False for an order
        whose position was not READ at classification
        (``_position_was_read_for``), which is valued on the quote as it is.

        The two are different questions of one quote. The first values the
        order for the gate (the side it trades against, then the last trade,
        then the previous close). The second is ``proposal.
        market_entry_reference``: the last trade, else the midpoint of a
        two-sided quote, else nothing - the rule ``propose`` applies, so the
        server refuses for its legs exactly what propose refuses at the same
        quote. The previous close values an order and is never a price to
        judge a stop against.

        ONE request: a second snapshot for the reference would add seconds
        on a cold instrument, under the account order lock. No snapshot, no
        reference.
        """
        from trader.trading.proposal import market_entry_reference
        quote: list = []
        live, gap = await self._opening_quote(contract, action, judge, quote=quote)
        if not quote:
            return live, None, gap
        tick = quote[0]
        return live, market_entry_reference(
            getattr(tick, 'last', None), getattr(tick, 'bid', None), getattr(tick, 'ask', None)), gap

    async def _tier_notional(
        self, contract: Contract, action: str, quantity: float,
        order_type: str, limit_price: Optional[float], target_currency: str = 'USD',
        anchor: str = 'marketable', limit_pushes_up: bool = True,
    ) -> Tuple[float, bool]:
        """The NON-FORGEABLE notional for the approver tier and whether it is
        evaluable, as ``(notional, evaluable)``.

        The valuation price is anchored on a LIVE marketable snapshot
        (``get_snapshot`` — ask for a BUY, bid for a SELL, falling back to
        last/close; finite and > 0). A client-supplied ``limit_price`` is
        parsed only for non-MARKET orders and only when finite > 0. The price
        used is ``max(snapshot, limit)`` when both exist (a proposer can push
        it UP but never DOWN), the snapshot alone when there is no usable limit,
        and — critically — when there is NO snapshot the notional is NOT
        evaluable (``(0.0, False)``): a bare client limit is never trusted
        downward for the tier.

        ``anchor='last'`` values at the last trade first (then the marketable
        side, then close) and ``limit_pushes_up=False`` ignores the client
        limit. That is the anchor ``sdk.approve`` sizes an amount-budgeted
        proposal with, so the budget match re-derives the same figure instead
        of a systematically higher marketable one.
        """
        # Under the account order lock nothing is asked for it: what is not
        # known there is valued too high, and an opening is refused for it.
        if (price_unit_registry.not_known(contract)
                and getattr(self, '_order_lock_owner', None) is not asyncio.current_task()
                and self._only_opens_at_the_look(contract, action, quantity, False)):
            await self._learn_the_price_unit(contract)
        multiplier = TradeExecutioner._multiplier(contract)

        # The quote, or nothing: a failed snapshot, a snapshot without the side
        # the order trades against, and a field that cannot be read as a
        # number at all are each "no live price", and each is logged.
        act = str(action).strip().upper()
        bid = ask = last = close = None
        quote_gap: Optional[str] = None
        try:
            # The quote read for this order before it took the account order
            # lock; requested here only when nothing was handed on.
            tick = await self._quote_for_order(contract)
            # Whether that quote is one an opening may be valued on (owner
            # decision 7: its last tick within the bound and after any
            # recorded loss of market data, live data, no halt) is FOUND here
            # and carried beside the answer (_Valued.why); the valuation
            # itself is made on the quote as it stands, as it always was.
            # What the finding refuses is each caller's: an opening, where it
            # is refused - see _Valued. An answer that is no quote object at
            # all (None) was not read, and nothing is found about it: it ends
            # in the arm below as it always did.
            if tick is not None:
                quote_gap = self._opening_quote_gap(tick)
            # Only the side the order trades against is read; the other stays
            # None. A snapshot object that lacks the other side is still a
            # quote for this order, as it was when the walk was inline here.
            if act == 'BUY':
                ask = tick.ask
            else:
                bid = tick.bid
            last, close = getattr(tick, 'last', None), getattr(tick, 'close', None)
            # Walked once inside this guard, with the selection tier_valuation
            # itself uses. A field that cannot even be coerced (an integer too
            # large for a double) raises from the walk, and that must end
            # here as "no live price", not as an exception out of the tier.
            tier_live_price(bid, ask, last, close, act, anchor)
        except Exception as ex:
            bid = ask = last = close = None
            logging.warning(
                'approver tier: no snapshot price to value order: %s', ex)

        # The POLICY (anchor on the live snapshot, allow a client limit to push
        # the valuation up but never down, refuse without a snapshot) is the
        # pure, contracted gate_valuation.tier_valuation: it is specific to
        # defending against a forged-low notional. Only the ARITHMETIC
        # (order_notional) is shared with the audit trail, which has the
        # opposite failure preference: best-effort valuation, and record that
        # it could not value rather than refuse to place.
        notional, evaluable = tier_valuation(
            bid, ask, last, close, act, order_type, limit_price, quantity, multiplier,
            anchor=anchor, limit_pushes_up=limit_pushes_up)
        converted = self.convert_notional(notional, contract.currency, target_currency) if evaluable else None
        if evaluable and converted is None:
            converted = self.convert_at_a_pair_price(notional, contract, target_currency)
        answer = (converted, True) if converted is not None else (0.0, False)
        # Left for the placement that follows (see _QUOTE_GAP_FOUND), and
        # None when nothing was found: every valuation replaces the last.
        _QUOTE_GAP_FOUND.set((_conid_or_none(contract), quote_gap) if quote_gap else None)
        if not quote_gap:
            return answer
        found = _Valued(answer)
        found.why = quote_gap
        return found

    async def _tier_notional_why(self, *args: Any, **kwargs: Any) -> Tuple[float, bool, str]:
        """``_tier_notional``'s two answers and a third: when the quote that
        was read is not one an opening may be valued on, the sentence that
        says why (else ''). The same arguments, the same one read: it asks
        ``_tier_notional`` and reads the finding off its answer. The first
        two are the valuation on the quote as it stands; what the third
        refuses is the caller's."""
        # The tier asks inside a placement and applies the finding itself:
        # what this valuation leaves for "the placement that follows" is
        # put back as it was, so that nothing of it outlives this call.
        before = _QUOTE_GAP_FOUND.set(None)
        try:
            answer = await self._tier_notional(*args, **kwargs)
        finally:
            _QUOTE_GAP_FOUND.reset(before)
        notional, evaluable = answer
        why = getattr(answer, 'why', '')
        return notional, evaluable, (why if isinstance(why, str) else '')

    async def enforce_approver_tier(
        self, contract: Contract, action: str, quantity: float,
        order_type: str, limit_price: Optional[float], approver_key: str,
        force_open: bool = False,
    ) -> Optional[str]:
        """The single server-side approver notional-tier enforcement point.
        Returns an error string to REFUSE the order, else ``None``.

        Safe to call UNCONDITIONALLY on any order path: the feature is OFF when
        ``approver_required_above_usd <= 0`` (byte-identical to prior
        behaviour), and any EXIT-CLASS order (``order_reduces_exposure`` — a
        reduction of the live position, flips included) is NEVER gated
        (preserving "exits never refused"). Only a pure open is gated: above the
        threshold it requires a constant-time-matching, non-empty configured
        approver key. The valuation is the SERVER-RECOMPUTED notional
        (``_tier_notional`` prices at ``max(limit, live snapshot)``, never below
        the live market) — a proposer cannot forge it downward with a lowball
        limit.
        """
        # A threshold that is no amount - NaN, an infinity, text, a boolean - is
        # not "off" and is not a threshold either (owner decision 15: 0 is the
        # only off): `notional > nan` is False for every order, so no key was
        # ever asked (BUG-28), and text ended the comparison with an exception.
        # Such a value refuses every opening below, after the exit exemption.
        held = getattr(self, 'approver_required_above_usd', 0.0)
        threshold = usable_threshold(held)
        if threshold is not None and threshold == 0:
            return None  # feature OFF
        # (No math.isfinite on a whole number: it converts, and raises for one
        # no float can hold - here, before the exit exemption, where nothing
        # may raise.)
        if threshold is None and not isinstance(held, bool) and (
                (isinstance(held, int) and held < 0)
                or (isinstance(held, float) and math.isfinite(held) and held < 0)):
            # A NEGATIVE number is still read as off AT THIS POINT, as it
            # always was. The decision says it should refuse like the values
            # above; tests/test_tier_wiring.py::
            # test_a_threshold_of_zero_or_less_is_the_tier_switched_off[-1.0]
            # requires this reading and the unit that built the decision was
            # not given that test to revise - handed back to the owner
            # ("decision needed: 15, the negative threshold at the tier"). A
            # service STARTED with a negative threshold, from the file or the
            # environment, holds a configuration finding for it and sends no
            # opening at all (opening_config_error); this branch is reached
            # with one only on a Trader whose attribute was set afterwards.
            return None
        # Exit-class orders are NEVER gated, using the same server-side
        # classifier the rest of the system trusts. The reason to keep asking
        # `order_reduces_exposure` here rather than recomputing an opening
        # remainder still holds: an order that reduces the live position must
        # never be blocked by an approval requirement, and a second position
        # read that comes back unreadable would gate a GENUINE exit.
        #
        # `force_open` is what keeps that exemption honest. It is set for the
        # OPENING half of a split flip, whose live position read still shows
        # the pre-reduction size and would therefore classify as an exit — so
        # without it this tier hands the remainder the very exemption the split
        # exists to take away. Verified: a $50k opening short with no approver
        # key was exempted as a flip remainder while the identical order from
        # flat was refused. Same shape as the RPC proposal-gate hole found live
        # the same day, in a third layer; found by auditing the other askers
        # rather than by another probe.
        #
        # A flip should never reach this method unsplit — both order paths
        # decompose upstream — so this is defence in depth for the remainder.
        if not force_open and self.order_reduces_exposure(contract, action, quantity):
            return None
        # Whether the quote this order is valued on is JUDGED below (owner
        # decision 7: openings only). An order that came past the exemption
        # above because its position could not be read may be a close: it is
        # valued on the quote as it stands, as it was before the rule - only
        # an order whose position WAS read is judged. Asked here, in the same
        # synchronous stretch as that classification: the answer is what its
        # own read said, and no read is added. The opening part of an order
        # through zero was read by the split that made it.
        quote_is_judged = force_open or self._position_was_read_for(contract)
        if threshold is None:
            # After the exit exemption, and with or without a key: a close
            # never needs the tier, and no key answers a threshold nobody can
            # compare a notional with.
            return TIER_REFUSAL
        notional, evaluable, quote_gap = await self._tier_notional_why(
            contract, action, quantity, order_type, limit_price)
        if quote_gap and quote_is_judged:
            # The quote WAS read and is not one an opening may be valued on
            # (owner decision 7): "no live price" for the tier, like a
            # snapshot that failed. This is an opening - the exit exemption
            # returned above, and the position was read.
            evaluable = False
        else:
            quote_gap = ''
        if not evaluable:
            return (
                'approver notional tier is active but the order notional '
                'could not be valued (no usable price) — refusing the open '
                '(fail-closed on exposure). Threshold '
                f'${threshold:,.2f}.'
                # The quote WAS read and is not one an opening may be valued
                # on (owner decision 7): the reply says which clause.
                + (f' The quote that was read is not usable for an opening: {quote_gap}.' if quote_gap else ''))
        if notional > threshold:
            supplied = str(approver_key or '')
            expected = str(getattr(self, 'approver_key', '') or '')
            if not expected or not hmac.compare_digest(supplied, expected):
                return (
                    f'order notional ${notional:,.2f} exceeds the approver '
                    f'threshold ${threshold:,.2f}: a valid '
                    'approver key is required and none/an incorrect one was '
                    'supplied. No order placed.')
        return None

    def _account_pnl_is_current(self, subscription: _AccountPnLSubscription,
                                *, pending: bool = False) -> bool:
        """Called under the account lock; all reads are local IB cache reads."""
        try:
            if (getattr(self, '_account_pnl_subscription', None) is not subscription
                    or self.client.ib is not subscription.ib
                    or self.ib_account != subscription.account
                    or not getattr(self, '_ib_upstream_connected', False)
                    or subscription.ib.isConnected() is not True):
                return False
            pnl = subscription.pnl
            if pnl is None:
                return pending
            return (pnl.account == subscription.account and pnl.modelCode == ''
                    and any(item is pnl for item in subscription.ib.pnl(
                        subscription.account, '')))
        except Exception:
            return False

    def _invalidate_account_pnl(self) -> None:
        """Revoke readiness before any disconnect/reconnect wait or cleanup."""
        lock = getattr(self, '_account_pnl_lock', None)
        if lock is None:
            return
        with lock:
            self._currency_day = currency_day.after_break(self.__dict__.get('_currency_day', currency_day.NONE))
            subscription = self._account_pnl_subscription
            self._account_pnl_subscription = None
            if subscription is None:
                return
            subscription.value = None
            subscription.pending.clear()
            # IBAIORx preserves event handlers when replacing its IB object.
            # Remove our saved callback from both, never a freshly bound method.
            current_ib = getattr(getattr(self, 'client', None), 'ib', None)
            sources = [subscription.ib]
            if current_ib is not None and current_ib is not subscription.ib:
                sources.append(current_ib)
            for ib in sources:
                try:
                    ib.pnlEvent.disconnect(subscription.callback)
                except Exception as ex:
                    logging.warning('account PnL callback cleanup failed: %s', ex)
            if subscription.request_started:
                # Cancel only a request the IB object still has. ib_async
                # closes and forgets every subscription BEFORE it reports a
                # socket loss, and unregisters by itself a request it could
                # not send; asked to cancel what it no longer has, it logs
                # 'cancelPnL: No subscription for account ...' at ERROR - one
                # false line per socket drop (BUG-439). Asked through the
                # reader _account_pnl_is_current goes by, for the request
                # cancelPnL(account, '') would cancel: this account, no model
                # (IB.pnl(account, '') lists the account's model subsets too).
                # An object that cannot say is cancelled on, as before: a
                # request that was registered and never sent must still be
                # cancelled even when no PnL object was returned, otherwise
                # every retry meets it.
                try:
                    registered = any(
                        getattr(item, 'account', None) == subscription.account
                        and getattr(item, 'modelCode', None) == ''
                        for item in list(subscription.ib.pnl(subscription.account, '')))
                except Exception:
                    registered = True
                if registered:
                    try:
                        subscription.ib.cancelPnL(subscription.account, '')
                    except Exception as ex:
                        logging.warning('account PnL request cleanup failed: %s', ex)

    def _ensure_account_pnl_subscription(self) -> None:
        """On the IB loop, request exactly the pinned account's full PnL.

        A finite object returned by reqPnL is not a receipt. Only pnlEvent for
        that exact request can warm risk inputs, including after reconnect.
        """
        if not hasattr(self, '_account_pnl_lock'):
            self._account_pnl_lock = threading.RLock()
            self._account_pnl_subscription = None
        with self._account_pnl_lock:
            subscription = self._account_pnl_subscription
            if subscription is not None and self._account_pnl_is_current(
                    subscription, pending=True):
                return
            self._invalidate_account_pnl()
            ib = getattr(getattr(self, 'client', None), 'ib', None)
            account = getattr(self, 'ib_account', None)
            if (ib is None or not isinstance(account, str) or not account.strip()
                    or account != account.strip()
                    or not getattr(self, '_ib_upstream_connected', False)):
                return
            try:
                if ib.isConnected() is not True:
                    return
            except Exception:
                return

            self._recall_the_day()
            subscription = _AccountPnLSubscription(ib=ib, account=account)
            self._account_pnl_subscription = subscription

            def observe(pnl: PnL) -> None:
                with self._account_pnl_lock:
                    if not self._account_pnl_is_current(subscription, pending=True):
                        return
                    if (getattr(pnl, 'account', None) != account
                            or getattr(pnl, 'modelCode', None) != ''):
                        return
                    raw = getattr(pnl, 'dailyPnL', None)
                    value = None
                    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
                        try:
                            numeric = float(raw)
                            if math.isfinite(numeric) and abs(numeric) < UNSET_DOUBLE:
                                value = numeric
                        except (OverflowError, ValueError):
                            pass
                    if subscription.pnl is None:
                        # A synchronous callback during reqPnL is allowed, but
                        # it still must match the object that request returns.
                        subscription.pending.append((pnl, value))
                    elif pnl is subscription.pnl:
                        subscription.value = value
                        self._note_the_day(pnl, value)

            subscription.callback = observe
            try:
                ib.pnlEvent.connect(observe, keep_ref=True)
                subscription.request_started = True
                subscription.pnl = ib.reqPnL(account, '')
                if not self._account_pnl_is_current(subscription):
                    raise ValueError('account PnL request did not return its registered account object')
                for pnl, value in subscription.pending:
                    if pnl is subscription.pnl:
                        subscription.value = value
                        self._note_the_day(pnl, value)
                subscription.pending.clear()
            except Exception as ex:
                if self._account_pnl_subscription is subscription:
                    self._invalidate_account_pnl()
                logging.warning('account PnL subscription unavailable: %s', ex)

    # ── what a currency trade does to that figure (trader/trading/currency_day.py): noted on the broker's events, asked where the
    # daily loss is read. Whatever fails here leaves IBKR's figure as it is, which is what was judged before.

    def _account_worth(self) -> Optional[float]:
        """The pinned account's NetLiquidation, by the row that ``gather_risk_inputs`` takes. None: it carries no number."""
        for row in self.client.ib.accountValues():
            if row.tag == 'NetLiquidation' and row.currency != 'BASE' and (not row.account or row.account == self.ib_account):
                return account_money(row.value)
        return None

    def _day_file(self) -> Optional[CurrencyDayFile]:
        """None: a Trader without a database."""
        if '_currency_day_file' not in self.__dict__:
            path = self.__dict__.get('duckdb_path')
            self.__dict__['_currency_day_file'] = CurrencyDayFile(path) if path else None
        return self.__dict__['_currency_day_file']

    def _recall_the_day(self) -> None:
        """Once, before the first figures and the first trade: what the process before this one knew of the day's currency trades.
        Never raises."""
        if self.__dict__.get('_day_recalled'):
            return
        self.__dict__['_day_recalled'] = True
        try:
            file = self._day_file()
            day = currency_day.NONE if file is None else file.read(self.ib_account, self._picture_clock())
            if day != currency_day.NONE:
                self._currency_day = day
                logging.info("currency trades were made before this start: IBKR's daily figure held %.2f for them, and the daily-loss check goes on "
                             'from there', currency_day.total(day.standing))
        except Exception as ex:
            logging.warning("the day's currency trades before this start could not be recalled (%s); IBKR's daily figure is judged as it stands", _named(ex))

    def _keep_the_day(self) -> None:
        """For the next start. Never raises."""
        try:
            if (file := self._day_file()) is not None:
                file.keep(self.ib_account, self._currency_day, self._picture_clock())
        except Exception as ex:
            logging.warning("the day's currency trades could not be handed to their file (%s)", _named(ex))

    def _note_the_day(self, pnl: PnL, figure: Optional[float]) -> None:
        """IBKR told its figures of the day. Never raises."""
        if figure is None:
            return
        try:
            was = self.__dict__.get('_currency_day', currency_day.NONE)
            day = self._currency_day = currency_day.after_figures(
                was, figure, pnl.realizedPnL, pnl.unrealizedPnL, self._account_worth(), self._picture_clock())
            self._keep_the_day()
            before, now = currency_day.total(was.standing), currency_day.total(day.standing)
            if [entry.at for entry in was.standing] != [entry.at for entry in day.standing]:        # and not that the rate has moved one
                logging.info("IBKR's daily figure of the account, %.2f, holds %.2f for currency trades (it was %.2f): that is their amount and no "
                             'result, and the daily-loss check does not count it', figure, now, before)
        except Exception as ex:
            self._currency_day = currency_day.NONE
            logging.warning("what currency trades did to IBKR's daily figure could not be told (%s); the figure is judged as it stands", _named(ex))

    def _currency_trade_filled(self, trade: Any, fill: Any) -> None:
        """execDetailsEvent: an order of this client was filled (what a connection loads as history is not told by it). Never raises."""
        try:
            contract, execution = fill.contract, fill.execution
            if contract.secType != 'CASH' or execution.acctNumber != self.ib_account:
                return
            quantity, price, side = num(execution.shares), num(execution.price), {'BOT': -1.0, 'SLD': 1.0}[execution.side]
            rates = self.fx_rates_to_base()
            each = price * rates[contract.currency] if contract.currency in rates else rates.get(contract.symbol)
            with self._account_pnl_lock:
                # With no rate for either currency its amount is not known: no more than the account is worth, then.
                amount = quantity * each if each is not None else self._account_worth() or 0.0
                self._recall_the_day()
                self._currency_day = currency_day.after_trade(self.__dict__.get('_currency_day', currency_day.NONE), side * amount, self._picture_clock())
                self._keep_the_day()
        except Exception as ex:
            logging.warning("a currency trade could not be noted (%s): if IBKR's daily figure has its whole amount in it, the daily-loss check counts it", _named(ex))

    def _daily_result(self, figure: float) -> float:
        """What the daily-loss check judges where IBKR tells ``figure``. Never raises."""
        day = self.__dict__.get('_currency_day', currency_day.NONE)
        if day.since is None and not day.standing:
            return figure
        try:
            return currency_day.judged(day, figure, self._account_worth())
        except Exception as ex:
            logging.warning("the day's result could not be told from IBKR's figure and currency trades (%s); the figure is judged as it stands", _named(ex))
            return figure

    def _account_day(self) -> Optional[dict]:
        """The day of the whole ACCOUNT, for ``status()``: ``judged`` is what the daily-loss check goes by, ``ibkr`` what IBKR says,
        ``realized`` and ``unrealized`` what that is made of (None: not told). The positions' own figures lack every position that was
        closed today. None: IBKR has told nothing yet. Never raises."""
        try:
            with self._account_pnl_lock:
                judged, evaluable = self._read_account_daily_pnl()
                told = self._account_pnl_subscription
                if not evaluable or told is None or told.value is None:
                    return None
                said = {'judged': judged, 'ibkr': told.value, 'realized': num_or_none(getattr(told.pnl, 'realizedPnL', None)),
                        'unrealized': num_or_none(getattr(told.pnl, 'unrealizedPnL', None))}
            return {name: None if value is None else round(value, 2) for name, value in said.items()}
        except Exception as ex:
            logging.debug("the account's day could not be told: %s", ex)
            return None

    def _daily_figure_and_result(self) -> Optional[dict]:
        """``{'ibkr', 'judged'}`` while the two differ, for ``status()``. Never raises."""
        day = self._account_day()
        return None if day is None or abs(day['ibkr'] - day['judged']) < currency_day.SLIGHT else {name: day[name] for name in ('ibkr', 'judged')}

    def _daily_loss_refusing_openings(self) -> Optional[dict]:
        """``{'daily_pnl', 'max_daily_loss'}`` while the daily-loss check
        refuses every opening of the account, else None. For ``status()``.

        The check reads the ACCOUNT's figure, which nothing showed: `mmr
        status` adds up the positions', and the two can be far apart."""
        try:
            gate = self.risk_gate
            daily_pnl, evaluable = self._read_account_daily_pnl()
            if gate is None or not evaluable:
                return None
            limit = float(gate.limits.max_daily_loss)
            return {'daily_pnl': daily_pnl, 'max_daily_loss': limit} if daily_pnl < -limit else None
        except Exception as ex:
            logging.debug('the daily-loss line of the status could not be built: %s', ex)
            return None

    def _read_account_daily_pnl(self) -> tuple[float, bool]:
        """Read one coherent callback checkpoint, without requesting data: IBKR's figure, without what currency trades put into it
        and with what they lost (``_daily_result``)."""
        lock = getattr(self, '_account_pnl_lock', None)
        if lock is None:
            return 0.0, False
        with lock:
            subscription = self._account_pnl_subscription
            if (subscription is None or subscription.value is None
                    or not self._account_pnl_is_current(subscription)):
                return 0.0, False
            return self._daily_result(subscription.value), True

    def gather_risk_inputs(self) -> RiskInputs:
        """Read the account state the risk gate needs, marking per-field
        evaluability — "read succeeded, value is 0" is distinct from "could
        not read". Shared by every gate call site (executioner.place_order
        and place_expressive_order) so daily-loss and concentration are
        never silently no-op'd against defaults.

        The portfolio value is evaluable only when the pinned account's
        NetLiquidation row carries a number (``ib_compat.account_money``): an
        unset sentinel in that row is "could not read", not a balance.
        """
        # The pinned account's working orders, each counted once whoever
        # placed it (owner decision 12): the all-clients read fills the book
        # with the orders of every account the login manages, and an order of
        # another client that has ended at the broker keeps its last status
        # here (ended_elsewhere).
        open_order_count = (self.book.get_open_order_count(getattr(self, 'ib_account', None), self.ended_elsewhere)
                            if hasattr(self, 'book') else 0)

        daily_pnl, daily_pnl_evaluable = self._read_account_daily_pnl()

        portfolio_value = 0.0
        portfolio_value_evaluable = False
        try:
            active_account = self.ib_account or (
                (self.client.ib.managedAccounts() or [None])[0])
            for v in self.client.ib.accountValues():
                if v.tag != 'NetLiquidation' or v.currency == 'BASE':
                    continue
                if active_account and v.account and v.account != active_account:
                    continue
                # The first NetLiquidation row of the account decides, readable
                # or not. A row that carries no number (empty, text, NaN, an
                # infinity, one of IBKR's unset sentinels, 1e300 and beyond:
                # ib_compat.account_money) is "could not be read", never a
                # portfolio value. float() believed '1.7976931348623157E308'
                # and '2147483647', and against a portfolio of that size the
                # concentration and leverage checks pass for any order. Zero
                # and negative values stay numbers: the leverage and
                # concentration checks refuse on them by themselves.
                value = account_money(v.value)
                if value is None:
                    logging.warning(
                        'risk inputs: could not read NetLiquidation: the account row '
                        'carries no number (%r)', v.value)
                else:
                    portfolio_value = value
                    portfolio_value_evaluable = True
                break
        except Exception as ex:
            logging.warning('risk inputs: could not read NetLiquidation: %s', ex)

        return RiskInputs(
            open_order_count=open_order_count,
            daily_pnl=daily_pnl,
            daily_pnl_evaluable=daily_pnl_evaluable,
            portfolio_value=portfolio_value,
            portfolio_value_evaluable=portfolio_value_evaluable,
        )

    def _reserved_under_the_request(self) -> Optional[frozenset]:
        """The order numbers this process has reserved, and not released,
        under the request it is serving now; None when no request id is in
        force (then nothing is reserved anywhere: reserve_broker_order
        returns at once). The record reserve_broker_order keeps and
        unreserve_broker_order takes from - a read of memory, no storage."""
        intent_id = _CURRENT_INTENT.get()
        if not intent_id:
            return None
        return frozenset((getattr(self, '_intents_with_reserved_orders', None) or {}).get(intent_id, ()))

    @log_method
    async def _place_flip_split(
        self,
        contract: Contract,
        action: str,
        plan,
        execution_spec: dict,
        algo_name: str,
        approver_key: str,
        allow_open: bool = True,
    ) -> SuccessFail:
        """Place a position-crossing order as its two real halves.

        Ordering is the safety property: the REDUCTION goes first and is never
        refusable, so a refused opening half leaves the caller flat instead of
        stuck in the position they asked to leave. The two outcomes are
        reported together, because "closed 3, refused the new short 2" is a
        materially different result from either half alone and the caller must
        not have to infer it.
        """
        _AT_A_PAIR_PRICE.set(None)              # neither half is valued at the price of a pair
        logging.warning(
            'flip split: %s %s %s crosses zero — placing reduction %s (exit-class) '
            'then opening remainder %s (gated)',
            action, plan.reduce_qty + plan.open_qty, contract.symbol,
            plan.reduce_qty, plan.open_qty)

        # The reduction is a plain close: no bracket, no protective legs. Any
        # exit spec belongs to the NEW position, so it rides with the remainder.
        reduce_spec = dict(execution_spec)
        reduce_spec['exit_type'] = 'NONE'
        # Placed under the CALLER's allow_open, not the default. The nested
        # call classifies this half again, against its own read of the
        # position. While that read agrees with the one the split was made
        # from, the half is exit-class and allow_open is never consulted. If
        # it ever did not (nothing suspends between the two reads today), a
        # caller that may not open - no approved proposal, the emergency
        # close, the journal-outage override - would otherwise have had its
        # "reduction" gated and placed as an opening.
        reduce_result = await self.place_expressive_order(
            contract, action, plan.reduce_qty, reduce_spec,
            algo_name=algo_name, approver_key=approver_key, allow_open=allow_open)

        if not reduce_result.is_success():
            # The unrefusable half failed for a non-gate reason (broker reject,
            # timeout). Do NOT place the opening half on top of an unknown
            # position.
            return SuccessFail.fail(
                error=f'flip split: the reduction of {plan.reduce_qty:g} failed '
                      f'({reduce_result.error}); the opening remainder of '
                      f'{plan.open_qty:g} was NOT attempted')

        # The closing part is at the broker from here on. What is reserved
        # under the request now is the closing part's; what is reserved after
        # the opening part was asked for and was not there before is the
        # opening part's (None: no request id is in force).
        reserved_before = self._reserved_under_the_request()
        opening_raised = False
        if allow_open:
            try:
                open_result = await self.place_expressive_order(
                    contract, action, plan.open_qty, execution_spec,
                    algo_name=algo_name, approver_key=approver_key, force_open=True)
            except Exception as ex:
                # Something RAISED while the opening part was being judged or
                # placed (a gate input, a contract's multiplier, a failed
                # self-check). Unguarded, the error left through the request
                # wrapper's exception arm: the reply read 'UNKNOWN: intent
                # ...: <the error>' and named no order, and the journal held
                # no outcome - neither said that the closing part is working
                # at the broker (BUG-184). The direct path has always caught
                # it. The error is said as the wrapper's arm said it, and the
                # reply below names the closing part.
                self._note_failed_self_check(ex, 'the opening part of a position-crossing order')
                logging.error(
                    'flip split: the opening remainder of %s raised after the reduction of %s was placed '
                    '(%s: %s); the reply names the reduction', plan.open_qty, plan.reduce_qty,
                    type(ex).__name__, ex)
                opening_raised = True
                open_result = SuccessFail.fail(error=str(ex) or type(ex).__name__)
        else:
            open_result = SuccessFail.fail(error='opening exposure requires an approved proposal matching this exact order')

        reduction = {'status': 'SUBMITTED',
                     'quantity': sum(num(t.order.totalQuantity) for t in reduce_result.obj or []),
                     'order_ids': [t.order.orderId for t in reduce_result.obj or []]}
        if not open_result.is_success():
            # An UNKNOWN opening half was not refused: an order of it may be
            # at the broker (a lost receipt, an entry working beside a
            # protective leg the broker ended). The word of its refusal
            # says so only when an order was RESERVED for it under the
            # request (_opening_part_label, BUG-180).
            #
            # An opening part that RAISED stays UNKNOWN whatever was
            # reserved, so the reply keeps UNKNOWN as its first word, as it
            # had before the call was guarded. The strategy executor files a
            # failed reply it cannot match to an order by its words, and
            # "PARTIAL ... was refused" with no word of doubt is "refused,
            # nothing sent" to it: it would ask for its close again beside
            # the closing part already working.
            reserved_after = self._reserved_under_the_request()
            opening_unknown = opening_raised or _opening_part_label(
                reserved_before, reserved_after, open_result.error) == 'UNKNOWN'
            if (opening_raised and reserved_before is not None and reserved_after is not None
                    and not reserved_after - reserved_before):
                said = (f'the opening remainder of {plan.open_qty:g} was not placed (an error ended it; '
                        'no order of it was reserved)')
            elif opening_unknown:
                logging.warning(
                    'flip split: reduction of %s placed; what became of the opening remainder of %s '
                    'is NOT KNOWN - an order of it may be at the broker (%s); reduction execution '
                    'remains pending',
                    plan.reduce_qty, plan.open_qty, open_result.error)
                said = (f'what became of the opening remainder of {plan.open_qty:g} is not known '
                        '(an order of it may be at the broker)')
            else:
                logging.warning(
                    'flip split: reduction of %s placed; opening remainder of %s '
                    'REFUSED by the gates (%s); reduction execution remains pending',
                    plan.reduce_qty, plan.open_qty, open_result.error)
                said = f'the opening remainder of {plan.open_qty:g} was refused'
            result = SuccessFail.fail(
                error=f'PARTIAL: flip split: reduction {plan.reduce_qty:g} submitted, but '
                      f'{said}: {open_result.error}')
            result.obj = {'reduction': reduction,
                          'opening': {'status': 'UNKNOWN' if opening_unknown else 'REJECTED',
                                      'quantity': plan.open_qty, 'error': open_result.error}}
            return result

        trades = list(reduce_result.obj or []) + list(open_result.obj or [])
        result = SuccessFail.success(obj=trades)
        result.execution_outcome = {'reduction': reduction,
                                    'opening': {'status': 'SUBMITTED', 'quantity': plan.open_qty,
                                                'order_ids': [t.order.orderId for t in open_result.obj or []]}}
        return result

    async def place_expressive_order(
        self, contract: Contract, action: str, quantity: float, execution_spec: dict,
        algo_name: str = 'proposal', approver_key: str = '', force_open: bool = False,
        allow_open: bool = True, client_intent_id: str = '', opening_withheld: str = '',
    ) -> SuccessFail:
        # ``opening_withheld``: why no part of this order may OPEN although
        # ``allow_open`` is True (see _OPENING_WITHHELD). Not an argument of
        # the hashed call below: no fingerprint changes.
        args = (contract, action, quantity, execution_spec)
        kwargs = dict(algo_name=algo_name, approver_key=approver_key,
                      force_open=force_open, allow_open=allow_open)
        # A call made while this task already holds the order lock is one
        # half of a position-crossing order (``_place_flip_split``). It leaves
        # what it displaced on record for the outer call, which reports once
        # for the whole placement.
        owner = getattr(self, '_order_lock_owner', None)
        nested = owner is not None and owner is asyncio.current_task()
        # The quote an opening will ask for is read BEFORE the lock is
        # taken, and handed on (the owner's decision 16a of 2026-12-13): an
        # exit queued behind this order does not wait for it. An order no
        # part of which asks for a quote - every exit on this path - is
        # looked at and requests nothing, as before. Nor does an order
        # through zero: its reducing part is placed the moment it has the
        # lock, and is not held back for its opening part's quote, which is
        # read under the lock after it, as before. Not an argument of the
        # hashed call: no fingerprint changes.
        if not nested:
            await self._learn_the_price_of_a_pair(contract, action, allow_open)      # before every look at the position
            _ROW_WITHOUT_SIZE.set(None)     # a note of THIS order's look, or none
        uses_a_quote = not nested and self._expressive_order_uses_a_quote(
            contract, action, quantity, execution_spec, force_open, allow_open)
        # The position picture (the owner's answer A of 2026-12-16): where the
        # trader knows it is incomplete or behind, the order waits HERE -
        # before the lock, at most POSITION_PICTURE_WAIT_S in total - and the
        # look is then taken afresh. In no such state nothing is awaited and
        # nothing is read. A half of an order through zero runs under the
        # lock and never waits. Not an argument of the hashed call.
        if not nested:
            if self._position_picture_behind(contract):
                await self._wait_for_the_position_picture(contract)
                uses_a_quote = self._expressive_order_uses_a_quote(
                    contract, action, quantity, execution_spec, force_open, allow_open)
            # A BUY with a limit asks for no quote, and is valued all the same.
            if (allow_open and not uses_a_quote and price_unit_registry.not_known(contract)
                    and self._only_opens_at_the_look(contract, action, quantity, force_open)):
                await self._learn_the_price_unit(contract)
            _position_picture_wait_is_over()    # this order waits nowhere after this
        # What the budget match of an approved amount found about the quote
        # it compared the amount on is taken HERE, at the first line that
        # can, and stands for this placement (see _QUOTE_GAP_FOUND): its
        # OPENING part is refused for it where it is valued. Like the quote
        # above, not an argument of the hashed call.
        with _quote_gap_taken_for_the_placement(not nested), \
                _opening_withheld_for_the_placement(not nested, opening_withheld):
            async with (self._priced_by_its_pair(contract, action, allow_open and not nested),
                        self._quote_read_before_the_lock(contract, uses_a_quote), self.serialized_orders()):
                if not nested:
                    self._take_the_newer_streamed_price(contract)
                result = await self._run_order_intent('expressive', client_intent_id,
                                                     self._place_expressive_order, args, kwargs)
                if not nested:
                    # Still under the lock hold that produced the record.
                    await self._report_displaced(result, getattr(contract, 'symbol', '?'))
                return result

    async def _report_displaced(self, result: SuccessFail, symbol: str) -> None:
        """Say, in ``result``, which of the caller's working exits this
        expressive placement cancelled to make room for itself.

        approve, the AutoExecutor's close and the emergency close all end
        here. Reduction coordination cancels the caller's own working exits
        for them exactly as it does for `protect` and `close`, and until
        2026-12 nothing on this path read the record: a close that went out
        answered with no warnings while the stop was gone, a close that failed
        named nothing, and the record stayed behind for a later request to
        act on (BUG-05).

        Something was placed (a success, or a position-crossing order whose
        reduction went out): one line per cancelled exit in ``warnings``, as
        on the other two paths. Nothing was, or it is not known: ONE sentence
        naming the cancelled order ids is appended to the error.

        REPORT ONLY. This places no order and cancels none. (Whether a
        cancelled exit is put back on this path was the owner's decision N1,
        answered 2026-12-13 as decision 4: only after the broker REJECTED the
        closing entry of an operator command, and that is done where the
        rejection is seen - ``_place_expressive_order`` reads the record
        there, and this report then finds nothing. The executor's approve and
        the emergency close end here and only report.)
        The appended sentence makes no statement about the outcome (the reply
        it is appended to already does), so it adds none of the words a
        reader files a reply by: a refusal stays a refusal and an UNKNOWN
        stays UNKNOWN for ``sdk.approve`` and the AutoExecutor.

        Never raises: the report is extra information on a reply and must not
        replace it.

        It also says, in the reply's ``cut``, that the exit went out SMALLER
        than it was asked for and which orders hold the rest (BUG-206) - for
        a reply that placed it (a success, or a position-crossing order whose
        reduction went out). The record is read either way, so that it is
        never left for a later request.
        """
        cuts = take_cuts(getattr(self, 'executioner', None))
        try:
            if cuts and (result.is_success() or (isinstance(result.obj, dict) and 'reduction' in result.obj)):
                setattr(result, 'cut', cuts)
        except Exception as ex:
            logging.error('place_expressive_order: could not report that the exit was sent smaller than asked '
                          '(its result stands as it is): %s', ex)
        try:
            executioner = getattr(self, 'executioner', None)
            if executioner is None or not hasattr(executioner, 'pop_displaced'):
                return
            displaced = executioner.pop_displaced()
            if not isinstance(displaced, list) or not displaced:
                return
            # An order whose cancel was requested and NOT confirmed
            # (CancelNotConfirmed, BUG-207) is named by `close` / `sell` and
            # by `protect`, and not yet on this path: the record is read -
            # it is this placement's, and must not be left for the next one
            # - and that entry is dropped here, so this path's replies stay
            # exactly as they were. decision needed: BUG-207 on the approve
            # path - tests/test_socket_closes_during_placement.py pins this
            # path's failure as the bare 'UNKNOWN: competing reduction
            # cancellation not confirmed', and the AutoExecutor files this
            # path's replies by their words.
            from trader.trading.executioner import CancelNotConfirmed, describe_displaced
            for line in describe_displaced([item for item in displaced if isinstance(item, CancelNotConfirmed)]):
                # The trader's log does say it, on this path too.
                logging.error('place_expressive_order: %s: %s', symbol, line)
            displaced = [item for item in displaced if not isinstance(item, CancelNotConfirmed)]
            if not displaced:
                return
            placed = result.is_success() or (isinstance(result.obj, dict) and 'reduction' in result.obj)
            if placed:
                from trader.trading.executioner import describe_displaced
                lines = describe_displaced(displaced)
                result.warnings = list(getattr(result, 'warnings', None) or []) + lines
                for line in lines:
                    logging.warning('place_expressive_order: %s', line)
                return
            note = await self._displaced_note(displaced, symbol, restore=False, outcome_known=True)
            base = str(result.error or result.exception or 'order placement failed').rstrip('.')
            result.error = f'{base}.{note}'
        except Exception as ex:
            logging.error('place_expressive_order: could not report the working exits this placement '
                          'cancelled (its result stands as it is): %s', ex)

    def _note_failed_self_check(self, failure: Any, where: str, intent_id: Optional[str] = None,
                                went_on: bool = False) -> None:
        """Say that one of the code's own self-checks failed while an order
        was being placed: one ERROR naming the check, and a count the pulse
        and ``status()`` carry (go-ahead part of decision 94, BUG-250).

        ``failure`` is whatever the placement raised or answered with; when
        no failed contract is behind it (``failed_self_check``) nothing is
        said. A report and nothing else: it reads no order, changes no reply
        and never raises - what happens to the order is what happened before
        this line existed (a failed self-check refuses the placement, an exit
        included). Each failed contract is said once, however many of the
        places that catch it hand it over.

        ``went_on``: the failure was caught where the check was asked and the
        order goes on without it (``_asked_guarded``, the one caller that
        says so). The same line, the same count and the same ``status()``
        block; the line then says that the order was NOT stopped, and the
        entry carries ``'went_on': True`` so that `mmr status` can."""
        try:
            violation = failed_self_check(failure)
            if violation is None or getattr(violation, '_mmr_self_check_said', False):
                return
            try:
                setattr(violation, '_mmr_self_check_said', True)
            except Exception:       # noqa: BLE001 - an exception that takes no attribute is still said
                pass
            check, rule, kind = _self_check_named(violation)
            intent = intent_id or _CURRENT_INTENT.get() or ''
            recorded = self.__dict__.setdefault('_failed_self_checks', {})
            entry = recorded.setdefault((check, rule), {'check': check, 'rule': rule, 'kind': kind, 'count': 0})
            entry['count'] += 1
            entry['last_at'] = dt.datetime.now().isoformat(timespec='seconds')
            entry['last_where'] = where
            entry['last_intent'] = intent
            if went_on:
                entry['went_on'] = True
            values = getattr(violation, 'params', None)
            logging.error(
                'SELF-CHECK FAILED while an order was being placed (%s%s): %s - %s [%s, about %s; values %s]. '
                '%s. Failure %d of this check, %d of any, since this start; `mmr status` lists them',
                where, f', intent {intent}' if intent else '', check, rule, type(violation).__name__, kind,
                repr(values)[:400] if values else 'not stated',
                ('This check is guarded: it did NOT stop the order, which goes on without it (an exit is '
                 'sent as it always was); the order\'s reply and `mmr orders` say what reached the broker'
                 if went_on else
                 'This line is a report and changes nothing: the placement is answered exactly as it was '
                 'before the line existed - as a failure, for an exit as for an opening; its reply and '
                 '`mmr orders` say what reached the broker'),
                entry['count'], sum(each['count'] for each in recorded.values()))
        except Exception as ex:     # noqa: BLE001 - a report must never change what a placement answers
            logging.error('a failed self-check on the order path could not be recorded (%s: %s); the '
                          'placement is answered as before', type(ex).__name__, ex)

    def _asked_guarded(self, where: str, checked: Callable[[], Any], unchecked: Callable[[], Any]) -> Any:
        """Ask a contracted function on a path an exit can pass: GUARDED AND
        COUNTED, the one form in which a self-check may sit there (the
        owner's answer C of 2026-12-16).

        ``checked`` asks the function with its contract; its answer is the
        answer. A contract that fails - like anything else ``checked``
        raises - is caught here: it is said and counted exactly as every
        other failed self-check (``_note_failed_self_check``: the ``SELF-CHECK
        FAILED`` line, the pulse, ``status()``; once per failed contract),
        and the order goes on with what ``unchecked`` answers - the same
        function without its contract, or what the order had before the
        check existed. So a check asked here can stop no order, and an exit
        least of all. What ``unchecked`` raises is the caller's, as it was
        before the contract. ``where`` names the question for the log."""
        try:
            return checked()
        except Exception as ex:     # noqa: BLE001 - a self-check must never stop the order that met it
            self._note_failed_self_check(ex, where, went_on=True)
            if failed_self_check(ex) is None:
                logging.error(
                    'a guarded self-check could not be asked while an order was being placed (%s): %s: %s; '
                    'the order goes on without it', where, type(ex).__name__, ex)
            return unchecked()

    async def _run_order_intent(self, operation: str, intent_id: str, call,
                                args: tuple, kwargs: dict) -> SuccessFail:
        async with self.serialized_orders():
            if not intent_id:
                if _CURRENT_INTENT.get():
                    # Split and protective legs are part of their parent's
                    # claim, so one recovery identity retains every broker ID.
                    return await call(*args, **kwargs)
                if isinstance(getattr(self, 'duckdb_path', None), str):
                    intent_id = f'{operation}:{uuid.uuid4().hex}'
                else:
                    return await call(*args, **kwargs)
            if not isinstance(intent_id, str) or len(intent_id.encode()) > 160 or '|mmr:' in intent_id:
                return SuccessFail.fail(error='client_intent_id must be a string of at most 160 bytes without the reserved delimiter')
            # Capture the complete normalized wire intent, including exact identity.
            bound = inspect.signature(call).bind(*args, **kwargs)
            bound.apply_defaults()
            # Positional/keyword spelling and mapping insertion order are not
            # part of an intent. The complete semantic payload is. Credentials
            # are not: the approver key authorizes the attempt, it does not
            # describe the order, so a retry carrying a different (or newly
            # supplied) key is the SAME intent — and the journal must never
            # hold an unsalted hash of a secret.
            payload = {'operation': operation,
                       'arguments': {name: value for name, value in bound.arguments.items()
                                     if not _is_secret_argument(name)}}
            def encode(value):
                if isinstance(value, Contract):
                    from dataclasses import asdict
                    return asdict(value)
                if isinstance(value, Action):
                    return str(value)
                return repr(value)
            try:
                fingerprint = hashlib.sha256(json.dumps(payload, sort_keys=True, default=encode).encode()).hexdigest()
            except Exception as ex:
                # The request cannot be given a checksum (a mapping whose keys
                # are a number and a text cannot be put in order), so it cannot
                # be claimed. Nothing has been claimed, reserved or sent: a
                # worded refusal that says so, where the caller used to get the
                # raw TypeError - which `approve` reads as an outcome it does
                # not know (BUG-188).
                malformed = SuccessFail.fail(error=f'malformed request: {ex}; nothing was sent')
                malformed.client_intent_id = intent_id
                malformed.not_submitted = True
                return malformed

            def answered_before_any_placement(error, nothing_was_sent: bool = False,
                                              filed: Optional[str] = None) -> SuccessFail:
                # The answers given before any placement runs carry the
                # request id as a field, as every answer given after one does
                # (BUG-181): a caller that repeats a request under its id is
                # told which request the answer is about.
                reply = SuccessFail.fail(error=error)
                reply.client_intent_id = intent_id
                reply.not_submitted = nothing_was_sent
                # What the journal holds for this request, where the answer
                # states it (BUG-180): 'REJECTED' for the replayed refusal
                # ('RETRYABLE' where its row was left so, see row_left_as),
                # 'UNKNOWN' for an id that is already claimed and has to be
                # reconciled. None for the other refusals made here: nothing
                # was filed for them, and they are read as before.
                reply.journal_status = filed
                return reply

            def remember_a_refusal_made_while_a_setup_is_owed(status: str) -> None:
                # Called where an attempt has been filed. Nothing is written
                # differently: the status, the reply and everything a caller
                # reads about the intent (execution_snapshot's claim,
                # `retry_safe`, `never_sent`) are what they were. With one
                # exception, the attempt is only REMEMBERED, in this process:
                # a refusal that reserved no broker order (REJECTED is
                # computed only then) and was made while a connection's setup
                # is owed, in one of the two states of
                # _setup_refusal_is_not_final. A REJECTED row replays its
                # stored refusal on every repeat of the intent id: a close
                # asked before this connection had read the positions (taken
                # for an opening, refused by the opening policy), or while
                # this service had the link down to run a failed setup again,
                # stayed refused under its intent after the setup had
                # completed (owner decision 17a: "opens refused, exits served
                # until setup completes"). The memory is what lets that id be
                # claimed again - for an exit, see reopened_for_an_exit.
                #
                # The row is NOT kept RETRYABLE: an opening's RETRYABLE claim
                # reads "unproven" to the AutoExecutor where REJECTED reads
                # "never sent", and a holding's exits then waited behind an
                # add that had been refused. And it is not a mark in the
                # journal: every write of that store is part of the
                # two-connections specification (tests/invariants/
                # test_sidecar_two_connections.py), which is the owner's. So
                # the memory ends with this process: after a restart of
                # trader_service the row replays, as it always did.
                #
                # (Read through getattr: fixtures run this wrapper on objects
                # that are not a whole Trader, and they owe no setup.)
                not_final = getattr(self, '_setup_refusal_is_not_final', None)
                if status != 'REJECTED' or not callable(not_final) or not_final(bound.arguments) is not True:
                    return
                remembered = getattr(self, '_setup_owed_refusals', None)
                if remembered is None:
                    remembered = self._setup_owed_refusals = {}
                remembered[intent_id] = fingerprint

            # The status reopened_for_an_exit wrote to the row of THIS request
            # when it did not go on to claim it: read where the stored refusal
            # is replayed. Kept here, not in the row that was read from the
            # journal - nothing is asked of that object that was not asked of
            # it before (it is subscripted, never written to, never `.get`).
            row_left_as: dict = {}

            async def reopened_for_an_exit(journal: Any, prior: dict) -> bool:
                # The repeat of an intent whose row is REJECTED. True when the
                # row was claimed again, and the request then goes on to be
                # judged afresh like a first one. All of:
                #  * this process remembers the refusal as made while a
                #    connection's setup was owed, for this same request;
                #  * the row is the durable journal's and lists no order (the
                #    in-memory journal is in force for an id it holds: a claim
                #    or a reservation that could not be written durably, where
                #    "no order here" is not "nothing was sent");
                #  * the request is an exit by its direction NOW - the
                #    positions have been read by a setup, or were held all
                #    along.
                # Everything else - an opening, a request that still cannot
                # be told from one, a refusal made in any other state - is
                # the stored refusal, as before. The row is claimed again
                # with the journal's own two writes for a refusal that may be
                # asked again (RETRYABLE, then the claim), under the order
                # lock this wrapper holds; a journal that cannot be written
                # leaves the stored refusal standing.
                remembered = getattr(self, '_setup_owed_refusals', None)
                is_exit = getattr(self, '_request_is_an_exit_by_direction', None)
                if (not remembered or remembered.get(intent_id) != fingerprint or journal is emergency
                        or prior['orders'] or not callable(is_exit) or is_exit(bound.arguments) is not True):
                    return False
                try:
                    await asyncio.to_thread(journal.finish, intent_id, 'RETRYABLE', prior['error'], prior['outcome'])
                    # The row holds RETRYABLE from here on. When the claim
                    # that follows is not made, the refusal is replayed below
                    # and states that status, not the REJECTED it was read
                    # with (the reply states what the journal holds, BUG-180).
                    row_left_as['status'] = 'RETRYABLE'
                    again = await asyncio.to_thread(journal.claim, intent_id, fingerprint, self.ib_account) is True
                except Exception as ex:
                    logging.warning('intent %s was refused while a connection setup was owed and could not be '
                                    'claimed again (%s); the stored refusal stands', intent_id, _named(ex))
                    return False
                if again:
                    remembered.pop(intent_id, None)
                return again

            try:
                emergency = getattr(self, '_emergency_order_journal', None)
                journal = (emergency if emergency is not None and emergency.get(intent_id)
                           else await asyncio.to_thread(self.server_order_journal))
                taken = None
                try:
                    claimed = await asyncio.to_thread(journal.claim, intent_id, fingerprint, self.ib_account)
                except ValueError as reused:
                    # The id is taken, under another checksum or account
                    # ("intent ID reused with a different account or
                    # payload"). Answered below, from what the journal in
                    # force holds under the id (BUG-179).
                    claimed, taken = False, reused
                if not claimed:
                    try:
                        prior = await asyncio.to_thread(journal.get, intent_id)
                    except Exception:
                        if taken is None:
                            raise
                        # What the taken id holds cannot be read, so no order
                        # can be named: the journal's own sentence, as it was
                        # answered before this read was made. Answered UNKNOWN
                        # with no order to reconcile against, a strategy's
                        # close was held for good after ONE storage error -
                        # its stop already cancelled, no exit sent. A plain
                        # refusal is retried on the executor's next pass.
                        return answered_before_any_placement(str(taken))
                    if taken is not None:
                        # A taken id whose record holds a reserved order is an
                        # order that may be working under this very id: the
                        # caller is told to reconcile, with its number, as it
                        # is for the same request sent twice - and not the
                        # plain refusal, which `approve` files as "never
                        # sent". This also covers the record the in-memory
                        # reservation fallback makes (reserve_broker_order
                        # claims it under a fixed label, so every honest
                        # repeat "differs"): it is created together with its
                        # reserved order. The journal's own sentence follows
                        # in brackets: the id IS in use by another request.
                        # Nothing is claimed or sent either way.
                        #
                        # A record that holds NO order keeps the plain refusal
                        # whatever its status - also a claim that has not
                        # ended (CLAIMED, UNKNOWN). Told to reconcile an empty
                        # list, a strategy's close has nothing to reconcile
                        # against and was never sent again, its stop already
                        # cancelled; the plain refusal is retried on the
                        # executor's next pass, as before. Whether an
                        # unfinished claim with no order should hold the
                        # caller is the owner's question.
                        if prior is not None and prior['orders']:
                            return answered_before_any_placement(
                                f'UNKNOWN: intent {intent_id} is already claimed; reconcile reserved broker '
                                f"orders {[leg.get('orderId') for leg in prior['orders']]} ({taken})",
                                filed='UNKNOWN')
                        return answered_before_any_placement(str(taken))
                    if prior and prior['status'] == 'REJECTED' and await reopened_for_an_exit(journal, prior):
                        # Claimed again (the journal has the row CLAIMED): the
                        # request goes on below as a first one does.
                        pass
                    elif prior and prior['status'] == 'REJECTED':
                        # The stored refusal, replayed. It repeats "nothing was
                        # sent" - which the first answer carried - when the
                        # record holds no reserved order and the in-memory
                        # journal holds nothing for the id: the record just
                        # read is then the stored one (the in-memory journal
                        # is the one in force whenever it holds the id). A
                        # replay from the in-memory journal leaves the mark
                        # off: the stored journal may hold an order under the
                        # id that this one never saw. Never set with an order
                        # reserved: told "nothing was sent", a caller is free
                        # to send again.
                        return answered_before_any_placement(
                            prior['error'], not prior['orders'] and journal is not emergency,
                            filed=row_left_as.get('status', 'REJECTED'))
                    else:
                        return answered_before_any_placement(
                            f'UNKNOWN: intent {intent_id} already claimed; reconcile reserved broker orders {prior}',
                            filed='UNKNOWN')
            except ValueError as ex:
                return answered_before_any_placement(str(ex))
            except Exception as ex:
                self._journal_degraded = str(ex)
                if intent_id in getattr(self, '_intents_with_reserved_orders', ()):
                    # The journal that would answer "already claimed" cannot
                    # be asked, and this process itself reserved a broker
                    # order under this id (reserve_broker_order): an order of
                    # this intent is already out, whatever became of it.
                    # Claimed afresh in memory - which has never seen an id
                    # that was claimed durably - the same exit went to the
                    # broker a second time: 10 sold for a request of 5, or a
                    # working stop cancelled and replaced. Nothing is claimed
                    # and nothing is sent; the reply never says "not sent".
                    # An id under which this process reserved nothing (a first
                    # request, a refusal, a DEFERRED or RETRYABLE attempt)
                    # is not remembered and goes on below as before.
                    already_out = SuccessFail.fail(error=(
                        f'UNKNOWN: intent {intent_id} already reserved a broker order in this process and '
                        f'the order journal cannot be asked ({ex}); reconcile reserved broker orders '
                        'before retrying'))
                    already_out.client_intent_id = intent_id
                    already_out.journal_status = 'UNKNOWN'
                    return already_out
                contract = bound.arguments.get('contract')
                action = str(bound.arguments.get('action', ''))
                quantity = bound.arguments.get('quantity', 0)
                if (operation not in {'expressive', 'protective', 'simple'} or contract is None
                        or not self.order_reduces_exposure(contract, action, quantity)):
                    return answered_before_any_placement(f'Cannot durably claim intent {intent_id}: {ex}')
                from trader.data.server_order_journal import EmergencyOrderJournal
                journal = getattr(self, '_emergency_order_journal', None)
                if journal is None:
                    journal = EmergencyOrderJournal()
                    self._emergency_order_journal = journal
                if not journal.claim(intent_id, fingerprint, self.ib_account):
                    return answered_before_any_placement(
                        f'UNKNOWN: emergency intent {intent_id} already claimed; reconcile broker orders',
                        filed='UNKNOWN')
                if operation in {'expressive', 'simple'}:
                    kwargs['allow_open'] = False
                logging.error('DURABILITY DEGRADED: submitting only the reduction for intent %s: %s', intent_id, ex)
            token = _CURRENT_INTENT.set(intent_id)
            # The journal this placement begins with: the durable one, or the
            # in-memory one when the claim itself could only be made there.
            # reserve_broker_order replaces the journal IN FORCE with the
            # in-memory one when an exit's durable reservation cannot be
            # written; both arms below read and finish the one in force, and
            # the exception arm compares it with this one.
            started = journal
            journal_token = _CURRENT_JOURNAL.set(started)
            # What the placement RETURNED, kept for the exception arm: when the
            # journal read or write that follows the send fails, the caller is
            # told which order went out (BUG-185).
            result = None
            try:
                result = await call(*args, **kwargs)
                if isinstance(result, Observable):
                    observable = result
                    result = SuccessFail.success(obj=await observable.pipe(ops.take(1)))
                    outcome = getattr(observable, 'execution_outcome', None)
                    if outcome is not None:
                        result.execution_outcome = outcome
                # A placement that ANSWERED with a failure it caught: when a
                # failed self-check is behind it, that is said (a report; the
                # answer goes on below as it is).
                self._note_failed_self_check(getattr(result, 'exception', None), operation, intent_id)
                journal = _CURRENT_JOURNAL.get()
                reserved = await asyncio.to_thread(journal.get, intent_id)
                outcome = (result.obj if isinstance(result.obj, dict)
                           else getattr(result, 'execution_outcome', None))
                partial = bool(outcome and outcome.get('reduction', {}).get('status') == 'SUBMITTED'
                               and outcome.get('opening', {}).get('status') == 'REJECTED')
                unknown_opening = bool(outcome and outcome.get('opening', {}).get('status') == 'UNKNOWN')
                status = ('UNKNOWN' if unknown_opening else 'PARTIAL' if partial else
                          'SUBMITTED' if result.is_success() else
                          'UNKNOWN' if reserved and reserved['orders'] else
                          'RETRYABLE' if _is_transient_refusal(
                              result.error, getattr(result, 'refusal_class', None)) else 'REJECTED')
                await asyncio.to_thread(journal.finish, intent_id, status, str(result.error or ''), outcome)
                remember_a_refusal_made_while_a_setup_is_owed(status)
                result.client_intent_id = intent_id
                # The status just written, on the reply: its readers take the
                # outcome from here and not from a word of the text (BUG-180).
                result.journal_status = status
                if status == 'UNKNOWN':
                    result.error = f'UNKNOWN: intent {intent_id}: {result.error}'
                elif status in ('REJECTED', 'RETRYABLE') and not (reserved and reserved['orders']):
                    # Authoritative: this intent reserved no broker order, so
                    # nothing was sent. Callers read the flag instead of
                    # guessing from the wording of the refusal.
                    result.not_submitted = True
                return result
            except Exception as ex:
                # The journal in force at this moment, as the arm above reads
                # it: the in-memory one when reserve_broker_order fell back to
                # it. The direct path (mmr buy / sell / close) hands every
                # failure back as a throwing observable, so a direct exit
                # whose send failed always ends here. Read from the journal
                # the placement STARTED with, an exit reserved in memory read
                # as "no order reserved": its durable claim was filed
                # RETRYABLE with no order although order 1 may be at the
                # broker, and after a restart the same intent id was granted
                # and the exit sent a second time (10 sold for a request of
                # 5; BUG-145, BUG-160). Now, as on the approve and standalone
                # paths (owner decision 71: "UNKNOWN reply, claim kept"): the
                # in-memory row is filed UNKNOWN with its order, the reply is
                # UNKNOWN, and the durable claim is left CLAIMED - which is
                # what refuses the same id in every later process.
                #
                # A placement that RAISED: when a failed self-check is behind
                # it, that is said first (a report; nothing below reads it).
                self._note_failed_self_check(ex, operation, intent_id)
                journal = _CURRENT_JOURNAL.get() or started
                try:
                    reserved = await asyncio.to_thread(journal.get, intent_id)
                    status = ('UNKNOWN' if reserved and reserved['orders'] else
                              'RETRYABLE' if _is_transient_refusal(ex) else 'REJECTED')
                    await asyncio.to_thread(journal.finish, intent_id, status, str(ex))
                    remember_a_refusal_made_while_a_setup_is_owed(status)
                except Exception as storage_error:
                    self._journal_degraded = str(storage_error)
                    status = 'UNKNOWN'
                failure = SuccessFail.fail(error=f'{status}: intent {intent_id}: {ex}')
                failure.client_intent_id = intent_id
                failure.journal_status = status
                if status == 'UNKNOWN' and isinstance(result, SuccessFail):
                    # The placement had RETURNED: what raised is the journal
                    # read or write that follows the send. The order numbers
                    # it returned (and the outcome of an order through zero)
                    # were dropped here, and the caller was told 'UNKNOWN:
                    # intent X: database is locked' and not which order
                    # (BUG-185). They are named, in the text and as a field.
                    # The verdict is the one computed above - UNKNOWN - and
                    # the "nothing was sent" mark below is never reached for
                    # it. A placement that RAISED returned nothing and is
                    # answered exactly as before.
                    placed_outcome = (result.obj if isinstance(result.obj, dict)
                                      else getattr(result, 'execution_outcome', None))
                    placed_ids: list = []
                    if isinstance(placed_outcome, dict):
                        for half in placed_outcome.values():
                            if isinstance(half, dict):
                                placed_ids.extend(half.get('order_ids') or [])
                    for trade in (result.obj if isinstance(result.obj, (list, tuple)) else
                                  [] if isinstance(result.obj, dict) else [result.obj]):
                        placed_ids.append(getattr(getattr(trade, 'order', None), 'orderId', None))
                    placed_ids = list(dict.fromkeys(
                        order_id for order_id in placed_ids
                        if isinstance(order_id, int) and not isinstance(order_id, bool) and order_id > 0))
                    if placed_ids:
                        failure.error = f'{failure.error}; broker order id(s) {placed_ids}'
                        failure.broker_order_ids = placed_ids
                    if isinstance(placed_outcome, dict) and 'reduction' in placed_outcome:
                        failure.execution_outcome = placed_outcome
                        if (placed_outcome.get('opening') or {}).get('status') != 'SUBMITTED':
                            failure.error = (f'{failure.error} (the closing part of an order through zero; '
                                             'its opening part is not among them)')
                if (status == 'REJECTED' or (status == 'RETRYABLE' and operation == 'simple')) and journal is started:
                    # "Nothing was sent": the statement the branch above makes
                    # for a refusal that comes back as a result, made here for
                    # a placement that RAISED and whose intent holds no broker
                    # order in the journal that was just read.
                    #
                    # It is made for a REJECTED status on every path, and for
                    # a RETRYABLE one (the words of the refusal carry UNKNOWN:
                    # or DEFERRED:) on the DIRECT path only - operation
                    # 'simple': mmr buy / sell / close. That path hands every
                    # refusal back as a throwing observable, so each one ends
                    # here, where the flag was never set (BUG-30). There the
                    # flag is a report: it words one sentence of the reply
                    # and nothing reads it to decide an order.
                    #
                    # On the approve path ('expressive'), and for a protective
                    # placement, the AutoExecutor READS the flag and files a
                    # flagged attempt REJECTED. That frees an opening's key
                    # (the next BUY signal opens, also inside the cooldown),
                    # stops charging the attempt to the manifest's turnover
                    # caps, and re-arms protective repair. Measured
                    # 2026-12-13 through the real executor and trader: with
                    # the flag set for RETRYABLE on every path, an opening
                    # that raised 'UNKNOWN: competing reduction quantity is
                    # unreadable' was followed by orders that are refused
                    # without it. So a raised RETRYABLE refusal is NOT stated
                    # as never sent on those paths, although the journal
                    # reads the same there as on the direct path: the
                    # executor goes on filing it by its words, UNKNOWN for an
                    # UNKNOWN:-worded one. Whether it should be REJECTED for
                    # the executor is the owner's decision - 'decision
                    # needed: new (the exception arm of the intent wrapper,
                    # review of fix units U19 and U05)'. A REJECTED status
                    # changes nothing the executor does with an approval
                    # (MMR.approve states "never sent" itself for every
                    # server failure whose words carry no 'UNKNOWN:'); a
                    # protective placement that raised in plain words is
                    # filed REJECTED and retried, also where the executor
                    # would have read those words as a transport failure
                    # ('unknown', 'timeout', 'connection').
                    #
                    # Only when the journal that was just read is the one the
                    # intent started with. reserve_broker_order moves an exit
                    # to the in-memory journal when its durable reservation
                    # cannot be written; the durable journal then holds a
                    # claim and no order for this intent, although one was
                    # reserved and may have been sent, and the in-memory row
                    # can read "no order" again once that reservation was
                    # given back. "No order here" is not "nothing was sent"
                    # after such a fallback, and the flag must never say so.
                    failure.not_submitted = True
                return failure
            finally:
                _CURRENT_INTENT.reset(token)
                _CURRENT_JOURNAL.reset(journal_token)

    def server_order_journal(self):
        from trader.data.server_order_journal import ServerOrderJournal
        journal = getattr(self, '_server_order_journal', None)
        if journal is None:
            journal = ServerOrderJournal(self.duckdb_path)
            self._server_order_journal = journal
        return journal

    # Reservation classification --------------------------------------------
    #
    # A reservation is a physical (intent, client, order) identity claimed
    # BEFORE a broker send. Until exact broker evidence retires it, it holds
    # executable capacity on its instrument. The decision of whether a claim
    # is retired, matched to a broker row, or still reserving lives in ONE
    # place, _classify_reservation, and both the capacity sum a close is
    # deferred on (unobserved_reduction_quantity) and the row an operator
    # sees (list_order_reservations) read that verdict. Two implementations
    # of one rule is the shape that produced the flip residual.

    _TERMINAL_STATUSES = frozenset({'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'})
    # A same-session, own-client reservation this young may still have its
    # order-status callback in flight; its absence proves nothing yet.
    _PHANTOM_SETTLE_GRACE_S = 30.0

    async def _load_reservations(self, account: str, include_settled: bool = False) -> tuple[list[dict], Any, Any]:
        """Durable reservation rows (else the complete process cache) merged
        with the emergency journal. Reads stay off the IB loop. Returns
        ``(rows, journal_or_None, emergency_or_None)``; ``journal`` is None
        when the durable read failed and the cache answered.

        A settlement the operator made while the journal could not record it
        (``_pending_operator_settlements``) is written here, by the first
        durable read that succeeds, with its original reason, actor and
        instant. Written or not, its claim is left out of what this returns
        and out of the cache for as long as this process lives; it reserves
        again only after a restart, where nothing remembers the act. The
        wider listing shows it as settled and says where the record is."""
        journal = None
        pending = self.__dict__.setdefault('_pending_operator_settlements', {})
        # Every key that is pending NOW stays out of this read, whether or not
        # its record lands below: the rows are read before that write.
        held_out = dict(pending)
        try:
            journal = await asyncio.to_thread(self.server_order_journal)
            # reservations() is the unsettled read every capacity decision goes
            # through (and the seam tests fail on purpose); the wider listing
            # is operator-only and never feeds the cache.
            if include_settled:
                rows = await asyncio.to_thread(journal.list_reservations, account, True)
            else:
                rows = await asyncio.to_thread(journal.reservations, account)
                rows = [row for row in rows
                        if (row['intent_id'], row['client_id'], row['order_id']) not in held_out]
                self._server_reservation_cache = (account, rows)
            self._reservation_cache_error = ''
            self._journal_recovered()
        except Exception as ex:
            self._reservation_cache_error = str(ex)
            cached = getattr(self, '_server_reservation_cache', None)
            if cached is None or cached[0] != account:
                raise RuntimeError('UNKNOWN: durable competing reduction capacity is unreadable') from ex
            # This is valid only under the documented one-authoritative-
            # Trader-per-account contract: all this process's later reserves
            # update the cache. A new process starts without this proof.
            rows = cached[1]
            logging.warning('durable capacity read failed; using complete process cache: %s', ex)
        if journal is not None:
            for key, entry in held_out.items():
                if entry['writing'] or key not in pending:
                    continue  # another read of this process is writing it: one row, never two
                record = entry['record']
                entry['writing'] = True
                try:
                    await asyncio.to_thread(
                        journal.record_settlement, *key, account=record['account'], reason=record['reason'],
                        actor=record['actor'],
                        evidence=dict(record['evidence'], recorded_in_memory_at=record['settled_at']))
                except Exception as ex:
                    logging.warning('operator settlement of reservation %s is still held in memory only: '
                                    'the order journal could not record it (%s)', key, ex)
                else:
                    pending.pop(key, None)
                    logging.warning('operator settlement of reservation %s, taken in memory at %s, '
                                    'is now recorded in the order journal', key, self._iso(record['settled_at']))
                finally:
                    entry['writing'] = False
        emergency = getattr(self, '_emergency_order_journal', None)
        merged = {(r['intent_id'], r['client_id'], r['order_id']): r for r in rows}
        emergency_rows = [] if emergency is None else (
            emergency.list_reservations(account, True) if include_settled else emergency.reservations(account))
        for row in emergency_rows:
            key = (row['intent_id'], row['client_id'], row['order_id'])
            previous = merged.get(key)
            if previous is not None and any(previous.get(field) != row.get(field)
                                            for field in ('conid', 'action', 'quantity', 'broker_reference')):
                raise RuntimeError('UNKNOWN: conflicting durable and emergency order reservations')
            if previous is not None:
                counts = (previous['leg_count'], row['leg_count'])
                row = dict(row, leg_count=max(counts) if all(counts) else 0)
            merged[key] = row
        for key, entry in held_out.items():
            if not include_settled:
                merged.pop(key, None)
            elif entry['record']['account'] == account:
                # Settled: by its journal row when the write above landed,
                # else by this process's own record (the cache has dropped it).
                merged[key] = dict(merged.get(key) or entry['row'], settled=1,
                                   settlement_pending=key in pending)
        return list(merged.values()), journal, emergency

    def _tracker_rows(self) -> list[dict]:
        """The lifecycle tracker's rows, each saying whether the broker has
        reported its order since the current connection's replay began
        (``observedSinceReplay``). A tracker that cannot say - a stand-in in a
        test - gives its rows without the mark, and a row without the mark is
        read as a live observation."""
        from trader.trading.order_lifecycle import OrderLifecycleTracker
        tracker = getattr(self, 'order_tracker', None)
        if tracker is None:
            return []
        if isinstance(tracker, OrderLifecycleTracker):
            return tracker.marked_snapshot()
        return tracker.snapshot()

    def _broker_view_complete(self) -> bool:
        """Has THIS connection replayed IB's history, with the tracker owing no
        further replay and the socket up? The one statement of it: the
        reservation view, the operator's settlement and execution_snapshot's
        ``broker_view_complete`` all read this (the snapshot's ``complete``
        does not read ``replay_required``)."""
        tracker = getattr(self, 'order_tracker', None)
        return bool(self._history_replayed() and tracker is not None
                    and not tracker.health['replay_required'] and self.client.ib.isConnected())

    def _reservation_view(self, account: str, rows: list[dict]) -> dict:
        """Everything a classification needs besides the claim itself: the
        tracker's observations indexed by reference and by identity, the
        per-reference topology of the claims, whether the broker view is
        complete, and which identities this IB session has handed to
        ``placeOrder`` (None when that cannot be read)."""
        by_reference: dict[str, list[dict]] = {}
        by_identity: dict[tuple, list[dict]] = {}
        for observation in self._tracker_rows():
            if observation.get('account') != account:
                continue
            by_identity.setdefault((observation.get('clientId', 0), observation.get('orderId')), []).append(observation)
            if observation.get('clientIntentId'):
                by_reference.setdefault(observation['clientIntentId'], []).append(observation)
        # A migrated legacy claim records only a physical (clientId, orderId)
        # identity, never its instrument. Once this process has replayed the
        # broker's open orders and available execution history, every working
        # order placed under ITS OWN client id has been observed with that id:
        # a legacy identity of this client that is absent from the view is not
        # working and holds no future executable capacity, whatever it once
        # was. Before that replay completes the absence proves nothing. Another
        # client id's working orders are reported with orderId 0 and can never
        # be matched by identity, so those claims keep deferring.
        broker_view_complete = self._broker_view_complete()
        topology: dict[str, set[tuple]] = {}
        topology_counts: dict[str, list[int]] = {}
        for reservation in rows:
            reference = reservation.get('broker_reference') or reservation['intent_id']
            topology.setdefault(reference, set()).add((reservation['client_id'], reservation['order_id']))
            topology_counts.setdefault(reference, []).append(reservation['leg_count'])
        # Identities ib_async has seen this session (placeOrder records the
        # Trade before the wire send) plus our own receipts. Unreadable is
        # None, and None never certifies a phantom.
        session_identities: Optional[set[tuple]] = None
        try:
            identities = {(t.order.clientId, t.order.orderId) for t in self.client.ib.trades()}
            identities |= {(t.order.clientId, t.order.orderId) for t in self._live_submitted_trades()}
            session_identities = identities
        except Exception:
            session_identities = None
        return dict(by_reference=by_reference, by_identity=by_identity, topology=topology,
                    topology_counts=topology_counts, broker_view_complete=broker_view_complete,
                    own_client_id=getattr(self, 'trading_runtime_ib_client_id', None),
                    session_identities=session_identities,
                    replay_completed_epoch=getattr(self, '_execution_replay_completed_epoch', None),
                    now=time.time())

    def _is_unobserved_own_session_send(self, reservation: dict, identity_rows: list,
                                        related_rows: list, view: dict) -> bool:
        """The narrow case in which absence IS evidence: a normally scoped
        claim under THIS client id, reserved in the CURRENT IB session after
        this process's broker replay completed, that the tracker has never
        seen under any identity, that ib_async never handed to placeOrder,
        and that is old enough for its status callback to have arrived. Had
        the send reached IB, this session would have received orderStatus
        for it. Anything predating the replay, or from another session, or
        from another client, or whose provenance cannot be read, is left to
        exact broker evidence."""
        if reservation.get('conid') is None or identity_rows or related_rows:
            return False
        if not view['broker_view_complete'] or reservation['client_id'] != view['own_client_id']:
            return False
        session = view['session_identities']
        if session is None or (reservation['client_id'], reservation['order_id']) in session:
            return False
        reserved_at = reservation.get('reserved_at')
        completed = view['replay_completed_epoch']
        if (not isinstance(reserved_at, (int, float)) or isinstance(reserved_at, bool)
                or not math.isfinite(reserved_at) or reserved_at <= 0
                or not isinstance(completed, (int, float)) or isinstance(completed, bool)
                or not math.isfinite(completed)):
            return False
        if reserved_at < completed:
            return False  # predates this session's replay: IB's bounded history decides, not absence
        return view['now'] - reserved_at >= self._PHANTOM_SETTLE_GRACE_S

    def _classify_reservation(self, reservation: dict, view: dict) -> dict:
        """One verdict for one physical claim. Pure with respect to storage.

        ``settle`` means broker evidence (or, narrowly, its proven absence)
        retires the claim; ``settle_reason`` says which rule. ``scope_error``
        is set when a legacy claim's instrument or direction cannot be proven,
        which defers every reduction until replay completes. Otherwise the
        claim's scope (``conid``, ``side``, ``quantity``) and the single
        unambiguous tracker ``observation`` (or None) are returned for the
        capacity arithmetic in ``_reserved_quantity``.
        """
        client_id, order_id = reservation['client_id'], reservation['order_id']
        reference = reservation.get('broker_reference') or reservation['intent_id']
        candidates = view['by_reference'].get(reference, [])
        matching = [row for row in candidates if row.get('clientId') == client_id
                    and row.get('orderId') == order_id]
        if (not matching and len(view['topology'][reference]) == 1
                and all(count == 1 for count in view['topology_counts'][reference]) and len(candidates) == 1):
            row = candidates[0]
            if (row.get('orderId') == 0 and row.get('permId', 0) > 0
                    and row.get('clientId') in (0, client_id)):
                matching = [row]
        observation = matching[0] if len(matching) == 1 and not matching[0].get('identityAmbiguous', False) else None
        conid, side, quantity = (reservation.get('conid'), reservation.get('action'), reservation.get('quantity'))
        identity_rows = view['by_identity'].get((client_id, order_id), [])
        verdict = dict(physical_key=(reference, client_id, order_id), reference=reference,
                       observation=None, conid=conid, side=side, quantity=quantity,
                       settle=False, settle_reason=None, scope_error=None)
        if observation is None and conid is None:
            # Legacy claim: the only evidence is its physical identity, and
            # legacy orderRefs need not carry the intent reference, so
            # look the identity up directly rather than by reference.
            if len(identity_rows) == 1 and not identity_rows[0].get('identityAmbiguous', False):
                observation = identity_rows[0]
            elif not identity_rows and view['broker_view_complete'] and client_id == view['own_client_id']:
                verdict.update(settle=True, settle_reason='legacy-own-client-absent-after-replay')
                return verdict
        if observation is not None and (conid is not None and observation.get('conId') != conid
                                         or side is not None and observation.get('action') != side):
            observation = None  # a contradictory row cannot release this physical claim
        verdict['observation'] = observation
        if (observation is not None and observation.get('fillQuantityKnown') is True
                and observation.get('status') in self._TERMINAL_STATUSES):
            verdict.update(settle=True, settle_reason='terminal-known-fill')
            return verdict
        if observation is None and conid is not None:
            related = [row for row in candidates if row.get('orderId') in (0, order_id)]
            if self._is_unobserved_own_session_send(reservation, identity_rows, related, view):
                verdict.update(settle=True, settle_reason='phantom-own-session')
                return verdict
        # For a legacy reservation, only the exact broker row can supply
        # scope/quantity. The migration itself supplies none of these.
        if conid is None and observation is not None:
            conid, side, quantity = (observation.get('conId'), observation.get('action'), observation.get('totalQuantity'))
            verdict.update(conid=conid, side=side, quantity=quantity)
        if (not isinstance(conid, int) or isinstance(conid, bool) or conid <= 0
                or side not in {'BUY', 'SELL'}):
            verdict['scope_error'] = (
                'UNKNOWN: legacy competing order has no proven instrument or direction '
                f'(intent {reservation["intent_id"]}, client {client_id}, order {order_id}); '
                'deferring until the broker open-order and execution replay completes')
        return verdict

    def _reserved_quantity(self, verdict: dict, visible: dict) -> float:
        """Executable capacity a classified, still-open claim reserves, net of
        the confirmed fills and the visible working remainder of its own
        broker row. Raises ``RuntimeError('UNKNOWN: ...')`` when a quantity
        it needs cannot be read."""
        quantity = verdict['quantity']
        observation = verdict['observation']
        if (not isinstance(quantity, (int, float)) or isinstance(quantity, bool)
                or not math.isfinite(quantity) or not 0 < quantity < UNSET_DOUBLE):
            raise RuntimeError('UNKNOWN: competing order quantity is unavailable')
        reserve = float(quantity)
        if observation is not None and observation.get('status') != 'Unknown':
            filled = observation.get('filled')
            if (not isinstance(filled, (int, float)) or isinstance(filled, bool)
                    or not math.isfinite(filled) or filled < 0 or filled >= UNSET_DOUBLE):
                raise RuntimeError('UNKNOWN: competing cumulative fill quantity is unreadable')
            reserve = max(0.0, reserve - filled - visible.get(verdict['physical_key'], 0.0))
        return reserve

    def _visible_working(self, contract: Contract, action: str) -> dict:
        return {(split_order_reference(trade.order.orderRef)[1], trade.order.clientId, trade.order.orderId):
                _working_reduction_quantity(trade)
                for trade in self.working_trades(contract) if trade.order.action == action}

    async def unobserved_reduction_quantity(self, contract: Contract, action: str) -> float:
        """Capacity of attempted orders absent from the live Trade collection.

        A complete open-order read cannot prove that an older unknown send
        never executed. Only exact broker final-quantity evidence retires a
        claim — plus one narrow, audited exception: a claim under this client
        id, reserved in the current IB session after replay, that neither the
        tracker nor ib_async has ever seen (see _is_unobserved_own_session_send).
        Reads/writes of the indexed active claims stay off the IB loop.
        """
        account = self.ib_account
        rows, journal, emergency = await self._load_reservations(account)
        view = self._reservation_view(account, rows)
        visible = self._visible_working(contract, action)
        settled: list[tuple] = []
        phantoms: list[tuple[tuple, dict, dict]] = []
        missing: dict[tuple, float] = {}
        detail: list[dict] = []

        def count(key: tuple, reservation: dict, verdict: dict, release_unrecorded: str = '') -> None:
            if verdict['conid'] != contract.conId or verdict['side'] != action:
                return
            reserve = self._reserved_quantity(verdict, visible)
            # A verified in-place modification preserves the original broker
            # reference and physical ID. Parent claims are not extra orders.
            physical_key = verdict['physical_key']
            missing[physical_key] = max(missing.get(physical_key, 0.0), reserve)
            if reserve > 0:
                item = dict(intent_id=reservation['intent_id'], client_id=reservation['client_id'],
                            order_id=reservation['order_id'], quantity=reserve)
                if release_unrecorded:
                    # Only its absence would release this claim, and the record
                    # of that release was not written: it reserves, and the
                    # reduction coordinator makes an exit that does not fit
                    # beside it wait whole (owner's answer of 2026-12-15).
                    item['release_unrecorded'] = release_unrecorded
                elif self._journal_only(verdict['observation']):
                    # Nothing automatic (decision 1): it reserves as it always
                    # did. It is only SAID that the broker has not reported it.
                    item['journal_only'] = True
                    self._warn_journal_only_claim(key, reservation, reserve)
                detail.append(item)

        for reservation in rows:
            key = (reservation['intent_id'], reservation['client_id'], reservation['order_id'])
            verdict = self._classify_reservation(reservation, view)
            if verdict['settle']:
                if verdict['settle_reason'] == 'phantom-own-session':
                    phantoms.append((key, reservation, verdict))
                else:
                    settled.append(key)
                continue
            if verdict['scope_error']:
                raise RuntimeError(verdict['scope_error'])
            count(key, reservation, verdict)
        # What this evaluation answers with every claim of the loop below
        # released: the sum before a claim held for want of its record was
        # counted in. The reduction coordinator sizes by it once it has
        # cancelled the caller's own reductions (see its second evaluation).
        beside_unrecorded = sum(missing.values())
        for key, reservation, verdict in phantoms:
            # Absence-as-evidence is retired DURABLY with its reason, or not at
            # all: an in-memory-only release would come back after a restart
            # and, worse, would have let a close through in between. So the
            # record is attempted BEFORE the claim's capacity is decided, and a
            # claim whose record was not written reserves on this evaluation
            # like any unsettled claim (BUG-38, decision 17b).
            unwritten = 'the order journal cannot be reached'
            if journal is not None:
                evidence = dict(rule='phantom-own-session', reserved_at=reservation.get('reserved_at'),
                                replay_completed_epoch=view['replay_completed_epoch'],
                                client_id=view['own_client_id'], boot_id=_BOOT_ID)
                try:
                    await asyncio.to_thread(
                        journal.record_settlement, *key, account=account, actor='trader_service:automatic',
                        reason='unconfirmed own-client send in the current IB session, after broker replay, '
                               'never observed by the lifecycle tracker or ib_async; it did not reach IB',
                        evidence=evidence)
                    unwritten = ''
                except Exception as ex:
                    logging.warning('could not persist phantom reservation settlement %s: %s', key, ex)
                    unwritten = str(ex) or type(ex).__name__
            if unwritten:
                logging.warning('reservation intent %s client %s order %s (%s %s x %s) stays reserved: only its '
                                'absence from the broker would release it, and the record of that release was '
                                'not written (%s)', key[0], key[1], key[2], reservation.get('action'),
                                reservation.get('conid'), reservation.get('quantity'), unwritten)
                count(key, reservation, verdict, release_unrecorded=unwritten)
                continue
            logging.warning('RESERVATION SETTLED automatically: intent %s client %s order %s (%s %s x %s) '
                            'was reserved this session after replay and never observed; releasing its capacity',
                            key[0], key[1], key[2], reservation.get('action'), reservation.get('conid'),
                            reservation.get('quantity'))
            settled.append(key)
        if settled:
            # Keep the source claim/audit intact. This index records only the
            # authoritative retirement of its executable capacity.
            evidence_based = [key for key in settled if key not in {k for k, _, _ in phantoms}]
            if journal is not None and evidence_based:
                try:
                    await asyncio.to_thread(journal.settle_reservations, evidence_based)
                except Exception as ex:
                    logging.warning('could not persist terminal reduction capacity: %s', ex)
            if emergency is not None:
                emergency.settle_reservations(settled)
            keys = set(settled)
            cached = getattr(self, '_server_reservation_cache', None)
            if cached is not None and cached[0] == account:
                cached[1][:] = [row for row in cached[1]
                                if (row['intent_id'], row['client_id'], row['order_id']) not in keys]
        total = sum(missing.values())
        if not math.isfinite(total):
            raise RuntimeError('UNKNOWN: competing reduction capacity overflow')
        # Last, with no await between this and the return: the coordinator
        # reads the detail of THIS evaluation straight after the call.
        self._unobserved_reservation_detail = detail
        self._unobserved_beside_unrecorded = float(beside_unrecorded)
        self._note_releases_held_unrecorded(account, detail)
        return total

    def _note_releases_held_unrecorded(self, account: str, detail: list) -> None:
        """Remember, for the reservation listing and the pulse's count, the
        claims ``detail`` says were kept reserved because the record of their
        release could not be written (``_releases_held_unrecorded``).

        In memory only, no await, and it never raises: it is called where an
        evaluation of a reduction has its answer, and a report's memory must
        not cost an exit that answer. Nothing is decided on it."""
        try:
            held = self.__dict__.setdefault('_releases_held_unrecorded', {}).setdefault(account, {})
            for item in detail or ():
                if isinstance(item, dict) and item.get('release_unrecorded'):
                    held[(item.get('intent_id'), item.get('client_id'), item.get('order_id'))] = dict(item)
        except Exception as ex:
            logging.warning('could not note the reservations whose release was not recorded (%s: %s); '
                            '`mmr reservations` may list one as retired on next evaluation',
                            type(ex).__name__, ex)

    def _warn_journal_only_claim(self, key: tuple, reservation: dict, reserve: float) -> None:
        """One WARNING per claim per connection for a reservation held by a
        journal row the broker has not reported on this connection."""
        ib = self.client.ib
        warned_ib, warned = self.__dict__.get('_journal_only_claims_warned', (None, set()))
        if warned_ib is not ib:
            warned = set()
        if key in warned:
            return
        warned.add(key)
        self._journal_only_claims_warned = (ib, warned)
        logging.warning(
            'reservation intent %s client %s order %s (%s %s x %s) reserves %g on the word of a %s. '
            'Nothing releases it automatically. If the order has ended (`mmr orders`, `mmr trades`), '
            'release it with `mmr reservations settle %s %s %s --reason "..." --attest`',
            key[0], key[1], key[2], reservation.get('action'), reservation.get('conid'),
            reservation.get('quantity'), reserve, reservation_release.JOURNAL_ONLY_NOTE,
            key[0], key[1], key[2])

    @staticmethod
    def _iso(epoch: Any) -> Optional[str]:
        if not isinstance(epoch, (int, float)) or isinstance(epoch, bool) or not math.isfinite(epoch):
            return None
        return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).isoformat()

    @staticmethod
    def _observation_summary(observation: Optional[dict]) -> Optional[dict]:
        if observation is None:
            return None
        return {field: observation.get(field) for field in (
            'status', 'brokerStatus', 'filled', 'remaining', 'fillQuantityKnown', 'totalQuantity',
            'permId', 'clientId', 'orderId', 'conId', 'action', 'clientIntentId', 'identityAmbiguous',
            'observedSinceReplay')}

    @staticmethod
    def _journal_only(observation: Optional[dict]) -> bool:
        """Is this tracker row known from the journal only - hydrated at start,
        or last reported before the current connection's replay began? A row
        that does not carry the mark is read as a live observation."""
        return observation is not None and observation.get('observedSinceReplay') is False

    def _settlement_observations(self, target: dict, view: dict) -> tuple[dict, list[dict]]:
        """The verdict for one reservation and every tracker row that matches
        its identity (by client and order id, or by reference with no order
        id): what the operator's settlement is judged against."""
        verdict = self._classify_reservation(target, view)
        client_id, order_id = target['client_id'], target['order_id']
        observations = list(view['by_identity'].get((client_id, order_id), []))
        observations += [row for row in view['by_reference'].get(verdict['reference'], [])
                         if row.get('orderId') in (0, order_id) and row not in observations]
        return verdict, observations

    async def _open_order_read_for_release(self, key: tuple) -> Optional[dict]:
        """The open-order read the operator's settlement of a JOURNAL-ONLY
        reservation rests on, made before the order lock is taken (a placement
        never waits for it). None when the target's observations are not all
        journal-only: the act then needs no read and is judged as it always
        was. Otherwise the bounded read execution_snapshot makes, every Trade
        handed to the tracker - an order the broker lists becomes a live
        observation and refuses the act - and whether it succeeded, on which
        connection."""
        account = self.ib_account
        try:
            rows, _journal, _emergency = await self._load_reservations(account)
        except RuntimeError:
            return None     # the act itself answers for an unreadable ledger
        target = next((r for r in rows if (r['intent_id'], r['client_id'], r['order_id']) == key), None)
        if target is None:
            return None
        _verdict, observations = self._settlement_observations(target, self._reservation_view(account, rows))
        if not observations or not all(self._journal_only(row) for row in observations):
            return None
        ib = self.client.ib
        tracker = getattr(self, 'order_tracker', None)
        read: dict = dict(ib=ib, ok=False, error='', listed=0, at=None)
        try:
            fresh_trades = await single_flight(ib, 'openOrders', ib.reqOpenOrdersAsync, 5.0)
            if tracker is not None:
                for trade in fresh_trades:
                    tracker.on_trade(trade)
            read.update(ok=bool(ib.isConnected()), listed=len(fresh_trades), at=time.time())
            if not read['ok']:
                read['error'] = 'IB disconnected during the read'
        except Exception as ex:
            read['error'] = _named(ex)
            logging.warning('open-order read for the release of reservation %s failed: %s', key, read['error'])
        return read

    def _judged_reservations(self, account: str, rows: list[dict]) -> list[tuple]:
        """Whether each of ``rows`` holds exit capacity NOW, in the order given:
        ``(verdict, blocking, reserved_quantity, note)`` per row.

        THE one judgement of "blocking". The operator's listing
        (``list_order_reservations``) shows it row by row, and the pulse and
        ``status()`` count it (``_unsettled_reservation_count``); both call
        this, so the number and the list cannot come apart. It is the
        classification the reduction coordinator uses
        (``_classify_reservation``, ``_reserved_quantity``), read and never
        acted on: nothing is settled, written or awaited here.

        Not blocking: a row already settled; a row the classifier will retire
        at the next evaluation (its order ended with a known fill, or it is a
        send this session provably never made); a row matched to a working
        order that reserves nothing beside it. Blocking: a row that reserves
        executable capacity, a row whose instrument or direction cannot be
        proven, a row whose working orders or quantities cannot be read -
        unreadable defers an exit, exactly as the coordinator does - and a
        row an evaluation kept reserved because the record of its release
        could not be written (it was listed as "retired on next evaluation"
        while it held the exit that had just been deferred). That last kind
        stays blocking, whatever reduction is evaluated next, for as long as
        the claim is among the account's unsettled rows and only its absence
        would release it: the record that is written, or the operator's
        settlement, takes the row away."""
        view = self._reservation_view(account, rows)
        visible_cache: dict[tuple, Any] = {}
        # The claims an evaluation of a reduction kept reserved because the
        # record of their release was not written. The evaluation notes them
        # (_note_releases_held_unrecorded); the last evaluation's own detail
        # is read here as well, for a Trader whose detail was set another
        # way. The classifier still says "will be retired" for them, and so
        # they will be - by an evaluation that can write the record. This
        # memory is the only thing written here, and only this report reads it.
        held_unrecorded = self.__dict__.setdefault('_releases_held_unrecorded', {}).setdefault(account, {})
        if account == getattr(self, 'ib_account', None):
            for item in (getattr(self, '_unobserved_reservation_detail', None) or ()):
                if isinstance(item, dict) and item.get('release_unrecorded'):
                    held_unrecorded[(item.get('intent_id'), item.get('client_id'), item.get('order_id'))] = item
        still_held: set = set()
        judged = []
        for reservation in rows:
            key = (reservation['intent_id'], reservation['client_id'], reservation['order_id'])
            verdict = self._classify_reservation(reservation, view)
            blocking = False
            reserved: Optional[float] = None
            note: Optional[str] = None
            if reservation.get('settlement_pending'):
                note = 'settled by the operator in memory; not yet in the journal'
            elif reservation.get('settled'):
                note = 'settled'
            elif (verdict['settle'] and verdict['settle_reason'] == 'phantom-own-session'
                  and key in held_unrecorded):
                # Only its absence would release this claim, and an
                # evaluation could not write the record of that release: it
                # reserved there, an exit that did not fit beside it waited,
                # and it does so again until an evaluation can write.
                item = held_unrecorded[key]
                still_held.add(key)
                blocking = True
                reserved = item.get('quantity')
                note = ('reserving executable capacity: only its absence from the broker would release it, and '
                        f'the record of that release could not be written ({item["release_unrecorded"]}); '
                        'the next evaluation that can write it retires the claim')
            elif verdict['settle']:
                note = f'retired on next evaluation: {verdict["settle_reason"]}'
            elif verdict['scope_error']:
                blocking = True
                note = verdict['scope_error']
            else:
                scope = (verdict['conid'], verdict['side'])
                try:
                    if scope not in visible_cache:
                        visible_cache[scope] = self._visible_working(Contract(conId=int(scope[0])), str(scope[1]))
                    visible = visible_cache[scope]
                    if isinstance(visible, Exception):
                        raise visible
                    reserved = self._reserved_quantity(verdict, visible)
                    blocking = reserved > 0
                    note = 'reserving executable capacity' if blocking else 'matched to a broker observation'
                    if blocking and self._journal_only(verdict['observation']):
                        note = (f'reserving executable capacity: {reservation_release.JOURNAL_ONLY_NOTE}. '
                                'Nothing releases it automatically; if the order has ended, the operator '
                                'releases it with `mmr reservations settle` and --attest')
                except Exception as ex:
                    visible_cache.setdefault(scope, ex)
                    blocking = True  # unreadable defers, exactly as the coordinator does
                    note = str(ex)
            judged.append((verdict, blocking, reserved, note))
        # A claim that is no longer among these rows as one only its absence
        # would release - its record was written, the operator settled it, the
        # broker reported it after all - is forgotten: it is judged as any
        # other row from here on.
        for key in [key for key in held_unrecorded if key not in still_held]:
            del held_unrecorded[key]
        return judged

    async def list_order_reservations(self, account: Optional[str] = None,
                                      include_settled: bool = False) -> list[dict]:
        """Operator view of the physical reservation ledger.

        Each row carries the claim, the matching tracker observation (or
        None), and ``blocking``: whether it currently reserves executable
        capacity on its instrument, computed by the SAME classification the
        reduction coordinator uses. A blocking row with ``observation`` None
        is the phantom-send signature. It settles nothing itself; like every
        reservation read, it is where a settlement the operator made while
        the journal was down gets written once the journal answers. Until
        then such a claim is listed (with ``include_settled``) as settled,
        with a note saying the record is in memory.

        The rows are listed oldest first: by the time the order number was
        reserved (``reserved_at``), then request id, client id and order
        number; a row that carries no such time (it is older than the column)
        comes before every row that does, by the same ids. They are put in
        order HERE, after everything has been computed on the rows as loaded:
        the journal's query states no order (its rows come back by request
        id, a random string) and is left alone, because the capacity read
        every reduction is judged on goes through it, and the rows held in
        memory during a journal outage are merged in after it anyway.
        """
        account = account or self.ib_account
        rows, _journal, _emergency = await self._load_reservations(account, include_settled)
        result = []
        for reservation, (verdict, blocking, reserved, note) in zip(rows, self._judged_reservations(account, rows)):
            result.append(dict(
                intent_id=reservation['intent_id'], client_id=reservation['client_id'],
                order_id=reservation['order_id'], account=reservation.get('account', account),
                conid=verdict['conid'], action=verdict['side'], quantity=verdict['quantity'],
                is_exit=None if reservation.get('is_exit') is None else bool(reservation.get('is_exit')),
                broker_reference=reservation.get('broker_reference') or reservation['intent_id'],
                created=self._iso(reservation.get('created_at')),
                reserved_at=self._iso(reservation.get('reserved_at')),
                intent_status=reservation.get('intent_status'),
                leg_count=reservation.get('leg_count'),
                settled=bool(reservation.get('settled')),
                observation=self._observation_summary(verdict['observation']),
                blocking=blocking, reserved_quantity=reserved, note=note))

        def by_number(value: Any) -> tuple:
            return (0, value, '') if isinstance(value, int) else (1, 0, str(value))

        def oldest_first(index: int) -> tuple:
            row = rows[index]
            at = row.get('reserved_at')
            dated = isinstance(at, (int, float)) and not isinstance(at, bool) and math.isfinite(at)
            return (dated, at if dated else 0.0, str(row['intent_id']),
                    by_number(row['client_id']), by_number(row['order_id']))

        return [result[index] for index in sorted(range(len(rows)), key=oldest_first)]

    async def settle_order_reservation(self, intent_id: str, client_id: int, order_id: int,
                                       reason: str) -> dict:
        """Explicit operator retirement of a reservation that has NO broker
        observation. Never invoked automatically. Refused while the broker
        view is incomplete, or while any tracker observation, session trade
        or working order matches the identity. It is NOT refused for want of
        a durable write: while the order journal cannot be read or written
        the settlement is taken in memory (``durable: False`` in the reply,
        the journal's reason in ``evidence['journal_error']``, a WARNING),
        holds for this process, and is written by the first reservation read
        that succeeds. Serialized with placements so it cannot race a
        capacity evaluation."""
        if not isinstance(reason, str) or not reason.strip():
            return {'settled': False, 'error': 'a non-empty reason is required'}
        try:
            client_id, order_id = int(client_id), int(order_id)
        except (TypeError, ValueError):
            return {'settled': False, 'error': 'client_id and order_id must be integers'}
        key = (str(intent_id), client_id, order_id)
        # For a reservation known from the journal only, this connection's
        # open orders are read first - outside the order lock.
        read = await self._open_order_read_for_release(key)
        async with self.serialized_orders():
            account = self.ib_account
            try:
                rows, journal, emergency = await self._load_reservations(account)
            except RuntimeError as ex:
                return {'settled': False, 'error': str(ex)}
            target = next((r for r in rows if (r['intent_id'], r['client_id'], r['order_id']) == key), None)
            if target is None:
                return {'settled': False,
                        'error': f'no unsettled reservation intent={key[0]} client={key[1]} order={key[2]} '
                                 f'for account {account}'}
            # A fresh view, AFTER the read above was fed to the tracker: an
            # order that read listed is a live observation here.
            view = self._reservation_view(account, rows)
            verdict, observations = self._settlement_observations(target, view)
            restored = [row for row in observations if self._journal_only(row)]
            session = view['session_identities']
            # The read counts only for the connection it was made on.
            open_orders_read = bool(read is not None and read['ok'] and read['ib'] is self.client.ib)

            def judged(working_order_matches: bool) -> Optional[str]:
                return reservation_release.operator_settlement_refusal(
                    view_complete=bool(view['broker_view_complete']),
                    verdict_settles=bool(verdict['settle']),
                    live_observations=len(observations) - len(restored),
                    restored_observations=len(restored),
                    own_client=client_id == view['own_client_id'],
                    open_orders_read=open_orders_read,
                    session_holds_identity=session is not None and (client_id, order_id) in session,
                    working_order_matches=working_order_matches)

            # Every refusal that needs no further read comes first, in the
            # order it always had; the working-order read is made only for an
            # act nothing else refuses, and the decision is then taken on all
            # of it.
            conid = verdict['conid']
            working: list = []
            why = judged(False)
            if why is None and isinstance(conid, int) and not isinstance(conid, bool) and conid > 0:
                try:
                    working = [t for t in self.working_trades(Contract(conId=conid))
                               if (t.order.clientId, t.order.orderId) == (client_id, order_id)]
                except WorkingOrdersUnreadableError as ex:
                    return {'settled': False, 'error': f'refused: {ex}'}
                why = judged(bool(working))
            if why == reservation_release.VIEW_INCOMPLETE:
                return {'settled': False,
                        'error': 'refused: broker view incomplete (execution replay pending or IB disconnected); '
                                 'retry after replay completes'}
            if why == reservation_release.EVIDENCE_MATCHES:
                return {'settled': False,
                        'error': 'refused: broker evidence matches this identity '
                                 f'({", ".join(str(o.get("status")) for o in observations)}); '
                                 'only exact broker final-quantity evidence can retire it',
                        'observation': [self._observation_summary(o) for o in observations]}
            if why == reservation_release.OPEN_ORDERS_UNREAD:
                detail = str((read or {}).get('error') or '')
                return {'settled': False,
                        'error': "refused: this connection's open orders could not be read"
                                 + (f' ({detail})' if detail else '')
                                 + '; the order is known from the journal only and is released once an '
                                   'open-order read of this connection succeeds and does not list it - retry',
                        'observation': [self._observation_summary(o) for o in observations]}
            if why == reservation_release.SESSION_HOLDS:
                return {'settled': False,
                        'error': 'refused: ib_async handed this identity to placeOrder in the current session'}
            if why == reservation_release.WORKING_ORDER_MATCHES:
                return {'settled': False,
                        'error': f'refused: a working broker order matches this identity '
                                 f'({working[0].orderStatus.status})'}
            if why is not None:
                return {'settled': False, 'error': f'refused: {why}'}
            evidence = dict(rule='operator', broker_view_complete=True, boot_id=_BOOT_ID,
                            conid=conid, action=verdict['side'], quantity=verdict['quantity'],
                            reserved_at=target.get('reserved_at'), created_at=target.get('created_at'))
            if restored:
                # The act rests on a journal row and on two reads of this
                # connection that did not list its order: name all three.
                evidence.update(
                    journal_only=True,
                    restored_observations=[dict(self._observation_summary(row) or {},
                                                identity=row.get('identity'),
                                                observed_at=row.get('observed_at')) for row in restored],
                    restored_identities=sorted(str(row.get('identity')) for row in restored
                                               if row.get('identity')),
                    execution_replay_completed_at=getattr(self, '_execution_replay_completed_at', None),
                    open_orders_read=dict(at=self._iso((read or {}).get('at')),
                                          listed=(read or {}).get('listed')))
            # Every refusal is above this line. From here the operator's
            # attested act stands: in the journal when it can be written,
            # else in this process, to be written by the first reservation
            # read that succeeds (_load_reservations). An exit the claim was
            # deferring does not wait for the journal.
            unwritten = ''
            record: dict = {}
            if journal is None:
                unwritten = (getattr(self, '_reservation_cache_error', '')
                             or 'the order journal cannot be reached')
            else:
                try:
                    record = await asyncio.to_thread(
                        journal.record_settlement, *key, account=account, reason=reason,
                        actor='operator', evidence=evidence)
                except Exception as ex:
                    self._journal_degraded = str(ex)
                    unwritten = str(ex) or type(ex).__name__
            if unwritten:
                record = dict(intent_id=key[0], client_id=key[1], order_id=key[2], account=account,
                              reason=reason.strip(), actor='operator',
                              evidence=dict(evidence, journal_error=unwritten), settled_at=time.time())
                self.__dict__.setdefault('_pending_operator_settlements', {})[key] = dict(
                    record=dict(record), row=dict(target), writing=False)
                logging.warning('RESERVATION SETTLED by operator IN MEMORY ONLY: intent %s client %s order %s: '
                                'the order journal could not record it (%s). It holds for this process and is '
                                'written when the journal answers; after a restart before that, the claim '
                                'reserves again', key[0], key[1], key[2], unwritten)
            if emergency is not None:
                emergency.settle_reservations([key])
            cached = getattr(self, '_server_reservation_cache', None)
            if cached is not None and cached[0] == account:
                cached[1][:] = [row for row in cached[1]
                                if (row['intent_id'], row['client_id'], row['order_id']) != key]
            self._unobserved_reservation_detail = [
                item for item in getattr(self, '_unobserved_reservation_detail', [])
                if (item['intent_id'], item['client_id'], item['order_id']) != key]
            logging.warning('RESERVATION SETTLED by operator: intent %s client %s order %s (%s %s x %s): %s',
                            key[0], key[1], key[2], verdict['side'], conid, verdict['quantity'], reason.strip())
            await self._mirror_audit_event(
                'RESERVATION_SETTLED', strategy_name=record['actor'],
                conid=conid, action=verdict['side'], quantity=verdict['quantity'], order_id=record['order_id'],
                metadata={'intent_id': record['intent_id'], 'client_id': record['client_id'],
                          'account': record['account'], 'reason': record['reason'],
                          'evidence': record.get('evidence', {}), 'settled_at': record['settled_at']})
            record['settled_at'] = self._iso(record['settled_at'])
            return {'settled': True, 'durable': not unwritten, **record,
                    'observation': [self._observation_summary(row) for row in restored] or None}

    async def _mirror_audit_event(self, event_type_name: str, *, strategy_name: str, conid: Any = 0,
                                  action: Any = '', quantity: Any = 0.0, order_id: Any = 0,
                                  metadata: Optional[dict] = None) -> None:
        """Mirror an operator/automatic audit record into the DuckDB event
        store when its vocabulary has the named EventType. The durable record
        already exists where the act happened (execution journal, marker
        file); this is the cross-service trail. Writing an event type the
        store cannot read back would poison every unfiltered query, so an
        unknown name is logged and skipped rather than coerced."""
        store = getattr(self, 'event_store', None)
        event_type = getattr(EventType, event_type_name, None)
        if event_type is None:
            logging.info('EventType.%s is not defined; audit record kept at its source only', event_type_name)
            return
        if store is None:
            return
        try:
            event = TradingEvent(
                event_type=event_type, timestamp=dt.datetime.now(), strategy_name=strategy_name,
                conid=int(conid) if isinstance(conid, int) and not isinstance(conid, bool) else 0,
                action=str(action or ''),
                quantity=float(quantity) if isinstance(quantity, (int, float)) and not isinstance(quantity, bool) else 0.0,
                order_id=int(order_id) if isinstance(order_id, int) and not isinstance(order_id, bool) else 0,
                metadata=metadata or {})
            await asyncio.to_thread(store.append, event)
        except Exception as ex:
            logging.warning('%s audit event not mirrored to the event store: %s', event_type_name, ex)

    def _cache_broker_reservation(self, intent_id: str, order: Order, contract: Optional[Contract],
                                   is_exit: bool, broker_reference: str) -> None:
        cached = getattr(self, '_server_reservation_cache', None)
        if cached is None or cached[0] != self.ib_account:
            return  # a partial process view cannot certify all pre-restart claims
        rows = cached[1]
        key = (intent_id, self.trading_runtime_ib_client_id, order.orderId)
        if any((row['intent_id'], row['client_id'], row['order_id']) == key for row in rows):
            return  # a just-completed full read already includes this leg
        rows.append(dict(intent_id=intent_id, client_id=key[1], order_id=key[2],
                         account=self.ib_account, conid=contract.conId if contract is not None else None,
                         action=order.action if contract is not None else None,
                         quantity=num(order.totalQuantity) if contract is not None else None,
                         is_exit=int(is_exit) if contract is not None else None,
                         broker_reference=broker_reference if contract is not None else None,
                         settled=0, leg_count=0, reserved_at=time.time(), created_at=None,
                         intent_status='SUBMITTING', intent_error=''))
        # Until the next complete journal read, a new physical leg makes this
        # cached topology unsuitable for single-leg orderId=0 association.
        legs = [row for row in rows if row['intent_id'] == intent_id]
        for row in legs:
            row['leg_count'] = 0

    #: How long a connection's set-up waits for the journal's highest order id
    #: before it goes on without it (_floor_order_ids_at_setup). The order
    #: path has no such bound and never had: it reads the journal again when
    #: it numbers its next order.
    ORDER_ID_FLOOR_SETUP_WAIT_S = 0.5

    def _floor_order_ids_at_setup(self) -> None:
        """The floor of _floor_order_ids, taken when a connection is set up:
        before MMR asks for the first stream on it (connected_event), so that
        no request of the connection - not only no order - is given a number
        the journal holds for this client.

        Not a coroutine, on purpose: connected_event runs from its first line
        to its duplicate check without yielding, and which of two calls owns a
        set-up, and when the first set-up of a start begins, hang on that. The
        journal is read in a thread of its own and waited for, for at most
        ORDER_ID_FLOOR_SETUP_WAIT_S and once per IB object. A journal that
        cannot be read, or not in that time, leaves the gateway's counter in
        force for the set-up (raised above the in-memory ids when there are
        any).

        ADDED to the floor an order takes, never instead of it: this records
        only that the set-up of ``ib`` has had its one read
        (_order_id_floor_setup_ib) and never that the connection is floored
        for the order path (_order_id_floor_ib, which _floor_order_ids alone
        sets). The first order numbered on the connection reads the journal
        at that moment, as it did before there was a floor here. A number
        reserved on the old connection whose journal write was still queued
        when this read ran is not in this read: with the order path switched
        off by it, a held exit went out on the new connection as 26 and a
        later exit was numbered 26 as well."""
        ib = self.client.ib
        if (getattr(self, '_order_id_floor_ib', None) is ib
                or getattr(self, '_order_id_floor_setup_ib', None) is ib):
            return
        self._order_id_floor_setup_ib = ib          # one wait per connection, however often its set-up runs
        in_memory = self._floor_order_ids_in_memory(ib)
        answer: list = []

        def read() -> None:
            try:
                answer.append(self.server_order_journal().max_order_id(self.trading_runtime_ib_client_id))
            except Exception as ex:
                answer.append(ex)

        reader = threading.Thread(target=read, name='order-id-floor', daemon=True)
        reader.start()
        reader.join(self.ORDER_ID_FLOOR_SETUP_WAIT_S)
        try:
            if not answer:
                raise TimeoutError(f'no answer in {self.ORDER_ID_FLOOR_SETUP_WAIT_S}s')
            if isinstance(answer[0], Exception):
                raise answer[0]
            self._floor_order_ids_above(ib, answer[0], in_memory)
        except Exception as ex:
            self._order_ids_not_floored(ex, in_memory)

    def _floor_order_ids_in_memory(self, ib) -> int:
        """Raise ``ib``'s id sequence above the ids this process's in-memory
        journal holds; returns the highest of them (0: none, or not readable)."""
        # What this process's in-memory journal holds comes first and has a
        # guard of its own. An id reserved there (an exit sent while its
        # reservation or its claim could not be written) is unknown to the
        # durable journal, so the floor read from that alone handed it out
        # again when the gateway's counter restarted: 53 twice on the wire.
        # Not inside the guard of the durable read - that read aborts its
        # guard, and these are the ids of exactly the hours in which it does -
        # and not outside any: every order awaits this, and nothing here may
        # stop one.
        in_memory = 0
        try:
            emergency = getattr(self, '_emergency_order_journal', None)
            held = emergency.max_order_id(self.trading_runtime_ib_client_id) if emergency is not None else 0
            if type(held) is int and held > 0:  # only ever a whole number: ib_async counts on from it
                in_memory = held
                ib.client.updateReqId(in_memory + 1)
        except Exception as ex:
            in_memory = 0
            logging.warning('could not floor order ids from the in-memory order journal (%s)', ex)
        return in_memory

    def _floor_order_ids_above(self, ib, top: int, in_memory: int) -> None:
        """``top`` is the durable journal's highest id for this client: raise
        ``ib``'s sequence above it. Records nothing: whether the connection is
        floored for the order path is _floor_order_ids's to say."""
        if top > 0:
            ib.client.updateReqId(top + 1)
        if max(top, in_memory) > 0:
            logging.info('order ids for client %s start above %d (highest id ever reserved)',
                         self.trading_runtime_ib_client_id, max(top, in_memory))

    def _order_ids_not_floored(self, ex: Exception, in_memory: int) -> None:
        if in_memory > 0:
            logging.warning('could not floor order ids from the journal (%s); they start above %d, the '
                            'highest id the in-memory order journal holds, and the journal is read again '
                            'at the next order', ex, in_memory)
        else:
            logging.warning('could not floor order ids from the journal (%s); using the '
                            "gateway's counter as is", ex)

    async def _floor_order_ids(self) -> None:
        """Once per IB connection: never allocate an order id this client has
        used before. See ServerOrderJournal.max_order_id, and
        EmergencyOrderJournal.max_order_id for the ids this process reserved
        in memory only. A journal that cannot be read leaves IB's own counter
        in force, raised above the in-memory ids when there are any — an exit
        must not wait on this.

        The connection's set-up takes the same floor first, before any stream
        is asked for (_floor_order_ids_at_setup). That one is additional: the
        first order numbered on a connection reads the journal here whether
        or not the set-up did, and only this read marks the connection as
        floored."""
        ib = self.client.ib
        if getattr(self, '_order_id_floor_ib', None) is ib:
            return
        in_memory = self._floor_order_ids_in_memory(ib)
        try:
            journal = await asyncio.to_thread(self.server_order_journal)
            top = await asyncio.to_thread(journal.max_order_id, self.trading_runtime_ib_client_id)
            self._floor_order_ids_above(ib, top, in_memory)
            self._order_id_floor_ib = ib
        except Exception as ex:
            self._order_ids_not_floored(ex, in_memory)

    async def prepare_broker_order(self, order: Order, is_exit: bool = False,
                                   contract: Optional[Contract] = None) -> None:
        """Every refusal of a broker order that can be known before anything
        is cancelled or written for it, in the order reserve_broker_order made
        them: the in-memory journal authorizes no opening, a foreign broker
        reference must be a verified modification, there is an order id to be
        had, and the owner label can carry the request's id.

        Reduction coordination calls this immediately BEFORE ITS FIRST CANCEL
        (owner decision 4: "no exit cancelled before every refusal knowable in
        advance has passed"). They used to be met only inside
        reserve_broker_order, after coordination had cancelled the caller's
        working exits for the order: a close refused for want of an order id
        left the position with neither its stop nor the close (BUG-05,
        BUG-30). reserve_broker_order runs it too, first thing, for whatever
        order it is handed - so an order coordination cancelled nothing for,
        and any other caller, meets these refusals where it always did, and
        an order coordination has cut down is asked again as it is then.

        It WRITES NOTHING: no journal row, no cache, not the order's
        reference, not the order's id. The id is TAKEN from the gateway's
        sequence here and GIVEN to the order where it is reserved
        (``_order_id_taken``): an order still reaches its reservation with no
        id of its own, and is handed over under its id once. An id taken for
        an order whose placement then fails before its reservation - after
        its cancel - is simply not used: nothing was written or sent under
        it, and the next order takes its own."""
        intent_id = _CURRENT_INTENT.get()
        if not intent_id:
            return
        from trader.data.server_order_journal import EmergencyOrderJournal
        if not is_exit and isinstance(_CURRENT_JOURNAL.get(), EmergencyOrderJournal):
            # The in-memory journal carries reductions through a storage outage
            # and nothing else (EmergencyOrderJournal: it "cannot authorize
            # opens"). An intent is on it when its claim was made there
            # (_run_order_intent: the durable claim failed, or an earlier
            # attempt of this id was claimed in memory) or when the durable
            # reservation of an earlier leg failed (below: the reduction of a
            # position-crossing order). A reservation in memory cannot fail, so
            # the refusal below was never reached for such an intent and its
            # opening order went out with nothing durable behind it. Refuse it
            # here, before an order id is taken or anything is written; a
            # reduction already placed stands. The text is fixed and carries
            # neither UNKNOWN nor DEFERRED: nothing was sent, and a retry of
            # this intent would meet the same journal.
            #
            # Because the text interpolates nothing, the log said which
            # refusal this was and never WHICH request or instrument: the
            # one line that names a request (below) is written where a
            # reservation has just fallen back to memory, is about the
            # reduction that went out, and is never reached by a retried id
            # (BUG-175). Say it here, once, before the refusal is raised.
            # The line reports; nothing reads it to decide.
            logging.error(
                'DURABILITY DEGRADED: opening order NOT sent for intent %s: %s %s %s (conId %s) - its request '
                'is on the in-memory journal (claimed there while the order journal could not be written, or '
                'the reservation of its reduction fell back to it), and an opening order requires a durable '
                'reservation', intent_id, getattr(order, 'action', '?'), getattr(order, 'totalQuantity', '?'),
                getattr(contract, 'symbol', None) or '?', getattr(contract, 'conId', None) or '?')
            raise RuntimeError('order journal degraded: the in-memory emergency journal is in force for this '
                               'intent; an opening order requires a durable reservation and was not sent')
        broker_reference = split_order_reference(order.orderRef)[1] or intent_id
        if broker_reference != intent_id:
            # Resize changes OCA metadata on a proved existing order without
            # replacing its broker identity. A caller-supplied foreign ref on
            # a new order cannot manufacture this alias.
            if contract is None:
                raise ValueError('physical modification requires an exact contract')
            matches = [trade for trade in self.working_trades(contract)
                       if order.orderId > 0 and trade.order.orderId == order.orderId
                       and trade.order.clientId == order.clientId == self.trading_runtime_ib_client_id
                       and split_order_reference(trade.order.orderRef)[1] == broker_reference
                       and trade.order.action == order.action
                       and trade.order.totalQuantity == order.totalQuantity]
            if len(matches) != 1:
                raise ValueError('foreign broker reference is not a verified same-quantity modification')
        taken = getattr(self, '_order_id_taken', None)
        if not order.orderId and (taken is None or taken[0] is not self.client.ib or taken[2] is not order):
            # No id is waiting for THIS order on this connection. (One taken
            # for another order, or on an earlier connection, is dropped: it
            # was never written or sent.)
            await self._floor_order_ids()
            allocated_id = self.client.ib.client.getReqId()
            # IB.placeOrder treats zero as unallocated, so never reserve it.
            if type(allocated_id) is int and allocated_id == 0:
                allocated_id = self.client.ib.client.getReqId()
            if (not isinstance(allocated_id, int) or isinstance(allocated_id, bool)
                    or allocated_id <= 0):
                raise ValueError('broker order ID allocation requires a positive integer')
            self._order_id_taken = (self.client.ib, allocated_id, order)
        # Whether the owner label can take the request's id: the questions
        # reserve_broker_order's stamp asks, asked here, before anything is
        # written. A label that is not text fails on one of these lines with
        # the error it always failed with - it used to fail only after the
        # reservation had been journaled.
        label = order.orderRef
        bare = isinstance(label, str) and label.endswith('|mmr:')
        if bare:
            label = label[:-len('|mmr:')]
        if bare or '|mmr:' not in label:
            suffix = f'|mmr:{intent_id}'
            if len(suffix.encode()) > 200:
                raise ValueError('client_intent_id is too long for broker recovery identity')
            label.encode()

    async def reserve_broker_order(self, order: Order, is_exit: bool = False,
                                   contract: Optional[Contract] = None) -> None:
        intent_id = _CURRENT_INTENT.get()
        if not intent_id:
            return
        # The refusals that need no write, and an order id. Reduction
        # coordination has asked them already when it cancelled anything for
        # this order; asked here they are the same questions about the order
        # as it is now (the id taken then is still waiting, so none is taken
        # again), and every other order meets them where it always did.
        await self.prepare_broker_order(order, is_exit=is_exit, contract=contract)
        if not order.orderId:
            # Given to the order here, where it is reserved. No await between
            # prepare_broker_order's answer and this line: the id that is
            # waiting was taken for this order, on this connection.
            taken = getattr(self, '_order_id_taken', None)
            self._order_id_taken = None
            if taken is None:       # not reachable: prepare_broker_order has just answered for it
                raise ValueError('broker order ID allocation requires a positive integer')
            order.orderId = taken[1]
        from trader.data.server_order_journal import EmergencyOrderJournal
        broker_reference = split_order_reference(order.orderRef)[1] or intent_id
        journal = _CURRENT_JOURNAL.get() or await asyncio.to_thread(self.server_order_journal)
        metadata = (dict(conid=contract.conId, action=order.action,
                         quantity=num(order.totalQuantity), is_exit=is_exit,
                         broker_reference=broker_reference) if contract is not None else {})
        try:
            await asyncio.to_thread(journal.reserve_order, intent_id, order.orderId, self.trading_runtime_ib_client_id, **metadata)
        except ValueError:
            raise  # contradictory immutable identity is not a storage outage
        except Exception as ex:
            self._journal_degraded = str(ex)
            if not is_exit:
                raise
            emergency = getattr(self, '_emergency_order_journal', None)
            if emergency is None:
                emergency = EmergencyOrderJournal()
                self._emergency_order_journal = emergency
            emergency.claim(intent_id, 'durable-reservation-failed', self.ib_account)
            emergency.reserve_order(intent_id, order.orderId, self.trading_runtime_ib_client_id, **metadata)
            _CURRENT_JOURNAL.set(emergency)
            logging.error('DURABILITY DEGRADED: reserved emergency exit %s/%s in memory: %s', intent_id, order.orderId, ex)
        # The reservation is recorded, durably or in memory: remember, for as
        # long as this process lives, that it reserved an order under this
        # intent (_run_order_intent reads it when the journal cannot be
        # asked). A Trader built without __init__ gets the memory here.
        remembered = getattr(self, '_intents_with_reserved_orders', None)
        if remembered is None:
            remembered = self._intents_with_reserved_orders = {}
        remembered.setdefault(intent_id, set()).add(order.orderId)
        cached = getattr(self, '_server_reservation_cache', None)
        from trader.data.server_order_journal import ServerOrderJournal
        if ((cached is None or cached[0] != self.ib_account)
                and isinstance(journal, ServerOrderJournal) and _CURRENT_JOURNAL.get() is journal):
            try:
                # A successful first OPEN also establishes the process's
                # full prior-claim view before the wire call. Emergency-only
                # rows can never establish absence of older durable claims.
                rows = await asyncio.to_thread(journal.reservations, self.ib_account)
                self._server_reservation_cache = (self.ib_account, rows)
                self._reservation_cache_error = ''
            except Exception as ex:
                self._reservation_cache_error = str(ex)
                logging.warning('could not warm complete reduction capacity cache: %s', ex)
        self._cache_broker_reservation(intent_id, order, contract, is_exit, broker_reference)
        # Preserve the strategy prefix for the ledger; keep the complete ID for
        # broker-side recovery even when the sidecar is unavailable.
        #
        # A label whose LAST marker has nothing after it ('strat|mmr:') names
        # no request: it passed the foreign-reference check above as "no
        # foreign id" and, because it "already holds the marker", used to go
        # out as written. The reservation just made is recorded under this
        # intent, the broker's copy of the order then named none, and nothing
        # could match the two: the working order was counted against the
        # position twice and its reservation was never retired (BUG-191). The
        # bare marker is taken off and the label gets its id like any other,
        # inside the same 255 bytes. Only the reference changes. (A label
        # that is not text never gets here: prepare_broker_order refused it.)
        #
        # The expression itself is order_reference.broker_reference - moved
        # there as it stood, so that the gate can count an opening under the
        # owner THIS reference will be stamped with before the order is
        # reserved (stamped_owner; owner decision 27). The bytes sent are the
        # same. (That the id fits was asked by prepare_broker_order, above.
        # Reached through the module: `broker_reference` is a local of this
        # function.)
        order.orderRef = order_reference.broker_reference(order.orderRef, intent_id)

    def stamped_owner(self, label) -> str:
        """The owner an opening under ``label`` is counted under by the risk
        gate: the one its ``ORDER_SUBMITTED`` row will be stamped with, which
        for a label too long for the broker reference is the owner of the
        label as ``reserve_broker_order`` cuts it for the request this call
        runs under (``order_reference.stamped_owner``; owner decision 27).
        With no request - a trader without a journal - nothing is cut. Reads
        one context variable and never raises.

        Both gate sites ask here, and only for an OPENING. The rule is asked
        with its contracts (``order_reference.checked_stamped_owner``), guarded
        and counted: one that fails is reported as a failed self-check and
        the opening is counted under what the plain ``stamped_owner`` answers
        - the name it was counted under before the contracts existed."""
        intent = _CURRENT_INTENT.get()
        return self._asked_guarded(
            'the owner an opening is counted under',
            lambda: checked_stamped_owner(label, intent), lambda: stamped_owner(label, intent))

    async def unreserve_broker_order(self, order: Order) -> None:
        """Release a preallocated ID only before any call that can send it,
        or after a send that provably sent nothing.

        The second case is one state, named by a type: ib_async refused the
        hand-over on a socket that was not connected (``ib_compat.
        OrderNotSent``). The placement chokepoint is its only caller for it;
        no other failure of a send - a lost receipt, a timeout, any other
        exception - may come here, because an order that MAY be at the broker
        keeps its reservation until broker evidence or an operator ends it.
        """
        intent_id = _CURRENT_INTENT.get()
        journal = _CURRENT_JOURNAL.get()
        if intent_id and journal is not None:
            await asyncio.to_thread(journal.discard_order, intent_id,
                                    order.orderId, self.trading_runtime_ib_client_id)
            # Released (see the docstring: nothing left the process for it):
            # this order is not out, so it is no longer a reason to refuse
            # its intent during a journal outage.
            remembered = getattr(self, '_intents_with_reserved_orders', None)
            if remembered is not None and intent_id in remembered:
                remembered[intent_id].discard(order.orderId)
                if not remembered[intent_id]:
                    del remembered[intent_id]
            cached = getattr(self, '_server_reservation_cache', None)
            if cached is not None and cached[0] == self.ib_account:
                cached[1][:] = [row for row in cached[1] if (row['intent_id'], row['client_id'], row['order_id'])
                                != (intent_id, self.trading_runtime_ib_client_id, order.orderId)]

    def _history_replayed(self) -> bool:
        """Has IB's execution history been replayed on the CURRENT connection?

        The flag alone says that some connection of this process replayed.
        Every reconnect installs a fresh IB(), and what an earlier one was
        told says nothing about what this one would report: an order that
        ended while the socket was down is still 'working' in the tracker
        until this connection's own replay has read it. So a replay counts
        only for the IB object it completed on.

        An object on which the binding was never assigned (a test harness
        built without __init__ that sets the bare flag) reads as bound to its
        current IB. Trader.__init__ assigns it, so no real Trader takes that
        default."""
        if not getattr(self, '_execution_history_ready', False):
            return False
        bound = getattr(self, '_execution_history_ib', _HISTORY_IB_NEVER_ASSIGNED)
        return bound is _HISTORY_IB_NEVER_ASSIGNED or bound is self.client.ib

    async def _replay_broker_executions(self) -> bool:
        from trader.trading.execution_replay import replay_execution_history
        tracker = getattr(self, 'order_tracker', None)
        if tracker is None:
            return False
        if not hasattr(self, '_execution_replay_lock'):
            self._execution_replay_lock = asyncio.Lock()
        async with self._execution_replay_lock:
            if self._history_replayed() and not tracker.health['replay_required']:
                return True
            self._execution_replay_started_at = dt.datetime.now(dt.timezone.utc).isoformat()
            self._execution_replay_completed_at = None
            ib = self.client.ib
            try:
                await replay_execution_history(ib, tracker)
                if self.client.ib is not ib:
                    # The connection was replaced while its answer was awaited:
                    # what was read is the old connection's, and it marks
                    # nothing ready. The new connection replays for itself.
                    self._execution_history_ready = False
                    self._execution_history_ib = None
                    logging.info('broker execution replay finished on a connection that has since been '
                                 'replaced; it marks nothing ready (the current connection replays for itself)')
                    return False
                self._execution_history_ready = True
                self._execution_history_ib = ib
                self._execution_replay_completed_at = dt.datetime.now(dt.timezone.utc).isoformat()
                self._execution_replay_completed_epoch = time.time()
                # Broker completeness and journal durability are distinct.
                # An unavailable journal must not hide fresh broker evidence
                # from an already-owned emergency reduction.
                await asyncio.to_thread(tracker.flush, 1.0)
                self._note_replay_acknowledgement(ib, tracker, tracker.mark_replay_complete())
                if getattr(self, '_execution_replay_failed', False):
                    logging.info('broker execution replay RECOVERED; opening readiness restored '
                                 '(replay_required=%s)', tracker.health['replay_required'])
                self._execution_replay_failed = False
                return True
            except Exception as ex:
                self._execution_history_ready = False
                self._execution_history_ib = None
                self._execution_replay_failed = True
                self._execution_replay_refused = (ib, 0)    # not a replay that finished its IB requests
                logging.warning('broker execution replay incomplete: %s: %s (new exposure stays disabled; '
                                'retrying every %ss while replay is required)',
                                type(ex).__name__, ex, self._EXECUTION_REPLAY_RETRY_S)
                return False

    def _note_replay_acknowledgement(self, ib, tracker, acknowledged) -> None:
        """A replay read IB's whole answer on ``ib``; did the tracker take it?

        A replay in which the tracker refused an observation is not complete
        (OrderLifecycleTracker.mark_replay_complete), so the tracker goes on
        owing one and every reader of ``replay_required`` goes on waiting.
        Two things follow here. The operator is told WHAT could not be read:
        one ERROR per connection for each thing refused, its repeats at DEBUG.
        And the replays that ended that way - for that reason alone, one after
        the other, on this connection - are counted, for execution_snapshot
        (_replay_left_to_the_retry)."""
        what, alone = '', False
        refusal = getattr(tracker, 'replay_refusal', None)
        if acknowledged is False and callable(refusal):
            try:
                what, alone = refusal()
            except Exception:
                what, alone = '', False
            if not isinstance(what, str):
                what, alone = '', False
        previous_ib, refused = getattr(self, '_execution_replay_refused', (None, 0))
        if what and alone is True:
            refused = (refused if previous_ib is ib else 0) + 1
        else:
            refused = 0     # acknowledged, or something else is in the way as well
        self._execution_replay_refused = (ib, refused)
        # One order stored as more than one row when the service started: no
        # replay is acknowledged again, whatever it reads ('' otherwise).
        standing = self._replay_cannot_clear(tracker) if acknowledged is False else ''
        if not what:
            if acknowledged is False:
                self._say_replay_unacknowledged(ib, tracker, standing)
            return
        reported_ib, reported = getattr(self, '_execution_replay_refusals_reported', (None, frozenset()))
        if reported_ib is not ib:
            reported = frozenset()
        if what in reported:
            logging.debug('broker execution replay still not complete: the order tracker could not read %s', what)
            return
        self._execution_replay_refusals_reported = (ib, reported | {what})
        logging.error('broker execution replay is NOT complete: the order tracker could not read %s. '
                      'New exposure stays disabled, and no reservation is released because the broker does '
                      'not report its order, until a replay has read every order the broker lists '
                      '(retried every %ss)%s', what, self._EXECUTION_REPLAY_RETRY_S,
                      f'. That will not be enough here, and a replay cannot clear the rest: {standing}'
                      if standing else '')

    def _say_replay_unacknowledged(self, ib, tracker, standing: str) -> None:
        """A replay read IB's whole answer and the tracker read every order in
        it - and still did not acknowledge it. Say why, once per connection for
        each reason (repeats at DEBUG): until now nothing did, and every
        opening is refused meanwhile."""
        health = getattr(tracker, 'health', None)
        health = health if isinstance(health, dict) else {}
        pending = health.get('pending')
        why = standing or str(health.get('error') or '') or (
            f'{pending} observation(s) of it were still waiting to be journaled'
            if isinstance(pending, int) and not isinstance(pending, bool) and pending > 0
            else 'the tracker gave no reason')
        reported_ib, reported = getattr(self, '_execution_replay_unacknowledged_reported', (None, frozenset()))
        if reported_ib is not ib:
            reported = frozenset()
        if why in reported:
            logging.debug('broker execution replay still not acknowledged by the order tracker: %s', why)
            return
        self._execution_replay_unacknowledged_reported = (ib, reported | {why})
        logging.warning(
            'broker execution replay was read in full but the order tracker did NOT acknowledge it: %s. '
            'New exposure stays disabled until a replay is acknowledged (retried every %ss)%s',
            why, self._EXECUTION_REPLAY_RETRY_S,
            '. A replay cannot clear this: one order is stored as more than one row in the execution '
            'journal, and the stored rows have to be reconciled' if standing else '')

    def _replay_left_to_the_retry(self) -> bool:
        """Should execution_snapshot leave the replay the tracker owes to the
        30 s retry?

        Only in one lasting state: this connection has replayed, its last two
        replays both read IB's whole answer and both ended with nothing in the
        way but an observation the tracker refused, and this connection's
        periodic retry is armed. The broker is then listing an order the
        tracker cannot read, another replay a moment later reads the same
        list, and without this every executor pass would ask IB for its
        history twice. After ONE such replay the snapshot still replays at
        once, so an observation refused once (a full queue) is recovered as
        fast as it always was; and where no retry is armed for this
        connection the snapshot stays the one that asks."""
        ib = self.client.ib
        refused_ib, refused = getattr(self, '_execution_replay_refused', (None, 0))
        return (refused_ib is ib and refused >= 2 and self._history_replayed()
                and getattr(self, '_execution_replay_retry_ib', None) is ib)

    # A failed startup replay used to disable every open until something else
    # (a reconnect, an execution_snapshot RPC) happened to trigger a replay.
    # The tracker's replay_required stays True after a timeout and
    # margin_checks refuses on it, so a 5s IB hiccup at connect was a silent,
    # indefinite opening outage. Retry on the pulse scheduler instead.
    _EXECUTION_REPLAY_RETRY_S = 30

    def _start_execution_replay_retry(self) -> None:
        """Schedule the bounded periodic retry (called from setup_subscriptions,
        next to the pulse). Idempotent per setup: the disposable is tracked
        with the other subscriptions and torn down on reconnect."""
        if self.scheduler is None:
            return
        disposable = self.scheduler.schedule_periodic(
            self._EXECUTION_REPLAY_RETRY_S, lambda _state: self._retry_execution_replay_if_required())
        self.disposables.append(disposable)
        # The connection this retry was armed on (_replay_left_to_the_retry).
        self._execution_replay_retry_ib = self.client.ib

    def _retry_execution_replay_if_required(self) -> Optional['asyncio.Task']:
        """One scheduler tick: if the broker replay is still required and IB
        is connected, run another replay attempt as a task on the loop. Never
        blocks the scheduler thread; never raises. Returns the task (or None
        when nothing needed doing) so tests can await it."""
        try:
            tracker = getattr(self, 'order_tracker', None)
            if tracker is None:
                return None
            if self._history_replayed() and not tracker.health['replay_required']:
                return None
            if not self.client.ib.isConnected():
                return None  # the reconnect path replays when the socket is back
            lock = getattr(self, '_execution_replay_lock', None)
            if lock is not None and lock.locked():
                return None  # an attempt is already in flight
            loop = getattr(self, '_main_loop', None)
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                pass
            if loop is None or not loop.is_running():
                return None
            standing = self._replay_cannot_clear(tracker)
            if standing:
                # The replay still runs (it is what brings the broker's fills
                # in); the line no longer reads as if it could end this.
                logging.info('broker execution replay still required; retrying - but a replay cannot clear '
                             'this state: %s. New exposure stays disabled until the stored rows are '
                             'reconciled; exits and cancels are served', standing)
            else:
                logging.info('broker execution replay still required; retrying')
            return loop.create_task(self._replay_broker_executions())
        except Exception as ex:
            logging.warning('execution replay retry tick failed: %s', ex)
            return None

    async def execution_snapshot(self, intent_id: str = '', order_ids: Optional[list[int]] = None) -> dict:
        """Fresh positions/orders plus IB's bounded execution-history replay.

        Completeness is observation, not proof an absent older intent never
        executed. Journal health is separate so confirmed reductions can
        continue during a local storage outage.
        """
        ids = list(order_ids or [])
        prior = None
        # The claim rows this process can read for the intent, for `never_sent`
        # (owner decision 18): the in-memory one and the durable one, and
        # whether the durable journal answered at all.
        memory_row = durable_row = None
        durable_read = False
        if intent_id:
            # A split parent may have made its first leg visible while it is
            # still preparing a second. Wait for that account-order operation
            # to finish extending the journal topology. Broker snapshot I/O
            # below runs after releasing this barrier.
            async with self.serialized_orders():
                emergency = getattr(self, '_emergency_order_journal', None)
                memory_row = emergency.get(intent_id) if emergency is not None else None
                # The durable row is read beside an in-memory one as well: an
                # exit whose reservation went to memory leaves a durable claim
                # that may hold an earlier leg's order, and "never sent" is
                # said of no claim whose durable row was not read. The row
                # that ANSWERS for the intent (`prior`: account, order ids,
                # retry_safe, intent_outcome) is the one it always was - the
                # in-memory row when there is one, else the durable one.
                try:
                    journal = await asyncio.to_thread(self.server_order_journal)
                    durable_row = await asyncio.to_thread(journal.get, intent_id)
                    durable_read = True
                    self._journal_recovered()
                except Exception as ex:
                    self._journal_degraded = str(ex)
                prior = memory_row if memory_row is not None else durable_row
            if prior:
                if prior['account'] != self.ib_account:
                    raise ValueError('execution intent belongs to a different broker account')
                ids.extend(item['orderId'] for item in prior['orders'])
        expected = {(item['clientId'], item['orderId']) for item in prior['orders']} if prior else set()
        journal_ids = {oid for _client, oid in expected}
        expected.update((self.trading_runtime_ib_client_id, oid) for oid in ids if oid not in journal_ids)
        orders_complete = False
        positions_complete = False
        account_confirmed = False
        positions = []
        tracker = getattr(self, 'order_tracker', None)
        if ((not self._history_replayed()
                or tracker is not None and tracker.health['replay_required'])
                and not self._replay_left_to_the_retry()):
            await self._replay_broker_executions()
        # While the records hold a working order this client did not place,
        # the open-order read is the all-clients form: the same request key
        # and the same 5 s, no added request (owner decision 12; D37 rule 6).
        # IB tells this client nothing about such an order, so only that
        # answer can show it has ended (`_ended_elsewhere_row`, below). The
        # tracker is handed what the own-orders answer would have listed -
        # this client's orders - and hears of the others as it always did,
        # from their order-status events.
        every_client = self._snapshot_reads_every_client()
        try:
            if every_client:
                fresh_trades = await self.reread_all_open_orders(5.0)
            else:
                fresh_trades = await single_flight(
                    self.client.ib, 'openOrders', self.client.ib.reqOpenOrdersAsync, 5.0)
            if tracker is not None:
                for trade in fresh_trades:
                    if every_client and getattr(trade.order, 'clientId', None) != self.trading_runtime_ib_client_id:
                        continue
                    tracker.on_trade(trade)
            orders_complete = self.client.ib.isConnected()
        except Exception as ex:
            logging.warning('open orders snapshot incomplete: %s', _named(ex))
        try:
            positions = [p for p in await single_flight(
                             self.client.ib, 'positions', self.client.ib.reqPositionsAsync, 5.0)
                         if p.account == self.ib_account]
            account_confirmed = self.ib_account in self.client.ib.managedAccounts()
            positions_complete = self.client.ib.isConnected() and account_confirmed
        except Exception as ex:
            logging.warning('position snapshot incomplete: %s', _named(ex))
        orders = []
        provenance_rows: dict[str, list[dict]] = {}
        reference_observations: dict[str, int] = {}
        expected_ids = {oid for _client, oid in expected}
        # Read reference/permId-only completed observations too. Filtering by
        # numeric ID first would hide exactly the recovery evidence needed
        # when IB completedOrder reports an orderId of zero.
        for row in self._tracker_rows():
            if row.get('account') != self.ib_account:
                continue
            row = dict(row)
            row.pop('brokerIntentCreatedAt', None)
            observed_reference = row.get('clientIntentId')
            if isinstance(observed_reference, str) and observed_reference:
                reference_observations[observed_reference] = reference_observations.get(observed_reference, 0) + 1
            key = (row.get('clientId', 0), row['orderId'])
            reference = row.get('clientIntentId') or ''
            if intent_id:
                if reference:
                    if reference != intent_id:
                        continue
                    if row['orderId'] in expected_ids and key not in expected:
                        continue  # same numeric ID from another broker client
                elif key not in expected:
                    continue
                if key in expected:
                    row['clientIntentId'] = intent_id
            elif ids and key not in expected:
                continue
            if self._ended_elsewhere_row(row):
                continue
            orders.append(row)
            if isinstance(observed_reference, str) and observed_reference:
                # An identity inferred solely from requested numeric IDs is
                # not original broker-reference provenance across restarts.
                provenance_rows.setdefault(observed_reference, []).append(row)
        known = {(row.get('clientId', 0), row['orderId']) for row in orders if row['orderId'] > 0}
        if prior and len(prior['orders']) == 1 and len(expected) == 1 and len(orders) == 1:
            row = orders[0]
            if row['orderId'] == 0 and row.get('permId', 0) > 0 and row.get('clientIntentId') == intent_id:
                # Exactly one durable physical leg and one permanent broker
                # identity under its reference have one possible association.
                # Multiple legs or a provisional scoped alias require more
                # replay evidence. Preserve orderId=0, never mint a cancel ID.
                known.update(expected)
        history_ready = bool(self._history_replayed())
        complete = (orders_complete and history_ready and account_confirmed and expected <= known
                    and not any(row.get('identityAmbiguous', False) for row in orders))
        if provenance_rows:
            try:
                provenance_journal = await asyncio.to_thread(self.server_order_journal)
                claims = await asyncio.to_thread(provenance_journal.get_many, list(provenance_rows))
            except Exception as ex:
                logging.warning('broker intent creation provenance unavailable: %s', ex)
                claims = {}
            for reference, candidates in provenance_rows.items():
                claim = claims.get(reference)
                if claim is None or claim.get('account') != self.ib_account:
                    continue
                created = claim.get('created_at')
                if (not isinstance(created, (int, float)) or isinstance(created, bool)
                        or not math.isfinite(created) or created <= 0):
                    continue
                legs = claim.get('orders')
                if not isinstance(legs, list) or not legs or any(
                    not isinstance(leg, dict)
                    or any(not isinstance(leg.get(field), int) or isinstance(leg.get(field), bool)
                           for field in ('clientId', 'orderId'))
                    or leg['orderId'] <= 0 for leg in legs
                ):
                    continue
                reserved = {(leg['clientId'], leg['orderId']) for leg in legs}
                for row in candidates:
                    if row.get('identityAmbiguous', False):
                        continue
                    client_id, order_id = row.get('clientId', 0), row['orderId']
                    if any(not isinstance(value, int) or isinstance(value, bool)
                           for value in (client_id, order_id)):
                        continue
                    matches = (client_id, order_id) in reserved
                    if order_id == 0:
                        perm_id = row.get('permId', 0)
                        # The same singleton recovery used for completeness,
                        # applied per intent for an unscoped snapshot. A
                        # contradictory nonzero client cannot be omitted data.
                        matches = (len(legs) == 1 and reference_observations[reference] == 1
                                   and len(candidates) == 1
                                   and isinstance(perm_id, int) and not isinstance(perm_id, bool) and perm_id > 0
                                   and client_id in (0, legs[0]['clientId'])
                                   and (not intent_id or len(expected) == 1 and len(orders) == 1))
                    if matches:
                        row['brokerIntentCreatedAt'] = float(created)
        receipts = []
        receipts_available = False
        try:
            if tracker is not None:
                receipts = await asyncio.to_thread(tracker.execution_receipts, ids or None)
                receipts_available = True
        except Exception as ex:
            self._journal_degraded = str(ex)
        journal_healthy = (not bool(getattr(self, '_journal_degraded', ''))
                           and tracker is not None and tracker.health['healthy'])
        # A row the operator released (`mmr reservations settle --attest`) and
        # that the broker still has not reported on this connection says so:
        # it would otherwise read as working for good, after every restart.
        released = await self._operator_released_identities(orders)
        for row in orders:
            row['operatorReleased'] = bool(self._journal_only(row) and row.get('identity') in released)
        # "This claim ended with no reserved order", stated in a field of its
        # own (owner decision 18; BUG-85). `retry_safe` below says it for a
        # RETRYABLE claim only and keeps that meaning; a claim that ended
        # REJECTED with nothing reserved - a clean refusal whose reply was
        # lost - was proof in this journal that no caller could read. Formed
        # here, beside `retry_safe` and from the same rows: no claim at all, a
        # claim still CLAIMED or SUBMITTING, a reserved order on either row
        # and a durable journal that could not be read all give False.
        never_sent, intent_claim = False, None
        try:
            claim_rows = [row for row in (durable_row, memory_row) if row is not None]
            never_sent = claim_never_sent(
                durable_read,
                None if durable_row is None else (str(durable_row['status']), len(durable_row['orders'])),
                None if memory_row is None else (str(memory_row['status']), len(memory_row['orders'])))
            if prior and durable_read:
                # The claim as the journal proves it: the status of the row
                # that answers, and how many distinct broker orders the rows
                # list between them. None when there is no claim, and when
                # the durable journal did not answer - what it holds for the
                # intent is then not known, and half a claim is not stated.
                # So `never_sent` is exactly "a claim is stated, it ended
                # REJECTED or RETRYABLE, and it lists no order".
                intent_claim = {'status': prior['status'],
                                'reserved_orders': len({(leg.get('clientId'), leg.get('orderId'))
                                                        for row in claim_rows for leg in row['orders']})}
        except Exception as ex:
            # The statement is an addition to the snapshot. A row whose orders
            # cannot be counted leaves it unmade (False, the unproven answer);
            # it never leaves the snapshot - which a close's resume reads -
            # unanswered where it answered before.
            never_sent, intent_claim = False, None
            logging.warning('the claim of intent %s could not be read for never_sent; not stated: %s',
                            intent_id, _named(ex))
        return {'complete': complete, 'positions_complete': positions_complete,
                'account': self.ib_account, 'account_confirmed': account_confirmed,
                'client_id': getattr(self, 'trading_runtime_ib_client_id', None),
                # The evidence the operator's own release rests on, stated so
                # that the executor's act is taken on no less: `complete` does
                # not read the tracker's replay_required, this does.
                'broker_view_complete': self._broker_view_complete(),
                'trader_client_id': getattr(self, 'trading_runtime_ib_client_id', None),
                'orders_complete': orders_complete, 'executions_complete': history_ready,
                'execution_replay': {
                    'scope': 'broker_available_recent_history',
                    'history_start': None,  # IB supplies no completeness boundary for older history
                    'requested_at': getattr(self, '_execution_replay_started_at', None),
                    'completed_at': getattr(self, '_execution_replay_completed_at', None)},
                'observed_at': dt.datetime.now(dt.timezone.utc).isoformat(),
                'orders': orders,
                'retry_safe': bool(prior and prior['status'] == 'RETRYABLE' and not prior['orders']),
                'never_sent': never_sent, 'intent_claim': intent_claim,
                'intent_outcome': prior.get('outcome') if prior else None,
                'journal_healthy': journal_healthy, 'execution_receipts_available': receipts_available,
                # Floats: this dict crosses RPC to the executor, and ib_async 3
                # holds a position's size and cost as Decimal.
                'positions': [{'conId': p.contract.conId, 'position': num(p.position),
                               'avgCost': num(p.avgCost),
                               'account': p.account, 'contract': p.contract} for p in positions],
                'executions': receipts}

    async def _operator_released_identities(self, orders: list[dict]) -> set:
        """Tracker identities the operator has released as journal-only rows:
        read from the journal's settlement records (so it is the same after a
        restart) and from settlements this process still holds in memory.
        Asked only when a row could carry the mark; an unreadable journal
        marks nothing (the row reads as it always did)."""
        if not any(self._journal_only(row) for row in orders):
            return set()
        records = [entry['record'] for entry in
                   self.__dict__.get('_pending_operator_settlements', {}).values()]
        try:
            journal = await asyncio.to_thread(self.server_order_journal)
            records.extend(await asyncio.to_thread(journal.settlements, self.ib_account))
        except Exception as ex:
            logging.warning('operator settlement records unavailable; no order row is marked as '
                            'released by the operator: %s', ex)
        released: set = set()
        for record in records:
            evidence = record.get('evidence')
            if (record.get('actor') != 'operator' or record.get('account') != self.ib_account
                    or not isinstance(evidence, dict)):
                continue
            identities = evidence.get('restored_identities')
            if isinstance(identities, list):
                released.update(identity for identity in identities if isinstance(identity, str))
        return released

    @staticmethod
    def _order_instant() -> dt.datetime:
        """The instant an order is judged against a session, as a seam."""
        return dt.datetime.now(dt.timezone.utc)

    def _overnight_open_refusal(self, contract: Contract, order_type: str, outside_rth: bool,
                                allow_overnight: bool) -> Optional[str]:
        """Why this OPENING order must not trade in the US overnight session
        as it stands, or None (market_session.overnight_open_refusal). Callers
        apply it only after the order has been classified as an open."""
        from trader.data import market_session
        return market_session.overnight_open_refusal(
            self._order_instant(), order_type, outside_rth,
            getattr(contract, 'exchange', '') or '', getattr(contract, 'primaryExchange', '') or '',
            getattr(contract, 'secType', '') or '', allow_overnight=allow_overnight)

    async def _place_expressive_order(
        self,
        contract: Contract,
        action: str,
        quantity: float,
        execution_spec: dict,
        algo_name: str = 'proposal',
        approver_key: str = '',
        force_open: bool = False,
        allow_open: bool = True,
    ) -> SuccessFail:
        """Place an order with full execution specification (brackets, trailing stops, etc.).

        ``force_open`` is set ONLY by the flip-splitting branch below, for the
        opening half of a position-crossing order. That half must be gated as
        new exposure even though the live position read may still show the old
        pre-reduction size, which would otherwise re-classify it as an exit and
        wave it through. It is never set by an external caller.
        """
        from trader.trading.proposal import ExecutionSpec
        try:
            spec = ExecutionSpec.from_dict(execution_spec)
        except (TypeError, ValueError) as ex:
            return SuccessFail.fail(error=f'Invalid execution spec: {ex}')

        # Validate execution spec before placing any orders
        validation_errors = spec.validate()
        if validation_errors:
            return SuccessFail.fail(error=f'Invalid execution spec: {"; ".join(validation_errors)}')

        trades: List[Trade] = []

        # The children are the OPPOSITE side, so the entry side must be exact:
        # a lowercase 'buy' made every protective leg a BUY as well.
        action = str(action).strip().upper()
        if action not in ('BUY', 'SELL'):
            return SuccessFail.fail(error=f'action must be BUY or SELL, got {action!r}')
        reverse_action = 'SELL' if action == 'BUY' else 'BUY'

        common = dict(
            action=action,
            totalQuantity=quantity,
            account=self.ib_account,
            orderRef=algo_name,
            tif=spec.tif,
            outsideRth=spec.outside_rth,
        )
        if spec.tif == 'GTD' and spec.good_till_date:
            common['goodTillDate'] = spec.good_till_date

        # Protective child legs (stop-loss, trailing stop, take-profit) must
        # outlive the session: inheriting a DAY entry's TIF let the stop expire
        # at the close and left the filled position unprotected from the next
        # session on (2026-11-05, `propose --stop-loss`). A child of an entry
        # that never fills is cancelled with its parent, so GTC can't strand.
        # The last day of a GTD entry is the ENTRY's as well (the owner,
        # 2026-12-28; UNSURE-01): its stop ended with it, filled or not.
        _leg_tif = 'GTC'

        def _build_entry(**common) -> Order:
            if spec.order_type == 'MARKET':
                return new_market_order(**common)
            else:
                # spec.validate() (above) guarantees limit_price is non-None for LIMIT orders; ib_async stub-types lmtPrice as int|float.
                return new_limit_order(lmtPrice=spec.limit_price, **common)

        # STRUCTURAL SANITY, BEFORE ANY BROKER INTERACTION.
        #
        # The chokepoint enforces this too, and did so first — but it sits
        # DOWNSTREAM of the whatIfOrder margin probe below, so a malformed
        # order was still handed to IB before anything of ours refused it.
        # Proven by an adversarial probe 2026-07-27: proposing a NaN quantity
        # produced IB error 320, "Unable to parse field: 'Order Size' for input
        # string: 'nan'". Nothing traded (the fail-closed margin gate refused
        # the open when whatIf failed), so this is hygiene rather than a hole —
        # but the refusal was owned by the broker's validator, and a safety
        # property should not depend on the counterparty being fussy.
        #
        # Checking the built ENTRY order (not the raw arguments) reuses the
        # exact adapter the chokepoint uses, so the two can never disagree
        # about what "well-formed" means. _build_entry touches no I/O.
        # Applies to exits as well, for the chokepoint's reason: a malformed
        # order is not a working exit.
        structural_reason = rejection_for_order(_build_entry(**common))
        if structural_reason is not None:
            logging.warning(
                'refusing structurally malformed order before the broker sees it: %s',
                structural_reason)
            return SuccessFail.fail(
                error=f'structurally malformed order — {structural_reason}')

        # --- Pre-trade risk checks ---
        #
        # Exit-class orders (the entry action reduces the live broker position
        # — e.g. an AutoExecutor close, a strategy's own exit after its
        # protective stop was cancelled) are exempt from every gate: refusing
        # an exit is worse than any limit. Opens keep filter + leverage + gate.
        # FLIP SPLITTING — closes the documented flip residual.
        #
        # Exit-class is direction-aware and NOT size-clamped, so with 3 held a
        # SELL 5 is labelled an exit and all five shares skip every gate: three
        # close a position, two open an UNCHECKED short. Confirmed live
        # 2026-07-27 (accepted, no refusal from anything).
        #
        # The order was always two economically different things under one
        # label. Split it: the reduction stays exit-class and unrefusable, the
        # remainder is gated as the new exposure it is. Reduction goes FIRST so
        # a refused remainder leaves the caller flat rather than blocking the
        # close. See trader/trading/order_split.py.
        if not force_open:
            plan = self.split_for_order(contract, action, quantity)
            if plan.is_flip:
                return await self._place_flip_split(
                    contract, action, plan, execution_spec, algo_name,
                    approver_key, allow_open=allow_open)

        # Cleared, so that what is taken two lines down is this
        # classification's own read or nothing (_classified_as_opening).
        self._classified_as_opening = False
        is_exit = False if force_open else self.order_reduces_exposure(
            contract, action, quantity)
        # Whether the server has READ this order as opening: the part it
        # split off as opening itself, or an order whose position the
        # classifier just read as finite and not reduced by it. Taken here,
        # from the classifier's own read, and never asked again after a wait:
        # the gate's refusal below states its class by it. "Not an exit" is
        # also the answer for an order whose position could not be read, and
        # that order may be a physical close.
        read_as_opening = force_open or self._classified_as_opening is True
        if not is_exit and not allow_open:
            return SuccessFail.fail(error='Opening exposure requires an approved proposal matching this exact order')
        # The proposal that authorises an opening is named by exactly an int
        # (owner decision 69; see _OPENING_WITHHELD). Judged HERE: under the
        # order lock, on the classification this placement is made from, and
        # only for an order - or the part the split made of one - that the
        # server has READ as opening. Nothing has been staged, reserved or
        # cancelled for this part; the reducing part of an order through
        # zero has been placed before it and stands. An order that is "not
        # an exit" because its position could not be read may be a close: it
        # is not read as opening and goes on as it did.
        #
        # READ, strictly: the classifier's own record AND _read_as_opening,
        # asked in the same synchronous stretch (no await since the
        # classification). The record alone is not enough: the classifier
        # counts a row of the instrument that states NO size as 0.0, so it
        # records the close of that holding - the row the cache serves
        # before a connection's first positions sync - as "not reduced by a
        # finite position". To an opening that position is unknown (owner
        # decision 72), and the order went on, through the gates, to the
        # broker once the row stated its size; refused here for the spelling
        # of its id, a close the tree before the rule sent was withheld.
        # The second read is made only for a request that carries the
        # sentence and that the classifier recorded as opening: no other
        # request reads the position once more.
        opening_withheld = _OPENING_WITHHELD.get()
        if not is_exit and opening_withheld and (
                force_open or (read_as_opening and self._read_as_opening(contract, action, quantity))):
            return SuccessFail.fail(error=f'Opening authorization refused: {opening_withheld}')

        # Set below, for an opening MARKET entry with exit legs only.
        opening_is_a_read = False
        # Whether the QUOTE of this opening is judged (owner decision 7): set
        # below, for an order the server has READ as opening.
        quote_is_judged = False

        if not is_exit:
            # Exit-leg geometry, for OPENING entries only: a stop on the wrong
            # side of a limit entry, or an inverted bracket, fires the moment
            # the entry fills. Deliberately after classification — a closing
            # entry has its legs dropped just below and must never be refused
            # for them. The same call refuses a leg value that is not a
            # usable number (IBKR's "no value" number as a stop, a target or
            # a trailing distance, BUG-246) - here, before the margin preview
            # and before anything is staged.
            geometry_errors = spec.validate(action=str(action).upper())
            if geometry_errors:
                return SuccessFail.fail(
                    error=f'Invalid execution spec: {"; ".join(geometry_errors)}')
            # A MARKET entry has no price of its own: its legs are judged
            # against the quote, further down, where the snapshot the
            # valuation needs is in hand (BUG-44). Whether they MAY be judged
            # is decided here, on a read of the position made in the same
            # synchronous stretch as the classification above and never
            # repeated after an await: only an entry the server has READ as
            # opening is judged. One that is "opening" because its position
            # could not be read may be a close, and is left as it was - a
            # read that recovers between here and the valuation must not turn
            # into a refusal of it. Nor may this read itself: it is a second
            # one, and where it answers that the order REDUCES the position
            # (the classifier's read failed and this one did not) the order
            # is not judged either. A size that is not a number (NaN, an
            # infinity) is not a read.
            if spec.order_type == 'MARKET' and spec.exit_type != 'NONE':
                if force_open:
                    opening_is_a_read = True
                else:
                    try:
                        _entry_conid = int(getattr(contract, 'conId', 0) or 0)
                    except (TypeError, ValueError):
                        _entry_conid = 0
                    _entry_held = self._signed_position(_entry_conid) if _entry_conid > 0 else None
                    opening_is_a_read = (
                        _entry_held is not None and math.isfinite(_entry_held)
                        and not reduces_exposure(action, _entry_held, quantity))
            # The same question for the quote this opening is valued on, and
            # for the same reason: the rule about that quote is for openings
            # only (owner decision 7), and an order that is "opening" because
            # its position could not be read may be a CLOSE. Before the rule
            # it was valued on the quote as it stood and went on - to the
            # broker, once the position could be read again at the next
            # classifier on its way. What becomes of it is not decided, so it
            # keeps that: only an order whose position WAS read has its
            # quote judged below. Asked here, in the same synchronous stretch
            # as the classification and never after an await: the answer is
            # what the classifier's own read said, and no read is added. The
            # opening part of an order through zero was read by the split
            # that made it. (A MARKET entry with exit legs has just been
            # read a second time, above, and that read's answer decides: an
            # entry it calls a reduction is not judged either.)
            if force_open:
                quote_is_judged = True
            elif spec.order_type == 'MARKET' and spec.exit_type != 'NONE':
                quote_is_judged = opening_is_a_read
            else:
                quote_is_judged = self._position_was_read_for(contract)
            # The US overnight session, for OPENING entries only and for the
            # same reason this sits after classification: an exit is never
            # refused for the hour it is sent at.
            overnight = self._overnight_open_refusal(
                contract, spec.order_type, spec.outside_rth, spec.allow_overnight)
            if overnight:
                # The sentence begins with the contract's symbol, which the
                # caller supplies: its class is stated, so that a contract
                # called UNKNOWN or DEFERRED is refused as finally as any
                # other (BUG-180) - where the server READ the position as
                # opening, and only there. This branch also holds a physical
                # close whose position could not be read ("not an exit",
                # fail-closed): no class is stated for it, so its words are
                # read as they always were and a refusal filed "may be asked
                # again" goes out under the same id once the position is
                # readable (_read_as_opening; no await since classification).
                after_hours = SuccessFail.fail(error=f'{contract.symbol}: {overnight}')
                if force_open or self._read_as_opening(contract, action, quantity):
                    after_hours.refusal_class = REFUSAL_PLAIN
                return after_hours

        # Tri-state gate record carried into the entry leg's minted token
        # (empty for exit-class entries and for protective children).
        entry_checks: dict = {}

        if is_exit:
            # The opposite child of a closing entry opens a new position.
            # Protection belongs only to an exposure-opening parent.
            spec.exit_type = 'NONE'
            if self.risk_gate is not None:
                # Observability only — never refuse an exit.
                try:
                    instrument_result = self.risk_gate.check_instrument(
                        symbol=contract.symbol, exchange=contract.exchange or '',
                        sec_type=contract.secType or '',
                        primary_exchange=getattr(contract, 'primaryExchange', '') or '',
                    )
                    if not instrument_result.approved:
                        logging.warning(
                            'exit-class order %s %s %s would have been blocked by trading '
                            'filter (%s) — exits are never gated',
                            action, quantity, contract.symbol, instrument_result.reason)
                except Exception as ex:
                    logging.warning('exit-class filter observability check errored: %s', ex)
        else:
            # 0. Fail closed: a non-exit-class order with no gate is refused.
            if self.risk_gate is None:
                return SuccessFail.fail(
                    error='risk gate unavailable — refusing exposure-increasing order '
                          '(fail-closed; exit-class orders are exempt)')

            # 1. Trading filter check (denylist/allowlist)
            instrument_result = self.risk_gate.check_instrument(
                symbol=contract.symbol, exchange=contract.exchange or '', sec_type=contract.secType or '',
                primary_exchange=getattr(contract, 'primaryExchange', '') or '',
            )
            if not instrument_result.approved:
                return SuccessFail.fail(error=instrument_result.reason)
            # A report, never a decision: a gate with no filter object
            # approved that without the deny / allow lists (it is counted).
            note_opening_without_filter(self.risk_gate)

            # Build a temporary entry order for margin simulation
            probe_order = _build_entry(**common)

            margin_result = await self.margin_checks(contract, probe_order)
            if not margin_result.approved:
                return SuccessFail.fail(error=margin_result.reason)
            leverage_checks = dict(margin_result.checks)

            # 4. Risk gate checks (open orders, daily loss, concentration)
            from trader.trading.strategy import Signal
            # source_name must match what ORDER_SUBMITTED is stamped with (the
            # order's orderRef == algo_name; approve passes proposal.metadata
            # ['strategy']) so the open-rate check queries the right bucket
            # instead of a dead 'proposal' constant that never matches.
            #
            # "What it is stamped with" is order_owner(algo_name), not
            # algo_name: the audit writer strips the label and files a blank
            # one under 'manual'. Asked for verbatim, a blank or padded label
            # named a bucket no row is ever stamped with, so its owner never
            # saw its own submissions: four opens under '' or ' strat ' were
            # all accepted with max_signals_per_hour = 2, and a per-strategy
            # turnover cap charged it nothing (BUG-26).
            #
            # And under a durable intent the row is stamped with the owner of
            # the reference as reserve_broker_order builds it: a label too
            # long for the broker's 255 bytes is CUT there, so its rows carry
            # the cut name. Asked for whole, such a label was never found
            # again: 208 bytes of label, four opens accepted at a limit of two
            # (BUG-26, owner decision 27: "count an over-long label as it is
            # stamped"). stamped_owner cuts as the reservation will, for this
            # request; a label the reference carries whole, and any label
            # with no intent, is counted as it was. Asked through
            # Trader.stamped_owner, as the direct path's gate site asks it:
            # the rule's contracts are met there, guarded and counted.
            signal = Signal(
                source_name=self.stamped_owner(algo_name),
                action=Action.BUY if action == 'BUY' else Action.SELL,
                probability=1.0,
                risk=0.0,
            )

            inputs = self.gather_risk_inputs()

            multiplier = TradeExecutioner._multiplier(contract)

            # Concentration needs a notional. The rule is the pure, contracted
            # gate_valuation.opening_valuation: a BUY limit carries its own
            # bound; a MARKET order, and a SELL that opens a short (a sell
            # limit is a floor, not a valuation), are valued off the live
            # price at max(limit, live), as the approver tier already does.
            # No usable price → not evaluable → the gate refuses the open.
            # The snapshot is only requested for an order that needs it.
            live: Optional[float] = None
            reference: Optional[float] = None
            quote_gap: Optional[str] = None
            if opening_needs_live_price(action, spec.order_type, spec.limit_price):
                live, reference, quote_gap = await self._opening_quote_and_reference(
                    contract, action, quote_is_judged)
            if quote_gap is None and quote_is_judged:
                # The budget match of an approved amount compared this
                # order's size with the amount on a quote that is not one an
                # opening may be valued on, and the placement took that
                # finding (_QUOTE_GAP_FOUND; not an argument of the hashed
                # call). It refuses the opening part HERE, where the other quote is
                # judged, and not by withholding the authority to open: that
                # authority is hashed into the durable intent, and withheld
                # for the quote it made the repeat of an approved close
                # "another payload" whenever the quote was usable at one
                # attempt and not at the other - reducing part included.
                matched_on = _quote_gap_handed_on_for(contract)
                if matched_on is not None:
                    quote_gap = f'the approved amount cannot be compared with a current price: {matched_on}'
            if quote_gap is not None:
                # The quote WAS read, and is not one an opening may be
                # valued on (owner decision 7: its last tick is older
                # than the bound or than a recorded loss of market data,
                # IBKR does not report it as live data, or a halt is
                # reported). Opens only: this is the non-exit branch, and
                # for the opening part of an order through zero the
                # reducing part has already been placed and stands - which
                # is why its sentence does not say that nothing was.
                # Nothing has been reserved or sent for this part.
                logging.warning(
                    'opening order not sent: %s %s %s (conId %s): the quote it would be valued on '
                    'is not usable for an opening (%s)',
                    action, quantity, getattr(contract, 'symbol', '?'), getattr(contract, 'conId', '?'),
                    quote_gap)
                return SuccessFail.fail(error=opening_quote_refusal(
                    contract.symbol, quote_gap, placed_nothing=not force_open))

            # Exit-leg geometry of a MARKET entry, against the quote: a stop
            # or a target that the market is already through fires the moment
            # the entry fills - BUY 10 at market with a stop at 50 on a stock
            # quoted 10.00 was placed, child included (BUG-44). The reference
            # is the one propose judges against (last trade, else midpoint),
            # read off the snapshot just awaited. No reference, or a position
            # that was not read at classification: nothing is judged. Nothing
            # has been reserved or sent at this point.
            #
            # Among the orders refused here is one that is in truth a CLOSE
            # (BUG-248): shares the broker has not reported yet read 0, so
            # the sale of them is "opening", and a stop that is sound against
            # the bid and the ask is refused when a stale last trade lies
            # beyond it (100 just bought, 13.4 / 13.6, last 15: SELL 100 at
            # market with a stop at 14). That order was a sell and a RESTING
            # stop, not a close with a child that reverses it at once. The
            # server cannot tell it from the opening of a short; the "current
            # price" its reply names is the last trade; the way out is the
            # same order without the stop leg, or `mmr close`.
            if (reference is not None and spec.order_type == 'MARKET'
                    and spec.exit_type != 'NONE' and opening_is_a_read):
                leg_errors = spec.validate(action=action, reference_price=reference)
                if leg_errors:
                    return SuccessFail.fail(
                        error=f'Invalid execution spec: {"; ".join(leg_errors)}')

            position_value, position_value_evaluable = opening_valuation(
                action, spec.order_type, spec.limit_price, live, quantity, multiplier)

            # An exchange-rate table that cannot be read: the conversion
            # below answers "no rate" for it, and until it did the reader's
            # exception ended this opening on this line. "No rate" refuses a
            # stock (concentration has no value to judge) but not a currency
            # pair, which that check does not apply to - so the refusal is
            # made here, for every instrument, in words (BUG-402). Opens
            # only: this is the non-exit branch. Nothing has been reserved
            # or sent.
            rates_error = exchange_rates_unreadable(self)
            if rates_error is not None:
                logging.warning(
                    'opening order not sent: %s %s %s (conId %s): the exchange rates of the account '
                    'could not be read (%s: %s)',
                    action, quantity, getattr(contract, 'symbol', '?'), getattr(contract, 'conId', '?'),
                    type(rates_error).__name__, rates_error)
                return SuccessFail.fail(error=EXCHANGE_RATES_UNREADABLE)

            converted = value_of_an_opening(self, position_value, contract)
            position_value_evaluable = position_value_evaluable and converted is not None
            position_value = converted if converted is not None else 0.0
            try:
                # Said only for the opening part of a position-crossing
                # order (BUG-426); for any other order the call is the one
                # it was.
                aggregate_value = self.aggregate_position_value(
                    contract, action, quantity, position_value,
                    **({'opening_part': True} if force_open else {}))
            except WorkingOrdersUnreadableError as ex:
                # Working openings on this instrument are part of the
                # concentration input. Unreadable is unevaluable: refuse.
                logging.error('refusing open (fail-closed): %s', ex)
                return SuccessFail.fail(error=f'Risk gate: concentration unevaluable — {ex}')
            except OpeningPositionUnreadError as ex:
                # A currency pair whose position read failed: refused where
                # the gate below refuses a stock in that state, in the same
                # sentence with the reason (a pair is exempt from the check
                # that refuses the stock, and was placed). Opens only: this
                # is the non-exit branch. Nothing has been reserved or sent.
                logging.error(
                    'refusing open (fail-closed): %s %s %s (conId %s): %s',
                    action, quantity, getattr(contract, 'symbol', '?'), getattr(contract, 'conId', '?'), ex)
                return SuccessFail.fail(error=f'Risk gate: {ex}')
            # The gate reads the order history from the trading database. On
            # this thread - the event loop, inside the account order lock -
            # that read stopped the whole service for as long as another
            # process held the file (BUG-68). RiskGate makes it in a worker
            # thread under a deadline and refuses the opening when it is not
            # back (owner decision 16a): evaluate_off_loop, the same question
            # with the same inputs. A gate whose class has no such method
            # reads no history off the loop and is asked as before.
            if hasattr(type(self.risk_gate), 'evaluate_off_loop'):
                gate_result = await self.risk_gate.evaluate_off_loop(
                    signal=signal,
                    open_order_count=inputs.open_order_count,
                    daily_pnl=inputs.daily_pnl,
                    portfolio_value=inputs.portfolio_value,
                    position_value=position_value,
                    daily_pnl_evaluable=inputs.daily_pnl_evaluable,
                    portfolio_value_evaluable=inputs.portfolio_value_evaluable,
                    position_value_evaluable=position_value_evaluable,
                    sec_type=contract.secType or '',
                    aggregate_position_value=aggregate_value,
                )
            else:
                gate_result = self.risk_gate.evaluate(
                    signal=signal,
                    open_order_count=inputs.open_order_count,
                    daily_pnl=inputs.daily_pnl,
                    portfolio_value=inputs.portfolio_value,
                    position_value=position_value,
                    daily_pnl_evaluable=inputs.daily_pnl_evaluable,
                    portfolio_value_evaluable=inputs.portfolio_value_evaluable,
                    position_value_evaluable=position_value_evaluable,
                    sec_type=contract.secType or '',
                    aggregate_position_value=aggregate_value,
                )
            if not gate_result.approved:
                # The gate's reason can name the order's owner (the turnover
                # cap: "daily turnover cap for <owner>: ..."), which the
                # caller supplies, and holds no marker of its own: its class
                # is stated, so that an owner called UNKNOWN is refused as
                # finally as any other (BUG-180) - where the server READ the
                # order as opening when it classified it, and only there.
                # This branch also holds a physical close whose position was
                # not read at classification ("not an exit", fail-closed).
                # The waits above lie between that read and this line, and a
                # read that answers again lets the gate be asked in full: the
                # cap then refuses the close in the owner's name. No class is
                # stated for it, so its words are read as they always were,
                # and a refusal filed "may be asked again" goes out under the
                # same id once the position is readable. Decided on the
                # classifier's read (read_as_opening), never on one made here:
                # the read made here can only WITHDRAW the statement. Shares
                # the broker had not reported at classification read "nothing
                # held"; when they are reported during the waits the order is
                # the close it always was, and it gets no class either.
                gate_refusal = SuccessFail.fail(error=f'Risk gate: {gate_result.reason}')
                if force_open or (read_as_opening and self._read_as_opening(contract, action, quantity)):
                    gate_refusal.refusal_class = REFUSAL_PLAIN
                return gate_refusal
            # New dict, not gate_result.checks by reference — mutating that would
            # rewrite the gate's own record. The leverage entries ride along so
            # the token minted below carries the full picture, including any
            # dimension that was skipped rather than passed.
            entry_checks = {**gate_result.checks, **leverage_checks}

            # 5. Server-side notional-tier approver gate (Phase 2). Delegated to
            # the single, unified enforcement point on the Trader — it values
            # the OPENING portion at max(client-limit, live snapshot) (a
            # proposer can't forge it downward), fails CLOSED when the notional
            # can't be valued, and NEVER gates a pure exit. Called here inside
            # the open branch (exits routed away above by is_exit); the direct
            # order path calls the same method unconditionally.
            tier_error = await self.enforce_approver_tier(
                contract, action, quantity,
                spec.order_type, spec.limit_price, approver_key,
                force_open=force_open)
            if tier_error is not None:
                return SuccessFail.fail(error=tier_error)

        async def _place_and_wait(
            c: Contract, o: Order, leg_is_exit: bool = False,
            leg_checks: Optional[dict] = None,
            leg_reason: ExitReason = ExitReason.PROTECTIVE_CHILD,
        ) -> Optional[Trade]:
            """Place a single child order and await the IB ack. Returns the
            Trade object or None on failure (observer emitted on_error)."""
            event = asyncio.Event()
            result: Dict[str, Optional[Trade]] = {'trade': None}
            errors: list[Exception] = []

            def _on_next(trade: Trade):
                result['trade'] = trade
                event.set()

            def _on_error(error):
                errors.append(error)
                event.set()

            # leg_reason defaults to PROTECTIVE_CHILD because the TP/SL legs are
            # the callers passing leg_is_exit=True; the entry leg overrides it with
            # the predicate's verdict. A protective leg is exit-class by
            # CONSTRUCTION — its entry is staged transmit=False and has not filled,
            # so there is no position to classify against yet.
            approved = mint_approved_order(
                c, o, is_exit=leg_is_exit, checks=leg_checks or {},
                exit_reason=leg_reason)
            obs = await self.executioner.subscribe_place_order_direct(approved)
            disposable = obs.pipe(ops.take(1)).subscribe(Observer(
                on_next=_on_next,
                on_error=_on_error,
                on_completed=event.set,
            ))
            try:
                await asyncio.wait_for(event.wait(), timeout=8.0)
            except TimeoutError as ex:
                raise RuntimeError('UNKNOWN: broker submission did not return a receipt') from ex
            finally:
                disposable.dispose()
            if errors and trades and isinstance(errors[0], OrderNotSentRefusal):
                # This leg met a closed socket AFTER an earlier order of the
                # same placement was handed to ib_async. The proof is about
                # ONE order: this leg was not sent and its own reservation is
                # released. The placement is not thereby "nothing was sent" -
                # the entry is reserved and may be at the gateway, and no
                # cancel can be sent for it on a closed socket. The refusal
                # does not read UNKNOWN, so without this it would fall to
                # the `return None` below, and the caller would answer "order
                # rejected; entry rolled back" and try the cancel anyway. It
                # is raised as what the placement is: an unconfirmed send,
                # as it was before the chokepoint could tell this leg apart.
                raise RuntimeError(
                    f'UNKNOWN: broker submission did not return a receipt: order {getattr(o, "orderId", "?")} '
                    'of this placement was not sent (the IB socket was not connected when it was handed '
                    f'over), after order(s) {[getattr(t.order, "orderId", "?") for t in trades]} of the same '
                    'placement had been handed to IB; those may be at the gateway and no cancel was sent '
                    'for them')
            if errors and ('UNKNOWN:' in str(errors[0]) or leg_reason is ExitReason.POSITION_CLASSIFIED):
                raise RuntimeError(str(errors[0]))
            return result['trade']

        def _cancel_trade_safely(trade: Optional[Trade]) -> None:
            """Best-effort cancel of a staged (transmit=False) child order."""
            if trade is None or not getattr(trade, 'order', None):
                return
            try:
                self.client.ib.cancelOrder(trade.order)
            except Exception as ex:
                logging.warning(
                    'failed to cancel partial bracket leg %s: %s',
                    getattr(trade.order, 'orderId', '?'), ex,
                )

        try:
            if spec.exit_type == 'BRACKET':
                entry = _build_entry(**common)
                entry.transmit = False

                entry_trade = await _place_and_wait(
                    contract, entry, leg_is_exit=is_exit, leg_checks=entry_checks,
                    leg_reason=ExitReason.POSITION_CLASSIFIED)
                if entry_trade is None:
                    return SuccessFail.fail(error='Failed to place entry order')

                trades.append(entry_trade)
                parent_id = entry_trade.order.orderId

                # Take-profit
                tp = new_limit_order(
                    action=reverse_action,
                    totalQuantity=quantity,
                    # spec.validate() guarantees take_profit_price is non-None for BRACKET exits; ib_async stub-types lmtPrice as int|float.
                    lmtPrice=spec.take_profit_price,
                    parentId=parent_id,
                    # The entry's owner name, so a leg's fill lands in the
                    # ledger beside its entry (a blank name is recorded as
                    # 'order') and the leg belongs to the same owner class.
                    orderRef=algo_name,
                    transmit=False,
                    account=self.ib_account,
                    tif=_leg_tif,
                    outsideRth=spec.outside_rth,
                )
                tp_trade = await _place_and_wait(contract, tp, leg_is_exit=True)
                if tp_trade is None:
                    # Roll back the staged entry — it was transmit=False so no
                    # market-side exposure yet; cancelling keeps the book
                    # consistent with the caller's understanding that the
                    # bracket failed atomically.
                    _cancel_trade_safely(entry_trade)
                    return SuccessFail.fail(
                        error='Bracket aborted: take-profit order rejected; entry rolled back'
                    )
                trades.append(tp_trade)

                # Stop-loss (transmit=True triggers the whole bracket)
                sl = new_stop_order(
                    action=reverse_action,
                    totalQuantity=quantity,
                    # spec.validate() guarantees stop_loss_price is non-None for BRACKET exits; ib_async stub-types stopPrice as int|float.
                    stopPrice=spec.stop_loss_price,
                    parentId=parent_id,
                    # The entry's owner name, so a leg's fill lands in the
                    # ledger beside its entry (a blank name is recorded as
                    # 'order') and the leg belongs to the same owner class.
                    orderRef=algo_name,
                    transmit=True,
                    account=self.ib_account,
                    tif=_leg_tif,
                    outsideRth=spec.outside_rth,
                )
                sl_trade = await _place_and_wait(contract, sl, leg_is_exit=True)
                if sl_trade is None:
                    # Same as above: cancel TP + entry before the bracket is
                    # ever transmitted to the market.
                    _cancel_trade_safely(tp_trade)
                    _cancel_trade_safely(entry_trade)
                    return SuccessFail.fail(
                        error='Bracket aborted: stop-loss order rejected; entry + TP rolled back'
                    )
                trades.append(sl_trade)

            elif spec.exit_type == 'TRAILING_STOP':
                entry = _build_entry(**common)
                entry.transmit = False

                entry_trade = await _place_and_wait(
                    contract, entry, leg_is_exit=is_exit, leg_checks=entry_checks,
                    leg_reason=ExitReason.POSITION_CLASSIFIED)

                if entry_trade is None:
                    return SuccessFail.fail(error='Failed to place entry order')

                trades.append(entry_trade)
                parent_id = entry_trade.order.orderId

                trail = new_order(
                    orderType='TRAIL',
                    action=reverse_action,
                    totalQuantity=quantity,
                    parentId=parent_id,
                    # The entry's owner name, so a leg's fill lands in the
                    # ledger beside its entry (a blank name is recorded as
                    # 'order') and the leg belongs to the same owner class.
                    orderRef=algo_name,
                    transmit=True,
                    account=self.ib_account,
                    tif=_leg_tif,
                    outsideRth=spec.outside_rth,
                )
                if spec.trailing_stop_percent:
                    set_order_number(trail, 'trailingPercent', spec.trailing_stop_percent)
                elif spec.trailing_stop_amount:
                    set_order_number(trail, 'auxPrice', spec.trailing_stop_amount)

                trail_trade = await _place_and_wait(contract, trail, leg_is_exit=True)
                if trail_trade is None:
                    # All-or-nothing: the trailing stop is what transmits the
                    # staged (transmit=False) entry. If it failed, roll back the
                    # entry so we don't leave a zombie staged order and, crucially,
                    # don't report success for an unprotected/undelivered order.
                    _cancel_trade_safely(entry_trade)
                    return SuccessFail.fail(
                        error='Trailing-stop aborted: protective leg rejected; entry rolled back'
                    )
                trades.append(trail_trade)

            elif spec.exit_type == 'STOP_LOSS':
                entry = _build_entry(**common)
                entry.transmit = False

                entry_trade = await _place_and_wait(
                    contract, entry, leg_is_exit=is_exit, leg_checks=entry_checks,
                    leg_reason=ExitReason.POSITION_CLASSIFIED)

                if entry_trade is None:
                    return SuccessFail.fail(error='Failed to place entry order')

                trades.append(entry_trade)
                parent_id = entry_trade.order.orderId

                sl = new_stop_order(
                    action=reverse_action,
                    totalQuantity=quantity,
                    # spec.validate() guarantees stop_loss_price is non-None for STOP_LOSS exits; ib_async stub-types stopPrice as int|float.
                    stopPrice=spec.stop_loss_price,
                    parentId=parent_id,
                    # The entry's owner name, so a leg's fill lands in the
                    # ledger beside its entry (a blank name is recorded as
                    # 'order') and the leg belongs to the same owner class.
                    orderRef=algo_name,
                    transmit=True,
                    account=self.ib_account,
                    tif=_leg_tif,
                    outsideRth=spec.outside_rth,
                )

                sl_trade = await _place_and_wait(contract, sl, leg_is_exit=True)
                if sl_trade is None:
                    # All-or-nothing: the stop-loss transmits the staged
                    # (transmit=False) entry. If it failed, roll back the entry
                    # rather than returning success for an unprotected order.
                    _cancel_trade_safely(entry_trade)
                    return SuccessFail.fail(
                        error='Stop-loss aborted: protective leg rejected; entry rolled back'
                    )
                trades.append(sl_trade)

            else:
                # NONE — simple entry only
                entry = _build_entry(**common)
                entry.transmit = True

                entry_trade = await _place_and_wait(
                    contract, entry, leg_is_exit=is_exit, leg_checks=entry_checks,
                    leg_reason=ExitReason.POSITION_CLASSIFIED)
                if entry_trade is None:
                    return SuccessFail.fail(error='Failed to place entry order')
                trades.append(entry_trade)

            # Confirm IB actually ACCEPTED the order — the placeOrder echo above
            # returns a Trade even for an order IB then rejects. Only an explicit
            # rejection downgrades to failure; a slow (timeout) status leaves the
            # result as success, because the order is placed and may be working
            # and reporting failure there would be the more dangerous lie.
            # (Since 2026-12 one more reply is not a success: an entry that
            # stands beside a protective leg the broker has already ended -
            # answered UNKNOWN, with nothing cancelled. See _dead_leg_report.)
            tracker = getattr(self, 'order_tracker', None)
            if tracker is not None and trades:
                entry_id = int(getattr(trades[0].order, 'orderId', 0) or 0)
                if entry_id:
                    verdict = await tracker.wait_decisive(entry_id, timeout=8.0, trade=trades[0])
                    if verdict == 'rejected':
                        for t in trades:
                            _cancel_trade_safely(t)
                        reason = tracker.latest_status(entry_id, trade=trades[0]) or 'rejected'
                        # The prefix is read by callers ('rejected', 'entry
                        # status='); what follows it says what the status word
                        # alone hides: a fill that stands, and the cancel just
                        # sent for the legs of an entry that had filled.
                        rejection = (f'Order rejected by IB (entry status={reason})'
                                     f'{_ended_entry_fill_note(trades)}')
                        if is_exit and _PUT_BACK_ON_REJECTION.get():
                            # Owner decision 4: "after an IB rejection on an
                            # operator command the cancelled exits are put
                            # back no larger than the live position". The
                            # broker has refused this closing entry, so the
                            # working exits it cancelled to make room for
                            # itself are re-placed, each sized by the position
                            # read at that moment (_restore_displaced). HERE,
                            # inside the intent that cancelled them and the
                            # same hold of the order lock: the re-placed
                            # orders are reserved under that intent, and the
                            # report that follows the placement finds the
                            # record read and adds nothing.
                            #
                            # Only for an entry that was itself placed as an
                            # exit: nothing is cancelled for an opening one,
                            # and the record an opening HALF finds is its
                            # closing half's, which is at the broker - an exit
                            # put back beside it would displace it. Only on
                            # the operator's door (see _PUT_BACK_ON_REJECTION):
                            # the executor's approve and the emergency close
                            # report, as before. And only on this verdict: an
                            # answer that has not come is not a rejection.
                            executioner = getattr(self, 'executioner', None)
                            cancelled_for_it = (executioner.pop_displaced()
                                                if hasattr(executioner, 'pop_displaced') else [])
                            if isinstance(cancelled_for_it, list) and cancelled_for_it:
                                put_back_note = await self._displaced_note(
                                    cancelled_for_it, getattr(contract, 'symbol', '?'), restore=True)
                                if put_back_note:
                                    rejection = f"{rejection.rstrip('.')}.{put_back_note}"
                        return SuccessFail.fail(error=rejection)
                    # The entry stands. A protective leg the broker has
                    # already ended unfilled is reported - UNKNOWN, never a
                    # bare success - and nothing is cancelled, sent or waited
                    # for. Only an opening group has legs: a closing entry's
                    # were dropped when it was classified.
                    dead_legs = _dead_leg_report(tracker, trades)
                    if dead_legs:
                        return SuccessFail.fail(error=dead_legs)

            return SuccessFail.success(obj=trades)

        except Exception as ex:
            logging.error(f'place_expressive_order error: {ex}')
            return SuccessFail.fail(error=str(ex), exception=ex)

    async def place_standalone_order(
        self, contract: Contract, action: str, quantity: float, order_type: str,
        aux_price: float = 0, limit_price: float = 0, trailing_percent: float = 0,
        tif: str = 'GTC', outside_rth: bool = True, order_ref: str = '',
        client_intent_id: str = '', oca_group: str = '',
    ) -> SuccessFail:
        args = (contract, action, quantity, order_type)
        kwargs = dict(aux_price=aux_price, limit_price=limit_price,
                      trailing_percent=trailing_percent, tif=tif,
                      outside_rth=outside_rth, order_ref=order_ref,
                      # Left out where there is none: the request is known by what it states, and stays the one it was.
                      **({'oca_group': oca_group} if oca_group else {}))
        # The position picture (the owner's answer A of 2026-12-16): a
        # protective order asked right after the fill it protects - the
        # executor's stop after its opening fill - used to be refused as "does
        # not reduce the live broker position" on the picture from before the
        # fill. It waits HERE, before the lock, for the report (and for a
        # connection's first positions read), at most POSITION_PICTURE_WAIT_S,
        # and is then judged as before. No position is read before the lock
        # on this path, so a row without a size is not looked for here.
        if (getattr(self, '_order_lock_owner', None) is not asyncio.current_task()
                and self._position_picture_behind(contract)):
            await self._wait_for_the_position_picture(contract)
        _position_picture_wait_is_over()
        return await self._run_order_intent('protective', client_intent_id,
                                           self._place_standalone_order, args, kwargs)

    async def resize_position(self, contract: Contract, target_quantity: float,
                              client_intent_id: str = '') -> SuccessFail:
        """Submit a trim of a position that has no working exits on that side.

        A position WITH working exits (a protective stop, in one tranche or
        several) is deferred before any order is changed: IB cannot move a
        working order into an OCA group with the trim (error 10327, validated
        on paper 2026-11-15 — see ``_resize_position``), so there is no
        broker-side handoff of protection, and one full-size stop cannot be
        split atomically either. Success means submitted; callers reconcile
        executions before treating the target as achieved.
        """
        # A trim does NOT wait for the position picture (the owner's answer A
        # of 2026-12-16 is built at the other order entries): under the lock
        # it asks the broker for the account's positions itself - a round
        # trip, not the list an event keeps - and is sized on that answer.
        return await self._run_order_intent(
            'resize', client_intent_id, self._resize_position,
            (contract, target_quantity), {})

    async def _resize_position(self, contract: Contract, target_quantity: float) -> SuccessFail:
        if not math.isfinite(target_quantity) or int(contract.conId or 0) <= 0:
            return SuccessFail.fail(error='resize requires finite target and exact conId')
        try:
            # Bounded and single-flight: these run under the account order lock.
            snapshot = await single_flight(
                self.client.ib, 'openOrders', self.client.ib.reqOpenOrdersAsync, 10.0)
            positions = await single_flight(
                self.client.ib, 'positions', self.client.ib.reqPositionsAsync, 10.0)
        except Exception as ex:
            return SuccessFail.fail(error=f'DEFERRED: complete broker state unavailable: {ex}')
        held = sum(float(p.position) for p in positions
                   if p.account == self.ib_account and p.contract.conId == contract.conId)
        # What a resize may send is decided by the pure, contracted
        # trader.trading.resize_plan: only a target strictly inside the
        # position, on its own side of zero, is a trim. This order is minted
        # exit-class below, so that decision is its only bound.
        plan = resize_rule.resize_plan(held, target_quantity)
        if plan.verdict == resize_rule.UNCHANGED:
            return SuccessFail.success(obj={'status': 'UNCHANGED', 'order_ids': []})
        if plan.verdict != resize_rule.TRIM:
            return SuccessFail.fail(error=plan.reason)
        action, trim_qty = plan.action, plan.quantity
        working = [t for t in snapshot
                   if t.contract.conId == contract.conId and t.order.account == self.ib_account
                   and t.order.action == action
                   and t.orderStatus.status not in {'Cancelled', 'ApiCancelled', 'Filled', 'Inactive'}]
        if working:
            # A position with working exits on this side is NOT resized here,
            # and nothing about those orders is touched.
            #
            # The September 2026 protocol handed a matching protective tranche
            # to the trim by MODIFYING the working stop into a reduce-with-block
            # OCA group with it, and docs/REMEDIATION_2026-09-08.md said that
            # needed validating on paper. Validated 2026-11-15 (paper gateway,
            # a one-share GTC stop): IB answers the modification with error
            # 10327, "OCA group type revision is not allowed". An OCA group
            # exists only from an order's creation. Two consequences:
            #   * the confirmation could never succeed, so every protected
            #     trim ended UNKNOWN (the unit fake applied the edit locally,
            #     which is why the tests passed);
            #   * the rejected modification is not harmless. ib_async marks
            #     the session's Trade Cancelled on any order-level error, while
            #     the stop is still WORKING at the broker — until the next
            #     open-orders refresh, this process believes a live stop is
            #     gone.
            # So the modification is not sent. Replacing the tranche (cancel,
            # then a new stop created in an OCA group with the trim) is a
            # different protocol with its own restore-on-failure rules, and is
            # not implemented: the operator cancels or replaces the protection
            # explicitly.
            return SuccessFail.fail(error=(
                f'DEFERRED: {len(working)} working {action} order(s) protect this position and there is '
                'no handoff to a trim: IB refuses to add a working order to an OCA group (error 10327). '
                'No orders changed. Cancel or replace the protection explicitly (cancel / protect), '
                'or use close'))

        order = new_market_order(action, trim_qty, account=self.ib_account, transmit=True, tif=DEFAULT_TIF)
        observable = await self.executioner.subscribe_place_order_direct(
            mint_approved_order(contract, order, is_exit=True,
                                exit_reason=ExitReason.POSITION_CLASSIFIED))
        # (The words for a placement that returned without a receipt, which
        # the chokepoint never does: it answers with a trade or raises.)
        trade, failure = None, 'UNKNOWN: resize submission requires reconciliation: no receipt was returned'
        try:
            trade = await asyncio.wait_for(observable.pipe(ops.take(1)), timeout=8.0)
        except Exception as ex:
            failure = f'UNKNOWN: resize submission requires reconciliation: {ex}'
            # A trim refused BEFORE any broker order was reserved for it - no
            # route, a malformed order, no order id, the shares held by an
            # earlier send - sent nothing, and "requires reconciliation" sent
            # the operator off to reconcile an order that does not exist
            # while the same reply was marked "nothing was sent" (BUG-187).
            # It says so, with the refusal's own reason. WORDS ONLY: the lead
            # keeps a marker the filing rule reads (_is_transient_refusal),
            # so the request is filed as before - it may be asked again under
            # the same id - where a bare refusal would be filed final.
            #
            # "No order was reserved" is this process's own memory of the
            # orders it reserved under the request (reserve_broker_order).
            # The UNKNOWN words stay for everything else: an order was
            # reserved (a lost receipt, the 8 s wait running out), a request
            # with no id to remember it under, and the chokepoint's typed
            # "order not sent" refusal - an order WAS reserved for that one
            # and released when the closed socket refused the hand-over.
            intent_id = _CURRENT_INTENT.get()
            if (intent_id and not isinstance(ex, OrderNotSentRefusal)
                    and not (getattr(self, '_intents_with_reserved_orders', None) or {}).get(intent_id)):
                failure = f'DEFERRED: trim not sent: {ex}; nothing was sent'
        # What the trim's placement cancelled, read by the placement that
        # caused it and still under its hold of the order lock (BUG-276).
        # "No working exit" was decided above from IB's answer to THIS
        # client's open-orders request; reduction coordination decides from
        # every working order the service knows of (working_trades). An exit
        # of the caller's own that the first read did not show is cancelled
        # by the trim, and until 2026-12 nothing here read the record: the
        # reply said NO_EXISTING_PROTECTION and the only trace was the
        # "never accounted for" ERROR when the next request took the lock.
        # REPORT ONLY: the same trim is sent, nothing more is deferred and
        # nothing is put back.
        symbol = getattr(contract, 'symbol', '?')
        displaced: list = []
        try:
            if hasattr(self.executioner, 'pop_displaced'):
                read = self.executioner.pop_displaced()
                displaced = read if isinstance(read, list) else []
        except Exception as ex:
            logging.error('resize_position: could not report the working exits this trim cancelled '
                          '(its result stands as it is): %s', ex)
        if trade is None:
            if displaced:
                # One sentence naming the cancelled order ids. It gives no
                # reason and so brings none of the words a reply is filed by:
                # the failure keeps the words it had - and is the reply
                # whatever the sentence runs into.
                try:
                    note = await self._displaced_note(displaced, symbol, restore=False, outcome_known=True)
                    failure = f"{failure.rstrip('.')}.{note}"
                except Exception as ex:
                    logging.error('resize_position: could not report the working exits this trim cancelled '
                                  '(its result stands as it is): %s', ex)
            return SuccessFail.fail(error=failure)
        # The target is echoed as a plain float: the reply crosses the RPC
        # boundary and is written into the intent journal, and a target that
        # arrived as a numpy integer or a 32-bit float was neither a Python
        # number nor something the journal could write (BUG-186). It is NOT
        # converted before the request's checksum (_run_order_intent).
        submitted = SuccessFail.success(obj={
            'status': 'SUBMITTED', 'order_ids': [trade.order.orderId],
            'target_quantity': float(target_quantity),
            'protection': 'NO_EXISTING_PROTECTION'})
        if displaced:
            try:
                from trader.trading.executioner import describe_displaced
                lines = describe_displaced(displaced)
                if lines:
                    submitted.warnings = lines
                    submitted.obj['protection'] = 'WORKING_EXITS_DISPLACED_BY_TRIM: ' + '; '.join(lines)
                    for line in lines:
                        logging.warning('resize_position: %s', line)
            except Exception as ex:
                logging.error('resize_position: could not report the working exits this trim cancelled '
                              '(its result stands as it is): %s', ex)
        return submitted

    async def _place_standalone_order(
        self,
        contract: Contract,
        action: str,
        quantity: float,
        order_type: str,
        aux_price: float = 0,
        limit_price: float = 0,
        trailing_percent: float = 0,
        tif: str = 'GTC',
        outside_rth: bool = True,
        order_ref: str = '',
        oca_group: str = '',
    ) -> SuccessFail:
        """Place a standalone order (e.g. protective stop for an existing position).

        order_type: 'STP' (stop), 'TRAIL' (trailing stop), 'LMT' (take-profit limit)

        ``order_ref`` stamps the order's orderRef — for auto-executor
        protective stops this is the strategy name, so a fired stop's fill
        is strategy-attributed in the event store like any other exit.

        This path is exit-class ONLY: the order must reduce the live broker
        position for its conId (a protective stop/trail/limit covering an
        existing position). Anything else — a BUY with no short, an oversized
        SELL — is an ungated exposure door and is refused. Deliberately no
        risk-limit checks beyond that: protective orders must never be
        refusable by limits.

        ``oca_group``: this order and the others of that name are alternatives,
        a stop and a target for the same shares. IB reduces the others by what
        one fills, with block (type 2: never two of them at once), and ends them
        with the last share (measured on paper, 2026-12-29). The coordination
        counts them once, and never ends one of them to make room for another.
        """
        if oca_group and not re.fullmatch(r'mmr-[0-9a-f]{12}', oca_group):
            return SuccessFail.fail(error=f'{oca_group!r} is no name of a group of exits; nothing was placed')
        # The working exits this placement's coordination cancelled, kept in
        # ONE variable from the moment the record is read: the handler at
        # the end reports this list. It used to read the executioner's
        # record a second time, find it taken, and say nothing about a stop
        # that was gone (BUG-223).
        displaced: list = []
        try:
            is_exit = self.order_reduces_exposure(contract, action, quantity)
            conid = int(getattr(contract, 'conId', 0) or 0)
            held = self._signed_position(conid) if conid > 0 else None
            if not is_exit:
                return SuccessFail.fail(
                    error=(
                        f'standalone orders are protective/exit-class only: '
                        f'{action} {quantity} {getattr(contract, "symbol", "?")} '
                        f'(conId {conid}) does not reduce the live broker position '
                        f'({"unreadable" if held is None else held})'
                    ))
            # order_reduces_exposure now treats an oversize close as exit-class
            # (a flip can't increase the same-direction exposure, so gates
            # mustn't refuse it). A PROTECTIVE order, though, must never exceed
            # the position it protects — an oversized leg would flip the book.
            # Clamp explicitly here (the caller's own qty is meant to match the
            # live position).
            eps = 1e-9 * max(1.0, abs(held or 0.0))
            if held is None or abs(float(quantity)) > abs(held) + eps:
                return SuccessFail.fail(
                    error=(
                        f'standalone order quantity {quantity} exceeds the live '
                        f'{getattr(contract, "symbol", "?")} position '
                        f'({"unreadable" if held is None else held}) — a protective '
                        f'leg must not exceed the position it protects'))

            if order_type == 'STP':
                order = new_stop_order(
                    action=action,
                    totalQuantity=quantity,
                    stopPrice=aux_price,
                    account=self.ib_account,
                    tif=tif,
                    outsideRth=outside_rth,
                    transmit=True,
                )
            elif order_type == 'TRAIL':
                order = new_order(
                    orderType='TRAIL',
                    action=action,
                    totalQuantity=quantity,
                    account=self.ib_account,
                    tif=tif,
                    outsideRth=outside_rth,
                    transmit=True,
                )
                if trailing_percent:
                    set_order_number(order, 'trailingPercent', trailing_percent)
                elif aux_price:
                    set_order_number(order, 'auxPrice', aux_price)
            elif order_type == 'LMT':
                order = new_limit_order(
                    action=action,
                    totalQuantity=quantity,
                    lmtPrice=limit_price,
                    account=self.ib_account,
                    tif=tif,
                    outsideRth=outside_rth,
                    transmit=True,
                )
            else:
                return SuccessFail.fail(error=f'Unsupported order_type: {order_type}')

            if order_ref:
                order.orderRef = order_ref
            if oca_group:
                order.ocaGroup, order.ocaType = oca_group, 2

            task = asyncio.Event()
            result_trade: Optional[Trade] = None
            errors: list[Exception] = []

            def on_next(trade: Trade):
                nonlocal result_trade
                result_trade = trade
                task.set()

            def on_error(error):
                errors.append(error)
                task.set()

            # Standalone orders are exit-class ONLY (validated above): mint a
            # protective-child token. No gate ran, so checks are empty.
            observable = await self.executioner.subscribe_place_order_direct(
                mint_approved_order(contract, order, is_exit=True,
                        exit_reason=ExitReason.VALIDATED_STANDALONE))
            observable.pipe(ops.take(1)).subscribe(Observer(on_next=on_next, on_error=on_error, on_completed=lambda: None))
            await task.wait()
            # A record that cannot be READ must not cost the reply of an
            # order that is accepted (BUG-224): the error is kept, and only a
            # placement that FAILED raises it again, to be answered by the
            # handler at the end exactly as before.
            unread: Optional[Exception] = None
            try:
                read = self.executioner.pop_displaced() if hasattr(self.executioner, 'pop_displaced') else []
                displaced = read if isinstance(read, list) else []
            except Exception as ex:
                unread = ex
            # Whether THIS protective order went out smaller than asked
            # (BUG-206). Read here, before any put-back below passes through
            # the chokepoint again, and reported by the accepted branch only.
            cuts = take_cuts(getattr(self, 'executioner', None))

            if not result_trade:
                if unread is not None:
                    raise unread
                # Coordination may already have cancelled the working stop this
                # order was to replace. Returning the bare error left the
                # position unprotected without saying so (AUDIT_2026-11-14 B1.9).
                failure = str(errors[0]) if errors else 'Failed to place standalone order'
                if errors and isinstance(errors[0], OrderNotSentRefusal):
                    # The chokepoint's not-sent refusal: ib_async refused the
                    # send on a socket that was not connected. It does not
                    # read UNKNOWN - nothing left this process, and the reply
                    # says so - and it is no licence to restore either. A
                    # re-placement would go out on the link that has just
                    # refused a send (and end "COULD NOT BE RESTORED"); when
                    # the reconnect has completed meanwhile it would be the
                    # old stop at its old size, with no position read. So it
                    # is told by its TYPE and handled as an UNKNOWN is:
                    # nothing is re-placed and the cancelled order ids are
                    # named. The sentence gives no reason for it - "its
                    # outcome is unknown" would be false of an order that
                    # was not sent, and 'unknown' is a word a reader files a
                    # reply by. Whether these exits are put back once the
                    # link is up is the owner's decision (decision 4 speaks
                    # of an IB rejection).
                    note = await self._account_for_displaced(
                        displaced, getattr(contract, 'symbol', '?'), restore=False, outcome_known=True)
                else:
                    # A failure that puts nothing back (the line below, as
                    # before) and stopped the request before any order was
                    # reserved for it - coordination's own stops: a second
                    # cancel that was not confirmed, a position that could
                    # not be read after the cancel - gives the TRUE reason in
                    # its sentence: the reply this is appended to is marked
                    # "nothing was sent", and "its outcome is unknown" beside
                    # that was false (BUG-222). What is not known is the
                    # state of the OTHER working exits. "No order was
                    # reserved" is this process's own record of the request
                    # (reserve_broker_order), not a word of the failure.
                    # Words only: the failure keeps its own lead, so the
                    # request is filed as it was; and the flag says nothing
                    # where the exits ARE put back.
                    unsent = {'nothing_sent': True} if self._reserved_under_the_request() == frozenset() else {}
                    note = await self._account_for_displaced(
                        displaced, getattr(contract, 'symbol', '?'), **unsent,
                        restore=not failure.startswith('UNKNOWN'))
                return SuccessFail.fail(error=(failure.rstrip('.') + '.' + note) if note else failure)

            # A receipt is not acceptance: wait for IB's verdict before
            # claiming the position is protected (trader.trading.order_acceptance).
            from trader.trading.order_acceptance import ENDED, REJECTED, UNCONFIRMED, await_acceptance
            verdict, detail = await await_acceptance(
                result_trade, timeout=getattr(self, 'ACCEPTANCE_TIMEOUT_S', 4.0))
            if unread is not None and verdict in (ENDED, REJECTED):
                raise unread
            if verdict == ENDED:
                # Over, and not by IB's word against it (order_acceptance):
                # some of it traded before it ended, or a cancel that was
                # requested ended it. It protects nothing, so this is a
                # failure - but the exits it displaced are NOT put back. After
                # a fill they were sized for the position before it traded (a
                # sell stop for 100 over the 70 left, or over none); after a
                # cancel request - `cancel` and `cancel-all` take no order
                # lock and can land inside this wait - a stop put back would
                # be an order placed after the operator's own cancel. They
                # are named, and nothing is cancelled or placed.
                symbol = getattr(contract, 'symbol', '?')
                msg = (f'protective {order_type} {action} {quantity:g} {symbol} '
                       f'(order {result_trade.order.orderId}) is NOT working: {detail}.')
                msg += await self._account_for_displaced(displaced, symbol, restore=False, outcome_known=True)
                logging.error(msg)
                return SuccessFail.fail(error=msg)
            if verdict != REJECTED:
                # The order is placed and this is its reply. The bookkeeping
                # from here on - the watch, and the list of the working exits
                # it cancelled - is extra information on that reply: when it
                # fails the reply goes out as the success it is, with ONE
                # warning that exits may have been cancelled and could not be
                # listed, and the failure is logged at ERROR (BUG-224; the
                # direct order door does the same). It used to turn a placed,
                # accepted stop into an UNKNOWN failure.
                ok = SuccessFail.success(obj=result_trade)
                # The time in force the order was PLACED with, as a field of
                # the reply (the report-only part of decision 150, BUG-242):
                # an order that arrives with none is given DAY by the last
                # check before the send, with a WARNING in the trader's log
                # only, and a DAY stop is gone at the close while the reply
                # read "protected". What an empty value should become is the
                # owner's; this states what it became. A field of its own:
                # `warnings` is where cancelled exits are named.
                try:
                    setattr(ok, 'time_in_force', str(getattr(result_trade.order, 'tif', '') or ''))
                except Exception as ex:
                    logging.error('place_standalone_order: could not state the time in force of the order '
                                  '(its result stands as it is): %s', ex)
                try:
                    if verdict == UNCONFIRMED:
                        # Kept on no verdict at all. If the broker ends it later
                        # without its ever having worked, that is said (once).
                        from trader.trading.executioner import split_displaced
                        cancelled_for_it = split_displaced(
                            displaced, getattr(self, 'trading_runtime_ib_client_id', None))[0]
                        self._watch_kept_protective(
                            result_trade, getattr(contract, 'symbol', '?'),
                            [getattr(order, 'orderId', '?') for _contract, order, _remaining in cancelled_for_it])
                    if displaced:
                        from trader.trading.executioner import describe_displaced
                        lines = describe_displaced(displaced)
                        for line in lines:
                            logging.warning('place_standalone_order: %s', line)
                        ok.warnings = lines
                except Exception as ex:
                    unread = ex
                if unread is not None:
                    logging.error(
                        'place_standalone_order: could not list the working exits this order cancelled (its '
                        'result stands as it is): %s: %s', type(unread).__name__, unread)
                    ok.warnings = ['working exit order(s) may have been cancelled to make room for this order '
                                   'and could not be listed: check `mmr orders`']
                if cuts:
                    # The stop covers less than was asked: other working
                    # orders, or an earlier send IB has not confirmed, hold
                    # the rest. Said in a field of its own - `warnings` is
                    # read as "replaced", the word for a cancelled exit.
                    setattr(ok, 'cut', cuts)
                return ok

            symbol = getattr(contract, 'symbol', '?')
            msg = (f'IB REJECTED protective {order_type} {action} {quantity:g} {symbol} '
                   f'(order {result_trade.order.orderId}): {detail}.')
            msg += await self._account_for_displaced(displaced, symbol, restore=True)
            # Read AFTER any put-back: its room-making may have ended the
            # order this reply calls rejected (BUG-221; a read, nothing more).
            msg += _called_rejected_and_still_open(result_trade, symbol)
            logging.error(msg)
            return SuccessFail.fail(error=msg)

        except Exception as ex:
            logging.error(f'place_standalone_order error: {ex}')
            # Whatever was displaced is still gone. The new order's fate is
            # not known here (the failure can follow its placement), so say
            # so instead of re-placing a second reduction beside it.
            leftover: list = []
            try:
                read = self.executioner.pop_displaced() if hasattr(self.executioner, 'pop_displaced') else []
                leftover = read if isinstance(read, list) else []
            except Exception:
                pass
            # What this placement is known to have cancelled: the list it
            # had already read when the error came (while it waited for IB's
            # verdict, or while it put the old exits back), and whatever is
            # still on the executioner's record (an error before the read).
            # Through the guarded wrapper the close path uses: the sentence
            # is extra information on this failure and must not replace it.
            # REPORT ONLY: nothing is placed or cancelled here.
            note = await self._displaced_note(
                (list(displaced) if isinstance(displaced, list) else []) + leftover,
                getattr(contract, 'symbol', '?'), restore=False)
            # ... and the failure always has words. It used to be built from
            # the exception alone when the record was empty: `protect`
            # printed "Failed to place protective order: None" and the
            # journal row's reason was empty (BUG-223).
            words = f'{type(ex).__name__}: {ex}'
            if leftover:
                # The reply this handler always gave when the record still
                # held something: words only, filed by them.
                return SuccessFail.fail(error=f'{words}.{note}' if note else words)
            failed = SuccessFail.fail(error=f'{words}.{note}' if note else words, exception=ex)
            # Where the failure had no words it was filed as a plain refusal
            # whenever no order had been reserved for the request. The words
            # are the exception's own text and may hold a marker the filing
            # rule reads (UNKNOWN: / DEFERRED:); the class is stated so that
            # the request is filed exactly as it was (_is_transient_refusal).
            # With an order reserved the request is filed UNKNOWN whatever is
            # stated here.
            failed.refusal_class = REFUSAL_PLAIN
            return failed

    def _watch_kept_protective(self, trade: Any, symbol: str, displaced_ids: list) -> None:
        """Say it when a protective order that was KEPT without a verdict is
        ended by the broker without ever having worked.

        A protective order whose acceptance wait ends with no word from the
        broker - or with nothing but notices about a live order - is kept:
        `protect` answers success, an exit put back is reported re-placed. If
        the broker then ends that order (a hold that fails), nothing protects
        the instrument: the exits it had displaced were cancelled for it and
        the request that could have said so has answered. Until 2026-12-15
        nothing said so at all (the owner's answer of that day: "a kept stop
        that never worked and is then ended brings the old stop back or is
        said at ERROR").

        This is the ERROR, once per order. Nothing is placed or cancelled
        here: putting the old stop back at this point would be a placement
        nobody is waiting for, under the order lock, sized for a position
        read when it was displaced, whose coordination could cancel a stop
        placed since. That part is not built.

        Silent, and the watch over, when the order works or trades (from
        then on it is a working order like any other), and when it ends
        after a cancel was requested for it (``order_acceptance.ENDED``: the
        operator's `cancel`, the executor's own, coordination's - the ending
        was asked for). The watch is on this connection's Trade object: a
        connection that is rebuilt ends it without a word, as before.

        ENDED means over at the broker (Cancelled / ApiCancelled /
        Inactive). ``classify`` also answers REJECTED for an order that is
        still LIVE under the marker of a warning that is no notice (434, a
        399 text that is not the hold): the broker has not ended that order
        and can still take it, so nothing is said and the watch goes on, as
        it does while there is no verdict.
        """
        from trader.trading.order_acceptance import REJECTED, UNCONFIRMED, classify, ever_worked, is_over
        try:
            event = trade.statusEvent

            def on_status(*_args: Any) -> None:
                try:
                    verdict, detail = classify(trade)
                    if verdict == UNCONFIRMED:
                        return
                    if verdict == REJECTED and not is_over(trade):
                        return
                    event.disconnect(on_status)
                    if verdict != REJECTED or ever_worked(trade):
                        return
                    order = trade.order
                    replaced = (f'; the exit order(s) {displaced_ids} cancelled to make room for it were not '
                                f'put back' if displaced_ids else '')
                    logging.error(
                        '%s: protective %s %s %s (order %s) was kept at the end of its acceptance wait without '
                        'a working status, and the broker has now ended it (%s). It never worked and protects '
                        'nothing%s: %s HAS NO STOP from that request - check `mmr orders` and re-protect %s if '
                        'it is still held.',
                        symbol, order.orderType, order.action, f'{float(order.totalQuantity):g}', order.orderId,
                        detail, replaced, symbol, symbol)
                except Exception as ex:
                    logging.error('watch on kept protective order of %s failed: %s', symbol, ex)

            event.connect(on_status, keep_ref=True)
        except Exception as ex:
            logging.error('could not watch kept protective order of %s: %s', symbol, ex)

    async def _account_for_displaced(self, displaced: list, symbol: str, *, restore: bool,
                                     outcome_known: bool = False, nothing_sent: bool = False) -> str:
        """Text for a FAILED placement about the working exits that reduction
        coordination cancelled to make room for it; '' when there were none.

        ``restore=True`` re-places them (the replacement provably is not
        working: IB rejected it, or nothing was sent), each no larger than
        the position held at that moment; an exit with no position left to
        close is not re-placed and is named with that reason, never as
        UNPROTECTED (owner decision 4; ``_restore_displaced``).
        ``restore=False`` only
        reports — the replacement's outcome is unknown, and a re-placed stop
        would cancel it if it IS working (coordination displaces the caller's
        own reductions). Either way the caller is told; until 2026-11-14 only
        the IB-rejection path did either.

        ``outcome_known=True`` (with ``restore=False``) is for a caller whose
        reply already states what became of the placement - nothing was sent,
        or its own verdict - and that does not put exits back: the sentence
        then names the cancelled orders and gives no reason. "unknown" is one
        of the words a reader files a reply by, so a sentence appended to a
        reply that does not say it must not bring it in; and said of a direct
        order whose intent reserved no broker order - nothing was sent - it
        was simply false (BUG-30).

        ``nothing_sent=True`` (with ``restore=False``) is for the protective
        path stopped by an UNKNOWN refusal BEFORE any order was reserved for
        the request: the exits are still only named, and the reason given is
        the true one - the state of the other working exits could not be
        confirmed, and nothing was sent - where the default text said "its
        outcome is unknown" in a reply marked "nothing was sent" (BUG-222).
        The default text stays for a caller that really does not know what
        became of its order (a lost receipt).

        An entry for an order ANOTHER API client placed is neither: it was
        not cancelled by this client (the cancel request written for its
        order number cannot reach it) and it is never re-placed - a copy of
        it under MMR's name would be an order nobody asked MMR for, beside
        the original (BUG-217). It is named in a sentence of its own, which
        says whose order it is.

        Nor is an entry for an order whose cancel was REQUESTED and not
        confirmed before the wait ran out (``CancelNotConfirmed``): that
        order may still be working, so it is never re-placed and never
        called cancelled. The failure names it - a stop can be gone a moment
        later with nothing having said that a stop was touched (BUG-207).

        An exit that IS put back, and whose cancellation had already been
        asked for and not confirmed when this placement displaced it
        (``CancelAskedBeforeDisplaced``: the session's record of the order
        read PendingCancel just before coordination wrote its own cancel
        request), is put back like any other - same rule, same size -
        and the text says so after the sentence that names the put-back:
        which order it replaces, and the command that cancels it again (the
        owner's answer B of 2026-12-16: "Restore it and say so"). Until then
        the stop the operator had just asked to cancel was working again
        and the reply did not say that it was that stop. Words only; an
        order of which the record does not say it is not mentioned.
        """
        if not displaced:
            return ''
        from trader.trading.executioner import (
            outstanding_cancel_sentence, restored_after_cancel_asked_sentence, split_displaced)
        own_id = getattr(self, 'trading_runtime_ib_client_id', None)
        displaced, elsewhere, outstanding = split_displaced(displaced, own_id)
        # What is said about the entries that are not cancelled exits: the
        # cancels still outstanding first, then other clients' orders.
        not_ours = outstanding_cancel_sentence(outstanding, symbol, own_id)
        for _contract, order, _remaining in elsewhere:
            not_ours += (f' Working order {getattr(order, "orderId", "?")} belongs to API client '
                         f'{getattr(order, "clientId", "?")} and was not re-placed: it is not an exit this '
                         f'client cancelled (the cancel request sent for its order number cannot reach it).')
        if not_ours:
            logging.error('%s%s', symbol, not_ours)
        if not displaced:
            return not_ours
        if not restore:
            cancelled = [getattr(order, 'orderId', '?') for _contract, order, _remaining in displaced]
            reason = ('' if outcome_known else
                      ' because the state of the other working exits could not be confirmed (nothing was sent '
                      'for this request)' if nothing_sent else
                      ' because its outcome is unknown')
            text = (f' Working exit order(s) {cancelled} were CANCELLED to make room for this placement and '
                    f'were NOT re-placed{reason}: check `mmr orders` and re-protect '
                    f'{symbol} if it is still held.')
            logging.error('%s%s', symbol, text)
            return text + not_ours
        put_back = await self._restore_displaced(displaced)
        restored, lost = put_back
        text = ''
        if restored:
            text += f' Previous protective order(s) re-placed as {restored}.'
            # An exit that is back and whose cancellation had been asked for
            # before this placement displaced it: said, with the command that
            # cancels it again (the owner's answer B of 2026-12-16: "Restore
            # it and say so"). Words only, none of them one a reply is filed
            # by; `_restore_displaced` writes the same to the trader's log.
            text += restored_after_cancel_asked_sentence(getattr(put_back, 'cancel_asked', None))
        if lost:
            # What is working NOW decides the end of the sentence, not the
            # list of lost ids alone (BUG-220; a read, nothing more).
            sentence = (f' PREVIOUS PROTECTION {lost} WAS CANCELLED AND COULD NOT BE '
                        f'RESTORED{_after_a_failed_put_back(self, displaced, symbol)}')
            if _PUT_BACK_ON_REJECTION.get():
                # The operator's approve: the reply carries this sentence and
                # nothing else writes it to the trader's log. Before exits
                # were put back on this door, a close the broker rejected
                # wrote one ERROR line naming every exit it had cancelled
                # (_report_displaced); the put-back reads the record first, so
                # that line is no longer written, and the position can be
                # held with no stop. One ERROR line, then, naming the exits
                # that are NOT working after the put-back. Not on `protect`,
                # which writes its whole failure - this sentence included -
                # at ERROR itself.
                logging.error('%s%s', symbol, sentence)
            text += sentence
        # An exit that was not put back because there is no position left for
        # it to close (owner decision 4: "no larger than the live position").
        # Said as what it is: a position that is gone is not UNPROTECTED.
        not_held = list(getattr(put_back, 'not_held', None) or [])
        if not_held:
            text += f' Previous protective order(s) {not_held} not re-placed: {symbol} is no longer held.'
        # An exit whose position could not be read on the door that put
        # nothing back before: named in the sentence that door always used
        # for an exit it did not put back.
        unread = list(getattr(put_back, 'unread', None) or [])
        if unread:
            sentence = (f' Working exit order(s) {unread} were CANCELLED to make room for this placement and '
                        f'were NOT re-placed: check `mmr orders` and re-protect '
                        f'{symbol} if it is still held.')
            logging.error('%s%s', symbol, sentence)
            text += sentence
        return text + not_ours

    async def _displaced_note(self, displaced: list, symbol: str, *, restore: bool,
                              outcome_known: bool = False) -> str:
        """``_account_for_displaced`` for a caller that must keep its own reply.

        The accounting is extra information on a failure. If it breaks, the
        caller still appends a sentence - that working exits were cancelled
        and could not be accounted for - to the failure it already has,
        instead of replacing that failure with an exception.
        """
        try:
            if outcome_known:
                return await self._account_for_displaced(displaced, symbol, restore=restore, outcome_known=True)
            # Asked the way it has always been asked when the outcome is not known.
            return await self._account_for_displaced(displaced, symbol, restore=restore)
        except Exception as ex:
            logging.error('could not account for displaced exits of %s: %s', symbol, ex)
            # The sentence names the orders, in the bracketed form of the
            # others: this place holds the list and printed no ids (BUG-224).
            # An entry that cannot be read is named '?'.
            cancelled_ids = []
            try:
                for item in displaced:
                    try:
                        cancelled_ids.append(getattr(item[1], 'orderId', '?'))
                    except Exception:
                        cancelled_ids.append('?')
            except Exception:
                cancelled_ids = ['?']
            return (f' Working exit order(s) {cancelled_ids} were CANCELLED to make room for this placement and '
                    f'could not be accounted for ({type(ex).__name__}: {ex}): check `mmr orders` '
                    f'and re-protect {symbol} if it is still held.')

    async def _restore_displaced(self, displaced: list) -> tuple:
        """Re-place protective orders that coordination cancelled for a
        replacement the broker then rejected. Returns (restored_ids, lost_ids)
        - a ``_PutBack``, which also carries the ids of the exits that were
        not re-placed because no position is left for them (``not_held``) or
        because it could not be read (``unread``).

        NO LARGER THAN THE POSITION (owner decision 4 of 2026-12-13): each
        exit is sized by ``reduction_capacity.restorable_quantity`` from what
        was left of it and the position read just before it is re-placed -
        what was left when that much is held, the position when less is, and
        not at all when nothing is held or the order would add to what is.
        Until then the old size went back unread: the chokepoint looks at the
        position only when something else is working beside the order, so a
        SELL STP 100 was re-placed over the 40 shares that were left, or over
        none. A position that cannot be read: `protect` re-places what was
        left, as it did; the operator's approve re-places nothing, as it did.

        Each re-placement is itself a placement through the chokepoint, so its
        reduction coordination can cancel the caller's own working exits that
        do not fit beside it - and the exit most likely to be in its way is
        the one this loop has just put back (the take-profit and the stop of a
        filled bracket are 200 shares of exits on 100 held, re-placed as two
        independent orders; a stop for 60 and a take-profit for 40 on a
        position that has shrunk to 70). The record of those cancels is read
        here, once, after the loop: an order this loop re-placed and a later
        re-placement cancelled again is not working, so it is reported LOST
        under the id it had before, never as re-placed. Report only: nothing
        further is placed or cancelled for it.

        An entry whose order carries ANOTHER API client's id is never
        re-placed, whatever handed it over (BUG-217): the copy would be a
        live order of MMR's own beside that client's original. It is in
        neither list - it is not protection this client lost - and
        ``_account_for_displaced`` names it in the reply.

        An entry recorded as ``CancelAskedBeforeDisplaced`` - a cancel for
        the order was outstanding when the placement displaced it - is put
        back, sized, lost or left out exactly as a plain entry. When it IS
        back at the end, the answer's ``cancel_asked`` names it (the id it
        was re-placed under -> the id it had) and one WARNING says so: the
        reply and the log tell the operator that the exit whose cancellation
        had been asked for is back, and how to cancel it again (the owner's
        answer B of 2026-12-16).
        """
        from trader.trading.order_acceptance import ACCEPTED, UNCONFIRMED, await_acceptance
        restored, lost = [], []
        not_held: list = []        # not re-placed: no position is left for the exit to close
        unread: list = []          # not re-placed: the position could not be read (the operator's approve)
        replaces: dict = {}        # the id an exit was re-placed under -> the id it had before
        # ... and, of those, the ones whose cancellation had already been asked
        # for when the placement displaced them. Read off the record and
        # handed to the reader that words the reply; nothing here is decided
        # by it (the owner's answer B of 2026-12-16).
        asked_before: dict = {}
        from trader.trading.executioner import (
            CancelAskedBeforeDisplaced, CancelNotConfirmed, describe_displaced, split_displaced)
        displaced, elsewhere, outstanding = split_displaced(
            displaced, getattr(self, 'trading_runtime_ib_client_id', None))
        for line in describe_displaced(outstanding):
            # May still be working: a copy would be a second exit for the
            # same shares (BUG-207).
            logging.error('displaced record: %s: it is NOT re-placed', line)
        for _contract, order, _remaining in elsewhere:
            logging.error(
                'displaced record: order %s belongs to API client %s, not to this client (%s): it is NOT '
                're-placed', getattr(order, 'orderId', '?'), getattr(order, 'clientId', '?'),
                getattr(self, 'trading_runtime_ib_client_id', '?'))
        for item in displaced:
            d_contract, d_order, remaining = item
            old_id = getattr(d_order, 'orderId', '?')
            try:
                clone = copy.copy(d_order)
                clone.orderId = 0
                clone.permId = 0
                clone.clientId = 0
                clone.parentId = 0
                clone.ocaGroup = ''
                clone.transmit = True
                # Keep the owner (attribution) but drop the old intent's broker
                # reference; the current intent stamps its own on reservation.
                clone.orderRef = split_order_reference(getattr(d_order, 'orderRef', ''))[0]
                # What was left of it: the remaining quantity on the record,
                # or the order's own when none was recorded.
                left = remaining if remaining and remaining > 0 else None
                own = num(clone.totalQuantity)
                # ... and never more than the position held NOW (owner
                # decision 4). One read per exit, just before it is re-placed;
                # the read is the only evidence - no fill arithmetic. An order
                # with no believable quantity or side fails the rule's own
                # precondition and lands in the arm below, as not restored.
                symbol = getattr(d_contract, 'symbol', '?')
                held = self._signed_position(int(getattr(d_contract, 'conId', 0) or 0))
                quantity = restorable_quantity(left, own, held, str(clone.action).upper())
                if quantity is None:
                    # The position cannot be read, so "no larger than the
                    # position" cannot be established. Each door does what it
                    # did before the clamp existed.
                    if _PUT_BACK_ON_REJECTION.get():
                        # The operator's approve put nothing back.
                        logging.error(
                            'displaced protective order %s (%s %s %s) is NOT re-placed: the position of %s could '
                            'not be read, so it cannot be sized', old_id, clone.orderType, clone.action, symbol,
                            symbol)
                        unread.append(old_id)
                        continue
                    # `protect` re-placed what was left.
                    logging.warning(
                        'displaced protective order %s (%s %s %s) is re-placed for what was left of it: the '
                        'position of %s could not be read, so it could not be sized by it', old_id,
                        clone.orderType, clone.action, symbol, symbol)
                    quantity = left
                elif quantity <= 0:
                    logging.warning(
                        'displaced protective order %s (%s %s %s) is NOT re-placed: the position of %s is now '
                        '%g, and nothing of it is left for this order to close', old_id, clone.orderType,
                        clone.action, symbol, symbol, held)
                    not_held.append(old_id)
                    continue
                elif quantity < (left if left is not None else own):
                    logging.warning(
                        'displaced protective order %s (%s %s %s) is re-placed for %g, not for the %g that was '
                        'left of it: %g of %s is held now', old_id, clone.orderType, clone.action, symbol,
                        quantity, left if left is not None else own, quantity, symbol)
                if quantity is not None and (left is not None or quantity != own):
                    set_order_number(clone, 'totalQuantity', quantity)
                obs = await self.executioner.subscribe_place_order_direct(
                    mint_approved_order(d_contract, clone, is_exit=True,
                                        exit_reason=ExitReason.VALIDATED_STANDALONE))
                trade = await asyncio.wait_for(obs.pipe(ops.take(1)), timeout=8.0)
                verdict, _ = await await_acceptance(trade, timeout=getattr(self, 'ACCEPTANCE_TIMEOUT_S', 4.0))
                if verdict in (ACCEPTED, UNCONFIRMED):
                    restored.append(trade.order.orderId)
                    replaces[trade.order.orderId] = old_id
                    if isinstance(item, CancelAskedBeforeDisplaced):
                        asked_before[trade.order.orderId] = old_id
                    if verdict == UNCONFIRMED:
                        self._watch_kept_protective(trade, getattr(d_contract, 'symbol', '?'), [])
                else:
                    lost.append(old_id)
            except Exception as ex:
                logging.error('could not restore displaced protective order %s: %s', old_id, ex)
                lost.append(old_id)
        try:
            cancelled_again = (self.executioner.pop_displaced()
                               if hasattr(self.executioner, 'pop_displaced') else [])
            for again in cancelled_again if isinstance(cancelled_again, list) else []:
                _contract, order, _remaining = again
                if isinstance(again, CancelNotConfirmed):
                    # A re-placement asked for this cancel and did not see it
                    # end. The order is not known to be cancelled, so what is
                    # reported about it stays as it was; the line is the
                    # trace (BUG-207).
                    logging.error('restoring displaced protective orders: %s', describe_displaced([again])[0])
                    continue
                new_id = getattr(order, 'orderId', None)
                if new_id in replaces and new_id in restored:
                    restored.remove(new_id)
                    lost.append(replaces[new_id])
                    logging.error(
                        'displaced protective order %s was re-placed as %s and then CANCELLED again to make '
                        'room for a later re-placement: it is not working and is reported as not restored',
                        replaces[new_id], new_id)
                else:
                    logging.warning(
                        'restoring displaced protective orders cancelled working order %s (%s %s), which '
                        'this restore had not placed', new_id, getattr(order, 'orderType', '?'),
                        getattr(order, 'action', '?'))
        except Exception as ex:
            logging.error('could not read what restoring the displaced protective orders cancelled: %s', ex)
        # The exits that ARE back (not the ones a later re-placement cancelled
        # again) and whose cancellation had been asked for before the
        # placement displaced them: one line each in the trader's log, and
        # the same in the reply (_account_for_displaced).
        cancel_asked = {new_id: old_id for new_id, old_id in asked_before.items() if new_id in restored}
        for new_id, old_id in cancel_asked.items():
            logging.warning(
                'displaced protective order %s is re-placed as %s, and its cancellation had been asked for and '
                'not yet confirmed when the placement displaced it - cancel order %s if it is still not wanted '
                '(`mmr cancel %s`)', old_id, new_id, new_id, new_id)
        return _PutBack(restored, lost, not_held, unread, cancel_asked)

    def _exits_cancelled_so_far(self) -> list:
        """The exits of THIS client that reduction coordination has cancelled
        for the placement in progress: a LOOK at the executioner's record
        (``TradeExecutioner.displaced_so_far``, a copy), which stays exactly
        as it is for the reader that accounts for it (``pop_displaced`` is
        the read that ends it).

        Only entries that are exits known to be cancelled count
        (``split_displaced``): an order whose cancel was requested and not
        confirmed, and another API client's order, are not exits this
        placement took away. Never raises; a record that cannot be looked at
        - an executioner that offers no look - is "nothing was cancelled",
        which is what every direct order was answered on before anything
        asked."""
        try:
            look = getattr(getattr(self, 'executioner', None), 'displaced_so_far', None)
            record = look() if callable(look) else None
            if not isinstance(record, list) or not record:
                return []
            from trader.trading.executioner import split_displaced
            return list(split_displaced(record, getattr(self, 'trading_runtime_ib_client_id', None))[0])
        except Exception as ex:
            logging.error('could not look at the working exits this placement cancelled (%s: %s); the '
                          'order is answered at its receipt', type(ex).__name__, ex)
            return []

    async def _rejected_after_displacing(self, trade: Trade, contract: Contract,
                                         opening_part: Optional[float] = None) -> Optional[str]:
        """For a direct order (`mmr close`, `mmr sell`) whose receipt is in
        hand: when reduction coordination cancelled one of the caller's own
        working exits to make room for it, wait for IB's verdict on it, and
        when IB REJECTED it put those exits back. Answers the failure's text
        then, and None for everything else - the order is answered as it
        always was.

        The owner's decision 4 of 2026-12-13 ("after an IB rejection on an
        operator command the cancelled exits are put back no larger than the
        live position") and the answer of 2026-12-15 about this door: "Wait
        for IB's verdict. Only when the command cancelled one of your exits,
        it waits for IB to accept or reject (usually 0.3 s, at most 4 s) and
        the reply says which; on a rejection the stop is back. Cost: other
        orders, exits included, queue behind it for that time." Until then
        the direct door answered at the receipt: a close that had cancelled
        the operator's stop and that IB then rejected was answered as
        submitted, and the position was left with no stop (BUG-05, BUG-30).

          * Nothing cancelled: no wait at all, and None.
          * The wait is the one `protect` makes (``await_acceptance``, up to
            ACCEPTANCE_TIMEOUT_S), HERE: inside the intent that cancelled the
            exits and the same hold of the order lock, so the orders that
            are put back are reserved under that intent.
          * Only REJECTED puts anything back. An order IB took, one it has
            not answered when the wait ends, and one that is over without
            IB's word against it (it traded, or a cancel that was asked for
            ended it) are answered as before, and the record is left for
            the reader that names what was cancelled.
          * ... and only for an order that is OVER at the broker. The
            acceptance rule also answers REJECTED for an order that has
            never worked and carries a warning that is no notice about a
            live order (110, 434, a 399 text that is not the hold): the
            broker has not ended that order and may still take it. An exit
            put back beside it would not fit, and the put-back's own
            reduction coordination would cancel it to make room - the close
            itself, cancelled on a reading of a warning. On `protect` that
            is the replacement stop making way for the old one; here it
            would be the exit the operator asked for. So such an order is
            answered as before - placed, the cancelled exits named - and
            nothing is put back or cancelled; a WARNING says so.
          * What is put back is sized by ``_restore_displaced``: no larger
            than the position read then, not at all on a position that is
            flat or on the other side. A position that cannot be read puts
            nothing back, as this door never did, and the exits are named.

        ``opening_part``: the quantity of the opening part when ``trade`` is
        the closing part of an order through zero. The record is that
        closing part's (an opening part cancels nothing) and only its
        verdict is asked. After a rejection the opening part is not sent -
        as it is not sent after a closing part whose placement failed.

        The wait and the look at the record never cost an order that is at
        the broker its answer: whatever fails in them is logged, and the
        order is answered at its receipt, as before."""
        try:
            if not self._exits_cancelled_so_far():
                return None
            from trader.trading.order_acceptance import REJECTED, await_acceptance, is_over
            verdict, detail = await await_acceptance(
                trade, timeout=getattr(self, 'ACCEPTANCE_TIMEOUT_S', 4.0))
            if verdict != REJECTED:
                return None
            order = trade.order
            symbol = getattr(contract, 'symbol', '?')
            if not is_over(trade):
                logging.warning(
                    'direct order %s %s %s (order %s) cancelled working exits and carries a broker warning '
                    'that is no notice about a live order (%s), but the broker has not ended it: it may '
                    'still be taken, so it is answered as placed and the exits it cancelled are NOT put '
                    'back - check `mmr orders`, and re-protect %s if the order is not working',
                    getattr(order, 'action', '?'), f'{num(order.totalQuantity):g}', symbol,
                    getattr(order, 'orderId', '?'), detail, symbol)
                return None
            text = (f"IB REJECTED {getattr(order, 'action', '?')} {num(order.totalQuantity):g} {symbol} "
                    f"(order {getattr(order, 'orderId', '?')})"
                    f"{', the closing part of an order through zero' if opening_part else ''}: {detail}.")
            displaced = self.executioner.pop_displaced()
        except Exception as ex:
            logging.error(
                'direct order %s: IB\'s verdict on it could not be waited for after it cancelled working '
                'exits (%s: %s); it is answered at its receipt and nothing is put back - check `mmr orders`',
                getattr(contract, 'symbol', '?'), type(ex).__name__, ex)
            return None
        if isinstance(displaced, list) and displaced:
            # This door is the operator's (`mmr close`, `mmr sell`): what a
            # put-back does when the position cannot be read, and where its
            # failure is said, is what the operator's approve does.
            stated = _PUT_BACK_ON_REJECTION.set(True)
            try:
                text += await self._displaced_note(displaced, symbol, restore=True)
            finally:
                _PUT_BACK_ON_REJECTION.reset(stated)
        if opening_part:
            text += f' Its opening part ({opening_part:g}) was not sent.'
        logging.error(text)
        return text

    @log_method
    async def place_order_simple(
        self, contract: Contract, action: Action, equity_amount: Optional[float],
        quantity: Optional[float], limit_price: Optional[float], market_order: bool,
        stop_loss_percentage: float, algo_name: str = 'global', debug: bool = False,
        skip_risk_gate: bool = False, approver_key: str = '', allow_open: bool = True,
        client_intent_id: str = '', allow_overnight: bool = False,
    ) -> Observable[Trade]:
        # `debug` is retired (the owner's decision 57 of 2026-12-13): nothing
        # reads it. It stays a parameter here and of _place_order_simple, and
        # is handed down with the caller's value, because the durable intent
        # of a direct order is fingerprinted over _place_order_simple's bound
        # arguments (defaults applied, _run_order_intent). Dropped from either
        # signature, every direct intent's fingerprint changes, and a direct
        # exit deferred before the upgrade is refused as "intent ID reused
        # with a different account or payload" when it is retried after it.
        args = (contract, action, equity_amount, quantity, limit_price,
                market_order, stop_loss_percentage)
        kwargs = dict(algo_name=algo_name, debug=debug, skip_risk_gate=skip_risk_gate,
                      approver_key=approver_key, allow_open=allow_open, allow_overnight=allow_overnight)
        # A direct order's quote is read BEFORE the lock is taken, and handed
        # on (the owner's decision 16a of 2026-12-13) - and only for an order
        # that uses one: an order sized from an amount, and an order that has
        # an opening part at this look. An order that states its quantity and
        # only reduces (every `mmr close`, `sell --quantity` within the
        # holding) requests no quote at all. Until 2026-12 every direct order
        # awaited one under the lock - up to 17 s when market data is dark -
        # and every other order of the account, exits included, queued behind
        # that wait (BUG-66). Not an argument of the hashed call: no
        # fingerprint changes.
        await self._learn_the_price_of_a_pair(contract, action, allow_open)          # before every look at the position
        _ROW_WITHOUT_SIZE.set(None)         # a note of THIS order's look, or none
        uses_a_quote = self._direct_order_uses_a_quote(contract, action, quantity, allow_open)
        # The position picture (the owner's answer A of 2026-12-16): where the
        # trader knows it is incomplete or behind, the order waits HERE -
        # before the lock, at most POSITION_PICTURE_WAIT_S in total - and the
        # look is then taken afresh. In no such state nothing is awaited and
        # nothing is read. Not an argument of the hashed call.
        if self._position_picture_behind(contract):
            await self._wait_for_the_position_picture(contract)
            uses_a_quote = self._direct_order_uses_a_quote(contract, action, quantity, allow_open)
        _position_picture_wait_is_over()    # this order waits nowhere after this
        # Filled by _place_order_simple for a request that contradicts itself
        # (decision 6), and handed over on the observable of an order that
        # was built: `request_notes`. Empty - and not handed over - for every
        # other request.
        request_notes: List[str] = []
        _REQUEST_NOTES.set(request_notes)
        async with (self._priced_by_its_pair(contract, action, allow_open),
                    self._quote_read_before_the_lock(contract, uses_a_quote), self.serialized_orders()):
            self._take_the_newer_streamed_price(contract)
            intent_id = client_intent_id
            if not intent_id and not isinstance(getattr(self, 'duckdb_path', None), str):
                unjournalled = await self._place_order_simple(
                    contract, action, equity_amount, quantity, limit_price,
                    market_order, stop_loss_percentage, algo_name, debug,
                    skip_risk_gate, approver_key, allow_open, allow_overnight)
                if request_notes:
                    setattr(unjournalled, 'request_notes', request_notes)
                return unjournalled
            result = await self._run_order_intent('simple', intent_id,
                                                 self._place_order_simple, args, kwargs)
            # The working exits reduction coordination cancelled for THIS
            # order are accounted for here, under the lock hold that produced
            # the record. The RPC wrapper used to read the record after this
            # function had returned - the lock released - and, for a failure,
            # to say the order's "outcome is unknown" whatever had happened
            # to it (BUG-30).
            #
            # The placement has RETURNED: what follows is bookkeeping about an
            # order that is already at the broker, or already refused. It
            # must not replace that answer. Reading the record was outside
            # any guard, so a read that failed left this function as an
            # exception - the caller of a close that WAS placed was shown an
            # error and might send it again (BUG-224). Nothing known makes the
            # read fail; if it does, the answer goes out as it is, the failure
            # is logged, and a placed order's reply says that exits may have
            # been cancelled and could not be listed.
            executioner = getattr(self, 'executioner', None)
            unlisted = False
            try:
                displaced = executioner.pop_displaced() if hasattr(executioner, 'pop_displaced') else []
            except Exception as ex:
                logging.error(
                    'place_order_simple: %s %s: could not read the working exits this order cancelled '
                    '(%s: %s); its answer goes out without them - check `mmr orders`',
                    action, getattr(contract, 'symbol', '?'), type(ex).__name__, ex)
                displaced, unlisted = [], True
            if not isinstance(displaced, list):
                displaced = []
            # ... and whether its exit went out smaller than asked (BUG-206).
            # Read here whatever the result is, so that the record is never
            # left for a later request; handed over for a PLACED order only.
            cuts = take_cuts(getattr(self, 'executioner', None))
            if not result.is_success():
                error = str(result.error)
                not_submitted = getattr(result, 'not_submitted', False) is True
                if displaced:
                    # REPORT ONLY: nothing is put back HERE. The one failure
                    # after which this door puts the cancelled exits back is
                    # IB's rejection of the order, and that is done inside the
                    # intent, where the verdict is waited for
                    # (_rejected_after_displacing; the owner's decision 4) -
                    # the record has been read there and is empty here. What
                    # is left for this branch is a placement that failed some
                    # other way. When the intent reserved no
                    # broker order the sentence does not claim an unknown
                    # outcome: nothing was sent, and the reply says so.
                    note = await self._displaced_note(
                        displaced, getattr(contract, 'symbol', '?'), restore=False,
                        outcome_known=not_submitted)
                    error = f'{error.rstrip(".")}.{note}'
                failure = rx.throw(RuntimeError(error))
                setattr(failure, 'not_submitted', not_submitted)
                setattr(failure, 'client_intent_id', getattr(result, 'client_intent_id', intent_id))
                # Accounted for. Handed over EMPTY, so that the RPC wrapper
                # neither reads the executioner's record for this order nor
                # has anything it could re-place.
                setattr(failure, 'displaced', [])
                setattr(failure, 'cut', [])
                return failure
            observable = rx.of(cast(Trade, result.obj))
            if hasattr(result, 'execution_outcome'):
                setattr(observable, 'execution_outcome', result.execution_outcome)
            setattr(observable, 'client_intent_id', getattr(result, 'client_intent_id', intent_id))
            # What a placed order cancelled, for the reply's warnings.
            setattr(observable, 'displaced', displaced)
            # Handed over ALWAYS (empty when nothing was cut), so that the RPC
            # wrapper does not read the executioner's record for this order.
            setattr(observable, 'cut', cuts)
            if unlisted:
                # ... and that the list could not be read: one warning.
                setattr(observable, 'displaced_unlisted', True)
            if request_notes:
                # Which reading a contradictory request got (decision 6).
                setattr(observable, 'request_notes', request_notes)
            return observable

    async def _place_order_simple(
        self,
        contract: Contract,
        action: Action,
        equity_amount: Optional[float],
        quantity: Optional[float],
        limit_price: Optional[float],
        market_order: bool,
        stop_loss_percentage: float,
        algo_name: str = 'global',
        debug: bool = False,
        skip_risk_gate: bool = False,
        approver_key: str = '',
        allow_open: bool = True,
        allow_overnight: bool = False,
    ) -> Observable[Trade]:
        """``allow_open=False`` means this path may reduce a position but may
        not open one. The RPC layer sets it when ``require_proposal_approval``
        is on - for EVERY direct order, whatever its own earlier look at the
        position concluded: a close must never be blocked behind a proposal,
        but the OPENING half of a position-crossing order, and an order no
        share of which reduces the position read below, are new trades and
        have to go through propose → approve like any other.

        ``debug`` is retired and read by NOTHING in here (the owner's decision
        57 of 2026-12-13). It stays in this signature because these bound
        arguments are what a direct order's durable intent is fingerprinted
        over (see ``place_order_simple``)."""
        # The quote is only NEEDED to size an amount, and to value an opening
        # part. A quantity-specified order that only reduces (every `mmr
        # close`, `sell --quantity` within the holding) uses it for nothing -
        # and until 2026-12 this function awaited a snapshot HERE for every
        # direct order, under the account order lock: 4.1 s for a stream with
        # a last trade and no book, 15 s on a silent one, with every other
        # order of the account, exits included, queued behind it (BUG-66; the
        # owner's decision 16a of 2026-12-13). No snapshot is requested here
        # any more:
        #
        #   * the wrapper read one BEFORE it took the lock for an order that
        #     uses one at its look (sized from an amount; an opening part),
        #     and handed it on - it is used here, and its failure is "no
        #     quote" here, without a second request;
        #   * an order for which nothing was handed on and that states its
        #     quantity is built without one (the empty ticker that stood in
        #     for dark market data until now). Should it turn out, at the
        #     split below, to have an opening part after all - the position
        #     moved while it queued - that part reads its quote THERE, after
        #     the reducing part has been placed.
        #
        # An amount at a LIMIT needs a quote as well (BUG-134): by today's
        # rule helper_create_order sizes every amount on the side of the quote
        # the order pays, whatever limit it carries, so with no snapshot there
        # is nothing to size it at, and it is refused here in the words the
        # amount at the market gets. Should the owner decide that a limit
        # order's amount is sized at its own limit (the open question "an
        # amount as a ceiling"), that order needs no quote and the second half
        # of this condition goes with the rule. An order that states neither
        # a quantity nor an amount keeps its own refusal below.
        needs_quote = quantity is None and (not limit_price or bool(equity_amount))
        # ``quote``: what an opening part of this order is valued from, when
        # there is one to hand. ``quote_asked``: a quote was read for this
        # order - before the lock, or just below - so none is requested again,
        # whatever became of that read.
        quote: Any = None
        quote_asked = False
        built_from: Any = None
        no_quote_because: Optional[BaseException] = None
        handed = _handed_on_for(contract)
        if handed is not None:
            quote_asked = True
            if handed.tick is None:
                no_quote_because = handed.error if handed.error is not None else LookupError('no quote was read')
            else:
                # An amount is sized from the quote that was read for it,
                # whatever its age: the age bound is about VALUING an opening
                # part, and refusing to size would refuse an amount-sized
                # reduction that waited for the lock. A quote that is too old
                # values nothing, and is not read again.
                built_from = handed.tick
                if handed.too_old():
                    logging.warning(
                        'the quote read for %s %s before the order lock is %.0fs old (at most %.0fs is '
                        'used): an opening part of this order is not valued from it, and it is not read again',
                        action, contract.symbol, handed.age(), PRELOCK_QUOTE_MAX_AGE_S)
                else:
                    quote = handed.tick
        elif not quantity:
            # Sized from an amount by a caller that came past no read before
            # the lock: the quote is asked for here, as it always was.
            quote_asked = True
            try:
                quote = built_from = await self._quote_for_order(contract)
            except Exception as ex:
                no_quote_because = ex
        if no_quote_because is not None:
            if needs_quote:
                return rx.throw(ValueError(
                    f'Cannot size {contract.symbol} from an amount: no market data ({no_quote_because})'))
            logging.warning(
                'no market-data snapshot for %s (%s); placing the quantity-specified '
                '%s without one', contract.symbol, no_quote_because, action)
        latest_tick: Ticker = built_from if built_from is not None else new_ticker(contract)

        if quantity is None and equity_amount is not None:
            # An amount is in the ACCOUNT's base currency. Dividing it by the
            # base-per-instrument rate is the pure, contracted
            # base_amount.local_amount; no usable rate sizes nothing (a
            # missing rate is never a rate of one).
            local = local_amount(equity_amount, self._rate_of_an_amount(contract))
            if local is None:
                return rx.throw(ValueError(NO_RATE))
            equity_amount = local

        contract_order = self.executioner.helper_create_order(
            contract,
            action,
            latest_tick,
            equity_amount,
            quantity,
            limit_price,
            market_order,
            stop_loss_percentage,
            algo_name=algo_name,
        )

        # Position-value hint for the concentration check, for the order that
        # was just built. None = not evaluable, which the gate refuses opens
        # on. The rule is the pure, contracted
        # gate_valuation.direct_opening_valuation: the LARGER of what this
        # block computed inline until 2026-12 (quantity × the caller's limit,
        # else × the side the order trades against) and what the expressive
        # path's opening_valuation gives the built order on the same quote,
        # and not evaluable when either is not. With the first figure alone a
        # short opened with a lowball limit, and a MARKET order with a low
        # limit riding along, were valued at that limit (BUG-01).
        #
        # Valued from the quote that is to hand - the one read for this order
        # before the lock - and from an empty quote when there is none: no
        # request is made for it here. An order for which nothing was read
        # (it only reduced at the look before the lock) and that has an
        # opening part at the split below is valued again THERE, from a quote
        # read under the lock, after its reducing part has been placed.
        #
        # This runs BEFORE the order is classified, for every direct order, so
        # it is total: whatever goes wrong in here is logged and leaves the
        # hint None. A valuation may refuse an open; it must never fail an
        # exit, which does not read the hint at all.
        #
        # The multiplier is read in here for that reason, not above the block
        # where it stood until 2026-12: TradeExecutioner._multiplier raises
        # OverflowError for an integer too large for a float, and out there
        # that failed every direct order on such a contract - a close as much
        # as an open.
        def value_from(tick: Any) -> Optional[float]:
            try:
                side = 'BUY' if action == Action.BUY else 'SELL'
                value, evaluable = direct_opening_valuation(
                    side,
                    'MARKET' if market_order else 'LIMIT',
                    limit_price,
                    num_or_none(contract_order.order.lmtPrice),
                    tick.ask if side == 'BUY' else tick.bid,
                    getattr(tick, 'last', None),
                    getattr(tick, 'close', None),
                    num(contract_order.order.totalQuantity),
                    TradeExecutioner._multiplier(contract),
                )
                return value if evaluable else None
            except Exception as ex:
                logging.error(
                    'could not value %s %s for the concentration check (%s: %s); handing the gate '
                    '"not evaluable": an order with an opening part is refused, an exit is unaffected',
                    action, getattr(contract, 'symbol', '?'), type(ex).__name__, ex)
                return None

        position_value_hint: Optional[float] = value_from(quote if quote is not None else new_ticker(contract))

        # THE QUOTE AN OPENING PART TOOK ITS SIZE OR ITS VALUE FROM (owner
        # decision 7 of 2026-12-13: "live-type, not halted, a tick within a
        # configurable bound, not older than a recorded data loss; unknown age
        # refuses; openings only"). Asked below in two places and nowhere
        # else: where the opening part of an order through zero is about to
        # be placed, after its reducing part HAS been, and where an order
        # that only opens is. An order, or the part of one, that reduces the
        # position never comes past either - it is sized, when it is given as
        # an amount, on whatever quote there is, exactly as before.
        #
        # What is judged is the Ticker that was READ and USED, when it is
        # used: the one an amount became shares on, and the one a market
        # order or a sell that opens a short is valued on (the same object
        # unless the part arose under the lock). A quote that could not be
        # read at all is not judged: an amount was refused above for it, and
        # a valuation without one is "not evaluable", the gate's refusal. A
        # BUY limit that states its quantity takes neither from a quote and
        # is not judged here (with the approver tier on, the tier values it
        # on the quote and judges that itself).
        sized_on_the_quote = built_from if not quantity else None
        valued_on_the_quote = opening_needs_live_price(
            'BUY' if action == Action.BUY else 'SELL', 'MARKET' if market_order else 'LIMIT', limit_price)

        def opening_quote_gap(valued_from: Any) -> Optional[str]:
            if sized_on_the_quote is None and self._currency_pair_by_quantity_is_not_judged(contract):
                return None
            if self.opening_config_error() is not None:
                # While a finding of this service's start stands, every
                # opening is refused where it always was - the opening policy
                # the executioner asks next - and in that refusal's words
                # (owner decision 15). Among the findings is a bound of this
                # very rule that is no bound, for which every quote would be
                # "not usable" here: the refusal that names the setting and
                # what to do about it is the standing one.
                return None
            for used in (sized_on_the_quote, valued_from if valued_on_the_quote else None):
                if used is not None:
                    gap = self._opening_quote_gap(used)
                    if gap is not None:
                        return gap
            return None

        # The quote the opening part is valued from: the one that was handed
        # on, or - for a part that arose under the lock - the one read below.
        valued_from: Any = quote

        # FLIP SPLITTING on the direct path too. This is the path the
        # 2026-07-27 probe used (`mmr sell QBTS --quantity 5` against 3 held),
        # and it is the one a HUMAN reaches for, so it is the likeliest place
        # for an oversized close to be typed by accident. Same contract as
        # place_expressive_order: reduction first and unrefusable, remainder
        # gated as the new exposure it is.
        final_qty = num(contract_order.order.totalQuantity, 0.0)
        plan = self.split_for_order(contract, str(action), final_qty)
        # An order that only opens BY THIS SPLIT may be a close whose
        # position could not be read (the split fails closed: unreadable is
        # "the whole quantity opens"). The rule about the quote is for
        # openings only (owner decision 7), and before it such an order was
        # valued on the quote as it stood and went on - to the executioner,
        # whose own classifier sends it as the exit it is once the position
        # can be read. What becomes of it is not decided, so it keeps that:
        # its quote is judged below only when the split READ the position.
        # Asked here, in the same synchronous stretch as the split and never
        # after an await: the answer is what the split's own read said, and
        # no read is added. (An order through zero was read: its opening
        # part is judged.)
        whole_order_is_read_as_opening = (
            plan.open_qty > 0 and not plan.is_flip and self._position_was_read_for(contract))
        # A DIRECT ORDER THAT CONTRADICTS ITSELF (the owner's decision 6 of
        # 2026-12-13: "refused ... when the order would open exposure; an
        # order that only reduces keeps today's reading and the reply says
        # which"). It says market AND states a limit price (the builder made
        # a market order and the limit was not used), or it states a quantity
        # of 0 AND an amount (the builder sized it from the amount, which is
        # not converted when a quantity is stated). Which of the two, the
        # words and the notes are the pure, contracted direct_order_request.
        #
        # ``opening_not_sent``: the words the OPENING part is not sent with -
        # empty for every order that does not contradict itself, so nothing
        # below changes for one. Only where all of this holds: the request
        # carries the authority to open (without it, today's refusals stand
        # in today's words); the split READ the position (an order whose
        # position could not be read is "opening" too and may be a close: it
        # keeps what it had); and this connection has completed its positions
        # sync (before that, a holding that is not listed yet reads as flat,
        # and a close of it is an order that only reduces). Asked here, in
        # the same synchronous stretch as the split and never after an await,
        # and no position read is added. The part that REDUCES is built and
        # placed below exactly as it was.
        #
        # This runs for every direct order, an exit as much as an opening, so
        # it is total: whatever goes wrong in here is logged and the order
        # goes on as it did before the rule. It may leave an opening unjudged;
        # it must never fail an exit.
        #
        # The three contracted functions are each asked GUARDED AND COUNTED
        # (_asked_guarded; the owner's answer C of 2026-12-16): a contract
        # that fails is said and counted as a failed self-check and the order
        # goes on with what it had before the rule - no contradiction found,
        # no opening refused, no note. The try around all of it stays for
        # what is not a contract (the reads of the position and the sync).
        judged = 'whether a direct order contradicts itself'
        opening_not_sent = ''
        try:
            found = self._asked_guarded(
                judged, lambda: contradictions(market_order, limit_price, quantity, equity_amount), lambda: ())
            if found:
                synced = getattr(self, '_positions_synced_ib', None)
                if (allow_open and plan.open_qty > 0 and (_conid_or_none(contract) or 0) > 0
                        and self._position_was_read_for(contract)
                        and synced is not None and synced is self.client.ib):
                    opening_not_sent = self._asked_guarded(
                        judged, lambda: contradiction_refusal(found, limit_price, equity_amount), lambda: '')
                # Which reading the order got, for the reply of whatever part
                # of it is placed (nothing reads the list when nothing is).
                said = _REQUEST_NOTES.get()
                if said is not None:
                    said.extend(self._asked_guarded(
                        judged, lambda: reading_notes(
                            found, limit_price, equity_amount, getattr(contract, 'currency', ''), final_qty),
                        lambda: ()))
        except Exception as ex:
            logging.error(
                'could not judge whether %s %s contradicts itself (%s: %s); it goes on as it did before '
                'that rule: an exit is unaffected',
                action, getattr(contract, 'symbol', '?'), type(ex).__name__, ex)
        if plan.is_flip:
            logging.warning(
                'flip split (direct path): %s %s %s crosses zero — reduction %s '
                '(exit-class) then remainder %s (%s)',
                action, final_qty, contract.symbol, plan.reduce_qty, plan.open_qty,
                'gated' if allow_open else 'REFUSED: opens need propose → approve')
            _AT_A_PAIR_PRICE.set(None)          # neither half is valued at the price of a pair
            reduce_order = self.executioner.helper_create_order(
                contract, action, latest_tick, None, plan.reduce_qty,
                limit_price, market_order, stop_loss_percentage, algo_name)
            reduce_obs = await self.executioner.place_order(
                contract_order=reduce_order,
                condition=ExecutorCondition.SANITY_CHECK,
                position_value_hint=position_value_hint,
                approver_key=approver_key,
            )
            try:
                reduction = await reduce_obs.pipe(ops.take(1))
            except Exception as ex:
                return rx.throw(ex)
            # The closing part cancelled one of the caller's working exits to
            # make room for itself: IB's verdict on it is waited for here,
            # and when IB rejected it those exits are put back and the order
            # has failed (the owner's decision 4; _rejected_after_displacing).
            # Nothing cancelled: no wait, and the order goes on as before.
            rejected = await self._rejected_after_displacing(reduction, contract, opening_part=plan.open_qty)
            if rejected is not None:
                return rx.throw(RuntimeError(rejected))
            outcome = {
                'reduction': {'status': 'SUBMITTED', 'quantity': num(reduction.order.totalQuantity),
                              'order_ids': [reduction.order.orderId]},
                'opening': {'status': 'REJECTED', 'quantity': plan.open_qty,
                            'error': 'opening exposure requires an approved proposal'},
            }
            overnight = self._overnight_open_refusal(
                contract, 'MARKET' if market_order else 'LIMIT', True, allow_overnight) if allow_open else None
            if overnight:
                # The reduction above stands; only the opening half is refused.
                outcome['opening'] = {'status': 'REJECTED', 'quantity': plan.open_qty, 'error': overnight}
            elif opening_not_sent:
                # The reduction above stands, placed with the reading it
                # always got; the opening half of a request that contradicts
                # itself is not built (decision 6).
                logging.warning(
                    'flip split (direct path): the opening part of %s %s %s is not sent: %s',
                    action, final_qty, contract.symbol, opening_not_sent)
                outcome['opening'] = {'status': 'REJECTED', 'quantity': plan.open_qty, 'error': opening_not_sent}
            elif allow_open:
                # The closing part is reserved; anything reserved from here
                # on is the opening part's.
                reserved_before = self._reserved_under_the_request()
                try:
                    open_order = self.executioner.helper_create_order(
                        contract, action, latest_tick, None, plan.open_qty,
                        limit_price, market_order, stop_loss_percentage, algo_name)
                    if position_value_hint is None and not quote_asked:
                        # This opening part exists only under the lock: the
                        # order only reduced at the look taken before it, so
                        # no quote was read for it. Read here, AFTER the
                        # reduction above has been placed. A read that fails
                        # leaves the part without a value, and the gate
                        # refuses it in its own words, as it always did.
                        quote_asked = True
                        try:
                            valued_from = await self._quote_for_order(contract)
                            position_value_hint = value_from(valued_from)
                        except Exception as ex:
                            logging.warning(
                                'no market-data snapshot for %s (%s); the opening part of the %s is '
                                'handed to the gate without a value', contract.symbol, ex, action)
                    quote_gap = opening_quote_gap(valued_from)
                    if quote_gap is not None:
                        # The reduction above stands; only the opening part
                        # is not placed, and its line says why. (Not "nothing
                        # was placed": the reduction was.)
                        logging.warning(
                            'flip split (direct path): the opening part of %s %s %s is not sent: the quote '
                            'it was sized or valued on is not usable for an opening (%s)',
                            action, final_qty, contract.symbol, quote_gap)
                        outcome['opening'] = {
                            'status': 'REJECTED', 'quantity': plan.open_qty,
                            'error': opening_quote_refusal(contract.symbol, quote_gap, placed_nothing=False)}
                    else:
                        open_value = (position_value_hint * plan.open_qty / final_qty
                                      if position_value_hint is not None else None)
                        open_obs = await self.executioner.place_order(
                            contract_order=open_order,
                            condition=ExecutorCondition.SANITY_CHECK,
                            position_value_hint=open_value,
                            approver_key=approver_key,
                            force_open=True,
                        )
                        opening = await open_obs.pipe(ops.take(1))
                        outcome['opening'] = {'status': 'SUBMITTED', 'quantity': num(opening.order.totalQuantity),
                                              'order_ids': [opening.order.orderId]}
                except Exception as ex:
                    # Labelled as on the approve path: UNKNOWN only when
                    # an order was reserved for the opening part under the
                    # request (_opening_part_label, BUG-180).
                    outcome['opening'] = {
                        'status': _opening_part_label(
                            reserved_before, self._reserved_under_the_request(), ex),
                        'quantity': plan.open_qty, 'error': str(ex)}
            result_obs = rx.of(reduction)
            setattr(result_obs, 'execution_outcome', outcome)
            return result_obs

        if not allow_open and plan.open_qty > 0 and plan.reduce_qty <= 0:
            # The RPC layer classified this order against the position it read
            # BEFORE the snapshot waits above. If the position has since gone
            # (its stop filled, another close landed) the order is now a pure
            # open, and `allow_open=False` was only enforced inside the flip
            # branch — so it went on to the executioner without the approval
            # it requires.
            #
            # The text says what is known HERE and no more. The request need
            # never have been a reduction: with `require_proposal_approval` on
            # the RPC layer withholds the authority from every direct order,
            # including one its own pre-check could not size (a quantity of
            # 0 / '' sent with an amount, sized above). And the requirement is
            # not the only caller that withholds it: the journal-outage
            # override in `_run_order_intent` does too.
            #
            # Said here, once, at WARNING: until 2026-12 this refusal left no
            # line in the trader's log - the reply and a REJECTED row in the
            # intent journal were its only traces (BUG-349), while the same
            # refusal on the approve path, and every refusal by a gate, is
            # logged. A log line and nothing else: no audit event is written
            # here (which refusals leave one, and where it may be written, is
            # the owner's - decision 104).
            logging.warning(
                'direct order not sent: %s %s %s (conId %s) carries no authority to open and no '
                'share of it reduces the position held now (read again for this line: %s)',
                action, final_qty, getattr(contract, 'symbol', '?'), getattr(contract, 'conId', '?'),
                position_for_the_log(self, contract))
            return rx.throw(ValueError(
                'Opening exposure requires an approved proposal '
                '(this request carries no authority to open): '
                'no share of this order reduces the position held now'))

        if opening_not_sent and plan.reduce_qty <= 0:
            # The whole order opens, by a position the server read, and it
            # contradicts itself (decision 6): nothing is reserved or sent.
            # After the refusal above, which keeps its words, and before
            # every other check of an opening.
            logging.warning(
                'direct order not sent: %s %s %s (conId %s) opens exposure and contradicts itself: %s',
                action, final_qty, getattr(contract, 'symbol', '?'), getattr(contract, 'conId', '?'),
                opening_not_sent)
            return rx.throw(ValueError(opening_not_sent))

        if plan.open_qty > 0:
            # Every order this path builds carries the outside-regular-hours
            # attribute, so an OPENING limit sent while the US extended session
            # is closed would trade in the overnight session at once.
            overnight = self._overnight_open_refusal(
                contract, 'MARKET' if market_order else 'LIMIT', True, allow_overnight)
            if overnight:
                # The sentence begins with the contract's symbol, which the
                # caller supplies: its class is stated on the refusal, as on
                # the approve path (BUG-180) - and, as there, only where the
                # server READ the position as opening. The whole quantity is
                # "opening" here also when the position could not be read
                # (split_for_order, fail-closed), and that order may be a
                # physical close: no class, its words are read as before
                # (_read_as_opening; no await since the split above).
                after_hours = ValueError(f'{contract.symbol}: {overnight}')
                if self._read_as_opening(contract, str(action), final_qty):
                    setattr(after_hours, 'refusal_class', REFUSAL_PLAIN)
                return rx.throw(after_hours)
            if position_value_hint is None and not quote_asked:
                # The WHOLE order opens, and only under the lock: it stated
                # its quantity and only reduced at the look taken before the
                # lock (a `sell --quantity` whose position went while it
                # queued), so no quote was read for it. It is valued here,
                # from a quote read under the lock - the one state in which
                # this path still waits for market data there - and gated;
                # it is not handed to the gate with no value. A read that
                # fails leaves it without one, and the gate refuses it in its
                # own words, as it always did.
                quote_asked = True
                try:
                    valued_from = await self._quote_for_order(contract)
                    position_value_hint = value_from(valued_from)
                except Exception as ex:
                    logging.warning(
                        'no market-data snapshot for %s (%s); the %s is handed to the gate without '
                        'a value', contract.symbol, ex, action)
            # After the two refusals that stand above (no authority to open;
            # the overnight session), so that an order refused for either
            # keeps its words: the whole order opens, and the quote it took
            # its size or its value from is not one an opening may be sized
            # or valued on. Nothing has been reserved or sent.
            quote_gap = opening_quote_gap(valued_from) if whole_order_is_read_as_opening else None
            if quote_gap is not None:
                logging.warning(
                    'direct order not sent: %s %s %s (conId %s) opens exposure and the quote it was sized '
                    'or valued on is not usable for an opening (%s)',
                    action, final_qty, getattr(contract, 'symbol', '?'), getattr(contract, 'conId', '?'),
                    quote_gap)
                return rx.throw(ValueError(opening_quote_refusal(contract.symbol, quote_gap)))

        placed = await self.executioner.place_order(
            contract_order=contract_order,
            condition=ExecutorCondition.SANITY_CHECK,
            skip_risk_gate=skip_risk_gate,
            position_value_hint=position_value_hint,
            approver_key=approver_key,
        )
        if not self._exits_cancelled_so_far():
            # Nothing of the caller's was cancelled for this order: it is
            # answered at its receipt, exactly as before. No wait is added.
            return placed
        # The order cancelled one of the caller's own working exits to make
        # room for itself (a `close` beside the operator's stop). Its receipt
        # is taken here, and IB's verdict on it waited for - only in this
        # state: when IB REJECTED it, the exits are put back, inside this
        # intent and this hold of the order lock, and the answer is that
        # failure (the owner's decision 4; _rejected_after_displacing).
        try:
            receipt = await placed.pipe(ops.take(1))
        except Exception:
            # The placement itself failed: answered as it always was, by the
            # reader that accounts for the record under this lock hold.
            return placed
        rejected = await self._rejected_after_displacing(receipt, contract)
        if rejected is not None:
            return rx.throw(RuntimeError(rejected))
        return placed

    @log_method
    def cancel_order(self, order_id: int) -> Optional[Trade]:
        return self.executioner.cancel_order_id(order_id)

    def ended_by_the_cancel_of(self, order_id: int) -> List[str]:
        """The working orders that IB ends when this one is cancelled, a line each, with how a stop among them is had again.

        The target and the stop of a filled bracket are one group at IB (type 3), and a pair of `protect` is one that MMR made (type
        2). Cancelling a member ends the others in the same second (measured on paper with 2 F, 2026-12-29: of all three types, and
        whichever of the two was cancelled). `mmr cancel TARGET` said "Cancel requested" and no more, and the position was
        without its stop. Words only: asked after the cancel was sent, in the same handler call, and it never raises."""
        try:
            own = self.trading_runtime_ib_client_id
            trades = {trade.order.orderId: trade for trade in self.client.ib.openTrades() if placed_by(getattr(trade.order, 'clientId', None), trade.order.orderId, own)}
            this = trades.pop(order_id, None)
            group = self._exit_report_fields(this)['ocaGroup'] if this is not None and this.orderStatus.status not in self._TERMINAL_STATUSES else ''
            if not group:
                return []
            lines = []
            for number, trade in sorted(trades.items()):
                order, contract = trade.order, trade.contract
                if self._exit_report_fields(trade)['ocaGroup'] != group or trade.orderStatus.status in self._TERMINAL_STATUSES:
                    continue
                line = f'IB ends order {number} with it ({_order_words(contract, order, num(order.totalQuantity))}): the two are one group'
                if str(order.orderType).upper() in self._STOP_ORDER_TYPES:
                    named = str(contract.symbol) if contract.secType == 'STK' else f'--conid {contract.conId}'
                    percent = num_or_none(order.trailingPercent)
                    if str(order.orderType).upper().startswith('TRAIL'):
                        trail = f'{percent:g}' if percent and percent < 1e300 else 'PERCENT'
                        again = f'`mmr protect {named} --trail {trail} --action BUY`' if order.action == 'BUY' else f'`mmr protect {named} --trail {trail}`'
                    else:
                        price = f'{num(order.auxPrice, 0.0):g}'
                        again = f'`mmr protect {named} --stop {price} --action BUY`' if order.action == 'BUY' else f'`mmr protect {named} --stop {price}`'
                    line += f'. What is held has no stop then: {again} places one'
                lines.append(line)
            return lines
        except Exception as ex:
            logging.warning('what else IB ends with the cancel of order %s could not be said: %s', order_id, ex)
            return []

    def cancel_not_made(self, order_id: int) -> str:
        """Why the ``cancel_order(order_id)`` that has just answered None made
        no cancel: the words the RPC reply carries (BUG-234). Asked in the
        same handler call, of the same book."""
        return self.executioner.cancel_not_made(order_id)

    @log_method
    def cancel_all(self) -> SuccessFail[List[int]]:
        """Ask IB to cancel every order THIS client placed that the book does
        not show as ended, and no other order (owner decision 12 of
        2026-12-13: "cancel-all cancels only this client's and names the
        rest").

        One cancel per order, by who the order is (``order_identity``): an
        order whose latest status is an ended one gets none; an order whose
        status is not known does. Success means each of those cancels was
        made: ``obj`` lists their order ids, and ``warnings`` carries one
        line for every order the book shows working that this client did not
        place - another API client's, a manual one - which is NOT cancelled
        and never is (an order of those that has ended at the broker,
        ``ended_elsewhere``, is not named). A cancel that could not be made
        fails the call, naming the order.

        Until 2026-12 this walked every order number the book had ever held
        (BUG-50): a cancel was sent for orders that had filled or been
        cancelled, they were reported as cancelled, and one order of another
        client - the book is loaded from an all-clients read, so one manual
        TWS order was enough - made every cancel-all answer failure although
        each order it may cancel had been cancelled.
        """
        own = self.trading_runtime_ib_client_id
        cancelled = []
        failed_cancels = []
        left_working = []
        for order, latest in self.book.latest_by_identity().values():
            status = getattr(getattr(latest, 'orderStatus', None), 'status', None)
            if status in self._TERMINAL_STATUSES:
                continue
            order_id = getattr(order, 'orderId', None)
            if placed_by(getattr(order, 'clientId', None), order_id, own):
                trade: Optional[Trade] = self.cancel_order(order_id)
                if trade:
                    cancelled.append(order_id)
                else:
                    failed_cancels.append(order_id)
            elif latest is None or not self.ended_elsewhere(latest):
                left_working.append(order_left_working_line(order))

        if failed_cancels:
            return SuccessFail.fail(error=f'Failed to cancel: {failed_cancels}')
        result = SuccessFail.success(obj=cancelled)
        result.warnings = left_working
        return result

    async def scanner_data(self, **kwargs) -> list[dict]:
        return await self.client.scanner_data(**kwargs)

    async def scanner_locations(self) -> list[dict]:
        """List every scanner location this account is authorised for.
        Diagnostic for error 162 (scanner not configured) — if your
        chosen location isn't in this list, either the string is wrong
        or your account/paper mode lacks the subscription."""
        return await self.client.scanner_locations()

    async def get_snapshots_batch(self, contracts, delayed: bool = False, quote_only: bool = False, why: bool = False) -> list[dict]:
        return await self.client.get_snapshots_batch(contracts, delayed, *((True,) if quote_only else ()), **({'why': True} if why else {}))

    async def get_history_bars(self, contract, duration: str = '60 D', bar_size: str = '1 day') -> list[dict]:
        return await self.client.get_history_bars(contract, duration, bar_size)

    async def get_recent(self, contract, seconds: float, what: str = 'TRADES', bar_size: str = '', duration: str = '') -> dict:
        return await self.client.get_recent(contract, seconds, what, bar_size, duration)

    async def get_glance(self, contracts) -> list[dict]:
        return await self.client.get_glance(contracts)

    async def get_market_depth(self, contract, num_rows: int = 5, is_smart_depth: bool = False) -> dict:
        return await self.client.get_market_depth(contract, num_rows=num_rows, is_smart_depth=is_smart_depth)

    async def get_news_headlines(self, conId: int, provider_codes: str = '',
                                  total_results: int = 5) -> list[dict]:
        return await self.client.get_news_headlines(conId, provider_codes, total_results)

    def is_ib_connected(self) -> bool:
        return self.client.ib.isConnected()

    def _log_pulse(self) -> None:
        """Periodic heartbeat (scheduled in connected_event). Local reads
        only; never raises. The line's ABSENCE for >~2 intervals means the
        service (or its event loop) is wedged — greppable by the health
        monitor, unlike a silent hang."""
        # First, so that the suffix below is this pulse's. It has its own try:
        # an exception escaping the pulse ends the pulse for good (reactivex
        # disposes a periodic action that raises).
        self._publish_gateway_state()
        # A login whose account list was not there (or lacked the account) at
        # the instant of its connection is judged here (_note_login).
        self._note_login(getattr(getattr(self, 'client', None), 'ib', None), at_pulse=True)
        self._expire_stream_views()
        self._look_for_lost_quotes()
        self._keep_order_fees()
        try:
            book = getattr(self, 'book', None)
            ib_connected = self.client.ib.isConnected()
            tracker = getattr(self, 'order_tracker', None)
            farms_down = self._farms().down()
            logging.info(
                'pulse ib_connected=%s ib_upstream=%s open_orders=%s dropped_ticks=%d '
                'replay_required=%s unsettled_reservations=%s ib_answering=%s%s',
                ib_connected,
                bool(ib_connected and self._ib_upstream_connected),
                # The count the risk gate reads (gather_risk_inputs).
                (book.get_open_order_count(getattr(self, 'ib_account', None), self.ended_elsewhere)
                 if book is not None else 0),
                # Ticks the bounded publisher refused; a rising count is a
                # degraded feed (subscribers see gaps), MONITORING.md.
                getattr(self, 'zmq_pubsub_dropped_ticks', 0),
                tracker.health['replay_required'] if tracker is not None else None,
                self._unsettled_reservation_count(),
                # The first two flags are driven by error codes and the local
                # socket; neither changes when the link itself goes dead. This
                # one is the answer to a live request (see _probe_link).
                self.link_state()['answering'],
                # Only when there is something to say, so a healthy pulse
                # reads as it always has.
                (f' farms_down=[{",".join(farms_down)}]' if farms_down else '') + self._gateway_pulse_text()
                # The current connection's subscription setup has not completed
                # (or is being retried): every opening is refused meanwhile.
                + (' setup=pending' if self._ib_setup_pending() else '')
                # Self-checks of the order path that failed while an order was
                # being placed, since this start (_note_failed_self_check).
                + (' failed_self_checks=%d' % _self_checks['count']
                   if (_self_checks := _failed_self_checks_stated(self)) else '')
                # Working exits that can execute more than the position holds
                # (it shrank with no order of ours). Reported, never corrected.
                + self._exits_over_pulse_text(),
            )
            self._say_farm_outage()
        except Exception as ex:
            logging.warning('pulse failed: %s', ex)
        self._probe_link()
        # Every 10th pulse (~5 min): expire stale PENDING proposals so the
        # store, `mmr proposals` and the dashboard never offer an approvable
        # proposal whose prices are days old. Off the event loop (DuckDB I/O).
        self._proposal_sweep_counter = getattr(self, '_proposal_sweep_counter', 0) + 1
        if self._proposal_sweep_counter % 10 == 1:
            try:
                asyncio.get_event_loop().run_in_executor(None, self.sweep_stale_proposals)
            except RuntimeError:
                pass

    # ------------------------------------------------------------------
    # Gateway recovery: the gateway logged out of IBKR with its API port up
    # (2026-12-10: 1 h 45 min, every flag the watchdog reads healthy). This
    # process is the only party that hears IB say so; the watchdog inside the
    # gateway container is the only one that can restart it. This is the
    # trader's half: assess (pure, gateway_recovery.py), state it in the
    # shared directory (gateway_marker.py), say it in the log. Nothing here
    # touches a file on the event loop.
    # ------------------------------------------------------------------

    def _publish_gateway_state(self) -> None:
        """Assess the gateway's IBKR session on the current connection and hand
        the statement to the writer. Local reads only; never raises."""
        try:
            watch = getattr(self, '_gateway_watch', None)
            if watch is None:
                return
            ib = self.client.ib
            now = time.monotonic()
            farms_s = (self._farms().every_class_down_for(now)
                       if getattr(self, '_ib_farms_ib', None) is ib else None)
            last_tick = float(getattr(self.client, '_md_last_tick_at', 0.0) or 0.0)
            tick_s = max(0.0, time.time() - last_tick) if last_tick > 0 else None
            observation = watch.observe(
                watch.evidence(ib, ib.isConnected() is True, self.link_state()['answering'], farms_s, tick_s, now),
                now, time.time())
            self._gateway_observation = observation
            self._say_gateway_state(observation)
            writer = getattr(self, '_gateway_marker', None)
            if writer is not None:
                writer.submit(gateway_recovery.render(observation.statement))
        except Exception as ex:
            logging.warning('gateway recovery assessment failed: %s', ex)

    def _say_gateway_state(self, observation: 'gateway_marker.Observation') -> None:
        """The lines of the recovery, each once per 1100 (and again every half
        hour while it stands): mature; unanswered for that long and not a
        statement the watchdog will act on - NOT stated (``partial``), or
        ``lost`` and not old enough yet (its count started again; the line
        ends with what the watchdog last said it does with one that is);
        over."""
        alert = observation.alert
        if not alert:
            return
        assessment, statement = observation.assessment, observation.statement
        watch = getattr(self, '_gateway_watch', None)
        since = watch.lost_since(self.client.ib) if watch is not None else None
        unanswered = int(time.monotonic() - since[0]) if since is not None else 0
        if alert == 'lost':
            at = dt.datetime.fromtimestamp(since[1], dt.timezone.utc).strftime('%H:%M:%S UTC') if since else '?'
            prospect = self._gateway_prospect()
            # What this line says the watchdog will do is the watchdog's word
            # at this moment. While the line stands, _gateway_files_seen says
            # it when that word changes.
            self._gateway_prospects_said = {prospect}
            # ... and what a person can do: a restart of the gateway by hand,
            # unless this very line has just said that one could not log in.
            logging.error(
                'the gateway has been logged out of IBKR for %ds with its API port up: IB reported the '
                'connection lost (1100) at %s and has not restored it, every class of data farm is reported '
                'broken (%s) and no market data has arrived. Stated for the gateway watchdog (spell %s/%d): %s. %s',
                statement.held, at, ', '.join(self._farms().down()), statement.boot[:8], statement.spell,
                prospect, gateway_marker.operator_advice(prospect))
        elif alert == 'unasserted':
            self._gateway_prospects_said = None
            if assessment.state == gateway_recovery.LOST:
                # Its state is `lost`, and a sign of life started the count
                # again: not old enough yet. That much is this process's to
                # say. What happens when it IS old enough is not - whether it
                # is written at all, read, held off, only reported - so it is
                # the watchdog's last word, as in the mature line. (Until the
                # final review of 2026-12-11 this line promised "the 600s the
                # watchdog acts at" from the assessment alone: the identical
                # sentence with no recovery directory, with no watchdog
                # reading, under a hold and on a live gateway that only
                # reports - the live default - where the prospect of the same
                # status() said that nothing would be restarted. With a tick
                # every two minutes it is the ONLY ERROR there is.)
                then = self._gateway_prospect()
                logging.error(
                    'IB reported its IBKR connection lost (1100) %ds ago and has not restored it. The '
                    "gateway's state is `lost`, but not yet for long enough to be acted on: %s, and the %ds a "
                    'statement has to reach are counted from there. For a statement that has reached them: %s. %s',
                    unanswered, self._gateway_unstated_reason(assessment), statement.need, then,
                    gateway_marker.look_first(then))
            else:
                logging.error(
                    'IB reported its IBKR connection lost (1100) %ds ago and has not restored it, but this is '
                    'NOT being stated for automatic recovery: %s. Check the gateway (VNC) and restart it by '
                    'hand if it is logged out.', unanswered, self._gateway_unstated_reason(assessment))
        elif alert == 'over':
            self._gateway_prospects_said = None
            logging.warning('the IBKR-session loss (1100) reported above is over: %s',
                            'the gateway socket closed' if statement.state == gateway_recovery.DOWN
                            else 'IB restored the connection, or this is a new connection')

    def _gateway_unstated_reason(self, assessment: 'gateway_recovery.Assessment') -> str:
        """Why a 1100 that stands unanswered is not a statement the watchdog
        would act on: what is missing (``partial``), or what restarted the
        count (``lost``, and not for long enough)."""
        if assessment.state == gateway_recovery.PARTIAL and assessment.why == gateway_recovery.WHY_LINK:
            return 'IB is not answering live requests on this socket, so a restored session could not be heard'
        if assessment.state == gateway_recovery.PARTIAL:
            return ('not every class of data farm is reported broken (broken: %s)'
                    % (', '.join(self._farms().down()) or 'none'))
        if assessment.why == gateway_recovery.WHY_TICK:
            return 'market data arrived %ds ago' % int(assessment.held_s)
        if assessment.why == gateway_recovery.WHY_FARM_OK:
            return 'a data farm was reported OK %ds ago' % int(assessment.held_s)
        return 'every class of data farm has been reported broken for only %ds' % int(assessment.held_s)

    def _gateway_prospect(self) -> str:
        """What the gateway-side watchdog will do with a mature statement, from
        what the writer last read beside it: its policy, the hold file, and -
        since 2026-12-11 - what it CONCLUDED at its last check. A restart that
        is being withheld is said as that, with the reason; until then this
        went on promising the restart beside a watchdog that logged `not
        intervening` at every check (for good, with no ``Peer`` in jts.ini or
        an invalid cooldown stamp). A line the watchdog could not put a time
        on (``at=0``) is its word that it has no clock, not an old line."""
        seen = getattr(self, '_gateway_seen', None) or {}
        error = seen.get('error')
        if error == 'off' or not seen:
            return 'NO statement is being written (no recovery directory): nothing will be restarted'
        if error:
            return 'the statement could NOT be written (%s): nothing will be restarted' % error
        state = gateway_marker.parse_watchdog_state(seen.get('watchdog'))
        if state is not None and state.at == 0:
            # Not a line from 1970: `at=0` is the monitor's word for "I cannot
            # read my clock". Asked BEFORE its silence is - read as an age, it
            # was "NO gateway watchdog is reading it" beside one that had just
            # said why it restarts nothing, for either of its triggers.
            return gateway_marker.WATCHDOG_NO_CLOCK
        if state is None or time.time() - state.at > gateway_marker.WATCHDOG_SILENT_CHECKS * state.interval + 60:
            return ('NO gateway watchdog is reading it (the gateway container has not been restarted since '
                    'this was deployed, or its monitor is not running): nothing will be restarted')
        if state.verdict in gateway_marker.WATCHDOG_UNUSABLE:
            return gateway_marker.watchdog_withholds(state.verdict)
        if state.policy == 'restart':
            if seen.get('hold'):
                return 'an operator hold file is present: nothing will be restarted until it is removed'
            withheld = gateway_marker.watchdog_withholds(state.verdict)
            if withheld:
                return withheld
            return ('the watchdog restarts the gateway container once it has read this at %d consecutive checks '
                    '(one every %ds; at most one restart per 30 minutes)'
                    % (gateway_recovery.WATCH_CHECKS, state.interval))
        if state.policy == 'report':
            # Report mode is how the operator learns what arming would do: say
            # so when an armed watchdog would not be restarting either.
            would_withhold = gateway_marker.watchdog_would_withhold(state.verdict)
            return ('the watchdog is REPORT ONLY on this gateway (%s) and will restart nothing%s%s'
                    % (state.reason, '; MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 in .env and a gateway recreate arm it'
                       if state.reason == 'live-not-armed' else '',
                       '. ' + would_withhold if would_withhold else ''))
        return "the watchdog's IBKR-session recovery is off (%s): nothing will be restarted" % state.reason

    def _say_gateway_prospect_change(self) -> None:
        """While "the gateway has been logged out of IBKR ..." stands: say it
        (once per answer) when what the watchdog will do is no longer what
        that line said - above all when the restart is being WITHHELD. The
        line itself is only repeated every half hour, and it is said before
        the watchdog's deciding check, which can be five minutes later."""
        said = getattr(self, '_gateway_prospects_said', None)
        observation = getattr(self, '_gateway_observation', None)
        # (The line stands exactly as long as the statement is a mature
        # `lost`: every way out of that is an alert, and each alert that is
        # not this line forgets it - see _say_gateway_state.)
        if said is None or observation is None:
            return
        prospect = self._gateway_prospect()
        if prospect in said:
            return
        said.add(prospect)
        logging.error(
            'the gateway is still logged out of IBKR (spell %s/%d, %ds), and what its watchdog will do is no '
            'longer what was said above: %s',
            observation.statement.boot[:8], observation.statement.spell, observation.statement.held, prospect)

    def _gateway_files_seen(self, result: Dict[str, Any]) -> None:
        """Called when a statement write completes, with what the watchdog left
        beside it. Says once that the watchdog restarted the gateway, and when
        what it will do about a standing loss has changed."""
        self._gateway_seen = result
        self._say_gateway_prospect_change()
        if result.get('error'):
            return                          # nothing was read beside a statement that was not written
        record = gateway_marker.last_restart_record(result.get('restart_log'))
        previous = getattr(self, '_gateway_restart_seen', None)
        first_read = not getattr(self, '_gateway_restart_read', False)
        self._gateway_restart_read = True
        if record is None or record == previous:
            return
        self._gateway_restart_seen = record
        if first_read and time.time() - record.at > 900:
            return                          # an old restart, read by a new process
        when = dt.datetime.fromtimestamp(record.at, dt.timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
        if record.cause == 'upstream':
            logging.warning(
                'gateway recovery: the gateway container was restarted by its watchdog at %s (the IBKR session '
                'was lost with the API port up: %s) - that is why the IB socket disconnected',
                when, record.statement)
        else:
            # Not "that is why the socket disconnected": the port had been
            # closed for three checks before the watchdog acted.
            logging.warning(
                'gateway recovery: the gateway container was restarted by its watchdog at %s (the native API '
                'port was closed on three checks) - the IB socket disconnected before this restart, not '
                'because of it', when)

    def _gateway_pulse_text(self) -> str:
        """`` gateway=lost:540s`` on the pulse while a 1100 stands unanswered."""
        observation = getattr(self, '_gateway_observation', None)
        if observation is None or observation.statement.state not in (gateway_recovery.LOST, gateway_recovery.PARTIAL):
            return ''
        return ' gateway=%s:%ds' % (observation.statement.state, observation.statement.held)

    def _gateway_status(self) -> Optional[dict]:
        """The ``gateway_recovery`` block of ``status()``; None on a service
        that does not assess it or has not looked yet. Reads no file."""
        watch = getattr(self, '_gateway_watch', None)
        observation = getattr(self, '_gateway_observation', None)
        if watch is None or observation is None:
            return None
        seen = getattr(self, '_gateway_seen', None) or {}
        statement = observation.statement
        error = seen.get('error')
        out: dict = {
            'state': statement.state,
            'held_s': statement.held,
            'need_s': statement.need,
            'why': observation.assessment.why,
            'statement': 'off' if (error == 'off' or not seen) else ('unwritable: %s' % error if error else 'written'),
            'hold': bool(seen.get('hold')),
            'unanswered_s': None,
            # A `partial` is never acted on, whatever the watchdog would do
            # with a statement that said `lost`.
            'prospect': ('this is NOT being stated for automatic recovery - %s - so nothing will be restarted'
                         % self._gateway_unstated_reason(observation.assessment)
                         if statement.state == gateway_recovery.PARTIAL else self._gateway_prospect()),
        }
        ib = getattr(getattr(self, 'client', None), 'ib', None)
        since = watch.lost_since(ib)
        if since is not None and ib is not None and ib.isConnected() is True:
            out['unanswered_s'] = round(max(0.0, time.monotonic() - since[0]), 1)
        state = gateway_marker.parse_watchdog_state(seen.get('watchdog'))
        if state is not None:
            out['watchdog'] = dict(state._asdict(), age_s=max(0, int(time.time() - state.at)))
        record = gateway_marker.last_restart_record(seen.get('restart_log'))
        if record is not None:
            out['last_restart'] = {'at': record.at, 'cause': record.cause, 'gateway': record.gateway,
                                   'age_s': max(0, int(time.time() - record.at))}
        return out

    def _farm_epoch(self) -> FarmStatus:
        """The farm tracker for the CURRENT IB object: what an older connection
        was told is dropped at the first message from a new one.

        Every message the gateway sends goes through here before anything
        reads the tracker, so a list can never mix two connections - and a
        reconnect whose handshake carries a 1100 no longer keeps the old
        connection's entries with their old times (``connected_event`` skips
        its own reset in exactly that case)."""
        farms = self._farms()
        ib = getattr(getattr(self, 'client', None), 'ib', None)
        told = getattr(self, '_ib_farms_ib', None)
        if told is not None and told is not ib:
            farms.reset()
        self._ib_farms_ib = ib
        return farms

    def _farms(self) -> FarmStatus:
        """The farm tracker (created on first use for a Trader built without
        ``__init__``, as the test doubles are)."""
        farms = getattr(self, '_ib_farms', None)
        if farms is None:
            farms = self._ib_farms = FarmStatus()
        return farms

    @property
    def _ib_farms_down(self) -> Dict[int, str]:
        """``{2103 / 2105 / 2157: IB's message}`` for each class of farm with
        one reported broken - the shape this was first kept in."""
        return self._farms().by_code()

    def _say_farm_outage(self, now: Optional[float] = None) -> None:
        """Once per spell: every class of IB data farm has been broken for a
        minute (ERROR), and later that it no longer is (WARNING)."""
        farms = self._farms()
        current = time.monotonic() if now is None else now
        change = farms.alert(current)
        if change == 'lost':
            # The last clause said "IB says so (1100) only when it reconnects"
            # until 2026-12-11. True of a network cut (2026-12-09: the 1100
            # came 40 s after the network returned); on 2026-12-10, with the
            # gateway logged out, the 1100 arrived two seconds BEFORE this line.
            logging.error(
                'every class of IB data farm (market data, historical data, security definitions) '
                'has been reported broken for %ds: %s. The gateway has probably lost its connection '
                'to IBKR. It still answers the liveness probe, and IB\'s own word for the loss (1100) '
                'can come a minute after the farms or only when the network returns - until then '
                'every status flag reads healthy.',
                int(farms.every_class_down_for(current) or 0), ', '.join(farms.down()))
        elif change == 'back':
            logging.warning('IB data farms are no longer all reported broken%s',
                            f' (still broken: {", ".join(farms.down())})' if farms.down() else '')

    # ------------------------------------------------------------------
    # Is IB answering? (found 2026-11-16 with the network to the gateway
    # black-holed for 140 s: the socket stayed "connected", no error code
    # arrived - there was nobody to send one - and the pulse and `status` said
    # ib_connected=True ib_upstream=True throughout. Only `mmr verify`'s live
    # round trip knew.) Every pulse starts one such round trip and the next
    # pulse reports its answer.
    #
    # Since 2026-12-09 sustained silence also RECONNECTS (audit B1.16). A
    # black-holed link heals when the network does, and the same socket
    # resumes; a HALF-OPEN socket never does, and MMR used to wait on it for
    # ever with strategies blind and broker-side stops the only protection.
    # After LINK_SILENT_PROBES_BEFORE_RECONNECT unanswered requests in a row
    # (one per pulse: about two minutes) the socket is closed and the ordinary
    # disconnect path takes over - the path a dropped socket already takes
    # (attempts with backoff capped at two minutes, so a link that is really
    # down costs one attempt per two minutes, not a storm). Two limits:
    #   * while the gateway itself has reported its IBKR connection lost
    #     (1100), reconnecting the LOCAL socket cannot bring IBKR back, and the
    #     "restored" code resumes the existing socket with its data intact. It
    #     is given LINK_UPSTREAM_LOST_PATIENCE times as long - not for ever,
    #     because a socket that dies during an outage can never deliver that
    #     code;
    #   * MMR_LINK_RECONNECT_PROBES=0 switches the reconnect off (the state is
    #     still reported).
    # ------------------------------------------------------------------

    LINK_SILENT_PROBES_BEFORE_ERROR = 2
    LINK_SILENT_PROBES_BEFORE_RECONNECT = 4
    LINK_UPSTREAM_LOST_PATIENCE = 5
    LINK_RECONNECT_ENV = 'MMR_LINK_RECONNECT_PROBES'

    @classmethod
    def link_reconnect_probes(cls) -> int:
        """Unanswered live requests in a row before the socket is torn down
        and reconnected; 0 = never. From ``MMR_LINK_RECONNECT_PROBES``."""
        raw = os.environ.get(cls.LINK_RECONNECT_ENV)
        if raw is None or not raw.strip():
            return cls.LINK_SILENT_PROBES_BEFORE_RECONNECT
        try:
            value = int(raw.strip())
        except ValueError:
            value = -1
        if value < 0:
            raise ValueError(
                f'{cls.LINK_RECONNECT_ENV}={raw!r} is not a non-negative integer (unanswered IB '
                'requests in a row before a forced reconnect; 0 disables the reconnect)')
        return value

    def link_state(self) -> dict:
        """``{'answering': True | False | None, 'silent_s': float, 'error': str}``.
        None = no live request has completed yet on the CURRENT connection:
        the service has just started, the socket is down, or a new connection
        has not been asked yet. The answer belongs to the connection that gave
        it - an old connection's last "True" beside ``ib_connected=False``
        said for a whole outage that IB was answering."""
        state: Optional[_LinkState] = getattr(self, '_link_state', None)
        if state is None:
            return {'answering': None, 'silent_s': 0.0, 'error': ''}
        ib = self.client.ib
        if ib.isConnected() is not True or (state.ib is not None and state.ib is not ib):
            return {'answering': None, 'silent_s': 0.0, 'error': ''}
        silent = max(0.0, time.monotonic() - state.since) if state.answering is False else 0.0
        return {'answering': state.answering, 'silent_s': silent, 'error': state.error}

    def _probe_link(self) -> None:
        """Start one live round trip unless the last one is still out - on a
        connected socket only. A request made while the socket is down fails
        at once ("Not connected") and says nothing about a link: counted, it
        raised the dead-link ERROR at the second pulse of every ordinary
        outage and handed the next connection a count it had not earned."""
        task = getattr(self, '_link_probe_task', None)
        if task is not None and not task.done():
            return
        try:
            ib = self.client.ib
            if ib.isConnected() is not True:
                return
        except Exception:
            return              # the pulse calls this outside its own try and must never raise

        async def probe():
            result = await self.ping_ib()
            self._record_link_probe(bool(result.get('ok')), str(result.get('error') or ''), ib=ib)

        try:
            self._link_probe_task = asyncio.get_event_loop().create_task(probe())
        except RuntimeError:
            pass                # no running loop (shutdown, a unit test of the pulse)

    def _record_link_probe(self, ok: bool, error: str = '', now: Optional[float] = None,
                           ib: Any = None) -> None:
        """Keep the answer, and say so ONCE when IB stops answering and once
        when it answers again.

        ``ib`` is the connection the request was made on (None: the current
        one). The count belongs to that connection: a result from an IB object
        that has since been replaced, or one that arrives when the socket
        reports disconnected, is neither counted nor logged, and the first
        result on a new connection starts from nothing. Carried over, seven
        failures counted during an outage let ONE unanswered request close the
        fresh socket, where the rule is four in a row."""
        current = self.client.ib
        ib = current if ib is None else ib
        if ib is not current or ib.isConnected() is not True:
            return
        now = time.monotonic() if now is None else now
        kept: Optional[_LinkState] = getattr(self, '_link_state', None)
        previous: _LinkState = kept if kept is not None and kept.ib is ib else _LinkState(None, now, 0, '', ib)
        if ok:
            if previous.failures >= self.LINK_SILENT_PROBES_BEFORE_ERROR:
                logging.warning('IB is answering again after %.0fs of silence', now - previous.since)
            self._link_state = _LinkState(True, now, 0, '', ib)
            return
        failures = previous.failures + 1
        since = previous.since if previous.failures else now
        self._link_state = _LinkState(False, since, failures, error, ib)
        reconnect_after = getattr(self, '_link_reconnect_after', self.LINK_SILENT_PROBES_BEFORE_RECONNECT)
        if failures == self.LINK_SILENT_PROBES_BEFORE_ERROR:
            logging.error(
                'IB has not answered a live request for %.0fs (%s) while the socket reports connected=%s: '
                'the link to the gateway may be dead. ib_connected / ib_upstream cannot show this (they follow '
                'error codes, and none can arrive); `mmr verify` fails its round trip. %s',
                now - since, error or 'no reply', self.client.ib.isConnected(),
                (f'A reconnect is forced after {reconnect_after} unanswered requests in a row.'
                 if reconnect_after > 0 else
                 f'No reconnect is forced ({self.LINK_RECONNECT_ENV}=0).'))
        if reconnect_after > 0:
            self._reconnect_silent_link(failures, reconnect_after, now - since)

    def _reconnect_silent_link(self, failures: int, reconnect_after: int, silent_s: float) -> None:
        """Close a socket IB has stopped answering on, so the disconnect path
        reconnects it. Every ``reconnect_after`` unanswered requests, not once:
        a reconnect that "succeeds" onto a link that still does not answer is
        tried again rather than trusted."""
        upstream_ok = bool(getattr(self, '_ib_upstream_connected', True))
        threshold = reconnect_after if upstream_ok else reconnect_after * self.LINK_UPSTREAM_LOST_PATIENCE
        if failures % threshold != 0:
            return
        if getattr(self, '_reconnecting', False) or not self.client.ib.isConnected():
            return                      # the disconnect path is already at work
        logging.error(
            'IB silent for %.0fs (%d unanswered requests) on a socket that reports connected%s: closing it '
            'and reconnecting. Orders at the broker are untouched; live orders read Disconnected until the '
            'new connection reports them.',
            silent_s, failures,
            '' if upstream_ok else f', {self.LINK_UPSTREAM_LOST_PATIENCE}x the usual wait because the gateway '
                                   f'had reported its IBKR connection lost ({self._ib_upstream_error or "1100"})')
        self._schedule_reconnect()

    def sweep_stale_proposals(self) -> dict:
        """Expire stale PENDING proposals; report (never change) stale APPROVED ones."""
        result: dict = {'expired': [], 'stale_approved': []}
        ttl = getattr(self, 'proposal_ttl', None)
        if ttl is None or not isinstance(getattr(self, 'duckdb_path', None), str):
            return result
        try:
            from trader.data.proposal_store import ProposalStore
            store = ProposalStore(self.duckdb_path)
            result['expired'] = [p.id for p in store.expire_stale(ttl)]
            result['stale_approved'] = [p.id for p in store.stale_approved(ttl)]
            warned = self.__dict__.setdefault('_stale_approved_warned', set())
            fresh = [i for i in result['stale_approved'] if i not in warned]
            if fresh:
                warned.update(fresh)
                # Names only commands that exist (it used to recommend a
                # resume flag `mmr approve` does not have) and promises no
                # path that does not: nothing completes an APPROVED row
                # whose order was sent.
                logging.warning(
                    'stale APPROVED proposal(s) %s: claimed but never reached a terminal '
                    'state — check IB (`mmr orders`, `mmr reconcile`). With no order at the '
                    'broker, `mmr reject <id>` marks the claim FAILED; a claim whose order '
                    'was sent stays APPROVED', fresh)
        except Exception as ex:
            logging.warning('proposal expiry sweep failed: %s', ex)
        return result

    async def ping_ib(self) -> dict:
        """Live IB socket round-trip (reqCurrentTime with a 5s deadline).

        ``get_status()``'s flags can freeze true on a half-open socket —
        G3's 10.5h invisible outage — because they are driven by error
        codes that never arrive when the socket itself dies. An actual
        request/response is the liveness signal used by `mmr verify`.
        """
        ib = self.client.ib
        pending = getattr(self, '_ib_ping_request', None)
        if pending is None or pending[0] is not ib or pending[1].done():
            # One probe at a time per IB instance, shared by every caller.
            # (ib_async 2 kept one 'currentTime' future and a second request
            # stranded the first caller; ib_async 3 shares it natively.)
            # RPC handlers share this loop; publish the task before yielding.
            async def request():
                async def round_trip():
                    # Gateway can suppress subsecond currentTime requests.
                    # Space new sends from the previous attempt's completion,
                    # while still requiring a new response for every task.
                    completed = getattr(self, '_ib_ping_completed', None)
                    if completed is not None and completed[0] is ib:
                        delay = 1.0 - (asyncio.get_running_loop().time() - completed[1])
                        if delay > 0:
                            await asyncio.sleep(delay)
                    if self.client.ib is not ib:
                        raise ConnectionError('IB connection replaced during ping')
                    return await ib.reqCurrentTimeAsync()

                try:
                    server_time = await asyncio.wait_for(
                        round_trip(), timeout=5.0)
                    if self.client.ib is not ib:
                        raise ConnectionError('IB connection replaced during ping')
                    return {'ok': True, 'ib_server_time': str(server_time)}
                except asyncio.TimeoutError as ex:
                    # Withdraw the unanswered request. ib_async 3 would
                    # otherwise discard the reply to the NEXT ping as this
                    # one's, and one lost reply would read as a dead link on
                    # every later probe (see ib_compat.forget_unanswered). Any
                    # reply that arrives is what this probe is asking for.
                    forget_unanswered(ib, 'currentTime')
                    return {'ok': False, 'error': '{}: {}'.format(type(ex).__name__, ex)}
                except Exception as ex:
                    return {'ok': False, 'error': '{}: {}'.format(type(ex).__name__, ex)}
                finally:
                    if self.client.ib is ib:
                        self._ib_ping_completed = (ib, asyncio.get_running_loop().time())

            pending = (ib, asyncio.create_task(request()))
            self._ib_ping_request = pending
        # One cancelled RPC must not cancel another caller's shared probe.
        # The task owns one five-second deadline including any spacing wait;
        # completed results are never reused, and an IB replacement gets an
        # independent fresh request.
        return await asyncio.shield(pending[1])

    @log_method
    def red_button(self):
        self.client.ib.reqGlobalCancel()

    # status() is polled heavily by strategy_service, the CLI, and the
    # risk-gate. Retain a 1-second cache, but sample the cheap local socket
    # flag on every call: disconnects and upstream error events must bypass
    # an otherwise fresh connected result. No @log_method — the decorator's
    # inspect.signature + repr for every call adds measurable overhead on a
    # hot path, and the RPC server already DEBUG-logs each dispatch.
    def status(self) -> dict:
        ib_connected = self.client.ib.isConnected()
        upstream_connected = bool(ib_connected and self._ib_upstream_connected)
        upstream_error = None
        if not upstream_connected:
            upstream_error = self._ib_upstream_error
            if not ib_connected and not upstream_error:
                upstream_error = 'IB Gateway socket disconnected'
        # Whether the subscription setup this connection owes has run to its
        # end. False = pending or being retried: every opening is refused
        # (margin_checks, `broker_setup`), exits are served.
        setup_complete = not self._ib_setup_pending()
        # Where the policy the gate has in force is not what its configuration
        # states (risk_gate.gate_status): limits changed on the running
        # service, a gate with no trading-filter object. Read on every call,
        # like the flags above - a change made a moment ago is not served
        # from the cache as "none".
        gate_stated = gate_status(getattr(self, 'risk_gate', None))
        # The self-checks of the order path that failed while an order was
        # being placed (_note_failed_self_check). Read on every call for the
        # same reason: one that failed a moment ago is not served as "none".
        self_checks_stated = _failed_self_checks_stated(self)
        # Whether the login of the connected session manages the configured
        # account (_note_login; owner decision 66), and when it does not, the
        # accounts it does manage: every opening is refused meanwhile. Read
        # on every call - it is True again the moment the socket is down.
        other_login = self._login_not_managing()
        # All that was heard of the orders is in the journal, and what was
        # missed while IB was away has been replayed: whoever says that
        # something did NOT become of an order (trader/triggers) needs it.
        tracker = getattr(self, 'order_tracker', None)
        order_log = tracker.health if tracker is not None else None
        order_log_complete = order_log is not None and order_log['pending'] == 0 and not order_log['replay_required']
        now = time.monotonic()
        cached_ts = getattr(self, '_status_cache_ts', 0.0)
        if now - cached_ts < 1.0:
            cached = getattr(self, '_status_cache', None)
            if (cached is not None
                    and cached.get('ib_connected') == ib_connected
                    and cached.get('ib_upstream_connected') == upstream_connected
                    and cached.get('ib_upstream_error') == upstream_error
                    and cached.get('ib_setup_complete') == setup_complete
                    and cached.get('order_log_complete') == order_log_complete
                    and cached.get('ib_account_managed') is (other_login is None)
                    and cached.get('ib_managed_accounts') == other_login
                    and all(cached.get(key) == gate_stated.get(key) for key in GATE_STATUS_KEYS)
                    and cached.get('failed_self_checks') == self_checks_stated):
                return cached
        status = {
            'ib_connected': ib_connected,
            'ib_upstream_connected': upstream_connected,
            'ib_setup_complete': setup_complete,
            'order_log_complete': order_log_complete,
            'ib_account_managed': other_login is None,
            'storage_connected': self.data is not None,
            # Identifies THIS trader_service process. Market-data
            # subscriptions live only in its memory, so when this value
            # changes every subscription is gone and subscribers must ask
            # again. strategy_service watches it; see _reconcile_sync.
            'boot_id': _BOOT_ID,
        }
        if not upstream_connected:
            status['ib_upstream_error'] = upstream_error
        if other_login is not None:
            status['ib_managed_accounts'] = other_login
        # Whether IB answered the last live request (None until the first
        # completes). The two flags above stay True on a dead link.
        link = self.link_state()
        status['ib_answering'] = link['answering']
        if link['answering'] is False:
            status['ib_silent_s'] = round(link['silent_s'], 1)
            status['ib_answering_error'] = link['error']
        # Farms the gateway reports broken, by name. Not a disconnect by
        # itself; with every farm listed it is the gateway cut off from IBKR,
        # which no other field here shows (see ib_farms).
        status['ib_farms_down'] = self._farms().down()
        # The gateway's IBKR session as this connection shows it, and what the
        # gateway-side watchdog last said (cached by the writer: never a file
        # read here). Absent on a service that does not assess it.
        try:
            _recovery = self._gateway_status()
            self._gateway_status_problem = None
        except Exception as ex:
            # Every client polls status(); this block is information.
            _recovery = None
            _problem = '%s: %s' % (type(ex).__name__, ex)
            if _problem != getattr(self, '_gateway_status_problem', None):
                self._gateway_status_problem = _problem
                logging.warning('gateway recovery: the status block could not be built (%s); status() carries '
                                'none until it can', _problem)
        if _recovery is not None:
            status['gateway_recovery'] = _recovery
            if _recovery.get('unanswered_s') is not None:
                status['ib_upstream_down_s'] = _recovery['unanswered_s']
        # The unsettled physical reservations that hold exit capacity now: the
        # rows `mmr reservations` lists as blocking, by the listing's own
        # judgement (_unsettled_reservation_count; owner's answer D of
        # 2026-12-16). Computed on the cache the last complete journal read
        # left behind (maintained by reserve/unreserve/settle) and the order
        # tracker's view, NOT a fresh SQLite read: status() must stay cheap.
        # None until a complete read has happened. A nonzero value with
        # nothing working at the broker is the phantom-send signal;
        # `mmr reservations` (list_order_reservations) lists every row, the
        # ones that do not block included.
        status['unsettled_reservations'] = self._unsettled_reservation_count()
        status['dropped_ticks'] = getattr(self, 'zmq_pubsub_dropped_ticks', 0)
        _daily_loss = self._daily_loss_refusing_openings()
        if _daily_loss is not None:
            status['daily_loss_refuses_openings'] = _daily_loss
        _account_day = self._account_day()
        if _account_day is not None:
            status['account_day'] = _account_day
        _daily_figure = self._daily_figure_and_result()
        if _daily_figure is not None:
            status['daily_figure'] = _daily_figure
        # Policy a client needs BEFORE it does something irreversible (e.g.
        # cancelling an order it means to replace): the effective value in
        # this process, env overrides included.
        status['require_proposal_approval'] = bool(getattr(self, 'require_proposal_approval', False))
        # What the trader.yaml this service started with states that nothing
        # understands: while the list is there, every opening is refused.
        # Absent when there is none.
        _findings = tuple(getattr(self, '_config_findings', ()) or ())
        if _findings:
            status['config_findings'] = [finding.sentence for finding in _findings]
        # The limits changed on the running service, for as long as they are
        # not the configuration's; a gate with no trading-filter object (the
        # deny / allow lists are not applied). Each absent when there is none.
        status.update(gate_stated)
        # Which of the order path's own self-checks failed while an order was
        # being placed, and how often. Absent when none has.
        if self_checks_stated is not None:
            status['failed_self_checks'] = self_checks_stated
        # The policy files in force, in full, and whether they are in one
        # directory (the filter and the sizing rules are read from the
        # configuration directory whatever trader.yaml the service started on).
        _policy = _policy_files_in_force(self)
        if _policy is not None:
            status['policy_files'] = _policy
        # The execution journal as the order tracker sees it. While it is not
        # healthy every opening is refused (margin_checks, `execution_journal`)
        # and exits are served; `error` is why, in the tracker's own words.
        _journal = self._execution_journal_status()
        if _journal is not None:
            status['execution_journal'] = _journal
        self._status_cache = status
        self._status_cache_ts = now
        return status

    def _unsettled_rows_held(self, account: str, cached_rows: list) -> list[dict]:
        """The unsettled reservation rows of ``account`` as this process holds
        them, with no journal read: the rows the last complete read left in
        the cache, merged with the rows reserved in memory while the order
        journal could not be written (``EmergencyOrderJournal``, a dict in
        this process), less the claims the operator settled in memory.

        It is the merge ``_load_reservations`` makes for the listing and for
        every reduction - the same key, the same refusal of a claim the two
        hold differently, the same leg count - so that the pulse's count sees
        the rows the listing sees. Without it an exit reserved in memory whose
        send the broker never acknowledged left the count at the first
        complete read after the outage (which caches the durable rows only),
        while it was listed as blocking and went on holding its shares. It
        raises what the merge raises; the count answers None then."""
        merged = {(row['intent_id'], row['client_id'], row['order_id']): row for row in cached_rows}
        emergency = getattr(self, '_emergency_order_journal', None)
        for row in ([] if emergency is None else emergency.reservations(account)):
            key = (row['intent_id'], row['client_id'], row['order_id'])
            previous = merged.get(key)
            if previous is not None and any(previous.get(field) != row.get(field)
                                            for field in ('conid', 'action', 'quantity', 'broker_reference')):
                raise RuntimeError('UNKNOWN: conflicting durable and emergency order reservations')
            if previous is not None:
                counts = (previous['leg_count'], row['leg_count'])
                row = dict(row, leg_count=max(counts) if all(counts) else 0)
            merged[key] = row
        for key in list(self.__dict__.get('_pending_operator_settlements') or ()):
            merged.pop(key, None)
        return list(merged.values())

    async def _read_reservations_after_the_start(self) -> None:
        """The account's unsettled reservation rows, read once for the count of
        the pulse, and for an exit that is asked while the journal cannot be
        read later.

        Nothing read them until the first order, the first reduction or `mmr
        reservations`: on 2026-12-28 the pulse said ``unsettled_reservations=None``
        for ten hours after a restart, which is when an operator asks what the
        process before it left behind.

        It fills an empty cache and never replaces one. An order that is
        reserved meanwhile adds itself to the cache after its own row is
        written (``reserve_broker_order``), so whichever of the two comes
        first, the rows are complete. Report only: a failure is said, and the
        next order reads for itself as before."""
        account = getattr(self, 'ib_account', None)
        if not account or getattr(self, '_server_reservation_cache', None) is not None:
            return
        try:
            journal = await asyncio.to_thread(self.server_order_journal)
            rows = await asyncio.to_thread(journal.reservations, account)
        except Exception as ex:
            logging.warning('the order reservations could not be read after the start (%s): the pulse carries '
                            'unsettled_reservations=None until they are; `mmr reservations` lists the rows',
                            f'{type(ex).__name__}: {ex}'.rstrip(': '))
            return
        if (getattr(self, '_server_reservation_cache', None) is None and self.ib_account == account
                and not self.__dict__.get('_pending_operator_settlements')):
            self._server_reservation_cache = (account, rows)

    def _unsettled_reservation_count(self) -> Optional[int]:
        """How many unsettled reservations hold exit capacity NOW: the number
        of rows `mmr reservations` lists with ``blocking`` true (owner's
        answer D of 2026-12-16). It is ``unsettled_reservations`` in the pulse
        and in ``status()``.

        It used to be the number of unsettled ROWS. The row of an order that
        has ended is settled only when the next reduction on the account is
        evaluated, so after an ordinary filled close it read 1 with nothing
        working and nothing held.

        The judgement is the listing's own (``_judged_reservations``), made on
        what this process already holds: the rows the last complete journal
        read left in the cache (kept current by reserve / unreserve / settle)
        merged with the rows reserved in memory during a journal outage
        (``_unsettled_rows_held``, the listing's merge), the order tracker's
        view and the session's trades. The journal is not
        read, nothing is awaited and nothing is written - no row is settled
        here, and the order path's own list of submitted trades is left as it
        is (``_REPORT_ONLY_READ``). The pulse calls this from a timer on the
        event loop.

        None when it cannot be said: no complete read of this account's rows
        yet, or the judgement itself failed. Never a number smaller than what
        may be holding an exit - a row that cannot be judged for want of a
        readable working-order set or quantity is blocking, as in the listing
        and as the reduction coordinator treats it."""
        cached = getattr(self, '_server_reservation_cache', None)
        account = getattr(self, 'ib_account', None)
        if cached is None or account is None or cached[0] != account:
            return None
        token = _REPORT_ONLY_READ.set(True)
        try:
            count = sum(1 for _verdict, blocking, _reserved, _note
                        in self._judged_reservations(account, self._unsettled_rows_held(account, cached[1]))
                        if blocking)
            self._reservation_count_problem = None     # the same failure, later, is said again
            return count
        except Exception as ex:
            # Said once per reason: the pulse asks every 30 seconds.
            problem = '%s: %s' % (type(ex).__name__, ex)
            if problem != getattr(self, '_reservation_count_problem', None):
                self._reservation_count_problem = problem
                logging.warning('the reservations that hold exit capacity could not be counted (%s): the pulse '
                                'and status carry unsettled_reservations=None until they can; '
                                '`mmr reservations` lists the rows', problem)
            return None
        finally:
            _REPORT_ONLY_READ.reset(token)

    def get_unique_client_id(self) -> int:
        new_client_id = max(self.tws_client_ids) + 1
        self.tws_client_ids.append(new_client_id)
        self.tws_client_ids.append(new_client_id + 1)
        return new_client_id

    def get_pnl(self) -> List[PnLSingle]:
        return self.pnl.get_all()

    # Async + thread-offloaded. This is the method strategy_service calls
    # every reconcile (30s) plus what the CLI's `portfolio` command hits,
    # so it's on a hot path. Iterating the portfolio dict is cheap, but
    # building PortfolioSummary dataclasses and doing the PnL-cache lookup
    # per item was one of the callsites starving the trader_service event
    # loop (RPC handler slow-callback warnings at ~1s). Running the body
    # in a worker thread keeps the loop responsive for ticker dispatch
    # and other RPC requests.
    async def get_portfolio_summary(self) -> List[PortfolioSummary]:
        return await asyncio.to_thread(self._get_portfolio_summary_sync)

    def _get_portfolio_summary_sync(self) -> List[PortfolioSummary]:
        def find_pnl_or_nan(account: str, contract: Contract) -> float:
            if str((account, contract.conId)) in self.pnl.cache:
                # ib_async 3 leaves a P&L field IBKR did not compute as None
                # (2.x: NaN); every reader of dailyPNL expects a float.
                return num(self.pnl.cache[str((account, contract.conId))].dailyPnL)
            else:
                return float('nan')

        def last_told(item: PortfolioItem) -> Tuple[float, float, float]:
            try:
                key, before = str((item.account, item.contract.conId)), self.__dict__.get('_live_when_the_row_came', {})
                return as_last_told(item, self.pnl.cache.get(key), key in before and self.pnl.cache_last_updated.get(key) != before[key])
            except Exception as ex:             # an exit asks for these rows as well: they are given, whatever is wrong with the other
                logging.log(TRACE, 'the row of %s is given as it is: %s', getattr(item.contract, 'symbol', '?'), _named(ex))
                return num(item.marketPrice), num(item.marketValue), num(item.unrealizedPNL)

        # Source of truth: always ask ib_async's ib.portfolio() directly.
        # The old path read from self.portfolio (our Portfolio cache), which
        # is populated by the updatePortfolioEvent observer — if that
        # observer chain ever breaks (e.g. event handlers dropped across an
        # IB() replacement), the cache stays empty even though ib.portfolio()
        # returns the live data. Reading directly is O(N) in position count
        # and already fast; no reason to route through the cache.
        portfolio_items = []
        try:
            portfolio_items = self.client.ib.portfolio(
                account=self.ib_account
            ) if self.ib_account else self.client.ib.portfolio()
        except Exception as ex:
            logging.warning(
                'ib.portfolio() failed, falling back to local cache: %s', ex,
            )
            portfolio_items = self.portfolio.get_portfolio_items()

        # If ib_async returned empty (e.g. subscription not ready) but our
        # local cache has items from a prior event, prefer the cache —
        # belt-and-braces for the reverse failure.
        if not portfolio_items and self.portfolio.portfolio_items:
            portfolio_items = self.portfolio.get_portfolio_items()
            self._say_summary_from_memory(portfolio_items)

        summary: List[PortfolioSummary] = []
        for portfolio_item in portfolio_items:
            # PortfolioSummary is MMR's own float record and what crosses RPC
            # to every reader of the book; ib_async 3 holds these as Decimal.
            price, value, unrealized = last_told(portfolio_item)
            summary.append(PortfolioSummary(
                contract=portfolio_item.contract,
                position=num(portfolio_item.position),
                marketValue=value,
                averageCost=num(portfolio_item.averageCost),
                unrealizedPNL=unrealized,
                realizedPNL=num(portfolio_item.realizedPNL),
                account=portfolio_item.account,
                marketPrice=price,
                dailyPNL=find_pnl_or_nan(portfolio_item.account, portfolio_item.contract)
            ))
        return summary

    def _say_summary_from_memory(self, remembered: list) -> None:
        """One WARNING when the portfolio summary is answered from MMR's memory
        and a remembered row claims a size (BUG-295).

        ``ib.portfolio()`` listed nothing, and the cache answered in its
        place: it never removes an entry and has no account filter, so its
        rows can be shares sold while MMR was not listening, or another
        account's. The rows are LISTED exactly as before (owner decision 11:
        exits keep them); until this line the log said nothing about it - only
        a read that RAISED was logged.

        Named: every remembered row whose size is not zero, a row that states
        no size included - symbol, conId, size, account. Rows of size zero are
        the ordinary last marks of closed positions and are not named, so a
        flat account says nothing. Said once per distinct set of such rows per
        process: this runs on every reconcile of strategy_service (30 s) and
        on every `mmr portfolio`.

        A report only: it changes no row, and whatever goes wrong while the
        line is composed is logged at DEBUG and costs the summary nothing.
        """
        try:
            claimed = []
            for item in remembered:
                size = num(item.position)
                if size == 0:
                    continue
                contract = item.contract
                symbol = str(getattr(contract, 'localSymbol', '') or getattr(contract, 'symbol', '') or '?')
                stated = 'no size stated' if size != size else f'size {size:.12g}'
                claimed.append(f'{symbol} (conId {getattr(contract, "conId", "?")}, {stated}, '
                               f'account {str(item.account)})')
            if not claimed:
                return
            said = self.__dict__.setdefault('_summary_from_memory_said', set())
            rows = frozenset(claimed)
            if rows in said:
                return
            said.add(rows)
            logging.warning(
                'portfolio summary answered from memory: ib.portfolio() listed nothing, and %d remembered '
                'row(s) claim a size the broker has not confirmed on this read: %s. They are listed as '
                'before (`mmr portfolio`, `close` and `resize-positions` read them); `mmr positions` is '
                'what an order is judged against. Said once for this set of rows.',
                len(claimed), '; '.join(sorted(claimed)))
        except Exception as ex:
            logging.debug('the rows a portfolio summary took from memory could not be named: %s', ex)

    @staticmethod
    def routable_contract(contract: Contract) -> Contract:
        """An order-routable copy of a broker inventory record.

        IB reports a held contract in shapes that are not how an order should
        be routed, and which shape depends on the message and the ib_async
        version (measured against Gateway 10.53, 2026-12-08):

        * ``exchange=''`` with the listing in ``primaryExchange`` — a
          portfolio contract under ib_async 2. IB rejects ``placeOrder`` on it
          with error 321 ("Please enter exchange"); the server-side emergency
          reduction once placed the raw record and failed on every retry.
        * the LISTING exchange in ``exchange`` and an empty
          ``primaryExchange`` — every ``ib.positions()`` contract, and every
          portfolio contract under ib_async 3. IB accepts an order on it and
          sends it to that exchange DIRECTLY: no SMART routing, no overnight
          venue, direct-routing fees, and a precautionary-settings refusal
          (10311) unless the account bypasses it. For a US stock the route is
          SMART with the listing named in ``primaryExchange``.
        * the same US listing exchange in BOTH fields — a stored universe row
          for the "home" listing, which the SDK's resolver prefers. Not a
          broker record, but the same direct route, and nothing in MMR asks
          for it on purpose (``is_inventory_listing_route``).

        A stock or an option of the first shape goes where
        ``ib_compat.blank_exchange_route`` says, as it does from the
        placement chokepoint: SMART for a US listing or a US-dollar
        instrument, otherwise its listing exchange.

        The conId is kept exactly; only the routing venue changes. A contract
        that names a route and a DIFFERENT listing is returned as a copy,
        unchanged. A non-US listing exchange in ``exchange`` is left alone:
        the listing venue is always a valid direct route there, and SMART is
        a per-listing capability.
        """
        routed = copy.copy(contract)
        if is_inventory_listing_route(routed):
            routed.primaryExchange = str(routed.exchange).strip()
            routed.exchange = 'SMART'
            return routed
        if (routed.exchange or '').strip():
            return routed
        sec_type = (routed.secType or '').upper()
        if sec_type == 'CASH':
            routed.exchange = 'IDEALPRO'
        elif sec_type in ('STK', 'OPT') and str(routed.primaryExchange or '').strip():
            # A listed stock or option that names no exchange: the one rule
            # the placement chokepoint applies too (decision 77) - SMART for
            # a US listing or a US-dollar instrument, otherwise its listing
            # exchange.
            routed.exchange = blank_exchange_route(str(routed.primaryExchange), routed.currency)
        elif sec_type in {'STK', 'ETF', 'OPT', 'WAR', 'CFD', 'BOND', 'FUND', ''}:
            routed.exchange = 'SMART'
        elif (routed.primaryExchange or '').strip():
            routed.exchange = routed.primaryExchange
        return routed

    def get_positions(self) -> List[Position]:
        # See _get_portfolio_summary_sync for rationale — hit ib_async
        # directly rather than relying on the event-driven local cache.
        try:
            ib = self.client.ib
            positions = ib.positions(
                account=self.ib_account
            ) if self.ib_account else ib.positions()
            if positions:
                return self._pairs_as_filled([p for p in positions if p.account == self.ib_account])
            # Empty. Once this connection has completed a positions sync, empty
            # is the ANSWER: the account is flat. The cache below is never
            # cleared, so falling back to it here reported a position that was
            # closed while MMR was disconnected (its stop filled across a
            # gateway restart) as still held — and a SELL against it then
            # classified as exit-class, i.e. went out ungated and opened a
            # short. The cache is only for the moments before the first sync.
            if getattr(self, '_positions_synced_ib', None) is ib and ib.isConnected() is True:
                return []
        except Exception as ex:
            logging.warning('ib.positions() failed, using cache: %s', ex)
        return self._pairs_as_filled([p for p in self.portfolio.get_positions() if p.account == self.ib_account])

    def _own_orders_of(self, conid: int) -> Tuple[pair_holding.OwnOrder, ...]:
        rows = [row for row in self.order_tracker.marked_snapshot() if row['conId'] == conid and row['account'] == self.ib_account]
        return tuple(pair_holding.OwnOrder(
            {'BUY': True, 'SELL': False}[row['action']], float(row['filled']),
            bool(row.get('fillQuantityKnown', True)) and not row.get('identityAmbiguous') and (row['status'] in self._TERMINAL_STATUSES or bool(row['observedSinceReplay'])),
            dt.datetime.fromisoformat((row.get('execution') or {}).get('time') or row['observed_at']).timestamp(),
            float(row.get('avgFillPrice') or 0.0)) for row in rows)

    async def pairs_held(self) -> List[Position]:
        """The currency pairs that are held, as rows of the list of positions: those that IBKR's list has, and those it leaves out (the first
        trade in a pair, and all of them after a night), as this service's own fills say. For what a person is shown and closes by hand:
        ``get_positions`` is as it was, and nothing that judges an order asks this. A pair that cannot be named is an ERROR line."""
        positions = self.get_positions()
        said = [row for row in positions if str(getattr(row.contract, 'secType', '') or '').upper() == 'CASH']
        listed = {int(row.contract.conId or 0) for row in positions}
        named = {row['conId']: row['symbol'] for row in self.order_tracker.marked_snapshot()
                 if row['account'] == self.ib_account and row['filled'] and row['conId'] not in listed}
        for conid, symbol in named.items():
            # The record has no type of what it traded: a base currency is three letters, and which of them are pairs IBKR says, once.
            if len(symbol) != 3 or not (size := self._held_of_a_pair(conid, 0.0)):
                continue
            kinds: Dict[int, Optional[Contract]] = self.__dict__.setdefault('_what_is_a_pair', {})
            if conid not in kinds:
                try:
                    details = await contract_details_within(self.client.ib, Contract(conId=conid))
                except Exception as ex:
                    logging.error('%s of %s (conId %s) are held by the own fills, if it is a currency pair, and are not in the list of positions: '
                                  'IBKR could not be asked what it is (%s)', size, symbol, conid, _named(ex))
                    continue
                kinds[conid] = next((each.contract for each in details or [] if each.contract.secType == 'CASH' and each.contract.conId == conid), None)
            if (contract := kinds[conid]) is not None:
                cost = pair_holding.average_cost(self._own_orders_of(conid)) or 0.0
                said.append(Position(self.ib_account, contract, Decimal(str(size)), Decimal(str(cost))))
        return said

    def _exit_report_fields(self, trade) -> dict:
        """What the report on working exits larger than the position reads
        off one order (owner decision 20; ``reduction_capacity.
        exits_exceeding_position``). Never raises: a field that cannot be
        read is the value that counts the order as nothing (``remaining``
        None) or as an order on its own (no group, no parent).

        ``remaining`` is what reduction coordination would count the order
        for - ``_working_reduction_quantity``, with its guards: a quantity
        that cannot be believed is unreadable, never a number.
        """
        order = getattr(trade, 'order', trade)

        def whole(name: str) -> int:
            try:
                return int(getattr(order, name, 0) or 0)
            except (TypeError, ValueError, OverflowError):
                return 0

        try:
            remaining: Optional[float] = float(_working_reduction_quantity(trade))
        except Exception:
            remaining = None
        group = getattr(order, 'ocaGroup', '')
        parent = whole('parentId')
        if not group and isinstance(ordered := getattr(trade, 'serverOrder', None), Order):
            # An order of this session is kept as it was sent, and IB names the group of a bracket's legs itself: that is in IB's own
            # copy. Every bracket was twice its position in the pulse until the next connection read it anew (2026-12-29).
            order, group = ordered, ordered.ocaGroup
        group = group if isinstance(group, str) else ''
        return {
            'remaining': remaining,
            'ocaGroup': group,
            'ocaType': whole('ocaType') if group else 0,
            'parentId': parent,
        }

    def _exits_over_position(self) -> Optional[Dict[int, str]]:
        """conId -> ``<working>/<held>`` for every instrument whose working
        exits can execute more than the pinned account holds, or that has a
        stop working over no position - or None when that cannot be said.

        Local reads only (``get_positions`` and ib_async's own list of open
        trades): this runs in the pulse. The orders judged are the pinned
        account's that have not ended elsewhere (``ended_elsewhere``); the
        attached child of an order that is still listed is left out by the
        rule itself. None - nothing is said - unless the socket is
        connected, this connection has completed a positions sync and the
        open trades could be listed: "no position" must be an answer, not a
        table that has not been filled yet.
        """
        ib = self.client.ib
        if ib.isConnected() is not True or getattr(self, '_positions_synced_ib', None) is not ib:
            return None
        trades = ib.openTrades()
        if not isinstance(trades, (list, tuple)):
            return None
        held = []
        for position in self.get_positions() or []:
            contract = getattr(position, 'contract', None)
            if contract is None:
                continue
            held.append((int(getattr(contract, 'conId', 0) or 0), float(num(position.position, float('nan')))))
        working = []
        groups: Dict[tuple, list] = {}                       # OCA group, client and parent: of what type each leg is; and of the group alone, how many there are
        members: Dict[str, int] = {}
        for trade in trades:
            order = trade.order
            if (getattr(order, 'account', '') != self.ib_account
                    or trade.orderStatus.status in self._TERMINAL_STATUSES
                    or self.ended_elsewhere(trade) is True
                    or getattr(trade.contract, 'secType', '') == 'CASH'):      # a currency that is bought is cash: IB states no position of the pair, and 0 is no answer
                continue
            fields = self._exit_report_fields(trade)
            working.append((trade, order, fields))
            kind = str(getattr(order, 'orderType', '') or '').upper()
            groups.setdefault((fields['ocaGroup'], getattr(order, 'clientId', 0), fields['parentId'], str(order.action).upper()), []).append('stop' if kind in self._STOP_ORDER_TYPES else kind)
            members[fields['ocaGroup']] = members.get(fields['ocaGroup'], 0) + 1
        orders = []
        for trade, order, fields in working:
            orders.append(WorkingOrder(
                con_id=int(getattr(trade.contract, 'conId', 0) or 0),
                order_id=int(getattr(order, 'orderId', 0) or 0),
                action=str(getattr(order, 'action', '') or '').upper(),
                # The two legs of a filled bracket are one group of type 3 (measured on paper, 2026-12-23), and when one
                # fills IB ends the other: here, where it is only said, they are alternatives. For the room that a new
                # exit has they go on counting in full (``reserved_capacity``). A stop and a limit of one parent and no third order,
                # that is: type 3 itself reduces the others and does not keep two from filling.
                quantity=fields['remaining'], oca_group=fields['ocaGroup'],
                oca_type=1 if fields['ocaGroup'] and fields['parentId'] and members[fields['ocaGroup']] == 2 and sorted(
                    groups[fields['ocaGroup'], getattr(order, 'clientId', 0), fields['parentId'], str(order.action).upper()]) == ['LMT', 'stop'] else fields['ocaType'],
                stop=str(getattr(order, 'orderType', '') or '').upper() in self._STOP_ORDER_TYPES,
                parent_id=fields['parentId']))
        return {found.con_id: f'{found.working:g}/{found.position:g}'
                for found in exits_exceeding_position(held, orders)}

    _STOP_ORDER_TYPES = frozenset({'STP', 'STP LMT', 'STP PRT', 'TRAIL', 'TRAIL LIMIT'})

    def _exits_over_pulse_text(self) -> str:
        """`` exits_over=[<conId>:<working>/<held>,...]`` while working exits
        can execute more than the position holds, '' otherwise (owner
        decision 20: "operator exits never touched, mismatch reported in
        reconcile and the pulse"). Reports; places and cancels nothing.

        An instrument is named only when the PREVIOUS pulse saw it too: IB
        reports an execution before the position it creates (0.38 s measured
        2026-12-09), and a stop placed in that gap is not a finding. A pulse
        at which the question could not be asked remembers nothing, so the
        next one starts the count again. Never raises: an exception escaping
        the pulse ends the pulse for good.
        """
        try:
            now = self._exits_over_position()
        except Exception as ex:
            now = None
            said = f'{type(ex).__name__}: {ex}'
            if getattr(self, '_exits_over_failure_said', None) != said:
                self._exits_over_failure_said = said
                logging.warning('pulse: working exits could not be compared with the positions (%s); '
                                'exits_over is not reported meanwhile', said)
        before = getattr(self, '_exits_over_last_pulse', None) or {}
        self._exits_over_last_pulse = now
        found = now or {}
        standing = [f'{con_id}:{found[con_id]}' for con_id in sorted(found) if con_id in before]
        return f' exits_over=[{",".join(standing)}]' if standing else ''

    async def reconcile_with_broker(self) -> dict:
        """Cross-check recent proposals + positions against live IB truth.

        REPORT-ONLY: fetches IB open orders, executions and positions, compares
        them to the proposal store and current positions, and returns a
        divergence report. Places/cancels nothing and mutates no proposal status.

        Six reads feed the report. One that FAILS does not take the report
        down - the others still say what they can - but it is not an empty
        answer either: it is named in ``unreadable`` (input -> why), its input
        is handed over empty (a half-built list is not a read), and
        ``reconcile`` then says ``incomplete`` and draws no conclusion from
        what is absent there. The positions count as read whenever
        ``get_positions`` answered, whatever it answered from.
        """
        def _action(o):
            return str(getattr(o, 'action', '') or '')

        unreadable: Dict[str, str] = {}

        # Open orders — reqAllOpenOrders returns Trade objects (order+contract+status).
        open_orders = []
        try:
            ib = getattr(self.client, 'ib', None)       # the session the request is made on
            answer = (await self.client.get_open_orders()) or []
            # An all-clients answer: what it lists is this connection's view
            # of the orders this client did not place (ended_elsewhere), as
            # the connect-time read's is. Without this an order first seen
            # here would be in ib_async's list and in no recorded answer.
            self._record_all_clients_answer(ib, answer)
            for t in answer:
                order = getattr(t, 'order', t)
                contract = getattr(t, 'contract', None)
                st = getattr(t, 'orderStatus', None)
                open_orders.append({
                    'order_id': int(getattr(order, 'orderId', 0) or 0),
                    'conId': int(getattr(contract, 'conId', 0) or 0) if contract else 0,
                    'symbol': getattr(contract, 'symbol', '') if contract else '',
                    'action': _action(order),
                    'orderType': str(getattr(order, 'orderType', '') or ''),
                    'status': str(getattr(st, 'status', '') or ''),
                    # reqAllOpenOrders lists every account of the login: the
                    # row says whose order it is ('' when the order does not).
                    'account': str(getattr(order, 'account', '') or ''),
                })
        except Exception as ex:
            logging.warning('reconcile: get_open_orders failed: %s', ex)
            unreadable['open_orders'] = _named(ex)
            open_orders = []

        executions = []
        try:
            for fill in (await self.client.get_executions()) or []:
                ex_obj = getattr(fill, 'execution', None)
                contract = getattr(fill, 'contract', None)
                executions.append({
                    'order_id': int(getattr(ex_obj, 'orderId', 0) or 0) if ex_obj else 0,
                    'conId': int(getattr(contract, 'conId', 0) or 0) if contract else 0,
                    'symbol': getattr(contract, 'symbol', '') if contract else '',
                    'side': str(getattr(ex_obj, 'side', '') or '') if ex_obj else '',
                    'shares': float(getattr(ex_obj, 'shares', 0.0) or 0.0) if ex_obj else 0.0,
                    'price': float(getattr(ex_obj, 'price', 0.0) or 0.0) if ex_obj else 0.0,
                })
        except Exception as ex:
            logging.warning('reconcile: get_executions failed: %s', ex)
            unreadable['executions'] = _named(ex)
            executions = []

        positions = []
        try:
            for p in self.get_positions() or []:
                contract = getattr(p, 'contract', None)
                positions.append({
                    'conId': int(getattr(contract, 'conId', 0) or 0) if contract else 0,
                    'symbol': getattr(contract, 'symbol', '') if contract else '',
                    'position': float(getattr(p, 'position', 0.0) or 0.0),
                })
        except Exception as ex:
            logging.warning('reconcile: get_positions failed: %s', ex)
            unreadable['positions'] = _named(ex)
            positions = []

        # All IB objects stay on this loop. The snapshot consists solely of
        # plain values, and waiting for a database lock cannot hold up a fill.
        return await asyncio.to_thread(
            self._reconcile_snapshot, open_orders, executions, positions, unreadable,
            getattr(self, 'ib_account', None) or None)

    def _reconcile_snapshot(self, open_orders, executions, positions, unreadable, account) -> dict:
        from trader.trading.reconciliation import reconcile
        from trader.data.proposal_store import ProposalStore

        proposals = []
        try:
            store = ProposalStore(self.duckdb_path)
            proposals = (store.query(status='EXECUTED', limit=100)
                         + store.query(status='APPROVED', limit=100))
        except Exception as ex:
            logging.warning('reconcile: proposal query failed: %s', ex)
            unreadable['proposals'] = _named(ex)
            proposals = []

        # Rebalance-sleeve members hold without stops by design.
        sleeve_symbols: set = set()
        try:
            from trader.data.position_groups import PositionGroupStore
            groups = PositionGroupStore(self.duckdb_path)
            for g in groups.list_groups():
                if str(getattr(g, 'name', '')).startswith('sleeve_'):
                    sleeve_symbols.update(g.members)
        except Exception as ex:
            logging.warning('reconcile: position-group query failed: %s', ex)
            unreadable['position_groups'] = _named(ex)
            sleeve_symbols = set()

        known_outcomes: dict = {}
        try:
            executed = [p for p in proposals if p.status == 'EXECUTED' and p.order_ids]
            if executed:
                from trader.data.event_store import EventStore
                from trader.trading.proposal_outcome import events_for_proposal, fill_outcome
                created = [p.created_at for p in executed if p.created_at]
                since = (min(created) - dt.timedelta(days=1)) if created else None
                events = EventStore(self.duckdb_path).query_by_order_ids(
                    [o for p in executed for o in p.order_ids], since=since)
                for p in executed:
                    # `since` is the OLDEST proposal's bound; each proposal has
                    # its own, and its events end at the next submission under
                    # the same order number: the rule the SDK reads its
                    # outcome through, with the intent id approve sent under.
                    intent_id = str((p.metadata or {}).get('client_intent_id') or f'proposal:{p.id}')
                    mine = events_for_proposal(events, p.order_ids, p.created_at, intent_id)
                    qty = p.quantity if (p.quantity is not None and p.quantity == p.quantity) else None
                    known_outcomes[p.id] = fill_outcome(
                        mine, p.order_ids, qty, action=p.action)['outcome']
        except Exception as ex:
            logging.warning('reconcile: order-journal outcome lookup failed: %s', ex)
            unreadable['order_journal'] = _named(ex)
            known_outcomes = {}

        report = reconcile(proposals, open_orders, executions, positions,
                           unprotected_by_design=sleeve_symbols,
                           known_outcomes=known_outcomes, unreadable=unreadable,
                           # the positions above are the pinned account's: another
                           # account's stop on the same instrument does not protect them
                           account=account)
        for f in report.findings:
            if f.severity == 'info':
                # Expected states (sleeve members without stops, journal-known
                # outcomes) — every `session`/`reconcile` call re-derives them,
                # so they are DEBUG, not a per-call INFO wall.
                logging.debug('reconcile [info] %s: %s', f.symbol, f.detail)
                continue
            level = logging.error if f.severity == 'critical' else logging.warning
            level('reconcile [%s] %s (proposal=%s): %s',
                  f.severity, f.symbol, f.proposal_id, f.detail)
        if not report.findings:
            logging.info('reconcile: no divergence (%d proposals, %d positions, '
                         '%d open orders, %d executions checked)',
                         report.checked_proposals, report.checked_positions,
                         report.ib_open_orders, report.ib_executions)
        return report.to_dict()

    def diagnose_portfolio_feed(self) -> dict:
        """Dump raw IB portfolio/positions from every managed account.

        Bypasses MMR's ``Portfolio`` cache (which is populated by event
        callbacks) and hits ``ib.portfolio(account)`` / ``ib.positions(account)``
        directly. Used to diagnose the "status shows $1M in margin,
        positions=0" class of bug — usually means MMR is filtering by
        the wrong account string (FA paper accounts have sub-accounts),
        or the init subscriptions timed out and the event cache never
        populated."""
        result = {
            'configured_ib_account': self.ib_account,
            'managed_accounts': [],
            'accounts_from_client': [],
            'cache_portfolio_count': len(self.portfolio.portfolio_items),
            'cache_position_count': len(self.portfolio.positions),
            'per_account': {},
        }
        try:
            result['managed_accounts'] = list(self.client.ib.managedAccounts() or [])
        except Exception as ex:
            result['managed_accounts_error'] = str(ex)
        try:
            result['accounts_from_client'] = list(self.client.ib.client.getAccounts() or [])
        except Exception as ex:
            result['accounts_from_client_error'] = str(ex)

        # Try every account we know about, plus the empty-string "default"
        # query and the configured ib_account. Dedup.
        targets = set(result['managed_accounts'])
        targets.update(result['accounts_from_client'])
        if self.ib_account:
            targets.add(self.ib_account)
        targets.add('')  # empty = IB's default (= single managed account)

        for acct in sorted(targets):
            info: dict = {}
            try:
                items = self.client.ib.portfolio(account=acct) if acct else self.client.ib.portfolio()
                info['portfolio_count'] = len(items)
                info['portfolio_sample'] = [
                    {
                        'symbol': it.contract.symbol,
                        'secType': it.contract.secType,
                        'position': num(it.position),
                        'marketValue': num(it.marketValue),
                        'account': it.account,
                    }
                    for it in items[:5]
                ]
            except Exception as ex:
                info['portfolio_error'] = str(ex)
            try:
                positions = self.client.ib.positions(account=acct) if acct else self.client.ib.positions()
                info['positions_count'] = len(positions)
            except Exception as ex:
                info['positions_error'] = str(ex)
            result['per_account'][acct or '(default)'] = info
        return result

    @log_method
    async def get_shortable_shares(self, contract: Contract) -> float:
        return await self.client.get_shortable_shares(contract)

    @log_method
    def release_client_id(self, client_id: int):
        if client_id in self.tws_client_ids:
            self.tws_client_ids.remove(client_id)

    def start_load_test(self):
        async def _load_test_helper():
            amd = Contract(symbol='AMD', conId=4391, exchange='SMART', primaryExchange='NASDAQ', currency='USD')
            ticker = new_ticker(
                amd,
                time=dt.datetime.now(),
                bid=87.05,
                ask=87.06,
                prevBid=87.05,
                prevAsk=87.06,
                askSize=100.0,
                bidSize=100.0,
                prevAskSize=100.0,
                prevBidSize=100.0,
                lastSize=0,
                halted=0,
                close=85.00,
                low=84.00,
                high=86.00,
                open=85.50,
                last=87.05,
            )
            counter = 0
            timer = dt.datetime.now()
            while self.load_test:
                self.client._contracts_source.on_next(set([ticker]))

                # asyncio.sleep(0)
                # any asyncio.sleep here seems to give us a 100x slowdown.
                # await asyncio.sleep(0.000001)
                # sleep 0.000001 give us about 9000 /sec.
                # asyncio.sleep(0) gives us about 29k tickers/sec
                # no sleep gives us 400k/sec but no active control over the process
                counter = counter + 1
                delta = dt.datetime.now() - timer
                if delta.seconds >= 10:
                    task_num = len(asyncio.all_tasks())
                    threading_num = threading.active_count()
                    logging.critical(
                        '{} tickers per second, {} tasks, {} threads'.format(
                            float(counter) / 10.0,
                            task_num,
                            threading_num
                        )
                    )
                    counter = 0
                    timer = dt.datetime.now()
            logging.debug('load test stopped')

        self.load_test = True
        logging.critical('starting start_load_test()')
        task = asyncio.create_task(_load_test_helper())

    def run(self, *args):
        self.client.run(*args)
